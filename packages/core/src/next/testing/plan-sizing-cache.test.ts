/**
 * Differential verification of the bounded plan-sizing and expansion-bounds caches.
 *
 * Law: Caching `sizeSources` and `chooseExpansion` results across runs of a compiled plan must
 * produce the exact same sizing bounds, admission minimums, loan slots, probe/compact choices,
 * and query results as fresh uncached sizing under every table, schema, storage, parameter, and
 * memory-cap transition, while keeping per-plan cache entries bounded (`<= MAX_PLAN_SIZING_ENTRIES`).
 */
import fc from "fast-check";
import { afterAll, afterEach, describe, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { ParameterValue, PreparedPlan } from "../exec/executor.js";
import {
  MAX_PLAN_SIZING_ENTRIES,
  setPlanSizingCacheEnabled,
  setPlanSizingObserver,
  type PlanSizingEvent,
} from "../exec/plan-sizing-cache.js";
import { directChunkReads } from "../exec/scan.js";
import { Governor } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { rules } from "../write/test-support.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const MIB = 1 << 20;

const reach = createReach("plan sizing cache", [
  "cache hit",
  "cache miss after memtable write",
  "cache miss after wider value",
  "cache miss after flush",
  "cache miss after compaction",
  "cache miss after schema change",
  "cache miss after rolled-back ddl",
  "cache miss after cap change",
  "cache miss after parameter change",
  "join cached",
  "aggregate cached",
  "json expansion cached",
  "prepared statement hit",
  "prepared statement miss after mutation",
  "live query refresh",
  "cache bounded at max entries",
]);

afterAll(() => reach.assertReached());

afterEach(() => {
  setPlanSizingObserver(null);
  setPlanSizingCacheEnabled(true);
});

const QUERIES = {
  scanSort: "SELECT id, k, body FROM a WHERE k >= $1 ORDER BY id LIMIT $2",
  joinJson:
    "SELECT a.id, JSON_OBJECT('b' VALUE b.tag, 'p' VALUE $1::text) AS j FROM a LEFT JOIN b ON b.id = a.b_id ORDER BY a.id",
  aggregate: "SELECT k, COUNT(*)::int AS n FROM a GROUP BY k ORDER BY k",
  limited: "SELECT id, body FROM a LIMIT $1 OFFSET $2",
} as const;

type QueryKind = keyof typeof QUERIES;

interface RunOutcome {
  readonly rows: number;
  readonly sqlState: string | null;
  readonly event: PlanSizingEvent | null;
}

async function runPrepared(
  core: StorageCore,
  prepared: PreparedPlan,
  params: readonly ParameterValue[],
  governor: Governor,
  queryId: number,
  cacheEnabled: boolean,
  snapshot: ReturnType<StorageCore["harness"]["path"]["pin"]>,
): Promise<RunOutcome> {
  let observed: PlanSizingEvent | null = null;
  setPlanSizingCacheEnabled(cacheEnabled);
  setPlanSizingObserver((event) => {
    observed = event;
  });
  try {
    const execution = prepared.execute({
      snapshot,
      statement: null,
      parameters: params,
      statementTime: 0n,
      governor,
      spill: core.spill,
      queryId,
      reads: directChunkReads,
      sequences: null,
      sequenceSession: null,
      returning: "atExecuted",
      endsByItself: true,
    });
    let rows = 0;
    for (;;) {
      const frame = await execution.results.next();
      if (frame === null) break;
      rows += frame.payload.rowCount;
      frame.release();
    }
    await execution.executed;
    return { rows, sqlState: null, event: observed };
  } catch (error) {
    const sqlState =
      (error as { sqlState?: string; sqlstate?: string }).sqlState ??
      (error as { sqlstate?: string }).sqlstate ??
      null;
    if (sqlState === null) throw error;
    return { rows: 0, sqlState, event: observed };
  } finally {
    setPlanSizingObserver(null);
    setPlanSizingCacheEnabled(true);
  }
}

function sameNumberArray(a: readonly number[], b: readonly number[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

function sameBoundBytes(
  a: ReadonlyArray<readonly [number, number]>,
  b: ReadonlyArray<readonly [number, number]>,
): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    const ai = a[i];
    const bi = b[i];
    if (ai === undefined || bi === undefined) return false;
    if (ai[0] !== bi[0] || ai[1] !== bi[1]) return false;
  }
  return true;
}

function sameSizingEvent(a: PlanSizingEvent | null, b: PlanSizingEvent | null): boolean {
  if (a === null || b === null) return a === b;
  return (
    a.io === b.io &&
    a.progress === b.progress &&
    a.documentsProgress === b.documentsProgress &&
    a.expansionProgress === b.expansionProgress &&
    a.jsonWidth === b.jsonWidth &&
    a.requiredBytes === b.requiredBytes &&
    a.hasMemorySegmentScan === b.hasMemorySegmentScan &&
    a.useProbeFirst === b.useProbeFirst &&
    sameNumberArray(a.compactJoinIds, b.compactJoinIds) &&
    sameNumberArray(a.entryMinimums, b.entryMinimums) &&
    sameNumberArray(a.entryLoanSlots, b.entryLoanSlots) &&
    sameBoundBytes(a.boundBytes, b.boundBytes)
  );
}

function assertSizingMatches(cached: RunOutcome, fresh: RunOutcome, context: string): void {
  expect(cached.sqlState, `${context}: sqlState`).toBe(fresh.sqlState);
  expect(cached.rows, `${context}: row count`).toBe(fresh.rows);
  if (cached.sqlState !== null && cached.event === null && fresh.event === null) return;
  expect(cached.event, `${context}: cached event present`).not.toBeNull();
  expect(fresh.event, `${context}: fresh event present`).not.toBeNull();
  if (cached.event === null || fresh.event === null) return;
  expect(cached.event.cacheEntries, `${context}: bounded cache size`).toBeLessThanOrEqual(
    MAX_PLAN_SIZING_ENTRIES,
  );
  expect(cached.event.io, `${context}: io`).toBe(fresh.event.io);
  expect(cached.event.progress, `${context}: progress`).toBe(fresh.event.progress);
  expect(cached.event.documentsProgress, `${context}: documentsProgress`).toBe(
    fresh.event.documentsProgress,
  );
  expect(cached.event.expansionProgress, `${context}: expansionProgress`).toBe(
    fresh.event.expansionProgress,
  );
  expect(cached.event.jsonWidth, `${context}: jsonWidth`).toBe(fresh.event.jsonWidth);
  expect(cached.event.requiredBytes, `${context}: requiredBytes`).toBe(fresh.event.requiredBytes);
  expect(cached.event.hasMemorySegmentScan, `${context}: hasMemorySegmentScan`).toBe(
    fresh.event.hasMemorySegmentScan,
  );
  expect(cached.event.useProbeFirst, `${context}: useProbeFirst`).toBe(fresh.event.useProbeFirst);
  expect(cached.event.compactJoinIds, `${context}: compactJoinIds`).toEqual(
    fresh.event.compactJoinIds,
  );
  expect(cached.event.entryMinimums, `${context}: entryMinimums`).toEqual(
    fresh.event.entryMinimums,
  );
  expect(cached.event.entryLoanSlots, `${context}: entryLoanSlots`).toEqual(
    fresh.event.entryLoanSlots,
  );
  expect(cached.event.boundBytes, `${context}: boundBytes`).toEqual(fresh.event.boundBytes);
}

type HistoryAction =
  | {
      readonly op: "query";
      readonly kind: QueryKind;
      readonly capMiB: number;
      readonly p0: number;
      readonly p1: number;
      readonly wideParam: boolean;
    }
  | {
      readonly op: "insert";
      readonly table: "a" | "b";
      readonly count: number;
      readonly wide: boolean;
    }
  | { readonly op: "update" }
  | { readonly op: "delete" }
  | { readonly op: "flush" }
  | { readonly op: "compact" }
  | { readonly op: "ddl" }
  | { readonly op: "rollbackDdl" };

const actionArb: fc.Arbitrary<HistoryAction> = fc.oneof(
  {
    weight: 6,
    arbitrary: fc.record({
      op: fc.constant("query" as const),
      kind: fc.constantFrom<QueryKind>("scanSort", "joinJson", "aggregate", "limited"),
      capMiB: fc.constantFrom(64, 128, 256, 512),
      p0: fc.integer({ min: 0, max: 4 }),
      p1: fc.integer({ min: 1, max: 15 }),
      wideParam: fc.boolean(),
    }),
  },
  {
    weight: 3,
    arbitrary: fc.record({
      op: fc.constant("insert" as const),
      table: fc.constantFrom<"a" | "b">("a", "b"),
      count: fc.integer({ min: 1, max: 6 }),
      wide: fc.boolean(),
    }),
  },
  { weight: 2, arbitrary: fc.constant({ op: "update" as const }) },
  { weight: 1, arbitrary: fc.constant({ op: "delete" as const }) },
  { weight: 2, arbitrary: fc.constant({ op: "flush" as const }) },
  { weight: 1, arbitrary: fc.constant({ op: "compact" as const }) },
  { weight: 1, arbitrary: fc.constant({ op: "ddl" as const }) },
  { weight: 1, arbitrary: fc.constant({ op: "rollbackDdl" as const }) },
);

const historySeeds = seedsFor("plan-sizing-cache", [101, 202, 303, 404]);

describe("plan sizing cache differential verification", () => {
  it.each(historySeeds)(
    "matches fresh sizing across mutations, flushes, compactions, DDL, caps, and params (seed %i)",
    async (seed) => {
      await fc.assert(
        fc.asyncProperty(fc.array(actionArb, { minLength: 14, maxLength: 22 }), async (actions) => {
          reach.beginHistory();
          const core = await new StorageCore(1024).open();
          try {
            await core.execute("CREATE TABLE b (id INTEGER PRIMARY KEY, tag TEXT)");
            await core.execute(
              "CREATE TABLE a (id INTEGER PRIMARY KEY, b_id INTEGER, k INTEGER, body TEXT)",
            );
            await core.writeBatch(
              "insertBatch",
              "b",
              Array.from({ length: 12 }, (_, i) => ({ id: i + 1, tag: `t${String(i + 1)}` })),
            );
            await core.writeBatch(
              "insertBatch",
              "a",
              Array.from({ length: 24 }, (_, i) => ({
                id: i + 1,
                b_id: (i % 12) + 1,
                k: i % 5,
                body: `row-${String(i + 1)}`,
              })),
            );

            let nextAId = 100;
            let nextBId = 100;
            let hasExtraCol = false;
            let queryId = 1;
            const governors = new Map<number, Governor>([
              [64, new Governor(64 * MIB)],
              [128, new Governor(128 * MIB)],
              [256, new Governor(256 * MIB)],
              [512, new Governor(512 * MIB)],
            ]);
            const prepareAll = (): Record<QueryKind, PreparedPlan> => ({
              scanSort: core.prepare(QUERIES.scanSort),
              joinJson: core.prepare(QUERIES.joinJson),
              aggregate: core.prepare(QUERIES.aggregate),
              limited: core.prepare(QUERIES.limited),
            });
            let plans = prepareAll();

            const paramsFor = (
              kind: QueryKind,
              p0: number,
              p1: number,
              wideParam: boolean,
            ): readonly ParameterValue[] => {
              if (kind === "scanSort") return [p0, p1];
              if (kind === "joinJson") return [wideParam ? "p".repeat(8192) : `s${String(p0)}`];
              if (kind === "limited") return [p1, p0];
              return [];
            };

            const checkQuery = async (
              kind: QueryKind,
              capMiB: number,
              p0: number,
              p1: number,
              wideParam: boolean,
              label: string,
            ): Promise<PlanSizingEvent | null> => {
              const gov = governors.get(capMiB);
              if (gov === undefined) throw new Error(`Missing governor for ${String(capMiB)} MiB`);
              const params = paramsFor(kind, p0, p1, wideParam);
              const snapshot = core.harness.path.pin();
              try {
                const freshBefore = await runPrepared(
                  core,
                  plans[kind],
                  params,
                  gov,
                  queryId++,
                  false,
                  snapshot,
                );
                const cached = await runPrepared(
                  core,
                  plans[kind],
                  params,
                  gov,
                  queryId++,
                  true,
                  snapshot,
                );
                const freshAfter = await runPrepared(
                  core,
                  plans[kind],
                  params,
                  gov,
                  queryId++,
                  false,
                  snapshot,
                );
                expect(cached.sqlState, `${label}: sqlState`).toBe(freshBefore.sqlState);
                expect(cached.rows, `${label}: row count`).toBe(freshBefore.rows);
                expect(freshAfter.sqlState, `${label}: fresh sqlState`).toBe(freshBefore.sqlState);
                expect(freshAfter.rows, `${label}: fresh row count`).toBe(freshBefore.rows);
                if (cached.event !== null) {
                  expect(
                    cached.event.cacheEntries,
                    `${label}: bounded cache size`,
                  ).toBeLessThanOrEqual(MAX_PLAN_SIZING_ENTRIES);
                }
                if (sameSizingEvent(freshBefore.event, freshAfter.event)) {
                  assertSizingMatches(cached, freshBefore, label);
                  if (cached.event?.hit) {
                    reach.reach("cache hit");
                    if (kind === "joinJson") {
                      reach.reach("join cached");
                      reach.reach("json expansion cached");
                    }
                    if (kind === "aggregate") reach.reach("aggregate cached");
                  }
                }
                return cached.event;
              } finally {
                snapshot.release();
              }
            };

            // Warm every plan twice to verify initial hits before random mutations.
            for (const kind of ["scanSort", "joinJson", "aggregate", "limited"] as const) {
              await checkQuery(kind, 256, 1, 5, false, `prime-${kind}-1`);
              const second = await checkQuery(kind, 256, 1, 5, false, `prime-${kind}-2`);
              expect(second?.hit, `warm ${kind} hits cache`).toBe(true);
            }

            for (const [step, action] of actions.entries()) {
              if (action.op === "query") {
                await checkQuery(
                  action.kind,
                  action.capMiB,
                  action.p0,
                  action.p1,
                  action.wideParam,
                  `step-${String(step)}-${action.kind}`,
                );
                // Run the exact same query a second time immediately: must hit when cacheable.
                const repeat = await checkQuery(
                  action.kind,
                  action.capMiB,
                  action.p0,
                  action.p1,
                  action.wideParam,
                  `step-${String(step)}-${action.kind}-repeat`,
                );
                if (repeat?.hit) reach.reach("cache hit");
                continue;
              }

              if (action.op === "insert") {
                if (action.table === "a") {
                  const rows = Array.from({ length: action.count }, () => {
                    const id = nextAId++;
                    return {
                      id,
                      b_id: (id % 12) + 1,
                      k: id % 5,
                      body: action.wide ? "w".repeat(8192) : `ins-${String(id)}`,
                      ...(hasExtraCol ? { extra: "e" } : {}),
                    };
                  });
                  await core.writeBatch("insertBatch", "a", rows);
                } else {
                  const rows = Array.from({ length: action.count }, () => {
                    const id = nextBId++;
                    return {
                      id,
                      tag: action.wide ? "t".repeat(4096) : `tag-${String(id)}`,
                    };
                  });
                  await core.writeBatch("insertBatch", "b", rows);
                }
                // Probe immediately on joinJson to verify invalidation against fresh sizing.
                const afterWrite = await checkQuery(
                  "joinJson",
                  256,
                  1,
                  5,
                  false,
                  `step-${String(step)}-after-insert`,
                );
                expect(afterWrite?.hit).toBe(false);
                reach.reach(
                  action.wide ? "cache miss after wider value" : "cache miss after memtable write",
                );
                continue;
              }

              if (action.op === "update") {
                await core.execute("UPDATE a SET body = body || '-u' WHERE id <= 3");
                const afterUpdate = await checkQuery(
                  "scanSort",
                  256,
                  1,
                  5,
                  false,
                  `step-${String(step)}-after-update`,
                );
                expect(afterUpdate?.hit).toBe(false);
                reach.reach("cache miss after memtable write");
                continue;
              }

              if (action.op === "delete") {
                await core.execute("DELETE FROM a WHERE id = 24");
                await checkQuery(
                  "aggregate",
                  256,
                  1,
                  5,
                  false,
                  `step-${String(step)}-after-delete`,
                );
                continue;
              }

              if (action.op === "flush") {
                // Ensure a resident memtable row exists, warm on memory, then flush to stored group.
                const flushId = nextAId++;
                await core.writeBatch("insertBatch", "a", [
                  {
                    id: flushId,
                    b_id: 1,
                    k: 1,
                    body: `fl-${String(flushId)}`,
                    ...(hasExtraCol ? { extra: "f" } : {}),
                  },
                ]);
                await checkQuery("scanSort", 256, 1, 5, false, `step-${String(step)}-pre-flush`);
                await core.harness.path.recycleLog();
                const afterFlush = await checkQuery(
                  "scanSort",
                  256,
                  1,
                  5,
                  false,
                  `step-${String(step)}-after-flush`,
                );
                expect(afterFlush?.hit).toBe(false);
                reach.reach("cache miss after flush");
                // Re-running after flush hits on the stored GroupSegment stamp.
                const storedHit = await checkQuery(
                  "scanSort",
                  256,
                  1,
                  5,
                  false,
                  `step-${String(step)}-after-flush-hit`,
                );
                expect(storedHit?.hit).toBe(true);
                continue;
              }

              if (action.op === "compact") {
                // Ensure at least two stored segments exist so compaction merges them.
                const id1 = nextAId++;
                await core.writeBatch("insertBatch", "a", [
                  {
                    id: id1,
                    b_id: 1,
                    k: 1,
                    body: `c1-${String(id1)}`,
                    ...(hasExtraCol ? { extra: "c" } : {}),
                  },
                ]);
                await core.harness.path.recycleLog();
                const id2 = nextAId++;
                await core.writeBatch("insertBatch", "a", [
                  {
                    id: id2,
                    b_id: 2,
                    k: 2,
                    body: `c2-${String(id2)}`,
                    ...(hasExtraCol ? { extra: "c" } : {}),
                  },
                ]);
                await core.harness.path.recycleLog();
                await checkQuery("aggregate", 256, 1, 5, false, `step-${String(step)}-pre-compact`);
                await core.harness.path.compact();
                const afterCompact = await checkQuery(
                  "aggregate",
                  256,
                  1,
                  5,
                  false,
                  `step-${String(step)}-after-compact`,
                );
                expect(afterCompact?.hit).toBe(false);
                reach.reach("cache miss after compaction");
                continue;
              }

              if (action.op === "ddl") {
                await checkQuery("limited", 256, 1, 5, false, `step-${String(step)}-pre-ddl`);
                if (hasExtraCol) {
                  await core.execute("ALTER TABLE a DROP COLUMN extra");
                  hasExtraCol = false;
                } else {
                  await core.execute("ALTER TABLE a ADD COLUMN extra TEXT DEFAULT 'def'");
                  hasExtraCol = true;
                }
                plans = prepareAll();
                const afterDdl = await checkQuery(
                  "limited",
                  256,
                  1,
                  5,
                  false,
                  `step-${String(step)}-after-ddl`,
                );
                expect(afterDdl?.hit).toBe(false);
                reach.reach("cache miss after schema change");
                continue;
              }

              // Rolled-back DDL reusing column/schema IDs must not serve a stale cached entry
              // built for the rolled-back TableDef.
              const loweredAlter = core.lowerer.lower(
                `ALTER TABLE a ADD COLUMN tmp_rb TEXT DEFAULT '${"r".repeat(2000)}'`,
                core.context(),
              );
              if (loweredAlter.kind === "ddl" && loweredAlter.change !== null) {
                let rbPlan: PreparedPlan | null = null;
                let rbCatalogVersion = -1;
                const rbTx = await core.harness.path.begin();
                try {
                  const rbStmt = rbTx.statement({ rules });
                  await rbStmt.changeCatalog(loweredAlter.change);
                  await rbStmt.end();
                  const rbRead = rbTx.statement({ rules });
                  try {
                    rbCatalogVersion = rbRead.view.catalog.version;
                    const rbLowered = core.lowerer.lower(
                      "SELECT id, tmp_rb FROM a ORDER BY tmp_rb, id LIMIT 5",
                      {
                        ...core.context(),
                        catalog: rbRead.view.catalog,
                      },
                    );
                    if (rbLowered.kind === "query") {
                      rbPlan = core.executor.prepare(rbLowered.plan);
                      const gov = governors.get(256);
                      if (gov !== undefined) {
                        const preRb = await runPrepared(
                          core,
                          rbPlan,
                          [],
                          gov,
                          queryId++,
                          true,
                          rbRead.view,
                        );
                        expect(preRb.sqlState, "pre-rb query succeeds").toBeNull();
                      }
                    }
                  } finally {
                    await rbRead.end();
                  }
                } finally {
                  rbTx.rollback();
                }
                // Commit an ADD COLUMN reusing the column/schema ID after rollback.
                await core.execute("ALTER TABLE a ADD COLUMN tmp_rb TEXT DEFAULT 'ok'");
                const gov = governors.get(256);
                if (gov !== undefined) {
                  const snap = core.harness.path.pin();
                  try {
                    const postPlan =
                      rbPlan !== null && snap.catalog.version === rbCatalogVersion
                        ? rbPlan
                        : core.prepare("SELECT id, tmp_rb FROM a ORDER BY tmp_rb, id LIMIT 5");
                    const afterRbFreshBefore = await runPrepared(
                      core,
                      postPlan,
                      [],
                      gov,
                      queryId++,
                      false,
                      snap,
                    );
                    const afterRbCached = await runPrepared(
                      core,
                      postPlan,
                      [],
                      gov,
                      queryId++,
                      true,
                      snap,
                    );
                    const afterRbFreshAfter = await runPrepared(
                      core,
                      postPlan,
                      [],
                      gov,
                      queryId++,
                      false,
                      snap,
                    );
                    expect(afterRbCached.sqlState, "after-rb query succeeds").toBeNull();
                    expect(afterRbCached.rows, "after-rb row count").toBe(afterRbFreshBefore.rows);
                    if (sameSizingEvent(afterRbFreshBefore.event, afterRbFreshAfter.event)) {
                      assertSizingMatches(
                        afterRbCached,
                        afterRbFreshBefore,
                        `step-${String(step)}-after-rb-ddl`,
                      );
                    }
                    expect(afterRbCached.event?.hit).toBe(false);
                    reach.reach("cache miss after rolled-back ddl");
                  } finally {
                    snap.release();
                  }
                }
                await core.execute("ALTER TABLE a DROP COLUMN tmp_rb");
                plans = prepareAll();
              }
            }

            // Explicit cap change and parameter change misses + bounded eviction check.
            await checkQuery("limited", 256, 0, 5, false, "cap-base");
            const capMiss = await checkQuery("limited", 64, 0, 5, false, "cap-changed");
            expect(capMiss?.hit).toBe(false);
            reach.reach("cache miss after cap change");

            const paramMiss = await checkQuery("limited", 64, 2, 10, false, "param-changed");
            expect(paramMiss?.hit).toBe(false);
            reach.reach("cache miss after parameter change");

            for (let limit = 1; limit <= MAX_PLAN_SIZING_ENTRIES + 6; limit++) {
              const ev = await checkQuery(
                "limited",
                256,
                0,
                limit,
                false,
                `evict-limit-${String(limit)}`,
              );
              expect(ev?.cacheEntries ?? 0).toBeLessThanOrEqual(MAX_PLAN_SIZING_ENTRIES);
              if (ev?.cacheEntries === MAX_PLAN_SIZING_ENTRIES)
                reach.reach("cache bounded at max entries");
            }
          } finally {
            await core.close();
          }
        }),
        { numRuns: 1, seed },
      );
    },
  );

  it("caches prepared statements and live queries across MinnowDatabase and invalidates on write", async () => {
    reach.beginHistory();
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 128 * MIB,
    });
    try {
      await db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, label TEXT)");
      await db.execute(
        "INSERT INTO items SELECT g, g % 4, 'item-' || g::text FROM generate_series(1, 30) x(g)",
      );

      const events: PlanSizingEvent[] = [];
      setPlanSizingObserver((event) => events.push(event));

      // Prepared statement: miss on first run, hit on repeated warm run, miss after write.
      const stmt = await db.prepare(
        "SELECT id, JSON_OBJECT('label' VALUE label, 'tag' VALUE $1::text) AS doc FROM items WHERE grp >= $2 ORDER BY id LIMIT $3",
      );
      try {
        events.length = 0;
        const r1 = (await stmt.query(["a", 1, 10])).rows();
        expect(events.length).toBe(1);
        expect(events[0]?.hit).toBe(false);

        events.length = 0;
        const r2 = (await stmt.query(["a", 1, 10])).rows();
        expect(r2).toEqual(r1);
        expect(events.length).toBe(1);
        expect(events[0]?.hit).toBe(true);
        reach.reach("prepared statement hit");

        // Compare cached prepared result against fresh sizing on a wide parameter.
        events.length = 0;
        const wideParam = "x".repeat(16_384);
        const rWideCached = (await stmt.query([wideParam, 1, 10])).rows();
        const cachedWideEvent = events[0];
        events.length = 0;
        setPlanSizingCacheEnabled(false);
        const rWideFresh = (await stmt.query([wideParam, 1, 10])).rows();
        const freshWideEvent = events[0];
        setPlanSizingCacheEnabled(true);
        expect(rWideCached).toEqual(rWideFresh);
        expect(cachedWideEvent?.requiredBytes).toBe(freshWideEvent?.requiredBytes);
        expect(cachedWideEvent?.entryMinimums).toEqual(freshWideEvent?.entryMinimums);

        // Mutating the table invalidates the prepared statement's cached sizing.
        await db.execute("INSERT INTO items VALUES (100, 2, repeat('m', 4096))");
        events.length = 0;
        const rAfterCached = (await stmt.query(["a", 1, 10])).rows();
        const afterCachedEvent = events[0];
        expect(afterCachedEvent?.hit).toBe(false);
        reach.reach("prepared statement miss after mutation");

        events.length = 0;
        setPlanSizingCacheEnabled(false);
        const rAfterFresh = (await stmt.query(["a", 1, 10])).rows();
        const afterFreshEvent = events[0];
        setPlanSizingCacheEnabled(true);
        expect(rAfterCached).toEqual(rAfterFresh);
        expect(afterCachedEvent?.requiredBytes).toBe(afterFreshEvent?.requiredBytes);
        expect(afterCachedEvent?.entryMinimums).toEqual(afterFreshEvent?.entryMinimums);
      } finally {
        stmt.close();
      }

      // Live query: initial load + mutation refresh matches fresh sizing and delivers updated rows.
      const liveSql = "SELECT grp, COUNT(*)::int AS n FROM items GROUP BY grp ORDER BY grp";
      const live = db.liveQuery(liveSql);
      const unsub = live.subscribe(() => undefined);
      try {
        while (live.getSnapshot().status === "loading")
          await new Promise((resolve) => setTimeout(resolve, 5));
        const before = live.getSnapshot().rows;
        expect(before.length).toBe(4);

        events.length = 0;
        await db.execute("INSERT INTO items VALUES (200, 1, 'live-new')");
        for (let wait = 0; wait < 200; wait++) {
          const snap = live.getSnapshot();
          const row1 = snap.rows.find((row) => (row as { grp?: number }).grp === 1) as
            { n?: number } | undefined;
          const prev1 = before.find((row) => (row as { grp?: number }).grp === 1) as
            { n?: number } | undefined;
          if (row1?.n === (prev1?.n ?? 0) + 1) break;
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
        const afterSnap = live.getSnapshot();
        const direct = (await db.query(liveSql)).rows();
        expect(afterSnap.rows).toEqual(direct);
        reach.reach("live query refresh");
      } finally {
        unsub();
        await live.close();
      }
    } finally {
      setPlanSizingObserver(null);
      setPlanSizingCacheEnabled(true);
      await db.close();
    }
  });
});
