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
import { createExecutor } from "../exec/create.js";
import type { ParameterValue, PreparedPlan } from "../exec/executor.js";
import {
  MAX_PLAN_SIZING_ENTRIES,
  setPlanSizingCacheEnabled,
  setPlanSizingObserver,
  type PlanSizingEvent,
} from "../exec/plan-sizing-cache.js";
import { QueryRuntime } from "../exec/run.js";
import { directChunkReads } from "../exec/scan.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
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
  "late full cached",
  "late least bypasses cache after refusal",
  "ordinary full after step-down",
  "ordinary least bypasses cache",
  "flush during cold read",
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
    a.leastJoins === b.leastJoins &&
    a.hasFallback === b.hasFallback &&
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
  expect(cached.event.leastJoins, `${context}: leastJoins`).toBe(fresh.event.leastJoins);
  expect(cached.event.hasFallback, `${context}: hasFallback`).toBe(fresh.event.hasFallback);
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

  it("never serves a cached size across late/ordinary or full/least forms after refusal or step-down", async () => {
    reach.beginHistory();
    const core = await new StorageCore(4096).open();
    const cols = Array.from({ length: 18 }, (_, i) => `c${String(i)}`);
    const lateSql = (joins: number, outer: boolean): string => {
      const rows = `(SELECT s.*, repeat(s.c0, 2) AS made
        FROM (SELECT * FROM w ORDER BY k, id LIMIT 40) s OFFSET 0) z`;
      const each = (text: (i: string) => string, sep: string): string =>
        Array.from({ length: joins }, (_, i) => text(String(i))).join(sep);
      if (outer) {
        return `SELECT z.*, l0.b FROM ${rows} ${each(
          (i) => `LEFT JOIN l2 l${i} ON l${i}.b = z.k + ${i} AND z.made <> 'x${i}'`,
          " ",
        )}`;
      }
      return `SELECT z.* FROM ${rows} WHERE z.made <> 'x' AND (${each(
        (i) => `EXISTS (SELECT 1 FROM l WHERE l.b = z.k AND l.a = ${i})`,
        " OR ",
      )})`;
    };
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
    const { reserve, takeLeastJoins } = QueryRuntime.prototype;
    let queryId = 5000;
    try {
      await core.execute(
        `CREATE TABLE w(id INTEGER PRIMARY KEY, k INTEGER, ${cols.map((c) => `${c} TEXT`).join(", ")})`,
      );
      await core.execute("CREATE TABLE l(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)");
      await core.execute("CREATE TABLE l2(id INTEGER PRIMARY KEY, b INTEGER)");
      await core.execute(
        `INSERT INTO w SELECT g, g % 10, ${cols
          .map((_, i) => `repeat('v', g % ${String(i + 3)} * 9) || g`)
          .join(", ")} FROM generate_series(1, 400) s(g)`,
      );
      await core.execute("INSERT INTO l SELECT g, g % 7, g % 9 FROM generate_series(1, 100) s(g)");
      await core.execute("INSERT INTO l2 SELECT g, g FROM generate_series(1, 100) s(g)");

      const ordinaryExecutor = createExecutor({ lateSort: false });
      const runWithEvents = async (
        prepared: PreparedPlan,
        governor: Governor,
        cacheEnabled: boolean,
      ): Promise<{ rows: number; events: PlanSizingEvent[] }> => {
        const events: PlanSizingEvent[] = [];
        const snapshot = core.harness.path.pin();
        setPlanSizingCacheEnabled(cacheEnabled);
        setPlanSizingObserver((event) => events.push(event));
        try {
          const execution = prepared.execute({
            snapshot,
            statement: null,
            parameters: [],
            statementTime: 0n,
            governor,
            spill: core.spill,
            queryId: queryId++,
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
          return { rows, events };
        } finally {
          setPlanSizingObserver(null);
          setPlanSizingCacheEnabled(true);
          snapshot.release();
        }
      };

      // Force a kept full-form entry, then trigger a PreparationWouldWait + regrow overCap refusal
      // so the second attempt re-enters sizeSources with runtime.leastJoins === true while the
      // full-form entry is still valid in the cache and servable room is ample.
      const verifyRefusalBypassesCache = async (
        label: string,
        prepared: PreparedPlan,
        expectedHasFallback: boolean,
        capMiB: number,
      ): Promise<{ fullBytes: number; leastBytes: number; rows: number }> => {
        const cap = capMiB * MIB;
        const gov1 = new Governor(cap);
        const warm1 = await runWithEvents(prepared, gov1, true);
        expect(warm1.events, `${label}: warm1`).toHaveLength(1);
        expect(warm1.events[0]?.hit, `${label}: warm1 miss`).toBe(false);
        expect(warm1.events[0]?.hasFallback, `${label}: warm1 hasFallback`).toBe(
          expectedHasFallback,
        );
        expect(warm1.events[0]?.leastJoins, `${label}: warm1 leastJoins`).toBe(false);
        const fullBytes = warm1.events[0]?.requiredBytes ?? 0;
        expect(fullBytes, `${label}: fullBytes > 0`).toBeGreaterThan(0);

        const warm2 = await runWithEvents(prepared, gov1, true);
        expect(warm2.events, `${label}: warm2`).toHaveLength(1);
        expect(warm2.events[0]?.hit, `${label}: warm2 hit`).toBe(true);
        expect(warm2.events[0]?.requiredBytes, `${label}: warm2 bytes`).toBe(fullBytes);
        if (expectedHasFallback) reach.reach("late full cached");

        const runRefusal = async (cacheEnabled: boolean) => {
          const gov = new Governor(cap);
          let permBytes = 0;
          const unregister = gov.registerPermanent(() => permBytes, "perm-held");
          let grew = false;
          let releasedAfterLeast = false;
          const reserveSpy = vi
            .spyOn(QueryRuntime.prototype, "reserve")
            .mockImplementation(function (this: QueryRuntime, entries) {
              if (!grew) {
                grew = true;
                const needed = this.requiredBytes(entries);
                const free = gov.capBytes - gov.usedBytes;
                const blockBytes = Math.max(0, free - needed + 4096);
                return (async () => {
                  const [blocker] = await gov.admitGroup({
                    label: "blocker",
                    includesProgress: true,
                    grants: [{ label: "blocker", minimumBytes: blockBytes, spillable: false }],
                  });
                  try {
                    await reserve.call(this, entries);
                  } catch (error) {
                    blocker?.close();
                    // Simulate lifetime memory growing while preparation restarts so regrow()
                    // gets MemoryAdmissionError(overCap) and switches the retry to leastJoins.
                    permBytes = Math.max(0, gov.capBytes - needed + 4096);
                    throw error;
                  }
                  blocker?.close();
                })();
              }
              return reserve.call(this, entries);
            });
          const leastSpy = vi
            .spyOn(QueryRuntime.prototype, "takeLeastJoins")
            .mockImplementation(function (this: QueryRuntime) {
              const changed = takeLeastJoins.call(this);
              if (changed && !releasedAfterLeast) {
                releasedAfterLeast = true;
                // Release permanent pressure right after regrow flips leastJoins = true so the
                // restarted attempt has ample room where the cached full-form entry would pass
                // applyAndCheckHeadroom if not guarded by !runtime.leastJoins.
                permBytes = 0;
              }
              return changed;
            });
          try {
            const out = await runWithEvents(prepared, gov, cacheEnabled);
            expect(grew, `${label}: grew`).toBe(true);
            expect(releasedAfterLeast, `${label}: flipped leastJoins`).toBe(true);
            return out;
          } finally {
            reserveSpy.mockRestore();
            leastSpy.mockRestore();
            permBytes = 0;
            unregister();
            expect(gov.usedBytes).toBe(0);
          }
        };

        const cachedRefusal = await runRefusal(true);
        const freshRefusal = await runRefusal(false);
        expect(cachedRefusal.rows, `${label}: refusal rows`).toBe(warm1.rows);
        expect(freshRefusal.rows, `${label}: fresh refusal rows`).toBe(warm1.rows);
        expect(
          cachedRefusal.events.length,
          `${label}: at least two sizing events`,
        ).toBeGreaterThanOrEqual(2);
        const retryEvent = cachedRefusal.events.at(-1);
        const freshRetryEvent = freshRefusal.events.at(-1);
        expect(retryEvent, `${label}: retry event`).toBeDefined();
        expect(freshRetryEvent, `${label}: fresh retry event`).toBeDefined();
        expect(retryEvent?.hit, `${label}: least retry must not read cache`).toBe(false);
        expect(retryEvent?.leastJoins, `${label}: retry leastJoins`).toBe(true);
        expect(retryEvent?.hasFallback, `${label}: retry hasFallback`).toBe(expectedHasFallback);
        expect(retryEvent?.requiredBytes, `${label}: least bytes < full bytes`).toBeLessThan(
          fullBytes,
        );
        expect(
          retryEvent !== undefined &&
            freshRetryEvent !== undefined &&
            sameSizingEvent(retryEvent, freshRetryEvent),
          `${label}: least retry matches fresh sizing`,
        ).toBe(true);
        if (expectedHasFallback) reach.reach("late least bypasses cache after refusal");
        else reach.reach("ordinary least bypasses cache");

        // Confirm the least-form run did not write to or overwrite the kept full-form cache entry.
        const afterLeast = await runWithEvents(prepared, gov1, true);
        expect(afterLeast.events, `${label}: afterLeast`).toHaveLength(1);
        expect(afterLeast.events[0]?.hit, `${label}: full cache still intact`).toBe(true);
        expect(afterLeast.events[0]?.leastJoins, `${label}: full leastJoins false`).toBe(false);
        expect(afterLeast.events[0]?.requiredBytes, `${label}: full bytes preserved`).toBe(
          fullBytes,
        );
        expect(gov1.usedBytes).toBe(0);
        return { fullBytes, leastBytes: retryEvent?.requiredBytes ?? 0, rows: warm1.rows };
      };

      for (const outer of [false, true]) {
        const sql = lateSql(outer ? 8 : 4, outer);
        const lowered = core.lowerer.lower(sql, core.context());
        if (lowered.kind !== "query") throw new Error("expected query plan");
        const latePrepared = core.executor.prepare(lowered.plan);
        const ordPrepared = ordinaryExecutor.prepare(lowered.plan);

        // 1 & 2: Late full kept in cache -> refusal -> late least bypasses cache.
        const lateRes = await verifyRefusalBypassesCache(
          `late(outer=${String(outer)})`,
          latePrepared,
          true,
          1024,
        );

        // 3 & 4: Ordinary full kept in cache -> refusal -> ordinary least bypasses cache.
        const ordRes = await verifyRefusalBypassesCache(
          `ordinary(outer=${String(outer)})`,
          ordPrepared,
          false,
          1024,
        );
        expect(ordRes.rows).toBe(lateRes.rows);

        // 5: Step-down from late plan to ordinary plan (both via refusal and, for outer=true,
        // while sized via resetSizing): ordinary plan must start with leastJoins=false and match
        // fresh ordinary sizing, never inheriting late's cached size or leastJoins=true.
        const stepDownViaRefusal = async (cacheEnabled: boolean) => {
          const cap = 64 * MIB;
          const gov = new Governor(cap);
          const held = await gov.admit({
            label: "stepdown-held",
            minimumBytes: 0,
            spillable: true,
          });
          const unregister = gov.registerPermanent(() => held.held, "stepdown-held", held);
          let grew = false;
          const reserveSpy = vi
            .spyOn(QueryRuntime.prototype, "reserve")
            .mockImplementation(function (this: QueryRuntime, entries) {
              if (!grew && this.reservationFallback !== null) {
                grew = true;
                const needed = this.requiredBytes(entries);
                const free = gov.capBytes - gov.usedBytes;
                const maxGrow = gov.capBytes - gov.reserveBytes - gov.usedBytes - 4096;
                // Leave less than late least form so late is refused even in its least form
                // and steps down to the ordinary plan.
                const desiredFree = Math.max(gov.reserveBytes + 4096, needed - 8 * MIB);
                const grow = Math.min(maxGrow, Math.max(0, free - desiredFree));
                if (grow > 0) expect(held.tryGrow(grow)).toBe(true);
              }
              return reserve.call(this, entries);
            });
          try {
            return await runWithEvents(latePrepared, gov, cacheEnabled);
          } finally {
            reserveSpy.mockRestore();
            unregister();
            held.close();
            expect(gov.usedBytes).toBe(0);
          }
        };
        const steppedCached = await stepDownViaRefusal(true);
        const steppedFresh = await stepDownViaRefusal(false);
        expect(steppedCached.rows).toBe(lateRes.rows);
        const ordEvent = steppedCached.events.find((e) => !e.hasFallback);
        const ordFreshEvent = steppedFresh.events.find((e) => !e.hasFallback);
        expect(ordEvent, `stepdown(outer=${String(outer)}): ordinary event`).toBeDefined();
        expect(ordEvent?.leastJoins, `stepdown(outer=${String(outer)}): ordinary full`).toBe(false);
        expect(
          ordEvent !== undefined &&
            ordFreshEvent !== undefined &&
            sameSizingEvent(ordEvent, ordFreshEvent),
          `stepdown(outer=${String(outer)}): matches fresh ordinary`,
        ).toBe(true);
        reach.reach("ordinary full after step-down");

        if (outer) {
          // Step-down while sized: late enters leastJoins=true, still exceeds servable, then
          // finishSized() calls runtime.resetSizing() and runs fallback (ordinary) with leastJoins=false.
          const runSizedStepDown = async (cacheEnabled: boolean, targetFree: number) => {
            const cap = 48 * MIB;
            const gov = new Governor(cap);
            const held = await gov.admit({ label: "sized-held", minimumBytes: 0, spillable: true });
            const unregister = gov.registerPermanent(() => held.held, "sized-held", held);
            expect(held.tryGrow(cap - targetFree)).toBe(true);
            try {
              return await runWithEvents(latePrepared, gov, cacheEnabled);
            } catch (error) {
              if (error instanceof MemoryAdmissionError) return null;
              throw error;
            } finally {
              unregister();
              held.close();
              expect(gov.usedBytes).toBe(0);
            }
          };
          // Sweep free memory between 10 MiB and 28 MiB to hit sized step-down into ordinary full
          // (and ordinary least when tight) while both caches are warm.
          let sawSizedOrdFull = false;
          for (const targetFreeMiB of [26, 22, 18, 14, 11]) {
            const targetFree = targetFreeMiB * MIB;
            const sizedCached = await runSizedStepDown(true, targetFree);
            const sizedFresh = await runSizedStepDown(false, targetFree);
            if (sizedCached === null || sizedFresh === null) {
              expect(sizedCached).toBe(sizedFresh);
              continue;
            }
            expect(sizedCached.rows).toBe(lateRes.rows);
            const ordEv = sizedCached.events.find((e) => !e.hasFallback);
            const ordFreshEv = sizedFresh.events.find((e) => !e.hasFallback);
            if (ordEv === undefined) continue;
            expect(ordFreshEv, `sized(${String(targetFreeMiB)} MiB): fresh ordinary`).toBeDefined();
            if (ordEv.leastJoins) {
              expect(ordEv.hit, `sized(${String(targetFreeMiB)} MiB): least must not hit`).toBe(
                false,
              );
              reach.reach("ordinary least bypasses cache");
            } else {
              sawSizedOrdFull = true;
              reach.reach("ordinary full after step-down");
            }
            expect(
              ordFreshEv !== undefined && sameSizingEvent(ordEv, ordFreshEv),
              `sized(${String(targetFreeMiB)} MiB): ordinary matches fresh`,
            ).toBe(true);
          }
          expect(
            sawSizedOrdFull,
            "sized step-down reached ordinary full with leastJoins=false",
          ).toBe(true);
        }
      }
    } finally {
      vi.restoreAllMocks();
      setPlanSizingObserver(null);
      setPlanSizingCacheEnabled(true);
      await core.close();
    }
  });

  it("does not cache stale sizing when a flush publishes rows during a cold read of another table", async () => {
    reach.beginHistory();
    const cases: ReadonlyArray<readonly [string, string]> = [
      ["union", "SELECT id, body FROM a UNION ALL SELECT id, tag FROM b"],
      ["unionRev", "SELECT id, tag FROM b UNION ALL SELECT id, body FROM a"],
      ["join", "SELECT a.id, a.body, b.tag FROM a JOIN b ON b.id = a.b_id"],
      ["joinRev", "SELECT a.id, a.body, b.tag FROM b JOIN a ON b.id = a.b_id"],
      [
        "agg",
        "SELECT b.tag, count(*)::int AS n, max(a.body) AS m FROM a JOIN b ON b.id = a.b_id GROUP BY b.tag",
      ],
      [
        "sort",
        "SELECT a.id, a.body, b.tag FROM a LEFT JOIN b ON b.id = a.b_id ORDER BY a.body, a.id",
      ],
    ];

    for (const [name, sql] of cases) {
      for (const width of [200_000, 8192, 10]) {
        for (const capMiB of [256, 32]) {
          const core = await new StorageCore(1 << 16).open();
          try {
            await core.execute("CREATE TABLE b (id INTEGER PRIMARY KEY, tag TEXT)");
            await core.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, b_id INTEGER, body TEXT)");
            await core.writeBatch(
              "insertBatch",
              "b",
              Array.from({ length: 12 }, (_, i) => ({ id: i + 1, tag: `t${String(i)}` })),
            );
            await core.harness.path.recycleLog();
            await core.reopen();
            await core.writeBatch(
              "insertBatch",
              "a",
              Array.from({ length: 24 }, (_, i) => ({
                id: i + 1,
                b_id: (i % 12) + 1,
                body: String.fromCharCode(97 + i).repeat(width),
              })),
            );

            const space = core.harness.space;
            const origRead = space.read.bind(space);
            let armed = true;
            let flushed = 0;
            vi.spyOn(space, "read").mockImplementation(async (...args) => {
              if (armed) {
                armed = false;
                await core.harness.path.recycleLog();
                flushed++;
              }
              return origRead(...args);
            });

            const gov = new Governor(capMiB * MIB);
            const plan = core.prepare(sql);
            let queryId = 1;
            const runOn = async (
              snap: ReturnType<StorageCore["harness"]["path"]["pin"]>,
              cacheEnabled: boolean,
            ): Promise<RunOutcome> =>
              runPrepared(core, plan, [], gov, queryId++, cacheEnabled, snap);

            // Pin one snapshot across the mid-sizing flush so `a` stays a MemorySegmentView whose
            // memtable is now published, then also check a fresh snapshot pinned after the flush.
            const label = `${name} width=${String(width)} cap=${String(capMiB)}`;
            const snapBefore = core.harness.path.pin();
            try {
              const first = await runOn(snapBefore, true);
              const sameSnapCached = await runOn(snapBefore, true);
              const sameSnapFresh = await runOn(snapBefore, false);
              expect(flushed, `${label}: flush fired during cold read`).toBe(1);
              assertSizingMatches(sameSnapCached, sameSnapFresh, `${label} same-snapshot`);
              expect(sameSnapCached.event?.hit, `${label}: published memtable must not hit`).toBe(
                false,
              );
              if (first.event !== null && sameSnapFresh.event !== null) {
                reach.reach("flush during cold read");
              }
            } finally {
              snapBefore.release();
            }

            const snapAfter = core.harness.path.pin();
            try {
              const afterCached = await runOn(snapAfter, true);
              const afterFresh = await runOn(snapAfter, false);
              const afterCached2 = await runOn(snapAfter, true);
              assertSizingMatches(afterCached, afterFresh, `${label} post-flush`);
              assertSizingMatches(afterCached2, afterFresh, `${label} post-flush repeat`);
            } finally {
              snapAfter.release();
            }
            expect(gov.usedBytes, `${label}: no memory leak`).toBe(0);
          } finally {
            vi.restoreAllMocks();
            await core.close();
          }
        }
      }
    }
  });
});
