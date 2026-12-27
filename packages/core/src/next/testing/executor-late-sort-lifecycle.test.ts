/** Late fetch keeps the ordinary query's admission, cancellation and pinned-view laws. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, LATE_SORT_CAP_REACH, LATE_SORT_RESULT_REACH } from "../../testing/reach.js";
import { Governor } from "../memory/governor.js";
import { ChunkReader } from "../page/reader.js";
import type { ExecuteRequest, Execution, PreparedPlan } from "../exec/executor.js";
import { LateFetchOperator } from "../exec/late-fetch.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import type { Snapshot } from "../access/snapshot.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";
import { createExecutor } from "../exec/create.js";
import { MemoryAdmissionError } from "../memory-values.js";

const MiB = 1024 * 1024;
function request(core: StorageCore, snapshot: Snapshot, governor: Governor): ExecuteRequest {
  return {
    snapshot,
    statement: null,
    parameters: [],
    statementTime: 0n,
    governor,
    spill: core.spill,
    queryId: 700,
    sequences: null,
    sequenceSession: null,
    returning: "atExecuted",
    reads: { open: (pages, chunk, options) => ChunkReader.open(pages, chunk, options) },
  };
}
async function rows(execution: Execution, prepared: PreparedPlan) {
  const result: Array<Record<string, unknown>> = [];
  for (;;) {
    const frame = await execution.results.next();
    if (frame === null) break;
    try {
      result.push(
        ...oracleRows({
          columns: prepared.columns,
          batches: [
            {
              length: frame.payload.rowCount,
              selection: null,
              columns: frame.payload.columns.map((v, i) => {
                if (v.form !== "flat") throw new Error("owned flat frame");
                const type = prepared.columns[i]?.type;
                if (!type) throw new Error("missing result type");
                return { ...v, type };
              }),
            },
          ],
        }),
      );
    } finally {
      frame.release();
    }
  }
  await execution.executed;
  await execution.delivered;
  return result;
}

async function withTopNRows(
  cap: number,
  width: number,
  count: number,
  firstPayload: boolean,
  check: (core: StorageCore, input: ReadonlyArray<Record<string, unknown>>) => Promise<void>,
  options: {
    /** A second sort key column, `g`. */
    generated?: boolean;
    /** Tables an INSERT … SELECT writes: `u` shaped like `t`, and `v (x, p, q)`. */
    targets?: boolean;
    /** Run every statement on the ordinary recipe (late sort off). */
    ordinary?: boolean;
  } = {},
): Promise<void> {
  const { generated = false, targets = false, ordinary = false } = options;
  const core = new StorageCore(128),
    governor = new Governor(cap);
  (core.harness as { governor: Governor }).governor = governor;
  if (ordinary) (core as { executor: unknown }).executor = createExecutor({ lateSort: false });
  await core.open();
  try {
    const payload = Array.from({ length: width }, (_, i) => `c${String(i)}`);
    const textBytes = firstPayload ? 1_100_000 : 0;
    const columns = firstPayload
      ? [
          "h TEXT",
          "c0 TEXT",
          "id INT PRIMARY KEY",
          "f INT",
          ...payload.slice(1).map((c) => `${c} INT`),
        ]
      : ["id INT PRIMARY KEY", "f INT", "h TEXT", ...payload.map((c) => `${c} TEXT`)];
    if (generated) columns.push("g INT");
    const input = Array.from({ length: count }, (_, id) => ({
      id,
      f: (id * 31) % 19,
      ...(generated ? { g: (id * 29) % 23 } : {}),
      h: id === 0 && textBytes > 0 ? "h".repeat(textBytes) : `h${String(id)}`,
      ...Object.fromEntries(
        payload.map((name, i) => [
          name,
          firstPayload && i !== 0
            ? i * 1000 + id
            : id === 0 && i === 0 && textBytes > 0
              ? "c".repeat(textBytes)
              : `${String(i)}/${String(id)}`,
        ]),
      ),
    }));
    await core.execute(`CREATE TABLE t (${columns.join(",")})`);
    if (targets) {
      await core.execute(`CREATE TABLE u (${columns.join(",")})`);
      await core.execute("CREATE TABLE v (x INT, p TEXT, q TEXT)");
    }
    await core.writeBatch("insertBatch", "t", input);
    await core.harness.path.recycleLog();
    await core.harness.path.quiesce();
    await check(core, input);
  } finally {
    await core.close();
  }
  expect(governor.usedBytes).toBe(0);
}

async function query(core: StorageCore, sql: string) {
  const result = await core.execute(sql);
  if (!("batches" in result)) throw new Error("Expected rows");
  return oracleRows(result);
}

function topN(core: StorageCore, projection: string, order: string) {
  return query(core, `SELECT ${projection} FROM t ${order}`);
}

/** Peak credit per grant label (without its query prefix) while `run` executes. */
async function credit(
  run: () => Promise<void>,
): Promise<((label: string) => number) & { labels: readonly string[] }> {
  const held = new Map<string, number>(),
    peak = new Map<string, number>();
  Governor.observeHoldings = (grant, delta) => {
    const label = grant.label.replace(/^query#\d+\//, "");
    const now = (held.get(label) ?? 0) + delta;
    held.set(label, now);
    peak.set(label, Math.max(peak.get(label) ?? 0, now));
  };
  try {
    await run();
  } finally {
    Governor.observeHoldings = null;
  }
  return Object.assign((label: string) => peak.get(label) ?? 0, { labels: [...peak.keys()] });
}

/**
 * Whether `sql` ran the late recipe, from the grants it took: late sort numbers its key sort,
 * restore sort and fetch above every operator of the lowered plan; the ordinary recipe takes
 * grants only for plan operators.
 */
function ranLate(core: StorageCore, sql: string, labels: readonly string[]): boolean {
  const lowered = core.lowerer.lower(sql, core.context());
  if (lowered.kind !== "query" && lowered.kind !== "modify") throw new Error("Expected a plan");
  let top = -1;
  const visit = (node: unknown): void => {
    if (node === null || typeof node !== "object" || ArrayBuffer.isView(node)) return;
    const { op, id } = node as { op?: unknown; id?: unknown };
    if (typeof op === "string" && typeof id === "number") top = Math.max(top, id);
    for (const value of Object.values(node)) visit(value);
  };
  visit(lowered.plan.root);
  return labels.some((label) => Number(/^[a-zA-Z]+#(\d+)\//.exec(label)?.[1] ?? -1) > top);
}

function expectedTopN(
  input: ReadonlyArray<Record<string, unknown>>,
  descending: boolean,
  limit: number,
  key = "f",
) {
  return [...input]
    .sort(
      (a, b) =>
        (descending ? -1 : 1) * (Number(a[key]) - Number(b[key])) || Number(a.id) - Number(b.id),
    )
    .slice(0, limit);
}

it("returns the same wide Top-N before and after a narrow Top-N on one database", async () => {
  // At this cap the cold late-fetch minimum fits. The narrow query leaves enough
  // resident storage to make the next wide query take the result-sizing retry.
  await withTopNRows(47_080_000, 180, 129, false, async (core, input) => {
    const order = "ORDER BY f DESC,id LIMIT 7",
      expected = expectedTopN(input, true, 7);
    await expect(topN(core, "*", order), "before narrow Top-N").resolves.toEqual(expected);
    expect(await topN(core, "id,f,h", order)).toEqual(
      expected.map(({ id, f, h }) => ({ id, f, h })),
    );
    await expect(topN(core, "*", order), "after narrow Top-N").resolves.toEqual(expected);
  });
});

it.each(
  seedsFor("next-executor-late-sort-result-order", [0xd109, 0xd10a]).flatMap((seed) =>
    (["in range", "out of range"] as const).map((layout) => ({ seed, layout })),
  ),
)(
  "sizes the current Top-N projection with $layout payload ordinals (seed $seed)",
  async ({ seed, layout }) => {
    const firstPayload = layout === "in range";
    const reach = createReach(`late sort result sizing (${layout})`, LATE_SORT_RESULT_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 175, max: 185 }),
        fc.integer({ min: 128, max: 144 }),
        fc.integer({ min: 4, max: 12 }),
        fc.constantFrom("f", "g"),
        fc.boolean(),
        fc.boolean(),
        fc.boolean(),
        fc.constantFrom("top-n", "outer sort", "join repeat"),
        async (width, count, limit, key, wideFirst, higherCap, precharge, consumer) => {
          reach.beginHistory();
          // An outer consumer adds its own fixed buffers above the late fetch.
          const base = consumer !== "top-n" ? 128 : firstPayload ? 62 : 39;
          const cap = (base + (higherCap ? 3 : 0)) * MiB;
          await withTopNRows(
            cap,
            width,
            count,
            firstPayload,
            async (core, input) => {
              // Descending order selects small rows. The declared envelope must still cover
              // the large row because admission cannot assume the sort's winners in advance.
              const order = `ORDER BY ${key} DESC,id LIMIT ${String(limit)}`;
              const expected = expectedTopN(input, true, limit, key);
              const narrow = async (alias: boolean) => {
                if (alias)
                  expect(await topN(core, "h AS payload,id AS chosen", order)).toEqual(
                    expected.map(({ id, h }) => ({ payload: h, chosen: id })),
                  );
                else
                  expect(await topN(core, `id,${key},h`, order)).toEqual(
                    expected.map((row) => ({ id: row.id, [key]: row[key], h: row.h })),
                  );
              };
              let lateRuns = 0;
              const wide = async () => {
                const governor = core.harness.governor;
                let cached = 0;
                const evict = () => {
                  const bytes = cached;
                  cached = 0;
                  if (bytes > 0) cache.release(bytes);
                  return bytes;
                };
                const cache = governor.registerCache({
                  get evictableBytes() {
                    return cached;
                  },
                  evict,
                });
                const sub = `(SELECT * FROM t ${order}) s`;
                const first = input[0];
                const utf8 = (value: unknown) => new TextEncoder().encode(String(value)).byteLength;
                try {
                  if (precharge) {
                    // Model evictable one-MiB pages already charged before query sizing.
                    expect(cache.charge(4 * MiB)).toBe(true);
                    cached = 4 * MiB;
                  }
                  if (consumer === "top-n") {
                    const peak = await credit(async () => {
                      expect(await topN(core, "*", order)).toEqual(expected);
                    });
                    if (ranLate(core, `SELECT * FROM t ${order}`, peak.labels)) lateRuns++;
                    if (firstPayload)
                      expect(
                        peak("result/minimum") + peak("result/progress"),
                        "result credit must cover both UTF-8 payloads",
                      ).toBeGreaterThanOrEqual(utf8(first?.h) + utf8(first?.c0));
                  } else if (consumer === "join repeat") {
                    const sql = `SELECT s.id AS x,s.c0 AS p,s.c0 AS q FROM ${sub} JOIN t u ON s.id=u.id ORDER BY 1`;
                    const peak = await credit(async () => {
                      expect(await query(core, sql)).toEqual(
                        expected
                          .map((row) => ({ x: row.id, p: row.c0, q: row.c0 }))
                          .sort((a, b) => Number(a.x) - Number(b.x)),
                      );
                    });
                    if (ranLate(core, sql, peak.labels)) lateRuns++;
                    if (firstPayload)
                      expect(
                        peak("result/minimum") + peak("result/progress"),
                        "result credit must cover the payload twice",
                      ).toBeGreaterThanOrEqual(2 * utf8(first?.c0));
                  } else {
                    // Memory rule 2: the outer sort holds the same fetched rows over either
                    // recipe, so it is charged at least as over the ordinary recipe.
                    const sql = `SELECT * FROM ${sub} ORDER BY c0,id`;
                    const sorted = [...expected].sort(
                      (a, b) =>
                        (String(a.c0) < String(b.c0) ? -1 : String(a.c0) > String(b.c0) ? 1 : 0) ||
                        Number(a.id) - Number(b.id),
                    );
                    const prepared = core.prepare(sql);
                    const root = prepared.plan.root;
                    expect(root.op).toBe("sort");
                    const lane = (peak: (label: string) => number) =>
                      peak(`sort#${String(root.id)}/minimum`) +
                      peak(`sort#${String(root.id)}/progress`);
                    const late = await credit(async () => {
                      expect(await query(core, sql)).toEqual(sorted);
                    });
                    const control = createExecutor({ lateSort: false }).prepare(prepared.plan);
                    const snapshot = core.harness.path.pin();
                    const ordinary = await credit(async () => {
                      try {
                        expect(
                          await rows(control.execute(request(core, snapshot, governor)), control),
                        ).toEqual(sorted);
                      } finally {
                        snapshot.release();
                      }
                    });
                    if (ranLate(core, sql, late.labels)) lateRuns++;
                    expect(lane(ordinary)).toBeGreaterThan(0);
                    expect(lane(late), "outer sort credit over late fetch").toBeGreaterThanOrEqual(
                      lane(ordinary),
                    );
                  }
                } finally {
                  evict();
                  cache.unregister();
                }
              };
              if (wideFirst) {
                await wide();
                await narrow(true);
                await wide();
                reach.reach("wide narrow wide");
              } else {
                await narrow(false);
                await wide();
                await narrow(true);
                reach.reach("narrow wide narrow");
              }
              if (lateRuns > 0) reach.reach("late recipe");
              reach.reach(key === "f" ? "order by f" : "order by g");
              reach.reach(higherCap ? "higher cap" : "lower cap");
              reach.reach(precharge ? "precharged pages" : "no extra pages");
              reach.reach(width < 180 ? "fewer projected columns" : "more projected columns");
              reach.reach(consumer);
            },
            { generated: true },
          );
        },
      ),
      { seed, numRuns: 10, includeErrorInReport: true },
    );
    reach.assertReached();
  },
  60000,
);

type Consumer = "outer sort" | "join repeat" | "insert outer sort" | "insert join repeat";

/**
 * Runs a consumer over a late Top-N on a fresh database at `cap` and checks what it serves.
 * `ordinary` runs the same statement with late sort off. `late` reports the recipe that ran.
 */
async function consumerAtCap(
  cap: number,
  shape: { width: number; count: number; limit: number; inRange: boolean; descending: boolean },
  consumer: Consumer,
  ordinary = false,
): Promise<{ served: boolean; late: boolean }> {
  const outcome = { served: false, late: false };
  await withTopNRows(
    cap,
    shape.width,
    shape.count,
    shape.inRange,
    async (core, input) => {
      const direction = shape.descending ? "DESC" : "ASC";
      const sub = `(SELECT * FROM t ORDER BY f ${direction},id LIMIT ${String(shape.limit)}) s`;
      const top = expectedTopN(input, shape.descending, shape.limit);
      const byId = [...top].sort((a, b) => Number(a.id) - Number(b.id));
      const repeated = byId.map((row) => ({ x: row.id, p: row.c0, q: row.c0 }));
      const sql = {
        "outer sort": `SELECT * FROM ${sub} ORDER BY c0,id`,
        "join repeat": `SELECT s.id AS x,s.c0 AS p,s.c0 AS q FROM ${sub} JOIN t w ON s.id=w.id ORDER BY 1`,
        // A modification runs in its writer turn; its spool's row step sits beside the window.
        "insert outer sort": `INSERT INTO u SELECT * FROM ${sub} ORDER BY c0,id`,
        "insert join repeat": `INSERT INTO v SELECT s.id,s.c0,s.c0 FROM ${sub} JOIN t w ON s.id=w.id ORDER BY 1`,
      }[consumer];
      try {
        const peak = await credit(async () => {
          if (consumer === "outer sort")
            expect(await query(core, sql)).toEqual(
              [...top].sort(
                (a, b) =>
                  (String(a.c0) < String(b.c0) ? -1 : String(a.c0) > String(b.c0) ? 1 : 0) ||
                  Number(a.id) - Number(b.id),
              ),
            );
          else if (consumer === "join repeat") expect(await query(core, sql)).toEqual(repeated);
          else await core.execute(sql);
        });
        outcome.served = true;
        outcome.late = ranLate(core, sql, peak.labels);
      } catch (error) {
        if (!(error instanceof MemoryAdmissionError)) throw error;
        return;
      }
      if (consumer === "insert outer sort")
        expect(await query(core, "SELECT id,c0,h FROM u ORDER BY id")).toEqual(
          byId.map(({ id, c0, h }) => ({ id, c0, h })),
        );
      if (consumer === "insert join repeat")
        expect(await query(core, "SELECT x,p,q FROM v ORDER BY x")).toEqual(repeated);
    },
    { generated: true, targets: consumer.startsWith("insert"), ordinary },
  );
  return outcome;
}

it("keeps the late recipe over an outer sort only where admission can grant it", async () => {
  // The late recipe peaks at about 80.7 MB of governed memory here (owner holdings included),
  // the ordinary one at about 69.7 MB. At 76 MiB (79.7 MB) admission cannot grant the late recipe,
  // so the ordinary one serves it; from 77 MiB it runs late. (Before c11261110/c3c89da4c sized
  // against `servableNow` and held two copies of each value under tight headroom, late peaked at
  // 85.1 MB and the switch was between 80 and 84 MiB.)
  const shape = { width: 180, count: 136, limit: 7, inRange: true, descending: true };
  for (const [mib, late] of [
    [72, false],
    [76, false],
    [80, true],
    [88, true],
    [96, true],
  ] as const)
    expect(await consumerAtCap(mib * MiB, shape, "outer sort"), `${String(mib)} MiB`).toEqual({
      served: true,
      late,
    });
});

it("serves an INSERT … SELECT over late Top-N where its ordinary recipe is served", async () => {
  // The spool's row step (about 8.9 MB here) is admitted beside the result window. Counting the
  // larger of the two instead left the late recipe 2.9 MB short of its reservation at 105–107 MiB.
  const shape = { width: 180, count: 136, limit: 7, inRange: true, descending: true };
  expect(await consumerAtCap(106 * MiB, shape, "insert outer sort", true)).toEqual({
    served: true,
    late: false,
  });
  expect((await consumerAtCap(106 * MiB, shape, "insert outer sort")).served).toBe(true);
});

it.each(seedsFor("next-executor-late-sort-cap-monotone", [0xd10b, 0xd10c]))(
  "serves a consumer over late Top-N wherever its ordinary recipe is served (seed %i)",
  async (seed) => {
    const reach = createReach("late sort cap ladder", LATE_SORT_CAP_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 175, max: 185 }),
        fc.integer({ min: 128, max: 144 }),
        fc.integer({ min: 4, max: 12 }),
        fc.boolean(),
        fc.boolean(),
        fc.constantFrom<Consumer>(
          "outer sort",
          "join repeat",
          "insert outer sort",
          "insert join repeat",
        ),
        fc.integer({ min: 0, max: 7 }),
        async (width, count, limit, inRange, descending, consumer, offset) => {
          reach.beginHistory();
          const shape = { width, count, limit, inRange, descending };
          // Each cap starts from a fresh database: the same memory state at every cap and for
          // both recipes. Late sort is optional (memory/README.md, optional working sets): the
          // statement must be served wherever the ordinary recipe is. Within about 3 MiB of the
          // smallest cap that always serves, either recipe is served or refused by whether the
          // writer's idle credit came back before the statement was sized; so two answers that
          // disagree break the law only when each is that cap's constant answer.
          const caps = Array.from({ length: 9 }, (_, k) => 64 + offset + 8 * k);
          const constantly = async (mib: number, ordinary: boolean, answer: boolean) => {
            for (let again = 0; again < 4; again++)
              if ((await consumerAtCap(mib * MiB, shape, consumer, ordinary)).served !== answer)
                return false;
            return true;
          };
          const served: number[] = [];
          for (const mib of caps) {
            const run = await consumerAtCap(mib * MiB, shape, consumer);
            if (run.served) {
              served.push(mib);
              reach.reach(run.late ? "late recipe" : "generic recipe");
            } else
              expect(
                (await consumerAtCap(mib * MiB, shape, consumer, true)).served &&
                  (await constantly(mib, true, true)) &&
                  (await constantly(mib, false, false)),
                `${String(mib)} MiB: refused where the ordinary recipe is served`,
              ).toBe(false);
          }
          const largest = caps.at(-1) ?? 0;
          expect(served.at(-1), "served at the largest cap").toBe(largest);
          const first = served[0] ?? largest;
          for (const mib of caps.filter((mib) => mib > first && !served.includes(mib)))
            expect(
              (await constantly(first, false, true)) && (await constantly(mib, false, false)),
              `${String(mib)} MiB: refused above ${String(first)} MiB, which serves`,
            ).toBe(false);
          reach.reach(inRange ? "in range" : "out of range");
          reach.reach(descending ? "descending" : "ascending");
          reach.reach(consumer);
          reach.reach(first > 64 + offset ? "refused below" : "served at every cap");
        },
      ),
      { seed, numRuns: 8, includeErrorInReport: true },
    );
    reach.assertReached();
  },
  300000,
);

it.each(seedsFor("next-executor-late-sort-small-cap", [0xd105, 0xd106]))(
  "keeps the generic sort when helper minimums exceed the cap (seed %i)",
  async (seed) => {
    const reach = createReach("late sort small cap", [
      "wide",
      "memory",
      "stored",
      "control-admissible",
      "fallback",
      "rows",
      "released",
    ]);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 180, max: 200 }),
        fc.integer({ min: 32, max: 128 }),
        fc.boolean(),
        async (width, count, memory) => {
          reach.beginHistory();
          const core = await new StorageCore(8192).open(),
            // MemoryReadHint's publication-safe metadata envelope is about 25.6 MiB
            // before output and downstream buffers. Fund the generic memory recipe;
            // the extra late-fetch source/restore minima must still force fallback.
            // The assertions below retain both admission and single-pipeline witnesses.
            governor = new Governor((memory ? 64 : 16) * MiB);
          const names = Array.from({ length: width }, (_, i) => `c${String(i)}`);
          const input: Array<Record<string, number>> = Array.from({ length: count }, (_, i) =>
            Object.fromEntries(
              names.map((name, j) => [name, j === 0 ? (i * 7919) % count : i * 1000 + j]),
            ),
          );
          let execution: Execution | null = null;
          const pin = () => core.harness.path.pin();
          let snapshot: Snapshot | null = null;
          try {
            await core.execute(`CREATE TABLE t(${names.map((n) => `${n} INTEGER`).join(",")})`);
            await core.writeBatch("insertBatch", "t", input);
            if (!memory) {
              await core.harness.path.recycleLog();
              await core.harness.path.quiesce();
            }
            const prepared = core.prepare("SELECT * FROM t ORDER BY c0 DESC,c1 LIMIT 7 OFFSET 5");
            const expected = [...input]
              .sort((a, b) => (b.c0 ?? 0) - (a.c0 ?? 0) || (a.c1 ?? 0) - (b.c1 ?? 0))
              .slice(5, 12);
            const control = createExecutor({ lateSort: false }).prepare(prepared.plan);
            snapshot = pin();
            const fixture = await core.harness.governor.admit({
              label: "late-cap/state",
              minimumBytes: 4096,
              spillable: true,
            });
            try {
              const def = core.harness.path.catalog.tableByName("t");
              if (!def) throw new Error("fixture table");
              const table = await snapshot.table(def.id, { budget: fixture });
              expect(new Set(table.segments.map((segment) => segment.kind))).toEqual(
                new Set([memory ? "memory" : "group"]),
              );
            } finally {
              fixture.close();
            }
            // A cursor keeps its recent rows and needs no publication envelope, so the late fetch
            // fits it; a statement that ends by itself still sizes for the envelope.
            const asked = (view: Snapshot) => ({
              ...request(core, view, governor),
              endsByItself: true as const,
            });
            execution = control.execute(asked(snapshot));
            expect(await rows(execution, control)).toEqual(expected);
            expect(governor.usedBytes).toBe(0);
            snapshot.release();
            reach.reach("control-admissible");
            snapshot = pin();
            execution = prepared.execute(asked(snapshot));
            expect(await rows(execution, prepared)).toEqual(expected);
            expect(
              execution.summary?.profile.operators.filter((op) => op.op === "sort"),
            ).toHaveLength(1);
            expect(execution.summary?.profile.pipelines).toBe(1);
            reach.reach("wide");
            reach.reach(memory ? "memory" : "stored");
            reach.reach("fallback");
            reach.reach("rows");
          } finally {
            execution?.cancel();
            if (execution) await Promise.allSettled([execution.executed, execution.delivered]);
            snapshot?.release();
            await core.close();
            expect(governor.usedBytes).toBe(0);
            reach.reach("released");
          }
        },
      ),
      {
        seed,
        numRuns: 4,
        examples: [
          [200, 128, false],
          [200, 128, true],
        ],
      },
    );
    reach.assertReached();
  },
  120000,
);

it.each(seedsFor("next-executor-late-sort-cancel", [0xd107, 0xd108]))(
  "drains late-fetch reads and result credit on cancellation (seed %i)",
  async (seed) => {
    const reach = createReach("late sort cancellation", [
      "leased-read",
      "held-frame",
      "late",
      "released",
    ]);
    await fc.assert(
      fc.asyncProperty(fc.boolean(), fc.integer({ min: 8, max: 48 }), async (io, limit) => {
        reach.beginHistory();
        const core = await new StorageCore(8192).open(),
          governor = new Governor(64 * MiB);
        const names = Array.from({ length: 24 }, (_, i) => `c${String(i)}`);
        let snapshot: Snapshot | null = null,
          execution: Execution | null = null;
        let wake: (() => void) | undefined;
        const entered = new Promise<void>((resolve) => {
          wake = resolve;
        });
        let keyOpens = 0,
          gated = false;
        let readSignal: AbortSignal | undefined;
        let stopRead: ((reason: unknown) => void) | undefined;
        try {
          await core.execute(`CREATE TABLE t(${names.map((n) => `${n} INTEGER`).join(",")})`);
          await core.writeBatch(
            "insertBatch",
            "t",
            Array.from({ length: 257 }, (_, i) =>
              Object.fromEntries(
                names.map((n, j) => [n, j === 0 ? (i * 7919) % 257 : i * 1000 + j]),
              ),
            ),
          );
          await core.harness.path.recycleLog();
          await core.harness.path.quiesce();
          const table = core.harness.path.catalog.tableByName("t");
          const payloadId = table?.columns[2]?.id;
          if (payloadId === undefined || !table) throw new Error("fixture columns");
          const keys = new Set(table.columns.slice(0, 2).map((c) => c.id));
          const prepared = core.prepare(
            `SELECT * FROM t ORDER BY c0 DESC,c1 LIMIT ${String(limit)}`,
          );
          snapshot = core.harness.path.pin();
          const base = request(core, snapshot, governor);
          execution = prepared.execute({
            ...base,
            resultWindowBytes: 256,
            resultFrameRows: 1,
            reads: {
              open: (pages, chunk, options) => {
                if (keys.has(chunk.columnId)) keyOpens++;
                const opened = ChunkReader.open(pages, chunk, options);
                if (!io || chunk.columnId !== payloadId) return opened;
                const wrap = (reader: Awaited<typeof opened>) =>
                  new Proxy(reader, {
                    get(target, name) {
                      if (name === "load")
                        return async (ids: readonly number[]) => {
                          await target.load(ids);
                          if (gated) return;
                          gated = true;
                          expect(keyOpens).toBeGreaterThanOrEqual(4);
                          reach.reach("late");
                          reach.reach("leased-read");
                          wake?.();
                          await new Promise<void>((_resolve, reject) => {
                            const signal = options.signal;
                            if (!signal) throw new Error("fetch read requires cancellation signal");
                            readSignal = signal;
                            stopRead = reject;
                            const onAbort = () => {
                              const reason: unknown = signal.reason;
                              reject(
                                reason instanceof Error
                                  ? reason
                                  : new Error("fetch read cancelled", { cause: reason }),
                              );
                            };
                            if (signal.aborted) {
                              onAbort();
                              return;
                            }
                            signal.addEventListener("abort", onAbort, {
                              once: true,
                            });
                          });
                        };
                      const value: unknown = Reflect.get(target, name, target);
                      return typeof value === "function" ? (value.bind(target) as unknown) : value;
                    },
                  });
                return opened instanceof Promise ? opened.then(wrap) : wrap(opened);
              },
            },
          });
          if (io) {
            await Promise.race([
              entered,
              execution.executed.then(() => {
                throw new Error("fetch read was not reached");
              }),
            ]);
          } else {
            const frame = await execution.results.next();
            expect(frame).not.toBeNull();
            expect(keyOpens).toBeGreaterThanOrEqual(4);
            reach.reach("late");
            reach.reach("held-frame");
            execution.cancel("held-frame cancellation");
            frame?.release();
          }
          execution.cancel("fetch cancellation");
          if (io)
            expect(readSignal?.aborted, "the leased payload read must be cancelled").toBe(true);
          const settled = await Promise.allSettled([execution.executed, execution.delivered]);
          expect(settled.every((item) => item.status === "rejected")).toBe(true);
          await expect(execution.results.next()).rejects.toMatchObject({
            code: "MINNOW_QUERY_CANCELLED",
          });
          expect(core.spill.bytesInUse).toBe(0);
        } finally {
          execution?.cancel("test cleanup");
          // Drain the test-owned I/O gate even when the cancellation assertion rejects a mutant.
          stopRead?.(new Error("test gate cleanup"));
          if (execution) await Promise.allSettled([execution.executed, execution.delivered]);
          snapshot?.release();
          await core.close();
          expect(governor.usedBytes).toBe(0);
          reach.reach("released");
        }
      }),
      {
        seed,
        numRuns: 4,
        examples: [
          [true, 8],
          [false, 8],
        ],
      },
    );
    reach.assertReached();
  },
  120000,
);

it("uses late Top-N for text, timestamptz, decimal, uuid keys and parameterized LIMIT with PGlite parity", async () => {
  const pg = await PGlite.create();
  const db = await MinnowDatabase.open({
    backend: new MemoryBackend(),
    memoryLimitBytes: 64 << 20,
  });
  try {
    const extraCols = Array.from({ length: 15 }, (_, i) =>
      i % 2 === 0 ? `t${String(i)} TEXT` : `i${String(i)} INT`,
    );
    const ddl = `CREATE TABLE wide_keys (id TEXT PRIMARY KEY, dt TIMESTAMPTZ, n NUMERIC(12, 4), u UUID, k TEXT, ${extraCols.join(", ")})`;
    await db.execute(ddl);
    await pg.exec(ddl);

    const baseMs = Date.UTC(2024, 0, 1);
    const vals: string[] = [];
    for (let r = 0; r < 120; r++) {
      const id = `'row_${String(r).padStart(4, "0")}'`;
      const dt =
        r % 11 === 0
          ? "NULL"
          : `'${new Date(baseMs + ((r * 7919) % 10_000) * 1000).toISOString()}'::timestamptz`;
      const n =
        r % 9 === 0
          ? "NULL"
          : `${String(((r * 31) % 500) - 250)}.${String((r * 13) % 10000).padStart(4, "0")}`;
      const hex = ((r * 2654435761) >>> 0).toString(16).padStart(8, "0");
      const u = `'${hex}-0000-4000-8000-${String(r).padStart(12, "0")}'::uuid`;
      const k = r % 7 === 0 ? "NULL" : `'k_${String((r * 17) % 23).padStart(2, "0")}'`;
      const extras = extraCols.map((_, i) =>
        (r + i) % 3 === 0
          ? "NULL"
          : i % 2 === 0
            ? `'p${String(i)}_${String(r)}'`
            : String(r * 10 + i),
      );
      vals.push(`(${[id, dt, n, u, k, ...extras].join(", ")})`);
    }
    const ins1 = `INSERT INTO wide_keys VALUES ${vals.slice(0, 80).join(", ")}`;
    const ins2 = `INSERT INTO wide_keys VALUES ${vals.slice(80).join(", ")}`;
    await db.execute(ins1);
    await pg.exec(ins1);
    await db.compact();
    await db.execute(ins2);
    await pg.exec(ins2);

    let latePush = 0;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with receiver
    const origPush = LateFetchOperator.prototype.push;
    const spyPush = vi.spyOn(LateFetchOperator.prototype, "push").mockImplementation(function (
      this: LateFetchOperator,
      batch,
      transfer,
    ) {
      latePush += 1;
      return origPush.call(this, batch, transfer);
    });
    try {
      const check = async (
        sql: string,
        params: ReadonlyArray<number | null>,
        expectLate: boolean,
      ) => {
        latePush = 0;
        const actual = (await db.query(sql, [...params])).tuples();
        const expected = (await pg.query<unknown[]>(sql, [...params], { rowMode: "array" })).rows;
        expect(actual.length, sql).toBe(expected.length);
        // Compare normalized string representation so Date/TIMESTAMPTZ formatting matches PGlite.
        const norm = (row: unknown[]) =>
          row.map((v) =>
            v instanceof Date
              ? v.toISOString()
              : v === null
                ? null
                : typeof v === "string"
                  ? v.replace(/(\.\d{3})000Z$/, "$1Z")
                  : typeof v === "number" || typeof v === "boolean" || typeof v === "bigint"
                    ? String(v)
                    : JSON.stringify(v),
          );
        expect(actual.map(norm), sql).toEqual(expected.map(norm));
        expect(latePush > 0, `${sql} params=${JSON.stringify(params)}`).toBe(expectLate);
      };

      const qDtId = "SELECT * FROM wide_keys ORDER BY dt DESC NULLS LAST, id ASC LIMIT $1";
      await check(qDtId, [15], true);
      await check(qDtId, [0], false);
      // LIMIT NULL and LIMIT > BATCH_ROWS must fall back cleanly to ordinary sort and return all rows.
      await check(qDtId, [null], false);
      await check(qDtId, [5000], false);
      // Negative LIMIT must still raise 2201W on both engines.
      const negOurs = await db.query(qDtId, [-1]).then(
        () => null,
        (e: unknown) => (e as { sqlState?: string }).sqlState ?? String(e),
      );
      const negPg = await pg.query(qDtId, [-1]).then(
        () => null,
        (e: unknown) => (e as { code?: string }).code ?? String(e),
      );
      expect(negOurs).toBe(negPg);
      expect(negOurs).toBe("2201W");

      // TEXT + NUMERIC sort keys with parameterized LIMIT and OFFSET.
      await check(
        "SELECT * FROM wide_keys ORDER BY k DESC NULLS FIRST, n ASC NULLS LAST, id ASC LIMIT $1 OFFSET $2",
        [10, 5],
        true,
      );
      // UUID sort key with constant LIMIT.
      await check("SELECT * FROM wide_keys ORDER BY u ASC LIMIT 12", [], true);
    } finally {
      spyPush.mockRestore();
    }
  } finally {
    await db.close();
    await pg.close();
  }
}, 60_000);
