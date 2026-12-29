/**
 * Regression tests for fast-point execution and bounded memory-scan predicate evaluation.
 */
import { describe, expect, it, vi } from "vitest";
import type { IndexCursor } from "../access/key-index.js";
import { compileFastPoint } from "../exec/fast-point.js";
import { taskClock } from "../exec/pipeline.js";
import { directChunkReads } from "../exec/scan.js";
import type { PhysicalPlan } from "../ir/ir.js";
import { Governor } from "../memory/governor.js";
import { decodeUtf8 } from "../vector/varlen.js";
import { oracleRows, type NextStatementResult } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

function rowsOf(res: NextStatementResult): Array<Record<string, unknown>> {
  if (res.kind !== "rows" || !("batches" in res)) throw new Error("Expected rows");
  return oracleRows(res);
}

async function collectRowsWithWindow(
  core: StorageCore,
  sql: string,
  resultWindowBytes: number,
): Promise<Array<readonly unknown[]>> {
  const prepared = core.prepare(sql);
  const snapshot = core.harness.path.pin();
  try {
    const execution = prepared.execute({
      snapshot,
      statement: null,
      parameters: [],
      statementTime: 0n,
      governor: core.harness.governor,
      spill: core.spill,
      queryId: 100,
      reads: directChunkReads,
      sequences: null,
      sequenceSession: null,
      returning: "atExecuted",
      resultWindowBytes,
    });
    const out: Array<readonly unknown[]> = [];
    for (;;) {
      const frame = await execution.results.next();
      if (frame === null) break;
      try {
        const { rowCount, columns } = frame.payload;
        for (let r = 0; r < rowCount; r++) {
          const row: unknown[] = [];
          for (const col of columns) {
            if (col.form !== "flat") {
              row.push(null);
              continue;
            }
            if (col.data.layout === "i32") row.push(col.data.values[r] ?? null);
            else if (col.data.layout === "int64") {
              row.push(
                col.data.values.repr === "safe"
                  ? (col.data.values.values[r] ?? null)
                  : Number(col.data.values.values[r] ?? 0n),
              );
            } else if (col.data.layout === "varlen") {
              row.push(decodeUtf8(col.data, r));
            } else {
              row.push(null);
            }
          }
          out.push(row);
        }
      } finally {
        frame.release();
      }
    }
    await execution.executed;
    return out;
  } finally {
    snapshot.release();
  }
}

describe("fast-point regressions", () => {
  it("does not retain a single-chunk point recipe across truncated indexRange LIMIT/OFFSET fallback", async () => {
    // Keep all 2500 rows in a single resident multi-chunk memtable (> 2048 rows).
    const core = await new StorageCore(4096).open();
    try {
      await core.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, payload TEXT)");
      const big = "x".repeat(40 * 1024); // > FAST_MAX_VARLEN_BYTES (32 KiB) forces fallback
      const rows = Array.from({ length: 2500 }, (_, i) => ({
        id: i + 1,
        payload: i < 5 ? `${String(i + 1)}:${big}` : `small-${String(i + 1)}`,
      }));
      await core.writeBatch("insertBatch", "t", rows);

      // Surviving rows (ids 2, 3, 4) all live in chunk 0, while the full range (id >= 1)
      // spans chunk 0 and chunk 1. Fallback must NOT crash with RangeError on chunk 1!
      const res = await core.execute(
        "SELECT id, payload FROM t WHERE id >= 1 ORDER BY id ASC LIMIT 3 OFFSET 1",
      );
      expect(rowsOf(res).map((r) => [r.id, (r.payload as string).length])).toEqual([
        [2, `2:${big}`.length],
        [3, `3:${big}`.length],
        [4, `4:${big}`.length],
      ]);

      // Also verify LIMIT without OFFSET when the range spans multiple chunks.
      const resNoOffset = await core.execute("SELECT id, payload FROM t WHERE id >= 1 LIMIT 2");
      const noOffsetRows = rowsOf(resNoOffset);
      expect(noOffsetRows).toHaveLength(2);
      expect((noOffsetRows[0]?.payload as string).length).toBe(`1:${big}`.length);
    } finally {
      await core.close();
    }
  });

  it("falls back cleanly before installing result grant when rows exceed small resultWindowBytes", async () => {
    const core = await new StorageCore(1024).open();
    try {
      await core.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, payload TEXT)");
      // 16 KiB payload (< 32 KiB fast-point varlen cap, > 8 KiB resultWindowBytes).
      const medium = "m".repeat(16 * 1024);
      await core.writeBatch("insertBatch", "t", [
        { id: 1, payload: medium },
        { id: 2, payload: "a".repeat(6 * 1024) },
        { id: 3, payload: "b".repeat(6 * 1024) },
      ]);

      // Single-row point lookup exceeding 8 KiB window.
      const single = await collectRowsWithWindow(
        core,
        "SELECT id, payload FROM t WHERE id = 1",
        8 * 1024,
      );
      expect(single).toEqual([[1, medium]]);

      // Multi-row range lookup whose combined payload exceeds 8 KiB window.
      const multi = await collectRowsWithWindow(
        core,
        "SELECT id, payload FROM t WHERE id >= 2 AND id <= 3 ORDER BY id ASC",
        8 * 1024,
      );
      expect(multi).toEqual([
        [2, "a".repeat(6 * 1024)],
        [3, "b".repeat(6 * 1024)],
      ]);
    } finally {
      await core.close();
    }
  });

  it("honors GROUP BY GROUPING SETS ((), ()) and GROUPING SETS () on keyed COUNT(*)", async () => {
    const core = await new StorageCore(1024).open();
    try {
      await core.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
      await core.writeBatch("insertBatch", "t", [
        { id: 1, v: 10 },
        { id: 2, v: 20 },
      ]);

      const twoSets = await core.execute(
        "SELECT COUNT(*) AS c FROM t WHERE id = 1 GROUP BY GROUPING SETS ((), ())",
      );
      expect(rowsOf(twoSets).map((r) => Number(r.c))).toEqual([1, 1]);

      // Verify compileFastPoint rejects any non-null groupingSets (including empty `[]` and
      // duplicate `[ [], [] ]`) directly at the IR level.
      const lowered = core.lowerer.lower(
        "SELECT COUNT(*) AS c FROM t WHERE id = 1",
        core.context(),
      );
      if (lowered.kind !== "query") throw new Error("Expected query");
      expect(compileFastPoint(lowered.plan)).not.toBeNull();
      const withGroupingSets = (sets: ReadonlyArray<readonly number[]>): PhysicalPlan => {
        const root = lowered.plan.root;
        if (root.op === "project" && root.input.op === "aggregate") {
          return {
            ...lowered.plan,
            root: { ...root, input: { ...root.input, groupingSets: sets } },
          };
        }
        if (root.op === "aggregate") {
          return { ...lowered.plan, root: { ...root, groupingSets: sets } };
        }
        throw new Error(`Unexpected plan root: ${root.op}`);
      };
      expect(compileFastPoint(withGroupingSets([[], []]))).toBeNull();
      expect(compileFastPoint(withGroupingSets([]))).toBeNull();
    } finally {
      await core.close();
    }
  });

  it("does not evaluate division-by-zero past LIMIT 1 on a resident memtable", async () => {
    const core = await new StorageCore(4096).open();
    try {
      await core.execute("CREATE TABLE t (id INTEGER, x INTEGER)");
      const rows = Array.from({ length: 1200 }, (_, i) => ({
        id: i + 1,
        x: i === 0 ? 10 : i === 1000 ? 0 : 20,
      }));
      await core.writeBatch("insertBatch", "t", rows);

      const res = await core.execute("SELECT id, x FROM t WHERE 100 / x = 10 LIMIT 1");
      expect(rowsOf(res)).toEqual([{ id: 1, x: 10 }]);
    } finally {
      await core.close();
    }
  });

  it("computes exact MIN/MAX across NUMERIC(10, -1), NUMERIC(10, -2), and NUMERIC(10, 2)", async () => {
    const core = await new StorageCore(4).open();
    try {
      await core.execute("CREATE TABLE t1 (g INTEGER, v NUMERIC(10, -1))");
      await core.execute("CREATE TABLE t2 (g INTEGER, v NUMERIC(10, -2))");
      await core.execute("CREATE TABLE t3 (g INTEGER, v NUMERIC(10, 2))");
      await core.execute("INSERT INTO t1 VALUES (1, 123), (1, 204), (2, -514)");
      await core.execute("INSERT INTO t2 VALUES (1, 456), (2, -234)");
      await core.execute("INSERT INTO t3 VALUES (1, 5.25), (1, 15.75), (2, 1.50)");

      const res = await core.execute(`
        SELECT g, MIN(v) AS lo, MAX(v) AS hi
        FROM (
          SELECT g, v::NUMERIC AS v FROM t1
          UNION ALL SELECT g, v::NUMERIC AS v FROM t2
          UNION ALL SELECT g, v::NUMERIC AS v FROM t3
        ) u
        GROUP BY g
        ORDER BY g
      `);
      expect(rowsOf(res)).toEqual([
        { g: 1, lo: "5.25", hi: "500" },
        { g: 2, lo: "-510", hi: "1.50" },
      ]);
    } finally {
      await core.close();
    }
  });

  it("probes the index only once per fast-point lookup while preserving parameterized outputs", async () => {
    const core = await new StorageCore(1024).open();
    try {
      await core.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, val INTEGER)");
      await core.execute(
        "INSERT INTO items SELECT i, i % 10, i * 3 FROM generate_series(1, 200) AS s(i)",
      );
      await core.harness.path.quiesce();
      const prep = core.prepare("SELECT id, grp, val FROM items WHERE id = $1");
      const prepWithOut = core.prepare("SELECT id, $2::int AS tag FROM items WHERE id = $1");

      let probes = 0;
      const pin = core.harness.path.pin();
      const countingPin = new Proxy(pin, {
        get(target, prop) {
          if (prop === "index") {
            return (tableId: number, indexId: number) => {
              const idx = target.index(tableId, indexId);
              return new Proxy(idx, {
                get(it, ip) {
                  if (ip === "planProbe") {
                    return (...args: Parameters<typeof it.planProbe>) => {
                      probes++;
                      return it.planProbe(...args);
                    };
                  }
                  if (ip === "probe") {
                    return (...args: Parameters<typeof it.probe>) => {
                      probes++;
                      return it.probe(...args);
                    };
                  }
                  const v: unknown = Reflect.get(it, ip, it);
                  return typeof v === "function" ? (v as (...a: unknown[]) => unknown).bind(it) : v;
                },
              });
            };
          }
          const v: unknown = Reflect.get(target, prop, target);
          return typeof v === "function" ? (v as (...a: unknown[]) => unknown).bind(target) : v;
        },
      });
      try {
        const exec1 = core.start(prep, [42], undefined, core.harness.governor, countingPin);
        const rows1: unknown[][] = [];
        for (;;) {
          const frame = await exec1.execution.results.next();
          if (frame === null) break;
          rows1.push(frame.payload.columns.map((c) => (c.form === "flat" ? c.data : null)));
          frame.release();
        }
        const done1 = await exec1.execution.executed;
        expect(done1.rowCount).toBe(1);
        expect(probes).toBe(1);

        probes = 0;
        const exec2 = core.start(
          prepWithOut,
          [42, 999],
          undefined,
          core.harness.governor,
          countingPin,
        );
        for (;;) {
          const frame = await exec2.execution.results.next();
          if (frame === null) break;
          frame.release();
        }
        const done2 = await exec2.execution.executed;
        expect(done2.rowCount).toBe(1);
        expect(probes).toBe(1);
      } finally {
        pin.release();
      }
      const res = await core.execute(
        "SELECT id, $2::int AS tag FROM items WHERE id = $1",
        [42, 999],
      );
      expect(rowsOf(res)).toEqual([{ id: 42, tag: 999 }]);
    } finally {
      await core.close();
    }
  });

  it("preserves prior count across sync-to-async cursor transitions and slice-clock yields in outer and subquery COUNT(*)", async () => {
    const core = await new StorageCore(1024).open();
    try {
      await core.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val INTEGER)");
      await core.writeBatch(
        "insertBatch",
        "items",
        Array.from({ length: 500 }, (_, i) => ({ id: i + 1, val: i })),
      );
      await core.harness.path.quiesce();

      const runWithChunkedCursor = async (
        sql: string,
        chunks: ReadonlyArray<{ readonly count: number; readonly async: boolean }>,
        dueAfterFirstSync = false,
      ): Promise<{ readonly total: number; readonly maxStep: number; readonly closed: number }> => {
        const pin = core.harness.path.pin();
        let maxStep = 0;
        let closed = 0;
        let dueCalls = 0;
        const dueSpy = dueAfterFirstSync
          ? vi.spyOn(taskClock, "due").mockImplementation(() => {
              dueCalls++;
              return dueCalls === 1;
            })
          : vi.spyOn(taskClock, "due").mockReturnValue(false);
        const proxyPin = new Proxy(pin, {
          get(target, prop) {
            if (prop === "index") {
              return (tableId: number, indexId: number) => {
                const idx = target.index(tableId, indexId);
                return new Proxy(idx, {
                  get(it, ip) {
                    if (ip === "planRange") {
                      return (...args: Parameters<typeof it.planRange>) => {
                        const plan = it.planRange(...args);
                        return {
                          ...plan,
                          open(): IndexCursor {
                            let stepIdx = 0;
                            return {
                              skip(step: number) {
                                maxStep = Math.max(maxStep, step);
                                const chunk = chunks[stepIdx++];
                                if (chunk === undefined) return 0;
                                return chunk.async ? Promise.resolve(chunk.count) : chunk.count;
                              },
                              next() {
                                return 0;
                              },
                              close() {
                                closed++;
                              },
                            };
                          },
                        };
                      };
                    }
                    const v: unknown = Reflect.get(it, ip, it);
                    return typeof v === "function"
                      ? (v as (...a: unknown[]) => unknown).bind(it)
                      : v;
                  },
                });
              };
            }
            const v: unknown = Reflect.get(target, prop, target);
            return typeof v === "function" ? (v as (...a: unknown[]) => unknown).bind(target) : v;
          },
        });
        try {
          const prep = core.prepare(sql);
          const rows = await core.read(prep, [], undefined, core.harness.governor, proxyPin);
          const out = oracleRows(rows);
          expect(out).toHaveLength(1);
          return { total: Number(out[0]?.c), maxStep, closed };
        } finally {
          dueSpy.mockRestore();
          pin.release();
        }
      };

      const mixedChunks = [
        { count: 100, async: false },
        { count: 50, async: true },
        { count: 25, async: false },
      ];
      const syncChunks = [
        { count: 100, async: false },
        { count: 50, async: false },
      ];

      for (const sql of [
        "SELECT COUNT(*) AS c FROM items WHERE id >= 1 AND id <= 50",
        "SELECT (SELECT COUNT(*) FROM items WHERE id >= 1 AND id <= 50) AS c",
        "SELECT id, (SELECT COUNT(*) FROM items WHERE id >= 1 AND id <= 50) AS c FROM items WHERE val >= 0 ORDER BY id LIMIT 1",
      ]) {
        if (!sql.includes("val >= 0")) {
          const lowered = core.lowerer.lower(sql, core.context());
          expect(lowered.kind).toBe("query");
          if (lowered.kind === "query") expect(compileFastPoint(lowered.plan), sql).not.toBeNull();
        }
        const mixed = await runWithChunkedCursor(sql, mixedChunks, false);
        expect(mixed.total, `${sql} sync->async`).toBe(175);
        expect(mixed.maxStep, `${sql} step cap`).toBeLessThanOrEqual(16_384);
        expect(mixed.closed, `${sql} cursor closed`).toBe(1);

        const paused = await runWithChunkedCursor(sql, syncChunks, true);
        expect(paused.total, `${sql} slice-clock yield`).toBe(150);
        expect(paused.maxStep, `${sql} step cap`).toBeLessThanOrEqual(16_384);
        expect(paused.closed, `${sql} cursor closed`).toBe(1);
      }
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  });

  it("cancels cleanly during every cold page read of point, range, IN, count, and scalar subquery queries", async () => {
    const core = await new StorageCore(256, { merges: { mode: "off" } }).open();
    try {
      await core.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, k INTEGER, s TEXT)");
      await core.execute("CREATE TABLE u (id INT PRIMARY KEY, k INTEGER)");
      for (let g = 0; g < 6; g++) {
        await core.writeBatch(
          "insertBatch",
          "t",
          Array.from({ length: 256 }, (_, r) => ({
            id: g * 256 + r + 1,
            k: r % 7,
            s: "s".repeat(1 + (r % 90)),
          })),
        );
        await core.harness.path.quiesce();
      }
      await core.writeBatch(
        "insertBatch",
        "u",
        Array.from({ length: 300 }, (_, r) => ({ id: r + 1, k: r * 3 })),
      );
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();

      const queries = [
        "SELECT id, k, s FROM t WHERE id = 777",
        "SELECT id, s FROM t WHERE id BETWEEN 250 AND 260 ORDER BY id",
        "SELECT id, s FROM t WHERE id IN (3, 500, 1000)",
        "SELECT count(*) c FROM t WHERE id > 100",
        "SELECT k, (SELECT s FROM t WHERE id = 5) q FROM u WHERE id = 7",
        "SELECT id, s FROM t WHERE id = (SELECT k FROM u WHERE id = 9)",
      ];

      const formatRows = (res: NextStatementResult): string =>
        JSON.stringify(rowsOf(res), (_, v: unknown) => (typeof v === "bigint" ? String(v) : v));

      for (const sql of queries) {
        let points = 0;
        let rejected = 0;
        let want = "";
        for (let n = 0; n < 60; n++) {
          await core.reopen();
          const space = core.harness.space as unknown as {
            read: (...args: unknown[]) => Promise<unknown>;
          };
          const realRead = space.read.bind(space);
          let seen = 0;
          let wakeHit!: () => void;
          let releaseGate!: () => void;
          const hit = new Promise<void>((resolve) => {
            wakeHit = resolve;
          });
          const gate = new Promise<void>((resolve) => {
            releaseGate = resolve;
          });
          space.read = (...args: unknown[]) => {
            if (seen++ !== n) return realRead(...args);
            wakeHit();
            return gate.then(() => realRead(...args));
          };

          const queryGov = new Governor(32 * 1024 * 1024);
          const controller = new AbortController();
          const query = core.execute(sql, [], controller.signal, queryGov).then(
            (res) => ({ rejected: false as const, text: formatRows(res), error: null }),
            (error: unknown) => ({ rejected: true as const, text: "REJECTED", error }),
          );
          const first = await Promise.race([
            hit.then(() => "hit" as const),
            query.then(() => "end" as const),
          ]);
          if (first === "end") {
            want = (await query).text;
            space.read = realRead;
            expect(queryGov.usedBytes, `${sql} leak on complete`).toBe(0);
            break;
          }
          points++;
          controller.abort(new Error("stop"));
          await new Promise((resolve) => setTimeout(resolve, 2));
          releaseGate();
          const settled = await query;
          expect(settled.rejected, `${sql} must reject when aborted at read #${String(n)}`).toBe(
            true,
          );
          if (settled.rejected) {
            rejected++;
            const msg =
              settled.error instanceof Error ? settled.error.message : String(settled.error);
            expect(msg, `${sql} abort error at read #${String(n)}`).toMatch(/cancel|abort|stop/iu);
          }
          await new Promise((resolve) => setTimeout(resolve, 2));
          space.read = realRead;

          expect(queryGov.usedBytes, `${sql} leak at read #${String(n)}`).toBe(0);
          const again = formatRows(await core.execute(sql));
          if (want === "") want = again;
          expect(again, `${sql} follow-up mismatch at read #${String(n)}`).toBe(want);
        }
        expect(points, `${sql} intercepted at least one cold page read`).toBeGreaterThan(0);
        expect(rejected, `${sql} rejected every cancelled read`).toBe(points);
      }
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 100_000);
});
