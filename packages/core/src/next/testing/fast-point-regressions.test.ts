/**
 * Regression tests for fast-point execution (P0-2, P0-3, P0-4, P1-2, P1-3)
 * and bounded memory-scan predicate evaluation (P1-4).
 */
import { describe, expect, it } from "vitest";
import { compileFastPoint } from "../exec/fast-point.js";
import { directChunkReads } from "../exec/scan.js";
import type { PhysicalPlan } from "../ir/ir.js";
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
  it("P0-2: does not retain a single-chunk point recipe across truncated indexRange LIMIT/OFFSET fallback", async () => {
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

  it("P0-3: falls back cleanly before installing result grant when rows exceed small resultWindowBytes", async () => {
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

  it("P0-4: honors GROUP BY GROUPING SETS ((), ()) and GROUPING SETS () on keyed COUNT(*)", async () => {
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

  it("P1-4: does not evaluate division-by-zero past LIMIT 1 on a resident memtable", async () => {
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

  it("P0-5: computes exact MIN/MAX across NUMERIC(10, -1), NUMERIC(10, -2), and NUMERIC(10, 2)", async () => {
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
});
