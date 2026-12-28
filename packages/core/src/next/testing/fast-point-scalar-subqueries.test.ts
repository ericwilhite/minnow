/**
 * Scalar subqueries (initPlans), literals, and parameters on the synchronous fast-point path,
 * `runNow`, `runInitPlan`, and `lookupSegments`.
 */
import { describe, expect, it, vi } from "vitest";
import { createExecutor } from "../exec/create.js";
import { compileFastPoint } from "../exec/fast-point.js";
import { taskClock } from "../exec/pipeline.js";
import { directChunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { Governor } from "../memory/governor.js";
import { composeEngine } from "../owner/compose.js";
import type { RunContext } from "../owner/engine.js";
import { oracleRows, type NextStatementResult } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const syncContext: RunContext = {
  signal: new AbortController().signal,
  windowBytes: 65536,
  request: null,
  frameRows: null,
};

function rowsOf(res: NextStatementResult): Array<Record<string, unknown>> {
  if (res.kind !== "rows" || !("batches" in res)) throw new Error("Expected rows");
  return oracleRows(res);
}

async function expectSqlState(work: Promise<unknown>, state: string): Promise<void> {
  try {
    await work;
  } catch (error) {
    const code =
      (error as { sqlState?: string; sqlstate?: string }).sqlState ??
      (error as { sqlstate?: string }).sqlstate;
    expect(code).toBe(state);
    return;
  }
  throw new Error(`Expected SQLSTATE ${state}, but query succeeded`);
}

describe("fast-point scalar subqueries, literals, and lookupSegments", () => {
  it("keeps literals, params, and scalar subqueries on compileFastPoint and synchronous runNow", async () => {
    const core = await new StorageCore(4096).open();
    const engine = composeEngine({
      planner: createLowerer(),
      executor: createExecutor(),
      writePath: core.harness.path,
      governor: core.harness.governor,
      spill: core.spill,
      reads: directChunkReads,
    });
    const session = engine.openSession("fast-sync", 1);
    const notDue = vi.spyOn(taskClock, "due").mockReturnValue(false);
    try {
      await core.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, area INTEGER, qty INTEGER)");
      await core.execute("CREATE TABLE tick (id INTEGER PRIMARY KEY, n INTEGER)");
      await core.writeBatch("insertBatch", "tick", [{ id: 1, n: 42 }]);
      await core.writeBatch(
        "insertBatch",
        "item",
        Array.from({ length: 1000 }, (_, i) => ({ id: i, area: i % 10, qty: i * 2 })),
      );
      await core.harness.path.quiesce();

      const queries = [
        "SELECT 1 AS n, id, qty FROM item WHERE id = 7",
        "SELECT (SELECT n FROM tick WHERE id = 1) AS n, id, qty FROM item WHERE id = 7",
        "SELECT $1::integer AS n, id, qty FROM item WHERE id = $2",
        "SELECT (SELECT n FROM tick WHERE id = 1) AS n, COUNT(*) AS c FROM item WHERE id = 7",
        "SELECT 1 AS n, COUNT(*) AS c FROM item WHERE id >= 1 AND id < 20",
        "SELECT (SELECT n FROM tick WHERE id = 1) AS n, COUNT(*) AS c FROM item WHERE id >= 1 AND id < 20",
        "SELECT (SELECT n FROM tick WHERE id = 1) AS n",
        "SELECT id, qty FROM item WHERE id = (SELECT n FROM tick WHERE id = 1)",
        "SELECT (SELECT COUNT(*) FROM tick WHERE id = 1) AS cnt, id FROM item WHERE id = 7",
        "SELECT (SELECT 1 FROM tick WHERE id = 1) AS lit_sub, id FROM item WHERE id = 7",
        "SELECT 99 AS only_lit FROM item WHERE id = 7",
      ];

      for (const sql of queries) {
        const planned = engine.plan(sql);
        expect(planned.pointRead, sql).toBe(true);
        expect(planned.lowered.kind).toBe("query");
        if (planned.lowered.kind === "query") {
          expect(compileFastPoint(planned.lowered.plan), sql).not.toBeNull();
        }
        const params = sql.includes("$1") ? [9, 7] : [];
        const sync = session.runNow(planned, params, syncContext);
        expect(sync, sql).not.toBeNull();
        expect(sync !== null && "continued" in sync, `${sql} must complete synchronously`).toBe(
          false,
        );
        if (sync !== null && !("continued" in sync)) {
          for (const frame of sync.frames) frame.release();
        }
      }

      // Volatile expressions must NOT take fast-point or runNow.
      for (const volatileSql of [
        "SELECT random(), id FROM item WHERE id = 7",
        "SELECT (SELECT random() FROM tick WHERE id = 1), id FROM item WHERE id = 7",
      ]) {
        const planned = engine.plan(volatileSql);
        expect(planned.pointRead, volatileSql).toBe(false);
        if (planned.lowered.kind === "query") {
          expect(compileFastPoint(planned.lowered.plan), volatileSql).toBeNull();
        }
      }
    } finally {
      notDue.mockRestore();
      session.close();
      await engine.close();
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  });

  it("preserves PostgreSQL 21000, NULL, lazy error order, and snapshot isolation", async () => {
    const core = await new StorageCore(4096).open();
    try {
      await core.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, area INTEGER, qty INTEGER)");
      await core.execute("CREATE TABLE tick (id INTEGER PRIMARY KEY, k INTEGER, n INTEGER)");
      await core.execute("CREATE INDEX tick_k ON tick (k)");
      await core.writeBatch(
        "insertBatch",
        "item",
        Array.from({ length: 100 }, (_, i) => ({ id: i, area: i % 10, qty: i * 10 })),
      );
      await core.writeBatch("insertBatch", "tick", [
        { id: 1, k: 1, n: 100 },
        { id: 2, k: 2, n: 200 },
        { id: 3, k: 2, n: 201 },
        { id: 4, k: 3, n: null },
      ]);
      const baseUsed = core.harness.governor.usedBytes;

      // 1 row -> value; 0 rows -> NULL; 1 row with NULL -> NULL.
      expect(
        rowsOf(
          await core.execute(
            "SELECT (SELECT n FROM tick WHERE id = 1) AS n, id, qty FROM item WHERE id = 7",
          ),
        ),
      ).toEqual([{ n: 100, id: 7, qty: 70 }]);
      expect(
        rowsOf(
          await core.execute(
            "SELECT (SELECT n FROM tick WHERE id = 999) AS n, id, qty FROM item WHERE id = 7",
          ),
        ),
      ).toEqual([{ n: null, id: 7, qty: 70 }]);
      expect(
        rowsOf(
          await core.execute(
            "SELECT (SELECT n FROM tick WHERE id = 4) AS n, id, qty FROM item WHERE id = 7",
          ),
        ),
      ).toEqual([{ n: null, id: 7, qty: 70 }]);
      expect(rowsOf(await core.execute("SELECT (SELECT n FROM tick WHERE id = 999) AS n"))).toEqual(
        [{ n: null }],
      );
      expect(
        rowsOf(
          await core.execute(
            "SELECT id, qty FROM item WHERE id = (SELECT n FROM tick WHERE id = 999)",
          ),
        ),
      ).toEqual([]);

      // >1 row raises 21000 on fast-point rows, count, values, WHERE key, and genericProgram.
      await expectSqlState(
        core.execute(
          "SELECT (SELECT n FROM tick WHERE k = 2) AS n, id, qty FROM item WHERE id = 7",
        ),
        "21000",
      );
      await expectSqlState(
        core.execute(
          "SELECT (SELECT n FROM tick WHERE k = 2) AS n, COUNT(*) AS c FROM item WHERE id = 7",
        ),
        "21000",
      );
      await expectSqlState(
        core.execute(
          "SELECT (SELECT n FROM tick WHERE k = 2) AS n, COUNT(*) AS c FROM item WHERE id = 999",
        ),
        "21000",
      );
      await expectSqlState(core.execute("SELECT (SELECT n FROM tick WHERE k = 2) AS n"), "21000");
      await expectSqlState(
        core.execute("SELECT id FROM item WHERE id = (SELECT n FROM tick WHERE k = 2)"),
        "21000",
      );
      await expectSqlState(
        core.execute(
          "SELECT (SELECT n FROM tick WHERE k = 2) AS n, id FROM item WHERE area = 3 ORDER BY id LIMIT 5",
        ),
        "21000",
      );

      // Subquery LIMIT 1 / LIMIT 0 suppress 21000.
      expect(
        rowsOf(
          await core.execute(
            "SELECT (SELECT n FROM tick WHERE k = 2 ORDER BY n ASC LIMIT 1) AS n, id FROM item WHERE id = 7",
          ),
        ),
      ).toEqual([{ n: 200, id: 7 }]);
      expect(
        rowsOf(
          await core.execute(
            "SELECT (SELECT n FROM tick WHERE k = 2 LIMIT 0) AS n, id FROM item WHERE id = 7",
          ),
        ),
      ).toEqual([{ n: null, id: 7 }]);

      // Lazy evaluation: 0 outer rows or LIMIT 0 must NOT trigger 21000 or 22012.
      expect(
        rowsOf(
          await core.execute(
            "SELECT (SELECT n FROM tick WHERE k = 2) AS n, id FROM item WHERE id = 999",
          ),
        ),
      ).toEqual([]);
      expect(
        rowsOf(
          await core.execute(
            "SELECT (SELECT n FROM tick WHERE k = 2) AS n, id FROM item WHERE id = 7 LIMIT 0",
          ),
        ),
      ).toEqual([]);
      expect(
        rowsOf(
          await core.execute(
            "SELECT id FROM item WHERE id = (SELECT n FROM tick WHERE k = 2) LIMIT 0",
          ),
        ),
      ).toEqual([]);
      expect(
        rowsOf(
          await core.execute(
            "SELECT (SELECT 10 / (n - n) FROM tick WHERE id = 1) AS x, id FROM item WHERE id = 999",
          ),
        ),
      ).toEqual([]);
      await expectSqlState(
        core.execute(
          "SELECT (SELECT 10 / (n - n) FROM tick WHERE id = 1) AS x, id FROM item WHERE id = 7",
        ),
        "22012",
      );

      // Zero leaked query grants across all reads and errors.
      expect(core.harness.governor.usedBytes).toBe(baseUsed);

      // Updates are immediately visible in the same snapshot; no stale scalar caching.
      await core.execute("UPDATE tick SET n = 555 WHERE id = 1");
      expect(
        rowsOf(
          await core.execute(
            "SELECT (SELECT n FROM tick WHERE id = 1) AS n, id, qty FROM item WHERE id = 7",
          ),
        ),
      ).toEqual([{ n: 555, id: 7, qty: 70 }]);
      expect(
        rowsOf(
          await core.execute(
            "SELECT (SELECT n FROM tick WHERE id = 1) AS n, id FROM item WHERE area = 3 ORDER BY id LIMIT 2",
          ),
        ),
      ).toEqual([
        { n: 555, id: 3 },
        { n: 555, id: 13 },
      ]);

      // lookupSegments with unrelated initPlan vs key-dependent initPlan on genericProgram.
      expect(
        rowsOf(
          await core.execute(
            "SELECT (SELECT n FROM tick WHERE id = 1) + 1 AS n1, id, qty FROM item WHERE id = 7",
          ),
        ),
      ).toEqual([{ n1: 556, id: 7, qty: 70 }]);
      await core.execute("UPDATE tick SET n = 7 WHERE id = 1");
      expect(
        rowsOf(
          await core.execute(
            "SELECT id, qty + 1 AS q1 FROM item WHERE id = (SELECT n FROM tick WHERE id = 1)",
          ),
        ),
      ).toEqual([{ id: 7, q1: 71 }]);
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  });

  it("runs self-table scalar subquery lookups across indexed/unindexed, memory/stored, equality/range, NULL/empty, and 24/64/256 MiB caps", async () => {
    const core = await new StorageCore(4096).open();
    try {
      await core.execute("CREATE TABLE t_idx (id INTEGER PRIMARY KEY, b INTEGER)");
      await core.execute("CREATE INDEX t_idx_b ON t_idx (b)");
      await core.execute("CREATE TABLE t_scan (id INTEGER PRIMARY KEY, b INTEGER)");
      // 1,600 rows with 20 distinct b values (80 rows per value, exceeding FAST_MAX_ROWS=64 so
      // outer equality exercises genericProgram while the inner PK lookup takes tryFastInitPlanSync),
      // plus one row with b = NULL (id = 2000).
      const rows = [
        ...Array.from({ length: 1600 }, (_, id) => ({ id, b: id % 20 })),
        { id: 2000, b: null },
      ];
      await core.writeBatch("insertBatch", "t_idx", rows);
      await core.writeBatch("insertBatch", "t_scan", rows);

      const expectedEq = rows.filter((r) => r.b === 539 % 20).map((r) => ({ id: r.id }));
      const expectedGt10 = rows
        .filter((r) => r.b !== null && r.b > 10)
        .sort((a, b) => (a.b ?? 0) - (b.b ?? 0) || a.id - b.id)
        .slice(0, 1)
        .map((r) => ({ id: r.id }));

      const verifyAll = async (storageLabel: string) => {
        for (const capMb of [24, 64, 256]) {
          const governor = new Governor(capMb * 1024 * 1024);
          for (const tbl of ["t_idx", "t_scan"]) {
            // Equality (80 matching rows)
            expect(
              rowsOf(
                await core.execute(
                  `SELECT id FROM ${tbl} WHERE b = (SELECT b FROM ${tbl} WHERE id = 539) ORDER BY id`,
                  [],
                  undefined,
                  governor,
                ),
              ),
              `${storageLabel} ${tbl} eq ${String(capMb)}MiB`,
            ).toEqual(expectedEq);

            // Range > (subquery) with LIMIT 1
            expect(
              rowsOf(
                await core.execute(
                  `SELECT id FROM ${tbl} WHERE b > (SELECT b FROM ${tbl} WHERE id = 530) ORDER BY b, id LIMIT 1`,
                  [],
                  undefined,
                  governor,
                ),
              ),
              `${storageLabel} ${tbl} range ${String(capMb)}MiB`,
            ).toEqual(expectedGt10);

            // Subquery returns NULL
            expect(
              rowsOf(
                await core.execute(
                  `SELECT id FROM ${tbl} WHERE b = (SELECT b FROM ${tbl} WHERE id = 2000) ORDER BY id`,
                  [],
                  undefined,
                  governor,
                ),
              ),
              `${storageLabel} ${tbl} null eq ${String(capMb)}MiB`,
            ).toEqual([]);
            expect(
              rowsOf(
                await core.execute(
                  `SELECT id FROM ${tbl} WHERE b > (SELECT b FROM ${tbl} WHERE id = 2000) ORDER BY b, id LIMIT 1`,
                  [],
                  undefined,
                  governor,
                ),
              ),
              `${storageLabel} ${tbl} null range ${String(capMb)}MiB`,
            ).toEqual([]);

            // Subquery returns 0 rows
            expect(
              rowsOf(
                await core.execute(
                  `SELECT id FROM ${tbl} WHERE b = (SELECT b FROM ${tbl} WHERE id = 999999) ORDER BY id`,
                  [],
                  undefined,
                  governor,
                ),
              ),
              `${storageLabel} ${tbl} empty eq ${String(capMb)}MiB`,
            ).toEqual([]);
            expect(
              rowsOf(
                await core.execute(
                  `SELECT id FROM ${tbl} WHERE b > (SELECT b FROM ${tbl} WHERE id = 999999) ORDER BY b, id LIMIT 1`,
                  [],
                  undefined,
                  governor,
                ),
              ),
              `${storageLabel} ${tbl} empty range ${String(capMb)}MiB`,
            ).toEqual([]);
          }
          expect(governor.usedBytes, `${storageLabel} ${String(capMb)}MiB leak`).toBe(0);
        }
      };

      await verifyAll("memory");
      await core.harness.path.compact();
      await verifyAll("stored");
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 60_000);
});
