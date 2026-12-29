/**
 * Scalar subqueries (initPlans), literals, and parameters on the synchronous fast-point path,
 * `runNow`, `runInitPlan`, and `lookupSegments`.
 */
import { describe, expect, it, vi } from "vitest";
import type { IndexCursor } from "../access/key-index.js";
import type { MemorySegment } from "../access/snapshot.js";
import { createExecutor } from "../exec/create.js";
import { compileFastPoint } from "../exec/fast-point.js";
import { taskClock } from "../exec/pipeline.js";
import { directChunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { Governor, type Grant } from "../memory/governor.js";
import { composeEngine } from "../owner/compose.js";
import { MinnowDatabase } from "../owner/database.js";
import type { RunContext } from "../owner/engine.js";
import { MemoryBackend } from "../storage/memory-store.js";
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

  it("enforces LIMIT 0, lazy projection vs pre-OFFSET initPlans, borrow cleanup, value grants, and cold-index reopen", async () => {
    const core = await new StorageCore(4096).open();
    try {
      await core.execute("CREATE TABLE item (id INT PRIMARY KEY, k INT, pad TEXT)");
      await core.execute("CREATE INDEX item_k ON item (k)");
      await core.execute("CREATE TABLE dup (id INT PRIMARY KEY, k INT, label TEXT)");
      await core.execute("CREATE INDEX dup_k ON dup (k)");
      await core.execute("INSERT INTO item VALUES (1, 10, 'a'), (2, 10, 'b'), (3, 20, 'c')");
      await core.execute("INSERT INTO dup VALUES (1, 1, 'x'), (2, 1, 'y'), (3, 2, 'z')");

      // LIMIT 0 inside scalar subquery returns NULL instead of 21000 and never opens the index.
      {
        const dupId = core.harness.path.catalog.tableByName("dup")?.id;
        if (dupId === undefined) throw new Error("Missing dup table");
        let dupIndexOps = 0;
        const snap = core.harness.path.pin();
        const spySnap = new Proxy(snap, {
          get(target, prop) {
            if (prop === "index") {
              return (tableId: number, indexId: number) => {
                const idx = target.index(tableId, indexId);
                if (tableId !== dupId) return idx;
                return new Proxy(idx, {
                  get(it, ip) {
                    if (ip === "planProbe" || ip === "planRange" || ip === "probe") {
                      return (...args: unknown[]) => {
                        dupIndexOps++;
                        return (Reflect.get(it, ip, it) as (...a: unknown[]) => unknown).apply(
                          it,
                          args,
                        );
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
          for (const sql of [
            "SELECT (SELECT id FROM dup WHERE k = 1 LIMIT 0) AS v",
            "SELECT id, (SELECT id FROM dup WHERE k = 1 LIMIT 0) AS v FROM item WHERE id = 1",
          ]) {
            const prep = core.prepare(sql);
            const rows = await core.read(prep, [], undefined, core.harness.governor, spySnap);
            expect(oracleRows(rows)).toEqual(
              sql.includes("FROM item") ? [{ id: 1, v: null }] : [{ v: null }],
            );
          }
          expect(dupIndexOps).toBe(0);
        } finally {
          snap.release();
        }
      }

      // Outer 0 rows (both point lookup and ordered index range) never evaluate a SELECT-list subquery.
      for (const emptySql of [
        "SELECT (SELECT id FROM dup WHERE k = 1) AS v FROM item WHERE id = 999999",
        "SELECT id, (SELECT id FROM dup WHERE k = 1) AS v FROM item WHERE k = 999",
        "SELECT id, (SELECT id FROM dup WHERE k = 1) AS v FROM item WHERE k = 999 OFFSET 10",
      ]) {
        const lowered = core.lowerer.lower(emptySql, core.context());
        expect(lowered.kind).toBe("query");
        if (lowered.kind === "query")
          expect(compileFastPoint(lowered.plan), emptySql).not.toBeNull();
        expect(rowsOf(await core.execute(emptySql)), emptySql).toEqual([]);
      }

      // OFFSET in a derived table skips rows before the outer SELECT-list subquery runs (returns []).
      {
        const offsetBeforeOuterSql =
          "SELECT id, (SELECT id FROM dup WHERE k = 1) AS v FROM (SELECT id FROM item WHERE id IN (1, 2) OFFSET 10) s";
        const lowered = core.lowerer.lower(offsetBeforeOuterSql, core.context());
        expect(lowered.kind).toBe("query");
        if (lowered.kind === "query") expect(compileFastPoint(lowered.plan)).not.toBeNull();
        expect(rowsOf(await core.execute(offsetBeforeOuterSql))).toEqual([]);
      }

      // Inner-project initPlan (same query block as OFFSET) runs before OFFSET skips rows -> 21000.
      for (const preOffsetSql of [
        "SELECT id, (SELECT id FROM dup WHERE k = 1) AS v FROM item WHERE k = 10 OFFSET 10",
        "SELECT id, (SELECT id FROM dup WHERE k = 1) AS v FROM item WHERE id >= 1 ORDER BY id OFFSET 10",
        "SELECT id FROM item WHERE id >= 1 ORDER BY (SELECT id FROM dup WHERE k = 1), id OFFSET 10",
      ]) {
        const lowered = core.lowerer.lower(preOffsetSql, core.context());
        if (preOffsetSql.includes("k = 10") && lowered.kind === "query") {
          expect(compileFastPoint(lowered.plan), preOffsetSql).not.toBeNull();
        }
        await expectSqlState(core.execute(preOffsetSql), "21000");
      }

      // Borrow lifecycle on the exact snapshot that ran the query:
      // 1) Fast-point row reads and initPlans release every memory borrow they start.
      // 2) Pre-existing borrows held by an outer reader survive both varlen sizing and row fetch.
      {
        const itemTableDef = core.harness.path.catalog.tableByName("item");
        const dupTableDef = core.harness.path.catalog.tableByName("dup");
        if (itemTableDef === undefined || dupTableDef === undefined) {
          throw new Error("Missing item/dup table");
        }
        await core.execute(`INSERT INTO item VALUES (99, 99, '${"z".repeat(40 * 1024)}')`);
        const snap = core.harness.path.pin();
        const observedSegs: Array<
          MemorySegment & { readonly borrowing?: boolean; endBorrow?: () => void }
        > = [];
        let sharedOnce = new Map<number, ReturnType<typeof snap.table>>();
        const trackedSnap = new Proxy(snap, {
          get(target, prop) {
            if (prop === "table") {
              return (tableId: number, options: Parameters<typeof snap.table>[1]) => {
                const pinned = sharedOnce.get(tableId);
                if (pinned !== undefined) {
                  sharedOnce.delete(tableId);
                  return pinned;
                }
                const tbl = target.table(tableId, options);
                if (!(tbl instanceof Promise)) {
                  for (const s of tbl.segments) {
                    if (s.kind === "memory") observedSegs.push(s);
                  }
                }
                return tbl;
              };
            }
            const v: unknown = Reflect.get(target, prop, target);
            return typeof v === "function" ? (v as (...a: unknown[]) => unknown).bind(target) : v;
          },
        });
        const makeTable = (tableId: number) => {
          const tbl = snap.table(tableId, {
            budget: { allocate: () => false, free: () => undefined },
          });
          if (tbl instanceof Promise) throw new Error("Expected sync table");
          const seg = tbl.segments.find((s): s is MemorySegment => s.kind === "memory") as
            (MemorySegment & { readonly borrowing?: boolean; endBorrow?: () => void }) | undefined;
          if (seg === undefined)
            throw new Error(`Missing memory segment for table ${String(tableId)}`);
          return { tbl, seg };
        };
        try {
          const { tbl: itemTbl, seg: itemSeg } = makeTable(itemTableDef.id);
          const { tbl: dupTbl, seg: dupSeg } = makeTable(dupTableDef.id);
          expect(itemSeg.borrowing).toBe(false);
          expect(dupSeg.borrowing).toBe(false);

          // 1) When no outer borrow is held, varlen sizing reads (including >32 KiB bail) and
          // fast-point/initPlan row fetches must return every borrow they started.
          observedSegs.length = 0;
          const prepWideClean = core.prepare("SELECT id, pad FROM item WHERE id = 99");
          const wideCleanRes = await core.read(
            prepWideClean,
            [],
            undefined,
            core.harness.governor,
            trackedSnap,
          );
          expect(oracleRows(wideCleanRes)[0]?.id).toBe(99);
          expect(observedSegs.length).toBeGreaterThan(0);
          for (const seg of observedSegs) expect(seg.borrowing).toBe(false);

          observedSegs.length = 0;
          const prepRead = core.prepare(
            "SELECT id, pad, (SELECT label FROM dup WHERE id = 3) AS lbl FROM item WHERE id >= 1 ORDER BY id LIMIT 1",
          );
          const readRes = await core.read(
            prepRead,
            [],
            undefined,
            core.harness.governor,
            trackedSnap,
          );
          expect(oracleRows(readRes)).toEqual([{ id: 1, pad: "a", lbl: "z" }]);
          expect(observedSegs.length).toBeGreaterThan(0);
          for (const seg of observedSegs) expect(seg.borrowing).toBe(false);

          // 2) Hold an outer borrow on both segments; fast-point varlen sizing (including >32 KiB
          // bail), non-varlen non-retained row fetch, and initPlan fetch must preserve it.
          const itemIdCol = itemTableDef.columns[0]?.id ?? 0;
          const dupIdCol = dupTableDef.columns[0]?.id ?? 0;
          await itemSeg.portableChunk?.(itemIdCol, 0);
          await dupSeg.portableChunk?.(dupIdCol, 0);
          expect(itemSeg.borrowing).toBe(true);
          expect(dupSeg.borrowing).toBe(true);

          try {
            // Varlen sizing bail (>32 KiB) sees the outer-borrowed segment and preserves its borrow.
            sharedOnce = new Map([[itemTableDef.id, itemTbl]]);
            const prepWide = core.prepare("SELECT id, pad FROM item WHERE id = 99");
            const wideRes = await core.read(
              prepWide,
              [],
              undefined,
              core.harness.governor,
              trackedSnap,
            );
            expect(oracleRows(wideRes)[0]?.id).toBe(99);
            expect(itemSeg.borrowing).toBe(true);

            // Non-varlen, non-retained row fetch + initPlan fetch preserves outer borrows.
            sharedOnce = new Map([
              [itemTableDef.id, itemTbl],
              [dupTableDef.id, dupTbl],
            ]);
            const prepFetch = core.prepare(
              "SELECT id, k, (SELECT label FROM dup WHERE id = 3) AS lbl FROM item WHERE id >= 1 ORDER BY id LIMIT 1",
            );
            const fetchRes = await core.read(
              prepFetch,
              [],
              undefined,
              core.harness.governor,
              trackedSnap,
            );
            expect(oracleRows(fetchRes)).toEqual([{ id: 1, k: 10, lbl: "z" }]);
            expect(itemSeg.borrowing).toBe(true);
            expect(dupSeg.borrowing).toBe(true);
          } finally {
            sharedOnce.clear();
            itemSeg.endBorrow?.();
            dupSeg.endBorrow?.();
          }
        } finally {
          snap.release();
        }
      }

      // Async fast initPlan bail is tried once per query execution (never retried on fallback).
      {
        const dupId = core.harness.path.catalog.tableByName("dup")?.id;
        if (dupId === undefined) throw new Error("Missing dup table");
        let abortedOpens = 0;
        const snap = core.harness.path.pin();
        const asyncDupSnap = new Proxy(snap, {
          get(target, prop) {
            if (prop === "index") {
              return (tableId: number, indexId: number) => {
                const idx = target.index(tableId, indexId);
                if (tableId !== dupId) return idx;
                return new Proxy(idx, {
                  get(it, ip) {
                    if (ip === "planProbe") {
                      return (...args: Parameters<typeof it.planProbe>) => {
                        const plan = it.planProbe(...args);
                        return {
                          ...plan,
                          open(opts: Parameters<typeof plan.open>[0]): IndexCursor {
                            const cur = plan.open(opts);
                            opts.signal.addEventListener(
                              "abort",
                              () => {
                                abortedOpens++;
                              },
                              { once: true },
                            );
                            return {
                              skip: (n) => cur.skip(n),
                              next: (out) => Promise.resolve().then(() => cur.next(out)),
                              close: () => cur.close(),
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
          const prep = core.prepare(
            "SELECT id, (SELECT label FROM dup WHERE id = 3) AS lbl FROM item WHERE id = 1",
          );
          const res = await core.read(prep, [], undefined, core.harness.governor, asyncDupSnap);
          expect(oracleRows(res)).toEqual([{ id: 1, lbl: "z" }]);
          expect(abortedOpens).toBe(1);
        } finally {
          snap.release();
        }
      }

      // Live governor charge for buffered initPlan scalar value: the dedicated init scalar grant
      // holds >= 4000 bytes while the cursor is open and frees them explicitly before grant.close().
      const largeRows = Array.from({ length: 400 }, (_, i) => ({
        id: 100 + i,
        k: i % 5,
        pad: "p".repeat(120),
      }));
      await core.writeBatch("insertBatch", "item", largeRows);
      const wideLabel = "w".repeat(4000);
      await core.execute(`INSERT INTO dup VALUES (99, 99, '${wideLabel}')`);
      const gov = new Governor(32 * 1024 * 1024);
      let initGrant: Grant | null = null;
      const grantEvents: string[] = [];
      const origTryAdmit = gov.tryAdmit.bind(gov);
      vi.spyOn(gov, "tryAdmit").mockImplementation((req) => {
        const g = origTryAdmit(req);
        if (g !== null && /\/init#\d+\/scalar$/.test(req.label)) {
          initGrant = g;
          const origFree = g.free.bind(g);
          const origClose = g.close.bind(g);
          g.free = (bytes: number) => {
            grantEvents.push(`free:${String(bytes)}`);
            origFree(bytes);
          };
          g.close = () => {
            grantEvents.push(`close:allocated=${String(g.allocated)}`);
            origClose();
          };
        }
        return g;
      });
      const prepared = core.prepare(
        "SELECT id, pad, (SELECT label FROM dup WHERE id = 99) AS big FROM item ORDER BY id",
      );
      const started = core.start(prepared, [], undefined, gov);
      try {
        const frame = await started.execution.results.next();
        expect(frame).not.toBeNull();
        expect(initGrant).not.toBeNull();
        expect((initGrant as Grant | null)?.allocated).toBeGreaterThanOrEqual(4000);
        frame?.release();
      } finally {
        started.execution.cancel();
        await started.execution.executed.catch(() => undefined);
        started.release();
      }
      expect(grantEvents.some((e) => e.startsWith("free:"))).toBe(true);
      expect(grantEvents).toContain("close:allocated=0");
      expect(gov.usedBytes).toBe(0);
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);

    // Cold index read immediately after reopen must never poison shared directory fills with 53200.
    const backend = new MemoryBackend();
    let db = await MinnowDatabase.open({ backend });
    try {
      await db.execute("CREATE TABLE cold (id INT PRIMARY KEY, k INT, s TEXT)");
      await db.execute("CREATE INDEX cold_s ON cold (s)");
      await db.execute(
        "INSERT INTO cold SELECT g, g % 50, 's' || g FROM generate_series(1, 30000) x(g)",
      );
      await db.close();
      for (let attempt = 0; attempt < 6; attempt++) {
        db = await MinnowDatabase.open({ backend });
        const res = await db.query("SELECT (SELECT id FROM cold WHERE s = 's77') AS x");
        expect(res.rows(), `cold reopen attempt ${String(attempt)}`).toEqual([{ x: 77 }]);
        await db.close();
      }
    } finally {
      await db.close().catch(() => undefined);
    }
  }, 60_000);
});
