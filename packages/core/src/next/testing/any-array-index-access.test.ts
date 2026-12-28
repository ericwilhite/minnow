/**
 * Dynamic index lookup for `col = ANY($1)` (and `= ANY(array_expr)`).
 *
 * Verifies:
 * - EXPLAIN / IR plan selection (`keyLookup` with `arrayKeys`, NOT `scan`) for SELECT, UPDATE, DELETE
 *   on primary keys, unique indexes, non-unique secondary indexes, equality-only enum indexes,
 *   and composite indexes (equality prefix + array key; prefix array with proven non-null suffix).
 * - IR structural validity (`checkPlan`).
 * - Exact semantic parity against full table scan (and PGlite 18) across int4, int8, text,
 *   numeric(12,2), date, timestamp, timestamptz, uuid, enum, and float8:
 *   empty arrays, NULL arrays, NULL elements, duplicate elements (zero duplicate rows),
 *   non-matching / partial matches, 2-D arrays, multi-batch results (2,000+ elements),
 *   UPDATE/DELETE with residual filters (`_synced = true AND pk = ANY($1)`), stored + reopened segments.
 * - Safety: widening mismatches (`int4 = ANY($bigint[])`, `int8 = ANY($int4[])`), nullable composite
 *   suffixes, and non-byte collations stay safe and match scan semantics.
 * - Memory-governor pressure (tight cap + wide text keys + sparse locator spill) and AbortSignal
 *   cancellation with zero leaked bytes.
 * - Paired work check on a 50,000-row table confirming `WHERE pk = ANY($1)` with 20 keys
 *   reads orders of magnitude fewer rows and fewer pages than a full table scan, while
 *   non-selective batches stay at scan-bounded page and row work.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { resultCell } from "../owner/result.js";
import { Governor } from "../memory/governor.js";
import { QueryCancelledError, UnsupportedPlanError } from "../exec/errors.js";
import { directChunkReads, type ChunkPages, type ChunkReads } from "../exec/scan.js";
import { checkPlan } from "./ir-check.js";
import { run as runReference } from "./ir-reference.js";
import { StandinExecutor, StandinWritePath } from "./owner-standins.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";
import { operators, withoutIndexes } from "./query-index.test-support.js";

let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
});

interface ReadWork {
  pagesLoaded: number;
  rowsRead: number;
}

function createCountingReads(): { readonly reads: ChunkReads; readonly work: ReadWork } {
  const work: ReadWork = { pagesLoaded: 0, rowsRead: 0 };
  const wrap = (reader: ChunkPages): ChunkPages =>
    new Proxy(reader, {
      get(target, prop, receiver) {
        const value: unknown = Reflect.get(target, prop, target);
        if (typeof value !== "function") return value;
        const fn = value as (...args: unknown[]) => unknown;
        switch (prop) {
          case "load":
            return (pages: readonly number[]) => {
              work.pagesLoaded += pages.length;
              return fn.call(target, pages);
            };
          case "decodeRange":
          case "decodeCodes":
            return (from: number, to: number, ...rest: unknown[]) => {
              work.rowsRead += to - from;
              return fn.call(target, from, to, ...rest);
            };
          case "gather":
            return (
              rows: { readonly length: number },
              targetVec: unknown,
              at?: number,
              start = 0,
              end = rows.length,
            ) => {
              work.rowsRead += end - start;
              return fn.call(target, rows, targetVec, at, start, end);
            };
          case "gatherCodes":
            return (
              rows: { readonly length: number },
              codes: unknown,
              validity: unknown,
              at?: number,
              start = 0,
              end = rows.length,
            ) => {
              work.rowsRead += end - start;
              return fn.call(target, rows, codes, validity, at, start, end);
            };
          case "consumePage":
            return (
              page: number,
              rows: { readonly start: number; readonly end: number } | null,
              from: number,
              to: number,
              state: unknown,
              kernel: unknown,
            ) => {
              work.rowsRead += rows === null ? to - from : rows.end - rows.start;
              return fn.call(target, page, rows, from, to, state, kernel);
            };
          case "select":
          case "selectMask":
            return (compiled: unknown, from: number, to: number, ...rest: unknown[]) => {
              work.rowsRead += to - from;
              return fn.call(target, compiled, from, to, ...rest);
            };
          case "refine":
            return (
              compiled: unknown,
              rows: unknown,
              start: number,
              end: number,
              ...rest: unknown[]
            ) => {
              work.rowsRead += end - start;
              return fn.call(target, compiled, rows, start, end, ...rest);
            };
          default:
            return (...args: unknown[]): unknown => {
              const res = fn.apply(target, args);
              return res === target ? (receiver as unknown) : res;
            };
        }
      },
    });
  const reads: ChunkReads = {
    open(pages, chunk, options) {
      const opened = directChunkReads.open(pages, chunk, options);
      return opened instanceof Promise ? opened.then(wrap) : wrap(opened);
    },
  };
  return { reads, work };
}

async function runPreparedWork(
  core: StorageCore,
  prepared: ReturnType<StorageCore["prepare"]>,
  params: readonly unknown[],
): Promise<{ readonly rows: number; readonly pagesLoaded: number; readonly rowsRead: number }> {
  const { reads, work } = createCountingReads();
  const snapshot = core.harness.path.pin();
  try {
    const execution = prepared.execute({
      snapshot,
      statement: null,
      parameters: params as never,
      statementTime: core.statementTime,
      governor: core.harness.governor,
      spill: core.spill,
      queryId: 1,
      reads,
      sequences: null,
      sequenceSession: null,
      returning: "atExecuted",
    });
    for (;;) {
      const frame = await execution.results.next();
      if (frame === null) break;
      frame.release();
    }
    const done = await execution.executed;
    return { rows: done.rowCount, pagesLoaded: work.pagesLoaded, rowsRead: work.rowsRead };
  } finally {
    snapshot.release();
  }
}

async function openMinnow(memoryLimitBytes?: number): Promise<MinnowDatabase> {
  return MinnowDatabase.open({
    backend: new MemoryBackend(),
    ...(memoryLimitBytes !== undefined ? { memoryLimitBytes } : {}),
  });
}

async function queryCells(
  db: MinnowDatabase,
  sql: string,
  params: readonly unknown[] = [],
): Promise<unknown[][]> {
  const res = await db.query(sql, params as never);
  const rows: unknown[][] = [];
  for (let r = 0; r < res.rowCount; r++) {
    const row: unknown[] = [];
    for (let c = 0; c < res.columns.length; c++) row.push(resultCell(res, r, c));
    rows.push(row);
  }
  return rows;
}

describe("dynamic index lookup for col = ANY($1)", () => {
  it("plans keyLookup (not scan) for SELECT, UPDATE, DELETE on PK, unique, secondary, enum, and composite indexes", async () => {
    const db = await openMinnow();
    try {
      await db.execute("CREATE TYPE order_status AS ENUM ('draft', 'open', 'closed')");
      await db.execute(`
        CREATE TABLE docs (
          id INT PRIMARY KEY,
          ext_id TEXT UNIQUE,
          offline_key TEXT,
          tenant_id INT NOT NULL,
          seq_no INT NOT NULL,
          nullable_tag INT,
          status order_status,
          synced BOOLEAN NOT NULL DEFAULT true,
          payload TEXT
        )
      `);
      await db.execute("CREATE INDEX idx_docs_offline ON docs(offline_key)");
      await db.execute("CREATE INDEX idx_docs_tenant_seq ON docs(tenant_id, seq_no)");
      await db.execute("CREATE INDEX idx_docs_tenant_null ON docs(tenant_id, nullable_tag)");
      await db.execute("CREATE INDEX idx_docs_status ON docs(status)");

      const expectKeyLookup = async (sql: string) => {
        const exp = await db.explain(sql);
        expect(exp.text, `expected keyLookup for: ${sql}\n${exp.text}`).toContain("keyLookup");
        expect(exp.text, `did not expect scan for: ${sql}\n${exp.text}`).not.toMatch(/\bscan\b/u);
      };

      const expectScan = async (sql: string) => {
        const exp = await db.explain(sql);
        expect(exp.text, `expected scan for: ${sql}\n${exp.text}`).toMatch(/\bscan\b/u);
        expect(exp.text, `did not expect keyLookup for: ${sql}\n${exp.text}`).not.toContain(
          "keyLookup",
        );
      };

      // Primary key & unique index: SELECT, UPDATE, DELETE (including residual predicates).
      await expectKeyLookup("SELECT id, payload FROM docs WHERE id = ANY($1)");
      await expectKeyLookup("SELECT id, payload FROM docs WHERE ext_id = ANY($1)");
      await expectKeyLookup("UPDATE docs SET payload = 'x' WHERE id = ANY($1)");
      await expectKeyLookup("DELETE FROM docs WHERE synced = true AND id = ANY($1)");
      await expectKeyLookup(
        "UPDATE docs SET payload = 'y' WHERE synced = true AND ext_id = ANY($1) RETURNING id",
      );

      // Non-unique secondary index & equality-only enum index.
      await expectKeyLookup("SELECT id FROM docs WHERE offline_key = ANY($1)");
      await expectKeyLookup(
        "DELETE FROM docs WHERE synced = true AND offline_key = ANY($1) RETURNING id",
      );
      await expectKeyLookup("UPDATE docs SET synced = false WHERE offline_key = ANY($1)");
      await expectKeyLookup("SELECT id FROM docs WHERE status = ANY($1)");

      // Composite index: leading equality + array on next column.
      await expectKeyLookup("SELECT id FROM docs WHERE tenant_id = $1 AND seq_no = ANY($2)");
      await expectKeyLookup("SELECT id FROM docs WHERE tenant_id = $1 AND nullable_tag = ANY($2)");
      // Composite prefix array with NOT NULL suffix is safe.
      await expectKeyLookup("SELECT id FROM docs WHERE tenant_id = ANY($1)");

      // Safety fallbacks: widening/narrowing mismatches, non-equality, ALL, unindexed, non-byte collation.
      await db.execute("CREATE TABLE arr_types (bigs BIGINT[], smalls SMALLINT[], ints INT[])");
      await expectScan("SELECT id FROM docs WHERE id = ANY(ARRAY[1::bigint, 5000000000::bigint])");
      await expectScan("SELECT d.id FROM docs d CROSS JOIN arr_types a WHERE d.id = ANY(a.bigs)");
      await expectScan("SELECT d.id FROM docs d CROSS JOIN arr_types a WHERE d.id = ANY(a.smalls)");
      await expectScan("SELECT id FROM docs WHERE payload = ANY($1)"); // unindexed
      await expectScan("SELECT id FROM docs WHERE id <> ANY($1)"); // non-equality op
      await expectScan("SELECT id FROM docs WHERE id = ALL($1)"); // ALL, not ANY
      await expectScan(
        `SELECT id FROM docs WHERE ext_id COLLATE "und-x-icu" = ANY(ARRAY['a', 'b'])`,
      );

      // Nullable composite suffix: drop the NOT NULL composite index and verify nullable suffix stays scan.
      await db.execute("DROP INDEX idx_docs_tenant_seq");
      await expectScan("SELECT id FROM docs WHERE tenant_id = ANY($1)");
      // Proven non-null suffix allows prefix keyLookup safely.
      await expectKeyLookup(
        "SELECT id FROM docs WHERE tenant_id = ANY($1) AND nullable_tag IS NOT NULL",
      );
    } finally {
      await db.close();
    }
  });

  it("matches full-scan and PGlite across int4, int8, text, numeric(12,2), date, timestamp, uuid, enum, float8, and edge cases", async () => {
    const db = await openMinnow();
    try {
      await pg.exec("DROP TABLE IF EXISTS typed_any");
      await pg.exec("DROP TYPE IF EXISTS any_status");
      const ddl = [
        "CREATE TYPE any_status AS ENUM ('a', 'b', 'c')",
        `CREATE TABLE typed_any (
          id INT PRIMARY KEY,
          big BIGINT UNIQUE,
          txt TEXT,
          num NUMERIC(12, 2),
          d DATE,
          ts TIMESTAMP,
          u UUID,
          st any_status,
          flt DOUBLE PRECISION,
          grp INT NOT NULL,
          sub INT NOT NULL
        )`,
        "CREATE INDEX idx_ta_txt ON typed_any(txt)",
        "CREATE INDEX idx_ta_num ON typed_any(num)",
        "CREATE INDEX idx_ta_d ON typed_any(d)",
        "CREATE INDEX idx_ta_ts ON typed_any(ts)",
        "CREATE INDEX idx_ta_u ON typed_any(u)",
        "CREATE INDEX idx_ta_st ON typed_any(st)",
        "CREATE INDEX idx_ta_flt ON typed_any(flt)",
        "CREATE INDEX idx_ta_grp_sub ON typed_any(grp, sub)",
      ];
      for (const sql of ddl) {
        await db.execute(sql);
        await pg.exec(sql);
      }

      const uuids = [
        "11111111-1111-4111-8111-111111111111",
        "22222222-2222-4222-8222-222222222222",
        "33333333-3333-4333-8333-333333333333",
        "44444444-4444-4444-8444-444444444444",
        "55555555-5555-4555-8555-555555555555",
      ] as const;
      const inserts = [
        `INSERT INTO typed_any VALUES
          (1, 1000000000001, 'alpha', 10.50, DATE '2025-01-01', TIMESTAMP '2025-01-01 00:00:00', '${uuids[0]}', 'a', 0.0, 1, 10),
          (2, 1000000000002, 'beta',  20.00, DATE '2025-02-15', TIMESTAMP '2025-02-15 12:30:00', '${uuids[1]}', 'b', -1.5, 1, 20),
          (3, 1000000000003, 'alpha', 10.50, DATE '2025-01-01', TIMESTAMP '2025-01-01 00:00:00', '${uuids[2]}', 'a', 2.25, 2, 10),
          (4, 1000000000004, NULL,    NULL,  NULL,              NULL,                             NULL,          NULL, 'NaN'::float8, 2, 20),
          (5, 1000000000005, 'gamma', -0.25, DATE '2025-12-31', TIMESTAMP '2025-12-31 23:59:59', '${uuids[4]}', 'c', 3.5, 1, 30)`,
      ];
      for (const sql of inserts) {
        await db.execute(sql);
        await pg.exec(sql);
      }

      const checkParity = async (
        indexedSql: string,
        scanSql: string,
        params: readonly unknown[],
        pgParams: readonly unknown[] = params,
      ) => {
        const exp = await db.explain(indexedSql);
        expect(exp.text, `expected keyLookup for: ${indexedSql}\n${exp.text}`).toContain(
          "keyLookup",
        );
        const scanExp = await db.explain(scanSql);
        expect(scanExp.text, `expected scan for: ${scanSql}\n${scanExp.text}`).toMatch(/\bscan\b/u);

        const actual = await queryCells(db, indexedSql, params);
        const scanned = await queryCells(db, scanSql, params);
        const pgRes = await pg.query(indexedSql, [...pgParams], { rowMode: "array" });

        expect(actual, `indexed vs scan mismatch for ${indexedSql}`).toEqual(scanned);
        expect(actual, `indexed vs PGlite mismatch for ${indexedSql}`).toEqual(pgRes.rows);
      };

      // int4: empty, NULL array, NULL elements, duplicates, partial matches, non-matching, 2-D array literal.
      for (const arr of [[], null, [1, null, 3], [1, 1, 2, 2, 1], [99, 100], [3, 99, 1, null, 3]]) {
        await checkParity(
          "SELECT id FROM typed_any WHERE id = ANY($1) ORDER BY id",
          "SELECT id FROM typed_any WHERE id = ANY($1) OR false ORDER BY id",
          [arr],
        );
      }
      // 2-D array literal (coerced to int[] by `= ANY`).
      const twoDExp = await db.explain(
        "SELECT id FROM typed_any WHERE id = ANY('{{1,2},{2,5}}') ORDER BY id",
      );
      expect(twoDExp.text).toContain("keyLookup");
      expect(
        await queryCells(
          db,
          "SELECT id FROM typed_any WHERE id = ANY('{{1,2},{2,5}}') ORDER BY id",
        ),
      ).toEqual([[1], [2], [5]]);

      // int8 (values beyond 32-bit int range, duplicates, NULL elements).
      await checkParity(
        "SELECT id FROM typed_any WHERE big = ANY($1) ORDER BY id",
        "SELECT id FROM typed_any WHERE big = ANY($1) OR false ORDER BY id",
        [[1000000000001n, null, 1000000000005n, 1000000000001n, 9999999999999n]],
        [["1000000000001", null, "1000000000005", "1000000000001", "9999999999999"]],
      );

      // text (non-unique secondary index: 'alpha' matches 2 rows, duplicated in array -> each emitted once!).
      await checkParity(
        "SELECT id FROM typed_any WHERE txt = ANY($1) ORDER BY id",
        "SELECT id FROM typed_any WHERE txt = ANY($1) OR false ORDER BY id",
        [["alpha", "alpha", null, "missing", "gamma"]],
      );

      // numeric(12,2): scale normalization ('10.5' matches 10.50, duplicates, negative, NULL).
      await checkParity(
        "SELECT id FROM typed_any WHERE num = ANY($1) ORDER BY id",
        "SELECT id FROM typed_any WHERE num = ANY($1) OR false ORDER BY id",
        [["10.5", "10.50", "-0.25", null, "999.99"]],
      );

      // date (non-unique secondary index, duplicates, NULL).
      await checkParity(
        "SELECT id FROM typed_any WHERE d = ANY($1) ORDER BY id",
        "SELECT id FROM typed_any WHERE d = ANY($1) OR false ORDER BY id",
        [["2025-01-01", "2025-01-01", null, "2025-12-31", "2099-01-01"]],
      );

      // timestamp (non-unique secondary index, duplicates, NULL).
      await checkParity(
        "SELECT id FROM typed_any WHERE ts = ANY($1) ORDER BY id",
        "SELECT id FROM typed_any WHERE ts = ANY($1) OR false ORDER BY id",
        [["2025-01-01 00:00:00", "2025-02-15 12:30:00", "2025-01-01 00:00:00", null]],
      );

      // uuid (secondary index, duplicates, NULL).
      await checkParity(
        "SELECT id FROM typed_any WHERE u = ANY($1) ORDER BY id",
        "SELECT id FROM typed_any WHERE u = ANY($1) OR false ORDER BY id",
        [[uuids[0], uuids[4], uuids[0], null, uuids[3]]],
      );

      // enum (equality-only index).
      await checkParity(
        "SELECT id FROM typed_any WHERE st = ANY($1) ORDER BY id",
        "SELECT id FROM typed_any WHERE st = ANY($1) OR false ORDER BY id",
        [["a", "a", "c", null]],
        ["{a,a,c,NULL}"],
      );

      // float8 (-0.0 matches 0.0, NaN matches NaN in PostgreSQL).
      await checkParity(
        "SELECT id FROM typed_any WHERE flt = ANY($1) ORDER BY id",
        "SELECT id FROM typed_any WHERE flt = ANY($1) OR false ORDER BY id",
        [[-0.0, Number.NaN, 3.5, -0.0, null]],
      );

      // Composite index: equality prefix + array key, including NULL prefix.
      await checkParity(
        "SELECT id FROM typed_any WHERE grp = $1 AND sub = ANY($2) ORDER BY id",
        "SELECT id FROM typed_any WHERE (grp = $1 AND sub = ANY($2)) OR false ORDER BY id",
        [1, [10, 30, 10, null]],
      );
      await checkParity(
        "SELECT id FROM typed_any WHERE grp = $1 AND sub = ANY($2) ORDER BY id",
        "SELECT id FROM typed_any WHERE (grp = $1 AND sub = ANY($2)) OR false ORDER BY id",
        [null, [10, 20]],
      );

      // Composite prefix array key with NOT NULL suffix.
      await checkParity(
        "SELECT id FROM typed_any WHERE grp = ANY($1) ORDER BY id",
        "SELECT id FROM typed_any WHERE grp = ANY($1) OR false ORDER BY id",
        [[2, 2, 1, null]],
      );

      // Type-widening and type-narrowing mismatches stay safe (fall back to scan and match PG).
      await db.execute("CREATE TABLE arr_holder (bigs BIGINT[], ints INT[])");
      await db.execute(
        "INSERT INTO arr_holder VALUES (ARRAY[1::bigint, 5000000000::bigint, 3::bigint], ARRAY[1, 2, 3])",
      );
      const widenSql =
        "SELECT t.id FROM typed_any t CROSS JOIN arr_holder h WHERE t.id = ANY(h.bigs) ORDER BY t.id";
      expect((await db.explain(widenSql)).text).not.toContain("keyLookup");
      expect(await queryCells(db, widenSql)).toEqual([[1], [3]]);

      const narrowSql =
        "SELECT t.id FROM typed_any t CROSS JOIN arr_holder h WHERE t.big = ANY(h.ints) ORDER BY t.id";
      expect((await db.explain(narrowSql)).text).not.toContain("keyLookup");
      expect(await queryCells(db, narrowSql)).toEqual([]);

      // LIMIT early stop with array keyLookup.
      const limited = await queryCells(db, "SELECT id FROM typed_any WHERE id = ANY($1) LIMIT 2", [
        [1, 2, 3, 4, 5],
      ]);
      expect(limited).toHaveLength(2);
    } finally {
      await db.close();
    }
  });

  it("handles large arrays (2,000+ elements), multi-batch results, stored/reopened segments, IR checks, and UPDATE/DELETE with residual filters", async () => {
    const core = new StorageCore(16);
    Object.assign(core.harness, { governor: new Governor(32 << 20) });
    await core.open();
    try {
      await core.execute(`
        CREATE TABLE sync_rows (
          id INT PRIMARY KEY,
          offline_key TEXT,
          synced BOOLEAN NOT NULL,
          val INT NOT NULL
        )
      `);
      await core.execute("CREATE INDEX idx_sync_offline ON sync_rows(offline_key)");

      // Insert 3,000 rows in chunks to create multiple segments and flush to storage.
      const total = 3000;
      for (let start = 1; start <= total; start += 100) {
        const values = Array.from({ length: Math.min(100, total - start + 1) }, (_, offset) => {
          const i = start + offset;
          return `(${String(i)}, 'ok-${String(i % 1500)}', ${i % 2 === 0 ? "true" : "false"}, ${String(i * 10)})`;
        }).join(",");
        await core.execute(`INSERT INTO sync_rows VALUES ${values}`);
      }
      await core.harness.path.quiesce();
      await core.harness.path.recycleLog();
      await core.reopen();

      // Check IR structural validity via checkPlan for SELECT, UPDATE, DELETE on PK & secondary index.
      for (const sql of [
        "SELECT id, val FROM sync_rows WHERE id = ANY($1)",
        "SELECT id, val FROM sync_rows WHERE offline_key = ANY($1)",
        "UPDATE sync_rows SET val = val + 1 WHERE synced = true AND id = ANY($1) RETURNING id, val",
        "DELETE FROM sync_rows WHERE synced = true AND id = ANY($1) RETURNING id",
        "DELETE FROM sync_rows WHERE synced = true AND offline_key = ANY($1) RETURNING id",
      ]) {
        const lowered = core.lowerer.lower(sql, core.context());
        if (lowered.kind !== "query" && lowered.kind !== "modify") throw new Error("plan expected");
        checkPlan(lowered.plan, core.context().catalog);
        expect(operators(lowered.plan.root)).toContain("keyLookup");
      }

      // Large array (2,200 elements with duplicates, NULLs, and misses) -> multi-batch SELECT (> BATCH_ROWS).
      const bigIds: Array<number | null> = [];
      for (let i = 1; i <= 1600; i++) bigIds.push(i);
      for (let i = 1; i <= 400; i++) bigIds.push(i); // duplicates
      for (let i = 0; i < 100; i++) bigIds.push(null);
      for (let i = 0; i < 100; i++) bigIds.push(99_000 + i); // misses

      const ctxOrig = core.context.bind(core);
      const runSelect = async (forceScan: boolean) => {
        core.context = () => {
          const c = ctxOrig();
          return { ...c, catalog: forceScan ? withoutIndexes(c.catalog) : c.catalog };
        };
        const res = await core.execute(
          "SELECT id, val FROM sync_rows WHERE id = ANY($1) ORDER BY id",
          [bigIds],
        );
        if (!("batches" in res)) throw new Error("rows expected");
        return oracleRows(res);
      };
      const indexedRows = await runSelect(false);
      const scannedRows = await runSelect(true);
      core.context = ctxOrig;
      expect(indexedRows).toHaveLength(1600);
      expect(indexedRows).toEqual(scannedRows);

      // Non-unique secondary index with 500 keys (each matching 2 rows = 1,000 rows) + duplicates.
      const offlineKeys = Array.from({ length: 500 }, (_, i) => `ok-${String(i)}`);
      const offlineWithDups = [...offlineKeys, ...offlineKeys.slice(0, 100), null, "ok-missing"];
      const secRes = await core.execute(
        "SELECT id FROM sync_rows WHERE offline_key = ANY($1) ORDER BY id",
        [offlineWithDups],
      );
      if (!("batches" in secRes)) throw new Error("rows expected");
      const secRows = oracleRows(secRes);
      expect(secRows).toHaveLength(1000);
      // Verify strictly distinct ids (no duplicate emissions).
      const uniqueSecIds = new Set(secRows.map((r) => r.id));
      expect(uniqueSecIds.size).toBe(1000);

      // UPDATE with residual filter (`synced = true AND id = ANY($1)`) and duplicate keys.
      const updIds = [1, 2, 2, 3, 4, 4, 5, 6, null, 99999];
      const updRes = await core.execute(
        "UPDATE sync_rows SET val = val + 7 WHERE synced = true AND id = ANY($1) RETURNING id, val",
        [updIds],
      );
      if (!("returning" in updRes)) throw new Error("returning expected");
      const updated = oracleRows(updRes.returning).sort((a, b) => Number(a.id) - Number(b.id));
      expect(updated).toEqual([
        { id: 2, val: 27 },
        { id: 4, val: 47 },
        { id: 6, val: 67 },
      ]);

      // DELETE with residual filter (`synced = true AND id = ANY($1)`) and duplicate keys.
      const delIds = [2, 2, 3, 4, 4, 8, 9, null, 88888];
      const delRes = await core.execute(
        "DELETE FROM sync_rows WHERE synced = true AND id = ANY($1) RETURNING id",
        [delIds],
      );
      if (!("returning" in delRes)) throw new Error("returning expected");
      const deleted = oracleRows(delRes.returning)
        .map((r) => Number(r.id))
        .sort((a, b) => a - b);
      expect(deleted).toEqual([2, 4, 8]);

      // DELETE via non-unique secondary index with residual filter and duplicates.
      const delSecRes = await core.execute(
        "DELETE FROM sync_rows WHERE synced = true AND offline_key = ANY($1) RETURNING id",
        [["ok-10", "ok-10", "ok-11", null]],
      );
      if (!("returning" in delSecRes)) throw new Error("returning expected");
      const deletedSec = oracleRows(delSecRes.returning)
        .map((r) => Number(r.id))
        .sort((a, b) => a - b);
      // ok-10 matches id=10 (synced=true) and id=1510 (synced=true); ok-11 matches id=11 (false) and id=1511 (false).
      expect(deletedSec).toEqual([10, 1510]);

      expect(core.spill.bytesInUse).toBe(0);
    } finally {
      await core.close();
    }
  });

  it("handles wide text keys under tight memory governor, spills sparse locators, and honors AbortSignal cancellation cleanly", async () => {
    const core = new StorageCore(1);
    const governor = new Governor(24 << 20);
    Object.assign(core.harness, { governor });
    await core.open();
    try {
      await core.execute("CREATE TABLE wide_any (k TEXT PRIMARY KEY, v INT)");
      const makeKey = (i: number) => `k${String(i).padStart(5, "0")}-${"x".repeat(12_000)}`;
      for (let i = 1; i <= 36; i++) {
        await core.execute("INSERT INTO wide_any VALUES ($1, $2)", [makeKey(i), i * 10]);
        if (i % 6 === 0) await core.harness.path.runMaintenance();
      }
      await core.harness.path.quiesce();
      await core.harness.path.recycleLog();
      await core.reopen();

      const lowered = core.lowerer.lower(
        "SELECT k, v FROM wide_any WHERE k = ANY($1) ORDER BY v",
        core.context(),
      );
      if (lowered.kind !== "query") throw new Error("query expected");
      expect(operators(lowered.plan.root)).toContain("keyLookup");

      // Wide 12 KiB keys in array parameter with duplicates + NULLs across >8 segments (exercises ModifyTargetSet).
      const lookupKeys: Array<string | null> = [];
      for (let i = 1; i <= 36; i++) lookupKeys.push(makeKey(i));
      lookupKeys.push(makeKey(1), makeKey(18), null, "nonexistent");

      const res = await core.execute(
        "SELECT v FROM wide_any WHERE k = ANY($1) ORDER BY v",
        [lookupKeys],
        AbortSignal.timeout(30_000),
      );
      if (!("batches" in res)) throw new Error("rows expected");
      expect(oracleRows(res)).toEqual(Array.from({ length: 36 }, (_, i) => ({ v: (i + 1) * 10 })));
      expect(core.spill.bytesInUse).toBe(0);
      expect(governor.loanedBytes).toBe(0);

      // Pre-aborted signal rejects cleanly with zero leaks.
      const preAborted = new AbortController();
      preAborted.abort(new Error("pre-aborted"));
      await expect(
        core.execute("SELECT v FROM wide_any WHERE k = ANY($1)", [lookupKeys], preAborted.signal),
      ).rejects.toThrow();
      expect(governor.loanedBytes).toBe(0);
      expect(core.spill.bytesInUse).toBe(0);

      // Mid-execution cancellation during a large array loop aborts promptly with zero leaks.
      const midCancel = new AbortController();
      const hugeMisses = Array.from({ length: 80_000 }, (_, i) => `miss-${String(i)}`);
      const timer = setTimeout(() => midCancel.abort(new Error("mid-run cancel")), 5);
      try {
        await expect(
          core.execute("SELECT v FROM wide_any WHERE k = ANY($1)", [hugeMisses], midCancel.signal),
        ).rejects.toSatisfy(
          (err: unknown) =>
            err instanceof QueryCancelledError ||
            (err instanceof Error && err.message === "mid-run cancel"),
        );
      } finally {
        clearTimeout(timer);
      }
      expect(governor.loanedBytes).toBe(0);
      expect(core.spill.bytesInUse).toBe(0);

      // Clean subsequent read proves zero lingering state after cancellation.
      const after = await core.execute("SELECT v FROM wide_any WHERE k = ANY($1)", [[makeKey(7)]]);
      if (!("batches" in after)) throw new Error("rows expected");
      expect(oracleRows(after)).toEqual([{ v: 70 }]);
    } finally {
      await core.close();
      expect(governor.usedBytes).toBe(0);
      expect(core.spill.bytesInUse).toBe(0);
    }
  });

  it("enforces non-byte collation refusal, evaluates arrayKeys in ir-reference, and refuses them in owner-standins", async () => {
    const core = new StorageCore(16);
    await core.open();
    try {
      await core.execute("CREATE TABLE col_t (id INT PRIMARY KEY, k TEXT NOT NULL)");
      await core.execute("CREATE INDEX idx_col_t_k ON col_t(k)");
      await core.execute("INSERT INTO col_t VALUES (1, 'a'), (2, 'b'), (3, 'c')");

      // Non-byte collation stays on scan and raises UnsupportedPlanError like = and IN.
      const icuSql = `SELECT id FROM col_t WHERE k COLLATE "und-x-icu" = ANY('{a}')`;
      const loweredIcu = core.lowerer.lower(icuSql, core.context());
      if (loweredIcu.kind !== "query") throw new Error("query expected");
      expect(operators(loweredIcu.plan.root)).not.toContain("keyLookup");
      await expect(core.execute(icuSql)).rejects.toThrow(UnsupportedPlanError);

      // ir-reference evaluates literal arrayKeys for SELECT and UPDATE (never silently []).
      const selSql = "SELECT id FROM col_t WHERE id = ANY('{1,2}') ORDER BY id";
      const loweredSel = core.lowerer.lower(selSql, core.context());
      if (loweredSel.kind !== "query") throw new Error("query expected");
      expect(operators(loweredSel.plan.root)).toContain("keyLookup");
      const tableId = core.context().catalog.tables[0]?.id ?? 1;
      const refTables = new Map<number, Array<Array<bigint | string>>>([
        [
          tableId,
          [
            [1n, "a"],
            [2n, "b"],
            [3n, "c"],
          ],
        ],
      ]);
      const refEnv = {
        catalog: core.context().catalog,
        tables: refTables,
        params: [],
        rules: () => ({ defaults: [], generated: [], checks: [] }),
        sequences: new Map<number, bigint>(),
      };
      const refRows = runReference(loweredSel.plan.root, refEnv);
      expect(refRows).toEqual([[1n], [2n]]);

      const updSql = "UPDATE col_t SET k = 'z' WHERE id = ANY('{1,3}') RETURNING id";
      const loweredUpd = core.lowerer.lower(updSql, core.context());
      if (loweredUpd.kind !== "modify") throw new Error("modify expected");
      expect(operators(loweredUpd.plan.root)).toContain("keyLookup");
      const updRows = runReference(loweredUpd.plan.root, refEnv);
      expect(updRows.map((r) => r[0])).toEqual([1n, 3n]);
      expect(refTables.get(tableId)).toEqual([
        [1n, "z"],
        [2n, "b"],
        [3n, "z"],
      ]);

      // owner-standins StandinExecutor refuses arrayKeys with UnsupportedPlanError (not []).
      const standinPath = new StandinWritePath();
      const standinExec = new StandinExecutor();
      const snap = standinPath.pin();
      try {
        const exec = standinExec.prepare(loweredSel.plan).execute({
          snapshot: snap,
          statement: null,
          parameters: [],
          statementTime: 0n,
          governor: new Governor(16 << 20),
          spill: core.spill,
          reads: directChunkReads,
          queryId: 1,
          signal: new AbortController().signal,
          sequences: null,
          sequenceSession: null,
          returning: "atExecuted",
        });
        await expect(exec.executed).rejects.toThrow(UnsupportedPlanError);
      } finally {
        snap.release();
      }
    } finally {
      await core.close();
    }
  });

  it("paired performance check across array sizes and cardinalities on 50,000 stored rows (beats scan when selective, never regresses on large batches or low cardinality)", async () => {
    const core = new StorageCore(2048);
    Object.assign(core.harness, { governor: new Governor(64 << 20) });
    await core.open();
    try {
      await core.execute(
        "CREATE TABLE perf_50k (id INT PRIMARY KEY, offline_key TEXT NOT NULL, grp INT NOT NULL, ten INT NOT NULL, payload TEXT NOT NULL)",
      );
      await core.execute("CREATE INDEX idx_perf_50k_offline ON perf_50k(offline_key)");
      await core.execute("CREATE INDEX idx_perf_50k_grp ON perf_50k(grp)");
      await core.execute("CREATE INDEX idx_perf_50k_ten ON perf_50k(ten)");
      const total = 50_000;
      const chunk = 1000;
      const pad = "p".repeat(120);
      for (let start = 1; start <= total; start += chunk) {
        const rows = Array.from({ length: chunk }, (_, offset) => {
          const i = start + offset;
          return `(${String(i)}, 'ok-${String(i).padStart(6, "0")}', ${String(i % 500)}, ${String(i % 10)}, '${pad}-${String(i)}')`;
        }).join(",");
        await core.execute(`INSERT INTO perf_50k VALUES ${rows}`);
      }
      await core.harness.path.quiesce();
      await core.harness.path.recycleLog();

      // Low-cardinality index (`ten`: 10 distinct values, 5,000 rows/key) is refused at plan time
      // when distinct statistics are present (and caught at runtime by adaptive fallback even without stats).
      const tenSql = "SELECT id, payload FROM perf_50k WHERE ten = ANY($1)";
      const perfTable = core.context().catalog.tables.find((t) => t.name === "perf_50k");
      const tenCol = perfTable?.columns.find((c) => c.name === "ten");
      if (!perfTable || !tenCol) throw new Error("perf_50k table/ten column expected");
      const statsContext = {
        ...core.context(),
        statistics: {
          table: (id: number) =>
            id === perfTable.id
              ? {
                  rowCount: total,
                  column: (colId: number) =>
                    colId === tenCol.id
                      ? { nullCount: 0, distinct: 10, min: 0, max: 9, averageWidth: 4 }
                      : null,
                }
              : null,
        },
      };
      const loweredTenWithStats = core.lowerer.lower(tenSql, statsContext);
      if (loweredTenWithStats.kind !== "query") throw new Error("query expected");
      expect(operators(loweredTenWithStats.plan.root)).not.toContain("keyLookup");

      // Large literal array on PK is refused at plan time.
      const largeLiteralSql = `SELECT id FROM perf_50k WHERE id = ANY('{${Array.from({ length: 400 }, (_, i) => i + 1).join(",")}}')`;
      const loweredLit = core.lowerer.lower(largeLiteralSql, statsContext);
      if (loweredLit.kind !== "query") throw new Error("query expected");
      expect(operators(loweredLit.plan.root)).not.toContain("keyLookup");

      const intIdxSql = "SELECT id, offline_key, payload FROM perf_50k WHERE id = ANY($1)";
      const intScanSql =
        "SELECT id, offline_key, payload FROM perf_50k WHERE id = ANY($1) OR false";
      const txtIdxSql = "SELECT id, offline_key, payload FROM perf_50k WHERE offline_key = ANY($1)";
      const txtScanSql =
        "SELECT id, offline_key, payload FROM perf_50k WHERE offline_key = ANY($1) OR false";
      const grpIdxSql = "SELECT id, payload FROM perf_50k WHERE grp = ANY($1)";
      const grpScanSql = "SELECT id, payload FROM perf_50k WHERE grp = ANY($1) OR false";
      const tenScanSql = "SELECT id, payload FROM perf_50k WHERE ten = ANY($1) OR false";

      for (const sql of [intIdxSql, txtIdxSql, grpIdxSql]) {
        const lowered = core.lowerer.lower(sql, core.context());
        if (lowered.kind !== "query") throw new Error("query expected");
        expect(operators(lowered.plan.root)).toContain("keyLookup");
      }

      const prepIntIdx = core.prepare(intIdxSql);
      const prepIntScan = core.prepare(intScanSql);
      const prepTxtIdx = core.prepare(txtIdxSql);
      const prepTxtScan = core.prepare(txtScanSql);
      const prepGrpIdx = core.prepare(grpIdxSql);
      const prepGrpScan = core.prepare(grpScanSql);
      const prepTen = core.prepare(tenSql);
      const prepTenScan = core.prepare(tenScanSql);

      const makeIds = (n: number) =>
        Array.from({ length: n }, (_, i) => Math.floor(((i + 1) * total) / (n + 1)));
      const int20 = makeIds(20);
      const int200 = makeIds(200);
      const int2000 = makeIds(2000);
      const int20000 = makeIds(20_000);
      const txt20 = int20.map((i) => `ok-${String(i).padStart(6, "0")}`);
      const txt2000 = int2000.map((i) => `ok-${String(i).padStart(6, "0")}`);
      const grp1 = [7];
      const grp5 = [1, 2, 3, 4, 5];
      const grp200 = Array.from({ length: 200 }, (_, i) => i);
      const ten1 = [3];
      const ten10 = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9];

      const cases: Array<{
        readonly label: string;
        readonly idx: ReturnType<StorageCore["prepare"]>;
        readonly scan: ReturnType<StorageCore["prepare"]>;
        readonly params: readonly unknown[];
        readonly expectedRows: number;
        readonly expectSelective?: boolean;
      }> = [
        {
          label: "PK id n=20",
          idx: prepIntIdx,
          scan: prepIntScan,
          params: [int20],
          expectedRows: 20,
          expectSelective: true,
        },
        {
          label: "PK id n=200",
          idx: prepIntIdx,
          scan: prepIntScan,
          params: [int200],
          expectedRows: 200,
        },
        {
          label: "PK id n=2000",
          idx: prepIntIdx,
          scan: prepIntScan,
          params: [int2000],
          expectedRows: 2000,
        },
        {
          label: "PK id n=20000",
          idx: prepIntIdx,
          scan: prepIntScan,
          params: [int20000],
          expectedRows: 20_000,
        },
        {
          label: "text k n=20",
          idx: prepTxtIdx,
          scan: prepTxtScan,
          params: [txt20],
          expectedRows: 20,
          expectSelective: true,
        },
        {
          label: "text k n=2000",
          idx: prepTxtIdx,
          scan: prepTxtScan,
          params: [txt2000],
          expectedRows: 2000,
        },
        {
          label: "grp(100/k) n=1",
          idx: prepGrpIdx,
          scan: prepGrpScan,
          params: [grp1],
          expectedRows: 100,
        },
        {
          label: "grp(100/k) n=5",
          idx: prepGrpIdx,
          scan: prepGrpScan,
          params: [grp5],
          expectedRows: 500,
        },
        {
          label: "grp(100/k) n=200",
          idx: prepGrpIdx,
          scan: prepGrpScan,
          params: [grp200],
          expectedRows: 20_000,
        },
        {
          label: "ten(5000/k) n=1",
          idx: prepTen,
          scan: prepTenScan,
          params: [ten1],
          expectedRows: 5000,
        },
        {
          label: "ten(5000/k) n=10",
          idx: prepTen,
          scan: prepTenScan,
          params: [ten10],
          expectedRows: 50_000,
        },
      ];

      const report: string[] = ["[work 50k stored rows, adaptive = ANY($1)]"];
      for (const c of cases) {
        const scanWork = await runPreparedWork(core, c.scan, c.params);
        const idxWork = await runPreparedWork(core, c.idx, c.params);
        expect(scanWork.rows, c.label).toBe(c.expectedRows);
        expect(idxWork.rows, c.label).toBe(c.expectedRows);
        report.push(
          `  ${c.label.padEnd(18)} any=(pages=${String(idxWork.pagesLoaded)}, rows=${String(idxWork.rowsRead)}) | scan=(pages=${String(scanWork.pagesLoaded)}, rows=${String(scanWork.rowsRead)})`,
        );
        if (c.expectSelective === true) {
          // Selective lookup reads far fewer rows and strictly fewer pages than a full scan.
          expect(idxWork.rowsRead, `${c.label} rowsRead`).toBeLessThan(scanWork.rowsRead / 10);
          expect(idxWork.pagesLoaded, `${c.label} pagesLoaded`).toBeLessThan(scanWork.pagesLoaded);
        } else {
          // Adaptive fallback stays at scan-bounded work (never scattered multi-pass fetches).
          expect(idxWork.pagesLoaded, `${c.label} pagesLoaded`).toBeLessThanOrEqual(
            scanWork.pagesLoaded,
          );
          expect(idxWork.rowsRead, `${c.label} rowsRead`).toBeLessThanOrEqual(scanWork.rowsRead);
        }
      }
      console.log(report.join("\n"));
    } finally {
      await core.close();
    }
  }, 90_000);

  it("handles fallback scans across small-group tables, 24/64 MiB caps, production MinnowDatabase transactions, and literal arrays without statistics", async () => {
    // StorageCore(256), 20k rows, caps 24 MiB and 64 MiB, n=34, 50, 200, UPDATE RETURNING.
    for (const capMiB of [24, 64]) {
      const core = new StorageCore(256);
      const governor = new Governor(capMiB << 20);
      Object.assign(core.harness, { governor });
      await core.open();
      try {
        await core.execute(
          "CREATE TABLE t20k (id INT PRIMARY KEY, g INT NOT NULL, v TEXT NOT NULL)",
        );
        await core.execute("CREATE INDEX idx_t20k_g ON t20k(g)");
        for (let start = 1; start <= 20_000; start += 1000) {
          const rows = Array.from({ length: 1000 }, (_, off) => {
            const i = start + off;
            return `(${String(i)}, ${String(i % 200)}, 'payload-${String(i).padStart(6, "0")}-${"x".repeat(40)}')`;
          }).join(",");
          await core.execute(`INSERT INTO t20k VALUES ${rows}`);
        }
        await core.harness.path.quiesce();
        await core.harness.path.recycleLog();

        for (const n of [34, 50, 200]) {
          const ids = Array.from({ length: n }, (_, i) => i * 50 + 1);
          const res = await core.execute("SELECT id FROM t20k WHERE id = ANY($1)", [ids]);
          if (!("batches" in res)) throw new Error("rows expected");
          expect(oracleRows(res), `cap=${String(capMiB)} n=${String(n)}`).toHaveLength(n);
          expect(governor.loanedBytes).toBe(0);
        }

        const updGroups = Array.from({ length: 50 }, (_, i) => i);
        const upd = await core.execute(
          "UPDATE t20k SET g = g + 1000 WHERE g = ANY($1) RETURNING id",
          [updGroups],
        );
        if (!("returning" in upd)) throw new Error("returning expected");
        expect(oracleRows(upd.returning)).toHaveLength(5000);
        expect(governor.loanedBytes).toBe(0);
        expect(core.spill.bytesInUse).toBe(0);
      } finally {
        await core.close();
      }
    }

    // Production MinnowDatabase with 100k rows inside db.transaction,
    // large fallback arrays (2001 PK keys, 601 secondary keys), and literal arrays without stats.
    const backend = new MemoryBackend();
    let db = await MinnowDatabase.open({ backend });
    try {
      await db.execute(
        "CREATE TABLE prod_big (id INT PRIMARY KEY, g INT NOT NULL, h INT NOT NULL, k TEXT NOT NULL, pad TEXT NOT NULL)",
      );
      await db.execute("CREATE INDEX idx_prod_big_g ON prod_big(g)");
      await db.execute("CREATE INDEX idx_prod_big_h ON prod_big(h)");
      await db.execute("CREATE INDEX idx_prod_big_k ON prod_big(k)");

      const total = 100_000;
      const batchSize = 10_000;
      const pad = "p".repeat(64);
      for (let start = 1; start <= total; start += batchSize) {
        const ids: number[] = [];
        const gs: number[] = [];
        const hs: number[] = [];
        const ks: string[] = [];
        const pads: string[] = [];
        for (let i = start; i < start + batchSize; i++) {
          ids.push(i);
          gs.push(i % 1000);
          hs.push(i % 20_000);
          ks.push(`k${String(i)}`);
          pads.push(`${pad}-${String(i)}`);
        }
        await db.insert("prod_big", { columns: { id: ids, g: gs, h: hs, k: ks, pad: pads } });
      }
      // Close and reopen on the same MemoryBackend so the 100k-row bulk load's background log
      // recycle settles before paired query timings run (avoids overlapping flush/recycle slices
      // on the same JS event loop under slow CI runners).
      await db.close();
      db = await MinnowDatabase.open({ backend });

      // Without planning statistics, literal arrays still plan keyLookup (not scan).
      expect(
        (await db.explain("SELECT id FROM prod_big WHERE id = ANY('{1,2,3,4,5,6,7,8,9}')")).text,
      ).toContain("keyLookup");
      expect(
        (await db.explain("SELECT id FROM prod_big WHERE k = ANY('{k5,k77}')")).text,
      ).toContain("keyLookup");

      const pk2001 = Array.from({ length: 2001 }, (_, i) => i * 40 + 1);
      const g601 = Array.from({ length: 601 }, (_, i) => i);

      await db.transaction(async (tx) => {
        const litPk = await tx.query(
          "SELECT id FROM prod_big WHERE id = ANY('{1,2,3,4,5,6,7,8,9}')",
        );
        expect(litPk.rows()).toHaveLength(9);

        const litK = await tx.query("SELECT id FROM prod_big WHERE k = ANY('{k5,k77}')");
        expect(
          litK
            .rows()
            .map((r) => r.id)
            .sort((a, b) => Number(a) - Number(b)),
        ).toEqual([5, 77]);

        const bigPk = await tx.query("SELECT id FROM prod_big WHERE id = ANY($1)", [pk2001]);
        expect(bigPk.rows()).toHaveLength(2001);

        const bigG = await tx.query("SELECT id FROM prod_big WHERE g = ANY($1)", [g601]);
        expect(bigG.rows()).toHaveLength(60_100);
      });

      await db.close();

      // Deterministic work-count check over the same stored 100k-row backend: non-unique
      // low-cardinality literal and parameter `g = ANY(...)` and threshold-crossing batches
      // stay at scan-bounded work (never paying scattered-fetch overhead), while selective
      // `k = ANY('{k5,k77}')` reads far fewer rows and pages than a full scan.
      const prodCore = new StorageCore();
      Object.assign(prodCore.harness, { backend });
      await prodCore.open();
      try {
        type QuerySpec = readonly [string] | readonly [string, readonly unknown[]];
        const measureWorkAgainstScan = async (candidate: QuerySpec, baseline: QuerySpec) => {
          const cand = await runPreparedWork(
            prodCore,
            prodCore.prepare(candidate[0]),
            candidate[1] ?? [],
          );
          const scan = await runPreparedWork(
            prodCore,
            prodCore.prepare(baseline[0]),
            baseline[1] ?? [],
          );
          return { cand, scan };
        };
        const scanG4Spec: QuerySpec = [
          "SELECT id, pad FROM prod_big WHERE g + 0 = ANY('{3,4,5,6}')",
        ];
        const litG1 = await measureWorkAgainstScan(
          ["SELECT id, pad FROM prod_big WHERE g = ANY('{3}')"],
          scanG4Spec,
        );
        const litG2 = await measureWorkAgainstScan(
          ["SELECT id, pad FROM prod_big WHERE g = ANY('{3,4}')"],
          scanG4Spec,
        );
        const litG4 = await measureWorkAgainstScan(
          ["SELECT id, pad FROM prod_big WHERE g = ANY('{3,4,5,6}')"],
          scanG4Spec,
        );
        const paramG4 = await measureWorkAgainstScan(
          ["SELECT id, pad FROM prod_big WHERE g = ANY($1)", [[3, 4, 5, 6]]],
          scanG4Spec,
        );
        const ids66 = Array.from({ length: 66 }, (_, i) => 1 + i * 37);
        const ids67 = Array.from({ length: 67 }, (_, i) => 1 + i * 37);
        const ids200 = Array.from({ length: 200 }, (_, i) => 1 + i * 37);
        const scanPk200Spec: QuerySpec = [
          "SELECT id, pad FROM prod_big WHERE id + 0 = ANY($1)",
          [ids200],
        ];
        const pk66 = await measureWorkAgainstScan(
          ["SELECT id, pad FROM prod_big WHERE id = ANY($1)", [ids66]],
          scanPk200Spec,
        );
        const pk67 = await measureWorkAgainstScan(
          ["SELECT id, pad FROM prod_big WHERE id = ANY($1)", [ids67]],
          scanPk200Spec,
        );
        const pk200 = await measureWorkAgainstScan(
          ["SELECT id, pad FROM prod_big WHERE id = ANY($1)", [ids200]],
          scanPk200Spec,
        );
        const hs8 = Array.from({ length: 8 }, (_, i) => 3 + i * 7);
        const hs14 = Array.from({ length: 14 }, (_, i) => 3 + i * 7);
        const hs40 = Array.from({ length: 40 }, (_, i) => 3 + i * 7);
        const scanH40Spec: QuerySpec = [
          "SELECT id, pad FROM prod_big WHERE h + 0 = ANY($1)",
          [hs40],
        ];
        const h8 = await measureWorkAgainstScan(
          ["SELECT id, pad FROM prod_big WHERE h = ANY($1)", [hs8]],
          scanH40Spec,
        );
        const h14 = await measureWorkAgainstScan(
          ["SELECT id, pad FROM prod_big WHERE h = ANY($1)", [hs14]],
          scanH40Spec,
        );
        const h40 = await measureWorkAgainstScan(
          ["SELECT id, pad FROM prod_big WHERE h = ANY($1)", [hs40]],
          scanH40Spec,
        );
        const litK2 = await measureWorkAgainstScan(
          ["SELECT id, pad FROM prod_big WHERE k = ANY('{k5,k77}')"],
          ["SELECT id, pad FROM prod_big WHERE k = ANY('{k5,k77}') OR false"],
        );
        expect(litG1.cand.rows).toBe(100);
        expect(litG2.cand.rows).toBe(200);
        expect(litG4.cand.rows).toBe(400);
        expect(paramG4.cand.rows).toBe(400);
        expect(litG4.scan.rows).toBe(400);
        expect(pk66.cand.rows).toBe(66);
        expect(pk67.cand.rows).toBe(67);
        expect(pk200.cand.rows).toBe(200);
        expect(pk200.scan.rows).toBe(200);
        expect(h8.cand.rows).toBe(40);
        expect(h14.cand.rows).toBe(70);
        expect(h40.cand.rows).toBe(200);
        expect(h40.scan.rows).toBe(200);
        expect(litK2.cand.rows).toBe(2);
        expect(litK2.scan.rows).toBe(2);
        const fmt = (
          label: string,
          r: {
            readonly cand: { readonly pagesLoaded: number; readonly rowsRead: number };
            readonly scan: { readonly pagesLoaded: number; readonly rowsRead: number };
          },
        ) =>
          `  ${label.padEnd(20)} any=(pages=${String(r.cand.pagesLoaded)}, rows=${String(r.cand.rowsRead)}) | scan=(pages=${String(r.scan.pagesLoaded)}, rows=${String(r.scan.rowsRead)})`;
        console.log(
          [
            "[work 100k prod_big, non-unique literal, boundary & param]",
            fmt("g = ANY('{3}')", litG1),
            fmt("g = ANY('{3,4}')", litG2),
            fmt("g = ANY('{3,4,5,6}')", litG4),
            fmt("g = ANY($1 [4 keys])", paramG4),
            fmt("id = ANY($1 [66])", pk66),
            fmt("id = ANY($1 [67])", pk67),
            fmt("id = ANY($1 [200])", pk200),
            fmt("h = ANY($1 [8k])", h8),
            fmt("h = ANY($1 [14k])", h14),
            fmt("h = ANY($1 [40k])", h40),
            fmt("k = ANY('{k5,k77}')", litK2),
          ].join("\n"),
        );
        for (const [label, pair] of [
          ["litG1", litG1],
          ["litG4", litG4],
          ["paramG4", paramG4],
          ["pk67", pk67],
          ["pk200", pk200],
          ["h8", h8],
          ["h14", h14],
          ["h40", h40],
        ] as const) {
          expect(pair.cand.pagesLoaded, `${label} pagesLoaded`).toBeLessThanOrEqual(
            pair.scan.pagesLoaded,
          );
          expect(pair.cand.rowsRead, `${label} rowsRead`).toBeLessThanOrEqual(pair.scan.rowsRead);
        }
        expect(litK2.cand.rowsRead, "litK2 rowsRead").toBeLessThan(litK2.scan.rowsRead / 100);
        expect(litK2.cand.pagesLoaded, "litK2 pagesLoaded").toBeLessThan(litK2.scan.pagesLoaded);
      } finally {
        await prodCore.close();
      }
    } finally {
      await db.close();
    }
  }, 90_000);

  it("preserves exact semantics across scalar types, NULLs, float NaN/-0, DML, and abort on pre-probed fallback", async () => {
    const db = await openMinnow();
    try {
      await db.execute(
        "CREATE TABLE fallback_types (" +
          "id INT PRIMARY KEY, " +
          "b BIGINT, " +
          "f DOUBLE PRECISION, " +
          "flag BOOLEAN, " +
          "t TEXT, " +
          "dt DATE, " +
          "ts TIMESTAMP, " +
          "u UUID, " +
          "d NUMERIC(12, 2))",
      );
      await db.execute("CREATE INDEX idx_ft_b ON fallback_types(b)");
      await db.execute("CREATE INDEX idx_ft_f ON fallback_types(f)");
      await db.execute("CREATE INDEX idx_ft_flag ON fallback_types(flag)");
      await db.execute("CREATE INDEX idx_ft_t ON fallback_types(t)");
      await db.execute("CREATE INDEX idx_ft_dt ON fallback_types(dt)");
      await db.execute("CREATE INDEX idx_ft_ts ON fallback_types(ts)");
      await db.execute("CREATE INDEX idx_ft_u ON fallback_types(u)");
      await db.execute("CREATE INDEX idx_ft_d ON fallback_types(d)");

      const uuidA = "11111111-2222-4333-8444-555555555555";
      const uuidB = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
      const bigA = 9_007_199_254_740_995n;
      const bigB = -9_007_199_254_740_997n;
      const dateA = "2026-01-15";
      const dateB = "2026-06-30";
      const tsA = "2026-01-15T12:34:56.000Z";
      const tsB = "2026-06-30T23:59:59.000Z";
      const total = 200;
      const ids: number[] = [];
      const bs: Array<bigint | null> = [];
      const fs: Array<number | null> = [];
      const flags: Array<boolean | null> = [];
      const texts: Array<string | null> = [];
      const dts: Array<string | null> = [];
      const tss: Array<string | null> = [];
      const us: Array<string | null> = [];
      const ds: Array<string | null> = [];
      for (let i = 1; i <= total; i++) {
        ids.push(i);
        bs.push(i % 4 === 0 ? null : i % 2 === 0 ? bigA : bigB);
        fs.push(i % 5 === 0 ? null : i % 3 === 0 ? Number.NaN : i % 2 === 0 ? -0 : 1.5);
        flags.push(i % 5 === 0 ? null : i % 2 === 0);
        texts.push(i % 5 === 0 ? null : i % 3 === 0 ? "" : i % 2 === 0 ? "café" : "beta");
        dts.push(i % 5 === 0 ? null : i % 2 === 0 ? dateA : dateB);
        tss.push(i % 5 === 0 ? null : i % 2 === 0 ? tsA : tsB);
        us.push(i % 5 === 0 ? null : i % 2 === 0 ? uuidA : uuidB);
        ds.push(i % 5 === 0 ? null : i % 2 === 0 ? "12.50" : "99.00");
      }
      await db.insert("fallback_types", {
        columns: { id: ids, b: bs, f: fs, flag: flags, t: texts, dt: dts, ts: tss, u: us, d: ds },
      });

      // Every query below overflows `maxFetchRows = 32` on a 200-row table and enters the
      // pre-probed fallback scan (`inList` pushdown for <=8 scalar elements, `array_any` for
      // NUMERIC and >8 elements). Compare every result against a forced full scan.
      const checkPair = async (sql: string, scanSql: string, params: unknown[] = []) => {
        expect((await db.explain(sql)).text).toContain("keyLookup");
        const got = (await db.query(sql, params as never)).rows().map((r) => r.id);
        const want = (await db.query(scanSql, params as never)).rows().map((r) => r.id);
        expect(got).toEqual(want);
        expect(got.length).toBeGreaterThan(32);
      };

      await checkPair(
        "SELECT id FROM fallback_types WHERE b = ANY($1) ORDER BY id",
        "SELECT id FROM fallback_types WHERE b + 0 = ANY($1) ORDER BY id",
        [[bigA, null]],
      );
      await checkPair(
        "SELECT id FROM fallback_types WHERE f = ANY($1) ORDER BY id",
        "SELECT id FROM fallback_types WHERE (f = ANY($1)) OR false ORDER BY id",
        [[Number.NaN, 0, null]],
      );
      await checkPair(
        "SELECT id FROM fallback_types WHERE flag = ANY($1) ORDER BY id",
        "SELECT id FROM fallback_types WHERE (flag = ANY($1)) OR false ORDER BY id",
        [[true, null]],
      );
      await checkPair(
        "SELECT id FROM fallback_types WHERE t = ANY($1) ORDER BY id",
        "SELECT id FROM fallback_types WHERE t || '' = ANY($1) ORDER BY id",
        [["", "café", null]],
      );
      await checkPair(
        "SELECT id FROM fallback_types WHERE dt = ANY($1) ORDER BY id",
        "SELECT id FROM fallback_types WHERE (dt = ANY($1)) OR false ORDER BY id",
        [[dateA, null]],
      );
      await checkPair(
        "SELECT id FROM fallback_types WHERE ts = ANY($1) ORDER BY id",
        "SELECT id FROM fallback_types WHERE (ts = ANY($1)) OR false ORDER BY id",
        [[tsA, null]],
      );
      await checkPair(
        "SELECT id FROM fallback_types WHERE u = ANY($1) ORDER BY id",
        "SELECT id FROM fallback_types WHERE (u = ANY($1)) OR false ORDER BY id",
        [[uuidA, null]],
      );
      await checkPair(
        "SELECT id FROM fallback_types WHERE d = ANY($1) ORDER BY id",
        "SELECT id FROM fallback_types WHERE d + 0 = ANY($1) ORDER BY id",
        [["12.5", null]],
      );
      // >8 elements crosses MAX_FALLBACK_IN_LIST_ELEMENTS onto the O(1) array_any fallback path.
      const manyIds = Array.from({ length: 50 }, (_, i) => i + 1);
      await checkPair(
        "SELECT id FROM fallback_types WHERE id = ANY($1) ORDER BY id",
        "SELECT id FROM fallback_types WHERE id + 0 = ANY($1) ORDER BY id",
        [manyIds],
      );

      // UPDATE & DELETE on the pre-probed overflow fast path (emitLocator: true).
      const upd = await db.execute(
        "UPDATE fallback_types SET t = 'updated' WHERE t = ANY($1) RETURNING id",
        [["café"]],
      );
      expect(upd.rows().length).toBeGreaterThan(32);
      const del = await db.execute("DELETE FROM fallback_types WHERE t = ANY($1) RETURNING id", [
        ["updated"],
      ]);
      expect(del.rows().length).toBe(upd.rows().length);
      expect(
        (await db.query("SELECT id FROM fallback_types WHERE t = 'updated'")).rows(),
      ).toHaveLength(0);

      // Pre-aborted signal on pre-probed overflow fast path cancels cleanly.
      const aborted = new AbortController();
      aborted.abort(new Error("cancelled fallback"));
      await expect(
        db.query("SELECT id FROM fallback_types WHERE flag = ANY($1)", [[false]], {
          signal: aborted.signal,
        }),
      ).rejects.toThrow();
    } finally {
      await db.close();
    }
  }, 30_000);

  it("keeps DML admissible at 24 MiB cap on 60k-row 2048-row-group tables (opportunistic batch growth never inflates fixed minimum)", async () => {
    const core = new StorageCore(2048);
    const governor = new Governor(24 << 20);
    Object.assign(core.harness, { governor });
    await core.open();
    try {
      await core.execute(
        "CREATE TABLE dml60k (id INT PRIMARY KEY, g INT NOT NULL, h INT NOT NULL, k TEXT NOT NULL, v TEXT NOT NULL)",
      );
      await core.execute("CREATE INDEX idx_dml60k_g ON dml60k(g)");
      await core.execute("CREATE INDEX idx_dml60k_h ON dml60k(h)");
      await core.execute("CREATE INDEX idx_dml60k_k ON dml60k(k)");

      const total = 60_000;
      const batch = 10_000;
      for (let start = 1; start <= total; start += batch) {
        await core.execute(
          `INSERT INTO dml60k SELECT i, i % 10, i % 100, 'k' || CAST(i % 100 AS TEXT), 'val-' || CAST(i AS TEXT) FROM generate_series(${String(start)}, ${String(start + batch - 1)}) AS s(i)`,
        );
      }
      await core.harness.path.quiesce();
      await core.harness.path.recycleLog();

      const updParam = await core.execute(
        "UPDATE dml60k SET v = v || '!' WHERE g = ANY($1) RETURNING id",
        [[1, 2]],
      );
      if (!("returning" in updParam)) throw new Error("returning expected");
      expect(oracleRows(updParam.returning)).toHaveLength(12_000);
      await core.harness.path.quiesce();
      await core.harness.path.recycleLog();

      const updLit = await core.execute(
        "UPDATE dml60k SET g = g + 100 WHERE g = ANY('{7}') RETURNING id",
      );
      if (!("returning" in updLit)) throw new Error("returning expected");
      expect(oracleRows(updLit.returning)).toHaveLength(6_000);
      await core.harness.path.quiesce();
      await core.harness.path.recycleLog();

      const delText = await core.execute(
        "DELETE FROM dml60k WHERE k = ANY('{k9,k19}') RETURNING id",
      );
      if (!("returning" in delText)) throw new Error("returning expected");
      expect(oracleRows(delText.returning)).toHaveLength(1_200);

      expect(governor.loanedBytes).toBe(0);
      expect(core.spill.bytesInUse).toBe(0);
    } finally {
      await core.close();
      expect(governor.usedBytes).toBe(0);
    }
  }, 90_000);
});
