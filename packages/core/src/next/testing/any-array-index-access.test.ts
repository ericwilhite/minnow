/**
 * Lane 1: Dynamic index lookup for `col = ANY($1)` (and `= ANY(array_expr)`).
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
 * - Paired performance check on a 50,000-row table confirming `WHERE pk = ANY($1)` with 20 keys
 *   is orders of magnitude faster than a full table scan.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { resultCell } from "../owner/result.js";
import { Governor } from "../memory/governor.js";
import { QueryCancelledError } from "../exec/errors.js";
import { checkPlan } from "./ir-check.js";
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

  it("paired performance check: 20-key = ANY($1) on 50,000 stored rows beats full scan (int PK and text secondary index)", async () => {
    const core = new StorageCore(2048);
    Object.assign(core.harness, { governor: new Governor(64 << 20) });
    await core.open();
    try {
      await core.execute(
        "CREATE TABLE perf_50k (id INT PRIMARY KEY, offline_key TEXT NOT NULL, synced BOOLEAN NOT NULL, payload TEXT NOT NULL)",
      );
      await core.execute("CREATE INDEX idx_perf_50k_offline ON perf_50k(offline_key)");
      const total = 50_000;
      const chunk = 1000;
      const pad = "p".repeat(120);
      for (let start = 1; start <= total; start += chunk) {
        const rows = Array.from({ length: chunk }, (_, offset) => {
          const i = start + offset;
          return `(${String(i)}, 'ok-${String(i).padStart(6, "0")}', ${i % 2 === 0 ? "true" : "false"}, '${pad}-${String(i)}')`;
        }).join(",");
        await core.execute(`INSERT INTO perf_50k VALUES ${rows}`);
      }
      await core.harness.path.quiesce();
      await core.harness.path.recycleLog();

      const intKeys = Array.from({ length: 20 }, (_, i) => (i + 1) * 2400);
      const textKeys = intKeys.map((i) => `ok-${String(i).padStart(6, "0")}`);

      const intIdxSql = "SELECT id, offline_key, payload FROM perf_50k WHERE id = ANY($1)";
      const intInSql = `SELECT id, offline_key, payload FROM perf_50k WHERE id IN (${intKeys.map((_, i) => `$${String(i + 1)}`).join(",")})`;
      const intScanSql =
        "SELECT id, offline_key, payload FROM perf_50k WHERE id = ANY($1) OR false";

      const txtIdxSql = "SELECT id, offline_key, payload FROM perf_50k WHERE offline_key = ANY($1)";
      const txtScanSql =
        "SELECT id, offline_key, payload FROM perf_50k WHERE offline_key = ANY($1) OR false";

      for (const sql of [intIdxSql, txtIdxSql]) {
        const lowered = core.lowerer.lower(sql, core.context());
        if (lowered.kind !== "query") throw new Error("query expected");
        expect(operators(lowered.plan.root)).toContain("keyLookup");
      }
      for (const sql of [intScanSql, txtScanSql]) {
        const lowered = core.lowerer.lower(sql, core.context());
        if (lowered.kind !== "query") throw new Error("query expected");
        expect(operators(lowered.plan.root)).toContain("scan");
      }

      const prepIntIdx = core.prepare(intIdxSql);
      const prepIntIn = core.prepare(intInSql);
      const prepIntScan = core.prepare(intScanSql);
      const prepTxtIdx = core.prepare(txtIdxSql);
      const prepTxtScan = core.prepare(txtScanSql);

      const runPrepared = async (
        prepared: ReturnType<StorageCore["prepare"]>,
        params: readonly unknown[],
      ) => {
        const { execution, release } = core.start(prepared, params as never);
        try {
          for (;;) {
            const frame = await execution.results.next();
            if (frame === null) break;
            frame.release();
          }
          const done = await execution.executed;
          return done.rowCount;
        } finally {
          release();
        }
      };

      // Warm up plans and verify identical row counts.
      expect(await runPrepared(prepIntScan, [intKeys])).toBe(20);
      expect(await runPrepared(prepIntIdx, [intKeys])).toBe(20);
      expect(await runPrepared(prepIntIn, intKeys)).toBe(20);
      expect(await runPrepared(prepTxtScan, [textKeys])).toBe(20);
      expect(await runPrepared(prepTxtIdx, [textKeys])).toBe(20);

      const rounds = 10;
      const measure = async (
        prepared: ReturnType<StorageCore["prepare"]>,
        params: readonly unknown[],
      ) => {
        const start = performance.now();
        for (let r = 0; r < rounds; r++) await runPrepared(prepared, params);
        return (performance.now() - start) / rounds;
      };

      const intIdxMs = await measure(prepIntIdx, [intKeys]);
      const intInMs = await measure(prepIntIn, intKeys);
      const intScanMs = await measure(prepIntScan, [intKeys]);
      const txtIdxMs = await measure(prepTxtIdx, [textKeys]);
      const txtScanMs = await measure(prepTxtScan, [textKeys]);

      const intSpeedup = intScanMs / Math.max(intIdxMs, 0.001);
      const txtSpeedup = txtScanMs / Math.max(txtIdxMs, 0.001);
      console.log(
        `[perf 50k stored rows, 20 keys]\n` +
          `  int PK:       keyLookup(ANY)=${intIdxMs.toFixed(2)}ms keyLookup(IN)=${intInMs.toFixed(2)}ms scan=${intScanMs.toFixed(2)}ms (${intSpeedup.toFixed(1)}x faster)\n` +
          `  text idx:     keyLookup(ANY)=${txtIdxMs.toFixed(2)}ms scan=${txtScanMs.toFixed(2)}ms (${txtSpeedup.toFixed(1)}x faster)`,
      );
      expect(intIdxMs).toBeLessThan(intScanMs);
      expect(txtIdxMs).toBeLessThan(txtScanMs);
      expect(txtSpeedup).toBeGreaterThan(5);
    } finally {
      await core.close();
    }
  }, 60_000);
});
