/**
 * PostgreSQL differential tests for:
 * 1. Multi-word array types in SQL DDL (`DOUBLE PRECISION[]`, `CHARACTER VARYING[]`,
 *    `TIMESTAMP WITH TIME ZONE[]`, `TIMESTAMP WITHOUT TIME ZONE[]`, `NUMERIC[]`, `DECIMAL[]`, etc.)
 *    and explicit refusal of unenforced parameterized / fixed-length / json array column types.
 * 2. Non-recursive `WITH` CTEs shadowing base table names, nested `WITH` shadowing outer CTEs,
 *    unused CTE validation in SELECT/INSERT/UPDATE/DELETE, and quoted `"lateral"` table names.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { resultCell } from "../owner/result.js";

let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
});

async function queryObjects(
  db: MinnowDatabase,
  sql: string,
): Promise<Array<Record<string, unknown>>> {
  const res = await db.query(sql);
  const rows: Array<Record<string, unknown>> = [];
  for (let r = 0; r < res.rowCount; r++) {
    const obj: Record<string, unknown> = {};
    for (let c = 0; c < res.columns.length; c++) {
      const col = res.columns[c];
      if (col !== undefined) obj[col.name] = resultCell(res, r, c);
    }
    rows.push(obj);
  }
  return rows;
}

describe("multi-word and parameterized array DDL types", () => {
  it("parses, stores, queries, and reports metadata for multi-word array columns", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      const ddl = `
        CREATE TABLE typed_arrays (
          id INTEGER PRIMARY KEY,
          dbls DOUBLE PRECISION[],
          vchars CHARACTER VARYING[],
          ts_tz TIMESTAMP WITH TIME ZONE[],
          ts_notz TIMESTAMP WITHOUT TIME ZONE[],
          ts6_tz TIMESTAMP(6) WITH TIME ZONE[],
          ts6_notz TIMESTAMP(6) WITHOUT TIME ZONE[],
          nums NUMERIC[],
          decs DECIMAL[],
          dates DATE[],
          times TIME WITHOUT TIME ZONE[],
          uuids UUID[]
        )
      `;
      await db.execute(ddl);
      await pg.exec(ddl);

      const insertSql = `
        INSERT INTO typed_arrays VALUES (
          1,
          ARRAY[1.5, 2.25],
          ARRAY['alpha', 'beta'],
          ARRAY['2025-01-02T03:04:05Z'::timestamptz],
          ARRAY['2025-01-02 03:04:05'::timestamp],
          ARRAY['2025-06-07T08:09:10Z'::timestamptz],
          ARRAY['2025-06-07 08:09:10'::timestamp],
          ARRAY[12.34, 56.78],
          ARRAY[0.50, 99.95],
          ARRAY[DATE '2025-01-15', DATE '2025-12-31'],
          ARRAY[TIME '08:30:00', TIME '17:45:00'],
          ARRAY['550e8400-e29b-41d4-a716-446655440000'::uuid]
        )
      `;
      await db.execute(insertSql);
      await pg.exec(insertSql);

      const res = await db.query(
        "SELECT id, dbls, vchars, ts_tz, ts_notz, ts6_tz, ts6_notz, nums, decs, dates, times, uuids FROM typed_arrays ORDER BY id",
      );
      expect(res.rowCount).toBe(1);
      expect(res.columns.map((c) => [c.name, c.type])).toEqual([
        ["id", { kind: "int32", bits: 32 }],
        ["dbls", { kind: "array", element: { kind: "float64" } }],
        ["vchars", { kind: "array", element: { kind: "text" } }],
        ["ts_tz", { kind: "array", element: { kind: "timestamp", zoned: true } }],
        ["ts_notz", { kind: "array", element: { kind: "timestamp", zoned: false } }],
        ["ts6_tz", { kind: "array", element: { kind: "timestamp", zoned: true } }],
        ["ts6_notz", { kind: "array", element: { kind: "timestamp", zoned: false } }],
        ["nums", { kind: "array", element: { kind: "decimal", precision: null, scale: null } }],
        ["decs", { kind: "array", element: { kind: "decimal", precision: null, scale: null } }],
        ["dates", { kind: "array", element: { kind: "date" } }],
        ["times", { kind: "array", element: { kind: "time" } }],
        ["uuids", { kind: "array", element: { kind: "uuid" } }],
      ]);

      expect(resultCell(res, 0, 1)).toEqual([1.5, 2.25]);
      expect(resultCell(res, 0, 2)).toEqual(["alpha", "beta"]);
      expect(resultCell(res, 0, 7)).toEqual(["12.34", "56.78"]);
      expect(resultCell(res, 0, 8)).toEqual(["0.50", "99.95"]);
      expect(resultCell(res, 0, 11)).toEqual(["550e8400-e29b-41d4-a716-446655440000"]);

      // Also verify ALTER TABLE ADD COLUMN with unparameterized multi-word array types.
      await db.execute("ALTER TABLE typed_arrays ADD COLUMN extra_dbl DOUBLE PRECISION[]");
      await db.execute("ALTER TABLE typed_arrays ADD COLUMN extra_num NUMERIC[]");
      await db.execute("ALTER TABLE typed_arrays ADD COLUMN extra_vc CHARACTER VARYING[]");
      const afterAlter = await db.query(
        "SELECT extra_dbl, extra_num, extra_vc FROM typed_arrays WHERE id = 1",
      );
      expect(afterAlter.columns.map((c) => [c.name, c.type])).toEqual([
        ["extra_dbl", { kind: "array", element: { kind: "float64" } }],
        [
          "extra_num",
          { kind: "array", element: { kind: "decimal", precision: null, scale: null } },
        ],
        ["extra_vc", { kind: "array", element: { kind: "text" } }],
      ]);
    } finally {
      await db.close();
    }
  });

  it("refuses parameterized, fixed-length char, and json/jsonb array element types cleanly instead of silently dropping constraints", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      // Invalid type modifiers keep PostgreSQL's 22023 SQLSTATE.
      await expect(
        db.execute("CREATE TABLE bad_num_arr (a NUMERIC(0, 2)[])"),
      ).rejects.toMatchObject({ sqlState: "22023" });
      await expect(
        db.execute("CREATE TABLE bad_vc_arr (a CHARACTER VARYING(0)[])"),
      ).rejects.toMatchObject({ sqlState: "22023" });
      await expect(db.execute("CREATE TABLE bad_vc2_arr (a VARCHAR(0)[])")).rejects.toMatchObject({
        sqlState: "22023",
      });

      // Unenforced element modifiers & unsupported array element types refuse with 0A000.
      for (const sql of [
        "CREATE TABLE p1 (a NUMERIC(10, 2)[])",
        "CREATE TABLE p2 (a NUMERIC(10)[])",
        "CREATE TABLE p3 (a DECIMAL(10, 2)[])",
        "CREATE TABLE p4 (a CHARACTER VARYING(50)[])",
        "CREATE TABLE p5 (a VARCHAR(10)[])",
        "CREATE TABLE p6 (a CHARACTER(5)[])",
        "CREATE TABLE p7 (a CHAR(5)[])",
        "CREATE TABLE p8 (a CHARACTER[])",
        "CREATE TABLE p9 (a CHAR[])",
        "CREATE TABLE p10 (a JSON[])",
        "CREATE TABLE p11 (a JSONB[])",
      ]) {
        await expect(db.execute(sql), sql).rejects.toMatchObject({ sqlState: "0A000" });
      }
    } finally {
      await db.close();
    }
  });
});

describe("non-recursive WITH CTE shadowing base tables (PGlite differential)", () => {
  it("allows a non-recursive CTE to shadow a base table and chain into later CTEs", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      const setup = [
        "CREATE TABLE emp (id INTEGER PRIMARY KEY, name TEXT NOT NULL, dept_id INTEGER, sal INTEGER)",
        "CREATE TABLE dept (id INTEGER PRIMARY KEY, title TEXT NOT NULL, active BOOLEAN NOT NULL)",
        "INSERT INTO emp VALUES (1, 'Ada', 10, 100), (2, 'Bo', 10, NULL), (3, 'Cy', 20, 50), (4, 'Di', 20, 200)",
        "INSERT INTO dept VALUES (10, 'Eng', true), (20, 'Ops', false)",
      ];
      for (const stmt of setup) {
        await db.execute(stmt);
        await pg.exec(stmt);
      }

      const queries = [
        // Direct shadow of base table `emp`
        "WITH emp AS (SELECT id, sal FROM emp WHERE sal IS NOT NULL) SELECT id, sal FROM emp ORDER BY id",
        // Chained CTEs: second CTE reads shadowed first CTE, not base table
        "WITH emp AS (SELECT id, sal FROM emp WHERE sal IS NOT NULL), high AS (SELECT id, sal * 2 AS doubled FROM emp WHERE sal >= 100) SELECT id, doubled FROM high ORDER BY id",
        // Two shadowed base tables joined together
        "WITH emp AS (SELECT id, dept_id, sal FROM emp WHERE sal IS NOT NULL), dept AS (SELECT id, title FROM dept WHERE active = true) SELECT e.id, e.sal, d.title FROM emp e JOIN dept d ON d.id = e.dept_id ORDER BY e.id",
        // Shadowed base table with explicit CTE column list
        "WITH emp(emp_id, pay) AS (SELECT id, sal FROM emp WHERE sal > 50) SELECT emp_id, pay FROM emp ORDER BY emp_id",
        // Earlier CTE `a` visible to later CTE `b` which shadows base table `dept`
        "WITH a AS (SELECT id, dept_id FROM emp WHERE sal >= 100), dept AS (SELECT d.id, d.title FROM dept d JOIN a ON a.dept_id = d.id) SELECT DISTINCT id, title FROM dept ORDER BY id",
        // Nested WITH shadowing an outer CTE of the same name (and reading outer CTE in its body)
        "WITH t AS (SELECT 1 AS id) SELECT * FROM (WITH t AS (SELECT * FROM t) SELECT * FROM t) s",
        "WITH t AS (SELECT 1 AS id) SELECT outer_t.id AS o, inner_s.id AS i FROM t outer_t, (WITH t AS (SELECT id + 10 AS id FROM t) SELECT id FROM t) inner_s",
      ];

      for (const sql of queries) {
        const minnowRows = await queryObjects(db, sql);
        const pgRows = (await pg.query(sql)).rows;
        expect(minnowRows, `mismatch for: ${sql}`).toEqual(pgRows);
      }
    } finally {
      await db.close();
    }
  });

  it("validates unused self-shadowing CTEs in SELECT, INSERT, UPDATE, and DELETE before execution", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
      await pg.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
      await db.execute("INSERT INTO t VALUES (1, 10)");
      await pg.exec("INSERT INTO t VALUES (1, 10)");

      // No base table `z`: unused CTE `z` referencing `z` must fail with 42P01 and NOT mutate `t`!
      for (const sql of [
        "WITH z AS (SELECT * FROM z) SELECT 1",
        "WITH z AS (SELECT * FROM z) DELETE FROM t RETURNING id",
        "WITH z AS (SELECT * FROM z) UPDATE t SET v = 99 RETURNING id",
        "WITH z AS (SELECT * FROM z) INSERT INTO t VALUES (2, 20) RETURNING id",
      ]) {
        await expect(pg.query(sql), `pg should reject: ${sql}`).rejects.toThrow(/z/i);
        await expect(db.execute(sql), `minnow should reject: ${sql}`).rejects.toMatchObject({
          sqlState: "42P01",
        });
      }
      expect(await queryObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([{ id: 1, v: 10 }]);

      // Once base table `z` exists, unused CTE shadowing `z` succeeds identically to PostgreSQL!
      await db.execute("CREATE TABLE z (id INTEGER PRIMARY KEY)");
      await pg.exec("CREATE TABLE z (id INTEGER PRIMARY KEY)");
      const delRes = await db.execute("WITH z AS (SELECT * FROM z) DELETE FROM t RETURNING id");
      const pgDel = await pg.query("WITH z AS (SELECT * FROM z) DELETE FROM t RETURNING id");
      expect(delRes.rowCount).toBe(pgDel.rows.length);
      expect(resultCell(delRes, 0, 0)).toBe(1);
    } finally {
      await db.close();
    }
  });

  it("still errors cleanly when a non-recursive CTE references itself with no matching base table", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      const sql = "WITH nonexistent AS (SELECT id FROM nonexistent) SELECT * FROM nonexistent";
      await expect(pg.query(sql)).rejects.toThrow(/relation "nonexistent" does not exist/i);
      await expect(db.query(sql)).rejects.toThrow(/nonexistent/i);

      await expect(
        db.query("WITH a AS (SELECT 1 AS x), a AS (SELECT 2 AS x) SELECT * FROM a"),
      ).rejects.toThrow(/Duplicate CTE name/i);
    } finally {
      await db.close();
    }
  });

  it('allows querying a quoted table named "lateral"', async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      for (const stmt of [
        'CREATE TABLE "lateral" (id INTEGER PRIMARY KEY, label TEXT)',
        "INSERT INTO \"lateral\" VALUES (1, 'ok')",
      ]) {
        await db.execute(stmt);
        await pg.exec(stmt);
      }
      const sql = 'SELECT id, label FROM "lateral" ORDER BY id';
      expect(await queryObjects(db, sql)).toEqual((await pg.query(sql)).rows);
    } finally {
      await db.close();
    }
  });
});
