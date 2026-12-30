/**
 * PGlite 18.3 differential tests for arrays and quantified comparisons:
 * - ARRAY[...] constructors (1D, multi-dimensional, mixed-type nested, NULL sub-arrays, ragged 2202E)
 * - 1-based array subscripting (arr[i], assignment-casted indices, out-of-bounds/0/negative -> NULL, chained arr[i][j] -> 0A000)
 * - Quantified array comparisons (= ANY, <> ANY, < ANY, <= ANY, > ANY, >= ANY, ALL, timestamp vs date[], 2D ANY, array literals)
 * - JS array parameters ($1) in SELECT / UPDATE / DELETE, realistic sizing under tight caps, and O(1) constant-array lookup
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

async function pgCells(sql: string, params: unknown[] = []): Promise<unknown[][]> {
  const res = await pg.query(sql, params, { rowMode: "array" });
  return res.rows as unknown[][];
}

async function minnowSqlState(
  db: MinnowDatabase,
  sql: string,
  params: readonly unknown[] = [],
): Promise<string> {
  try {
    await db.execute(sql, params as never);
    throw new Error(`Expected Minnow to fail on: ${sql}`);
  } catch (err) {
    const state = (err as { sqlState?: string }).sqlState;
    if (typeof state !== "string") throw err;
    return state;
  }
}

async function pgSqlState(sql: string, params: unknown[] = []): Promise<string> {
  try {
    await pg.query(sql, params);
    throw new Error(`Expected PGlite to fail on: ${sql}`);
  } catch (err) {
    const code = (err as { code?: string }).code;
    if (typeof code !== "string") throw err;
    return code;
  }
}

describe("1.0 ARRAY constructors and subscripting", () => {
  it("matches PGlite on ARRAY[...], multi-dimensional, NULL sub-arrays, mixed nested, and subscripts", async () => {
    const db = await openMinnow();
    try {
      const queries = [
        `SELECT ARRAY[1, 2, 3], ARRAY['a', NULL, 'c'], ARRAY[true, false, NULL], ARRAY[1.5, 2.5]`,
        `SELECT ARRAY[ARRAY[1, 2], ARRAY[3, 4]]`,
        `SELECT ARRAY[CASE WHEN false THEN ARRAY[1] END]`,
        `SELECT ARRAY[ARRAY[1, 2], ARRAY[1.5, 2]]`,
        `SELECT (ARRAY[10, 20, 30])[1], (ARRAY[10, 20, 30])[3], (ARRAY[10, 20, 30])[0], (ARRAY[10, 20, 30])[4], (ARRAY[10, NULL, 30])[2], (ARRAY['x', 'y'])[2], (ARRAY[1.25, 2.50])[2]`,
        `SELECT (ARRAY[10, 20])[1::bigint], (ARRAY[10, 20])[1.5], (ARRAY[10, 20])[1::numeric]`,
        `SELECT (ARRAY[ARRAY[1, 2], ARRAY[3, 4]])[1], (CASE WHEN false THEN ARRAY[1] END)[1], (ARRAY[1, 2])[NULL::int]`,
      ];
      for (const sql of queries) {
        expect(await queryCells(db, sql), sql).toEqual(await pgCells(sql));
      }

      // Error SQLSTATEs matching PG 18.3 (and honest 0A000 for an unsupported multidimensional subscript).
      expect(await minnowSqlState(db, "SELECT ARRAY[ARRAY[1, 2], ARRAY[3]]")).toBe("2202E");
      expect(
        await minnowSqlState(db, "SELECT ARRAY[CASE WHEN false THEN ARRAY[1] END, ARRAY[2]]"),
      ).toBe("2202E");
      expect(await minnowSqlState(db, "SELECT (1)[1]")).toBe("42804");
      expect(await minnowSqlState(db, "SELECT (ARRAY[ARRAY[1, 2], ARRAY[3, 4]])[2][1]")).toBe(
        "0A000",
      );
      for (const sql of [
        "SELECT DISTINCT ARRAY[1, 2]",
        "SELECT COUNT(DISTINCT ARRAY[1, 2])",
        "SELECT a, COUNT(*) FROM (VALUES (ARRAY[1, 2]), (ARRAY[2, 1]), (ARRAY[1, 2])) t(a) GROUP BY a ORDER BY a",
      ])
        expect(await queryCells(db, sql), sql).toEqual(await pgCells(sql));
    } finally {
      await db.close();
    }
  });
});

describe("1.0 quantified array comparisons (= ANY, > ALL, <> ALL) and array parameters", () => {
  it("matches PGlite on 3-valued logic, date/timestamp, 2D ANY, array literals, and error SQLSTATEs", async () => {
    const db = await openMinnow();
    try {
      const queries = [
        `SELECT 2 = ANY(ARRAY[1, 2, 3]), 5 > ALL(ARRAY[1, 2, 3]), 'west' <> ALL(ARRAY['east', NULL])`,
        `SELECT 1 = ANY(CASE WHEN false THEN ARRAY[1] END), 1 = ALL(CASE WHEN false THEN ARRAY[1] END)`,
        `SELECT 2 = ANY(ARRAY[1, NULL, 2]), 4 = ANY(ARRAY[1, NULL, 2]), 2 > ALL(ARRAY[1, NULL, 3]), 5 > ALL(ARRAY[1, NULL, 3]), 1 <= ALL(ARRAY[1, 2, 3]), 3 >= ANY(ARRAY[4, 3, 5])`,
        `SELECT 1.5 = ANY(ARRAY[1, 2]), 2.0 = ANY(ARRAY[1, 2]), 2 = ANY(ARRAY[1.5, 2.0])`,
        // Date ↔ timestamp[tz] quantified comparisons.
        `SELECT '2024-01-01 00:00'::timestamp > ANY(ARRAY['2023-01-01'::date]), '2024-01-01 00:00'::timestamp = ALL(ARRAY['2024-01-01'::date]), '2024-01-01 00:00+00'::timestamptz > ANY(ARRAY['2023-01-01'::date])`,
        `SELECT '2024-01-01 00:00'::timestamp = ANY(ds) FROM (SELECT ARRAY['2024-01-01'::date] AS ds) s`,
        // 2-D array inside ANY(ARRAY[...]) and PostgreSQL array text literals.
        `SELECT 3 = ANY(ARRAY[ARRAY[1, 2], ARRAY[3, 4]]), 5 = ANY(ARRAY[ARRAY[1, 2], ARRAY[3, 4]]), 5 <> ALL(ARRAY[ARRAY[1, 2], ARRAY[3, 4]])`,
        `SELECT 1 = ANY('{1,3}'), 2 = ANY('{1,3}'), 1 = ANY('{2,NULL}'), 'a' = ANY('{"a","b,c"}'), 1 = ANY('{}'), 1 = ANY('{{}}'), 1 = ANY('{{},{}}'), 1 = ANY('{{1,2},{3,4}}'), 5 = ANY('{{1,2},{3,4}}'), 1.00::numeric = ANY('{1.0,2.5}'), 1.50::numeric = ANY(ARRAY[1.5, 2.0]), 'NaN'::numeric = ANY(ARRAY['NaN'::numeric, 1.0]), '-0.0'::numeric = ANY(ARRAY[0::numeric])`,
        `SELECT '1 day'::interval = ANY(ivs), '3 days'::interval <> ALL(ivs) FROM (SELECT ARRAY['24 hours'::interval, '2 days'::interval] AS ivs) s`,
      ];
      for (const sql of queries) {
        expect(await queryCells(db, sql), sql).toEqual(await pgCells(sql));
      }
      // Empty array parameter with NULL left operand: ANY -> false, ALL -> true.
      expect(await queryCells(db, "SELECT NULL::int = ANY($1), NULL::int = ALL($1)", [[]])).toEqual(
        await pgCells("SELECT NULL::int = ANY($1::int[]), NULL::int = ALL($1::int[])", [[]]),
      );

      // Non-array RHS -> 42809; 3 IN (ARRAY[1,2]) -> 42883; malformed/ragged/mixed-depth text literals -> 22P02 (matching PG); >6-dim param -> 54000.
      expect(await minnowSqlState(db, "SELECT 1 = ANY(1)")).toBe(
        await pgSqlState("SELECT 1 = ANY(1)"),
      );
      expect(await minnowSqlState(db, "SELECT 3 IN (ARRAY[1, 2])")).toBe(
        await pgSqlState("SELECT 3 IN (ARRAY[1, 2])"),
      );
      for (const badLit of [
        "{{1,2},{3}}",
        "{{1,2},3}",
        "{1,{2}}",
        "{{{1}},{2}}",
        "{{1},{{2}}}",
        "{{{1,2}},{{3}}}",
        "{{1},2}",
        "{{},{1}}",
        "{{1},{}}",
      ]) {
        const sql = `SELECT 1 = ANY('${badLit}')`;
        expect(await minnowSqlState(db, sql), sql).toBe(await pgSqlState(sql));
        expect(await minnowSqlState(db, sql), sql).toBe("22P02");
      }
      expect(await minnowSqlState(db, "SELECT 1 = ANY($1)", [[[[[[[[1]]]]]]]])).toBe("54000");
    } finally {
      await db.close();
    }
  });

  it("matches PGlite on JS array parameters in SELECT, UPDATE, DELETE and handles large arrays under 24 MiB cap", async () => {
    const db = await openMinnow(24 * 1024 * 1024);
    try {
      await db.execute("CREATE TABLE items (name TEXT PRIMARY KEY, amount DOUBLE PRECISION)");
      await pg.exec("CREATE TEMP TABLE items (name TEXT PRIMARY KEY, amount DOUBLE PRECISION)");
      await db.execute("INSERT INTO items VALUES ('west', 10), ('east', 3), ('north', 7)");
      await pg.exec("INSERT INTO items VALUES ('west', 10), ('east', 3), ('north', 7)");

      expect(
        await queryCells(
          db,
          "SELECT name, amount FROM items WHERE amount = ANY($1) ORDER BY amount",
          [[10, 3]],
        ),
      ).toEqual(
        await pgCells("SELECT name, amount FROM items WHERE amount = ANY($1) ORDER BY amount", [
          [10, 3],
        ]),
      );

      // 30k-int array parameter fits cleanly under a 24 MiB memory cap and executes via O(1) cached Set.
      const bigList = Array.from({ length: 30_000 }, (_, i) => i + 100);
      bigList[15_000] = 7;
      expect(
        await queryCells(db, "SELECT name FROM items WHERE amount = ANY($1)", [bigList]),
      ).toEqual([["north"]]);
      expect(
        await queryCells(db, "SELECT name FROM items WHERE amount <> ALL($1) ORDER BY name", [
          bigList,
        ]),
      ).toEqual([["east"], ["west"]]);

      // 30k-numeric JS-number array parameter fits under a 24 MiB cap and uses the O(1) decimal Set.
      await db.execute("CREATE TABLE prices (id INT PRIMARY KEY, price NUMERIC(10, 2))");
      await db.execute("INSERT INTO prices VALUES (1, 7.00), (2, 12.50), (3, 99.99)");
      expect(
        await queryCells(db, "SELECT id FROM prices WHERE price = ANY($1) ORDER BY id", [bigList]),
      ).toEqual([[1]]);
      expect(
        await queryCells(db, "SELECT id FROM prices WHERE price <> ALL($1) ORDER BY id", [bigList]),
      ).toEqual([[2], [3]]);

      // Empty array parameter selects zero rows for = ANY($1) and all rows for > ALL($1).
      expect(
        await queryCells(db, "SELECT name FROM items WHERE name = ANY($1) ORDER BY name", [[]]),
      ).toEqual(await pgCells("SELECT name FROM items WHERE name = ANY($1) ORDER BY name", [[]]));
      expect(
        await queryCells(db, "SELECT name FROM items WHERE amount > ALL($1) ORDER BY name", [[]]),
      ).toEqual(await pgCells("SELECT name FROM items WHERE amount > ALL($1) ORDER BY name", [[]]));

      // Array parameter in DELETE ... WHERE name = ANY($1) RETURNING name.
      const delMinnow = await db.execute("DELETE FROM items WHERE name = ANY($1) RETURNING name", [
        ["east", "north"],
      ]);
      const delPg = await pg.query("DELETE FROM items WHERE name = ANY($1) RETURNING name", [
        ["east", "north"],
      ]);
      const deletedNames: unknown[] = [];
      for (let r = 0; r < delMinnow.rowCount; r++) deletedNames.push(resultCell(delMinnow, r, 0));
      expect(deletedNames.sort()).toEqual(
        (delPg.rows as Array<{ name: string }>).map((r) => r.name).sort(),
      );
      expect(await queryCells(db, "SELECT name FROM items ORDER BY name")).toEqual(
        await pgCells("SELECT name FROM items ORDER BY name"),
      );
    } finally {
      await db.close();
    }
  });

  it("enforces governor admission on large constant array caches (53200)", async () => {
    const db = await openMinnow(24 * 1024 * 1024);
    try {
      await db.execute("CREATE TABLE tiny (id INT PRIMARY KEY, v INT)");
      await db.execute("INSERT INTO tiny VALUES (1, 1), (2, 2), (3, 3)");
      // 700k ints: parameter is ~2.8 MiB (fits), while the 2x scan lookup cache (~22.4 MiB) exceeds the 24 MiB cap
      // on an unindexed scan predicate; the indexed primary-key lookup streams in O(1) key scratch and succeeds.
      const huge = Array.from({ length: 700_000 }, (_, i) => i + 10);
      expect(await minnowSqlState(db, "SELECT id FROM tiny WHERE v = ANY($1)", [huge])).toBe(
        "53200",
      );
      expect(await queryCells(db, "SELECT id FROM tiny WHERE id = ANY($1)", [huge])).toEqual([]);
    } finally {
      await db.close();
    }
  });
});
