/**
 * PGlite 18.3 differential tests for Wave 10 Lane 1:
 * - Bounded text casts (VARCHAR(n) / CHAR(n): explicit truncation & assignment 22001)
 * - POSIX regular expressions (~, !~, ~*, !~*, SUBSTRING FROM, REGEXP_REPLACE, SIMILAR TO)
 * - SQL/JSON 2023 scalar functions (JSON_VALUE, JSON_QUERY, JSON_EXISTS, IS [NOT] JSON)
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

async function openMinnow(): Promise<MinnowDatabase> {
  return MinnowDatabase.open({ backend: new MemoryBackend() });
}

async function queryCells(db: MinnowDatabase, sql: string): Promise<unknown[][]> {
  const res = await db.query(sql);
  const rows: unknown[][] = [];
  for (let r = 0; r < res.rowCount; r++) {
    const row: unknown[] = [];
    for (let c = 0; c < res.columns.length; c++) row.push(resultCell(res, r, c));
    rows.push(row);
  }
  return rows;
}

async function pgCells(sql: string): Promise<unknown[][]> {
  const res = await pg.query(sql, [], { rowMode: "array" });
  return res.rows as unknown[][];
}

async function pgSqlState(sql: string): Promise<string> {
  try {
    await pg.query(sql);
    throw new Error(`Expected PGlite to fail on: ${sql}`);
  } catch (err) {
    const code = (err as { code?: string }).code;
    if (typeof code !== "string") throw err;
    return code;
  }
}

async function minnowSqlState(db: MinnowDatabase, sql: string): Promise<string> {
  try {
    await db.execute(sql);
    throw new Error(`Expected Minnow to fail on: ${sql}`);
  } catch (err) {
    const state = (err as { sqlState?: string }).sqlState;
    if (typeof state !== "string") throw err;
    return state;
  }
}

describe("1.0 bounded text casts (VARCHAR(n) / CHAR(n))", () => {
  it("matches PGlite on explicit truncation and assignment 22001 across ASCII and Unicode", async () => {
    const db = await openMinnow();
    try {
      await db.execute("CREATE TABLE bounded (id INT PRIMARY KEY, v VARCHAR(3), c CHAR(3))");
      await pg.exec("CREATE TEMP TABLE bounded (id INT PRIMARY KEY, v VARCHAR(3), c CHAR(3))");

      // Explicit CAST truncates by Unicode code points (including 4-byte emoji) and converts non-text.
      const explicitSql = `SELECT
        CAST('abcd' AS VARCHAR(2)),
        CAST('😀😃😄' AS VARCHAR(2)),
        CAST('éàüö' AS VARCHAR(3)),
        CAST(12345 AS VARCHAR(3)),
        CAST(true AS VARCHAR(2)),
        CAST(NULL AS VARCHAR(2))`;
      expect(await queryCells(db, explicitSql)).toEqual(await pgCells(explicitSql));

      // Assignment cast allows exact fits and trims trailing ASCII spaces past maxLength.
      await db.execute(
        "INSERT INTO bounded VALUES (1, 'abc', 'xy'), (2, 'ab   ', 'a   '), (3, '😀😃', 'éà')",
      );
      await pg.exec(
        "INSERT INTO bounded VALUES (1, 'abc', 'xy'), (2, 'ab   ', 'a   '), (3, '😀😃', 'éà')",
      );
      expect(await queryCells(db, "SELECT id, v FROM bounded ORDER BY id")).toEqual(
        await pgCells("SELECT id, v FROM bounded ORDER BY id"),
      );

      // Assignment cast raises 22001 on non-space overflow for both VARCHAR(n) and CHAR(n).
      for (const badSql of [
        "INSERT INTO bounded VALUES (10, 'abcd', 'a')",
        "INSERT INTO bounded VALUES (11, 'a', 'abcd')",
        "INSERT INTO bounded VALUES (12, '😀😃😄😁', 'a')",
        "UPDATE bounded SET v = 'toolong' WHERE id = 1",
      ]) {
        expect(await minnowSqlState(db, badSql), badSql).toBe(await pgSqlState(badSql));
        expect(await minnowSqlState(db, badSql), badSql).toBe("22001");
      }
    } finally {
      await db.close();
    }
  });
});

describe("1.0 POSIX regex and SIMILAR TO", () => {
  it("matches PGlite on ~, !~, ~*, !~*, POSIX classes, leftmost-longest, SUBSTRING, REGEXP_REPLACE", async () => {
    const db = await openMinnow();
    try {
      const queries = [
        `SELECT 'west' ~ '^w', 'west' !~* 'EAST$', 'west' ~* 'W.ST', 'east' ~ '^w', NULL::text ~ 'a', 'a' ~ NULL::text`,
        `SELECT 'A19!' ~ '^[[:alpha:]][[:digit:]]+[[:punct:]]$', 'a_1' ~ '^[[:word:]]+$', 'abc' ~ '^[[:lower:]]+$', 'ABC' ~ '^[[:upper:]]+$', '1aF' ~ '^[[:xdigit:]]+$'`,
        `SELECT SUBSTRING('abc' FROM 'a|ab'), SUBSTRING('foobar' FROM 'foo|foobar'), SUBSTRING('west' FROM '(e.)'), SUBSTRING('west' FROM 'z+'), SUBSTRING('abc' FROM '(a)(b)'), SUBSTRING('ac' FROM 'a(b)?c')`,
        `SELECT REGEXP_REPLACE('west', 'e+', 'E'), REGEXP_REPLACE('west', '[aeiou]', '_', 'g'), REGEXP_REPLACE('abc', '(a)(b)', '\\2\\1'), REGEXP_REPLACE('abc', '(a)(b)', '\\&!'), REGEXP_REPLACE('AaA', 'a', 'b', 'gi'), REGEXP_REPLACE('ab', '', '-', 'g')`,
        `SELECT 'west' SIMILAR TO 'w%', 'west' SIMILAR TO 'w_st', 'west' SIMILAR TO '(we|ea)st', 'west' SIMILAR TO 'w', 'west' NOT SIMILAR TO 'e%', 'a.b' SIMILAR TO 'a.b', 'axb' SIMILAR TO 'a.b', 'a%b' SIMILAR TO 'a!%b' ESCAPE '!', NULL::text SIMILAR TO 'w%'`,
      ];
      for (const sql of queries) {
        expect(await queryCells(db, sql), sql).toEqual(await pgCells(sql));
      }

      // Invalid regex (2201B), invalid flags (22023), invalid SIMILAR TO escape (22025).
      expect(await minnowSqlState(db, "SELECT 'a' ~ '[unclosed'")).toBe("2201B");
      expect(await minnowSqlState(db, "SELECT REGEXP_REPLACE('a', 'a', 'b', 'z')")).toBe("22023");
      expect(await minnowSqlState(db, "SELECT 'a' SIMILAR TO 'a!' ESCAPE '!'")).toBe("22025");
    } finally {
      await db.close();
    }
  });
});

describe("1.0 SQL/JSON 2023 scalar functions", () => {
  it("matches PGlite on JSON_VALUE, JSON_QUERY, JSON_EXISTS, and IS [NOT] JSON", async () => {
    const db = await openMinnow();
    try {
      const valueQueries = [
        `SELECT JSON_VALUE('{"a": 1}', '$.a'), JSON_VALUE('{"a": 1.50}', '$.a'), JSON_VALUE('{"a": "hi"}', '$.a'), JSON_VALUE('{"a": true}', '$.a'), JSON_VALUE('{"a": false}', '$.a'), JSON_VALUE('{"a": null}', '$.a'), JSON_VALUE('{"a": [1, 2]}', '$.a'), JSON_VALUE('{"a": 1}', '$.missing')`,
        `SELECT JSON_VALUE('{"a": {"b": ["x", "y"]}}'::jsonb, '$.a.b[1]'), JSON_VALUE('{"a": {"b": ["x", "y"]}}'::json, '$.a.b[0]')`,
        `SELECT JSON_EXISTS('{"a": 1}', '$.a'), JSON_EXISTS('{"a": null}', '$.a'), JSON_EXISTS('{"a": 1}', '$.b'), JSON_EXISTS('{"a": [10, 20]}'::jsonb, '$.a[1]'), JSON_EXISTS('{"a": [10, 20]}'::jsonb, '$.a[5]')`,
        `SELECT '{"a": 1}' IS JSON, '{"a": 1}' IS JSON OBJECT, '{"a": 1}' IS JSON ARRAY, '[1, 2]' IS JSON ARRAY, '123' IS JSON SCALAR, 'null' IS JSON SCALAR, '{bad' IS JSON, '{bad' IS NOT JSON, NULL::text IS JSON, NULL::text IS NOT JSON, ('{"a": 1}'::jsonb) IS JSON OBJECT`,
      ];
      for (const sql of valueQueries) {
        expect(await queryCells(db, sql), sql).toEqual(await pgCells(sql));
      }

      // JSON_QUERY: compact JSONB text matching parsed JSON value and SQL NULL distinction.
      const qRows = await queryCells(
        db,
        `SELECT JSON_QUERY('{"a": [1, 2]}', '$.a'), JSON_QUERY('{"a": {"b": 1}}', '$.a'), JSON_QUERY('{"a": "hi"}', '$.a'), JSON_QUERY('{"a": null}', '$.a') IS NULL, JSON_QUERY('{"a": null}', '$.a'), JSON_QUERY('{"a": 1}', '$.missing')`,
      );
      expect(qRows).toEqual([["[1,2]", '{"b":1}', '"hi"', false, "null", null]]);

      // Invalid JSON throws 22P02 for JSON_VALUE / JSON_QUERY / JSON_EXISTS (matching PG 18.3).
      for (const badSql of [
        "SELECT JSON_VALUE('{bad', '$.a')",
        "SELECT JSON_QUERY('{bad', '$.a')",
        "SELECT JSON_EXISTS('{bad', '$.a')",
      ]) {
        expect(await minnowSqlState(db, badSql), badSql).toBe(await pgSqlState(badSql));
        expect(await minnowSqlState(db, badSql), badSql).toBe("22P02");
      }
    } finally {
      await db.close();
    }
  });
});
