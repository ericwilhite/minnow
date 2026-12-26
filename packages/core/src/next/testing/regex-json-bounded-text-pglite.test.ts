/**
 * PGlite 18.3 differential tests for bounded text, regex, and SQL/JSON:
 * - Bounded text casts (VARCHAR(n) explicit truncation & assignment 22001; CHAR(n) refused 0A000)
 * - POSIX regular expressions (~, !~, ~*, !~*, SUBSTRING FROM, REGEXP_REPLACE, SIMILAR TO)
 * - SQL/JSON 2023 scalar functions (JSON_VALUE, JSON_QUERY, JSON_EXISTS, IS [NOT] JSON)
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { resultCell } from "../owner/result.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });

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

describe("1.0 bounded text casts (VARCHAR(n); CHAR(n) refused)", () => {
  it("matches PGlite on explicit truncation and assignment 22001 across ASCII and Unicode, and refuses CHAR(n) honestly", async () => {
    const db = await openMinnow();
    try {
      await db.execute("CREATE TABLE bounded (id INT PRIMARY KEY, v VARCHAR(3))");
      await pg.exec("CREATE TEMP TABLE bounded (id INT PRIMARY KEY, v VARCHAR(3))");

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
      await db.execute("INSERT INTO bounded VALUES (1, 'abc'), (2, 'ab   '), (3, '😀😃')");
      await pg.exec("INSERT INTO bounded VALUES (1, 'abc'), (2, 'ab   '), (3, '😀😃')");
      expect(await queryCells(db, "SELECT id, v FROM bounded ORDER BY id")).toEqual(
        await pgCells("SELECT id, v FROM bounded ORDER BY id"),
      );

      // Assignment cast raises 22001 on non-space overflow for VARCHAR(n).
      for (const badSql of [
        "INSERT INTO bounded VALUES (10, 'abcd')",
        "INSERT INTO bounded VALUES (12, '😀😃😄😁')",
        "UPDATE bounded SET v = 'toolong' WHERE id = 1",
      ]) {
        expect(await minnowSqlState(db, badSql), badSql).toBe(await pgSqlState(badSql));
        expect(await minnowSqlState(db, badSql), badSql).toBe("22001");
      }

      // Blank-padded CHAR(n) remains honestly refused (0A000) rather than silently storing unpadded values.
      await db.execute("CREATE TABLE bp (id INT PRIMARY KEY, c CHAR(3))");
      expect(await minnowSqlState(db, "INSERT INTO bp VALUES (1, 'a')")).toBe("0A000");
      expect(await minnowSqlState(db, "SELECT CAST('ab' AS CHAR(5))")).toBe("0A000");
      expect(await minnowSqlState(db, "SELECT CAST('abc' AS VARCHAR(0))")).toBe("22023");
    } finally {
      await db.close();
    }
  });
});

describe("1.0 POSIX regex and SIMILAR TO", () => {
  it("matches PGlite on ~, !~, ~*, !~*, POSIX classes, Unicode, flags, escapes, large inputs, and SIMILAR TO", async () => {
    const db = await openMinnow();
    try {
      const queries = [
        `SELECT 'west' ~ '^w', 'west' !~* 'EAST$', 'west' ~* 'W.ST', 'east' ~ '^w', NULL::text ~ 'a', 'a' ~ NULL::text`,
        `SELECT 'A19!' ~ '^[[:alpha:]][[:digit:]]+[[:punct:]]$', 'a_1' ~ '^[[:word:]]+$', 'abc' ~ '^[[:lower:]]+$', 'ABC' ~ '^[[:upper:]]+$', '1aF' ~ '^[[:xdigit:]]+$'`,
        // Unicode POSIX classes, PG UTF-8 whitespace (NEL/LS/ideographic space, excluding NBSP/NNBSP), titlecase, Unicode Cf format chars in print/graph/punct, and 1:1 case folding.
        `SELECT 'é' ~ '[[:alpha:]]', 'é' ~ '\\w', 'é' ~ '[[:lower:]]', 'É' ~ '[[:upper:]]', 'é' ~* 'É', 'ſ' ~* 's', chr(160) ~ '[[:space:]]', chr(160) ~ '\\s', chr(133) ~ '[[:space:]]', chr(8232) ~ '\\s', chr(12288) ~ '[[:space:]]', chr(8239) ~ '\\s', 'ǅ' ~ '[[:upper:]]', 'ǅ' ~ '[[:lower:]]', 'ǅ' ~* 'ǆ', chr(173) ~ '[[:print:]]', chr(173) ~ '[[:graph:]]', chr(173) ~ '[[:punct:]]', chr(8203) ~ '[[:graph:]]', chr(8203) ~ '[[:punct:]]', chr(65279) ~ '[[:punct:]]', '—' ~ '[[:punct:]]'`,
        // Non-alphanumeric escapes, literal '{', ARE escapes (\A, \Z, \x41, \x110000, \u0041, \U00000041, \U00110000, \0, \a, \e, \y, \m, \M).
        `SELECT 'a-b' ~ 'a\\-b', 'a_b' ~ 'a\\_b', '50%' ~ '50\\%', 'a b' ~ 'a\\ b', 'a,b' ~ 'a\\,b', 'a-b' ~ 'a[\\-]b', 'a{' ~ 'a{', 'a{b}' ~ 'a{b}', 'a{,1}' ~ 'a{,1}'`,
        `SELECT 'ab' ~ '\\Aa', 'ab' ~ 'b\\Z', 'A' ~ '\\x41', 'a' ~ '\\x110000', 'A' ~ '\\u0041', 'A' ~ '\\U00000041', 'a' ~ '\\U00110000', 'A' ~ '\\0101', chr(7) ~ '\\a', chr(27) ~ '\\e', 'foo bar' ~ '\\mbar\\M', 'foobar' ~ '\\mbar\\M', 'foo bar' ~ '\\ybar\\y'`,
        // Flags q, s, x, t, leftmost-longest captures, and Spencer cdissect capture-group splitting (* / {0,n} vs + / {1,n}, non-capturing, nested, optional).
        `SELECT REGEXP_REPLACE('a.b', '.', 'X', 'q'), REGEXP_REPLACE('a' || chr(10) || 'b', 'a.b', 'X', 's'), REGEXP_REPLACE('ab', 'a b # comment', 'X', 'x'), REGEXP_REPLACE('ab', 'a b', 'X', 't')`,
        `SELECT SUBSTRING('abc' FROM 'a|ab'), SUBSTRING('foobar' FROM 'foo|foobar'), SUBSTRING('west' FROM '(e.)'), SUBSTRING('west' FROM 'z+'), SUBSTRING('abc' FROM '(a)(b)'), SUBSTRING('ac' FROM 'a(b)?c')`,
        `SELECT SUBSTRING('foo bar baz' FROM '(\\w+ ?)*'), SUBSTRING('foo bar baz' FROM '(\\w+ ?)+'), SUBSTRING('aab' FROM '(a|aa)*b'), SUBSTRING('aab' FROM '(a|aa)+b'), SUBSTRING('aab' FROM '(a|aa){0,5}b'), SUBSTRING('aab' FROM '(a|aa){1,5}b'), SUBSTRING('a' FROM '(a*)*'), SUBSTRING('a' FROM '(a*)+'), SUBSTRING('xyz' FROM '(.?)*'), SUBSTRING('xyz' FROM '(.?)+'), length(SUBSTRING(repeat('a', 20000) FROM '((a|a)*)*'))`,
        `SELECT REGEXP_REPLACE('aaa','(a|aa)*','[\\1]'), REGEXP_REPLACE('aaaaa','(a|aa)*','[\\1]'), REGEXP_REPLACE('aaab','((a|aa)*)*b','[\\1|\\2]'), REGEXP_REPLACE('aab','(?:(a|aa))*b','[\\1]'), REGEXP_REPLACE('abab','(?:(a|ab|b))*','[\\1]'), REGEXP_REPLACE('ab','a(b{0,3}((b{0,3}b))?)','[\\1|\\2|\\3]')`,
        `SELECT REGEXP_REPLACE('ab','(a*)+b','[\\1]'), REGEXP_REPLACE('abcd','((a)|b)+','[\\1|\\2]'), REGEXP_REPLACE('aba','(a(b)?)+','[\\1|\\2]'), REGEXP_REPLACE('aa','(a|())+','[\\1|\\2]'), REGEXP_REPLACE('abc','(a|ab)(c|bc)','[\\1|\\2]'), REGEXP_REPLACE('aaa','a*(a+)','[\\1]'), REGEXP_REPLACE('aabb','((a|aa)+)*b','[\\1|\\2]'), REGEXP_REPLACE('aabb','((a|aa)*)+b','[\\1|\\2]')`,
        // Unknown replacement escapes preserve backslash.
        `SELECT REGEXP_REPLACE('west', 'e+', 'E'), REGEXP_REPLACE('west', '[aeiou]', '_', 'g'), REGEXP_REPLACE('abc', '(a)(b)', '\\2\\1'), REGEXP_REPLACE('abc', '(a)(b)', '\\&!'), REGEXP_REPLACE('AaA', 'a', 'b', 'gi'), REGEXP_REPLACE('ab', '', '-', 'g'), REGEXP_REPLACE('abc', 'b', '[\\0\\x\\&\\\\\\1]')`,
        // SIMILAR TO edge cases (escapes, escape + quote, trailing escape).
        `SELECT 'west' SIMILAR TO 'w%', 'west' SIMILAR TO 'w_st', 'west' SIMILAR TO '(we|ea)st', 'west' SIMILAR TO 'w', 'west' NOT SIMILAR TO 'e%', 'a.b' SIMILAR TO 'a.b', 'axb' SIMILAR TO 'a.b', 'a%b' SIMILAR TO 'a!%b' ESCAPE '!', NULL::text SIMILAR TO 'w%'`,
        `SELECT 'a-b' SIMILAR TO 'a\\-b', 'a-b' SIMILAR TO 'a#-b' ESCAPE '#', 'ab' SIMILAR TO 'a\\b', ('a' || chr(8)) SIMILAR TO 'a\\b', 'abc' SIMILAR TO 'a#"b#"c' ESCAPE '#', 'a!' SIMILAR TO 'a!' ESCAPE '!', 'a' SIMILAR TO 'a!' ESCAPE '!'`,
        // Large linear inputs and wide bounded quantifiers must stay fast O(N*S) with no false 54000.
        `SELECT repeat('x', 70000) ~ '.*y', repeat('x', 70000) SIMILAR TO '%y%', repeat('x', 200000) ~ 'needle', length(REGEXP_REPLACE(repeat('a b ', 50000), '\\s+', ' ', 'g')), length(SUBSTRING(repeat('a', 20000) FROM '(a*)(a*)')), length(SUBSTRING(repeat('ab', 25000) FROM '(ab)+')), length(REGEXP_REPLACE(repeat('a', 20000), '[a-z]{1,200}c', 'x'))`,
        // Dead-branch `*` dissection stays strictly linear O(N*S) via backward state-liveness pruning.
        `SELECT SUBSTRING(repeat('a', 20000) FROM '(.*z|.)*'), SUBSTRING(repeat('a', 20000) FROM '(a[^z]*z|a)*'), SUBSTRING(repeat('a', 20000) FROM '((a[^z]*z|a)b?)*'), SUBSTRING(repeat('a', 60000) FROM '(.*z|.)*')`,
        // > 32 capture groups are accepted without an artificial 32-group cap.
        `SELECT 'a' ~ '()()()()()()()()()()()()()()()()()()()()()()()()()()()()()()()()()a'`,
      ];
      for (const sql of queries) {
        expect(await queryCells(db, sql), sql).toEqual(await pgCells(sql));
      }

      // Invalid regex (2201B, including >255 repetition, [[:alpha:]-z], SIMILAR TO (?:)), invalid flags (22023), unsupported PG ARE (0A000).
      for (const badRegex of [
        "SELECT 'a' ~ '[unclosed'",
        "SELECT 'a' ~ 'a{256}'",
        "SELECT 'a' ~ 'a{1001}'",
        "SELECT 'a' ~ 'a{1,b}'",
        "SELECT 'a' ~ '[[:alpha:]-z]'",
        "SELECT 'a' ~ '[[.]'",
        "SELECT 'a' ~ '\\UFFFFFFFF'",
        "SELECT 'ab' SIMILAR TO '(?:a)b'",
      ]) {
        expect(await minnowSqlState(db, badRegex), badRegex).toBe(await pgSqlState(badRegex));
        expect(await minnowSqlState(db, badRegex), badRegex).toBe("2201B");
      }
      expect(await minnowSqlState(db, "SELECT REGEXP_REPLACE('a', 'a', 'b', 'z')")).toBe("22023");
      for (const unsupported of [
        "SELECT 'aa' ~ '(a)\\1'",
        "SELECT 'aa' ~ 'a+?'",
        "SELECT 'ab' ~ 'a(?=b)'",
        "SELECT 'a' ~ '(?i)A'",
        "SELECT 'a' ~ '***:a'",
        "SELECT 'b' ~ '[[.b.]]'",
        "SELECT 'b' ~ '[[=b=]]'",
      ]) {
        expect(await minnowSqlState(db, unsupported), unsupported).toBe("0A000");
      }

      // Seeded capture-group differential fuzzer against PGlite 18.3 (nested groups, non-capturing, *, +, ?, {m,n}).
      let seed = 0x5eed223;
      const rand = (n: number): number => {
        seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
        return seed % n;
      };
      const quants = ["", "", "*", "+", "?", "{0,3}", "{1,3}", "{2,3}"];
      const genNode = (depth: number): string => {
        if (depth >= 2) {
          const leaf = ["a", "b", "aa", "ab", "ba", ".", ""][rand(7)] ?? "a";
          return leaf === "" ? "" : leaf + (quants[rand(quants.length)] ?? "");
        }
        const kind = rand(4);
        if (kind === 0) {
          const inner = genNode(depth + 1);
          return (
            (rand(3) === 0 ? `(?:${inner})` : `(${inner})`) + (quants[rand(quants.length)] ?? "")
          );
        }
        if (kind === 1) return `${genNode(depth + 1)}${genNode(depth + 1)}`;
        if (kind === 2)
          return `(${genNode(depth + 1)}|${genNode(depth + 1)})${quants[rand(quants.length)] ?? ""}`;
        return `(?:${genNode(depth + 1)}|${genNode(depth + 1)})${quants[rand(quants.length)] ?? ""}`;
      };
      const inputs = ["", "a", "aa", "aaa", "ab", "aab", "aba", "abab", "aaaa"];
      for (let i = 0; i < 60; i++) {
        const pat = `(${genNode(0)})`;
        const inp = inputs[rand(inputs.length)] ?? "aba";
        const sql = `SELECT REGEXP_REPLACE('${inp}', '${pat}', '[\\1|\\2|\\3]')`;
        expect(await queryCells(db, sql), sql).toEqual(await pgCells(sql));
      }
    } finally {
      await db.close();
    }
  });
});

describe("1.0 SQL/JSON 2023 scalar functions", () => {
  it("matches PGlite on lax/strict paths, canonical jsonb interop, number normalization, Unicode & deep nesting", async () => {
    const db = await openMinnow();
    try {
      const queries = [
        `SELECT JSON_VALUE('{"a": 1}', '$.a'), JSON_VALUE('{"a": 1.50}', '$.a'), JSON_VALUE('{"a": "hi"}', '$.a'), JSON_VALUE('{"a": true}', '$.a'), JSON_VALUE('{"a": false}', '$.a'), JSON_VALUE('{"a": null}', '$.a'), JSON_VALUE('{"a": [1, 2]}', '$.a'), JSON_VALUE('{"a": 1}', '$.missing')`,
        `SELECT JSON_VALUE('{"a": {"b": ["x", "y"]}}'::jsonb, '$.a.b[1]'), JSON_VALUE('{"a": {"b": ["x", "y"]}}'::json, '$.a.b[0]')`,
        // Default lax mode: 1-level array unwrap, scalar/object auto-wrap, multi-match -> NULL / true, strict mode via runtime path.
        `SELECT JSON_VALUE('[{"a":1}]', '$.a'), JSON_EXISTS('[{"a":1}]', '$.a'), JSON_VALUE('"x"', '$[0]'), JSON_EXISTS('{"a":1}', '$[0]'), JSON_VALUE('[{"a":1},{"a":2}]', '$.a'), JSON_EXISTS('[{"a":1},{"a":2}]', '$.a'), JSON_VALUE('[[{"a":1}]]', '$.a'), JSON_VALUE('{"a":1}', '$["a"]'), JSON_EXISTS('{"a":1}', '$["a"]')`,
        // Literal strict/lax modes (including strict$.a), wildcards, chained/negative/float/hex subscripts, Unicode/emoji/quoted members, whitespace around '.'.
        `SELECT JSON_VALUE('[{"a":1}]', 'strict $.a'), JSON_VALUE('{"a":1}', 'strict$.a'), JSON_VALUE('[{"a":1}]', 'lax $.a'), JSON_EXISTS('[1, 2]', '$[*]'), JSON_EXISTS('{"a": 1}', '$.*'), JSON_VALUE('[[99]]', '$[0][0]'), JSON_VALUE('{"a b": 7}', '$."a b"'), JSON_VALUE('{"é": 13}', '$.é'), JSON_VALUE('{"😀": 7}', '$.😀'), JSON_VALUE('[1,2,3]', '$[-1]'), JSON_VALUE('{"a":[10,20,30]}', '$.a[1.5]'), JSON_VALUE('{"a":[10,20,30]}', '$.a[.5]'), JSON_VALUE('{"a":[10,20,30]}', '$.a[1.]'), JSON_VALUE('{"a":[10,20,30]}', '$.a[0x1]'), JSON_VALUE('{"a":[10,20,30]}', '$.a[1e0]'), JSON_VALUE('{"a": 5}', '$ .a')`,
        `SELECT JSON_VALUE('[{"a":1}]', p), JSON_QUERY('[{"a":1}]', p)::text, JSON_EXISTS('[{"a":1}]', p) FROM (VALUES ('strict $.a'), ('lax $.a')) t(p)`,
        // JSON number normalization from text/json matches PostgreSQL JSONB.
        `SELECT JSON_VALUE('1e20', '$'), JSON_VALUE('1E+2', '$'), JSON_VALUE('-0', '$'), JSON_VALUE('0.1e1', '$'), JSON_VALUE('1.0e-3', '$')`,
        `SELECT JSON_EXISTS('{"a": 1}', '$.a'), JSON_EXISTS('{"a": null}', '$.a'), JSON_EXISTS('{"a": 1}', '$.b'), JSON_EXISTS('{"a": [10, 20]}'::jsonb, '$.a[1]'), JSON_EXISTS('{"a": [10, 20]}'::jsonb, '$.a[5]')`,
        // IS JSON accepts \u0000, lone surrogates, and >1000 nesting depth just like PG.
        `SELECT '{"a": 1}' IS JSON, '{"a": 1}' IS JSON OBJECT, '{"a": 1}' IS JSON ARRAY, '[1, 2]' IS JSON ARRAY, '123' IS JSON SCALAR, 'null' IS JSON SCALAR, '{bad' IS JSON, '{bad' IS NOT JSON, NULL::text IS JSON, NULL::text IS NOT JSON, ('{"a": 1}'::jsonb) IS JSON OBJECT, '"\\u0000"' IS JSON, '"\\ud800"' IS JSON, (repeat('[', 1100) || '1' || repeat(']', 1100)) IS JSON`,
        // JSON_QUERY canonical JSONB interoperates directly with ::text and -> (and matches ::jsonb::text).
        `SELECT JSON_QUERY('{"a": [1, 2]}', '$.a')::text, JSON_QUERY('{"b": 1, "a": 2}', '$')::text, JSON_QUERY('{"a": "hi"}', '$.a')::text, JSON_QUERY('{"a": null}', '$.a') IS NULL, JSON_QUERY('{"a": null}', '$.a')::text, JSON_QUERY('{"a": 1}', '$.missing')::text, JSON_QUERY('{"a": [1, 2]}', '$.a')::text = '[1, 2]'::jsonb::text, (JSON_QUERY('{"a": {"x": 42}}', '$.a') -> 'x')::text, JSON_QUERY('[{"a": 1}]', '$.a')::text, JSON_QUERY('[{"a": 1}, {"a": 2}]', '$.a')::text`,
      ];
      for (const sql of queries) {
        expect(await queryCells(db, sql), sql).toEqual(await pgCells(sql));
      }

      // Stored JSON_QUERY result in a jsonb column stays in one canonical form.
      await db.execute("CREATE TABLE jdocs (id INT PRIMARY KEY, d JSONB)");
      await pg.exec("CREATE TEMP TABLE jdocs (id INT PRIMARY KEY, d JSONB)");
      await db.execute(`INSERT INTO jdocs VALUES (1, JSON_QUERY('{"b": 1, "a": [1e2, -0]}', '$'))`);
      await pg.exec(`INSERT INTO jdocs VALUES (1, JSON_QUERY('{"b": 1, "a": [1e2, -0]}', '$'))`);
      expect(await queryCells(db, "SELECT id, d::text FROM jdocs")).toEqual(
        await pgCells("SELECT id, d::text FROM jdocs"),
      );
      expect(await queryCells(db, "SELECT d, d::text FROM jdocs")).toEqual([
        ['{"a": [100, 0], "b": 1}', '{"a": [100, 0], "b": 1}'],
      ]);

      // Error SQLSTATEs match PG 18.3: 22P02 invalid JSON / lone surrogate, 22P05 \u0000, 42601 bad path.
      for (const [sql, expectedState] of [
        ["SELECT JSON_VALUE('{bad', '$.a')", "22P02"],
        ["SELECT JSON_QUERY('{bad', '$.a')", "22P02"],
        ["SELECT JSON_EXISTS('{bad', '$.a')", "22P02"],
        ["SELECT JSON_VALUE('\"\\ud800\"', '$')", "22P02"],
        ["SELECT JSON_VALUE('\"\\u0000\"', '$')", "22P05"],
        ["SELECT JSON_VALUE('{\"a\":1}', p) FROM (VALUES ('bad')) t(p)", "42601"],
        ["SELECT JSON_VALUE('{\"a\":1}', 'bad')", "42601"],
        ["SELECT JSON_VALUE('{\"a\":[10,20]}', '$.a[01]')", "42601"],
        ["SELECT JSON_VALUE('{\"1a\":1}', '$.1a')", "42601"],
        ["SELECT JSON_VALUE('{\"$x\":1}', '$.$x')", "42601"],
        ["SELECT JSON_VALUE('{\"a\":1}', '$.a-b')", "42601"],
        ["SELECT JSON_VALUE('{\"a\":1}', '')", "22P02"],
      ] as const) {
        expect(await minnowSqlState(db, sql), sql).toBe(await pgSqlState(sql));
        expect(await minnowSqlState(db, sql), sql).toBe(expectedState);
      }

      // Valid PostgreSQL jsonpath constructs not yet implemented raise honest 0A000.
      for (const unsupported of [
        "SELECT JSON_VALUE('[1,2]', '$[last]')",
        "SELECT JSON_QUERY('[1,2,3]', '$[1 to 2]')",
        "SELECT JSON_EXISTS('[1,2]', '$[*] ? (@ > 1)')",
        "SELECT JSON_VALUE('[1,2]', '$.size()')",
        "SELECT JSON_VALUE('{\"a\":1}', '$.a.datetime()')",
        "SELECT JSON_VALUE('{\"a\":1}', '$.a + 1')",
        "SELECT JSON_VALUE('{\"a\":1}', '-$.a')",
      ]) {
        expect(await minnowSqlState(db, unsupported), unsupported).toBe("0A000");
      }
    } finally {
      await db.close();
    }
  });
});
