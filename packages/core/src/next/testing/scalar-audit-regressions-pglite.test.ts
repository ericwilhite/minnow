/**
 * Ported PostgreSQL scalar & SQL audit regressions (from 0.x scalar-audit-regressions and
 * audit-sql): exact NUMERIC DIV/TO_CHAR/QUOTE_LITERAL, FORMAT, MAKE_TIMESTAMP, QUOTE_IDENT
 * across PostgreSQL's full pg_get_keywords() catalog, TEXT vs INTEGER refusal, CAST/EXTRACT,
 * lazy NEXTVAL demand, and single-member / excluded window float precision.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

let postgres: PGlite;
let database: MinnowDatabase;

beforeAll(async () => {
  postgres = new PGlite();
  await postgres.waitReady;
  await postgres.exec("SET TIME ZONE 'UTC'");
  database = await MinnowDatabase.open({ backend: new MemoryBackend() });
}, 60_000);

afterAll(async () => {
  await database.close();
  await postgres.close();
});

function normalizePg(rows: ReadonlyArray<Record<string, unknown>>): Array<Record<string, unknown>> {
  return rows.map((row) =>
    Object.fromEntries(
      Object.entries(row).map(([k, v]) => [
        k,
        typeof v === "bigint" && Number.isSafeInteger(Number(v)) ? Number(v) : v,
      ]),
    ),
  );
}

describe("scalar & SQL audit regressions against PostgreSQL", () => {
  it.each([
    "SELECT DIV(9007199254740993::NUMERIC, 1) AS v",
    "SELECT DIV(9007199254740993.0001::NUMERIC, 1::NUMERIC) AS v",
    "SELECT DIV(-123.99::NUMERIC, 0.1::NUMERIC) AS v",
    "SELECT DIV(9007199254740993::NUMERIC, 0.0000000000000001::NUMERIC) AS v",
    "SELECT TO_CHAR(9007199254740993.0001::NUMERIC, 'FM9999999999999999.0000') AS v",
    "SELECT TO_CHAR(-1.25::NUMERIC, 'FM9.9') AS v",
    "SELECT TO_CHAR(TO_DATE('0001-01-01','YYYY-MM-DD'),'YYYY-MM-DD') AS v",
    "SELECT TO_CHAR(TO_TIMESTAMP('0099-02-28 12:00:00','YYYY-MM-DD HH24:MI:SS'),'YYYY-MM-DD HH24:MI:SS') AS v",
    "SELECT QUOTE_IDENT('select') AS v",
    "SELECT QUOTE_IDENT('between') AS v",
    "SELECT QUOTE_IDENT('customer_id') AS v",
    "SELECT FORMAT('%2$s%s', 'a', 'b', 'c') AS v",
    "SELECT FORMAT('%I %L %% %s', 'select', DATE '2026-01-01', NULL) AS v",
    "SELECT TO_CHAR(MAKE_TIMESTAMP(1,1,1,0,0,0), 'YYYY-MM-DD HH24:MI:SS') AS v",
    "SELECT TO_CHAR(MAKE_TIMESTAMP(99,2,28,23,59,59.125), 'YYYY-MM-DD HH24:MI:SS.MS') AS v",
    "SELECT TO_CHAR('2000-02-29 12:00:00+05:30'::TIMESTAMPTZ, 'YYYY-MM-DD HH24:MI:SS') AS v",
    "SELECT CAST(2.5 AS INTEGER) AS v, CAST(-2.5 AS INTEGER) AS w",
    "SELECT CAST(CAST(2.5 AS DOUBLE PRECISION) AS INTEGER) AS v",
    "SELECT CAST('  +12 ' AS INTEGER) AS v",
    "SELECT EXTRACT(SECOND FROM TIMESTAMP '2026-01-01 12:34:56.789')::DOUBLE PRECISION AS v",
    "SELECT EXTRACT(HOUR FROM TIME '12:34:56.123456')::DOUBLE PRECISION AS v",
    "SELECT EXTRACT(SECOND FROM TIME '12:34:56.123456')::DOUBLE PRECISION AS v",
    "SELECT EXTRACT(EPOCH FROM TIME '12:34:56.123456')::DOUBLE PRECISION AS v",
    "SELECT EXTRACT(DAY FROM INTERVAL '2 days 25 hours')::DOUBLE PRECISION AS v",
    "SELECT EXTRACT(HOUR FROM INTERVAL '2 days 25 hours')::DOUBLE PRECISION AS v",
    "SELECT EXTRACT(MONTH FROM INTERVAL '-2 years -3 months')::DOUBLE PRECISION AS v",
    "SELECT EXTRACT(SECOND FROM INTERVAL '-61.25 seconds')::DOUBLE PRECISION AS v",
    "SELECT EXTRACT(EPOCH FROM INTERVAL '1 year 2 months 3 days 4 seconds')::DOUBLE PRECISION AS v",
    "SELECT NULL AS v UNION SELECT 1 AS v ORDER BY v",
    "SELECT 'x' AS v UNION SELECT NULL AS v ORDER BY v",
    "SELECT COALESCE(v, 'x') AS v FROM (SELECT NULL AS v) AS q",
    "SELECT v FROM (SELECT NULL AS v UNION ALL SELECT NULL AS v) AS q",
    "SELECT ARRAY[2] < ARRAY[10] AS v, ARRAY[NULL, 1] > ARRAY[2, 1] AS w",
    "SELECT '{\"a\":2}'::JSONB < '{\"a\":10}'::JSONB AS v",
    "SELECT '[9]'::JSONB < '[1,2]'::JSONB AS v",
    'SELECT \'{"b":1,"aa":0}\'::JSONB > \'{"a":9,"bb":0}\'::JSONB AS v',
    "SELECT '[]'::JSONB < 'null'::JSONB AS v, 'true'::JSONB > '100'::JSONB AS w",
    "SELECT QUOTE_LITERAL(DATE '2026-01-01') AS v",
    "SELECT QUOTE_LITERAL(9007199254740993::NUMERIC) AS v",
    "SELECT QUOTE_LITERAL(TRUE) AS v, QUOTE_LITERAL(1) AS i, QUOTE_LITERAL(NULL) AS n",
    "SELECT QUOTE_LITERAL('1.20'::NUMERIC(10,2)) AS v, QUOTE_LITERAL(1.5::REAL) AS r",
    "SELECT QUOTE_LITERAL(ARRAY['a''b', 'c']) AS v, QUOTE_LITERAL('{\"a\":1}'::JSONB) AS j",
    "SELECT QUOTE_LITERAL(E'a\\\\b''c') AS v",
    "SELECT v FROM (VALUES ('100%'), ('100x')) t(v) WHERE v LIKE '100!%' ESCAPE lower('!')",
    // A constant past 2^53 is exact.
    "SELECT 9007199254740993 AS a, -9007199254740993 AS b, 9007199254740991 AS c, 0x20000000000001 AS d",
    "SELECT 9223372036854775807 AS a, -9223372036854775808 AS b, 9223372036854775808 AS c",
    "SELECT COUNT(*) + 9007199254740993 AS a, (SELECT 9007199254740993) AS b",
    "SELECT x FROM (VALUES (9007199254740993), (9007199254740992)) v(x) ORDER BY x",
    // After a numbered argument, the next bare one follows it.
    "SELECT FORMAT('%3$s %1$s %s', 'a', 'b', 'c') AS v",
    "SELECT FORMAT('%1$s %s %s', 'a', 'b', 'c') AS v, FORMAT('%s %1$s %s', 'a', 'b') AS w",
    "SELECT FORMAT('%s|%*1$s|%s', 5, 'b', 'c') AS v, FORMAT('%2$s|%1$*3$s|%s', 'a', 'b', 4, 'd') AS w",
    "SELECT FORMAT('%s|%s|%*1$s', 3, 'b', 'c') AS v",
  ])("matches PostgreSQL: %s", async (sql) => {
    expect((await database.query(sql)).rows()).toEqual(
      normalizePg((await postgres.query<Record<string, unknown>>(sql)).rows),
    );
  });

  it.each([
    "SELECT FORMAT('%q', 'a')",
    "SELECT FORMAT('%0$s', 'a')",
    "SELECT FORMAT('%', 'a')",
    "SELECT FORMAT('%2$s%s', 'a', 'b')",
    "SELECT QUOTE_LITERAL(1, 2)",
    "SELECT DIV(1::NUMERIC, 0::NUMERIC)",
    "SELECT MAKE_TIMESTAMP(2026,1,1,0,61,0)",
    "SELECT MAKE_TIMESTAMP(2026,1,1,0,0,61)",
    "SELECT MAKE_TIMESTAMP(2026,2,30,0,0,0)",
    "SELECT TIMESTAMP '2026-02-30 12:00:00'",
    "SELECT '2026-02-30'::TIMESTAMP",
    "SELECT TIMESTAMP '2026-01-01 24:30:00'",
    "SELECT '1'::TEXT = 1",
    "SELECT 1 = CAST('1' AS TEXT)",
    "SELECT 't'::TEXT = TRUE",
    "SELECT CAST('1.5' AS INTEGER)",
    "SELECT CAST('1e2' AS INTEGER)",
    "SELECT CAST('' AS INTEGER)",
    "SELECT CAST('2 3' AS INTEGER)",
  ])("refuses invalid or incompatible inputs like PostgreSQL: %s", async (sql) => {
    await expect(postgres.query(sql)).rejects.toBeInstanceOf(Error);
    await expect(database.query(sql)).rejects.toBeInstanceOf(Error);
    expect((await database.query("SELECT 1 AS usable")).rows()).toEqual([{ usable: 1 }]);
  });

  it("keeps QUOTE_IDENT aligned with PostgreSQL's full pg_get_keywords() catalog", async () => {
    const { rows } = await postgres.query<{ word: string; quoted: string }>(
      "SELECT word, quote_ident(word) AS quoted FROM pg_get_keywords()",
    );
    expect(rows.length).toBeGreaterThan(400);
    for (const { word, quoted } of rows) {
      expect((await database.query(`SELECT QUOTE_IDENT('${word}') AS quoted`)).rows()).toEqual([
        { quoted },
      ]);
    }
  });

  it("only consumes demanded sequence values", async () => {
    await database.execute("CREATE SEQUENCE audit_s");
    await postgres.exec("CREATE SEQUENCE audit_s");
    for (const sql of [
      "SELECT CASE WHEN FALSE THEN NEXTVAL('audit_s') ELSE 0 END AS v",
      "SELECT COALESCE(7, NEXTVAL('audit_s')) AS v",
      "SELECT NEXTVAL('audit_s') AS v LIMIT 0",
      "SELECT NEXTVAL('audit_s') AS v OFFSET 1",
      "SELECT NEXTVAL('audit_s') AS v WHERE FALSE",
      "SELECT NEXTVAL('audit_s') AS v",
      "SELECT CASE WHEN TRUE THEN NEXTVAL('audit_s') ELSE NEXTVAL('audit_s') END AS v",
      "SELECT COALESCE(NULL, NEXTVAL('audit_s'), NEXTVAL('audit_s')) AS v",
      "SELECT CURRVAL('audit_s') AS v",
    ]) {
      const expected = (await postgres.query<{ v: number | string | bigint }>(sql)).rows.map(
        ({ v }) => ({ v: BigInt(v) }),
      );
      const actual = (await database.execute(sql)).rows().map((row) => ({
        v: BigInt(row.v as number | bigint),
      }));
      expect(actual, sql).toEqual(expected);
    }
  });

  // The docs type every integer but BIGINT as a JavaScript number, so one that has none is refused.
  it("refuses an integer result no JavaScript number holds, unless it is a BIGINT", async () => {
    for (const value of ["9007199254740990 + 5", "3000000000 * 3000000000"]) {
      const result = await database.query(`SELECT ${value} AS v`);
      expect(() => result.rows()).toThrow(expect.objectContaining({ sqlState: "22003" }));
      const sql = `SELECT (${value})::BIGINT AS v`;
      expect((await database.query(sql)).rows()).toEqual((await postgres.query(sql)).rows);
    }
  });

  it("does not subtract rounded prefixes for single-member or excluded float windows", async () => {
    await database.execute("CREATE TABLE audit_float (id INTEGER PRIMARY KEY, x DOUBLE PRECISION)");
    await database.execute("INSERT INTO audit_float VALUES (1, 1e16), (2, 1), (3, 2)");
    for (const aggregate of ["SUM", "AVG", "MIN", "MAX"]) {
      const sql = `SELECT id, ${aggregate}(x) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) AS v FROM audit_float ORDER BY id`;
      expect((await database.query(sql)).rows()).toEqual([
        { id: 1, v: 1e16 },
        { id: 2, v: 1 },
        { id: 3, v: 2 },
      ]);
    }
    expect(
      (
        await database.query(
          "SELECT SUM(x) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS v FROM audit_float ORDER BY id",
        )
      ).rows(),
    ).toEqual([{ v: null }, { v: 1e16 }, { v: 1 }]);
  });
});
