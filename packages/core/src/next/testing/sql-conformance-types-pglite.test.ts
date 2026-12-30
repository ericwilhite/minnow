/**
 * Statements whose answer depends on what the catalog declares: the DATE, INTERVAL, TIMESTAMP and
 * TIMESTAMPTZ columns of a table, an ALTER TABLE or a view, and NUMERIC with and without a scale.
 * PostgreSQL decides the values, their text and the column types.
 */
import { afterEach, beforeEach, expect, it } from "vitest";
import type { ParameterValue } from "../exec/executor.js";
import { PostgresPair } from "./postgres-pair.test-support.js";

let pair: PostgresPair;
beforeEach(async () => {
  pair = await PostgresPair.open();
}, 60_000);
afterEach(async () => {
  await pair.close();
});

async function compareAll(
  setup: readonly string[],
  statements: ReadonlyArray<string | readonly [sql: string, ...params: ParameterValue[]]>,
): Promise<void> {
  for (const sql of setup) await pair.run(sql);
  for (const statement of statements) {
    const [sql, ...params] = typeof statement === "string" ? [statement] : statement;
    expect(await pair.compare(sql, params), sql).toBeNull();
  }
}

it("compares a DATE column with timestamps and timestamp text", async () => {
  // A DATE meets a TIMESTAMP as midnight of its day; DATE input keeps the day of a timestamp's text.
  await compareAll(
    [
      "CREATE TABLE days (id INTEGER PRIMARY KEY, day DATE)",
      "INSERT INTO days VALUES (1, '2024-01-03'), (2, '2024-02-05'), (3, NULL), (4, '2024-03-06')",
    ],
    [
      `SELECT id FROM days WHERE day < TIMESTAMP '2024-02-05 00:00:01' ORDER BY id`,
      `SELECT id FROM days WHERE TIMESTAMP '2024-02-05 00:00:01' > day ORDER BY id`,
      `SELECT id FROM days WHERE day < TIMESTAMP '2024-02-05 00:00:00' + INTERVAL '1 second' ORDER BY id`,
      `SELECT id FROM days WHERE day IN (TIMESTAMP '2024-02-05 00:00:00', TIMESTAMP '2024-03-06 00:00:01') ORDER BY id`,
      `SELECT id FROM days WHERE day BETWEEN TIMESTAMP '2024-02-04 12:00:00' AND TIMESTAMP '2024-02-05 12:00:00' ORDER BY id`,
      [`SELECT id FROM days WHERE day < $1::timestamp ORDER BY id`, "2024-02-05 00:00:01"],
      `SELECT id FROM days WHERE day = '2024-02-05 10:00:00' ORDER BY id`,
      `SELECT id FROM days WHERE day >= '2024-02-05T00:00:00Z' ORDER BY id`,
      `SELECT id FROM days WHERE day IN ('2024-01-03 08:00', '2024-03-06') ORDER BY id`,
      `SELECT id, CAST('2024-02-05 10:00:00' AS DATE) = day AS same, day < CAST('2024-02-05 10:00:00' AS TIMESTAMP) AS earlier FROM days ORDER BY id`,
    ],
  );
});

it("computes with DATE and INTERVAL columns, a view over them and a generated column", async () => {
  await compareAll(
    [
      "CREATE TABLE spans (id INTEGER PRIMARY KEY, day DATE, until DATE, span INTERVAL, at TIMESTAMPTZ, weeks INTEGER GENERATED ALWAYS AS ((until - day) / 7) STORED)",
      "CREATE VIEW stamped AS SELECT id, day + span AS local_end, at + span AS zoned_end, TIMESTAMP '2026-01-01 00:00:00.25' AS fixed FROM spans",
      `INSERT INTO spans (id, day, until, span, at) VALUES
        (1, '2026-01-01', '2026-01-11', '1 day 02:00:00', '2026-01-01 10:00:00.5+00'),
        (2, '2026-02-28', '2026-03-01', '-1 mon 3 days -00:00:01.25', '2026-03-01 00:00:00+00'),
        (3, '2025-12-31', '2025-12-01', '00:00:00', NULL),
        (4, NULL, '2026-01-01', NULL, '2026-06-30 23:59:59+00')`,
    ],
    [
      `SELECT id, until - day AS days, (until - day) / 7 AS weeks, (until - day) % 7 AS rest, weeks AS stored FROM spans ORDER BY id`,
      `SELECT id, days / 7 AS weeks FROM (SELECT id, until - day AS days FROM spans) s ORDER BY id`,
      `SELECT SUM(until - day) / COUNT(*) AS mean, (MAX(until) - MIN(day)) / 7 AS spread FROM spans`,
      `SELECT id, CAST(day AS TEXT) AS d, span::text AS s, 'for ' || span AS f, CAST(day + INTERVAL '1 day' AS TEXT) AS next, CAST(day + span AS TEXT) AS local_end, CAST(at + span AS TEXT) AS zoned_end, CAST(at AS TEXT) AS at FROM spans ORDER BY id`,
      `SELECT id, TO_JSON(span) AS s, TO_JSON(day + span) AS e, JSON_BUILD_OBJECT('day', day, 'span', span, 'at', at, 'end', day + span) AS o FROM spans ORDER BY id`,
      `SELECT id, CONCAT(day, ' ', span, ' ', at) AS c, FORMAT('%s|%s', day - INTERVAL '6 hours', span) AS f FROM spans ORDER BY id`,
      `SELECT id, CAST(local_end AS TEXT) AS local_end, CAST(zoned_end AS TEXT) AS zoned_end, fixed::text AS fixed, TO_JSON(local_end) AS j FROM stamped ORDER BY id`,
      `SELECT id, CAST(CAST(span AS TEXT) AS INTERVAL) = span AS round_trip FROM spans ORDER BY id`,
      `SELECT id, TO_JSON(s) AS doc FROM (SELECT id, CAST('2026-01-01 05:00' AS TIMESTAMPTZ) AS z, TIMESTAMP '2026-01-01 05:00:00.5' AS t, day FROM spans) s ORDER BY id`,
      `SELECT id, CAST(CAST('2026-01-01' AS TIMESTAMPTZ) AS TEXT) AS z, CAST(TO_TIMESTAMP(0) AS TEXT) AS epoch, 'at ' || (TIMESTAMP '2026-01-01' + INTERVAL '1 hour') AS later FROM spans ORDER BY id`,
    ],
  );
});

it("renders TIMESTAMP and TIMESTAMPTZ columns of a table, an ALTER TABLE and a view", async () => {
  await compareAll(
    [
      "CREATE TABLE stamps (id INTEGER PRIMARY KEY, local_at TIMESTAMP, zoned_at TIMESTAMPTZ, precise TIMESTAMP(6), spelled TIMESTAMP WITHOUT TIME ZONE, zoned_spelled TIMESTAMP(6) WITH TIME ZONE)",
      "INSERT INTO stamps VALUES (1, '2026-01-02 03:04:05.5', '2026-01-02 03:04:05.5', '2026-01-02 03:04:05.125', '1999-12-31 23:59:59', '2026-07-04 12:00:00'), (2, NULL, '2025-06-01 00:00:00', NULL, '0099-01-01 00:00:00', NULL)",
      "ALTER TABLE stamps ADD COLUMN added TIMESTAMP",
      "UPDATE stamps SET added = local_at + INTERVAL '1 day' WHERE id = 1",
      "CREATE VIEW recent AS SELECT id, local_at, zoned_at, added, CAST(zoned_at AS TIMESTAMP) AS cast_local, COALESCE(local_at, zoned_at) AS common FROM stamps",
    ],
    [
      `SELECT id, local_at::text AS l, zoned_at::text AS z, precise::text AS p, spelled::text AS s, zoned_spelled::text AS zs, added::text AS a FROM stamps ORDER BY id`,
      `SELECT id, TO_JSON(local_at) AS l, TO_JSON(zoned_at) AS z, JSON_BUILD_OBJECT('a', added, 's', spelled) AS o, 'at ' || precise AS p FROM stamps ORDER BY id`,
      `SELECT id, cast_local, common, cast_local::text AS c, common::text AS m FROM recent ORDER BY id`,
      `SELECT id, local_at::text AS l, 'z ' || zoned_at AS z, CONCAT(added, '') AS a FROM recent ORDER BY id`,
      `SELECT s.id, r.local_at::text AS l, r.cast_local::text AS c FROM stamps s JOIN recent r ON r.id = s.id ORDER BY s.id`,
    ],
  );
});

it("renders NUMERIC with a declared scale, quotients and exact constants", async () => {
  await compareAll(
    [
      "CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount NUMERIC(10, 2), rate NUMERIC(8, 3))",
      "INSERT INTO ledger VALUES (1, '1.50', '0.100'), (2, 7, 2), (3, '-3.1', '12.3456'), (4, '0.005', '1e2'), (5, NULL, '0')",
      "CREATE TABLE fine (id INTEGER PRIMARY KEY, v NUMERIC(30, 24))",
      "INSERT INTO fine VALUES (1, 0), (2, 1), (3, 1)",
    ],
    [
      "SELECT id, amount, rate FROM ledger ORDER BY id",
      "SELECT SUM(amount) AS total, MIN(amount) AS low, MAX(rate) AS high FROM ledger",
      "SELECT COALESCE(amount, CAST(0 AS NUMERIC(10, 2))) AS amount FROM ledger WHERE id = 1",
      "SELECT CAST(amount AS NUMERIC(12, 4)) AS wide FROM ledger WHERE id = 1",
      // 24 digits of the quotient, not a shorter one with zeros after it.
      "SELECT AVG(v) AS mean FROM fine",
      "SELECT SUM(v) AS total FROM fine",
      "SELECT id, AVG(v) OVER () AS mean FROM fine ORDER BY id",
      // The scale of a quotient (select_div_scale), above and below one, and its rounding.
      "SELECT CAST(2 AS NUMERIC) / 3 AS q",
      "SELECT CAST(1 AS NUMERIC) / 6 AS q",
      "SELECT CAST(1 AS NUMERIC) / 30000 AS q",
      "SELECT CAST(1 AS NUMERIC) / 300000 AS q",
      "SELECT CAST(200000000 AS NUMERIC) / 3 AS q",
      "SELECT CAST(20000 AS NUMERIC) / 3 AS q",
      "SELECT CAST(5 AS NUMERIC) / 0.0003 AS q",
      "SELECT CAST(-2 AS NUMERIC) / 3 AS q",
      "SELECT CAST(0.00005 AS NUMERIC) / 3 AS q",
      // A decimal constant keeps the digits it was written with; so does an integer beyond int8.
      "SELECT 1.000000000000000000000000 / 3 AS q",
      "SELECT -1.000000000000000000000000 / 6 AS q",
      "SELECT 1000000000000000000000000000000000000000 / 3 AS q",
      "SELECT 123456789.123456789123456789 * 2 AS q",
      "SELECT 0.30000000000000000000000004 - 0.2 AS q",
      "SELECT amount + 0.000000000000000000000001 AS q FROM ledger WHERE id = 1",
      "SELECT rate * 1.000000000000000000000001 AS q FROM ledger WHERE id = 3",
      "SELECT 1e400 AS q",
      "SELECT 1.000000000000000001e3 AS q",
    ],
  );
});

it("keeps ROUND and the other NUMERIC functions exact wherever they stand", async () => {
  await compareAll(
    [
      "CREATE TABLE o (id INTEGER PRIMARY KEY, total DOUBLE PRECISION)",
      "INSERT INTO o VALUES (1, 101.314), (2, 50.5)",
      "CREATE TABLE n (id INTEGER PRIMARY KEY, m NUMERIC(10, 2), g INTEGER)",
      "INSERT INTO n VALUES (1, '1.25', 1), (2, '2.35', 1), (3, '-3.45', 2), (4, NULL, 2), (5, '12345.67', 3), (6, '7', 3)",
    ],
    [
      "SELECT round(avg(total)::numeric, 2) AS a FROM o",
      "SELECT round(sum(total)::numeric, 2) AS a FROM o",
      "SELECT id, round(total::numeric, 1) AS a FROM o ORDER BY id",
      "SELECT id, ROUND(m, 1) AS r, ROUND(m) AS r0, ROUND(m, 3) AS r3, ROUND(m, -1) AS rn FROM n ORDER BY id",
      "SELECT ROUND(SUM(m), 1) AS r, SUM(ROUND(m, 1)) AS s1, SUM(ROUND(m, 3)) AS s3 FROM n",
      "SELECT id, COALESCE(ROUND(m, 1), 0) AS r FROM n ORDER BY id",
      "SELECT ROUND(m, 1) AS k, COUNT(*) AS c FROM n GROUP BY ROUND(m, 1) ORDER BY k",
      "SELECT ROUND(m, 1) AS k FROM n GROUP BY ROUND(m, 1) HAVING ROUND(m, 1) > 2 ORDER BY k",
      "SELECT t.r, COUNT(*) AS c FROM (SELECT ROUND(m, 1) AS r FROM n) t GROUP BY t.r ORDER BY t.r",
      "SELECT id, ROW_NUMBER() OVER (ORDER BY ROUND(m, 1)) AS rn FROM n ORDER BY id",
      "SELECT id, ROUND(m, 1) AS r FROM n ORDER BY ROUND(m, 1) DESC NULLS LAST",
      "SELECT id FROM n WHERE ROUND(m, 1) > 2 ORDER BY id",
      "SELECT id, ROUND(m, 1) + 1 AS r FROM n ORDER BY id",
      "SELECT id, ROUND(CAST(m AS NUMERIC(10, 3)), 2) AS r FROM n ORDER BY id",
      "SELECT ROUND(CAST(2.5 AS NUMERIC)) AS up, ROUND(CAST(-2.5 AS NUMERIC)) AS down",
      // Without id 6, whose 7.0 and 7.00 are peers in either order.
      "SELECT ROUND(m, 1) AS r FROM n WHERE id <> 6 UNION ALL SELECT ROUND(m, 2) FROM n WHERE id <> 6 ORDER BY r",
      "SELECT id, TRUNC(m, 1) AS t, TRUNC(m) AS t0, TRUNC(m, 3) AS t3, TRUNC(m, -1) AS tn FROM n ORDER BY id",
      "SELECT id, ABS(m) AS a, FLOOR(m) AS f, CEIL(m) AS c, CEILING(m) AS c2 FROM n ORDER BY id",
      "SELECT id, MOD(m, 2) AS md, SIGN(m) AS s, -m AS neg FROM n ORDER BY id",
      "SELECT SUM(ABS(m)) AS a, MIN(FLOOR(m)) AS f, MAX(CEIL(m)) AS c FROM n",
      "SELECT id, COALESCE(m, 0) AS r, CASE WHEN m IS NULL THEN 0 ELSE m END AS c FROM n ORDER BY id",
      "SELECT id, GREATEST(m, 2) AS g, LEAST(m, 2) AS l FROM n ORDER BY id",
      "SELECT COALESCE(SUM(m), 0) AS s FROM n WHERE id > 100",
    ],
  );
});
