/**
 * HAVING without GROUP BY, and one name for two sources of a FROM, against PostgreSQL (PGlite).
 *
 * Law:
 * - "The presence of HAVING turns a query into a grouped query even if there is no GROUP BY
 *   clause … a single group", so it gives one row when the condition holds, over an empty table
 *   too, and none when it does not
 *   (https://www.postgresql.org/docs/current/sql-select.html#SQL-HAVING).
 * - A column outside an aggregate is then ungrouped (42803). Two sources of one FROM may not
 *   have the same name (42712).
 *
 * Every condition over every FROM is run alone and inside every kind of outer query. Each
 * statement has one fault at most, so its SQLSTATE does not depend on the order of the checks.
 *
 * Limits: `GROUP BY ()`, the same query written out, is not supported.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const CONDITIONS = [
  "true",
  "false",
  "NULL",
  "1 = 1",
  "(SELECT count(*) FROM e) = 0",
  "EXISTS (SELECT 1 FROM t WHERE id = 1)",
  "EXISTS (SELECT 1 FROM e)",
  "count(*) > 2",
];
const FROMS = [
  "FROM t",
  "FROM e",
  "FROM t WHERE k > 100",
  "FROM t a JOIN t b ON a.k = b.k",
  "FROM (SELECT * FROM t) d",
  "",
];
/** Outer queries around `q`, which returns `a`. */
const OUTER: Record<string, (q: string) => string> = {
  alone: (q) => q,
  "an EXISTS value": (q) => `SELECT EXISTS (${q}) AS b`,
  EXISTS: (q) => `SELECT id FROM t WHERE EXISTS (${q})`,
  "NOT EXISTS": (q) => `SELECT id FROM t WHERE NOT EXISTS (${q})`,
  IN: (q) => `SELECT id FROM t WHERE k IN (${q})`,
  "NOT IN": (q) => `SELECT id FROM t WHERE id NOT IN (${q})`,
  "a scalar subquery": (q) => `SELECT id, (${q}) AS v FROM t`,
  "a filtered derived table": (q) => `SELECT a FROM (${q}) z WHERE a > 0`,
  "a counted derived table": (q) => `SELECT count(*) AS n FROM (${q}) z`,
  "a LEFT JOIN": (q) => `SELECT t.id, z.a FROM t LEFT JOIN (${q}) z ON z.a = t.k`,
  "a LATERAL": (q) => `SELECT t.id, z.a FROM t CROSS JOIN LATERAL (${q}) z`,
  "a LEFT JOIN LATERAL": (q) => `SELECT t.id, z.a FROM t LEFT JOIN LATERAL (${q}) z ON true`,
  "a UNION ALL": (q) => `${q} UNION ALL SELECT 7`,
  "a WITH query read twice": (q) => `WITH c AS (${q}) SELECT c.a, d.a AS b FROM c, c d`,
};
/** Conditions and columns of the outer row, and what only the single group may not read. */
const OTHERS = [
  ...["LEFT JOIN LATERAL", "CROSS JOIN LATERAL"].flatMap((join) =>
    ["SELECT t.k AS a FROM e HAVING t.k > 1", "SELECT 1 AS a HAVING t.id > 1"].map(
      (q) => `SELECT t.id, z.a FROM t ${join} (${q}) z${join.startsWith("LEFT") ? " ON true" : ""}`,
    ),
  ),
  "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t u WHERE u.k = t.k HAVING t.id > 1)",
  "SELECT id, (SELECT t.k FROM e HAVING t.k > 1) AS v FROM t",
  "SELECT t.id, z.a FROM t CROSS JOIN LATERAL (SELECT (SELECT max(u.id) FROM t u WHERE u.k = t.k) AS a FROM e HAVING true) z",
  "SELECT DISTINCT 1 AS a FROM t HAVING true",
  "SELECT row_number() OVER () AS a FROM t HAVING true",
  "SELECT 1 AS a FROM t HAVING true LIMIT 1 OFFSET 1",
  "SELECT count(*) AS n, 1 AS a FROM t HAVING true",
  "SELECT (SELECT 5) AS a FROM t HAVING true",
];
const REFUSED: Record<string, readonly string[]> = {
  "42803": [
    "SELECT k FROM t HAVING k > 1",
    "SELECT 1 AS a FROM t HAVING k > 1",
    "SELECT k FROM t HAVING true",
    "SELECT * FROM t HAVING true",
    "SELECT k + 1 AS a FROM t HAVING true",
    "SELECT id FROM t HAVING count(*) > 1",
    "SELECT 1 AS a FROM t HAVING true ORDER BY k",
    "SELECT 1 AS a FROM t HAVING EXISTS (SELECT 1 FROM e WHERE e.k = t.k)",
  ],
  "42703": ["SELECT 1 AS a FROM t HAVING nope > 1", "SELECT nope FROM t HAVING true"],
  "42712": [
    "SELECT 1 AS a FROM t, t",
    "SELECT 1 AS a FROM t x, e x",
    "SELECT 1 AS a FROM t x JOIN e x ON true",
    'SELECT 1 AS a FROM t "X y" LEFT JOIN e "X y" ON true',
    "SELECT 1 AS a FROM t x CROSS JOIN LATERAL (SELECT 1) x",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM e, e)",
  ],
};

const bag = (rows: ReadonlyArray<Record<string, unknown>>) =>
  rows
    .map((row) =>
      JSON.stringify(Object.values(row), (_, value: unknown) =>
        typeof value === "bigint" ? Number(value) : value,
      ),
    )
    .sort();

const stateOf = async (work: Promise<unknown>): Promise<string> =>
  work.then(
    () => "answered",
    (error: unknown) => {
      const { code, sqlState } = error as { code?: string; sqlState?: string };
      return sqlState ?? code ?? String(error);
    },
  );

describe("HAVING without GROUP BY against PGlite", () => {
  let pg: PGlite, core: StorageCore;
  beforeAll(async () => {
    pg = new PGlite();
    core = await new StorageCore().open();
    for (const sql of [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER)",
      "CREATE TABLE e (id INTEGER PRIMARY KEY, k INTEGER)",
      "INSERT INTO t VALUES (1, 1), (2, 2), (3, 2), (4, NULL)",
    ]) {
      await pg.exec(sql);
      await core.execute(sql);
    }
  }, 60_000);
  afterAll(async () => {
    await core.close();
    await pg.close();
  });
  const same = async (sql: string) => {
    const expected = await pg.query<Record<string, unknown>>(sql);
    const result = await core.execute(sql);
    if (!("batches" in result)) throw new Error("Expected rows");
    expect(bag(oracleRows(result)), sql).toEqual(bag(expected.rows));
  };

  it.each(Object.entries(OUTER))("gives one row or none: %s", async (_, outer) => {
    for (const from of FROMS)
      for (const condition of CONDITIONS)
        await same(outer(`SELECT 1 AS a ${from} HAVING ${condition}`));
  });

  it("reads the outer row, and everything else a single group may", async () => {
    for (const sql of OTHERS) await same(sql);
  });

  it.each(Object.entries(REFUSED))("refuses with %s as PostgreSQL does", async (state, list) => {
    for (const sql of list) {
      expect(await stateOf(pg.query(sql)), `PostgreSQL: ${sql}`).toBe(state);
      expect(await stateOf(core.execute(sql)), sql).toBe(state);
    }
  });
});
