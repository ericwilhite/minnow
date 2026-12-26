/**
 * ROLLUP, CUBE and GROUPING SETS make one set of groups. Windows, DISTINCT, DISTINCT ON, HAVING
 * and ORDER BY all read that whole set, where a key that a set leaves out is NULL, and GROUPING
 * says so. PostgreSQL's documentation, "GROUPING SETS, CUBE, and ROLLUP" and "Window Function
 * Processing"; PGlite is the oracle.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const SETUP = [
  "CREATE TABLE t (id INTEGER PRIMARY KEY, region TEXT, b BOOLEAN, a INTEGER)",
  `INSERT INTO t VALUES (1, 'west', TRUE, 10), (2, 'west', FALSE, 20), (3, 'east', NULL, 5),
    (4, NULL, TRUE, 7), (5, 'east', TRUE, 5), (6, NULL, NULL, NULL)`,
  "CREATE TABLE o (id INTEGER PRIMARY KEY, tag TEXT)",
  "INSERT INTO o VALUES (1, 'p'), (2, 'q'), (3, 'p'), (4, 'p')",
  "CREATE TABLE none (id INTEGER PRIMARY KEY, region TEXT, b BOOLEAN, a INTEGER)",
];
const SOURCES = ["t", "t JOIN o USING (id)", "(SELECT * FROM t WHERE id < 6) q", "none"];
const GROUPS = [
  "region",
  "region, b",
  "ROLLUP (region)",
  "CUBE (region, b)",
  "GROUPING SETS ((region), (b), ())",
  "GROUPING SETS ((region, b), (region, b), (region))",
  "ROLLUP (region, COALESCE(b, FALSE))",
];
const SELECTS = [
  "region, COUNT(*) AS n",
  "region, SUM(COUNT(*)) OVER () AS s",
  "region, RANK() OVER (PARTITION BY GROUPING(region) ORDER BY SUM(a) DESC) AS r",
  "SUM(a) AS s, SUM(SUM(a)) OVER (PARTITION BY region) AS w, COUNT(*) OVER () AS n",
  "COALESCE(region, 'all') || COUNT(*)::text AS x",
  "CASE WHEN region IS NULL THEN COUNT(*) ELSE -1 END AS c",
  "region, GROUPING(region) AS g, GROUPING(region) + 1 AS h",
  "DISTINCT region",
  "DISTINCT COUNT(*) AS n",
  "DISTINCT region, ROW_NUMBER() OVER (ORDER BY COUNT(*), SUM(a), region, GROUPING(region)) > 2 AS w",
  "DISTINCT ON (region, GROUPING(region)) region, GROUPING(region) AS g",
  "region, id",
];
const HAVING = [
  "",
  "HAVING region = 'west'",
  "HAVING region IS NULL",
  "HAVING GROUPING(region) = 1",
  "HAVING COUNT(*) > 1 OR region = 'east'",
  "HAVING SUM(a) > 10",
  "HAVING a > 1",
  "HAVING region IN (SELECT region FROM t WHERE a > 5)",
];
const ORDERS = ["", "ORDER BY region, GROUPING(region)", "ORDER BY 1 LIMIT 100"];

let pg: PGlite, db: MinnowDatabase;
beforeAll(async () => {
  pg = new PGlite();
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const sql of SETUP) {
    await pg.exec(sql);
    await db.execute(sql);
  }
}, 60_000);
afterAll(async () => {
  await db.close();
  await pg.close();
});

/** The rows as text, sorted: these queries leave the order of equal rows open. */
const sorted = (rows: ReadonlyArray<readonly unknown[]>): string[] =>
  rows
    .map((row) =>
      JSON.stringify(
        row.map((value) => (value === null ? null : String(value as string | number))),
      ),
    )
    .sort();

async function outcome(run: () => Promise<ReadonlyArray<readonly unknown[]>>): Promise<unknown> {
  try {
    return sorted(await run());
  } catch (error) {
    const { code, sqlState } = error as { code?: string; sqlState?: string };
    return sqlState ?? code ?? String(error);
  }
}
const postgres = (sql: string) =>
  outcome(async () => (await pg.query<unknown[]>(sql, [], { rowMode: "array" })).rows);
const minnow = (sql: string) => outcome(async () => (await db.execute(sql)).tuples());

it("reads every group of a query with grouping sets as PostgreSQL does", async () => {
  const seen = { rows: 0, "no rows": 0, "42803": 0, "42P10": 0 };
  const wrong: string[] = [];
  let count = 0;
  for (const source of SOURCES)
    for (const group of GROUPS)
      for (const select of SELECTS)
        for (const having of HAVING) {
          // Each ORDER BY meets every value of the other lists, not every combination of them. A
          // query with two errors may report either, so the ungrouped HAVING goes without one.
          const order = having === "HAVING a > 1" ? "" : (ORDERS[count++ % ORDERS.length] ?? "");
          const sql = `SELECT ${select} FROM ${source} GROUP BY ${group} ${having} ${order}`;
          const expected = await postgres(sql);
          const actual = await minnow(sql);
          if (JSON.stringify(actual) !== JSON.stringify(expected))
            wrong.push(
              `${sql}\n  PostgreSQL ${JSON.stringify(expected)}\n  Minnow ${JSON.stringify(actual)}`,
            );
          const kind = Array.isArray(expected)
            ? expected.length === 0
              ? "no rows"
              : "rows"
            : String(expected);
          seen[kind as keyof typeof seen]++;
        }
  expect(wrong.length, wrong.slice(0, 20).join("\n")).toBe(0);
  for (const [kind, count] of Object.entries(seen)) expect(count, kind).toBeGreaterThan(50);
}, 240_000);

it("keeps the order that ORDER BY gives the groups", async () => {
  for (const sql of [
    "SELECT region, b, RANK() OVER (ORDER BY COUNT(*) DESC) AS r FROM t GROUP BY CUBE (region, b) ORDER BY GROUPING(region, b), region, b",
    "SELECT DISTINCT region, SUM(a) AS s FROM t GROUP BY ROLLUP (region) ORDER BY s DESC NULLS LAST, region LIMIT 2 OFFSET 1",
    "SELECT region FROM t GROUP BY ROLLUP (region) HAVING region IS NOT NULL ORDER BY SUM(a) DESC",
    "SELECT region, COUNT(*) FROM t GROUP BY region ORDER BY GROUPING(region), region DESC",
    "SELECT region, SUM(a) FROM t GROUP BY ROLLUP (region) ORDER BY RANK() OVER (ORDER BY SUM(a)), region",
  ]) {
    const { rows } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
    expect(
      (await db.execute(sql)).tuples().map((row) => row.map(String)),
      sql,
    ).toEqual(rows.map((row) => row.map(String)));
  }
});

it("refuses GROUPING of what the query does not group by", async () => {
  for (const sql of [
    "SELECT GROUPING(region) FROM t",
    "SELECT GROUPING(a) FROM t GROUP BY region",
    "SELECT GROUPING(a) FROM t GROUP BY ROLLUP (region)",
    "SELECT region FROM t GROUP BY ROLLUP (region) HAVING GROUPING(a) = 0",
  ]) {
    expect(await postgres(sql), sql).toBe("42803");
    expect(await minnow(sql), sql).toBe("42803");
  }
});
