/**
 * A subquery in the ON of a join, for every kind of source it joins, against PostgreSQL.
 *
 * Law (PostgreSQL documentation, 7.2.1.1 "Joined Tables"): ON takes any condition, as WHERE does. An
 * inner join keeps the pairs for which it is true; a left join also keeps, once, each left row that
 * has none.
 *
 * Every combination runs, and none is refused; there is nothing to draw.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const SETUP = [
  "CREATE TABLE p (id INT PRIMARY KEY, a INT, k INT)",
  "INSERT INTO p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4),(5,50,1),(6,60,NULL),(7,NULL,5)",
  "CREATE TABLE e (id INT PRIMARY KEY, k INT, v INT)",
  "INSERT INTO e VALUES (1,1,5),(2,1,15),(3,2,25),(4,0,99),(5,NULL,35),(6,3,NULL),(7,2,25)",
  "CREATE TABLE q (id INT PRIMARY KEY, k INT)",
  "INSERT INTO q VALUES (1,1),(2,2),(3,2),(4,NULL)",
];

let pg: PGlite;
let core: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  core = await new StorageCore().open();
  // Every operator reserves its working memory first.
  Object.defineProperty(core.harness, "governor", { value: new Governor(2 ** 32) });
  for (const sql of SETUP) {
    await pg.exec(sql);
    await core.execute(sql);
  }
}, 60_000);
afterAll(async () => {
  await core.close();
  await pg.close();
});

/** What is joined to `p`, as `s (v)`. */
const SOURCES = [
  "(SELECT v FROM e) s",
  "(SELECT 2 AS v) s",
  "LATERAL (SELECT 2 AS v) s",
  "LATERAL (SELECT p.k AS v) s",
  "LATERAL (SELECT v FROM e WHERE e.k = p.k) s",
  "LATERAL (SELECT v FROM e WHERE e.k < p.k) s",
  "LATERAL (SELECT v FROM e WHERE e.k = p.k ORDER BY v LIMIT 1) s",
  "LATERAL (SELECT count(*)::int AS v FROM e WHERE e.k = p.k) s",
  "LATERAL (SELECT DISTINCT k + p.id AS v FROM e WHERE e.k = p.k) s",
] as const;

const CONDITIONS = [
  "EXISTS (SELECT 1 FROM q)",
  "EXISTS (SELECT p.k)",
  "NOT EXISTS (SELECT 1 FROM q WHERE q.k = 9)",
  "EXISTS (SELECT 1 FROM q WHERE q.k = p.k)",
  "NOT EXISTS (SELECT 1 FROM q WHERE q.k = p.k)",
  "EXISTS (SELECT 1 FROM q WHERE q.k = s.v)",
  "p.k IN (SELECT k FROM q)",
  "p.k NOT IN (SELECT k FROM q WHERE k > 1)",
  "s.v IN (SELECT v FROM e WHERE v < 20)",
  "p.k = ANY (SELECT k FROM q)",
  "p.id <= ALL (SELECT id + 1 FROM q)",
  "p.k = (SELECT max(k) FROM q)",
  "p.k >= (SELECT max(k) FROM q WHERE q.id = p.id)",
  "p.id < 4 AND EXISTS (SELECT 1 FROM q WHERE q.k = p.k)",
  "p.id = 1 OR EXISTS (SELECT 1 FROM q WHERE q.k = p.k)",
  "p.id = 3 OR p.k IN (SELECT k FROM q)",
  "NOT (p.id = 1 OR EXISTS (SELECT 1 FROM q WHERE q.k = p.k))",
  "CASE WHEN EXISTS (SELECT 1 FROM q WHERE q.k = p.k) THEN p.id < 3 ELSE p.id > 5 END",
] as const;

const JOINS: ReadonlyArray<(source: string, condition: string) => string> = [
  (source, condition) => `SELECT p.id, s.v FROM p JOIN ${source} ON ${condition}`,
  (source, condition) => `SELECT p.id, s.v FROM p LEFT JOIN ${source} ON ${condition}`,
  (source, condition) =>
    `SELECT p.id, s.v, r.k FROM p JOIN ${source} ON ${condition} JOIN q r ON r.id = p.id`,
  (source, condition) =>
    `SELECT p.id, s.v, r.k FROM p JOIN q r ON r.id = p.id JOIN ${source} ON ${condition}`,
];

type Outcome = { readonly rows: readonly string[] } | { readonly state: string };
async function attempt(run: () => Promise<ReadonlyArray<readonly unknown[]>>): Promise<Outcome> {
  try {
    const rows = await run();
    return {
      rows: rows
        .map((row) => JSON.stringify(row.map((v) => (v === null ? null : String(v as number)))))
        .sort(),
    };
  } catch (error) {
    const { code, sqlState } = error as { code?: string; sqlState?: string };
    const state = sqlState ?? code;
    if (state === undefined) throw error;
    return { state };
  }
}

for (const join of JOINS)
  it(
    join("s", "…"),
    async () => {
      const wrong: string[] = [];
      let compared = 0;
      for (const source of SOURCES)
        for (const condition of CONDITIONS) {
          const sql = join(source, condition);
          const expected = await attempt(
            async () => (await pg.query<unknown[]>(sql, [], { rowMode: "array" })).rows,
          );
          const actual = await attempt(async () => {
            const result = await core.execute(sql);
            if (!("batches" in result)) throw new Error("no rows");
            return oracleRows(result).map((row) => Object.values(row));
          });
          compared += "rows" in expected ? 1 : 0;
          if (JSON.stringify(actual) !== JSON.stringify(expected))
            wrong.push(`${sql}: ${JSON.stringify(actual)} not ${JSON.stringify(expected)}`);
        }
      expect(wrong).toEqual([]);
      expect(compared).toBe(SOURCES.length * CONDITIONS.length);
    },
    60_000,
  );
