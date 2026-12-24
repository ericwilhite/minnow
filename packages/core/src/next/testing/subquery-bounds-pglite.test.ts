/**
 * LIMIT, OFFSET and FETCH FIRST of a subquery, for every test that reads one, against PostgreSQL.
 *
 * Law (PostgreSQL documentation, SELECT, "LIMIT Clause", and 9.24 "Subquery Expressions"): a bound
 * cuts the rows of the query it is written in, before the test reads them. `LIMIT 0` and an OFFSET
 * past the last row leave none, `LIMIT NULL` and `OFFSET NULL` leave all. So `EXISTS` of a query
 * with `LIMIT 0` is false, whatever its select list and ORDER BY say.
 *
 * Every combination runs; there is nothing to draw. A bound that is a parameter in a LATERAL query
 * that groups, combines or makes rows is refused (0A000), and nothing else is.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const SETUP = [
  "CREATE TABLE p (id INT PRIMARY KEY, a INT, k INT)",
  "INSERT INTO p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4),(5,50,1),(6,60,NULL),(7,NULL,5)",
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

/** Queries of one column whose rows are known once they are ordered by it. */
const BODIES = [
  "SELECT 2 FROM q",
  "SELECT q.id FROM q",
  "SELECT q.k FROM q WHERE q.k = p.k",
  "SELECT 2 FROM q WHERE q.k = p.k",
  "SELECT q.id FROM q WHERE q.id > p.k",
  "SELECT p.k FROM q",
  "SELECT DISTINCT q.k FROM q WHERE q.id >= p.id",
  "SELECT count(*)::int FROM q",
  "SELECT count(*)::int FROM q WHERE q.k = p.k",
  "SELECT q.k FROM q GROUP BY q.k",
  "SELECT max(q.id) FROM q WHERE q.id <> p.id GROUP BY q.k",
  "SELECT q.id FROM q UNION SELECT p.k",
  "VALUES (1), (2), (5)",
  "VALUES (p.k), (2)",
] as const;

/** Not yet with a parameter as the bound of a LATERAL query (engine/optimizer.ts). */
const NO_PARAMETER_IN_LATERAL: ReadonlySet<string> = new Set<(typeof BODIES)[number]>([
  "SELECT DISTINCT q.k FROM q WHERE q.id >= p.id",
  "SELECT count(*)::int FROM q WHERE q.k = p.k",
  "SELECT max(q.id) FROM q WHERE q.id <> p.id GROUP BY q.k",
  "SELECT q.id FROM q UNION SELECT p.k",
  "VALUES (p.k), (2)",
]);

type Bound = readonly [text: string, parameters?: ReadonlyArray<number | null>];
const BOUNDS: readonly Bound[] = [
  ["LIMIT 0"],
  ["LIMIT 1"],
  ["LIMIT 2 OFFSET 1"],
  ["LIMIT 1 OFFSET 100"],
  ["LIMIT NULL"],
  ["LIMIT ALL"],
  ["OFFSET 1"],
  ["OFFSET 100"],
  ["OFFSET NULL"],
  ["FETCH FIRST 0 ROWS ONLY"],
  ["OFFSET 1 ROWS FETCH NEXT 1 ROWS ONLY"],
  ["LIMIT $1", [0]],
  ["LIMIT $1", [1]],
  ["LIMIT $1", [null]],
  ["OFFSET $1", [100]],
  ["LIMIT $1 OFFSET $2", [2, 1]],
];

/** What reads the subquery. */
const READERS: ReadonlyArray<readonly [name: string, read: (query: string) => string]> = [
  ["exists", (query) => `SELECT id FROM p WHERE EXISTS (${query})`],
  ["not exists", (query) => `SELECT id FROM p WHERE NOT EXISTS (${query})`],
  ["exists as a value", (query) => `SELECT id, EXISTS (${query}) AS v FROM p`],
  ["in", (query) => `SELECT id FROM p WHERE id IN (${query})`],
  ["not in", (query) => `SELECT id FROM p WHERE id NOT IN (${query})`],
  ["any", (query) => `SELECT id FROM p WHERE id < ANY (${query})`],
  ["all", (query) => `SELECT id FROM p WHERE id <= ALL (${query})`],
  ["scalar", (query) => `SELECT id, (${query}) AS v FROM p`],
  ["from", (query) => `SELECT p.id, x.v FROM p CROSS JOIN LATERAL (${query}) AS x(v)`],
  ["left join", (query) => `SELECT p.id, x.v FROM p LEFT JOIN LATERAL (${query}) AS x(v) ON true`],
];

type Outcome = { readonly rows: readonly string[] } | { readonly state: string };
const texts = (rows: ReadonlyArray<readonly unknown[]>): string[] =>
  rows
    .map((row) =>
      JSON.stringify(row.map((value) => (value === null ? null : String(value as number)))),
    )
    .sort();
async function attempt(run: () => Promise<Outcome>): Promise<Outcome> {
  try {
    return await run();
  } catch (error) {
    const { code, sqlState } = error as { code?: string; sqlState?: string };
    const state = sqlState ?? code;
    if (state === undefined) throw error;
    return { state };
  }
}

it.each(READERS)(
  "cuts the rows that %s reads",
  async (_, read) => {
    const wrong: string[] = [];
    let compared = 0;
    for (const body of BODIES)
      for (const [bound, parameters = []] of BOUNDS) {
        const sql = read(`${body} ORDER BY 1 ${bound}`);
        const unsupported =
          sql.includes("LATERAL") && parameters.length > 0 && NO_PARAMETER_IN_LATERAL.has(body);
        const expected = unsupported
          ? { state: "0A000" }
          : await attempt(async () => {
              const options = { rowMode: "array" } as const;
              const { rows } = await pg.query<unknown[]>(sql, [...parameters], options);
              return { rows: texts(rows) };
            });
        const actual = await attempt(async () => {
          const result = await core.execute(sql, parameters);
          if (!("batches" in result)) throw new Error("no rows");
          return { rows: texts(oracleRows(result).map((row) => Object.values(row))) };
        });
        compared += 1;
        if (JSON.stringify(actual) !== JSON.stringify(expected))
          wrong.push(
            `${sql} ${JSON.stringify(parameters)}: ${JSON.stringify(actual)} not ${JSON.stringify(expected)}`,
          );
      }
    expect(wrong).toEqual([]);
    expect(compared).toBe(BODIES.length * BOUNDS.length);
  },
  120_000,
);
