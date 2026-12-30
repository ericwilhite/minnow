/**
 * Each set of ROLLUP, CUBE and GROUPING SETS groups the same rows: those that FROM and WHERE give
 * (PostgreSQL's documentation, "GROUPING SETS, CUBE, and ROLLUP"). So a condition with a subquery
 * counts for every set, wherever it stands and whatever reads the groups. The result's columns have
 * the names of the select list, also a name that stands there twice. PGlite is the oracle.
 * (Volatile functions: grouping-set-rows-pglite.test.ts.)
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import {
  GROUPING_SET_SUBQUERY_CONDITIONS,
  GROUPING_SET_SUBQUERY_PLACES,
  GROUPING_SET_SUBQUERY_REACH,
  GROUPING_SET_SUBQUERY_READERS,
} from "../../testing/reach/testing-sql.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

type Reached = (typeof GROUPING_SET_SUBQUERY_REACH)[number];
type Condition = (typeof GROUPING_SET_SUBQUERY_CONDITIONS)[number];
type Place = (typeof GROUPING_SET_SUBQUERY_PLACES)[number];

const STATEMENTS = 250;
const SETUP = [
  "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, k INTEGER)",
  "CREATE TABLE u (id INTEGER PRIMARY KEY, n INTEGER, k INTEGER)",
  "INSERT INTO t VALUES (1, 1, 2), (2, 2, 3), (3, 2, 1), (4, 3, NULL), (5, 3, 3), (6, NULL, 2), (7, 4, 1)",
  "INSERT INTO u VALUES (1, 1, 1), (2, 2, 1), (3, 3, 2), (4, 1, 3), (5, NULL, 3), (6, 2, 6)",
];
/** Conditions on a row of `x`. */
const CONDITIONS: Readonly<Record<Condition, string>> = {
  "a count": "(SELECT count(*) FROM u a WHERE a.n <= x.n) > 2",
  "a maximum by key": "(SELECT max(a.n) FROM u a WHERE a.id = x.id) > 1",
  "a scalar of no outer row": "x.n > (SELECT min(a.n) FROM u a)",
  EXISTS: "EXISTS (SELECT 1 FROM u a WHERE a.n < x.n AND a.k < x.id)",
  "NOT EXISTS": "NOT EXISTS (SELECT 1 FROM u a WHERE a.n = x.n AND a.k = x.k)",
  IN: "x.k IN (SELECT a.k FROM u a WHERE a.id <> x.id)",
  "NOT IN": "x.id NOT IN (SELECT a.id FROM u a WHERE a.n = x.n)",
  ANY: "x.n > ANY (SELECT a.n FROM u a WHERE a.id >= x.id)",
  ALL: "x.n >= ALL (SELECT a.n FROM u a WHERE a.k = x.k AND a.n > 0)",
  "a subquery beside an OR": "((SELECT count(*) FROM u a WHERE a.n <= x.n) > 4 OR x.k = 3)",
  "a subquery in a CASE":
    "CASE WHEN x.k > 1 THEN (SELECT count(*) FROM u a WHERE a.n < x.n) ELSE 0 END > 0",
  "a subquery in a subquery":
    "EXISTS (SELECT 1 FROM u a WHERE a.n >= x.n AND (SELECT count(*) FROM t b WHERE b.k = a.k AND b.id > x.id) > 0)",
};
/** FROM and WHERE, with the rows of `x` that a condition keeps. */
const PLACES: Readonly<Record<Place, (condition: string) => string>> = {
  "in WHERE": (condition) => `t x WHERE ${condition}`,
  "in WHERE over a join": (condition) => `t x JOIN u y ON y.k = x.k WHERE ${condition}`,
  "in the ON of an inner join": (condition) => `u y JOIN t x ON y.id >= x.id AND ${condition}`,
  "in the ON of an outer join": (condition) => `t x LEFT JOIN u y ON y.id = x.id AND ${condition}`,
  "in WHERE beside a full join": (condition) => `t x FULL JOIN u y ON y.k = x.k WHERE ${condition}`,
  "in a derived table": (condition) => `(SELECT x.* FROM t x WHERE ${condition}) x`,
  "in a view": () => "kept x",
  "in a CTE": () => "c x",
  "in a LATERAL subquery": (condition) =>
    `t x, LATERAL (SELECT max(y.id) AS id FROM u y WHERE y.k = x.k AND ${condition}) y`,
  "over an inner join with two conditions": () => "t x JOIN u y ON y.id = x.id AND y.n = x.n",
  "over an inner join that uses two columns": () => "t x JOIN u y USING (id, n)",
};
/** Where the condition is not part of the query. */
const NO_CONDITION: ReadonlySet<Place> = new Set<Place>([
  "over an inner join with two conditions",
  "over an inner join that uses two columns",
]);
const SETS = [
  "ROLLUP (x.n)",
  "ROLLUP (x.n, x.k)",
  "CUBE (x.n, x.k)",
  "GROUPING SETS ((), (x.n))",
  "GROUPING SETS ((x.n), (x.k), ())",
  "GROUPING SETS ((x.k), (x.k), (x.n, x.k))",
];
/** How the select list names its three items. */
const NAMES = {
  apart: ["AS a", "AS b", "AS c"],
  "one repeated output name": ["AS a", "AS a", "AS a"],
  "names of the functions": ["", "", ""],
} as const;
const HAVING = {
  "": undefined,
  "HAVING count(*) > 1": "HAVING",
  "HAVING x.n IS NULL": "HAVING",
  "HAVING count(*) > (SELECT min(z.id) FROM u z)": "HAVING with a subquery",
} as const;

const statements = fc.record({
  condition: fc.constantFrom(...GROUPING_SET_SUBQUERY_CONDITIONS),
  second: fc.option(fc.constantFrom(...GROUPING_SET_SUBQUERY_CONDITIONS), { freq: 2 }),
  place: fc.constantFrom(...GROUPING_SET_SUBQUERY_PLACES),
  reader: fc.constantFrom(...GROUPING_SET_SUBQUERY_READERS),
  sets: fc.constantFrom(...SETS),
  third: fc.constantFrom(
    "sum(x.id)",
    "GROUPING(x.n)",
    "count(*) FILTER (WHERE x.id > 2)",
    "count(DISTINCT x.k)",
    "sum(count(*)) OVER ()",
    "(SELECT max(z.id) FROM u z)",
    "COALESCE(x.n, -1)",
  ),
  having: fc.constantFrom(...(Object.keys(HAVING) as Array<keyof typeof HAVING>)),
  names: fc.constantFrom(...(Object.keys(NAMES) as Array<keyof typeof NAMES>)),
  distinct: fc.boolean(),
  limit: fc.option(fc.integer({ min: 1, max: 5 }), { freq: 2 }),
});

const text = (rows: ReadonlyArray<readonly unknown[]>): string[] =>
  rows
    .map((row) => JSON.stringify(row.map((value) => (value === null ? null : Number(value)))))
    .sort();

it.each(seedsFor("next-grouping-set-subqueries", [0x9b01, 0x9b02]))(
  "leaves the same rows out of every set, as PostgreSQL does (seed %i)",
  async (seed) => {
    const reach = createReach<Reached>(
      "grouping sets with subqueries",
      GROUPING_SET_SUBQUERY_REACH,
    );
    const pg = new PGlite();
    const owner = await publicOwner({ capBytes: 2 ** 30 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const both = async (sql: string): Promise<void> => {
      await pg.exec(sql);
      await db.execute(sql);
    };
    const expected = async (sql: string): Promise<string[]> =>
      text((await pg.query<unknown[]>(sql, [], { rowMode: "array" })).rows);
    const actual = async (sql: string): Promise<string[]> => text((await db.execute(sql)).tuples());
    const sameNames = async (sql: string): Promise<void> => {
      const { fields } = await pg.query(sql);
      const { columns } = await db.execute(sql);
      expect(
        columns.map(({ name }) => name),
        sql,
      ).toEqual(fields.map(({ name }) => name));
    };
    const live = async (sql: string): Promise<string[]> => {
      const store = db.liveQuery<Record<string, unknown>>(sql);
      const stop = store.subscribe(() => undefined);
      try {
        await vi.waitFor(() => expect(store.getSnapshot().status, sql).toBe("ready"), {
          timeout: 30_000,
          interval: 2,
        });
        return text(store.getSnapshot().rows.map(({ a, b, c }) => [a, b, c]));
      } finally {
        stop();
        await store.close();
      }
    };
    try {
      for (const sql of SETUP) await both(sql);
      const property = fc.asyncProperty(statements, async (drawn) => {
        reach.beginHistory();
        const { place, reader, sets, third, having } = drawn;
        const kinds = new Set([drawn.condition, drawn.second ?? drawn.condition]);
        const condition = [...kinds].map((kind) => CONDITIONS[kind]).join(" AND ");
        const kept = `SELECT x.* FROM t x WHERE ${condition}`;
        if (place === "in a view") await both(`CREATE VIEW kept AS ${kept}`);
        const cte = place === "in a CTE" ? `WITH c AS (${kept}) ` : "";
        // Only a whole order says which rows a LIMIT keeps.
        const order = drawn.limit === null ? "" : `ORDER BY 1, 2, 3 LIMIT ${String(drawn.limit)}`;
        // The other readers name the columns.
        const names =
          reader === "a query" || reader === "a set operation" ? drawn.names : ("apart" as const);
        const [a, b, c] = NAMES[names];
        const groups = `SELECT ${drawn.distinct ? "DISTINCT " : ""}x.n ${a}, count(*) ${b}, ${third} ${c} FROM ${PLACES[place](condition)} GROUP BY ${sets} ${having} ${order}`;
        try {
          if (reader === "INSERT" || reader === "CREATE TABLE AS") {
            await both("DROP TABLE IF EXISTS made");
            if (reader === "INSERT") {
              await both("CREATE TABLE made (a INTEGER, b INTEGER, c INTEGER)");
              await both(`INSERT INTO made ${cte}${groups}`);
            } else await both(`CREATE TABLE made AS ${cte}${groups}`);
            const read = "SELECT a, b, c FROM made";
            expect(await actual(read), `${reader} ${cte}${groups}`).toEqual(await expected(read));
          } else {
            const sql = `${cte}${
              {
                "a query": groups,
                "a live query": groups,
                "a set operation": `(${groups}) UNION ALL SELECT x.k, 0, 0 FROM t x WHERE ${condition}`,
                "a derived table with a filter": `SELECT q.a, q.b, q.c FROM (${groups}) q WHERE q.a IS NULL OR q.a = 3`,
                "an IN": `SELECT o.id, o.n, o.k FROM t o WHERE o.id IN (SELECT q.b FROM (${groups}) q)`,
              }[reader]
            }`;
            expect(await (reader === "a live query" ? live : actual)(sql), sql).toEqual(
              await expected(sql),
            );
            await sameNames(sql);
          }
        } finally {
          if (place === "in a view") await both("DROP VIEW kept");
        }
        const rows = await expected("SELECT x.id FROM t x");
        for (const kind of NO_CONDITION.has(place) ? [] : kinds)
          if (
            (await expected(`SELECT x.id FROM t x WHERE ${CONDITIONS[kind]}`)).length < rows.length
          )
            reach.reach(kind);
        reach.reach(place);
        reach.reach(reader);
        if (names !== "apart") reach.reach(names);
        if (kinds.size > 1 && !NO_CONDITION.has(place)) reach.reach("two conditions");
        if (drawn.distinct) reach.reach("DISTINCT");
        if (order !== "") reach.reach("ORDER BY and LIMIT");
        const havingState = HAVING[having];
        if (havingState !== undefined) reach.reach(havingState);
        if (third.includes("FILTER")) reach.reach("FILTER");
        if (third.includes("DISTINCT")) reach.reach("a DISTINCT aggregate");
        if (third.includes("OVER")) reach.reach("a window");
        if (third.startsWith("(SELECT")) reach.reach("a scalar subquery in the SELECT list");
      });
      await fc.assert(property, { seed, numRuns: STATEMENTS });
      reach.assertReached();
    } finally {
      await db.close();
      await owner.close();
      await pg.close();
    }
  },
  120_000,
);
