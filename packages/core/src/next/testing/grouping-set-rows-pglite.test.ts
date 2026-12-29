/**
 * The sets of ROLLUP, CUBE and GROUPING SETS group the same rows (PostgreSQL's documentation,
 * "GROUPING SETS, CUBE, and ROLLUP"), so a volatile function is computed once for each row and not
 * once for each set. The numbers of a sequence say which rows a set grouped, and what the sequence
 * gives next says how many were computed. PGlite is the oracle. (Conditions with subqueries:
 * grouping-set-subqueries-pglite.test.ts.)
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import {
  GROUPING_SET_ROW_REACH,
  GROUPING_SET_ROW_READERS,
  GROUPING_SET_ROW_SOURCES,
} from "../../testing/reach/testing-sql.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

type Reached = (typeof GROUPING_SET_ROW_REACH)[number];
type Source = (typeof GROUPING_SET_ROW_SOURCES)[number];

const STATEMENTS = 300;
const SETUP = [
  "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, k INTEGER)",
  "CREATE TABLE u (id INTEGER PRIMARY KEY, n INTEGER, k INTEGER)",
  "INSERT INTO t SELECT i, i % 4, CASE WHEN i % 7 > 0 THEN i % 3 END FROM generate_series(1, 23) x(i)",
  "INSERT INTO u SELECT i, i % 5, i % 2 FROM generate_series(1, 11) x(i)",
];
/** The rows of `t` in the order of their keys, which the sequence numbers. */
const ORDERED = "SELECT * FROM t ORDER BY id";
const NUMBERED = `SELECT o.*, nextval('s') AS v FROM (${ORDERED}) o`;
/** FROM and WHERE, with the rows `x`, and the text of a value `v` that belongs to a row. */
const SOURCES: Readonly<Record<Source, { readonly from: string; readonly v: string }>> = {
  "a column of a derived table": { from: `(${NUMBERED}) x`, v: "x.v" },
  WHERE: { from: `(${ORDERED}) x WHERE nextval('s') % 3 > 0`, v: "x.id" },
  "WHERE of a derived table": {
    from: `(SELECT o.* FROM (${ORDERED}) o WHERE nextval('s') % 3 > 0) x`,
    v: "x.id",
  },
  "a view": { from: "numbered x", v: "x.v" },
  "a set operation": {
    from: `(${NUMBERED} UNION ALL SELECT id, n, k, 0 FROM u) x`,
    v: "x.v",
  },
  "a derived table in a join": {
    from: `(${NUMBERED}) x JOIN u y ON y.id = x.id AND y.k <= x.n`,
    v: "x.v",
  },
  "a derived table in a join that uses a column": {
    from: `(${NUMBERED}) x JOIN u y USING (id)`,
    v: "x.v + id",
  },
  "WHERE over a join": {
    from: "t x JOIN u y ON y.id = x.id WHERE nextval('s') > 0",
    v: "x.id",
  },
  "a derived table beside a LATERAL subquery": {
    from: `(${NUMBERED}) x, LATERAL (SELECT max(y.id) AS m FROM u y WHERE y.n = x.n) y`,
    v: "x.v + y.m",
  },
  "a key": { from: `(${ORDERED}) x`, v: "x.id" },
  "a subquery in WHERE": {
    from: `t x WHERE x.id IN (SELECT o.id FROM (${ORDERED}) o WHERE nextval('s') % 2 = 0)`,
    v: "x.id",
  },
  "a CTE": { from: "c x", v: "x.v" },
};
const SETS = [
  "ROLLUP (x.n)",
  "ROLLUP (x.n, x.k)",
  "CUBE (x.n, x.k)",
  "GROUPING SETS ((), (x.n))",
  "GROUPING SETS ((x.n), (x.k), ())",
  "GROUPING SETS ((x.n), (x.n), ())",
  "GROUPING SETS ((x.n, x.k), (x.n))",
];
/** `$v` is the value of a row. */
const VALUES: Readonly<Record<string, Reached | undefined>> = {
  "sum($v)": undefined,
  "max($v) - min($v)": undefined,
  "count(DISTINCT $v)": undefined,
  "sum($v) + GROUPING(x.n)": "GROUPING",
  "sum(sum($v)) OVER ()": "a window",
  "sum($v + (SELECT max(z.k) FROM u z WHERE z.id <= x.id))":
    "a subquery in an aggregate that reads the row",
  "sum($v) + (SELECT count(*) FROM u z WHERE z.n = x.n)": "a subquery that reads a key",
  "(array_agg(x.id ORDER BY $v DESC))[1]": "an aggregate with an ORDER BY",
};

const statements = fc.record({
  source: fc.constantFrom(...GROUPING_SET_ROW_SOURCES),
  reader: fc.constantFrom(...GROUPING_SET_ROW_READERS),
  sets: fc.constantFrom(...SETS),
  value: fc.constantFrom(...Object.keys(VALUES)),
  having: fc.constantFrom("", "", "HAVING count(*) > 2", "HAVING x.n IS NULL OR count(*) > 1"),
  distinct: fc.boolean(),
  limit: fc.option(fc.integer({ min: 1, max: 5 }), { freq: 3 }),
});

const text = (rows: ReadonlyArray<readonly unknown[]>): string[] =>
  rows
    .map((row) => JSON.stringify(row.map((value) => (value === null ? null : Number(value)))))
    .sort();

const pg = new PGlite();
let db: MinnowDatabaseClient;
let close: () => Promise<void>;
const both = async (sql: string): Promise<void> => {
  await pg.exec(sql);
  await db.execute(sql);
};
const expected = async (sql: string): Promise<string[]> =>
  text((await pg.query<unknown[]>(sql, [], { rowMode: "array" })).rows);
const actual = async (sql: string): Promise<string[]> => text((await db.execute(sql)).tuples());

beforeAll(async () => {
  const owner = await publicOwner({ capBytes: 2 ** 30 });
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  close = () => owner.close();
  for (const sql of SETUP) await both(sql);
}, 60_000);
afterAll(async () => {
  await db.close();
  await close();
  await pg.close();
});

it.each(seedsFor("next-grouping-set-rows", [0x9c01, 0x9c02]))(
  "computes a volatile function once for each row of all the sets, as PostgreSQL does (seed %i)",
  async (seed) => {
    const reach = createReach<Reached>("grouping sets of volatile rows", GROUPING_SET_ROW_REACH);
    const property = fc.asyncProperty(statements, async (drawn) => {
      const { source, reader } = drawn;
      // A subquery cannot read a key that a set leaves out, nor one of all the groups together.
      const readsKey = VALUES[drawn.value] === "a subquery that reads a key";
      const sets = readsKey ? "GROUPING SETS ((x.n, x.k), (x.n))" : drawn.sets;
      const having = readsKey ? "" : drawn.having;
      const distinct = drawn.distinct && !readsKey;
      reach.beginHistory();
      const { from, v } = SOURCES[source];
      const key = source === "a key" ? "nextval('s') % 3" : "x.k";
      const grouped = source === "a key" ? sets.replaceAll("x.k", key) : sets;
      const value = drawn.value.replaceAll("$v", v);
      const cte = source === "a CTE" ? `WITH c AS (${NUMBERED}) ` : "";
      // Only a whole order says which rows a LIMIT keeps.
      const order = drawn.limit === null ? "" : `ORDER BY 1, 2, 3 LIMIT ${String(drawn.limit)}`;
      const groups = `${cte}SELECT ${distinct ? "DISTINCT " : ""}x.n AS a, count(*) AS b, ${value} AS c FROM ${from} GROUP BY ${grouped} ${having} ${order}`;
      // A new sequence, so a failure that shrinks starts from the same numbers.
      await both("DROP VIEW IF EXISTS numbered");
      await both("DROP SEQUENCE IF EXISTS s");
      await both("CREATE SEQUENCE s");
      if (source === "a view") await both(`CREATE VIEW numbered AS ${NUMBERED}`);
      const read = "SELECT a, b, c FROM made";
      if (reader === "INSERT") {
        await both("CREATE TABLE made (a INTEGER, b INTEGER, c INTEGER)");
        await both(`INSERT INTO made ${groups}`);
      } else if (reader === "CREATE TABLE AS") await both(`CREATE TABLE made AS ${groups}`);
      else if (reader === "a view of the groups") await both(`CREATE VIEW made AS ${groups}`);
      const sql = {
        "a query": groups,
        "a derived table with a filter": `SELECT q.a, q.b, q.c FROM (${groups}) q WHERE q.a IS NULL OR q.a > 1`,
        "a join with itself": `WITH q AS (${groups}) SELECT q.a, q.b, r.c FROM q JOIN q r ON r.b = q.b`,
        "an IN": `SELECT o.id, o.n, o.k FROM t o WHERE o.id IN (SELECT q.b FROM (${groups}) q)`,
        INSERT: read,
        "CREATE TABLE AS": read,
        "a view of the groups": read,
      }[reader];
      try {
        expect(await actual(sql), `${reader}: ${groups}`).toEqual(await expected(sql));
        const next = "SELECT nextval('s')";
        expect(await actual(next), `the sequence after ${reader}: ${groups}`).toEqual(
          await expected(next),
        );
      } finally {
        if (reader === "a view of the groups") await both("DROP VIEW IF EXISTS made");
        else if (sql === read) await both("DROP TABLE IF EXISTS made");
      }
      reach.reach(source);
      reach.reach(reader);
      if (having !== "") reach.reach("HAVING");
      if (order !== "") reach.reach("ORDER BY and LIMIT");
      if (distinct) reach.reach("DISTINCT");
      if (sets.includes("(x.n), (x.n)")) reach.reach("one repeated set");
      const kind = VALUES[drawn.value];
      if (kind !== undefined) reach.reach(kind);
    });
    await fc.assert(property, { seed, numRuns: STATEMENTS });
    reach.assertReached();
  },
  120_000,
);

// PostgreSQL may sort the rows again for a set, and then computes what an aggregate reads again.
it.each([
  ["WHERE", "t x WHERE random() < 0.5", "count(*)"],
  ["a derived table", "(SELECT n, random() AS r FROM t) x", "round(sum(x.r)::numeric, 9)"],
  ["ON", "t x JOIN u y ON y.id = x.id AND random() < 0.5", "count(*)"],
  ["an aggregated value", "t x", "round(sum(random())::numeric, 9)"],
  ["FILTER", "t x", "count(*) FILTER (WHERE random() < 0.5)"],
])("the total of random rows is the sum of the groups: %s", async (_, from, value) => {
  for (let run = 0; run < 5; run++) {
    const groups = `SELECT GROUPING(x.n) AS total, ${value} AS c FROM ${from} GROUP BY ROLLUP (x.n)`;
    const [row] = await actual(
      `SELECT sum(CASE WHEN q.total = 1 THEN q.c ELSE -q.c END) FROM (${groups}) q`,
    );
    const [difference = 1] = JSON.parse(row ?? "[]") as number[];
    expect(Math.abs(difference), groups).toBeLessThan(1e-6);
  }
});
