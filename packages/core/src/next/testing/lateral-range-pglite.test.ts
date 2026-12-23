/**
 * LATERAL subqueries correlated by more than equalities (engine/lateral-probes.ts) against
 * PostgreSQL: as-of joins, top rows, groups, aggregates, DISTINCT and set operations per outer
 * row. PostgreSQL's rows and SQLSTATEs are the authority.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it } from "vitest";
import { createReach, LATERAL_RANGE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { observeRangeJoins } from "../exec/join-range.js";
import type { LoweringContext } from "../lower/lowerer.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

/** Plans with the tables' statistics, as an open database does. */
class PlannedCore extends StorageCore {
  override context(): LoweringContext {
    return {
      ...super.context(),
      statistics: { table: (id) => this.harness.path.statistics(id) },
    };
  }
}

let pg: PGlite;
let core: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  await pg.exec("SET TIME ZONE 'UTC'");
}, 60_000);
afterEach(async () => {
  observeRangeJoins(null);
  await core.close();
});
afterAll(async () => {
  await pg.close();
});

async function both(sql: string): Promise<void> {
  await pg.exec(sql);
  await core.execute(sql);
}

/** Rows as sorted text, `1.0` and `1.00` apart: the statements leave their order open. */
const texts = (rows: ReadonlyArray<Record<string, unknown>>) =>
  rows
    .map((row) =>
      JSON.stringify(
        Object.values(row).map((v) => (v === null ? null : String(v as number | string))),
      ),
    )
    .sort();

async function outcome(query: () => Promise<string[]>): Promise<string[] | string> {
  try {
    return await query();
  } catch (error) {
    const { code, sqlState } = error as { code?: string; sqlState?: string };
    const state = sqlState ?? code;
    if (state === undefined) throw error;
    return state;
  }
}

const inMinnow = (sql: string, params: readonly number[] = []) =>
  outcome(async () => {
    const result = await core.execute(sql, params);
    if (!("batches" in result)) throw new Error("Expected rows");
    return texts(oracleRows(result));
  });
const inPostgres = (sql: string, params: readonly number[] = []) =>
  outcome(async () => texts((await pg.query<Record<string, unknown>>(sql, [...params])).rows));

async function matches(sql: string, params: readonly number[] = []): Promise<string[] | string> {
  const expected = await inPostgres(sql, params);
  expect(await inMinnow(sql, params), sql).toEqual(expected);
  return expected;
}

/** The outer table `t`, the inner table `q` and a third, `w`: small domains, so values repeat. */
async function load(seed: number): Promise<void> {
  for (const table of ["t", "q", "w"]) await pg.exec(`DROP TABLE IF EXISTS ${table}`);
  const nullable = (value: fc.Arbitrary<string>, weight = 9) =>
    fc.oneof({ weight, arbitrary: value }, { weight: 1, arbitrary: fc.constant("NULL") });
  const row = fc.tuple(
    nullable(fc.integer({ min: 0, max: 4 }).map(String)),
    nullable(fc.integer({ min: 0, max: 30 }).map(String)),
    nullable(
      fc
        .tuple(fc.integer({ min: 0, max: 6 }), fc.constantFrom("", ".0", ".00", ".5"))
        .map(([n, tail]) => `${String(n)}${tail}`),
    ),
    nullable(fc.constantFrom("0", "'-0'", "1.5", "-2", "7")),
  );
  for (const [at, [table, rows]] of (
    [
      ["t", 30],
      ["q", 120],
      ["w", 12],
    ] as const
  ).entries()) {
    await both(
      `CREATE TABLE ${table} (id INT PRIMARY KEY, k INT, at INT, n NUMERIC, f DOUBLE PRECISION)`,
    );
    const values = fc
      .sample(row, { seed: seed + at, numRuns: rows })
      .map((cells, id) => `(${[String(id + 1), ...cells].join(", ")})`);
    await both(`INSERT INTO ${table} VALUES ${values.join(", ")}`);
  }
}

/** How the subquery reads the outer row `o`: a condition over an inner source, and its reach. */
const CONDITIONS = {
  range: (q: string, cmp: string) => `${q}.at ${cmp} o.at`,
  "range and equality": (q: string, cmp: string) => `${q}.k = o.k AND ${q}.at ${cmp} o.at`,
  inequality: (q: string, cmp: string) => `${q}.k <> o.k AND ${q}.n ${cmp} o.n`,
  "computed bound": (q: string, cmp: string) => `${q}.at ${cmp} o.at + 3 AND ${q}.f <= o.f * 2`,
  "either of two": (q: string, cmp: string) => `(${q}.k = o.k OR ${q}.at ${cmp} o.at - 9)`,
  "outer condition alone": (q: string, cmp: string) =>
    `${q}.at ${cmp} 20 AND o.at > 8 AND ${q}.k = 2`,
} as const;
type Condition = keyof typeof CONDITIONS;

interface Pick {
  readonly direction: string;
  readonly rows: number;
}
/** The subquery's shape: columns `a` and `b` from the inner rows that meet `on`. */
const BODIES = {
  limit: (on, { direction, rows }) =>
    `SELECT q.id AS a, q.at AS b FROM q WHERE ${on("q")} ORDER BY q.at ${direction}, q.id LIMIT ${String(rows)}`,
  "limit with offset": (on, { direction, rows }) =>
    `SELECT q.id AS a, q.n AS b FROM q WHERE ${on("q")} ORDER BY q.at ${direction}, q.id LIMIT ${String(rows)} OFFSET 2`,
  "group by": (on) =>
    `SELECT q.k AS a, count(*) + sum(q.id) AS b FROM q WHERE ${on("q")} GROUP BY q.k`,
  "group by with having": (on, { rows }) =>
    `SELECT q.k AS a, max(q.at) AS b FROM q WHERE ${on("q")} GROUP BY q.k HAVING count(*) > ${String(rows)}`,
  aggregate: (on) => `SELECT count(*) AS a, max(q.at) AS b FROM q WHERE ${on("q")}`,
  "aggregate with having": (on, { rows }) =>
    `SELECT count(q.at) AS a, min(q.at) AS b FROM q WHERE ${on("q")} HAVING count(*) <> ${String(rows)}`,
  distinct: (on) => `SELECT DISTINCT q.k AS a, q.at % 3 AS b FROM q WHERE ${on("q")}`,
  "distinct on": (on, { direction }) =>
    `SELECT DISTINCT ON (q.k) q.k AS a, q.id AS b FROM q WHERE ${on("q")} ORDER BY q.k, q.at ${direction}, q.id`,
  union: (on) =>
    `SELECT q.k AS a, q.at AS b FROM q WHERE ${on("q")} UNION SELECT w.k, w.at FROM w WHERE ${on("w")}`,
  "union all": (on, { rows }) =>
    `(SELECT q.k AS a, q.at AS b FROM q WHERE ${on("q")} ORDER BY q.at, q.id LIMIT ${String(rows)}) UNION ALL SELECT w.k, w.at FROM w WHERE ${on("w")}`,
  "limit inside an aggregate": (on, { direction, rows }) =>
    `SELECT count(*) AS a, sum(s.id) AS b FROM (SELECT q.id FROM q WHERE ${on("q")} ORDER BY q.at ${direction}, q.id LIMIT ${String(rows)}) s`,
  "window function": (on, { rows }) =>
    `SELECT s.a, s.b FROM (SELECT q.id AS a, row_number() OVER (PARTITION BY q.k ORDER BY q.at, q.id) AS b FROM q WHERE ${on("q")}) s WHERE s.b <= ${String(rows)}`,
  "joined sources": (on, { rows }) =>
    `SELECT q.id AS a, w.id AS b FROM q JOIN w ON w.k = q.k WHERE ${on("q")} ORDER BY q.at, q.id, w.id LIMIT ${String(rows)}`,
  "value of the outer row": (on, { rows }) =>
    `SELECT o.n::text || '/' || q.id AS a, o.f::text AS b FROM q WHERE ${on("q")} ORDER BY q.at, q.id LIMIT ${String(rows)}`,
} satisfies Record<string, (on: (source: string) => string, pick: Pick) => string>;
type Body = keyof typeof BODIES;

const JOINS = {
  "LEFT JOIN": (from: string, sub: string) => `${from} LEFT JOIN LATERAL (${sub}) x ON true`,
  "CROSS JOIN": (from: string, sub: string) => `${from} CROSS JOIN LATERAL (${sub}) x`,
  comma: (from: string, sub: string) => `${from}, LATERAL (${sub}) x`,
  "JOIN with a condition": (from: string, sub: string) =>
    `${from} JOIN LATERAL (${sub}) x ON x.a::text > o.id::text`,
  "LEFT JOIN with a condition": (from: string, sub: string) =>
    `${from} LEFT JOIN LATERAL (${sub}) x ON x.b IS NOT NULL AND o.id % 2 = 0`,
} as const;
type Join = keyof typeof JOINS;

const OUTERS = {
  "": "t o",
  "computed outer columns":
    "(SELECT id, k + 1 - 1 AS k, at + 0 AS at, n * 1.0 AS n, f / 1 AS f FROM t) o",
  "outer join below": "t o LEFT JOIN w z ON z.k = o.k AND z.id < 6",
  "outer subquery":
    "(SELECT id, k, at, n, f FROM t WHERE id % 3 <> 0 UNION ALL SELECT id, k, at, n, f FROM w) o",
} as const;

/** Another LATERAL source `y` with a column `c`, and what comes before it in FROM. */
const SECONDS = {
  "": null,
  "a second LATERAL reading the first": (from) =>
    `${from} LEFT JOIN LATERAL (SELECT q.id AS c FROM q WHERE q.at::text >= x.b::text AND q.id > o.id ORDER BY q.id LIMIT 1) y ON true`,
  "a LATERAL aggregate after a comma": (from) =>
    `${from}, LATERAL (SELECT max(r.id) AS c FROM q r WHERE r.k = o.k AND r.at >= o.at) y`,
  "a plain LATERAL after a comma": (from) =>
    `${from}, LATERAL (SELECT r.id AS c FROM w r WHERE r.at > o.at) y`,
  "an equality LATERAL after a comma": (from) =>
    `${from}, LATERAL (SELECT count(r.at) AS c FROM q r WHERE r.k = o.k) y`,
  "a LATERAL aggregate reading the first": (from) =>
    `${from} CROSS JOIN LATERAL (SELECT sum(6 / (o.id - r.id)) AS c FROM w r WHERE r.id < o.id AND r.at >= x.b::text::numeric) y`,
} satisfies Record<string, ((from: string) => string) | null>;

const keysOf = <T extends object>(value: T) => Object.keys(value) as Array<keyof T & string>;

it.each(seedsFor("next-lateral-range", [0x7c01, 0x7c02]))(
  "matches PostgreSQL's rows for each outer row (seed %i)",
  async (seed) => {
    const reach = createReach<string>("lateral ranges", LATERAL_RANGE_REACH);
    core = await new StorageCore().open();
    await load(seed);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom<Body>(...keysOf(BODIES)),
        fc.constantFrom<Join>(...keysOf(JOINS)),
        fc.constantFrom<Condition>(...keysOf(CONDITIONS)),
        fc.constantFrom("<", "<=", ">", ">="),
        fc.record({
          direction: fc.constantFrom("ASC", "DESC", "DESC NULLS LAST"),
          rows: fc.integer({ min: 1, max: 4 }),
        }),
        fc.constantFrom(...keysOf(OUTERS)),
        fc.boolean(),
        fc.oneof(
          { weight: 1, arbitrary: fc.constant("" as const) },
          { weight: 1, arbitrary: fc.constantFrom(...keysOf(SECONDS)) },
        ),
        fc.boolean(),
        async (body, join, condition, cmp, pick, outer, filter, second, before) => {
          reach.beginHistory();
          const on = (source: string) => CONDITIONS[condition](source, cmp);
          const another = SECONDS[second];
          // The other source may come first, where the subquery does not have to read it.
          const first = before && another !== null && !another("").includes("x.");
          const sub = BODIES[body](on, pick);
          const from =
            another === null
              ? JOINS[join](OUTERS[outer], sub)
              : first
                ? JOINS[join](another(OUTERS[outer]), sub)
                : another(JOINS[join](OUTERS[outer], sub));
          const sql = `SELECT o.id, x.a, x.b${another === null ? "" : ", y.c"} FROM ${from}${filter ? " WHERE o.id % 4 <> 1" : ""}`;
          const ends = { kept: false };
          observeRangeJoins((event, range) => {
            if (event === "exact" && range.nearest !== null) ends.kept = true;
          });
          const rows = await matches(sql);
          observeRangeJoins(null);
          reach.reach(body);
          reach.reach(join);
          reach.reach(condition);
          if (outer !== "") reach.reach(outer);
          if (filter) reach.reach("outer filter");
          if (second !== "" && typeof rows !== "string") reach.reach(second);
          if (first && typeof rows !== "string") reach.reach("the other LATERAL first");
          if (ends.kept) reach.reach("nearest rows only");
          if (rows.length > 0) reach.reach("rows");
          if (join === "LEFT JOIN" && another === null && typeof rows !== "string") {
            if (rows.some((row) => row.endsWith(",null,null]")))
              reach.reach("no inner row for an outer row");
          }
          // `t` repeats its few values, and holds each NUMERIC and zero in several spellings.
          if (outer === "" && !filter) reach.reach("equal outer rows");
          if (body === "value of the outer row" && rows.length > 5)
            reach.reach("equal outer values written differently");
        },
      ),
      { seed, numRuns: 300 },
    );
    reach.assertReached();
  },
  240_000,
);

it("keeps each outer row's own spelling of equal values", async () => {
  core = await new StorageCore().open();
  for (const table of ["v", "q"]) await pg.exec(`DROP TABLE IF EXISTS ${table}`);
  await both(
    "CREATE TABLE v (id INT PRIMARY KEY, n NUMERIC, f DOUBLE PRECISION, i INTERVAL, j JSON, b JSONB, s TEXT)",
  );
  await both(
    `INSERT INTO v VALUES (1, 1.0, 0, '1 month', '{"a": 1}', '{"a": 1.0}', 'x'), (2, 1.00, '-0', '30 days', '{"a":1}', '{"a": 1.00}', 'x'), (3, NULL, NULL, NULL, NULL, NULL, NULL), (4, 1, 0, '720 hours', '{"a": 1}', '[1]', 'y')`,
  );
  await both("CREATE TABLE q (id INT PRIMARY KEY, at INT)");
  await both("INSERT INTO q VALUES (1, 0), (2, 2), (3, 5)");
  for (const value of ["n", "f", "i", "j", "b", "s"]) {
    const text = `o.${value}::text`;
    for (const sub of [
      `SELECT ${text} AS x FROM q WHERE q.at > o.id ORDER BY q.at LIMIT 1`,
      `SELECT ${text} AS x, count(*) AS c FROM q WHERE q.at > o.id GROUP BY 1`,
      `SELECT ${text} AS x, count(*) AS c FROM q WHERE q.at > o.id GROUP BY q.at % 2`,
      `SELECT max(q.at) AS m, ${text} AS x FROM q WHERE q.at > o.id`,
      `SELECT DISTINCT ${text} AS x FROM q WHERE q.at <> o.id`,
      `SELECT s.x FROM (SELECT ${text} AS x FROM q WHERE q.at > 1 UNION SELECT 'z') s`,
      `SELECT o.${value} AS x, o.${value} IS NULL AS e FROM q WHERE q.at <> 7 LIMIT 1`,
    ]) {
      const list = sub.includes("AS e") ? "x.x::text, x.e" : "x.*";
      await matches(`SELECT o.id, ${list} FROM v o, LATERAL (${sub}) x`);
      // The value alone identifies the outer row.
      await matches(
        `SELECT ${list} FROM v o, LATERAL (${sub.replaceAll("o.id", "3")}) x WHERE o.id < 3`,
      );
    }
  }
  // The type of a column the FROM clause computes.
  await matches(
    "SELECT o.id, x.x FROM (SELECT id, n * 1.0 AS n, id + 0.50 AS m, n > 0 AS b FROM v) o, LATERAL (SELECT o.n::text || o.m || o.b AS x FROM q WHERE q.at > o.m ORDER BY q.at LIMIT 1) x",
  );
}, 120_000);

it("raises PostgreSQL's errors, and none for rows PostgreSQL does not read", async () => {
  core = await new StorageCore().open();
  await load(7);
  for (const sql of [
    // An aggregate of an outer column belongs to a query that has no place for it.
    "SELECT o.id, x.v FROM t o, LATERAL (SELECT max(o.at) AS v FROM q) x",
    "SELECT o.id, x.v FROM t o, LATERAL (SELECT q.at AS v, count(*) FROM q WHERE q.at < o.at) x",
    // Division by zero in rows of the outer row, in none of them, and beside the correlation.
    "SELECT o.id, x.v FROM t o, LATERAL (SELECT max(1 / q.at) AS v FROM q WHERE q.at <= o.at) x",
    "SELECT o.id, x.v FROM t o, LATERAL (SELECT max(1 / (q.at - 31)) AS v FROM q WHERE q.at <= o.at) x",
    "SELECT o.id, x.v FROM t o, LATERAL (SELECT count(*) AS v FROM q WHERE q.at > o.at + 100 AND 1 / q.at > 0) x",
    "SELECT o.id, x.v FROM t o, LATERAL (SELECT count(*) AS v FROM q WHERE q.at <= o.at AND 1 / o.at >= 0) x",
    "SELECT o.id, x.v FROM t o, LATERAL (SELECT 1 / (o.at - o.at) AS v FROM q WHERE q.at > o.at + 100 LIMIT 1) x",
    "SELECT o.id, x.v FROM t o, LATERAL (SELECT 1 / (o.at - o.at) AS v FROM q WHERE q.at < o.at LIMIT 1) x",
    // LIMIT 0 reads no row, whatever its rows would raise.
    "SELECT o.id, x.v FROM t o LEFT JOIN LATERAL (SELECT 1 / (o.at - o.at) AS v FROM q WHERE q.at < o.at LIMIT 0) x ON true",
    "SELECT o.id, x.v FROM t o LEFT JOIN LATERAL (SELECT 1 / (o.at - o.at) AS v FROM q WHERE q.at < o.at ORDER BY 1 LIMIT 0) x ON true",
    // A subquery of two rows.
    "SELECT o.id, x.v FROM t o, LATERAL (SELECT (SELECT w.id FROM w WHERE w.id < o.id) AS v FROM q WHERE q.at < o.at LIMIT 1) x",
    // Names.
    "SELECT o.id, x.v FROM t o, LATERAL (SELECT q.id AS v FROM q WHERE q.at < o.nope LIMIT 1) x",
    "SELECT o.id, x.v FROM t o, LATERAL (SELECT q.id AS v FROM q WHERE q.at < zz.at LIMIT 1) x",
    // An outer column without its table.
    "SELECT big, x.v FROM (SELECT id AS big, k AS kk FROM t) o, LATERAL (SELECT q.id AS v FROM q WHERE q.k = kk AND q.at < big ORDER BY q.at DESC, q.id LIMIT 1) x",
  ])
    await matches(sql);
  // A row an earlier source removes, and the same row kept. PostgreSQL may put the second source
  // first; written order is what makes the rows it reads a rule.
  await pg.exec("SET join_collapse_limit = 1");
  try {
    for (const join of ["CROSS JOIN LATERAL", "LEFT JOIN LATERAL"]) {
      const on = join.startsWith("LEFT") ? " ON true" : "";
      const found = await matches(
        `SELECT o.id, y.v FROM t o ${join} (SELECT q.id FROM q WHERE q.at < o.at AND o.id <> 5 ORDER BY q.at, q.id LIMIT 1) x${on} CROSS JOIN LATERAL (SELECT max(q.id / (o.id - 5)) AS v FROM q WHERE q.at <> o.id) y`,
      );
      expect(found === "22012", join).toBe(on !== "");
    }
  } finally {
    await pg.exec("RESET join_collapse_limit");
  }
}, 120_000);

it("takes LIMIT and OFFSET from parameters", async () => {
  core = await new StorageCore().open();
  await load(11);
  const sql = (bounds: string) =>
    `SELECT o.id, x.a FROM t o CROSS JOIN LATERAL (SELECT q.id AS a FROM q WHERE q.k = o.k AND q.at <= o.at ORDER BY q.at DESC, q.id ${bounds}) x`;
  for (const rows of [0, 1, 3, -1]) await matches(sql("LIMIT $1"), [rows]);
  for (const rows of [0, 2, -1]) await matches(sql("OFFSET $1"), [rows]);
  await matches(sql("LIMIT $1 OFFSET $2"), [2, 1]);
}, 60_000);

it("refuses what it cannot compute exactly", async () => {
  core = await new StorageCore().open();
  await load(13);
  // One value per outer row in PostgreSQL; equal outer rows share one here.
  const sub = "SELECT random() AS v FROM q WHERE q.at < o.at LIMIT 1";
  expect(await inMinnow(`SELECT o.id, x.v FROM t o, LATERAL (${sub}) x`), sub).toBe("0A000");
}, 60_000);

it("runs a recursive query to a bound of each outer row", async () => {
  core = await new StorageCore().open();
  await load(13);
  await matches(
    "SELECT o.id, x.v FROM t o, LATERAL (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < o.id) SELECT count(*) AS v FROM r) x",
  );
}, 60_000);

it("reads the nearest rows only", async () => {
  core = await new PlannedCore().open();
  for (const table of ["t", "q"]) await pg.exec(`DROP TABLE IF EXISTS ${table}`);
  await both("CREATE TABLE t (id INT PRIMARY KEY, k INT, at INT)");
  await both("CREATE TABLE q (id INT PRIMARY KEY, k INT, at INT, price INT)");
  await both(
    "INSERT INTO t SELECT g, g % 5, (g * 7919) % 10000 FROM generate_series(1, 1500) AS s(g)",
  );
  await both(
    "INSERT INTO q SELECT g, g % 5, (g * 10473) % 10000, g % 100 FROM generate_series(1, 6000) AS s(g)",
  );
  for (const sub of [
    "SELECT q.price FROM q WHERE q.k = o.k AND q.at <= o.at ORDER BY q.at DESC, q.id LIMIT 1",
    "SELECT q.price FROM q WHERE q.at <= o.at ORDER BY q.at DESC, q.id LIMIT 3",
    "SELECT q.price FROM q WHERE q.k = o.k AND q.at <= o.at ORDER BY q.k, q.at DESC, q.id LIMIT 2",
    "SELECT DISTINCT ON (q.k) q.price FROM q WHERE q.k = o.k AND q.at <= o.at ORDER BY q.k, q.at DESC, q.id",
    "SELECT max(q.at) AS price FROM q WHERE q.k = o.k AND q.at <= o.at",
  ]) {
    let kept = 0;
    observeRangeJoins((event, range) => {
      if (event === "exact" && range.nearest !== null) kept++;
    });
    await matches(`SELECT o.id, x.price FROM t o LEFT JOIN LATERAL (${sub}) x ON true`);
    observeRangeJoins(null);
    expect(kept, sub).toBeGreaterThan(0);
  }
}, 60_000);

it("plans a list of sources in proportion to its length", async () => {
  core = await new StorageCore().open();
  await core.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
  await core.execute("CREATE TABLE q (id INT PRIMARY KEY, at INT, d INT)");
  const nodes = (count: number, sub: string) => {
    const sources = Array.from({ length: count }, (_, at) => `, LATERAL (${sub}) x${String(at)}`);
    const lowered = core.lowerer.lower(`SELECT t.id FROM t${sources.join("")}`, core.context());
    return JSON.stringify(lowered, (_, value: unknown) =>
      typeof value === "bigint" ? String(value) : value,
    ).split('"op":"scan"').length;
  };
  for (const sub of [
    "SELECT q.d FROM q WHERE q.at <= t.id ORDER BY q.at DESC LIMIT 1",
    "SELECT max(q.d) AS d FROM q WHERE q.at <= t.id",
    // One that could fail does not run for a row an earlier source removed, so it repeats those.
    "SELECT 6 / q.d AS d FROM q WHERE q.at <= t.id ORDER BY q.at DESC LIMIT 1",
  ])
    expect(nodes(16, sub), sub).toBeLessThanOrEqual(2.2 * nodes(8, sub));
});

it("shares repeated outer-key distinct subplans across many LATERAL range joins", async () => {
  core = await new StorageCore().open();
  for (const table of ["t", "q"]) await pg.exec(`DROP TABLE IF EXISTS ${table}`);
  await both("CREATE TABLE t (id INT PRIMARY KEY, lim INT)");
  await both("CREATE TABLE q (id INT PRIMARY KEY, v INT)");
  await both("INSERT INTO t SELECT g, (g % 15) * 5 FROM generate_series(1, 30) AS s(g)");
  await both("INSERT INTO t VALUES (31, NULL)");
  await both("INSERT INTO q SELECT g, g FROM generate_series(1, 200) AS s(g)");
  await both("INSERT INTO q VALUES (201, NULL)");
  const count = 8;
  const joins = Array.from(
    { length: count },
    (_, i) =>
      `LEFT JOIN LATERAL (SELECT count(*) AS c${String(i)} FROM q WHERE q.v <= t.lim + ${String(i)}) l${String(i)} ON true`,
  ).join(" ");
  const cols = Array.from({ length: count }, (_, i) => `l${String(i)}.c${String(i)}`).join(", ");
  const sql = `SELECT t.id, ${cols} FROM t ${joins} ORDER BY t.id`;
  const lowered = core.lowerer.lower(sql, core.context());
  expect(lowered.kind === "query" ? (lowered.plan.sharedPlans?.length ?? 0) : 0).toBeGreaterThan(0);
  await matches(sql);
  // Empty inner table stays identical to PostgreSQL.
  await both("DELETE FROM q");
  await matches(sql);
}, 60_000);
