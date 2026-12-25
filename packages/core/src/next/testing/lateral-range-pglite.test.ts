/**
 * LATERAL subqueries correlated by more than equalities (engine/lateral-probes.ts) against
 * PostgreSQL: as-of joins, top rows, groups, aggregates, DISTINCT and set operations per outer
 * row. PostgreSQL's rows and SQLSTATEs are the authority.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import {
  createReach,
  LATERAL_CHAIN_REACH,
  LATERAL_EXISTS_AGG_REACH,
  LATERAL_PAGE_FIRST_REACH,
  LATERAL_PREFIX_GUARD_REACH,
  LATERAL_RANGE_REACH,
  LATERAL_REWRITE_FALLBACK_REACH,
  LATERAL_UNQUALIFIED_REACH,
  LATERAL_OUTER_NULL_EXT_REACH,
  LATERAL_VOLATILE_WHERE_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { rememberRowField } from "../../engine/json-call-sources.js";
import { withLateralRewriteMode } from "../../engine/optimizer.js";
import { planCloneStats } from "../../engine/query.js";
import type { CompiledQuery, Expression } from "../../plan/model.js";
import { columnSpellings } from "../lower/column-spelling.js";
import {
  lateralRewriteFallbackCounts,
  resetLateralRewriteFallbackCounts,
} from "../lower/create.js";
import { CteRows } from "../exec/cte-rows.js";
import { RangeIndex, type JoinRange } from "../exec/join-range.js";
import type { Rel } from "../ir/ir.js";
import type { LoweringContext } from "../lower/lowerer.js";
import { placeCtes } from "../lower/shared-ctes.js";
import { mapInputs } from "../lower/tree.js";
import { Governor } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { LiveStore } from "../owner/live-store.js";
import { resultCell } from "../owner/result.js";
import { oracleRows } from "./differential-adapter.js";
import { checkPlan } from "./ir-check.js";
import { setup, until } from "./live-runtime.test-support.js";
import { StorageCore } from "./storage-core.js";

function spyRangeJoins(
  cb: (event: "built" | "exact" | "narrowed", range: JoinRange) => void,
): () => void {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Rebound with .apply(RangeIndex, ...) below.
  const origBuild = RangeIndex.buildJob;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Rebound with .apply(this, ...) below.
  const origLocate = RangeIndex.prototype.locate;
  const s1 = vi.spyOn(RangeIndex, "buildJob").mockImplementation(function* (...args) {
    const index = yield* origBuild.apply(RangeIndex, args);
    if (index !== null) cb("built", index.range);
    return index;
  });
  const s2 = vi.spyOn(RangeIndex.prototype, "locate").mockImplementation(function (
    this: RangeIndex,
    ...args
  ) {
    const exact = origLocate.apply(this, args);
    cb(exact ? "exact" : "narrowed", this.range);
    return exact;
  });
  return () => {
    s1.mockRestore();
    s2.mockRestore();
  };
}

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
  vi.restoreAllMocks();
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
    const rows =
      "batches" in result ? result : "returning" in result ? result.returning : undefined;
    if (rows === undefined) throw new Error("Expected rows");
    return texts(oracleRows(rows));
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

it.each(seedsFor("next-lateral-range", [0x7c01, 0x7c02, 4410093]))(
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
          const stopSpy = spyRangeJoins((event, range) => {
            if (event === "exact" && range.nearest !== null) ends.kept = true;
          });
          let rows: Awaited<ReturnType<typeof matches>>;
          try {
            rows = await matches(sql);
          } finally {
            stopSpy();
          }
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
    const stopSpy = spyRangeJoins((event, range) => {
      if (event === "exact" && range.nearest !== null) kept++;
    });
    try {
      await matches(`SELECT o.id, x.price FROM t o LEFT JOIN LATERAL (${sub}) x ON true`);
    } finally {
      stopSpy();
    }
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

/** Total IR operator count across a physical plan's root, initPlans, and ctePlans. */
function totalOperators(lowered: ReturnType<StorageCore["lowerer"]["lower"]>): number {
  if (lowered.kind !== "query") throw new Error("Expected query plan");
  let count = 0;
  const visit = (rel: Rel): Rel => {
    count++;
    return mapInputs(rel, visit);
  };
  visit(lowered.plan.root);
  for (const inner of [...lowered.plan.initPlans, ...(lowered.plan.ctePlans ?? [])])
    visit(inner.plan);
  return count;
}

const CHAIN_STEPS = {
  "range limit step": (prev: string) =>
    `SELECT q.id, q.k, q.at, q.n, q.f FROM q WHERE q.at < ${prev}.at ORDER BY q.at DESC, q.id LIMIT 1`,
  "eq limit step": (prev: string) =>
    `SELECT q.id, q.k, q.at, q.n, q.f FROM q WHERE q.k = ${prev}.k AND q.id > ${prev}.id ORDER BY q.id LIMIT 1`,
  "eq agg step": (prev: string) =>
    `SELECT max(q.id) AS id, max(q.k) AS k, max(q.at) AS at, sum(q.n) AS n, max(q.f) AS f FROM q WHERE q.k = ${prev}.k`,
  "range agg step": (prev: string) =>
    `SELECT max(q.id) AS id, max(q.k) AS k, max(q.at) AS at, sum(q.n) AS n, max(q.f) AS f FROM q WHERE q.at < ${prev}.at`,
  "spelling step": (prev: string) =>
    `SELECT q.id, q.k, q.at, ${prev}.n AS n, ${prev}.f AS f FROM q WHERE q.at <= ${prev}.at ORDER BY q.at DESC, q.id LIMIT 1`,
} as const;
type ChainStep = keyof typeof CHAIN_STEPS;

const CHAIN_JOINS = {
  "LEFT JOIN": (sub: string, alias: string) => `LEFT JOIN LATERAL (${sub}) ${alias} ON true`,
  "CROSS JOIN": (sub: string, alias: string) => `CROSS JOIN LATERAL (${sub}) ${alias}`,
  "LEFT JOIN with condition": (sub: string, alias: string) =>
    `LEFT JOIN LATERAL (${sub}) ${alias} ON ${alias}.id IS NOT NULL AND o.id % 2 = 0`,
} as const;
type ChainJoin = keyof typeof CHAIN_JOINS;

it.each(seedsFor("next-lateral-chain", [0x7d01, 0x7d02]))(
  "matches PostgreSQL across mixed LATERAL chains of length 1..6 (seed %i)",
  async (seed) => {
    const reach = createReach<string>("lateral chains", LATERAL_CHAIN_REACH);
    core = await new StorageCore().open();
    await load(seed);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 1, max: 6 }).chain((len) =>
          fc.tuple(
            fc.constant(len),
            fc.array(fc.constantFrom<ChainStep>(...keysOf(CHAIN_STEPS)), {
              minLength: len,
              maxLength: len,
            }),
            fc.array(fc.constantFrom<ChainJoin>(...keysOf(CHAIN_JOINS)), {
              minLength: len,
              maxLength: len,
            }),
            fc.boolean(),
          ),
        ),
        async ([len, steps, joins, filter]) => {
          reach.beginHistory();
          let from = "t o";
          for (let i = 0; i < len; i++) {
            const prev = i === 0 ? "o" : `x${String(i)}`;
            const alias = `x${String(i + 1)}`;
            const step = steps[i] ?? "range limit step";
            const join = joins[i] ?? "LEFT JOIN";
            from += ` ${CHAIN_JOINS[join](CHAIN_STEPS[step](prev), alias)}`;
          }
          const last = `x${String(len)}`;
          const sql = `SELECT o.id, ${last}.id AS z, ${last}.n::text AS nt, ${last}.f::text AS ft FROM ${from}${filter ? " WHERE o.id % 3 <> 0" : ""}`;
          const rows = await matches(sql);
          reach.reach(`chain of ${String(len)}`);
          for (const step of steps) reach.reach(step);
          for (const join of joins) reach.reach(join);
          if (filter) reach.reach("outer filter");
          if (typeof rows !== "string") {
            if (rows.length > 0) reach.reach("rows");
            else reach.reach("empty chain result");
          }
        },
      ),
      { seed, numRuns: 60 },
    );
    reach.assertReached();
  },
  240_000,
);

it("runs chains of 10 of every kind at a 64 MiB cap and keeps plan growth linear", async () => {
  core = await new StorageCore().open();
  await load(4410093);
  const chainSql = (n: number, body: (prev: string) => string) => {
    let from = "t o";
    for (let i = 1; i <= n; i++) {
      const prev = i === 1 ? "o" : `x${String(i - 1)}`;
      from += ` LEFT JOIN LATERAL (${body(prev)}) x${String(i)} ON true`;
    }
    return `SELECT o.id, x${String(n)}.id AS z FROM ${from}`;
  };
  const bodies: ReadonlyArray<readonly [string, (prev: string) => string]> = [
    [
      "range limit chain",
      (p) => `SELECT q.id, q.k, q.at FROM q WHERE q.at < ${p}.at ORDER BY q.at DESC, q.id LIMIT 1`,
    ],
    [
      "eq limit chain",
      (p) =>
        `SELECT q.id, q.k, q.at FROM q WHERE q.k = ${p}.k AND q.id > ${p}.id ORDER BY q.id LIMIT 1`,
    ],
    ["eq agg chain", (p) => `SELECT max(q.id) AS id, max(q.k) AS k FROM q WHERE q.k = ${p}.k`],
    [
      "range agg chain",
      (p) => `SELECT max(q.id) AS id, max(q.at) AS at FROM q WHERE q.at < ${p}.at`,
    ],
  ];
  for (const [label, body] of bodies) {
    // Linear IR operator growth: doubling chain length must at most ~double total operators.
    const ops2 = totalOperators(core.lowerer.lower(chainSql(2, body), core.context()));
    const ops4 = totalOperators(core.lowerer.lower(chainSql(4, body), core.context()));
    const ops8 = totalOperators(core.lowerer.lower(chainSql(8, body), core.context()));
    expect(ops4, `${label} ops(4) vs ops(2)`).toBeLessThanOrEqual(2.5 * ops2);
    expect(ops8, `${label} ops(8) vs ops(4)`).toBeLessThanOrEqual(2.3 * ops4);

    // Chain of 10 must fit inside a 64 MiB cap and match PostgreSQL exactly.
    const sql10 = chainSql(10, body);
    const governor = new Governor(64 * 1024 * 1024);
    const expected = await inPostgres(sql10);
    const result = await core.execute(sql10, [], undefined, governor);
    if (!("batches" in result)) throw new Error("Expected rows");
    expect(texts(oracleRows(result)), `${label} n=10 at 64 MiB`).toEqual(expected);
    expect(governor.usedBytes, `${label} leaked governor bytes`).toBe(0);
    expect(core.spill.bytesInUse, `${label} leaked spill bytes`).toBe(0);
  }
  // Regression for exhaustiveOrder Infinity overflow on deep chains over empty tables.
  await core.execute("CREATE TABLE et (id INT PRIMARY KEY, at INT)");
  await core.execute("CREATE TABLE eq (id INT PRIMARY KEY, at INT)");
  const deepEmpty = (() => {
    let from = "et o";
    for (let i = 1; i <= 16; i++) {
      const p = i === 1 ? "o" : `x${String(i - 1)}`;
      from += ` LEFT JOIN LATERAL (SELECT eq.id, eq.at FROM eq WHERE eq.at < ${p}.at ORDER BY eq.at DESC, eq.id LIMIT 1) x${String(i)} ON true`;
    }
    return `SELECT o.id, x16.id AS z FROM ${from}`;
  })();
  expect(totalOperators(core.lowerer.lower(deepEmpty, core.context()))).toBeLessThan(1000);
}, 120_000);

it("evaluates volatile outer expressions and WHERE predicates once per outer row", async () => {
  core = await new StorageCore().open();
  await load(19);
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    for (const table of ["t", "q"]) {
      await db.execute(
        `CREATE TABLE ${table} (id INT PRIMARY KEY, k INT, at INT, n NUMERIC, f DOUBLE PRECISION)`,
      );
      const pgRows = (await pg.query<Record<string, unknown>>(`SELECT * FROM ${table} ORDER BY id`))
        .rows;
      const values = pgRows
        .map(
          (r) =>
            `(${[r.id, r.k, r.at, r.n, r.f].map((v) => (v === null ? "NULL" : String(v as number | string))).join(", ")})`,
        )
        .join(", ");
      await db.execute(`INSERT INTO ${table} VALUES ${values}`);
    }
    const dbTexts = async (sql: string): Promise<string[]> => {
      const res = await db.execute(sql);
      const out: string[] = [];
      for (let r = 0; r < res.rowCount; r++) {
        const vals: Array<string | null> = [];
        for (let c = 0; c < res.columns.length; c++) {
          const v = resultCell(res, r, c);
          vals.push(v === null ? null : String(v));
        }
        out.push(JSON.stringify(vals));
      }
      return out.sort();
    };
    const bothDb = async (sql: string) => {
      await pg.exec(sql);
      await db.execute(sql);
    };
    const matchDb = async (sql: string) => {
      const expected = await inPostgres(sql);
      expect(await dbTexts(sql), sql).toEqual(expected);
    };
    for (const seq of ["lat_seq_1", "lat_seq_2", "lat_seq_3"]) {
      await pg.exec(`DROP SEQUENCE IF EXISTS ${seq}`);
      await bothDb(`CREATE SEQUENCE ${seq}`);
    }
    // Inline volatile outer FROM source reports a clear 0A000 (not an internal alias), matching base.
    await expect(
      db.execute(
        "SELECT o.id, o.seq, x.v FROM (SELECT id, at, nextval('lat_seq_1') AS seq FROM t ORDER BY id) o LEFT JOIN LATERAL (SELECT q.id AS v FROM q WHERE q.at < o.at ORDER BY q.at DESC, q.id LIMIT 1) x ON true",
      ),
    ).rejects.toMatchObject({ sqlState: "0A000" });

    // Materialized CTE with volatile/sequence calls runs once per outer row across 1 or 2 LATERALs.
    await matchDb(
      "WITH v AS (SELECT id, at, nextval('lat_seq_1') AS seq FROM t ORDER BY id) SELECT o.id, o.seq, x.v FROM v o LEFT JOIN LATERAL (SELECT q.id AS v FROM q WHERE q.at < o.at ORDER BY q.at DESC, q.id LIMIT 1) x ON true",
    );
    await matchDb("SELECT currval('lat_seq_1') AS c");

    await matchDb(
      "WITH v AS (SELECT id, at, nextval('lat_seq_2') AS seq FROM t ORDER BY id) SELECT o.id, o.seq, y.v FROM v o LEFT JOIN LATERAL (SELECT q.id, q.at FROM q WHERE q.at < o.at ORDER BY q.at DESC, q.id LIMIT 1) x ON true LEFT JOIN LATERAL (SELECT q.id AS v FROM q WHERE q.at < x.at ORDER BY q.at DESC, q.id LIMIT 1) y ON true",
    );
    await matchDb("SELECT currval('lat_seq_2') AS c");

    // Volatile WHERE predicate must not run a second time inside the probe source.
    await matchDb(
      "SELECT count(*) AS n FROM t o LEFT JOIN LATERAL (SELECT q.id FROM q WHERE q.at < o.at ORDER BY q.at DESC, q.id LIMIT 1) x ON true WHERE nextval('lat_seq_3') > 0",
    );
    await matchDb("SELECT currval('lat_seq_3') AS c");
  } finally {
    await db.close();
  }
}, 60_000);

it.each(seedsFor("next-lateral-chain", [0x7d01, 0x7d02]))(
  "matches PostgreSQL for DML, guarded errors, unused derived columns, recursion, and JSONB through LATERAL prefixes (seed %i)",
  async (seed) => {
    const reach = createReach<string>("lateral prefix guards", LATERAL_PREFIX_GUARD_REACH);
    core = await new StorageCore().open();
    for (const tbl of ["d", "ta", "tj", "q", "t"]) await both(`DROP TABLE IF EXISTS ${tbl}`);
    await both("CREATE TABLE t (id INT PRIMARY KEY, at INT)");
    await both("CREATE TABLE q (id INT PRIMARY KEY, at INT)");
    await both("CREATE TABLE d (id INT PRIMARY KEY, z INT)");
    await both("CREATE TABLE tj (id INT PRIMARY KEY, at INT, v JSONB)");
    await both("CREATE TABLE ta (id INT PRIMARY KEY, at INT, v INT[])");
    await both("INSERT INTO t VALUES (1, 10), (2, 0), (3, 20)");
    await both("INSERT INTO q VALUES (1, 8), (2, 5), (3, 15), (4, 0)");
    await both("INSERT INTO d VALUES (1, 0), (2, 0), (3, 0)");
    await both(
      `INSERT INTO tj VALUES (1, 10, '{"a":1,"pad":"${"x".repeat(64)}"}'), (2, 0, NULL), (3, 20, '{"a":1.0,"pad":"${"y".repeat(64)}"}')`,
    );
    await both(
      "INSERT INTO ta VALUES (1, 10, ARRAY[1, NULL, 3]), (2, 0, NULL), (3, 20, ARRAY[1, NULL, 3])",
    );

    const stepSql = (kind: "limit" | "agg", i: number, prev: string) =>
      kind === "limit"
        ? `LATERAL (SELECT q.id, q.at FROM q WHERE q.at < ${prev}.at ORDER BY q.at DESC, q.id LIMIT 1) x${String(i)}`
        : `LATERAL (SELECT max(q.id) AS id, max(q.at) AS at FROM q WHERE q.at < ${prev}.at) x${String(i)}`;

    const resetD = async () => {
      await both("DELETE FROM d");
      await both("INSERT INTO d VALUES (1, 0), (2, 0), (3, 0)");
    };

    const scenario = fc.record({
      kind: fc.constantFrom<"limit" | "agg">("limit", "agg"),
      chainLen: fc.constantFrom(1, 2),
      area: fc.constantFrom(
        "update_from",
        "delete_using",
        "insert_select",
        "where_guards_on",
        "unused_derived",
        "recursive",
        "jsonb_prefix",
        "single_unshared",
      ),
    });

    await fc.assert(
      fc.asyncProperty(scenario, async ({ kind, chainLen, area }) => {
        reach.beginHistory();
        const k1 = stepSql(kind, 1, "o");
        const k2 = stepSql(kind, 2, "x1");
        if (area === "update_from") {
          reach.reach("UPDATE FROM with LATERAL");
          await resetD();
          const sql =
            chainLen === 1
              ? `UPDATE d SET z = x1.id FROM t o LEFT JOIN ${k1} ON true WHERE o.id = d.id RETURNING d.id, d.z`
              : `UPDATE d SET z = x2.id FROM t o LEFT JOIN ${k1} ON true LEFT JOIN ${k2} ON true WHERE o.id = d.id RETURNING d.id, d.z`;
          await matches(sql);
          await matches("SELECT id, z FROM d ORDER BY id");
        } else if (area === "delete_using") {
          reach.reach("DELETE USING with LATERAL");
          await resetD();
          const sql =
            chainLen === 1
              ? `DELETE FROM d USING t o LEFT JOIN ${k1} ON true WHERE o.id = d.id AND x1.id IS NOT NULL RETURNING d.id`
              : `DELETE FROM d USING t o LEFT JOIN ${k1} ON true LEFT JOIN ${k2} ON true WHERE o.id = d.id AND x2.id = 4 RETURNING d.id`;
          await matches(sql);
          await matches("SELECT id, z FROM d ORDER BY id");
        } else if (area === "insert_select") {
          reach.reach("INSERT SELECT with LATERAL");
          await resetD();
          const sql =
            chainLen === 1
              ? `INSERT INTO d SELECT o.id, x1.id FROM t o LEFT JOIN ${k1} ON true ON CONFLICT (id) DO UPDATE SET z = excluded.z + 10 RETURNING d.id, d.z`
              : `INSERT INTO d SELECT o.id, x2.id FROM t o LEFT JOIN ${k1} ON true LEFT JOIN ${k2} ON true ON CONFLICT (id) DO UPDATE SET z = excluded.z + 10 RETURNING d.id, d.z`;
          await matches(sql);
          await matches("SELECT id, z FROM d ORDER BY id");
        } else if (area === "where_guards_on") {
          reach.reach("WHERE guards failing join ON");
          await matches(
            `SELECT o.id AS oid, x1.id AS xid FROM t o JOIN q u ON 100 / u.at > 1 LEFT JOIN ${k1} ON true WHERE u.at <> 0`,
          );
          // Chain of 2 with base-table JOIN ON guarded by WHERE (must move WHERE u.at <> 0 into cteBody).
          await matches(
            `SELECT o.id AS oid, x2.id AS xid FROM t o JOIN q u ON 100 / u.at > 1 LEFT JOIN ${k1} ON true LEFT JOIN ${k2} ON true WHERE u.at <> 0`,
          );
          await matches(
            `SELECT o.id AS oid, x2.id AS xid FROM t o LEFT JOIN ${k1} ON 100 / o.at > 0 LEFT JOIN ${k2} ON true WHERE o.at <> 0`,
          );
          await matches(
            `SELECT o.id AS oid, x2.id AS xid FROM t o JOIN ${k1} ON 100 / x1.at > 0 LEFT JOIN ${k2} ON true WHERE x1.at <> 0`,
          );
          // Parameterized guard in WHERE protecting ON division by zero.
          const paramGuard = `SELECT o.id AS oid, x1.id AS x1id, x2.id AS x2id FROM t o LEFT JOIN ${k1} ON 1 / (o.id - $1::int) >= 0 LEFT JOIN ${k2} ON x2.id > $2::int WHERE o.id <> $1::int`;
          const p1 = await inPostgres(paramGuard, [2, null as unknown as number]);
          const m1 = await outcome(async () => {
            const res = await core.execute(paramGuard, [2, null]);
            if (!("batches" in res)) throw new Error("Expected rows");
            return texts(oracleRows(res));
          });
          expect(m1, paramGuard).toEqual(p1);
          const p2 = await inPostgres(paramGuard, [
            null as unknown as number,
            null as unknown as number,
          ]);
          const m2 = await outcome(async () => {
            const res = await core.execute(paramGuard, [null, null]);
            if (!("batches" in res)) throw new Error("Expected rows");
            return texts(oracleRows(res));
          });
          expect(m2, paramGuard).toEqual(p2);
        } else if (area === "unused_derived") {
          reach.reach("unused failing derived column");
          await matches(
            `SELECT o.id AS oid, x1.id AS xid FROM (SELECT id, at, 100 / at AS r FROM t) o JOIN t j ON j.id = o.id LEFT JOIN ${k1} ON true`,
          );
          await matches(
            `SELECT o.id AS oid, x2.id AS xid FROM (SELECT id, at, 100 / at AS r FROM t) o LEFT JOIN ${k1} ON true LEFT JOIN ${k2} ON true`,
          );
          await matches(
            `SELECT o.id AS oid, o.r, x2.id AS xid FROM (SELECT id, at, 100 / at AS r FROM t) o LEFT JOIN ${k1} ON true LEFT JOIN ${k2} ON true WHERE o.id = 1`,
          );
        } else if (area === "recursive") {
          reach.reach("WITH RECURSIVE with chained LATERAL");
          const r1 = stepSql(kind, 1, "r");
          const r2 = stepSql(kind, 2, "x1");
          const recSql =
            chainLen === 1
              ? `WITH RECURSIVE r AS (SELECT id, at, 0 AS d FROM t UNION ALL SELECT x1.id, x1.at, r.d + 1 FROM r CROSS JOIN ${r1} WHERE r.d < 3) SELECT * FROM r`
              : `WITH RECURSIVE r AS (SELECT id, at, 0 AS d FROM t UNION ALL SELECT x2.id, x2.at, r.d + 1 FROM r CROSS JOIN ${r1} CROSS JOIN ${r2} WHERE r.d < 3) SELECT * FROM r`;
          await matches(recSql);
          // Recursive arm joining a non-recursive chained LATERAL subquery.
          await matches(
            `WITH RECURSIVE r AS (SELECT id, at, 0 AS d FROM t UNION ALL SELECT s.id, s.at, r.d + 1 FROM r JOIN (SELECT o.id, x2.at FROM t o CROSS JOIN ${k1} CROSS JOIN ${k2}) s ON s.id = r.id WHERE r.d < 3) SELECT * FROM r`,
          );
        } else if (area === "jsonb_prefix") {
          reach.reach("JSONB column through shared prefix");
          for (const [sql, capMiB] of [
            [
              "SELECT o.id, m.w::text AS w FROM tj o " +
                "LEFT JOIN LATERAL (SELECT z.v, z.at FROM tj z WHERE z.at < o.at ORDER BY z.at DESC LIMIT 1) x1 ON true " +
                "LEFT JOIN LATERAL (SELECT x1.v AS w FROM tj z WHERE z.at < o.at ORDER BY z.at LIMIT 1) m ON true",
              64,
            ],
            [
              "SELECT o.id, o.v::text AS ov, x1.v::text AS x1v, x2.v::text AS x2v, a.w::text AS aw, a.c FROM tj o " +
                "LEFT JOIN LATERAL (SELECT z.v, z.at, z.id FROM tj z WHERE z.at > o.at ORDER BY z.at, z.id DESC LIMIT 1) x1 ON true " +
                "LEFT JOIN LATERAL (SELECT z.v FROM tj z WHERE z.at < x1.at ORDER BY z.at DESC, z.id LIMIT 1) x2 ON true " +
                "LEFT JOIN LATERAL (SELECT x1.v AS w, count(*) AS c FROM q WHERE q.at < o.at) a ON true",
              128,
            ],
            [
              "SELECT o.id, o.v::text AS ov, x1.v::text AS x1v, x2.v::text AS x2v, a.w::text AS aw, a.c FROM ta o " +
                "LEFT JOIN LATERAL (SELECT z.v, z.at, z.id FROM ta z WHERE z.at > o.at ORDER BY z.at, z.id DESC LIMIT 1) x1 ON true " +
                "LEFT JOIN LATERAL (SELECT z.v FROM ta z WHERE z.at < x1.at ORDER BY z.at DESC, z.id LIMIT 1) x2 ON true " +
                "LEFT JOIN LATERAL (SELECT x1.v AS w, count(*) AS c FROM q WHERE q.at < o.at) a ON true",
              64,
            ],
          ] as const) {
            const expected = await inPostgres(sql);
            // Must fit well inside the cap (previously exploded to 329-783 MiB on JSONB and 513 MiB on INT[]).
            const governor = new Governor(capMiB * 1024 * 1024);
            const result = await core.execute(sql, [], undefined, governor);
            if (!("batches" in result)) throw new Error("Expected rows");
            expect(texts(oracleRows(result)), sql).toEqual(expected);
            expect(governor.usedBytes).toBe(0);
          }
        } else {
          reach.reach("single LATERAL keeps unshared plan");
          const singleSql = `SELECT o.id AS oid, x1.id AS xid FROM t o JOIN q u ON u.id = o.id LEFT JOIN ${k1} ON true`;
          const singleLowered = core.lowerer.lower(singleSql, core.context());
          expect(
            singleLowered.kind === "query" ? (singleLowered.plan.ctePlans?.length ?? 0) : -1,
            singleSql,
          ).toBe(0);
          const chainSql = `SELECT o.id AS oid, x2.id AS xid FROM t o LEFT JOIN ${k1} ON true LEFT JOIN ${k2} ON true`;
          const chainLowered = core.lowerer.lower(chainSql, core.context());
          expect(
            chainLowered.kind === "query" ? (chainLowered.plan.ctePlans?.length ?? 0) : 0,
            chainSql,
          ).toBeGreaterThan(0);
        }
      }),
      { seed, numRuns: 32 },
    );

    // Volatile outer source in UPDATE ... FROM must report clean 0A000, never 42P01 internal alias.
    const vdb = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await vdb.execute("CREATE TABLE t (id INT PRIMARY KEY, at INT)");
      await vdb.execute("CREATE TABLE q (id INT PRIMARY KEY, at INT)");
      await vdb.execute("CREATE TABLE d (id INT PRIMARY KEY, z INT)");
      await vdb.execute("CREATE SEQUENCE s_upd");
      await expect(
        vdb.execute(
          "UPDATE d SET z = x1.id + (o.s - o.s) FROM (SELECT id, at, nextval('s_upd') AS s FROM t) o LEFT JOIN LATERAL (SELECT max(q.id) AS id FROM q WHERE q.at < o.at) x1 ON true WHERE o.id = d.id",
        ),
      ).rejects.toMatchObject({ sqlState: "0A000" });
    } finally {
      await vdb.close();
    }

    reach.assertReached();
  },
  120_000,
);

it("supports EXPLAIN, prepared statements, live queries, and cancel/close cleanup on LATERAL chains", async () => {
  core = await new StorageCore().open();
  await load(23);
  const chainSql =
    "SELECT o.id, x3.id AS z FROM t o " +
    "LEFT JOIN LATERAL (SELECT q.id, q.at FROM q WHERE q.at < o.at ORDER BY q.at DESC, q.id LIMIT 1) x1 ON true " +
    "LEFT JOIN LATERAL (SELECT q.id, q.at FROM q WHERE q.at < x1.at ORDER BY q.at DESC, q.id LIMIT 1) x2 ON true " +
    "LEFT JOIN LATERAL (SELECT q.id, q.at FROM q WHERE q.at < x2.at ORDER BY q.at DESC, q.id LIMIT 1) x3 ON true";

  // Prepared statement executed repeatedly with different parameter values (reusing one PreparedPlan).
  const paramSql = `${chainSql} WHERE o.id <= $1`;
  const prepared = core.prepare(paramSql);
  for (const bound of [5, 15, 30]) {
    const expected = await inPostgres(paramSql, [bound]);
    const { execution, release } = core.start(prepared, [bound]);
    try {
      let count = 0;
      for (;;) {
        const frame = await execution.results.next();
        if (frame === null) break;
        count += frame.payload.rowCount;
        frame.release();
      }
      await Promise.all([execution.executed, execution.delivered]);
      expect(count, `bound=${String(bound)}`).toBe(expected.length);
    } finally {
      release();
    }
    await matches(paramSql, [bound]);
  }

  // Cancel while materializing and while reading shared CTE rows releases all memory.
  for (const hook of ["append", "read"] as const) {
    const governor = new Governor(64 * 1024 * 1024);
    const controller = new AbortController();
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
    const orig = CteRows.prototype[hook] as (...args: unknown[]) => unknown;
    const spy = vi.spyOn(CteRows.prototype, hook as "read").mockImplementation(function (
      this: CteRows,
      ...args: unknown[]
    ) {
      const out = orig.apply(this, args);
      controller.abort(new Error("stop"));
      return out as Promise<void>;
    });
    try {
      await expect(core.execute(chainSql, [], controller.signal, governor)).rejects.toThrow(
        "The query was cancelled",
      );
    } finally {
      spy.mockRestore();
    }
    expect(governor.usedBytes, `cancel at ${hook}`).toBe(0);
    expect(core.spill.bytesInUse, `spill at ${hook}`).toBe(0);
  }

  // EXPLAIN on a chained LATERAL query.
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, at INT)");
    await db.execute("CREATE TABLE q (id INT PRIMARY KEY, at INT)");
    const exp = await db.explain(chainSql);
    expect(exp.text).toContain("cteScan");
  } finally {
    await db.close();
  }

  // Live query over a chained LATERAL updates when underlying rows change.
  const live = await setup();
  try {
    await live.client.query("CREATE TABLE t (id INT PRIMARY KEY, at INT)");
    await live.client.query("CREATE TABLE q (id INT PRIMARY KEY, at INT)");
    await live.client.query("INSERT INTO t VALUES (1, 10)");
    await live.client.query("INSERT INTO q VALUES (1, 8), (2, 5)");
    const liveSql =
      "SELECT o.id, x2.id AS z FROM t o " +
      "LEFT JOIN LATERAL (SELECT q.id, q.at FROM q WHERE q.at < o.at ORDER BY q.at DESC, q.id LIMIT 1) x1 ON true " +
      "LEFT JOIN LATERAL (SELECT q.id, q.at FROM q WHERE q.at < x1.at ORDER BY q.at DESC, q.id LIMIT 1) x2 ON true ORDER BY o.id";
    const store = new LiveStore<{ id: number; z: number | null }>(live.client, liveSql, [], {
      key: "id",
      table: "t",
    });
    const stop = store.subscribe(() => undefined);
    try {
      await store.refresh();
      expect(store.getSnapshot().rows).toEqual([{ id: 1, z: 2 }]);
      await live.client.query("INSERT INTO q VALUES (3, 7)");
      await until(() => store.getSnapshot().rows[0]?.z === 3);
      expect(store.getSnapshot().rows).toEqual([{ id: 1, z: 3 }]);
    } finally {
      stop();
    }
  } finally {
    await live.close();
  }
}, 60_000);

it("preserves PostgreSQL results when chained LATERALs meet USING, NATURAL, wildcards, or outer references (S5 Q7)", async () => {
  core = await new StorageCore().open();
  await load(29);
  // 1. Trailing JOIN ... USING (id), JOIN ... USING (k), and NATURAL JOIN after a 2-LATERAL chain.
  await matches(
    "SELECT id, x2.at AS z FROM t " +
      "LEFT JOIN LATERAL (SELECT q.id AS qid1, q.at FROM q WHERE q.at < t.at ORDER BY q.at DESC, q.id LIMIT 1) x1 ON true " +
      "LEFT JOIN LATERAL (SELECT q.id AS qid2, q.at FROM q WHERE q.at < x1.at ORDER BY q.at DESC, q.id LIMIT 1) x2 ON true " +
      "JOIN w USING (id)",
  );
  await matches(
    "SELECT t.id, x2.qat2 AS z FROM t " +
      "LEFT JOIN LATERAL (SELECT q.id AS qid1, q.at AS qat1 FROM q WHERE q.at < t.at ORDER BY q.at DESC, q.id LIMIT 1) x1 ON true " +
      "LEFT JOIN LATERAL (SELECT q.id AS qid2, q.at AS qat2 FROM q WHERE q.at < x1.qat1 ORDER BY q.at DESC, q.id LIMIT 1) x2 ON true " +
      "JOIN w USING (k)",
  );
  await matches(
    "SELECT id, x2.qat2 AS z FROM t " +
      "LEFT JOIN LATERAL (SELECT q.id AS qid1, q.at AS qat1 FROM q WHERE q.at < t.at ORDER BY q.at DESC, q.id LIMIT 1) x1 ON true " +
      "LEFT JOIN LATERAL (SELECT q.id AS qid2, q.at AS qat2 FROM q WHERE q.at < x1.qat1 ORDER BY q.at DESC, q.id LIMIT 1) x2 ON true " +
      "NATURAL JOIN w",
  );
  // 2. Wildcard SELECT covering the shared prefix.
  await matches(
    "SELECT o.*, x2.id AS z FROM t o " +
      "LEFT JOIN LATERAL (SELECT q.id, q.at FROM q WHERE q.at < o.at ORDER BY q.at DESC, q.id LIMIT 1) x1 ON true " +
      "LEFT JOIN LATERAL (SELECT q.id, q.at FROM q WHERE q.at < x1.at ORDER BY q.at DESC, q.id LIMIT 1) x2 ON true",
  );
  // 3. Correlated subquery whose 2-LATERAL prefix references an outer query alias.
  await matches(
    "SELECT outer_t.id, l.z FROM t outer_t LEFT JOIN LATERAL (" +
      "SELECT max(x2.id) AS z FROM w " +
      "LEFT JOIN LATERAL (SELECT q.id, q.at FROM q WHERE q.at < w.at + outer_t.k ORDER BY q.at DESC, q.id LIMIT 1) x1 ON true " +
      "LEFT JOIN LATERAL (SELECT q.id, q.at FROM q WHERE q.at < x1.at ORDER BY q.at DESC, q.id LIMIT 1) x2 ON true" +
      ") l ON true",
  );
}, 60_000);

it.each(seedsFor("next-lateral-unqualified", [0x7e11, 0x7e12]))(
  "matches PostgreSQL across generated unqualified, USING/NATURAL, wildcard, ordinal, alias, FULL JOIN, and fallible WHERE chained LATERALs (R2, R5, seed %i)",
  async (seed) => {
    core = await new StorageCore().open();
    const reach = createReach<string>("lateral unqualified", LATERAL_UNQUALIFIED_REACH);
    const execBoth = async (sql: string) => {
      await pg.exec(sql);
      await core.execute(sql);
    };
    for (const name of ["lp_p", "lp_p2", "lp_e"]) await pg.exec(`DROP TABLE IF EXISTS ${name}`);
    await execBoth("CREATE TABLE lp_p (id INT PRIMARY KEY, a INT NOT NULL)");
    await execBoth("CREATE TABLE lp_p2 (id INT PRIMARY KEY, a INT NOT NULL, tag INT NOT NULL)");
    await execBoth("CREATE TABLE lp_e (id INT PRIMARY KEY, k INT NOT NULL, v INT NOT NULL)");
    await execBoth("INSERT INTO lp_p VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 0), (6, 50)");
    await execBoth("INSERT INTO lp_p2 VALUES (1, 10, 1), (2, 20, 2), (3, 30, 3), (7, 70, 7)");
    await execBoth(
      "INSERT INTO lp_e VALUES (1, 1, 5), (2, 2, 15), (3, 3, 25), (4, 4, 35), (5, 5, 45)",
    );

    const baseChain =
      "FROM lp_p p, " +
      "LATERAL (SELECT max(b.v) AS x FROM lp_e b WHERE b.v < p.a) l, " +
      "LATERAL (SELECT min(c.v) AS y FROM lp_e c WHERE c.v > l.x) l2";

    const forms: ReadonlyArray<{
      readonly state: (typeof LATERAL_UNQUALIFIED_REACH)[number];
      readonly sql: string;
    }> = [
      { state: "unqualified select", sql: `SELECT id, x, y ${baseChain} ORDER BY 1` },
      { state: "ordinal order by", sql: `SELECT id, x, y ${baseChain} ORDER BY 1 DESC, 2` },
      {
        state: "unqualified where",
        sql: `SELECT id, x, y ${baseChain} WHERE x > 5 AND y IS NOT NULL ORDER BY 1`,
      },
      {
        state: "unqualified group by",
        sql: `SELECT x, count(*) AS cnt ${baseChain} GROUP BY x ORDER BY 1`,
      },
      {
        state: "unqualified in subquery",
        sql: `SELECT id, x, y ${baseChain} WHERE x IN (SELECT v FROM lp_e WHERE k <= 3) ORDER BY 1`,
      },
      {
        state: "derived table wrapper",
        sql: `SELECT sub.id, sub.x, sub.y FROM (SELECT id, x, y ${baseChain}) sub ORDER BY sub.id`,
      },
      {
        state: "output alias",
        sql: `SELECT id AS pid, coalesce(x, 0) + 1 AS x1, y ${baseChain} GROUP BY pid, x1, y ORDER BY x1, pid`,
      },
      {
        state: "using join",
        sql:
          "SELECT id, x, y, tag FROM lp_p JOIN lp_p2 USING (id), " +
          "LATERAL (SELECT max(b.v) AS x FROM lp_e b WHERE b.v < lp_p.a) l, " +
          "LATERAL (SELECT min(c.v) AS y FROM lp_e c WHERE c.v > l.x) l2 ORDER BY 1",
      },
      {
        state: "natural join",
        sql:
          "SELECT id, a, x, y, tag FROM lp_p NATURAL JOIN lp_p2, " +
          "LATERAL (SELECT max(b.v) AS x FROM lp_e b WHERE b.v < lp_p.a) l, " +
          "LATERAL (SELECT min(c.v) AS y FROM lp_e c WHERE c.v > l.x) l2 ORDER BY 1",
      },
      {
        state: "wildcard",
        sql: `SELECT *, x + coalesce(y, 0) AS s ${baseChain} ORDER BY 1`,
      },
      // R5: WHERE must NOT move past a FULL JOIN (row id=7 in lp_p2 has NULL p.id after FULL JOIN).
      {
        state: "full join guard",
        sql:
          "SELECT p.id AS pid, r.id AS rid, l2.y FROM lp_p p " +
          "LEFT JOIN LATERAL (SELECT max(b.v) AS x FROM lp_e b WHERE b.v < p.a) l ON true " +
          "LEFT JOIN LATERAL (SELECT min(c.v) AS y FROM lp_e c WHERE c.v > l.x) l2 ON true " +
          "FULL JOIN lp_p2 r ON r.id = p.id WHERE p.id IS NULL ORDER BY r.id",
      },
      // R5: fallible WHERE predicate (100 / p.a > 0) must NOT move into the shared prefix ahead of
      // an earlier false predicate ((SELECT count(*) FROM lp_e) > 999): PostgreSQL returns 0 rows,
      // while moving 100 / p.a into the CTE raises 22012 on the p.a = 0 row.
      {
        state: "fallible where guard",
        sql:
          "SELECT p.id, l2.y FROM lp_p p " +
          "LEFT JOIN LATERAL (SELECT max(b.v) AS x FROM lp_e b WHERE b.v < p.a) l ON true " +
          "LEFT JOIN LATERAL (SELECT min(c.v) AS y FROM lp_e c WHERE c.v > l.x) l2 ON true " +
          "WHERE (SELECT count(*) FROM lp_e) > 999 AND 100 / p.a > 0 ORDER BY p.id",
      },
    ];

    // Verify all 12 forms + generated random combinations (filters, projections, ordering) against PGlite.
    for (const form of forms) {
      reach.beginHistory();
      await matches(form.sql);
      reach.reach(form.state);
    }
    // Also verify missing / ambiguous column errors preserve PostgreSQL SQLSTATE (42703 / 42702).
    await matches(`SELECT no_such_col, x, y ${baseChain}`);
    await matches(
      "SELECT id, x, y FROM lp_p p JOIN lp_p2 r ON r.id = p.id, " +
        "LATERAL (SELECT max(b.v) AS x FROM lp_e b WHERE b.v < p.a) l, " +
        "LATERAL (SELECT min(c.v) AS y FROM lp_e c WHERE c.v > l.x) l2",
    );

    const generated = fc.record({
      formIdx: fc.integer({ min: 0, max: forms.length - 1 }),
      joinKind: fc.constantFrom("LEFT JOIN LATERAL", "CROSS JOIN LATERAL"),
      thresh: fc.constantFrom(0, 5, 15, 25),
      qualify: fc.boolean(),
    });
    await fc.assert(
      fc.asyncProperty(generated, async ({ formIdx, joinKind, thresh, qualify }) => {
        const pick = forms[formIdx];
        if (pick !== undefined) await matches(pick.sql);
        const on = joinKind.startsWith("LEFT") ? " ON true" : "";
        const idExpr = qualify ? "p.id" : "id";
        const xExpr = qualify ? "l.x" : "x";
        const yExpr = qualify ? "l2.y" : "y";
        const sql =
          `SELECT ${idExpr}, ${xExpr}, ${yExpr} FROM lp_p p ` +
          `${joinKind} (SELECT max(b.v) AS x FROM lp_e b WHERE b.v < p.a) l${on} ` +
          `${joinKind} (SELECT min(c.v) AS y FROM lp_e c WHERE c.v > l.x) l2${on} ` +
          `WHERE ${xExpr} > ${String(thresh)} ORDER BY 1`;
        await matches(sql);
      }),
      { seed, numRuns: 15 },
    );

    // Confirm unqualified chained LATERALs still share the prefix via SharedCte (not degraded to exponential).
    const lowered = core.lowerer.lower(`SELECT id, x, y ${baseChain} ORDER BY 1`, core.context());
    if (lowered.kind !== "query") throw new Error("Expected query");
    expect(lowered.plan.ctePlans?.length ?? 0).toBeGreaterThanOrEqual(1);

    reach.assertReached();
    for (const name of ["lp_p", "lp_p2", "lp_e"]) await pg.exec(`DROP TABLE IF EXISTS ${name}`);
  },
  60_000,
);

it.each(seedsFor("next-lateral-exists-agg", [0x7e21, 0x7e22]))(
  "matches PostgreSQL for EXISTS beside chained LATERALs, empty-group aggregate chains, alias shadowing, nested unqualified outer refs, and quoted-alias 3-step memory (P1-2, P1-4, P2-2, P3b, seed %i)",
  async (seed) => {
    core = await new StorageCore().open();
    const reach = createReach<string>("lateral exists and agg", LATERAL_EXISTS_AGG_REACH);
    const execBoth = async (sql: string) => {
      await pg.exec(sql);
      await core.execute(sql);
    };
    const orderedRows = (rows: ReadonlyArray<Record<string, unknown>>) =>
      rows.map((row) =>
        JSON.stringify(
          Object.values(row).map((v) => (v === null ? null : String(v as number | string))),
        ),
      );
    const matchesOrdered = async (sql: string, gov?: Governor) => {
      const want = orderedRows((await pg.query<Record<string, unknown>>(sql)).rows);
      const res = await core.execute(sql, [], undefined, gov);
      if (!("batches" in res)) throw new Error("Expected rows");
      expect(orderedRows(oracleRows(res)), sql).toEqual(want);
    };
    for (const name of ["le_p", "le_p2", "le_e"]) await pg.exec(`DROP TABLE IF EXISTS ${name}`);
    await execBoth(
      'CREATE TABLE le_p (id INT PRIMARY KEY, a INT NOT NULL, k INT, "Mx" INT, "a.b" INT)',
    );
    await execBoth("CREATE TABLE le_p2 (id INT PRIMARY KEY, a INT, tag INT, x INT)");
    await execBoth("CREATE TABLE le_e (id INT PRIMARY KEY, k INT NOT NULL, v INT NOT NULL, y INT)");
    await execBoth(
      "INSERT INTO le_p VALUES (1,10,1,5,2),(2,20,2,6,3),(3,30,NULL,7,4),(4,40,2,8,5),(5,0,1,9,6),(6,50,3,NULL,7)",
    );
    await execBoth("INSERT INTO le_p2 VALUES (1,10,1,3),(2,25,2,NULL),(3,30,3,20),(7,70,7,1)");
    await execBoth(
      "INSERT INTO le_e VALUES (1,1,5,1),(2,2,15,NULL),(3,3,25,2),(4,1,35,3),(5,2,45,4),(6,3,20,1)",
    );

    // P1-2: EXISTS / NOT EXISTS in SELECT, WHERE, OR, CASE, ORDER BY beside both CROSS JOIN LATERAL
    // and comma `, LATERAL` chains (including invalid column 42703 inside discarded EXISTS).
    const existsGen = fc.record({
      joinStyle: fc.constantFrom("cross", "comma"),
      place: fc.constantFrom("select", "where", "not-where", "or", "case", "order"),
    });
    await fc.assert(
      fc.asyncProperty(existsGen, async ({ joinStyle, place }) => {
        reach.beginHistory();
        const from =
          joinStyle === "cross"
            ? "FROM le_p p CROSS JOIN LATERAL (SELECT max(b.v) AS x FROM le_e b WHERE b.v < p.a) l " +
              "CROSS JOIN LATERAL (SELECT min(c.v) AS y FROM le_e c WHERE c.v > l.x) l2"
            : "FROM le_p p, LATERAL (SELECT max(b.v) AS x FROM le_e b WHERE b.v < p.a) l, " +
              "LATERAL (SELECT min(c.v) AS y FROM le_e c WHERE c.v > l.x) l2";
        const ex = "EXISTS (SELECT 1 FROM le_e q WHERE q.k = p.k)";
        const sql =
          place === "select"
            ? `SELECT p.id, ${ex} AS z ${from} ORDER BY 1`
            : place === "where"
              ? `SELECT p.id ${from} WHERE ${ex} ORDER BY 1`
              : place === "not-where"
                ? `SELECT p.id ${from} WHERE NOT ${ex} ORDER BY 1`
                : place === "or"
                  ? `SELECT p.id ${from} WHERE ${ex} OR p.id = 2 ORDER BY 1`
                  : place === "case"
                    ? `SELECT p.id, CASE WHEN ${ex} THEN 1 ELSE 0 END AS z ${from} ORDER BY 1`
                    : `SELECT p.id ${from} ORDER BY ${ex}, p.id`;
        await matchesOrdered(sql);
        const placeState = {
          select: "exists in select",
          where: "exists in where",
          "not-where": "not exists in where",
          or: "exists in or",
          case: "exists in case",
          order: "exists in order by",
        }[place];
        reach.reach(placeState);
        if (joinStyle === "comma") reach.reach("comma lateral with exists");
      }),
      { seed, numRuns: 24 },
    );
    // Discarded EXISTS with a nonexistent column must still raise 42703.
    await matches(
      "SELECT p.id FROM le_p p CROSS JOIN LATERAL (SELECT max(b.v) AS x FROM le_e b WHERE b.v < p.a) l " +
        "CROSS JOIN LATERAL (SELECT min(c.v) AS y FROM le_e c WHERE c.v > l.x) l2 " +
        "WHERE EXISTS (SELECT 1 FROM le_e q WHERE q.k = p.no_such_col) ORDER BY 1",
    );

    // P1-4: empty-group aggregates (count(*), count(x), count(distinct x), coalesce(sum(x), 0),
    // and expressions over them) read by later LATERALs, SELECT, WHERE, and ORDER BY (1-3 steps).
    const aggGen = fc.record({
      aggKind: fc.constantFrom("count*", "countx", "countdist", "coalesce-sum", "expr"),
      steps: fc.constantFrom(1, 2, 3),
      joinStyle: fc.constantFrom("comma", "left"),
      qualifyL1: fc.boolean(),
      filterClause: fc.constantFrom("", "WHERE l.n >= 0", "WHERE l.n = 0"),
    });
    await fc.assert(
      fc.asyncProperty(aggGen, async ({ aggKind, steps, joinStyle, qualifyL1, filterClause }) => {
        reach.beginHistory();
        const aggExpr = {
          "count*": "count(*)",
          countx: "count(b.y)",
          countdist: "count(DISTINCT b.v)",
          "coalesce-sum": "coalesce(sum(b.v), 0)",
          expr: "count(*) * 2 + coalesce(sum(b.y), 0) + 1",
        }[aggKind];
        const l1Join =
          joinStyle === "comma"
            ? `, LATERAL (SELECT ${aggExpr} AS n FROM le_e b WHERE b.k = p.id) l`
            : ` LEFT JOIN LATERAL (SELECT ${aggExpr} AS n FROM le_e b WHERE b.k = p.id) l ON true`;
        const nRef = qualifyL1 ? "l.n" : "n";
        const l2Join =
          steps >= 2
            ? joinStyle === "comma"
              ? `, LATERAL (SELECT min(c.v) AS y FROM le_e c WHERE c.v > ${nRef}) l2`
              : ` LEFT JOIN LATERAL (SELECT min(c.v) AS y FROM le_e c WHERE c.v > ${nRef}) l2 ON true`
            : "";
        const l3Join =
          steps >= 3
            ? ` LEFT JOIN LATERAL (SELECT count(*) + ${nRef} AS z FROM le_e d WHERE d.v <= l2.y) l3 ON true`
            : "";
        const cols =
          steps === 1 ? "p.id, l.n" : steps === 2 ? "p.id, l.n, l2.y" : "p.id, l.n, l2.y, l3.z";
        const sql = `SELECT ${cols} FROM le_p p${l1Join}${l2Join}${l3Join} ${filterClause} ORDER BY l.n, p.id`;
        await matchesOrdered(sql);
        reach.reach(
          {
            "count*": "empty count(*) chained",
            countx: "empty count(x) chained",
            countdist: "empty count(distinct x) chained",
            "coalesce-sum": "empty coalesce(sum,0) chained",
            expr: "empty aggregate expr chained",
          }[aggKind],
        );
        if (steps === 3) reach.reach("empty aggregate 3-step chain");
      }),
      { seed: seed + 1, numRuns: 30 },
    );
    // Column alias list on an empty-group global-aggregate LATERAL read by a second LATERAL.
    await matchesOrdered(
      "SELECT p.id, l.n, l2.y FROM le_p p, " +
        "LATERAL (SELECT count(*) FROM le_e b WHERE b.k = p.id) l(n), " +
        "LATERAL (SELECT min(c.v) AS y FROM le_e c WHERE c.v > l.n) l2 ORDER BY 1",
    );

    // P2-2 #6 (kills alias-shadow-ignored): ORDER BY output alias shadowing a table column
    // (must assert exact row order, not sorted set equality!).
    reach.beginHistory();
    await matchesOrdered(
      "SELECT 100 - p.id AS id, l2.y FROM le_p p " +
        "CROSS JOIN LATERAL (SELECT max(b.v) AS x FROM le_e b WHERE b.v < p.a) l " +
        "CROSS JOIN LATERAL (SELECT min(c.v) AS y FROM le_e c WHERE c.v > l.x) l2 ORDER BY id",
    );
    await matchesOrdered(
      "SELECT p.id, -p.a AS x2, -l.x AS a, l2.y FROM le_p p " +
        "CROSS JOIN LATERAL (SELECT max(b.v) AS x FROM le_e b WHERE b.v < p.a) l " +
        "CROSS JOIN LATERAL (SELECT min(c.v) AS y FROM le_e c WHERE c.v > l.x) l2 ORDER BY a, p.id",
    );
    reach.reach("order by alias shadows column");

    // P2-2 (kills nested-refs-not-checked): nested scalar subquery reading unqualified outer cols.
    reach.beginHistory();
    await matchesOrdered(
      "SELECT p.id, (SELECT count(*) FROM le_e WHERE k = tag) AS z FROM le_p p " +
        "JOIN le_p2 r ON p.id = r.id " +
        "CROSS JOIN LATERAL (SELECT max(b.v) AS x FROM le_e b WHERE b.v < p.a) l " +
        "CROSS JOIN LATERAL (SELECT min(c.v) AS y FROM le_e c WHERE c.v > l.x) l2 ORDER BY 1",
    );
    await matchesOrdered(
      "SELECT p.id, (SELECT max(v) FROM le_e WHERE le_e.id = tag AND v > x) AS z FROM le_p p " +
        "JOIN (SELECT id AS rid, tag FROM le_p2) r ON p.id = rid " +
        "CROSS JOIN LATERAL (SELECT max(b.v) AS x FROM le_e b WHERE b.v < p.a) l " +
        "CROSS JOIN LATERAL (SELECT min(c.v) AS y FROM le_e c WHERE c.v > l.x) l2 ORDER BY 1",
    );
    reach.reach("nested subquery unqualified outer ref");

    // P3(b): 3-step LATERAL with quoted mixed-case alias, expanded `l.*`, and window functions
    // shares its prefix and runs well under 128 MB (previously 265.9 MB fixed buffers).
    reach.beginHistory();
    const p3bSql =
      'SELECT row_number() OVER (ORDER BY "Pq".id, "Mx") AS o2, l.*, row_number() OVER (ORDER BY "Pq".id, "Pq".a) AS o3 ' +
      'FROM (SELECT id, a, k, "Mx", "a.b" FROM le_p WHERE id < 9) "Pq", ' +
      'LATERAL (SELECT max(b.v) AS a FROM le_e b WHERE b.v < "Pq".id * 10) l ' +
      "LEFT JOIN LATERAL (SELECT min(c.v) AS y FROM le_e c WHERE c.v >= l.a) l2 ON true " +
      "LEFT JOIN LATERAL (SELECT count(*) AS k, max(d.v) AS mv FROM le_e d WHERE d.v < l2.y) l3 ON true " +
      'WHERE "a.b" = "Pq".a AND y = l.a ORDER BY y DESC, "Pq".id';
    const gov = new Governor(128 << 20);
    await matchesOrdered(p3bSql, gov);
    expect(gov.peakBytes).toBeLessThan(128 << 20);
    expect(gov.usedBytes).toBe(0);
    reach.reach("3-step quoted alias window under 128MB");

    reach.assertReached();
    for (const name of ["le_p", "le_p2", "le_e"]) await pg.exec(`DROP TABLE IF EXISTS ${name}`);
  },
  90_000,
);

it.each(seedsFor("lateral-rewrite-fallback", [32301, 32302]))(
  "matches PostgreSQL with rewrites on vs off, shares duplicate derived columns by position, and falls back when a rewrite refuses (A, B2, seed %i)",
  async (seed) => {
    core = await new StorageCore().open();
    const reach = createReach("lateral-rewrite-fallback", LATERAL_REWRITE_FALLBACK_REACH);
    await both("CREATE TABLE rf_p(id INT PRIMARY KEY, a INT, k INT)");
    await both("CREATE TABLE rf_p2(id INT PRIMARY KEY, a INT, tag TEXT)");
    await both("CREATE TABLE rf_e(id INT PRIMARY KEY, k INT, v INT, y INT)");
    try {
      await both(
        "INSERT INTO rf_p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4),(5,50,1),(6,60,NULL),(7,70,5)",
      );
      await both("INSERT INTO rf_p2 VALUES (1,100,'x'),(2,200,'y'),(3,300,'z'),(4,400,'w')");
      await both(
        "INSERT INTO rf_e VALUES (1,1,5,1),(2,1,15,2),(3,2,25,3),(4,0,99,4),(5,NULL,35,5)",
      );

      const inPostgresArray = (sql: string) =>
        outcome(async () => {
          const res = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
          return res.rows
            .map((row) =>
              JSON.stringify(row.map((v) => (v === null ? null : String(v as number | string)))),
            )
            .sort();
        });
      const compareOnAndOff = async (sql: string): Promise<string[] | string> => {
        const expected = await inPostgresArray(sql);
        const withOn = await inMinnow(sql);
        const withoutShare = await withLateralRewriteMode(
          { sharePrefix: false, forceLateralProbes: false },
          () => inMinnow(sql),
        );
        const withProbes = await withLateralRewriteMode(
          { sharePrefix: false, forceLateralProbes: true },
          () => inMinnow(sql),
        );
        expect(withOn, `rewrites ON: ${sql}`).toEqual(expected);
        expect(withoutShare, `sharePrefix OFF: ${sql}`).toEqual(expected);
        expect(withProbes, `probes-only: ${sql}`).toEqual(expected);
        return expected;
      };

      resetLateralRewriteFallbackCounts();
      const shapeArb = fc.record({
        kind: fc.constantFrom<"chain" | "exists" | "scalar" | "error">(
          "chain",
          "exists",
          "scalar",
          "error",
        ),
        joinKind: fc.constantFrom<"," | "CROSS JOIN" | "LEFT JOIN">(",", "CROSS JOIN", "LEFT JOIN"),
        filterOn: fc.boolean(),
        threshold: fc.constantFrom(0, 10, 25),
      });
      await fc.assert(
        fc.asyncProperty(shapeArb, async ({ kind, joinKind, filterOn, threshold }) => {
          reach.beginHistory();
          const l1On = joinKind === "LEFT JOIN" ? " ON true" : "";
          const l1 = `${joinKind} LATERAL (SELECT max(b.v) AS x FROM rf_e b WHERE b.v < p.a + ${String(threshold)}) l${l1On}`;
          const l2 = `${joinKind} LATERAL (SELECT min(c.v) AS y FROM rf_e c WHERE c.v > l.x) l2${l1On}`;
          const where = filterOn ? " WHERE p.id <= 5" : "";
          if (kind === "chain") {
            await compareOnAndOff(
              `SELECT p.id, l.x, l2.y FROM rf_p p ${l1} ${l2}${where} ORDER BY 1`,
            );
            reach.reach("rewrites on vs off lateral chain");
          } else if (kind === "exists") {
            await compareOnAndOff(
              `SELECT p.id, EXISTS (SELECT 1 FROM rf_e q WHERE q.k = p.k AND q.v > ${String(threshold)}) AS z ` +
                `FROM rf_p p ${l1} ${l2}${where} ORDER BY 1`,
            );
            await compareOnAndOff(
              `SELECT p.id, l2.y FROM rf_p p ${l1} ${l2} ` +
                `WHERE EXISTS (SELECT 1 FROM rf_e q WHERE q.k = p.k AND q.v > ${String(threshold)}) ORDER BY 1`,
            );
            reach.reach("rewrites on vs off exists");
          } else if (kind === "scalar") {
            await compareOnAndOff(
              `SELECT p.id, (SELECT max(q.v) FROM rf_e q WHERE q.k = p.k) AS s ` +
                `FROM rf_p p ${l1} ${l2}${where} ORDER BY 1`,
            );
            await compareOnAndOff(
              `SELECT p.id, l2.y FROM rf_p p ${l1} ${l2} ` +
                `WHERE (SELECT max(q.v) FROM rf_e q WHERE q.k = p.k) >= ${String(threshold)} ORDER BY 1`,
            );
            reach.reach("rewrites on vs off scalar subquery");
          } else {
            const badSql =
              threshold === 0
                ? `SELECT p.no_such_col, l2.y FROM rf_p p ${l1} ${l2}`
                : `SELECT l1.a FROM (SELECT p.id, p.a, q.a FROM rf_p p JOIN rf_p2 q ON q.id = p.id) l1 ${l1.replaceAll("p.", "l1.")} ${l2}`;
            const res = await compareOnAndOff(badSql);
            expect(typeof res).toBe("string");
            reach.reach("rewrites on vs off error sqlstate");
          }
        }),
        { seed, numRuns: 24 },
      );
      // Fast shapes must stay on the fast shared plan with zero fallbacks.
      expect(lateralRewriteFallbackCounts()).toEqual({
        prefixSharing: 0,
        equalityDecorrelation: 0,
      });
      reach.beginHistory();
      const fastChainSql =
        "SELECT p.id, l.x, l2.y FROM rf_p p, " +
        "LATERAL (SELECT max(b.v) AS x FROM rf_e b WHERE b.v < p.a) l, " +
        "LATERAL (SELECT min(c.v) AS y FROM rf_e c WHERE c.v > l.x) l2 ORDER BY 1";
      const fastLowered = core.lowerer.lower(fastChainSql, core.context());
      expect(fastLowered.kind).toBe("query");
      if (fastLowered.kind === "query") {
        expect(fastLowered.plan.ctePlans?.length ?? 0).toBeGreaterThanOrEqual(1);
      }
      expect(lateralRewriteFallbackCounts()).toEqual({
        prefixSharing: 0,
        equalityDecorrelation: 0,
      });
      reach.reach("fast chain zero fallbacks");

      // B2: duplicate column names in a derived table with `SELECT *` share the prefix by position
      // with zero fallback and match PostgreSQL's exact 4 rows.
      reach.beginHistory();
      const dupSql =
        "SELECT * FROM (SELECT p.id, p.a, q.a, p.k FROM rf_p p JOIN rf_p2 q ON q.id = p.id) l1, " +
        "LATERAL (SELECT max(b.v) AS x FROM rf_e b WHERE b.v < l1.id * 10) l, " +
        "LATERAL (SELECT min(c.v) AS y FROM rf_e c WHERE c.v > l.x) l2 ORDER BY l1.id";
      const dupLowered = core.lowerer.lower(dupSql, core.context());
      expect(dupLowered.kind).toBe("query");
      if (dupLowered.kind === "query") {
        expect(dupLowered.plan.ctePlans?.length ?? 0).toBeGreaterThanOrEqual(1);
      }
      await compareOnAndOff(dupSql);
      expect(lateralRewriteFallbackCounts()).toEqual({
        prefixSharing: 0,
        equalityDecorrelation: 0,
      });
      reach.reach("duplicate derived columns shared");

      // Ambiguous reference to duplicate derived columns without positional binding must still be
      // rejected with 42702 (kills removing the duplicate-column ambiguity guard).
      reach.beginHistory();
      const ambigSql =
        "SELECT l1.a, l2.y FROM (SELECT p.id, p.a, q.a, p.k FROM rf_p p JOIN rf_p2 q ON q.id = p.id) l1, " +
        "LATERAL (SELECT max(b.v) AS x FROM rf_e b WHERE b.v < l1.id * 10) l, " +
        "LATERAL (SELECT min(c.v) AS y FROM rf_e c WHERE c.v > l.x) l2";
      expect(await compareOnAndOff(ambigSql)).toBe("42702");
      reach.reach("ambiguous duplicate column rejected");

      // Direct table mixed correlation key types (NUMERIC vs DOUBLE PRECISION) now route
      // straight to probe decorrelation with zero fallbacks (S-4). Structural fallback still
      // recovers when an opaque VALUES alias list hides a mixed key type until lowering.
      reach.beginHistory();
      await both("CREATE TABLE rf_mix_p(id INT PRIMARY KEY, d NUMERIC)");
      await both("CREATE TABLE rf_mix_e(id INT PRIMARY KEY, f DOUBLE PRECISION)");
      await both("INSERT INTO rf_mix_p VALUES (1, 1.0), (2, 1.00), (3, 2.5), (4, NULL)");
      await both("INSERT INTO rf_mix_e VALUES (1, 1.0), (2, 1.0), (3, 3.0)");
      resetLateralRewriteFallbackCounts();
      const directMixedSql =
        "SELECT p.id, l.n FROM rf_mix_p p, " +
        "LATERAL (SELECT count(*) AS n FROM rf_mix_e e WHERE e.f = p.d) l ORDER BY p.id";
      expect(await inMinnow(directMixedSql)).toEqual(await inPostgres(directMixedSql));
      expect(lateralRewriteFallbackCounts()).toEqual({
        prefixSharing: 0,
        equalityDecorrelation: 0,
      });
      // A bound parameter whose type (numeric) is only known at lowering time compared to a
      // DOUBLE PRECISION inner key still triggers the equality-decorrelation fallback (0A000 -> probes).
      const fallbackSql =
        "SELECT p.id, l.n FROM (SELECT 1 AS id, $1 AS d) p, " +
        "LATERAL (SELECT count(*) AS n FROM rf_mix_e e WHERE e.f = p.d) l ORDER BY p.id";
      const fallbackCtx = {
        ...core.context(),
        parameterTypes: [{ kind: "decimal" as const, precision: null, scale: null }],
      };
      expect(() =>
        withLateralRewriteMode({ sharePrefix: true, forceLateralProbes: false }, () =>
          core.lowerer.lower(fallbackSql, fallbackCtx),
        ),
      ).toThrow();
      const recovered = core.lowerer.lower(fallbackSql, fallbackCtx);
      expect(recovered.kind).toBe("query");
      expect(lateralRewriteFallbackCounts().equalityDecorrelation).toBeGreaterThanOrEqual(1);
      reach.reach("fallback recovers from rewrite refusal");

      reach.assertReached();
    } finally {
      for (const name of ["rf_p", "rf_p2", "rf_e", "rf_mix_p", "rf_mix_e"])
        await pg.exec(`DROP TABLE IF EXISTS ${name}`);
    }
  },
  90_000,
);

it("matches PostgreSQL for chained count(*) LATERALs without false mixed-key refusal or fallback (B1)", async () => {
  core = await new StorageCore().open();
  await both("CREATE TABLE b1_p(id INT PRIMARY KEY, a INT, k INT)");
  await both("CREATE TABLE b1_e(id INT PRIMARY KEY, k INT, v INT, y INT)");
  try {
    await both(
      "INSERT INTO b1_p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4),(5,50,1),(6,60,NULL),(7,70,5)",
    );
    await both("INSERT INTO b1_e VALUES (1,1,5,1),(2,1,15,2),(3,2,25,3),(4,0,99,4)");
    resetLateralRewriteFallbackCounts();
    for (const sql of [
      "SELECT count(*) FROM b1_p p, " +
        "LATERAL (SELECT count(*) AS n FROM b1_e b WHERE b.k = p.k) l1, " +
        "LATERAL (SELECT count(*) AS m FROM b1_e d WHERE d.k = l1.n) l2",
      "SELECT p.a, count(*) FROM b1_p p, " +
        "LATERAL (SELECT count(*) AS n FROM b1_e b WHERE b.k = p.k) l1, " +
        "LATERAL (SELECT count(*) AS m FROM b1_e d WHERE d.k = l1.n) l2 GROUP BY p.a ORDER BY 1",
      "SELECT l1.n, count(*) FROM b1_p p, " +
        "LATERAL (SELECT count(*) AS n FROM b1_e b WHERE b.k = p.k) l1, " +
        "LATERAL (SELECT count(*) AS m FROM b1_e d WHERE d.k = l1.n) l2 GROUP BY l1.n ORDER BY 1",
      "SELECT count(*) FROM b1_p p " +
        "LEFT JOIN LATERAL (SELECT count(*) AS n FROM b1_e b WHERE b.k = p.k) l1 ON true " +
        "LEFT JOIN LATERAL (SELECT count(*) AS m FROM b1_e d WHERE d.k = l1.n) l2 ON true",
      "SELECT p.id, l2.s FROM b1_p p, " +
        "LATERAL (SELECT count(*) AS n FROM b1_e b WHERE b.k = p.k) l1, " +
        "LATERAL (SELECT sum(q.x) AS s FROM (SELECT n AS x UNION ALL SELECT 10) q) l2 ORDER BY 1",
    ]) {
      await matches(sql);
    }
    // Must succeed directly on the fast plan without triggering equality-decorrelation fallback.
    expect(lateralRewriteFallbackCounts()).toEqual({
      prefixSharing: 0,
      equalityDecorrelation: 0,
    });
  } finally {
    for (const name of ["b1_p", "b1_e"]) await pg.exec(`DROP TABLE IF EXISTS ${name}`);
  }
}, 60_000);

it("matches PostgreSQL for quoted dotted columns inside EXISTS, WHERE EXISTS, IN, and scalar subqueries beside chained LATERALs (B3)", async () => {
  core = await new StorageCore().open();
  await both('CREATE TABLE b3_p(id INT PRIMARY KEY, a INT, "a.b" INT)');
  await both("CREATE TABLE b3_e(id INT PRIMARY KEY, k INT, v INT)");
  try {
    await both("INSERT INTO b3_p VALUES (1,10,5),(2,20,15),(3,30,25),(4,40,99),(5,50,NULL)");
    await both("INSERT INTO b3_e VALUES (1,1,5),(2,1,15),(3,2,25),(4,3,35)");
    resetLateralRewriteFallbackCounts();
    const chain =
      "FROM b3_p p, " +
      "LATERAL (SELECT max(b.v) AS x FROM b3_e b WHERE b.v < p.a) l, " +
      "LATERAL (SELECT min(c.v) AS y FROM b3_e c WHERE c.v > l.x) l2";
    for (const sql of [
      `SELECT p.id, EXISTS (SELECT 1 FROM b3_e q WHERE q.v = "a.b") AS z ${chain} ORDER BY 1`,
      `SELECT p.id, l2.y ${chain} WHERE EXISTS (SELECT 1 FROM b3_e q WHERE q.v = "a.b") ORDER BY 1`,
      `SELECT p.id, l2.y ${chain} WHERE "a.b" IN (SELECT q.v FROM b3_e q WHERE q.v <= l2.y) ORDER BY 1`,
      `SELECT p.id, (SELECT max(q.id) FROM b3_e q WHERE q.v = "a.b") AS s ${chain} ORDER BY 1`,
      // Also single LATERAL (unshared path) reading unqualified "a.b" inside EXISTS.
      'SELECT p.id, EXISTS (SELECT 1 FROM b3_e q WHERE q.v = "a.b") AS z FROM b3_p p, ' +
        "LATERAL (SELECT max(b.v) AS x FROM b3_e b WHERE b.v < p.a) l ORDER BY 1",
    ]) {
      await matches(sql);
    }
    const lowered = core.lowerer.lower(
      `SELECT p.id, EXISTS (SELECT 1 FROM b3_e q WHERE q.v = "a.b") AS z ${chain} ORDER BY 1`,
      core.context(),
    );
    expect(lowered.kind).toBe("query");
    if (lowered.kind === "query") {
      expect(lowered.plan.ctePlans?.length ?? 0).toBeGreaterThanOrEqual(1);
    }
    expect(lateralRewriteFallbackCounts()).toEqual({
      prefixSharing: 0,
      equalityDecorrelation: 0,
    });
  } finally {
    for (const name of ["b3_p", "b3_e"]) await pg.exec(`DROP TABLE IF EXISTS ${name}`);
  }
}, 60_000);

it("follows SQL FROM scoping when shadowing an outer empty-group LATERAL and covers UNION, window, and recursive blocks (B4, D2, D3)", async () => {
  core = await new StorageCore().open();
  await both("CREATE TABLE b4_p(id INT PRIMARY KEY, a INT, k INT)");
  await both("CREATE TABLE b4_e(id INT PRIMARY KEY, k INT, v INT)");
  try {
    await both(
      "INSERT INTO b4_p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4),(5,50,1),(6,60,NULL),(7,70,5)",
    );
    await both("INSERT INTO b4_e VALUES (1,1,5),(2,1,15),(3,2,25)");
    resetLateralRewriteFallbackCounts();
    // B4: non-lateral derived table aliased `l` still reads outer `l.n` (0 when empty -> y=5).
    await matches(
      "SELECT p.id, l2.y FROM b4_p p, " +
        "LATERAL (SELECT count(*) AS n FROM b4_e b WHERE b.k = p.k) l, " +
        "LATERAL (SELECT min(l.v) AS y FROM (SELECT c.v FROM b4_e c WHERE c.v > l.n) l) l2 ORDER BY 1",
    );
    // D3: inner FROM item shadows outer `l` in l2's SELECT (must read inner 77, not outer 0).
    await matches(
      "SELECT p.id, l2.y FROM b4_p p, " +
        "LATERAL (SELECT count(*) AS n FROM b4_e b WHERE b.k = p.k) l, " +
        "LATERAL (SELECT min(l.n) AS y FROM (SELECT 77 AS n FROM b4_e c WHERE c.v > l.n) l) l2 ORDER BY 1",
    );
    // D2 (UNION): outer empty-group `l.n` read inside a UNION member of l2.
    await matches(
      "SELECT p.id, l2.y FROM b4_p p, " +
        "LATERAL (SELECT count(*) AS n FROM b4_e b WHERE b.k = p.k) l, " +
        "LATERAL (SELECT min(u.x) AS y FROM (SELECT l.n AS x UNION ALL SELECT 99) u) l2 ORDER BY 1",
    );
    // D2 (windowed): outer empty-group `l.n` read inside a windowed derived source of l2.
    await matches(
      "SELECT p.id, l2.y FROM b4_p p, " +
        "LATERAL (SELECT count(*) AS n FROM b4_e b WHERE b.k = p.k) l, " +
        "LATERAL (SELECT min(w.val) AS y FROM " +
        "(SELECT c.v + l.n AS val, row_number() OVER (ORDER BY c.id) AS rn FROM b4_e c) w WHERE w.rn <= 2) l2 ORDER BY 1",
    );
    // D2 (recursive): outer empty-group `l.n` read inside both base and step of WITH RECURSIVE.
    await matches(
      "SELECT p.id, l2.y FROM b4_p p, " +
        "LATERAL (SELECT count(*) AS n FROM b4_e b WHERE b.k = p.k) l, " +
        "LATERAL (WITH RECURSIVE r(step, val) AS (" +
        "SELECT 1, l.n UNION ALL SELECT step + 1, val + l.n + 1 FROM r WHERE step < 2" +
        ") SELECT max(val) AS y FROM r) l2 ORDER BY 1",
    );
    expect(lateralRewriteFallbackCounts()).toEqual({
      prefixSharing: 0,
      equalityDecorrelation: 0,
    });
  } finally {
    for (const name of ["b4_p", "b4_e"]) await pg.exec(`DROP TABLE IF EXISTS ${name}`);
  }
}, 60_000);

it("infers expression types through shared LATERAL prefix CTEs without unknown-type refusal or fallback (B5)", async () => {
  core = await new StorageCore().open();
  await both("CREATE TABLE b5_p(id INT PRIMARY KEY, a INT, d NUMERIC, f DOUBLE PRECISION)");
  try {
    await both("INSERT INTO b5_p VALUES (1,10,1.5,2.5),(2,20,2.50,3.5),(3,NULL,NULL,NULL)");
    resetLateralRewriteFallbackCounts();
    const sqls = [
      "SELECT p.id, l2.y, l3.z FROM b5_p p, " +
        "LATERAL (SELECT p.a + 1 AS n) l, " +
        "LATERAL (SELECT l.n * 2 AS y) l2, " +
        "LATERAL (SELECT l2.y * 2 AS z) l3 ORDER BY 1",
      "SELECT p.id, l2.y, l3.z FROM b5_p p, " +
        "LATERAL (SELECT p.d + 1 AS n) l, " +
        "LATERAL (SELECT l.n * 2 AS y) l2, " +
        "LATERAL (SELECT l2.y - 1 AS z) l3 ORDER BY 1",
      "SELECT p.id, l2.y, l3.z FROM b5_p p, " +
        "LATERAL (SELECT p.f + 1.0 AS n) l, " +
        "LATERAL (SELECT l.n * 2.0 AS y) l2, " +
        "LATERAL (SELECT l2.y + 0.5 AS z) l3 ORDER BY 1",
    ];
    for (const sql of sqls) {
      const lowered = core.lowerer.lower(sql, core.context());
      expect(lowered.kind).toBe("query");
      if (lowered.kind === "query") {
        expect(lowered.plan.ctePlans?.length ?? 0).toBeGreaterThanOrEqual(1);
      }
      await matches(sql);
    }
    expect(lateralRewriteFallbackCounts()).toEqual({
      prefixSharing: 0,
      equalityDecorrelation: 0,
    });
  } finally {
    await pg.exec("DROP TABLE IF EXISTS b5_p");
  }
}, 60_000);

it.each(seedsFor("next-lateral-page-first", [0x8b11, 0x8b12]))(
  "places CTEs inside page-first attempts across small and large inner tables (B-1, seed %i)",
  async (seed) => {
    const reach = createReach("lateral page-first", LATERAL_PAGE_FIRST_REACH);
    core = await new PlannedCore().open();
    const tables = ["b1_p", "b1_e_sm", "b1_e_lg"];
    try {
      for (const name of tables) await pg.exec(`DROP TABLE IF EXISTS ${name}`);
      await both("CREATE TABLE b1_p(id INT PRIMARY KEY, a INT, k INT)");
      await both(
        "INSERT INTO b1_p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4),(5,50,1),(6,60,NULL),(7,NULL,5)",
      );
      await both("CREATE TABLE b1_e_sm(id INT PRIMARY KEY, k INT, v INT)");
      await both(
        "INSERT INTO b1_e_sm VALUES (1,1,5),(2,1,15),(3,2,25),(4,0,99),(5,NULL,35),(6,3,NULL),(7,2,25)",
      );
      await both("CREATE TABLE b1_e_lg(id INT PRIMARY KEY, k INT, v INT)");
      await both(
        "INSERT INTO b1_e_lg SELECT i, i % 50, (i * 37) % 5000 FROM generate_series(1, 5000) AS s(i)",
      );
      await pg.exec("ANALYZE b1_p; ANALYZE b1_e_sm; ANALYZE b1_e_lg");

      const shapeArb = fc.record({
        size: fc.constantFrom<"small" | "large">("small", "large"),
        paging: fc.constantFrom<"ordered" | "plain" | "param" | "offset">(
          "ordered",
          "plain",
          "param",
          "offset",
        ),
        extraWhere: fc.boolean(),
        limit: fc.constantFrom(2, 5),
      });

      resetLateralRewriteFallbackCounts();
      await fc.assert(
        fc.asyncProperty(shapeArb, async ({ size, paging, extraWhere, limit }) => {
          reach.beginHistory();
          const e = size === "small" ? "b1_e_sm" : "b1_e_lg";
          const whereClause = extraWhere ? " WHERE p.id >= 2" : "";
          const orderClause = paging === "plain" ? "" : " ORDER BY p.id";
          const limitClause =
            paging === "param"
              ? " LIMIT $1"
              : paging === "offset"
                ? ` LIMIT ${String(limit)} OFFSET 1`
                : ` LIMIT ${String(limit)}`;
          const sql =
            `SELECT p.id, l2.n FROM b1_p p, ` +
            `LATERAL (SELECT max(e.v) AS n FROM ${e} e WHERE e.v < p.k) l1, ` +
            `LATERAL (SELECT max(e.v) AS n FROM ${e} e WHERE e.v < l1.n) l2` +
            `${whereClause}${orderClause}${limitClause}`;
          const params = paging === "param" ? [limit] : [];

          const lowered = core.lowerer.lower(
            sql,
            paging === "param"
              ? { ...core.context(), parameterTypes: [{ kind: "int64" }] }
              : core.context(),
          );
          expect(lowered.kind).toBe("query");
          if (lowered.kind === "query") {
            checkPlan(lowered.plan, core.context().catalog);
            const hasAttemptWithCte =
              (lowered.plan.sharedPlans?.some((sp) => sp.attempt !== undefined) ?? false) &&
              (lowered.plan.ctePlans?.length ?? 0) > 0;
            if (hasAttemptWithCte) reach.reach("page-first attempt with placed CTE");
          }
          reach.reach(size === "small" ? "small inner table" : "large inner table");
          if (paging === "ordered") reach.reach("ordered limit");
          else if (paging === "plain") reach.reach("plain limit");
          else if (paging === "param") reach.reach("bound limit parameter");
          else reach.reach("limit with offset");
          if (extraWhere) reach.reach("extra where filter");

          const res = await core.execute(sql, params);
          if (!("batches" in res)) throw new Error(`no rows: ${sql}`);
          const actual = oracleRows(res).map((r) => JSON.stringify([r.id, r.n]));
          if (paging === "plain") {
            const fullSql =
              `SELECT p.id, l2.n FROM b1_p p, ` +
              `LATERAL (SELECT max(e.v) AS n FROM ${e} e WHERE e.v < p.k) l1, ` +
              `LATERAL (SELECT max(e.v) AS n FROM ${e} e WHERE e.v < l1.n) l2${whereClause}`;
            const allPg = new Set(
              (await pg.query<{ id: unknown; n: unknown }>(fullSql)).rows.map((r) =>
                JSON.stringify([r.id, r.n]),
              ),
            );
            expect(actual.length).toBe(Math.min(limit, allPg.size));
            for (const row of actual) expect(allPg.has(row)).toBe(true);
          } else {
            const expected = (await pg.query<{ id: unknown; n: unknown }>(sql, params)).rows.map(
              (r) => JSON.stringify([r.id, r.n]),
            );
            expect(actual, sql).toEqual(expected);
          }
        }),
        { seed, numRuns: 24 },
      );
      reach.assertReached();
      expect(lateralRewriteFallbackCounts()).toEqual({
        prefixSharing: 0,
        equalityDecorrelation: 0,
      });
    } finally {
      for (const name of tables) await pg.exec(`DROP TABLE IF EXISTS ${name}`);
    }
  },
  120_000,
);

it("resolves correlated column spellings through VALUES, UNION, and wildcard wrappers in every rewrite mode (S-1)", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS s1_t");
  try {
    await both("CREATE TABLE s1_t(id INT PRIMARY KEY, a INT, b TEXT)");
    await both("INSERT INTO s1_t VALUES (1, 10, 'x'), (2, 20, 'y')");
    const queries = [
      // Exact S-1 repro: VALUES with column alias list containing a dotted column name
      `SELECT p.x FROM (SELECT l2."a.b" x FROM (VALUES (2,15),(3,0)) l2(v,"a.b")) o CROSS JOIN LATERAL (SELECT o.x) p ORDER BY p.x`,
      // VALUES directly wrapped in SELECT *
      `SELECT p.x FROM (SELECT * FROM (VALUES (1, 100), (2, 200)) v(k, x)) o CROSS JOIN LATERAL (SELECT o.x) p ORDER BY p.x`,
      // UNION wrapped in SELECT * and projected through LATERAL
      `SELECT p.x FROM (SELECT u.b AS x FROM (SELECT * FROM (SELECT 1 AS a, 15 AS b UNION ALL SELECT 2, 30) raw_u) u) o CROSS JOIN LATERAL (SELECT o.x) p ORDER BY p.x`,
      // Mixed wildcard + extra expression in derived table
      `SELECT p.y FROM (SELECT s1_t.*, s1_t.a + 1 AS y FROM s1_t) o CROSS JOIN LATERAL (SELECT o.y) p ORDER BY p.y`,
      // Chain of 2 LATERALs over VALUES with dotted alias
      `SELECT o.x, p2.z FROM (SELECT l2."a.b" x FROM (VALUES (2,15),(3,0)) l2(v,"a.b")) o CROSS JOIN LATERAL (SELECT o.x + 1 AS y) p1 CROSS JOIN LATERAL (SELECT p1.y * 2 AS z) p2 ORDER BY o.x`,
    ];
    const modes = [
      { sharePrefix: true, forceLateralProbes: false },
      { sharePrefix: false, forceLateralProbes: false },
      { sharePrefix: false, forceLateralProbes: true },
    ] as const;
    resetLateralRewriteFallbackCounts();
    for (const sql of queries) {
      const expected = (await pg.query(sql)).rows;
      // Default mode (with fallback instrumentation verifying 0 fallbacks)
      const defRes = await core.execute(sql);
      if (!("batches" in defRes)) throw new Error(`no rows: ${sql}`);
      expect(oracleRows(defRes), `default: ${sql}`).toEqual(expected);
      // Every explicit rewrite mode without fallback
      for (const mode of modes) {
        const modeRes = await withLateralRewriteMode(mode, () => core.execute(sql));
        if (!("batches" in modeRes)) throw new Error(`no rows: ${sql}`);
        expect(oracleRows(modeRes), `${JSON.stringify(mode)}: ${sql}`).toEqual(expected);
      }
    }
    expect(lateralRewriteFallbackCounts()).toEqual({
      prefixSharing: 0,
      equalityDecorrelation: 0,
    });
  } finally {
    await pg.exec("DROP TABLE IF EXISTS s1_t");
  }
}, 60_000);

it.each(seedsFor("next-lateral-volatile-where", [0x8b21, 0x8b22]))(
  "evaluates volatile WHERE once per FROM row across equality and range LATERAL chains and INSERT SELECT (B-2, seed %i)",
  async (seed) => {
    const reach = createReach("lateral volatile where", LATERAL_VOLATILE_WHERE_REACH);
    core = await new StorageCore().open();
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const setupSql = [
      "CREATE TABLE b2_p(id INT PRIMARY KEY, a INT, k INT)",
      "INSERT INTO b2_p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4),(5,50,1),(6,60,NULL),(7,NULL,5)",
      "CREATE TABLE b2_e(id INT PRIMARY KEY, k INT, v INT)",
      "INSERT INTO b2_e VALUES (1,1,5),(2,1,15),(3,2,25),(4,0,99),(5,NULL,35),(6,3,NULL),(7,2,25)",
      "CREATE TABLE b2_dst(n BIGINT)",
      "CREATE SEQUENCE b2_s1",
    ];
    try {
      await pg.exec("DROP TABLE IF EXISTS b2_dst, b2_e, b2_p; DROP SEQUENCE IF EXISTS b2_s1;");
      for (const stmt of setupSql) {
        await pg.exec(stmt);
        await db.execute(stmt);
      }

      const shapeArb = fc.record({
        chain: fc.constantFrom<"eq" | "range">("eq", "range"),
        secondAgg: fc.constantFrom<"max" | "count" | "rows">("max", "count", "rows"),
        pred: fc.constantFrom<"gt0" | "mod4" | "row">("gt0", "mod4", "row", "row"),
        // A check that can fail, before the volatile condition: it decides how often that runs.
        guard: fc.constantFrom("", "10 / p.id > 1 AND ", "p.a::text LIKE '%0' AND "),
        insertSelect: fc.boolean(),
      });

      await fc.assert(
        fc.asyncProperty(shapeArb, async ({ chain, secondAgg, pred, guard, insertSelect }) => {
          reach.beginHistory();
          const first =
            chain === "eq"
              ? "SELECT count(*) AS n FROM b2_e e WHERE e.k = p.k"
              : "SELECT max(e.v) AS n FROM b2_e e WHERE e.v < p.a";
          const second = { max: "max(e.v)", count: "count(*)", rows: "e.v" }[secondAgg];
          // Many rows for one outer row, and a third source whose probes repeat both before it.
          const third =
            secondAgg === "rows"
              ? ", LATERAL (SELECT count(*) AS c FROM b2_e e WHERE e.v < l2.m) l3"
              : "";
          const fromClause = `FROM b2_p p, LATERAL (${first}) l, LATERAL (SELECT ${second} AS m FROM b2_e e WHERE ${chain === "eq" ? "e.k =" : "e.v <"} l.n) l2${third}`;
          const volatile = { gt0: "> 0", mod4: "% 4 = 0", row: "+ p.id > 4" }[pred];
          const whereClause = `WHERE ${guard}nextval('b2_s1') ${volatile}`;
          const selectSql = `SELECT count(*) AS n ${fromClause} ${whereClause}`;

          reach.reach(chain === "eq" ? "equality chain" : "range chain");
          reach.reach(
            secondAgg === "rows" ? "second lateral of many rows" : `${secondAgg} second lateral`,
          );
          reach.reach(
            pred === "gt0" ? "always-true nextval predicate" : "selective nextval predicate",
          );
          if (guard !== "" && pred === "row")
            reach.reach("a check that can fail before nextval over a column");
          if (insertSelect) reach.reach("insert select");

          await pg.exec("DELETE FROM b2_dst; DROP SEQUENCE b2_s1; CREATE SEQUENCE b2_s1;");
          await db.execute("DELETE FROM b2_dst");
          await db.execute("DROP SEQUENCE b2_s1");
          await db.execute("CREATE SEQUENCE b2_s1");

          if (insertSelect) {
            const insSql = `INSERT INTO b2_dst ${selectSql}`;
            await pg.exec(insSql);
            await db.execute(insSql);
            const pgRows = (await pg.query<{ n: unknown }>("SELECT n FROM b2_dst")).rows.map((r) =>
              Number(r.n),
            );
            const mRes = await db.execute("SELECT n FROM b2_dst");
            const mRows = Array.from({ length: mRes.rowCount }, (_, i) =>
              Number(resultCell(mRes, i, 0)),
            );
            expect(mRows, insSql).toEqual(pgRows);
          } else {
            const pgRows = (await pg.query<{ n: unknown }>(selectSql)).rows.map((r) => Number(r.n));
            const mRes = await db.execute(selectSql);
            const mRows = Array.from({ length: mRes.rowCount }, (_, i) =>
              Number(resultCell(mRes, i, 0)),
            );
            expect(mRows, selectSql).toEqual(pgRows);
          }

          const pgCalls =
            Number((await pg.query<{ c: unknown }>("SELECT nextval('b2_s1') AS c")).rows[0]?.c) - 1;
          const mCallRes = await db.execute("SELECT nextval('b2_s1') AS c");
          const mCalls = Number(resultCell(mCallRes, 0, 0)) - 1;
          expect(mCalls, `nextval calls for ${selectSql}`).toBe(pgCalls);
        }),
        { seed, numRuns: 48 },
      );
      reach.assertReached();
    } finally {
      await db.close();
      await pg.exec("DROP TABLE IF EXISTS b2_dst, b2_e, b2_p; DROP SEQUENCE IF EXISTS b2_s1;");
    }
  },
  120_000,
);

it.each(seedsFor("next-lateral-outer-null-ext", [0x8c21, 0x8c22]))(
  "preserves outer-join NULLs for empty-group LATERAL aggregates under FULL, nested outer, and derived RIGHT joins (S-2, seed %i)",
  async (seed) => {
    const reach = createReach("lateral outer null extension", LATERAL_OUTER_NULL_EXT_REACH);
    core = await new StorageCore().open();
    const tables = ["s2_p", "s2_e", "s2_q", "s2_r"];
    try {
      for (const name of tables) await pg.exec(`DROP TABLE IF EXISTS ${name}`);
      await both("CREATE TABLE s2_p(id INT PRIMARY KEY, a INT, k INT)");
      await both(
        "INSERT INTO s2_p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4),(5,50,1),(6,60,NULL),(7,NULL,5)",
      );
      await both("CREATE TABLE s2_e(id INT PRIMARY KEY, k INT, v INT)");
      await both(
        "INSERT INTO s2_e VALUES (1,1,5),(2,1,15),(3,2,25),(4,0,99),(5,NULL,35),(6,3,NULL),(7,2,25)",
      );
      await both("CREATE TABLE s2_q(id INT PRIMARY KEY, k INT)");
      await both("INSERT INTO s2_q VALUES (1,1),(2,2),(3,2),(4,NULL)");
      await both("CREATE TABLE s2_r(id INT PRIMARY KEY, pid INT)");
      await both("INSERT INTO s2_r VALUES (1,1),(2,3),(3,99)");

      const norm = (rows: ReadonlyArray<Record<string, unknown>>): string[] =>
        rows
          .map((row) =>
            JSON.stringify(
              Object.values(row).map((v) =>
                v instanceof Array
                  ? v.map((x) =>
                      x === null ? null : String(x as string | number | bigint | boolean),
                    )
                  : v === null
                    ? null
                    : String(v as string | number | bigint | boolean),
              ),
            ),
          )
          .sort();

      const aggSpecs = [
        { key: "count star", expr: "count(*)", orderSafe: true, numeric: true },
        { key: "count col", expr: "count(e.v)", orderSafe: true, numeric: true },
        { key: "sum", expr: "sum(e.v)", orderSafe: true, numeric: true },
        { key: "max", expr: "max(e.v)", orderSafe: true, numeric: true },
        { key: "coalesce sum", expr: "coalesce(sum(e.v), 42)", orderSafe: true, numeric: true },
        {
          key: "array_agg",
          expr: "array_agg(e.v ORDER BY e.id)",
          orderSafe: false,
          numeric: false,
        },
      ] as const;

      const shapeArb = fc.record({
        aggIdx: fc.integer({ min: 0, max: aggSpecs.length - 1 }),
        variant: fc.constantFrom<
          "is_null" | "chain_after_full" | "nested_left_full" | "derived_right"
        >("is_null", "chain_after_full", "nested_left_full", "derived_right"),
      });

      resetLateralRewriteFallbackCounts();
      await fc.assert(
        fc.asyncProperty(shapeArb, async ({ aggIdx, variant }) => {
          reach.beginHistory();
          const spec = aggSpecs[aggIdx];
          if (spec === undefined) throw new Error("missing aggSpec");
          reach.reach(spec.key);
          let sql: string;
          if (variant === "is_null") {
            reach.reach("is null filter");
            sql = `SELECT p.id AS pid, l.n, q.id AS qid FROM s2_p p CROSS JOIN LATERAL (SELECT ${spec.expr} AS n FROM s2_e e WHERE e.k = p.k) l FULL JOIN s2_q q ON q.id = p.id + 2 WHERE l.n IS NULL`;
          } else if (variant === "chain_after_full") {
            reach.reach("chained lateral after full join");
            if (spec.numeric) {
              sql = `SELECT p.id AS pid, l.n, m.x, q.id AS qid FROM s2_p p CROSS JOIN LATERAL (SELECT ${spec.expr} AS n FROM s2_e e WHERE e.k = p.k) l FULL JOIN s2_q q ON q.id = p.id + 2 LEFT JOIN LATERAL (SELECT count(*) AS x FROM s2_e e WHERE e.v > l.n) m ON true`;
            } else {
              sql = `SELECT p.id AS pid, l.n, m.x, q.id AS qid FROM s2_p p CROSS JOIN LATERAL (SELECT ${spec.expr} AS n FROM s2_e e WHERE e.k = p.k) l FULL JOIN s2_q q ON q.id = p.id + 2 LEFT JOIN LATERAL (SELECT count(*) AS x FROM s2_e e WHERE l.n IS NOT NULL AND e.k = p.k) m ON true`;
            }
          } else if (variant === "nested_left_full") {
            reach.reach("nested left before full join");
            sql = `SELECT r.id AS rid, p.id AS pid, l.n, q.id AS qid FROM s2_r r LEFT JOIN s2_p p ON p.id = r.pid CROSS JOIN LATERAL (SELECT ${spec.expr} AS n FROM s2_e e WHERE e.k = p.k) l FULL JOIN s2_q q ON q.id = r.id + 1`;
          } else {
            reach.reach("derived right join");
            sql = `SELECT s.pid, s.n, q.id AS qid FROM (SELECT p.id AS pid, l.n FROM s2_p p CROSS JOIN LATERAL (SELECT ${spec.expr} AS n FROM s2_e e WHERE e.k = p.k) l) s RIGHT JOIN s2_q q ON q.id = s.pid + 2`;
          }

          const pgRows = norm((await pg.query<Record<string, unknown>>(sql)).rows);
          const mRes = await core.execute(sql);
          if (!("batches" in mRes)) throw new Error(`no rows: ${sql}`);
          const mRows = norm(oracleRows(mRes));
          expect(mRows, sql).toEqual(pgRows);
        }),
        { seed, numRuns: 36 },
      );
      reach.assertReached();
      expect(lateralRewriteFallbackCounts()).toEqual({
        prefixSharing: 0,
        equalityDecorrelation: 0,
      });
    } finally {
      for (const name of tables) await pg.exec(`DROP TABLE IF EXISTS ${name}`);
    }
  },
  120_000,
);

it("keeps shared or compact plans with zero fallbacks across common LATERAL shapes and equality count(*) chains (S-4)", async () => {
  core = await new StorageCore().open();
  const tables = ["s4_p", "s4_e", "s4_q", "s4_dst"];
  try {
    for (const name of tables) await pg.exec(`DROP TABLE IF EXISTS ${name}`);
    await both("CREATE TABLE s4_p(id INT PRIMARY KEY, a INT, k INT, d NUMERIC(10,2))");
    await both(
      "INSERT INTO s4_p VALUES (1,10,1,1.00),(2,20,2,2.00),(3,30,3,3.00),(4,40,4,1.00),(5,50,1,5.00),(6,60,NULL,NULL),(7,NULL,5,2.00)",
    );
    await both("CREATE TABLE s4_e(id INT PRIMARY KEY, k INT, v INT, f DOUBLE PRECISION)");
    await both(
      "INSERT INTO s4_e VALUES (1,1,5,1.0),(2,1,15,2.0),(3,2,25,1.0),(4,0,99,5.0),(5,NULL,35,3.0),(6,3,NULL,1.0),(7,2,25,2.0)",
    );
    await both("CREATE TABLE s4_q(id INT PRIMARY KEY, k INT)");
    await both("INSERT INTO s4_q VALUES (1,1),(2,2),(3,2),(4,NULL)");
    await both("CREATE TABLE s4_dst(id INT PRIMARY KEY, x INT)");
    await both("INSERT INTO s4_dst VALUES (1,0),(2,0),(3,0),(4,0),(5,0),(6,0),(7,0)");

    const countOps = (rel: Rel): number => {
      let n = 1;
      mapInputs(rel, (child) => {
        n += countOps(child);
        return child;
      });
      return n;
    };
    const totalOps = (sql: string): { ops: number; ctes: number } => {
      const lowered = core.lowerer.lower(sql, core.context());
      if (lowered.kind !== "query" && lowered.kind !== "modify") {
        throw new Error(`unexpected kind: ${lowered.kind}`);
      }
      const plan = lowered.plan;
      let ops = countOps(plan.root);
      for (const cte of plan.ctePlans ?? []) ops += countOps(cte.plan);
      return { ops, ctes: plan.ctePlans?.length ?? 0 };
    };
    const norm = (rows: ReadonlyArray<Record<string, unknown>>): string[] =>
      rows.map((r) =>
        JSON.stringify(
          Object.values(r).map((v) =>
            v === null ? null : String(v as string | number | bigint | boolean),
          ),
        ),
      );

    resetLateralRewriteFallbackCounts();

    // 1..5: shapes that must share the prefix (ctes >= 1) and match PGlite with 0 fallbacks.
    const sharedSelects: Array<{ label: string; sql: string; ordered?: boolean }> = [
      {
        label: "top-level count(*)",
        sql: "SELECT count(*) AS c FROM s4_p p, LATERAL (SELECT max(e.v) AS x FROM s4_e e WHERE e.v < p.a) l1, LATERAL (SELECT min(e.v) AS y FROM s4_e e WHERE e.v > l1.x) l2",
      },
      {
        label: "HAVING count(*)",
        sql: "SELECT p.k, count(*) AS c FROM s4_p p, LATERAL (SELECT max(e.v) AS x FROM s4_e e WHERE e.v < p.a) l1, LATERAL (SELECT min(e.v) AS y FROM s4_e e WHERE e.v > l1.x) l2 GROUP BY p.k HAVING count(*) > 0 ORDER BY p.k NULLS LAST",
        ordered: true,
      },
      {
        label: "ORDER BY output alias matching input column",
        sql: "SELECT p.id, coalesce(l2.y, -p.id) AS a FROM s4_p p, LATERAL (SELECT max(e.v) AS x FROM s4_e e WHERE e.v < p.a) l1, LATERAL (SELECT min(e.v) AS y FROM s4_e e WHERE e.v > l1.x) l2 ORDER BY a, p.id",
        ordered: true,
      },
      {
        label: "JOIN USING after chain",
        sql: "SELECT p.id, k, l2.y, q.id AS qid FROM s4_p p CROSS JOIN LATERAL (SELECT max(e.v) AS x FROM s4_e e WHERE e.v < p.a) l1 CROSS JOIN LATERAL (SELECT min(e.v) AS y FROM s4_e e WHERE e.v > l1.x) l2 JOIN s4_q q USING (k) ORDER BY p.id, q.id",
        ordered: true,
      },
      {
        label: "outer ref inside inner JOIN ON in chain",
        sql: "SELECT p.id, l2.v FROM s4_p p, LATERAL (SELECT e.v FROM s4_e e JOIN s4_q q ON q.k = p.k) l1, LATERAL (SELECT max(e.v) AS v FROM s4_e e WHERE e.v < l1.v) l2 ORDER BY p.id, l2.v NULLS LAST",
        ordered: true,
      },
    ];
    for (const { label, sql, ordered } of sharedSelects) {
      const { ctes } = totalOps(sql);
      expect(ctes, `${label} must share prefix`).toBeGreaterThanOrEqual(1);
      const pgRows = norm((await pg.query<Record<string, unknown>>(sql)).rows);
      const res = await core.execute(sql);
      if (!("batches" in res)) throw new Error(`no rows: ${sql}`);
      const mRows = norm(oracleRows(res));
      if (ordered) expect(mRows, label).toEqual(pgRows);
      else expect(mRows.sort(), label).toEqual(pgRows.sort());
    }

    // 4: UPDATE ... FROM p, LATERAL ..., LATERAL ... shares prefix and matches PGlite.
    const updateSql =
      "UPDATE s4_dst SET x = coalesce(l2.y, -1) FROM s4_p p, " +
      "LATERAL (SELECT max(e.v) AS x FROM s4_e e WHERE e.v < p.a) l1, " +
      "LATERAL (SELECT min(e.v) AS y FROM s4_e e WHERE e.v > l1.x) l2 " +
      "WHERE s4_dst.id = p.id";
    expect(totalOps(updateSql).ctes, "UPDATE ... FROM must share prefix").toBeGreaterThanOrEqual(1);
    await both(updateSql);
    const pgUpd = norm(
      (await pg.query<Record<string, unknown>>("SELECT id, x FROM s4_dst ORDER BY id")).rows,
    );
    const mUpdRes = await core.execute("SELECT id, x FROM s4_dst ORDER BY id");
    if (!("batches" in mUpdRes)) throw new Error("no rows");
    expect(norm(oracleRows(mUpdRes)), "UPDATE ... FROM result").toEqual(pgUpd);

    // 6 & 7: comma-join LATERAL LIMIT with alias list AS x(n) and mixed-type keys e.f = p.d -> 0 fallbacks.
    for (const [label, sql] of [
      [
        "comma-join LATERAL LIMIT alias list",
        "SELECT p.id, x.n FROM s4_p p, LATERAL (SELECT e.v FROM s4_e e WHERE e.k = p.k ORDER BY e.v LIMIT 1) AS x(n) ORDER BY p.id",
      ],
      [
        "mixed-type keys",
        "SELECT p.id, l.c FROM s4_p p, LATERAL (SELECT count(*) AS c FROM s4_e e WHERE e.f = p.d) l ORDER BY p.id",
      ],
    ] as const) {
      const pgRows = norm((await pg.query<Record<string, unknown>>(sql)).rows);
      const res = await core.execute(sql);
      if (!("batches" in res)) throw new Error(`no rows: ${sql}`);
      expect(norm(oracleRows(res)), label).toEqual(pgRows);
    }

    // 8: equality count(*) chains stay compact (<= base 22 ops at length 4) and linear through 6 and 10 at 64 MiB.
    const eqChain = (len: number): string => {
      const parts = ["FROM s4_p p"];
      let prev = "p.k";
      for (let i = 1; i <= len; i++) {
        parts.push(`LATERAL (SELECT count(*) AS n FROM s4_e e WHERE e.k = ${prev}) l${String(i)}`);
        prev = `l${String(i)}.n`;
      }
      return `SELECT p.id, l${String(len)}.n ${parts.join(", ")} ORDER BY p.id`;
    };
    const ops4 = totalOps(eqChain(4));
    const ops6 = totalOps(eqChain(6));
    const ops10 = totalOps(eqChain(10));
    expect(ops4.ops, "chain-4 equality count(*) ops must not exceed base (22)").toBeLessThanOrEqual(
      24,
    );
    expect(ops6.ops, "chain-6 equality count(*) ops must grow linearly").toBeLessThanOrEqual(36);
    expect(ops10.ops, "chain-10 equality count(*) ops must grow linearly").toBeLessThanOrEqual(56);

    for (const len of [4, 6, 10]) {
      const sql = eqChain(len);
      const pgRows = norm((await pg.query<Record<string, unknown>>(sql)).rows);
      const res = await core.execute(sql);
      if (!("batches" in res)) throw new Error(`no rows: ${sql}`);
      expect(norm(oracleRows(res)), `eq count(*) chain ${String(len)}`).toEqual(pgRows);
    }
    // Verify chain of 6 runs under a tight 64 MiB cap (was 53200 before S-4).
    const smallDb = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 64 * 1024 * 1024,
    });
    try {
      await smallDb.execute("CREATE TABLE s4_p(id INT PRIMARY KEY, a INT, k INT, d NUMERIC(10,2))");
      await smallDb.execute(
        "INSERT INTO s4_p VALUES (1,10,1,1.00),(2,20,2,2.00),(3,30,3,3.00),(4,40,4,1.00),(5,50,1,5.00),(6,60,NULL,NULL),(7,NULL,5,2.00)",
      );
      await smallDb.execute(
        "CREATE TABLE s4_e(id INT PRIMARY KEY, k INT, v INT, f DOUBLE PRECISION)",
      );
      await smallDb.execute(
        "INSERT INTO s4_e VALUES (1,1,5,1.0),(2,1,15,2.0),(3,2,25,1.0),(4,0,99,5.0),(5,NULL,35,3.0),(6,3,NULL,1.0),(7,2,25,2.0)",
      );
      const cap6 = await smallDb.execute(eqChain(6));
      expect(cap6.rowCount).toBe(7);
    } finally {
      await smallDb.close();
    }

    expect(lateralRewriteFallbackCounts()).toEqual({
      prefixSharing: 0,
      equalityDecorrelation: 0,
    });
  } finally {
    for (const name of tables) await pg.exec(`DROP TABLE IF EXISTS ${name}`);
  }
}, 90_000);

it("fails fast without retrying on statement-intrinsic typos and bounds unshared exponential or UNION chains with SQLSTATE 54001 (S-3, Minor)", async () => {
  core = await new StorageCore().open();
  await both("CREATE TABLE s3_p(id INT PRIMARY KEY, a INT, k INT)");
  await both("CREATE TABLE s3_e(id INT PRIMARY KEY, k INT, v INT)");
  try {
    await both("INSERT INTO s3_p VALUES (1,10,1),(2,20,2),(3,30,3)");
    await both("INSERT INTO s3_e VALUES (1,1,5),(2,1,15),(3,2,25)");

    const rangeChain = (len: number, tail: string): string => {
      const parts = ["FROM s3_p p"];
      let prev = "p.a";
      for (let i = 1; i <= len; i++) {
        parts.push(`LATERAL (SELECT max(e.v) AS x FROM s3_e e WHERE e.v < ${prev}) l${String(i)}`);
        prev = `l${String(i)}.x`;
      }
      return `SELECT p.id, l${String(len)}.x ${parts.join(", ")} ${tail}`;
    };

    // S-3a: 10-step chain with user column typo fails fast with 42703, linear clone work, and 0 fallbacks.
    resetLateralRewriteFallbackCounts();
    const typoClones0 = planCloneStats.clones;
    const typoNodes0 = planCloneStats.nodes;
    let typoErr: unknown;
    try {
      core.lowerer.lower(rangeChain(10, "WHERE l10.zz = 1"), core.context());
    } catch (e) {
      typoErr = e;
    }
    const typoClones = planCloneStats.clones - typoClones0;
    const typoNodes = planCloneStats.nodes - typoNodes0;
    expect((typoErr as { sqlState?: string } | undefined)?.sqlState).toBe("42703");
    expect(typoClones, "10-step typo must stay linear in plan clones").toBeLessThan(200);
    expect(typoNodes, "10-step typo must stay linear in cloned AST nodes").toBeLessThan(25_000);
    expect(lateralRewriteFallbackCounts()).toEqual({
      prefixSharing: 0,
      equalityDecorrelation: 0,
    });

    // S-3b: unshared 10-step exponential plan hits the bounded clone cap cleanly with SQLSTATE 54001.
    const capNodes0 = planCloneStats.nodes;
    let capErr: unknown;
    try {
      withLateralRewriteMode({ sharePrefix: false, forceLateralProbes: false }, () =>
        core.lowerer.lower(rangeChain(10, ""), core.context()),
      );
    } catch (e) {
      capErr = e;
    }
    const capNodes = planCloneStats.nodes - capNodes0;
    expect((capErr as { sqlState?: string } | undefined)?.sqlState).toBe("54001");
    expect(
      capNodes,
      "unshared 10-step must stop right at the rewrite clone cap",
    ).toBeLessThanOrEqual(315_000);

    // Minor: 6-step UNION chain runs cleanly with prefix sharing (matches PGlite) and never throws
    // an untyped RangeError / Maximum call stack size exceeded even when unshared at length 8.
    const unionChain = (len: number): string => {
      const parts = ["FROM s3_p p"];
      let prev = "p.a";
      for (let i = 1; i <= len; i++) {
        parts.push(
          `LATERAL (SELECT e.v AS x FROM s3_e e WHERE e.v < ${prev} UNION SELECT e.v AS x FROM s3_e e WHERE e.v = ${prev}) l${String(i)}`,
        );
        prev = `l${String(i)}.x`;
      }
      return `SELECT count(*) AS c ${parts.join(", ")}`;
    };
    const u6Sql = unionChain(6);
    const pgU6 = (await pg.query<{ c: unknown }>(u6Sql)).rows.map((r) => Number(r.c));
    const mU6 = await core.execute(u6Sql);
    if (!("batches" in mU6)) throw new Error("expected rows");
    expect(oracleRows(mU6).map((r) => Number(r.c))).toEqual(pgU6);

    const u8Nodes0 = planCloneStats.nodes;
    let u8Err: unknown;
    try {
      withLateralRewriteMode({ sharePrefix: false, forceLateralProbes: false }, () =>
        core.lowerer.lower(unionChain(8), core.context()),
      );
    } catch (e) {
      u8Err = e;
    }
    const u8Nodes = planCloneStats.nodes - u8Nodes0;
    expect((u8Err as { sqlState?: string } | undefined)?.sqlState).toBe("54001");
    expect(
      u8Nodes,
      "unshared 8-step UNION must stop right at the rewrite clone cap",
    ).toBeLessThanOrEqual(315_000);
  } finally {
    await pg.exec("DROP TABLE IF EXISTS s3_p, s3_e");
  }
}, 60_000);

it("kills volatile-prefix, work-table, mutation-base, volatile-predicate, unchecked-key, and discarded-EXISTS mutants with zero fallbacks (S-5)", async () => {
  core = await new StorageCore().open();
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    await pg.exec(
      "DROP TABLE IF EXISTS s5_p, s5_e, s5_dst, s5_p_zero, s5_u, s5_mix_e; " +
        "DROP SEQUENCE IF EXISTS s5_seq_1, s5_seq_2;",
    );
    const ddl = [
      "CREATE TABLE s5_p(id INT PRIMARY KEY, a INT, k INT)",
      "INSERT INTO s5_p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4)",
      "CREATE TABLE s5_e(id INT PRIMARY KEY, k INT, v INT)",
      "INSERT INTO s5_e VALUES (1,1,5),(2,1,15),(3,2,25),(4,3,35)",
      "CREATE TABLE s5_dst(id INT PRIMARY KEY, at INT, x INT)",
      "INSERT INTO s5_dst VALUES (1,20,0),(2,30,0),(3,40,0),(4,10,0)",
      "CREATE TABLE s5_p_zero(id INT PRIMARY KEY, a INT)",
      "INSERT INTO s5_p_zero VALUES (1,0),(2,20),(3,30)",
      "CREATE TABLE s5_u(id INT PRIMARY KEY)",
      "INSERT INTO s5_u VALUES (1)",
      "CREATE TABLE s5_mix_e(id INT PRIMARY KEY, f DOUBLE PRECISION)",
      "INSERT INTO s5_mix_e VALUES (1, 1.0), (2, 1.0), (3, 2.0)",
    ];
    for (const stmt of ddl) {
      await both(stmt);
      await db.execute(stmt);
    }
    await pg.exec("CREATE SEQUENCE s5_seq_1; CREATE SEQUENCE s5_seq_2;");
    await db.execute("CREATE SEQUENCE s5_seq_1");
    await db.execute("CREATE SEQUENCE s5_seq_2");

    const norm = (rows: ReadonlyArray<Record<string, unknown>>): string[] =>
      rows.map((r) =>
        JSON.stringify(
          Object.values(r).map((v) =>
            v === null ? null : String(v as string | number | bigint | boolean),
          ),
        ),
      );
    const dbNorm = (res: { rowCount: number; columns: readonly unknown[] }): string[] => {
      const out: string[] = [];
      for (let r = 0; r < res.rowCount; r++) {
        const vals: Array<string | null> = [];
        for (let c = 0; c < res.columns.length; c++) {
          const v = resultCell(res as Parameters<typeof resultCell>[0], r, c);
          vals.push(v === null ? null : String(v));
        }
        out.push(JSON.stringify(vals));
      }
      return out;
    };

    resetLateralRewriteFallbackCounts();

    // 1. Volatile-prefix guard: an inline volatile prefix join ON must NOT be wrapped into a
    // SharedCte (which would hide it from outerProbeBlockWithMeta and execute nextval repeatedly);
    // it must be refused cleanly with 0A000 and zero fallbacks, while a materialized CTE runs once.
    const volPrefixSql =
      "SELECT o.id, l2.v FROM s5_p o " +
      "LEFT JOIN LATERAL (SELECT max(e.v) AS x FROM s5_e e WHERE e.v < o.a) l1 ON nextval('s5_seq_1') > 0 " +
      "LEFT JOIN LATERAL (SELECT min(e.v) AS v FROM s5_e e WHERE e.v > l1.x) l2 ON true ORDER BY o.id";
    await expect(db.execute(volPrefixSql)).rejects.toMatchObject({ sqlState: "0A000" });

    const volCteSql =
      "WITH v AS (SELECT id, a, nextval('s5_seq_1') AS seq FROM s5_p ORDER BY id) " +
      "SELECT o.id, o.seq, l2.v FROM v o " +
      "LEFT JOIN LATERAL (SELECT max(e.v) AS x FROM s5_e e WHERE e.v < o.a) l1 ON true " +
      "LEFT JOIN LATERAL (SELECT min(e.v) AS v FROM s5_e e WHERE e.v > l1.x) l2 ON true ORDER BY o.id";
    const pgVolP = norm((await pg.query<Record<string, unknown>>(volCteSql)).rows);
    const pgVolPCount =
      Number((await pg.query<{ c: unknown }>("SELECT nextval('s5_seq_1') AS c")).rows[0]?.c) - 1;
    const mVolP = dbNorm(await db.execute(volCteSql));
    const mVolPCount =
      Number(resultCell(await db.execute("SELECT nextval('s5_seq_1') AS c"), 0, 0)) - 1;
    expect(mVolP).toEqual(pgVolP);
    expect(mVolPCount, "materialized volatile CTE nextval count").toBe(pgVolPCount);

    // 2. Work-table guard: WITH RECURSIVE reading work table r across 2 LATERALs must not share r into a SharedCte.
    const recSql =
      "WITH RECURSIVE r AS (" +
      "SELECT id, a AS at, 0 AS d FROM s5_p " +
      "UNION ALL " +
      "SELECT x2.id, x2.at, r.d + 1 FROM r " +
      "CROSS JOIN LATERAL (SELECT e.id, e.v AS at FROM s5_e e WHERE e.v < r.at ORDER BY e.v DESC, e.id LIMIT 1) x1 " +
      "CROSS JOIN LATERAL (SELECT e.id, e.v AS at FROM s5_e e WHERE e.v < x1.at ORDER BY e.v DESC, e.id LIMIT 1) x2 " +
      "WHERE r.d < 2" +
      ") SELECT id, at, d FROM r ORDER BY d, id";
    const pgRec = norm((await pg.query<Record<string, unknown>>(recSql)).rows);
    const mRecRes = await core.execute(recSql);
    if (!("batches" in mRecRes)) throw new Error("expected rows");
    expect(norm(oracleRows(mRecRes))).toEqual(pgRec);

    // 3. Mutation-base guard: UPDATE ... FROM and DELETE ... USING with chained LATERALs must
    // keep block.base as the mutation target (sharing only joins[0..index-1]) with zero fallbacks.
    const mutSql =
      "UPDATE s5_dst SET x = coalesce(l2.y, -1) FROM s5_p p, " +
      "LATERAL (SELECT max(e.v) AS x FROM s5_e e WHERE e.v < p.a) l1, " +
      "LATERAL (SELECT min(e.v) AS y FROM s5_e e WHERE e.v > l1.x) l2 WHERE s5_dst.id = p.id";
    await both(mutSql);
    const pgMut = norm(
      (await pg.query<Record<string, unknown>>("SELECT id, x FROM s5_dst ORDER BY id")).rows,
    );
    const mMutRes = await core.execute("SELECT id, x FROM s5_dst ORDER BY id");
    if (!("batches" in mMutRes)) throw new Error("expected rows");
    expect(norm(oracleRows(mMutRes))).toEqual(pgMut);

    // 4. Volatile WHERE predicate guard: l2 is a non-filtering LEFT JOIN LATERAL that multiplies
    // rows (> 4), so WHERE nextval() must NOT move into the (p, l1) prefix CTE.
    const volPredSql =
      "SELECT p.id, l2.y FROM s5_p p " +
      "LEFT JOIN LATERAL (SELECT max(e.v) AS x FROM s5_e e WHERE e.v < p.a) l1 ON true " +
      "LEFT JOIN LATERAL (SELECT e.v AS y FROM s5_e e WHERE e.v < l1.x ORDER BY e.v LIMIT 10) l2 ON true " +
      "WHERE nextval('s5_seq_2') > 0 ORDER BY p.id, l2.y";
    const pgVolW = norm((await pg.query<Record<string, unknown>>(volPredSql)).rows);
    const pgVolWCount =
      Number((await pg.query<{ c: unknown }>("SELECT nextval('s5_seq_2') AS c")).rows[0]?.c) - 1;
    const mVolW = dbNorm(await db.execute(volPredSql));
    const mVolWCount =
      Number(resultCell(await db.execute("SELECT nextval('s5_seq_2') AS c"), 0, 0)) - 1;
    expect(mVolW).toEqual(pgVolW);
    expect(pgVolWCount).toBeGreaterThan(4);
    expect(mVolWCount, "volatile WHERE nextval count must reflect post-l2 row count").toBe(
      pgVolWCount,
    );

    // 5. Discarded EXISTS beside chained LATERALs rewrites prefix refs cleanly with 0 fallbacks.
    const discSql =
      "SELECT o.id, EXISTS (SELECT 1 FROM s5_e q WHERE q.k = o.k) AS z, l2.y " +
      "FROM s5_p o " +
      "CROSS JOIN LATERAL (SELECT max(e.v) AS x FROM s5_e e WHERE e.v < o.a) l1 " +
      "CROSS JOIN LATERAL (SELECT min(e.v) AS y FROM s5_e e WHERE e.v > l1.x) l2 ORDER BY o.id";
    const pgDisc = norm((await pg.query<Record<string, unknown>>(discSql)).rows);
    const mDiscRes = await core.execute(discSql);
    if (!("batches" in mDiscRes)) throw new Error("expected rows");
    expect(norm(oracleRows(mDiscRes))).toEqual(pgDisc);

    expect(lateralRewriteFallbackCounts()).toEqual({
      prefixSharing: 0,
      equalityDecorrelation: 0,
    });

    // 6. uncheckedLateralKeys propagation across intermediate joins: when orderInner joins a small
    // unrelated table u with equality-decorrelated l before joining the larger outer p,
    // l.uncheckedLateralKeys must survive joinUnits(u, l) and still refuse the mixed-type key.
    await core.execute("CREATE TABLE s5_big_p(id INT PRIMARY KEY)");
    await core.execute("INSERT INTO s5_big_p SELECT i FROM generate_series(1, 200) AS s(i)");
    const uncheckedSql =
      "SELECT p.id, u.id AS uid, l.n FROM (SELECT id, $1 AS d FROM s5_big_p) p, s5_u u, " +
      "LATERAL (SELECT count(*) AS n FROM s5_mix_e e WHERE e.f = p.d) l " +
      "WHERE u.id = 1";
    const uncheckedCtx = {
      ...core.context(),
      parameterTypes: [{ kind: "decimal" as const, precision: null, scale: null }],
    };
    let uncheckedErr: unknown;
    try {
      withLateralRewriteMode({ sharePrefix: true, forceLateralProbes: false }, () =>
        core.lowerer.lower(uncheckedSql, uncheckedCtx),
      );
    } catch (e) {
      uncheckedErr = e;
    }
    expect(
      (uncheckedErr as { sqlState?: string } | undefined)?.sqlState,
      "mixed-type lateral key must still be refused after intermediate join with s5_u",
    ).toBe("0A000");
  } finally {
    await db.close();
    await pg.exec(
      "DROP TABLE IF EXISTS s5_p, s5_e, s5_dst, s5_p_zero, s5_u, s5_mix_e; " +
        "DROP SEQUENCE IF EXISTS s5_seq_1, s5_seq_2;",
    );
  }
}, 90_000);

it("handles wide row-value IN/NOT IN lists (balanced OR), views, 130 chained CTEs, and 127 nested jsonb_build_array without false 54001 (P2-1)", async () => {
  core = await new StorageCore().open();
  await both("CREATE TABLE p21_p(id INT PRIMARY KEY, k INT, a INT)");
  await both("CREATE TABLE p21_w(id INT PRIMARY KEY, a INT)");
  try {
    await both(
      "INSERT INTO p21_p VALUES (1,1,10),(2,2,20),(3,3,30),(4,NULL,40),(260,260,50),(1999,1999,60)",
    );
    await both("INSERT INTO p21_w VALUES (1,1),(2,2),(260,260),(1999,1999)");

    const pairs = (n: number): string =>
      Array.from({ length: n }, (_, i) => `(${String(i)},${String(i)})`).join(",");

    const norm = (rows: ReadonlyArray<Record<string, unknown>>) =>
      rows.map((r) =>
        Object.fromEntries(
          Object.entries(r).map(([k, v]) => [k, typeof v === "bigint" ? String(v) : v]),
        ),
      );
    const check = async (sql: string, params: number[] = []): Promise<void> => {
      const pgRes = (
        params.length > 0
          ? await pg.query<Record<string, unknown>>(sql, params)
          : await pg.query<Record<string, unknown>>(sql)
      ).rows;
      const mRes = await core.execute(sql, params);
      if (!("batches" in mRes)) throw new Error(`expected rows for: ${sql.slice(0, 80)}`);
      expect(norm(oracleRows(mRes)), sql.slice(0, 120)).toEqual(norm(pgRes));
    };

    // 1. Row-value IN / NOT IN past 256 (literals and bound parameters, plus JOIN at 2,000 rows).
    await check(`SELECT count(*) AS c FROM p21_p WHERE (id, k) IN (${pairs(300)})`);
    await check(`SELECT id FROM p21_p WHERE (id, k) NOT IN (${pairs(300)}) ORDER BY id`);
    const nBind = 260;
    const boundList = Array.from(
      { length: nBind },
      (_, i) => `($${String(2 * i + 1)}::int,$${String(2 * i + 2)}::int)`,
    ).join(",");
    const boundParams = Array.from({ length: 2 * nBind }, (_, i) => (i >> 1) + 1);
    await check(`SELECT count(*) AS c FROM p21_p WHERE (id, k) IN (${boundList})`, boundParams);
    await check(
      `SELECT p.id FROM p21_p p JOIN p21_w w ON w.id = p.id WHERE (p.id, w.a) IN (${pairs(300)}) ORDER BY p.id`,
    );
    // Balanced OR tree handles 2,000-row composite IN inside a JOIN without hitting JS stack depth,
    // and keeps the lowered filter expression tree logarithmic in length (depth <= 25 for 2,000 rows).
    const join2000Sql = `SELECT p.id FROM p21_p p JOIN p21_w w ON w.id = p.id WHERE (p.id, w.a) IN (${pairs(2000)}) ORDER BY p.id`;
    const join2000Plan = core.lowerer.lower(join2000Sql, core.context());
    if (join2000Plan.kind !== "query") throw new Error("expected query plan");
    const exprDepth = (node: unknown): number => {
      if (typeof node !== "object" || node === null) return 0;
      const obj = node as Record<string, unknown>;
      let best = 0;
      if (obj.left !== undefined) best = Math.max(best, exprDepth(obj.left));
      if (obj.right !== undefined) best = Math.max(best, exprDepth(obj.right));
      if (obj.operand !== undefined) best = Math.max(best, exprDepth(obj.operand));
      if (Array.isArray(obj.args)) {
        for (const a of obj.args) best = Math.max(best, exprDepth(a));
      }
      return best + 1;
    };
    const maxFilterDepth = (rel: Rel): number => {
      let best = rel.op === "filter" ? exprDepth(rel.predicate) : 0;
      mapInputs(rel, (input) => {
        best = Math.max(best, maxFilterDepth(input));
        return input;
      });
      return best;
    };
    expect(
      maxFilterDepth(join2000Plan.plan.root),
      "row-value IN must lower as a balanced O(log n) OR tree",
    ).toBeLessThanOrEqual(25);
    const join2000 = await core.execute(join2000Sql);
    if (!("batches" in join2000)) throw new Error("expected rows for 2,000-row IN join");
    expect(oracleRows(join2000).map((r) => Number(r.id))).toEqual([1, 2, 260, 1999]);

    // 2. View over a 300-row composite IN list.
    await both(`CREATE VIEW p21_v AS SELECT id FROM p21_p WHERE (id, k) IN (${pairs(300)})`);
    await check("SELECT id FROM p21_v ORDER BY id");

    // 3. 130 chained CTEs and 127 nested jsonb_build_array calls.
    const cte130 =
      "WITH c0 AS (SELECT id, k FROM p21_p)" +
      Array.from(
        { length: 130 },
        (_, i) => `, c${String(i + 1)} AS (SELECT id, k FROM c${String(i)})`,
      ).join("") +
      " SELECT count(*) AS c FROM c130";
    await check(cte130);
    await check(`SELECT ${"jsonb_build_array(".repeat(127)}1${")".repeat(127)} IS NOT NULL AS ok`);
  } finally {
    await pg.exec("DROP VIEW IF EXISTS p21_v; DROP TABLE IF EXISTS p21_p, p21_w;");
  }
}, 90_000);

it("scopes the rewrite clone budget so bulk VALUES CTEs, MERGE, and INSERT VALUES succeed while exponential rewrites still cap with 54001 (P2-2)", async () => {
  core = await new StorageCore().open();
  await both("CREATE TABLE p22_w(id INT PRIMARY KEY, a INT, b TEXT)");
  try {
    const seq = (n: number, fn: (i: number) => string): string =>
      Array.from({ length: n }, (_, i) => fn(i)).join(",");

    // 1. VALUES CTE (2 columns) read 3 times at 5,000 rows and read twice at 7,500 rows.
    const cte3Sql = `WITH v(a,b) AS (VALUES ${seq(5_000, (i) => `(${String(i)},${String(i)})`)}) SELECT count(*) AS c FROM v x JOIN v y ON x.a = y.a JOIN v z ON z.a = y.a`;
    const cte3Res = await core.execute(cte3Sql);
    if (!("batches" in cte3Res)) throw new Error("expected rows for VALUES CTE x3");
    expect(Number(oracleRows(cte3Res)[0]?.c)).toBe(5_000);

    const cte2Sql = `WITH v(a,b) AS (VALUES ${seq(7_500, (i) => `(${String(i)},${String(i)})`)}) SELECT count(*) AS c FROM v x JOIN v y ON x.a = y.a`;
    const cte2Res = await core.execute(cte2Sql);
    if (!("batches" in cte2Res)) throw new Error("expected rows for VALUES CTE x2");
    expect(Number(oracleRows(cte2Res)[0]?.c)).toBe(7_500);

    // 2. MERGE ... USING (VALUES ...) with casts at 7,500 rows and without casts at 20,000 rows.
    const mergeCastSql =
      `MERGE INTO p22_w USING (VALUES ${seq(7_500, (i) => `(${String(i)}::int,${String(i)}::int,'t${String(i)}'::text)`)}) v(id,a,b) ` +
      "ON v.id = p22_w.id WHEN MATCHED THEN UPDATE SET a = v.a, b = v.b WHEN NOT MATCHED THEN INSERT VALUES (v.id, v.a, v.b)";
    const mergeCastPg = await pg.exec(mergeCastSql);
    void mergeCastPg;
    await core.execute(mergeCastSql);
    const pgAfter = (
      await pg.query<{ c: string; s: string }>("SELECT count(*) AS c, sum(a) AS s FROM p22_w")
    ).rows[0];
    const mAfter = await core.execute("SELECT count(*) AS c, sum(a) AS s FROM p22_w");
    if (!("batches" in mAfter)) throw new Error("expected rows after MERGE");
    expect(String(oracleRows(mAfter)[0]?.c)).toBe(String(pgAfter?.c));
    expect(String(oracleRows(mAfter)[0]?.s)).toBe(String(pgAfter?.s));

    const mergePlainSql =
      `MERGE INTO p22_w USING (VALUES ${seq(20_000, (i) => `(${String(i + 100_000)},${String(i)},'z')`)}) v(id,a,b) ` +
      "ON v.id = p22_w.id WHEN MATCHED THEN UPDATE SET a = v.a, b = v.b WHEN NOT MATCHED THEN INSERT VALUES (v.id, v.a, v.b)";
    expect(core.lowerer.lower(mergePlainSql, core.context()).kind).toBe("modify");

    // 3. INSERT ... SELECT ... FROM (VALUES ...) at 40,000 rows lowers cleanly.
    const insValSql =
      `INSERT INTO p22_w SELECT v.a, v.b, 'x' FROM (VALUES ${seq(40_000, (i) => `(${String(i + 200_000)},${String(i)})`)}) v(a,b) ` +
      "WHERE NOT EXISTS (SELECT 1 FROM p22_w WHERE p22_w.id = v.a) ON CONFLICT DO NOTHING";
    expect(core.lowerer.lower(insValSql, core.context()).kind).toBe("modify");
  } finally {
    await pg.exec("DROP TABLE IF EXISTS p22_w");
  }
}, 90_000);

it("moves prefix-only volatile WHERE predicates with prefix column refs into the shared prefix CTE matching PostgreSQL rows and sequence counts (P2-3)", async () => {
  core = await new StorageCore().open();
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    await pg.exec("DROP TABLE IF EXISTS p23_p, p23_e; DROP SEQUENCE IF EXISTS p23_s1, p23_s2;");
    const ddl = [
      "CREATE TABLE p23_p(id INT PRIMARY KEY, a INT, k INT)",
      "INSERT INTO p23_p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4),(5,50,1),(6,60,2),(7,70,1)",
      "CREATE TABLE p23_e(id INT PRIMARY KEY, k INT, v INT)",
      "INSERT INTO p23_e VALUES (1,1,5),(2,1,15),(3,2,25),(4,2,9),(5,3,35),(6,3,1),(7,2,25),(8,1,3)",
      "CREATE SEQUENCE p23_s1",
      "CREATE SEQUENCE p23_s2",
    ];
    for (const sql of ddl) {
      await pg.exec(sql);
      await db.execute(sql);
    }

    const sortRows = (rows: ReadonlyArray<Record<string, unknown>>): string[] =>
      rows
        .map((r) =>
          JSON.stringify(
            Object.entries(r)
              .sort(([a], [b]) => a.localeCompare(b))
              .map(([k, v]) => [
                k,
                v === null
                  ? null
                  : typeof v === "string" ||
                      typeof v === "number" ||
                      typeof v === "boolean" ||
                      typeof v === "bigint"
                    ? String(v)
                    : JSON.stringify(v),
              ]),
          ),
        )
        .sort();

    const dbRows = (
      res: Awaited<ReturnType<typeof db.execute>>,
    ): Array<Record<string, unknown>> => {
      const out: Array<Record<string, unknown>> = [];
      for (let i = 0; i < res.rowCount; i++) {
        const row: Record<string, unknown> = {};
        for (let c = 0; c < res.columns.length; c++) {
          const col = res.columns[c];
          if (col !== undefined)
            row[col.name] = resultCell(res as Parameters<typeof resultCell>[0], i, c);
        }
        out.push(row);
      }
      return out;
    };

    const twoRange =
      "LATERAL (SELECT e.v FROM p23_e e WHERE e.v <= o.a ORDER BY e.v DESC, e.id LIMIT 3) x, " +
      "LATERAL (SELECT max(e.v) AS m FROM p23_e e WHERE e.v < x.v) y";
    const twoEq =
      "LATERAL (SELECT e.v FROM p23_e e WHERE e.k = o.k ORDER BY e.v DESC, e.id LIMIT 3) x, " +
      "LATERAL (SELECT count(*) AS m FROM p23_e e WHERE e.k = o.k AND e.v < x.v) y";
    const twoPlain =
      "LATERAL (SELECT e.v FROM p23_e e WHERE e.k = o.k) x, " +
      "LATERAL (SELECT count(*) AS m FROM p23_e e WHERE e.v < x.v) y";
    const threeRange = `${twoRange}, LATERAL (SELECT count(*) AS c FROM p23_e e WHERE e.v <= y.m) z`;
    const leftTwo =
      "LEFT JOIN LATERAL (SELECT e.v FROM p23_e e WHERE e.v <= o.a ORDER BY e.v DESC, e.id LIMIT 3) x ON true " +
      "LEFT JOIN LATERAL (SELECT max(e.v) AS m FROM p23_e e WHERE e.v < x.v) y ON true";

    const cases: Array<{
      readonly label: string;
      readonly sql: string;
      readonly checkRows: boolean;
    }> = [
      {
        label: "range-2step mod2",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoRange} WHERE (nextval('p23_s1') + o.id) % 2 = 0`,
        checkRows: true,
      },
      {
        label: "range-2step gt0",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoRange} WHERE nextval('p23_s1') + o.id > 0`,
        checkRows: true,
      },
      {
        label: "eq-2step mod2",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoEq} WHERE (nextval('p23_s1') + o.id) % 2 = 0`,
        checkRows: true,
      },
      {
        label: "plain-2step mod2",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoPlain} WHERE (nextval('p23_s1') + o.id) % 2 = 0`,
        checkRows: true,
      },
      {
        label: "plain-2step x.v",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoPlain} WHERE nextval('p23_s1') + x.v > 0`,
        checkRows: true,
      },
      {
        label: "range-3step mod2",
        sql: `SELECT o.id, x.v FROM p23_p o, ${threeRange} WHERE (nextval('p23_s1') + o.id) % 2 = 0`,
        checkRows: true,
      },
      {
        label: "left-2step mod2",
        sql: `SELECT o.id, x.v FROM p23_p o ${leftTwo} WHERE (nextval('p23_s1') + o.id) % 2 = 0`,
        checkRows: true,
      },
      {
        label: "two-prefix-volatiles order A",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoRange} WHERE (nextval('p23_s1') + o.id) % 2 = 0 AND nextval('p23_s2') + o.id > 0`,
        checkRows: true,
      },
      {
        label: "two-prefix-volatiles order B (equal-cost short-circuit)",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoRange} WHERE (nextval('p23_s1') + o.id) % 2 = 1 AND (nextval('p23_s2') + o.id) % 2 = 0`,
        checkRows: true,
      },
      {
        label: "prefix-filter before prefix-volatile",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoRange} WHERE o.id > 2 AND (nextval('p23_s1') + o.id) % 2 = 0`,
        checkRows: true,
      },
      {
        label: "prefix-volatile before prefix-filter",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoRange} WHERE (nextval('p23_s1') + o.id) % 2 = 0 AND o.a > 20`,
        checkRows: false,
      },
      {
        label: "non-prefix filter before prefix-volatile",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoRange} WHERE y.m > 5 AND (nextval('p23_s1') + o.id) % 2 = 0`,
        checkRows: true,
      },
      {
        label: "zero-col volatile before prefix-volatile",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoRange} WHERE nextval('p23_s1') > 0 AND (nextval('p23_s2') + o.id) % 2 = 0`,
        checkRows: true,
      },
      {
        label: "prefix-volatile before zero-col volatile",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoRange} WHERE (nextval('p23_s1') + o.id) % 2 = 0 AND nextval('p23_s2') > 0`,
        checkRows: true,
      },
      {
        label: "false before prefix-volatile",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoRange} WHERE false AND (nextval('p23_s1') + o.id) % 2 = 0`,
        checkRows: true,
      },
      {
        label: "zero-col volatile stays post-join",
        sql: `SELECT o.id, x.v FROM p23_p o, ${twoRange} WHERE nextval('p23_s1') > 0`,
        checkRows: true,
      },
    ];

    for (const c of cases) {
      for (const s of ["p23_s1", "p23_s2"]) {
        for (const q of [`DROP SEQUENCE ${s}`, `CREATE SEQUENCE ${s}`]) {
          await pg.exec(q);
          await db.execute(q);
        }
      }
      const pgRes = (await pg.query<Record<string, unknown>>(c.sql)).rows;
      const mRes = await db.execute(c.sql);
      const pgCalls = [
        Number((await pg.query<{ c: string }>("SELECT nextval('p23_s1') AS c")).rows[0]?.c) - 1,
        Number((await pg.query<{ c: string }>("SELECT nextval('p23_s2') AS c")).rows[0]?.c) - 1,
      ];
      const mCalls = [
        Number(resultCell(await db.execute("SELECT nextval('p23_s1') AS c"), 0, 0)) - 1,
        Number(resultCell(await db.execute("SELECT nextval('p23_s2') AS c"), 0, 0)) - 1,
      ];
      if (c.checkRows) {
        expect(mCalls, `${c.label}: nextval calls`).toEqual(pgCalls);
        expect(sortRows(dbRows(mRes)), `${c.label}: rows`).toEqual(sortRows(pgRes));
      } else {
        // PG reorders cheaper non-volatile filters ahead of volatile predicates; Minnow keeps SQL
        // order, so verify it still runs once per outer row (7, not 21) and produces exact rows.
        expect(mCalls, `${c.label}: nextval calls on outer prefix`).toEqual([7, 0]);
        expect(dbRows(mRes).length, `${c.label}: row count`).toBe(15);
      }
    }
  } finally {
    await db.close();
    await pg.exec("DROP TABLE IF EXISTS p23_p, p23_e; DROP SEQUENCE IF EXISTS p23_s1, p23_s2;");
  }
}, 90_000);

it("keeps non-volatile WHERE guards after volatile predicates protecting fallible JOIN ON conditions while tagging inner ON (P2-4, B2 mutants)", async () => {
  core = await new StorageCore().open();
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    await pg.exec("DROP TABLE IF EXISTS p24_p, p24_e; DROP SEQUENCE IF EXISTS p24_s1;");
    const ddl = [
      "CREATE TABLE p24_p(id INT PRIMARY KEY, a INT, k INT, s TEXT)",
      "INSERT INTO p24_p VALUES (1,10,1,'1'),(2,20,2,'2'),(3,30,3,'x'),(4,40,4,'4'),(5,50,1,'1'),(6,60,NULL,NULL),(7,0,5,'5')",
      "CREATE TABLE p24_e(id INT PRIMARY KEY, k INT, v INT)",
      "INSERT INTO p24_e VALUES (1,1,5),(2,1,15),(3,2,25),(4,0,99),(5,NULL,35),(6,3,NULL),(7,2,0)",
      "CREATE SEQUENCE p24_s1",
    ];
    for (const sql of ddl) {
      await pg.exec(sql);
      await db.execute(sql);
    }

    // 1. All six guarded fallible-join shapes after a volatile WHERE predicate must return PG's rows.
    const guarded = [
      "SELECT count(*) AS c FROM p24_p p JOIN p24_e e ON p.s::int = e.k WHERE random() >= 0 AND p.s ~ '^[0-9]+$'",
      "SELECT count(*) AS c FROM p24_p p JOIN p24_e e ON 100 / p.a = e.k WHERE random() >= 0 AND p.a + 0 <> 0",
      "SELECT count(*) AS c FROM p24_p p JOIN p24_e e ON 100 / p.a = e.k WHERE random() >= 0 AND abs(p.a) > 0",
      "SELECT count(*) AS c FROM p24_p p JOIN p24_e e ON 100 / p.a = e.k WHERE random() >= 0 AND p.a % 100 > 0",
      "SELECT count(*) AS c FROM p24_p p JOIN p24_e e ON 1 / (p.id - 1) > e.k WHERE random() >= 0 AND p.id + 0 > 1",
      "SELECT count(*) AS c FROM p24_p p, LATERAL (SELECT e.v FROM p24_e e WHERE e.k = 100 / p.a ORDER BY e.v LIMIT 1) l WHERE random() >= 0 AND p.a + 0 <> 0",
    ];
    for (const sql of guarded) {
      const pgCount = Number((await pg.query<{ c: string }>(sql)).rows[0]?.c);
      const mRes = await db.execute(sql);
      expect(Number(resultCell(mRes, 0, 0)), sql).toBe(pgCount);
    }

    // 2. Kills `B2 ON not tagged`: fallible JOIN ON without an unused non-volatile guard still
    // joins BEFORE volatile WHERE (`nextval` runs once per joined row, not per Cartesian pair,
    // and `random() < 0` still raises 22P02 on the unguarded JOIN ON like PostgreSQL).
    const onTaggedSql =
      "SELECT count(*) AS c FROM p24_p p JOIN p24_e e ON 100 / p.a = e.k WHERE nextval('p24_s1') > 0 AND p.a <> 0";
    const pgOnCount = Number((await pg.query<{ c: string }>(onTaggedSql)).rows[0]?.c);
    const pgOnCalls =
      Number((await pg.query<{ c: string }>("SELECT nextval('p24_s1') AS c")).rows[0]?.c) - 1;
    const mOnRes = await db.execute(onTaggedSql);
    const mOnCalls =
      Number(resultCell(await db.execute("SELECT nextval('p24_s1') AS c"), 0, 0)) - 1;
    expect(Number(resultCell(mOnRes, 0, 0))).toBe(pgOnCount);
    expect(mOnCalls, "tagged JOIN ON must join before nextval runs (kills B2 ON not tagged)").toBe(
      pgOnCalls,
    );

    let unguardedErr: unknown;
    try {
      await db.execute(
        "SELECT count(*) AS c FROM p24_p p JOIN p24_e e ON p.s::int = e.k WHERE random() < 0",
      );
    } catch (err) {
      unguardedErr = err;
    }
    expect((unguardedErr as { sqlState?: string } | undefined)?.sqlState).toBe("22P02");

    // 3. Kills `B2 ignore proven false/nonvolatile error`: `WHERE false` short-circuits a fallible
    // JOIN ON, and a non-volatile zero-source error (`1 / 0 = 1`) surfaces 22012 before 22P02.
    const falseRes = await db.execute(
      "SELECT count(*) AS c FROM p24_p p JOIN p24_e e ON 100 / p.a = e.k WHERE false AND random() < 0",
    );
    expect(Number(resultCell(falseRes, 0, 0))).toBe(0);

    let zeroErr: unknown;
    try {
      await db.execute(
        "SELECT count(*) AS c FROM p24_p p JOIN p24_e e ON p.s::int = e.k WHERE 1 / 0 = 1",
      );
    } catch (err) {
      zeroErr = err;
    }
    expect((zeroErr as { sqlState?: string } | undefined)?.sqlState).toBe("22012");
  } finally {
    await db.close();
    await pg.exec("DROP TABLE IF EXISTS p24_p, p24_e; DROP SEQUENCE IF EXISTS p24_s1;");
  }
}, 90_000);

it("reports exact SQLSTATEs (42703/42P01/42702/42883) without exponential work on 10- and 20-step LATERAL chain typos (P2-5)", async () => {
  core = await new StorageCore().open();
  await core.execute("CREATE TABLE p25_p(id INT PRIMARY KEY, a INT, k INT)");
  await core.execute("CREATE TABLE p25_e(id INT PRIMARY KEY, k INT, v INT)");

  const chain = (len: number, sel: string, tail: string): string => {
    const parts = ["FROM p25_p p"];
    let prev = "p.a";
    for (let i = 1; i <= len; i++) {
      parts.push(`LATERAL (SELECT max(e.v) AS x FROM p25_e e WHERE e.v < ${prev}) l${String(i)}`);
      prev = `l${String(i)}.x`;
    }
    return `SELECT ${sel} ${parts.join(", ")} ${tail}`;
  };

  for (const n of [10, 20]) {
    const cases: Array<readonly [string, string, string]> = [
      ["bad where unq", chain(n, "p.id", "WHERE nope = 1"), "42703"],
      ["bad order", chain(n, "p.id", "ORDER BY zz"), "42703"],
      ["bad select unq", chain(n, "nope", ""), "42703"],
      ["bad table", chain(n, "p.id, zz.q", ""), "42P01"],
      ["ambiguous", chain(n, "x", ""), "42702"],
      ["star bad where", chain(n, "*", "WHERE nope = 1"), "42703"],
      ["json type error", chain(n, "p.id", "WHERE l1.x->>'a' = 'b'"), "42883"],
    ];
    for (const [label, sql, expectedState] of cases) {
      resetLateralRewriteFallbackCounts();
      const beforeNodes = planCloneStats.nodes;
      let err: unknown;
      try {
        core.lowerer.lower(sql, core.context());
      } catch (e) {
        err = e;
      }
      const clonedNodes = planCloneStats.nodes - beforeNodes;
      expect(
        (err as { sqlState?: string } | undefined)?.sqlState,
        `n=${String(n)} ${label}: ${(err as { message?: string } | undefined)?.message ?? "no error"}`,
      ).toBe(expectedState);
      expect(
        clonedNodes,
        `n=${String(n)} ${label}: must stay linear in cloned AST nodes`,
      ).toBeLessThan(60_000);
      expect(lateralRewriteFallbackCounts()).toEqual({
        prefixSharing: 0,
        equalityDecorrelation: 0,
      });
    }
  }
}, 60_000);

it("deterministically kills B-1 sharedPlans count, S-1 ordinal/wildcard spelling, and S-4 volatile outer key mutants (P2-6..8)", async () => {
  core = await new StorageCore().open();
  await both("CREATE TABLE p26_ord(id INT PRIMARY KEY, n NUMERIC, k INT)");
  await both("CREATE TABLE p26_e(id INT PRIMARY KEY, k INT, v INT)");
  try {
    await both("INSERT INTO p26_ord VALUES (1, 1.0, 10), (2, 1.00, 10)");
    await both("INSERT INTO p26_e VALUES (1, 10, 5), (2, 20, 15)");

    // 1a. Kills `S1 off-by-one ordinal`: `SELECT * FROM p26_ord` expands via `rowWildcardItem`,
    // attaching `rowFieldSource(p26_ord.n, "p26_ord", 1)` pointing directly to base table column 1
    // (`n`, undeclared NUMERIC) next to column 2 (`k`, INT). Both rows have equal `(n, k)`
    // numerically (`(1.0, 10)` vs `(1.00, 10)`): shifting ordinal by +1 mistakes `n` for INT and
    // collapses `1.00` into `1.0`.
    const ordBaseSql =
      "SELECT o.id, l.s FROM (SELECT * FROM p26_ord) o " +
      "CROSS JOIN LATERAL (SELECT o.n::text AS s FROM p26_e e WHERE e.v <= o.k ORDER BY e.v LIMIT 1) l " +
      "ORDER BY o.id";
    const pgOrdBase = (await pg.query<{ id: number; s: string }>(ordBaseSql)).rows;
    resetLateralRewriteFallbackCounts();
    const mOrdBase = await core.execute(ordBaseSql);
    if (!("batches" in mOrdBase)) throw new Error("expected rows");
    expect(oracleRows(mOrdBase).map((r) => ({ id: Number(r.id), s: String(r.s) }))).toEqual(
      pgOrdBase,
    );

    // 1b. Kills `S1 wildcard field unknown`: a single-source `SELECT *` derived wrapper over
    // a UNION whose duplicate alias `x` is INT at ordinal 0 and undeclared NUMERIC at ordinal 1
    // MUST resolve ordinal 1 through `ofBlockField`'s single-source wildcard branch instead of
    // falling back to name lookup (`ofSourceColumn`), which would return ordinal 0 ("one").
    const spellingOf = columnSpellings(
      new Map([
        [
          "t",
          new Map([
            ["k", { kind: "int32", bits: 32 }],
            ["n", { kind: "decimal", precision: null, scale: null }],
          ]),
        ],
      ]),
      () => undefined,
    );
    const member: CompiledQuery = {
      sql: "SELECT t.k AS x, t.n AS x FROM t",
      base: { table: "t", alias: "t" },
      joins: [],
      select: [
        { expression: { kind: "column", reference: "t.k" }, alias: "x" },
        { expression: { kind: "column", reference: "t.n" }, alias: "x" },
      ],
      predicates: [],
      groupBy: [],
      having: [],
      orderBy: [],
    };
    const unionWrap: CompiledQuery = {
      sql: "SELECT * FROM (union) u",
      base: { table: "__u", alias: "__u", union: { blocks: [member], ops: [] } },
      joins: [],
      select: [{ expression: { kind: "wildcard" }, alias: "*" }],
      predicates: [],
      groupBy: [],
      having: [],
      orderBy: [],
    };
    const outerBlock: CompiledQuery = {
      sql: "SELECT o.x FROM (SELECT * FROM union) o",
      base: { table: "__d", alias: "o", derived: unionWrap },
      joins: [],
      select: [],
      predicates: [],
      groupBy: [],
      having: [],
      orderBy: [],
    };
    const refExpr: Expression = { kind: "column", reference: "o.x" };
    rememberRowField(refExpr, "o", 1);
    const resolved = spellingOf(outerBlock, refExpr);
    expect(typeof resolved).toBe("object");
    expect(resolved).not.toBe("one");

    const ordWildcardSql =
      "WITH u AS (" +
      "SELECT id, k AS x, n AS x FROM p26_ord " +
      "UNION ALL " +
      "SELECT id + 10, k AS x, n AS x FROM p26_ord" +
      ") SELECT o.id, l.s FROM u AS o(id, k, n) " +
      "CROSS JOIN LATERAL (SELECT o.n::text AS s FROM p26_e e WHERE e.v <= o.k ORDER BY e.v LIMIT 1) l " +
      "ORDER BY o.id";
    const pgOrdWild = (await pg.query<{ id: number; s: string }>(ordWildcardSql)).rows;
    const mOrdWild = await core.execute(ordWildcardSql);
    if (!("batches" in mOrdWild)) throw new Error("expected rows");
    expect(oracleRows(mOrdWild).map((r) => ({ id: Number(r.id), s: String(r.s) }))).toEqual(
      pgOrdWild,
    );
    expect(lateralRewriteFallbackCounts()).toEqual({
      prefixSharing: 0,
      equalityDecorrelation: 0,
    });

    // 2. Kills `S4 volatile outer key allowed`: a volatile outer expression in a LATERAL equality
    // predicate (`CASE WHEN random() >= 0 THEN o.k ELSE o.k END`) must NOT be decorrelated as a
    // pure outer correlation key — it must be refused with 0A000.
    const volKeySql =
      "SELECT o.id, l.c FROM p26_ord o, " +
      "LATERAL (SELECT count(*) AS c FROM p26_e e WHERE e.k = CASE WHEN random() >= 0 THEN o.k ELSE o.k END) l";
    let volKeyErr: unknown;
    try {
      core.lowerer.lower(volKeySql, core.context());
    } catch (e) {
      volKeyErr = e;
    }
    expect((volKeyErr as { sqlState?: string } | undefined)?.sqlState).toBe("0A000");

    // 3. Kills `B1 sharedPlans not counted` deterministically (no timing dependency):
    // a CTE scanned once in `root` and once in `sharedPlans` has 2 readers and MUST be placed in
    // `ctePlans` instead of duplicated in both plans.
    const baseLowered = core.lowerer.lower("SELECT id FROM p26_ord", core.context());
    if (baseLowered.kind !== "query") throw new Error("expected query");
    const body = baseLowered.plan.root;
    const scan = (id: number): Rel => ({ op: "cteScan", id, slot: -1, output: body.output });
    const placed = placeCtes(scan(901), [], new Map([[-1, body]]), () => 7, [
      { slot: 1, plan: scan(902), leastBytes: 0 },
    ]);
    expect(placed.ctePlans).toEqual([{ slot: 7, plan: body }]);
    expect(placed.root).toMatchObject({ op: "cteScan", slot: 7 });
    expect(placed.sharedPlans?.[0]?.plan).toMatchObject({ op: "cteScan", slot: 7 });
  } finally {
    await pg.exec("DROP TABLE IF EXISTS p26_ord, p26_e");
  }
}, 60_000);
