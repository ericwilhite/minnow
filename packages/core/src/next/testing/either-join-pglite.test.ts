/**
 * Joins on an OR of equalities (exec/join-either.ts) against PostgreSQL: joins, EXISTS and
 * correlated counts. PostgreSQL's rows are the authority; the index's observer only says whether
 * the lookups ran and how many pairs they formed.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it } from "vitest";
import { createReach, EITHER_JOIN_SQL_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { observeEitherJoins } from "../exec/join-either.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

let pg: PGlite;
let core: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  await pg.exec("SET TIME ZONE 'UTC'");
}, 60_000);
afterEach(async () => {
  observeEitherJoins(null);
  await core.close();
});
afterAll(async () => {
  await pg.close();
});

async function both(sql: string): Promise<void> {
  await pg.exec(sql);
  await core.execute(sql);
}

/** Per value type: its column, an SQL type, literals, and operands that equal other rows' values. */
const TYPES = [
  {
    column: "i",
    type: "INT",
    state: "integer",
    value: fc.integer({ min: 0, max: 90 }).map(String),
    computed: (c: string) => `${c} + 1`,
  },
  {
    column: "b",
    type: "BIGINT",
    state: "bigint past 2^53",
    value: fc.integer({ min: 0, max: 60 }).map((n) => String(9007199254740985n + BigInt(n))),
    computed: (c: string) => `${c} - 1`,
  },
  {
    column: "f",
    type: "DOUBLE PRECISION",
    state: "double with NaN and -0",
    value: fc.oneof(
      { weight: 9, arbitrary: fc.integer({ min: 0, max: 90 }).map((n) => String(n / 4)) },
      { weight: 1, arbitrary: fc.constantFrom("'NaN'", "'-0'", "0", "'Infinity'") },
    ),
    computed: (c: string) => `${c} * 2`,
  },
  {
    column: "n",
    type: "NUMERIC",
    state: "numeric of several scales",
    value: fc
      .tuple(fc.integer({ min: 0, max: 80 }), fc.constantFrom("", ".0", ".00", ".50"))
      .map(([n, tail]) => `${String(n)}${tail}`),
    computed: (c: string) => `${c} + 0.50`,
  },
  {
    column: "s",
    type: "TEXT",
    state: "text",
    value: fc
      .tuple(fc.integer({ min: 0, max: 80 }), fc.boolean())
      .map(([n, long]) => `'${long ? "https://example.test/".repeat(5) : "S"}${String(n)}'`),
    computed: (c: string) => `lower(${c})`,
  },
  {
    column: "d",
    type: "DATE",
    state: "date",
    value: fc
      .integer({ min: 0, max: 80 })
      .map((n) => `'${new Date(Date.UTC(2024, 0, 15 + n)).toISOString().slice(0, 10)}'`),
    computed: (c: string) => `${c} + 1`,
  },
  {
    column: "u",
    type: "UUID",
    state: "uuid",
    value: fc
      .integer({ min: 0, max: 80 })
      .map((n) => `'00000000-0000-4000-8000-${String(n).padStart(12, "0")}'`),
    computed: null,
  },
  {
    column: "o",
    type: "BOOLEAN",
    state: "boolean",
    value: fc.constantFrom("TRUE", "FALSE"),
    computed: null,
  },
] as const;

async function load(table: string, rows: number, seed: number): Promise<void> {
  const columns = TYPES.map(({ column, type }) => `${column} ${type}, ${column}2 ${type}`);
  await both(`CREATE TABLE ${table} (id INT PRIMARY KEY, k INT, ${columns.join(", ")})`);
  const nullable = (value: fc.Arbitrary<string>) =>
    fc.oneof({ weight: 10, arbitrary: value }, { weight: 1, arbitrary: fc.constant("NULL") });
  const row = fc.tuple(
    nullable(fc.integer({ min: 0, max: 2 }).map(String)),
    ...TYPES.flatMap(({ value }) => [nullable(value), nullable(value)]),
  );
  const values = fc
    .sample(row, { seed, numRuns: rows })
    .map((cells, id) => `(${[String(id + 1), ...cells].join(", ")})`);
  await both(`INSERT INTO ${table} VALUES ${values.join(", ")}`);
}

const arm = fc.nat({ max: TYPES.length - 1 }).chain((at) =>
  fc.record({
    at: fc.constant(at),
    probe: fc.constantFrom("", "2"),
    build: fc.constantFrom("", "2"),
    computed: fc.constantFrom("none", "none", "none", "probe", "build"),
    rest: fc.constantFrom("", "", "", "x.i2 < y.i2", "y.o", "x.id % 3 = 1", "x.k = y.k"),
  }),
);

/** Rows as text: `7` and `7.0` differ, as do `0` and `-0`. */
const texts = (rows: ReadonlyArray<Record<string, unknown>>) =>
  rows.map((row) =>
    Object.values(row).map((v) => (v === null ? null : String(v as number | string))),
  );

const PAIRS =
  "count(*) AS n, count(x.id) AS xs, count(y.id) AS ys, min(y.id) AS lo, max(y.id) AS hi, sum(y.id * 7 + x.id) AS total";
const KINDS = ["inner", "left", "right", "exists", "not exists", "count per row"] as const;

function statement(kind: (typeof KINDS)[number], x: string, y: string, on: string): string {
  return kind === "exists" || kind === "not exists"
    ? `SELECT x.id FROM ${x} x WHERE ${kind === "exists" ? "" : "NOT "}EXISTS (SELECT 1 FROM ${y} y WHERE ${on}) ORDER BY 1`
    : kind === "count per row"
      ? `SELECT x.id, (SELECT count(*) FROM ${y} y WHERE ${on}) AS n FROM ${x} x ORDER BY 1`
      : `SELECT x.id, ${PAIRS} FROM ${x} x ${kind.toUpperCase()} JOIN ${y} y ON ${on} GROUP BY x.id ORDER BY 1`;
}

/**
 * Fails for a pair of one id. PostgreSQL tests conditions by their cost, so this one is dear and
 * stands last: it reads the pairs the OR holds for.
 */
const FAILING = `100 / (x.id - y.id)${" + 1 - 1".repeat(8)} < 50`;

it.each(seedsFor("next-either-join-sql", [0x7b01, 0x7b02]))(
  "matches PostgreSQL's rows for an OR of equalities (seed %i)",
  async (seed) => {
    const reach = createReach<string>("either-or joins", EITHER_JOIN_SQL_REACH);
    core = await new StorageCore().open();
    await pg.exec("DROP TABLE IF EXISTS few; DROP TABLE IF EXISTS many");
    await load("few", 90, seed);
    await load("many", 400, seed + 1);
    await fc.assert(
      fc.asyncProperty(
        fc.array(arm, { minLength: 2, maxLength: 3 }),
        fc.constantFrom(...KINDS),
        fc.constantFrom(["few", "many"], ["many", "few"], ["many", "many"]),
        fc.constantFrom("", "", "", "x.k = y.k", "(x.id + y.id) % 3 <> 1", "x.i < y.i", FAILING),
        fc.boolean(),
        async (arms, kind, [x = "", y = ""], other, first) => {
          reach.beginHistory();
          // EXISTS stops at its first match, so whether PostgreSQL meets a failing pair of the
          // same row depends on the order it reads the rows in.
          const beside = other === FAILING && kind.endsWith("exists") ? "" : other;
          const disjuncts = arms.map(({ at, probe, build, computed, rest }) => {
            const { column, computed: change } = TYPES[at] ?? TYPES[0];
            const operand = (side: string, second: string, on: boolean) =>
              on && change !== null
                ? change(`${side}.${column}${second}`)
                : `${side}.${column}${second}`;
            const equality = `${operand("x", probe, computed === "probe")} = ${operand("y", build, computed === "build")}`;
            if (computed !== "none" && change !== null) reach.reach("computed operand");
            return rest === "" ? equality : `(${equality} AND ${rest})`;
          });
          const either = `(${disjuncts.join(" OR ")})`;
          const on =
            beside === ""
              ? either
              : first && beside !== FAILING
                ? `${beside} AND ${either}`
                : `${either} AND ${beside}`;
          const sql = statement(kind, x, y, on);
          let built = 0;
          observeEitherJoins((event) => {
            if (event === "built") built++;
          });
          const run = async (query: () => Promise<unknown>) => {
            try {
              return await query();
            } catch (error) {
              const { code, sqlState } = error as { code?: string; sqlState?: string };
              return sqlState ?? code;
            }
          };
          const actual = await run(async () => {
            const result = await core.execute(sql);
            if (!("batches" in result)) throw new Error("Expected rows");
            return texts(oracleRows(result));
          });
          observeEitherJoins(null);
          let expected: ReadonlyArray<Record<string, unknown>> = [];
          const authority = await run(async () => {
            expected = (await pg.query<Record<string, unknown>>(sql)).rows;
            return texts(expected);
          });
          expect(actual, sql).toEqual(authority);
          reach.reach(kind);
          reach.reach(arms.length === 2 ? "two arms" : "three arms");
          for (const { at } of arms) reach.reach(TYPES[at]?.state ?? "");
          if (arms.some(({ rest }) => rest !== "")) reach.reach("another condition in an arm");
          if (new Set(arms.map(({ at, probe }) => `${String(at)}${probe}`)).size < arms.length)
            reach.reach("one column in two arms");
          if (beside === "x.k = y.k") reach.reach("equality beside the OR");
          else if (beside === FAILING) reach.reach("a condition that can fail");
          else if (beside !== "") reach.reach("another condition beside the OR");
          if (built > 0) reach.reach("index built");
          if (kind === "left" && expected.some((row) => row.lo === null))
            reach.reach("no match for a row");
          if (kind === "inner" && expected.length > 0) {
            reach.reach("matches");
            // Pairs of the arms on their own, less the pairs of the OR, met several of them.
            const each = disjuncts.map((one) => `(CASE WHEN ${one} THEN 1 ELSE 0 END)`).join(" + ");
            const twice = await pg.query<{ n: number }>(
              `SELECT count(*)::int AS n FROM ${x} x JOIN ${y} y ON ${either} WHERE ${each} > 1`,
            );
            if ((twice.rows[0]?.n ?? 0) > 0) reach.reach("a pair of several arms");
          }
        },
      ),
      { seed, numRuns: 160 },
    );
    reach.assertReached();
  },
  180_000,
);

it("forms the matching pairs alone, each once", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS few; DROP TABLE IF EXISTS many");
  await both("CREATE TABLE few (id INT PRIMARY KEY, a INT, c TEXT)");
  await both("CREATE TABLE many (id INT PRIMARY KEY, b INT, d TEXT)");
  await both(
    "INSERT INTO few SELECT g, g % 700, 'k' || (g % 500) FROM generate_series(1, 2000) AS s(g)",
  );
  await both(
    "INSERT INTO many SELECT g, g % 900, 'k' || (g % 1100) FROM generate_series(1, 4000) AS s(g)",
  );
  for (const [kind, on] of [
    ["inner", "x.a = y.b OR x.c = y.d"],
    ["left", "x.a = y.b OR x.c = y.d"],
    ["right", "x.a = y.b OR x.c = y.d"],
  ] as const) {
    let pairs = 0;
    let built = 0;
    observeEitherJoins((event, offered) => {
      if (event === "built") built++;
      pairs += offered;
    });
    const sql = `SELECT count(*) AS n, count(y.id) AS ys, sum(x.id) AS xs FROM few x ${kind} JOIN many y ON ${on}`;
    const result = await core.execute(sql);
    observeEitherJoins(null);
    if (!("batches" in result)) throw new Error("Expected rows");
    expect(texts(oracleRows(result)), sql).toEqual(
      texts((await pg.query<Record<string, unknown>>(sql)).rows),
    );
    const matches = await pg.query<{ n: number }>(
      `SELECT count(*)::int AS n FROM few x JOIN many y ON ${on}`,
    );
    expect(built).toBe(1);
    // Rows read before the index was built met every build row; the rest only their matches.
    expect(pairs).toBeLessThanOrEqual(matches.rows[0]?.n ?? 0);
    expect(pairs).toBeGreaterThan((matches.rows[0]?.n ?? 0) * 0.9);
  }
}, 60_000);

it("raises the errors PostgreSQL raises, for pairs that match nothing too", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS few; DROP TABLE IF EXISTS many");
  await both("CREATE TABLE few (id INT PRIMARY KEY, a INT, z INT)");
  await both("CREATE TABLE many (id INT PRIMARY KEY, a INT, z INT)");
  await both("INSERT INTO few SELECT g, g, g % 50 FROM generate_series(1, 300) AS s(g)");
  await both("INSERT INTO many SELECT g, g + 200, g % 40 FROM generate_series(1, 300) AS s(g)");
  await both("INSERT INTO few VALUES (301, NULL, 7)");
  for (const on of [
    // The failing condition is read before the equality, for every pair.
    "(1 / (x.z - y.z) >= 0 AND x.a = y.a) OR x.id = y.id",
    // Read after an equality that is NULL, which does not end an AND.
    "(x.a = y.a AND 1 / (x.z - 7) >= 0) OR x.id = y.id",
    // Never read: the equality is false where it would fail.
    "(x.a = y.a AND 1 / (x.id - y.id) >= 0) OR x.a = y.id + 1000",
    // An operand that fails, of one arm.
    "x.a = 10 / (y.z - 5) OR x.id = y.id",
    "x.id = y.id OR x.a = 10 / (y.z - 100)",
    // Before the OR, and cheaper: read for every pair.
    "1 / (x.id - y.id) <= 0 AND (x.a = y.a + 0 + 0 + 0 OR x.a = y.z + 0 + 0 + 0)",
    // Beside the OR, for the row whose OR is NULL: never read. For one whose OR holds: read.
    "(x.a = y.a OR x.a = y.z) AND 1 / (x.id - 301 + y.id * 0) <= 0",
    "(x.a = y.a OR x.a = y.z) AND 1 / (x.id - 300 + y.id * 0) <= 0",
  ]) {
    const sql = `SELECT count(*) AS n FROM few x JOIN many y ON ${on}`;
    const outcome = async (query: () => Promise<unknown>) => {
      try {
        return await query();
      } catch (error) {
        const { code, sqlState } = error as { code?: string; sqlState?: string };
        return sqlState ?? code;
      }
    };
    expect(
      await outcome(async () => {
        const result = await core.execute(sql);
        if (!("batches" in result)) throw new Error("Expected rows");
        return texts(oracleRows(result));
      }),
      sql,
    ).toEqual(
      await outcome(async () => texts((await pg.query<Record<string, unknown>>(sql)).rows)),
    );
  }
}, 60_000);
