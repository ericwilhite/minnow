/** BOOLEAN ↔ INTEGER casts against PostgreSQL (PGlite), the authority for every value and refusal. */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { BOOL_INT_CAST_REACH, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { FULL_THEN_ONE, PostgresPair } from "./postgres-pair.test-support.js";

let pair: PostgresPair;
const TABLES = ["small", "last_null", "last_value"] as const;
beforeAll(async () => {
  pair = await PostgresPair.open(2048);
  for (const [name, rows, last] of [
    ["small", 23, "g % 5 = 4"],
    ["last_null", FULL_THEN_ONE, `g = ${String(FULL_THEN_ONE - 1)}`],
    ["last_value", FULL_THEN_ONE, `g % 3 = 1 AND g < ${String(FULL_THEN_ONE - 1)}`],
  ] as const) {
    await pair.run(
      `CREATE TABLE ${name}(id INT PRIMARY KEY, f BOOLEAN, n INT, s SMALLINT, b BIGINT, d DOUBLE PRECISION, m NUMERIC, t TEXT, dt DATE)`,
    );
    await pair.run(
      `INSERT INTO ${name} SELECT g, CASE WHEN ${last} THEN NULL ELSE g % 2 = 0 END,
         CASE WHEN ${last} THEN NULL WHEN g % 4 = 0 THEN 0 WHEN g % 4 = 1 THEN -2147483648 ELSE g END,
         1, 1, 1, 1, CASE WHEN g % 2 = 0 THEN 'yes' ELSE 'off' END, DATE '2024-01-01'
       FROM generate_series(0, ${String(rows - 1)}) AS s(g)`,
    );
  }
}, 120_000);
afterAll(() => pair.close());

const flags = fc.constantFrom(
  "f",
  "(id % 3 = 0)",
  "(f AND id > 5)",
  "(n > 3)",
  "true",
  "NULL::boolean",
);
const numbers = fc.constantFrom("n", "(id % 4)", "(n / 2)", "0", "-7", "NULL::int");
const toInt = fc
  .tuple(flags, fc.constantFrom("postfix", "CAST", "CASE"))
  .map(([sql, form]) =>
    form === "postfix"
      ? `${sql}::int`
      : form === "CAST"
        ? `CAST(${sql} AS INTEGER)`
        : `CASE WHEN id % 2 = 0 THEN ${sql}::int ELSE 9 END`,
  );
const toBool = fc
  .tuple(numbers, fc.boolean())
  .map(([sql, postfix]) => (postfix ? `${sql}::boolean` : `CAST(${sql} AS BOOLEAN)`));

it.each(seedsFor("next-bool-int-cast", [0xb001, 0xb002]))(
  "agree with PostgreSQL (seed %i)",
  async (seed) => {
    const reach = createReach("bool ↔ int casts", BOOL_INT_CAST_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...TABLES),
        toInt,
        toBool,
        fc.constantFrom("select", "sum", "filter", "group", "round trip"),
        async (table, int, bool, shape) => {
          reach.beginHistory();
          reach.reach(table);
          reach.reach(shape);
          const tail = `FROM ${table} WHERE id < 40 OR id > ${String(FULL_THEN_ONE - 5)} ORDER BY id`;
          await pair.compare(
            shape === "select"
              ? `SELECT id, ${int} AS i, ${bool} AS b ${tail}`
              : shape === "sum"
                ? `SELECT sum(${int}) AS s, avg(${int}) AS a, count(${bool}) AS c, bool_or(${bool}) AS o FROM ${table}`
                : shape === "filter"
                  ? `SELECT count(*) AS c, max(id) AS m FROM ${table} WHERE ${bool} AND ${int} = 1`
                  : shape === "group"
                    ? `SELECT ${int} AS i, count(*) AS c, max(id) AS m FROM ${table} GROUP BY 1 ORDER BY 1`
                    : `SELECT id, (${int})::boolean AS b, (${bool})::int + 1 AS i ${tail}`,
          );
        },
      ),
      { seed, numRuns: 60 },
    );
    reach.assertReached();
  },
  120_000,
);

/** pg_cast has the pair for INTEGER only, and never applies it without a cast. */
it.each([
  "SELECT s::boolean FROM small",
  "SELECT b::boolean FROM small",
  "SELECT d::boolean FROM small",
  "SELECT m::boolean FROM small",
  "SELECT f::smallint FROM small",
  "SELECT f::bigint FROM small",
  "SELECT f::numeric FROM small",
  "SELECT f::float8 FROM small",
  "SELECT dt::boolean FROM small",
  "SELECT f + 1 FROM small",
  "SELECT id FROM small WHERE f = 1",
  "SELECT id FROM small WHERE n",
  "SELECT sum(f) FROM small",
  "INSERT INTO small(id, f) VALUES (1000, 1)",
  "INSERT INTO small(id, n) VALUES (1000, true)",
])("refuses as PostgreSQL does: %s", async (sql) => {
  expect(await pair.compare(sql)).not.toBeNull();
});

it("casts parameters and written values", async () => {
  for (const [sql, params] of [
    ["SELECT $1::boolean::int AS v", [true]],
    ["SELECT $1::int::boolean AS v", [5]],
    ["SELECT $1::int::boolean AS v", [null]],
    ["SELECT count(*) AS v FROM small WHERE f::int = $1", [1]],
  ] as const)
    await pair.compare(sql, params);
  for (const sql of [
    "INSERT INTO small(id, f, n) VALUES (500, 3::boolean, false::int)",
    "UPDATE small SET f = n::boolean, n = f::int WHERE id >= 10",
  ])
    await pair.run(sql);
  await pair.compare("SELECT id, f, n FROM small ORDER BY id");
});
