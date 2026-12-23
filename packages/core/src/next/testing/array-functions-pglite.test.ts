/**
 * array_length, array_ndims, array_lower, array_upper, cardinality, array_position and subscripts
 * of a constructed array, over generated arrays of every element type, against PGlite: values,
 * NULLs, types, SQLSTATEs.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { ARRAY_FUNCTIONS_REACH, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { FULL_THEN_ONE, PostgresPair } from "./postgres-pair.test-support.js";

/** Each column's element type and a few constants: unequal spellings of equal values among them. */
const COLUMNS = {
  i: ["INT", ["0", "1", "-7", "2147483647"]],
  t: ["TEXT", ["''", "'a'", "'A'", "'é'", "'ab'", "'a '"]],
  m: [
    "NUMERIC",
    ["1.5", "1.50", "0", "0.00", "-3", "'NaN'", "'Infinity'", "123456789012345678901.5"],
  ],
  f: ["DOUBLE PRECISION", ["0", "'-0'", "1.5", "'NaN'", "'-Infinity'"]],
  r: ["REAL", ["0", "'-0'", "0.1", "'NaN'"]],
  v: ["INTERVAL", ["'1 mon'", "'30 days'", "'720:00'", "'-1 day'", "'00:00:01'"]],
  d: ["DATE", ["'2024-01-01'", "'1999-12-31'", "'infinity'"]],
  z: ["TIMESTAMPTZ", ["'2024-01-01 00:00+00'", "'2024-01-01 01:00+01'", "'2024-01-02 00:00+00'"]],
  u: ["UUID", ["'00000000-0000-0000-0000-000000000001'", "'ffffffff-0000-0000-0000-000000000001'"]],
  b: ["BOOLEAN", ["true", "false"]],
  g: ["BIGINT", ["1", "9007199254740993", "9007199254740992"]],
} as const;
type Column = keyof typeof COLUMNS;
const NAMES = Object.keys(COLUMNS) as Column[];

const itemOf = (column: Column): fc.Arbitrary<string> =>
  fc.oneof(
    { weight: 6, arbitrary: fc.constantFrom<string>(...COLUMNS[column][1]) },
    { weight: 1, arbitrary: fc.constant("NULL") },
  );
const arrayOf = (column: Column): fc.Arbitrary<string> => {
  const list = (length: { minLength?: number; maxLength: number }) =>
    fc
      .array(itemOf(column), length)
      .map((items) => `ARRAY[${items.join(", ")}]::${COLUMNS[column][0]}[]`);
  return fc.oneof(
    { weight: 12, arbitrary: list({ maxLength: 9 }) },
    { weight: 3, arbitrary: fc.constant("NULL") },
    {
      weight: 1,
      arbitrary: fc
        .tuple(list({ minLength: 2, maxLength: 2 }), list({ minLength: 2, maxLength: 2 }))
        .map(([a, b]) => `ARRAY[${a}, ${b}]`),
    },
  );
};
const rowOf = fc.tuple(
  fc.oneof(fc.integer({ min: -1, max: 5 }).map(String), fc.constant("NULL")),
  ...NAMES.flatMap((column) => [arrayOf(column), itemOf(column)]),
);

let pair: PostgresPair;
beforeAll(async () => {
  pair = await PostgresPair.open(16);
  for (const table of ["d", "big"])
    await pair.run(
      `CREATE TABLE ${table}(id INT PRIMARY KEY, n INT, ${NAMES.map(
        (name) => `${name}_s ${COLUMNS[name][0]}[], ${name} ${COLUMNS[name][0]}`,
      ).join(", ")})`,
    );
}, 60_000);
afterAll(() => pair.close());

const startingAtOne = (sql: string): string => sql.replace(/, (?:n|NULL)\)$/u, ", 1)");

const ROWS = 40;
const seeds = seedsFor("next-array-functions", [0x7e01, 0x7e02, 0x7e03]);
it.each(seeds)(
  "agrees with PostgreSQL over generated arrays (seed %i)",
  async (seed) => {
    const reach = createReach<string>("array functions", ARRAY_FUNCTIONS_REACH);
    await pair.run("DELETE FROM d");
    const rows = fc.sample(rowOf, { seed, numRuns: ROWS });
    await pair.run(
      `INSERT INTO d VALUES ${rows.map((values, id) => `(${String(id)}, ${values.join(", ")})`).join(", ")}`,
    );
    if (seed % 2 === 1) await pair.store();
    interface Form {
      readonly sql: string;
      readonly points: readonly string[];
    }
    const forms = fc.constantFrom(...NAMES).chain((name) => {
      const wanted = fc.oneof(fc.constant<string>(name), itemOf(name));
      const start = fc.constantFrom("", "", "", ", 2", ", -1", ", n", ", NULL");
      return fc.oneof<Array<fc.WeightedArbitrary<Form>>>(
        {
          weight: 4,
          arbitrary: fc.tuple(wanted, start).map(([item, from]) => ({
            sql: `array_position(${name}_s, ${item}${from})`,
            points: [`position ${name}`, ...(from === "" ? [] : ["position start"])],
          })),
        },
        {
          weight: 1,
          arbitrary: fc
            .constantFrom(
              "array_position(i_s, m)",
              "array_position(g_s, i)",
              "array_position(f_s, g)",
            )
            .map((sql) => ({ sql, points: ["position mixed types"] })),
        },
        {
          weight: 3,
          arbitrary: fc
            .tuple(
              fc.constantFrom("array_length", "array_lower", "array_upper"),
              fc.constantFrom("1", "2", "n", "0", "NULL"),
            )
            .map(([fn, dimension]) => ({ sql: `${fn}(${name}_s, ${dimension})`, points: [fn] })),
        },
        {
          weight: 1,
          arbitrary: fc
            .constantFrom("array_ndims", "cardinality")
            .map((fn) => ({ sql: `${fn}(${name}_s)`, points: [fn] })),
        },
        {
          weight: 1,
          arbitrary: fc
            .constantFrom("n", "1", "3")
            .map((at) => ({ sql: `(ARRAY[${name}, ${name}_s[2], NULL])[${at}]`, points: ["at"] })),
        },
      );
    });
    await fc.assert(
      fc.asyncProperty(
        forms,
        fc.constantFrom("row", "row", "row", "table", "filter"),
        fc.nat(ROWS - 1),
        async ({ sql: form, points }, shape, id) => {
          reach.beginHistory();
          // Over many rows, which row's refusal comes first is not defined: a NULL start or an
          // array of two dimensions. So only one row at a time has a NULL start.
          const sql =
            shape !== "row" && points.includes("position start") ? startingAtOne(form) : form;
          const statement =
            shape === "row"
              ? `SELECT ${sql} AS v FROM d WHERE id = ${String(id)}`
              : shape === "table"
                ? `SELECT id, ${sql} AS v FROM d ORDER BY id`
                : `SELECT id FROM d WHERE (${sql}) IS NOT NULL ORDER BY id`;
          const code = await pair.compare(statement);
          reach.reach(shape);
          if (code !== null) reach.reach(`position ${code}`);
          else if (shape === "row") {
            const [cells] = (await pair.postgres(statement)).rows as unknown[][];
            for (const point of points)
              reach.reach(
                /^position (start|mixed)/u.test(point)
                  ? point
                  : `${point} ${cells?.[0] === null ? "null" : "value"}`,
              );
          }
        },
      ),
      { seed, numRuns: 900 },
    );
    reach.assertReached();
  },
  180_000,
);

it.each(["last_null", "last_value"])(
  "over a full batch and then one row (%s)",
  async (last) => {
    const at = String(FULL_THEN_ONE - 1);
    await pair.run("DELETE FROM big");
    await pair.run(`INSERT INTO big (id, n, i_s, i, t_s, t, m_s, m)
      SELECT g, 1 + g % 3, ARRAY[g % 5, NULL, g], g % 5, ARRAY['a' || g % 3, 'b'], 'a' || g % 2,
        ARRAY[1.5, g], 1.50 FROM generate_series(0, ${at}) AS s(g)`);
    if (last === "last_null")
      await pair.run(`UPDATE big SET n = NULL, i_s = NULL, i = NULL, t_s = NULL, t = NULL, m_s = NULL,
        m = NULL WHERE id = ${at}`);
    await pair.store();
    for (const sql of [
      "array_length(i_s, n)",
      "cardinality(t_s)",
      "array_position(i_s, i)",
      "array_position(t_s, t)",
      "array_position(m_s, m)",
      "array_position(i_s, NULL)",
      "(ARRAY[i, n])[n]",
    ])
      await pair.compare(`SELECT id, ${sql} AS v FROM big ORDER BY id`);
  },
  60_000,
);

it.each([
  ["SELECT array_length(ARRAY[1, 2, 3], 1) AS a, cardinality('{}'::int[]) AS b", null],
  ["SELECT array_length('{}'::int[], 1) AS v", null],
  ["SELECT (ARRAY['a', 'b'])[2] AS v, (ARRAY[1, 2])[3] AS w, ('{1,2}'::int[])[1] AS x", null],
  ["SELECT array_length(array_agg(id), 1) AS v FROM d", null],
  ["SELECT array_position(ARRAY['a', 'b'], 'b') AS v", null],
  ["SELECT array_position('{a,b}', 'b'::text) AS v", null],
  ["SELECT array_position(NULL, 1) AS v", null],
  ["SELECT array_position(ARRAY[1, 2], 2.0) AS v, array_position(ARRAY[1, 2], 2.5) AS w", null],
  ["SELECT array_position(ARRAY[1, 2], 'x') AS v", "22P02"],
  ["SELECT array_position(ARRAY[1, 2], true) AS v", "42883"],
  ["SELECT array_position(ARRAY[1, 2], 1, 2::bigint) AS v", "42883"],
  ["SELECT array_position(id, 1) AS v FROM d", "42883"],
  ["SELECT array_length(id, 1) AS v FROM d", "42883"],
  ["SELECT array_length(NULL, 1) AS v", "42804"],
  ["SELECT cardinality('{1}') AS v", "42804"],
  ["SELECT cardinality(ARRAY[1], 1) AS v", "42883"],
  ["SELECT array_length(ARRAY[1]) AS v", "42883"],
  ["SELECT array_length(ARRAY[1], 1::bigint) AS v", "42883"],
  ["SELECT array_length(ARRAY[1], '1') AS v", null],
])("%s", async (sql, code) => {
  expect(await pair.compare(sql)).toBe(code);
});
