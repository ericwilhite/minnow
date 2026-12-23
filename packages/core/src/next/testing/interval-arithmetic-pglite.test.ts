/**
 * `interval ± interval`, `- interval`, `interval * n`, `n * interval` and `interval / n`, and what
 * they are added to, over generated intervals and factors, against PGlite.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createReach, INTERVAL_ARITHMETIC_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { FULL_THEN_ONE, PostgresPair } from "./postgres-pair.test-support.js";

const small = fc.integer({ min: -40, max: 40 });
/** Fields near zero, whose fractions cascade, and fields near the ends of int4 and int8. */
const interval = fc.oneof(
  {
    weight: 12,
    arbitrary: fc
      .tuple(small, small, fc.integer({ min: -200_000_000_000, max: 200_000_000_000 }))
      .map(
        ([months, days, micros]) =>
          `'${String(months)} months ${String(days)} days ${String(micros)} microseconds'::interval`,
      ),
  },
  {
    weight: 3,
    arbitrary: fc.constantFrom(
      "'1 day'::interval",
      "'1 month'::interval",
      "'1 year 1 microsecond'::interval",
      "'0'::interval",
      "'1 day -24:00:00'::interval",
    ),
  },
  {
    weight: 3,
    arbitrary: fc.constantFrom(
      "'2147483647 months'::interval",
      "'-2147483648 months'::interval",
      "'-2147483648 days'::interval",
      "'2147483647 days'::interval",
      "'9223372036854775807 microseconds'::interval",
      "'-9223372036854775807 microseconds'::interval",
      "'infinity'::interval",
      "'-infinity'::interval",
    ),
  },
  { weight: 2, arbitrary: fc.constant("NULL") },
);
const whole = fc.oneof(
  { weight: 8, arbitrary: fc.integer({ min: -12, max: 12 }).map(String) },
  { weight: 2, arbitrary: fc.constantFrom("2147483647", "-2147483648", "0", "1", "-1") },
  { weight: 1, arbitrary: fc.constant("NULL") },
);
const exact = fc.oneof(
  {
    weight: 8,
    arbitrary: fc
      .tuple(fc.integer({ min: -9999, max: 9999 }), fc.integer({ min: 0, max: 4 }))
      .map(([digits, scale]) => (digits / 10 ** scale).toFixed(scale)),
  },
  { weight: 1, arbitrary: fc.constantFrom("0.5", "0", "'NaN'", "'Infinity'", "1e30") },
  { weight: 1, arbitrary: fc.constant("NULL") },
);
const double = fc.oneof(
  {
    weight: 8,
    arbitrary: fc.double({ min: -100, max: 100, noNaN: true }).map((v) => `'${String(v)}'`),
  },
  {
    weight: 3,
    arbitrary: fc.constantFrom(
      "'NaN'",
      "'Infinity'",
      "'-Infinity'",
      "'0'",
      "'1e300'",
      "'1e-300'",
      "'0.5'",
    ),
  },
  { weight: 1, arbitrary: fc.constant("NULL") },
);
const row = fc.tuple(interval, interval, whole, exact, double);

/** `$i`, `$n`, `$m` and `$d` are constants of the four types. */
const FORMS = {
  "+": ["a + b", "a + $i", "a + INTERVAL '1 day'", "$i + a"],
  "-": ["a - b", "a - $i", "a - INTERVAL '1 day'", "a - INTERVAL '1 day' * n"],
  negate: ["-a", "-(a + b)", "- INTERVAL '1 month 2 days'", "-$i::interval"],
  "* double": ["a * d", "a * $d::float8"],
  "* integer": ["a * n", "a * $n", "a * n * 2", "INTERVAL '1 day' * n"],
  "* numeric": ["a * m", "a * $m::numeric"],
  "number first": ["n * a", "m * a", "d * a", "2 * a", "n * INTERVAL '1 day'"],
  "/ double": ["a / d", "a / $d::float8"],
  "/ integer": ["a / n", "a / $n", "INTERVAL '1 month' / n", "INTERVAL '-2147483648 days' / $n"],
  "/ numeric": ["a / m", "a / 1.5", "a / $m::numeric"],
  "date and time": [
    "TIMESTAMP '2024-01-31' + INTERVAL '1 month' * (n % 7)",
    "INTERVAL '1 day' * (n % 7) + DATE '2024-02-28'",
    "TIMESTAMPTZ '2024-01-31 00:00+00' - INTERVAL '1 hour' / 2",
    "TIME '23:00' + INTERVAL '1 hour' * (n % 7)",
    "INTERVAL '1 day' + TIMESTAMP '2024-02-28'",
  ],
} as const;
type Form = keyof typeof FORMS;
const form = fc
  .constantFrom(...(Object.keys(FORMS) as Form[]))
  .chain((name) => fc.constantFrom<string>(...FORMS[name]).map((sql) => ({ name, sql })));

const ROWS = 60;
let pair: PostgresPair;
beforeAll(async () => {
  pair = await PostgresPair.open(16);
  for (const table of ["d", "big"])
    await pair.run(
      `CREATE TABLE ${table}(id INT PRIMARY KEY, a INTERVAL, b INTERVAL, n INT, m NUMERIC, d DOUBLE PRECISION)`,
    );
}, 60_000);
afterAll(() => pair.close());

const seeds = seedsFor("next-interval-arithmetic", [0x7f01, 0x7f02, 0x7f03]);
it.each(seeds)(
  "agrees with PostgreSQL over generated intervals (seed %i)",
  async (seed) => {
    const reach = createReach<string>("interval arithmetic", INTERVAL_ARITHMETIC_REACH);
    await pair.run("DELETE FROM d");
    const rows = fc.sample(row, { seed, numRuns: ROWS });
    await pair.run(
      `INSERT INTO d VALUES ${rows.map((values, id) => `(${String(id)}, ${values.join(", ")})`).join(", ")}`,
    );
    if (seed % 2 === 1) await pair.store();
    await fc.assert(
      fc.asyncProperty(
        form,
        row,
        fc.boolean(),
        fc.nat(ROWS - 1),
        async ({ name, sql }, [i, , n, m, d], table, id) => {
          reach.beginHistory();
          const value = sql
            .replaceAll("$i", i)
            .replaceAll("$n", n)
            .replaceAll("$m", m)
            .replaceAll("$d", d);
          // One row for each refusal; over the table, a refusal is by whichever row comes first.
          const statement = table
            ? `SELECT id, ${value} AS v FROM d WHERE a BETWEEN '-9 years' AND '9 years' AND n <> 0 AND n BETWEEN -99 AND 99 AND abs(m) BETWEEN 0.01 AND 9999 AND abs(d) BETWEEN 0.01 AND 100 ORDER BY id`
            : `SELECT ${value} AS v FROM d WHERE id = ${String(id)}`;
          const code = await pair.compare(statement);
          if (table) reach.reach("table");
          else if (code !== null) reach.reach(`${name} ${code}`);
          else {
            const [cells] = (await pair.postgres(statement)).rows as unknown[][];
            const cell = cells?.[0];
            reach.reach(`${name} ${cell === null ? "null" : "value"}`);
            if (cell === "infinity" || cell === "-infinity") reach.reach("infinite");
          }
        },
      ),
      { seed, numRuns: 2500 },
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
    await pair.run(`INSERT INTO big SELECT g, INTERVAL '1 day 01:00:00' * g, INTERVAL '1 month' * (g % 9),
      g % 5 + 1, (g % 100) / 8.0, g / 7.0 FROM generate_series(0, ${at}) AS s(g)`);
    if (last === "last_null")
      await pair.run(
        `UPDATE big SET a = NULL, b = NULL, n = NULL, m = NULL, d = NULL WHERE id = ${at}`,
      );
    await pair.store();
    for (const sql of ["a + b", "a - b", "-a", "a * n", "m * a", "a / n", "a * d"])
      await pair.compare(`SELECT id, ${sql} AS v FROM big ORDER BY id`);
  },
  60_000,
);

it.each([
  ["SELECT INTERVAL '1 day' * 2 AS v, INTERVAL '1 day' * '2' AS w, INTERVAL '1' * 2 AS x", null],
  ["SELECT INTERVAL '1 month' * 0.5 AS v, INTERVAL '1 month' / 7 AS w", null],
  [
    "SELECT INTERVAL '1 day'::interval AS v, DATE '2024-01-01' + INTERVAL '1 day'::interval AS w",
    null,
  ],
  ["SELECT INTERVAL '1 day' * INTERVAL '1 day' AS v", "42883"],
  ["SELECT 2 / INTERVAL '1 day' AS v", "42883"],
  ["SELECT INTERVAL '1 day' + 1 AS v", "42883"],
  ["SELECT INTERVAL '1 day' / 0 AS v", "22012"],
  ["SELECT INTERVAL '-2147483648 days' * -1 AS v", "22008"],
  ["SELECT -('-2147483648 days'::interval) AS v", "22008"],
  ["SELECT INTERVAL 'infinity' * 0 AS v", "22008"],
  ["SELECT INTERVAL 'infinity' - INTERVAL 'infinity' AS v", "22008"],
  ["SELECT INTERVAL 'infinity' / 'Infinity'::float8 AS v", "22008"],
  ["SELECT INTERVAL '1 day' / 'Infinity'::float8 AS v", null],
  ["SELECT id FROM d WHERE a > INTERVAL '1 day' * 2 AND a < INTERVAL '1 year' ORDER BY id", null],
  [
    "SELECT a / 2 AS v, count(*) AS n FROM d WHERE a < '9 years' AND a > '-9 years' GROUP BY 1 ORDER BY 1",
    null,
  ],
])("%s", async (sql, code) => {
  expect(await pair.compare(sql)).toBe(code);
});
