/**
 * PostgreSQL's `type 'text'` constants (its grammar's AexprConst) against PGlite, the authority for
 * each value, type and refusal.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createReach, TYPED_CONSTANTS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { PostgresPair } from "./postgres-pair.test-support.js";

let pair: PostgresPair;
beforeAll(async () => {
  pair = await PostgresPair.open();
  await pair.run("CREATE TYPE mood AS ENUM ('sad', 'ok')");
  await pair.run("CREATE TABLE t(id INT PRIMARY KEY, n INT, z TIMESTAMPTZ, u UUID, s TEXT)");
  await pair.run(
    `INSERT INTO t SELECT g, g % 4, '2024-01-01 00:00:00+00'::timestamptz + (g || ' hours')::interval,
       ('00000000-0000-0000-0000-00000000000' || g % 6)::uuid, 'v' || g % 3 FROM generate_series(0, 9) AS s(g)`,
  );
}, 60_000);
afterAll(() => pair.close());

const NUMBERS = ["5", " -7 ", "1.55", "1e3", "NaN", "99999999999", "x", "", "0x1f", "1_000"];
const INSTANTS = [
  "2024-01-01 00:00:00+00",
  "2024-02-29 23:59:59.123456+05:30",
  "2024-03-01",
  "2024-13-01",
  "soon",
];
const NAMES = {
  TIMESTAMPTZ: INSTANTS,
  "TIMESTAMP WITH TIME ZONE": INSTANTS,
  "TIMESTAMP(6) WITH TIME ZONE": INSTANTS,
  "TIMESTAMP WITHOUT TIME ZONE": INSTANTS,
  TIMESTAMP: INSTANTS,
  DATE: ["2024-01-01", "2023-02-29", "Jan 5 2024", "x"],
  TIME: ["10:20:30.5", "25:00"],
  "TIME WITHOUT TIME ZONE": ["10:20:30.5", "25:00"],
  INTERVAL: ["1 mon 2 days", "03:00", "x"],
  UUID: ["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "A0EEBC999C0B4EF8BB6D6BB9BD380A11", "x"],
  JSONB: ['{"b": 2, "a": [1.50]}', "null", "{", '"é"'],
  JSON: ['{"b":  2}', "tru"],
  NUMERIC: NUMBERS,
  DECIMAL: NUMBERS,
  "NUMERIC(6,1)": NUMBERS,
  BOOLEAN: ["true", " F ", "yes", "of", "o", "2"],
  bool: ["t", "0"],
  INTEGER: NUMBERS,
  int: NUMBERS,
  INT4: NUMBERS,
  SMALLINT: NUMBERS,
  BIGINT: NUMBERS,
  int8: NUMBERS,
  "DOUBLE PRECISION": NUMBERS,
  FLOAT8: NUMBERS,
  REAL: NUMBERS,
  "FLOAT(10)": NUMBERS,
  TEXT: ["", "it''s", "é"],
  VARCHAR: ["abc"],
  "VARCHAR(2)": ["abc", "é"],
  "CHARACTER VARYING(2)": ["abc"],
  "CHARACTER VARYING": ["abc"],
  mood: ["ok", "happy"],
  '"mood"': ["sad"],
  nosuchtype: ["x"],
} as const;
type Name = keyof typeof NAMES;
const names = Object.keys(NAMES) as Name[];
const constant = fc
  .constantFrom(...names)
  .chain((name) =>
    fc.constantFrom<string>(...NAMES[name]).map((text) => ({ name, sql: `${name} '${text}'` })),
  );

it.each(seedsFor("next-typed-constants", [0x7c01, 0x7c02]))(
  "read as the type's input (seed %i)",
  async (seed) => {
    const reach = createReach<string>("typed constants", TYPED_CONSTANTS_REACH);
    await fc.assert(
      fc.asyncProperty(
        constant,
        fc.constantFrom("select", "text", "case", "comparison", "argument", "postfix"),
        async ({ name, sql }, shape) => {
          reach.beginHistory();
          reach.reach(name);
          reach.reach(shape);
          // The engine compares neither JSON nor enums yet, however the operands are written.
          const incomparable = name.startsWith("JSON") || name.includes("mood");
          const code = await pair.compare(
            shape === "select"
              ? `SELECT ${sql} AS v`
              : shape === "text"
                ? `SELECT id, (${sql})::text || s AS v FROM t ORDER BY id`
                : shape === "case"
                  ? `SELECT id, CASE WHEN n = 1 THEN NULL ELSE ${sql} END AS v FROM t ORDER BY id`
                  : shape === "comparison" && !incomparable
                    ? `SELECT count(*) AS v FROM t WHERE ${sql} = ${sql}`
                    : shape === "argument"
                      ? `SELECT id, coalesce(NULL, ${sql}) AS v FROM t ORDER BY id`
                      : `SELECT ${sql}::text AS v`,
          );
          reach.reach(code ?? "a value");
        },
      ),
      { seed, numRuns: 400 },
    );
    reach.assertReached();
  },
  120_000,
);

/** Words before a string that are not a type, and the string forms that touch their prefix. */
it.each([
  "SELECT DISTINCT 'x' AS v FROM t",
  "SELECT ALL 'x' AS v FROM t WHERE id = 1",
  "SELECT NOT 'true' AS v",
  "SELECT CASE 'x' WHEN 'x' THEN 'y' ELSE 'z' END AS v",
  "SELECT s 'x' FROM t",
  "SELECT id FROM t WHERE s LIKE 'v1' ORDER BY id",
  "SELECT id FROM t WHERE z >= TIMESTAMPTZ '2024-01-01 05:00:00+00' ORDER BY id",
  "SELECT id FROM t WHERE u = UUID '00000000-0000-0000-0000-000000000001' ORDER BY id",
  "SELECT id FROM t WHERE n = INT '3' ORDER BY id",
  "SELECT INT '7' / INT '2' AS v, NUMERIC '7' / INT '2' AS w, -NUMERIC '1.5' AS x",
  "SELECT count(*) FILTER (WHERE n > INT '1') AS v FROM t",
  "SELECT INT '1' 'x' AS v",
  "SELECT INT[] '{1}' AS v",
  "SELECT DOUBLE '1.5' AS v",
])("reads as PostgreSQL does: %s", async (sql) => {
  await pair.compare(sql);
});

/** Not in the generator: PostgreSQL has the type or form, and the engine refuses it by name. */
it.each([
  ["SELECT B'101'", "42601"],
  ["SELECT X'1f'", "42601"],
  ["SELECT CHAR 'xyz'", "0A000"],
  ["SELECT TIMETZ '10:00+00'", "42704"],
  ["SELECT BYTEA '\\x01'", "42704"],
])("still refuses %s", async (sql, code) => {
  expect((await pair.postgres(sql)).error).toBeUndefined();
  expect((await pair.engine(sql)).error).toBe(code);
});
