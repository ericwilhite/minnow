/**
 * What an error says about a call that no overload takes, or more than one: PostgreSQL's text,
 * over every pair of operand types.
 *
 * Law (PostgreSQL documentation, 10.2 "Operators" and 10.3 "Functions"; the server is the authority
 * for the text): "operator does not exist: text + integer" and "function round(text, integer) does
 * not exist" (42883), "operator is not unique: unknown + unknown" (42725). Both name the operator
 * or function as it is written, and each argument by its SQL type without a modifier, `unknown`
 * where it has none.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { LoweredDatabase } from "./lowering-harness.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });

const COLUMNS: Readonly<Record<string, string>> = {
  i2: "SMALLINT",
  i4: "INTEGER",
  i8: "BIGINT",
  f4: "REAL",
  f8: "DOUBLE PRECISION",
  n: "NUMERIC",
  n2: "NUMERIC(10,2)",
  t: "TEXT",
  v: "VARCHAR",
  v5: "VARCHAR(5)",
  c3: "CHAR(3)",
  b: "BOOLEAN",
  d: "DATE",
  tm: "TIME",
  ts: "TIMESTAMP",
  tz: "TIMESTAMPTZ",
  iv: "INTERVAL",
  j: "JSON",
  jb: "JSONB",
  u: "UUID",
  ai: "INTEGER[]",
  at: "TEXT[]",
  e: "mood",
};
/** `$` is `$1` as the first operand, and `$2` as the second. */
const UNTYPED = ["'1'", "NULL", "$"];
/** Values that are no column: their types come from a cast, an operator or a function. */
const MADE = ["CAST(t AS VARCHAR)", "CAST(t AS CHAR(2))", "(i4 + 1)", "coalesce(c3, c3)"];
const OPERANDS = [...Object.keys(COLUMNS), ...UNTYPED, ...MADE];
const nth = (operand: string, position: number): string =>
  operand === "$" ? `$${String(position)}` : operand;

const SETUP = [
  "CREATE TYPE mood AS ENUM ('sad', 'ok')",
  `CREATE TABLE t (${Object.entries(COLUMNS)
    .map(([name, type]) => `${name} ${type}`)
    .join(", ")})`,
];

/** Each form with `A`, and `B`, replaced by every operand. */
const one = (forms: readonly string[]): string[] =>
  OPERANDS.flatMap((a) => forms.map((form) => form.replace(/\bA\b/gu, () => nth(a, 1))));
const two = (forms: readonly string[]): string[] =>
  OPERANDS.flatMap((a) =>
    OPERANDS.flatMap((b) =>
      forms.map((form) =>
        form.replace(/\b[AB]\b/gu, (which) => (which === "A" ? nth(a, 1) : nth(b, 2))),
      ),
    ),
  );
const calls = (names: string, args: string): string[] =>
  names.split(" ").map((name) => `${name}(${args})`);
const over = (forms: readonly string[]): string[] => forms.map((form) => `${form} OVER ()`);

const EXPRESSIONS: Readonly<Record<string, () => string[]>> = {
  "an operator of two operands": () =>
    two([
      ...["A + B", "A - B", "A * B", "A / B", "A % B", "A || B", "A -> B", "A ->> B", "A #> B"],
      ...["A #>> B", "A @> B", "A <@ B", "A ? B", "A ?| B", "A ?& B", "A = B", "A < B"],
      "A LIKE B",
    ]),
  "an operator of one operand, and a chain of them": () =>
    one([
      "- A",
      ...["A + INTERVAL '1 day'", "A - INTERVAL '1 day'", "INTERVAL '1 day' + A"],
      "i4 + i4 * A",
      "i4 - i4 + A",
      `${"i4 + ".repeat(200)}A`,
      `A${" * i4".repeat(200)}`,
      `${"t || ".repeat(200)}t - A`,
    ]),
  "a function of one argument": () =>
    one([
      ...calls("abs ceil ceiling floor sign sqrt exp ln log log10 cbrt degrees radians sin", "A"),
      ...calls("cos tan asin acos atan round trunc upper lower initcap length char_length", "A"),
      ...calls("octet_length btrim ltrim rtrim trim md5 reverse ascii chr to_hex quote_ident", "A"),
      ...calls("json_typeof jsonb_typeof json_array_length jsonb_array_length cardinality", "A"),
      ...calls("array_ndims to_timestamp quote_literal", "A"),
      ...["extract(year FROM A)", "date_part('year', A)", "date_trunc('year', A)"],
    ]),
  "a function of two arguments": () =>
    two([
      ...calls("round trunc log power pow mod div gcd lcm atan2 left right repeat strpos", "A, B"),
      ...calls("starts_with btrim ltrim rtrim lpad rpad concat_ws format date_part", "A, B"),
      ...calls("to_date to_char to_timestamp age substr substring regexp_substr", "A, B"),
      ...calls("array_length array_lower array_upper array_position", "A, B"),
      ...calls("date_add date_subtract", "A, B"),
    ]),
  "a function of three arguments or more": () =>
    two([
      ...calls("replace split_part translate make_date substr lpad regexp_replace", "A, B, 1"),
      ...calls("replace split_part translate make_date substr lpad regexp_replace", "A, B, t"),
      ...["jsonb_set(A, B, jb)", "width_bucket(A, B, f8, 1)"],
    ]),
  "an aggregate": () => [
    ...one([
      ...calls("sum avg min max bool_and bool_or every var_pop var_samp variance", "A"),
      ...calls("stddev stddev_pop stddev_samp", "A"),
      ...calls("sum avg min max bool_and var_pop", "DISTINCT A"),
      "percentile_cont(0.5) WITHIN GROUP (ORDER BY A)",
      "percentile_cont(A) WITHIN GROUP (ORDER BY i8)",
      "percentile_disc(A) WITHIN GROUP (ORDER BY i8)",
    ]),
    ...two(["string_agg(A, B)"]),
  ],
  "a window function": () => [
    ...one(over(calls("sum avg min max var_pop var_samp stddev_pop stddev_samp", "A"))),
    ...two(over(["lag(A, B)", "lead(A, B)", "lag(A, B, A)"])),
  ],
};

/** A name the front end replaces by the one it has the function under: the error says that one. */
const SYNONYMS: Readonly<Record<string, string>> = {
  ceiling: "ceil",
  char_length: "length",
  every: "bool_and",
  pow: "power",
  stddev: "stddev_samp",
  // `substring(value, 'pattern')` is regexp_substr there, and any other one is substr.
  substring: "(?:regexp_)?substr",
  variance: "var_samp",
};

/**
 * Where the two differ in more than the text: this database reads a call that PostgreSQL refuses,
 * or refuses one for another reason.
 */
const DIFFERENT: ReadonlyArray<readonly [form: RegExp, why: string]> = [
  [/ (?:@>|<@) /u, "containment of arrays is not supported"],
  [/^(?:'1'|NULL|\$1) \?[|&] /u, "an operand of no type is JSONB"],
  [/^(?:'1'|NULL|\$1) \+ d$|^d \+ (?:'1'|NULL|\$2)$/u, "an operand of no type is an INTERVAL"],
  [/^jsonb_(?:typeof|array_length)\(j\)$/u, "a function of JSONB takes JSON"],
  [/^trunc\((?:'1'|NULL|\$1)\)$/u, "there is no MACADDR, which trunc takes too"],
  [/^percentile_\w+\(a[it]\)/u, "an array of fractions is not supported"],
  [/^\w+\((?:'1'|NULL|\$1)(?:, .+)?\) OVER/u, "an argument of no type is TEXT"],
];

const met = new Set<(typeof DIFFERENT)[number]>();
/** What a call of operands without a type can fit twice. */
const AMBIGUOUS = new Set([
  "an operator of two operands",
  "an operator of one operand, and a chain of them",
  "a function of two arguments",
  "an aggregate",
]);

let pg: PGlite;
const db = new LoweredDatabase();
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  for (const sql of SETUP) {
    await pg.exec(sql);
    db.execute(sql);
  }
  // One round trip for many statements. PREPARE types a statement and does not run it.
  await pg.exec(`CREATE FUNCTION outcomes(statements TEXT[]) RETURNS SETOF TEXT AS $$
    DECLARE statement TEXT;
    BEGIN
      FOREACH statement IN ARRAY statements LOOP
        BEGIN
          EXECUTE 'PREPARE probe AS ' || statement;
          DEALLOCATE probe;
          RETURN NEXT 'typed';
        EXCEPTION WHEN OTHERS THEN
          RETURN NEXT SQLSTATE || ' ' || SQLERRM;
        END;
      END LOOP;
    END $$ LANGUAGE plpgsql`);
}, 60_000);
afterAll(() => pg.close());

const statement = (expression: string): string => `SELECT ${expression} AS x FROM t`;

async function postgres(expressions: readonly string[]): Promise<string[]> {
  const outcomes: string[] = [];
  for (let at = 0; at < expressions.length; at += 1_000) {
    const { rows } = await pg.query<{ outcome: string }>(
      "SELECT * FROM outcomes($1) AS o(outcome)",
      [expressions.slice(at, at + 1_000).map(statement)],
    );
    outcomes.push(...rows.map(({ outcome }) => outcome));
  }
  return outcomes;
}

function minnow(expression: string): string {
  try {
    db.lower(statement(expression));
    return "typed";
  } catch (error) {
    const { sqlState } = error as { sqlState?: string };
    if (sqlState === undefined) throw error;
    return `${sqlState} ${(error as Error).message}`;
  }
}

/** An error of `expression` with the function's name as the expression spells it. */
function underTheSameName(expression: string, outcome: string): string {
  const [spelled = ""] = /^\w+/u.exec(expression) ?? [];
  const name = SYNONYMS[spelled];
  if (name === undefined) return outcome;
  return outcome.replace(new RegExp(`^(\\d+ function )${name}\\(`, "u"), `$1${spelled}(`);
}

const isCallError = (outcome: string): boolean => /^(?:42883|42725) /u.test(outcome);

describe("the error of a call that no overload takes, or more than one", () => {
  for (const [what, expressions] of Object.entries(EXPRESSIONS))
    it(`names ${what} as PostgreSQL does`, async () => {
      const list = expressions();
      const expected = await postgres(list);
      const wrong: string[] = [];
      const same = { "42883": 0, "42725": 0 };
      for (const [at, expression] of list.entries()) {
        const theirs = expected[at] ?? "";
        if (!isCallError(theirs)) continue;
        const ours = underTheSameName(expression, minnow(expression));
        const different = DIFFERENT.find(([form]) => form.test(expression));
        if (ours === theirs) same[theirs.startsWith("42725") ? "42725" : "42883"] += 1;
        else if (different === undefined) wrong.push(`${expression}: ${ours}, not ${theirs}`);
        else met.add(different);
      }
      expect(wrong).toEqual([]);
      // Most pairs of types fit no overload.
      expect(same["42883"]).toBeGreaterThan(list.length / 2);
      if (AMBIGUOUS.has(what)) expect(same["42725"]).toBeGreaterThan(0);
    });

  it("differs only where a listed difference is met", () => {
    expect(DIFFERENT.filter((entry) => !met.has(entry)).map(([, why]) => why)).toEqual([]);
  });
});
