/**
 * Parameter values bound to numeric slots, the arithmetic they meet, and gaps in parameter
 * numbers, generated and checked against PostgreSQL (PGlite) as the oracle. The recorded
 * PostgreSQL 18.3 cases are parameter-codes-postgres.test.ts.
 *
 * Law (PostgreSQL): every parameter arrives as text and is given to its type's input function, so
 * a value bound to an integer, float or numeric slot is answered as that function answers its
 * text: accepted, or 22P02 (invalid input syntax) or 22003 (out of range), with its message, and
 * a value bound to a text slot is its text. A JS value stands for its `String` form, as
 * node-postgres sends it. A constant's text (`'…'::int`) takes the same integer and numeric
 * input functions (PostgreSQL 16+'s grammar: 0x/0o/0b, underscores, overflow while scanning). `real ⊕ integer` resolves to
 * float48pl (the integer takes float8, its category's preferred type), double precision. A
 * placeholder below the highest one a statement names that it never names is 42P18.
 *
 * Declared exception (the accepted forms, exec/executor.ts `ParameterValue`): a JS number that is
 * an unsafe integer and fits a bigint slot is refused (22023), because it was already rounded;
 * PostgreSQL reads its text. Those values are not drawn for bigint slots.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createReach, PARAMETER_CODES_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { OID_NAMES } from "./pglite-oracle.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const TYPES = ["smallint", "integer", "bigint", "real", "double precision", "numeric"] as const;
type SqlType = (typeof TYPES)[number];

let pg: PGlite;
let db: MinnowDatabaseClient;
beforeAll(async () => {
  pg = await PGlite.create();
  const owner = await publicOwner({ planCacheBytes: 0 });
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
});
afterAll(async () => {
  await pg.close();
});

type Outcome =
  | { readonly code: string; readonly message: string }
  | { readonly types: readonly string[]; readonly values: readonly unknown[] };

const failed = (error: unknown): Outcome => {
  const { code, sqlState, message } = error as {
    code?: string;
    sqlState?: string;
    message?: string;
  };
  return { code: String(sqlState ?? code), message: String(message) };
};

/** One value as PostgreSQL's answer reads for its column type. */
function normal(type: string, value: unknown): unknown {
  if (value === null) return null;
  if (type === "real") return Math.fround(Number(value));
  if (type === "double precision") return Number(value);
  return typeof value === "number" || typeof value === "bigint" || typeof value === "boolean"
    ? String(value)
    : value;
}

async function postgres(sql: string, params: readonly unknown[]): Promise<Outcome> {
  try {
    const result = await pg.query<unknown[]>(
      sql,
      params.map((value) =>
        value === null ? null : String(value as string | number | bigint | boolean),
      ),
      { rowMode: "array" },
    );
    const types = result.fields.map((field) => OID_NAMES[field.dataTypeID] ?? "?");
    const row = result.rows[0] ?? [];
    return { types, values: row.map((value, k) => normal(types[k] ?? "", value)) };
  } catch (error) {
    return failed(error);
  }
}

async function minnow(sql: string, params: readonly unknown[]): Promise<Outcome> {
  try {
    const result = await db.query(sql, params as never);
    const types = result.columns.map((column) => column.sqlType);
    const row = result.tuples()[0] ?? [];
    return { types, values: row.map((value, k) => normal(types[k] ?? "", value)) };
  } catch (error) {
    return failed(error);
  }
}

const agree = (a: Outcome, b: Outcome) =>
  "code" in a
    ? "code" in b && a.code === b.code && a.message === b.message
    : "types" in b &&
      JSON.stringify(a.types) === JSON.stringify(b.types) &&
      a.values.length === b.values.length &&
      a.values.every((value, k) => Object.is(value, b.values[k]));

/** Text an input function may meet: integers dressed in whitespace, signs and zeros, decimals,
 * exponents past every range, and text no numeric type takes. */
const text = fc.oneof(
  fc
    .tuple(
      fc.constantFrom("", " ", "  "),
      fc.constantFrom("", "+", "-"),
      fc.constantFrom("", "0", "000"),
      fc.bigInt({ min: 0n, max: 2n ** 70n }),
      fc.constantFrom("", " "),
    )
    .map(([a, sign, zeros, digits, b]) => `${a}${sign}${zeros}${String(digits)}${b}`),
  fc.double({ noNaN: true, noDefaultInfinity: true }).map(String),
  fc
    .tuple(fc.integer({ min: 1, max: 9 }), fc.integer({ min: -460, max: 460 }))
    .map(([m, e]) => `${String(m)}e${String(e)}`),
  fc.constantFrom("", "abc", "0x1F", "1_000", "1.", ".5", " ", "--1", "1e", "1.5", "v5"),
  fc.constantFrom("NaN", "nan", "Infinity", "-Infinity", "inf", "-inf", "+inf", "infinity"),
  // PostgreSQL 16+'s grammar: a base prefix, underscores (also misplaced), trailing junk after
  // digits that may already overflow.
  {
    weight: 3,
    arbitrary: fc
      .tuple(
        fc.constantFrom("", "-", " +"),
        fc.constantFrom(["0x", 16], ["0X", 16], ["0o", 8], ["0b", 2], ["", 10]) as fc.Arbitrary<
          [string, number]
        >,
        fc.oneof(fc.bigInt({ min: 0n, max: 2n ** 70n }), fc.bigInt({ min: 0n, max: 30_000n })),
        fc.constantFrom("", "_", "__", "x", ".5", "e2"),
        fc.nat(),
      )
      .map(([sign, [prefix, base], digits, tail, at]) => {
        const text = digits.toString(base);
        // One underscore between two digits; two anywhere.
        const cut = tail === "_" ? 1 + (at % Math.max(1, text.length - 1)) : at % (text.length + 1);
        const underscored = tail.startsWith("_")
          ? `${text.slice(0, cut)}${tail}${text.slice(cut)}`
          : text;
        return `${sign}${prefix}${underscored}${tail.startsWith("_") ? "" : tail}`;
      }),
  },
);
const value = fc.oneof(
  text,
  fc.integer({ min: -(2 ** 40), max: 2 ** 40 }),
  fc.double(),
  fc.constantFrom(32767, 32768, -32769, 2147483647, 2147483648, -2147483649, 2 ** 60),
  fc.boolean(),
);
const unsafeBigint = (type: SqlType, v: unknown) =>
  type === "bigint" &&
  typeof v === "number" &&
  Number.isInteger(v) &&
  !Number.isSafeInteger(v) &&
  Math.abs(v) < 2 ** 63;

for (const seed of seedsFor("next-parameter-codes", [0x5c01, 0x5c02]))
  it(`binds every generated value to a numeric slot as PostgreSQL does (seed ${String(seed)})`, async () => {
    const reach = createReach("parameter codes", PARAMETER_CODES_REACH);
    const wrong: unknown[] = [];
    const check = async (sql: string, params: readonly unknown[]) => {
      const expected = await postgres(sql, params);
      const actual = await minnow(sql, params);
      if (!agree(expected, actual))
        wrong.push({ sql, params: params.map(String), expected, actual });
      return expected;
    };
    // A value bound to one slot.
    for (const [type, v] of fc.sample(
      fc.tuple(fc.constantFrom(...TYPES), value).filter(([type, v]) => !unsafeBigint(type, v)),
      { seed, numRuns: 320 },
    )) {
      reach.beginHistory();
      const expected = await check(`SELECT $1::${type} AS x`, [v]);
      if ("code" in expected) reach.reach(expected.code === "22P02" ? "22P02" : "22003 or other");
      else if (typeof v === "string") reach.reach("text accepted");
      else reach.reach("number accepted");
      if (typeof v === "string" && /^[ +-]*0[xob]/iu.test(v) && !("code" in expected))
        reach.reach("a 0x, 0o or 0b integer accepted");
      if (typeof v === "string" && /\d_\d/u.test(v) && !("code" in expected))
        reach.reach("underscores accepted");
      if (
        typeof v === "string" &&
        /\d(x|\.5)$/u.test(v) &&
        "code" in expected &&
        expected.code === "22003"
      )
        reach.reach("an overflow before trailing junk");
    }
    // A number or boolean bound to a text slot, and a constant's text for an integer or numeric.
    for (const [v, type] of fc.sample(
      fc.tuple(value, fc.constantFrom("text", "smallint", "integer", "bigint", "numeric")),
      { seed: seed + 3, numRuns: 80 },
    )) {
      reach.beginHistory();
      if (type === "text") {
        const expected = await check("SELECT $1::text AS x", [v]);
        if (typeof v !== "string" && !("code" in expected)) reach.reach("a number bound to text");
      } else if (typeof v === "string" && !v.includes("'")) {
        const expected = await check(`SELECT '${v}'::${type} AS x`, []);
        reach.reach("code" in expected ? "a constant refused" : "a constant's input");
      }
    }
    // Arithmetic over two typed parameters.
    for (const [left, op, right, a, b] of fc.sample(
      fc.tuple(
        fc.constantFrom(...TYPES),
        fc.constantFrom("+", "-", "*", "/"),
        fc.constantFrom(...TYPES),
        fc.constantFrom(7, 2, -3, 0, 0.1, 2.5, 1e30),
        fc.constantFrom(7, 2, -3, 0, 0.1, 2.5, 1e30),
      ),
      { seed: seed + 1, numRuns: 120 },
    )) {
      reach.beginHistory();
      const expected = await check(`SELECT $1::${left} ${op} $2::${right} AS x`, [a, b]);
      const floats = [left, right].filter((type) => type === "real" || type === "double precision");
      if ("types" in expected && left === "real" && right === "real") reach.reach("real ⊕ real");
      else if ("types" in expected && floats.includes("real") && left !== right)
        reach.reach("real ⊕ another numeric type");
    }
    // Placeholders with gaps in their numbers.
    for (const [count, used] of fc.sample(
      fc
        .integer({ min: 1, max: 5 })
        .chain((count) =>
          fc.tuple(
            fc.constant(count),
            fc.subarray(
              Array.from({ length: count }, (_, i) => i + 1),
              { minLength: 1 },
            ),
          ),
        )
        .filter(([count, used]) => used.includes(count)),
      { seed: seed + 2, numRuns: 30 },
    )) {
      reach.beginHistory();
      const sql = `SELECT ${used.map((n) => `$${String(n)}::int`).join(" + ")} AS x`;
      const expected = await check(
        sql,
        Array.from({ length: count }, (_, i) => i + 1),
      );
      reach.reach("code" in expected ? "a gap in the numbers" : "no gap");
    }
    expect(wrong).toEqual([]);
    reach.assertReached();
  }, 300_000);
