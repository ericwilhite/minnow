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
 * Declared exceptions (the accepted forms, exec/executor.ts `ParameterValue`): a JS number that is
 * an unsafe integer and fits a bigint slot is refused (22023), because it was already rounded;
 * PostgreSQL reads its text. A JS -0 bound to a float slot keeps its sign; PostgreSQL reads "0".
 * Neither is drawn for those slots.
 *
 * Oracle gaps, both PGlite's strtof (musl) where PostgreSQL's is glibc's:
 * - It rounds a negative text just past a midpoint between two subnormal floats toward zero
 *   (`-2.1019477e-45` is -1e-45, and just past -2^-150 is refused 22003), where PostgreSQL's
 *   rounds it to the nearest float, as next/ does (-3e-45 and -1e-45). strtof is odd-symmetric
 *   under round-to-nearest, and PGlite is right on every positive text, so a negative subnormal
 *   midpoint is checked against PGlite's answer for its positive text, negated
 *   (`subnormalMirror`); parameter-codes-postgres.json holds PostgreSQL's own answers for some.
 * - A hexadecimal float that overflows or underflows (`-0x.de363bdc76627fp164`,
 *   `0x7771ca0f.2638f49c76fp-259` for real) is ±Infinity or ±0 with no ERANGE, where PostgreSQL
 *   refuses it 22003, as next/ does. No hex float with an exponent is drawn;
 *   parameter-codes-postgres.json holds PostgreSQL's answers (`0x1.ffffffp127`, `0x1p-1075`,
 *   `0x1p99999999999`).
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

it.each(["date", "timestamp", "timestamptz"])(
  "reports PostgreSQL's syntax error for malformed %s parameter text",
  async (type) => {
    const sql = `SELECT $1::${type}`;
    for (const value of ['  not a datetime "value"  ', "\uDC00a😀\uD800b"]) {
      const error: unknown = await pg.query(sql, [value]).catch((error: unknown) => error);
      expect(error).toMatchObject({ code: "22007" });
      await expect(db.query(sql, [value])).rejects.toMatchObject({
        sqlState: "22007",
        message: (error as Error).message,
      });
    }
  },
);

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

/**
 * PostgreSQL's answer for a negative subnormal midpoint (header): PGlite's for its positive text,
 * negated, its error message naming the text asked; null for any other value.
 */
async function subnormalMirror(v: string | number): Promise<Outcome | null> {
  const n = Number(v);
  if (!(n < 0 && n >= -(2 ** -126))) return null;
  const positive = typeof v === "number" ? -v : v.replace(/^-/u, "");
  const answer = await postgres("SELECT $1::real AS x", [positive]);
  return "code" in answer
    ? { ...answer, message: answer.message.replace(`"${String(positive)}"`, `"${String(v)}"`) }
    : { ...answer, values: answer.values.map((x) => -(x as number)) };
}

const agree = (a: Outcome, b: Outcome) =>
  "code" in a
    ? "code" in b && a.code === b.code && a.message === b.message
    : "types" in b &&
      JSON.stringify(a.types) === JSON.stringify(b.types) &&
      a.values.length === b.values.length &&
      a.values.every((value, k) => Object.is(value, b.values[k]));

/** Spaces around a value: C's isspace, which every input function skips, and non-ASCII spaces
 * (JS `\s` takes them), which none does. */
const space = fc.constantFrom("", " ", "  ", "\t", "\n\v", "\f\r", "\u00a0", "\u3000");

/** A float (binary32) as a JS number; the next one up; the exact decimal text of a double. */
const f32 = new Float32Array(1);
const f32Bits = new Uint32Array(f32.buffer);
function nextUp(f: number): number {
  if (f === 0) return 2 ** -149;
  f32[0] = f;
  f32Bits[0] = (f32Bits[0] ?? 0) + (f > 0 ? 1 : -1);
  return f32[0];
}
function exactDecimal(d: number): { digits: bigint; places: number } {
  const view = new DataView(new ArrayBuffer(8));
  view.setFloat64(0, d);
  const high = view.getUint32(0);
  const biased = (high >>> 20) & 0x7ff;
  let n = (BigInt(high & 0xfffff) << 32n) | BigInt(view.getUint32(4));
  if (biased !== 0) n |= 1n << 52n;
  if (d < 0) n = -n;
  const k = (biased === 0 ? 1 : biased) - 1075;
  return k >= 0
    ? { digits: n << BigInt(k), places: 0 }
    : { digits: n * 5n ** BigInt(-k), places: -k };
}
const decimalText = (digits: bigint, places: number) => {
  const magnitude = (digits < 0n ? -digits : digits).toString().padStart(places + 1, "0");
  const point = magnitude.length - places;
  return `${digits < 0n ? "-" : ""}${magnitude.slice(0, point)}${places > 0 ? `.${magnitude.slice(point)}` : ""}`;
};

/** The midpoint between float f and the next one up: its exact decimal text, that text one unit
 * `depth` places further above or below it, or the midpoint as a JS number. */
function midpointValue(
  f: number,
  side: "exact" | "above" | "below" | "number",
  depth: number,
): string | number {
  const mid = (f + nextUp(f)) / 2;
  if (side === "number") return mid;
  const { digits, places } = exactDecimal(mid);
  const scale = 10n ** BigInt(depth);
  const step = side === "exact" ? 0n : side === "above" ? 1n : -1n;
  return decimalText(digits * scale + step, places + depth);
}

/** strtof's one rounding where a double's is not enough: decimal text at the midpoint between two
 * floats (normal and subnormal), just above it, just below it, and the midpoint as a JS number. */
const midpoint = fc
  .tuple(
    fc.oneof(
      fc.float({ noNaN: true, min: Math.fround(-3e38), max: Math.fround(3e38) }),
      // Subnormals of both signs, small multiples of 2^-149 most often (-2^-149's midpoint with
      // -0 is -2^-150).
      fc.integer({ min: -(2 ** 23), max: 2 ** 23 }).map((k) => k * 2 ** -149),
    ),
    fc.constantFrom("exact", "above", "below", "number"),
    fc.integer({ min: 1, max: 30 }),
  )
  .map(([f, side, depth]) => midpointValue(f, side, depth));
/** Always checked: the midpoints next to zero, ±2^-150, and just past each (#94 r2 review P3-2:
 * a float next to zero of the wrong sign passed every suite). */
const NEAR_ZERO = [-(2 ** -149), 0].flatMap((f) =>
  (["exact", "above", "below", "number"] as const).map((side) => midpointValue(f, side, 20)),
);

/** Text an input function may meet: integers dressed in whitespace, signs and zeros, decimals,
 * exponents past every range, and text no numeric type takes. */
const text = fc.oneof(
  fc
    .tuple(
      space,
      fc.constantFrom("", "+", "-"),
      fc.constantFrom("", "0", "000"),
      fc.bigInt({ min: 0n, max: 2n ** 70n }),
      space,
    )
    .map(([a, sign, zeros, digits, b]) => `${a}${sign}${zeros}${String(digits)}${b}`),
  fc.double({ noNaN: true, noDefaultInfinity: true }).map(String),
  fc
    .tuple(fc.integer({ min: 1, max: 9 }), fc.integer({ min: -460, max: 460 }))
    .map(([m, e]) => `${String(m)}e${String(e)}`),
  fc.constantFrom("", "abc", "0x1F", "1_000", "1.", ".5", " ", "--1", "1e", "1.5", "v5"),
  fc.constantFrom("nan(abc_1)", "nan(\u212a)", "nan(\u017f)", "0e200000", "-0e999999", "1e-16384"),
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
  { weight: 4, arbitrary: text },
  fc.integer({ min: -(2 ** 40), max: 2 ** 40 }),
  fc.double(),
  fc.constantFrom(32767, 32768, -32769, 2147483647, 2147483648, -2147483649, 2 ** 60),
  fc.constantFrom(NaN, Infinity, -Infinity),
  fc.bigInt({ min: -(2n ** 140n), max: 2n ** 140n }),
  fc.boolean(),
);
/** The declared exceptions, not drawn. */
const declared = (type: SqlType, v: unknown) =>
  (type === "bigint" &&
    typeof v === "number" &&
    Number.isInteger(v) &&
    !Number.isSafeInteger(v) &&
    Math.abs(v) < 2 ** 63) ||
  ((type === "real" || type === "double precision") && Object.is(v, -0));

for (const seed of seedsFor("next-parameter-codes", [0x5c01, 0x5c02]))
  it(`binds every generated value to a numeric slot as PostgreSQL does (seed ${String(seed)})`, async () => {
    const reach = createReach("parameter codes", PARAMETER_CODES_REACH);
    const wrong: unknown[] = [];
    const check = async (sql: string, params: readonly unknown[], oracle?: Outcome | null) => {
      const expected = oracle ?? (await postgres(sql, params));
      const actual = await minnow(sql, params);
      if (!agree(expected, actual))
        wrong.push({ sql, params: params.map(String), expected, actual });
      return expected;
    };
    // A value bound to one slot.
    for (const [type, v] of fc.sample(
      fc.tuple(fc.constantFrom(...TYPES), value).filter(([type, v]) => !declared(type, v)),
      { seed, numRuns: 320 },
    )) {
      reach.beginHistory();
      const expected = await check(`SELECT $1::${type} AS x`, [v]);
      if ("code" in expected) reach.reach(expected.code === "22P02" ? "22P02" : "22003 or other");
      else if (typeof v === "string") reach.reach("text accepted");
      else if (typeof v === "bigint" && (type === "real" || type === "double precision"))
        reach.reach("a bigint bound to a float slot");
      else if (typeof v === "number" && !Number.isFinite(v) && type === "numeric")
        reach.reach("NaN or Infinity bound to numeric");
      else reach.reach("number accepted");
      if (typeof v === "string" && /^[\t\n\v\f\r]/u.test(v) && !("code" in expected))
        reach.reach("a C space other than ' ' skipped");
      if (typeof v === "string" && /[\u00a0\u3000]/u.test(v) && "code" in expected)
        reach.reach("a non-ASCII space refused");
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
    // A real slot given text or a number at a midpoint between two floats: strtof rounds once.
    for (const v of [...NEAR_ZERO, ...fc.sample(midpoint, { seed: seed + 4, numRuns: 80 })]) {
      reach.beginHistory();
      const mirror = await subnormalMirror(v);
      const expected = await check("SELECT $1::real AS x", [v], mirror);
      if ("values" in expected && !Object.is(Math.fround(Number(v)), expected.values[0]))
        reach.reach("a real two roundings get wrong");
      if (mirror !== null && typeof v === "string") reach.reach("a negative subnormal midpoint");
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

it("reads an array of empty arrays as the empty array, at any depth", async () => {
  const shapes = [
    [],
    [[]],
    [[], []],
    [[[]], [[]]],
    [[[], []]],
    [[1]],
    [
      [1, 2],
      [3, null],
    ],
    [[], [1]],
    [[1], []],
    [[], [[]]],
  ];
  for (const type of ["integer", "text", "double precision", "date"])
    for (const value of shapes) {
      const written = JSON.stringify(value);
      const sql = `SELECT cardinality($1::${type}[])::integer AS n`;
      // Dates and texts take the numbers as text.
      const given = JSON.parse(
        written.replace(/\d/gu, (digit) =>
          type === "date" ? `"2024-01-0${digit}"` : type === "text" ? `"${digit}"` : digit,
        ),
      ) as never;
      const expected = await pg.query<{ n: number }>(sql, [given]).then(
        (result) => result.rows[0]?.n,
        () => "refused",
      );
      const actual = await db.query(sql, [given]).then(
        (result) => result.tuples()[0]?.[0],
        () => "refused",
      );
      expect(actual, `${sql} ${written}`).toBe(expected);
    }
});

it("refuses a full-text query that is no string with 22023, as it refuses other values", async () => {
  await db.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)");
  await db.execute("INSERT INTO notes VALUES (1, 'red moss')");
  for (const sql of [
    "SELECT id FROM notes WHERE MATCH(body) AGAINST $1",
    "SELECT id FROM notes ORDER BY BM25(body) AGAINST $1",
  ]) {
    expect((await db.execute(sql, ["moss"])).tuples()).toEqual([[1]]);
    for (const value of [5, true, null])
      await expect(db.execute(sql, [value]), sql).rejects.toMatchObject({ sqlState: "22023" });
  }
});
