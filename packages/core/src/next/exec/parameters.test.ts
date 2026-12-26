import fc from "fast-check";
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import {
  ARRAY_SLICED_BIND_REACH,
  createReach,
  DECIMAL_RUN_BIND_REACH,
  NUMERIC_CLIENT_BIND_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { PhysicalType } from "../types.js";
import { PG_EPOCH_UNIX_MICROS } from "../temporal.js";
import { int64At } from "../vector/int64.js";
import { int128At } from "../vector/int128.js";
import { decodeUtf8 } from "../vector/varlen.js";
import { ParameterBindError, UnsupportedPlanError } from "./errors.js";
import type { PhysicalPlan } from "../ir/ir.js";
import type { FlatVector } from "../vector/vector.js";
import {
  bindParameter as bindChargedParameter,
  bindParameters,
  checkParameterType,
  prepareParameters,
} from "./parameters.js";
import { taskClock } from "./pipeline.js";
import { withAlwaysDueClock } from "../task.test-support.js";
import { decodeArrayValue } from "../vector/array-value.js";

import { Governor, type Grant } from "../memory/governor.js";
import type { ParameterValue } from "./executor.js";
const cellGrants: Grant[] = [];
afterEach(() => {
  for (const grant of cellGrants.splice(0)) grant.close();
});
function bindParameter(type: PhysicalType, value: ParameterValue, slot: number) {
  const grant = new Governor(8 << 20).tryAdmit({
    label: "test/parameter",
    minimumBytes: 0,
    spillable: true,
  });
  if (grant === null) throw new Error("parameter admission failed");
  cellGrants.push(grant);
  return bindChargedParameter(type, value, slot, grant);
}
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  // The rebuild core's session time zone is UTC (types.ts), independent of the host's TZ.
  await pg.exec("SET TIME ZONE 'UTC'");
}, 60_000);
afterAll(async () => {
  await pg.close();
});

function decimalText(type: PhysicalType, source: ParameterValue): string {
  const vector = bindParameter(type, source, 0);
  if (vector.data.layout !== "decimal") throw new Error("decimal expected");
  const data = vector.data;
  const special = data.specials?.[0] ?? 0;
  if (special !== 0) return special === 1 ? "NaN" : special === 2 ? "Infinity" : "-Infinity";
  const coefficients = data.coefficients;
  const c =
    coefficients.repr === "wide"
      ? (coefficients.values[0] ?? 0n)
      : coefficients.repr === "int128"
        ? int128At(coefficients.limbs, 0)
        : int64At(coefficients, 0);
  const scale = data.scale ?? data.scales?.[0] ?? 0;
  const digits = (c < 0n ? -c : c).toString().padStart(scale + 1, "0");
  const text = scale === 0 ? digits : `${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
  return c < 0n ? `-${text}` : text;
}

const numericCase = fc.record({
  coefficient: fc.bigInt({ min: -(10n ** 18n), max: 10n ** 18n }),
  units: fc.integer({ min: -1000, max: 1000 }),
  scale: fc.integer({ min: 0, max: 8 }),
  notation: fc.boolean(),
  tie: fc.boolean(),
  typmod: fc.oneof(
    fc.constant(null),
    fc.record({
      precision: fc.integer({ min: 1, max: 20 }),
      scale: fc.integer({ min: -3, max: 8 }),
    }),
  ),
});

for (const seed of seedsFor("next-exec-bind-numeric", [0xb101, 0xb102]))
  it(`numeric client text binds like PostgreSQL's target cast (${String(seed)})`, async () => {
    const reach = createReach(`bind numeric ${String(seed)}`, [
      "positive",
      "negative",
      "exponent",
      "plain",
      "unconstrained",
      "typmod",
      "tie",
      "negativeScale",
      "refused",
    ] as const);
    await fc.assert(
      fc.asyncProperty(numericCase, async (data) => {
        reach.beginHistory();
        let coefficient = data.coefficient,
          scale = data.scale;
        const mod = data.typmod === null ? null : { ...data.typmod };
        if (data.tie && mod !== null) {
          mod.precision = 15;
          scale = Math.max(0, mod.scale + 1);
          coefficient =
            (BigInt(data.units) * 10n + (data.units < 0 ? -5n : 5n)) *
            10n ** BigInt(Math.max(0, -mod.scale - 1));
          reach.reach("tie");
        }
        reach.reach(coefficient < 0n ? "negative" : "positive");
        reach.reach(data.notation ? "exponent" : "plain");
        reach.reach(mod === null ? "unconstrained" : "typmod");
        if (mod !== null && mod.scale < 0) reach.reach("negativeScale");
        const digits = (coefficient < 0n ? -coefficient : coefficient)
          .toString()
          .padStart(scale + 1, "0");
        const source = data.notation
          ? `${String(coefficient)}e-${String(scale)}`
          : `${coefficient < 0n ? "-" : ""}${scale === 0 ? digits : `${digits.slice(0, -scale)}.${digits.slice(-scale)}`}`;
        const type: PhysicalType = {
          kind: "decimal",
          precision: mod?.precision ?? null,
          scale: mod?.scale ?? null,
        };
        const sqlType =
          mod === null ? "numeric" : `numeric(${String(mod.precision)},${String(mod.scale)})`;
        let expected: string;
        try {
          const result = await pg.query<{ v: string }>(`SELECT ($1::${sqlType})::text AS v`, [
            source,
          ]);
          expected = result.rows[0]?.v ?? "missing";
        } catch (error) {
          expect((error as { code?: string }).code).toBe("22003");
          expect(() => bindParameter(type, source, 0)).toThrow(ParameterBindError);
          reach.reach("refused");
          return;
        }
        expect(decimalText(type, source)).toBe(expected);
      }),
      { seed, numRuns: 100 },
    );
    reach.assertReached();
  });

/** PostgreSQL's plain NUMERIC text without its trailing fraction zeros: equal values, equal text. */
const numericValueText = (text: string): string => {
  const trimmed = text.includes(".") ? text.replace(/0+$/u, "").replace(/\.$/u, "") : text;
  return trimmed === "-0" ? "0" : trimmed;
};

/** A JS number a client sends for a NUMERIC: halves just past the cents, where scaling by 100 in
 * binary floating point lands on the wrong side (1.005 × 100 is 100.49999999999999), doubles of
 * every size, integers either side of 2^53, and the IEEE specials. */
const clientNumber = fc.oneof(
  fc
    .record({
      units: fc.integer({ min: -99_999_999, max: 99_999_999 }),
      cents: fc.integer({ min: 0, max: 99 }),
      tail: fc.constantFrom("5", "49", "51", "05", "995", "4999999", "5000001", ""),
    })
    .map(({ units, cents, tail }) =>
      Number(`${String(units)}.${String(cents).padStart(2, "0")}${tail}`),
    ),
  fc.double({ min: -1e12, max: 1e12, noNaN: true }),
  fc.double(),
  fc.integer({ min: -(2 ** 31), max: 2 ** 31 }),
  fc.integer({ min: -4, max: 4 }).map((d) => 2 ** 53 + 2 * d),
  fc.constantFrom(
    1.005,
    2.675,
    0.1 + 0.2,
    1e21,
    -1e21,
    1.5e-7,
    5e-324,
    Number.MAX_VALUE,
    -0,
    0,
    9_999_999_999.995,
    99_999_999_999.99,
    1e10,
    NaN,
    Infinity,
    -Infinity,
  ),
);

/** Decimal text a client sends: numeric_in's spellings (spaces, signs, underscores between
 * digits, a bare point, exponents, the special words) and near misses it refuses. */
const clientText = fc.oneof(
  fc
    .record({
      lead: fc.constantFrom("", " ", "\t\n "),
      sign: fc.constantFrom("", "-", "+"),
      whole: fc.oneof(
        fc.stringMatching(/^[0-9]{0,12}$/u),
        fc.stringMatching(/^[1-9][0-9]{14,24}$/u),
        fc.constantFrom("9007199254740991", "9007199254740993", "0000"),
      ),
      point: fc.boolean(),
      fraction: fc.stringMatching(/^[0-9]{0,10}$/u),
      exponent: fc.oneof(
        fc.constant(null),
        fc.integer({ min: -20, max: 25 }),
        fc.constantFrom(16_383, 16_384, -16_383, -16_384, 131_072, 131_073, 1_073_741_824),
      ),
      e: fc.constantFrom("e", "E"),
      underscore: fc.nat(30),
      trail: fc.constantFrom("", " ", "x", "_", "."),
    })
    .map(({ lead, sign, whole, point, fraction, exponent, e, underscore, trail }) => {
      // An underscore before the digit at `underscore` (numeric_in takes one between digits).
      const at = underscore % (whole.length + 1);
      const digits = underscore >= 20 ? whole : `${whole.slice(0, at)}_${whole.slice(at)}`;
      const body = `${digits}${point ? "." : ""}${point ? fraction : ""}`;
      const power = exponent === null ? "" : `${e}${String(exponent)}`;
      // Not after an exponent past INT32_MAX / 2: numeric_in refuses that as it scans (the
      // limit numericInput documents), so the junk after it would be 22003 there, 22P02 here.
      const junk = exponent !== null && exponent > 1e9 ? "" : trail.trim();
      return `${lead}${sign}${body}${power}${junk}${lead}`;
    }),
  fc.constantFrom(
    "NaN",
    "nan",
    " NaN ",
    "-NaN",
    "+NaN",
    "Infinity",
    "infinity",
    "inf",
    "INF",
    "+inf",
    "-inf",
    "-Infinity",
    "+Infinity",
    " -Infinity\t",
    "infinit",
    "Infinityx",
    "1_000_000.005",
    "_1",
    "1__0",
    "1_",
    ".",
    "-.",
    ".5",
    "5.",
    "-.005",
    "1e",
    "0x1F",
    "-0b101",
    "0o17",
    "0.00",
    "-0.000",
  ),
);

/** NUMERIC typmods: the wide fixture's NUMERIC(12, 2), small and negative scales, large ones. */
const clientTypmod = fc.oneof(
  fc.constant(null),
  fc.constant({ precision: 12, scale: 2 }),
  fc.record({ precision: fc.integer({ min: 1, max: 20 }), scale: fc.integer({ min: -3, max: 8 }) }),
  fc.constantFrom(
    { precision: 38, scale: 10 },
    { precision: 1000, scale: 20 },
    { precision: 5, scale: 5 },
  ),
);

for (const seed of seedsFor("next-exec-bind-numeric-client", [0xb201, 0xb202]))
  it(`numeric client numbers and text bind like numeric_in and its typmod (${String(seed)})`, async () => {
    // PostgreSQL receives a parameter as text, a number as its String (node-postgres), reads it
    // with numeric_in and applies the column's typmod (numeric.c apply_typmod and
    // apply_typmod_special): half away from zero to the scale, 22003 past the precision or for
    // ±Infinity under a typmod, NaN kept, 22P02 for text it cannot read.
    const reach = createReach(`bind numeric client ${String(seed)}`, NUMERIC_CLIENT_BIND_REACH);
    await fc.assert(
      fc.asyncProperty(fc.oneof(clientNumber, clientText), clientTypmod, async (source, mod) => {
        reach.beginHistory();
        reach.reach(typeof source === "number" ? "number" : "text");
        reach.reach(mod === null ? "unconstrained" : "typmod");
        if (mod !== null && mod.scale < 0) reach.reach("negativeScale");
        const type: PhysicalType = {
          kind: "decimal",
          precision: mod?.precision ?? null,
          scale: mod?.scale ?? null,
        };
        const sqlType =
          mod === null ? "numeric" : `numeric(${String(mod.precision)},${String(mod.scale)})`;
        const text = String(source);
        let expected: string;
        try {
          const [input, typed] = await Promise.all([
            pg.query<{ v: string }>("SELECT ($1::numeric)::text AS v", [text]),
            pg.query<{ v: string }>(`SELECT ($1::${sqlType})::text AS v`, [text]),
          ]);
          expected = typed.rows[0]?.v ?? "missing";
          const read = input.rows[0]?.v ?? "missing";
          if (/^-?[0-9.]+$/u.test(read)) {
            // The typmod changed the value, not only its display scale (1 → 1.00 is no change).
            if (numericValueText(read) !== numericValueText(expected)) reach.reach("rounded");
            if (BigInt(read.replace(/[-.]/gu, "")) > BigInt(Number.MAX_SAFE_INTEGER))
              reach.reach("beyondSafe");
          }
        } catch (error) {
          const { code, message } = error as { code?: string; message?: string };
          if (code === "22003")
            reach.reach(
              message === "numeric field overflow"
                ? /inf/iu.test(text)
                  ? "infiniteTypmod"
                  : "fieldOverflow"
                : "formatOverflow",
            );
          else reach.reach("syntax");
          let refusal: unknown = null;
          try {
            bindParameter(type, source, 0);
          } catch (thrown) {
            refusal = thrown;
          }
          expect(refusal, text).toBeInstanceOf(ParameterBindError);
          expect((refusal as ParameterBindError).sqlState, text).toBe(code);
          expect((refusal as ParameterBindError).message, text).toBe(message);
          return;
        }
        if (/n/iu.test(expected)) reach.reach("special");
        expect(decimalText(type, source), text).toBe(expected);
      }),
      { seed, numRuns: 400 },
    );
    reach.assertReached();
  });

it("keeps int2/int4/int8 binding exact and reports the offending slot", () => {
  for (const bits of [16, 32] as const) {
    const type: PhysicalType = { kind: "int32", bits };
    const min = -(2 ** (bits - 1)),
      max = 2 ** (bits - 1) - 1;
    for (const value of [min, max])
      expect(bindParameter(type, BigInt(value), 3).data).toMatchObject({
        layout: "i32",
        values: Int32Array.of(value),
      });
    // PostgreSQL reads a parameter's text with the type's input function: "1" is 1, the rest are
    // its 22003 (out of range) or 22P02 (invalid input syntax).
    expect(bindParameter(type, "1", 3).data).toMatchObject({ values: Int32Array.of(1) });
    for (const [bad, state] of [
      [min - 1, "22003"],
      [max + 1, "22003"],
      [1.5, "22P02"],
      [true, "22P02"],
    ] as const) {
      try {
        bindParameter(type, bad, 3);
        throw new Error("accepted invalid integer");
      } catch (error) {
        expect(error).toBeInstanceOf(ParameterBindError);
        expect((error as ParameterBindError).slot).toBe(3);
        expect((error as ParameterBindError).sqlState).toBe(state);
      }
    }
  }
  for (const value of [-(1n << 63n), (1n << 63n) - 1n, (1n << 53n) + 1n]) {
    const result = bindParameter({ kind: "int64" }, value, 0);
    if (result.data.layout !== "int64") throw new Error("int64 expected");
    expect(int64At(result.data.values, 0)).toBe(value);
  }
  expect(() => bindParameter({ kind: "int64" }, 2 ** 53, 0)).toThrow(ParameterBindError);
  expect(() => bindParameter({ kind: "int64" }, 1n << 63n, 0)).toThrow(ParameterBindError);
});

it("copies byte parameters and keeps NULL distinct from false and zero", () => {
  const source = Uint8Array.of(1, 2, 3);
  const bound = bindParameter({ kind: "bytes" }, source, 0);
  source.fill(0);
  if (bound.data.layout !== "varlen") throw new Error("bytes expected");
  expect([...bound.data.bytes]).toEqual([1, 2, 3]);
  expect(bindParameter({ kind: "bool" }, null, 0).validity?.[0]).toBe(0);
  expect(bindParameter({ kind: "bool" }, false, 0).validity).toBeNull();
  const text = bindParameter({ kind: "text" }, "O'Brien", 0);
  if (text.data.layout !== "varlen") throw new Error("text expected");
  expect(decodeUtf8(text.data, 0)).toBe("O'Brien");
});

it("normalizes timestamp offsets exactly, with PostgreSQL's zoned/unzoned distinction", async () => {
  const samples = [
    "2025-01-02",
    "2025-01-02 03:04:05.123456+05:30",
    "2025-01-02 03:04:05-08",
    "2025-01-02T03:04:05Z",
    "0001-01-02 03:04:05 BC",
    "12345-01-02 03:04:05+00",
  ];
  for (const zoned of [true, false])
    for (const source of samples) {
      const sqlType = zoned ? "timestamptz" : "timestamp";
      const result = await pg.query<{ v: string }>(
        `SELECT (EXTRACT(EPOCH FROM $1::${sqlType}) * 1000000)::bigint::text AS v`,
        [source],
      );
      const value = bindParameter({ kind: "timestamp", zoned }, source, 0);
      if (value.data.layout !== "int64") throw new Error("timestamp expected");
      expect(int64At(value.data.values, 0), `${source}, zoned=${String(zoned)}`).toBe(
        BigInt(result.rows[0]?.v ?? "") - PG_EPOCH_UNIX_MICROS,
      );
    }
});

// float.c float4in_internal reads its text once, in time linear in its length (#94 r2 review
// P2-1: the midpoint check stripped trailing zeros with /0+$/u, quadratic in a run of zeros that
// does not end the text; 100,000 zeros took 9 s). Each text is just above the midpoint between
// 16777216 and 16777218, so it rounds up.
it("reads a long real text at a midpoint in linear time", () => {
  for (const text of [
    `16777217.${"0".repeat(100_000)}1`,
    `16777217${"0".repeat(100_000)}1e-100001`,
  ]) {
    const started = performance.now();
    const bound = bindParameter({ kind: "float32" }, text, 0);
    expect(performance.now() - started, text.slice(0, 12)).toBeLessThan(1000);
    expect(bound.data).toMatchObject({ values: Float32Array.of(16777218) });
  }
});

it("refuses huge numeric exponents before materializing a coefficient", () => {
  const mock = vi.spyOn(globalThis, "BigInt").mockImplementation(() => {
    throw new Error("coefficient was materialized");
  });
  try {
    expect(() =>
      bindParameter({ kind: "decimal", precision: null, scale: null }, "1e131072", 0),
    ).toThrow("value overflows numeric format"); // PostgreSQL numeric.c, 22003
    expect(mock).not.toHaveBeenCalled();
  } finally {
    mock.mockRestore();
  }
});

it("refuses unavailable parameter families during preparation", () => {
  expect(() => checkParameterType({ kind: "array", element: { kind: "text" } })).not.toThrow();
  expect(() => checkParameterType({ kind: "text", maxLength: 3 })).not.toThrow();
  expect(() => checkParameterType({ kind: "json", binary: true })).not.toThrow();
  expect(() =>
    checkParameterType({ kind: "array", element: { kind: "text", maxLength: 3, fixed: true } }),
  ).toThrow(UnsupportedPlanError);
  expect(() => checkParameterType({ kind: "text", maxLength: 3, fixed: true })).toThrow(
    UnsupportedPlanError,
  );
});

/**
 * Adjacent NUMERIC client slots of one declared type bind as one batch (`bindParameters`).
 * Law: every slot's vector, and the refusal (its slot, code and message), are what binding each
 * slot alone in slot order gives (`bindParameter`, the per-value path), and no two slots share a
 * mutable buffer. Runs reach past the batch bound (64 slots) and mix with int4 and text slots.
 */
const DECIMAL_TYPES: readonly PhysicalType[] = [
  { kind: "decimal", precision: null, scale: null },
  { kind: "decimal", precision: 12, scale: 2 },
  { kind: "decimal", precision: 4, scale: 2 },
  { kind: "decimal", precision: 5, scale: -2 },
  { kind: "decimal", precision: 3, scale: 1 },
];
const decimalValue: fc.Arbitrary<ParameterValue> = fc.oneof(
  {
    weight: 8,
    arbitrary: fc
      .tuple(
        fc.bigInt({ min: -(10n ** 20n), max: 10n ** 20n }),
        fc.integer({ min: 0, max: 6 }),
        fc.boolean(),
      )
      .map(([c, scale, notation]): ParameterValue => {
        const sign = c < 0n ? "-" : "";
        const digits = (c < 0n ? -c : c).toString().padStart(scale + 1, "0");
        return notation
          ? `${String(c)}e-${String(scale)}`
          : `${sign}${scale === 0 ? digits : `${digits.slice(0, -scale)}.${digits.slice(-scale)}`}`;
      }),
  },
  fc.constantFrom<ParameterValue>("NaN", "Infinity", "-Infinity", " 12.5 ", "abc", "1e131072"),
  fc.double().map((n): ParameterValue => n),
  fc.integer().map((n): ParameterValue => n),
  fc.bigInt({ min: -(1n << 70n), max: 1n << 70n }).map((n): ParameterValue => n),
  fc.constantFrom<ParameterValue>(null, true, "9".repeat(40)),
);
/** A segment of adjacent slots of one type: long NUMERIC segments cross the batch bound. */
const segment = fc.oneof(
  {
    weight: 6,
    arbitrary: fc.record({
      type: fc.constantFrom(...DECIMAL_TYPES),
      values: fc.oneof(
        { weight: 4, arbitrary: fc.array(decimalValue, { minLength: 1, maxLength: 8 }) },
        // Every value eligible: one run past the 64-slot batch bound.
        fc.array(
          fc.integer({ min: -99, max: 99 }).map((n): ParameterValue => String(n)),
          { minLength: 65, maxLength: 140 },
        ),
        // Mostly valid, so a long run casts as batches rather than falling back at once.
        fc.array(
          fc.oneof(
            { weight: 30, arbitrary: fc.integer({ min: -999, max: 999 }).map(String) },
            { weight: 1, arbitrary: decimalValue },
          ),
          { minLength: 60, maxLength: 140 },
        ),
      ),
    }),
  },
  fc.record({
    type: fc.constant<PhysicalType>({ kind: "int32", bits: 32 }),
    values: fc.array(fc.constantFrom<ParameterValue>(7, null, "x"), { minLength: 1, maxLength: 3 }),
  }),
  fc.record({
    type: fc.constant<PhysicalType>({ kind: "text" }),
    values: fc.array(fc.constantFrom<ParameterValue>("t", null, 3), { minLength: 1, maxLength: 3 }),
  }),
);

/** The backing buffers a bound slot owns. */
function buffersOf(vector: FlatVector): ArrayBufferLike[] {
  const found: ArrayBufferLike[] = [];
  const visit = (value: unknown): void => {
    if (ArrayBuffer.isView(value)) found.push(value.buffer);
    else if (Array.isArray(value)) found.push(value as unknown as ArrayBufferLike);
    else if (value !== null && typeof value === "object")
      for (const v of Object.values(value)) visit(v);
  };
  visit(vector.data);
  if (vector.validity !== null) found.push(vector.validity.buffer);
  return found;
}

for (const seed of seedsFor("next-exec-bind-decimal-columns", [0xc01, 0xc02]))
  it(`binds NUMERIC runs exactly as one slot at a time (${String(seed)})`, async () => {
    const reach = createReach(`bind decimal runs ${String(seed)}`, DECIMAL_RUN_BIND_REACH);
    await fc.assert(
      fc.asyncProperty(fc.array(segment, { minLength: 1, maxLength: 6 }), async (segments) => {
        reach.beginHistory();
        const types = segments.flatMap((s) => s.values.map(() => s.type));
        const values = segments.flatMap((s) => s.values);
        // Each slot alone, independently of the batch: its vector or its refusal.
        const alone = values.map((value, index) => {
          try {
            return bindParameter(types[index] as PhysicalType, value, index);
          } catch (error) {
            if (!(error instanceof ParameterBindError)) throw error;
            return error;
          }
        });
        const firstRefusal = alone.findIndex((outcome) => outcome instanceof ParameterBindError);
        // Batch runs, by the eligibility rule (parameters.ts `decimalRunEnd`): adjacent slots of
        // one typmod, each value an int64 bigint or at most 32 code units without an exponent.
        const eligible = (index: number) => {
          const value = values[index];
          if (types[index]?.kind !== "decimal") return false;
          if (typeof value === "bigint") return value >= -(1n << 63n) && value < 1n << 63n;
          if (typeof value !== "string" && typeof value !== "number") return false;
          const text = String(value);
          return text.length <= 32 && !/e/iu.test(text);
        };
        const runLength = types.map(() => 0);
        for (let index = 0; index < types.length; index++)
          if (eligible(index))
            runLength[index] =
              index > 0 && eligible(index - 1) && types[index - 1] === types[index]
                ? (runLength[index - 1] ?? 0) + 1
                : 1;
        // A slot is in a run when the maximal run holding it has two or more slots.
        const inRun = (index: number) =>
          (runLength[index] ?? 0) >= 2 ||
          ((runLength[index] ?? 0) === 1 && (runLength[index + 1] ?? 0) === 2);
        const plan: PhysicalPlan = {
          root: { id: 1, op: "values", rows: [], output: [] },
          columns: [],
          parameters: types,
          placeholderCount: types.length,
          clockSlot: null,
          initPlans: [],
          catalogVersion: 0,
          volatile: false,
        };
        const grant = new Governor(256 << 20).tryAdmit({
          label: "test/runs",
          minimumBytes: 0,
          spillable: true,
        });
        if (grant === null) throw new Error("parameter admission failed");
        cellGrants.push(grant);
        let actual: FlatVector[] | ParameterBindError;
        try {
          actual = [...(await bindParameters(plan, values, grant)).slots];
        } catch (error) {
          if (!(error instanceof ParameterBindError)) throw error;
          actual = error;
        }
        if (firstRefusal >= 0) {
          const expected = alone[firstRefusal] as ParameterBindError;
          expect(actual).toBeInstanceOf(ParameterBindError);
          const refused = actual as ParameterBindError;
          expect([refused.slot, refused.sqlState, refused.message]).toEqual([
            expected.slot,
            expected.sqlState,
            expected.message,
          ]);
          if (inRun(firstRefusal)) reach.reach("refused inside a run");
          else if (types.some((_, index) => index > firstRefusal && inRun(index)))
            reach.reach("refused before a run");
          return;
        }
        expect(actual).toEqual(alone);
        reach.reach("accepted");
        const owners = new Map<unknown, number>();
        for (const [index, vector] of (actual as FlatVector[]).entries())
          for (const buffer of buffersOf(vector)) {
            expect(owners.get(buffer) ?? index, `slot ${String(index)} shares a buffer`).toBe(
              index,
            );
            owners.set(buffer, index);
          }
        if (runLength.some((length) => length > 64)) reach.reach("run past the batch bound");
        for (const [index, vector] of (actual as FlatVector[]).entries()) {
          const between =
            types[index]?.kind === "decimal" &&
            !eligible(index) &&
            eligible(index - 1) &&
            eligible(index + 1) &&
            types[index - 1] === types[index] &&
            types[index + 1] === types[index];
          if (between) reach.reach("run broken by an ineligible value");
          if (!inRun(index) || vector.data.layout !== "decimal") continue;
          reach.reach("run");
          if (vector.data.specials !== null) reach.reach("special in a run");
          else if (vector.data.coefficients.repr === "wide") reach.reach("wide in a run");
        }
      }),
      { seed, numRuns: 300 },
    );
    reach.assertReached();
  });

function decimalPlan(types: readonly PhysicalType[]): PhysicalPlan {
  return {
    root: { id: 1, op: "values", rows: [], output: [] },
    columns: [],
    parameters: types,
    placeholderCount: types.length,
    clockSlot: null,
    initPlans: [],
    catalogVersion: 0,
    volatile: false,
  };
}

// #151 review, P2: a NUMERIC run binds when conversion reaches it, so an earlier slot's refusal
// comes first, before any later NUMERIC is parsed.
it("refuses an earlier slot before parsing a later NUMERIC run", async () => {
  const numeric: PhysicalType = { kind: "decimal", precision: null, scale: null };
  const types = [
    { kind: "int32", bits: 32 } as PhysicalType,
    ...Array<PhysicalType>(768).fill(numeric),
  ];
  const values: ParameterValue[] = ["x", ...Array<ParameterValue>(768).fill("12.5")];
  const grant = new Governor(256 << 20).tryAdmit({ label: "t", minimumBytes: 0, spillable: true });
  if (grant === null) throw new Error("parameter admission failed");
  cellGrants.push(grant);
  // Cancelled after admission: binding the run before slot 0 would report the cancellation.
  const cancel = new AbortController();
  const binding = await prepareParameters(decimalPlan(types), values, cancel.signal);
  cancel.abort(new Error("cancelled"));
  expect(() => binding.bind(grant)).toThrow(
    expect.objectContaining({ slot: 0, sqlState: "22P02" }) as Error,
  );
});

// #151 review, P2: the deadline is checked at the end of a short bind, so a bind that starts
// after the task's slice is due yields instead of finishing synchronously.
it("yields at the end of a short bind when the task's slice is already due", async () => {
  const types: PhysicalType[] = [{ kind: "int32", bits: 32 }];
  const grant = new Governor(8 << 20).tryAdmit({ label: "t", minimumBytes: 0, spillable: true });
  if (grant === null) throw new Error("parameter admission failed");
  cellGrants.push(grant);
  const binding = await prepareParameters(decimalPlan(types), [1]);
  taskClock.begin();
  const now = vi.spyOn(performance, "now").mockReturnValue(performance.now() + 1_000);
  let result;
  try {
    result = binding.bind(grant);
  } finally {
    now.mockRestore();
  }
  expect(result).toBeInstanceOf(Promise);
  expect((await result).slots).toHaveLength(1);
});

// A run is adjacent slots of one exact typmod: NUMERIC(12,2) then NUMERIC(4,2) share a scale,
// and 123 fits the first but overflows the second (22003), as binding it alone refuses it.
it("ends a NUMERIC run where the precision changes", async () => {
  const wide: PhysicalType = { kind: "decimal", precision: 12, scale: 2 };
  const narrow: PhysicalType = { kind: "decimal", precision: 4, scale: 2 };
  const grant = new Governor(8 << 20).tryAdmit({ label: "t", minimumBytes: 0, spillable: true });
  if (grant === null) throw new Error("parameter admission failed");
  cellGrants.push(grant);
  await expect(
    Promise.resolve().then(() =>
      bindParameters(decimalPlan([wide, wide, narrow]), ["1", "2", "123"], grant),
    ),
  ).rejects.toMatchObject({ slot: 2, sqlState: "22003" });
});

// #151 re-review, P1: a NUMERIC bound alone may be costly ('1e131071' expands to 131,072
// digits), so the deadline is checked right after it rather than amortized over cheap slots;
// a cancellation queued behind it is observed before a later slot's refusal.
it("checks the deadline right after a costly NUMERIC conversion", async () => {
  const numeric: PhysicalType = { kind: "decimal", precision: null, scale: null };
  const types: PhysicalType[] = [numeric, numeric, { kind: "int32", bits: 32 }];
  const grant = new Governor(64 << 20).tryAdmit({ label: "t", minimumBytes: 0, spillable: true });
  if (grant === null) throw new Error("parameter admission failed");
  cellGrants.push(grant);
  const binding = await prepareParameters(decimalPlan(types), ["1e131071", "1e131071", "x"]);
  taskClock.begin();
  const now = vi.spyOn(performance, "now").mockReturnValue(performance.now() + 1_000);
  let result;
  try {
    result = binding.bind(grant);
  } finally {
    now.mockRestore();
  }
  expect(result).toBeInstanceOf(Promise);
  await expect(result).rejects.toMatchObject({ slot: 2, sqlState: "22P02" });
});

// #151 third review, P2: an enum label is searched among its type's labels, so it is not a
// cheap slot: the deadline is checked after it rather than amortized.
it("checks the deadline right after an enum label search", async () => {
  const labels = Array.from(
    { length: 8000 },
    (_, i) => `${"x".repeat(59)}${String(i).padStart(4, "0")}`,
  );
  const mood: PhysicalType = { kind: "enum", name: "mood", labels };
  const types: PhysicalType[] = [mood, mood, { kind: "int32", bits: 32 }];
  const grant = new Governor(8 << 20).tryAdmit({ label: "t", minimumBytes: 0, spillable: true });
  if (grant === null) throw new Error("parameter admission failed");
  cellGrants.push(grant);
  const last = labels.at(-1) ?? "";
  const binding = await prepareParameters(decimalPlan(types), [last, last, "bad"]);
  taskClock.begin();
  const now = vi.spyOn(performance, "now").mockReturnValue(performance.now() + 1_000);
  let result;
  try {
    result = binding.bind(grant);
  } finally {
    now.mockRestore();
  }
  expect(result).toBeInstanceOf(Promise);
  await expect(result).rejects.toMatchObject({ slot: 2, sqlState: "22P02" });
});

const arrayElement: fc.Arbitrary<{ type: PhysicalType; item: fc.Arbitrary<ParameterValue> }> =
  fc.constantFrom(
    { type: { kind: "int32", bits: 32 }, item: fc.integer({ min: -9, max: 9 }) },
    { type: { kind: "text" }, item: fc.string({ maxLength: 3 }).filter((t) => !t.includes("\0")) },
    {
      type: { kind: "decimal", precision: null, scale: null },
      item: fc.integer({ min: -999, max: 999 }).map((n) => `${String(n)}.5`),
    },
  );
for (const seed of seedsFor("next-exec-bind-array-slices", [0xa11, 0xa12]))
  it(`binds an array in slices as it does in one piece (${String(seed)})`, async () => {
    const reach = createReach(`bind array slices ${String(seed)}`, ARRAY_SLICED_BIND_REACH);
    const arrays = arrayElement.chain(({ type, item }) =>
      fc.record({
        type: fc.constant<PhysicalType>({ kind: "array", element: type }),
        items: fc.array(fc.oneof({ weight: 20, arbitrary: item }, fc.constant(null)), {
          minLength: 1,
          maxLength: 300,
          size: "max",
        }),
        // An element no type here accepts, put near the end.
        broken: fc.integer({ min: 0, max: 4 }).map((n) => n === 0),
        nested: fc.boolean(),
      }),
    );
    await fc.assert(
      fc.asyncProperty(arrays, async ({ type, items, broken, nested }) => {
        reach.beginHistory();
        const flat: ParameterValue[] = broken ? [...items, true] : items;
        const value: ParameterValue = nested ? [flat, flat] : flat;
        let whole: FlatVector | ParameterBindError;
        try {
          whole = bindParameter(type, value, 0);
        } catch (error) {
          if (!(error instanceof ParameterBindError)) throw error;
          whole = error;
        }
        const grant = new Governor(256 << 20).tryAdmit({
          label: "test/slices",
          minimumBytes: 0,
          spillable: true,
        });
        if (grant === null) throw new Error("parameter admission failed");
        cellGrants.push(grant);
        const sliced = withAlwaysDueClock(async () =>
          bindParameters(decimalPlan([type]), [value], grant),
        );
        if (whole instanceof ParameterBindError) {
          await expect(sliced).rejects.toMatchObject({
            slot: 0,
            sqlState: whole.sqlState,
            message: whole.message,
          });
          if (items.length > 64) reach.reach("refused past the first piece");
          return;
        }
        const [slot] = (await sliced).slots;
        expect(slot).toEqual(whole);
        if (type.kind !== "array" || slot?.data.layout !== "varlen")
          throw new Error("array expected");
        const decoded = decodeArrayValue(type.element, slot.data.bytes);
        expect(decoded.dimensions).toEqual(nested ? [2, flat.length] : [flat.length]);
        expect(decoded.elements.map((element) => element === null)).toEqual(
          (nested ? [...flat, ...flat] : flat).map((element) => element === null),
        );
        reach.reach("accepted");
        if (nested) reach.reach("nested");
        if (items.length > 64) reach.reach("longer than one piece");
        if (items.includes(null, 64)) reach.reach("null past the first piece");
      }),
      { seed, numRuns: 100 },
    );
    reach.assertReached();
  });

it("cancels in the middle of a long array", async () => {
  const type: PhysicalType = { kind: "array", element: { kind: "int32", bits: 32 } };
  // The last element is refused, so a bind in one piece would report that instead.
  const values: ParameterValue[] = [
    [...Array.from({ length: 200_000 }, (_, index) => index), true],
  ];
  const grant = new Governor(256 << 20).tryAdmit({ label: "t", minimumBytes: 0, spillable: true });
  if (grant === null) throw new Error("parameter admission failed");
  cellGrants.push(grant);
  await withAlwaysDueClock(async () => {
    const early = new AbortController();
    const sizing = prepareParameters(decimalPlan([type]), values, early.signal);
    expect(sizing).toBeInstanceOf(Promise);
    early.abort(new Error("cancelled while sizing"));
    await expect(sizing).rejects.toThrow("cancelled while sizing");
    const late = new AbortController();
    const binding = await prepareParameters(decimalPlan([type]), values, late.signal);
    const bound = binding.bind(grant);
    expect(bound).toBeInstanceOf(Promise);
    late.abort(new Error("cancelled while binding"));
    await expect(bound).rejects.toThrow("cancelled while binding");
  });
});
