/**
 * The synchronous JSON writers against the resumable kernels they stand in for (`json-value.ts`,
 * `jsonb-canonical.ts`, `jsonb-number.ts`) and the array codec: the same bytes, or a refusal.
 * Those kernels are compared with PostgreSQL by their own suites, and both together by
 * testing/json-batch-pglite.test.ts.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, JSON_PART_REACH, JSONB_SYNC_REACH } from "../../../testing/reach.js";
import { seedsFor } from "../../../testing/seeds.js";
import type { PhysicalType } from "../../types.js";
import type { FlatVector, Vector } from "../../vector/vector.js";
import { ArrayElementBytes, writeArrayElement } from "../array-data.js";
import { Slice, runToEnd, type SlicedJob } from "../slices.js";
import type { JsonMemory } from "./json.js";
import { jsonFloatText } from "./json-float.js";
import { JsonOutput } from "./json-output.js";
import { DECLINED, jsonPart, NO_ROOM } from "./json-parts.js";
import { jsonValue } from "./json-value.js";
import { canonicalJsonb } from "./jsonb-canonical.js";
import { canonicalJsonbSync } from "./jsonb-canonical-sync.js";
import { jsonbNumber } from "./jsonb-number.js";
import {
  BOOL,
  bigints,
  constant,
  DATE,
  decimal,
  decimals,
  type DecimalValue,
  dictionary,
  F32,
  F64,
  I16,
  I32,
  I64,
  numbers,
  texts,
  TS,
  UNCHARGED,
} from "./test-support.js";
import { coefficientAt, scaleAt } from "./numeric.js";
import { isValidSlot, slotOf } from "./vectors.js";

const encoder = new TextEncoder(),
  decoder = new TextDecoder();
const slice = new Slice(Infinity);
const memory: JsonMemory = {
  // eslint-disable-next-line require-yield -- synchronous kernel-test host
  *take() {
    return;
  },
  free: () => undefined,
};
function rendered(job: (out: JsonOutput) => SlicedJob<void>): Uint8Array {
  const count = new JsonOutput(null, slice);
  runToEnd(job(count), slice);
  const bytes = new Uint8Array(count.position);
  runToEnd(job(new JsonOutput(bytes, slice)), slice);
  return bytes;
}
/** What the resumable kernels write for one value. */
function reference(value: Vector, row: number, binary: boolean): Uint8Array {
  const [{ data }, slot] = slotOf(value, row);
  if (isValidSlot(value, row)) {
    if (value.type.kind === "json" && data.layout === "varlen" && (binary || value.type.binary)) {
      const document = data.bytes.subarray(data.offsets[slot], data.offsets[slot + 1]);
      return rendered((out) => canonicalJsonb(document, out, memory, slice));
    }
    if (binary && (data.layout === "f64" || data.layout === "f32")) {
      const number = data.values[slot] ?? 0;
      if (Number.isFinite(number)) {
        const text = encoder.encode(jsonFloatText(number, data.layout === "f32"));
        return rendered((out) => jsonbNumber(text, 0, text.length, out, slice));
      }
    }
  }
  return rendered((out) => jsonValue(value, row, out, memory, slice));
}

const JSON_TYPE: PhysicalType = { kind: "json", binary: false },
  JSONB: PhysicalType = { kind: "json", binary: true },
  NUMERIC = decimal(null, null);
const orNull = <T>(value: fc.Arbitrary<T>): fc.Arbitrary<T | null> =>
  fc.oneof({ weight: 5, arbitrary: value }, { weight: 1, arbitrary: fc.constant(null) });
const column = <T>(
  value: fc.Arbitrary<T>,
  make: (values: ReadonlyArray<T | null>) => FlatVector,
): fc.Arbitrary<FlatVector> => fc.array(orNull(value), { minLength: 1, maxLength: 24 }).map(make);
/** Short decimals as people write them, every bit pattern, and the edges of the fast path. */
const float = fc.oneof(
  fc
    .tuple(fc.integer({ min: -(10 ** 12), max: 10 ** 12 }), fc.integer({ min: 0, max: 9 }))
    .map(([digits, scale]) => digits / 10 ** scale),
  fc.double(),
  fc.constantFrom(0, -0, 1e-4, 9.9999e-5, 999999999.5, 1e9, 1e15, 1e16, 5e-324, 0.1 + 0.2, NaN),
);
const string = fc.oneof(
  fc.string({ unit: "binary", maxLength: 90 }).filter((text) => !text.includes("\0")),
  // Past 64 bytes the writer copies the part before the first escape in one step.
  fc.string({ unit: fc.constantFrom("a", "b", "é", "a", "c", "\\"), minLength: 70, maxLength: 90 }),
  fc.string({ unit: fc.constantFrom("a", '"', "\\", "\n", "\u0001", "é", "汉", "😃") }),
);
const document = fc.oneof(
  fc.jsonValue({ maxDepth: 3 }).map((value) => JSON.stringify(value)),
  fc.constantFrom(
    '{"b":1,"a":2,"b":3}',
    "1.50",
    "-0",
    "2e3",
    '["\\u00e9",{"aa":1,"b":2}]',
    "  [ ]",
  ),
);
const safe = 2 ** 53 - 1;
const numeric: fc.Arbitrary<DecimalValue> = fc.oneof(
  { weight: 6, arbitrary: fc.tuple(fc.bigInt(BigInt(-safe), BigInt(safe)), fc.nat(20)) },
  { weight: 2, arbitrary: fc.tuple(fc.bigInt(-9999n, 9999n), fc.nat(15)) },
  { weight: 1, arbitrary: fc.constantFrom<DecimalValue>("NaN", "Infinity", "-Infinity") },
);
/** Both sides of ±2^53, and of each 32-bit part of it. */
const coefficient = fc.oneof(
  fc.bigInt(-(2n ** 40n), 2n ** 40n),
  fc
    .tuple(
      fc.constantFrom(0n, 2n ** 32n, 2n ** 53n, -(2n ** 32n), -(2n ** 53n)),
      fc.bigInt(-3n, 3n),
    )
    .map(([edge, step]) => edge + step),
  fc.bigInt(-(2n ** 63n), 2n ** 63n - 1n),
);
const past64 = fc
  .tuple(fc.constantFrom(2n ** 64n, -(2n ** 64n), 2n ** 96n, -(2n ** 96n)), fc.bigInt(-9n, 9n))
  .map(([edge, step]) => edge + step);
const interval = fc
  .tuple(
    fc.integer({ min: -1000, max: 1000 }),
    fc.integer({ min: -99, max: 99 }),
    fc.maxSafeInteger(),
  )
  .map(([months, days, micros]) => ({ months, days, micros: micros % 1e12 }));
const vectors: fc.Arbitrary<FlatVector> = fc.oneof(
  { weight: 4, arbitrary: column(float, (values) => numbers(F64, values)) },
  column(fc.float().map(Math.fround), (values) => numbers(F32, values)),
  { weight: 3, arbitrary: column(numeric, (values) => decimals(NUMERIC, values)) },
  column(fc.bigInt(-(10n ** 30n), 10n ** 30n), (values) =>
    decimals(
      NUMERIC,
      values.map((value) => (value === null ? null : ([value, 3] as const))),
      "wide",
    ),
  ),
  // Recent rows keep every coefficient in 128 bits, however small.
  ...(["int64", "int128"] as const).map((tier) =>
    column(tier === "int64" ? coefficient : fc.oneof(coefficient, past64), (values) =>
      decimals(
        NUMERIC,
        values.map((value) => (value === null ? null : ([value, 2] as const))),
        tier,
      ),
    ),
  ),
  column(fc.integer({ min: -(2 ** 31), max: 2 ** 31 - 1 }), (values) => numbers(I32, values)),
  column(fc.integer({ min: -32768, max: 32767 }), (values) => numbers(I16, values)),
  column(fc.maxSafeInteger(), (values) => numbers(I64, values)),
  column(fc.bigInt(-(2n ** 63n), 2n ** 63n - 1n), (values) => bigints(I64, values)),
  { weight: 3, arbitrary: column(string, (values) => texts(values)) },
  { weight: 2, arbitrary: column(document, (values) => texts(values, JSON_TYPE)) },
  { weight: 2, arbitrary: column(document, (values) => texts(values, JSONB)) },
  column(fc.boolean().map(Number), (values) => numbers(BOOL, values)),
  column(fc.integer({ min: -700000, max: 2900000 }), (values) => numbers(DATE, values)),
  column(fc.integer({ min: -6e13, max: 2e15 }), (values) => numbers(TS, values)),
  column(fc.integer({ min: -6e13, max: 2e15 }), (values) =>
    numbers({ kind: "timestamp", zoned: true }, values),
  ),
  column(interval, (values): FlatVector => ({
    ...numbers(
      I32,
      values.map((value) => value && 0),
    ),
    type: { kind: "interval" },
    data: {
      layout: "interval",
      months: Int32Array.from(values, (value) => value?.months ?? 0),
      days: Int32Array.from(values, (value) => value?.days ?? 0),
      micros: { repr: "safe", values: Float64Array.from(values, (value) => value?.micros ?? 0) },
    },
  })),
);

it.each(seedsFor("next-json-parts", [0xb720, 0xb721]))(
  "writes the resumable kernels' bytes for every kind and vector form (seed %i)",
  (seed) => {
    const reach = createReach<string>("synchronous JSON values", JSON_PART_REACH);
    fc.assert(
      fc.property(
        vectors,
        fc.constantFrom("flat", "constant", "dictionary"),
        fc.boolean(),
        (flat, form, binary) => {
          reach.beginHistory();
          const value: Vector =
            form === "flat"
              ? flat
              : form === "constant"
                ? constant(flat, 3)
                : dictionary(
                    flat,
                    // A dictionary's NULLs are codes without a value, never entries.
                    Array.from({ length: flat.length + 2 }, (_, k) => {
                      const code = (3 * k) % flat.length;
                      return k === flat.length || !isValidSlot(flat, code) ? null : code;
                    }),
                  );
          reach.reach(`${form} vector`);
          const rows = Uint16Array.from({ length: value.length }, (_, k) => k);
          const part = jsonPart(value, binary, rows, rows.length);
          const [{ data }] = slotOf(value, 0),
            { kind } = value.type;
          const wide = data.layout === "decimal" && data.coefficients.repr !== "safe";
          if (part === null) throw new Error(`No writer for ${kind}`);
          for (const row of rows) {
            const expected = reference(value, row, binary),
              text = decoder.decode(expected);
            const out = new Uint8Array(3 * expected.length + 200).fill(255),
              end = part.write(row, out, 5);
            if (end === DECLINED) {
              // Only a scale or a coefficient a double cannot print.
              if (data.layout !== "decimal") throw new Error(`${kind} declined ${text}`);
              const slot = slotOf(value, row)[1],
                size = coefficientAt(data, slot);
              expect(
                scaleAt(data, slot) > 15 || size >= 2n ** 53n - 1n || size <= -(2n ** 53n) + 1n,
                text,
              ).toBe(true);
              reach.reach("numeric declined");
            } else {
              expect(decoder.decode(out.subarray(5, end)), kind).toBe(text);
              expect(out.subarray(0, 5).every((byte) => byte === 255)).toBe(true);
              // Never past the end of a short output: a refusal, then the same bytes with room.
              const short = new Uint8Array(expected.length - 1);
              expect(part.write(row, short, 0)).toBe(NO_ROOM);
              reach.reach("no room, then room");
              if (kind === "float64" && Number.isFinite(Number(text)))
                reach.reach(text.includes("e") ? "float with an exponent" : "short float");
              if (kind === "float32") reach.reach("single float");
              if (kind === "float64" && text.startsWith('"')) reach.reach("special float");
              if (wide && isValidSlot(value, row)) reach.reach("small numeric in a wide column");
              if (kind === "decimal")
                reach.reach(text.startsWith('"') ? "special numeric" : "small numeric");
              if (kind === "text" && text.includes("\\")) reach.reach("escaped text");
              if (kind === "text" && expected.length > 70) reach.reach("long text");
              if (kind === "int64" && data.layout === "int64" && data.values.repr === "int64")
                reach.reach("wide integer");
              if (value.type.kind === "json")
                reach.reach(value.type.binary ? "JSONB document" : "JSON document");
            }
            if (!isValidSlot(value, row)) {
              reach.reach("NULL value");
              continue;
            }
            if (kind === "json") continue;
            const element = new ArrayElementBytes(value, row, UNCHARGED),
              native = Buffer.concat(element.parts);
            element.close();
            const stored = new Uint8Array(native.length + 20),
              stop = writeArrayElement(value, row, stored, 3);
            if (stop === DECLINED) expect(wide).toBe(true);
            else {
              expect(Buffer.from(stored.subarray(3, stop)).equals(native), kind).toBe(true);
              reach.reach("array element");
            }
            expect(writeArrayElement(value, row, new Uint8Array(native.length), 1)).toBeLessThan(0);
          }
        },
      ),
      { seed, numRuns: 1500 },
    );
    reach.assertReached();
  },
  60000,
);

/** JSON text with the spellings `JSON.stringify` never gives. */
const member = fc.tuple(
  fc.constantFrom('"a"', '"b"', '"aa"', '"\\u0061"', '"é"', '"\\u00e9"', '"\\""', '"汉"', '""'),
  fc.constantFrom("", " ", "\n\t"),
);
const spelled: fc.Arbitrary<string> = fc.letrec<{ value: string }>((tie) => ({
  value: fc.oneof(
    { depthSize: "small", withCrossShrink: true },
    fc.constantFrom("0", "-0", "-0.00", "1.50", "1e3", "-1.25e-4", "12E+2", "0e9", "true", "null"),
    fc.constantFrom(
      '"x"',
      '"\\ud83d\\ude00"',
      '"\\/\\b\\f"',
      '"\\u0001"',
      "false",
      "123456789012345678",
    ),
    fc.array(tie("value"), { maxLength: 4 }).map((items) => `[${items.join(" , ")}]`),
    fc
      .array(fc.tuple(member, tie("value")), { maxLength: 6 })
      .map(
        (items) =>
          `{${items.map(([[key, gap], value]) => `${key}${gap}:${gap}${value}`).join(",")}}`,
      ),
  ),
})).value;
const damaged = fc
  .tuple(
    spelled,
    fc.nat(),
    fc.constantFrom("", ",", '"', "}", "\\", "\u0001", "1", "\\u12", "-", "."),
  )
  .map(([text, at, extra]) => {
    const cut = at % (text.length + 1);
    return text.slice(0, cut) + extra + text.slice(cut + 1);
  });
it.each(seedsFor("next-jsonb-canonical-sync", [0xb722, 0xb723]))(
  "canonicalises as the resumable kernel does, and declines what that refuses (seed %i)",
  (seed) => {
    const reach = createReach<string>("synchronous canonical JSONB", JSONB_SYNC_REACH);
    fc.assert(
      fc.property(fc.oneof(spelled, damaged), fc.nat(40), (text, room) => {
        reach.beginHistory();
        const input = encoder.encode(`~${text}~`);
        let expected: string | null = null;
        try {
          expected = decoder.decode(
            rendered((out) =>
              canonicalJsonb(input.subarray(1, input.length - 1), out, memory, slice),
            ),
          );
        } catch {
          reach.reach("malformed input declined");
        }
        const write = (bytes: number): string | number => {
          const out = new Uint8Array(bytes + 2).fill(255),
            end = canonicalJsonbSync(input, 1, input.length - 1, out.subarray(0, bytes + 1), 1);
          expect(out[0]).toBe(255);
          expect(out[bytes + 1]).toBe(255);
          return end < 0 ? end : decoder.decode(out.subarray(1, end));
        };
        const actual = write(4096 + 8 * text.length);
        if (expected === null) expect(actual, text).toBe(DECLINED);
        else expect(actual, text).toBe(expected);
        const tight = write(room);
        if (tight === NO_ROOM) reach.reach("no room");
        else expect(tight, text).toBe(actual);
        if (expected === null) return;
        reach.reach("canonical text");
        if (/\de/iu.test(text)) reach.reach("exponent");
        if (text.includes('"\\u0061"')) reach.reach("escaped key");
        if (/^\{"aa":[^{}[\],]*,"[ab]":[^{}[\],]*\}$/u.test(text)) reach.reach("reordered keys");
        if (/"b"\s*:[^{}[\]]*,"b"\s*:/u.test(text)) reach.reach("duplicate keys");
      }),
      {
        seed,
        numRuns: 6000,
        examples: [
          ['{"aa":1,"b":2}', 0],
          ['{"b":1,"b":[2]}', 20],
        ],
      },
    );
    reach.assertReached();
  },
  60000,
);
