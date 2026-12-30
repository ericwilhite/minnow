import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, RESULT_JOIN_INT64_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { PhysicalType } from "../types.js";
import type { VectorData } from "../vector/vector.js";
import type { WireFlat } from "./frame.js";
import { concatFlatColumns, materialize } from "./result-columns.js";

const TYPES = {
  TIMESTAMPTZ: { kind: "timestamp", zoned: true },
  INTERVAL: { kind: "interval" },
} as const satisfies Record<string, PhysicalType>;

/** A part of a result: numbers if every value is a safe integer, else bigints (exec/result-pack). */
function part(kind: keyof typeof TYPES, rows: ReadonlyArray<bigint | null>): WireFlat {
  const length = rows.length;
  const validity = new Uint32Array((length + 31) >>> 5);
  rows.forEach((value, i) => {
    if (value !== null) validity[i >>> 5] = (validity[i >>> 5] ?? 0) | (1 << (i & 31));
  });
  const whole = rows.map((value) => value ?? 0n);
  const values = whole.every((value) => Number.isSafeInteger(Number(value)))
    ? ({ repr: "safe", values: Float64Array.from(whole, Number) } as const)
    : ({ repr: "int64", values: BigInt64Array.from(whole) } as const);
  const data: VectorData =
    kind === "INTERVAL"
      ? {
          layout: "interval",
          months: new Int32Array(length),
          days: new Int32Array(length),
          micros: values,
        }
      : { layout: "int64", values };
  return { form: "flat", length, validity: rows.includes(null) ? validity : null, data };
}

const wordsOf = ({ data }: WireFlat) => {
  if (data.layout === "int64") return data.values;
  if (data.layout === "interval") return data.micros;
  throw new Error(`Unexpected layout ${data.layout}`);
};

/** Law: docs/sql "Dates in column views": a view holds numbers, or bigints when a value needs them. */
it.each(seedsFor("result-join-int64", [51711, 51712]))(
  "joins the parts of a 64-bit column as numbers unless a value needs a bigint, seed %i",
  (seed) => {
    const reach = createReach("result join int64", RESULT_JOIN_INT64_REACH);
    const value = fc.oneof(
      { weight: 30, arbitrary: fc.bigInt({ min: -9007199254740991n, max: 9007199254740991n }) },
      { weight: 5, arbitrary: fc.constant(null) },
      {
        weight: 1,
        arbitrary: fc.constantFrom(9007199254740992n, -9007199254740993n, 2n ** 63n - 1n),
      },
    );
    fc.assert(
      fc.property(
        fc.constantFrom<keyof typeof TYPES>("TIMESTAMPTZ", "INTERVAL"),
        fc.array(
          fc.record({
            rows: fc.array(value, { minLength: 1, maxLength: 40 }),
            left: fc.oneof(fc.constant(0), fc.nat(5)),
          }),
          { minLength: 1, maxLength: 4 },
        ),
        (kind, parts) => {
          reach.beginHistory();
          const flats = parts.map(({ rows, left }) => ({
            flat: part(kind, rows),
            rows: Math.max(0, rows.length - left),
          }));
          const expected = parts.flatMap(({ rows }, i) => rows.slice(0, flats[i]?.rows));
          const slots = flats.flatMap(({ flat, rows }) =>
            Array.from({ length: rows }, (_, row) => ({ flat, row })),
          );
          const type = TYPES[kind];
          const whole = concatFlatColumns(type, expected.length, flats);
          const needsBigint = expected.some(
            (one) => one !== null && !Number.isSafeInteger(Number(one)),
          );
          const built = materialize(type, expected.length, (row) => {
            const slot = slots[row];
            if (slot === undefined) throw new Error("Missing row");
            return slot;
          });
          for (const joined of whole === null ? [built] : [whole, built]) {
            const words = wordsOf(joined);
            expect(words.repr).toBe(needsBigint ? "int64" : "safe");
            expect(words.values.length).toBe(expected.length);
            expected.forEach((one, i) => {
              const valid =
                joined.validity === null ||
                (((joined.validity[i >>> 5] ?? 0) >>> (i & 31)) & 1) !== 0;
              expect(valid).toBe(one !== null);
              if (one !== null) expect(BigInt(words.values[i] ?? 0)).toBe(one);
            });
          }
          reach.reach(kind);
          const reprs = new Set(flats.map(({ flat }) => wordsOf(flat).repr));
          reach.reach(
            reprs.size === 2
              ? "numbers beside bigints"
              : reprs.has("safe")
                ? "parts of numbers"
                : "parts of bigints",
          );
          if (flats.some(({ flat, rows }) => rows < flat.length))
            reach.reach("a part's last rows left out");
          if (whole !== null) reach.reach("copied whole");
          reach.reach(needsBigint ? "a value needs a bigint" : "all numbers");
        },
      ),
      { seed, numRuns: 400, endOnFailure: true },
    );
    reach.assertReached();
  },
);
