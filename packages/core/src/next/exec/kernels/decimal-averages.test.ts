/** NUMERIC AVG in numbers against `numericDivide`, which follows PostgreSQL's `div_var`. */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, DECIMAL_AVERAGES_REACH } from "../../../testing/reach.js";
import { seedsFor } from "../../../testing/seeds.js";
import { coefficientAt, scaleAt } from "../../vector/vector.js";
import { decimalAverages, numericDivide } from "./decimal-div.js";

/** Sums of every size, and those next to a power of ten, where a digit or the scale changes. */
const sum = fc
  .oneof(
    fc.nat(99999),
    fc.nat({ max: 2 ** 31 - 1 }),
    fc.maxSafeInteger().map(Math.abs),
    fc
      .tuple(fc.integer({ min: 0, max: 15 }), fc.integer({ min: -2, max: 2 }))
      .map(([power, near]) => Math.max(0, 10 ** power + near)),
    // With the 16 places a mean has, 2^32 divides the coefficient: its lowest word is zero.
    fc.integer({ min: 1, max: 2 ** 30 }).map((x) => x * 2 ** 20),
  )
  .chain((x) => fc.constantFrom(x, -x))
  .map((x) => x + 0);
const count = fc.oneof(
  fc.integer({ min: 1, max: 20 }),
  fc.constantFrom(8, 16, 32, 125, 1024, 9999, 10000, 10001, 100000000, 2 ** 31 - 1),
  fc.integer({ min: 1, max: 2 ** 31 - 1 }),
);

it.each(seedsFor("next-decimal-averages", [0xd1a1, 0xd1a2, 0xd1a3]))(
  "divides as numeric_div does (seed %i)",
  (seed) => {
    const reach = createReach<string>("decimal averages", DECIMAL_AVERAGES_REACH);
    fc.assert(
      fc.property(
        fc.array(fc.tuple(sum, count, fc.integer({ min: 0, max: 9 })), {
          minLength: 1,
          maxLength: 24,
        }),
        fc.integer({ min: 0, max: 18 }),
        fc.nat(3),
        (rows, scale, before) => {
          reach.beginHistory();
          const at = <T>(value: T, items: readonly T[]): T[] =>
            Array.from({ length: before }, () => value).concat(items);
          const vector = decimalAverages(
            { kind: "decimal", precision: null, scale: null },
            Float64Array.from(
              at(
                7,
                rows.map(([x]) => x),
              ),
            ),
            scale,
            Int32Array.from(
              at(
                1,
                rows.map(([, n]) => n),
              ),
            ),
            Uint8Array.from(
              at(
                1,
                rows.map(([, , valid]) => (valid === 0 ? 0 : 1)),
              ),
            ),
            null,
            before,
            rows.length,
          );
          if (vector.data.layout !== "decimal") throw new Error("Expected NUMERIC");
          for (const [k, [x, n, valid]] of rows.entries()) {
            const got = [coefficientAt(vector.data, k), scaleAt(vector.data, k)];
            if (valid === 0) {
              expect(got).toEqual([0n, 0]);
              continue;
            }
            const wanted = numericDivide(0, BigInt(x), scale, 0, BigInt(n), 0);
            expect(got, `${String(x)}e-${String(scale)} / ${String(n)}`).toEqual([
              wanted.coefficient,
              wanted.scale,
            ]);
            const size = wanted.coefficient < 0n ? -wanted.coefficient : wanted.coefficient;
            if (x === 0) reach.reach("zero");
            if (x < 0) reach.reach("negative");
            if (x < 0 && size % 2n ** 32n === 0n) reach.reach("negative with a zero word");
            reach.reach(
              size > 2n ** 64n
                ? "above 64 bits"
                : size > 2n ** 53n
                  ? "above 53 bits"
                  : "one number",
            );
            if (wanted.scale > 16) reach.reach("more than 16 places");
            const shift = 10n ** BigInt(wanted.scale - scale);
            const rest = (BigInt(Math.abs(x)) * shift) % BigInt(n);
            if (2n * rest === BigInt(n)) reach.reach("exact half");
          }
        },
      ),
      { seed, numRuns: 2000 },
    );
    reach.assertReached();
  },
);
