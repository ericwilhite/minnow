/**
 * NUMERIC division and modulo: PostgreSQL's display scales and special values (outputs as
 * PostgreSQL 16 prints them; pglite.test.ts generates around these).
 */
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { createReach, INTEGER_QUOTIENT_REACH } from "../../../testing/reach.js";
import { seedsFor } from "../../../testing/seeds.js";
import { DivisionByZeroError } from "../errors.js";
import { integerAverage, numericDivide } from "./decimal-div.js";
import { leadingDigitOf, setBigInt } from "./limbs.js";
import {
  batchOf,
  call,
  col,
  decimal,
  decimals,
  evaluate,
  type DecimalValue,
} from "./test-support.js";

const D = decimal(null, null);
const run = (
  op: "div" | "mod",
  a: DecimalValue,
  b: DecimalValue,
  tier: "safe" | "int64" | "int128" | "wide" = "safe",
) =>
  evaluate(
    call(op, D, col(0, D), col(1, D)),
    batchOf([decimals(D, [a], tier), decimals(D, [b], tier)]),
  )[0];

for (const seed of seedsFor("integer-average-quotient", [47049, 47050])) {
  it(`agrees with general NUMERIC division for integer averages, seed ${String(seed)}`, () => {
    const reach = createReach("integer quotient", INTEGER_QUOTIENT_REACH);
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: Number.MAX_SAFE_INTEGER }),
        fc.integer({ min: 2, max: 17 }),
        fc.bigInt({ min: 1n, max: (1n << 63n) - 1n }),
        fc.integer({ min: 1, max: 3 }),
        (count, smallCount, input, power) => {
          reach.beginHistory();
          const boundary = 10000 ** power;
          // 1/2 terminates, but adding 1 to this numerator leaves a factor of 3 in the divisor.
          const even = 6 * (smallCount + 16);
          const narrow = 9007199254740991n;
          const bigDivisor = Number(narrow) - smallCount;
          for (const n of [
            count,
            smallCount,
            even,
            boundary - 1,
            boundary,
            boundary + 1,
            bigDivisor,
          ]) {
            const half = BigInt(Math.floor(n / 2));
            for (const magnitude of [
              0n,
              1n,
              9_999n,
              10_000n,
              half,
              half + 1n,
              BigInt(n) - 1n,
              BigInt(n),
              input,
              input * BigInt(n),
              narrow - BigInt(smallCount),
              narrow,
              narrow + 1n,
              narrow + 2n,
              (1n << 63n) + 1n,
            ]) {
              for (const sum of [magnitude, -magnitude]) {
                const expected = numericDivide(0, sum, 0, 0, BigInt(n), 0);
                expect(integerAverage(sum, n)).toEqual(expected);
                if (n === boundary) reach.reach("power-of-10000 divisor");
                if (sum < -(1n << 63n)) reach.reach("wide signed numerator");
                if (n === even && sum === half) reach.reach("terminating safe quotient");
                if (n === even && sum === half + 1n) reach.reach("recurring safe quotient");
                if (n === bigDivisor && sum === BigInt(n) - 1n)
                  reach.reach("unsafe scaled remainder");
                if (sum === narrow || sum === -narrow) reach.reach("safe numerator edge");
                if (sum === narrow + 2n || sum === -narrow - 2n)
                  reach.reach("first inexact Number numerator");
                if (sum >= -narrow && sum <= narrow)
                  expect(integerAverage(Number(sum), n)).toEqual(expected);
              }
            }
          }
        },
      ),
      { seed, numRuns: 96 },
    );
    reach.assertReached();
  });
}

describe("NUMERIC / and %", () => {
  it("picks PostgreSQL's quotient scale", () => {
    expect(run("div", [1n, 0], [3n, 0])).toEqual([33333333333333333333n, 20]); // 0.33333333333333333333
    expect(run("div", [10n, 0], [2n, 0])).toEqual([50000000000000000n, 16]); // 5.0000000000000000
    expect(run("div", [1n, 0], [8n, 0])).toEqual([12500000000000000000n, 20]); // 0.12500000000000000000
    expect(run("div", [12345n, 2], [1n, 3])).toEqual([123450000000000000n, 12]); // 123450.000000000000
    expect(run("div", [2n, 0], [3n, 0])).toEqual([66666666666666666667n, 20]); // rounded half away
    expect(run("div", [-2n, 0], [3n, 0])).toEqual([-66666666666666666667n, 20]);
  });

  it("is the same in every coefficient tier", () => {
    for (const tier of ["safe", "int64", "int128", "wide"] as const)
      expect(run("div", [1n, 0], [3n, 0], tier)).toEqual([33333333333333333333n, 20]);
  });

  it("takes modulo's sign from the dividend, at the larger scale", () => {
    expect(run("mod", [-75n, 1], [2n, 0])).toEqual([-15n, 1]); // -7.5 % 2 = -1.5
    expect(run("mod", [75n, 1], [-2n, 0])).toEqual([15n, 1]);
    expect(run("mod", [10n, 0], [3n, 2])).toEqual([1n, 2]); // 10 % 0.03 = 0.01
  });

  it("follows PostgreSQL's specials and division by zero", () => {
    expect(run("div", "NaN", [1n, 0])).toBe("NaN");
    expect(run("div", "Infinity", [-2n, 0])).toBe("-Infinity");
    expect(run("div", "Infinity", "-Infinity")).toBe("NaN");
    expect(run("div", [5n, 0], "Infinity")).toEqual([0n, 0]);
    expect(run("mod", "Infinity", [2n, 0])).toBe("NaN");
    expect(run("mod", [5n, 1], "-Infinity")).toEqual([5n, 1]);
    expect(() => run("div", [1n, 0], [0n, 0])).toThrow(DivisionByZeroError);
    expect(() => run("div", "Infinity", [0n, 0])).toThrow(DivisionByZeroError);
    expect(() => run("mod", "Infinity", [0n, 0])).toThrow(DivisionByZeroError);
    expect(() => run("mod", [1n, 0], [0n, 3])).toThrow(DivisionByZeroError);
  });
});

/**
 * PostgreSQL's (weight, first digit) of c·10^−s: the decimal digits are grouped by four from
 * the decimal point into base-10000 digits (numeric.c's NumericVar), and the first nonzero group
 * is the first digit. Read here from the decimal string, not from the engine's arithmetic.
 */
function pgLeadingDigit(c: bigint, s: number): [number, number] {
  if (c === 0n) return [0, 0];
  const digits = (c < 0n ? -c : c).toString();
  const intLen = digits.length - s;
  const whole = intLen > 0 ? digits.slice(0, intLen) : "";
  const fraction = intLen > 0 ? digits.slice(intLen) : "0".repeat(-intLen) + digits;
  const head = whole.padStart(Math.ceil(whole.length / 4) * 4, "0");
  const tail = fraction.padEnd(Math.ceil(fraction.length / 4) * 4, "0");
  const groups = (head + tail).match(/.{4}/g) ?? [];
  const g = groups.findIndex((group) => group !== "0000");
  return [head.length / 4 - 1 - g, Number(groups[g])];
}

describe("leadingDigitOf", () => {
  it("gives PostgreSQL's base-10000 weight and first digit up to 2^127 − 1", () => {
    const MAX = 2n ** 127n - 1n;
    // Coefficients near powers of ten and near the 128-bit limit, where the exact correction
    // step multiplies (first + 1)·10^shift past 2^127 (10^38 at scale 2 mod 4, for example).
    const coefficients = [
      0n,
      1n,
      MAX,
      MAX - 1n,
      17n * 10n ** 37n - 1n,
      17n * 10n ** 37n,
      17n * 10n ** 37n + 1n,
      231n * 10n ** 35n,
    ];
    for (let k = 0; k <= 38; k++)
      for (const c of [10n ** BigInt(k), 10n ** BigInt(k) - 1n, 10n ** BigInt(k) + 2n])
        if (c <= MAX) coefficients.push(c);
    const t = new Uint32Array(4);
    const out = new Int32Array(2);
    for (const c of coefficients)
      for (const sign of [1n, -1n])
        for (let scale = 0; scale <= 44; scale++) {
          setBigInt(t, 0, sign * c);
          leadingDigitOf(t, 0, scale, out);
          expect([out[0], out[1]], `${String(sign * c)} at scale ${String(scale)}`).toEqual(
            pgLeadingDigit(c, scale),
          );
        }
  });
});
