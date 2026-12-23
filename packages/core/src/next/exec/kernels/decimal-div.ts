/**
 * NUMERIC division and modulo with PostgreSQL's rules (src/backend/utils/adt/numeric.c:
 * `select_div_scale`, `div_var` with rounding, `mod_var`, and the special-value tables of
 * `numeric_div` / `numeric_mod`, PostgreSQL 14+).
 *
 * - Quotient display scale: PostgreSQL works in base-10000 digits. With w the weight (position)
 *   and d the value of each operand's leading base-10000 digit, qweight = w1 − w2, minus one when
 *   d1 ≤ d2; rscale = max(16 − 4·qweight, dscale1, dscale2, 0), at most 1000. The exact quotient is
 *   rounded half away from zero to rscale digits. So 1/3 = 0.33333333333333333333 (20 digits) and
 *   10/2 = 5.0000000000000000.
 * - Modulo: x − trunc(x / y)·y, display scale max(dscale1, dscale2); the dividend's sign.
 * - Division or modulo by zero is 22012 (also ±Infinity / 0 and ±Infinity % 0).
 * - Specials: NaN absorbs; ∞ / ∞ is NaN; ∞ / finite is ±∞; finite / ∞ is 0; ∞ % y is NaN;
 *   x % ∞ is x.
 */
import type { VarianceFn } from "../../ir/ir.js";
import type { PhysicalType } from "../../types.js";
import type { FlatVector } from "../../vector/vector.js";
import { bigISqrt } from "../../../numeric-math.js";
import { DivisionByZeroError } from "../errors.js";

export const NUMERIC_MIN_SIG_DIGITS = 16;
export const NUMERIC_MAX_DISPLAY_SCALE = 1000;

const NAN = 1;
const POS = 2;
const NEG = 3;

function abs(value: bigint): bigint {
  return value < 0n ? -value : value;
}

/** PostgreSQL's (weight, first digit) of c·10^−s in base 10000; zero is (0, 0). */
export function leadingDigit(c: bigint, s: number): readonly [number, number] {
  if (c === 0n) return [0, 0];
  const a = abs(c);
  const exponent = a.toString().length - 1 - s; // |v| in [10^e, 10^(e+1))
  const weight = Math.floor(exponent / 4);
  const shift = s + 4 * weight;
  const first = shift >= 0 ? a / 10n ** BigInt(shift) : a * 10n ** BigInt(-shift);
  return [weight, Number(first)];
}

/** PostgreSQL's select_div_scale. */
export function divisionScale(c1: bigint, s1: number, c2: bigint, s2: number): number {
  const [w1, d1] = leadingDigit(c1, s1);
  const [w2, d2] = leadingDigit(c2, s2);
  let qweight = w1 - w2;
  if (d1 <= d2) qweight -= 1;
  const rscale = Math.max(NUMERIC_MIN_SIG_DIGITS - qweight * 4, s1, s2, 0);
  return Math.min(rscale, NUMERIC_MAX_DISPLAY_SCALE);
}

/** (c1·10^−s1) / (c2·10^−s2) rounded half away from zero to `rscale`; c2 ≠ 0. */
export function divideRounded(
  c1: bigint,
  s1: number,
  c2: bigint,
  s2: number,
  rscale: number,
): bigint {
  const e = rscale - s1 + s2;
  const numerator = e >= 0 ? c1 * 10n ** BigInt(e) : c1;
  const denominator = e < 0 ? c2 * 10n ** BigInt(-e) : c2;
  const q = numerator / denominator;
  const r = numerator - q * denominator;
  if (2n * abs(r) >= abs(denominator)) return numerator < 0n === denominator < 0n ? q + 1n : q - 1n;
  return q;
}

export interface DecimalResult {
  /** 0 finite, else NaN / +Infinity / −Infinity. */
  readonly special: number;
  readonly coefficient: bigint;
  readonly scale: number;
}

const result = (special: number, coefficient = 0n, scale = 0): DecimalResult => ({
  special,
  coefficient,
  scale,
});

/** `x / y` over (special, coefficient, scale) triples. */
export function numericDivide(
  xs: number,
  c1: bigint,
  s1: number,
  ys: number,
  c2: bigint,
  s2: number,
): DecimalResult {
  if (xs === NAN || ys === NAN) return result(NAN);
  if (xs !== 0) {
    if (ys !== 0) return result(NAN);
    if (c2 === 0n) throw new DivisionByZeroError();
    return result((xs === POS) === c2 > 0n ? POS : NEG);
  }
  if (ys !== 0) return result(0); // finite / ±∞
  if (c2 === 0n) throw new DivisionByZeroError();
  const rscale = divisionScale(c1, s1, c2, s2);
  return result(0, divideRounded(c1, s1, c2, s2, rscale), rscale);
}

const INTEGER_POWERS = Array.from({ length: 33 }, (_, i) => 10n ** BigInt(i));
const INTEGER_SCALES = INTEGER_POWERS.filter((_, i) => i % 4 === 0);
const INTEGER_CHUNKS = INTEGER_POWERS.slice(0, 13).map(Number);
// A terminating quotient can rescale by an exact multiplier instead of dividing each row.
const INTEGER_MULTIPLIERS = INTEGER_SCALES.map((power) =>
  Array.from({ length: 17 }, (_, count) =>
    count > 0 && power % BigInt(count) === 0n ? power / BigInt(count) : undefined,
  ),
);

/** Pack the weight and first base-10000 digit of a nonnegative safe integer. */
function integerLeading(value: number): number {
  let weight = 0;
  while (value >= 10000) {
    value = Math.floor(value / 10000);
    weight++;
  }
  return weight * 10000 + value;
}

/** Long division without bigint division while the scaled remainder fits a safe integer.
 * `%` gives the integer remainder; subtract it before dividing for an exact integer digit.
 * Pack into bigint only when the coefficient needs it (or when returning it to the vector).
 */
function safeIntegerQuotient(magnitude: number, count: number, scale: number): bigint | null {
  let remainder = magnitude % count;
  let coefficient = (magnitude - remainder) / count;
  let wide: bigint | null = null;
  while (scale > 0 && remainder !== 0) {
    if (!Number.isSafeInteger(remainder * 10)) return null;
    let digits = Math.min(scale, INTEGER_CHUNKS.length - 1);
    let factor = INTEGER_CHUNKS[digits] ?? 1;
    while (!Number.isSafeInteger(remainder * factor)) {
      digits--;
      factor = INTEGER_CHUNKS[digits] ?? 1;
    }
    const expanded = remainder * factor;
    remainder = expanded % count;
    const digit = (expanded - remainder) / count;
    const next = coefficient * factor + digit;
    if (wide === null && Number.isSafeInteger(next)) coefficient = next;
    else wide = (wide ?? BigInt(coefficient)) * BigInt(factor) + BigInt(digit);
    scale -= digits;
  }
  const packed = wide ?? BigInt(coefficient);
  if (scale > 0) return packed * (INTEGER_POWERS[scale] ?? 10n ** BigInt(scale));
  return remainder >= count - remainder ? packed + 1n : packed;
}

/** PostgreSQL integer AVG's final step. Count is a positive safe integer. A Number sum
 * is an exact safe integer; wider sums stay bigint through subtraction and division. */
export function integerAverage(
  sum: number | bigint,
  count: number,
  out = { special: 0, coefficient: 0n, scale: 0 },
): DecimalResult {
  // Small terminating frames use one multiplication, with no division or sign normalization.
  if (typeof sum === "number" && count < 17 && Math.abs(sum) < 10000) {
    const units = Math.abs(sum) <= count ? 5 : 4;
    const multiplier = INTEGER_MULTIPLIERS[units]?.[count];
    if (multiplier !== undefined) {
      out.scale = units * 4;
      out.coefficient = BigInt(sum) * multiplier;
      return out;
    }
  }
  return finishIntegerAverage(sum, count, out);
}

function finishIntegerAverage(
  sum: number | bigint,
  count: number,
  out: { special: number; coefficient: bigint; scale: number },
): DecimalResult {
  const negative = sum < 0;
  let magnitude: number | bigint;
  if (typeof sum === "number") magnitude = Math.abs(sum);
  else {
    const unsigned = abs(sum);
    magnitude = unsigned <= 9007199254740991n ? Number(unsigned) : unsigned;
  }
  let units: number;
  if (typeof magnitude === "number" && magnitude < 10000 && count < 10000) {
    units = magnitude <= count ? 5 : 4;
  } else {
    const denominator = integerLeading(count);
    let numerator: number;
    if (typeof magnitude === "number") numerator = integerLeading(magnitude);
    else {
      const [weight, digit] = leadingDigit(magnitude, 0);
      numerator = weight * 10000 + digit;
    }
    const weight = Math.floor(numerator / 10000) - Math.floor(denominator / 10000);
    units = Math.max(0, 4 - weight + (numerator % 10000 <= denominator % 10000 ? 1 : 0));
  }
  out.scale = units * 4;
  const multiplier = INTEGER_MULTIPLIERS[units]?.[count];
  if (multiplier !== undefined) out.coefficient = BigInt(sum) * multiplier;
  else {
    let rounded =
      typeof magnitude === "number" ? safeIntegerQuotient(magnitude, count, out.scale) : null;
    if (rounded === null) {
      const scaled = BigInt(magnitude) * (INTEGER_SCALES[units] ?? 10n ** BigInt(out.scale));
      rounded = (scaled + BigInt(Math.floor(count / 2))) / BigInt(count);
    }
    out.coefficient = negative ? -rounded : rounded;
  }
  return out;
}

/**
 * Integer AVG for rows [from, from + rows) as a NUMERIC vector: row k's mean is its exact sum
 * (`exact` when given, else the safe integer in `sums`) over `counts`, in 128-bit limbs with a
 * display scale each. Int64 inputs keep a mean within 2^63, and PostgreSQL's scale for it leaves
 * the coefficient well inside 128 bits. Rows whose `valid` is not 1 become zero; `validity` is
 * the caller's bitmap for them. Neighbouring rows often share a frame, so an unchanged
 * (sum, count) reuses its quotient. `limbs` / `scales` hold `rows` rows: the vector keeps them.
 */
export function integerAverages(
  type: PhysicalType,
  sums: Float64Array,
  exact: ((row: number) => bigint) | null,
  counts: Int32Array | Float64Array,
  valid: Uint8Array,
  validity: Uint32Array | null,
  from: number,
  rows: number,
  limbs = new Uint32Array(4 * rows),
  scales = new Uint16Array(rows),
): FlatVector {
  const mean = { special: 0, coefficient: 0n, scale: 0 };
  // Two 64-bit words a row, low first: an int8 mean at this scale is far inside 128 bits.
  const words = new BigInt64Array(limbs.buffer, limbs.byteOffset, 2 * rows);
  let sum: number | bigint = 0;
  let count = 0;
  /** The output row that already holds `mean`, or -1. */
  let same = -1;
  for (let k = 0; k < rows; k++) {
    const row = from + k;
    if (valid[row] !== 1) {
      scales[k] = 0;
      words[2 * k] = 0n;
      words[2 * k + 1] = 0n;
      continue;
    }
    const total = exact === null ? (sums[row] ?? 0) : exact(row);
    const divisor = counts[row] ?? 0;
    if (same < 0 || total !== sum || divisor !== count) {
      sum = total;
      count = divisor;
      integerAverage(sum, count, mean);
      words[2 * k] = mean.coefficient;
      words[2 * k + 1] = mean.coefficient >> 64n;
      same = k;
    } else {
      words[2 * k] = words[2 * same] ?? 0n;
      words[2 * k + 1] = words[2 * same + 1] ?? 0n;
    }
    scales[k] = mean.scale;
  }
  return {
    form: "flat",
    type,
    length: rows,
    validity,
    data: {
      layout: "decimal",
      scale: null,
      scales,
      coefficients: { repr: "int128", limbs },
      specials: null,
    },
  };
}

const POWERS = Array.from({ length: 7 }, (_, i) => 10 ** i);
const LIMB = 0x1_0000_0000;

/** A natural number below 2^128 as 32-bit words, low first, each in a number. */
const words = new Float64Array(4);
function splitWords(value: number): void {
  const high = Math.floor(value / LIMB);
  words[0] = value - high * LIMB;
  words[1] = high;
  words[2] = 0;
  words[3] = 0;
}
/** Times `factor`, at most 10^6, plus `add`, below it: every step stays a safe integer. */
function extendWords(factor: number, add: number): void {
  let carry = add;
  for (let i = 0; i < 4; i++) {
    const part = (words[i] ?? 0) * factor + carry;
    carry = Math.floor(part / LIMB);
    words[i] = part - carry * LIMB;
  }
}
/** Two's complement: the words above the lowest that is not zero are only inverted. */
function negateWords(): void {
  let carry = 1;
  for (let i = 0; i < 4; i++) {
    const part = LIMB - 1 - (words[i] ?? 0) + carry;
    carry = part >= LIMB ? 1 : 0;
    words[i] = part - carry * LIMB;
  }
}

/** `divisionScale` of the mean of `count` values whose sum is `magnitude`·10^−scale. */
function meanScale(magnitude: number, scale: number, count: number): number {
  let weight = 0,
    first = magnitude;
  if (magnitude > 0) {
    // PostgreSQL's digits start at the decimal point, so the last one may have fewer places.
    const last = ((scale + 3) % 4) + 1;
    weight = -Math.ceil(scale / 4);
    if (scale > 0) {
      const unit = 10 ** last;
      if (magnitude < unit) first = magnitude * 10 ** (4 - last);
      else {
        first = Math.floor(magnitude / unit);
        weight++;
      }
    }
    while (first >= 10000) {
      first = Math.floor(first / 10000);
      weight++;
    }
  }
  const divisor = integerLeading(count);
  const qweight = weight - Math.floor(divisor / 10000) - (first <= divisor % 10000 ? 1 : 0);
  return Math.min(
    Math.max(NUMERIC_MIN_SIG_DIGITS - 4 * qweight, scale, 0),
    NUMERIC_MAX_DISPLAY_SCALE,
  );
}

/**
 * NUMERIC AVG for rows [from, from + rows), as `numericDivide` gives it: row k's mean is the safe
 * integer `sums[from + k]`·10^−scale over its count, below 2^31. The quotient is found by long
 * division, six digits at a time, in numbers: a mean has 16 digits or more, too many for one
 * number, and a bigint for each step of each row costs far more than the division. It has at most
 * 28 digits, so 128 bits hold it. The other arguments are those of `integerAverages`.
 */
export function decimalAverages(
  type: PhysicalType,
  sums: Float64Array,
  scale: number,
  counts: Int32Array | Float64Array,
  valid: Uint8Array,
  validity: Uint32Array | null,
  from: number,
  rows: number,
  limbs = new Uint32Array(4 * rows),
  scales = new Uint16Array(rows),
): FlatVector {
  for (let k = 0; k < rows; k++) {
    const row = from + k,
      at = 4 * k;
    if (valid[row] !== 1) {
      scales[k] = 0;
      limbs.fill(0, at, at + 4);
      continue;
    }
    const sum = sums[row] ?? 0,
      count = counts[row] ?? 1,
      magnitude = Math.abs(sum),
      digits = meanScale(magnitude, scale, count);
    let rest = magnitude % count,
      head = (magnitude - rest) / count,
      split = false,
      left = digits - scale,
      rounded = false;
    while (!rounded) {
      let factor = 1,
        add = 0;
      if (left > 0) {
        const places = Math.min(left, 6);
        left -= places;
        factor = POWERS[places] ?? 1;
        const expanded = rest * factor;
        rest = expanded % count;
        add = (expanded - rest) / count;
      } else {
        // Half away from zero.
        rounded = true;
        if (2 * rest >= count) add = 1;
      }
      const next = head * factor + add;
      if (!split && Number.isSafeInteger(next)) head = next;
      else {
        if (!split) splitWords(head);
        split = true;
        extendWords(factor, add);
      }
    }
    if (!split) splitWords(head);
    if (sum < 0) negateWords();
    limbs.set(words, at);
    scales[k] = digits;
  }
  return {
    form: "flat",
    type,
    length: rows,
    validity,
    data: {
      layout: "decimal",
      scale: null,
      scales,
      coefficients: { repr: "int128", limbs },
      specials: null,
    },
  };
}

/**
 * NUMERIC variance or deviation as PostgreSQL's numeric_stddev_internal computes it: with
 * S = N·sum(x²) − sum(x)², S / (N·N) for the population form and S / (N·(N − 1)) for the sample
 * form, at `select_div_scale`'s scale, which the deviation's square root keeps. S ≤ 0 is `0`
 * with no fraction digits, and a NaN or infinite value among the inputs makes the result NaN.
 * The caller answers NULL for too few values: N ≥ 1, and N ≥ 2 for the sample form.
 */
export function numericVariance(
  fn: VarianceFn,
  n: bigint,
  sum: DecimalResult,
  squares: DecimalResult,
): DecimalResult {
  if (sum.special !== 0 || squares.special !== 0) return result(NAN);
  const scale = Math.max(2 * sum.scale, squares.scale);
  const spread =
    n * squares.coefficient * 10n ** BigInt(scale - squares.scale) -
    sum.coefficient * sum.coefficient * 10n ** BigInt(scale - 2 * sum.scale);
  if (spread <= 0n) return result(0);
  const divisor = n * (fn === "var_samp" || fn === "stddev_samp" ? n - 1n : n);
  const rscale = divisionScale(spread, scale, divisor, 0);
  const variance = divideRounded(spread, scale, divisor, 0, rscale);
  if (fn === "var_pop" || fn === "var_samp") return result(0, variance, rscale);
  // One digit past the scale decides the rounding, as sqrt_var's does.
  const root = bigISqrt(variance * 10n ** BigInt(rscale + 2));
  return result(0, (root + 5n) / 10n, rscale);
}

/** `x % y` over (special, coefficient, scale) triples. */
export function numericModulo(
  xs: number,
  c1: bigint,
  s1: number,
  ys: number,
  c2: bigint,
  s2: number,
): DecimalResult {
  if (xs === NAN || ys === NAN) return result(NAN);
  if (xs !== 0) {
    if (ys === 0 && c2 === 0n) throw new DivisionByZeroError();
    return result(NAN);
  }
  if (ys !== 0) return result(0, c1, s1); // x % ±∞ = x
  if (c2 === 0n) throw new DivisionByZeroError();
  const scale = Math.max(s1, s2);
  const a1 = c1 * 10n ** BigInt(scale - s1);
  const a2 = c2 * 10n ** BigInt(scale - s2);
  return result(0, a1 - (a1 / a2) * a2, scale);
}
