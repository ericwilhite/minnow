/**
 * Mathematical scalar kernels matching PostgreSQL's semantics and SQLSTATEs:
 * - abs (int2, int4, int8, float4, float8, numeric)
 * - sign, floor, ceil (float8, numeric)
 * - round, trunc (float8; numeric 1-arg and 2-arg live in round.ts)
 * - sqrt, exp, ln, log (1-arg & 2-arg), log10, power (float8, numeric)
 * - pi, cbrt, div, width_bucket, degrees, radians, sin, cos, tan, asin, acos, atan, atan2
 * - gcd, lcm (int4, int8, numeric)
 */
import type { PhysicalType } from "../../types.js";
import {
  INT16_MIN,
  INT32_MAX,
  INT32_MIN,
  INT64_MAX,
  INT64_MIN,
  decimalToFloat,
  roundDecimalCoefficient,
} from "../../types.js";
import { MAX_SAFE } from "../../vector/int64.js";
import type { Batch, FlatVector, Int64Values, Selection, Vector } from "../../vector/vector.js";
import { bigintBytes } from "../../memory/governor.js";
import { DivisionByZeroError, ExecutionError, NumericOutOfRangeError } from "../errors.js";
import {
  NUMERIC_MAX_INTEGER_DIGITS,
  bigAt,
  checkNumericRange,
  coefficientAt,
  scaleAt,
  specialAt,
  type DecimalData,
} from "./numeric.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const SAFE_BIG = BigInt(MAX_SAFE);
const NUMERIC_MAX_SCALE = 16383;
const NUMERIC_MIN_SIG_DIGITS = 16;
const SCRATCH_BYTES = 256 * 1024;
const LN10 = Math.LN10;

/** Round half to even (C's rint, PostgreSQL's float8 round). */
function rint(x: number): number {
  const r = Math.round(x);
  return r - x === 0.5 && r % 2 !== 0 ? r - 1 : r;
}

function invalidArg(message: string, state: "2201E" | "2201F" | "2201G" | "22023"): never {
  throw new ExecutionError(message, "MINNOW_INVALID_ARGUMENT", state);
}

// --- Arbitrary-precision BigInt decimal helpers for NUMERIC transcendentals ----------------

interface DecimalResult {
  readonly coefficient: bigint;
  readonly scale: number;
  readonly special: number;
}

const DEC_NAN: DecimalResult = { coefficient: 0n, scale: 0, special: 1 };
const DEC_POS_INF: DecimalResult = { coefficient: 0n, scale: 0, special: 2 };
const DEC_NEG_INF: DecimalResult = { coefficient: 0n, scale: 0, special: 3 };

function decimalDigitCount(value: bigint): number {
  const abs = value < 0n ? -value : value;
  return abs.toString().length;
}

/** Exact integer square root floor(sqrt(n)) for n >= 0. */
function bigISqrt(n: bigint): bigint {
  if (n < 0n) invalidArg("cannot take square root of a negative number", "2201F");
  if (n < 2n) return n;
  const bits = n.toString(2).length;
  let x = 1n << BigInt((bits + 1) >> 1);
  for (;;) {
    const next = (x + n / x) >> 1n;
    if (next >= x) return x;
    x = next;
  }
}

/** Fixed-point ln(10) scaled by 10^prec (exact to < 1 ULP). */
const ln10Cache = new Map<number, bigint>();
function fixedLn10(prec: number): bigint {
  const cached = ln10Cache.get(prec);
  if (cached !== undefined) return cached;
  const work = prec + 12;
  const one = 10n ** BigInt(work);
  // ln(10) = 2 * ln(2) + ln(2.5), using atanh series:
  // ln(2) = 2 * atanh(1/3), ln(5/2) = 2 * atanh(3/7) ... better:
  // ln(10) = 10*atanh(1/19) ... or 2*ln(2) + ln(5/2):
  // ln(2) = 2*(atanh(1/7) + atanh(1/5))? Wait: (1+1/7)/(1-1/7) = 8/6 = 4/3; (1+1/5)/(1-1/5) = 6/4 = 3/2; product = 2!
  // ln(5/4) = 2*atanh(1/9) -> ln(10) = 3*ln(2) + ln(5/4)!
  const atanhRecip = (den: bigint): bigint => {
    const den2 = den * den;
    let term = one / den;
    let sum = term;
    for (let k = 3n; term !== 0n; k += 2n) {
      term /= den2;
      sum += term / k;
    }
    return sum;
  };
  const ln2 = 2n * (atanhRecip(7n) + atanhRecip(5n));
  const ln5over4 = 2n * atanhRecip(9n);
  const val = 3n * ln2 + ln5over4;
  const rounded = roundDecimalCoefficient(val, work, prec);
  if (ln10Cache.size < 32) ln10Cache.set(prec, rounded);
  return rounded;
}

/** Fixed-point ln(c * 10^(-s)) scaled by 10^prec, for c > 0. */
function fixedLn(c: bigint, s: number, prec: number): bigint {
  // Scale c * 10^(-s) into [1, 10) by adjusting power of 10:
  const digits = decimalDigitCount(c);
  const exp10 = digits - 1 - s; // c * 10^(-s) = y * 10^exp10 with y in [1, 10)
  const expGuard = Math.ceil(Math.log10(Math.abs(exp10) + 1)) + 4;
  const work = prec + Math.max(16, expGuard + 16);
  const one = 10n ** BigInt(work);
  // Represent y scaled by 10^work:
  const shift = work - (digits - 1);
  let y = shift >= 0 ? c * 10n ** BigInt(shift) : roundDecimalCoefficient(c, -shift, 0);
  // Apply sqrt m times until y is close to 1 (|y - 1| < 1e-3):
  let m = 0;
  const thresh = one + one / 1000n;
  while (y > thresh) {
    y = bigISqrt(y * one);
    m++;
  }
  // ln(y) = 2 * (t + t^3/3 + t^5/5 + ...) where t = (y - 1) / (y + 1)
  const num = (y - one) * one;
  const den = y + one;
  const t = num / den;
  const t2 = (t * t) / one;
  let term = t;
  let sum = term;
  for (let k = 3n; term !== 0n; k += 2n) {
    term = (term * t2) / one;
    sum += term / k;
  }
  const lnY = (2n * sum) << BigInt(m);
  const total = lnY + BigInt(exp10) * fixedLn10(work);
  return roundDecimalCoefficient(total, work, prec);
}

/** Fixed-point exp(x) where x = c * 10^(-s), returning value scaled by 10^prec. */
function fixedExp(c: bigint, s: number, prec: number): bigint {
  if (c === 0n) return 10n ** BigInt(prec);
  const approx = decimalToFloat(c, s);
  if (approx > NUMERIC_MAX_INTEGER_DIGITS * LN10 + 10)
    throw new NumericOutOfRangeError("value overflows numeric format");
  if (approx < -(prec + 10) * LN10) return 0n;
  // Choose working precision: extra guard digits for squaring + series (never cap below intDigits).
  const absApprox = Math.abs(approx);
  const m = absApprox > 1e-3 ? Math.max(0, Math.ceil(Math.log2(absApprox * 1000))) : 0;
  const intDigits = approx > 0 ? Math.ceil(approx / LN10) + 4 : 4;
  const work = prec + m + intDigits + 24;
  const one = 10n ** BigInt(work);
  // u = x / 2^m scaled by 10^work:
  const xScaled = work >= s ? c * 10n ** BigInt(work - s) : roundDecimalCoefficient(c, s - work, 0);
  const u = xScaled / (1n << BigInt(m));
  // exp(u) = 1 + u + u^2/2! + ...
  let term = one;
  let sum = one;
  for (let k = 1n; term !== 0n; k++) {
    term = (term * u) / (one * k);
    sum += term;
  }
  for (let i = 0; i < m; i++) sum = (sum * sum) / one;
  return roundDecimalCoefficient(sum, work, prec);
}

const NUMERIC_MAX_DISPLAY_SCALE = 1000;
const RADIANS_PER_DEGREE = 0.017453292519943295;
const PG_EXP_OVERFLOW_LN = 6000;

/** Approximate base-10 log of positive `c * 10^(-s)` without float overflow. */
function approxLog10(c: bigint, s: number): number {
  const digits = decimalDigitCount(c);
  const lead = digits <= 15 ? Number(c) : Number(c / 10n ** BigInt(digits - 15));
  const leadDigits = Math.min(digits, 15);
  return Math.log10(lead) + (digits - leadDigits - s);
}

/** PostgreSQL estimate_ln_dweight: decimal digit weight of ln(c * 10^(-s)). */
function estimateLnDweight(c: bigint, s: number): number {
  const scalePow = 10n ** BigInt(s);
  if (c * 10n >= 9n * scalePow && c * 10n <= 11n * scalePow) {
    if (c === scalePow) return 0;
    const diff = c > scalePow ? c - scalePow : scalePow - c;
    return decimalDigitCount(diff) - s - 1;
  }
  // PostgreSQL estimate_ln_dweight inspects only the first two base-10000 digits.
  const msdPos = decimalDigitCount(c) - s - 1;
  const nweight = Math.floor(msdPos / 4);
  const shift = 4 * (nweight - 1) + s;
  const top = shift >= 0 ? c / 10n ** BigInt(shift) : c * 10n ** BigInt(-shift);
  const lnVar = Math.log(Number(top) / 10000) + nweight * Math.log(10000);
  if (!Number.isFinite(lnVar) || lnVar === 0) return 0;
  return Math.trunc(Math.log10(Math.abs(lnVar)));
}

/** PostgreSQL display rscale for transcendental numeric results: clamp(max(16 - trunc(log10|res|), s1, s2), 0, 1000). */
function pgDisplayScale(estLog10Abs: number, scale1: number, scale2 = 0): number {
  const dweight = Number.isFinite(estLog10Abs) ? Math.trunc(estLog10Abs) : 0;
  const target = Math.max(NUMERIC_MIN_SIG_DIGITS - dweight, scale1, scale2);
  return Math.min(NUMERIC_MAX_DISPLAY_SCALE, Math.max(0, target));
}

/** Strips trailing fractional zeros from positive `(c, s)` without changing value. */
function stripTrailingZeros(c: bigint, s: number): readonly [bigint, number] {
  let coeff = c;
  let scale = s;
  while (scale > 0 && coeff % 10n === 0n) {
    coeff /= 10n;
    scale--;
  }
  return [coeff, scale];
}

/** Fixed-point positive integer exponentiation by squaring at `work` fractional digits. */
function fixedPowInt(c: bigint, s: number, exp: bigint, work: number): bigint {
  const one = 10n ** BigInt(work);
  let base = work >= s ? c * 10n ** BigInt(work - s) : roundDecimalCoefficient(c, s, work);
  let res = one;
  let e = exp;
  while (e > 0n) {
    if ((e & 1n) !== 0n) res = (res * base) / one;
    e >>= 1n;
    if (e > 0n) base = (base * base) / one;
  }
  return res;
}

function numericSqrt(c: bigint, s: number, special: number): DecimalResult {
  if (special === 1) return DEC_NAN;
  if (special === 2) return DEC_POS_INF;
  if (special === 3 || c < 0n) invalidArg("cannot take square root of a negative number", "2201F");
  if (c === 0n) return { coefficient: 0n, scale: Math.max(15, s), special: 0 };
  const digits = decimalDigitCount(c);
  const weight = Math.floor((digits - s - 1) / 4);
  const rscale = Math.min(NUMERIC_MAX_SCALE, Math.max(0, s, 15 - 2 * weight));
  const shift = 2 * (rscale + 1) - s;
  const scaled = shift >= 0 ? c * 10n ** BigInt(shift) : c / 10n ** BigInt(-shift);
  const root = bigISqrt(scaled);
  const rounded = (root + 5n) / 10n;
  checkNumericRange(rounded, rscale);
  return { coefficient: rounded, scale: rscale, special: 0 };
}

function numericExp(c: bigint, s: number, special: number): DecimalResult {
  if (special === 1) return DEC_NAN;
  if (special === 2) return DEC_POS_INF;
  if (special === 3) return { coefficient: 0n, scale: 0, special: 0 };
  const approx = decimalToFloat(c, s);
  if (approx >= PG_EXP_OVERFLOW_LN)
    throw new NumericOutOfRangeError("value overflows numeric format");
  const rscale = pgDisplayScale(approx / LN10, s);
  if (approx < -PG_EXP_OVERFLOW_LN) return { coefficient: 0n, scale: rscale, special: 0 };
  const val = fixedExp(c, s, rscale);
  checkNumericRange(val, rscale);
  return { coefficient: val, scale: rscale, special: 0 };
}

function numericLn(c: bigint, s: number, special: number): DecimalResult {
  if (special === 1) return DEC_NAN;
  if (special === 2) return DEC_POS_INF;
  if (special === 3 || c < 0n) invalidArg("cannot take logarithm of a negative number", "2201E");
  if (c === 0n) invalidArg("cannot take logarithm of zero", "2201E");
  const dweight = estimateLnDweight(c, s);
  const rscale = Math.min(
    NUMERIC_MAX_DISPLAY_SCALE,
    Math.max(0, NUMERIC_MIN_SIG_DIGITS - dweight, s),
  );
  const val = fixedLn(c, s, rscale);
  checkNumericRange(val, rscale);
  return { coefficient: val, scale: rscale, special: 0 };
}

function numericLog10(c: bigint, s: number, special: number): DecimalResult {
  if (special === 1) return DEC_NAN;
  if (special === 2) return DEC_POS_INF;
  if (special === 3 || c < 0n) invalidArg("cannot take logarithm of a negative number", "2201E");
  if (c === 0n) invalidArg("cannot take logarithm of zero", "2201E");
  const dweight = estimateLnDweight(c, s);
  const rscale = Math.min(
    NUMERIC_MAX_DISPLAY_SCALE,
    Math.max(0, NUMERIC_MIN_SIG_DIGITS - dweight, s),
  );
  const work = rscale + 16;
  const lnX = fixedLn(c, s, work);
  const ln10 = fixedLn10(work);
  const scaled = (lnX * 10n ** BigInt(work)) / ln10;
  const val = roundDecimalCoefficient(scaled, work, rscale);
  checkNumericRange(val, rscale);
  return { coefficient: val, scale: rscale, special: 0 };
}

function numericLogBase(
  bc: bigint,
  bs: number,
  bsp: number,
  xc: bigint,
  xs: number,
  xsp: number,
): DecimalResult {
  if (bsp === 1 || xsp === 1) return DEC_NAN;
  if (bsp === 3 || (bsp === 0 && bc < 0n))
    invalidArg("cannot take logarithm of a negative number", "2201E");
  if (bsp === 0 && bc === 0n) invalidArg("cannot take logarithm of zero", "2201E");
  if (xsp === 3 || (xsp === 0 && xc < 0n))
    invalidArg("cannot take logarithm of a negative number", "2201E");
  if (xsp === 0 && xc === 0n) invalidArg("cannot take logarithm of zero", "2201E");
  // Check base == 1
  if (bsp === 0 && bc === 10n ** BigInt(bs)) throw new DivisionByZeroError();
  if (bsp === 2 && xsp === 2) return DEC_NAN;
  if (bsp === 2) return { coefficient: 0n, scale: 0, special: 0 };
  if (xsp === 2) {
    const baseLt1 = bc < 10n ** BigInt(bs);
    return baseLt1 ? DEC_NEG_INF : DEC_POS_INF;
  }
  const sweight = estimateLnDweight(xc, xs) - estimateLnDweight(bc, bs);
  const rscale = Math.min(
    NUMERIC_MAX_DISPLAY_SCALE,
    Math.max(0, NUMERIC_MIN_SIG_DIGITS - sweight, bs, xs),
  );
  const work = rscale + 20;
  const lnX = fixedLn(xc, xs, work);
  const lnB = fixedLn(bc, bs, work);
  if (lnB === 0n) throw new DivisionByZeroError();
  // Exact division with rounding:
  const q = (lnX * 10n ** BigInt(work + 2)) / lnB;
  const val = roundDecimalCoefficient(q, work + 2, rscale);
  checkNumericRange(val, rscale);
  return { coefficient: val, scale: rscale, special: 0 };
}

function numericIsInteger(c: bigint, s: number): boolean {
  if (s === 0) return true;
  return c % 10n ** BigInt(s) === 0n;
}

function numericPower(
  ac: bigint,
  as: number,
  asp: number,
  bc: bigint,
  bs: number,
  bsp: number,
): DecimalResult {
  // Special cases matching PostgreSQL numeric_power:
  if (asp === 1 || bsp === 1) {
    // PG: 1 ^ NaN = 1, NaN ^ 0 = 1
    if (asp === 0 && ac === 10n ** BigInt(as)) return { coefficient: 1n, scale: 0, special: 0 };
    if (bsp === 0 && bc === 0n) return { coefficient: 1n, scale: 0, special: 0 };
    return DEC_NAN;
  }
  if (bsp === 0 && bc === 0n) {
    if (asp !== 0) return { coefficient: 1n, scale: 0, special: 0 };
    return {
      coefficient: 10n ** BigInt(NUMERIC_MIN_SIG_DIGITS),
      scale: NUMERIC_MIN_SIG_DIGITS,
      special: 0,
    };
  }
  if (asp === 0 && ac === 0n) {
    if (bsp === 3 || (bsp === 0 && bc < 0n))
      invalidArg("zero raised to a negative power is undefined", "2201F");
    return {
      coefficient: 0n,
      scale: bsp === 2 ? 0 : NUMERIC_MIN_SIG_DIGITS,
      special: 0,
    };
  }
  if (asp === 0 && ac === 10n ** BigInt(as)) {
    if (bsp !== 0) return { coefficient: 1n, scale: 0, special: 0 };
    const rscale = Math.min(NUMERIC_MAX_DISPLAY_SCALE, Math.max(NUMERIC_MIN_SIG_DIGITS, as, bs));
    return { coefficient: 10n ** BigInt(rscale), scale: rscale, special: 0 };
  }
  // Infinite operands (POSIX / PostgreSQL numeric_power rules):
  if (asp !== 0 || bsp !== 0) {
    if (bsp === 2 || bsp === 3) {
      if (asp === 2 || asp === 3) {
        return bsp === 2 ? DEC_POS_INF : { coefficient: 0n, scale: 0, special: 0 };
      }
      const absA = ac < 0n ? -ac : ac;
      const one = 10n ** BigInt(as);
      if (absA === one) return { coefficient: 1n, scale: 0, special: 0 };
      const gt1 = absA > one;
      return (bsp === 2 ? gt1 : !gt1) ? DEC_POS_INF : { coefficient: 0n, scale: 0, special: 0 };
    }
    if (asp === 2) {
      return bc > 0n ? DEC_POS_INF : { coefficient: 0n, scale: 0, special: 0 };
    }
    // asp === 3 (-Infinity) with finite non-zero exponent:
    if (!numericIsInteger(bc, bs))
      invalidArg(
        "a negative number raised to a non-integer power yields a complex result",
        "2201F",
      );
    if (bc < 0n) return { coefficient: 0n, scale: 0, special: 0 };
    const intExp = bc / 10n ** BigInt(bs);
    return (intExp & 1n) !== 0n ? DEC_NEG_INF : DEC_POS_INF;
  }
  let negative = false;
  let absA = ac;
  const isIntExp = numericIsInteger(bc, bs);
  if (ac < 0n) {
    if (!isIntExp)
      invalidArg(
        "a negative number raised to a non-integer power yields a complex result",
        "2201F",
      );
    const intExp = bc / 10n ** BigInt(bs);
    negative = (intExp & 1n) !== 0n;
    absA = -ac;
  }
  const bFloat = decimalToFloat(bc, bs);
  const estLog10 = bFloat * approxLog10(absA, as);
  const estLn = estLog10 * LN10;
  if (estLog10 > NUMERIC_MAX_INTEGER_DIGITS + 1)
    throw new NumericOutOfRangeError("value overflows numeric format");
  const rscale = pgDisplayScale(estLog10, as, bs);
  // Fast integer exponentiation by squaring (matches PG power_var_int — O(log exp), no 6000 ln cap):
  if (isIntExp) {
    const intExp = bc / 10n ** BigInt(bs);
    if (intExp === 0n) {
      return { coefficient: 10n ** BigInt(rscale), scale: rscale, special: 0 };
    }
    const [effA, effS] = stripTrailingZeros(absA, as);
    const absExp = intExp < 0n ? -intExp : intExp;
    // Fast underflow to 0 when result is far below display scale:
    if (estLog10 < -(rscale + 2)) return { coefficient: 0n, scale: rscale, special: 0 };
    if (intExp > 0n && effS === 0) {
      let base = effA;
      let exp = absExp;
      let res = 1n;
      while (exp > 0n) {
        if ((exp & 1n) !== 0n) res *= base;
        exp >>= 1n;
        if (exp > 0n) base *= base;
      }
      let coeff = rscale > 0 ? res * 10n ** BigInt(rscale) : res;
      if (negative) coeff = -coeff;
      checkNumericRange(coeff, rscale);
      return { coefficient: coeff, scale: rscale, special: 0 };
    }
    if (intExp >= -2_147_483_648n && intExp <= 2_147_483_647n) {
      // Size working fractional precision by result weight so large outputs keep full accuracy
      // across squaring/multiplication (matches PostgreSQL power_var_int).
      const resIntDigits = Math.max(0, Math.ceil(estLog10));
      const work = rscale + resIntDigits + Math.ceil(Math.log10(Number(absExp) + 2)) + 24;
      let raw: bigint;
      if (intExp > 0n) {
        raw = fixedPowInt(effA, effS, absExp, work);
      } else {
        // Compute (1 / a)^absExp directly at `work` fractional digits so |a| < 1 never underflows
        // the denominator and |a| > 1 retains full precision.
        const num = 10n ** BigInt(work + effS);
        const recip = (2n * num + effA) / (2n * effA);
        raw = fixedPowInt(recip, work, absExp, work);
      }
      let coeff = roundDecimalCoefficient(raw, work, rscale);
      if (negative) coeff = -coeff;
      checkNumericRange(coeff, rscale);
      return { coefficient: coeff, scale: rscale, special: 0 };
    }
  }
  // Non-integer exponent uses ln/exp with PostgreSQL's 6000 natural-log overflow guard:
  if (estLn >= PG_EXP_OVERFLOW_LN)
    throw new NumericOutOfRangeError("value overflows numeric format");
  if (estLn < -PG_EXP_OVERFLOW_LN) return { coefficient: 0n, scale: rscale, special: 0 };
  // Account for result integer digits and exponent magnitude so exp(b * ln(a)) retains full accuracy.
  const resIntDigits = estLog10 > 0 ? Math.ceil(estLog10) + 2 : 0;
  const expIntDigits = Math.max(0, decimalDigitCount(bc < 0n ? -bc : bc) - bs);
  const work = rscale + resIntDigits + expIntDigits + 24;
  const lnA = fixedLn(absA, as, work);
  const bScaled =
    work >= bs ? bc * 10n ** BigInt(work - bs) : roundDecimalCoefficient(bc, bs - work, 0);
  const prod = (lnA * bScaled) / 10n ** BigInt(work);
  let val = fixedExp(prod, work, rscale);
  if (negative) val = -val;
  checkNumericRange(val, rscale);
  return { coefficient: val, scale: rscale, special: 0 };
}

function bigGcd(a: bigint, b: bigint): bigint {
  let x = a < 0n ? -a : a;
  let y = b < 0n ? -b : b;
  while (y !== 0n) {
    const t = x % y;
    x = y;
    y = t;
  }
  return x;
}

// --- Float64 math helpers (PostgreSQL float.c) -------------------------------------------

function evalFloatUnary(fn: string, x: number): number {
  switch (fn) {
    case "abs":
      return Math.abs(x);
    case "sign":
      if (x !== x) return NaN;
      return x > 0 ? 1 : x < 0 ? -1 : 0;
    case "floor":
      return Math.floor(x);
    case "ceil":
      return Math.ceil(x);
    case "round":
      return rint(x);
    case "trunc":
      return Math.trunc(x);
    case "sqrt":
      if (x < 0) invalidArg("cannot take square root of a negative number", "2201F");
      return Math.sqrt(x);
    case "cbrt":
      return Math.cbrt(x);
    case "exp": {
      if (x !== x) return NaN;
      if (x === Infinity) return Infinity;
      if (x === -Infinity) return 0;
      const r = Math.exp(x);
      if (!Number.isFinite(r)) throw new NumericOutOfRangeError("value out of range: overflow");
      if (r === 0) throw new NumericOutOfRangeError("value out of range: underflow");
      return r;
    }
    case "ln":
      if (x !== x) return NaN;
      if (x === 0) invalidArg("cannot take logarithm of zero", "2201E");
      if (x < 0) invalidArg("cannot take logarithm of a negative number", "2201E");
      return Math.log(x);
    case "log":
    case "log10":
      if (x !== x) return NaN;
      if (x === 0) invalidArg("cannot take logarithm of zero", "2201E");
      if (x < 0) invalidArg("cannot take logarithm of a negative number", "2201E");
      return Math.log10(x);
    case "degrees": {
      const r = x / RADIANS_PER_DEGREE;
      if (Number.isFinite(x)) {
        if (!Number.isFinite(r)) throw new NumericOutOfRangeError("value out of range: overflow");
        if (r === 0 && x !== 0) throw new NumericOutOfRangeError("value out of range: underflow");
      }
      return r;
    }
    case "radians": {
      const r = x * RADIANS_PER_DEGREE;
      if (Number.isFinite(x)) {
        if (!Number.isFinite(r)) throw new NumericOutOfRangeError("value out of range: overflow");
        if (r === 0 && x !== 0) throw new NumericOutOfRangeError("value out of range: underflow");
      }
      return r;
    }
    case "sin":
      if (x === Infinity || x === -Infinity)
        throw new NumericOutOfRangeError("input is out of range");
      return Math.sin(x);
    case "cos":
      if (x === Infinity || x === -Infinity)
        throw new NumericOutOfRangeError("input is out of range");
      return Math.cos(x);
    case "tan":
      if (x === Infinity || x === -Infinity)
        throw new NumericOutOfRangeError("input is out of range");
      return Math.tan(x);
    case "asin":
      if (x !== x) return NaN;
      if (x < -1 || x > 1) throw new NumericOutOfRangeError("input is out of range");
      return Math.asin(x);
    case "acos":
      if (x !== x) return NaN;
      if (x < -1 || x > 1) throw new NumericOutOfRangeError("input is out of range");
      return Math.acos(x);
    case "atan":
      return Math.atan(x);
    default:
      throw new TypeError(`Unknown unary float math function ${fn}`);
  }
}

function evalFloatBinary(fn: string, x: number, y: number): number {
  if (fn === "atan2") return Math.atan2(x, y);
  // power(float8, float8) — PostgreSQL dpow:
  if (x === 1 || y === 0) return 1;
  if (x !== x || y !== y) return NaN;
  if (x === -1 && !Number.isFinite(y)) return 1;
  if (x === 0 && y < 0) invalidArg("zero raised to a negative power is undefined", "2201F");
  if (x < 0 && Number.isFinite(y) && Math.trunc(y) !== y)
    invalidArg("a negative number raised to a non-integer power yields a complex result", "2201F");
  const r = Math.pow(x, y);
  if (Number.isFinite(x) && Number.isFinite(y)) {
    if (!Number.isFinite(r)) throw new NumericOutOfRangeError("value out of range: overflow");
    if (r === 0 && x !== 0) throw new NumericOutOfRangeError("value out of range: underflow");
  }
  return r;
}

// --- Kernels ------------------------------------------------------------------------------

class PiNode implements Compiled {
  readonly #out: FlatVector;
  constructor(
    readonly type: PhysicalType,
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    (this.#out.data as { values: Float64Array }).values.fill(Math.PI);
  }
  evaluate(batch: Batch): Vector {
    this.#out.length = batch.length;
    this.#out.validity = null;
    return this.#out;
  }
}

class IntAbsNode implements Compiled {
  readonly #out: FlatVector;
  readonly #wide: FlatVector | null;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
    if (type.kind === "int64") {
      arena.take(8 * arena.capacity);
      this.#wide = {
        form: "flat",
        type,
        length: 0,
        validity: null,
        data: {
          layout: "int64",
          values: { repr: "int64", values: new BigInt64Array(arena.capacity) },
        },
      };
    } else this.#wide = null;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const input = this.input.evaluate(batch, rows);
    const data = flatOf(input).data;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    if (this.type.kind === "int32" && data.layout === "i32") {
      const out = (this.#out.data as { values: Int32Array }).values;
      const min = this.type.bits === 16 ? INT16_MIN : INT32_MIN;
      const msg = this.type.bits === 16 ? "smallint out of range" : "integer out of range";
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        if (!isValidSlot(input, row)) continue;
        const v = data.values[slotIndex(input, row)] ?? 0;
        if (v === min) throw new NumericOutOfRangeError(msg);
        out[row] = v < 0 ? -v : v;
        this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
      }
      this.#out.length = batch.length;
      this.#out.validity = this.#validity;
      return this.#out;
    }
    if (this.type.kind === "int64" && data.layout === "int64" && this.#wide !== null) {
      const safe = ((this.#out.data as { values: Int64Values }).values as { values: Float64Array })
        .values;
      const wide = (
        (this.#wide.data as { values: Int64Values }).values as {
          values: BigInt64Array;
        }
      ).values;
      let useWide = false;
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        if (!isValidSlot(input, row)) continue;
        const v = bigAt(data.values, slotIndex(input, row));
        if (v === INT64_MIN) throw new NumericOutOfRangeError("bigint out of range");
        const abs = v < 0n ? -v : v;
        if (abs <= SAFE_BIG) {
          safe[row] = Number(abs);
          wide[row] = abs;
        } else {
          useWide = true;
          wide[row] = abs;
        }
        this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
      }
      const res = useWide ? this.#wide : this.#out;
      res.length = batch.length;
      res.validity = this.#validity;
      return res;
    }
    throw new TypeError("Invalid int abs layout");
  }
}

class FloatMathNode implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  constructor(
    readonly fn: string,
    readonly type: PhysicalType,
    readonly args: readonly Compiled[],
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const a = this.args[0]?.evaluate(batch, rows);
    const b = this.args[1]?.evaluate(batch, rows);
    if (a === undefined) throw new TypeError("Missing math operand");
    const ad = flatOf(a).data;
    const bd = b === undefined ? null : flatOf(b).data;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    const out = (this.#out.data as { values: Float64Array | Float32Array }).values;
    const real = this.type.kind === "float32";
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(a, row) || (b !== undefined && !isValidSlot(b, row))) continue;
      const av = (ad as { values: Float64Array | Float32Array }).values[slotIndex(a, row)] ?? 0;
      const result =
        b !== undefined && bd !== null
          ? evalFloatBinary(
              this.fn,
              av,
              (bd as { values: Float64Array | Float32Array }).values[slotIndex(b, row)] ?? 0,
            )
          : evalFloatUnary(this.fn, av);
      out[row] = real ? Math.fround(result) : result;
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = this.#validity;
    return this.#out;
  }
}

class NumericMathNode implements Compiled {
  readonly #safe: Float64Array;
  readonly #wide: bigint[];
  readonly #wideSlots: Uint8Array;
  readonly #scales: Uint16Array;
  readonly #specials: Uint8Array;
  readonly #validity: Uint32Array;
  readonly #outputs: readonly FlatVector[];
  #retained = 0;
  #wideDirty = false;
  constructor(
    readonly fn: string,
    readonly type: PhysicalType,
    readonly args: readonly Compiled[],
    readonly arena: OutputArena,
  ) {
    const n = arena.capacity;
    arena.take(SCRATCH_BYTES + n * (8 + 32 + 1 + 2 + 1));
    this.#safe = new Float64Array(n);
    this.#wide = new Array<bigint>(n).fill(0n);
    this.#wideSlots = new Uint8Array(n);
    this.#scales = new Uint16Array(n);
    this.#specials = new Uint8Array(n);
    this.#validity = arena.validity();
    this.#outputs = [
      { repr: "safe", values: this.#safe } as const,
      { repr: "wide", values: this.#wide } as const,
    ].map((coefficients): FlatVector => ({
      form: "flat",
      type,
      length: 0,
      validity: this.#validity,
      data: {
        layout: "decimal",
        scale: null,
        scales: this.#scales,
        coefficients,
        specials: this.#specials,
      },
    }));
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const a = this.args[0]?.evaluate(batch, rows);
    const b = this.args[1]?.evaluate(batch, rows);
    if (a === undefined) throw new TypeError("Missing numeric math operand");
    const ad = flatOf(a).data as DecimalData;
    const bd = b === undefined ? null : (flatOf(b).data as DecimalData);
    if (this.#wideDirty) {
      this.#wide.fill(0n);
      this.#wideSlots.fill(0);
      this.#wideDirty = false;
    }
    if (this.#retained > 0) this.arena.give(this.#retained);
    this.#retained = 0;
    this.#validity.fill(0);
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    let anyWide = false;
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      this.#safe[row] = 0;
      this.#scales[row] = 0;
      this.#specials[row] = 0;
      if (!isValidSlot(a, row) || (b !== undefined && !isValidSlot(b, row))) continue;
      const ai = slotIndex(a, row);
      const asp = specialAt(ad, ai);
      const as = asp === 0 ? scaleAt(ad, ai) : 0;
      const ac = asp === 0 ? coefficientAt(ad, ai) : 0n;
      let res: DecimalResult;
      if (b !== undefined && bd !== null) {
        const bi = slotIndex(b, row);
        const bsp = specialAt(bd, bi);
        const bs = bsp === 0 ? scaleAt(bd, bi) : 0;
        const bc = bsp === 0 ? coefficientAt(bd, bi) : 0n;
        res = this.#evalBinary(ac, as, asp, bc, bs, bsp);
      } else {
        res = this.#evalUnary(ac, as, asp);
      }
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
      if (res.special !== 0) {
        this.#specials[row] = res.special;
        continue;
      }
      this.#scales[row] = res.scale;
      if (res.coefficient >= -SAFE_BIG && res.coefficient <= SAFE_BIG) {
        this.#safe[row] = Number(res.coefficient);
      } else {
        const bytes = bigintBytes(res.coefficient);
        this.arena.take(bytes);
        this.#retained += bytes;
        this.#wide[row] = res.coefficient;
        this.#wideSlots[row] = 1;
        anyWide = true;
      }
    }
    if (anyWide) {
      this.#wideDirty = true;
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        if (
          this.#wideSlots[row] === 0 &&
          ((this.#validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0
        )
          this.#wide[row] = BigInt(this.#safe[row] ?? 0);
      }
    }
    const out = this.#outputs[anyWide ? 1 : 0];
    if (out === undefined) throw new TypeError("Missing numeric math output tier");
    out.length = batch.length;
    out.validity = this.#validity;
    return out;
  }
  #evalUnary(c: bigint, s: number, sp: number): DecimalResult {
    switch (this.fn) {
      case "abs":
        if (sp === 3) return DEC_POS_INF;
        if (sp !== 0) return { coefficient: 0n, scale: 0, special: sp };
        return { coefficient: c < 0n ? -c : c, scale: s, special: 0 };
      case "sign":
        if (sp === 1) return DEC_NAN;
        if (sp === 2) return { coefficient: 1n, scale: 0, special: 0 };
        if (sp === 3) return { coefficient: -1n, scale: 0, special: 0 };
        return { coefficient: c > 0n ? 1n : c < 0n ? -1n : 0n, scale: 0, special: 0 };
      case "floor":
      case "ceil": {
        if (sp !== 0) return { coefficient: 0n, scale: 0, special: sp };
        if (s === 0) return { coefficient: c, scale: 0, special: 0 };
        const d = 10n ** BigInt(s);
        const q = c / d;
        const r = c % d;
        const out = this.fn === "floor" ? (r < 0n ? q - 1n : q) : r > 0n ? q + 1n : q;
        checkNumericRange(out, 0);
        return { coefficient: out, scale: 0, special: 0 };
      }
      case "sqrt":
        return numericSqrt(c, s, sp);
      case "exp":
        return numericExp(c, s, sp);
      case "ln":
        return numericLn(c, s, sp);
      case "log":
      case "log10":
        return numericLog10(c, s, sp);
      default:
        throw new TypeError(`Unknown unary numeric math function ${this.fn}`);
    }
  }
  #evalBinary(
    ac: bigint,
    as: number,
    asp: number,
    bc: bigint,
    bs: number,
    bsp: number,
  ): DecimalResult {
    switch (this.fn) {
      case "log":
        return numericLogBase(ac, as, asp, bc, bs, bsp);
      case "power":
        return numericPower(ac, as, asp, bc, bs, bsp);
      case "int_div": {
        if (asp === 1 || bsp === 1) return DEC_NAN;
        if (bsp === 0 && bc === 0n) throw new DivisionByZeroError();
        if (asp !== 0 && bsp !== 0) return DEC_NAN;
        if (bsp !== 0) return { coefficient: 0n, scale: 0, special: 0 };
        if (asp !== 0) {
          const sameSign = (asp === 2) === bc > 0n;
          return sameSign ? DEC_POS_INF : DEC_NEG_INF;
        }
        const scale = Math.max(as, bs);
        const num = as < scale ? ac * 10n ** BigInt(scale - as) : ac;
        const den = bs < scale ? bc * 10n ** BigInt(scale - bs) : bc;
        const q = num / den;
        checkNumericRange(q, 0);
        return { coefficient: q, scale: 0, special: 0 };
      }
      case "gcd":
      case "lcm": {
        if (asp === 1 || bsp === 1) return DEC_NAN;
        if (asp !== 0 || bsp !== 0) invalidArg(`cannot compute ${this.fn} of infinity`, "22023");
        const scale = Math.max(as, bs);
        const a = as < scale ? ac * 10n ** BigInt(scale - as) : ac;
        const b = bs < scale ? bc * 10n ** BigInt(scale - bs) : bc;
        const g = bigGcd(a, b);
        if (this.fn === "gcd") {
          checkNumericRange(g, scale);
          return { coefficient: g, scale, special: 0 };
        }
        if (g === 0n) return { coefficient: 0n, scale, special: 0 };
        const absA = a < 0n ? -a : a;
        const absB = b < 0n ? -b : b;
        const l = (absA / g) * absB;
        checkNumericRange(l, 2 * scale);
        return { coefficient: l, scale: 2 * scale, special: 0 };
      }
      default:
        throw new TypeError(`Unknown binary numeric math function ${this.fn}`);
    }
  }
}

class IntGcdLcmNode implements Compiled {
  readonly #out: FlatVector;
  readonly #wide: FlatVector | null;
  readonly #validity: Uint32Array;
  constructor(
    readonly fn: "gcd" | "lcm",
    readonly type: PhysicalType,
    readonly left: Compiled,
    readonly right: Compiled,
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
    if (type.kind === "int64") {
      arena.take(8 * arena.capacity);
      this.#wide = {
        form: "flat",
        type,
        length: 0,
        validity: null,
        data: {
          layout: "int64",
          values: { repr: "int64", values: new BigInt64Array(arena.capacity) },
        },
      };
    } else this.#wide = null;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const l = this.left.evaluate(batch, rows);
    const r = this.right.evaluate(batch, rows);
    const ld = flatOf(l).data;
    const rd = flatOf(r).data;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    const is64 = this.type.kind === "int64";
    const max = is64 ? INT64_MAX : BigInt(INT32_MAX);
    const msg = is64 ? "bigint out of range" : "integer out of range";
    let useWide = false;
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(l, row) || !isValidSlot(r, row)) continue;
      const a =
        ld.layout === "int64"
          ? bigAt(ld.values, slotIndex(l, row))
          : BigInt((ld as { values: Int32Array }).values[slotIndex(l, row)] ?? 0);
      const b =
        rd.layout === "int64"
          ? bigAt(rd.values, slotIndex(r, row))
          : BigInt((rd as { values: Int32Array }).values[slotIndex(r, row)] ?? 0);
      const g = bigGcd(a, b);
      const res =
        this.fn === "gcd" ? g : g === 0n ? 0n : ((a < 0n ? -a : a) / g) * (b < 0n ? -b : b);
      if (res > max) throw new NumericOutOfRangeError(msg);
      if (is64 && this.#wide !== null) {
        const safe = (
          (this.#out.data as { values: Int64Values }).values as { values: Float64Array }
        ).values;
        const wide = (
          (this.#wide.data as { values: Int64Values }).values as { values: BigInt64Array }
        ).values;
        if (res <= SAFE_BIG) {
          safe[row] = Number(res);
          wide[row] = res;
        } else {
          useWide = true;
          wide[row] = res;
        }
      } else {
        (this.#out.data as { values: Int32Array }).values[row] = Number(res);
      }
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    const out = is64 && useWide && this.#wide !== null ? this.#wide : this.#out;
    out.length = batch.length;
    out.validity = this.#validity;
    return out;
  }
}

class WidthBucketNode implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly args: readonly Compiled[],
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const [opC, lowC, highC, cntC] = this.args;
    if (!opC || !lowC || !highC || !cntC) throw new TypeError("WIDTH_BUCKET takes four arguments");
    const opV = opC.evaluate(batch, rows);
    const lowV = lowC.evaluate(batch, rows);
    const highV = highC.evaluate(batch, rows);
    const cntV = cntC.evaluate(batch, rows);
    const opD = flatOf(opV).data;
    const lowD = flatOf(lowV).data;
    const highD = flatOf(highV).data;
    const cntD = flatOf(cntV).data as { values: Int32Array };
    const out = (this.#out.data as { values: Int32Array }).values;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    const isDecimal = opD.layout === "decimal";
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (
        !isValidSlot(opV, row) ||
        !isValidSlot(lowV, row) ||
        !isValidSlot(highV, row) ||
        !isValidSlot(cntV, row)
      )
        continue;
      const buckets = cntD.values[slotIndex(cntV, row)] ?? 0;
      if (buckets <= 0) invalidArg("count must be greater than zero", "2201G");
      let op: number, low: number, high: number;
      if (isDecimal) {
        const readDec = (d: DecimalData, idx: number): number => {
          const sp = specialAt(d, idx);
          if (sp === 1) return NaN;
          if (sp === 2) return Infinity;
          if (sp === 3) return -Infinity;
          return decimalToFloat(coefficientAt(d, idx), scaleAt(d, idx));
        };
        op = readDec(opD, slotIndex(opV, row));
        low = readDec(lowD as DecimalData, slotIndex(lowV, row));
        high = readDec(highD as DecimalData, slotIndex(highV, row));
      } else {
        op = (opD as { values: Float64Array }).values[slotIndex(opV, row)] ?? 0;
        low = (lowD as { values: Float64Array }).values[slotIndex(lowV, row)] ?? 0;
        high = (highD as { values: Float64Array }).values[slotIndex(highV, row)] ?? 0;
      }
      if (Number.isNaN(low) || Number.isNaN(high))
        invalidArg("lower and upper bounds cannot be NaN", "2201G");
      if (!Number.isFinite(low) || !Number.isFinite(high))
        invalidArg("lower and upper bounds must be finite", "2201G");
      if (low === high) invalidArg("lower bound cannot equal upper bound", "2201G");
      let bucket: number;
      if (Number.isNaN(op)) {
        bucket = buckets + 1;
      } else if (low < high) {
        if (op < low) bucket = 0;
        else if (op >= high) bucket = buckets + 1;
        else bucket = Math.floor(((op - low) / (high - low)) * buckets) + 1;
      } else {
        if (op > low) bucket = 0;
        else if (op <= high) bucket = buckets + 1;
        else bucket = Math.floor(((low - op) / (low - high)) * buckets) + 1;
      }
      if (bucket > INT32_MAX) throw new NumericOutOfRangeError("integer out of range");
      out[row] = bucket;
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = this.#validity;
    return this.#out;
  }
}

export function compileMath(
  fn: string,
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  if (fn === "pi") return new PiNode(type, arena);
  if (fn === "width_bucket") return new WidthBucketNode(type, args, arena);
  if (fn === "abs" && (type.kind === "int32" || type.kind === "int64")) {
    const [arg] = args;
    if (arg === undefined) throw new TypeError("abs takes one argument");
    return new IntAbsNode(type, arg, arena);
  }
  if ((fn === "gcd" || fn === "lcm") && (type.kind === "int32" || type.kind === "int64")) {
    const [left, right] = args;
    if (left === undefined || right === undefined) throw new TypeError(`${fn} takes two arguments`);
    return new IntGcdLcmNode(fn, type, left, right, arena);
  }
  if (type.kind === "decimal") return new NumericMathNode(fn, type, args, arena);
  if (type.kind === "float64" || type.kind === "float32")
    return new FloatMathNode(fn, type, args, arena);
  throw new TypeError(`Unsupported math kernel ${fn} -> ${type.kind}`);
}
