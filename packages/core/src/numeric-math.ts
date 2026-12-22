/**
 * Representation-neutral arbitrary-precision BigInt decimal math matching PostgreSQL's NUMERIC
 * transcendentals (`sqrt`, `exp`, `ln`, `log10`, `log`, `power`). Shared by both the runtime
 * execution kernels (`next/exec/kernels/math.ts`) and the optimizer's constant evaluator
 * (`engine/optimizer.ts`) so compile-time and runtime semantics stay identical.
 */

export const NUMERIC_MAX_INTEGER_DIGITS = 131_072;
export const NUMERIC_MAX_SCALE = 16_383;
export const NUMERIC_MAX_DISPLAY_SCALE = 1000;
export const NUMERIC_MIN_SIG_DIGITS = 16;
export const PG_EXP_OVERFLOW_LN = 6000;

const LN10 = Math.LN10;
const LOG10_16 = Math.log10(16);

export interface DecimalResult {
  readonly coefficient: bigint;
  readonly scale: number;
  readonly special: number;
}

export type NumericMathErrorState = "22003" | "22012" | "2201E" | "2201F";

export type NumericMathOutcome =
  | ({ readonly ok: true } & DecimalResult)
  | {
      readonly ok: false;
      readonly sqlState: NumericMathErrorState;
      readonly message: string;
    };

const DEC_NAN: NumericMathOutcome = { ok: true, coefficient: 0n, scale: 0, special: 1 };
const DEC_POS_INF: NumericMathOutcome = { ok: true, coefficient: 0n, scale: 0, special: 2 };
const DEC_NEG_INF: NumericMathOutcome = { ok: true, coefficient: 0n, scale: 0, special: 3 };

function okDecimal(coefficient: bigint, scale: number): NumericMathOutcome {
  return { ok: true, coefficient, scale, special: 0 };
}

function errOutcome(sqlState: NumericMathErrorState, message: string): NumericMathOutcome {
  return { ok: false, sqlState, message };
}

const OVERFLOW_ERR: NumericMathOutcome = errOutcome("22003", "value overflows numeric format");
const DIV_ZERO_ERR: NumericMathOutcome = errOutcome("22012", "division by zero");

let rangeCeiling: bigint | undefined;
let rangeFloor: bigint | undefined;

export function isNumericInRange(coefficient: bigint, scale: number): boolean {
  rangeCeiling ??= 10n ** BigInt(NUMERIC_MAX_INTEGER_DIGITS);
  rangeFloor ??= -rangeCeiling;
  if (coefficient >= rangeCeiling || coefficient <= rangeFloor) {
    if (scale === 0) return false;
    const abs = coefficient < 0n ? -coefficient : coefficient;
    // Fast O(N) bit-length check avoids O(N^2) base-10 `.toString()` on large scaled products.
    const estLog10 = approxNumericLog10(abs, scale);
    if (estLog10 < NUMERIC_MAX_INTEGER_DIGITS - 1) return true;
    if (estLog10 > NUMERIC_MAX_INTEGER_DIGITS + 1) return false;
    return abs < rangeCeiling * 10n ** BigInt(scale);
  }
  return true;
}

function okCheckedDecimal(coefficient: bigint, scale: number): NumericMathOutcome {
  return isNumericInRange(coefficient, scale) ? okDecimal(coefficient, scale) : OVERFLOW_ERR;
}

const CACHE_INPUT_CAP = 1n << 4096n;
const EXP_CACHE_MAX = 32;
const expCache = new Map<string, NumericMathOutcome>();
const POWER_CACHE_MAX = 16;
const powerCache = new Map<string, NumericMathOutcome>();
const LOG_BASE_CACHE_MAX = 16;
const logBaseCache = new Map<string, NumericMathOutcome>();

function lruGet<V>(cache: Map<string, V>, key: string): V | undefined {
  const hit = cache.get(key);
  if (hit === undefined) return undefined;
  cache.delete(key);
  cache.set(key, hit);
  return hit;
}

function lruSet<V>(cache: Map<string, V>, max: number, key: string, value: V): void {
  if (cache.size >= max) {
    const oldest = cache.keys().next().value;
    if (oldest !== undefined) cache.delete(oldest);
  }
  cache.set(key, value);
}

function decimalDigitCount(value: bigint): number {
  const abs = value < 0n ? -value : value;
  if (abs < 10_000_000_000_000_000n) return abs.toString().length;
  const est = approxNumericLog10(abs, 0);
  const floor = Math.floor(est);
  const frac = est - floor;
  if (frac > 1e-8 && frac < 1 - 1e-8) return floor + 1;
  const cand = floor + 1;
  if (abs >= 10n ** BigInt(cand)) return cand + 1;
  if (abs < 10n ** BigInt(cand - 1)) return cand - 1;
  return cand;
}

function decimalToFloatLocal(c: bigint, scale: number): number {
  return Number(scale === 0 ? c.toString() : `${c.toString()}e-${String(scale)}`);
}

function roundDecimalCoefficientLocal(c: bigint, from: number, to: number): bigint {
  const divisor = 10n ** BigInt(from - to);
  const q = c / divisor;
  const r = c - q * divisor;
  const twice = (r < 0n ? -r : r) * 2n;
  return twice >= divisor ? q + (c < 0n ? -1n : 1n) : q;
}

/** Exact integer square root `floor(sqrt(n))` for `n >= 0`. */
export function bigISqrt(n: bigint): bigint {
  if (n < 2n) return n;
  const bits = n.toString(2).length;
  let x = 1n << BigInt((bits + 1) >> 1);
  for (;;) {
    const next = (x + n / x) >> 1n;
    if (next >= x) return x;
    x = next;
  }
}

/** Fixed-point `ln(10)` scaled by `10^prec` (exact to `< 1` ULP). */
const ln10Cache = new Map<number, bigint>();
function fixedLn10(prec: number): bigint {
  const cached = ln10Cache.get(prec);
  if (cached !== undefined) return cached;
  const work = prec + 12;
  const one = 10n ** BigInt(work);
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
  const rounded = roundDecimalCoefficientLocal(val, work, prec);
  if (ln10Cache.size < 32) ln10Cache.set(prec, rounded);
  return rounded;
}

/** Fixed-point `ln(c * 10^(-s))` scaled by `10^prec`, for `c > 0`. */
function fixedLn(c: bigint, s: number, prec: number): bigint {
  const digits = decimalDigitCount(c);
  const exp10 = digits - 1 - s; // c * 10^(-s) = y * 10^exp10 with y in [1, 10)
  // Fast near-1 path: avoids sqrt reduction and ln(10) cancellation when |x - 1| <= 1e-3
  // (including `1 - 1e-301` where exp10 = -1 and y would otherwise be 9.999...).
  const nearOne =
    (exp10 === 0 || exp10 === -1) &&
    (() => {
      const unit = 10n ** BigInt(s);
      const diff = c >= unit ? c - unit : unit - c;
      return diff * 1000n <= unit;
    })();
  if (nearOne) {
    const work = prec + 16;
    const one = 10n ** BigInt(work);
    const y = work >= s ? c * 10n ** BigInt(work - s) : roundDecimalCoefficientLocal(c, s, work);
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
    return roundDecimalCoefficientLocal(2n * sum, work, prec);
  }
  const expGuard = Math.ceil(Math.log10(Math.abs(exp10) + 1)) + 4;
  const work = prec + Math.max(16, expGuard + 16);
  const one = 10n ** BigInt(work);
  const shift = work - (digits - 1);
  let y = shift >= 0 ? c * 10n ** BigInt(shift) : roundDecimalCoefficientLocal(c, -shift, 0);
  let m = 0;
  const thresh = one + one / 1000n;
  while (y > thresh) {
    y = bigISqrt(y * one);
    m++;
  }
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
  return roundDecimalCoefficientLocal(total, work, prec);
}

/** Fixed-point `exp(x)` where `x = c * 10^(-s)`, returning value scaled by `10^prec` or `null` on overflow. */
function fixedExp(c: bigint, s: number, prec: number): bigint | null {
  if (c === 0n) return 10n ** BigInt(prec);
  const approx = decimalToFloatLocal(c, s);
  if (approx > NUMERIC_MAX_INTEGER_DIGITS * LN10 + 10) return null;
  // When `approx < -(prec * LN10 + 1)`, `exp(approx) < e^-1 * 10^-prec < 0.37 * 10^-prec`,
  // which always rounds to 0 at scale `prec`.
  if (approx < -(prec * LN10 + 1)) return 0n;
  const absApprox = Math.abs(approx);
  const intDigits = approx > 0 ? Math.ceil(approx / LN10) + 4 : 4;
  // Use a tighter halving target (`1e-6`) for high-precision/large-output exp to cut Taylor terms ~3x.
  const targetFactor = prec + intDigits > 200 ? 1_000_000 : 1000;
  const m =
    absApprox > 1 / targetFactor ? Math.max(0, Math.ceil(Math.log2(absApprox * targetFactor))) : 0;
  const work = Math.max(
    prec + m + intDigits + 24,
    absApprox < 1e-3 ? Math.min(s, prec * 2 + 32) : 0,
  );
  const one = 10n ** BigInt(work);
  const xScaled =
    work >= s ? c * 10n ** BigInt(work - s) : roundDecimalCoefficientLocal(c, s - work, 0);
  const u = xScaled / (1n << BigInt(m));
  let term = one;
  let sum = one;
  for (let k = 1n; term !== 0n; k++) {
    term = (term * u) / (one * k);
    sum += term;
  }
  for (let i = 0; i < m; i++) sum = (sum * sum) / one;
  return roundDecimalCoefficientLocal(sum, work, prec);
}

/** Approximate base-10 log of positive `c * 10^(-s)` without float overflow or O(N^2) decimal conversion. */
export function approxNumericLog10(c: bigint, s: number): number {
  if (c <= 9_007_199_254_740_991n) return Math.log10(Number(c)) - s;
  const hex = c.toString(16);
  const leadLen = Math.min(hex.length, 13);
  const lead = Number.parseInt(hex.slice(0, leadLen), 16);
  return Math.log10(lead) + (hex.length - leadLen) * LOG10_16 - s;
}

/**
 * Estimates `ln(absA * 10^-as)` accurately across all magnitudes, including values arbitrarily
 * close to `1` (e.g. `1 ± 1e-301`) where naive `approxNumericLog10` loses precision to `0`.
 * Also returns exact `log10` when `absA` is not near `1` so `b * log10(a)` avoids `* LN10 / LN10`
 * round-trip precision loss (e.g. `POWER(10.0, -31)`).
 */
function approxLnPositiveDecimal(
  absA: bigint,
  as: number,
): {
  readonly ln: number;
  readonly log10: number | undefined;
  readonly log10AbsLn: number;
  readonly sign: -1 | 0 | 1;
} {
  const digits = decimalDigitCount(absA);
  const exp10 = digits - 1 - as;
  if (exp10 === 0 || exp10 === -1) {
    const unit = 10n ** BigInt(as);
    const diff = absA - unit;
    if (diff === 0n) return { ln: 0, log10: 0, log10AbsLn: -Infinity, sign: 0 };
    const absDiff = diff < 0n ? -diff : diff;
    if (absDiff * 10n <= unit) {
      const sign: -1 | 1 = diff > 0n ? 1 : -1;
      const log10AbsDiff = approxNumericLog10(absDiff, as);
      if (log10AbsDiff < -10) {
        const ln = log10AbsDiff > -300 ? sign * Math.pow(10, log10AbsDiff) : 0;
        return { ln, log10: undefined, log10AbsLn: log10AbsDiff, sign };
      }
      const d = decimalToFloatLocal(diff, as);
      const ln = Math.log1p(d);
      return { ln, log10: undefined, log10AbsLn: Math.log10(Math.abs(ln)), sign };
    }
  }
  const log10 = approxNumericLog10(absA, as);
  const ln = log10 * LN10;
  return { ln, log10, log10AbsLn: Math.log10(Math.abs(ln)), sign: ln > 0 ? 1 : -1 };
}

/**
 * Estimates `b * ln(|a|)` in log space so near-1 bases paired with huge exponents
 * (e.g. `POWER(1.0 + 1e-301, 6000e301)` or `POWER(1.0 + 1e-301, -1e305)`) never produce `NaN`.
 */
export function estimateNumericPowerLn(
  absA: bigint,
  as: number,
  bc: bigint,
  bs: number,
):
  | {
      readonly estLn: number;
      readonly estLog10: number;
      readonly log10AbsLn: number;
      readonly sign: -1 | 0 | 1;
    }
  | undefined {
  if (absA <= 0n || bc === 0n) return undefined;
  const lnA = approxLnPositiveDecimal(absA, as);
  if (lnA.sign === 0 || !Number.isFinite(lnA.log10AbsLn)) return undefined;
  const absB = bc < 0n ? -bc : bc;
  const log10AbsB = approxNumericLog10(absB, bs);
  if (!Number.isFinite(log10AbsB)) return undefined;
  const log10AbsLn = log10AbsB + lnA.log10AbsLn;
  const sign: -1 | 1 = lnA.sign * (bc < 0n ? -1 : 1) > 0 ? 1 : -1;
  if (log10AbsLn > 300) {
    return { estLn: sign * Infinity, estLog10: sign * Infinity, log10AbsLn, sign };
  }
  if (log10AbsLn < -300) {
    return { estLn: 0, estLog10: 0, log10AbsLn, sign };
  }
  const bFloat = decimalToFloatLocal(bc, bs);
  if (Number.isFinite(bFloat) && lnA.log10 !== undefined && Number.isFinite(lnA.log10)) {
    const estLog10 = bFloat * lnA.log10;
    return { estLn: estLog10 * LN10, estLog10, log10AbsLn, sign };
  }
  const estLn =
    Number.isFinite(bFloat) && lnA.ln !== 0 && Number.isFinite(lnA.ln)
      ? bFloat * lnA.ln
      : sign * Math.pow(10, log10AbsLn);
  return { estLn, estLog10: estLn / LN10, log10AbsLn, sign };
}

/** PostgreSQL `estimate_ln_dweight`: decimal digit weight of `ln(c * 10^(-s))`. */
function estimateLnDweight(c: bigint, s: number): number {
  const scalePow = 10n ** BigInt(s);
  if (c * 10n >= 9n * scalePow && c * 10n <= 11n * scalePow) {
    if (c === scalePow) return 0;
    const diff = c > scalePow ? c - scalePow : scalePow - c;
    return decimalDigitCount(diff) - s - 1;
  }
  const msdPos = decimalDigitCount(c) - s - 1;
  const nweight = Math.floor(msdPos / 4);
  const shift = 4 * (nweight - 1) + s;
  const top = shift >= 0 ? c / 10n ** BigInt(shift) : c * 10n ** BigInt(-shift);
  const lnVar = Math.log(Number(top) / 10000) + nweight * Math.log(10000);
  if (!Number.isFinite(lnVar) || lnVar === 0) return 0;
  return Math.trunc(Math.log10(Math.abs(lnVar)));
}

const FDLIBM_F64_VIEW = new DataView(new ArrayBuffer(8));

/**
 * Exact IEEE-754 fdlibm / musl `log10(double)` for positive normal `x > 0`, matching PostgreSQL's
 * C `libm` `log10(f)` in `power_var_int` bit-for-bit across JS engines whose `Math.log10` can
 * differ by 1 ULP near integer truncation boundaries.
 */
function fdlibmLog10(x: number): number {
  const ivln10hi = 4.34294481878168880939e-1;
  const ivln10lo = 2.50829467116452752298e-11;
  const log10_2hi = 3.01029995663611771306e-1;
  const log10_2lo = 3.69423907715893078616e-13;
  const Lg1 = 6.66666666666673513e-1;
  const Lg2 = 3.999999999940941908e-1;
  const Lg3 = 2.857142874366239149e-1;
  const Lg4 = 2.222219843214978396e-1;
  const Lg5 = 1.818357216161805012e-1;
  const Lg6 = 1.531383769920937332e-1;
  const Lg7 = 1.479819860511658591e-1;
  FDLIBM_F64_VIEW.setFloat64(0, x, false);
  let hx = FDLIBM_F64_VIEW.getUint32(0, false);
  const lx = FDLIBM_F64_VIEW.getUint32(4, false);
  hx = (hx + (0x3ff00000 - 0x3fe6a09e)) >>> 0;
  const k = (hx >>> 20) - 0x3ff;
  hx = ((hx & 0x000fffff) + 0x3fe6a09e) >>> 0;
  FDLIBM_F64_VIEW.setUint32(0, hx, false);
  FDLIBM_F64_VIEW.setUint32(4, lx, false);
  const f = FDLIBM_F64_VIEW.getFloat64(0, false) - 1.0;
  const hfsq = 0.5 * f * f;
  const s = f / (2.0 + f);
  const z = s * s;
  const w = z * z;
  const t1 = w * (Lg2 + w * (Lg4 + w * Lg6));
  const t2 = z * (Lg1 + w * (Lg3 + w * (Lg5 + w * Lg7)));
  const R = t2 + t1;
  FDLIBM_F64_VIEW.setFloat64(0, f - hfsq, false);
  FDLIBM_F64_VIEW.setUint32(4, 0, false);
  const hi = FDLIBM_F64_VIEW.getFloat64(0, false);
  const lo = f - hi - hfsq + s * (hfsq + R);
  const valHi = hi * ivln10hi;
  const y = k;
  const valLo = y * log10_2lo + (lo + hi) * ivln10lo + lo * ivln10hi;
  const a = y * log10_2hi;
  const sum = a + valHi;
  return sum + (valLo + (a - sum + valHi));
}

/**
 * PostgreSQL 18 `power_var_int` display scale estimate (`src/backend/utils/adt/numeric.c:11534`):
 * accumulates up to 4 leading base-10000 digits into `f` with decimal power `p`, then computes
 * `exp * (log10(f) + p)` and `clamp(max(16 - trunc(est), as, bs), 0, 1000)`.
 */
function pgPowerIntDisplayScale(absA: bigint, as: number, intExp: number, bs: number): number {
  const digits = decimalDigitCount(absA);
  const msdPos = digits - as - 1;
  const weight = Math.floor(msdPos / 4);
  const minNweight = -Math.ceil(as / 4);
  let lowestTakenWeight = Math.max(minNweight, weight - 3);
  const shift = 4 * lowestTakenWeight + as;
  let top: bigint;
  let hasLower = false;
  if (shift >= 0) {
    const pow = 10n ** BigInt(shift);
    top = absA / pow;
    hasLower = absA % pow !== 0n;
  } else {
    top = absA * 10n ** BigInt(-shift);
  }
  // PostgreSQL `strip_var` strips trailing zero base-10000 digits from `var->digits`.
  if (!hasLower) {
    while (lowestTakenWeight < weight && top % 10000n === 0n) {
      top /= 10000n;
      lowestTakenWeight += 1;
    }
  }
  const f = Number(top);
  const p = lowestTakenWeight * 4;
  return pgNumericDisplayScale(intExp * (fdlibmLog10(f) + p), as, bs);
}

/**
 * PostgreSQL 18 `power_var` display scale estimate (`src/backend/utils/adt/numeric.c:11435`):
 * computes low-precision `ln(absA)` at `max(8 - estimate_ln_dweight(absA), 0)`, multiplies by `b`
 * at the same scale, converts to double, multiplies by `0.434294481903252`, and truncates.
 */
function pgPowerNonIntDisplayScale(
  absA: bigint,
  as: number,
  bc: bigint,
  bs: number,
  estLn: number,
  estLog10: number,
): number {
  if (Math.abs(estLn) > PG_EXP_OVERFLOW_LN * 1.005) {
    return estLn < 0
      ? NUMERIC_MAX_DISPLAY_SCALE
      : Math.min(NUMERIC_MAX_DISPLAY_SCALE, Math.max(0, as, bs));
  }
  const lnDweight = estimateLnDweight(absA, as);
  const localRscale = Math.max(0, 8 - lnDweight);
  if (localRscale > 1500) {
    return pgNumericDisplayScale(estLog10, as, bs);
  }
  const lnBase = fixedLn(absA, as, localRscale);
  // mul_var(&ln_base, exp, &ln_num, local_rscale): exact product rounded to local_rscale.
  const prod = lnBase * bc;
  const lnNum = bs > 0 ? roundDecimalCoefficientLocal(prod, localRscale + bs, localRscale) : prod;
  const val = decimalToFloatLocal(lnNum, localRscale);
  if (Math.abs(val) > PG_EXP_OVERFLOW_LN * 1.005) {
    return val < 0
      ? NUMERIC_MAX_DISPLAY_SCALE
      : Math.min(NUMERIC_MAX_DISPLAY_SCALE, Math.max(0, as, bs));
  }
  return pgNumericDisplayScale(val * 0.434294481903252, as, bs);
}

/** PostgreSQL display `rscale` for transcendental numeric results. */
export function pgNumericDisplayScale(estLog10Abs: number, scale1: number, scale2 = 0): number {
  if (estLog10Abs === -Infinity) return NUMERIC_MAX_DISPLAY_SCALE;
  if (estLog10Abs === Infinity)
    return Math.min(NUMERIC_MAX_DISPLAY_SCALE, Math.max(0, scale1, scale2));
  const dweight = Number.isFinite(estLog10Abs) ? Math.trunc(estLog10Abs) : 0;
  const target = Math.max(NUMERIC_MIN_SIG_DIGITS - dweight, scale1, scale2);
  return Math.min(NUMERIC_MAX_DISPLAY_SCALE, Math.max(0, target));
}

function stripTrailingZeros(c: bigint, s: number): readonly [bigint, number] {
  let coeff = c;
  let scale = s;
  while (scale > 0 && coeff % 10n === 0n) {
    coeff /= 10n;
    scale--;
  }
  return [coeff, scale];
}

function fixedPowInt(c: bigint, s: number, exp: bigint, work: number): bigint {
  const one = 10n ** BigInt(work);
  let base = work >= s ? c * 10n ** BigInt(work - s) : roundDecimalCoefficientLocal(c, s, work);
  let res = one;
  let e = exp;
  while (e > 0n) {
    if ((e & 1n) !== 0n) res = (res * base) / one;
    e >>= 1n;
    if (e > 0n) base = (base * base) / one;
  }
  return res;
}

function numericIsInteger(c: bigint, s: number): boolean {
  if (s === 0) return true;
  return c % 10n ** BigInt(s) === 0n;
}

export function numericSqrt(c: bigint, s: number, special: number): NumericMathOutcome {
  if (special === 1) return DEC_NAN;
  if (special === 2) return DEC_POS_INF;
  if (special === 3 || c < 0n) {
    return errOutcome("2201F", "cannot take square root of a negative number");
  }
  if (c === 0n) return okDecimal(0n, Math.min(NUMERIC_MAX_DISPLAY_SCALE, Math.max(15, s)));
  const digits = decimalDigitCount(c);
  const weight = Math.floor((digits - s - 1) / 4);
  const rscale = Math.min(NUMERIC_MAX_DISPLAY_SCALE, Math.max(0, s, 15 - 2 * weight));
  const shift = 2 * (rscale + 1) - s;
  const scaled = shift >= 0 ? c * 10n ** BigInt(shift) : c / 10n ** BigInt(-shift);
  const root = bigISqrt(scaled);
  const rounded = (root + 5n) / 10n;
  return okCheckedDecimal(rounded, rscale);
}

export function numericExp(c: bigint, s: number, special: number): NumericMathOutcome {
  if (special === 1) return DEC_NAN;
  if (special === 2) return DEC_POS_INF;
  if (special === 3) return okDecimal(0n, 0);
  const approx = decimalToFloatLocal(c, s);
  if (approx >= PG_EXP_OVERFLOW_LN) return OVERFLOW_ERR;
  const rscale = pgNumericDisplayScale(approx / LN10, s);
  if (approx < -PG_EXP_OVERFLOW_LN) return okDecimal(0n, rscale);
  const absC = c < 0n ? -c : c;
  const cacheKey =
    (Math.abs(approx) >= 50 || rscale >= 50) && absC < CACHE_INPUT_CAP
      ? `${c.toString(16)}:${String(s)}`
      : undefined;
  if (cacheKey !== undefined) {
    const cached = lruGet(expCache, cacheKey);
    if (cached !== undefined) return cached;
  }
  const val = fixedExp(c, s, rscale);
  const out = val === null ? OVERFLOW_ERR : okCheckedDecimal(val, rscale);
  if (cacheKey !== undefined) lruSet(expCache, EXP_CACHE_MAX, cacheKey, out);
  return out;
}

export function numericLn(c: bigint, s: number, special: number): NumericMathOutcome {
  if (special === 1) return DEC_NAN;
  if (special === 2) return DEC_POS_INF;
  if (special === 3 || c < 0n) {
    return errOutcome("2201E", "cannot take logarithm of a negative number");
  }
  if (c === 0n) return errOutcome("2201E", "cannot take logarithm of zero");
  const dweight = estimateLnDweight(c, s);
  const rscale = Math.min(
    NUMERIC_MAX_DISPLAY_SCALE,
    Math.max(0, NUMERIC_MIN_SIG_DIGITS - dweight, s),
  );
  const val = fixedLn(c, s, rscale);
  return okCheckedDecimal(val, rscale);
}

export function numericLog10(c: bigint, s: number, special: number): NumericMathOutcome {
  if (special === 1) return DEC_NAN;
  if (special === 2) return DEC_POS_INF;
  if (special === 3 || c < 0n) {
    return errOutcome("2201E", "cannot take logarithm of a negative number");
  }
  if (c === 0n) return errOutcome("2201E", "cannot take logarithm of zero");
  const dweight = estimateLnDweight(c, s);
  const rscale = Math.min(
    NUMERIC_MAX_DISPLAY_SCALE,
    Math.max(0, NUMERIC_MIN_SIG_DIGITS - dweight, s),
  );
  const work = rscale + 16;
  const lnX = fixedLn(c, s, work);
  const ln10 = fixedLn10(work);
  const scaled = (lnX * 10n ** BigInt(work)) / ln10;
  const val = roundDecimalCoefficientLocal(scaled, work, rscale);
  return okCheckedDecimal(val, rscale);
}

export function numericLogBase(
  bc: bigint,
  bs: number,
  bsp: number,
  xc: bigint,
  xs: number,
  xsp: number,
): NumericMathOutcome {
  if (bsp === 1 || xsp === 1) return DEC_NAN;
  if (bsp === 3 || (bsp === 0 && bc < 0n)) {
    return errOutcome("2201E", "cannot take logarithm of a negative number");
  }
  if (bsp === 0 && bc === 0n) return errOutcome("2201E", "cannot take logarithm of zero");
  if (xsp === 3 || (xsp === 0 && xc < 0n)) {
    return errOutcome("2201E", "cannot take logarithm of a negative number");
  }
  if (xsp === 0 && xc === 0n) return errOutcome("2201E", "cannot take logarithm of zero");
  if (bsp === 2 && xsp === 2) return DEC_NAN;
  if (bsp === 2) return okDecimal(0n, 0);
  if (xsp === 2) return DEC_POS_INF;
  if (bsp === 0 && bc === 10n ** BigInt(bs)) return DIV_ZERO_ERR;
  const xDweight = estimateLnDweight(xc, xs);
  const bDweight = estimateLnDweight(bc, bs);
  const sweight = xDweight - bDweight;
  const rscale = Math.min(
    NUMERIC_MAX_DISPLAY_SCALE,
    Math.max(0, NUMERIC_MIN_SIG_DIGITS - sweight, bs, xs),
  );
  // Exact PostgreSQL 18 `log_var` (`src/backend/utils/adt/numeric.c:11317-11328`):
  //   ln_base_rscale = Max(rscale + result_dweight - ln_base_dweight + 8, 0)
  //   ln_num_rscale  = Max(rscale + result_dweight - ln_num_dweight + 8, 0)
  //   div_var(&ln_num, &ln_base, result, rscale, true, false)
  // `div_var` promotes `exact = false` to `exact = true` when `var2ndigits <= 2 * (DIV_GUARD_DIGITS + 2) = 12`;
  // otherwise it produces `ceil(rscale / 4) + 1 + DIV_GUARD_DIGITS` NBASE fractional digits before `round_var`.
  const workB = Math.max(0, rscale + sweight - bDweight + 8);
  const workX = Math.max(0, rscale + sweight - xDweight + 8);
  const cacheKey =
    (workB >= 100 || workX >= 100) && bc < CACHE_INPUT_CAP && xc < CACHE_INPUT_CAP
      ? `${bc.toString(16)}:${String(bs)}:${xc.toString(16)}:${String(xs)}`
      : undefined;
  if (cacheKey !== undefined) {
    const cached = lruGet(logBaseCache, cacheKey);
    if (cached !== undefined) return cached;
  }
  const lnX = fixedLn(xc, xs, workX);
  const lnB = fixedLn(bc, bs, workB);
  if (lnB === 0n) return DIV_ZERO_ERR;
  const absLnB = lnB < 0n ? -lnB : lnB;
  const bWeight = Math.floor((decimalDigitCount(absLnB) - workB - 1) / 4);
  const bMinWeight = -Math.ceil(workB / 4);
  const padDigits = -bMinWeight * 4 - workB;
  let alignedLnB = padDigits > 0 ? absLnB * 10n ** BigInt(padDigits) : absLnB;
  let bLowWeight = bMinWeight;
  while (bLowWeight < bWeight && alignedLnB % 10000n === 0n) {
    alignedLnB /= 10000n;
    bLowWeight += 1;
  }
  const bNdigits = bWeight - bLowWeight + 1;
  const divTargetScale = bNdigits <= 12 ? rscale : (Math.ceil(rscale / 4) + 5) * 4;
  const shift = divTargetScale + workB - workX;
  const num = shift >= 0 ? lnX * 10n ** BigInt(shift) : lnX;
  const den = shift >= 0 ? lnB : lnB * 10n ** BigInt(-shift);
  const q0 = num / den;
  const rem = num - q0 * den;
  const absRem = rem < 0n ? -rem : rem;
  const absDen = den < 0n ? -den : den;
  const qRounded = absRem * 2n >= absDen ? q0 + (num < 0n === den < 0n ? 1n : -1n) : q0;
  const val =
    divTargetScale === rscale
      ? qRounded
      : roundDecimalCoefficientLocal(qRounded, divTargetScale, rscale);
  const out = okCheckedDecimal(val, rscale);
  if (cacheKey !== undefined) lruSet(logBaseCache, LOG_BASE_CACHE_MAX, cacheKey, out);
  return out;
}

export function numericPower(
  ac: bigint,
  as: number,
  asp: number,
  bc: bigint,
  bs: number,
  bsp: number,
): NumericMathOutcome {
  if (asp === 1 || bsp === 1) {
    if (asp === 0 && ac === 10n ** BigInt(as)) return okDecimal(1n, 0);
    if (bsp === 0 && bc === 0n) return okDecimal(1n, 0);
    return DEC_NAN;
  }
  if (bsp === 0 && bc === 0n) {
    if (asp !== 0) return okDecimal(1n, 0);
    return okDecimal(10n ** BigInt(NUMERIC_MIN_SIG_DIGITS), NUMERIC_MIN_SIG_DIGITS);
  }
  if (asp === 0 && ac === 0n) {
    if (bsp === 3 || (bsp === 0 && bc < 0n)) {
      return errOutcome("2201F", "zero raised to a negative power is undefined");
    }
    return okDecimal(0n, bsp === 2 ? 0 : NUMERIC_MIN_SIG_DIGITS);
  }
  if (asp === 0 && ac === 10n ** BigInt(as)) {
    if (bsp !== 0) return okDecimal(1n, 0);
    const rscale = Math.min(NUMERIC_MAX_DISPLAY_SCALE, Math.max(NUMERIC_MIN_SIG_DIGITS, as, bs));
    return okDecimal(10n ** BigInt(rscale), rscale);
  }
  if (asp !== 0 || bsp !== 0) {
    if (bsp === 2 || bsp === 3) {
      if (asp === 2 || asp === 3) {
        return bsp === 2 ? DEC_POS_INF : okDecimal(0n, 0);
      }
      const absA = ac < 0n ? -ac : ac;
      const one = 10n ** BigInt(as);
      if (absA === one) return okDecimal(1n, 0);
      const gt1 = absA > one;
      return (bsp === 2 ? gt1 : !gt1) ? DEC_POS_INF : okDecimal(0n, 0);
    }
    if (asp === 2) {
      return bc > 0n ? DEC_POS_INF : okDecimal(0n, 0);
    }
    if (!numericIsInteger(bc, bs)) {
      return errOutcome(
        "2201F",
        "a negative number raised to a non-integer power yields a complex result",
      );
    }
    if (bc < 0n) return okDecimal(0n, 0);
    const intExp = bc / 10n ** BigInt(bs);
    return (intExp & 1n) !== 0n ? DEC_NEG_INF : DEC_POS_INF;
  }
  let negative = false;
  let absA = ac;
  const isIntExp = numericIsInteger(bc, bs);
  if (ac < 0n) {
    if (!isIntExp) {
      return errOutcome(
        "2201F",
        "a negative number raised to a non-integer power yields a complex result",
      );
    }
    const intExp = bc / 10n ** BigInt(bs);
    negative = (intExp & 1n) !== 0n;
    absA = -ac;
  }
  const est = estimateNumericPowerLn(absA, as, bc, bs);
  if (est === undefined) {
    const rscale = pgNumericDisplayScale(0, as, bs);
    const coeff = 10n ** BigInt(rscale);
    return okDecimal(negative ? -coeff : coeff, rscale);
  }
  const { estLn, estLog10 } = est;
  if (estLog10 > NUMERIC_MAX_INTEGER_DIGITS + 0.001) return OVERFLOW_ERR;
  const intExp = isIntExp ? bc / 10n ** BigInt(bs) : undefined;
  const usesIntFastPath =
    intExp !== undefined && intExp >= -2_147_483_648n && intExp <= 2_147_483_647n;
  const absB = bc < 0n ? -bc : bc;
  const powerCacheKey =
    absA < CACHE_INPUT_CAP &&
    absB < CACHE_INPUT_CAP &&
    ((usesIntFastPath && (intExp >= 100n || intExp <= -100n) && Math.abs(estLog10) >= 200) ||
      (!usesIntFastPath && Math.abs(estLn) >= 50 && Math.abs(estLn) <= PG_EXP_OVERFLOW_LN + 1))
      ? `${ac.toString(16)}:${String(as)}:${bc.toString(16)}:${String(bs)}`
      : undefined;
  if (powerCacheKey !== undefined) {
    const cached = lruGet(powerCache, powerCacheKey);
    if (cached !== undefined) return cached;
  }
  const finishPower = (out: NumericMathOutcome): NumericMathOutcome => {
    if (powerCacheKey !== undefined) lruSet(powerCache, POWER_CACHE_MAX, powerCacheKey, out);
    return out;
  };
  const rscale = usesIntFastPath
    ? pgPowerIntDisplayScale(absA, as, Number(intExp), bs)
    : pgPowerNonIntDisplayScale(absA, as, bc, bs, estLn, estLog10);
  if (usesIntFastPath) {
    if (intExp === 0n) return finishPower(okDecimal(10n ** BigInt(rscale), rscale));
    const [effA, effS] = stripTrailingZeros(absA, as);
    const absExp = intExp < 0n ? -intExp : intExp;
    if (estLog10 < -(rscale + 2)) return finishPower(okDecimal(0n, rscale));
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
      return finishPower(okCheckedDecimal(coeff, rscale));
    }
    const resIntDigits = Math.max(0, Math.ceil(estLog10));
    const work = rscale + resIntDigits + Math.ceil(Math.log10(Number(absExp) + 2)) + 24;
    let raw: bigint;
    if (intExp > 0n) {
      raw = fixedPowInt(effA, effS, absExp, work);
    } else {
      const num = 10n ** BigInt(work + effS);
      const recip = (2n * num + effA) / (2n * effA);
      raw = fixedPowInt(recip, work, absExp, work);
    }
    let coeff = roundDecimalCoefficientLocal(raw, work, rscale);
    if (negative) coeff = -coeff;
    return finishPower(okCheckedDecimal(coeff, rscale));
  }
  // Non-integer (or out-of-int4 integer) exponent uses ln/exp with PostgreSQL's 6000 ln guard.
  // Allow a ±1 margin around 6000 for float estimation, then check the exact `prod` against 6000.
  if (estLn > PG_EXP_OVERFLOW_LN + 1) return finishPower(OVERFLOW_ERR);
  if (estLn < -PG_EXP_OVERFLOW_LN - 1) return finishPower(okDecimal(0n, rscale));
  const resIntDigits = estLog10 > 0 ? Math.ceil(estLog10) + 2 : 0;
  const expIntDigits = Math.max(0, decimalDigitCount(absB) - bs);
  const lnAGuard = Math.max(0, -estimateLnDweight(absA, as));
  const work = rscale + resIntDigits + expIntDigits + lnAGuard + 24;
  // Match PostgreSQL `power_var`: near the `NUMERIC_MAX_DISPLAY_SCALE` underflow cliff
  // (`rscale + trunc(estLog10) <= 0`), `ln_var` runs at `max(8, rscale + trunc(estLog10) + 8) + lnAGuard`.
  const lnWork =
    estLog10 < 0 && rscale === NUMERIC_MAX_DISPLAY_SCALE && rscale + Math.trunc(estLog10) <= 0
      ? Math.max(8, rscale + Math.trunc(estLog10) + 8) + lnAGuard
      : work;
  const lnA =
    lnWork < work
      ? fixedLn(absA, as, lnWork) * 10n ** BigInt(work - lnWork)
      : fixedLn(absA, as, work);
  const bScaled =
    work >= bs ? bc * 10n ** BigInt(work - bs) : roundDecimalCoefficientLocal(bc, bs - work, 0);
  const prod = (lnA * bScaled) / 10n ** BigInt(work);
  const prodFloat = decimalToFloatLocal(prod, work);
  if (prodFloat >= PG_EXP_OVERFLOW_LN) return finishPower(OVERFLOW_ERR);
  if (prodFloat < -PG_EXP_OVERFLOW_LN) return finishPower(okDecimal(0n, rscale));
  let val = fixedExp(prod, work, rscale);
  if (val === null) return finishPower(OVERFLOW_ERR);
  if (negative) val = -val;
  return finishPower(okCheckedDecimal(val, rscale));
}
