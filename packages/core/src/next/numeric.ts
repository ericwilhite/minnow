/** NUMERIC values outside a vector: text input, rounding, typmod, conversion to and from floats. */
import { INT32_MAX, NUMERIC_MAX_SCALE, NUMERIC_MAX_WEIGHT_DIGITS } from "./types.js";

/** C's isspace (PostgreSQL's input functions skip these around a value). */
const SPACE = "[ \\t\\n\\v\\f\\r]*";
const DIGITS = "\\d(?:_?\\d)*";
const NUMERIC_TEXT = new RegExp(
  `^${SPACE}([+-]?)(?:0([xob])((?:_?[0-9a-f])+)|(?:(${DIGITS})(?:\\.(${DIGITS})?)?|\\.(${DIGITS}))(?:e([+-]?${DIGITS}))?|(nan|infinity|inf))${SPACE}$`,
  "iu",
);
const RADIX_DIGITS = { x: /^[0-9a-f]+$/iu, o: /^[0-7]+$/u, b: /^[01]+$/u } as const;

/** Digits after a 0x, 0o or 0b prefix (their underscores dropped), or null when one is not of
 * that base. */
function radixValue(prefix: string, digits: string): bigint | null {
  const plain = digits.replaceAll("_", "");
  if (!RADIX_DIGITS[prefix.toLowerCase() as keyof typeof RADIX_DIGITS].test(plain)) return null;
  return BigInt(`0${prefix.toLowerCase()}${plain}`);
}

/** The common spelling, a sign, digits, a point and an exponent with nothing around them: a
 * subset of NUMERIC_TEXT, read without its underscores, spaces and other forms. */
const PLAIN_DECIMAL = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/u;
/** Digits without their underscores. */
const plain = (digits: string | undefined) =>
  digits === undefined ? "" : digits.includes("_") ? digits.replaceAll("_", "") : digits;

/** A finite NUMERIC value: `coefficient × 10^−scale`, `scale` its display scale (dscale). */
export interface NumericValue {
  readonly coefficient: bigint;
  readonly scale: number;
}

/** 10^0 … 10^22: every one is exact in a double. */
const EXACT_POW10: readonly number[] = Array.from({ length: 23 }, (_, k) => 10 ** k);
const SAFE_BIG = BigInt(Number.MAX_SAFE_INTEGER);

/** Finite decimal to a float, correctly rounded through its exact decimal text. */
export function decimalToFloat(c: bigint, scale: number): number {
  if (c >= -SAFE_BIG && c <= SAFE_BIG && scale >= 0 && scale <= 22)
    return safeDecimalToFloat(Number(c), scale);
  return Number(scale === 0 ? c.toString() : `${c.toString()}e-${String(scale)}`);
}

/**
 * `decimalToFloat` for a safe-integer coefficient. When `|c| ≤ 2^53 − 1` and `0 ≤ scale ≤ 22`,
 * both `c` and `10^scale` are exact doubles, so one IEEE division is the correctly rounded
 * quotient (Clinger's fast path) and equals the parse of the decimal text. A zero coefficient is
 * +0, as the text "0" parses.
 */
export function safeDecimalToFloat(c: number, scale: number): number {
  if (c === 0) return 0;
  if (scale >= 0 && scale <= 22 && Math.abs(c) <= Number.MAX_SAFE_INTEGER)
    return scale === 0 ? c : c / (EXACT_POW10[scale] ?? 1);
  return Number(scale === 0 ? BigInt(c).toString() : `${BigInt(c).toString()}e-${String(scale)}`);
}

/** PostgreSQL float to NUMERIC: 15 digits for float8, 6 for float4, and exact ties to even. */
export function floatToDecimal(x: number, significant: number): NumericValue {
  const magnitude = Math.abs(x);
  const [mantissa = "0", exponentText] = magnitude.toPrecision(significant).split("e");
  const exponent = exponentText === undefined ? 0 : Number(exponentText);
  const [whole = "0", fraction = ""] = mantissa.split(".");
  let coefficient = BigInt(whole + fraction);
  let scale = fraction.length - exponent;

  // toPrecision rounds the exact binary value, but chooses the larger magnitude at a tie.
  // An odd result at its lower midpoint should be one unit smaller. A fractional midpoint
  // must cancel every factor of five to be binary, then the numerator fits exactly in 53 bits.
  if (coefficient % 2n !== 0n) {
    const midpoint = (2n * coefficient - 1n) * 5n;
    const places = scale + 1;
    if (places <= 0) {
      if (Number.isInteger(magnitude) && BigInt(magnitude) === midpoint * 10n ** BigInt(-places))
        coefficient--;
    } else {
      const fives = 5n ** BigInt(places);
      if (midpoint % fives === 0n && Number(midpoint / fives) * 2 ** -places === magnitude)
        coefficient--;
    }
  }
  while (scale > 0 && coefficient % 10n === 0n) {
    coefficient /= 10n;
    scale--;
  }
  if (scale < 0) {
    coefficient *= 10n ** BigInt(-scale);
    scale = 0;
  }
  return { coefficient: x < 0 ? -coefficient : coefficient, scale };
}

/** Round an exact NUMERIC coefficient to a lower scale, half away from zero. */
export function roundDecimalCoefficient(c: bigint, from: number, to: number): bigint {
  const divisor = 10n ** BigInt(from - to);
  const q = c / divisor;
  const r = c - q * divisor;
  const twice = (r < 0n ? -r : r) * 2n;
  return twice >= divisor ? q + (c < 0n ? -1n : 1n) : q;
}

/** Apply a NUMERIC typmod exactly, or return null on overflow. For negative scales, check
 * precision at the declared scale and return the coefficient at scale zero for storage. */
export function applyDecimalTypmod(
  c: bigint,
  scale: number,
  target: number | null,
  limit: bigint | null,
): bigint | null {
  if (target !== null && scale > target) c = roundDecimalCoefficient(c, scale, target);
  else if (target !== null && scale < target) c *= 10n ** BigInt(target - scale);
  if (limit !== null && (c < 0n ? -c : c) >= limit) return null;
  return target !== null && target < 0 ? c * 10n ** BigInt(-target) : c;
}

/**
 * NUMERIC's input (PostgreSQL 16+'s numeric_in, numeric.c): `NaN` (no sign), `Infinity` or
 * `-Infinity` (also spelled inf, any case), or a sign, digits, a point and an exponent, with an
 * underscore between digits, or a 0x, 0o or 0b integer, between C spaces. Its value, or the code
 * numeric_in refuses it with: 22P02 for the syntax; 22003 "value overflows numeric format" for an
 * exponent past INT32_MAX / 2 (set_var_from_str), a display scale past 16,383, or a nonzero value
 * with more than 131,072 digits before the point (make_result's int16 weight). A zero takes any
 * exponent. Constants (lower/coerce.ts) and parameters (exec/parameters.ts) alike.
 *
 * Limit: numeric_in reports an exponent past INT32_MAX / 2, and a 0x, 0o or 0b integer past
 * NUMERIC_WEIGHT_MAX (set_var_from_non_decimal_integer_str), while it scans, so `1e1073741824x`, and
 * the hex of 10^131072 followed by `x`, are 22003 there and 22P02 here.
 */
export function numericInput(
  text: string,
): NumericValue | "NaN" | "Infinity" | "-Infinity" | "22P02" | "22003" {
  // The commonest spelling, a sign and at most 15 digits around one point, read as an exact
  // integer: below 10^15 every digit string is a safe integer, and its weight and scale are
  // far inside numeric_in's range. Anything else takes the general reading below.
  const length = text.length;
  if (length > 0 && length <= 17) {
    let at = 0;
    const first = text.charCodeAt(0);
    if (first === 45 || first === 43) at = 1; // - +
    let coefficient = 0;
    let digits = 0;
    let point = -1;
    for (; at < length; at++) {
      const code = text.charCodeAt(at);
      if (code >= 48 && code <= 57) {
        coefficient = coefficient * 10 + (code - 48);
        digits++;
      } else if (code === 46 && point === -1) point = at;
      else break;
    }
    if (at === length && digits > 0 && digits <= 15) {
      const scale = point === -1 ? 0 : length - point - 1;
      return { coefficient: BigInt(first === 45 ? -coefficient : coefficient), scale };
    }
  }
  const simple = PLAIN_DECIMAL.exec(text);
  if (simple !== null && (simple[2] !== "" || (simple[3] ?? "") !== ""))
    return decimalValue(
      simple[1] === "-",
      simple[2] ?? "",
      simple[3] ?? "",
      simple[4] === undefined ? 0 : Number(simple[4]),
    );
  const match = NUMERIC_TEXT.exec(text);
  if (match === null) return "22P02";
  const [, sign = "", prefix, radixDigits, whole, point, fractionOnly, exponentText, special] =
    match;
  const negative = sign === "-";
  if (special !== undefined) {
    if (special.toLowerCase() === "nan") return sign === "" ? "NaN" : "22P02";
    return negative ? "-Infinity" : "Infinity";
  }
  if (prefix !== undefined) {
    const value = radixValue(prefix, radixDigits ?? "");
    if (value === null) return "22P02";
    if (String(value).length > NUMERIC_MAX_WEIGHT_DIGITS) return "22003";
    return { coefficient: negative ? -value : value, scale: 0 };
  }
  const exponent = exponentText === undefined ? 0 : Number(plain(exponentText));
  return decimalValue(negative, plain(whole), plain(point ?? fractionOnly), exponent);
}

/** `±integral.fraction × 10^exponent` (decimal digits), or 22003 past numeric_in's range. */
function decimalValue(
  negative: boolean,
  integral: string,
  fraction: string,
  exponent: number,
): NumericValue | "22003" {
  if (Math.abs(exponent) > INT32_MAX >>> 1) return "22003";
  const digits = integral + fraction;
  const scale = Math.max(0, fraction.length - exponent);
  if (scale > NUMERIC_MAX_SCALE) return "22003";
  const first = digits.search(/[1-9]/u);
  if (first === -1) return { coefficient: 0n, scale };
  // The first nonzero digit's power of ten: a weight past 32,767 base-10,000 digits overflows.
  if (integral.length - first + exponent > NUMERIC_MAX_WEIGHT_DIGITS) return "22003";
  let coefficient = BigInt(digits);
  if (exponent > fraction.length) coefficient *= 10n ** BigInt(exponent - fraction.length);
  return { coefficient: negative ? -coefficient : coefficient, scale };
}
