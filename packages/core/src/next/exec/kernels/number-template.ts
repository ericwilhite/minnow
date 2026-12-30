/**
 * TO_CHAR over numbers: PostgreSQL's `NUM_processor` (formatting.c) for the pattern characters
 * `9 0 . , S MI FM` and literal spaces. The template is parsed once; a row's rounded digits go
 * into a scratch buffer and are walked with the pattern, byte by byte, into the output.
 */
import { roundDecimalCoefficient } from "../../numeric.js";
import type { DecimalData } from "../../vector/vector.js";
import { ExecutionError } from "../errors.js";
import { writeSmall } from "./digits.js";
import { writeAscii, writeInteger } from "./json-parts.js";
import { coefficientAt, scaleAt, smallCoefficient, specialAt } from "./numeric.js";

const ZERO = 48,
  NINE = 57,
  POINT = 46,
  COMMA = 44,
  SPACE = 32,
  PLUS = 43,
  MINUS = 45,
  HASH = 35;
/** The `MI` pattern; every other step is the byte of its character. */
const MI = 1;

/** Where the `S` of a template puts the sign: before the first digit or after the last. */
type SignPlace = "none" | "before" | "after";

export class NumberTemplate {
  /** The most bytes one row takes. */
  readonly bound: number;
  /** `9`, `0`, `.`, `,`, `MI`, or another character's UTF-8 bytes, one step each. */
  readonly #steps: Uint8Array;
  readonly #fill: boolean;
  /** Digit positions before and after the point. */
  readonly #whole: number;
  readonly #fraction: number;
  readonly #hasPoint: boolean;
  /** The first `0` before the point, −1 for none; and the digits up to the last `0` of all. */
  readonly #firstZero: number;
  readonly #lastZero: number;
  readonly #sign: SignPlace;
  readonly #hasMinus: boolean;
  /** The row's digits: `#digits[0 … #length)`, without a sign. */
  #digits: Uint8Array;
  #length = 0;
  #negative = false;

  constructor(template: string) {
    const steps: number[] = [];
    let whole = 0,
      fraction = 0,
      firstZero = -1,
      lastZero = 0,
      point = false,
      fill = false,
      minus = false,
      sign: SignPlace = "none",
      wholeBeforeSign = 0;
    const once = (what: string): never => {
      throw new ExecutionError(what, "MINNOW_SQL_SYNTAX", "42601");
    };
    for (let k = 0; k < template.length; k++) {
      const c = template.charAt(k),
        two = template.slice(k, k + 2).toUpperCase();
      if (two === "FM") {
        fill = true;
        k++;
      } else if (two === "MI") {
        if (sign !== "none") once('cannot use "S" and "PL"/"MI"/"SG"/"PR" together');
        minus = true;
        steps.push(MI);
        k++;
      } else if (c === "9" || c === "0") {
        if (c === "0" && firstZero < 0 && !point) firstZero = whole;
        if (point) fraction++;
        else whole++;
        if (c === "0") lastZero = whole + fraction;
        steps.push(c.charCodeAt(0));
      } else if (c === ".") {
        if (point) once("multiple decimal points");
        point = true;
        steps.push(POINT);
      } else if (c === "S" || c === "s") {
        if (sign !== "none") once('cannot use "S" twice');
        if (minus) once('cannot use "S" and "PL"/"MI"/"SG"/"PR" together');
        sign = point ? "after" : "before";
        wholeBeforeSign = whole;
      } else if (c === "," || /\s/u.test(c)) {
        for (const byte of new TextEncoder().encode(c)) steps.push(byte);
      } else
        throw new ExecutionError(
          `TO_CHAR does not support the "${c}" numeric template element`,
          "MINNOW_INVALID_PARAMETER",
          "22023",
        );
    }
    // An `S` after every digit before the point follows the number.
    if (sign === "before" && wholeBeforeSign === whole) sign = "after";
    this.#steps = Uint8Array.from(steps);
    this.#whole = whole;
    this.#fraction = fraction;
    this.#hasPoint = point;
    this.#fill = fill;
    this.#firstZero = firstZero;
    this.#lastZero = lastZero;
    this.#sign = sign;
    this.#hasMinus = minus;
    this.bound = steps.length + 2;
    this.#digits = new Uint8Array(Math.max(64, whole + fraction + 8));
  }
  /** Room for `length` digits; the old ones are not kept. */
  #room(length: number): Uint8Array {
    if (this.#digits.length < length) this.#digits = new Uint8Array(length);
    return this.#digits;
  }
  #text(text: string): void {
    this.#length = writeAscii(text, this.#room(text.length), 0);
  }
  /** `units` of 10^-`fraction` within ±2^53, with every digit of the fraction. */
  #scaled(units: number, fraction: number): void {
    const digits = this.#room(this.#fraction + 24);
    this.#negative = units < 0;
    const magnitude = Math.abs(units),
      unit = 10 ** fraction;
    let whole = Math.floor(magnitude / unit),
      rest = magnitude - whole * unit;
    // The quotient can round up to the next integer.
    if (rest < 0) {
      whole--;
      rest += unit;
    }
    let at = writeInteger(whole, digits, 0);
    if (this.#fraction > 0) {
      digits[at++] = POINT;
      if (fraction > 9) {
        const high = Math.floor(rest / 1e9);
        at = writeSmall(high, fraction - 9, digits, at);
        at = writeSmall(rest - high * 1e9, 9, digits, at);
      } else if (fraction > 0) at = writeSmall(rest, fraction, digits, at);
      const end = at + this.#fraction - fraction;
      digits.fill(ZERO, at, end);
      at = end;
    }
    this.#length = at;
  }
  /** An integer: digits, and zeros for the template's fraction. */
  integer(value: number, out: Uint8Array, at: number): number {
    this.#scaled(value, 0);
    return this.#write(this.#fraction, out, at);
  }
  bigint(value: bigint, out: Uint8Array, at: number): number {
    return this.#exact(value, 0, out, at);
  }
  decimal(data: DecimalData, slot: number, out: Uint8Array, at: number): number {
    const special = specialAt(data, slot);
    if (special !== 0) {
      this.#negative = special === 3;
      this.#text(special === 1 ? "NaN" : "Infinity");
      return this.#write(this.#fraction, out, at);
    }
    const scale = scaleAt(data, slot),
      small = smallCoefficient(data, slot),
      kept = Math.min(scale, this.#fraction);
    // Half away from zero, as NUMERIC rounds. Both the divisor and the remainder are exact.
    if (scale <= 15 && !Number.isNaN(small)) {
      const unit = 10 ** (scale - kept),
        magnitude = Math.abs(small);
      let units = Math.floor(magnitude / unit),
        rest = magnitude - units * unit;
      if (rest < 0) {
        units--;
        rest += unit;
      }
      if (2 * rest >= unit && unit > 1) units++;
      this.#scaled(small < 0 ? -units : units, kept);
      return this.#write(this.#fraction, out, at);
    }
    return this.#exact(coefficientAt(data, slot), scale, out, at);
  }
  #exact(coefficient: bigint, scale: number, out: Uint8Array, at: number): number {
    const kept = Math.min(scale, this.#fraction),
      magnitude = coefficient < 0n ? -coefficient : coefficient,
      units = scale > kept ? roundDecimalCoefficient(magnitude, scale, kept) : magnitude;
    this.#negative = coefficient < 0n && units !== 0n;
    const digits = units.toString().padStart(kept + 1, "0"),
      cut = digits.length - kept,
      fraction = digits.slice(cut).padEnd(this.#fraction, "0");
    this.#text(fraction === "" ? digits : `${digits.slice(0, cut)}.${fraction}`);
    return this.#write(this.#fraction, out, at);
  }
  /** `precision`: the decimal digits a REAL (6) or DOUBLE PRECISION (15) shows. */
  float(value: number, precision: number, out: Uint8Array, at: number): number {
    this.#negative = value < 0 || Object.is(value, -0);
    if (!Number.isFinite(value)) {
      this.#text(Number.isNaN(value) ? "NaN" : "Infinity");
      return this.#write(Math.max(0, Math.min(this.#fraction, precision - this.#length)), out, at);
    }
    const magnitude = Math.abs(value),
      // PostgreSQL counts the digits of the rounded integer.
      whole = magnitude < 9 ? 1 : printed(magnitude, 0).length,
      fraction = Math.max(0, Math.min(this.#fraction, precision - whole));
    this.#text(printed(magnitude, fraction));
    return this.#write(fraction, out, at);
  }

  /** The digits through the pattern; `fraction` is the digits the number has after its point. */
  #write(fraction: number, out: Uint8Array, at: number): number {
    const steps = this.#steps,
      fill = this.#fill,
      whole = this.#whole,
      firstZero = this.#firstZero,
      sign = this.#sign,
      negative = this.#negative;
    let digits = this.#digits,
      length = this.#length;
    const point = digits.indexOf(POINT),
      wholeLength = point < 0 || point >= length ? length : point;
    if (wholeLength > whole) {
      // Too wide for the pattern: `#` for every digit.
      length = whole + fraction + 1;
      digits = this.#room(length);
      digits.fill(HASH, 0, length);
      digits[whole] = POINT;
    }
    const blanks = Math.max(0, whole - wholeLength);
    let relevant = -1;
    if (fill && this.#hasPoint) {
      // FM drops the fraction's last zeros, but none a `0` of the pattern holds.
      const from = digits.subarray(0, length).indexOf(POINT);
      if (from >= 0) {
        relevant = from;
        for (let k = from + 1; k < length; k++) if (digits[k] !== ZERO) relevant = k;
        if (this.#lastZero > blanks)
          relevant = Math.max(relevant, Math.min(length - 1, this.#lastZero - blanks));
      }
    }
    const bareRelevant = relevant >= 0 && digits[relevant] === POINT;
    let signed = this.#hasMinus || (!negative && fill && sign === "none");
    let count = fraction + whole - 1;
    if (!signed && blanks === 0) count++;
    const end = count + (blanks > 0 ? 1 : 0) + (this.#hasPoint ? 1 : 0);
    /** Whether a digit is written already: a comma follows only one. */
    let started = false,
      read = 0,
      current = 0;
    for (const step of steps) {
      if (step === MI) {
        if (negative) out[at++] = MINUS;
        else if (!fill) out[at++] = SPACE;
        continue;
      }
      if (step === COMMA) {
        if (started) out[at++] = COMMA;
        else if (!fill) out[at++] = SPACE;
        continue;
      }
      if (step !== ZERO && step !== NINE && step !== POINT) {
        out[at++] = step;
        continue;
      }
      const zero = firstZero >= 0,
        padding = current < blanks,
        // `9.9` writes no zero before the point.
        bare = !zero && read === 0 && digits[0] === ZERO && fraction !== 0;
      if (!signed && (!padding || (zero && firstZero === current)) && (!bare || bareRelevant)) {
        if (sign === "before") {
          out[at++] = negative ? MINUS : PLUS;
          signed = true;
        } else if (sign === "none") {
          if (negative) out[at++] = MINUS;
          else if (!fill) out[at++] = SPACE;
          signed = true;
        }
      }
      if (padding) {
        if (zero && firstZero <= current) {
          out[at++] = ZERO;
          started = true;
        } else if (!fill) out[at++] = SPACE;
      } else {
        // PostgreSQL writes the end of its string here, and the result ends with it.
        if (read >= length && !(relevant >= 0 && read > relevant && step !== ZERO)) return at;
        const digit = read < length ? (digits[read] ?? 0) : 0;
        if (digit === POINT) out[at++] = POINT;
        else if (relevant >= 0 && read > relevant && step !== ZERO) {
          // Dropped.
        } else if (bare) {
          if (!fill) out[at++] = SPACE;
          else if (bareRelevant) out[at++] = ZERO;
        } else {
          out[at++] = digit;
          started = true;
        }
        if (read < length) read++;
      }
      const last = relevant >= 0 && relevant === read ? current : end;
      if (current + 1 === last && sign === "after") out[at++] = negative ? MINUS : PLUS;
      current++;
    }
    return at;
  }
}

/** `%.{fraction}f` of a finite magnitude: the exact value, ties to even. */
function printed(magnitude: number, fraction: number): string {
  if (magnitude >= 1e21)
    return BigInt(magnitude).toString() + (fraction > 0 ? "." + "0".repeat(fraction) : "");
  const half = magnitude * 2 * 10 ** fraction;
  // An exact tie is an odd number of halves; `toFixed` rounds it up.
  if (!Number.isInteger(half) || half % 2 === 0) return magnitude.toFixed(fraction);
  const expansion = magnitude.toFixed(Math.min(fraction + 30, 100)),
    cut = expansion.length - 30;
  if (!/^50*$/u.test(expansion.slice(cut))) return magnitude.toFixed(fraction);
  const kept = expansion.slice(0, fraction === 0 ? cut - 1 : cut);
  return Number(kept.at(-1)) % 2 === 0 ? kept : magnitude.toFixed(fraction);
}
