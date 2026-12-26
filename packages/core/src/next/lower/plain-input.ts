/**
 * Constants whose type surely reads them, told by their text alone. A quoted constant is read while
 * its statement is analysed (coerce.ts `inputCast`), and again where a row takes it. For the plain
 * spellings, which an INSERT of many rows has thousands of, the first reading only has to say that
 * the second one will not fail. Everything else is left to the type's own cast.
 */
import type { PhysicalType } from "../types.js";
import { coefficientAt, scaleAt, specialAt, type DecimalData } from "../vector/vector.js";

/** Whether `text` is surely an input of `type`. False only means that the cast has to say. */
export function plainInput(text: string, type: PhysicalType): boolean {
  switch (type.kind) {
    case "date":
      return text.length === 10 && plainDate(text);
    case "time":
      return text !== "" && plainTime(text, 0) === text.length;
    case "timestamp": {
      if (!plainDate(text)) return false;
      if (text.length === 10) return true;
      const separator = text.charCodeAt(10);
      if (separator !== SPACE && separator !== LETTER_T) return false;
      const end = plainTime(text, 11);
      return end === text.length || (end > 0 && type.zoned && plainZone(text, end));
    }
    case "text":
      // (Characters are at most as many as the string's code units.)
      return type.maxLength === undefined || text.length <= type.maxLength;
    case "float32":
    case "float64":
      return text.length <= 15 && /^-?\d+(?:\.\d+)?$/u.test(text);
    default:
      return false;
  }
}

/** Whether `coefficient` · 10^-`scale` surely fits NUMERIC(`precision`, `to`). */
export function plainNumeric(
  coefficient: bigint,
  scale: number,
  { precision, scale: to }: { readonly precision: number | null; readonly scale: number | null },
): boolean {
  if (precision === null || to === null || to < 0) return false;
  // Where digits are rounded away, one place is left for what they carry.
  const places = scale > to ? precision - to - 1 + scale : precision - to + scale;
  if (places < 1) return false;
  const value = Number(coefficient);
  return Number.isSafeInteger(value) && (places > 15 || Math.abs(value) < 10 ** places);
}

/** The same of a NUMERIC constant's own value. */
export const plainDecimal = (
  data: DecimalData,
  type: { readonly precision: number | null; readonly scale: number | null },
): boolean =>
  specialAt(data, 0) === 0 && plainNumeric(coefficientAt(data, 0), scaleAt(data, 0), type);

const SPACE = 32;
const PLUS = 43;
const MINUS = 45;
const POINT = 46;
const COLON = 58;
const LETTER_T = 84;
const LETTER_Z = 90;

/** The number that `count` digits write at `at`, or -1. */
function digits(text: string, at: number, count: number): number {
  let value = 0;
  for (let k = at; k < at + count; k++) {
    const digit = text.charCodeAt(k) - 48;
    if (!(digit >= 0 && digit <= 9)) return -1;
    value = value * 10 + digit;
  }
  return value;
}

/** `YYYY-MM-DD` at the start of `text`; the 29th to 31st only where every such month has them. */
function plainDate(text: string): boolean {
  if (text.charCodeAt(4) !== MINUS || text.charCodeAt(7) !== MINUS) return false;
  const month = digits(text, 5, 2);
  const day = digits(text, 8, 2);
  if (digits(text, 0, 4) < 1 || month < 1 || month > 12 || day < 1) return false;
  return day <= 28 || (month !== 2 && (day <= 30 || (day === 31 && LONG_MONTHS.has(month))));
}
const LONG_MONTHS: ReadonlySet<number> = new Set([1, 3, 5, 7, 8, 10, 12]);

/** Where `HH:MM`, `HH:MM:SS` or `HH:MM:SS.` with one to six digits at `at` ends, or 0. */
function plainTime(text: string, at: number): number {
  const hour = digits(text, at, 2);
  const minute = digits(text, at + 3, 2);
  if (text.charCodeAt(at + 2) !== COLON || hour < 0 || hour > 23 || minute < 0 || minute > 59)
    return 0;
  if (text.charCodeAt(at + 5) !== COLON) return at + 5;
  const second = digits(text, at + 6, 2);
  if (second < 0 || second > 59) return 0;
  if (text.charCodeAt(at + 8) !== POINT) return at + 8;
  let end = at + 9;
  while (end < at + 15 && digits(text, end, 1) >= 0) end++;
  return end === at + 9 ? 0 : end;
}

/** `Z`, or a sign with `HH` or `HH:MM`, from `at` to the end. */
function plainZone(text: string, at: number): boolean {
  const first = text.charCodeAt(at);
  if (first === LETTER_Z) return text.length === at + 1;
  if (first !== PLUS && first !== MINUS) return false;
  const hour = digits(text, at + 1, 2);
  if (hour < 0 || hour > 14) return false;
  if (text.length === at + 3) return true;
  const minute = digits(text, at + 4, 2);
  return text.length === at + 6 && text.charCodeAt(at + 3) === COLON && minute >= 0 && minute < 60;
}
