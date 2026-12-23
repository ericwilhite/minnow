/**
 * Digits, and DATE and TIMESTAMP text, written for whole batches: no string, tuple or BigInt a row.
 * Dates take years 0001 to 9999 only. Anything else (BC, wider years, infinities, microseconds past 2^53) is
 * declined, and the caller uses `formatDate` or `formatSqlTimestamp`, which define the text.
 */
import { daysFromCivil } from "../../temporal.js";
import { DECLINED } from "./jsonb-canonical-sync.js";

export const FIRST_PLAIN_DAY = daysFromCivil(1, 1, 1);
export const LAST_PLAIN_DAY = daysFromCivil(9999, 12, 31);
export const DAY_MICROS = 86_400_000_000;
/** Days from 0000-03-01, where a year starts with March, to 2000-01-01. */
const MARCH_EPOCH = 730_425;
/** The most bytes these writers put: `2024-02-29 01:02:03.456789+00:00`. */
const PLAIN_TEXT = 32;

export function writeTwo(value: number, out: Uint8Array, at: number): number {
  const tens = (value / 10) | 0;
  out[at] = 48 + tens;
  out[at + 1] = 48 + value - 10 * tens;
  return at + 2;
}
/** The digits of an int32-sized value from 0 up, left-padded with zeros to `width`. */
export function writeSmall(value: number, width: number, out: Uint8Array, at: number): number {
  let digits = 1;
  for (let power = 10; power <= value; power *= 10) digits++;
  if (digits < width) digits = width;
  let rest = value | 0;
  for (let k = at + digits - 1; k >= at; k--) {
    const next = (rest / 10) | 0;
    out[k] = 48 + rest - 10 * next;
    rest = next;
  }
  return at + digits;
}
/** `YYYY-MM-DD`. The arithmetic is `civilFromDays`, in place. */
export function writeDate(days: number, out: Uint8Array, at: number): number {
  if (days < FIRST_PLAIN_DAY || days > LAST_PLAIN_DAY || out.length - at < PLAIN_TEXT)
    return DECLINED;
  const z = days + MARCH_EPOCH,
    era = (z / 146_097) | 0,
    doe = z - era * 146_097,
    yoe = ((doe - ((doe / 1460) | 0) + ((doe / 36_524) | 0) - ((doe / 146_096) | 0)) / 365) | 0,
    doy = doe - (365 * yoe + (yoe >> 2) - ((yoe / 100) | 0)),
    mp = ((5 * doy + 2) / 153) | 0,
    month = mp < 10 ? mp + 3 : mp - 9;
  at = writeSmall(yoe + era * 400 + (month <= 2 ? 1 : 0), 4, out, at);
  out[at++] = 45;
  at = writeTwo(month, out, at);
  out[at++] = 45;
  return writeTwo(doy - (((153 * mp + 2) / 5) | 0) + 1, out, at);
}
/**
 * The day of `micros`, a safe integer. The quotient is below 2^17, so doubles there lie 2^-36
 * apart, and a microsecond of a day is 0.79 of that: it never rounds up to the next day.
 */
export const dayOf = (micros: number): number => Math.floor(micros / DAY_MICROS);
/** `YYYY-MM-DD HH:MM:SS[.ffffff]`, with `T` for the space in JSON; no time zone. */
export function writeTimestamp(
  micros: number,
  between: number,
  out: Uint8Array,
  at: number,
): number {
  const day = dayOf(micros),
    start = writeDate(day, out, at);
  if (start < 0) return start;
  const rest = micros - day * DAY_MICROS,
    seconds = Math.floor(rest / 1_000_000);
  let fraction = rest - seconds * 1_000_000;
  at = start;
  out[at++] = between;
  at = writeTwo((seconds / 3600) | 0, out, at);
  out[at++] = 58;
  at = writeTwo(((seconds / 60) | 0) % 60, out, at);
  out[at++] = 58;
  at = writeTwo(seconds % 60, out, at);
  if (fraction === 0) return at;
  let width = 6;
  for (; fraction % 10 === 0; width--) fraction /= 10;
  out[at++] = 46;
  return writeSmall(fraction, width, out, at);
}
