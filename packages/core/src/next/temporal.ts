/**
 * DATE, TIMESTAMP and TIMESTAMPTZ representation and text.
 *
 * Stored values use PostgreSQL's epoch, 2000-01-01 00:00:00 UTC, so the whole PostgreSQL range
 * is exact in int32 days and int64 microseconds:
 * - DATE: int32 days since 2000-01-01; finite range 4714-11-24 BC … 5874897-12-31;
 *   `-infinity` / `infinity` are INT32_MIN / INT32_MAX (PostgreSQL's DATEVAL_NOBEGIN / NOEND).
 * - TIMESTAMP[TZ]: int64 µs since 2000-01-01 UTC; finite range [TIMESTAMP_MIN, TIMESTAMP_END);
 *   `-infinity` / `infinity` are INT64_MIN / INT64_MAX (DT_NOBEGIN / DT_NOEND).
 * - Infinities are never in the f64 fast path: a page or batch holding one uses BigInt64Array
 *   (`timestampSafeRange`). Kernels test the two sentinels before arithmetic.
 *
 * Years are astronomical in ISO text (0000 is 1 BC, −0001 is 2 BC) and PostgreSQL-style ("BC")
 * in DATE text. Calendar is proleptic Gregorian, as in PostgreSQL.
 */
import { markMinnowError, type MinnowError } from "../minnow-error.js";
import { dateMilliseconds } from "../date-value.js";
import { INT32_MAX, INT32_MIN, INT64_MAX, INT64_MIN, MICROS_PER_DAY } from "./types.js";

/** Days from 1970-01-01 to 2000-01-01. */
export const PG_EPOCH_UNIX_DAYS = 10_957;
export const MICROS_PER_DAY_BIG = 86_400_000_000n;
/** µs from 1970-01-01 to 2000-01-01. */
export const PG_EPOCH_UNIX_MICROS = 946_684_800_000_000n;

export const DATE_NEG_INFINITY = INT32_MIN;
export const DATE_POS_INFINITY = INT32_MAX;
export const TIMESTAMP_NEG_INFINITY = INT64_MIN;
export const TIMESTAMP_POS_INFINITY = INT64_MAX;
/** First finite timestamp: 4714-11-24 00:00:00 BC (Julian day 0). */
export const TIMESTAMP_MIN = -211_813_488_000_000_000n;
/** One past the last finite timestamp: 294277-01-01 00:00:00. */
export const TIMESTAMP_END = 9_223_371_331_200_000_000n;
/** First and last finite dates (days since 2000-01-01). */
export const DATE_MIN = -2_451_545;
export const DATE_MAX = 2_145_031_948;

const MAX_SAFE_BIG = BigInt(Number.MAX_SAFE_INTEGER);

/**
 * Whether a page or batch with these exact bounds may use the Float64Array representation:
 * both finite (no sentinel) and within ±(2^53 − 1). Covers roughly 1715–2285.
 */
export function timestampSafeRange(min: bigint, max: bigint): boolean {
  return (
    min !== TIMESTAMP_NEG_INFINITY &&
    max !== TIMESTAMP_POS_INFINITY &&
    min >= -MAX_SAFE_BIG &&
    max <= MAX_SAFE_BIG
  );
}

/** Days since 2000-01-01 → [astronomical year, month, day] (H. Hinnant's civil_from_days). */
export function civilFromDays(days: number): readonly [number, number, number] {
  const z = days + PG_EPOCH_UNIX_DAYS + 719_468;
  const era = Math.floor(z / 146_097);
  const doe = z - era * 146_097;
  const yoe = Math.floor(
    (doe - Math.floor(doe / 1460) + Math.floor(doe / 36_524) - Math.floor(doe / 146_096)) / 365,
  );
  const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
  const mp = Math.floor((5 * doy + 2) / 153);
  const day = doy - Math.floor((153 * mp + 2) / 5) + 1;
  const month = mp < 10 ? mp + 3 : mp - 9;
  return [yoe + era * 400 + (month <= 2 ? 1 : 0), month, day];
}

/** [astronomical year, month, day] → days since 2000-01-01 (days_from_civil). */
export function daysFromCivil(year: number, month: number, day: number): number {
  const y = month <= 2 ? year - 1 : year;
  const era = Math.floor(y / 400);
  const yoe = y - era * 400;
  const doy = Math.floor((153 * (month + (month > 2 ? -3 : 9)) + 2) / 5) + day - 1;
  const doe = yoe * 365 + Math.floor(yoe / 4) - Math.floor(yoe / 100) + doy;
  return era * 146_097 + doe - 719_468 - PG_EPOCH_UNIX_DAYS;
}

const pad = (value: number, width: number): string => String(value).padStart(width, "0");

/** Days since 2000-01-01 as the DATE text PostgreSQL writes: `2024-02-29`, `0044-03-15 BC`, `infinity`. */
export function formatDate(days: number): string {
  if (days === DATE_POS_INFINITY) return "infinity";
  if (days === DATE_NEG_INFINITY) return "-infinity";
  const [year, month, day] = civilFromDays(days);
  const bc = year <= 0;
  return `${pad(bc ? 1 - year : year, 4)}-${pad(month, 2)}-${pad(day, 2)}${bc ? " BC" : ""}`;
}

/** Malformed datetime text, distinct from fields or values outside their valid range. */
export class DatetimeSyntaxError extends RangeError implements MinnowError {
  static {
    markMinnowError(this);
  }
  readonly code = "MINNOW_DATETIME_SYNTAX";
  /** PostgreSQL's invalid_datetime_format. */
  readonly sqlState = "22007";
  override readonly name = "DatetimeSyntaxError";
  constructor(type: "date" | "timestamp" | "timestamp with time zone" | "interval", text: string) {
    // PostgreSQL quotes the UTF-8 it received. Unicode mode matches lone surrogates only.
    super(`invalid input syntax for type ${type}: "${text.replace(/\p{Surrogate}/gu, "\uFFFD")}"`);
  }
}

/**
 * DATE text (`2024-02-29`, `0044-03-15 BC`, `infinity`) as days since 2000-01-01. Throws
 * `DatetimeSyntaxError` for other text, and `RangeError` for a date that does not exist.
 */
export function parseDate(value: string): number {
  if (/^\s*\+?infinity\s*$/iu.test(value)) return DATE_POS_INFINITY;
  if (/^\s*-infinity\s*$/iu.test(value)) return DATE_NEG_INFINITY;
  const m = /^(\d+)-(\d{2})-(\d{2})(?:\s+(BC))?$/iu.exec(value.trim());
  if (m === null) throw new DatetimeSyntaxError("date", value);
  const y = Number(m[1]);
  const year = m[4] === undefined ? y : 1 - y;
  const month = Number(m[2]),
    day = Number(m[3]);
  const days = daysFromCivil(year, month, day);
  const civil = civilFromDays(days);
  if (
    y === 0 ||
    !Number.isSafeInteger(y) ||
    month < 1 ||
    month > 12 ||
    day < 1 ||
    civil[0] !== year ||
    civil[1] !== month ||
    civil[2] !== day ||
    days < DATE_MIN ||
    days > DATE_MAX
  )
    throw new RangeError("date is out of range");
  return days;
}

function isoYear(year: number): string {
  if (year >= 0 && year <= 9999) return pad(year, 4);
  return `${year < 0 ? "-" : "+"}${pad(Math.abs(year), 6)}`;
}

/**
 * Microseconds since 2000-01-01T00:00:00Z as ISO 8601 with exactly six fraction digits,
 * `2024-01-02T03:04:05.123456Z` for `TIMESTAMPTZ` (an instant, shown in UTC) and the same without
 * `Z` for `TIMESTAMP` (a wall-clock time with no zone). Years outside 0000–9999 use ISO's expanded
 * form (`+012345`, `-000044`); years are astronomical. Infinities are `infinity` / `-infinity`.
 */
export function formatTimestamp(micros: bigint, zoned: boolean): string {
  if (micros === TIMESTAMP_POS_INFINITY) return "infinity";
  if (micros === TIMESTAMP_NEG_INFINITY) return "-infinity";
  let days = micros / MICROS_PER_DAY_BIG;
  let rest = micros % MICROS_PER_DAY_BIG;
  if (rest < 0n) {
    rest += MICROS_PER_DAY_BIG;
    days -= 1n;
  }
  return timestampText(Number(days), Number(rest), zoned);
}

/**
 * `formatTimestamp` for the `repr: "safe"` form (vector.ts `Int64Values`): an integer within
 * ±(2^53 − 1), never a temporal infinity. Plain number arithmetic, no BigInt per value: every
 * product and difference below stays an exact integer, and the floor of the quotient is corrected
 * when rounding lands it on the wrong side of a day boundary.
 */
export function formatSafeTimestamp(micros: number, zoned: boolean): string {
  let days = Math.floor(micros / MICROS_PER_DAY);
  let rest = micros - days * MICROS_PER_DAY;
  if (rest < 0) {
    rest += MICROS_PER_DAY;
    days -= 1;
  } else if (rest >= MICROS_PER_DAY) {
    rest -= MICROS_PER_DAY;
    days += 1;
  }
  return timestampText(days, rest, zoned);
}

const pad2 = (value: number): string => (value < 10 ? `0${String(value)}` : String(value));

let cachedDays = Number.NaN;
let cachedYear = 0;
let cachedMonth = 0;
let cachedDayOfMonth = 0;

function timestampText(days: number, time: number, zoned: boolean): string {
  let year: number, month: number, day: number;
  if (days === cachedDays) {
    year = cachedYear;
    month = cachedMonth;
    day = cachedDayOfMonth;
  } else {
    [year, month, day] = civilFromDays(days);
    cachedDays = days;
    cachedYear = year;
    cachedMonth = month;
    cachedDayOfMonth = day;
  }
  const fraction = time % 1_000_000;
  const seconds = (time - fraction) / 1_000_000;
  if (year >= 1 && year <= 9999) {
    const y0 = (year / 1000) | 0;
    const y1 = ((year / 100) | 0) % 10;
    const y2 = ((year / 10) | 0) % 10;
    const y3 = year % 10;
    const hour = (seconds / 3600) | 0;
    const rem = seconds - hour * 3600;
    const minute = (rem / 60) | 0;
    const second = rem - minute * 60;
    const fHi = (fraction / 10000) | 0;
    const fRem = fraction - fHi * 10000;
    const fMid = (fRem / 100) | 0;
    const fLo = fRem - fMid * 100;
    // Flat one-byte string directly without temporary array or ConsString tree.
    return zoned
      ? String.fromCharCode(
          48 + y0,
          48 + y1,
          48 + y2,
          48 + y3,
          45,
          48 + ((month / 10) | 0),
          48 + (month % 10),
          45,
          48 + ((day / 10) | 0),
          48 + (day % 10),
          84,
          48 + ((hour / 10) | 0),
          48 + (hour % 10),
          58,
          48 + ((minute / 10) | 0),
          48 + (minute % 10),
          58,
          48 + ((second / 10) | 0),
          48 + (second % 10),
          46,
          48 + ((fHi / 10) | 0),
          48 + (fHi % 10),
          48 + ((fMid / 10) | 0),
          48 + (fMid % 10),
          48 + ((fLo / 10) | 0),
          48 + (fLo % 10),
          90,
        )
      : String.fromCharCode(
          48 + y0,
          48 + y1,
          48 + y2,
          48 + y3,
          45,
          48 + ((month / 10) | 0),
          48 + (month % 10),
          45,
          48 + ((day / 10) | 0),
          48 + (day % 10),
          84,
          48 + ((hour / 10) | 0),
          48 + (hour % 10),
          58,
          48 + ((minute / 10) | 0),
          48 + (minute % 10),
          58,
          48 + ((second / 10) | 0),
          48 + (second % 10),
          46,
          48 + ((fHi / 10) | 0),
          48 + (fHi % 10),
          48 + ((fMid / 10) | 0),
          48 + (fMid % 10),
          48 + ((fLo / 10) | 0),
          48 + (fLo % 10),
        );
  }
  // Joined at once: V8 keeps a longer template as a tree of its pieces, three times the size.
  return [
    isoYear(year),
    "-",
    pad2(month),
    "-",
    pad2(day),
    "T",
    pad2(Math.floor(seconds / 3600)),
    ":",
    pad2(Math.floor(seconds / 60) % 60),
    ":",
    pad2(seconds % 60),
    ".",
    pad(fraction, 6),
    zoned ? "Z" : "",
  ].join("");
}

const ISO =
  /^([+-]\d{6}|\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?(Z|[+-]00(?::?00)?)?$/u;

/**
 * Timestamp text as microseconds since 2000-01-01T00:00:00Z: the forms `formatTimestamp` writes,
 * plus a space separator, 1–6 fraction digits, and `+00` / `+00:00` for UTC. Returns null for
 * anything else or an out-of-range value.
 */
export function parseTimestamp(text: string): bigint | null {
  if (text === "infinity") return TIMESTAMP_POS_INFINITY;
  if (text === "-infinity") return TIMESTAMP_NEG_INFINITY;
  const match = ISO.exec(text);
  if (match === null) return null;
  const [, y, mo, d, h, mi, s, f] = match;
  const year = Number(y);
  const month = Number(mo);
  const day = Number(d);
  const hour = Number(h);
  const minute = Number(mi);
  const second = Number(s);
  if (month < 1 || month > 12 || day < 1 || hour > 23 || minute > 59 || second > 59) return null;
  const days = daysFromCivil(year, month, day);
  if (civilFromDays(days)[2] !== day) return null;
  const fraction = BigInt((f ?? "").padEnd(6, "0"));
  const micros =
    BigInt(days) * MICROS_PER_DAY_BIG +
    BigInt((hour * 3600 + minute * 60 + second) * 1_000_000) +
    fraction;
  return micros >= TIMESTAMP_MIN && micros < TIMESTAMP_END ? micros : null;
}

/** A `Date` as microseconds since 2000-01-01T00:00:00Z. Throws `RangeError` for an invalid `Date`. */
export function timestampFromDate(date: Date): bigint {
  const millis = dateMilliseconds(date);
  if (!Number.isFinite(millis)) throw new RangeError("Invalid Date");
  return BigInt(millis) * 1000n - PG_EPOCH_UNIX_MICROS;
}

/**
 * Microseconds since 2000-01-01T00:00:00Z as milliseconds since 1970 (rounded down), for
 * `new Date(…)`. The infinities have no `Date`: test for them first.
 */
export function unixMillisFromTimestamp(micros: bigint): number {
  const unix = micros + PG_EPOCH_UNIX_MICROS;
  const millis = unix / 1000n - (unix % 1000n < 0n ? 1n : 0n);
  return Number(millis);
}

const INTERVAL_TIME_FIELD = /([+-]?)(\d+):(\d{2})(?::(\d{2})(?:\.(\d+))?)?/gy;
const INTERVAL_UNIT_FIELD = /([+-]?(?:\d+\.?\d*|\.\d+))\s*([a-z]+)/gy;
const INTERVAL_BARE_NUMBER = /^([+-]?(?:\d+\.?\d*|\.\d+))$/u;
const INTERVAL_UNITS: ReadonlyMap<
  string,
  { readonly months?: number; readonly days?: number; readonly usecs?: number }
> = new Map([
  ["millennia", { months: 12000 }],
  ["millennium", { months: 12000 }],
  ["mil", { months: 12000 }],
  ["mils", { months: 12000 }],
  ["centuries", { months: 1200 }],
  ["century", { months: 1200 }],
  ["cent", { months: 1200 }],
  ["c", { months: 1200 }],
  ["decades", { months: 120 }],
  ["decade", { months: 120 }],
  ["dec", { months: 120 }],
  ["decs", { months: 120 }],
  ["years", { months: 12 }],
  ["year", { months: 12 }],
  ["yr", { months: 12 }],
  ["yrs", { months: 12 }],
  ["y", { months: 12 }],
  ["months", { months: 1 }],
  ["month", { months: 1 }],
  ["mons", { months: 1 }],
  ["mon", { months: 1 }],
  ["weeks", { days: 7 }],
  ["week", { days: 7 }],
  ["w", { days: 7 }],
  ["days", { days: 1 }],
  ["day", { days: 1 }],
  ["d", { days: 1 }],
  ["hours", { usecs: 3_600_000_000 }],
  ["hour", { usecs: 3_600_000_000 }],
  ["hrs", { usecs: 3_600_000_000 }],
  ["hr", { usecs: 3_600_000_000 }],
  ["h", { usecs: 3_600_000_000 }],
  ["minutes", { usecs: 60_000_000 }],
  ["minute", { usecs: 60_000_000 }],
  ["mins", { usecs: 60_000_000 }],
  ["min", { usecs: 60_000_000 }],
  ["m", { usecs: 60_000_000 }],
  ["seconds", { usecs: 1_000_000 }],
  ["second", { usecs: 1_000_000 }],
  ["secs", { usecs: 1_000_000 }],
  ["sec", { usecs: 1_000_000 }],
  ["s", { usecs: 1_000_000 }],
  ["milliseconds", { usecs: 1_000 }],
  ["millisecond", { usecs: 1_000 }],
  ["msecs", { usecs: 1_000 }],
  ["msec", { usecs: 1_000 }],
  ["ms", { usecs: 1_000 }],
  ["microseconds", { usecs: 1 }],
  ["microsecond", { usecs: 1 }],
  ["usecs", { usecs: 1 }],
  ["usec", { usecs: 1 }],
  ["us", { usecs: 1 }],
]);

function roundIntervalFracMicros(fracRaw: string): number {
  if (fracRaw.length === 0) return 0;
  let frac = Number(fracRaw.slice(0, 6).padEnd(6, "0"));
  if (fracRaw.length > 6) {
    const d6 = Number(fracRaw[6]);
    const tailNonZero = /[1-9]/.test(fracRaw.slice(7));
    if (d6 > 5 || (d6 === 5 && (tailNonZero || (frac & 1) === 1))) frac++;
  }
  return frac;
}

/** Exact decimal-string * BigInt scale with half-to-even rounding (supports > 2^53 µs). */
function scaleDecimalTextBigInt(numText: string, factor: bigint): bigint {
  let s = numText;
  let neg = false;
  if (s.startsWith("-")) {
    neg = true;
    s = s.slice(1);
  } else if (s.startsWith("+")) {
    s = s.slice(1);
  }
  const dot = s.indexOf(".");
  const intStr = dot === -1 ? s : s.slice(0, dot);
  const fracStr = dot === -1 ? "" : s.slice(dot + 1);
  let res = (intStr.length > 0 ? BigInt(intStr) : 0n) * factor;
  if (fracStr.length > 0) {
    const den = 10n ** BigInt(fracStr.length);
    const num = BigInt(fracStr) * factor;
    const q = num / den;
    const r = num % den;
    const twice = r * 2n;
    res += twice > den || (twice === den && (q & 1n) === 1n) ? q + 1n : q;
  }
  return neg ? -res : res;
}

/**
 * Shared PostgreSQL interval text parser (ISO 8601, Postgres verbose, HMS, bare seconds,
 * infinity). Returns `"overflow"` on field overflow and throws `DatetimeSyntaxError` (`22007`)
 * on malformed text, so both `lower/` and `exec/` share one implementation without layering cycles.
 */
export function parseIntervalFields(
  text: string,
): { readonly months: number; readonly days: number; readonly micros: bigint } | "overflow" {
  const source = text.trim().toLowerCase();
  if (source === "infinity" || source === "+infinity")
    return { months: INT32_MAX, days: INT32_MAX, micros: INT64_MAX };
  if (source === "-infinity") return { months: INT32_MIN, days: INT32_MIN, micros: INT64_MIN };
  if (source.startsWith("p") || source.startsWith("-p") || source.startsWith("+p")) {
    const neg = source.startsWith("-");
    const body = source.replace(/^[+-]?p/, "");
    const m =
      /^(?:([+-]?\d+(?:\.\d+)?)y)?(?:([+-]?\d+(?:\.\d+)?)m)?(?:([+-]?\d+(?:\.\d+)?)w)?(?:([+-]?\d+(?:\.\d+)?)d)?(?:t(?:([+-]?\d+(?:\.\d+)?)h)?(?:([+-]?\d+(?:\.\d+)?)m)?(?:([+-]?\d+(?:\.\d+)?)s)?)?$/.exec(
        body,
      );
    if (m !== null && body.length > 0 && body !== "t") {
      let months = 0;
      let days = 0;
      let micros = 0n;
      const sign = neg ? -1 : 1;
      if (m[1] !== undefined) months += Math.round(Number(m[1]) * 12);
      if (m[2] !== undefined) {
        const v = Number(m[2]);
        const whole = Math.trunc(v);
        months += whole;
        const fd = (v - whole) * 30;
        const wd = Math.trunc(fd);
        days += wd;
        micros += BigInt(Math.round((fd - wd) * MICROS_PER_DAY));
      }
      if (m[3] !== undefined) {
        const fd = Number(m[3]) * 7;
        const wd = Math.trunc(fd);
        days += wd;
        micros += BigInt(Math.round((fd - wd) * MICROS_PER_DAY));
      }
      if (m[4] !== undefined) {
        const fd = Number(m[4]);
        const wd = Math.trunc(fd);
        days += wd;
        micros += BigInt(Math.round((fd - wd) * MICROS_PER_DAY));
      }
      if (m[5] !== undefined) micros += scaleDecimalTextBigInt(m[5], 3_600_000_000n);
      if (m[6] !== undefined) micros += scaleDecimalTextBigInt(m[6], 60_000_000n);
      if (m[7] !== undefined) micros += scaleDecimalTextBigInt(m[7], 1_000_000n);
      const signedMicros = micros === 0n ? 0n : BigInt(sign) * micros;
      if (
        months < INT32_MIN ||
        months > INT32_MAX ||
        days < INT32_MIN ||
        days > INT32_MAX ||
        signedMicros < INT64_MIN ||
        signedMicros > INT64_MAX
      )
        return "overflow";
      return {
        months: months === 0 ? 0 : sign * months,
        days: days === 0 ? 0 : sign * days,
        micros: signedMicros,
      };
    }
  }
  let months = 0;
  let days = 0;
  let microseconds = 0n;
  let matched = 0;
  let at = source.startsWith("@") ? 1 : 0;
  let ago = false;
  const addDays = (amount: number): void => {
    const whole = Math.trunc(amount);
    days += whole;
    microseconds += BigInt(Math.round((amount - whole) * MICROS_PER_DAY));
  };
  const bareCandidate = source.slice(at).trim();
  const bareAgo = /\s+ago$/u.exec(bareCandidate);
  const bareBody = bareAgo !== null ? bareCandidate.slice(0, bareAgo.index).trim() : bareCandidate;
  if (INTERVAL_BARE_NUMBER.test(bareBody)) {
    const rawMicros = scaleDecimalTextBigInt(bareBody, 1_000_000n);
    const signed = bareAgo !== null ? -rawMicros : rawMicros;
    if (signed < INT64_MIN || signed > INT64_MAX) return "overflow";
    return { months: 0, days: 0, micros: signed };
  }
  while (at < source.length) {
    const code = source.charCodeAt(at);
    if (code === 32 || (code >= 9 && code <= 13)) {
      at++;
      continue;
    }
    if (source.startsWith("ago", at) && source.slice(at + 3).trim() === "" && matched > 0) {
      ago = true;
      break;
    }
    INTERVAL_TIME_FIELD.lastIndex = at;
    const time = INTERVAL_TIME_FIELD.exec(source);
    if (time !== null) {
      const minutes = Number(time[3]);
      const seconds = Number(time[4] ?? "0");
      if (minutes > 59 || seconds > 59) throw new DatetimeSyntaxError("interval", text);
      const fraction = time[5] ?? "";
      const fracMicros = BigInt(roundIntervalFracMicros(fraction));
      const mag =
        BigInt(time[2] ?? "0") * 3_600_000_000n +
        BigInt(minutes) * 60_000_000n +
        BigInt(seconds) * 1_000_000n +
        fracMicros;
      microseconds += time[1] === "-" ? -mag : mag;
      at = INTERVAL_TIME_FIELD.lastIndex;
      matched++;
      continue;
    }
    INTERVAL_UNIT_FIELD.lastIndex = at;
    const part = INTERVAL_UNIT_FIELD.exec(source);
    if (part === null) throw new DatetimeSyntaxError("interval", text);
    const scale = INTERVAL_UNITS.get(part[2] ?? "");
    if (scale === undefined) throw new DatetimeSyntaxError("interval", text);
    const numStr = part[1] ?? "0";
    const amount = Number(numStr);
    if (scale.months !== undefined) {
      const whole = Math.trunc(amount);
      const frac = amount - whole;
      if (scale.months === 1) {
        months += whole;
        addDays(frac * 30);
      } else {
        months += whole * scale.months + Math.round(frac * scale.months);
      }
    } else if (scale.days !== undefined) {
      addDays(amount * scale.days);
    } else {
      microseconds += scaleDecimalTextBigInt(numStr, BigInt(scale.usecs ?? 1));
    }
    at = INTERVAL_UNIT_FIELD.lastIndex;
    matched++;
  }
  if (matched === 0) throw new DatetimeSyntaxError("interval", text);
  const sign = ago ? -1 : 1;
  const signedMicros = microseconds === 0n ? 0n : BigInt(sign) * microseconds;
  if (
    !Number.isSafeInteger(months) ||
    !Number.isSafeInteger(days) ||
    months < INT32_MIN ||
    months > INT32_MAX ||
    days < INT32_MIN ||
    days > INT32_MAX ||
    signedMicros < INT64_MIN ||
    signedMicros > INT64_MAX
  )
    return "overflow";
  return {
    months: months === 0 ? 0 : sign * months,
    days: days === 0 ? 0 : sign * days,
    micros: signedMicros,
  };
}
