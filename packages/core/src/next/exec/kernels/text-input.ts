/**
 * PostgreSQL text input cast kernels (`text -> bool|int2|int4|int8|float4|float8|numeric|date|
 * time|timestamp|timestamptz|interval|uuid`) and `timestamp[tz] -> time`.
 *
 * Reuses the existing validated parsers in `types.ts` (`integerInput`, `numericInput`),
 * `parameters.ts` (`floatParameter`), and `temporal.ts` (`parseDate`, `parseTimestamp`) so SQL
 * casts and `$1` parameter binding share one parsing contract and PostgreSQL SQLSTATEs.
 */
import type { PhysicalType } from "../../types.js";
import {
  INT32_MAX,
  INT32_MIN,
  INT64_MAX,
  INT64_MIN,
  MICROS_PER_DAY,
  applyDecimalTypmod,
  integerInput,
  numericInput,
} from "../../types.js";
import {
  DATE_MAX,
  DATE_MIN,
  DatetimeSyntaxError,
  MICROS_PER_DAY_BIG,
  TIMESTAMP_END,
  TIMESTAMP_MIN,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
  civilFromDays,
  daysFromCivil,
  parseDate,
  parseTimestamp,
} from "../../temporal.js";
import { MAX_SAFE } from "../../vector/int64.js";
import type {
  Batch,
  FlatVector,
  Int64Values,
  Selection,
  Vector,
  VectorData,
} from "../../vector/vector.js";
import { NumericInputError, NumericRangeError, floatParameter } from "../parameters.js";
import { DatetimeOverflowError, ExecutionError, NumericOutOfRangeError } from "../errors.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  nullConstant,
  rowsIn,
  slotIndex,
  slotOf,
  validAt,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const UTF8_DECODER = new TextDecoder();
const SAFE_BIG = BigInt(MAX_SAFE);
type VarlenData = Extract<VectorData, { layout: "varlen" }>;

function readText(vector: Vector, row: number): string {
  const [flat, slot] = slotOf(vector, row);
  const d = flat.data as VarlenData;
  const start = d.offsets[slot] ?? 0;
  const end = d.offsets[slot + 1] ?? 0;
  return start === end ? "" : UTF8_DECODER.decode(d.bytes.subarray(start, end));
}

function syntaxError(typeName: string, text: string, state: "22P02" | "22007"): never {
  throw new ExecutionError(
    `invalid input syntax for type ${typeName}: "${text}"`,
    state === "22007" ? "MINNOW_DATETIME_SYNTAX" : "MINNOW_INVALID_TEXT",
    state,
  );
}

// --- Parsers (PostgreSQL input functions) ------------------------------------------------

const BOOL_TRUE = new Set(["t", "tr", "tru", "true", "y", "ye", "yes", "on", "1"]);
const BOOL_FALSE = new Set(["f", "fa", "fal", "fals", "false", "n", "no", "of", "off", "0"]);

export function parseBoolText(text: string): number {
  const w = text.trim().toLowerCase();
  if (BOOL_TRUE.has(w)) return 1;
  if (BOOL_FALSE.has(w)) return 0;
  syntaxError("boolean", text, "22P02");
}

const MONTH_NAMES: ReadonlyMap<string, number> = new Map([
  ["jan", 1],
  ["january", 1],
  ["feb", 2],
  ["february", 2],
  ["mar", 3],
  ["march", 3],
  ["apr", 4],
  ["april", 4],
  ["may", 5],
  ["jun", 6],
  ["june", 6],
  ["jul", 7],
  ["july", 7],
  ["aug", 8],
  ["august", 8],
  ["sep", 9],
  ["sept", 9],
  ["september", 9],
  ["oct", 10],
  ["october", 10],
  ["nov", 11],
  ["november", 11],
  ["dec", 12],
  ["december", 12],
]);

const TZ_ABBREV_SECONDS: ReadonlyMap<string, number> = new Map([
  ["Z", 0],
  ["UTC", 0],
  ["GMT", 0],
  ["EST", -5 * 3600],
  ["EDT", -4 * 3600],
  ["CST", -6 * 3600],
  ["CDT", -5 * 3600],
  ["MST", -7 * 3600],
  ["MDT", -6 * 3600],
  ["PST", -8 * 3600],
  ["PDT", -7 * 3600],
  ["AKST", -9 * 3600],
  ["AKDT", -8 * 3600],
  ["HST", -10 * 3600],
  ["CET", 1 * 3600],
  ["CEST", 2 * 3600],
  ["EET", 2 * 3600],
  ["EEST", 3 * 3600],
  ["WET", 0],
  ["WEST", 1 * 3600],
  ["BST", 1 * 3600],
  ["IST", 5 * 3600 + 1800],
  ["JST", 9 * 3600],
  ["KST", 9 * 3600],
  ["AEST", 10 * 3600],
  ["AEDT", 11 * 3600],
  ["NZST", 12 * 3600],
  ["NZDT", 13 * 3600],
]);

const ianaFormatters = new Map<string, Intl.DateTimeFormat>();

export function ianaOffsetSeconds(zone: string, localWallMicros: bigint): number | null {
  const upper = zone.toUpperCase();
  const abbrev = TZ_ABBREV_SECONDS.get(upper);
  if (abbrev !== undefined) return abbrev;
  if (!/^[A-Za-z][A-Za-z0-9_+-]*(?:\/[A-Za-z0-9_+-]+)+$/u.test(zone)) return null;
  let fmt = ianaFormatters.get(zone);
  if (fmt === undefined) {
    try {
      fmt = new Intl.DateTimeFormat("en-US", {
        timeZone: zone,
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
        hourCycle: "h23",
      });
    } catch {
      return null;
    }
    if (ianaFormatters.size < 64) ianaFormatters.set(zone, fmt);
  }
  const PG_EPOCH_UNIX_MS = 946_684_800_000n;
  const wallMs = Number(localWallMicros / 1000n + PG_EPOCH_UNIX_MS);
  if (!Number.isFinite(wallMs)) return null;
  const offsetAt = (utcMs: number): number => {
    const parts = fmt.formatToParts(new Date(utcMs));
    let y = 0;
    let mo = 0;
    let d = 0;
    let h = 0;
    let mi = 0;
    let s = 0;
    for (const p of parts) {
      if (p.type === "year") y = Number(p.value);
      else if (p.type === "month") mo = Number(p.value);
      else if (p.type === "day") d = Number(p.value);
      else if (p.type === "hour") h = Number(p.value) % 24;
      else if (p.type === "minute") mi = Number(p.value);
      else if (p.type === "second") s = Number(p.value);
    }
    const localUtcMs = Date.UTC(y, mo - 1, d, h, mi, s);
    return Math.round((localUtcMs - Math.floor(utcMs / 1000) * 1000) / 1000);
  };
  // Resolve DST boundaries matching PostgreSQL: standard time on gaps and overlaps.
  const offBefore = offsetAt(wallMs - 12 * 3_600_000);
  const offAfter = offsetAt(wallMs + 12 * 3_600_000);
  if (offBefore === offAfter) return offBefore;
  const wallSec = Math.floor(wallMs / 1000) * 1000;
  const matches = (off: number): boolean => offsetAt(wallSec - off * 1000) === off;
  const mBefore = matches(offBefore);
  const mAfter = matches(offAfter);
  if (mBefore && !mAfter) return offBefore;
  if (mAfter && !mBefore) return offAfter;
  return Math.min(offBefore, offAfter);
}

/** Rounds fractional-second digits to microseconds using IEEE ties-to-even (matching PG). */
function roundFracMicros(fracRaw: string): number {
  if (fracRaw.length === 0) return 0;
  let frac = Number(fracRaw.slice(0, 6).padEnd(6, "0"));
  if (fracRaw.length > 6) {
    const d6 = Number(fracRaw[6]);
    const tailNonZero = /[1-9]/.test(fracRaw.slice(7));
    if (d6 > 5 || (d6 === 5 && (tailNonZero || (frac & 1) === 1))) frac++;
  }
  return frac;
}

/** Parses named/compact calendar date prefix (returns `[year, month, day, rest]` or null). */
function parseFlexibleDatePrefix(source: string): {
  readonly year: number;
  readonly month: number;
  readonly day: number;
  readonly rest: string;
} | null {
  // Compact 8-digit ISO date: YYYYMMDD
  let m = /^(\d{4})(\d{2})(\d{2})(?:$|[T ](.*))$/iu.exec(source);
  if (m !== null) {
    return {
      year: Number(m[1]),
      month: Number(m[2]),
      day: Number(m[3]),
      rest: (m[4] ?? "").trim(),
    };
  }
  // Named month first: "Jan 5 2024", "January 5, 2024", "Jan 5, 2024 12:30:00 ..."
  m = /^([A-Za-z]+)\s+(\d{1,2}),?\s+(\d{1,6})(?:$|\s+(.*))$/iu.exec(source);
  if (m !== null) {
    const month = MONTH_NAMES.get((m[1] ?? "").toLowerCase());
    if (month !== undefined) {
      return {
        year: Number(m[3]),
        month,
        day: Number(m[2]),
        rest: (m[4] ?? "").trim(),
      };
    }
  }
  // Day first with named month: "5 Jan 2024", "05-Jan-2024"
  m = /^(\d{1,2})[\s-]+([A-Za-z]+)[\s-]+(\d{1,6})(?:$|\s+(.*))$/iu.exec(source);
  if (m !== null) {
    const month = MONTH_NAMES.get((m[2] ?? "").toLowerCase());
    if (month !== undefined) {
      return {
        year: Number(m[3]),
        month,
        day: Number(m[1]),
        rest: (m[4] ?? "").trim(),
      };
    }
  }
  // Year first with named month: "2024-Jan-05", "2024 Jan 5"
  m = /^(\d{1,6})[\s-]+([A-Za-z]+)[\s-]+(\d{1,2})(?:$|[T ](.*))$/iu.exec(source);
  if (m !== null) {
    const month = MONTH_NAMES.get((m[2] ?? "").toLowerCase());
    if (month !== undefined) {
      return {
        year: Number(m[1]),
        month,
        day: Number(m[3]),
        rest: (m[4] ?? "").trim(),
      };
    }
  }
  return null;
}

const PG_EPOCH_UNIX_DAYS = 10_957;

export function parseDateText(text: string): number {
  const trimmed = text.trim();
  if (/^epoch$/iu.test(trimmed)) return -PG_EPOCH_UNIX_DAYS;
  try {
    return parseDate(text);
  } catch (error) {
    if (error instanceof DatetimeSyntaxError) {
      const flex = parseFlexibleDatePrefix(trimmed);
      if (flex !== null) {
        let rest = flex.rest;
        let bc = false;
        const bcMatch = /\s*\bBC$/iu.exec(rest);
        if (bcMatch !== null) {
          bc = true;
          rest = rest.slice(0, bcMatch.index).trim();
        }
        // Validate optional trailing time/zone if present.
        if (rest.length > 0) {
          parseTimestampText(
            `${String(flex.year).padStart(4, "0")}-${String(flex.month).padStart(2, "0")}-${String(flex.day).padStart(2, "0")} ${rest}${bc ? " BC" : ""}`,
            false,
          );
        }
        const year = bc ? 1 - flex.year : flex.year;
        const days = daysFromCivil(year, flex.month, flex.day);
        const civil = civilFromDays(days);
        if (
          flex.year === 0 ||
          flex.month < 1 ||
          flex.month > 12 ||
          flex.day < 1 ||
          civil[0] !== year ||
          civil[1] !== flex.month ||
          civil[2] !== flex.day ||
          days < DATE_MIN ||
          days > DATE_MAX
        )
          throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
        return days;
      }
      // PostgreSQL date_in also accepts ISO timestamp strings by taking the date part.
      const tsMatch =
        /^(\d{1,6})-(\d{1,2})-(\d{1,2})(?:[T ](\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?)?(?:\s*(?:Z|UTC|[+-]\d{2}(?::?\d{2})?(?::?\d{2})?|[A-Za-z][A-Za-z0-9_+-]*(?:\/[A-Za-z0-9_+-]+)*))?(?:\s+(BC))?$/iu.exec(
          trimmed,
        );
      if (tsMatch !== null) {
        const y = Number(tsMatch[1]);
        const month = Number(tsMatch[2]);
        const day = Number(tsMatch[3]);
        const hour = tsMatch[4] === undefined ? 0 : Number(tsMatch[4]);
        const minute = tsMatch[5] === undefined ? 0 : Number(tsMatch[5]);
        const second = tsMatch[6] === undefined ? 0 : Number(tsMatch[6]);
        if (hour > 24 || minute > 59 || second > 59 || (hour === 24 && (minute > 0 || second > 0)))
          throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
        const year = tsMatch[8] === undefined ? y : 1 - y;
        const days = daysFromCivil(year, month, day);
        const civil = civilFromDays(days);
        if (
          y === 0 ||
          month < 1 ||
          month > 12 ||
          day < 1 ||
          civil[0] !== year ||
          civil[1] !== month ||
          civil[2] !== day ||
          days < DATE_MIN ||
          days > DATE_MAX
        )
          throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
        return days;
      }
      syntaxError("date", text, "22007");
    }
    throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
  }
}

export function parseTimeText(text: string): bigint {
  const source = text.trim();
  const m = /^(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?(?:\s*(AM|PM))?$/iu.exec(source);
  if (m === null) syntaxError("time", text, "22007");
  let hours = Number(m[1]);
  const minutes = Number(m[2]);
  const seconds = m[3] === undefined ? 0 : Number(m[3]);
  const fracRaw = m[4] ?? "";
  const frac = roundFracMicros(fracRaw);
  const meridiem = m[5]?.toUpperCase();
  if (meridiem !== undefined) {
    if (hours < 1 || hours > 12)
      throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
    hours = meridiem === "PM" ? (hours % 12) + 12 : hours % 12;
  }
  if (hours === 24 && minutes === 0 && seconds === 0 && frac === 0) return MICROS_PER_DAY_BIG;
  if (hours > 23 || minutes > 59 || seconds > 59)
    throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
  const total = BigInt(hours * 3600 + minutes * 60 + seconds) * 1_000_000n + BigInt(frac);
  if (total > MICROS_PER_DAY_BIG)
    throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
  return total;
}

export function parseTimestampText(text: string, zoned: boolean): bigint {
  const typeName = zoned ? "timestamp with time zone" : "timestamp";
  const source = text.trim();
  if (/^\+?infinity$/iu.test(source)) return TIMESTAMP_POS_INFINITY;
  if (/^-infinity$/iu.test(source)) return TIMESTAMP_NEG_INFINITY;
  if (/^epoch$/iu.test(source)) return BigInt(-PG_EPOCH_UNIX_DAYS) * MICROS_PER_DAY_BIG;
  // Bypass parseTimestamp when fractional seconds exceed 6 digits so ties-to-even rounding applies.
  const hasSubMicros = /\.\d{7,}/.test(source);
  let micros = hasSubMicros ? null : parseTimestamp(source);
  if (micros === null) {
    let rawYear: number;
    let month: number;
    let day: number;
    let hour = 0;
    let minute = 0;
    let second = 0;
    let fracRaw = "";
    let zone: string | undefined;
    let bc = false;

    const iso =
      /^([+-]?\d{1,6})-(\d{1,2})-(\d{1,2})(?:[T ](\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?)?(?:\s*([+-]\d{2}(?::?\d{2})?(?::?\d{2})?|[A-Za-z][A-Za-z0-9_+-]*(?:\/[A-Za-z0-9_+-]+)*))?(?:\s+(BC))?$/iu.exec(
        source,
      );
    if (iso !== null) {
      rawYear = Number(iso[1]);
      month = Number(iso[2]);
      day = Number(iso[3]);
      hour = iso[4] === undefined ? 0 : Number(iso[4]);
      minute = iso[5] === undefined ? 0 : Number(iso[5]);
      second = iso[6] === undefined ? 0 : Number(iso[6]);
      fracRaw = iso[7] ?? "";
      zone = iso[8];
      bc = iso[9] !== undefined;
      if (zone?.toUpperCase() === "BC" && !bc) {
        bc = true;
        zone = undefined;
      }
    } else {
      const flex = parseFlexibleDatePrefix(source);
      if (flex === null) syntaxError(typeName, text, "22007");
      rawYear = flex.year;
      month = flex.month;
      day = flex.day;
      let rest = flex.rest;
      const bcEnd = /(?:^|\s)BC$/iu.exec(rest);
      if (bcEnd !== null) {
        bc = true;
        rest = rest.slice(0, bcEnd.index).trim();
      }
      if (rest.length > 0) {
        const tm =
          /^(?:(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?)?(?:\s*([+-]\d{2}(?::?\d{2})?(?::?\d{2})?|[A-Za-z][A-Za-z0-9_+-]*(?:\/[A-Za-z0-9_+-]+)*))?$/iu.exec(
            rest,
          );
        if (tm === null) syntaxError(typeName, text, "22007");
        if (tm[1] !== undefined) {
          hour = Number(tm[1]);
          minute = Number(tm[2]);
          second = tm[3] === undefined ? 0 : Number(tm[3]);
          fracRaw = tm[4] ?? "";
        }
        zone = tm[5];
      }
    }
    if (bc && rawYear <= 0)
      throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
    const year = bc ? 1 - rawYear : rawYear;
    if (
      month < 1 ||
      month > 12 ||
      day < 1 ||
      hour > 24 ||
      minute > 59 ||
      second > 59 ||
      (hour === 24 && (minute > 0 || second > 0 || /[1-9]/.test(fracRaw)))
    )
      throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
    const days = daysFromCivil(year, month, day);
    const civil = civilFromDays(days);
    if (civil[0] !== year || civil[1] !== month || civil[2] !== day)
      throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
    const frac = roundFracMicros(fracRaw);
    micros =
      BigInt(days) * MICROS_PER_DAY_BIG +
      BigInt(hour * 3600 + minute * 60 + second) * 1_000_000n +
      BigInt(frac);
    if (zone !== undefined) {
      if (zone.startsWith("+") || zone.startsWith("-")) {
        const sign = zone.startsWith("-") ? -1 : 1;
        const digits = zone.slice(1).replace(/:/g, "");
        const zh = Number(digits.slice(0, 2));
        const zm = Number(digits.slice(2, 4) || 0);
        const zs = Number(digits.slice(4, 6) || 0);
        if (zh > 15 || zm > 59 || zs > 59)
          throw new DatetimeOverflowError(`time zone displacement out of range: "${text}"`);
        if (zoned) micros -= BigInt(sign * (zh * 3600 + zm * 60 + zs)) * 1_000_000n;
      } else {
        const offsetSec = ianaOffsetSeconds(zone, micros);
        if (offsetSec === null) syntaxError(typeName, text, "22007");
        if (zoned) micros -= BigInt(offsetSec) * 1_000_000n;
      }
    }
  }
  if (
    micros !== TIMESTAMP_NEG_INFINITY &&
    micros !== TIMESTAMP_POS_INFINITY &&
    (micros < TIMESTAMP_MIN || micros >= TIMESTAMP_END)
  )
    throw new DatetimeOverflowError(`timestamp out of range: "${text}"`);
  return micros;
}

const INTERVAL_TIME_FIELD = /([+-]?)(\d+):(\d{2})(?::(\d{2})(?:\.(\d+))?)?/gy;
const INTERVAL_UNIT_FIELD = /([+-]?(?:\d+\.?\d*|\.\d+))\s*([a-z]+)/gy;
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

const INTERVAL_BARE_NUMBER = /^([+-]?(?:\d+\.?\d*|\.\d+))$/u;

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

export function parseIntervalText(text: string): {
  readonly months: number;
  readonly days: number;
  readonly micros: bigint;
} {
  const source = text.trim().toLowerCase();
  if (source === "infinity" || source === "+infinity")
    return { months: INT32_MAX, days: INT32_MAX, micros: INT64_MAX };
  if (source === "-infinity") return { months: INT32_MIN, days: INT32_MIN, micros: INT64_MIN };
  // ISO 8601 duration: P[nY][nM][nW][nD][T[nH][nM][nS]]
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
        throw new DatetimeOverflowError(`interval out of range: "${text}"`);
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
  // PostgreSQL accepts a bare number (with optional @ / ago) as seconds: '1'::interval -> 00:00:01.
  const bareCandidate = source.slice(at).trim();
  const bareAgo = /\s+ago$/u.exec(bareCandidate);
  const bareBody = bareAgo !== null ? bareCandidate.slice(0, bareAgo.index).trim() : bareCandidate;
  if (INTERVAL_BARE_NUMBER.test(bareBody)) {
    const rawMicros = scaleDecimalTextBigInt(bareBody, 1_000_000n);
    const signed = bareAgo !== null ? -rawMicros : rawMicros;
    if (signed < INT64_MIN || signed > INT64_MAX)
      throw new DatetimeOverflowError(`interval out of range: "${text}"`);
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
      if (minutes > 59 || seconds > 59) syntaxError("interval", text, "22007");
      const fraction = time[5] ?? "";
      const fracMicros = BigInt(roundFracMicros(fraction));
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
    if (part === null) syntaxError("interval", text, "22007");
    const scale = INTERVAL_UNITS.get(part[2] ?? "");
    if (scale === undefined) syntaxError("interval", text, "22007");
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
  if (matched === 0) syntaxError("interval", text, "22007");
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
    throw new DatetimeOverflowError(`interval out of range: "${text}"`);
  return {
    months: months === 0 ? 0 : sign * months,
    days: days === 0 ? 0 : sign * days,
    micros: signedMicros,
  };
}

const UUID_PATTERN = /^(?:\{[0-9a-f]{4}(?:-?[0-9a-f]{4}){7}\}|[0-9a-f]{4}(?:-?[0-9a-f]{4}){7})$/iu;

export function parseUuidInto(text: string, target: Uint8Array, offset: number): void {
  const trimmed = text.trim();
  if (!UUID_PATTERN.test(trimmed)) syntaxError("uuid", text, "22P02");
  let out = offset;
  let high = -1;
  for (let i = 0; i < trimmed.length; i++) {
    const c = trimmed.charCodeAt(i);
    if (c === 45 || c === 123 || c === 125) continue;
    const nibble = c >= 48 && c <= 57 ? c - 48 : c >= 65 && c <= 70 ? c - 55 : c - 87;
    if (high < 0) high = nibble;
    else {
      target[out++] = (high << 4) | nibble;
      high = -1;
    }
  }
}

// --- Compiled Cast Nodes -----------------------------------------------------------------

class TextInputCast implements Compiled {
  readonly #out: FlatVector;
  readonly #wide: FlatVector | null = null;
  readonly #scales: Uint16Array | null = null;
  readonly #decSafe: Float64Array | null = null;
  readonly #decWide: bigint[] | null = null;
  readonly #decSpecials: Uint8Array | null = null;
  readonly #decLimit: bigint | null = null;
  #decWideDirty = false;
  #null: Vector | null = null;

  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    const cap = arena.capacity;
    if (type.kind === "decimal") {
      arena.take(2 * cap + 8 * cap + cap + 32 * cap);
      this.#scales = new Uint16Array(cap);
      this.#decSafe = new Float64Array(cap);
      this.#decWide = new Array<bigint>(cap).fill(0n);
      this.#decSpecials = new Uint8Array(cap);
      this.#decLimit = type.precision === null ? null : 10n ** BigInt(type.precision);
      this.#out = {
        form: "flat",
        type,
        length: 0,
        validity: null,
        data: {
          layout: "decimal",
          scale: type.scale === null ? null : Math.max(0, type.scale),
          scales: type.scale === null ? this.#scales : null,
          coefficients: { repr: "safe", values: this.#decSafe },
          specials: null,
        },
      };
    } else if (type.kind === "timestamp" || type.kind === "time") {
      arena.take(8 * cap);
      this.#out = {
        form: "flat",
        type,
        length: 0,
        validity: null,
        data: {
          layout: "int64",
          values: { repr: "int64", values: new BigInt64Array(cap) },
        },
      };
    } else if (type.kind === "interval") {
      arena.take(4 * cap + 4 * cap + 8 * cap);
      this.#out = {
        form: "flat",
        type,
        length: 0,
        validity: null,
        data: {
          layout: "interval",
          months: new Int32Array(cap),
          days: new Int32Array(cap),
          micros: { repr: "int64", values: new BigInt64Array(cap) },
        },
      };
    } else {
      this.#out = arena.flat(type).vector;
      if (type.kind === "int64") {
        arena.take(8 * cap);
        this.#wide = {
          form: "flat",
          type,
          length: 0,
          validity: null,
          data: {
            layout: "int64",
            values: { repr: "int64", values: new BigInt64Array(cap) },
          },
        };
      }
    }
  }

  evaluate(batch: Batch, rows: Selection | null): Vector {
    const value = this.input.evaluate(batch, rows);
    if (value.form === "constant" && !validAt(value.value.validity, 0)) {
      const empty = (this.#null ??= nullConstant(this.type));
      (empty as { length: number }).length = batch.length;
      return empty;
    }
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    const length = batch.length;
    const outValidity = value.form === "constant" ? null : value.validity;
    const type = this.type;

    switch (type.kind) {
      case "bool": {
        const out = (this.#out.data as { values: Uint8Array }).values;
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          if (!isValidSlot(value, i)) continue;
          out[i] = parseBoolText(readText(value, i));
        }
        this.#out.length = length;
        this.#out.validity = outValidity;
        return this.#out;
      }
      case "int32": {
        const out = (this.#out.data as { values: Int32Array }).values;
        const name = type.bits === 16 ? "smallint" : "integer";
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          if (!isValidSlot(value, i)) continue;
          const text = readText(value, i);
          const parsed = integerInput(text, type.bits);
          if (parsed === "22P02") syntaxError(name, text, "22P02");
          if (parsed === "22003")
            throw new NumericOutOfRangeError(`value "${text}" is out of range for type ${name}`);
          out[i] = Number(parsed);
        }
        this.#out.length = length;
        this.#out.validity = outValidity;
        return this.#out;
      }
      case "int64": {
        const wideVec = this.#wide;
        if (!wideVec) throw new TypeError("Missing int64 wide buffer");
        const safe = (
          (this.#out.data as { values: Int64Values }).values as { values: Float64Array }
        ).values;
        const wide = ((wideVec.data as { values: Int64Values }).values as { values: BigInt64Array })
          .values;
        let useWide = false;
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          if (!isValidSlot(value, i)) continue;
          const text = readText(value, i);
          const parsed = integerInput(text, 64);
          if (parsed === "22P02") syntaxError("bigint", text, "22P02");
          if (parsed === "22003")
            throw new NumericOutOfRangeError(`value "${text}" is out of range for type bigint`);
          if (parsed >= -SAFE_BIG && parsed <= SAFE_BIG) {
            safe[i] = Number(parsed);
            wide[i] = parsed;
          } else {
            useWide = true;
            wide[i] = parsed;
          }
        }
        const res = useWide ? wideVec : this.#out;
        res.length = length;
        res.validity = outValidity;
        return res;
      }
      case "float32":
      case "float64": {
        const out = (this.#out.data as { values: Float32Array | Float64Array }).values;
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          if (!isValidSlot(value, i)) continue;
          const text = readText(value, i);
          try {
            out[i] = floatParameter(type, text);
          } catch (error) {
            if (error instanceof NumericInputError)
              throw new ExecutionError(error.message, "MINNOW_INVALID_TEXT", "22P02");
            if (error instanceof NumericRangeError) throw new NumericOutOfRangeError(error.message);
            throw error;
          }
        }
        this.#out.length = length;
        this.#out.validity = outValidity;
        return this.#out;
      }
      case "decimal": {
        const scales = this.#scales;
        const safe = this.#decSafe;
        const wide = this.#decWide;
        const specials = this.#decSpecials;
        if (!scales || !safe || !wide || !specials)
          throw new TypeError("Missing decimal cast buffers");
        if (this.#decWideDirty) {
          wide.fill(0n);
          this.#decWideDirty = false;
        }
        let anyWide = false;
        let anySpecial = false;
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          specials[i] = 0;
          if (!isValidSlot(value, i)) continue;
          const text = readText(value, i);
          const parsed = numericInput(text);
          if (parsed === "22P02") syntaxError("numeric", text, "22P02");
          if (parsed === "22003")
            throw new NumericOutOfRangeError("value overflows numeric format");
          if (typeof parsed === "string") {
            const sp = parsed === "NaN" ? 1 : parsed === "Infinity" ? 2 : 3;
            if (sp !== 1 && type.precision !== null)
              throw new NumericOutOfRangeError("numeric field overflow");
            specials[i] = sp;
            anySpecial = true;
            scales[i] = 0;
            safe[i] = 0;
            wide[i] = 0n;
            continue;
          }
          let coeff = parsed.coefficient;
          let scale = parsed.scale;
          if (type.precision !== null || type.scale !== null) {
            const adjusted = applyDecimalTypmod(coeff, scale, type.scale, this.#decLimit);
            if (adjusted === null) throw new NumericOutOfRangeError("numeric field overflow");
            coeff = adjusted;
            scale = type.scale === null ? scale : Math.max(0, type.scale);
          }
          scales[i] = scale;
          if (coeff >= -SAFE_BIG && coeff <= SAFE_BIG) {
            safe[i] = Number(coeff);
            wide[i] = coeff;
          } else {
            anyWide = true;
            this.#decWideDirty = true;
            wide[i] = coeff;
          }
        }
        const uniform = type.scale === null ? null : Math.max(0, type.scale);
        return {
          form: "flat",
          type,
          length,
          validity: outValidity,
          data: {
            layout: "decimal",
            scale: uniform,
            scales: uniform === null ? scales : null,
            coefficients: anyWide ? { repr: "wide", values: wide } : { repr: "safe", values: safe },
            specials: anySpecial ? specials : null,
          },
        };
      }
      case "date": {
        const out = (this.#out.data as { values: Int32Array }).values;
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          if (!isValidSlot(value, i)) continue;
          out[i] = parseDateText(readText(value, i));
        }
        this.#out.length = length;
        this.#out.validity = outValidity;
        return this.#out;
      }
      case "time": {
        const out = (
          (this.#out.data as { values: Int64Values }).values as { values: BigInt64Array }
        ).values;
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          if (!isValidSlot(value, i)) continue;
          out[i] = parseTimeText(readText(value, i));
        }
        this.#out.length = length;
        this.#out.validity = outValidity;
        return this.#out;
      }
      case "timestamp": {
        const out = (
          (this.#out.data as { values: Int64Values }).values as { values: BigInt64Array }
        ).values;
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          if (!isValidSlot(value, i)) continue;
          out[i] = parseTimestampText(readText(value, i), type.zoned);
        }
        this.#out.length = length;
        this.#out.validity = outValidity;
        return this.#out;
      }
      case "interval": {
        const d = this.#out.data as Extract<VectorData, { layout: "interval" }>;
        const micros = (d.micros as { values: BigInt64Array }).values;
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          if (!isValidSlot(value, i)) continue;
          const parsed = parseIntervalText(readText(value, i));
          d.months[i] = parsed.months;
          d.days[i] = parsed.days;
          micros[i] = parsed.micros;
        }
        this.#out.length = length;
        this.#out.validity = outValidity;
        return this.#out;
      }
      case "uuid": {
        const bytes = (this.#out.data as { bytes: Uint8Array }).bytes;
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          if (!isValidSlot(value, i)) continue;
          parseUuidInto(readText(value, i), bytes, i * 16);
        }
        this.#out.length = length;
        this.#out.validity = outValidity;
        return this.#out;
      }
      default:
        throw new TypeError(`Unsupported text input cast target ${type.kind}`);
    }
  }
}

/** `timestamp -> time` and `timestamptz -> time` (UTC wall-clock time; ±infinity -> NULL as in PG). */
class TimestampToTime implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    this.#validity = arena.validity();
    arena.take(8 * arena.capacity);
    this.#out = {
      form: "flat",
      type,
      length: 0,
      validity: this.#validity,
      data: {
        layout: "int64",
        values: { repr: "int64", values: new BigInt64Array(arena.capacity) },
      },
    };
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const value = this.input.evaluate(batch, rows);
    const data = flatOf(value).data;
    if (data.layout !== "int64") throw new TypeError("Expected timestamp int64 layout");
    const out = ((this.#out.data as { values: Int64Values }).values as { values: BigInt64Array })
      .values;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    for (let k = 0; k < count; k++) {
      const i = active[k] ?? 0;
      if (!isValidSlot(value, i)) continue;
      const slot = slotIndex(value, i);
      const micros =
        data.values.repr === "safe"
          ? BigInt(data.values.values[slot] ?? 0)
          : (data.values.values[slot] ?? 0n);
      // PostgreSQL returns NULL for ±infinity cast to time.
      if (micros === TIMESTAMP_POS_INFINITY || micros === TIMESTAMP_NEG_INFINITY) continue;
      let rem = micros % MICROS_PER_DAY_BIG;
      if (rem < 0n) rem += MICROS_PER_DAY_BIG;
      out[i] = rem;
      this.#validity[i >>> 5] = (this.#validity[i >>> 5] ?? 0) | (1 << (i & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = this.#validity;
    return this.#out;
  }
}

export function compileTextInputCast(
  type: PhysicalType,
  input: Compiled,
  arena: OutputArena,
): Compiled {
  return new TextInputCast(type, input, arena);
}

export function compileTimestampToTime(
  type: PhysicalType,
  input: Compiled,
  arena: OutputArena,
): Compiled {
  return new TimestampToTime(type, input, arena);
}
