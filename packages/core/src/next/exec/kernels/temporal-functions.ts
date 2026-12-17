/**
 * Temporal and calendar scalar kernels matching PostgreSQL's semantics and SQLSTATEs:
 * - EXTRACT / DATE_PART over date, time, timestamp, timestamptz
 * - MAKE_DATE, MAKE_TIMESTAMP
 * - AGE(timestamp[tz], timestamp[tz])
 * - TO_CHAR (datetime and numeric templates)
 * - TO_DATE, TO_TIMESTAMP (template and Unix epoch)
 */
import type { PhysicalType } from "../../types.js";
import { roundDecimalCoefficient } from "../../types.js";
import { int64At } from "../../vector/int64.js";
import { setInt128 } from "../../vector/int128.js";
import type { Batch, FlatVector, Selection, Vector, VectorData } from "../../vector/vector.js";
import {
  DATE_MAX,
  DATE_MIN,
  DATE_NEG_INFINITY,
  DATE_POS_INFINITY,
  MICROS_PER_DAY_BIG,
  PG_EPOCH_UNIX_DAYS,
  PG_EPOCH_UNIX_MICROS,
  TIMESTAMP_END,
  TIMESTAMP_MIN,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
  civilFromDays,
  daysFromCivil,
} from "../../temporal.js";
import { INT32_MAX, INT32_MIN, INT64_MAX, INT64_MIN } from "../../types.js";
import { DatetimeOverflowError, ExecutionError, UnsupportedPlanError } from "../errors.js";
import { bigAt, coefficientAt, scaleAt, specialAt } from "./numeric.js";
import { readInt32, readText, VarlenTextOut } from "./text.js";
import { ianaOffsetSeconds } from "./text-input.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

type VarlenData = Extract<VectorData, { layout: "varlen" }>;

const PG_EPOCH_JULIAN_DAY = 2_451_545; // Julian day of 2000-01-01

function daysInMonth(astroYear: number, month: number): number {
  const first = daysFromCivil(astroYear, month, 1);
  const next =
    month === 12 ? daysFromCivil(astroYear + 1, 1, 1) : daysFromCivil(astroYear, month + 1, 1);
  return next - first;
}

/** Splits timestamp µs since 2000-01-01 into integer days and time-of-day µs in [0, 86400e6). */
function splitTimestamp(micros: bigint): readonly [number, bigint] {
  let days = micros / MICROS_PER_DAY_BIG;
  let rem = micros % MICROS_PER_DAY_BIG;
  if (rem < 0n) {
    rem += MICROS_PER_DAY_BIG;
    days -= 1n;
  }
  return [Number(days), rem];
}

/** 2000-01-01 was Saturday (dow=6, isodow=6). */
function dowFromDays(days: number): number {
  return (((days + 6) % 7) + 7) % 7; // 0 = Sunday .. 6 = Saturday
}

function isoDowFromDays(days: number): number {
  const dow = dowFromDays(days);
  return dow === 0 ? 7 : dow; // 1 = Monday .. 7 = Sunday
}

function doyFromDays(days: number, astroYear: number): number {
  return days - daysFromCivil(astroYear, 1, 1) + 1;
}

/** Returns [isoAstroYear, isoWeek (1..53)]. */
function isoWeekAndYear(days: number): readonly [number, number] {
  const isoDow = isoDowFromDays(days);
  const thursdayDays = days + (4 - isoDow);
  const [isoAstroYear] = civilFromDays(thursdayDays);
  const jan1 = daysFromCivil(isoAstroYear, 1, 1);
  const week = Math.floor((thursdayDays - jan1) / 7) + 1;
  return [isoAstroYear, week];
}

/** Astronomical year (0 = 1 BC, -1 = 2 BC) -> PostgreSQL EXTRACT year (-1 = 1 BC, -2 = 2 BC). */
function pgYearFromAstro(astroYear: number): number {
  return astroYear <= 0 ? astroYear - 1 : astroYear;
}

function pgDecade(pgYear: number): number {
  return pgYear >= 0 ? Math.trunc(pgYear / 10) : Math.floor((pgYear + 1) / 10);
}

function pgCentury(pgYear: number): number {
  return pgYear > 0 ? Math.floor((pgYear - 1) / 100) + 1 : Math.trunc((pgYear + 1) / 100) - 1;
}

function pgMillennium(pgYear: number): number {
  return pgYear > 0 ? Math.floor((pgYear - 1) / 1000) + 1 : Math.trunc((pgYear + 1) / 1000) - 1;
}

// --- EXTRACT / DATE_PART over date, time, timestamp, timestamptz -------------------------

type TemporalField =
  | "epoch"
  | "year"
  | "month"
  | "day"
  | "hour"
  | "minute"
  | "second"
  | "milliseconds"
  | "microseconds"
  | "dow"
  | "isodow"
  | "doy"
  | "week"
  | "isoyear"
  | "quarter"
  | "decade"
  | "century"
  | "millennium"
  | "julian"
  | "timezone"
  | "timezone_hour"
  | "timezone_minute";

const EXTRACT_TOKENS: ReadonlyMap<string, TemporalField> = new Map(
  "epoch:epoch year:year,years,y,yr,yrs month:month,months,mon,mons day:day,days,d hour:hour,hours,h,hr,hrs minute:minute,minutes,m,min,mins second:second,seconds,s,sec,secs milliseconds:millisecon,ms,msec,msecond,mseconds,msecs microseconds:microsecon,us,usec,useconds,usecs dow:dow isodow:isodow doy:doy week:week,weeks,w isoyear:isoyear quarter:quarter,qtr decade:decade,decades,dec,decs century:century,centuries,cent,c millennium:millennium,millennia,mil,mils julian:julian timezone:timezone timezone_hour:timezone_h timezone_minute:timezone_m"
    .split(" ")
    .flatMap((entry) => {
      const [field, names] = entry.split(":");
      return (names ?? "").split(",").map((name) => [name, field as TemporalField] as const);
    }),
);

const MONOTONIC_FIELDS: ReadonlySet<TemporalField> = new Set(
  "epoch year decade century millennium isoyear julian".split(" ") as TemporalField[],
);
const TIME_ONLY_FIELDS: ReadonlySet<TemporalField> = new Set(
  "hour minute second milliseconds microseconds epoch".split(" ") as TemporalField[],
);
const TZ_FIELDS: ReadonlySet<TemporalField> = new Set(
  "timezone timezone_hour timezone_minute".split(" ") as TemporalField[],
);

function parseExtractField(data: VarlenData, slot: number, inputType: PhysicalType): TemporalField {
  const start = data.offsets[slot] ?? 0;
  const end = Math.min(data.offsets[slot + 1] ?? 0, start + 10);
  let token = "";
  for (let at = start; at < end; at++) {
    const b = data.bytes[at] ?? 0;
    if (b === 0) break;
    token += String.fromCharCode(b >= 65 && b <= 90 ? b + 32 : b);
  }
  const field = EXTRACT_TOKENS.get(token);
  const typeLabel =
    inputType.kind === "date"
      ? "date"
      : inputType.kind === "time"
        ? "time without time zone"
        : inputType.kind === "timestamp" && inputType.zoned
          ? "timestamp with time zone"
          : "timestamp without time zone";
  if (field === undefined)
    throw new ExecutionError(
      `unit "${token}" not recognized for type ${typeLabel}`,
      "MINNOW_DATETIME_UNIT",
      "22023",
    );
  const supported =
    inputType.kind === "date"
      ? !TZ_FIELDS.has(field) &&
        field !== "hour" &&
        field !== "minute" &&
        field !== "second" &&
        field !== "milliseconds" &&
        field !== "microseconds"
      : inputType.kind === "time"
        ? TIME_ONLY_FIELDS.has(field)
        : inputType.kind === "timestamp" && !inputType.zoned
          ? !TZ_FIELDS.has(field)
          : true;
  if (!supported)
    throw new ExecutionError(
      `unit "${token}" not supported for type ${typeLabel}`,
      "MINNOW_DATETIME_UNIT",
      "0A000",
    );
  return field;
}

/** Returns `[coefficient, scale, special]` (special: 0 finite, 2 +Inf, 3 -Inf) or null (PG NULL). */
function extractCalendarField(
  field: TemporalField,
  inputType: PhysicalType,
  rawDays: number,
  rawMicros: bigint,
): readonly [bigint, number, number] | null {
  const isDate = inputType.kind === "date";
  const isTime = inputType.kind === "time";
  if (isDate) {
    if (rawDays === DATE_POS_INFINITY || rawDays === DATE_NEG_INFINITY)
      return MONOTONIC_FIELDS.has(field) ? [0n, 0, rawDays === DATE_POS_INFINITY ? 2 : 3] : null;
  } else if (!isTime) {
    if (rawMicros === TIMESTAMP_POS_INFINITY || rawMicros === TIMESTAMP_NEG_INFINITY)
      return MONOTONIC_FIELDS.has(field)
        ? [0n, 0, rawMicros === TIMESTAMP_POS_INFINITY ? 2 : 3]
        : null;
  }
  const [days, timeMicros] = isDate
    ? [rawDays, 0n]
    : isTime
      ? [0, rawMicros]
      : splitTimestamp(rawMicros);
  if (
    field === "hour" ||
    field === "minute" ||
    field === "second" ||
    field === "milliseconds" ||
    field === "microseconds"
  ) {
    const totalSec = timeMicros / 1_000_000n;
    const secMicros = timeMicros % 60_000_000n;
    if (field === "hour") return [totalSec / 3600n, 0, 0];
    if (field === "minute") return [(totalSec % 3600n) / 60n, 0, 0];
    return [secMicros, field === "second" ? 6 : field === "milliseconds" ? 3 : 0, 0];
  }
  if (field === "epoch") {
    return isDate
      ? [BigInt(days + PG_EPOCH_UNIX_DAYS) * 86400n, 0, 0]
      : isTime
        ? [rawMicros, 6, 0]
        : [rawMicros + PG_EPOCH_UNIX_MICROS, 6, 0];
  }
  if (field === "timezone" || field === "timezone_hour" || field === "timezone_minute")
    return [0n, 0, 0];
  const [astroYear, month, day] = civilFromDays(days);
  const pgYear = pgYearFromAstro(astroYear);
  if (field === "julian") {
    if (isDate || timeMicros === 0n) return [BigInt(days + PG_EPOCH_JULIAN_DAY), 0, 0];
    const scale = 20;
    const factor = 10n ** BigInt(scale);
    const frac = (timeMicros * factor + MICROS_PER_DAY_BIG / 2n) / MICROS_PER_DAY_BIG;
    return [BigInt(days + PG_EPOCH_JULIAN_DAY) * factor + frac, scale, 0];
  }
  let n: number;
  switch (field) {
    case "year":
      n = pgYear;
      break;
    case "month":
      n = month;
      break;
    case "day":
      n = day;
      break;
    case "dow":
      n = dowFromDays(days);
      break;
    case "isodow":
      n = isoDowFromDays(days);
      break;
    case "doy":
      n = doyFromDays(days, astroYear);
      break;
    case "week":
      n = isoWeekAndYear(days)[1];
      break;
    case "isoyear":
      n = pgYearFromAstro(isoWeekAndYear(days)[0]);
      break;
    case "quarter":
      n = Math.floor((month - 1) / 3) + 1;
      break;
    case "decade":
      n = pgDecade(pgYear);
      break;
    case "century":
      n = pgCentury(pgYear);
      break;
    case "millennium":
      n = pgMillennium(pgYear);
      break;
  }
  return [BigInt(n), 0, 0];
}

const MAX_SAFE_BIG = 9_007_199_254_740_991n;

/**
 * Lazy calendar day lookup table covering 1900-01-01 .. 2100-12-31 (73,414 days, ~293 KiB).
 * Each entry packs `(year << 12) | (quarter << 9) | (month << 5) | day` (all years AD 1900..2100).
 * Days outside this range fall back to exact Hinnant civil-calendar arithmetic (preserving
 * PostgreSQL's no-year-0 BC numbering).
 */
const DAY_TABLE_MIN = -36_524; // 1900-01-01 (days since 2000-01-01)
const DAY_TABLE_MAX = 36_889; // 2100-12-31 (days since 2000-01-01)
const DAY_TABLE_LEN = DAY_TABLE_MAX - DAY_TABLE_MIN + 1;
const DAY_TABLE_OFFSET = -DAY_TABLE_MIN;

const UNIT_YEAR = 0;
const UNIT_MONTH = 1;
const UNIT_DAY = 2;
const UNIT_QUARTER = 3;
const UNIT_DOW = 4;
const UNIT_ISODOW = 5;

let dayTableCache: Int32Array | null = null;

function getDayTable(): Int32Array {
  if (dayTableCache !== null) return dayTableCache;
  const table = new Int32Array(DAY_TABLE_LEN);
  let idx = 0;
  for (let year = 1900; year <= 2100; year++) {
    const leap = (year % 4 === 0 && year % 100 !== 0) || year % 400 === 0;
    for (let month = 1; month <= 12; month++) {
      const quarter = Math.floor((month - 1) / 3) + 1;
      const ym = (year << 12) | (quarter << 9) | (month << 5);
      const dim =
        month === 2
          ? leap
            ? 29
            : 28
          : month === 4 || month === 6 || month === 9 || month === 11
            ? 30
            : 31;
      for (let day = 1; day <= dim; day++) {
        table[idx++] = ym | day;
      }
    }
  }
  dayTableCache = table;
  return table;
}

/** Exact civil-calendar fallback for finite days outside [1900-01-01, 2100-12-31] (including BC). */
function extractCalendarSlowInt(days: number, unitCode: number): number {
  const z = days + PG_EPOCH_UNIX_DAYS + 719_468;
  const era = Math.floor(z / 146_097);
  const doe = z - era * 146_097;
  const yoe = Math.floor(
    (doe - Math.floor(doe / 1460) + Math.floor(doe / 36_524) - Math.floor(doe / 146_096)) / 365,
  );
  const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
  const mp = Math.floor((5 * doy + 2) / 153);
  const month = mp < 10 ? mp + 3 : mp - 9;
  if (unitCode === UNIT_MONTH) return month;
  if (unitCode === UNIT_YEAR) {
    const astroYear = yoe + era * 400 + (month <= 2 ? 1 : 0);
    return astroYear <= 0 ? astroYear - 1 : astroYear;
  }
  if (unitCode === UNIT_DAY) return doy - Math.floor((153 * mp + 2) / 5) + 1;
  return Math.floor((month - 1) / 3) + 1;
}

function fastUnitCode(unit: TemporalField): number {
  switch (unit) {
    case "year":
      return UNIT_YEAR;
    case "month":
      return UNIT_MONTH;
    case "day":
      return UNIT_DAY;
    case "quarter":
      return UNIT_QUARTER;
    case "dow":
      return UNIT_DOW;
    case "isodow":
      return UNIT_ISODOW;
    default:
      return -1;
  }
}

const US_PER_DAY = 86_400_000_000;
const INV_US_PER_DAY = 1 / US_PER_DAY;
/** 2^21: a high word strictly inside ±2^21 keeps `high * 2^32 + low` inside ±(2^53 − 1). */
const SAFE_HIGH_WORD = 0x20_0000;

/**
 * Widens active valid BigInt64 timestamps into `out` as exact doubles via two 32-bit word reads
 * per row. Returns false if any active valid value leaves the safe integer range.
 */
function widenSafeInt64(
  values: BigInt64Array,
  out: Float64Array,
  rows: Uint16Array,
  selection: Selection | null,
  validity: Uint32Array | null,
  count: number,
): boolean {
  const words = new Int32Array(values.buffer, values.byteOffset, values.length * 2);
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (validity === null) {
    if (selection === null) {
      for (let row = 0; row < count; row++) {
        const high = words[2 * row + 1] as number;
        if (high <= -SAFE_HIGH_WORD || high >= SAFE_HIGH_WORD) return false;
        out[row] = high * 4_294_967_296 + ((words[2 * row] as number) >>> 0);
      }
      return true;
    }
    for (let k = 0; k < count; k++) {
      const row = rows[k] as number;
      const high = words[2 * row + 1] as number;
      if (high <= -SAFE_HIGH_WORD || high >= SAFE_HIGH_WORD) return false;
      out[row] = high * 4_294_967_296 + ((words[2 * row] as number) >>> 0);
    }
    return true;
  }
  if (selection === null) {
    for (let row = 0; row < count; row++) {
      if (((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) continue;
      const high = words[2 * row + 1] as number;
      if (high <= -SAFE_HIGH_WORD || high >= SAFE_HIGH_WORD) return false;
      out[row] = high * 4_294_967_296 + ((words[2 * row] as number) >>> 0);
    }
    return true;
  }
  for (let k = 0; k < count; k++) {
    const row = rows[k] as number;
    if (((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) continue;
    const high = words[2 * row + 1] as number;
    if (high <= -SAFE_HIGH_WORD || high >= SAFE_HIGH_WORD) return false;
    out[row] = high * 4_294_967_296 + ((words[2 * row] as number) >>> 0);
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return true;
}

const MONTH_IDX_MIN_MICROS = DAY_TABLE_MIN * US_PER_DAY;
const MONTH_IDX_MAX_MICROS = (DAY_TABLE_MAX + 1) * US_PER_DAY;

let monthIndexTableCache: Uint16Array | null = null;

/**
 * Lazy exact `year * 12 + month` lookup table covering 1900-01-01 .. 2100-12-31 (73,414 days,
 * ~146 KiB). Values lie in 22,801 .. 25,212 (Uint16); multi-year datasets stay L1-resident.
 */
function getMonthIndexTable(): Uint16Array {
  if (monthIndexTableCache !== null) return monthIndexTableCache;
  const table = new Uint16Array(DAY_TABLE_LEN);
  let idx = 0;
  for (let year = 1900; year <= 2100; year++) {
    const leap = (year % 4 === 0 && year % 100 !== 0) || year % 400 === 0;
    for (let month = 1; month <= 12; month++) {
      const value = year * 12 + month;
      const dim =
        month === 2
          ? leap
            ? 29
            : 28
          : month === 4 || month === 6 || month === 9 || month === 11
            ? 30
            : 31;
      for (let day = 0; day < dim; day++) {
        table[idx++] = value;
      }
    }
  }
  monthIndexTableCache = table;
  return table;
}

/** Exact `pgYear * 12 + month` fallback for finite days outside 1900..2100 (including BC). */
function calendarMonthIndexSlow(days: number): number {
  const z = days + PG_EPOCH_UNIX_DAYS + 719_468;
  const era = Math.floor(z / 146_097);
  const doe = z - era * 146_097;
  const yoe = Math.floor(
    (doe - Math.floor(doe / 1460) + Math.floor(doe / 36_524) - Math.floor(doe / 146_096)) / 365,
  );
  const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
  const mp = Math.floor((5 * doy + 2) / 153);
  const month = mp < 10 ? mp + 3 : mp - 9;
  const astroYear = yoe + era * 400 + (month <= 2 ? 1 : 0);
  const pgYear = astroYear <= 0 ? astroYear - 1 : astroYear;
  return pgYear * 12 + month;
}

/** Dense non-null safe timestamp -> `year * 12 + month`; false if any value leaves ±8e15 µs. */
function monthIndexDenseTimestamp(
  vals: Float64Array,
  count: number,
  outArr: Float64Array,
): boolean {
  const table = getMonthIndexTable();
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  for (let i = 0; i < count; i++) {
    const raw = vals[i] as number;
    if (raw >= MONTH_IDX_MIN_MICROS && raw < MONTH_IDX_MAX_MICROS) {
      let days = Math.floor(raw * INV_US_PER_DAY);
      const dayStart = days * US_PER_DAY;
      if (dayStart > raw) days -= 1;
      else if (dayStart + US_PER_DAY <= raw) days += 1;
      outArr[i] = table[days + DAY_TABLE_OFFSET] as number;
      continue;
    }
    if (!(raw <= 8_000_000_000_000_000 && raw >= -8_000_000_000_000_000)) return false;
    let days = Math.floor(raw * INV_US_PER_DAY);
    const dayStart = days * US_PER_DAY;
    if (dayStart > raw) days -= 1;
    else if (dayStart + US_PER_DAY <= raw) days += 1;
    outArr[i] = calendarMonthIndexSlow(days);
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return true;
}

/** Dense non-null date -> `year * 12 + month`; false on ±Infinity sentinel. */
function monthIndexDenseDate(vals: Int32Array, count: number, outArr: Float64Array): boolean {
  const table = getMonthIndexTable();
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  for (let i = 0; i < count; i++) {
    const days = vals[i] as number;
    const idx = days + DAY_TABLE_OFFSET;
    if (idx >>> 0 < DAY_TABLE_LEN) {
      outArr[i] = table[idx] as number;
      continue;
    }
    if (days === DATE_POS_INFINITY || days === DATE_NEG_INFINITY) return false;
    outArr[i] = calendarMonthIndexSlow(days);
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return true;
}

/** Recognizes constant EXTRACT/DATE_PART unit tokens that decode to `"year"` or `"month"`. */
export function parseCalendarMonthUnit(data: VarlenData, slot: number): "year" | "month" | null {
  const start = data.offsets[slot] ?? 0;
  const end = Math.min(data.offsets[slot + 1] ?? 0, start + 10);
  let token = "";
  for (let at = start; at < end; at++) {
    const b = data.bytes[at] ?? 0;
    if (b === 0) break;
    token += String.fromCharCode(b >= 65 && b <= 90 ? b + 32 : b);
  }
  const field = EXTRACT_TOKENS.get(token);
  return field === "year" || field === "month" ? field : null;
}

function isAllValidBits(validity: Uint32Array, count: number): boolean {
  const full = count >>> 5;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  for (let w = 0; w < full; w++) {
    if ((validity[w] as number) !== 0xffff_ffff) return false;
  }
  const rem = count & 31;
  if (rem !== 0) {
    const mask = ((1 << rem) >>> 0) - 1;
    if (((validity[full] as number) & mask) !== mask) return false;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return true;
}

/** Dense non-null safe timestamp extraction into `outArr`; false if any value leaves ±8e15 µs. */
function extractDenseTimestamp(
  unitCode: number,
  vals: Float64Array,
  count: number,
  outArr: Float64Array,
): boolean {
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (unitCode === UNIT_DOW) {
    for (let i = 0; i < count; i++) {
      const raw = vals[i] as number;
      if (!(raw <= 8_000_000_000_000_000 && raw >= -8_000_000_000_000_000)) return false;
      let days = Math.floor(raw * INV_US_PER_DAY);
      const dayStart = days * US_PER_DAY;
      if (dayStart > raw) days -= 1;
      else if (dayStart + US_PER_DAY <= raw) days += 1;
      const r = (days + 6) % 7;
      outArr[i] = r < 0 ? r + 7 : r + 0;
    }
    return true;
  }
  if (unitCode === UNIT_ISODOW) {
    for (let i = 0; i < count; i++) {
      const raw = vals[i] as number;
      if (!(raw <= 8_000_000_000_000_000 && raw >= -8_000_000_000_000_000)) return false;
      let days = Math.floor(raw * INV_US_PER_DAY);
      const dayStart = days * US_PER_DAY;
      if (dayStart > raw) days -= 1;
      else if (dayStart + US_PER_DAY <= raw) days += 1;
      const r = (days + 5) % 7;
      outArr[i] = (r < 0 ? r + 7 : r) + 1;
    }
    return true;
  }
  const table = getDayTable();
  if (unitCode === UNIT_YEAR) {
    for (let i = 0; i < count; i++) {
      const raw = vals[i] as number;
      if (!(raw <= 8_000_000_000_000_000 && raw >= -8_000_000_000_000_000)) return false;
      let days = Math.floor(raw * INV_US_PER_DAY);
      const dayStart = days * US_PER_DAY;
      if (dayStart > raw) days -= 1;
      else if (dayStart + US_PER_DAY <= raw) days += 1;
      const idx = days + DAY_TABLE_OFFSET;
      outArr[i] =
        idx >>> 0 < DAY_TABLE_LEN
          ? (table[idx] as number) >>> 12
          : extractCalendarSlowInt(days, UNIT_YEAR);
    }
    return true;
  }
  if (unitCode === UNIT_MONTH) {
    for (let i = 0; i < count; i++) {
      const raw = vals[i] as number;
      if (!(raw <= 8_000_000_000_000_000 && raw >= -8_000_000_000_000_000)) return false;
      let days = Math.floor(raw * INV_US_PER_DAY);
      const dayStart = days * US_PER_DAY;
      if (dayStart > raw) days -= 1;
      else if (dayStart + US_PER_DAY <= raw) days += 1;
      const idx = days + DAY_TABLE_OFFSET;
      outArr[i] =
        idx >>> 0 < DAY_TABLE_LEN
          ? ((table[idx] as number) >>> 5) & 15
          : extractCalendarSlowInt(days, UNIT_MONTH);
    }
    return true;
  }
  if (unitCode === UNIT_DAY) {
    for (let i = 0; i < count; i++) {
      const raw = vals[i] as number;
      if (!(raw <= 8_000_000_000_000_000 && raw >= -8_000_000_000_000_000)) return false;
      let days = Math.floor(raw * INV_US_PER_DAY);
      const dayStart = days * US_PER_DAY;
      if (dayStart > raw) days -= 1;
      else if (dayStart + US_PER_DAY <= raw) days += 1;
      const idx = days + DAY_TABLE_OFFSET;
      outArr[i] =
        idx >>> 0 < DAY_TABLE_LEN
          ? (table[idx] as number) & 31
          : extractCalendarSlowInt(days, UNIT_DAY);
    }
    return true;
  }
  for (let i = 0; i < count; i++) {
    const raw = vals[i] as number;
    if (!(raw <= 8_000_000_000_000_000 && raw >= -8_000_000_000_000_000)) return false;
    let days = Math.floor(raw * INV_US_PER_DAY);
    const dayStart = days * US_PER_DAY;
    if (dayStart > raw) days -= 1;
    else if (dayStart + US_PER_DAY <= raw) days += 1;
    const idx = days + DAY_TABLE_OFFSET;
    outArr[i] =
      idx >>> 0 < DAY_TABLE_LEN
        ? ((table[idx] as number) >>> 9) & 7
        : extractCalendarSlowInt(days, UNIT_QUARTER);
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return true;
}

/** Dense non-null date extraction into `outArr`; false on ±Infinity sentinel. */
function extractDenseDate(
  unitCode: number,
  vals: Int32Array,
  count: number,
  outArr: Float64Array,
): boolean {
  if (unitCode === UNIT_DOW) {
    for (let i = 0; i < count; i++) {
      const days = vals[i] ?? 0;
      if (days === DATE_POS_INFINITY || days === DATE_NEG_INFINITY) return false;
      const r = (days + 6) % 7;
      outArr[i] = r < 0 ? r + 7 : r + 0;
    }
    return true;
  }
  if (unitCode === UNIT_ISODOW) {
    for (let i = 0; i < count; i++) {
      const days = vals[i] ?? 0;
      if (days === DATE_POS_INFINITY || days === DATE_NEG_INFINITY) return false;
      const r = (days + 5) % 7;
      outArr[i] = (r < 0 ? r + 7 : r) + 1;
    }
    return true;
  }
  const table = getDayTable();
  if (unitCode === UNIT_YEAR) {
    for (let i = 0; i < count; i++) {
      const days = vals[i] ?? 0;
      if (days === DATE_POS_INFINITY || days === DATE_NEG_INFINITY) return false;
      const idx = days + DAY_TABLE_OFFSET;
      outArr[i] =
        idx >= 0 && idx < DAY_TABLE_LEN
          ? (table[idx] ?? 0) >>> 12
          : extractCalendarSlowInt(days, UNIT_YEAR);
    }
    return true;
  }
  if (unitCode === UNIT_MONTH) {
    for (let i = 0; i < count; i++) {
      const days = vals[i] ?? 0;
      if (days === DATE_POS_INFINITY || days === DATE_NEG_INFINITY) return false;
      const idx = days + DAY_TABLE_OFFSET;
      outArr[i] =
        idx >= 0 && idx < DAY_TABLE_LEN
          ? ((table[idx] ?? 0) >>> 5) & 15
          : extractCalendarSlowInt(days, UNIT_MONTH);
    }
    return true;
  }
  if (unitCode === UNIT_DAY) {
    for (let i = 0; i < count; i++) {
      const days = vals[i] ?? 0;
      if (days === DATE_POS_INFINITY || days === DATE_NEG_INFINITY) return false;
      const idx = days + DAY_TABLE_OFFSET;
      outArr[i] =
        idx >= 0 && idx < DAY_TABLE_LEN
          ? (table[idx] ?? 0) & 31
          : extractCalendarSlowInt(days, UNIT_DAY);
    }
    return true;
  }
  for (let i = 0; i < count; i++) {
    const days = vals[i] ?? 0;
    if (days === DATE_POS_INFINITY || days === DATE_NEG_INFINITY) return false;
    const idx = days + DAY_TABLE_OFFSET;
    outArr[i] =
      idx >= 0 && idx < DAY_TABLE_LEN
        ? ((table[idx] ?? 0) >>> 9) & 7
        : extractCalendarSlowInt(days, UNIT_QUARTER);
  }
  return true;
}

interface Int128ExtractBuffers {
  readonly output: FlatVector;
  readonly limbs: Uint32Array;
  readonly scales: Uint16Array;
  readonly specials: Uint8Array;
}

class TemporalExtract implements Compiled {
  readonly #capacity: number;
  readonly #floatOutput: FlatVector | null;
  readonly #safeOutput: FlatVector | null;
  #int128Output: FlatVector | null = null;
  #limbs: Uint32Array | null = null;
  #scales: Uint16Array | null = null;
  #specials: Uint8Array | null = null;
  readonly #safeCoeffs: Float64Array | null;
  readonly #floats: Float64Array | null;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly field: Compiled,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    const floating = type.kind === "float64";
    this.#capacity = arena.capacity;
    arena.take(arena.capacity * (floating ? 8 : 27) + 4096);
    this.#validity = arena.validity();
    if (floating) {
      const floats = new Float64Array(arena.capacity);
      this.#floats = floats;
      this.#safeCoeffs = null;
      this.#floatOutput = {
        form: "flat",
        type,
        length: 0,
        validity: this.#validity,
        data: { layout: "f64", values: floats },
      };
      this.#safeOutput = null;
    } else {
      const safeCoeffs = new Float64Array(arena.capacity);
      this.#floats = null;
      this.#safeCoeffs = safeCoeffs;
      this.#floatOutput = null;
      this.#safeOutput = {
        form: "flat",
        type,
        length: 0,
        validity: this.#validity,
        data: {
          layout: "decimal",
          scale: 0,
          scales: null,
          coefficients: { repr: "safe", values: safeCoeffs },
          specials: null,
        },
      };
    }
  }
  #ensureInt128(): Int128ExtractBuffers {
    if (
      this.#int128Output === null ||
      this.#limbs === null ||
      this.#scales === null ||
      this.#specials === null
    ) {
      const limbs = new Uint32Array(this.#capacity * 4);
      const scales = new Uint16Array(this.#capacity);
      const specials = new Uint8Array(this.#capacity);
      this.#limbs = limbs;
      this.#scales = scales;
      this.#specials = specials;
      this.#int128Output = {
        form: "flat",
        type: this.type,
        length: 0,
        validity: this.#validity,
        data: {
          layout: "decimal",
          scale: null,
          scales,
          coefficients: { repr: "int128", limbs },
          specials,
        },
      };
    }
    return {
      output: this.#int128Output,
      limbs: this.#limbs,
      scales: this.#scales,
      specials: this.#specials,
    };
  }
  #allNullOutput(length: number): FlatVector {
    this.#validity.fill(0);
    if (this.#floatOutput !== null) {
      this.#floatOutput.length = length;
      this.#floatOutput.validity = this.#validity;
      return this.#floatOutput;
    }
    this.#safeCoeffs?.fill(0, 0, length);
    const out = this.#safeOutput;
    if (out === null) throw new TypeError("TemporalExtract: missing safe output");
    out.length = length;
    out.validity = this.#validity;
    return out;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const fieldV = this.field.evaluate(batch, rows);
    const inputV = this.input.evaluate(batch, rows);
    const fd = flatOf(fieldV).data as VarlenData;
    const id = flatOf(inputV).data;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    const inputType = this.input.type;
    const constField = fieldV.form === "constant";
    if (constField && !isValidSlot(fieldV, 0)) {
      return this.#allNullOutput(batch.length);
    }
    // PostgreSQL STRICT semantics: parse the constant unit lazily only once at least one active
    // row has a non-NULL input, so all-NULL inputs return NULL instead of throwing unit errors.
    let constUnit: TemporalField | null = null;
    if (constField) {
      let hasNonNullInput = false;
      if (inputV.form === "constant") {
        hasNonNullInput = count > 0 && isValidSlot(inputV, 0);
      } else if (inputV.validity === null) {
        hasNonNullInput = count > 0;
      } else {
        const iv = inputV.validity;
        for (let k = 0; k < count; k++) {
          const row = rows === null ? k : (active[k] ?? 0);
          if ((((iv[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0) {
            hasNonNullInput = true;
            break;
          }
        }
      }
      if (!hasNonNullInput) {
        return this.#allNullOutput(batch.length);
      }
      constUnit = parseExtractField(fd, 0, inputType);
    }

    // Fast allocation-free lookup-table path for common calendar extractions over finite
    // safe timestamps/dates (including flat BigInt64 timestamps widened in place when safe).
    const unitCode = constUnit !== null ? fastUnitCode(constUnit) : -1;
    if (
      unitCode >= 0 &&
      inputV.form === "flat" &&
      ((id.layout === "int64" && inputType.kind !== "time") ||
        (id.layout === "i32" && inputType.kind === "date"))
    ) {
      const validity = inputV.validity;
      const allValid = validity === null || (rows === null && isAllValidBits(validity, count));
      const outValidity = this.#validity;
      const outArr = this.#floats ?? this.#safeCoeffs;
      if (outArr === null) throw new TypeError("TemporalExtract: missing output buffer");
      const isDate = id.layout === "i32";
      let safeTsVals: Float64Array | null = null;
      if (id.layout === "int64") {
        if (id.values.repr === "safe") {
          safeTsVals = id.values.values;
        } else if (widenSafeInt64(id.values.values, outArr, active, rows, validity, count)) {
          safeTsVals = outArr;
        }
      }
      if (id.layout === "i32" || safeTsVals !== null) {
        const tsVals = safeTsVals;
        let ok = true;
        if (rows === null && allValid) {
          ok =
            id.layout === "i32"
              ? extractDenseDate(unitCode, id.values, count, outArr)
              : tsVals !== null && extractDenseTimestamp(unitCode, tsVals, count, outArr);
        } else {
          const safeVals = id.layout === "i32" ? id.values : tsVals;
          if (safeVals === null) throw new TypeError("TemporalExtract: missing safe buffer");
          const table = unitCode <= UNIT_QUARTER ? getDayTable() : null;
          if (validity !== null) outValidity.fill(0);
          for (let k = 0; k < count; k++) {
            const row = rows === null ? k : (active[k] ?? 0);
            if (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) {
              outArr[row] = 0;
              continue;
            }
            let days: number;
            if (isDate) {
              const raw = safeVals[row] ?? 0;
              if (raw === DATE_POS_INFINITY || raw === DATE_NEG_INFINITY) {
                ok = false;
                break;
              }
              days = raw;
            } else {
              const raw = safeVals[row] ?? 0;
              // Stay well within safe JS integer range (|raw| <= 8e15 µs covers ~253 years around 2000).
              if (!(raw <= 8_000_000_000_000_000 && raw >= -8_000_000_000_000_000)) {
                ok = false;
                break;
              }
              days = Math.floor(raw * INV_US_PER_DAY);
              const dayStart = days * US_PER_DAY;
              if (dayStart > raw) days -= 1;
              else if (dayStart + US_PER_DAY <= raw) days += 1;
            }
            let n: number;
            if (unitCode === UNIT_DOW) {
              const r = (days + 6) % 7;
              n = r < 0 ? r + 7 : r + 0;
            } else if (unitCode === UNIT_ISODOW) {
              const r = (days + 5) % 7;
              n = (r < 0 ? r + 7 : r) + 1;
            } else {
              const idx = days + DAY_TABLE_OFFSET;
              if (table !== null && idx >= 0 && idx < DAY_TABLE_LEN) {
                const packed = table[idx] ?? 0;
                n =
                  unitCode === UNIT_YEAR
                    ? packed >>> 12
                    : unitCode === UNIT_MONTH
                      ? (packed >>> 5) & 15
                      : unitCode === UNIT_DAY
                        ? packed & 31
                        : (packed >>> 9) & 7;
              } else {
                n = extractCalendarSlowInt(days, unitCode);
              }
            }
            outArr[row] = n;
            if (validity !== null) {
              outValidity[row >>> 5] = (outValidity[row >>> 5] ?? 0) | (1 << (row & 31));
            }
          }
        }
        if (ok) {
          const out = this.#floatOutput ?? this.#safeOutput;
          if (out === null) throw new TypeError("TemporalExtract: missing output");
          out.length = batch.length;
          out.validity = allValid ? null : outValidity;
          return out;
        }
      }
    }

    const outValidity = this.#validity;
    outValidity.fill(0);
    const floats = this.#floats;
    if (floats !== null && this.#floatOutput !== null) {
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        if (!isValidSlot(fieldV, row) || !isValidSlot(inputV, row)) continue;
        const unit = constUnit ?? parseExtractField(fd, slotIndex(fieldV, row), inputType);
        const ii = slotIndex(inputV, row);
        const rawDays = id.layout === "i32" ? (id.values[ii] ?? 0) : 0;
        const rawMicros = id.layout === "int64" ? int64At(id.values, ii) : 0n;
        const extracted = extractCalendarField(unit, inputType, rawDays, rawMicros);
        if (extracted === null) continue;
        const [coeff, scale, special] = extracted;
        if (special === 2) floats[row] = Infinity;
        else if (special === 3) floats[row] = -Infinity;
        else if (scale === 0) floats[row] = Number(coeff);
        else {
          const factor = 10n ** BigInt(scale);
          floats[row] = Number(coeff / factor) + Number(coeff % factor) / 10 ** scale;
        }
        outValidity[row >>> 5] = (outValidity[row >>> 5] ?? 0) | (1 << (row & 31));
      }
      this.#floatOutput.length = batch.length;
      this.#floatOutput.validity = outValidity;
      return this.#floatOutput;
    }

    const safeCoeffs = this.#safeCoeffs;
    const safeOutput = this.#safeOutput;
    if (safeCoeffs === null || safeOutput === null)
      throw new TypeError("TemporalExtract: missing decimal output");
    let wide: Int128ExtractBuffers | null = null;
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(fieldV, row) || !isValidSlot(inputV, row)) {
        if (wide === null) safeCoeffs[row] = 0;
        continue;
      }
      const unit = constUnit ?? parseExtractField(fd, slotIndex(fieldV, row), inputType);
      const ii = slotIndex(inputV, row);
      const rawDays = id.layout === "i32" ? (id.values[ii] ?? 0) : 0;
      const rawMicros = id.layout === "int64" ? int64At(id.values, ii) : 0n;
      const extracted = extractCalendarField(unit, inputType, rawDays, rawMicros);
      if (extracted === null) {
        if (wide === null) safeCoeffs[row] = 0;
        continue;
      }
      const [coeff, scale, special] = extracted;
      if (
        wide === null &&
        special === 0 &&
        scale === 0 &&
        coeff >= -MAX_SAFE_BIG &&
        coeff <= MAX_SAFE_BIG
      ) {
        safeCoeffs[row] = Number(coeff) + 0;
      } else {
        if (wide === null) {
          wide = this.#ensureInt128();
          wide.specials.fill(0);
          for (let p = 0; p < k; p++) {
            const prevRow = active[p] ?? 0;
            if ((((outValidity[prevRow >>> 5] ?? 0) >>> (prevRow & 31)) & 1) === 0) continue;
            setInt128(wide.limbs, prevRow, BigInt(safeCoeffs[prevRow] ?? 0));
            wide.scales[prevRow] = 0;
            wide.specials[prevRow] = 0;
          }
        }
        wide.specials[row] = special;
        if (special === 0) {
          setInt128(wide.limbs, row, coeff);
          wide.scales[row] = scale;
        } else {
          setInt128(wide.limbs, row, 0n);
          wide.scales[row] = 0;
        }
      }
      outValidity[row >>> 5] = (outValidity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    if (wide === null) {
      safeOutput.length = batch.length;
      safeOutput.validity = outValidity;
      return safeOutput;
    }
    wide.output.length = batch.length;
    wide.output.validity = outValidity;
    return wide.output;
  }
}

// --- MAKE_DATE / MAKE_TIMESTAMP ----------------------------------------------------------

function validateMakeDate(year: number, month: number, day: number): number {
  if (year === 0 || month < 1 || month > 12 || day < 1)
    throw new DatetimeOverflowError(
      `date field value out of range: ${String(year)}-${String(month)}-${String(day)}`,
    );
  const astroYear = year < 0 ? year + 1 : year;
  const days = daysFromCivil(astroYear, month, day);
  const civil = civilFromDays(days);
  if (
    civil[0] !== astroYear ||
    civil[1] !== month ||
    civil[2] !== day ||
    days < DATE_MIN ||
    days > DATE_MAX
  )
    throw new DatetimeOverflowError(
      `date field value out of range: ${String(year)}-${String(month)}-${String(day)}`,
    );
  return days;
}

class MakeDateNode implements Compiled {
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
    const vecs = this.args.map((a) => a.evaluate(batch, rows));
    const [yv, mv, dv] = vecs;
    if (!yv || !mv || !dv) throw new TypeError("MAKE_DATE takes three arguments");
    const out = (this.#out.data as { values: Int32Array }).values;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(yv, row) || !isValidSlot(mv, row) || !isValidSlot(dv, row)) continue;
      out[row] = validateMakeDate(readInt32(yv, row), readInt32(mv, row), readInt32(dv, row));
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = this.#validity;
    return this.#out;
  }
}

class MakeTimestampNode implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  readonly #values: BigInt64Array;
  constructor(
    readonly type: PhysicalType,
    readonly args: readonly Compiled[],
    arena: OutputArena,
  ) {
    arena.take(8 * arena.capacity);
    this.#values = new BigInt64Array(arena.capacity);
    this.#validity = arena.validity();
    this.#out = {
      form: "flat",
      type,
      length: 0,
      validity: this.#validity,
      data: { layout: "int64", values: { repr: "int64", values: this.#values } },
    };
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const vecs = this.args.map((a) => a.evaluate(batch, rows));
    const [yv, mv, dv, hv, miv, sv] = vecs;
    if (!yv || !mv || !dv || !hv || !miv || !sv)
      throw new TypeError("MAKE_TIMESTAMP takes six arguments");
    const sd = flatOf(sv).data as { values: Float64Array };
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (vecs.some((v) => !isValidSlot(v, row))) continue;
      const days = validateMakeDate(readInt32(yv, row), readInt32(mv, row), readInt32(dv, row));
      const hour = readInt32(hv, row);
      const min = readInt32(miv, row);
      const sec = sd.values[slotIndex(sv, row)] ?? 0;
      if (
        !Number.isFinite(sec) ||
        hour < 0 ||
        hour > 24 ||
        min < 0 ||
        min > 59 ||
        sec < 0 ||
        sec > 60 ||
        (hour === 24 && (min !== 0 || sec !== 0))
      )
        throw new DatetimeOverflowError("time field value out of range");
      const secMicros = BigInt(Math.round(sec * 1_000_000));
      const micros =
        BigInt(days) * MICROS_PER_DAY_BIG + BigInt(hour * 3600 + min * 60) * 1_000_000n + secMicros;
      if (micros < TIMESTAMP_MIN || micros >= TIMESTAMP_END)
        throw new DatetimeOverflowError("timestamp out of range");
      this.#values[row] = micros;
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    return this.#out;
  }
}

// --- AGE(timestamp[tz], timestamp[tz]) ---------------------------------------------------

function computeAge(aMicros: bigint, bMicros: bigint): readonly [number, number, bigint] {
  const aPosInf = aMicros === TIMESTAMP_POS_INFINITY;
  const aNegInf = aMicros === TIMESTAMP_NEG_INFINITY;
  const bPosInf = bMicros === TIMESTAMP_POS_INFINITY;
  const bNegInf = bMicros === TIMESTAMP_NEG_INFINITY;
  if (aPosInf || aNegInf || bPosInf || bNegInf) {
    if ((aPosInf && bPosInf) || (aNegInf && bNegInf))
      throw new DatetimeOverflowError("interval out of range");
    if (aPosInf || bNegInf) return [INT32_MAX, INT32_MAX, INT64_MAX];
    return [INT32_MIN, INT32_MIN, INT64_MIN];
  }
  let sign = 1;
  let hi = aMicros;
  let lo = bMicros;
  if (hi < lo) {
    sign = -1;
    [hi, lo] = [lo, hi];
  }
  const [hiDays, hiTime] = splitTimestamp(hi);
  const [loDays, loTime] = splitTimestamp(lo);
  const [hiY, hiM, hiD] = civilFromDays(hiDays);
  const [loY, loM, loD] = civilFromDays(loDays);
  let micros = hiTime - loTime;
  let days = hiD - loD;
  let months = (hiY - loY) * 12 + (hiM - loM);
  if (micros < 0n) {
    micros += MICROS_PER_DAY_BIG;
    days -= 1;
  }
  if (days < 0) {
    // PostgreSQL timestamp_age borrows the length of the earlier timestamp's month.
    days += daysInMonth(loY, loM);
    months -= 1;
  }
  return [
    months === 0 ? 0 : sign * months,
    days === 0 ? 0 : sign * days,
    micros === 0n ? 0n : BigInt(sign) * micros,
  ];
}

class AgeNode implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  readonly #months: Int32Array;
  readonly #days: Int32Array;
  readonly #micros: BigInt64Array;
  constructor(
    readonly type: PhysicalType,
    readonly left: Compiled,
    readonly right: Compiled,
    arena: OutputArena,
  ) {
    arena.take(16 * arena.capacity + 4096);
    this.#months = new Int32Array(arena.capacity);
    this.#days = new Int32Array(arena.capacity);
    this.#micros = new BigInt64Array(arena.capacity);
    this.#validity = arena.validity();
    this.#out = {
      form: "flat",
      type,
      length: 0,
      validity: this.#validity,
      data: {
        layout: "interval",
        months: this.#months,
        days: this.#days,
        micros: { repr: "int64", values: this.#micros },
      },
    };
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const l = this.left.evaluate(batch, rows);
    const r = this.right.evaluate(batch, rows);
    const ld = flatOf(l).data;
    const rd = flatOf(r).data;
    if (ld.layout !== "int64" || rd.layout !== "int64")
      throw new TypeError("AGE expects timestamp inputs");
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(l, row) || !isValidSlot(r, row)) continue;
      const [m, d, us] = computeAge(
        int64At(ld.values, slotIndex(l, row)),
        int64At(rd.values, slotIndex(r, row)),
      );
      this.#months[row] = m;
      this.#days[row] = d;
      this.#micros[row] = us;
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    return this.#out;
  }
}

// --- TO_CHAR / TO_DATE / TO_TIMESTAMP ----------------------------------------------------

const MONTHS =
  "January February March April May June July August September October November December".split(
    " ",
  );
const DAYS = "Sunday Monday Tuesday Wednesday Thursday Friday Saturday".split(" ");
const ROMAN_MONTHS = "I II III IV V VI VII VIII IX X XI XII".split(" ");
const CASE_SENSITIVE_DATE_TOKENS = new Set(
  "MONTH MON DAY DY AM PM A.M. P.M. BC AD B.C. A.D. RM TZ TH".split(" "),
);
const UNSUPPORTED_DATE_TOKENS = ["TZD", "TM", "SP"] as const;
const DATE_TOKENS =
  "MONTH Y,YYY SSSSS HH24 HH12 YYYY IYYY IDDD SSSS A.M. P.M. B.C. A.D. DDD DAY MON YYY IYY TZH TZM FF1 FF2 FF3 FF4 FF5 FF6 DY IW ID IY WW CC RM OF MS US TZ HH MI SS YY MM DD AM PM BC AD TH Q W D I Y J".split(
    " ",
  );

interface TemplateItem {
  readonly token?: string;
  readonly rawToken?: string;
  readonly literal?: string;
  readonly fill: boolean;
}

function parseDateTemplate(template: string): TemplateItem[] {
  const items: TemplateItem[] = [];
  const upper = template.toUpperCase();
  let index = 0;
  let fill = false;
  while (index < template.length) {
    if (template[index] === '"') {
      const close = template.indexOf('"', index + 1);
      const end = close === -1 ? template.length : close;
      items.push({ literal: template.slice(index + 1, end), fill: false });
      index = end + 1;
      continue;
    }
    if (upper.startsWith("FM", index)) {
      fill = true;
      index += 2;
      continue;
    }
    if (upper.startsWith("FX", index)) {
      index += 2;
      continue;
    }
    const unsupported = UNSUPPORTED_DATE_TOKENS.find((c) => upper.startsWith(c, index));
    if (unsupported !== undefined) {
      throw new UnsupportedPlanError(
        `TO_CHAR/TO_DATE does not support datetime template token "${template.slice(index, index + unsupported.length)}"`,
      );
    }
    const token = DATE_TOKENS.find((c) => upper.startsWith(c, index));
    if (token !== undefined) {
      const rawToken = template.slice(index, index + token.length);
      items.push({
        token,
        rawToken: CASE_SENSITIVE_DATE_TOKENS.has(token) ? rawToken : token,
        fill,
      });
      fill = false;
      index += token.length;
      continue;
    }
    items.push({ literal: template[index] ?? "", fill: false });
    index++;
  }
  return items;
}

function padNum(val: number, width: number, fill: boolean): string {
  return fill ? String(val) : String(val).padStart(width, "0");
}

function caseWord(word: string, token: string): string {
  if (token === token.toUpperCase()) return word.toUpperCase();
  if (token === token.toLowerCase()) return word.toLowerCase();
  return word;
}

function ordinalSuffix(numText: string, upper: boolean): string {
  const n = Math.abs(Number.parseInt(numText, 10));
  if (!Number.isFinite(n)) return upper ? "TH" : "th";
  const mod100 = n % 100;
  const suffix =
    mod100 >= 11 && mod100 <= 13
      ? "th"
      : n % 10 === 1
        ? "st"
        : n % 10 === 2
          ? "nd"
          : n % 10 === 3
            ? "rd"
            : "th";
  return upper ? suffix.toUpperCase() : suffix;
}

function formatDatetimeTemplate(micros: bigint, zoned: boolean, template: string): string | null {
  if (micros === TIMESTAMP_POS_INFINITY || micros === TIMESTAMP_NEG_INFINITY) return null;
  const [days, timeMicros] = splitTimestamp(micros);
  const [astroYear, month, day] = civilFromDays(days);
  const pgYear = pgYearFromAstro(astroYear);
  const isBc = astroYear <= 0;
  const displayYear = isBc ? 1 - astroYear : astroYear;
  const totalSec = Number(timeMicros / 1_000_000n);
  const fracMicros = Number(timeMicros % 1_000_000n);
  const hours = Math.floor(totalSec / 3600);
  const minutes = Math.floor((totalSec % 3600) / 60);
  const seconds = totalSec % 60;
  const dow = dowFromDays(days);
  const doy = doyFromDays(days, astroYear);
  const [isoAstroYear, isoW] = isoWeekAndYear(days);
  const isoDisplayYear = isoAstroYear <= 0 ? 1 - isoAstroYear : isoAstroYear;
  const parts: string[] = [];
  for (const item of parseDateTemplate(template)) {
    if (item.literal !== undefined) {
      parts.push(item.literal);
      continue;
    }
    const token = item.token ?? "";
    const rawToken = item.rawToken ?? token;
    const fill = item.fill;
    switch (token) {
      case "YYYY":
        parts.push(padNum(displayYear, 4, fill));
        break;
      case "Y,YYY":
        parts.push(
          `${String(Math.floor(displayYear / 1000))},${String(displayYear % 1000).padStart(3, "0")}`,
        );
        break;
      case "YYY":
        parts.push(padNum(displayYear % 1000, 3, fill));
        break;
      case "YY":
        parts.push(padNum(displayYear % 100, 2, fill));
        break;
      case "Y":
        parts.push(String(displayYear % 10));
        break;
      case "IYYY":
        parts.push(padNum(isoDisplayYear, 4, fill));
        break;
      case "IYY":
        parts.push(padNum(isoDisplayYear % 1000, 3, fill));
        break;
      case "IY":
        parts.push(padNum(isoDisplayYear % 100, 2, fill));
        break;
      case "I":
        parts.push(String(isoDisplayYear % 10));
        break;
      case "CC": {
        const cc = pgCentury(pgYear);
        parts.push(cc < 0 ? `-${padNum(-cc, 2, fill)}` : padNum(cc, 2, fill));
        break;
      }
      case "MM":
        parts.push(padNum(month, 2, fill));
        break;
      case "RM": {
        const roman = caseWord(ROMAN_MONTHS[month - 1] ?? "", rawToken);
        parts.push(fill ? roman : roman.padEnd(4, " "));
        break;
      }
      case "DD":
        parts.push(padNum(day, 2, fill));
        break;
      case "DDD":
        parts.push(padNum(doy, 3, fill));
        break;
      case "IDDD": {
        const isoJan4 = daysFromCivil(isoAstroYear, 1, 4);
        const isoYearStart = isoJan4 - (isoDowFromDays(isoJan4) - 1);
        parts.push(padNum(days - isoYearStart + 1, 3, fill));
        break;
      }
      case "D":
        parts.push(String(dow + 1));
        break;
      case "ID":
        parts.push(String(dow === 0 ? 7 : dow));
        break;
      case "Q":
        parts.push(String(Math.floor((month - 1) / 3) + 1));
        break;
      case "IW":
        parts.push(padNum(isoW, 2, fill));
        break;
      case "WW":
        parts.push(padNum(Math.floor((doy - 1) / 7) + 1, 2, fill));
        break;
      case "W":
        parts.push(String(Math.floor((day - 1) / 7) + 1));
        break;
      case "J":
        parts.push(String(days + PG_EPOCH_JULIAN_DAY));
        break;
      case "HH24":
        parts.push(padNum(hours, 2, fill));
        break;
      case "HH12":
      case "HH":
        parts.push(padNum(hours % 12 === 0 ? 12 : hours % 12, 2, fill));
        break;
      case "MI":
        parts.push(padNum(minutes, 2, fill));
        break;
      case "SS":
        parts.push(padNum(seconds, 2, fill));
        break;
      case "SSSSS":
      case "SSSS":
        parts.push(String(totalSec));
        break;
      case "MS":
        parts.push(String(Math.floor(fracMicros / 1000)).padStart(3, "0"));
        break;
      case "US":
        parts.push(String(fracMicros).padStart(6, "0"));
        break;
      case "FF1":
      case "FF2":
      case "FF3":
      case "FF4":
      case "FF5":
      case "FF6": {
        const width = Number(token[2]);
        parts.push(String(fracMicros).padStart(6, "0").slice(0, width));
        break;
      }
      case "TZ":
        if (zoned) parts.push(rawToken === rawToken.toLowerCase() ? "utc" : "UTC");
        break;
      case "TZH":
        parts.push("+00");
        break;
      case "TZM":
        parts.push("00");
        break;
      case "OF":
        parts.push("+00");
        break;
      case "AM":
      case "PM":
        parts.push(caseWord(hours < 12 ? "AM" : "PM", rawToken));
        break;
      case "A.M.":
      case "P.M.":
        parts.push(caseWord(hours < 12 ? "A.M." : "P.M.", rawToken));
        break;
      case "BC":
      case "AD":
        parts.push(caseWord(isBc ? "BC" : "AD", rawToken));
        break;
      case "B.C.":
      case "A.D.":
        parts.push(caseWord(isBc ? "B.C." : "A.D.", rawToken));
        break;
      case "MONTH": {
        const w = caseWord(MONTHS[month - 1] ?? "", rawToken);
        parts.push(fill ? w : w.padEnd(9, " "));
        break;
      }
      case "MON":
        parts.push(caseWord((MONTHS[month - 1] ?? "").slice(0, 3), rawToken));
        break;
      case "DAY": {
        const w = caseWord(DAYS[dow] ?? "", rawToken);
        parts.push(fill ? w : w.padEnd(9, " "));
        break;
      }
      case "DY":
        parts.push(caseWord((DAYS[dow] ?? "").slice(0, 3), rawToken));
        break;
      case "TH":
        parts.push(ordinalSuffix(parts.at(-1) ?? "", rawToken === "TH"));
        break;
      default:
        parts.push(rawToken);
    }
  }
  return parts.join("");
}

/** Rounds a decimal `(coeff, scale)` half-away-from-zero to `fracDigits` fractional digits. */
function roundNumericToString(coeff: bigint, scale: number, fracDigits: number): [string, boolean] {
  const neg = coeff < 0n;
  const abs = neg ? -coeff : coeff;
  let scaled: bigint;
  if (fracDigits >= scale) scaled = abs * 10n ** BigInt(fracDigits - scale);
  else scaled = roundDecimalCoefficient(abs, scale, fracDigits);
  const digits = scaled.toString();
  if (fracDigits === 0) return [digits, neg];
  const padded = digits.length <= fracDigits ? digits.padStart(fracDigits + 1, "0") : digits;
  const cut = padded.length - fracDigits;
  return [`${padded.slice(0, cut)}.${padded.slice(cut)}`, neg];
}

/** Formats a numeric/float/int value using PostgreSQL numeric TO_CHAR template. */
function formatNumberTemplate(
  rounded: string,
  negative: boolean,
  template: string,
  options: {
    readonly effectiveFractionDigits?: number;
    readonly omitDecimal?: boolean;
    readonly special?: "nan" | "inf";
  } = {},
): string {
  const fill = /FM/i.test(template);
  const body = template.replace(/FM/gi, "");
  const unsupported = /[^90.,SMIsmi\s]/.exec(body);
  if (unsupported !== null)
    throw new ExecutionError(
      `TO_CHAR does not support the "${unsupported[0]}" numeric template element`,
      "MINNOW_INVALID_PARAMETER",
      "22023",
    );
  const sIndex = body.search(/S/i);
  const miIndex = body.search(/MI/i);
  const firstDigitOrDot = body.search(/[90.]/);
  const signStyle: "leadingS" | "trailingS" | "leadingMI" | "trailingMI" | "default" =
    sIndex !== -1
      ? firstDigitOrDot !== -1 && sIndex > firstDigitOrDot
        ? "trailingS"
        : "leadingS"
      : miIndex !== -1
        ? firstDigitOrDot !== -1 && miIndex > firstDigitOrDot
          ? "trailingMI"
          : "leadingMI"
        : "default";
  const pattern = body.replace(/S|MI/gi, "");
  if (options.special === "nan") return fill ? "NaN" : " NaN";
  const [integerPattern = "", fractionPattern = ""] = pattern.split(".");
  const fractionDigits = (fractionPattern.match(/[90]/g) ?? []).length;
  const integerSlots = (integerPattern.match(/[90]/g) ?? []).length;
  const [wholeText = "0", fractionText = ""] = rounded.split(".");
  const overflow =
    options.special === "inf" ||
    (wholeText.length > integerSlots && !(wholeText === "0" && integerSlots === 0));
  if (overflow) {
    const mask = pattern.replace(/[90]/g, "#");
    if (signStyle === "leadingS") return (negative ? "-" : "+") + mask;
    if (signStyle === "trailingS") return mask + (negative ? "-" : "+");
    if (signStyle === "leadingMI") return (negative ? "-" : fill ? "" : " ") + mask;
    if (signStyle === "trailingMI") return mask + (negative ? "-" : fill ? "" : " ");
    return (negative ? "-" : fill ? "" : " ") + mask;
  }
  const hasDecimal = pattern.includes(".") && !options.omitDecimal;
  const targetFracLen = options.effectiveFractionDigits ?? fractionDigits;
  let renderedFraction =
    hasDecimal && targetFracLen > 0 ? fractionText.padEnd(targetFracLen, "0") : "";
  if (fill && hasDecimal && renderedFraction.length > 0) {
    // Under FM, strip trailing zeros in fractional '9' positions while keeping '0' positions.
    const fracSlots = fractionPattern.match(/[90]/g) ?? [];
    let minKeep = 0;
    for (let i = 0; i < fracSlots.length; i++) {
      if (fracSlots[i] === "0") minKeep = i + 1;
    }
    let end = renderedFraction.length;
    while (end > minKeep && renderedFraction[end - 1] === "0") end--;
    renderedFraction = renderedFraction.slice(0, end);
  }
  const zeroValue = wholeText === "0" && /^0*$/.test(renderedFraction);
  const effectiveNegative = zeroValue ? false : negative;
  const suppressWholeZero =
    wholeText === "0" &&
    hasDecimal &&
    fractionDigits > 0 &&
    !(fill && zeroValue && integerSlots > 0);
  const digits = suppressWholeZero ? [] : Array.from(wholeText);
  // Count literal leading spaces in integerPattern so they stay outside the sign slot.
  let literalPrefix = "";
  let patternRest = integerPattern;
  while (patternRest.startsWith(" ")) {
    literalPrefix += " ";
    patternRest = patternRest.slice(1);
  }
  const output: string[] = [];
  let index = digits.length - 1;
  let forced = false;
  for (const symbol of Array.from(patternRest).reverse()) {
    if (symbol === "9" || symbol === "0") {
      if (index >= 0) {
        output.unshift(digits[index] ?? "0");
        index--;
      } else if (symbol === "0" || forced) {
        output.unshift("0");
        forced = true;
      } else if (!fill) {
        output.unshift(" ");
      }
    } else if (symbol === ",") {
      if (index >= 0 || forced) output.unshift(",");
      else if (!fill) output.unshift(" ");
    } else {
      output.unshift(symbol);
    }
  }
  let text = output.join("");
  if (patternRest.includes("0")) {
    const firstZero = Array.from(patternRest).findIndex((c) => c === "0");
    const slotsFromFirstZero = (patternRest.slice(firstZero).match(/[90]/g) ?? []).length;
    const rendered = text.replace(/ /g, "");
    if (rendered.replace(/,/g, "").length < slotsFromFirstZero) {
      const needed = slotsFromFirstZero - rendered.replace(/,/g, "").length;
      text =
        (fill ? "" : " ".repeat(Math.max(integerSlots - slotsFromFirstZero, 0))) +
        "0".repeat(needed) +
        rendered;
    }
  }
  if (hasDecimal) text += `.${renderedFraction}`;
  if (signStyle === "trailingMI") {
    const result = literalPrefix + text + (effectiveNegative ? "-" : fill ? "" : " ");
    return fill ? result.trim() : result;
  }
  if (signStyle === "trailingS") {
    const result = literalPrefix + text + (effectiveNegative ? "-" : "+");
    return fill ? result.trim() : result;
  }
  const leading = text.length - text.trimStart().length;
  const sign = effectiveNegative
    ? "-"
    : signStyle === "leadingS"
      ? "+"
      : signStyle === "leadingMI"
        ? fill
          ? ""
          : " "
        : fill
          ? ""
          : " ";
  const result = literalPrefix + " ".repeat(leading) + sign + text.trimStart();
  return fill ? result.trim() : result;
}

function roundFloatForTemplate(
  value: number,
  fractionDigits: number,
  maxSigDigits: number,
): {
  readonly rounded: string;
  readonly effectiveFractionDigits: number;
  readonly omitDecimal: boolean;
} {
  const magnitude = Math.abs(value);
  let effectiveFrac = fractionDigits;
  let omitDecimal = false;
  // PostgreSQL float4_to_char / float8_to_char count the leading '0' for |x| < 1 as 1 digit.
  const intOrder = magnitude >= 1 ? Math.floor(Math.log10(magnitude)) + 1 : 1;
  const cap = Math.max(0, maxSigDigits - intOrder);
  if (cap < effectiveFrac) {
    effectiveFrac = cap;
    if (effectiveFrac === 0) omitDecimal = true;
  }
  const expansion = magnitude.toFixed(Math.min(effectiveFrac + 30, 100));
  const cut = expansion.indexOf(".") + 1 + effectiveFrac;
  const tie = /^50*$/.test(expansion.slice(cut));
  let rounded = magnitude.toFixed(effectiveFrac);
  if (tie) {
    const kept = expansion.slice(0, cut).replace(/\.$/, "");
    const lastDigit = Number(kept.at(-1) ?? "0");
    rounded =
      lastDigit % 2 === 0
        ? Number(kept).toFixed(effectiveFrac)
        : (Number(kept) + 10 ** -effectiveFrac).toFixed(effectiveFrac);
  }
  return { rounded, effectiveFractionDigits: effectiveFrac, omitDecimal };
}

const TZ_REGIONS = "Asia/ America/ Pacific/ Antarctica/ Atlantic/ Indian/ Australia/ Europe/".split(
  " ",
);
/**
 * PostgreSQL 18.3 `Default` timezone abbreviation set: fixed UTC offset in 15-minute units, or an
 * IANA zone (`regionIndex/city`) for dynamic abbreviations whose offset varies by date/DST.
 */
const PG_TIMEZONE_ABBREVS: Readonly<Record<string, number | string>> = (() => {
  const map: Record<string, number | string> = {};
  const packed =
    "42:ACDT,ACSST,CADT,LHST,SADT 38:ACST,CAST -20:ACT,CDT,COT,EST,PET 35:ACWST -12:ADT,BRA,BRT,CLST,GFT,PMST,PYST,UYT,WGT 44:AEDT,AESST,PONT,VUT 40:AEST,CHUT,DDUT,KDT,LIGT,MPT,PGT,TRUT,YAPT 18:AFT -32:AKDT,PST -36:AKST,GAMT 28:ALMST,CXT,ICT,WAST 24:ALMT,BDT,BTT,KGST,PKST,UZST,XJT,YEKST 0/Yerevan:AMST -16:AMT,AST,BOT,EDT 0/Anadyr:ANAST,ANAT 1/Argentina/Buenos_Aires:ARST,ART 36:AWSST,JAYT,JST,KST,PWT,ULAST,WDT 32:AWST,BNT,BORT,CCT,HKT,MYT,PHT,WADT 0:AZOST,EGST,GMT,UCT,UT,UTC,WET,Z,ZULU -4:AZOT,EGT,FNST 0/Baku:AZST,AZT 8:BDST,CEST,CETDST,EET,IST,MEST,MESZ,METDST,SAST -8:BRST,FNT,PMDT,UYST,WGST 4:BST,CET,MET,MEZ,WAT,WETDST 55:CHADT 51:CHAST 2/Rarotonga:CKT 1/Santiago:CLT -24:CST,GALT,MDT 3/Davis:DAVT 2/Easter:EASST,EAST 12:EAT,EEST,EETDST,FET,IDT 52:FJST,NZDT,TOT 48:FJT,GILT,MHT,NZST,NZT,TVT,WAKT,WFT 4/Stanley:FKST,FKT 0/Tbilisi:GEST,GET 1/Guyana:GYT -40:HST,TAHT 5/Chagos:IOT 0/Irkutsk:IRKST,IRKT 14:IRT 0/Bishkek:KGT 2/Kosrae:KOST 0/Krasnoyarsk:KRAST,KRAT 6/Lord_Howe:LHDT 2/Kiritimati:LINT 0/Colombo:LKT 0/Magadan:MAGST,MAGT -38:MART 3/Mawson:MAWT 26:MMT 16:MSD,MUT,RET,SCT 7/Moscow:MSK -28:MST,PDT 20:MUST,MVT,PKT,TFT,TJT,UZT -10:NDT -14:NFT,NST 0/Novosibirsk:NOVST,NOVT 23:NPT 2/Niue:NUT 0/Omsk:OMSST,OMST 0/Kamchatka:PETST,PETT 1/Asuncion:PYT 0/Singapore:SGT 2/Fakaofo:TKT 0/Ashgabat:TMT 0/Ulaanbaatar:ULAT 1/Caracas:VET 0/Vladivostok:VLAST,VLAT 7/Volgograd:VOLT 0/Yakutsk:YAKST,YAKT 0/Yekaterinburg:YEKT";
  for (const group of packed.split(" ")) {
    const [val = "", keys = ""] = group.split(":");
    const resolved = val.includes("/")
      ? (TZ_REGIONS[Number(val[0])] ?? "") + val.slice(2)
      : Number(val) * 900;
    for (const key of keys.split(",")) map[key] = resolved;
  }
  return map;
})();

function parseSignedTzOffset(
  rest: string,
  fullInput: string,
  field: string,
): { readonly offsetSec: number; readonly consumed: number; readonly sign: number } {
  const m = /^([+-])(\d+)(?::(\d{1,2}))?/.exec(rest);
  if (m === null)
    throw new ExecutionError(
      `invalid value "${rest.split(/\s/)[0] ?? rest}" for "${field}"`,
      "MINNOW_DATETIME_SYNTAX",
      "22007",
    );
  const sign = m[1] === "-" ? -1 : 1;
  const h = Number(m[2]);
  const min = m[3] !== undefined ? Number(m[3]) : 0;
  if (h > 15 || min > 59)
    throw new ExecutionError(
      `time zone displacement out of range: "${fullInput}"`,
      "MINNOW_DATETIME_OVERFLOW",
      "22009",
    );
  return { offsetSec: sign * (h * 3600 + min * 60), consumed: m[0].length, sign };
}

function parseTemplateDatetime(
  fn: string,
  input: string,
  template: string,
): { readonly days: number; readonly micros: bigint } {
  let year = 1;
  let month = 1;
  let day = 1;
  let hours = 0;
  let clock12 = false;
  let minutes = 0;
  let seconds = 0;
  let fracMicros = 0;
  let pm: boolean | undefined;
  let tzOffsetSec = 0;
  let tzZone: string | undefined;
  let tzSign = 1;
  let cursor = 0;
  const digitsRaw = (width: number, label: string): string => {
    const m = /^\d+/.exec(input.slice(cursor, cursor + width));
    if (m === null)
      throw new ExecutionError(
        `${fn} could not read ${label} at position ${String(cursor + 1)}`,
        "MINNOW_DATETIME_SYNTAX",
        "22007",
      );
    cursor += m[0].length;
    return m[0];
  };
  const digits = (width: number, label: string): number => Number(digitsRaw(width, label));
  const word = (options: readonly string[], label: string): number => {
    const rest = input.slice(cursor).toLowerCase();
    const found = options.findIndex((o) => rest.startsWith(o.toLowerCase()));
    if (found === -1)
      throw new ExecutionError(
        `${fn} could not read ${label} at position ${String(cursor + 1)}`,
        "MINNOW_DATETIME_SYNTAX",
        "22007",
      );
    cursor += options[found]?.length ?? 0;
    return found;
  };
  for (const item of parseDateTemplate(template)) {
    if (item.literal !== undefined) {
      if (cursor < input.length && !/\d/.test(input[cursor] ?? "")) cursor += item.literal.length;
      continue;
    }
    switch (item.token) {
      case "YYYY":
        year = digits(4, "year");
        break;
      case "YY": {
        const yy = digits(2, "year");
        year = yy >= 70 ? 1900 + yy : 2000 + yy;
        break;
      }
      case "MM":
        month = digits(2, "month");
        break;
      case "MONTH":
        month = word(MONTHS, "month name") + 1;
        break;
      case "MON":
        month =
          word(
            MONTHS.map((m) => m.slice(0, 3)),
            "month name",
          ) + 1;
        break;
      case "DD":
        day = digits(2, "day");
        break;
      case "DDD": {
        const ordinal = digits(3, "day of year");
        const d = daysFromCivil(year, 1, 1) + ordinal - 1;
        const [, mm, dd] = civilFromDays(d);
        month = mm;
        day = dd;
        break;
      }
      case "HH24":
        hours = digits(2, "hour");
        clock12 = false;
        break;
      case "HH12":
      case "HH":
        hours = digits(2, "hour");
        clock12 = true;
        break;
      case "MI":
        minutes = digits(2, "minute");
        break;
      case "SS":
        seconds = digits(2, "second");
        break;
      case "MS": {
        const raw = digitsRaw(3, "milliseconds");
        if (cursor < input.length && /\d/.test(input[cursor] ?? ""))
          throw new DatetimeOverflowError(`date/time field value out of range: "${input}"`);
        fracMicros = Number(raw.padEnd(3, "0")) * 1000;
        break;
      }
      case "US": {
        const raw = digitsRaw(6, "microseconds");
        if (cursor < input.length && /\d/.test(input[cursor] ?? ""))
          throw new DatetimeOverflowError(`date/time field value out of range: "${input}"`);
        fracMicros = Number(raw.padEnd(6, "0"));
        break;
      }
      case "FF1":
      case "FF2":
      case "FF3":
      case "FF4":
      case "FF5":
      case "FF6": {
        const width = Number(item.token[2]);
        const m = /^\d+/.exec(input.slice(cursor));
        if (m === null)
          throw new ExecutionError(
            `${fn} could not read fractional seconds at position ${String(cursor + 1)}`,
            "MINNOW_DATETIME_SYNTAX",
            "22007",
          );
        const raw = m[0];
        cursor += raw.length;
        if (raw.length > 6)
          throw new DatetimeOverflowError(`date/time field value out of range: "${input}"`);
        const fullMicros = Number(raw.padEnd(6, "0"));
        const unit = 10 ** (6 - width);
        fracMicros = Math.floor((fullMicros + unit / 2) / unit) * unit;
        break;
      }
      case "AM":
      case "PM":
        pm = word(["am", "pm"], "meridiem") === 1;
        break;
      case "A.M.":
      case "P.M.":
        pm = word(["a.m.", "p.m."], "meridiem") === 1;
        break;
      case "DAY":
        word(DAYS, "day name");
        break;
      case "DY":
        word(
          DAYS.map((d) => d.slice(0, 3)),
          "day name",
        );
        break;
      case "TZ": {
        while (cursor < input.length && /\s/.test(input[cursor] ?? "")) cursor++;
        if (cursor >= input.length) break;
        const rest = input.slice(cursor);
        if (rest.startsWith("+") || rest.startsWith("-")) {
          const parsed = parseSignedTzOffset(rest, input, "TZ");
          tzOffsetSec = parsed.offsetSec;
          tzZone = undefined;
          tzSign = parsed.sign;
          cursor += parsed.consumed;
          break;
        }
        // PostgreSQL matches the longest case-insensitive prefix in pg_timezone_abbrevs.
        let matched: number | string | undefined;
        let matchedLen = 0;
        const maxLen = Math.min(6, rest.length);
        for (let len = maxLen; len >= 1; len--) {
          const entry = PG_TIMEZONE_ABBREVS[rest.slice(0, len).toUpperCase()];
          if (entry !== undefined) {
            matched = entry;
            matchedLen = len;
            break;
          }
        }
        if (matched === undefined)
          throw new ExecutionError(
            `invalid value "${rest.split(/\s/)[0] ?? rest}" for "TZ"`,
            "MINNOW_DATETIME_SYNTAX",
            "22007",
          );
        if (typeof matched === "string") {
          tzZone = matched;
          tzOffsetSec = 0;
        } else {
          tzZone = undefined;
          tzOffsetSec = matched;
        }
        cursor += matchedLen;
        break;
      }
      case "TZH": {
        while (cursor < input.length && /\s/.test(input[cursor] ?? "")) cursor++;
        const rest = input.slice(cursor);
        const m = /^([+-])?(\d+)/.exec(rest);
        if (m === null)
          throw new ExecutionError(
            `invalid value "${rest.split(/\s/)[0] ?? rest}" for "TZH"`,
            "MINNOW_DATETIME_SYNTAX",
            "22007",
          );
        const sign = m[1] === "-" ? -1 : 1;
        const h = Number(m[2]);
        if (h > 15)
          throw new ExecutionError(
            `time zone displacement out of range: "${input}"`,
            "MINNOW_DATETIME_OVERFLOW",
            "22009",
          );
        tzSign = sign;
        tzZone = undefined;
        tzOffsetSec = sign * h * 3600;
        cursor += m[0].length;
        break;
      }
      case "TZM": {
        const rest = input.slice(cursor);
        const m = /^(\d+)/.exec(rest);
        if (m === null)
          throw new ExecutionError(
            `invalid value "${rest.split(/\s/)[0] ?? rest}" for "TZM"`,
            "MINNOW_DATETIME_SYNTAX",
            "22007",
          );
        const min = Number(m[1]);
        if (min > 59)
          throw new ExecutionError(
            `time zone displacement out of range: "${input}"`,
            "MINNOW_DATETIME_OVERFLOW",
            "22009",
          );
        tzOffsetSec += tzSign * min * 60;
        cursor += m[0].length;
        break;
      }
      case "OF": {
        while (cursor < input.length && /\s/.test(input[cursor] ?? "")) cursor++;
        const parsed = parseSignedTzOffset(input.slice(cursor), input, "OF");
        tzZone = undefined;
        tzOffsetSec = parsed.offsetSec;
        tzSign = parsed.sign;
        cursor += parsed.consumed;
        break;
      }
      default:
        throw new ExecutionError(
          `${fn} does not support template field ${item.token ?? ""}`,
          "MINNOW_DATETIME_SYNTAX",
          "22007",
        );
    }
  }
  if (clock12) {
    if (hours < 1 || hours > 12)
      throw new ExecutionError(
        `hour "${String(hours)}" is invalid for the 12-hour clock`,
        "MINNOW_DATETIME_SYNTAX",
        "22007",
      );
    hours = pm === true ? (hours % 12) + 12 : hours % 12;
  } else if (pm !== undefined) {
    hours = pm ? (hours % 12) + 12 : hours % 12;
  }
  if (hours > 23 || minutes > 59 || seconds > 59)
    throw new DatetimeOverflowError(`date/time field value out of range: "${input}"`);
  const days = validateMakeDate(year, month, day);
  let micros =
    BigInt(days) * MICROS_PER_DAY_BIG +
    BigInt(hours * 3600 + minutes * 60 + seconds) * 1_000_000n +
    BigInt(fracMicros);
  if (tzZone !== undefined) {
    let dynamicOffset = ianaOffsetSeconds(tzZone, micros);
    if (dynamicOffset === null)
      throw new ExecutionError(
        `invalid value "${tzZone}" for "TZ"`,
        "MINNOW_DATETIME_SYNTAX",
        "22007",
      );
    // MSK names Moscow standard time specifically (distinct from MSD during 1981-2010 DST).
    if (tzZone === "Europe/Moscow") {
      const janThis = ianaOffsetSeconds(
        tzZone,
        BigInt(validateMakeDate(year, 1, 1)) * MICROS_PER_DAY_BIG,
      );
      const janNext = ianaOffsetSeconds(
        tzZone,
        BigInt(validateMakeDate(year + 1, 1, 1)) * MICROS_PER_DAY_BIG,
      );
      if (
        janThis !== null &&
        janNext !== null &&
        janThis < dynamicOffset &&
        janNext < dynamicOffset
      ) {
        dynamicOffset = Math.max(janThis, janNext);
      }
    }
    micros -= BigInt(dynamicOffset) * 1_000_000n;
  } else if (tzOffsetSec !== 0) {
    micros -= BigInt(tzOffsetSec) * 1_000_000n;
  }
  if (micros < TIMESTAMP_MIN || micros >= TIMESTAMP_END)
    throw new DatetimeOverflowError(`timestamp out of range: "${input}"`);
  return { days, micros };
}

class ToCharNode implements Compiled {
  readonly #out: VarlenTextOut;
  constructor(
    readonly type: PhysicalType,
    readonly value: Compiled,
    readonly template: Compiled,
    arena: OutputArena,
  ) {
    this.#out = new VarlenTextOut(type, arena);
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const valV = this.value.evaluate(batch, rows);
    const tplV = this.template.evaluate(batch, rows);
    const vd = flatOf(valV).data;
    const valType = this.value.type;
    return this.#out.build(batch.length, rows, "to_char", (row) => {
      if (!isValidSlot(valV, row) || !isValidSlot(tplV, row)) return null;
      const tpl = readText(tplV, row);
      const slot = slotIndex(valV, row);
      if (valType.kind === "timestamp" && vd.layout === "int64") {
        return formatDatetimeTemplate(int64At(vd.values, slot), valType.zoned, tpl);
      }
      const body = tpl.replace(/FM|S|MI/gi, "");
      const fractionDigits = ((body.split(".")[1] ?? "").match(/[90]/g) ?? []).length;
      if (vd.layout === "decimal") {
        const sp = specialAt(vd, slot);
        if (sp === 1) return formatNumberTemplate("0", false, tpl, { special: "nan" });
        if (sp === 2) return formatNumberTemplate("0", false, tpl, { special: "inf" });
        if (sp === 3) return formatNumberTemplate("0", true, tpl, { special: "inf" });
        const [rounded, neg] = roundNumericToString(
          coefficientAt(vd, slot),
          scaleAt(vd, slot),
          fractionDigits,
        );
        return formatNumberTemplate(rounded, neg, tpl);
      }
      if (vd.layout === "int64") {
        const v = bigAt(vd.values, slot);
        const [rounded, neg] = roundNumericToString(v, 0, fractionDigits);
        return formatNumberTemplate(rounded, neg, tpl);
      }
      if (vd.layout === "i32") {
        const v = vd.values[slot] ?? 0;
        const [rounded, neg] = roundNumericToString(BigInt(v), 0, fractionDigits);
        return formatNumberTemplate(rounded, neg, tpl);
      }
      if (vd.layout === "f32" || vd.layout === "f64") {
        const v = vd.values[slot] ?? 0;
        if (Number.isNaN(v)) return formatNumberTemplate("0", false, tpl, { special: "nan" });
        if (!Number.isFinite(v)) return formatNumberTemplate("0", v < 0, tpl, { special: "inf" });
        const neg = v < 0 || Object.is(v, -0);
        const maxSigDigits = vd.layout === "f32" ? 6 : 15;
        const { rounded, effectiveFractionDigits, omitDecimal } = roundFloatForTemplate(
          v,
          fractionDigits,
          maxSigDigits,
        );
        return formatNumberTemplate(rounded, neg, tpl, { effectiveFractionDigits, omitDecimal });
      }
      throw new TypeError(`Unsupported TO_CHAR value layout ${vd.layout}`);
    });
  }
}

class ToDateNode implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    readonly template: Compiled,
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const inV = this.input.evaluate(batch, rows);
    const tplV = this.template.evaluate(batch, rows);
    const out = (this.#out.data as { values: Int32Array }).values;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(inV, row) || !isValidSlot(tplV, row)) continue;
      out[row] = parseTemplateDatetime("TO_DATE", readText(inV, row), readText(tplV, row)).days;
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = this.#validity;
    return this.#out;
  }
}

class ToTimestampNode implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  readonly #values: BigInt64Array;
  constructor(
    readonly type: PhysicalType,
    readonly args: readonly Compiled[],
    arena: OutputArena,
  ) {
    arena.take(8 * arena.capacity);
    this.#values = new BigInt64Array(arena.capacity);
    this.#validity = arena.validity();
    this.#out = {
      form: "flat",
      type,
      length: 0,
      validity: this.#validity,
      data: { layout: "int64", values: { repr: "int64", values: this.#values } },
    };
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    if (this.args.length === 1) {
      const arg0 = this.args[0];
      if (!arg0) throw new TypeError("TO_TIMESTAMP missing argument");
      const epV = arg0.evaluate(batch, rows);
      const ed = flatOf(epV).data as { values: Float64Array };
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        if (!isValidSlot(epV, row)) continue;
        const secs = ed.values[slotIndex(epV, row)] ?? 0;
        if (Number.isNaN(secs)) throw new DatetimeOverflowError("timestamp cannot be NaN");
        if (secs === Infinity) {
          this.#values[row] = TIMESTAMP_POS_INFINITY;
        } else if (secs === -Infinity) {
          this.#values[row] = TIMESTAMP_NEG_INFINITY;
        } else {
          // Convert seconds since Unix epoch (1970-01-01) to µs since PG epoch (2000-01-01).
          const wholeSecs = Math.trunc(secs);
          const fracMicros = Math.round((secs - wholeSecs) * 1_000_000);
          const micros = BigInt(wholeSecs) * 1_000_000n + BigInt(fracMicros) - PG_EPOCH_UNIX_MICROS;
          if (micros < TIMESTAMP_MIN || micros >= TIMESTAMP_END)
            throw new DatetimeOverflowError("timestamp out of range");
          this.#values[row] = micros;
        }
        this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
      }
      this.#out.length = batch.length;
      return this.#out;
    }
    const [arg0, arg1] = this.args;
    if (!arg0 || !arg1) throw new TypeError("TO_TIMESTAMP takes two arguments");
    const inV = arg0.evaluate(batch, rows);
    const tplV = arg1.evaluate(batch, rows);
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(inV, row) || !isValidSlot(tplV, row)) continue;
      this.#values[row] = parseTemplateDatetime(
        "TO_TIMESTAMP",
        readText(inV, row),
        readText(tplV, row),
      ).micros;
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    return this.#out;
  }
}

class CalendarMonthIndex implements Compiled {
  readonly #output: FlatVector;
  readonly #outArr: Float64Array;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    if (type.kind !== "float64" && type.kind !== "decimal")
      throw new TypeError(`CalendarMonthIndex expects decimal or float64, got ${type.kind}`);
    if (input.type.kind !== "date" && input.type.kind !== "timestamp")
      throw new TypeError(`CalendarMonthIndex expects date or timestamp, got ${input.type.kind}`);
    arena.take(arena.capacity * 8 + 4096);
    const outArr = new Float64Array(arena.capacity);
    this.#outArr = outArr;
    this.#validity = arena.validity();
    this.#output =
      type.kind === "float64"
        ? {
            form: "flat",
            type,
            length: 0,
            validity: this.#validity,
            data: { layout: "f64", values: outArr },
          }
        : {
            form: "flat",
            type,
            length: 0,
            validity: this.#validity,
            data: {
              layout: "decimal",
              scale: 0,
              scales: null,
              coefficients: { repr: "safe", values: outArr },
              specials: null,
            },
          };
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const inputV = this.input.evaluate(batch, rows);
    const id = flatOf(inputV).data;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    const outArr = this.#outArr;
    const outValidity = this.#validity;
    const isDate = this.input.type.kind === "date";

    if (inputV.form === "flat" && (isDate ? id.layout === "i32" : id.layout === "int64")) {
      const validity = inputV.validity;
      const allValid = validity === null || (rows === null && isAllValidBits(validity, count));
      let safeTsVals: Float64Array | null = null;
      if (!isDate && id.layout === "int64") {
        if (id.values.repr === "safe") {
          safeTsVals = id.values.values;
        } else if (widenSafeInt64(id.values.values, outArr, active, rows, validity, count)) {
          safeTsVals = outArr;
        }
      }
      if (id.layout === "i32" || safeTsVals !== null) {
        const tsVals = safeTsVals;
        let ok = true;
        if (rows === null && allValid) {
          ok =
            id.layout === "i32"
              ? monthIndexDenseDate(id.values, count, outArr)
              : tsVals !== null && monthIndexDenseTimestamp(tsVals, count, outArr);
        } else {
          const table = getMonthIndexTable();
          if (validity !== null) outValidity.fill(0);
          if (id.layout === "i32") {
            const dateVals = id.values;
            for (let k = 0; k < count; k++) {
              const row = rows === null ? k : (active[k] ?? 0);
              if (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) {
                outArr[row] = 0;
                continue;
              }
              const days = dateVals[row] ?? 0;
              const idx = days + DAY_TABLE_OFFSET;
              if (idx >>> 0 < DAY_TABLE_LEN) {
                outArr[row] = table[idx] ?? 0;
              } else {
                if (days === DATE_POS_INFINITY || days === DATE_NEG_INFINITY) {
                  ok = false;
                  break;
                }
                outArr[row] = calendarMonthIndexSlow(days);
              }
              if (validity !== null) {
                outValidity[row >>> 5] = (outValidity[row >>> 5] ?? 0) | (1 << (row & 31));
              }
            }
          } else if (tsVals !== null) {
            for (let k = 0; k < count; k++) {
              const row = rows === null ? k : (active[k] ?? 0);
              if (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) {
                outArr[row] = 0;
                continue;
              }
              const raw = tsVals[row] ?? 0;
              if (raw >= MONTH_IDX_MIN_MICROS && raw < MONTH_IDX_MAX_MICROS) {
                let days = Math.floor(raw * INV_US_PER_DAY);
                const dayStart = days * US_PER_DAY;
                if (dayStart > raw) days -= 1;
                else if (dayStart + US_PER_DAY <= raw) days += 1;
                outArr[row] = table[days + DAY_TABLE_OFFSET] ?? 0;
              } else {
                if (!(raw <= 8_000_000_000_000_000 && raw >= -8_000_000_000_000_000)) {
                  ok = false;
                  break;
                }
                let days = Math.floor(raw * INV_US_PER_DAY);
                const dayStart = days * US_PER_DAY;
                if (dayStart > raw) days -= 1;
                else if (dayStart + US_PER_DAY <= raw) days += 1;
                outArr[row] = calendarMonthIndexSlow(days);
              }
              if (validity !== null) {
                outValidity[row >>> 5] = (outValidity[row >>> 5] ?? 0) | (1 << (row & 31));
              }
            }
          }
        }
        if (ok) {
          this.#output.length = batch.length;
          this.#output.validity = allValid ? null : outValidity;
          return this.#output;
        }
      }
    }

    // General path: constants, dictionaries, ±Infinity (-> NULL since EXTRACT(month) is NULL),
    // and arbitrary BigInt64 timestamps outside ±8e15 µs (including BC and far-future dates).
    const table = getMonthIndexTable();
    outValidity.fill(0);
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(inputV, row)) {
        outArr[row] = 0;
        continue;
      }
      const ii = slotIndex(inputV, row);
      let days: number;
      if (isDate) {
        const rawDays = id.layout === "i32" ? (id.values[ii] ?? 0) : 0;
        if (rawDays === DATE_POS_INFINITY || rawDays === DATE_NEG_INFINITY) {
          outArr[row] = 0;
          continue;
        }
        days = rawDays;
      } else {
        const rawMicros = id.layout === "int64" ? int64At(id.values, ii) : 0n;
        if (rawMicros === TIMESTAMP_POS_INFINITY || rawMicros === TIMESTAMP_NEG_INFINITY) {
          outArr[row] = 0;
          continue;
        }
        days = splitTimestamp(rawMicros)[0];
      }
      const idx = days + DAY_TABLE_OFFSET;
      outArr[row] = idx >>> 0 < DAY_TABLE_LEN ? (table[idx] ?? 0) : calendarMonthIndexSlow(days);
      outValidity[row >>> 5] = (outValidity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#output.length = batch.length;
    this.#output.validity = outValidity;
    return this.#output;
  }
}

export function compileTemporalExtract(
  type: PhysicalType,
  field: Compiled,
  input: Compiled,
  arena: OutputArena,
): Compiled {
  return new TemporalExtract(type, field, input, arena);
}

export function compileCalendarMonthIndex(
  type: PhysicalType,
  input: Compiled,
  arena: OutputArena,
): Compiled {
  return new CalendarMonthIndex(type, input, arena);
}

export function compileTemporalFunction(
  fn: string,
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  switch (fn) {
    case "make_date":
      return new MakeDateNode(type, args, arena);
    case "make_timestamp":
      return new MakeTimestampNode(type, args, arena);
    case "age": {
      const [l, r] = args;
      if (!l || !r) throw new TypeError("AGE takes two timestamp arguments");
      return new AgeNode(type, l, r, arena);
    }
    case "to_char": {
      const [val, tpl] = args;
      if (!val || !tpl) throw new TypeError("TO_CHAR takes two arguments");
      return new ToCharNode(type, val, tpl, arena);
    }
    case "to_date": {
      const [str, tpl] = args;
      if (!str || !tpl) throw new TypeError("TO_DATE takes two arguments");
      return new ToDateNode(type, str, tpl, arena);
    }
    case "to_timestamp":
      return new ToTimestampNode(type, args, arena);
    default:
      throw new TypeError(`Unknown temporal function ${fn}`);
  }
}
