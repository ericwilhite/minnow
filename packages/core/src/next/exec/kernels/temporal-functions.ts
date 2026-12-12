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
import { VarlenTextOut } from "./text.js";
import { ianaOffsetSeconds } from "./text-input.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  slotOf,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const UTF8_DECODER = new TextDecoder();
type VarlenData = Extract<VectorData, { layout: "varlen" }>;

const PG_EPOCH_JULIAN_DAY = 2_451_545; // Julian day of 2000-01-01

function readText(vector: Vector, row: number): string {
  const [flat, slot] = slotOf(vector, row);
  const d = flat.data as VarlenData;
  const s = d.offsets[slot] ?? 0;
  const e = d.offsets[slot + 1] ?? 0;
  return s === e ? "" : UTF8_DECODER.decode(d.bytes.subarray(s, e));
}

function readInt32(vector: Vector, row: number): number {
  const [flat, slot] = slotOf(vector, row);
  return (flat.data as { values: Int32Array }).values[slot] ?? 0;
}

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
  (
    [
      ["epoch", ["epoch"]],
      ["year", ["year", "years", "y", "yr", "yrs"]],
      ["month", ["month", "months", "mon", "mons"]],
      ["day", ["day", "days", "d"]],
      ["hour", ["hour", "hours", "h", "hr", "hrs"]],
      ["minute", ["minute", "minutes", "m", "min", "mins"]],
      ["second", ["second", "seconds", "s", "sec", "secs"]],
      ["milliseconds", ["millisecon", "ms", "msec", "msecond", "mseconds", "msecs"]],
      ["microseconds", ["microsecon", "us", "usec", "useconds", "usecs"]],
      ["dow", ["dow"]],
      ["isodow", ["isodow"]],
      ["doy", ["doy"]],
      ["week", ["week", "weeks", "w"]],
      ["isoyear", ["isoyear"]],
      ["quarter", ["quarter", "qtr"]],
      ["decade", ["decade", "decades", "dec", "decs"]],
      ["century", ["century", "centuries", "cent", "c"]],
      ["millennium", ["millennium", "millennia", "mil", "mils"]],
      ["julian", ["julian"]],
      ["timezone", ["timezone"]],
      ["timezone_hour", ["timezone_h"]],
      ["timezone_minute", ["timezone_m"]],
    ] satisfies Array<[TemporalField, readonly string[]]>
  ).flatMap(([field, names]) => names.map((name) => [name, field] as const)),
);

const MONOTONIC_FIELDS: ReadonlySet<TemporalField> = new Set([
  "epoch",
  "year",
  "decade",
  "century",
  "millennium",
  "isoyear",
  "julian",
]);

const TIME_ONLY_FIELDS: ReadonlySet<TemporalField> = new Set([
  "hour",
  "minute",
  "second",
  "milliseconds",
  "microseconds",
  "epoch",
]);

const TZ_FIELDS: ReadonlySet<TemporalField> = new Set([
  "timezone",
  "timezone_hour",
  "timezone_minute",
]);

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
  if (inputType.kind === "date") {
    if (rawDays === DATE_POS_INFINITY || rawDays === DATE_NEG_INFINITY) {
      if (MONOTONIC_FIELDS.has(field)) return [0n, 0, rawDays === DATE_POS_INFINITY ? 2 : 3];
      return null;
    }
    const [astroYear, month, day] = civilFromDays(rawDays);
    const pgYear = pgYearFromAstro(astroYear);
    switch (field) {
      case "year":
        return [BigInt(pgYear), 0, 0];
      case "month":
        return [BigInt(month), 0, 0];
      case "day":
        return [BigInt(day), 0, 0];
      case "dow":
        return [BigInt(dowFromDays(rawDays)), 0, 0];
      case "isodow":
        return [BigInt(isoDowFromDays(rawDays)), 0, 0];
      case "doy":
        return [BigInt(doyFromDays(rawDays, astroYear)), 0, 0];
      case "week":
        return [BigInt(isoWeekAndYear(rawDays)[1]), 0, 0];
      case "isoyear":
        return [BigInt(pgYearFromAstro(isoWeekAndYear(rawDays)[0])), 0, 0];
      case "quarter":
        return [BigInt(Math.floor((month - 1) / 3) + 1), 0, 0];
      case "decade":
        return [BigInt(pgDecade(pgYear)), 0, 0];
      case "century":
        return [BigInt(pgCentury(pgYear)), 0, 0];
      case "millennium":
        return [BigInt(pgMillennium(pgYear)), 0, 0];
      case "epoch":
        return [BigInt(rawDays + PG_EPOCH_UNIX_DAYS) * 86400n, 0, 0];
      case "julian":
        return [BigInt(rawDays + PG_EPOCH_JULIAN_DAY), 0, 0];
      default:
        throw new Error(`Unsupported date field ${field}`);
    }
  }
  if (inputType.kind === "time") {
    const totalSec = rawMicros / 1_000_000n;
    const hour = totalSec / 3600n;
    const minute = (totalSec % 3600n) / 60n;
    const secMicros = rawMicros % 60_000_000n;
    switch (field) {
      case "hour":
        return [hour, 0, 0];
      case "minute":
        return [minute, 0, 0];
      case "second":
        return [secMicros, 6, 0];
      case "milliseconds":
        return [secMicros, 3, 0];
      case "microseconds":
        return [secMicros, 0, 0];
      case "epoch":
        return [rawMicros, 6, 0];
      default:
        throw new Error(`Unsupported time field ${field}`);
    }
  }
  // timestamp / timestamptz
  if (rawMicros === TIMESTAMP_POS_INFINITY || rawMicros === TIMESTAMP_NEG_INFINITY) {
    if (MONOTONIC_FIELDS.has(field)) return [0n, 0, rawMicros === TIMESTAMP_POS_INFINITY ? 2 : 3];
    return null;
  }
  const [days, timeMicros] = splitTimestamp(rawMicros);
  const [astroYear, month, day] = civilFromDays(days);
  const pgYear = pgYearFromAstro(astroYear);
  const totalSec = timeMicros / 1_000_000n;
  const hour = totalSec / 3600n;
  const minute = (totalSec % 3600n) / 60n;
  const secMicros = timeMicros % 60_000_000n;
  switch (field) {
    case "year":
      return [BigInt(pgYear), 0, 0];
    case "month":
      return [BigInt(month), 0, 0];
    case "day":
      return [BigInt(day), 0, 0];
    case "hour":
      return [hour, 0, 0];
    case "minute":
      return [minute, 0, 0];
    case "second":
      return [secMicros, 6, 0];
    case "milliseconds":
      return [secMicros, 3, 0];
    case "microseconds":
      return [secMicros, 0, 0];
    case "dow":
      return [BigInt(dowFromDays(days)), 0, 0];
    case "isodow":
      return [BigInt(isoDowFromDays(days)), 0, 0];
    case "doy":
      return [BigInt(doyFromDays(days, astroYear)), 0, 0];
    case "week":
      return [BigInt(isoWeekAndYear(days)[1]), 0, 0];
    case "isoyear":
      return [BigInt(pgYearFromAstro(isoWeekAndYear(days)[0])), 0, 0];
    case "quarter":
      return [BigInt(Math.floor((month - 1) / 3) + 1), 0, 0];
    case "decade":
      return [BigInt(pgDecade(pgYear)), 0, 0];
    case "century":
      return [BigInt(pgCentury(pgYear)), 0, 0];
    case "millennium":
      return [BigInt(pgMillennium(pgYear)), 0, 0];
    case "epoch":
      return [rawMicros + PG_EPOCH_UNIX_MICROS, 6, 0];
    case "julian": {
      // PG julian for timestamp: julian_day + time_of_day / 86400s (scaled to 15 or exact? PG uses numeric_div!)
      // Exact rational: (days + PG_EPOCH_JULIAN_DAY) + timeMicros / 86_400_000_000
      if (timeMicros === 0n) return [BigInt(days + PG_EPOCH_JULIAN_DAY), 0, 0];
      const julianDay = BigInt(days + PG_EPOCH_JULIAN_DAY);
      const scale = 20;
      const frac =
        (timeMicros * 10n ** BigInt(scale) + MICROS_PER_DAY_BIG / 2n) / MICROS_PER_DAY_BIG;
      return [julianDay * 10n ** BigInt(scale) + frac, scale, 0];
    }
    case "timezone":
    case "timezone_hour":
    case "timezone_minute":
      return [0n, 0, 0];
  }
}

class TemporalExtract implements Compiled {
  readonly #output: FlatVector;
  readonly #limbs: Uint32Array | null;
  readonly #scales: Uint16Array | null;
  readonly #specials: Uint8Array | null;
  readonly #floats: Float64Array | null;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly field: Compiled,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    const floating = type.kind === "float64";
    arena.take(arena.capacity * (floating ? 8 : 19) + 4096);
    const limbs = floating ? null : new Uint32Array(arena.capacity * 4);
    const scales = floating ? null : new Uint16Array(arena.capacity);
    const specials = floating ? null : new Uint8Array(arena.capacity);
    const floats = floating ? new Float64Array(arena.capacity) : null;
    this.#limbs = limbs;
    this.#scales = scales;
    this.#specials = specials;
    this.#floats = floats;
    this.#validity = arena.validity();
    this.#output = {
      form: "flat",
      type,
      length: 0,
      validity: this.#validity,
      data:
        floats !== null
          ? { layout: "f64", values: floats }
          : {
              layout: "decimal",
              scale: null,
              scales: scales ?? new Uint16Array(0),
              coefficients: { repr: "int128", limbs: limbs ?? new Uint32Array(0) },
              specials: specials ?? new Uint8Array(0),
            },
    };
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const fieldV = this.field.evaluate(batch, rows);
    const inputV = this.input.evaluate(batch, rows);
    const fd = flatOf(fieldV).data as VarlenData;
    const id = flatOf(inputV).data;
    this.#validity.fill(0);
    if (this.#specials !== null) this.#specials.fill(0);
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    const inputType = this.input.type;
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(fieldV, row) || !isValidSlot(inputV, row)) continue;
      const unit = parseExtractField(fd, slotIndex(fieldV, row), inputType);
      const ii = slotIndex(inputV, row);
      const rawDays = id.layout === "i32" ? (id.values[ii] ?? 0) : 0;
      const rawMicros = id.layout === "int64" ? int64At(id.values, ii) : 0n;
      const extracted = extractCalendarField(unit, inputType, rawDays, rawMicros);
      if (extracted === null) continue;
      const [coeff, scale, special] = extracted;
      if (this.#floats !== null) {
        if (special === 2) this.#floats[row] = Infinity;
        else if (special === 3) this.#floats[row] = -Infinity;
        else if (scale === 0) this.#floats[row] = Number(coeff);
        else {
          const factor = 10n ** BigInt(scale);
          this.#floats[row] = Number(coeff / factor) + Number(coeff % factor) / 10 ** scale;
        }
      } else if (this.#specials !== null && this.#limbs !== null && this.#scales !== null) {
        this.#specials[row] = special;
        if (special === 0) {
          setInt128(this.#limbs, row, coeff);
          this.#scales[row] = scale;
        } else {
          setInt128(this.#limbs, row, 0n);
          this.#scales[row] = 0;
        }
      }
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#output.length = batch.length;
    return this.#output;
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

const MONTHS = [
  "January",
  "February",
  "March",
  "April",
  "May",
  "June",
  "July",
  "August",
  "September",
  "October",
  "November",
  "December",
];
const DAYS = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];

const ROMAN_MONTHS = ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII"];

const CASE_SENSITIVE_DATE_TOKENS = new Set([
  "MONTH",
  "MON",
  "DAY",
  "DY",
  "AM",
  "PM",
  "A.M.",
  "P.M.",
  "BC",
  "AD",
  "B.C.",
  "A.D.",
  "RM",
  "TZ",
  "TH",
]);

const UNSUPPORTED_DATE_TOKENS = ["TZD", "TM", "SP"] as const;

const DATE_TOKENS = [
  "MONTH",
  "Y,YYY",
  "SSSSS",
  "HH24",
  "HH12",
  "YYYY",
  "IYYY",
  "IDDD",
  "SSSS",
  "A.M.",
  "P.M.",
  "B.C.",
  "A.D.",
  "DDD",
  "DAY",
  "MON",
  "YYY",
  "IYY",
  "TZH",
  "TZM",
  "FF1",
  "FF2",
  "FF3",
  "FF4",
  "FF5",
  "FF6",
  "DY",
  "IW",
  "ID",
  "IY",
  "WW",
  "CC",
  "RM",
  "OF",
  "MS",
  "US",
  "TZ",
  "HH",
  "MI",
  "SS",
  "YY",
  "MM",
  "DD",
  "AM",
  "PM",
  "BC",
  "AD",
  "TH",
  "Q",
  "W",
  "D",
  "I",
  "Y",
  "J",
] as const;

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

/**
 * PostgreSQL 18.3 `Default` timezone abbreviation set: fixed UTC offset in seconds, or an IANA
 * zone name for dynamic abbreviations whose offset varies by date/DST.
 */
const PG_TIMEZONE_ABBREVS: Readonly<Record<string, number | string>> = {
  ACDT: 37800,
  ACSST: 37800,
  ACST: 34200,
  ACT: -18000,
  ACWST: 31500,
  ADT: -10800,
  AEDT: 39600,
  AESST: 39600,
  AEST: 36000,
  AFT: 16200,
  AKDT: -28800,
  AKST: -32400,
  ALMST: 25200,
  ALMT: 21600,
  AMST: "Asia/Yerevan",
  AMT: -14400,
  ANAST: "Asia/Anadyr",
  ANAT: "Asia/Anadyr",
  ARST: "America/Argentina/Buenos_Aires",
  ART: "America/Argentina/Buenos_Aires",
  AST: -14400,
  AWSST: 32400,
  AWST: 28800,
  AZOST: 0,
  AZOT: -3600,
  AZST: "Asia/Baku",
  AZT: "Asia/Baku",
  BDST: 7200,
  BDT: 21600,
  BNT: 28800,
  BORT: 28800,
  BOT: -14400,
  BRA: -10800,
  BRST: -7200,
  BRT: -10800,
  BST: 3600,
  BTT: 21600,
  CADT: 37800,
  CAST: 34200,
  CCT: 28800,
  CDT: -18000,
  CEST: 7200,
  CET: 3600,
  CETDST: 7200,
  CHADT: 49500,
  CHAST: 45900,
  CHUT: 36000,
  CKT: "Pacific/Rarotonga",
  CLST: -10800,
  CLT: "America/Santiago",
  COT: -18000,
  CST: -21600,
  CXT: 25200,
  DAVT: "Antarctica/Davis",
  DDUT: 36000,
  EASST: "Pacific/Easter",
  EAST: "Pacific/Easter",
  EAT: 10800,
  EDT: -14400,
  EEST: 10800,
  EET: 7200,
  EETDST: 10800,
  EGST: 0,
  EGT: -3600,
  EST: -18000,
  FET: 10800,
  FJST: 46800,
  FJT: 43200,
  FKST: "Atlantic/Stanley",
  FKT: "Atlantic/Stanley",
  FNST: -3600,
  FNT: -7200,
  GALT: -21600,
  GAMT: -32400,
  GEST: "Asia/Tbilisi",
  GET: "Asia/Tbilisi",
  GFT: -10800,
  GILT: 43200,
  GMT: 0,
  GYT: "America/Guyana",
  HKT: 28800,
  HST: -36000,
  ICT: 25200,
  IDT: 10800,
  IOT: "Indian/Chagos",
  IRKST: "Asia/Irkutsk",
  IRKT: "Asia/Irkutsk",
  IRT: 12600,
  IST: 7200,
  JAYT: 32400,
  JST: 32400,
  KDT: 36000,
  KGST: 21600,
  KGT: "Asia/Bishkek",
  KOST: "Pacific/Kosrae",
  KRAST: "Asia/Krasnoyarsk",
  KRAT: "Asia/Krasnoyarsk",
  KST: 32400,
  LHDT: "Australia/Lord_Howe",
  LHST: 37800,
  LIGT: 36000,
  LINT: "Pacific/Kiritimati",
  LKT: "Asia/Colombo",
  MAGST: "Asia/Magadan",
  MAGT: "Asia/Magadan",
  MART: -34200,
  MAWT: "Antarctica/Mawson",
  MDT: -21600,
  MEST: 7200,
  MESZ: 7200,
  MET: 3600,
  METDST: 7200,
  MEZ: 3600,
  MHT: 43200,
  MMT: 23400,
  MPT: 36000,
  MSD: 14400,
  MSK: "Europe/Moscow",
  MST: -25200,
  MUST: 18000,
  MUT: 14400,
  MVT: 18000,
  MYT: 28800,
  NDT: -9000,
  NFT: -12600,
  NOVST: "Asia/Novosibirsk",
  NOVT: "Asia/Novosibirsk",
  NPT: 20700,
  NST: -12600,
  NUT: "Pacific/Niue",
  NZDT: 46800,
  NZST: 43200,
  NZT: 43200,
  OMSST: "Asia/Omsk",
  OMST: "Asia/Omsk",
  PDT: -25200,
  PET: -18000,
  PETST: "Asia/Kamchatka",
  PETT: "Asia/Kamchatka",
  PGT: 36000,
  PHT: 28800,
  PKST: 21600,
  PKT: 18000,
  PMDT: -7200,
  PMST: -10800,
  PONT: 39600,
  PST: -28800,
  PWT: 32400,
  PYST: -10800,
  PYT: "America/Asuncion",
  RET: 14400,
  SADT: 37800,
  SAST: 7200,
  SCT: 14400,
  SGT: "Asia/Singapore",
  TAHT: -36000,
  TFT: 18000,
  TJT: 18000,
  TKT: "Pacific/Fakaofo",
  TMT: "Asia/Ashgabat",
  TOT: 46800,
  TRUT: 36000,
  TVT: 43200,
  UCT: 0,
  ULAST: 32400,
  ULAT: "Asia/Ulaanbaatar",
  UT: 0,
  UTC: 0,
  UYST: -7200,
  UYT: -10800,
  UZST: 21600,
  UZT: 18000,
  VET: "America/Caracas",
  VLAST: "Asia/Vladivostok",
  VLAT: "Asia/Vladivostok",
  VOLT: "Europe/Volgograd",
  VUT: 39600,
  WADT: 28800,
  WAKT: 43200,
  WAST: 25200,
  WAT: 3600,
  WDT: 32400,
  WET: 0,
  WETDST: 3600,
  WFT: 43200,
  WGST: -7200,
  WGT: -10800,
  XJT: 21600,
  YAKST: "Asia/Yakutsk",
  YAKT: "Asia/Yakutsk",
  YAPT: 36000,
  YEKST: 21600,
  YEKT: "Asia/Yekaterinburg",
  Z: 0,
  ZULU: 0,
};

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

export function compileTemporalExtract(
  type: PhysicalType,
  field: Compiled,
  input: Compiled,
  arena: OutputArena,
): Compiled {
  return new TemporalExtract(type, field, input, arena);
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
