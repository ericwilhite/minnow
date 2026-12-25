/** timestamp[_tz] DATE_TRUNC, PostgreSQL timestamp.c; the session zone is fixed UTC (C4).
 * Unit lookup follows datetime.c's DecodeUnits (10-byte tokens). Calendar math stays exact in
 * PostgreSQL epoch days/µs; no JS Date or millisecond round trip, including BC and infinities.
 */
import type { PhysicalType } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import {
  MICROS_PER_DAY_BIG,
  PG_EPOCH_UNIX_DAYS,
  TIMESTAMP_MIN,
  TIMESTAMP_END,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
  civilFromDays,
  daysFromCivil,
} from "../../temporal.js";
import { isInfiniteInterval } from "../../temporal-text.js";
import { int64At, MAX_SAFE } from "../../vector/int64.js";
import { DatetimeOverflowError, ExecutionError } from "../errors.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  nullConstant,
  rowsIn,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

type Unit =
  | "microsecond"
  | "millisecond"
  | "second"
  | "minute"
  | "hour"
  | "day"
  | "week"
  | "month"
  | "quarter"
  | "year"
  | "decade"
  | "century"
  | "millennium"
  | "unsupported";
const TOKENS: ReadonlyMap<string, Unit> = new Map<string, Unit>(
  (
    [
      ["microsecond", ["microsecon", "us", "usec", "useconds", "usecs"]],
      ["millisecond", ["millisecon", "ms", "msec", "msecond", "mseconds", "msecs"]],
      ["second", ["s", "sec", "second", "seconds", "secs"]],
      ["minute", ["m", "min", "mins", "minute", "minutes"]],
      ["hour", ["h", "hour", "hours", "hr", "hrs"]],
      ["day", ["d", "day", "days"]],
      ["week", ["w", "week", "weeks"]],
      ["month", ["mon", "mons", "month", "months"]],
      ["quarter", ["qtr", "quarter"]],
      ["year", ["y", "year", "years", "yr", "yrs"]],
      ["decade", ["dec", "decade", "decades", "decs"]],
      ["century", ["c", "cent", "centuries", "century"]],
      ["millennium", ["mil", "millennia", "millennium", "mils"]],
      ["unsupported", ["timezone", "timezone_h", "timezone_m"]],
    ] satisfies Array<[Unit, readonly string[]]>
  ).flatMap(([unit, tokens]) => tokens.map((token) => [token, unit] as const)),
);
const WIDTH: Partial<Record<Unit, bigint>> = {
  microsecond: 1n,
  millisecond: 1000n,
  second: 1000000n,
  minute: 60000000n,
  hour: 3600000000n,
  day: MICROS_PER_DAY_BIG,
};
const WIDTH_NUM: Partial<Record<Unit, number>> = {
  microsecond: 1,
  millisecond: 1000,
  second: 1_000_000,
  minute: 60_000_000,
  hour: 3_600_000_000,
  day: 86_400_000_000,
};
const MICROS_PER_DAY_NUM = 86_400_000_000;
/** Largest integer day count whose microsecond value fits in ±Number.MAX_SAFE_INTEGER. */
const MAX_SAFE_DAYS = 104_249;
const EPOCH_SHIFT = PG_EPOCH_UNIX_DAYS + 719_468;

function floor(value: bigint, width: bigint): bigint {
  const rest = value % width;
  return value - rest - (rest < 0n ? width : 0n);
}
function truncate(value: bigint, unit: Unit): bigint {
  if (value === TIMESTAMP_POS_INFINITY || value === TIMESTAMP_NEG_INFINITY) return value;
  const width = WIDTH[unit];
  if (width !== undefined) return floor(value, width);
  let days = Number(floor(value, MICROS_PER_DAY_BIG) / MICROS_PER_DAY_BIG);
  if (unit === "week") days -= (((days + 5) % 7) + 7) % 7;
  else {
    let [year, month] = civilFromDays(days);
    switch (unit) {
      case "millennium":
        year = Math.floor((year - 1) / 1000) * 1000 + 1;
        month = 1;
        break;
      case "century":
        year = Math.floor((year - 1) / 100) * 100 + 1;
        month = 1;
        break;
      case "decade":
        year = Math.floor(year / 10) * 10;
        month = 1;
        break;
      case "year":
        month = 1;
        break;
      case "quarter":
        month = Math.floor((month - 1) / 3) * 3 + 1;
        break;
    }
    days = daysFromCivil(year, month, 1);
  }
  const result = BigInt(days) * MICROS_PER_DAY_BIG;
  if (result < TIMESTAMP_MIN || result >= TIMESTAMP_END)
    throw new DatetimeOverflowError("timestamp out of range");
  return result;
}

let lastBucketStart = NaN;
let lastBucketEnd = NaN;

/**
 * Computes the exact safe-integer bucket `[start, end)` containing `value` for `unit`,
 * writing `[lastBucketStart, lastBucketEnd]` without allocation.
 * Returns `false` if the truncated result leaves ±MAX_SAFE so the caller promotes to BigInt64Array.
 * When the upper bound leaves ±MAX_SAFE, `lastBucketEnd` is `MAX_SAFE + 1` (exact 2^53) so every
 * remaining safe input `<= MAX_SAFE` in the final bucket still hits the cache.
 */
function truncateBucketSafe(value: number, unit: Unit): boolean {
  const width = WIDTH_NUM[unit];
  if (width !== undefined) {
    if (width === 1) {
      lastBucketStart = value;
      lastBucketEnd = value + 1;
      return true;
    }
    const rem = value % width;
    let start: number;
    if (rem >= 0) {
      start = value - rem;
    } else {
      const base = value - rem;
      if (base < -MAX_SAFE + width) return false;
      start = base - width;
    }
    lastBucketStart = start;
    lastBucketEnd = start <= MAX_SAFE - width ? start + width : MAX_SAFE + 1;
    return true;
  }
  if (unit === "month" && value >= FAST_MONTH_MIN_MICROS && value < FAST_MONTH_MAX_MICROS) {
    const monthTable = getMonthStartMicros();
    let days = Math.floor(value * INV_MICROS_PER_DAY);
    const dayStart = days * MICROS_PER_DAY_NUM;
    if (dayStart > value) days -= 1;
    else if (dayStart + MICROS_PER_DAY_NUM <= value) days += 1;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    const startMicros = monthTable[days - FAST_MONTH_MIN_DAYS] as number;
    const nextIdx = startMicros / MICROS_PER_DAY_NUM - FAST_MONTH_MIN_DAYS + 31;
    lastBucketStart = startMicros;
    lastBucketEnd =
      nextIdx < FAST_MONTH_DAYS_LEN ? (monthTable[nextIdx] as number) : FAST_MONTH_MAX_MICROS;
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    return true;
  }
  const rem = value % MICROS_PER_DAY_NUM;
  let dayStart: number;
  if (rem >= 0) {
    dayStart = value - rem;
  } else {
    const base = value - rem;
    if (base < -MAX_SAFE + MICROS_PER_DAY_NUM) return false;
    dayStart = base - MICROS_PER_DAY_NUM;
  }
  let days = dayStart / MICROS_PER_DAY_NUM;
  let endDays: number;
  if (unit === "week") {
    days -= (((days + 5) % 7) + 7) % 7;
    endDays = days + 7;
  } else {
    // Inline Hinnant civil_from_days without allocating a tuple.
    const z = days + EPOCH_SHIFT;
    const era = Math.floor(z / 146_097);
    const doe = z - era * 146_097;
    const yoe = Math.floor(
      (doe - Math.floor(doe / 1460) + Math.floor(doe / 36_524) - Math.floor(doe / 146_096)) / 365,
    );
    const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
    const mp = Math.floor((5 * doy + 2) / 153);
    let month = mp < 10 ? mp + 3 : mp - 9;
    let year = yoe + era * 400 + (month <= 2 ? 1 : 0);
    if (unit === "month") {
      const day = doy - Math.floor((153 * mp + 2) / 5) + 1;
      days -= day - 1;
      endDays = month === 12 ? daysFromCivil(year + 1, 1, 1) : daysFromCivil(year, month + 1, 1);
    } else {
      switch (unit) {
        case "millennium":
          year = Math.floor((year - 1) / 1000) * 1000 + 1;
          month = 1;
          endDays = daysFromCivil(year + 1000, 1, 1);
          break;
        case "century":
          year = Math.floor((year - 1) / 100) * 100 + 1;
          month = 1;
          endDays = daysFromCivil(year + 100, 1, 1);
          break;
        case "decade":
          year = Math.floor(year / 10) * 10;
          month = 1;
          endDays = daysFromCivil(year + 10, 1, 1);
          break;
        case "year":
          month = 1;
          endDays = daysFromCivil(year + 1, 1, 1);
          break;
        case "quarter":
          month = Math.floor((month - 1) / 3) * 3 + 1;
          endDays =
            month === 10 ? daysFromCivil(year + 1, 1, 1) : daysFromCivil(year, month + 3, 1);
          break;
        default:
          return false;
      }
      days = daysFromCivil(year, month, 1);
    }
  }
  if (days < -MAX_SAFE_DAYS || days > MAX_SAFE_DAYS) return false;
  lastBucketStart = days * MICROS_PER_DAY_NUM;
  lastBucketEnd = endDays <= MAX_SAFE_DAYS ? endDays * MICROS_PER_DAY_NUM : MAX_SAFE + 1;
  return true;
}

function parseUnitToken(
  units: Extract<FlatVector["data"], { layout: "varlen" }>,
  u: number,
): { readonly unit: Unit | undefined; readonly token: string } {
  const start = units.offsets[u] ?? 0,
    end = Math.min(units.offsets[u + 1] ?? 0, start + 10);
  let token = "";
  for (let at = start; at < end; at++) {
    const byte = units.bytes[at] ?? 0;
    if (byte === 0) break;
    token += String.fromCharCode(byte >= 65 && byte <= 90 ? byte + 32 : byte);
  }
  return { unit: TOKENS.get(token), token };
}

/**
 * 1904-01-01 .. 2099-12-31 exact day-of-month lookup over the 4-year cycle starting Jan 1 of a
 * leap year (PG epoch day 0 is 2000-01-01; every multiple of 4 in [1904, 2096] is a leap year).
 */
const FAST_MONTH_MIN_DAYS = -35_064; // 1904-01-01 (-24 * 1461)
const FAST_MONTH_MAX_DAYS = 36_525; // 2100-01-01 (25 * 1461)
const FAST_MONTH_DAYS_LEN = FAST_MONTH_MAX_DAYS - FAST_MONTH_MIN_DAYS;
const FAST_MONTH_MIN_MICROS = FAST_MONTH_MIN_DAYS * MICROS_PER_DAY_NUM;
const FAST_MONTH_MAX_MICROS = FAST_MONTH_MAX_DAYS * MICROS_PER_DAY_NUM;
const INV_MICROS_PER_DAY = 1 / MICROS_PER_DAY_NUM;

let monthStartMicrosCache: Float64Array | null = null;

/**
 * Lazy exact month-start timestamp (µs since 2000-01-01) for every day in 1904-01-01 .. 2099-12-31.
 * Avoids both float division by 1461 and cache-miss boundary recomputation on unsorted timestamps;
 * multi-year datasets touch only a few KiB (L1-resident).
 */
function getMonthStartMicros(): Float64Array {
  if (monthStartMicrosCache !== null) return monthStartMicrosCache;
  const table = new Float64Array(FAST_MONTH_DAYS_LEN);
  const monthLens = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
  let idx = 0;
  for (let year = 1904; year < 2100; year++) {
    const leap = (year & 3) === 0;
    for (let m = 0; m < 12; m++) {
      const len = m === 1 && leap ? 29 : (monthLens[m] ?? 30);
      const startMicros = (FAST_MONTH_MIN_DAYS + idx) * MICROS_PER_DAY_NUM;
      for (let d = 0; d < len; d++) {
        table[idx++] = startMicros;
      }
    }
  }
  monthStartMicrosCache = table;
  return table;
}

/** Rows a month batch runs under the bucket cache before it is judged ordered or scattered. */
const MONTH_PROBE_ROWS = 64;
/** At most this many cache misses among the probe rows keep the bucket cache on. */
const MONTH_PROBE_MISSES = 16;

/**
 * Dense month truncation without the last-bucket cache, for rows `[from .. count)`.
 * Ordered input repeats its month so the cache's range test predicts well; scattered input
 * (e.g. a filtered or joined column) misses at random, where a direct `MONTH_START_MICROS` lookup
 * avoids branch mispredictions and calendar division. Returns the first row outside 1904..2099,
 * or `count` when every row was written.
 */
function truncateMonthsScatteredDense(
  src: Float64Array,
  out: Float64Array,
  monthTable: Float64Array,
  from: number,
  count: number,
): number {
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  for (let row = from; row < count; row++) {
    const v = src[row] as number;
    if (!(v >= FAST_MONTH_MIN_MICROS && v < FAST_MONTH_MAX_MICROS)) return row;
    let days = Math.floor(v * INV_MICROS_PER_DAY);
    const dayStart = days * MICROS_PER_DAY_NUM;
    if (dayStart > v) days -= 1;
    else if (dayStart + MICROS_PER_DAY_NUM <= v) days += 1;
    out[row] = monthTable[days - FAST_MONTH_MIN_DAYS] as number;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return count;
}

/** Selected month truncation without the last-bucket cache, for `rows[from .. count)`. */
function truncateMonthsScattered(
  src: Float64Array,
  out: Float64Array,
  monthTable: Float64Array,
  rows: Uint16Array,
  from: number,
  count: number,
): number {
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  for (let k = from; k < count; k++) {
    const row = rows[k] as number;
    const v = src[row] as number;
    if (!(v >= FAST_MONTH_MIN_MICROS && v < FAST_MONTH_MAX_MICROS)) return k;
    let days = Math.floor(v * INV_MICROS_PER_DAY);
    const dayStart = days * MICROS_PER_DAY_NUM;
    if (dayStart > v) days -= 1;
    else if (dayStart + MICROS_PER_DAY_NUM <= v) days += 1;
    out[row] = monthTable[days - FAST_MONTH_MIN_DAYS] as number;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return count;
}

/** 2^21: a high word strictly inside ±2^21 keeps `high * 2^32 + low` inside ±(2^53 − 1). */
const SAFE_HIGH_WORD = 0x20_0000;

/**
 * Copies active valid BigInt64 timestamps into `out` as exact doubles via two 32-bit word reads
 * per row instead of converting a BigInt per row. Returns false when any active valid value leaves
 * the safe range (the caller then keeps the exact BigInt path).
 */
export function widenSafeInt64(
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

class DateTrunc implements Compiled {
  readonly #safeOutput: FlatVector;
  readonly #wideOutput: FlatVector;
  readonly #validity: Uint32Array;
  readonly #safe: Float64Array;
  readonly #values: BigInt64Array;
  constructor(
    readonly type: PhysicalType,
    readonly field: Compiled,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    // Reserve both safe Float64Array and promoted BigInt64Array buffers at compile time so
    // admission covers both without mid-batch growth, plus bounded token/calendar scratch.
    arena.take(arena.capacity * 16 + 4096);
    this.#safe = new Float64Array(arena.capacity);
    this.#values = new BigInt64Array(arena.capacity);
    this.#validity = arena.validity();
    this.#safeOutput = {
      form: "flat",
      type,
      length: 0,
      validity: this.#validity,
      data: { layout: "int64", values: { repr: "safe", values: this.#safe } },
    };
    this.#wideOutput = {
      form: "flat",
      type,
      length: 0,
      validity: this.#validity,
      data: { layout: "int64", values: { repr: "int64", values: this.#values } },
    };
  }
  #throwBadUnit(token: string, known: boolean): never {
    throw new ExecutionError(
      `unit "${token}" ${known ? "not supported" : "not recognized"} for type ${this.type.kind === "timestamp" && this.type.zoned ? "timestamp with time zone" : "timestamp without time zone"}`,
      "MINNOW_DATETIME_UNIT",
      known ? "0A000" : "22023",
    );
  }
  evaluate(batch: Batch, selection: Selection | null): Vector {
    const field = this.field.evaluate(batch, selection),
      input = this.input.evaluate(batch, selection);
    const units = flatOf(field).data,
      values = flatOf(input).data;
    if (units.layout !== "varlen" || values.layout !== "int64")
      throw new TypeError("DATE_TRUNC needs text and timestamp");
    const active = rowsIn(selection),
      count = countIn(selection, batch.length);
    // Constant unit fast path: parse the unit token once per batch (STRICT: defer unit errors
    // until an active input row is non-null).
    let constUnit: Unit | null = null;
    if (field.form === "constant") {
      if (!isValidSlot(field, 0)) return { ...nullConstant(this.type), length: batch.length };
      const parsed = parseUnitToken(units, 0);
      if (parsed.unit === undefined || parsed.unit === "unsupported") {
        // STRICT: only throw if some active row has a non-null timestamp.
        for (let k = 0; k < count; k++) {
          const row = active[k] ?? 0;
          if (isValidSlot(input, row)) this.#throwBadUnit(parsed.token, parsed.unit !== undefined);
        }
        return { ...nullConstant(this.type), length: batch.length };
      }
      constUnit = parsed.unit;
    }

    // Fast zero-BigInt path for safe-range timestamps with a constant unit. A flat BigInt64
    // column whose active valid values are safe is widened once into `this.#safe` and truncated
    // in place (falling back to the original BigInt64Array if any truncated result overflows).
    let widened: Float64Array | null = null;
    if (
      constUnit !== null &&
      values.values.repr === "int64" &&
      input.form === "flat" &&
      widenSafeInt64(values.values.values, this.#safe, active, selection, input.validity, count)
    ) {
      widened = this.#safe;
    }
    if (
      constUnit !== null &&
      (values.values.repr === "safe" || widened !== null) &&
      input.form !== "dictionary"
    ) {
      const src = widened ?? (values.values.values as Float64Array);
      const out = this.#safe;
      const inVal = input.form === "flat" ? input.validity : input.value.validity;
      const stride = input.form === "flat" ? 1 : 0;
      let promoted = false;
      if (inVal === null) {
        if (selection === null && stride === 1) {
          if (constUnit === "month") {
            const monthTable = getMonthStartMicros();
            let cachedStart = NaN;
            let cachedEnd = NaN;
            let misses = 0;
            /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
            for (let row = 0; row < count; row++) {
              const v = src[row] as number;
              if (v >= cachedStart && v < cachedEnd) {
                out[row] = cachedStart;
                continue;
              }
              if (row < MONTH_PROBE_ROWS) {
                misses++;
              } else if (misses > MONTH_PROBE_MISSES) {
                row = truncateMonthsScatteredDense(src, out, monthTable, row, count);
                if (row >= count) break;
                const vOut = src[row] as number;
                if (!truncateBucketSafe(vOut, constUnit)) {
                  promoted = true;
                  break;
                }
                out[row] = lastBucketStart;
                cachedStart = NaN;
                continue;
              }
              if (v >= FAST_MONTH_MIN_MICROS && v < FAST_MONTH_MAX_MICROS) {
                let days = Math.floor(v * INV_MICROS_PER_DAY);
                const dayStart = days * MICROS_PER_DAY_NUM;
                if (dayStart > v) days -= 1;
                else if (dayStart + MICROS_PER_DAY_NUM <= v) days += 1;
                cachedStart = monthTable[days - FAST_MONTH_MIN_DAYS] as number;
                const nextIdx = cachedStart / MICROS_PER_DAY_NUM - FAST_MONTH_MIN_DAYS + 31;
                cachedEnd =
                  nextIdx < FAST_MONTH_DAYS_LEN
                    ? (monthTable[nextIdx] as number)
                    : FAST_MONTH_MAX_MICROS;
                out[row] = cachedStart;
                continue;
              }
              /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
              if (!truncateBucketSafe(v, constUnit)) {
                promoted = true;
                break;
              }
              cachedStart = lastBucketStart;
              cachedEnd = lastBucketEnd;
              out[row] = cachedStart;
            }
          } else if (constUnit === "microsecond") {
            if (src !== out) {
              for (let row = 0; row < count; row++) out[row] = src[row] ?? 0;
            }
          } else {
            let cachedStart = NaN;
            let cachedEnd = NaN;
            for (let row = 0; row < count; row++) {
              const v = src[row] ?? 0;
              if (v >= cachedStart && v < cachedEnd) {
                out[row] = cachedStart;
                continue;
              }
              if (!truncateBucketSafe(v, constUnit)) {
                promoted = true;
                break;
              }
              cachedStart = lastBucketStart;
              cachedEnd = lastBucketEnd;
              out[row] = cachedStart;
            }
          }
        } else if (constUnit === "month" && stride === 1) {
          const monthTable = getMonthStartMicros();
          let cachedStart = NaN;
          let cachedEnd = NaN;
          let misses = 0;
          /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
          for (let k = 0; k < count; k++) {
            const row = active[k] as number;
            const v = src[row] as number;
            if (v >= cachedStart && v < cachedEnd) {
              out[row] = cachedStart;
              continue;
            }
            if (k < MONTH_PROBE_ROWS) {
              misses++;
            } else if (misses > MONTH_PROBE_MISSES) {
              k = truncateMonthsScattered(src, out, monthTable, active, k, count);
              if (k >= count) break;
              const outRow = active[k] as number;
              const vOut = src[outRow] as number;
              if (!truncateBucketSafe(vOut, constUnit)) {
                promoted = true;
                break;
              }
              out[outRow] = lastBucketStart;
              cachedStart = NaN;
              continue;
            }
            if (v >= FAST_MONTH_MIN_MICROS && v < FAST_MONTH_MAX_MICROS) {
              let days = Math.floor(v * INV_MICROS_PER_DAY);
              const dayStart = days * MICROS_PER_DAY_NUM;
              if (dayStart > v) days -= 1;
              else if (dayStart + MICROS_PER_DAY_NUM <= v) days += 1;
              cachedStart = monthTable[days - FAST_MONTH_MIN_DAYS] as number;
              const nextIdx = cachedStart / MICROS_PER_DAY_NUM - FAST_MONTH_MIN_DAYS + 31;
              cachedEnd =
                nextIdx < FAST_MONTH_DAYS_LEN
                  ? (monthTable[nextIdx] as number)
                  : FAST_MONTH_MAX_MICROS;
              out[row] = cachedStart;
              continue;
            }
            /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
            if (!truncateBucketSafe(v, constUnit)) {
              promoted = true;
              break;
            }
            cachedStart = lastBucketStart;
            cachedEnd = lastBucketEnd;
            out[row] = cachedStart;
          }
        } else {
          let cachedStart = NaN;
          let cachedEnd = NaN;
          for (let k = 0; k < count; k++) {
            const row = active[k] ?? 0;
            const v = src[row * stride] ?? 0;
            if (v >= cachedStart && v < cachedEnd) {
              out[row] = cachedStart;
              continue;
            }
            if (!truncateBucketSafe(v, constUnit)) {
              promoted = true;
              break;
            }
            cachedStart = lastBucketStart;
            cachedEnd = lastBucketEnd;
            out[row] = cachedStart;
          }
        }
        if (!promoted) {
          this.#safeOutput.length = batch.length;
          this.#safeOutput.validity = null;
          return this.#safeOutput;
        }
      } else {
        const validity = this.#validity;
        validity.fill(0);
        let cachedStart = NaN;
        let cachedEnd = NaN;
        for (let k = 0; k < count; k++) {
          const row = active[k] ?? 0;
          const vSlot = row * stride;
          if (((inVal[vSlot >>> 5] ?? 0) & (1 << (vSlot & 31))) === 0) continue;
          const v = src[vSlot] ?? 0;
          if (v >= cachedStart && v < cachedEnd) {
            out[row] = cachedStart;
          } else {
            if (!truncateBucketSafe(v, constUnit)) {
              promoted = true;
              break;
            }
            cachedStart = lastBucketStart;
            cachedEnd = lastBucketEnd;
            out[row] = cachedStart;
          }
          validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
        }
        if (!promoted) {
          this.#safeOutput.length = batch.length;
          this.#safeOutput.validity = validity;
          return this.#safeOutput;
        }
      }
    }

    this.#validity.fill(0);
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(field, row) || !isValidSlot(input, row)) continue;
      let unit: Unit;
      if (constUnit !== null) {
        unit = constUnit;
      } else {
        const u = slotIndex(field, row);
        const parsed = parseUnitToken(units, u);
        if (parsed.unit === undefined || parsed.unit === "unsupported")
          this.#throwBadUnit(parsed.token, parsed.unit !== undefined);
        unit = parsed.unit;
      }
      const v = slotIndex(input, row);
      const micros =
        values.values.repr === "safe"
          ? BigInt(values.values.values[v] ?? 0)
          : (values.values.values[v] ?? 0n);
      this.#values[row] = truncate(micros, unit);
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#wideOutput.length = batch.length;
    this.#wideOutput.validity = this.#validity;
    return this.#wideOutput;
  }
}
function readTruncUnit(
  units: Extract<FlatVector["data"], { layout: "varlen" }>,
  u: number,
  typeLabel: string,
  allowWeek: boolean,
): Unit {
  const start = units.offsets[u] ?? 0,
    end = Math.min(units.offsets[u + 1] ?? 0, start + 10);
  let token = "";
  for (let at = start; at < end; at++) {
    const byte = units.bytes[at] ?? 0;
    if (byte === 0) break;
    token += String.fromCharCode(byte >= 65 && byte <= 90 ? byte + 32 : byte);
  }
  const unit = TOKENS.get(token);
  if (unit === undefined || unit === "unsupported" || (!allowWeek && unit === "week")) {
    const known = unit !== undefined;
    throw new ExecutionError(
      `unit "${token}" ${known ? "not supported" : "not recognized"} for type ${typeLabel}`,
      "MINNOW_DATETIME_UNIT",
      known ? "0A000" : "22023",
    );
  }
  return unit;
}

class IntervalDateTrunc implements Compiled {
  readonly #output: FlatVector;
  readonly #validity: Uint32Array;
  readonly #months: Int32Array;
  readonly #days: Int32Array;
  readonly #micros: BigInt64Array;
  constructor(
    readonly type: PhysicalType,
    readonly field: Compiled,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    arena.take(arena.capacity * 16 + 4096);
    this.#months = new Int32Array(arena.capacity);
    this.#days = new Int32Array(arena.capacity);
    this.#micros = new BigInt64Array(arena.capacity);
    this.#validity = arena.validity();
    this.#output = {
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
  evaluate(batch: Batch, selection: Selection | null): Vector {
    const field = this.field.evaluate(batch, selection),
      input = this.input.evaluate(batch, selection);
    const units = flatOf(field).data,
      values = flatOf(input).data;
    if (units.layout !== "varlen" || values.layout !== "interval")
      throw new TypeError("DATE_TRUNC needs text and interval");
    this.#validity.fill(0);
    const active = rowsIn(selection),
      count = countIn(selection, batch.length);
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(field, row) || !isValidSlot(input, row)) continue;
      const unit = readTruncUnit(units, slotIndex(field, row), "interval", false);
      const v = slotIndex(input, row);
      let months = values.months[v] ?? 0;
      let days = values.days[v] ?? 0;
      let micros = int64At(values.micros, v);
      if (!isInfiniteInterval(months, days, micros)) {
        switch (unit) {
          case "microsecond":
            break;
          case "millisecond":
            micros -= micros % 1000n;
            break;
          case "second":
            micros -= micros % 1_000_000n;
            break;
          case "minute":
            micros -= micros % 60_000_000n;
            break;
          case "hour":
            micros -= micros % 3_600_000_000n;
            break;
          case "day":
            micros = 0n;
            break;
          case "month":
            days = 0;
            micros = 0n;
            break;
          case "quarter":
            days = 0;
            micros = 0n;
            months = Math.trunc(months / 12) * 12 + Math.trunc((months % 12) / 3) * 3;
            break;
          case "year":
            days = 0;
            micros = 0n;
            months = Math.trunc(months / 12) * 12;
            break;
          case "decade":
            days = 0;
            micros = 0n;
            months = Math.trunc(months / 120) * 120;
            break;
          case "century":
            days = 0;
            micros = 0n;
            months = Math.trunc(months / 1200) * 1200;
            break;
          case "millennium":
            days = 0;
            micros = 0n;
            months = Math.trunc(months / 12000) * 12000;
            break;
        }
      }
      this.#months[row] = months;
      this.#days[row] = days;
      this.#micros[row] = micros;
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#output.length = batch.length;
    return this.#output;
  }
}

export function compileDateTrunc(
  type: PhysicalType,
  field: Compiled,
  input: Compiled,
  arena: OutputArena,
): Compiled {
  if (field.type.kind !== "text") throw new TypeError("DATE_TRUNC needs text unit");
  if (type.kind === "interval" && input.type.kind === "interval")
    return new IntervalDateTrunc(type, field, input, arena);
  if (type.kind !== "timestamp" || input.type.kind !== "timestamp")
    throw new TypeError("DATE_TRUNC needs text and timestamp or interval");
  return new DateTrunc(type, field, input, arena);
}
