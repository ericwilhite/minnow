/** PostgreSQL timestamp_pl_interval: clamp months, then add days, then exact microseconds (UTC). */
import type { PhysicalType } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import { int64At } from "../../vector/int64.js";
import {
  civilFromDays,
  daysFromCivil,
  MICROS_PER_DAY_BIG,
  TIMESTAMP_MIN,
  TIMESTAMP_END,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
  DATE_NEG_INFINITY,
  DATE_POS_INFINITY,
  DATE_MIN,
  DATE_MAX,
} from "../../temporal.js";
import { isInfiniteInterval } from "../../temporal-text.js";
import { DatetimeOverflowError, UnsupportedPlanError } from "../errors.js";
import {
  countIn,
  rowsIn,
  isValidSlot,
  flatOf,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";
function dayFloor(value: bigint): bigint {
  const remainder = value % MICROS_PER_DAY_BIG;
  return value / MICROS_PER_DAY_BIG - (remainder < 0n ? 1n : 0n);
}
function validDay(day: number): void {
  // Julian-day arithmetic in PostgreSQL is int32; timestamp range is checked after the time part.
  if (!Number.isSafeInteger(day) || day < DATE_MIN || day + 2451545 > 2147483647)
    throw new DatetimeOverflowError("timestamp out of range");
}
export function addCalendar(value: bigint, months: number, days: number, micros: bigint): bigint {
  if (value === TIMESTAMP_NEG_INFINITY || value === TIMESTAMP_POS_INFINITY) return value;
  if (value < TIMESTAMP_MIN || value >= TIMESTAMP_END)
    throw new DatetimeOverflowError("timestamp out of range");
  const original = dayFloor(value),
    time = value - original * MICROS_PER_DAY_BIG;
  let day = Number(original);
  const validTimestamp = () => {
    const intermediate = BigInt(day) * MICROS_PER_DAY_BIG + time;
    if (intermediate < TIMESTAMP_MIN || intermediate >= TIMESTAMP_END)
      throw new DatetimeOverflowError("timestamp out of range");
  };
  if (months !== 0) {
    const [year, month, date] = civilFromDays(day),
      total = year * 12 + month - 1 + months;
    const y = Math.floor(total / 12),
      m = total - y * 12 + 1;
    const first = daysFromCivil(y, m, 1),
      next = m === 12 ? daysFromCivil(y + 1, 1, 1) : daysFromCivil(y, m + 1, 1);
    day = first + Math.min(date, next - first) - 1;
    validDay(day);
    // PG tm2timestamp validates each calendar stage before a later field can cancel it.
    validTimestamp();
  }
  if (days !== 0) {
    day += days;
    validDay(day);
    // PG tm2timestamp validates each calendar stage before a later field can cancel it.
    validTimestamp();
  }
  const result = BigInt(day) * MICROS_PER_DAY_BIG + time + micros;
  if (result < TIMESTAMP_MIN || result >= TIMESTAMP_END)
    throw new DatetimeOverflowError("timestamp out of range");
  return result;
}
const DAY = Number(MICROS_PER_DAY_BIG);
/** Shifts whose every step stays inside PostgreSQL's timestamp range from a safe start. */
const NUMBER_MONTHS = 12_000;
const NUMBER_DAYS = 365_000;
const NUMBER_MICROS = NUMBER_DAYS * DAY;
/** The interval's exact microseconds as a number, or NaN where only `addCalendar` applies. */
function numberShift(months: number, days: number, micros: bigint): number {
  const time = Number(micros);
  return Math.abs(months) <= NUMBER_MONTHS &&
    Math.abs(days) <= NUMBER_DAYS &&
    Math.abs(time) <= NUMBER_MICROS
    ? days * DAY + time
    : Number.NaN;
}
/** `addCalendar`'s month step over a safe timestamp. */
function addMonths(value: number, months: number): number {
  const day = Math.floor(value / DAY),
    [year, month, date] = civilFromDays(day),
    total = year * 12 + month - 1 + months,
    y = Math.floor(total / 12),
    m = total - y * 12 + 1,
    first = daysFromCivil(y, m, 1),
    next = m === 12 ? daysFromCivil(y + 1, 1, 1) : daysFromCivil(y, m + 1, 1);
  return (first + Math.min(date, next - first) - 1) * DAY + (value - day * DAY);
}
class CalendarAdd implements Compiled {
  readonly #output: FlatVector;
  readonly #safe: FlatVector;
  readonly #validity: Uint32Array;
  readonly #values: BigInt64Array;
  constructor(
    readonly type: PhysicalType,
    readonly fn: string,
    readonly left: Compiled,
    readonly right: Compiled,
    arena: OutputArena,
  ) {
    arena.take(arena.capacity * 16 + 4096);
    this.#values = new BigInt64Array(arena.capacity);
    this.#validity = arena.validity();
    this.#output = {
      form: "flat",
      type,
      length: 0,
      validity: this.#validity,
      data: { layout: "int64", values: { repr: "int64", values: this.#values } },
    };
    this.#safe = {
      ...this.#output,
      data: {
        layout: "int64",
        values: { repr: "safe", values: new Float64Array(arena.capacity) },
      },
    };
  }
  /**
   * One interval for the whole batch over dates or safe timestamps, in numbers; null when a value
   * needs the exact path. PostgreSQL's stage checks cannot fail for these shifts (`numberShift`).
   */
  #shifted(a: Vector, b: Vector, batch: Batch, rows: Selection | null): Vector | null {
    if (b.form !== "constant" || this.#safe.data.layout !== "int64") return null;
    const flat = flatOf(a);
    const shift = b.value.data;
    const target = this.#safe.data.values;
    if (shift.layout !== "interval" || target.repr !== "safe") return null;
    const data = flat.data;
    const dates = data.layout === "i32";
    if (!dates && (data.layout !== "int64" || data.values.repr !== "safe")) return null;
    const source = dates ? data.values : (data.values.values as Float64Array);
    const sign = this.fn === "sub" ? -1 : 1;
    const months = sign * (shift.months[0] ?? 0);
    const days = sign * (shift.days[0] ?? 0);
    const micros = numberShift(months, days, BigInt(sign) * int64At(shift.micros, 0));
    if (Number.isNaN(micros)) return null;
    const scale = dates ? DAY : 1;
    const values = target.values;
    const validity = this.#validity;
    validity.fill(0);
    const indexes = rowsIn(rows),
      count = countIn(rows, batch.length);
    const shiftValid = isValidSlot(b, 0);
    for (let k = 0; k < count && shiftValid; k++) {
      const row = indexes[k] ?? 0;
      if (!isValidSlot(a, row)) continue;
      const value = (source[slotIndex(a, row)] ?? 0) * scale;
      // An infinite date is far outside: only `addCalendar` knows it.
      if (value < -Number.MAX_SAFE_INTEGER || value > Number.MAX_SAFE_INTEGER) return null;
      const moved = months === 0 ? value : addMonths(value, months);
      const sum = moved + micros;
      if (!Number.isSafeInteger(moved) || !Number.isSafeInteger(sum)) return null;
      values[row] = sum + 0;
      validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#safe.length = batch.length;
    return this.#safe;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const a = this.left.evaluate(batch, rows),
      b = this.right.evaluate(batch, rows),
      ad = flatOf(a).data,
      bd = flatOf(b).data;
    if ((ad.layout !== "i32" && ad.layout !== "int64") || bd.layout !== "interval")
      throw new TypeError("calendar arithmetic needs date/timestamp and interval");
    const shifted = this.#shifted(a, b, batch, rows);
    if (shifted !== null) return shifted;
    this.#validity.fill(0);
    const indexes = rowsIn(rows),
      count = countIn(rows, batch.length),
      sign = this.fn === "sub" ? -1 : 1;
    for (let k = 0; k < count; k++) {
      const row = indexes[k] ?? 0;
      if (!isValidSlot(a, row) || !isValidSlot(b, row)) continue;
      const ai = slotIndex(a, row),
        bi = slotIndex(b, row),
        months = bd.months[bi] ?? 0,
        days = bd.days[bi] ?? 0,
        micros = int64At(bd.micros, bi);
      if (isInfiniteInterval(months, days, micros))
        throw new UnsupportedPlanError("infinite INTERVAL arithmetic", { construct: "function" });
      if (
        sign < 0 &&
        (months === -2147483648 || days === -2147483648 || micros === -9223372036854775808n)
      )
        throw new DatetimeOverflowError("interval out of range");
      const value =
        ad.layout === "int64"
          ? int64At(ad.values, ai)
          : ad.values[ai] === DATE_NEG_INFINITY
            ? TIMESTAMP_NEG_INFINITY
            : ad.values[ai] === DATE_POS_INFINITY
              ? TIMESTAMP_POS_INFINITY
              : BigInt(ad.values[ai] ?? 0) * MICROS_PER_DAY_BIG;
      this.#values[row] = addCalendar(value, sign * months, sign * days, BigInt(sign) * micros);
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#output.length = batch.length;
    return this.#output;
  }
}
class DateIntAdd implements Compiled {
  readonly #output: FlatVector;
  readonly #validity: Uint32Array;
  readonly #values: Int32Array;
  constructor(
    readonly type: PhysicalType,
    readonly dateExpr: Compiled,
    readonly intExpr: Compiled,
    readonly subtract: boolean,
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#output = out.vector;
    this.#validity = out.validity;
    this.#values = (out.vector.data as { values: Int32Array }).values;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const dv = this.dateExpr.evaluate(batch, rows);
    const iv = this.intExpr.evaluate(batch, rows);
    const dd = flatOf(dv).data;
    const id = flatOf(iv).data;
    if (dd.layout !== "i32" || id.layout !== "i32")
      throw new TypeError("date + integer needs date and int4");
    this.#validity.fill(0);
    const indexes = rowsIn(rows);
    const count = countIn(rows, batch.length);
    for (let k = 0; k < count; k++) {
      const row = indexes[k] ?? 0;
      if (!isValidSlot(dv, row) || !isValidSlot(iv, row)) continue;
      const d = dd.values[slotIndex(dv, row)] ?? 0;
      const delta = id.values[slotIndex(iv, row)] ?? 0;
      if (d === DATE_POS_INFINITY || d === DATE_NEG_INFINITY) {
        this.#values[row] = d;
      } else {
        const res = this.subtract ? d - delta : d + delta;
        if (res < DATE_MIN || res > DATE_MAX) throw new DatetimeOverflowError("date out of range");
        this.#values[row] = res;
      }
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#output.length = batch.length;
    this.#output.validity = this.#validity;
    return this.#output;
  }
}

export function compileCalendarAdd(
  type: PhysicalType,
  fn: string,
  left: Compiled,
  right: Compiled,
  arena: OutputArena,
): Compiled {
  if (type.kind === "date") {
    if (fn === "add" && left.type.kind === "date" && right.type.kind === "int32")
      return new DateIntAdd(type, left, right, false, arena);
    if (fn === "add" && left.type.kind === "int32" && right.type.kind === "date")
      return new DateIntAdd(type, right, left, false, arena);
    if (fn === "sub" && left.type.kind === "date" && right.type.kind === "int32")
      return new DateIntAdd(type, left, right, true, arena);
  }
  if (fn === "add" && left.type.kind === "interval")
    return compileCalendarAdd(type, fn, right, left, arena);
  if (
    type.kind !== "timestamp" ||
    (left.type.kind !== "date" && left.type.kind !== "timestamp") ||
    right.type.kind !== "interval" ||
    (fn !== "add" && fn !== "sub")
  )
    throw new TypeError("Calendar arithmetic needs date/timestamp and interval or date and int4");
  return new CalendarAdd(type, fn, left, right, arena);
}
