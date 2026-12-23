/**
 * PostgreSQL's interval arithmetic: interval_pl, interval_mi, interval_um, interval_mul and
 * interval_div (timestamp.c), with its rounding, its infinities and its range checks.
 */
import type { PhysicalType } from "../../types.js";
import { INT64_MAX, INT64_MIN } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import { int64At } from "../../vector/int64.js";
import { isInfiniteInterval } from "../../temporal-text.js";
import { DatetimeOverflowError, DivisionByZeroError } from "../errors.js";
import { intervalTotalMicros } from "./array.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

export type IntervalOp = "add" | "sub" | "mul" | "div" | "neg";

const INT32_MAX = 2_147_483_647;
const INT32_MIN = -2_147_483_648;
const DAYS_PER_MONTH = 30;
const SECONDS_PER_DAY = 86_400;
const MICROS_PER_SECOND = 1_000_000;

const outOfRange = (): DatetimeOverflowError => new DatetimeOverflowError("interval out of range");

/** C's rint: the nearest integer, a half to the even one. */
function roundHalfEven(value: number): number {
  return Math.abs(value % 1) === 0.5 ? 2 * Math.round(value / 2) : Math.round(value);
}
/** TSROUND: to whole microseconds. */
const toMicros = (value: number): number =>
  roundHalfEven(value * MICROS_PER_SECOND) / MICROS_PER_SECOND;

function int32(value: number): number {
  if (!(value >= INT32_MIN && value < INT32_MAX + 1)) throw outOfRange();
  return Math.trunc(value);
}
/** An exact integer that int32 must hold. */
function exactInt32(value: number): number {
  if (value < INT32_MIN || value > INT32_MAX) throw outOfRange();
  return value;
}
function exactInt64(value: bigint): bigint {
  if (value < INT64_MIN || value > INT64_MAX) throw outOfRange();
  return value;
}

class IntervalArithmetic implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  readonly #months: Int32Array;
  readonly #days: Int32Array;
  readonly #micros: BigInt64Array;
  constructor(
    readonly type: PhysicalType,
    readonly op: IntervalOp,
    readonly interval: Compiled,
    /** An interval of `add` and `sub`, or the factor of `mul` and `div`. */
    readonly other: Compiled | undefined,
    arena: OutputArena,
  ) {
    const { capacity } = arena;
    this.#validity = arena.validity();
    arena.take(16 * capacity);
    this.#months = new Int32Array(capacity);
    this.#days = new Int32Array(capacity);
    this.#micros = new BigInt64Array(capacity);
    this.#out = {
      form: "flat",
      type,
      length: 0,
      validity: null,
      data: {
        layout: "interval",
        months: this.#months,
        days: this.#days,
        micros: { repr: "int64", values: this.#micros },
      },
    };
  }

  #infinite(row: number, positive: boolean): void {
    this.#months[row] = this.#days[row] = positive ? INT32_MAX : INT32_MIN;
    this.#micros[row] = positive ? INT64_MAX : INT64_MIN;
  }
  #finite(row: number, months: number, days: number, micros: bigint): void {
    if (isInfiniteInterval(months, days, micros)) throw outOfRange();
    this.#months[row] = months;
    this.#days[row] = days;
    this.#micros[row] = micros;
  }

  /** `sign` is −1 for a subtraction. */
  #sum(
    row: number,
    months: number,
    days: number,
    micros: bigint,
    sign: 1 | -1,
    otherMonths: number,
    otherDays: number,
    otherMicros: bigint,
  ): void {
    const otherInfinite = isInfiniteInterval(otherMonths, otherDays, otherMicros);
    if (isInfiniteInterval(months, days, micros)) {
      // An infinity and its opposite have no sum.
      if (otherInfinite && months < 0 !== otherMonths * sign < 0) throw outOfRange();
      this.#infinite(row, months > 0);
    } else if (otherInfinite) this.#infinite(row, otherMonths * sign > 0);
    else
      this.#finite(
        row,
        exactInt32(months + sign * otherMonths),
        exactInt32(days + sign * otherDays),
        exactInt64(sign > 0 ? micros + otherMicros : micros - otherMicros),
      );
  }

  #scale(row: number, months: number, days: number, micros: bigint, factor: number): void {
    const divide = this.op === "div";
    if (divide && factor === 0) throw new DivisionByZeroError();
    if (Number.isNaN(factor)) throw outOfRange();
    const endless = !Number.isFinite(factor);
    if (isInfiniteInterval(months, days, micros)) {
      if (divide ? endless : factor === 0) throw outOfRange();
      this.#infinite(row, months > 0 === factor > 0);
      return;
    }
    if (endless && !divide) {
      const span = intervalTotalMicros({ months, days, micros });
      if (span === 0n) throw outOfRange();
      this.#infinite(row, span > 0n === factor > 0);
      return;
    }
    const scaled = (value: number): number => (divide ? value / factor : value * factor);
    const wholeMonths = int32(scaled(months));
    let wholeDays = int32(scaled(days));
    // A fraction of a month is days of 30 to the month, and a fraction of a day is time.
    const monthDays = toMicros((scaled(months) - wholeMonths) * DAYS_PER_MONTH);
    let seconds = toMicros(
      (scaled(days) - wholeDays + monthDays - Math.trunc(monthDays)) * SECONDS_PER_DAY,
    );
    if (Math.abs(seconds) >= SECONDS_PER_DAY) {
      const more = Math.trunc(seconds / SECONDS_PER_DAY);
      wholeDays = exactInt32(wholeDays + more);
      seconds -= more * SECONDS_PER_DAY;
    }
    wholeDays = exactInt32(wholeDays + Math.trunc(monthDays));
    const time = roundHalfEven(scaled(Number(micros)) + seconds * MICROS_PER_SECOND);
    if (!(time >= -(2 ** 63) && time < 2 ** 63)) throw outOfRange();
    this.#finite(row, wholeMonths, wholeDays, BigInt(time));
  }

  evaluate(batch: Batch, selection: Selection | null): Vector {
    const l = this.interval.evaluate(batch, selection),
      r = this.other?.evaluate(batch, selection),
      a = flatOf(l).data,
      b = r === undefined ? undefined : flatOf(r).data;
    if (a.layout !== "interval") throw new TypeError("Expected an INTERVAL operand");
    const rows = rowsIn(selection),
      count = countIn(selection, batch.length);
    const validity = this.#validity;
    validity.fill(0);
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      if (!isValidSlot(l, row) || (r !== undefined && !isValidSlot(r, row))) continue;
      const x = slotIndex(l, row),
        months = a.months[x] ?? 0,
        days = a.days[x] ?? 0,
        micros = int64At(a.micros, x);
      if (r === undefined || b === undefined) this.#sum(row, 0, 0, 0n, -1, months, days, micros);
      else {
        const y = slotIndex(r, row);
        if (b.layout === "f64") this.#scale(row, months, days, micros, b.values[y] ?? 0);
        else if (b.layout === "interval")
          this.#sum(
            row,
            months,
            days,
            micros,
            this.op === "sub" ? -1 : 1,
            b.months[y] ?? 0,
            b.days[y] ?? 0,
            int64At(b.micros, y),
          );
        else throw new TypeError("Expected an INTERVAL or a DOUBLE PRECISION operand");
      }
      validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = validity;
    return this.#out;
  }
}

export function compileIntervalArithmetic(
  type: PhysicalType,
  fn: string,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  const [left, right] = args;
  if (left === undefined) throw new TypeError(`${fn} needs an operand`);
  // `2 * INTERVAL '1 day'` is `INTERVAL '1 day' * 2`.
  return right !== undefined && left.type.kind !== "interval"
    ? new IntervalArithmetic(type, fn as IntervalOp, right, left, arena)
    : new IntervalArithmetic(type, fn as IntervalOp, left, right, arena);
}
