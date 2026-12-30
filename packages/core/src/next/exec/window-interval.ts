/**
 * RANGE frames with an INTERVAL offset, over a DATE, TIMESTAMP or TIME key (PostgreSQL's
 * in_range_date_interval, in_range_timestamp_interval, in_range_timestamptz_interval and
 * in_range_time_interval; the session's zone is UTC).
 *
 * A key is compared as microseconds: the exact bigint once one passes 2^53, else a double, and
 * an infinite date or timestamp as ±Infinity. An offset's months make its length depend on the
 * key, so each row gets its own target, `key ± offset`, when the row is read. Two targets can
 * come out in the opposite order of their keys (30 January 10:00 and 31 January 09:00 plus a
 * month are 28 February 10:00 and 09:00). PostgreSQL's frame edges only move forward, so a
 * target never falls behind the target before it.
 *
 * PostgreSQL adds the offset only to compare the result with a key: once an edge has passed the
 * last non-NULL key, later rows compare nothing and cannot overflow. A DATE key is compared as a
 * timestamp, so a date past the timestamp range is an error on its own, whatever the offset.
 */
import type { PhysicalType } from "../types.js";
import {
  DATE_NEG_INFINITY,
  DATE_POS_INFINITY,
  MICROS_PER_DAY_BIG,
  TIMESTAMP_END,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
} from "../temporal.js";
import { isInfiniteInterval } from "../temporal-text.js";
import { DatetimeOverflowError } from "./errors.js";
import { intervalTotalMicros } from "./kernels/array.js";
import { addCalendar } from "./kernels/calendar-add.js";

const SAFE = 9007199254740991;
const MICROS_PER_DAY = Number(MICROS_PER_DAY_BIG);
/** The first finite date after the last timestamp; the first date is also the first timestamp. */
const DATE_END = Number(TIMESTAMP_END / MICROS_PER_DAY_BIG);

/** An INTERVAL frame offset; `FrameBound.offset` then holds only its sign. */
export interface IntervalOffset {
  readonly months: number;
  readonly days: number;
  readonly micros: bigint;
}

/** The key kinds PostgreSQL has an interval `in_range` for that a window here can order by. */
export type TemporalKey = "date" | "timestamp" | "time";

export function temporalKey(type: PhysicalType | undefined): TemporalKey | null {
  return type?.kind === "date" || type?.kind === "timestamp" || type?.kind === "time"
    ? type.kind
    : null;
}

/** −1, 0 or 1: over a TIME key only the offset's time counts, as PostgreSQL has it. */
export function intervalSign(offset: IntervalOffset, key: TemporalKey): number {
  const total = key === "time" ? offset.micros : intervalTotalMicros(offset);
  return total < 0n ? -1 : total > 0n ? 1 : 0;
}

/**
 * A key's microseconds as a double: ±Infinity for an infinite date or timestamp, NaN for a
 * finite date that no timestamp can hold.
 */
export function keyMicros(kind: TemporalKey, value: number, big: bigint | null): number {
  if (kind === "date") {
    if (value === DATE_NEG_INFINITY) return Number.NEGATIVE_INFINITY;
    if (value === DATE_POS_INFINITY) return Number.POSITIVE_INFINITY;
    return value < DATE_END ? value * MICROS_PER_DAY : Number.NaN;
  }
  if (big === TIMESTAMP_NEG_INFINITY) return Number.NEGATIVE_INFINITY;
  if (big === TIMESTAMP_POS_INFINITY) return Number.POSITIVE_INFINITY;
  return value;
}

/** `keyMicros` exactly. A date's product is exact as a double: a day has 2^13 as a factor. */
export function exactKeyMicros(value: number, big: bigint | null): bigint {
  return big ?? (Number.isFinite(value) ? BigInt(value) : 0n);
}

/** Whether a key or target needs its bigint: it is finite and its double may be rounded. */
export function pastSafe(value: number): boolean {
  return (value > SAFE || value < -SAFE) && Number.isFinite(value);
}

/**
 * One frame bound's targets, row by row along the sort direction. `value` is the target as a
 * double or ±Infinity; `big` is exact when `value` is past 2^53. NaN is PostgreSQL's error: the
 * partition's first target, or the row's own key, is outside the timestamp range.
 */
export class IntervalTarget {
  value = Number.NaN;
  big = 0n;
  /**
   * Set from the first row whose own target leaves the timestamp range; `value` keeps the
   * target before it. PostgreSQL refuses the row unless that target is past every non-NULL key,
   * and then no later one matters.
   */
  overflowed = false;
  readonly #sign: 1 | -1;
  /** The offset when it has no months: a constant number of microseconds. */
  readonly #constant: number | null;
  readonly #infinite: boolean;
  #next = 0n;

  constructor(
    readonly offset: IntervalOffset,
    readonly key: TemporalKey,
    preceding: boolean,
    /** A frame's end admits every row up to the target, its start every row from it. */
    readonly end: boolean,
    readonly descending: boolean,
  ) {
    this.#sign = preceding === descending ? 1 : -1;
    this.#infinite = isInfiniteInterval(offset.months, offset.days, offset.micros);
    const micros =
      key === "time"
        ? offset.micros
        : offset.months === 0
          ? BigInt(offset.days) * MICROS_PER_DAY_BIG + offset.micros
          : null;
    this.#constant =
      micros === null || this.#infinite || pastSafe(Number(micros))
        ? null
        : this.#sign * Number(micros);
  }

  /** The next non-NULL row's target from its key (`micros` as `keyMicros` gives it). */
  next(micros: number, exact: bigint | null): void {
    if (Number.isNaN(micros)) this.value = Number.NaN;
    const value = this.#shifted(micros, exact);
    if (Number.isNaN(value)) {
      this.overflowed = true;
      return;
    }
    if (!Number.isNaN(this.value)) {
      const order = this.#order(value);
      if (this.descending ? order > 0 : order < 0) return;
    }
    this.value = value;
    this.big = this.#next;
  }

  /** Whether the new target (`value`, `#next`) is below (−1) or above (1) the one before it. */
  #order(value: number): number {
    if (pastSafe(value) && pastSafe(this.value))
      return this.#next < this.big ? -1 : this.#next > this.big ? 1 : 0;
    return value < this.value ? -1 : value > this.value ? 1 : 0;
  }

  #shifted(micros: number, exact: bigint | null): number {
    this.#next = 0n;
    if (Number.isNaN(micros)) return micros;
    if (this.#infinite) {
      const target = this.#sign * Number.POSITIVE_INFINITY;
      // The two infinities cancel: PostgreSQL admits every row.
      if (micros === -target)
        return this.end === this.descending ? Number.NEGATIVE_INFINITY : Number.POSITIVE_INFINITY;
      return target;
    }
    if (!Number.isFinite(micros)) return micros;
    if (this.#constant !== null && !pastSafe(micros)) {
      const target = micros + this.#constant;
      if (!pastSafe(target)) return target;
    }
    const base = pastSafe(micros) ? (exact ?? BigInt(micros)) : BigInt(micros);
    const { months, days, micros: rest } = this.offset;
    if (this.key === "time") {
      this.#next = base + BigInt(this.#sign) * rest;
      return Number(this.#next);
    }
    try {
      this.#next = addCalendar(
        base,
        this.#sign * months,
        this.#sign * days,
        BigInt(this.#sign) * rest,
      );
    } catch (error) {
      if (error instanceof DatetimeOverflowError) return Number.NaN;
      throw error;
    }
    return Number(this.#next);
  }
}

/** −1, 0, 1: a non-NULL key against a target, along the sort direction. */
export function compareTarget(
  key: number,
  keyBig: bigint,
  target: number,
  targetBig: bigint,
  descending: boolean,
): number {
  const exact = pastSafe(key) && pastSafe(target);
  const less = exact ? keyBig < targetBig : key < target;
  const more = exact ? keyBig > targetBig : key > target;
  if (!less && !more) return 0;
  return less === descending ? 1 : -1;
}

/** PostgreSQL's error for a key or a target outside the timestamp range. */
export function targetOverflow(): DatetimeOverflowError {
  return new DatetimeOverflowError("timestamp out of range");
}
