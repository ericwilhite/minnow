/** PostgreSQL float4/8 SUM and float8_accum transitions, including invisible AVG Sxx errors.
 * A sticky error lets prefetched prefixes defer 22003 until a frame actually consumes them.
 */
import { NumericOutOfRangeError } from "./errors.js";
import type { VarianceFn } from "../ir/ir.js";
export const WINDOW_FLOAT_STATE_BYTES = 128;

/** The aggregates that finish float8_accum's state (count, sum, squared deviations). */
export type Float8Final = "avg" | VarianceFn;
export const isFloat8Final = (fn: string): fn is Float8Final => fn === "avg" || isVariance(fn);
export const isVariance = (fn: string): fn is VarianceFn =>
  fn === "var_pop" || fn === "var_samp" || fn === "stddev_pop" || fn === "stddev_samp";

/** PostgreSQL's float8_var_* and float8_stddev_* finals; null when there are too few values. */
export function float8Variance(fn: VarianceFn, count: number, squares: number): number | null {
  const divisor = fn === "var_samp" || fn === "stddev_samp" ? count - 1 : count;
  if (divisor <= 0) return null;
  const variance = squares / divisor;
  return fn === "var_pop" || fn === "var_samp" ? variance : Math.sqrt(variance);
}

const infinite = (value: number): boolean => value === Infinity || value === -Infinity;
export class WindowFloat {
  sum: number;
  count = 0;
  squares = 0;
  bad = false;
  constructor(
    readonly average: boolean,
    readonly narrow = false,
  ) {
    this.sum = average ? 0 : -0;
  }
  reset(): void {
    this.sum = this.average ? 0 : -0;
    this.count = 0;
    this.squares = 0;
    this.bad = false;
  }
  add(value: number): void {
    const old = this.sum,
      before = this.count,
      count = before + 1;
    const sum = this.narrow ? Math.fround(old + value) : old + value;
    let squares = this.squares;
    if (this.average) {
      if (before > 0) {
        const delta = value * count - sum;
        squares += (delta * delta) / (count * before);
        if (infinite(sum) || infinite(squares)) {
          if (!infinite(old) && !infinite(value)) this.bad = true;
          squares = NaN;
        }
      } else if (!Number.isFinite(value)) squares = NaN;
    } else if (infinite(sum) && !infinite(old) && !infinite(value)) this.bad = true;
    this.sum = sum;
    this.count = count;
    this.squares = squares;
  }
  /** The result of `fn` over the rows added so far, or null (SQL NULL) for too few of them. */
  finish(fn: Float8Final | "sum"): number | null {
    if (this.count === 0) return null;
    if (fn === "sum") return this.sum;
    return fn === "avg" ? this.sum / this.count : float8Variance(fn, this.count, this.squares);
  }
  check(): void {
    if (this.bad) throw new NumericOutOfRangeError("value out of range: overflow");
  }
}
