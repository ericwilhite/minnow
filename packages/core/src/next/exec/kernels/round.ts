/** PostgreSQL numeric_round/numeric_trunc: exact decimal rounding/truncation and display scale. */
import type { PhysicalType } from "../../types.js";
import type { Batch, Selection, Vector } from "../../vector/vector.js";
import { NumericOutOfRangeError } from "../errors.js";
import { DecimalOutputBuffer, POW10, coefficientAt, scaleAt, specialAt } from "./numeric.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

// NUMERIC_WEIGHT_MAX=32767, DEC_DIGITS=4; NUMERIC_DSCALE_MAX=16383 (PostgreSQL numeric.c).
const MAX_INTEGER_DIGITS = 131072;
const MAX_SCALE = 16383;
const MIN_ROUND_SCALE = -131073;
// One maximum-sized numeric operation's decimal/hex strings, coefficients, divisor and overlap.
const SCRATCH_BYTES = 2 * 1024 * 1024;

function digitsOf(value: bigint): number {
  return value.toString().length - (value < 0n ? 1 : 0);
}

/* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
/** Exact safe-coefficient path: every retained integer operation stays inside the safe range. */
function safeRound(value: number, from: number, to: number, trunc: boolean): number | null {
  if (value === 0) return 0;
  if (to >= from) {
    const diff = to - from;
    if (diff > 15) return null;
    const out = diff === 0 ? value : value * (POW10[diff] as number);
    return Number.isSafeInteger(out) ? out : null;
  }
  const removed = from - to;
  if (removed > 16) return 0;
  const divisor = removed <= 15 ? (POW10[removed] as number) : 1e16;
  const whole = Math.trunc(value / divisor);
  const remainder = value - whole * divisor;
  const rounded = trunc
    ? whole
    : whole + (Math.abs(remainder) * 2 >= divisor ? (value < 0 ? -1 : 1) : 0);
  if (to >= 0) return Number.isSafeInteger(rounded) ? rounded + 0 : null;
  const shift = -to;
  if (shift > 15) return null;
  const out = rounded * (POW10[shift] as number);
  return Number.isSafeInteger(out) ? out + 0 : null;
}

class NumericRound implements Compiled {
  readonly #out: DecimalOutputBuffer;
  #specialsDirty = false;
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    readonly digits: Compiled | null,
    readonly arena: OutputArena,
    readonly trunc: boolean,
  ) {
    this.#out = new DecimalOutputBuffer(type, arena, SCRATCH_BYTES);
  }
  evaluate(batch: Batch, selection: Selection | null): Vector {
    const input = this.input.evaluate(batch, selection),
      digits = this.digits === null ? null : this.digits.evaluate(batch, selection);
    const values = flatOf(input).data,
      scales = digits === null ? null : flatOf(digits).data;
    if (values.layout !== "decimal" || (scales !== null && scales.layout !== "i32"))
      throw new TypeError("ROUND/TRUNC needs numeric and optional int4");
    const out = this.#out;
    out.beginBatch();
    const len = batch.length;
    // Dense non-null safe decimal input with constant non-null scale (e.g. ROUND(CAST(x AS NUMERIC), 4)).
    if (
      selection === null &&
      input.form === "flat" &&
      input.validity === null &&
      values.coefficients.repr === "safe" &&
      values.specials === null &&
      (digits === null ||
        (digits.form === "constant" &&
          (digits.value.validity === null || ((digits.value.validity[0] ?? 0) & 1) !== 0)))
    ) {
      if (this.#specialsDirty) {
        out.specials.fill(0);
        this.#specialsDirty = false;
      }
      const rawScale = scales === null ? 0 : (scales.values[0] ?? 0);
      const to = Math.max(MIN_ROUND_SCALE, Math.min(MAX_SCALE, rawScale));
      const display = Math.max(0, to);
      const inVals = values.coefficients.values;
      const uniform = values.scale;
      const inScales = values.scales;
      const outSafe = out.safe;
      const outScales = out.scales;
      let allSafe = true;
      if (to >= 0 && !this.trunc) {
        for (let row = 0; row < len; row++) {
          const from = uniform ?? inScales?.[row] ?? 0;
          if (from > MAX_SCALE) throw new NumericOutOfRangeError("value overflows numeric format");
          const value = inVals[row] ?? 0;
          let result: number;
          if (value === 0) {
            result = 0;
          } else if (to >= from) {
            const diff = to - from;
            if (diff > 15) {
              allSafe = false;
              break;
            }
            const scaled = diff === 0 ? value : value * (POW10[diff] as number);
            if (!Number.isSafeInteger(scaled)) {
              allSafe = false;
              break;
            }
            result = scaled;
          } else {
            const removed = from - to;
            if (removed > 16) {
              result = 0;
            } else {
              const divisor = removed <= 15 ? (POW10[removed] as number) : 1e16;
              const whole = Math.trunc(value / divisor);
              const rem = value - whole * divisor;
              const absRem = rem < 0 ? -rem : rem;
              const rounded = absRem * 2 >= divisor ? whole + (value < 0 ? -1 : 1) : whole;
              result = rounded + 0;
            }
          }
          outSafe[row] = result;
          outScales[row] = display;
        }
      } else {
        for (let row = 0; row < len; row++) {
          const from = uniform ?? inScales?.[row] ?? 0;
          if (from > MAX_SCALE) throw new NumericOutOfRangeError("value overflows numeric format");
          const result = safeRound(inVals[row] ?? 0, from, to, this.trunc);
          if (result === null) {
            allSafe = false;
            break;
          }
          outSafe[row] = result;
          outScales[row] = display;
        }
      }
      if (allSafe) return out.finishDenseSafe(len);
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    }
    out.validity.fill(0);
    const active = rowsIn(selection),
      count = countIn(selection, len);
    let anyWide = false;
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      out.safe[row] = 0;
      out.scales[row] = 0;
      out.specials[row] = 0;
      if (!isValidSlot(input, row) || (digits !== null && !isValidSlot(digits, row))) continue;
      out.validity[row >>> 5] = (out.validity[row >>> 5] ?? 0) | (1 << (row & 31));
      const index = slotIndex(input, row),
        scaleIndex = digits === null ? 0 : slotIndex(digits, row);
      const special = specialAt(values, index);
      if (special !== 0) {
        out.specials[row] = special;
        this.#specialsDirty = true;
        continue;
      }
      const from = scaleAt(values, index);
      if (from > MAX_SCALE) throw new NumericOutOfRangeError("value overflows numeric format");
      const rawScale = scales === null ? 0 : (scales.values[scaleIndex] ?? 0);
      const to = Math.max(MIN_ROUND_SCALE, Math.min(MAX_SCALE, rawScale));
      const display = Math.max(0, to);
      out.scales[row] = display;
      if (values.coefficients.repr === "safe") {
        const result = safeRound(values.coefficients.values[index] ?? 0, from, to, this.trunc);
        if (result !== null) {
          out.safe[row] = result;
          continue;
        }
      }
      const coefficient = coefficientAt(values, index);
      const precision = digitsOf(coefficient);
      if (precision - from > MAX_INTEGER_DIGITS)
        throw new NumericOutOfRangeError("value overflows numeric format");
      if (coefficient === 0n || from - to > precision) continue;
      const outDigits =
        to >= from ? precision + to - from : Math.max(1, precision - from + display + 1);
      // Four bits per decimal digit bounds the result before allocation; refund the slack
      // after computing its actual BigInt size. The scratch reservation covers intermediates.
      const bound = 16 + 8 * Math.ceil(outDigits / 16);
      this.arena.takeVarlen(bound);
      let result = coefficient;
      if (to >= from) result *= 10n ** BigInt(to - from);
      else {
        const divisor = 10n ** BigInt(from - to);
        const whole = coefficient / divisor;
        const remainder = coefficient % divisor;
        result = this.trunc
          ? whole
          : whole +
            ((remainder < 0n ? -remainder : remainder) * 2n >= divisor
              ? coefficient < 0n
                ? -1n
                : 1n
              : 0n);
        if (to < 0 && result !== 0n) result *= 10n ** BigInt(-to);
      }
      if (digitsOf(result) - display > MAX_INTEGER_DIGITS) {
        this.arena.giveVarlen(bound);
        throw new NumericOutOfRangeError("value overflows numeric format");
      }
      if (out.writeCoefficient(row, result, bound)) anyWide = true;
    }
    return out.finish(len, active, count, anyWide);
  }
}

export function compileNumericRound(
  type: PhysicalType,
  input: Compiled,
  digits: Compiled | null,
  arena: OutputArena,
  trunc = false,
): Compiled {
  if (
    type.kind !== "decimal" ||
    input.type.kind !== "decimal" ||
    (digits !== null && digits.type.kind !== "int32")
  )
    throw new TypeError("ROUND/TRUNC needs numeric and optional int4");
  return new NumericRound(type, input, digits, arena, trunc);
}
