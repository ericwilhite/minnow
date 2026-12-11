/** PostgreSQL numeric_round/numeric_trunc: exact decimal rounding/truncation and display scale. */
import type { PhysicalType } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import { MAX_SAFE } from "../../vector/int64.js";
import { bigintBytes } from "../../memory/governor.js";
import { NumericOutOfRangeError } from "../errors.js";
import { coefficientAt, scaleAt, specialAt } from "./numeric.js";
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
const SAFE_BIG = BigInt(MAX_SAFE);

function digitsOf(value: bigint): number {
  return value.toString().length - (value < 0n ? 1 : 0);
}

/** Exact safe-coefficient path: every retained integer operation stays inside the safe range. */
function safeRound(value: number, from: number, to: number, trunc: boolean): number | null {
  if (value === 0) return 0;
  if (to >= from) {
    if (to - from > 15) return null;
    const out = value * 10 ** (to - from);
    return Number.isSafeInteger(out) ? out : null;
  }
  const removed = from - to;
  if (removed > 16) return 0;
  const divisor = 10 ** removed;
  const whole = Math.trunc(value / divisor);
  const remainder = value - whole * divisor;
  const rounded = trunc
    ? whole
    : whole + (Math.abs(remainder) * 2 >= divisor ? (value < 0 ? -1 : 1) : 0);
  const out = to < 0 ? rounded * 10 ** -to : rounded;
  return Number.isSafeInteger(out) ? out + 0 : null;
}

class NumericRound implements Compiled {
  readonly #safe: Float64Array;
  readonly #wide: bigint[];
  readonly #wideSlots: Uint8Array;
  readonly #scales: Uint16Array;
  readonly #specials: Uint8Array;
  readonly #validity: Uint32Array;
  readonly #outputs: readonly FlatVector[];
  #retained = 0;
  #wideDirty = false;
  #specialsDirty = false;
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    readonly digits: Compiled | null,
    readonly arena: OutputArena,
    readonly trunc: boolean,
  ) {
    const n = arena.capacity;
    // The wide array's references and small BigInts are fixed; larger coefficients charge
    // their size before computation and remain charged until the next evaluation or close.
    arena.take(SCRATCH_BYTES + n * (8 + 32 + 1 + 2 + 1));
    this.#safe = new Float64Array(n);
    this.#wide = new Array<bigint>(n).fill(0n);
    this.#wideSlots = new Uint8Array(n);
    this.#scales = new Uint16Array(n);
    this.#specials = new Uint8Array(n);
    this.#validity = arena.validity();
    this.#outputs = [
      { repr: "safe", values: this.#safe } as const,
      { repr: "wide", values: this.#wide } as const,
    ].map((coefficients): FlatVector => ({
      form: "flat",
      type,
      length: 0,
      validity: this.#validity,
      data: {
        layout: "decimal",
        scale: null,
        scales: this.#scales,
        coefficients,
        specials: this.#specials,
      },
    }));
  }
  evaluate(batch: Batch, selection: Selection | null): Vector {
    const input = this.input.evaluate(batch, selection),
      digits = this.digits === null ? null : this.digits.evaluate(batch, selection);
    const values = flatOf(input).data,
      scales = digits === null ? null : flatOf(digits).data;
    if (values.layout !== "decimal" || (scales !== null && scales.layout !== "i32"))
      throw new TypeError("ROUND/TRUNC needs numeric and optional int4");
    if (this.#wideDirty) {
      this.#wide.fill(0n);
      this.#wideSlots.fill(0);
      this.#wideDirty = false;
    }
    if (this.#retained > 0) this.arena.give(this.#retained);
    this.#retained = 0;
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
        this.#specials.fill(0);
        this.#specialsDirty = false;
      }
      const rawScale = scales === null ? 0 : (scales.values[0] ?? 0);
      const to = Math.max(MIN_ROUND_SCALE, Math.min(MAX_SCALE, rawScale));
      const display = Math.max(0, to);
      const inVals = values.coefficients.values;
      const uniform = values.scale;
      const inScales = values.scales;
      const outSafe = this.#safe;
      const outScales = this.#scales;
      let allSafe = true;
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
      if (allSafe) {
        const out = this.#outputs[0];
        if (out === undefined) throw new TypeError("Missing ROUND output tier");
        out.length = len;
        out.validity = null;
        return out;
      }
    }
    this.#validity.fill(0);
    const active = rowsIn(selection),
      count = countIn(selection, len);
    let anyWide = false;
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      this.#safe[row] = 0;
      this.#scales[row] = 0;
      this.#specials[row] = 0;
      if (!isValidSlot(input, row) || (digits !== null && !isValidSlot(digits, row))) continue;
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
      const index = slotIndex(input, row),
        scaleIndex = digits === null ? 0 : slotIndex(digits, row);
      const special = specialAt(values, index);
      if (special !== 0) {
        this.#specials[row] = special;
        this.#specialsDirty = true;
        continue;
      }
      const from = scaleAt(values, index);
      if (from > MAX_SCALE) throw new NumericOutOfRangeError("value overflows numeric format");
      const rawScale = scales === null ? 0 : (scales.values[scaleIndex] ?? 0);
      const to = Math.max(MIN_ROUND_SCALE, Math.min(MAX_SCALE, rawScale));
      const display = Math.max(0, to);
      this.#scales[row] = display;
      if (values.coefficients.repr === "safe") {
        const result = safeRound(values.coefficients.values[index] ?? 0, from, to, this.trunc);
        if (result !== null) {
          this.#safe[row] = result;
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
      this.arena.take(bound);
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
        this.arena.give(bound);
        throw new NumericOutOfRangeError("value overflows numeric format");
      }
      if (result >= -SAFE_BIG && result <= SAFE_BIG) {
        this.#safe[row] = Number(result);
        this.arena.give(bound);
      } else {
        const bytes = bigintBytes(result);
        this.arena.give(bound - bytes);
        this.#retained += bytes;
        this.#wide[row] = result;
        this.#wideSlots[row] = 1;
        anyWide = true;
      }
    }
    if (anyWide) {
      this.#wideDirty = true;
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        if (
          this.#wideSlots[row] === 0 &&
          ((this.#validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0
        )
          this.#wide[row] = BigInt(this.#safe[row] ?? 0);
      }
    }
    const out = this.#outputs[anyWide ? 1 : 0];
    if (out === undefined) throw new TypeError("Missing ROUND output tier");
    out.length = batch.length;
    out.validity = this.#validity;
    return out;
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
