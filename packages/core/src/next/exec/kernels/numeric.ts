/**
 * Exact numeric value access shared by the arithmetic, comparison and cast kernels: operands in
 * their stride form, int64-family values as bigint, decimal slots as (coefficient, scale, special).
 */
import { bigintBytes } from "../../memory/governor.js";
import type { PhysicalType } from "../../types.js";
import { MAX_SAFE } from "../../vector/int64.js";
import type { FlatVector, Int64Values, Validity, Vector } from "../../vector/vector.js";
import { NumericOutOfRangeError } from "../errors.js";
import type { OutputArena } from "./vectors.js";

export {
  coefficientAt,
  scaleAt,
  smallCoefficient,
  specialAt,
  type DecimalData,
} from "../../vector/vector.js";

/** 10^0 … 10^15 as doubles (all exact). */
export const POW10: Float64Array = Float64Array.from({ length: 16 }, (_, k) => 10 ** k);

/**
 * An operand as kernels read it: a flat vector read at slot `row * stride`. A constant is its
 * length-1 value with stride 0; a dictionary vector is materialized first (`Materializer`).
 */
export interface Operand {
  readonly flat: FlatVector;
  readonly stride: 0 | 1;
  /** Validity to combine (a constant's is all-or-nothing: see `constantIsNull`). */
  readonly validity: Validity | null;
}

export function constantIsNull(vector: Vector): boolean {
  return (
    vector.form === "constant" &&
    vector.value.validity !== null &&
    ((vector.value.validity[0] ?? 0) & 1) === 0
  );
}

/** The bigint at `index` of int64-family values. */
export function bigAt(values: Int64Values, index: number): bigint {
  return values.repr === "safe" ? BigInt(values.values[index] ?? 0) : (values.values[index] ?? 0n);
}

export function pow10(exponent: number): bigint {
  return 10n ** BigInt(exponent);
}

/**
 * PostgreSQL's NUMERIC limits (numeric.c NUMERIC_WEIGHT_MAX / NUMERIC_DSCALE_MAX): at most 131,072
 * digits before the decimal point and 16,383 after. A result beyond them is 22003 "value overflows
 * numeric format" when it is produced (emitted): exact intermediates may pass it and come back.
 */
export const NUMERIC_MAX_INTEGER_DIGITS = 131_072;

/**
 * 10^131072 and its negation, made at the first check: a coefficient strictly between them has at
 * most 131,072 digits, so it is in range at any scale ≥ 0 (scales here are never negative), and a
 * BigInt compare decides it. Only a longer one has its digits counted (counting past 10^38 for
 * every past-128-bit product and quotient cost those paths 25–60%).
 */
let rangeCeiling: bigint | undefined;
let rangeFloor: bigint | undefined;

/** Throws 22003 when `coefficient × 10^−scale` has more integer digits than NUMERIC allows. */
export function checkNumericRange(coefficient: bigint, scale: number): bigint {
  rangeCeiling ??= 10n ** BigInt(NUMERIC_MAX_INTEGER_DIGITS);
  rangeFloor ??= -rangeCeiling;
  if (coefficient >= rangeCeiling || coefficient <= rangeFloor) {
    const digits = (coefficient < 0n ? -coefficient : coefficient).toString().length;
    if (digits - scale > NUMERIC_MAX_INTEGER_DIGITS)
      throw new NumericOutOfRangeError("value overflows numeric format");
  }
  return coefficient;
}

/** Rounds a half to the even integer: C's rint, which PostgreSQL's float8 rounding uses. */
export function rint(x: number): number {
  const r = Math.round(x);
  return r - x === 0.5 && r % 2 !== 0 ? r - 1 : r;
}

const SAFE_BIG = BigInt(MAX_SAFE);

/**
 * Reusable safe/wide decimal output buffers for numeric scalar kernels (ROUND/TRUNC, math).
 * Holds fixed safe/scale/special/validity arrays charged once, plus a wide BigInt tier
 * promoted on demand and refunded before the next batch.
 */
export class DecimalOutputBuffer {
  readonly safe: Float64Array;
  readonly scales: Uint16Array;
  readonly specials: Uint8Array;
  readonly validity: Uint32Array;
  readonly #wide: bigint[];
  readonly #wideSlots: Uint8Array;
  readonly #outputs: readonly [FlatVector, FlatVector];
  #retained = 0;
  #wideDirty = false;

  constructor(
    type: PhysicalType,
    readonly arena: OutputArena,
    scratchBytes: number,
  ) {
    const n = arena.capacity;
    // The wide array's references and small BigInts are fixed; larger coefficients charge
    // their size before/at retention and remain charged until the next evaluation or retirement.
    arena.take(scratchBytes + n * (8 + 32 + 1 + 2 + 1));
    this.safe = new Float64Array(n);
    this.#wide = new Array<bigint>(n).fill(0n);
    this.#wideSlots = new Uint8Array(n);
    this.scales = new Uint16Array(n);
    this.specials = new Uint8Array(n);
    this.validity = arena.validity();
    const makeVector = (
      coefficients: { repr: "safe"; values: Float64Array } | { repr: "wide"; values: bigint[] },
    ): FlatVector => ({
      form: "flat",
      type,
      length: 0,
      validity: this.validity,
      data: {
        layout: "decimal",
        scale: null,
        scales: this.scales,
        coefficients,
        specials: this.specials,
      },
    });
    this.#outputs = [
      makeVector({ repr: "safe", values: this.safe }),
      makeVector({ repr: "wide", values: this.#wide }),
    ];
    arena.onVarlenRetire(() => this.beginBatch());
  }

  /** Drops the coefficients of the last evaluation, or of one that failed on its way. */
  beginBatch(): void {
    if (this.#wideDirty) {
      this.#wide.fill(0n);
      this.#wideSlots.fill(0);
      this.#wideDirty = false;
    }
    if (this.#retained > 0) this.arena.giveVarlen(this.#retained);
    this.#retained = 0;
  }

  writeCoefficient(row: number, coefficient: bigint, preBound = 0): boolean {
    if (coefficient >= -SAFE_BIG && coefficient <= SAFE_BIG) {
      this.safe[row] = Number(coefficient);
      if (preBound > 0) this.arena.giveVarlen(preBound);
      return false;
    }
    const bytes = bigintBytes(coefficient);
    if (preBound > 0) this.arena.giveVarlen(preBound - bytes);
    else this.arena.takeVarlen(bytes);
    this.#retained += bytes;
    this.#wide[row] = coefficient;
    this.#wideSlots[row] = 1;
    this.#wideDirty = true;
    return true;
  }

  finishDenseSafe(length: number): FlatVector {
    const out = this.#outputs[0];
    out.length = length;
    out.validity = null;
    return out;
  }

  finish(length: number, active: Uint16Array, count: number, anyWide: boolean): FlatVector {
    if (anyWide) {
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        if (
          this.#wideSlots[row] === 0 &&
          ((this.validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0
        )
          this.#wide[row] = BigInt(this.safe[row] ?? 0);
      }
    }
    const out = this.#outputs[anyWide ? 1 : 0];
    out.length = length;
    out.validity = this.validity;
    return out;
  }
}
