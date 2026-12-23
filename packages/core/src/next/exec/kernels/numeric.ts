/**
 * Exact numeric value access shared by the arithmetic, comparison and cast kernels: operands in
 * their stride form, int64-family values as bigint, decimal slots as (coefficient, scale, special).
 */
import { NumericOutOfRangeError } from "../errors.js";
import type { FlatVector, Int64Values, Validity, Vector } from "../../vector/vector.js";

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
 * BigInt compare decides it. Only a longer one has its digits counted (#98 review P2-1: counted
 * past 10^38, for every past-128-bit product and quotient, it cost those paths 25–60%).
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
