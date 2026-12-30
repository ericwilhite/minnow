/** NUMERIC values with a precision as the numbers their coefficients are, to order and count. */
import type { DecimalType } from "../../types.js";
import {
  scaleAt,
  smallCoefficient,
  specialAt,
  type DecimalData,
  type FlatVector,
} from "../../vector/vector.js";

/** Whether every value of the type has a coefficient that a number holds. */
export const fitsNumber = (type: DecimalType): boolean =>
  type.scale !== null && type.precision !== null && type.precision <= 15;

/** The coefficient at the type's scale, or NaN for the only special value such a type has. */
export function decimalNumber(data: DecimalData, slot: number, { scale }: DecimalType): number {
  if (specialAt(data, slot) === 1) return NaN;
  const value = smallCoefficient(data, slot);
  if (scaleAt(data, slot) !== scale || Number.isNaN(value))
    throw new TypeError("A NUMERIC exceeds its precision");
  return value;
}

/** Values of the type over the caller's charged memory. */
export interface DecimalNumbers {
  readonly vector: FlatVector;
  set(slot: number, value: number): void;
}
export function decimalNumbers(
  type: DecimalType,
  values: Float64Array,
  specials: Uint8Array,
): DecimalNumbers {
  const vector: FlatVector = {
    form: "flat",
    type,
    length: values.length,
    validity: null,
    data: {
      layout: "decimal",
      scale: type.scale ?? 0,
      scales: null,
      coefficients: { repr: "safe", values },
      specials,
    },
  };
  return {
    vector,
    set(slot, value) {
      // A NUMERIC with a precision has no infinity.
      specials[slot] = value !== value ? 1 : 0;
      values[slot] = value !== value ? 0 : value;
    },
  };
}
