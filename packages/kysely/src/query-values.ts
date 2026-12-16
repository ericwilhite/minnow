import type { Param } from "@minnowdb/core";
import { copyDate } from "./date-value.js";

function validateParam(value: unknown, index: number, depth = 0): Param {
  if (
    value === null ||
    typeof value === "boolean" ||
    typeof value === "number" ||
    typeof value === "bigint" ||
    typeof value === "string"
  ) {
    return value;
  }
  if (value instanceof Date) return copyDate(value);
  if (value instanceof Uint8Array) return new Uint8Array(value);
  if (Array.isArray(value)) {
    if (depth >= 8) {
      throw new TypeError(`Kysely parameter ${String(index + 1)} exceeds maximum array nesting`);
    }
    return value.map((member) => validateParam(member, index, depth + 1));
  }
  throw new TypeError(
    `Kysely parameter ${String(index + 1)} has unsupported type ${typeof value}; ` +
      "Minnow accepts boolean, number, bigint, string, Uint8Array, Date, null, or arrays of those",
  );
}

/**
 * Validates and snapshots Kysely's unknown parameter array at the adapter boundary for Minnow 1.0.
 */
export function kyselyQueryValues(parameters: readonly unknown[]): Param[] {
  const values: Param[] = [];
  for (let index = 0; index < parameters.length; index += 1) {
    values.push(validateParam(parameters[index], index));
  }
  return values;
}
