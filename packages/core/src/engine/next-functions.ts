/**
 * Functions only next/ implements. Kept apart from `scalarFunctionNames`, whose every member the
 * 0.x executor can evaluate and constant-fold. The parser accepts them only while it compiles for
 * next/, whose lowering checks their arguments (42883).
 */
export const nextFunctions: ReadonlySet<string> = new Set([
  "JSON_TYPEOF",
  "JSONB_TYPEOF",
  "JSON_ARRAY_LENGTH",
  "JSONB_ARRAY_LENGTH",
  "JSONB_SET",
  "CARDINALITY",
  "ARRAY_NDIMS",
  "ARRAY_LENGTH",
  "ARRAY_LOWER",
  "ARRAY_UPPER",
  "ARRAY_POSITION",
]);

/** The JSON operators next/ reads, by spelling: the plan name of each one's call. */
export const jsonOperators: ReadonlyMap<string, NextOperatorName> = new Map([
  ["#>", "MINNOW_JSON_PATH"],
  ["#>>", "MINNOW_JSON_PATH_TEXT"],
  ["@>", "MINNOW_JSONB_CONTAINS"],
  ["<@", "MINNOW_JSONB_CONTAINED"],
  ["?", "MINNOW_JSONB_EXISTS"],
  ["?|", "MINNOW_JSONB_EXISTS_ANY"],
  ["?&", "MINNOW_JSONB_EXISTS_ALL"],
]);

export type NextOperatorName =
  | "MINNOW_JSON_PATH"
  | "MINNOW_JSON_PATH_TEXT"
  | "MINNOW_JSONB_CONTAINS"
  | "MINNOW_JSONB_CONTAINED"
  | "MINNOW_JSONB_EXISTS"
  | "MINNOW_JSONB_EXISTS_ANY"
  | "MINNOW_JSONB_EXISTS_ALL";

const operatorNames: ReadonlySet<string> = new Set(jsonOperators.values());

/** Whether `name` is a next/ operator's call: PostgreSQL names its column `?column?`. */
export function isNextOperator(name: string): boolean {
  return operatorNames.has(name);
}

/** Whether `name` is a next/ function or operator: one row in, one value out, no state. */
export function isNextFunction(name: string): boolean {
  return nextFunctions.has(name) || operatorNames.has(name);
}
