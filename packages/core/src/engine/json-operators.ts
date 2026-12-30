/** PostgreSQL's JSON operators, by spelling: the plan name of each one's call. */
export const jsonOperators: ReadonlyMap<string, JsonOperatorName> = new Map([
  ["#>", "MINNOW_JSON_PATH"],
  ["#>>", "MINNOW_JSON_PATH_TEXT"],
  ["@>", "MINNOW_JSONB_CONTAINS"],
  ["<@", "MINNOW_JSONB_CONTAINED"],
  ["?", "MINNOW_JSONB_EXISTS"],
  ["?|", "MINNOW_JSONB_EXISTS_ANY"],
  ["?&", "MINNOW_JSONB_EXISTS_ALL"],
]);

type JsonOperatorName =
  | "MINNOW_JSON_PATH"
  | "MINNOW_JSON_PATH_TEXT"
  | "MINNOW_JSONB_CONTAINS"
  | "MINNOW_JSONB_CONTAINED"
  | "MINNOW_JSONB_EXISTS"
  | "MINNOW_JSONB_EXISTS_ANY"
  | "MINNOW_JSONB_EXISTS_ALL";

const operatorNames: ReadonlySet<string> = new Set(jsonOperators.values());

/** Whether `name` is an operator's call: PostgreSQL names its column `?column?`. */
export function isJsonOperatorCall(name: string): boolean {
  return operatorNames.has(name);
}
