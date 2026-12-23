/**
 * The JSON operators and functions only next/ has (engine/next-functions.ts), typed as PostgreSQL
 * types them: an operand of unknown type takes the type the operator's other operand asks for.
 */
import type { PhysicalType } from "../types.js";
import { canImplicitlyCast, coerce, nameOf, type ParameterTypes, type Typed } from "./coerce.js";
import { PlanningError, unsupported } from "./errors.js";
import { boolLiteral } from "./literals.js";

const JSON: PhysicalType = { kind: "json", binary: false };
const JSONB: PhysicalType = { kind: "json", binary: true };
const TEXT: PhysicalType = { kind: "text" };
const TEXT_ARRAY: PhysicalType = { kind: "array", element: TEXT };
const BOOL: PhysicalType = { kind: "bool" };

export type Call = (fn: string, args: readonly Typed[], nullable?: boolean) => Typed;

/** `args` as a function of `types` takes them, or 42883. */
function as(
  what: string,
  args: readonly Typed[],
  types: readonly PhysicalType[],
  parameters: ParameterTypes,
): Typed[] {
  if (
    args.length !== types.length ||
    args.some((arg, i) => {
      const type = types[i];
      if (arg.pending !== undefined || type === undefined) return false;
      const given = arg.expr.type;
      // PostgreSQL converts json to jsonb (and back) only by an explicit or assignment cast.
      if (given.kind === "json" && type.kind === "json") return given.binary !== type.binary;
      return !canImplicitlyCast(given, type);
    })
  )
    throw new PlanningError(`${what}: ${args.map(nameOf).join(", ")}`, "42883");
  return args.map((arg, i) => coerce(arg, types[i] ?? TEXT, "implicit", parameters));
}

const isDocument = (value: Typed, binary: boolean): boolean =>
  value.pending === undefined &&
  value.expr.type.kind === "json" &&
  value.expr.type.binary === binary;

const isArray = (value: Typed): boolean =>
  value.pending === undefined && value.expr.type.kind === "array";

const OPERATORS: Readonly<Record<string, readonly [symbol: string, fn: string]>> = {
  MINNOW_JSON_PATH: ["#>", "json_extract_path"],
  MINNOW_JSON_PATH_TEXT: ["#>>", "json_extract_path_text"],
  MINNOW_JSONB_CONTAINS: ["@>", "jsonb_contains"],
  MINNOW_JSONB_CONTAINED: ["<@", "jsonb_contains"],
  MINNOW_JSONB_EXISTS: ["?", "jsonb_exists"],
  MINNOW_JSONB_EXISTS_ANY: ["?|", "jsonb_exists_any"],
  MINNOW_JSONB_EXISTS_ALL: ["?&", "jsonb_exists_all"],
};

/** A front-end call of `name`, or undefined when it is not one of these. */
export function lowerDocumentCall(
  name: string,
  args: readonly Typed[],
  parameters: ParameterTypes,
  call: Call,
): Typed | undefined {
  const operator = OPERATORS[name];
  if (operator === undefined) {
    if (name !== "JSONB_SET") return undefined;
    const four: readonly Typed[] =
      args.length === 3
        ? [...args, { expr: boolLiteral(true), nullable: false, big: false }]
        : args;
    return call(
      "jsonb_set",
      as("function does not exist: jsonb_set", four, [JSONB, TEXT_ARRAY, JSONB, BOOL], parameters),
    );
  }
  const [symbol, fn] = operator;
  const what = `operator does not exist (${symbol})`;
  const [left, right] = args;
  if (left === undefined || right === undefined) throw new PlanningError(what, "42883");
  if (fn === "jsonb_contains") {
    if (isArray(left) || isArray(right)) throw unsupported("function", `${symbol} over arrays`);
    if (left.pending !== undefined && right.pending !== undefined)
      throw new PlanningError(`operator is not unique: unknown ${symbol} unknown`, "42725");
    const [a, b] = as(what, [left, right], [JSONB, JSONB], parameters);
    if (a === undefined || b === undefined) throw new PlanningError(what, "42883");
    return call(fn, symbol === "@>" ? [a, b] : [b, a]);
  }
  if (fn === "jsonb_exists") return call(fn, as(what, args, [JSONB, TEXT], parameters));
  if (fn.startsWith("jsonb_exists"))
    return call(fn, as(what, args, [JSONB, TEXT_ARRAY], parameters));
  // `#>` and `#>>` read either document type; an unknown one could be both.
  if (left.pending !== undefined)
    throw new PlanningError(`operator is not unique: unknown ${symbol} ${nameOf(right)}`, "42725");
  const document = isDocument(left, false) ? JSON : JSONB;
  return call(fn, as(what, args, [document, TEXT_ARRAY], parameters), true);
}

/** `left || right` where one side is JSONB and the other JSONB or unknown, else undefined. */
export function lowerJsonbConcat(
  left: Typed,
  right: Typed,
  parameters: ParameterTypes,
  call: Call,
): Typed | undefined {
  if (
    !(isDocument(left, true) && (isDocument(right, true) || right.pending !== undefined)) &&
    !(isDocument(right, true) && left.pending !== undefined)
  )
    return undefined;
  return call("jsonb_concat", as("||", [left, right], [JSONB, JSONB], parameters));
}

/** `document - key`, `- position` or `- keys` over JSONB, else undefined. */
export function lowerJsonbDelete(
  left: Typed,
  right: Typed,
  parameters: ParameterTypes,
  call: Call,
): Typed | undefined {
  if (!isDocument(left, true)) return undefined;
  const what = "operator does not exist (-)";
  if (isArray(right))
    return call("jsonb_delete_keys", as(what, [left, right], [JSONB, TEXT_ARRAY], parameters));
  const position = right.pending === undefined && right.expr.type.kind === "int32";
  return call(
    "jsonb_delete",
    as(what, [left, right], [JSONB, position ? { kind: "int32", bits: 32 } : TEXT], parameters),
  );
}
