/**
 * The JSON operators (engine/json-operators.ts) and functions, typed as PostgreSQL
 * types them: an operand of unknown type takes the type the operator's other operand asks for.
 */
import type { PhysicalType } from "../types.js";
import {
  ambiguousCall,
  canImplicitlyCast,
  coerce,
  noSuchCall,
  type Callee,
  type ParameterTypes,
  type Typed,
} from "./coerce.js";
import { unsupported } from "./errors.js";
import { boolLiteral } from "./literals.js";

const JSON: PhysicalType = { kind: "json", binary: false };
const JSONB: PhysicalType = { kind: "json", binary: true };
const TEXT: PhysicalType = { kind: "text" };
const TEXT_ARRAY: PhysicalType = { kind: "array", element: TEXT };
const BOOL: PhysicalType = { kind: "bool" };

export type Call = (fn: string, args: readonly Typed[], nullable?: boolean) => Typed;

/** `args` as a function of `types` takes them, or 42883. */
function as(
  callee: Callee,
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
    throw noSuchCall(callee, args, parameters);
  return args.map((arg, i) => coerce(arg, types[i] ?? TEXT, "implicit", parameters));
}

const isDocument = (value: Typed, binary: boolean): boolean =>
  value.pending === undefined &&
  value.expr.type.kind === "json" &&
  value.expr.type.binary === binary;

const isArray = (value: Typed): boolean =>
  value.pending === undefined && value.expr.type.kind === "array";

const isTextArray = (value: Typed): boolean =>
  value.expr.type.kind === "array" && value.expr.type.element.kind === "text";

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
    const callee: Callee = { kind: "function", name: "jsonb_set" };
    const types = [JSONB, TEXT_ARRAY, JSONB, BOOL];
    // create_if_missing is true unless the call says otherwise.
    const three = args.length === 3;
    const given = as(callee, args, three ? types.slice(0, 3) : types, parameters);
    return call(
      "jsonb_set",
      three ? [...given, { expr: boolLiteral(true), nullable: false, big: false }] : given,
    );
  }
  const [symbol, fn] = operator;
  const callee: Callee = { kind: "operator", name: symbol };
  const [left, right] = args;
  if (left === undefined || right === undefined) throw noSuchCall(callee, args, parameters);
  if (fn === "jsonb_contains") {
    if (isArray(left) || isArray(right)) throw unsupported("function", `${symbol} over arrays`);
    // A range contains a value of any type, and an operand of no type could be one of many ranges.
    const [holder, held] = symbol === "@>" ? [left, right] : [right, left];
    if (holder.pending !== undefined && !isDocument(held, true))
      throw ambiguousCall(callee, args, parameters);
    const [a, b] = as(callee, [left, right], [JSONB, JSONB], parameters);
    if (a === undefined || b === undefined) throw noSuchCall(callee, args, parameters);
    return call(fn, symbol === "@>" ? [a, b] : [b, a]);
  }
  if (fn === "jsonb_exists") return call(fn, as(callee, args, [JSONB, TEXT], parameters));
  if (fn.startsWith("jsonb_exists"))
    return call(fn, as(callee, args, [JSONB, TEXT_ARRAY], parameters));
  // `#>` and `#>>` read either document type; an unknown one could be both.
  if (left.pending !== undefined && (right.pending !== undefined || isTextArray(right)))
    throw ambiguousCall(callee, args, parameters);
  const document = isDocument(left, false) ? JSON : JSONB;
  return call(fn, as(callee, args, [document, TEXT_ARRAY], parameters), true);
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
  return call(
    "jsonb_concat",
    as({ kind: "operator", name: "||" }, [left, right], [JSONB, JSONB], parameters),
  );
}

/** `document - key`, `- position` or `- keys` over JSONB, else undefined. */
export function lowerJsonbDelete(
  left: Typed,
  right: Typed,
  parameters: ParameterTypes,
  call: Call,
): Typed | undefined {
  if (!isDocument(left, true)) return undefined;
  const callee: Callee = { kind: "operator", name: "-" };
  if (isArray(right))
    return call("jsonb_delete_keys", as(callee, [left, right], [JSONB, TEXT_ARRAY], parameters));
  const position = right.pending === undefined && right.expr.type.kind === "int32";
  return call(
    "jsonb_delete",
    as(callee, [left, right], [JSONB, position ? { kind: "int32", bits: 32 } : TEXT], parameters),
  );
}
