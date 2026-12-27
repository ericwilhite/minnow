/** Expressions that use the shared resumable variable-output evaluation frame. */
import type { PhysicalType } from "../types.js";
import type { ScalarExpr } from "./ir.js";

/**
 * Input kinds whose PostgreSQL output text has a small fixed bound, so `x::text` runs as one
 * synchronous, precharged batch kernel (exec/kernels/text-output.ts) instead of in the
 * resumable frame: at most 11 bytes for an int4, 20 for an int8, 24 for a float8
 * ("-1.7976931348623157e+308"), 36 for a uuid and 15 for a time ("23:59:59.999999").
 */
const BOUNDED_TEXT_KINDS: ReadonlySet<string> = new Set([
  "bool",
  "int32",
  "int64",
  "float32",
  "float64",
  "uuid",
  "time",
]);
/**
 * Whether `type` is a declared `NUMERIC(p, s)` whose PostgreSQL output text fits in
 * `BOUNDED_TEXT_WIDTH` (48 bytes): with `0 <= s <= p <= 38`, finite values take at most
 * `"-0."` + 38 digits = 41 bytes, and specials (`NaN`, `Infinity`, `-Infinity`) at most 9 bytes.
 */
export function isBoundedDecimalText(type: PhysicalType): boolean {
  return (
    type.kind === "decimal" &&
    type.precision !== null &&
    type.precision <= 38 &&
    type.scale !== null &&
    type.scale >= 0 &&
    type.scale <= type.precision
  );
}
/** Whether `x::text` for `type` fits in `BOUNDED_TEXT_WIDTH` and runs as a synchronous batch kernel. */
export function isBoundedTextInput(type: PhysicalType): boolean {
  return BOUNDED_TEXT_KINDS.has(type.kind) || isBoundedDecimalText(type);
}
/** Bytes any row of a bounded cast may take (48 is more than any kind above). */
export const BOUNDED_TEXT_WIDTH = 48;
/** DATE and TIMESTAMP text fits 48 bytes, INTERVAL 128 (exec/kernels/temporal-text.ts). */
const TEMPORAL_TEXT_WIDTH: Readonly<Record<string, number>> = {
  date: 48,
  timestamp: 48,
  interval: 128,
};
/**
 * The most bytes a row of `a || b` may take for a `textcat` to run as a synchronous batch
 * kernel. A batch of 2,048 such rows stays far below the 64 MiB text output limit, so the
 * kernel never refuses a value PostgreSQL would produce.
 */
const BOUNDED_TEXTCAT_BYTES = 8192;

/**
 * The most UTF-8 bytes `expr`, a TEXT expression, can produce for any row, when that bound is
 * known from the plan alone and every part runs synchronously, or null. Known: a TEXT literal,
 * a `varchar(n)`/`char(n)` column (4n), a cast to TEXT of a bounded kind above or of a temporal
 * kind, a `varchar(n)` cast, a TEXT-to-TEXT cast of a bounded input, and `textcat` of two
 * bounded operands.
 */
const boundedTextCache = new WeakMap<ScalarExpr, number | null>();

function boundedTextBytes(expr: ScalarExpr): number | null {
  if (expr.type.kind !== "text") return null;
  const cached = boundedTextCache.get(expr);
  if (cached !== undefined) return cached;
  let result: number | null;
  switch (expr.op) {
    case "literal": {
      const data = expr.value.data;
      result =
        data.layout !== "varlen"
          ? null
          : Math.max(0, (data.offsets[1] ?? 0) - (data.offsets[0] ?? 0));
      break;
    }
    case "column":
      result = expr.type.maxLength === undefined ? null : 4 * expr.type.maxLength;
      break;
    case "cast": {
      if (expr.jsonCanonical) {
        result = null;
      } else if (expr.type.maxLength !== undefined) {
        if (expr.type.fixed === true) {
          result = null;
        } else {
          const input = expr.input.type.kind;
          result =
            input === "text" || isBoundedTextInput(expr.input.type) || input in TEMPORAL_TEXT_WIDTH
              ? 4 * expr.type.maxLength
              : null;
        }
      } else {
        const from = expr.input.type.kind;
        if (isBoundedTextInput(expr.input.type)) result = BOUNDED_TEXT_WIDTH;
        else {
          const temporal = TEMPORAL_TEXT_WIDTH[from];
          result = temporal ?? (from === "text" ? boundedTextBytes(expr.input) : null);
        }
      }
      break;
    }
    case "call": {
      if (expr.fn !== "textcat" || expr.args.length !== 2) {
        result = null;
      } else {
        const [left, right] = expr.args;
        const a = left === undefined ? null : boundedTextBytes(left);
        const b = right === undefined ? null : boundedTextBytes(right);
        result = a === null || b === null ? null : a + b;
      }
      break;
    }
    default:
      result = null;
  }
  boundedTextCache.set(expr, result);
  return result;
}

/** `a || b` over two TEXT operands whose rows are small enough for a synchronous kernel. */
export function boundedTextcat(expr: ScalarExpr): boolean {
  if (expr.op !== "call" || expr.fn !== "textcat") return false;
  const bytes = boundedTextBytes(expr);
  return bytes !== null && bytes <= BOUNDED_TEXTCAT_BYTES;
}

/**
 * JSON functions that run as synchronous batch kernels (exec/kernels/json-inspect.ts and
 * json-edit.ts), not one row at a time in the resumable frame.
 */
const BATCH_JSON_FUNCTIONS: ReadonlySet<string> = new Set([
  "json_typeof",
  "jsonb_typeof",
  "json_array_length",
  "jsonb_array_length",
  "json_extract_path",
  "json_extract_path_text",
  "jsonb_contains",
  "jsonb_exists",
  "jsonb_exists_any",
  "jsonb_exists_all",
  "jsonb_concat",
  "jsonb_delete",
  "jsonb_delete_keys",
  "jsonb_set",
]);

/** Whether `expr` is an unbounded scalar/array output cast that needs the resumable frame. */
function unboundedTextOutputCast(expr: ScalarExpr): boolean {
  if (expr.op !== "cast" || expr.type.kind !== "text") return false;
  const from = expr.input.type;
  if (from.kind === "decimal") return !isBoundedDecimalText(from);
  return from.kind === "array" || from.kind === "bytes";
}

/** Whether any direct child `ScalarExpr` of `expr` (including CASE branches) satisfies `test`. */
export function someChildExpr(expr: ScalarExpr, test: (child: ScalarExpr) => boolean): boolean {
  switch (expr.op) {
    case "column":
    case "literal":
    case "param":
      return false;
    case "cast":
      return test(expr.input);
    case "not":
    case "isNull":
      return test(expr.arg);
    case "compare":
    case "distinctFrom":
      return test(expr.left) || test(expr.right);
    case "like":
      return test(expr.arg) || test(expr.pattern);
    case "and":
    case "or":
    case "call": {
      for (const arg of expr.args) if (test(arg)) return true;
      return false;
    }
    case "inList": {
      if (test(expr.arg)) return true;
      for (const item of expr.list) if (test(item)) return true;
      return false;
    }
    case "case": {
      for (const branch of expr.branches) if (test(branch.when) || test(branch.then)) return true;
      return expr.otherwise !== null && test(expr.otherwise);
    }
  }
}

/** Whether `expr` contains a `jsonb_contains` call that yields cooperatively via `RowExpressionHost`. */
export function slicedJsonInspect(expr: ScalarExpr): boolean {
  if (expr.op === "call" && expr.fn === "jsonb_contains") return true;
  return someChildExpr(expr, slicedJsonInspect);
}

/** Whether `expr` itself (ignoring descendants) requires the resumable JSON/varlen host. */
export function isOwnJsonExpression(expr: ScalarExpr): boolean {
  if (unboundedTextOutputCast(expr)) return true;
  if (expr.op === "cast") {
    if (expr.jsonCanonical) return false;
    if (expr.type.kind === "text" && expr.input.type.kind === "json" && expr.input.type.binary)
      return true;
    if (expr.type.kind === "json" && expr.input.type.kind === "text") return true;
    return false;
  }
  if (expr.op === "case") return expr.type.kind === "json";
  if (expr.op === "call") {
    const fn = expr.fn;
    if (
      (fn === "textcat" || fn === "array_cat" || fn === "array_append" || fn === "array_prepend") &&
      !boundedTextcat(expr)
    )
      return true;
    if (fn === "coalesce" && expr.type.kind === "json") return true;
    if (
      !BATCH_JSON_FUNCTIONS.has(fn) &&
      (fn.startsWith("json_") || fn.startsWith("jsonb_") || fn === "to_json" || fn === "to_jsonb")
    )
      return true;
  }
  return false;
}

/** Such expressions need the owner even when a CASE/COALESCE only relays a JSON column. */
export function jsonExpression(expr: ScalarExpr): boolean {
  return isOwnJsonExpression(expr) || someChildExpr(expr, jsonExpression);
}

/** Binary JSON canonicalization can expand; its frame needs checkpoint/re-admission. */
export function expandingJsonExpression(expr: ScalarExpr): boolean {
  if (unboundedTextOutputCast(expr)) return true;

  if (
    expr.op === "call" &&
    ["textcat", "array_cat", "array_append", "array_prepend"].includes(expr.fn) &&
    !boundedTextcat(expr)
  )
    return true;
  if (expr.op === "cast" && expr.jsonCanonical) return expandingJsonExpression(expr.input);
  if (
    expr.op === "call" &&
    [
      "json_object",
      "json_record",
      "json_record_value",
      "json_build_object",
      "jsonb_build_object",
      "json_build_array",
      "jsonb_build_array",
      "json_array",
      "to_json",
      "to_jsonb",
    ].includes(expr.fn)
  )
    return true;
  if (
    expr.op === "cast" &&
    expr.type.kind === "text" &&
    expr.input.type.kind === "json" &&
    expr.input.type.binary
  )
    return true;
  if (
    expr.op === "cast" &&
    expr.type.kind === "json" &&
    expr.type.binary &&
    (expr.input.type.kind !== "json" || !expr.input.type.binary)
  )
    return true;
  if (
    expr.op === "call" &&
    (expr.fn === "json_get" || expr.fn === "json_get_text") &&
    expr.args[0]?.type.kind === "json" &&
    expr.args[0].type.binary
  )
    return true;
  return someChildExpr(expr, expandingJsonExpression);
}

/** New scalar/array output functions serialize native TEXT before a phase is sealed.
 * Completed native rows need their measured delivery copies, not JSON conversion scratch. */
export function nativeTextExpression(expr: ScalarExpr): boolean {
  if (unboundedTextOutputCast(expr)) return true;
  return someChildExpr(expr, nativeTextExpression);
}
