/** Which expressions raise an error for some value of the columns they read. */
import { KEEP_ERROR, KEEP_VALUE } from "../ir/functions.js";
import type { ScalarExpr } from "../ir/ir.js";
import { operandsOf } from "../ir/operands.js";
import type { PhysicalType } from "../types.js";
import { isPureNonVolatileExpr } from "./aggregate-pushdown.js";

/** Functions that raise for no value of their arguments. */
const SAFE_FUNCTIONS: ReadonlySet<string> = new Set([
  "coalesce",
  "nullif",
  "greatest",
  "least",
  "lower",
  "upper",
  "length",
  "octet_length",
  "btrim",
  "ltrim",
  "rtrim",
  "strpos",
  "starts_with",
  "reverse",
  "concat",
  KEEP_VALUE,
  KEEP_ERROR,
]);

/** They raise for a field that the type does not have, so for no value once the field is written. */
const FIELD_FUNCTIONS: ReadonlySet<string> = new Set(["extract", "date_part"]);
const writtenField = ({ args }: Extract<ScalarExpr, { op: "call" }>) => args[0]?.op === "literal";

/** Whether a cast raises for no value. */
function safeCast(from: PhysicalType, to: PhysicalType): boolean {
  if (to.kind === "text" || (from.kind === to.kind && from.kind === "bool")) return true;
  const integer = from.kind === "int32" || from.kind === "int64";
  if (to.kind === "float64") return integer || from.kind === "float32" || from.kind === "float64";
  if (to.kind === "decimal") return integer && to.precision === null;
  if (to.kind === "int64") return integer;
  return to.kind === "int32" && from.kind === "int32" && from.bits <= to.bits;
}

/** The end of a LIKE pattern cannot be an escape without its character. */
const safePattern = (pattern: ScalarExpr): boolean =>
  pattern.op === "literal" &&
  pattern.value.data.layout === "varlen" &&
  pattern.value.data.bytes[(pattern.value.data.offsets[1] ?? 0) - 1] !== 0x5c;

/** Whether some value of the columns makes `expr` raise, as far as its shape tells. */
export function canRaise(expr: ScalarExpr): boolean {
  const raises =
    expr.op === "call"
      ? !SAFE_FUNCTIONS.has(expr.fn) && !(FIELD_FUNCTIONS.has(expr.fn) && writtenField(expr))
      : expr.op === "cast"
        ? !safeCast(expr.input.type, expr.type)
        : expr.op === "like" && !(expr.escape === null && safePattern(expr.pattern));
  return raises || operandsOf(expr).some(canRaise);
}

const NO_SLOTS: ReadonlySet<number> = new Set();
/** Whether `expr` calls a volatile function, or a sequence's. */
export const isVolatile = (expr: ScalarExpr): boolean => !isPureNonVolatileExpr(expr, NO_SLOTS);
