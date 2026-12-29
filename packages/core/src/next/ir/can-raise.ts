/** Which IR scalar expressions can raise an error or depend on volatile state. */
import { KEEP_ERROR, KEEP_VALUE, VOLATILE_OR_SEQUENCE_FUNCTIONS } from "./functions.js";
import type { ScalarExpr } from "./ir.js";
import { operandsOf } from "./operands.js";
import { resolveTemporalExtractField } from "./temporal-fields.js";
import type { PhysicalType } from "../types.js";
import { decodeUtf8 } from "../vector/varlen.js";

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

/** They raise on unknown/unsupported units, or on infinite INTERVALs; safe only for valid date/time/timestamp fields. */
const FIELD_FUNCTIONS: ReadonlySet<string> = new Set(["extract", "date_part"]);

const ARRAY_CMP_OPS: ReadonlySet<string> = new Set(["=", "<>", "<", "<=", ">", ">="]);

export function isPureNonVolatileExpr(expr: ScalarExpr, initSlots: ReadonlySet<number>): boolean {
  switch (expr.op) {
    case "column":
    case "literal":
      return true;
    case "param":
      return !initSlots.has(expr.slot);
    case "cast":
      return isPureNonVolatileExpr(expr.input, initSlots);
    case "not":
    case "isNull":
      return isPureNonVolatileExpr(expr.arg, initSlots);
    case "compare":
    case "distinctFrom":
      return (
        isPureNonVolatileExpr(expr.left, initSlots) && isPureNonVolatileExpr(expr.right, initSlots)
      );
    case "like":
      return (
        isPureNonVolatileExpr(expr.arg, initSlots) && isPureNonVolatileExpr(expr.pattern, initSlots)
      );
    case "and":
    case "or":
      return expr.args.every((arg) => isPureNonVolatileExpr(arg, initSlots));
    case "call":
      return (
        !VOLATILE_OR_SEQUENCE_FUNCTIONS.has(expr.fn) &&
        expr.args.every((arg) => isPureNonVolatileExpr(arg, initSlots))
      );
    case "case":
      return (
        expr.branches.every(
          (b) =>
            isPureNonVolatileExpr(b.when, initSlots) && isPureNonVolatileExpr(b.then, initSlots),
        ) &&
        (expr.otherwise === null || isPureNonVolatileExpr(expr.otherwise, initSlots))
      );
    case "inList":
      return (
        isPureNonVolatileExpr(expr.arg, initSlots) &&
        expr.list.every((item) => isPureNonVolatileExpr(item, initSlots))
      );
  }
}

function literalIsNull(lit: Extract<ScalarExpr, { op: "literal" }>): boolean {
  return lit.value.validity !== null && ((lit.value.validity[0] ?? 0) & 1) === 0;
}

function safeFieldCall({ args }: Extract<ScalarExpr, { op: "call" }>): boolean {
  const unit = args[0];
  const target = args[1];
  if (unit?.op !== "literal" || target === undefined) return false;
  if (
    target.type.kind !== "date" &&
    target.type.kind !== "time" &&
    target.type.kind !== "timestamp"
  )
    return false;
  if (literalIsNull(unit)) return true;
  if (unit.value.data.layout !== "varlen") return false;
  const start = unit.value.data.offsets[0] ?? 0;
  const end = unit.value.data.offsets[1] ?? 0;
  return resolveTemporalExtractField(unit.value.data.bytes, start, end, target.type).ok;
}

function safeArrayQuantified({ args }: Extract<ScalarExpr, { op: "call" }>): boolean {
  const cmp = args[2];
  if (args.length < 3 || args.length > 4 || cmp?.op !== "literal") return false;
  if (literalIsNull(cmp)) return true;
  if (cmp.value.data.layout !== "varlen") return false;
  const cmpText = decodeUtf8(cmp.value.data, 0);
  if (!ARRAY_CMP_OPS.has(cmpText)) return false;
  const collation = args[3];
  if (collation === undefined) return true;
  if (collation.op !== "literal" || literalIsNull(collation)) return false;
  if (collation.value.data.layout !== "varlen") return false;
  const colText = decodeUtf8(collation.value.data, 0);
  return colText === "C" || colText === "default";
}

/** Whether a cast raises for no value. */
function safeCast(from: PhysicalType, to: PhysicalType, assignment: boolean): boolean {
  if (to.kind === "text") return !assignment || to.maxLength === undefined;
  if (from.kind === to.kind && from.kind === "bool") return true;
  const integer = from.kind === "int32" || from.kind === "int64";
  if (to.kind === "float64") return integer || from.kind === "float32" || from.kind === "float64";
  if (to.kind === "decimal") return integer && to.precision === null;
  if (to.kind === "int64") return integer;
  return to.kind === "int32" && from.kind === "int32" && from.bits <= to.bits;
}

/** The end of a LIKE/ILIKE pattern cannot be an escape without its character. */
const safePattern = (pattern: ScalarExpr): boolean =>
  pattern.op === "literal" &&
  (literalIsNull(pattern) ||
    (pattern.value.data.layout === "varlen" &&
      pattern.value.data.bytes[(pattern.value.data.offsets[1] ?? 0) - 1] !== 0x5c));

/** Whether `expr`'s own root operation can raise on valid physical operand values. Fails closed. */
export function canRaiseShallow(expr: ScalarExpr): boolean {
  switch (expr.op) {
    case "column":
    case "literal":
    case "param":
    case "compare":
    case "distinctFrom":
    case "and":
    case "or":
    case "not":
    case "isNull":
    case "case":
    case "inList":
      return false;
    case "call":
      return (
        !SAFE_FUNCTIONS.has(expr.fn) &&
        !(FIELD_FUNCTIONS.has(expr.fn) && safeFieldCall(expr)) &&
        !((expr.fn === "array_any" || expr.fn === "array_all") && safeArrayQuantified(expr))
      );
    case "cast":
      return !safeCast(expr.input.type, expr.type, expr.assignment === true);
    case "like":
      return expr.mode === "similar" || expr.escape !== null || !safePattern(expr.pattern);
    default: {
      const _exhaustive: never = expr;
      void _exhaustive;
      return true;
    }
  }
}

/** Whether some value of the columns makes `expr` raise, as far as its shape tells. */
export function canRaise(expr: ScalarExpr): boolean {
  return canRaiseShallow(expr) || operandsOf(expr).some(canRaise);
}

function hasColumn(expr: ScalarExpr): boolean {
  return expr.op === "column" || operandsOf(expr).some(hasColumn);
}

/**
 * Checks whether `expr` can be safely evaluated under Top-N scan pruning once any column-free,
 * non-volatile subexpressions that might raise (e.g. `CAST('2020-01-02' AS timestamp)`,
 * `CURRENT_DATE`, `now() - INTERVAL '30 years'`, `$1::date`) have been probed before the scan.
 * Appends those column-free subexpressions to `probes` and returns `true`, or returns `false` if
 * any volatile expression or row-dependent raising operation is present.
 */
export function collectTopNConstProbes(
  expr: ScalarExpr,
  initSlots: ReadonlySet<number>,
  probes: ScalarExpr[],
): boolean {
  if (!isPureNonVolatileExpr(expr, initSlots)) return false;
  const walk = (node: ScalarExpr): boolean => {
    if (!canRaise(node)) return true;
    if (!hasColumn(node)) {
      probes.push(node);
      return true;
    }
    if (canRaiseShallow(node)) return false;
    return operandsOf(node).every(walk);
  };
  return walk(expr);
}

const NO_SLOTS: ReadonlySet<number> = new Set();
/** Whether `expr` calls a volatile function, or a sequence's. */
export const isVolatile = (expr: ScalarExpr): boolean => !isPureNonVolatileExpr(expr, NO_SLOTS);
