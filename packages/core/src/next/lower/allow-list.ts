/**
 * CREATE TABLE AS's allow-list (lead's #87 r14 ruling 1). A created column's type follows
 * PostgreSQL's planner and analyser, which fold and relabel in ways next/ does not emulate in
 * general (r10 to r13 each found another family). So next/ claims a type only for listed forms,
 * and refuses every other column whose PostgreSQL type could carry a modifier or a char or varchar
 * name (`mayCarry`), as CTAS_TYPE_NEXT_CANNOT_CREATE. Both marks here are on IR nodes and are set
 * only where a listed form builds its node, so a form nobody listed is refused by construction.
 *
 * - **Listed** (`listed`): next/'s `analysed`, `planned` and `expr.type` of the value are
 *   PostgreSQL's. The list: a table's column; a subquery's, CTE's, view's, VALUES list's, set
 *   operation's, window's or group's column that is listed; an explicit CAST; a constant or a
 *   placeholder `$n` (no modifier; an init plan's value is listed as its subquery's); a call whose function has one result type (its type, no modifier: FuncExpr
 *   and OpExpr have none, folded or not); COALESCE, GREATEST, LEAST, NULLIF, CASE, a set
 *   operation, a scalar subquery and min / max / mode / percentile_disc / lag and the other window
 *   functions over listed values, whose types lower/coerce.ts `pgTypes` and lower/expressions.ts
 *   compute (#87 r8 to r13, against PostgreSQL); an aggregate with one result type.
 * - **Varying** (`varying`): PostgreSQL's planner never folds the value to a constant
 *   (eval_const_expressions, after subquery pull-up), so a WHEN or COALESCE argument of it is
 *   kept as it is. Only a grammar over varying column reads and non-NULL constants qualifies;
 *   anything else (a constant expression, a NULL, `$n`, a pulled-up constant, a call next/ does
 *   not list) is a fold next/ does not follow (`folded`: "unknown").
 */
import { FUNCTIONS } from "../ir/functions.js";
import type { ScalarExpr } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import { isNullLiteral } from "./literals.js";

const LISTED = new WeakSet<ScalarExpr>();
const VARYING = new WeakSet<ScalarExpr>();
/** `varying`, once per node: a nested call asks of every level (linear in its depth, #87 r11). */
const VARIES = new WeakMap<ScalarExpr, boolean>();

/** Registers `expr` as listed when `on` is true; returns it. */
export function list<T extends ScalarExpr>(expr: T, on: boolean | undefined): T {
  if (on === true) LISTED.add(expr);
  return expr;
}

/** Registers a column read (or an outer value's parameter) as varying when `on` is true. */
export function vary<T extends ScalarExpr>(expr: T, on: boolean | undefined): T {
  if (on === true) {
    VARYING.add(expr);
    VARIES.delete(expr);
  }
  return expr;
}

/** A type with a modifier (numeric(p,s), varchar(n), char(n)), or an array of one. */
export function modified(type: PhysicalType): boolean {
  if (type.kind === "array") return modified(type.element);
  if (type.kind === "decimal") return type.precision !== null || type.scale !== null;
  return type.kind === "text" && (type.maxLength !== undefined || type.fixed === true);
}

/**
 * A type whose PostgreSQL counterpart can carry a modifier or a char or varchar name: numeric and
 * the string types (and arrays of them). Other types have none, so no form needs the list.
 */
export function mayCarry(type: PhysicalType): boolean {
  if (type.kind === "array") return mayCarry(type.element);
  return type.kind === "decimal" || type.kind === "text";
}

/** Whether a function has one result type in every overload (none is polymorphic). */
function fixedResult(fn: string): boolean {
  return FUNCTIONS[fn]?.every((overload) => overload.result !== "T") ?? false;
}

/** Whether `expr` is on the allow-list (see the module comment). */
export function listed(expr: ScalarExpr): boolean {
  if (LISTED.has(expr)) return true;
  switch (expr.op) {
    case "literal":
      return !modified(expr.type);
    case "call":
      return fixedResult(expr.fn) && !modified(expr.type);
    case "compare":
    case "distinctFrom":
    case "and":
    case "or":
    case "not":
    case "isNull":
    case "inList":
    case "like":
      return true;
    default:
      return false;
  }
}

/** A constant the planner keeps as it is: not NULL, not boolean (`OR true` folds), under casts. */
function plainConstant(expr: ScalarExpr): boolean {
  let bare = expr;
  while (bare.op === "cast") bare = bare.input;
  return bare.op === "literal" && !isNullLiteral(bare) && bare.type.kind !== "bool";
}

/**
 * Whether PostgreSQL's planner provably never folds `expr` to a constant (see the module comment).
 * A strict call folds over a NULL constant and any call over constants only, so a call qualifies
 * with a varying argument and only varying or plain constant ones; AND / OR fold over a boolean
 * constant, so every argument must vary; COALESCE ends at a constant, so its first must vary; a
 * CASE stays while its WHENs vary.
 */
export function varying(expr: ScalarExpr): boolean {
  const known = VARIES.get(expr);
  if (known !== undefined) return known;
  const result = varies(expr);
  VARIES.set(expr, result);
  return result;
}
function varies(expr: ScalarExpr): boolean {
  const operands = (args: readonly ScalarExpr[]) =>
    args.some(varying) && args.every((arg) => varying(arg) || plainConstant(arg));
  switch (expr.op) {
    case "column":
    case "param":
      // A read of a varying column, or a correlated subquery's outer value (PARAM_EXEC); a `$n`
      // is a constant to CREATE TABLE AS's plan.
      return VARYING.has(expr);
    case "cast":
    case "not":
    case "isNull":
      return varying(expr.op === "cast" ? expr.input : expr.arg);
    case "call":
      return (
        operands(expr.args) &&
        (expr.fn !== "coalesce" || (expr.args[0] !== undefined && varying(expr.args[0])))
      );
    case "compare":
    case "distinctFrom":
      return operands([expr.left, expr.right]);
    case "like":
      return operands([expr.arg, expr.pattern]);
    case "inList":
      return operands([expr.arg, ...expr.list]);
    case "and":
    case "or":
      return expr.args.every(varying);
    case "case":
      return expr.branches.every((branch) => varying(branch.when));
    default:
      return false;
  }
}
