/**
 * CREATE TABLE AS's allow-list (lead's #87 r14 ruling 1). A created column's type follows
 * PostgreSQL's planner and analyser, which fold and relabel in ways next/ does not emulate in
 * general (r10 to r13 each found another family). So next/ claims a type only for listed forms,
 * and refuses every other column whose PostgreSQL type could carry a modifier or a char or varchar
 * name (`mayCarry`), as CTAS_TYPE_NEXT_CANNOT_CREATE. Both marks here are on IR nodes and are set
 * only where a listed form builds its node, so a form nobody listed is refused by construction.
 *
 * - **Listed** (`listed`): next/'s `analysed`, `planned` and `expr.type` of the value are
 *   PostgreSQL's. Each entry, with the PostgreSQL REL_18_STABLE function that decides its type
 *   (lead's #87 r15 ruling 7):
 *   - a table's column, except a bare `varchar` one next/ stores as text: its attribute's
 *     type and typmod (parse_relation.c `scanNSItemForColumn`, `expandNSItemVars`);
 *   - a JOIN … USING / NATURAL merged column over listed sides: parse_clause.c
 *     `buildMergedJoinVar` (select_common_type, select_common_typmod; FULL as COALESCE);
 *   - a subquery's, CTE's, view's, VALUES list's or group's column that is listed: its target
 *     entry's nodeFuncs.c `exprType` / `exprTypmod` (parse_relation.c `scanNSItemForColumn`,
 *     parse_cte.c `analyzeCTETargetList`, analyze.c `transformValuesClause`);
 *   - a set operation's column over listed inputs: analyze.c `transformSetOperationTree`
 *     (select_common_type, select_common_typmod);
 *   - an explicit CAST: parse_coerce.c `coerce_type` and `coerce_type_typmod`;
 *   - a constant or a placeholder `$n` without a modifier: parse_node.c `make_const`,
 *     parse_param.c `variable_paramref_hook` (typmod -1); an init plan's value as its subquery's
 *     (subselect.c `build_subplan`);
 *   - a call whose function has one result type: parse_func.c `ParseFuncOrColumn` (FuncExpr and
 *     OpExpr have typmod -1, nodeFuncs.c `exprTypmod`), and unary `+`, numeric_uplus;
 *   - COALESCE, GREATEST, LEAST and CASE over listed values: parse_expr.c
 *     `transformCoalesceExpr`, `transformMinMaxExpr`, `transformCaseExpr`,
 *     typed by parse_coerce.c `select_common_type` and nodeFuncs.c `exprTypmod`, then folded by
 *     clauses.c `eval_const_expressions` (lower/coerce.ts `pgTypes`, lower/expressions.ts);
 *   - NULLIF over listed values: parse_expr.c `transformAExprNullIf` and nodeFuncs.c `exprTypmod`
 *     take the type and typmod of its first operand after operator resolution;
 *   - a scalar subquery over a listed value: nodeFuncs.c `exprType`/`exprTypmod` of its SubLink;
 *   - min / max over listed values: parse_func.c `ParseFuncOrColumn` resolves the overload
 *     (e.g. `max(numeric)` in pg_proc.dat); nodeFuncs.c `exprTypmod` returns -1 for an Aggref;
 *   - mode / percentile_disc / lag, lead and the other polymorphic window functions over listed
 *     values: parse_func.c `ParseFuncOrColumn` with parse_coerce.c
 *     `enforce_generic_type_consistency` (anyelement / anycompatible; no modifier);
 *   - an aggregate with one result type: parse_agg.c `transformAggregateCall`, typmod -1;
 *   - a boolean node (comparison, AND / OR / NOT, IS NULL, IN, LIKE): boolean, no modifier;
 *     nodeFuncs.c `exprType` / `exprTypmod` for BoolExpr and NullTest, and parse_oper.c `make_op`
 *     for comparison and pattern operators (`transformAExprIn` builds the IN predicate).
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
  // Each argument is asked once: twice (`some`, then `every`) is 2ⁿ over a nested call without
  // the memo (#87 r14 review P3-2).
  const operands = (args: readonly ScalarExpr[], asked = args.map(varying)) =>
    asked.includes(true) && args.every((arg, index) => asked[index] === true || plainConstant(arg));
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
    case "call": {
      const asked = expr.args.map(varying);
      return operands(expr.args, asked) && (expr.fn !== "coalesce" || asked[0] === true);
    }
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
