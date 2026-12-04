import {
  jsonCallSource,
  mergedSides,
  rewriteSource,
  unaryPlusSource,
  rowFieldSource,
  rowObjectSource,
  type Merged,
  type RewriteForm,
} from "../../engine/json-call-sources.js";
import { isDatePart } from "../../engine/date-part-sources.js";
import { identifierSource } from "../../engine/identifier-sources.js";
/**
 * Front-end expressions (plan/model.ts `Expression`, `Predicate`) to typed IR scalar
 * expressions. Names resolve through a `Scope`; types follow PostgreSQL (lower/coerce.ts).
 */
import type { CatalogView } from "../access/catalog.js";
import { NON_STRICT_FUNCTIONS, VOLATILE_FUNCTIONS, sqlTypeOf } from "../ir/functions.js";
import type { Collation, ScalarExpr } from "../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import type { CompiledQuery, Expression, PredicateOperator } from "../../plan/model.js";
import { isAggregateCall } from "../../engine/query.js";
import { intervalArithmeticSource } from "../../engine/interval-arithmetic-sources.js";
import {
  intervalDomainParts,
  intervalDomainValue,
  externalSqlDomainValue,
} from "../../engine/sql-domains.js";
import { timestampLiteralSources } from "../../date-value.js";
import { parseDate, timestampFromDate } from "../temporal.js";
import { parseTimestampLiteral } from "./timestamp-literals.js";
import {
  baseType,
  isChar,
  coerce,
  commonType,
  comparisonType,
  listCommonType,
  nameOf,
  operandName,
  listedAll,
  pgTypes,
  pgTypesOf,
  plannedOf,
  resolveFunction,
  samePlanned,
  settle,
  type ParameterTypes,
  type PgTypes,
  type Typed,
  arrayElementType,
  typedAs,
} from "./coerce.js";
import { list, listed, modified, vary, varying } from "./allow-list.js";
import { PlanningError, unsupported } from "./errors.js";
import {
  boolLiteral,
  dateLiteral,
  decimalLiteral,
  integerLiteral,
  integerLiteralValue,
  intervalLiteral,
  isNullLiteral as isNullConstant,
  parseDecimalText,
  textLiteral,
  timestampLiteral,
} from "./literals.js";

/** A subquery an expression needs (scalar, EXISTS, or `test cmp ANY|ALL (subquery)`). */
export type SubqueryRequest =
  | { readonly kind: "scalar"; readonly block: CompiledQuery }
  | { readonly kind: "exists"; readonly block: CompiledQuery }
  | {
      readonly kind: "quantified";
      readonly block: CompiledQuery;
      readonly test: Collated;
      readonly cmp: "=" | "<>" | "<" | "<=" | ">" | ">=";
      readonly quantifier: "any" | "all";
      /** The operator PostgreSQL's 42883 names: NOT IN (subquery) is NOT (x = ANY (subquery)). */
      readonly named?: "=";
    };

/** How names (and, in a grouped block, whole expressions) resolve. */
export interface Scope {
  columnParts?(parts: readonly string[]): Typed | undefined;
  /** A column reference as the front end writes it (`a`, `t.a`), or undefined if unknown. */
  column(reference: string): Typed | undefined;
  /** FTS document expansion / snapshot-corpus registration, owned by lower/fts.ts. */
  fts?(expression: Extract<Expression, { kind: "fts" }>, scope: Scope): Typed;
  /** Presence of a whole row, distinct from an actual row whose fields are all NULL. */
  rowPresence?(qualifier: string): Typed;
  /** Whether `qualifier`'s whole row has a named composite type (a table or view entry). */
  namedRow?(qualifier: string): boolean;
  /** Exact source identity and declaration ordinal, independent of printed dotted names. */
  rowField?(qualifier: string, ordinal: number): Typed | undefined;
  /**
   * Whether `qualifier` names a FROM entry here or in an enclosing query, so an unknown `t.a`
   * is "missing FROM-clause entry" (42P01) rather than an unknown column. Absent: cannot tell.
   */
  knowsQualifier?(qualifier: string): boolean;
  /**
   * A whole expression this scope already computes: a GROUP BY key or an aggregate of a grouped
   * block. Tried before the expression is lowered structurally.
   */
  match?(expression: Expression): Typed | undefined;
  /**
   * A subquery over this scope's rows: a FROM clause attaches it as `apply` (lower/from.ts) and
   * returns the attached column. Absent: the plan builder's `ExpressionState.subquery` decides.
   */
  subquery?(request: SubqueryRequest, scope: Scope): Typed;
}

/** State shared by every expression of one statement. */
export interface ExpressionState {
  readonly parameters: ParameterTypes;
  readonly catalog: CatalogView;
  /** The statement clock's slot (allocated on first use). */
  clock(): number;
  volatile: boolean;
  /** Stable explicit casts are legal in queries/defaults but not stored generation. */
  stable?: boolean;
  sequences: boolean;
  /**
   * Subqueries in scopes that cannot attach one (HAVING, grouped select lists, DML
   * expressions): uncorrelated ones become init plans; anything else is refused.
   */
  subquery?(request: SubqueryRequest, scope: Scope): Typed;
}

function requestSubquery(request: SubqueryRequest, scope: Scope, state: ExpressionState): Typed {
  if (scope.subquery !== undefined) return scope.subquery(request, scope);
  if (state.subquery !== undefined) return state.subquery(request, scope);
  throw unsupported("subquery", "a subquery here");
}

const QUANTIFIED: Readonly<
  Record<
    string,
    { cmp: "=" | "<>" | "<" | "<=" | ">" | ">="; quantifier: "any" | "all"; named?: "=" }
  >
> = {
  IN: { cmp: "=", quantifier: "any" },
  "NOT IN": { cmp: "<>", quantifier: "all", named: "=" },
  "= ANY": { cmp: "=", quantifier: "any" },
  "!= ANY": { cmp: "<>", quantifier: "any" },
  "<> ANY": { cmp: "<>", quantifier: "any" },
  "< ANY": { cmp: "<", quantifier: "any" },
  "<= ANY": { cmp: "<=", quantifier: "any" },
  "> ANY": { cmp: ">", quantifier: "any" },
  ">= ANY": { cmp: ">=", quantifier: "any" },
  "= ALL": { cmp: "=", quantifier: "all" },
  "!= ALL": { cmp: "<>", quantifier: "all" },
  "<> ALL": { cmp: "<>", quantifier: "all" },
  "< ALL": { cmp: "<", quantifier: "all" },
  "<= ALL": { cmp: "<=", quantifier: "all" },
  "> ALL": { cmp: ">", quantifier: "all" },
  ">= ALL": { cmp: ">=", quantifier: "all" },
};

/** A typed value with the explicit collation a `COLLATE` gave it (C8). */
export type Collated = Typed & { readonly collation?: string };

const BOOL: PhysicalType = { kind: "bool" };
const CHAR: PhysicalType = { kind: "text", fixed: true };
const TIMESTAMPTZ: PhysicalType = { kind: "timestamp", zoned: true };

/** Front-end scalar function → IR function (ir/functions.ts). */
const FUNCTION_NAMES: Readonly<Record<string, string>> = {
  ABS: "abs",
  ROUND: "round",
  TRUNC: "trunc",
  CEIL: "ceil",
  FLOOR: "floor",
  SIGN: "sign",
  SQRT: "sqrt",
  EXP: "exp",
  LN: "ln",
  POWER: "power",
  MOD: "mod",
  UPPER: "upper",
  LOWER: "lower",
  LENGTH: "length",
  OCTET_LENGTH: "octet_length",
  SUBSTR: "substr",
  TRIM: "btrim",
  BTRIM: "btrim",
  LTRIM: "ltrim",
  RTRIM: "rtrim",
  REPLACE: "replace",
  STRPOS: "strpos",
  LEFT: "left",
  RIGHT: "right",
  STARTS_WITH: "starts_with",
  COALESCE: "coalesce",
  NULLIF: "nullif",
  GREATEST: "greatest",
  LEAST: "least",
  DATE_TRUNC: "date_trunc",
  EXTRACT: "extract",
  RANDOM: "random",
  GEN_RANDOM_UUID: "gen_random_uuid",
};

const BINARY_FUNCTIONS: Readonly<Record<string, string>> = {
  "+": "add",
  "-": "sub",
  "*": "mul",
  "/": "div",
  "%": "mod",
};

/** The type a CAST target literal names (`"number-integer"` + `declaredTypeName`, …). */
export function castTargetType(
  target: Expression,
  catalog?: import("../access/catalog.js").CatalogView,
): PhysicalType {
  if (target.kind !== "literal" || typeof target.value !== "string")
    throw new PlanningError("Malformed CAST target", "42601");
  const value = target.value;
  if (value.startsWith("enum:")) {
    const name = value.slice(5),
      named = catalog?.typeByName(name);
    if (named === undefined) throw new PlanningError(`type "${name}" does not exist`, "42704");
    return { kind: "enum", name: named.name, labels: named.labels };
  }
  switch (value) {
    case "number-integer":
      return target.declaredTypeName === "smallint"
        ? { kind: "int32", bits: 16 }
        : target.declaredTypeName === "integer"
          ? { kind: "int32", bits: 32 }
          : { kind: "int64" };
    case "number":
      return target.declaredTypeName === "real" ? { kind: "float32" } : { kind: "float64" };
    case "string": {
      const width = target.declaredLength;
      if (width === undefined) return { kind: "text" };
      return width.fixed
        ? { kind: "text", maxLength: width.length, fixed: true }
        : { kind: "text", maxLength: width.length };
    }
    case "boolean":
      return BOOL;
    case "datetime":
      return { kind: "timestamp", zoned: target.timestamp !== true };
    case "json":
      return { kind: "json", binary: false };
    case "jsonb":
      return { kind: "json", binary: true };
    case "uuid":
      return { kind: "uuid" };
    case "date":
      return { kind: "date" };
    case "time":
      return { kind: "time" };
    case "interval":
      return { kind: "interval" };
  }
  const numeric = /^numeric:(\d*):(\d*)$/u.exec(value);
  if (numeric !== null) {
    const [, precision = "", scale = ""] = numeric;
    return {
      kind: "decimal",
      precision: precision === "" ? null : Number(precision),
      scale: scale === "" ? null : Number(scale),
    };
  }
  throw unsupported("columnType", `CAST to ${value}`);
}

/** The literal of a front-end numeric constant: int4, int8 or numeric by magnitude. */
function numberLiteral(value: number, exactText: string | undefined, decimal: boolean): Typed {
  const text = exactText ?? String(value);
  // An integer spelling is int4, int8 or numeric by magnitude (PostgreSQL), whatever the front
  // end's `decimal` flag says: there it marks digits beyond 2^53, not a fraction.
  const integerSpelling =
    exactText === undefined
      ? !decimal && Number.isInteger(value) && /^[+-]?\d+$/u.test(text)
      : /^[+-]?\d+$/u.test(exactText);
  if (integerSpelling) {
    const whole = BigInt(text);
    const expr =
      integerLiteral(whole, { kind: "int32", bits: 32 }) ??
      integerLiteral(whole, { kind: "int64" });
    if (expr !== null) return { expr, nullable: false, big: false };
  }
  const parsed = parseDecimalText(text);
  if (parsed === null) throw new PlanningError(`invalid numeric constant ${text}`, "22P02");
  return { expr: decimalLiteral(parsed.coefficient, parsed.scale), nullable: false, big: false };
}

/** The parser represents unary minus as -1 * operand. Recover a numeric spelling before
 * choosing its type: -2147483648 is int4, whereas (-1) * 2147483648 is int8.
 * An explicit arithmetic -1 has its own prefix node, so is not this parser-owned left leaf.
 */
function signedNumberLiteral(expression: Expression): Typed | null {
  let operand = expression,
    negative = false,
    prefix = false;
  while (
    operand.kind === "binary" &&
    operand.operator === "*" &&
    operand.left.kind === "literal" &&
    operand.left.value === -1 &&
    operand.left.decimal !== true &&
    operand.left.exactText === undefined &&
    operand.left.internalSqlValue !== true
  ) {
    prefix = true;
    negative = !negative;
    operand = operand.right;
  }
  if (!prefix || operand.kind !== "literal") return null;
  const sign = (text: string): string =>
    !negative
      ? text
      : text.startsWith("-")
        ? text.slice(1)
        : `-${text.startsWith("+") ? text.slice(1) : text}`;
  if (typeof operand.value === "number")
    return numberLiteral(
      negative ? -operand.value : operand.value,
      operand.exactText === undefined ? undefined : sign(operand.exactText),
      operand.decimal === true,
    );
  if (operand.internalSqlValue === true && operand.sqlDomain?.kind === "numeric") {
    if (operand.exactText !== undefined) {
      const text = sign(operand.exactText);
      return numberLiteral(Number(text), text, false);
    }
    const parsed = parseDecimalText(String(externalSqlDomainValue(operand.value)));
    if (parsed !== null)
      return {
        expr: decimalLiteral(negative ? -parsed.coefficient : parsed.coefficient, parsed.scale),
        nullable: false,
        big: false,
      };
  }
  return null;
}

function nativeInterval(fields: readonly [number, number, number]): ScalarExpr {
  const [months, days, micros] = fields;
  if (months < -2147483648 || months > 2147483647 || days < -2147483648 || days > 2147483647)
    throw new PlanningError("interval out of range", "22015");
  return intervalLiteral(months, days, BigInt(micros));
}

function lowerLiteral(expression: Extract<Expression, { kind: "literal" }>): Typed {
  const value = expression.value;
  if (value === null)
    return { expr: textLiteral(""), nullable: true, big: false, pending: { kind: "null" } };
  if (typeof value === "boolean") return { expr: boolLiteral(value), nullable: false, big: false };
  if (typeof value === "number")
    return numberLiteral(value, expression.exactText, expression.decimal === true);
  if (value instanceof Date) {
    const zoned = expression.timestamp !== true || expression.zoned === true;
    const source = timestampLiteralSources.get(value);
    const micros = source === undefined ? timestampFromDate(value) : parseTimestampLiteral(source);
    return { expr: timestampLiteral(micros, zoned), nullable: false, big: false };
  }
  if (expression.internalSqlValue === true && expression.sqlDomain !== undefined) {
    const text = String(externalSqlDomainValue(value));
    const domain = expression.sqlDomain;
    switch (domain.kind) {
      case "numeric": {
        if (expression.exactText !== undefined && /^[+-]?\d+$/u.test(expression.exactText))
          return numberLiteral(Number(expression.exactText), expression.exactText, false);
        const parsed = parseDecimalText(text);
        if (parsed !== null)
          return {
            expr: decimalLiteral(parsed.coefficient, parsed.scale),
            nullable: false,
            big: false,
          };
        break;
      }
      case "date":
        return { expr: dateLiteral(parseDate(text)), nullable: false, big: false };
      case "json":
      case "jsonb":
        // JSON_TABLE literals have already crossed the shipped front end's
        // normalizer. It cannot supply their original number spelling to the raw JSON core.
        throw unsupported("function", "front-end materialized JSON without source spelling");
      case "interval": {
        const fields = intervalDomainParts(value);
        if (fields === undefined) throw unsupported("function", "interval without exact fields");
        return { expr: nativeInterval(fields), nullable: false, big: false };
      }
      case "time":
      case "uuid": {
        const type: PhysicalType = { kind: domain.kind };
        return {
          expr: { op: "cast", input: textLiteral(text), type },
          nullable: false,
          big: false,
        };
      }
      default:
        break;
    }
    return {
      expr: textLiteral(text),
      nullable: false,
      big: false,
      pending: { kind: "text", text },
    };
  }
  return {
    expr: textLiteral(value),
    nullable: false,
    big: false,
    pending: { kind: "text", text: value },
  };
}

function strictNullable(args: readonly Typed[]): boolean {
  return args.some((arg) => arg.nullable);
}

/** A call of an IR function with its arguments coerced to the chosen overload. */
export function callFunction(
  fn: string,
  args: readonly Typed[],
  state: ExpressionState,
  nullable?: boolean,
): Typed {
  if (fn === "nullif") return nullIf(args, state);
  const resolved = resolveFunction(fn, args, state.parameters);
  const coerced = args.map((arg, index) =>
    coerce(arg, resolved.args[index] ?? resolved.result, "implicit", state.parameters),
  );
  if (VOLATILE_FUNCTIONS.has(fn)) state.volatile = true;
  const anyNullable = NON_STRICT_FUNCTIONS.has(fn)
    ? coerced.every((arg) => arg.nullable)
    : strictNullable(coerced);
  const expr: ScalarExpr = {
    op: "call",
    fn,
    args: coerced.map((arg) => arg.expr),
    type: resolved.result,
  };
  // A call with one result type is listed by its function (lower/allow-list.ts); COALESCE,
  // GREATEST and LEAST by their values, as `pgTypes` types them.
  const common = fn === "coalesce" || fn === "greatest" || fn === "least";
  return {
    ...typesOf(fn, resolved.result, args, coerced),
    expr: foldConstant(expr) ?? list(expr, common && listedAll(args)),
    nullable: nullable ?? anyNullable,
    big: resolved.result.kind === "int64" && coerced.some((arg) => arg.big),
  };
}

/**
 * PostgreSQL's types of a call that takes its arguments' common type (`pgTypes`). The planner
 * drops COALESCE's NULL constants and every argument after its first other constant
 * (eval_const_expressions), so `COALESCE(n42, NULL)` plans as n42; GREATEST and LEAST fold
 * nothing. Any other call's type is its function's, with no modifier.
 */
function typesOf(
  fn: string,
  type: PhysicalType,
  args: readonly Typed[],
  coerced: readonly Typed[],
): PgTypes {
  if (fn === "greatest" || fn === "least") return pgTypes(type, args, coerced);
  if (fn !== "coalesce") return {};
  // A parameter's bound value is a constant to the plan: a non-NULL one ends the COALESCE, a
  // NULL one is dropped. The type is the one for non-NULL values; where a NULL changes it, its
  // slots are named (`Typed.nonNull`) and CREATE TABLE AS refuses a NULL there.
  const keptWith = (nullParameters: boolean) => {
    const kept: number[] = [];
    let unknown = false;
    for (const [index, arg] of coerced.entries()) {
      const fold = folded(arg.expr);
      if (fold === "null" || (fold === "param" && nullParameters)) continue;
      unknown ||= fold === "unknown";
      kept.push(index);
      if (fold === "constant" || fold === "true" || fold === "false" || fold === "param") break;
    }
    return foldedTypes(type, args, coerced, kept, unknown);
  };
  const pg = keptWith(false);
  const slots = new Set<number>();
  for (const arg of coerced) if (folded(arg.expr) === "param") parameterSlots(arg.expr, slots);
  if (slots.size === 0) return pg;
  const ifNull = keptWith(true);
  const planned = (types: PgTypes) => types.planned ?? types.analysed ?? type;
  // A NULL parameter drops the arguments before the next one, so any argument may be the one
  // kept, with its own NULL-dependent slots (#87 r12 generator: `COALESCE($1, COALESCE($1,
  // n42))` bound to NULL created numeric where PostgreSQL makes numeric(4,2)).
  const { nonNull: inner } = pgTypes(type, args, coerced);
  const all = new Set([...(pg.nonNull ?? []), ...(inner ?? [])]);
  if (!samePlanned(planned(pg), planned(ifNull))) for (const slot of slots) all.add(slot);
  return all.size === 0 ? pg : { ...pg, nonNull: [...all].sort((a, b) => a - b) };
}

const INTEGER_FAMILY = new Set(["int2", "int4", "int8"]);
const FLOAT_FAMILY = new Set(["float4", "float8"]);

/**
 * NULLIF(a, b) as PostgreSQL types it (ir/functions.ts `NON_STRICT_FUNCTIONS`): compared in the
 * arguments' common type; the result is the first argument's type when both are integers or both
 * floats (PostgreSQL has cross-type `=` there), else the common type (review finding 9).
 */
function nullIf(args: readonly Typed[], state: ExpressionState): Typed {
  const [first, second] = args;
  if (first === undefined || second === undefined || args.length !== 2)
    throw new PlanningError("nullif takes two arguments", "42883");
  const common = comparisonType(args, state.parameters, "=");
  // Coerced before settled: an untyped placeholder takes the common type, as PostgreSQL's
  // NULLIF types it (settled first, `NULLIF($1, ch)` typed $1 as text, then could not make it
  // character: 42P08).
  const coerced = [
    coerce(first, common, "implicit", state.parameters).expr,
    coerce(second, common, "implicit", state.parameters).expr,
  ];
  const a = settle(first, state.parameters);
  const b = settle(second, state.parameters);
  const left = a.pending === undefined ? sqlTypeOf(a.expr.type) : null;
  const right = b.pending === undefined ? sqlTypeOf(b.expr.type) : null;
  const sameFamily =
    left !== null &&
    right !== null &&
    left !== right &&
    ((INTEGER_FAMILY.has(left) && INTEGER_FAMILY.has(right)) ||
      (FLOAT_FAMILY.has(left) && FLOAT_FAMILY.has(right)));
  const call: Typed = {
    expr: {
      op: "call",
      fn: "nullif",
      args: coerced,
      type: common,
    },
    nullable: true,
    big: common.kind === "int64" && first.big,
  };
  // Widening an integer (or a float4) and back is exact, so the value is the first argument's.
  // The result is the `=` operator's left operand (PostgreSQL's NullIfExpr), so a numeric(4,2)
  // first argument compared as numeric keeps its modifier; its values already fit it.
  const modified =
    a.pending === undefined &&
    a.expr.type.kind === "decimal" &&
    common.kind === "decimal" &&
    !samePhysicalType(a.expr.type, common);
  const result =
    sameFamily || modified ? coerce(call, a.expr.type, "explicit", state.parameters) : call;
  // The plan types it as its first argument, folded (`NULLIF(COALESCE(n42, NULL), 1)` is
  // numeric(4,2) in CREATE TABLE AS; #87 r10 review). Listed when both arguments are.
  list(result.expr, listedAll([first, second]));
  return samePhysicalType(result.expr.type, a.expr.type) ? { ...result, ...pgTypesOf(a) } : result;
}

/**
 * Folds integer `add`, `sub`, `mul`, `neg` over integer literals of the call's type when the
 * result fits it (constant folding after overload resolution, review finding 2). Anything that
 * would overflow, divide, or is not an integer literal stays a call, so the executor raises the
 * error PostgreSQL raises (22003).
 */
function foldConstant(expr: Extract<ScalarExpr, { op: "call" }>): ScalarExpr | null {
  if (expr.type.kind !== "int32" && expr.type.kind !== "int64") return null;
  const values = expr.args.map(integerLiteralValue);
  if (values.some((value) => value === null)) return null;
  const [a = 0n, b = 0n] = values as bigint[];
  const result =
    expr.fn === "add"
      ? a + b
      : expr.fn === "sub"
        ? a - b
        : expr.fn === "mul"
          ? a * b
          : expr.fn === "neg"
            ? -a
            : null;
  return result === null ? null : integerLiteral(result, expr.type);
}

export function asBool(typed: Typed, state: ExpressionState): Typed {
  return coerce(typed, BOOL, "implicit", state.parameters);
}

/** The collation of compared operands: an explicit COLLATE on either side, else the default. */
function collationOf(values: readonly Collated[]): Collation {
  for (const value of values) if (value.collation !== undefined) return value.collation;
  return null;
}

/**
 * Coerces `values` to their common type. Comparison operands (`compared`) use its base type, so a
 * constant compared with a VARCHAR(n) column stays text and is never truncated to n (finding 1).
 */
function unify(
  values: readonly Typed[],
  state: ExpressionState,
  what: string,
  compared = false,
): { readonly values: Typed[]; readonly type: PhysicalType } {
  // Comparison operands name PostgreSQL's operator in their refusal (42883); `what` is it.
  const common = compared
    ? comparisonType(values, state.parameters, what)
    : commonType(values, what);
  const type = compared ? baseType(common) : common;
  // An untyped `$n` compared with CHAR is CHAR (bpchar has its own operators). PostgreSQL's
  // 42P08 for `$1 IN (ch, s)` needs its item-by-item IN rule, which next/ doesn't have yet
  // (divergence `in-list-over-columns`).
  const param = compared && isChar(common) ? CHAR : type;
  return {
    values: values.map((value) =>
      coerce(value, value.pending?.kind === "param" ? param : type, "implicit", state.parameters),
    ),
    type,
  };
}

/** Whether the values have a common type (no 42804 from `commonType`). */
function hasCommonType(values: readonly Typed[]): boolean {
  try {
    commonType(values, "IN");
    return true;
  } catch (error) {
    // No common type: another category (42804), or one of its category it cannot be converted
    // from (42846). PostgreSQL's IN list then compares item by item (transformAExprIn).
    if (
      error instanceof PlanningError &&
      (error.sqlState === "42804" || error.sqlState === "42846")
    )
      return false;
    throw error;
  }
}

/** Whether `expr` reads a column (of any query level: the 0.x front end moves an enclosing
 * query's values into the block reading them, so none is told apart here). Kept per expression,
 * which is not changed once lowered: each call or CASE asks it of its arguments as it is lowered,
 * and walked afresh each time, a nested expression cost time and memory quadratic in its depth
 * (#87 r10 CI: native-preparation-scaling, "function nesting"). */
function readsColumn(expr: ScalarExpr, leaves: ReadonlySet<string> = COLUMN): boolean {
  let memo = READS.get(leaves);
  if (memo === undefined) READS.set(leaves, (memo = new WeakMap()));
  let reads = memo.get(expr);
  if (reads === undefined) memo.set(expr, (reads = readsAny(expr, leaves)));
  return reads;
}
const READS = new WeakMap<ReadonlySet<string>, WeakMap<ScalarExpr, boolean>>();

function readsAny(expr: ScalarExpr, leaves: ReadonlySet<string>): boolean {
  if (leaves.has(expr.op)) return true;
  for (const value of Object.values(expr) as unknown[]) {
    if (Array.isArray(value)) {
      for (const element of value as unknown[])
        if (typeof element === "object" && element !== null) {
          if ("op" in element && readsColumn(element as ScalarExpr, leaves)) return true;
          if ("when" in element) {
            const branch = element as { when: ScalarExpr; then: ScalarExpr };
            if (readsColumn(branch.when, leaves) || readsColumn(branch.then, leaves)) return true;
          }
        }
    } else if (typeof value === "object" && value !== null && "op" in value && "type" in value)
      if (readsColumn(value as ScalarExpr, leaves)) return true;
  }
  return false;
}
const COLUMN: ReadonlySet<string> = new Set(["column"]);

/**
 * A lowered value as PostgreSQL's planner folds it (eval_const_expressions), for its planned
 * type (`Typed.planned`): a NULL constant, a true or false one, another constant, a parameter,
 * which CREATE TABLE AS plans with its bound value as a constant (observed in PGlite:
 * `COALESCE(n42, $1)` is numeric(4,2) for NULL and numeric for 1.005), a value the planner never
 * folds (lower/allow-list.ts `varying`), or anything else: a fold next/ does not follow (`1 = 1`,
 * `id = 1 OR 1 = 1`, `NULLIF(1, 1)`, a constant pulled up from a subquery; lead's #87 r14
 * ruling 1: an allow-list, not a list of the folds found so far).
 */
function folded(
  expr: ScalarExpr,
): "null" | "true" | "false" | "constant" | "input" | "param" | "unknown" {
  if (expr.op === "literal") {
    if (isNullConstant(expr)) return "null";
    if (expr.type.kind !== "bool" || expr.value.data.layout !== "bool") return "constant";
    return expr.value.data.values[0] === 1 ? "true" : "false";
  }
  let bare: ScalarExpr = expr;
  while (bare.op === "cast") bare = bare.input;
  if (bare.op === "param" && !varying(bare)) return "param";
  return varying(expr) ? "input" : "unknown";
}

/** The parameter slots `expr` reads, added to `into`; kept per expression, as `readsColumn`. */
function parameterSlots(expr: ScalarExpr, into = new Set<number>()): Set<number> {
  let slots = SLOTS.get(expr);
  if (slots === undefined) {
    const own = new Set<number>();
    if (expr.op === "param") own.add(expr.slot);
    for (const value of Object.values(expr) as unknown[])
      for (const element of Array.isArray(value) ? (value as unknown[]) : [value])
        if (typeof element === "object" && element !== null) {
          if ("op" in element && "type" in element) parameterSlots(element as ScalarExpr, own);
          else if ("when" in element) {
            const branch = element as { when: ScalarExpr; then: ScalarExpr };
            parameterSlots(branch.when, own);
            parameterSlots(branch.then, own);
          }
        }
    SLOTS.set(expr, (slots = [...own]));
  }
  for (const slot of slots) into.add(slot);
  return into;
}
const SLOTS = new WeakMap<ScalarExpr, readonly number[]>();

/**
 * `pgTypes` of a CASE or COALESCE whose planner keeps `kept` of its values. Under a fold next/
 * does not follow (`unknown`), any of the values may be kept, so the planned type is the
 * analysis's only when every value plans as it; otherwise it is unknown.
 */
function foldedTypes(
  type: PhysicalType,
  inputs: readonly Typed[],
  coerced: readonly Typed[],
  kept: readonly number[],
  unknown: boolean,
): PgTypes {
  const pg = pgTypes(type, inputs, coerced, kept);
  if (!unknown) return pg;
  const analysis = pg.analysed ?? type;
  const same = inputs.every((input, index) => {
    const value = coerced[index];
    return (
      input.pending !== undefined ||
      (value !== undefined && samePlanned(plannedOf(value), analysis))
    );
  });
  // Any value may be kept, so a parameter whose NULL changes any value's type changes this one's
  // (`Typed.nonNull`; #87 r12 generator: `CASE WHEN id = 1 AND false THEN NULL ELSE
  // COALESCE($1, n42) END` bound to NULL created numeric where PostgreSQL makes numeric(4,2)).
  const { nonNull } = pgTypes(type, inputs, coerced);
  return same
    ? {
        ...(pg.analysed === undefined ? {} : { analysed: pg.analysed }),
        ...(nonNull === undefined ? {} : { nonNull }),
      }
    : { ...pg, planned: "unknown" };
}

/**
 * A JOIN … USING / NATURAL merged column (engine/query.ts `mergeJoinColumns`), as PostgreSQL's
 * `buildMergedJoinVar` (parse_clause.c) builds it: the side the join keeps, coerced to the common
 * type of the two sides (select_common_type, left first) and their modifier when both have the
 * same one (select_common_typmod). `int ⋈ numeric(4,2)` is numeric, so `k / 2` divides as numeric.
 */
function mergedRead(merged: Merged, scope: Scope, state: ExpressionState): Collated {
  const sides = merged.sides.map((side) => lowerExpression(side as Expression, scope, state));
  const { values, type } = unify(sides, state, "JOIN/USING");
  // JOIN_INNER: either side, the one that needed no coercion first (parse_clause.c).
  const coerced = (index: number) => !samePhysicalType(sides[index]?.expr.type ?? type, type);
  const keep = merged.inner === true && coerced(0) && !coerced(1) ? 1 : merged.kept;
  const kept = values[keep];
  if (kept === undefined) throw new PlanningError("JOIN … USING column without its sides", "XX000");
  const pg = pgTypes(type, sides, values);
  // bpchar (char(n) beside another length or string type): its blank-insensitive semantics are
  // next/'s to add, so the read is refused, as the cast of any other side is.
  if (pg.analysed === "bpchar")
    throw unsupported("function", "a JOIN … USING column of bpchar (two character types)");
  const collation = sides[keep]?.collation;
  const all = listedAll(sides);
  // A modifier the common type drops is relabelled away (coerce keeps it for a comparison). A
  // kept side that is listed stays listed as a node, so an unlisted other side needs a new one.
  const expr: ScalarExpr = !samePhysicalType(kept.expr.type, type)
    ? { op: "cast", input: kept.expr, type }
    : all
      ? kept.expr
      : vary({ ...kept.expr }, varying(kept.expr));
  return {
    ...(collation === undefined ? {} : { collation }),
    ...pg,
    expr: list(expr, all),
    nullable: kept.nullable,
    big: kept.big,
  };
}

/** The front end's rewrite marks (engine/json-call-sources.ts `RewriteForm`). */
const TRUTH: RewriteForm = 1,
  ARRAY_LIST: RewriteForm = 2,
  NEGATED: RewriteForm = 3,
  SUBPLAN: RewriteForm = 4,
  VARCHAR: RewriteForm = 6;

/** The form the front end rewrote an operand from (engine/json-call-sources.ts `RewriteForm`). */
function rewriteOf(expression: Expression): RewriteForm | undefined {
  return rewriteSource(expression);
}

/** An untyped NULL literal (PostgreSQL's `exprIsNullConstant`): a typed one is a cast. */
function isNullLiteral(expression: Expression): boolean {
  return expression.kind === "literal" && expression.value === null;
}

/**
 * An ARRAY constructor's items, built as PostgreSQL builds the array (transformArrayExpr): their
 * element type (`arrayElementType`), then each item coerced to it in order. An item of the
 * type's category it cannot be converted from is 42846 there ("ARRAY could not convert type
 * jsonb to json"), after any earlier item's own input error (22P02). Coerced to the element's
 * base type, as a comparison's operands (`unify`): an untyped literal is never cut or rounded to
 * a column's modifier (varchar(3), numeric(5,2)); typed items keep their own.
 */
function arrayItems(
  items: readonly Typed[],
  state: ExpressionState,
  unresolved: ReadonlySet<Typed>,
): { readonly element: PhysicalType; readonly list: Typed[] } {
  const { type, named, unconvertible } = arrayElementType(items, state.parameters, unresolved);
  const element = type;
  const base = baseType(element);
  const list = items.map((item, index) => {
    const refused = unconvertible.get(index);
    if (refused !== undefined) throw new PlanningError(refused, "42846");
    return coerce(item, base, "implicit", state.parameters);
  });
  return { element: named, list };
}

const COMPARISONS: Readonly<Record<string, "=" | "<>" | "<" | "<=" | ">" | ">=">> = {
  "=": "=",
  "!=": "<>",
  "<>": "<>",
  "<": "<",
  "<=": "<=",
  ">": ">",
  ">=": ">=",
};

/**
 * A front-end condition node (an expression's, or a WHERE / HAVING / ON predicate) as a bool
 * expression. The 0.x negation pass rewrites `NOT (x op y)` into `x op' y` and marks the condition
 * and its left operand (`rewriteSource` "negated"): a rebuild after a subquery's second pass keeps
 * the operand, a USING join's merge of the operand keeps the condition. The operand's mark counts
 * only outside a NOT: a De Morgan rewrite that fails on another branch (`NOT (i = s AND b)`) keeps
 * the NOT and the original condition, whose operand it already marked. PostgreSQL resolves the operator as written, so its errors name
 * it ("integer = text" under NOT, not "integer <> text") in its order (`NOT (i BETWEEN 1 AND true)`
 * fails at `<=`). A complement resolves exactly when its operator does (same operands, same
 * types), so the rewritten form is lowered first, and only when it fails is the written operator
 * (`WRITTEN`, over the same, current operands) lowered, from the parameter types as they were, for
 * its error. Not when the condition holds a subquery: that would plan it twice.
 */
export function lowerPredicate(
  node: {
    readonly operator: PredicateOperator;
    readonly left: Expression;
    readonly right: Expression;
    readonly escape?: string | undefined;
  },
  scope: Scope,
  state: ExpressionState,
): Typed {
  const written =
    rewriteSource(node) === NEGATED || (notDepth === 0 && rewriteSource(node.left) === NEGATED)
      ? WRITTEN.get(node.operator)
      : undefined;
  if (written === undefined)
    return lowerCondition(node.operator, node.left, node.right, node.escape, scope, state);
  const parameters = state.parameters.snapshot();
  try {
    return lowerCondition(node.operator, node.left, node.right, node.escape, scope, state);
  } catch (error) {
    if (!(error instanceof PlanningError) || holdsSubquery(node)) throw error;
    state.parameters.restore(parameters);
    try {
      lowerCondition(written, node.left, node.right, node.escape, scope, state);
    } catch (asWritten) {
      if (asWritten instanceof PlanningError) throw asWritten;
    }
    throw error;
  }
}

/** How many NOT expressions enclose the one being lowered (`lowerPredicate`). */
let notDepth = 0;

/** The operator a negated condition was written with (engine/optimizer.ts complementaryOperators). */
const WRITTEN = new Map<PredicateOperator, PredicateOperator>([
  ["!=", "="],
  ["<>", "="],
  ["=", "<>"],
  ["<=", ">"],
  ["<", ">="],
  [">=", "<"],
  [">", "<="],
  ["NOT IN", "IN"],
  ["IN", "NOT IN"],
  ["NOT LIKE", "LIKE"],
  ["LIKE", "NOT LIKE"],
  ["NOT ILIKE", "ILIKE"],
  ["ILIKE", "NOT ILIKE"],
  ["IS NOT NULL", "IS NULL"],
  ["IS NULL", "IS NOT NULL"],
  ["IS NOT DISTINCT FROM", "IS DISTINCT FROM"],
  ["IS DISTINCT FROM", "IS NOT DISTINCT FROM"],
]);

/** Whether an AST value holds a subquery or EXISTS anywhere below it. */
function holdsSubquery(value: unknown): boolean {
  if (typeof value !== "object" || value === null) return false;
  if (Array.isArray(value)) return value.some(holdsSubquery);
  const kind = (value as { readonly kind?: unknown }).kind;
  if (kind === "subquery" || kind === "exists") return true;
  return Object.values(value).some(holdsSubquery);
}

/** A front-end condition (`left operator right`) as a bool expression. */
export function lowerCondition(
  operator: PredicateOperator,
  left: Expression,
  right: Expression,
  escape: string | undefined,
  scope: Scope,
  state: ExpressionState,
): Typed {
  const quantified = QUANTIFIED[operator];
  if (quantified !== undefined && right.kind === "subquery") {
    const test = lowerExpression(left, scope, state);
    return requestSubquery(
      { kind: "quantified", block: right.block, test, ...quantified },
      scope,
      state,
    );
  }
  const cmp = COMPARISONS[operator];
  if (cmp !== undefined) {
    const l = lowerExpression(left, scope, state);
    const r = lowerExpression(right, scope, state);
    const [a, b] = unify([l, r], state, cmp, true).values as [Typed, Typed];
    return {
      expr: {
        op: "compare",
        cmp,
        left: a.expr,
        right: b.expr,
        collation: collationOf([l, r]),
        type: BOOL,
      },
      nullable: a.nullable || b.nullable,
      big: false,
    };
  }
  switch (operator) {
    case "IS NULL":
    case "IS NOT NULL": {
      const arg = settle(lowerExpression(left, scope, state), state.parameters);
      return {
        expr: { op: "isNull", negated: operator === "IS NOT NULL", arg: arg.expr, type: BOOL },
        nullable: false,
        big: false,
      };
    }
    case "IS DISTINCT FROM":
    case "IS NOT DISTINCT FROM": {
      // PostgreSQL (transformAExprDistinct): against an untyped NULL literal, either side (the
      // right first), it is IS [NOT] NULL of the other operand, with no operator to find
      // (`j IS DISTINCT FROM NULL` for json, which has no `=`). A typed NULL (`NULL::json`) is no
      // NULL literal.
      const nullSide = isNullLiteral(right) ? left : isNullLiteral(left) ? right : null;
      if (nullSide !== null) {
        const arg = settle(lowerExpression(nullSide, scope, state), state.parameters);
        return {
          expr: {
            op: "isNull",
            negated: operator === "IS DISTINCT FROM",
            arg: arg.expr,
            type: BOOL,
          },
          nullable: false,
          big: false,
        };
      }
      const l = lowerExpression(left, scope, state);
      // `x IS [NOT] TRUE|FALSE`, which the front end writes as IS [NOT] DISTINCT FROM a boolean
      // (`rewrite`): PostgreSQL requires a boolean argument (42804), before any operator.
      if (rewriteOf(right) === TRUTH && l.pending === undefined && l.expr.type.kind !== BOOL.kind) {
        const truth = right.kind === "literal" && right.value === true ? "TRUE" : "FALSE";
        const not = operator === "IS DISTINCT FROM" ? "NOT " : "";
        throw new PlanningError(
          `argument of IS ${not}${truth} must be type boolean, not type ${operandName(l.expr.type)}`,
          "42804",
        );
      }
      const [a, b] = unify([l, lowerExpression(right, scope, state)], state, "=", true).values as [
        Typed,
        Typed,
      ];
      return {
        expr: {
          op: "distinctFrom",
          negated: operator === "IS NOT DISTINCT FROM",
          left: a.expr,
          right: b.expr,
          type: BOOL,
        },
        nullable: false,
        big: false,
      };
    }
    case "IS TRUE": {
      const arg = asBool(lowerExpression(left, scope, state), state);
      return {
        expr: {
          op: "distinctFrom",
          negated: true,
          left: arg.expr,
          right: boolLiteral(true),
          type: BOOL,
        },
        nullable: false,
        big: false,
      };
    }
    case "IN":
    case "NOT IN": {
      if (right.kind !== "list")
        throw unsupported(
          "subquery",
          `${operator} over ${right.kind === "subquery" ? "a subquery" : right.kind}`,
        );
      const arg = lowerExpression(left, scope, state);
      // A parameter still unresolved when its own item is lowered is UNKNOWN to an ARRAY's
      // element type, whatever a later item fixes it to (`arrayElementType`).
      const unresolved = new Set<Typed>();
      const items = right.items.map((item) => {
        const typed = lowerExpression(item, scope, state);
        if (typed.pending?.kind === "param" && state.parameters.type(typed.pending.index) === null)
          unresolved.add(typed);
        return typed;
      });
      const cmp = operator === "IN" ? "=" : "<>";
      // `x = ANY (ARRAY[...])` / `x <> ALL (ARRAY[...])`, which the front end writes as an IN /
      // NOT IN list (`rewrite`): PostgreSQL builds the array first, so its items need a common
      // type ("ARRAY types integer and boolean cannot be matched", 42804), and the test is one
      // operator over it; no per-item comparison.
      const array = rewriteOf(right) === ARRAY_LIST;
      const built = array ? arrayItems(items, state, unresolved) : null;
      const list = built?.list ?? items;
      // One operator against the array's element type: its refusal names that type (character
      // varying), not an item's base (text).
      if (built !== null) comparisonType([arg, typedAs(built.element)], state.parameters, cmp);
      // PostgreSQL (transformAExprIn): one comparison with the list in the list's common type;
      // without one, each item compared on its own, OR-ed (AND-ed for NOT IN) in list order, so
      // an item without an operator is that pair's 42883 ("operator does not exist").
      // PostgreSQL also compares an item that reads a column of this query on its own when a
      // common type exists; next/ does not yet (next-parity-gaps.md "IN lists over columns").
      // A list of constants only (no item reads a column) is compared in its common type
      // without a length or scale (select_common_type without a context, `listCommonType`): the
      // array PostgreSQL builds, whose refusal names that type (`j IN ('1', '1')` is json = json).
      const common =
        !array && items.length > 1 && !items.some((item) => readsColumn(item.expr))
          ? listCommonType([arg, ...items])
          : null;
      if (common !== null) {
        const coerced = items.map((item) => coerce(item, common, "implicit", state.parameters));
        const type = comparisonType([arg, typedAs(common)], state.parameters, cmp);
        const left = coerce(arg, type, "implicit", state.parameters);
        const each = coerced.map((item) => coerce(item, type, "implicit", state.parameters));
        return {
          expr: {
            op: "inList",
            negated: operator === "NOT IN",
            arg: left.expr,
            list: each.map((item) => item.expr),
            collation: collationOf([arg, ...items]),
            type: BOOL,
          },
          nullable: left.nullable || each.some((item) => item.nullable),
          big: false,
        };
      }
      if (!array && !hasCommonType([arg, ...items])) {
        const each = items.map((item) => {
          const [a, b] = unify([arg, item], state, cmp, true).values as [Typed, Typed];
          return {
            expr: {
              op: "compare",
              cmp,
              left: a.expr,
              right: b.expr,
              collation: collationOf([arg, item]),
              type: BOOL,
            } satisfies ScalarExpr,
            nullable: a.nullable || b.nullable,
          };
        });
        return {
          expr: { op: operator === "IN" ? "or" : "and", args: each.map((c) => c.expr), type: BOOL },
          nullable: each.some((c) => c.nullable),
          big: false,
        };
      }
      const [first, ...rest] = unify([arg, ...list], state, cmp, true).values;
      if (first === undefined) throw new PlanningError("IN needs a value", "42601");
      return {
        expr: {
          op: "inList",
          negated: operator === "NOT IN",
          arg: first.expr,
          list: rest.map((item) => item.expr),
          collation: collationOf([arg, ...items]),
          type: BOOL,
        },
        nullable: first.nullable || rest.some((item) => item.nullable),
        big: false,
      };
    }
    case "LIKE":
    case "NOT LIKE":
    case "ILIKE":
    case "NOT ILIKE":
    case "SIMILAR TO":
    case "NOT SIMILAR TO": {
      const text: PhysicalType = { kind: "text" };
      const l = lowerExpression(left, scope, state);
      const r = lowerExpression(right, scope, state);
      let arg: Typed, pattern: Typed;
      try {
        arg = coerce(l, text, "implicit", state.parameters);
        pattern = coerce(r, text, "implicit", state.parameters);
      } catch (error) {
        // PostgreSQL resolves LIKE, ILIKE and SIMILAR TO as operators (~~, ~~*, ~ over
        // similar_to_escape's text): a non-text operand is "operator does not exist" (42883).
        if (!(error instanceof PlanningError) || error.sqlState !== "42804") throw error;
        const similar = operator.endsWith("SIMILAR TO");
        const symbol =
          (operator.startsWith("NOT ") ? "!" : "") +
          (similar ? "~" : operator.endsWith("ILIKE") ? "~~*" : "~~");
        // SIMILAR TO compares with similar_to_escape's result, which is text.
        const rightName =
          similar && (r.pending !== undefined || r.expr.type.kind === "text") ? "text" : nameOf(r);
        throw new PlanningError(
          `operator does not exist: ${nameOf(l)} ${symbol} ${rightName}`,
          "42883",
        );
      }
      return {
        expr: {
          op: "like",
          mode: operator.endsWith("ILIKE")
            ? "ilike"
            : operator.endsWith("SIMILAR TO")
              ? "similar"
              : "like",
          negated: operator.startsWith("NOT "),
          arg: arg.expr,
          pattern: pattern.expr,
          escape: escape ?? null,
          collation: collationOf([arg, pattern]),
          type: BOOL,
        },
        nullable: arg.nullable || pattern.nullable,
        big: false,
      };
    }
    default:
      throw unsupported("function", `the ${operator} operator`);
  }
}

/** A record is rendered only in a JSON consumer; bare record output remains unsupported. */
export function lowerJsonValue(
  expression: Expression,
  scope: Scope,
  state: ExpressionState,
): Collated {
  if (
    expression.kind === "column" &&
    !unaryPlusSource(expression) &&
    mergedSides(expression) === undefined
  ) {
    const field = rowFieldSource(expression);
    if (field !== undefined) {
      const value = scope.rowField?.(field.qualifier, field.ordinal);
      if (value !== undefined) return value;
    }
    const value = scope.column(expression.reference);
    if (value?.record) return value;
  }

  if (
    expression.kind === "call" &&
    ["ROW_OBJECT", "ROW_VALUE"].includes(jsonCallSource(expression) ?? "")
  )
    return lowerJsonRecord(expression, scope, state, { kind: "literal", value: false });
  return lowerExpression(expression, scope, state);
}

function lowerJsonRecord(
  expression: Extract<Expression, { kind: "call" }>,
  scope: Scope,
  state: ExpressionState,
  pretty: Expression,
): Collated {
  const field = expression.arguments[1];
  const qualifier =
    jsonCallSource(expression) === "ROW_OBJECT" && field?.kind === "column"
      ? (rowObjectSource(expression) ?? field.reference.slice(0, field.reference.indexOf(".")))
      : null;
  const presence =
    qualifier !== null
      ? (scope.rowPresence?.(qualifier) ?? {
          expr: boolLiteral(true),
          nullable: false,
          big: false,
        })
      : { expr: boolLiteral(true), nullable: false, big: false };
  return {
    ...callFunction(
      "json_record",
      [
        presence,
        coerce(lowerExpression(pretty, scope, state), BOOL, "implicit", state.parameters),
        ...expression.arguments.map((arg) => lowerJsonValue(arg, scope, state)),
      ],
      state,
      true,
    ),
    record: true,
    ...(qualifier !== null && scope.namedRow?.(qualifier) === true
      ? { composite: true as const }
      : {}),
  };
}

function lowerCall(
  expression: Extract<Expression, { kind: "call" }>,
  scope: Scope,
  state: ExpressionState,
): Collated {
  const name = expression.name;
  const args = expression.arguments;
  switch (name) {
    case "JSON_OBJECT":
    case "JSON_ARRAY":
    case "TO_JSON": {
      const source = jsonCallSource(expression) ?? name;
      if (source === "ROW_TO_JSON") {
        const first = args[0];
        if (
          (args.length === 1 || args.length === 2) &&
          first?.kind === "call" &&
          ["ROW_OBJECT", "ROW_VALUE"].includes(jsonCallSource(first) ?? "")
        ) {
          const { record: ignored, ...rendered } = lowerJsonRecord(
            first,
            scope,
            state,
            args[1] ?? { kind: "literal", value: false },
          );
          void ignored;
          return rendered;
        }
        if (first && (args.length === 1 || args.length === 2)) {
          const value =
            first.kind === "literal" && first.value === null
              ? coerce(
                  lowerExpression(first, scope, state),
                  { kind: "json", binary: false },
                  "implicit",
                  state.parameters,
                )
              : lowerJsonValue(first, scope, state);
          if (value.record || (first.kind === "literal" && first.value === null))
            return callFunction(
              "json_record_value",
              [
                value,
                coerce(
                  lowerExpression(args[1] ?? { kind: "literal", value: false }, scope, state),
                  BOOL,
                  "implicit",
                  state.parameters,
                ),
              ],
              state,
              true,
            );
        }
        throw new PlanningError("function row_to_json does not exist for these types", "42883");
      }
      if (
        name === "TO_JSON" &&
        args[0]?.kind === "call" &&
        ["ROW_OBJECT", "ROW_VALUE"].includes(jsonCallSource(args[0]) ?? "")
      ) {
        const record = lowerJsonRecord(args[0], scope, state, { kind: "literal", value: false });
        if (source === "TO_JSONB") return callFunction("to_jsonb", [record], state);
        const { record: ignored, ...rendered } = record;
        void ignored;
        return rendered;
      }
      if (source === "ROW_OBJECT" || source === "ROW_VALUE" || source === "JSON_OBJECT_ARRAY")
        throw unsupported("function", source.toLowerCase());
      const fn =
        name === "JSON_OBJECT"
          ? source === "JSON_OBJECT"
            ? "json_object"
            : source.toLowerCase()
          : name === "TO_JSON"
            ? source.toLowerCase()
            : source === "JSON_ARRAY"
              ? "json_array"
              : source.toLowerCase();
      if (source.includes("BUILD_") && args.length > 100)
        throw new PlanningError("cannot pass more than 100 arguments to a function", "54023");
      if (name === "JSON_OBJECT" && args.length % 2 !== 0)
        throw new PlanningError("argument list must have even number of elements", "22023");
      return callFunction(
        fn,
        args.map((arg) => lowerJsonValue(arg, scope, state)),
        state,
        name === "TO_JSON" ? undefined : false,
      );
    }
    case "DATE_ADD": {
      const [value, , elapsed] = args;
      const source = elapsed === undefined ? undefined : intervalArithmeticSource(elapsed);
      if (source === undefined || value === undefined)
        throw unsupported("function", "date_add without operator provenance");
      const fields = intervalDomainParts(intervalDomainValue(source.text));
      if (fields === undefined) throw unsupported("function", "interval without exact fields");
      return callFunction(
        source.subtract ? "sub" : "add",
        [
          lowerExpression(value, scope, state),
          { expr: nativeInterval(fields), nullable: false, big: false },
        ],
        state,
      );
    }
    case "CAST": {
      const [operand, target] = args;
      if (operand === undefined || target === undefined)
        throw new PlanningError("Malformed CAST", "42601");
      const input = lowerExpression(operand, scope, state),
        type = castTargetType(target, state.catalog);
      // enum_out can change after a label rename. Assignment coercion is distinct:
      // PostgreSQL permits a generated TEXT column assigned an enum expression.
      if (input.expr.type.kind === "enum" && type.kind === "text") state.stable = true;
      const cast = coerce(input, type, "explicit", state.parameters);
      // Listed with its target's type, or as its input when it changes nothing (PostgreSQL's
      // coerce_type_typmod skips a cast to the type the value already has).
      // A cast to text is text whatever its input (`CAST(vv AS text)` of a bare varchar column).
      const toText = type.kind === "text" && type.maxLength === undefined && type.fixed !== true;
      const varchar = rewriteOf(target) === VARCHAR;
      list(
        cast.expr,
        !samePhysicalType(input.expr.type, type) || listed(input.expr) || (toText && !varchar),
      );
      if (!varchar && !(toText && cast.analysed === "varchar")) return cast;
      // Unbounded varchar and text share storage, not their analysed types.
      const { planned: _planned, analysed: _analysed, ...unbounded } = cast;
      void [_planned, _analysed];
      return varchar ? { ...unbounded, analysed: "varchar" } : unbounded;
    }
    case "MINNOW_JSON_GET":
    case "MINNOW_JSON_GET_TEXT": {
      const typed = callFunction(
        name === "MINNOW_JSON_GET" ? "json_get" : "json_get_text",
        args.map((arg) => lowerExpression(arg, scope, state)),
        state,
      );
      return { ...typed, nullable: true };
    }
    case "MINNOW_COLLATE": {
      const [operand, collation] = args;
      if (
        operand === undefined ||
        collation?.kind !== "literal" ||
        typeof collation.value !== "string"
      )
        throw new PlanningError("Malformed COLLATE", "42601");
      const typed = coerce(
        lowerExpression(operand, scope, state),
        { kind: "text" },
        "implicit",
        state.parameters,
      );
      return {
        ...typed,
        collation: collation.value === "default" ? undefined : collation.value,
      } as Collated;
    }
    case "MINNOW_TIMESTAMP_TEXT":
    case "MINNOW_TO_CHAR_LOCAL": {
      // Rendering wrappers of the current engine: a zoneless timestamp already renders bare.
      const [operand] = args;
      if (operand === undefined) throw new PlanningError(`Malformed ${name}`, "42601");
      return lowerExpression(operand, scope, state);
    }
    case "CURRENT_TIMESTAMP":
      return {
        expr: { op: "param", slot: state.clock(), type: TIMESTAMPTZ },
        nullable: false,
        big: false,
      };
    case "CURRENT_DATE":
      return {
        expr: {
          op: "cast",
          input: { op: "param", slot: state.clock(), type: TIMESTAMPTZ },
          type: { kind: "date" },
        },
        nullable: false,
        big: false,
      };
    case "LOCALTIME":
      return {
        expr: {
          op: "cast",
          input: { op: "param", slot: state.clock(), type: TIMESTAMPTZ },
          type: { kind: "time" },
        },
        nullable: false,
        big: false,
      };
    case "NEXTVAL":
    case "CURRVAL": {
      const [nameArg] = args;
      if (nameArg?.kind !== "literal" || typeof nameArg.value !== "string")
        throw unsupported("function", `${name} of a computed sequence name`);
      const sequenceName = nameArg.value;
      const sequence = state.catalog.sequences.find((candidate) => candidate.name === sequenceName);
      if (sequence === undefined)
        throw new PlanningError(`relation "${sequenceName}" does not exist`, "42P01");
      state.sequences = true;
      if (name === "NEXTVAL") state.volatile = true;
      const id = integerLiteral(BigInt(sequence.id), { kind: "int64" });
      if (id === null) throw new PlanningError("Sequence id out of range", "XX000");
      return {
        expr: {
          op: "call",
          fn: name === "NEXTVAL" ? "nextval" : "currval",
          args: [id],
          type: { kind: "int64" },
        },
        nullable: false,
        big: true,
      };
    }
  }
  if (isAggregateCall(expression))
    throw new PlanningError(
      `aggregate function ${name.toLowerCase()} is not allowed here`,
      "42803",
    );
  const fn = isDatePart(expression) ? "date_part" : FUNCTION_NAMES[name];
  if (fn === undefined) throw unsupported("function", name.toLowerCase());
  const lowered = args.map((arg) => lowerExpression(arg, scope, state));
  if (fn === "date_trunc" || fn === "extract") {
    // The unit or field is text; PostgreSQL types the constant as text.
    const [unit, ...rest] = lowered;
    if (unit === undefined) throw new PlanningError(`${fn} needs a field`, "42601");
    return callFunction(
      fn,
      [coerce(unit, { kind: "text" }, "implicit", state.parameters), ...rest],
      state,
    );
  }
  return callFunction(fn, lowered, state);
}

/** One front-end expression as a typed IR expression (pending values stay pending). */
export function lowerExpression(
  expression: Expression,
  scope: Scope,
  state: ExpressionState,
): Collated {
  const lowered = lowerNode(expression, scope, state);
  // A unary `+` is numeric_uplus to PostgreSQL, a call whose result has no modifier: `+n42` is
  // numeric. The parser drops it and marks its operand (`unaryPlusSource`).
  if (!unaryPlusSource(expression) || lowered.expr.type.kind !== "decimal") return lowered;
  const type = baseType(lowered.expr.type);
  // numeric_uplus is a call: its result has no planned type of its operand's (#87 r10 review).
  const {
    planned: _planned,
    nonNull: _nonNull,
    ...plus
  } = samePhysicalType(type, lowered.expr.type)
    ? lowered
    : { ...coerce(lowered, type, "explicit", state.parameters), big: false };
  void [_planned, _nonNull];
  // numeric_uplus has one result type, numeric (lower/allow-list.ts).
  list(plus.expr, true);
  return plus;
}

function lowerNode(expression: Expression, scope: Scope, state: ExpressionState): Collated {
  const matched = scope.match?.(expression);
  if (matched !== undefined) return matched;
  switch (expression.kind) {
    case "literal":
      return lowerLiteral(expression);
    case "parameter": {
      const fixed = state.parameters.type(expression.index);
      if (fixed === null)
        return {
          expr: textLiteral(""),
          nullable: true,
          big: false,
          pending: { kind: "param", index: expression.index },
        };
      return {
        expr: list({ op: "param", slot: expression.index, type: fixed }, !modified(fixed)),
        nullable: true,
        big: fixed.kind === "int64",
      };
    }
    case "column": {
      const merged = mergedSides(expression);
      if (merged !== undefined) return mergedRead(merged, scope, state);
      const field = rowFieldSource(expression);
      const source = identifierSource(expression);
      const resolved =
        (field === undefined ? undefined : scope.rowField?.(field.qualifier, field.ordinal)) ??
        (source !== undefined && scope.columnParts !== undefined
          ? scope.columnParts(source.parts)
          : scope.column(expression.reference));
      if (resolved?.record)
        throw unsupported("function", "composite value outside a JSON consumer");
      if (resolved !== undefined) return resolved;
      const dot = expression.reference.indexOf(".");
      const qualifier =
        source === undefined
          ? dot === -1
            ? null
            : expression.reference.slice(0, dot)
          : source.parts.length > 1
            ? (source.parts[0] ?? null)
            : null;
      if (qualifier !== null && scope.knowsQualifier?.(qualifier) === false)
        throw new PlanningError(`missing FROM-clause entry for table "${qualifier}"`, "42P01");
      throw new PlanningError(`column "${expression.reference}" does not exist`, "42703");
    }
    case "wildcard":
      throw new PlanningError("* is not allowed here", "42601");
    case "binary": {
      const signed = signedNumberLiteral(expression);
      if (signed !== null) return signed;
      const left = lowerExpression(expression.left, scope, state);
      const right = lowerExpression(expression.right, scope, state);
      if (expression.operator === "||") {
        const leftArray = left.expr.type.kind === "array",
          rightArray = right.expr.type.kind === "array";
        if (leftArray || rightArray) {
          const fn =
            (leftArray && rightArray) || left.pending !== undefined || right.pending !== undefined
              ? "array_cat"
              : leftArray
                ? "array_append"
                : "array_prepend";
          return callFunction(fn, [left, right], state);
        }
        // text || anynonarray requires a text/unknown operand. An unknown next
        // to JSONB/BYTEA selects that type's exact || overload, not textcat.
        const textOperand = [left, right].some(
          (v) => v.pending === undefined && v.expr.type.kind === "text",
        );
        const unknownOperand = left.pending !== undefined || right.pending !== undefined;
        if (!textOperand) {
          const binaryJson = (v: Typed) => v.expr.type.kind === "json" && v.expr.type.binary;
          if (
            (binaryJson(left) && (binaryJson(right) || right.pending !== undefined)) ||
            (binaryJson(right) && left.pending !== undefined)
          )
            throw unsupported("function", "JSONB concatenation");
          if (
            (left.expr.type.kind === "bytes" &&
              (right.expr.type.kind === "bytes" || right.pending !== undefined)) ||
            (right.expr.type.kind === "bytes" && left.pending !== undefined)
          )
            throw unsupported("function", "BYTEA concatenation");
          if (!unknownOperand)
            throw new PlanningError(
              "operator does not exist for non-text concatenation operands",
              "42883",
            );
        }
        const text: PhysicalType = { kind: "text" };
        const asText = (value: Typed) =>
          coerce(
            value,
            text,
            value.pending !== undefined ? "implicit" : "explicit",
            state.parameters,
          );
        return callFunction("textcat", [asText(left), asText(right)], state);
      }
      const fn = BINARY_FUNCTIONS[expression.operator];
      if (fn === undefined) throw unsupported("function", `the ${expression.operator} operator`);
      return callFunction(fn, [left, right], state);
    }
    case "call":
      return lowerCall(expression, scope, state);
    case "condition":
      return lowerPredicate(expression, scope, state);
    case "logical": {
      const args: ScalarExpr[] = [];
      let nullable = false;
      const collect = (part: Expression): void => {
        if (part.kind === "logical" && part.operator === expression.operator) {
          collect(part.left);
          collect(part.right);
          return;
        }
        const typed = asBool(lowerExpression(part, scope, state), state);
        nullable ||= typed.nullable;
        args.push(typed.expr);
      };
      collect(expression);
      return { expr: { op: expression.operator, args, type: BOOL }, nullable, big: false };
    }
    case "not": {
      // A left operand marked "negated" under a NOT is a stray mark (`lowerPredicate`).
      notDepth++;
      let operand: Typed;
      try {
        operand = asBool(lowerExpression(expression.operand, scope, state), state);
      } finally {
        notDepth--;
      }
      return {
        expr: { op: "not", arg: operand.expr, type: BOOL },
        nullable: operand.nullable,
        big: false,
      };
    }
    case "case": {
      const whens = expression.branches.map((branch) =>
        asBool(lowerExpression(branch.when, scope, state), state),
      );
      const thens = expression.branches.map((branch) => lowerExpression(branch.then, scope, state));
      // PostgreSQL resolves the ELSE result first (transformCaseExpr), then the THEN results. A
      // CASE without ELSE has an ELSE NULL there, an untyped NULL with no modifier, so `CASE WHEN
      // c THEN n42 END` is numeric, not numeric(4,2) (#87 r8 review); the plan keeps no ELSE.
      const explicit = expression.otherwise !== undefined;
      const otherwise =
        expression.otherwise === undefined
          ? lowerLiteral({ kind: "literal", value: null })
          : lowerExpression(expression.otherwise, scope, state);
      // A correlated scalar subquery the front end decorrelated into this CASE (`SUBPLAN`):
      // PostgreSQL plans a SubPlan, typed as the subquery's column, whose value is the one result
      // that is not the empty subquery's NULL (#87 r10 review: since r8 its untyped NULL dropped
      // the modifier, `(SELECT s.n42 …)` was numeric).
      const subquery =
        rewriteOf(expression) !== SUBPLAN
          ? null
          : explicit &&
              !(expression.otherwise?.kind === "literal" && expression.otherwise.value === null)
            ? otherwise
            : (thens[0] ?? null);
      const unified =
        subquery === null
          ? unify([otherwise, ...thens], state, "CASE")
          : {
              type: subquery.expr.type,
              values: [otherwise, ...thens].map((value) =>
                coerce(value, subquery.expr.type, "implicit", state.parameters),
              ),
            };
      const [resolvedElse, ...values] = unified.values;
      const last = explicit ? (resolvedElse ?? null) : null;
      const results = last === null ? values : [...values, last];
      // The common type, not a result's: a numeric(4,2) result beside a numeric one is no cast,
      // so its own type keeps the modifier that the CASE's values do not all have.
      const type = unified.type;
      // The planner drops a WHEN that is false or NULL, and one that is true ends the CASE with
      // its result (eval_const_expressions): `CASE WHEN true THEN n42 END` plans as n42.
      const kept: number[] = [];
      let ended = false;
      let unknown = false;
      for (const [index, when] of whens.entries()) {
        const fold = folded(when.expr);
        if (fold === "false" || fold === "null") continue;
        // A parameter WHEN plans as its bound value, true, false or NULL: not followed.
        unknown ||= fold === "unknown" || fold === "param";
        kept.push(index + 1);
        if (fold === "true") {
          ended = true;
          break;
        }
      }
      if (!ended) kept.push(0);
      const pg =
        subquery === null
          ? foldedTypes(type, [otherwise, ...thens], unified.values, kept, unknown)
          : pgTypesOf(subquery);
      return {
        ...pg,
        // Listed when its values are (the decorrelated subquery's, when it is one).
        expr: list(
          {
            op: "case",
            branches: whens.map((when, index) => ({
              when: when.expr,
              then: values[index]?.expr ?? when.expr,
            })),
            otherwise: last?.expr ?? null,
            type,
          },
          listedAll(subquery === null ? [otherwise, ...thens] : [subquery]),
        ),
        nullable: last === null || results.some((result) => result.nullable),
        big: type.kind === "int64" && results.some((result) => result.big),
      };
    }
    case "list":
      throw new PlanningError("A value list is allowed only after IN", "42601");
    case "subquery":
      return requestSubquery({ kind: "scalar", block: expression.block }, scope, state);
    case "exists": {
      const exists = requestSubquery({ kind: "exists", block: expression.block }, scope, state);
      if (!expression.negated) return exists;
      return { expr: { op: "not", arg: exists.expr, type: BOOL }, nullable: false, big: false };
    }
    case "window":
      // The front end moves every allowed window into a windowed source; one left here sits where
      // PostgreSQL forbids it (WHERE, GROUP BY, an aggregate's argument).
      throw new PlanningError("window functions are not allowed here", "42P20");
    case "fts":
      if (scope.fts) return scope.fts(expression, scope);
      throw unsupported("fullTextSearch", "full-text search in this scope");
  }
}
