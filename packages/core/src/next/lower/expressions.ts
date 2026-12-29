import {
  jsonCallSource,
  rewriteSource,
  rowFieldSource,
  rowObjectSource,
  type RewriteForm,
} from "../../engine/json-call-sources.js";
import { isDatePart } from "../../engine/date-part-sources.js";
import { identifierSource } from "../../engine/identifier-sources.js";
import { invalidNumericTarget } from "../../engine/catalog-ddl-sources.js";
/**
 * Front-end expressions (plan/model.ts `Expression`, `Predicate`) to typed IR scalar
 * expressions. Names resolve through a `Scope`; types follow PostgreSQL (lower/coerce.ts).
 */
import type { CatalogView } from "../access/catalog.js";
import {
  explicitCastAllowed,
  NON_STRICT_FUNCTIONS,
  VOLATILE_FUNCTIONS,
  sqlTypeOf,
} from "../ir/functions.js";
import { parseSqlJsonPath } from "../ir/json-path.js";
import type { Collation, ScalarExpr } from "../ir/ir.js";
import { operandsOf } from "../ir/operands.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import type {
  BinaryOperator,
  CompiledQuery,
  Expression,
  PredicateOperator,
} from "../../plan/model.js";
import {
  decorrelatedOriginOf,
  isAggregateCall,
  isUnaryMinus,
  FLOAT_KEY,
  OPERATOR_CHAIN,
  isUnboundedVarcharNode,
  isOrderedSet,
  orderedSetOverError,
} from "../../engine/query.js";
import { intervalArithmeticSource } from "../../engine/interval-arithmetic-sources.js";
import { timestampLiteralSources } from "../../date-value.js";
import { parseDate, parseIntervalFields, timestampFromDate } from "../temporal.js";
import { parseTimestampLiteral } from "./timestamp-literals.js";
import {
  baseType,
  canImplicitlyCast,
  isChar,
  coerce,
  commonType,
  comparisonType,
  listCommonType,
  nameOf,
  noSuchCall,
  operandName,
  rememberOrderCastTag,
  rememberOrderOrigin,
  rememberUnfoldedExpr,
  resolveFunction,
  settle,
  type ParameterTypes,
  type Typed,
  arrayElementType,
  typedAs,
  type Callee,
} from "./coerce.js";
import {
  asColumn,
  caseFunction,
  collatable,
  collatingOf,
  collationOf,
  joinCollations,
  namedCollation,
  NO_COLLATION,
  withCollation,
  type Collated,
  type Collating,
} from "./collation.js";
import { ChainFolder } from "./chains.js";
import {
  lowerDocumentCall,
  lowerJsonbConcat,
  lowerJsonbDelete,
  type Call,
} from "./document-functions.js";
import { lowerArrayCall } from "./array-functions.js";
import { PlanningError, unsupported } from "./errors.js";
import {
  boolLiteral,
  dateLiteral,
  decimalLiteral,
  integerLiteral,
  integerLiteralValue,
  intervalLiteral,
  nullLiteral,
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
    }
  | {
      /** `(a, b) op ANY|ALL (subquery)`; the subquery reads no row of this scope. */
      readonly kind: "rows";
      readonly block: CompiledQuery;
      readonly tests: readonly Collated[];
      readonly cmp: "=" | "<>" | "<" | "<=" | ">" | ">=";
      readonly quantifier: "any" | "all";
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
  /** `clock_timestamp()` was read: one value for all rows is not what PostgreSQL gives. */
  advancingClock?: boolean;
  sequences: boolean;
  /** What the inputs of the expression being lowered give it (`lowerExpression`); undefined
   * outside one. */
  collating?: Collating | undefined;
  /** Set when any expression lowered in the current query block carries a decorrelated origin. */
  sawDecorrelated?: boolean;
  /** ScalarExprs lowered in the current query block carrying an unresolved `__decorrelatedExpr`. */
  decorrelatedExprs?: ScalarExpr[] | undefined;
  /**
   * Subqueries in scopes that cannot attach one (HAVING, grouped select lists, DML
   * expressions): uncorrelated ones become init plans; anything else is refused.
   */
  subquery?(request: SubqueryRequest, scope: Scope): Typed;
}

function requestSubquery(request: SubqueryRequest, scope: Scope, state: ExpressionState): Typed {
  // Expressions inside the subquery are none of this expression's inputs.
  const outer = state.collating;
  state.collating = undefined;
  try {
    if (scope.subquery !== undefined) return scope.subquery(request, scope);
    if (state.subquery !== undefined) return state.subquery(request, scope);
  } finally {
    state.collating = outer;
  }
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
  LOG: "log",
  LOG10: "log10",
  POWER: "power",
  MOD: "mod",
  PI: "pi",
  CBRT: "cbrt",
  DIV: "int_div",
  WIDTH_BUCKET: "width_bucket",
  DEGREES: "degrees",
  RADIANS: "radians",
  SIN: "sin",
  COS: "cos",
  TAN: "tan",
  ASIN: "asin",
  ACOS: "acos",
  ATAN: "atan",
  ATAN2: "atan2",
  GCD: "gcd",
  LCM: "lcm",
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
  INSTR: "strpos",
  LEFT: "left",
  RIGHT: "right",
  STARTS_WITH: "starts_with",
  CONCAT: "concat",
  CONCAT_WS: "concat_ws",
  LPAD: "lpad",
  RPAD: "rpad",
  OVERLAY: "overlay",
  MD5: "md5",
  FORMAT: "format",
  REVERSE: "reverse",
  REPEAT: "repeat",
  INITCAP: "initcap",
  SPLIT_PART: "split_part",
  TRANSLATE: "translate",
  ASCII: "ascii",
  CHR: "chr",
  TO_HEX: "to_hex",
  QUOTE_LITERAL: "quote_literal",
  QUOTE_IDENT: "quote_ident",
  NUM_NONNULLS: "num_nonnulls",
  NUM_NULLS: "num_nulls",
  MINNOW_LIKE_ESCAPE: "like_escape",
  MINNOW_REGEX_MATCH: "regex_match",
  REGEXP_SUBSTR: "regexp_substr",
  REGEXP_REPLACE: "regexp_replace",
  JSON_TYPEOF: "json_typeof",
  JSONB_TYPEOF: "jsonb_typeof",
  JSON_ARRAY_LENGTH: "json_array_length",
  JSONB_ARRAY_LENGTH: "jsonb_array_length",
  JSON_VALUE: "json_value",
  JSON_QUERY: "json_query",
  JSON_EXISTS: "json_exists",
  IS_JSON: "is_json",
  COALESCE: "coalesce",
  NULLIF: "nullif",
  GREATEST: "greatest",
  LEAST: "least",
  DATE_TRUNC: "date_trunc",
  EXTRACT: "extract",
  MAKE_DATE: "make_date",
  MAKE_TIMESTAMP: "make_timestamp",
  AGE: "age",
  TO_CHAR: "to_char",
  TO_DATE: "to_date",
  TO_TIMESTAMP: "to_timestamp",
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

const CONCATENATION: Callee = { kind: "operator", name: "||" };

/**
 * PostgreSQL's names of functions the table has under others. TRIM and EXTRACT have a grammar of
 * their own, which PostgreSQL makes a call of the function in its own schema.
 */
const POSTGRES_NAMES: Readonly<Record<string, string>> = {
  DIV: "div",
  TRIM: "pg_catalog.btrim",
  EXTRACT: "pg_catalog.extract",
};

/** The type a CAST target literal names (`"number-integer"` + `declaredTypeName`, …). */
function castTargetType(
  target: Expression,
  catalog?: import("../access/catalog.js").CatalogView,
): PhysicalType {
  if (target.kind !== "literal" || typeof target.value !== "string")
    throw new PlanningError("Malformed CAST target", "42601");
  const value = target.value;
  const error = invalidNumericTarget(value);
  if (error !== undefined) throw new PlanningError(error.message, error.sqlState);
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
  const numeric = /^numeric:(\d*):(-?\d+)?$/u.exec(value);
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
    // A constant that no JavaScript number holds is a bigint in the result.
    const big = !Number.isSafeInteger(Number(whole));
    if (expr !== null) return { expr, nullable: false, big };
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
  while (operand.kind === "binary" && isUnaryMinus(operand)) {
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
    const parsed = parseDecimalText(String(stripDomainPrefix(operand.value)));
    if (parsed !== null)
      return {
        expr: decimalLiteral(negative ? -parsed.coefficient : parsed.coefficient, parsed.scale),
        nullable: false,
        big: false,
      };
  }
  return null;
}

const DOMAIN_PREFIX = "\u0000minnow-domain:";

function stripDomainPrefix(value: unknown): unknown {
  if (typeof value !== "string" || !value.startsWith(DOMAIN_PREFIX)) return value;
  const body = value.slice(DOMAIN_PREFIX.length);
  const sep = body.indexOf(":");
  if (sep === -1) return value;
  const kind = body.slice(0, sep);
  const rest = body.slice(sep + 1);
  if (kind === "numeric") {
    const colon = rest.indexOf(":");
    return colon === -1 ? rest : rest.slice(colon + 1);
  }
  return rest;
}

function parseNativeInterval(text: string): ScalarExpr {
  const fields = parseIntervalFields(text);
  if (fields === "overflow") throw new PlanningError("interval out of range", "22015");
  return intervalLiteral(fields.months, fields.days, fields.micros);
}

function parseIntervalFromDomainValue(value: unknown): ScalarExpr {
  if (typeof value === "string" && value.startsWith(`${DOMAIN_PREFIX}interval:`)) {
    const body = value.slice(`${DOMAIN_PREFIX}interval:`.length);
    const tagged = /^(-?\d+),(-?\d+),(-?\d+)$/u.exec(body);
    if (tagged !== null) {
      const months = Number(tagged[1]);
      const days = Number(tagged[2]);
      const micros = BigInt(tagged[3] ?? "0");
      if (months < -2147483648 || months > 2147483647 || days < -2147483648 || days > 2147483647)
        throw new PlanningError("interval out of range", "22015");
      return intervalLiteral(months, days, micros);
    }
    return parseNativeInterval(body);
  }
  return parseNativeInterval(String(stripDomainPrefix(value)));
}

/** A DATE constant: the ISO spelling is read here, any other text (and its error) by the cast. */
function dateConstant(text: string): ScalarExpr {
  try {
    return dateLiteral(parseDate(text));
  } catch (error) {
    if (!(error instanceof RangeError)) throw error;
    return { op: "cast", input: textLiteral(text), type: { kind: "date" } };
  }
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
    const text = String(stripDomainPrefix(value));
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
        return { expr: dateConstant(text), nullable: false, big: false };
      case "interval": {
        return { expr: parseIntervalFromDomainValue(value), nullable: false, big: false };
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

/** A JSON_TABLE cell's text as a value of its column: NULL where the type's input refuses it. */
function jsonTableCell(input: Typed, type: PhysicalType, parameters: ParameterTypes): Typed {
  try {
    if (type.kind !== "json" || type.binary) return coerce(input, type, "assignment", parameters);
    const { expr } = coerce(input, { kind: "json", binary: true }, "assignment", parameters);
    const json: ScalarExpr =
      expr.op === "literal"
        ? { op: "literal", type, value: { ...expr.value, type } }
        : { op: "cast", type, input: { op: "cast", type: { kind: "text" }, input: expr } };
    return { expr: json, nullable: false, big: false };
  } catch (error) {
    if (!(error instanceof PlanningError) || !error.sqlState.startsWith("22")) throw error;
    return { expr: nullLiteral(type), nullable: true, big: false };
  }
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
  callee?: Callee,
): Typed {
  if (fn === "nullif") return nullIf(args, state);
  const resolved = resolveFunction(fn, args, state.parameters, callee);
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
  const folded = foldConstant(expr);
  if (folded !== null) rememberUnfoldedExpr(folded, expr);
  const firstKnown =
    (fn === "coalesce" || fn === "greatest" || fn === "least") &&
    resolved.result.kind === "text" &&
    resolved.result.fixed !== true
      ? args.find((arg) => arg.pending === undefined)
      : undefined;
  const preserveVarchar =
    firstKnown?.expr.type.kind === "text" &&
    firstKnown.expr.type.fixed !== true &&
    (firstKnown.varchar === true || firstKnown.expr.type.maxLength !== undefined);
  return {
    expr: folded ?? expr,
    nullable: nullable ?? anyNullable,
    big: resolved.result.kind === "int64" && coerced.some((arg) => arg.big),
    ...(preserveVarchar ? { varchar: true as const } : {}),
  };
}

const callIn =
  (state: ExpressionState): Call =>
  (fn, args, nullable) =>
    callFunction(fn, args, state, nullable);

const INTEGER_FAMILY = new Set(["int2", "int4", "int8"]);
const FLOAT_FAMILY = new Set(["float4", "float8"]);

/**
 * NULLIF(a, b) as PostgreSQL types it (ir/functions.ts `NON_STRICT_FUNCTIONS`): compared in the
 * arguments' common type; the result is the first argument's type when both are integers or both
 * floats (PostgreSQL has cross-type `=` there), else the common type.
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
  const resultType: PhysicalType =
    common.kind === "decimal" && a.pending === undefined && a.expr.type.kind === "decimal"
      ? a.expr.type
      : common.kind === "text" && common.fixed !== true
        ? { kind: "text" }
        : common;
  const call: Typed = {
    expr: {
      op: "call",
      fn: "nullif",
      args: coerced,
      type: resultType,
    },
    nullable: true,
    big: resultType.kind === "int64" && first.big,
  };
  // Widening an integer (or a float4) and back is exact, so the value is the first argument's.
  return sameFamily ? coerce(call, a.expr.type, "explicit", state.parameters) : call;
}

/**
 * Folds integer `add`, `sub`, `mul`, `neg` over integer literals of the call's type when the
 * result fits it (constant folding after overload resolution). Anything that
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

/** The collation of compared operands. */
function compared(values: readonly Collated[]): Collation {
  return collationOf(values, "string comparison");
}

/**
 * Coerces `values` to their common type. Comparison operands (`compared`) use its base type, so a
 * constant compared with a VARCHAR(n) column stays text and is never truncated to n.
 */
function unify(
  values: readonly Typed[],
  state: ExpressionState,
  what: string,
  compared = false,
): Typed[] {
  // Comparison operands name PostgreSQL's operator in their refusal (42883); `what` is it.
  const common = compared
    ? comparisonType(values, state.parameters, what)
    : commonType(values, what);
  const type = compared ? baseType(common) : common;
  // An untyped `$n` compared with CHAR is CHAR (bpchar has its own operators). PostgreSQL's
  // 42P08 for `$1 IN (ch, s)` needs its item-by-item IN rule (transformAExprIn), which Minnow
  // does not have yet.
  const param = compared && isChar(common) ? CHAR : type;
  return values.map((value) =>
    coerce(value, value.pending?.kind === "param" ? param : type, "implicit", state.parameters),
  );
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

/** Whether `expr` reads a column (of any query level: the front end moves an enclosing
 * query's values into the block reading them, so none is told apart here). */
function readsColumn(expr: ScalarExpr): boolean {
  return expr.op === "column" || operandsOf(expr).some(readsColumn);
}

/** The front end's rewrite marks (engine/json-call-sources.ts `RewriteForm`). */
const TRUTH: RewriteForm = 1,
  ARRAY_LIST: RewriteForm = 2,
  NEGATED: RewriteForm = 3;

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

/**
 * A cast to `element[]`. Over an ARRAY constructor the cast is each item's, as PostgreSQL's
 * transformArrayExpr has it: `ARRAY['1']::int[]` reads '1' as an integer, `ARRAY[]::int[]` has a
 * type, and a nested constructor is cast the same way.
 */
function arrayCast(
  operand: Expression,
  element: PhysicalType,
  scope: Scope,
  state: ExpressionState,
): Typed {
  if (element.kind === "json") throw unsupported("function", "ARRAY of json");
  const type: PhysicalType = { kind: "array", element: baseType(element) };
  if (operand.kind === "call" && operand.name === "ARRAY") {
    if (operand.arguments.length === 0)
      return arrayCast({ kind: "literal", value: "{}" }, type.element, scope, state);
    let nested = false;
    const items = operand.arguments.map((item) => {
      const typed =
        item.kind === "call" && item.name === "ARRAY"
          ? arrayCast(item, element, scope, state)
          : lowerExpression(item, scope, state);
      nested ||= typed.pending === undefined && typed.expr.type.kind === "array";
      return typed;
    });
    return {
      expr: {
        op: "call",
        fn: "array_construct",
        args: items.map((item) => arrayItemCast(item, nested ? type : element, state).expr),
        type,
      },
      nullable: false,
      big: false,
    };
  }
  return arrayItemCast(lowerExpression(operand, scope, state), { kind: "array", element }, state);
}

/** An explicit cast, refused here where the executor converts no such array. */
function arrayItemCast(typed: Typed, type: PhysicalType, state: ExpressionState): Typed {
  if (type.kind === "array") {
    const from = typed.pending === undefined ? typed.expr.type : null;
    const base: PhysicalType = { kind: "array", element: baseType(type.element) };
    if (
      !samePhysicalType(type, base) ||
      (from !== null && explicitCastAllowed(from, base) && !canImplicitlyCast(from, base))
    )
      throw unsupported(
        "function",
        `a cast ${from === null ? "" : `from ${operandName(from)} `}to ${operandName(type)}, except over an ARRAY constructor`,
      );
  }
  return coerce(typed, type, "explicit", state.parameters);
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
 * expression. The front end's negation pass rewrites `NOT (x op y)` into `x op' y` and marks the condition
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
    if (left.kind === "list") {
      const tests = left.items.map((item) => lowerExpression(item, scope, state));
      return requestSubquery(
        { kind: "rows", block: right.block, tests, ...quantified },
        scope,
        state,
      );
    }
    const test = lowerExpression(left, scope, state);
    return requestSubquery(
      { kind: "quantified", block: right.block, test, ...quantified },
      scope,
      state,
    );
  }
  if (
    quantified !== undefined &&
    right.kind !== "subquery" &&
    operator !== "IN" &&
    operator !== "NOT IN"
  ) {
    const l = lowerExpression(left, scope, state);
    let r =
      right.kind === "list"
        ? lowerExpression({ kind: "call", name: "ARRAY", arguments: right.items }, scope, state)
        : lowerExpression(right, scope, state);
    if (r.pending?.kind === "param" || r.pending?.kind === "text" || r.pending?.kind === "null") {
      const settledLeft = settle(l, state.parameters);
      const elemType = baseType(settledLeft.expr.type);
      r = coerce(r, { kind: "array", element: elemType }, "implicit", state.parameters);
    }
    if (r.expr.type.kind !== "array")
      throw new PlanningError(
        `op ${quantified.quantifier.toUpperCase()} (array) requires array on right side`,
        "42809",
      );
    const common = comparisonType(
      [l, typedAs(r.expr.type.element)],
      state.parameters,
      quantified.cmp,
    );
    const coercedLeft = coerce(l, common, "implicit", state.parameters);
    const collation = compared([l, r]);
    const args: ScalarExpr[] = [coercedLeft.expr, r.expr, textLiteral(quantified.cmp)];
    if (collation !== null && collation !== "C" && collation !== "default")
      args.push(textLiteral(collation));
    return {
      expr: {
        op: "call",
        fn: quantified.quantifier === "any" ? "array_any" : "array_all",
        args,
        type: BOOL,
      },
      nullable: true,
      big: false,
    };
  }
  const cmp = COMPARISONS[operator];
  if (cmp !== undefined) {
    const l = lowerExpression(left, scope, state);
    const r = lowerExpression(right, scope, state);
    const [a, b] = unify([l, r], state, cmp, true) as [Typed, Typed];
    return {
      expr: {
        op: "compare",
        cmp,
        left: a.expr,
        right: b.expr,
        collation: compared([l, r]),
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
      const [a, b] = unify([l, lowerExpression(right, scope, state)], state, "=", true) as [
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
      // 2-D+ `x = ANY(ARRAY[ARRAY[...], ...])` / `x <> ALL(ARRAY[ARRAY[...], ...])`:
      // the parser rewrites ARRAY[...] to an IN/NOT IN list, so keep the multi-D array intact.
      if (
        array &&
        items.length > 0 &&
        items.every((item) => item.pending === undefined && item.expr.type.kind === "array")
      ) {
        const multiArray = lowerExpression(
          { kind: "call", name: "ARRAY", arguments: right.items },
          scope,
          state,
        );
        const elemType = (multiArray.expr.type as Extract<PhysicalType, { kind: "array" }>).element;
        const common = comparisonType([arg, typedAs(elemType)], state.parameters, cmp);
        const coercedLeft = coerce(arg, common, "implicit", state.parameters);
        const collation = compared([arg, ...items]);
        const args: ScalarExpr[] = [coercedLeft.expr, multiArray.expr, textLiteral(cmp)];
        if (collation !== null && collation !== "C" && collation !== "default")
          args.push(textLiteral(collation));
        return {
          expr: {
            op: "call",
            fn: operator === "IN" ? "array_any" : "array_all",
            args,
            type: BOOL,
          },
          nullable: true,
          big: false,
        };
      }
      const built = array ? arrayItems(items, state, unresolved) : null;
      const list = built?.list ?? items;
      // One operator against the array's element type: its refusal names that type (character
      // varying), not an item's base (text).
      if (built !== null) comparisonType([arg, typedAs(built.element)], state.parameters, cmp);
      // PostgreSQL (transformAExprIn): one comparison with the list in the list's common type;
      // without one, each item compared on its own, OR-ed (AND-ed for NOT IN) in list order, so
      // an item without an operator is that pair's 42883 ("operator does not exist").
      // PostgreSQL also compares an item that reads a column of this query on its own when a
      // common type exists; Minnow does not yet.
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
            collation: compared([arg, ...items]),
            type: BOOL,
          },
          nullable: left.nullable || each.some((item) => item.nullable),
          big: false,
        };
      }
      // An untyped NULL beside a column: each comparison types its own operands, so
      // `NULL IN (id, 'x')` never reads 'x' as an integer. The constants, when there are more
      // than one, are still one array of their common type (`NULL IN (id, 1, 'x')` is 22P02).
      const alone = !array && arg.pending?.kind === "null" && items.length > 1;
      if (alone || (!array && !hasCommonType([arg, ...items]))) {
        const constants = alone ? items.filter((item) => !readsColumn(item.expr)) : [];
        const shared = constants.length > 1 ? listCommonType([arg, ...constants]) : null;
        const each = items.map((listed) => {
          const item =
            shared !== null && constants.includes(listed)
              ? coerce(listed, shared, "implicit", state.parameters)
              : listed;
          const [a, b] = unify([arg, item], state, cmp, true) as [Typed, Typed];
          const collation = compared([arg, item]);
          return {
            expr: (alone
              ? {
                  op: "inList",
                  negated: operator === "NOT IN",
                  arg: a.expr,
                  list: [b.expr],
                  collation,
                  type: BOOL,
                }
              : {
                  op: "compare",
                  cmp,
                  left: a.expr,
                  right: b.expr,
                  collation,
                  type: BOOL,
                }) satisfies ScalarExpr,
            nullable: a.nullable || b.nullable,
          };
        });
        return {
          expr: { op: operator === "IN" ? "or" : "and", args: each.map((c) => c.expr), type: BOOL },
          nullable: each.some((c) => c.nullable),
          big: false,
        };
      }
      const [first, ...rest] = unify([arg, ...list], state, cmp, true);
      if (first === undefined) throw new PlanningError("IN needs a value", "42601");
      return {
        expr: {
          op: "inList",
          negated: operator === "NOT IN",
          arg: first.expr,
          list: rest.map((item) => item.expr),
          collation: compared([arg, ...items]),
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
          collation: compared([arg, pattern]),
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
  if (expression.kind === "column") {
    const field = rowFieldSource(expression);
    if (field !== undefined) {
      const value = scope.rowField?.(field.qualifier, field.ordinal);
      if (value?.record) return value;
    } else {
      const source = identifierSource(expression);
      const dot = expression.reference.indexOf(".");
      const value =
        scope.columnParts !== undefined
          ? source !== undefined
            ? scope.columnParts(source.parts)
            : dot !== -1
              ? scope.columnParts([
                  expression.reference.slice(0, dot),
                  expression.reference.slice(dot + 1),
                ])
              : scope.column(expression.reference)
          : scope.column(expression.reference);
      if (value?.record) return value;
    }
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
  const presence =
    jsonCallSource(expression) === "ROW_OBJECT" && field?.kind === "column"
      ? (scope.rowPresence?.(
          rowObjectSource(expression) ?? field.reference.slice(0, field.reference.indexOf(".")),
        ) ?? {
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
      // `ts + INTERVAL … - INTERVAL …` is one call inside the other, the first step innermost.
      const steps: Array<NonNullable<ReturnType<typeof intervalArithmeticSource>>> = [];
      let first: Expression = expression;
      while (
        first.kind === "call" &&
        first.name === "DATE_ADD" &&
        (first === expression ||
          (scope.match?.(first) === undefined && decorrelatedOriginOf(first) === undefined))
      ) {
        const [value, , elapsed]: readonly Expression[] = first.arguments;
        const source = elapsed === undefined ? undefined : intervalArithmeticSource(elapsed);
        if (source === undefined || value === undefined)
          throw unsupported("function", "date_add without operator provenance");
        steps.push(source);
        first = value;
      }
      steps.reverse();
      return applySteps(lowerExpression(first, scope, state), steps, (value, step) =>
        callFunction(
          step.subtract ? "sub" : "add",
          [value, { expr: parseNativeInterval(step.text), nullable: false, big: false }],
          state,
        ),
      );
    }
    case "CAST": {
      const [operand, target] = args;
      if (operand === undefined || target === undefined)
        throw new PlanningError("Malformed CAST", "42601");
      const type = castTargetType(target, state.catalog),
        input = lowerExpression(operand, scope, state);
      if (target.kind === "literal" && target.jsonTable === true)
        return jsonTableCell(input, type, state.parameters);
      // enum_out can change after a label rename. Assignment coercion is distinct:
      // PostgreSQL permits a generated TEXT column assigned an enum expression.
      if (input.expr.type.kind === "enum" && type.kind === "text") state.stable = true;
      const targetIsVarchar =
        type.kind === "text" &&
        type.fixed !== true &&
        (type.maxLength !== undefined || isUnboundedVarcharNode(target));
      const targetIsPlainText =
        type.kind === "text" &&
        type.fixed !== true &&
        type.maxLength === undefined &&
        !isUnboundedVarcharNode(target);
      const inputIsVarchar =
        input.pending === undefined &&
        input.expr.type.kind === "text" &&
        input.expr.type.fixed !== true &&
        (input.varchar === true || input.expr.type.maxLength !== undefined);
      const result = coerce(input, type, "explicit", state.parameters);
      if (targetIsVarchar) {
        if (type.maxLength === undefined) {
          if (inputIsVarchar && input.expr.type.maxLength === undefined) {
            return { ...result, varchar: true };
          }
          const expr = result.expr === input.expr ? { ...result.expr } : result.expr;
          rememberOrderCastTag(
            expr,
            "varchar",
            input.pending === undefined ? input.expr : undefined,
          );
          return { ...result, expr, varchar: true };
        }
        return { ...result, varchar: true };
      }
      if (targetIsPlainText) {
        if (inputIsVarchar) {
          const expr = result.expr === input.expr ? { ...result.expr } : result.expr;
          rememberOrderCastTag(expr, "text", input.expr);
          const { varchar: _ignored, ...plain } = result;
          void _ignored;
          return { ...plain, expr };
        }
        if (result.varchar === true) {
          const { varchar: _ignored, ...plain } = result;
          void _ignored;
          return plain;
        }
      }
      return result;
    }
    case "MINNOW_ARRAY_CAST": {
      const [operand, target] = args;
      if (operand === undefined || target === undefined)
        throw new PlanningError("Malformed CAST", "42601");
      return arrayCast(operand, castTargetType(target, state.catalog), scope, state);
    }
    case "ARRAY": {
      if (args.length === 0)
        throw new PlanningError("cannot determine type of empty array", "42P18");
      const unresolved = new Set<Typed>();
      const loweredItems = args.map((item) => {
        const typed = lowerExpression(item, scope, state);
        if (typed.pending?.kind === "param" && state.parameters.type(typed.pending.index) === null)
          unresolved.add(typed);
        return typed;
      });
      if (
        loweredItems.every((item) => item.pending === undefined && item.expr.type.kind === "array")
      ) {
        const elementTypes = loweredItems.map((item) =>
          typedAs((item.expr.type as Extract<PhysicalType, { kind: "array" }>).element),
        );
        const commonElem = baseType(commonType(elementTypes, "ARRAY"));
        const arrayType: PhysicalType = { kind: "array", element: commonElem };
        const coercedSubs = loweredItems.map((item) =>
          coerce(item, arrayType, "implicit", state.parameters),
        );
        return {
          expr: {
            op: "call",
            fn: "array_construct",
            args: coercedSubs.map((item) => item.expr),
            type: arrayType,
          },
          nullable: false,
          big: false,
        };
      }
      const built = arrayItems(loweredItems, state, unresolved);
      const element = baseType(built.element);
      if (element.kind === "json" || element.kind === "array")
        throw unsupported("function", `ARRAY of ${element.kind}`);
      return {
        expr: {
          op: "call",
          fn: "array_construct",
          args: built.list.map((item) => item.expr),
          type: { kind: "array", element },
        },
        nullable: false,
        big: false,
      };
    }
    case "MINNOW_ARRAY_AT": {
      const [arrExpr, idxExpr] = args;
      if (arrExpr === undefined || idxExpr === undefined)
        throw new PlanningError("Malformed array subscript", "42601");
      if (arrExpr.kind === "call" && arrExpr.name === "MINNOW_ARRAY_AT")
        throw unsupported("function", "multidimensional array subscript");
      const arr = settle(lowerExpression(arrExpr, scope, state), state.parameters);
      if (arr.expr.type.kind !== "array")
        throw new PlanningError(
          `cannot subscript type ${operandName(arr.expr.type)} because it does not support subscripting`,
          "42804",
        );
      const idx = coerce(
        lowerExpression(idxExpr, scope, state),
        { kind: "int32", bits: 32 },
        "assignment",
        state.parameters,
      );
      return {
        expr: {
          op: "call",
          fn: "array_at",
          args: [arr.expr, idx.expr],
          type: arr.expr.type.element,
        },
        nullable: true,
        big: arr.expr.type.element.kind === "int64",
      };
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
    case OPERATOR_CHAIN:
      return lowerChain(args, scope, state);
    case FLOAT_KEY: {
      const [operand] = args;
      if (operand === undefined) throw new PlanningError(`Malformed ${name}`, "42601");
      const key = lowerExpression(operand, scope, state);
      const number = ["int16", "int32", "int64", "decimal"].includes(key.expr.type.kind);
      return number ? coerce(key, { kind: "float64" }, "explicit", state.parameters) : key;
    }
    case "MINNOW_COLLATE": {
      const [operand, collation] = args;
      // The value of a column the front end inlined: its COLLATE is the column's collation.
      if (operand !== undefined && collation === undefined)
        return asColumn(lowerExpression(operand, scope, state));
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
      return withCollation(typed, namedCollation(collation.value));
    }
    case "MINNOW_TIMESTAMP_TEXT": {
      // The front end's rendering wrapper: a zoneless timestamp already renders bare.
      const [operand] = args;
      if (operand === undefined) throw new PlanningError(`Malformed ${name}`, "42601");
      return lowerExpression(operand, scope, state);
    }
    case "MINNOW_TO_CHAR_LOCAL":
      // Front-end wrapper for TO_CHAR over zoneless timestamp; lowering already tracks zoned=false.
      return callFunction(
        "to_char",
        args.map((arg) => lowerExpression(arg, scope, state)),
        state,
      );
    case "CURRENT_TIMESTAMP":
      if (expression.advancingClock === true) state.advancingClock = true;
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
      if (args.length !== 1)
        throw new PlanningError(`${name.toLowerCase()} takes one argument`, "42883");
      let nameArg = args[0];
      while (
        nameArg?.kind === "call" &&
        nameArg.name === "CAST" &&
        nameArg.arguments.length === 2 &&
        nameArg.arguments[1]?.kind === "literal" &&
        (nameArg.arguments[1].value === "enum:regclass" || nameArg.arguments[1].value === "string")
      ) {
        nameArg = nameArg.arguments[0];
      }
      if (nameArg?.kind === "literal" && nameArg.value === null) {
        return {
          expr: nullLiteral({ kind: "int64" }),
          nullable: true,
          big: true,
        };
      }
      if (nameArg?.kind !== "literal" || typeof nameArg.value !== "string")
        throw unsupported("function", `${name} of a computed sequence name`);
      const sequenceName = parseRegclassSequenceName(nameArg.value);
      const sequence =
        sequenceName === null
          ? undefined
          : state.catalog.sequences.find((candidate) => candidate.name === sequenceName);
      if (sequence === undefined)
        throw new PlanningError(
          `relation "${sequenceName ?? nameArg.value}" does not exist`,
          "42P01",
        );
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
  const lowered = args.map((arg) => lowerExpression(arg, scope, state));
  const arrayCall = lowerArrayCall(name, lowered, state.parameters);
  if (arrayCall !== undefined) return arrayCall;
  const document = lowerDocumentCall(name, lowered, state.parameters, callIn(state));
  if (document !== undefined) return document;
  if (name === "MINNOW_DATE_ADD") return dateArithmetic("date_add", lowered, state);
  if (name === "DATE_SUBTRACT") return dateArithmetic("date_subtract", lowered, state);
  const fn = isDatePart(expression) ? "date_part" : FUNCTION_NAMES[name];
  if (fn === undefined) throw unsupported("function", name.toLowerCase());
  const callee: Callee = {
    kind: "function",
    name: fn === "date_part" ? fn : (POSTGRES_NAMES[name] ?? fn),
  };
  if (fn === "date_trunc" || fn === "extract") {
    if (lowered.length === 0) throw new PlanningError(`${fn} needs a field`, "42601");
    return callFunction(fn, lowered, state, undefined, callee);
  }
  if (fn === "concat_ws" || fn === "format") {
    const [first, ...rest] = lowered;
    if (first === undefined) throw new PlanningError(`${fn} needs an argument`, "42601");
    const text: PhysicalType = { kind: "text" };
    if (first.pending === undefined && !canImplicitlyCast(first.expr.type, text))
      throw noSuchCall({ kind: "function", name: fn }, lowered, state.parameters);
    return callFunction(
      fn,
      [coerce(first, text, "implicit", state.parameters), ...rest],
      state,
      first.nullable,
    );
  }
  if (fn === "json_value" || fn === "json_query" || fn === "json_exists") {
    const pathArg = args[1];
    if (pathArg?.kind === "literal" && typeof pathArg.value === "string") {
      const parsed = parseSqlJsonPath(pathArg.value, name);
      if (!parsed.ok) {
        if (parsed.kind === "unsupported") throw unsupported("function", parsed.message);
        throw new PlanningError(
          parsed.message,
          parsed.kind === "limit" ? "54000" : parsed.kind === "empty" ? "22P02" : "42601",
        );
      }
    }
  }
  if (fn === "quote_literal" && lowered[0] !== undefined && lowered.length === 1)
    // PostgreSQL's quote_literal(anyelement) is quote_literal($1::text).
    return callFunction(
      fn,
      [coerce(lowered[0], { kind: "text" }, "explicit", state.parameters)],
      state,
    );
  if (fn === "concat" || fn === "num_nonnulls" || fn === "num_nulls")
    return callFunction(fn, lowered, state, false);
  if (fn === "regexp_substr" || fn === "json_value" || fn === "json_query")
    return { ...callFunction(fn, lowered, state), nullable: true };
  return callFunction(caseFunction(fn, lowered[0]), lowered, state, undefined, callee);
}

/**
 * `date_add(value, interval)` and `date_subtract(value, interval)`: `value ± interval`, with the
 * value as a TIMESTAMPTZ whatever datetime it is, as PostgreSQL's implicit casts make it.
 */
function dateArithmetic(
  fn: "date_add" | "date_subtract",
  args: readonly Typed[],
  state: ExpressionState,
): Typed {
  const [value, interval, zone] = args;
  const takes = (arg: Typed | undefined, type: PhysicalType): arg is Typed =>
    arg !== undefined && (arg.pending !== undefined || canImplicitlyCast(arg.expr.type, type));
  const instant: PhysicalType = { kind: "timestamp", zoned: true };
  if (!takes(value, instant) || !takes(interval, { kind: "interval" }))
    throw noSuchCall({ kind: "function", name: fn }, args, state.parameters);
  if (zone !== undefined)
    throw new PlanningError(
      `${fn} with a time zone is not supported: every datetime is an instant in UTC`,
      "0A000",
    );
  return callFunction(
    fn === "date_add" ? "add" : "sub",
    [
      coerce(value, instant, "implicit", state.parameters),
      coerce(interval, { kind: "interval" }, "implicit", state.parameters),
    ],
    state,
  );
}

/** One front-end expression as a typed IR expression (pending values stay pending). */
export function lowerExpression(
  expression: Expression,
  scope: Scope,
  state: ExpressionState,
): Collated {
  const outer = state.collating;
  state.collating = undefined;
  let result: Collated;
  try {
    const matched = scope.match?.(expression);
    state.collating = NO_COLLATION;
    result = matched ?? lowerExpressionBody(expression, scope, state);
    // A column, a value computed below (a group key, an aggregate) and a subquery carry their own
    // collation, and COLLATE sets it; any other expression has the one its inputs agree on.
    if (
      state.collating !== NO_COLLATION &&
      matched === undefined &&
      expression.kind !== "column" &&
      expression.kind !== "subquery" &&
      !(expression.kind === "call" && expression.name === "MINNOW_COLLATE")
    )
      result = withCollation(result, collatable(result.expr.type) ? state.collating : NO_COLLATION);
  } finally {
    state.collating = outer;
  }
  if (outer !== undefined) state.collating = joinCollations(outer, collatingOf(result));
  const decorrelated = decorrelatedOriginOf(expression);
  if (decorrelated !== undefined) {
    state.sawDecorrelated = true;
    rememberOrderOrigin(result.expr, { __decorrelatedExpr: decorrelated });
    state.decorrelatedExprs?.push(result.expr);
  }
  return result;
}

/** `left operator right` for the operators above the comparisons. */
function lowerOperator(
  operator: BinaryOperator,
  left: Collated,
  right: Collated,
  state: ExpressionState,
): Collated {
  if (operator === "||") {
    const leftArray = left.expr.type.kind === "array",
      rightArray = right.expr.type.kind === "array";
    if (leftArray || rightArray) {
      const fn =
        (leftArray && rightArray) || left.pending !== undefined || right.pending !== undefined
          ? "array_cat"
          : leftArray
            ? "array_append"
            : "array_prepend";
      try {
        return callFunction(fn, [left, right], state);
      } catch (error) {
        // An element of another type: these are PostgreSQL's operators over anycompatible.
        if (!(error instanceof PlanningError) || error.sqlState !== "42804") throw error;
        throw noSuchCall(CONCATENATION, [left, right], state.parameters);
      }
    }
    // text || anynonarray requires a text/unknown operand. An unknown next
    // to JSONB/BYTEA selects that type's exact || overload, not textcat.
    const textOperand = [left, right].some(
      (v) => v.pending === undefined && v.expr.type.kind === "text",
    );
    const unknownOperand = left.pending !== undefined || right.pending !== undefined;
    if (!textOperand) {
      const document = lowerJsonbConcat(left, right, state.parameters, callIn(state));
      if (document !== undefined) return document;
      if (
        (left.expr.type.kind === "bytes" &&
          (right.expr.type.kind === "bytes" || right.pending !== undefined)) ||
        (right.expr.type.kind === "bytes" && left.pending !== undefined)
      )
        throw unsupported("function", "BYTEA concatenation");
      if (!unknownOperand) throw noSuchCall(CONCATENATION, [left, right], state.parameters);
    }
    const text: PhysicalType = { kind: "text" };
    const asText = (value: Typed) =>
      coerce(value, text, value.pending !== undefined ? "implicit" : "explicit", state.parameters);
    return callFunction("textcat", [asText(left), asText(right)], state);
  }
  if (operator === "-") {
    const document = lowerJsonbDelete(left, right, state.parameters, callIn(state));
    if (document !== undefined) return document;
  }
  const fn = BINARY_FUNCTIONS[operator];
  if (fn === undefined) throw unsupported("function", `the ${operator} operator`);
  return callFunction(fn, [left, right], state, undefined, { kind: "operator", name: operator });
}

/** Steps lowered before a chain is folded: fewer would copy a long chain more often. */
const CHAIN_STEPS = 64;

/** `first` with each step applied to the value so far, folded so that a long chain is not deep. */
function applySteps<Step>(
  first: Collated,
  steps: readonly Step[],
  apply: (value: Collated, step: Step) => Collated,
): Collated {
  const folder = new ChainFolder();
  let value = first;
  for (const [index, step] of steps.entries()) {
    value = apply(value, step);
    if (index % CHAIN_STEPS === CHAIN_STEPS - 1)
      value = { ...value, expr: folder.shallow(value.expr) };
  }
  return steps.length < CHAIN_STEPS ? value : { ...value, expr: folder.finish(value.expr) };
}

/** `a + b - c …`, one flat call for each long chain (`OPERATOR_CHAIN`). */
function lowerChain(
  [first, ...rest]: readonly Expression[],
  scope: Scope,
  state: ExpressionState,
): Collated {
  if (first === undefined) throw new PlanningError("Malformed operator chain", "42601");
  const steps: Array<readonly [BinaryOperator, Expression]> = [];
  for (let index = 0; index + 1 < rest.length; index += 2) {
    const [operator, operand] = [rest[index], rest[index + 1]];
    if (operator?.kind !== "literal" || operand === undefined)
      throw new PlanningError("Malformed operator chain", "42601");
    steps.push([operator.value as BinaryOperator, operand]);
  }
  return applySteps(lowerExpression(first, scope, state), steps, (value, [operator, operand]) =>
    lowerOperator(operator, value, lowerExpression(operand, scope, state), state),
  );
}

function lowerExpressionBody(
  expression: Expression,
  scope: Scope,
  state: ExpressionState,
): Collated {
  switch (expression.kind) {
    case "literal":
      return lowerLiteral(expression);
    case "parameter": {
      // PostgreSQL refuses a placeholder the context has none of (a DEFAULT) before it resolves
      // the operator around it: `DEFAULT -$1` is 42P02, not 42725.
      if (expression.index >= state.parameters.count)
        throw new PlanningError(`There is no parameter $${String(expression.index + 1)}`, "42P02");
      const fixed = state.parameters.type(expression.index);
      if (fixed === null)
        return {
          expr: textLiteral(""),
          nullable: true,
          big: false,
          pending: { kind: "param", index: expression.index },
        };
      return {
        expr: { op: "param", slot: expression.index, type: fixed },
        nullable: true,
        big: fixed.kind === "int64",
      };
    }
    case "column": {
      const field = rowFieldSource(expression);
      const source = identifierSource(expression);
      const dot = expression.reference.indexOf(".");
      const resolved =
        (field === undefined ? undefined : scope.rowField?.(field.qualifier, field.ordinal)) ??
        (scope.columnParts !== undefined
          ? source !== undefined
            ? scope.columnParts(source.parts)
            : dot !== -1
              ? scope.columnParts([
                  expression.reference.slice(0, dot),
                  expression.reference.slice(dot + 1),
                ])
              : scope.column(expression.reference)
          : scope.column(expression.reference));
      if (resolved?.record)
        throw unsupported("function", "composite value outside a JSON consumer");
      if (resolved !== undefined) return resolved;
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
      // PostgreSQL's prefix `-` keeps its operand's type (`-c` of a smallint is a smallint, and
      // 22003 for -32768), where -1 * c would be an integer.
      if (isUnaryMinus(expression))
        return callFunction("neg", [lowerExpression(expression.right, scope, state)], state);
      return lowerOperator(
        expression.operator,
        lowerExpression(expression.left, scope, state),
        lowerExpression(expression.right, scope, state),
        state,
      );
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
      const otherwise =
        expression.otherwise === undefined
          ? null
          : lowerExpression(expression.otherwise, scope, state);
      // PostgreSQL resolves the ELSE result first (transformCaseExpr), then the THEN results.
      // An omitted ELSE is an implicit untyped NULL, which drops numeric/varchar typmods.
      const branchInputs: readonly Typed[] =
        otherwise === null
          ? [
              {
                expr: nullLiteral({ kind: "text" }),
                nullable: true,
                big: false,
                pending: { kind: "null" },
              },
              ...thens,
            ]
          : [otherwise, ...thens];
      const type = commonType(branchInputs, "CASE");
      const ordered = (otherwise === null ? thens : [otherwise, ...thens]).map((value) =>
        coerce(value, type, "implicit", state.parameters),
      );
      const [resolvedElse] = ordered;
      const results =
        otherwise === null || resolvedElse === undefined
          ? ordered
          : [...ordered.slice(1), resolvedElse];
      const values = otherwise === null ? results : results.slice(0, -1);
      const last = otherwise === null ? null : (results.at(-1) ?? null);
      const firstKnownBranch =
        type.kind === "text" && type.fixed !== true
          ? (otherwise === null ? thens : [otherwise, ...thens]).find(
              (branch) => branch.pending === undefined,
            )
          : undefined;
      const caseVarchar =
        firstKnownBranch?.expr.type.kind === "text" &&
        firstKnownBranch.expr.type.fixed !== true &&
        (firstKnownBranch.varchar === true || firstKnownBranch.expr.type.maxLength !== undefined);
      return {
        expr: {
          op: "case",
          branches: whens.map((when, index) => ({
            when: when.expr,
            then: values[index]?.expr ?? when.expr,
          })),
          otherwise: last?.expr ?? null,
          type,
        },
        nullable: last === null || results.some((result) => result.nullable),
        big: type.kind === "int64" && results.some((result) => result.big),
        ...(caseVarchar ? { varchar: true as const } : {}),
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
      if (isOrderedSet(expression.name)) throw orderedSetOverError(expression.name);
      throw new PlanningError("window functions are not allowed here", "42P20");
    case "fts":
      if (scope.fts) return scope.fts(expression, scope);
      throw unsupported("fullTextSearch", "full-text search in this scope");
  }
}

/**
 * Parses PostgreSQL `regclass` identifier syntax for `nextval`/`currval`:
 * optional `public.` schema qualifier, unquoted ASCII lowercasing, and
 * double-quoted case preservation (`""` -> `"`). Returns `null` when a
 * non-`public` schema is named (so the caller raises SQLSTATE 42P01).
 */
function parseRegclassSequenceName(raw: string): string | null {
  const s = raw.trim();
  if (s.length === 0) throw new PlanningError(`invalid name syntax`, "42602");
  const parts: string[] = [];
  let pos = 0;
  const skipWs = (): void => {
    while (pos < s.length && /\s/u.test(s[pos] ?? "")) pos += 1;
  };
  for (;;) {
    skipWs();
    if (pos >= s.length) throw new PlanningError(`invalid name syntax`, "42602");
    if (s[pos] === '"') {
      pos += 1;
      let ident = "";
      let closed = false;
      while (pos < s.length) {
        const ch = s[pos] ?? "";
        if (ch === '"') {
          if (s[pos + 1] === '"') {
            ident += '"';
            pos += 2;
            continue;
          }
          pos += 1;
          closed = true;
          break;
        }
        ident += ch;
        pos += 1;
      }
      if (!closed) throw new PlanningError(`invalid name syntax`, "42602");
      if (ident.length === 0) throw new PlanningError(`relation "" does not exist`, "42P01");
      parts.push(ident);
    } else {
      const start = pos;
      while (pos < s.length && s[pos] !== "." && s[pos] !== '"' && !/\s/u.test(s[pos] ?? "")) {
        pos += 1;
      }
      if (pos === start) throw new PlanningError(`invalid name syntax`, "42602");
      parts.push(s.slice(start, pos).toLowerCase());
    }
    skipWs();
    if (pos >= s.length) break;
    if (s[pos] === ".") {
      pos += 1;
      continue;
    }
    throw new PlanningError(`invalid name syntax`, "42602");
  }
  if (parts.length === 1) return parts[0] ?? null;
  if (parts.length === 2) {
    const [schema, name] = parts;
    return schema === "public" ? (name ?? null) : null;
  }
  if (parts.length === 3) {
    throw new PlanningError(`cross-database references are not implemented: ${raw}`, "0A000");
  }
  throw new PlanningError(`improper qualified name (too many dotted names): ${raw}`, "42602");
}
