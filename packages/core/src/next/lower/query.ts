/**
 * Query blocks (plan/model.ts `CompiledQuery`, after the front-end passes) to relational IR:
 * the FROM clause and WHERE (lower/from.ts), GROUP BY with
 * aggregates and HAVING, the select list, ORDER BY, LIMIT / OFFSET.
 *
 * The FROM clause (sources, joins and their order, subqueries) is lower/from.ts.
 */
import { isMinted, mint, NUL } from "../../engine/minted-names.js";
import { identifierSource } from "../../engine/identifier-sources.js";
import { strongestRowLock } from "../../engine/row-locking.js";
import {
  rowFieldSource,
  rowOutputName,
  jsonCallSource,
  rewriteSource,
} from "../../engine/json-call-sources.js";
import { needsTypeAnalysis } from "../../engine/catalog-ddl-sources.js";
import type {
  AggregateCall,
  AggregateFn,
  Bound,
  Rel,
  ScalarExpr,
  SortKey,
  VarianceFn,
} from "../ir/ir.js";
import { aggregateArgument, aggregateResult } from "../ir/functions.js";
import type { PhysicalType } from "../types.js";
import {
  discardedExistsOf,
  isOfExists,
  hasExplicitSourceAlias,
  isAggregateCall,
  hasDeferredDistinctOrderError,
  isAnonymousExpressionItem,
  isNonOutputOrderColumn,
  isResolvedOrderTarget,
  isSyntheticDistinctSource,
  markAnonymousExpressionItem,
  orderVisibleOriginalAlias,
  parseQuantified,
  planningWorkStats,
  renamedOrderTargetsOf,
} from "../../engine/query.js";
import { encodeQueryIdentity } from "../../engine/query-identity.js";
import type { CompiledQuery, Expression } from "../../plan/model.js";
import {
  ambiguousCall,
  canImplicitlyCast,
  canonicalizeRelForOrder,
  coerce,
  lazyOrderOrigin,
  noSuchCall,
  orderOriginOf,
  rememberOrderCastTag,
  rememberOrderOrigin,
  requireKeyType,
  sameOrderExpression,
  settle,
  type Typed,
} from "./coerce.js";
import { PlanningError, unsupported } from "./errors.js";
import { nullLiteral } from "./literals.js";
import {
  asBool,
  lowerPredicate,
  lowerExpression,
  lowerJsonValue,
  type Scope,
} from "./expressions.js";
import {
  collatable,
  collatingOf,
  collationFields,
  joinCollations,
  keyCollation,
  NO_COLLATION,
  sortCollation,
  type Collated,
  type Collating,
} from "./collation.js";
import {
  addSums,
  exactVariance,
  exactVarianceInput,
  signed,
  square,
  varianceOf,
} from "./variance.js";
import { aggregateOrder, inputSort, sameExpression, type InputOrder } from "./aggregate-order.js";
import { lowerFrom, type FromClause, type OuterResolver } from "./from.js";
import { isPreparedQuery, prepareDecorrelatedOrigin, prepareNestedQuery } from "./frontend.js";
import { ownSpellings } from "./key-spelling.js";
import { arrayTest, rowsForExists } from "./quantified.js";
import {
  andOf,
  at,
  column,
  mapColumns,
  mapOrderOrigin,
  outputColumns,
  PlanBuilder,
  tableHasColumn,
  type LoweredRel,
  type RelColumn,
} from "./plan.js";

export {
  PlanBuilder,
  TableRead,
  andOf,
  outputColumns,
  type LoweredRel,
  type RelColumn,
} from "./plan.js";

/** PostgreSQL's refusal of an aggregate over arguments that no overload takes. */
function noAggregate(name: string, args: readonly Typed[]): PlanningError {
  return noSuchCall({ kind: "function", name }, args);
}

/** A front-end aggregate call as an IR aggregate over the pre-aggregation projection. */
interface AggregateDraft {
  readonly fn: AggregateFn;
  readonly args: readonly Typed[];
  readonly distinct: boolean;
  readonly orderBy: ReadonlyArray<{
    readonly typed: Typed;
    readonly direction: "asc" | "desc";
    readonly nulls: "first" | "last";
    readonly argument?: number;
  }>;
  readonly type: PhysicalType;
  readonly nullable: boolean;
  readonly big: boolean;
  readonly varchar?: true;
  readonly filter?: Typed;
  readonly json?: AggregateCall["json"];
  /** The order the input is fed in, for an aggregate that does not order its own. */
  readonly inputOrder?: InputOrder;
  /** sum(x²) for a variance over the argument x: all rows, or one sign's (DISTINCT). */
  readonly squares?: "all" | "negative" | "other";
}

const INT8: PhysicalType = { kind: "int64" };

/** The collation of an aggregate's result: its arguments', or an ordered set's column's. */
function draftCollation(draft: AggregateDraft): Collating {
  if (!collatable(draft.type)) return NO_COLLATION;
  const inputs =
    draft.fn === "percentile_disc" || draft.fn === "mode"
      ? draft.orderBy.map((order) => order.typed)
      : draft.args;
  return collationFields(
    inputs.reduce<Collating>((all, input) => joinCollations(all, collatingOf(input)), NO_COLLATION),
  );
}

function aggregateDraft(
  expression: Extract<Expression, { kind: "call" }>,
  scope: Scope,
  builder: PlanBuilder,
): AggregateDraft {
  const state = builder.state;
  const name = expression.name;
  const distinct = expression.distinct === true;
  const settleArg = (arg: Expression): Typed =>
    settle(lowerExpression(arg, scope, state), builder.parameters);
  const [first] = expression.arguments;
  if (name === "JSON_ARRAYAGG") {
    const source = jsonCallSource(expression);
    if (!source) throw unsupported("aggregate", "array_agg");
    const object = source.includes("OBJECT_AGG"),
      arity = object ? 2 : 1;
    if (!first) throw new PlanningError("JSON aggregate needs an argument", "42883");
    if (source === "JSON_ARRAYAGG" && distinct)
      throw new PlanningError("JSON_ARRAYAGG DISTINCT is not supported by PostgreSQL", "42601");
    const args = expression.arguments
      .slice(0, arity)
      .map((arg) => settle(lowerJsonValue(arg, scope, state), builder.parameters));
    const binary =
      source.startsWith("JSONB") ||
      (source === "JSON_ARRAYAGG" &&
        args[0]?.expr.type.kind === "json" &&
        args[0].expr.type.binary);
    const fn = object
      ? binary
        ? "jsonb_object_agg"
        : "json_object_agg"
      : binary
        ? "jsonb_agg"
        : "json_agg";
    if (distinct) {
      if (args.some((arg) => arg.expr.type.kind === "json" && !arg.expr.type.binary && !arg.record))
        throw new PlanningError("could not identify an equality operator for type json", "42883");
      const identities = new Set(
        expression.arguments.slice(0, arity).map((arg) => encodeQueryIdentity(arg)),
      );
      if (
        expression.aggregateOrderBy?.some(
          (key) => !identities.has(encodeQueryIdentity(key.expression)),
        )
      )
        throw new PlanningError(
          "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list",
          "42P10",
        );
      if (args.some((arg) => arg.record ?? arg.expr.type.kind === "json"))
        throw unsupported(
          "aggregate",
          "DISTINCT JSONB or composite JSON input (native equality seam pending)",
        );
    }
    const filter = expression.arguments[arity];
    return {
      fn,
      args,
      distinct,
      orderBy: (expression.aggregateOrderBy ?? []).map((order) => ({
        typed: settleArg(order.expression),
        direction: order.direction,
        nulls: order.nulls ?? (order.direction === "desc" ? "first" : "last"),
      })),
      type: { kind: "json", binary },
      nullable: true,
      big: false,
      ...(filter ? { filter: asBool(lowerExpression(filter, scope, state), state) } : {}),
      json: {
        skipNulls: source.endsWith("STRICT") || source === "JSON_ARRAYAGG",
        unique: source.includes("UNIQUE"),
        record: args[0]?.record === true,
      },
    };
  }
  if (name === "COUNT") {
    if (first === undefined || first.kind === "wildcard")
      return {
        fn: "count_star",
        args: [],
        distinct: false,
        orderBy: [],
        type: INT8,
        nullable: false,
        big: false,
      };
    const counted = settleArg(first);
    const order = aggregateOrder(expression, "count", counted, scope, state);
    if (distinct) requireKeyType(counted.expr.type, "equality");
    return {
      fn: "count",
      args: [counted],
      distinct,
      type: INT8,
      nullable: false,
      big: false,
      ...order,
    };
  }
  if (name === "BOOL_AND" || name === "BOOL_OR") {
    const fn = name === "BOOL_AND" ? "bool_and" : "bool_or";
    if (first === undefined) throw new PlanningError(`${fn} needs an argument`, "42601");
    const raw = lowerExpression(first, scope, state);
    const arg =
      raw.pending !== undefined
        ? coerce(raw, { kind: "bool" }, "implicit", builder.parameters)
        : raw;
    const result = aggregateResult(fn, [arg.expr.type]);
    if (result === null) throw noAggregate(fn, [arg]);
    return {
      fn,
      args: [arg],
      distinct,
      type: result,
      nullable: true,
      big: false,
      ...aggregateOrder(expression, fn, arg, scope, state),
    };
  }
  if (name === "PERCENTILE_CONT" || name === "PERCENTILE_DISC" || name === "MODE") {
    const fn =
      name === "MODE" ? "mode" : name === "PERCENTILE_CONT" ? "percentile_cont" : "percentile_disc";
    const [order] = expression.aggregateOrderBy ?? [];
    if (first === undefined || order === undefined || expression.aggregateOrderBy?.length !== 1)
      throw new PlanningError("WITHIN GROUP requires one ordering expression", "42601");
    if (distinct) throw unsupported("aggregate", "ordered-set DISTINCT");
    const input = lowerExpression(first, scope, state);
    let value = input;
    if (fn === "percentile_cont") {
      if (value.expr.type.kind === "interval")
        throw unsupported("aggregate", "interval percentile_cont");
      if (input.pending === undefined && !canImplicitlyCast(input.expr.type, { kind: "float64" }))
        throw noAggregate(fn, [
          ...expression.arguments.slice(1, 2).map((arg) => lowerExpression(arg, scope, state)),
          input,
        ]);
      value = coerce(input, { kind: "float64" }, "implicit", builder.parameters);
    } else value = settle(input, builder.parameters);
    sortCollation(value);
    const args: Typed[] = [];
    if (fn !== "mode") {
      const fraction = expression.arguments[1];
      if (fraction === undefined)
        throw new PlanningError("percentile requires a fraction", "42601");
      const rawFraction = lowerExpression(fraction, scope, state);
      if (rawFraction.expr.type.kind === "array")
        throw unsupported("aggregate", "array percentile fractions");
      if (
        rawFraction.pending === undefined &&
        !canImplicitlyCast(rawFraction.expr.type, { kind: "float64" })
      )
        throw noAggregate(fn, [rawFraction, input]);
      const direct = coerce(rawFraction, { kind: "float64" }, "implicit", builder.parameters);
      // Direct arguments are evaluated once per group, not over the input projection.
      // Correlated/group-key direct arguments require a group scope, which is not wired yet.
      args.push({
        ...direct,
        expr: mapColumns(direct.expr, () => {
          throw unsupported("aggregate", "column-valued ordered-set direct argument");
        }),
      });
    }
    const result = aggregateResult(
      fn,
      args.map((arg) => arg.expr.type),
      value.expr.type,
    );
    if (result === null) throw noAggregate(fn, [...args, value]);
    return {
      fn,
      args,
      distinct: false,
      orderBy: [
        {
          typed: value,
          direction: order.direction,
          nulls: order.nulls ?? (order.direction === "desc" ? "first" : "last"),
        },
      ],
      type: result,
      nullable: true,
      big: fn !== "percentile_cont" && value.big,
      ...(fn !== "percentile_cont" && value.varchar ? { varchar: true as const } : {}),
    };
  }
  if (first === undefined)
    throw new PlanningError(`${name.toLowerCase()} needs an argument`, "42601");
  const written = lowerExpression(first, scope, state);
  const settled = settle(written, builder.parameters);
  // An argument no overload takes as is casts implicitly to the one that does (sum(time) is
  // sum(interval), as PostgreSQL resolves it).
  const resolved =
    name === "SUM" || name === "AVG"
      ? aggregateArgument(name === "SUM" ? "sum" : "avg", settled.expr.type)
      : null;
  const arg =
    resolved === null || resolved === settled.expr.type
      ? settled
      : coerce(settled, resolved, "implicit", builder.parameters);
  const type = arg.expr.type;
  const ordered = (fn: string) => aggregateOrder(expression, fn, arg, scope, state);
  // An untyped argument could be any of their types: none is the better match.
  const noTotal = (fn: "sum" | "avg") =>
    written.pending !== undefined && settled.expr.type.kind === "text"
      ? ambiguousCall({ kind: "function", name: fn }, [written])
      : noAggregate(fn, [settled]);
  switch (name) {
    case "SUM": {
      // ir/functions.ts AGGREGATES types every aggregate.
      const result = aggregateResult("sum", [type]);
      if (result === null) throw noTotal("sum");
      // SUM(int8) is exact and renders bigint; SUM(int2/int4) renders number.
      return {
        fn: "sum",
        args: [arg],
        distinct,
        type: result,
        nullable: true,
        big: type.kind === "int64",
        ...ordered("sum"),
      };
    }
    case "AVG": {
      const result = aggregateResult("avg", [type]);
      if (result === null) throw noTotal("avg");
      return {
        fn: "avg",
        args: [arg],
        distinct,
        type: result,
        nullable: true,
        big: false,
        ...ordered("avg"),
      };
    }
    case "MIN":
    case "MAX": {
      const fn = name === "MIN" ? "min" : "max";
      // PostgreSQL has no min / max over bool, json, jsonb or uuid (42883). Numeric drops its
      // typmod (numeric(p,s) -> numeric) and varchar resolves to min/max(text).
      const result = aggregateResult(fn, [type]);
      if (result === null) throw noAggregate(fn, [settled]);
      const outType: PhysicalType =
        type.kind === "decimal" || (type.kind === "text" && type.fixed !== true)
          ? result
          : type.kind === "text" && type.fixed === true
            ? { kind: "text", fixed: true }
            : type;
      return {
        fn,
        args: [arg],
        distinct,
        type: outType,
        nullable: true,
        big: arg.big,
        ...ordered(fn),
      };
    }
    case "STRING_AGG": {
      const [, separator] = expression.arguments;
      if (separator === undefined) throw new PlanningError("string_agg needs a delimiter", "42601");
      const text: PhysicalType = type.kind === "bytes" ? type : { kind: "text" };
      const between = lowerExpression(separator, scope, state);
      if (
        [arg, between].some(
          (typed) => typed.pending === undefined && !canImplicitlyCast(typed.expr.type, text),
        )
      )
        throw noAggregate("string_agg", [written, between]);
      const value = coerce(arg, text, "implicit", builder.parameters);
      const delimiter = coerce(between, text, "implicit", builder.parameters);
      const orderBy = (expression.aggregateOrderBy ?? []).map((order) => ({
        typed: settleArg(order.expression),
        argument: expression.arguments
          .slice(0, 2)
          .findIndex((a) => encodeQueryIdentity(a) === encodeQueryIdentity(order.expression)),
        direction: order.direction,
        nulls: order.nulls ?? (order.direction === "desc" ? ("first" as const) : ("last" as const)),
      }));
      return {
        fn: "string_agg",
        args: [value, delimiter],
        ...(expression.arguments[2]
          ? { filter: asBool(lowerExpression(expression.arguments[2], scope, state), state) }
          : {}),
        distinct,
        orderBy,
        type: text,
        nullable: true,
        big: false,
      };
    }
    case "MINNOW_SINGLE_VALUE":
      return {
        fn: "single_value",
        args: [arg],
        ...(expression.arguments[1]
          ? { filter: asBool(lowerExpression(expression.arguments[1], scope, state), state) }
          : {}),
        distinct: false,
        orderBy: [],
        type,
        nullable: true,
        big: arg.big,
      };
    default:
      throw unsupported("aggregate", name.toLowerCase());
  }
}

/** The front end spells ARRAY_AGG as a JSON aggregate inside `MINNOW_ARRAY_FROM_JSON`; this
 * recovers the typed aggregate. */
function arrayAggregate(expression: Expression): Extract<Expression, { kind: "call" }> | null {
  if (expression.kind !== "call" || expression.name !== "MINNOW_ARRAY_FROM_JSON") return null;
  const call = expression.arguments[0],
    wrapped = call?.kind === "call" ? call.arguments[0] : undefined;
  return call?.kind === "call" &&
    call.name === "JSON_ARRAYAGG" &&
    wrapped?.kind === "call" &&
    wrapped.name === "MINNOW_ARRAY_ELEMENT"
    ? call
    : null;
}
function arrayDraft(
  call: Extract<Expression, { kind: "call" }>,
  scope: Scope,
  builder: PlanBuilder,
): AggregateDraft {
  const wrapped = call.arguments[0],
    arg = wrapped?.kind === "call" ? wrapped.arguments[0] : undefined;
  if (!arg) throw new PlanningError("array_agg needs an argument", "42883");
  const value = settle(lowerExpression(arg, scope, builder.state), builder.parameters);
  const type = aggregateResult("array_agg", [value.expr.type]);
  if (!type) throw new PlanningError("array_agg type", "42883");
  const filter = call.arguments[1];
  return {
    fn: "array_agg",
    args: [value],
    type,
    nullable: true,
    big: false,
    distinct: call.distinct === true,
    ...(filter
      ? { filter: asBool(lowerExpression(filter, scope, builder.state), builder.state) }
      : {}),
    orderBy: (call.aggregateOrderBy ?? []).map((k) => ({
      typed: settle(lowerExpression(k.expression, scope, builder.state), builder.parameters),
      argument: encodeQueryIdentity(arg) === encodeQueryIdentity(k.expression) ? 0 : -1,
      direction: k.direction,
      nulls: k.nulls ?? (k.direction === "desc" ? ("first" as const) : ("last" as const)),
    })),
  };
}

/** PostgreSQL evaluates FILTER before either arguments or aggregate-local ordering keys. */
function filteredArgument(value: Typed, filter: Typed | undefined): Typed {
  if (!filter) return value;
  return {
    ...value,
    nullable: true,
    expr: {
      op: "case",
      branches: [{ when: filter.expr, then: value.expr }],
      otherwise: null,
      type: value.expr.type,
    },
  };
}

/** Outer correlation parameter slots active during `validateDiscardedExists` lowering. */
const validationOuterSlots = new WeakMap<PlanBuilder, ReadonlySet<number>>();

function scanAggregateSources(
  expr: ScalarExpr,
  outerSlots: ReadonlySet<number>,
  found: { inner: boolean; outer: boolean },
): void {
  switch (expr.op) {
    case "column":
      found.inner = true;
      return;
    case "param":
      if (outerSlots.has(expr.slot)) found.outer = true;
      return;
    case "literal":
      return;
    case "cast":
      scanAggregateSources(expr.input, outerSlots, found);
      return;
    case "call":
    case "and":
    case "or":
      for (const arg of expr.args) scanAggregateSources(arg, outerSlots, found);
      return;
    case "compare":
    case "distinctFrom":
      scanAggregateSources(expr.left, outerSlots, found);
      scanAggregateSources(expr.right, outerSlots, found);
      return;
    case "not":
    case "isNull":
      scanAggregateSources(expr.arg, outerSlots, found);
      return;
    case "case":
      for (const branch of expr.branches) {
        scanAggregateSources(branch.when, outerSlots, found);
        scanAggregateSources(branch.then, outerSlots, found);
      }
      if (expr.otherwise !== null) scanAggregateSources(expr.otherwise, outerSlots, found);
      return;
    case "inList":
      scanAggregateSources(expr.arg, outerSlots, found);
      for (const item of expr.list) scanAggregateSources(item, outerSlots, found);
      return;
    case "like":
      scanAggregateSources(expr.arg, outerSlots, found);
      scanAggregateSources(expr.pattern, outerSlots, found);
      return;
  }
}

/**
 * In PostgreSQL, an aggregate whose arguments/FILTER/ORDER BY reference only outer-query columns
 * (and zero inner columns) belongs to the outer query level and is forbidden inside WHERE (42803).
 */
function rejectOuterOnlyAggregate(draft: AggregateDraft, builder: PlanBuilder): void {
  const outerSlots = validationOuterSlots.get(builder);
  if (outerSlots === undefined || outerSlots.size === 0) return;
  const found = { inner: false, outer: false };
  for (const arg of draft.args) scanAggregateSources(arg.expr, outerSlots, found);
  if (draft.filter !== undefined) scanAggregateSources(draft.filter.expr, outerSlots, found);
  for (const key of draft.orderBy) scanAggregateSources(key.typed.expr, outerSlots, found);
  if (found.outer && !found.inner) {
    throw new PlanningError("aggregate functions are not allowed in WHERE", "42803");
  }
}

/** The output of a block's GROUP BY: keys first, then aggregates. */
class Grouping {
  readonly keys: Typed[] = [];
  readonly #keyIdentities = new Map<string, number>();
  /** Source column positions of keys that are plain columns. */
  readonly #keyColumns = new Map<number, number>();
  readonly aggregates: AggregateDraft[] = [];
  readonly #aggregateIdentities = new Map<string, number>();
  readonly #aggregateExprs: Array<{ readonly expr: ScalarExpr; readonly draft: AggregateDraft }> =
    [];

  constructor(
    { groupBy, select }: Pick<CompiledQuery, "groupBy" | "select">,
    readonly source: Scope,
    readonly builder: PlanBuilder,
  ) {
    // A key that a subquery rewrite added has a minted name. PostgreSQL has no such key: the
    // comparison the rewrite stands for names the missing operator.
    const added = new Set(
      select.flatMap((item) =>
        isMinted(item.alias) ? [encodeQueryIdentity(item.expression)] : [],
      ),
    );
    for (const expression of groupBy) {
      const identity = encodeQueryIdentity(expression);
      if (this.#keyIdentities.has(identity)) continue;
      const typed = settle(lowerExpression(expression, source, builder.state), builder.parameters);
      if (!added.has(identity)) keyCollation(typed.expr.type, collatingOf(typed), "equality");
      const existingPosition = this.keys.findIndex((prev) =>
        sameOrderExpression(prev.expr, typed.expr),
      );
      if (existingPosition !== -1) {
        this.#keyIdentities.set(identity, existingPosition);
        continue;
      }
      const position = this.keys.length;
      this.keys.push(typed);
      this.#keyIdentities.set(identity, position);
      if (typed.expr.op === "column" && !this.#keyColumns.has(typed.expr.index)) {
        this.#keyColumns.set(typed.expr.index, position);
      }
    }
  }

  #aggregateColumn(position: number): Typed {
    const draft = this.aggregates[position];
    if (draft === undefined) throw new PlanningError("aggregate vanished", "XX000");
    const expr = column(this.keys.length + position, draft.type);
    this.#aggregateExprs.push({ expr, draft });
    rememberOrderOrigin(expr, {
      __agg: draft.fn,
      args: draft.args.map((arg) => arg.expr),
      distinct: draft.distinct,
      filter: draft.filter?.expr,
      orderBy: draft.orderBy.map((o) => ({
        expr: o.typed.expr,
        direction: o.direction,
        nulls: o.nulls,
      })),
      json: draft.json,
    });
    return {
      expr,
      nullable: draft.nullable,
      big: draft.big,
      ...(draft.varchar ? { varchar: true as const } : {}),
      ...draftCollation(draft),
    };
  }

  #add(identity: string, draft: AggregateDraft): void {
    rejectOuterOnlyAggregate(draft, this.builder);
    for (const { typed } of draft.orderBy) requireKeyType(typed.expr.type, "ordering");
    if (draft.distinct)
      for (const arg of draft.args) keyCollation(arg.expr.type, collatingOf(arg), "equality");
    this.#aggregateIdentities.set(identity, this.aggregates.length);
    this.aggregates.push(draft);
  }

  /** A variance: one aggregate over floats, or PostgreSQL's NUMERIC final over exact sums. */
  #variance(fn: VarianceFn, expression: Extract<Expression, { kind: "call" }>): Typed {
    const [first] = expression.arguments;
    if (first === undefined || first.kind === "wildcard" || expression.arguments.length !== 1)
      throw new PlanningError(`function ${fn} takes one argument`, "42883");
    const distinct = expression.distinct === true;
    // One key for every form of the same argument: their sums are shared.
    const key = `variance ${String(distinct)} ${encodeQueryIdentity(first)} ${encodeQueryIdentity(expression.aggregateOrderBy ?? [])}`;
    const place = (part: string): Typed | undefined => {
      const position = this.#aggregateIdentities.get(`${key} ${part}`);
      return position === undefined ? undefined : this.#aggregateColumn(position);
    };
    const own = place(fn);
    if (own !== undefined) return own;
    if (place("count") === undefined) {
      const raw = lowerExpression(first, this.source, this.builder.state);
      // An untyped literal or parameter takes float8, the preferred overload.
      const arg =
        raw.pending === undefined
          ? raw
          : coerce(raw, { kind: "float64" }, "implicit", this.builder.parameters);
      const type = arg.expr.type;
      const draft = {
        args: [arg],
        distinct,
        big: false,
        ...aggregateOrder(expression, fn, arg, this.source, this.builder.state),
      };
      if (!exactVarianceInput(type)) {
        const result = aggregateResult(fn, [type]);
        if (result === null) throw noAggregate(fn, [raw]);
        this.#add(`${key} ${fn}`, { ...draft, fn, type: result, nullable: true });
        return this.#variance(fn, expression);
      }
      this.#add(`${key} count`, { ...draft, fn: "count", type: INT8, nullable: false });
      const total = aggregateResult("sum", [type]);
      if (total === null) throw new PlanningError(`function sum(${type.kind}) vanished`, "XX000");
      this.#add(`${key} sum`, { ...draft, fn: "sum", type: total, nullable: true });
      for (const squares of distinct ? (["negative", "other"] as const) : (["all"] as const))
        this.#add(`${key} ${squares}`, {
          ...draft,
          fn: "sum",
          type: { kind: "decimal", precision: null, scale: null },
          nullable: true,
          squares,
        });
    }
    const part = (name: string): ScalarExpr => {
      const typed = place(name);
      if (typed === undefined) throw new PlanningError("variance sum vanished", "XX000");
      return typed.expr;
    };
    return {
      expr: exactVariance(
        fn,
        part("count"),
        part("sum"),
        distinct ? addSums(part("negative"), part("other")) : part("all"),
      ),
      nullable: true,
      big: false,
    };
  }

  #keyColumn(position: number): Typed {
    const key = this.keys[position];
    if (key === undefined) throw new PlanningError("group key vanished", "XX000");
    return {
      expr: column(position, key.expr.type),
      nullable: key.nullable,
      big: key.big,
      ...(key.varchar ? { varchar: true as const } : {}),
      ...collationFields(collatingOf(key)),
    };
  }

  /** The scope of expressions over the grouped rows (HAVING, the select list, ORDER BY). */
  scope(beforeGroupKeys = false): Scope {
    const match = (expression: Expression): Typed | undefined => {
      const identity = encodeQueryIdentity(expression);
      const key = this.#keyIdentities.get(identity);
      if (key !== undefined) return this.#keyColumn(key);
      const variance = expression.kind === "call" ? varianceOf(expression.name) : undefined;
      if (variance !== undefined && expression.kind === "call")
        return this.#variance(variance, expression);
      const array = arrayAggregate(expression);
      if (!isAggregateCall(expression) && array === null) return undefined;
      let position = this.#aggregateIdentities.get(identity);
      if (position === undefined) {
        position = this.aggregates.length;
        const draft = array
          ? arrayDraft(array, this.source, this.builder)
          : aggregateDraft(
              expression as Extract<Expression, { kind: "call" }>,
              this.source,
              this.builder,
            );
        this.#add(identity, draft);
      }
      return this.#aggregateColumn(position);
    };
    if (beforeGroupKeys) return { ...this.source, match };
    return {
      ...(this.source.rowPresence === undefined
        ? {}
        : {
            rowPresence: (reference: string): Typed => {
              const source = this.source.rowPresence?.(reference);
              if (!source) throw new PlanningError("whole row is not in scope", "42803");
              return {
                ...source,
                expr: mapColumns(source.expr, (index) => {
                  const key = this.#keyColumns.get(index);
                  if (key === undefined)
                    throw new PlanningError("whole row must appear in GROUP BY", "42803");
                  return key;
                }),
              };
            },
          }),
      ...(this.source.rowField === undefined
        ? {}
        : {
            rowField: (qualifier: string, ordinal: number): Typed | undefined => {
              const resolved = this.source.rowField?.(qualifier, ordinal);
              if (resolved === undefined) return undefined;
              const key =
                resolved.expr.op === "column"
                  ? this.#keyColumns.get(resolved.expr.index)
                  : undefined;
              if (key === undefined)
                throw new PlanningError(
                  `column "${qualifier}" must appear in the GROUP BY clause or be used in an aggregate function`,
                  "42803",
                );
              return this.#keyColumn(key);
            },
          }),
      match,
      ...(this.source.knowsQualifier === undefined
        ? {}
        : { knowsQualifier: this.source.knowsQualifier.bind(this.source) }),
      ...(this.source.columnParts === undefined
        ? {}
        : {
            columnParts: (parts: readonly string[]): Typed | undefined => {
              const resolved = this.source.columnParts?.(parts);
              if (resolved === undefined) return undefined;
              if (resolved.expr.op === "param") return resolved;
              const key =
                resolved.expr.op === "column"
                  ? this.#keyColumns.get(resolved.expr.index)
                  : undefined;
              if (key === undefined)
                throw new PlanningError(
                  `column "${parts.join(".")}" must appear in the GROUP BY clause or be used in an aggregate function`,
                  "42803",
                );
              return this.#keyColumn(key);
            },
          }),
      column: (reference) => {
        const resolved = this.source.column(reference);
        if (resolved === undefined) return undefined;
        // Outer correlated columns are bound as parameter slots and are constant per outer row,
        // so PostgreSQL allows them outside GROUP BY (e.g. `SELECT count(*) + t.id`).
        if (resolved.expr.op === "param") return resolved;
        const key =
          resolved.expr.op === "column" ? this.#keyColumns.get(resolved.expr.index) : undefined;
        if (key === undefined)
          throw new PlanningError(
            `column "${reference}" must appear in the GROUP BY clause or be used in an aggregate function`,
            "42803",
          );
        return this.#keyColumn(key);
      },
    };
  }

  /** The projection below the aggregate (keys, then every aggregate argument) and the aggregate. */
  build(input: Rel, remap: (expr: ScalarExpr) => ScalarExpr): LoweredRel {
    for (const { expr, draft } of this.#aggregateExprs) {
      rememberOrderOrigin(expr, {
        __agg: draft.fn,
        args: draft.args.map((arg) => remap(arg.expr)),
        distinct: draft.distinct,
        filter: draft.filter === undefined ? undefined : remap(draft.filter.expr),
        orderBy: draft.orderBy.map((o) => ({
          expr: remap(o.typed.expr),
          direction: o.direction,
          nulls: o.nulls,
        })),
        json: draft.json,
      });
    }
    const exprs: ScalarExpr[] = this.keys.map((key) => remap(key.expr));
    const projected: RelColumn[] = this.keys.map((key, index) => ({
      name: mint("group", index + 1),
      type: key.expr.type,
      nullable: key.nullable,
      big: key.big,
    }));
    // One slot for an argument several aggregates share, so a volatile one is evaluated once.
    const slots = new Map<ScalarExpr, ScalarExpr>();
    const argumentColumn = (typed: Typed): ScalarExpr => {
      const shared = slots.get(typed.expr);
      if (shared !== undefined) return shared;
      const index = exprs.length;
      exprs.push(remap(typed.expr));
      projected.push({
        name: mint("argument", index + 1),
        type: typed.expr.type,
        nullable: typed.nullable,
        big: typed.big,
      });
      const slot = column(index, typed.expr.type);
      slots.set(typed.expr, slot);
      return slot;
    };
    const drafted: AggregateCall[] = this.aggregates.map((draft) => {
      const args = draft.args.map((arg) =>
        draft.fn === "percentile_cont" || draft.fn === "percentile_disc" || draft.fn === "mode"
          ? arg.expr
          : argumentColumn(filteredArgument(arg, draft.filter)),
      );
      return {
        fn: draft.fn,
        args,
        distinct: draft.distinct,
        filter: draft.filter ? argumentColumn(draft.filter) : null,
        ...(draft.json ? { json: draft.json } : {}),
        orderBy: draft.orderBy.map((order): SortKey => {
          const index =
            order.argument !== undefined && order.argument >= 0
              ? order.argument
              : draft.fn === "array_agg" || draft.fn === "string_agg"
                ? draft.args.findIndex((a) => sameExpression(a.expr, order.typed.expr))
                : -1;
          if (
            draft.distinct &&
            (draft.fn === "array_agg" || draft.fn === "string_agg") &&
            index < 0
          )
            throw new PlanningError(
              "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list",
              "42P10",
            );
          return {
            expr:
              index >= 0
                ? (args[index] ?? argumentColumn(filteredArgument(order.typed, draft.filter)))
                : argumentColumn(filteredArgument(order.typed, draft.filter)),
            direction: order.direction,
            nulls: order.nulls,
            collation: sortCollation(order.typed),
          };
        }),
        type: draft.type,
      };
    });
    const sort = inputSort(
      this.aggregates.map((draft) => draft.inputOrder),
      (typed) => {
        // Aggregates ordered by the same expression share its column, and so one sort.
        if (!this.builder.state.volatile)
          for (const [expr, slot] of slots) if (sameExpression(expr, typed.expr)) return slot;
        return argumentColumn(typed);
      },
    );
    let pre: Rel = {
      op: "project",
      id: this.builder.id(),
      input,
      exprs,
      output: outputColumns(projected),
    };
    if (sort !== null)
      pre = {
        op: "sort",
        id: this.builder.id(),
        input: pre,
        keys: sort,
        limit: null,
        offset: null,
        withTies: false,
        output: pre.output,
      };
    // A variance's squares read the argument's slot, in a projection of their own.
    const squared: ScalarExpr[] = [];
    const derive = (expr: ScalarExpr): ScalarExpr =>
      column(exprs.length + squared.push(expr) - 1, expr.type);
    const calls = drafted.map((call, index): AggregateCall => {
      const squares = this.aggregates[index]?.squares;
      const [value] = call.args;
      if (squares === undefined || value === undefined) return call;
      return {
        ...call,
        args: [derive(square(value))],
        filter: squares === "all" ? null : derive(signed(value, squares === "negative")),
      };
    });
    if (squared.length > 0)
      pre = {
        op: "project",
        id: this.builder.id(),
        input: pre,
        exprs: [...exprs.map((expr, index) => column(index, expr.type)), ...squared],
        output: outputColumns([
          ...projected,
          ...squared.map((expr, index) => ({
            name: mint("argument", exprs.length + index + 1),
            type: expr.type,
            nullable: true,
            big: false,
          })),
        ]),
      };
    const columns: RelColumn[] = [
      ...projected.slice(0, this.keys.length),
      ...this.aggregates.map((draft, index) => ({
        name: mint("aggregate", index + 1),
        type: draft.type,
        nullable: draft.nullable,
        big: draft.big,
      })),
    ];
    const grouped: Extract<Rel, { op: "aggregate" }> = {
      op: "aggregate",
      id: this.builder.id(),
      input: pre,
      groupBy: this.keys.map((_, index) => index),
      groupingSets: null,
      aggregates: calls,
      output: outputColumns(columns),
    };
    return { rel: ownSpellings(grouped, this.keys.length, this.builder), columns };
  }
}

function boundOf(
  value: number | undefined,
  parameter: number | undefined,
  builder: PlanBuilder,
): Bound | null {
  if (parameter !== undefined) {
    builder.parameters.fix(parameter, INT8);
    return { kind: "param", slot: parameter };
  }
  return value === undefined ? null : { kind: "const", value };
}

/**
 * Subqueries in scopes that cannot attach an `apply` (HAVING, grouped select lists, DML
 * values, an outer join's ON): an uncorrelated scalar subquery or EXISTS becomes an init plan, and
 * so do the values of an uncorrelated IN / ANY / ALL (lower/quantified.ts). A correlated one, or a
 * row test, is refused there (`correlatedSubquery`).
 */
export function installSubqueries(builder: PlanBuilder): void {
  builder.state.subquery = (request, scope) => {
    const uncorrelated: OuterResolver = Object.assign(
      (reference: string) => {
        if (scope.column(reference) !== undefined)
          throw unsupported(
            "correlatedSubquery",
            "a correlated subquery outside FROM-level expressions",
          );
        return undefined;
      },
      {
        columnParts: (parts: readonly string[]) => {
          const found =
            scope.columnParts !== undefined
              ? scope.columnParts(parts)
              : scope.column(parts.join("."));
          if (found !== undefined)
            throw unsupported(
              "correlatedSubquery",
              "a correlated subquery outside FROM-level expressions",
            );
          return undefined;
        },
      },
    );
    if (request.kind === "rows")
      throw unsupported("correlatedSubquery", "a row IN / ANY / ALL over a subquery here");
    const block = isPreparedQuery(request.block)
      ? request.block
      : prepareNestedQuery(request.block, builder.catalog, builder.ctes, scope);
    const inner = lowerBlock(block, builder, uncorrelated);
    if (request.kind === "quantified") return arrayTest(request, inner, builder);
    const init =
      request.kind === "scalar"
        ? builder.initPlan(inner)
        : builder.existsInitPlan(rowsForExists(inner.rel, block, builder));
    rememberOrderOrigin(
      init.expr,
      lazyOrderOrigin(() => ({
        __subquery: request.kind,
        rel: canonicalizeRelForOrder(inner.rel, new Map()),
        orderMeta: canonicalizeRelForOrder(inner.orderMeta ?? inner.orderExprs, new Map()),
        labels: inner.columns.map((c) => c.label ?? c.name),
      })),
    );
    return init;
  };
}

function firstUnionSelect(block: CompiledQuery | undefined): CompiledQuery["select"] | undefined {
  let member = block;
  while (
    member?.base.union !== undefined &&
    member.select.length === 1 &&
    member.select[0]?.expression.kind === "wildcard"
  ) {
    member = member.base.union.blocks[0];
  }
  return member?.select;
}

/** `*` and `alias.*` select items expanded over the FROM clause's columns. */
export function expandWildcards(
  select: CompiledQuery["select"],
  from: FromClause,
  block: Pick<CompiledQuery, "base" | "joins">,
): CompiledQuery["select"] {
  if (!select.some((item) => item.expression.kind === "wildcard")) return select;
  const sources = [block.base, ...block.joins];
  return select.flatMap((item) => {
    const expression = item.expression;
    if (expression.kind !== "wildcard") return [item];
    if (expression.table !== undefined && from.scope.knowsQualifier?.(expression.table) === false)
      throw new PlanningError(`missing FROM-clause entry for table "${expression.table}"`, "42P01");
    return from.wildcard(expression.table).map((reference) => {
      const idSrc = reference.kind === "column" ? identifierSource(reference) : undefined;
      const dot = reference.kind === "column" ? reference.reference.indexOf(".") : -1;
      const qualifier =
        reference.kind === "column"
          ? idSrc !== undefined && idSrc.parts.length >= 2
            ? idSrc.parts[0]
            : dot > 0
              ? reference.reference.slice(0, dot)
              : undefined
          : undefined;
      const colName =
        reference.kind === "column"
          ? idSrc !== undefined && idSrc.parts.length >= 2
            ? idSrc.parts.slice(1).join(".")
            : dot > 0
              ? reference.reference.slice(dot + 1)
              : reference.reference
          : item.alias;
      const alias = reference.kind === "column" ? colName : item.alias;
      const expanded = { expression: reference, alias };
      if (reference.kind === "column") {
        const src =
          qualifier !== undefined
            ? sources.find((entry) => entry.alias === qualifier)
            : sources.length === 1
              ? sources[0]
              : undefined;
        if (src !== undefined && src.columnAliases === undefined) {
          const srcSelect =
            src.union !== undefined
              ? firstUnionSelect(src.union.blocks[0])
              : src.derived !== undefined
                ? firstUnionSelect(src.derived)
                : src.windowed?.block.select;
          const srcItem = srcSelect?.find(
            (entry) => !isMinted(entry.alias) && entry.alias === colName,
          );
          if (srcItem !== undefined && isAnonymousExpressionItem(srcItem)) {
            markAnonymousExpressionItem(expanded);
          }
        }
      }
      return expanded;
    });
  });
}

/**
 * Binds and typechecks correlated EXISTS blocks whose projections or bodies were rewritten or
 * shortcut by decorrelation, without emitting them into the runtime plan (so runtime errors
 * such as `1/0` stay unevaluated while catalog/type errors like 42703, 42P01, 42883 fire).
 */
function isValidPlainDiscardedExists(block: CompiledQuery, builder: PlanBuilder): boolean {
  if (
    block.joins.length !== 0 ||
    block.predicates.length !== 0 ||
    block.groupBy.length !== 0 ||
    block.having.length !== 0 ||
    block.orderBy.length !== 0 ||
    (block.limit !== undefined && block.limit !== 1) ||
    block.offset !== undefined ||
    block.limitParameter !== undefined ||
    block.offsetParameter !== undefined ||
    (block.limitValidationParameters?.length ?? 0) !== 0 ||
    (block.offsetValidationParameters?.length ?? 0) !== 0 ||
    block.base.derived !== undefined ||
    block.base.union !== undefined ||
    block.base.windowed !== undefined ||
    block.base.recursive !== undefined ||
    block.base.cte !== undefined ||
    block.base.columnAliases !== undefined ||
    block.base.noFrom === true ||
    block.pendingSelectShape !== undefined ||
    block.rowLocking !== undefined ||
    builder.catalogDeclarations !== undefined ||
    needsTypeAnalysis(block)
  ) {
    return false;
  }
  const table = builder.catalog.tableByName(block.base.table);
  if (table === undefined) return false;
  const alias = block.base.alias;
  for (const item of block.select) {
    const expr = item.expression;
    if (expr.kind === "literal") {
      if (
        expr.exactText !== undefined ||
        expr.sqlDomain !== undefined ||
        expr.declaredTypeName !== undefined ||
        (expr.value !== null && typeof expr.value !== "number" && typeof expr.value !== "boolean")
      ) {
        return false;
      }
      continue;
    }
    if (expr.kind === "column") {
      const dot = expr.reference.indexOf(".");
      if (
        dot === -1 ||
        expr.reference.slice(0, dot) !== alias ||
        !tableHasColumn(table, expr.reference.slice(dot + 1))
      ) {
        return false;
      }
      continue;
    }
    return false;
  }
  return true;
}

export function validateDiscardedExists(
  blocks: readonly CompiledQuery[],
  outerScope: Scope,
  builder: PlanBuilder,
  parentOuter?: OuterResolver,
): void {
  if (blocks.length === 0) return;
  planningWorkStats.validateDiscardedExistsBlocks += blocks.length;
  for (const existsBlock of blocks) {
    if (isValidPlainDiscardedExists(existsBlock, builder)) continue;
    const childState = {
      ...builder.state,
      volatile: false,
      sequences: false,
      window: undefined,
    };
    const child = new PlanBuilder(builder.catalog, childState, builder.statistics, builder.costs);
    child.ctes = builder.ctes;
    if (builder.catalogDeclarations !== undefined) {
      child.catalogDeclarations = builder.catalogDeclarations;
    }
    for (const [name, wt] of builder.workTables) child.workTables.set(name, wt);
    // Bind outer correlated columns as typed parameter slots on `child` so `lowerBlock` can build
    // the full relation and typecheck every expression without referencing foreign virtual indices.
    const boundOuter = new Map<string, Typed>();
    const outerSlots = new Set<number>();
    validationOuterSlots.set(child, outerSlots);
    const resolver: OuterResolver = Object.assign(
      (reference: string) => {
        const cached = boundOuter.get(reference);
        if (cached !== undefined) return cached;
        const outerTyped = outerScope.column(reference) ?? parentOuter?.(reference);
        if (outerTyped === undefined) return undefined;
        const slot = child.slot(outerTyped.expr.type);
        outerSlots.add(slot);
        const bound: Typed = {
          ...outerTyped,
          expr: { op: "param", slot, type: outerTyped.expr.type },
        };
        boundOuter.set(reference, bound);
        return bound;
      },
      {
        knowsQualifier: (qualifier: string) =>
          outerScope.knowsQualifier?.(qualifier) === true ||
          parentOuter?.knowsQualifier?.(qualifier) === true,
        columnParts: (parts: readonly string[]) => {
          const key = `${String(parts.length)}${NUL}${parts.join(NUL)}`;
          const cached = boundOuter.get(key);
          if (cached !== undefined) return cached;
          const outerTyped =
            (outerScope.columnParts !== undefined
              ? outerScope.columnParts(parts)
              : outerScope.column(parts.join("."))) ??
            (parentOuter?.columnParts !== undefined
              ? parentOuter.columnParts(parts)
              : parentOuter?.(parts.join(".")));
          if (outerTyped === undefined) return undefined;
          const slot = child.slot(outerTyped.expr.type);
          outerSlots.add(slot);
          const bound: Typed = {
            ...outerTyped,
            expr: { op: "param", slot, type: outerTyped.expr.type },
          };
          boundOuter.set(key, bound);
          return bound;
        },
      },
    );
    lowerBlock(existsBlock, child, resolver);
  }
}

/** One query block as a relation with named output columns. */
export function lowerBlock(
  block: CompiledQuery,
  builder: PlanBuilder,
  outer?: OuterResolver,
  options?: { readonly setOperand?: boolean },
): LoweredRel & { readonly pointRead?: boolean } {
  planningWorkStats.lowerBlockCalls += 1;
  builder.catalogDeclarations?.(block, outer);
  builder.rowLocking = strongestRowLock([builder.rowLocking, block.rowLocking]);
  const diagnostic = needsTypeAnalysis(block);
  if (block.pendingSelectShape !== undefined && !diagnostic)
    throw new PlanningError("unbound select shape", "XX000");
  const state = builder.state;
  const prevSawDecorrelated = state.sawDecorrelated ?? false;
  const prevDecorrelatedExprs = state.decorrelatedExprs;
  state.sawDecorrelated = false;
  state.decorrelatedExprs = [];
  try {
    const lowered = lowerBlockBody(block, builder, outer, options);
    if (isOfExists(block)) builder.selected.add(lowered.rel.id);
    return lowered;
  } finally {
    state.sawDecorrelated = prevSawDecorrelated;
    state.decorrelatedExprs = prevDecorrelatedExprs;
  }
}

function lowerBlockBody(
  block: CompiledQuery,
  builder: PlanBuilder,
  outer?: OuterResolver,
  options?: { readonly setOperand?: boolean },
): LoweredRel & { readonly pointRead?: boolean } {
  const diagnostic = needsTypeAnalysis(block);
  const state = builder.state;
  for (const parameter of block.limitValidationParameters ?? []) {
    builder.parameters.fix(parameter, INT8);
  }
  for (const parameter of block.offsetValidationParameters ?? []) {
    builder.parameters.fix(parameter, INT8);
  }
  // If `assembleOrderByExpressionBlock` wrapped a block only to hide minted `order` columns,
  // lower its inner derived block once: collapse the wrapper completely if deduplication pruned
  // every minted `order` column, otherwise project the visible columns directly without re-lowering.
  if (
    block.base.alias === `${NUL}ordered${NUL}` &&
    block.base.derived !== undefined &&
    block.joins.length === 0 &&
    block.predicates.length === 0 &&
    block.groupBy.length === 0 &&
    block.having.length === 0 &&
    block.orderBy.length === 0 &&
    block.limit === undefined &&
    block.limitParameter === undefined &&
    block.offset === undefined &&
    block.offsetParameter === undefined &&
    discardedExistsOf(block).length === 0 &&
    block.select.every((item) => item.expression.kind === "column")
  ) {
    const inner = lowerBlock(block.base.derived, builder, outer, options);
    const prefix = `${block.base.alias}.`;
    const matches = block.select.map((item) => {
      const expr = item.expression;
      if (expr.kind !== "column") return -1;
      const colName = expr.reference.startsWith(prefix)
        ? expr.reference.slice(prefix.length)
        : expr.reference;
      return inner.columns.findIndex((col) => col.name === colName);
    });
    if (matches.every((idx) => idx >= 0)) {
      const columns: RelColumn[] = matches.map((idx, i) => {
        const col = at(inner.columns, idx);
        const item = at(block.select, i);
        return {
          ...col,
          name: item.alias,
          label: rowOutputName(item) ?? rowOutputName(item.expression) ?? item.alias,
        };
      });
      if (inner.columns.length === block.select.length && matches.every((idx, i) => idx === i)) {
        return { ...inner, columns };
      }
      const projExprs = matches.map((idx) => {
        const col = at(inner.columns, idx);
        const expr = column(idx, col.type);
        const orig = col.orderOrigin;
        if (orig !== undefined) rememberOrderOrigin(expr, orig);
        return expr;
      });
      return {
        rel: {
          op: "project",
          id: builder.id(),
          input: inner.rel,
          exprs: projExprs,
          output: outputColumns(columns),
        },
        columns,
        ...(inner.rows === undefined ? {} : { rows: inner.rows }),
        pointRead: false,
        ...(inner.pending !== undefined
          ? { pending: matches.map((idx) => inner.pending?.[idx]) }
          : {}),
        orderExprs: projExprs,
        orderMeta: {
          exprs: projExprs,
          where: [],
          having: [],
          sources: [
            {
              alias: NUL,
              ...(inner.orderMeta !== undefined || inner.orderExprs !== undefined
                ? { inner: inner.orderMeta ?? inner.orderExprs }
                : {}),
            },
          ],
        },
      };
    }
  }
  const from = lowerFrom(block.base, block.joins, builder, {
    ...(outer === undefined ? {} : { outer }),
    lowerBlock,
  });
  const deferDiscardedAfterWhere = block.sql === "(correlated exists)";
  let validatedDiscarded = false;
  const runDiscardedValidation = (): void => {
    if (validatedDiscarded) return;
    validatedDiscarded = true;
    validateDiscardedExists(discardedExistsOf(block), from.scope, builder, outer);
  };
  if (!deferDiscardedAfterWhere) runDiscardedValidation();
  const source = from.scope;
  const select = expandWildcards(block.select, from, block);
  const baseAlias = (item: (typeof select)[number]): string => {
    const original = orderVisibleOriginalAlias(item);
    if (original !== undefined) return original;
    const sep = item.alias.indexOf(NUL);
    return sep > 0 ? item.alias.slice(0, sep) : item.alias;
  };
  const lowerWhere = () =>
    block.predicates.map((predicate) => asBool(lowerPredicate(predicate, source, state), state));
  const lowerHaving = (scope: Scope) =>
    block.having.map((predicate) => asBool(lowerPredicate(predicate, scope, state), state));
  let where = diagnostic ? null : lowerWhere();
  if (!diagnostic) runDiscardedValidation();
  const grouped =
    block.groupBy.length > 0 ||
    select.some((item) => hasAggregateCall(item.expression)) ||
    block.having.length > 0;
  if (diagnostic && grouped) {
    // PostgreSQL resolves these expressions before analyzing group keys or checking whether
    // columns are grouped. Resolve their types without assigning real aggregate slots yet.
    const scope = new Grouping({ groupBy: [], select: [] }, source, builder).scope(true);
    for (const item of select) lowerJsonValue(item.expression, scope, state);
    where = lowerWhere();
    runDiscardedValidation();
    lowerHaving(scope);
    for (const { expression } of block.orderBy) {
      const isOutputTarget =
        expression.kind === "column" &&
        (renamedOrderTargetsOf(expression) !== undefined ||
          isResolvedOrderTarget(expression) ||
          isMinted(expression.reference) ||
          (!isNonOutputOrderColumn(expression) &&
            select.some(
              (item) =>
                !isAnonymousExpressionItem(item) && baseAlias(item) === expression.reference,
            )));
      if (!isOutputTarget) lowerExpression(expression, scope, state);
    }
  }
  runDiscardedValidation();
  const compareOrderExprList = (
    exprs: ReadonlyArray<ScalarExpr | undefined>,
    resolver?: (expr: Expression) => unknown,
  ): boolean => {
    const first = exprs[0];
    return (
      first !== undefined &&
      exprs.every((cur) => cur !== undefined && sameOrderExpression(first, cur, resolver))
    );
  };
  const syntheticDistinctOrderExprs = isSyntheticDistinctSource(block.base)
    ? (from.sourceOrderMeta[0] as { readonly exprs?: readonly ScalarExpr[] } | undefined)?.exprs
    : undefined;
  if (grouped) {
    const selectAliasIndex = new Map(select.map((item, idx) => [item.alias, idx] as const));
    for (const { expression } of block.orderBy) {
      const renamedTargets = renamedOrderTargetsOf(expression);
      if (expression.kind !== "column" || renamedTargets?.[0] === undefined) {
        continue;
      }
      const targetIndices = renamedTargets.map((alias) => selectAliasIndex.get(alias));
      if (syntheticDistinctOrderExprs !== undefined) {
        const innerTargets = targetIndices.map((idx) =>
          idx === undefined ? undefined : syntheticDistinctOrderExprs[idx],
        );
        if (!compareOrderExprList(innerTargets)) {
          throw new PlanningError(`ORDER BY "${expression.reference}" is ambiguous`, "42702");
        }
        continue;
      }
      const snap = builder.parameters.snapshot();
      const preScope = new Grouping({ groupBy: [], select: [] }, source, builder).scope(true);
      let allSame: boolean;
      try {
        const unstrippedTargets = targetIndices.map((idx) => {
          const item = idx === undefined ? undefined : select[idx];
          if (item === undefined) return undefined;
          return settle(lowerJsonValue(item.expression, preScope, state), builder.parameters).expr;
        });
        allSame = compareOrderExprList(unstrippedTargets);
      } finally {
        builder.parameters.restore(snap);
      }
      if (!allSame) {
        throw new PlanningError(`ORDER BY "${expression.reference}" is ambiguous`, "42702");
      }
    }
  }
  const grouping = grouped ? new Grouping(block, source, builder) : null;
  const outputScope = grouping?.scope() ?? source;
  const groupingSetScope: Scope = {
    ...outputScope,
    match: (expr) => {
      if (rewriteSource(expr) === 5 && expr.kind === "call" && expr.arguments[0] !== undefined) {
        const typed = settle(lowerExpression(expr.arguments[0], source, state), builder.parameters);
        return { expr: nullLiteral(typed.expr.type), nullable: true, big: typed.big };
      }
      return outputScope.match?.(expr);
    },
  };
  const earlyHaving = diagnostic ? null : lowerHaving(outputScope);
  const lowerSelectItem = (item: (typeof select)[number]): Collated => {
    if (
      rewriteSource(item.expression) === 4 &&
      item.expression.kind === "call" &&
      item.expression.arguments[0] !== undefined
    ) {
      return lowerJsonValue(item.expression.arguments[0], groupingSetScope, state);
    }
    return lowerJsonValue(item.expression, outputScope, state);
  };
  // Hidden ORDER BY items appended by `assembleOrderByExpressionBlock` (minted `order` items) are
  // lowered in left-to-right `block.orderBy` order so an earlier ambiguous ORDER BY alias
  // raises 42702 before a later missing ORDER BY column raises 42703 (matching PostgreSQL).
  const isDeferredOrderSelect = (item: (typeof select)[number]): boolean =>
    isMinted(item.alias) && /^\0order \d+\0$/.test(item.alias);
  const raw: Array<Collated | undefined> = select.map((item) =>
    isDeferredOrderSelect(item) ? undefined : lowerSelectItem(item),
  );
  // PostgreSQL analyzes target expressions before WHERE and HAVING. Keep the ordinary
  // execution path's inference order; this order only arbitrates a deferred type error.
  const conjuncts = where ?? lowerWhere();
  const having = earlyHaving ?? lowerHaving(outputScope);
  if (hasDeferredDistinctOrderError(block)) {
    throw new PlanningError(
      "SELECT DISTINCT orders by selected columns or output aliases only",
      "42P10",
    );
  }
  const settleItem = (typed: Collated): { readonly unknown: boolean; readonly item: Collated } => {
    const isUnknown =
      options?.setOperand === true &&
      typed.pending?.kind === "param" &&
      builder.parameters.type(typed.pending.index) === null;
    if (isUnknown) {
      const expr = nullLiteral({ kind: "text" });
      rememberOrderCastTag(expr, "unknown");
      return { unknown: true, item: { expr, nullable: true, big: false } };
    }
    const settled = settle(typed, builder.parameters);
    if (typed.pending !== undefined) rememberOrderCastTag(settled.expr, "unknown");
    return { unknown: false, item: settled };
  };
  const unknown: boolean[] = raw.map(() => false);
  const items: Array<Collated | undefined> = raw.map((typed, index) => {
    if (typed === undefined) return undefined;
    const resolved = settleItem(typed);
    unknown[index] = resolved.unknown;
    return resolved.item;
  });
  const ensureSelectLowered = (index: number): Collated | undefined => {
    if (items[index] !== undefined) return items[index];
    const item = select[index];
    if (item === undefined) return undefined;
    const typed = lowerSelectItem(item);
    raw[index] = typed;
    const resolved = settleItem(typed);
    unknown[index] = resolved.unknown;
    items[index] = resolved.item;
    return resolved.item;
  };
  const names = select.map((item) => item.alias);
  const decorrelatedCache = new Map<Expression, unknown>();
  const savedWorkTables = builder.workTables.size === 0 ? null : [...builder.workTables];
  const resolveDecorrelated = (rawOrigExpr: Expression): unknown => {
    if (decorrelatedCache.has(rawOrigExpr)) return decorrelatedCache.get(rawOrigExpr);
    planningWorkStats.resolveDecorrelatedCalls += 1;
    const origExpr = prepareDecorrelatedOrigin(rawOrigExpr);
    const paramSnapshot = builder.parameters.snapshot();
    const childState = {
      ...builder.state,
      volatile: false,
      sequences: false,
      sawDecorrelated: false,
      decorrelatedExprs: undefined,
      window: undefined,
    };
    const child = new PlanBuilder(builder.catalog, childState, builder.statistics, builder.costs);
    child.ctes = builder.ctes;
    if (savedWorkTables !== null) {
      for (const [name, wt] of savedWorkTables) child.workTables.set(name, wt);
    }
    const boundOuter = new Map<string, { readonly slot: number; readonly typed: Typed }>();
    const slotToOuter = new Map<number, ScalarExpr>();
    const resolveOuterRef = (reference: string): Typed | undefined => {
      const existing = boundOuter.get(reference);
      if (existing !== undefined) {
        return {
          ...existing.typed,
          expr: { op: "param", slot: existing.slot, type: existing.typed.expr.type },
        };
      }
      const outerTyped = source.column(reference) ?? outer?.peek?.(reference) ?? outer?.(reference);
      if (outerTyped === undefined) return undefined;
      const slot = child.slot(outerTyped.expr.type);
      boundOuter.set(reference, { slot, typed: outerTyped });
      slotToOuter.set(slot, outerTyped.expr);
      return {
        ...outerTyped,
        expr: { op: "param", slot, type: outerTyped.expr.type },
      };
    };
    const resolveOuterParts = (parts: readonly string[]): Typed | undefined => {
      const key = `${String(parts.length)}${NUL}${parts.join(NUL)}`;
      const existing = boundOuter.get(key);
      if (existing !== undefined) {
        return {
          ...existing.typed,
          expr: { op: "param", slot: existing.slot, type: existing.typed.expr.type },
        };
      }
      const outerTyped =
        (source.columnParts !== undefined
          ? source.columnParts(parts)
          : source.column(parts.join("."))) ??
        outer?.peekParts?.(parts) ??
        (outer?.columnParts !== undefined
          ? outer.columnParts(parts)
          : (outer?.peek?.(parts.join(".")) ?? outer?.(parts.join("."))));
      if (outerTyped === undefined) return undefined;
      const slot = child.slot(outerTyped.expr.type);
      boundOuter.set(key, { slot, typed: outerTyped });
      slotToOuter.set(slot, outerTyped.expr);
      return {
        ...outerTyped,
        expr: { op: "param", slot, type: outerTyped.expr.type },
      };
    };
    const resolver: OuterResolver = Object.assign(resolveOuterRef, {
      knowsQualifier: (qualifier: string) =>
        source.knowsQualifier?.(qualifier) === true || outer?.knowsQualifier?.(qualifier) === true,
      columnParts: resolveOuterParts,
      peek: resolveOuterRef,
      peekParts: resolveOuterParts,
    });
    let canonical: unknown;
    try {
      if (origExpr.kind === "subquery") {
        const inner = lowerBlock(origExpr.block, child, resolver);
        canonical = {
          __subquery: "scalar",
          rel: canonicalizeRelForOrder(inner.rel, slotToOuter),
          orderMeta: canonicalizeRelForOrder(inner.orderMeta ?? inner.orderExprs, slotToOuter),
          labels: inner.columns.map((c) => c.label ?? c.name),
        };
      } else if (origExpr.kind === "exists") {
        const inner = lowerBlock(origExpr.block, child, resolver);
        const core = {
          __subquery: "exists",
          rel: canonicalizeRelForOrder(inner.rel, slotToOuter),
          orderMeta: canonicalizeRelForOrder(inner.orderMeta ?? inner.orderExprs, slotToOuter),
          labels: inner.columns.map((c) => c.label ?? c.name),
        };
        canonical = origExpr.negated ? { __not: core } : core;
      } else if (origExpr.kind === "condition" && origExpr.right.kind === "subquery") {
        // `(a, b) IN (…)` tests a row: its fields are lowered one by one.
        const tested = (value: Expression) => ({
          __pendingOuter: lowerExpression(value, source, childState).expr,
        });
        const { left } = origExpr;
        const test = left.kind === "list" ? left.items.map(tested) : tested(left);
        const inner = lowerBlock(origExpr.right.block, child, resolver);
        const q = parseQuantified(origExpr.operator);
        const cmp =
          origExpr.operator === "IN"
            ? "="
            : origExpr.operator === "NOT IN"
              ? "<>"
              : (q?.comparison ?? origExpr.operator);
        const quantifier =
          origExpr.operator === "IN"
            ? "any"
            : origExpr.operator === "NOT IN"
              ? "all"
              : (q?.quantifier ?? "any");
        canonical = {
          __subquery: "quantified",
          rel: canonicalizeRelForOrder(inner.rel, slotToOuter),
          orderMeta: canonicalizeRelForOrder(inner.orderMeta ?? inner.orderExprs, slotToOuter),
          labels: inner.columns.map((c) => c.label ?? c.name),
          test,
          cmp,
          quantifier,
        };
      } else {
        canonical = encodeQueryIdentity(origExpr);
      }
    } finally {
      builder.parameters.restore(paramSnapshot);
    }
    decorrelatedCache.set(rawOrigExpr, canonical);
    return canonical;
  };
  // ORDER BY: an output column by name, else an expression over the block's rows (hidden).
  const hidden: Collated[] = [];
  const order: Array<{
    position: number;
    readonly direction: "asc" | "desc";
    readonly nulls: "first" | "last";
    readonly collation: string | null;
  }> = [];
  const orderExprAt = (pos: number): ScalarExpr | undefined =>
    pos < items.length ? items[pos]?.expr : hidden[pos - items.length]?.expr;
  const duplicateOrderTargetsEqual = (targetIndices: readonly number[]): boolean => {
    const firstIdx = targetIndices[0];
    if (firstIdx === undefined || firstIdx === -1) return false;
    if (syntheticDistinctOrderExprs !== undefined) {
      const innerTargets = targetIndices.map((idx) =>
        idx !== -1 ? syntheticDistinctOrderExprs[idx] : undefined,
      );
      const ok = compareOrderExprList(innerTargets, resolveDecorrelated);
      if (ok) ensureSelectLowered(firstIdx);
      return ok;
    }
    const loweredTargets = targetIndices.map((idx) =>
      idx !== -1 ? ensureSelectLowered(idx)?.expr : undefined,
    );
    return compareOrderExprList(loweredTargets, resolveDecorrelated);
  };
  for (const entry of block.orderBy) {
    const expression = entry.expression;
    let position = -1;
    if (expression.kind === "column") {
      const renamedTargets = renamedOrderTargetsOf(expression);
      if (renamedTargets?.[0] !== undefined) {
        const targetIndices = renamedTargets.map((alias) => names.indexOf(alias));
        const firstIdx = targetIndices[0];
        if (
          !duplicateOrderTargetsEqual(targetIndices) ||
          firstIdx === undefined ||
          firstIdx === -1
        ) {
          throw new PlanningError(`ORDER BY "${expression.reference}" is ambiguous`, "42702");
        }
        position = firstIdx;
      } else if (isResolvedOrderTarget(expression) || isMinted(expression.reference)) {
        position = names.indexOf(expression.reference);
        if (position !== -1) ensureSelectLowered(position);
      } else {
        const idSource = identifierSource(expression);
        const isUnqualified =
          idSource !== undefined
            ? idSource.parts.length === 1
            : !expression.reference.includes(".");
        if (
          isUnqualified &&
          rowFieldSource(expression) === undefined &&
          !isNonOutputOrderColumn(expression)
        ) {
          const matches: number[] = [];
          for (let i = 0; i < select.length; i++) {
            const item = select[i];
            if (item === undefined || isAnonymousExpressionItem(item)) continue;
            if (baseAlias(item) === expression.reference) matches.push(i);
          }
          if (matches.length === 1 && matches[0] !== undefined) {
            position = matches[0];
            ensureSelectLowered(position);
          } else if (matches.length > 1 && matches[0] !== undefined) {
            if (!duplicateOrderTargetsEqual(matches)) {
              throw new PlanningError(`ORDER BY "${expression.reference}" is ambiguous`, "42702");
            }
            position = matches[0];
          }
        }
      }
    }
    let collation: string | null;
    if (position === -1) {
      const typed = settle(lowerExpression(expression, outputScope, state), builder.parameters);
      collation = sortCollation(typed);
      const identity = encodeQueryIdentity(expression);
      const existing = select.findIndex(
        (item) => encodeQueryIdentity(item.expression) === identity,
      );
      if (existing !== -1) {
        position = existing;
        ensureSelectLowered(position);
      } else {
        // PostgreSQL addTargetToSortList deduplicates redundant ORDER BY keys unconditionally
        // (keeping the first occurrence, including volatile expressions like `random()`).
        const dupOrder = order.find((prev) => {
          if (prev.collation !== collation) return false;
          const prevExpr = orderExprAt(prev.position);
          return (
            prevExpr !== undefined && sameOrderExpression(prevExpr, typed.expr, resolveDecorrelated)
          );
        });
        if (dupOrder !== undefined) continue;
        position = items.length + hidden.length;
        hidden.push(typed);
      }
    } else {
      const item = items[position];
      collation = item === undefined ? null : sortCollation(item);
      // If this ORDER BY entry targets a synthetic minted `order` hidden item whose lowered
      // expression matches an earlier visible select item (e.g. `SELECT id ... ORDER BY id::int`),
      // reuse the visible select item so the redundant minted `order` column can be pruned.
      const targetItem = select[position];
      const curExpr = orderExprAt(position);
      if (targetItem !== undefined && isDeferredOrderSelect(targetItem) && curExpr !== undefined) {
        for (let i = 0; i < select.length; i++) {
          const candidate = select[i];
          if (candidate === undefined || isDeferredOrderSelect(candidate)) continue;
          const lowered = items[i];
          if (
            lowered !== undefined &&
            sameOrderExpression(lowered.expr, curExpr, resolveDecorrelated) &&
            sortCollation(lowered) === collation
          ) {
            position = i;
            break;
          }
        }
      }
    }
    const curExpr = orderExprAt(position);
    if (
      curExpr !== undefined &&
      order.some((prev) => {
        if (prev.collation !== collation) return false;
        if (prev.position === position) return true;
        const prevExpr = orderExprAt(prev.position);
        return (
          prevExpr !== undefined && sameOrderExpression(prevExpr, curExpr, resolveDecorrelated)
        );
      })
    ) {
      continue;
    }
    order.push({
      position,
      direction: entry.direction,
      nulls: entry.nulls ?? (entry.direction === "desc" ? ("first" as const) : ("last" as const)),
      collation,
    });
  }
  // Prune any synthetic minted `order` select items left unreferenced after ORDER BY deduplication
  // (only when this block owns the ORDER BY — a windowed inner block passes minted `order` items up to
  // its outer wrapper which holds the ORDER BY).
  const usedOrderPositions = new Set(order.map((entry) => entry.position));
  const keptIndices: number[] = [];
  const indexRemap = new Map<number, number>();
  for (let i = 0; i < select.length; i++) {
    const item = select[i];
    if (
      block.orderBy.length > 0 &&
      item !== undefined &&
      isDeferredOrderSelect(item) &&
      !usedOrderPositions.has(i)
    )
      continue;
    indexRemap.set(i, keptIndices.length);
    keptIndices.push(i);
  }
  const keptSelect =
    keptIndices.length === select.length ? select : keptIndices.map((i) => at(select, i));
  const keptNames = keptSelect.map((item) => item.alias);
  if (keptIndices.length !== select.length) {
    for (const entry of order) {
      if (entry.position < select.length) {
        entry.position = indexRemap.get(entry.position) ?? entry.position;
      } else {
        entry.position = keptIndices.length + (entry.position - select.length);
      }
    }
  }
  const finalItems: Collated[] = keptIndices.map((index) => {
    const resolved = ensureSelectLowered(index);
    if (resolved === undefined) throw new PlanningError("select item vanished", "XX000");
    return resolved;
  });
  // Unknown-typed constants and parameters a set operation or an INSERT's columns still resolve.
  // Sorting by a constant settles it as text (PostgreSQL's addTargetToSortList).
  const pending = keptIndices.map((index) => {
    const typed = raw[index];
    const kind = usedOrderPositions.has(index) ? undefined : typed?.pending?.kind;
    return kind === "null" || kind === "text" || unknown[index] === true ? typed : undefined;
  });

  // Assemble bottom-up: every expression is typed, so the FROM clause can be built and its
  // virtual columns mapped to positions.
  // Replace `{ __decorrelatedExpr }` once on the tracked expressions of this block before
  // `from.build` / `remap` / `mapOrderOrigin`, which compose their column index maps lazily onto
  // each `__decorrelatedThunk` without walking the full relation tree.
  const blockDecorrelatedExprs = state.decorrelatedExprs;
  if (blockDecorrelatedExprs !== undefined && blockDecorrelatedExprs.length > 0) {
    for (const s of blockDecorrelatedExprs) {
      const orig = orderOriginOf(s);
      if (orig !== null && typeof orig === "object" && "__decorrelatedExpr" in orig) {
        const origExpr = (orig as { readonly __decorrelatedExpr: Expression }).__decorrelatedExpr;
        rememberOrderOrigin(
          s,
          lazyOrderOrigin(() => resolveDecorrelated(origExpr)),
        );
      }
    }
  }
  const base = from.build(conjuncts);
  const positions = new Map(base.layout.map((index, position) => [index, position]));
  const remapIndex = (index: number): number => {
    const position = positions.get(index);
    if (position === undefined)
      throw new PlanningError(`column ${String(index)} vanished`, "XX000");
    return position;
  };
  const remapOrderIndex = (index: number): number => positions.get(index) ?? index;
  const remap = (expr: ScalarExpr): ScalarExpr => mapColumns(expr, remapIndex);
  let current: LoweredRel = { rel: base.rel, columns: base.columns };
  const projected = [...finalItems, ...hidden];
  const exprs =
    grouping === null
      ? projected.map((item) => remap(item.expr))
      : projected.map((item) => mapOrderOrigin(item.expr, remapOrderIndex) as ScalarExpr);
  const boundHaving = having.map((item) => ({
    ...item,
    expr: mapOrderOrigin(item.expr, remapOrderIndex) as ScalarExpr,
  }));
  if (grouping !== null) {
    const aggregated = grouping.build(current.rel, remap);
    const predicate = andOf(boundHaving);
    current =
      predicate === null
        ? aggregated
        : {
            rel: {
              op: "filter",
              id: builder.id(),
              input: aggregated.rel,
              predicate,
              output: aggregated.rel.output,
            },
            columns: aggregated.columns,
          };
  }
  const columns: RelColumn[] = projected.map((item, index) => ({
    name: keptNames[index] ?? mint("sort", index - keptNames.length + 1),
    ...(keptSelect[index] === undefined
      ? {}
      : {
          label:
            rowOutputName(keptSelect[index]) ??
            rowOutputName(keptSelect[index].expression) ??
            keptSelect[index].alias,
        }),
    type: item.expr.type,
    nullable: item.nullable,
    big: item.big,
    ...(item.varchar ? { varchar: true as const } : {}),
    ...(item.record ? { record: true as const } : {}),
    ...collationFields(collatingOf(item)),
  }));
  current = {
    rel: {
      op: "project",
      id: builder.id(),
      input: current.rel,
      exprs,
      output: outputColumns(columns),
    },
    columns,
  };
  const limit = boundOf(block.limit, block.limitParameter, builder);
  const offset = boundOf(block.offset, block.offsetParameter, builder);
  if (order.length > 0) {
    const keys: SortKey[] = order.map((key) => ({
      expr: column(key.position, columns[key.position]?.type ?? { kind: "text" }),
      direction: key.direction,
      nulls: key.nulls,
      collation: key.collation,
    }));
    current = {
      rel: {
        op: "sort",
        id: builder.id(),
        input: current.rel,
        keys,
        limit,
        offset,
        withTies: block.limitWithTies === true,
        output: current.rel.output,
      },
      columns,
    };
  } else if (limit !== null || offset !== null) {
    if (block.limitWithTies === true)
      throw new PlanningError("WITH TIES requires ORDER BY", "42601");
    current = {
      rel: {
        op: "limit",
        id: builder.id(),
        input: current.rel,
        limit,
        offset,
        output: current.rel.output,
      },
      columns,
    };
  }
  if (hidden.length > 0) {
    const visible = columns.slice(0, finalItems.length);
    current = {
      rel: {
        op: "project",
        id: builder.id(),
        input: current.rel,
        exprs: visible.map((col, index) => column(index, col.type)),
        hiddenTrim: true,
        output: outputColumns(visible),
      },
      columns: visible,
    };
  }
  const rows =
    grouping === null ? base.rows : Math.max(1, Math.min(base.rows, Math.sqrt(base.rows) * 10));
  const limited = block.limit === undefined ? rows : Math.min(rows, block.limit);
  const orderExprs = exprs.slice(0, finalItems.length);
  const orderMeta = {
    exprs: orderExprs,
    where: lazyOrderOrigin(() => conjuncts.map((c) => remap(c.expr))),
    having: boundHaving.map((c) => c.expr),
    sources: [block.base, ...block.joins].map((s, i) => ({
      alias: isMinted(s.alias) ? NUL : s.alias,
      ...(hasExplicitSourceAlias(s) ? { explicitAlias: true as const } : {}),
      ...(s.columnAliases === undefined ? {} : { columnAliases: s.columnAliases }),
      ...(from.sourceOrderMeta[i] === undefined ? {} : { inner: from.sourceOrderMeta[i] }),
    })),
  };
  return {
    ...current,
    rows: limited,
    pointRead:
      base.pointRead &&
      (grouping === null ||
        (block.groupBy.length === 0 && boundHaving.length === 0 && order.length === 0)),
    ...(pending.some((typed) => typed !== undefined) ? { pending } : {}),
    orderExprs,
    orderMeta,
  };
}

function hasAggregateCall(expression: Expression): boolean {
  if (isAggregateCall(expression)) return true;
  switch (expression.kind) {
    case "binary":
    case "condition":
    case "logical":
      return hasAggregateCall(expression.left) || hasAggregateCall(expression.right);
    case "not":
      return hasAggregateCall(expression.operand);
    case "call":
      return expression.arguments.some(hasAggregateCall);
    case "case":
      return (
        expression.branches.some(
          (branch) => hasAggregateCall(branch.when) || hasAggregateCall(branch.then),
        ) ||
        (expression.otherwise !== undefined && hasAggregateCall(expression.otherwise))
      );
    case "list":
      return expression.items.some(hasAggregateCall);
    default:
      return false;
  }
}
