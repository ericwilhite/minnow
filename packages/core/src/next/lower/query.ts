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
import type { AggregateCall, AggregateFn, Bound, Rel, ScalarExpr, SortKey } from "../ir/ir.js";
import { aggregateArgument, aggregateResult } from "../ir/functions.js";
import type { PhysicalType } from "../types.js";
import {
  discardedExistsOf,
  hasC11NumericCast,
  hasExplicitSourceAlias,
  isAggregateCall,
  hasDeferredDistinctOrderError,
  isAnonymousExpressionItem,
  isC11NumericCast,
  isNonOutputOrderColumn,
  isResolvedOrderTarget,
  isSyntheticDistinctSource,
  markAnonymousExpressionItem,
  orderVisibleOriginalAlias,
  parseQuantified,
  renamedOrderTargetsOf,
  stripC11NumericCasts,
} from "../../engine/query.js";
import { encodeQueryIdentity } from "../../engine/query-identity.js";
import type { CompiledQuery, Expression } from "../../plan/model.js";
import {
  canImplicitlyCast,
  canonicalizeRelForOrder,
  coerce,
  isC11LoweredCast,
  orderCastTagOf,
  orderOriginOf,
  rememberOrderCastTag,
  rememberOrderOrigin,
  sameOrderExpression,
  settle,
  unfoldedScalarExpr,
  type Typed,
} from "./coerce.js";
import { PlanningError, unsupported } from "./errors.js";
import { nullLiteral } from "./literals.js";
import {
  asBool,
  lowerPredicate,
  lowerExpression,
  lowerJsonValue,
  type Collated,
  type Scope,
} from "./expressions.js";
import { lowerFrom, type FromClause, type OuterResolver } from "./from.js";
import { isPreparedQuery, prepareNestedQuery } from "./frontend.js";
import {
  andOf,
  at,
  column,
  mapColumns,
  mapOrderOrigin,
  outputColumns,
  PlanBuilder,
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
}

const INT8: PhysicalType = { kind: "int64" };

/** Exact structural identity after coercion (including privately normalized
 * temporal casts). No evaluation or reassociation: ORDER BY may reuse its
 * argument slot just as PostgreSQL's aggregate target list does. */
function sameExpression(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (a === null || b === null || typeof a !== "object" || typeof b !== "object") return false;
  if (ArrayBuffer.isView(a) || ArrayBuffer.isView(b)) {
    if (
      !ArrayBuffer.isView(a) ||
      !ArrayBuffer.isView(b) ||
      a.constructor !== b.constructor ||
      a.byteLength !== b.byteLength
    )
      return false;
    const x = new Uint8Array(a.buffer, a.byteOffset, a.byteLength),
      y = new Uint8Array(b.buffer, b.byteOffset, b.byteLength);
    for (let i = 0; i < x.length; i++) if (x[i] !== y[i]) return false;
    return true;
  }
  const x = Object.entries(a),
    y = Object.entries(b);
  return (
    x.length === y.length &&
    x.every(
      ([key, value]) =>
        Object.hasOwn(b, key) && sameExpression(value, (b as Record<string, unknown>)[key]),
    )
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
    return {
      fn: "count",
      args: [settleArg(first)],
      distinct,
      orderBy: [],
      type: INT8,
      nullable: false,
      big: false,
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
    if (result === null)
      throw new PlanningError(`function ${fn}(${arg.expr.type.kind}) does not exist`, "42883");
    return {
      fn,
      args: [arg],
      distinct,
      orderBy: [],
      type: result,
      nullable: true,
      big: false,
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
        throw new PlanningError("function percentile_cont does not exist for these types", "42883");
      value = coerce(input, { kind: "float64" }, "implicit", builder.parameters);
    } else value = settle(input, builder.parameters);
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
        throw new PlanningError(`function ${fn} does not exist for these types`, "42883");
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
    if (result === null)
      throw new PlanningError(`function ${fn} does not exist for these types`, "42883");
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
  const settled = settleArg(first);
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
  switch (name) {
    case "SUM": {
      // ir/functions.ts AGGREGATES (R19) types every aggregate.
      const result = aggregateResult("sum", [type]);
      if (result === null)
        throw new PlanningError(`function sum(${type.kind}) does not exist`, "42883");
      // D2 / R17.2: SUM(int8) is exact and renders bigint; SUM(int2/int4) renders number.
      return {
        fn: "sum",
        args: [arg],
        distinct,
        orderBy: [],
        type: result,
        nullable: true,
        big: type.kind === "int64",
      };
    }
    case "AVG": {
      const result = aggregateResult("avg", [type]);
      if (result === null)
        throw new PlanningError(`function avg(${type.kind}) does not exist`, "42883");
      return {
        fn: "avg",
        args: [arg],
        distinct,
        orderBy: [],
        type: result,
        nullable: true,
        big: false,
      };
    }
    case "MIN":
    case "MAX": {
      const fn = name === "MIN" ? "min" : "max";
      // PostgreSQL has no min / max over bool, json, jsonb or uuid (42883). Numeric drops its
      // typmod (numeric(p,s) -> numeric) and varchar resolves to min/max(text).
      const result = aggregateResult(fn, [type]);
      if (result === null)
        throw new PlanningError(`function ${fn}(${type.kind}) does not exist`, "42883");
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
        orderBy: [],
        type: outType,
        nullable: true,
        big: arg.big,
      };
    }
    case "STRING_AGG": {
      const [, separator] = expression.arguments;
      if (separator === undefined) throw new PlanningError("string_agg needs a delimiter", "42601");
      const text: PhysicalType = type.kind === "bytes" ? type : { kind: "text" };
      const value = coerce(arg, text, "implicit", builder.parameters);
      const delimiter = coerce(
        lowerExpression(separator, scope, state),
        text,
        "implicit",
        builder.parameters,
      );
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

/** The shared front end preserves ARRAY_AGG as its legacy JSON adapter. Recover
 * the original typed aggregate here, without changing the shipped parser/engine. */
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
  /** Stripped identities (with synthetic C11 AVG(int)->numeric casts removed) to group key index. */
  readonly #strippedKeyIdentities = new Map<string, number>();
  /** Source column positions of keys that are plain columns. */
  readonly #keyColumns = new Map<number, number>();
  readonly aggregates: AggregateDraft[] = [];
  readonly #aggregateIdentities = new Map<string, number>();
  readonly #aggregateExprs: Array<{ readonly expr: ScalarExpr; readonly draft: AggregateDraft }> =
    [];

  constructor(
    groupBy: readonly Expression[],
    readonly source: Scope,
    readonly builder: PlanBuilder,
  ) {
    for (const expression of groupBy) {
      const identity = encodeQueryIdentity(expression);
      if (this.#keyIdentities.has(identity)) continue;
      const stripped = stripC11NumericCasts(expression);
      const strippedIdentity = stripped === expression ? identity : encodeQueryIdentity(stripped);
      const typed = settle(lowerExpression(expression, source, builder.state), builder.parameters);
      const existingPosition = this.keys.findIndex((prev) =>
        sameOrderExpression(prev.expr, typed.expr),
      );
      if (existingPosition !== -1) {
        this.#keyIdentities.set(identity, existingPosition);
        if (!this.#strippedKeyIdentities.has(strippedIdentity)) {
          this.#strippedKeyIdentities.set(strippedIdentity, existingPosition);
        }
        continue;
      }
      const position = this.keys.length;
      this.keys.push(typed);
      this.#keyIdentities.set(identity, position);
      if (!this.#strippedKeyIdentities.has(strippedIdentity)) {
        this.#strippedKeyIdentities.set(strippedIdentity, position);
      }
      if (typed.expr.op === "column" && !this.#keyColumns.has(typed.expr.index)) {
        this.#keyColumns.set(typed.expr.index, position);
      } else if (
        typed.expr.op === "cast" &&
        isC11NumericCast(expression) &&
        typed.expr.input.op === "column" &&
        !this.#keyColumns.has(typed.expr.input.index)
      ) {
        this.#keyColumns.set(typed.expr.input.index, position);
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
    };
  }

  /** The scope of expressions over the grouped rows (HAVING, the select list, ORDER BY). */
  scope(beforeGroupKeys = false): Scope {
    const match = (expression: Expression): Typed | undefined => {
      const identity = encodeQueryIdentity(expression);
      const key = this.#keyIdentities.get(identity);
      if (key !== undefined) return this.#keyColumn(key);
      // Match expressions differing only by a synthetic C11 AVG(int)->numeric cast (e.g.
      // `SELECT a.id ... GROUP BY id`, `SELECT id + 1 ... GROUP BY a.id + 1`, `FULL JOIN COALESCE`).
      // Skip bare top-level C11 casts so `SELECT id / 2 ... GROUP BY a.id` still recurses to
      // `a.id` and preserves the numeric cast.
      if (!isC11NumericCast(expression)) {
        const stripped = stripC11NumericCasts(expression);
        const strippedKey = this.#strippedKeyIdentities.get(
          stripped === expression ? identity : encodeQueryIdentity(stripped),
        );
        if (strippedKey !== undefined) return this.#keyColumn(strippedKey);
      }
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
        rejectOuterOnlyAggregate(draft, this.builder);
        this.aggregates.push(draft);
        this.#aggregateIdentities.set(identity, position);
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
    const argumentColumn = (typed: Typed): ScalarExpr => {
      const index = exprs.length;
      exprs.push(remap(typed.expr));
      projected.push({
        name: mint("argument", index + 1),
        type: typed.expr.type,
        nullable: typed.nullable,
        big: typed.big,
      });
      return column(index, typed.expr.type);
    };
    const calls: AggregateCall[] = this.aggregates.map((draft) => {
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
            collation: null,
          };
        }),
        type: draft.type,
      };
    });
    const pre: Rel = {
      op: "project",
      id: this.builder.id(),
      input,
      exprs,
      output: outputColumns(projected),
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
    const rel: Rel = {
      op: "aggregate",
      id: this.builder.id(),
      input: pre,
      groupBy: this.keys.map((_, index) => index),
      groupingSets: null,
      aggregates: calls,
      output: outputColumns(columns),
    };
    return { rel, columns };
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
 * values): an uncorrelated scalar subquery or EXISTS becomes an init plan; a correlated one, or
 * IN / ANY / ALL there, is refused until it can be attached (`correlatedSubquery`).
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
    if (request.kind === "quantified")
      throw unsupported("correlatedSubquery", "IN / ANY / ALL over a subquery here");
    const block = isPreparedQuery(request.block)
      ? request.block
      : prepareNestedQuery(request.block, builder.catalog);
    const inner = lowerBlock(block, builder, uncorrelated);
    const init =
      request.kind === "scalar" ? builder.initPlan(inner) : builder.existsInitPlan(inner);
    rememberOrderOrigin(init.expr, {
      __subquery: request.kind,
      rel: canonicalizeRelForOrder(inner.rel, new Map()),
      orderMeta: canonicalizeRelForOrder(inner.orderMeta ?? inner.orderExprs, new Map()),
      labels: inner.columns.map((c) => c.label ?? c.name),
    });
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
function expandWildcards(
  select: CompiledQuery["select"],
  from: FromClause,
  block: CompiledQuery,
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
export function validateDiscardedExists(
  blocks: readonly CompiledQuery[],
  outerScope: Scope,
  builder: PlanBuilder,
  parentOuter?: OuterResolver,
): void {
  if (blocks.length === 0) return;
  for (const existsBlock of blocks) {
    const childState = {
      ...builder.state,
      volatile: false,
      sequences: false,
      window: undefined,
    };
    const child = new PlanBuilder(builder.catalog, childState, builder.statistics, builder.costs);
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
  builder.catalogDeclarations?.(block, outer);
  builder.rowLocking = strongestRowLock([builder.rowLocking, block.rowLocking]);
  const diagnostic = needsTypeAnalysis(block);
  if (block.pendingSelectShape !== undefined && !diagnostic)
    throw new PlanningError("unbound select shape", "XX000");
  const state = builder.state;
  const prevSawDecorrelated = state.sawDecorrelated ?? false;
  state.sawDecorrelated = false;
  try {
    return lowerBlockBody(block, builder, outer, options);
  } finally {
    state.sawDecorrelated = prevSawDecorrelated;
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
  validateDiscardedExists(discardedExistsOf(block), from.scope, builder, outer);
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
  const grouped =
    block.groupBy.length > 0 ||
    select.some((item) => hasAggregateCall(item.expression)) ||
    block.having.length > 0;
  if (diagnostic && grouped) {
    // PostgreSQL resolves these expressions before analyzing group keys or checking whether
    // columns are grouped. Resolve their types without assigning real aggregate slots yet.
    const scope = new Grouping([], source, builder).scope(true);
    for (const item of select) lowerJsonValue(item.expression, scope, state);
    where = lowerWhere();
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
  const containsC11LoweredCast = (expr: unknown): boolean => {
    if (expr === null || typeof expr !== "object") return false;
    if (Array.isArray(expr)) return expr.some(containsC11LoweredCast);
    if (!("op" in expr) || typeof (expr as { readonly op?: unknown }).op !== "string") {
      return Object.values(expr).some(containsC11LoweredCast);
    }
    const se = expr as ScalarExpr;
    if (se.op === "cast" && isC11LoweredCast(se)) return true;
    const tag = orderCastTagOf(se);
    if (tag?.inner !== undefined && containsC11LoweredCast(tag.inner)) return true;
    const origin = orderOriginOf(se);
    if (origin !== undefined && containsC11LoweredCast(origin)) return true;
    switch (se.op) {
      case "cast":
        return containsC11LoweredCast(se.input);
      case "call":
      case "and":
      case "or":
        return se.args.some(containsC11LoweredCast);
      case "not":
      case "isNull":
        return containsC11LoweredCast(se.arg);
      case "compare":
      case "distinctFrom":
        return containsC11LoweredCast(se.left) || containsC11LoweredCast(se.right);
      case "inList":
        return containsC11LoweredCast(se.arg) || se.list.some(containsC11LoweredCast);
      case "like":
        return containsC11LoweredCast(se.arg) || containsC11LoweredCast(se.pattern);
      case "case":
        return (
          se.branches.some(
            (b) => containsC11LoweredCast(b.when) || containsC11LoweredCast(b.then),
          ) ||
          (se.otherwise !== null && containsC11LoweredCast(se.otherwise))
        );
      default:
        return false;
    }
  };
  const normalizeC11Type = (type: PhysicalType): PhysicalType =>
    type.kind === "decimal" && type.precision === null && type.scale === null
      ? { kind: "float64" }
      : type;
  const normalizeOrderOriginForC11 = (origin: unknown): unknown => {
    if (origin === null || typeof origin !== "object") return origin;
    if (Array.isArray(origin)) {
      const mapped = origin.map(normalizeOrderOriginForC11);
      return mapped.every((item, i) => item === origin[i]) ? origin : mapped;
    }
    if ("op" in origin && typeof (origin as { readonly op?: unknown }).op === "string") {
      return normalizeForC11OrderCompare(origin as ScalarExpr);
    }
    let changed = false;
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(origin)) {
      const next = normalizeOrderOriginForC11(v);
      if (next !== v) changed = true;
      out[k] = next;
    }
    return changed ? out : origin;
  };
  const normalizeForC11OrderCompare = (expr: ScalarExpr): ScalarExpr => {
    const unfolded = unfoldedScalarExpr(expr);
    if (unfolded !== expr) return normalizeForC11OrderCompare(unfolded);
    const origin = orderOriginOf(expr);
    if (origin !== undefined && typeof origin === "object" && origin !== null && "op" in origin) {
      return normalizeForC11OrderCompare(origin as ScalarExpr);
    }
    const attachMeta = (out: ScalarExpr): ScalarExpr => {
      const tag = orderCastTagOf(expr);
      const nextTagInner =
        tag?.inner === undefined ? undefined : normalizeForC11OrderCompare(tag.inner);
      const nextOrig = origin === undefined ? undefined : normalizeOrderOriginForC11(origin);
      if (out === expr && nextTagInner === tag?.inner && nextOrig === origin) return out;
      const tagged = out === expr ? { ...out } : out;
      if (tag !== undefined) rememberOrderCastTag(tagged, tag.tag, nextTagInner);
      if (nextOrig !== undefined) rememberOrderOrigin(tagged, nextOrig);
      return tagged;
    };
    if (expr.op === "cast") {
      if (isC11LoweredCast(expr)) return normalizeForC11OrderCompare(expr.input);
      if (
        expr.implicit === true &&
        ((expr.type.kind === "decimal" &&
          expr.type.precision === null &&
          expr.type.scale === null) ||
          expr.type.kind === "float64")
      ) {
        return normalizeForC11OrderCompare(expr.input);
      }
      const input = normalizeForC11OrderCompare(expr.input);
      return attachMeta(input === expr.input ? expr : { ...expr, input });
    }
    switch (expr.op) {
      case "column": {
        const type = normalizeC11Type(expr.type);
        return attachMeta(type === expr.type ? expr : { ...expr, type });
      }
      case "call": {
        const args = expr.args.map(normalizeForC11OrderCompare);
        const type = normalizeC11Type(expr.type);
        return attachMeta(
          type === expr.type && args.every((arg, i) => arg === expr.args[i])
            ? expr
            : { ...expr, args, type },
        );
      }
      case "and":
      case "or": {
        const args = expr.args.map(normalizeForC11OrderCompare);
        return attachMeta(args.every((arg, i) => arg === expr.args[i]) ? expr : { ...expr, args });
      }
      case "not":
      case "isNull": {
        const arg = normalizeForC11OrderCompare(expr.arg);
        return attachMeta(arg === expr.arg ? expr : { ...expr, arg });
      }
      case "compare":
      case "distinctFrom": {
        const left = normalizeForC11OrderCompare(expr.left);
        const right = normalizeForC11OrderCompare(expr.right);
        return attachMeta(
          left === expr.left && right === expr.right ? expr : { ...expr, left, right },
        );
      }
      case "inList": {
        const arg = normalizeForC11OrderCompare(expr.arg);
        const list = expr.list.map(normalizeForC11OrderCompare);
        return attachMeta(
          arg === expr.arg && list.every((item, i) => item === expr.list[i])
            ? expr
            : { ...expr, arg, list },
        );
      }
      case "like": {
        const arg = normalizeForC11OrderCompare(expr.arg);
        const pattern = normalizeForC11OrderCompare(expr.pattern);
        return attachMeta(
          arg === expr.arg && pattern === expr.pattern ? expr : { ...expr, arg, pattern },
        );
      }
      case "case": {
        let changed = false;
        const branches = expr.branches.map((b) => {
          const when = normalizeForC11OrderCompare(b.when);
          const then = normalizeForC11OrderCompare(b.then);
          if (when !== b.when || then !== b.then) changed = true;
          return when === b.when && then === b.then ? b : { when, then };
        });
        const otherwise =
          expr.otherwise === null ? null : normalizeForC11OrderCompare(expr.otherwise);
        const type = normalizeC11Type(expr.type);
        if (otherwise !== expr.otherwise || type !== expr.type) changed = true;
        return attachMeta(changed ? { ...expr, branches, otherwise, type } : expr);
      }
      default:
        return attachMeta(expr);
    }
  };
  const compareOrderExprList = (
    exprs: ReadonlyArray<ScalarExpr | undefined>,
    resolver?: (expr: Expression) => unknown,
  ): boolean => {
    const first = exprs[0];
    if (first === undefined) return false;
    if (exprs.every((cur) => cur !== undefined && sameOrderExpression(first, cur, resolver))) {
      return true;
    }
    if (!exprs.some((cur) => cur !== undefined && containsC11LoweredCast(cur))) return false;
    const firstNorm = normalizeForC11OrderCompare(first);
    return exprs.every(
      (cur) =>
        cur !== undefined &&
        sameOrderExpression(firstNorm, normalizeForC11OrderCompare(cur), resolver),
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
      const preScope = new Grouping([], source, builder).scope(true);
      let allSame: boolean;
      try {
        const unstrippedTargets = targetIndices.map((idx) => {
          const item = idx === undefined ? undefined : select[idx];
          if (item === undefined) return undefined;
          return settle(lowerJsonValue(item.expression, preScope, state), builder.parameters).expr;
        });
        allSame = compareOrderExprList(unstrippedTargets);
        if (
          !allSame &&
          targetIndices.some((idx) => {
            const item = idx === undefined ? undefined : select[idx];
            return item !== undefined && hasC11NumericCast(item.expression);
          })
        ) {
          builder.parameters.restore(snap);
          try {
            const strippedTargets = targetIndices.map((idx) => {
              const item = idx === undefined ? undefined : select[idx];
              if (item === undefined) return undefined;
              return settle(
                lowerJsonValue(stripC11NumericCasts(item.expression), preScope, state),
                builder.parameters,
              ).expr;
            });
            allSame = compareOrderExprList(strippedTargets);
          } catch {
            allSame = false;
          }
        }
      } finally {
        builder.parameters.restore(snap);
      }
      if (!allSame) {
        throw new PlanningError(`ORDER BY "${expression.reference}" is ambiguous`, "42702");
      }
    }
  }
  const grouping = grouped ? new Grouping(block.groupBy, source, builder) : null;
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
      "42601",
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
  const resolveDecorrelated = (origExpr: Expression): unknown => {
    if (decorrelatedCache.has(origExpr)) return decorrelatedCache.get(origExpr);
    const paramSnapshot = builder.parameters.snapshot();
    const childState = {
      ...builder.state,
      volatile: false,
      sequences: false,
      sawDecorrelated: false,
      window: undefined,
    };
    const child = new PlanBuilder(builder.catalog, childState, builder.statistics, builder.costs);
    for (const [name, wt] of builder.workTables) child.workTables.set(name, wt);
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
        const left = lowerExpression(origExpr.left, source, childState);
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
          test: { __pendingOuter: left.expr },
          cmp,
          quantifier,
        };
      } else {
        canonical = encodeQueryIdentity(origExpr);
      }
    } finally {
      builder.parameters.restore(paramSnapshot);
    }
    decorrelatedCache.set(origExpr, canonical);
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
    if (compareOrderExprList(loweredTargets, resolveDecorrelated)) return true;
    const anyC11 = targetIndices.some((idx) => {
      const item = idx !== -1 ? select[idx] : undefined;
      return item !== undefined && hasC11NumericCast(item.expression);
    });
    if (!anyC11) return false;
    const snap = builder.parameters.snapshot();
    const preScope = grouped ? new Grouping([], source, builder).scope(true) : source;
    let ok: boolean;
    try {
      const strippedTargets = targetIndices.map((idx) => {
        const item = idx !== -1 ? select[idx] : undefined;
        if (item === undefined) return undefined;
        return settle(
          lowerJsonValue(stripC11NumericCasts(item.expression), preScope, state),
          builder.parameters,
        ).expr;
      });
      ok = compareOrderExprList(strippedTargets, resolveDecorrelated);
    } catch {
      ok = false;
    } finally {
      builder.parameters.restore(snap);
    }
    return ok;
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
      const typed = settle(
        lowerExpression(expression, outputScope, state),
        builder.parameters,
      ) as Collated;
      collation = typed.collation ?? null;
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
      collation = items[position]?.collation ?? null;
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
            (lowered.collation ?? null) === collation &&
            sameOrderExpression(lowered.expr, curExpr, resolveDecorrelated)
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
  // Unknown-typed constants and parameters a set operation still resolves.
  const pending = keptIndices.map((index) => {
    const typed = raw[index];
    return typed !== undefined &&
      (typed.pending?.kind === "null" || typed.pending?.kind === "text" || unknown[index] === true)
      ? typed
      : undefined;
  });

  // Assemble bottom-up: every expression is typed, so the FROM clause can be built and its
  // virtual columns mapped to positions.
  // A scoring corpus is the visible base table, before WHERE or demand bounds.
  const blockSawDecorrelated = state.sawDecorrelated === true;
  const materializeDecorrelated = (
    root: unknown,
    onOrigin: (origExpr: Expression) => unknown,
  ): void => {
    const visited = new Set<object>();
    const walk = (node: unknown): void => {
      if (node === null || node === undefined || typeof node !== "object") return;
      if (ArrayBuffer.isView(node) || visited.has(node)) return;
      visited.add(node);
      if (Array.isArray(node)) {
        for (const item of node) walk(item);
        return;
      }
      const obj = node as Record<string, unknown>;
      if (typeof obj.op === "string") {
        const s = obj as unknown as ScalarExpr;
        const orig = orderOriginOf(s);
        if (orig !== undefined) {
          if (orig !== null && typeof orig === "object" && "__decorrelatedExpr" in orig) {
            rememberOrderOrigin(
              s,
              onOrigin((orig as { readonly __decorrelatedExpr: Expression }).__decorrelatedExpr),
            );
          } else {
            walk(orig);
          }
        }
        const tag = orderCastTagOf(s);
        if (tag?.inner !== undefined) walk(tag.inner);
        const unf = unfoldedScalarExpr(s);
        if (unf !== s) walk(unf);
      }
      for (const entry of Object.values(obj)) walk(entry);
    };
    walk(root);
  };
  if (blockSawDecorrelated && outer !== undefined) {
    materializeDecorrelated(conjuncts, resolveDecorrelated);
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
  const bindDecorrelatedOrigin = (origExpr: Expression): unknown =>
    outer !== undefined
      ? mapOrderOrigin(resolveDecorrelated(origExpr), remapOrderIndex)
      : {
          __decorrelatedThunk: () => mapOrderOrigin(resolveDecorrelated(origExpr), remapOrderIndex),
        };
  if (blockSawDecorrelated) {
    materializeDecorrelated(base.rel, bindDecorrelatedOrigin);
  }
  const remap = (expr: ScalarExpr): ScalarExpr => {
    if (blockSawDecorrelated) {
      materializeDecorrelated(
        expr,
        outer !== undefined ? resolveDecorrelated : bindDecorrelatedOrigin,
      );
    }
    return mapColumns(expr, remapIndex);
  };
  let current: LoweredRel = { rel: base.rel, columns: base.columns };
  const projected = [...finalItems, ...hidden];
  const exprs =
    grouping === null
      ? projected.map((item) => remap(item.expr))
      : projected.map((item) => {
          if (blockSawDecorrelated) materializeDecorrelated(item.expr, bindDecorrelatedOrigin);
          return mapOrderOrigin(item.expr, remapOrderIndex) as ScalarExpr;
        });
  const boundHaving = having.map((item) => {
    if (blockSawDecorrelated) materializeDecorrelated(item.expr, bindDecorrelatedOrigin);
    return { ...item, expr: mapOrderOrigin(item.expr, remapOrderIndex) as ScalarExpr };
  });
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
    ...(item.collation === undefined ? {} : { collation: item.collation }),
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
    where: conjuncts.map((c) => remap(c.expr)),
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
