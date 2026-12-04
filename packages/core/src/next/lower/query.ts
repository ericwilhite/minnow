/**
 * Query blocks (plan/model.ts `CompiledQuery`, after the front-end passes) to relational IR:
 * the FROM clause and WHERE (lower/from.ts), GROUP BY with
 * aggregates and HAVING, the select list, ORDER BY, LIMIT / OFFSET.
 *
 * The FROM clause (sources, joins and their order, subqueries) is lower/from.ts.
 */
import { identifierSource } from "../../engine/identifier-sources.js";
import { strongestRowLock } from "../../engine/row-locking.js";
import {
  copyJsonCall,
  expressionProvenance,
  rowOutputName,
  jsonCallSource,
  mergedSides,
  rewriteSource,
  unaryPlusSource,
} from "../../engine/json-call-sources.js";
import type { AggregateCall, AggregateFn, Bound, Rel, ScalarExpr, SortKey } from "../ir/ir.js";
import { AGGREGATES, aggregateArgument, aggregateResult } from "../ir/functions.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import {
  childExpressions,
  isAggregateCall,
  volatileScalarFunctionNames,
} from "../../engine/query.js";
import { encodeQueryIdentity } from "../../engine/query-identity.js";
import type { CompiledQuery, Expression } from "../../plan/model.js";
import {
  ParameterTypes,
  canImplicitlyCast,
  coerce,
  pgTypesOf,
  settle,
  type Planned,
  unmodified,
  type Typed,
} from "./coerce.js";
import { list, listed, vary, varying } from "./allow-list.js";
import { PlanningError, unsupported } from "./errors.js";
import { nullLiteral } from "./literals.js";
import {
  asBool,
  lowerPredicate,
  lowerExpression,
  lowerJsonValue,
  type Collated,
  type ExpressionState,
  type Scope,
} from "./expressions.js";
import { lowerFrom, type FromClause, type OuterResolver } from "./from.js";
import {
  andOf,
  column,
  mapColumns,
  outputColumns,
  type LoweredRel,
  type PlanBuilder,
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
  /** PostgreSQL's name for `type` where next/ has none (coerce.ts `Typed.analysed`). */
  readonly analysed?: "bpchar" | "varchar";
  /** PostgreSQL's planned type where it is not `type` (coerce.ts `Typed.planned`). */
  readonly planned?: Planned;
  readonly nullable: boolean;
  readonly big: boolean;
  readonly filter?: Typed;
  readonly json?: AggregateCall["json"];
}

const INT8: PhysicalType = { kind: "int64" };

/**
 * Whether an aggregate's value is on CREATE TABLE AS's allow-list (lower/allow-list.ts): one with
 * a single result type is; min, max, mode, percentile_disc and a decorrelated subquery's
 * single_value over a listed value are, typed as PostgreSQL types them; any other polymorphic
 * one (array_agg) is not.
 */
function aggregateListed(draft: AggregateDraft): boolean {
  switch (draft.fn) {
    case "min":
    case "max":
    case "single_value":
      return draft.args.every((arg) => listed(arg.expr));
    case "mode":
    case "percentile_disc":
      return draft.orderBy.every((key) => listed(key.typed.expr));
    default:
      return AGGREGATES[draft.fn].every(
        (overload) => overload.result !== "T" && overload.result !== "T[]",
      );
  }
}

/** PostgreSQL compares transformed expressions, not identifier spellings (parse_agg.c and
 * findTargetlistEntrySQL99). Resolve a Var in this block once. A USING column may be the same
 * Var, or a cast with a different type/modifier; only the former matches a qualified read. A
 * nested query has its own bindings, so its identity here is structural, not resolved here. */
function expressionIdentity(scope: Scope, state: ExpressionState): (value: Expression) => string {
  const leaves = new WeakMap<Expression, { key: string; read: Collated; coerced: boolean }>();
  const compoundCasts = new WeakMap<Expression, boolean>();
  const readKey = (read: Collated, plus: boolean) =>
    encodeQueryIdentity([read.expr, read.analysed, read.collation, read.record, plus]);
  function boundRead(
    expression: Expression,
  ): { key: string; read: Collated; coerced: boolean } | undefined {
    const cached = leaves.get(expression);
    if (cached !== undefined) return cached;
    let bound: { key: string; read: Collated; coerced: boolean };
    if (expression.kind === "column") {
      // Binding a key must not refuse a record that its JSON consumer can read.
      const read = lowerJsonValue(expression, scope, state);
      bound = { key: readKey(read, unaryPlusSource(expression)), read, coerced: false };
    } else if (
      expression.kind === "call" &&
      expression.name === "CAST" &&
      !unaryPlusSource(expression)
    ) {
      const operand = expression.arguments[0];
      const input = operand && boundRead(operand);
      if (input === undefined) return undefined;
      const read = lowerExpression(expression, scope, state);
      if (
        read.analysed === input.read.analysed &&
        samePhysicalType(read.expr.type, input.read.expr.type)
      ) {
        bound = input;
      } else {
        // A single explicit coercion can be the same tree as a coerced USING Var. Further
        // coercions retain their input tree, even when varchar ↔ text is free in the executor.
        const key =
          input.coerced || (operand && unaryPlusSource(operand))
            ? `cast${encodeQueryIdentity([input.key, read.analysed ?? read.expr.type])}`
            : readKey(read, false);
        bound = { key, read, coerced: true };
      }
    } else {
      return undefined;
    }
    leaves.set(expression, bound);
    return bound;
  }
  function compoundNoopCast(cast: Expression, operand: Expression): boolean {
    const known = compoundCasts.get(cast);
    if (known !== undefined) return known;
    // Type-check without allocating plan slots or contributing constraints to the statement.
    // Expressions that need aggregate or subquery planning keep their explicit casts here.
    const bindingScope: Scope = { ...scope };
    delete bindingScope.subquery;
    delete bindingScope.fts;
    delete bindingScope.match;
    const bindingState: ExpressionState = {
      catalog: state.catalog,
      parameters: new ParameterTypes(state.parameters.count, state.parameters.snapshot()),
      clock: () => 0,
      volatile: false,
      sequences: false,
    };
    let same = false;
    try {
      const before = lowerExpression(operand, bindingScope, bindingState);
      const after = lowerExpression(cast, bindingScope, bindingState);
      same =
        before.pending === undefined &&
        before.analysed === after.analysed &&
        samePhysicalType(before.expr.type, after.expr.type);
    } catch (error) {
      if (!(error instanceof PlanningError)) throw error;
    }
    compoundCasts.set(cast, same);
    return same;
  }
  return (value) =>
    encodeQueryIdentity(
      value,
      (node) => {
        const { plus, rewrite, merged, window } = expressionProvenance(node) ?? {};
        if (plus || rewrite !== undefined || merged !== undefined || window !== undefined)
          return [plus, rewrite, merged, window];
        return undefined;
      },
      (node) => {
        const expression = node as Expression;
        if (expression.kind === "subquery" || expression.kind === "exists")
          return encodeQueryIdentity(expression, mergedSides);
        // Legacy JSON rendering annotates an ARRAY_AGG argument but not its sort target.
        // Native lowering already drops that annotation; it is not a SQL coercion.
        if (expression.kind === "call" && expression.name === "MINNOW_TIMESTAMP_TEXT")
          return expression.arguments[0];
        const bound = boundRead(expression);
        if (bound !== undefined) return bound.key;
        if (
          expression.kind === "call" &&
          expression.name === "CAST" &&
          !unaryPlusSource(expression)
        ) {
          const operand = expression.arguments[0];
          if (operand !== undefined && compoundNoopCast(expression, operand)) return operand;
        }
        return undefined;
      },
    );
}

/** Target identity can match a volatile expression; an independent computation cannot share it. */
function repeatableAggregate(expression: Expression): boolean {
  if (expression.kind === "subquery" || expression.kind === "exists") return false;
  if (
    expression.kind === "call" &&
    (volatileScalarFunctionNames.has(expression.name) || expression.name === "NEXTVAL")
  )
    return false;
  return childExpressions(expression).every(repeatableAggregate);
}

function aggregateDraft(
  expression: Extract<Expression, { kind: "call" }>,
  scope: Scope,
  builder: PlanBuilder,
  identify: (value: Expression) => string,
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
      orderBy: aggregateOrder(
        expression,
        expression.arguments.slice(0, arity),
        settleArg,
        identify,
      ),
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
      // anyelement: the input's type without its modifier (#87 r9 ruling 4; #87 r10 review).
      ...unmodified({ ...value, type: result }, true),
      nullable: true,
      big: fn !== "percentile_cont" && value.big,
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
      // PostgreSQL has no min / max over bool, json, jsonb or uuid (42883). The result has no
      // modifier: max over numeric(4,2) is numeric, over varchar(3) text (#87 r9 ruling 4).
      if (aggregateResult(fn, [type]) === null)
        throw new PlanningError(`function ${fn}(${type.kind}) does not exist`, "42883");
      return {
        fn,
        args: [arg],
        distinct,
        orderBy: [],
        ...unmodified({ ...arg, type }, false),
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
      return {
        fn: "string_agg",
        args: [value, delimiter],
        ...(expression.arguments[2]
          ? { filter: asBool(lowerExpression(expression.arguments[2], scope, state), state) }
          : {}),
        distinct,
        orderBy: aggregateOrder(expression, [first, separator], settleArg, identify),
        type: text,
        nullable: true,
        big: false,
      };
    }
    case "MINNOW_SINGLE_VALUE":
      // A decorrelated scalar subquery's value: its PostgreSQL types are the subquery's planned
      // ones, as a SubPlan's are (subselect.c build_subplan: get_first_col_type of the planned
      // subquery's target list); a scalar sublink is never pulled up (#87 r12).
      return {
        fn: "single_value",
        args: [arg],
        distinct: false,
        orderBy: [],
        type,
        ...pgTypesOf(arg),
        nullable: true,
        big: arg.big,
      };
    default:
      throw unsupported("aggregate", name.toLowerCase());
  }
}

function aggregateOrder(
  call: Extract<Expression, { kind: "call" }>,
  args: readonly Expression[],
  lower: (value: Expression) => Typed,
  identify: (value: Expression) => string,
): AggregateDraft["orderBy"] {
  const order = call.aggregateOrderBy;
  if (!order?.length) return [];
  const identities = args.map(identify);
  return order.map(({ expression, direction, nulls }) => {
    const argument = identities.indexOf(identify(expression));
    if (argument < 0 && call.distinct === true)
      throw new PlanningError(
        "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list",
        "42P10",
      );
    return {
      typed: lower(expression),
      argument,
      direction,
      nulls: nulls ?? (direction === "desc" ? "first" : "last"),
    };
  });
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
  identify: (value: Expression) => string,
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
    orderBy: aggregateOrder(
      call,
      [arg],
      (key) => settle(lowerExpression(key, scope, builder.state), builder.parameters),
      identify,
    ),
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

/** The output of a block's GROUP BY: keys first, then aggregates. */
class Grouping {
  readonly keys: Typed[] = [];
  readonly #keyIdentities = new Map<string, number>();
  /** Source column positions of keys that are plain columns. */
  readonly #keyColumns = new Map<number, number>();
  readonly #absentKeys: ReadonlyMap<string, Typed> | undefined;
  readonly #absentColumns: ReadonlyMap<number, Typed> | undefined;
  readonly aggregates: AggregateDraft[] = [];
  readonly #aggregateIdentities = new Map<string, number>();

  constructor(
    groupBy: readonly Expression[],
    readonly source: Scope,
    readonly builder: PlanBuilder,
    readonly identify: (value: Expression) => string,
    universe?: readonly Expression[],
  ) {
    for (const expression of groupBy) {
      const identity = identify(expression);
      if (this.#keyIdentities.has(identity)) continue;
      const typed = settle(lowerExpression(expression, source, builder.state), builder.parameters);
      const position = this.keys.length;
      this.keys.push(typed);
      this.#keyIdentities.set(identity, position);
      const plain = this.#plainKeyColumn(expression, typed, identity);
      if (plain !== undefined && !this.#keyColumns.has(plain))
        this.#keyColumns.set(plain, position);
    }
    if (universe !== undefined) {
      const absent = new Map<string, Typed>();
      const columns = new Map<number, Typed>();
      for (const expression of universe) {
        const identity = identify(expression);
        if (this.#keyIdentities.has(identity) || absent.has(identity)) continue;
        const typed = settle(
          lowerExpression(expression, source, builder.state),
          builder.parameters,
        );
        const { nonNull: _nonNull, ...type } = pgTypesOf(typed);
        void _nonNull;
        const value = {
          ...type,
          expr: list(vary(nullLiteral(typed.expr.type), true), listed(typed.expr)),
          nullable: true,
          big: typed.big,
        };
        absent.set(identity, value);
        const plain = this.#plainKeyColumn(expression, typed, identity);
        if (plain !== undefined) columns.set(plain, value);
      }
      this.#absentKeys = absent;
      this.#absentColumns = columns;
    }
  }

  #plainKeyColumn(expression: Expression, typed: Typed, key: string): number | undefined {
    if (typed.expr.op !== "column") return undefined;
    // The executor can erase a relabel (text → varchar), but that does not make the input
    // Var a grouping key. Only aliases and casts that preserve the bound Var count here.
    while (
      expression.kind === "call" &&
      expression.name === "CAST" &&
      !unaryPlusSource(expression)
    ) {
      const operand = expression.arguments[0];
      if (operand === undefined) return undefined;
      expression = operand;
    }
    if (expression.kind !== "column" || unaryPlusSource(expression)) return undefined;
    const sides = mergedSides(expression)?.sides as readonly Expression[] | undefined;
    if (
      sides === undefined
        ? this.identify(expression) === key
        : sides.some((side) => this.identify(side) === key)
    )
      return typed.expr.index;
    return undefined;
  }

  #aggregateColumn(position: number): Typed {
    const draft = this.aggregates[position];
    if (draft === undefined) throw new PlanningError("aggregate vanished", "XX000");
    // An aggregate is never folded to a constant; listed as `aggregateListed` says.
    return {
      expr: list(
        vary(column(this.keys.length + position, draft.type), true),
        aggregateListed(draft),
      ),
      nullable: draft.nullable,
      big: draft.big,
      ...(draft.analysed === undefined ? {} : { analysed: draft.analysed }),
      ...(draft.planned === undefined ? {} : { planned: draft.planned }),
    };
  }

  #keyColumn(position: number): Typed {
    const key = this.keys[position];
    if (key === undefined) throw new PlanningError("group key vanished", "XX000");
    return {
      expr: list(vary(column(position, key.expr.type), varying(key.expr)), listed(key.expr)),
      nullable: key.nullable,
      big: key.big,
      ...pgTypesOf(key),
    };
  }

  /** The scope of expressions over the grouped rows (HAVING, the select list, ORDER BY). */
  scope(): Scope {
    return {
      ...(this.source.namedRow === undefined
        ? {}
        : { namedRow: (qualifier: string) => this.source.namedRow?.(qualifier) ?? false }),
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
              if (key !== undefined) return this.#keyColumn(key);
              if (resolved.expr.op === "column") {
                const absent = this.#absentColumns?.get(resolved.expr.index);
                if (absent !== undefined) return absent;
              }
              throw new PlanningError(
                `column "${qualifier}" must appear in the GROUP BY clause or be used in an aggregate function`,
                "42803",
              );
            },
          }),
      match: (expression) => {
        if (
          this.#absentKeys !== undefined &&
          expression.kind === "call" &&
          expression.name === "GROUPING"
        ) {
          if (expression.arguments.length === 0)
            throw new PlanningError("GROUPING requires at least one grouping column", "42601");
          if (expression.arguments.length > 31)
            throw new PlanningError("GROUPING must have fewer than 32 arguments", "54023");
          let mask = 0;
          for (const arg of expression.arguments) {
            const key = this.identify(arg);
            const present = this.#keyIdentities.has(key);
            if (!present && !this.#absentKeys.has(key))
              throw new PlanningError(
                "arguments to GROUPING must be grouping expressions of the associated query level",
                "42803",
              );
            mask = mask * 2 + (present ? 0 : 1);
          }
          // The mask belongs to the set, including the one () group with no input rows.
          return lowerExpression({ kind: "literal", value: mask }, this.source, this.builder.state);
        }
        if (this.#keyIdentities.size > 0 || this.#absentKeys?.size) {
          const identity = this.identify(expression);
          const key = this.#keyIdentities.get(identity);
          if (key !== undefined) return this.#keyColumn(key);
          const absent = this.#absentKeys?.get(identity);
          if (absent !== undefined) return absent;
        }
        if (mergedSides(expression) !== undefined) {
          // Resolve the merge against its inputs, then require only the Vars it actually reads.
          const read = lowerExpression(expression, this.source, this.builder.state);
          const mapped = mapColumns(read.expr, (index) => {
            const position = this.#keyColumns.get(index);
            if (position === undefined)
              throw new PlanningError("merged column must appear in GROUP BY", "42803");
            return position;
          });
          return { ...read, expr: list(vary(mapped, varying(read.expr)), listed(read.expr)) };
        }
        const array = arrayAggregate(expression);
        if (!isAggregateCall(expression) && array === null) return undefined;
        const identity = repeatableAggregate(expression) ? this.identify(expression) : undefined;
        let position = identity === undefined ? undefined : this.#aggregateIdentities.get(identity);
        if (position === undefined) {
          position = this.aggregates.length;
          this.aggregates.push(
            array
              ? arrayDraft(array, this.source, this.builder, this.identify)
              : aggregateDraft(
                  expression as Extract<Expression, { kind: "call" }>,
                  this.source,
                  this.builder,
                  this.identify,
                ),
          );
          if (identity !== undefined) this.#aggregateIdentities.set(identity, position);
        }
        return this.#aggregateColumn(position);
      },
      ...(this.source.knowsQualifier === undefined
        ? {}
        : { knowsQualifier: this.source.knowsQualifier.bind(this.source) }),
      column: (reference) => {
        const resolved = this.source.column(reference);
        if (resolved === undefined) return undefined;
        const key =
          resolved.expr.op === "column" ? this.#keyColumns.get(resolved.expr.index) : undefined;
        if (key !== undefined) return this.#keyColumn(key);
        if (resolved.expr.op === "column") {
          const absent = this.#absentColumns?.get(resolved.expr.index);
          if (absent !== undefined) return absent;
        }
        throw new PlanningError(
          `column "${reference}" must appear in the GROUP BY clause or be used in an aggregate function`,
          "42803",
        );
      },
    };
  }

  /** The projection below the aggregate (keys, then every aggregate argument) and the aggregate. */
  build(input: Rel, remap: (expr: ScalarExpr) => ScalarExpr): LoweredRel {
    const exprs: ScalarExpr[] = this.keys.map((key) => remap(key.expr));
    const projected: RelColumn[] = this.keys.map((key, index) => ({
      name: `(group ${String(index + 1)})`,
      type: key.expr.type,
      nullable: key.nullable,
      big: key.big,
    }));
    const argumentColumn = (typed: Typed): ScalarExpr => {
      const index = exprs.length;
      exprs.push(remap(typed.expr));
      projected.push({
        name: `(argument ${String(index + 1)})`,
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
        orderBy: draft.orderBy.map((order): SortKey => ({
          expr:
            args[order.argument ?? -1] ??
            argumentColumn(filteredArgument(order.typed, draft.filter)),
          direction: order.direction,
          nulls: order.nulls,
          collation: null,
        })),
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
        name: `(aggregate ${String(index + 1)})`,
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
    const uncorrelated: OuterResolver = (reference) => {
      if (scope.column(reference) !== undefined)
        throw unsupported(
          "correlatedSubquery",
          "a correlated subquery outside FROM-level expressions",
        );
      return undefined;
    };
    if (request.kind === "quantified")
      throw unsupported("correlatedSubquery", "IN / ANY / ALL over a subquery here");
    const inner = lowerBlock(request.block, builder, uncorrelated);
    return request.kind === "scalar" ? builder.initPlan(inner) : builder.existsInitPlan(inner);
  };
}

/** `*` and `alias.*` select items expanded over the FROM clause's columns. */
function expandWildcards(
  select: CompiledQuery["select"],
  from: FromClause,
): CompiledQuery["select"] {
  if (!select.some((item) => item.expression.kind === "wildcard")) return select;
  return select.flatMap((item) => {
    const expression = item.expression;
    if (expression.kind !== "wildcard") return [item];
    return from.wildcard(expression.table).map((reference) => ({
      expression: reference,
      alias:
        reference.kind === "column"
          ? (reference.reference.split(".").at(-1) ?? reference.reference)
          : item.alias,
    }));
  });
}

function checkDistinctPrefix<T>(keys: readonly T[], order: readonly T[]): void {
  const unmatched = new Set(keys);
  const seen = new Set<T>();
  for (const key of order) {
    if (seen.has(key)) continue;
    seen.add(key);
    if (!unmatched.delete(key) && unmatched.size > 0)
      throw new PlanningError(
        "SELECT DISTINCT ON expressions must match initial ORDER BY expressions",
        "42P10",
      );
  }
}

function targetName(expression: Expression): string | undefined {
  const source = identifierSource(expression);
  return expression.kind === "column" &&
    !unaryPlusSource(expression) &&
    (source === undefined || source.parts.length === 1)
    ? expression.reference
    : undefined;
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
  if (block.pendingSelectShape !== undefined)
    throw new PlanningError("unbound select shape", "XX000");
  const state = builder.state;
  const from = lowerFrom(block.base, block.joins, builder, {
    ...(outer === undefined ? {} : { outer }),
    lowerBlock,
  });
  const source = from.scope;
  let identify: ((value: Expression) => string) | undefined;
  const identity = (value: Expression) => (identify ??= expressionIdentity(source, state))(value);
  let select = expandWildcards(block.select, from);
  const first = select[0]?.expression;
  const universe =
    first?.kind === "call" && rewriteSource(first) === 8 /* grouping projection */
      ? first.arguments.slice(1)
      : undefined;
  if (universe !== undefined) {
    select = select.map((item) => {
      const projection = item.expression as Extract<Expression, { kind: "call" }>;
      const [expression] = projection.arguments as [Expression, ...Expression[]];
      const rewritten = { ...item, expression };
      copyJsonCall(item, rewritten);
      return rewritten;
    });
  }
  let distinct: Expression[] | undefined;
  const conjuncts = block.predicates.flatMap((predicate) => {
    const check = predicate.left;
    if (check.kind === "call" && rewriteSource(check) === 10) {
      distinct = check.arguments;
      return [];
    }
    if (check.kind === "call" && rewriteSource(check) === 9) {
      const [keys, order] = check.arguments;
      if (keys?.kind !== "list" || order?.kind !== "list")
        throw new PlanningError("malformed DISTINCT ON prefix", "XX000");
      checkDistinctPrefix(keys.items.map(identity), order.items.map(identity));
      return [];
    }
    if (check.kind === "call" && rewriteSource(check) === 11) {
      const [selected, names, order] = check.arguments;
      if (selected?.kind !== "list" || names?.kind !== "list" || order?.kind !== "list")
        throw new PlanningError("malformed window sort targets", "XX000");
      builder.windowOrderTargets.set(
        block,
        order.items.map((expression) => {
          const name = targetName(expression);
          const alias =
            name === undefined
              ? -1
              : names.items.findIndex((n) => n.kind === "literal" && n.value === name);
          if (alias !== -1) return alias;
          const key = identity(expression);
          const slot = selected.items.findIndex((item) => identity(item) === key);
          if (slot === -1)
            throw new PlanningError(
              "for SELECT DISTINCT, ORDER BY expressions must appear in select list",
              "42P10",
            );
          return slot;
        }),
      );
      return [];
    }
    return [asBool(lowerPredicate(predicate, source, state), state)];
  });
  const distinctOn = distinct !== undefined && distinct.length > 0 ? distinct : undefined;
  const distinctAll = distinct?.length === 0;
  const grouped =
    universe !== undefined ||
    block.groupBy.length > 0 ||
    select.some((item) => hasAggregateCall(item.expression)) ||
    distinctOn?.some(hasAggregateCall) === true ||
    block.orderBy.some(({ expression }) => hasAggregateCall(expression)) ||
    block.having.length > 0;
  const grouping = grouped
    ? new Grouping(block.groupBy, source, builder, identity, universe)
    : null;
  const outputScope = grouping?.scope() ?? source;
  const having = block.having.map((predicate) =>
    asBool(lowerPredicate(predicate, outputScope, state), state),
  );
  const raw = select.map((item) => lowerJsonValue(item.expression, outputScope, state));
  // A set operation's member leaves its untyped `$n` unknown, as PostgreSQL's leaves do: the set
  // operation's column matching types it (`SELECT $1 UNION SELECT 1.5` is numeric), so it is
  // neither settled to text here nor fixed before the other members are lowered.
  const unknown = raw.map(
    (typed) =>
      options?.setOperand === true &&
      typed.pending?.kind === "param" &&
      builder.parameters.type(typed.pending.index) === null,
  );
  const items: Collated[] = raw.map((typed, index) =>
    unknown[index] === true
      ? { expr: nullLiteral({ kind: "text" }), nullable: true, big: false }
      : settle(typed, builder.parameters),
  );
  // Unknown-typed constants and parameters a set operation still resolves.
  const pending = raw.map((typed, index) =>
    typed.pending?.kind === "null" || typed.pending?.kind === "text" || unknown[index] === true
      ? typed
      : undefined,
  );
  const names = select.map((item) => item.alias);
  // ORDER BY: an output column by name, else an expression over the block's rows (hidden).
  const hidden: Collated[] = [];
  const hiddenTargets = new Map<string, number>();
  const target = (expression: Expression): number => {
    const name = targetName(expression);
    const position = name === undefined ? -1 : names.indexOf(name);
    if (position !== -1) return position;
    const key = identity(expression);
    const selected = select.findIndex((item) => identity(item.expression) === key);
    if (selected !== -1) return selected;
    if (distinctAll)
      throw new PlanningError(
        "for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        "42P10",
      );
    const computed = hiddenTargets.get(key);
    if (computed !== undefined) return computed;
    const slot = items.length + hidden.length;
    hidden.push(settle(lowerExpression(expression, outputScope, state), builder.parameters));
    hiddenTargets.set(key, slot);
    return slot;
  };
  const windowTargets =
    block.base.windowed === undefined
      ? undefined
      : builder.windowOrderTargets.get(block.base.windowed.block);
  const order = block.orderBy.map((entry, index) => {
    const position = windowTargets?.[index] ?? target(entry.expression);
    return {
      position,
      direction: entry.direction,
      nulls: entry.nulls ?? (entry.direction === "desc" ? ("first" as const) : ("last" as const)),
      collation: (items[position] ?? hidden[position - items.length])?.collation ?? null,
    };
  });
  const partitions = distinctOn === undefined ? undefined : [...new Set(distinctOn.map(target))];
  if (partitions !== undefined)
    checkDistinctPrefix(
      partitions,
      order.map(({ position }) => position),
    );

  // Assemble bottom-up: every expression is typed, so the FROM clause can be built and its
  // virtual columns mapped to positions.
  // A scoring corpus is the visible base table, before WHERE or demand bounds.
  const base = from.build(conjuncts);
  const positions = new Map(base.layout.map((index, position) => [index, position]));
  const remap = (expr: ScalarExpr): ScalarExpr =>
    mapColumns(expr, (index) => {
      const position = positions.get(index);
      if (position === undefined)
        throw new PlanningError(`column ${String(index)} vanished`, "XX000");
      return position;
    });
  let current: LoweredRel = { rel: base.rel, columns: base.columns };
  const projected = [...items, ...hidden];
  const exprs =
    grouping === null
      ? projected.map((item) => remap(item.expr))
      : projected.map((item) => item.expr);
  if (grouping !== null) {
    const aggregated = grouping.build(current.rel, remap);
    const predicate = andOf(having);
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
    name: names[index] ?? `(order ${String(index - names.length + 1)})`,
    ...(select[index] === undefined
      ? {}
      : {
          label:
            rowOutputName(select[index]) ??
            rowOutputName(select[index].expression) ??
            select[index].alias,
        }),
    type: item.expr.type,
    nullable: item.nullable,
    big: item.big,
    ...(item.record ? { record: true as const } : {}),
    ...(item.composite ? { composite: true as const } : {}),
    ...pgTypesOf(item),
    ...(listed(item.expr) ? { listed: true as const } : {}),
    ...(varying(item.expr) ? { varying: true as const } : {}),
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
  if (distinctAll) {
    current = {
      rel: {
        op: "distinct",
        id: builder.id(),
        input: current.rel,
        output: current.rel.output,
      },
      columns,
    };
  }
  const keys: SortKey[] = order.map((key) => ({
    expr: column(key.position, columns[key.position]?.type ?? { kind: "text" }),
    direction: key.direction,
    nulls: key.nulls,
    collation: key.collation,
  }));
  if (partitions !== undefined) {
    const output = [
      ...current.rel.output,
      { name: "(distinct row number)", type: INT8, nullable: false },
    ];
    const ranked: Rel = {
      op: "window",
      id: builder.id(),
      input: current.rel,
      partitionBy: partitions,
      orderBy: keys,
      functions: [{ fn: "row_number", args: [], frame: null, type: INT8 }],
      output,
    };
    current = {
      rel: {
        op: "filter",
        id: builder.id(),
        input: ranked,
        predicate: {
          op: "compare",
          cmp: "=",
          left: column(columns.length, INT8),
          right: {
            op: "literal",
            type: INT8,
            value: {
              form: "flat",
              type: INT8,
              length: 1,
              validity: null,
              data: { layout: "int64", values: { repr: "safe", values: Float64Array.of(1) } },
            },
          },
          type: { kind: "bool" },
          collation: null,
        },
        output,
      },
      columns,
    };
  }
  const limit = boundOf(block.limit, block.limitParameter, builder);
  const offset = boundOf(block.offset, block.offsetParameter, builder);
  if (order.length > 0) {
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
  if (hidden.length > 0 || partitions !== undefined) {
    const visible = columns.slice(0, items.length);
    current = {
      rel: {
        op: "project",
        id: builder.id(),
        input: current.rel,
        exprs: visible.map((col, index) => column(index, col.type)),
        output: outputColumns(visible),
      },
      columns: visible,
    };
  }
  const rows =
    grouping === null ? base.rows : Math.max(1, Math.min(base.rows, Math.sqrt(base.rows) * 10));
  const limited = block.limit === undefined ? rows : Math.min(rows, block.limit);
  return {
    ...current,
    rows: limited,
    pointRead:
      base.pointRead &&
      grouping === null &&
      !distinctAll &&
      partitions === undefined &&
      order.length === 0,
    ...(pending.some((typed) => typed !== undefined) ? { pending } : {}),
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
