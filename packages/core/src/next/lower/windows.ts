import {
  childExpressions,
  expressionSignatureWithIdentifiers,
  hasAggregate,
  hasExplicitOrderDirection,
  isOrderedSet,
  orderedSetOverError,
} from "../../engine/query.js";
import { mint, NUL } from "../../engine/minted-names.js";
import { identifierSource } from "../../engine/identifier-sources.js";
import { windowInputsOf } from "../../engine/window-inputs.js";
import { frameOffsetMetadata } from "../../engine/frame-offsets.js";
/**
 * Window functions: the front end's `windowed` source (an inner block computing every
 * partition, order and argument expression as a named column, plus `WindowSpec`s naming them) as
 * IR `window` operators. Specs with the same PARTITION BY and ORDER BY share one operator; the
 * result is the inner block's columns, then one column per spec, named by its alias.
 *
 * Types (PostgreSQL): row_number, rank, dense_rank are bigint (rendered `number`);
 * percent_rank and cume_dist double precision; ntile integer; lag, lead, first_value,
 * last_value and nth_value their argument's type; aggregates as their aggregate forms (SUM over
 * int2/int4 bigint, over int8 exact numeric rendered bigint; AVG of integers numeric and of
 * floats double precision). A frame is null when SQL names none: PostgreSQL's default (RANGE UNBOUNDED
 * PRECEDING to CURRENT ROW with ORDER BY, the whole partition without).
 */
import type { ScalarExpr, SortKey, VarianceFn, WindowCall, WindowFrameBound } from "../ir/ir.js";
import { aggregateArgument, aggregateResult } from "../ir/functions.js";
import type { PhysicalType } from "../types.js";
import type {
  Expression,
  QueryValue,
  TableSource,
  WindowFrame,
  WindowSpec,
} from "../../plan/model.js";
import {
  baseType,
  canAssign,
  canImplicitlyCast,
  canonicalizeRelForOrder,
  coerce,
  noSuchCall,
  operandName,
  rememberWindowWrapperInfo,
  sameOrderExpression,
  type Typed,
} from "./coerce.js";
import { PlanningError, unsupported } from "./errors.js";
import { lowerExpression } from "./expressions.js";
import { collatable, collationFields, keyCollation } from "./collation.js";
import type { BlockLowerer, OuterResolver } from "./from.js";
import { exactVariance, exactVarianceInput, square, varianceOf } from "./variance.js";
import { floatLiteral, integerLiteral, nullLiteral } from "./literals.js";
import {
  column,
  outputColumns,
  type LoweredRel,
  type PlanBuilder,
  type RelColumn,
} from "./plan.js";

const NUMERIC: PhysicalType = { kind: "decimal", precision: null, scale: null };
const INT8: PhysicalType = { kind: "int64" };
const INT4: PhysicalType = { kind: "int32", bits: 32 };
const FLOAT8: PhysicalType = { kind: "float64" };
const INTERVAL: PhysicalType = { kind: "interval" };

const RANKING: Readonly<Record<string, string>> = {
  ROW_NUMBER: "row_number",
  RANK: "rank",
  DENSE_RANK: "dense_rank",
  PERCENT_RANK: "percent_rank",
  CUME_DIST: "cume_dist",
  NTILE: "ntile",
  LAG: "lag",
  LEAD: "lead",
  FIRST_VALUE: "first_value",
  LAST_VALUE: "last_value",
  NTH_VALUE: "nth_value",
  COUNT: "count",
  SUM: "sum",
  AVG: "avg",
  VAR_POP: "var_pop",
  VAR_SAMP: "var_samp",
  STDDEV_POP: "stddev_pop",
  STDDEV_SAMP: "stddev_samp",
  MIN: "min",
  MAX: "max",
};

function int(value: number | bigint, type: PhysicalType): ScalarExpr {
  const literal = integerLiteral(
    typeof value === "bigint" ? value : BigInt(Math.trunc(value)),
    type,
  );
  if (literal === null)
    throw new PlanningError(`window offset ${String(value)} is out of range`, "22003");
  return literal;
}

/** An argument column as an error names it, by its type. */
function argumentOf({ type, nullable, big, varchar }: RelColumn): Typed {
  return { expr: column(0, type), nullable, big, ...(varchar === true ? { varchar } : {}) };
}

/** A spec's argument column, its type, and the call's result type (see the module comment). */
function signature(
  spec: WindowSpec,
  argument: RelColumn | null,
): { fn: string; type: PhysicalType; nullable: boolean; big: boolean; varchar?: true } {
  // PostgreSQL refuses these too, once their arguments and filter have types.
  if (isOrderedSet(spec.name)) throw orderedSetOverError(spec.name);
  const name = RANKING[spec.name];
  if (name === undefined) throw unsupported("window", `window function ${spec.name.toLowerCase()}`);
  const arg = argument?.type ?? null;
  switch (name) {
    case "row_number":
    case "rank":
    case "dense_rank":
      return { fn: name, type: INT8, nullable: false, big: false };
    case "percent_rank":
    case "cume_dist":
      return { fn: name, type: FLOAT8, nullable: false, big: false };
    case "ntile":
      return { fn: name, type: INT4, nullable: true, big: false };
    case "count":
      return {
        fn: argument === null ? "count_star" : "count",
        type: INT8,
        nullable: false,
        big: false,
      };
  }
  if (argument === null || arg === null)
    throw new PlanningError(`${spec.name.toLowerCase()} needs an argument`, "42601");
  const missing = () => noSuchCall({ kind: "function", name }, [argumentOf(argument)]);
  // ir/functions.ts AGGREGATES types every aggregate.
  if (name === "sum") {
    const type = aggregateResult("sum", [arg]);
    if (type === null) throw missing();
    return { fn: name, type, nullable: true, big: arg.kind === "int64" };
  }
  if (name === "avg") {
    const type = aggregateResult("avg", [arg]);
    if (type === null) throw missing();
    return { fn: name, type, nullable: true, big: false };
  }
  if (varianceOf(spec.name) !== undefined) {
    if (exactVarianceInput(arg)) return { fn: name, type: NUMERIC, nullable: true, big: false };
    const type = aggregateResult(name as VarianceFn, [arg]);
    if (type === null) throw missing();
    return { fn: name, type, nullable: true, big: false };
  }
  if (name === "min" || name === "max") {
    const type = aggregateResult(name, [arg]);
    if (type === null) throw missing();
    const outType: PhysicalType =
      arg.kind === "decimal" || (arg.kind === "text" && arg.fixed !== true)
        ? type
        : arg.kind === "text" && arg.fixed === true
          ? { kind: "text", fixed: true }
          : arg;
    return { fn: name, type: outType, nullable: true, big: argument.big };
  }
  const valueType: PhysicalType =
    arg.kind === "decimal"
      ? baseType(arg)
      : arg.kind === "text" && arg.fixed === true
        ? { kind: "text", fixed: true }
        : arg.kind === "text"
          ? { kind: "text" }
          : arg;
  const keepVarchar =
    arg.kind === "text" &&
    arg.fixed !== true &&
    (argument.varchar === true || arg.maxLength !== undefined);
  return {
    fn: name,
    type: valueType,
    nullable: true,
    big: argument.big,
    ...(keepVarchar ? { varchar: true as const } : {}),
  };
}

function fallbackOf(
  value: QueryValue | undefined,
  type: PhysicalType,
  builder: PlanBuilder,
): ScalarExpr | null {
  if (value === undefined) return null;
  const typed = lowerExpression(
    { kind: "literal", value },
    { column: () => undefined },
    builder.state,
  );
  return coerce(typed, type, "implicit", builder.parameters).expr;
}

/** The ordering types whose RANGE offset is an INTERVAL (PostgreSQL's in_range for each). */
function temporalKey(type: PhysicalType): boolean {
  return type.kind === "date" || type.kind === "timestamp" || type.kind === "time";
}

/** Whether PostgreSQL has an in_range function for a key's type. */
function hasRange(type: PhysicalType): boolean {
  return (
    temporalKey(type) ||
    ["int32", "int64", "float32", "float64", "decimal", "interval"].includes(type.kind)
  );
}

function noRange(key: PhysicalType, offset?: PhysicalType): PlanningError {
  return new PlanningError(
    `RANGE with offset PRECEDING/FOLLOWING is not supported for column type ${operandName(key)}${
      offset === undefined ? "" : ` and offset type ${operandName(offset)}`
    }`,
    "0A000",
  );
}

/** A frame offset written as an expression: a constant of the query, as PostgreSQL requires. */
function offsetExpression(
  expression: Expression,
  unit: WindowFrame["unit"],
  builder: PlanBuilder,
): Typed {
  const check = (node: Expression): void => {
    if (node.kind === "column")
      throw new PlanningError(
        `argument of ${unit.toUpperCase()} must not contain variables`,
        "42P10",
      );
    if (node.kind === "subquery" || node.kind === "exists")
      throw unsupported("window", "a subquery in a window frame offset");
    if (node.kind === "window")
      throw new PlanningError(
        `window functions are not allowed in window ${unit.toUpperCase()}`,
        "42P20",
      );
    childExpressions(node).forEach(check);
  };
  check(expression);
  if (hasAggregate(expression))
    throw new PlanningError(
      `aggregate functions are not allowed in window ${unit.toUpperCase()}`,
      "42803",
    );
  return lowerExpression(expression, { column: () => undefined }, builder.state);
}

/** ROWS and GROUPS take a bigint, as an assignment would. */
function countOffset(written: Typed, unit: WindowFrame["unit"], builder: PlanBuilder): ScalarExpr {
  if (written.pending === undefined && !canAssign(written.expr.type, INT8))
    throw new PlanningError(
      `argument of ${unit.toUpperCase()} must be type bigint, not type ${operandName(written.expr.type)}`,
      "42804",
    );
  return coerce(written, INT8, "assignment", builder.parameters).expr;
}

/** A RANGE offset in the type of its key's in_range function; an untyped constant takes it. */
function rangeOffset(
  written: Typed,
  key: PhysicalType,
  type: PhysicalType,
  builder: PlanBuilder,
): ScalarExpr {
  if (written.pending === undefined) {
    const from = written.expr.type;
    // PostgreSQL also supplies cross-width in_range(int4,int4,int8).
    if (key.kind === "int32" && from.kind === "int64") return written.expr;
    if (!canImplicitlyCast(from, type)) throw noRange(key, from);
  }
  return coerce(written, type, "implicit", builder.parameters).expr;
}

function frameOf(
  frame: WindowFrame | undefined,
  orderType: PhysicalType | null,
  builder: PlanBuilder,
): WindowCall["frame"] {
  if (frame === undefined) return null;
  // float_ops in_range(float4,float4,float8,bool,bool) keeps the offset in float8.
  const rangeOffsetType =
    orderType?.kind === "float32"
      ? FLOAT8
      : orderType?.kind === "decimal"
        ? baseType(orderType)
        : orderType !== null && temporalKey(orderType)
          ? INTERVAL
          : orderType;
  const bound = (input: WindowFrame["start"]): WindowFrameBound => {
    if (input.offset === undefined) return { kind: input.kind, offset: null };
    if (frame.unit === "range" && orderType !== null && !hasRange(orderType))
      throw noRange(orderType);
    // Parser-owned metadata preserves the exact literal without adding public model fields.
    const metadata = frameOffsetMetadata(input);
    if (metadata?.nullOffset === true)
      return {
        kind: input.kind,
        offset: nullLiteral(frame.unit === "range" ? (rangeOffsetType ?? INT8) : INT8),
      };
    if (metadata?.parameter !== undefined) {
      if (frame.unit === "range" && orderType === null)
        throw new PlanningError("RANGE with offset requires exactly one ORDER BY column", "42P20");
      const type = builder.parameters.fix(
        metadata.parameter,
        frame.unit === "range" ? (rangeOffsetType ?? INT8) : INT8,
      );
      return { kind: input.kind, offset: { op: "param", slot: metadata.parameter, type } };
    }
    if (metadata?.expression !== undefined) {
      const written = offsetExpression(metadata.expression, frame.unit, builder);
      if (frame.unit !== "range")
        return { kind: input.kind, offset: countOffset(written, frame.unit, builder) };
      if (orderType === null || rangeOffsetType === null)
        throw new PlanningError("RANGE with offset requires exactly one ORDER BY column", "42P20");
      return {
        kind: input.kind,
        offset: rangeOffset(written, orderType, rangeOffsetType, builder),
      };
    }
    const exact = metadata?.exact ?? input.offset;
    if (frame.unit !== "range") return { kind: input.kind, offset: int(exact, INT8) };
    if (orderType === null)
      throw new PlanningError("RANGE with offset requires exactly one ORDER BY column", "42P20");
    if (temporalKey(orderType))
      throw noRange(
        orderType,
        metadata?.numeric === true ? NUMERIC : typeof exact === "bigint" ? INT8 : INT4,
      );
    // PostgreSQL's in_range takes an integer key with an integer offset only: a decimal literal
    // (`0.5`, `-0.0`) is numeric there, refused before its value is checked.
    if (metadata?.numeric === true && (orderType.kind === "int32" || orderType.kind === "int64"))
      throw new PlanningError(
        `RANGE with offset PRECEDING/FOLLOWING is not supported for column type ${orderType.kind === "int64" ? "bigint" : orderType.bits === 16 ? "smallint" : "integer"} and offset type numeric`,
        "0A000",
      );
    // PostgreSQL also supplies cross-width in_range(int4,int4,int8).
    if (orderType.kind === "int32" || orderType.kind === "int64") {
      const value = typeof exact === "bigint" ? exact : BigInt(exact);
      const literal = integerLiteral(value, orderType) ?? integerLiteral(value, INT8);
      if (literal === null)
        throw new PlanningError("RANGE offset outside bigint is not supported", "0A000");
      return { kind: input.kind, offset: literal };
    }
    if (orderType.kind === "float32" || orderType.kind === "float64") {
      const text = metadata?.text ?? String(exact),
        value = Number(text);
      const nonzero = /[1-9]/u.test(text.split(/[eE]/u)[0] ?? "");
      if (metadata?.text !== undefined && (!Number.isFinite(value) || (value === 0 && nonzero)))
        throw new PlanningError("RANGE offset is out of range for double precision", "22003");
      return { kind: input.kind, offset: floatLiteral(value, FLOAT8) };
    }
    const text =
      metadata?.text ?? (metadata?.exact === undefined ? undefined : String(metadata.exact));
    const typed: Typed = lowerExpression(
      text === undefined
        ? { kind: "literal", value: input.offset }
        : { kind: "literal", value: input.offset, exactText: text },
      { column: () => undefined },
      builder.state,
    );
    return {
      kind: input.kind,
      offset: coerce(typed, rangeOffsetType ?? orderType, "implicit", builder.parameters).expr,
    };
  };
  return {
    unit: frame.unit,
    start: bound(frame.start),
    end: bound(frame.end),
    exclude: frame.exclude ?? "no-others",
  };
}

/** A windowed source as a relation: the inner block's columns, then one per window spec. */
export function lowerWindowed(
  windowed: NonNullable<TableSource["windowed"]>,
  builder: PlanBuilder,
  lowerInner: BlockLowerer,
  outer: OuterResolver | undefined,
): LoweredRel {
  const inner = lowerInner(windowed.block, builder, outer);
  const position = (alias: string): number => {
    const index = inner.columns.findIndex((col) => col.name === alias);
    if (index === -1) throw new PlanningError(`window column "${alias}" vanished`, "XX000");
    return index;
  };
  const innerExprs = inner.orderExprs;
  const sameWindowKeyIndex = (aIndex: number, bIndex: number): boolean => {
    if ((inner.columns[aIndex]?.collation ?? null) !== (inner.columns[bIndex]?.collation ?? null)) {
      return false;
    }
    if (aIndex === bIndex) return true;
    const exprA = innerExprs?.[aIndex];
    const exprB = innerExprs?.[bIndex];
    if (exprA === undefined || exprB === undefined) return false;
    return sameOrderExpression(
      canonicalizeRelForOrder(exprA, new Map()),
      canonicalizeRelForOrder(exprB, new Map()),
    );
  };
  // PostgreSQL addTargetToSortList / addTargetToGroupList deduplicates redundant keys
  // unconditionally (including volatile expressions like `random()` and `nextval()`).
  const dedupAliases = (aliases: readonly string[]): number[] => {
    const out: number[] = [];
    for (const alias of aliases) {
      const index = position(alias);
      if (out.some((prev) => sameWindowKeyIndex(prev, index))) continue;
      out.push(index);
    }
    return out;
  };
  const dedupOrders = (
    orders: WindowSpec["orderAliases"],
  ): Array<{ readonly index: number; readonly order: WindowSpec["orderAliases"][number] }> => {
    const out: Array<{
      readonly index: number;
      readonly order: WindowSpec["orderAliases"][number];
    }> = [];
    for (const order of orders) {
      const index = position(order.alias);
      if (out.some((prev) => sameWindowKeyIndex(prev.index, index))) continue;
      out.push({ index, order });
    }
    return out;
  };
  const groups = new Map<string, WindowSpec[]>();
  for (const spec of windowed.windows) {
    const key = JSON.stringify([spec.partitionAliases, spec.orderAliases]);
    groups.set(key, [...(groups.get(key) ?? []), spec]);
  }
  let rel = inner.rel;
  let columns: RelColumn[] = [...inner.columns];
  /** Each spec's value over the window operators' columns, and the column it becomes. */
  const results = new Map<WindowSpec, { readonly expr: ScalarExpr; readonly column: RelColumn }>();
  for (const specs of groups.values()) {
    const [first] = specs;
    if (first === undefined) continue;
    const dedupedPartition = dedupAliases(first.partitionAliases);
    for (const index of dedupedPartition) {
      const key = inner.columns[index];
      if (key !== undefined) keyCollation(key.type, key, "equality");
    }
    const dedupedOrder = dedupOrders(first.orderAliases);
    const orderBy: SortKey[] = dedupedOrder.map(({ index, order }) => {
      const key = inner.columns[index];
      if (key === undefined) throw new PlanningError("window ORDER BY key vanished", "XX000");
      return {
        expr: column(index, key.type),
        direction: order.direction,
        nulls: order.nulls ?? (order.direction === "desc" ? "first" : "last"),
        collation: keyCollation(key.type, key),
      };
    });
    const orderType = orderBy.length === 1 ? (orderBy[0]?.expr.type ?? null) : null;
    const functions: WindowCall[] = [];
    const added: RelColumn[] = [];
    for (const spec of specs) {
      const argumentIndex = spec.argumentAlias === undefined ? null : position(spec.argumentAlias);
      const argument = argumentIndex === null ? null : (inner.columns[argumentIndex] ?? null);
      // sum / avg of a type no overload takes cast implicitly to the one that does (sum(time)).
      const resolved =
        argument !== null && (RANKING[spec.name] === "sum" || RANKING[spec.name] === "avg")
          ? aggregateArgument(RANKING[spec.name] === "sum" ? "sum" : "avg", argument.type)
          : null;
      const cast =
        argument !== null && resolved !== null && resolved !== argument.type ? resolved : null;
      const result = signature(
        spec,
        argument === null || cast === null ? argument : { ...argument, type: cast },
      );
      const args: ScalarExpr[] =
        argument === null || argumentIndex === null
          ? []
          : [
              cast === null
                ? column(argumentIndex, argument.type)
                : { op: "cast", input: column(argumentIndex, argument.type), type: cast },
            ];
      if (result.fn === "ntile") args.push(int(spec.offset ?? 1, INT4));
      if (result.fn === "lag" || result.fn === "lead") {
        const inputs = windowInputsOf(spec);
        const lowerInput = (expression: Expression) =>
          lowerExpression(
            expression,
            {
              column: (reference) => {
                const index = inner.columns.findIndex((col) => col.name === reference);
                const input = inner.columns[index];
                return input === undefined
                  ? undefined
                  : {
                      expr: column(index, input.type),
                      nullable: input.nullable,
                      big: input.big,
                      ...(input.varchar === true ? { varchar: true as const } : {}),
                    };
              },
            },
            builder.state,
          );
        if (inputs.offsetExpression === undefined) args.push(int(spec.offset ?? 1, INT4));
        else {
          const offset = lowerInput(inputs.offsetExpression);
          try {
            args.push(coerce(offset, INT4, "implicit", builder.parameters).expr);
          } catch (error) {
            if (!(error instanceof PlanningError)) throw error;
            throw noSuchCall({ kind: "function", name: result.fn }, [
              ...(argument === null ? [] : [argumentOf(argument)]),
              offset,
              ...(inputs.fallbackExpression === undefined
                ? []
                : [lowerInput(inputs.fallbackExpression)]),
            ]);
          }
        }
        const fallback =
          inputs.fallbackExpression === undefined
            ? fallbackOf(spec.fallback, result.type, builder)
            : coerce(
                lowerExpression(
                  inputs.fallbackExpression.kind === "case"
                    ? (inputs.fallbackExpression.otherwise ?? { kind: "literal", value: null })
                    : inputs.fallbackExpression,
                  {
                    column: (reference) => {
                      const index = inner.columns.findIndex((col) => col.name === reference);
                      const input = inner.columns[index];
                      return input === undefined
                        ? undefined
                        : {
                            expr: column(index, input.type),
                            nullable: input.nullable,
                            big: input.big,
                          };
                    },
                  },
                  builder.state,
                ),
                result.type,
                "implicit",
                builder.parameters,
              ).expr;
        if (fallback !== null) args.push(fallback);
      }
      if (result.fn === "nth_value") args.push(int(spec.offset ?? 1, INT4));
      const frame = frameOf(spec.frame, orderType, builder);
      // PostgreSQL windowfuncs.c SupportRequestOptimizeWindowClause discards these frames.
      const independent = [
        "row_number",
        "rank",
        "dense_rank",
        "percent_rank",
        "cume_dist",
        "ntile",
      ].includes(result.fn);
      const variance = varianceOf(spec.name);
      const place = (fn: string, args: readonly ScalarExpr[], output: RelColumn): ScalarExpr => {
        const index = columns.length + added.length;
        functions.push({ fn, args, frame: independent ? null : frame, type: output.type });
        added.push(output);
        return column(index, output.type);
      };
      const innerSelectByAlias = new Map(
        windowed.block.select.map((item) => [item.alias, item.expression]),
      );
      const exprHasMintedName = (node: Expression): boolean => {
        if (node.kind === "column") {
          if (node.reference.includes(NUL)) return true;
          const src = identifierSource(node);
          if (src?.parts.some((p) => p.includes(NUL)) === true) return true;
          return false;
        }
        return childExpressions(node).some(exprHasMintedName);
      };
      const rawWindowKey = (alias: string): unknown => {
        const input = innerSelectByAlias.get(alias);
        if (input === undefined) return alias;
        if (exprHasMintedName(input)) return innerExprs?.[position(alias)] ?? alias;
        return expressionSignatureWithIdentifiers(input);
      };
      const orderOrigin = {
        __win: spec.name,
        partition: spec.partitionAliases.map(rawWindowKey),
        order: spec.orderAliases.map((o) => ({
          expr: rawWindowKey(o.alias),
          direction: o.direction,
          explicitDir: hasExplicitOrderDirection(o),
          nulls: o.nulls,
        })),
        analyzedPartition: dedupAliases(spec.partitionAliases).map(
          (index) => innerExprs?.[index] ?? index,
        ),
        analyzedOrder: dedupOrders(spec.orderAliases).map(({ index, order: o }) => ({
          expr: innerExprs?.[index] ?? index,
          direction: o.direction,
          nulls: o.nulls ?? (o.direction === "desc" ? "first" : "last"),
        })),
        arg: argumentIndex === null ? undefined : (innerExprs?.[argumentIndex] ?? argumentIndex),
        extraArgs: args.slice(argument === null ? 0 : 1),
        frame: spec.frame,
      };
      const output: RelColumn = {
        name: spec.alias,
        type: result.type,
        nullable: result.nullable,
        big: result.big,
        ...(result.varchar ? { varchar: true as const } : {}),
        ...(argument !== null && collatable(result.type) ? collationFields(argument) : {}),
        orderOrigin,
      };
      const [x] = args;
      if (variance === undefined || x === undefined || !exactVarianceInput(x.type)) {
        results.set(spec, { expr: place(result.fn, args, output), column: output });
        continue;
      }
      // PostgreSQL's exact variance: its final runs over three windowed aggregates.
      const part = (fn: "count" | "sum", input: ScalarExpr): ScalarExpr => {
        const type = aggregateResult(fn, [input.type]);
        if (type === null) throw new PlanningError(`${fn}(${input.type.kind}) vanished`, "XX000");
        const name = mint("aggregate", columns.length + added.length);
        return place(fn, [input], { name, type, nullable: fn === "sum", big: false });
      };
      results.set(spec, {
        expr: exactVariance(variance, part("count", x), part("sum", x), part("sum", square(x))),
        column: output,
      });
    }
    columns = [...columns, ...added];
    rel = {
      op: "window",
      id: builder.id(),
      input: rel,
      partitionBy: dedupedPartition,
      orderBy,
      functions,
      output: outputColumns(columns),
    };
  }
  const placed = windowed.windows.map((spec) => {
    const result = results.get(spec);
    if (result === undefined) throw new PlanningError(`window "${spec.alias}" vanished`, "XX000");
    return result;
  });
  const visible: RelColumn[] = [
    ...inner.columns.map((col, index) => {
      const origin = inner.orderExprs?.[index];
      return origin === undefined ? col : { ...col, orderOrigin: origin };
    }),
    ...placed.map(({ column: output }) => output),
  ];
  const exprs = [
    ...inner.columns.map((col, index) => column(index, col.type)),
    ...placed.map(({ expr }) => expr),
  ];
  const topRel = {
    op: "project" as const,
    id: builder.id(),
    input: rel,
    exprs,
    output: outputColumns(visible),
  };
  const windowOrigins = placed.map(({ column: output }) => output.orderOrigin);
  rememberWindowWrapperInfo(
    topRel,
    inner.rel.op === "project" ? inner.rel.input : inner.rel,
    windowOrigins,
  );
  const cleanedOrderMeta =
    inner.orderMeta !== undefined && !Array.isArray(inner.orderMeta) && "sources" in inner.orderMeta
      ? {
          ...inner.orderMeta,
          exprs: inner.orderMeta.exprs.filter((_, idx) => {
            const name = inner.columns[idx]?.name;
            if (name === undefined) return true;
            return !name.startsWith(`${NUL}window `) && !/^\0order \d+\0$/.test(name);
          }),
        }
      : (inner.orderMeta ?? inner.orderExprs);
  return {
    rel: topRel,
    columns: visible,
    ...(inner.rows === undefined ? {} : { rows: inner.rows }),
    ...(cleanedOrderMeta !== undefined ? { orderMeta: cleanedOrderMeta } : {}),
  };
}
