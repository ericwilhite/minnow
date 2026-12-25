/**
 * Whether the equal values of an outer column are identical, for the LATERAL rewrite
 * (engine/lateral-probes.ts): it reads each distinct outer value once, and must not show one
 * row's `1.0` for another's `1.00`.
 *
 * Runs before typing, so a column is followed through the FROM clause to the table column or
 * the expression that makes it.
 */
import type { Spelling } from "../../engine/optimizer.js";
import {
  inferMergedExpressionType,
  type MergedJoinColumnTypeLookup,
  type MergedJoinType,
} from "../../engine/query.js";
import { identifierSource } from "../../engine/identifier-sources.js";
import { rowFieldSource } from "../../engine/json-call-sources.js";
import { NUL } from "../../engine/minted-names.js";
import type { CompiledQuery, Expression, WindowSpec } from "../../plan/model.js";
import type { PhysicalType } from "../types.js";

/** Column types by table or view name, then by column. */
export type ColumnTypes = ReadonlyMap<string, ReadonlyMap<string, PhysicalType>>;

const target = (value: string, comparable = true): Spelling => ({
  target: { kind: "literal", value },
  comparable,
});
const float = (declaredTypeName: "real" | "double precision"): Spelling => ({
  target: { kind: "literal", value: "number", declaredTypeName },
  comparable: true,
});
const NUMERIC = target("numeric::");
const FLOAT4 = float("real");
const FLOAT8 = float("double precision");

const INTEGER_WINDOWS = new Set(["ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE", "COUNT"]);
const VALUE_WINDOWS = new Set([
  "LAG",
  "LEAD",
  "FIRST_VALUE",
  "LAST_VALUE",
  "NTH_VALUE",
  "MIN",
  "MAX",
]);

function ofType(type: PhysicalType): Spelling | undefined {
  switch (type.kind) {
    case "decimal":
      return type.scale === null ? NUMERIC : "one";
    case "float32":
      return FLOAT4;
    case "float64":
      return FLOAT8;
    case "interval":
      return target("interval");
    case "json":
      return target(type.binary ? "jsonb" : "json", false);
    case "array":
      return ofType(type.element) === "one" ? "one" : undefined;
    case "locator":
      return undefined;
    default:
      return "one";
  }
}

function ofTag(type: MergedJoinType | undefined): Spelling | undefined {
  switch (type?.tag) {
    case undefined:
      return undefined;
    case "numeric":
      return NUMERIC;
    case "float4":
      return FLOAT4;
    case "float8":
      return FLOAT8;
    default:
      return "one";
  }
}

/** The spelling of set operation members: their columns share one type. */
function common(members: ReadonlyArray<Spelling | undefined>): Spelling | undefined {
  let found: Spelling | undefined = "one";
  for (const member of members) {
    if (member === undefined) return undefined;
    if (member === "one") continue;
    if (found !== "one" && JSON.stringify(found) !== JSON.stringify(member)) return undefined;
    found = member;
  }
  return found;
}

/**
 * Whether `expression` is made of constants without a number in them: TRUE and FALSE are boolean,
 * and an untyped string or NULL is text or takes the type of the members beside it (`common`).
 */
function untyped(expression: Expression): boolean {
  switch (expression.kind) {
    case "literal":
      return (
        expression.sqlDomain === undefined &&
        expression.internalSqlValue !== true &&
        expression.timestamp !== true &&
        expression.declaredTypeName === undefined &&
        (expression.value === null ||
          typeof expression.value === "boolean" ||
          typeof expression.value === "string")
      );
    case "case":
      return (
        expression.branches.every(({ then }) => untyped(then)) &&
        (expression.otherwise === undefined || untyped(expression.otherwise))
      );
    case "binary":
      return expression.operator === "||" && untyped(expression.left) && untyped(expression.right);
    case "call":
      return (
        (expression.name === "COALESCE" || expression.name === "NULLIF") &&
        expression.arguments.every(untyped)
      );
    default:
      return false;
  }
}

/** `OptimizeOptions.spelling` over the tables and views of `types`. */
export function columnSpellings(
  types: ColumnTypes,
  mergedTypeOf: MergedJoinColumnTypeLookup,
): (block: CompiledQuery, column: Expression) => Spelling | undefined {
  const columnsOf = (table: string): string[] | undefined => {
    const columns = types.get(table);
    return columns === undefined ? undefined : [...columns.keys()];
  };
  const ofExpression = (block: CompiledQuery, expression: Expression): Spelling | undefined => {
    switch (expression.kind) {
      case "column": {
        const field = rowFieldSource(expression);
        if (field !== undefined) {
          const positional = ofSourceField(block, field.qualifier, field.ordinal);
          if (positional !== undefined) return positional === "missing" ? undefined : positional;
        }
        return ofColumn(
          block,
          expression.reference,
          identifierSource(expression)?.parts.length !== 1,
        );
      }
      case "condition":
      case "logical":
      case "not":
      case "exists":
        return "one";
      case "call":
        if (expression.name === "CAST" && expression.arguments[1]?.kind === "literal")
          switch (expression.arguments[1].value) {
            case "interval":
              return target("interval");
            case "json":
            case "jsonb":
              return target(expression.arguments[1].value, false);
            case "boolean":
            case "uuid":
            case "time":
              return "one";
          }
    }
    if (untyped(expression)) return "one";
    return ofTag(inferMergedExpressionType(expression, block, columnsOf, mergedTypeOf));
  };
  const ofOutput = (block: CompiledQuery, name: string): Spelling | "missing" | undefined => {
    const item = block.select.find(({ alias }) => alias === name);
    if (item !== undefined) return ofExpression(block, item.expression);
    if (!block.select.some(({ expression }) => expression.kind === "wildcard")) return "missing";
    // `SELECT *` over one source, or `SELECT p.*`.
    const wildcard = block.select[0]?.expression;
    if (wildcard?.kind !== "wildcard") return undefined;
    if (block.joins.length === 0) return ofSourceColumn(block, `${block.base.alias}.${name}`);
    return block.select.length === 1 && wildcard.table !== undefined
      ? ofSourceColumn(block, `${wildcard.table}.${name}`)
      : undefined;
  };
  const ofWindow = (block: CompiledQuery, window: WindowSpec): Spelling | undefined => {
    if (INTEGER_WINDOWS.has(window.name)) return "one";
    // These show a value of their argument.
    if (!VALUE_WINDOWS.has(window.name) || window.fallback !== undefined) return undefined;
    if (window.argumentAlias === undefined) return undefined;
    const spelling = ofOutput(block, window.argumentAlias);
    return spelling === "missing" ? undefined : spelling;
  };
  const ofColumn = (
    block: CompiledQuery,
    reference: string,
    qualified = false,
  ): Spelling | undefined => {
    const spelling = ofSourceColumn(block, reference);
    if (spelling !== "missing") return spelling;
    if (qualified && reference.includes(".") && !reference.includes(NUL))
      throw new TypeError(`column ${reference} does not exist`);
    return undefined;
  };
  const ofBlockField = (
    inner: CompiledQuery,
    ordinal: number,
  ): Spelling | "missing" | undefined => {
    if (inner.select.some(({ expression }) => expression.kind === "wildcard")) {
      // A `SELECT *` wrapper over a single source (e.g. VALUES / UNION) keeps positional order.
      if (
        inner.select.length === 1 &&
        inner.select[0]?.expression.kind === "wildcard" &&
        inner.joins.length === 0
      ) {
        return ofSourceField(inner, inner.base.alias, ordinal);
      }
      // Mixed or multi-source wildcards shift ordinals; fall back to name lookup.
      return undefined;
    }
    const item = inner.select[ordinal];
    return item === undefined ? "missing" : ofExpression(inner, item.expression);
  };
  const ofSourceField = (
    block: CompiledQuery,
    qualifier: string,
    ordinal: number,
  ): Spelling | "missing" | undefined => {
    const source = [block.base, ...block.joins].find(({ alias }) => alias === qualifier);
    if (source === undefined || ordinal < 0) return undefined;
    if (source.derived !== undefined) return ofBlockField(source.derived, ordinal);
    if (source.cte !== undefined) return ofBlockField(source.cte.body, ordinal);
    if (source.union !== undefined) {
      return common(
        source.union.blocks.map((member) => {
          const found = ofBlockField(member, ordinal);
          return found === "missing" ? undefined : found;
        }),
      );
    }
    if (source.windowed !== undefined) {
      if (source.windowed.block.select.some(({ expression }) => expression.kind === "wildcard")) {
        return undefined;
      }
      const baseLen = source.windowed.block.select.length;
      if (ordinal < baseLen) {
        const item = source.windowed.block.select[ordinal];
        return item === undefined
          ? "missing"
          : ofExpression(source.windowed.block, item.expression);
      }
      const win = source.windowed.windows[ordinal - baseLen];
      if (win !== undefined) return ofWindow(source.windowed.block, win);
      return "missing";
    }
    if (source.recursive !== undefined) return ofBlockField(source.recursive.base, ordinal);
    const columns = types.get(source.table);
    if (columns === undefined) return undefined;
    const entry = [...columns.values()][ordinal];
    return entry === undefined ? "missing" : ofType(entry);
  };
  const ofSourceColumn = (
    block: CompiledQuery,
    reference: string,
  ): Spelling | "missing" | undefined => {
    const dot = reference.indexOf(".");
    const name = reference.slice(dot + 1);
    const sources = [block.base, ...block.joins];
    if (dot < 0 && sources.length > 1) {
      // Only one source can have an unqualified column. A source whose columns are not known may.
      const found = sources
        .map(({ alias }) => ofSourceColumn(block, `${alias}.${name}`))
        .filter((spelling) => spelling !== "missing");
      return found.length === 1 ? found[0] : undefined;
    }
    const source =
      dot < 0 ? block.base : sources.find(({ alias }) => alias === reference.slice(0, dot));
    if (source === undefined || source.columnAliases !== undefined) return undefined;
    if (source.derived !== undefined) return ofOutput(source.derived, name);
    if (source.cte !== undefined) return ofOutput(source.cte.body, name);
    if (source.union !== undefined) {
      const [first] = source.union.blocks;
      const position = first?.select.findIndex(({ alias }) => alias === name) ?? -1;
      if (position < 0)
        return first?.select.some(({ expression }) => expression.kind === "wildcard") === false
          ? "missing"
          : undefined;
      return common(
        source.union.blocks.map((member) => {
          const item = member.select[position];
          return item === undefined ? undefined : ofExpression(member, item.expression);
        }),
      );
    }
    if (source.windowed !== undefined) {
      const window = source.windowed.windows.find(({ alias }) => alias === name);
      if (window !== undefined) return ofWindow(source.windowed.block, window);
      return ofOutput(source.windowed.block, name);
    }
    if (source.recursive !== undefined) return ofOutput(source.recursive.base, name);
    const columns = types.get(source.table);
    const type = columns?.get(name);
    if (type === undefined) return columns === undefined ? undefined : "missing";
    return ofType(type);
  };
  return (block, column) => ofExpression(block, column);
}

function samePartitionKeyPhysicalType(a: PhysicalType, b: PhysicalType): boolean {
  if ((a.kind === "int32" || a.kind === "int64") && (b.kind === "int32" || b.kind === "int64")) {
    return true;
  }
  if (a.kind !== b.kind) return false;
  if (a.kind === "text" && b.kind === "text") return a.fixed === b.fixed;
  if (a.kind === "timestamp" && b.kind === "timestamp") return a.zoned === b.zoned;
  if (a.kind === "enum" && b.kind === "enum") return a.name === b.name;
  if (a.kind === "json" && b.kind === "json") return a.binary === b.binary;
  if (a.kind === "array" && b.kind === "array") {
    return samePartitionKeyPhysicalType(a.element, b.element);
  }
  return true;
}

function physicalTypeOfMerged(merged: MergedJoinType | undefined): PhysicalType | undefined {
  if (merged === undefined) return undefined;
  switch (merged.tag) {
    case "int2":
      return { kind: "int32", bits: 16 };
    case "int4":
      return { kind: "int32", bits: 32 };
    case "int8":
      return { kind: "int64" };
    case "float4":
      return { kind: "float32" };
    case "float8":
      return { kind: "float64" };
    case "numeric":
      return { kind: "decimal", precision: null, scale: null };
    case "text":
      return { kind: "text" };
    case "date":
      return { kind: "date" };
    case "timestamp":
      return { kind: "timestamp", zoned: false };
    case "timestamptz":
      return { kind: "timestamp", zoned: true };
    default:
      return undefined;
  }
}

function hasNonByteCollation(expr: Expression): boolean {
  if (expr.kind === "call" && expr.name === "MINNOW_COLLATE") {
    const col = expr.arguments[1];
    if (col?.kind === "literal" && typeof col.value === "string") {
      const norm = col.value.trim().toLowerCase();
      return norm !== "default" && norm !== "c" && norm !== "posix" && norm !== "ucs_basic";
    }
    return true;
  }
  return false;
}

/** The value under its casts: lowering compares the types of a key below them too. */
function withoutCast(expr: Expression): Expression {
  const input = expr.kind === "call" && expr.name === "CAST" ? expr.arguments[0] : undefined;
  return input === undefined ? expr : withoutCast(input);
}

/**
 * Checks whether an outer and inner LATERAL equality correlation pair has compatible partition key
 * types for equality decorrelation (matching `lower/from.ts:sameLateralPartitionKeyType`). Returns
 * `true` when either type cannot be determined ahead of lowering (optimistic).
 */
export function compatiblePartitionKeys(
  types: ColumnTypes,
  mergedTypeOf: MergedJoinColumnTypeLookup,
): (
  outerBlock: CompiledQuery,
  outer: Expression,
  innerBlock: CompiledQuery,
  inner: Expression,
) => boolean {
  const ofExpr = (block: CompiledQuery, expr: Expression): PhysicalType | undefined => {
    if (expr.kind === "column") {
      const field = rowFieldSource(expr);
      if (field !== undefined) {
        const byField = ofSourceField(block, field.qualifier, field.ordinal);
        if (byField !== undefined) return byField;
      }
      const byCol = ofSourceColumn(block, expr.reference);
      if (byCol !== undefined) return byCol;
    }
    if (expr.kind === "case") {
      const branchTypes = [
        ...expr.branches.map((b) => ofExpr(block, b.then)),
        ...(expr.otherwise === undefined ? [] : [ofExpr(block, expr.otherwise)]),
      ].filter((t): t is PhysicalType => t !== undefined);
      const first = branchTypes[0];
      if (first !== undefined && branchTypes.every((t) => samePartitionKeyPhysicalType(first, t))) {
        return first;
      }
    }
    if (expr.kind === "call" && expr.name === "COUNT") return { kind: "int64" };
    return physicalTypeOfMerged(
      inferMergedExpressionType(expr, block, () => undefined, mergedTypeOf),
    );
  };
  const ofBlockField = (inner: CompiledQuery, ordinal: number): PhysicalType | undefined => {
    if (inner.select.some(({ expression }) => expression.kind === "wildcard")) {
      if (
        inner.select.length === 1 &&
        inner.select[0]?.expression.kind === "wildcard" &&
        inner.joins.length === 0
      ) {
        return ofSourceField(inner, inner.base.alias, ordinal);
      }
      return undefined;
    }
    const item = inner.select[ordinal];
    return item === undefined ? undefined : ofExpr(inner, item.expression);
  };
  const ofSourceField = (
    block: CompiledQuery,
    qualifier: string,
    ordinal: number,
  ): PhysicalType | undefined => {
    const source = [block.base, ...block.joins].find(({ alias }) => alias === qualifier);
    if (source === undefined || ordinal < 0) return undefined;
    if (source.derived !== undefined) return ofBlockField(source.derived, ordinal);
    if (source.cte !== undefined) return ofBlockField(source.cte.body, ordinal);
    if (source.windowed !== undefined) {
      if (source.windowed.block.select.some(({ expression }) => expression.kind === "wildcard")) {
        return undefined;
      }
      const baseLen = source.windowed.block.select.length;
      if (ordinal < baseLen) {
        const item = source.windowed.block.select[ordinal];
        return item === undefined ? undefined : ofExpr(source.windowed.block, item.expression);
      }
      const win = source.windowed.windows[ordinal - baseLen];
      if (win !== undefined && INTEGER_WINDOWS.has(win.name)) return { kind: "int64" };
      return undefined;
    }
    if (source.recursive !== undefined) return ofBlockField(source.recursive.base, ordinal);
    const columns = types.get(source.table);
    if (columns === undefined) return undefined;
    return [...columns.values()][ordinal];
  };
  const ofOutput = (block: CompiledQuery, name: string): PhysicalType | undefined => {
    const item = block.select.find(({ alias }) => alias === name);
    if (item !== undefined) return ofExpr(block, item.expression);
    return block.select[0]?.expression.kind === "wildcard" && block.joins.length === 0
      ? ofSourceColumn(block, `${block.base.alias}.${name}`)
      : undefined;
  };
  const ofSourceColumn = (block: CompiledQuery, reference: string): PhysicalType | undefined => {
    const dot = reference.indexOf(".");
    const name = reference.slice(dot + 1);
    const sources = [block.base, ...block.joins];
    const source =
      dot < 0
        ? sources.length === 1
          ? block.base
          : undefined
        : sources.find(({ alias }) => alias === reference.slice(0, dot));
    if (source === undefined || source.columnAliases !== undefined) return undefined;
    if (source.derived !== undefined) return ofOutput(source.derived, name);
    if (source.cte !== undefined) return ofOutput(source.cte.body, name);
    if (source.windowed !== undefined) {
      const win = source.windowed.windows.find(({ alias }) => alias === name);
      if (win !== undefined && INTEGER_WINDOWS.has(win.name)) return { kind: "int64" };
      return ofOutput(source.windowed.block, name);
    }
    if (source.recursive !== undefined) return ofOutput(source.recursive.base, name);
    return types.get(source.table)?.get(name);
  };
  return (outerBlock, outer, innerBlock, inner) => {
    if (hasNonByteCollation(outer) || hasNonByteCollation(inner)) return false;
    const outerType = ofExpr(outerBlock, withoutCast(outer));
    const innerType = ofExpr(innerBlock, withoutCast(inner));
    if (outerType === undefined || innerType === undefined) return true;
    return samePartitionKeyPhysicalType(outerType, innerType);
  };
}
