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
import type { CompiledQuery, Expression } from "../../plan/model.js";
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

/** `OptimizeOptions.spelling` over the tables and views of `types`. */
export function columnSpellings(
  types: ColumnTypes,
  mergedTypeOf: MergedJoinColumnTypeLookup,
): (block: CompiledQuery, column: Expression) => Spelling | undefined {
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
    return ofTag(inferMergedExpressionType(expression, block, () => undefined, mergedTypeOf));
  };
  const ofOutput = (block: CompiledQuery, name: string): Spelling | "missing" | undefined => {
    const item = block.select.find(({ alias }) => alias === name);
    if (item !== undefined) return ofExpression(block, item.expression);
    if (!block.select.some(({ expression }) => expression.kind === "wildcard")) return "missing";
    // `SELECT *` over a single set operation or subquery.
    return block.select[0]?.expression.kind === "wildcard" && block.joins.length === 0
      ? ofSourceColumn(block, `${block.base.alias}.${name}`)
      : undefined;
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
      if (win !== undefined) return INTEGER_WINDOWS.has(win.name) ? "one" : undefined;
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
    const source =
      dot < 0
        ? sources.length === 1
          ? block.base
          : undefined
        : sources.find(({ alias }) => alias === reference.slice(0, dot));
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
      if (window !== undefined) return INTEGER_WINDOWS.has(window.name) ? "one" : undefined;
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
