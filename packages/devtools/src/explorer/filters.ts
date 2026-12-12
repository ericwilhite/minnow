import type { QueryValue } from "@minnowdb/core";
import { dateIsoString } from "../date-value.js";
import { sqlColumn, sqlLiteral, type ColumnType } from "../sql/literal.js";
import { findColumn, type TableInfo } from "./catalog.js";

/** Every comparison the engine's WHERE clause supports, in the forms a column filter needs. */
export type FilterOperator =
  | "="
  | "!="
  | "contains"
  | "starts with"
  | ">"
  | ">="
  | "<"
  | "<="
  | "like"
  | "in"
  | "between"
  | "is null"
  | "is not null";

export interface Filter {
  column: string;
  type: ColumnType;
  /** Declared SQL type label when the column is non-text on 1.0 (e.g. TIMESTAMP, DATE, BIGINT). */
  typeLabel?: string;
  operator: FilterOperator;
  /** Empty for the null tests, two entries for `between`, one or more for `in`. */
  values: QueryValue[];
}

interface OperatorSpec {
  label: string;
  /** How many values the operator takes; `in` takes any number of them. */
  arity: 0 | 1 | 2 | "many";
  /** Types the operator is offered for. */
  types?: readonly ColumnType[];
  /** Shown in the value box, so the accepted shape is visible before anything is typed. */
  hint?: string;
}

/**
 * Declaration order is menu order, so the substring searches sit next to equality where they are
 * looked for. `contains` and `starts with` exist because a bare `LIKE` is an exact match — typing
 * `crea` into a raw LIKE finds nothing, which reads as a broken filter rather than as SQL working
 * exactly as specified. They add the wildcards; `like` stays for patterns written by hand.
 */
const operators: Record<FilterOperator, OperatorSpec> = {
  "=": { label: "=", arity: 1 },
  "!=": { label: "≠", arity: 1 },
  contains: { label: "contains", arity: 1, types: ["string"], hint: "crea" },
  "starts with": { label: "starts with", arity: 1, types: ["string"], hint: "crea" },
  ">": { label: ">", arity: 1, types: ["number", "string", "datetime"] },
  ">=": { label: "≥", arity: 1, types: ["number", "string", "datetime"] },
  "<": { label: "<", arity: 1, types: ["number", "string", "datetime"] },
  "<=": { label: "≤", arity: 1, types: ["number", "string", "datetime"] },
  like: { label: "like", arity: 1, types: ["string"], hint: "%crea%" },
  in: { label: "in", arity: "many" },
  between: { label: "between", arity: 2, types: ["number", "string", "datetime"] },
  "is null": { label: "is null", arity: 0 },
  "is not null": { label: "is not null", arity: 0 },
};

export function operatorsFor(type: ColumnType): FilterOperator[] {
  return (Object.keys(operators) as FilterOperator[]).filter((operator) => {
    const allowed = operators[operator].types;
    return allowed === undefined || allowed.includes(type);
  });
}

export function operatorLabel(operator: FilterOperator): string {
  return operators[operator].label;
}

export function operatorArity(operator: FilterOperator): 0 | 1 | 2 | "many" {
  return operators[operator].arity;
}

export function operatorHint(operator: FilterOperator): string | undefined {
  return operators[operator].hint;
}

/** A filter missing the values its operator needs is skipped rather than compiled into nonsense. */
export function isComplete(filter: Filter): boolean {
  const arity = operatorArity(filter.operator);
  if (arity === "many") return filter.values.length > 0;
  return filter.values.length === arity;
}

/** Neutralises LIKE wildcards in a typed value, so `contains` searches for exactly what was typed. */
function escapeLikeValue(value: QueryValue | undefined): string {
  return String(value ?? "").replace(/[\\%_]/g, (match) => `\\${match}`);
}

function isNonTextSqlType(typeLabel: string | undefined): boolean {
  if (typeLabel === undefined) return false;
  const label = typeLabel.trim().toUpperCase();
  if (
    label === "" ||
    label === "TEXT" ||
    label === "VARCHAR" ||
    label === "CHAR" ||
    label === "CHARACTER" ||
    label === "CHARACTER VARYING" ||
    label.startsWith("VARCHAR(") ||
    label.startsWith("CHAR(") ||
    label.startsWith("CHARACTER(") ||
    label.startsWith("CHARACTER VARYING(")
  ) {
    return false;
  }
  return (
    label === "DATE" ||
    label === "TIME" ||
    label.startsWith("TIME ") ||
    label === "TIMESTAMP" ||
    label.startsWith("TIMESTAMP ") ||
    label === "TIMESTAMPTZ" ||
    label === "INTERVAL" ||
    label === "BIGINT" ||
    label === "INT8" ||
    label === "NUMERIC" ||
    label === "DECIMAL" ||
    label.startsWith("NUMERIC(") ||
    label.startsWith("DECIMAL(") ||
    label === "UUID" ||
    label === "BYTEA" ||
    label === "JSON" ||
    label === "JSONB" ||
    label.endsWith("[]")
  );
}

function renderFilter(table: string, filter: Filter, tableInfo?: TableInfo): string {
  const column = sqlColumn(table, filter.column);
  const typeLabel =
    filter.typeLabel ??
    (tableInfo === undefined ? undefined : findColumn(tableInfo, filter.column)?.typeLabel);
  const literal = (index: number): string =>
    sqlLiteral(filter.values[index] ?? null, filter.type, typeLabel);
  const likeColumn =
    filter.type === "string" && isNonTextSqlType(typeLabel) ? `CAST(${column} AS TEXT)` : column;

  switch (filter.operator) {
    case "is null":
      return `${column} IS NULL`;
    case "is not null":
      return `${column} IS NOT NULL`;
    case "like":
      return `${likeColumn} LIKE ${sqlLiteral(filter.values[0] ?? null, "string")}`;
    // The wildcards are added here rather than typed; `_`, `%`, and the escape character itself
    // inside the typed value are escaped, so `100%` finds the literal string and nothing else.
    case "contains":
      return `${likeColumn} LIKE ${sqlLiteral(`%${escapeLikeValue(filter.values[0])}%`, "string")} ESCAPE '\\'`;
    case "starts with":
      return `${likeColumn} LIKE ${sqlLiteral(`${escapeLikeValue(filter.values[0])}%`, "string")} ESCAPE '\\'`;
    case "in":
      return `${column} IN (${filter.values
        .map((value) => sqlLiteral(value, filter.type, typeLabel))
        .join(", ")})`;
    case "between":
      return `${column} BETWEEN ${literal(0)} AND ${literal(1)}`;
    default:
      return `${column} ${filter.operator} ${literal(0)}`;
  }
}

/**
 * Filters combine with AND, each parenthesised so no operator precedence surprise can change what
 * the person asked for. Returns undefined when nothing is filtering, so callers can omit WHERE.
 */
export function renderFilters(
  table: string,
  filters: readonly Filter[],
  tableInfo?: TableInfo,
): string | undefined {
  const rendered = filters
    .filter(isComplete)
    .map((filter) => `(${renderFilter(table, filter, tableInfo)})`);
  return rendered.length === 0 ? undefined : rendered.join(" AND ");
}

/** One line of human text for the filter chip. */
export function describeFilter(filter: Filter): string {
  const arity = operatorArity(filter.operator);
  if (arity === 0) return `${filter.column} ${operatorLabel(filter.operator)}`;
  // A date reads back the way it was typed — ISO, in UTC — not as the browser's local rendering
  // of the instant, which can name a different day.
  const values = filter.values.map((value) =>
    value === null ? "NULL" : value instanceof Date ? dateIsoString(value) : String(value),
  );
  if (filter.operator === "between") return `${filter.column} between ${values.join(" and ")}`;
  if (filter.operator === "in") return `${filter.column} in (${values.join(", ")})`;
  return `${filter.column} ${operatorLabel(filter.operator)} ${values[0] ?? ""}`;
}
