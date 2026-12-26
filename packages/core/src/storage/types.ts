import { dateMilliseconds } from "../date-value.js";

function clonePlainRecord<T>(value: T): T {
  return clonePlainValue(value) as T;
}

function clonePlainValue(value: unknown): unknown {
  if (typeof value !== "object" || value === null) return value;
  if (Array.isArray(value)) {
    const copy = new Array<unknown>(value.length);
    for (let index = 0; index < value.length; index += 1)
      copy[index] = clonePlainValue(value[index]);
    return copy;
  }
  const prototype = Object.getPrototypeOf(value) as unknown;
  if (prototype !== Object.prototype && prototype !== null) return structuredClone(value);
  const copy: Record<string, unknown> = {};
  for (const key of Object.keys(value)) {
    copy[key] = clonePlainValue((value as Record<string, unknown>)[key]);
  }
  return copy;
}

export const simpleDataTypes = ["boolean", "number", "string", "datetime"] as const;
export type SimpleDataType = (typeof simpleDataTypes)[number];

/** PostgreSQL logical domains layered over the four stable physical block encodings. */
export type SqlDomain =
  | { kind: "numeric"; precision?: number; scale?: number }
  | { kind: "json" | "jsonb" | "uuid" | "date" | "time" | "interval" }
  | { kind: "array"; element: string }
  | { kind: "enum"; name: string; values: string[] };

/** Validates the logical metadata shared by SQL DDL, the schema DSL, and restored catalogs. */
export function validateSqlDomain(domain: SqlDomain, context: string): SqlDomain {
  if (domain.kind === "numeric") {
    const { precision, scale } = domain;
    if (
      (precision !== undefined &&
        (!Number.isSafeInteger(precision) || precision < 1 || precision > 100_000)) ||
      (scale !== undefined && (!Number.isSafeInteger(scale) || scale < 0 || scale > 100_000)) ||
      (precision !== undefined && scale !== undefined && scale > precision)
    ) {
      throw new TypeError(`Invalid NUMERIC domain metadata: ${context}`);
    }
  }
  if (domain.kind === "array") {
    if (typeof domain.element !== "string") {
      throw new TypeError(
        `column.array() expects a SQL element type name string such as "integer" or "text": ${context}`,
      );
    }
    if (domain.element.trim().length === 0 || domain.element.trim() !== domain.element) {
      throw new TypeError(`ARRAY element type must be a trimmed non-empty name: ${context}`);
    }
  }
  if (domain.kind === "enum") {
    if (domain.name.trim().length === 0 || domain.name.trim() !== domain.name) {
      throw new TypeError(`Enum type name must be a trimmed non-empty name: ${context}`);
    }
    validateEnumValues(domain.values, domain.name);
  }
  return clonePlainRecord(domain);
}

/**
 * Declarative SQL write-time default. The spec is structured-clone-safe because it crosses the
 * worker boundary and persists in the catalog. Expressions are parsed and type-checked by the
 * engine before the catalog is changed, then evaluated once for every omitted insert slot.
 */
export type ColumnDefault =
  | { kind: "literal"; value: boolean | number | string | Date }
  | { kind: "expression"; sql: string }
  | { kind: "autoincrement" };

/** A stored generated-column expression, evaluated from the row on every insert and update. */
export interface ColumnGenerated {
  readonly kind: "stored";
  readonly sql: string;
}

export const MAX_ENUM_VALUES = 4_096;

/**
 * The single authority on which enum declarations are legal, shared by the schema DSL's
 * `column.enum()` and the engine's `createTable`: at least one value, every value a non-empty
 * string, no duplicates. Returns a defensive copy.
 */
export function validateEnumValues(values: readonly string[], context: string): string[] {
  if (values.length === 0) {
    throw new TypeError(`An enum needs at least one value: ${context}`);
  }
  if (values.length > MAX_ENUM_VALUES) {
    throw new RangeError(`An enum cannot exceed ${String(MAX_ENUM_VALUES)} values: ${context}`);
  }
  const seen = new Set<string>();
  for (const value of values) {
    if (typeof value !== "string" || value.length === 0) {
      throw new TypeError(`Enum values must be non-empty strings: ${context}`);
    }
    if (seen.has(value)) {
      throw new TypeError(`Duplicate enum value: ${context} has "${value}" twice`);
    }
    seen.add(value);
  }
  return [...values];
}

/**
 * The single authority on which default declarations are legal, shared by the schema DSL's
 * `table()` and the engine's `createTable` so the two entry points (and the wire path between
 * them) can never drift.
 */
export function validateColumnDefault(
  column: {
    name: string;
    type: SimpleDataType;
    integer?: true;
    sqlDomain?: SqlDomain;
    nullable: boolean;
    isUniqueKey: boolean;
    enumValues?: readonly string[];
  },
  defaultValue: ColumnDefault,
): void {
  switch (defaultValue.kind) {
    case "autoincrement":
      if (column.type !== "number") {
        throw new TypeError(`Auto-increment requires a number column: ${column.name}`);
      }
      if (!column.isUniqueKey) {
        throw new TypeError(`Auto-increment requires the unique key column: ${column.name}`);
      }
      return;
    case "expression":
      if (
        typeof defaultValue.sql !== "string" ||
        defaultValue.sql.length === 0 ||
        defaultValue.sql.trim() !== defaultValue.sql
      ) {
        throw new TypeError(`Default SQL must be a trimmed non-empty expression: ${column.name}`);
      }
      return;
    case "literal": {
      const value = defaultValue.value;
      const numericDomain = column.sqlDomain?.kind === "numeric";
      const correctType =
        column.type === "datetime"
          ? value instanceof Date && Number.isFinite(dateMilliseconds(value))
          : numericDomain
            ? typeof value === "number" || typeof value === "string"
            : typeof value === column.type;
      if (!correctType) {
        throw new TypeError(`Default literal must be a ${column.type}: ${column.name}`);
      }
      if (typeof value === "number" && !Number.isFinite(value)) {
        throw new TypeError(`Default literal must be finite: ${column.name}`);
      }
      if (column.integer === true && !Number.isSafeInteger(value)) {
        throw new TypeError(`Default literal must be a safe integer: ${column.name}`);
      }
      if (
        column.enumValues !== undefined &&
        typeof value === "string" &&
        !column.enumValues.includes(value)
      ) {
        throw new TypeError(`Default must be one of the enum values: ${column.name}`);
      }
      if (
        column.sqlDomain?.kind === "enum" &&
        typeof value === "string" &&
        !column.sqlDomain.values.includes(value)
      ) {
        throw new TypeError(`Default must be one of the enum values: ${column.name}`);
      }
      return;
    }
    // Storage restoration and untyped wire callers can still supply malformed catalog data.
    default:
      throw new TypeError(
        `Unknown default kind: ${String((defaultValue as { kind?: unknown }).kind)}`,
      );
  }
}

export type SecondaryIndexState = "building" | "ready" | "invalid";
