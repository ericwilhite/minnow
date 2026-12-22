import type { QueryRow, QueryValue } from "../types.js";
import { dateIsoString, dateMilliseconds } from "../date-value.js";
import { sqlIdentifier, sqlLiteral } from "../sql/literal.js";
import { byteaHex, formatArrayValue } from "../values.js";

/** A value as text for a file: dates as ISO instants, BYTEA as `\x...`, NULL as the empty field. */
function cellText(value: QueryValue): string {
  const raw: unknown = value;
  if (raw === null || raw === undefined) return "";
  if (typeof raw === "string") return raw;
  if (typeof raw === "boolean") return raw ? "true" : "false";
  if (typeof raw === "number") return Object.is(raw, -0) ? "-0" : String(raw);
  if (typeof raw === "bigint") return raw.toString();
  if (raw instanceof Date) return Number.isFinite(dateMilliseconds(raw)) ? dateIsoString(raw) : "";
  if (raw instanceof Uint8Array) return byteaHex(raw);
  if (Array.isArray(raw)) return formatArrayValue(raw);
  return formatJsonValue(raw, 0, new Set());
}

function csvField(text: string, delimiter: string): string {
  return /[\r\n"]/.test(text) || text.includes(delimiter)
    ? `"${text.replaceAll('"', '""')}"`
    : text;
}

export interface CsvOptions {
  /**
   * Whether the header row comes first (the default). A file written in batches sends it with
   * the first batch only, so a field's quoted newline can never be mistaken for a batch's header.
   */
  readonly includeHeader?: boolean;
}

/** RFC 4180 CSV with a header row; a tab delimiter makes it paste into a spreadsheet as cells. */
export function toCsv(
  columns: readonly string[],
  rows: readonly QueryRow[],
  delimiter: "," | "\t" = ",",
  options: CsvOptions = {},
): string {
  // One string built by appending, without a per-row array of fields or a joined line list.
  let text = "";
  if (options.includeHeader !== false) {
    let first = true;
    for (const column of columns) {
      if (!first) text += delimiter;
      first = false;
      text += csvField(column, delimiter);
    }
    text += "\n";
  }
  for (const row of rows) {
    let first = true;
    for (const column of columns) {
      if (!first) text += delimiter;
      first = false;
      text += csvField(cellText(row[column] ?? null), delimiter);
    }
    text += "\n";
  }
  return text;
}

/**
 * Formats any 0.x or 1.0 value as valid pretty-printed RFC 8259 JSON without calling
 * `JSON.stringify` on raw `bigint` values (which throws `TypeError`). `bigint` keeps its exact
 * decimal integer token (matching PostgreSQL `to_json(bigint)`), `Uint8Array` becomes a `\x...`
 * hex string, and arrays/objects recurse cleanly.
 */
function formatJsonValue(value: unknown, depth: number, active: Set<object>): string {
  if (value === null || value === undefined) return "null";
  if (typeof value === "boolean") return value ? "true" : "false";
  if (typeof value === "bigint") return value.toString();
  if (typeof value === "number") {
    return Number.isFinite(value) ? (Object.is(value, -0) ? "0" : String(value)) : "null";
  }
  if (typeof value === "string") return JSON.stringify(value);
  if (value instanceof Date) {
    return Number.isFinite(dateMilliseconds(value)) ? JSON.stringify(dateIsoString(value)) : "null";
  }
  if (value instanceof Uint8Array) return JSON.stringify(byteaHex(value));
  if (Array.isArray(value)) {
    if (value.length === 0) return "[]";
    if (active.has(value)) throw new TypeError("Cannot serialize a cyclic value as JSON");
    active.add(value);
    try {
      const childIndent = "  ".repeat(depth + 1);
      const closingIndent = "  ".repeat(depth);
      const items = value.map(
        (item) => `${childIndent}${formatJsonValue(item ?? null, depth + 1, active)}`,
      );
      return `[\n${items.join(",\n")}\n${closingIndent}]`;
    } finally {
      active.delete(value);
    }
  }
  if (typeof value === "object") {
    if (active.has(value)) throw new TypeError("Cannot serialize a cyclic value as JSON");
    const entries = Object.entries(value).filter(([, entryValue]) => entryValue !== undefined);
    if (entries.length === 0) return "{}";
    active.add(value);
    try {
      const childIndent = "  ".repeat(depth + 1);
      const closingIndent = "  ".repeat(depth);
      const lines = entries.map(
        ([key, entryValue]) =>
          `${childIndent}${JSON.stringify(key)}: ${formatJsonValue(entryValue, depth + 1, active)}`,
      );
      return `{\n${lines.join(",\n")}\n${closingIndent}}`;
    } finally {
      active.delete(value);
    }
  }
  return "null";
}

function formatJsonRow(columns: readonly string[], row: QueryRow, depth: number): string {
  const ordered = new Map<string, unknown>();
  for (const column of columns) ordered.set(column, row[column] ?? null);
  if (ordered.size === 0) return "{}";
  const childIndent = "  ".repeat(depth + 1);
  const closingIndent = "  ".repeat(depth);
  const active = new Set<object>();
  const lines: string[] = [];
  for (const [column, value] of ordered) {
    lines.push(
      `${childIndent}${JSON.stringify(column)}: ${formatJsonValue(value, depth + 1, active)}`,
    );
  }
  return `{\n${lines.join(",\n")}\n${closingIndent}}`;
}

/** A JSON array of objects, dates as ISO strings, in the result's column order. */
export function toJson(columns: readonly string[], rows: readonly QueryRow[]): string {
  if (rows.length === 0) return "[]";
  const items = rows.map((row) => `  ${formatJsonRow(columns, row, 1)}`);
  return `[\n${items.join(",\n")}\n]`;
}

/** One row, for a detail view or a clipboard. */
export function rowToJson(columns: readonly string[], row: QueryRow): string {
  return toJson(columns, [row])
    .replace(/^\[\n?|\n?\]$/g, "")
    .replace(/^ {2}/gm, "");
}

function insertSqlValue(value: unknown, active: Set<readonly unknown[]>): string {
  if (value === null || value === undefined) return "NULL";
  if (typeof value === "bigint") return value.toString();
  if (value instanceof Uint8Array) return sqlLiteral(value, "string", "BYTEA");
  if (Array.isArray(value)) {
    if (value.length === 0) return "'{}'";
    if (active.has(value)) throw new TypeError("Cannot serialize a cyclic SQL array");
    active.add(value);
    try {
      return `ARRAY[${value.map((item) => insertSqlValue(item ?? null, active)).join(", ")}]`;
    } finally {
      active.delete(value);
    }
  }
  if (typeof value === "number") return sqlLiteral(value, "number");
  if (typeof value === "boolean") return sqlLiteral(value, "boolean");
  if (value instanceof Date) return sqlLiteral(value, "datetime");
  if (typeof value === "string") return sqlLiteral(value, "string");
  return sqlLiteral(formatJsonValue(value, 0, new Set()), "string");
}

/**
 * The rows as INSERT statements the console can run against another database. Every value goes
 * through the literal encoder, typed by the value itself: the row is the only type information a
 * bare query result carries.
 */
export function toInsertSql(
  table: string,
  columns: readonly string[],
  rows: readonly QueryRow[],
): string {
  const target = sqlIdentifier(table);
  const names = columns.map(sqlIdentifier).join(", ");
  return rows
    .map((row) => {
      const values = columns
        .map((column) => insertSqlValue(row[column] ?? null, new Set()))
        .join(", ");
      return `INSERT INTO ${target} (${names}) VALUES (${values});`;
    })
    .join("\n");
}
