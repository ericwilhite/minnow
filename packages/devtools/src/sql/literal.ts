import type { QueryValue } from "@minnowdb/core";
import { dateIsoString, dateMilliseconds } from "../date-value.js";

/** The four logical column types, mirrored from the catalog. */
export type ColumnType = "boolean" | "number" | "string" | "datetime";

const INTEGER_TEXT = /^[+-]?\d+$/;
const NUMERIC_TEXT = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/;
const OFFSET_TIMESTAMP_TEXT =
  /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(\.\d+)?([+-])(\d{2})(?::?(\d{2}))?$/;

/**
 * Normalizes an explicit numeric UTC offset (`±HH:MM`, `±HHMM`, `±HH`) on a TIMESTAMPTZ string to
 * UTC (`...Z`) while keeping sub-second fractional digits byte-exact.
 */
function normalizeTimestamptzText(text: string): string {
  const match = OFFSET_TIMESTAMP_TEXT.exec(text);
  if (match === null) return text;
  const [, y, mo, d, h, mi, s, frac = "", sign, oh, om = "00"] = match;
  const offsetMinutes = (Number(oh) * 60 + Number(om)) * (sign === "+" ? 1 : -1);
  const utcMs =
    Date.UTC(Number(y), Number(mo) - 1, Number(d), Number(h), Number(mi), Number(s)) -
    offsetMinutes * 60_000;
  if (!Number.isFinite(utcMs)) return text;
  return `${dateIsoString(new Date(utcMs)).slice(0, 19)}${frac}Z`;
}

/**
 * Explorer targets accept complete query text, so every filter value the explorer sends is text
 * inside the statement. This module is the only place that turns a value into that text; nothing
 * else in the package concatenates a value into SQL. Keeping it in one tested function stops an
 * apostrophe in a name from turning into a syntax error — or into a different query.
 *
 * When `typeLabel` names a typed SQL column whose explorer representation is `"string"` (1.0
 * `TIMESTAMP`, `TIMESTAMPTZ`, `DATE`, `BIGINT`, `NUMERIC`), the literal carries the SQL type form
 * so comparisons and keyset cursors match without precision loss or local-timezone shifts.
 */
export function sqlLiteral(value: QueryValue, type: ColumnType, typeLabel?: string): string {
  if (value === null) return "NULL";
  switch (type) {
    case "string": {
      const label = typeLabel?.trim().toUpperCase();
      if (label === "DATE") {
        const text =
          value instanceof Date ? dateIsoString(value).slice(0, 10) : String(value).trim();
        return `DATE ${quoteString(text)}`;
      }
      if (label === "TIMESTAMP" || label === "TIMESTAMP WITHOUT TIME ZONE") {
        const text = typeof value === "string" ? value.trim() : toTimestampText(value);
        return `TIMESTAMP ${quoteString(text)}`;
      }
      if (label === "TIMESTAMPTZ" || label === "TIMESTAMP WITH TIME ZONE") {
        const text =
          typeof value === "string"
            ? normalizeTimestamptzText(value.trim())
            : toTimestampText(value);
        return `TIMESTAMP ${quoteString(text)}`;
      }
      if (label === "BIGINT" || label === "INT8") {
        const text = String(value).trim();
        if (INTEGER_TEXT.test(text)) return text;
      }
      if (
        label === "NUMERIC" ||
        label === "DECIMAL" ||
        label?.startsWith("NUMERIC(") ||
        label?.startsWith("DECIMAL(")
      ) {
        const text = String(value).trim();
        if (NUMERIC_TEXT.test(text)) return text;
      }
      return quoteString(String(value));
    }
    case "number": {
      const numeric = typeof value === "number" ? value : Number(value);
      if (!Number.isFinite(numeric)) {
        throw new TypeError(`Not a finite number: ${String(value)}`);
      }
      return String(numeric);
    }
    case "boolean":
      return value === true || value === "true" || value === 1 ? "TRUE" : "FALSE";
    case "datetime":
      return `TIMESTAMP ${quoteString(toTimestampText(value))}`;
  }
}

/** SQL escapes a quote by doubling it; there is no backslash escape to worry about. */
function quoteString(value: string): string {
  return `'${value.replaceAll("'", "''")}'`;
}

/**
 * A datetime is written to the millisecond, as an ISO instant in UTC — the engine's `TIMESTAMP`
 * literal reads exactly that text, and every datetime in a Minnow database is UTC already. Full
 * precision is what lets a keyset cursor address a datetime row exactly, and what makes a filter
 * on `10:30` mean half past ten rather than midnight.
 */
function toTimestampText(value: QueryValue): string {
  const date = value instanceof Date ? value : new Date(String(value));
  if (!Number.isFinite(dateMilliseconds(date))) {
    throw new TypeError(`Not a date: ${String(value)}`);
  }
  return dateIsoString(date);
}

const bareIdentifier = /^[A-Za-z_][A-Za-z0-9_]*$/;

/**
 * A name as the engine will read it back. A bare identifier goes through as-is; anything else —
 * a space, a hyphen, a quote — is written as a quoted identifier, which the engine reads as a plain
 * reference whatever it contains. The table's own name goes through here too, since the catalog
 * accepts any non-empty name for either.
 */
export function sqlIdentifier(name: string): string {
  if (name.length === 0) throw new TypeError("Empty identifier");
  return bareIdentifier.test(name) ? name : `"${name.replaceAll('"', '""')}"`;
}

/**
 * A column reference, always qualified — in WHERE and in ORDER BY alike. A column named after a
 * keyword — `case`, `null` — only parses with its table in front of it; qualifying every column
 * means the explorer never has to know which names are special. ORDER BY resolves a qualified
 * reference against the source table of `SELECT *`, so the same form serves both clauses.
 */
export function sqlColumn(table: string, column: string): string {
  return `${sqlIdentifier(table)}.${sqlIdentifier(column)}`;
}
