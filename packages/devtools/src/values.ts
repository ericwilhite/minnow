import type { QueryValue } from "./types.js";
import { dateIsoString, dateMilliseconds } from "./date-value.js";
import type { ColumnType } from "./sql/literal.js";

type ParseResult = { ok: true; value: QueryValue } | { ok: false; message: string };

/** The sentinel a person types to mean SQL NULL, since an empty box is ambiguous for strings. */
const nullInput = "NULL";

/**
 * Turns typed text into a value of the column's type, or explains why it cannot. Writes go through
 * the batch API rather than SQL text, so the value here is the value stored. An enum column takes
 * only its declared values; the check is here so the form refuses `pending` before the engine
 * does, with the accepted values in the message.
 */
export function parseInput(
  text: string,
  type: ColumnType,
  nullable: boolean,
  enumValues?: readonly string[],
  typeLabel?: string,
): ParseResult {
  const trimmed = text.trim();
  if (trimmed.length === 0 || trimmed.toUpperCase() === nullInput) {
    return nullable
      ? { ok: true, value: null }
      : { ok: false, message: "This column cannot be null." };
  }
  switch (type) {
    case "number": {
      const value = Number(trimmed);
      return Number.isFinite(value)
        ? { ok: true, value }
        : { ok: false, message: `Not a number: ${trimmed}` };
    }
    case "boolean": {
      const lowered = trimmed.toLowerCase();
      if (["true", "1", "yes"].includes(lowered)) return { ok: true, value: true };
      if (["false", "0", "no"].includes(lowered)) return { ok: true, value: false };
      return { ok: false, message: `Not a boolean: ${trimmed}` };
    }
    case "datetime": {
      const value = new Date(trimmed);
      return Number.isFinite(dateMilliseconds(value))
        ? { ok: true, value }
        : { ok: false, message: `Not a date: ${trimmed}` };
    }
    case "string":
      if (typeLabel?.trim().toUpperCase() === "BYTEA") {
        const bytes = parseByteaHex(trimmed);
        return bytes !== undefined
          ? { ok: true, value: bytes }
          : { ok: false, message: "Expected BYTEA hex like \\x0102ab" };
      }
      if (enumValues !== undefined && !enumValues.includes(trimmed)) {
        return { ok: false, message: `Not one of ${enumValues.join(", ")}: ${trimmed}` };
      }
      return { ok: true, value: trimmed };
  }
}

function parseByteaHex(text: string): Uint8Array | undefined {
  if (!text.startsWith("\\x") && !text.startsWith("\\X")) return undefined;
  const hex = text.slice(2);
  if (hex.length % 2 !== 0 || !/^[0-9a-fA-F]*$/u.test(hex)) return undefined;
  const bytes = new Uint8Array(hex.length / 2);
  for (let i = 0; i < bytes.length; i += 1) {
    bytes[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return bytes;
}

const hexDigits = "0123456789abcdef";

/** PostgreSQL hex-format representation for BYTEA values (`\x...`). */
/** Two lowercase hex digits per byte value, built once. */
const HEX_BYTES: readonly string[] = Array.from(
  { length: 256 },
  (_, byte) => (hexDigits[byte >> 4] ?? "") + (hexDigits[byte & 15] ?? ""),
);

export function byteaHex(value: Uint8Array): string {
  let text = "\\x";
  for (const byte of value) text += HEX_BYTES[byte] ?? "";
  return text;
}

function safeJsonFallback(value: unknown): string {
  const encoded = JSON.stringify(value, (_key, item: unknown) => {
    if (typeof item === "bigint") return item.toString();
    if (item instanceof Uint8Array) return byteaHex(item);
    return item;
  }) as string | undefined;
  return encoded ?? "null";
}

function arrayElementText(value: unknown, active: Set<object>): string {
  if (value === null || value === undefined) return "null";
  if (typeof value === "boolean") return value ? "true" : "false";
  if (typeof value === "bigint") return value.toString();
  if (typeof value === "number") {
    return Number.isFinite(value) ? (Object.is(value, -0) ? "-0" : String(value)) : "null";
  }
  if (value instanceof Date) {
    return Number.isFinite(dateMilliseconds(value)) ? JSON.stringify(dateIsoString(value)) : "null";
  }
  if (value instanceof Uint8Array) return JSON.stringify(byteaHex(value));
  if (typeof value === "string") return JSON.stringify(value);
  if (Array.isArray(value)) return formatArrayValue(value, active);
  return safeJsonFallback(value);
}

/** Compact JSON-style array text preserving exact bigint digits and `\x` BYTEA strings. */
export function formatArrayValue(value: readonly unknown[], active = new Set<object>()): string {
  if (active.has(value)) throw new TypeError("Cannot format a cyclic SQL array");
  active.add(value);
  try {
    return `[${value.map((item) => arrayElementText(item, active)).join(",")}]`;
  } finally {
    active.delete(value);
  }
}

/** The text an editor starts with for an existing value; the inverse of `parseInput`. */
export function formatForInput(value: QueryValue): string {
  const raw: unknown = value;
  if (raw === null || raw === undefined) return "";
  if (typeof raw === "string") return raw;
  if (typeof raw === "boolean") return raw ? "true" : "false";
  if (typeof raw === "number") return Object.is(raw, -0) ? "-0" : String(raw);
  if (typeof raw === "bigint") return raw.toString();
  if (raw instanceof Date) return Number.isFinite(dateMilliseconds(raw)) ? dateIsoString(raw) : "";
  if (raw instanceof Uint8Array) return byteaHex(raw);
  if (Array.isArray(raw)) return formatArrayValue(raw);
  return safeJsonFallback(raw);
}

/** How a value reads inside a confirmation, where NULL has to be distinguishable from "NULL". */
export function describeValue(value: QueryValue): string {
  const raw: unknown = value;
  if (raw === null || raw === undefined) return "NULL";
  if (typeof raw === "string") return `'${raw}'`;
  if (typeof raw === "boolean") return raw ? "true" : "false";
  if (typeof raw === "number") return Object.is(raw, -0) ? "-0" : String(raw);
  if (typeof raw === "bigint") return raw.toString();
  if (raw instanceof Date)
    return Number.isFinite(dateMilliseconds(raw)) ? dateIsoString(raw) : "Invalid Date";
  if (raw instanceof Uint8Array) return byteaHex(raw);
  if (Array.isArray(raw)) return formatArrayValue(raw);
  return safeJsonFallback(raw);
}

/** Placeholder text that shows the accepted shape rather than repeating the column name. */
export function inputHint(type: ColumnType, nullable: boolean, typeLabel?: string): string {
  const base =
    typeLabel?.trim().toUpperCase() === "BYTEA"
      ? "\\x0102"
      : type === "datetime"
        ? "2026-08-12T09:14:00Z"
        : type === "boolean"
          ? "true / false"
          : type;
  return nullable ? `${base} or NULL` : base;
}
