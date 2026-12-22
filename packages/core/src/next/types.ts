/**
 * Physical types of the new core: the one type system storage pages, log frames, spill pages,
 * vectors and executor IR share.
 *
 * Contract:
 * - A physical type fixes the in-memory layout (`layoutOf`) and the stored encoding family. Two
 *   values of one physical type compare and hash by the rules of that type alone; collation is a
 *   property of an expression, never of a stored type.
 * - SQL types map to physical types in exactly one place, `physicalTypeOf`. Nothing else
 *   inspects `SimpleDataType`, `integer`, `sqlDomain` or `withoutTimeZone`.
 * - Every int64-family value (int64, time, timestamp, decimal coefficients) is exact. The f64
 *   layout is a representation of an int64 vector whose values are all proven to lie in
 *   ±(2^53 − 1), never an approximation (see vector/int64.ts).
 * - There are no tagged strings. A DATE is int32 days, a NUMERIC is a scaled coefficient, an
 *   INTERVAL is three fields.
 */
import type { SimpleDataType, SqlDomain } from "../storage/types.js";
import { CATALOG_NATIVE_GRAMMAR } from "./durable-value-format.js";
export { integerInput } from "../numeric-input.js";

export interface BoolType {
  readonly kind: "bool";
}
/** SMALLINT and INTEGER. `bits` is the SQL range that writes and arithmetic check. */
export interface Int32Type {
  readonly kind: "int32";
  readonly bits: 16 | 32;
}
/** BIGINT. */
export interface Int64Type {
  readonly kind: "int64";
}
/** DOUBLE PRECISION. */
export interface Float64Type {
  readonly kind: "float64";
}
/**
 * REAL (C6): stored as Float32Array; kernels compute in f64 and round with `Math.fround` at every
 * point a value takes the REAL type (storage, casts, REAL-typed results).
 */
export interface Float32Type {
  readonly kind: "float32";
}
/**
 * NUMERIC. Values are a coefficient scaled by 10^scale plus a per-value display scale.
 * `precision`/`scale` null means unconstrained, as in PostgreSQL.
 */
export interface DecimalType {
  readonly kind: "decimal";
  readonly precision: number | null;
  readonly scale: number | null;
}
/** DATE: int32 days since 2000-01-01, PostgreSQL's epoch; ±infinity are INT32 min/max (temporal.ts). */
export interface DateType {
  readonly kind: "date";
}
/** TIME (without time zone): microseconds since midnight, 0 … 86_400_000_000. */
export interface TimeType {
  readonly kind: "time";
}
/**
 * TIMESTAMP / TIMESTAMPTZ: int64 µs since 2000-01-01T00:00:00Z (PostgreSQL's epoch, so its whole
 * range is exact); ±infinity are INT64 min/max (temporal.ts). The stored value is the same for
 * both; `zoned` changes rendering and casts only (the session time zone is always UTC).
 */
export interface TimestampType {
  readonly kind: "timestamp";
  readonly zoned: boolean;
}
/** INTERVAL: months (int32), days (int32), microseconds (int64), PostgreSQL's three fields. */
export interface IntervalType {
  readonly kind: "interval";
}
/**
 * TEXT / VARCHAR / CHAR: UTF-8 bytes. Equality and hashing are byte equality.
 * `maxLength` (VARCHAR(n), CHAR(n); additive, ruling R17.4) is the most characters (code points)
 * a stored value may have: an assignment cast of a longer value is SQLSTATE 22001, an explicit
 * cast truncates. `fixed` is CHAR(n): the same storage and rules, printed `character(n)`; values
 * are not blank-padded (a documented divergence from PostgreSQL). Absent: unbounded.
 */
export interface TextType {
  readonly kind: "text";
  readonly maxLength?: number;
  readonly fixed?: true;
}
/** Native bytes, described as BYTEA in catalogs. The SQL front end still refuses BYTEA. */
export interface BytesType {
  readonly kind: "bytes";
}
/** JSON (`binary: false`) keeps its text; JSONB (`binary: true`) stores its canonical text. */
export interface JsonType {
  readonly kind: "json";
  readonly binary: boolean;
}
/** UUID: 16 bytes, compared as bytes (PostgreSQL's order). */
export interface UuidType {
  readonly kind: "uuid";
}
/**
 * An enum: stored as the label's UTF-8 bytes (dictionary pages make that a code), ordered by
 * `labels` position. Labels are stored text, so adding a label never rewrites data.
 */
export interface EnumType {
  readonly kind: "enum";
  readonly name: string;
  readonly labels: readonly string[];
}
/**
 * An array of `element`: one reversible stored value per row (vector/array-value.ts; DECISIONS.md
 * C9). Not a key: it sorts and groups through exec/semantic.ts and cannot be indexed.
 */
export interface ArrayType {
  readonly kind: "array";
  readonly element: PhysicalType;
}
/**
 * Internal, never a SQL type: a snapshot-qualified row locator for late materialization
 * (vector/locator.ts). Valid only inside the query whose snapshot pin produced it.
 */
export interface LocatorType {
  readonly kind: "locator";
  readonly tableId: number;
}

export type PhysicalType =
  | BoolType
  | Int32Type
  | Int64Type
  | Float64Type
  | Float32Type
  | DecimalType
  | DateType
  | TimeType
  | TimestampType
  | IntervalType
  | TextType
  | BytesType
  | JsonType
  | UuidType
  | EnumType
  | ArrayType
  | LocatorType;

export type PhysicalKind = PhysicalType["kind"];

/**
 * The in-memory layout family of a type (vector/vector.ts defines each one):
 * - `bool`: Uint8Array, 0 or 1.
 * - `i32`: Int32Array.
 * - `int64`: exact 64-bit integers, either proven-safe Float64Array or BigInt64Array.
 * - `f64`: Float64Array of IEEE doubles (also row locators).
 * - `f32`: Float32Array (REAL).
 * - `decimal`: int64-family coefficients (or wide bigints) at one vector scale.
 * - `varlen`: UTF-8 / raw bytes plus Int32Array offsets.
 * - `fixed16`: 16 bytes per value.
 * - `interval`: months, days (Int32Array) and microseconds (int64-family).
 */
export type Layout =
  "bool" | "i32" | "int64" | "f64" | "f32" | "decimal" | "varlen" | "fixed16" | "interval";

export function layoutOf(type: PhysicalType): Layout {
  switch (type.kind) {
    case "bool":
      return "bool";
    case "int32":
    case "date":
      return "i32";
    case "int64":
    case "time":
    case "timestamp":
      return "int64";
    case "float64":
    case "locator":
      return "f64";
    case "float32":
      return "f32";
    case "decimal":
      return "decimal";
    case "text":
    case "bytes":
    case "json":
    case "enum":
    case "array":
      return "varlen";
    case "uuid":
      return "fixed16";
    case "interval":
      return "interval";
  }
}

/** Value range limits the type checks on write and in arithmetic. */
export const INT16_MIN = -32_768;
export const INT16_MAX = 32_767;
export const INT32_MIN = -2_147_483_648;
export const INT32_MAX = 2_147_483_647;
export const INT64_MIN = -(2n ** 63n);
export const INT64_MAX = 2n ** 63n - 1n;
/** C's isspace (PostgreSQL's input functions skip these around a value). */
const SPACE = "[ \\t\\n\\v\\f\\r]*";
const DIGITS = "\\d(?:_?\\d)*";
const NUMERIC_TEXT = new RegExp(
  `^${SPACE}([+-]?)(?:0([xob])((?:_?[0-9a-f])+)|(?:(${DIGITS})(?:\\.(${DIGITS})?)?|\\.(${DIGITS}))(?:e([+-]?${DIGITS}))?|(nan|infinity|inf))${SPACE}$`,
  "iu",
);
const RADIX_DIGITS = { x: /^[0-9a-f]+$/iu, o: /^[0-7]+$/u, b: /^[01]+$/u } as const;

/** Digits after a 0x, 0o or 0b prefix (their underscores dropped), or null when one is not of
 * that base. */
function radixValue(prefix: string, digits: string): bigint | null {
  const plain = digits.replaceAll("_", "");
  if (!RADIX_DIGITS[prefix.toLowerCase() as keyof typeof RADIX_DIGITS].test(plain)) return null;
  return BigInt(`0${prefix.toLowerCase()}${plain}`);
}

/** The common spelling, a sign, digits, a point and an exponent with nothing around them: a
 * subset of NUMERIC_TEXT, read without its underscores, spaces and other forms. */
const PLAIN_DECIMAL = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/u;
/** Digits without their underscores. */
const plain = (digits: string | undefined) =>
  digits === undefined ? "" : digits.includes("_") ? digits.replaceAll("_", "") : digits;

/** A finite NUMERIC value: `coefficient × 10^−scale`, `scale` its display scale (dscale). */
export interface NumericValue {
  readonly coefficient: bigint;
  readonly scale: number;
}

/** 10^0 … 10^22: every one is exact in a double. */
const EXACT_POW10: readonly number[] = Array.from({ length: 23 }, (_, k) => 10 ** k);
const SAFE_BIG = BigInt(Number.MAX_SAFE_INTEGER);

/** Finite decimal to a float, correctly rounded through its exact decimal text. */
export function decimalToFloat(c: bigint, scale: number): number {
  if (c >= -SAFE_BIG && c <= SAFE_BIG && scale >= 0 && scale <= 22)
    return safeDecimalToFloat(Number(c), scale);
  return Number(scale === 0 ? c.toString() : `${c.toString()}e-${String(scale)}`);
}

/**
 * `decimalToFloat` for a safe-integer coefficient. When `|c| ≤ 2^53 − 1` and `0 ≤ scale ≤ 22`,
 * both `c` and `10^scale` are exact doubles, so one IEEE division is the correctly rounded
 * quotient (Clinger's fast path) and equals the parse of the decimal text. A zero coefficient is
 * +0, as the text "0" parses.
 */
export function safeDecimalToFloat(c: number, scale: number): number {
  if (c === 0) return 0;
  if (scale >= 0 && scale <= 22 && Math.abs(c) <= Number.MAX_SAFE_INTEGER)
    return scale === 0 ? c : c / (EXACT_POW10[scale] ?? 1);
  return Number(scale === 0 ? BigInt(c).toString() : `${BigInt(c).toString()}e-${String(scale)}`);
}

/** PostgreSQL float to NUMERIC: 15 digits for float8, 6 for float4, and exact ties to even. */
export function floatToDecimal(x: number, significant: number): NumericValue {
  const magnitude = Math.abs(x);
  const [mantissa = "0", exponentText] = magnitude.toPrecision(significant).split("e");
  const exponent = exponentText === undefined ? 0 : Number(exponentText);
  const [whole = "0", fraction = ""] = mantissa.split(".");
  let coefficient = BigInt(whole + fraction);
  let scale = fraction.length - exponent;

  // toPrecision rounds the exact binary value, but chooses the larger magnitude at a tie.
  // An odd result at its lower midpoint should be one unit smaller. A fractional midpoint
  // must cancel every factor of five to be binary, then the numerator fits exactly in 53 bits.
  if (coefficient % 2n !== 0n) {
    const midpoint = (2n * coefficient - 1n) * 5n;
    const places = scale + 1;
    if (places <= 0) {
      if (Number.isInteger(magnitude) && BigInt(magnitude) === midpoint * 10n ** BigInt(-places))
        coefficient--;
    } else {
      const fives = 5n ** BigInt(places);
      if (midpoint % fives === 0n && Number(midpoint / fives) * 2 ** -places === magnitude)
        coefficient--;
    }
  }
  while (scale > 0 && coefficient % 10n === 0n) {
    coefficient /= 10n;
    scale--;
  }
  if (scale < 0) {
    coefficient *= 10n ** BigInt(-scale);
    scale = 0;
  }
  return { coefficient: x < 0 ? -coefficient : coefficient, scale };
}

/** Round an exact NUMERIC coefficient to a lower scale, half away from zero. */
export function roundDecimalCoefficient(c: bigint, from: number, to: number): bigint {
  const divisor = 10n ** BigInt(from - to);
  const q = c / divisor;
  const r = c - q * divisor;
  const twice = (r < 0n ? -r : r) * 2n;
  return twice >= divisor ? q + (c < 0n ? -1n : 1n) : q;
}

/** Apply a NUMERIC typmod exactly, or return null on overflow. For negative scales, check
 * precision at the declared scale and return the coefficient at scale zero for storage. */
export function applyDecimalTypmod(
  c: bigint,
  scale: number,
  target: number | null,
  limit: bigint | null,
): bigint | null {
  if (target !== null && scale > target) c = roundDecimalCoefficient(c, scale, target);
  else if (target !== null && scale < target) c *= 10n ** BigInt(target - scale);
  if (limit !== null && (c < 0n ? -c : c) >= limit) return null;
  return target !== null && target < 0 ? c * 10n ** BigInt(-target) : c;
}

/**
 * NUMERIC's input (PostgreSQL 16+'s numeric_in, numeric.c): `NaN` (no sign), `Infinity` or
 * `-Infinity` (also spelled inf, any case), or a sign, digits, a point and an exponent, with an
 * underscore between digits, or a 0x, 0o or 0b integer, between C spaces. Its value, or the code
 * numeric_in refuses it with: 22P02 for the syntax; 22003 "value overflows numeric format" for an
 * exponent past INT32_MAX / 2 (set_var_from_str), a display scale past 16,383, or a nonzero value
 * with more than 131,072 digits before the point (make_result's int16 weight). A zero takes any
 * exponent. Constants (lower/coerce.ts) and parameters (exec/parameters.ts) alike.
 *
 * Limit: numeric_in reports an exponent past INT32_MAX / 2, and a 0x, 0o or 0b integer past
 * NUMERIC_WEIGHT_MAX (set_var_from_non_decimal_integer_str), while it scans, so `1e1073741824x`, and
 * the hex of 10^131072 followed by `x`, are 22003 there and 22P02 here.
 */
export function numericInput(
  text: string,
): NumericValue | "NaN" | "Infinity" | "-Infinity" | "22P02" | "22003" {
  // The commonest spelling, a sign and at most 15 digits around one point, read as an exact
  // integer: below 10^15 every digit string is a safe integer, and its weight and scale are
  // far inside numeric_in's range. Anything else takes the general reading below.
  const length = text.length;
  if (length > 0 && length <= 17) {
    let at = 0;
    const first = text.charCodeAt(0);
    if (first === 45 || first === 43) at = 1; // - +
    let coefficient = 0;
    let digits = 0;
    let point = -1;
    for (; at < length; at++) {
      const code = text.charCodeAt(at);
      if (code >= 48 && code <= 57) {
        coefficient = coefficient * 10 + (code - 48);
        digits++;
      } else if (code === 46 && point === -1) point = at;
      else break;
    }
    if (at === length && digits > 0 && digits <= 15) {
      const scale = point === -1 ? 0 : length - point - 1;
      return { coefficient: BigInt(first === 45 ? -coefficient : coefficient), scale };
    }
  }
  const simple = PLAIN_DECIMAL.exec(text);
  if (simple !== null && (simple[2] !== "" || (simple[3] ?? "") !== ""))
    return decimalValue(
      simple[1] === "-",
      simple[2] ?? "",
      simple[3] ?? "",
      simple[4] === undefined ? 0 : Number(simple[4]),
    );
  const match = NUMERIC_TEXT.exec(text);
  if (match === null) return "22P02";
  const [, sign = "", prefix, radixDigits, whole, point, fractionOnly, exponentText, special] =
    match;
  const negative = sign === "-";
  if (special !== undefined) {
    if (special.toLowerCase() === "nan") return sign === "" ? "NaN" : "22P02";
    return negative ? "-Infinity" : "Infinity";
  }
  if (prefix !== undefined) {
    const value = radixValue(prefix, radixDigits ?? "");
    if (value === null) return "22P02";
    if (String(value).length > NUMERIC_MAX_WEIGHT_DIGITS) return "22003";
    return { coefficient: negative ? -value : value, scale: 0 };
  }
  const exponent = exponentText === undefined ? 0 : Number(plain(exponentText));
  return decimalValue(negative, plain(whole), plain(point ?? fractionOnly), exponent);
}

/** `±integral.fraction × 10^exponent` (decimal digits), or 22003 past numeric_in's range. */
function decimalValue(
  negative: boolean,
  integral: string,
  fraction: string,
  exponent: number,
): NumericValue | "22003" {
  if (Math.abs(exponent) > INT32_MAX >>> 1) return "22003";
  const digits = integral + fraction;
  const scale = Math.max(0, fraction.length - exponent);
  if (scale > NUMERIC_MAX_SCALE) return "22003";
  const first = digits.search(/[1-9]/u);
  if (first === -1) return { coefficient: 0n, scale };
  // The first nonzero digit's power of ten: a weight past 32,767 base-10,000 digits overflows.
  if (integral.length - first + exponent > NUMERIC_MAX_WEIGHT_DIGITS) return "22003";
  let coefficient = BigInt(digits);
  if (exponent > fraction.length) coefficient *= 10n ** BigInt(exponent - fraction.length);
  return { coefficient: negative ? -coefficient : coefficient, scale };
}
export const MICROS_PER_DAY = 86_400_000_000;
/** PostgreSQL's NUMERIC limits: 131,072 digits before the point, 16,383 after. */
export const NUMERIC_MAX_SCALE = 16_383;
const NUMERIC_MAX_WEIGHT_DIGITS = 131_072;
/** Current native enum sort keys store a two-byte declaration rank. */
export const ENUM_LABEL_LIMIT = CATALOG_NATIVE_GRAMMAR.maximumEnumLabels;
export const ENUM_LABEL_BYTES = CATALOG_NATIVE_GRAMMAR.maximumEnumLabelBytes;

/**
 * The front end's description of one column or typed expression, as the catalog and the
 * compiler carry it today, plus the declared SQL type name, which the current front end drops.
 *
 * `declaredTypeName` is required for exactness: today INTEGER, SMALLINT and BIGINT all compile to
 * `{ type: "number", integer: true }`, and REAL and DOUBLE to `{ type: "number" }`. Without the
 * name an integer column maps to int64 (it never narrows a value the old engine accepted), and a
 * floating column to float64. Lowering requires the name (C5): `requireDeclaredWidths`.
 */
export interface SqlTypeDescriptor {
  readonly type: SimpleDataType;
  readonly integer?: true;
  readonly sqlDomain?: SqlDomain;
  readonly withoutTimeZone?: true;
  readonly enumValues?: readonly string[];
  readonly declaredTypeName?: string;
  /** VARCHAR(n) / CHAR(n) (additive, R17.4): the declared width; CHAR without one is CHAR(1). */
  readonly declaredLength?: { readonly length: number; readonly fixed: boolean };
}

const INT16_NAMES = new Set(["SMALLINT", "INT2"]);
const INT32_NAMES = new Set(["INTEGER", "INT", "INT4"]);
const FLOAT32_NAMES = new Set(["REAL", "FLOAT4"]);

/**
 * C5: integer and floating widths must be declared before lowering. Throws for a numeric
 * descriptor without `declaredTypeName`, so a collapsed front-end type can never silently
 * become int64 or float64 in the new core.
 */
export function requireDeclaredWidths(descriptor: SqlTypeDescriptor, context: string): void {
  if (
    descriptor.type === "number" &&
    descriptor.sqlDomain === undefined &&
    descriptor.declaredTypeName === undefined
  )
    throw new TypeError(`Column ${context} has no declared SQL type name`);
}

/**
 * The single SQL → physical type mapping.
 *
 * | SQL                              | physical                         |
 * | -------------------------------- | -------------------------------- |
 * | BOOLEAN                          | bool                             |
 * | SMALLINT / INTEGER               | int32 (bits 16 / 32)             |
 * | BIGINT, integer without a name   | int64                            |
 * | DOUBLE PRECISION, number         | float64                          |
 * | REAL, FLOAT4                     | float32                          |
 * | NUMERIC(p, s)                    | decimal(p, s)                    |
 * | DATE                             | date                             |
 * | TIME                             | time                             |
 * | TIMESTAMP / TIMESTAMPTZ          | timestamp (zoned false / true)   |
 * | INTERVAL                         | interval                         |
 * | TEXT / VARCHAR / CHAR            | text                             |
 * | JSON / JSONB                     | json (binary false / true)       |
 * | UUID                             | uuid                             |
 * | named enum type                  | enum                             |
 * | string with enumValues           | text (separate column restriction) |
 * | element[]                        | array(element)                   |
 */
export function physicalTypeOf(descriptor: SqlTypeDescriptor): PhysicalType {
  const domain = descriptor.sqlDomain;
  if (domain !== undefined) {
    switch (domain.kind) {
      case "numeric":
        return {
          kind: "decimal",
          precision: domain.precision ?? null,
          scale: domain.scale ?? (domain.precision === undefined ? null : 0),
        };
      case "json":
        return { kind: "json", binary: false };
      case "jsonb":
        return { kind: "json", binary: true };
      case "uuid":
        return { kind: "uuid" };
      case "date":
        return { kind: "date" };
      case "time":
        return { kind: "time" };
      case "interval":
        return { kind: "interval" };
      case "enum":
        return { kind: "enum", name: domain.name, labels: [...domain.values] };
      case "array":
        return { kind: "array", element: physicalTypeOfName(domain.element) };
    }
  }
  switch (descriptor.type) {
    case "boolean":
      return { kind: "bool" };
    case "datetime":
      return { kind: "timestamp", zoned: descriptor.withoutTimeZone !== true };
    case "string": {
      // Native storage can carry bytes even though the SQL parser has no BYTEA surface yet.
      if (descriptor.declaredTypeName?.toUpperCase() === "BYTEA") return { kind: "bytes" };
      const width = descriptor.declaredLength;
      if (width === undefined) return { kind: "text" };
      return width.fixed
        ? { kind: "text", maxLength: width.length, fixed: true }
        : { kind: "text", maxLength: width.length };
    }
    case "number": {
      const name = descriptor.declaredTypeName?.toUpperCase();
      if (descriptor.integer !== true)
        return name !== undefined && FLOAT32_NAMES.has(name)
          ? { kind: "float32" }
          : { kind: "float64" };
      if (name !== undefined && INT16_NAMES.has(name)) return { kind: "int32", bits: 16 };
      if (name !== undefined && INT32_NAMES.has(name)) return { kind: "int32", bits: 32 };
      return { kind: "int64" };
    }
  }
}

const ELEMENT_TYPES: ReadonlyMap<string, PhysicalType> = new Map<string, PhysicalType>([
  ["BOOLEAN", { kind: "bool" }],
  ["BOOL", { kind: "bool" }],
  ["SMALLINT", { kind: "int32", bits: 16 }],
  ["INT2", { kind: "int32", bits: 16 }],
  ["INTEGER", { kind: "int32", bits: 32 }],
  ["INT", { kind: "int32", bits: 32 }],
  ["INT4", { kind: "int32", bits: 32 }],
  ["BIGINT", { kind: "int64" }],
  ["INT8", { kind: "int64" }],
  ["REAL", { kind: "float32" }],
  ["FLOAT4", { kind: "float32" }],
  ["FLOAT8", { kind: "float64" }],
  ["FLOAT", { kind: "float64" }],
  ["DOUBLE PRECISION", { kind: "float64" }],
  ["NUMERIC", { kind: "decimal", precision: null, scale: null }],
  ["DECIMAL", { kind: "decimal", precision: null, scale: null }],
  ["TEXT", { kind: "text" }],
  ["VARCHAR", { kind: "text" }],
  ["CHAR", { kind: "text" }],
  ["CHARACTER", { kind: "text" }],
  ["STRING", { kind: "text" }],
  ["DATE", { kind: "date" }],
  ["TIME", { kind: "time" }],
  ["TIMESTAMP", { kind: "timestamp", zoned: false }],
  ["TIMESTAMPTZ", { kind: "timestamp", zoned: true }],
  // The current engine's DATETIME reads as TIMESTAMP (without time zone).
  ["DATETIME", { kind: "timestamp", zoned: false }],
  ["INTERVAL", { kind: "interval" }],
  ["UUID", { kind: "uuid" }],
  ["JSON", { kind: "json", binary: false }],
  ["JSONB", { kind: "json", binary: true }],
]);

/** An array element type by its SQL name, as `SqlDomain` `array.element` carries it. */
export function physicalTypeOfName(name: string): PhysicalType {
  const type = ELEMENT_TYPES.get(name.trim().toUpperCase());
  if (type === undefined) throw new TypeError(`Unknown array element type: ${name}`);
  return type;
}

/**
 * A statistics bound in the type's stored encoding: int64 family as bigint, text as UTF-8 bytes in
 * byte order (possibly truncated, with a conservative upper bound), others as their value.
 */
export type StatValue = boolean | number | bigint | Uint8Array;

/**
 * Page and column-chunk statistics, shared by the manifest (format/) and planning and pruning
 * (exec/, lower/). Exact fields may prune; approximate ones (distinct estimates) are for planning
 * only and never authorize pruning or overflow shortcuts.
 */
export interface ColumnStatistics {
  readonly nullCount: number;
  /** Exact bounds, or null if unknown. */
  readonly min: StatValue | null;
  readonly max: StatValue | null;
  /** Dictionary entries, when the chunk is dictionary-encoded. */
  readonly dictionarySize: number | null;
}

/** Structural equality of two physical types. */
export function samePhysicalType(left: PhysicalType, right: PhysicalType): boolean {
  if (left.kind !== right.kind) return false;
  switch (left.kind) {
    case "int32":
      return left.bits === (right as Int32Type).bits;
    case "decimal": {
      const other = right as DecimalType;
      return left.precision === other.precision && left.scale === other.scale;
    }
    case "timestamp":
      return left.zoned === (right as TimestampType).zoned;
    case "text": {
      const other = right as TextType;
      return left.maxLength === other.maxLength && left.fixed === other.fixed;
    }
    case "json":
      return left.binary === (right as JsonType).binary;
    case "enum": {
      const other = right as EnumType;
      return (
        left.name === other.name &&
        left.labels.length === other.labels.length &&
        left.labels.every((label, index) => label === other.labels[index])
      );
    }
    case "array":
      return samePhysicalType(left.element, (right as ArrayType).element);
    case "locator":
      return left.tableId === (right as LocatorType).tableId;
    default:
      return true;
  }
}
