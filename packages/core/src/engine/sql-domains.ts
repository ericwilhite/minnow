import type { SqlDomain } from "../storage/types.js";
import { parseJson } from "../block-format/json-parse.js";
import { assertWellFormedString } from "../block-format/unicode.js";
import { dateIsoString, dateMilliseconds } from "../date-value.js";
import {
  postgresIntervalText,
  postgresTimeText,
  postgresTimestampJsonText,
  postgresTimestampText,
} from "./sql-datetime-text.js";
import { JsonNumber, parseJsonValue } from "./json-values.js";
import {
  MAX_SQL_SCALAR_RESULT_CHARACTERS,
  MAX_SQL_NUMERIC_DIGITS,
  MAX_SQL_STRUCTURED_VALUE_DEPTH,
  MAX_SQL_STRUCTURED_VALUE_ITEMS,
} from "./cache-limits.js";

/** Internal string encodings for PostgreSQL value domains carried by string vectors. */
const PREFIX = "\u0000minnow-domain:";
const TEXT_VALUE = `${PREFIX}text:`;
const NUMERIC = `${PREFIX}numeric:`;
const JSON_VALUE = `${PREFIX}json:`;
const JSONB_VALUE = `${PREFIX}jsonb:`;
const UUID_VALUE = `${PREFIX}uuid:`;
const DATE_VALUE = `${PREFIX}date:`;
const TIME_VALUE = `${PREFIX}time:`;
const INTERVAL_VALUE = `${PREFIX}interval:`;
const ARRAY_VALUE = `${PREFIX}array:`;
const COLLATION_VALUE = `${PREFIX}collation:`;
const ENUM_VALUE = `${PREFIX}enum:`;

/**
 * Protects an ordinary SQL string that happens to use the internal domain namespace. Physical
 * TEXT remains unchanged on disk; this wrapper is applied at execution boundaries so a user
 * value can never be mistaken for NUMERIC, INTERVAL, enum, or another tagged logical value.
 */
export function protectedSqlTextValue(value: string): string {
  return value.startsWith(PREFIX) ? TEXT_VALUE + value : value;
}

/** Removes only the ordinary-TEXT wrapper, leaving real domain values tagged. */
export function externalSqlTextValue(value: unknown): unknown {
  return typeof value === "string" && value.startsWith(TEXT_VALUE)
    ? value.slice(TEXT_VALUE.length)
    : value;
}

/** Explicit TEXT retains its type and must not be read as an unknown SQL string literal. */
export function typedSqlTextValue(value: string): string {
  return TEXT_VALUE + value;
}

interface DecimalParts {
  coefficient: bigint;
  scale: number;
}

function pow10(exponent: number): bigint {
  if (!Number.isSafeInteger(exponent) || exponent < 0 || exponent > 100_000) {
    throw new RangeError(`Decimal scale is outside the supported range: ${String(exponent)}`);
  }
  // Retaining every intermediate power up to 100,000 consumes quadratic memory in the number
  // of decimal digits. Native exponentiation constructs only the requested result.
  return 10n ** BigInt(exponent);
}

function decimalParts(value: string | number): DecimalParts {
  const source = String(value).trim();
  assertBoundedDomainString(source, "NUMERIC value");
  const match = /^([+-]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?$/.exec(source);
  if (match === null) throw new TypeError(`Invalid NUMERIC value: ${String(value)}`);
  const fraction = match[3] ?? match[4] ?? "";
  const digits = `${match[2] ?? "0"}${fraction}`.replace(/^0+(?=\d)/, "");
  if (digits.length > MAX_SQL_NUMERIC_DIGITS) {
    throw new RangeError(
      `NUMERIC value exceeds ${String(MAX_SQL_NUMERIC_DIGITS)} significant digits`,
    );
  }
  const exponent = Number(match[5] ?? 0);
  if (!Number.isSafeInteger(exponent)) throw new RangeError(`Invalid NUMERIC exponent: ${source}`);
  let coefficient = BigInt(digits || "0") * (match[1] === "-" ? -1n : 1n);
  let scale = fraction.length - exponent;
  if (scale < 0) {
    if (-scale > 100_000) {
      throw new RangeError(`NUMERIC exponent is outside the supported range: ${source}`);
    }
    coefficient *= pow10(-scale);
    scale = 0;
  }
  return { coefficient, scale };
}

function normalizeDecimal(parts: DecimalParts): DecimalParts {
  let { coefficient, scale } = parts;
  while (scale > 0 && coefficient % 10n === 0n) {
    coefficient /= 10n;
    scale -= 1;
  }
  return { coefficient, scale };
}

function rescaleDecimal(parts: DecimalParts, scale: number): DecimalParts {
  if (!Number.isSafeInteger(scale) || scale < 0 || scale > 100_000) {
    throw new RangeError(`NUMERIC scale is outside the supported range: ${String(scale)}`);
  }
  if (parts.scale <= scale) {
    return { coefficient: parts.coefficient * pow10(scale - parts.scale), scale };
  }
  const divisor = pow10(parts.scale - scale);
  let quotient = parts.coefficient / divisor;
  const remainder = parts.coefficient % divisor;
  if ((remainder < 0n ? -remainder : remainder) * 2n >= divisor) {
    quotient += parts.coefficient < 0n ? -1n : 1n;
  }
  return { coefficient: quotient, scale };
}

function formatDecimal(parts: DecimalParts): string {
  const negative = parts.coefficient < 0n;
  const digits = (negative ? -parts.coefficient : parts.coefficient).toString();
  if (parts.scale === 0) return `${negative ? "-" : ""}${digits}`;
  const padded = digits.padStart(parts.scale + 1, "0");
  const split = padded.length - parts.scale;
  return `${negative ? "-" : ""}${padded.slice(0, split)}.${padded.slice(split)}`;
}

function taggedDecimalParts(value: unknown): DecimalParts | undefined {
  if (typeof value !== "string" || !value.startsWith(NUMERIC)) return undefined;
  return decimalParts(value.slice(NUMERIC.length));
}

/** The fractional digits a finite number shows when written as a decimal: 1.25 has 2, 8 has 0. */
export function decimalScaleOfNumber(value: number): number {
  return normalizeDecimal(decimalParts(value)).scale;
}

export function isExactNumeric(value: unknown): value is string {
  return taggedDecimalParts(value) !== undefined;
}

/**
 * PostgreSQL's numeric ROUND and TRUNC at `digits` fractional places, which may be negative to
 * work left of the decimal point (`ROUND(12345.67, -1)` is 12350). ROUND is half away from
 * zero, TRUNC toward zero. The result is canonical; a caller wanting display scale reads it
 * from the inferred column domain.
 */
export function exactNumericRounded(
  value: string,
  digits: number,
  mode: "round" | "trunc",
): string {
  const parts = taggedDecimalParts(value);
  if (parts === undefined) throw new TypeError("ROUND and TRUNC take an exact NUMERIC value");
  if (!Number.isSafeInteger(digits) || digits > 100_000 || digits < -100_000) {
    throw new RangeError(`NUMERIC scale is outside the supported range: ${String(digits)}`);
  }
  let result = parts;
  if (parts.scale > digits) {
    const divisor = pow10(parts.scale - digits);
    let quotient = parts.coefficient / divisor;
    if (mode === "round") {
      const remainder = parts.coefficient % divisor;
      if ((remainder < 0n ? -remainder : remainder) * 2n >= divisor) {
        quotient += parts.coefficient < 0n ? -1n : 1n;
      }
    }
    result =
      digits >= 0
        ? { coefficient: quotient, scale: digits }
        : { coefficient: quotient * pow10(-digits), scale: 0 };
  }
  return boundedTaggedDomainValue(
    NUMERIC,
    formatDecimal(normalizeDecimal(result)),
    "NUMERIC result",
  );
}

/** ABS, FLOOR, CEIL, and SIGN over an exact NUMERIC value, as PostgreSQL's numeric variants. */
export function exactNumericUnary(name: "ABS" | "FLOOR" | "CEIL" | "SIGN", value: string): string {
  const parts = taggedDecimalParts(value);
  if (parts === undefined) throw new TypeError(`${name} takes an exact NUMERIC value`);
  const { coefficient, scale } = parts;
  let result: DecimalParts;
  if (name === "ABS") {
    result = { coefficient: coefficient < 0n ? -coefficient : coefficient, scale };
  } else if (name === "SIGN") {
    result = { coefficient: coefficient === 0n ? 0n : coefficient < 0n ? -1n : 1n, scale: 0 };
  } else {
    const divisor = pow10(scale);
    let quotient = coefficient / divisor;
    const remainder = coefficient % divisor;
    if (name === "FLOOR" && remainder < 0n) quotient -= 1n;
    if (name === "CEIL" && remainder > 0n) quotient += 1n;
    result = { coefficient: quotient, scale: 0 };
  }
  return boundedTaggedDomainValue(
    NUMERIC,
    formatDecimal(normalizeDecimal(result)),
    "NUMERIC result",
  );
}

export function exactNumericValue(
  value: unknown,
  precision?: number,
  scale?: number,
): string | null {
  if (value === null || value === undefined) return null;
  const raw =
    taggedDecimalParts(value) ??
    (typeof value === "number" || typeof value === "string" ? decimalParts(value) : undefined);
  if (raw === undefined) throw new TypeError("NUMERIC accepts a number or decimal string");
  const adjusted = scale === undefined ? normalizeDecimal(raw) : rescaleDecimal(raw, scale);
  if (precision !== undefined) {
    if (!Number.isSafeInteger(precision) || precision < 1 || precision > 100_000) {
      throw new RangeError(
        `NUMERIC precision is outside the supported range: ${String(precision)}`,
      );
    }
    const declaredScale = scale ?? 0;
    if (declaredScale > precision) {
      throw new TypeError("NUMERIC scale cannot exceed its precision");
    }
    const integer = adjusted.coefficient < 0n ? -adjusted.coefficient : adjusted.coefficient;
    const integerDigits = (integer / pow10(adjusted.scale)).toString().length;
    if (integer !== 0n && integerDigits > precision - declaredScale) {
      throw new RangeError(`NUMERIC(${String(precision)}, ${String(declaredScale)}) overflow`);
    }
  }
  return boundedTaggedDomainValue(
    NUMERIC,
    formatDecimal(normalizeDecimal(adjusted)),
    "NUMERIC value",
  );
}

/**
 * Tags a SQL numeric constant with its exact digits, as written. Unlike `exactNumericValue`
 * this does not canonicalize: trailing fractional zeros are PostgreSQL display scale, and
 * division selects its result scale from the operands' scales, so a literal's digits are part
 * of its meaning. Scientific notation is the exception — PostgreSQL expands the exponent when
 * it parses the literal, so `1.5e2` is `150` and `1e400` is the full digit string, and the
 * display scale comes from that expansion. The text is still validated and bounded.
 */
export function exactNumericLiteral(text: string): string {
  const parts = decimalParts(text);
  const plain = /[eE]/.test(text) ? formatDecimal(parts) : text;
  return boundedTaggedDomainValue(NUMERIC, plain, "NUMERIC literal");
}

/**
 * The Float64 this exact numeric value reads back identically from — the nearest float's
 * canonical rendering re-parses to the same decimal value, so `0.1` qualifies while
 * `9007199254740993` does not — or undefined when the trip through a number would visibly
 * round. A value that survives stays an ordinary number so every number-typed path keeps
 * running; only visibly rounded values stay tagged NUMERIC.
 */
export function exactNumericAsNumber(value: string): number | undefined {
  const parts = taggedDecimalParts(value);
  if (parts === undefined) return undefined;
  const candidate = Number(value.slice(NUMERIC.length));
  if (!Number.isFinite(candidate)) return undefined;
  const roundTrip = normalizeDecimal(decimalParts(String(candidate)));
  const exact = normalizeDecimal(parts);
  return roundTrip.coefficient === exact.coefficient && roundTrip.scale === exact.scale
    ? candidate
    : undefined;
}

/**
 * The leading base-10000 digit of a decimal, aligned at the decimal point the way PostgreSQL's
 * NUMERIC digit array is: group k covers the decimal digits at 10^(4k)..10^(4k+3). `weight` is
 * the group index of the first nonzero group and `firstDigit` its value (1..9999); zero reports
 * both as 0, matching PostgreSQL's defaults when no nonzero digit exists.
 */
function nbaseLeading(parts: DecimalParts): { weight: number; firstDigit: number } {
  const magnitude = parts.coefficient < 0n ? -parts.coefficient : parts.coefficient;
  if (magnitude === 0n) return { weight: 0, firstDigit: 0 };
  const fractionGroups = Math.ceil(parts.scale / 4);
  const aligned = magnitude * pow10(fractionGroups * 4 - parts.scale);
  const groups = Math.ceil(aligned.toString().length / 4);
  return {
    weight: groups - 1 - fractionGroups,
    firstDigit: Number(aligned / pow10((groups - 1) * 4)),
  };
}

/**
 * PostgreSQL's `select_div_scale`: the fractional digits a NUMERIC quotient is computed and
 * rounded to. The estimated quotient weight guarantees roughly sixteen significant digits, and
 * the result never displays fewer fractional digits than either operand. `minimumScale` stands
 * in for display scale the canonical encoding cannot carry: PostgreSQL floors this selection at
 * each operand's dscale, which for an AVG over a declared-scale column is that declared scale.
 */
function quotientScale(a: DecimalParts, b: DecimalParts, minimumScale: number): number {
  const leftLeading = nbaseLeading(a);
  const rightLeading = nbaseLeading(b);
  let estimatedWeight = leftLeading.weight - rightLeading.weight;
  if (leftLeading.firstDigit <= rightLeading.firstDigit) estimatedWeight -= 1;
  const scale = Math.max(16 - estimatedWeight * 4, a.scale, b.scale, minimumScale, 0);
  return Math.min(scale, 1000);
}

/**
 * A remainder, integer quotient, or sign without JavaScript's negative zero: `-4 % 4` is `-0` in
 * JavaScript and `0` in PostgreSQL, which has `%`, `MOD`, and `DIV` only for integers and NUMERIC,
 * neither of which has a negative zero, and whose float8 `SIGN(-0)` is `0`. Every other value,
 * NaN included, is returned unchanged.
 */
export function computedNumber(value: number): number {
  return value + 0;
}

export function exactNumericBinary(
  operator: "+" | "-" | "*" | "/" | "%",
  left: unknown,
  right: unknown,
  minimumQuotientScale = 0,
  // Stored and returned values are canonical (trailing fractional zeros stripped). Constant
  // folding keeps the computed scale instead: PostgreSQL carries display scale through each
  // step — max for +, -, %, the operands' sum for *, the selected scale for / — and a later
  // division selects its own scale from it, so folding must not strip what execution never sees.
  canonicalize = true,
): string | null | undefined {
  const leftTagged = taggedDecimalParts(left);
  const rightTagged = taggedDecimalParts(right);
  if (leftTagged === undefined && rightTagged === undefined) return undefined;
  const a = leftTagged ?? decimalParts(typeof left === "number" ? left : String(left));
  const b = rightTagged ?? decimalParts(typeof right === "number" ? right : String(right));
  if ((operator === "/" || operator === "%") && b.coefficient === 0n) return null;
  let result: DecimalParts;
  if (operator === "+" || operator === "-") {
    const scale = Math.max(a.scale, b.scale);
    const ac = a.coefficient * pow10(scale - a.scale);
    const bc = b.coefficient * pow10(scale - b.scale);
    result = { coefficient: operator === "+" ? ac + bc : ac - bc, scale };
  } else if (operator === "*") {
    result = { coefficient: a.coefficient * b.coefficient, scale: a.scale + b.scale };
  } else if (operator === "%") {
    const scale = Math.max(a.scale, b.scale);
    result = {
      coefficient:
        (a.coefficient * pow10(scale - a.scale)) % (b.coefficient * pow10(scale - b.scale)),
      scale,
    };
  } else {
    // PostgreSQL NUMERIC division computes to its selected result scale and rounds the final
    // digit half away from zero; matching the scale selection keeps every rendered digit in
    // agreement, deterministically and without ever crossing binary Float64.
    const scale = quotientScale(a, b, minimumQuotientScale);
    const numerator = a.coefficient * pow10(scale + b.scale);
    const denominator = b.coefficient * pow10(a.scale);
    let coefficient = numerator / denominator;
    const remainder = numerator % denominator;
    const magnitude = denominator < 0n ? -denominator : denominator;
    if ((remainder < 0n ? -remainder : remainder) * 2n >= magnitude) {
      coefficient += numerator < 0n !== denominator < 0n ? -1n : 1n;
    }
    result = { coefficient, scale };
  }
  return boundedTaggedDomainValue(
    NUMERIC,
    formatDecimal(canonicalize ? normalizeDecimal(result) : result),
    "NUMERIC result",
  );
}

export function exactNumericCompare(left: unknown, right: unknown): number | undefined {
  const leftTagged = taggedDecimalParts(left);
  const rightTagged = taggedDecimalParts(right);
  if (leftTagged === undefined && rightTagged === undefined) return undefined;
  const a =
    leftTagged ??
    (typeof left === "number" || typeof left === "string" ? decimalParts(left) : undefined);
  const b =
    rightTagged ??
    (typeof right === "number" || typeof right === "string" ? decimalParts(right) : undefined);
  if (a === undefined || b === undefined) return undefined;
  const scale = Math.max(a.scale, b.scale);
  const ac = a.coefficient * pow10(scale - a.scale);
  const bc = b.coefficient * pow10(scale - b.scale);
  return ac === bc ? 0 : ac < bc ? -1 : 1;
}

/** Integer quotient, toward zero, without rounding the dividend through a binary float. */
export function exactNumericIntegerDivision(left: unknown, right: unknown): string | undefined {
  const a = taggedDecimalParts(left);
  const b = taggedDecimalParts(right);
  if (a === undefined && b === undefined) return undefined;
  const dividend = a ?? decimalParts(String(externalSqlDomainValue(left)));
  const divisor = b ?? decimalParts(String(externalSqlDomainValue(right)));
  if (divisor.coefficient === 0n) throw new TypeError("DIV by zero");
  const scale = Math.max(dividend.scale, divisor.scale);
  const quotient =
    (dividend.coefficient * pow10(scale - dividend.scale)) /
    (divisor.coefficient * pow10(scale - divisor.scale));
  return boundedTaggedDomainValue(NUMERIC, quotient.toString(), "DIV result");
}

interface JsonEncodingState {
  readonly active: Set<object>;
  readonly pieces: string[];
  items: number;
  length: number;
  readonly exactNumbers: boolean;
}

/**
 * Serializes a JSON value while bounding traversal, nesting, and output before concatenation.
 * Canonical mode sorts object names directly in the wire text (including integer-looking names,
 * which JavaScript object enumeration would otherwise silently reorder).
 */
export function boundedJsonText(
  value: unknown,
  canonical: boolean,
  label = "JSON value",
  exactNumbers = false,
): string {
  // A scalar is one piece: no traversal state to build. JSON_OBJECT and JSON_ARRAY encode every
  // member this way, so this is most calls.
  const scalar = scalarJsonText(value, label, exactNumbers);
  if (scalar !== undefined) {
    if (scalar.length > MAX_SQL_SCALAR_RESULT_CHARACTERS) {
      throw new RangeError(
        `${label} exceeds ${String(MAX_SQL_SCALAR_RESULT_CHARACTERS)} characters`,
      );
    }
    return scalar;
  }
  const state: JsonEncodingState = {
    active: new Set(),
    pieces: [],
    items: 0,
    length: 0,
    exactNumbers,
  };
  encodeBoundedJson(value, canonical, label, 0, state);
  return state.pieces.join("");
}

function encodeBoundedJson(
  value: unknown,
  canonical: boolean,
  label: string,
  depth: number,
  state: JsonEncodingState,
): void {
  state.items += 1;
  if (state.items > MAX_SQL_STRUCTURED_VALUE_ITEMS) {
    throw new RangeError(
      `${label} cannot exceed ${String(MAX_SQL_STRUCTURED_VALUE_ITEMS)} values and names`,
    );
  }
  if (depth > MAX_SQL_STRUCTURED_VALUE_DEPTH) {
    throw new RangeError(`${label} cannot exceed ${String(MAX_SQL_STRUCTURED_VALUE_DEPTH)} levels`);
  }
  const scalar = scalarJsonText(value, label, state.exactNumbers);
  if (scalar !== undefined) {
    appendJsonPiece(state, scalar, label);
    return;
  }
  if (typeof value !== "object" || value === null) {
    throw new TypeError(`${label} cannot be represented as JSON`);
  }
  const object = value;
  if (state.active.has(object)) throw new TypeError(`${label} cannot contain a cycle`);
  state.active.add(object);
  try {
    if (Array.isArray(value)) {
      appendJsonPiece(state, "[", label);
      for (let index = 0; index < value.length; index += 1) {
        if (index > 0) appendJsonPiece(state, ",", label);
        encodeBoundedJson(value[index], canonical, label, depth + 1, state);
      }
      appendJsonPiece(state, "]", label);
      return;
    }
    const prototype: unknown = Object.getPrototypeOf(value);
    if (prototype !== Object.prototype && prototype !== null) {
      throw new TypeError(`${label} accepts only JSON objects, arrays, and scalar values`);
    }
    const record = value as Record<string, unknown>;
    // Object.keys() would allocate one array slot per property before the item cap can fire.
    // Plain JSON objects need no prototype walk, so collect at most the admitted count instead.
    const keys: string[] = [];
    for (const key in record) {
      if (!Object.hasOwn(record, key)) continue;
      if (keys.length >= MAX_SQL_STRUCTURED_VALUE_ITEMS - state.items) {
        throw new RangeError(
          `${label} cannot exceed ${String(MAX_SQL_STRUCTURED_VALUE_ITEMS)} values and names`,
        );
      }
      keys.push(key);
    }
    if (canonical) keys.sort();
    appendJsonPiece(state, "{", label);
    for (let index = 0; index < keys.length; index += 1) {
      const key = keys[index] ?? "";
      state.items += 1;
      if (state.items > MAX_SQL_STRUCTURED_VALUE_ITEMS) {
        throw new RangeError(
          `${label} cannot exceed ${String(MAX_SQL_STRUCTURED_VALUE_ITEMS)} values and names`,
        );
      }
      assertBoundedDomainString(key, `${label} object name`);
      if (index > 0) appendJsonPiece(state, ",", label);
      appendJsonPiece(state, JSON.stringify(key), label);
      appendJsonPiece(state, ":", label);
      encodeBoundedJson(record[key], canonical, label, depth + 1, state);
    }
    appendJsonPiece(state, "}", label);
  } finally {
    state.active.delete(object);
  }
}

/** A JSON scalar's text, or undefined for an array, an object, or a value JSON cannot hold. */
function scalarJsonText(value: unknown, label: string, exactNumbers: boolean): string | undefined {
  if (value === null) return "null";
  if (value instanceof JsonNumber) return value.text;
  if (typeof value === "boolean") return value ? "true" : "false";
  if (typeof value === "number") {
    if (!Number.isFinite(value)) throw new TypeError("JSON numbers must be finite");
    return exactNumbers ? new JsonNumber(String(value)).text : JSON.stringify(value);
  }
  if (typeof value === "string") {
    assertBoundedDomainString(value, label);
    return JSON.stringify(value);
  }
  if (value instanceof Date) {
    // to_json's ISO 8601 rendering of a timestamp with time zone in a UTC session.
    return JSON.stringify(postgresTimestampJsonText(dateMilliseconds(value), true));
  }
  return undefined;
}

function appendJsonPiece(state: JsonEncodingState, piece: string, label: string): void {
  const next = state.length + piece.length;
  if (!Number.isSafeInteger(next) || next > MAX_SQL_SCALAR_RESULT_CHARACTERS) {
    throw new RangeError(`${label} exceeds ${String(MAX_SQL_SCALAR_RESULT_CHARACTERS)} characters`);
  }
  state.length = next;
  state.pieces.push(piece);
}

function assertBoundedDomainString(value: string, label: string): void {
  if (value.length > MAX_SQL_SCALAR_RESULT_CHARACTERS) {
    throw new RangeError(`${label} exceeds ${String(MAX_SQL_SCALAR_RESULT_CHARACTERS)} characters`);
  }
  assertWellFormedString(value, label);
}

export function jsonDomainValue(value: unknown, binary: boolean): string | null {
  if (value === null || value === undefined) return null;
  let parsed: unknown = value;
  if (typeof value === "string") {
    const prefix = value.startsWith(JSONB_VALUE)
      ? JSONB_VALUE
      : value.startsWith(JSON_VALUE)
        ? JSON_VALUE
        : undefined;
    const source = prefix === undefined ? value : value.slice(prefix.length);
    assertBoundedDomainString(source, "JSON value");
    try {
      parsed = parseJsonValue(source);
    } catch (error) {
      if (!(error instanceof SyntaxError)) throw error;
      throw new TypeError("Invalid JSON value", { cause: error });
    }
  }
  const text = boundedJsonText(parsed, binary, binary ? "JSONB value" : "JSON value", true);
  return boundedTaggedDomainValue(
    binary ? JSONB_VALUE : JSON_VALUE,
    text,
    binary ? "JSONB value" : "JSON value",
  );
}

/** Returns the JSON document carried by an internal JSON/JSONB scalar, if any. */
export function jsonDomainDocument(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  if (value.startsWith(JSONB_VALUE)) return value.slice(JSONB_VALUE.length);
  if (value.startsWith(JSON_VALUE)) return value.slice(JSON_VALUE.length);
  return undefined;
}

/**
 * Tags already-constructed JSON without parsing and re-stringifying it. The validation parse
 * rejects malformed documents, while retaining duplicate object names and the constructor's
 * exact member order for embedding in an outer JSON value.
 */
export function preservedJsonDomainValue(document: string, binary = false): string {
  assertBoundedDomainString(document, binary ? "JSONB value" : "JSON value");
  try {
    parseJsonValue(document);
  } catch (error) {
    if (!(error instanceof SyntaxError)) throw error;
    throw new TypeError("Invalid JSON value", { cause: error });
  }
  return boundedTaggedDomainValue(
    binary ? JSONB_VALUE : JSON_VALUE,
    document,
    binary ? "JSONB value" : "JSON value",
  );
}

/**
 * Joins JSON text the engine wrote itself from encoded scalar members — what `jsonConstructor`
 * builds when no member is a document — into a JSON-domain value, which a validating parse could
 * only confirm. The tag is joined with the text, so the value is one flat string rather than a
 * tag and a document to be copied together on first use. The caller has bounded the length and
 * hands over `pieces`. Anything else goes through `preservedJsonDomainValue`.
 */
export function builtJsonDomainValue(pieces: string[]): string {
  pieces.unshift(JSON_VALUE);
  return pieces.join("");
}

export function uuidDomainValue(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value !== "string") throw new TypeError("UUID accepts a string value");
  assertBoundedDomainString(value, "UUID value");
  const source = (
    value.startsWith(UUID_VALUE) ? value.slice(UUID_VALUE.length) : value
  ).toLowerCase();
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(source)) {
    throw new TypeError(`Invalid UUID value: ${value}`);
  }
  return UUID_VALUE + source;
}

/** Canonical, zoneless SQL DATE value. No JavaScript time zone participates in validation. */
export function dateDomainValue(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  let source: string;
  if (value instanceof Date) {
    if (!Number.isFinite(value.getTime())) throw new TypeError("DATE accepts a valid Date value");
    source = dateIsoString(value).slice(0, 10);
  } else if (typeof value === "string") {
    assertBoundedDomainString(value, "DATE value");
    source = value.startsWith(DATE_VALUE) ? value.slice(DATE_VALUE.length) : value;
  } else {
    throw new TypeError("DATE accepts a YYYY-MM-DD string value");
  }
  // PostgreSQL's date input also takes a timestamp's text and keeps its day: the time of day and
  // any zone after it are read and dropped (`'2026-02-05 10:00:00'::date` is 2026-02-05).
  const match =
    /^(\d{4})-(\d{2})-(\d{2})(?:[ T](?:[01]\d|2[0-4]):[0-5]\d(?::[0-5]\d(?:\.\d{1,6})?)?(?: ?(?:Z|[+-]\d{2}(?::?\d{2})?))?)?$/.exec(
      source,
    );
  const year = Number(match?.[1]);
  const month = Number(match?.[2]);
  const day = Number(match?.[3]);
  const leap = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  const days = [31, leap ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
  if (
    match === null ||
    year < 1 ||
    month < 1 ||
    month > 12 ||
    day < 1 ||
    day > (days[month - 1] ?? 0)
  ) {
    throw new TypeError(`Invalid DATE value: ${String(value)}`);
  }
  return DATE_VALUE + source.slice(0, 10);
}

export function isDateDomainValue(value: unknown): value is string {
  return typeof value === "string" && value.startsWith(DATE_VALUE);
}

export function timeDomainValue(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value !== "string") throw new TypeError("TIME accepts a string value");
  assertBoundedDomainString(value, "TIME value");
  const source = value.startsWith(TIME_VALUE) ? value.slice(TIME_VALUE.length) : value;
  const match = /^(\d{2}):(\d{2})(?::(\d{2})(\.\d{1,6})?)?$/.exec(source);
  const hours = match?.[1];
  const minutes = match?.[2];
  if (
    match === null ||
    hours === undefined ||
    minutes === undefined ||
    Number(hours) > 23 ||
    Number(minutes) > 59 ||
    Number(match[3] ?? 0) > 59
  ) {
    throw new TypeError(`Invalid TIME value: ${value}`);
  }
  return TIME_VALUE + `${hours}:${minutes}:${match[3] ?? "00"}${match[4] ?? ""}`;
}

export function intervalDomainValue(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value !== "string") throw new TypeError("INTERVAL accepts a string value");
  assertBoundedDomainString(value, "INTERVAL value");
  if (value.startsWith(INTERVAL_VALUE)) {
    const source = value.slice(INTERVAL_VALUE.length);
    let decoded: unknown;
    try {
      decoded = parseJson(source);
    } catch {
      throw new TypeError("Invalid tagged INTERVAL value");
    }
    if (
      !Array.isArray(decoded) ||
      decoded.length !== 3 ||
      !decoded.every((part) => Number.isSafeInteger(part)) ||
      JSON.stringify(decoded) !== source
    ) {
      throw new TypeError("Invalid tagged INTERVAL value");
    }
    return value;
  }
  const [months, days, microseconds] = parsedIntervalText(value);
  return boundedTaggedDomainValue(
    INTERVAL_VALUE,
    JSON.stringify([months, days, microseconds]),
    "INTERVAL value",
  );
}

const MICROSECONDS_PER_DAY = 86_400_000_000;

/** One interval unit: how many months, days, or microseconds one of it is. */
interface IntervalUnit {
  readonly months?: number;
  readonly days?: number;
  readonly usecs?: number;
}

function intervalUnitNames(
  names: readonly string[],
  unit: IntervalUnit,
): Array<[string, IntervalUnit]> {
  return names.map((name) => [name, unit]);
}

/** The interval units PostgreSQL's input accepts, by every spelling it accepts. */
const intervalUnits: ReadonlyMap<string, IntervalUnit> = new Map([
  ...intervalUnitNames(["millennium", "millennia", "millenniums", "mil", "mils"], {
    months: 12_000,
  }),
  ...intervalUnitNames(["century", "centuries", "cent", "c"], { months: 1_200 }),
  ...intervalUnitNames(["decade", "decades", "dec", "decs"], { months: 120 }),
  ...intervalUnitNames(["year", "years", "yr", "yrs", "y"], { months: 12 }),
  // Not PostgreSQL's: interval arithmetic here has always read a quarter as three months.
  ...intervalUnitNames(["quarter", "quarters"], { months: 3 }),
  ...intervalUnitNames(["month", "months", "mon", "mons"], { months: 1 }),
  ...intervalUnitNames(["week", "weeks", "w"], { days: 7 }),
  ...intervalUnitNames(["day", "days", "d"], { days: 1 }),
  ...intervalUnitNames(["hour", "hours", "hr", "hrs", "h"], { usecs: 3_600_000_000 }),
  ...intervalUnitNames(["minute", "minutes", "min", "mins", "m"], { usecs: 60_000_000 }),
  ...intervalUnitNames(["second", "seconds", "sec", "secs", "s"], { usecs: 1_000_000 }),
  ...intervalUnitNames(["millisecond", "milliseconds", "msec", "msecs", "ms"], { usecs: 1_000 }),
  ...intervalUnitNames(["microsecond", "microseconds", "usec", "usecs", "us"], { usecs: 1 }),
]);

const INTERVAL_TIME_FIELD = /([+-]?)(\d+):(\d{1,2})(?::(\d{1,2})(?:\.(\d*))?)?/y;
const INTERVAL_UNIT_FIELD = /([+-]?(?:\d+(?:\.\d*)?|\.\d+))\s*([a-z]+)/y;

/**
 * Reads PostgreSQL's interval input into [months, days, microseconds]: number-unit pairs
 * (`2 years`, `3 mons`, `-1 day`, `1.5 hours`), a signed `HH:MM[:SS[.ffffff]]` time field, an
 * optional leading `@`, and a trailing `ago`. That covers every interval PostgreSQL's own output
 * writes, so `CAST(CAST(i AS TEXT) AS INTERVAL)` returns `i`. A fraction cascades down the way
 * PostgreSQL's does: a fractional year to whole months, a fractional month to 30-day days, a
 * fractional day or week to time.
 */
function parsedIntervalText(value: string): [number, number, number] {
  const source = value.trim().toLowerCase();
  let months = 0;
  let days = 0;
  let microseconds = 0;
  let matched = 0;
  let at = source.startsWith("@") ? 1 : 0;
  let ago = false;
  const addDays = (amount: number): void => {
    const whole = Math.trunc(amount);
    days += whole;
    microseconds += Math.round((amount - whole) * MICROSECONDS_PER_DAY);
  };
  while (at < source.length) {
    const code = source.charCodeAt(at);
    if (code === 32 || (code >= 9 && code <= 13)) {
      at += 1;
      continue;
    }
    if (source.startsWith("ago", at) && source.slice(at + 3).trim() === "" && matched > 0) {
      ago = true;
      break;
    }
    INTERVAL_TIME_FIELD.lastIndex = at;
    const time = INTERVAL_TIME_FIELD.exec(source);
    if (time !== null) {
      const minutes = Number(time[3]);
      const seconds = Number(time[4] ?? "0");
      if (minutes > 59 || seconds > 59) throw new TypeError(`Invalid INTERVAL value: ${value}`);
      const fraction = time[5] ?? "";
      const fractionMicroseconds =
        fraction === "" ? 0 : Math.round(Number(`0.${fraction}`) * 1_000_000);
      const magnitude =
        Number(time[2]) * 3_600_000_000 + minutes * 60_000_000 + seconds * 1_000_000;
      microseconds += (time[1] === "-" ? -1 : 1) * (magnitude + fractionMicroseconds);
      at = INTERVAL_TIME_FIELD.lastIndex;
      matched += 1;
      continue;
    }
    INTERVAL_UNIT_FIELD.lastIndex = at;
    const part = INTERVAL_UNIT_FIELD.exec(source);
    if (part === null) throw new TypeError(`Invalid INTERVAL value: ${value}`);
    const unit = part[2] ?? "";
    const scale = intervalUnits.get(unit);
    if (scale === undefined) throw new TypeError(`Unknown INTERVAL unit: ${unit}`);
    const amount = Number(part[1]);
    if (scale.months !== undefined) {
      const whole = Math.trunc(amount);
      const fraction = amount - whole;
      if (scale.months === 1) {
        months += whole;
        addDays(fraction * 30);
      } else {
        months += whole * scale.months + Math.round(fraction * scale.months);
      }
    } else if (scale.days !== undefined) {
      addDays(amount * scale.days);
    } else {
      microseconds += Math.round(amount * (scale.usecs ?? 1));
    }
    at = INTERVAL_UNIT_FIELD.lastIndex;
    matched += 1;
  }
  if (
    matched === 0 ||
    !Number.isSafeInteger(months) ||
    !Number.isSafeInteger(days) ||
    !Number.isSafeInteger(microseconds)
  ) {
    throw new TypeError(`Invalid INTERVAL value: ${value}`);
  }
  // JSON.stringify writes -0 as 0, but the parts are compared as numbers before that.
  return ago
    ? [months === 0 ? 0 : -months, days === 0 ? 0 : -days, microseconds === 0 ? 0 : -microseconds]
    : [months === 0 ? 0 : months, days === 0 ? 0 : days, microseconds === 0 ? 0 : microseconds];
}

/**
 * An interval text read as months and milliseconds, for date arithmetic that applies a
 * literal interval directly: days fold into milliseconds, which is exact because every
 * datetime here is UTC and a day is always 24 hours.
 */
export function intervalTextMonthsAndMilliseconds(text: string): {
  months: number;
  milliseconds: number;
} {
  const [months, days, microseconds] = parsedIntervalText(text);
  return { months, milliseconds: days * 86_400_000 + microseconds / 1_000 };
}

/** The [months, days, microseconds] fields of a tagged INTERVAL, or undefined for any other value. */
export function intervalDomainParts(value: unknown): readonly [number, number, number] | undefined {
  if (typeof value !== "string" || !value.startsWith(INTERVAL_VALUE)) return undefined;
  const payload = value.slice(INTERVAL_VALUE.length);
  if (!payload.startsWith("[")) return undefined;
  return parseJson(payload) as [number, number, number];
}

/** A tagged INTERVAL from its three fields, each a safe integer. */
export function intervalDomainFromParts(
  months: number,
  days: number,
  microseconds: number,
): string {
  if (
    !Number.isSafeInteger(months) ||
    !Number.isSafeInteger(days) ||
    !Number.isSafeInteger(microseconds)
  ) {
    throw new RangeError("INTERVAL value is out of range");
  }
  // JSON.stringify writes -0 as 0, so the canonical text never carries a signed zero.
  return INTERVAL_VALUE + JSON.stringify([months, days, microseconds]);
}

/** The JSON array text inside a tagged ARRAY value, or undefined for any other value. */
export function arrayDomainText(value: unknown): string | undefined {
  return typeof value === "string" && value.startsWith(ARRAY_VALUE)
    ? value.slice(ARRAY_VALUE.length)
    : undefined;
}

export function arrayDomainValue(values: readonly unknown[]): string {
  return boundedTaggedDomainValue(
    ARRAY_VALUE,
    boundedJsonText(values.map(externalSqlDomainValue), true, "ARRAY value"),
    "ARRAY value",
  );
}

function enumDomainValue(value: unknown, name: string, values: readonly string[]): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value !== "string") throw new TypeError(`Enum ${name} accepts a string value`);
  assertBoundedDomainString(value, `Enum ${name} value`);
  let source = value;
  // Enum labels are arbitrary strings. Prefer an exact declared label before recognizing the
  // internal tag namespace, so a legal label can begin with that prefix just like ordinary TEXT.
  if (!values.includes(value) && value.startsWith(ENUM_VALUE)) {
    const encoded = value.slice(ENUM_VALUE.length);
    let decoded: unknown;
    try {
      decoded = parseJson(encoded);
    } catch {
      throw new TypeError(`Invalid tagged enum ${name} value`);
    }
    if (
      !Array.isArray(decoded) ||
      decoded.length !== 3 ||
      decoded[0] !== name ||
      !Number.isSafeInteger(decoded[1]) ||
      typeof decoded[2] !== "string" ||
      JSON.stringify(decoded) !== encoded
    ) {
      throw new TypeError(`Invalid tagged enum ${name} value`);
    }
    source = decoded[2];
  }
  const index = values.indexOf(source);
  if (index === -1) throw new TypeError(`${source} is not a value of enum ${name}`);
  return boundedTaggedDomainValue(
    ENUM_VALUE,
    boundedJsonText([name, index, source], false, `Enum ${name} value`),
    `Enum ${name} value`,
  );
}

export function enumDomainCompare(left: unknown, right: unknown): number | undefined {
  if (
    typeof left !== "string" ||
    typeof right !== "string" ||
    !left.startsWith(ENUM_VALUE) ||
    !right.startsWith(ENUM_VALUE)
  ) {
    return undefined;
  }
  const a = parseJson(left.slice(ENUM_VALUE.length)) as [string, number, string];
  const b = parseJson(right.slice(ENUM_VALUE.length)) as [string, number, string];
  if (a[0] !== b[0]) throw new TypeError("Cannot compare values of different enum types");
  return a[1] - b[1];
}

export function normalizeSqlDomainValue(domain: SqlDomain, value: unknown): string | null {
  if (domain.kind === "numeric") {
    return exactNumericValue(value, domain.precision, domain.scale);
  }
  if (domain.kind === "json") return jsonDomainValue(value, false);
  if (domain.kind === "jsonb") return jsonDomainValue(value, true);
  if (domain.kind === "uuid") return uuidDomainValue(value);
  if (domain.kind === "date") return dateDomainValue(value);
  if (domain.kind === "time") return timeDomainValue(value);
  if (domain.kind === "interval") return intervalDomainValue(value);
  if (domain.kind === "enum") return enumDomainValue(value, domain.name, domain.values);
  if (value === null || value === undefined) return null;
  if (typeof value !== "string") throw new TypeError("ARRAY columns accept JSON array text");
  const source = value.startsWith(ARRAY_VALUE) ? value.slice(ARRAY_VALUE.length) : value;
  assertBoundedDomainString(source, "ARRAY value");
  let exact: unknown;
  try {
    exact = parseJsonValue(source);
  } catch (error) {
    throw new TypeError("Invalid ARRAY value", { cause: error });
  }
  // ARRAY's existing scalar representation uses ordinary JS numbers. Refuse a textual number
  // that would change its decimal value on that boundary instead of persisting rounded digits.
  const materialize = (value: unknown): unknown => {
    if (value instanceof JsonNumber) {
      const number = Number(value.text);
      if (!Number.isFinite(number) || new JsonNumber(String(number)).text !== value.text)
        throw new RangeError(
          "ARRAY numeric input would lose precision; encode exact values as JSON strings",
        );
      return number;
    }
    if (Array.isArray(value)) return value.map(materialize);
    if (typeof value === "object" && value !== null)
      return Object.fromEntries(
        Object.entries(value).map(([key, member]: [string, unknown]) => [key, materialize(member)]),
      );
    return value;
  };
  const parsed = materialize(exact);
  if (!Array.isArray(parsed)) throw new TypeError("ARRAY value must be an array");
  // JSON array text contains ordinary JSON strings. Do not interpret a string that happens to
  // begin with Minnow's internal domain prefix as an already-tagged SQL scalar.
  return boundedTaggedDomainValue(
    ARRAY_VALUE,
    boundedJsonText(parsed, true, "ARRAY value"),
    "ARRAY value",
  );
}

const collators = new Map<string, Intl.Collator>();
const MAX_COLLATOR_CACHE_ENTRIES = 64;

export function collatedDomainValue(value: unknown, collation: unknown): string | null {
  if (value === null || value === undefined) return null;
  value = externalSqlDomainValue(value);
  if (typeof value !== "string" || typeof collation !== "string") {
    throw new TypeError("COLLATE requires a string value and collation name");
  }
  assertBoundedDomainString(value, "COLLATE value");
  assertBoundedDomainString(collation, "COLLATE name");
  const locale = collation === "POSIX" ? "C" : collation;
  if (locale !== "C") collatorFor(locale, collation);
  return boundedTaggedDomainValue(
    COLLATION_VALUE,
    boundedJsonText([locale, value], false, "COLLATE value"),
    "COLLATE value",
  );
}

function boundedTaggedDomainValue(prefix: string, value: string, label: string): string {
  // The prefix is an internal physical tag and is removed at the JavaScript boundary. Limit the
  // user-visible payload, while the fixed tag adds only a few bounded bytes in storage.
  if (value.length > MAX_SQL_SCALAR_RESULT_CHARACTERS) {
    throw new RangeError(`${label} exceeds ${String(MAX_SQL_SCALAR_RESULT_CHARACTERS)} characters`);
  }
  return prefix + value;
}

export function collatedDomainCompare(left: unknown, right: unknown): number | undefined {
  const decode = (value: unknown): [string, string] | undefined =>
    typeof value === "string" && value.startsWith(COLLATION_VALUE)
      ? (parseJson(value.slice(COLLATION_VALUE.length)) as [string, string])
      : undefined;
  const a = decode(left);
  const b = decode(right);
  if (a === undefined && b === undefined) return undefined;
  if (a === undefined && typeof left !== "string") return undefined;
  if (b === undefined && typeof right !== "string") return undefined;
  const locale = a?.[0] ?? b?.[0] ?? "C";
  if ((a !== undefined && a[0] !== locale) || (b !== undefined && b[0] !== locale)) {
    throw new TypeError("Cannot compare values with different collations");
  }
  const leftValue = a?.[1] ?? (left as string);
  const rightValue = b?.[1] ?? (right as string);
  if (locale === "C") return leftValue === rightValue ? 0 : leftValue < rightValue ? -1 : 1;
  return collatorFor(locale, locale).compare(leftValue, rightValue);
}

function collatorFor(locale: string, displayName: string): Intl.Collator {
  const cached = collators.get(locale);
  if (cached !== undefined) {
    collators.delete(locale);
    collators.set(locale, cached);
    return cached;
  }
  let created: Intl.Collator;
  try {
    created = new Intl.Collator(locale, { usage: "sort", sensitivity: "variant" });
  } catch {
    throw new TypeError(`Unsupported collation: ${displayName}`);
  }
  if (collators.size >= MAX_COLLATOR_CACHE_ENTRIES) {
    const oldest = collators.keys().next().value;
    if (oldest !== undefined) collators.delete(oldest);
  }
  collators.set(locale, created);
  return created;
}

/**
 * Renders one result value at the JavaScript boundary using its column's logical domain.
 * A NUMERIC column with a declared scale displays PostgreSQL-style at exactly that scale:
 * the physical encoding is canonical (trailing fractional zeros stripped), so the declared
 * scale is restored by padding — never rounding — and a value carrying more fractional
 * digits than the declaration keeps every digit it has. Every other domain, and every value
 * without one, renders exactly as externalSqlDomainValue.
 */
export function externalSqlDomainColumnValue(
  value: unknown,
  domain: SqlDomain | null | undefined,
): unknown {
  if (domain?.kind === "numeric" && typeof value === "number" && Number.isFinite(value)) {
    // A plain number reaching a NUMERIC column — `COALESCE(amount, 0)`, a CASE branch — is
    // PostgreSQL's implicit cast of that constant to NUMERIC: it renders as decimal text at its
    // own scale, not padded to the column's, exactly as PostgreSQL shows `0` beside `7.00`.
    try {
      return externalSqlDomainValue(exactNumericValue(value));
    } catch {
      return value;
    }
  }
  if (
    domain?.kind === "numeric" &&
    domain.scale !== undefined &&
    domain.scale > 0 &&
    typeof value === "string" &&
    value.startsWith(NUMERIC)
  ) {
    const text = value.slice(NUMERIC.length);
    const dot = text.indexOf(".");
    const fractionDigits = dot === -1 ? 0 : text.length - dot - 1;
    if (fractionDigits >= domain.scale) return text;
    return (dot === -1 ? `${text}.` : text) + "0".repeat(domain.scale - fractionDigits);
  }
  return externalSqlDomainValue(value);
}

/** Domains whose external value is their tagged text with the tag removed. */
const TAG_ONLY_DOMAINS = [NUMERIC, JSON_VALUE, JSONB_VALUE, UUID_VALUE, DATE_VALUE];

export function externalSqlDomainValue(value: unknown): unknown {
  // Every tag starts with PREFIX, so an ordinary string — nearly every value — stops here.
  if (typeof value !== "string" || !value.startsWith(PREFIX)) return value;
  if (value.startsWith(TEXT_VALUE)) return value.slice(TEXT_VALUE.length);
  for (const prefix of TAG_ONLY_DOMAINS) {
    if (value.startsWith(prefix)) return value.slice(prefix.length);
  }
  // TIME and INTERVAL render as PostgreSQL writes them: `10:00:00.5`, `1 mon 14 days 12:00:00`.
  if (value.startsWith(TIME_VALUE)) return postgresTimeText(value.slice(TIME_VALUE.length));
  if (value.startsWith(INTERVAL_VALUE)) {
    const decoded = parseJson(value.slice(INTERVAL_VALUE.length)) as [number, number, number];
    return postgresIntervalText(decoded[0], decoded[1], decoded[2]);
  }
  if (value.startsWith(ARRAY_VALUE)) return value.slice(ARRAY_VALUE.length);
  if (value.startsWith(COLLATION_VALUE)) {
    return (parseJson(value.slice(COLLATION_VALUE.length)) as [string, string])[1];
  }
  if (value.startsWith(ENUM_VALUE)) {
    return (parseJson(value.slice(ENUM_VALUE.length)) as [string, number, string])[2];
  }
  return value;
}

/**
 * The text a full-text document indexed for a TIME or INTERVAL value before SQL text followed
 * PostgreSQL: the canonical TIME as stored, and `M mons D days U usecs`. Persisted postings hold
 * terms of exactly this text, so full-text search keeps reading these two domains this way;
 * undefined for any other value.
 */
export function fullTextDomainText(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  if (value.startsWith(TIME_VALUE)) return value.slice(TIME_VALUE.length);
  if (!value.startsWith(INTERVAL_VALUE)) return undefined;
  const decoded = parseJson(value.slice(INTERVAL_VALUE.length)) as [number, number, number];
  return `${String(decoded[0])} mons ${String(decoded[1])} days ${String(decoded[2])} usecs`;
}

/**
 * The domain kind carried by an internal string value, or undefined for ordinary text. The
 * protected-TEXT wrapper and collated text are both ordinary text to PostgreSQL's operator
 * resolution, so they report no kind.
 */
function concatenationDomainKind(value: string): string | undefined {
  if (!value.startsWith(PREFIX)) return undefined;
  if (value.startsWith(TEXT_VALUE) || value.startsWith(COLLATION_VALUE)) return undefined;
  const rest = value.slice(PREFIX.length);
  const colon = rest.indexOf(":");
  return colon === -1 ? undefined : rest.slice(0, colon);
}

/**
 * SQL `||` over internal string values, shared by both executors and constant folding so the
 * three paths cannot disagree. PostgreSQL resolves `||` to text concatenation only when one
 * side is text: its array and JSONB `||` operators are structural concatenation, which this
 * engine does not implement, and two non-text operands have no `||` operator at all. Refusing
 * those shapes keeps `||` from inventing a text concatenation PostgreSQL does not have —
 * and from ever concatenating internal domain encodings.
 */
export function concatenatedSqlValue(leftValue: unknown, rightValue: unknown): string {
  // PostgreSQL has text || anynonarray and anynonarray || text: one side is text and the other
  // renders as text. Two non-text operands (1 || 2, TRUE || FALSE) have no || operator.
  const leftText = typeof leftValue === "string";
  const rightText = typeof rightValue === "string";
  if (!leftText && !rightText) throw new TypeError("|| requires a string operand");
  const left = leftText ? leftValue : concatenationOperandText(leftValue);
  const right = rightText ? rightValue : concatenationOperandText(rightValue);
  const leftKind = concatenationDomainKind(left);
  const rightKind = concatenationDomainKind(right);
  for (const kind of [leftKind, rightKind]) {
    if (kind === "array") {
      throw new TypeError("PostgreSQL array concatenation (||) is not supported");
    }
    if (kind === "jsonb") {
      throw new TypeError("PostgreSQL JSONB concatenation (||) is not supported");
    }
  }
  if (leftKind !== undefined && rightKind !== undefined) {
    throw new TypeError(`No || operator for ${leftKind} and ${rightKind} values`);
  }
  return protectedSqlTextValue(
    String(externalSqlDomainValue(left)) + String(externalSqlDomainValue(right)),
  );
}

/** The text a non-string || operand contributes: PostgreSQL's output rendering of the value. */
function concatenationOperandText(value: unknown): string {
  if (typeof value === "number") return String(value);
  if (typeof value === "boolean") return value ? "true" : "false";
  if (value instanceof Date) return postgresTimestampText(dateMilliseconds(value), true);
  throw new TypeError("|| requires a string operand");
}

/**
 * Orders two INTERVAL values the way PostgreSQL's interval comparison does: a month counts as
 * 30 days and a day as 24 hours, so INTERVAL '3 months' equals INTERVAL '90 days' and
 * INTERVAL '2 days' sorts below INTERVAL '10 days'. Undefined unless both are intervals.
 */
export function intervalDomainCompare(left: unknown, right: unknown): number | undefined {
  if (
    typeof left !== "string" ||
    typeof right !== "string" ||
    !left.startsWith(INTERVAL_VALUE) ||
    !right.startsWith(INTERVAL_VALUE)
  ) {
    return undefined;
  }
  const total = (value: string): number => {
    const [months, days, microseconds] = parseJson(value.slice(INTERVAL_VALUE.length)) as [
      number,
      number,
      number,
    ];
    return (months * 30 + days) * 86_400_000_000 + microseconds;
  };
  const difference = total(left) - total(right);
  return difference === 0 ? 0 : difference < 0 ? -1 : 1;
}

export function isSqlDomainValue(value: unknown): value is string {
  return typeof value === "string" && value.startsWith(PREFIX);
}

/** SQL extraction from TIME and INTERVAL without collapsing calendar months into a timestamp. */
export function temporalDomainPart(field: string, value: unknown): number | undefined {
  if (typeof value !== "string") return undefined;
  let months = 0;
  let days = 0;
  let usecs: number;
  const interval = value.startsWith(INTERVAL_VALUE);
  if (interval) {
    [months, days, usecs] = parseJson(value.slice(INTERVAL_VALUE.length)) as [
      number,
      number,
      number,
    ];
  } else if (value.startsWith(TIME_VALUE)) {
    const [hour = "0", minute = "0", second = "0"] = value.slice(TIME_VALUE.length).split(":");
    usecs =
      Number(hour) * 3_600_000_000 +
      Number(minute) * 60_000_000 +
      Math.round(Number(second) * 1_000_000);
  } else return undefined;
  switch (field) {
    case "hour":
      return Math.trunc(usecs / 3_600_000_000);
    case "minute":
      return Math.trunc(usecs / 60_000_000) % 60;
    case "second":
      return (usecs % 60_000_000) / 1_000_000;
    case "milliseconds":
      return (usecs % 60_000_000) / 1000;
    case "microseconds":
      return usecs % 60_000_000;
    case "epoch":
      return interval
        ? (Math.trunc(months / 12) * 365.25 + (months % 12) * 30 + days) * 86_400 +
            usecs / 1_000_000
        : usecs / 1_000_000;
  }
  if (interval) {
    const years = Math.trunc(months / 12);
    switch (field) {
      case "year":
        return years;
      case "month":
        return months % 12;
      case "day":
        return days;
      case "quarter":
        return Math.trunc((months % 12) / 3) + 1;
      case "decade":
        return Math.trunc(years / 10);
      case "century":
        return Math.trunc(years / 100);
      case "millennium":
        return Math.trunc(years / 1000);
    }
  }
  throw new TypeError(`Cannot extract ${field} from ${interval ? "INTERVAL" : "TIME"}`);
}

/** Structural ordering for shipped JSONB and one-dimensional ARRAY values. */
export function structuredDomainCompare(left: unknown, right: unknown): number | undefined {
  if (typeof left !== "string" || typeof right !== "string") return undefined;
  const array = left.startsWith(ARRAY_VALUE) && right.startsWith(ARRAY_VALUE);
  const jsonb = left.startsWith(JSONB_VALUE) && right.startsWith(JSONB_VALUE);
  if (!array && !jsonb) return undefined;
  if (left === right) return 0;
  const prefix = array ? ARRAY_VALUE : JSONB_VALUE;
  const a: unknown = array
    ? parseJson(left.slice(prefix.length))
    : parseJsonValue(left.slice(prefix.length));
  const b: unknown = array
    ? parseJson(right.slice(prefix.length))
    : parseJsonValue(right.slice(prefix.length));
  if (array && Array.isArray(a) && Array.isArray(b)) {
    for (let index = 0; index < Math.min(a.length, b.length); index += 1) {
      const x: unknown = a[index];
      const y: unknown = b[index];
      // SQL array NULL elements sort after non-NULL elements, unlike JSON null.
      const order =
        x === null || y === null ? (x === y ? 0 : x === null ? 1 : -1) : compareJsonStructure(x, y);
      if (order !== 0) return order;
    }
    return a.length - b.length;
  }
  // PostgreSQL's historical empty top-level array sorts before every scalar.
  if (Array.isArray(a) && a.length === 0) return Array.isArray(b) && b.length === 0 ? 0 : -1;
  if (Array.isArray(b) && b.length === 0) return 1;
  return compareJsonStructure(a, b);
}

function compareJsonStructure(left: unknown, right: unknown): number {
  if (left === right) return 0;
  const rank = (value: unknown): number =>
    value === null
      ? 0
      : typeof value === "string"
        ? 1
        : typeof value === "number" || value instanceof JsonNumber
          ? 2
          : typeof value === "boolean"
            ? 3
            : Array.isArray(value)
              ? 4
              : 5;
  const difference = rank(left) - rank(right);
  if (difference !== 0) return difference;
  if (left instanceof JsonNumber && right instanceof JsonNumber) {
    return exactNumericCompare(exactNumericValue(left.text), exactNumericValue(right.text)) ?? 0;
  }
  if (typeof left === "number" && typeof right === "number") return left - right;
  if (typeof left === "string" && typeof right === "string") return left < right ? -1 : 1;
  if (typeof left === "boolean" && typeof right === "boolean") return Number(left) - Number(right);
  if (Array.isArray(left) && Array.isArray(right)) {
    if (left.length !== right.length) return left.length - right.length;
    for (let index = 0; index < left.length; index += 1) {
      const order = compareJsonStructure(left[index], right[index]);
      if (order !== 0) return order;
    }
    return 0;
  }
  const a = left as Record<string, unknown>;
  const b = right as Record<string, unknown>;
  const encoder = new TextEncoder();
  const keyOrder = (x: string, y: string): number =>
    encoder.encode(x).length - encoder.encode(y).length || (x === y ? 0 : x < y ? -1 : 1);
  const keysA = Object.keys(a).sort(keyOrder);
  const keysB = Object.keys(b).sort(keyOrder);
  if (keysA.length !== keysB.length) return keysA.length - keysB.length;
  for (let index = 0; index < keysA.length; index += 1) {
    const x = keysA[index] ?? "";
    const y = keysB[index] ?? "";
    if (x !== y) return x < y ? -1 : 1;
    const order = compareJsonStructure(a[x], b[y]);
    if (order !== 0) return order;
  }
  return 0;
}
