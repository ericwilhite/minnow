import type { SqlDomain } from "../storage/types.js";
import { parseJson } from "../block-format/json-parse.js";
import { assertWellFormedString } from "../block-format/unicode.js";
import { dateIsoString, dateMilliseconds } from "../date-value.js";
import {
  postgresIntervalText,
  postgresTimeText,
  postgresTimestampJsonText,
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

/** The [months, days, microseconds] fields of a tagged INTERVAL, or undefined for any other value. */
export function intervalDomainParts(value: unknown): readonly [number, number, number] | undefined {
  if (typeof value !== "string" || !value.startsWith(INTERVAL_VALUE)) return undefined;
  const payload = value.slice(INTERVAL_VALUE.length);
  if (!payload.startsWith("[")) return undefined;
  return parseJson(payload) as [number, number, number];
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

function boundedTaggedDomainValue(prefix: string, value: string, label: string): string {
  // The prefix is an internal physical tag and is removed at the JavaScript boundary. Limit the
  // user-visible payload, while the fixed tag adds only a few bounded bytes in storage.
  if (value.length > MAX_SQL_SCALAR_RESULT_CHARACTERS) {
    throw new RangeError(`${label} exceeds ${String(MAX_SQL_SCALAR_RESULT_CHARACTERS)} characters`);
  }
  return prefix + value;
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

