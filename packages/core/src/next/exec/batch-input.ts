/**
 * Governed, cooperative batch source for the IR `input` relation (`BatchInput`).
 *
 * Streams client-provided columnar batch-write inputs in `BATCH_ROWS`- and byte-target-bounded
 * batches, charging every allocated fixed, validity, varlen, and conversion scratch buffer to
 * the operator's grant before allocation and releasing each batch before building the next or
 * on abort/error/close.
 */
import { sharedError } from "../errors.js";
import { encodeUtf8Into } from "../utf8.js";
import {
  INT16_MIN,
  INT16_MAX,
  INT32_MIN,
  INT32_MAX,
  INT64_MIN,
  INT64_MAX,
  type PhysicalType,
} from "../types.js";
import { numericInput } from "../numeric.js";
import {
  TIMESTAMP_MIN,
  TIMESTAMP_END,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
  DatetimeSyntaxError,
  daysFromCivil,
  parseDate,
  parseTimestamp,
  timestampFromDate,
} from "../temporal.js";
import {
  BATCH_ROWS,
  BATCH_TARGET_BYTES,
  DecimalSpecial,
  dataBytes,
  type FlatVector,
  type Validity,
  type Vector,
  type VectorData,
} from "../vector/vector.js";
import {
  MAX_ARRAY_DIMENSIONS,
  encodeArrayValue,
  numericFits,
  type ArrayElement,
  type ArrayValue,
} from "../vector/array-value.js";
import type { ByteCharge } from "../vector/varlen.js";
import { deterministicAdmissionError } from "../memory-values.js";
import {
  MemoryAdmissionError,
  batchTargetFor,
  bigintBytes,
  type Grant,
} from "../memory/governor.js";
import { ExecutionError, ParameterBindError, UnsupportedPlanError } from "./errors.js";
import type { BatchInput, BatchInputColumn, ParameterValue } from "./executor.js";
import {
  NumericInputError,
  NumericRangeError,
  floatParameter,
  integerParameter,
} from "./parameters.js";
import { YIELD_INTERVAL_MS, type BatchSource, type SourceItem } from "./pipeline.js";
import { allocatableFree } from "./row-expr-host.js";
import { Slice, runSliced, type SlicedJob } from "./slices.js";
import { compileCast } from "./kernels/cast.js";
import type { JsonMemory } from "./kernels/json.js";
import { JsonOutput } from "./kernels/json-output.js";
import { JsonScan } from "./kernels/json-scan.js";
import { canonicalJsonb } from "./kernels/jsonb-canonical.js";
import { canonicalJsonbSync, FAST_JSONB_BYTES, NO_ROOM } from "./kernels/jsonb-canonical-sync.js";
import { flatOf, OutputArena } from "./kernels/vectors.js";

const POW10: readonly number[] = [
  1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
];

/**
 * Parses a plain ASCII `YYYY-MM-DD` (year 0001..9999) slice directly into days since 2000-01-01;
 * returns `null` for any other format, BC/infinity, whitespace, or invalid calendar date so the
 * caller falls back to `parseDate`.
 */
function parseAsciiIsoDate(bytes: Uint8Array, s: number, e: number): number | null {
  if (e - s !== 10 || bytes[s + 4] !== 0x2d || bytes[s + 7] !== 0x2d) return null;
  const d0 = (bytes[s] ?? 0) - 0x30;
  const d1 = (bytes[s + 1] ?? 0) - 0x30;
  const d2 = (bytes[s + 2] ?? 0) - 0x30;
  const d3 = (bytes[s + 3] ?? 0) - 0x30;
  const d4 = (bytes[s + 5] ?? 0) - 0x30;
  const d5 = (bytes[s + 6] ?? 0) - 0x30;
  const d6 = (bytes[s + 8] ?? 0) - 0x30;
  const d7 = (bytes[s + 9] ?? 0) - 0x30;
  if (
    (d0 | d1 | d2 | d3 | d4 | d5 | d6 | d7) < 0 ||
    d0 > 9 ||
    d1 > 9 ||
    d2 > 9 ||
    d3 > 9 ||
    d4 > 9 ||
    d5 > 9 ||
    d6 > 9 ||
    d7 > 9
  )
    return null;
  const y = d0 * 1000 + d1 * 100 + d2 * 10 + d3;
  const m = d4 * 10 + d5;
  const d = d6 * 10 + d7;
  if (y < 1 || m < 1 || m > 12 || d < 1) return null;
  const maxDay =
    m === 2
      ? y % 4 === 0 && (y % 100 !== 0 || y % 400 === 0)
        ? 29
        : 28
      : m === 4 || m === 6 || m === 9 || m === 11
        ? 30
        : 31;
  if (d > maxDay) return null;
  return daysFromCivil(y, m, d);
}

/**
 * Parses a plain ASCII decimal slice (`[+-]?(digits[.digits]|.digits)`) directly into a safe
 * float64 integer scaled by `10^targetScale`, returning `null` if rounding, exponent, whitespace,
 * special values, syntax errors, or > `maxDigits` / `maxBound` require the full BigInt cast path.
 */
function parseAsciiScaledDecimal(
  bytes: Uint8Array,
  s: number,
  e: number,
  targetScale: number,
  maxDigits: number,
  maxBound: number,
): number | null {
  let pos = s;
  let neg = false;
  if (pos >= e) return null;
  const b0 = bytes[pos] ?? 0;
  if (b0 === 0x2d) {
    neg = true;
    pos++;
  } else if (b0 === 0x2b) {
    pos++;
  }
  if (pos >= e) return null;
  let intVal = 0;
  let sigDigits = 0;
  let hadDigit = false;
  let seenDot = false;
  let fracDigits = 0;
  for (; pos < e; pos++) {
    const ch = bytes[pos] ?? 0;
    if (ch >= 0x30 && ch <= 0x39) {
      hadDigit = true;
      const d = ch - 0x30;
      if (seenDot) {
        fracDigits++;
        if (fracDigits > targetScale) return null;
      }
      if (intVal !== 0 || d !== 0) {
        sigDigits++;
        if (sigDigits > maxDigits) return null;
      }
      intVal = intVal * 10 + d;
    } else if (ch === 0x2e && !seenDot) {
      seenDot = true;
    } else {
      return null;
    }
  }
  if (!hadDigit) return null;
  const shift = targetScale - fracDigits;
  const scaled = shift === 0 ? intVal : intVal * (POW10[shift] ?? 1);
  if (scaled > maxBound) return null;
  return neg && scaled !== 0 ? -scaled : scaled;
}

const UNCONSTRAINED_NUMERIC: PhysicalType = { kind: "decimal", precision: null, scale: null };
const MAX_SAFE_BIG = BigInt(Number.MAX_SAFE_INTEGER);
const utf8Decoder = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });
const utf8Encoder = new TextEncoder();

const TIME_PATTERN = /^(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?$/u;
const UUID_PATTERN = /^(?:\{[0-9a-f]{4}(?:-?[0-9a-f]{4}){7}\}|[0-9a-f]{4}(?:-?[0-9a-f]{4}){7})$/iu;
const INTERVAL_TIME_FIELD = /([+-]?)(\d+):(\d{1,2})(?::(\d{1,2})(?:\.(\d*))?)?/y;
const INTERVAL_UNIT_FIELD = /([+-]?(?:\d+(?:\.\d*)?|\.\d+))\s*([a-z]+)/y;
const MICROS_PER_DAY = 86_400_000_000;

interface IntervalUnit {
  readonly months?: number;
  readonly days?: number;
  readonly usecs?: number;
}

const INTERVAL_UNITS: ReadonlyMap<string, IntervalUnit> = (() => {
  const map = new Map<string, IntervalUnit>();
  const add = (names: readonly string[], unit: IntervalUnit) => {
    for (const name of names) map.set(name, unit);
  };
  add(["millennium", "millennia", "millenniums", "mil", "mils"], { months: 12_000 });
  add(["century", "centuries", "cent", "c"], { months: 1_200 });
  add(["decade", "decades", "dec", "decs"], { months: 120 });
  add(["year", "years", "yr", "yrs", "y"], { months: 12 });
  add(["quarter", "quarters"], { months: 3 });
  add(["month", "months", "mon", "mons"], { months: 1 });
  add(["week", "weeks", "w"], { days: 7 });
  add(["day", "days", "d"], { days: 1 });
  add(["hour", "hours", "hr", "hrs", "h"], { usecs: 3_600_000_000 });
  add(["minute", "minutes", "min", "mins", "m"], { usecs: 60_000_000 });
  add(["second", "seconds", "sec", "secs", "s"], { usecs: 1_000_000 });
  add(["millisecond", "milliseconds", "msec", "msecs", "ms"], { usecs: 1_000 });
  add(["microsecond", "microseconds", "usec", "usecs", "us"], { usecs: 1 });
  return map;
})();

/** Validates that every output column type of an `input` relation is bindable at prepare time. */
export function checkInputTypes(outTypes: readonly PhysicalType[]): void {
  for (const type of outTypes) {
    if (type.kind === "locator")
      throw new UnsupportedPlanError("a locator input column", { construct: "input" });
    if (type.kind === "array") {
      if (
        type.element.kind === "json" ||
        type.element.kind === "array" ||
        type.element.kind === "locator"
      )
        throw new UnsupportedPlanError(`an array of ${type.element.kind} input column`, {
          construct: "input",
        });
    }
  }
}

/** Fixed minimum grant bytes for an `input` operator (base metadata + 1-row fixed envelope). */
export function batchInputMinimumBytes(outTypes: readonly PhysicalType[]): number {
  let fixed = 4096 + outTypes.length * 512;
  for (const type of outTypes) fixed += dataBytes(type, 1) + 16;
  return Math.max(4096, fixed);
}

function isColumnValidAt(col: BatchInputColumn, row: number): boolean {
  if (col.kind === "values") return col.values[row] !== null;
  if (col.validity === null) return true;
  return (((col.validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0;
}

function setValidBit(validity: Uint32Array, index: number): void {
  validity[index >>> 5] = (validity[index >>> 5] ?? 0) | (1 << (index & 31));
}

function checkNoNul(value: string, colIndex: number): void {
  if (value.includes("\0"))
    throw new ParameterBindError(
      'invalid byte sequence for encoding "UTF8": 0x00',
      colIndex,
      "22021",
    );
}

function checkUtf8NoNul(bytes: Uint8Array, start: number, end: number, colIndex: number): void {
  for (let i = start; i < end; i++) {
    if (bytes[i] === 0)
      throw new ParameterBindError(
        'invalid byte sequence for encoding "UTF8": 0x00',
        colIndex,
        "22021",
      );
  }
}

function utf8Length(value: string): number {
  let bytes = 0;
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i);
    if (c < 128) bytes++;
    else if (c < 2048) bytes += 2;
    else if (
      c >= 0xd800 &&
      c <= 0xdbff &&
      value.charCodeAt(i + 1) >= 0xdc00 &&
      value.charCodeAt(i + 1) <= 0xdfff
    ) {
      bytes += 4;
      i++;
    } else bytes += 3;
  }
  return bytes;
}

function codePointCount(value: string): number {
  let count = 0;
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i);
    if (
      c >= 0xd800 &&
      c <= 0xdbff &&
      value.charCodeAt(i + 1) >= 0xdc00 &&
      value.charCodeAt(i + 1) <= 0xdfff
    )
      i++;
    count++;
  }
  return count;
}

function applyTextLength(text: string, type: Extract<PhysicalType, { kind: "text" }>): string {
  if (type.maxLength === undefined) return text;
  const max = type.maxLength;
  const len = codePointCount(text);
  if (len > max) {
    // PostgreSQL truncates trailing spaces on assignment cast; non-spaces past maxLength are 22001.
    let cp = 0;
    let cut = 0;
    while (cut < text.length && cp < max) {
      const c = text.charCodeAt(cut);
      if (
        c >= 0xd800 &&
        c <= 0xdbff &&
        text.charCodeAt(cut + 1) >= 0xdc00 &&
        text.charCodeAt(cut + 1) <= 0xdfff
      )
        cut += 2;
      else cut++;
      cp++;
    }
    for (let i = cut; i < text.length; i++) {
      if (text.charCodeAt(i) !== 32) {
        const label =
          type.fixed === true ? `character(${String(max)})` : `character varying(${String(max)})`;
        throw new ExecutionError(
          `value too long for type ${label}`,
          "MINNOW_STRING_LENGTH",
          "22001",
        );
      }
    }
    return text.slice(0, cut);
  }
  return text;
}

function parseTimestampValue(value: string | Date, zoned: boolean, colIndex: number): bigint {
  try {
    if (value instanceof Date) {
      const micros = timestampFromDate(value);
      if (micros < TIMESTAMP_MIN || micros >= TIMESTAMP_END)
        throw new RangeError("timestamp is out of range");
      return micros;
    }
    const source = value.trim();
    if (/^\+?infinity$/iu.test(source)) return TIMESTAMP_POS_INFINITY;
    if (/^-infinity$/iu.test(source)) return TIMESTAMP_NEG_INFINITY;
    let micros = parseTimestamp(source);
    if (micros === null) {
      const match =
        /^([+-]?\d{1,6})-(\d{2})-(\d{2})(?:[T ](\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?))?(Z|[+-]\d{2}(?::?\d{2})?)?(?:\s+(BC))?$/iu.exec(
          source,
        );
      if (match === null)
        throw new DatetimeSyntaxError(zoned ? "timestamp with time zone" : "timestamp", value);
      const year = match[6] === undefined ? Number(match[1]) : 1 - Number(match[1]);
      const isoYear =
        year >= 0 && year <= 9999
          ? String(year).padStart(4, "0")
          : `${year < 0 ? "-" : "+"}${String(Math.abs(year)).padStart(6, "0")}`;
      micros = parseTimestamp(
        `${isoYear}-${String(match[2])}-${String(match[3])}T${match[4] ?? "00:00:00"}Z`,
      );
      if (micros === null) throw new RangeError("timestamp is out of range");
      const zone = match[5] ?? "Z";
      if (zone.toUpperCase() !== "Z") {
        const digits = zone.slice(1).replace(":", "");
        const hours = Number(digits.slice(0, 2));
        const minutes = Number(digits.slice(2) || 0);
        if (hours > 15 || minutes > 59) throw new RangeError("timestamp offset is out of range");
        if (zoned)
          micros -= BigInt((zone.startsWith("-") ? -1 : 1) * (hours * 60 + minutes)) * 60_000_000n;
      }
    }
    if (
      micros !== TIMESTAMP_NEG_INFINITY &&
      micros !== TIMESTAMP_POS_INFINITY &&
      (micros < TIMESTAMP_MIN || micros >= TIMESTAMP_END)
    )
      throw new RangeError("timestamp is out of range");
    return micros;
  } catch (error) {
    if (error instanceof ParameterBindError) throw error;
    if (error instanceof DatetimeSyntaxError)
      throw new ParameterBindError(error.message, colIndex, "22007");
    throw new ExecutionError(
      error instanceof Error ? error.message : String(error),
      "MINNOW_DATETIME_RANGE",
      "22008",
    );
  }
}

function parseTimeValue(text: string, colIndex: number): bigint {
  const source = text.trim();
  const match = TIME_PATTERN.exec(source);
  if (match === null)
    throw new ParameterBindError(
      `invalid input syntax for type time: "${text}"`,
      colIndex,
      "22007",
    );
  const hours = Number(match[1]);
  const minutes = Number(match[2]);
  const seconds = Number(match[3] ?? "0");
  const fracRaw = match[4] ?? "";
  let frac = 0;
  if (fracRaw.length > 0) {
    const padded = fracRaw.slice(0, 6).padEnd(6, "0");
    frac = Number(padded);
    if (fracRaw.length > 6 && Number(fracRaw[6]) >= 5) frac++;
  }
  if (hours === 24 && minutes === 0 && seconds === 0 && frac === 0) return 86_400_000_000n;
  if (hours > 23 || minutes > 59 || seconds > 60)
    throw new ExecutionError(
      `date/time field value out of range: "${text}"`,
      "MINNOW_DATETIME_RANGE",
      "22008",
    );
  const total = BigInt(hours * 3600 + minutes * 60 + seconds) * 1_000_000n + BigInt(frac);
  if (total > 86_400_000_000n)
    throw new ExecutionError(
      `date/time field value out of range: "${text}"`,
      "MINNOW_DATETIME_RANGE",
      "22008",
    );
  return total;
}

function parseIntervalValue(
  text: string,
  colIndex: number,
): { readonly months: number; readonly days: number; readonly micros: bigint } {
  const source = text.trim().toLowerCase();
  if (source === "infinity" || source === "+infinity")
    return { months: INT32_MAX, days: INT32_MAX, micros: INT64_MAX };
  if (source === "-infinity") return { months: INT32_MIN, days: INT32_MIN, micros: INT64_MIN };
  let months = 0;
  let days = 0;
  let microseconds = 0;
  let matched = 0;
  let at = source.startsWith("@") ? 1 : 0;
  let ago = false;
  const addDays = (amount: number): void => {
    const whole = Math.trunc(amount);
    days += whole;
    microseconds += Math.round((amount - whole) * MICROS_PER_DAY);
  };
  while (at < source.length) {
    const code = source.charCodeAt(at);
    if (code === 32 || (code >= 9 && code <= 13)) {
      at++;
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
      if (minutes > 59 || seconds > 59)
        throw new ParameterBindError(
          `invalid input syntax for type interval: "${text}"`,
          colIndex,
          "22007",
        );
      const fraction = time[5] ?? "";
      const fractionMicros = fraction === "" ? 0 : Math.round(Number(`0.${fraction}`) * 1_000_000);
      const magnitude =
        Number(time[2]) * 3_600_000_000 + minutes * 60_000_000 + seconds * 1_000_000;
      microseconds += (time[1] === "-" ? -1 : 1) * (magnitude + fractionMicros);
      at = INTERVAL_TIME_FIELD.lastIndex;
      matched++;
      continue;
    }
    INTERVAL_UNIT_FIELD.lastIndex = at;
    const part = INTERVAL_UNIT_FIELD.exec(source);
    if (part === null)
      throw new ParameterBindError(
        `invalid input syntax for type interval: "${text}"`,
        colIndex,
        "22007",
      );
    const unit = part[2] ?? "";
    const scale = INTERVAL_UNITS.get(unit);
    if (scale === undefined)
      throw new ParameterBindError(
        `invalid input syntax for type interval: "${text}"`,
        colIndex,
        "22007",
      );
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
    matched++;
  }
  if (
    matched === 0 ||
    !Number.isSafeInteger(months) ||
    !Number.isSafeInteger(days) ||
    !Number.isSafeInteger(microseconds) ||
    months < INT32_MIN ||
    months > INT32_MAX ||
    days < INT32_MIN ||
    days > INT32_MAX
  )
    throw new ParameterBindError(
      `invalid input syntax for type interval: "${text}"`,
      colIndex,
      "22007",
    );
  const sign = ago ? -1 : 1;
  return {
    months: months === 0 ? 0 : sign * months,
    days: days === 0 ? 0 : sign * days,
    micros: microseconds === 0 ? 0n : BigInt(sign * microseconds),
  };
}

function parseUuidInto(text: string, target: Uint8Array, offset: number, colIndex: number): void {
  const trimmed = text.trim();
  if (!UUID_PATTERN.test(trimmed))
    throw new ParameterBindError(
      `invalid input syntax for type uuid: "${text}"`,
      colIndex,
      "22P02",
    );
  let out = offset;
  let high = -1;
  for (let i = 0; i < trimmed.length; i++) {
    const c = trimmed.charCodeAt(i);
    if (c === 45 || c === 123 || c === 125) continue;
    const nibble = c >= 48 && c <= 57 ? c - 48 : c >= 65 && c <= 70 ? c - 55 : c - 87;
    if (high < 0) high = nibble;
    else {
      target[out++] = (high << 4) | nibble;
      high = -1;
    }
  }
}

function parseFloatValue(
  type: Extract<PhysicalType, { kind: "float32" | "float64" }>,
  value: Exclude<ParameterValue, null>,
  colIndex: number,
): number {
  try {
    return floatParameter(type, value);
  } catch (error) {
    if (error instanceof NumericInputError)
      throw new ParameterBindError(error.message, colIndex, "22P02");
    if (error instanceof NumericRangeError)
      throw new ParameterBindError(error.message, colIndex, "22003");
    if (error instanceof RangeError) throw new ParameterBindError(error.message, colIndex, "22023");
    throw error;
  }
}

function parsePgArrayLiteral(text: string, colIndex: number): ParameterValue[] {
  const src = text.trim();
  let pos = 0;
  // Optional lower-bound header `[1:2]=`
  if (src.startsWith("[")) {
    const eq = src.indexOf("=");
    if (eq < 0)
      throw new ParameterBindError(`malformed array literal: "${text}"`, colIndex, "22P02");
    pos = eq + 1;
  }
  const parseGroup = (): ParameterValue[] => {
    if (src[pos] !== "{")
      throw new ParameterBindError(`malformed array literal: "${text}"`, colIndex, "22P02");
    pos++;
    const items: ParameterValue[] = [];
    if (src[pos] === "}") {
      pos++;
      return items;
    }
    for (;;) {
      while (pos < src.length && (src[pos] === " " || src[pos] === "\t")) pos++;
      if (src[pos] === "{") {
        items.push(parseGroup());
      } else if (src[pos] === '"') {
        pos++;
        let out = "";
        let closed = false;
        while (pos < src.length) {
          const ch = src[pos++];
          if (ch === "\\") {
            if (pos >= src.length)
              throw new ParameterBindError(`malformed array literal: "${text}"`, colIndex, "22P02");
            out += src[pos++] ?? "";
          } else if (ch === '"') {
            closed = true;
            break;
          } else out += ch ?? "";
        }
        if (!closed)
          throw new ParameterBindError(`malformed array literal: "${text}"`, colIndex, "22P02");
        items.push(out);
      } else {
        const start = pos;
        while (pos < src.length && src[pos] !== "," && src[pos] !== "}") pos++;
        const raw = src.slice(start, pos).trim();
        if (raw.length === 0)
          throw new ParameterBindError(`malformed array literal: "${text}"`, colIndex, "22P02");
        items.push(raw.toUpperCase() === "NULL" ? null : raw);
      }
      while (pos < src.length && (src[pos] === " " || src[pos] === "\t")) pos++;
      if (src[pos] === ",") {
        pos++;
        continue;
      }
      if (src[pos] === "}") {
        pos++;
        return items;
      }
      throw new ParameterBindError(`malformed array literal: "${text}"`, colIndex, "22P02");
    }
  };
  const result = parseGroup();
  if (src.slice(pos).trim().length !== 0)
    throw new ParameterBindError(`malformed array literal: "${text}"`, colIndex, "22P02");
  return result;
}

function convertArrayElement(
  element: PhysicalType,
  value: ParameterValue | undefined,
  colIndex: number,
): ArrayElement | null {
  if (value === null) return null;
  if (value === undefined)
    throw new ParameterBindError("undefined is not a valid array element", colIndex, "22023");
  switch (element.kind) {
    case "bool":
      if (typeof value === "boolean") return value;
      if (typeof value === "string") {
        const w = value.trim().toLowerCase();
        if (w === "t" || w === "true" || w === "1" || w === "y" || w === "yes" || w === "on")
          return true;
        if (w === "f" || w === "false" || w === "0" || w === "n" || w === "no" || w === "off")
          return false;
      }
      throw new ParameterBindError(`invalid boolean array element`, colIndex, "22P02");
    case "int32":
      return Number(integerParameter(element, value, colIndex));
    case "int64":
      return integerParameter(element, value, colIndex);
    case "float32":
    case "float64":
      return parseFloatValue(element, value, colIndex);
    case "decimal": {
      if (typeof value === "boolean")
        throw new ParameterBindError(
          `invalid input syntax for type numeric: "${String(value)}"`,
          colIndex,
          "22P02",
        );
      if (typeof value === "bigint") {
        if (!numericFits(value, 0))
          throw new ParameterBindError("value overflows numeric format", colIndex, "22003");
        return { coefficient: value, scale: 0 };
      }
      if (typeof value !== "string" && typeof value !== "number")
        throw new ParameterBindError("decimal value expected", colIndex, "22023");
      const parsed = numericInput(String(value));
      if (parsed === "22P02")
        throw new ParameterBindError(
          `invalid input syntax for type numeric: "${String(value)}"`,
          colIndex,
          "22P02",
        );
      if (parsed === "22003")
        throw new ParameterBindError("value overflows numeric format", colIndex, "22003");
      if (typeof parsed === "string")
        return {
          coefficient: 0n,
          scale: 0,
          special: parsed,
        };
      return { coefficient: parsed.coefficient, scale: parsed.scale };
    }
    case "date":
      if (typeof value !== "string")
        throw new ParameterBindError("date value expected", colIndex, "22023");
      try {
        return parseDate(value);
      } catch (error) {
        if (error instanceof DatetimeSyntaxError)
          throw new ParameterBindError(error.message, colIndex, "22007");
        throw new ExecutionError(
          error instanceof Error ? error.message : String(error),
          "MINNOW_DATETIME_RANGE",
          "22008",
        );
      }
    case "time":
      if (typeof value !== "string")
        throw new ParameterBindError("time value expected", colIndex, "22023");
      return parseTimeValue(value, colIndex);
    case "timestamp":
      if (typeof value !== "string" && !(value instanceof Date))
        throw new ParameterBindError("timestamp value expected", colIndex, "22023");
      return parseTimestampValue(value, element.zoned, colIndex);
    case "interval":
      if (typeof value !== "string")
        throw new ParameterBindError("interval value expected", colIndex, "22023");
      return parseIntervalValue(value, colIndex);
    case "text": {
      const str =
        typeof value === "string"
          ? value
          : typeof value === "number" || typeof value === "bigint" || typeof value === "boolean"
            ? String(value)
            : null;
      if (str === null) throw new ParameterBindError("text value expected", colIndex, "22023");
      checkNoNul(str, colIndex);
      return utf8Encoder.encode(applyTextLength(str, element));
    }
    case "enum": {
      if (typeof value !== "string" || !element.labels.includes(value))
        throw new ParameterBindError(
          `invalid input value for enum ${element.name}: "${String(value)}"`,
          colIndex,
          "22P02",
        );
      return utf8Encoder.encode(value);
    }
    case "bytes":
      if (value instanceof Uint8Array) return value;
      if (typeof value === "string" && value.startsWith("\\x")) {
        const hex = value.slice(2);
        if (hex.length % 2 !== 0 || !/^[0-9a-f]*$/iu.test(hex))
          throw new ParameterBindError("invalid hex bytea array element", colIndex, "22P02");
        const bytes = new Uint8Array(hex.length >>> 1);
        for (let i = 0; i < bytes.length; i++)
          bytes[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
        return bytes;
      }
      throw new ParameterBindError("bytes value expected", colIndex, "22023");
    case "uuid": {
      if (typeof value !== "string")
        throw new ParameterBindError("uuid value expected", colIndex, "22023");
      const out = new Uint8Array(16);
      parseUuidInto(value, out, 0, colIndex);
      return out;
    }
    default:
      throw new ExecutionError(
        `unsupported array element type ${element.kind}`,
        "MINNOW_UNSUPPORTED",
        "0A000",
      );
  }
}

function buildArrayValue(
  element: PhysicalType,
  raw: readonly ParameterValue[],
  colIndex: number,
): ArrayValue {
  if (raw.length === 0) return { dimensions: [], lowerBounds: [], elements: [] };
  const dimensions: number[] = [];
  const elements: Array<ArrayElement | null> = [];
  const walk = (node: readonly ParameterValue[], depth: number): void => {
    if (depth >= MAX_ARRAY_DIMENSIONS)
      throw new ExecutionError(
        "number of array dimensions exceeds maximum",
        "MINNOW_ARRAY_BOUNDS",
        "54000",
      );
    if (dimensions.length === depth) dimensions.push(node.length);
    else if (dimensions[depth] !== node.length)
      throw new ParameterBindError(
        "multidimensional arrays must have sub-arrays with matching dimensions",
        colIndex,
        "22P02",
      );
    if (node.length === 0)
      throw new ParameterBindError(
        "multidimensional arrays cannot contain empty sub-arrays",
        colIndex,
        "22P02",
      );
    const firstIsArray = Array.isArray(node[0]);
    for (const rawItem of node) {
      const item = rawItem as ParameterValue | undefined;
      if (Array.isArray(item) !== firstIsArray)
        throw new ParameterBindError(
          "multidimensional arrays must have matching dimensions",
          colIndex,
          "22P02",
        );
      if (Array.isArray(item)) walk(item, depth + 1);
      else elements.push(convertArrayElement(element, item, colIndex));
    }
  };
  walk(raw, 0);
  const lowerBounds = dimensions.map(() => 1);
  return { dimensions, lowerBounds, elements };
}

/** What a cell takes, at most; closer with its `payload` (`exactCellPayloadBytes`). */
function estimateCellBytes(
  type: PhysicalType,
  col: BatchInputColumn,
  row: number,
  payload?: number,
): number {
  if (!isColumnValidAt(col, row)) return 8;
  switch (type.kind) {
    case "bool":
      return 2;
    case "int32":
    case "float32":
    case "date":
      return 8;
    case "int64":
    case "float64":
    case "time":
    case "timestamp":
      return 12;
    case "uuid":
    case "interval":
      return 20;
    case "decimal": {
      if (col.kind === "values") {
        const v = col.values[row];
        if (typeof v === "string") return 64 + 4 * v.length;
        if (typeof v === "bigint") return 64 + 4 * bigintBytes(v);
      } else if (col.kind === "utf8") {
        const len = (col.offsets[row + 1] ?? 0) - (col.offsets[row] ?? 0);
        return 64 + 4 * len;
      }
      return 64;
    }
    case "text":
    case "enum": {
      if (col.kind === "utf8") {
        const len = (col.offsets[row + 1] ?? 0) - (col.offsets[row] ?? 0);
        return 12 + len;
      }
      if (col.kind === "values") {
        const v = col.values[row];
        if (typeof v === "string") return 12 + (payload ?? 3 * v.length);
        return 48;
      }
      return 48;
    }
    case "bytes": {
      if (col.kind === "values") {
        const v = col.values[row];
        if (v instanceof Uint8Array) return 12 + v.byteLength;
      }
      return 64;
    }
    case "json": {
      let rawLen = 64;
      if (col.kind === "utf8") rawLen = (col.offsets[row + 1] ?? 0) - (col.offsets[row] ?? 0);
      else if (col.kind === "values") {
        const v = col.values[row];
        if (typeof v === "string") rawLen = payload ?? 3 * v.length;
      }
      return 64 + (type.binary ? 3 * rawLen : 2 * rawLen);
    }
    case "array": {
      if (payload !== undefined) return 64 + payload;
      if (col.kind === "utf8") {
        const len = (col.offsets[row + 1] ?? 0) - (col.offsets[row] ?? 0);
        return 64 + len;
      }
      if (col.kind === "values") {
        const v = col.values[row];
        if (typeof v === "string") return 64 + 4 * v.length;
        if (Array.isArray(v)) return 64 + estimateJsArrayBytes(v);
      }
      return 128;
    }
    default:
      return 32;
  }
}

function exactCellPayloadBytes(type: PhysicalType, col: BatchInputColumn, row: number): number {
  if (
    col.kind !== "values" &&
    col.validity !== null &&
    ((col.validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0
  )
    return 0;
  switch (type.kind) {
    case "text":
    case "enum":
      if (col.kind === "utf8") return (col.offsets[row + 1] ?? 0) - (col.offsets[row] ?? 0);
      if (col.kind === "values") {
        const v = col.values[row];
        if (typeof v === "string") return utf8Length(v);
      }
      return 0;
    case "bytes":
      if (col.kind === "values") {
        const v = col.values[row];
        if (v instanceof Uint8Array) return v.byteLength;
      }
      return 0;
    case "json":
      if (col.kind === "utf8") return (col.offsets[row + 1] ?? 0) - (col.offsets[row] ?? 0);
      if (col.kind === "values") {
        const v = col.values[row];
        if (typeof v === "string") return utf8Length(v);
      }
      return 0;
    case "array":
      return exactArrayCellPayloadBytes(type.element, col, row);
    default:
      return 0;
  }
}

function fixedElementPayloadWidth(element: PhysicalType): number {
  switch (element.kind) {
    case "bool":
      return 1;
    case "int32":
    case "float32":
    case "date":
      return 4;
    case "int64":
    case "float64":
    case "time":
    case "timestamp":
      return 8;
    case "uuid":
    case "interval":
      return 16;
    default:
      return 0;
  }
}

/**
 * Estimates the exact encoded physical payload bytes of a PostgreSQL array literal without
 * constructing intermediate JS arrays: fixed-width elements count `count * width` rather than
 * source decimal characters, and variable-width elements exclude braces, quotes, escape slashes,
 * and unquoted whitespace.
 */
function isPgWhitespace(code: number, ch: string): boolean {
  if (code === 32 || (code >= 9 && code <= 13)) return true;
  if (code < 128) return false;
  return /\s/.test(ch);
}

function exactPgArrayLiteralPayloadBytes(element: PhysicalType, literal: string): number {
  const fixedWidth = fixedElementPayloadWidth(element);
  let i = 0;
  const len = literal.length;
  while (i < len && isPgWhitespace(literal.charCodeAt(i), literal[i] ?? "")) i++;
  if (i < len && literal.charCodeAt(i) === 91) {
    // Optional dimension header `[1:3]=...`
    const eq = literal.indexOf("=", i);
    if (eq >= 0) i = eq + 1;
  }
  let elements = 0;
  let nonNullElements = 0;
  let varBytes = 0;
  let inElement = false;
  let unquotedStart = -1;
  let unquotedLastNonWs = -1;
  const flushUnquoted = (): void => {
    if (!inElement) return;
    elements++;
    if (unquotedStart >= 0 && unquotedLastNonWs >= unquotedStart) {
      const tokenLen = unquotedLastNonWs - unquotedStart + 1;
      const isNull =
        tokenLen === 4 &&
        literal.slice(unquotedStart, unquotedLastNonWs + 1).toLowerCase() === "null";
      if (!isNull) {
        nonNullElements++;
        if (fixedWidth === 0) {
          varBytes += utf8Length(literal.slice(unquotedStart, unquotedLastNonWs + 1));
        }
      }
    }
    inElement = false;
    unquotedStart = -1;
    unquotedLastNonWs = -1;
  };
  while (i < len) {
    const ch = literal.charCodeAt(i);
    if (ch === 123 || ch === 125) {
      // '{' or '}'
      flushUnquoted();
      i++;
      continue;
    }
    if (ch === 44) {
      // ','
      flushUnquoted();
      i++;
      continue;
    }
    if (ch === 34) {
      // '"' quoted element (quoted "NULL" is a literal string, never SQL NULL)
      i++;
      elements++;
      nonNullElements++;
      let bytes = 0;
      while (i < len) {
        let c = literal.charCodeAt(i);
        if (c === 92 && i + 1 < len) {
          i++;
          c = literal.charCodeAt(i);
        } else if (c === 34) {
          i++;
          break;
        }
        if (c < 0x80) {
          bytes += 1;
        } else if (c < 0x800) {
          bytes += 2;
        } else if (c >= 0xd800 && c <= 0xdbff && i + 1 < len) {
          const next = literal.charCodeAt(i + 1);
          if (next >= 0xdc00 && next <= 0xdfff) {
            bytes += 4;
            i += 2;
            continue;
          }
          bytes += 3;
        } else {
          bytes += 3;
        }
        i++;
      }
      if (fixedWidth === 0) varBytes += bytes;
      inElement = false;
      unquotedStart = -1;
      unquotedLastNonWs = -1;
      continue;
    }
    if (isPgWhitespace(ch, literal[i] ?? "")) {
      i++;
      continue;
    }
    if (!inElement) {
      inElement = true;
      unquotedStart = i;
    }
    unquotedLastNonWs = i;
    i++;
  }
  flushUnquoted();
  const bitmap = Math.ceil(elements / 8);
  if (fixedWidth > 0) return nonNullElements * fixedWidth + bitmap;
  return varBytes + nonNullElements * 4 + bitmap;
}

function exactArrayCellPayloadBytes(
  element: PhysicalType,
  col: BatchInputColumn,
  row: number,
): number {
  if (col.kind === "utf8") {
    const start = col.offsets[row] ?? 0;
    const end = col.offsets[row + 1] ?? 0;
    return exactPgArrayLiteralPayloadBytes(
      element,
      utf8Decoder.decode(col.bytes.subarray(start, end)),
    );
  }
  if (col.kind === "values") {
    const v = col.values[row];
    if (typeof v === "string") return exactPgArrayLiteralPayloadBytes(element, v);
    if (Array.isArray(v)) return exactJsArrayPayloadBytes(element, v);
  }
  return 0;
}

function exactJsArrayPayloadBytes(element: PhysicalType, arr: readonly ParameterValue[]): number {
  const fixedWidth = fixedElementPayloadWidth(element);
  let bytes = 0;
  let elements = 0;
  for (const item of arr) {
    if (Array.isArray(item)) {
      bytes += exactJsArrayPayloadBytes(element, item);
      continue;
    }
    elements++;
    if (item === null) continue;
    if (fixedWidth > 0) bytes += fixedWidth;
    else if (typeof item === "string") bytes += utf8Length(item) + 4;
    else if (item instanceof Uint8Array) bytes += item.byteLength + 4;
    else if (typeof item === "bigint") bytes += bigintBytes(item) + 4;
  }
  return bytes + Math.ceil(elements / 8);
}

function estimateJsArrayBytes(arr: readonly ParameterValue[]): number {
  let bytes = 32 + arr.length * 16;
  for (const item of arr) {
    if (Array.isArray(item)) bytes += estimateJsArrayBytes(item);
    else if (typeof item === "string") bytes += 3 * item.length;
    else if (item instanceof Uint8Array) bytes += item.byteLength;
    else if (typeof item === "bigint") bytes += bigintBytes(item) + 16;
  }
  return bytes;
}

function columnStringAt(col: BatchInputColumn, row: number, colIndex: number): string {
  if (col.kind === "utf8") {
    const start = col.offsets[row] ?? 0;
    const end = col.offsets[row + 1] ?? 0;
    checkUtf8NoNul(col.bytes, start, end, colIndex);
    return utf8Decoder.decode(col.bytes.subarray(start, end));
  }
  if (col.kind === "values") {
    const v = col.values[row];
    if (typeof v === "string") {
      checkNoNul(v, colIndex);
      return v;
    }
    throw new ParameterBindError(`string value expected`, colIndex, "22023");
  }
  throw new ParameterBindError(`string value expected`, colIndex, "22023");
}

function columnValueAt(col: BatchInputColumn, row: number): ParameterValue {
  switch (col.kind) {
    case "values":
      return col.values[row] as ParameterValue;
    case "bool":
      return (col.values[row] ?? 0) !== 0;
    case "i32":
      return col.values[row] ?? 0;
    case "f64":
      return col.values[row] ?? 0;
    case "i64":
      return col.values[row] ?? 0n;
    case "date_ms":
      return new Date(col.values[row] ?? 0);
    case "utf8": {
      const start = col.offsets[row] ?? 0;
      const end = col.offsets[row + 1] ?? 0;
      return utf8Decoder.decode(col.bytes.subarray(start, end));
    }
  }
}

/** One input row on its own: each column's payload, and the bytes its one-row batch holds. */
export interface InputRowBytes {
  readonly payloads: readonly number[];
  readonly batchBytes: number;
}

/** Bytes of a one-row vector of `type`. */
function oneRowVectorBytes(type: PhysicalType, valid: boolean, payload: number): number {
  const validity = valid ? 0 : 4;
  switch (type.kind) {
    case "bool":
      return validity + 1;
    case "int32":
    case "float32":
    case "date":
    case "locator":
      return validity + 4;
    case "int64":
    case "float64":
    case "time":
    case "timestamp":
      return validity + 8;
    case "uuid":
    case "interval":
    case "decimal":
      return validity + 16;
    default:
      return validity + 8 + payload;
  }
}

export interface BatchInputSourceOptions {
  readonly types: readonly PhysicalType[];
  readonly input: BatchInput;
  readonly grant: Grant;
  readonly minimum: number;
  readonly sizingBytes: number;
  readonly capBytes: number;
  readonly usedBytes: () => number;
  readonly onRefuse?: (
    bytes: number,
    ownNeed: number,
    borrowBytes: number,
    /** The row, when it was refused as a batch of its own. */
    row: InputRowBytes | null,
  ) => never;
  readonly signal: AbortSignal;
  readonly stopped: () => boolean;
}

export class BatchInputSource implements BatchSource {
  readonly #types: readonly PhysicalType[];
  readonly #input: BatchInput;
  readonly #grant: Grant;
  readonly #minimum: number;
  readonly #sizingBytes: number;
  readonly #capBytes: number;
  readonly #usedBytes: () => number;
  readonly #onRefuse: BatchInputSourceOptions["onRefuse"];
  readonly #signal: AbortSignal;
  readonly #stopped: () => boolean;
  #offset = 0;
  #heldBytes = 0;
  #aborted = false;
  /** The batch being built is the one row at `#offset`. */
  #oneRow = false;

  constructor(options: BatchInputSourceOptions) {
    this.#types = options.types;
    this.#input = options.input;
    this.#grant = options.grant;
    this.#minimum = options.minimum;
    this.#sizingBytes = options.sizingBytes;
    this.#capBytes = options.capBytes;
    this.#usedBytes = options.usedBytes;
    this.#onRefuse = options.onRefuse;
    this.#signal = options.signal;
    this.#stopped = options.stopped;
  }

  /** Releases all bytes held by the current batch and returns idle growth to the governor. */
  release(): void {
    if (this.#heldBytes > 0) {
      if (this.#grant.held !== 0) this.#grant.free(this.#heldBytes);
      this.#heldBytes = 0;
    }
    if (this.#grant.held > 0) {
      const idle =
        this.#grant.held - Math.max(this.#minimum, this.#grant.allocated) - this.#grant.loaned;
      if (idle > 0) this.#grant.release(idle);
    }
  }

  abort(): void {
    this.#aborted = true;
    this.#offset = this.#input.rowCount;
    this.release();
  }

  next(): Promise<SourceItem | null> | SourceItem | null {
    // Per pipeline borrow rules, downstream finished with the previous batch before calling next().
    this.release();
    if (this.#aborted || this.#stopped() || this.#offset >= this.#input.rowCount) return null;
    this.#signal.throwIfAborted();
    const slice = new Slice(YIELD_INTERVAL_MS);
    return this.#nextBatch(slice);
  }

  async #tryCharge(bytes: number, required = false): Promise<boolean> {
    if (bytes <= 0) return true;
    this.#signal.throwIfAborted();
    const free = allocatableFree(this.#grant);
    if (free >= bytes && this.#grant.allocate(bytes)) {
      this.#heldBytes += bytes;
      return true;
    }
    const deficit = bytes - free;
    if (deficit > 0 && this.#grant.tryGrow(deficit) && this.#grant.allocate(bytes)) {
      this.#heldBytes += bytes;
      return true;
    }
    if (this.#grant.reclaimRoom !== undefined) {
      const ok = await this.#grant.reclaimRoom(bytes, this.#signal, required);
      this.#signal.throwIfAborted();
      if (ok && allocatableFree(this.#grant) >= bytes && this.#grant.allocate(bytes)) {
        this.#heldBytes += bytes;
        return true;
      }
    }
    return false;
  }

  #rowBytes(row: number): InputRowBytes {
    const payloads: number[] = [];
    let batchBytes = 0;
    for (const [c, type] of this.#types.entries()) {
      const col = this.#input.columns[c];
      if (col === undefined) throw new TypeError("Missing batch input column");
      const payload = exactCellPayloadBytes(type, col, row);
      payloads.push(payload);
      batchBytes += oneRowVectorBytes(type, isColumnValidAt(col, row), payload);
    }
    return { payloads, batchBytes };
  }

  #throwAdmissionError(bytes: number): never {
    const ownNeed = this.#grant.allocated + bytes;
    const borrowBytes = Math.max(0, bytes - allocatableFree(this.#grant));
    this.#onRefuse?.(
      bytes,
      ownNeed,
      borrowBytes,
      this.#oneRow ? this.#rowBytes(this.#offset) : null,
    );
    if (ownNeed > this.#sizingBytes) {
      throw deterministicAdmissionError("batch input", ownNeed, this.#sizingBytes);
    }
    const totalNeed = Math.max(ownNeed, this.#usedBytes() + bytes);
    throw new MemoryAdmissionError("batch input", totalNeed, this.#capBytes);
  }

  async #requireCharge(bytes: number): Promise<void> {
    if (await this.#tryCharge(bytes, true)) return;
    this.#throwAdmissionError(bytes);
  }

  #freeScratch(bytes: number): void {
    if (bytes <= 0) return;
    if (this.#heldBytes >= bytes) {
      this.#heldBytes -= bytes;
      if (this.#grant.held !== 0) this.#grant.free(bytes);
    }
  }

  async #nextBatch(slice: Slice): Promise<SourceItem | null> {
    const start = this.#offset;
    const totalRows = this.#input.rowCount;
    if (this.#aborted || this.#stopped() || start >= totalRows) return null;
    this.#signal.throwIfAborted();

    const width = this.#types.length;
    if (width === 0) {
      const count = Math.min(BATCH_ROWS, totalRows - start);
      this.#offset = start + count;
      return { batch: { length: count, columns: [], selection: null } };
    }

    const targetBytes = Math.max(
      4096,
      Math.min(BATCH_TARGET_BYTES, batchTargetFor(this.#sizingBytes, 4)),
    );
    const maxRows = Math.min(BATCH_ROWS, totalRows - start);

    // Choose a byte-bounded row count for this batch.
    // Pre-accumulate fixed-width column bounds once per batch so typed numeric/bool/temporal
    // columns do not dispatch estimateCellBytes per cell in the inner loop.
    let fixedRowBytes = 16;
    const varCols: Array<{ readonly type: PhysicalType; readonly col: BatchInputColumn }> = [];
    for (let c = 0; c < width; c++) {
      const type = this.#types[c];
      const col = this.#input.columns[c];
      if (type === undefined || col === undefined)
        throw new TypeError("Missing batch input column");
      switch (type.kind) {
        case "bool":
          fixedRowBytes += col.kind !== "values" && col.validity === null ? 2 : 8;
          break;
        case "int32":
        case "float32":
        case "date":
          fixedRowBytes += 8;
          break;
        case "int64":
        case "float64":
        case "time":
        case "timestamp":
          fixedRowBytes += 12;
          break;
        case "uuid":
        case "interval":
          fixedRowBytes += 20;
          break;
        default:
          varCols.push({ type, col });
          break;
      }
    }

    let count = 0;
    let estimated = 0;
    if (varCols.length === 0) {
      count = Math.max(1, Math.min(maxRows, Math.floor(targetBytes / fixedRowBytes)));
      estimated = count * fixedRowBytes;
    } else {
      const varLen = varCols.length;
      for (let r = 0; r < maxRows; r++) {
        let rowBytes = fixedRowBytes;
        const rowIndex = start + r;
        for (let i = 0; i < varLen; i++) {
          const entry = varCols[i];
          if (entry === undefined) continue;
          const col = entry.col;
          const type = entry.type;
          if (col.kind === "utf8" && (type.kind === "text" || type.kind === "enum")) {
            rowBytes += 12 + ((col.offsets[rowIndex + 1] ?? 0) - (col.offsets[rowIndex] ?? 0));
          } else {
            rowBytes += estimateCellBytes(type, col, rowIndex);
          }
        }
        if (count > 0 && estimated + rowBytes > targetBytes) break;
        estimated += rowBytes;
        count++;
        if ((r & 63) === 63) {
          this.#signal.throwIfAborted();
          if (slice.due()) await runSliced(yieldOnce(), slice, () => this.#signal.throwIfAborted());
        }
      }
    }

    // Reserve memory for the chosen batch; under tight caps shrink to 1 row with exact sizing before refusing 53200.
    let reserved = await this.#tryCharge(estimated);
    if (!reserved) {
      count = 1;
      estimated = 16;
      for (let c = 0; c < width; c++) {
        const type = this.#types[c];
        const col = this.#input.columns[c];
        if (type === undefined || col === undefined)
          throw new TypeError("Missing batch input column");
        estimated += estimateCellBytes(type, col, start, exactCellPayloadBytes(type, col, start));
      }
      reserved = await this.#tryCharge(estimated, true);
    }
    this.#oneRow = count === 1;
    if (!reserved) this.#throwAdmissionError(estimated);

    // Release the conservative estimate as we replace it with exact per-column buffer charges.
    this.release();

    const columns: Vector[] = [];
    try {
      for (let c = 0; c < width; c++) {
        this.#signal.throwIfAborted();
        const type = this.#types[c];
        const col = this.#input.columns[c];
        if (type === undefined || col === undefined)
          throw new TypeError("Missing batch input column");
        const vec = await this.#encodeColumn(type, col, start, count, c, slice);
        columns.push(vec);
      }
    } catch (error) {
      this.release();
      throw error;
    }

    this.#offset = start + count;
    return { batch: { length: count, columns, selection: null } };
  }

  async #encodeColumn(
    type: PhysicalType,
    col: BatchInputColumn,
    start: number,
    count: number,
    colIndex: number,
    slice: Slice,
  ): Promise<FlatVector> {
    // Build validity bitmap if any NULL exists in [start, start + count).
    let hasNull = false;
    if (col.kind === "values") {
      for (let i = 0; i < count; i++) {
        const v = col.values[start + i];
        if (v === undefined)
          throw new ParameterBindError("undefined is not a valid input value", colIndex, "22023");
        if (v === null) hasNull = true;
      }
    } else if (col.validity !== null) {
      for (let i = 0; i < count; i++) {
        if (!isColumnValidAt(col, start + i)) {
          hasNull = true;
          break;
        }
      }
    }

    let validity: Validity | null = null;
    if (hasNull) {
      const words = Math.ceil(count / 32);
      await this.#requireCharge(words * 4);
      validity = new Uint32Array(words);
      for (let i = 0; i < count; i++) {
        if (isColumnValidAt(col, start + i)) setValidBit(validity, i);
      }
    }

    const validAt = (i: number): boolean =>
      validity === null || (((validity[i >>> 5] ?? 0) >>> (i & 31)) & 1) !== 0;

    switch (type.kind) {
      case "bool": {
        await this.#requireCharge(count);
        const values = new Uint8Array(count);
        if (col.kind === "bool") {
          if (validity === null) {
            for (let i = 0; i < count; i++) {
              values[i] = (col.values[start + i] ?? 0) !== 0 ? 1 : 0;
            }
          } else {
            for (let i = 0; i < count; i++) {
              if (!validAt(i)) continue;
              values[i] = (col.values[start + i] ?? 0) !== 0 ? 1 : 0;
            }
          }
        } else if (col.kind === "values") {
          for (let i = 0; i < count; i++) {
            if (!validAt(i)) continue;
            const v = col.values[start + i];
            if (typeof v !== "boolean")
              throw new ParameterBindError("bool value expected", colIndex, "22023");
            values[i] = v ? 1 : 0;
          }
        } else {
          throw new ParameterBindError("bool value expected", colIndex, "22023");
        }
        return { form: "flat", type, length: count, validity, data: { layout: "bool", values } };
      }

      case "int32": {
        await this.#requireCharge(count * 4);
        const values = new Int32Array(count);
        const min = type.bits === 16 ? INT16_MIN : INT32_MIN;
        const max = type.bits === 16 ? INT16_MAX : INT32_MAX;
        const typeName = type.bits === 16 ? "smallint" : "integer";
        if (col.kind === "i32") {
          if (type.bits === 32) {
            values.set(col.values.subarray(start, start + count));
          } else {
            for (let i = 0; i < count; i++) {
              if (!validAt(i)) continue;
              const v = col.values[start + i] ?? 0;
              if (v < min || v > max)
                throw new ParameterBindError(
                  `value "${String(v)}" is out of range for type ${typeName}`,
                  colIndex,
                  "22003",
                );
              values[i] = v;
            }
          }
        } else {
          for (let i = 0; i < count; i++) {
            if (!validAt(i)) continue;
            const v = columnValueAt(col, start + i);
            if (v === null) continue;
            values[i] = Number(integerParameter(type, v, colIndex));
          }
        }
        return { form: "flat", type, length: count, validity, data: { layout: "i32", values } };
      }

      case "int64": {
        await this.#requireCharge(count * 8);
        const values = new BigInt64Array(count);
        if (col.kind === "i64") {
          values.set(col.values.subarray(start, start + count));
        } else if (col.kind === "i32") {
          for (let i = 0; i < count; i++) {
            if (!validAt(i)) continue;
            values[i] = BigInt(col.values[start + i] ?? 0);
          }
        } else {
          for (let i = 0; i < count; i++) {
            if (!validAt(i)) continue;
            const v = columnValueAt(col, start + i);
            if (v === null) continue;
            values[i] = integerParameter(type, v, colIndex);
          }
        }
        return {
          form: "flat",
          type,
          length: count,
          validity,
          data: { layout: "int64", values: { repr: "int64", values } },
        };
      }

      case "float64": {
        await this.#requireCharge(count * 8);
        const values = new Float64Array(count);
        if (col.kind === "f64") {
          values.set(col.values.subarray(start, start + count));
        } else if (col.kind === "i32") {
          for (let i = 0; i < count; i++) {
            if (!validAt(i)) continue;
            values[i] = col.values[start + i] ?? 0;
          }
        } else {
          for (let i = 0; i < count; i++) {
            if (!validAt(i)) continue;
            const v = columnValueAt(col, start + i);
            if (v === null) continue;
            values[i] = parseFloatValue(type, v, colIndex);
          }
        }
        return { form: "flat", type, length: count, validity, data: { layout: "f64", values } };
      }

      case "float32": {
        await this.#requireCharge(count * 4);
        const values = new Float32Array(count);
        if (col.kind === "i32") {
          for (let i = 0; i < count; i++) {
            if (!validAt(i)) continue;
            const v = col.values[start + i] ?? 0;
            const rounded = Math.fround(v);
            values[i] = rounded === v ? rounded : parseFloatValue(type, v, colIndex);
          }
        } else if (col.kind === "f64") {
          for (let i = 0; i < count; i++) {
            if (!validAt(i)) continue;
            const v = col.values[start + i] ?? 0;
            const rounded = Math.fround(v);
            values[i] = rounded === v ? rounded : parseFloatValue(type, v, colIndex);
          }
        } else {
          for (let i = 0; i < count; i++) {
            if (!validAt(i)) continue;
            const v = columnValueAt(col, start + i);
            if (v === null) continue;
            values[i] = parseFloatValue(type, v, colIndex);
          }
        }
        return { form: "flat", type, length: count, validity, data: { layout: "f32", values } };
      }

      case "decimal":
        return this.#encodeDecimal(type, col, start, count, validity, validAt, colIndex, slice);

      case "date": {
        await this.#requireCharge(count * 4);
        const values = new Int32Array(count);
        if (col.kind === "utf8") {
          const bytes = col.bytes;
          const offsets = col.offsets;
          for (let i = 0; i < count; i++) {
            if (!validAt(i)) continue;
            const s = offsets[start + i] ?? 0;
            const e = offsets[start + i + 1] ?? 0;
            const parsed = parseAsciiIsoDate(bytes, s, e);
            if (parsed !== null) {
              values[i] = parsed;
              continue;
            }
            const str = columnStringAt(col, start + i, colIndex);
            try {
              values[i] = parseDate(str);
            } catch (error) {
              if (error instanceof DatetimeSyntaxError)
                throw new ParameterBindError(error.message, colIndex, "22007");
              throw new ExecutionError(
                error instanceof Error ? error.message : String(error),
                "MINNOW_DATETIME_RANGE",
                "22008",
              );
            }
          }
        } else {
          for (let i = 0; i < count; i++) {
            if (!validAt(i)) continue;
            const str = columnStringAt(col, start + i, colIndex);
            try {
              values[i] = parseDate(str);
            } catch (error) {
              if (error instanceof DatetimeSyntaxError)
                throw new ParameterBindError(error.message, colIndex, "22007");
              throw new ExecutionError(
                error instanceof Error ? error.message : String(error),
                "MINNOW_DATETIME_RANGE",
                "22008",
              );
            }
          }
        }
        return { form: "flat", type, length: count, validity, data: { layout: "i32", values } };
      }

      case "time": {
        await this.#requireCharge(count * 8);
        const values = new BigInt64Array(count);
        for (let i = 0; i < count; i++) {
          if (!validAt(i)) continue;
          const str = columnStringAt(col, start + i, colIndex);
          values[i] = parseTimeValue(str, colIndex);
        }
        return {
          form: "flat",
          type,
          length: count,
          validity,
          data: { layout: "int64", values: { repr: "int64", values } },
        };
      }

      case "timestamp": {
        await this.#requireCharge(count * 8);
        if (col.kind === "date_ms") {
          // Fast zero-BigInt path for finite Date epochs within safe microsecond range (~1716..2223).
          const src = col.values;
          const safe = new Float64Array(count);
          let allSafe = true;
          /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
          if (validity === null) {
            for (let i = 0; i < count; i++) {
              const ms = src[start + i] as number;
              if (!(ms >= -8_000_000_000_000 && ms <= 8_000_000_000_000)) {
                allSafe = false;
                break;
              }
              safe[i] = (ms - 946_684_800_000) * 1000;
            }
          } else {
            for (let i = 0; i < count; i++) {
              if (!validAt(i)) continue;
              const ms = src[start + i] as number;
              if (!(ms >= -8_000_000_000_000 && ms <= 8_000_000_000_000)) {
                allSafe = false;
                break;
              }
              safe[i] = (ms - 946_684_800_000) * 1000;
            }
          }
          /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
          if (allSafe) {
            return {
              form: "flat",
              type,
              length: count,
              validity,
              data: { layout: "int64", values: { repr: "safe", values: safe } },
            };
          }
          const values = new BigInt64Array(count);
          for (let i = 0; i < count; i++) {
            if (!validAt(i)) continue;
            values[i] = parseTimestampValue(new Date(src[start + i] ?? 0), type.zoned, colIndex);
          }
          return {
            form: "flat",
            type,
            length: count,
            validity,
            data: { layout: "int64", values: { repr: "int64", values } },
          };
        }
        const values = new BigInt64Array(count);
        for (let i = 0; i < count; i++) {
          if (!validAt(i)) continue;
          if (col.kind === "values") {
            const v = col.values[start + i];
            if (typeof v !== "string" && !(v instanceof Date))
              throw new ParameterBindError("timestamp value expected", colIndex, "22023");
            if (typeof v === "string") checkNoNul(v, colIndex);
            values[i] = parseTimestampValue(v, type.zoned, colIndex);
          } else {
            const str = columnStringAt(col, start + i, colIndex);
            values[i] = parseTimestampValue(str, type.zoned, colIndex);
          }
        }
        return {
          form: "flat",
          type,
          length: count,
          validity,
          data: { layout: "int64", values: { repr: "int64", values } },
        };
      }

      case "interval": {
        await this.#requireCharge(count * 16);
        const months = new Int32Array(count);
        const days = new Int32Array(count);
        const micros = new BigInt64Array(count);
        for (let i = 0; i < count; i++) {
          if (!validAt(i)) continue;
          const str = columnStringAt(col, start + i, colIndex);
          const parsed = parseIntervalValue(str, colIndex);
          months[i] = parsed.months;
          days[i] = parsed.days;
          micros[i] = parsed.micros;
        }
        return {
          form: "flat",
          type,
          length: count,
          validity,
          data: { layout: "interval", months, days, micros: { repr: "int64", values: micros } },
        };
      }

      case "uuid": {
        await this.#requireCharge(count * 16);
        const bytes = new Uint8Array(count * 16);
        for (let i = 0; i < count; i++) {
          if (!validAt(i)) continue;
          const str = columnStringAt(col, start + i, colIndex);
          parseUuidInto(str, bytes, i * 16, colIndex);
        }
        return { form: "flat", type, length: count, validity, data: { layout: "fixed16", bytes } };
      }

      case "text":
        return this.#encodeText(type, col, start, count, validity, validAt, colIndex, slice);

      case "enum":
        return this.#encodeEnum(type, col, start, count, validity, validAt, colIndex, slice);

      case "bytes":
        return this.#encodeBytes(type, col, start, count, validity, validAt, colIndex, slice);

      case "json":
        return this.#encodeJson(type, col, start, count, validity, validAt, colIndex, slice);

      case "array":
        return this.#encodeArray(type, col, start, count, validity, validAt, colIndex, slice);

      default:
        throw new UnsupportedPlanError(`a ${type.kind} input column`, { construct: "input" });
    }
  }

  async #encodeText(
    type: Extract<PhysicalType, { kind: "text" }>,
    col: BatchInputColumn,
    start: number,
    count: number,
    validity: Validity | null,
    validAt: (i: number) => boolean,
    colIndex: number,
    slice: Slice,
  ): Promise<FlatVector> {
    if (col.kind === "utf8" && type.maxLength === undefined) {
      const baseOffset = col.offsets[start] ?? 0;
      const endOffset = col.offsets[start + count] ?? baseOffset;
      const totalBytes = endOffset - baseOffset;
      await this.#requireCharge((count + 1) * 4 + totalBytes);
      const offsets = new Int32Array(count + 1);
      const bytes = new Uint8Array(totalBytes);
      const sliceBytes = col.bytes.subarray(baseOffset, endOffset);
      if (validity === null) {
        if (sliceBytes.includes(0)) {
          throw new ParameterBindError(
            'invalid byte sequence for encoding "UTF8": 0x00',
            colIndex,
            "22021",
          );
        }
        if (totalBytes > 0) bytes.set(sliceBytes, 0);
        for (let i = 0; i <= count; i++) {
          offsets[i] = (col.offsets[start + i] ?? baseOffset) - baseOffset;
        }
        return {
          form: "flat",
          type,
          length: count,
          validity,
          data: { layout: "varlen", bytes, offsets },
        };
      }
      if (!sliceBytes.includes(0)) {
        // Fast path: no NUL bytes anywhere in [baseOffset, endOffset). If NULL slots carry empty
        // slices (always true for packed inputs), bulk-copy once instead of per-row subarrays.
        let compact = true;
        for (let i = 0; i < count; i++) {
          if (
            !validAt(i) &&
            (col.offsets[start + i] ?? baseOffset) !== (col.offsets[start + i + 1] ?? baseOffset)
          ) {
            compact = false;
            break;
          }
        }
        if (compact) {
          if (totalBytes > 0) bytes.set(sliceBytes, 0);
          for (let i = 0; i <= count; i++) {
            offsets[i] = (col.offsets[start + i] ?? baseOffset) - baseOffset;
          }
          return {
            form: "flat",
            type,
            length: count,
            validity,
            data: { layout: "varlen", bytes, offsets },
          };
        }
      }
      let cursor = 0;
      for (let i = 0; i < count; i++) {
        offsets[i] = cursor;
        if (validAt(i)) {
          const s = col.offsets[start + i] ?? baseOffset;
          const e = col.offsets[start + i + 1] ?? s;
          checkUtf8NoNul(col.bytes, s, e, colIndex);
          bytes.set(col.bytes.subarray(s, e), cursor);
          cursor += e - s;
        }
        if ((i & 63) === 63) {
          this.#signal.throwIfAborted();
          if (slice.due()) await runSliced(yieldOnce(), slice, () => this.#signal.throwIfAborted());
        }
      }
      offsets[count] = cursor;
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: { layout: "varlen", bytes: bytes.subarray(0, cursor), offsets },
      };
    }

    // Measure UTF-8 sizes first so we charge exact bytes before allocating.
    const strings = new Array<string | null>(count);
    let totalBytes = 0;
    for (let i = 0; i < count; i++) {
      if (!validAt(i)) {
        strings[i] = null;
        continue;
      }
      let str: string;
      if (col.kind === "utf8") {
        str = columnStringAt(col, start + i, colIndex);
      } else {
        const v = columnValueAt(col, start + i);
        if (typeof v === "string") {
          checkNoNul(v, colIndex);
          str = v;
        } else if (typeof v === "number" || typeof v === "bigint" || typeof v === "boolean") {
          str = String(v);
        } else {
          throw new ParameterBindError("text value expected", colIndex, "22023");
        }
      }
      str = applyTextLength(str, type);
      strings[i] = str;
      totalBytes += utf8Length(str);
      if ((i & 63) === 63) {
        this.#signal.throwIfAborted();
        if (slice.due()) await runSliced(yieldOnce(), slice, () => this.#signal.throwIfAborted());
      }
    }

    await this.#requireCharge((count + 1) * 4 + totalBytes);
    const offsets = new Int32Array(count + 1);
    const bytes = new Uint8Array(totalBytes);
    let written = 0;
    for (let i = 0; i < count; i++) {
      offsets[i] = written;
      const str = strings[i];
      if (str !== null && str !== undefined && str.length > 0) {
        // A wide value is alone in its batch, and measured already: that takes as long as encoding.
        written += encodeUtf8Into(
          str,
          bytes.subarray(written),
          count === 1 ? totalBytes : undefined,
        );
      }
      if ((i & 63) === 63) {
        this.#signal.throwIfAborted();
        if (slice.due()) await runSliced(yieldOnce(), slice, () => this.#signal.throwIfAborted());
      }
    }
    offsets[count] = written;
    return {
      form: "flat",
      type,
      length: count,
      validity,
      data: { layout: "varlen", bytes, offsets },
    };
  }

  async #encodeEnum(
    type: Extract<PhysicalType, { kind: "enum" }>,
    col: BatchInputColumn,
    start: number,
    count: number,
    validity: Validity | null,
    validAt: (i: number) => boolean,
    colIndex: number,
    slice: Slice,
  ): Promise<FlatVector> {
    const strings = new Array<string | null>(count);
    let totalBytes = 0;
    for (let i = 0; i < count; i++) {
      if (!validAt(i)) {
        strings[i] = null;
        continue;
      }
      const str = columnStringAt(col, start + i, colIndex);
      if (!type.labels.includes(str))
        throw new ParameterBindError(
          `invalid input value for enum ${type.name}: "${str}"`,
          colIndex,
          "22P02",
        );
      strings[i] = str;
      totalBytes += utf8Length(str);
      if ((i & 63) === 63) {
        this.#signal.throwIfAborted();
        if (slice.due()) await runSliced(yieldOnce(), slice, () => this.#signal.throwIfAborted());
      }
    }
    await this.#requireCharge((count + 1) * 4 + totalBytes);
    const offsets = new Int32Array(count + 1);
    const bytes = new Uint8Array(totalBytes);
    let written = 0;
    for (let i = 0; i < count; i++) {
      offsets[i] = written;
      const str = strings[i];
      if (str !== null && str !== undefined && str.length > 0)
        written += encodeUtf8Into(str, bytes.subarray(written));
    }
    offsets[count] = written;
    return {
      form: "flat",
      type,
      length: count,
      validity,
      data: { layout: "varlen", bytes, offsets },
    };
  }

  async #encodeBytes(
    type: Extract<PhysicalType, { kind: "bytes" }>,
    col: BatchInputColumn,
    start: number,
    count: number,
    validity: Validity | null,
    validAt: (i: number) => boolean,
    colIndex: number,
    slice: Slice,
  ): Promise<FlatVector> {
    if (col.kind !== "values")
      throw new ParameterBindError("bytes value expected", colIndex, "22023");
    let totalBytes = 0;
    for (let i = 0; i < count; i++) {
      if (!validAt(i)) continue;
      const v = col.values[start + i];
      if (!(v instanceof Uint8Array))
        throw new ParameterBindError("bytes value expected", colIndex, "22023");
      totalBytes += v.byteLength;
    }
    await this.#requireCharge((count + 1) * 4 + totalBytes);
    const offsets = new Int32Array(count + 1);
    const bytes = new Uint8Array(totalBytes);
    let written = 0;
    for (let i = 0; i < count; i++) {
      offsets[i] = written;
      if (validAt(i)) {
        const v = col.values[start + i] as Uint8Array;
        bytes.set(v, written);
        written += v.byteLength;
      }
      if ((i & 63) === 63) {
        this.#signal.throwIfAborted();
        if (slice.due()) await runSliced(yieldOnce(), slice, () => this.#signal.throwIfAborted());
      }
    }
    offsets[count] = written;
    return {
      form: "flat",
      type,
      length: count,
      validity,
      data: { layout: "varlen", bytes, offsets },
    };
  }

  async #encodeDecimal(
    type: Extract<PhysicalType, { kind: "decimal" }>,
    col: BatchInputColumn,
    start: number,
    count: number,
    validity: Validity | null,
    validAt: (i: number) => boolean,
    colIndex: number,
    slice: Slice,
  ): Promise<FlatVector> {
    // Fast direct safe-float64 path for constrained NUMERIC(p, s) (0 <= s <= 12) when values fit
    // without rounding, exponent, or overflow beyond 15 scaled digits (no TextDecoder/BigInt/cast).
    if (
      type.precision !== null &&
      type.scale !== null &&
      type.scale >= 0 &&
      type.scale <= 12 &&
      (col.kind === "utf8" || col.kind === "f64" || col.kind === "i32")
    ) {
      const targetScale = type.scale;
      const maxDigits = Math.min(type.precision, 15);
      const maxBound = (POW10[maxDigits] ?? 1e15) - 1;
      await this.#requireCharge(count * 8);
      const safe = new Float64Array(count);
      let fastOk = true;
      if (col.kind === "utf8") {
        const bytes = col.bytes;
        const offsets = col.offsets;
        for (let i = 0; i < count; i++) {
          if (!validAt(i)) continue;
          const s = offsets[start + i] ?? 0;
          const e = offsets[start + i + 1] ?? 0;
          const parsed = parseAsciiScaledDecimal(bytes, s, e, targetScale, maxDigits, maxBound);
          if (parsed === null) {
            fastOk = false;
            break;
          }
          safe[i] = parsed;
        }
      } else if (col.kind === "i32") {
        const mul = POW10[targetScale] ?? 1;
        const src = col.values;
        for (let i = 0; i < count; i++) {
          if (!validAt(i)) continue;
          const scaled = (src[start + i] ?? 0) * mul;
          if (Math.abs(scaled) > maxBound) {
            fastOk = false;
            break;
          }
          safe[i] = scaled === 0 ? 0 : scaled;
        }
      } else {
        const mul = POW10[targetScale] ?? 1;
        const maxF64Bound = Math.min(maxBound, 1e14);
        const src = col.values;
        for (let i = 0; i < count; i++) {
          if (!validAt(i)) continue;
          const v = src[start + i] ?? 0;
          if (!Number.isFinite(v)) {
            fastOk = false;
            break;
          }
          const scaled = Math.round(v * mul);
          if (Math.abs(scaled) > maxF64Bound || scaled / mul !== v) {
            fastOk = false;
            break;
          }
          safe[i] = scaled === 0 ? 0 : scaled;
        }
      }
      if (fastOk) {
        return {
          form: "flat",
          type,
          length: count,
          validity,
          data: {
            layout: "decimal",
            scale: targetScale,
            scales: null,
            coefficients: { repr: "safe", values: safe },
            specials: null,
          },
        };
      }
      this.#freeScratch(count * 8);
    }

    const coeffs = new Array<bigint>(count).fill(0n);
    const scales = new Uint16Array(count);
    let specials: Uint8Array | null = null;
    let coeffBytes = 0;
    let uniformScale: number | null = null;
    let scaleMixed = false;
    let allSafe = true;
    let allInt64 = true;

    for (let i = 0; i < count; i++) {
      if (!validAt(i)) continue;
      const v = columnValueAt(col, start + i);
      if (v === null) continue;
      if (typeof v === "boolean")
        throw new ParameterBindError(
          `invalid input syntax for type numeric: "${String(v)}"`,
          colIndex,
          "22P02",
        );
      if (typeof v === "bigint") {
        if (!numericFits(v, 0))
          throw new ParameterBindError("value overflows numeric format", colIndex, "22003");
        coeffs[i] = v;
        scales[i] = 0;
        coeffBytes += bigintBytes(v);
        if (v < -MAX_SAFE_BIG || v > MAX_SAFE_BIG) allSafe = false;
        if (v < INT64_MIN || v > INT64_MAX) allInt64 = false;
        if (uniformScale === null) uniformScale = 0;
        else if (uniformScale !== 0) scaleMixed = true;
      } else if (typeof v === "string" || typeof v === "number") {
        if (typeof v === "string") checkNoNul(v, colIndex);
        const parsed = numericInput(String(v));
        if (parsed === "22P02")
          throw new ParameterBindError(
            `invalid input syntax for type numeric: "${String(v)}"`,
            colIndex,
            "22P02",
          );
        if (parsed === "22003")
          throw new ParameterBindError("value overflows numeric format", colIndex, "22003");
        if (typeof parsed === "string") {
          specials ??= new Uint8Array(count);
          specials[i] =
            parsed === "NaN"
              ? DecimalSpecial.nan
              : parsed === "Infinity"
                ? DecimalSpecial.positiveInfinity
                : DecimalSpecial.negativeInfinity;
          scaleMixed = true;
        } else {
          coeffs[i] = parsed.coefficient;
          scales[i] = parsed.scale;
          coeffBytes += bigintBytes(parsed.coefficient);
          if (parsed.coefficient < -MAX_SAFE_BIG || parsed.coefficient > MAX_SAFE_BIG)
            allSafe = false;
          if (parsed.coefficient < INT64_MIN || parsed.coefficient > INT64_MAX) allInt64 = false;
          if (uniformScale === null) uniformScale = parsed.scale;
          else if (uniformScale !== parsed.scale) scaleMixed = true;
        }
      } else {
        throw new ParameterBindError("decimal value expected", colIndex, "22023");
      }
      if ((i & 31) === 31) {
        this.#signal.throwIfAborted();
        if (slice.due()) await runSliced(yieldOnce(), slice, () => this.#signal.throwIfAborted());
      }
    }

    const baseCharge =
      count * (allSafe || allInt64 ? 8 : 16) +
      coeffBytes +
      (scaleMixed ? count * 2 : 0) +
      (specials === null ? 0 : count);
    await this.#requireCharge(baseCharge);

    if (type.precision === null && type.scale === null) {
      let coefficients: Extract<VectorData, { layout: "decimal" }>["coefficients"];
      if (allSafe) {
        const f64 = new Float64Array(count);
        for (let i = 0; i < count; i++) f64[i] = Number(coeffs[i] ?? 0n);
        coefficients = { repr: "safe", values: f64 };
      } else if (allInt64) {
        const i64 = new BigInt64Array(count);
        for (let i = 0; i < count; i++) i64[i] = coeffs[i] ?? 0n;
        coefficients = { repr: "int64", values: i64 };
      } else {
        coefficients = { repr: "wide", values: coeffs };
      }
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: {
          layout: "decimal",
          scale: scaleMixed ? null : (uniformScale ?? 0),
          scales: scaleMixed ? scales : null,
          coefficients,
          specials,
        },
      };
    }

    // Apply NUMERIC(precision, scale) rounding & overflow checks via the executor's cast kernel.
    const raw: FlatVector = {
      form: "flat",
      type: UNCONSTRAINED_NUMERIC,
      length: count,
      validity,
      data: {
        layout: "decimal",
        scale: scaleMixed ? null : (uniformScale ?? 0),
        scales: scaleMixed ? scales : null,
        coefficients: { repr: "wide", values: coeffs },
        specials,
      },
    };
    const castScratch = Math.max(
      8192,
      baseCharge * 4 + count * 64 + Math.abs(type.scale ?? 0) * count * 8,
    );
    await this.#requireCharge(castScratch);
    let arenaUsed = 0;
    const charge: ByteCharge = {
      allocate: (n) => {
        if (arenaUsed + n > castScratch) return false;
        arenaUsed += n;
        return true;
      },
      free: (n) => {
        arenaUsed = Math.max(0, arenaUsed - n);
      },
    };
    const arena = new OutputArena(charge, count);
    try {
      const compiled = compileCast(
        type,
        { type: UNCONSTRAINED_NUMERIC, evaluate: () => raw },
        arena,
      );
      const result = flatOf(
        compiled.evaluate({ length: count, columns: [], selection: null }, null),
      );
      return result;
    } catch (error) {
      if (error instanceof ExecutionError && error.sqlState === "22003")
        throw new ParameterBindError(error.message, colIndex, "22003");
      if (error instanceof ExecutionError && error.sqlState === "22023")
        throw new ParameterBindError(error.message, colIndex, "22023");
      throw error;
    } finally {
      arena.close();
      // Keep the cast output charge inside #heldBytes until the batch is released.
    }
  }

  async #encodeJson(
    type: Extract<PhysicalType, { kind: "json" }>,
    col: BatchInputColumn,
    start: number,
    count: number,
    validity: Validity | null,
    validAt: (i: number) => boolean,
    colIndex: number,
    slice: Slice,
  ): Promise<FlatVector> {
    if (type.binary)
      return this.#encodeJsonb(type, col, start, count, validity, validAt, colIndex, slice);
    const encodedRows = new Array<Uint8Array | null>(count);
    let totalBytes = 0;

    // Reserve bounded scratch for JsonScan validation.
    let scratchHeld = 0;
    const ensureScratch = async (need: number): Promise<void> => {
      await this.#requireCharge(need);
      scratchHeld += need;
    };
    const releaseScratch = (bytes: number): void => {
      const n = Math.min(bytes, scratchHeld);
      scratchHeld -= n;
      this.#freeScratch(n);
    };

    try {
      for (let i = 0; i < count; i++) {
        this.#signal.throwIfAborted();
        if (!validAt(i)) {
          encodedRows[i] = null;
          continue;
        }
        let rawBytes: Uint8Array;
        if (col.kind === "utf8") {
          const s = col.offsets[start + i] ?? 0;
          const e = col.offsets[start + i + 1] ?? s;
          checkUtf8NoNul(col.bytes, s, e, colIndex);
          rawBytes = col.bytes.subarray(s, e);
        } else {
          const str = columnStringAt(col, start + i, colIndex);
          const len = utf8Length(str);
          await ensureScratch(len);
          rawBytes = new Uint8Array(len);
          if (len > 0) encodeUtf8Into(str, rawBytes, len);
        }

        const pendingTakes: number[] = [];
        const thisGrant = this.#grant;
        const onSyncAlloc = (bytes: number): void => {
          this.#heldBytes += bytes;
          scratchHeld += bytes;
        };
        const memory: JsonMemory = {
          *take(bytes: number): SlicedJob<void> {
            // Track synchronously; charge via tryCharge or defer via async refill below.
            if (slice.due()) yield;
            if (bytes <= 0) return;
            const free = allocatableFree(thisGrant);
            if (free >= bytes && thisGrant.allocate(bytes)) {
              onSyncAlloc(bytes);
              return;
            }
            const deficit = bytes - free;
            if (deficit > 0 && thisGrant.tryGrow(deficit) && thisGrant.allocate(bytes)) {
              onSyncAlloc(bytes);
              return;
            }
            pendingTakes.push(bytes);
            throw retryJsonMemory();
          },
          free(bytes: number): void {
            if (bytes > 0) releaseScratch(bytes);
          },
        };

        // Validate JSON syntax with JsonScan (preserving exact bytes, whitespace, key order).
        for (;;) {
          pendingTakes.length = 0;
          try {
            const scan = new JsonScan(rawBytes, slice, false);
            await runSliced(
              (function* (): SlicedJob<void> {
                const depth = yield* scan.depth();
                yield* memory.take(depth);
                try {
                  yield* scan.validate(new Uint8Array(depth));
                } finally {
                  memory.free(depth);
                }
              })(),
              slice,
              () => this.#signal.throwIfAborted(),
            );
            break;
          } catch (error) {
            if (error !== retryJsonMemory()) throw error;
            const need = pendingTakes[0] ?? 4096;
            const ok = await this.#grant.reclaimRoom?.(need, this.#signal, true);
            if (!ok || allocatableFree(this.#grant) < need) {
              this.#throwAdmissionError(need);
            }
          }
        }
        encodedRows[i] = rawBytes;
        totalBytes += rawBytes.byteLength;
      }

      await this.#requireCharge((count + 1) * 4 + totalBytes);
      const offsets = new Int32Array(count + 1);
      const bytes = new Uint8Array(totalBytes);
      let written = 0;
      for (let i = 0; i < count; i++) {
        offsets[i] = written;
        const row = encodedRows[i];
        if (row !== null && row !== undefined) {
          bytes.set(row, written);
          written += row.byteLength;
        }
      }
      offsets[count] = written;
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: { layout: "varlen", bytes, offsets },
      };
    } finally {
      if (scratchHeld > 0) releaseScratch(scratchHeld);
    }
  }

  /**
   * Canonicalizes a JSONB column directly into one charged varlen buffer using `canonicalJsonbSync`
   * for small valid documents, falling back per row to resumable two-pass `canonicalJsonb` whenever
   * the fast writer declines (malformed input, deep nesting, huge document/exponent) or lacks room.
   */
  async #encodeJsonb(
    type: Extract<PhysicalType, { kind: "json" }>,
    col: BatchInputColumn,
    start: number,
    count: number,
    validity: Validity | null,
    validAt: (i: number) => boolean,
    colIndex: number,
    slice: Slice,
  ): Promise<FlatVector> {
    await this.#requireCharge((count + 1) * 4);
    const offsets = new Int32Array(count + 1);

    const rawSpan =
      col.kind === "utf8"
        ? (col.offsets[start + count] ?? 0) - (col.offsets[start] ?? 0)
        : Math.min(count * 64, 65536);
    const initCap =
      count === 1 && rawSpan > FAST_JSONB_BYTES
        ? 0
        : Math.max(256, Math.min(256 * 1024, rawSpan * 2 + 64));
    if (initCap > 0) await this.#requireCharge(initCap);
    let out = initCap > 0 ? new Uint8Array(initCap) : new Uint8Array(0);
    let written = 0;

    let scratchHeld = 0;
    const ensureScratch = async (need: number): Promise<void> => {
      await this.#requireCharge(need);
      scratchHeld += need;
    };
    const releaseScratch = (bytes: number): void => {
      const n = Math.min(bytes, scratchHeld);
      scratchHeld -= n;
      this.#freeScratch(n);
    };

    const growOut = async (minFree: number, exact = false): Promise<void> => {
      const needed = written + minFree;
      let target = exact ? needed : Math.max(out.length === 0 ? 256 : out.length * 2, needed);
      if (!exact && target > needed && !(await this.#tryCharge(target))) {
        target = needed;
        await this.#requireCharge(target);
      } else if (exact || target === needed) {
        await this.#requireCharge(target);
      }
      const grown = new Uint8Array(target);
      if (written > 0) grown.set(out.subarray(0, written));
      const oldLen = out.length;
      out = grown;
      if (oldLen > 0) this.#freeScratch(oldLen);
    };

    const tryGrowOut = async (minFree: number): Promise<boolean> => {
      const needed = written + minFree;
      const target = Math.max(out.length === 0 ? 256 : out.length * 2, needed);
      const charged = (await this.#tryCharge(target))
        ? target
        : target > needed && (await this.#tryCharge(needed))
          ? needed
          : 0;
      if (charged === 0) return false;
      const grown = new Uint8Array(charged);
      if (written > 0) grown.set(out.subarray(0, written));
      const oldLen = out.length;
      out = grown;
      if (oldLen > 0) this.#freeScratch(oldLen);
      return true;
    };

    let smallScratch: Uint8Array | null = null;
    let fallbackMemory: { memory: JsonMemory; pendingTakes: number[] } | null = null;
    const getFallbackMemory = () => {
      if (fallbackMemory !== null) return fallbackMemory;
      const pendingTakes: number[] = [];
      const thisGrant = this.#grant;
      const onSyncAlloc = (bytes: number): void => {
        this.#heldBytes += bytes;
        scratchHeld += bytes;
      };
      const memory: JsonMemory = {
        *take(bytes: number): SlicedJob<void> {
          if (slice.due()) yield;
          if (bytes <= 0) return;
          const free = allocatableFree(thisGrant);
          if (free >= bytes && thisGrant.allocate(bytes)) {
            onSyncAlloc(bytes);
            return;
          }
          const deficit = bytes - free;
          if (deficit > 0 && thisGrant.tryGrow(deficit) && thisGrant.allocate(bytes)) {
            onSyncAlloc(bytes);
            return;
          }
          pendingTakes.push(bytes);
          throw retryJsonMemory();
        },
        free(bytes: number): void {
          if (bytes > 0) releaseScratch(bytes);
        },
      };
      fallbackMemory = { memory, pendingTakes };
      return fallbackMemory;
    };

    try {
      for (let i = 0; i < count; i++) {
        offsets[i] = written;
        if (!validAt(i)) continue;
        let srcBytes: Uint8Array;
        let srcStart: number;
        let srcEnd: number;
        let rowScratchBytes = 0;
        if (col.kind === "utf8") {
          const s = col.offsets[start + i] ?? 0;
          const e = col.offsets[start + i + 1] ?? s;
          checkUtf8NoNul(col.bytes, s, e, colIndex);
          srcBytes = col.bytes;
          srcStart = s;
          srcEnd = e;
        } else {
          const str = columnStringAt(col, start + i, colIndex);
          const len = utf8Length(str);
          if (len <= 4096) {
            if (smallScratch === null) {
              await ensureScratch(4096);
              smallScratch = new Uint8Array(4096);
            }
            if (len > 0) encodeUtf8Into(str, smallScratch, len);
            srcBytes = smallScratch;
          } else {
            await ensureScratch(len);
            rowScratchBytes = len;
            const raw = new Uint8Array(len);
            encodeUtf8Into(str, raw, len);
            srcBytes = raw;
          }
          srcStart = 0;
          srcEnd = len;
        }

        const rawLen = srcEnd - srcStart;
        try {
          if (rawLen <= FAST_JSONB_BYTES) {
            const needRoom = 2 * rawLen + 32;
            if (out.length - written >= needRoom || (await tryGrowOut(needRoom))) {
              let endPos = canonicalJsonbSync(srcBytes, srcStart, srcEnd, out, written);
              if (endPos === NO_ROOM) {
                const moreRoom = Math.max(4 * rawLen + 64, (out.length - written) * 2);
                if (await tryGrowOut(moreRoom)) {
                  endPos = canonicalJsonbSync(srcBytes, srcStart, srcEnd, out, written);
                }
              }
              if (endPos >= 0) {
                written = endPos;
                if ((i & 63) === 63) {
                  this.#signal.throwIfAborted();
                  if (slice.due())
                    await runSliced(yieldOnce(), slice, () => this.#signal.throwIfAborted());
                }
                continue;
              }
            }
          }

          // Resumable two-pass fallback: exact PostgreSQL errors, deep nesting, or large values.
          this.#signal.throwIfAborted();
          const rawSlice =
            srcStart === 0 && srcEnd === srcBytes.length
              ? srcBytes
              : srcBytes.subarray(srcStart, srcEnd);
          const { memory, pendingTakes } = getFallbackMemory();
          let outLen = 0;
          for (;;) {
            pendingTakes.length = 0;
            try {
              const counter = new JsonOutput(null, slice);
              await runSliced(canonicalJsonb(rawSlice, counter, memory, slice), slice, () =>
                this.#signal.throwIfAborted(),
              );
              outLen = counter.position;
              break;
            } catch (error) {
              if (error !== retryJsonMemory()) throw error;
              const need = pendingTakes[0] ?? 4096;
              const ok = await this.#grant.reclaimRoom?.(need, this.#signal, true);
              if (!ok || allocatableFree(this.#grant) < need) {
                this.#throwAdmissionError(need);
              }
            }
          }
          if (out.length - written < outLen) {
            await growOut(outLen, outLen > 65536 || count === 1);
          }
          const targetSlice = out.subarray(written, written + outLen);
          for (;;) {
            pendingTakes.length = 0;
            try {
              const writer = new JsonOutput(targetSlice, slice);
              await runSliced(canonicalJsonb(rawSlice, writer, memory, slice), slice, () =>
                this.#signal.throwIfAborted(),
              );
              break;
            } catch (error) {
              if (error !== retryJsonMemory()) throw error;
              const need = pendingTakes[0] ?? 4096;
              const ok = await this.#grant.reclaimRoom?.(need, this.#signal, true);
              if (!ok || allocatableFree(this.#grant) < need) {
                this.#throwAdmissionError(need);
              }
            }
          }
          written += outLen;
        } finally {
          if (rowScratchBytes > 0) releaseScratch(rowScratchBytes);
        }
      }

      offsets[count] = written;
      if (written === 0 && out.length > 0) {
        this.#freeScratch(out.length);
        out = new Uint8Array(0);
      } else if (out.length - written > Math.max(4096, written >>> 2)) {
        if (await this.#tryCharge(written)) {
          const trimmed = out.slice(0, written);
          this.#freeScratch(out.length);
          out = trimmed;
        }
      }
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: { layout: "varlen", bytes: out, offsets },
      };
    } finally {
      if (scratchHeld > 0) releaseScratch(scratchHeld);
    }
  }

  async #encodeArray(
    type: Extract<PhysicalType, { kind: "array" }>,
    col: BatchInputColumn,
    start: number,
    count: number,
    validity: Validity | null,
    validAt: (i: number) => boolean,
    colIndex: number,
    slice: Slice,
  ): Promise<FlatVector> {
    if (col.kind !== "values" && col.kind !== "utf8")
      throw new ParameterBindError("array value expected", colIndex, "22023");
    const encodedRows = new Array<Uint8Array | null>(count);
    let totalBytes = 0;
    let scratchHeld = 0;
    try {
      for (let i = 0; i < count; i++) {
        this.#signal.throwIfAborted();
        if (!validAt(i)) {
          encodedRows[i] = null;
          continue;
        }
        let parsedList: readonly ParameterValue[];
        if (col.kind === "utf8") {
          const str = columnStringAt(col, start + i, colIndex);
          parsedList = parsePgArrayLiteral(str, colIndex);
        } else {
          const v = col.values[start + i];
          if (Array.isArray(v)) parsedList = v;
          else if (typeof v === "string") {
            checkNoNul(v, colIndex);
            parsedList = parsePgArrayLiteral(v, colIndex);
          } else {
            throw new ParameterBindError("array value expected", colIndex, "22023");
          }
        }
        const arrayValue = buildArrayValue(type.element, parsedList, colIndex);
        const bytes = encodeArrayValue(type.element, arrayValue);
        await this.#requireCharge(bytes.byteLength);
        scratchHeld += bytes.byteLength;
        encodedRows[i] = bytes;
        totalBytes += bytes.byteLength;
        if ((i & 31) === 31 && slice.due())
          await runSliced(yieldOnce(), slice, () => this.#signal.throwIfAborted());
      }
      await this.#requireCharge((count + 1) * 4 + totalBytes);
      const offsets = new Int32Array(count + 1);
      const bytes = new Uint8Array(totalBytes);
      let written = 0;
      for (let i = 0; i < count; i++) {
        offsets[i] = written;
        const row = encodedRows[i];
        if (row !== null && row !== undefined) {
          bytes.set(row, written);
          written += row.byteLength;
        }
      }
      offsets[count] = written;
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: { layout: "varlen", bytes, offsets },
      };
    } finally {
      if (scratchHeld > 0) this.#freeScratch(scratchHeld);
    }
  }
}

const retryJsonMemory = sharedError(() => new Error("retry-json-memory"));

function* yieldOnce(): SlicedJob<void> {
  yield;
}
