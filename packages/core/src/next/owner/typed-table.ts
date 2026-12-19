/**
 * `typedTable()`: a schema-typed handle over one table for a 1.0 `MinnowDatabase`,
 * `MinnowDatabaseClient` or transaction. Every operation renders parameterized SQL and runs it
 * through `query()` / `execute()`, so it has no write or read semantics of its own that could
 * drift from SQL.
 */
import { copyDate, dateMilliseconds, isDateValue } from "../../date-value.js";
import { quoteSqlIdentifier as quote } from "../../engine/sql-quote.js";
import {
  validateArrayColumnValue,
  type AnyColumn,
  type AnyTable,
  type InferInsertRow,
  type InferRow,
  type InferUpdateChanges,
  type PrimaryKeyValue,
} from "../../engine/schema.js";
import { integerInput } from "../../numeric-input.js";
import {
  MICROS_PER_DAY_BIG,
  parseDate,
  parseIntervalFields,
  parseTimestamp,
  TIMESTAMP_END,
  TIMESTAMP_MIN,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
  timestampFromDate,
  unixMillisFromTimestamp,
} from "../temporal.js";
import { numericInput } from "../types.js";
import { copyUint8Array, isUint8ArrayBrand } from "../buffer-brand.js";
import type { CallOptions, Param, Result, SqlExecutor } from "./api.js";
import { refuseSharedView } from "./local-clone.js";

/** What `typedTable()` runs on: a `MinnowDatabase`, a `MinnowDatabaseClient`, or a transaction. */
export type TypedTableExecutor = Pick<SqlExecutor, "query" | "execute">;

type ColumnName<TTable extends AnyTable> = keyof TTable["columns"] & string;

/**
 * A `Date` value also accepts ISO or PostgreSQL timestamp text, which is exact to the microsecond
 * where a `Date` built in JavaScript holds milliseconds.
 */
type TimestampInput<T> = T extends Date ? T | string : T;

/** The SQL domain a declared column carries (`column.json()` is `"json"`), or `undefined`. */
type ColumnDomain<TColumn> = TColumn extends { readonly "~types"?: infer TMetadata }
  ? TMetadata extends { readonly domain: infer TDomain }
    ? TDomain
    : undefined
  : undefined;

/** Domains SQL has no `=` for in Minnow: a filter on them can only ask for NULL. */
type UnfilterableDomain = "json" | "jsonb" | "array";

type FilterValue<TTable extends AnyTable, K extends ColumnName<TTable>> = [
  Extract<ColumnDomain<TTable["columns"][K]>, UnfilterableDomain>,
] extends [never]
  ? TimestampInput<InferRow<TTable>[K]>
  : Extract<InferRow<TTable>[K], null>;

/**
 * Equality filters by column; `null` matches SQL NULL (`IS NULL`), `undefined` is ignored. JSON,
 * JSONB and array columns take only `null`: SQL has no equality for those values here, so a
 * value filter on them is a `TypeError` rather than a query the engine refuses.
 */
export type TypedTableFilter<TTable extends AnyTable> = {
  readonly [K in ColumnName<TTable>]?: FilterValue<TTable, K> | undefined;
};

/**
 * A key `get()`, `update()` and `delete()` address rows by: the table's key value, where a
 * timestamp part may also be ISO text. A `Date` that a read through `typedTable()` returned
 * addresses its row exactly, microseconds included; a `Date` made in JavaScript holds
 * milliseconds, so it addresses the row whose timestamp ends in `000` microseconds.
 */
export type TypedTableKey<TTable extends AnyTable> = KeyInput<PrimaryKeyValue<TTable>>;
type KeyInput<T> = T extends Date
  ? T | string
  : T extends Uint8Array
    ? T
    : T extends object
      ? { [P in keyof T]: TimestampInput<T[P]> }
      : T;

/** An insert or upsert row: `InferInsertRow`, where a timestamp may also be ISO text. */
export type TypedTableInsertRow<TTable extends AnyTable> = {
  [K in keyof InferInsertRow<TTable>]: TimestampInput<InferInsertRow<TTable>[K]>;
};

/** One sort term: a column (ascending), or a column and a direction. */
export type TypedTableOrder<TTable extends AnyTable> =
  ColumnName<TTable> | readonly [ColumnName<TTable>, "asc" | "desc"];

export interface TypedTableQueryOptions<TTable extends AnyTable> extends CallOptions {
  /** Rows whose columns equal these values (all of them). */
  readonly where?: TypedTableFilter<TTable>;
  /** Sort order; defaults to the table's key, ascending, when it has one. */
  readonly orderBy?: ReadonlyArray<TypedTableOrder<TTable>>;
  /** At most this many rows. */
  readonly limit?: number;
}

export interface TypedTableInsertOptions extends CallOptions {
  /** Skip rows whose key already exists (`ON CONFLICT (key) DO NOTHING`). */
  readonly ignoreConflicts?: boolean;
}

/** Column arrays aligned with `keys`: `changes[column][i]` is the new value for `keys[i]`. */
export type TypedTableChanges<TTable extends AnyTable> = {
  readonly [K in keyof InferUpdateChanges<TTable>]?: ReadonlyArray<
    TimestampInput<InferUpdateChanges<TTable>[K]>
  >;
};

export interface TypedTable<TTable extends AnyTable> {
  readonly definition: TTable;
  /** Inserts rows; a key that already exists fails with `UniqueViolationError` (23505). */
  insert(
    rows: ReadonlyArray<TypedTableInsertRow<TTable>>,
    options?: TypedTableInsertOptions,
  ): Promise<Result>;
  /**
   * Inserts rows, replacing any row with the same key: `ON CONFLICT (key) DO UPDATE SET` every
   * column that is not part of the key or generated. Omitted columns take their default (or
   * NULL), as on insert. Needs a primary or unique key.
   */
  upsert(rows: ReadonlyArray<TypedTableInsertRow<TTable>>, options?: CallOptions): Promise<Result>;
  /**
   * Updates the rows with these keys. An `undefined` change leaves that row's column as is. Two
   * keys SQL holds equal (`1` and `1n`, `"1.0"` and `"1.00"` for NUMERIC, a UUID in either case)
   * are a `TypeError`: each key takes one change per column.
   */
  update(
    input: {
      readonly keys: ReadonlyArray<TypedTableKey<TTable>>;
      readonly changes: TypedTableChanges<TTable>;
    },
    options?: CallOptions,
  ): Promise<Result>;
  /** Deletes the rows with these keys; two keys SQL holds equal are a `TypeError`. */
  delete(
    input: { readonly keys: ReadonlyArray<TypedTableKey<TTable>> },
    options?: CallOptions,
  ): Promise<Result>;
  /** The row with this key, or `undefined`. */
  get(key: TypedTableKey<TTable>, options?: CallOptions): Promise<InferRow<TTable> | undefined>;
  /** Every row, or those matching `where`, in key order unless `orderBy` says otherwise. */
  all(options?: TypedTableQueryOptions<TTable>): Promise<Array<InferRow<TTable>>>;
}

const callOptions = (options: CallOptions | undefined): CallOptions | undefined => {
  const signal = options?.signal;
  return signal === undefined ? undefined : { signal };
};

// --- Exact timestamps ----------------------------------------------------------------------------

/** The SQL text a read returned for a timestamp, its stored microseconds, and its `Date`'s ms. */
interface ExactTimestamp {
  readonly raw: string;
  readonly micros: bigint;
  readonly ms: number;
}

/**
 * The exact SQL value behind every `Date` a typed read returned. A `Date` holds milliseconds and
 * SQL timestamps hold microseconds, so `.890123` and `.890000` read as equal `Date`s: binding the
 * `Date` itself would address the `.890000` row. Shared by every handle, so a `Date` read through
 * one handle (or a transaction's) addresses its row through another.
 */
const exactTimestamps = new WeakMap<Date, ExactTimestamp>();

/** The exact value behind `date`, unless the caller has since changed it (`setTime`, …). */
function exactTimestamp(date: Date): ExactTimestamp | undefined {
  const exact = exactTimestamps.get(date);
  return exact !== undefined && Object.is(dateMilliseconds(date), exact.ms) ? exact : undefined;
}

/** A timestamp read: a `Date` that remembers the exact SQL value it came from. */
function decodeTimestamp(raw: string): Date | undefined {
  const micros = parseTimestamp(raw);
  if (micros === null) return undefined;
  const date = new Date(unixMillisFromTimestamp(micros));
  exactTimestamps.set(date, { raw, micros, ms: dateMilliseconds(date) });
  return date;
}

/**
 * A timestamp parameter: a `Date` that came from a read binds as its exact SQL text, any other
 * `Date` as a private copy, so a caller's later `setTime` cannot change what was bound.
 */
const bindTimestamp = (value: unknown): unknown =>
  isDateValue(value) ? (exactTimestamp(value)?.raw ?? copyDate(value)) : value;

/**
 * A key part the caller can no longer change. A `Date` and a `Uint8Array` are mutable in place,
 * so caller code that runs after the duplicate check (a getter in an update's `changes`, or an
 * index getter on one of its arrays) could turn two checked-distinct keys into one row's two
 * predicates, and one key's update would be silently lost (Astra final audit P2). Brand checks
 * read internal slots so values from another realm are snapshotted and normalized to local
 * instances too. The check and every predicate read this copy instead: a `Date` keeps the exact
 * SQL timestamp a read gave it, and bytes are copied (shared memory is refused, as the owner
 * protocol refuses it, rather than copied out of sharing).
 */
function snapshotKeyPart(part: unknown): unknown {
  if (isDateValue(part)) {
    const exact = exactTimestamp(part);
    const copy = copyDate(part);
    if (exact !== undefined) exactTimestamps.set(copy, exact);
    return copy;
  }
  if (ArrayBuffer.isView(part)) {
    refuseSharedView(part);
    if (isUint8ArrayBrand(part)) return copyUint8Array(part);
  }
  return part;
}

/**
 * The microseconds timestamp text binds to, as the engine's parameter input reads it
 * (exec/parameters.ts `timestamp`): ISO or PostgreSQL text, a date alone at midnight, any offset
 * applied for TIMESTAMPTZ and discarded for TIMESTAMP, as PostgreSQL does. Throws on other text.
 */
function timestampTextMicros(value: string, zoned: boolean): bigint {
  const source = value.trim();
  if (/^\+?infinity$/iu.test(source)) return TIMESTAMP_POS_INFINITY;
  if (/^-infinity$/iu.test(source)) return TIMESTAMP_NEG_INFINITY;
  let micros = parseTimestamp(source);
  if (micros === null) {
    const match =
      /^([+-]?\d{1,6})-(\d{2})-(\d{2})(?:[T ](\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?))?(Z|[+-]\d{2}(?::?\d{2})?)?(?:\s+(BC))?$/iu.exec(
        source,
      );
    if (match === null) throw new RangeError("not timestamp text");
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
      if (zoned) {
        micros -= BigInt((zone.startsWith("-") ? -1 : 1) * (hours * 60 + minutes)) * 60_000_000n;
      }
    }
  }
  if (
    micros !== TIMESTAMP_NEG_INFINITY &&
    micros !== TIMESTAMP_POS_INFINITY &&
    (micros < TIMESTAMP_MIN || micros >= TIMESTAMP_END)
  ) {
    throw new RangeError("timestamp is out of range");
  }
  return micros;
}

// --- Key identity ------------------------------------------------------------------------------

/**
 * One key part's identity under SQL `=` for its column, or `undefined` when the value is not one
 * the column's input reads (SQL then refuses it). Two parts SQL holds equal have one identity:
 * `1` and `1n`; NUMERIC `"1.0"`, `"1.00"` and `1`; a UUID in either case; REAL `1` and
 * `1.000000001`; `-0` and `0`; one timestamp as a `Date` and as text, in any offset.
 */
type KeyIdentity = (value: unknown) => string | undefined;

const UUID_TEXT = /^(?:\{[0-9a-f]{4}(?:-?[0-9a-f]{4}){7}\}|[0-9a-f]{4}(?:-?[0-9a-f]{4}){7})$/iu;
const TIME_TEXT = /^(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?(?:\s*(AM|PM))?$/iu;

/** Float identity: `-0` is `0` and NaN equals NaN under SQL `=`, as PostgreSQL orders floats. */
const floatIdentity = (value: number): string =>
  Number.isNaN(value) ? "NaN" : value === 0 ? "0" : String(value);

// The float input below mirrors exec/parameters.ts (`FLOAT_TEXT`, `nextFloat32`, `compareDecimal`,
// `float32Of`, `binaryFloat`, `floatParameter`) step for step. This module ships on the light
// schema entry and cannot import the executor; typed-table.test.ts checks the two agree.

/** Text float8in and float4in accept: strtod's decimal and hexadecimal forms, NaN (strtod also
 * takes `nan(chars)`) and Infinity or inf, any case, between C spaces. */
const FLOAT_TEXT =
  /^[ \t\n\v\f\r]*(([+-]?)(?:0x([0-9a-f]+\.?[0-9a-f]*|\.[0-9a-f]+)(?:p([+-]?\d+))?|(\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?|(nan(?:\([0-9a-z_]*\))?)|(inf(?:inity)?)))([^]*)$/iu;

const f32 = new Float32Array(1);
const f32Bits = new Uint32Array(f32.buffer);
/** The float (binary32) next to the float `f`, toward `toward`. */
function nextFloat32(f: number, toward: number): number {
  if (f === 0) return toward > 0 ? 2 ** -149 : -(2 ** -149);
  f32[0] = f;
  f32Bits[0] = (f32Bits[0] ?? 0) + (toward > f === f > 0 ? 1 : -1);
  return f32[0];
}

/** The sign of (decimal `text` − the finite double `d`), compared exactly. */
function compareDecimal(text: string, d: number): number {
  const [, sign, whole = "", fraction = "", exponent = "0"] =
    /^([+-]?)(\d*)(?:\.(\d*))?(?:e([+-]?\d+))?$/iu.exec(text) ?? [];
  const written = `${whole}${fraction}`;
  let end = written.length;
  while (end > 0 && written.charCodeAt(end - 1) === 48) end--;
  const digits = written.slice(0, end);
  let left = BigInt(digits || "0") * (sign === "-" ? -1n : 1n);
  const power = Number(exponent) - fraction.length + written.length - digits.length;
  const view = new DataView(new ArrayBuffer(8));
  view.setFloat64(0, d);
  const high = view.getUint32(0);
  const biased = (high >>> 20) & 0x7ff;
  let n = (BigInt(high & 0xfffff) << 32n) | BigInt(view.getUint32(4));
  if (biased !== 0) n |= 1n << 52n;
  let right = d < 0 ? -n : n;
  const k = (biased === 0 ? 1 : biased) - 1075;
  if (power >= 0) left *= 10n ** BigInt(power);
  else right *= 10n ** BigInt(-power);
  if (k >= 0) right <<= BigInt(k);
  else left <<= BigInt(-k);
  return left > right ? 1 : left < right ? -1 : 0;
}

/**
 * strtof's one rounding of a decimal (`text`, whose nearest double is `parsed`; a number's text is
 * `String(parsed)`) to a float. `Math.fround(parsed)` rounds twice, which differs only when
 * `parsed` is the midpoint between two floats and the text is not: then the exact text decides.
 * So the number `1.0000000596046448` (the double 1 + 2^-24, whose text lies above it) is the
 * float 1 + 2^-23, not the 1 `Math.fround` gives.
 */
function float32Of(text: string | undefined, parsed: number): number {
  const rounded = Math.fround(parsed);
  if (rounded === parsed || !Number.isFinite(parsed)) return rounded;
  const other = nextFloat32(rounded, parsed);
  const extent = (f: number) => (f === Infinity ? 2 ** 128 : f === -Infinity ? -(2 ** 128) : f);
  if ((extent(rounded) + extent(other)) / 2 !== parsed) return rounded;
  const side = compareDecimal(text ?? String(parsed), parsed);
  return side === 0 || side > 0 !== extent(other) > extent(rounded) ? rounded : other;
}

/** `mantissa` × 2^`exponent` (mantissa > 0) rounded once, to nearest and ties to even, to a
 * binary float of `bits` significand bits whose least step is 2^`least`. */
function binaryFloat(mantissa: bigint, exponent: number, bits: number, least: number): number {
  const length = mantissa.toString(2).length;
  const low = Math.max(exponent + length - bits, least);
  if (low - exponent > length) return 0;
  if (low > exponent) {
    const shift = BigInt(low - exponent);
    const kept = mantissa >> shift;
    const rest = mantissa - (kept << shift);
    const half = 1n << (shift - 1n);
    mantissa = rest > half || (rest === half && (kept & 1n) === 1n) ? kept + 1n : kept;
    exponent = low;
  }
  const half = Math.trunc(exponent / 2);
  return Number(mantissa) * 2 ** half * 2 ** (exponent - half);
}

/**
 * The float a REAL (`real`) or DOUBLE PRECISION slot binds `value` to, as the engine's
 * `floatParameter` reads it, or `undefined` when that input refuses it (SQL then fails).
 */
function floatKey(value: unknown, real: boolean): number | undefined {
  if (typeof value === "number") {
    if (!real) return value;
    const rounded = float32Of(undefined, value);
    return Number.isFinite(value) && (!Number.isFinite(rounded) || (rounded === 0 && value !== 0))
      ? undefined
      : rounded;
  }
  if (typeof value !== "string" && typeof value !== "bigint") return undefined;
  const match = FLOAT_TEXT.exec(String(value));
  if (match === null) return undefined;
  const [, token = "", sign, hex, power, decimal, nan, , rest = ""] = match;
  if (!/^[ \t\n\v\f\r]*$/u.test(rest) || (nan !== undefined && /[^\0-\x7f]/u.test(nan))) {
    return undefined;
  }
  if (nan !== undefined) return NaN;
  let parsed: number;
  let nonzero: boolean;
  if (decimal !== undefined) {
    parsed = Number(token);
    if (real) parsed = float32Of(token, parsed);
    nonzero = /[1-9]/u.test(decimal);
  } else if (hex !== undefined) {
    const [whole = "", fraction = ""] = hex.split(".");
    const mantissa = BigInt(`0x${whole}${fraction}`);
    nonzero = mantissa !== 0n;
    const exponent = Number(power ?? 0) - 4 * fraction.length;
    const magnitude = nonzero
      ? real
        ? binaryFloat(mantissa, exponent, 24, -149)
        : binaryFloat(mantissa, exponent, 53, -1074)
      : 0;
    parsed = sign === "-" ? -magnitude : magnitude;
  } else return sign === "-" ? -Infinity : Infinity;
  const rounded = real ? Math.fround(parsed) : parsed;
  return !Number.isFinite(rounded) || (rounded === 0 && nonzero) ? undefined : rounded;
}

const integerIdentity =
  (bits: 16 | 32 | 64): KeyIdentity =>
  (value) => {
    if (typeof value === "bigint") return String(value);
    if (typeof value === "number" && Number.isSafeInteger(value)) return String(value);
    if (typeof value !== "string") return undefined;
    const parsed = integerInput(value, bits);
    return typeof parsed === "bigint" ? String(parsed) : undefined;
  };

/**
 * NUMERIC equality ignores display scale: `1`, `1.0`, `+01.000` and `1n` are one value, as are
 * `10n` and `"10.00"`: each reduces to one coefficient × 10^exponent without trailing zeros.
 */
const numericIdentity: KeyIdentity = (value) => {
  // A bigint binds as its integer text's value (exec/parameters.ts), so it reads like `"10"`.
  if (typeof value !== "string" && typeof value !== "number" && typeof value !== "bigint") {
    return undefined;
  }
  const parsed = numericInput(String(value));
  if (typeof parsed === "string") {
    return parsed === "22P02" || parsed === "22003" ? undefined : parsed;
  }
  let { coefficient } = parsed;
  if (coefficient === 0n) return "0";
  let exponent = -parsed.scale;
  while (coefficient % 10n === 0n) {
    coefficient /= 10n;
    exponent += 1;
  }
  return `${String(coefficient)}e${String(exponent)}`;
};

/** A TIME value's microseconds, as the engine's time input reads it (`parseTimeText`). */
const timeIdentity: KeyIdentity = (value) => {
  if (typeof value !== "string") return undefined;
  const match = TIME_TEXT.exec(value.trim());
  if (match === null) return undefined;
  let hours = Number(match[1]);
  const minutes = Number(match[2]);
  const seconds = match[3] === undefined ? 0 : Number(match[3]);
  const fraction = match[4] ?? "";
  let micros = fraction === "" ? 0 : Number(fraction.slice(0, 6).padEnd(6, "0"));
  if (fraction.length > 6) {
    const next = Number(fraction[6]);
    if (next > 5 || (next === 5 && (/[1-9]/u.test(fraction.slice(7)) || (micros & 1) === 1))) {
      micros++;
    }
  }
  const meridiem = match[5]?.toUpperCase();
  if (meridiem !== undefined) {
    if (hours < 1 || hours > 12) return undefined;
    hours = meridiem === "PM" ? (hours % 12) + 12 : hours % 12;
  }
  if (hours > 24 || minutes > 59 || seconds > 59) return undefined;
  const total = BigInt(hours * 3600 + minutes * 60 + seconds) * 1_000_000n + BigInt(micros);
  return total > MICROS_PER_DAY_BIG ? undefined : String(total);
};

/** INTERVAL equality compares spans with a month of 30 days and a day of 24 hours. */
const intervalIdentity: KeyIdentity = (value) => {
  if (typeof value !== "string") return undefined;
  try {
    const parsed = parseIntervalFields(value);
    if (parsed === "overflow") return undefined;
    const days = BigInt(parsed.months) * 30n + BigInt(parsed.days);
    return String(days * MICROS_PER_DAY_BIG + parsed.micros);
  } catch {
    return undefined;
  }
};

const timestampIdentity =
  (zoned: boolean): KeyIdentity =>
  (value) => {
    if (isDateValue(value)) {
      const exact = exactTimestamp(value);
      if (exact !== undefined) return String(exact.micros);
      return Number.isFinite(dateMilliseconds(value))
        ? String(timestampFromDate(value))
        : undefined;
    }
    if (typeof value !== "string") return undefined;
    try {
      return String(timestampTextMicros(value, zoned));
    } catch {
      return undefined;
    }
  };

/** A shallow copy that keeps holes, reading each index once and running no species constructor. */
function copyArray(source: readonly unknown[]): unknown[] {
  const length = source.length;
  const copy = new Array<unknown>(length);
  for (let i = 0; i < length; i++) if (i in source) copy[i] = source[i];
  return copy;
}

const hex = (bytes: Uint8Array): string => {
  let text = "";
  // eslint-disable-next-line @typescript-eslint/prefer-for-of -- Index loop avoids Symbol.iterator on Uint8Array.
  for (let i = 0; i < bytes.length; i++) text += (bytes[i] ?? 0).toString(16).padStart(2, "0");
  return text;
};

/** The identity a key column's values compare by under SQL `=`. */
function keyIdentity(column: AnyColumn | undefined): KeyIdentity {
  if (column === undefined) return () => undefined;
  if (column.type === "datetime") return timestampIdentity(column.withoutTimeZone !== true);
  switch (column.declaredTypeName) {
    case "bytea":
      return (value) => (isUint8ArrayBrand(value) ? hex(value) : undefined);
    case "bigint":
      return integerIdentity(64);
    case "smallint":
      return integerIdentity(16);
    case "real":
      return (value) => {
        const key = floatKey(value, true);
        return key === undefined ? undefined : floatIdentity(key);
      };
    case undefined:
      break;
  }
  switch (column.sqlDomain?.kind) {
    case "numeric":
      return numericIdentity;
    case "uuid":
      return (value) => {
        if (typeof value !== "string") return undefined;
        const text = value.trim();
        return UUID_TEXT.test(text) ? text.replace(/[{}-]/gu, "").toLowerCase() : undefined;
      };
    case "date":
      return (value) => {
        if (typeof value !== "string") return undefined;
        try {
          return String(parseDate(value));
        } catch {
          return undefined;
        }
      };
    case "time":
      return timeIdentity;
    case "interval":
      return intervalIdentity;
    case "json":
    case "jsonb":
    case "array":
      // No SQL `=` for these: the statement fails before any row changes.
      return () => undefined;
    case "enum":
      return (value) => (typeof value === "string" ? value : undefined);
    case undefined:
      break;
  }
  switch (column.type) {
    case "boolean":
      return (value) => (typeof value === "boolean" ? String(value) : undefined);
    case "number":
      return column.integer
        ? integerIdentity(32)
        : (value) => {
            const key = floatKey(value, false);
            return key === undefined ? undefined : floatIdentity(key);
          };
    case "string":
      // Text input takes a number, bigint or boolean as its text, as a client sends it.
      return (value) =>
        typeof value === "string" ||
        typeof value === "number" ||
        typeof value === "bigint" ||
        typeof value === "boolean"
          ? String(value)
          : undefined;
  }
}

/** A value no identity reads: distinct by type and text, so it can only match itself. */
const rawIdentity = (value: unknown): string =>
  isUint8ArrayBrand(value)
    ? `bytes:${hex(value)}`
    : isDateValue(value)
      ? `date:${String(dateMilliseconds(value))}`
      : `${typeof value}:${String(value)}`;

/**
 * A fully typed handle over one declared table: inserts require every non-nullable column without
 * a default, updates and deletes address rows by the table's key, and reads return the complete
 * inferred row shape (`column.datetime()` values as `Date`).
 *
 * ```ts
 * const people = typedTable(db, peopleTable);
 * await people.insert([{ id: 1, name: "Ada" }]);
 * const ada = await people.get(1);
 * ```
 */
export function typedTable<TTable extends AnyTable>(
  database: TypedTableExecutor,
  definition: TTable,
): TypedTable<TTable> {
  const columns = Object.entries(definition.columns);
  const columnNames = columns.map(([name]) => name);
  const datetimeColumns = new Set(
    columns.flatMap(([name, column]) => (column.type === "datetime" ? [name] : [])),
  );
  const generatedColumns = new Set(
    columns.flatMap(([name, column]) => (column.isGenerated ? [name] : [])),
  );
  const arrayColumns = columns.flatMap(([name, column]) =>
    column.sqlDomain?.kind === "array" ? [name] : [],
  );
  const declared = new Map<string, AnyColumn>(columns);
  const uniqueColumn = columns.find(([, column]) => column.isUnique)?.[0];
  const keyColumns: readonly string[] =
    definition.primaryKey.length > 0
      ? [...definition.primaryKey]
      : uniqueColumn === undefined
        ? []
        : [uniqueColumn];
  const keyIdentities = keyColumns.map((name) => keyIdentity(declared.get(name)));
  const table = quote(definition.name);
  const selectList = columnNames.map(quote).join(", ");

  const requireKey = (operation: string): readonly string[] => {
    if (keyColumns.length === 0) {
      throw new TypeError(`${operation} requires a table with a key: ${definition.name}`);
    }
    return keyColumns;
  };
  /**
   * A key's parts, read once and snapshotted. Every check and every predicate of one call uses
   * these captured parts, never the key object again: a getter on a composite key is read exactly
   * once, so it cannot pass the duplicate check with one value and bind another (Astra re-audit
   * #3), and a `Date` or byte part is a private copy that later caller code cannot change.
   */
  const keyParts = (key: unknown): readonly unknown[] => {
    if (keyColumns.length === 1) return [snapshotKeyPart(key)];
    if (typeof key !== "object" || key === null || isDateValue(key)) {
      throw new TypeError(`A composite key for ${definition.name} must be an object`);
    }
    return keyColumns.map((name) => snapshotKeyPart((key as Record<string, unknown>)[name]));
  };
  /**
   * A value as a parameter for `name`: a `Date` a read returned binds as its exact timestamp
   * text, a `Uint8Array` for bytea is copied out of caller mutation (and cross-realm normalized),
   * and an array must have the dimensions its declaration types. The array is checked and bound as
   * a copy, so a getter that runs later in the call cannot nest it after the check.
   */
  const bindValue = (name: string, value: unknown, context: string): Param => {
    const column = declared.get(name);
    if (column?.type === "datetime") return bindTimestamp(value) as Param;
    if (column?.declaredTypeName === "bytea" && ArrayBuffer.isView(value)) {
      refuseSharedView(value);
      if (isUint8ArrayBrand(value)) return copyUint8Array(value);
    }
    if (column?.sqlDomain?.kind === "array" && Array.isArray(value)) {
      const copy = copyArray(value as readonly unknown[]);
      validateArrayColumnValue(column, copy, context);
      return copy as Param;
    }
    return value as Param;
  };
  /** `"k1" = $n AND "k2" = $m`, pushing the key's captured parts onto `params`. */
  const keyPredicate = (parts: readonly unknown[], params: Param[]): string => {
    if (parts.some((part) => part === undefined || part === null)) {
      throw new TypeError(`A key of ${definition.name} is missing a value`);
    }
    return parts
      .map((part, index) => {
        const name = keyColumns[index] ?? "";
        params.push(bindValue(name, part, `${definition.name}.${name} key`));
        return `${quote(name)} = $${String(params.length)}`;
      })
      .join(" AND ");
  };
  /** The key's identity under SQL `=`: two keys that address one row have the same token. */
  const keyToken = (parts: readonly unknown[]): string =>
    JSON.stringify(
      parts.map((part, index) => {
        const identity = keyIdentities[index]?.(part);
        return identity === undefined ? ["raw", rawIdentity(part)] : ["sql", identity];
      }),
    );
  /**
   * Reads every key of an update or delete once and refuses two that address one row. Returns
   * the captured parts: the statement is built from exactly what was checked.
   */
  const resolveKeys = (
    input: readonly unknown[],
    operation: "update" | "delete",
  ): ReadonlyArray<readonly unknown[]> => {
    const keys = Array.from(input, keyParts);
    if (keys.length === 0) throw new TypeError(`An ${operation} needs at least one key`);
    const seen = new Map<string, number>();
    keys.forEach((parts, index) => {
      const token = keyToken(parts);
      const first = seen.get(token);
      if (first !== undefined) {
        throw new TypeError(
          `Duplicate key in ${operation}: keys[${String(first)}] and keys[${String(index)}] ` +
            `address the same row of ${definition.name}`,
        );
      }
      seen.set(token, index);
    });
    return keys;
  };
  const decodeRows = (result: Result): Array<InferRow<TTable>> => {
    const rows = result.rows() as Array<Record<string, unknown>>;
    if (datetimeColumns.size > 0 || arrayColumns.length > 0) {
      for (const row of rows) {
        for (const name of datetimeColumns) {
          const value = row[name];
          if (typeof value !== "string") continue;
          const date = decodeTimestamp(value);
          if (date !== undefined) row[name] = date;
        }
        for (const name of arrayColumns) {
          const column = declared.get(name);
          if (column !== undefined) {
            validateArrayColumnValue(column, row[name], `${definition.name}.${name} read`);
          }
        }
      }
    }
    return rows as Array<InferRow<TTable>>;
  };

  const insert = async (
    rows: ReadonlyArray<Readonly<Record<string, unknown>>>,
    conflict: "fail" | "ignore" | "replace",
    options: CallOptions | undefined,
  ): Promise<Result> => {
    if (rows.length === 0) throw new TypeError("An insert needs at least one row");
    // Keep extra runtime keys in the column list: TypeScript excludes them, but a cast or a
    // JavaScript caller must get the engine's "column does not exist" error, not silent loss.
    const names = new Set(columnNames.filter((name) => !generatedColumns.has(name)));
    for (const row of rows) for (const name of Object.keys(row)) names.add(name);
    const insertColumns = [...names];
    const params: Param[] = [];
    const values = rows
      .map((row, index) => {
        const slots = insertColumns.map((name) => {
          const value = row[name];
          if (!Object.hasOwn(row, name) || value === undefined) return "DEFAULT";
          params.push(
            bindValue(name, value, `${definition.name}.${name} in rows[${String(index)}]`),
          );
          return `$${String(params.length)}`;
        });
        return `(${slots.join(", ")})`;
      })
      .join(", ");
    let sql = `INSERT INTO ${table} (${insertColumns.map(quote).join(", ")}) VALUES ${values}`;
    if (conflict !== "fail") {
      const target = `(${requireKey(conflict === "replace" ? "upsert" : "ignoreConflicts")
        .map(quote)
        .join(", ")})`;
      const assignments =
        conflict === "replace"
          ? insertColumns
              .filter((name) => !keyColumns.includes(name) && !generatedColumns.has(name))
              .map((name) => `${quote(name)} = EXCLUDED.${quote(name)}`)
          : [];
      sql +=
        assignments.length === 0
          ? ` ON CONFLICT ${target} DO NOTHING`
          : ` ON CONFLICT ${target} DO UPDATE SET ${assignments.join(", ")}`;
    }
    return database.execute(sql, params, callOptions(options));
  };

  return {
    definition,
    insert: (rows, options) =>
      insert(rows, options?.ignoreConflicts === true ? "ignore" : "fail", options),
    upsert: (rows, options) => insert(rows, "replace", options),
    update: async (input, options) => {
      requireKey("update");
      const keys = resolveKeys(input.keys, "update");
      const params: Param[] = [];
      const assignments: string[] = [];
      for (const [name, raw] of Object.entries(input.changes)) {
        if (raw === undefined) continue;
        // Each change value is read once, like each key part.
        const values: readonly unknown[] = Array.isArray(raw) ? Array.from(raw) : [];
        if (!Array.isArray(raw) || values.length !== keys.length) {
          throw new TypeError(
            `Update column ${name} has ${String(values.length)} values for ${String(keys.length)} keys`,
          );
        }
        const branches: string[] = [];
        values.forEach((value, index) => {
          if (value === undefined) return;
          const predicate = keyPredicate(keys[index] ?? [], params);
          params.push(bindValue(name, value, `${definition.name}.${name} change ${String(index)}`));
          branches.push(`WHEN ${predicate} THEN $${String(params.length)}`);
        });
        if (branches.length > 0) {
          assignments.push(`${quote(name)} = CASE ${branches.join(" ")} ELSE ${quote(name)} END`);
        }
      }
      if (assignments.length === 0) throw new TypeError("An update needs at least one change");
      const where = keys.map((parts) => `(${keyPredicate(parts, params)})`).join(" OR ");
      return database.execute(
        `UPDATE ${table} SET ${assignments.join(", ")} WHERE ${where}`,
        params,
        callOptions(options),
      );
    },
    delete: async (input, options) => {
      requireKey("delete");
      const keys = resolveKeys(input.keys, "delete");
      const params: Param[] = [];
      const where = keys.map((parts) => `(${keyPredicate(parts, params)})`).join(" OR ");
      return database.execute(`DELETE FROM ${table} WHERE ${where}`, params, callOptions(options));
    },
    get: async (key, options) => {
      requireKey("get");
      const params: Param[] = [];
      const where = keyPredicate(keyParts(key), params);
      const result = await database.query(
        `SELECT ${selectList} FROM ${table} WHERE ${where} LIMIT 1`,
        params,
        callOptions(options),
      );
      return decodeRows(result)[0];
    },
    all: async (options = {}) => {
      // Each option is read once: `limit` is validated and then written into the SQL text, so a
      // getter must not pass the check with one value and be interpolated with another.
      const { where: filters, orderBy, limit } = options;
      const params: Param[] = [];
      const conditions = Object.entries(filters ?? {}).flatMap(([name, value]) => {
        if (value === undefined) return [];
        if (value === null) return [`${quote(name)} IS NULL`];
        const domain = declared.get(name)?.sqlDomain?.kind;
        if (domain === "json" || domain === "jsonb" || domain === "array") {
          throw new TypeError(
            `A where filter on ${domain} column ${definition.name}.${name} takes only null ` +
              `(IS NULL): SQL has no equality for ${domain} values here`,
          );
        }
        params.push(bindValue(name, value, `${definition.name}.${name} filter`));
        return [`${quote(name)} = $${String(params.length)}`];
      });
      const order = (orderBy ?? keyColumns).map((term) => {
        if (typeof term === "string") return `${quote(term)} ASC`;
        const [column, direction] = term;
        return `${quote(column)} ${direction === "desc" ? "DESC" : "ASC"}`;
      });
      if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 0)) {
        throw new RangeError("limit must be a non-negative safe integer");
      }
      const sql =
        `SELECT ${selectList} FROM ${table}` +
        (conditions.length === 0 ? "" : ` WHERE ${conditions.join(" AND ")}`) +
        (order.length === 0 ? "" : ` ORDER BY ${order.join(", ")}`) +
        (limit === undefined ? "" : ` LIMIT ${String(limit)}`);
      return decodeRows(await database.query(sql, params, callOptions(options)));
    },
  };
}
