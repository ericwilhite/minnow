/**
 * The `input` relation (ir.ts): the rows of a client batch write (`insert`, `upsert`), read from
 * `ExecuteRequest.input` instead of storage. Each column converts to its table column's type by
 * the parameter binder's rules (exec/parameters.ts), the same conversion a parameterized INSERT
 * applies to `$n` in that column, so a batch accepts and refuses exactly what INSERT does: the
 * types it binds, the values it reads, and the SQLSTATE of each refusal. Everything after the
 * conversion (defaults, generated columns, CHECK, NOT NULL, keys, triggers, foreign keys) is the
 * INSERT plan itself (lower/modify.ts `lowerBatchWrite`).
 *
 * Batches hold at most `BATCH_ROWS` rows and about `BATCH_TARGET_BYTES` (one larger row alone).
 * Every buffer is charged to the operator's grant before it exists and freed when the next batch
 * is requested; an allocation the grant refuses waits for a progress loan (governor rule 5).
 * A source restarts at row 0 whenever it is instantiated, so a re-run input reads the same rows.
 */
import type { Rel } from "../ir/ir.js";
import type { Grant, Loan } from "../memory/governor.js";
import { bigintBytes, MemoryAdmissionError } from "../memory/governor.js";
import type { ByteCharge } from "../vector/varlen.js";
import { utf8Length, encodeUtf8Into } from "../utf8.js";
import { INT64_MAX, INT64_MIN, type PhysicalType } from "../types.js";
import { numericFits } from "../vector/array-value.js";
import {
  BATCH_ROWS,
  BATCH_TARGET_BYTES,
  dataBytes,
  type Batch,
  type FlatVector,
  type Int64Values,
} from "../vector/vector.js";
import { ColumnStore } from "./column-store.js";
import { ParameterBindError } from "./errors.js";
import type { ParameterValue } from "./executor.js";
import {
  PARAMETER_SIZING_BYTES,
  bindParameter,
  checkParameterType,
  integerParameter,
} from "./parameters.js";
import type { BatchSource, Operator } from "./pipeline.js";
import { YIELD_INTERVAL_MS, drive } from "./pipeline.js";
import type { QueryRuntime } from "./run.js";
import { Slice, runSliced, type SlicedJob } from "./slices.js";
import type { MaybePromise } from "../access/key-index.js";

/**
 * One client column, `rows` slots (owner/frame.ts `WireInputColumn`). Typed arrays carry a
 * validity bitmap (bit `i % 32` of word `i >>> 5`, set = valid) or null for no nulls.
 */
export type InputColumn =
  | { readonly kind: "bool"; readonly values: Uint8Array; readonly validity: Uint32Array | null }
  | { readonly kind: "i32"; readonly values: Int32Array; readonly validity: Uint32Array | null }
  | { readonly kind: "f64"; readonly values: Float64Array; readonly validity: Uint32Array | null }
  | { readonly kind: "i64"; readonly values: BigInt64Array; readonly validity: Uint32Array | null }
  | {
      readonly kind: "utf8";
      readonly bytes: Uint8Array;
      readonly offsets: Int32Array;
      readonly validity: Uint32Array | null;
    }
  | { readonly kind: "values"; readonly values: readonly ParameterValue[] };

/** The rows an `input` relation reads: `columns` parallel to the relation's output. */
export interface InputRows {
  readonly rows: number;
  readonly columns: readonly InputColumn[];
}

/** Throws `TypeError` unless every column has `rows` slots (a protocol error, not a SQL one). */
export function checkInputRows(input: InputRows, width: number): void {
  if (!Number.isSafeInteger(input.rows) || input.rows < 0)
    throw new TypeError("Batch row count must be a non-negative integer");
  if (input.columns.length !== width)
    throw new TypeError("Batch columns do not match the named columns");
  for (const column of input.columns) {
    checkShape(column);
    const length =
      column.kind === "utf8"
        ? column.offsets.length - 1
        : column.kind === "values"
          ? column.values.length
          : column.values.length;
    if (length !== input.rows) throw new TypeError("Input columns have different lengths");
    if (
      column.kind !== "values" &&
      column.validity !== null &&
      column.validity.length < Math.ceil(input.rows / 32)
    )
      throw new TypeError("Input validity is too short");
    if (column.kind === "utf8") checkText(column, input.rows);
  }
}

const ARRAYS = {
  bool: Uint8Array,
  i32: Int32Array,
  f64: Float64Array,
  i64: BigInt64Array,
} as const;

/** An array the owner owns: not one in shared memory, which another thread could change. */
const owned = (view: ArrayBufferView): boolean => view.buffer instanceof ArrayBuffer;

/**
 * Throws `TypeError` unless `column` is a shape the client encodes (owner/client-input.ts): a
 * raw client's wire request could carry any array, and the owner reads it without copying.
 */
function checkShape(column: InputColumn): void {
  if (column.kind === "values") {
    if (!Array.isArray(column.values)) throw new TypeError("Input values must be an array");
    return;
  }
  const typed =
    column.kind === "utf8"
      ? column.bytes instanceof Uint8Array &&
        column.offsets instanceof Int32Array &&
        owned(column.bytes) &&
        owned(column.offsets)
      : Object.hasOwn(ARRAYS, column.kind) &&
        column.values instanceof ARRAYS[column.kind] &&
        owned(column.values);
  if (
    !typed ||
    (column.validity !== null &&
      !(column.validity instanceof Uint32Array && owned(column.validity)))
  )
    throw new TypeError("Input column is malformed");
}

/** Throws `TypeError` unless `column`'s offsets ascend within its bytes. */
function checkText(column: Extract<InputColumn, { kind: "utf8" }>, rows: number): void {
  const { bytes, offsets } = column;
  if ((offsets[0] ?? 0) < 0 || (offsets[rows] ?? 0) > bytes.length)
    throw new TypeError("Input text offsets are out of range");
  for (let r = 0; r < rows; r++)
    if ((offsets[r + 1] ?? 0) < (offsets[r] ?? 0))
      throw new TypeError("Input text offsets do not ascend");
}

// A leading U+FEFF is a character of the value, as in a string parameter: never a byte order mark.
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/** Row `r` of `column` as the value a parameter would carry. */
function valueAt(column: InputColumn, r: number): ParameterValue | undefined {
  if (column.kind === "values") return column.values[r];
  if (column.validity !== null && ((column.validity[r >>> 5] ?? 0) & (1 << (r & 31))) === 0)
    return null;
  switch (column.kind) {
    case "bool":
      return column.values[r] !== 0;
    case "i32":
    case "f64":
      return column.values[r];
    case "i64":
      return column.values[r];
    case "utf8":
      return decoder.decode(
        column.bytes.subarray(column.offsets[r] ?? 0, column.offsets[r + 1] ?? 0),
      );
  }
}

type Conversion = "bool" | "integer" | "float64" | "text" | "bound";

function conversionOf(type: PhysicalType): Conversion {
  switch (type.kind) {
    case "bool":
      return "bool";
    case "int32":
    case "int64":
      return "integer";
    case "float64":
      return "float64";
    case "text":
      return "text";
    default:
      // Every other bindable type converts value by value through the binder itself.
      return "bound";
  }
}

/** Bytes one row of `type` adds to a batch, beyond varlen payload. */
function slotBytes(type: PhysicalType): number {
  switch (conversionOf(type)) {
    case "bool":
      return 1;
    case "integer":
      return type.kind === "int32" ? 4 : 8;
    case "float64":
      return 8;
    case "text":
      return 4;
    case "bound":
      // A ColumnStore slot: decimal coefficients and scale, int64 lanes, varlen offsets.
      return 16;
  }
}

/** Payload bytes row `r` may add to a batch (exact for strings; an upper bound otherwise). */
function payloadBytes(value: ParameterValue | undefined): number {
  if (typeof value === "string") return utf8Length(value);
  if (value instanceof Uint8Array) return value.byteLength;
  // Its decimal text (a text column's value): at most 1.21 decimal digits per hex digit.
  if (typeof value === "bigint") return 18 + Math.ceil(value.toString(16).length * 1.21);
  // A number's or boolean's text: at most 24 characters.
  if (typeof value === "number" || typeof value === "boolean") return 32;
  return 0;
}

/**
 * Bytes a text column built from `value` needs beyond the slot `valueSize` gives it: a bigint's
 * text can be far longer than its 512-byte slot, so the workspace room alone does not hold it.
 */
function textExcess(type: PhysicalType, value: ParameterValue | undefined): number {
  return type.kind === "text" && typeof value === "bigint"
    ? Math.max(0, payloadBytes(value) + 16 - SLOT_BYTES)
    : 0;
}

/** Bytes one row adds to a batch beyond its payload (`#batchFrom`). */
const fixedRowBytes = (types: readonly PhysicalType[]): number =>
  types.reduce((sum, type) => sum + slotBytes(type) + ROW_VALIDITY, 0);

/** Whether a column of `type` carries payload bytes in a batch (text and binder-converted). */
function carriesPayload(type: PhysicalType): boolean {
  const conversion = conversionOf(type);
  return conversion === "text" || conversion === "bound";
}

/** The binder's refusal, named by input column and row rather than `$n`. */
function refusal(
  error: ParameterBindError,
  name: string,
  column: number,
  row: number,
): ParameterBindError;
function refusal(error: unknown, name: string, column: number, row: number): unknown;
function refusal(error: unknown, name: string, column: number, row: number): unknown {
  if (!(error instanceof ParameterBindError)) return error;
  const detail = error.message.replace(/^\$\d+: /u, "");
  return new ParameterBindError(
    `column "${name}", row ${String(row + 1)}: ${detail}`,
    column,
    error.sqlState as "22023" | "22003" | "22P02" | "22021",
  );
}

/** PostgreSQL checks a parameter's encoding before its type reads it (22021). */
function encodingRefusal(name: string, c: number, r: number, zero = true): ParameterBindError {
  return refusal(
    new ParameterBindError(
      `invalid byte sequence for encoding "UTF8"${zero ? ": 0x00" : ""}`,
      c,
      "22021",
    ),
    name,
    c,
    r,
  );
}

/** What the binder's sizing answers for a missing value (22023), named by column and row. */
function missingRefusal(name: string, c: number, r: number): ParameterBindError {
  return refusal(
    new ParameterBindError(`$${String(c + 1)}: undefined is not a parameter value`, c),
    name,
    c,
    r,
  );
}

/** Values a column of `type` takes without the binder: the binder would convert them unchanged. */
function plainValue(type: PhysicalType, value: ParameterValue): boolean {
  switch (type.kind) {
    case "bool":
      return typeof value === "boolean";
    case "float64":
      return typeof value === "number";
    case "text":
      return typeof value === "string";
    case "int32": {
      const [min, max] = type.bits === 16 ? [-32768, 32767] : [-2147483648, 2147483647];
      return typeof value === "number" && Number.isInteger(value) && value >= min && value <= max;
    }
    case "int64":
      return typeof value === "number" && Number.isSafeInteger(value);
    default:
      return false;
  }
}

/**
 * The first value of rows `[start, end)` a parameterized INSERT of them refuses while it converts
 * them, named by column and row, or null. Every value is present and encoded by then
 * (`sizeInput`); the binder converts in slot order, row by row. `charge` funds the binder's bytes
 * for one value at a time and refuses with the governor's 53200, as SQL's reservation would.
 */
export function inputRefusal(
  input: InputRows,
  types: readonly PhysicalType[],
  names: readonly string[],
  charge: ByteCharge,
  start = 0,
  end = input.rows,
  signal?: AbortSignal,
): MaybePromise<ParameterBindError | null> {
  const slice = new Slice(YIELD_INTERVAL_MS);
  function* scan(): SlicedJob<ParameterBindError | null> {
    for (let r = start; r < end; r++) {
      for (let c = 0; c < types.length; c++) {
        const column = input.columns[c],
          type = types[c];
        if (column === undefined || type === undefined) continue;
        const value = valueAt(column, r) ?? null;
        if (value === null || plainValue(type, value)) continue;
        const scratchCharge = scratch(charge);
        try {
          bindParameter(type, value, c, scratchCharge);
        } catch (refused) {
          if (refused instanceof ParameterBindError) return refusal(refused, names[c] ?? "", c, r);
          throw refused;
        } finally {
          scratchCharge.release();
        }
      }
      if ((r & 63) === 63 && slice.due()) yield;
    }
    return null;
  }
  return runSliced(scan(), slice, () => signal?.throwIfAborted());
}

// ------------------------------------------------------------------------------------------------
// Sizing: what a parameterized INSERT of each row would reserve for its parameters

/** exec/parameters.ts `SLOT_BYTES`: one parameter slot's bound (vector wrappers, cast buffers). */
const SLOT_BYTES = 512;

interface ValueSize {
  readonly bytes: number;
  readonly scratch: number;
  /** The value's sizing probes NUMERIC with `PARAMETER_SIZING_BYTES` of scratch. */
  readonly probes: boolean;
}
const sized = (bytes: number): ValueSize => ({ bytes, scratch: 0, probes: false });

/**
 * exec/parameters.ts `numericBytes`, mirrored. A null `probe` bounds a NUMERIC bigint beyond int64
 * from above (`PARAMETER_SIZING_BYTES` more) instead of probing it.
 */
function numericSize(
  type: PhysicalType,
  value: ParameterValue,
  probe: ByteCharge | null,
): ValueSize {
  const scale = type.kind === "decimal" ? Math.abs(type.scale ?? 0) : 0;
  if (typeof value === "bigint") {
    if (value >= INT64_MIN && value <= INT64_MAX) return sized(SLOT_BYTES + 8 * 24 + 8 * scale);
    if (probe === null)
      return {
        bytes: SLOT_BYTES + PARAMETER_SIZING_BYTES + 8 * scale,
        scratch: 0,
        probes: true,
      };
    if (!probe.allocate(PARAMETER_SIZING_BYTES))
      throw new MemoryAdmissionError("parameter sizing", PARAMETER_SIZING_BYTES, 0);
    try {
      return {
        bytes: numericFits(value, 0)
          ? SLOT_BYTES + 8 * bigintBytes(value) + 8 * scale
          : SLOT_BYTES + PARAMETER_SIZING_BYTES,
        scratch: 0,
        probes: true,
      };
    } finally {
      probe.free(PARAMETER_SIZING_BYTES);
    }
  }
  if (typeof value !== "string") return sized(SLOT_BYTES + 1024 + 8 * scale);
  const at = Math.max(value.lastIndexOf("e"), value.lastIndexOf("E"));
  let exponent = 0,
    sign = 1,
    i = at + 1;
  if (at >= 0) {
    if (value.charCodeAt(i) === 45) {
      sign = -1;
      i++;
    } else if (value.charCodeAt(i) === 43) i++;
    if (value.length - i > 6) exponent = 131073;
    for (; i < value.length && exponent < 131073; i++) {
      if (value.charCodeAt(i) === 95) continue;
      const digit = value.charCodeAt(i) - 48;
      if (digit < 0 || digit > 9) break;
      exponent = Math.min(131073, exponent * 10 + digit);
    }
  }
  return sized(SLOT_BYTES + 16 * value.length + 8 * (Math.max(0, sign * exponent) + scale));
}

/** exec/parameters.ts `sizeOf`, mirrored: the bytes and scratch the binder charges for a value. */
function valueSize(type: PhysicalType, value: ParameterValue, probe: ByteCharge | null): ValueSize {
  if (value === null) return sized(SLOT_BYTES + dataBytes(type, 1) + 4);
  if (type.kind === "decimal") return numericSize(type, value, probe);
  if (type.kind === "bytes" && value instanceof Uint8Array)
    return sized(SLOT_BYTES + value.byteLength);
  if ((type.kind !== "text" && type.kind !== "enum") || typeof value !== "string")
    return sized(SLOT_BYTES + (typeof value === "string" ? 8 * value.length : 0));
  return textSize(utf8Length(value), value.length);
}

const textSize = (utf8: number, units: number): ValueSize => ({
  bytes: SLOT_BYTES + utf8,
  scratch: 2 * Math.min(units, 8192) + 24,
  probes: false,
});

/** Validate one slot and count its UTF-16 units without decoding or looking into the next slot. */
function utf16Units(bytes: Uint8Array): number | "zero" | "malformed" {
  let units = 0;
  for (let i = 0; i < bytes.length;) {
    const lead = bytes[i++] ?? 0;
    if (lead === 0) return "zero";
    if (lead < 0x80) {
      units++;
      continue;
    }
    const tail = lead < 0xe0 ? 1 : lead < 0xf0 ? 2 : 3;
    if (lead < 0xc2 || lead > 0xf4 || i + tail > bytes.length) return "malformed";
    const second = bytes[i++] ?? 0;
    // Exclude overlong forms, surrogate code points and values past U+10FFFF.
    const min = lead === 0xe0 ? 0xa0 : lead === 0xf0 ? 0x90 : 0x80;
    const max = lead === 0xed ? 0x9f : lead === 0xf4 ? 0x8f : 0xbf;
    if (second < min || second > max) return "malformed";
    for (let j = 1; j < tail; j++) {
      if (((bytes[i++] ?? 0) & 0xc0) !== 0x80) return "malformed";
    }
    units += tail === 3 ? 2 : 1;
  }
  return units;
}

/** The largest row of an input as a parameterized INSERT of that row alone would bind it. */
export interface InputSize {
  /** Its parameter bytes: every slot plus the shared scratch (exec/parameters.ts `bytes`). */
  readonly bytes: number;
  /** Its slots alone (`logicalBytes`). */
  readonly logicalBytes: number;
  /** Its largest slot (`largestSlot`). */
  readonly largestSlot: number;
  /** The largest row's estimated bytes in a batch of its own (`#batchFrom`), and at least its
   * parameter bytes plus the text its slots do not hold (`textExcess`). */
  readonly buildBytes: number;
}

/** Whether sizing `input` probes a NUMERIC bigint (exec/parameters.ts `needsParameterSizing`). */
export function inputNeedsSizing(input: InputRows, types: readonly PhysicalType[]): boolean {
  return types.some((type, c) => {
    const column = input.columns[c];
    return (
      type.kind === "decimal" &&
      column?.kind === "values" &&
      column.values.some(
        (value) => typeof value === "bigint" && (value < INT64_MIN || value > INT64_MAX),
      )
    );
  });
}

/**
 * Sizes every row as exec/parameters.ts `prepareParameters` sizes a parameterized INSERT of that
 * row, row by row in slot order, before anything converts or runs: a missing value (22023), then
 * invalid text encoding (22021), then the cap (53200) refuse in that order. Returns the largest
 * row's sizes, which the execution reserves as SQL reserves that row's parameters. Yields between
 * slices and stops when `signal` aborts. `probe` funds a NUMERIC bigint's probe, null bounds it.
 */
export function sizeInput(
  input: InputRows,
  types: readonly PhysicalType[],
  names: readonly string[],
  capacity: number,
  probe: ByteCharge | null,
  signal?: AbortSignal,
): MaybePromise<InputSize> {
  const slice = new Slice(YIELD_INTERVAL_MS);
  const width = types.length;
  // Fixed-width typed columns size the same for every valid value and every null.
  const typed = input.columns.map((column, c) => {
    const type = types[c];
    if (type === undefined || column.kind === "values" || column.kind === "utf8") return null;
    const sample: ParameterValue = column.kind === "bool" ? true : column.kind === "i64" ? 0n : 0;
    return { valid: valueSize(type, sample, null), absent: valueSize(type, null, null) };
  });
  const fixedRow = fixedRowBytes(types);
  const payload = types.map(carriesPayload);
  function* rows(): SlicedJob<InputSize> {
    let largestRow = 0,
      largestLogical = 0,
      largestSlot = 0,
      largestBuild = 0,
      largestExcess = 0,
      steps = 0;
    for (let r = 0; r < input.rows; r++) {
      let bytes = 0,
        shared = 0,
        peak = 0,
        excess = 0,
        build = fixedRow;
      for (let c = 0; c < width; c++) {
        const column = input.columns[c],
          type = types[c];
        if (column === undefined || type === undefined) continue;
        const raw =
          column.kind === "utf8" &&
          (column.validity === null || ((column.validity[r >>> 5] ?? 0) & (1 << (r & 31))) !== 0)
            ? column.bytes.subarray(column.offsets[r] ?? 0, column.offsets[r + 1] ?? 0)
            : null;
        const units = raw === null ? 0 : utf16Units(raw);
        if (typeof units !== "number")
          throw encodingRefusal(names[c] ?? "", c, r, units === "zero");
        let size: ValueSize;
        const fixed = typed[c];
        if (fixed !== null && fixed !== undefined) {
          const absent =
            column.kind !== "values" &&
            column.kind !== "utf8" &&
            column.validity !== null &&
            ((column.validity[r >>> 5] ?? 0) & (1 << (r & 31))) === 0;
          size = absent ? fixed.absent : fixed.valid;
          if (payload[c] === true && !absent) build += payloadBytes(valueAt(column, r));
        } else if (raw !== null && (type.kind === "text" || type.kind === "enum")) {
          if (bytes + units > capacity)
            throw new MemoryAdmissionError("parameters", bytes + units, capacity);
          size = textSize(raw.length, units);
          build += raw.length;
        } else {
          const value = valueAt(column, r);
          if (value === undefined) throw missingRefusal(names[c] ?? "", c, r);
          if (typeof value === "string" && value.includes("\0"))
            throw encodingRefusal(names[c] ?? "", c, r);
          const length =
            typeof value === "string"
              ? value.length
              : value instanceof Uint8Array
                ? value.byteLength
                : 0;
          if (bytes + length > capacity)
            throw new MemoryAdmissionError("parameters", bytes + length, capacity);
          size = valueSize(type, value, probe);
          excess += textExcess(type, value);
          // A null slot carries nothing, whatever bytes a raw client put between its offsets.
          if (payload[c] === true)
            build +=
              column.kind === "utf8" && value !== null
                ? (column.offsets[r + 1] ?? 0) - (column.offsets[r] ?? 0)
                : payloadBytes(value);
        }
        // Binding this row alone probes a NUMERIC bigint after the slots before it.
        if (size.probes) peak = Math.max(peak, bytes + PARAMETER_SIZING_BYTES);
        largestSlot = Math.max(largestSlot, size.bytes);
        bytes += size.bytes;
        shared = Math.max(shared, size.scratch);
        if (bytes + shared > capacity)
          throw new MemoryAdmissionError("parameters", bytes + shared, capacity);
        if (!Number.isSafeInteger(bytes + shared))
          throw new MemoryAdmissionError("parameters", bytes + shared, 0);
        if ((++steps & 255) === 0 && slice.due()) yield;
      }
      largestRow = Math.max(largestRow, bytes + shared, peak);
      largestLogical = Math.max(largestLogical, bytes);
      largestBuild = Math.max(largestBuild, Math.ceil(build));
      largestExcess = Math.max(largestExcess, Math.ceil(excess));
    }
    return {
      bytes: largestRow,
      logicalBytes: largestLogical,
      largestSlot,
      // A lone row's loan also funds text its slots do not hold (`textExcess`).
      buildBytes: Math.max(largestBuild, largestRow + largestExcess),
    };
  }
  signal?.throwIfAborted();
  return runSliced(rows(), slice, () => signal?.throwIfAborted());
}

/** The `input` relation a batch write's plan reads, down its chain of single inputs. */
export function inputRelation(rel: Rel): Extract<Rel, { op: "input" }> | null {
  if (rel.op === "input") return rel;
  return "input" in rel && typeof rel.input === "object" ? inputRelation(rel.input) : null;
}

/** Inputs whose rows began to run: admitted, bound and converting (`inputStarted`). */
const started = new WeakSet<InputRows>();

/**
 * Whether an execution began running `input`'s rows. A failure before then (planning, a session
 * guard, a read-only refusal, sizing or admission) comes before any value converts, in INSERT as
 * here; only a failure after it can hide a value INSERT would have refused first.
 */
export function inputStarted(input: InputRows): boolean {
  return started.has(input);
}

const ROW_VALIDITY = 1 / 8;
/**
 * What a one-row batch's loan asks beyond the part of the row the workspace cannot hold:
 * validity words, offsets and a store chunk. The execution funds the input's progress lane for
 * the largest row's excess over its parameter bytes plus this (exec/run.ts `#reserveBound`).
 */
export const INPUT_LOAN_SLACK = 64 * 1024;
/** Rows the operator's minimum funds: a larger batch grows the grant (`#produce`). */
const MINIMUM_ROWS = 32;

/**
 * The `input` operator: its prepare-time admission and its runtime source. `fixed` registers the
 * admission; `instantiate` admits it and builds the source; `counted` records its rows.
 */
export function inputRecipe(
  rel: Extract<Rel, { op: "input" }>,
  fixed: (rel: Rel, minimum: number) => void,
  instantiate: <T>(
    runtime: QueryRuntime,
    rel: Rel,
    input: readonly PhysicalType[],
    minimum: number,
    capacity: number,
    setup: (context: unknown, grant: Grant) => T,
    use: (value: T) => MaybePromise<void>,
  ) => MaybePromise<void>,
  counted: (runtime: QueryRuntime, rel: Rel, sink: Operator) => Operator,
): (
  runtime: QueryRuntime,
  sink: Operator,
  stops: ReadonlyArray<() => boolean>,
) => MaybePromise<void> {
  const types = rel.output.map((column) => column.type);
  // A column whose type no parameter can take (VARCHAR(n), CHAR(n), TIME, JSON, …) refuses the
  // batch as preparing the parameterized INSERT refuses (exec/create.ts), before any value.
  for (const type of types) checkParameterType(type);
  // One small batch's fixed lanes, offsets and validity words, so a wide table needs no more than
  // a parameterized INSERT of one row does. A larger batch grows the grant, a refused one is
  // halved, and a row that still does not fit takes a progress loan, which the execution funds
  // for the largest row (exec/run.ts `#reserveBound`).
  const rowBytes = types.reduce((sum, type) => sum + slotBytes(type) + ROW_VALIDITY, 0);
  const minimum = Math.ceil(MINIMUM_ROWS * rowBytes + 8 * types.length);
  fixed(rel, minimum);
  return (runtime, downstream, stops) =>
    instantiate(
      runtime,
      rel,
      [],
      minimum,
      BATCH_ROWS,
      (_context, grant) => grant,
      (grant) => {
        const input = runtime.request.input;
        if (input === undefined) throw new TypeError("An input relation needs the request's rows");
        checkInputRows(input, types.length);
        started.add(input);
        const workspace = runtime.inputWorkspace;
        if (workspace === null) throw new TypeError("An input relation needs its reserved row");
        const source = new InputSource(
          input,
          types,
          rel.output.map((column) => column.name),
          grant,
          workspace,
          runtime.signal,
          () => stops.some((stop) => stop()),
        );
        runtime.onAbort(() => source.abort());
        runtime.dispose(() => source.close());
        runtime.pipeline();
        return drive(source, counted(runtime, rel, downstream), runtime.signal);
      },
    );
}

/** A batch allocation the grant refused: the batch is rebuilt under a progress loan. */
class Refused {
  readonly refused = true;
}
const REFUSED = new Refused();

class InputSource implements BatchSource {
  #at = 0;
  /** Rows the next batch may take: halved when the grant refuses one, doubled after each. */
  #limit = BATCH_ROWS;
  #charged = 0;
  /** Bytes of a one-row batch held in the workspace, the room SQL holds that row's values in. */
  #inWorkspace = 0;
  /** A one-row batch may fall back to the workspace (`#charge`). */
  #single = false;
  /** Batches grow again only until the grant first refuses one. */
  #grows = true;
  #loan: Loan | null = null;
  #stores: ColumnStore[] = [];
  #closed = false;

  constructor(
    readonly input: InputRows,
    readonly types: readonly PhysicalType[],
    readonly names: readonly string[],
    readonly grant: Grant,
    /** The execution's room for one input row's parameters: each value converts in it. */
    readonly workspace: Grant,
    readonly signal: AbortSignal,
    readonly stopped: () => boolean,
  ) {}

  next(): MaybePromise<{ batch: Batch } | null> {
    this.#release();
    if (this.#closed || this.#at >= this.input.rows || this.stopped()) return null;
    return this.#produce();
  }

  /** The next batch: as many rows as the grant takes, down to one row under a progress loan. */
  #produce(): MaybePromise<{ batch: Batch } | null> {
    const start = this.#at;
    for (;;) {
      const { rows, bytes } = this.#batchFrom(start, this.#limit);
      this.#single = rows === 1;
      const batch = this.#build(start, rows);
      if (!(batch instanceof Refused)) {
        if (this.#grows) this.#limit = Math.min(BATCH_ROWS, this.#limit * 2);
        return batch;
      }
      this.#release();
      this.#grows = false;
      if (rows > 1) {
        this.#limit = Math.max(1, rows >>> 1);
        continue;
      }
      // One row neither the grant nor the workspace can hold: one progress loan for the rest
      // (governor rule 5). The execution funds the lane for the largest row (exec/run.ts); a
      // larger loan is refused with the governor's own error.
      let excess = 0;
      for (let c = 0; c < this.types.length; c++) {
        const type = this.types[c],
          column = this.input.columns[c];
        if (type !== undefined && column !== undefined)
          excess += textExcess(type, valueAt(column, start));
      }
      const want = Math.max(0, bytes - this.#workspaceRoom(), Math.ceil(excess)) + INPUT_LOAN_SLACK;
      return this.grant.borrow(want, this.signal).then((loan) => {
        if (this.#closed) {
          // Cancelled or closed while the loan was granted: it returns at once.
          loan.repay();
          this.signal.throwIfAborted();
          return null;
        }
        this.#loan = loan;
        const retried = this.#build(start, rows);
        if (retried instanceof Refused)
          throw new MemoryAdmissionError("batch input row", want, loan.bytes);
        return retried;
      });
    }
  }

  abort(): void {
    this.close();
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#release();
  }

  #build(start: number, rows: number): { batch: Batch } | Refused {
    const columns: FlatVector[] = [];
    for (let c = 0; c < this.types.length; c++) {
      const built = this.#column(c, start, rows);
      if (built instanceof Refused) return REFUSED;
      columns.push(built);
    }
    this.#at = start + rows;
    return { batch: { length: rows, columns, selection: null } };
  }

  #encoding(c: number, r: number): ParameterBindError {
    return encodingRefusal(this.names[c] ?? "", c, r);
  }

  /** Rows of the batch starting at `start` (up to `limit` and the byte target), and its bytes. */
  #batchFrom(start: number, limit: number): { rows: number; bytes: number } {
    const end = Math.min(this.input.rows, start + limit);
    const fixed = fixedRowBytes(this.types);
    const payload = this.input.columns.map((column, c) =>
      carriesPayload(this.types[c] ?? { kind: "text" }) ? column : null,
    );
    if (payload.every((column) => column === null))
      return { rows: end - start, bytes: Math.ceil((end - start) * fixed) };
    let bytes = 0;
    for (let r = start; r < end; r++) {
      let row = fixed;
      for (const column of payload) if (column !== null) row += payloadBytes(valueAt(column, r));
      if (r > start && bytes + row > BATCH_TARGET_BYTES) return { rows: r - start, bytes };
      bytes += row;
    }
    return { rows: end - start, bytes: Math.ceil(bytes) };
  }

  #charge(bytes: number): boolean {
    if (this.grant.allocate(bytes)) {
      this.#charged += bytes;
      return true;
    }
    // A row on its own: what SQL holds as that row's bound parameters, held in their room.
    if (!this.#single || !this.workspace.allocate(bytes)) return false;
    this.#inWorkspace += bytes;
    return true;
  }

  /** Room the workspace has for a one-row batch now. */
  #workspaceRoom(): number {
    return Math.max(0, this.workspace.held - this.workspace.allocated);
  }

  #release(): void {
    for (const store of this.#stores.splice(0)) store.close();
    if (this.#charged > 0) this.grant.free(this.#charged);
    this.#charged = 0;
    if (this.#inWorkspace > 0) this.workspace.free(this.#inWorkspace);
    this.#inWorkspace = 0;
    this.#loan?.repay();
    this.#loan = null;
  }

  #column(c: number, start: number, rows: number): FlatVector | Refused {
    const type = this.types[c],
      column = this.input.columns[c];
    if (type === undefined || column === undefined) throw new TypeError("Missing input column");
    const conversion = conversionOf(type);
    if (conversion === "bound") return this.#bound(c, type, column, start, rows);
    let bytes = 4 * ((rows + 31) >>> 5);
    let textBytes = 0;
    if (conversion === "text") {
      for (let r = start; r < start + rows; r++) {
        const value = valueAt(column, r);
        if (value === undefined) throw this.#undefined(c, r);
        if (value !== null) textBytes += utf8Length(this.#text(c, value, r));
      }
      bytes += textBytes + 4 * (rows + 1);
    } else bytes += rows * slotBytes(type);
    if (!this.#charge(bytes)) return REFUSED;
    return this.#fill(c, type, conversion, column, start, rows, textBytes);
  }

  /** What the binder answers for a missing value (22023), named by column and row. */
  #undefined(c: number, r: number): ParameterBindError {
    return refusal(
      new ParameterBindError(`$${String(c + 1)}: undefined is not a value`, c),
      this.names[c] ?? "",
      c,
      r,
    );
  }

  /** A text column's value: strings as they are, numbers, bigints and booleans as their text. */
  #text(c: number, value: Exclude<ParameterValue, null>, r: number): string {
    if (typeof value === "string") {
      if (value.includes("\0")) throw this.#encoding(c, r);
      return value;
    }
    if (typeof value === "number" || typeof value === "bigint" || typeof value === "boolean")
      return String(value);
    // The binder's refusal for anything else (22023).
    return this.#bindRefusal(c, value, r);
  }

  #bindRefusal(c: number, value: ParameterValue, r: number): never {
    const type = this.types[c] ?? { kind: "text" };
    let error: unknown = new TypeError("A value the binder accepted was refused here");
    try {
      const charge = scratch(this.workspace);
      try {
        bindParameter(type, value, c, charge);
      } finally {
        charge.release();
      }
    } catch (refused) {
      error = refused;
    }
    throw refusal(error, this.names[c] ?? "", c, r);
  }

  #fill(
    c: number,
    type: PhysicalType,
    conversion: Exclude<Conversion, "bound">,
    column: InputColumn,
    start: number,
    rows: number,
    textBytes: number,
  ): FlatVector | Refused {
    const validity = new Uint32Array((rows + 31) >>> 5);
    let nulls = false;
    const valid = (
      k: number,
      value: ParameterValue | undefined,
    ): value is Exclude<ParameterValue, null> => {
      if (value === undefined) throw this.#undefined(c, start + k);
      if (value === null) {
        nulls = true;
        return false;
      }
      validity[k >>> 5] = (validity[k >>> 5] ?? 0) | (1 << (k & 31));
      return true;
    };
    const vector = (data: FlatVector["data"]): FlatVector => ({
      form: "flat",
      type,
      length: rows,
      validity: nulls ? validity : null,
      data,
    });
    switch (conversion) {
      case "bool": {
        const values = new Uint8Array(rows);
        for (let k = 0; k < rows; k++) {
          const value = valueAt(column, start + k);
          if (!valid(k, value)) continue;
          if (typeof value === "boolean") values[k] = value ? 1 : 0;
          else this.#bindRefusal(c, value, start + k);
        }
        return vector({ layout: "bool", values });
      }
      case "float64": {
        if (column.kind === "f64" && column.validity === null)
          return vector({
            layout: "f64",
            values: column.values.slice(start, start + rows),
          });
        const values = new Float64Array(rows);
        for (let k = 0; k < rows; k++) {
          const value = valueAt(column, start + k);
          if (!valid(k, value)) continue;
          values[k] =
            typeof value === "number" ? value : this.#boundNumber(c, type, value, start + k);
        }
        return vector({ layout: "f64", values });
      }
      case "integer": {
        const integer = type as Extract<PhysicalType, { kind: "int32" | "int64" }>;
        const min =
          integer.kind === "int64"
            ? Number.MIN_SAFE_INTEGER
            : integer.bits === 16
              ? -32768
              : -2147483648;
        const max =
          integer.kind === "int64"
            ? Number.MAX_SAFE_INTEGER
            : integer.bits === 16
              ? 32767
              : 2147483647;
        if (integer.kind === "int32") {
          if (column.kind === "i32" && column.validity === null && integer.bits !== 16)
            return vector({ layout: "i32", values: column.values.slice(start, start + rows) });
          const values = new Int32Array(rows);
          for (let k = 0; k < rows; k++) {
            const value = valueAt(column, start + k);
            if (!valid(k, value)) continue;
            values[k] =
              typeof value === "number" && Number.isInteger(value) && value >= min && value <= max
                ? value
                : Number(this.#integer(c, integer, value, start + k));
          }
          return vector({ layout: "i32", values });
        }
        if (column.kind === "i64" && column.validity === null)
          return vector({
            layout: "int64",
            values: { repr: "int64", values: column.values.slice(start, start + rows) },
          });
        // Safe lanes until a value needs all 64 bits, then exact words for the whole batch.
        let lane: Int64Values = { repr: "safe", values: new Float64Array(rows) };
        for (let k = 0; k < rows; k++) {
          const value = valueAt(column, start + k);
          if (!valid(k, value)) continue;
          const exact =
            typeof value === "number" && Number.isSafeInteger(value)
              ? value + 0 // An integer never holds −0, which the safe lane's Float64Array keeps.
              : this.#integer(c, integer, value, start + k);
          if (lane.repr === "safe" && typeof exact === "bigint" && (exact < min || exact > max)) {
            // Both lanes exist while the safe one is copied: the exact one is charged too.
            if (!this.#charge(rows * 8)) return REFUSED;
            const words = new BigInt64Array(rows);
            for (let j = 0; j < k; j++) words[j] = BigInt(lane.values[j] ?? 0);
            lane = { repr: "int64", values: words };
          }
          if (lane.repr === "safe") lane.values[k] = Number(exact);
          else lane.values[k] = BigInt(exact);
        }
        return vector({ layout: "int64", values: lane });
      }
      case "text": {
        const bytes = new Uint8Array(textBytes);
        const offsets = new Int32Array(rows + 1);
        let used = 0;
        for (let k = 0; k < rows; k++) {
          const value = valueAt(column, start + k);
          if (valid(k, value)) {
            const text = this.#text(c, value, start + k);
            used += encodeUtf8Into(text, bytes.subarray(used));
          }
          offsets[k + 1] = used;
        }
        return vector({ layout: "varlen", bytes, offsets });
      }
    }
  }

  #integer(
    c: number,
    type: Extract<PhysicalType, { kind: "int32" | "int64" }>,
    value: Exclude<ParameterValue, null>,
    r: number,
  ): bigint {
    try {
      if (typeof value === "string" && value.includes("\0")) throw this.#encoding(c, r);
      return integerParameter(type, value, c);
    } catch (error) {
      throw refusal(error, this.names[c] ?? "", c, r);
    }
  }

  /** A float64 slot's value from anything but a number: the binder's own conversion. */
  #boundNumber(c: number, type: PhysicalType, value: ParameterValue, r: number): number {
    const charge = scratch(this.workspace);
    try {
      const bound = bindParameter(type, value, c, charge);
      const data = bound.data;
      if (data.layout !== "f64") throw new TypeError("A float64 slot bound to another layout");
      return data.values[0] ?? 0;
    } catch (error) {
      throw refusal(error, this.names[c] ?? "", c, r);
    } finally {
      charge.release();
    }
  }

  /** Any other bindable type: the binder converts each value, a store collects them. */
  #bound(
    c: number,
    type: PhysicalType,
    column: InputColumn,
    start: number,
    rows: number,
  ): FlatVector | Refused {
    let chunkRows = 32;
    while (chunkRows < rows) chunkRows *= 2;
    if (this.#single && rows === 1) {
      // A row on its own: the bound value is the batch's column, held in the workspace as SQL
      // holds a bound parameter in its room. Its binding's scratch is shared across the row's
      // columns (`sizeInput`), so only its slot stays held after it binds (`#release` frees it).
      const value = valueAt(column, start);
      if (value === undefined) throw this.#undefined(c, start);
      const charge = scratch(this.workspace);
      let bound: FlatVector;
      try {
        bound = bindParameter(type, value, c, charge);
      } catch (error) {
        // `sizeInput` proved the row binds in this room alone, so a refusal here means a column
        // built before it took room from the workspace: rebuild the row under a progress loan.
        if (error instanceof MemoryAdmissionError && this.#inWorkspace > 0) return REFUSED;
        throw refusal(error, this.names[c] ?? "", c, start);
      } finally {
        charge.release();
      }
      const held = valueSize(type, value, this.workspace).bytes;
      if (!this.workspace.allocate(held)) return REFUSED;
      this.#inWorkspace += held;
      return bound;
    }
    const store = new ColumnStore([type], this.grant, { chunkRows });
    this.#stores.push(store);
    for (let k = 0; k < rows; k++) {
      const r = start + k,
        value = valueAt(column, r);
      if (value === undefined) throw this.#undefined(c, r);
      const charge = scratch(this.workspace);
      try {
        const bound = bindParameter(type, value, c, charge);
        if (store.append([bound], null, 0, 1) === 0) return REFUSED;
      } catch (error) {
        throw refusal(error, this.names[c] ?? "", c, r);
      } finally {
        charge.release();
      }
    }
    const vector = store.vectors()[0];
    if (vector === undefined) throw new TypeError("An input store has no column");
    return vector;
  }
}

/**
 * The binder's temporary bytes for one value, charged while the value is converted and freed right
 * after it is copied (`bindParameter`'s contract). A refusal makes the binder fail with the
 * governor's 53200, as SQL's reservation of that parameter would.
 */
function scratch(grant: ByteCharge): {
  allocate(bytes: number): boolean;
  free(bytes: number): void;
  release(): void;
} {
  let held = 0;
  return {
    allocate(bytes) {
      if (!grant.allocate(bytes)) return false;
      held += bytes;
      return true;
    },
    free(bytes) {
      grant.free(bytes);
      held -= bytes;
    },
    release() {
      if (held > 0) grant.free(held);
      held = 0;
    },
  };
}
