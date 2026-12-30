/** Execution-owned parameter vectors. Binding uses the accepted forms on executor.ts. */
import { encodeUtf8Into } from "../utf8.js";
import type { PhysicalPlan } from "../ir/ir.js";
import {
  INT16_MIN,
  INT16_MAX,
  INT32_MIN,
  INT32_MAX,
  INT64_MIN,
  INT64_MAX,
  integerInput,
  type PhysicalType,
} from "../types.js";
import { numericInput } from "../numeric.js";
import {
  TIMESTAMP_MIN,
  TIMESTAMP_END,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
  DatetimeSyntaxError,
  parseDate,
  parseTimestamp,
  timestampFromDate,
} from "../temporal.js";
import { allocateFlat, dataBytes, type FlatVector, type VectorData } from "../vector/vector.js";
import type { BoundParameters, ParameterValue } from "./executor.js";
import { ExecutionError, ParameterBindError, UnsupportedPlanError } from "./errors.js";
import { compileCast } from "./kernels/cast.js";
import { coefficientAt, scaleAt, specialAt } from "./kernels/numeric.js";
import { flatOf, OutputArena } from "./kernels/vectors.js";
import { ensureRowExpressionHost } from "./row-expr-host.js";
import {
  encodeArrayValue,
  encodeArrayValuePieces,
  MAX_ARRAY_DIMENSIONS,
  numericFits,
  type ArrayElement,
} from "../vector/array-value.js";
import { vectorSlotToArrayElement } from "./kernels/array.js";
import type { ByteCharge } from "../vector/varlen.js";
import { bigintBytes, MemoryAdmissionError } from "../memory/governor.js";
import { Slice, runSliced, runToEnd, type SlicedJob } from "./slices.js";
import { YIELD_INTERVAL_MS } from "./pipeline.js";
import type { MaybePromise } from "../access/key-index.js";

/** A conservative bound includes vector wrappers, cast buffers and numeric temporaries.
 * The charge survives binding: cast output can alias the arena, and source BigInts can be
 * adopted by the result. It is released with the execution's atomic fixed reservation. */
const SLOT_BYTES = 512;
/** Exact input charge for integer scalar slots, without binding or allocating vectors.
 * Other types require the general sizing path; a strategy must retain its generic recipe.
 * Ordinary binding still validates every input after admission. */
export function integerParameterBytes(
  plan: PhysicalPlan,
  values: readonly ParameterValue[],
): number | null {
  let bytes = 0;
  for (let slot = 0; slot < plan.parameters.length; slot++) {
    const type = plan.parameters[slot];
    if (type?.kind !== "int32" && type?.kind !== "int64") return null;
    const value = inputValue(plan, values, slot);
    if (value !== null && typeof value !== "number" && typeof value !== "bigint") return null;
    bytes += SLOT_BYTES + (value === null ? dataBytes(type, 1) + 4 : 0);
  }
  return bytes;
}
/** Bounded NUMERIC probes truncate to at most 491521 bits, then inspect bounded strings.
 * 512 KiB covers that truncated BigInt, a negative magnitude, hex/decimal strings and overlap.
 * It is charged temporarily and returned before waiting for the atomic input reservation. */
export const PARAMETER_SIZING_BYTES = 512 * 1024;
export function needsParameterSizing(
  plan: PhysicalPlan,
  values: readonly ParameterValue[],
): boolean {
  return plan.parameters.some((type, slot) => {
    const value = values[slot];
    return (
      type.kind === "decimal" &&
      typeof value === "bigint" &&
      (value < INT64_MIN || value > INT64_MAX)
    );
  });
}

function numericBytes(type: PhysicalType, value: ParameterValue, scratch?: ByteCharge): number {
  const scale = type.kind === "decimal" ? Math.abs(type.scale ?? 0) : 0;
  if (typeof value === "bigint") {
    if (value >= INT64_MIN && value <= INT64_MAX) return SLOT_BYTES + 8 * 24 + 8 * scale;
    if (!scratch?.allocate(PARAMETER_SIZING_BYTES))
      throw new MemoryAdmissionError("parameter sizing", PARAMETER_SIZING_BYTES, 0);
    try {
      return numericFits(value, 0)
        ? SLOT_BYTES + 8 * bigintBytes(value) + 8 * scale
        : SLOT_BYTES + PARAMETER_SIZING_BYTES;
    } finally {
      scratch.free(PARAMETER_SIZING_BYTES);
    }
  }
  if (typeof value !== "string") return SLOT_BYTES + 1024 + 8 * scale;
  // No substrings, coefficient, or power of ten before admission. A positive exponent
  // can expand a short input up to NUMERIC's 131072 integral digits. Saturation is enough
  // for this upper bound; materialization still applies the original grammar/range checks.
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
      if (value.charCodeAt(i) === 95) continue; // numeric_in's `_` between digits
      const digit = value.charCodeAt(i) - 48;
      if (digit < 0 || digit > 9) break;
      exponent = Math.min(131073, exponent * 10 + digit);
    }
  }
  // 16 bytes per input code unit bounds regex/trim/digit strings and source, result,
  // power and product BigInts (log2(10)<4). 8 per expanded decimal digit also bounds
  // typmod rounding's overlap. No decimal coefficient can exceed PG's digit limits.
  return SLOT_BYTES + 16 * value.length + 8 * (Math.max(0, sign * exponent) + scale);
}

/** Payload extents are not derived from reservation envelopes. The latter also fund
 * one temporary UTF16 slice, shared across slots because conversion is sequential. */
interface ParameterSize {
  readonly bytes: number;
  readonly utf8Bytes: number | null;
  readonly scratch: number;
}
/** Proven-cheap slots bound between deadline checks while binding (`cheapSlot`). */
const SLOTS_PER_CHECK = 64;
/** Array elements only looked at (sized, checked) between deadline checks. A power of two. */
const ELEMENTS_PER_CHECK = 4096;

/**
 * Whether binding `value` alone costs a small constant: NULL, a boolean, an integer slot given
 * a safe integer or a bigint, a double given a number, or a text of at most 64 code units. Every
 * other conversion may be costly (NUMERIC text or BigInts, float text, temporal parsing, an enum
 * label searched among its type's labels).
 */
function cheapSlot(type: PhysicalType, value: ParameterValue): boolean {
  if (value === null || typeof value === "boolean") return true;
  switch (type.kind) {
    case "int32":
    case "int64":
      return typeof value === "bigint" || Number.isSafeInteger(value);
    case "float64":
      return typeof value === "number";
    case "text":
      return typeof value === "string" && value.length <= 64;
    default:
      return false;
  }
}
const sized = (bytes: number): ParameterSize => ({ bytes, utf8Bytes: null, scratch: 0 });

function* sizeOf(
  type: PhysicalType,
  value: ParameterValue,
  slice: Slice,
  scratch?: ByteCharge,
): SlicedJob<ParameterSize> {
  if (isText(type, value)) {
    const { bytes, utf8Bytes } = yield* textSize(value, slice);
    return { bytes, utf8Bytes, scratch: textScratch(type, value.length, utf8Bytes) };
  }
  if (type.kind === "array" && Array.isArray(value))
    return yield* arraySize(type.element, value, slice, scratch);
  return scalarSize(type, value, scratch);
}

/** A text or enum slot given a string: the one size that measures UTF-8, in slices. */
function isText(type: PhysicalType, value: ParameterValue): value is string {
  return (
    (type.kind === "text" ||
      type.kind === "enum" ||
      type.kind === "json" ||
      type.kind === "time" ||
      type.kind === "interval" ||
      type.kind === "uuid") &&
    typeof value === "string"
  );
}

/** Every other slot's size, without a generator: the per-slot sizing loop's common case. */
function scalarSize(
  type: PhysicalType,
  value: ParameterValue,
  scratch?: ByteCharge,
): ParameterSize {
  if (value === null) return sized(SLOT_BYTES + dataBytes(type, 1) + 4);
  if (type.kind === "decimal") return sized(numericBytes(type, value, scratch));
  if (type.kind === "bytes" && value instanceof Uint8Array)
    return sized(SLOT_BYTES + value.byteLength);
  return sized(SLOT_BYTES + (typeof value === "string" ? 8 * value.length : 0));
}

function arrayElementBytes(
  element: PhysicalType,
  item: ParameterValue,
  scratch?: ByteCharge,
): number {
  if (item === null) return 8;
  if (typeof item === "string") return 16 + 4 * item.length;
  if (item instanceof Uint8Array) return 16 + item.byteLength;
  if (element.kind === "decimal") {
    if (typeof item === "number") return 48 + 8 * Math.abs(element.scale ?? 0);
    return Math.max(24, numericBytes(element, item, scratch) - SLOT_BYTES + 24);
  }
  if (
    element.kind === "int64" ||
    element.kind === "time" ||
    element.kind === "timestamp" ||
    element.kind === "uuid" ||
    element.kind === "interval"
  )
    return 24;
  return 16;
}

function* arraySize(
  element: PhysicalType,
  root: readonly ParameterValue[],
  slice: Slice,
  scratch?: ByteCharge,
): SlicedJob<ParameterSize> {
  const stack: Array<{ readonly arr: readonly ParameterValue[]; readonly depth: number }> = [
    { arr: root, depth: 0 },
  ];
  let total = 32;
  let seen = 0;
  while (stack.length > 0) {
    const frame = stack.pop();
    if (frame === undefined) break;
    if (frame.depth >= MAX_ARRAY_DIMENSIONS)
      throw new ExecutionError(
        `number of array dimensions exceeds the maximum allowed (${String(MAX_ARRAY_DIMENSIONS)})`,
        "MINNOW_ARRAY_DIMENSIONS",
        "54000",
      );
    total += 32;
    for (const item of frame.arr) {
      if (Array.isArray(item))
        stack.push({ arr: item as readonly ParameterValue[], depth: frame.depth + 1 });
      else total += arrayElementBytes(element, item, scratch);
      if ((++seen & (ELEMENTS_PER_CHECK - 1)) === 0 && slice.due()) yield;
    }
  }
  return sized(SLOT_BYTES + 64 + total);
}

/** The room beside the slot that reading a text as `type` takes. */
function textScratch(type: PhysicalType, length: number, utf8Bytes: number): number {
  const encoding = 2 * Math.min(length, 8192) + 24;
  if (type.kind === "json") return encoding + Math.max(8192, utf8Bytes * 16);
  if (type.kind === "text" && type.maxLength !== undefined)
    return encoding + Math.max(4096, utf8Bytes * 4);
  return encoding;
}

function* textSize(
  value: string,
  slice: Slice,
): SlicedJob<{ readonly bytes: number; readonly utf8Bytes: number }> {
  let bytes = 0,
    nextCheck = 8192;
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
    } else bytes += 3; // Includes replacement characters for lone surrogates, as TextEncoder.
    if (i >= nextCheck) {
      nextCheck = i + 8192;
      if (slice.due()) yield;
    }
  }
  return { bytes: SLOT_BYTES + bytes, utf8Bytes: bytes };
}

/** All slot and scratch bytes are charged before any owned buffer is materialized. */
function prepaid(charge: ByteCharge, bytes: number): ByteCharge {
  if (!charge.allocate(bytes)) throw new MemoryAdmissionError("parameters", bytes, 0);
  let used = 0;
  return {
    allocate(n) {
      if (used + n > bytes) throw new Error("parameter scratch bound exceeded");
      used += n;
      return true;
    },
    free(n) {
      used -= n;
    },
  };
}

export interface ParameterBinding {
  /** Owned input bytes, excluding temporary encoding/restoration scratch. */
  readonly logicalBytes?: number;
  readonly bytes: number;
  /** Largest retained slot, excluding the shared encoding slice. */
  readonly largestSlot: number;
  /** Per-slot bounds survive phase handoffs; payload slots must not size unrelated keys. */
  readonly slotBytes?: readonly number[];
  bind(charge: ByteCharge, statementTime?: bigint): MaybePromise<BoundParameters>;
}

/** Each private FTS text copy participates in the same sizing, ownership and checkpoint
 * path as every ordinary slot. Numeric uses never rewrite its original query spelling. */
const ftsSourceCache = new WeakMap<PhysicalPlan, ReadonlyMap<number, number> | null>();

function ftsSourceForSlot(plan: PhysicalPlan, slot: number): number | undefined {
  let map = ftsSourceCache.get(plan);
  if (map === undefined) {
    map =
      plan.ftsParameters !== undefined && plan.ftsParameters.length > 0
        ? new Map(plan.ftsParameters.map((mapping) => [mapping.slot, mapping.source]))
        : null;
    ftsSourceCache.set(plan, map);
  }
  return map?.get(slot);
}

function inputValue(
  plan: PhysicalPlan,
  values: readonly ParameterValue[],
  slot: number,
): ParameterValue | undefined {
  const source = slot < plan.placeholderCount ? slot : ftsSourceForSlot(plan, slot);
  return source === undefined ? null : values[source];
}
export function validateParameterCount(
  plan: PhysicalPlan,
  values: readonly ParameterValue[],
): void {
  if (values.length !== plan.placeholderCount)
    throw new ParameterBindError(
      `Expected ${String(plan.placeholderCount)} parameters, received ${String(values.length)}`,
      null,
    );
}

/**
 * What `prepareParameters` will ask for, before it reads the values: a text counts one byte for
 * each code unit and an array 24 bytes for each element, so a long one can take more.
 */
export function parameterFootprint(
  plan: PhysicalPlan,
  values: readonly ParameterValue[],
): Omit<ParameterBinding, "bind"> {
  let logicalBytes = 0,
    largestSlot = 0,
    scratch = 0;
  const slotBytes = plan.parameters.map((type, slot) => {
    const value = inputValue(plan, values, slot) ?? null;
    let bytes: number;
    if (Array.isArray(value)) bytes = SLOT_BYTES + 128 + 24 * value.length;
    else if (isText(type, value)) {
      bytes = SLOT_BYTES + value.length;
      scratch = Math.max(scratch, textScratch(type, value.length, value.length));
    } else if (type.kind === "decimal" && typeof value === "bigint") bytes = SLOT_BYTES + 256;
    else bytes = scalarSize(type, value).bytes;
    logicalBytes += bytes;
    largestSlot = Math.max(largestSlot, bytes);
    return bytes;
  });
  return { bytes: logicalBytes + scratch, logicalBytes, largestSlot, slotBytes };
}

/** Only scans caller-owned inputs; does not create encoded copies or numeric scratch. */
export function prepareParameters(
  plan: PhysicalPlan,
  values: readonly ParameterValue[],
  signal?: AbortSignal,
  capacity = Infinity,
  scratch?: ByteCharge,
): MaybePromise<ParameterBinding> {
  validateParameterCount(plan, values);
  for (const mapping of plan.ftsParameters ?? []) {
    if (
      !Number.isInteger(mapping.source) ||
      mapping.source < 0 ||
      mapping.source >= plan.placeholderCount ||
      !Number.isInteger(mapping.slot) ||
      mapping.slot < plan.placeholderCount ||
      plan.parameters[mapping.slot]?.kind !== "text"
    )
      throw new ParameterBindError("Invalid FTS parameter copy", mapping.slot);
    if (typeof values[mapping.source] !== "string")
      throw new ParameterBindError(
        "A full-text search query parameter must be a string",
        mapping.source,
      );
  }
  const slice = new Slice(YIELD_INTERVAL_MS);
  function* size(): SlicedJob<ParameterBinding> {
    let bytes = 0,
      largestSlot = 0,
      sharedScratch = 0;
    const sizes: number[] = [];
    const utf8Sizes: Array<number | null> = [];
    for (let slot = 0; slot < plan.parameters.length; slot++) {
      const type = plan.parameters[slot];
      if (type === undefined) throw new TypeError("missing parameter type");
      const value = inputValue(plan, values, slot);
      if (value === undefined)
        throw new ParameterBindError(
          `$${String(slot + 1)}: undefined is not a parameter value`,
          slot,
        );
      if (Array.isArray(value)) yield* checkArrayEncoding(value, slot, slice);
      else checkEncoding(value, slot);
      const length =
        typeof value === "string"
          ? value.length
          : value instanceof Uint8Array
            ? value.byteLength
            : 0;
      if (bytes + length > capacity)
        throw new MemoryAdmissionError("parameters", bytes + length, capacity);
      const size =
        isText(type, value) || Array.isArray(value)
          ? yield* sizeOf(type, value, slice, scratch)
          : scalarSize(type, value, scratch);
      sizes.push(size.bytes);
      utf8Sizes.push(size.utf8Bytes);
      largestSlot = Math.max(largestSlot, size.bytes);
      bytes += size.bytes;
      sharedScratch = Math.max(sharedScratch, size.scratch);
      if (bytes + sharedScratch > capacity)
        throw new MemoryAdmissionError("parameters", bytes + sharedScratch, capacity);
      if (!Number.isSafeInteger(bytes + sharedScratch))
        throw new MemoryAdmissionError("parameters", bytes + sharedScratch, 0);
    }
    const ownedBytes = bytes;
    bytes += sharedScratch;
    return {
      bytes,
      logicalBytes: ownedBytes,
      largestSlot,
      slotBytes: sizes,
      bind(charge, statementTime = 0n) {
        const pool = prepaid(charge, bytes);
        function* convert(): SlicedJob<BoundParameters> {
          const slots: FlatVector[] = [];
          // Deadline checks per run of cheap slots, never per value (slices.ts), and once after
          // the last slot; a long text or byte string checks inside its own copy loop.
          let since = 0;
          // The NUMERIC run (`decimalRunEnd`) holding the current slot, bound when conversion
          // reaches its first slot, or null when its slots bind one at a time.
          let run: FlatVector[] | null = null,
            runStart = 0,
            runEnd = 0;
          for (let slot = 0; slot < plan.parameters.length; slot++) {
            const type = plan.parameters[slot];
            if (type === undefined) throw new TypeError("missing parameter type");
            const value = slot === plan.clockSlot ? null : inputValue(plan, values, slot);
            if (value === undefined) throw new ParameterBindError("missing parameter", slot);
            if (type.kind === "decimal" && slot >= runEnd && slot !== plan.clockSlot) {
              runStart = slot;
              runEnd = decimalRunEnd(plan, values, slot);
              run =
                runEnd - slot > 1 ? castDecimalRun(plan, type, slot, runEnd, values, pool) : null;
            }
            const batched = slot < runEnd ? run?.[slot - runStart] : undefined;
            if (slot === plan.clockSlot) slots.push(clockParameter(type, statementTime));
            else if (batched !== undefined) slots.push(batched);
            else if (
              ((type.kind === "text" && type.maxLength === undefined) || type.kind === "enum") &&
              typeof value === "string"
            ) {
              if (type.kind === "enum" && !type.labels.includes(value))
                throw new ParameterBindError(
                  `invalid input value for enum ${type.name}: "${value}"`,
                  slot,
                  "22P02",
                );
              const length = utf8Sizes[slot];
              if (length === null || length === undefined)
                throw new Error("UTF-8 parameter lacks its measured extent");
              const bytes = new Uint8Array(length);
              let written = 0;
              for (let at = 0; at < value.length;) {
                let end = Math.min(value.length, at + 8192);
                const c = value.charCodeAt(end - 1),
                  next = value.charCodeAt(end);
                if (
                  end < value.length &&
                  c >= 0xd800 &&
                  c <= 0xdbff &&
                  next >= 0xdc00 &&
                  next <= 0xdfff
                )
                  end--;
                // A whole value in one piece has its measured length; a piece is measured again.
                written +=
                  at === 0 && end === value.length
                    ? encodeUtf8Into(value, bytes, length)
                    : encodeUtf8Into(value.slice(at, end), bytes.subarray(written));
                at = end;
                if (at < value.length) {
                  signal?.throwIfAborted();
                  if (slice.due()) yield;
                }
              }
              if (written !== length)
                throw new Error("UTF-8 parameter size changed during binding");
              slots.push(
                vector(type, { layout: "varlen", bytes, offsets: Int32Array.of(0, length) }),
              );
            } else if (type.kind === "bytes" && value instanceof Uint8Array) {
              const bytes = new Uint8Array(value.byteLength);
              for (let at = 0; at < value.byteLength; at += 8192) {
                bytes.set(value.subarray(at, Math.min(value.byteLength, at + 8192)), at);
                signal?.throwIfAborted();
                if (slice.due()) yield;
              }
              slots.push(
                vector(type, { layout: "varlen", bytes, offsets: Int32Array.of(0, bytes.length) }),
              );
            } else if (type.kind === "array" && Array.isArray(value)) {
              slots.push(yield* arrayParameter(type, value, slot, pool, slice));
            } else slots.push(materialize(type, value, slot, pool));
            signal?.throwIfAborted();
            // Only proven-cheap slots share a deadline check; after any other conversion (such as
            // a NUMERIC parsed or rounded alone, or a long text) check the deadline immediately.
            if (batched !== undefined || cheapSlot(type, value)) since++;
            else since = SLOTS_PER_CHECK;
            if (since >= SLOTS_PER_CHECK) {
              since = 0;
              if (slice.due()) yield;
            }
          }
          // A short bind still observes a deadline that is already due.
          if (since > 0 && slice.due()) yield;
          return { slots };
        }
        return runSliced(convert(), slice, () => signal?.throwIfAborted());
      },
    };
  }
  signal?.throwIfAborted();
  return runSliced(size(), slice, () => signal?.throwIfAborted());
}

export function bindParameters(
  plan: PhysicalPlan,
  values: readonly ParameterValue[],
  charge: ByteCharge,
): MaybePromise<BoundParameters> {
  const binding = prepareParameters(plan, values, undefined, Infinity, charge);
  return binding instanceof Promise ? binding.then((b) => b.bind(charge)) : binding.bind(charge);
}

/** Temporary input cells also require a charge; their caller frees it after copying the cell. */
export function bindParameter(
  type: PhysicalType,
  value: ParameterValue,
  slot: number,
  charge: ByteCharge,
): FlatVector {
  if (Array.isArray(value)) runToEnd(checkArrayEncoding(value, slot, new Slice(Infinity)));
  else checkEncoding(value, slot);
  const size = runToEnd(sizeOf(type, value, new Slice(Infinity), charge));
  return materialize(type, value, slot, prepaid(charge, size.bytes + size.scratch));
}
const TEXT: PhysicalType = { kind: "text" };
const NUMERIC: PhysicalType = { kind: "decimal", precision: null, scale: null };

const BINDABLE: ReadonlySet<PhysicalType["kind"]> = new Set([
  "bool",
  "int32",
  "int64",
  "float32",
  "float64",
  "decimal",
  "date",
  "timestamp",
  "bytes",
]);

/** Refuse unsupported binding types at prepare, before admitting or touching a snapshot. */
export function checkParameterType(type: PhysicalType): void {
  if (BINDABLE.has(type.kind)) return;
  if (type.kind === "text" && type.fixed !== true) return;
  if (
    type.kind === "enum" ||
    type.kind === "json" ||
    type.kind === "time" ||
    type.kind === "interval" ||
    type.kind === "uuid"
  )
    return;
  if (type.kind === "array") {
    checkParameterType(type.element);
    return;
  }
  throw new UnsupportedPlanError(`a ${type.kind} parameter`, { construct: "parameter" });
}

function vector(type: PhysicalType, data: VectorData): FlatVector {
  return { form: "flat", type, length: 1, validity: null, data };
}

export function nullParameter(type: PhysicalType): FlatVector {
  return { ...allocateFlat(type, 1), length: 1, validity: new Uint32Array(1) };
}

/** Statement clocks are stored microseconds, not client timestamp values. */
export function clockParameter(type: PhysicalType, micros: bigint): FlatVector {
  return vector(type, {
    layout: "int64",
    values: { repr: "int64", values: BigInt64Array.of(micros) },
  });
}

/**
 * PostgreSQL checks each parameter's encoding before its type reads it, so a zero byte in any
 * parameter text is 22021, whatever the parameter's type.
 */
function checkEncoding(value: ParameterValue, slot: number): void {
  if (typeof value === "string" && value.includes("\0"))
    throw new ParameterBindError('invalid byte sequence for encoding "UTF8": 0x00', slot, "22021");
}
function* checkArrayEncoding(
  value: readonly ParameterValue[],
  slot: number,
  slice: Slice,
): SlicedJob<void> {
  const stack: Array<readonly ParameterValue[]> = [value];
  let since = 0;
  while (stack.length > 0) {
    const arr = stack.pop();
    if (arr === undefined) break;
    for (const item of arr) {
      if (Array.isArray(item)) stack.push(item as readonly ParameterValue[]);
      else checkEncoding(item, slot);
      if ((++since & (ELEMENTS_PER_CHECK - 1)) === 0 && slice.due()) yield;
    }
  }
}

function text(value: string, type: PhysicalType = TEXT): FlatVector {
  const bytes = new TextEncoder().encode(value);
  return vector(type, { layout: "varlen", bytes, offsets: Int32Array.of(0, bytes.length) });
}

/** NUMERIC text its input function refuses (22P02), or out of its range (22003). */
export class NumericInputError extends RangeError {}
export class NumericRangeError extends RangeError {}

function numeric(value: string): FlatVector {
  const parsed = numericInput(value);
  if (parsed === "22P02")
    throw new NumericInputError(`invalid input syntax for type numeric: "${value}"`);
  if (parsed === "22003") throw new NumericRangeError("value overflows numeric format");
  if (typeof parsed === "string")
    return vector(NUMERIC, {
      layout: "decimal",
      scale: 0,
      scales: null,
      coefficients: { repr: "safe", values: Float64Array.of(0) },
      specials: Uint8Array.of(parsed === "NaN" ? 1 : parsed === "Infinity" ? 2 : 3),
    });
  return vector(NUMERIC, {
    layout: "decimal",
    scale: parsed.scale,
    scales: null,
    coefficients: { repr: "wide", values: [parsed.coefficient] },
    specials: null,
  });
}

function timestamp(value: string | Date, zoned: boolean): bigint {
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
    // A date alone supplies midnight. Other offsets are normalized exactly in integer µs;
    // timestamp without time zone discards the written offset, as PostgreSQL does.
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
      const hours = Number(digits.slice(0, 2)),
        minutes = Number(digits.slice(2) || 0);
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
}

/**
 * An integer slot's value (`ParameterValue`'s accepted forms, and PostgreSQL's answers for the
 * rest). PostgreSQL receives every parameter as text and gives it to the type's input function, so
 * text, a number that is not an exact integer, and a boolean take that function here
 * (types.ts `integerInput`): 22P02 "invalid input syntax for type integer: …" when it is not an integer,
 * 22003 "value … is out of range for type integer" when it does not fit, as for its constant. An
 * unsafe integer `number` that would fit a bigint is still refused (22023): it was already rounded.
 */
export function integerParameter(
  type: Extract<PhysicalType, { kind: "int32" | "int64" }>,
  value: Exclude<ParameterValue, null>,
  slot: number,
): bigint {
  const min = type.kind === "int64" ? INT64_MIN : BigInt(type.bits === 16 ? INT16_MIN : INT32_MIN);
  const max = type.kind === "int64" ? INT64_MAX : BigInt(type.bits === 16 ? INT16_MAX : INT32_MAX);
  // The common case first: a bigint or a safe integer number in range.
  if (typeof value === "bigint" || Number.isSafeInteger(value)) {
    const integer = typeof value === "bigint" ? value : BigInt(value as number);
    if (integer >= min && integer <= max) return integer;
  }
  const name = type.kind === "int64" ? "bigint" : type.bits === 16 ? "smallint" : "integer";
  // PostgreSQL's own message for its codes (the error names the slot); ours for 22023.
  const refuse = (state: "22023" | "22003" | "22P02", message: string): never => {
    throw new ParameterBindError(
      state === "22023" ? `$${String(slot + 1)}: ${message}` : message,
      slot,
      state,
    );
  };
  let integer: bigint;
  if (typeof value === "bigint") integer = value;
  else if (typeof value === "number" && Number.isSafeInteger(value)) integer = BigInt(value);
  else if (typeof value === "string" || typeof value === "number" || typeof value === "boolean") {
    const text = String(value);
    const parsed = integerInput(text, type.kind === "int64" ? 64 : type.bits);
    if (parsed === "22P02")
      return refuse("22P02", `invalid input syntax for type ${name}: "${text}"`);
    if (parsed === "22003")
      return refuse("22003", `value "${text}" is out of range for type ${name}`);
    integer = parsed;
    if (typeof value === "number" && integer >= min && integer <= max)
      return refuse("22023", `${type.kind} value expected (an unsafe integer number)`);
  } else return refuse("22023", `${type.kind} value expected`);
  if (integer < min || integer > max)
    refuse(
      "22003",
      `value "${typeof value === "bigint" ? String(integer) : String(value)}" is out of range for type ${name}`,
    );
  return integer;
}

/** Text float8in and float4in accept: strtod's decimal and hexadecimal forms, NaN (strtod also
 * takes `nan(chars)`, ASCII letters, digits and `_`) and Infinity or inf, any case, between C
 * spaces. */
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
  // text = digits × 10^power, without the trailing zeros, which only lengthen the BigInts.
  const written = `${whole}${fraction}`;
  // A loop, not /0+$/u, whose backtracking is quadratic in a run of zeros not at the end.
  let end = written.length;
  while (end > 0 && written.charCodeAt(end - 1) === 48) end--;
  const digits = written.slice(0, end);
  let left = BigInt(digits || "0") * (sign === "-" ? -1n : 1n);
  const power = Number(exponent) - fraction.length + written.length - digits.length;
  // d as n · 2^k.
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
  if (low - exponent > length) return 0; // below half the least step
  if (low > exponent) {
    const shift = BigInt(low - exponent);
    const kept = mantissa >> shift;
    const rest = mantissa - (kept << shift);
    const half = 1n << (shift - 1n);
    mantissa = rest > half || (rest === half && (kept & 1n) === 1n) ? kept + 1n : kept;
    exponent = low;
  }
  // Exact now: in two halves, so neither factor overflows or underflows on its own.
  const half = Math.trunc(exponent / 2);
  return Number(mantissa) * 2 ** half * 2 ** (exponent - half);
}

/**
 * A float slot's value. PostgreSQL receives it as text (a number or bigint as its `String`) and
 * gives it to float8in or float4in (float.c), which call strtod or strtof: one rounding to the
 * type. 22P02 "invalid input syntax for type double precision" when it is not a float, 22003
 * "\"…\" is out of range for type real" (the number without its spaces) when it overflows the
 * type or a nonzero value underflows to zero. A JS -0 keeps its sign (`String(-0)` is "0").
 */
export function floatParameter(
  type: Extract<PhysicalType, { kind: "float32" | "float64" }>,
  value: Exclude<ParameterValue, null>,
): number {
  const name = type.kind === "float32" ? "real" : "double precision";
  if (typeof value === "number") {
    // The double float8in reads from the number's shortest round-trip text is the number.
    if (type.kind === "float64") return value;
    const rounded = float32Of(undefined, value);
    if (Number.isFinite(value) && (!Number.isFinite(rounded) || (rounded === 0 && value !== 0)))
      throw new NumericRangeError(`"${String(value)}" is out of range for type ${name}`);
    return rounded;
  }
  if (typeof value !== "string" && typeof value !== "bigint" && typeof value !== "boolean")
    throw new RangeError(`${type.kind} value expected`);
  const text = String(value);
  const match = FLOAT_TEXT.exec(text);
  if (match === null)
    throw new NumericInputError(`invalid input syntax for type ${name}: "${text}"`);
  const [, token = "", sign, hex, power, decimal, nan, , rest = ""] = match;
  // strtod's end: past it only spaces; but an overflow is reported first (ERANGE). The `iu` flags
  // would let the n-char sequence take K (U+212A) and ſ (U+017F); strtod takes ASCII only.
  const junk = () => {
    if (!/^[ \t\n\v\f\r]*$/u.test(rest) || (nan !== undefined && /[^\0-\x7f]/u.test(nan)))
      throw new NumericInputError(`invalid input syntax for type ${name}: "${text}"`);
  };
  const negative = sign === "-";
  if (nan !== undefined) return (junk(), NaN);
  let parsed: number;
  let nonzero: boolean;
  if (decimal !== undefined) {
    parsed = Number(token);
    if (type.kind === "float32") parsed = float32Of(token, parsed);
    nonzero = /[1-9]/u.test(decimal);
  } else if (hex !== undefined) {
    // 0x digits . digits p exponent: the digits as an integer, times 2^(exponent − 4 × fraction).
    const [whole = "", fraction = ""] = hex.split(".");
    const mantissa = BigInt(`0x${whole}${fraction}`);
    nonzero = mantissa !== 0n;
    const magnitude = nonzero
      ? type.kind === "float32"
        ? binaryFloat(mantissa, Number(power ?? 0) - 4 * fraction.length, 24, -149)
        : binaryFloat(mantissa, Number(power ?? 0) - 4 * fraction.length, 53, -1074)
      : 0;
    parsed = negative ? -magnitude : magnitude;
  } else return (junk(), negative ? -Infinity : Infinity);
  const rounded = type.kind === "float32" ? Math.fround(parsed) : parsed;
  if (!Number.isFinite(rounded) || (rounded === 0 && nonzero))
    throw new NumericRangeError(`"${token}" is out of range for type ${name}`);
  junk();
  return rounded;
}

const ARRAY_UTF8_ENCODER = new TextEncoder();

/** An array slot's value, converted and encoded in slices. */
function* arrayParameter(
  type: Extract<PhysicalType, { kind: "array" }>,
  arr: readonly ParameterValue[],
  slot: number,
  charge: ByteCharge,
  slice: Slice,
): SlicedJob<FlatVector> {
  checkParameterType(type);
  try {
    const bytes = yield* encodeArrayParameter(type.element, arr, slot, charge, slice);
    return vector(type, { layout: "varlen", bytes, offsets: Int32Array.of(0, bytes.length) });
  } catch (error) {
    throw bindError(type, slot, error);
  }
}

function* encodeArrayParameter(
  element: PhysicalType,
  arr: readonly ParameterValue[],
  slot: number,
  charge: ByteCharge,
  slice: Slice,
): SlicedJob<Uint8Array> {
  if (arr.length === 0) {
    return encodeArrayValue(element, { dimensions: [], lowerBounds: [], elements: [] });
  }
  const dimensions: number[] = [];
  // Iterative rectangular dimension check (max 6 dimensions -> SQLSTATE 54000, ragged -> 2202E).
  const dimStack: Array<{ readonly node: readonly ParameterValue[]; readonly depth: number }> = [
    { node: arr, depth: 0 },
  ];
  while (dimStack.length > 0) {
    const frame = dimStack.pop();
    if (frame === undefined) break;
    const { node, depth } = frame;
    if (depth >= MAX_ARRAY_DIMENSIONS)
      throw new ExecutionError(
        `number of array dimensions exceeds the maximum allowed (${String(MAX_ARRAY_DIMENSIONS)})`,
        "MINNOW_ARRAY_DIMENSIONS",
        "54000",
      );
    if (dimensions.length === depth) dimensions.push(node.length);
    else if (dimensions[depth] !== node.length)
      throw new ExecutionError(
        "multidimensional arrays must have array expressions with matching dimensions",
        "MINNOW_ARRAY_DIMENSIONS",
        "2202E",
      );
    const firstIsArray = Array.isArray(node[0]);
    for (let i = node.length - 1; i >= 0; i--) {
      const item = node[i];
      if (Array.isArray(item) !== firstIsArray)
        throw new ExecutionError(
          "multidimensional arrays must have array expressions with matching dimensions",
          "MINNOW_ARRAY_DIMENSIONS",
          "2202E",
        );
      if (Array.isArray(item))
        dimStack.push({ node: item as readonly ParameterValue[], depth: depth + 1 });
      if ((i & (ELEMENTS_PER_CHECK - 1)) === 0 && slice.due()) yield;
    }
  }
  // An array of empty arrays is the empty array, whatever its depth ('{{}}'::int[] is '{}').
  if (dimensions.includes(0))
    return encodeArrayValue(element, { dimensions: [], lowerBounds: [], elements: [] });
  const elements: Array<ArrayElement | null> = [];
  const convertOne = (item: ParameterValue): ArrayElement | null => {
    if (item === null) return null;
    switch (element.kind) {
      case "bool":
        if (typeof item === "boolean") return item;
        throw new RangeError("bool value expected");
      case "int32":
        return Number(integerParameter(element, item, slot));
      case "int64":
        return integerParameter(element, item, slot);
      case "float64":
        return floatParameter(element, item);
      case "float32":
        return floatParameter(element, item);
      case "text":
        if (typeof item === "string") return ARRAY_UTF8_ENCODER.encode(item);
        throw new RangeError("text value expected");
      case "bytes":
        if (item instanceof Uint8Array) return item;
        throw new RangeError("bytes value expected");
      default: {
        const vec = materialize(element, item, slot, charge);
        return vectorSlotToArrayElement(vec, 0);
      }
    }
  };
  // Iterative left-to-right flattening (reverse-pushed frames preserve row-major order).
  const flatStack: Array<readonly ParameterValue[]> = [arr];
  let since = 0;
  while (flatStack.length > 0) {
    const node = flatStack.pop();
    if (node === undefined) break;
    if (node.length > 0 && Array.isArray(node[0])) {
      for (let i = node.length - 1; i >= 0; i--) {
        flatStack.push(node[i] as readonly ParameterValue[]);
      }
    } else {
      for (const item of node) {
        elements.push(convertOne(item));
        // As for slots: only proven-cheap elements share a deadline check.
        if (cheapSlot(element, item)) since++;
        else since = SLOTS_PER_CHECK;
        if (since >= SLOTS_PER_CHECK) {
          since = 0;
          if (slice.due()) yield;
        }
      }
    }
  }
  const pieces = encodeArrayValuePieces(
    element,
    { dimensions, lowerBounds: dimensions.map(() => 1), elements },
    element.kind === "decimal" ? 1 : SLOTS_PER_CHECK,
  );
  for (;;) {
    const piece = pieces.next();
    if (piece.done === true) return piece.value;
    if (slice.due()) yield;
  }
}

function materialize(
  type: PhysicalType,
  value: ParameterValue,
  slot: number,
  charge: ByteCharge,
): FlatVector {
  checkParameterType(type);
  try {
    if (value === null) return nullParameter(type);
    const invalid = (): never => {
      throw new RangeError(`${type.kind} value expected`);
    };
    switch (type.kind) {
      case "bool":
        return typeof value === "boolean"
          ? vector(type, { layout: "bool", values: Uint8Array.of(value ? 1 : 0) })
          : invalid();
      case "int32":
      case "int64": {
        const integer = integerParameter(type, value, slot);
        return type.kind === "int64"
          ? clockParameter(type, integer)
          : vector(type, { layout: "i32", values: Int32Array.of(Number(integer)) });
      }
      case "float64":
      case "float32": {
        const source = vector(
          { kind: "float64" },
          { layout: "f64", values: Float64Array.of(floatParameter(type, value)) },
        );
        // float64 to float64 compiles to its input (cast.ts `compileCast`).
        return type.kind === "float64" ? source : cast(type, source, charge);
      }
      case "decimal": {
        if (typeof value === "boolean")
          throw new NumericInputError(`invalid input syntax for type numeric: "${String(value)}"`);
        // A number is its text (NaN and ±Infinity included, as numeric_in reads them).
        if (typeof value !== "string" && typeof value !== "bigint" && typeof value !== "number")
          return invalid();
        if (typeof value === "bigint" && !numericFits(value, 0))
          throw new NumericRangeError("value overflows numeric format");
        const source =
          typeof value === "bigint"
            ? vector(NUMERIC, {
                layout: "decimal",
                scale: 0,
                scales: null,
                coefficients: { repr: "wide", values: [value] },
                specials: null,
              })
            : numeric(String(value));
        return cast(type, source, charge);
      }
      case "date":
        return typeof value === "string"
          ? vector(type, { layout: "i32", values: Int32Array.of(parseDate(value)) })
          : invalid();
      case "timestamp":
        return typeof value === "string" || value instanceof Date
          ? clockParameter(type, timestamp(value, type.zoned))
          : invalid();
      case "enum":
        if (typeof value !== "string" || !type.labels.includes(value))
          throw new RangeError(`invalid input value for enum ${type.name}: "${String(value)}"`);
        return text(value, type);
      case "text": {
        // PostgreSQL receives every parameter as text, so a number or boolean is its text, as a
        // client sends it (node-postgres: `String(value)`); textin takes any text.
        const raw =
          typeof value === "number" || typeof value === "bigint" || typeof value === "boolean"
            ? String(value)
            : typeof value === "string"
              ? value
              : null;
        if (raw === null) return invalid();
        if (type.maxLength !== undefined) return cast(type, text(raw, TEXT), charge, true);
        return text(raw, type);
      }
      case "json":
      case "time":
      case "interval":
      case "uuid": {
        if (typeof value !== "string") return invalid();
        return cast(type, text(value, TEXT), charge, true);
      }
      case "bytes": {
        if (!(value instanceof Uint8Array)) return invalid();
        const bytes = new Uint8Array(value);
        return vector(type, { layout: "varlen", bytes, offsets: Int32Array.of(0, bytes.length) });
      }
      case "array": {
        if (!Array.isArray(value)) return invalid();
        return runToEnd(arrayParameter(type, value, slot, charge, new Slice(Infinity)));
      }
      default:
        return invalid();
    }
  } catch (error) {
    throw bindError(type, slot, error);
  }
}

/** What the client is told when a slot's value is refused. */
function bindError(type: PhysicalType, slot: number, error: unknown): unknown {
  if (error instanceof ParameterBindError) return error;
  if (
    error instanceof ExecutionError &&
    (error.sqlState === "54000" ||
      error.sqlState === "2202E" ||
      error.sqlState === "22001" ||
      error.sqlState === "22P02" ||
      error.sqlState === "22P05" ||
      error.sqlState === "22007" ||
      error.sqlState === "22008" ||
      error.sqlState === "22015")
  )
    return error;
  if (error instanceof DatetimeSyntaxError)
    return new ParameterBindError(error.message, slot, "22007");
  // A refusal that has PostgreSQL's code keeps it (a typmod cast's 22003 "numeric field
  // overflow"); the rest are values outside the accepted forms (22023).
  const state =
    type.kind === "enum" || error instanceof NumericInputError
      ? "22P02"
      : error instanceof NumericRangeError ||
          (error instanceof ExecutionError && error.sqlState === "22003")
        ? "22003"
        : "22023";
  const message = error instanceof Error ? error.message : String(error);
  return new ParameterBindError(
    state === "22023" || type.kind === "enum" ? `$${String(slot + 1)}: ${message}` : message,
    slot,
    state,
  );
}

/**
 * Batched NUMERIC binding casts a run of adjacent client slots of one declared type together:
 * one cast compiled per run, not per value (a multi-row INSERT names its NUMERIC columns side by
 * side). A run starts when conversion reaches it, never earlier, so a refusal of an earlier slot
 * comes first, as one slot at a time. Its work is bounded: at most `DECIMAL_RUN` slots, each a
 * short value (`batchable`) that a declared scale of at most `DECIMAL_RUN_SCALE` digits cannot
 * expand far, so a run stays far inside one slice. Other values bind one at a time.
 */
const DECIMAL_RUN = 64;
const DECIMAL_RUN_TEXT = 32;
const DECIMAL_RUN_SCALE = 38;

function batchable(value: ParameterValue | undefined): boolean {
  if (typeof value === "bigint") return value >= INT64_MIN && value <= INT64_MAX;
  // An exponent can expand a short text to many digits; such text binds one at a time.
  const text = typeof value === "number" ? String(value) : value;
  return (
    typeof text === "string" &&
    text.length <= DECIMAL_RUN_TEXT &&
    !text.includes("e") &&
    !text.includes("E")
  );
}

/** The end of the NUMERIC run that starts at `start`: adjacent client slots of its exact type. */
function decimalRunEnd(
  plan: PhysicalPlan,
  values: readonly ParameterValue[],
  start: number,
): number {
  const first = plan.parameters[start];
  if (
    first?.kind !== "decimal" ||
    (first.scale !== null && Math.abs(first.scale) > DECIMAL_RUN_SCALE)
  )
    return start;
  const limit = Math.min(plan.placeholderCount, start + DECIMAL_RUN);
  let end = start;
  while (end < limit && end !== plan.clockSlot && batchable(values[end])) {
    const type = plan.parameters[end];
    if (
      type?.kind !== "decimal" ||
      type.precision !== first.precision ||
      type.scale !== first.scale
    )
      break;
    end++;
  }
  return end;
}

/**
 * Slots `[start, end)` cast as one batch, each slot its own copy with the representation its own
 * one-row cast gives (safe coefficients unless it needs wide ones, specials only for a special
 * value), or null when any value would be refused: the caller then binds each slot alone, so
 * the refusal and its slot are exactly the per-slot path's.
 */
function castDecimalRun(
  plan: PhysicalPlan,
  type: Extract<PhysicalType, { kind: "decimal" }>,
  start: number,
  end: number,
  values: readonly ParameterValue[],
  charge: ByteCharge,
): FlatVector[] | null {
  const rows = end - start;
  const scales = new Uint16Array(rows);
  const coefficients = new Array<bigint>(rows);
  let specials: Uint8Array | null = null;
  for (let row = 0; row < rows; row++) {
    const value = values[start + row];
    if (typeof value === "bigint") {
      coefficients[row] = value;
      continue;
    }
    // materialize's `numeric(String(value))`, refusals left to it.
    const parsed = numericInput(String(value));
    if (parsed === "22P02" || parsed === "22003") return null;
    if (typeof parsed === "string") {
      specials ??= new Uint8Array(rows);
      specials[row] = parsed === "NaN" ? 1 : parsed === "Infinity" ? 2 : 3;
      coefficients[row] = 0n;
    } else {
      scales[row] = parsed.scale;
      coefficients[row] = parsed.coefficient;
    }
  }
  const source: FlatVector = {
    form: "flat",
    type: NUMERIC,
    length: rows,
    validity: null,
    data: {
      layout: "decimal",
      scale: null,
      scales,
      coefficients: { repr: "wide", values: coefficients },
      specials,
    },
  };
  const arena = new OutputArena(charge, rows);
  try {
    const compiled = compileCast(type, { type: NUMERIC, evaluate: () => source }, arena);
    const out = flatOf(compiled.evaluate({ length: rows, columns: [], selection: null }, null));
    const data = out.data;
    if (data.layout !== "decimal" || out.validity !== null) return null;
    const bound: FlatVector[] = [];
    for (let row = 0; row < rows; row++) {
      const special = specialAt(data, row);
      const coefficient = special === 0 ? coefficientAt(data, row) : 0n;
      const safe = coefficient >= -MAX_SAFE_BIG && coefficient <= MAX_SAFE_BIG;
      bound.push(
        vector(plan.parameters[start + row] ?? type, {
          layout: "decimal",
          scale: data.scale,
          scales: data.scale === null ? Uint16Array.of(scaleAt(data, row)) : null,
          coefficients: safe
            ? { repr: "safe", values: Float64Array.of(Number(coefficient)) }
            : { repr: "wide", values: [coefficient] },
          specials: special === 0 ? null : Uint8Array.of(special),
        }),
      );
    }
    return bound;
  } catch {
    return null;
  } finally {
    arena.close();
  }
}
const MAX_SAFE_BIG = BigInt(Number.MAX_SAFE_INTEGER);

function cast(
  type: PhysicalType,
  source: FlatVector,
  charge: ByteCharge,
  assignment = false,
): FlatVector {
  const arena = new OutputArena(charge, 1);
  const host = type.kind === "json" ? ensureRowExpressionHost(arena) : null;
  try {
    const compiled = compileCast(
      type,
      { type: source.type, evaluate: () => source },
      arena,
      assignment,
    );
    const out = flatOf(compiled.evaluate({ length: 1, columns: [], selection: null }, null));
    if (out.data.layout === "varlen") {
      const bytes = new Uint8Array(out.data.bytes);
      const offsets = new Int32Array(out.data.offsets);
      return vector(out.type, { layout: "varlen", bytes, offsets });
    }
    return out;
  } finally {
    host?.retire();
    arena.close();
  }
}
