/** Bounded views of already-validated native array values; never decode a growing
 * array into a JS element list. The bytes remain the array-value.ts format. */
import { DURABLE_FORMATS, requireHeader } from "../durable-format.js";
import {
  arrayElementTag,
  encodeArrayValue,
  MalformedArrayError,
  MAX_ARRAY_DIMENSIONS,
  type ArrayElement,
} from "../vector/array-value.js";
import type { PhysicalType } from "../types.js";
import type { Int64Values, Vector } from "../vector/vector.js";
import type { ByteCharge } from "../vector/varlen.js";
import { bigintBytes } from "../memory/governor.js";
import { ExecutionError } from "./errors.js";
import { ExpressionMemoryError } from "./kernels/vectors.js";
import { int64At } from "../vector/int64.js";
import { coefficientAt, scaleAt, specialAt } from "./kernels/numeric.js";
import { DECLINED, NO_ROOM } from "./kernels/jsonb-canonical-sync.js";
import { writeBytes } from "./kernels/json-parts.js";
import { flatOf, isValidSlot, slotIndex, slotOf } from "./kernels/vectors.js";
export interface NativeArray {
  readonly dimensions: readonly number[];
  readonly lowerBounds: readonly number[];
  readonly count: number;
  readonly nulls: Uint8Array | null;
  readonly payload: Uint8Array;
}
export function valueBytes(value: Vector, row: number): Uint8Array {
  const [flat, slot] = slotOf(value, row),
    d = flat.data;
  if (d.layout !== "varlen") throw new TypeError("Expected variable bytes");
  return d.bytes.subarray(d.offsets[slot] ?? 0, d.offsets[slot + 1] ?? 0);
}
/** `valueBytes` at `out[at]`: the position after them, or a refusal. */
export function writeVarlen(value: Vector, row: number, out: Uint8Array, at: number): number {
  const { data } = flatOf(value),
    slot = slotIndex(value, row);
  if (data.layout !== "varlen") return DECLINED;
  return writeBytes(data.bytes, data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0, out, at);
}
export function nativeArray(element: PhysicalType, bytes: Uint8Array): NativeArray {
  requireHeader("arrayValue", bytes, MalformedArrayError);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.length);
  if (bytes.length < 4 || bytes[1] !== arrayElementTag(element))
    throw new MalformedArrayError("Bad array element tag");
  const dims = bytes[2] ?? 0,
    flags = bytes[3] ?? 0;
  if (dims > MAX_ARRAY_DIMENSIONS || flags > 1 || bytes.length < 4 + 8 * dims)
    throw new MalformedArrayError("Bad array header");
  const dimensions: number[] = [],
    lowerBounds: number[] = [];
  let count = dims ? 1 : 0;
  for (let i = 0; i < dims; i++) {
    const n = view.getInt32(4 + 8 * i, true);
    if (n <= 0) throw new MalformedArrayError("Bad array dimension");
    dimensions.push(n);
    lowerBounds.push(view.getInt32(8 + 8 * i, true));
    count *= n;
  }
  const start = 4 + 8 * dims,
    bitmap = flags ? Math.ceil(count / 8) : 0;
  if (!Number.isSafeInteger(count) || count > 0x7fffffff || start + bitmap > bytes.length)
    throw new MalformedArrayError("Bad array cardinality");
  return {
    dimensions,
    lowerBounds,
    count,
    nulls: flags ? bytes.subarray(start, start + bitmap) : null,
    payload: bytes.subarray(start + bitmap),
  };
}
/** PostgreSQL ArrayCheckBounds checks the one-past-end bound when constructing
 * an array. Identity concatenation returns its input without that construction. */
export function arrayFunctionBounds(dimensions: readonly number[], lower: readonly number[]): void {
  let count = dimensions.length ? 1 : 0;
  for (const [i, n] of dimensions.entries()) {
    count *= n;
    if (!Number.isSafeInteger(count) || count > 0x7fffffff || (lower[i] ?? 1) + n > 0x7fffffff)
      throw new ExecutionError("array bound is too large", "MINNOW_ARRAY_BOUNDS", "54000");
  }
}
export function arrayHeader(
  element: PhysicalType,
  dimensions: readonly number[],
  lowerBounds: readonly number[],
  nulls: boolean,
): Uint8Array {
  const bytes = new Uint8Array(4 + 8 * dimensions.length),
    view = new DataView(bytes.buffer);
  bytes[0] = DURABLE_FORMATS.arrayValue.version;
  bytes[1] = arrayElementTag(element);
  bytes[2] = dimensions.length;
  bytes[3] = Number(nulls);
  for (let i = 0; i < dimensions.length; i++) {
    view.setInt32(4 + 8 * i, dimensions[i] ?? 0, true);
    view.setInt32(8 + 8 * i, lowerBounds[i] ?? 1, true);
  }
  return bytes;
}
const FIXED = new DataView(new ArrayBuffer(8));
function putFixed(bytes: number, out: Uint8Array, at: number): number {
  for (let k = 0; k < bytes; k++) out[at++] = FIXED.getUint8(k);
  return at;
}
function putInt32(value: number, out: Uint8Array, at: number): number {
  out[at] = value;
  out[at + 1] = value >>> 8;
  out[at + 2] = value >>> 16;
  out[at + 3] = value >>> 24;
  return at + 4;
}
function putInt64(values: Int64Values, slot: number, out: Uint8Array, at: number): number {
  if (values.repr === "safe") {
    const value = values.values[slot] ?? 0,
      high = Math.floor(value / 0x1_0000_0000);
    return putInt32(high, out, putInt32(value - high * 0x1_0000_0000, out, at));
  }
  FIXED.setBigInt64(0, values.values[slot] ?? 0n, true);
  return putFixed(8, out, at);
}
/**
 * One non-null scalar in the element encoding of vector/array-value.ts, at `out[at]`: the bytes
 * `ArrayElementBytes` gives, with nothing allocated. Returns the position after it, `NO_ROOM`, or
 * `DECLINED` for a wide coefficient and for a value its type cannot hold (the codec's error).
 */
export function writeArrayElement(value: Vector, row: number, out: Uint8Array, at: number): number {
  const { data } = flatOf(value),
    slot = slotIndex(value, row),
    { type } = value;
  if (data.layout === "varlen") {
    const start = data.offsets[slot] ?? 0,
      length = (data.offsets[slot + 1] ?? 0) - start;
    if (out.length - at < 4 + length) return NO_ROOM;
    return writeBytes(data.bytes, start, start + length, out, putInt32(length, out, at));
  }
  // The widest fixed element: a NUMERIC's tag, scale, length and eight coefficient bytes.
  if (out.length - at < 16) return NO_ROOM;
  switch (data.layout) {
    case "bool":
      out[at] = data.values[slot] === 0 ? 0 : 1;
      return at + 1;
    case "i32": {
      const item = data.values[slot] ?? 0;
      if (type.kind === "int32" && type.bits === 16 && (item << 16) >> 16 !== item) return DECLINED;
      return putInt32(item, out, at);
    }
    case "f32":
      FIXED.setFloat32(0, data.values[slot] ?? 0, true);
      return putFixed(4, out, at);
    case "f64":
      FIXED.setFloat64(0, data.values[slot] ?? 0, true);
      return putFixed(8, out, at);
    case "int64":
      return type.kind === "time" ? DECLINED : putInt64(data.values, slot, out, at);
    case "fixed16":
      return writeBytes(data.bytes, 16 * slot, 16 * (slot + 1), out, at);
    case "interval":
      at = putInt32(data.days[slot] ?? 0, out, putInt32(data.months[slot] ?? 0, out, at));
      return putInt64(data.micros, slot, out, at);
    case "decimal": {
      const special = data.specials?.[slot] ?? 0;
      if (special !== 0) {
        out[at] = special;
        return at + 1;
      }
      if (data.coefficients.repr !== "safe") return DECLINED;
      const scale = scaleAt(data, slot),
        coefficient = data.coefficients.values[slot] ?? 0,
        negative = coefficient < 0;
      out[at] = 0;
      out[at + 1] = scale;
      out[at + 2] = scale >>> 8;
      // Minimal two's complement: for a negative value the complement of −value − 1's bytes.
      const start = at + 7;
      let end = start,
        rest = negative ? -coefficient - 1 : coefficient,
        byte: number;
      do {
        byte = rest % 256;
        out[end++] = negative ? ~byte : byte;
        rest = (rest - byte) / 256;
      } while (rest > 0);
      if (byte >= 128) out[end++] = negative ? 255 : 0;
      putInt32(end - start, out, at + 3);
      return end;
    }
  }
}
/** Hex spelling, sign normalization, codec writer and final bytes coexist for one
 * coefficient. Twelve times its native size covers those linear copies, including
 * validation spelling; fixed scalars and borrowed strings need only bounded headers. */
export function arrayElementScratch(value: Vector, row: number): number {
  const [flat, slot] = slotOf(value, row),
    d = flat.data;
  return d.layout === "decimal" && d.coefficients.repr === "wide"
    ? 4096 + 12 * bigintBytes(coefficientAt(d, slot))
    : 2048;
}
/** One scalar's encoding only. Variable data is borrowed, not copied. Fixed/numeric
 * codecs retain their existing exact representation and round-trip checks; their
 * bounded temporary writer is prepaid before constructing it. */
export class ArrayElementBytes {
  readonly parts: readonly Uint8Array[];
  readonly length: number;
  readonly #charged: number;
  #closed = false;
  constructor(
    value: Vector,
    row: number,
    readonly charge: ByteCharge,
    prepaid = false,
  ) {
    const [flat, slot] = slotOf(value, row),
      d = flat.data;
    this.#charged = arrayElementScratch(value, row);
    if (!prepaid && !charge.allocate(this.#charged)) throw new ExpressionMemoryError(this.#charged);
    try {
      if (!isValidSlot(value, row)) {
        this.parts = [];
        this.length = 0;
        return;
      }
      if (d.layout === "varlen") {
        const payload = valueBytes(value, row),
          header = new Uint8Array(4);
        new DataView(header.buffer).setUint32(0, payload.length, true);
        this.parts = [header, payload];
        this.length = 4 + payload.length;
        return;
      }
      let item: ArrayElement;
      switch (d.layout) {
        case "bool":
          item = d.values[slot] !== 0;
          break;
        case "i32":
        case "f32":
        case "f64":
          item = d.values[slot] ?? 0;
          break;
        case "int64":
          item = int64At(d.values, slot);
          break;
        case "fixed16":
          item = d.bytes.subarray(16 * slot, 16 * (slot + 1));
          break;
        case "interval":
          item = {
            months: d.months[slot] ?? 0,
            days: d.days[slot] ?? 0,
            micros: int64At(d.micros, slot),
          };
          break;
        case "decimal": {
          const s = specialAt(d, slot);
          item = {
            coefficient: s ? 0n : coefficientAt(d, slot),
            scale: scaleAt(d, slot),
            ...(s
              ? {
                  special:
                    s === 1
                      ? ("NaN" as const)
                      : s === 2
                        ? ("Infinity" as const)
                        : ("-Infinity" as const),
                }
              : {}),
          };
          break;
        }
      }
      const encoded = encodeArrayValue(value.type, {
        dimensions: [1],
        lowerBounds: [1],
        elements: [item],
      });
      this.parts = [encoded.subarray(12)];
      this.length = encoded.length - 12;
    } catch (error) {
      charge.free(this.#charged);
      throw error;
    }
  }
  close(): void {
    if (!this.#closed) {
      this.#closed = true;
      this.charge.free(this.#charged);
    }
  }
}
