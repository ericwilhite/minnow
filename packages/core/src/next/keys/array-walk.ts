/**
 * Reads one encoded SQL array (vector/array-value.ts) in place: its shape, then each element's
 * bytes, without a decoded copy. The bytes are a stored or computed value, already validated.
 */
import { VALUE_CODECS } from "../durable-value-format.js";
import type { PhysicalType } from "../types.js";
import { arrayElementTag, integerFromTwosComplement } from "../vector/array-value.js";
import type { DecimalKey } from "./key-encoding.js";

const TAG = VALUE_CODECS.arrayElement;
/** Bytes of a fixed-width element; a NUMERIC and a variable-width one tell their own length. */
const WIDTHS = new Map<number, number>([
  [TAG.bool, 1],
  [TAG.int16, 4],
  [TAG.int32, 4],
  [TAG.date, 4],
  [TAG.float32, 4],
  [TAG.int64, 8],
  [TAG.float64, 8],
  [TAG.time, 8],
  [TAG.timestamp, 8],
  [TAG.timestamptz, 8],
  [TAG.interval, 16],
  [TAG.uuid, 16],
]);
const SPECIALS = [undefined, "NaN", "Infinity", "-Infinity"] as const;

const EMPTY = new Uint8Array(0);
const EMPTY_VIEW = new DataView(EMPTY.buffer);

export class ArrayWalk {
  dimensions = 0;
  /** The number of elements. */
  count = 0;
  /** After `next()`: the element's payload is `start..end` of `bytes`, unless `isNull`. */
  start = 0;
  end = 0;
  isNull = false;
  bytes: Uint8Array = EMPTY;
  view: DataView = EMPTY_VIEW;
  #base = 0;
  #nulls = -1;
  #index = 0;
  #at = 0;
  readonly #width: number;
  readonly #decimal: boolean;

  constructor(element: PhysicalType) {
    const tag = arrayElementTag(element);
    this.#width = WIDTHS.get(tag) ?? 0;
    this.#decimal = tag === TAG.decimal;
  }

  /** Starts at the encoded array at `start` of `bytes`. */
  open(bytes: Uint8Array, start: number): void {
    if (bytes !== this.bytes) {
      this.bytes = bytes;
      this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    }
    this.#base = start + 4;
    this.dimensions = bytes[start + 2] ?? 0;
    this.count = this.dimensions === 0 ? 0 : 1;
    for (let d = 0; d < this.dimensions; d++) this.count *= this.length(d);
    this.#at = this.#base + 8 * this.dimensions;
    this.#nulls = -1;
    if (((bytes[start + 3] ?? 0) & 1) === 1) {
      this.#nulls = this.#at;
      this.#at += (this.count + 7) >>> 3;
    }
    this.#index = 0;
  }

  /** Drops the buffer it read. */
  release(): void {
    this.bytes = EMPTY;
    this.view = EMPTY_VIEW;
  }

  length(dimension: number): number {
    return this.view.getInt32(this.#base + 8 * dimension, true);
  }
  lowerBound(dimension: number): number {
    return this.view.getInt32(this.#base + 8 * dimension + 4, true);
  }
  /** Where the elements begin (before the first `next()`): the array's shape is before it. */
  get elements(): number {
    return this.#at;
  }
  get hasNulls(): boolean {
    return this.#nulls >= 0;
  }

  next(): boolean {
    const index = this.#index;
    if (index >= this.count) return false;
    this.#index = index + 1;
    this.isNull =
      this.#nulls >= 0 &&
      (((this.bytes[this.#nulls + (index >>> 3)] ?? 0) >>> (index & 7)) & 1) === 1;
    if (this.isNull) return true;
    this.start = this.#at;
    if (this.#width > 0) this.end = this.start + this.#width;
    else if (!this.#decimal) {
      this.start += 4;
      this.end = this.start + this.view.getUint32(this.#at, true);
    } else
      this.end =
        this.bytes[this.start] !== 0
          ? this.start + 1
          : this.start + 7 + this.view.getUint32(this.start + 3, true);
    this.#at = this.end;
    return true;
  }

  /** The current element of a NUMERIC array. */
  decimal(): DecimalKey {
    const special = SPECIALS[this.bytes[this.start] ?? 0];
    if (special !== undefined) return { coefficient: 0n, scale: 0, special };
    return {
      coefficient: integerFromTwosComplement(this.bytes.subarray(this.start + 7, this.end)),
      scale: this.view.getUint16(this.start + 1, true),
    };
  }
}
