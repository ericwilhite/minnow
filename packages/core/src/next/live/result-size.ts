/** What the values of a live query take while the owner keeps them: its parameters and its result. */
import { LIVE_MOVED_BYTES } from "./constants.js";
import { stringBytes } from "../memory/governor.js";
import {
  arrayBufferState,
  isArrayBufferBrand,
  isSharedMemory,
  viewedBuffer,
} from "../buffer-brand.js";
import type { TightFrame } from "./tight-frame.js";

/** What a run is asked to put in one frame of its result. */
export const LIVE_FRAME_BYTES = 64 * 1024;

/** Budget captured parameters before structured clone. Includes array/object/map descriptors. */
export function valueBytes(value: unknown): number {
  if (typeof value === "string") return stringBytes(value);
  if (typeof value === "bigint") return 64 + value.toString(16).length;
  if (value === null || typeof value !== "object") return 32;
  if (isSharedMemory(value))
    throw new TypeError("The owner protocol does not accept SharedArrayBuffer values");
  if (isArrayBufferBrand(value)) return 128 + (arrayBufferState(value)?.byteLength ?? 0);
  if (ArrayBuffer.isView(value)) {
    // Structured clone copies the complete backing store, even for a narrow parameter view: its
    // real buffer (internal slot), not what an own `buffer` property claims.
    const buffer = viewedBuffer(value);
    return (
      128 + (buffer === undefined ? 0 : (arrayBufferState(buffer as ArrayBuffer)?.byteLength ?? 0))
    );
  }
  if (value instanceof Date) return 64;
  let bytes = 128;
  if (Array.isArray(value)) {
    for (const item of value) bytes += 48 + valueBytes(item);
    return bytes;
  }
  const rec = value as Record<string, unknown>;
  for (const key in rec) {
    if (Object.hasOwn(rec, key)) bytes += stringBytes(key) + valueBytes(rec[key]);
  }
  return bytes;
}

/** From this much data on, small frames are joined; a frame that a run had the memory for has more. */
export const JOINED_BYTES = LIVE_FRAME_BYTES / 2;
/** The small ones before one that is not, and that one. */
const LARGEST_FRAME_BYTES = JOINED_BYTES + LIVE_FRAME_BYTES;

/**
 * The size of a result, frame by frame. When memory is short a run makes many small frames, each
 * with its objects and headers, and the same rows then take several times as much until they are
 * joined (join-frames.ts): `bytes` is about what they take then. `least` is what they take in the
 * largest frames there are, which a run with more memory might make: it never takes less. A row can
 * be larger than such a frame, so `least` is never more than `bytes`.
 */
export class ResultSize {
  /** Of all frames, and of the small ones. */
  readonly #all = { counted: 0, data: 0 };
  readonly #small = { counted: 0, data: 0 };
  rows = 0;
  /** What the frames take as they are, one by one. */
  apart = 0;
  #around = 0;
  #leastAround = Infinity;
  #moved = 0;
  /** Returns what `frame` itself takes. */
  add({ payload, transfer, unused }: TightFrame): number {
    const bytes = valueBytes(payload);
    this.rows += payload.rowCount;
    this.apart += bytes;
    let data = 0;
    for (const { byteLength } of transfer) {
      data += byteLength;
      if (byteLength >= LIVE_MOVED_BYTES) this.#moved += byteLength;
    }
    for (const sum of data < JOINED_BYTES ? [this.#all, this.#small] : [this.#all]) {
      sum.counted += bytes - unused;
      sum.data += data - unused;
    }
    this.#around = Math.max(this.#around, bytes - data);
    this.#leastAround = Math.min(this.#leastAround, bytes - data);
    return bytes;
  }
  /** What of it sending copies and does not move. */
  get copied(): number {
    return Math.max(0, this.bytes - this.#moved);
  }
  get bytes(): number {
    const { counted, data } = this.#small,
      joined = data + this.#around * Math.ceil(data / LARGEST_FRAME_BYTES);
    return this.#all.counted - counted + Math.min(counted, joined);
  }
  get least(): number {
    const { counted, data } = this.#all;
    if (counted === 0) return 0;
    const joined = data + this.#leastAround * Math.ceil(data / LARGEST_FRAME_BYTES);
    return Math.min(this.bytes, joined);
  }
}
