/** What the values of a live query take while the owner keeps them: its parameters and its result. */
import { LIVE_MOVED_BYTES } from "./constants.js";
import { stringBytes } from "../memory/governor.js";
import {
  arrayBufferState,
  isArrayBufferBrand,
  isSharedMemory,
  viewedBuffer,
} from "../buffer-brand.js";
import type { Frame, TightFrame } from "./tight-frame.js";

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

/**
 * Frames below this much data are joined with what follows so wide-column object overhead is
 * amortized; a lone frame with at least this much stays as it came.
 */
export const JOINED_BYTES = LIVE_FRAME_BYTES;
/** The frames before the one that reaches `JOINED_BYTES`, and that one (`<= LIVE_FRAME_BYTES`). */
export const LARGEST_FRAME_BYTES = JOINED_BYTES + LIVE_FRAME_BYTES;

/**
 * Transfer bytes of `frame` split into raw bytes (`data`), per-row payload bytes (`rowData`,
 * excluding varlen `offsets[0]` sentinels and validity bitmap word-rounding slack), varlen
 * sentinel bytes (`sentinel`), and moved buffer bytes (`moved`).
 */
export function frameDataBytes(
  { payload, transfer }: Frame,
  unused = 0,
): {
  readonly data: number;
  readonly rowData: number;
  readonly sentinel: number;
  readonly moved: number;
} {
  let data = 0;
  let moved = 0;
  const transferred = new Set<ArrayBufferLike>();
  for (const buffer of transfer) {
    transferred.add(buffer);
    data += buffer.byteLength;
    if (buffer.byteLength >= LIVE_MOVED_BYTES) moved += buffer.byteLength;
  }
  // Each varlen column's offsets array carries a 4-byte sentinel (offsets[0]) per frame, and
  // each validity bitmap rounds up to 32-bit words per frame rather than 1 bit per row.
  let rawSentinel = 0;
  let rawValiditySlack = 0;
  const seenOffsets = new Set<ArrayBufferLike>();
  const seenValidity = new Set<ArrayBufferLike>();
  for (const column of payload.columns) {
    if (column.form === "constant") continue;
    if (column.validity !== null) {
      const { buffer } = column.validity;
      if (!seenValidity.has(buffer) && transferred.has(buffer)) {
        seenValidity.add(buffer);
        rawValiditySlack += Math.max(0, buffer.byteLength - column.length / 8);
      }
    }
    if (column.form !== "flat" || column.data.layout !== "varlen") continue;
    if (column.data.offsets.byteLength < 4) continue;
    const { buffer } = column.data.offsets;
    if (seenOffsets.has(buffer) || !transferred.has(buffer)) continue;
    seenOffsets.add(buffer);
    rawSentinel += 4;
  }
  const usable = Math.max(0, data - unused);
  const sentinel = Math.min(rawSentinel, usable);
  const validitySlack = Math.min(rawValiditySlack, usable - sentinel);
  return { data, rowData: usable - sentinel - validitySlack, sentinel, moved };
}

/**
 * The size of a result, frame by frame. When memory is short a run makes many small frames, each
 * with its objects and headers, and the same rows then take several times as much until they are
 * joined (join-frames.ts): `bytes` is about what they take then. `least` is what they take in the
 * largest frames there are, which a run with more memory might make: it never takes less. A row can
 * be larger than such a frame, so `least` is never more than `bytes`.
 */
export class ResultSize {
  /** Of all frames, and of the small ones. */
  readonly #all = { counted: 0, data: 0, frames: 0 };
  readonly #small = { counted: 0, data: 0, frames: 0 };
  rows = 0;
  /** What the frames take as they are, one by one. */
  apart = 0;
  #around = 0;
  #leastAround = Infinity;
  #moved = 0;
  #cols = 0;
  /** Returns what `frame` itself takes. */
  add(frame: TightFrame): number {
    const { payload, unused } = frame;
    const bytes = valueBytes(payload);
    this.rows += payload.rowCount;
    this.apart += bytes;
    this.#cols = Math.max(this.#cols, payload.columns.length);
    const { data, rowData, sentinel, moved } = frameDataBytes(frame, unused);
    this.#moved += moved;
    for (const sum of data < JOINED_BYTES ? [this.#all, this.#small] : [this.#all]) {
      sum.counted += bytes - unused;
      sum.data += rowData;
      sum.frames++;
    }
    // Leave validity word-rounding slack out of `around` / `leastAround` so small frames with
    // nulls do not overcharge every joined frame's overhead.
    const around = bytes - data + sentinel;
    this.#around = Math.max(this.#around, around);
    this.#leastAround = Math.min(this.#leastAround, around);
    return bytes;
  }
  /** Extra scratch above `JOINING_BYTES` for one joined frame's wrappers and validity bitmaps. */
  get joiningOverhead(): number {
    return Math.ceil(this.#around + 132 * this.#cols);
  }
  /** What of it sending copies and does not move. */
  get copied(): number {
    return Math.max(0, this.bytes - this.#moved);
  }
  get bytes(): number {
    const { counted, data, frames } = this.#small;
    if (frames === 0) return this.#all.counted;
    const avg = data / frames;
    const group =
      avg > 0 ? Math.min(LARGEST_FRAME_BYTES, avg * Math.ceil(JOINED_BYTES / avg)) : JOINED_BYTES;
    const joined = data + this.#around * Math.ceil(data / group);
    return Math.ceil(this.#all.counted - counted + Math.min(counted, joined));
  }
  get least(): number {
    const { counted, data } = this.#all;
    if (counted === 0) return 0;
    const joined = data + this.#leastAround * Math.ceil(data / LARGEST_FRAME_BYTES);
    return Math.floor(Math.min(this.bytes, joined));
  }
}
