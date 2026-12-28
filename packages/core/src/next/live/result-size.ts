/** What the values of a live query take while the owner keeps them: its parameters and its result. */
import type { FramePayload } from "../owner/frame.js";
import { stringBytes } from "../memory/governor.js";
import {
  arrayBufferState,
  isArrayBufferBrand,
  isSharedMemory,
  viewedBuffer,
} from "../buffer-brand.js";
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
 * The size of a result, frame by frame. When memory is short a run makes many small frames, each
 * with its objects and headers, and the same rows then count several times as much. `bytes` is about
 * what they take in full frames, however they came.
 */
export class ResultSize {
  #counted = 0;
  #data = 0;
  #around = 0;
  /** Returns what `frame` itself takes. */
  add(frame: {
    readonly payload: FramePayload;
    readonly transfer: readonly ArrayBuffer[];
  }): number {
    const bytes = valueBytes(frame.payload);
    let data = 0;
    for (const buffer of frame.transfer) data += buffer.byteLength;
    this.#counted += bytes;
    this.#data += data;
    this.#around = Math.max(this.#around, bytes - data);
    return bytes;
  }
  get bytes(): number {
    const frames = Math.ceil(this.#data / LIVE_FRAME_BYTES);
    return Math.min(this.#counted, this.#data + this.#around * frames);
  }
}
