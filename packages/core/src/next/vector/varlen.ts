/**
 * Variable-width (UTF-8 / bytes) vector data: a reusable builder for kernels that produce
 * strings, byte comparison for equality and C-collation order, and the one place a stored value
 * becomes a JS string.
 *
 * Contract: equality and hashing of text are on bytes, and the default order
 * is byte order (PostgreSQL's C collation, = code point order). An explicit ICU collation orders
 * by query-wide ranks computed with `Intl.Collator` (ties broken by bytes), or, when the distinct
 * values do not fit the grant, by an external comparison sort; neither derives sort-key bytes,
 * which JavaScript cannot. `decodeUtf8` runs only when a value leaves the engine, or on that
 * collation fallback.
 */
import { BATCH_TARGET_BYTES, type VectorData } from "./vector.js";
import { encodeUtf8Into, utf8Length } from "../utf8.js";
export { utf8Length } from "../utf8.js";

/**
 * Maximum byte length copied with a JS byte loop instead of `Uint8Array.set(subarray)`.
 * Below this threshold, avoiding a per-value `subarray` view wins; above it, native `set` wins.
 */
export const SHORT_COPY_BYTES = 64;

type VarlenData = Extract<VectorData, { layout: "varlen" }>;

/** Compare a UTF-8 slot with an existing label without allocating either representation. */
export function varlenMatchesString(data: VarlenData, slot: number, label: string): boolean {
  let cursor = data.offsets[slot] ?? 0;
  const end = data.offsets[slot + 1] ?? 0;
  for (let i = 0; i < label.length; i++) {
    const point = label.codePointAt(i) ?? 0;
    if (point > 0xffff) i++;
    const width = point < 0x80 ? 1 : point < 0x800 ? 2 : point < 0x10000 ? 3 : 4;
    if (cursor + width > end) return false;
    const first =
      width === 1
        ? point
        : width === 2
          ? 0xc0 | (point >>> 6)
          : width === 3
            ? 0xe0 | (point >>> 12)
            : 0xf0 | (point >>> 18);
    if (data.bytes[cursor++] !== first) return false;
    for (let shift = (width - 2) * 6; shift >= 0; shift -= 6)
      if (data.bytes[cursor++] !== (0x80 | ((point >>> shift) & 0x3f))) return false;
  }
  return cursor === end;
}

// SQL TEXT has no transport BOM: U+FEFF is a stored character, including at offset zero.
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/**
 * The slice of a memory grant a builder needs (memory/governor.ts `Grant` satisfies it):
 * allocation out of the grant's held bytes, growing a spillable grant for any shortfall.
 */
export interface ByteCharge {
  /** Optional encoding optimizations may decline without requesting async admission. With
   * `grow`, a shortfall may first be taken from free governor credit (never waiting). */
  tryAllocate?(bytes: number, reserve?: number, grow?: boolean): boolean;
  /** Fund the required step before any buffer. Optional headroom is best effort,
   * synchronous and never part of a minimum or an asynchronous admission. */
  preflightAllocation?(bytes: number, optionalBytes?: number): void;
  allocate(bytes: number): boolean;
  free(bytes: number): void;
  /** Live bytes currently charged against the underlying grant, when backed by one. */
  readonly allocated?: number;
}

/**
 * - `ok`: appended.
 * - `full`: not appended; the batch already holds rows and this value would pass the byte target.
 *   Emit the batch, `reset`, and append again.
 * - `denied`: not appended; the grant could not supply the bytes. Spill, or borrow a progress
 *   loan (memory/governor.ts rule 5, the pipeline returns `blocked` meanwhile), then append again:
 *   the retry allocates from the loaned bytes.
 */
export type AppendResult = "ok" | "full" | "denied";

/**
 * Builds varlen data row by row into buffers reused across batches, under a memory grant.
 *
 * - Every byte it holds is allocated from its grant: the initial arena and offsets at construction
 *   (inside the operator's admitted minimum, so a non-spillable grant works), and each growth
 *   before it happens, with the old and new arenas both allocated while the copy runs.
 * - A batch stops at `targetBytes` (`full`), except that one value larger than the target may fill
 *   an empty batch on its own if the grant admits it.
 * - `reset` starts the next batch; if an oversized value grew the arena past the target, it shrinks
 *   back to the initial size and returns the difference to the grant.
 */
export class VarlenBuilder {
  readonly #charge: ByteCharge;
  readonly #targetBytes: number;
  readonly #initialBytes: number;
  #bytes: Uint8Array;
  readonly #offsets: Int32Array;
  #rows = 0;
  #used = 0;

  constructor(
    capacityRows: number,
    charge: ByteCharge,
    targetBytes = BATCH_TARGET_BYTES,
    initialBytes = 1024,
  ) {
    this.#charge = charge;
    this.#targetBytes = targetBytes;
    this.#initialBytes = Math.max(16, initialBytes);
    if (!charge.allocate(this.#initialBytes + (capacityRows + 1) * 4))
      throw new RangeError("A varlen builder's minimum must be admitted before it is built");
    this.#bytes = new Uint8Array(this.#initialBytes);
    this.#offsets = new Int32Array(capacityRows + 1);
  }

  get rows(): number {
    return this.#rows;
  }

  /** Bytes the builder holds, all of them charged to its grant. */
  get retainedBytes(): number {
    return this.#bytes.byteLength + this.#offsets.byteLength;
  }

  reset(): void {
    this.#rows = 0;
    this.#used = 0;
    if (this.#bytes.length > Math.max(this.#targetBytes, this.#initialBytes)) {
      this.#charge.free(this.#bytes.length - this.#initialBytes);
      this.#bytes = new Uint8Array(this.#initialBytes);
    }
  }

  #admit(extra: number): AppendResult {
    if (this.#rows + 1 >= this.#offsets.length) return "full";
    const needed = this.#used + extra;
    if (needed > this.#targetBytes && this.#rows > 0) return "full";
    if (needed <= this.#bytes.length) return "ok";
    let size = this.#bytes.length * 2;
    while (size < needed) size *= 2;
    if (this.#rows > 0 || needed <= this.#targetBytes)
      size = Math.min(size, Math.max(needed, this.#targetBytes));
    else size = needed;
    // Old and new arenas coexist during the copy: charge the new one in full first.
    if (!this.#charge.allocate(size)) return "denied";
    const grown = new Uint8Array(size);
    grown.set(this.#bytes.subarray(0, this.#used));
    this.#charge.free(this.#bytes.length);
    this.#bytes = grown;
    return "ok";
  }

  #close(): void {
    this.#rows += 1;
    this.#offsets[this.#rows] = this.#used;
  }

  appendBytes(source: Uint8Array, start = 0, end = source.length): AppendResult {
    const result = this.#admit(end - start);
    if (result !== "ok") return result;
    this.#bytes.set(source.subarray(start, end), this.#used);
    this.#used += end - start;
    this.#close();
    return "ok";
  }

  /** Encodes a JS string (input boundary only: parameters, literals, inserted rows). */
  appendString(value: string): AppendResult {
    const length = utf8Length(value);
    const result = this.#admit(length);
    if (result !== "ok") return result;
    const written = encodeUtf8Into(value, this.#bytes.subarray(this.#used), length);
    this.#used += written;
    this.#close();
    return "ok";
  }

  /** An empty slot (for a null row; the validity bitmap carries the null). */
  appendEmpty(): AppendResult {
    if (this.#rows + 1 >= this.#offsets.length) return "full";
    this.#close();
    return "ok";
  }

  /** Drops rows past `rows` (a partially filled slot after `full`/`denied`). */
  truncate(rows: number): void {
    if (rows < 0 || rows > this.#rows) throw new RangeError("Truncate outside the builder");
    this.#rows = rows;
    this.#used = this.#offsets[rows] ?? 0;
  }

  /** The built data. Views alias the builder's buffers until the next `reset`. */
  data(): VarlenData {
    return {
      layout: "varlen",
      bytes: this.#bytes.subarray(0, this.#used),
      offsets: this.#offsets.subarray(0, this.#rows + 1),
    };
  }

  /** Returns everything to the grant. The builder is unusable afterwards. */
  close(): void {
    this.#charge.free(this.retainedBytes);
    this.#bytes = new Uint8Array(0);
  }
}

export function valueLength(data: VarlenData, index: number): number {
  return (data.offsets[index + 1] ?? 0) - (data.offsets[index] ?? 0);
}

/** Unsigned byte order (= code point order for UTF-8, PostgreSQL's C collation): −1, 0, 1. */
export function compareBytes(
  left: Uint8Array,
  leftStart: number,
  leftEnd: number,
  right: Uint8Array,
  rightStart: number,
  rightEnd: number,
): number {
  const length = Math.min(leftEnd - leftStart, rightEnd - rightStart);
  for (let k = 0; k < length; k++) {
    const difference = (left[leftStart + k] ?? 0) - (right[rightStart + k] ?? 0);
    if (difference !== 0) return difference < 0 ? -1 : 1;
  }
  const difference = leftEnd - leftStart - (rightEnd - rightStart);
  return difference === 0 ? 0 : difference < 0 ? -1 : 1;
}

/**
 * Writes `base + i` to `out[at …]` for each value `i` of `[from, to)` whose bytes are `value`, and
 * returns how many. Compared from the end: values of one column often start alike.
 */
export function findBytes(
  bytes: Uint8Array,
  offsets: Int32Array | Uint8Array | Uint16Array | Uint32Array,
  value: Uint8Array,
  from: number,
  to: number,
  out: Uint16Array,
  at: number,
  base: number,
): number {
  const size = value.length;
  let count = 0;
  let end = offsets[from] ?? 0;
  for (let i = from; i < to; i++) {
    const start = end;
    end = offsets[i + 1] ?? 0;
    if (end - start !== size) continue;
    let k = size - 1;
    while (k >= 0 && bytes[start + k] === value[k]) k--;
    if (k < 0) out[at + count++] = base + i;
  }
  return count;
}

/**
 * Slot `index` as a JS string — the output boundary only. Short ASCII takes a loop without the
 * decoder call; anything else goes through a fatal TextDecoder (stored text is valid UTF-8, so a
 * failure is corruption, not data).
 */
export function decodeUtf8(data: VarlenData, index: number): string {
  const start = data.offsets[index] ?? 0;
  const end = data.offsets[index + 1] ?? 0;
  if (end - start <= 32) {
    let ascii = true;
    for (let k = start; k < end; k++)
      if ((data.bytes[k] ?? 0) >= 0x80) {
        ascii = false;
        break;
      }
    if (ascii) {
      let text = "";
      for (let k = start; k < end; k++) text += String.fromCharCode(data.bytes[k] ?? 0);
      return text;
    }
  }
  return decoder.decode(data.bytes.subarray(start, end));
}
