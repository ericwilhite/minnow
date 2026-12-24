/**
 * The hash join's table over the rows of a `ColumnStore` (track B7).
 *
 * ## Shapes (chosen at build from the exact build size, design-joins-agg-spill.md "Tables")
 * - **Direct**: one integer key column (or a null-free double column of certified safe integers)
 *   whose values span at most
 *   `max(1,024, 4 × rows)` (and ≤ 2^26) values: `heads[key − min]`. No hashing, one read.
 * - **Inline words**: open addressing, linear probing, ≤ 70 % load. A slot is `[head, w0 …]`:
 *   the key's canonical words (join-keys.ts) sit next to the head, so a probe touches one cache
 *   line. Capacity is a power of two.
 * - **Bytes**: a slot is `[head, hash]`; a hash match compares the key bytes (the build column's
 *   own UTF-8 bytes for one text key, else the equality encoding kept per chunk).
 * - `head` is build row + 1 (0 = empty). Equal keys chain through `next` (allocated on the first
 *   duplicate), so `unique` tells the probe it can skip chains.
 *
 * Slots use the bits of `levelHash(h, level)` after its top four, which route partitions, so a
 * table over some partitions of one level is still evenly loaded.
 *
 * ## Memory
 * Every array is allocated from the charge before it exists; `build` returns null when refused,
 * leaving nothing allocated, and the join spills instead (grant-or-spill).
 */
import type { ByteCharge } from "../vector/varlen.js";
import type { Vector } from "../vector/vector.js";
import { KeyBatch } from "../keys/key-encoding.js";
import {
  HASH_SEED,
  KEY_STEP_BYTES,
  KeyScratch,
  KeyWork,
  bytesEqual,
  equalJob,
  fmix32,
  shortKeyCompare,
  shortKeyCompareView,
  LONG_KEY_BYTES,
  extractKeys,
  extractKeysJob,
  keyStepRows,
  levelHash,
  type KeyLayout,
} from "./join-keys.js";
import type { ColumnStore } from "./column-store.js";
import { Slice, runToEnd, type SlicedJob } from "./slices.js";

const MAX_LOAD = 0.7;
const DIRECT_LIMIT = 1 << 26;
/** Tables larger than this get the touch pass (overlaps cache misses across a batch). */
const TOUCH_BYTES = 512 << 10;
/** Retained metadata charge for each cached chunk DataView (governor.ts:29-31). */
const RAW_VIEW_BYTES = 64;

/** One store chunk's encoded keys, appended in key-byte steps (charged as it grows). */
interface EncodedChunk {
  bytes: Uint8Array;
  readonly offsets: Int32Array;
  used: number;
}

/** Non-generator tight loops for JoinTable.#tryDirect / #insertAll so V8 compiles them into register loops. */
const RANGE_OUT = new Float64Array(2);

/* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
function scanDirectRangeI32(iv: Int32Array, len: number, min: number, max: number): void {
  for (let i = 0; i < len; i++) {
    const value = iv[i] as number;
    if (value < min) min = value;
    if (value > max) max = value;
  }
  RANGE_OUT[0] = min;
  RANGE_OUT[1] = max;
}

function scanDirectRangeF64(fv: Float64Array, len: number, min: number, max: number): boolean {
  let i = 0;
  // Fast SMI/int32 loop when current bounds fit signed 32-bit integers (the common ID case).
  if (min === Infinity || ((min | 0) === min && (max | 0) === max)) {
    let imin = min === Infinity ? 0x7fffffff : min | 0;
    let imax = max === -Infinity ? -0x80000000 : max | 0;
    const end4 = len - 3;
    for (; i < end4; i += 4) {
      const v0 = fv[i] as number;
      const v1 = fv[i + 1] as number;
      const v2 = fv[i + 2] as number;
      const v3 = fv[i + 3] as number;
      const i0 = v0 | 0;
      const i1 = v1 | 0;
      const i2 = v2 | 0;
      const i3 = v3 | 0;
      if (i0 !== v0 || i1 !== v1 || i2 !== v2 || i3 !== v3) break;
      if (i0 < imin) imin = i0;
      if (i0 > imax) imax = i0;
      if (i1 < imin) imin = i1;
      if (i1 > imax) imax = i1;
      if (i2 < imin) imin = i2;
      if (i2 > imax) imax = i2;
      if (i3 < imin) imin = i3;
      if (i3 > imax) imax = i3;
    }
    for (; i < len; i++) {
      const value = fv[i] as number;
      const iv = value | 0;
      if (iv !== value) break;
      if (iv < imin) imin = iv;
      if (iv > imax) imax = iv;
    }
    if (i > 0) {
      min = min === Infinity ? imin : imin < min ? imin : min;
      max = max === -Infinity ? imax : imax > max ? imax : max;
    }
    if (i === len) {
      RANGE_OUT[0] = min;
      RANGE_OUT[1] = max;
      return true;
    }
  }
  for (; i < len; i++) {
    const value = fv[i] as number;
    if ((value | 0) !== value && !Number.isSafeInteger(value)) return false;
    if (value < min) min = value;
    if (value > max) max = value;
  }
  RANGE_OUT[0] = min;
  RANGE_OUT[1] = max;
  return true;
}

function insertDirectF64Bits(fv: Float64Array, len: number, min: number, bits: Uint32Array): void {
  const i32Bounds = min >= -0x8000_0000 && min + (bits.length << 5) <= 0x8000_0000;
  if (i32Bounds) {
    let i = 0;
    const end4 = len - 3;
    for (; i < end4; i += 4) {
      const idx0 = ((fv[i] as number) | 0) - min;
      bits[idx0 >>> 5] = (bits[idx0 >>> 5] as number) | (1 << (idx0 & 31));
      const idx1 = ((fv[i + 1] as number) | 0) - min;
      bits[idx1 >>> 5] = (bits[idx1 >>> 5] as number) | (1 << (idx1 & 31));
      const idx2 = ((fv[i + 2] as number) | 0) - min;
      bits[idx2 >>> 5] = (bits[idx2 >>> 5] as number) | (1 << (idx2 & 31));
      const idx3 = ((fv[i + 3] as number) | 0) - min;
      bits[idx3 >>> 5] = (bits[idx3 >>> 5] as number) | (1 << (idx3 & 31));
    }
    for (; i < len; i++) {
      const idx = ((fv[i] as number) | 0) - min;
      bits[idx >>> 5] = (bits[idx >>> 5] as number) | (1 << (idx & 31));
    }
    return;
  }
  for (let i = 0; i < len; i++) {
    const index = (fv[i] as number) - min;
    const w = index >>> 5;
    bits[w] = (bits[w] as number) | (1 << (index & 31));
  }
}

function insertDirectI32Bits(iv: Int32Array, len: number, min: number, bits: Uint32Array): void {
  for (let i = 0; i < len; i++) {
    const index = (iv[i] as number) - min;
    const w = index >>> 5;
    bits[w] = (bits[w] as number) | (1 << (index & 31));
  }
}

/** Returns -1 if all rows were unique, or the first duplicate row index `i` in `0..len-1`. */
function insertDirectF64UniqueI32(
  fv: Float64Array,
  len: number,
  base: number,
  min: number,
  heads: Int32Array,
): number {
  const base1 = base + 1;
  let i = 0;
  const end4 = len - 3;
  for (; i < end4; i += 4) {
    const idx0 = ((fv[i] as number) | 0) - min;
    if ((heads[idx0] as number) !== 0) return i;
    heads[idx0] = base1 + i;
    const idx1 = ((fv[i + 1] as number) | 0) - min;
    if ((heads[idx1] as number) !== 0) return i + 1;
    heads[idx1] = base1 + i + 1;
    const idx2 = ((fv[i + 2] as number) | 0) - min;
    if ((heads[idx2] as number) !== 0) return i + 2;
    heads[idx2] = base1 + i + 2;
    const idx3 = ((fv[i + 3] as number) | 0) - min;
    if ((heads[idx3] as number) !== 0) return i + 3;
    heads[idx3] = base1 + i + 3;
  }
  for (; i < len; i++) {
    const index = ((fv[i] as number) | 0) - min;
    if ((heads[index] as number) !== 0) return i;
    heads[index] = base1 + i;
  }
  return -1;
}

function insertDirectF64LinkedI32(
  fv: Float64Array,
  from: number,
  len: number,
  base: number,
  min: number,
  heads: Int32Array,
  next: Int32Array,
): void {
  for (let i = from; i < len; i++) {
    const index = ((fv[i] as number) | 0) - min;
    next[base + i] = heads[index] as number;
    heads[index] = base + i + 1;
  }
}

function insertDirectI32Unique(
  iv: Int32Array,
  len: number,
  base: number,
  min: number,
  heads: Int32Array,
): number {
  for (let i = 0; i < len; i++) {
    const index = (iv[i] as number) - min;
    if ((heads[index] as number) !== 0) return i;
    heads[index] = base + i + 1;
  }
  return -1;
}

function insertDirectI32Linked(
  iv: Int32Array,
  from: number,
  len: number,
  base: number,
  min: number,
  heads: Int32Array,
  next: Int32Array,
): void {
  for (let i = from; i < len; i++) {
    const index = (iv[i] as number) - min;
    next[base + i] = heads[index] as number;
    heads[index] = base + i + 1;
  }
}
/* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */

const EMPTY_SLOT_SCRATCH = new Int32Array(0);

export class JoinTable {
  readonly kind: "direct" | "words" | "bytes";
  readonly rows: number;
  /** Rows inserted (rows with a null `=` key are not). */
  inserted = 0;
  unique = true;
  /** Direct table stores key multiplicity counts (inner joins with zero gathered build columns). */
  multiplicity = false;
  /** next[row] = the next row with the same key, + 1 (0 = end). */
  next: Int32Array | null = null;
  retainedBytes = 0;
  readonly #layout: KeyLayout;
  readonly #level: number;
  readonly #charge: ByteCharge;
  readonly #store: ColumnStore;
  readonly #keyColumns: readonly number[];
  // Open addressing.
  #slots = new Int32Array(0);
  #mask = 0;
  #shift = 32;
  #stride = 1;
  // Direct addressing.
  #heads = new Int32Array(0);
  #bits: Uint32Array | null = null;
  #min = 0;
  #range = 0;
  /** Read-only direct-table accessors for fused single-pass probes in `HashJoin`. */
  get directFloating(): boolean {
    return this.kind === "direct" && this.#layout.parts[0] === "w2f";
  }
  get directHeads(): Int32Array | null {
    return this.kind === "direct" && this.#bits === null ? this.#heads : null;
  }
  get directBits(): Uint32Array | null {
    return this.kind === "direct" ? this.#bits : null;
  }
  get directMin(): number {
    return this.#min;
  }
  get directRange(): number {
    return this.#range;
  }
  get directI32Bounds(): boolean {
    return (
      this.kind === "direct" && this.#min >= -0x8000_0000 && this.#min + this.#range <= 0x8000_0000
    );
  }
  // Bytes family: encoded keys per store chunk (enc), or the raw key column (raw).
  #encoded: EncodedChunk[] = [];
  #touch = false;
  /** Raw bytes table whose every non-null build key has length <= LONG_KEY_BYTES (2-word slots). */
  #shortOnly = false;
  #resumeSlot = -1;
  #resumeMatchedHead = 0;
  #syncMatched = 0;
  /** First slots of the keys being inserted. Lookups keep theirs in the heads they fill. */
  readonly #slotScratch: Int32Array;

  private constructor(
    kind: "direct" | "words" | "bytes",
    store: ColumnStore,
    keyColumns: readonly number[],
    layout: KeyLayout,
    level: number,
    charge: ByteCharge,
    scratchRows: number,
    slotScratch?: Int32Array,
  ) {
    this.kind = kind;
    this.rows = store.rows;
    this.#store = store;
    this.#keyColumns = keyColumns;
    this.#layout = layout;
    this.#level = level;
    this.#charge = charge;
    this.#slotScratch =
      kind === "direct"
        ? EMPTY_SLOT_SCRATCH
        : slotScratch !== undefined && slotScratch.length >= scratchRows
          ? slotScratch
          : scratchRows === 0
            ? EMPTY_SLOT_SCRATCH
            : new Int32Array(scratchRows);
  }

  #allocate(bytes: number): boolean {
    if (!this.#charge.allocate(bytes)) return false;
    this.retainedBytes += bytes;
    return true;
  }

  #release(bytes: number): void {
    this.#charge.free(bytes);
    this.retainedBytes -= bytes;
  }

  /** Bytes a table over `rows` needs at most (words / bytes shapes), for planning a grant. */
  static estimateBytes(layout: KeyLayout, rows: number): number {
    let capacity = 2;
    while (capacity * MAX_LOAD < rows) capacity *= 2;
    const stride = layout.family === "words" ? 1 + layout.width : 3;
    return capacity * stride * 4 + rows * 4;
  }

  /**
   * Builds the table over every row of `store` (key columns `keyColumns`), or returns null with
   * nothing allocated when the charge refuses. `scratch` is the caller's key scratch.
   */
  static build(
    store: ColumnStore,
    keyColumns: readonly number[],
    layout: KeyLayout,
    level: number,
    charge: ByteCharge,
    scratch: KeyScratch,
    options: {
      readonly direct?: boolean;
      readonly existenceOnly?: boolean;
      readonly countOnly?: boolean;
      readonly slotScratch?: Int32Array;
    } = {},
  ): JoinTable | null {
    return runToEnd(
      JoinTable.buildJob(
        store,
        keyColumns,
        layout,
        level,
        charge,
        scratch,
        new Slice(Infinity),
        options,
      ),
    );
  }

  /**
   * `build` as a sliced job (R23.2): it yields when `slice` is due, checked after each store
   * chunk (2,048 rows) of the key scan and the inserts. `scratch` is the operator's.
   */
  static *buildJob(
    store: ColumnStore,
    keyColumns: readonly number[],
    layout: KeyLayout,
    level: number,
    charge: ByteCharge,
    scratch: KeyScratch,
    slice: Slice,
    options: {
      readonly direct?: boolean;
      readonly existenceOnly?: boolean;
      readonly countOnly?: boolean;
      readonly slotScratch?: Int32Array;
    } = {},
    /** The key-byte budget (tests pass one to read the work per step). */
    work: KeyWork = new KeyWork(),
  ): SlicedJob<JoinTable | null> {
    const rows = store.rows;
    if (options.direct !== false && layout.directable && level === 0) {
      const direct = yield* JoinTable.#tryDirect(
        store,
        keyColumns,
        layout,
        charge,
        scratch,
        slice,
        options.existenceOnly === true,
        options.countOnly === true,
      );
      if (direct !== undefined) return direct;
    }
    const kind = layout.family === "words" ? "words" : "bytes";
    const table = new JoinTable(
      kind,
      store,
      keyColumns,
      layout,
      level,
      charge,
      scratch.capacity,
      options.slotScratch,
    );
    let capacity = 2;
    while (capacity * MAX_LOAD < Math.max(1, rows)) capacity *= 2;
    const shortOnly =
      kind === "bytes" &&
      layout.family === "raw" &&
      (yield* allShortRawJob(store, keyColumns[0] ?? 0, slice));
    table.#shortOnly = shortOnly;
    // Bytes keys: [head, hash] when all build keys <= LONG_KEY_BYTES, else [head, hash, hash2].
    table.#stride = kind === "words" ? 1 + layout.width : shortOnly ? 2 : 3;
    if (!table.#allocate(capacity * table.#stride * 4)) return null;
    table.#slots = new Int32Array(capacity * table.#stride);
    table.#mask = capacity - 1;
    table.#shift = 32 - Math.log2(capacity);
    table.#touch = capacity * table.#stride * 4 >= TOUCH_BYTES;
    if (!(yield* table.#insertAll(scratch, slice, work))) {
      table.close();
      return null;
    }
    return table;
  }

  /** Direct addressing when the key range is dense enough, null when refused, else undefined. */
  static *#tryDirect(
    store: ColumnStore,
    keyColumns: readonly number[],
    layout: KeyLayout,
    charge: ByteCharge,
    scratch: KeyScratch,
    slice: Slice,
    existenceOnly: boolean,
    countOnly: boolean,
  ): SlicedJob<JoinTable | null | undefined> {
    const rows = store.rows;
    const wide = layout.parts[0] === "w2i";
    const floating = layout.parts[0] === "w2f";
    const useBits = existenceOnly;
    const useCounts = !useBits && countOnly;
    const limit = floating
      ? useBits
        ? Math.min(DIRECT_LIMIT, Math.max(1024, 64 * rows))
        : Math.min(DIRECT_LIMIT, Math.max(1024, 36 * rows))
      : useBits
        ? Math.min(DIRECT_LIMIT, Math.max(65_536, 64 * rows))
        : Math.min(DIRECT_LIMIT, Math.max(65_536, 36 * rows));
    let min = Infinity;
    let max = -Infinity;
    // Certify the complete float build; do not use the integer scratch scan for floats.
    const column = keyColumns[0] ?? 0;
    const fast = store.tier(column) === 0 && !store.hasNulls(column);
    if (floating && (!fast || rows === 0)) return undefined;
    if (fast)
      for (let k = 0; k < store.chunkCount; k++) {
        const vector = store.chunk(column, k);
        if (!floating && vector.data.layout === "i32") {
          scanDirectRangeI32(vector.data.values, vector.length, min, max);
          min = RANGE_OUT[0] ?? min;
          max = RANGE_OUT[1] ?? max;
        } else if (floating && vector.data.layout === "f64") {
          if (!scanDirectRangeF64(vector.data.values, vector.length, min, max)) return undefined;
          min = RANGE_OUT[0] ?? min;
          max = RANGE_OUT[1] ?? max;
          // The span can only grow. Do not certify more chunks of an already sparse float build.
          if (max - min + 1 > limit) return undefined;
        } else {
          const values = directValues(vector, floating);
          if (values === null) {
            if (floating) return undefined;
            break;
          }
          const len = vector.length;
          for (let i = 0; i < len; i++) {
            const value = values[i] ?? 0;
            if (floating && !Number.isSafeInteger(value)) return undefined;
            if (value < min) min = value;
            if (value > max) max = value;
          }
          if (floating && max - min + 1 > limit) return undefined;
        }
        if (slice.due()) yield;
      }
    else
      for (let k = 0; k < store.chunkCount; k++) {
        const count = extractKeys(
          chunkKeys(store, keyColumns, k),
          null,
          0,
          Math.min(store.chunkRows, store.rows - k * store.chunkRows),
          scratch,
          false,
        );
        for (let i = 0; i < count; i++) {
          if ((scratch.nulls[i] ?? 0) !== 0) continue;
          const value = wide
            ? (scratch.words[i * 2 + 1] ?? 0) * 4_294_967_296 + ((scratch.words[i * 2] ?? 0) >>> 0)
            : (scratch.words[i] ?? 0);
          if (value < min) min = value;
          if (value > max) max = value;
        }
        if (slice.due()) yield;
      }
    if (min === Infinity) min = max = 0;
    const range = max - min + 1;
    if (!(range <= limit)) return undefined;
    if (
      wide &&
      !(Math.abs(min) <= Number.MAX_SAFE_INTEGER && Math.abs(max) <= Number.MAX_SAFE_INTEGER)
    )
      return undefined;
    const table = new JoinTable("direct", store, keyColumns, layout, 0, charge, 0);
    if (useBits || (useCounts && fast && range > 64 && rows >= 32)) {
      const words = (range + 31) >>> 5;
      if (!table.#allocate(words * 4)) return undefined;
      table.#bits = new Uint32Array(words);
      table.multiplicity = useCounts;
    } else {
      if (!table.#allocate(range * 4)) return undefined;
      table.#heads = new Int32Array(range);
      table.multiplicity = useCounts;
    }
    table.#min = min;
    table.#range = range;
    if (!(yield* table.#insertAll(scratch, slice))) {
      table.close();
      return undefined;
    }
    return table;
  }

  *#insertAll(
    scratch: KeyScratch,
    slice: Slice,
    work: KeyWork = new KeyWork(),
  ): SlicedJob<boolean> {
    const store = this.#store;
    const column = this.#keyColumns[0] ?? 0;
    let startChunk = 0;
    if (this.kind === "direct" && store.tier(column) === 0 && !store.hasNulls(column)) {
      const bits = this.#bits;
      const heads = this.#heads;
      const min = this.#min;
      const floating = this.#layout.parts[0] === "w2f";
      if (bits !== null && !this.multiplicity) {
        for (let k = 0; k < store.chunkCount; k++) {
          const vector = store.chunk(column, k);
          const len = vector.length;
          if (!floating && vector.data.layout === "i32") {
            insertDirectI32Bits(vector.data.values, len, min, bits);
          } else if (floating && vector.data.layout === "f64") {
            insertDirectF64Bits(vector.data.values, len, min, bits);
          } else {
            const values = directValues(vector, floating);
            if (values === null) break;
            for (let i = 0; i < len; i++) {
              const index = (values[i] ?? 0) - min;
              bits[index >>> 5] = (bits[index >>> 5] ?? 0) | (1 << (index & 31));
            }
          }
          this.inserted += len;
          startChunk = k + 1;
          if (k === store.chunkCount - 1) return true;
          if (slice.due()) yield;
        }
        if (store.chunkCount === 0) return true;
      } else if (bits !== null && this.multiplicity) {
        let sawDuplicate = false;
        let fellOffFast = false;
        for (let k = 0; k < store.chunkCount; k++) {
          const vector = store.chunk(column, k);
          const values = directValues(vector, floating);
          if (values === null) {
            fellOffFast = true;
            break;
          }
          const len = vector.length;
          for (let i = 0; i < len; i++) {
            const index = (values[i] ?? 0) - min;
            const w = index >>> 5;
            const mask = 1 << (index & 31);
            const cur = bits[w] ?? 0;
            if ((cur & mask) !== 0) {
              sawDuplicate = true;
              break;
            }
            bits[w] = cur | mask;
          }
          if (sawDuplicate) break;
          this.inserted += len;
          if (k === store.chunkCount - 1) return true;
          if (slice.due()) yield;
        }
        if (!sawDuplicate && !fellOffFast && store.chunkCount === 0) return true;
        // A duplicate key (or non-fast chunk) requires full Int32Array multiplicity counts.
        this.#release(bits.byteLength);
        this.#bits = null;
        if (!this.#allocate(this.#range * 4)) return false;
        const counts = new Int32Array(this.#range);
        this.#heads = counts;
        this.inserted = 0;
        startChunk = 0;
        let dup = 0;
        for (let k = 0; k < store.chunkCount; k++) {
          const vector = store.chunk(column, k);
          const values = directValues(vector, floating);
          if (values === null) break;
          const len = vector.length;
          for (let i = 0; i < len; i++) {
            const index = (values[i] ?? 0) - min;
            const prev = counts[index] ?? 0;
            dup |= prev;
            counts[index] = prev + 1;
          }
          this.inserted += len;
          startChunk = k + 1;
          if (k === store.chunkCount - 1) {
            if (dup !== 0) this.unique = false;
            return true;
          }
          if (slice.due()) yield;
        }
        if (dup !== 0) this.unique = false;
        if (store.chunkCount === 0) return true;
      } else if (this.multiplicity) {
        let dup = 0;
        for (let k = 0; k < store.chunkCount; k++) {
          const vector = store.chunk(column, k);
          const values = directValues(vector, floating);
          if (values === null) break;
          const len = vector.length;
          for (let i = 0; i < len; i++) {
            const index = (values[i] ?? 0) - min;
            const prev = heads[index] ?? 0;
            dup |= prev;
            heads[index] = prev + 1;
          }
          this.inserted += len;
          startChunk = k + 1;
          if (k === store.chunkCount - 1) {
            if (dup !== 0) this.unique = false;
            return true;
          }
          if (slice.due()) yield;
        }
        if (dup !== 0) this.unique = false;
        if (store.chunkCount === 0) return true;
      } else {
        let next = this.next;
        const i32Bounds = min >= -0x8000_0000 && min + this.#range <= 0x8000_0000;
        for (let k = 0; k < store.chunkCount; k++) {
          const vector = store.chunk(column, k);
          const len = vector.length;
          const base = k * store.chunkRows;
          /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
          if (!floating && vector.data.layout === "i32") {
            const iv = vector.data.values;
            if (next !== null) {
              insertDirectI32Linked(iv, 0, len, base, min, heads, next);
            } else {
              const dupAt = insertDirectI32Unique(iv, len, base, min, heads);
              if (dupAt >= 0) {
                const index = (iv[dupAt] as number) - min;
                if (!this.#linkDuplicate(base + dupAt, heads[index] as number)) return false;
                next = this.next;
                heads[index] = base + dupAt + 1;
                if (next !== null)
                  insertDirectI32Linked(iv, dupAt + 1, len, base, min, heads, next);
              }
            }
          } else if (floating && vector.data.layout === "f64") {
            const fv = vector.data.values;
            if (i32Bounds) {
              if (next !== null) {
                insertDirectF64LinkedI32(fv, 0, len, base, min, heads, next);
              } else {
                const dupAt = insertDirectF64UniqueI32(fv, len, base, min, heads);
                if (dupAt >= 0) {
                  const index = ((fv[dupAt] as number) | 0) - min;
                  if (!this.#linkDuplicate(base + dupAt, heads[index] as number)) return false;
                  next = this.next;
                  heads[index] = base + dupAt + 1;
                  if (next !== null)
                    insertDirectF64LinkedI32(fv, dupAt + 1, len, base, min, heads, next);
                }
              }
            } else if (next !== null) {
              for (let i = 0; i < len; i++) {
                const index = (fv[i] as number) - min;
                next[base + i] = heads[index] as number;
                heads[index] = base + i + 1;
              }
            } else {
              for (let i = 0; i < len; i++) {
                const index = (fv[i] as number) - min;
                const head = heads[index] as number;
                if (head !== 0) {
                  if (!this.#linkDuplicate(base + i, head)) return false;
                  next = this.next;
                  heads[index] = base + i + 1;
                  if (next !== null) {
                    for (i++; i < len; i++) {
                      const idx = (fv[i] as number) - min;
                      next[base + i] = heads[idx] as number;
                      heads[idx] = base + i + 1;
                    }
                  }
                  break;
                }
                heads[index] = base + i + 1;
              }
            }
          } else {
            /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
            const values = directValues(vector, floating);
            if (values === null) break;
            for (let i = 0; i < len; i++) {
              const index = (values[i] ?? 0) - min;
              const head = heads[index] ?? 0;
              if (head !== 0 && !this.#linkDuplicate(base + i, head)) return false;
              heads[index] = base + i + 1;
            }
            next = this.next;
          }
          this.inserted += len;
          startChunk = k + 1;
          if (k === store.chunkCount - 1) return true;
          if (slice.due()) yield;
        }
        if (store.chunkCount === 0) return true;
      }
    }
    // Steps of at most KEY_STEP_BYTES of key work: each row's key is hashed (or encoded) once,
    // and an insert may compare it once with an equal key, so a step is half the budget in key
    // bytes (review B7-p2c-1 #3).
    for (let k = startChunk; k < store.chunkCount; k++) {
      const count = Math.min(store.chunkRows, store.rows - k * store.chunkRows);
      const keys = chunkKeys(store, this.#keyColumns, k);
      const bytesKeys = this.#layout.family !== "words";
      for (let from = 0; from < count;) {
        // Encoding goes by steps of key bytes; hashing and comparing spend the work budget byte
        // by byte, resumable within a key and a collision chain (review B7-p2c-2).
        const m =
          this.#layout.family === "raw"
            ? count - from
            : keyStepRows(keys, null, from, count - from, KEY_STEP_BYTES / 2);
        const done = bytesKeys
          ? yield* extractKeysJob(keys, null, from, m, scratch, work, slice)
          : extractKeys(keys, null, from, m, scratch, this.kind !== "direct");
        if (done < m) return false;
        if (this.#layout.family === "enc" && !this.#keepEncoded(scratch.encoded, k, from, m, count))
          return false;
        const base = k * store.chunkRows + from;
        if (bytesKeys) {
          if (!(yield* this.#insertBytesJob(scratch, base, m, work, slice))) return false;
        } else if (!this.#insertChunk(scratch, base, m)) return false;
        from += m;
        if (slice.due()) yield;
      }
    }
    return true;
  }

  /** Appends the encoded keys of chunk k's rows `from … from + m` (of `count`), charged. */
  #keepEncoded(
    encoded: KeyBatch | null,
    k: number,
    from: number,
    m: number,
    count: number,
  ): boolean {
    if (encoded === null) return false;
    const end = encoded.offsets[m] ?? 0;
    let entry = this.#encoded[k];
    if (entry === undefined) {
      const initial = Math.max(end, 4096);
      if (!this.#allocate(initial + (count + 1) * 4)) return false;
      entry = { bytes: new Uint8Array(initial), offsets: new Int32Array(count + 1), used: 0 };
      this.#encoded[k] = entry;
    }
    if (entry.used + end > entry.bytes.length) {
      let size = entry.bytes.length * 2;
      while (size < entry.used + end) size *= 2;
      if (!this.#allocate(size)) return false;
      const grown = new Uint8Array(size);
      grown.set(entry.bytes.subarray(0, entry.used));
      this.#release(entry.bytes.length);
      entry.bytes = grown;
    }
    entry.bytes.set(encoded.writer.bytes.subarray(0, end), entry.used);
    for (let i = 0; i < m; i++)
      entry.offsets[from + i + 1] = entry.used + (encoded.offsets[i + 1] ?? 0);
    entry.offsets[from] = entry.used + (encoded.offsets[0] ?? 0);
    entry.used += end;
    return true;
  }

  /** DML chooses the earliest source row. Reverse each completed LIFO chain in place;
   * no row-sized scratch or new retained state, and every link is bounded sliced work. */
  *oldestFirst(slice: Slice): SlicedJob<void> {
    if (this.next === null) return;
    const heads = this.kind === "direct" ? this.#heads : this.#slots;
    const stride = this.kind === "direct" ? 1 : this.#stride;
    for (let slot = 0; slot < heads.length; slot += stride) {
      let row = heads[slot] ?? 0,
        previous = 0;
      while (row !== 0) {
        const next = this.next[row - 1] ?? 0;
        this.next[row - 1] = previous;
        previous = row;
        row = next;
        if (slice.due()) yield;
      }
      heads[slot] = previous;
      if (slice.due()) yield;
    }
  }

  #linkDuplicate(row: number, head: number): boolean {
    if (this.next === null) {
      if (
        !this.#allocate(this.rows * 4) &&
        (!this.#dropRawViews() || !this.#allocate(this.rows * 4))
      )
        return false;
      this.next = new Int32Array(this.rows);
    }
    this.next[row] = head;
    this.unique = false;
    return true;
  }

  #insertChunk(scratch: KeyScratch, base: number, count: number): boolean {
    const strict = ~this.#layout.nullSafeMask;
    const nulls = scratch.nulls;
    const words = scratch.words;
    if (this.kind === "direct") {
      const bits = this.#bits;
      const heads = this.#heads;
      const wide = this.#layout.parts[0] === "w2i";
      const min = this.#min;
      if (bits !== null) {
        for (let i = 0; i < count; i++) {
          if (((nulls[i] ?? 0) & strict) !== 0) continue;
          const value = wide
            ? (words[i * 2 + 1] ?? 0) * 4_294_967_296 + ((words[i * 2] ?? 0) >>> 0)
            : (words[i] ?? 0);
          const index = value - min;
          bits[index >>> 5] = (bits[index >>> 5] ?? 0) | (1 << (index & 31));
          this.inserted++;
        }
        return true;
      }
      if (this.multiplicity) {
        let dup = false;
        for (let i = 0; i < count; i++) {
          if (((nulls[i] ?? 0) & strict) !== 0) continue;
          const value = wide
            ? (words[i * 2 + 1] ?? 0) * 4_294_967_296 + ((words[i * 2] ?? 0) >>> 0)
            : (words[i] ?? 0);
          const index = value - min;
          const prev = heads[index] ?? 0;
          if (prev !== 0) dup = true;
          heads[index] = prev + 1;
          this.inserted++;
        }
        if (dup) this.unique = false;
        return true;
      }
      for (let i = 0; i < count; i++) {
        if (((nulls[i] ?? 0) & strict) !== 0) continue;
        const value = wide
          ? (words[i * 2 + 1] ?? 0) * 4_294_967_296 + ((words[i * 2] ?? 0) >>> 0)
          : (words[i] ?? 0);
        const index = value - min;
        const row = base + i;
        const head = heads[index] ?? 0;
        if (head !== 0 && !this.#linkDuplicate(row, head)) return false;
        heads[index] = row + 1;
        this.inserted++;
      }
      return true;
    }
    const slots = this.#slots;
    const mask = this.#mask;
    const shift = this.#shift;
    const stride = this.#stride;
    const level = this.#level;
    const hashes = scratch.hashes;
    if (this.kind === "words") {
      const width = this.#layout.width;
      for (let i = 0; i < count; i++) {
        if (((nulls[i] ?? 0) & strict) !== 0) continue;
        const h = levelHash(hashes[i] ?? 0, level);
        let s = ((h << 4) >>> shift) & mask;
        const at = i * width;
        for (;;) {
          const slot = s * stride;
          const head = slots[slot] ?? 0;
          if (head === 0) {
            slots[slot] = base + i + 1;
            for (let w = 0; w < width; w++) slots[slot + 1 + w] = words[at + w] ?? 0;
            break;
          }
          let same = true;
          for (let w = 0; w < width && same; w++) same = slots[slot + 1 + w] === words[at + w];
          if (same) {
            if (!this.#linkDuplicate(base + i, head)) return false;
            slots[slot] = base + i + 1;
            break;
          }
          s = (s + 1) & mask;
        }
        this.inserted++;
      }
      return true;
    }
    // Bytes keys go through #insertBytesJob (resumable equality).
    throw new TypeError("Bytes keys insert through #insertBytesJob");
  }

  /**
   * Bytes keys: inserts rows `base … base + count` (keys in `scratch` 0 …), comparing a key with
   * every slot of equal hash. Short raw keys run through `#insertRawSync` without generator
   * overhead; long compares use `equalJob`. The chain position and the comparison's byte offset
   * survive each yield, so a collision chain is bounded work per step.
   */
  *#insertBytesJob(
    scratch: KeyScratch,
    base: number,
    count: number,
    work: KeyWork,
    slice: Slice,
  ): SlicedJob<boolean> {
    if (this.#layout.family === "raw") {
      let i = 0;
      let startSlot = -1;
      while (i < count) {
        const res = this.#insertRawSync(scratch, base, count, i, startSlot, work, slice);
        if (res === count) return true;
        if (res === -1) return false;
        if (res < -1) {
          i = -res - 2;
          startSlot = this.#resumeSlot;
          const pendingHead = this.#resumeMatchedHead;
          this.#resumeMatchedHead = 0;
          yield;
          if (pendingHead !== 0) {
            const row = base + i;
            const slot = this.#shortOnly ? startSlot << 1 : startSlot * 3;
            if (!this.#linkDuplicate(row, pendingHead)) return false;
            this.#slots[slot] = row + 1;
            this.inserted++;
            i++;
            startSlot = -1;
          }
          continue;
        }
        // Row `res` has a long key (> LONG_KEY_BYTES): finish its chain with equalJob.
        i = res;
        let s = this.#resumeSlot;
        const slots = this.#slots;
        const mask = this.#mask;
        const row = base + i;
        const hash = scratch.hashes[i] ?? 0;
        const hash2 = scratch.hashes2[i] ?? 0;
        const mine = this.#buildBytes(row);
        const ms = this.#keyStart;
        const me = this.#keyEnd;
        for (;;) {
          const slot = s * 3;
          const head = slots[slot] ?? 0;
          if (head === 0) {
            slots[slot] = row + 1;
            slots[slot + 1] = hash;
            slots[slot + 2] = hash2;
            break;
          }
          if ((slots[slot + 1] ?? 0) >>> 0 === hash && (slots[slot + 2] ?? 0) >>> 0 === hash2) {
            const theirs = this.#buildBytes(head - 1);
            const ts = this.#keyStart;
            const te = this.#keyEnd;
            if (yield* equalJob(theirs, ts, te, mine, ms, me, work, slice)) {
              if (!this.#linkDuplicate(row, head)) return false;
              slots[slot] = row + 1;
              break;
            }
          }
          s = (s + 1) & mask;
          if (work.spend(12, slice)) yield;
        }
        this.inserted++;
        i++;
        startSlot = -1;
      }
      return true;
    }
    const strict = ~this.#layout.nullSafeMask;
    const slots = this.#slots;
    const mask = this.#mask;
    const shift = this.#shift;
    const level = this.#level;
    for (let i = 0; i < count; i++) {
      if (((scratch.nulls[i] ?? 0) & strict) !== 0) continue;
      const hash = scratch.hashes[i] ?? 0;
      const hash2 = scratch.hashes2[i] ?? 0;
      let s = ((levelHash(hash, level) << 4) >>> shift) & mask;
      const row = base + i;
      const mine = this.#buildBytes(row);
      const ms = this.#keyStart;
      const me = this.#keyEnd;
      for (;;) {
        const slot = s * 3;
        const head = slots[slot] ?? 0;
        if (head === 0) {
          slots[slot] = row + 1;
          slots[slot + 1] = hash;
          slots[slot + 2] = hash2;
          break;
        }
        if ((slots[slot + 1] ?? 0) >>> 0 === hash && (slots[slot + 2] ?? 0) >>> 0 === hash2) {
          const theirs = this.#buildBytes(head - 1);
          const ts = this.#keyStart;
          const te = this.#keyEnd;
          let same: boolean;
          const length = te - ts;
          if (length !== me - ms) same = false;
          else if (length <= LONG_KEY_BYTES) {
            const compared = shortKeyCompare(theirs, ts, mine, ms, length);
            if (compared !== 0 && work.spend(Math.abs(compared), slice)) yield;
            same = compared >= 0;
          } else same = yield* equalJob(theirs, ts, te, mine, ms, me, work, slice);
          if (same) {
            if (!this.#linkDuplicate(row, head)) return false;
            slots[slot] = row + 1;
            break;
          }
        }
        s = (s + 1) & mask;
        if (work.spend(12, slice)) yield;
      }
      this.inserted++;
    }
    return true;
  }

  /**
   * Synchronous raw-key insert from `startI` (and optional mid-chain `startSlot`).
   * Returns `count` when finished, `-1` on allocation failure, `-(nextI + 2)` when a yield is
   * due (`#resumeSlot` is the resume slot or `-1`), or `i` (`0 <= i < count`) on a long key.
   */
  #insertRawSync(
    scratch: KeyScratch,
    base: number,
    count: number,
    startI: number,
    startSlot: number,
    work: KeyWork,
    slice: Slice,
  ): number {
    work.checkOwed();
    this.#resumeMatchedHead = 0;
    const store = this.#store;
    const chunkShift = store.chunkShift;
    const chunkMask = store.chunkMask;
    const rawOffsets = this.#rawOffsets;
    const rawBytes = this.#rawBytes;
    const rawViews = this.#rawViews;
    const strict = ~this.#layout.nullSafeMask;
    const nulls = scratch.nulls;
    const hashes = scratch.hashes;
    const hashes2 = scratch.hashes2;
    const slots = this.#slots;
    const mask = this.#mask;
    const shift = this.#shift;
    const level = this.#level;
    const shortOnly = this.#shortOnly;
    const starts = this.#slotScratch;
    const useTouch =
      this.#touch && startI === 0 && startSlot < 0 && count >= 64 && count <= starts.length;
    if (useTouch) {
      if (level === 0) {
        for (let i = 0; i < count; i++) starts[i] = (((hashes[i] ?? 0) << 4) >>> shift) & mask;
      } else {
        for (let i = 0; i < count; i++)
          starts[i] = ((levelHash(hashes[i] ?? 0, level) << 4) >>> shift) & mask;
      }
      let sink = 0;
      if (shortOnly) {
        for (let i = 0; i < count; i++) sink ^= slots[(starts[i] ?? 0) << 1] ?? 0;
      } else {
        for (let i = 0; i < count; i++) sink ^= slots[(starts[i] ?? 0) * 3] ?? 0;
      }
      if (sink === 0x7fff_ffff) starts[0] = starts[0] ?? 0;
    }
    let spent = 0;
    let budget = work.left;

    for (let i = startI; i < count; i++) {
      if (((nulls[i] ?? 0) & strict) !== 0) {
        startSlot = -1;
        continue;
      }
      const hash = hashes[i] ?? 0;
      const hash2 = hashes2[i] ?? 0;
      let s = useTouch
        ? (starts[i] ?? 0)
        : startSlot >= 0
          ? startSlot
          : (((level === 0 ? hash : levelHash(hash, level)) << 4) >>> shift) & mask;
      startSlot = -1;
      const row = base + i;
      const mc = row >>> chunkShift;
      const mSlot = row & chunkMask;
      const mOff = rawOffsets[mc] ?? this.#cacheRaw(mc);
      const mine = rawBytes[mc];
      if (mine === undefined) continue;
      const mineView = rawViews[mc] ?? null;
      const ms = mOff[mSlot] ?? 0;
      const me = mOff[mSlot + 1] ?? 0;
      const mLen = me - ms;
      if (mLen > LONG_KEY_BYTES) {
        if (spent > 0) {
          const due = work.spend(spent, slice);
          if (due) {
            this.#resumeSlot = s;
            return -(i + 2);
          }
        }
        this.#resumeSlot = s;
        return i;
      }

      if (shortOnly) {
        for (;;) {
          const slot = s << 1;
          const head = slots[slot] ?? 0;
          if (head === 0) {
            slots[slot] = row + 1;
            slots[slot + 1] = hash;
            break;
          }
          if ((slots[slot + 1] ?? 0) >>> 0 === hash) {
            const bRow = head - 1;
            const tc = bRow >>> chunkShift;
            const tSlot = bRow & chunkMask;
            const tOff = rawOffsets[tc] ?? this.#cacheRaw(tc);
            const tBytes = rawBytes[tc];
            if (tBytes !== undefined) {
              const ts = tOff[tSlot] ?? 0;
              const te = tOff[tSlot + 1] ?? 0;
              if (te - ts === mLen) {
                const tView = rawViews[tc] ?? null;
                const compared =
                  tView !== null && mineView !== null
                    ? shortKeyCompareView(tView, tBytes, ts, mineView, mine, ms, mLen)
                    : shortKeyCompare(tBytes, ts, mine, ms, mLen);
                spent += compared < 0 ? -compared : compared;
                if (compared >= 0) {
                  if (spent >= budget) {
                    const due = work.spend(spent, slice);
                    spent = 0;
                    budget = work.left;
                    if (due) {
                      this.#resumeSlot = s;
                      this.#resumeMatchedHead = head;
                      return -(i + 2);
                    }
                  }
                  if (!this.#linkDuplicate(row, head)) {
                    if (spent > 0) work.spend(spent, slice);
                    return -1;
                  }
                  slots[slot] = row + 1;
                  break;
                }
              }
            }
          }
          s = (s + 1) & mask;
          spent += 12;
          if (spent >= budget) {
            const due = work.spend(spent, slice);
            spent = 0;
            budget = work.left;
            if (due) {
              this.#resumeSlot = s;
              return -(i + 2);
            }
          }
        }
      } else {
        for (;;) {
          const slot = s * 3;
          const head = slots[slot] ?? 0;
          if (head === 0) {
            slots[slot] = row + 1;
            slots[slot + 1] = hash;
            slots[slot + 2] = hash2;
            break;
          }
          if ((slots[slot + 1] ?? 0) >>> 0 === hash && (slots[slot + 2] ?? 0) >>> 0 === hash2) {
            const bRow = head - 1;
            const tc = bRow >>> chunkShift;
            const tSlot = bRow & chunkMask;
            const tOff = rawOffsets[tc] ?? this.#cacheRaw(tc);
            const tBytes = rawBytes[tc];
            if (tBytes !== undefined) {
              const ts = tOff[tSlot] ?? 0;
              const te = tOff[tSlot + 1] ?? 0;
              if (te - ts === mLen) {
                const tView = rawViews[tc] ?? null;
                const compared =
                  tView !== null && mineView !== null
                    ? shortKeyCompareView(tView, tBytes, ts, mineView, mine, ms, mLen)
                    : shortKeyCompare(tBytes, ts, mine, ms, mLen);
                spent += compared < 0 ? -compared : compared;
                if (compared >= 0) {
                  if (spent >= budget) {
                    const due = work.spend(spent, slice);
                    spent = 0;
                    budget = work.left;
                    if (due) {
                      this.#resumeSlot = s;
                      this.#resumeMatchedHead = head;
                      return -(i + 2);
                    }
                  }
                  if (!this.#linkDuplicate(row, head)) {
                    if (spent > 0) work.spend(spent, slice);
                    return -1;
                  }
                  slots[slot] = row + 1;
                  break;
                }
              }
            }
          }
          s = (s + 1) & mask;
          spent += 12;
          if (spent >= budget) {
            const due = work.spend(spent, slice);
            spent = 0;
            budget = work.left;
            if (due) {
              this.#resumeSlot = s;
              return -(i + 2);
            }
          }
        }
      }
      this.inserted++;
    }
    if (spent > 0 && work.spend(spent, slice)) {
      this.#resumeSlot = -1;
      return -(count + 2);
    }
    return count;
  }

  /** Range of the last `#buildBytes` result (fields, so a comparison allocates nothing). */
  #keyStart = 0;
  #keyEnd = 0;
  static readonly #empty = new Uint8Array(0);

  /** Key bytes of build row `row`; the range is `#keyStart … #keyEnd`. */
  #buildBytes(row: number): Uint8Array {
    const store = this.#store;
    const chunk = row >>> store.chunkShift;
    const slot = row & store.chunkMask;
    if (this.#layout.family === "raw") {
      const offsets = this.#rawOffsets[chunk] ?? this.#cacheRaw(chunk);
      this.#keyStart = offsets[slot] ?? 0;
      this.#keyEnd = offsets[slot + 1] ?? 0;
      return this.#rawBytes[chunk] ?? JoinTable.#empty;
    }
    const encoded = this.#encoded[chunk];
    if (encoded === undefined) {
      this.#keyStart = this.#keyEnd = 0;
      return JoinTable.#empty;
    }
    this.#keyStart = encoded.offsets[slot] ?? 0;
    this.#keyEnd = encoded.offsets[slot + 1] ?? 0;
    return encoded.bytes;
  }

  /** Raw key arrays per store chunk (the store is immutable once its table exists). */
  #rawOffsets: Int32Array[] = [];
  #rawBytes: Uint8Array[] = [];
  #rawViews: Array<DataView | null> = [];
  #rawViewBytes = 0;
  #viewsDisabled = false;
  #cacheRaw(chunk: number): Int32Array {
    const data = this.#store.chunk(this.#keyColumns[0] ?? 0, chunk).data as {
      bytes: Uint8Array;
      offsets: Int32Array;
    };
    this.#rawOffsets[chunk] = data.offsets;
    this.#rawBytes[chunk] = data.bytes;
    if (this.#rawViews[chunk] === undefined) {
      if (!this.#viewsDisabled && this.#allocate(RAW_VIEW_BYTES)) {
        this.#rawViewBytes += RAW_VIEW_BYTES;
        this.#rawViews[chunk] = new DataView(
          data.bytes.buffer,
          data.bytes.byteOffset,
          data.bytes.byteLength,
        );
      } else {
        this.#rawViews[chunk] = null;
      }
    }
    return data.offsets;
  }
  #dropRawViews(): boolean {
    if (this.#rawViewBytes === 0) {
      this.#viewsDisabled = true;
      return false;
    }
    this.#release(this.#rawViewBytes);
    this.#rawViewBytes = 0;
    this.#viewsDisabled = true;
    for (let c = 0; c < this.#rawViews.length; c++) this.#rawViews[c] = null;
    return true;
  }
  /** Drops optional cached DataViews so mandatory match state can use their budget. */
  releaseOptionalCaches(): boolean {
    return this.#dropRawViews();
  }

  /**
   * First matching build row + 1 (0: none) of each of the `count` keys in `scratch`, into
   * `heads[0 … count)`. Returns how many keys matched.
   */
  /**
   * Direct tables over a flat integer or double key vector: first matches of rows
   * `rows[0 … count)` read straight from the vector (no canonical words). Returns the match
   * count, or −1 when this shape does not apply (the caller extracts keys and calls `lookup`).
   */
  lookupVector(
    vector: Vector,
    rows: Uint16Array | null,
    count: number,
    heads: Int32Array,
    countMatches = true,
  ): number {
    if (this.kind === "words") {
      if (
        this.#level !== 0 ||
        this.#layout.parts.length !== 1 ||
        this.#layout.nullSafeMask !== 0 ||
        vector.form !== "flat"
      )
        return -1;
      const data = vector.data;
      if (this.#layout.width === 1 && data.layout === "i32") {
        return lookupWordsI32(
          data.values,
          vector.validity,
          rows,
          count,
          this.#slots,
          this.#mask,
          this.#shift,
          heads,
          countMatches,
        );
      }
      if (this.#layout.width === 2 && data.layout === "int64" && data.values.repr === "safe") {
        return lookupWordsSafeInt64(
          data.values.values,
          vector.validity,
          rows,
          count,
          this.#slots,
          this.#mask,
          this.#shift,
          heads,
          countMatches,
        );
      }
      if (this.#layout.width === 2 && this.#layout.parts[0] === "w2f" && data.layout === "f64") {
        return lookupWordsF64(
          data.values,
          vector.validity,
          rows,
          count,
          this.#slots,
          this.#mask,
          this.#shift,
          heads,
          countMatches,
        );
      }
      return -1;
    }
    if (this.kind !== "direct") return -1;
    const floating = this.#layout.parts[0] === "w2f";
    const values = directValues(vector, floating);
    if (values === null) return -1;
    const min = this.#min;
    const range = this.#range;
    const validity = vector.form === "flat" ? vector.validity : null;
    const bits = this.#bits;
    if (bits !== null) {
      if (floating) {
        return lookupDirectFloatBits(
          values as Float64Array,
          validity,
          rows,
          count,
          min,
          range,
          bits,
          heads,
          countMatches,
        );
      }
      if (values instanceof Int32Array) {
        return lookupDirectI32Bits(
          values,
          validity,
          rows,
          count,
          min,
          range,
          bits,
          heads,
          countMatches,
        );
      }
      if (values instanceof Float64Array) {
        return lookupDirectF64Bits(
          values,
          validity,
          rows,
          count,
          min,
          range,
          bits,
          heads,
          countMatches,
        );
      }
      return lookupDirectU8Bits(values, validity, rows, count, min, range, bits, heads);
    }
    const table = this.#heads;
    if (floating) {
      return lookupDirectFloatHeads(
        values as Float64Array,
        validity,
        rows,
        count,
        min,
        range,
        table,
        heads,
        countMatches,
      );
    }
    if (values instanceof Int32Array) {
      return lookupDirectI32Heads(
        values,
        validity,
        rows,
        count,
        min,
        range,
        table,
        heads,
        countMatches,
      );
    }
    if (values instanceof Float64Array) {
      return lookupDirectF64Heads(
        values,
        validity,
        rows,
        count,
        min,
        range,
        table,
        heads,
        countMatches,
      );
    }
    return lookupDirectU8Heads(values, validity, rows, count, min, range, table, heads);
  }

  /** Whether `lookup` reads the scratch's hashes (a direct table does not). */
  get hashed(): boolean {
    return this.kind !== "direct";
  }

  lookup(scratch: KeyScratch, count: number, heads: Int32Array): number {
    const strict = ~this.#layout.nullSafeMask;
    const nulls = scratch.nulls;
    const words = scratch.words;
    let matched = 0;
    if (this.kind === "direct") {
      const bits = this.#bits;
      const table = this.#heads;
      const min = this.#min;
      const range = this.#range;
      if (bits !== null) {
        if (this.#layout.parts[0] === "w2f") {
          const values = new Float64Array(words.buffer, words.byteOffset, count);
          for (let k = 0; k < count; k++) {
            const index = floatIndex(values[k] ?? NaN, min);
            const head =
              ((nulls[k] ?? 0) & strict) === 0 && index >= 0 && index < range
                ? ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1
                : 0;
            heads[k] = head;
            if (head !== 0) matched++;
          }
        } else if (this.#layout.parts[0] === "w1") {
          for (let k = 0; k < count; k++) {
            const index = (words[k] ?? 0) - min;
            const head =
              ((nulls[k] ?? 0) & strict) === 0 && index >= 0 && index < range
                ? ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1
                : 0;
            heads[k] = head;
            if (head !== 0) matched++;
          }
        } else {
          for (let k = 0; k < count; k++) {
            const index =
              (words[k * 2 + 1] ?? 0) * 4_294_967_296 + ((words[k * 2] ?? 0) >>> 0) - min;
            const head =
              ((nulls[k] ?? 0) & strict) === 0 && index >= 0 && index < range
                ? ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1
                : 0;
            heads[k] = head;
            if (head !== 0) matched++;
          }
        }
        return matched;
      }
      if (this.#layout.parts[0] === "w2f") {
        // Strict single-column double keys are two native f64 words, with no null-mask word.
        const values = new Float64Array(words.buffer, words.byteOffset, count);
        for (let k = 0; k < count; k++) {
          const index = floatIndex(values[k] ?? NaN, min);
          const head =
            ((nulls[k] ?? 0) & strict) === 0 && index >= 0 && index < range
              ? (table[index] ?? 0)
              : 0;
          heads[k] = head;
          if (head !== 0) matched++;
        }
      } else if (this.#layout.parts[0] === "w1") {
        for (let k = 0; k < count; k++) {
          const index = (words[k] ?? 0) - min;
          const head =
            ((nulls[k] ?? 0) & strict) === 0 && index >= 0 && index < range
              ? (table[index] ?? 0)
              : 0;
          heads[k] = head;
          if (head !== 0) matched++;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const index = (words[k * 2 + 1] ?? 0) * 4_294_967_296 + ((words[k * 2] ?? 0) >>> 0) - min;
          const head =
            ((nulls[k] ?? 0) & strict) === 0 && index >= 0 && index < range
              ? (table[index] ?? 0)
              : 0;
          heads[k] = head;
          if (head !== 0) matched++;
        }
      }
      return matched;
    }
    const slots = this.#slots;
    const mask = this.#mask;
    const shift = this.#shift;
    const stride = this.#stride;
    const level = this.#level;
    const hashes = scratch.hashes;
    // The first slots go where the heads will: row k's slot is read before its head is written.
    const starts = heads;
    const precomputed = this.#touch || level !== 0;
    if (precomputed) {
      for (let k = 0; k < count; k++)
        starts[k] = ((levelHash(hashes[k] ?? 0, level) << 4) >>> shift) & mask;
      if (this.#touch) {
        // Touch every first slot before comparing: the misses overlap instead of serialising.
        let sink = 0;
        for (let k = 0; k < count; k++) sink ^= slots[(starts[k] ?? 0) * stride] ?? 0;
        if (sink === 0x7fff_ffff) starts[0] = starts[0] ?? 0;
      }
    }
    if (this.kind === "words") {
      const width = this.#layout.width;
      if (width === 1) {
        for (let k = 0; k < count; k++) {
          let head = 0;
          if (((nulls[k] ?? 0) & strict) === 0) {
            const key = words[k] ?? 0;
            let s = precomputed ? (starts[k] ?? 0) : (((hashes[k] ?? 0) << 4) >>> shift) & mask;
            for (;;) {
              const slot = s << 1;
              const h = slots[slot] ?? 0;
              if (h === 0) break;
              if (slots[slot + 1] === key) {
                head = h;
                break;
              }
              s = (s + 1) & mask;
            }
          }
          heads[k] = head;
          if (head !== 0) matched++;
        }
        return matched;
      }
      if (width === 2) {
        for (let k = 0; k < count; k++) {
          let head = 0;
          if (((nulls[k] ?? 0) & strict) === 0) {
            const lo = words[k * 2] ?? 0;
            const hi = words[k * 2 + 1] ?? 0;
            let s = precomputed ? (starts[k] ?? 0) : (((hashes[k] ?? 0) << 4) >>> shift) & mask;
            for (;;) {
              const slot = s * 3;
              const h = slots[slot] ?? 0;
              if (h === 0) break;
              if (slots[slot + 1] === lo && slots[slot + 2] === hi) {
                head = h;
                break;
              }
              s = (s + 1) & mask;
            }
          }
          heads[k] = head;
          if (head !== 0) matched++;
        }
        return matched;
      }
      for (let k = 0; k < count; k++) {
        let head = 0;
        if (((nulls[k] ?? 0) & strict) === 0) {
          const at = k * width;
          let s = precomputed ? (starts[k] ?? 0) : (((hashes[k] ?? 0) << 4) >>> shift) & mask;
          for (;;) {
            const slot = s * stride;
            const h = slots[slot] ?? 0;
            if (h === 0) break;
            let same = true;
            for (let w = 0; w < width && same; w++) same = slots[slot + 1 + w] === words[at + w];
            if (same) {
              head = h;
              break;
            }
            s = (s + 1) & mask;
          }
        }
        heads[k] = head;
        if (head !== 0) matched++;
      }
      return matched;
    }
    // Bytes family.
    const raw = this.#layout.family === "raw";
    const probeRaw = scratch.rawData;
    const encoded = scratch.encoded;
    const probeBytes = raw
      ? (probeRaw?.bytes ?? JoinTable.#empty)
      : (encoded?.writer.bytes ?? JoinTable.#empty);
    const probeOffsets = raw ? probeRaw?.offsets : encoded?.offsets;
    // Dictionary probe keys: one lookup per distinct entry, then its head for every row.
    const seen = raw && scratch.rawShared ? new Map<number, number>() : null;
    for (let k = 0; k < count; k++) {
      let head = 0;
      const known = seen === null ? undefined : seen.get(scratch.slots[k] ?? -1);
      if (known !== undefined) {
        heads[k] = known;
        if (known !== 0) matched++;
        continue;
      }
      if (((nulls[k] ?? 0) & strict) === 0) {
        const hash = hashes[k] ?? 0;
        const idx = raw ? (scratch.slots[k] ?? 0) : k;
        const start = probeOffsets?.[idx] ?? 0;
        const end = probeOffsets?.[idx + 1] ?? 0;
        const hash2 = scratch.hashes2[k] ?? 0;
        let s = precomputed ? (starts[k] ?? 0) : ((hash << 4) >>> shift) & mask;
        if (this.#shortOnly) {
          const pLen = end - start;
          for (;;) {
            const slot = s << 1;
            const h = slots[slot] ?? 0;
            if (h === 0) break;
            if (pLen <= LONG_KEY_BYTES && (slots[slot + 1] ?? 0) >>> 0 === hash) {
              const bytes = this.#buildBytes(h - 1);
              if (bytesEqual(bytes, this.#keyStart, this.#keyEnd, probeBytes, start, end)) {
                head = h;
                break;
              }
            }
            s = (s + 1) & mask;
          }
        } else {
          for (;;) {
            const slot = s * 3;
            const h = slots[slot] ?? 0;
            if (h === 0) break;
            if ((slots[slot + 1] ?? 0) >>> 0 === hash && (slots[slot + 2] ?? 0) >>> 0 === hash2) {
              const bytes = this.#buildBytes(h - 1);
              if (bytesEqual(bytes, this.#keyStart, this.#keyEnd, probeBytes, start, end)) {
                head = h;
                break;
              }
            }
            s = (s + 1) & mask;
          }
        }
      }
      heads[k] = head;
      if (head !== 0) matched++;
      seen?.set(scratch.slots[k] ?? -1, head);
    }
    return matched;
  }

  /**
   * Synchronous raw-key lookup for flat probe batches (no generator overhead, prefetch touch pass,
   * word-wise key comparison, exact `KeyWork` accounting). Returns:
   * - `count` when every row in `[startK, count)` finished without needing a yield;
   * - `-(nextK + 1)` when a yield is required (`#resumeSlot` holds the mid-chain slot or `-1`);
   * - `k` (`startK <= k < count`) on a long probe key (> `LONG_KEY_BYTES`) against a 3-word table.
   * Match count for rows completed in this call is stored in `#syncMatched`.
   */
  lookupRawSync(
    scratch: KeyScratch,
    startK: number,
    count: number,
    heads: Int32Array,
    work: KeyWork,
    slice: Slice,
    startSlot = -1,
  ): number {
    work.checkOwed();
    this.#syncMatched = 0;
    this.#resumeMatchedHead = 0;
    if (startK >= count) return count;
    const strict = ~this.#layout.nullSafeMask;
    const nulls = scratch.nulls;
    const hashes = scratch.hashes;
    const hashes2 = scratch.hashes2;
    const rowSlots = scratch.slots;
    const probeData = scratch.rawData;
    const probe = probeData?.bytes ?? JoinTable.#empty;
    const probeOffsets = probeData?.offsets;
    let probeView = scratch.cachedRawView(probe);
    const slots = this.#slots;
    const mask = this.#mask;
    const shift = this.#shift;
    const level = this.#level;
    const shortOnly = this.#shortOnly;
    const stride = this.#stride;
    const store = this.#store;
    const chunkShift = store.chunkShift;
    const chunkMask = store.chunkMask;
    const rawOffsets = this.#rawOffsets;
    const rawBytes = this.#rawBytes;
    const rawViews = this.#rawViews;
    // As in `lookup`: a row's first slot is read before its head replaces it.
    const starts = heads;
    const useTouch =
      this.#touch && startK === 0 && startSlot < 0 && count >= 64 && count <= starts.length;
    if (useTouch && !shortOnly) {
      if (level === 0) {
        for (let k = 0; k < count; k++) starts[k] = (((hashes[k] ?? 0) << 4) >>> shift) & mask;
      } else {
        for (let k = 0; k < count; k++)
          starts[k] = ((levelHash(hashes[k] ?? 0, level) << 4) >>> shift) & mask;
      }
      let sink = 0;
      for (let k = 0; k < count; k++) sink ^= slots[(starts[k] ?? 0) * stride] ?? 0;
      if (sink === 0x7fff_ffff) starts[0] = starts[0] ?? 0;
    }

    let matched = 0;
    let spent = 0;
    let budget = work.left;

    if (shortOnly) {
      let pView = probeView;
      // Process in 64-row windows when touching so prefetched slots and key bytes stay in L1.
      const windowSize = useTouch ? 64 : count - startK;
      for (let wStart = startK; wStart < count; wStart += windowSize) {
        const wEnd = Math.min(count, wStart + windowSize);
        if (useTouch) {
          if (level === 0) {
            for (let k = wStart; k < wEnd; k++)
              starts[k] = (((hashes[k] ?? 0) << 4) >>> shift) & mask;
          } else {
            for (let k = wStart; k < wEnd; k++)
              starts[k] = ((levelHash(hashes[k] ?? 0, level) << 4) >>> shift) & mask;
          }
          // Stage 1a: touch hash slots across the window to overlap L2/L3 misses.
          let sink = 0;
          for (let k = wStart; k < wEnd; k++) sink ^= slots[(starts[k] ?? 0) << 1] ?? 0;
          // Stage 1b: touch first-hit build key bytes across the window.
          for (let k = wStart; k < wEnd; k++) {
            const slot = (starts[k] ?? 0) << 1;
            const h = slots[slot] ?? 0;
            if (h !== 0 && (slots[slot + 1] ?? 0) >>> 0 === (hashes[k] ?? 0)) {
              const bRow = h - 1;
              const tc = bRow >>> chunkShift;
              const tOff = rawOffsets[tc];
              const tBytes = rawBytes[tc];
              if (tOff !== undefined && tBytes !== undefined) {
                const ts = tOff[bRow & chunkMask] ?? 0;
                sink ^= tBytes[ts] ?? 0;
              }
            }
          }
          if (sink === 0x7fff_ffff) starts[wStart] = starts[wStart] ?? 0;
        }
        for (let k = wStart; k < wEnd; k++) {
          let head = 0;
          if (((nulls[k] ?? 0) & strict) === 0) {
            const slotKey = rowSlots[k] ?? 0;
            const pStart = probeOffsets === undefined ? 0 : (probeOffsets[slotKey] ?? 0);
            const pEnd = probeOffsets === undefined ? 0 : (probeOffsets[slotKey + 1] ?? 0);
            const pLen = pEnd - pStart;
            const hash = hashes[k] ?? 0;
            let s = useTouch
              ? (starts[k] ?? 0)
              : startSlot >= 0
                ? startSlot
                : (((level === 0 ? hash : levelHash(hash, level)) << 4) >>> shift) & mask;
            startSlot = -1;
            if (pLen <= LONG_KEY_BYTES) {
              for (;;) {
                const slot = s << 1;
                const h = slots[slot] ?? 0;
                if (h === 0) break;
                if ((slots[slot + 1] ?? 0) >>> 0 === hash) {
                  const bRow = h - 1;
                  const tc = bRow >>> chunkShift;
                  const tSlot = bRow & chunkMask;
                  const tOff = rawOffsets[tc] ?? this.#cacheRaw(tc);
                  const tBytes = rawBytes[tc];
                  if (tBytes !== undefined) {
                    const ts = tOff[tSlot] ?? 0;
                    const te = tOff[tSlot + 1] ?? 0;
                    if (te - ts === pLen) {
                      const tView = rawViews[tc] ?? null;
                      let compared: number;
                      if (tView !== null && pLen >= 4) {
                        pView ??= scratch.rawViewOf(probe);
                        let i = 0;
                        compared = pLen;
                        for (; i + 4 <= pLen; i += 4) {
                          if (tView.getInt32(ts + i, true) !== pView.getInt32(pStart + i, true)) {
                            for (let j = i; j < i + 4; j++) {
                              if (tBytes[ts + j] !== probe[pStart + j]) {
                                compared = -(j + 1);
                                break;
                              }
                            }
                            break;
                          }
                        }
                        if (compared >= 0) {
                          for (; i < pLen; i++) {
                            if (tBytes[ts + i] !== probe[pStart + i]) {
                              compared = -(i + 1);
                              break;
                            }
                          }
                        }
                      } else {
                        compared = shortKeyCompare(tBytes, ts, probe, pStart, pLen);
                      }
                      spent += compared < 0 ? -compared : compared;
                      if (compared >= 0) {
                        if (spent >= budget) {
                          const due = work.spend(spent, slice);
                          spent = 0;
                          budget = work.left;
                          if (due) {
                            this.#syncMatched = matched;
                            this.#resumeSlot = -1;
                            this.#resumeMatchedHead = h;
                            return -(k + 1);
                          }
                        }
                        head = h;
                        break;
                      }
                    }
                  }
                }
                s = (s + 1) & mask;
                spent += 12;
                if (spent >= budget) {
                  const due = work.spend(spent, slice);
                  spent = 0;
                  budget = work.left;
                  if (due) {
                    this.#syncMatched = matched;
                    this.#resumeSlot = s;
                    return -(k + 1);
                  }
                }
              }
            } else {
              // Probe key > LONG_KEY_BYTES can never match a short-only table; walk to empty slot
              // spending exact cursor work per rejected slot.
              for (;;) {
                const slot = s << 1;
                if ((slots[slot] ?? 0) === 0) break;
                s = (s + 1) & mask;
                spent += 12;
                if (spent >= budget) {
                  const due = work.spend(spent, slice);
                  spent = 0;
                  budget = work.left;
                  if (due) {
                    this.#syncMatched = matched;
                    this.#resumeSlot = s;
                    return -(k + 1);
                  }
                }
              }
            }
          }
          heads[k] = head;
          if (head !== 0) matched++;
        }
      }
    } else {
      for (let k = startK; k < count; k++) {
        let head = 0;
        if (((nulls[k] ?? 0) & strict) === 0) {
          const slotKey = rowSlots[k] ?? 0;
          const pStart = probeOffsets === undefined ? 0 : (probeOffsets[slotKey] ?? 0);
          const pEnd = probeOffsets === undefined ? 0 : (probeOffsets[slotKey + 1] ?? 0);
          const pLen = pEnd - pStart;
          const hash = hashes[k] ?? 0;
          const hash2 = hashes2[k] ?? 0;
          let s = useTouch
            ? (starts[k] ?? 0)
            : startSlot >= 0
              ? startSlot
              : (((level === 0 ? hash : levelHash(hash, level)) << 4) >>> shift) & mask;
          startSlot = -1;
          if (pLen > LONG_KEY_BYTES) {
            if (spent > 0) {
              const due = work.spend(spent, slice);
              if (due) {
                this.#syncMatched = matched;
                this.#resumeSlot = s;
                return -(k + 1);
              }
            }
            this.#syncMatched = matched;
            this.#resumeSlot = s;
            return k;
          }
          for (;;) {
            const slot = s * 3;
            const h = slots[slot] ?? 0;
            if (h === 0) break;
            if ((slots[slot + 1] ?? 0) >>> 0 === hash && (slots[slot + 2] ?? 0) >>> 0 === hash2) {
              const bRow = h - 1;
              const tc = bRow >>> chunkShift;
              const tSlot = bRow & chunkMask;
              const tOff = rawOffsets[tc] ?? this.#cacheRaw(tc);
              const tBytes = rawBytes[tc];
              if (tBytes !== undefined) {
                const ts = tOff[tSlot] ?? 0;
                const te = tOff[tSlot + 1] ?? 0;
                if (te - ts === pLen) {
                  const tView = rawViews[tc] ?? null;
                  let compared: number;
                  if (tView !== null && pLen >= 4) {
                    probeView ??= scratch.rawViewOf(probe);
                    compared = shortKeyCompareView(
                      tView,
                      tBytes,
                      ts,
                      probeView,
                      probe,
                      pStart,
                      pLen,
                    );
                  } else {
                    compared = shortKeyCompare(tBytes, ts, probe, pStart, pLen);
                  }
                  spent += compared < 0 ? -compared : compared;
                  if (compared >= 0) {
                    if (spent >= budget) {
                      const due = work.spend(spent, slice);
                      spent = 0;
                      budget = work.left;
                      if (due) {
                        this.#syncMatched = matched;
                        this.#resumeSlot = -1;
                        this.#resumeMatchedHead = h;
                        return -(k + 1);
                      }
                    }
                    head = h;
                    break;
                  }
                }
              }
            }
            s = (s + 1) & mask;
            spent += 12;
            if (spent >= budget) {
              const due = work.spend(spent, slice);
              spent = 0;
              budget = work.left;
              if (due) {
                this.#syncMatched = matched;
                this.#resumeSlot = s;
                return -(k + 1);
              }
            }
          }
        }
        heads[k] = head;
        if (head !== 0) matched++;
      }
    }
    this.#syncMatched = matched;
    if (spent > 0 && work.spend(spent, slice)) {
      this.#resumeSlot = -1;
      return -(count + 1);
    }
    return count;
  }

  /** Resumable raw-key lookup starting after synchronous progress (`startK`, `yieldFirst`). */
  *lookupRawJobFrom(
    scratch: KeyScratch,
    count: number,
    heads: Int32Array,
    work: KeyWork,
    slice: Slice,
    startK: number,
    yieldFirst: boolean,
    initialMatched = this.#syncMatched,
  ): SlicedJob<number> {
    let matched = initialMatched;
    let k = startK;
    let startSlot = this.#resumeSlot;
    let pendingHead = this.#resumeMatchedHead;
    this.#resumeMatchedHead = 0;
    if (yieldFirst) {
      yield;
      if (pendingHead !== 0) {
        heads[k] = pendingHead;
        matched++;
        k++;
        startSlot = -1;
      }
    }
    const slots = this.#slots;
    const mask = this.#mask;
    const probeData = scratch.rawData;
    const probe = probeData?.bytes ?? JoinTable.#empty;
    const probeOffsets = probeData?.offsets;
    while (k < count) {
      const res = this.lookupRawSync(scratch, k, count, heads, work, slice, startSlot);
      matched += this.#syncMatched;
      if (res === count) return matched;
      if (res < 0) {
        k = -res - 1;
        startSlot = this.#resumeSlot;
        pendingHead = this.#resumeMatchedHead;
        this.#resumeMatchedHead = 0;
        yield;
        if (pendingHead !== 0) {
          heads[k] = pendingHead;
          matched++;
          k++;
          startSlot = -1;
        }
        continue;
      }
      // Row `res` is a long probe key (> LONG_KEY_BYTES) on a 3-word table.
      k = res;
      let s = this.#resumeSlot;
      const slotKey = scratch.slots[k] ?? 0;
      const pStart = probeOffsets === undefined ? 0 : (probeOffsets[slotKey] ?? 0);
      const pEnd = probeOffsets === undefined ? 0 : (probeOffsets[slotKey + 1] ?? 0);
      const hash = scratch.hashes[k] ?? 0;
      const hash2 = scratch.hashes2[k] ?? 0;
      let head = 0;
      for (;;) {
        const slot = s * 3;
        const h = slots[slot] ?? 0;
        if (h === 0) break;
        if ((slots[slot + 1] ?? 0) >>> 0 === hash && (slots[slot + 2] ?? 0) >>> 0 === hash2) {
          const theirs = this.#buildBytes(h - 1);
          if (
            yield* equalJob(theirs, this.#keyStart, this.#keyEnd, probe, pStart, pEnd, work, slice)
          ) {
            head = h;
            break;
          }
        }
        s = (s + 1) & mask;
        if (work.spend(12, slice)) yield;
      }
      heads[k] = head;
      if (head !== 0) matched++;
      k++;
      startSlot = -1;
    }
    return matched;
  }

  /**
   * `lookup` as a sliced job: bytes keys compare through `equalJob` (resumable within a key and
   * a chain); `memo` (raw dictionary slots → heads) persists across a caller's calls for one
   * batch. Words and direct keys look up at once.
   */
  *lookupJob(
    scratch: KeyScratch,
    count: number,
    heads: Int32Array,
    work: KeyWork,
    slice: Slice,
    memo: Map<number, number> | null = null,
  ): SlicedJob<number> {
    if (this.kind !== "bytes") {
      const matched = this.lookup(scratch, count, heads);
      if (work.spend(8 * count, slice)) yield;
      return matched;
    }
    const raw = this.#layout.family === "raw";
    if (raw && !scratch.rawShared) {
      this.#resumeSlot = -1;
      this.#resumeMatchedHead = 0;
      return yield* this.lookupRawJobFrom(scratch, count, heads, work, slice, 0, false, 0);
    }
    const strict = ~this.#layout.nullSafeMask;
    const slots = this.#slots;
    const mask = this.#mask;
    const shift = this.#shift;
    const level = this.#level;
    const shortOnly = this.#shortOnly;
    const shared = raw && scratch.rawShared ? memo : null;
    let matched = 0;
    for (let k = 0; k < count; k++) {
      const slotKey = scratch.slots[k] ?? -1;
      const known = shared?.get(slotKey);
      if (known !== undefined) {
        heads[k] = known;
        if (known !== 0) matched++;
        continue;
      }
      let head = 0;
      if (((scratch.nulls[k] ?? 0) & strict) === 0) {
        const hash = scratch.hashes[k] ?? 0;
        const hash2 = scratch.hashes2[k] ?? 0;
        let probe: Uint8Array;
        let start: number;
        let end: number;
        if (raw) {
          const data = scratch.rawData;
          probe = data?.bytes ?? new Uint8Array(0);
          start = data?.offsets[slotKey] ?? 0;
          end = data?.offsets[slotKey + 1] ?? 0;
        } else {
          const encoded = scratch.encoded;
          probe = encoded?.writer.bytes ?? new Uint8Array(0);
          start = encoded?.offsets[k] ?? 0;
          end = encoded?.offsets[k + 1] ?? 0;
        }
        let s = ((levelHash(hash, level) << 4) >>> shift) & mask;
        if (shortOnly) {
          const pLen = end - start;
          for (;;) {
            const slot = s << 1;
            const h = slots[slot] ?? 0;
            if (h === 0) break;
            if (pLen <= LONG_KEY_BYTES && (slots[slot + 1] ?? 0) >>> 0 === hash) {
              const theirs = this.#buildBytes(h - 1);
              const ts = this.#keyStart;
              const te = this.#keyEnd;
              if (te - ts === pLen) {
                const compared = shortKeyCompare(theirs, ts, probe, start, pLen);
                if (compared !== 0 && work.spend(Math.abs(compared), slice)) yield;
                if (compared >= 0) {
                  head = h;
                  break;
                }
              }
            }
            s = (s + 1) & mask;
            if (work.spend(12, slice)) yield;
          }
        } else {
          for (;;) {
            const slot = s * 3;
            const h = slots[slot] ?? 0;
            if (h === 0) break;
            if ((slots[slot + 1] ?? 0) >>> 0 === hash && (slots[slot + 2] ?? 0) >>> 0 === hash2) {
              const theirs = this.#buildBytes(h - 1);
              const ts = this.#keyStart;
              const te = this.#keyEnd;
              let same: boolean;
              const length = te - ts;
              if (length !== end - start) same = false;
              else if (length <= LONG_KEY_BYTES) {
                const compared = shortKeyCompare(theirs, ts, probe, start, length);
                if (compared !== 0 && work.spend(Math.abs(compared), slice)) yield;
                same = compared >= 0;
              } else same = yield* equalJob(theirs, ts, te, probe, start, end, work, slice);
              if (same) {
                head = h;
                break;
              }
            }
            s = (s + 1) & mask;
            if (work.spend(12, slice)) yield;
          }
        }
      }
      heads[k] = head;
      if (head !== 0) matched++;
      shared?.set(slotKey, head);
    }
    return matched;
  }

  close(): void {
    if (this.retainedBytes > 0) this.#charge.free(this.retainedBytes);
    this.retainedBytes = 0;
    this.#slots = new Int32Array(0);
    this.#heads = new Int32Array(0);
    this.#bits = null;
    this.#encoded = [];
    this.#rawOffsets = [];
    this.#rawBytes = [];
    this.#rawViews = [];
    this.#rawViewBytes = 0;
    this.#viewsDisabled = false;
    this.next = null;
  }
}

function lookupDirectI32Heads(
  values: Int32Array,
  validity: Uint32Array | null,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  heads: Int32Array,
  countMatches: boolean,
): number {
  if (!countMatches && validity === null) {
    if (rows === null) {
      for (let k = 0; k < count; k++) {
        const index = (values[k] ?? 0) - min;
        heads[k] = index >= 0 && index < range ? (table[index] ?? 0) : 0;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const index = (values[rows[k] ?? 0] ?? 0) - min;
        heads[k] = index >= 0 && index < range ? (table[index] ?? 0) : 0;
      }
    }
    return 0;
  }
  let matched = 0;
  if (validity === null) {
    if (rows === null) {
      for (let k = 0; k < count; k++) {
        const index = (values[k] ?? 0) - min;
        const head = index >= 0 && index < range ? (table[index] ?? 0) : 0;
        heads[k] = head;
        if (head !== 0) matched++;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const index = (values[rows[k] ?? 0] ?? 0) - min;
        const head = index >= 0 && index < range ? (table[index] ?? 0) : 0;
        heads[k] = head;
        if (head !== 0) matched++;
      }
    }
  } else if (rows === null) {
    for (let k = 0; k < count; k++) {
      let head = 0;
      if (((validity[k >>> 5] ?? 0) & (1 << (k & 31))) !== 0) {
        const index = (values[k] ?? 0) - min;
        if (index >= 0 && index < range) head = table[index] ?? 0;
      }
      heads[k] = head;
      if (head !== 0) matched++;
    }
  } else {
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      let head = 0;
      if (((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) {
        const index = (values[row] ?? 0) - min;
        if (index >= 0 && index < range) head = table[index] ?? 0;
      }
      heads[k] = head;
      if (head !== 0) matched++;
    }
  }
  return matched;
}

function lookupDirectF64Heads(
  values: Float64Array,
  validity: Uint32Array | null,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  heads: Int32Array,
  countMatches: boolean,
): number {
  if (!countMatches && validity === null) {
    if (rows === null) {
      for (let k = 0; k < count; k++) {
        const index = (values[k] ?? 0) - min;
        heads[k] = index >= 0 && index < range ? (table[index] ?? 0) : 0;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const index = (values[rows[k] ?? 0] ?? 0) - min;
        heads[k] = index >= 0 && index < range ? (table[index] ?? 0) : 0;
      }
    }
    return 0;
  }
  let matched = 0;
  if (validity === null) {
    if (rows === null) {
      for (let k = 0; k < count; k++) {
        const index = (values[k] ?? 0) - min;
        const head = index >= 0 && index < range ? (table[index] ?? 0) : 0;
        heads[k] = head;
        if (head !== 0) matched++;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const index = (values[rows[k] ?? 0] ?? 0) - min;
        const head = index >= 0 && index < range ? (table[index] ?? 0) : 0;
        heads[k] = head;
        if (head !== 0) matched++;
      }
    }
  } else if (rows === null) {
    for (let k = 0; k < count; k++) {
      let head = 0;
      if (((validity[k >>> 5] ?? 0) & (1 << (k & 31))) !== 0) {
        const index = (values[k] ?? 0) - min;
        if (index >= 0 && index < range) head = table[index] ?? 0;
      }
      heads[k] = head;
      if (head !== 0) matched++;
    }
  } else {
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      let head = 0;
      if (((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) {
        const index = (values[row] ?? 0) - min;
        if (index >= 0 && index < range) head = table[index] ?? 0;
      }
      heads[k] = head;
      if (head !== 0) matched++;
    }
  }
  return matched;
}

function lookupDirectU8Heads(
  values: Uint8Array,
  validity: Uint32Array | null,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  heads: Int32Array,
): number {
  let matched = 0;
  for (let k = 0; k < count; k++) {
    const row = rows === null ? k : (rows[k] ?? 0);
    let head = 0;
    if (validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) {
      const index = (values[row] ?? 0) - min;
      if (index >= 0 && index < range) head = table[index] ?? 0;
    }
    heads[k] = head;
    if (head !== 0) matched++;
  }
  return matched;
}

function lookupDirectFloatHeads(
  values: Float64Array,
  validity: Uint32Array | null,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  heads: Int32Array,
  countMatches: boolean,
): number {
  const i32Bounds = min >= -0x8000_0000 && min + range <= 0x8000_0000;
  if (validity === null && i32Bounds) {
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    const limit = table.length < range ? table.length : range;
    const end4 = count - 3;
    let k = 0;
    if (!countMatches) {
      if (rows === null) {
        for (; k < end4; k += 4) {
          const v0 = values[k] as number;
          const i0 = v0 | 0;
          const x0 = i0 - min;
          heads[k] = i0 === v0 && x0 >>> 0 < limit ? (table[x0] as number) : 0;
          const v1 = values[k + 1] as number;
          const i1 = v1 | 0;
          const x1 = i1 - min;
          heads[k + 1] = i1 === v1 && x1 >>> 0 < limit ? (table[x1] as number) : 0;
          const v2 = values[k + 2] as number;
          const i2 = v2 | 0;
          const x2 = i2 - min;
          heads[k + 2] = i2 === v2 && x2 >>> 0 < limit ? (table[x2] as number) : 0;
          const v3 = values[k + 3] as number;
          const i3 = v3 | 0;
          const x3 = i3 - min;
          heads[k + 3] = i3 === v3 && x3 >>> 0 < limit ? (table[x3] as number) : 0;
        }
        for (; k < count; k++) {
          const v = values[k] as number;
          const iv = v | 0;
          const idx = iv - min;
          heads[k] = iv === v && idx >>> 0 < limit ? (table[idx] as number) : 0;
        }
      } else {
        for (; k < end4; k += 4) {
          const v0 = values[rows[k] as number] as number;
          const i0 = v0 | 0;
          const x0 = i0 - min;
          heads[k] = i0 === v0 && x0 >>> 0 < limit ? (table[x0] as number) : 0;
          const v1 = values[rows[k + 1] as number] as number;
          const i1 = v1 | 0;
          const x1 = i1 - min;
          heads[k + 1] = i1 === v1 && x1 >>> 0 < limit ? (table[x1] as number) : 0;
          const v2 = values[rows[k + 2] as number] as number;
          const i2 = v2 | 0;
          const x2 = i2 - min;
          heads[k + 2] = i2 === v2 && x2 >>> 0 < limit ? (table[x2] as number) : 0;
          const v3 = values[rows[k + 3] as number] as number;
          const i3 = v3 | 0;
          const x3 = i3 - min;
          heads[k + 3] = i3 === v3 && x3 >>> 0 < limit ? (table[x3] as number) : 0;
        }
        for (; k < count; k++) {
          const v = values[rows[k] as number] as number;
          const iv = v | 0;
          const idx = iv - min;
          heads[k] = iv === v && idx >>> 0 < limit ? (table[idx] as number) : 0;
        }
      }
      return 0;
    }
    let matched = 0;
    if (rows === null) {
      for (; k < end4; k += 4) {
        const v0 = values[k] as number;
        const i0 = v0 | 0;
        const x0 = i0 - min;
        const h0 = i0 === v0 && x0 >>> 0 < limit ? (table[x0] as number) : 0;
        heads[k] = h0;
        const v1 = values[k + 1] as number;
        const i1 = v1 | 0;
        const x1 = i1 - min;
        const h1 = i1 === v1 && x1 >>> 0 < limit ? (table[x1] as number) : 0;
        heads[k + 1] = h1;
        const v2 = values[k + 2] as number;
        const i2 = v2 | 0;
        const x2 = i2 - min;
        const h2 = i2 === v2 && x2 >>> 0 < limit ? (table[x2] as number) : 0;
        heads[k + 2] = h2;
        const v3 = values[k + 3] as number;
        const i3 = v3 | 0;
        const x3 = i3 - min;
        const h3 = i3 === v3 && x3 >>> 0 < limit ? (table[x3] as number) : 0;
        heads[k + 3] = h3;
        matched +=
          ((h0 | -h0) >>> 31) + ((h1 | -h1) >>> 31) + ((h2 | -h2) >>> 31) + ((h3 | -h3) >>> 31);
      }
      for (; k < count; k++) {
        const v = values[k] as number;
        const iv = v | 0;
        const idx = iv - min;
        const head = iv === v && idx >>> 0 < limit ? (table[idx] as number) : 0;
        heads[k] = head;
        matched += (head | -head) >>> 31;
      }
    } else {
      for (; k < end4; k += 4) {
        const v0 = values[rows[k] as number] as number;
        const i0 = v0 | 0;
        const x0 = i0 - min;
        const h0 = i0 === v0 && x0 >>> 0 < limit ? (table[x0] as number) : 0;
        heads[k] = h0;
        const v1 = values[rows[k + 1] as number] as number;
        const i1 = v1 | 0;
        const x1 = i1 - min;
        const h1 = i1 === v1 && x1 >>> 0 < limit ? (table[x1] as number) : 0;
        heads[k + 1] = h1;
        const v2 = values[rows[k + 2] as number] as number;
        const i2 = v2 | 0;
        const x2 = i2 - min;
        const h2 = i2 === v2 && x2 >>> 0 < limit ? (table[x2] as number) : 0;
        heads[k + 2] = h2;
        const v3 = values[rows[k + 3] as number] as number;
        const i3 = v3 | 0;
        const x3 = i3 - min;
        const h3 = i3 === v3 && x3 >>> 0 < limit ? (table[x3] as number) : 0;
        heads[k + 3] = h3;
        matched +=
          ((h0 | -h0) >>> 31) + ((h1 | -h1) >>> 31) + ((h2 | -h2) >>> 31) + ((h3 | -h3) >>> 31);
      }
      for (; k < count; k++) {
        const v = values[rows[k] as number] as number;
        const iv = v | 0;
        const idx = iv - min;
        const head = iv === v && idx >>> 0 < limit ? (table[idx] as number) : 0;
        heads[k] = head;
        matched += (head | -head) >>> 31;
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    return matched;
  }
  let matched = 0;
  for (let k = 0; k < count; k++) {
    const row = rows === null ? k : (rows[k] ?? 0);
    let head = 0;
    if (validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) {
      const index = floatIndex(values[row] ?? NaN, min);
      if (index >= 0 && index < range) head = table[index] ?? 0;
    }
    heads[k] = head;
    if (head !== 0) matched++;
  }
  return matched;
}

function lookupDirectI32Bits(
  values: Int32Array,
  validity: Uint32Array | null,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  bits: Uint32Array,
  heads: Int32Array,
  countMatches: boolean,
): number {
  if (!countMatches && validity === null) {
    if (rows === null) {
      for (let k = 0; k < count; k++) {
        const index = (values[k] ?? 0) - min;
        heads[k] =
          index >= 0 && index < range ? ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1 : 0;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const index = (values[rows[k] ?? 0] ?? 0) - min;
        heads[k] =
          index >= 0 && index < range ? ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1 : 0;
      }
    }
    return 0;
  }
  let matched = 0;
  if (validity === null) {
    if (rows === null) {
      for (let k = 0; k < count; k++) {
        const index = (values[k] ?? 0) - min;
        const head =
          index >= 0 && index < range ? ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1 : 0;
        heads[k] = head;
        matched += head;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const index = (values[rows[k] ?? 0] ?? 0) - min;
        const head =
          index >= 0 && index < range ? ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1 : 0;
        heads[k] = head;
        matched += head;
      }
    }
  } else if (rows === null) {
    for (let k = 0; k < count; k++) {
      let head = 0;
      if (((validity[k >>> 5] ?? 0) & (1 << (k & 31))) !== 0) {
        const index = (values[k] ?? 0) - min;
        if (index >= 0 && index < range) head = ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1;
      }
      heads[k] = head;
      matched += head;
    }
  } else {
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      let head = 0;
      if (((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) {
        const index = (values[row] ?? 0) - min;
        if (index >= 0 && index < range) head = ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1;
      }
      heads[k] = head;
      matched += head;
    }
  }
  return matched;
}

function lookupDirectF64Bits(
  values: Float64Array,
  validity: Uint32Array | null,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  bits: Uint32Array,
  heads: Int32Array,
  countMatches: boolean,
): number {
  if (!countMatches && validity === null) {
    if (rows === null) {
      for (let k = 0; k < count; k++) {
        const index = (values[k] ?? 0) - min;
        heads[k] =
          index >= 0 && index < range ? ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1 : 0;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const index = (values[rows[k] ?? 0] ?? 0) - min;
        heads[k] =
          index >= 0 && index < range ? ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1 : 0;
      }
    }
    return 0;
  }
  let matched = 0;
  if (validity === null) {
    if (rows === null) {
      for (let k = 0; k < count; k++) {
        const index = (values[k] ?? 0) - min;
        const head =
          index >= 0 && index < range ? ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1 : 0;
        heads[k] = head;
        matched += head;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const index = (values[rows[k] ?? 0] ?? 0) - min;
        const head =
          index >= 0 && index < range ? ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1 : 0;
        heads[k] = head;
        matched += head;
      }
    }
  } else if (rows === null) {
    for (let k = 0; k < count; k++) {
      let head = 0;
      if (((validity[k >>> 5] ?? 0) & (1 << (k & 31))) !== 0) {
        const index = (values[k] ?? 0) - min;
        if (index >= 0 && index < range) head = ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1;
      }
      heads[k] = head;
      matched += head;
    }
  } else {
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      let head = 0;
      if (((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) {
        const index = (values[row] ?? 0) - min;
        if (index >= 0 && index < range) head = ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1;
      }
      heads[k] = head;
      matched += head;
    }
  }
  return matched;
}

function lookupDirectU8Bits(
  values: Uint8Array,
  validity: Uint32Array | null,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  bits: Uint32Array,
  heads: Int32Array,
): number {
  let matched = 0;
  for (let k = 0; k < count; k++) {
    const row = rows === null ? k : (rows[k] ?? 0);
    let head = 0;
    if (validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) {
      const index = (values[row] ?? 0) - min;
      if (index >= 0 && index < range) head = ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1;
    }
    heads[k] = head;
    matched += head;
  }
  return matched;
}

function lookupDirectFloatBits(
  values: Float64Array,
  validity: Uint32Array | null,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  bits: Uint32Array,
  heads: Int32Array,
  countMatches: boolean,
): number {
  const i32Bounds = min >= -0x8000_0000 && min + range <= 0x8000_0000;
  if (validity === null && i32Bounds) {
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    const maxBits = bits.length << 5;
    const limit = maxBits < range ? maxBits : range;
    const end4 = count - 3;
    let k = 0;
    if (!countMatches) {
      if (rows === null) {
        for (; k < end4; k += 4) {
          const v0 = values[k] as number;
          const i0 = v0 | 0;
          const x0 = i0 - min;
          heads[k] =
            i0 === v0 && x0 >>> 0 < limit ? ((bits[x0 >>> 5] as number) >>> (x0 & 31)) & 1 : 0;
          const v1 = values[k + 1] as number;
          const i1 = v1 | 0;
          const x1 = i1 - min;
          heads[k + 1] =
            i1 === v1 && x1 >>> 0 < limit ? ((bits[x1 >>> 5] as number) >>> (x1 & 31)) & 1 : 0;
          const v2 = values[k + 2] as number;
          const i2 = v2 | 0;
          const x2 = i2 - min;
          heads[k + 2] =
            i2 === v2 && x2 >>> 0 < limit ? ((bits[x2 >>> 5] as number) >>> (x2 & 31)) & 1 : 0;
          const v3 = values[k + 3] as number;
          const i3 = v3 | 0;
          const x3 = i3 - min;
          heads[k + 3] =
            i3 === v3 && x3 >>> 0 < limit ? ((bits[x3 >>> 5] as number) >>> (x3 & 31)) & 1 : 0;
        }
        for (; k < count; k++) {
          const v = values[k] as number;
          const iv = v | 0;
          const idx = iv - min;
          heads[k] =
            iv === v && idx >>> 0 < limit ? ((bits[idx >>> 5] as number) >>> (idx & 31)) & 1 : 0;
        }
      } else {
        for (; k < end4; k += 4) {
          const v0 = values[rows[k] as number] as number;
          const i0 = v0 | 0;
          const x0 = i0 - min;
          heads[k] =
            i0 === v0 && x0 >>> 0 < limit ? ((bits[x0 >>> 5] as number) >>> (x0 & 31)) & 1 : 0;
          const v1 = values[rows[k + 1] as number] as number;
          const i1 = v1 | 0;
          const x1 = i1 - min;
          heads[k + 1] =
            i1 === v1 && x1 >>> 0 < limit ? ((bits[x1 >>> 5] as number) >>> (x1 & 31)) & 1 : 0;
          const v2 = values[rows[k + 2] as number] as number;
          const i2 = v2 | 0;
          const x2 = i2 - min;
          heads[k + 2] =
            i2 === v2 && x2 >>> 0 < limit ? ((bits[x2 >>> 5] as number) >>> (x2 & 31)) & 1 : 0;
          const v3 = values[rows[k + 3] as number] as number;
          const i3 = v3 | 0;
          const x3 = i3 - min;
          heads[k + 3] =
            i3 === v3 && x3 >>> 0 < limit ? ((bits[x3 >>> 5] as number) >>> (x3 & 31)) & 1 : 0;
        }
        for (; k < count; k++) {
          const v = values[rows[k] as number] as number;
          const iv = v | 0;
          const idx = iv - min;
          heads[k] =
            iv === v && idx >>> 0 < limit ? ((bits[idx >>> 5] as number) >>> (idx & 31)) & 1 : 0;
        }
      }
      return 0;
    }
    let matched = 0;
    if (rows === null) {
      for (; k < end4; k += 4) {
        const v0 = values[k] as number;
        const i0 = v0 | 0;
        const x0 = i0 - min;
        const h0 =
          i0 === v0 && x0 >>> 0 < limit ? ((bits[x0 >>> 5] as number) >>> (x0 & 31)) & 1 : 0;
        heads[k] = h0;
        const v1 = values[k + 1] as number;
        const i1 = v1 | 0;
        const x1 = i1 - min;
        const h1 =
          i1 === v1 && x1 >>> 0 < limit ? ((bits[x1 >>> 5] as number) >>> (x1 & 31)) & 1 : 0;
        heads[k + 1] = h1;
        const v2 = values[k + 2] as number;
        const i2 = v2 | 0;
        const x2 = i2 - min;
        const h2 =
          i2 === v2 && x2 >>> 0 < limit ? ((bits[x2 >>> 5] as number) >>> (x2 & 31)) & 1 : 0;
        heads[k + 2] = h2;
        const v3 = values[k + 3] as number;
        const i3 = v3 | 0;
        const x3 = i3 - min;
        const h3 =
          i3 === v3 && x3 >>> 0 < limit ? ((bits[x3 >>> 5] as number) >>> (x3 & 31)) & 1 : 0;
        heads[k + 3] = h3;
        matched += h0 + h1 + h2 + h3;
      }
      for (; k < count; k++) {
        const v = values[k] as number;
        const iv = v | 0;
        const idx = iv - min;
        const head =
          iv === v && idx >>> 0 < limit ? ((bits[idx >>> 5] as number) >>> (idx & 31)) & 1 : 0;
        heads[k] = head;
        matched += head;
      }
    } else {
      for (; k < end4; k += 4) {
        const v0 = values[rows[k] as number] as number;
        const i0 = v0 | 0;
        const x0 = i0 - min;
        const h0 =
          i0 === v0 && x0 >>> 0 < limit ? ((bits[x0 >>> 5] as number) >>> (x0 & 31)) & 1 : 0;
        heads[k] = h0;
        const v1 = values[rows[k + 1] as number] as number;
        const i1 = v1 | 0;
        const x1 = i1 - min;
        const h1 =
          i1 === v1 && x1 >>> 0 < limit ? ((bits[x1 >>> 5] as number) >>> (x1 & 31)) & 1 : 0;
        heads[k + 1] = h1;
        const v2 = values[rows[k + 2] as number] as number;
        const i2 = v2 | 0;
        const x2 = i2 - min;
        const h2 =
          i2 === v2 && x2 >>> 0 < limit ? ((bits[x2 >>> 5] as number) >>> (x2 & 31)) & 1 : 0;
        heads[k + 2] = h2;
        const v3 = values[rows[k + 3] as number] as number;
        const i3 = v3 | 0;
        const x3 = i3 - min;
        const h3 =
          i3 === v3 && x3 >>> 0 < limit ? ((bits[x3 >>> 5] as number) >>> (x3 & 31)) & 1 : 0;
        heads[k + 3] = h3;
        matched += h0 + h1 + h2 + h3;
      }
      for (; k < count; k++) {
        const v = values[rows[k] as number] as number;
        const iv = v | 0;
        const idx = iv - min;
        const head =
          iv === v && idx >>> 0 < limit ? ((bits[idx >>> 5] as number) >>> (idx & 31)) & 1 : 0;
        heads[k] = head;
        matched += head;
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    return matched;
  }
  let matched = 0;
  for (let k = 0; k < count; k++) {
    const row = rows === null ? k : (rows[k] ?? 0);
    let head = 0;
    if (validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) {
      const index = floatIndex(values[row] ?? NaN, min);
      if (index >= 0 && index < range) head = ((bits[index >>> 5] ?? 0) >>> (index & 31)) & 1;
    }
    heads[k] = head;
    matched += head;
  }
  return matched;
}

/** Check before subtracting: a fractional probe (e.g. −2⁻⁵⁴ with min = −2) can round to a slot. */
function floatIndex(key: number, min: number): number {
  return Number.isSafeInteger(key) ? key - min : -1;
}

/** The flat numeric lanes that direct addressing can read without decoding words. */
function directValues(
  vector: Vector,
  floating: boolean,
): Uint8Array | Int32Array | Float64Array | null {
  if (vector.form !== "flat") return null;
  const data = vector.data;
  if (floating) return data.layout === "f64" ? data.values : null;
  if (data.layout === "bool" || data.layout === "i32") return data.values;
  if (data.layout === "int64" && data.values.repr === "safe") return data.values.values;
  return null;
}

/** Whether every non-null build key in `store`'s raw key column has length <= LONG_KEY_BYTES. */
function* allShortRawJob(store: ColumnStore, column: number, slice: Slice): SlicedJob<boolean> {
  for (let k = 0; k < store.chunkCount; k++) {
    const vector = store.chunk(column, k);
    const offsets = (vector.data as { offsets: Int32Array }).offsets;
    const validity = vector.validity;
    const len = vector.length;
    if (validity === null) {
      for (let i = 0; i < len; i++) {
        if ((offsets[i + 1] ?? 0) - (offsets[i] ?? 0) > LONG_KEY_BYTES) return false;
      }
    } else {
      for (let i = 0; i < len; i++) {
        if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) continue;
        if ((offsets[i + 1] ?? 0) - (offsets[i] ?? 0) > LONG_KEY_BYTES) return false;
      }
    }
    if (k + 1 < store.chunkCount && slice.due()) yield;
  }
  return true;
}

/** The key column vectors of store chunk k. */
export function chunkKeys(store: ColumnStore, keyColumns: readonly number[], k: number) {
  return keyColumns.map((c) => store.chunk(c, k));
}

function lookupWordsI32(
  values: Int32Array,
  validity: Uint32Array | null,
  rows: Uint16Array | null,
  count: number,
  slots: Int32Array,
  mask: number,
  shift: number,
  heads: Int32Array,
  countMatches: boolean,
): number {
  let matched = 0;
  if (validity === null) {
    if (rows === null) {
      for (let k = 0; k < count; k++) {
        const key = values[k] ?? 0;
        let s = ((fmix32((key ^ HASH_SEED) >>> 0) << 4) >>> shift) & mask;
        let head = 0;
        for (;;) {
          const slot = s << 1;
          const h = slots[slot] ?? 0;
          if (h === 0) break;
          if (slots[slot + 1] === key) {
            head = h;
            break;
          }
          s = (s + 1) & mask;
        }
        heads[k] = head;
        if (countMatches && head !== 0) matched++;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const key = values[rows[k] ?? 0] ?? 0;
        let s = ((fmix32((key ^ HASH_SEED) >>> 0) << 4) >>> shift) & mask;
        let head = 0;
        for (;;) {
          const slot = s << 1;
          const h = slots[slot] ?? 0;
          if (h === 0) break;
          if (slots[slot + 1] === key) {
            head = h;
            break;
          }
          s = (s + 1) & mask;
        }
        heads[k] = head;
        if (countMatches && head !== 0) matched++;
      }
    }
    return matched;
  }
  for (let k = 0; k < count; k++) {
    const row = rows === null ? k : (rows[k] ?? 0);
    let head = 0;
    if (((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) {
      const key = values[row] ?? 0;
      let s = ((fmix32((key ^ HASH_SEED) >>> 0) << 4) >>> shift) & mask;
      for (;;) {
        const slot = s << 1;
        const h = slots[slot] ?? 0;
        if (h === 0) break;
        if (slots[slot + 1] === key) {
          head = h;
          break;
        }
        s = (s + 1) & mask;
      }
    }
    heads[k] = head;
    if (countMatches && head !== 0) matched++;
  }
  return matched;
}

function lookupWordsSafeInt64(
  values: Float64Array,
  validity: Uint32Array | null,
  rows: Uint16Array | null,
  count: number,
  slots: Int32Array,
  mask: number,
  shift: number,
  heads: Int32Array,
  countMatches: boolean,
): number {
  let matched = 0;
  for (let k = 0; k < count; k++) {
    const row = rows === null ? k : (rows[k] ?? 0);
    let head = 0;
    if (validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) {
      const v = values[row] ?? 0;
      const hi = Math.floor(v / 4_294_967_296) | 0;
      const lo = (v - hi * 4_294_967_296) | 0;
      let h = Math.imul(HASH_SEED ^ lo, 0x5bd1_e995);
      h ^= h >>> 15;
      h = Math.imul(h ^ hi, 0x5bd1_e995);
      h ^= h >>> 15;
      let s = ((fmix32(h ^ 2) << 4) >>> shift) & mask;
      for (;;) {
        const slot = s * 3;
        const cand = slots[slot] ?? 0;
        if (cand === 0) break;
        if (slots[slot + 1] === lo && slots[slot + 2] === hi) {
          head = cand;
          break;
        }
        s = (s + 1) & mask;
      }
    }
    heads[k] = head;
    if (countMatches && head !== 0) matched++;
  }
  return matched;
}

/** Synchronous scratch for f64 word extraction in `lookupWordsF64` (never live across yield). */
const F64_PROBE_SCRATCH = new Float64Array(1);
const F64_PROBE_WORDS = new Int32Array(F64_PROBE_SCRATCH.buffer);

function lookupWordsF64(
  values: Float64Array,
  validity: Uint32Array | null,
  rows: Uint16Array | null,
  count: number,
  slots: Int32Array,
  mask: number,
  shift: number,
  heads: Int32Array,
  countMatches: boolean,
): number {
  let matched = 0;
  for (let k = 0; k < count; k++) {
    const row = rows === null ? k : (rows[k] ?? 0);
    let head = 0;
    if (validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) {
      let v = values[row] ?? 0;
      let lo: number;
      let hi: number;
      if (v !== v) {
        lo = 0;
        hi = 0x7ff8_0000;
      } else {
        if (v === 0) v = 0;
        F64_PROBE_SCRATCH[0] = v;
        lo = F64_PROBE_WORDS[0] ?? 0;
        hi = F64_PROBE_WORDS[1] ?? 0;
      }
      let h = Math.imul(HASH_SEED ^ lo, 0x5bd1_e995);
      h ^= h >>> 15;
      h = Math.imul(h ^ hi, 0x5bd1_e995);
      h ^= h >>> 15;
      let s = ((fmix32(h ^ 2) << 4) >>> shift) & mask;
      for (;;) {
        const slot = s * 3;
        const cand = slots[slot] ?? 0;
        if (cand === 0) break;
        if (slots[slot + 1] === lo && slots[slot + 2] === hi) {
          head = cand;
          break;
        }
        s = (s + 1) & mask;
      }
    }
    heads[k] = head;
    if (countMatches && head !== 0) matched++;
  }
  return matched;
}
