/**
 * Low-cardinality text dictionaries synthesized inside `HashJoin` to avoid repeatedly copying
 * UTF-8 bytes during aligned/pair gathers and to preserve dictionary identity for downstream
 * operators (such as `AggregateOperator` group hashing).
 *
 * ## Vector contract (vector/vector.ts)
 * - Every dictionary's entries are distinct and non-null (NULLs live in the codes' validity).
 * - A `dictionaryId` names a fixed, immutable `FlatVector` prefix of constant `length`: whenever
 *   a streaming `ProbeTextDict` appends new entries, it mints a fresh `newDictionaryId()` and a
 *   fresh `FlatVector` descriptor while leaving all previously emitted prefix bytes and offsets
 *   untouched.
 *
 * ## Memory
 * Every buffer is allocated from the caller's `ByteCharge` before it exists. Refusal or
 * exceeding the small cardinality/byte caps cleanly disables the dictionary and falls back to
 * `ColumnStore` gathers.
 */
import type { PhysicalType } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import {
  BATCH_ROWS,
  newDictionaryId,
  type DictionaryVector,
  type FlatVector,
  type Vector,
} from "../vector/vector.js";
import type { ColumnStore } from "./column-store.js";
import type { Slice, SlicedJob } from "./slices.js";

/** Maximum distinct entries in a synthesized join text dictionary (<= quarter-batch). */
export const MAX_JOIN_DICT_ENTRIES = 512;
const DICT_SLOTS = 1024;
const DICT_MASK = DICT_SLOTS - 1;
/** Maximum distinct UTF-8 bytes in a synthesized join text dictionary. */
export const MAX_JOIN_DICT_BYTES = 32 * 1024;
/** Safety ceiling on resident build-side rows for build-side text dictionary encoding (budget-gated via ByteCharge). */
const MAX_BUILD_DICT_ROWS = 512_000;
/** Build-side row threshold above which `buildStoreDictJob` requires <=50% distinct ratio to pay off. */
const STORE_DICT_RATIO_GUARD_ROWS = 32_768;
/** Maximum total UTF-8 bytes in a high-cardinality build-store-backed text dictionary. */
const MAX_STORE_DICT_BYTES = 2 * 1024 * 1024;

const EMPTY_I32 = new Int32Array(0);
const EMPTY_U32 = new Uint32Array(0);
const EMPTY_U8 = new Uint8Array(0);
const EMPTY_VIEW = new DataView(EMPTY_U8.buffer);
const VALIDITY_WORDS = BATCH_ROWS >>> 5;

function hashWordSlice(bytes: Uint8Array, view: DataView, start: number, end: number): number {
  const len = end - start;
  let h = (len ^ 0x9e3779b1) | 0;
  let i = start;
  for (; i + 4 <= end; i += 4) {
    h = Math.imul(h ^ view.getInt32(i, true), 0x9e3779b1);
    h = (h << 13) | (h >>> 19);
  }
  if (i < end) {
    let tail = bytes[i] ?? 0;
    if (i + 1 < end) tail |= (bytes[i + 1] ?? 0) << 8;
    if (i + 2 < end) tail |= (bytes[i + 2] ?? 0) << 16;
    h = Math.imul(h ^ tail, 0x9e3779b1);
  }
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  return (h ^ (h >>> 13)) >>> 0;
}

function bytesMatch(
  a: Uint8Array,
  aStart: number,
  b: Uint8Array,
  bStart: number,
  len: number,
): boolean {
  for (let i = 0; i < len; i++) {
    if (a[aStart + i] !== b[bStart + i]) return false;
  }
  return true;
}

function bytesMatchView(
  a: Uint8Array,
  aView: DataView,
  aStart: number,
  b: Uint8Array,
  bView: DataView,
  bStart: number,
  len: number,
): boolean {
  let i = 0;
  for (; i + 4 <= len; i += 4) {
    if (aView.getInt32(aStart + i, true) !== bView.getInt32(bStart + i, true)) return false;
  }
  for (; i < len; i++) {
    if (a[aStart + i] !== b[bStart + i]) return false;
  }
  return true;
}

/**
 * Immutable text dictionary built once over a resident build column of `ColumnStore`.
 * Maps each build row to its dictionary code (`-1` for NULL), or uses identity row-ID codes when
 * `rowToCode === null` (every build row is non-null and distinct), and gathers output batches as
 * `DictionaryVector` with one stable `dictionaryId`.
 */
export class BuildTextDict {
  readonly id: number;
  readonly vector: FlatVector;
  /** Maps build row ID → dictionary code (`-1` for NULL), or `null` for identity (`code === row`). */
  readonly rowToCode: Int32Array | null;
  readonly hasNulls: boolean;
  readonly #type: PhysicalType;
  readonly #charge: ByteCharge;
  #retainedBytes: number;
  #outCodes: Int32Array;
  #outValidity: Uint32Array;

  private constructor(
    type: PhysicalType,
    vector: FlatVector,
    rowToCode: Int32Array | null,
    hasNulls: boolean,
    outCodes: Int32Array,
    outValidity: Uint32Array,
    charge: ByteCharge,
    retainedBytes: number,
  ) {
    this.id = newDictionaryId();
    this.#type = type;
    this.vector = vector;
    this.rowToCode = rowToCode;
    this.hasNulls = hasNulls;
    this.#outCodes = outCodes;
    this.#outValidity = outValidity;
    this.#charge = charge;
    this.#retainedBytes = retainedBytes;
  }

  /**
   * Builds a `BuildTextDict` over column `column` of `store`, or returns `null` (with zero
   * bytes retained) if the column exceeds the cardinality/byte caps or `charge` refuses.
   */
  static *buildJob(
    store: ColumnStore,
    column: number,
    type: PhysicalType,
    charge: ByteCharge,
    slice: Slice,
  ): SlicedJob<BuildTextDict | null> {
    const rows = store.rows;
    if (rows === 0 || rows > MAX_BUILD_DICT_ROWS || type.kind !== "text") return null;

    // Charge small working buffers up front; defer the `rows * 4` rowToCode allocation until
    // chunk 0 stays within MAX_JOIN_DICT_ENTRIES / MAX_JOIN_DICT_BYTES so high-cardinality
    // large builds bail out after <=513 rows without allocating or charging rowToCode.
    const rowBytes = rows * 4;
    const slotBytes = DICT_SLOTS * 4;
    const offBytes = (MAX_JOIN_DICT_ENTRIES + 1) * 4;
    const outBytes = BATCH_ROWS * 4 + VALIDITY_WORDS * 4;
    let bufCap = 4096;
    const deferRowToCode =
      store.chunkCount > 1 && rows > BATCH_ROWS && store.chunk(column, 0).length <= BATCH_ROWS;
    let charged = (deferRowToCode ? 0 : rowBytes) + slotBytes + offBytes + outBytes + bufCap;
    if (!charge.allocate(charged)) return null;

    const cleanup = (): null => {
      if (charged > 0) {
        charge.free(charged);
        charged = 0;
      }
      return null;
    };

    const outCodes = new Int32Array(BATCH_ROWS);
    let rowToCode: Int32Array = deferRowToCode ? EMPTY_I32 : new Int32Array(rows);
    const slots = new Int32Array(DICT_SLOTS).fill(-1);
    const offsets = new Int32Array(MAX_JOIN_DICT_ENTRIES + 1);
    const state = {
      bytes: new Uint8Array(bufCap),
      dictView: EMPTY_VIEW,
      bufCap,
      charged,
      size: 0,
      used: 0,
      hasNulls: false,
    };
    state.dictView = new DataView(
      state.bytes.buffer,
      state.bytes.byteOffset,
      state.bytes.byteLength,
    );

    // Run each chunk's per-row hash-probe loop outside the generator body so V8 keeps hot
    // local variables in registers instead of heap-allocated generator context slots.
    const processChunk = (vec: FlatVector, dstCodes: Int32Array, dstBase: number): boolean => {
      if (vec.data.layout !== "varlen") return false;
      const srcBytes = vec.data.bytes;
      const srcView = new DataView(srcBytes.buffer, srcBytes.byteOffset, srcBytes.byteLength);
      const srcOffsets = vec.data.offsets;
      const validity = vec.validity;
      const len = vec.length;
      let bytes = state.bytes;
      let dictView = state.dictView;
      let bufCapLocal = state.bufCap;
      let size = state.size;
      let used = state.used;
      let hasNulls = state.hasNulls;

      for (let i = 0; i < len; i++) {
        if (validity !== null && ((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) {
          dstCodes[dstBase + i] = -1;
          hasNulls = true;
          continue;
        }
        const from = srcOffsets[i] ?? 0;
        const to = srcOffsets[i + 1] ?? 0;
        const vLen = to - from;
        let s = hashWordSlice(srcBytes, srcView, from, to) & DICT_MASK;
        let code: number;
        for (;;) {
          const cand = slots[s] ?? -1;
          if (cand < 0) {
            if (size >= MAX_JOIN_DICT_ENTRIES || used + vLen > MAX_JOIN_DICT_BYTES) {
              return false;
            }
            if (used + vLen > bufCapLocal) {
              let nextCap = bufCapLocal * 2;
              while (nextCap < used + vLen) nextCap *= 2;
              if (nextCap > MAX_JOIN_DICT_BYTES) nextCap = MAX_JOIN_DICT_BYTES;
              if (!charge.allocate(nextCap)) return false;
              state.charged += nextCap;
              const next = new Uint8Array(nextCap);
              next.set(bytes.subarray(0, used));
              charge.free(bufCapLocal);
              state.charged -= bufCapLocal;
              bytes = next;
              dictView = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
              bufCapLocal = nextCap;
              state.bytes = bytes;
              state.dictView = dictView;
              state.bufCap = bufCapLocal;
            }
            code = size++;
            slots[s] = code;
            let b = 0;
            for (; b + 4 <= vLen; b += 4)
              dictView.setInt32(used + b, srcView.getInt32(from + b, true), true);
            for (; b < vLen; b++) bytes[used + b] = srcBytes[from + b] ?? 0;
            used += vLen;
            offsets[size] = used;
            break;
          }
          const cStart = offsets[cand] ?? 0;
          const cEnd = offsets[cand + 1] ?? 0;
          if (
            cEnd - cStart === vLen &&
            bytesMatchView(bytes, dictView, cStart, srcBytes, srcView, from, vLen)
          ) {
            code = cand;
            break;
          }
          s = (s + 1) & DICT_MASK;
        }
        dstCodes[dstBase + i] = code;
      }
      state.size = size;
      state.used = used;
      state.hasNulls = hasNulls;
      return true;
    };

    const chunkRows = store.chunkRows;
    for (let k = 0; k < store.chunkCount; k++) {
      const vec = store.chunk(column, k);
      const base = k * chunkRows;
      const dstCodes = deferRowToCode && k === 0 ? outCodes : rowToCode;
      const dstBase = deferRowToCode && k === 0 ? 0 : base;
      if (!processChunk(vec, dstCodes, dstBase)) {
        charged = state.charged;
        return cleanup();
      }
      if (deferRowToCode && k === 0) {
        if (!charge.allocate(rowBytes)) {
          charged = state.charged;
          return cleanup();
        }
        state.charged += rowBytes;
        rowToCode = new Int32Array(rows);
        rowToCode.set(outCodes.subarray(0, vec.length), 0);
      }
      if (k + 1 < store.chunkCount && slice.due()) yield;
    }
    charged = state.charged;
    const bytes = state.bytes;
    bufCap = state.bufCap;
    const size = state.size;
    const used = state.used;
    const hasNulls = state.hasNulls;

    // Release temporary hash slots now that build is finished.
    charge.free(slotBytes);
    charged -= slotBytes;

    // Shrink dictionary bytes & offsets to tight buffers when substantially oversized.
    let finalBytes = bytes;
    let finalOffsets = offsets;
    const tightBytesLen = used;
    const tightOffLen = (size + 1) * 4;
    if (tightBytesLen < bufCap && charge.allocate(tightBytesLen)) {
      finalBytes = bytes.slice(0, tightBytesLen);
      charge.free(bufCap);
      charged = charged - bufCap + tightBytesLen;
    }
    if (tightOffLen < offBytes && charge.allocate(tightOffLen)) {
      finalOffsets = offsets.slice(0, size + 1);
      charge.free(offBytes);
      charged = charged - offBytes + tightOffLen;
    }

    const vector: FlatVector = {
      form: "flat",
      type,
      length: size,
      validity: null,
      data: { layout: "varlen", bytes: finalBytes, offsets: finalOffsets },
    };
    const outValidity = new Uint32Array(VALIDITY_WORDS);
    return new BuildTextDict(
      type,
      vector,
      rowToCode,
      hasNulls,
      outCodes,
      outValidity,
      charge,
      charged,
    );
  }

  /**
   * Builds a high-cardinality `BuildTextDict` over resident column `column` of `store` when
   * `buildJob` exceeded its small-dedup thresholds (`MAX_JOIN_DICT_ENTRIES` / `MAX_JOIN_DICT_BYTES`).
   *
   * - Single-chunk non-null distinct columns reference the immutable build chunk's varlen buffers
   *   directly with identity codes (`rowToCode === null`), copying zero UTF-8 bytes and charging
   *   only the output scratch (`outCodes` + `outValidity`).
   * - Multi-chunk columns or columns containing duplicates/NULLs deduplicate once into a single
   *   non-null distinct `FlatVector` (preserving the `vector/vector.ts` dictionary contract),
   *   using identity codes whenever every row is distinct and non-null.
   * - Returns `null` with zero bytes retained if `store` exceeds `MAX_BUILD_DICT_ROWS` or
   *   `MAX_STORE_DICT_BYTES`, or if `charge` refuses.
   */
  static *buildStoreDictJob(
    store: ColumnStore,
    column: number,
    type: PhysicalType,
    charge: ByteCharge,
    slice: Slice,
  ): SlicedJob<BuildTextDict | null> {
    const rows = store.rows;
    if (rows === 0 || rows > MAX_BUILD_DICT_ROWS || type.kind !== "text") return null;

    const chunkCount = store.chunkCount;
    let totalBytes = 0;
    for (let k = 0; k < chunkCount; k++) {
      totalBytes += store.varlenUsed(column, k);
      if (totalBytes > MAX_STORE_DICT_BYTES) return null;
    }

    let slotCount = 16;
    while (slotCount < rows * 2) slotCount *= 2;
    const slotMask = slotCount - 1;
    const slotBytes = slotCount * 4;
    const outBytes = BATCH_ROWS * 4 + VALIDITY_WORDS * 4;

    // Fast path: single-chunk non-null column with all distinct values borrows the immutable
    // resident build chunk's varlen buffers with zero string/offset copies and identity codes.
    if (chunkCount === 1 && !store.hasNulls(column)) {
      const chunk0 = store.chunk(column, 0);
      if (chunk0.data.layout !== "varlen") return null;
      let fastCharged = slotBytes + outBytes;
      if (!charge.allocate(fastCharged)) return null;
      const srcBytes = chunk0.data.bytes;
      const srcView = new DataView(srcBytes.buffer, srcBytes.byteOffset, srcBytes.byteLength);
      const srcOffsets = chunk0.data.offsets;
      const slots = new Int32Array(slotCount).fill(-1);
      let duplicate = false;
      for (let i = 0; i < rows; i++) {
        const from = srcOffsets[i] ?? 0;
        const to = srcOffsets[i + 1] ?? 0;
        const vLen = to - from;
        let s = hashWordSlice(srcBytes, srcView, from, to) & slotMask;
        for (;;) {
          const cand = slots[s] ?? -1;
          if (cand < 0) {
            slots[s] = i;
            break;
          }
          const cStart = srcOffsets[cand] ?? 0;
          const cEnd = srcOffsets[cand + 1] ?? 0;
          if (
            cEnd - cStart === vLen &&
            bytesMatchView(srcBytes, srcView, cStart, srcBytes, srcView, from, vLen)
          ) {
            duplicate = true;
            break;
          }
          s = (s + 1) & slotMask;
        }
        if (duplicate) break;
      }
      if (!duplicate) {
        charge.free(slotBytes);
        fastCharged -= slotBytes;
        const vector: FlatVector = {
          form: "flat",
          type,
          length: rows,
          validity: null,
          data: chunk0.data,
        };
        const outCodes = new Int32Array(BATCH_ROWS);
        const outValidity = new Uint32Array(VALIDITY_WORDS);
        return new BuildTextDict(
          type,
          vector,
          null,
          false,
          outCodes,
          outValidity,
          charge,
          fastCharged,
        );
      }
      charge.free(fastCharged);
    }

    // General path: multi-chunk resident store, or single chunk with NULLs/duplicates.
    // Deduplicate once into a single contiguous non-null distinct FlatVector.
    // For large builds (> STORE_DICT_RATIO_GUARD_ROWS), require <=50% distinct ratio so
    // mostly-unique huge tables abort early instead of wasting build CPU and hash-table memory.
    const enforceRatio = rows > STORE_DICT_RATIO_GUARD_ROWS;
    const maxDistinct = enforceRatio ? rows >>> 1 : rows;
    let genSlotCount = slotCount;
    if (enforceRatio) {
      genSlotCount = 16;
      while (genSlotCount < maxDistinct * 2) genSlotCount *= 2;
    }
    const genSlotMask = genSlotCount - 1;
    const genSlotBytes = genSlotCount * 4;
    const rowBytes = rows * 4;
    const offBytes = (maxDistinct + 1) * 4;
    const bufCap = totalBytes;
    let charged = rowBytes + genSlotBytes + offBytes + outBytes + bufCap;
    if (!charge.allocate(charged)) return null;

    const cleanup = (): null => {
      if (charged > 0) {
        charge.free(charged);
        charged = 0;
      }
      return null;
    };

    const rowToCode = new Int32Array(rows);
    const slots = new Int32Array(genSlotCount).fill(-1);
    const offsets = new Int32Array(maxDistinct + 1);
    const bytes = new Uint8Array(bufCap);
    const dictView = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    let size = 0;
    let used = 0;
    let nonNullProcessed = 0;
    let hasNulls = false;
    let identity = true;

    const chunkRows = store.chunkRows;
    for (let k = 0; k < chunkCount; k++) {
      const vec = store.chunk(column, k);
      if (vec.data.layout !== "varlen") return cleanup();
      const srcBytes = vec.data.bytes;
      const srcView = new DataView(srcBytes.buffer, srcBytes.byteOffset, srcBytes.byteLength);
      const srcOffsets = vec.data.offsets;
      const validity = vec.validity;
      const len = vec.length;
      const base = k * chunkRows;

      for (let i = 0; i < len; i++) {
        if (validity !== null && ((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) {
          rowToCode[base + i] = -1;
          hasNulls = true;
          identity = false;
          continue;
        }
        nonNullProcessed++;
        const from = srcOffsets[i] ?? 0;
        const to = srcOffsets[i + 1] ?? 0;
        const vLen = to - from;
        let s = hashWordSlice(srcBytes, srcView, from, to) & genSlotMask;
        let code: number;
        for (;;) {
          const cand = slots[s] ?? -1;
          if (cand < 0) {
            if (size >= maxDistinct || used + vLen > bufCap) return cleanup();
            code = size++;
            slots[s] = code;
            let b = 0;
            for (; b + 4 <= vLen; b += 4)
              dictView.setInt32(used + b, srcView.getInt32(from + b, true), true);
            for (; b < vLen; b++) bytes[used + b] = srcBytes[from + b] ?? 0;
            used += vLen;
            offsets[size] = used;
            break;
          }
          const cStart = offsets[cand] ?? 0;
          const cEnd = offsets[cand + 1] ?? 0;
          if (
            cEnd - cStart === vLen &&
            bytesMatchView(bytes, dictView, cStart, srcBytes, srcView, from, vLen)
          ) {
            code = cand;
            identity = false;
            break;
          }
          s = (s + 1) & genSlotMask;
        }
        rowToCode[base + i] = code;
      }
      // Early bailout on large builds when the first >=4,096 non-null rows are mostly unique.
      if (enforceRatio && nonNullProcessed >= 4096 && size * 2 > nonNullProcessed) {
        return cleanup();
      }
      if (k + 1 < chunkCount && slice.due()) yield;
    }

    // Release temporary hash slots now that build is finished.
    charge.free(genSlotBytes);
    charged -= genSlotBytes;

    if (size === 0) return cleanup();

    let finalRowToCode: Int32Array | null = rowToCode;
    if (identity) {
      charge.free(rowBytes);
      charged -= rowBytes;
      finalRowToCode = null;
    }

    let finalBytes = bytes;
    let finalOffsets = offsets;
    const tightBytesLen = used;
    const tightOffLen = (size + 1) * 4;
    if (tightBytesLen < bufCap && charge.allocate(tightBytesLen)) {
      finalBytes = bytes.slice(0, tightBytesLen);
      charge.free(bufCap);
      charged = charged - bufCap + tightBytesLen;
    }
    if (tightOffLen < offBytes && charge.allocate(tightOffLen)) {
      finalOffsets = offsets.slice(0, size + 1);
      charge.free(offBytes);
      charged = charged - offBytes + tightOffLen;
    }

    const vector: FlatVector = {
      form: "flat",
      type,
      length: size,
      validity: null,
      data: { layout: "varlen", bytes: finalBytes, offsets: finalOffsets },
    };
    const outCodes = new Int32Array(BATCH_ROWS);
    const outValidity = new Uint32Array(VALIDITY_WORDS);
    return new BuildTextDict(
      type,
      vector,
      finalRowToCode,
      hasNulls,
      outCodes,
      outValidity,
      charge,
      charged,
    );
  }

  /** Reusable code buffer (`BATCH_ROWS` entries) for fused single-pass direct probes. */
  get outCodes(): Int32Array {
    return this.#outCodes;
  }

  /** Wraps `outCodes` as a non-null `DictionaryVector` of `length` rows (requires `!hasNulls`). */
  dictVector(length: number): DictionaryVector {
    return {
      form: "dictionary",
      type: this.#type,
      length,
      validity: null,
      codes: this.#outCodes,
      dictionary: this.vector,
      dictionaryId: this.id,
    };
  }

  /** Gathers `count` build rows from `pairBuild[0 .. count)` into a `DictionaryVector`. */
  gatherPairs(pairBuild: Int32Array, count: number): DictionaryVector {
    const rowToCode = this.rowToCode;
    const outCodes = this.#outCodes;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    if (rowToCode === null) {
      for (let i = 0; i < count; i++) {
        outCodes[i] = pairBuild[i] as number;
      }
      return {
        form: "dictionary",
        type: this.#type,
        length: count,
        validity: null,
        codes: outCodes,
        dictionary: this.vector,
        dictionaryId: this.id,
      };
    }
    if (!this.hasNulls) {
      for (let i = 0; i < count; i++) {
        outCodes[i] = rowToCode[pairBuild[i] as number] as number;
      }
      return {
        form: "dictionary",
        type: this.#type,
        length: count,
        validity: null,
        codes: outCodes,
        dictionary: this.vector,
        dictionaryId: this.id,
      };
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    const outValidity = this.#outValidity;
    let anyNull = false;
    for (let i = 0; i < count; i++) {
      const code = rowToCode[pairBuild[i] ?? 0] ?? -1;
      if (code < 0) {
        if (!anyNull) {
          outValidity.fill(0xffff_ffff);
          anyNull = true;
        }
        outValidity[i >>> 5] = (outValidity[i >>> 5] ?? 0) & ~(1 << (i & 31));
        outCodes[i] = 0;
      } else {
        outCodes[i] = code;
      }
    }
    return {
      form: "dictionary",
      type: this.#type,
      length: count,
      validity: anyNull ? outValidity : null,
      codes: outCodes,
      dictionary: this.vector,
      dictionaryId: this.id,
    };
  }

  /**
   * Gathers aligned build rows for `#emitAligned` into a `DictionaryVector`.
   * For inner joins (`outer === false`), only matched active rows are read by downstream via `out`
   * selection, so unmatched rows need not be touched.
   */
  gatherAligned(
    heads: Int32Array,
    rows: Uint16Array | null,
    count: number,
    batchLength: number,
    outer: boolean,
    allMatched = false,
  ): DictionaryVector {
    const rowToCode = this.rowToCode;
    const outCodes = this.#outCodes;
    if (rowToCode === null) {
      if (!outer) {
        /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
        if (allMatched) {
          for (let k = 0; k < count; k++) outCodes[k] = (heads[k] as number) - 1;
        } else if (rows === null) {
          for (let k = 0; k < count; k++) {
            const head = heads[k] as number;
            if (head !== 0) outCodes[k] = head - 1;
          }
        } else {
          for (let k = 0; k < count; k++) {
            const head = heads[k] as number;
            if (head !== 0) outCodes[rows[k] as number] = head - 1;
          }
        }
        /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
        return {
          form: "dictionary",
          type: this.#type,
          length: batchLength,
          validity: null,
          codes: outCodes,
          dictionary: this.vector,
          dictionaryId: this.id,
        };
      }
      const outValidity = this.#outValidity;
      let anyNull = false;
      if (rows === null) {
        for (let k = 0; k < count; k++) {
          const head = heads[k] ?? 0;
          if (head === 0) {
            if (!anyNull) {
              outValidity.fill(0xffff_ffff);
              anyNull = true;
            }
            outValidity[k >>> 5] = (outValidity[k >>> 5] ?? 0) & ~(1 << (k & 31));
            outCodes[k] = 0;
          } else {
            outCodes[k] = head - 1;
          }
        }
      } else {
        for (let k = 0; k < count; k++) {
          const head = heads[k] ?? 0;
          const row = rows[k] ?? 0;
          if (head === 0) {
            if (!anyNull) {
              outValidity.fill(0xffff_ffff);
              anyNull = true;
            }
            outValidity[row >>> 5] = (outValidity[row >>> 5] ?? 0) & ~(1 << (row & 31));
            outCodes[row] = 0;
          } else {
            outCodes[row] = head - 1;
          }
        }
      }
      return {
        form: "dictionary",
        type: this.#type,
        length: batchLength,
        validity: anyNull ? outValidity : null,
        codes: outCodes,
        dictionary: this.vector,
        dictionaryId: this.id,
      };
    }
    if (!outer && !this.hasNulls) {
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      if (allMatched) {
        for (let k = 0; k < count; k++) outCodes[k] = rowToCode[(heads[k] as number) - 1] as number;
      } else if (rows === null) {
        for (let k = 0; k < count; k++) {
          const head = heads[k] as number;
          if (head !== 0) outCodes[k] = rowToCode[head - 1] as number;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const head = heads[k] as number;
          if (head !== 0) outCodes[rows[k] as number] = rowToCode[head - 1] as number;
        }
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
      return {
        form: "dictionary",
        type: this.#type,
        length: batchLength,
        validity: null,
        codes: outCodes,
        dictionary: this.vector,
        dictionaryId: this.id,
      };
    }
    const outValidity = this.#outValidity;
    let anyNull = false;
    if (rows === null) {
      for (let k = 0; k < count; k++) {
        const head = heads[k] ?? 0;
        const code = head === 0 ? -1 : (rowToCode[head - 1] ?? -1);
        if (code < 0) {
          if (outer || head !== 0) {
            if (!anyNull) {
              outValidity.fill(0xffff_ffff);
              anyNull = true;
            }
            outValidity[k >>> 5] = (outValidity[k >>> 5] ?? 0) & ~(1 << (k & 31));
            outCodes[k] = 0;
          }
        } else {
          outCodes[k] = code;
        }
      }
    } else {
      for (let k = 0; k < count; k++) {
        const head = heads[k] ?? 0;
        const row = rows[k] ?? 0;
        const code = head === 0 ? -1 : (rowToCode[head - 1] ?? -1);
        if (code < 0) {
          if (outer || head !== 0) {
            if (!anyNull) {
              outValidity.fill(0xffff_ffff);
              anyNull = true;
            }
            outValidity[row >>> 5] = (outValidity[row >>> 5] ?? 0) & ~(1 << (row & 31));
            outCodes[row] = 0;
          }
        } else {
          outCodes[row] = code;
        }
      }
    }
    return {
      form: "dictionary",
      type: this.#type,
      length: batchLength,
      validity: anyNull ? outValidity : null,
      codes: outCodes,
      dictionary: this.vector,
      dictionaryId: this.id,
    };
  }

  /** Returns a `DictionaryVector` view over build rows `[offset, offset + count)`. */
  chunkVector(offset: number, count: number): DictionaryVector {
    const rowToCode = this.rowToCode;
    if (rowToCode === null) {
      const codes = new Int32Array(count);
      for (let i = 0; i < count; i++) codes[i] = offset + i;
      return {
        form: "dictionary",
        type: this.#type,
        length: count,
        validity: null,
        codes,
        dictionary: this.vector,
        dictionaryId: this.id,
      };
    }
    const codes = rowToCode.subarray(offset, offset + count);
    if (!this.hasNulls) {
      return {
        form: "dictionary",
        type: this.#type,
        length: count,
        validity: null,
        codes,
        dictionary: this.vector,
        dictionaryId: this.id,
      };
    }
    const words = (count + 31) >>> 5;
    const validity = new Uint32Array(words).fill(0xffff_ffff);
    const outCodes = new Int32Array(count);
    let anyNull = false;
    for (let i = 0; i < count; i++) {
      const c = codes[i] ?? -1;
      if (c < 0) {
        validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
        outCodes[i] = 0;
        anyNull = true;
      } else {
        outCodes[i] = c;
      }
    }
    return {
      form: "dictionary",
      type: this.#type,
      length: count,
      validity: anyNull ? validity : null,
      codes: outCodes,
      dictionary: this.vector,
      dictionaryId: this.id,
    };
  }

  /** Creates a `BuildTextDict` directly from pre-captured dictionary buffers (ownership transferred). */
  static fromCaptured(
    type: PhysicalType,
    vector: FlatVector,
    rowToCode: Int32Array,
    hasNulls: boolean,
    charge: ByteCharge,
    existingCharged: number,
  ): BuildTextDict | null {
    const outBytes = BATCH_ROWS * 4 + VALIDITY_WORDS * 4;
    if (!charge.allocate(outBytes)) return null;
    const outCodes = new Int32Array(BATCH_ROWS);
    const outValidity = new Uint32Array(VALIDITY_WORDS);
    return new BuildTextDict(
      type,
      vector,
      rowToCode,
      hasNulls,
      outCodes,
      outValidity,
      charge,
      existingCharged + outBytes,
    );
  }

  close(): void {
    if (this.#retainedBytes > 0) {
      this.#charge.free(this.#retainedBytes);
      this.#retainedBytes = 0;
    }
    this.#outCodes = EMPTY_I32;
    this.#outValidity = EMPTY_U32;
  }
}

function nextPow2Cap(n: number): number {
  let cap = 256;
  while (cap < n) cap *= 2;
  return cap;
}

/**
 * Streaming capture for a dictionary-encoded build-side text column in `HashJoin`.
 * When build batches carry compact dictionaries (merged <= MAX_JOIN_DICT_ENTRIES entries and
 * <= MAX_JOIN_DICT_BYTES UTF-8 bytes, <= MAX_BUILD_DICT_ROWS rows), copies or remaps dictionary
 * codes directly across row groups, avoiding both `ColumnStore` string flattening and
 * `BuildTextDict` re-hashing. Falls back cleanly on flat vectors, cap overflow, or OOM.
 */
export class BuildDictCapture {
  readonly #type: PhysicalType;
  readonly #charge: ByteCharge;
  #srcDictId: number | symbol | null = null;
  #srcDictLen = 0;
  #remap: Int32Array | null = null;
  #remapBuf: Int32Array = EMPTY_I32;
  #remapCharged = 0;
  #dictLen = 0;
  #dictBytesUsed = 0;
  #dictBytes: Uint8Array = EMPTY_U8;
  #dictOffsets: Int32Array = EMPTY_I32;
  #dictVector: FlatVector | null = null;
  readonly #outDictId = newDictionaryId();
  #rowToCode: Int32Array = EMPTY_I32;
  #charged = 0;
  rows = 0;
  hasNulls = false;
  #closed = false;

  constructor(type: PhysicalType, charge: ByteCharge) {
    this.#type = type;
    this.#charge = charge;
  }

  /** Remaps a new dictionary into `#dictBytes`/`#dictOffsets`, returning false on overflow or OOM. */
  #remapDictionary(srcDict: FlatVector): boolean {
    if (srcDict.data.layout !== "varlen") return false;
    const srcLen = srcDict.length;
    const srcBytes = srcDict.data.bytes;
    const srcOff = srcDict.data.offsets;

    if (this.#remapCharged === 0) {
      const need = MAX_JOIN_DICT_ENTRIES * 4;
      if (!this.#charge.allocate(need)) return false;
      this.#remapCharged = need;
      this.#charged += need;
      this.#remapBuf = new Int32Array(MAX_JOIN_DICT_ENTRIES);
    }
    const remap = this.#remapBuf;
    const curLen = this.#dictLen;
    const curBytes = this.#dictBytes;
    const curOff = this.#dictOffsets;

    // First pass: match against existing dictionary entries and count unseen additions.
    let addCount = 0;
    let addBytes = 0;
    for (let d = 0; d < srcLen; d++) {
      const sFrom = srcOff[d] ?? 0;
      const sTo = srcOff[d + 1] ?? 0;
      const vLen = sTo - sFrom;
      let found = -1;
      for (let e = 0; e < curLen; e++) {
        const eFrom = curOff[e] ?? 0;
        const eTo = curOff[e + 1] ?? 0;
        if (eTo - eFrom === vLen && bytesMatch(curBytes, eFrom, srcBytes, sFrom, vLen)) {
          found = e;
          break;
        }
      }
      if (found >= 0) {
        remap[d] = found;
      } else {
        remap[d] = -1;
        addCount++;
        addBytes += vLen;
      }
    }

    if (addCount > 0) {
      const nextLen = curLen + addCount;
      const nextUsed = this.#dictBytesUsed + addBytes;
      if (nextLen > MAX_JOIN_DICT_ENTRIES || nextUsed > MAX_JOIN_DICT_BYTES) return false;

      let nextBytes = curBytes;
      let nextOff = curOff;
      let allocatedBytes = 0;
      let allocatedOff = 0;
      if (nextUsed > curBytes.byteLength) {
        let cap = Math.max(256, curBytes.byteLength * 2);
        while (cap < nextUsed) cap *= 2;
        if (cap > MAX_JOIN_DICT_BYTES) cap = MAX_JOIN_DICT_BYTES;
        if (!this.#charge.allocate(cap)) return false;
        allocatedBytes = cap;
        nextBytes = new Uint8Array(cap);
        nextBytes.set(curBytes.subarray(0, this.#dictBytesUsed));
      }
      if (nextLen + 1 > curOff.length) {
        let cap = Math.max(16, curOff.length * 2);
        while (cap < nextLen + 1) cap *= 2;
        if (cap > MAX_JOIN_DICT_ENTRIES + 1) cap = MAX_JOIN_DICT_ENTRIES + 1;
        const offBytes = cap * 4;
        if (!this.#charge.allocate(offBytes)) {
          if (allocatedBytes > 0) this.#charge.free(allocatedBytes);
          return false;
        }
        allocatedOff = offBytes;
        nextOff = new Int32Array(cap);
        nextOff.set(curOff.subarray(0, curLen + 1));
      }
      if (allocatedBytes > 0) {
        const oldBytes = curBytes.byteLength;
        this.#charge.free(oldBytes);
        this.#charged = this.#charged - oldBytes + allocatedBytes;
        this.#dictBytes = nextBytes;
      }
      if (allocatedOff > 0) {
        const oldOff = curOff.byteLength;
        this.#charge.free(oldOff);
        this.#charged = this.#charged - oldOff + allocatedOff;
        this.#dictOffsets = nextOff;
      }

      let size = curLen;
      let used = this.#dictBytesUsed;
      for (let d = 0; d < srcLen; d++) {
        if ((remap[d] ?? -1) >= 0) continue;
        const sFrom = srcOff[d] ?? 0;
        const sTo = srcOff[d + 1] ?? 0;
        const vLen = sTo - sFrom;
        // Also deduplicate against entries added earlier in this same loop.
        let dup = -1;
        for (let e = curLen; e < size; e++) {
          const eFrom = nextOff[e] ?? 0;
          const eTo = nextOff[e + 1] ?? 0;
          if (eTo - eFrom === vLen && bytesMatch(nextBytes, eFrom, srcBytes, sFrom, vLen)) {
            dup = e;
            break;
          }
        }
        if (dup >= 0) {
          remap[d] = dup;
          continue;
        }
        nextBytes.set(srcBytes.subarray(sFrom, sTo), used);
        used += vLen;
        remap[d] = size++;
        nextOff[size] = used;
      }
      this.#dictLen = size;
      this.#dictBytesUsed = used;
      this.#dictVector = {
        form: "flat",
        type: this.#type,
        length: size,
        validity: null,
        data: { layout: "varlen", bytes: nextBytes, offsets: nextOff },
      };
    }

    let isIdentity = true;
    for (let d = 0; d < srcLen; d++) {
      if (remap[d] !== d) {
        isIdentity = false;
        break;
      }
    }
    this.#remap = isIdentity ? null : remap;
    return true;
  }

  /** Appends `count` rows of `vec` (using `ids` or contiguous `[from, from + count)`). */
  tryAppend(vec: Vector, ids: ArrayLike<number> | null, from: number, count: number): boolean {
    if (this.#closed) return false;
    if (count === 0) return true;
    if (this.rows + count > MAX_BUILD_DICT_ROWS) return false;
    if (
      vec.form !== "dictionary" ||
      vec.dictionary.validity !== null ||
      vec.dictionary.data.layout !== "varlen"
    )
      return false;
    const dictLen = vec.dictionary.length;
    if (dictLen === 0 || dictLen > MAX_JOIN_DICT_ENTRIES) return false;

    if (this.#dictVector === null) {
      if (this.rows !== 0) return false;
      const dOff = vec.dictionary.data.offsets;
      const totalBytes = dOff[dictLen] ?? 0;
      if (totalBytes > MAX_JOIN_DICT_BYTES) return false;
      const initCap = Math.min(MAX_BUILD_DICT_ROWS, nextPow2Cap(count));
      const offBytes = (dictLen + 1) * 4;
      const codeBytes = initCap * 4;
      const need = totalBytes + offBytes + codeBytes;
      if (!this.#charge.allocate(need)) return false;
      this.#charged = need;
      const bytes = vec.dictionary.data.bytes.slice(0, totalBytes);
      const offsets = dOff.slice(0, dictLen + 1);
      this.#dictBytes = bytes;
      this.#dictOffsets = offsets;
      this.#dictLen = dictLen;
      this.#dictBytesUsed = totalBytes;
      this.#dictVector = {
        form: "flat",
        type: this.#type,
        length: dictLen,
        validity: null,
        data: { layout: "varlen", bytes, offsets },
      };
      this.#rowToCode = new Int32Array(initCap);
      this.#srcDictId = vec.dictionaryId;
      this.#srcDictLen = dictLen;
      this.#remap = null;
    } else {
      if (vec.dictionaryId !== this.#srcDictId || dictLen !== this.#srcDictLen) {
        if (!this.#remapDictionary(vec.dictionary)) return false;
        this.#srcDictId = vec.dictionaryId;
        this.#srcDictLen = dictLen;
      }
      if (this.rows + count > this.#rowToCode.length) {
        const nextCap = Math.min(MAX_BUILD_DICT_ROWS, nextPow2Cap(this.rows + count));
        const nextBytes = nextCap * 4;
        const oldBytes = this.#rowToCode.byteLength;
        if (!this.#charge.allocate(nextBytes)) return false;
        const grown = new Int32Array(nextCap);
        grown.set(this.#rowToCode.subarray(0, this.rows));
        this.#charge.free(oldBytes);
        this.#charged = this.#charged - oldBytes + nextBytes;
        this.#rowToCode = grown;
      }
    }

    const dst = this.#rowToCode;
    const base = this.rows;
    const srcCodes = vec.codes;
    const val = vec.validity;
    const remap = this.#remap;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    if (remap === null) {
      if (val === null) {
        if (ids === null) {
          dst.set(srcCodes.subarray(from, from + count), base);
        } else {
          for (let i = 0; i < count; i++)
            dst[base + i] = srcCodes[ids[from + i] as number] as number;
        }
      } else if (ids === null) {
        for (let i = 0; i < count; i++) {
          const r = from + i;
          if (((val[r >>> 5] as number) & (1 << (r & 31))) === 0) {
            dst[base + i] = -1;
            this.hasNulls = true;
          } else {
            dst[base + i] = srcCodes[r] as number;
          }
        }
      } else {
        for (let i = 0; i < count; i++) {
          const r = ids[from + i] as number;
          if (((val[r >>> 5] as number) & (1 << (r & 31))) === 0) {
            dst[base + i] = -1;
            this.hasNulls = true;
          } else {
            dst[base + i] = srcCodes[r] as number;
          }
        }
      }
    } else if (val === null) {
      if (ids === null) {
        for (let i = 0; i < count; i++)
          dst[base + i] = remap[srcCodes[from + i] as number] as number;
      } else {
        for (let i = 0; i < count; i++) {
          dst[base + i] = remap[srcCodes[ids[from + i] as number] as number] as number;
        }
      }
    } else if (ids === null) {
      for (let i = 0; i < count; i++) {
        const r = from + i;
        if (((val[r >>> 5] as number) & (1 << (r & 31))) === 0) {
          dst[base + i] = -1;
          this.hasNulls = true;
        } else {
          dst[base + i] = remap[srcCodes[r] as number] as number;
        }
      }
    } else {
      for (let i = 0; i < count; i++) {
        const r = ids[from + i] as number;
        if (((val[r >>> 5] as number) & (1 << (r & 31))) === 0) {
          dst[base + i] = -1;
          this.hasNulls = true;
        } else {
          dst[base + i] = remap[srcCodes[r] as number] as number;
        }
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    this.rows += count;
    return true;
  }

  truncate(rows: number): void {
    this.rows = Math.max(0, Math.min(rows, this.rows));
  }

  /** Returns a `DictionaryVector` view over captured rows `[offset, offset + count)`. */
  chunkVector(offset: number, count: number): DictionaryVector {
    const dict = this.#dictVector;
    if (dict === null) throw new TypeError("Empty BuildDictCapture");
    const codes = this.#rowToCode.subarray(offset, offset + count);
    if (!this.hasNulls) {
      return {
        form: "dictionary",
        type: this.#type,
        length: count,
        validity: null,
        codes,
        dictionary: dict,
        dictionaryId: this.#outDictId,
      };
    }
    const words = (count + 31) >>> 5;
    const validity = new Uint32Array(words).fill(0xffff_ffff);
    const outCodes = new Int32Array(count);
    let anyNull = false;
    for (let i = 0; i < count; i++) {
      const c = codes[i] ?? -1;
      if (c < 0) {
        validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
        outCodes[i] = 0;
        anyNull = true;
      } else {
        outCodes[i] = c;
      }
    }
    return {
      form: "dictionary",
      type: this.#type,
      length: count,
      validity: anyNull ? validity : null,
      codes: outCodes,
      dictionary: dict,
      dictionaryId: this.#outDictId,
    };
  }

  /** Converts to a `BuildTextDict` in O(1), transferring buffer ownership on success. */
  finish(): BuildTextDict | null {
    if (this.#closed || this.#dictVector === null || this.rows === 0) return null;
    if (this.#remapCharged > 0) {
      this.#charge.free(this.#remapCharged);
      this.#charged -= this.#remapCharged;
      this.#remapCharged = 0;
      this.#remapBuf = EMPTY_I32;
      this.#remap = null;
    }
    const dict = BuildTextDict.fromCaptured(
      this.#type,
      this.#dictVector,
      this.#rowToCode,
      this.hasNulls,
      this.#charge,
      this.#charged,
    );
    if (dict === null) return null;
    this.#charged = 0;
    this.#closed = true;
    this.#dictVector = null;
    this.#dictBytes = EMPTY_U8;
    this.#dictOffsets = EMPTY_I32;
    this.#rowToCode = EMPTY_I32;
    return dict;
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#charged > 0) {
      this.#charge.free(this.#charged);
      this.#charged = 0;
    }
    this.#remapCharged = 0;
    this.#remapBuf = EMPTY_I32;
    this.#remap = null;
    this.#dictVector = null;
    this.#dictBytes = EMPTY_U8;
    this.#dictOffsets = EMPTY_I32;
    this.#rowToCode = EMPTY_I32;
  }
}

const PROBE_OUT_BYTES = BATCH_ROWS * 4 + VALIDITY_WORDS * 4;
const PROBE_TABLE_BYTES = DICT_SLOTS * 4 + (MAX_JOIN_DICT_ENTRIES + 1) * 4 + MAX_JOIN_DICT_BYTES;

/**
 * Per-probe-column text dictionary helper for `#pairBatch`:
 * - Passes through existing `DictionaryVector` probe columns by gathering only `int32` codes
 *   with their original `dictionary` and `dictionaryId`.
 * - Encodes low-cardinality `FlatVector` text probe columns across pair batches, exploiting
 *   `pairProbe` run-length grouping so repeated probe rows hash/lookup only once per run.
 * - Falls back to `null` (caller uses `ColumnStore`) on refusal or cardinality/byte overflow.
 */
export class ProbeTextDict {
  readonly #type: PhysicalType;
  readonly #charge: ByteCharge;
  #outCodes = EMPTY_I32;
  #outValidity = EMPTY_U32;
  #outCharged = 0;
  #slots = EMPTY_I32;
  #offsets = EMPTY_I32;
  #bytes = EMPTY_U8;
  #dictView = EMPTY_VIEW;
  #tableCharged = 0;
  #size = 0;
  #used = 0;
  #id = 0;
  #snapshot: FlatVector | null = null;
  #flatDisabled = false;
  #outDisabled = false;

  constructor(type: PhysicalType, charge: ByteCharge) {
    this.#type = type;
    this.#charge = charge;
  }

  #ensureOut(): boolean {
    if (this.#outCharged > 0) return true;
    if (this.#outDisabled) return false;
    if (!this.#charge.allocate(PROBE_OUT_BYTES)) {
      this.#outDisabled = true;
      return false;
    }
    this.#outCharged = PROBE_OUT_BYTES;
    this.#outCodes = new Int32Array(BATCH_ROWS);
    this.#outValidity = new Uint32Array(VALIDITY_WORDS);
    return true;
  }

  #ensureTable(): boolean {
    if (this.#tableCharged > 0) return true;
    if (this.#flatDisabled) return false;
    if (!this.#charge.allocate(PROBE_TABLE_BYTES)) {
      this.#flatDisabled = true;
      return false;
    }
    this.#tableCharged = PROBE_TABLE_BYTES;
    this.#slots = new Int32Array(DICT_SLOTS).fill(-1);
    this.#offsets = new Int32Array(MAX_JOIN_DICT_ENTRIES + 1);
    this.#bytes = new Uint8Array(MAX_JOIN_DICT_BYTES);
    this.#dictView = new DataView(this.#bytes.buffer);
    return true;
  }

  /** Charged output code buffer for fused dictionary gather, or null if refused. */
  ensureOutCodes(): Int32Array | null {
    return this.#ensureOut() ? this.#outCodes : null;
  }

  /**
   * Gathers `source` for `pairProbe[0 .. count)` into a `DictionaryVector`, or returns `null`
   * when the caller should fall back to `probeOut.append`.
   */
  gatherPairs(source: Vector, pairProbe: Uint16Array, count: number): DictionaryVector | null {
    if (source.form === "dictionary") {
      if (!this.#ensureOut()) return null;
      const outCodes = this.#outCodes;
      const srcCodes = source.codes;
      const validity = source.validity;
      if (validity === null) {
        /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
        for (let i = 0; i < count; i++) {
          outCodes[i] = srcCodes[pairProbe[i] as number] as number;
        }
        /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
        return {
          form: "dictionary",
          type: source.type,
          length: count,
          validity: null,
          codes: outCodes,
          dictionary: source.dictionary,
          dictionaryId: source.dictionaryId,
        };
      }
      const outValidity = this.#outValidity;
      let anyNull = false;
      for (let i = 0; i < count; i++) {
        const row = pairProbe[i] ?? 0;
        if (((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) {
          if (!anyNull) {
            outValidity.fill(0xffff_ffff);
            anyNull = true;
          }
          outValidity[i >>> 5] = (outValidity[i >>> 5] ?? 0) & ~(1 << (i & 31));
          outCodes[i] = 0;
        } else {
          outCodes[i] = srcCodes[row] ?? 0;
        }
      }
      return {
        form: "dictionary",
        type: source.type,
        length: count,
        validity: anyNull ? outValidity : null,
        codes: outCodes,
        dictionary: source.dictionary,
        dictionaryId: source.dictionaryId,
      };
    }

    if (source.form !== "flat" || source.data.layout !== "varlen" || this.#flatDisabled) {
      return null;
    }
    if (!this.#ensureOut() || !this.#ensureTable()) return null;

    const srcBytes = source.data.bytes;
    const srcOffsets = source.data.offsets;
    const validity = source.validity;
    const outCodes = this.#outCodes;
    const outValidity = this.#outValidity;
    const slots = this.#slots;
    const offsets = this.#offsets;
    const bytes = this.#bytes;
    const prevSize = this.#size;
    let size = prevSize;
    let used = this.#used;
    let anyNull = false;
    let prevRow = -1;
    let prevCode = -1;
    let srcView: DataView | null = null;
    const dictView = this.#dictView;

    for (let i = 0; i < count; i++) {
      const row = pairProbe[i] ?? 0;
      if (row === prevRow) {
        if (prevCode < 0) {
          if (!anyNull) {
            outValidity.fill(0xffff_ffff);
            anyNull = true;
          }
          outValidity[i >>> 5] = (outValidity[i >>> 5] ?? 0) & ~(1 << (i & 31));
          outCodes[i] = 0;
        } else {
          outCodes[i] = prevCode;
        }
        continue;
      }
      prevRow = row;
      if (validity !== null && ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) {
        prevCode = -1;
        if (!anyNull) {
          outValidity.fill(0xffff_ffff);
          anyNull = true;
        }
        outValidity[i >>> 5] = (outValidity[i >>> 5] ?? 0) & ~(1 << (i & 31));
        outCodes[i] = 0;
        continue;
      }
      const from = srcOffsets[row] ?? 0;
      const to = srcOffsets[row + 1] ?? 0;
      const vLen = to - from;
      let code = -1;
      if (size > 0 && size <= 8) {
        if (vLen >= 4 && vLen <= 8) {
          srcView ??= new DataView(srcBytes.buffer, srcBytes.byteOffset, srcBytes.byteLength);
          const w0 = srcView.getInt32(from, true);
          const w1 = srcView.getInt32(to - 4, true);
          for (let cand = 0; cand < size; cand++) {
            const cStart = offsets[cand] ?? 0;
            const cEnd = offsets[cand + 1] ?? 0;
            if (
              cEnd - cStart === vLen &&
              dictView.getInt32(cStart, true) === w0 &&
              dictView.getInt32(cEnd - 4, true) === w1
            ) {
              code = cand;
              break;
            }
          }
        } else if (vLen >= 9 && vLen <= 12) {
          srcView ??= new DataView(srcBytes.buffer, srcBytes.byteOffset, srcBytes.byteLength);
          const w0 = srcView.getInt32(from, true);
          const w1 = srcView.getInt32(from + 4, true);
          const w2 = srcView.getInt32(to - 4, true);
          for (let cand = 0; cand < size; cand++) {
            const cStart = offsets[cand] ?? 0;
            const cEnd = offsets[cand + 1] ?? 0;
            if (
              cEnd - cStart === vLen &&
              dictView.getInt32(cStart, true) === w0 &&
              dictView.getInt32(cStart + 4, true) === w1 &&
              dictView.getInt32(cEnd - 4, true) === w2
            ) {
              code = cand;
              break;
            }
          }
        } else {
          const b0 = vLen > 0 ? (srcBytes[from] ?? 0) : 0;
          for (let cand = 0; cand < size; cand++) {
            const cStart = offsets[cand] ?? 0;
            const cEnd = offsets[cand + 1] ?? 0;
            if (
              cEnd - cStart === vLen &&
              (vLen === 0 ||
                (bytes[cStart] === b0 && bytesMatch(bytes, cStart, srcBytes, from, vLen)))
            ) {
              code = cand;
              break;
            }
          }
        }
      }
      if (code < 0) {
        srcView ??= new DataView(srcBytes.buffer, srcBytes.byteOffset, srcBytes.byteLength);
        let s = hashWordSlice(srcBytes, srcView, from, to) & DICT_MASK;
        for (;;) {
          const cand = slots[s] ?? -1;
          if (cand < 0) {
            if (size >= MAX_JOIN_DICT_ENTRIES || used + vLen > MAX_JOIN_DICT_BYTES) {
              // Leave any previously emitted snapshot's prefix untouched; disable flat encoding.
              this.#flatDisabled = true;
              if (this.#snapshot === null) {
                // Nothing was ever emitted from this table, so free its bytes immediately.
                this.#charge.free(this.#tableCharged);
                this.#tableCharged = 0;
                this.#slots = EMPTY_I32;
                this.#offsets = EMPTY_I32;
                this.#bytes = EMPTY_U8;
                this.#dictView = EMPTY_VIEW;
              }
              return null;
            }
            code = size++;
            slots[s] = code;
            let b = 0;
            for (; b + 4 <= vLen; b += 4)
              dictView.setInt32(used + b, srcView.getInt32(from + b, true), true);
            for (; b < vLen; b++) bytes[used + b] = srcBytes[from + b] ?? 0;
            used += vLen;
            offsets[size] = used;
            break;
          }
          const cStart = offsets[cand] ?? 0;
          const cEnd = offsets[cand + 1] ?? 0;
          if (
            cEnd - cStart === vLen &&
            bytesMatchView(bytes, dictView, cStart, srcBytes, srcView, from, vLen)
          ) {
            code = cand;
            break;
          }
          s = (s + 1) & DICT_MASK;
        }
      }
      prevCode = code;
      outCodes[i] = code;
    }

    this.#size = size;
    this.#used = used;
    if (size !== prevSize || this.#snapshot === null) {
      this.#id = newDictionaryId();
      this.#snapshot = {
        form: "flat",
        type: this.#type,
        length: size,
        validity: null,
        data: { layout: "varlen", bytes, offsets },
      };
    }
    return {
      form: "dictionary",
      type: this.#type,
      length: count,
      validity: anyNull ? outValidity : null,
      codes: outCodes,
      dictionary: this.#snapshot,
      dictionaryId: this.#id,
    };
  }

  close(): void {
    const total = this.#outCharged + this.#tableCharged;
    if (total > 0) this.#charge.free(total);
    this.#outCharged = 0;
    this.#tableCharged = 0;
    this.#outCodes = EMPTY_I32;
    this.#outValidity = EMPTY_U32;
    this.#slots = EMPTY_I32;
    this.#offsets = EMPTY_I32;
    this.#bytes = EMPTY_U8;
    this.#dictView = EMPTY_VIEW;
    this.#snapshot = null;
    this.#size = 0;
    this.#used = 0;
    this.#id = 0;
    this.#flatDisabled = false;
    this.#outDisabled = false;
  }
}
