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
/** Resident build-side row limit for attempting build-side text dictionary encoding. */
export const MAX_BUILD_DICT_ROWS = 32_768;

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
 * Maps each build row to its dictionary code (`-1` for NULL) and gathers output batches as
 * `DictionaryVector` with one stable `dictionaryId`.
 */
export class BuildTextDict {
  readonly id: number;
  readonly vector: FlatVector;
  readonly rowToCode: Int32Array;
  readonly hasNulls: boolean;
  readonly #type: PhysicalType;
  readonly #charge: ByteCharge;
  #retainedBytes: number;
  #outCodes: Int32Array;
  #outValidity: Uint32Array;

  private constructor(
    type: PhysicalType,
    vector: FlatVector,
    rowToCode: Int32Array,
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

    // Charge working buffers up front: rowToCode + hash slots + offsets + output scratch + initial bytes.
    const rowBytes = rows * 4;
    const slotBytes = DICT_SLOTS * 4;
    const offBytes = (MAX_JOIN_DICT_ENTRIES + 1) * 4;
    const outBytes = BATCH_ROWS * 4 + VALIDITY_WORDS * 4;
    let bufCap = 4096;
    let charged = rowBytes + slotBytes + offBytes + outBytes + bufCap;
    if (!charge.allocate(charged)) return null;

    const cleanup = (): null => {
      if (charged > 0) {
        charge.free(charged);
        charged = 0;
      }
      return null;
    };

    const rowToCode = new Int32Array(rows);
    const slots = new Int32Array(DICT_SLOTS).fill(-1);
    const offsets = new Int32Array(MAX_JOIN_DICT_ENTRIES + 1);
    let bytes = new Uint8Array(bufCap);
    let dictView = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    let size = 0;
    let used = 0;
    let hasNulls = false;

    const chunkRows = store.chunkRows;
    for (let k = 0; k < store.chunkCount; k++) {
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
              return cleanup();
            }
            if (used + vLen > bufCap) {
              let nextCap = bufCap * 2;
              while (nextCap < used + vLen) nextCap *= 2;
              if (nextCap > MAX_JOIN_DICT_BYTES) nextCap = MAX_JOIN_DICT_BYTES;
              if (!charge.allocate(nextCap)) return cleanup();
              charged += nextCap;
              const next = new Uint8Array(nextCap);
              next.set(bytes.subarray(0, used));
              charge.free(bufCap);
              charged -= bufCap;
              bytes = next;
              dictView = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
              bufCap = nextCap;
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
        rowToCode[base + i] = code;
      }
      if (k + 1 < store.chunkCount && slice.due()) yield;
    }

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
      charged,
    );
  }

  /** Gathers `count` build rows from `pairBuild[0 .. count)` into a `DictionaryVector`. */
  gatherPairs(pairBuild: Int32Array, count: number): DictionaryVector {
    const rowToCode = this.rowToCode;
    const outCodes = this.#outCodes;
    if (!this.hasNulls) {
      for (let i = 0; i < count; i++) {
        outCodes[i] = rowToCode[pairBuild[i] ?? 0] ?? 0;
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
  ): DictionaryVector {
    const rowToCode = this.rowToCode;
    const outCodes = this.#outCodes;
    if (!outer && !this.hasNulls) {
      if (rows === null) {
        for (let k = 0; k < count; k++) {
          const head = heads[k] ?? 0;
          if (head !== 0) outCodes[k] = rowToCode[head - 1] ?? 0;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const head = heads[k] ?? 0;
          if (head !== 0) outCodes[rows[k] ?? 0] = rowToCode[head - 1] ?? 0;
        }
      }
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

  close(): void {
    if (this.#retainedBytes > 0) {
      this.#charge.free(this.#retainedBytes);
      this.#retainedBytes = 0;
    }
    this.#outCodes = EMPTY_I32;
    this.#outValidity = EMPTY_U32;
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
        for (let i = 0; i < count; i++) {
          outCodes[i] = srcCodes[pairProbe[i] ?? 0] ?? 0;
        }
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
