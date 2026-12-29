/**
 * Sort keys for the sort, top-N and per-group top-k operators.
 *
 * ## Law (PostgreSQL ORDER BY)
 * - Each key is a column with ASC/DESC and NULLS FIRST/LAST; NaN sorts above every number,
 *   −0 = 0, NUMERIC by value (`1.0` = `1.00`), INTERVAL by its normalized span, an enum by its
 *   declaration rank, text in C collation (byte order) unless the key names an ICU collation.
 * - **Key mode.** Every key encodes to the frozen sort-key bytes (keys/key-encoding.ts): byte
 *   order is the order. Rows carry the bytes and their first `PREFIX_WORDS` big-endian 32-bit
 *   words, so the in-memory sort is a radix sort over the words with a full byte comparison only
 *   among rows whose prefixes tie, and a merge compares words first.
 * - **Ranks.** A key with an ICU collation sorts by a query-wide rank: the distinct values,
 *   ordered by `Intl.Collator(locale).compare` with ties broken by bytes, numbered; the rank
 *   (an int32) takes the text's place in the key bytes. Ranks need every distinct value first.
 * - **Compare mode (ICU external fallback, and JSON/array keys).** When the ranks do not
 *   fit, or a key is JSON or an array, rows are ordered by a comparator over the values
 *   themselves (`compareRows`): kernels/structural-order.ts over the stored bytes of JSONB and
 *   arrays, `Intl.Collator` on decoded strings for ICU text (the one case that decodes, charged by
 *   the caller).
 * Ties are equal keys: the sorts are not stable, as SQL allows.
 */
import { encodeKeyBatch, enumRank, KeyBatch, type KeyColumn } from "../keys/key-encoding.js";
import type { Collation } from "../ir/ir.js";
import type { PhysicalType, StatValue } from "../types.js";
import { int128At } from "../vector/int128.js";
import { decodeUtf8, type ByteCharge } from "../vector/varlen.js";
import {
  scaleAt,
  smallCoefficient,
  specialAt,
  type FlatVector,
  type Validity,
  type Vector,
} from "../vector/vector.js";
import { wordsOf } from "./column-store.js";
import { slotSpan, structuralOrder, type StructuralOrder } from "./kernels/structural-order.js";
import { SLICE_ROWS, type Slice } from "./slices.js";
import { compareDecimals } from "./semantic.js";

export interface SortColumn {
  /** Input column the key reads (the executor projects key expressions first). */
  readonly column: number;
  readonly direction: "asc" | "desc";
  readonly nulls: "first" | "last";
  readonly collation: Collation;
}

/**
 * Big-endian 32-bit words of key prefix each row carries (20 bytes: two fixed-width keys such as
 * `f09, id`). Keys are prefix-free, so when no key is longer the words alone order the rows.
 */
export const PREFIX_WORDS = 5;

/** Whether `collation` is the byte order (C), so no ranks are needed. */
export function isByteCollation(collation: Collation): boolean {
  return (
    collation === null ||
    collation === "C" ||
    collation === "POSIX" ||
    collation === "default" ||
    collation === "ucs_basic"
  );
}

/** How a sort over these keys runs: bytes, ICU ranks, or a value comparator. */
export function sortMode(
  types: readonly PhysicalType[],
  keys: readonly SortColumn[],
): "keys" | "ranks" | "compare" {
  let ranks = false;
  for (const key of keys) {
    const type = types[key.column];
    if (type === undefined) throw new RangeError("Sort key column out of range");
    if (type.kind === "json" || type.kind === "array" || type.kind === "locator") return "compare";
    if (!isByteCollation(key.collation)) {
      if (type.kind !== "text")
        throw new TypeError(`COLLATE applies to text, not ${type.kind} (lowering checks)`);
      ranks = true;
    }
  }
  return ranks ? "ranks" : "keys";
}

/** Unsigned byte order of two ranges: −1, 0, 1. */
export function compareRanges(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  b: Uint8Array,
  bStart: number,
  bEnd: number,
): number {
  const length = Math.min(aEnd - aStart, bEnd - bStart);
  for (let i = 0; i < length; i++) {
    const d = (a[aStart + i] ?? 0) - (b[bStart + i] ?? 0);
    if (d !== 0) return d < 0 ? -1 : 1;
  }
  const d = aEnd - aStart - (bEnd - bStart);
  return d === 0 ? 0 : d < 0 ? -1 : 1;
}

/**
 * Encodes the sort keys of rows `ids[from … from + count)` (or `from …`) of `columns` into a
 * reusable `KeyBatch` plus dense prefix words: the trailing columns rows carry.
 */
export class SortKeyEncoder {
  readonly keys: KeyBatch;
  readonly prefixes: Int32Array[];
  readonly bytesVector: FlatVector;
  readonly prefixVectors: FlatVector[];
  constructor(
    readonly sortColumns: readonly SortColumn[],
    charge: ByteCharge,
    capacity = 2048,
  ) {
    this.keys = new KeyBatch(charge, 1 << 30);
    this.prefixes = Array.from({ length: PREFIX_WORDS }, () => new Int32Array(capacity));
    if (!charge.allocate(PREFIX_WORDS * capacity * 4))
      throw new RangeError("A sort key encoder must be admitted");
    this.bytesVector = {
      form: "flat",
      type: { kind: "bytes" },
      length: 0,
      validity: null,
      data: { layout: "varlen", bytes: new Uint8Array(0), offsets: new Int32Array(1) },
    };
    this.prefixVectors = this.prefixes.map((values): FlatVector => ({
      form: "flat",
      type: { kind: "int32", bits: 32 },
      length: 0,
      validity: null,
      data: { layout: "i32", values },
    }));
  }

  /**
   * Encodes; returns the rows done (fewer when the key bytes were refused: `requiredBytes`).
   * `substitute[k]`, when set, replaces key k's column (ICU ranks).
   */
  encode(
    columns: readonly Vector[],
    ids: Uint16Array | null,
    from: number,
    count: number,
    substitute: ReadonlyArray<Vector | null> | null = null,
  ): { done: number; requiredBytes: number } {
    const keyColumns: KeyColumn[] = this.sortColumns.map((key, k) => ({
      vector: substitute?.[k] ?? columnAt(columns, key.column),
      direction: key.direction,
      nulls: key.nulls,
    }));
    const selection =
      ids === null ? identity(from, count) : { rows: ids.subarray(from, from + count), count };
    const result = encodeKeyBatch("sort", keyColumns, { length: 1 << 16, selection }, this.keys);
    const done = result.encoded;
    const keys = this.keys;
    const bytes = keys.writer.bytes;
    const offsets = keys.offsets;
    const prefixes = this.prefixes;
    for (let k = 0; k < done; k++) {
      const start = offsets[k] ?? 0;
      const end = offsets[k + 1] ?? 0;
      if (end - start >= 4 * PREFIX_WORDS) {
        // The usual case for wide keys: every prefix byte is a key byte.
        for (let w = 0; w < PREFIX_WORDS; w++) {
          const at = start + 4 * w;
          const prefix = prefixes[w];
          if (prefix === undefined) continue;
          prefix[k] =
            ((bytes[at] ?? 0) << 24) |
            ((bytes[at + 1] ?? 0) << 16) |
            ((bytes[at + 2] ?? 0) << 8) |
            (bytes[at + 3] ?? 0);
        }
        continue;
      }
      for (let w = 0; w < PREFIX_WORDS; w++) {
        let word = 0;
        for (let b = 0; b < 4; b++) {
          const index = start + w * 4 + b;
          word = (word << 8) | (index < end ? (bytes[index] ?? 0) : 0);
        }
        const prefix = prefixes[w];
        if (prefix !== undefined) prefix[k] = word;
      }
    }
    // The dense tail vectors: row k of this call.
    (this.bytesVector as { data: unknown }).data = {
      layout: "varlen",
      bytes,
      offsets: keys.offsets,
    };
    this.bytesVector.length = done;
    for (const vector of this.prefixVectors) vector.length = done;
    return { done, requiredBytes: result.done ? 0 : result.requiredBytes };
  }

  /** The tail vectors after `encode`: key bytes, then the prefix words. */
  get tail(): Vector[] {
    return [this.bytesVector, ...this.prefixVectors];
  }

  /** Drop an abandoned key before any subsequent spill/progress request. */
  reset(): void {
    (this.bytesVector as { data: unknown }).data = {
      layout: "varlen",
      bytes: new Uint8Array(0),
      offsets: this.keys.offsets,
    };
    this.keys.writer.reset();
    this.keys.count = 0;
    this.keys.offsets[0] = 0;
    this.bytesVector.length = 0;
    (this.bytesVector as { data: unknown }).data = {
      layout: "varlen",
      bytes: this.keys.writer.bytes,
      offsets: this.keys.offsets,
    };
  }

  close(charge: ByteCharge): void {
    this.keys.close();
    charge.free(PREFIX_WORDS * (this.prefixes[0]?.length ?? 0) * 4);
  }
}

function columnAt(columns: readonly Vector[], c: number): Vector {
  const column = columns[c];
  if (column === undefined) throw new RangeError(`No sort column ${String(c)}`);
  return column;
}

// Module scratch, safe across awaits: filled once with identity rows and never written
// again, so a view handed out stays valid when the array is later replaced by a longer one.
let identityRows = new Uint16Array(0);
function identity(from: number, count: number): { rows: Uint16Array; count: number } {
  if (identityRows.length < from + count) {
    identityRows = new Uint16Array(Math.max(2048, from + count));
    for (let i = 0; i < identityRows.length; i++) identityRows[i] = i;
  }
  return { rows: identityRows.subarray(from, from + count), count };
}

const MERGE_SLICE_CMPS = 32;

/** Classic TimSort minimum natural-run length in [16..32] for balanced run merges. */
function minRunLength(n: number): number {
  let r = 0;
  while (n >= 32) {
    r |= n & 1;
    n >>>= 1;
  }
  return n + r;
}

/** First index in `ids[base..base+len)` strictly greater than `key` (left-stable trim). */
function gallopRight(
  key: number,
  ids: Int32Array,
  base: number,
  len: number,
  compare: (a: number, b: number) => number,
): number {
  if (len === 0 || compare(ids[base] ?? 0, key) > 0) return 0;
  let lastOfs = 0;
  let ofs = 1;
  while (ofs < len && compare(ids[base + ofs] ?? 0, key) <= 0) {
    lastOfs = ofs;
    ofs = (ofs << 1) + 1;
    if (ofs <= 0) ofs = len;
  }
  if (ofs > len) ofs = len;
  let lo = lastOfs + 1;
  let hi = ofs;
  while (lo < hi) {
    const mid = lo + ((hi - lo) >>> 1);
    if (compare(ids[base + mid] ?? 0, key) <= 0) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

/** Count of leading elements in `ids[base..base+len)` strictly less than `key` (right-stable trim). */
function gallopLeft(
  key: number,
  ids: Int32Array,
  base: number,
  len: number,
  compare: (a: number, b: number) => number,
): number {
  if (len === 0 || compare(ids[base + len - 1] ?? 0, key) < 0) return len;
  let lastOfs = 0;
  let ofs = 1;
  while (ofs < len && compare(ids[base + len - 1 - ofs] ?? 0, key) >= 0) {
    lastOfs = ofs;
    ofs = (ofs << 1) + 1;
    if (ofs <= 0) ofs = len;
  }
  if (ofs > len) ofs = len;
  let lo = len - ofs;
  let hi = len - lastOfs - 1;
  while (lo < hi) {
    const mid = lo + ((hi - lo) >>> 1);
    if (compare(ids[base + mid] ?? 0, key) < 0) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

/**
 * Sorts `ids` by `compare` (stably) in slices using a TimSort-style natural-run merge sort:
 * detects ascending (`<=`) and descending (`>=`, reversing in place and restoring equal-key
 * sub-runs for stability) natural runs, extends short runs via binary insertion sort, and merges
 * balanced runs on a stack through `temp` (at least `ids.length`, the caller's charged scratch)
 * with O(log N) boundary trimming. Comparisons are checked in batches of `MERGE_SLICE_CMPS`,
 * since a comparison's cost is unbounded (wide keys, decoded values); copies and reversals are
 * checked every `SLICE_ROWS` elements.
 */
export function* mergeSortJob(
  ids: Int32Array,
  temp: Int32Array,
  compare: (a: number, b: number) => number,
  slice: Slice,
): Generator<void, void, void> {
  const n = ids.length;
  if (n <= 1) return;

  const minRun = minRunLength(n);
  // Maximum pending runs for 2^31 elements under TimSort's Fibonacci stack invariant is < 64.
  const runBase = new Int32Array(64);
  const runLen = new Int32Array(64);
  let top = 0;
  // One count across runs: short runs must not each start a fresh one.
  let cmps = MERGE_SLICE_CMPS;

  let lo = 0;
  while (lo < n) {
    // 1. Scan next natural run: skip leading equal elements, then follow ascending (<=) or
    //    descending (>=, reversing in place and restoring equal-key sub-runs for stability).
    let runHi = lo + 1;
    if (runHi < n) {
      let sawEq = false;
      let firstCmp = compare(ids[lo] ?? 0, ids[runHi] ?? 0);
      while (firstCmp === 0 && ++runHi < n) {
        sawEq = true;
        firstCmp = compare(ids[runHi - 1] ?? 0, ids[runHi] ?? 0);
        if (--cmps === 0) {
          cmps = MERGE_SLICE_CMPS;
          if (slice.due()) yield;
        }
      }
      if (runHi < n) {
        runHi++;
        if (firstCmp > 0) {
          while (runHi < n) {
            const c = compare(ids[runHi - 1] ?? 0, ids[runHi] ?? 0);
            if (c < 0) break;
            if (c === 0) sawEq = true;
            runHi++;
            if (--cmps === 0) {
              cmps = MERGE_SLICE_CMPS;
              if (slice.due()) yield;
            }
          }
          for (let l = lo, r = runHi - 1; l < r;) {
            const steps = Math.min(SLICE_ROWS >>> 1, (r - l + 1) >>> 1);
            for (let s = 0; s < steps; s++, l++, r--) {
              const t = ids[l] ?? 0;
              ids[l] = ids[r] ?? 0;
              ids[r] = t;
            }
            if (l < r && slice.due()) yield;
          }
          if (sawEq) {
            let eqStart = lo;
            for (let i = lo + 1; i <= runHi; i++) {
              let same = false;
              if (i < runHi) {
                same = compare(ids[eqStart] ?? 0, ids[i] ?? 0) === 0;
                if (--cmps === 0) {
                  cmps = MERGE_SLICE_CMPS;
                  if (slice.due()) yield;
                }
              }
              if (!same) {
                for (let l = eqStart, r = i - 1; l < r;) {
                  const steps = Math.min(SLICE_ROWS >>> 1, (r - l + 1) >>> 1);
                  for (let s = 0; s < steps; s++, l++, r--) {
                    const t = ids[l] ?? 0;
                    ids[l] = ids[r] ?? 0;
                    ids[r] = t;
                  }
                  if (l < r && slice.due()) yield;
                }
                eqStart = i;
              }
            }
          }
        } else {
          while (runHi < n) {
            if (compare(ids[runHi - 1] ?? 0, ids[runHi] ?? 0) > 0) break;
            runHi++;
            if (--cmps === 0) {
              cmps = MERGE_SLICE_CMPS;
              if (slice.due()) yield;
            }
          }
        }
      }
    }

    // 2. Extend short runs to `minRun` with stable binary insertion sort.
    const force = Math.min(n - lo, minRun);
    if (runHi - lo < force) {
      const targetEnd = lo + force;
      for (let i = runHi; i < targetEnd; i++) {
        const pivot = ids[i] ?? 0;
        let left = lo;
        let right = i;
        while (left < right) {
          const mid = left + ((right - left) >>> 1);
          if (compare(pivot, ids[mid] ?? 0) < 0) right = mid;
          else left = mid + 1;
          if (--cmps === 0) {
            cmps = MERGE_SLICE_CMPS;
            if (slice.due()) yield;
          }
        }
        for (let k = i; k > left; k--) ids[k] = ids[k - 1] ?? 0;
        ids[left] = pivot;
      }
      runHi = targetEnd;
    }

    // 3. Push run, maintain the 4-run TimSort balance invariant, and force-drain at `lo === n`.
    runBase[top] = lo;
    runLen[top] = runHi - lo;
    top++;
    lo = runHi;
    while (top > 1) {
      let m = top - 2;
      if (lo < n) {
        const lm = runLen[m] ?? 0;
        const lm1 = runLen[m + 1] ?? 0;
        const lmPrev = m > 0 ? (runLen[m - 1] ?? 0) : 0;
        const lmPrev2 = m > 1 ? (runLen[m - 2] ?? 0) : 0;
        if ((m > 0 && lmPrev <= lm + lm1) || (m > 1 && lmPrev2 <= lmPrev + lm)) {
          if (lmPrev < lm1) m--;
        } else if (lm > lm1) {
          break;
        }
      } else if (m > 0 && (runLen[m - 1] ?? 0) < (runLen[m + 1] ?? 0)) {
        m--;
      }

      let base1 = runBase[m] ?? 0;
      let len1 = runLen[m] ?? 0;
      const base2 = runBase[m + 1] ?? 0;
      let len2 = runLen[m + 1] ?? 0;
      runLen[m] = len1 + len2;
      if (m === top - 3) {
        runBase[m + 1] = runBase[m + 2] ?? 0;
        runLen[m + 1] = runLen[m + 2] ?? 0;
      }
      top--;

      // Already ordered across the boundary: zero copies.
      if (compare(ids[base1 + len1 - 1] ?? 0, ids[base2] ?? 0) <= 0) {
        if (slice.due()) yield;
        continue;
      }

      // O(log N) boundary trim: skip elements already in final sorted position.
      const k = gallopRight(ids[base2] ?? 0, ids, base1, len1, compare);
      base1 += k;
      len1 -= k;
      if (slice.due()) yield;
      if (len1 === 0) continue;

      len2 = gallopLeft(ids[base1 + len1 - 1] ?? 0, ids, base2, len2, compare);
      if (slice.due()) yield;
      if (len2 === 0) continue;

      if (len1 <= len2) {
        if (len1 <= SLICE_ROWS) {
          temp.set(ids.subarray(base1, base1 + len1), 0);
        } else {
          for (let off = 0; off < len1; off += SLICE_ROWS) {
            const chunk = Math.min(SLICE_ROWS, len1 - off);
            temp.set(ids.subarray(base1 + off, base1 + off + chunk), off);
            if (off + chunk < len1 && slice.due()) yield;
          }
        }
        let i = 0;
        let j = base2;
        const end2 = base2 + len2;
        let dest = base1;
        // After boundary trim, `ids[j] < temp[0]` is guaranteed.
        ids[dest++] = ids[j++] ?? 0;
        while (i < len1 && j < end2) {
          let mCmps = MERGE_SLICE_CMPS;
          while (mCmps-- > 0 && i < len1 && j < end2) {
            ids[dest++] =
              compare(temp[i] ?? 0, ids[j] ?? 0) <= 0 ? (temp[i++] ?? 0) : (ids[j++] ?? 0);
          }
          if (slice.due()) yield;
        }
        const rem = len1 - i;
        if (rem > 0) {
          if (rem <= SLICE_ROWS) {
            ids.set(temp.subarray(i, i + rem), dest);
          } else {
            for (let off = 0; off < rem; off += SLICE_ROWS) {
              const chunk = Math.min(SLICE_ROWS, rem - off);
              ids.set(temp.subarray(i + off, i + off + chunk), dest + off);
              if (off + chunk < rem && slice.due()) yield;
            }
          }
        }
      } else {
        if (len2 <= SLICE_ROWS) {
          temp.set(ids.subarray(base2, base2 + len2), 0);
        } else {
          for (let off = 0; off < len2; off += SLICE_ROWS) {
            const chunk = Math.min(SLICE_ROWS, len2 - off);
            temp.set(ids.subarray(base2 + off, base2 + off + chunk), off);
            if (off + chunk < len2 && slice.due()) yield;
          }
        }
        let i = base1 + len1 - 1;
        let j = len2 - 1;
        let dest = base2 + len2 - 1;
        // After boundary trim, `ids[i] > temp[j]` is guaranteed.
        ids[dest--] = ids[i--] ?? 0;
        while (i >= base1 && j >= 0) {
          let mCmps = MERGE_SLICE_CMPS;
          while (mCmps-- > 0 && i >= base1 && j >= 0) {
            ids[dest--] =
              compare(ids[i] ?? 0, temp[j] ?? 0) <= 0 ? (temp[j--] ?? 0) : (ids[i--] ?? 0);
          }
          if (slice.due()) yield;
        }
        const rem = j + 1;
        if (rem > 0) {
          if (rem <= SLICE_ROWS) {
            ids.set(temp.subarray(0, rem), base1);
          } else {
            for (let off = 0; off < rem; off += SLICE_ROWS) {
              const chunk = Math.min(SLICE_ROWS, rem - off);
              ids.set(temp.subarray(off, off + chunk), base1 + off);
              if (off + chunk < rem && slice.due()) yield;
            }
          }
        }
      }
    }
  }
}

/**
 * Specialized stable merge sort for small (`n < SMALL_SORT`) 1-word uint32 keys: avoids
 * per-comparison comparator closures and per-comparison `slice.tick()` calls.
 */
/* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
export function* mergeSortUint32x1(
  ids: Int32Array,
  temp: Int32Array,
  w0: Uint32Array,
  slice: Slice,
): Generator<void, void, void> {
  const n = ids.length;
  const run = 16;
  for (let lo = 0; lo < n; lo += run) {
    const hi = lo + run < n ? lo + run : n;
    for (let i = lo + 1; i < hi; i++) {
      const value = ids[i] as number;
      const kv = w0[value] as number;
      let j = i - 1;
      for (; j >= lo; j--) {
        const cur = ids[j] as number;
        if ((w0[cur] as number) <= kv) break;
        ids[j + 1] = cur;
      }
      ids[j + 1] = value;
    }
  }
  if (n <= run) return;
  let from: Int32Array = ids;
  let to: Int32Array = temp.subarray(0, n);
  for (let width = run; width < n; width *= 2) {
    for (let lo = 0; lo < n; lo += 2 * width) {
      const mid = lo + width < n ? lo + width : n;
      const hi = lo + 2 * width < n ? lo + 2 * width : n;
      let i = lo;
      let j = mid;
      let k = lo;
      while (i < mid && j < hi) {
        const a = from[i] as number;
        const b = from[j] as number;
        if ((w0[a] as number) <= (w0[b] as number)) {
          to[k++] = a;
          i++;
        } else {
          to[k++] = b;
          j++;
        }
      }
      while (i < mid) to[k++] = from[i++] as number;
      while (j < hi) to[k++] = from[j++] as number;
    }
    const swap = from;
    from = to;
    to = swap;
    if (slice.due()) yield;
  }
  if (from !== ids) ids.set(from);
}

/**
 * Specialized stable merge sort for small (`n < SMALL_SORT`) 2-word uint32 keys: avoids
 * per-comparison comparator closures and per-comparison `slice.tick()` calls.
 */
export function* mergeSortUint32x2(
  ids: Int32Array,
  temp: Int32Array,
  w0: Uint32Array,
  w1: Uint32Array,
  slice: Slice,
): Generator<void, void, void> {
  const n = ids.length;
  const run = 16;
  for (let lo = 0; lo < n; lo += run) {
    const hi = lo + run < n ? lo + run : n;
    for (let i = lo + 1; i < hi; i++) {
      const value = ids[i] as number;
      const k0 = w0[value] as number;
      const k1 = w1[value] as number;
      let j = i - 1;
      for (; j >= lo; j--) {
        const cur = ids[j] as number;
        const c0 = w0[cur] as number;
        if (c0 < k0 || (c0 === k0 && (w1[cur] as number) <= k1)) break;
        ids[j + 1] = cur;
      }
      ids[j + 1] = value;
    }
  }
  if (n <= run) return;
  let from: Int32Array = ids;
  let to: Int32Array = temp.subarray(0, n);
  for (let width = run; width < n; width *= 2) {
    for (let lo = 0; lo < n; lo += 2 * width) {
      const mid = lo + width < n ? lo + width : n;
      const hi = lo + 2 * width < n ? lo + 2 * width : n;
      let i = lo;
      let j = mid;
      let k = lo;
      while (i < mid && j < hi) {
        const a = from[i] as number;
        const b = from[j] as number;
        const a0 = w0[a] as number;
        const b0 = w0[b] as number;
        if (a0 < b0 || (a0 === b0 && (w1[a] as number) <= (w1[b] as number))) {
          to[k++] = a;
          i++;
        } else {
          to[k++] = b;
          j++;
        }
      }
      while (i < mid) to[k++] = from[i++] as number;
      while (j < hi) to[k++] = from[j++] as number;
    }
    const swap = from;
    from = to;
    to = swap;
    if (slice.due()) yield;
  }
  if (from !== ids) ids.set(from);
}
/* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */

// --- compare mode -------------------------------------------------------------------------

function bit(validity: Validity | null, row: number): boolean {
  return validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;
}

/** (flat, slot) of a row, slot −1 when null. */
function resolveRow(vector: Vector, row: number): [FlatVector, number] {
  if (vector.form === "flat") return [vector, bit(vector.validity, row) ? row : -1];
  if (vector.form === "constant") return [vector.value, bit(vector.value.validity, 0) ? 0 : -1];
  if (!bit(vector.validity, row)) return [vector.dictionary, -1];
  const code = vector.codes[row] ?? 0;
  return [vector.dictionary, bit(vector.dictionary.validity, code) ? code : -1];
}

// A cache, not scratch: collators hold no per-call state.
const collators = new Map<string, Intl.Collator>();
/** The collator of an ICU collation name (one per name). */
export function collatorFor(collation: string): Intl.Collator {
  let collator = collators.get(collation);
  if (collator === undefined) {
    collator = new Intl.Collator(collation.replace(/-x-icu$/u, ""));
    collators.set(collation, collator);
  }
  return collator;
}

function compareNumbers(x: number, y: number): number {
  // NaN above every number, NaN = NaN, −0 = 0.
  if (x !== x) return y !== y ? 0 : 1;
  if (y !== y) return -1;
  return x < y ? -1 : x > y ? 1 : 0;
}

function int64Of(data: Extract<FlatVector["data"], { layout: "int64" }>, slot: number): bigint {
  const values = data.values;
  if (values.repr === "safe") return BigInt(values.values[slot] ?? 0);
  const words = wordsOf(values.values);
  return BigInt.asIntN(
    64,
    (BigInt(words[slot * 2 + 1] ?? 0) << 32n) | BigInt((words[slot * 2] ?? 0) >>> 0),
  );
}

/** An operand compare mode decodes once per row: ICU text. */
export type Operand = string;

/**
 * Decoded operands of a set of rows (the resident rows, one merge page, one held row): per key,
 * one operand per row, or null for keys compared natively. Every operand was charged before it
 * was built; `bytes` is what the holder frees.
 */
export interface Operands {
  readonly values: ReadonlyArray<Array<Operand | null> | null>;
  rows: number;
  bytes: number;
}

/** Whether key `key` of `types` is decoded in compare mode: JSONB and arrays compare as stored. */
function decodes(type: PhysicalType | undefined, key: SortColumn): boolean {
  return type?.kind === "text" && !isByteCollation(key.collation);
}

/** Whether compare mode decodes any of these keys. */
export function needsOperands(
  types: readonly PhysicalType[],
  keys: readonly SortColumn[],
): boolean {
  return keys.some((key) => decodes(types[key.column], key));
}

/** An empty operand set for these keys (nothing charged). */
export function emptyOperands(
  types: readonly PhysicalType[],
  keys: readonly SortColumn[],
): Operands {
  return {
    values: keys.map((key) => (decodes(types[key.column], key) ? [] : null)),
    rows: 0,
    bytes: 0,
  };
}

/**
 * Bytes `decodeOperands` charges for rows `from … to` of `columns`: a conservative size (JS
 * strings at two bytes per UTF-8 byte), from the encoded lengths alone.
 */
export function operandBytes(
  types: readonly PhysicalType[],
  keys: readonly SortColumn[],
  columns: readonly Vector[],
  from: number,
  to: number,
): number {
  let bytes = 0;
  for (const key of keys) {
    const type = types[key.column];
    if (!decodes(type, key)) continue;
    const vector = columnAt(columns, key.column);
    for (let row = from; row < to; row++) {
      const [flat, slot] = resolveRow(vector, row);
      bytes += 8;
      if (slot < 0) continue;
      const data = flat.data as { offsets: Int32Array };
      bytes += 32 + 2 * ((data.offsets[slot + 1] ?? 0) - (data.offsets[slot] ?? 0));
    }
  }
  return bytes;
}

/**
 * Decodes the operands of rows `from … to` of `columns` onto the end of `into`, charging
 * `operandBytes` first; returns 0, or the bytes needed with nothing allocated or appended when
 * the charge refuses.
 */
export function decodeOperands(
  types: readonly PhysicalType[],
  keys: readonly SortColumn[],
  columns: readonly Vector[],
  from: number,
  to: number,
  charge: ByteCharge,
  into: Operands,
): number {
  const bytes = operandBytes(types, keys, columns, from, to);
  if (bytes > 0 && !charge.allocate(bytes)) return bytes;
  const length = into.values.map((out) => out?.length ?? 0);
  try {
    for (let k = 0; k < keys.length; k++) {
      const out = into.values[k];
      const key = keys[k];
      const type = key === undefined ? undefined : types[key.column];
      if (out === null || out === undefined || key === undefined || type === undefined) continue;
      const vector = columnAt(columns, key.column);
      for (let row = from; row < to; row++) {
        const [flat, slot] = resolveRow(vector, row);
        if (slot < 0) {
          out.push(null);
          continue;
        }
        const data = flat.data as { bytes: Uint8Array; offsets: Int32Array; layout: "varlen" };
        out.push(decodeUtf8(data, slot));
      }
    }
  } catch (error) {
    // A value that does not decode: nothing stays appended or charged.
    into.values.forEach((out, k) => {
      if (out !== null) out.length = length[k] ?? 0;
    });
    if (bytes > 0) charge.free(bytes);
    throw error;
  }
  into.rows += to - from;
  into.bytes += bytes;
  return 0;
}

/** Empties an operand set, freeing its charge. */
export function dropOperands(operands: Operands, charge: ByteCharge): void {
  if (operands.bytes > 0) charge.free(operands.bytes);
  for (const out of operands.values) if (out !== null) out.length = 0;
  operands.rows = 0;
  operands.bytes = 0;
}

/** Order of two non-null values of one sort column's type (ascending). */
function compareValues(
  type: PhysicalType,
  a: FlatVector,
  i: number,
  b: FlatVector,
  j: number,
  collation: Collation,
  // Missing (undefined) unless the caller decoded them (ICU text).
  p?: Operand | null,
  q?: Operand | null,
): number {
  const x = a.data;
  const y = b.data;
  switch (x.layout) {
    case "bool":
    case "i32":
      return compareNumbers(x.values[i] ?? 0, (y as typeof x).values[j] ?? 0);
    case "f32":
    case "f64":
      return compareNumbers(x.values[i] ?? 0, (y as typeof x).values[j] ?? 0);
    case "int64": {
      const r = x.values;
      const t = (y as typeof x).values;
      if (r.repr === "safe" && t.repr === "safe")
        return compareNumbers(r.values[i] ?? 0, t.values[j] ?? 0);
      const p = int64Of(x, i);
      const q = int64Of(y as typeof x, j);
      return p < q ? -1 : p > q ? 1 : 0;
    }
    case "fixed16":
      return compareRanges(
        x.bytes,
        i * 16,
        i * 16 + 16,
        (y as typeof x).bytes,
        j * 16,
        j * 16 + 16,
      );
    case "interval": {
      const span = (d: typeof x, s: number) =>
        (BigInt(d.months[s] ?? 0) * 30n + BigInt(d.days[s] ?? 0)) * 86_400_000_000n +
        (d.micros.repr === "safe"
          ? BigInt(d.micros.values[s] ?? 0)
          : BigInt.asIntN(64, d.micros.values[s] ?? 0n));
      const p = span(x, i);
      const q = span(y as typeof x, j);
      return p < q ? -1 : p > q ? 1 : 0;
    }
    case "decimal": {
      const z = y as typeof x;
      if (scaleAt(x, i) === scaleAt(z, j) && specialAt(x, i) === 0 && specialAt(z, j) === 0) {
        const p = smallCoefficient(x, i);
        const q = smallCoefficient(z, j);
        if (p === p && q === q) return p < q ? -1 : p > q ? 1 : 0;
      }
      const key = (d: typeof x, s: number) => {
        const special = d.specials?.[s] ?? 0;
        if (special !== 0) {
          return {
            coefficient: 0n,
            scale: 0,
            special:
              special === 1
                ? ("NaN" as const)
                : special === 2
                  ? ("Infinity" as const)
                  : ("-Infinity" as const),
          };
        }
        const c = d.coefficients;
        const coefficient =
          c.repr === "safe"
            ? BigInt(c.values[s] ?? 0)
            : c.repr === "int64"
              ? BigInt.asIntN(64, c.values[s] ?? 0n)
              : c.repr === "int128"
                ? int128At(c.limbs, s)
                : (c.values[s] ?? 0n);
        return { coefficient, scale: d.scale ?? d.scales?.[s] ?? 0 };
      };
      return compareDecimals(key(x, i), key(y as typeof x, j));
    }
    case "varlen": {
      const yd = y as typeof x;
      const as = x.offsets[i] ?? 0;
      const ae = x.offsets[i + 1] ?? 0;
      const bs = yd.offsets[j] ?? 0;
      const be = yd.offsets[j + 1] ?? 0;
      if (type.kind === "enum") {
        const p = enumRank(type, x.bytes, as, ae);
        const q = enumRank(type, yd.bytes, bs, be);
        return p - q;
      }
      if (type.kind === "json" || type.kind === "array") {
        const by = structuralOrder(type);
        if (by === null) throw new TypeError(`${type.kind} values have no order`);
        return by.order(slotSpan(a, i), slotSpan(b, j));
      }
      // Decoded operands come from the caller's charged cache (decoded once per row).
      if (type.kind === "text" && !isByteCollation(collation)) {
        if (p === undefined || q === undefined || p === null || q === null)
          throw new RangeError("ICU keys compare decoded operands");
        const order = collatorFor(collation ?? "").compare(p, q);
        if (order !== 0) return order < 0 ? -1 : 1;
      }
      return compareRanges(x.bytes, as, ae, yd.bytes, bs, be);
    }
  }
}

/**
 * Compare mode: the order of row `i` of `left` and row `j` of `right` (column vectors of one
 * schema) under the sort columns, with NULLS FIRST/LAST and DESC. Decoded keys (ICU text) read their operands at rows `oi` / `oj` of `leftOperands` / `rightOperands`.
 */
export function compareRows(
  types: readonly PhysicalType[],
  keys: readonly SortColumn[],
  left: readonly Vector[],
  i: number,
  right: readonly Vector[],
  j: number,
  leftOperands: Operands | null = null,
  rightOperands: Operands | null = null,
  oi = i,
  oj = j,
): number {
  for (let k = 0; k < keys.length; k++) {
    const key = keys[k];
    if (key === undefined) continue;
    const type = types[key.column];
    const a = left[key.column];
    const b = right[key.column];
    if (type === undefined || a === undefined || b === undefined) continue;
    const [fa, sa] = resolveRow(a, i);
    const [fb, sb] = resolveRow(b, j);
    if (sa < 0 || sb < 0) {
      if (sa < 0 && sb < 0) continue;
      // A null sorts first or last whatever the direction.
      return sa < 0 === (key.nulls === "first") ? -1 : 1;
    }
    const order = compareValues(
      type,
      fa,
      sa,
      fb,
      sb,
      key.collation,
      leftOperands?.values[k]?.[oi],
      rightOperands?.values[k]?.[oj],
    );
    if (order !== 0) return key.direction === "desc" ? -order : order;
  }
  return 0;
}

// --- direct fixed-width keys -------------------------------------------------------------

/** Payload bytes of a fixed-width key type in direct mode, or 0 when it has none. */
function directBytes(type: PhysicalType): number {
  switch (type.kind) {
    case "bool":
      return 1;
    case "int32":
    case "date":
      return 4;
    case "int64":
    case "time":
    case "timestamp":
    case "float64":
    case "float32":
      return 8;
    default:
      return 0;
  }
}

/**
 * Bytes of the direct key of `keys` (a header and the payload per key), or null when a key is
 * not fixed-width or the key passes the prefix words. Direct keys order exactly as the frozen
 * sort-key bytes do (the same header and payload rules, keys/key-encoding.ts), except that a
 * null keeps its zeroed payload slot so every key has one width: equal headers then compare
 * equal payloads, so the order is unchanged.
 */
export function directWidth(
  types: readonly PhysicalType[],
  keys: readonly SortColumn[],
): number | null {
  let width = 0;
  for (const key of keys) {
    const type = types[key.column];
    if (type === undefined || !isByteCollation(key.collation)) return null;
    const bytes = directBytes(type);
    if (bytes === 0) return null;
    width += 1 + bytes;
  }
  return width <= 4 * PREFIX_WORDS ? width : null;
}

// Module scratch, sync-only: written and read inside one synchronous `encode` call.
const f64 = new Float64Array(1);
const f64Words = new Uint32Array(f64.buffer);

/**
 * Encodes fixed-width keys straight into the prefix words (no byte keys): the direct mode of
 * key mode. Row k of a call is `prefixes[w][k]`.
 *
 * The constructor charges for `capacity` rows a call, the most a caller passes. The buffers are
 * allocated inside that charge by `encode`, for the largest call so far: a top-N over a selective
 * scan encodes a handful of rows a batch, and never pays to zero the whole capacity. `prefixes`
 * and `prefixVectors` therefore describe the latest call only; read them after `encode`.
 */
export class DirectKeyEncoder {
  readonly prefixes: Int32Array[] = [];
  readonly prefixVectors: FlatVector[] = [];
  #bytes = new Uint8Array(0);
  constructor(
    readonly types: readonly PhysicalType[],
    readonly sortColumns: readonly SortColumn[],
    charge: ByteCharge,
    readonly capacity = 2048,
  ) {
    if (!charge.allocate(capacity * (PREFIX_WORDS * 4 + 4 * PREFIX_WORDS)))
      throw new RangeError("A sort key encoder must be admitted");
    this.#resize(0);
  }

  #resize(rows: number): void {
    this.#bytes = new Uint8Array(rows * 4 * PREFIX_WORDS);
    for (let w = 0; w < PREFIX_WORDS; w++) {
      const values = new Int32Array(rows);
      this.prefixes[w] = values;
      this.prefixVectors[w] = {
        form: "flat",
        type: { kind: "int32", bits: 32 },
        length: 0,
        validity: null,
        data: { layout: "i32", values },
      };
    }
  }

  get tail(): Vector[] {
    return [...this.prefixVectors];
  }

  encode(columns: readonly Vector[], ids: Uint16Array | null, from: number, count: number): void {
    const stride = 4 * PREFIX_WORDS;
    const held = this.#bytes.length / stride;
    if (count > held && held < this.capacity) {
      let rows = 64;
      while (rows < count) rows *= 2;
      this.#resize(Math.min(rows, this.capacity));
    }
    const out = this.#bytes;
    out.fill(0, 0, count * stride);
    let at = 0;
    for (const key of this.sortColumns) {
      const vector = columnAt(columns, key.column);
      const type = this.types[key.column];
      if (type === undefined) throw new RangeError("Sort key column out of range");
      const width = directBytes(type);
      const desc = key.direction === "desc";
      const nullHeader = key.nulls === "first" ? 0x00 : 0x02;
      for (let k = 0; k < count; k++) {
        const row = ids === null ? from + k : (ids[from + k] ?? 0);
        const [flat, slot] = resolveRow(vector, row);
        const base = k * stride + at;
        if (slot < 0) {
          out[base] = nullHeader;
          continue;
        }
        out[base] = 0x01;
        const data = flat.data;
        let hi = 0;
        let lo: number;
        switch (data.layout) {
          case "bool":
            lo = data.values[slot] === 1 ? 1 : 0;
            break;
          case "i32":
            lo = ((data.values[slot] ?? 0) ^ 0x8000_0000) >>> 0;
            break;
          case "int64": {
            const values = data.values;
            if (values.repr === "safe") {
              const value = values.values[slot] ?? 0;
              const high = Math.floor(value / 4_294_967_296);
              hi = ((high >>> 0) ^ 0x8000_0000) >>> 0;
              lo = (value - high * 4_294_967_296) >>> 0;
            } else {
              const words = wordsOf(values.values);
              hi = ((words[slot * 2 + 1] ?? 0) ^ 0x8000_0000) >>> 0;
              lo = (words[slot * 2] ?? 0) >>> 0;
            }
            break;
          }
          case "f64":
          case "f32": {
            const value = data.values[slot] ?? 0;
            f64[0] = value !== value ? Number.NaN : value === 0 ? 0 : value;
            hi = f64Words[1] ?? 0;
            lo = f64Words[0] ?? 0;
            if (hi >= 0x8000_0000) {
              hi = ~hi >>> 0;
              lo = ~lo >>> 0;
            } else hi = (hi | 0x8000_0000) >>> 0;
            break;
          }
          default:
            throw new TypeError(`No direct key for ${data.layout}`);
        }
        // Big-endian payload after the header, inverted for DESC.
        const flip = desc ? 0xff : 0;
        if (width === 8) {
          for (let b = 0; b < 4; b++) out[base + 1 + b] = ((hi >>> (24 - 8 * b)) & 0xff) ^ flip;
          for (let b = 0; b < 4; b++) out[base + 5 + b] = ((lo >>> (24 - 8 * b)) & 0xff) ^ flip;
        } else if (width === 4) {
          for (let b = 0; b < 4; b++) out[base + 1 + b] = ((lo >>> (24 - 8 * b)) & 0xff) ^ flip;
        } else out[base + 1] = lo ^ flip;
      }
      at += 1 + width;
    }
    for (let w = 0; w < PREFIX_WORDS; w++) {
      const prefix = this.prefixes[w];
      if (prefix === undefined) continue;
      for (let k = 0; k < count; k++) {
        const b = k * stride + w * 4;
        prefix[k] =
          ((out[b] ?? 0) << 24) |
          ((out[b + 1] ?? 0) << 16) |
          ((out[b + 2] ?? 0) << 8) |
          (out[b + 3] ?? 0);
      }
    }
    for (const vector of this.prefixVectors) vector.length = count;
  }

  close(charge: ByteCharge): void {
    charge.free(this.capacity * (PREFIX_WORDS * 4 + 4 * PREFIX_WORDS));
  }
}

/** Read-only view of a Top-N sorter's leading-key threshold shared with its input TableScan.
 * TableScan never mutates the gate (only SortOperator updates it), so heap observations stay exact.
 */
export interface TopNScanGate {
  readonly ready: boolean;
  readonly direction: "asc" | "desc";
  readonly nulls: "first" | "last";
  filter(vector: Vector, ids: Uint16Array | null, count: number, out: Uint16Array): number;
  mayMatchStats(
    rowCount: number,
    nullCount: number,
    min: StatValue | null,
    max: StatValue | null,
  ): boolean;
}

/** Conservative first-key Top-N gate. Ties always reach the full key comparator.
 * The owner reserves BYTES for this fixed scalar snapshot; no input buffers are retained.
 */
export class FirstKeyThreshold implements TopNScanGate {
  static readonly BYTES = 128;
  static readonly MAX_HEAP_KEEP = 1024;
  static readonly HEAP_BYTES = FirstKeyThreshold.MAX_HEAP_KEEP * 8;
  ready = false;
  #null = false;
  #integer = false;
  #safeInt = false;
  #value = 0;
  #hi = 0;
  #lo = 0;
  readonly #heap: Float64Array | null;
  readonly #heapKeep: number;
  #heapSize = 0;
  #nullBestCount = 0;
  #nanBestCount = 0;
  #heapDisabled: boolean;

  constructor(
    readonly key: SortColumn,
    heapKeep = 0,
  ) {
    const keep = heapKeep > 0 && heapKeep <= FirstKeyThreshold.MAX_HEAP_KEEP ? heapKeep : 0;
    this.#heapKeep = keep;
    this.#heap = keep > 0 ? new Float64Array(keep) : null;
    this.#heapDisabled = keep === 0;
  }

  get direction(): "asc" | "desc" {
    return this.key.direction;
  }

  get nulls(): "first" | "last" {
    return this.key.nulls;
  }

  mayMatchStats(
    rowCount: number,
    nullCount: number,
    min: StatValue | null,
    max: StatValue | null,
  ): boolean {
    if (!this.ready) return true;
    if (rowCount <= 0) return false;
    const nullsFirst = this.key.nulls === "first";
    if (nullCount > 0) {
      if (this.#null || nullsFirst) return true;
      if (nullCount >= rowCount) return false;
    }
    if (this.#null) return !nullsFirst;
    if (min === null || max === null) return true;
    const desc = this.key.direction === "desc";
    if (this.#integer) {
      const lo =
        typeof min === "bigint"
          ? min
          : typeof min === "number" && Number.isInteger(min)
            ? BigInt(min)
            : null;
      const hi =
        typeof max === "bigint"
          ? max
          : typeof max === "number" && Number.isInteger(max)
            ? BigInt(max)
            : null;
      if (lo === null || hi === null) return true;
      const bound = (BigInt(this.#hi) << 32n) | BigInt(this.#lo >>> 0);
      return desc ? hi >= bound : lo <= bound;
    }
    const lo = typeof min === "number" ? min : typeof min === "boolean" ? (min ? 1 : 0) : null;
    const hi = typeof max === "number" ? max : typeof max === "boolean" ? (max ? 1 : 0) : null;
    if (lo === null || hi === null) return true;
    const bound = this.#value;
    if (bound !== bound) return !desc || hi !== hi;
    if (desc) return hi !== hi || hi >= bound;
    return lo === lo && lo <= bound;
  }

  /**
   * Updates an exact binary heap of the best `keep` values of key 0 seen across batches, establishing
   * or tightening the conservative first-key threshold before encoding or copying any batch rows.
   * Ties always pass `filter()`; unsupported vector forms disable the heap without losing soundness.
   */
  observeBatch(vector: Vector, ids: Uint16Array | null, count: number): void {
    const heap = this.#heap;
    if (this.#heapDisabled || heap === null || count === 0) return;
    const flat =
      vector.form === "flat"
        ? vector
        : vector.form === "dictionary"
          ? vector.dictionary
          : vector.value;
    const data = flat.data;
    let values: ArrayLike<number>;
    let isInt64 = false;
    let mayHaveNaN = false;
    if (data.layout === "f64" || data.layout === "f32") {
      values = data.values;
      mayHaveNaN = true;
    } else if (data.layout === "i32" || data.layout === "bool") {
      values = data.values;
    } else if (data.layout === "int64" && data.values.repr === "safe") {
      values = data.values.values;
      isInt64 = true;
    } else {
      this.#heapDisabled = true;
      return;
    }
    const desc = this.key.direction === "desc";
    const nullsFirst = this.key.nulls === "first";
    const keep = this.#heapKeep;
    let size = this.#heapSize;
    let nullBest = this.#nullBestCount;
    let nanBest = this.#nanBestCount;
    let need = Math.max(0, keep - nullBest - nanBest);

    const popWorst = (): void => {
      size--;
      if (size > 0) {
        const last = heap[size] ?? 0;
        let i = 0;
        const half = size >>> 1;
        if (desc) {
          while (i < half) {
            let child = (i << 1) + 1;
            const right = child + 1;
            if (right < size && (heap[right] ?? 0) < (heap[child] ?? 0)) child = right;
            const childVal = heap[child] ?? 0;
            if (last <= childVal) break;
            heap[i] = childVal;
            i = child;
          }
        } else {
          while (i < half) {
            let child = (i << 1) + 1;
            const right = child + 1;
            if (right < size && (heap[right] ?? 0) > (heap[child] ?? 0)) child = right;
            const childVal = heap[child] ?? 0;
            if (last >= childVal) break;
            heap[i] = childVal;
            i = child;
          }
        }
        heap[i] = last;
      }
    };

    const pushVal = (v: number): void => {
      if (size < need) {
        let i = size++;
        if (desc) {
          while (i > 0) {
            const p = (i - 1) >>> 1;
            const pv = heap[p] ?? 0;
            if (pv <= v) break;
            heap[i] = pv;
            i = p;
          }
        } else {
          while (i > 0) {
            const p = (i - 1) >>> 1;
            const pv = heap[p] ?? 0;
            if (pv >= v) break;
            heap[i] = pv;
            i = p;
          }
        }
        heap[i] = v;
        return;
      }
      if (need === 0) return;
      const root = heap[0] ?? 0;
      if (desc ? v <= root : v >= root) return;
      let i = 0;
      const half = size >>> 1;
      if (desc) {
        while (i < half) {
          let child = (i << 1) + 1;
          const right = child + 1;
          if (right < size && (heap[right] ?? 0) < (heap[child] ?? 0)) child = right;
          const childVal = heap[child] ?? 0;
          if (v <= childVal) break;
          heap[i] = childVal;
          i = child;
        }
      } else {
        while (i < half) {
          let child = (i << 1) + 1;
          const right = child + 1;
          if (right < size && (heap[right] ?? 0) > (heap[child] ?? 0)) child = right;
          const childVal = heap[child] ?? 0;
          if (v >= childVal) break;
          heap[i] = childVal;
          i = child;
        }
      }
      heap[i] = v;
    };

    if (vector.form === "constant") {
      const isNull = flat.validity !== null && ((flat.validity[0] ?? 0) & 1) === 0;
      if (isNull) {
        if (nullsFirst) {
          nullBest += count;
          need = Math.max(0, keep - nullBest - nanBest);
          while (size > need) popWorst();
        }
      } else {
        const v = values[0] ?? 0;
        if (mayHaveNaN && v !== v) {
          if (desc) {
            nanBest += count;
            need = Math.max(0, keep - nullBest - nanBest);
            while (size > need) popWorst();
          }
        } else {
          const times = Math.min(count, need);
          for (let i = 0; i < times; i++) {
            if (size >= need && (desc ? v <= (heap[0] ?? 0) : v >= (heap[0] ?? 0))) break;
            pushVal(v);
          }
        }
      }
    } else if (vector.form === "dictionary") {
      const codes = vector.codes;
      const validity = vector.validity;
      const dictValidity = flat.validity;
      if (validity === null && dictValidity === null && !mayHaveNaN) {
        for (let i = 0; i < count; i++) {
          const row = ids === null ? i : (ids[i] ?? 0);
          const v = values[codes[row] ?? 0] ?? 0;
          if (size >= need && need > 0 && (desc ? v <= (heap[0] ?? 0) : v >= (heap[0] ?? 0)))
            continue;
          pushVal(v);
        }
      } else {
        for (let i = 0; i < count; i++) {
          const row = ids === null ? i : (ids[i] ?? 0);
          if (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) {
            if (nullsFirst) {
              nullBest++;
              if (need > 0) {
                need--;
                if (size > need) popWorst();
              }
            }
            continue;
          }
          const code = codes[row] ?? 0;
          if (
            dictValidity !== null &&
            (((dictValidity[code >>> 5] ?? 0) >>> (code & 31)) & 1) === 0
          ) {
            if (nullsFirst) {
              nullBest++;
              if (need > 0) {
                need--;
                if (size > need) popWorst();
              }
            }
            continue;
          }
          const v = values[code] ?? 0;
          if (mayHaveNaN && v !== v) {
            if (desc) {
              nanBest++;
              if (need > 0) {
                need--;
                if (size > need) popWorst();
              }
            }
            continue;
          }
          if (size >= need && need > 0 && (desc ? v <= (heap[0] ?? 0) : v >= (heap[0] ?? 0)))
            continue;
          pushVal(v);
        }
      }
    } else {
      const validity = vector.validity;
      if (validity === null && !mayHaveNaN) {
        for (let i = 0; i < count; i++) {
          const row = ids === null ? i : (ids[i] ?? 0);
          const v = values[row] ?? 0;
          if (size >= need && need > 0 && (desc ? v <= (heap[0] ?? 0) : v >= (heap[0] ?? 0)))
            continue;
          pushVal(v);
        }
      } else if (validity === null) {
        for (let i = 0; i < count; i++) {
          const row = ids === null ? i : (ids[i] ?? 0);
          const v = values[row] ?? 0;
          if (v !== v) {
            if (desc) {
              nanBest++;
              if (need > 0) {
                need--;
                if (size > need) popWorst();
              }
            }
            continue;
          }
          if (size >= need && need > 0 && (desc ? v <= (heap[0] ?? 0) : v >= (heap[0] ?? 0)))
            continue;
          pushVal(v);
        }
      } else {
        for (let i = 0; i < count; i++) {
          const row = ids === null ? i : (ids[i] ?? 0);
          if ((((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) {
            if (nullsFirst) {
              nullBest++;
              if (need > 0) {
                need--;
                if (size > need) popWorst();
              }
            }
            continue;
          }
          const v = values[row] ?? 0;
          if (mayHaveNaN && v !== v) {
            if (desc) {
              nanBest++;
              if (need > 0) {
                need--;
                if (size > need) popWorst();
              }
            }
            continue;
          }
          if (size >= need && need > 0 && (desc ? v <= (heap[0] ?? 0) : v >= (heap[0] ?? 0)))
            continue;
          pushVal(v);
        }
      }
    }

    this.#heapSize = size;
    this.#nullBestCount = nullBest;
    this.#nanBestCount = nanBest;
    if (nullBest >= keep) {
      this.#null = true;
      this.#integer = isInt64;
      this.#safeInt = isInt64;
      this.ready = true;
      this.#heapDisabled = true;
      return;
    }
    if (nullBest + nanBest >= keep) {
      this.#null = false;
      this.#integer = false;
      this.#safeInt = false;
      this.#value = NaN;
      this.ready = true;
      this.#heapDisabled = true;
      return;
    }
    if (nullBest + nanBest + size >= keep) {
      const bound = heap[0] ?? 0;
      this.#null = false;
      this.#integer = isInt64;
      this.#safeInt = isInt64;
      this.#value = bound;
      if (isInt64) {
        this.#hi = Math.floor(bound / 4294967296) | 0;
        this.#lo = (bound - this.#hi * 4294967296) >>> 0;
      }
      this.ready = true;
    }
  }

  capture(vector: FlatVector, row: number): void {
    this.#null = !bit(vector.validity, row);
    const data = vector.data;
    this.#integer = data.layout === "int64";
    this.#safeInt = false;
    if (data.layout === "int64") {
      if (data.values.repr === "safe") {
        const value = data.values.values[row] ?? 0;
        this.#value = value;
        this.#safeInt = true;
        this.#hi = Math.floor(value / 4294967296) | 0;
        this.#lo = (value - this.#hi * 4294967296) >>> 0;
      } else {
        const words = wordsOf(data.values.values);
        this.#hi = (words[row * 2 + 1] ?? 0) | 0;
        this.#lo = (words[row * 2] ?? 0) >>> 0;
      }
    } else if (
      data.layout === "f64" ||
      data.layout === "f32" ||
      data.layout === "i32" ||
      data.layout === "bool"
    ) {
      this.#value = data.values[row] ?? 0;
    } else {
      this.ready = false;
      return;
    }
    this.ready = true;
  }

  filter(vector: Vector, ids: Uint16Array | null, count: number, out: Uint16Array): number {
    if (!this.ready) return count;
    const desc = this.key.direction === "desc";
    const nullsFirst = this.key.nulls === "first";
    let n = 0;
    if (vector.form === "constant") {
      if (!this.accepts(vector, 0)) return 0;
      if (ids === null) {
        for (let i = 0; i < count; i++) out[i] = i;
      } else {
        for (let i = 0; i < count; i++) out[i] = ids[i] ?? 0;
      }
      return count;
    }
    if (this.#null && !nullsFirst) {
      if (ids === null) {
        for (let i = 0; i < count; i++) out[i] = i;
      } else {
        for (let i = 0; i < count; i++) out[i] = ids[i] ?? 0;
      }
      return count;
    }
    if (vector.form === "dictionary" && !this.#null) {
      const dict = vector.dictionary;
      const data = dict.data;
      const codes = vector.codes;
      const validity = vector.validity;
      const dictValidity = dict.validity;
      if (
        !this.#integer &&
        (data.layout === "f64" ||
          data.layout === "f32" ||
          data.layout === "i32" ||
          data.layout === "bool")
      ) {
        const values = data.values;
        const bound = this.#value;
        const nanBound = bound !== bound;
        if (validity === null && dictValidity === null) {
          for (let i = 0; i < count; i++) {
            const row = ids === null ? i : (ids[i] ?? 0);
            const value = values[codes[row] ?? 0] ?? 0;
            if (
              nanBound
                ? !desc || value !== value
                : desc
                  ? value >= bound || value !== value
                  : value <= bound
            )
              out[n++] = row;
          }
        } else {
          for (let i = 0; i < count; i++) {
            const row = ids === null ? i : (ids[i] ?? 0);
            if (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) {
              if (nullsFirst) out[n++] = row;
              continue;
            }
            const code = codes[row] ?? 0;
            if (
              dictValidity !== null &&
              (((dictValidity[code >>> 5] ?? 0) >>> (code & 31)) & 1) === 0
            ) {
              if (nullsFirst) out[n++] = row;
              continue;
            }
            const value = values[code] ?? 0;
            if (
              nanBound
                ? !desc || value !== value
                : desc
                  ? value >= bound || value !== value
                  : value <= bound
            )
              out[n++] = row;
          }
        }
        return n;
      }
      if (
        this.#integer &&
        this.#safeInt &&
        data.layout === "int64" &&
        data.values.repr === "safe"
      ) {
        const values = data.values.values;
        const bound = this.#value;
        if (validity === null && dictValidity === null) {
          if (desc) {
            for (let i = 0; i < count; i++) {
              const row = ids === null ? i : (ids[i] ?? 0);
              if ((values[codes[row] ?? 0] ?? 0) >= bound) out[n++] = row;
            }
          } else {
            for (let i = 0; i < count; i++) {
              const row = ids === null ? i : (ids[i] ?? 0);
              if ((values[codes[row] ?? 0] ?? 0) <= bound) out[n++] = row;
            }
          }
        } else {
          for (let i = 0; i < count; i++) {
            const row = ids === null ? i : (ids[i] ?? 0);
            if (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) {
              if (nullsFirst) out[n++] = row;
              continue;
            }
            const code = codes[row] ?? 0;
            if (
              dictValidity !== null &&
              (((dictValidity[code >>> 5] ?? 0) >>> (code & 31)) & 1) === 0
            ) {
              if (nullsFirst) out[n++] = row;
              continue;
            }
            const value = values[code] ?? 0;
            if (desc ? value >= bound : value <= bound) out[n++] = row;
          }
        }
        return n;
      }
    }
    const plain = vector.form === "flat" ? vector : null;
    if (plain !== null && !this.#null) {
      const data = plain.data;
      if (
        !this.#integer &&
        (data.layout === "f64" ||
          data.layout === "f32" ||
          data.layout === "i32" ||
          data.layout === "bool")
      ) {
        const values = data.values;
        const validity = plain.validity;
        const bound = this.#value;
        const nanBound = bound !== bound;
        if (validity === null) {
          for (let i = 0; i < count; i++) {
            const row = ids === null ? i : (ids[i] ?? 0);
            const value = values[row] ?? 0;
            if (
              nanBound
                ? !desc || value !== value
                : desc
                  ? value >= bound || value !== value
                  : value <= bound
            )
              out[n++] = row;
          }
        } else {
          for (let i = 0; i < count; i++) {
            const row = ids === null ? i : (ids[i] ?? 0);
            if ((((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) {
              if (nullsFirst) out[n++] = row;
              continue;
            }
            const value = values[row] ?? 0;
            if (
              nanBound
                ? !desc || value !== value
                : desc
                  ? value >= bound || value !== value
                  : value <= bound
            )
              out[n++] = row;
          }
        }
        return n;
      }
      if (
        this.#integer &&
        this.#safeInt &&
        data.layout === "int64" &&
        data.values.repr === "safe"
      ) {
        const values = data.values.values;
        const validity = plain.validity;
        const bound = this.#value;
        if (validity === null) {
          if (desc) {
            for (let i = 0; i < count; i++) {
              const row = ids === null ? i : (ids[i] ?? 0);
              if ((values[row] ?? 0) >= bound) out[n++] = row;
            }
          } else {
            for (let i = 0; i < count; i++) {
              const row = ids === null ? i : (ids[i] ?? 0);
              if ((values[row] ?? 0) <= bound) out[n++] = row;
            }
          }
        } else {
          for (let i = 0; i < count; i++) {
            const row = ids === null ? i : (ids[i] ?? 0);
            if ((((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) {
              if (nullsFirst) out[n++] = row;
              continue;
            }
            const value = values[row] ?? 0;
            if (desc ? value >= bound : value <= bound) out[n++] = row;
          }
        }
        return n;
      }
    }
    for (let i = 0; i < count; i++) {
      const row = ids === null ? i : (ids[i] ?? 0);
      if (this.accepts(vector, row)) out[n++] = row;
    }
    return n;
  }

  /**
   * Filters rows against per-group numeric first-key thresholds using pre-resolved group ids
   * (`codeToGroup[code]`, `-1` for unseen partitions). Hoists vector layout outside the row loop.
   */
  static filterDictionaryGrouped(
    gates: ReadonlyArray<FirstKeyThreshold | undefined>,
    codeToGroup: Int32Array,
    nullGroup: number,
    partCodes: Int32Array,
    partValidity: Uint32Array | null,
    keyVector: Vector,
    ids: Uint16Array | null,
    count: number,
    out: Uint16Array,
  ): number {
    let n = 0;
    const plain = keyVector.form === "flat" ? keyVector : null;
    const data = plain?.data;
    if (
      plain !== null &&
      data !== undefined &&
      (data.layout === "f64" ||
        data.layout === "f32" ||
        data.layout === "i32" ||
        data.layout === "bool")
    ) {
      const values = data.values;
      const validity = plain.validity;
      for (let i = 0; i < count; i++) {
        const row = ids === null ? i : (ids[i] ?? 0);
        const validPart =
          partValidity === null || (((partValidity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0;
        const g = validPart ? (codeToGroup[partCodes[row] ?? 0] ?? -1) : nullGroup;
        if (g < 0) {
          out[n++] = row;
          continue;
        }
        const gate = gates[g];
        if (!gate?.ready) {
          out[n++] = row;
          continue;
        }
        if (gate.#integer) {
          if (gate.accepts(keyVector, row)) out[n++] = row;
          continue;
        }
        const isNull = validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0;
        if (isNull || gate.#null) {
          if (isNull === gate.#null || isNull === (gate.key.nulls === "first")) out[n++] = row;
          continue;
        }
        const value = values[row] ?? 0;
        const bound = gate.#value;
        const desc = gate.key.direction === "desc";
        if (
          bound !== bound
            ? !desc || value !== value
            : desc
              ? value >= bound || value !== value
              : value <= bound
        )
          out[n++] = row;
      }
      return n;
    }
    for (let i = 0; i < count; i++) {
      const row = ids === null ? i : (ids[i] ?? 0);
      const validPart =
        partValidity === null || (((partValidity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0;
      const g = validPart ? (codeToGroup[partCodes[row] ?? 0] ?? -1) : nullGroup;
      if (g < 0 || gates[g]?.accepts(keyVector, row) !== false) out[n++] = row;
    }
    return n;
  }

  /** Raw first-key gate for a partition's threshold; ties always reach the full key. */
  accepts(vector: Vector, row: number): boolean {
    if (!this.ready) return true;
    const desc = this.key.direction === "desc";
    const nullsFirst = this.key.nulls === "first";
    let flat: FlatVector;
    let slot: number;
    if (vector.form === "flat") {
      flat = vector;
      slot = bit(vector.validity, row) ? row : -1;
    } else {
      [flat, slot] = resolveRow(vector, row);
      if (slot >= 0 && !bit(flat.validity, slot)) slot = -1;
    }
    let order = 0;
    if (slot < 0 || this.#null) {
      if (slot < 0 !== this.#null) order = slot < 0 === nullsFirst ? -1 : 1;
    } else {
      const data = flat.data;
      if (this.#integer && data.layout === "int64") {
        let hi: number;
        let lo: number;
        if (data.values.repr === "safe") {
          const value = data.values.values[slot] ?? 0;
          hi = Math.floor(value / 4294967296) | 0;
          lo = (value - hi * 4294967296) >>> 0;
        } else {
          const words = wordsOf(data.values.values);
          hi = (words[slot * 2 + 1] ?? 0) | 0;
          lo = (words[slot * 2] ?? 0) >>> 0;
        }
        order = hi < this.#hi ? -1 : hi > this.#hi ? 1 : lo < this.#lo ? -1 : lo > this.#lo ? 1 : 0;
      } else if (
        !this.#integer &&
        (data.layout === "f64" ||
          data.layout === "f32" ||
          data.layout === "i32" ||
          data.layout === "bool")
      ) {
        const value = data.values[slot] ?? 0;
        const bound = this.#value;
        order =
          value < bound
            ? -1
            : value > bound
              ? 1
              : value === bound
                ? 0
                : value !== value
                  ? bound !== bound
                    ? 0
                    : 1
                  : -1;
      }
      // Unsupported representations conservatively tie; they go to the full comparator.
      if (desc) order = -order;
    }
    return order <= 0;
  }
}

// --- MSD radix over (prefix words, row id) tuples -----------------------------------------

/** Tuple stride: the prefix words then the row id. */
export const TUPLE_WORDS = PREFIX_WORDS + 1;
/** Compact 4-word tuple stride for columnar text sort: 3 prefix words (12 bytes) + row id. */
const TEXT_PREFIX_WORDS = 3;
const TEXT_TUPLE_WORDS = TEXT_PREFIX_WORDS + 1;

/**
 * An MSD/LSD sort's histogram and bucket starts (65,537 words each), owned and charged by the
 * operator (a sort job pauses between slices). Arrays are allocated lazily on first use — and
 * 8-bit MSD passes (all sorts below 65,536 rows) use 257-word scratch instead of 65,537 words.
 */
export class RadixScratch {
  static readonly BYTES = 2 * 65_537 * 4 + 4 * PREFIX_WORDS;
  #counts: Int32Array | null = null;
  #starts: Int32Array | null = null;
  #smallCounts: Int32Array | null = null;
  #smallStarts: Int32Array | null = null;
  /** Per prefix word, the bits in which some tuple of a range differs from its first. */
  readonly diffs = new Uint32Array(PREFIX_WORDS);
  get counts(): Int32Array {
    return (this.#counts ??= new Int32Array(65_537));
  }
  get starts(): Int32Array {
    return (this.#starts ??= new Int32Array(65_537));
  }
  countsFor(buckets: number): Int32Array {
    return buckets <= 256 ? (this.#smallCounts ??= new Int32Array(257)) : this.counts;
  }
  startsFor(buckets: number): Int32Array {
    return buckets <= 256 ? (this.#smallStarts ??= new Int32Array(257)) : this.starts;
  }
}

/** Synchronous bounded MSD kernels: called from the sliced generator so V8 compiles tight loops. */
function msdHistogram(
  tuples: Uint32Array,
  stride: number,
  word: number,
  shift: number,
  mask: number,
  from: number,
  to: number,
  counts: Int32Array,
): void {
  for (let i = from; i < to; i++) {
    const digit = ((tuples[i * stride + word] ?? 0) >>> shift) & mask;
    counts[digit + 1] = (counts[digit + 1] ?? 0) + 1;
  }
}

function msdPrefixSum(counts: Int32Array, starts: Int32Array, buckets: number): void {
  let sum = 0;
  starts[0] = 0;
  for (let d = 0; d < buckets; d++) {
    sum += counts[d + 1] ?? 0;
    counts[d + 1] = sum;
    starts[d + 1] = sum;
  }
}

function msdScatter6(
  tuples: Uint32Array,
  scratch: Uint32Array,
  lo: number,
  word: number,
  shift: number,
  mask: number,
  from: number,
  to: number,
  counts: Int32Array,
): void {
  for (let i = from; i < to; i++) {
    const src = i * 6;
    const digit = ((tuples[src + word] ?? 0) >>> shift) & mask;
    const pos = counts[digit] ?? 0;
    counts[digit] = pos + 1;
    const dst = (lo + pos) * 6;
    scratch[dst] = tuples[src] ?? 0;
    scratch[dst + 1] = tuples[src + 1] ?? 0;
    scratch[dst + 2] = tuples[src + 2] ?? 0;
    scratch[dst + 3] = tuples[src + 3] ?? 0;
    scratch[dst + 4] = tuples[src + 4] ?? 0;
    scratch[dst + 5] = tuples[src + 5] ?? 0;
  }
}

function msdScatter4(
  tuples: Uint32Array,
  scratch: Uint32Array,
  lo: number,
  word: number,
  shift: number,
  mask: number,
  from: number,
  to: number,
  counts: Int32Array,
): void {
  for (let i = from; i < to; i++) {
    const src = i * 4;
    const digit = ((tuples[src + word] ?? 0) >>> shift) & mask;
    const pos = counts[digit] ?? 0;
    counts[digit] = pos + 1;
    const dst = (lo + pos) * 4;
    scratch[dst] = tuples[src] ?? 0;
    scratch[dst + 1] = tuples[src + 1] ?? 0;
    scratch[dst + 2] = tuples[src + 2] ?? 0;
    scratch[dst + 3] = tuples[src + 3] ?? 0;
  }
}

/** Shift-based unrolled insertion sort over 6-word tuples `[w0..w4, id]`. */
function msdLeaf6(tuples: Uint32Array, lo: number, hi: number): void {
  for (let i = lo + 1; i < hi; i++) {
    const base = i * 6;
    const w0 = tuples[base] ?? 0,
      w1 = tuples[base + 1] ?? 0,
      w2 = tuples[base + 2] ?? 0,
      w3 = tuples[base + 3] ?? 0,
      w4 = tuples[base + 4] ?? 0,
      id = tuples[base + 5] ?? 0;
    let j = i;
    while (j > lo) {
      const p = (j - 1) * 6;
      const p0 = tuples[p] ?? 0;
      if (p0 < w0) break;
      if (p0 === w0) {
        const p1 = tuples[p + 1] ?? 0;
        if (p1 < w1) break;
        if (p1 === w1) {
          const p2 = tuples[p + 2] ?? 0;
          if (p2 < w2) break;
          if (p2 === w2) {
            const p3 = tuples[p + 3] ?? 0;
            if (p3 < w3) break;
            if (p3 === w3 && (tuples[p + 4] ?? 0) <= w4) break;
          }
        }
      }
      const d = j * 6;
      tuples[d] = p0;
      tuples[d + 1] = tuples[p + 1] ?? 0;
      tuples[d + 2] = tuples[p + 2] ?? 0;
      tuples[d + 3] = tuples[p + 3] ?? 0;
      tuples[d + 4] = tuples[p + 4] ?? 0;
      tuples[d + 5] = tuples[p + 5] ?? 0;
      j--;
    }
    if (j !== i) {
      const d = j * 6;
      tuples[d] = w0;
      tuples[d + 1] = w1;
      tuples[d + 2] = w2;
      tuples[d + 3] = w3;
      tuples[d + 4] = w4;
      tuples[d + 5] = id;
    }
  }
}

/** Shift-based unrolled insertion sort over 4-word tuples `[w0..w2, id]`. */
function msdLeaf4(tuples: Uint32Array, lo: number, hi: number): void {
  for (let i = lo + 1; i < hi; i++) {
    const base = i * 4;
    const w0 = tuples[base] ?? 0,
      w1 = tuples[base + 1] ?? 0,
      w2 = tuples[base + 2] ?? 0,
      id = tuples[base + 3] ?? 0;
    let j = i;
    while (j > lo) {
      const p = (j - 1) * 4;
      const p0 = tuples[p] ?? 0;
      if (p0 < w0) break;
      if (p0 === w0) {
        const p1 = tuples[p + 1] ?? 0;
        if (p1 < w1) break;
        if (p1 === w1 && (tuples[p + 2] ?? 0) <= w2) break;
      }
      const d = j * 4;
      tuples[d] = p0;
      tuples[d + 1] = tuples[p + 1] ?? 0;
      tuples[d + 2] = tuples[p + 2] ?? 0;
      tuples[d + 3] = tuples[p + 3] ?? 0;
      j--;
    }
    if (j !== i) {
      const d = j * 4;
      tuples[d] = w0;
      tuples[d + 1] = w1;
      tuples[d + 2] = w2;
      tuples[d + 3] = id;
    }
  }
}

function msdDiffChunk(
  tuples: Uint32Array,
  stride: number,
  prefixWords: number,
  w0: number,
  base: number,
  from: number,
  to: number,
  diffs: Uint32Array,
): void {
  for (let i = from; i < to; i++) {
    const at = i * stride;
    for (let w = w0; w < prefixWords; w++)
      diffs[w] = (diffs[w] ?? 0) | ((tuples[at + w] ?? 0) ^ (tuples[base + w] ?? 0));
  }
}

/**
 * Sorts `n` tuples (PREFIX_WORDS words + row id, `TUPLE_WORDS` each) in place: MSD radix on
 * 8-bit digits of the prefix (16-bit for large ranges; a digit every tuple shares is skipped
 * without moving), insertion sort below 48 tuples, then (when `refine` is given) full-key order
 * among equal prefixes. Optional `[wantLo, wantHi)` skips buckets completely outside the output
 * slice (partial radix select). `scratch` holds n tuples; refinement sorts through it too.
 */
export function* msdSort(
  tuples: Uint32Array,
  scratch: Uint32Array,
  n: number,
  refine: ((a: number, b: number) => number) | null,
  slice: Slice,
  radix: RadixScratch,
  stack: Int32Array = new Int32Array(msdStackWords(n)),
  wantLo = 0,
  wantHi = n,
): Generator<void, void, void> {
  if (n <= 1 || wantLo >= wantHi) return;
  const S = TUPLE_WORDS;
  const bytes = 4 * PREFIX_WORDS;
  const step = SLICE_ROWS;
  function* leaf(lo: number, hi: number): Generator<void, void, void> {
    if (hi <= wantLo || lo >= wantHi) return;
    if (hi - lo <= LEAF_ROWS) {
      msdLeaf6(tuples, lo, hi);
    } else if (refine !== null) {
      // Every prefix byte was already consumed (all prefixes in [lo, hi) are equal).
      yield* refineRuns(tuples, scratch, S, PREFIX_WORDS, lo, hi, refine, slice, wantLo, wantHi);
      return;
    } else {
      return;
    }
    if (refine !== null)
      yield* refineRuns(tuples, scratch, S, PREFIX_WORDS, lo, hi, refine, slice, wantLo, wantHi);
  }
  let top = 0;
  const push = (lo: number, hi: number, b: number) => {
    if (hi <= wantLo || lo >= wantHi) return;
    if (top + 3 > stack.length) throw new RangeError("MSD sort stack overflow");
    stack[top++] = lo;
    stack[top++] = hi;
    stack[top++] = b;
  };
  if (n > LEAF_ROWS) push(0, n, 0);
  else yield* leaf(0, n);
  while (top > 0) {
    const b = stack[--top] ?? 0;
    const hi = stack[--top] ?? 0;
    const lo = stack[--top] ?? 0;
    if (b >= bytes) {
      yield* leaf(lo, hi);
      if (slice.due()) yield;
      continue;
    }
    const word = b >>> 2;
    const wide = hi - lo >= 65_536 && (b & 3) !== 3;
    const width = wide ? 2 : 1;
    const shift = 32 - 8 * ((b & 3) + width);
    const mask = wide ? 0xffff : 0xff;
    const buckets = mask + 1;
    const counts = radix.countsFor(buckets);
    const starts = radix.startsFor(buckets);
    counts.fill(0, 0, buckets + 1);
    for (let at = lo; at < hi; at += step) {
      msdHistogram(tuples, S, word, shift, mask, at, Math.min(hi, at + step), counts);
      if (slice.due()) yield;
    }
    const first = ((tuples[lo * S + word] ?? 0) >>> shift) & mask;
    if (counts[first + 1] === hi - lo) {
      push(
        lo,
        hi,
        yield* firstDifference(tuples, S, PREFIX_WORDS, lo, hi, b + width, slice, radix.diffs),
      );
      continue;
    }
    msdPrefixSum(counts, starts, buckets);
    for (let at = lo; at < hi; at += step) {
      msdScatter6(tuples, scratch, lo, word, shift, mask, at, Math.min(hi, at + step), counts);
      if (slice.due()) yield;
    }
    tuples.set(scratch.subarray(lo * S, hi * S), lo * S);
    let leafRows = 0;
    for (let d = 0; d < buckets; d++) {
      const start = lo + (starts[d] ?? 0);
      const end = lo + (starts[d + 1] ?? 0);
      if (end <= wantLo || start >= wantHi) continue;
      if (end - start > LEAF_ROWS) push(start, end, b + width);
      else if (end - start > 1) {
        msdLeaf6(tuples, start, end);
        if (refine !== null)
          yield* refineRuns(
            tuples,
            scratch,
            S,
            PREFIX_WORDS,
            start,
            end,
            refine,
            slice,
            wantLo,
            wantHi,
          );
        leafRows += end - start;
        if (leafRows >= SLICE_ROWS) {
          leafRows = 0;
          if (slice.due()) yield;
        }
      }
    }
    if (slice.due()) yield;
  }
}

/**
 * Compact 4-word MSD radix sort (`[w0, w1, w2, rowId]`, 12-byte prefix) with partial radix select
 * `[wantLo, wantHi)`. Uses non-generator synchronous kernels for histogram, scatter, and leaves.
 */
export function* msdSort4(
  tuples: Uint32Array,
  scratch: Uint32Array,
  n: number,
  refine: ((a: number, b: number) => number) | null,
  slice: Slice,
  radix: RadixScratch,
  stack: Int32Array = new Int32Array(msdStackWords(n)),
  wantLo = 0,
  wantHi = n,
): Generator<void, void, void> {
  if (n <= 1 || wantLo >= wantHi) return;
  const S = TEXT_TUPLE_WORDS;
  const bytes = 4 * TEXT_PREFIX_WORDS;
  const step = SLICE_ROWS;
  let top = 0;
  const push = (lo: number, hi: number, b: number) => {
    if (hi <= wantLo || lo >= wantHi) return;
    if (top + 3 > stack.length) throw new RangeError("MSD sort stack overflow");
    stack[top++] = lo;
    stack[top++] = hi;
    stack[top++] = b;
  };
  if (n > LEAF_ROWS) push(0, n, 0);
  else {
    msdLeaf4(tuples, 0, n);
    if (refine !== null)
      yield* refineRuns(tuples, scratch, S, TEXT_PREFIX_WORDS, 0, n, refine, slice, wantLo, wantHi);
    return;
  }
  while (top > 0) {
    const b = stack[--top] ?? 0;
    const hi = stack[--top] ?? 0;
    const lo = stack[--top] ?? 0;
    if (b >= bytes) {
      if (refine !== null) {
        yield* refineRuns(
          tuples,
          scratch,
          S,
          TEXT_PREFIX_WORDS,
          lo,
          hi,
          refine,
          slice,
          wantLo,
          wantHi,
        );
      }
      if (slice.due()) yield;
      continue;
    }
    const word = b >>> 2;
    const wide = hi - lo >= 65_536 && (b & 3) !== 3;
    const width = wide ? 2 : 1;
    const shift = 32 - 8 * ((b & 3) + width);
    const mask = wide ? 0xffff : 0xff;
    const buckets = mask + 1;
    const counts = radix.countsFor(buckets);
    const starts = radix.startsFor(buckets);
    counts.fill(0, 0, buckets + 1);
    for (let at = lo; at < hi; at += step) {
      msdHistogram(tuples, S, word, shift, mask, at, Math.min(hi, at + step), counts);
      if (slice.due()) yield;
    }
    const first = ((tuples[lo * S + word] ?? 0) >>> shift) & mask;
    if (counts[first + 1] === hi - lo) {
      push(
        lo,
        hi,
        yield* firstDifference(tuples, S, TEXT_PREFIX_WORDS, lo, hi, b + width, slice, radix.diffs),
      );
      continue;
    }
    msdPrefixSum(counts, starts, buckets);
    for (let at = lo; at < hi; at += step) {
      msdScatter4(tuples, scratch, lo, word, shift, mask, at, Math.min(hi, at + step), counts);
      if (slice.due()) yield;
    }
    tuples.set(scratch.subarray(lo * S, hi * S), lo * S);
    let leafRows = 0;
    for (let d = 0; d < buckets; d++) {
      const start = lo + (starts[d] ?? 0);
      const end = lo + (starts[d + 1] ?? 0);
      if (end <= wantLo || start >= wantHi) continue;
      if (end - start > LEAF_ROWS) push(start, end, b + width);
      else if (end - start > 1) {
        msdLeaf4(tuples, start, end);
        if (refine !== null)
          yield* refineRuns(
            tuples,
            scratch,
            S,
            TEXT_PREFIX_WORDS,
            start,
            end,
            refine,
            slice,
            wantLo,
            wantHi,
          );
        leafRows += end - start;
        if (leafRows >= SLICE_ROWS) {
          leafRows = 0;
          if (slice.due()) yield;
        }
      }
    }
    if (slice.due()) yield;
  }
}

/**
 * The first prefix byte at or after `from` in which some tuple of `lo … hi` differs from tuple
 * `lo` (`4 × prefixWords` when none does).
 */
function* firstDifference(
  tuples: Uint32Array,
  stride: number,
  prefixWords: number,
  lo: number,
  hi: number,
  from: number,
  slice: Slice,
  diffs: Uint32Array,
): Generator<void, number, void> {
  const w0 = from >>> 2;
  if (w0 >= prefixWords) return 4 * prefixWords;
  diffs.fill(0, 0, prefixWords);
  const base = lo * stride;
  for (let at = lo + 1; at < hi; at += SLICE_ROWS) {
    msdDiffChunk(tuples, stride, prefixWords, w0, base, at, Math.min(hi, at + SLICE_ROWS), diffs);
    if (slice.due()) yield;
  }
  // Bytes of the first word before `from` are already known to be shared.
  diffs[w0] = (diffs[w0] ?? 0) & (0xffff_ffff >>> (8 * (from & 3)));
  for (let w = w0; w < prefixWords; w++) {
    const diff = diffs[w] ?? 0;
    if (diff !== 0) return 4 * w + (Math.clz32(diff) >>> 3);
  }
  return 4 * prefixWords;
}

/** Ranges of at most this many rows are insertion-sorted at once (never pushed). */
const LEAF_ROWS = 48;

/** Words of an MSD sort's stack for n rows: pending ranges are disjoint, each > LEAF_ROWS. */
export function msdStackWords(n: number): number {
  return 3 * (Math.floor(n / (LEAF_ROWS + 1)) + 2);
}

/**
 * Orders runs of equal prefixes in tuples `lo … hi` by `refine` over their row ids, merging
 * through the scratch tuples of the same range (free here: 2 × ids fit in stride words).
 */
function* refineRuns(
  tuples: Uint32Array,
  scratch: Uint32Array,
  stride: number,
  prefixWords: number,
  lo: number,
  hi: number,
  refine: (a: number, b: number) => number,
  slice: Slice,
  wantLo: number,
  wantHi: number,
): Generator<void, void, void> {
  let start = lo;
  for (let i = lo + 1; i <= hi; i++) {
    if (i < hi) {
      let eq = true;
      const a = start * stride,
        b = i * stride;
      for (let w = 0; w < prefixWords; w++)
        if (tuples[a + w] !== tuples[b + w]) {
          eq = false;
          break;
        }
      if (eq) {
        if (((i - lo) & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
        continue;
      }
    }
    const length = i - start;
    if (length > 1 && i > wantLo && start < wantHi) {
      if (length <= 16) {
        // Tiny tie run: inline insertion sort directly on the row-id slot (zero typed-array view).
        for (let p = start + 1; p < i; p++) {
          const id = tuples[p * stride + prefixWords] ?? 0;
          let q = p - 1;
          for (; q >= start; q--) {
            const cmp = refine(tuples[q * stride + prefixWords] ?? 0, id);
            if (slice.tick()) yield;
            if (cmp <= 0) break;
            tuples[(q + 1) * stride + prefixWords] = tuples[q * stride + prefixWords] ?? 0;
          }
          tuples[(q + 1) * stride + prefixWords] = id;
        }
      } else {
        const base = scratch.byteOffset + start * stride * 4;
        const ids = new Int32Array(scratch.buffer, base, length);
        const temp = new Int32Array(scratch.buffer, base + length * 4, length);
        for (let k = 0; k < length; k++) {
          ids[k] = tuples[(start + k) * stride + prefixWords] ?? 0;
          if ((k & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
        }
        yield* mergeSortJob(ids, temp, refine, slice);
        for (let k = 0; k < length; k++) {
          tuples[(start + k) * stride + prefixWords] = ids[k] ?? 0;
          if ((k & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
        }
      }
    }
    start = i;
  }
}

/** The equality of a type whose equal values can have different bytes, else null. */
const severalForms = (type: PhysicalType): StructuralOrder | null =>
  type.kind === "json" || type.kind === "array" ? structuralOrder(type) : null;

/**
 * Marks `changed[r] = 1` for each row r in 1 … count − 1 of `columns` whose `keys` differ from
 * row r − 1's (`keysEqual`'s equality), else leaves it; `changed[0]` is untouched. Flat
 * fixed-width and varlen keys compare column by column in typed loops; other forms and types
 * go row by row through `keysEqual`. The caller zeroes `changed` first.
 */
export function markChanges(
  types: readonly PhysicalType[],
  keys: readonly SortColumn[],
  columns: readonly Vector[],
  count: number,
  changed: Uint8Array,
): void {
  for (const key of keys) {
    const vector = columns[key.column];
    const type = types[key.column];
    if (vector === undefined || type === undefined) continue;
    const bits = vector.form === "flat" ? vector.validity : null;
    const differs = (r: number): boolean => {
      if (bits === null) return false;
      const a = ((bits[r >>> 5] ?? 0) >>> (r & 31)) & 1;
      const b = ((bits[(r - 1) >>> 5] ?? 0) >>> ((r - 1) & 31)) & 1;
      return a !== b;
    };
    const valid = (r: number): boolean =>
      bits === null || (((bits[r >>> 5] ?? 0) >>> (r & 31)) & 1) === 1;
    const data = vector.form === "flat" ? vector.data : null;
    if (
      data !== null &&
      (data.layout === "i32" ||
        data.layout === "f64" ||
        data.layout === "f32" ||
        data.layout === "bool")
    ) {
      const values = data.values;
      for (let r = 1; r < count; r++) {
        if (changed[r] === 1) continue;
        if (differs(r)) changed[r] = 1;
        else if (valid(r)) {
          const x = values[r] ?? 0;
          const y = values[r - 1] ?? 0;
          // −0 = 0 (===), NaN = NaN.
          if (x !== y && (x === x || y === y)) changed[r] = 1;
        }
      }
      continue;
    }
    if (data !== null && data.layout === "int64") {
      const values = data.values.values;
      for (let r = 1; r < count; r++) {
        if (changed[r] === 1) continue;
        if (differs(r)) changed[r] = 1;
        else if (valid(r) && values[r] !== values[r - 1]) changed[r] = 1;
      }
      continue;
    }
    if (data !== null && data.layout === "varlen") {
      const { bytes, offsets } = data;
      const several = severalForms(type);
      for (let r = 1; r < count; r++) {
        if (changed[r] === 1) continue;
        if (differs(r)) {
          changed[r] = 1;
          continue;
        }
        if (!valid(r)) continue;
        const s = offsets[r] ?? 0;
        const e = offsets[r + 1] ?? 0;
        const ps = offsets[r - 1] ?? 0;
        if (several !== null) {
          if (!several.same({ bytes, start: ps, end: s }, { bytes, start: s, end: e }))
            changed[r] = 1;
          continue;
        }
        if (e - s !== s - ps) {
          changed[r] = 1;
          continue;
        }
        for (let b = 0; b < e - s; b++)
          if (bytes[s + b] !== bytes[ps + b]) {
            changed[r] = 1;
            break;
          }
      }
      continue;
    }
    for (let r = 1; r < count; r++)
      if (changed[r] !== 1 && !keysEqual(types, [key], columns, r - 1, columns, r)) changed[r] = 1;
  }
}

/**
 * Whether row `i` of `left` and row `j` of `right` have equal values under every key (NULL
 * equals NULL): window partitions and peers. Numbers compare as numbers (−0 = 0, NaN = NaN);
 * text and bytes by their bytes (deterministic collations: equal values are equal bytes); JSONB
 * and arrays by `jsonb_eq` and `array_eq`, whose equal values can differ in bytes (`1.0` = `1`);
 * other types by `compareValues`.
 */
export function keysEqual(
  types: readonly PhysicalType[],
  keys: readonly SortColumn[],
  left: readonly Vector[],
  i: number,
  right: readonly Vector[],
  j: number,
): boolean {
  for (const key of keys) {
    const type = types[key.column];
    const a = left[key.column];
    const b = right[key.column];
    if (type === undefined || a === undefined || b === undefined) continue;
    const [fa, sa] = resolveRow(a, i);
    const [fb, sb] = resolveRow(b, j);
    if (sa < 0 || sb < 0) {
      if (sa < 0 && sb < 0) continue;
      return false;
    }
    const x = fa.data;
    const y = fb.data;
    switch (x.layout) {
      case "bool":
      case "i32":
      case "f32":
      case "f64":
        if (compareNumbers(x.values[sa] ?? 0, (y as typeof x).values[sb] ?? 0) !== 0) return false;
        continue;
      case "int64": {
        const p = x.values;
        const q = (y as typeof x).values;
        if (p.repr === "safe" && q.repr === "safe") {
          if ((p.values[sa] ?? 0) !== (q.values[sb] ?? 0)) return false;
        } else if (p.repr === "int64" && q.repr === "int64") {
          if (p.values[sa] !== q.values[sb]) return false;
        } else if (int64Of(x, sa) !== int64Of(y as typeof x, sb)) return false;
        continue;
      }
      case "varlen": {
        const yd = y as typeof x;
        const several = severalForms(type);
        if (several !== null) {
          if (!several.same(slotSpan(fa, sa), slotSpan(fb, sb))) return false;
        } else if (
          compareRanges(
            x.bytes,
            x.offsets[sa] ?? 0,
            x.offsets[sa + 1] ?? 0,
            yd.bytes,
            yd.offsets[sb] ?? 0,
            yd.offsets[sb + 1] ?? 0,
          ) !== 0
        )
          return false;
        continue;
      }
      default:
        if (compareValues(type, fa, sa, fb, sb, key.collation) !== 0) return false;
    }
  }
  return true;
}
