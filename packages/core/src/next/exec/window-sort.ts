/**
 * The window's grouped sort (track B7): what a window needs from a sort — rows grouped by
 * partition, ordered within it — without the general sort's key bytes, 24-byte tuples or
 * comparison passes over the whole input.
 *
 * - **Arrival.** Rows go into a column store (the window's one copy of them) with a partition
 *   id per row and, per ORDER BY key, its value normalized to two order-preserving 32-bit words
 *   (direction applied) and, once a NULL is seen, a header byte placing NULLs first or last. A
 *   dictionary partition column translates each dictionary entry once (per dictionary).
 * - **Sort.** Partition ids are ranked by their values (ascending, NULL last: the sort operator's
 *   order for the window's partition keys), rows are counted into partitions (a counting sort,
 *   no comparisons), and each partition is ordered by an LSD radix over the first key's words,
 *   skipping every byte the partition's rows share. Runs equal on the first key are refined by
 *   the other keys. Small partitions are insertion-sorted.
 * - **Peers** are adjacent rows whose normalized keys are all equal (normalization is exact:
 *   −0 = 0 and NaN = NaN, as the sort's keys and PostgreSQL's peers).
 *
 * Applies (`groupedSortable`) to at most one PARTITION BY column of type text or bytes (byte
 * order), the int32 family (int32, date, bool) or the int64 family (int64, time, timestamp), and
 * ORDER BY keys that are all fixed-width numbers or dates (bool, int32, date, int64, time,
 * timestamp, float32, float64). Everything is charged; when the grant refuses (`add` or
 * `sortJob` false/null) the window moves the rows to the sort operator instead (window.ts).
 */
import { bigintBytes } from "../memory/governor.js";
import type { PhysicalType } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import {
  BATCH_ROWS,
  coefficientAt,
  newDictionaryId,
  scaleAt,
  specialAt,
  type Batch,
  type DecimalData,
  type FlatVector,
  type Vector,
} from "../vector/vector.js";
import { ColumnStore, wordsOf } from "./column-store.js";
import { compareDecimals } from "./semantic.js";
import { runToEnd, SLICE_ROWS, Slice, type SlicedJob } from "./slices.js";
import { compareRanges, isByteCollation, mergeSortJob, type SortColumn } from "./sort-keys.js";
import { ByteSet } from "./sort.js";
import { WindowOwner } from "./window-owner.js";

type PartKind = "bytes" | "i32" | "int64";

function partKind(type: PhysicalType): PartKind | null {
  switch (type.kind) {
    case "text":
    case "bytes":
      return "bytes";
    case "int32":
    case "date":
    case "bool":
      return "i32";
    case "int64":
    case "time":
    case "timestamp":
      return "int64";
    default:
      return null;
  }
}

function orderable(type: PhysicalType): boolean {
  switch (type.kind) {
    case "bool":
    case "int32":
    case "date":
    case "int64":
    case "time":
    case "timestamp":
    case "float32":
    case "float64":
      return true;
    default:
      return false;
  }
}

function isGroupedSortable(
  types: readonly PhysicalType[],
  partitionBy: readonly number[],
  orderBy: readonly SortColumn[],
  allowDecimal: boolean,
): boolean {
  if (partitionBy.length > 1) return false;
  const part = partitionBy[0];
  if (part !== undefined) {
    const type = types[part];
    if (type === undefined || partKind(type) === null) return false;
  }
  return orderBy.every((key) => {
    const type = types[key.column];
    return (
      type !== undefined &&
      (orderable(type) || (allowDecimal && type.kind === "decimal")) &&
      isByteCollation(key.collation)
    );
  });
}

/** Whether a window over these keys can use the grouped sort (see the module comment). */
export const groupedSortable = (
  types: readonly PhysicalType[],
  partitionBy: readonly number[],
  orderBy: readonly SortColumn[],
): boolean => isGroupedSortable(types, partitionBy, orderBy, false);

/** Whether a bounded top-K window can use `GroupedTopK` (adds `decimal` ORDER BY keys). */
export const groupedTopKSortable = (
  types: readonly PhysicalType[],
  partitionBy: readonly number[],
  orderBy: readonly SortColumn[],
): boolean => isGroupedSortable(types, partitionBy, orderBy, true);

// Module scratch, sync-only (R23.1): written and read inside one synchronous normalization.
const f64 = new Float64Array(1);
const f64Words = new Uint32Array(f64.buffer);

/**
 * Sorted rows: `ids` in order, partition p is `ids[starts[p] … starts[p + 1])`; `breaks[i]` is 1
 * where sorted row i starts a peer group (the first row of a partition, or a key change).
 */
export interface GroupedOrder {
  readonly ids: Int32Array;
  readonly starts: Int32Array;
  readonly breaks: Uint8Array;
  /** The partition id of each partition, in order (`partitionValue`). */
  readonly groupOf: Int32Array;
  /** True when every row is its own peer group (`breaks` is all 1s). */
  readonly allUniquePeers?: boolean;
}

/** One ORDER BY key's normalized words per row, and its NULL headers once it has a NULL. */
interface KeyWords {
  hi: Uint32Array;
  lo: Uint32Array;
  /** 0 (NULLS FIRST) or 2 (NULLS LAST) for a NULL, 1 for a value; null while none is NULL. */
  header: Uint8Array | null;
  readonly key: SortColumn;
  readonly type: PhysicalType;
}

const SKIPPED_PLACEHOLDER: FlatVector = {
  form: "flat",
  type: { kind: "bool" },
  length: 1,
  validity: null,
  data: { layout: "bool", values: new Uint8Array(1) },
};

/** Shared partition-id mapper, value table, and skipped-column reconstructor for window sorts. */
class PartitionMap {
  readonly part: number | null;
  readonly kind: PartKind | null;
  readonly skipped: boolean;
  readonly storeTypes: readonly PhysicalType[];
  readonly bytes: ByteSet | null;
  readonly numbers: WindowOwner<Map<number | bigint, number>> | null;
  readonly values: Array<number | bigint> = [];
  readonly byteGroup: number[] = [];
  groups = 0;
  nullGroup = -1;
  #dictionaryId = -1;
  #translated: WindowOwner<Int32Array> | null = null;
  #fallbackOffsets: WindowOwner<Int32Array> | null = null;
  #fallbackCodes: WindowOwner<Int32Array> | null = null;

  constructor(
    readonly types: readonly PhysicalType[],
    partitionBy: readonly number[],
    readonly charge: ByteCharge,
    partitionRead: boolean,
  ) {
    this.part = partitionBy[0] ?? null;
    const partType = this.part === null ? undefined : types[this.part];
    this.kind = partType === undefined ? null : partKind(partType);
    this.skipped = this.kind === "bytes" && !partitionRead;
    this.storeTypes = this.skipped
      ? types.map((type, c) => (c === this.part ? { kind: "bool" } : type))
      : types;
    this.bytes = this.kind === "bytes" ? new ByteSet(charge) : null;
    this.numbers =
      this.kind === "i32" || this.kind === "int64"
        ? new WindowOwner(new Map<number | bigint, number>(), charge, 0)
        : null;
  }

  maskColumns(columns: readonly Vector[], length: number): readonly Vector[] {
    return this.skipped
      ? columns.map((vector, c): Vector =>
          c === this.part
            ? { form: "constant", type: { kind: "bool" }, length, value: SKIPPED_PLACEHOLDER }
            : vector,
        )
      : columns;
  }

  assignIds(
    columns: readonly Vector[],
    ids: Uint16Array | null,
    count: number,
    gids: Int32Array,
    base: number,
    beforeNew?: (nextGroups: number) => boolean,
  ): boolean {
    if (this.part === null) {
      gids.fill(0, base, base + count);
      return true;
    }
    const vector = columnOf(columns, this.part);
    if (vector.form === "constant") {
      const id = this.#idOf(vector.value, 0, beforeNew);
      if (id < 0) return false;
      gids.fill(id, base, base + count);
      return true;
    }
    if (vector.form === "dictionary") {
      if (vector.dictionaryId !== this.#dictionaryId) {
        const size = vector.dictionary.length;
        if (this.#translated === null || size > (this.#translated.value?.length ?? 0)) {
          const bytes = 4 * Math.max(size, 64);
          if (!this.charge.allocate(bytes)) return false;
          this.#translated?.release();
          this.#translated = new WindowOwner(new Int32Array(bytes / 4), this.charge, bytes);
        }
        this.#translated.value?.fill(-1, 0, size);
        this.#dictionaryId = vector.dictionaryId;
      }
      const translation = this.#translated?.value;
      if (translation == null) throw new RangeError("Grouped window dictionary has been released");
      const bits = vector.validity;
      const codes = vector.codes;
      for (let k = 0; k < count; k++) {
        const row = ids === null ? k : (ids[k] ?? 0);
        if (bits !== null && ((bits[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) {
          const id = this.#nullId(beforeNew);
          if (id < 0) return false;
          gids[base + k] = id;
          continue;
        }
        const code = codes[row] ?? 0;
        let id = translation[code] ?? -1;
        if (id < 0) {
          id = this.#idOf(vector.dictionary, code, beforeNew);
          if (id < 0) {
            translation.fill(-1);
            this.#dictionaryId = -1;
            return false;
          }
          translation[code] = id;
        }
        gids[base + k] = id;
      }
      return true;
    }
    for (let k = 0; k < count; k++) {
      const id = this.#idOf(vector, ids === null ? k : (ids[k] ?? 0), beforeNew);
      if (id < 0) return false;
      gids[base + k] = id;
    }
    return true;
  }

  #nullId(beforeNew?: (nextGroups: number) => boolean): number {
    if (this.nullGroup < 0) {
      if (beforeNew !== undefined && !beforeNew(this.groups + 1)) return -1;
      this.nullGroup = this.groups++;
      this.values.push(0);
    }
    return this.nullGroup;
  }

  #idOf(flat: FlatVector, slot: number, beforeNew?: (nextGroups: number) => boolean): number {
    const bits = flat.validity;
    if (bits !== null && ((bits[slot >>> 5] ?? 0) & (1 << (slot & 31))) === 0)
      return this.#nullId(beforeNew);
    const data = flat.data;
    if (this.bytes !== null && data.layout === "varlen") {
      const before = this.bytes.size;
      const set = this.bytes.add(data.bytes, data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0);
      if (set < 0) return -1;
      if (this.bytes.size > before) {
        if (beforeNew !== undefined && !beforeNew(this.groups + 1)) return -1;
        const id = this.groups++;
        this.values[id] = set;
        this.byteGroup[set] = id;
        return id;
      }
      return this.byteGroup[set] ?? -1;
    }
    const owner = this.numbers;
    const numbers = owner?.value;
    if (owner === null || numbers == null) throw new TypeError("No partition key kind");
    let value: number | bigint;
    if (data.layout === "int64") {
      const values = data.values;
      if (values.repr === "safe") value = values.values[slot] ?? 0;
      else {
        const big = values.values[slot] ?? 0n;
        const n = Number(big);
        value = Number.isSafeInteger(n) ? n : big;
      }
    } else value = (data as { values: Int32Array | Uint8Array }).values[slot] ?? 0;
    const known = numbers.get(value);
    if (known !== undefined) return known;
    if (beforeNew !== undefined && !beforeNew(this.groups + 1)) return -1;
    if (!this.charge.allocate(64)) return -1;
    owner.addCharge(64);
    const id = this.groups++;
    numbers.set(value, id);
    this.values.push(value);
    return id;
  }

  #groupComparator(): (a: number, b: number) => number {
    const values = this.values;
    const set = this.bytes;
    const nullGroup = this.nullGroup;
    if (set !== null) {
      const { arena, starts: bStarts, ends: bEnds } = set;
      return (a, b) => {
        if (a === nullGroup || b === nullGroup) return a === nullGroup ? 1 : -1;
        const ia = values[a] as number;
        const ib = values[b] as number;
        return compareRanges(
          arena,
          bStarts[ia] ?? 0,
          bEnds[ia] ?? 0,
          arena,
          bStarts[ib] ?? 0,
          bEnds[ib] ?? 0,
        );
      };
    }
    return (a, b) => {
      if (a === nullGroup || b === nullGroup) return a === nullGroup ? 1 : -1;
      const x = values[a] ?? 0;
      const y = values[b] ?? 0;
      return x < y ? -1 : x > y ? 1 : 0;
    };
  }

  /** Sorts partition ids `0 .. groups - 1` into `order` in bounded slices using `temp`. */
  *sortOrderJob(order: Int32Array, temp: Int32Array, slice: Slice): SlicedJob<void> {
    const groups = this.groups;
    const nullGroup = this.nullGroup;
    const set = this.bytes;
    const values = this.values;
    let nonNull = 0;
    let sorted = set === null;
    let prev: number | bigint = 0;
    for (let g = 0; g < groups; g++) {
      if (g !== nullGroup) {
        if (sorted) {
          const val = values[g] ?? 0;
          if (nonNull > 0 && val < prev) sorted = false;
          prev = val;
        }
        order[nonNull++] = g;
      }
      if ((g & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
    }
    if (nullGroup >= 0) order[nonNull] = nullGroup;
    if (nonNull <= 1 || sorted) return;
    if (set !== null) {
      yield* this.#radixSortTextGroups(order, temp, nonNull, set, slice);
      return;
    }
    if (this.kind === "i32" && nonNull > 64) {
      yield* this.#radixSortI32Groups(order, temp, nonNull, slice);
      return;
    }
    const subOrder = nonNull === groups ? order : order.subarray(0, nonNull);
    const subTemp = nonNull === groups ? temp : temp.subarray(0, nonNull);
    yield* mergeSortJob(subOrder, subTemp, this.#groupComparator(), slice);
  }

  /**
   * Sliced LSD byte-radix sort of `count` non-null signed 32-bit partition ids in
   * `order[0..count]` using `temp` as ping-pong scratch (skips constant bytes, yields every
   * `SLICE_ROWS`).
   */
  *#radixSortI32Groups(
    order: Int32Array,
    temp: Int32Array,
    count: number,
    slice: Slice,
  ): SlicedJob<void> {
    const values = this.values;
    const counts = new Int32Array(256);
    let src = order;
    let dst = temp;
    for (let shift = 0; shift < 32; shift += 8) {
      counts.fill(0);
      let firstByte = -1;
      let same = true;
      for (let i = 0; i < count; i++) {
        if ((i & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
        const key = ((values[src[i] ?? 0] as number) ^ 0x8000_0000) >>> 0;
        const b = (key >>> shift) & 0xff;
        if (firstByte < 0) firstByte = b;
        else if (b !== firstByte) same = false;
        counts[b] = (counts[b] ?? 0) + 1;
      }
      if (same) continue;
      let sum = 0;
      for (let b = 0; b < 256; b++) {
        const c = counts[b] ?? 0;
        counts[b] = sum;
        sum += c;
      }
      for (let i = 0; i < count; i++) {
        if ((i & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
        const g = src[i] ?? 0;
        const key = ((values[g] as number) ^ 0x8000_0000) >>> 0;
        const b = (key >>> shift) & 0xff;
        const pos = counts[b] ?? 0;
        dst[pos] = g;
        counts[b] = pos + 1;
      }
      const next = src;
      src = dst;
      dst = next;
    }
    if (src !== order) {
      for (let at = 0; at < count; at += SLICE_ROWS) {
        order.set(src.subarray(at, Math.min(count, at + SLICE_ROWS)), at);
        if (slice.due()) yield;
      }
    }
  }

  /**
   * Sliced introspective MSD byte-radix sort of `count` non-null `ByteSet` partition ids in
   * `order[0..count]` using `temp` as scatter scratch (zero per-partition heap allocations,
   * byte-counted slice yields, shared-prefix skipping before leaf insertion sort, and fallback to
   * `mergeSortJob` whenever a level hardly splits so every bucket shrinks by at least 25% every
   * two levels and adversarial prefix chains stay O(N log N)).
   */
  *#radixSortTextGroups(
    order: Int32Array,
    temp: Int32Array,
    count: number,
    set: ByteSet,
    slice: Slice,
  ): SlicedJob<void> {
    const SLICE_BYTES = 256 * 1024;
    const values = this.values;
    const { arena, starts: bStarts, ends: bEnds } = set;
    const compareFromDepth =
      (startDepth: number) =>
      (a: number, b: number): number => {
        const idA = values[a] as number;
        const idB = values[b] as number;
        const endA = bEnds[idA] ?? 0;
        const endB = bEnds[idB] ?? 0;
        const startA = Math.min((bStarts[idA] ?? 0) + startDepth, endA);
        const startB = Math.min((bStarts[idB] ?? 0) + startDepth, endB);
        return compareRanges(arena, startA, endA, arena, startB, endB);
      };
    const counts = new Int32Array(257);
    const offsets = new Int32Array(257);
    const stack: number[] = [0, count, 0];
    let workBytes = 0;
    while (stack.length > 0) {
      const rawDepth = stack.pop() ?? 0;
      const hi = stack.pop() ?? 0;
      const lo = stack.pop() ?? 0;
      const stalled = rawDepth < 0;
      const depth = stalled ? ~rawDepth : rawDepth;
      const len = hi - lo;
      if (len <= 1) continue;
      if (len === 2) {
        const g0 = order[lo] ?? 0;
        const g1 = order[lo + 1] ?? 0;
        const id0 = values[g0] as number;
        const id1 = values[g1] as number;
        const s0 = (bStarts[id0] ?? 0) + depth;
        const e0 = bEnds[id0] ?? 0;
        const s1 = (bStarts[id1] ?? 0) + depth;
        const e1 = bEnds[id1] ?? 0;
        const l0 = e0 - s0;
        const l1 = e1 - s1;
        const common = l0 < l1 ? l0 : l1;
        let k = 0;
        while (k < common) {
          const chunkEnd = Math.min(common, k + SLICE_BYTES);
          while (k < chunkEnd && arena[s0 + k] === arena[s1 + k]) k++;
          if (k < chunkEnd) break;
          if (k < common) {
            workBytes = 0;
            if (slice.due()) yield;
          }
        }
        workBytes += k + 32;
        if (workBytes >= SLICE_BYTES) {
          workBytes = 0;
          if (slice.due()) yield;
        }
        if (k < common ? (arena[s0 + k] ?? 0) > (arena[s1 + k] ?? 0) : l0 > l1) {
          order[lo] = g1;
          order[lo + 1] = g0;
        }
        continue;
      }
      // Skip any shared prefix starting at `depth` in one pass (counting compared bytes so long
      // shared prefixes yield within the 8 ms slice budget) before small-group insertion sort so
      // groups of <= 32 sharing a long prefix never re-scan it O(len^2) times.
      const id0 = values[order[lo] ?? 0] as number;
      const s0 = (bStarts[id0] ?? 0) + depth;
      let common = (bEnds[id0] ?? 0) - s0;
      for (let i = lo + 1; i < hi && common > 0; i++) {
        const id = values[order[i] ?? 0] as number;
        const si = (bStarts[id] ?? 0) + depth;
        const avail = (bEnds[id] ?? 0) - si;
        if (avail < common) common = avail;
        let k = 0;
        while (k < common) {
          const chunkEnd = Math.min(common, k + SLICE_BYTES);
          while (k < chunkEnd && arena[s0 + k] === arena[si + k]) k++;
          if (k < chunkEnd) break;
          if (k < common) {
            workBytes = 0;
            if (slice.due()) yield;
          }
        }
        common = k;
        workBytes += k + 32;
        if (workBytes >= SLICE_BYTES) {
          workBytes = 0;
          if (slice.due()) yield;
        }
      }
      const d = depth + common;
      if (len <= 32) {
        for (let i = lo + 1; i < hi; i++) {
          const gKey = order[i] ?? 0;
          const idKey = values[gKey] as number;
          const ks = (bStarts[idKey] ?? 0) + d;
          const ke = bEnds[idKey] ?? 0;
          let j = i - 1;
          while (j >= lo) {
            const gCur = order[j] ?? 0;
            const idCur = values[gCur] as number;
            const cs = (bStarts[idCur] ?? 0) + d;
            const ce = bEnds[idCur] ?? 0;
            const cmp = compareRanges(arena, cs, ce, arena, ks, ke);
            workBytes += Math.min(ce - cs, ke - ks) + 32;
            if (workBytes >= SLICE_BYTES) {
              workBytes = 0;
              if (slice.due()) yield;
            }
            if (cmp <= 0) break;
            order[j + 1] = gCur;
            j--;
          }
          order[j + 1] = gKey;
        }
        continue;
      }
      counts.fill(0);
      for (let i = lo; i < hi; i++) {
        if (((i - lo) & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
        const id = values[order[i] ?? 0] as number;
        const pos = (bStarts[id] ?? 0) + d;
        const bucket = pos < (bEnds[id] ?? 0) ? (arena[pos] ?? 0) + 1 : 0;
        counts[bucket] = (counts[bucket] ?? 0) + 1;
      }
      let maxBucket = 0;
      for (let b = 1; b < 257; b++) {
        const c = counts[b] ?? 0;
        if (c > maxBucket) maxBucket = c;
      }
      // Fall back to O(N log N) merge sort before scattering when one non-ending bucket holds
      // >= 75% of the range and either some strings ended here (extending chain `repeat('a', g)`)
      // or the previous level already stalled (leading spaces / `repeat('a', g % 1500) || 'b'` /
      // `node/node/...`). Allowing a single unbalanced split when `counts[0] === 0` lets radix
      // peel off 1% outliers before skipping long shared prefixes (e.g. 99% URLs) in one pass,
      // while keeping depth strictly bounded by 2 log_{4/3}(N).
      const poorSplit = maxBucket * 4 >= len * 3;
      if (poorSplit && (stalled || (counts[0] ?? 0) > 0)) {
        yield* mergeSortJob(
          order.subarray(lo, hi),
          temp.subarray(lo, hi),
          compareFromDepth(d),
          slice,
        );
        continue;
      }
      let sum = lo;
      for (let b = 0; b < 257; b++) {
        offsets[b] = sum;
        sum += counts[b] ?? 0;
      }
      for (let i = lo; i < hi; i++) {
        if (((i - lo) & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
        const g = order[i] ?? 0;
        const id = values[g] as number;
        const pos = (bStarts[id] ?? 0) + d;
        const bucket = pos < (bEnds[id] ?? 0) ? (arena[pos] ?? 0) + 1 : 0;
        const dst = offsets[bucket] ?? lo;
        temp[dst] = g;
        offsets[bucket] = dst + 1;
      }
      for (let at = lo; at < hi; at += SLICE_ROWS) {
        const end = Math.min(hi, at + SLICE_ROWS);
        order.set(temp.subarray(at, end), at);
        if (slice.due()) yield;
      }
      // Bucket 0 holds strings that ended at `d` (unique in ByteSet); push remaining buckets > 1.
      const nextDepth = d + 1;
      let cursor = lo + (counts[0] ?? 0);
      for (let b = 1; b < 257; b++) {
        const c = counts[b] ?? 0;
        if (c > 1) {
          const childDepth = poorSplit && c === maxBucket ? ~nextDepth : nextDepth;
          stack.push(cursor, cursor + c, childDepth);
        }
        cursor += c;
      }
    }
  }

  sortOrder(): number[] {
    const groups = this.groups;
    const order = Array.from({ length: groups }, (_, g) => g);
    if (groups <= 1) return order;
    order.sort(this.#groupComparator());
    return order;
  }

  partitionValue(gid: number): FlatVector | null {
    const part = this.part;
    if (part === null) return null;
    const type = this.types[part] ?? { kind: "int32", bits: 32 };
    const validity = gid === this.nullGroup ? new Uint32Array(1) : null;
    const set = this.bytes;
    if (set !== null) {
      const id = validity === null ? (this.values[gid] as number) : -1;
      const start = id < 0 ? 0 : (set.starts[id] ?? 0);
      const end = id < 0 ? 0 : (set.ends[id] ?? 0);
      return {
        form: "flat",
        type,
        length: 1,
        validity,
        data: { layout: "varlen", bytes: set.arena, offsets: Int32Array.of(start, end) },
      };
    }
    const value = this.values[gid] ?? 0;
    const data: FlatVector["data"] =
      type.kind === "bool"
        ? { layout: "bool", values: Uint8Array.of(Number(value)) }
        : this.kind === "i32"
          ? { layout: "i32", values: Int32Array.of(Number(value)) }
          : {
              layout: "int64",
              values:
                typeof value === "bigint"
                  ? { repr: "int64", values: BigInt64Array.of(value) }
                  : { repr: "safe", values: Float64Array.of(value) },
            };
    return { form: "flat", type, length: 1, validity, data };
  }

  reconstructColumn(
    gids: Int32Array,
    from: number,
    count: number,
    charge: ByteCharge = this.charge,
  ): Vector | { readonly needed: number } | null {
    const part = this.part;
    const set = this.bytes;
    if (!this.skipped || part === null || set === null) return null;
    if (this.#fallbackOffsets === null) {
      const bytes = (set.size + 1) * 4;
      if (!charge.allocate(bytes)) return { needed: bytes };
      const offsets = new Int32Array(set.size + 1);
      for (let id = 0; id < set.size; id++) offsets[id + 1] = set.ends[id] ?? 0;
      this.#fallbackOffsets = new WindowOwner(offsets, charge, bytes);
    }
    if (this.#fallbackCodes === null || (this.#fallbackCodes.value?.length ?? 0) < count) {
      const codeBytes = Math.max(count, 64) * 4;
      if (!charge.allocate(codeBytes)) return { needed: codeBytes };
      this.#fallbackCodes?.release();
      const buf = new Int32Array(codeBytes / 4);
      this.#fallbackCodes = new WindowOwner(buf, charge, codeBytes);
    }
    const offsets = this.#fallbackOffsets.value;
    const codesBuf = this.#fallbackCodes.value;
    if (offsets === null || codesBuf === null) return null;
    const codes = codesBuf.subarray(0, count);
    const values = this.values;
    const nullGroup = this.nullGroup;
    let validity: Uint32Array | null = null;
    for (let i = 0; i < count; i++) {
      const gid = gids[from + i] ?? 0;
      const id = gid === nullGroup ? -1 : ((values[gid] as number | undefined) ?? -1);
      if (id < 0) {
        validity ??= new Uint32Array(Math.ceil(count / 32)).fill(0xffff_ffff);
        validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
        codes[i] = 0;
      } else codes[i] = id;
    }
    const type = this.types[part] ?? { kind: "text" };
    return {
      form: "dictionary",
      type,
      length: count,
      codes,
      validity,
      dictionary: {
        form: "flat",
        type,
        length: set.size,
        validity: null,
        data: { layout: "varlen", bytes: set.arena, offsets },
      },
      dictionaryId: newDictionaryId(),
    };
  }

  releaseReconstruct(): void {
    this.#fallbackOffsets?.release();
    this.#fallbackOffsets = null;
    this.#fallbackCodes?.release();
    this.#fallbackCodes = null;
  }

  close(): void {
    this.releaseReconstruct();
    this.bytes?.close();
    this.#translated?.release();
    this.#translated = null;
    this.values.length = 0;
    this.numbers?.release();
  }
}

/** Rows held for a window, with partition ids and normalized order keys (module comment). */
export class GroupedRows {
  readonly store: ColumnStore;
  rows = 0;
  #capacity = 0;
  #arrays: WindowOwner<{ gids: Int32Array; keys: KeyWords[] }>;
  readonly #parts: PartitionMap;
  #sortWork: WindowOwner<object[]> | null = null;
  #closed = false;
  /** First-key arrival monotonicity: when true, stable partitioning leaves every partition sorted. */
  #firstOrdered = true;
  #firstStrict = true;
  #hasFirstRow = false;
  #lastFirstHdr = 0;
  #lastFirstHi = 0;
  #lastFirstLo = 0;

  constructor(
    readonly types: readonly PhysicalType[],
    partitionBy: readonly number[],
    orderBy: readonly SortColumn[],
    readonly charge: ByteCharge,
    /** Whether something other than the partitioning reads the partition column. */
    partitionRead = true,
  ) {
    this.#parts = new PartitionMap(types, partitionBy, charge, partitionRead);
    this.store = new ColumnStore(this.#parts.storeTypes, charge);
    if (this.#parts.part === null) this.#parts.groups = 1;
    const keys: KeyWords[] = orderBy.map((key) => ({
      hi: new Uint32Array(0),
      lo: new Uint32Array(0),
      header: null,
      key,
      type: types[key.column] ?? { kind: "int32", bits: 32 },
    }));
    this.#arrays = new WindowOwner({ gids: new Int32Array(0), keys }, charge, 0);
  }

  get #heldArrays(): { gids: Int32Array; keys: KeyWords[] } {
    const arrays = this.#arrays.value;
    if (arrays === null) throw new RangeError("Grouped window rows have been released");
    return arrays;
  }

  get groups(): number {
    return this.#parts.groups;
  }

  get skippedPartition(): boolean {
    return this.#parts.skipped;
  }

  partitionColumnFor(
    gids: Int32Array,
    from: number,
    count: number,
    charge?: ByteCharge,
  ): Vector | { readonly needed: number } | null {
    return this.#parts.reconstructColumn(gids, from, count, charge);
  }

  releaseReconstruct(): void {
    this.#parts.releaseReconstruct();
  }

  /** Bytes per row of the per-row arrays. */
  #rowBytes(): number {
    let bytes = 4;
    for (const key of this.#heldArrays.keys) bytes += 8 + (key.header === null ? 0 : 1);
    return bytes;
  }

  /** Grows the per-row arrays to `rows` (charged); false when refused. */
  #reserve(rows: number): boolean {
    if (rows <= this.#capacity) return true;
    const capacity = Math.max(rows, 2 * this.#capacity, 4096);
    const bytes = capacity * this.#rowBytes();
    if (!this.charge.allocate(bytes)) return false;
    const grow = <T extends Int32Array | Uint32Array | Uint8Array>(
      old: T,
      make: (n: number) => T,
    ): T => {
      const next = make(capacity);
      next.set(old.subarray(0, this.rows));
      return next;
    };
    const arrays = this.#heldArrays;
    const gids = grow(arrays.gids, (n) => new Int32Array(n));
    const keys = arrays.keys.map((key) => ({
      ...key,
      hi: grow(key.hi, (n) => new Uint32Array(n)),
      lo: grow(key.lo, (n) => new Uint32Array(n)),
      header: key.header === null ? null : grow(key.header, (n) => new Uint8Array(n).fill(1)),
    }));
    this.#arrays.release();
    this.#arrays = new WindowOwner({ gids, keys }, this.charge, bytes);
    this.#arrays.own(gids);
    for (const { hi, lo, header } of keys) {
      this.#arrays.own(hi, lo);
      if (header !== null) this.#arrays.own(header);
    }
    this.#capacity = capacity;
    return true;
  }

  /** Gives key k its header array (the first NULL), charged; false when refused. */
  #headers(key: KeyWords): boolean {
    if (!this.charge.allocate(this.#capacity)) return false;
    this.#arrays.addCharge(this.#capacity);
    key.header = new Uint8Array(this.#capacity).fill(1);
    this.#arrays.own(key.header);
    return true;
  }

  /** Takes a batch's active rows; false (nothing taken) when the grant refuses. */
  add(batch: Batch): boolean {
    const count = batch.selection === null ? batch.length : batch.selection.count;
    if (count === 0) return true;
    const ids = batch.selection?.rows ?? null;
    const base = this.rows;
    if (!this.#reserve(base + count)) return false;
    if (!this.#parts.assignIds(batch.columns, ids, count, this.#heldArrays.gids, base))
      return false;
    const keys = this.#heldArrays.keys;
    for (let k = 0; k < keys.length; k++) {
      const key = keys[k];
      if (
        key !== undefined &&
        !this.#normalize(key, columnOf(batch.columns, key.key.column), ids, count, base, k === 0)
      )
        return false;
    }
    const columns = this.#parts.maskColumns(batch.columns, batch.length);
    const taken = this.store.append(columns, ids, 0, count);
    if (taken < count) {
      this.store.truncate(base);
      return false;
    }
    this.rows = base + count;
    return true;
  }

  /** Normalized words (and headers) of key `key` for the batch's rows; false when refused. */
  #normalize(
    key: KeyWords,
    vector: Vector,
    ids: Uint16Array | null,
    count: number,
    base: number,
    trackOrder: boolean,
  ): boolean {
    const desc = key.key.direction === "desc";
    const nullHeader = key.key.nulls === "first" ? 0 : 2;
    const flat =
      vector.form === "flat"
        ? vector
        : vector.form === "constant"
          ? vector.value
          : vector.dictionary;
    const bits = flat.validity;
    const data = flat.data;
    const hi = key.hi;
    const lo = key.lo;
    let ordered = trackOrder && this.#firstOrdered;
    let strict = trackOrder && this.#firstStrict;
    let hasPrev = this.#hasFirstRow;
    let prevHdr = this.#lastFirstHdr;
    let prevHi = this.#lastFirstHi;
    let prevLo = this.#lastFirstLo;
    // Fast dense non-null flat paths for common numeric ORDER BY keys.
    if (vector.form === "flat" && bits === null && ids === null) {
      if (key.header !== null) key.header.fill(1, base, base + count);
      if (data.layout === "int64" && data.values.repr === "safe") {
        const vals = data.values.values;
        for (let k = 0; k < count; k++) {
          const value = vals[k] ?? 0;
          let h: number;
          let l: number;
          if (value >= 0 && value < 4_294_967_296) {
            h = 0x8000_0000;
            l = value >>> 0;
          } else {
            const high = Math.floor(value / 4_294_967_296);
            h = ((high >>> 0) ^ 0x8000_0000) >>> 0;
            l = (value - high * 4_294_967_296) >>> 0;
          }
          if (desc) {
            h = ~h >>> 0;
            l = ~l >>> 0;
          }
          hi[base + k] = h;
          lo[base + k] = l;
          if (ordered) {
            if (hasPrev) {
              if (1 < prevHdr || (1 === prevHdr && (h < prevHi || (h === prevHi && l < prevLo)))) {
                ordered = false;
                strict = false;
              } else if (1 === prevHdr && h === prevHi && l === prevLo) {
                strict = false;
              }
            } else hasPrev = true;
            prevHdr = 1;
            prevHi = h;
            prevLo = l;
          }
        }
        if (trackOrder) {
          this.#firstOrdered = ordered;
          this.#firstStrict = strict;
          this.#hasFirstRow = hasPrev;
          this.#lastFirstHdr = prevHdr;
          this.#lastFirstHi = prevHi;
          this.#lastFirstLo = prevLo;
        }
        return true;
      }
      if (data.layout === "i32") {
        const vals = data.values;
        const hConst = desc ? 0xffff_ffff : 0;
        for (let k = 0; k < count; k++) {
          let l = ((vals[k] ?? 0) ^ 0x8000_0000) >>> 0;
          if (desc) l = ~l >>> 0;
          hi[base + k] = hConst;
          lo[base + k] = l;
          if (ordered) {
            if (hasPrev) {
              if (
                1 < prevHdr ||
                (1 === prevHdr && (hConst < prevHi || (hConst === prevHi && l < prevLo)))
              ) {
                ordered = false;
                strict = false;
              } else if (1 === prevHdr && hConst === prevHi && l === prevLo) {
                strict = false;
              }
            } else hasPrev = true;
            prevHdr = 1;
            prevHi = hConst;
            prevLo = l;
          }
        }
        if (trackOrder) {
          this.#firstOrdered = ordered;
          this.#firstStrict = strict;
          this.#hasFirstRow = hasPrev;
          this.#lastFirstHdr = prevHdr;
          this.#lastFirstHi = prevHi;
          this.#lastFirstLo = prevLo;
        }
        return true;
      }
    }
    for (let k = 0; k < count; k++) {
      const row = ids === null ? k : (ids[k] ?? 0);
      const slot =
        vector.form === "flat" ? row : vector.form === "constant" ? 0 : (vector.codes[row] ?? 0);
      const valid =
        (vector.form !== "dictionary" ||
          vector.validity === null ||
          ((vector.validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) &&
        (bits === null || ((bits[slot >>> 5] ?? 0) & (1 << (slot & 31))) !== 0);
      const at = base + k;
      if (!valid) {
        const headers = key.header ?? (this.#headers(key) ? key.header : null);
        if (headers === null) return false;
        headers[at] = nullHeader;
        hi[at] = 0;
        lo[at] = 0;
        if (ordered) {
          if (hasPrev) {
            if (nullHeader < prevHdr) {
              ordered = false;
              strict = false;
            } else if (nullHeader === prevHdr && prevHi === 0 && prevLo === 0) {
              strict = false;
            }
          } else hasPrev = true;
          prevHdr = nullHeader;
          prevHi = 0;
          prevLo = 0;
        }
        continue;
      }
      if (key.header !== null) key.header[at] = 1;
      let h = 0;
      let l: number;
      switch (data.layout) {
        case "i32":
          l = ((data.values[slot] ?? 0) ^ 0x8000_0000) >>> 0;
          break;
        case "bool":
          l = data.values[slot] ?? 0;
          break;
        case "int64": {
          const values = data.values;
          if (values.repr === "safe") {
            const value = values.values[slot] ?? 0;
            const high = Math.floor(value / 4_294_967_296);
            h = ((high >>> 0) ^ 0x8000_0000) >>> 0;
            l = (value - high * 4_294_967_296) >>> 0;
          } else {
            const words = wordsOf(values.values);
            h = ((words[slot * 2 + 1] ?? 0) ^ 0x8000_0000) >>> 0;
            l = (words[slot * 2] ?? 0) >>> 0;
          }
          break;
        }
        case "f64":
        case "f32": {
          const value = data.values[slot] ?? 0;
          f64[0] = value !== value ? Number.NaN : value === 0 ? 0 : value;
          h = f64Words[1] ?? 0;
          l = f64Words[0] ?? 0;
          if (h >= 0x8000_0000) {
            h = ~h >>> 0;
            l = ~l >>> 0;
          } else h = (h | 0x8000_0000) >>> 0;
          break;
        }
        default:
          throw new TypeError(`No grouped sort key for ${data.layout}`);
      }
      if (desc) {
        h = ~h >>> 0;
        l = ~l >>> 0;
      }
      hi[at] = h;
      lo[at] = l;
      if (ordered) {
        if (hasPrev) {
          if (1 < prevHdr || (1 === prevHdr && (h < prevHi || (h === prevHi && l < prevLo)))) {
            ordered = false;
            strict = false;
          } else if (1 === prevHdr && h === prevHi && l === prevLo) {
            strict = false;
          }
        } else hasPrev = true;
        prevHdr = 1;
        prevHi = h;
        prevLo = l;
      }
    }
    if (trackOrder) {
      this.#firstOrdered = ordered;
      this.#firstStrict = strict;
      this.#hasFirstRow = hasPrev;
      this.#lastFirstHdr = prevHdr;
      this.#lastFirstHi = prevHi;
      this.#lastFirstLo = prevLo;
    }
    return true;
  }

  partitionValue(gid: number): FlatVector | null {
    return this.#parts.partitionValue(gid);
  }

  /**
   * Chunk k's rows as a batch of the input's columns (the fallback to the sort operator): a
   * skipped partition column comes back as a dictionary vector over the byte set.
   */
  batchColumns(k: number, charge?: ByteCharge): Vector[] | { readonly needed: number } {
    const store = this.store;
    const columns: Vector[] = this.types.map((_, c) => store.chunk(c, k));
    if (!this.#parts.skipped) return columns;
    const part = this.#parts.part;
    if (part !== null) {
      const reconstructed = this.#parts.reconstructColumn(
        this.#heldArrays.gids,
        k * store.chunkRows,
        columns[0]?.length ?? 0,
        charge,
      );
      if (reconstructed !== null) {
        if ("needed" in reconstructed) return reconstructed;
        columns[part] = reconstructed;
      }
    }
    return columns;
  }

  /**
   * Releases sort/grouping metadata that fallback/handover does not read before chunks move out,
   * returning their bytes to the shared grant immediately (keeping `SortOperator` in `"keys"`
   * radix-sort mode rather than starving it into `"compare"` mode).
   */
  releaseTracking(): void {
    if (this.#closed) return;
    this.releaseSort();
    if (!this.#parts.skipped) {
      this.#parts.close();
      this.#arrays.release();
    }
  }

  prepareFallback(): void {
    this.releaseTracking();
  }

  /** Order of rows `a`, `b` by keys `from …` (−1, 0, 1). */
  #compare(a: number, b: number, from: number): number {
    const keys = this.#heldArrays.keys;
    for (let k = from; k < keys.length; k++) {
      const key = keys[k];
      if (key === undefined) continue;
      if (key.header !== null) {
        const x = key.header[a] ?? 1;
        const y = key.header[b] ?? 1;
        if (x !== y) return x < y ? -1 : 1;
      }
      const ha = key.hi[a] ?? 0;
      const hb = key.hi[b] ?? 0;
      if (ha !== hb) return ha < hb ? -1 : 1;
      const la = key.lo[a] ?? 0;
      const lb = key.lo[b] ?? 0;
      if (la !== lb) return la < lb ? -1 : 1;
    }
    return 0;
  }

  /** Whether `sortJob` can skip the per-partition MSD radix buffers completely. */
  #needsRadix(): boolean {
    const keys = this.#heldArrays.keys;
    if (keys.length === 0) return false;
    if (this.#firstStrict) return false;
    if (this.#firstOrdered && keys.length === 1) return false;
    return true;
  }

  /** Bytes the sort needs on top of the rows (ids, partition starts, radix buffers). */
  sortBytes(): number {
    const n = this.rows;
    const groups = this.#parts.groups;
    const base = 4 * n + n + 4 * (groups + 1) + 8 * groups;
    if (!this.#needsRadix()) {
      // Single-pass scatter up to RANK_DIRECT_MAX needs only a counts buffer; multi-pass needs idsB + rankA/B.
      if (groups <= RANK_DIRECT_MAX) return base + 4 * (groups + 1);
      return base + 12 * n + 4 * (RANK_DIRECT_MAX + 2);
    }
    // ids, breaks, starts, the radix buffers (28 bytes a row), counts, the MSD stack, ranks.
    return base + 28 * n + 2 * (DIGIT_BUCKETS + 1) * 4 + 4 * stackWords(n);
  }

  /** The rows in window order (module comment); null when the grant refuses its arrays. */
  *sortJob(slice: Slice): SlicedJob<GroupedOrder | null> {
    const n = this.rows;
    const groups = this.#parts.groups;
    const needsRadix = this.#needsRadix();
    const bytes = this.sortBytes();
    if (!this.charge.allocate(bytes)) return null;
    const allocations: object[] = [];
    const work = (this.#sortWork = new WindowOwner(allocations, this.charge, bytes));
    // Partition ranks: ascending values, NULL last (sliced so 100k text partitions stay <= 8 ms).
    const groupOf = new Int32Array(groups);
    const rankOf = new Int32Array(groups);
    allocations.push(groupOf, rankOf);
    work.own(groupOf, rankOf);
    yield* this.#parts.sortOrderJob(groupOf, rankOf, slice);
    for (let rank = 0; rank < groups; rank++) {
      rankOf[groupOf[rank] ?? 0] = rank;
      if ((rank & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
    }
    // Partition sizes, so partition r is ids[starts[r] … starts[r + 1]).
    const starts = new Int32Array(groups + 1);
    allocations.push(starts);
    work.own(starts);
    if (groups === 1) starts[1] = n;
    else {
      const gids = this.#heldArrays.gids;
      for (let at = 0; at < n; at += SORT_CHUNK_ROWS) {
        countPartitionsChunk(gids, rankOf, starts, at, Math.min(at + SORT_CHUNK_ROWS, n));
        if (slice.due()) yield;
      }
      for (let r = 0; r < groups; r++) {
        starts[r + 1] = (starts[r + 1] ?? 0) + (starts[r] ?? 0);
        if ((r & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
      }
    }
    const ids = new Int32Array(n);
    const breaks = new Uint8Array(n);
    allocations.push(ids, breaks);
    work.own(ids, breaks);

    if (!needsRadix) {
      // Stable partitioning leaves every partition sorted (no ORDER BY, strict key0, or ordered single key).
      if (groups === 1) {
        for (let at = 0; at < n; at += SORT_CHUNK_ROWS) {
          fillIdentityIds(ids, at, Math.min(at + SORT_CHUNK_ROWS, n));
          if (slice.due()) yield;
        }
      } else if (groups <= RANK_DIRECT_MAX) {
        const counts = new Int32Array(groups + 1);
        allocations.push(counts);
        work.own(counts);
        counts.set(starts);
        const gids = this.#heldArrays.gids;
        for (let at = 0; at < n; at += SORT_CHUNK_ROWS) {
          scatterIdsDirectChunk(gids, rankOf, counts, ids, at, Math.min(at + SORT_CHUNK_ROWS, n));
          if (slice.due()) yield;
        }
      } else {
        const idsB = new Int32Array(n);
        const rankA = new Uint32Array(n);
        const rankB = new Uint32Array(n);
        const counts = new Int32Array(RANK_DIRECT_MAX + 2);
        allocations.push(idsB, rankA, rankB, counts);
        work.own(idsB, rankA, rankB, counts);
        yield* this.#byRankIdsOnly(ids, idsB, rankA, rankB, counts, rankOf, groups, slice);
      }
      const keys = this.#heldArrays.keys;
      let allUniquePeers = false;
      if (keys.length === 0) {
        for (let r = 0; r < groups; r++) {
          const s = starts[r] ?? 0;
          const e = starts[r + 1] ?? 0;
          if (e > s) breaks[s] = 1;
          if ((r & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
        }
      } else if (this.#firstStrict) {
        breaks.fill(1);
        allUniquePeers = true;
      } else {
        const key = keys[0];
        if (key !== undefined) {
          for (let r = 0; r < groups; r++) {
            const s = starts[r] ?? 0;
            const e = starts[r + 1] ?? 0;
            if (e > s) markBreaksOrderedKey(ids, breaks, key.lo, key.hi, key.header, s, e);
            if ((r & 63) === 63 && slice.due()) yield;
          }
        }
      }
      return { ids, starts, breaks, groupOf, allUniquePeers };
    }

    const radix = new RadixBuffers(n);
    allocations.push(radix);
    work.own(
      radix.idsA,
      radix.idsB,
      radix.loA,
      radix.loB,
      radix.hiA,
      radix.hiB,
      radix.rankA,
      radix.rankB,
      radix.counts,
      radix.starts,
      radix.stack,
    );
    yield* this.#byRank(ids, starts, rankOf, groups, radix, slice);
    for (let r = 0; r < groups; r++) {
      yield* this.#sortRange(ids, breaks, starts[r] ?? 0, starts[r + 1] ?? 0, radix, slice);
      if ((r & 63) === 63 && slice.due()) yield;
    }
    return { ids, starts, breaks, groupOf };
  }

  /** Multi-pass stable partition scatter of `ids` only (for `groups > RANK_DIRECT_MAX`). */
  *#byRankIdsOnly(
    ids: Int32Array,
    idsB: Int32Array,
    rankA: Uint32Array,
    rankB: Uint32Array,
    counts: Int32Array,
    rankOf: Int32Array,
    groups: number,
    slice: Slice,
  ): SlicedJob<void> {
    const n = this.rows;
    const gids = this.#heldArrays.gids;
    const width = Math.max(1, Math.ceil(Math.log2(Math.max(2, groups))));
    const passes = Math.ceil(width / RANK_BITS);
    const bits = Math.ceil(width / passes);
    const mask = (1 << bits) - 1;
    let srcIds: Int32Array | null = null;
    let srcRank: Uint32Array | null = null;
    for (let pass = 0; pass < passes; pass++) {
      const shift = pass * bits;
      const toResult = (passes - 1 - pass) % 2 === 0;
      const dstIds = toResult ? ids : idsB;
      const dstRank = toResult ? rankA : rankB;
      counts.fill(0, 0, mask + 2);
      for (let at = 0; at < n; at += SORT_CHUNK_ROWS) {
        const end = Math.min(at + SORT_CHUNK_ROWS, n);
        if (srcRank === null) countRankPass0(gids, rankOf, counts, shift, mask, at, end);
        else countRankPassN(srcRank, counts, shift, mask, at, end);
        if (slice.due()) yield;
      }
      for (let d = 0; d <= mask; d++) counts[d + 1] = (counts[d + 1] ?? 0) + (counts[d] ?? 0);
      for (let at = 0; at < n; at += SORT_CHUNK_ROWS) {
        const end = Math.min(at + SORT_CHUNK_ROWS, n);
        if (srcIds === null || srcRank === null)
          scatterRankIdsPass0(gids, rankOf, counts, dstIds, dstRank, shift, mask, at, end);
        else scatterRankIdsPassN(srcIds, srcRank, counts, dstIds, dstRank, shift, mask, at, end);
        if (slice.due()) yield;
      }
      srcIds = dstIds;
      srcRank = dstRank;
    }
  }

  /**
   * Rows into partition order: an LSD radix on the partition rank in digits of at most 9 bits
   * (one pass up to 512 partitions, reusing `starts` without recounting), stable, so a partition
   * keeps arrival order. The first key's words travel with the ids, so a partition's sort reads
   * them in place (`radix.loA`, `radix.hiA`) instead of gathering them by row id.
   */
  *#byRank(
    ids: Int32Array,
    starts: Int32Array,
    rankOf: Int32Array,
    groups: number,
    radix: RadixBuffers,
    slice: Slice,
  ): SlicedJob<void> {
    const n = this.rows;
    const { gids, keys } = this.#heldArrays;
    const first = keys[0];
    if (groups === 1) {
      for (let at = 0; at < n; at += SORT_CHUNK_ROWS) {
        const end = Math.min(at + SORT_CHUNK_ROWS, n);
        fillIdentityIds(ids, at, end);
        if (first !== undefined) {
          radix.loA.set(first.lo.subarray(at, end), at);
          radix.hiA.set(first.hi.subarray(at, end), at);
        }
        if (slice.due()) yield;
      }
      return;
    }
    const counts = radix.counts;
    if (groups <= RANK_DIRECT_MAX && first !== undefined) {
      counts.set(starts.subarray(0, groups + 1));
      const fLo = first.lo;
      const fHi = first.hi;
      const loA = radix.loA;
      const hiA = radix.hiA;
      for (let at = 0; at < n; at += SORT_CHUNK_ROWS) {
        scatterIdsAndFirstDirect(
          gids,
          rankOf,
          counts,
          ids,
          loA,
          hiA,
          fLo,
          fHi,
          at,
          Math.min(at + SORT_CHUNK_ROWS, n),
        );
        if (slice.due()) yield;
      }
      return;
    }
    const width = Math.max(1, Math.ceil(Math.log2(Math.max(2, groups))));
    const passes = Math.ceil(width / RANK_BITS);
    const bits = Math.ceil(width / passes);
    const mask = (1 << bits) - 1;
    // Sets: Y = (ids, loA, hiA, rankA), the result; X = (idsB, loB, hiB, rankB).
    const Y = { ids, lo: radix.loA, hi: radix.hiA, rank: radix.rankA };
    const X = { ids: radix.idsB, lo: radix.loB, hi: radix.hiB, rank: radix.rankB };
    let source: typeof Y | null = null;
    for (let pass = 0; pass < passes; pass++) {
      const shift = pass * bits;
      const dest = (passes - 1 - pass) % 2 === 0 ? Y : X;
      counts.fill(0, 0, mask + 2);
      for (let at = 0; at < n; at += SORT_CHUNK_ROWS) {
        const end = Math.min(at + SORT_CHUNK_ROWS, n);
        if (source === null) countRankPass0(gids, rankOf, counts, shift, mask, at, end);
        else countRankPassN(source.rank, counts, shift, mask, at, end);
        if (slice.due()) yield;
      }
      for (let d = 0; d <= mask; d++) counts[d + 1] = (counts[d + 1] ?? 0) + (counts[d] ?? 0);
      for (let at = 0; at < n; at += SORT_CHUNK_ROWS) {
        const end = Math.min(at + SORT_CHUNK_ROWS, n);
        if (source === null) {
          if (first !== undefined)
            scatterRankAllPass0(
              gids,
              rankOf,
              first.lo,
              first.hi,
              counts,
              dest.ids,
              dest.rank,
              dest.lo,
              dest.hi,
              shift,
              mask,
              at,
              end,
            );
          else scatterRankIdsPass0(gids, rankOf, counts, dest.ids, dest.rank, shift, mask, at, end);
        } else {
          scatterRankAllPassN(
            source.ids,
            source.rank,
            source.lo,
            source.hi,
            counts,
            dest.ids,
            dest.rank,
            dest.lo,
            dest.hi,
            shift,
            mask,
            at,
            end,
          );
        }
        if (slice.due()) yield;
      }
      source = dest;
    }
  }

  /**
   * Orders `ids[s … e)` (one partition) by every key and marks its peer breaks: the first key
   * through `msdWords` (skipped when the rows already arrive in order), NULLs by a stable pass
   * on the header, then runs equal on the first key ordered by the others.
   */
  *#sortRange(
    ids: Int32Array,
    breaks: Uint8Array,
    s: number,
    e: number,
    radix: RadixBuffers,
    slice: Slice,
  ): SlicedJob<void> {
    const m = e - s;
    if (m <= 0) return;
    breaks[s] = 1;
    const keys = this.#heldArrays.keys;
    const key = keys[0];
    if (key === undefined) return;
    if (m === 1) return;
    const { idsA: ia, loA: la, hiA: ha } = radix;
    const header = key.header;
    // Check directly on ids/la/ha without copying when already in order.
    const sorted = isSortedRange(ids, la, ha, header, s, e);
    if (!sorted) {
      ia.set(ids.subarray(s, e), s);
      let from = s;
      if (header !== null) {
        // NULLs first or last: a stable pass on the header, then each segment by its words.
        const counts = radix.counts;
        counts.fill(0, 0, 4);
        for (let i = s; i < e; i++) {
          const d = header[ia[i] ?? 0] ?? 1;
          counts[d + 1] = (counts[d + 1] ?? 0) + 1;
        }
        for (let d = 0; d < 3; d++) counts[d + 1] = (counts[d + 1] ?? 0) + (counts[d] ?? 0);
        const segments = [s + (counts[1] ?? 0), s + (counts[2] ?? 0), e];
        for (let i = s; i < e; i++) {
          const id = ia[i] ?? 0;
          const d = header[id] ?? 0;
          const at = s + (counts[d] ?? 0);
          counts[d] = (counts[d] ?? 0) + 1;
          radix.idsB[at] = id;
          radix.loB[at] = la[i] ?? 0;
          radix.hiB[at] = ha[i] ?? 0;
        }
        ia.set(radix.idsB.subarray(s, e), s);
        la.set(radix.loB.subarray(s, e), s);
        ha.set(radix.hiB.subarray(s, e), s);
        for (const end of segments) {
          yield* msdWords(radix, from, end, slice);
          from = end;
        }
      } else yield* msdWords(radix, s, e, slice);
      ids.set(ia.subarray(s, e), s);
    }
    if (keys.length === 1) {
      markBreaksSortedWords(ids, breaks, la, ha, header, s, e);
      return;
    }
    // Peer breaks and ties: a run equal on the first key is ordered by the others.
    yield* peerBreaksJob(
      ids,
      breaks,
      la,
      ha,
      header,
      radix.idsB,
      s,
      e,
      (a, b) => this.#compare(a, b, 1),
      slice,
    );
  }

  /** Frees the sort's arrays (after the window took the rows). */
  releaseSort(): void {
    this.#sortWork?.release();
    this.#sortWork = null;
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.releaseSort();
    this.store.close();
    this.#parts.close();
    this.#arrays.release();
  }
}

/** Bits of a partition-rank digit (`#byRank`): 1 pass up to 512 partitions. */
const RANK_BITS = 9;
const RANK_DIRECT_MAX = 1 << RANK_BITS;
const SORT_CHUNK_ROWS = SLICE_ROWS * 4;

/** Maximum `topK` bound eligible for the streaming per-partition `GroupedTopK` fast path. */
export const TOP_K_FAST_MAX = 1024;
/** Maximum estimated candidate count (`groups * k`) kept in `GroupedTopK` before switching to `GroupedRows`. */
export const TOP_K_GROUP_BUDGET = 16_384;

function fillIdentityIds(ids: Int32Array, from: number, to: number): void {
  for (let i = from; i < to; i++) ids[i] = i;
}

function countPartitionsChunk(
  gids: Int32Array,
  rankOf: Int32Array,
  starts: Int32Array,
  from: number,
  to: number,
): void {
  for (let i = from; i < to; i++) {
    const r = (rankOf[gids[i] ?? 0] ?? 0) + 1;
    starts[r] = (starts[r] ?? 0) + 1;
  }
}

function scatterIdsDirectChunk(
  gids: Int32Array,
  rankOf: Int32Array,
  counts: Int32Array,
  ids: Int32Array,
  from: number,
  to: number,
): void {
  for (let i = from; i < to; i++) {
    const r = rankOf[gids[i] ?? 0] ?? 0;
    const at = counts[r] ?? 0;
    counts[r] = at + 1;
    ids[at] = i;
  }
}

function scatterIdsAndFirstDirect(
  gids: Int32Array,
  rankOf: Int32Array,
  counts: Int32Array,
  ids: Int32Array,
  loA: Uint32Array,
  hiA: Uint32Array,
  fLo: Uint32Array,
  fHi: Uint32Array,
  from: number,
  to: number,
): void {
  for (let i = from; i < to; i++) {
    const r = rankOf[gids[i] ?? 0] ?? 0;
    const at = counts[r] ?? 0;
    counts[r] = at + 1;
    ids[at] = i;
    loA[at] = fLo[i] ?? 0;
    hiA[at] = fHi[i] ?? 0;
  }
}

function countRankPass0(
  gids: Int32Array,
  rankOf: Int32Array,
  counts: Int32Array,
  shift: number,
  mask: number,
  from: number,
  to: number,
): void {
  for (let i = from; i < to; i++) {
    const d = ((rankOf[gids[i] ?? 0] ?? 0) >>> shift) & mask;
    counts[d + 1] = (counts[d + 1] ?? 0) + 1;
  }
}

function countRankPassN(
  srcRank: Uint32Array,
  counts: Int32Array,
  shift: number,
  mask: number,
  from: number,
  to: number,
): void {
  for (let i = from; i < to; i++) {
    const d = ((srcRank[i] ?? 0) >>> shift) & mask;
    counts[d + 1] = (counts[d + 1] ?? 0) + 1;
  }
}

function scatterRankIdsPass0(
  gids: Int32Array,
  rankOf: Int32Array,
  counts: Int32Array,
  dstIds: Int32Array,
  dstRank: Uint32Array,
  shift: number,
  mask: number,
  from: number,
  to: number,
): void {
  for (let i = from; i < to; i++) {
    const r = rankOf[gids[i] ?? 0] ?? 0;
    const d = (r >>> shift) & mask;
    const at = counts[d] ?? 0;
    counts[d] = at + 1;
    dstIds[at] = i;
    dstRank[at] = r;
  }
}

function scatterRankIdsPassN(
  srcIds: Int32Array,
  srcRank: Uint32Array,
  counts: Int32Array,
  dstIds: Int32Array,
  dstRank: Uint32Array,
  shift: number,
  mask: number,
  from: number,
  to: number,
): void {
  for (let i = from; i < to; i++) {
    const r = srcRank[i] ?? 0;
    const d = (r >>> shift) & mask;
    const at = counts[d] ?? 0;
    counts[d] = at + 1;
    dstIds[at] = srcIds[i] ?? 0;
    dstRank[at] = r;
  }
}

function scatterRankAllPass0(
  gids: Int32Array,
  rankOf: Int32Array,
  fLo: Uint32Array,
  fHi: Uint32Array,
  counts: Int32Array,
  dstIds: Int32Array,
  dstRank: Uint32Array,
  dstLo: Uint32Array,
  dstHi: Uint32Array,
  shift: number,
  mask: number,
  from: number,
  to: number,
): void {
  for (let i = from; i < to; i++) {
    const r = rankOf[gids[i] ?? 0] ?? 0;
    const d = (r >>> shift) & mask;
    const at = counts[d] ?? 0;
    counts[d] = at + 1;
    dstIds[at] = i;
    dstRank[at] = r;
    dstLo[at] = fLo[i] ?? 0;
    dstHi[at] = fHi[i] ?? 0;
  }
}

function scatterRankAllPassN(
  srcIds: Int32Array,
  srcRank: Uint32Array,
  srcLo: Uint32Array,
  srcHi: Uint32Array,
  counts: Int32Array,
  dstIds: Int32Array,
  dstRank: Uint32Array,
  dstLo: Uint32Array,
  dstHi: Uint32Array,
  shift: number,
  mask: number,
  from: number,
  to: number,
): void {
  for (let i = from; i < to; i++) {
    const r = srcRank[i] ?? 0;
    const d = (r >>> shift) & mask;
    const at = counts[d] ?? 0;
    counts[d] = at + 1;
    dstIds[at] = srcIds[i] ?? 0;
    dstRank[at] = r;
    dstLo[at] = srcLo[i] ?? 0;
    dstHi[at] = srcHi[i] ?? 0;
  }
}

function isSortedRange(
  ids: Int32Array,
  la: Uint32Array,
  ha: Uint32Array,
  header: Uint8Array | null,
  s: number,
  e: number,
): boolean {
  if (header === null) {
    for (let i = s + 1; i < e; i++) {
      const h = ha[i] ?? 0;
      const p = ha[i - 1] ?? 0;
      if (h < p || (h === p && (la[i] ?? 0) < (la[i - 1] ?? 0))) return false;
    }
    return true;
  }
  for (let i = s + 1; i < e; i++) {
    const x = header[ids[i] ?? 0] ?? 1;
    const y = header[ids[i - 1] ?? 0] ?? 1;
    if (x !== y) {
      if (x < y) return false;
      continue;
    }
    const h = ha[i] ?? 0;
    const p = ha[i - 1] ?? 0;
    if (h < p || (h === p && (la[i] ?? 0) < (la[i - 1] ?? 0))) return false;
  }
  return true;
}

function markBreaksSortedWords(
  ids: Int32Array,
  breaks: Uint8Array,
  la: Uint32Array,
  ha: Uint32Array,
  header: Uint8Array | null,
  s: number,
  e: number,
): void {
  if (header === null) {
    for (let i = s + 1; i < e; i++) {
      breaks[i] = la[i] === la[i - 1] && ha[i] === ha[i - 1] ? 0 : 1;
    }
    return;
  }
  for (let i = s + 1; i < e; i++) {
    breaks[i] =
      la[i] === la[i - 1] && ha[i] === ha[i - 1] && header[ids[i] ?? 0] === header[ids[i - 1] ?? 0]
        ? 0
        : 1;
  }
}

function markBreaksOrderedKey(
  ids: Int32Array,
  breaks: Uint8Array,
  lo: Uint32Array,
  hi: Uint32Array,
  header: Uint8Array | null,
  s: number,
  e: number,
): void {
  breaks[s] = 1;
  const prev = ids[s] ?? 0;
  if (header === null) {
    let pLo = lo[prev] ?? 0;
    let pHi = hi[prev] ?? 0;
    for (let i = s + 1; i < e; i++) {
      const cur = ids[i] ?? 0;
      const cLo = lo[cur] ?? 0;
      const cHi = hi[cur] ?? 0;
      breaks[i] = cLo === pLo && cHi === pHi ? 0 : 1;
      pLo = cLo;
      pHi = cHi;
    }
    return;
  }
  let pHdr = header[prev] ?? 0;
  let pLo = lo[prev] ?? 0;
  let pHi = hi[prev] ?? 0;
  for (let i = s + 1; i < e; i++) {
    const cur = ids[i] ?? 0;
    const cHdr = header[cur] ?? 0;
    const cLo = lo[cur] ?? 0;
    const cHi = hi[cur] ?? 0;
    breaks[i] = cHdr === pHdr && cLo === pLo && cHi === pHi ? 0 : 1;
    pHdr = cHdr;
    pLo = cLo;
    pHi = cHi;
  }
}

/** Normalized words for one ORDER BY key value (ascending order in `(hdr, hi, lo)`). */
function normalizeOne(
  vector: Vector,
  row: number,
  desc: boolean,
  nullHeader: number,
  out: { hdr: number; hi: number; lo: number },
): void {
  const flat =
    vector.form === "flat" ? vector : vector.form === "constant" ? vector.value : vector.dictionary;
  const slot =
    vector.form === "flat" ? row : vector.form === "constant" ? 0 : (vector.codes[row] ?? 0);
  const valid =
    (vector.form !== "dictionary" ||
      vector.validity === null ||
      ((vector.validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) &&
    (flat.validity === null || ((flat.validity[slot >>> 5] ?? 0) & (1 << (slot & 31))) !== 0);
  if (!valid) {
    out.hdr = nullHeader;
    out.hi = 0;
    out.lo = 0;
    return;
  }
  const data = flat.data;
  let h = 0;
  let l: number;
  switch (data.layout) {
    case "i32":
      l = ((data.values[slot] ?? 0) ^ 0x8000_0000) >>> 0;
      break;
    case "bool":
      l = data.values[slot] ?? 0;
      break;
    case "int64": {
      const values = data.values;
      if (values.repr === "safe") {
        const value = values.values[slot] ?? 0;
        if (value >= 0 && value < 4_294_967_296) {
          h = 0x8000_0000;
          l = value >>> 0;
        } else {
          const high = Math.floor(value / 4_294_967_296);
          h = ((high >>> 0) ^ 0x8000_0000) >>> 0;
          l = (value - high * 4_294_967_296) >>> 0;
        }
      } else {
        const words = wordsOf(values.values);
        h = ((words[slot * 2 + 1] ?? 0) ^ 0x8000_0000) >>> 0;
        l = (words[slot * 2] ?? 0) >>> 0;
      }
      break;
    }
    case "f64":
    case "f32": {
      const value = data.values[slot] ?? 0;
      f64[0] = value !== value ? Number.NaN : value === 0 ? 0 : value;
      h = f64Words[1] ?? 0;
      l = f64Words[0] ?? 0;
      if (h >= 0x8000_0000) {
        h = ~h >>> 0;
        l = ~l >>> 0;
      } else h = (h | 0x8000_0000) >>> 0;
      break;
    }
    default:
      throw new TypeError(`No grouped top-k key for ${data.layout}`);
  }
  if (desc) {
    h = ~h >>> 0;
    l = ~l >>> 0;
  }
  out.hdr = 1;
  out.hi = h;
  out.lo = l;
}

/**
 * Whether `v` sorts after the threshold `t` (or ties it, with `orEqual`). Exact for int32 values
 * and for safe-integer NUMERIC coefficients of one scale.
 */
function sortsAfter(v: number, t: number, desc: boolean, orEqual: boolean): boolean {
  return desc ? (orEqual ? v <= t : v < t) : orEqual ? v >= t : v > t;
}

/** `sortsAfter` for float64 in the order `normalizeOne` gives it: NaN greatest, −0 equal to 0. */
function floatSortsAfter(v: number, t: number, desc: boolean, orEqual: boolean): boolean {
  if (desc) return orEqual ? t !== t || v <= t : v < t || (t !== t && v === v);
  return orEqual ? (t === t ? !(v < t) : v !== v) : t === t && !(v <= t);
}

/** Exact non-safe or special decimal value stored for a surviving `GroupedTopK` candidate. */
interface ExactDecimal {
  readonly special: number;
  readonly coeff: bigint;
  readonly scale: number;
  readonly bytes: number;
}

/** PostgreSQL special ordering (ASC): -Infinity(3) < finite(0) < +Infinity(2) < NaN(1). */
function decimalSpecialRank(special: number): number {
  if (special === 0) return 1;
  if (special === 3) return 0;
  if (special === 2) return 2;
  return 3;
}

function compareExactDecimals(
  aSpecial: number,
  aCoeff: bigint,
  aScale: number,
  bSpecial: number,
  bCoeff: bigint,
  bScale: number,
  desc: boolean,
): number {
  let ord: number;
  if (aSpecial !== 0 || bSpecial !== 0) {
    const ra = decimalSpecialRank(aSpecial);
    const rb = decimalSpecialRank(bSpecial);
    ord = ra < rb ? -1 : ra > rb ? 1 : 0;
  } else if (aScale === bScale) {
    ord = aCoeff < bCoeff ? -1 : aCoeff > bCoeff ? 1 : 0;
  } else {
    ord = compareDecimals(
      { coefficient: aCoeff, scale: aScale },
      { coefficient: bCoeff, scale: bScale },
    );
  }
  return desc ? -ord : ord;
}

/** Scratch slot for one normalized or decimal key in `GroupedTopK`. */
interface TopKKeySlot {
  hdr: number;
  hi: number;
  lo: number;
  /** >= 0 when finite & safe (`decSafe` holds exact safe integer coeff); -1 when `decExact` holds it. */
  decScale: number;
  decSafe: number;
  decSpecial: number;
  decCoeff: bigint;
  decExactScale: number;
}

/** Per-order-key arrays owned by `GroupedTopK`. */
interface TopKKeyArrays {
  readonly isDecimal: boolean;
  readonly desc: boolean;
  readonly hi: Uint32Array;
  readonly lo: Uint32Array;
  readonly hdr: Uint8Array;
  readonly decScale: Int32Array | null;
  readonly decSafe: Float64Array | null;
  readonly decExact: Map<number, ExactDecimal> | null;
}

const POW10_SAFE = [
  1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
] as const;

/**
 * Exact comparison of two finite safe-integer decimals `(av * 10^-aScale)` vs `(bv * 10^-bScale)`
 * without allocating `BigInt`s when scaling fits in `Number.MAX_SAFE_INTEGER`. Returns `null` if
 * scaling would overflow 53 bits, letting callers fall back to `compareExactDecimals`.
 */
function compareSafeDecimals(
  av: number,
  aScale: number,
  bv: number,
  bScale: number,
  desc: boolean,
): number | null {
  if (aScale === bScale) {
    if (av === bv) return 0;
    return desc ? (av > bv ? -1 : 1) : av < bv ? -1 : 1;
  }
  if ((av >= 0 && bv < 0) || (av < 0 && bv >= 0)) {
    return desc ? (av > bv ? -1 : 1) : av < bv ? -1 : 1;
  }
  const diff = aScale - bScale;
  if (diff > 0) {
    if (diff >= POW10_SAFE.length) return null;
    const pow = POW10_SAFE[diff] ?? 0;
    const scaled = bv * pow;
    if (Math.abs(scaled) > Number.MAX_SAFE_INTEGER) return null;
    if (av === scaled) return 0;
    return desc ? (av > scaled ? -1 : 1) : av < scaled ? -1 : 1;
  }
  const adiff = -diff;
  if (adiff >= POW10_SAFE.length) return null;
  const pow = POW10_SAFE[adiff] ?? 0;
  const scaled = av * pow;
  if (Math.abs(scaled) > Number.MAX_SAFE_INTEGER) return null;
  if (scaled === bv) return 0;
  return desc ? (scaled > bv ? -1 : 1) : scaled < bv ? -1 : 1;
}

function readDecimalKey(vector: Vector, row: number, nullHeader: number, out: TopKKeySlot): void {
  const flat =
    vector.form === "flat"
      ? vector
      : vector.form === "dictionary"
        ? vector.dictionary
        : vector.value;
  const slot =
    vector.form === "constant" ? 0 : vector.form === "dictionary" ? (vector.codes[row] ?? 0) : row;
  const valid =
    (vector.form === "constant" ||
      vector.validity === null ||
      ((vector.validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) &&
    (flat.validity === null || ((flat.validity[slot >>> 5] ?? 0) & (1 << (slot & 31))) !== 0);
  if (!valid) {
    out.hdr = nullHeader;
    out.decScale = -1;
    out.decSafe = 0;
    out.decSpecial = 0;
    out.decCoeff = 0n;
    out.decExactScale = 0;
    return;
  }
  const data = flat.data as DecimalData;
  const special = specialAt(data, slot);
  const scale = scaleAt(data, slot);
  out.hdr = 1;
  if (special === 0 && scale >= 0 && data.coefficients.repr === "safe") {
    out.decScale = scale;
    out.decSafe = data.coefficients.values[slot] ?? 0;
    out.decSpecial = 0;
    out.decCoeff = 0n;
    out.decExactScale = scale;
  } else {
    out.decScale = -1;
    out.decSafe = 0;
    out.decSpecial = special;
    out.decCoeff = special === 0 ? coefficientAt(data, slot) : 0n;
    out.decExactScale = scale;
  }
}

/** Result of `GroupedTopK.planEmit()`: surviving row ids, their ranks, and partition boundaries. */
export interface GroupedTopKPlan {
  readonly ids: Int32Array;
  readonly ranks: Float64Array;
  readonly starts: Int32Array;
  readonly groupOf: Int32Array;
  readonly totalOut: number;
}

/** Per-partition thresholds and fill state of `GroupedTopK`, one slot per partition id. */
interface TopKGroupState {
  /** 0: not full; 1: full, non-fast threshold (NULL/special/non-safe); 2: full, fast threshold. */
  full: Uint8Array;
  distinct: Uint32Array;
  /** Length of the already-sorted prefix in `#pRows[g]` (buffered mode, `k > 16`). */
  sortedLen: Uint32Array;
  /** Batch-stamp marking whether group `g` was already recorded in `undoTouched` this batch. */
  touchGen: Uint32Array;
  /** 1 while group `g` is waiting in `#flushQueue` for cooperative flushing (buffered mode). */
  flushQueued: Uint8Array;
  threshHdr: Uint8Array;
  threshHi: Uint32Array;
  threshLo: Uint32Array;
  threshI32: Int32Array;
  threshF64: Float64Array;
  threshScale: Int32Array;
}

/**
 * Charged bytes of one `TopKGroupState` slot: 30-38 bytes of typed arrays plus V8 per-group JS
 * array (`#pRows[g]`) and partition-table overhead (~98-106 bytes) so 200k-group shapes stay
 * accurately charged.
 */
const GROUP_STATE_BYTES = 136;
/** Charged bytes of per-batch scratch (`gids`, `accept`, `keep`, `keepGids`, flat dense undo log). */
const TOP_K_SCRATCH_BYTES = BATCH_ROWS * 34;

/** Charged bytes per candidate slot in `#pRows` JS arrays (not duplicated during compaction). */
const PROWS_SLOT_BYTES = 8;

/** Key arrays for `cap` candidates, charged `chargeBytes`; null when the grant refuses. */
function allocTopKKeys(
  orderBy: readonly SortColumn[],
  keyIsDecimal: readonly boolean[],
  cap: number,
  charge: ByteCharge,
  chargeBytes: number,
  copy?: (idx: number, dst: TopKKeyArrays) => void,
  reuseExact?: readonly (Map<number, ExactDecimal> | null)[],
): TopKKeyArrays[] | null {
  if (!charge.allocate(chargeBytes)) return null;
  return orderBy.map((o, idx) => {
    const isDecimal = keyIsDecimal[idx] === true;
    const dst: TopKKeyArrays = isDecimal
      ? {
          isDecimal: true,
          desc: o.direction === "desc",
          hi: new Uint32Array(0),
          lo: new Uint32Array(0),
          hdr: new Uint8Array(cap),
          decScale: new Int32Array(cap),
          decSafe: new Float64Array(cap),
          decExact: reuseExact?.[idx] ?? new Map<number, ExactDecimal>(),
        }
      : {
          isDecimal: false,
          desc: o.direction === "desc",
          hi: new Uint32Array(cap),
          lo: new Uint32Array(cap),
          hdr: new Uint8Array(cap),
          decScale: null,
          decSafe: null,
          decExact: null,
        };
    copy?.(idx, dst);
    return dst;
  });
}

/** The buffers `allocTopKKeys` allocated for `keys` (an empty array owns nothing). */
function topKKeyViews(keys: readonly TopKKeyArrays[]): ArrayBufferView[] {
  const views: ArrayBufferView[] = [];
  for (const k of keys) {
    views.push(k.hdr, k.hi, k.lo);
    if (k.decScale !== null) views.push(k.decScale);
    if (k.decSafe !== null) views.push(k.decSafe);
  }
  return views;
}

function readStoredDec(k: TopKKeyArrays, rowId: number, scale: number): [number, bigint, number] {
  if (scale >= 0) return [0, BigInt(k.decSafe?.[rowId] ?? 0), scale];
  const ex = k.decExact?.get(rowId);
  return ex === undefined ? [0, 0n, scale] : [ex.special, ex.coeff, ex.scale];
}

/**
 * Streaming per-partition bounded top-K for `ROW_NUMBER() <= k`, `RANK() <= k`, and
 * `DENSE_RANK() <= k`.
 * Maintains each partition's k-th threshold in flat typed arrays so rejected rows never copy
 * payload columns or allocate key bytes. Everything is charged; on grant refusal `add()` returns
 * false and the window falls back cleanly to `GroupTopKOperator` or `SortOperator`.
 */
/** Inserts `value` at `idx` in `list` without allocating a temporary array as `splice` does. */
function insertAt(list: number[], idx: number, value: number): void {
  let i = list.length;
  list.push(value);
  while (i > idx) {
    list[i] = list[i - 1] ?? 0;
    i--;
  }
  list[idx] = value;
}

export class GroupedTopK {
  store: ColumnStore;
  rowsIn = 0;
  rejected = 0;
  compactions = 0;
  #storedRows = 0;
  #evicted = 0;
  #evictedBeforeCompact = 0;
  #prevCheckEvicted = 0;
  #prevCheckRejected = 0;
  #compactFailed = false;
  #chargedBytes = 0;
  #partBytes = 0;
  readonly charge: ByteCharge;
  #keyCap = 0;
  #keys: TopKKeyArrays[];
  /** Flat charged intrusive peer links for `dense_rank` (zero per-value JS bucket arrays). */
  #peerNext: Int32Array = new Int32Array(0);
  #peerTail: Int32Array = new Int32Array(0);
  #peerCount: Int32Array = new Int32Array(0);
  #decExactBytes = 0;
  #groupCap = 0;
  #groupState: TopKGroupState;
  /** Per-partition candidate rowIds (for `dense_rank`, sorted distinct representatives `<= k`). */
  readonly #pRows: number[][] = [];
  /**
   * Buffered-merge mode (`k > 64`): accepted rows append in O(1) to `#pRows[g]` past `sortedLen[g]`
   * and merge-trim every `#bufCap` rows in O(log k) amortized, avoiding O(k) front-insert shifts on
   * reversed input.
   */
  readonly #useBuffered: boolean;
  readonly #bufCap: number;
  #dirtyCount = 0;
  #batchGen = 1;
  readonly #flushTail: number[] = [];
  readonly #flushMerge: number[] = [];
  readonly #flushQueue: number[] = [];
  /** Diagnostic counter of stored-key comparisons during `dense_rank` insertion (O(N log k)). */
  denseComparisons = 0;
  /** Whether the last `shouldSwitchToGroupedRows` decision was based on definitive evidence (known size, anti-sorted stream, or exact decimals) rather than an unknown-size retention guess. */
  lockGroupedSwitch = false;
  readonly #parts: PartitionMap;
  readonly #batchScratch: {
    gids: Int32Array;
    accept: Uint16Array;
    keep: Uint16Array;
    keepGids: Int32Array;
    undoKind: Uint8Array;
    undoA: Int32Array;
    undoB: Int32Array;
    undoTouched: Int32Array;
  };
  /** `planEmit`'s arrays (`ranks` is lent to result batches) and their charge. */
  #emitWork: ArrayBufferView[] = [];
  #emitBytes = 0;
  /**
   * The one owner of every buffer above: closing detaches them all in a single transfer rather
   * than one per set. A set that is replaced is retired on its own (`#retire`), and the owner
   * re-listed (`#reown`); the owner it replaces is dropped unreleased, its buffers all accounted
   * for by those two.
   */
  #owned: WindowOwner<object>;
  #closed = false;
  readonly #storeCanGrowInChunk: boolean;
  readonly #isRank: boolean;
  readonly #isDenseRank: boolean;
  readonly #useDensePeers: boolean;
  readonly #keepTies: boolean;
  readonly #keyIsDecimal: readonly boolean[];
  readonly #keyArrayBytes: number;
  readonly #keyRowBytes: number;
  readonly #key0Desc: boolean;
  readonly #key0NullHdr: number;
  readonly #key0Layout: "i32" | "f64" | "decimal" | "other";
  readonly #hasDecimalKey: boolean;
  readonly #fixedPerRow: number;
  readonly #tmpKey: TopKKeySlot = {
    hdr: 1,
    hi: 0,
    lo: 0,
    decScale: -1,
    decSafe: 0,
    decSpecial: 0,
    decCoeff: 0n,
    decExactScale: 0,
  };
  readonly #tmpTuple: TopKKeySlot[];

  constructor(
    readonly types: readonly PhysicalType[],
    partitionBy: readonly number[],
    readonly orderBy: readonly SortColumn[],
    readonly k: number,
    readonly ranking: "rank" | "row_number" | "dense_rank",
    rawCharge: ByteCharge,
    partitionRead = true,
  ) {
    const charge: ByteCharge = {
      allocate: (bytes: number): boolean => {
        if (!rawCharge.allocate(bytes)) return false;
        this.#chargedBytes += bytes;
        return true;
      },
      free: (bytes: number): void => {
        this.#chargedBytes = Math.max(0, this.#chargedBytes - bytes);
        rawCharge.free(bytes);
      },
    };
    this.charge = charge;
    const partCharge: ByteCharge = {
      allocate: (bytes: number): boolean => {
        if (!charge.allocate(bytes)) return false;
        this.#partBytes += bytes;
        return true;
      },
      free: (bytes: number): void => {
        this.#partBytes = Math.max(0, this.#partBytes - bytes);
        charge.free(bytes);
      },
    };
    this.#parts = new PartitionMap(types, partitionBy, partCharge, partitionRead);
    this.#storeCanGrowInChunk = this.#parts.storeTypes.some(
      (t) =>
        t.kind !== "bool" &&
        t.kind !== "int32" &&
        t.kind !== "date" &&
        t.kind !== "float32" &&
        t.kind !== "float64" &&
        t.kind !== "uuid",
    );
    this.#isRank = ranking === "rank";
    this.#isDenseRank = ranking === "dense_rank";
    this.#useDensePeers = this.#isDenseRank && orderBy.length > 0;
    this.#useBuffered = k > 64 && orderBy.length > 0;
    this.#bufCap = Math.max(8, Math.min(64, k >>> 2));
    this.#keepTies = this.#isRank || this.#isDenseRank;
    this.#keyIsDecimal = orderBy.map((o) => types[o.column]?.kind === "decimal");
    this.#hasDecimalKey = this.#keyIsDecimal.some(Boolean);
    this.#fixedPerRow = this.#parts.storeTypes.reduce(
      (sum, t) =>
        sum +
        (t.kind === "bool"
          ? 1
          : t.kind === "int32" || t.kind === "float32" || t.kind === "date"
            ? 4
            : t.kind === "int64" || t.kind === "float64" || t.kind === "timestamp"
              ? 8
              : t.kind === "text" || t.kind === "bytes"
                ? 4
                : 16),
      0,
    );
    let keyArrayBytes = this.#useDensePeers ? 12 : 0;
    for (const isDec of this.#keyIsDecimal) keyArrayBytes += isDec ? 13 : 9;
    this.#keyArrayBytes = keyArrayBytes;
    this.#keyRowBytes = keyArrayBytes + PROWS_SLOT_BYTES;
    const k0 = orderBy[0];
    this.#key0Desc = k0?.direction === "desc";
    this.#key0NullHdr = k0?.nulls === "first" ? 0 : 2;
    const k0Type = k0 === undefined ? undefined : types[k0.column];
    this.#key0Layout =
      k0Type?.kind === "int32" || k0Type?.kind === "date"
        ? "i32"
        : k0Type?.kind === "float64"
          ? "f64"
          : k0Type?.kind === "decimal"
            ? "decimal"
            : "other";
    this.#tmpTuple = orderBy.map(() => ({
      hdr: 1,
      hi: 0,
      lo: 0,
      decScale: -1,
      decSafe: 0,
      decSpecial: 0,
      decCoeff: 0n,
      decExactScale: 0,
    }));

    if (!charge.allocate(TOP_K_SCRATCH_BYTES)) throw new RangeError("GroupedTopK scratch refused");
    this.#batchScratch = {
      gids: new Int32Array(BATCH_ROWS),
      accept: new Uint16Array(BATCH_ROWS),
      keep: new Uint16Array(BATCH_ROWS),
      keepGids: new Int32Array(BATCH_ROWS),
      undoKind: new Uint8Array(BATCH_ROWS * 2),
      undoA: new Int32Array(BATCH_ROWS * 2),
      undoB: new Int32Array(BATCH_ROWS * 2),
      undoTouched: new Int32Array(BATCH_ROWS),
    };

    this.store = new ColumnStore(this.#parts.storeTypes, charge);
    this.#keys = orderBy.map((o, idx) => ({
      isDecimal: this.#keyIsDecimal[idx] === true,
      desc: o.direction === "desc",
      hi: new Uint32Array(0),
      lo: new Uint32Array(0),
      hdr: new Uint8Array(0),
      decScale: this.#keyIsDecimal[idx] === true ? new Int32Array(0) : null,
      decSafe: this.#keyIsDecimal[idx] === true ? new Float64Array(0) : null,
      decExact: this.#keyIsDecimal[idx] === true ? new Map<number, ExactDecimal>() : null,
    }));
    this.#groupState = {
      full: new Uint8Array(0),
      distinct: new Uint32Array(0),
      sortedLen: new Uint32Array(0),
      touchGen: new Uint32Array(0),
      flushQueued: new Uint8Array(0),
      threshHdr: new Uint8Array(0),
      threshHi: new Uint32Array(0),
      threshLo: new Uint32Array(0),
      threshI32: new Int32Array(0),
      threshF64: new Float64Array(0),
      threshScale: new Int32Array(0),
    };
    this.#owned = this.#reown();
    if (this.#parts.part === null) {
      if (!this.#reserveGroups(1)) {
        this.close();
        throw new RangeError("GroupedTopK initial group refused");
      }
      this.#parts.groups = 1;
      this.#pRows.push([]);
    }
  }

  get skippedPartition(): boolean {
    return this.#parts.skipped;
  }

  /** Live rows currently retained across all partitions (`<= groups * k` plus ties). */
  get liveRows(): number {
    return this.#storedRows - this.#evicted;
  }

  /** Total bytes currently charged by this `GroupedTopK` instance on its grant. */
  get chargedBytes(): number {
    return this.#chargedBytes;
  }

  /** Number of evicted (dead) rows currently occupying slots in `store` and `#keys`. */
  get evicted(): number {
    return this.#evicted;
  }

  /** Whether flushing pending buffered tails and/or compacting dead rows can free space. */
  get canCompact(): boolean {
    return this.#evicted > 0 || this.#dirtyCount > 0;
  }

  /** Whether buffered groups are queued for cooperative flushing via `flushPendingJob`. */
  get hasPendingFlushes(): boolean {
    return this.#flushQueue.length > 0;
  }

  /**
   * Whether dead evicted rows have reached the amortized compaction floor (`>= 16,384` dead rows,
   * aligned to one `ColumnStore` chunk so small-k streams never allocate a second chunk or grow
   * key arrays to 32k before compacting, and `evicted * 2 >= liveRows`, or `evicted * 10 >= liveRows`
   * once charged bytes approach half of `roomBytes` so copy-compaction runs while it still fits).
   * For tiny live sets with harmonic O(k log N) evictions over > 65k rows, allows one initial
   * compaction at `compactions === 0`.
   */
  needsCompaction(roomBytes = 0): boolean {
    if (this.#compactFailed) return false;
    if (this.#evicted === 0) {
      return (
        this.#dirtyCount >= 16_384 && roomBytes > 0 && this.#chargedBytes * 2 >= roomBytes * 0.75
      );
    }
    const live = this.liveRows;
    if (this.#evicted >= 16_384) {
      if (this.#evicted * 2 >= live) return true;
      return (
        roomBytes > 0 && this.#chargedBytes * 2 >= roomBytes * 0.8 && this.#evicted * 10 >= live
      );
    }
    return this.compactions === 0 && this.rowsIn >= 65_536 && this.#evicted >= live * 2;
  }

  /**
   * Measured runtime cost estimate comparing resident `GroupedTopK`, flat `GroupedRows`, and
   * spill-capable `GroupTopKOperator`. Separates fixed per-group overhead (`groupBytes`) from
   * marginal per-row bytes (`store + keys + exact decimals`) so high-group-count shapes are not
   * falsely projected as memory overflows.
   */
  #costEstimate(estimatedRows?: number): {
    hasEst: boolean;
    obsKeep: number;
    projKeep: number;
    maxKept: number;
    finalLive: number;
    projTopKBytes: number;
    projGroupedBytes: number;
  } {
    const groups = this.#parts.groups;
    const rowsIn = Math.max(1, this.rowsIn);
    const live = this.liveRows;
    const obsKeep = live / rowsIn;
    const hasEst = estimatedRows !== undefined && estimatedRows > this.rowsIn;
    const projTotal = hasEst ? estimatedRows : this.rowsIn * 4;
    // Use observed group count directly: multiplying groups early misclassifies large-key-count
    // k=1..2 queries (e.g. 20k-50k groups with 4-5 rows/group) as high-retention and triggers
    // unnecessary switches to full GroupedRows sorting.
    const maxKept = groups * this.k;
    const projKeep = hasEst ? Math.min(obsKeep, Math.min(1, maxKept / estimatedRows)) : obsKeep;
    const finalLive = Math.min(
      projTotal,
      Math.max(live, Math.min(maxKept, Math.ceil(projTotal * obsKeep))),
    );
    const groupBytes = this.#groupCap * GROUP_STATE_BYTES + this.#partBytes;
    const perGroupMap = this.#parts.kind === "bytes" ? 80 : 64;
    const projGroupBytes = Math.max(groupBytes, groups * (GROUP_STATE_BYTES + perGroupMap));
    const fixedPerRow = this.#fixedPerRow;
    const fixedChunksBytes = this.store.chunkCount * this.store.chunkRows * fixedPerRow;
    const varlenPerRow =
      Math.max(0, this.store.retainedBytes - fixedChunksBytes) / Math.max(1, this.#storedRows);
    const storePeakPerLive = fixedPerRow + varlenPerRow * 1.5;
    const exactPerLive = this.#decExactBytes / Math.max(1, live);
    // `#reserveKeys` holds both old and newly grown typed key arrays transiently during copy
    // (~2.25x keyArrayBytes peak at `finalLive`), plus 12 B/row for `planEmit` output arrays.
    const keysPeakPerLive = this.#keyArrayBytes * 2.25 + PROWS_SLOT_BYTES;
    const projTopKBytes =
      TOP_K_SCRATCH_BYTES +
      projGroupBytes +
      finalLive * (storePeakPerLive + keysPeakPerLive + exactPerLive + 12) +
      groups * 8;
    // Exact `GroupedRows` peak including `sortJob()` arrays so we never switch into a sort that
    // will be refused at `finish()` and spill where staying in `GroupedTopK` fits resident:
    // - `store`: chunk-rounded fixed columns + varlen arenas (~1.6x doubling overhead)
    // - `#heldArrays`: power-of-2 grown `gids` (4 B) + `(lo, hi, header)` (9 B per key)
    // - `sortBytes()`: `ids` (4 B) + `breaks` (1 B) + `RadixBuffers` (28 B) + stack (~1 B) = 34 B/row
    let heldCap = 1024;
    while (heldCap < projTotal) heldCap *= 2;
    const storeChunks = Math.ceil(projTotal / this.store.chunkRows);
    const projStoreBytes =
      storeChunks * this.store.chunkRows * fixedPerRow + projTotal * varlenPerRow * 2;
    const projHeldBytes = heldCap * (4 + 8 * this.orderBy.length);
    const projSortBytes = projTotal * 33 + groups * 16 + 65_536;
    const projGroupedBytes = projStoreBytes + projHeldBytes + projSortBytes + groups * perGroupMap;
    return {
      hasEst,
      obsKeep,
      projKeep,
      maxKept,
      finalLive,
      projTopKBytes,
      projGroupedBytes,
    };
  }

  /**
   * Sample recent adjacent stored rows in unflushed groups to detect strictly improving
   * (anti-sorted / reversed) arrival order — both before groups fill to `k` and after a
   * mid-stream direction flip (e.g. rising then falling). Runs only inside
   * `shouldSwitchToGroupedRows` (zero per-row cost in `add()`).
   */
  #sampleAntiSorted(): boolean {
    const groups = this.#parts.groups;
    const sortedLen = this.#groupState.sortedLen;
    const keys = this.#keys;
    const fastI32 = this.orderBy.length === 1 && this.#key0Layout === "i32";
    const kHdr = keys[0]?.hdr;
    const kLo = keys[0]?.lo;
    let pairs = 0;
    let improving = 0;
    const maxPairs = 512;
    for (let g = 0; g < groups && pairs < maxPairs; g++) {
      const list = this.#pRows[g];
      if (list === undefined) continue;
      const start = sortedLen[g] ?? 0;
      const len = list.length;
      if (len - start < 2) continue;
      const from = Math.max(start + 1, len - 16);
      for (let i = from; i < len && pairs < maxPairs; i++) {
        const a = list[i] ?? 0;
        const b = list[i - 1] ?? 0;
        let cmp: number;
        if (fastI32 && kHdr !== undefined && kLo !== undefined) {
          const ah = kHdr[a] ?? 0;
          const bh = kHdr[b] ?? 0;
          if (ah !== bh) cmp = ah < bh ? -1 : 1;
          else {
            const alo = kLo[a] ?? 0;
            const blo = kLo[b] ?? 0;
            cmp = alo < blo ? -1 : alo > blo ? 1 : 0;
          }
        } else {
          cmp = this.#compareStored(keys, a, b);
        }
        pairs++;
        if (cmp < 0) improving++;
      }
    }
    return pairs >= 128 && improving * 10 >= pairs * 9;
  }

  /**
   * Unified measured-cost check for switching `GroupedTopK -> GroupedRows` (only when
   * `groupedSortable` holds). Compares measured `GroupedTopK` maintenance cost against a single
   * flat `GroupedRows` radix sort (~1.0 * N) whenever `GroupedRows` fits comfortably in `roomBytes`:
   * - Memory avoidance: `GroupedTopK` is projected to overflow/spill while `GroupedRows` fits.
   * - Large `decExact` Map avoidance: wide/undeclared NUMERIC retaining many rows moves to flat
   *   `GroupedRows` storage when resident.
   * - Anti-sorted / reversed buffered input (`k > 16` with >= 90% improving recent arrival pairs,
   *   or lifetime/recent evictions outnumbering rejections 8:1 after >= 2 post-full flushes):
   *   nearly every row is admitted, merged, and evicted, so one flat sort beats repeated merges.
   * - High retention (`0.15 + 1.4 * admittedFrac >= 1.0` above `TOP_K_GROUP_BUDGET`):
   *   bounded tracking keeps too many rows to beat a single flat radix sort.
   */
  shouldSwitchToGroupedRows(roomBytes: number, estimatedRows?: number): boolean {
    this.lockGroupedSwitch = false;
    if (roomBytes <= 0) return false;
    const hasEst = estimatedRows !== undefined && estimatedRows > this.rowsIn;
    const minSample = hasEst ? 4_096 : 32_768;
    if (this.rowsIn < minSample) return false;
    const totalEvicted = this.#evictedBeforeCompact + this.#evicted;
    const recentEvicted = totalEvicted - this.#prevCheckEvicted;
    const recentRejected = this.rejected - this.#prevCheckRejected;
    this.#prevCheckEvicted = totalEvicted;
    this.#prevCheckRejected = this.rejected;
    const est = this.#costEstimate(estimatedRows);
    if (est.projGroupedBytes > roomBytes * 0.92) return false;
    // Memory avoidance: GroupedTopK would overflow/spill, while GroupedRows fits resident.
    if (est.hasEst && est.obsKeep >= 0.7 && est.projTopKBytes > roomBytes * 0.9) {
      this.lockGroupedSwitch = true;
      return true;
    }
    // Large wide/undeclared NUMERIC decExact Maps: prefer resident flat GroupedRows when it fits.
    if (this.#decExactBytes > 0 && est.projKeep >= 0.5 && est.finalLive >= 65_536) {
      this.lockGroupedSwitch = true;
      return true;
    }
    // After a group fills to `k`, the first post-full buffered flush uses the initial `max(first k)`
    // threshold (`CDF = k/(k+1)`), so uniform random input evicts `~bufCap` rows with only
    // `~bufCap/(k+1)` rejections. Requiring `totalEvicted >= liveRows` (lifetime or recent delta
    // after a mid-stream direction flip) guarantees uniform random input stays bounded while
    // reversed or rising-then-falling streams switch promptly.
    const highEvictRatio =
      (totalEvicted >= Math.max(8_192, this.liveRows) && totalEvicted >= this.rejected * 8) ||
      (totalEvicted >= Math.max(8_192, this.liveRows) &&
        recentEvicted >= Math.max(4_096, this.liveRows >>> 2) &&
        recentEvicted >= recentRejected * 8);
    const isAntiSorted = highEvictRatio || (this.#useBuffered && this.#sampleAntiSorted());
    if (this.k > 16 && isAntiSorted) {
      this.lockGroupedSwitch = true;
      return true;
    }
    // Never switch purely for speed once half the known input is already processed: draining
    // `liveRows` and sorting the rest in `GroupedRows` would pay both paths' costs.
    if (est.hasEst && this.rowsIn * 2 >= (estimatedRows ?? 0)) return false;
    if (est.maxKept <= TOP_K_GROUP_BUDGET) return false;
    // If bounded tracking is already dropping at least 25% of rows (rejections + evictions),
    // staying bounded is paying off; otherwise switch early when `groups * k` covers >= 45%
    // of the table so we avoid paying top-K overhead for a mostly-retained result while keeping
    // small-k shapes like 5-row partitions with `row_number() <= 2` (40%) in `GroupedTopK`.
    const dropped = this.rowsIn - this.liveRows;
    if (dropped * 4 >= this.rowsIn) return false;
    if (est.projKeep >= 0.45) {
      this.lockGroupedSwitch = est.hasEst;
      return true;
    }
    return false;
  }

  /**
   * Unified measured-cost check for handing off `GroupedTopK -> GroupTopKOperator`.
   *
   * Never hands over on a row-count guess alone: requires an unreached estimate
   * (`estimatedRows > rowsIn`), low rejection (`obsKeep >= 0.70`), and either:
   * - real charged memory evidence (`held >= min(4 MiB, 10% room)`) with separated
   *   group + marginal-row projection clearly exceeding `roomBytes * 1.15`, OR
   * - active `decExact` Map allocations (wide/undeclared NUMERIC) projected to retain `>= 65,536`
   *   rows at high retention (`projKeep >= 0.65`), where spill-sort's flat decimal keys avoid
   *   `Map<number, ExactDecimal>` heap overhead while small-k / selective queries stay in `GroupedTopK`.
   */
  shouldFallbackToSpillSort(roomBytes: number, estimatedRows?: number): boolean {
    if (roomBytes <= 0 || estimatedRows === undefined || estimatedRows <= this.rowsIn) return false;
    if (this.rowsIn < 8_192) return false;
    const est = this.#costEstimate(estimatedRows);
    if (est.maxKept <= TOP_K_GROUP_BUDGET) return false;
    if (this.#decExactBytes > 0 && est.projKeep >= 0.65 && est.finalLive >= 65_536) return true;
    if (est.obsKeep < 0.7) return false;
    const held = this.#chargedBytes;
    const minEvidence = Math.min(4 << 20, Math.floor(roomBytes * 0.1));
    if (held < minEvidence) return false;
    return est.projTopKBytes > roomBytes * 1.15;
  }

  /** Lists every current buffer, and the bytes charged for them, under a fresh owner. */
  #reown(): WindowOwner<object> {
    const owner = new WindowOwner<object>(
      this.#batchScratch,
      this.charge,
      TOP_K_SCRATCH_BYTES +
        this.#groupCap * GROUP_STATE_BYTES +
        this.#keyCap * this.#keyRowBytes +
        this.#emitBytes,
    );
    owner.ownAll(Object.values(this.#batchScratch));
    owner.ownAll(Object.values(this.#groupState));
    owner.ownAll(topKKeyViews(this.#keys));
    if (this.#useDensePeers) owner.ownAll([this.#peerNext, this.#peerTail, this.#peerCount]);
    owner.ownAll(this.#emitWork);
    return (this.#owned = owner);
  }

  /** Detaches a replaced set and returns its charge; the caller then re-lists the rest. */
  #retire(views: readonly ArrayBufferView[], bytes: number): void {
    if (bytes === 0) return;
    const owner = new WindowOwner<object>(views, this.charge, bytes);
    owner.ownAll(views);
    owner.release();
  }

  #reserveGroups(needed: number): boolean {
    if (needed <= this.#groupCap) return true;
    const cap = Math.max(needed, this.#groupCap * 2, 64);
    if (!this.charge.allocate(cap * GROUP_STATE_BYTES)) return false;
    const old = this.#groupState;
    const g = this.#parts.groups;
    const full = new Uint8Array(cap);
    const distinct = new Uint32Array(cap);
    const sortedLen = this.#useBuffered ? new Uint32Array(cap) : new Uint32Array(0);
    const touchGen = this.#useBuffered ? new Uint32Array(cap) : new Uint32Array(0);
    const flushQueued = this.#useBuffered ? new Uint8Array(cap) : new Uint8Array(0);
    const threshHdr = new Uint8Array(cap);
    const threshHi = new Uint32Array(cap);
    const threshLo = new Uint32Array(cap);
    const threshI32 = new Int32Array(cap);
    const threshF64 = new Float64Array(cap);
    const threshScale = new Int32Array(cap).fill(-1);
    if (g > 0) {
      full.set(old.full.subarray(0, g));
      distinct.set(old.distinct.subarray(0, g));
      if (this.#useBuffered) {
        sortedLen.set(old.sortedLen.subarray(0, g));
        touchGen.set(old.touchGen.subarray(0, g));
        flushQueued.set(old.flushQueued.subarray(0, g));
      }
      threshHdr.set(old.threshHdr.subarray(0, g));
      threshHi.set(old.threshHi.subarray(0, g));
      threshLo.set(old.threshLo.subarray(0, g));
      threshI32.set(old.threshI32.subarray(0, g));
      threshF64.set(old.threshF64.subarray(0, g));
      threshScale.set(old.threshScale.subarray(0, g));
    }
    this.#retire(Object.values(old), this.#groupCap * GROUP_STATE_BYTES);
    this.#groupState = {
      full,
      distinct,
      sortedLen,
      touchGen,
      flushQueued,
      threshHdr,
      threshHi,
      threshLo,
      threshI32,
      threshF64,
      threshScale,
    };
    this.#groupCap = cap;
    this.#reown();
    return true;
  }

  #reserveKeys(needed: number): boolean {
    if (needed <= this.#keyCap) return true;
    const old = this.#keys;
    const stored = this.#storedRows;
    // Row IDs never change during `#reserveKeys`, so reuse each key's `decExact` Map in O(1)
    // instead of copying every entry (which stalled for >30 ms on wide NUMERIC tables).
    const reuseExact = old.map((k) => k.decExact);
    const copyOld = (idx: number, dst: TopKKeyArrays): void => {
      const prev = old[idx];
      if (prev === undefined) return;
      if (dst.isDecimal) {
        if (stored > 0) {
          dst.hdr.set(prev.hdr.subarray(0, stored));
          if (prev.decScale !== null) dst.decScale?.set(prev.decScale.subarray(0, stored));
          if (prev.decSafe !== null) dst.decSafe?.set(prev.decSafe.subarray(0, stored));
        }
      } else if (stored > 0) {
        dst.hi.set(prev.hi.subarray(0, stored));
        dst.lo.set(prev.lo.subarray(0, stored));
        dst.hdr.set(prev.hdr.subarray(0, stored));
      }
    };
    const doubleCap = Math.max(needed, this.#keyCap * 2, 1024);
    let cap = doubleCap;
    let next = allocTopKKeys(
      this.orderBy,
      this.#keyIsDecimal,
      cap,
      this.charge,
      cap * this.#keyRowBytes,
      copyOld,
      reuseExact,
    );
    if (next === null && this.#keyCap >= 16_384) {
      const gentleCap = Math.max(needed, this.#keyCap + Math.max(16_384, this.#keyCap >>> 2));
      if (gentleCap < doubleCap) {
        cap = gentleCap;
        next = allocTopKKeys(
          this.orderBy,
          this.#keyIsDecimal,
          cap,
          this.charge,
          cap * this.#keyRowBytes,
          copyOld,
          reuseExact,
        );
      }
      if (next === null && needed < cap) {
        cap = needed;
        next = allocTopKKeys(
          this.orderBy,
          this.#keyIsDecimal,
          cap,
          this.charge,
          cap * this.#keyRowBytes,
          copyOld,
          reuseExact,
        );
      }
    }
    if (next === null) return false;
    let nextPeerNext = this.#peerNext;
    let nextPeerTail = this.#peerTail;
    let nextPeerCount = this.#peerCount;
    if (this.#useDensePeers) {
      nextPeerNext = new Int32Array(cap);
      nextPeerTail = new Int32Array(cap);
      nextPeerCount = new Int32Array(cap);
      if (stored > 0) {
        nextPeerNext.set(this.#peerNext.subarray(0, stored));
        nextPeerTail.set(this.#peerTail.subarray(0, stored));
        nextPeerCount.set(this.#peerCount.subarray(0, stored));
      }
    }
    this.#replaceKeys(next, nextPeerNext, nextPeerTail, nextPeerCount, cap);
    return true;
  }

  #replaceKeys(
    next: TopKKeyArrays[],
    nextPeerNext: Int32Array,
    nextPeerTail: Int32Array,
    nextPeerCount: Int32Array,
    cap: number,
    retireBytes = this.#keyCap * this.#keyRowBytes,
  ): void {
    const oldViews = topKKeyViews(this.#keys);
    if (this.#useDensePeers) oldViews.push(this.#peerNext, this.#peerTail, this.#peerCount);
    this.#retire(oldViews, retireBytes);
    this.#keys = next;
    this.#peerNext = nextPeerNext;
    this.#peerTail = nextPeerTail;
    this.#peerCount = nextPeerCount;
    this.#keyCap = cap;
    this.#reown();
  }

  #assignPartitionIds(
    columns: readonly Vector[],
    ids: Uint16Array | null,
    count: number,
    gids: Int32Array,
  ): boolean {
    const before = this.#parts.groups;
    const ok = this.#parts.assignIds(columns, ids, count, gids, 0, (next) =>
      this.#reserveGroups(next),
    );
    while (this.#pRows.length < this.#parts.groups) this.#pRows.push([]);
    if (!ok) {
      // Keep any groups already allocated consistent with `#pRows`.
      while (this.#pRows.length < Math.max(before, this.#parts.groups)) this.#pRows.push([]);
    }
    return ok;
  }

  /** Compare stored candidate `rowId` against `#tmpTuple` across all ORDER BY keys. */
  #compareTmpToStored(keys: readonly TopKKeyArrays[], rowId: number): number {
    for (let j = 0; j < keys.length; j++) {
      const t = this.#tmpTuple[j];
      const k = keys[j];
      if (t === undefined || k === undefined) continue;
      const sh = k.hdr[rowId] ?? 0;
      if (t.hdr !== sh) return t.hdr < sh ? -1 : 1;
      if (k.isDecimal) {
        if (t.hdr !== 1) continue;
        const tScale = t.decScale;
        const sScale = k.decScale?.[rowId] ?? -1;
        if (tScale >= 0 && sScale >= 0) {
          const fast = compareSafeDecimals(
            t.decSafe,
            tScale,
            k.decSafe?.[rowId] ?? 0,
            sScale,
            k.desc,
          );
          if (fast !== null) {
            if (fast !== 0) return fast;
            continue;
          }
        }
        const [bSpecial, bCoeff, bScale] = readStoredDec(k, rowId, sScale);
        const c = compareExactDecimals(
          tScale >= 0 ? 0 : t.decSpecial,
          tScale >= 0 ? BigInt(t.decSafe) : t.decCoeff,
          tScale >= 0 ? tScale : t.decExactScale,
          bSpecial,
          bCoeff,
          bScale,
          k.desc,
        );
        if (c !== 0) return c;
        continue;
      }
      const shi = k.hi[rowId] ?? 0;
      if (t.hi !== shi) return t.hi < shi ? -1 : 1;
      const slo = k.lo[rowId] ?? 0;
      if (t.lo !== slo) return t.lo < slo ? -1 : 1;
    }
    return 0;
  }

  /** Compare two stored candidates across all ORDER BY keys. */
  #compareStored(keys: readonly TopKKeyArrays[], a: number, b: number): number {
    for (const k of keys) {
      const ah = k.hdr[a] ?? 0;
      const bh = k.hdr[b] ?? 0;
      if (ah !== bh) return ah < bh ? -1 : 1;
      if (k.isDecimal) {
        if (ah !== 1) continue;
        const aScale = k.decScale?.[a] ?? -1;
        const bScale = k.decScale?.[b] ?? -1;
        if (aScale >= 0 && bScale >= 0) {
          const fast = compareSafeDecimals(
            k.decSafe?.[a] ?? 0,
            aScale,
            k.decSafe?.[b] ?? 0,
            bScale,
            k.desc,
          );
          if (fast !== null) {
            if (fast !== 0) return fast;
            continue;
          }
        }
        const [aSpecial, aCoeff, aSc] = readStoredDec(k, a, aScale);
        const [bSpecial, bCoeff, bSc] = readStoredDec(k, b, bScale);
        const c = compareExactDecimals(aSpecial, aCoeff, aSc, bSpecial, bCoeff, bSc, k.desc);
        if (c !== 0) return c;
        continue;
      }
      const ahi = k.hi[a] ?? 0;
      const bhi = k.hi[b] ?? 0;
      if (ahi !== bhi) return ahi < bhi ? -1 : 1;
      const alo = k.lo[a] ?? 0;
      const blo = k.lo[b] ?? 0;
      if (alo !== blo) return alo < blo ? -1 : 1;
    }
    return 0;
  }

  /** Store `#tmpTuple` into `keys[*][newId]`. Returns false (with rollback) if exact decimal charge fails. */
  #storeTuple(keys: readonly TopKKeyArrays[], newId: number): boolean {
    const addedExact: Array<{ map: Map<number, ExactDecimal>; bytes: number }> = [];
    for (let j = 0; j < keys.length; j++) {
      const t = this.#tmpTuple[j];
      const kd = keys[j];
      if (t === undefined || kd === undefined) continue;
      kd.hdr[newId] = t.hdr;
      if (kd.isDecimal) {
        if (kd.decScale !== null) kd.decScale[newId] = t.decScale;
        if (kd.decSafe !== null) kd.decSafe[newId] = t.decSafe;
        if (t.hdr === 1 && t.decScale < 0 && kd.decExact !== null) {
          const bytes = 64 + bigintBytes(t.decCoeff);
          if (!this.charge.allocate(bytes)) {
            for (const item of addedExact) {
              item.map.delete(newId);
              this.charge.free(item.bytes);
              this.#decExactBytes -= item.bytes;
            }
            return false;
          }
          this.#decExactBytes += bytes;
          kd.decExact.set(newId, {
            special: t.decSpecial,
            coeff: t.decCoeff,
            scale: t.decExactScale,
            bytes,
          });
          addedExact.push({ map: kd.decExact, bytes });
        }
      } else {
        kd.hi[newId] = t.hi;
        kd.lo[newId] = t.lo;
      }
    }
    return true;
  }

  /** Refresh partition `g`'s fast threshold from its boundary candidate `rowId`. */
  #updateThreshold(
    g: number,
    rowId: number,
    gs: TopKGroupState,
    keys: readonly TopKKeyArrays[],
  ): void {
    const k0 = keys[0];
    if (k0 === undefined) {
      gs.full[g] = 1;
      return;
    }
    const hdr = k0.hdr[rowId] ?? 0;
    gs.threshHdr[g] = hdr;
    if (k0.isDecimal) {
      if (hdr !== 1) {
        gs.full[g] = 1;
        gs.threshScale[g] = -1;
        return;
      }
      const sc = k0.decScale?.[rowId] ?? -1;
      gs.threshScale[g] = sc;
      if (sc >= 0) {
        gs.full[g] = 2;
        gs.threshF64[g] = k0.decSafe?.[rowId] ?? 0;
      } else {
        gs.full[g] = 1;
      }
      return;
    }
    const hi = k0.hi[rowId] ?? 0;
    const lo = k0.lo[rowId] ?? 0;
    gs.threshHi[g] = hi;
    gs.threshLo[g] = lo;
    if (hdr !== 1) {
      gs.full[g] = 1;
      return;
    }
    gs.full[g] = 2;
    if (this.#key0Layout === "i32") {
      const norm = this.#key0Desc ? ~lo >>> 0 : lo;
      gs.threshI32[g] = (norm ^ 0x8000_0000) | 0;
    } else if (this.#key0Layout === "f64") {
      let rh = this.#key0Desc ? ~hi >>> 0 : hi;
      let rl = this.#key0Desc ? ~lo >>> 0 : lo;
      if (rh >= 0x8000_0000) {
        rh = (rh & 0x7fff_ffff) >>> 0;
      } else {
        rh = ~rh >>> 0;
        rl = ~rl >>> 0;
      }
      f64Words[1] = rh;
      f64Words[0] = rl;
      gs.threshF64[g] = f64[0] ?? 0;
    }
  }

  /**
   * Inline median-of-3 quicksort with insertion sort for small runs (`<= 24`), zero allocations.
   * Uses a dedicated closure-free loop for single-key flat `i32` (non-dense) keys.
   */
  #sortTailIds(arr: number[], count: number, fastI32: boolean): void {
    if (count <= 1) return;
    const keys = this.#keys;
    const kd0 = keys[0];
    const kHdr = kd0?.hdr;
    const kLo = kd0?.lo;
    const isDense = this.#useDensePeers;
    if (fastI32 && !isDense && kHdr !== undefined && kLo !== undefined) {
      const less = (a: number, b: number): boolean => {
        const ah = kHdr[a] ?? 0;
        const bh = kHdr[b] ?? 0;
        return ah !== bh ? ah < bh : (kLo[a] ?? 0) < (kLo[b] ?? 0);
      };
      const sortFast = (lo0: number, hi0: number): void => {
        let lo = lo0;
        let hi = hi0;
        while (hi - lo > 24) {
          const mid = (lo + hi) >>> 1;
          const a = arr[lo] ?? 0;
          const b = arr[mid] ?? 0;
          const c = arr[hi] ?? 0;
          if (less(b, a)) {
            arr[lo] = b;
            arr[mid] = a;
          }
          const a2 = arr[lo] ?? 0;
          if (less(c, a2)) {
            arr[lo] = c;
            arr[hi] = a2;
          }
          const b3 = arr[mid] ?? 0;
          const c3 = arr[hi] ?? 0;
          if (less(c3, b3)) {
            arr[mid] = c3;
            arr[hi] = b3;
          }
          const pivot = arr[mid] ?? 0;
          const pHdr = kHdr[pivot] ?? 0;
          const pLo = kLo[pivot] ?? 0;
          let i = lo;
          let j = hi;
          for (;;) {
            for (;;) {
              const id = arr[i] ?? 0;
              const h = kHdr[id] ?? 0;
              if (h > pHdr || (h === pHdr && (kLo[id] ?? 0) >= pLo)) break;
              i++;
            }
            for (;;) {
              const id = arr[j] ?? 0;
              const h = kHdr[id] ?? 0;
              if (h < pHdr || (h === pHdr && (kLo[id] ?? 0) <= pLo)) break;
              j--;
            }
            if (i >= j) break;
            const tmp = arr[i] ?? 0;
            arr[i] = arr[j] ?? 0;
            arr[j] = tmp;
            i++;
            j--;
          }
          if (j - lo < hi - j) {
            sortFast(lo, j);
            lo = j + 1;
          } else {
            sortFast(j + 1, hi);
            hi = j;
          }
        }
        for (let i = lo + 1; i <= hi; i++) {
          const v = arr[i] ?? 0;
          const vHdr = kHdr[v] ?? 0;
          const vLo = kLo[v] ?? 0;
          let j = i - 1;
          while (j >= lo) {
            const u = arr[j] ?? 0;
            const uHdr = kHdr[u] ?? 0;
            if (uHdr < vHdr || (uHdr === vHdr && (kLo[u] ?? 0) <= vLo)) break;
            arr[j + 1] = u;
            j--;
          }
          arr[j + 1] = v;
        }
      };
      sortFast(0, count - 1);
      return;
    }
    const cmp = (a: number, b: number): number => {
      if (isDense) this.denseComparisons++;
      if (fastI32 && kHdr !== undefined && kLo !== undefined) {
        const ah = kHdr[a] ?? 0;
        const bh = kHdr[b] ?? 0;
        if (ah !== bh) return ah < bh ? -1 : 1;
        const alo = kLo[a] ?? 0;
        const blo = kLo[b] ?? 0;
        return alo < blo ? -1 : alo > blo ? 1 : 0;
      }
      return this.#compareStored(keys, a, b);
    };
    const sortRange = (lo0: number, hi0: number): void => {
      let lo = lo0;
      let hi = hi0;
      while (hi - lo > 24) {
        const mid = (lo + hi) >>> 1;
        const a = arr[lo] ?? 0;
        const b = arr[mid] ?? 0;
        const c = arr[hi] ?? 0;
        if (cmp(b, a) < 0) {
          arr[lo] = b;
          arr[mid] = a;
        }
        const a2 = arr[lo] ?? 0;
        if (cmp(c, a2) < 0) {
          arr[lo] = c;
          arr[hi] = a2;
        }
        const b3 = arr[mid] ?? 0;
        const c3 = arr[hi] ?? 0;
        if (cmp(c3, b3) < 0) {
          arr[mid] = c3;
          arr[hi] = b3;
        }
        const pivot = arr[mid] ?? 0;
        let i = lo;
        let j = hi;
        for (;;) {
          while (cmp(arr[i] ?? 0, pivot) < 0) i++;
          while (cmp(arr[j] ?? 0, pivot) > 0) j--;
          if (i >= j) break;
          const tmp = arr[i] ?? 0;
          arr[i] = arr[j] ?? 0;
          arr[j] = tmp;
          i++;
          j--;
        }
        if (j - lo < hi - j) {
          sortRange(lo, j);
          lo = j + 1;
        } else {
          sortRange(j + 1, hi);
          hi = j;
        }
      }
      for (let i = lo + 1; i <= hi; i++) {
        const v = arr[i] ?? 0;
        let j = i - 1;
        while (j >= lo && cmp(arr[j] ?? 0, v) > 0) {
          arr[j + 1] = arr[j] ?? 0;
          j--;
        }
        arr[j + 1] = v;
      }
    };
    sortRange(0, count - 1);
  }

  /**
   * Merge pending unsorted tail `list[sortedLen[g] .. list.length - 1]` into the sorted prefix
   * `list[0 .. sortedLen[g] - 1]`, deduplicating `dense_rank` peers, evicting rows beyond `k`,
   * and tightening group `g`'s threshold. Uses reusable scratch arrays (zero allocations).
   */
  #flushGroup(g: number): void {
    const list = this.#pRows[g];
    if (list === undefined) return;
    const gs = this.#groupState;
    const sLen = gs.sortedLen[g] ?? 0;
    const total = list.length;
    if (total <= sLen) return;
    const tLen = total - sLen;
    this.#dirtyCount = Math.max(0, this.#dirtyCount - tLen);
    const tail = this.#flushTail;
    tail.length = tLen;
    for (let i = 0; i < tLen; i++) tail[i] = list[sLen + i] ?? 0;

    const keys = this.#keys;
    const fastI32 = this.orderBy.length === 1 && this.#key0Layout === "i32";
    const kLimit = this.k;
    const kd0 = keys[0];
    const kHdr = kd0?.hdr;
    const kLo = kd0?.lo;
    const isDense = this.#useDensePeers;
    const cmp = (a: number, b: number): number => {
      if (isDense) this.denseComparisons++;
      if (fastI32 && kHdr !== undefined && kLo !== undefined) {
        const ah = kHdr[a] ?? 0;
        const bh = kHdr[b] ?? 0;
        if (ah !== bh) return ah < bh ? -1 : 1;
        const alo = kLo[a] ?? 0;
        const blo = kLo[b] ?? 0;
        return alo < blo ? -1 : alo > blo ? 1 : 0;
      }
      return this.#compareStored(keys, a, b);
    };

    // Fast O(tLen) path for `rank` before sorting: if every pending tail row ties the current
    // k-th threshold, keep them directly in-place without sorting or copying `list[0..sLen-1]`.
    if (!isDense && this.#isRank && sLen >= kLimit) {
      const kthId = list[kLimit - 1] ?? 0;
      let allTie = true;
      for (let t = 0; t < tLen; t++) {
        if (cmp(tail[t] ?? 0, kthId) !== 0) {
          allTie = false;
          break;
        }
      }
      if (allTie) {
        gs.sortedLen[g] = total;
        return;
      }
    }

    this.#sortTailIds(tail, tLen, fastI32);

    const merge = this.#flushMerge;
    merge.length = 0;
    let outLen = 0;
    let i = 0;
    let j = 0;

    if (isDense) {
      const peerNext = this.#peerNext;
      const peerTail = this.#peerTail;
      const peerCount = this.#peerCount;
      const emitDense = (id: number): void => {
        if (outLen > 0) {
          const prevRep = merge[outLen - 1] ?? 0;
          if (cmp(id, prevRep) === 0) {
            const pTail = peerTail[prevRep] ?? prevRep;
            peerNext[pTail] = id;
            peerTail[prevRep] = peerTail[id] ?? id;
            peerCount[prevRep] = (peerCount[prevRep] ?? 1) + (peerCount[id] ?? 1);
            return;
          }
        }
        if (outLen < kLimit) {
          merge[outLen++] = id;
        } else {
          this.#evicted += peerCount[id] ?? 1;
        }
      };
      while (i < sLen && j < tLen) {
        const a = list[i] ?? 0;
        const b = tail[j] ?? 0;
        if (cmp(a, b) <= 0) {
          emitDense(a);
          i++;
        } else {
          emitDense(b);
          j++;
        }
      }
      while (i < sLen) emitDense(list[i++] ?? 0);
      while (j < tLen) emitDense(tail[j++] ?? 0);
      list.length = outLen;
      for (let m = 0; m < outLen; m++) list[m] = merge[m] ?? 0;
      gs.sortedLen[g] = outLen;
      gs.distinct[g] = outLen;
      if (outLen === kLimit) {
        const tailRep = list[kLimit - 1];
        if (tailRep !== undefined) this.#updateThreshold(g, tailRep, gs, keys);
      }
      return;
    }

    // row_number / rank merge
    const isRank = this.#isRank;
    if (fastI32 && !isRank && kHdr !== undefined && kLo !== undefined) {
      // Closure-free fast merge for single-key flat i32 row_number: stops at `outLen === kLimit`.
      while (i < sLen && j < tLen && outLen < kLimit) {
        const a = list[i] ?? 0;
        const b = tail[j] ?? 0;
        const ah = kHdr[a] ?? 0;
        const bh = kHdr[b] ?? 0;
        if (ah < bh || (ah === bh && (kLo[a] ?? 0) <= (kLo[b] ?? 0))) {
          merge[outLen++] = a;
          i++;
        } else {
          merge[outLen++] = b;
          j++;
        }
      }
      while (i < sLen && outLen < kLimit) merge[outLen++] = list[i++] ?? 0;
      while (j < tLen && outLen < kLimit) merge[outLen++] = tail[j++] ?? 0;
      this.#evicted += sLen - i + (tLen - j);
      list.length = outLen;
      for (let m = 0; m < outLen; m++) list[m] = merge[m] ?? 0;
      gs.sortedLen[g] = outLen;
      if (outLen >= kLimit) {
        const kthId = list[kLimit - 1];
        if (kthId !== undefined) this.#updateThreshold(g, kthId, gs, keys);
      }
      return;
    }
    // Fast O(1) path for `rank` when all new tail rows tie with the current k-th threshold.
    if (
      isRank &&
      sLen >= kLimit &&
      cmp(tail[0] ?? 0, list[kLimit - 1] ?? 0) === 0 &&
      cmp(tail[tLen - 1] ?? 0, list[kLimit - 1] ?? 0) === 0
    ) {
      gs.sortedLen[g] = total;
      return;
    }
    while (i < sLen && j < tLen) {
      const a = list[i] ?? 0;
      const b = tail[j] ?? 0;
      const pickA = cmp(a, b) <= 0;
      const pick = pickA ? a : b;
      if (outLen < kLimit) {
        merge[outLen++] = pick;
      } else if (isRank && cmp(pick, merge[kLimit - 1] ?? 0) === 0) {
        merge[outLen++] = pick;
      } else {
        // Both `list[i..sLen)` and `tail[j..tLen)` are sorted and >= `pick` > kth boundary:
        // evict both remaining tails in O(1) (critical for large falling tie plateaus).
        this.#evicted += sLen - i + (tLen - j);
        i = sLen;
        j = tLen;
        break;
      }
      if (pickA) i++;
      else j++;
    }
    while (i < sLen) {
      const a = list[i] ?? 0;
      if (outLen < kLimit || (isRank && cmp(a, merge[kLimit - 1] ?? 0) === 0)) {
        merge[outLen++] = a;
        i++;
      } else {
        this.#evicted += sLen - i;
        break;
      }
    }
    while (j < tLen) {
      const b = tail[j] ?? 0;
      if (outLen < kLimit || (isRank && cmp(b, merge[kLimit - 1] ?? 0) === 0)) {
        merge[outLen++] = b;
        j++;
      } else {
        this.#evicted += tLen - j;
        break;
      }
    }
    list.length = outLen;
    for (let m = 0; m < outLen; m++) list[m] = merge[m] ?? 0;
    gs.sortedLen[g] = outLen;
    if (outLen >= kLimit) {
      const kthId = list[kLimit - 1];
      if (kthId !== undefined) this.#updateThreshold(g, kthId, gs, keys);
    }
  }

  /** Cooperatively drains queued post-batch group flushes in bounded slices (<= 8 ms). */
  *flushPendingJob(slice: Slice): SlicedJob<void> {
    const queue = this.#flushQueue;
    if (queue.length === 0) return;
    const queued = this.#groupState.flushQueued;
    const sortedLen = this.#groupState.sortedLen;
    const workLimit = this.#hasDecimalKey ? 128 : SLICE_ROWS;
    let work = 0;
    let q = 0;
    try {
      while (q < queue.length) {
        const g = queue[q++] ?? 0;
        queued[g] = 0;
        const list = this.#pRows[g];
        if (list !== undefined && list.length > (sortedLen[g] ?? 0)) {
          work += list.length;
          this.#flushGroup(g);
          if (work >= workLimit) {
            work = 0;
            if (slice.due()) yield;
          }
        }
      }
    } finally {
      if (q >= queue.length) queue.length = 0;
      else if (q > 0) queue.splice(0, q);
    }
  }

  /** Flush all pending buffered tails synchronously (O(1) no-op when `#dirtyCount === 0`). */
  #flushAllPending(): void {
    if (!this.#useBuffered || (this.#dirtyCount === 0 && this.#flushQueue.length === 0)) return;
    this.#flushQueue.length = 0;
    this.#groupState.flushQueued.fill(0);
    const groups = this.#parts.groups;
    const sortedLen = this.#groupState.sortedLen;
    for (let g = 0; g < groups; g++) {
      const list = this.#pRows[g];
      if (list !== undefined && list.length > (sortedLen[g] ?? 0)) {
        this.#flushGroup(g);
      }
    }
    this.#dirtyCount = 0;
  }

  /** Cooperatively flush all pending buffered tails in bounded slices. */
  *#flushAllPendingJob(slice: Slice): SlicedJob<void> {
    if (!this.#useBuffered || (this.#dirtyCount === 0 && this.#flushQueue.length === 0)) return;
    this.#flushQueue.length = 0;
    this.#groupState.flushQueued.fill(0);
    const groups = this.#parts.groups;
    const sortedLen = this.#groupState.sortedLen;
    const workLimit = this.#hasDecimalKey ? 128 : SLICE_ROWS;
    let work = 0;
    for (let g = 0; g < groups; g++) {
      const list = this.#pRows[g];
      if (list !== undefined && list.length > (sortedLen[g] ?? 0)) {
        work += list.length;
        this.#flushGroup(g);
        if (work >= workLimit) {
          work = 0;
          if (slice.due()) yield;
        }
      } else if ((g & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) {
        yield;
      }
    }
    this.#dirtyCount = 0;
  }

  /** Synchronous compaction helper for unit tests; WindowOperator uses `compactJob(slice)`. */
  compact(): boolean {
    const gen = this.compactJob(new Slice(Number.POSITIVE_INFINITY));
    for (;;) {
      const step = gen.next();
      if (step.done) return step.value;
    }
  }

  /**
   * Cooperatively compact dead evicted rows out of `this.store`, `#keys`, and `#peer*` in
   * `SLICE_ROWS` chunks (<= 8 ms per slice). Leaves existing state intact on grant refusal or
   * abort, releasing all temporary buffers cleanly in `finally`.
   */
  *compactJob(slice: Slice): SlicedJob<boolean> {
    yield* this.#flushAllPendingJob(slice);
    const groups = this.#parts.groups;
    const useDensePeers = this.#useDensePeers;
    const liveCount = this.liveRows;
    if (liveCount === this.#storedRows) {
      this.#evicted = 0;
      return true;
    }
    const cap = Math.max(liveCount, 64);
    const liveIdsBytes = Math.max(liveCount, 1) * 4;
    if (!this.charge.allocate(liveIdsBytes)) return false;
    const liveIds = new Int32Array(Math.max(liveCount, 1));
    const liveOwner = new WindowOwner(liveIds, this.charge, liveIdsBytes);
    let nextKeysOwner: WindowOwner<object> | null = null;
    let nextStore: ColumnStore | null = null;
    let committed = false;
    try {
      // `#pRows` JS arrays are reused in place during compaction, so charge only the new typed
      // key/peer arrays plus any net growth in `#pRows` slots (never double-charging `#pRows`).
      const nextKeyBytes =
        cap * this.#keyArrayBytes + Math.max(0, cap - this.#keyCap) * PROWS_SLOT_BYTES;
      const nextKeys = allocTopKKeys(
        this.orderBy,
        this.#keyIsDecimal,
        cap,
        this.charge,
        nextKeyBytes,
      );
      if (nextKeys === null) return false;
      const nextPeerNext = useDensePeers ? new Int32Array(cap) : this.#peerNext;
      const nextPeerTail = useDensePeers ? new Int32Array(cap) : this.#peerTail;
      const nextPeerCount = useDensePeers ? new Int32Array(cap) : this.#peerCount;
      const keyViews = topKKeyViews(nextKeys);
      if (useDensePeers) keyViews.push(nextPeerNext, nextPeerTail, nextPeerCount);
      nextKeysOwner = new WindowOwner<object>(nextKeys, this.charge, nextKeyBytes);
      nextKeysOwner.ownAll(keyViews);

      // Phase 1 (sliced): collect live rowIds and prebuild contiguous peer chains for dense_rank.
      let pos = 0;
      if (useDensePeers) {
        const oldPeerNext = this.#peerNext;
        for (let g = 0; g < groups; g++) {
          const list = this.#pRows[g];
          if (list === undefined) continue;
          for (const rep of list) {
            const newRep = pos;
            let cur = rep;
            let c = 0;
            while (cur !== -1) {
              if (pos >= liveCount) throw new RangeError("Circular dense_rank peer chain");
              liveIds[pos] = cur;
              const next = oldPeerNext[cur] ?? -1;
              nextPeerNext[pos] = next !== -1 ? pos + 1 : -1;
              pos++;
              c++;
              cur = next;
              if ((pos & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
            }
            if (c > 0) {
              nextPeerTail[newRep] = newRep + c - 1;
              nextPeerCount[newRep] = c;
            }
          }
          if ((g & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
        }
      } else {
        for (let g = 0; g < groups; g++) {
          const list = this.#pRows[g];
          if (list === undefined) continue;
          for (const id of list) {
            liveIds[pos++] = id;
            if ((pos & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
          }
          if ((g & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
        }
      }

      // Phase 2 (sliced): gather live keys into `nextKeys`.
      const oldKeys = this.#keys;
      let nextExactBytes = 0;
      for (let idx = 0; idx < nextKeys.length; idx++) {
        const prev = oldKeys[idx];
        const dst = nextKeys[idx];
        if (prev === undefined || dst === undefined) continue;
        const keyStep = dst.isDecimal ? 1024 : SLICE_ROWS;
        for (let at = 0; at < liveCount; at += keyStep) {
          const end = Math.min(liveCount, at + keyStep);
          if (dst.isDecimal) {
            const pHdr = prev.hdr;
            const dHdr = dst.hdr;
            const pScale = prev.decScale;
            const dScale = dst.decScale;
            const pSafe = prev.decSafe;
            const dSafe = dst.decSafe;
            const pEx = prev.decExact;
            const dEx = dst.decExact;
            for (let i = at; i < end; i++) {
              const oldId = liveIds[i] ?? 0;
              dHdr[i] = pHdr[oldId] ?? 0;
              const sc = pScale?.[oldId] ?? -1;
              if (dScale !== null) dScale[i] = sc;
              if (dSafe !== null) dSafe[i] = pSafe?.[oldId] ?? 0;
              if (sc < 0 && pEx !== null && dEx !== null) {
                const ex = pEx.get(oldId);
                if (ex !== undefined) {
                  dEx.set(i, ex);
                  nextExactBytes += ex.bytes;
                }
              }
            }
          } else {
            const pHdr = prev.hdr;
            const dHdr = dst.hdr;
            const pHi = prev.hi;
            const dHi = dst.hi;
            const pLo = prev.lo;
            const dLo = dst.lo;
            for (let i = at; i < end; i++) {
              const oldId = liveIds[i] ?? 0;
              dHdr[i] = pHdr[oldId] ?? 0;
              dHi[i] = pHi[oldId] ?? 0;
              dLo[i] = pLo[oldId] ?? 0;
            }
          }
          if (end < liveCount && slice.due()) yield;
        }
      }

      // Phase 3 (sliced): copy live payload rows into `nextStore`.
      const storeTypes = this.#parts.storeTypes;
      nextStore = new ColumnStore(storeTypes, this.charge);
      const cols = storeTypes.map((_, c) => c);
      const copyStep = this.#hasDecimalKey ? 1024 : SLICE_ROWS;
      let done = 0;
      while (done < liveCount) {
        const chunk = Math.min(copyStep, liveCount - done);
        const taken = nextStore.appendFrom(this.store, cols, liveIds, done, chunk);
        if (taken === 0) return false;
        done += taken;
        if (done < liveCount && slice.due()) yield;
      }

      // Phase 4 (atomic commit, non-yielding): rewrite `#pRows` to compacted ids and swap stores.
      pos = 0;
      if (useDensePeers) {
        const oldPeerCount = this.#peerCount;
        for (let g = 0; g < groups; g++) {
          const list = this.#pRows[g];
          if (list === undefined) continue;
          for (let j = 0; j < list.length; j++) {
            const oldRep = list[j] ?? 0;
            const c = oldPeerCount[oldRep] ?? 1;
            list[j] = pos;
            pos += c;
          }
        }
      } else {
        for (let g = 0; g < groups; g++) {
          const list = this.#pRows[g];
          if (list === undefined) continue;
          for (let j = 0; j < list.length; j++) list[j] = pos++;
        }
      }
      const freedExact = this.#decExactBytes - nextExactBytes;
      if (freedExact > 0) this.charge.free(freedExact);
      this.#decExactBytes = nextExactBytes;
      this.store.close();
      this.store = nextStore;
      const retireBytes =
        this.#keyCap * this.#keyArrayBytes + Math.max(0, this.#keyCap - cap) * PROWS_SLOT_BYTES;
      this.#replaceKeys(nextKeys, nextPeerNext, nextPeerTail, nextPeerCount, cap, retireBytes);
      this.#storedRows = liveCount;
      this.#evictedBeforeCompact += this.#evicted;
      this.#evicted = 0;
      this.#compactFailed = false;
      this.compactions++;
      committed = true;
      return true;
    } finally {
      liveOwner.release();
      if (!committed) {
        this.#compactFailed = true;
        nextStore?.close();
        nextKeysOwner?.release();
      }
    }
  }

  /** Filter and retain top-K candidates from `batch`; false (state intact) when grant refuses. */
  add(batch: Batch): boolean {
    const count = batch.selection === null ? batch.length : batch.selection.count;
    if (count === 0) return true;
    if (this.#closed) throw new RangeError("GroupedTopK has been closed");
    const { gids, accept, keep, keepGids } = this.#batchScratch;
    const selIds = batch.selection?.rows ?? null;
    if (!this.#assignPartitionIds(batch.columns, selIds, count, gids)) return false;

    const gs = this.#groupState;
    const full = gs.full;
    const distinct = gs.distinct;
    const isRank = this.#isRank;
    const isDenseRank = this.#isDenseRank;
    const keepTies = this.#keepTies;
    const orderBy = this.orderBy;
    const orderLen = orderBy.length;
    const singleKey = orderLen === 1;
    let accepted = 0;
    let batchRejected = 0;

    // Stage 1: fast per-batch prefilter against current partition thresholds.
    if (orderLen === 0) {
      if (keepTies) {
        for (let i = 0; i < count; i++) accept[accepted++] = selIds === null ? i : (selIds[i] ?? 0);
      } else {
        for (let i = 0; i < count; i++) {
          const g = gids[i] ?? 0;
          if (full[g] !== 0) {
            batchRejected++;
            continue;
          }
          accept[accepted] = selIds === null ? i : (selIds[i] ?? 0);
          keepGids[accepted] = g;
          accepted++;
        }
      }
    } else {
      const k0 = orderBy[0];
      if (k0 === undefined) throw new RangeError("Missing GroupedTopK first key");
      const k0Col = columnOf(batch.columns, k0.column);
      const desc = this.#key0Desc;
      const strictEq = !keepTies && singleKey;
      const denseFlat = selIds === null && k0Col.form === "flat" && k0Col.validity === null;
      if (denseFlat && this.#key0Layout === "i32" && k0Col.data.layout === "i32") {
        const vals = k0Col.data.values;
        const thresh = gs.threshI32;
        if (!desc) {
          if (!strictEq) {
            for (let i = 0; i < count; i++) {
              const g = gids[i] ?? 0;
              if (full[g] === 2 && (vals[i] ?? 0) > (thresh[g] ?? 0)) {
                batchRejected++;
                continue;
              }
              accept[accepted] = i;
              keepGids[accepted] = g;
              accepted++;
            }
          } else {
            for (let i = 0; i < count; i++) {
              const g = gids[i] ?? 0;
              if (full[g] === 2 && (vals[i] ?? 0) >= (thresh[g] ?? 0)) {
                batchRejected++;
                continue;
              }
              accept[accepted] = i;
              keepGids[accepted] = g;
              accepted++;
            }
          }
        } else if (!strictEq) {
          for (let i = 0; i < count; i++) {
            const g = gids[i] ?? 0;
            if (full[g] === 2 && (vals[i] ?? 0) < (thresh[g] ?? 0)) {
              batchRejected++;
              continue;
            }
            accept[accepted] = i;
            keepGids[accepted] = g;
            accepted++;
          }
        } else {
          for (let i = 0; i < count; i++) {
            const g = gids[i] ?? 0;
            if (full[g] === 2 && (vals[i] ?? 0) <= (thresh[g] ?? 0)) {
              batchRejected++;
              continue;
            }
            accept[accepted] = i;
            keepGids[accepted] = g;
            accepted++;
          }
        }
      } else if (denseFlat && this.#key0Layout === "f64" && k0Col.data.layout === "f64") {
        const vals = k0Col.data.values;
        const thresh = gs.threshF64;
        for (let i = 0; i < count; i++) {
          const g = gids[i] ?? 0;
          if (full[g] === 2) {
            if (floatSortsAfter(vals[i] ?? 0, thresh[g] ?? 0, desc, strictEq)) {
              batchRejected++;
              continue;
            }
          }
          accept[accepted] = i;
          keepGids[accepted] = g;
          accepted++;
        }
      } else if (
        denseFlat &&
        this.#key0Layout === "decimal" &&
        k0Col.data.layout === "decimal" &&
        k0Col.data.coefficients.repr === "safe"
      ) {
        // A finite safe coefficient compares as a number against a threshold of its own scale;
        // a special value or another scale passes to Stage 2's exact check. The scale and the
        // special flag are per column or per row (a computed NUMERIC carries both per row).
        const vals = k0Col.data.coefficients.values;
        const data = k0Col.data;
        const scale = data.scale ?? 0;
        const scales = data.scale === null ? data.scales : null;
        const specials = data.specials;
        const thresh = gs.threshF64;
        const threshScale = gs.threshScale;
        for (let i = 0; i < count; i++) {
          const g = gids[i] ?? 0;
          if (
            full[g] === 2 &&
            threshScale[g] === (scales === null ? scale : (scales[i] ?? 0)) &&
            (specials === null || specials[i] === 0) &&
            sortsAfter(vals[i] ?? 0, thresh[g] ?? 0, desc, strictEq)
          ) {
            batchRejected++;
            continue;
          }
          accept[accepted] = i;
          keepGids[accepted] = g;
          accepted++;
        }
      } else if (
        denseFlat &&
        this.#key0Layout === "decimal" &&
        k0Col.data.layout === "decimal" &&
        k0Col.data.coefficients.repr === "wide"
      ) {
        // Wide decimal (e.g. NUMERIC(18,4) or undeclared NUMERIC): any bigint with strict
        // |Number(v)| < 2^53 - 1 converts losslessly to float64 and compares directly against a
        // safe threshold of the same scale. Larger magnitudes or other scales pass to Stage 2.
        const vals = k0Col.data.coefficients.values;
        const data = k0Col.data;
        const scale = data.scale ?? 0;
        const scales = data.scale === null ? data.scales : null;
        const specials = data.specials;
        const thresh = gs.threshF64;
        const threshScale = gs.threshScale;
        const maxSafe = Number.MAX_SAFE_INTEGER;
        for (let i = 0; i < count; i++) {
          const g = gids[i] ?? 0;
          if (
            full[g] === 2 &&
            threshScale[g] === (scales === null ? scale : (scales[i] ?? 0)) &&
            (specials === null || specials[i] === 0)
          ) {
            const num = Number(vals[i] ?? 0n);
            if (
              num > -maxSafe &&
              num < maxSafe &&
              sortsAfter(num, thresh[g] ?? 0, desc, strictEq)
            ) {
              batchRejected++;
              continue;
            }
          }
          accept[accepted] = i;
          keepGids[accepted] = g;
          accepted++;
        }
      } else if (this.#key0Layout === "decimal") {
        // Nullable / dictionary / selected / wide decimal key 0: pass to Stage 2's exact check.
        for (let i = 0; i < count; i++) {
          accept[accepted] = selIds === null ? i : (selIds[i] ?? 0);
          keepGids[accepted] = gids[i] ?? 0;
          accepted++;
        }
      } else {
        // General normalized key-0 prefilter (covers int64, f32, bool, nullable, dictionary, selection).
        const tmp = this.#tmpKey;
        const thHdr = gs.threshHdr;
        const thHi = gs.threshHi;
        const thLo = gs.threshLo;
        const desc = this.#key0Desc;
        const nullHdr = this.#key0NullHdr;
        for (let i = 0; i < count; i++) {
          const row = selIds === null ? i : (selIds[i] ?? 0);
          const g = gids[i] ?? 0;
          if (full[g] !== 0) {
            normalizeOne(k0Col, row, desc, nullHdr, tmp);
            const th = thHdr[g] ?? 0;
            const thi = thHi[g] ?? 0;
            const tlo = thLo[g] ?? 0;
            const cmp =
              tmp.hdr !== th
                ? tmp.hdr < th
                  ? -1
                  : 1
                : tmp.hi !== thi
                  ? tmp.hi < thi
                    ? -1
                    : 1
                  : tmp.lo !== tlo
                    ? tmp.lo < tlo
                      ? -1
                      : 1
                    : 0;
            if (cmp > 0 || (cmp === 0 && !keepTies && singleKey)) {
              batchRejected++;
              continue;
            }
          }
          accept[accepted] = row;
          keepGids[accepted] = g;
          accepted++;
        }
      }
    }

    if (accepted === 0) {
      this.rowsIn += count;
      this.rejected += batchRejected;
      return true;
    }

    // Ensure key (and peer-link) capacity for worst-case `accepted` rows before mutating lists.
    if (!this.#reserveKeys(this.#storedRows + accepted)) return false;

    if (this.#useBuffered) {
      return this.#addBufferedStage2(batch, count, accepted, batchRejected);
    }
    if (this.#useDensePeers) {
      return this.#addDenseStage2(batch, count, accepted, batchRejected);
    }

    // Stage 2 (non-dense k <= 16): exact per-row admission against live partition lists.
    const keys = this.#keys;
    const kLimit = this.k;
    const baseRow = this.#storedRows;
    let kept = 0;
    const orderCols = orderBy.map((o) => columnOf(batch.columns, o.column));
    const tuple = this.#tmpTuple;
    const savedBase = baseRow;
    // Skip rollback snapshots only when every column is single-tier fixed-width and
    // the current already-allocated chunk strictly has room for `accepted` more rows.
    const usedInChunk = this.store.rows % this.store.chunkRows;
    const canFail =
      this.#storeCanGrowInChunk ||
      usedInChunk === 0 ||
      usedInChunk + accepted > this.store.chunkRows ||
      this.#hasDecimalKey;

    let mutatedGroups: Array<{ g: number; prev: number[]; prevDistinct: number }> | null = null;
    let seenMutated: Set<number> | null = null;
    const savedEvicted = this.#evicted;

    // Fast single-key i32 dense flat Stage 2 (`row_number` / `rank`).
    const k0Vec = orderCols[0];
    const kd0 = keys[0];
    const fastI32Stage2 =
      singleKey &&
      !isDenseRank &&
      kd0 !== undefined &&
      k0Vec?.form === "flat" &&
      k0Vec.validity === null &&
      this.#key0Layout === "i32" &&
      k0Vec.data.layout === "i32";

    const snapshotGroup = (g: number, list: number[], prevDistinct: number): void => {
      if (!canFail) return;
      if (seenMutated === null || mutatedGroups === null) {
        seenMutated = new Set<number>();
        mutatedGroups = [];
      }
      if (!seenMutated.has(g)) {
        seenMutated.add(g);
        mutatedGroups.push({ g, prev: list.slice(), prevDistinct });
      }
    };
    const insertAndTrim = (
      g: number,
      list: number[],
      newId: number,
      fullList: boolean,
      cmp: number,
      before: (prevId: number) => boolean,
      tailGreater: (tailId: number, kthId: number) => boolean,
    ): void => {
      if (fullList && cmp === 0) {
        list.push(newId);
        return;
      }
      let pos = fullList ? kLimit - 1 : list.length;
      if (pos > 16) {
        let lo = 0;
        let hi = pos;
        while (lo < hi) {
          const mid = (lo + hi) >>> 1;
          if (before(list[mid] ?? 0)) lo = mid + 1;
          else hi = mid;
        }
        pos = lo;
      } else {
        while (pos > 0 && !before(list[pos - 1] ?? 0)) pos--;
      }
      if (fullList) {
        if (!isRank) {
          for (let j = kLimit - 1; j > pos; j--) list[j] = list[j - 1] ?? 0;
          list[pos] = newId;
          this.#evicted++;
        } else {
          // `list[kLimit..list.length)` all tie `displaced = list[kLimit - 1]`, so shifting only
          // `list[pos..kLimit - 1]` and either appending `displaced` or truncating to `kLimit`
          // keeps rank plateau eviction O(k) instead of O(list.length).
          const displaced = list[kLimit - 1] ?? 0;
          for (let j = kLimit - 1; j > pos; j--) list[j] = list[j - 1] ?? 0;
          list[pos] = newId;
          const kthId = list[kLimit - 1] ?? 0;
          if (tailGreater(displaced, kthId)) {
            this.#evicted += list.length - kLimit + 1;
            list.length = kLimit;
          } else {
            list.push(displaced);
          }
        }
        this.#updateThreshold(g, list[kLimit - 1] ?? 0, gs, keys);
      } else {
        insertAt(list, pos, newId);
        if (list.length === kLimit) {
          this.#updateThreshold(g, list[kLimit - 1] ?? 0, gs, keys);
        }
      }
    };

    let chargeFailed = false;
    if (fastI32Stage2) {
      const vals = (k0Vec.data as { layout: "i32"; values: Int32Array }).values;
      const { hdr: kHdr, hi: kHi, lo: kLo } = kd0;
      const desc = this.#key0Desc;
      const hConst = desc ? 0xffff_ffff : 0;
      const threshI32 = gs.threshI32;
      const singleTop = kLimit === 1 && !isRank;
      for (let a = 0; a < accepted; a++) {
        const row = accept[a] ?? 0;
        const g = keepGids[a] ?? 0;
        const rawVal = vals[row] ?? 0;
        if (full[g] === 2 && sortsAfter(rawVal, threshI32[g] ?? 0, desc, !isRank)) {
          batchRejected++;
          continue;
        }
        const list = this.#pRows[g];
        if (list === undefined) continue;
        let loWord = (rawVal ^ 0x8000_0000) >>> 0;
        if (desc) loWord = ~loWord >>> 0;
        const fullList = list.length >= kLimit;
        let cmp = -1;
        if (fullList) {
          const kthId = list[kLimit - 1] ?? 0;
          const sh = kHdr[kthId] ?? 0;
          const slo = kLo[kthId] ?? 0;
          cmp = sh !== 1 ? (1 < sh ? -1 : 1) : loWord < slo ? -1 : loWord > slo ? 1 : 0;
          if (cmp > 0 || (cmp === 0 && !isRank)) {
            batchRejected++;
            continue;
          }
        }
        if (singleTop) {
          snapshotGroup(g, list, distinct[g] ?? 0);
          if (fullList) {
            const prevId = list[0] ?? 0;
            if (prevId >= baseRow) {
              // Replace an unstored winner from this same batch in place (avoids store copy & eviction).
              keep[prevId - baseRow] = row;
              kHdr[prevId] = 1;
              kHi[prevId] = hConst;
              kLo[prevId] = loWord;
              batchRejected++;
            } else {
              const newId = baseRow + kept;
              keep[kept++] = row;
              kHdr[newId] = 1;
              kHi[newId] = hConst;
              kLo[newId] = loWord;
              list[0] = newId;
              this.#evicted++;
            }
          } else {
            const newId = baseRow + kept;
            keep[kept++] = row;
            kHdr[newId] = 1;
            kHi[newId] = hConst;
            kLo[newId] = loWord;
            list.push(newId);
          }
          gs.full[g] = 2;
          gs.threshHdr[g] = 1;
          gs.threshHi[g] = hConst;
          gs.threshLo[g] = loWord;
          threshI32[g] = rawVal;
          continue;
        }
        const newId = baseRow + kept;
        keep[kept++] = row;
        kHdr[newId] = 1;
        kHi[newId] = hConst;
        kLo[newId] = loWord;
        snapshotGroup(g, list, distinct[g] ?? 0);
        if (fullList && cmp === 0) {
          list.push(newId);
          continue;
        }
        let pos = fullList ? kLimit - 1 : list.length;
        if (pos > 16) {
          let lo = 0;
          let hi = pos;
          while (lo < hi) {
            const mid = (lo + hi) >>> 1;
            const prevId = list[mid] ?? 0;
            const ph = kHdr[prevId] ?? 0;
            if (ph < 1 || (ph === 1 && (kLo[prevId] ?? 0) <= loWord)) lo = mid + 1;
            else hi = mid;
          }
          pos = lo;
        } else {
          while (pos > 0) {
            const prevId = list[pos - 1] ?? 0;
            const ph = kHdr[prevId] ?? 0;
            if (ph < 1 || (ph === 1 && (kLo[prevId] ?? 0) <= loWord)) break;
            pos--;
          }
        }
        if (fullList) {
          if (!isRank) {
            for (let j = kLimit - 1; j > pos; j--) list[j] = list[j - 1] ?? 0;
            list[pos] = newId;
            this.#evicted++;
          } else {
            const displaced = list[kLimit - 1] ?? 0;
            for (let j = kLimit - 1; j > pos; j--) list[j] = list[j - 1] ?? 0;
            list[pos] = newId;
            const kthId = list[kLimit - 1] ?? 0;
            const nkh = kHdr[kthId] ?? 0;
            const nklo = kLo[kthId] ?? 0;
            const dh = kHdr[displaced] ?? 0;
            const dlo = kLo[displaced] ?? 0;
            if (dh > nkh || (dh === nkh && dlo > nklo)) {
              this.#evicted += list.length - kLimit + 1;
              list.length = kLimit;
            } else {
              list.push(displaced);
            }
          }
          this.#updateThreshold(g, list[kLimit - 1] ?? 0, gs, keys);
        } else {
          insertAt(list, pos, newId);
          if (list.length === kLimit) {
            this.#updateThreshold(g, list[kLimit - 1] ?? 0, gs, keys);
          }
        }
      }
    } else {
      // The live key-0 check: a partition's threshold tightens inside a batch (Stage 1 only saw
      // the thresholds the batch began with), so a row that sorts after the current one leaves
      // here on one comparison of raw values, before any key is normalized. It needs a flat key
      // column whose raw value orders as its key does: int32/date, float64, or a finite safe
      // NUMERIC coefficient of the threshold's scale. Anything else takes the exact path below.
      const live = k0Vec?.form === "flat" ? k0Vec : null;
      const liveData = live?.data;
      const liveValid = live?.validity ?? null;
      const liveI32 =
        this.#key0Layout === "i32" && liveData?.layout === "i32" ? liveData.values : null;
      const liveF64 =
        this.#key0Layout === "f64" && liveData?.layout === "f64" ? liveData.values : null;
      const liveDec =
        this.#key0Layout === "decimal" && liveData?.layout === "decimal" ? liveData : null;
      const decVals = liveDec?.coefficients.repr === "safe" ? liveDec.coefficients.values : null;
      const decWide = liveDec?.coefficients.repr === "wide" ? liveDec.coefficients.values : null;
      const decScale = liveDec?.scale ?? 0;
      const decScales = liveDec?.scale === null ? liveDec.scales : null;
      const decSpecials = liveDec?.specials ?? null;
      const hasLive = liveI32 !== null || liveF64 !== null || decVals !== null || decWide !== null;
      const maxSafe = Number.MAX_SAFE_INTEGER;
      const desc0 = this.#key0Desc;
      const strictEq = !keepTies && singleKey;
      const threshI32 = gs.threshI32;
      const threshF64 = gs.threshF64;
      const threshScale = gs.threshScale;
      const inPlaceSingle = kLimit === 1 && !isRank && !this.#hasDecimalKey;
      for (let a = 0; a < accepted; a++) {
        const row = accept[a] ?? 0;
        const g = orderLen === 0 && keepTies ? (gids[a] ?? 0) : (keepGids[a] ?? 0);
        if (orderLen === 0) {
          const list = this.#pRows[g];
          if (list === undefined) continue;
          if (!keepTies && list.length >= kLimit) {
            batchRejected++;
            continue;
          }
          const newId = baseRow + kept;
          keep[kept++] = row;
          snapshotGroup(g, list, distinct[g] ?? 0);
          list.push(newId);
          if (!keepTies && list.length >= kLimit) gs.full[g] = 1;
          continue;
        }
        if (
          hasLive &&
          full[g] === 2 &&
          (liveValid === null || ((liveValid[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0)
        ) {
          let rejectLive = false;
          if (liveI32 !== null) {
            rejectLive = sortsAfter(liveI32[row] ?? 0, threshI32[g] ?? 0, desc0, strictEq);
          } else if (liveF64 !== null) {
            rejectLive = floatSortsAfter(liveF64[row] ?? 0, threshF64[g] ?? 0, desc0, strictEq);
          } else if (
            threshScale[g] === (decScales === null ? decScale : (decScales[row] ?? 0)) &&
            (decSpecials === null || decSpecials[row] === 0)
          ) {
            if (decVals !== null) {
              rejectLive = sortsAfter(decVals[row] ?? 0, threshF64[g] ?? 0, desc0, strictEq);
            } else if (decWide !== null) {
              const num = Number(decWide[row] ?? 0n);
              if (num > -maxSafe && num < maxSafe) {
                rejectLive = sortsAfter(num, threshF64[g] ?? 0, desc0, strictEq);
              }
            }
          }
          if (rejectLive) {
            batchRejected++;
            continue;
          }
        }
        for (let j = 0; j < orderLen; j++) {
          const o = orderBy[j];
          const col = orderCols[j];
          const outKey = tuple[j];
          if (o === undefined || col === undefined || outKey === undefined) continue;
          if (this.#keyIsDecimal[j]) {
            readDecimalKey(col, row, o.nulls === "first" ? 0 : 2, outKey);
          } else {
            normalizeOne(col, row, o.direction === "desc", o.nulls === "first" ? 0 : 2, outKey);
          }
        }
        const list = this.#pRows[g];
        if (list === undefined) continue;
        const fullList = list.length >= kLimit;
        const cmp = fullList ? this.#compareTmpToStored(keys, list[kLimit - 1] ?? 0) : -1;
        if (fullList && (cmp > 0 || (cmp === 0 && !isRank))) {
          batchRejected++;
          continue;
        }
        if (inPlaceSingle && fullList && (list[0] ?? 0) >= baseRow) {
          const prevId = list[0] ?? 0;
          snapshotGroup(g, list, distinct[g] ?? 0);
          keep[prevId - baseRow] = row;
          this.#storeTuple(keys, prevId);
          this.#updateThreshold(g, prevId, gs, keys);
          batchRejected++;
          continue;
        }
        const newId = baseRow + kept;
        if (!this.#storeTuple(keys, newId)) {
          chargeFailed = true;
          break;
        }
        keep[kept++] = row;
        snapshotGroup(g, list, distinct[g] ?? 0);
        insertAndTrim(
          g,
          list,
          newId,
          fullList,
          cmp,
          (prevId) => this.#compareStored(keys, newId, prevId) >= 0,
          (tailId, kthId) => this.#compareStored(keys, tailId, kthId) > 0,
        );
      }
    }

    const rollbackBatch = (): void => {
      // Free any exact-decimal entries stored for rows in this rolled-back batch.
      for (const kd of keys) {
        if (kd.decExact === null || kd.decExact.size === 0) continue;
        for (let id = savedBase; id < savedBase + kept; id++) {
          const ex = kd.decExact.get(id);
          if (ex !== undefined) {
            kd.decExact.delete(id);
            this.charge.free(ex.bytes);
            this.#decExactBytes -= ex.bytes;
          }
        }
      }
      if (mutatedGroups !== null) {
        for (const { g, prev, prevDistinct } of mutatedGroups) {
          this.#pRows[g] = prev;
          distinct[g] = prevDistinct;
          if (isDenseRank) {
            if (prevDistinct >= kLimit)
              this.#updateThreshold(g, prev[prev.length - 1] ?? 0, gs, keys);
            else {
              gs.full[g] = 0;
              gs.threshScale[g] = -1;
            }
          } else if (prev.length >= kLimit) {
            this.#updateThreshold(g, prev[kLimit - 1] ?? 0, gs, keys);
          } else {
            gs.full[g] = 0;
            gs.threshScale[g] = -1;
          }
        }
      }
      this.#evicted = savedEvicted;
    };

    if (chargeFailed) {
      rollbackBatch();
      return false;
    }

    if (kept > 0) {
      const columns = this.#parts.maskColumns(batch.columns, batch.length);
      const sel = batch.selection === null && kept === count ? null : keep;
      const taken = this.store.append(columns, sel, 0, kept);
      if (taken < kept) {
        this.store.truncate(savedBase);
        rollbackBatch();
        return false;
      }
      this.#storedRows = savedBase + kept;
    }

    this.rowsIn += count;
    this.rejected += batchRejected;
    return true;
  }

  /**
   * Inline `dense_rank` Stage 2 + flat undo rollback for `k <= 64` (`#useDensePeers === true`).
   * Split from `add()` so both `row_number`/`rank` and `dense_rank` hot paths stay small for TurboFan.
   */
  #addDenseStage2(batch: Batch, count: number, accepted: number, batchRejected: number): boolean {
    const { accept, keep, keepGids, undoKind, undoA, undoB, undoTouched } = this.#batchScratch;
    const gs = this.#groupState;
    const full = gs.full;
    const distinct = gs.distinct;
    const orderBy = this.orderBy;
    const orderLen = orderBy.length;
    const keys = this.#keys;
    const kLimit = this.k;
    const baseRow = this.#storedRows;
    const savedBase = baseRow;
    const savedEvicted = this.#evicted;
    const orderCols = orderBy.map((o) => columnOf(batch.columns, o.column));
    const tuple = this.#tmpTuple;
    const usedInChunk = this.store.rows % this.store.chunkRows;
    const trackDenseUndo =
      this.#storeCanGrowInChunk ||
      usedInChunk === 0 ||
      usedInChunk + accepted > this.store.chunkRows ||
      this.#hasDecimalKey;
    const peerNext = this.#peerNext;
    const peerTail = this.#peerTail;
    const peerCount = this.#peerCount;
    const k0Vec = orderCols[0];
    const kd0 = keys[0];
    const fastI32Dense =
      orderLen === 1 &&
      kd0 !== undefined &&
      k0Vec?.form === "flat" &&
      k0Vec.validity === null &&
      this.#key0Layout === "i32" &&
      k0Vec.data.layout === "i32";

    let kept = 0;
    let undoLen = 0;
    let touchedLen = 0;
    let chargeFailed = false;

    if (fastI32Dense) {
      const vals = (k0Vec.data as { layout: "i32"; values: Int32Array }).values;
      const { hdr: kHdr, hi: kHi, lo: kLo } = kd0;
      const desc = this.#key0Desc;
      const hConst = desc ? 0xffff_ffff : 0;
      const threshI32 = gs.threshI32;
      for (let a = 0; a < accepted; a++) {
        const row = accept[a] ?? 0;
        const g = keepGids[a] ?? 0;
        const rawVal = vals[row] ?? 0;
        if (full[g] === 2 && sortsAfter(rawVal, threshI32[g] ?? 0, desc, false)) {
          batchRejected++;
          continue;
        }
        const list = this.#pRows[g];
        if (list === undefined) continue;
        let loWord = (rawVal ^ 0x8000_0000) >>> 0;
        if (desc) loWord = ~loWord >>> 0;
        const distNow = list.length;
        if (kLimit === 1 && distNow === 0) {
          const newId = baseRow + kept;
          keep[kept++] = row;
          kHdr[newId] = 1;
          kHi[newId] = hConst;
          kLo[newId] = loWord;
          peerNext[newId] = -1;
          peerTail[newId] = newId;
          peerCount[newId] = 1;
          list.push(newId);
          distinct[g] = 1;
          full[g] = 2;
          gs.threshHdr[g] = 1;
          gs.threshHi[g] = hConst;
          gs.threshLo[g] = loWord;
          threshI32[g] = rawVal;
          if (trackDenseUndo) {
            undoTouched[touchedLen++] = g;
            undoKind[undoLen] = 1;
            undoA[undoLen] = g;
            undoB[undoLen] = 0;
            undoLen++;
          }
          continue;
        }
        const fullDist = distNow >= kLimit;
        let cmp = -1;
        let lastRep = -1;
        if (fullDist) {
          lastRep = list[distNow - 1] ?? 0;
          const sh = kHdr[lastRep] ?? 0;
          const slo = kLo[lastRep] ?? 0;
          cmp = sh !== 1 ? (1 < sh ? -1 : 1) : loWord < slo ? -1 : loWord > slo ? 1 : 0;
          if (cmp > 0) {
            batchRejected++;
            continue;
          }
        }
        const newId = baseRow + kept;
        keep[kept++] = row;
        kHdr[newId] = 1;
        kHi[newId] = hConst;
        kLo[newId] = loWord;
        peerNext[newId] = -1;
        peerTail[newId] = newId;
        peerCount[newId] = 1;
        if (fullDist && cmp === 0) {
          const prevTail = peerTail[lastRep] ?? lastRep;
          peerNext[prevTail] = newId;
          peerTail[lastRep] = newId;
          peerCount[lastRep] = (peerCount[lastRep] ?? 1) + 1;
          if (trackDenseUndo) {
            undoKind[undoLen] = 0;
            undoA[undoLen] = lastRep;
            undoB[undoLen] = prevTail;
            undoLen++;
          }
        } else {
          let lo = 0;
          let hi = fullDist ? distNow - 1 : distNow;
          let matchedRep = -1;
          while (lo < hi) {
            const mid = (lo + hi) >>> 1;
            const rep = list[mid] ?? 0;
            this.denseComparisons++;
            const sh = kHdr[rep] ?? 0;
            const slo = kLo[rep] ?? 0;
            const c = sh !== 1 ? (1 < sh ? -1 : 1) : loWord < slo ? -1 : loWord > slo ? 1 : 0;
            if (c === 0) {
              matchedRep = rep;
              break;
            }
            if (c < 0) hi = mid;
            else lo = mid + 1;
          }
          if (matchedRep !== -1) {
            const prevTail = peerTail[matchedRep] ?? matchedRep;
            peerNext[prevTail] = newId;
            peerTail[matchedRep] = newId;
            peerCount[matchedRep] = (peerCount[matchedRep] ?? 1) + 1;
            if (trackDenseUndo) {
              undoKind[undoLen] = 0;
              undoA[undoLen] = matchedRep;
              undoB[undoLen] = prevTail;
              undoLen++;
            }
          } else {
            insertAt(list, lo, newId);
            if (trackDenseUndo) {
              undoTouched[touchedLen++] = g;
              undoKind[undoLen] = 1;
              undoA[undoLen] = g;
              undoB[undoLen] = lo;
              undoLen++;
            }
            if (fullDist) {
              const evictedRep = list.pop();
              if (evictedRep !== undefined) {
                this.#evicted += peerCount[evictedRep] ?? 1;
                if (trackDenseUndo) {
                  undoKind[undoLen] = 2;
                  undoA[undoLen] = g;
                  undoB[undoLen] = evictedRep;
                  undoLen++;
                }
              }
              const tailRep = list[list.length - 1];
              if (tailRep !== undefined) this.#updateThreshold(g, tailRep, gs, keys);
            } else {
              const nextDist = list.length;
              distinct[g] = nextDist;
              if (nextDist === kLimit) {
                const tailRep = list[kLimit - 1];
                if (tailRep !== undefined) this.#updateThreshold(g, tailRep, gs, keys);
              }
            }
          }
        }
      }
    } else {
      const live = k0Vec?.form === "flat" ? k0Vec : null;
      const liveData = live?.data;
      const liveValid = live?.validity ?? null;
      const liveI32 =
        this.#key0Layout === "i32" && liveData?.layout === "i32" ? liveData.values : null;
      const liveF64 =
        this.#key0Layout === "f64" && liveData?.layout === "f64" ? liveData.values : null;
      const liveDec =
        this.#key0Layout === "decimal" && liveData?.layout === "decimal" ? liveData : null;
      const decVals = liveDec?.coefficients.repr === "safe" ? liveDec.coefficients.values : null;
      const decWide = liveDec?.coefficients.repr === "wide" ? liveDec.coefficients.values : null;
      const decScale = liveDec?.scale ?? 0;
      const decScales = liveDec?.scale === null ? liveDec.scales : null;
      const decSpecials = liveDec?.specials ?? null;
      const hasLive = liveI32 !== null || liveF64 !== null || decVals !== null || decWide !== null;
      const maxSafe = Number.MAX_SAFE_INTEGER;
      const desc0 = this.#key0Desc;
      const threshI32 = gs.threshI32;
      const threshF64 = gs.threshF64;
      const threshScale = gs.threshScale;
      for (let a = 0; a < accepted; a++) {
        const row = accept[a] ?? 0;
        const g = keepGids[a] ?? 0;
        if (
          hasLive &&
          full[g] === 2 &&
          (liveValid === null || ((liveValid[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0)
        ) {
          let rejectLive = false;
          if (liveI32 !== null) {
            rejectLive = sortsAfter(liveI32[row] ?? 0, threshI32[g] ?? 0, desc0, false);
          } else if (liveF64 !== null) {
            rejectLive = floatSortsAfter(liveF64[row] ?? 0, threshF64[g] ?? 0, desc0, false);
          } else if (
            threshScale[g] === (decScales === null ? decScale : (decScales[row] ?? 0)) &&
            (decSpecials === null || decSpecials[row] === 0)
          ) {
            if (decVals !== null) {
              rejectLive = sortsAfter(decVals[row] ?? 0, threshF64[g] ?? 0, desc0, false);
            } else if (decWide !== null) {
              const num = Number(decWide[row] ?? 0n);
              if (num > -maxSafe && num < maxSafe) {
                rejectLive = sortsAfter(num, threshF64[g] ?? 0, desc0, false);
              }
            }
          }
          if (rejectLive) {
            batchRejected++;
            continue;
          }
        }
        for (let j = 0; j < orderLen; j++) {
          const o = orderBy[j];
          const col = orderCols[j];
          const outKey = tuple[j];
          if (o === undefined || col === undefined || outKey === undefined) continue;
          if (this.#keyIsDecimal[j]) {
            readDecimalKey(col, row, o.nulls === "first" ? 0 : 2, outKey);
          } else {
            normalizeOne(col, row, o.direction === "desc", o.nulls === "first" ? 0 : 2, outKey);
          }
        }
        const list = this.#pRows[g];
        if (list === undefined) continue;
        const distNow = list.length;
        const fullDist = distNow >= kLimit;
        const lastRep = fullDist ? (list[distNow - 1] ?? -1) : -1;
        const cmp = fullDist && lastRep !== -1 ? this.#compareTmpToStored(keys, lastRep) : -1;
        if (fullDist && cmp > 0) {
          batchRejected++;
          continue;
        }
        const newId = baseRow + kept;
        if (!this.#storeTuple(keys, newId)) {
          chargeFailed = true;
          break;
        }
        keep[kept++] = row;
        peerNext[newId] = -1;
        peerTail[newId] = newId;
        peerCount[newId] = 1;
        if (fullDist && cmp === 0 && lastRep !== -1) {
          const prevTail = peerTail[lastRep] ?? lastRep;
          peerNext[prevTail] = newId;
          peerTail[lastRep] = newId;
          peerCount[lastRep] = (peerCount[lastRep] ?? 1) + 1;
          if (trackDenseUndo) {
            undoKind[undoLen] = 0;
            undoA[undoLen] = lastRep;
            undoB[undoLen] = prevTail;
            undoLen++;
          }
        } else {
          let lo = 0;
          let hi = fullDist ? distNow - 1 : distNow;
          let matchedRep = -1;
          while (lo < hi) {
            const mid = (lo + hi) >>> 1;
            const rep = list[mid] ?? 0;
            this.denseComparisons++;
            const c = this.#compareStored(keys, newId, rep);
            if (c === 0) {
              matchedRep = rep;
              break;
            }
            if (c < 0) hi = mid;
            else lo = mid + 1;
          }
          if (matchedRep !== -1) {
            const prevTail = peerTail[matchedRep] ?? matchedRep;
            peerNext[prevTail] = newId;
            peerTail[matchedRep] = newId;
            peerCount[matchedRep] = (peerCount[matchedRep] ?? 1) + 1;
            if (trackDenseUndo) {
              undoKind[undoLen] = 0;
              undoA[undoLen] = matchedRep;
              undoB[undoLen] = prevTail;
              undoLen++;
            }
          } else {
            insertAt(list, lo, newId);
            if (trackDenseUndo) {
              undoTouched[touchedLen++] = g;
              undoKind[undoLen] = 1;
              undoA[undoLen] = g;
              undoB[undoLen] = lo;
              undoLen++;
            }
            if (fullDist) {
              const evictedRep = list.pop();
              if (evictedRep !== undefined) {
                this.#evicted += peerCount[evictedRep] ?? 1;
                if (trackDenseUndo) {
                  undoKind[undoLen] = 2;
                  undoA[undoLen] = g;
                  undoB[undoLen] = evictedRep;
                  undoLen++;
                }
              }
              const tailRep = list[list.length - 1];
              if (tailRep !== undefined) this.#updateThreshold(g, tailRep, gs, keys);
            } else {
              const nextDist = list.length;
              distinct[g] = nextDist;
              if (nextDist === kLimit) {
                const tailRep = list[kLimit - 1];
                if (tailRep !== undefined) this.#updateThreshold(g, tailRep, gs, keys);
              }
            }
          }
        }
      }
    }

    const rollbackDense = (): void => {
      for (const kd of keys) {
        if (kd.decExact === null || kd.decExact.size === 0) continue;
        for (let id = savedBase; id < savedBase + kept; id++) {
          const ex = kd.decExact.get(id);
          if (ex !== undefined) {
            kd.decExact.delete(id);
            this.charge.free(ex.bytes);
            this.#decExactBytes -= ex.bytes;
          }
        }
      }
      for (let i = undoLen - 1; i >= 0; i--) {
        const kind = undoKind[i];
        const a = undoA[i] ?? 0;
        const b = undoB[i] ?? 0;
        if (kind === 0) {
          peerNext[b] = -1;
          peerTail[a] = b;
          peerCount[a] = (peerCount[a] ?? 1) - 1;
        } else if (kind === 1) {
          this.#pRows[a]?.splice(b, 1);
        } else {
          this.#pRows[a]?.push(b);
        }
      }
      for (let t = 0; t < touchedLen; t++) {
        const g = undoTouched[t] ?? 0;
        const list = this.#pRows[g];
        const distCount = list?.length ?? 0;
        distinct[g] = distCount;
        if (distCount >= kLimit && list !== undefined) {
          const tailRep = list[kLimit - 1];
          if (tailRep !== undefined) this.#updateThreshold(g, tailRep, gs, keys);
        } else {
          gs.full[g] = 0;
          gs.threshScale[g] = -1;
        }
      }
      this.#evicted = savedEvicted;
    };

    if (chargeFailed) {
      rollbackDense();
      return false;
    }

    if (kept > 0) {
      const columns = this.#parts.maskColumns(batch.columns, batch.length);
      const sel = batch.selection === null && kept === count ? null : keep;
      const taken = this.store.append(columns, sel, 0, kept);
      if (taken < kept) {
        this.store.truncate(savedBase);
        rollbackDense();
        return false;
      }
      this.#storedRows = savedBase + kept;
    }

    this.rowsIn += count;
    this.rejected += batchRejected;
    return true;
  }

  /**
   * Computes an exact non-mutating k-th threshold across `list[0..sortedLen[g])` and
   * `list[sortedLen[g]..list.length)` during `#addBufferedStage2` so grouped arrivals (`g = i/N`)
   * reject worse rows in the same batch before `#storeTuple` / `store.append` while leaving
   * `list[0..prevLen)` and peer chains untouched for atomic rollback.
   */
  #tightenBatchThreshold(g: number): void {
    const list = this.#pRows[g];
    if (list === undefined) return;
    const gs = this.#groupState;
    const sLen = gs.sortedLen[g] ?? 0;
    const total = list.length;
    const tLen = total - sLen;
    if (tLen <= 0) return;
    const tail = this.#flushTail;
    tail.length = tLen;
    for (let i = 0; i < tLen; i++) tail[i] = list[sLen + i] ?? 0;

    const keys = this.#keys;
    const fastI32 = this.orderBy.length === 1 && this.#key0Layout === "i32";
    const kd0 = keys[0];
    const kHdr = kd0?.hdr;
    const kLo = kd0?.lo;
    const isDense = this.#useDensePeers;
    const cmp = (a: number, b: number): number => {
      if (isDense) this.denseComparisons++;
      if (fastI32 && kHdr !== undefined && kLo !== undefined) {
        const ah = kHdr[a] ?? 0;
        const bh = kHdr[b] ?? 0;
        if (ah !== bh) return ah < bh ? -1 : 1;
        const alo = kLo[a] ?? 0;
        const blo = kLo[b] ?? 0;
        return alo < blo ? -1 : alo > blo ? 1 : 0;
      }
      return this.#compareStored(keys, a, b);
    };

    this.#sortTailIds(tail, tLen, fastI32);
    const kLimit = this.k;
    let i = 0;
    let j = 0;
    let kthId = -1;
    if (isDense) {
      let distinct = 0;
      let prevId = -1;
      while (i < sLen || j < tLen) {
        let pick: number;
        if (i < sLen && (j >= tLen || cmp(list[i] ?? 0, tail[j] ?? 0) <= 0)) {
          pick = list[i++] ?? 0;
        } else {
          pick = tail[j++] ?? 0;
        }
        if (prevId === -1 || cmp(pick, prevId) !== 0) {
          prevId = pick;
          if (++distinct === kLimit) {
            kthId = pick;
            break;
          }
        }
      }
    } else {
      let pos = 0;
      while (i < sLen || j < tLen) {
        let pick: number;
        if (i < sLen && (j >= tLen || cmp(list[i] ?? 0, tail[j] ?? 0) <= 0)) {
          pick = list[i++] ?? 0;
        } else {
          pick = tail[j++] ?? 0;
        }
        if (++pos === kLimit) {
          kthId = pick;
          break;
        }
      }
    }
    if (kthId !== -1) this.#updateThreshold(g, kthId, gs, keys);
  }

  /**
   * Buffered Stage 2 + store append + post-flush for `k > 64` (`#useBuffered === true`).
   * Split from `add()` so both the `k <= 64` inline path and the `k > 64` buffered path stay
   * small enough for full TurboFan inlining.
   */
  #addBufferedStage2(
    batch: Batch,
    count: number,
    accepted: number,
    batchRejected: number,
  ): boolean {
    const { accept, keep, keepGids, undoA, undoTouched } = this.#batchScratch;
    const gs = this.#groupState;
    const full = gs.full;
    const sortedLen = gs.sortedLen;
    const touchGen = gs.touchGen;
    const orderBy = this.orderBy;
    const orderLen = orderBy.length;
    const keys = this.#keys;
    const kLimit = this.k;
    const isRank = this.#isRank;
    const keepTies = this.#keepTies;
    const useDensePeers = this.#useDensePeers;
    const peerNext = this.#peerNext;
    const peerTail = this.#peerTail;
    const peerCount = this.#peerCount;
    const baseRow = this.#storedRows;
    const savedBase = baseRow;
    const orderCols = orderBy.map((o) => columnOf(batch.columns, o.column));
    const tuple = this.#tmpTuple;
    let batchGen = ++this.#batchGen >>> 0;
    if (batchGen === 0) {
      touchGen.fill(0);
      this.#batchGen = 1;
      batchGen = 1;
    }
    const effectiveBufCap = Math.max(
      4,
      Math.min(this.#bufCap, Math.floor(65_536 / Math.max(1, this.#parts.groups))),
    );
    const k0Vec = orderCols[0];
    const kd0 = keys[0];
    const fastI32Single =
      orderLen === 1 &&
      kd0 !== undefined &&
      k0Vec?.form === "flat" &&
      k0Vec.validity === null &&
      this.#key0Layout === "i32" &&
      k0Vec.data.layout === "i32";

    let kept = 0;
    let dirtyAdded = 0;
    let touchedLen = 0;
    let tightenWork = 0;
    const syncBudget = this.#hasDecimalKey ? 256 : 16_384;
    const tightenBudget = syncBudget >>> 1;
    let chargeFailed = false;

    if (fastI32Single) {
      const vals = (k0Vec.data as { layout: "i32"; values: Int32Array }).values;
      const { hdr: kHdr, hi: kHi, lo: kLo } = kd0;
      const desc = this.#key0Desc;
      const hConst = desc ? 0xffff_ffff : 0;
      const threshI32 = gs.threshI32;
      const strictEq = !keepTies;
      for (let a = 0; a < accepted; a++) {
        const row = accept[a] ?? 0;
        const g = keepGids[a] ?? 0;
        const rawVal = vals[row] ?? 0;
        if (full[g] === 2 && sortsAfter(rawVal, threshI32[g] ?? 0, desc, strictEq)) {
          batchRejected++;
          continue;
        }
        const list = this.#pRows[g];
        if (list === undefined) continue;
        let loWord = (rawVal ^ 0x8000_0000) >>> 0;
        if (desc) loWord = ~loWord >>> 0;
        const newId = baseRow + kept;
        keep[kept++] = row;
        kHdr[newId] = 1;
        kHi[newId] = hConst;
        kLo[newId] = loWord;
        if (useDensePeers) {
          peerNext[newId] = -1;
          peerTail[newId] = newId;
          peerCount[newId] = 1;
        }
        if (touchGen[g] !== batchGen) {
          touchGen[g] = batchGen;
          undoTouched[touchedLen] = g;
          undoA[touchedLen] = list.length;
          touchedLen++;
        }
        const sLenNow = sortedLen[g] ?? 0;
        const wasSorted = isRank && full[g] === 2 && sLenNow >= kLimit && list.length === sLenNow;
        list.push(newId);
        if (wasSorted && rawVal === (threshI32[g] ?? 0)) {
          sortedLen[g] = list.length;
        } else {
          dirtyAdded++;
          // Mid-batch threshold tightening only pays off on grouped arrival (few distinct groups
          // per batch) and must stay within `tightenBudget` so scattered wide-key batches never
          // stall and post-batch `#flushGroup` still keeps half of `syncBudget`.
          const newLen = list.length;
          if (
            touchedLen <= 32 &&
            tightenWork + newLen <= tightenBudget &&
            !(full[g] === 2 && keepTies && rawVal === (threshI32[g] ?? 0))
          ) {
            if (full[g] === 0) {
              if (
                newLen === kLimit ||
                (newLen > kLimit && (newLen - kLimit) % effectiveBufCap === 0)
              ) {
                tightenWork += newLen;
                this.#tightenBatchThreshold(g);
              }
            } else {
              const pending = newLen - sLenNow;
              if (pending >= effectiveBufCap && pending % effectiveBufCap === 0) {
                tightenWork += newLen;
                this.#tightenBatchThreshold(g);
              }
            }
          }
        }
      }
    } else {
      const live = k0Vec?.form === "flat" ? k0Vec : null;
      const liveData = live?.data;
      const liveValid = live?.validity ?? null;
      const liveI32 =
        this.#key0Layout === "i32" && liveData?.layout === "i32" ? liveData.values : null;
      const liveF64 =
        this.#key0Layout === "f64" && liveData?.layout === "f64" ? liveData.values : null;
      const liveDec =
        this.#key0Layout === "decimal" && liveData?.layout === "decimal" ? liveData : null;
      const decVals = liveDec?.coefficients.repr === "safe" ? liveDec.coefficients.values : null;
      const decWide = liveDec?.coefficients.repr === "wide" ? liveDec.coefficients.values : null;
      const decScale = liveDec?.scale ?? 0;
      const decScales = liveDec?.scale === null ? liveDec.scales : null;
      const decSpecials = liveDec?.specials ?? null;
      const hasLive = liveI32 !== null || liveF64 !== null || decVals !== null || decWide !== null;
      const maxSafe = Number.MAX_SAFE_INTEGER;
      const desc0 = this.#key0Desc;
      const strictEq = !keepTies && orderLen === 1;
      const threshI32 = gs.threshI32;
      const threshF64 = gs.threshF64;
      const threshScale = gs.threshScale;
      for (let a = 0; a < accepted; a++) {
        const row = accept[a] ?? 0;
        const g = keepGids[a] ?? 0;
        if (
          hasLive &&
          full[g] === 2 &&
          (liveValid === null || ((liveValid[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0)
        ) {
          let rejectLive = false;
          if (liveI32 !== null) {
            rejectLive = sortsAfter(liveI32[row] ?? 0, threshI32[g] ?? 0, desc0, strictEq);
          } else if (liveF64 !== null) {
            rejectLive = floatSortsAfter(liveF64[row] ?? 0, threshF64[g] ?? 0, desc0, strictEq);
          } else if (
            threshScale[g] === (decScales === null ? decScale : (decScales[row] ?? 0)) &&
            (decSpecials === null || decSpecials[row] === 0)
          ) {
            if (decVals !== null) {
              rejectLive = sortsAfter(decVals[row] ?? 0, threshF64[g] ?? 0, desc0, strictEq);
            } else if (decWide !== null) {
              const num = Number(decWide[row] ?? 0n);
              if (num > -maxSafe && num < maxSafe) {
                rejectLive = sortsAfter(num, threshF64[g] ?? 0, desc0, strictEq);
              }
            }
          }
          if (rejectLive) {
            batchRejected++;
            continue;
          }
        }
        const list = this.#pRows[g];
        if (list === undefined) continue;
        for (let j = 0; j < orderLen; j++) {
          const o = orderBy[j];
          const col = orderCols[j];
          const outKey = tuple[j];
          if (o === undefined || col === undefined || outKey === undefined) continue;
          if (this.#keyIsDecimal[j]) {
            readDecimalKey(col, row, o.nulls === "first" ? 0 : 2, outKey);
          } else {
            normalizeOne(col, row, o.direction === "desc", o.nulls === "first" ? 0 : 2, outKey);
          }
        }
        const sLen = sortedLen[g] ?? 0;
        if (full[g] !== 0 && sLen >= kLimit) {
          const cmp = this.#compareTmpToStored(keys, list[kLimit - 1] ?? 0);
          if (cmp > 0 || (cmp === 0 && !keepTies)) {
            batchRejected++;
            continue;
          }
        }
        const newId = baseRow + kept;
        if (!this.#storeTuple(keys, newId)) {
          chargeFailed = true;
          break;
        }
        keep[kept++] = row;
        if (useDensePeers) {
          peerNext[newId] = -1;
          peerTail[newId] = newId;
          peerCount[newId] = 1;
        }
        if (touchGen[g] !== batchGen) {
          touchGen[g] = batchGen;
          undoTouched[touchedLen] = g;
          undoA[touchedLen] = list.length;
          touchedLen++;
        }
        list.push(newId);
        dirtyAdded++;
        const newLen = list.length;
        if (touchedLen <= 32 && tightenWork + newLen <= tightenBudget) {
          if (full[g] === 0) {
            if (
              newLen === kLimit ||
              (newLen > kLimit && (newLen - kLimit) % effectiveBufCap === 0)
            ) {
              tightenWork += newLen;
              this.#tightenBatchThreshold(g);
            }
          } else {
            const pending = newLen - sLen;
            if (pending >= effectiveBufCap && pending % effectiveBufCap === 0) {
              tightenWork += newLen;
              this.#tightenBatchThreshold(g);
            }
          }
        }
      }
    }

    const rollbackBuffered = (): void => {
      for (const kd of keys) {
        if (kd.decExact === null || kd.decExact.size === 0) continue;
        for (let id = savedBase; id < savedBase + kept; id++) {
          const ex = kd.decExact.get(id);
          if (ex !== undefined) {
            kd.decExact.delete(id);
            this.charge.free(ex.bytes);
            this.#decExactBytes -= ex.bytes;
          }
        }
      }
      for (let t = 0; t < touchedLen; t++) {
        const g = undoTouched[t] ?? 0;
        const prevLen = undoA[t] ?? 0;
        const list = this.#pRows[g];
        if (list !== undefined) list.length = prevLen;
        const prevSorted = Math.min(sortedLen[g] ?? 0, prevLen);
        sortedLen[g] = prevSorted;
        if (prevSorted >= kLimit && list !== undefined) {
          const kthId = list[kLimit - 1];
          if (kthId !== undefined) this.#updateThreshold(g, kthId, gs, keys);
        } else {
          gs.full[g] = 0;
          gs.threshScale[g] = -1;
        }
      }
    };

    if (chargeFailed) {
      rollbackBuffered();
      return false;
    }

    if (kept > 0) {
      const columns = this.#parts.maskColumns(batch.columns, batch.length);
      const sel = batch.selection === null && kept === count ? null : keep;
      const taken = this.store.append(columns, sel, 0, kept);
      if (taken < kept) {
        this.store.truncate(savedBase);
        rollbackBuffered();
        return false;
      }
      this.#storedRows = savedBase + kept;
      this.#dirtyCount += dirtyAdded;
      // Bound synchronous flush work per `add()` so many wide-key groups or huge tie plateaus
      // hitting their cap in one batch flush cooperatively via `flushPendingJob(slice)` instead
      // of stalling > 8 ms, while cheap INT flushes stay synchronous without Promise overhead.
      const queued = gs.flushQueued;
      let syncWork = tightenWork;
      for (let t = 0; t < touchedLen; t++) {
        const g = undoTouched[t] ?? 0;
        const list = this.#pRows[g];
        if (list === undefined) continue;
        const sLen = sortedLen[g] ?? 0;
        if (list.length <= sLen) continue;
        const limit =
          !useDensePeers && isRank && sLen > kLimit * 2
            ? Math.min(2_048, Math.max(effectiveBufCap, sLen >>> 2))
            : effectiveBufCap;
        // Never flush a group before it reaches `kLimit` rows: a partial group cannot evict
        // anything or set a threshold, and keeping its tail unflushed lets `#sampleAntiSorted()`
        // inspect arrival order cleanly.
        if (list.length >= kLimit && (sLen < kLimit || list.length - sLen >= limit)) {
          if (syncWork + list.length <= syncBudget) {
            syncWork += list.length;
            this.#flushGroup(g);
          } else if (queued[g] === 0) {
            queued[g] = 1;
            this.#flushQueue.push(g);
          }
        }
      }
    }

    this.rowsIn += count;
    this.rejected += batchRejected;
    return true;
  }

  /** Synchronous emission-plan helper for unit tests; WindowOperator uses `planEmitJob(slice)`. */
  planEmit(): GroupedTopKPlan | null {
    return runToEnd(this.planEmitJob(new Slice(Number.POSITIVE_INFINITY)));
  }

  /**
   * Cooperatively build the sorted partition & candidate emission plan in bounded slices
   * (charged; null when grant refuses). Reuses `starts` as `sortOrderJob` scratch before filling
   * offsets so no separate temporary buffer or transfer is needed, and releases uncommitted plan
   * buffers cleanly in `finally` on refusal or abort.
   */
  *planEmitJob(slice: Slice): SlicedJob<GroupedTopKPlan | null> {
    yield* this.#flushAllPendingJob(slice);
    const groups = this.#parts.groups;
    const useDensePeers = this.#useDensePeers;
    const totalOut = this.liveRows;
    const planBytes = 4 * totalOut + 8 * totalOut + 4 * (groups + 1) + 4 * groups;
    if (!this.charge.allocate(planBytes)) return null;
    const ids = new Int32Array(totalOut);
    const ranks = new Float64Array(totalOut);
    const starts = new Int32Array(groups + 1);
    const groupOf = new Int32Array(groups);
    const planViews: ArrayBufferView[] = [ids, ranks, starts, groupOf];
    const planOwner = new WindowOwner<object>(planViews, this.charge, planBytes);
    planOwner.ownAll(planViews);
    let committed = false;
    try {
      yield* this.#parts.sortOrderJob(groupOf, starts.subarray(0, groups), slice);

      const keys = this.#keys;
      const isDenseRank = this.#isDenseRank;
      const keepTies = this.#keepTies;
      let pos = 0;
      for (let r = 0; r < groups; r++) {
        const g = groupOf[r] ?? 0;
        starts[r] = pos;
        if (useDensePeers) {
          const list = this.#pRows[g];
          if (list !== undefined) {
            const peerNext = this.#peerNext;
            for (let bIdx = 0; bIdx < list.length; bIdx++) {
              const rank = bIdx + 1;
              let cur = list[bIdx] ?? -1;
              while (cur !== -1) {
                if (pos >= totalOut) throw new RangeError("Circular dense_rank peer chain");
                ids[pos] = cur;
                ranks[pos] = rank;
                pos++;
                cur = peerNext[cur] ?? -1;
                if ((pos & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
              }
            }
          }
        } else {
          const list = this.#pRows[g];
          if (list !== undefined) {
            let rank = 1;
            for (let j = 0; j < list.length; j++) {
              const id = list[j] ?? 0;
              if (keepTies && j > 0 && this.#compareStored(keys, list[j - 1] ?? 0, id) !== 0) {
                rank = isDenseRank ? rank + 1 : j + 1;
              }
              ids[pos] = id;
              ranks[pos] = keepTies ? rank : j + 1;
              pos++;
              if ((pos & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
            }
          }
        }
        if ((r & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
      }
      starts[groups] = pos;
      this.#retire(this.#emitWork, this.#emitBytes);
      this.#emitWork = [ids, ranks, starts, groupOf];
      this.#emitBytes = planBytes;
      this.#reown();
      committed = true;
      return { ids, ranks, starts, groupOf, totalOut };
    } finally {
      if (!committed) planOwner.release();
    }
  }

  /** Partition `gid`'s value as a one-row vector (same semantics as `GroupedRows.partitionValue`). */
  partitionValue(gid: number): FlatVector | null {
    return this.#parts.partitionValue(gid);
  }

  /** Live candidate row ids across all partitions (convenience wrapper over `liveRowIdsByChunk`). */
  liveRowIds(): { ids: Int32Array; gids: Int32Array; count: number } {
    const { ids, gids, count } = this.liveRowIdsByChunk();
    return { ids, gids, count };
  }

  /**
   * Live candidate row ids bucketed by `store` chunk (`[offsets[c] .. offsets[c + 1])`),
   * allowing reverse-chunk draining that truncates `store` as each chunk moves out.
   */
  liveRowIdsByChunk(): {
    ids: Int32Array;
    gids: Int32Array;
    offsets: Int32Array;
    count: number;
  } {
    return runToEnd(this.liveRowIdsByChunkJob(new Slice(Number.POSITIVE_INFINITY)));
  }

  /**
   * Cooperative version of `liveRowIdsByChunk()` that slices pending flushes and both counting
   * and scatter passes in `SLICE_ROWS` steps so fallback / handover never stalls > 8 ms.
   * When `chargeLists` is true, charges the temporary `ids`, `gids`, and `offsets` arrays on
   * `this.charge` if room is available and returns a `release()` callback for `finally`.
   */
  *liveRowIdsByChunkJob(
    slice: Slice,
    chargeLists = false,
  ): SlicedJob<{
    ids: Int32Array;
    gids: Int32Array;
    offsets: Int32Array;
    count: number;
    release: () => void;
  }> {
    yield* this.#flushAllPendingJob(slice);
    const groups = this.#parts.groups;
    const chunks = this.store.chunkCount;
    const shift = this.store.chunkShift;
    const offsets = new Int32Array(chunks + 1);
    const useDensePeers = this.#useDensePeers;
    const peerNext = this.#peerNext;
    let total = 0;
    if (useDensePeers) {
      for (let g = 0; g < groups; g++) {
        const list = this.#pRows[g];
        if (list === undefined) continue;
        for (const rep of list) {
          let cur = rep;
          while (cur !== -1) {
            if (total >= this.#storedRows) throw new RangeError("Circular dense_rank peer chain");
            total++;
            const c = cur >>> shift;
            offsets[c + 1] = (offsets[c + 1] ?? 0) + 1;
            cur = peerNext[cur] ?? -1;
            if ((total & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
          }
        }
        if ((g & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
      }
    } else {
      for (let g = 0; g < groups; g++) {
        const list = this.#pRows[g];
        if (list === undefined) continue;
        total += list.length;
        for (const id of list) {
          const c = id >>> shift;
          offsets[c + 1] = (offsets[c + 1] ?? 0) + 1;
        }
        if ((g & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
      }
    }
    for (let c = 0; c < chunks; c++) offsets[c + 1] = (offsets[c + 1] ?? 0) + (offsets[c] ?? 0);
    const listBytes = total * 8 + (chunks + 1) * 4;
    const charged = chargeLists && listBytes > 0 && this.charge.allocate(listBytes);
    const ids = new Int32Array(total);
    const gids = new Int32Array(total);
    const listOwner = charged
      ? new WindowOwner<object>([ids, gids, offsets], this.charge, listBytes)
      : null;
    if (listOwner !== null) listOwner.ownAll([ids, gids, offsets]);
    let committed = false;
    try {
      const cursor = offsets.slice(0, chunks);
      let placed = 0;
      if (useDensePeers) {
        for (let g = 0; g < groups; g++) {
          const list = this.#pRows[g];
          if (list === undefined) continue;
          for (const rep of list) {
            let cur = rep;
            while (cur !== -1) {
              const c = cur >>> shift;
              const pos = cursor[c] ?? 0;
              cursor[c] = pos + 1;
              ids[pos] = cur;
              gids[pos] = g;
              cur = peerNext[cur] ?? -1;
              if ((++placed & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
            }
          }
          if ((g & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
        }
      } else {
        for (let g = 0; g < groups; g++) {
          const list = this.#pRows[g];
          if (list === undefined) continue;
          for (const id of list) {
            const c = id >>> shift;
            const pos = cursor[c] ?? 0;
            cursor[c] = pos + 1;
            ids[pos] = id;
            gids[pos] = g;
            if ((++placed & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
          }
          if ((g & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
        }
      }
      committed = true;
      return {
        ids,
        gids,
        offsets,
        count: total,
        release: () => {
          listOwner?.release();
        },
      };
    } finally {
      if (!committed) listOwner?.release();
    }
  }

  /**
   * Releases per-group tracking buffers and key arrays while keeping `store` (and `#parts` when
   * needed to reconstruct a skipped partition column) so fallback can drain `store` without
   * holding tracking memory alongside the target operator.
   */
  releaseTracking(): void {
    if (this.#closed) return;
    if (this.#decExactBytes > 0) {
      this.charge.free(this.#decExactBytes);
      this.#decExactBytes = 0;
    }
    this.#owned.release();
    this.#pRows.length = 0;
    this.#flushQueue.length = 0;
    if (!this.#parts.skipped) this.#parts.close();
  }

  /** Reconstruct a skipped partition column for `gids[from .. from + count)` as a dictionary vector. */
  partitionColumnFor(
    gids: Int32Array,
    from: number,
    count: number,
    charge?: ByteCharge,
  ): Vector | { readonly needed: number } | null {
    return this.#parts.reconstructColumn(gids, from, count, charge);
  }

  releaseReconstruct(): void {
    this.#parts.releaseReconstruct();
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.store.close();
    this.#parts.close();
    if (this.#decExactBytes > 0) {
      this.charge.free(this.#decExactBytes);
      this.#decExactBytes = 0;
    }
    this.#owned.release();
    this.#pRows.length = 0;
    this.#flushQueue.length = 0;
  }
}

/** Ranges up to this many rows are insertion-sorted. */
const SMALL_RANGE = 32;
/** Digits of 11 bits for ranges of at least DIGIT_BUCKETS rows, else 8. */
const DIGIT_BITS = 11;
const DIGIT_BUCKETS = 1 << DIGIT_BITS;

/** Words of the MSD stack for n rows: pending ranges are disjoint, each > SMALL_RANGE. */
function stackWords(n: number): number {
  return 2 * (Math.floor(n / (SMALL_RANGE + 1)) + 2);
}

/**
 * MSD radix of `radix.{ids,lo,hi}A[s … e)` by (hi, lo) unsigned: each range's first varying bit
 * (or-and masks) picks its digit, 11 bits for large ranges and 8 for small ones, scattered
 * through the B buffers; ranges of at most SMALL_RANGE rows are insertion-sorted. Bits every
 * row of a range shares are skipped without a pass.
 */
function* msdWords(radix: RadixBuffers, s: number, e: number, slice: Slice): SlicedJob<void> {
  const { idsA: ia, loA: la, hiA: ha, idsB: ib, loB: lb, hiB: hb, counts, starts, stack } = radix;
  let top = 0;
  stack[top++] = s;
  stack[top++] = e;
  while (top > 0) {
    const hi = stack[--top] ?? 0;
    const lo = stack[--top] ?? 0;
    const n = hi - lo;
    if (n <= SMALL_RANGE) {
      insertionWords(ia, la, ha, lo, hi);
      continue;
    }
    let orHi = 0;
    let andHi = 0xffff_ffff;
    let orLo = 0;
    let andLo = 0xffff_ffff;
    for (let i = lo; i < hi; i++) {
      const h = ha[i] ?? 0;
      const l = la[i] ?? 0;
      orHi |= h;
      andHi &= h;
      orLo |= l;
      andLo &= l;
    }
    const varyHi = (orHi ^ andHi) >>> 0;
    const varyLo = (orLo ^ andLo) >>> 0;
    if (varyHi === 0 && varyLo === 0) continue;
    const high = varyHi !== 0;
    const top1 = 31 - Math.clz32(high ? varyHi : varyLo);
    const bits = n >= DIGIT_BUCKETS ? DIGIT_BITS : 8;
    const shift = Math.max(0, top1 + 1 - bits);
    const mask = (1 << bits) - 1;
    const buckets = mask + 1;
    const src = high ? ha : la;
    counts.fill(0, 0, buckets + 1);
    for (let i = lo; i < hi; i++) {
      const d = ((src[i] ?? 0) >>> shift) & mask;
      counts[d + 1] = (counts[d + 1] ?? 0) + 1;
    }
    for (let d = 0; d < buckets; d++) counts[d + 1] = (counts[d + 1] ?? 0) + (counts[d] ?? 0);
    starts.set(counts.subarray(0, buckets + 1));
    for (let i = lo; i < hi; i++) {
      const d = ((src[i] ?? 0) >>> shift) & mask;
      const at = lo + (counts[d] ?? 0);
      counts[d] = (counts[d] ?? 0) + 1;
      ib[at] = ia[i] ?? 0;
      lb[at] = la[i] ?? 0;
      hb[at] = ha[i] ?? 0;
    }
    ia.set(ib.subarray(lo, hi), lo);
    la.set(lb.subarray(lo, hi), lo);
    ha.set(hb.subarray(lo, hi), lo);
    for (let d = 0; d < buckets; d++) {
      const a = lo + (starts[d] ?? 0);
      const b = lo + (starts[d + 1] ?? 0);
      if (b - a > SMALL_RANGE) {
        if (top + 2 > stack.length) throw new RangeError("Window sort stack overflow");
        stack[top++] = a;
        stack[top++] = b;
      } else if (b - a > 1) insertionWords(ia, la, ha, a, b);
    }
    if (n > SLICE_ROWS && slice.due()) yield;
  }
}

/** Insertion sort of the parallel arrays `[s … e)` by (hi, lo) unsigned. */
function insertionWords(
  ids: Int32Array,
  lo: Uint32Array,
  hi: Uint32Array,
  s: number,
  e: number,
): void {
  for (let i = s + 1; i < e; i++) {
    const id = ids[i] ?? 0;
    const l = lo[i] ?? 0;
    const h = hi[i] ?? 0;
    let j = i - 1;
    for (; j >= s; j--) {
      const hj = hi[j] ?? 0;
      if (hj < h || (hj === h && (lo[j] ?? 0) <= l)) break;
      ids[j + 1] = ids[j] ?? 0;
      lo[j + 1] = lo[j] ?? 0;
      hi[j + 1] = hi[j] ?? 0;
    }
    ids[j + 1] = id;
    lo[j + 1] = l;
    hi[j + 1] = h;
  }
}

/** The LSD passes' double buffers (charged by `sortBytes`). */
class RadixBuffers {
  readonly idsA: Int32Array;
  readonly idsB: Int32Array;
  readonly loA: Uint32Array;
  readonly loB: Uint32Array;
  readonly hiA: Uint32Array;
  readonly hiB: Uint32Array;
  readonly rankA: Uint32Array;
  readonly rankB: Uint32Array;
  readonly counts = new Int32Array(DIGIT_BUCKETS + 1);
  readonly starts = new Int32Array(DIGIT_BUCKETS + 1);
  readonly stack: Int32Array;
  constructor(n: number) {
    this.stack = new Int32Array(stackWords(n));
    this.idsA = new Int32Array(n);
    this.idsB = new Int32Array(n);
    this.loA = new Uint32Array(n);
    this.loB = new Uint32Array(n);
    this.hiA = new Uint32Array(n);
    this.hiB = new Uint32Array(n);
    this.rankA = new Uint32Array(n);
    this.rankB = new Uint32Array(n);
  }
}

/**
 * Peer breaks of `ids[s … e)`, already ordered on its first key (`la`/`ha` words by position,
 * `header` by id): each run equal on the first key is ordered by `compare` (the other keys, stable;
 * `scratch` is the merge buffer) and `breaks` marks where its peers change. Every row and every
 * comparison counts toward a deadline check (`SLICE_ROWS` rows, `Slice.tick` comparisons): a
 * partition equal on its first key is one run, whose scan and peer comparisons otherwise ran
 * without one, so it could neither yield nor be cancelled (Astra 1.0 review, P3).
 */
export function* peerBreaksJob(
  ids: Int32Array,
  breaks: Uint8Array,
  la: Uint32Array,
  ha: Uint32Array,
  header: Uint8Array | null,
  scratch: Int32Array,
  s: number,
  e: number,
  compare: (a: number, b: number) => number,
  slice: Slice,
): SlicedJob<void> {
  let start = s;
  let rows = 0;
  for (let i = s + 1; i <= e; i++) {
    if (++rows >= SLICE_ROWS) {
      rows = 0;
      if (slice.due()) yield;
    }
    if (
      i < e &&
      la[i] === la[i - 1] &&
      ha[i] === ha[i - 1] &&
      (header === null || header[ids[i] ?? 0] === header[ids[i - 1] ?? 0])
    ) {
      breaks[i] = 0;
      continue;
    }
    if (i < e) breaks[i] = 1;
    if (i - start > 1) {
      if (i - start > SMALL_RANGE)
        yield* mergeSortJob(ids.subarray(start, i), scratch.subarray(start, i), compare, slice);
      else insertionSort(ids, start, i, compare);
      for (let j = start + 1; j < i; j++) {
        breaks[j] = compare(ids[j - 1] ?? 0, ids[j] ?? 0) === 0 ? 0 : 1;
        if (slice.tick()) yield;
      }
    }
    start = i;
  }
}

/** Stable insertion sort of `ids[s … e)` by `compare`. */
function insertionSort(
  ids: Int32Array,
  s: number,
  e: number,
  compare: (a: number, b: number) => number,
): void {
  for (let i = s + 1; i < e; i++) {
    const value = ids[i] ?? 0;
    let j = i - 1;
    for (; j >= s && compare(ids[j] ?? 0, value) > 0; j--) ids[j + 1] = ids[j] ?? 0;
    ids[j + 1] = value;
  }
}

function columnOf(columns: readonly Vector[], c: number): Vector {
  const column = columns[c];
  if (column === undefined) throw new RangeError(`No column ${String(c)}`);
  return column;
}
