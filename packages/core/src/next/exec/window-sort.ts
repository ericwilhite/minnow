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
import { SLICE_ROWS, type Slice, type SlicedJob } from "./slices.js";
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

/** Whether a window over these keys can use the grouped sort (see the module comment). */
export function groupedSortable(
  types: readonly PhysicalType[],
  partitionBy: readonly number[],
  orderBy: readonly SortColumn[],
): boolean {
  if (partitionBy.length > 1) return false;
  const part = partitionBy[0];
  if (part !== undefined) {
    const type = types[part];
    if (type === undefined || partKind(type) === null) return false;
  }
  return orderBy.every((key) => {
    const type = types[key.column];
    return type !== undefined && orderable(type) && isByteCollation(key.collation);
  });
}

/** Whether a bounded top-K window can use `GroupedTopK` (adds `decimal` ORDER BY keys). */
export function groupedTopKSortable(
  types: readonly PhysicalType[],
  partitionBy: readonly number[],
  orderBy: readonly SortColumn[],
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
      (orderable(type) || type.kind === "decimal") &&
      isByteCollation(key.collation)
    );
  });
}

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

/** Rows held for a window, with partition ids and normalized order keys (module comment). */
export class GroupedRows {
  readonly store: ColumnStore;
  rows = 0;
  #capacity = 0;
  #arrays: WindowOwner<{ gids: Int32Array; keys: KeyWords[] }>;
  readonly #part: number | null;
  readonly #partKind: PartKind | null;
  readonly #bytes: ByteSet | null;
  readonly #numbers: WindowOwner<Map<number | bigint, number>> | null;
  /** Number-kind partition values by id (ranked at the sort). */
  readonly #values: Array<number | bigint> = [];
  #groups = 0;
  #nullGroup = -1;
  /** The last dictionary's translation, code → partition id (−1 untranslated). */
  #dictionaryId = -1;
  #translated: WindowOwner<Int32Array> | null = null;
  #sortWork: WindowOwner<object[]> | null = null;
  #closed = false;
  /** Byte-set id → partition id (the null group may sit between them). */
  readonly #byteGroup: number[] = [];
  #fallbackOffsets: Int32Array | null = null;
  #fallbackSetOf = new Int32Array(0);
  /** First-key arrival monotonicity: when true, stable partitioning leaves every partition sorted. */
  #firstOrdered = true;
  #firstStrict = true;
  #hasFirstRow = false;
  #lastFirstHdr = 0;
  #lastFirstHi = 0;
  #lastFirstLo = 0;

  /**
   * A text or bytes partition column nothing else reads is not stored (its rows hold a
   * placeholder bool): its values are the byte set's, and `batchColumns` rebuilds it.
   */
  readonly #skipped: boolean;
  readonly #placeholder: FlatVector = {
    form: "flat",
    type: { kind: "bool" },
    length: 1,
    validity: null,
    data: { layout: "bool", values: new Uint8Array(1) },
  };

  constructor(
    readonly types: readonly PhysicalType[],
    partitionBy: readonly number[],
    orderBy: readonly SortColumn[],
    readonly charge: ByteCharge,
    /** Whether something other than the partitioning reads the partition column. */
    partitionRead = true,
  ) {
    this.#part = partitionBy[0] ?? null;
    const partType = this.#part === null ? undefined : types[this.#part];
    this.#partKind = partType === undefined ? null : partKind(partType);
    this.#skipped = this.#partKind === "bytes" && !partitionRead;
    // Chunks of 2,048 rows (no byte target: a target stops appends at the first full chunk).
    this.store = new ColumnStore(
      this.#skipped ? types.map((type, c) => (c === this.#part ? { kind: "bool" } : type)) : types,
      charge,
    );
    this.#bytes = this.#partKind === "bytes" ? new ByteSet(charge) : null;
    this.#numbers =
      this.#partKind === "i32" || this.#partKind === "int64"
        ? new WindowOwner(new Map<number | bigint, number>(), charge, 0)
        : null;
    if (this.#part === null) this.#groups = 1;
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
    return this.#groups;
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
    if (!this.#partitionIds(batch.columns, ids, count, base)) return false;
    const keys = this.#heldArrays.keys;
    for (let k = 0; k < keys.length; k++) {
      const key = keys[k];
      if (
        key !== undefined &&
        !this.#normalize(key, columnOf(batch.columns, key.key.column), ids, count, base, k === 0)
      )
        return false;
    }
    const columns = this.#skipped
      ? batch.columns.map((vector, c): Vector =>
          c === this.#part
            ? {
                form: "constant",
                type: { kind: "bool" },
                length: batch.length,
                value: this.#placeholder,
              }
            : vector,
        )
      : batch.columns;
    const taken = this.store.append(columns, ids, 0, count);
    if (taken < count) {
      // Partition ids handed out for this batch stay (an id without rows ranks like any other).
      this.store.truncate(base);
      return false;
    }
    this.rows = base + count;
    return true;
  }

  /** Partition ids of the batch's rows into `gids[base …]`; false when refused. */
  #partitionIds(
    columns: readonly Vector[],
    ids: Uint16Array | null,
    count: number,
    base: number,
  ): boolean {
    const gids = this.#heldArrays.gids;
    if (this.#part === null) {
      gids.fill(0, base, base + count);
      return true;
    }
    const vector = columnOf(columns, this.#part);
    if (vector.form === "constant") {
      const id = this.#idOf(vector.value, 0);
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
      if (ids === null && bits === null) {
        for (let k = 0; k < count; k++) {
          const code = codes[k] ?? 0;
          let id = translation[code] ?? 0;
          if (id < 0) {
            id = this.#idOf(vector.dictionary, code);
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
        const row = ids === null ? k : (ids[k] ?? 0);
        if (bits !== null && ((bits[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) {
          const id = this.#nullId();
          gids[base + k] = id;
          continue;
        }
        const code = codes[row] ?? 0;
        let id = translation[code] ?? -1;
        if (id < 0) {
          id = this.#idOf(vector.dictionary, code);
          if (id < 0) {
            // The translation stays valid for the codes done; the batch is refused whole.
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
      const id = this.#idOf(vector, ids === null ? k : (ids[k] ?? 0));
      if (id < 0) return false;
      gids[base + k] = id;
    }
    return true;
  }

  #nullId(): number {
    if (this.#nullGroup < 0) {
      this.#nullGroup = this.#groups++;
      this.#values.push(0);
    }
    return this.#nullGroup;
  }

  /** The partition id of slot `slot` of a flat vector; −1 when refused. */
  #idOf(flat: FlatVector, slot: number): number {
    const bits = flat.validity;
    if (bits !== null && ((bits[slot >>> 5] ?? 0) & (1 << (slot & 31))) === 0)
      return this.#nullId();
    const data = flat.data;
    if (this.#bytes !== null && data.layout === "varlen") {
      const before = this.#bytes.size;
      const set = this.#bytes.add(data.bytes, data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0);
      if (set < 0) return -1;
      if (this.#bytes.size > before) {
        this.#values[this.#groups] = set;
        return this.#newGroup(set);
      }
      return this.#byteGroup[set] ?? -1;
    }
    const owner = this.#numbers;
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
    if (!this.charge.allocate(64)) return -1;
    owner.addCharge(64);
    const id = this.#groups++;
    numbers.set(value, id);
    this.#values.push(value);
    return id;
  }

  #newGroup(set: number): number {
    const id = this.#groups++;
    this.#byteGroup[set] = id;
    return id;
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

  /**
   * Partition `gid`'s value as a one-row vector of the partition column's type (a view: copy it
   * before the next `add`). Null for a window without PARTITION BY.
   */
  partitionValue(gid: number): FlatVector | null {
    const part = this.#part;
    if (part === null) return null;
    const type = this.types[part] ?? { kind: "int32", bits: 32 };
    const validity = gid === this.#nullGroup ? new Uint32Array(1) : null;
    const set = this.#bytes;
    if (set !== null) {
      const id = validity === null ? (this.#values[gid] as number) : -1;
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
    const value = this.#values[gid] ?? 0;
    if (type.kind === "bool")
      return {
        form: "flat",
        type,
        length: 1,
        validity,
        data: { layout: "bool", values: Uint8Array.of(Number(value)) },
      };
    if (this.#partKind === "i32")
      return {
        form: "flat",
        type,
        length: 1,
        validity,
        data: { layout: "i32", values: Int32Array.of(Number(value)) },
      };
    return {
      form: "flat",
      type,
      length: 1,
      validity,
      data: {
        layout: "int64",
        values:
          typeof value === "bigint"
            ? { repr: "int64", values: BigInt64Array.of(value) }
            : { repr: "safe", values: Float64Array.of(value) },
      },
    };
  }

  /**
   * Chunk k's rows as a batch of the input's columns (the fallback to the sort operator): a
   * skipped partition column comes back as a dictionary vector over the byte set.
   */
  batchColumns(k: number): Vector[] {
    const store = this.store;
    const columns: Vector[] = this.types.map((_, c) => store.chunk(c, k));
    const part = this.#part;
    const set = this.#bytes;
    if (!this.#skipped || part === null || set === null) return columns;
    const length = columns[0]?.length ?? 0;
    if (this.#fallbackOffsets === null) {
      // Once (rows no longer arrive): the set's entries as a dictionary, and gid → entry.
      const offsets = new Int32Array(set.size + 1);
      for (let id = 0; id < set.size; id++) offsets[id + 1] = set.ends[id] ?? 0;
      const setOf = new Int32Array(this.#groups).fill(-1);
      this.#byteGroup.forEach((gid, id) => {
        setOf[gid] = id;
      });
      this.#fallbackOffsets = offsets;
      this.#fallbackSetOf = setOf;
    }
    const offsets = this.#fallbackOffsets;
    const setOf = this.#fallbackSetOf;
    const codes = new Int32Array(length);
    let validity: Uint32Array | null = null;
    const base = k * store.chunkRows;
    const gids = this.#heldArrays.gids;
    for (let i = 0; i < length; i++) {
      const id = setOf[gids[base + i] ?? 0] ?? -1;
      if (id < 0) {
        validity ??= new Uint32Array(Math.ceil(length / 32)).fill(0xffff_ffff);
        validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
      } else codes[i] = id;
    }
    columns[part] = {
      form: "dictionary",
      type: this.types[part] ?? { kind: "text" },
      length,
      codes,
      validity,
      dictionary: {
        form: "flat",
        type: this.types[part] ?? { kind: "text" },
        length: set.size,
        validity: null,
        data: { layout: "varlen", bytes: set.arena, offsets },
      },
      dictionaryId: newDictionaryId(),
    };
    return columns;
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
    const groups = this.#groups;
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
    const groups = this.#groups;
    const needsRadix = this.#needsRadix();
    const bytes = this.sortBytes();
    if (!this.charge.allocate(bytes)) return null;
    const allocations: object[] = [];
    const work = (this.#sortWork = new WindowOwner(allocations, this.charge, bytes));
    // Partition ranks: ascending values, NULL last.
    const order = Array.from({ length: groups }, (_, g) => g);
    const values = this.#values;
    const set = this.#bytes;
    const nullGroup = this.#nullGroup;
    const rankOf = new Int32Array(groups);
    allocations.push(order, rankOf);
    work.own(rankOf);
    if (groups > 1) {
      if (set !== null) {
        const arena = set.arena;
        const bStarts = set.starts;
        const bEnds = set.ends;
        order.sort((a, b) => {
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
        });
      } else {
        order.sort((a, b) => {
          if (a === nullGroup || b === nullGroup) return a === nullGroup ? 1 : -1;
          const x = values[a] ?? 0;
          const y = values[b] ?? 0;
          return x < y ? -1 : x > y ? 1 : 0;
        });
      }
    }
    for (let rank = 0; rank < groups; rank++) rankOf[order[rank] ?? 0] = rank;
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
      for (let r = 0; r < groups; r++) starts[r + 1] = (starts[r + 1] ?? 0) + (starts[r] ?? 0);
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
      const groupOf = Int32Array.from(order);
      allocations.push(groupOf);
      work.own(groupOf);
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
      if (slice.due()) yield;
    }
    const groupOf = Int32Array.from(order);
    allocations.push(groupOf);
    work.own(groupOf);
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
    let start = s;
    for (let i = s + 1; i <= e; i++) {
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
          yield* mergeSortJob(
            ids.subarray(start, i),
            radix.idsB.subarray(start, i),
            (a, b) => this.#compare(a, b, 1),
            slice,
          );
        else insertionSort(ids, start, i, (a, b) => this.#compare(a, b, 1));
        for (let j = start + 1; j < i; j++)
          breaks[j] = this.#compare(ids[j - 1] ?? 0, ids[j] ?? 0, 1) === 0 ? 0 : 1;
      }
      start = i;
      if ((i & (SLICE_ROWS - 1)) === 0 && slice.tick()) yield;
    }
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
    this.#bytes?.close();
    this.#arrays.release();
    this.#translated?.release();
    this.#translated = null;
    this.#values.length = 0;
    this.#numbers?.release();
  }
}

/** Bits of a partition-rank digit (`#byRank`): 1 pass up to 512 partitions. */
const RANK_BITS = 9;
const RANK_DIRECT_MAX = 1 << RANK_BITS;
const SORT_CHUNK_ROWS = SLICE_ROWS * 4;

/** Maximum `topK` bound eligible for the streaming per-partition `GroupedTopK` fast path. */
export const TOP_K_FAST_MAX = 64;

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
  if (special === 0 && data.coefficients.repr === "safe") {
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

/**
 * Streaming per-partition bounded top-K for `ROW_NUMBER() <= k`, `RANK() <= k`, and
 * `DENSE_RANK() <= k`.
 * Maintains each partition's k-th threshold in flat typed arrays so rejected rows never copy
 * payload columns or allocate key bytes. Everything is charged; on grant refusal `add()` returns
 * false and the window falls back cleanly to `GroupTopKOperator` or `SortOperator`.
 */
export class GroupedTopK {
  store: ColumnStore;
  rowsIn = 0;
  rejected = 0;
  compactions = 0;
  #storedRows = 0;
  #evicted = 0;
  #lastCompactAt = 0;
  #keyCap = 0;
  #keys: WindowOwner<TopKKeyArrays[]>;
  #decExactBytes = 0;
  #groupCap = 0;
  #groupState: WindowOwner<{
    /** 0: not full; 1: full, non-fast threshold (NULL/special/non-safe); 2: full, fast threshold. */
    full: Uint8Array;
    distinct: Uint32Array;
    threshHdr: Uint8Array;
    threshHi: Uint32Array;
    threshLo: Uint32Array;
    threshI32: Int32Array;
    threshF64: Float64Array;
    threshScale: Int32Array;
  }>;
  readonly #pRows: number[][] = [];
  readonly #part: number | null;
  readonly #partKind: PartKind | null;
  readonly #bytes: ByteSet | null;
  readonly #numbers: WindowOwner<Map<number | bigint, number>> | null;
  readonly #values: Array<number | bigint> = [];
  readonly #byteGroup: number[] = [];
  #groups = 0;
  #nullGroup = -1;
  #dictionaryId = -1;
  #translated: WindowOwner<Int32Array> | null = null;
  #batchScratch: WindowOwner<{
    gids: Int32Array;
    accept: Uint16Array;
    keep: Uint16Array;
    keepGids: Int32Array;
  }>;
  #emitWork: WindowOwner<object[]> | null = null;
  #closed = false;
  #fallbackOffsets: Int32Array | null = null;
  #fallbackSetOf = new Int32Array(0);
  readonly #skipped: boolean;
  readonly #storeCanGrowInChunk: boolean;
  readonly #storeTypes: readonly PhysicalType[];
  readonly #placeholder: FlatVector = {
    form: "flat",
    type: { kind: "bool" },
    length: 1,
    validity: null,
    data: { layout: "bool", values: new Uint8Array(1) },
  };
  readonly #isRank: boolean;
  readonly #isDenseRank: boolean;
  readonly #keepTies: boolean;
  readonly #keyIsDecimal: readonly boolean[];
  readonly #keyRowBytes: number;
  readonly #key0Desc: boolean;
  readonly #key0NullHdr: number;
  readonly #key0Layout: "i32" | "f64" | "decimal" | "other";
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
    readonly charge: ByteCharge,
    partitionRead = true,
  ) {
    this.#part = partitionBy[0] ?? null;
    const partType = this.#part === null ? undefined : types[this.#part];
    this.#partKind = partType === undefined ? null : partKind(partType);
    this.#skipped = this.#partKind === "bytes" && !partitionRead;
    this.#storeTypes = this.#skipped
      ? types.map((type, c) => (c === this.#part ? { kind: "bool" } : type))
      : types;
    this.#storeCanGrowInChunk = this.#storeTypes.some(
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
    this.#keepTies = this.#isRank || this.#isDenseRank;
    this.#keyIsDecimal = orderBy.map((o) => types[o.column]?.kind === "decimal");
    let keyRowBytes = 16;
    for (const isDec of this.#keyIsDecimal) keyRowBytes += isDec ? 13 : 9;
    this.#keyRowBytes = keyRowBytes;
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

    const scratchBytes = BATCH_ROWS * (4 + 2 + 2 + 4);
    if (!charge.allocate(scratchBytes)) throw new RangeError("GroupedTopK scratch refused");
    const gids = new Int32Array(BATCH_ROWS);
    const accept = new Uint16Array(BATCH_ROWS);
    const keep = new Uint16Array(BATCH_ROWS);
    const keepGids = new Int32Array(BATCH_ROWS);
    this.#batchScratch = new WindowOwner({ gids, accept, keep, keepGids }, charge, scratchBytes);
    this.#batchScratch.own(gids, accept, keep, keepGids);

    this.store = new ColumnStore(this.#storeTypes, charge);
    this.#bytes = this.#partKind === "bytes" ? new ByteSet(charge) : null;
    this.#numbers =
      this.#partKind === "i32" || this.#partKind === "int64"
        ? new WindowOwner(new Map<number | bigint, number>(), charge, 0)
        : null;
    this.#keys = new WindowOwner(
      orderBy.map((o, idx) => ({
        isDecimal: this.#keyIsDecimal[idx] === true,
        desc: o.direction === "desc",
        hi: new Uint32Array(0),
        lo: new Uint32Array(0),
        hdr: new Uint8Array(0),
        decScale: this.#keyIsDecimal[idx] === true ? new Int32Array(0) : null,
        decSafe: this.#keyIsDecimal[idx] === true ? new Float64Array(0) : null,
        decExact: this.#keyIsDecimal[idx] === true ? new Map<number, ExactDecimal>() : null,
      })),
      charge,
      0,
    );
    this.#groupState = new WindowOwner(
      {
        full: new Uint8Array(0),
        distinct: new Uint32Array(0),
        threshHdr: new Uint8Array(0),
        threshHi: new Uint32Array(0),
        threshLo: new Uint32Array(0),
        threshI32: new Int32Array(0),
        threshF64: new Float64Array(0),
        threshScale: new Int32Array(0),
      },
      charge,
      0,
    );
    if (this.#part === null) {
      if (!this.#reserveGroups(1)) {
        this.close();
        throw new RangeError("GroupedTopK initial group refused");
      }
      this.#groups = 1;
      this.#pRows.push([]);
    }
  }

  get skippedPartition(): boolean {
    return this.#skipped;
  }

  #reserveGroups(needed: number): boolean {
    if (needed <= this.#groupCap) return true;
    const cap = Math.max(needed, this.#groupCap * 2, 64);
    // full(1)+distinct(4)+threshHdr(1)+threshHi(4)+threshLo(4)+threshI32(4)+threshF64(8)+threshScale(4)+pRows(42) = 72
    const bytes = cap * 72;
    if (!this.charge.allocate(bytes)) return false;
    const old = this.#groupState.value;
    const full = new Uint8Array(cap);
    const distinct = new Uint32Array(cap);
    const threshHdr = new Uint8Array(cap);
    const threshHi = new Uint32Array(cap);
    const threshLo = new Uint32Array(cap);
    const threshI32 = new Int32Array(cap);
    const threshF64 = new Float64Array(cap);
    const threshScale = new Int32Array(cap);
    threshScale.fill(-1);
    if (old !== null && this.#groups > 0) {
      full.set(old.full.subarray(0, this.#groups));
      distinct.set(old.distinct.subarray(0, this.#groups));
      threshHdr.set(old.threshHdr.subarray(0, this.#groups));
      threshHi.set(old.threshHi.subarray(0, this.#groups));
      threshLo.set(old.threshLo.subarray(0, this.#groups));
      threshI32.set(old.threshI32.subarray(0, this.#groups));
      threshF64.set(old.threshF64.subarray(0, this.#groups));
      threshScale.set(old.threshScale.subarray(0, this.#groups));
    }
    this.#groupState.release();
    this.#groupState = new WindowOwner(
      { full, distinct, threshHdr, threshHi, threshLo, threshI32, threshF64, threshScale },
      this.charge,
      bytes,
    );
    this.#groupState.own(
      full,
      distinct,
      threshHdr,
      threshHi,
      threshLo,
      threshI32,
      threshF64,
      threshScale,
    );
    this.#groupCap = cap;
    return true;
  }

  #reserveKeys(needed: number): boolean {
    if (needed <= this.#keyCap) return true;
    const cap = Math.max(needed, this.#keyCap * 2, 1024);
    const bytes = cap * this.#keyRowBytes;
    if (!this.charge.allocate(bytes)) return false;
    const old = this.#keys.value ?? [];
    const next: TopKKeyArrays[] = this.orderBy.map((o, idx) => {
      const prev = old[idx];
      const isDecimal = this.#keyIsDecimal[idx] === true;
      const hdr = new Uint8Array(cap);
      if (isDecimal) {
        const decScale = new Int32Array(cap);
        const decSafe = new Float64Array(cap);
        if (prev !== undefined && this.#storedRows > 0) {
          hdr.set(prev.hdr.subarray(0, this.#storedRows));
          if (prev.decScale !== null) decScale.set(prev.decScale.subarray(0, this.#storedRows));
          if (prev.decSafe !== null) decSafe.set(prev.decSafe.subarray(0, this.#storedRows));
        }
        return {
          isDecimal: true,
          desc: o.direction === "desc",
          hi: new Uint32Array(0),
          lo: new Uint32Array(0),
          hdr,
          decScale,
          decSafe,
          decExact: prev?.decExact ?? new Map<number, ExactDecimal>(),
        };
      }
      const hi = new Uint32Array(cap);
      const lo = new Uint32Array(cap);
      if (prev !== undefined && this.#storedRows > 0) {
        hi.set(prev.hi.subarray(0, this.#storedRows));
        lo.set(prev.lo.subarray(0, this.#storedRows));
        hdr.set(prev.hdr.subarray(0, this.#storedRows));
      }
      return {
        isDecimal: false,
        desc: o.direction === "desc",
        hi,
        lo,
        hdr,
        decScale: null,
        decSafe: null,
        decExact: null,
      };
    });
    this.#keys.release();
    this.#keys = new WindowOwner(next, this.charge, bytes);
    for (const k of next) {
      if (k.isDecimal && k.decScale !== null && k.decSafe !== null) {
        this.#keys.own(k.hdr, k.decScale, k.decSafe);
      } else {
        this.#keys.own(k.hi, k.lo, k.hdr);
      }
    }
    this.#keyCap = cap;
    return true;
  }

  #nullId(): number {
    if (this.#nullGroup < 0) {
      if (!this.#reserveGroups(this.#groups + 1)) return -1;
      this.#nullGroup = this.#groups++;
      this.#values.push(0);
      this.#pRows.push([]);
    }
    return this.#nullGroup;
  }

  #idOf(flat: FlatVector, slot: number): number {
    const bits = flat.validity;
    if (bits !== null && ((bits[slot >>> 5] ?? 0) & (1 << (slot & 31))) === 0)
      return this.#nullId();
    const data = flat.data;
    if (this.#bytes !== null && data.layout === "varlen") {
      const before = this.#bytes.size;
      const set = this.#bytes.add(data.bytes, data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0);
      if (set < 0) return -1;
      if (this.#bytes.size > before) {
        if (!this.#reserveGroups(this.#groups + 1)) return -1;
        const id = this.#groups++;
        this.#values[id] = set;
        this.#byteGroup[set] = id;
        this.#pRows.push([]);
        return id;
      }
      return this.#byteGroup[set] ?? -1;
    }
    const owner = this.#numbers;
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
    if (!this.#reserveGroups(this.#groups + 1)) return -1;
    if (!this.charge.allocate(64)) return -1;
    owner.addCharge(64);
    const id = this.#groups++;
    numbers.set(value, id);
    this.#values.push(value);
    this.#pRows.push([]);
    return id;
  }

  #assignPartitionIds(
    columns: readonly Vector[],
    ids: Uint16Array | null,
    count: number,
    gids: Int32Array,
  ): boolean {
    if (this.#part === null) {
      gids.fill(0, 0, count);
      return true;
    }
    const vector = columnOf(columns, this.#part);
    if (vector.form === "constant") {
      const id = this.#idOf(vector.value, 0);
      if (id < 0) return false;
      gids.fill(id, 0, count);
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
      if (translation == null) throw new RangeError("GroupedTopK dictionary released");
      const bits = vector.validity;
      const codes = vector.codes;
      if (ids === null && bits === null) {
        for (let i = 0; i < count; i++) {
          const code = codes[i] ?? 0;
          let id = translation[code] ?? 0;
          if (id < 0) {
            id = this.#idOf(vector.dictionary, code);
            if (id < 0) {
              translation.fill(-1);
              this.#dictionaryId = -1;
              return false;
            }
            translation[code] = id;
          }
          gids[i] = id;
        }
        return true;
      }
      for (let i = 0; i < count; i++) {
        const row = ids === null ? i : (ids[i] ?? 0);
        if (bits !== null && ((bits[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) {
          const id = this.#nullId();
          if (id < 0) return false;
          gids[i] = id;
          continue;
        }
        const code = codes[row] ?? 0;
        let id = translation[code] ?? -1;
        if (id < 0) {
          id = this.#idOf(vector.dictionary, code);
          if (id < 0) {
            translation.fill(-1);
            this.#dictionaryId = -1;
            return false;
          }
          translation[code] = id;
        }
        gids[i] = id;
      }
      return true;
    }
    for (let i = 0; i < count; i++) {
      const id = this.#idOf(vector, ids === null ? i : (ids[i] ?? 0));
      if (id < 0) return false;
      gids[i] = id;
    }
    return true;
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
        if (tScale >= 0 && tScale === sScale) {
          const tv = t.decSafe;
          const sv = k.decSafe?.[rowId] ?? 0;
          if (tv !== sv) return k.desc ? (tv > sv ? -1 : 1) : tv < sv ? -1 : 1;
          continue;
        }
        const aSpecial = tScale >= 0 ? 0 : t.decSpecial;
        const aCoeff = tScale >= 0 ? BigInt(t.decSafe) : t.decCoeff;
        const aScale = tScale >= 0 ? tScale : t.decExactScale;
        let bSpecial = 0;
        let bCoeff = 0n;
        let bScale = sScale;
        if (sScale >= 0) {
          bCoeff = BigInt(k.decSafe?.[rowId] ?? 0);
        } else {
          const ex = k.decExact?.get(rowId);
          if (ex !== undefined) {
            bSpecial = ex.special;
            bCoeff = ex.coeff;
            bScale = ex.scale;
          }
        }
        const c = compareExactDecimals(aSpecial, aCoeff, aScale, bSpecial, bCoeff, bScale, k.desc);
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
        if (aScale >= 0 && aScale === bScale) {
          const av = k.decSafe?.[a] ?? 0;
          const bv = k.decSafe?.[b] ?? 0;
          if (av !== bv) return k.desc ? (av > bv ? -1 : 1) : av < bv ? -1 : 1;
          continue;
        }
        let aSpecial = 0;
        let aCoeff = 0n;
        let aSc = aScale;
        if (aScale >= 0) aCoeff = BigInt(k.decSafe?.[a] ?? 0);
        else {
          const ex = k.decExact?.get(a);
          if (ex !== undefined) {
            aSpecial = ex.special;
            aCoeff = ex.coeff;
            aSc = ex.scale;
          }
        }
        let bSpecial = 0;
        let bCoeff = 0n;
        let bSc = bScale;
        if (bScale >= 0) bCoeff = BigInt(k.decSafe?.[b] ?? 0);
        else {
          const ex = k.decExact?.get(b);
          if (ex !== undefined) {
            bSpecial = ex.special;
            bCoeff = ex.coeff;
            bSc = ex.scale;
          }
        }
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
    gs: {
      full: Uint8Array;
      distinct: Uint32Array;
      threshHdr: Uint8Array;
      threshHi: Uint32Array;
      threshLo: Uint32Array;
      threshI32: Int32Array;
      threshF64: Float64Array;
      threshScale: Int32Array;
    },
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

  /** Compact dead evicted rows out of `this.store` and `#keys`; false when grant refuses. */
  #compact(): boolean {
    let liveCount = 0;
    for (let g = 0; g < this.#groups; g++) liveCount += this.#pRows[g]?.length ?? 0;
    if (liveCount === this.#storedRows) {
      this.#evicted = 0;
      this.#lastCompactAt = this.rowsIn;
      return true;
    }
    const cap = Math.max(liveCount, 64);
    const keyBytes = cap * this.#keyRowBytes;
    const liveIdsBytes = Math.max(liveCount, 1) * 4;
    if (!this.charge.allocate(liveIdsBytes)) return false;
    const liveIds = new Int32Array(Math.max(liveCount, 1));
    const liveOwner = new WindowOwner(liveIds, this.charge, liveIdsBytes);
    try {
      let pos = 0;
      for (let g = 0; g < this.#groups; g++) {
        const list = this.#pRows[g];
        if (list === undefined) continue;
        for (const id of list) liveIds[pos++] = id;
      }
      if (!this.charge.allocate(keyBytes)) return false;
      const oldKeys = this.#keys.value ?? [];
      let nextExactBytes = 0;
      const nextKeys: TopKKeyArrays[] = this.orderBy.map((o, idx) => {
        const prev = oldKeys[idx];
        const isDecimal = this.#keyIsDecimal[idx] === true;
        const hdr = new Uint8Array(cap);
        if (isDecimal) {
          const decScale = new Int32Array(cap);
          const decSafe = new Float64Array(cap);
          const decExact = new Map<number, ExactDecimal>();
          if (prev !== undefined) {
            for (let i = 0; i < liveCount; i++) {
              const oldId = liveIds[i] ?? 0;
              hdr[i] = prev.hdr[oldId] ?? 0;
              const sc = prev.decScale?.[oldId] ?? -1;
              decScale[i] = sc;
              decSafe[i] = prev.decSafe?.[oldId] ?? 0;
              if (sc < 0 && prev.decExact !== null) {
                const ex = prev.decExact.get(oldId);
                if (ex !== undefined) {
                  decExact.set(i, ex);
                  nextExactBytes += ex.bytes;
                }
              }
            }
          }
          return {
            isDecimal: true,
            desc: o.direction === "desc",
            hi: new Uint32Array(0),
            lo: new Uint32Array(0),
            hdr,
            decScale,
            decSafe,
            decExact,
          };
        }
        const hi = new Uint32Array(cap);
        const lo = new Uint32Array(cap);
        if (prev !== undefined) {
          for (let i = 0; i < liveCount; i++) {
            const oldId = liveIds[i] ?? 0;
            hi[i] = prev.hi[oldId] ?? 0;
            lo[i] = prev.lo[oldId] ?? 0;
            hdr[i] = prev.hdr[oldId] ?? 0;
          }
        }
        return {
          isDecimal: false,
          desc: o.direction === "desc",
          hi,
          lo,
          hdr,
          decScale: null,
          decSafe: null,
          decExact: null,
        };
      });
      const nextKeysOwner = new WindowOwner(nextKeys, this.charge, keyBytes);
      for (const k of nextKeys) {
        if (k.isDecimal && k.decScale !== null && k.decSafe !== null) {
          nextKeysOwner.own(k.hdr, k.decScale, k.decSafe);
        } else {
          nextKeysOwner.own(k.hi, k.lo, k.hdr);
        }
      }

      const nextStore = new ColumnStore(this.#storeTypes, this.charge);
      const cols = this.#storeTypes.map((_, c) => c);
      let done = 0;
      while (done < liveCount) {
        const taken = nextStore.appendFrom(this.store, cols, liveIds, done, liveCount - done);
        if (taken === 0) {
          nextStore.close();
          nextKeysOwner.release();
          return false;
        }
        done += taken;
      }
      // Rewrite candidate row ids to dense [0 .. liveCount).
      pos = 0;
      for (let g = 0; g < this.#groups; g++) {
        const list = this.#pRows[g];
        if (list === undefined) continue;
        for (let j = 0; j < list.length; j++) list[j] = pos++;
      }
      const freedExact = this.#decExactBytes - nextExactBytes;
      if (freedExact > 0) this.charge.free(freedExact);
      this.#decExactBytes = nextExactBytes;
      this.store.close();
      this.store = nextStore;
      this.#keys.release();
      this.#keys = nextKeysOwner;
      this.#keyCap = cap;
      this.#storedRows = liveCount;
      this.#evicted = 0;
      this.#lastCompactAt = this.rowsIn;
      this.compactions++;
      return true;
    } finally {
      liveOwner.release();
    }
  }

  /** Filter and retain top-K candidates from `batch`; false (state intact) when grant refuses. */
  add(batch: Batch): boolean {
    const count = batch.selection === null ? batch.length : batch.selection.count;
    if (count === 0) return true;
    const scratch = this.#batchScratch.value;
    if (scratch === null) throw new RangeError("GroupedTopK has been closed");
    const { gids, accept, keep, keepGids } = scratch;
    const selIds = batch.selection?.rows ?? null;
    if (!this.#assignPartitionIds(batch.columns, selIds, count, gids)) return false;

    const gs = this.#groupState.value;
    if (gs === null) throw new RangeError("GroupedTopK group state released");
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
      if (
        selIds === null &&
        k0Col.form === "flat" &&
        k0Col.validity === null &&
        this.#key0Layout === "i32" &&
        k0Col.data.layout === "i32"
      ) {
        const vals = k0Col.data.values;
        const thresh = gs.threshI32;
        if (this.#key0Desc) {
          if (keepTies || !singleKey) {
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
        } else {
          if (keepTies || !singleKey) {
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
        }
      } else if (
        selIds === null &&
        k0Col.form === "flat" &&
        k0Col.validity === null &&
        this.#key0Layout === "f64" &&
        k0Col.data.layout === "f64"
      ) {
        const vals = k0Col.data.values;
        const thresh = gs.threshF64;
        if (this.#key0Desc) {
          if (keepTies || !singleKey) {
            for (let i = 0; i < count; i++) {
              const g = gids[i] ?? 0;
              if (full[g] === 2) {
                const v = vals[i] ?? 0;
                const t = thresh[g] ?? 0;
                if (v < t || (t !== t && v === v)) {
                  batchRejected++;
                  continue;
                }
              }
              accept[accepted] = i;
              keepGids[accepted] = g;
              accepted++;
            }
          } else {
            for (let i = 0; i < count; i++) {
              const g = gids[i] ?? 0;
              if (full[g] === 2) {
                const v = vals[i] ?? 0;
                const t = thresh[g] ?? 0;
                if (t !== t || v <= t) {
                  batchRejected++;
                  continue;
                }
              }
              accept[accepted] = i;
              keepGids[accepted] = g;
              accepted++;
            }
          }
        } else {
          if (keepTies || !singleKey) {
            for (let i = 0; i < count; i++) {
              const g = gids[i] ?? 0;
              if (full[g] === 2) {
                const v = vals[i] ?? 0;
                const t = thresh[g] ?? 0;
                if (t === t && !(v <= t)) {
                  batchRejected++;
                  continue;
                }
              }
              accept[accepted] = i;
              keepGids[accepted] = g;
              accepted++;
            }
          } else {
            for (let i = 0; i < count; i++) {
              const g = gids[i] ?? 0;
              if (full[g] === 2) {
                const v = vals[i] ?? 0;
                const t = thresh[g] ?? 0;
                if (t === t ? !(v < t) : v !== v) {
                  batchRejected++;
                  continue;
                }
              }
              accept[accepted] = i;
              keepGids[accepted] = g;
              accepted++;
            }
          }
        }
      } else if (
        selIds === null &&
        k0Col.form === "flat" &&
        k0Col.validity === null &&
        this.#key0Layout === "decimal" &&
        k0Col.data.layout === "decimal" &&
        k0Col.data.specials === null &&
        k0Col.data.scale !== null &&
        k0Col.data.coefficients.repr === "safe"
      ) {
        const batchScale = k0Col.data.scale;
        const vals = k0Col.data.coefficients.values;
        const thresh = gs.threshF64;
        const threshScale = gs.threshScale;
        if (this.#key0Desc) {
          if (keepTies || !singleKey) {
            for (let i = 0; i < count; i++) {
              const g = gids[i] ?? 0;
              if (
                full[g] === 2 &&
                threshScale[g] === batchScale &&
                (vals[i] ?? 0) < (thresh[g] ?? 0)
              ) {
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
              if (
                full[g] === 2 &&
                threshScale[g] === batchScale &&
                (vals[i] ?? 0) <= (thresh[g] ?? 0)
              ) {
                batchRejected++;
                continue;
              }
              accept[accepted] = i;
              keepGids[accepted] = g;
              accepted++;
            }
          }
        } else {
          if (keepTies || !singleKey) {
            for (let i = 0; i < count; i++) {
              const g = gids[i] ?? 0;
              if (
                full[g] === 2 &&
                threshScale[g] === batchScale &&
                (vals[i] ?? 0) > (thresh[g] ?? 0)
              ) {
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
              if (
                full[g] === 2 &&
                threshScale[g] === batchScale &&
                (vals[i] ?? 0) >= (thresh[g] ?? 0)
              ) {
                batchRejected++;
                continue;
              }
              accept[accepted] = i;
              keepGids[accepted] = g;
              accepted++;
            }
          }
        }
      } else if (this.#key0Layout === "decimal") {
        // Non-uniform-scale / nullable / special / wide decimal key 0: pass to Stage 2 exact check.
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
      if (this.#evicted > 0 && this.rowsIn - this.#lastCompactAt >= 65536) this.#compact();
      return true;
    }

    // Ensure key capacity for worst-case `accepted` rows before mutating candidate lists.
    if (!this.#reserveKeys(this.#storedRows + accepted)) {
      if (this.#evicted > 0 && this.#compact() && this.#reserveKeys(this.#storedRows + accepted)) {
        // Compaction freed enough room to continue resident.
      } else {
        return false;
      }
    }

    // Stage 2: exact per-row admission against live partition lists (handles in-batch tightening).
    const keys = this.#keys.value;
    if (keys === null) throw new RangeError("GroupedTopK keys released");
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
      this.#keyIsDecimal.some(Boolean);
    const mutatedGroups: Array<{ g: number; prev: number[]; prevDistinct: number }> | null = canFail
      ? []
      : null;
    const seenMutated: Set<number> | null = canFail ? new Set<number>() : null;
    const savedEvicted = this.#evicted;

    // Fast single-key i32 dense flat Stage 2 (e.g. win_rank: ORDER BY i06 DESC).
    const k0Vec = orderCols[0];
    const kd0 = keys[0];
    const fastI32Stage2 =
      !isDenseRank &&
      singleKey &&
      kd0 !== undefined &&
      k0Vec?.form === "flat" &&
      k0Vec.validity === null &&
      this.#key0Layout === "i32" &&
      k0Vec.data.layout === "i32";

    let chargeFailed = false;
    if (fastI32Stage2) {
      const vals = (k0Vec.data as { layout: "i32"; values: Int32Array }).values;
      const kHdr = kd0.hdr;
      const kHi = kd0.hi;
      const kLo = kd0.lo;
      const desc = this.#key0Desc;
      const hConst = desc ? 0xffff_ffff : 0;
      for (let a = 0; a < accepted; a++) {
        const row = accept[a] ?? 0;
        const g = keepGids[a] ?? 0;
        const list = this.#pRows[g];
        if (list === undefined) continue;
        let loWord = ((vals[row] ?? 0) ^ 0x8000_0000) >>> 0;
        if (desc) loWord = ~loWord >>> 0;
        if (list.length >= kLimit) {
          const kthId = list[kLimit - 1] ?? 0;
          const sh = kHdr[kthId] ?? 0;
          let cmp: number;
          if (sh !== 1) cmp = 1 < sh ? -1 : 1;
          else {
            const slo = kLo[kthId] ?? 0;
            cmp = loWord < slo ? -1 : loWord > slo ? 1 : 0;
          }
          if (cmp > 0 || (cmp === 0 && !isRank)) {
            batchRejected++;
            continue;
          }
          const newId = baseRow + kept;
          keep[kept++] = row;
          kHdr[newId] = 1;
          kHi[newId] = hConst;
          kLo[newId] = loWord;
          if (seenMutated !== null && mutatedGroups !== null && !seenMutated.has(g)) {
            seenMutated.add(g);
            mutatedGroups.push({ g, prev: list.slice(), prevDistinct: distinct[g] ?? 0 });
          }
          if (cmp === 0) {
            list.push(newId);
          } else {
            let pos = kLimit - 1;
            while (pos > 0) {
              const prevId = list[pos - 1] ?? 0;
              const ph = kHdr[prevId] ?? 0;
              if (ph < 1 || (ph === 1 && (kLo[prevId] ?? 0) <= loWord)) break;
              pos--;
            }
            list.splice(pos, 0, newId);
            if (!isRank) {
              list.pop();
              this.#evicted++;
              this.#updateThreshold(g, list[kLimit - 1] ?? 0, gs, keys);
            } else {
              const newKth = list[kLimit - 1] ?? 0;
              const nkh = kHdr[newKth] ?? 0;
              const nkl = kLo[newKth] ?? 0;
              let end = list.length;
              while (end > kLimit) {
                const tailId = list[end - 1] ?? 0;
                const th = kHdr[tailId] ?? 0;
                if (th < nkh || (th === nkh && (kLo[tailId] ?? 0) <= nkl)) break;
                end--;
              }
              if (end < list.length) {
                this.#evicted += list.length - end;
                list.length = end;
              }
              this.#updateThreshold(g, newKth, gs, keys);
            }
          }
        } else {
          const newId = baseRow + kept;
          keep[kept++] = row;
          kHdr[newId] = 1;
          kHi[newId] = hConst;
          kLo[newId] = loWord;
          if (seenMutated !== null && mutatedGroups !== null && !seenMutated.has(g)) {
            seenMutated.add(g);
            mutatedGroups.push({ g, prev: list.slice(), prevDistinct: distinct[g] ?? 0 });
          }
          let pos = list.length;
          while (pos > 0) {
            const prevId = list[pos - 1] ?? 0;
            const ph = kHdr[prevId] ?? 0;
            if (ph < 1 || (ph === 1 && (kLo[prevId] ?? 0) <= loWord)) break;
            pos--;
          }
          list.splice(pos, 0, newId);
          if (list.length === kLimit) this.#updateThreshold(g, list[kLimit - 1] ?? 0, gs, keys);
        }
      }
    } else {
      // Optional in-batch key-0 short-circuit for uniform safe decimals (e.g. S_q7 single-batch top-3).
      const fastDec0 =
        k0Vec?.form === "flat" &&
        k0Vec.validity === null &&
        this.#key0Layout === "decimal" &&
        k0Vec.data.layout === "decimal" &&
        k0Vec.data.specials === null &&
        k0Vec.data.scale !== null &&
        k0Vec.data.coefficients.repr === "safe"
          ? {
              scale: k0Vec.data.scale,
              vals: k0Vec.data.coefficients.values,
              desc: this.#key0Desc,
              strictEq: !keepTies && singleKey,
            }
          : null;
      const threshF64 = gs.threshF64;
      const threshScale = gs.threshScale;
      for (let a = 0; a < accepted; a++) {
        const row = accept[a] ?? 0;
        const g = orderLen === 0 && keepTies ? (gids[a] ?? 0) : (keepGids[a] ?? 0);
        const list = this.#pRows[g];
        if (list === undefined) continue;
        if (orderLen === 0) {
          if (!keepTies && list.length >= kLimit) {
            batchRejected++;
            continue;
          }
          const newId = baseRow + kept;
          keep[kept++] = row;
          if (seenMutated !== null && mutatedGroups !== null && !seenMutated.has(g)) {
            seenMutated.add(g);
            mutatedGroups.push({ g, prev: list.slice(), prevDistinct: distinct[g] ?? 0 });
          }
          list.push(newId);
          if (!keepTies && list.length >= kLimit) gs.full[g] = 1;
          continue;
        }
        if (fastDec0 !== null && full[g] === 2 && threshScale[g] === fastDec0.scale) {
          const v = fastDec0.vals[row] ?? 0;
          const t = threshF64[g] ?? 0;
          if (
            fastDec0.desc
              ? fastDec0.strictEq
                ? v <= t
                : v < t
              : fastDec0.strictEq
                ? v >= t
                : v > t
          ) {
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
        if (isDenseRank) {
          const distNow = distinct[g] ?? 0;
          if (distNow >= kLimit) {
            const boundId = list[list.length - 1] ?? 0;
            const cmp = this.#compareTmpToStored(keys, boundId);
            if (cmp > 0) {
              batchRejected++;
              continue;
            }
            const newId = baseRow + kept;
            if (!this.#storeTuple(keys, newId)) {
              chargeFailed = true;
              break;
            }
            keep[kept++] = row;
            if (seenMutated !== null && mutatedGroups !== null && !seenMutated.has(g)) {
              seenMutated.add(g);
              mutatedGroups.push({ g, prev: list.slice(), prevDistinct: distNow });
            }
            if (cmp === 0) {
              list.push(newId);
            } else {
              let pos = list.length - 1;
              while (pos > 0 && this.#compareStored(keys, newId, list[pos - 1] ?? 0) < 0) pos--;
              const isPeer =
                (pos > 0 && this.#compareStored(keys, newId, list[pos - 1] ?? 0) === 0) ||
                (pos < list.length && this.#compareStored(keys, newId, list[pos] ?? 0) === 0);
              list.splice(pos, 0, newId);
              if (!isPeer) {
                const oldLast = list[list.length - 1] ?? 0;
                let end = list.length - 1;
                while (end > 0 && this.#compareStored(keys, list[end - 1] ?? 0, oldLast) === 0)
                  end--;
                this.#evicted += list.length - end;
                list.length = end;
                this.#updateThreshold(g, list[list.length - 1] ?? 0, gs, keys);
              }
            }
          } else {
            const newId = baseRow + kept;
            if (!this.#storeTuple(keys, newId)) {
              chargeFailed = true;
              break;
            }
            keep[kept++] = row;
            if (seenMutated !== null && mutatedGroups !== null && !seenMutated.has(g)) {
              seenMutated.add(g);
              mutatedGroups.push({ g, prev: list.slice(), prevDistinct: distNow });
            }
            let pos = list.length;
            while (pos > 0 && this.#compareStored(keys, newId, list[pos - 1] ?? 0) < 0) pos--;
            const isPeer =
              (pos > 0 && this.#compareStored(keys, newId, list[pos - 1] ?? 0) === 0) ||
              (pos < list.length && this.#compareStored(keys, newId, list[pos] ?? 0) === 0);
            list.splice(pos, 0, newId);
            if (!isPeer) {
              const nextDist = distNow + 1;
              distinct[g] = nextDist;
              if (nextDist === kLimit)
                this.#updateThreshold(g, list[list.length - 1] ?? 0, gs, keys);
            }
          }
        } else if (list.length >= kLimit) {
          const cmp = this.#compareTmpToStored(keys, list[kLimit - 1] ?? 0);
          if (cmp > 0 || (cmp === 0 && !isRank)) {
            batchRejected++;
            continue;
          }
          const newId = baseRow + kept;
          if (!this.#storeTuple(keys, newId)) {
            chargeFailed = true;
            break;
          }
          keep[kept++] = row;
          if (seenMutated !== null && mutatedGroups !== null && !seenMutated.has(g)) {
            seenMutated.add(g);
            mutatedGroups.push({ g, prev: list.slice(), prevDistinct: distinct[g] ?? 0 });
          }
          if (cmp === 0) {
            list.push(newId);
          } else {
            let pos = kLimit - 1;
            while (pos > 0 && this.#compareStored(keys, newId, list[pos - 1] ?? 0) < 0) pos--;
            list.splice(pos, 0, newId);
            if (!isRank) {
              list.pop();
              this.#evicted++;
              this.#updateThreshold(g, list[kLimit - 1] ?? 0, gs, keys);
            } else {
              const kthId = list[kLimit - 1] ?? 0;
              let end = list.length;
              while (end > kLimit && this.#compareStored(keys, list[end - 1] ?? 0, kthId) > 0)
                end--;
              if (end < list.length) {
                this.#evicted += list.length - end;
                list.length = end;
              }
              this.#updateThreshold(g, kthId, gs, keys);
            }
          }
        } else {
          const newId = baseRow + kept;
          if (!this.#storeTuple(keys, newId)) {
            chargeFailed = true;
            break;
          }
          keep[kept++] = row;
          if (seenMutated !== null && mutatedGroups !== null && !seenMutated.has(g)) {
            seenMutated.add(g);
            mutatedGroups.push({ g, prev: list.slice(), prevDistinct: distinct[g] ?? 0 });
          }
          let pos = list.length;
          while (pos > 0 && this.#compareStored(keys, newId, list[pos - 1] ?? 0) < 0) pos--;
          list.splice(pos, 0, newId);
          if (list.length === kLimit) this.#updateThreshold(g, list[kLimit - 1] ?? 0, gs, keys);
        }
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
      if (this.#evicted > 0 && this.#compact()) return this.add(batch);
      return false;
    }

    if (kept > 0) {
      const columns = this.#skipped
        ? batch.columns.map((vector, c): Vector =>
            c === this.#part
              ? {
                  form: "constant",
                  type: { kind: "bool" },
                  length: batch.length,
                  value: this.#placeholder,
                }
              : vector,
          )
        : batch.columns;
      const taken = this.store.append(columns, keep, 0, kept);
      if (taken < kept) {
        this.store.truncate(savedBase);
        rollbackBatch();
        // Try compacting dead rows once before giving up and falling back.
        if (this.#evicted > 0 && this.#compact()) {
          return this.add(batch);
        }
        return false;
      }
      this.#storedRows = savedBase + kept;
    }

    this.rowsIn += count;
    this.rejected += batchRejected;
    if (
      this.#evicted >= 16384 ||
      (this.#evicted > 0 && this.rowsIn - this.#lastCompactAt >= 65536)
    ) {
      this.#compact();
    }
    return true;
  }

  /** Build sorted partition & candidate emission plan (charged); null when grant refuses. */
  planEmit(): GroupedTopKPlan | null {
    const groups = this.#groups;
    let totalOut = 0;
    for (let g = 0; g < groups; g++) totalOut += this.#pRows[g]?.length ?? 0;
    const bytes = 4 * totalOut + 8 * totalOut + 4 * (groups + 1) + 4 * groups;
    if (!this.charge.allocate(bytes)) return null;
    const ids = new Int32Array(totalOut);
    const ranks = new Float64Array(totalOut);
    const starts = new Int32Array(groups + 1);
    const groupOf = new Int32Array(groups);
    const work = (this.#emitWork = new WindowOwner(
      [ids, ranks, starts, groupOf],
      this.charge,
      bytes,
    ));
    work.own(ids, ranks, starts, groupOf);

    const order = Array.from({ length: groups }, (_, g) => g);
    const values = this.#values;
    const set = this.#bytes;
    const nullGroup = this.#nullGroup;
    if (groups > 1) {
      if (set !== null) {
        const arena = set.arena;
        const bStarts = set.starts;
        const bEnds = set.ends;
        order.sort((a, b) => {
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
        });
      } else {
        order.sort((a, b) => {
          if (a === nullGroup || b === nullGroup) return a === nullGroup ? 1 : -1;
          const x = values[a] ?? 0;
          const y = values[b] ?? 0;
          return x < y ? -1 : x > y ? 1 : 0;
        });
      }
    }
    const keys = this.#keys.value ?? [];
    const isDenseRank = this.#isDenseRank;
    const keepTies = this.#keepTies;
    let pos = 0;
    for (let r = 0; r < groups; r++) {
      const g = order[r] ?? 0;
      groupOf[r] = g;
      starts[r] = pos;
      const list = this.#pRows[g];
      if (list === undefined) continue;
      let rank = 1;
      for (let j = 0; j < list.length; j++) {
        const id = list[j] ?? 0;
        if (keepTies && j > 0 && this.#compareStored(keys, list[j - 1] ?? 0, id) !== 0) {
          rank = isDenseRank ? rank + 1 : j + 1;
        }
        ids[pos] = id;
        ranks[pos] = keepTies ? rank : j + 1;
        pos++;
      }
    }
    starts[groups] = pos;
    return { ids, ranks, starts, groupOf, totalOut };
  }

  /** Partition `gid`'s value as a one-row vector (same semantics as `GroupedRows.partitionValue`). */
  partitionValue(gid: number): FlatVector | null {
    const part = this.#part;
    if (part === null) return null;
    const type = this.types[part] ?? { kind: "int32", bits: 32 };
    const validity = gid === this.#nullGroup ? new Uint32Array(1) : null;
    const set = this.#bytes;
    if (set !== null) {
      const id = validity === null ? (this.#values[gid] as number) : -1;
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
    const value = this.#values[gid] ?? 0;
    if (type.kind === "bool")
      return {
        form: "flat",
        type,
        length: 1,
        validity,
        data: { layout: "bool", values: Uint8Array.of(Number(value)) },
      };
    if (this.#partKind === "i32")
      return {
        form: "flat",
        type,
        length: 1,
        validity,
        data: { layout: "i32", values: Int32Array.of(Number(value)) },
      };
    return {
      form: "flat",
      type,
      length: 1,
      validity,
      data: {
        layout: "int64",
        values:
          typeof value === "bigint"
            ? { repr: "int64", values: BigInt64Array.of(value) }
            : { repr: "safe", values: Float64Array.of(value) },
      },
    };
  }

  /** Live candidate row ids across all partitions (for fallback / checkpointing to GroupTopKOperator). */
  liveRowIds(): { ids: Int32Array; gids: Int32Array; count: number } {
    let total = 0;
    for (let g = 0; g < this.#groups; g++) total += this.#pRows[g]?.length ?? 0;
    const ids = new Int32Array(total);
    const gids = new Int32Array(total);
    let pos = 0;
    for (let g = 0; g < this.#groups; g++) {
      const list = this.#pRows[g];
      if (list === undefined) continue;
      for (const id of list) {
        ids[pos] = id;
        gids[pos] = g;
        pos++;
      }
    }
    return { ids, gids, count: total };
  }

  /** Reconstruct a skipped partition column for `gids[from .. from + count)` as a dictionary vector. */
  partitionColumnFor(gids: Int32Array, from: number, count: number): Vector | null {
    const part = this.#part;
    const set = this.#bytes;
    if (!this.#skipped || part === null || set === null) return null;
    if (this.#fallbackOffsets === null) {
      const offsets = new Int32Array(set.size + 1);
      for (let id = 0; id < set.size; id++) offsets[id + 1] = set.ends[id] ?? 0;
      const setOf = new Int32Array(this.#groups).fill(-1);
      this.#byteGroup.forEach((gid, id) => {
        setOf[gid] = id;
      });
      this.#fallbackOffsets = offsets;
      this.#fallbackSetOf = setOf;
    }
    const offsets = this.#fallbackOffsets;
    const setOf = this.#fallbackSetOf;
    const codes = new Int32Array(count);
    let validity: Uint32Array | null = null;
    for (let i = 0; i < count; i++) {
      const id = setOf[gids[from + i] ?? 0] ?? -1;
      if (id < 0) {
        validity ??= new Uint32Array(Math.ceil(count / 32)).fill(0xffff_ffff);
        validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
      } else codes[i] = id;
    }
    return {
      form: "dictionary",
      type: this.types[part] ?? { kind: "text" },
      length: count,
      codes,
      validity,
      dictionary: {
        form: "flat",
        type: this.types[part] ?? { kind: "text" },
        length: set.size,
        validity: null,
        data: { layout: "varlen", bytes: set.arena, offsets },
      },
      dictionaryId: newDictionaryId(),
    };
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#emitWork?.release();
    this.#emitWork = null;
    this.store.close();
    this.#bytes?.close();
    if (this.#decExactBytes > 0) {
      this.charge.free(this.#decExactBytes);
      this.#decExactBytes = 0;
    }
    this.#keys.release();
    this.#groupState.release();
    this.#batchScratch.release();
    this.#translated?.release();
    this.#translated = null;
    this.#pRows.length = 0;
    this.#values.length = 0;
    this.#numbers?.release();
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
