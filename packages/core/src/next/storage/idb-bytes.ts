/**
 * A byte space on IndexedDB (the backend's data, log and spill stores): records of at most
 * `IDB_RECORD_BYTES`, keyed by offset, kept disjoint, plus a companion index store
 * (offset → `{ offset, length }`). No path reads a record value to find records: values are up to
 * 256 KiB, and a Firefox cursor over them read each one (bulk writes fell to ~3–10 MB/s); index
 * values are 16 bytes.
 *
 * ## Who trusts what
 * - **Writes** select overlaps from the persisted index in lazy mode, or the resident
 *   `IntervalIndex` in eager mode. Only the owning session
 *   mutates it, inside its transactions, which run one at a time in call order (indexeddb.ts); a
 *   transaction that does not commit has its changes undone (`rollback`) before the next runs.
 * - **Reads never use the in-memory index.** A read selects its records from the persisted index
 *   inside its own transaction, so nothing that commits meanwhile (a release, another owner's
 *   split) can change the selection under it, and checks each record against its entry: a missing
 *   record, or one whose length differs from its entry, is `StoreCorruptionError`, never zeros.
 *   Gaps that no entry covers were never written (or were released) and read as zeros.
 *   The selection is made in request callbacks (`index.last`, then `getAll`), never in the
 *   transaction body, which the platform adapter runs when the transaction is created: a callback
 *   runs only once the transaction is live, after every overlapping read-write transaction created
 *   before it has committed. Nothing here depends on the epoch get that `IdbLease.read` issues
 *   first (idb-integrity.test.ts reads through a bare transaction to pin that).
 * - **Audit and test-build open validate** the persisted index (safe integers, `0 < length ≤ IDB_RECORD_BYTES`, key
 *   equal to the entry's offset, sorted, no overlap) and that the record store's keys are exactly
 *   the index's: an orphan record or an entry without its record is `StoreCorruptionError`. It
 *   reads keys and 16-byte entries, never a record.
 *
 * ## Cost
 * The in-memory index is blocks of at most `INDEX_BLOCK` entries under a directory (the block
 * array, searched by each block's last end), used by explicit eager loads: insert and delete are O(log n + block), plus
 * O(n / block) for the directory splice when a block splits, empties or merges (one in about
 * every `INDEX_BLOCK / 2` inserts); removing k consecutive entries is O(k + n / block). Eager load
 * streams the stored index in pages of `LOAD_PAGE` entries into blocks, so it never holds the
 * whole index twice. Its estimated size (`IntervalIndex.bytes`) is charged
 * to an optional memory registration in `CHARGE_STEP` granules; what the registration refuses is
 * counted as `overdraft` (the index must exist) and charged again as it shrinks or the registration
 * frees up.
 * Ordinary data/log open reads only the last index boundary. Reads and mutations select needed
 * records from the persisted index, so no per-record index remains resident. Full physical
 * integrity scans run in bounded pages during audit and test-build open, without building
 * a resident index. Scratch retains the explicit eager mode.
 *
 * ## Clearing
 * `clear` deletes every record fully inside its range with one range delete per store, then trims
 * the at most two records straddling its ends (the only record reads on a write path): no step,
 * recursion or callback per record.
 */
import { StoreCorruptionError, type AuditTurn, type RangeRead } from "./contract.js";
import type { CacheMemory } from "./extents.js";
import type { IdbDatabaseLike, IdbKey, IdbRange, IdbTransactionLike } from "./idb-like.js";

/** Records are at most this long (writes are split). */
export const IDB_RECORD_BYTES = 256 * 1024;
/** One transient boundary copy, covered by the extent space's prepaid I/O workspace. */
export const IDB_BOUNDARY_BYTES = 60 * 1024;
/** Index entries per block. */
export const INDEX_BLOCK = 512;
/**
 * Estimated bytes per index entry: a start and an end as doubles, plus V8's overhead, measured at
 * about 24 MiB for a million entries (scripts/idb-index-bench.mts).
 */
export const INDEX_ENTRY_BYTES = 24;
/** Estimated bytes per index block beyond its entries. */
export const INDEX_BLOCK_BYTES = 160;
/** The memory registration is charged and released in steps of this size. */
export const CHARGE_STEP = 64 * 1024;
/** Open reads the stored index (entries, their keys, the record keys) this many at a time. */
export const LOAD_PAGE = 4096;
/** Serial metadata reads hold at most one small index page and one native byte record. */
export const SERIAL_READ_PAGE = 128;

/**
 * `readMany` holds at most this many native record bytes in flight: what one 1 MiB slab read can
 * already hold (its own records and the two that straddle its ends).
 */
export const READ_MANY_BYTES = 1024 * 1024 + 2 * IDB_RECORD_BYTES;
/**
 * `readMany` finds its records with one index request per run of ranges this close together and
 * this long: at most 1,024 index entries each (an extent is at least 4 KiB).
 */
const INDEX_RUN_GAP = 1024 * 1024;
const INDEX_RUN_SPAN = 4 * 1024 * 1024;

/**
 * Runs `run(0)`, `run(1)`, … `run(count - 1)` in order, each calling `done` when finished (at once
 * or from a request callback), then `next`. Iterative: steps that finish at once loop rather than
 * recurse, so a list of any length uses a bounded stack.
 */
export function inOrder(
  count: number,
  run: (index: number, done: () => void) => void,
  next: () => void,
): void {
  let index = 0;
  const loop = (): void => {
    while (index < count) {
      // Set from `done`, which may run before `run` returns or later from a request callback.
      const step = { finished: false, waiting: false };
      run(index++, () => {
        step.finished = true;
        if (step.waiting) loop();
      });
      if (!step.finished) {
        step.waiting = true;
        return;
      }
    }
    next();
  };
  loop();
}

interface StoredRecord {
  readonly offset: number;
  readonly bytes: ArrayBuffer;
}

interface IndexEntry {
  readonly offset: number;
  readonly length: number;
}

interface Block {
  starts: number[];
  ends: number[];
}

/** An entry of the in-memory index. */
export interface Interval {
  readonly start: number;
  readonly end: number;
}

const corrupt = (what: string) => new StoreCorruptionError(`IndexedDB byte space: ${what}`);

function isEntry(value: unknown): value is IndexEntry {
  if (typeof value !== "object" || value === null) return false;
  if (!Object.hasOwn(value, "offset") || !Object.hasOwn(value, "length")) return false;
  // IndexedDB structured-clones plain, enumerable string-keyed records. Enumerate without
  // materializing a key array on every entry (twice per record on serial reads).
  for (const key in value) if (key !== "offset" && key !== "length") return false;
  const { offset, length } = value as Record<string, unknown>;
  return (
    typeof offset === "number" &&
    typeof length === "number" &&
    Number.isSafeInteger(offset) &&
    Number.isSafeInteger(length) &&
    offset >= 0 &&
    length > 0 &&
    length <= IDB_RECORD_BYTES &&
    Number.isSafeInteger(offset + length)
  );
}

/** The first position in sorted `values` whose value is at least (or, `after`, above) `x`. */
function bound(values: readonly number[], x: number, after: boolean): number {
  let low = 0;
  let high = values.length;
  while (low < high) {
    const middle = (low + high) >>> 1;
    const value = values[middle] ?? 0;
    if (value < x || (after && value === x)) low = middle + 1;
    else high = middle;
  }
  return low;
}

/** Sorted, disjoint intervals in blocks (see "Cost"). */
export class IntervalIndex {
  #blocks: Block[] = [];
  #count = 0;
  readonly #memory: CacheMemory | null;
  /** Bytes the registration accepted, and bytes it refused (granules). */
  #charged = 0;
  #overdraft = 0;

  constructor(memory: CacheMemory | null = null) {
    this.#memory = memory;
  }

  /** Builds from validated entries sorted by offset. */
  static from(entries: readonly IndexEntry[], memory: CacheMemory | null): IntervalIndex {
    const build = IntervalIndex.builder(memory);
    for (const entry of entries) build.push(entry.offset, entry.offset + entry.length);
    return build.finish();
  }

  /**
   * Builds from intervals pushed in ascending order (validated by the caller), filling whole blocks;
   * each full block is compacted to exact-size arrays, and the charge is settled once at the end.
   */
  static builder(memory: CacheMemory | null): {
    push(start: number, end: number): void;
    finish(): IntervalIndex;
  } {
    const index = new IntervalIndex(memory);
    let block: Block | null = null;
    const seal = () => {
      if (block === null) return;
      block.starts = block.starts.slice();
      block.ends = block.ends.slice();
      block = null;
    };
    return {
      push(start, end) {
        if (block === null) {
          block = { starts: [], ends: [] };
          index.#blocks.push(block);
        }
        block.starts.push(start);
        block.ends.push(end);
        index.#count += 1;
        if (block.starts.length === INDEX_BLOCK) seal();
      },
      finish() {
        seal();
        index.#settle();
        return index;
      },
    };
  }

  get count(): number {
    return this.#count;
  }

  get blocks(): number {
    return this.#blocks.length;
  }

  get end(): number {
    return this.#blocks.at(-1)?.ends.at(-1) ?? 0;
  }

  /** The estimated resident size. */
  get bytes(): number {
    return this.#count * INDEX_ENTRY_BYTES + this.#blocks.length * INDEX_BLOCK_BYTES;
  }

  /** Bytes charged to the memory registration, and bytes it refused. */
  get charge(): { readonly charged: number; readonly overdraft: number } {
    return { charged: this.#charged, overdraft: this.#overdraft };
  }

  /** Brings the charge to `bytes` rounded up to a granule. */
  #settle(): void {
    const memory = this.#memory;
    if (memory === null) return;
    const wanted = Math.ceil(this.bytes / CHARGE_STEP) * CHARGE_STEP;
    if (this.#charged > wanted) {
      memory.release(this.#charged - wanted);
      this.#charged = wanted;
    }
    // Charge what is missing (retrying any overdraft: the registration may have room now).
    const missing = wanted - this.#charged;
    if (missing > 0 && memory.charge(missing)) this.#charged = wanted;
    this.#overdraft = wanted - this.#charged;
  }

  /** Releases every charge (the session is closing); the index is empty afterwards. */
  release(): void {
    this.#blocks = [];
    this.#count = 0;
    if (this.#charged > 0) this.#memory?.release(this.#charged);
    this.#charged = 0;
    this.#overdraft = 0;
  }

  /** The first block whose last end is above `x` (whose entries may end after `x`). */
  #blockEndingAfter(x: number): number {
    let low = 0;
    let high = this.#blocks.length;
    while (low < high) {
      const middle = (low + high) >>> 1;
      if ((this.#blocks[middle]?.ends.at(-1) ?? 0) <= x) low = middle + 1;
      else high = middle;
    }
    return low;
  }

  /** Entries overlapping `[start, end)`, ascending. */
  overlapping(start: number, end: number): Interval[] {
    const out: Interval[] = [];
    for (let b = this.#blockEndingAfter(start); b < this.#blocks.length; b++) {
      const block = this.#blocks[b];
      if (block === undefined) break;
      for (let at = bound(block.ends, start, true); at < block.starts.length; at++) {
        const entryStart = block.starts[at] ?? 0;
        if (entryStart >= end) return out;
        out.push({ start: entryStart, end: block.ends[at] ?? 0 });
      }
    }
    return out;
  }

  /** Inserts `[start, end)`, which overlaps no entry (the caller cleared it). */
  insert(start: number, end: number): void {
    let b = this.#blockEndingAfter(start);
    if (b === this.#blocks.length) {
      const last = this.#blocks.at(-1);
      if (last === undefined || last.starts.length >= INDEX_BLOCK)
        this.#blocks.push({ starts: [], ends: [] });
      b = this.#blocks.length - 1;
    }
    const block = this.#blocks[b];
    if (block === undefined) return;
    const at = bound(block.starts, start, false);
    block.starts.splice(at, 0, start);
    block.ends.splice(at, 0, end);
    this.#count += 1;
    if (block.starts.length > INDEX_BLOCK) {
      const half = block.starts.length >>> 1;
      this.#blocks.splice(b + 1, 0, {
        starts: block.starts.splice(half),
        ends: block.ends.splice(half),
      });
    }
    this.#settle();
  }

  /** Removes every entry starting in `[first, last]` and returns them (for undo). */
  removeStarts(first: number, last: number): Interval[] {
    const removed: Interval[] = [];
    const from = this.#blockEndingAfter(first);
    let b = from;
    for (; b < this.#blocks.length; b++) {
      const block = this.#blocks[b];
      if (block === undefined || (block.starts[0] ?? Infinity) > last) break;
      const low = bound(block.starts, first, false);
      const high = bound(block.starts, last, true);
      for (let at = low; at < high; at++)
        removed.push({ start: block.starts[at] ?? 0, end: block.ends[at] ?? 0 });
      const size = block.starts.length;
      block.starts.splice(low, high - low);
      block.ends.splice(low, high - low);
      if (high < size) {
        b += 1;
        break;
      }
    }
    // The visited blocks are [from, b); the emptied ones are a contiguous run among them. Drop it
    // in one splice, then merge small survivors into a neighbour so blocks stay well filled.
    let empty = from;
    while (empty < b && (this.#blocks[empty]?.starts.length ?? 0) > 0) empty += 1;
    let kept = empty;
    while (kept < b && this.#blocks[kept]?.starts.length === 0) kept += 1;
    this.#blocks.splice(empty, kept - empty);
    this.#merge(empty);
    this.#merge(empty - 1);
    this.#count -= removed.length;
    this.#settle();
    return removed;
  }

  /** Merges block `b` and its successor when one is under a quarter full and both fit in one. */
  #merge(b: number): void {
    const block = this.#blocks[b];
    const next = this.#blocks[b + 1];
    if (block === undefined || next === undefined) return;
    const small = Math.min(block.starts.length, next.starts.length) < INDEX_BLOCK / 4;
    if (!small || block.starts.length + next.starts.length > INDEX_BLOCK) return;
    for (let at = 0; at < next.starts.length; at++) {
      block.starts.push(next.starts[at] ?? 0);
      block.ends.push(next.ends[at] ?? 0);
    }
    this.#blocks.splice(b + 1, 1);
  }

  /** Checks the structure (tests): sorted, disjoint, blocks non-empty and at most `INDEX_BLOCK`. */
  check(): void {
    let previous = -1;
    let count = 0;
    for (const block of this.#blocks) {
      if (block.starts.length === 0 || block.starts.length > INDEX_BLOCK)
        throw new Error(`index block of ${String(block.starts.length)} entries`);
      for (let at = 0; at < block.starts.length; at++) {
        const start = block.starts[at] ?? 0;
        const end = block.ends[at] ?? 0;
        if (start < previous || end <= start) throw new Error(`index entry ${String(start)}`);
        previous = end;
        count += 1;
      }
    }
    if (count !== this.#count) throw new Error("index count");
  }
}

export class ByteStore {
  readonly name: string;
  readonly indexName: string;
  readonly #index: IntervalIndex;
  /** Null for an eagerly loaded index; otherwise only the persisted last-record boundary. */
  #lazyEnd: number | null;
  /** Index changes of the transaction in progress, newest last. */
  #journal: Array<() => void> = [];

  private constructor(name: string, index: IntervalIndex, lazyEnd: number | null = null) {
    this.name = name;
    this.indexName = `${name}-index`;
    this.#index = index;
    this.#lazyEnd = lazyEnd;
  }

  /**
   * Loads and validates the index of byte space `name`: the index store's entries and
   * keys, and the record store's keys (keys only, never a record), a page of `LOAD_PAGE` at a time
   * from each, all three over the same key range, streamed into the in-memory index. Any
   * disagreement is `StoreCorruptionError`: a page of record keys must equal the page of index
   * keys, so an orphan record or an entry without its record shows as a difference in some page.
   */
  static async load(
    db: IdbDatabaseLike,
    name: string,
    memory: CacheMemory | null = null,
  ): Promise<ByteStore> {
    const build = IntervalIndex.builder(memory);
    try {
      await ByteStore.#scan(db, name, (offset, end) => build.push(offset, end));
      return new ByteStore(name, build.finish());
    } catch (error) {
      build.finish().release();
      throw error;
    }
  }

  /** No whole-store enumeration. Reads and mutations select persisted records lazily. */
  static async openLazy(
    db: IdbDatabaseLike,
    name: string,
    memory: CacheMemory | null = null,
  ): Promise<ByteStore> {
    let end = 0;
    await db.transaction([`${name}-index`], "readonly", "relaxed", (tx) => {
      tx.store(`${name}-index`).last(null, (entry) => {
        if (entry === undefined) return;
        if (!isEntry(entry)) throw corrupt(`${name}-index has a malformed last entry`);
        end = entry.offset + entry.length;
      });
    });
    return new ByteStore(name, IntervalIndex.builder(memory).finish(), end);
  }

  /**
   * Full physical integrity, without retaining the whole index (audit and test-build open). Each
   * page is a transaction of its own, so writes run between them. A page starts at the entry the
   * one before it ended with, so two neighbours are always read together, from one state.
   */
  static async audit(
    db: IdbDatabaseLike,
    name: string,
    signal?: AbortSignal,
    turn: AuditTurn = (step) => step(),
  ): Promise<void> {
    const page = { from: null as number | null };
    do {
      await turn(async () => {
        page.from = await ByteStore.#scan(db, name, () => undefined, signal, page);
      });
    } while (page.from !== null);
  }

  static async #scan(
    db: IdbDatabaseLike,
    name: string,
    visit: (offset: number, end: number) => void,
    signal?: AbortSignal,
    /** One page, from the entry at `from`; returns where the next one starts, or null at the end. */
    page?: { readonly from: number | null },
  ): Promise<number | null> {
    signal?.throwIfAborted();
    const indexName = `${name}-index`;
    let previousEnd = 0,
      next: number | null = null;
    const check = (entries: unknown[], indexKeys: IdbKey[], recordKeys: IdbKey[]) => {
      signal?.throwIfAborted();
      if (entries.length !== indexKeys.length) throw corrupt(`${indexName} changed while loading`);
      for (let at = 0; at < entries.length; at++) {
        const entry = entries[at];
        if (!isEntry(entry))
          throw corrupt(`entry ${String(indexKeys[at])} of ${indexName} is malformed`);
        if (indexKeys[at] !== entry.offset)
          throw corrupt(`entry ${String(entry.offset)} of ${indexName} is filed under another key`);
        if (entry.offset < previousEnd)
          throw corrupt(`entries of ${indexName} overlap at ${String(entry.offset)}`);
        previousEnd = entry.offset + entry.length;
        visit(entry.offset, previousEnd);
      }
      for (let at = 0; at < Math.max(recordKeys.length, indexKeys.length); at++) {
        const record = recordKeys[at];
        const key = indexKeys[at];
        if (record === key) continue;
        throw corrupt(
          key === undefined ||
            (typeof record === "number" && typeof key === "number" && record < key)
            ? `record ${String(record)} of ${name} has no index entry`
            : `index entry ${String(key)} of ${name} has no record`,
        );
      }
    };
    await db.transaction([name, indexName], "readonly", "relaxed", (tx) => {
      const read = (range: IdbRange) => {
        // Queue all three bulk requests before any callback. Their results describe one
        // transaction snapshot; validate only after the last callback, then enqueue a page.
        let left = 3;
        let entries: unknown[] = [];
        let indexKeys: IdbKey[] = [];
        let recordKeys: IdbKey[] = [];
        const loaded = () => {
          if (--left !== 0) return;
          check(entries, indexKeys, recordKeys);
          const last = indexKeys.at(-1);
          if (indexKeys.length < LOAD_PAGE || typeof last !== "number") return;
          if (page === undefined) read({ lower: last, lowerOpen: true });
          else next = last;
        };
        tx.store(indexName).getAll(
          range,
          (values) => {
            entries = values;
            loaded();
          },
          LOAD_PAGE,
        );
        tx.store(indexName).getAllKeys(
          range,
          (keys) => {
            indexKeys = keys;
            loaded();
          },
          LOAD_PAGE,
        );
        tx.store(name).getAllKeys(
          range,
          (keys) => {
            recordKeys = keys;
            loaded();
          },
          LOAD_PAGE,
        );
      };
      read(typeof page?.from === "number" ? { lower: page.from } : {});
    });
    signal?.throwIfAborted();
    return next;
  }

  /** The end of the last record (the space's length). */
  get end(): number {
    return this.#lazyEnd ?? this.#index.end;
  }

  get records(): number {
    return this.#index.count;
  }

  get index(): IntervalIndex {
    return this.#index;
  }

  /** The transaction committed: its index changes stay. */
  commit(): void {
    this.#journal = [];
  }

  /** The transaction did not commit: undo its index changes. */
  rollback(): void {
    for (const undo of this.#journal.reverse()) undo();
    this.#journal = [];
  }

  /** Returns the index's memory charge (the session is closing). */
  close(): void {
    this.#index.release();
  }

  #put(tx: IdbTransactionLike, offset: number, bytes: ArrayBuffer): void {
    tx.store(this.name).put(offset, { offset, bytes } satisfies StoredRecord);
    tx.store(this.indexName).put(offset, { offset, length: bytes.byteLength } satisfies IndexEntry);
    if (this.#lazyEnd !== null)
      this.#setLazyEnd(Math.max(this.#lazyEnd, offset + bytes.byteLength));
    else {
      this.#index.insert(offset, offset + bytes.byteLength);
      this.#journal.push(() => {
        this.#index.removeStarts(offset, offset);
      });
    }
  }

  #setLazyEnd(end: number): void {
    const previous = this.#lazyEnd;
    if (previous === end) return;
    this.#lazyEnd = end;
    this.#journal.push(() => {
      this.#lazyEnd = previous;
    });
  }

  #removeStarts(first: number, last: number): void {
    const removed = this.#index.removeStarts(first, last);
    if (removed.length > 0)
      this.#journal.push(() => {
        for (const entry of removed) this.#index.insert(entry.start, entry.end);
      });
  }

  /** Removes `[start, end)`, trimming straddling records, then calls `next` (see "Clearing"). */
  clear(tx: IdbTransactionLike, start: number, end: number, next: () => void): void {
    this.#clear(tx, start, end, next, false);
  }

  /**
   * Removes several sorted, pairwise-disjoint non-empty ranges in one transaction. In lazy mode,
   * probes all ranges starting before `this.end` concurrently in one round-trip, skips empty
   * ranges with zero deletes, and clears only non-empty ranges serially via `inOrder`.
   */
  clearDisjoint(
    tx: IdbTransactionLike,
    ranges: ReadonlyArray<{ readonly offset: number; readonly length: number }>,
    next: () => void,
  ): void {
    if (ranges.length <= 1 || this.#lazyEnd === null) {
      inOrder(
        ranges.length,
        (at, done) => {
          const range = ranges[at];
          if (range === undefined) done();
          else this.clear(tx, range.offset, range.offset + range.length, done);
        },
        next,
      );
      return;
    }
    const baseEnd = this.#lazyEnd;
    const toProbe: Array<{ readonly offset: number; readonly length: number }> = [];
    for (const range of ranges) if (range.length > 0 && range.offset < baseEnd) toProbe.push(range);
    if (toProbe.length === 0) {
      next();
      return;
    }
    const index = tx.store(this.indexName);
    const nonEmpty: Array<{ readonly offset: number; readonly length: number }> = [];
    let left = toProbe.length;
    const doneProbing = () => {
      if (--left !== 0) return;
      if (nonEmpty.length === 0) {
        next();
        return;
      }
      inOrder(
        nonEmpty.length,
        (at, done) => {
          const range = nonEmpty[at];
          if (range === undefined) done();
          else this.clear(tx, range.offset, range.offset + range.length, done);
        },
        next,
      );
    };
    for (const range of toProbe) {
      index.last({ upper: range.offset + range.length, upperOpen: true }, (tail) => {
        if (tail !== undefined && !isEntry(tail))
          throw corrupt(`${this.indexName} is malformed near ${String(range.offset)}`);
        if (tail !== undefined && tail.offset + tail.length > range.offset) nonEmpty.push(range);
        doneProbing();
      });
    }
  }

  #clear(
    tx: IdbTransactionLike,
    start: number,
    end: number,
    next: () => void,
    keepEnd: boolean,
  ): void {
    if (this.#lazyEnd !== null) {
      this.#clearLazy(tx, start, end, next, keepEnd);
      return;
    }
    const overlapping = end > start ? this.#index.overlapping(start, end) : [];
    let first = 0;
    let last = overlapping.length - 1;
    const straddling: Interval[] = [];
    const head = overlapping[0];
    if (head !== undefined && head.start < start) {
      straddling.push(head);
      first = 1;
    }
    const tail = overlapping[last];
    if (tail !== undefined && last >= first && tail.end > end) {
      straddling.push(tail);
      last -= 1;
    }
    const lower = overlapping[first];
    const upper = overlapping[last];
    if (lower !== undefined && upper !== undefined && last >= first) {
      const range = { lower: lower.start, upper: upper.start };
      tx.store(this.name).deleteRange(range);
      tx.store(this.indexName).deleteRange(range);
      this.#removeStarts(lower.start, upper.start);
    }
    if (straddling.length === 0) {
      next();
      return;
    }
    // Boundary responses are consumed one at a time; output slices are bounded independently
    // of the record size. All bytes/keys remain in this transaction, so interruption is atomic.
    let at = 0;
    const visit = () => {
      const record = straddling[at++];
      if (record === undefined) {
        next();
        return;
      }
      tx.store(this.name).get(record.start, (value) => {
        const bytes = (value as StoredRecord | undefined)?.bytes;
        if (!(bytes instanceof ArrayBuffer) || bytes.byteLength !== record.end - record.start)
          throw corrupt(`record ${String(record.start)} of ${this.name} disagrees with its entry`);
        tx.store(this.name).delete(record.start);
        tx.store(this.indexName).delete(record.start);
        this.#removeStarts(record.start, record.start);
        if (record.start < start)
          this.#keepBoundary(tx, record.start, bytes, 0, start - record.start);
        if (record.end > end)
          this.#keepBoundary(tx, record.start, bytes, end - record.start, bytes.byteLength);
        visit();
      });
    };
    visit();
  }

  /** Each put clones synchronously; the previous output slice is no longer retained in JS. */
  #keepBoundary(
    tx: IdbTransactionLike,
    offset: number,
    bytes: ArrayBuffer,
    start: number,
    end: number,
  ): void {
    for (let at = start; at < end; at += IDB_BOUNDARY_BYTES)
      this.#put(tx, offset + at, bytes.slice(at, Math.min(end, at + IDB_BOUNDARY_BYTES)));
  }

  /** At most two boundary records are read; interior deletion is a native range operation. */
  #clearLazy(
    tx: IdbTransactionLike,
    start: number,
    end: number,
    next: () => void,
    keepEnd: boolean,
  ): void {
    if (end <= start || start >= this.end) {
      next();
      return;
    }
    const shrinks = !keepEnd && end >= this.end;
    const index = tx.store(this.indexName);
    const records = tx.store(this.name);
    const finish = () => {
      if (!shrinks) {
        next();
        return;
      }
      index.last(null, (entry) => {
        if (entry !== undefined && !isEntry(entry))
          throw corrupt(`${this.indexName} has a malformed last entry`);
        this.#setLazyEnd(entry === undefined ? 0 : entry.offset + entry.length);
        next();
      });
    };
    const trimAndDelete = (straddling: readonly IndexEntry[], deleteInterior: boolean) => {
      let at = 0;
      const visit = () => {
        const entry = straddling[at++];
        if (entry === undefined) {
          if (deleteInterior) {
            // New boundary parts are strictly before start or at/after end; the range delete
            // cannot erase them. Read/trim each old boundary BEFORE deleting interior keys.
            const range = { lower: start, upper: end, upperOpen: true };
            records.deleteRange(range);
            index.deleteRange(range);
          }
          finish();
          return;
        }
        records.get(entry.offset, (value) => {
          const bytes = (value as StoredRecord | undefined)?.bytes;
          if (!(bytes instanceof ArrayBuffer) || bytes.byteLength !== entry.length)
            throw corrupt(
              `record ${String(entry.offset)} of ${this.name} disagrees with its entry`,
            );
          records.delete(entry.offset);
          index.delete(entry.offset);
          if (entry.offset < start)
            this.#keepBoundary(tx, entry.offset, bytes, 0, start - entry.offset);
          if (entry.offset + entry.length > end)
            this.#keepBoundary(tx, entry.offset, bytes, end - entry.offset, entry.length);
          visit();
        });
      };
      visit();
    };
    // Probe the last entry starting strictly before `end` first: when `[start, end)` is empty
    // (or only straddled by a single record before `start`), this avoids both a second cursor
    // and unnecessary range deletes.
    index.last({ upper: end, upperOpen: true }, (tail) => {
      if (tail === undefined) {
        finish();
        return;
      }
      if (!isEntry(tail)) throw corrupt(`${this.indexName} is malformed near ${String(start)}`);
      if (tail.offset < start) {
        if (tail.offset + tail.length <= start) {
          finish();
          return;
        }
        trimAndDelete([tail], false);
        return;
      }
      index.last({ upper: start, upperOpen: true }, (head) => {
        if (head !== undefined && !isEntry(head))
          throw corrupt(`${this.indexName} is malformed near ${String(start)}`);
        if (head !== undefined && head.offset + head.length > tail.offset)
          throw corrupt(`${this.indexName} has overlapping boundary records`);
        const straddling: IndexEntry[] = [];
        if (head !== undefined && head.offset + head.length > start) straddling.push(head);
        if (tail.offset + tail.length > end) straddling.push(tail);
        trimAndDelete(straddling, true);
      });
    });
  }

  #putBytes(tx: IdbTransactionLike, offset: number, bytes: Uint8Array): void {
    // A standalone buffer of one record is stored as it is; anything else is cut into records.
    const whole =
      bytes.length <= IDB_RECORD_BYTES &&
      bytes.byteOffset === 0 &&
      bytes.byteLength === bytes.buffer.byteLength;
    if (whole) this.#put(tx, offset, bytes.buffer as ArrayBuffer);
    else
      for (let done = 0; done < bytes.length; done += IDB_RECORD_BYTES)
        this.#put(tx, offset + done, bytes.slice(done, done + IDB_RECORD_BYTES).buffer);
  }

  /** Writes `bytes` at `offset` (replacing what it overlaps), then calls `next`. */
  write(tx: IdbTransactionLike, offset: number, bytes: Uint8Array, next: () => void): void {
    if (bytes.length === 0) {
      next();
      return;
    }
    this.#clear(
      tx,
      offset,
      offset + bytes.length,
      () => {
        this.#putBytes(tx, offset, bytes);
        next();
      },
      true,
    );
  }

  /**
   * Writes several pairwise-disjoint ranges in one transaction. In lazy mode, probes all ranges
   * starting before `this.end` concurrently in one round-trip, writes non-overlapping ranges at
   * once, and falls back serially via `inOrder` only for ranges overlapping existing records.
   */
  writeDisjoint(
    tx: IdbTransactionLike,
    writes: ReadonlyArray<{ readonly offset: number; readonly bytes: Uint8Array }>,
    next: () => void,
  ): void {
    if (writes.length <= 1 || this.#lazyEnd === null) {
      inOrder(
        writes.length,
        (at, done) => {
          const item = writes[at];
          if (item === undefined) done();
          else this.write(tx, item.offset, item.bytes, done);
        },
        next,
      );
      return;
    }
    const baseEnd = this.#lazyEnd;
    const direct: Array<{ readonly offset: number; readonly bytes: Uint8Array }> = [];
    const toProbe: Array<{ readonly offset: number; readonly bytes: Uint8Array }> = [];
    for (const item of writes) {
      if (item.bytes.length === 0) continue;
      if (item.offset >= baseEnd) direct.push(item);
      else toProbe.push(item);
    }
    if (toProbe.length === 0) {
      for (const item of direct) this.#putBytes(tx, item.offset, item.bytes);
      next();
      return;
    }
    const index = tx.store(this.indexName);
    const overlapping: Array<{ readonly offset: number; readonly bytes: Uint8Array }> = [];
    let left = toProbe.length;
    const doneProbing = () => {
      if (--left !== 0) return;
      for (const item of direct) this.#putBytes(tx, item.offset, item.bytes);
      if (overlapping.length === 0) {
        next();
        return;
      }
      inOrder(
        overlapping.length,
        (at, done) => {
          const item = overlapping[at];
          if (item === undefined) done();
          else this.write(tx, item.offset, item.bytes, done);
        },
        next,
      );
    };
    for (const item of toProbe) {
      index.last({ upper: item.offset + item.bytes.length, upperOpen: true }, (tail) => {
        if (tail !== undefined && !isEntry(tail))
          throw corrupt(`${this.indexName} is malformed near ${String(item.offset)}`);
        if (
          tail === undefined ||
          (tail.offset < item.offset && tail.offset + tail.length <= item.offset)
        )
          direct.push(item);
        else overlapping.push(item);
        doneProbing();
      });
    }
  }

  #readIndex(
    index: ReturnType<IdbTransactionLike["store"]>,
    start: number,
    end: number,
    then: (entries: readonly unknown[]) => void,
  ): void {
    let before: unknown;
    let inside: unknown[] = [];
    let pending = 2;
    const done = () => {
      if (--pending === 0) then(before === undefined ? inside : [before, ...inside]);
    };
    index.last({ upper: start, upperOpen: true }, (entry) => {
      before = entry;
      done();
    });
    index.getAll({ lower: start, upper: end, upperOpen: true }, (values) => {
      inside = values;
      done();
    });
  }

  /**
   * Fills `target` with the bytes at `offset`, then calls `then` (see "Who trusts what"). `tx`'s
   * scope must hold both stores. A missing or mismatched record aborts with `StoreCorruptionError`.
   */
  read(
    tx: IdbTransactionLike,
    offset: number,
    target: Uint8Array,
    then: () => void,
    serial = false,
  ): void {
    target.fill(0);
    if (target.length === 0) {
      then();
      return;
    }
    if (serial) {
      this.#readSerial(tx, offset, target, then);
      return;
    }
    const end = offset + target.length;
    this.#readIndex(tx.store(this.indexName), offset, end, (raw) => {
      const entries: IndexEntry[] = [];
      let previousEnd = -1;
      for (const entry of raw) {
        if (!isEntry(entry) || entry.offset < previousEnd)
          throw corrupt(`${this.indexName} is malformed near ${String(offset)}`);
        previousEnd = entry.offset + entry.length;
        if (previousEnd > offset) entries.push(entry);
      }
      let left = entries.length;
      if (left === 0) {
        then();
        return;
      }
      const records = tx.store(this.name);
      const issue = (entry: IndexEntry) =>
        records.get(entry.offset, (value) => {
          const found = value as StoredRecord | undefined;
          if (!(found?.bytes instanceof ArrayBuffer) || found.bytes.byteLength !== entry.length)
            throw corrupt(
              `record ${String(entry.offset)} of ${this.name} is missing or disagrees with its entry`,
            );
          const from = Math.max(offset, entry.offset);
          const to = Math.min(end, entry.offset + entry.length);
          target.set(new Uint8Array(found.bytes, from - entry.offset, to - from), from - offset);
          left -= 1;
          if (left === 0) then();
        });
      for (const entry of entries) issue(entry);
    });
  }

  /**
   * `read` for several disjoint ranges, ascending by offset, in one transaction. Each record is
   * read once however many ranges it holds, and at most `READ_MANY_BYTES` of records are in flight.
   */
  readMany(tx: IdbTransactionLike, reads: readonly RangeRead[]): void {
    const wanted = reads.filter(({ target }) => target.length > 0);
    let previous = 0;
    for (const { offset, target } of wanted) {
      if (offset < previous) throw new RangeError("Grouped reads must be ascending and disjoint");
      previous = offset + target.length;
      target.fill(0);
    }
    const index = tx.store(this.indexName),
      records = tx.store(this.name);
    const queue: Array<{ readonly entry: IndexEntry; readonly first: number }> = [];
    let issued = 0,
      inFlight = 0;
    const pump = (): void => {
      while (issued < queue.length) {
        const next = queue[issued];
        if (next === undefined) return;
        const { entry, first } = next;
        if (inFlight > 0 && inFlight + entry.length > READ_MANY_BYTES) return;
        issued += 1;
        inFlight += entry.length;
        records.get(entry.offset, (value) => {
          inFlight -= entry.length;
          const found = value as StoredRecord | undefined;
          if (!(found?.bytes instanceof ArrayBuffer) || found.bytes.byteLength !== entry.length)
            throw corrupt(
              `record ${String(entry.offset)} of ${this.name} is missing or disagrees with its entry`,
            );
          const end = entry.offset + entry.length;
          for (let k = first; k < wanted.length; k++) {
            const read = wanted[k];
            if (read === undefined || read.offset >= end) break;
            const from = Math.max(read.offset, entry.offset);
            const to = Math.min(read.offset + read.target.length, end);
            if (to > from)
              read.target.set(
                new Uint8Array(found.bytes, from - entry.offset, to - from),
                from - read.offset,
              );
          }
          pump();
        });
      }
    };
    for (let at = 0; at < wanted.length;) {
      const start = wanted[at]?.offset ?? 0;
      const run = at;
      let end = start;
      for (; at < wanted.length; at++) {
        const read = wanted[at];
        if (read === undefined) break;
        const stop = read.offset + read.target.length;
        if (at > run && (read.offset - end > INDEX_RUN_GAP || stop - start > INDEX_RUN_SPAN)) break;
        end = stop;
      }
      this.#readIndex(index, start, end, (raw) => {
        let previousEnd = -1,
          first = run;
        for (const entry of raw) {
          if (!isEntry(entry) || entry.offset < previousEnd)
            throw corrupt(`${this.indexName} is malformed near ${String(start)}`);
          previousEnd = entry.offset + entry.length;
          // The first range that ends past the record's start: the record holds bytes of it or none.
          for (; first < wanted.length; first++) {
            const read = wanted[first];
            if (read !== undefined && read.offset + read.target.length > entry.offset) break;
          }
          const read = wanted[first];
          if (read !== undefined && read.offset < previousEnd) queue.push({ entry, first });
        }
        pump();
      });
    }
  }

  #readSerial(tx: IdbTransactionLike, offset: number, target: Uint8Array, then: () => void): void {
    const end = offset + target.length,
      index = tx.store(this.indexName),
      records = tx.store(this.name);
    let previousEnd = -1;
    const consume = (entry: unknown, done: () => void) => {
      if (!isEntry(entry) || entry.offset < previousEnd)
        throw corrupt(`${this.indexName} is malformed near ${String(offset)}`);
      previousEnd = entry.offset + entry.length;
      if (previousEnd <= offset) {
        done();
        return;
      }
      records.get(entry.offset, (value) => {
        const found = value as StoredRecord | undefined;
        if (!(found?.bytes instanceof ArrayBuffer) || found.bytes.byteLength !== entry.length)
          throw corrupt(
            `record ${String(entry.offset)} of ${this.name} is missing or disagrees with its entry`,
          );
        const from = Math.max(offset, entry.offset),
          to = Math.min(end, entry.offset + entry.length);
        target.set(new Uint8Array(found.bytes, from - entry.offset, to - from), from - offset);
        done();
      });
    };
    const page = (after: number | null) => {
      index.getAll(
        { lower: after ?? offset, lowerOpen: after !== null, upper: end, upperOpen: true },
        (entries) => {
          let last = after;
          inOrder(
            entries.length,
            (at, done) => {
              const entry = entries[at];
              if (
                !isEntry(entry) ||
                entry.offset < offset ||
                (last !== null && entry.offset <= last) ||
                entry.offset >= end
              )
                throw corrupt(`${this.indexName} is malformed near ${String(offset)}`);
              last = entry.offset;
              consume(entry, done);
            },
            () => {
              if (entries.length === SERIAL_READ_PAGE && last !== null) page(last);
              else then();
            },
          );
        },
        SERIAL_READ_PAGE,
      );
    };
    index.last({ upper: offset, upperOpen: true }, (before) => {
      if (before === undefined) page(null);
      else consume(before, () => page(null));
    });
  }

  /** Empties the space (and its index), then calls `next`. */
  reset(tx: IdbTransactionLike, next: () => void): void {
    tx.store(this.name).clear();
    tx.store(this.indexName).clear();
    if (this.#lazyEnd !== null) this.#setLazyEnd(0);
    else this.#removeStarts(0, Number.MAX_SAFE_INTEGER);
    next();
  }
}
