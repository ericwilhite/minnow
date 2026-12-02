/**
 * Deletion marks (position → seq of the delete) in an explicitly sized table, so what they cost is
 * known exactly and charged before it is allocated (#70 round 12 review: a `Map` of marks grows its
 * hidden capacity by doubling, so many maps just past a growth point held 25 MB more than 32 B a
 * mark paid for, and a memtable's marks were not charged at all).
 *
 * Open addressing with linear probing over one `Float64Array` of `[position, seq]` slot pairs. A
 * delete leaves a tombstone and never allocates, so undo, pruning and release cannot fail, and
 * iterating while deleting is safe. Only an insert resizes: when the live and dead slots would pass
 * three quarters of the table, it rehashes into the smallest table that holds the live marks at that
 * load (larger, the same, or smaller), charging the new array before the old one is freed. An
 * emptied table frees everything it charged.
 */
import { MemtableMemoryError, type Charge } from "./bytes.js";
import { residentChanged } from "./resident-epoch.js";

/** Bytes per slot: a position and a seq, both float64. */
export const MARK_SLOT_BYTES = 16;
/** One slot array's fixed cost beside its slots: the typed array, its buffer and backing store. */
export const MARK_ARRAY_BYTES = 256;
/** The table object while it holds marks, and its entry in a map of tables (`GroupDeletes`). */
export const MARK_TABLE_BYTES = 128;
const MIN_SLOTS = 8;
const EMPTY = -1;
const GONE = -2;

/** Slots a table of `size` live marks takes at its load limit (three quarters). */
function slotsFor(size: number): number {
  let slots = MIN_SLOTS;
  while (size * 4 > slots * 3) slots *= 2;
  return slots;
}

function arrayBytes(slots: number): number {
  return MARK_ARRAY_BYTES + slots * MARK_SLOT_BYTES;
}

export class MarkTable {
  readonly #charge: Charge;
  #data: Float64Array | null = null;
  #shift = 32;
  #size = 0;
  #gone = 0;
  #bytes = 0;
  /**
   * A group source's marks (`Memtable.marksOutlive`): a held release reports what pruning them
   * frees (`prunedBytes`), memoized under the resident epoch, so every change moves it.
   */
  outlives = false;

  constructor(charge: Charge) {
    this.#charge = charge;
  }

  get size(): number {
    return this.#size;
  }

  /** Bytes charged now (zero while empty). */
  get bytes(): number {
    return this.#bytes;
  }

  /**
   * At most what adding `added` positions this table does not hold yet charges at its peak: its
   * growth, plus the array the last resize copies from (held beside the new one). `table`
   * undefined: a table not made yet. Tombstones an insert could reuse are counted as unusable, so
   * this never quotes too little.
   */
  static growth(table: MarkTable | undefined, added: number): number {
    const quote = MarkTable.quote(table, added);
    return quote.net + quote.copied;
  }

  /**
   * `growth` in its two parts: `net`, what the table holds more once the marks are in, and
   * `copied`, the old array its last resize frees after the new one is charged. Several tables
   * grown in one step resize one at a time, so their peak is Σ `net` plus the largest `copied`.
   */
  static quote(table: MarkTable | undefined, added: number): { net: number; copied: number } {
    if (added <= 0) return { net: 0, copied: 0 };
    const data = table === undefined ? null : table.#data;
    let slots = data === null ? 0 : data.length / 2;
    let size = table === undefined ? 0 : table.#size;
    let used = size + (table === undefined ? 0 : table.#gone);
    const start = table === undefined ? 0 : table.#bytes;
    let bytes = start;
    let old = 0;
    while (added > 0) {
      const room = Math.floor((slots * 3) / 4) - used;
      if (slots > 0 && room >= added) break;
      if (slots > 0 && room > 0) {
        size += room;
        added -= room;
      }
      // The next insert resizes: the new array is charged before the old one goes.
      const next = slotsFor(size + 1);
      old = slots === 0 ? 0 : arrayBytes(slots);
      bytes = bytes - old + arrayBytes(next) + (slots === 0 && size === 0 ? MARK_TABLE_BYTES : 0);
      slots = next;
      used = size;
    }
    return { net: bytes - start, copied: old };
  }

  /**
   * The seq through which a held release will prune these marks (`prune`), registered before it
   * runs: a later release that frees the same marks reports them only when that one frees none
   * (`unclaimedBytes`), so an older reader's figure counts each byte once.
   */
  pruneAt: number | null = null;

  /** What a release that frees every mark reports, given an earlier pending `pruneAt`. */
  unclaimedBytes(): number {
    return this.pruneAt !== null && this.prunedBytes(this.pruneAt) > 0 ? 0 : this.#bytes;
  }

  get(position: number): number | undefined {
    const data = this.#data;
    if (data === null) return undefined;
    const mask = data.length / 2 - 1;
    for (let slot = Math.imul(position, 0x9e3779b1) >>> this.#shift; ; slot = (slot + 1) & mask) {
      const key = data[slot * 2] ?? EMPTY;
      if (key === position) return data[slot * 2 + 1];
      if (key === EMPTY) return undefined;
    }
  }

  has(position: number): boolean {
    return this.get(position) !== undefined;
  }

  /**
   * Marks `position` deleted at `seq` (or restamps it). A new mark may resize: that is charged first,
   * and a refusal throws `MemtableMemoryError` with nothing changed. Restamping never allocates.
   */
  set(position: number, seq: number): this {
    if (this.outlives) residentChanged();
    const data = this.#data;
    if (data !== null) {
      const mask = data.length / 2 - 1;
      let free = -1;
      for (let slot = Math.imul(position, 0x9e3779b1) >>> this.#shift; ; slot = (slot + 1) & mask) {
        const key = data[slot * 2] ?? EMPTY;
        if (key === position) {
          data[slot * 2 + 1] = seq;
          return this;
        }
        if (key === GONE && free < 0) free = slot;
        if (key === EMPTY) {
          if (free >= 0) {
            data[free * 2] = position;
            data[free * 2 + 1] = seq;
            this.#gone--;
            this.#size++;
            return this;
          }
          if ((this.#size + this.#gone + 1) * 4 <= data.length * 1.5) {
            data[slot * 2] = position;
            data[slot * 2 + 1] = seq;
            this.#size++;
            return this;
          }
          break;
        }
      }
    }
    this.#place(this.#resize(slotsFor(this.#size + 1)), position, seq);
    this.#size++;
    return this;
  }

  /** Unmarks `position`; never allocates. An emptied table frees everything it charged. */
  delete(position: number): boolean {
    const data = this.#data;
    if (data === null) return false;
    if (this.outlives) residentChanged();
    const mask = data.length / 2 - 1;
    for (let slot = Math.imul(position, 0x9e3779b1) >>> this.#shift; ; slot = (slot + 1) & mask) {
      const key = data[slot * 2] ?? EMPTY;
      if (key === position) {
        data[slot * 2] = GONE;
        this.#size--;
        this.#gone++;
        if (this.#size === 0) this.clear();
        return true;
      }
      if (key === EMPTY) return false;
    }
  }

  /** Unmarks every position deleted at `seq ≤ through`; never allocates. An emptied table frees
   * everything it charged. */
  prune(through: number): void {
    const data = this.#data;
    if (data === null) return;
    if (this.outlives) residentChanged();
    for (let slot = 0; slot < data.length; slot += 2)
      if ((data[slot] ?? EMPTY) >= 0 && (data[slot + 1] ?? 0) <= through) {
        data[slot] = GONE;
        this.#size--;
        this.#gone++;
      }
    if (this.#size === 0) this.clear();
  }

  /** What `prune(through)` frees: everything charged when no mark is later than `through`. */
  prunedBytes(through: number): number {
    for (const seq of this.values()) if (seq > through) return 0;
    return this.#bytes;
  }

  /** Frees every mark and the charge. Iterators already running keep reading what they began. */
  clear(): void {
    this.#data = null;
    this.#shift = 32;
    this.#size = 0;
    this.#gone = 0;
    if (this.#bytes > 0) {
      this.#charge.free(this.#bytes);
      // A held release may report these bytes (`ReaderRegistry.holdUntilOlderClose`, "resident").
      residentChanged();
    }
    this.#bytes = 0;
  }

  *entries(): IterableIterator<[number, number]> {
    const data = this.#data;
    if (data === null) return;
    for (let slot = 0; slot < data.length; slot += 2) {
      const key = data[slot] ?? EMPTY;
      if (key >= 0) yield [key, data[slot + 1] ?? 0];
    }
  }

  *keys(): IterableIterator<number> {
    const data = this.#data;
    if (data === null) return;
    for (let slot = 0; slot < data.length; slot += 2) {
      const key = data[slot] ?? EMPTY;
      if (key >= 0) yield key;
    }
  }

  *values(): IterableIterator<number> {
    const data = this.#data;
    if (data === null) return;
    for (let slot = 0; slot < data.length; slot += 2)
      if ((data[slot] ?? EMPTY) >= 0) yield data[slot + 1] ?? 0;
  }

  [Symbol.iterator](): IterableIterator<[number, number]> {
    return this.entries();
  }

  #place(data: Float64Array, position: number, seq: number): void {
    const mask = data.length / 2 - 1;
    let slot = Math.imul(position, 0x9e3779b1) >>> this.#shift;
    while ((data[slot * 2] ?? EMPTY) !== EMPTY) slot = (slot + 1) & mask;
    data[slot * 2] = position;
    data[slot * 2 + 1] = seq;
  }

  #resize(slots: number): Float64Array {
    const old = this.#data;
    const bytes = arrayBytes(slots) + (old === null ? MARK_TABLE_BYTES : 0);
    if (!this.#charge.allocate(bytes)) throw new MemtableMemoryError(bytes);
    this.#bytes += bytes;
    const data = new Float64Array(slots * 2).fill(EMPTY);
    this.#shift = 32 - Math.log2(slots);
    if (old !== null) {
      for (let slot = 0; slot < old.length; slot += 2) {
        const key = old[slot] ?? EMPTY;
        if (key >= 0) this.#place(data, key, old[slot + 1] ?? 0);
      }
      const freed = arrayBytes(old.length / 2);
      this.#bytes -= freed;
      this.#charge.free(freed);
    }
    this.#data = data;
    this.#gone = 0;
    residentChanged();
    return data;
  }
}
