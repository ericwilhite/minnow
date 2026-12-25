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
import { MAX_STATEMENTS, PENDING_BASE } from "../access/snapshot.js";
import { MemtableMemoryError, type Charge } from "./bytes.js";
import { residentChanged } from "./resident-epoch.js";
import {
  MARK_ARRAY_BYTES,
  MARK_TABLE_BYTES,
  markArrayBytes as arrayBytes,
  markQuote,
  markSlotsFor as slotsFor,
} from "./step-charge.js";

const EMPTY = -1;
const GONE = -2;
/** Maximum row position represented in compact uniform-seq bitmap mode (32 KiB cap). */
const UNIFORM_MAX_POS = 262_144;

function popcount32(v: number): number {
  let x = v >>> 0;
  x -= (x >>> 1) & 0x55555555;
  x = (x & 0x33333333) + ((x >>> 2) & 0x33333333);
  return (Math.imul((x + (x >>> 4)) & 0x0f0f0f0f, 0x01010101) >>> 24) | 0;
}

function bitArrayBytes(words: number): number {
  return MARK_ARRAY_BYTES + words * 4;
}

function wordsForPosition(position: number): number {
  const needed = (position >>> 5) + 1;
  let words = 16;
  while (words < needed) words *= 2;
  return words;
}

export class MarkTable {
  readonly #charge: Charge;
  readonly #compactUniform: boolean;
  #data: Float64Array | null = null;
  #bits: Uint32Array | null = null;
  #uniformSeq = 0;
  #shift = 32;
  #size = 0;
  #gone = 0;
  #bytes = 0;
  /** Monotonic bounds over live marks (tightened on `resize`/`prune`, reset on `clear`). */
  #maxPos = -1;
  #maxCommittedSeq = -1;
  #minCommittedSeq = Infinity;
  /** Exact count of live marks with `seq >= PENDING_BASE`. */
  #pendingCount = 0;
  /**
   * A group source's marks (`Memtable.marksOutlive`): a held release reports what pruning them
   * frees (`prunedBytes`), memoized under the resident epoch, so every change moves it.
   */
  outlives = false;

  constructor(charge: Charge, compactUniform = false) {
    this.#charge = charge;
    this.#compactUniform = compactUniform;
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
  static quote(
    table: MarkTable | undefined,
    added: number,
    seq?: number,
    maxPosition?: number,
  ): { net: number; copied: number } {
    if (table === undefined) return markQuote(undefined, added);
    if (table.#bits !== null) {
      if (added <= 0) return { net: 0, copied: 0 };
      const oldBitsBytes = table.#bytes - MARK_TABLE_BYTES;
      if (
        seq !== undefined &&
        seq === table.#uniformSeq &&
        maxPosition !== undefined &&
        maxPosition >= 0 &&
        maxPosition < UNIFORM_MAX_POS
      ) {
        const neededWords = wordsForPosition(maxPosition);
        if (neededWords <= table.#bits.length) return { net: 0, copied: 0 };
        const nextBytes = bitArrayBytes(neededWords);
        if (nextBytes <= arrayBytes(slotsFor(table.#size + 1))) {
          return { net: Math.max(0, nextBytes - oldBitsBytes), copied: nextBytes };
        }
      }
      const full = markQuote(undefined, table.#size + added);
      return {
        net: Math.max(0, full.net - table.#bytes),
        copied: Math.max(full.copied, oldBitsBytes),
      };
    }
    const data = table.#data;
    return markQuote(
      {
        slots: data === null ? 0 : data.length / 2,
        size: table.#size,
        gone: table.#gone,
        bytes: table.#bytes,
      },
      added,
    );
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
    const bits = this.#bits;
    if (bits !== null) {
      if (position < 0) return undefined;
      const word = position >>> 5;
      if (word >= bits.length) return undefined;
      return ((bits[word] ?? 0) & (1 << (position & 31))) !== 0 ? this.#uniformSeq : undefined;
    }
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
   * Restamps the marks at `positions[from, to)` to `lsn` where those are few for this table, and
   * says whether it did: `restampAllPending` walks the whole table, which a commit of one row
   * among 30,000 deleted before it pays for every time. Never allocates: a bitmap, whose one seq
   * is restamped at once, is left to that walk.
   */
  restampFew(positions: Uint16Array, from: number, to: number, lsn: number): boolean {
    const slots = (this.#data?.length ?? 0) / 2;
    if ((to - from) * 8 > slots) return false;
    for (let k = from; k < to; k++) {
      const position = positions[k] ?? 0;
      if (this.has(position)) this.set(position, lsn);
    }
    return true;
  }

  /**
   * Restamps every pending mark (`seq >= PENDING_BASE`) in this table to `lsn` without allocating.
   * O(1) when the table has no pending marks or is in uniform-seq bitmap mode; one linear pass
   * over `#data` otherwise.
   */
  restampAllPending(lsn: number): boolean {
    if (this.#pendingCount === 0) return true;
    if (this.#bits !== null) {
      if (this.#uniformSeq < PENDING_BASE) return true;
      if (this.outlives) residentChanged();
      this.#uniformSeq = lsn;
      this.#pendingCount = 0;
      this.#maxCommittedSeq = lsn;
      this.#minCommittedSeq = lsn;
      return true;
    }
    const data = this.#data;
    if (data === null) return true;
    if (this.outlives) residentChanged();
    for (let slot = 0; slot < data.length; slot += 2) {
      if ((data[slot] ?? EMPTY) >= 0 && (data[slot + 1] ?? 0) >= PENDING_BASE) {
        data[slot + 1] = lsn;
      }
    }
    this.#pendingCount = 0;
    if (lsn > this.#maxCommittedSeq) this.#maxCommittedSeq = lsn;
    if (lsn < this.#minCommittedSeq) this.#minCommittedSeq = lsn;
    return true;
  }

  /**
   * Marks `position` deleted at `seq` (or restamps it). A new mark may resize: that is charged first,
   * and a refusal throws `MemtableMemoryError` with nothing changed. Restamping never allocates.
   */
  set(position: number, seq: number): this {
    if (this.outlives) residentChanged();
    if (this.#bits !== null) {
      const bits = this.#bits;
      if (seq === this.#uniformSeq && position >= 0 && position < UNIFORM_MAX_POS) {
        const word = position >>> 5;
        const mask = 1 << (position & 31);
        if (word < bits.length) {
          if (((bits[word] ?? 0) & mask) !== 0) return this;
          bits[word] = (bits[word] ?? 0) | mask;
          this.#size++;
          if (position > this.#maxPos) this.#maxPos = position;
          if (seq >= PENDING_BASE) this.#pendingCount++;
          return this;
        }
        const words = wordsForPosition(position);
        if (bitArrayBytes(words) <= arrayBytes(slotsFor(this.#size + 1))) {
          const nextBytes = bitArrayBytes(words);
          if (!this.#charge.allocate(nextBytes)) throw new MemtableMemoryError(nextBytes);
          this.#bytes += nextBytes;
          const grown = new Uint32Array(words);
          grown.set(bits);
          grown[word] = mask;
          const freed = bitArrayBytes(bits.length);
          this.#bytes -= freed;
          this.#charge.free(freed);
          this.#bits = grown;
          this.#size++;
          if (position > this.#maxPos) this.#maxPos = position;
          if (seq >= PENDING_BASE) this.#pendingCount++;
          residentChanged();
          return this;
        }
        this.#promoteBitsToHash(this.#size + 1);
      } else if (
        this.#size === 1 &&
        position >= 0 &&
        position >>> 5 < bits.length &&
        ((bits[position >>> 5] ?? 0) & (1 << (position & 31))) !== 0
      ) {
        // Restamping the sole mark in place never allocates.
        this.#uniformSeq = seq;
        if (seq >= PENDING_BASE) {
          this.#pendingCount = 1;
          this.#maxCommittedSeq = -1;
          this.#minCommittedSeq = Infinity;
        } else {
          this.#pendingCount = 0;
          this.#maxCommittedSeq = seq;
          this.#minCommittedSeq = seq;
        }
        return this;
      } else {
        const present =
          position >= 0 &&
          position >>> 5 < bits.length &&
          ((bits[position >>> 5] ?? 0) & (1 << (position & 31))) !== 0;
        this.#promoteBitsToHash(this.#size + (present ? 0 : 1));
      }
    }
    const data = this.#data;
    if (data !== null) {
      const mask = data.length / 2 - 1;
      let free = -1;
      for (let slot = Math.imul(position, 0x9e3779b1) >>> this.#shift; ; slot = (slot + 1) & mask) {
        const key = data[slot * 2] ?? EMPTY;
        if (key === position) {
          const prev = data[slot * 2 + 1] ?? 0;
          if (prev >= PENDING_BASE) this.#pendingCount--;
          data[slot * 2 + 1] = seq;
          if (seq >= PENDING_BASE) this.#pendingCount++;
          else {
            if (seq > this.#maxCommittedSeq) this.#maxCommittedSeq = seq;
            if (seq < this.#minCommittedSeq) this.#minCommittedSeq = seq;
          }
          return this;
        }
        if (key === GONE && free < 0) free = slot;
        if (key === EMPTY) {
          if (free >= 0) {
            data[free * 2] = position;
            data[free * 2 + 1] = seq;
            this.#gone--;
            this.#size++;
            if (position > this.#maxPos) this.#maxPos = position;
            if (seq >= PENDING_BASE) this.#pendingCount++;
            else {
              if (seq > this.#maxCommittedSeq) this.#maxCommittedSeq = seq;
              if (seq < this.#minCommittedSeq) this.#minCommittedSeq = seq;
            }
            return this;
          }
          if ((this.#size + this.#gone + 1) * 4 <= data.length * 1.5) {
            data[slot * 2] = position;
            data[slot * 2 + 1] = seq;
            this.#size++;
            if (position > this.#maxPos) this.#maxPos = position;
            if (seq >= PENDING_BASE) this.#pendingCount++;
            else {
              if (seq > this.#maxCommittedSeq) this.#maxCommittedSeq = seq;
              if (seq < this.#minCommittedSeq) this.#minCommittedSeq = seq;
            }
            return this;
          }
          break;
        }
      }
    }
    if (
      this.#compactUniform &&
      data !== null &&
      this.#size > 0 &&
      position >= 0 &&
      position < UNIFORM_MAX_POS &&
      this.#tryCompactHashToBits(position, seq)
    ) {
      return this;
    }
    this.#place(this.#resize(slotsFor(this.#size + 1)), position, seq);
    this.#size++;
    if (position > this.#maxPos) this.#maxPos = position;
    if (seq >= PENDING_BASE) this.#pendingCount++;
    else {
      if (seq > this.#maxCommittedSeq) this.#maxCommittedSeq = seq;
      if (seq < this.#minCommittedSeq) this.#minCommittedSeq = seq;
    }
    return this;
  }

  /**
   * Batch version of `set` for a run of positions `positions[from … to − 1]` sharing one `seq`.
   * Updates `run.to` after every placed mark so a mid-run `MemtableMemoryError` leaves `run`
   * naming the exact prefix placed.
   */
  setRun(positions: Uint16Array, from: number, to: number, seq: number, run: { to: number }): void {
    if (from >= to) return;
    if (this.outlives) residentChanged();
    const isPending = seq >= PENDING_BASE;
    let k = from;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    while (k < to) {
      const bits = this.#bits;
      if (bits !== null) {
        if (seq === this.#uniformSeq) {
          const len = bits.length;
          let added = 0;
          let maxPos = this.#maxPos;
          while (k < to) {
            const pos = positions[k] as number;
            const word = pos >>> 5;
            if (word >= len) break;
            const mask = 1 << (pos & 31);
            const cur = bits[word] as number;
            if ((cur & mask) === 0) {
              bits[word] = cur | mask;
              added++;
              if (pos > maxPos) maxPos = pos;
            }
            k++;
            run.to = k;
          }
          if (added > 0) {
            this.#size += added;
            this.#maxPos = maxPos;
            if (isPending) this.#pendingCount += added;
          }
          if (k < to) {
            this.set(positions[k] as number, seq);
            k++;
            run.to = k;
          }
          continue;
        }
        this.set(positions[k] as number, seq);
        k++;
        run.to = k;
        continue;
      }
      const data = this.#data;
      if (data === null) {
        this.set(positions[k] as number, seq);
        k++;
        run.to = k;
        continue;
      }
      const mask = (data.length >>> 1) - 1;
      const shift = this.#shift;
      const limit = (data.length * 3) >>> 3;
      let size = this.#size;
      let gone = this.#gone;
      let maxPos = this.#maxPos;
      let pending = this.#pendingCount;
      let maxCommitted = this.#maxCommittedSeq;
      let minCommitted = this.#minCommittedSeq;
      let needResize = false;
      while (k < to) {
        const pos = positions[k] as number;
        let free = -1;
        let placed = false;
        for (let slot = Math.imul(pos, 0x9e3779b1) >>> shift; ; slot = (slot + 1) & mask) {
          const idx = slot << 1;
          const key = data[idx] as number;
          if (key === pos) {
            const prev = data[idx + 1] as number;
            if (prev >= PENDING_BASE) pending--;
            data[idx + 1] = seq;
            if (isPending) pending++;
            else {
              if (seq > maxCommitted) maxCommitted = seq;
              if (seq < minCommitted) minCommitted = seq;
            }
            placed = true;
            break;
          }
          if (key === GONE && free < 0) free = idx;
          if (key === EMPTY) {
            if (free >= 0) {
              data[free] = pos;
              data[free + 1] = seq;
              gone--;
              size++;
              if (pos > maxPos) maxPos = pos;
              if (isPending) pending++;
              else {
                if (seq > maxCommitted) maxCommitted = seq;
                if (seq < minCommitted) minCommitted = seq;
              }
              placed = true;
              break;
            }
            if (size + gone + 1 <= limit) {
              data[idx] = pos;
              data[idx + 1] = seq;
              size++;
              if (pos > maxPos) maxPos = pos;
              if (isPending) pending++;
              else {
                if (seq > maxCommitted) maxCommitted = seq;
                if (seq < minCommitted) minCommitted = seq;
              }
              placed = true;
              break;
            }
            needResize = true;
            break;
          }
        }
        if (!placed) break;
        k++;
        run.to = k;
      }
      this.#size = size;
      this.#gone = gone;
      this.#maxPos = maxPos;
      this.#pendingCount = pending;
      this.#maxCommittedSeq = maxCommitted;
      this.#minCommittedSeq = minCommitted;
      if (needResize && k < to) {
        this.set(positions[k] as number, seq);
        k++;
        run.to = k;
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  }

  /** Unmarks `position`; never allocates. An emptied table frees everything it charged. */
  delete(position: number): boolean {
    const bits = this.#bits;
    if (bits !== null) {
      if (position < 0) return false;
      const word = position >>> 5;
      if (word >= bits.length) return false;
      const mask = 1 << (position & 31);
      if (((bits[word] ?? 0) & mask) === 0) return false;
      if (this.outlives) residentChanged();
      bits[word] = (bits[word] ?? 0) & ~mask;
      if (this.#uniformSeq >= PENDING_BASE) this.#pendingCount--;
      this.#size--;
      if (this.#size === 0) this.clear();
      return true;
    }
    const data = this.#data;
    if (data === null) return false;
    if (this.outlives) residentChanged();
    const mask = data.length / 2 - 1;
    for (let slot = Math.imul(position, 0x9e3779b1) >>> this.#shift; ; slot = (slot + 1) & mask) {
      const key = data[slot * 2] ?? EMPTY;
      if (key === position) {
        if ((data[slot * 2 + 1] ?? 0) >= PENDING_BASE) this.#pendingCount--;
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
    if (this.#bits !== null) {
      if (this.#uniformSeq <= through) {
        if (this.outlives) residentChanged();
        this.clear();
      }
      return;
    }
    const data = this.#data;
    if (data === null) return;
    if (this.outlives) residentChanged();
    let maxPos = -1;
    let maxCommitted = -1;
    let minCommitted = Infinity;
    for (let slot = 0; slot < data.length; slot += 2) {
      const key = data[slot] ?? EMPTY;
      if (key < 0) continue;
      const seq = data[slot + 1] ?? 0;
      if (seq <= through) {
        if (seq >= PENDING_BASE) this.#pendingCount--;
        data[slot] = GONE;
        this.#size--;
        this.#gone++;
      } else {
        if (key > maxPos) maxPos = key;
        if (seq < PENDING_BASE) {
          if (seq > maxCommitted) maxCommitted = seq;
          if (seq < minCommitted) minCommitted = seq;
        }
      }
    }
    if (this.#size === 0) this.clear();
    else {
      this.#maxPos = maxPos;
      this.#maxCommittedSeq = maxCommitted;
      this.#minCommittedSeq = minCommitted;
    }
  }

  /** What `prune(through)` frees: everything charged when no mark is later than `through`. */
  prunedBytes(through: number): number {
    if (this.#size === 0) return this.#bytes;
    if (this.#bits !== null) return this.#uniformSeq <= through ? this.#bytes : 0;
    if (through < PENDING_BASE) {
      if (this.#pendingCount > 0) return 0;
      if (this.#maxCommittedSeq <= through) return this.#bytes;
    } else if (through >= PENDING_BASE + MAX_STATEMENTS) {
      return this.#bytes;
    }
    const data = this.#data;
    if (data === null) return this.#bytes;
    for (let slot = 0; slot < data.length; slot += 2)
      if ((data[slot] ?? EMPTY) >= 0 && (data[slot + 1] ?? 0) > through) return 0;
    return this.#bytes;
  }

  /** Count of marks with `seq ≤ bound` and `position < rows`. O(1) in the common steady state. */
  countUnder(bound: number, rows: number): number {
    if (this.#size === 0 || rows <= 0) return 0;
    if (this.#maxPos < rows) {
      if (bound >= PENDING_BASE + MAX_STATEMENTS) return this.#size;
      if (this.#maxCommittedSeq <= bound) {
        if (this.#pendingCount === 0) return this.#size;
        if (bound < PENDING_BASE) return this.#size - this.#pendingCount;
      }
    }
    if (
      bound < PENDING_BASE &&
      (this.#size === this.#pendingCount || this.#minCommittedSeq > bound)
    )
      return 0;
    const bits = this.#bits;
    if (bits !== null) {
      if (this.#uniformSeq > bound) return 0;
      const fullWords = Math.min(bits.length, rows >>> 5);
      let count = 0;
      for (let w = 0; w < fullWords; w++) {
        const v = bits[w] ?? 0;
        if (v !== 0) count += popcount32(v);
      }
      const rem = rows & 31;
      if (rem !== 0 && fullWords < bits.length) {
        const v = (bits[fullWords] ?? 0) & ((1 << rem) - 1);
        if (v !== 0) count += popcount32(v);
      }
      return count;
    }
    const data = this.#data;
    if (data === null) return 0;
    let count = 0;
    for (let slot = 0; slot < data.length; slot += 2) {
      const key = data[slot] ?? EMPTY;
      if (key >= 0 && key < rows && (data[slot + 1] ?? 0) <= bound) count++;
    }
    return count;
  }

  /** Count of marks with `after < seq ≤ bound`. O(1) in the common steady state. */
  countBetween(after: number, bound: number): number {
    if (this.#size === 0 || bound <= after) return 0;
    if (bound < PENDING_BASE) {
      if (this.#size === this.#pendingCount || this.#maxCommittedSeq <= after) return 0;
      if (this.#minCommittedSeq > after && this.#maxCommittedSeq <= bound)
        return this.#size - this.#pendingCount;
    } else if (
      this.#minCommittedSeq > after &&
      (bound >= PENDING_BASE + MAX_STATEMENTS || this.#pendingCount === 0)
    ) {
      return this.#size;
    }
    if (this.#bits !== null)
      return this.#uniformSeq > after && this.#uniformSeq <= bound ? this.#size : 0;
    const data = this.#data;
    if (data === null) return 0;
    let count = 0;
    for (let slot = 0; slot < data.length; slot += 2) {
      if ((data[slot] ?? EMPTY) < 0) continue;
      const seq = data[slot + 1] ?? 0;
      if (seq > after && seq <= bound) count++;
    }
    return count;
  }

  /** Appends every mark with `seq ≤ bound` and `position < rows` into `out` (zero generator). */
  collectUnder(bound: number, rows: number, out: number[] = []): number[] {
    if (
      this.#size === 0 ||
      rows <= 0 ||
      (bound < PENDING_BASE && (this.#size === this.#pendingCount || this.#minCommittedSeq > bound))
    )
      return out;
    const bits = this.#bits;
    if (bits !== null) {
      if (this.#uniformSeq > bound) return out;
      const limitWords = Math.min(bits.length, Math.ceil(rows / 32));
      for (let w = 0; w < limitWords; w++) {
        let v = bits[w] ?? 0;
        if (v === 0) continue;
        const base = w << 5;
        while (v !== 0) {
          const lsb = v & -v;
          const pos = base + (31 - Math.clz32(lsb));
          if (pos < rows) out.push(pos);
          v ^= lsb;
        }
      }
      return out;
    }
    const data = this.#data;
    if (data === null) return out;
    for (let slot = 0; slot < data.length; slot += 2) {
      const key = data[slot] ?? EMPTY;
      if (key >= 0 && key < rows && (data[slot + 1] ?? 0) <= bound) out.push(key);
    }
    return out;
  }

  /** Appends every mark with `after < seq ≤ bound` into `out` (zero generator). */
  collectBetween(after: number, bound: number, out: number[] = []): number[] {
    if (
      this.#size === 0 ||
      bound <= after ||
      (bound < PENDING_BASE &&
        (this.#size === this.#pendingCount || this.#maxCommittedSeq <= after))
    )
      return out;
    const bits = this.#bits;
    if (bits !== null) {
      if (this.#uniformSeq <= after || this.#uniformSeq > bound) return out;
      for (let w = 0; w < bits.length; w++) {
        let v = bits[w] ?? 0;
        if (v === 0) continue;
        const base = w << 5;
        while (v !== 0) {
          const lsb = v & -v;
          out.push(base + (31 - Math.clz32(lsb)));
          v ^= lsb;
        }
      }
      return out;
    }
    const data = this.#data;
    if (data === null) return out;
    for (let slot = 0; slot < data.length; slot += 2) {
      const key = data[slot] ?? EMPTY;
      if (key < 0) continue;
      const seq = data[slot + 1] ?? 0;
      if (seq > after && seq <= bound) out.push(key);
    }
    return out;
  }

  /** Sets a bit in `bits` for every mark with `seq ≤ bound` and `position < rows`; returns count. */
  fillBitsUnder(bits: Uint32Array, rows: number, bound: number): number {
    if (
      this.#size === 0 ||
      rows <= 0 ||
      (bound < PENDING_BASE && (this.#size === this.#pendingCount || this.#minCommittedSeq > bound))
    )
      return 0;
    const src = this.#bits;
    if (src !== null) {
      if (this.#uniformSeq > bound) return 0;
      const fullWords = Math.min(src.length, rows >>> 5);
      let count = 0;
      for (let w = 0; w < fullWords; w++) {
        const v = src[w] ?? 0;
        if (v !== 0) {
          bits[w] = (bits[w] ?? 0) | v;
          count += popcount32(v);
        }
      }
      const rem = rows & 31;
      if (rem !== 0 && fullWords < src.length) {
        const v = (src[fullWords] ?? 0) & ((1 << rem) - 1);
        if (v !== 0) {
          bits[fullWords] = (bits[fullWords] ?? 0) | v;
          count += popcount32(v);
        }
      }
      return count;
    }
    const data = this.#data;
    if (data === null) return 0;
    let count = 0;
    if (
      this.#maxPos < rows &&
      (bound >= PENDING_BASE + MAX_STATEMENTS ||
        (this.#pendingCount === 0 && this.#maxCommittedSeq <= bound))
    ) {
      for (let slot = 0; slot < data.length; slot += 2) {
        const key = data[slot] ?? EMPTY;
        if (key >= 0) {
          bits[key >>> 5] = (bits[key >>> 5] ?? 0) | (1 << (key & 31));
          count++;
        }
      }
      return count;
    }
    for (let slot = 0; slot < data.length; slot += 2) {
      const key = data[slot] ?? EMPTY;
      if (key >= 0 && key < rows && (data[slot + 1] ?? 0) <= bound) {
        bits[key >>> 5] = (bits[key >>> 5] ?? 0) | (1 << (key & 31));
        count++;
      }
    }
    return count;
  }

  /** Frees every mark and the charge. Iterators already running keep reading what they began. */
  clear(): void {
    this.#data = null;
    this.#bits = null;
    this.#uniformSeq = 0;
    this.#shift = 32;
    this.#size = 0;
    this.#gone = 0;
    this.#maxPos = -1;
    this.#maxCommittedSeq = -1;
    this.#minCommittedSeq = Infinity;
    this.#pendingCount = 0;
    if (this.#bytes > 0) {
      this.#charge.free(this.#bytes);
      // A held release may report these bytes (`ReaderRegistry.holdUntilOlderClose`, "resident").
      residentChanged();
    }
    this.#bytes = 0;
  }

  *entries(): IterableIterator<[number, number]> {
    const bits = this.#bits;
    if (bits !== null) {
      const seq = this.#uniformSeq;
      for (let w = 0; w < bits.length; w++) {
        let v = bits[w] ?? 0;
        if (v === 0) continue;
        const base = w << 5;
        while (v !== 0) {
          const lsb = v & -v;
          yield [base + (31 - Math.clz32(lsb)), seq];
          v ^= lsb;
        }
      }
      return;
    }
    const data = this.#data;
    if (data === null) return;
    for (let slot = 0; slot < data.length; slot += 2) {
      const key = data[slot] ?? EMPTY;
      if (key >= 0) yield [key, data[slot + 1] ?? 0];
    }
  }

  *keys(): IterableIterator<number> {
    const bits = this.#bits;
    if (bits !== null) {
      for (let w = 0; w < bits.length; w++) {
        let v = bits[w] ?? 0;
        if (v === 0) continue;
        const base = w << 5;
        while (v !== 0) {
          const lsb = v & -v;
          yield base + (31 - Math.clz32(lsb));
          v ^= lsb;
        }
      }
      return;
    }
    const data = this.#data;
    if (data === null) return;
    for (let slot = 0; slot < data.length; slot += 2) {
      const key = data[slot] ?? EMPTY;
      if (key >= 0) yield key;
    }
  }

  *values(): IterableIterator<number> {
    const bits = this.#bits;
    if (bits !== null) {
      const seq = this.#uniformSeq;
      for (let k = 0; k < this.#size; k++) yield seq;
      return;
    }
    const data = this.#data;
    if (data === null) return;
    for (let slot = 0; slot < data.length; slot += 2)
      if ((data[slot] ?? EMPTY) >= 0) yield data[slot + 1] ?? 0;
  }

  [Symbol.iterator](): IterableIterator<[number, number]> {
    return this.entries();
  }

  /**
   * On a hash table resize of a `compactUniform` table, switches to a 1-bit-per-position bitmap
   * whenever every live mark plus `(position, seq)` share one `seq` and the bitmap fits within
   * the hash resize's byte cost (`arrayBytes(slotsFor(size + 1))`).
   */
  #tryCompactHashToBits(position: number, seq: number): boolean {
    const old = this.#data;
    if (old === null) return false;
    let maxPos = position;
    for (let slot = 0; slot < old.length; slot += 2) {
      const key = old[slot] ?? EMPTY;
      if (key < 0) continue;
      if (key >= UNIFORM_MAX_POS || (old[slot + 1] ?? 0) !== seq) return false;
      if (key > maxPos) maxPos = key;
    }
    const words = wordsForPosition(maxPos);
    const nextBytes = bitArrayBytes(words);
    if (nextBytes > arrayBytes(slotsFor(this.#size + 1))) return false;
    if (!this.#charge.allocate(nextBytes)) throw new MemtableMemoryError(nextBytes);
    this.#bytes += nextBytes;
    const bits = new Uint32Array(words);
    for (let slot = 0; slot < old.length; slot += 2) {
      const key = old[slot] ?? EMPTY;
      if (key >= 0) bits[key >>> 5] = (bits[key >>> 5] ?? 0) | (1 << (key & 31));
    }
    bits[position >>> 5] = (bits[position >>> 5] ?? 0) | (1 << (position & 31));
    const freed = arrayBytes(old.length / 2);
    this.#bytes -= freed;
    this.#charge.free(freed);
    this.#data = null;
    this.#bits = bits;
    this.#uniformSeq = seq;
    this.#size++;
    this.#gone = 0;
    this.#maxPos = maxPos;
    if (seq >= PENDING_BASE) {
      this.#pendingCount = this.#size;
      this.#maxCommittedSeq = -1;
      this.#minCommittedSeq = Infinity;
    } else {
      this.#pendingCount = 0;
      this.#maxCommittedSeq = seq;
      this.#minCommittedSeq = seq;
    }
    residentChanged();
    return true;
  }

  #promoteBitsToHash(targetCount: number): void {
    const bits = this.#bits;
    if (bits === null) return;
    const slots = slotsFor(targetCount);
    const bytes = arrayBytes(slots);
    if (!this.#charge.allocate(bytes)) throw new MemtableMemoryError(bytes);
    this.#bytes += bytes;
    const data = new Float64Array(slots * 2).fill(EMPTY);
    this.#shift = 32 - Math.log2(slots);
    const seq = this.#uniformSeq;
    let maxPos = -1;
    for (let w = 0; w < bits.length; w++) {
      let v = bits[w] ?? 0;
      if (v === 0) continue;
      const base = w << 5;
      while (v !== 0) {
        const lsb = v & -v;
        const pos = base + (31 - Math.clz32(lsb));
        this.#place(data, pos, seq);
        if (pos > maxPos) maxPos = pos;
        v ^= lsb;
      }
    }
    this.#maxPos = maxPos;
    const freed = bitArrayBytes(bits.length);
    this.#bytes -= freed;
    this.#charge.free(freed);
    this.#bits = null;
    this.#data = data;
    this.#gone = 0;
    residentChanged();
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
      let maxPos = -1;
      let maxCommitted = -1;
      let minCommitted = Infinity;
      for (let slot = 0; slot < old.length; slot += 2) {
        const key = old[slot] ?? EMPTY;
        if (key >= 0) {
          const seq = old[slot + 1] ?? 0;
          this.#place(data, key, seq);
          if (key > maxPos) maxPos = key;
          if (seq < PENDING_BASE) {
            if (seq > maxCommitted) maxCommitted = seq;
            if (seq < minCommitted) minCommitted = seq;
          }
        }
      }
      this.#maxPos = maxPos;
      this.#maxCommittedSeq = maxCommitted;
      this.#minCommittedSeq = minCommitted;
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
