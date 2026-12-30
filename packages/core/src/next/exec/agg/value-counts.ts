/**
 * The different values of one group and how often each occurs, for MODE: a hash table in place of
 * a sort of every row. Used again for each group. A value it cannot hold (no room, or a type whose
 * equality has no cheap hash) ends it, and `drain` gives what it holds to the external sort.
 */
import type { PhysicalType } from "../../types.js";
import type { ByteCharge } from "../../vector/varlen.js";
import { BATCH_ROWS, type FlatVector, type Vector } from "../../vector/vector.js";
import { ColumnStore } from "../column-store.js";
import { compareRows, keysEqual, type SortColumn } from "../sort-keys.js";
import { hashOf } from "./group-sort.js";

const FIRST = 64;
const MOST = 1 << 17;
const CHUNK = 1024;
/** The most bytes of one group: its values, counts, hashes and places. */
const BYTES = 8 * 1024 * 1024;
/** Kept from one group to the next; a larger table is freed. */
const KEPT = 1024;

export class ValueCounts {
  readonly #types: readonly PhysicalType[];
  readonly #keys: readonly SortColumn[];
  readonly #charge: ByteCharge;
  #held = 0;
  #store: ColumnStore | null = null;
  /** The most values these three have room for; a table has twice as many places. */
  #room = 0;
  #counts = new Int32Array(0);
  #hashes = new Int32Array(0);
  /** A value's number plus one. */
  #places = new Int32Array(0);
  #size = 0;
  /** Values of the batch at hand that the store does not hold yet: their rows. */
  readonly #fresh: Uint16Array;
  /** The values the store held before the batch at hand. */
  #before = 0;
  /** How many rows the last `add` dealt with. */
  taken = 0;
  /** `fresh` is room for one batch of row numbers; `charge` refuses what a group must not take. */
  constructor(type: PhysicalType, key: SortColumn, charge: ByteCharge, fresh: Uint16Array) {
    this.#fresh = fresh;
    this.#types = [type];
    this.#keys = [key];
    this.#charge = {
      allocate: (bytes) => {
        if (this.#held + bytes > BYTES || !charge.allocate(bytes)) return false;
        this.#held += bytes;
        return true;
      },
      free: (bytes) => {
        charge.free(bytes);
        this.#held -= bytes;
      },
    };
  }
  static bytes(room: number): number {
    return 16 * room;
  }
  #grow(): boolean {
    const room = this.#room === 0 ? FIRST : 2 * this.#room;
    if (room > MOST || !this.#charge.allocate(ValueCounts.bytes(room))) return false;
    const counts = new Int32Array(room),
      hashes = new Int32Array(room),
      places = new Int32Array(2 * room);
    counts.set(this.#counts);
    hashes.set(this.#hashes);
    for (let i = 0; i < this.#size; i++) {
      let place = (hashes[i] ?? 0) & (2 * room - 1);
      while (places[place] !== 0) place = (place + 1) & (2 * room - 1);
      places[place] = i + 1;
    }
    this.#charge.free(ValueCounts.bytes(this.#room));
    this.#room = room;
    this.#counts = counts;
    this.#hashes = hashes;
    this.#places = places;
    return true;
  }
  /**
   * Counts rows `ids[0 … count)`. False ends the counting: `taken` rows are counted, and `drain`
   * must follow while the batch is still there.
   */
  add(vector: Vector, ids: Uint16Array, count: number): boolean {
    const store = (this.#store ??= new ColumnStore(this.#types, this.#charge, {
      chunkRows: CHUNK,
      targetBytes: Infinity,
      varlenBytes: 4096,
    }));
    const columns = [vector],
      fresh = this.#fresh,
      before = (this.#before = store.rows);
    let k = 0;
    for (; k < count; k++) {
      const row = ids[k] ?? 0,
        hash = hashOf(vector, row);
      if (hash < 0 || (this.#size === this.#room && !this.#grow())) break;
      const places = this.#places,
        mask = places.length - 1;
      let place = hash & mask,
        at = places[place] ?? 0;
      for (; at !== 0; at = places[place] ?? 0) {
        const i = at - 1;
        if (
          this.#hashes[i] === hash &&
          (i < before
            ? keysEqual(this.#types, this.#keys, this.#chunk(store, i), i % CHUNK, columns, row)
            : keysEqual(this.#types, this.#keys, columns, fresh[i - before] ?? 0, columns, row))
        )
          break;
        place = (place + 1) & mask;
      }
      if (at === 0) {
        fresh[this.#size - before] = row;
        this.#hashes[this.#size] = hash;
        this.#counts[this.#size] = 1;
        places[place] = ++this.#size;
      } else this.#counts[at - 1] = (this.#counts[at - 1] ?? 0) + 1;
    }
    this.taken = k;
    const added = this.#size - before;
    return (added === 0 || store.append(columns, fresh, 0, added) === added) && k === count;
  }
  #chunk(store: ColumnStore, i: number): FlatVector[] {
    return [store.chunk(0, Math.floor(i / CHUNK))];
  }
  /** Gives every value as often as it occurs; `vector` is the one the last `add` read. */
  async drain(
    vector: Vector,
    push: (vector: Vector, ids: Uint16Array, count: number) => Promise<void>,
  ): Promise<void> {
    const store = this.#store,
      ids = new Uint16Array(BATCH_ROWS);
    if (store === null) return;
    for (let i = 0; i < this.#size;) {
      const held = i < store.rows,
        from = held ? store.chunk(0, Math.floor(i / CHUNK)) : vector,
        end = held ? Math.min(store.rows, i - (i % CHUNK) + CHUNK) : this.#size;
      let filled = 0;
      for (; i < end && filled < BATCH_ROWS;) {
        const row = held ? i % CHUNK : (this.#fresh[i - this.#before] ?? 0),
          left = this.#counts[i] ?? 0,
          n = Math.min(left, BATCH_ROWS - filled);
        ids.fill(row, filled, filled + n);
        filled += n;
        this.#counts[i] = left - n;
        if (n === left) i++;
      }
      await push(from, ids, filled);
    }
    this.reset();
  }
  /**
   * The most frequent value, the first in order of those as frequent. `pause` runs now and then
   * while there are many.
   */
  async most(pause: () => Promise<void>): Promise<{ vector: Vector; row: number } | null> {
    const store = this.#store;
    if (store === null || this.#size === 0) return null;
    let best = 0;
    for (let i = 1; i < this.#size; i++) {
      if (i % CHUNK === 0) await pause();
      const more = (this.#counts[i] ?? 0) - (this.#counts[best] ?? 0);
      if (
        more > 0 ||
        (more === 0 &&
          compareRows(
            this.#types,
            this.#keys,
            this.#chunk(store, i),
            i % CHUNK,
            this.#chunk(store, best),
            best % CHUNK,
          ) < 0)
      )
        best = i;
    }
    return { vector: store.chunk(0, Math.floor(best / CHUNK)), row: best % CHUNK };
  }
  /** Makes ready for the next group. */
  reset(): void {
    if (this.#room > KEPT) this.close();
    else {
      this.#store?.reset();
      this.#places.fill(0);
    }
    this.#size = 0;
  }
  close(): void {
    this.#store?.close();
    this.#store = null;
    this.#charge.free(ValueCounts.bytes(this.#room));
    this.#room = 0;
    this.#counts = this.#hashes = this.#places = new Int32Array(0);
  }
}
