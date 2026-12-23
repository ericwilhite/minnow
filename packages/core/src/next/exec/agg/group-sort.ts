/**
 * The sort of one group's rows for an aggregate with DISTINCT or ORDER BY, group after group. A
 * query may have a group for every few rows, and an external sort for each costs far more than its
 * rows: its pool, encoder and buffers are made for thousands. So a group is kept in one small
 * charged store and ordered there, and goes to the external sort only when it outgrows the store
 * or the store's memory is refused. With DISTINCT a repeated value is not kept at all, so a long
 * group of few values stays small.
 */
import type { Grant } from "../../memory/governor.js";
import type { PhysicalType } from "../../types.js";
import type { ByteCharge } from "../../vector/varlen.js";
import {
  scaleAt,
  smallCoefficient,
  specialAt,
  type Batch,
  type Vector,
} from "../../vector/vector.js";
import { ColumnStore } from "../column-store.js";
import { POW10 } from "../kernels/numeric.js";
import { slotOf } from "../kernels/vectors.js";
import type { Operator, PushResult } from "../pipeline.js";
import { compareRows, keysEqual, needsOperands, type SortColumn } from "../sort-keys.js";
import { SortOperator, type SortContext } from "../sort.js";

/** The rows one group may keep, and the bytes both stores may take. */
const ROWS = 1024;
const BYTES = 256 * 1024;
const SLOTS = 2 * ROWS;

export interface GroupSortSpec {
  readonly types: readonly PhysicalType[];
  /** The order of the output. Rows equal by it stay in input order. */
  readonly keys: readonly SortColumn[];
  /** With DISTINCT, the columns that make a row a repeat: of equal rows only the first is needed. */
  readonly distinct: readonly SortColumn[] | null;
}

export interface GroupSortHost {
  readonly pool: { allocate(bytes: number, keep?: number): boolean; free(bytes: number): void };
  sortContext(grant: Grant): SortContext;
  resetSort(grant: Grant): void;
  /** Bytes one group's external sort wrote. */
  spilled(bytes: number): void;
}

export class GroupSort {
  readonly #spec: GroupSortSpec;
  readonly #host: GroupSortHost;
  readonly #grant: Grant;
  readonly #consume: (batch: Batch) => Promise<void>;
  readonly #small: boolean;
  readonly #charge: ByteCharge;
  #held = 0;
  #rows: ColumnStore | null = null;
  #ordered: ColumnStore | null = null;
  /** For DISTINCT: kept rows by hash, plus one. */
  #slots: Int32Array | null = null;
  #sort: SortOperator | null = null;
  #pending: Promise<void> | null = null;
  /** `consume` takes the group's rows in order, dense, and may keep nothing of a batch. */
  constructor(
    spec: GroupSortSpec,
    host: GroupSortHost,
    grant: Grant,
    consume: (batch: Batch) => Promise<void>,
  ) {
    this.#spec = spec;
    this.#host = host;
    this.#grant = grant;
    this.#consume = consume;
    this.#small = !needsOperands(spec.types, spec.keys);
    this.#charge = {
      // Never the pool's own room, which the steps that must succeed count on.
      allocate: (bytes) => {
        if (this.#held + bytes > BYTES || !host.pool.allocate(bytes, Infinity)) return false;
        this.#held += bytes;
        return true;
      },
      free: (bytes) => {
        host.pool.free(bytes);
        this.#held -= bytes;
      },
    };
  }
  /** Takes selected rows of a batch; the batch is free again when the result settles. */
  push(batch: Batch, ids: Uint16Array, count: number): Promise<void> | undefined {
    const kept = this.#sort === null && this.#small ? this.#keep(batch.columns, ids, count) : 0;
    if (kept === count) return undefined;
    const rest: Batch = {
      ...batch,
      selection: { rows: ids.subarray(kept, count), count: count - kept },
    };
    if (this.#sort !== null) return this.#into(this.#sort, rest);
    return this.#outgrown().then((sort) => this.#into(sort, rest));
  }
  #into(sort: SortOperator, batch: Batch): Promise<void> | undefined {
    return sort.push(batch) === "blocked" ? sort.ready() : undefined;
  }
  /** Keeps rows while they fit; returns how many were dealt with. */
  #keep(columns: readonly Vector[], ids: Uint16Array, count: number): number {
    const { types, distinct } = this.#spec;
    const store = (this.#rows ??= this.#store());
    if (distinct === null) {
      const n = Math.min(count, ROWS - store.rows);
      return n > 0 ? store.append(columns, ids, 0, n) : 0;
    }
    const [key] = distinct,
      vector = columns[key?.column ?? 0];
    if (vector === undefined) throw new Error("Missing DISTINCT column");
    if (this.#slots === null) {
      if (!this.#charge.allocate(4 * SLOTS)) return 0;
      this.#slots = new Int32Array(SLOTS);
    }
    const slots = this.#slots;
    for (let k = 0; k < count; k++) {
      const row = ids[k] ?? 0,
        hash = hashOf(vector, row);
      let slot = hash & (SLOTS - 1),
        repeated = false;
      for (let at = hash < 0 ? 0 : (slots[slot] ?? 0); at !== 0; at = slots[slot] ?? 0) {
        if (keysEqual(types, distinct, store.vectors(), at - 1, columns, row)) {
          repeated = true;
          break;
        }
        slot = (slot + 1) & (SLOTS - 1);
      }
      if (repeated) continue;
      if (store.rows === ROWS || store.append(columns, ids, k, 1) !== 1) return k;
      if (hash >= 0) slots[slot] = store.rows;
    }
    return count;
  }
  #store(): ColumnStore {
    return new ColumnStore(this.#spec.types, this.#charge, { chunkRows: ROWS, varlenBytes: 4096 });
  }
  /** Hands the kept rows to an external sort, which takes the group's later rows as well. */
  async #outgrown(): Promise<SortOperator> {
    const sink: Operator = {
      push: (batch): PushResult => {
        this.#pending = this.#consume(batch);
        return "blocked";
      },
      ready: () => this.#pending ?? Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    const { types, keys } = this.#spec;
    const sort = (this.#sort = new SortOperator(
      { types, keys, limit: null, offset: 0, withTies: false },
      this.#host.sortContext(this.#grant),
      sink,
    ));
    const kept = this.#rows;
    if (kept !== null && kept.rows > 0)
      await this.#into(sort, { length: kept.rows, columns: kept.vectors(), selection: null });
    this.#release();
    return sort;
  }
  #release(): void {
    this.#rows?.close();
    this.#ordered?.close();
    this.#rows = null;
    this.#ordered = null;
    if (this.#slots !== null) this.#charge.free(4 * SLOTS);
    this.#slots = null;
  }
  /** Gives `consume` the group's rows in order. */
  async finish(): Promise<void> {
    if (this.#sort === null) {
      const batch = this.#inOrder();
      if (batch !== null) {
        if (batch.length > 0) await this.#consume(batch);
        return;
      }
    }
    const sort = this.#sort ?? (await this.#outgrown());
    await sort.finish();
    await sort.closed;
    this.#host.resetSort(this.#grant);
  }
  /** The kept rows, sorted; null when there is no room to sort them. */
  #inOrder(): Batch | null {
    const store = this.#rows;
    if (store === null || store.rows === 0) return { length: 0, columns: [], selection: null };
    const { types, keys } = this.#spec,
      vectors = store.vectors(),
      length = store.rows;
    const compare = (a: number, b: number): number =>
      compareRows(types, keys, vectors, a, vectors, b) || a - b;
    const order = Uint16Array.from({ length }, (_, k) => k);
    let sorted = true;
    for (let k = 1; k < length && sorted; k++) sorted = compare(k - 1, k) < 0;
    if (sorted) return { length, columns: vectors, selection: null };
    order.sort(compare);
    const ordered = (this.#ordered ??= this.#store());
    ordered.reset();
    const every = types.map((_, column) => column);
    if (ordered.appendFrom(store, every, order, 0, length) !== length) return null;
    return { length, columns: ordered.vectors(), selection: null };
  }
  /** Makes ready for the next group. */
  restart(): void {
    this.#host.spilled(this.#sort?.profile.spilledBytes ?? 0);
    this.#sort = null;
    this.#pending = null;
    this.#rows?.reset();
    this.#slots?.fill(0);
  }
  abort(reason: unknown): void {
    this.#sort?.abort(reason);
  }
  /** Waits for what still runs, then frees everything. */
  async close(): Promise<void> {
    const settled = await Promise.allSettled([this.#pending, this.#sort?.closed]);
    this.#host.spilled(this.#sort?.profile.spilledBytes ?? 0);
    this.#release();
    const failed = settled.find((s): s is PromiseRejectedResult => s.status === "rejected");
    if (failed) throw failed.reason;
  }
}

/**
 * A hash by which values that `keysEqual` calls equal agree, or −1 where that is not cheap to
 * tell: such a row is kept, and its repeats are found when the rows are in order.
 */
export function hashOf(vector: Vector, row: number): number {
  const [flat, slot] = slotOf(vector, row);
  if (flat.validity !== null && ((flat.validity[slot >>> 5] ?? 0) & (1 << (slot & 31))) === 0)
    return 1;
  const { data } = flat;
  switch (data.layout) {
    case "bool":
    case "i32":
      return mix(data.values[slot] ?? 0);
    case "f32":
    case "f64":
      // NaN equals NaN.
      return Number.isNaN(data.values[slot]) ? 2 : ofNumber(data.values[slot] ?? 0);
    case "int64":
      return data.values.repr === "safe"
        ? ofNumber(data.values.values[slot] ?? 0)
        : ofNumber(Number(BigInt.asIntN(64, data.values.values[slot] ?? 0n)));
    case "varlen": {
      const start = data.offsets[slot] ?? 0,
        end = data.offsets[slot + 1] ?? 0;
      let hash = end - start;
      // A long value's ends tell it from most others.
      for (let at = start; at < end; at++) {
        hash = Math.imul(hash ^ (data.bytes[at] ?? 0), 0x01000193);
        if (at === start + 31 && end - at > 32) at = end - 33;
      }
      return mix(hash);
    }
    case "decimal":
      // Equal values may have different scales, and one quotient of exact numbers is one number.
      return specialAt(data, slot) === 0
        ? ofNumber(smallCoefficient(data, slot) / (POW10[scaleAt(data, slot)] ?? NaN))
        : mix(specialAt(data, slot));
    case "fixed16": {
      let hash = 0;
      for (let at = 16 * slot; at < 16 * slot + 16; at++)
        hash = Math.imul(hash ^ (data.bytes[at] ?? 0), 0x01000193);
      return mix(hash);
    }
    case "interval":
      return -1;
  }
}
const words = new Int32Array(2),
  number = new Float64Array(words.buffer);
function ofNumber(value: number): number {
  // −0 and 0 are equal. NaN here is a value the caller could not make a number of.
  number[0] = value + 0;
  return value === value ? mix((words[0] ?? 0) ^ (words[1] ?? 0)) : -1;
}
function mix(hash: number): number {
  hash = Math.imul(hash ^ (hash >>> 16), 0x45d9f3b);
  return (hash ^ (hash >>> 15)) >>> 1;
}
