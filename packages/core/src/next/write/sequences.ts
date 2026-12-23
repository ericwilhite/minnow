/**
 * Sequences (access/write-path.ts `SequenceAccess`, ruling R4): values handed out from in-memory
 * blocks, each block reserved by a standalone sequence frame (a one-effect transaction) appended
 * to the log outside any open transaction. Calls stay synchronous when the bounded log queue
 * fits and otherwise wait for its drain before making values visible. They never wait for memory:
 * the statement that asks may hold all of it.
 *
 * - **State.** Per sequence: `next` (the next value to hand out) and `reservedThrough` (values
 *   strictly before it, in the sequence's direction, are covered by logged reservations). Replay
 *   sets both to the logged `reservedThrough`, so a crash skips the unused rest of a block.
 * - **Block size.** 1 for a fresh sequence; doubled (up to 1,024) when a block is used up within
 *   `ADAPT_MS` of its reservation; back to 1 after `ADAPT_MS` without a reservation.
 * - **Bounds.** A non-cycling sequence past its bound throws `SequenceExhaustedError` before
 *   consuming anything; a cycling one wraps to its start of range (PostgreSQL: min for ascending,
 *   max for descending).
 */
import { ownedSignal } from "../signals.js";
import type { ByteBudget } from "../storage/extents.js";
import { SnapshotBudgetError } from "../format/snapshot.js";
import type { MaybePromise } from "../access/key-index.js";
import { SequenceExhaustedError, type SequenceAccess } from "../access/write-path.js";
import type { SequenceDef } from "../access/catalog.js";
import { MAX_SAFE } from "../vector/int64.js";
import type { Int64Values } from "../vector/vector.js";
import { need } from "./bytes.js";

export const MAX_BLOCK = 1024;
export const ADAPT_MS = 1000;
const RETRY_TX_RESET = -1;

interface SequenceState {
  def: SequenceDef;
  next: bigint;
  reservedThrough: bigint;
  /** LSN of the frame that reserved the current block (0: none in this process). */
  blockLsn: number;
  blockSize: number;
  reservedAtMs: number;
}

export interface SequenceHost {
  /** The definition visible to callers now (committed catalog, else the open transaction's). */
  definition(sequenceId: number): SequenceDef | undefined;
  /** Appends a standalone reservation frame; waits under queue pressure before returning its LSN. */
  logReservation(sequenceId: number, reservedThrough: bigint): MaybePromise<number>;
  check(): void;
  now(): number;
}

export interface TxSequenceOverlay {
  next: bigint;
  emit: boolean;
}

export class Sequences implements SequenceAccess {
  readonly #states = new Map<number, SequenceState>();
  /** Transaction-local sequence state (TRUNCATE … RESTART IDENTITY and uncommitted new sequences), visible only to `#txOwner`. */
  readonly #txResets = new Map<number, TxSequenceOverlay>();
  #txOwner: object | null = null;
  /** True once commit encoding starts reading `#txResets`, preventing concurrent mutation until commit installs them. */
  #txResetsLocked = false;
  /** Resolved once `#txResets` empties (commit, rollback, or savepoint rollback past the reset). */
  #txWait: { readonly promise: Promise<void>; readonly resolve: () => void } | null = null;
  #pending: Promise<number> | null = null;

  /** Serializes only the pressure lane; fitting calls keep their synchronous result. */
  #run(action: () => MaybePromise<number>): MaybePromise<number> {
    const result =
      this.#pending === null
        ? (this.host.check(), action())
        : this.#pending
            .catch(() => undefined)
            .then(() => {
              this.host.check();
              return action();
            });
    if (!(result instanceof Promise)) return result;
    this.#pending = result;
    void result
      .finally(() => {
        if (this.#pending === result) this.#pending = null;
      })
      .catch(() => undefined);
    return result;
  }

  async settled(): Promise<void> {
    await this.#pending?.catch(() => undefined);
  }

  /** Logged reservations per sequence (lsn, value), for root checkpoints at a global LSN. */
  readonly #history = new Map<number, Array<{ lsn: number; through: bigint }>>();

  constructor(readonly host: SequenceHost) {}

  /** A reserved-through value restored from a root or replayed from a frame. */
  restore(sequenceId: number, reservedThrough: bigint, lsn: number): void {
    const state = this.#states.get(sequenceId);
    if (state !== undefined) {
      state.next = reservedThrough;
      state.reservedThrough = reservedThrough;
    } else this.#pendingRestore.set(sequenceId, reservedThrough);
    this.#remember(sequenceId, lsn, reservedThrough);
  }

  readonly #pendingRestore = new Map<number, bigint>();

  #remember(sequenceId: number, lsn: number, through: bigint): void {
    let list = this.#history.get(sequenceId);
    if (list === undefined) {
      list = [];
      this.#history.set(sequenceId, list);
    }
    list.push({ lsn, through });
  }

  /** Reserved-through values as of `lsn` (for a root whose globalLsn is `lsn`), and prunes. */
  checkpoint(lsn: number): Array<{ sequenceId: number; reservedThrough: bigint }> {
    const out: Array<{ sequenceId: number; reservedThrough: bigint }> = [];
    for (const [sequenceId, list] of this.#history) {
      let last: { lsn: number; through: bigint } | undefined;
      let keepFrom = 0;
      for (let k = 0; k < list.length; k++) {
        const entry = list[k] as { lsn: number; through: bigint };
        if (entry.lsn <= lsn) {
          last = entry;
          keepFrom = k;
        }
      }
      if (last !== undefined) out.push({ sequenceId, reservedThrough: last.through });
      if (keepFrom > 0) list.splice(0, keepFrom);
    }
    return out;
  }

  /** Readonly current horizon capture, synchronously with an export pin BEFORE any await.
   * Sequences are nontransactional: a value can already be emitted beyond a strict row pin's
   * durable LSN. Unlike checkpoint(lsn), capture never filters or prunes reservation history.
   * The latest reservation/restoration covers every emitted value; unused credit may skip. */
  capture(
    definitions: readonly SequenceDef[],
    budget: ByteBudget,
  ): {
    readonly value: ReadonlyArray<{ sequenceId: number; reservedThrough: bigint }>;
    release(): void;
  } {
    const charge = 512 + definitions.length * 128;
    if (!budget.allocate(charge)) throw new SnapshotBudgetError(charge);
    try {
      const value = Object.freeze(
        definitions.map((def) =>
          Object.freeze({
            sequenceId: def.id,
            reservedThrough: this.#history.get(def.id)?.at(-1)?.through ?? def.start,
          }),
        ),
      );
      let released = false;
      return {
        value,
        release() {
          if (released) return;
          released = true;
          budget.free(charge);
        },
      };
    } catch (error) {
      budget.free(charge);
      throw error;
    }
  }

  /** Forgets a dropped sequence. */
  drop(sequenceId: number): void {
    this.#states.delete(sequenceId);
    this.#history.delete(sequenceId);
    this.#pendingRestore.delete(sequenceId);
    this.#txResets.delete(sequenceId);
    this.#notifyTxResetSettled();
  }

  #mustWaitForTxReset(owner: object | null, sequenceId: number): boolean {
    return this.#txResets.has(sequenceId) && (owner !== this.#txOwner || this.#txResetsLocked);
  }

  waitsForTransaction(sequenceId: number): boolean {
    return this.#mustWaitForTxReset(null, sequenceId);
  }

  #waitForTxReset(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) {
      const reason: unknown = signal.reason;
      return Promise.reject(
        reason instanceof Error ? reason : new Error("Aborted", { cause: reason }),
      );
    }
    if (this.#txWait === null) {
      let resolve!: () => void;
      const promise = new Promise<void>((r) => {
        resolve = r;
      });
      this.#txWait = { promise, resolve };
    }
    const wait = this.#txWait.promise;
    if (signal === undefined) return wait;
    return new Promise<void>((resolve, reject) => {
      const owned = ownedSignal(signal);
      const onAbort = () => {
        const reason: unknown = signal.reason;
        reject(reason instanceof Error ? reason : new Error("Aborted", { cause: reason }));
      };
      owned.addEventListener("abort", onAbort, { once: true });
      wait.then(() => {
        owned.removeEventListener("abort", onAbort);
        if (signal.aborted) onAbort();
        else resolve();
      }, reject);
    });
  }

  #notifyTxResetSettled(): void {
    const wait = this.#txWait;
    this.#txWait = null;
    wait?.resolve();
    if (this.#txResets.size > 0) return;
    this.#txOwner = null;
    this.#txResetsLocked = false;
  }

  /** Sequence handle bound to one open write transaction so only its owner sees `#txResets`. */
  forTransaction(owner: object): SequenceAccess {
    return {
      next: (sequenceId, count, out, offset, signal) =>
        this.nextFor(owner, sequenceId, count, out, offset, signal),
      set: (sequenceId, value, isCalled, signal) =>
        this.setFor(owner, sequenceId, value, isCalled, signal),
    };
  }

  /** Begins a transactional sequence overlay (TRUNCATE … RESTART IDENTITY or new sequence); returns prior overlay. */
  beginTxReset(
    owner: object,
    sequenceId: number,
    start: bigint,
    emit = true,
  ): TxSequenceOverlay | undefined {
    if (this.#txOwner !== null && this.#txOwner !== owner) {
      throw new Error("Concurrent transactional sequence reset from a second transaction");
    }
    this.#txOwner = owner;
    const prior = this.#txResets.get(sequenceId);
    const previous = prior === undefined ? undefined : { ...prior };
    this.#txResets.set(sequenceId, { next: start, emit });
    return previous;
  }

  /** Undoes a transactional sequence overlay (ROLLBACK / ROLLBACK TO SAVEPOINT / statement fail). */
  undoTxReset(sequenceId: number, previous: TxSequenceOverlay | undefined): void {
    if (previous === undefined) this.#txResets.delete(sequenceId);
    else this.#txResets.set(sequenceId, { ...previous });
    this.#notifyTxResetSettled();
  }

  /** Sequence effects to include atomically in the committing transaction's WAL frame. */
  txResetEffects(): ReadonlyArray<{
    readonly sequenceId: number;
    readonly reservedThrough: bigint;
  }> {
    if (this.#txResets.size === 0) return [];
    this.#txResetsLocked = true;
    const out: Array<{ readonly sequenceId: number; readonly reservedThrough: bigint }> = [];
    for (const [sequenceId, entry] of this.#txResets) {
      if (!entry.emit) continue;
      if (this.host.definition(sequenceId) === undefined) continue;
      out.push({ sequenceId, reservedThrough: entry.next });
    }
    return out;
  }

  /** Installs committed transactional sequence overlays at `lsn` and clears the overlay. */
  commitTxResets(lsn: number): void {
    if (this.#txResets.size === 0) {
      this.#notifyTxResetSettled();
      return;
    }
    const now = this.host.now();
    for (const [sequenceId, entry] of this.#txResets) {
      if (!entry.emit) continue;
      if (this.host.definition(sequenceId) === undefined) continue;
      const state = this.#state(sequenceId);
      state.next = entry.next;
      state.reservedThrough = entry.next;
      state.blockLsn = lsn;
      state.blockSize = 1;
      state.reservedAtMs = now;
      this.#remember(sequenceId, lsn, entry.next);
    }
    this.#txResets.clear();
    this.#notifyTxResetSettled();
  }

  /** Clears any active transactional overlay on rollback or failed commit. */
  clearTxResets(): void {
    this.#txResets.clear();
    this.#notifyTxResetSettled();
  }

  #state(sequenceId: number): SequenceState {
    const def = this.host.definition(sequenceId);
    if (def === undefined) throw new RangeError(`Sequence ${String(sequenceId)} does not exist`);
    let state = this.#states.get(sequenceId);
    if (state === undefined) {
      const restored = this.#pendingRestore.get(sequenceId);
      this.#pendingRestore.delete(sequenceId);
      const start = restored ?? def.start;
      state = {
        def,
        next: start,
        reservedThrough: start,
        blockLsn: 0,
        blockSize: 1,
        reservedAtMs: 0,
      };
      this.#states.set(sequenceId, state);
    }
    state.def = def;
    return state;
  }

  /** The `count` values starting from `start`, wrapping for a cycling sequence; null if exhausted. */
  #planFrom(def: SequenceDef, start: bigint, count: number): bigint[] | null {
    const { increment, min, max, cycle } = def;
    const values: bigint[] = [];
    let value = start;
    for (let k = 0; k < count; k++) {
      if (value > max || value < min) {
        if (!cycle) return null;
        value = increment > 0n ? min : max;
      }
      values.push(value);
      value += increment;
    }
    return values;
  }

  /** The `count` values after `next`, wrapping for a cycling sequence; null if exhausted. */
  #plan(state: SequenceState, count: number): bigint[] | null {
    return this.#planFrom(state.def, state.next, count);
  }

  next(
    sequenceId: number,
    count: number,
    out: Int64Values,
    offset: number,
    signal?: AbortSignal,
  ): MaybePromise<number> {
    return this.nextFor(null, sequenceId, count, out, offset, signal);
  }

  nextFor(
    owner: object | null,
    sequenceId: number,
    count: number,
    out: Int64Values,
    offset: number,
    signal?: AbortSignal,
  ): MaybePromise<number> {
    if (this.#mustWaitForTxReset(owner, sequenceId)) {
      return this.#waitForTxReset(signal).then(() => {
        this.host.check();
        return this.nextFor(owner, sequenceId, count, out, offset, signal);
      });
    }
    if (
      owner !== null &&
      owner === this.#txOwner &&
      !this.#txResetsLocked &&
      this.#txResets.has(sequenceId)
    ) {
      this.host.check();
      return this.#nextFromOverlay(sequenceId, count, out, offset);
    }
    const res = this.#run(() => {
      if (this.#txResets.has(sequenceId)) return RETRY_TX_RESET;
      return this.#next(sequenceId, count, out, offset);
    });
    if (res instanceof Promise) {
      return res.then((lsn) =>
        lsn === RETRY_TX_RESET ? this.nextFor(owner, sequenceId, count, out, offset, signal) : lsn,
      );
    }
    return res === RETRY_TX_RESET
      ? this.nextFor(owner, sequenceId, count, out, offset, signal)
      : res;
  }

  #nextFromOverlay(sequenceId: number, count: number, out: Int64Values, offset: number): number {
    const entry = this.#txResets.get(sequenceId);
    if (entry === undefined) throw new RangeError(`Missing tx overlay for ${String(sequenceId)}`);
    const def = this.host.definition(sequenceId);
    if (def === undefined) throw new RangeError(`Sequence ${String(sequenceId)} does not exist`);
    const values = this.#planFrom(def, entry.next, count);
    if (values === null) throw new SequenceExhaustedError(sequenceId);
    if (out.repr === "safe")
      for (const value of values)
        if (value > BigInt(MAX_SAFE) || value < -BigInt(MAX_SAFE))
          throw new RangeError("A sequence value is outside the f64-safe range; widen to int64");
    for (let k = 0; k < values.length; k++) {
      const value = need(values[k]);
      if (out.repr === "safe") out.values[offset + k] = Number(value);
      else out.values[offset + k] = value;
    }
    if (values.length > 0) {
      entry.next = need(values[values.length - 1]) + def.increment;
      entry.emit = true;
    }
    return 0;
  }

  #next(sequenceId: number, count: number, out: Int64Values, offset: number): MaybePromise<number> {
    const state = this.#state(sequenceId);
    const values = this.#plan(state, count);
    if (values === null) throw new SequenceExhaustedError(sequenceId);
    if (out.repr === "safe")
      for (const value of values)
        if (value > BigInt(MAX_SAFE) || value < -BigInt(MAX_SAFE))
          throw new RangeError("A sequence value is outside the f64-safe range; widen to int64");
    const increment = state.def.increment;
    const ascending = increment > 0n;
    const consume = (from: number, initialLsn: number): MaybePromise<number> => {
      let lsn = initialLsn;
      for (let k = from; k < values.length; k++) {
        const value = need(values[k]);
        if (value !== state.next) state.reservedThrough = value;
        const covered = ascending ? value < state.reservedThrough : value > state.reservedThrough;
        if (!covered) {
          const reserved = this.#reserve(state, value);
          if (reserved instanceof Promise)
            return reserved.then((logged) => {
              if (out.repr === "safe") out.values[offset + k] = Number(value);
              else out.values[offset + k] = value;
              state.next = value + increment;
              return consume(k + 1, logged);
            });
          lsn = reserved;
        }
        if (out.repr === "safe") out.values[offset + k] = Number(value);
        else out.values[offset + k] = value;
        state.next = value + increment;
      }
      return lsn;
    };
    return consume(0, state.blockLsn);
  }

  #reserve(state: SequenceState, from: bigint): MaybePromise<number> {
    const now = this.host.now();
    if (state.reservedAtMs > 0 && now - state.reservedAtMs < ADAPT_MS)
      state.blockSize = Math.min(MAX_BLOCK, state.blockSize * 2);
    else if (now - state.reservedAtMs >= ADAPT_MS) state.blockSize = 1;
    const { increment, min, max } = state.def;
    let through = from + BigInt(state.blockSize) * increment;
    // Never reserve past the bound (the next value after it is exhaustion or a wrap).
    if (increment > 0n && through > max + increment) through = max + increment;
    if (increment < 0n && through < min + increment) through = min + increment;
    const record = (lsn: number): number => {
      state.reservedThrough = through;
      state.blockLsn = lsn;
      state.reservedAtMs = now;
      this.#remember(state.def.id, lsn, through);
      return lsn;
    };
    const lsn = this.host.logReservation(state.def.id, through);
    return lsn instanceof Promise ? lsn.then(record) : record(lsn);
  }

  set(
    sequenceId: number,
    value: bigint,
    isCalled: boolean,
    signal?: AbortSignal,
  ): MaybePromise<number> {
    return this.setFor(null, sequenceId, value, isCalled, signal);
  }

  setFor(
    owner: object | null,
    sequenceId: number,
    value: bigint,
    isCalled: boolean,
    signal?: AbortSignal,
  ): MaybePromise<number> {
    if (this.#mustWaitForTxReset(owner, sequenceId)) {
      return this.#waitForTxReset(signal).then(() => {
        this.host.check();
        return this.setFor(owner, sequenceId, value, isCalled, signal);
      });
    }
    if (
      owner !== null &&
      owner === this.#txOwner &&
      !this.#txResetsLocked &&
      this.#txResets.has(sequenceId)
    ) {
      this.host.check();
      return this.#setOverlay(sequenceId, value, isCalled);
    }
    const res = this.#run(() => {
      if (this.#txResets.has(sequenceId)) return RETRY_TX_RESET;
      return this.#set(sequenceId, value, isCalled);
    });
    if (res instanceof Promise) {
      return res.then((lsn) =>
        lsn === RETRY_TX_RESET ? this.setFor(owner, sequenceId, value, isCalled, signal) : lsn,
      );
    }
    return res === RETRY_TX_RESET ? this.setFor(owner, sequenceId, value, isCalled, signal) : res;
  }

  /** DSL explicit values only move a counter forward, serialized with next/set under pressure. */
  advance(sequenceId: number, atLeast: bigint, signal?: AbortSignal): MaybePromise<number> {
    return this.advanceFor(null, sequenceId, atLeast, signal);
  }

  advanceFor(
    owner: object | null,
    sequenceId: number,
    atLeast: bigint,
    signal?: AbortSignal,
  ): MaybePromise<number> {
    if (this.#mustWaitForTxReset(owner, sequenceId)) {
      return this.#waitForTxReset(signal).then(() => {
        this.host.check();
        return this.advanceFor(owner, sequenceId, atLeast, signal);
      });
    }
    if (
      owner !== null &&
      owner === this.#txOwner &&
      !this.#txResetsLocked &&
      this.#txResets.has(sequenceId)
    ) {
      this.host.check();
      const entry = this.#txResets.get(sequenceId);
      if (entry !== undefined && entry.next >= atLeast) return 0;
      return this.#setOverlay(sequenceId, atLeast - 1n, true);
    }
    const res = this.#run(() => {
      if (this.#txResets.has(sequenceId)) return RETRY_TX_RESET;
      const state = this.#state(sequenceId);
      if (state.next >= atLeast) return state.blockLsn;
      return this.#set(sequenceId, atLeast - 1n, true);
    });
    if (res instanceof Promise) {
      return res.then((lsn) =>
        lsn === RETRY_TX_RESET ? this.advanceFor(owner, sequenceId, atLeast, signal) : lsn,
      );
    }
    return res === RETRY_TX_RESET ? this.advanceFor(owner, sequenceId, atLeast, signal) : res;
  }

  #setOverlay(sequenceId: number, value: bigint, isCalled: boolean): number {
    const def = this.host.definition(sequenceId);
    if (def === undefined) throw new RangeError(`Sequence ${String(sequenceId)} does not exist`);
    const { increment, min, max } = def;
    if (value < min || value > max)
      throw new RangeError(`setval: ${value.toString()} is outside the sequence's bounds`);
    const next = isCalled ? value + increment : value;
    this.#txResets.set(sequenceId, { next, emit: true });
    return 0;
  }

  #set(sequenceId: number, value: bigint, isCalled: boolean): MaybePromise<number> {
    const state = this.#state(sequenceId);
    const { increment, min, max } = state.def;
    if (value < min || value > max)
      throw new RangeError(`setval: ${value.toString()} is outside the sequence's bounds`);
    const next = isCalled ? value + increment : value;
    const record = (lsn: number): number => {
      state.next = next;
      state.reservedThrough = next;
      state.blockLsn = lsn;
      state.blockSize = 1;
      state.reservedAtMs = this.host.now();
      this.#remember(sequenceId, lsn, next);
      return lsn;
    };
    const lsn = this.host.logReservation(state.def.id, next);
    return lsn instanceof Promise ? lsn.then(record) : record(lsn);
  }
}
