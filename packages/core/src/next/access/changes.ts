/** Native publication feed. Events are borrowed until the listener returns; never retain them.
 * A missed event is recovered with probe(): any gap requires global invalidation. The fixed
 * table frontier deliberately widens to unknown instead of allocating transaction-sized state.
 */
import type { ByteBudget } from "../storage/extents.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import type { KeyChangeRun } from "./key-changes.js";
import { KEY_FORWARDS_TABLE_ID } from "./key-forwards.js";

/**
 * The keys one statement changed, for live results that follow their rows while no forwards are
 * stored (`keyForwardRetentionMs: 0`). Its transaction holds it until the commit.
 */
export interface StatementRekeys {
  /** Null: more than the feed keeps, so live results start over. */
  runs: readonly KeyChangeRun[] | null;
  /** Held in the feed (`ChangeFeed.hold`). */
  bytes: number;
}
interface CommitRekeys {
  lsn: number;
  readonly runs: readonly KeyChangeRun[];
  readonly bytes: number;
}
/** Commits whose changed keys are kept, and the memory of all of them. */
export const REKEY_HISTORY_LIMIT = 64;
export const REKEY_BYTES = 1024 * 1024;

export interface CommittedChange {
  /** Previous publication in this feed, excluding sequence/log-fragment LSN gaps. */
  readonly previousLsn: number;
  readonly lsn: number;
  readonly tables: readonly number[];
  readonly tableCount: number;
  readonly catalog: boolean;
  /** Key forwards were written (key-changes.ts); also true when `unknown`. */
  readonly keyChanges: boolean;
  /** Rows were updated or deleted, not only inserted; also true when `unknown`. */
  readonly rewrites: boolean;
  readonly replacement: boolean;
  /** Globally dirty, never an empty set of effects. */
  readonly unknown: boolean;
}

// Includes two extra fixed frontiers/events and the single deferred dispatch task.
export const CHANGE_FEED_BYTES = 12288;
export const CHANGE_LISTENER_BYTES = 1024;
export const CHANGE_TABLE_LIMIT = 64;

interface ObserverCell {
  readonly epoch: number;
  readonly listener: (change: CommittedChange) => void;
}

const rawSetImmediate = typeof setImmediate === "function" ? setImmediate : null;
const rawClearImmediate = typeof clearImmediate === "function" ? clearImmediate : null;
const nativeSetImmediate: ((callback: () => void) => unknown) | null =
  rawSetImmediate !== null ? (callback) => rawSetImmediate(callback) : null;
const nativeClearImmediate: ((handle: unknown) => void) | null =
  rawClearImmediate !== null
    ? (handle) => {
        rawClearImmediate(handle as ReturnType<typeof setImmediate>);
      }
    : null;
let feedChannelSender: MessagePort | null = null;
const feedChannelQueue: Array<() => void> = [];

function scheduleFeedTask(callback: () => void): () => void {
  let cancelled = false;
  if (nativeSetImmediate !== null) {
    const handle = nativeSetImmediate(() => {
      if (!cancelled) callback();
    });
    return () => {
      cancelled = true;
      nativeClearImmediate?.(handle);
    };
  }
  if (typeof MessageChannel === "function") {
    if (feedChannelSender === null) {
      const { port1, port2 } = new MessageChannel();
      port1.onmessage = () => {
        feedChannelQueue.shift()?.();
      };
      feedChannelSender = port2;
    }
    feedChannelQueue.push(() => {
      if (!cancelled) callback();
    });
    feedChannelSender.postMessage(null);
    return () => {
      cancelled = true;
    };
  }
  const timer = setTimeout(() => {
    if (!cancelled) callback();
  }, 0);
  return () => {
    cancelled = true;
    clearTimeout(timer);
  };
}

/** Single-writer preparation and allocation-free publication. Not a persistent log. */
export class ChangeFeed {
  readonly #listeners = new Set<ObserverCell>();
  #observerEpoch = 0;
  readonly #tables: number[] = [];
  readonly #event = {
    lsn: 0,
    previousLsn: 0,
    tables: this.#tables,
    tableCount: 0,
    catalog: false,
    keyChanges: false,
    rewrites: false,
    replacement: false,
    unknown: false,
  };
  readonly #queuedTables: number[] = [];
  readonly #dispatchTables: number[] = [];
  readonly #queued = {
    lsn: 0,
    previousLsn: 0,
    tables: this.#queuedTables,
    tableCount: 0,
    catalog: false,
    keyChanges: false,
    rewrites: false,
    replacement: false,
    unknown: false,
  };
  readonly #dispatch = {
    lsn: 0,
    previousLsn: 0,
    tables: this.#dispatchTables,
    tableCount: 0,
    catalog: false,
    keyChanges: false,
    rewrites: false,
    replacement: false,
    unknown: false,
  };
  #queuedPublication = false;
  #dispatching = false;
  #cancelTask: (() => void) | null = null;
  readonly #deliver = () => {
    this.#cancelTask = null;
    if (this.#closed || !this.#queuedPublication) return;
    this.#copy(this.#queued, this.#dispatch);
    this.#queuedPublication = false;
    this.#dispatching = true;
    // New registrations cannot join this borrowed event, including replacement callbacks.
    const through = this.#observerEpoch;
    try {
      for (const cell of this.#listeners) {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a preceding observer can close the feed reentrantly.
        if (cell.epoch > through || this.#closed) break;
        try {
          cell.listener(this.#dispatch);
        } catch {
          /* Consumer-owned error. */
        }
      }
    } finally {
      this.#dispatching = false;
      // A reentrant close leaves this borrowed dispatch storage funded until callout returns.
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- consumer callout can close the feed.
      if (this.#closed) this.budget.free(CHANGE_FEED_BYTES);
      else this.#schedule();
    }
  };
  readonly #history: Array<CommitRekeys | null> = Array.from(
    { length: REKEY_HISTORY_LIMIT },
    () => null,
  );
  #historyCount = 0;
  #historyBytes = 0;
  #pending: CommitRekeys | null = null;
  /** `StatementRekeys.bytes` of open transactions. */
  #heldBytes = 0;
  #rekeyReset = false;
  #floor = 0;
  #prepared: unknown = null;
  #closed = false;
  static create(budget: ByteBudget, lsn: number): ChangeFeed {
    if (!budget.allocate(CHANGE_FEED_BYTES))
      throw new MemoryAdmissionError("live publication", CHANGE_FEED_BYTES, 0);
    return new ChangeFeed(budget, lsn);
  }
  private constructor(
    readonly budget: ByteBudget,
    lsn: number,
  ) {
    this.#event.lsn = lsn;
    this.#event.previousLsn = lsn;
    this.#floor = lsn;
    // Preallocate array capacity before publication, including its maximum backing storage.
    for (let i = 0; i < CHANGE_TABLE_LIMIT; i++) {
      this.#tables.push(0);
      this.#queuedTables.push(0);
      this.#dispatchTables.push(0);
    }
    this.#event.tableCount = 0;
  }
  /** Compare with the last consumed LSN. A mismatch without its event means globally dirty. */
  probe(): number {
    return this.#event.lsn;
  }
  /** True while a coalesced table-scoped dispatch is already scheduled or actively delivering.
   * Callers polling probe() can defer global invalidation until the queued task delivers. */
  hasPendingDispatch(): boolean {
    return !this.#closed && (this.#cancelTask !== null || this.#dispatching);
  }
  observe(listener: (change: CommittedChange) => void): () => void {
    if (this.#closed) throw new Error("Publication feed is closed");
    if (this.#observerEpoch === Number.MAX_SAFE_INTEGER)
      throw new RangeError("Live observer registration epoch exhausted");
    // Each registration owns an independent cell even when callbacks are identical.
    // Its existing reservation includes the epoch, Set membership and unsubscribe closure.
    if (!this.budget.allocate(CHANGE_LISTENER_BYTES))
      throw new MemoryAdmissionError("live observer", CHANGE_LISTENER_BYTES, 0);
    const cell: ObserverCell = { epoch: ++this.#observerEpoch, listener };
    this.#listeners.add(cell);
    return () => {
      if (this.#listeners.delete(cell)) this.budget.free(CHANGE_LISTENER_BYTES);
    };
  }
  /** Surviving undo only. Unknown future kinds conservatively widen, never disappear. */
  prepare(
    owner: unknown,
    undo: Iterable<{
      readonly kind: string;
      readonly tableId?: number;
      readonly rekeys?: StatementRekeys;
    }>,
  ): void {
    this.#dropPending();
    this.#rekeyReset = false;
    this.#prepared = owner;
    this.#event.tableCount = 0;
    this.#event.catalog = this.#event.replacement = this.#event.unknown = false;
    this.#event.keyChanges = this.#event.rewrites = false;
    const rekeys: StatementRekeys[] = [];
    for (const entry of undo) {
      if (entry.tableId === KEY_FORWARDS_TABLE_ID) {
        this.#event.keyChanges = true;
        continue;
      }
      if (entry.rekeys !== undefined) {
        if (entry.rekeys.runs === null) this.#rekeyReset = true;
        else rekeys.push(entry.rekeys);
        continue;
      }
      switch (entry.kind) {
        case "rows":
        case "deletes":
          if (entry.kind === "deletes") this.#event.rewrites = true;
          if (entry.tableId === undefined) this.#widen();
          else {
            let found = false;
            for (let i = 0; i < this.#event.tableCount; i++)
              if (this.#tables[i] === entry.tableId) found = true;
            if (!found) {
              if (this.#event.tableCount === CHANGE_TABLE_LIMIT) this.#widen();
              else this.#tables[this.#event.tableCount++] = entry.tableId;
            }
          }
          break;
        case "catalog":
          this.#event.catalog = true;
          // Names and primary-key definitions can change; old identity proofs cannot cross DDL.
          this.#rekeyReset = true;
          break;
        case "delta":
        case "staged":
        case "freeze":
        case "indexDelta":
          break;
        default:
          this.#widen();
          this.#rekeyReset = true;
      }
    }
    this.#prepareRekeys(rekeys);
  }
  #widen(): void {
    this.#event.unknown = this.#event.keyChanges = this.#event.rewrites = true;
  }
  /** Only field writes: no allocation, IO, observer callout or validation after publication. */
  install(owner: unknown, lsn: number): void {
    if (this.#prepared !== owner) {
      this.#event.tableCount = 0;
      this.#widen();
      this.#event.catalog = true;
      this.#rekeyReset = true;
    }
    if (this.#rekeyReset) {
      this.#floor = lsn;
      this.#dropPending();
      this.#dropHistory();
      this.#rekeyReset = false;
    } else {
      const pending = this.#pending;
      if (pending !== null) {
        pending.lsn = lsn;
        this.#history[this.#historyCount++] = pending;
        this.#historyBytes += pending.bytes;
        this.#pending = null;
      }
    }
    this.#event.previousLsn = this.#event.lsn;
    this.#event.lsn = lsn;
    this.#prepared = null;
  }
  get rekeyBytes(): number {
    return this.#historyBytes + this.#heldBytes + (this.#pending?.bytes ?? 0);
  }
  /** Takes `bytes` for changed keys of an open transaction, older commits' if it must. */
  hold(bytes: number): boolean {
    if (this.#closed) return false;
    if (this.rekeyBytes + bytes > REKEY_BYTES) this.#forgetHistory();
    if (this.rekeyBytes + bytes > REKEY_BYTES) return false;
    try {
      if (!this.budget.allocate(bytes)) return false;
    } catch {
      return false;
    }
    this.#heldBytes += bytes;
    return true;
  }
  release(bytes: number): void {
    if (this.#closed) return;
    this.#heldBytes -= bytes;
    this.budget.free(bytes);
  }
  /** What the listener cells hold (`observe`): each its subscriber's. */
  get listenerBytes(): number {
    return CHANGE_LISTENER_BYTES * this.#listeners.size;
  }
  /** The keys changed in commits after `after`, in order. Caller funds the returned array. */
  rekeysSince(
    after: number,
    through: number,
  ): { readonly reset: boolean; readonly rekeys: readonly KeyChangeRun[] } {
    if (after < this.#floor) return { reset: true, rekeys: [] };
    const rekeys: KeyChangeRun[] = [];
    for (let i = 0; i < this.#historyCount; i++) {
      const commit = this.#history[i];
      if (commit && commit.lsn > after && commit.lsn <= through) rekeys.push(...commit.runs);
    }
    return { reset: false, rekeys };
  }
  #dropPending(): void {
    if (this.#pending === null) return;
    this.budget.free(this.#pending.bytes);
    this.#pending = null;
  }
  #dropHistory(): void {
    for (let i = 0; i < this.#historyCount; i++) this.#history[i] = null;
    this.budget.free(this.#historyBytes);
    this.#historyBytes = this.#historyCount = 0;
  }
  /** Results older than the last commit start over. */
  #forgetHistory(): void {
    if (this.#historyCount === 0) return;
    this.#floor = this.#event.lsn;
    this.#dropHistory();
  }
  /** Takes over what the committing transaction holds. */
  #prepareRekeys(statements: readonly StatementRekeys[]): void {
    let bytes = 0;
    for (const statement of statements) {
      bytes += statement.bytes;
      statement.bytes = 0;
    }
    if (bytes === 0) return;
    this.#heldBytes -= bytes;
    if (this.#historyCount === REKEY_HISTORY_LIMIT) this.#forgetHistory();
    this.#pending = { lsn: 0, runs: statements.flatMap(({ runs }) => runs ?? []), bytes };
  }
  #copy(
    from: CommittedChange,
    into: {
      lsn: number;
      previousLsn: number;
      tables: number[];
      tableCount: number;
      catalog: boolean;
      keyChanges: boolean;
      rewrites: boolean;
      replacement: boolean;
      unknown: boolean;
    },
  ): void {
    into.lsn = from.lsn;
    into.previousLsn = from.previousLsn;
    into.tableCount = from.tableCount;
    into.catalog = from.catalog;
    into.keyChanges = from.keyChanges;
    into.rewrites = from.rewrites;
    into.replacement = from.replacement;
    into.unknown = from.unknown;
    for (let i = 0; i < from.tableCount; i++) into.tables[i] = from.tables[i] ?? 0;
  }
  #schedule(): void {
    if (this.#closed || !this.#queuedPublication || this.#cancelTask !== null || this.#dispatching)
      return;
    // A scheduling failure cannot cross the outcome boundary. probe() still recovers it.
    try {
      this.#cancelTask = scheduleFeedTask(this.#deliver);
    } catch {
      /* Poll recovers the hint. */
    }
  }
  /** After bookkeeping and writer release. One funded task coalesces any publication burst. */
  notify(): void {
    if (this.#closed) return;
    if (!this.#queuedPublication) this.#copy(this.#event, this.#queued);
    else {
      const into = this.#queued,
        from = this.#event;
      into.lsn = from.lsn;
      into.catalog ||= from.catalog;
      into.keyChanges ||= from.keyChanges;
      into.rewrites ||= from.rewrites;
      into.replacement ||= from.replacement;
      into.unknown ||= from.unknown;
      for (let i = 0; i < from.tableCount; i++) {
        const id = from.tables[i] ?? 0;
        let found = false;
        for (let j = 0; j < into.tableCount; j++) if (into.tables[j] === id) found = true;
        if (!found) {
          if (into.tableCount === CHANGE_TABLE_LIMIT) into.unknown = true;
          else into.tables[into.tableCount++] = id;
        }
      }
    }
    this.#queuedPublication = true;
    this.#schedule();
  }
  /** Offline replacement owners call after their single root publication has succeeded. */
  replace(lsn: number): void {
    if (this.#closed) return;
    this.#dropPending();
    this.#dropHistory();
    this.#floor = lsn;
    this.#event.tableCount = 0;
    this.#widen();
    this.#event.catalog = this.#event.replacement = true;
    this.#event.previousLsn = this.#event.lsn;
    this.#event.lsn = lsn;
    this.#prepared = null;
    this.notify();
  }
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#cancelTask !== null) this.#cancelTask();
    this.#cancelTask = null;
    this.#queuedPublication = false;
    this.#dropPending();
    this.#dropHistory();
    this.budget.free(this.#heldBytes);
    this.#heldBytes = 0;
    this.budget.free(CHANGE_LISTENER_BYTES * this.#listeners.size);
    if (!this.#dispatching) this.budget.free(CHANGE_FEED_BYTES);
    this.#listeners.clear();
    this.#event.tableCount = 0;
  }
}
