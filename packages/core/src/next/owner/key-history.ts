/**
 * Key changes on a page: what its live results and `onKeyChanges` listeners need of the owner's
 * stream of them (protocol.ts `KeyChangesOpenRequest`).
 *
 * The stream runs while the client has a live query or a listener. Every part is told to the
 * listeners as it comes, and kept until every live query has installed a result that shows it. Past
 * `KEPT_BYTES` the oldest parts go: a live query that needs them again has them sent again, since
 * the owner reads them from storage.
 *
 * ## Watermarks
 * Each reader has its own ordinal: a listener the last change it was told, a live query the
 * `keysThrough` of its last installed result (`KeyHistoryHost.lives`). So a stream that starts
 * again anywhere before them repeats nothing. A listener starts at the ordinal at which a stream
 * without `after` opens: the last change committed by then.
 *
 * A new owner may have lost the last commits, and gives their ordinals to other changes. So the first
 * stream of a connection opens at the highest ordinal that a reader has: if it starts before that,
 * every reader goes back to there.
 */
import { keyChangeBytes, type KeyChangeRun } from "../access/key-changes.js";
import { deterministicAdmissionError } from "../memory-values.js";
import { reportListenerError } from "../report-error.js";
import type { KeyChange } from "./api.js";
import type { LiveAccount } from "./live-account.js";
import { readKeyChanges } from "./live-keys.js";
import type { KeyChangesUpdate } from "./protocol.js";

/** `MemoryAdmissionError.label` of changes that the page has no room for. They are not sent again. */
export const KEY_CHANGES_LABEL = "live key changes";
/** Parts kept for live queries that have no new result yet. */
const KEPT_BYTES = 1024 * 1024;
/** A failed stream is asked for again after this long. */
const RETRY_MS = 1_000;
/** Heap of a change, and of each value of its two keys beside the bytes of the run. */
const CHANGE_BYTES = 128;
const VALUE_BYTES = 48;

/** What the history needs of its client. */
export interface KeyHistoryHost {
  readonly account: LiveAccount;
  readonly liveMemoryBytes: number;
  /** Ends the stream there is and opens one, which asks `KeyHistory.opens` where to start. */
  open(): void;
  close(): void;
  /** Whether an owner answers now. */
  connected(): boolean;
  /** Up to which ordinal each live query has its key changes. */
  lives(): readonly number[];
  /** The owner lost the commits after `ordinal`: no live query has more than that. */
  lower(ordinal: number): void;
}

/** The key changes of a result, shared by all results that show the same ones. */
export class ToldKeys {
  static readonly none = new ToldKeys([], 0, null);
  #holders = 0;
  constructor(
    readonly changes: readonly KeyChange[],
    readonly bytes: number,
    private readonly account: LiveAccount | null,
  ) {
    Object.freeze(changes);
  }
  hold(): void {
    if (this.#holders++ === 0 && this.account !== null) this.account.used += this.bytes;
  }
  release(): void {
    if (--this.#holders === 0) this.account?.free(this.bytes);
  }
}

interface Listener {
  /** The last change it was told; null until its stream opens. */
  after: number | null;
  readonly tell: (changes: readonly KeyChange[]) => void;
  readonly onError: ((error: unknown) => void) | undefined;
  readonly started: () => void;
  readonly refused: (error: unknown) => void;
}
interface Waiting {
  readonly from: number;
  readonly through: number;
  /** Whether its result is still to be delivered. */
  readonly current: () => boolean;
  readonly wake: () => void;
  readonly fail: (error: unknown) => void;
}

export class KeyHistory {
  readonly #listeners = new Set<Listener>();
  readonly #waiting = new Set<Waiting>();
  /** The changes after `#floor` through `#through`, but expired ones. */
  #parts: KeyChangesUpdate[] = [];
  #bytes = 0;
  #floor = 0;
  /** The last change that arrived; null before the first stream opened. */
  #through: number | null = null;
  /** `after` of the stream that opens now. */
  #asked: number | undefined;
  /** The connection of the last stream, and whether none of its streams has opened yet. */
  #generation: number | null = null;
  #checks = false;
  #opening = false;
  #retry: ReturnType<typeof setTimeout> | null = null;
  /** The last list read, for the next live query that shows the same changes. */
  #read: { readonly from: number; readonly through: number; readonly keys: ToldKeys } | null = null;

  constructor(private readonly host: KeyHistoryHost) {}

  get listens(): boolean {
    return this.#listeners.size > 0;
  }

  /** `after` of a new stream of the connection `generation`. */
  opens(generation: number): number | undefined {
    if (generation !== this.#generation) this.#checks = true;
    this.#generation = generation;
    const through = this.#through;
    if (through === null || [...this.#listeners].some(({ after }) => after === null))
      return (this.#asked = undefined);
    return (this.#asked = this.#checks
      ? this.#highest(through)
      : Math.min(through, this.#needed()));
  }

  opened(through: number): void {
    const asked = this.#asked;
    if (this.#checks && this.#through !== null) {
      if (through < this.#highest(this.#through)) {
        for (const listener of this.#listeners)
          if (listener.after !== null) listener.after = Math.min(listener.after, through);
        this.host.lower(through);
        this.#forget();
        if (through < this.#through) this.#start(through);
      }
      if (asked !== undefined) {
        this.#checks = false;
        // Some readers may need older ones, which this stream does not send.
        if (this.#through < Math.min(asked, through) || this.#needed() < this.#floor) this.#open();
        else {
          this.#through = through;
          this.#arrived();
        }
        return;
      }
    }
    this.#checks = false;
    if (asked === undefined) {
      for (const listener of this.#listeners)
        if (listener.after === null) {
          listener.after = through;
          listener.started();
        }
      if (this.#through === null) this.#start(through);
      // It also has to tell the changes between the last one that arrived and here.
      else if (through !== this.#through || this.#needed() < this.#floor) this.#open();
      return;
    }
    if (asked === this.#through) this.#through = through;
    else {
      this.#start(asked);
      this.#through = through;
    }
    this.#arrived();
  }

  part(part: KeyChangesUpdate): void {
    this.#through = part.through;
    // Listeners differ only while one of them is sent changes that another had before.
    const told = new Map<number, readonly KeyChange[]>();
    for (const listener of [...this.#listeners]) {
      const { after } = listener;
      if (after === null || after >= part.through) continue;
      const changes = told.get(after) ?? Object.freeze(changesIn(part.runs, after, part.through));
      told.set(after, changes);
      listener.after = part.through;
      if (changes.length === 0 || !this.#listeners.has(listener)) continue;
      try {
        listener.tell(changes);
      } catch (error) {
        this.#report(listener, error);
      }
    }
    if (this.host.lives().length === 0) this.#start(part.through);
    else if (part.runs.length > 0) {
      this.#parts.push(part);
      this.#keep(keyChangeBytes(part.runs));
    }
    this.#arrived();
  }

  /** The stream ended with `error`; `over`: so did the client. */
  failed(error: unknown, over: boolean): void {
    for (const waiting of [...this.#waiting]) waiting.fail(error);
    for (const listener of [...this.#listeners])
      if (listener.after === null) {
        this.#listeners.delete(listener);
        listener.refused(error);
      } else if (over) {
        this.#listeners.delete(listener);
        if (listener.onError !== undefined) this.#report(listener, error);
      }
    // A new connection opens it by itself.
    if (over || !this.host.connected() || this.#retry !== null) return;
    this.#retry = setTimeout(() => {
      this.#retry = null;
      if (this.listens || this.host.lives().length > 0) this.#open();
    }, RETRY_MS);
  }

  /** Calls `tell` with every change committed from when the promise resolves. */
  listen(
    tell: Listener["tell"],
    onError: Listener["onError"],
    signal: AbortSignal | undefined,
  ): Promise<() => void> {
    return new Promise((resolve, reject) => {
      const stop = () => {
        if (this.#listeners.delete(listener)) this.settle();
      };
      const abort = () => {
        stop();
        reject(asError(signal?.reason));
      };
      const end = () => signal?.removeEventListener("abort", abort);
      const listener: Listener = {
        after: null,
        tell,
        onError,
        started: () => {
          end();
          resolve(stop);
        },
        refused: (error) => {
          end();
          reject(asError(error));
        },
      };
      signal?.addEventListener("abort", abort, { once: true });
      this.#listeners.add(listener);
      this.#open();
    });
  }

  /** The changes after `from` through `through`, once they are here. */
  between(from: number, through: number, current: () => boolean): ToldKeys | Promise<ToldKeys> {
    if (through <= from) return ToldKeys.none;
    if (from >= this.#floor && (this.#through ?? -1) >= through) return this.#list(from, through);
    return new Promise((resolve, reject) => {
      const waiting: Waiting = {
        from,
        through,
        current,
        wake: () => {
          this.#waiting.delete(waiting);
          try {
            resolve(current() ? this.#list(from, through) : ToldKeys.none);
          } catch (error) {
            reject(asError(error));
          }
        },
        fail: (error) => {
          this.#waiting.delete(waiting);
          reject(asError(error));
        },
      };
      this.#waiting.add(waiting);
      if (from < this.#floor) this.#open();
    });
  }

  /** A live query or a listener ended: the stream ends with the last one. */
  settle(): void {
    if (this.listens || this.host.lives().length > 0) return;
    this.host.close();
    this.#forget();
    this.#start(0);
    this.#through = null;
  }

  /** The client closed. */
  close(error: unknown): void {
    if (this.#retry !== null) clearTimeout(this.#retry);
    for (const listener of this.#listeners) if (listener.after === null) listener.refused(error);
    this.#listeners.clear();
    this.settle();
  }

  /** Several reasons of one turn open one stream. */
  #open(): void {
    if (this.#opening) return;
    this.#opening = true;
    queueMicrotask(() => {
      this.#opening = false;
      if (this.listens || this.host.lives().length > 0) this.host.open();
    });
  }

  #start(at: number): void {
    this.#parts = [];
    this.#keep(-this.#bytes);
    this.#floor = this.#through = at;
  }

  #highest(through: number): number {
    let highest = through;
    for (const { after } of this.#listeners) highest = Math.max(highest, after ?? 0);
    for (const at of this.host.lives()) highest = Math.max(highest, at);
    return highest;
  }

  #needed(): number {
    let from = Infinity;
    for (const waiting of [...this.#waiting])
      if (waiting.current()) from = Math.min(from, waiting.from);
      else waiting.wake();
    return from;
  }

  #keep(bytes: number): void {
    this.#bytes += bytes;
    if (bytes > 0) this.host.account.used += bytes;
    else this.host.account.free(-bytes);
  }

  #arrived(): void {
    for (const waiting of [...this.#waiting])
      if (waiting.from >= this.#floor && (this.#through ?? -1) >= waiting.through) waiting.wake();
    const needed = this.#needed();
    let used = needed;
    for (const at of this.host.lives()) used = Math.min(used, at);
    for (;;) {
      const [part] = this.#parts;
      if (part === undefined) return;
      const { through, runs } = part;
      if (through > used && (this.#bytes <= KEPT_BYTES || through > needed)) return;
      this.#parts.shift();
      this.#floor = through;
      this.#keep(-keyChangeBytes(runs));
    }
  }

  #list(from: number, through: number): ToldKeys {
    if (this.#read?.from === from && this.#read.through === through) return this.#read.keys;
    this.#forget();
    const parts = this.#parts.filter((part) => part.through > from);
    let bytes = 0;
    for (const { runs } of parts)
      for (const run of runs)
        bytes += run.count * (CHANGE_BYTES + 2 * VALUE_BYTES * run.columns.length) + 4 * run.bytes;
    if (bytes > this.host.liveMemoryBytes)
      throw deterministicAdmissionError(
        KEY_CHANGES_LABEL,
        bytes,
        this.host.liveMemoryBytes,
        "needs more than the page keeps for live queries: change fewer keys in one transaction, or raise memoryLimitBytes",
      );
    const changes = parts.flatMap(({ runs }) => changesIn(runs, from, through));
    const keys =
      changes.length === 0 ? ToldKeys.none : new ToldKeys(changes, bytes, this.host.account);
    keys.hold();
    this.#read = { from, through, keys };
    return keys;
  }

  #forget(): void {
    this.#read?.keys.release();
    this.#read = null;
  }

  #report({ onError }: Listener, error: unknown): void {
    try {
      if (onError === undefined) reportListenerError(error);
      else onError(error);
    } catch (inner) {
      reportListenerError(inner);
    }
  }
}

/** What the client fails with is an error already; what a caller aborts with may be anything. */
const asError = (error: unknown): Error => error as Error;
const changesIn = (runs: readonly KeyChangeRun[], after: number, through: number): KeyChange[] =>
  runs.flatMap((run) => readKeyChanges(run, (ordinal) => ordinal > after && ordinal <= through));
