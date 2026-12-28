/** Owner-only live execution. Commit notifications are hints backed by ChangeFeed.probe().
 * Each subscription owns one dirty bit, at most one run and at most one unacknowledged result.
 *
 * **Order.** Up to eight queries run at once. Each reads the state committed when it starts, and a
 * commit during its run makes it run once more. The next to start is the one that has been out of
 * date longest, less what its last run took: a cheap query goes before a dear one, but passes it
 * only for as long as the dear one runs. One place is only for queries known to be quick.
 *
 * **Sending.** A first result goes out when it is there. The changed results of a round go out in
 * one turn if all are there soon after the first (`LIVE_TOGETHER_MS`); a later one goes out on its
 * own and holds nobody up.
 *
 * **Memory.** A result is held here only until its page has it: what stays is its fingerprint. When
 * the live share has no room for the next result, the rest runs once what was sent is acknowledged.
 */
import { ownedController } from "../signals.js";
import { CHANGE_LISTENER_BYTES, type ChangeFeed, type CommittedChange } from "../access/changes.js";
import { keyChangeBytes, type KeyChangeRun } from "../access/key-changes.js";
import { forwardsOf } from "../access/key-forwards.js";
import { MemoryAdmissionError, stringBytes, type MemoryGovernor } from "../memory/governor.js";
import { deterministicAdmissionError } from "../memory-values.js";
import { forRequest, StoreQuotaError } from "../storage-errors.js";
import type {
  EngineSession,
  LiveGateEvaluator,
  LiveQueryGate,
  OwnerEngine,
  PlannedStatement,
} from "../owner/engine.js";
import type { FramePayload } from "../owner/frame.js";
import type { WireColumnMeta, WireValue } from "../owner/protocol.js";
import type { WireError } from "../owner/errors.js";
import { prepareLiveError } from "./errors.js";
import { KeyStream, type KeyStreamPeer } from "./key-stream.js";
import { LIVE_FRAME_BYTES, ResultSize, valueBytes } from "./result-size.js";
import { LiveFingerprinter, sameFingerprint, type LiveFingerprint } from "./fingerprint.js";
import {
  LIVE_ERROR_ROOM_BYTES,
  LIVE_ERROR_SCRATCH_BYTES,
  LIVE_MOVED_BYTES,
  LIVE_REFUSAL_GRACE_MS,
  LIVE_TOGETHER_MS,
  LIVE_UNACKED_DROP_MS,
} from "./constants.js";

export interface LiveDelivery {
  readonly version: number;
  readonly lsn: number;
  readonly reset: boolean;
  /**
   * Keys changed since the last acknowledged result where no forwards are stored (retention 0), so
   * that the page can follow its rows. Nobody is told of them as key changes.
   */
  readonly rekeys: readonly KeyChangeRun[];
  /** The last key change the result shows: the connection's stream sent it before. */
  readonly keysThrough: number;
  readonly columns: readonly WireColumnMeta[];
  readonly frames: readonly FramePayload[];
  /** The frames' buffers, which belong to nothing else: sending may move them. */
  readonly transfer: readonly ArrayBuffer[];
}
export interface LiveHandle {
  ack(version: number, accepted?: boolean): void;
  refresh(): void;
  close(): void;
}
/**
 * The sums the governor and the commit path read over every open subscription, kept as running
 * totals instead of scanned: the governor reads `pinnedBytes` whenever a request must wait, and
 * every commit visited every subscription to find those whose
 * dependencies are unknown. Only entries in the runtime's set count (`attach`/`detach`).
 */
class LiveTotals {
  /**
   * What open subscriptions keep until closed: metadata, dependency index, pending failure. Also the
   * records of open key streams.
   */
  pinned = 0;
  /** Open subscriptions whose dependencies are not known: every commit dirties them. */
  readonly unknown = new Set<Entry>();
}

/**
 * One subscription. The fields the totals sum are accessors: each assignment moves the totals by
 * its own difference, so they never drift from what a scan would find.
 */
class Entry {
  params: readonly WireValue[];
  readonly abort: AbortController = ownedController();
  tables: readonly number[] = [];
  retired = false;
  ready: Promise<void> | null = null;
  dirty = true;
  /** Since when (`performance.now()`) its subscriber's rows may be out of date. */
  since = performance.now();
  closed = false;
  running = false;
  /** It is in the runtime's queue for a place. */
  queued = false;
  /** Its run ended with something to send, which waits for others. */
  finished = false;
  /** A turn went out without it: the next ones do not wait for it either, until it has ended. */
  missed = false;
  errored = false;
  planError = false;
  /** It has shown a result: from then on it is late under pressure, never in error for it. */
  delivered = false;
  /** When such refusals began (`performance.now()`), until a run succeeds. */
  refusedSince: number | null = null;
  /** Since when each of those runs had the memory to itself: such a result never fits. */
  aloneSince: number | null = null;
  /** The subscriber was told about them: once is enough. */
  refusalReported = false;
  sentAt = 0;
  acknowledgedLsn: number | null = null;
  /** The snapshot of the last result sent, and what is left of that result here. */
  sentLsn: number | null = null;
  fingerprint: LiveFingerprint | null = null;
  /** A finished result, until it is sent. */
  stage: LiveDelivery | null = null;
  stageBytes = 0;
  /** The sent copy, until it is acknowledged: at most `stageBytes`. */
  cloneBytes = 0;
  failure: WireError | null = null;
  failed = false;
  session: EngineSession | null = null;
  plan: PlannedStatement | null = null;
  gate: LiveQueryGate | null = null;
  unwatchGate: (() => void) | null = null;
  /** The most memory a run of it took. */
  estimatedBytes = 0;
  /** What its last result took, also one that was refused: set aside before it runs. */
  resultBytes = FIRST_RESULT_BYTES;
  /** What its last run took in milliseconds of its own (`LiveRuntime.#share`); null before one. */
  cost: number | null = null;
  /** The version its subscriber has not acknowledged, and whether that is a result or an error. */
  waiting: number | null = null;
  waitingResult = false;

  #attached = false;
  #dependencyBytes = 0;
  #failureBytes = 0;
  #gateBytes = 0;
  #dependenciesKnown = false;

  constructor(
    readonly totals: LiveTotals,
    readonly sql: string,
    params: readonly WireValue[],
    /** `more`: another result for the same `peer` follows in this turn. */
    readonly deliver: (result: LiveDelivery, more: boolean) => void,
    readonly error: (error: WireError, version: number) => void,
    readonly ended: () => void,
    readonly peer: unknown,
    readonly metadata: number,
    /** The key changes of its connection, if that asked for them. */
    readonly keys: () => KeyStream | null,
  ) {
    this.params = params;
  }

  #pinned(): number {
    return this.metadata + this.#dependencyBytes + this.#failureBytes + this.#gateBytes;
  }
  /** Runs `apply` with this entry's share of the totals taken out and put back after. */
  #moving(apply: () => void): void {
    if (!this.#attached) {
      apply();
      return;
    }
    const totals = this.totals;
    totals.pinned -= this.#pinned();
    apply();
    totals.pinned += this.#pinned();
  }

  /** Its rows may be out of date, from the first change its next run will see. */
  invalidate(): void {
    if (this.dirty) return;
    this.dirty = true;
    this.since = performance.now();
  }
  /** Its place among those that wait: the longer it waits and the cheaper it is, the earlier. */
  get startOrder(): number {
    return this.since + (this.cost ?? 0);
  }
  /** Whether it is known to be quick. */
  get quick(): boolean {
    return this.cost !== null && this.cost <= DEAR_MS;
  }

  /** A run had the memory it needed: refusals count from anew. */
  admitted(): void {
    this.refusedSince = null;
    this.aloneSince = null;
    this.refusalReported = false;
  }

  /** Counts this entry in the totals: it joined the runtime's set. */
  attach(): void {
    if (this.#attached) return;
    this.#attached = true;
    this.totals.pinned += this.#pinned();
    if (!this.#dependenciesKnown) this.totals.unknown.add(this);
  }
  /** Stops counting this entry: it left the runtime's set. */
  detach(): void {
    if (!this.#attached) return;
    this.totals.pinned -= this.#pinned();
    this.totals.unknown.delete(this);
    this.#attached = false;
  }

  get dependencyBytes(): number {
    return this.#dependencyBytes;
  }
  set dependencyBytes(value: number) {
    this.#moving(() => {
      this.#dependencyBytes = value;
    });
  }
  get failureBytes(): number {
    return this.#failureBytes;
  }
  set failureBytes(value: number) {
    this.#moving(() => {
      this.#failureBytes = value;
    });
  }
  get gateBytes(): number {
    return this.#gateBytes;
  }
  set gateBytes(value: number) {
    this.#moving(() => {
      this.#gateBytes = value;
    });
  }
  get dependenciesKnown(): boolean {
    return this.#dependenciesKnown;
  }
  set dependenciesKnown(value: boolean) {
    this.#dependenciesKnown = value;
    if (!this.#attached) return;
    if (value) this.totals.unknown.delete(this);
    else this.totals.unknown.add(this);
  }
}
const EMPTY_CAPTURE: readonly never[] = Object.freeze([]);
/** A connection's key stream: its record, and the views it reads. */
const KEY_STREAM_BYTES = 4096;
/** The runtime's own base charge, held from construction until close. */
const LIVE_RUNTIME_BASE_BYTES = 512 + LIVE_ERROR_SCRATCH_BYTES + LIVE_ERROR_ROOM_BYTES;
/** Queries that run at once, while memory allows. */
const MAX_WIDTH = 8;
/** A query whose last run took longer than this never has the last place. */
const DEAR_MS = 200;
/** Room for a result nobody has seen yet. */
const FIRST_RESULT_BYTES = 256 * 1024;
/** The wait before refused queries run again: doubled each time, at most the poll's second. */
const RETRY_MS = 20;
const RETRY_MAX_MS = 1_000;
/** Scratch budget cap for per-dispatch gate evaluation (released in finally). */
const GATE_EVAL_SCRATCH_LIMIT = 256 * 1024;

/** One run's place among those that run at once. */
interface Place {
  readonly entry: Entry;
  /** The memory it is expected to take, and the most it was seen to take. */
  readonly estimate: number;
  observed: number;
  /** The shared clock (`#share`) when it started. */
  started: number;
  /** Since when its subscriber's rows may have been out of date. */
  readonly since: number;
  /**
   * It started with the memory to itself: nothing else ran, no memory had moved since the last run
   * ended and no parked cursor held any, so there is nothing to wait for.
   */
  readonly quiet: boolean;
  /** Bytes charged for its result, and those the result has taken so far. */
  room: number;
  bytes: number;
}

/** What is free of the live share, and of the memory everything here shares. */
interface Left {
  readonly share: number;
  readonly memory: number;
}

const nativeSetImmediate: ((callback: () => void) => ReturnType<typeof setImmediate>) | null =
  typeof setImmediate === "function" ? setImmediate.bind(globalThis) : null;
const nativeClearImmediate: ((handle: ReturnType<typeof setImmediate>) => void) | null =
  typeof clearImmediate === "function" ? clearImmediate.bind(globalThis) : null;

let channelSender: MessagePort | null = null;
const channelQueue: Array<() => void> = [];

/** Schedules a zero-clamp macrotask to coalesce same-turn subscriptions/refreshes without 1-4ms timer sleeps. */
function scheduleTurnTask(callback: () => void): () => void {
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
    if (channelSender === null) {
      const { port1, port2 } = new MessageChannel();
      port1.onmessage = () => {
        channelQueue.shift()?.();
      };
      channelSender = port2;
    }
    channelQueue.push(() => {
      if (!cancelled) callback();
    });
    channelSender.postMessage(null);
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

export class LiveRuntime {
  readonly #entries = new Set<Entry>();
  readonly #totals = new LiveTotals();
  readonly #byTable = new Map<number, Set<Entry>>();
  readonly #keyStreams = new Set<KeyStream>();
  readonly #cache;
  readonly #stop: () => void;
  readonly #poll: ReturnType<typeof setInterval>;
  #used = 0;
  #seen: number;
  #cancelScheduledTask: (() => void) | null = null;
  #microScheduled = false;
  /** The runs that have a place, and every run, a key stream's too, until its cleanup is done. */
  readonly #places = new Set<Place>();
  readonly #runs = new Set<Promise<void>>();
  /**
   * What waits for a place, the first to start first (`startOrder`). An entry joins when it becomes
   * ready and keeps its order until it starts; one that closed meanwhile is dropped when met.
   */
  readonly #queue: Entry[] = [];
  /** Finished changed results that wait for the rest of their round, and when the first ended. */
  #finished: Entry[] = [];
  #finishedAt = 0;
  /** They all missed their round's turn: they go out with the others that did. */
  #late = false;
  #sendTimer: ReturnType<typeof setTimeout> | null = null;
  /** Room for the copy that sending makes: the largest one's, since they are sent in turn. */
  #copyBytes = 0;
  /** Milliseconds a query that ran all the time would have had to itself (`#share`). */
  #shared = 0;
  #sharedAt = performance.now();
  #closed = false;
  #id = 0;
  #version = 0;
  readonly #limit: number;
  /** How many queries run at once: half after a refusal, one more after each that was not. */
  #width = MAX_WIDTH;
  /** Queries that wait for memory other work holds. */
  readonly #refused = new Set<Entry>();
  /** They run again after this long, or when an acknowledgement gives memory back. */
  #retryMs = RETRY_MS;
  #retryTimer: ReturnType<typeof setTimeout> | null = null;
  /** The least room that was refused since memory came back: a query that wants as much waits. */
  #full = Infinity;
  /** The governor's `progressStamp` after the last run. */
  #restStamp: number | null = null;
  /** Whose error the prepaid room holds. */
  #errorRoomOf: Entry | null = null;
  /** Unregisters this runtime's lifetime holding (GOVERNOR-WAIT-POLICY). */
  #unregisterLifetime: (() => void) | null = null;
  #skipped = 0;
  #ran = 0;
  readonly #byShape = new Map<string, { skipped: number; ran: number }>();
  constructor(
    readonly engine: OwnerEngine,
    readonly governor: MemoryGovernor,
    readonly feed: ChangeFeed,
    options: { readonly pollIntervalMs?: number } = {},
  ) {
    if (
      options.pollIntervalMs !== undefined &&
      (!Number.isSafeInteger(options.pollIntervalMs) || options.pollIntervalMs < 1)
    )
      throw new RangeError("Live poll interval must be a positive integer");
    this.#limit = Math.floor((governor.capBytes - governor.reserveBytes) / 4);
    const totals = this.#totals,
      places = this.#places;
    this.#cache = governor.registerCache({
      label: "live query results",
      // No result stays here once its page has it. What a run set aside and has not used is all
      // there is to take back, and only for a request in the queue: that may be ahead of the run
      // itself, which would never use it. A run whose room was taken still finishes, and runs again
      // if its result then does not fit. Not for a request served at once: that may be the run's
      // own, for memory it can do without, and would leave its result no room.
      get evictableBytes() {
        if (governor.queued !== true) return 0;
        let spare = 0;
        for (const { room, bytes } of places) spare += Math.max(0, room - bytes);
        return spare;
      },
      evict: (wanted) => {
        let freed = 0;
        // The last ones started: the first may be the one that waits, for its own result.
        for (const place of [...places].reverse()) {
          if (freed >= wanted) break;
          const spare = place.room - place.bytes;
          if (spare <= 0) continue;
          place.room = place.bytes;
          freed += spare;
          this.#free(spare);
        }
        return freed;
      },
      // What each open subscription keeps until its client closes it, whatever runs here: its
      // record (SQL, parameters, scratch), its dependency index and a failure waiting to be
      // delivered; and the record of each open key stream. No eviction returns them (counted as
      // finite, a bulk UPDATE beside a live query would wait for them forever, or be refused as
      // permanent). Not the runtime's base: its lifetime holding counts that. Not a sent result or
      // key change (released by its acknowledgement or the unacknowledged-delivery drop) nor a
      // finished result (sent soon).
      get pinnedBytes() {
        return totals.pinned;
      },
    });
    try {
      this.#charge(LIVE_RUNTIME_BASE_BYTES);
      this.#seen = feed.probe();
      this.#stop = feed.observe((event) => this.#invalidate(event));
      // Lifetime holdings until close (database replacement or engine close): its base and
      // its feed listener cell. A request only their release could serve is refused at once.
      this.#unregisterLifetime =
        governor.registerPermanent?.(
          () => (this.#closed ? 0 : LIVE_RUNTIME_BASE_BYTES + CHANGE_LISTENER_BYTES),
          "live runtime",
          undefined,
          { bytes: () => (this.#closed ? 0 : CHANGE_LISTENER_BYTES) },
        ) ?? null;
    } catch (error) {
      if (this.#used > 0) this.#free(this.#used);
      this.#cache.unregister?.();
      throw error;
    }
    this.#poll = setInterval(() => {
      for (const stream of this.#keyStreams) stream.poll(performance.now());
      if (this.#seen !== feed.probe() && !feed.hasPendingDispatch()) {
        this.#seen = feed.probe();
        for (const stream of this.#keyStreams) stream.poke();
        for (const entry of this.#entries) {
          this.#clearGate(entry);
          this.#dirty(entry);
          entry.dependenciesKnown = false;
          entry.planError = false;
        }
      }
      const now = performance.now();
      for (const entry of this.#entries) {
        if (entry.waiting !== null && now - entry.sentAt >= LIVE_UNACKED_DROP_MS) {
          this.#closeEntry(entry);
          try {
            entry.ended();
          } catch {
            /* Consumer isolation. */
          }
        }
      }
      this.#retryRefused();
    }, options.pollIntervalMs ?? 1000);
    (this.#poll as unknown as { unref?: () => void }).unref?.();
  }
  /**
   * The newest commit LSN this runtime has consumed, by notification or by its poll. The feed publishes a
   * commit's LSN at once (`ChangeFeed.probe()`) and dispatches its notification on a later task,
   * so the two are equal only once the runtime has heard of every commit (tests wait for that
   * before they attribute a delivery to a later transaction).
   */
  get seenLsn(): number {
    return this.#seen;
  }
  get stats() {
    let dirty = 0,
      running = 0,
      waiting = 0;
    for (const entry of this.#entries) {
      dirty += Number(entry.dirty || this.#refused.has(entry));
      running += Number(entry.running || entry.finished);
      waiting += Number(entry.waiting !== null);
    }
    return {
      subscriptions: this.#entries.size,
      dirty,
      running,
      waiting,
      bytes: this.#used,
    };
  }
  get skipStats(): {
    readonly skipped: number;
    readonly ran: number;
    readonly byShape: Readonly<Record<string, { readonly skipped: number; readonly ran: number }>>;
  } {
    const byShape: Record<string, { readonly skipped: number; readonly ran: number }> = {};
    for (const [shape, counts] of this.#byShape) {
      byShape[shape] = { skipped: counts.skipped, ran: counts.ran };
    }
    return { skipped: this.#skipped, ran: this.#ran, byShape };
  }
  resetSkipStats(): void {
    this.#skipped = 0;
    this.#ran = 0;
    this.#byShape.clear();
  }
  #recordSkip(shape: string): void {
    this.#skipped++;
    let counts = this.#byShape.get(shape);
    if (counts === undefined) {
      counts = { skipped: 0, ran: 0 };
      this.#byShape.set(shape, counts);
    }
    counts.skipped++;
  }
  #recordRun(shape: string): void {
    this.#ran++;
    let counts = this.#byShape.get(shape);
    if (counts === undefined) {
      counts = { skipped: 0, ran: 0 };
      this.#byShape.set(shape, counts);
    }
    counts.ran++;
  }
  #setGate(entry: Entry, gate: LiveQueryGate | null): void {
    if (entry.closed) return;
    if (gate === null || gate.columnsByTable.size === 0) {
      this.#clearGate(entry);
      return;
    }
    const prevBytes = entry.gateBytes;
    const delta = gate.bytes - prevBytes;
    if (delta > 0) {
      try {
        this.#charge(delta, "live query gate", entry.metadata + entry.dependencyBytes + prevBytes);
      } catch {
        this.#clearGate(entry);
        return;
      }
    }
    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- charge eviction can close entry reentrantly.
    if (entry.closed) {
      if (delta > 0) this.#free(delta);
      return;
    }
    const stops: Array<() => void> = [];
    for (const [tableId, cols] of gate.columnsByTable) {
      stops.push(this.feed.watchColumns(tableId, cols));
    }
    const prevUnwatch = entry.unwatchGate;
    entry.unwatchGate = () => {
      for (const stop of stops) stop();
    };
    prevUnwatch?.();
    entry.gate = gate;
    entry.gateBytes = gate.bytes;
    if (delta < 0) this.#free(-delta);
  }
  #clearGate(entry: Entry): void {
    entry.unwatchGate?.();
    entry.unwatchGate = null;
    entry.gate = null;
    const bytes = entry.gateBytes;
    if (bytes > 0) {
      entry.gateBytes = 0;
      this.#free(bytes);
    }
  }
  get retainedBytes(): number {
    return this.#used;
  }
  /**
   * The running totals beside a full scan of the open subscriptions, which must agree (tests: the
   * scan is the definition the totals replace).
   */
  auditTotals(): {
    readonly tracked: { pinned: number; unknown: number };
    readonly scanned: { pinned: number; unknown: number };
  } {
    const scanned = { pinned: KEY_STREAM_BYTES * this.#keyStreams.size, unknown: 0 };
    for (const entry of this.#entries) {
      scanned.pinned +=
        entry.metadata + entry.dependencyBytes + entry.failureBytes + entry.gateBytes;
      if (!entry.dependenciesKnown) scanned.unknown++;
    }
    const totals = this.#totals;
    return {
      tracked: { pinned: totals.pinned, unknown: totals.unknown.size },
      scanned,
    };
  }
  get subscriptionCount(): number {
    return this.#entries.size;
  }
  /**
   * Charges `bytes` to the live runtime. `own` is what the same subscription already holds at this
   * point and would hold again on a retry (its metadata, dependency index and staged result), so
   * the refusal can say whether a retry could ever succeed.
   *
   * It takes what is free before statements that wait for more: it is small beside them, bounded by
   * the live share and given back without waiting for anyone, and refusing it would throw away a
   * finished result and run its query again beside those same statements.
   */
  #charge(bytes: number, label = "live query result", own = 0): void {
    if (this.#used + bytes > this.#limit || !this.#cache.charge(bytes, true))
      throw this.#refusal(label, bytes, own);
    this.#used += bytes;
  }
  /**
   * The refusal for a live charge of `bytes` beside `own`. Deterministic (`overCap`) only when the
   * subscription could not fit even alone, beside nothing but the runtime's own lifetime base: the
   * same request then fails the same way on every retry. Otherwise the room is taken by other live
   * queries or other work, which a retry can find again once they close: transient. It names the
   * room left where it is missing: of the live share, or of the memory everything here shares.
   */
  #refusal(label: string, bytes: number, own: number, left = this.#left()): MemoryAdmissionError {
    const alone = this.#limit - LIVE_RUNTIME_BASE_BYTES;
    if (own + bytes > alone)
      return deterministicAdmissionError(
        label,
        own + bytes,
        alone,
        "needs more than the database worker keeps for live queries: select fewer rows or columns, pass smaller parameters, or raise memoryLimitBytes",
      );
    return bytes > left.share
      ? new MemoryAdmissionError(
          label,
          bytes,
          left.share,
          "needs memory other live queries hold: retry once they close",
        )
      : new MemoryAdmissionError(
          label,
          bytes,
          Math.min(bytes - 1, left.memory),
          "needs memory other statements hold: retry once they end",
        );
  }
  /** What is free, with the `held` bytes that a run gives back. */
  #left(held = 0): Left {
    const { capBytes, reserveBytes, usedBytes } = this.governor;
    return {
      share: Math.max(0, this.#limit - this.#used + held),
      memory: Math.max(0, capBytes - reserveBytes - usedBytes + held),
    };
  }
  #free(bytes: number): void {
    this.#used -= bytes;
    this.#cache.release(bytes);
  }
  /**
   * Room for the copy of an error until it is acknowledged. When nothing else is left, one error at
   * a time has the prepaid room, so that a live query can always say that memory is missing.
   * Returns the bytes charged for it, or null when it must wait.
   */
  #chargeError(entry: Entry, bytes: number): number | null {
    try {
      this.#charge(bytes);
      return bytes;
    } catch {
      if (bytes > LIVE_ERROR_ROOM_BYTES || this.#errorRoomOf !== null) return null;
      this.#errorRoomOf = entry;
      return 0;
    }
  }
  #freeError(entry: Entry, bytes: number): void {
    if (this.#errorRoomOf === entry) this.#errorRoomOf = null;
    this.#free(bytes);
  }
  subscribe(
    sql: string,
    params: readonly WireValue[],
    deliver: Entry["deliver"],
    error: Entry["error"],
    ended: Entry["ended"],
    peer: unknown = null,
    keys: Entry["keys"] = () => null,
  ): LiveHandle {
    if (this.#closed) throw new Error("Live runtime is closed");
    // Entry state and its bounded continuations.
    const metadata = 2560 + stringBytes(sql) + valueBytes(params);
    this.#charge(metadata, "live subscription");
    let entry: Entry;
    try {
      // Admission can synchronously retire this owner through an eviction callback.
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- admission may have reentered close.
      if (this.#closed) throw new Error("Live runtime is closed");
      entry = new Entry(
        this.#totals,
        sql,
        structuredClone(params),
        deliver,
        error,
        ended,
        peer,
        metadata,
        keys,
      );
      // Parameter capture is consumer code too; it cannot publish after retirement.
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- capture may have reentered close.
      if (this.#closed) throw new Error("Live runtime is closed");
      this.#entries.add(entry);
      entry.attach();
    } catch (failure) {
      this.#free(metadata);
      throw failure;
    }
    this.#enqueue(entry);
    this.#schedule();
    return {
      ack: (version, accepted = true) => {
        if (!entry.closed && entry.waiting === version) {
          const result = entry.waitingResult;
          // Returning error credit is not accepting any newer data or rekey watermark.
          if (result && accepted) {
            entry.acknowledgedLsn = entry.sentLsn;
            entry.errored = false;
            entry.delivered = true;
          }
          entry.waiting = null;
          entry.waitingResult = false;
          const cloneBytes = entry.cloneBytes;
          entry.cloneBytes = 0;
          // Failed decode is not a seen snapshot. Never suppress its retry against this wire image.
          if (result && !accepted) entry.fingerprint = null;
          this.#freeError(entry, cloneBytes);
          this.#enqueue(entry);
          this.#roomBack();
        }
      },
      refresh: () => {
        if (entry.closed) return;
        this.#dirty(entry);
        this.#schedule();
      },
      close: () => this.#closeEntry(entry),
    };
  }
  /**
   * Streams the key changes that follow `after` (null: the newest commit's) to one connection. The
   * caller closes it.
   */
  openKeyStream(peer: KeyStreamPeer, after: number | null): KeyStream {
    if (this.#closed) throw new Error("Live runtime is closed");
    const { engine } = this;
    if (engine.keyChanges === undefined) throw new TypeError("This engine records no key changes");
    const view = engine.keyChanges.bind(engine);
    this.#charge(KEY_STREAM_BYTES, "key changes");
    this.#totals.pinned += KEY_STREAM_BYTES;
    let open = true;
    const end = () => {
      if (!open) return;
      open = false;
      this.#keyStreams.delete(stream);
      this.#totals.pinned -= KEY_STREAM_BYTES;
      this.#free(KEY_STREAM_BYTES);
      this.#keysResumed();
    };
    const stream = new KeyStream(
      {
        view,
        durable: (lsn) => engine.durable(lsn),
        charge: (bytes) => {
          if (this.#used + bytes > this.#limit || !this.#cache.charge(bytes)) return false;
          this.#used += bytes;
          return true;
        },
        free: (bytes) => {
          this.#free(bytes);
        },
        started: (run) => {
          this.#started(run);
        },
        resumed: () => {
          this.#keysResumed();
        },
        ended: end,
      },
      peer,
      after,
    );
    this.#keyStreams.add(stream);
    stream.poke();
    return stream;
  }
  /** Queries that waited for a key stream (`#ready`) may go on. */
  #keysResumed(): void {
    for (const entry of this.#entries) this.#enqueue(entry);
    this.#schedule(true);
  }
  #invalidate(event: CommittedChange): void {
    if (event.lsn === this.#seen) return;
    const missed = event.previousLsn !== this.#seen;
    this.#seen = event.lsn;
    if (missed || event.keyChanges) for (const stream of this.#keyStreams) stream.poke();
    if (missed || event.catalog || event.replacement || event.unknown) {
      for (const entry of this.#entries) {
        this.#clearGate(entry);
        this.#dirty(entry);
        entry.dependenciesKnown = false;
        entry.planError = false;
      }
    } else {
      for (const entry of this.#totals.unknown) if (!entry.planError) this.#dirty(entry);
      // Key changes first: queries that name a key depend on what that key leads to.
      let forced: Set<Entry> | null = null;
      if (event.keyChanges) {
        for (let i = 0; i < event.tableCount; i++) {
          const table = event.tables[i] ?? -1;
          for (const entry of this.#byTable.get(forwardsOf(table)) ?? []) {
            forced ??= new Set();
            if (!forced.has(entry)) {
              forced.add(entry);
              this.#dirty(entry);
              this.#recordRun(entry.gate?.shape ?? "alwaysRun");
            }
          }
        }
      }
      const affected = new Set<Entry>();
      for (let i = 0; i < event.tableCount; i++) {
        const table = event.tables[i] ?? -1;
        for (const entry of this.#byTable.get(table) ?? []) {
          if (!entry.planError && forced?.has(entry) !== true) affected.add(entry);
        }
      }
      if (affected.size > 0) {
        const images = event.rowImages ?? null;
        const canEval = images !== null && this.engine.createGateEvaluator !== undefined;
        let evaluator: LiveGateEvaluator | null = null;
        let scratchHeld = 0;
        const ensureEvaluator = (): LiveGateEvaluator | null => {
          if (!canEval || this.engine.createGateEvaluator === undefined) return null;
          if (evaluator !== null) return evaluator;
          let maxRows = 1;
          for (let i = 0; i < event.tableCount; i++) {
            const img = images.get(event.tables[i] ?? -1);
            if (img?.kind === "rows") {
              for (const b of img.batches) if (b.count > maxRows) maxRows = b.count;
            }
          }
          evaluator = this.engine.createGateEvaluator(maxRows, {
            allocate: (bytes: number): boolean => {
              if (bytes <= 0) return true;
              if (scratchHeld + bytes > GATE_EVAL_SCRATCH_LIMIT) return false;
              if (!this.#cache.charge(bytes, true)) return false;
              scratchHeld += bytes;
              return true;
            },
            free: (bytes: number): void => {
              if (bytes <= 0) return;
              const release = Math.min(bytes, scratchHeld);
              scratchHeld -= release;
              if (release > 0) this.#cache.release(release);
            },
          });
          return evaluator;
        };
        const closeEvaluator = (): void => {
          evaluator?.close();
          evaluator = null;
          if (scratchHeld > 0) {
            this.#cache.release(scratchHeld);
            scratchHeld = 0;
          }
        };
        try {
          for (const entry of affected) {
            const gate = entry.gate;
            const eligible =
              gate !== null &&
              !entry.errored &&
              !entry.failed &&
              !this.#refused.has(entry) &&
              entry.delivered &&
              entry.fingerprint !== null &&
              !entry.running &&
              !entry.finished &&
              entry.waiting === null &&
              !entry.dirty;
            if (eligible && ensureEvaluator()?.canSkip(gate, event) === true) {
              entry.acknowledgedLsn = Math.max(entry.acknowledgedLsn ?? -1, event.lsn);
              if (entry.sentLsn !== null) entry.sentLsn = Math.max(entry.sentLsn, event.lsn);
              this.#recordSkip(gate.shape);
            } else {
              this.#dirty(entry);
              this.#recordRun(gate?.shape ?? "alwaysRun");
            }
          }
        } finally {
          closeEvaluator();
        }
      }
    }
    this.#schedule(true);
  }
  /** Refused queries run again: soon at first, then with the poll. */
  #retryRefused(): void {
    this.#full = Infinity;
    if (this.#refused.size === 0) this.#retryMs = RETRY_MS;
    // They are out of date since before: the wait counts.
    for (const entry of this.#refused) {
      entry.dirty = true;
      this.#enqueue(entry);
    }
    this.#refused.clear();
    this.#schedule(true);
  }
  /** Memory of the live share came back. */
  #roomBack(): void {
    if (this.#full < Infinity) this.#retryRefused();
    else this.#schedule(true);
  }
  /** `entry` was refused memory that will come back: it runs again soon, and fewer at once do. */
  #refuse(entry: Entry): void {
    this.#refused.add(entry);
    this.#width = Math.max(1, Math.min(this.#width, this.#places.size + 1) >> 1);
    if (this.#closed || this.#retryTimer !== null) return;
    this.#retryTimer = setTimeout(() => {
      this.#retryTimer = null;
      this.#retryRefused();
    }, this.#retryMs);
    (this.#retryTimer as unknown as { unref?: () => void }).unref?.();
    this.#retryMs = Math.min(RETRY_MAX_MS, this.#retryMs * 2);
  }
  /** Puts `entry` in the queue if it waits for a place now. */
  #enqueue(entry: Entry): void {
    if (entry.queued || !this.#ready(entry)) return;
    const queue = this.#queue,
      order = entry.startOrder;
    let low = 0,
      high = queue.length;
    while (low < high) {
      const middle = (low + high) >>> 1;
      if ((queue[middle]?.startOrder ?? 0) <= order) low = middle + 1;
      else high = middle;
    }
    queue.splice(low, 0, entry);
    entry.queued = true;
  }
  #dirty(entry: Entry): void {
    entry.invalidate();
    this.#enqueue(entry);
  }
  /**
   * Whether `entry` waits for a place. Not while its result would show key changes that its
   * connection has no room for yet.
   */
  #ready(entry: Entry): boolean {
    return (
      entry.dirty &&
      entry.waiting === null &&
      !entry.closed &&
      !entry.running &&
      !entry.finished &&
      entry.keys()?.waits !== true
    );
  }
  /** Starts what is out of date, in a later microtask or, for a burst of requests, a later task. */
  #schedule(immediate = false): void {
    if (this.#closed || this.#microScheduled) return;
    if (!immediate) {
      if (this.#cancelScheduledTask !== null) return;
      this.#cancelScheduledTask = scheduleTurnTask(() => {
        this.#cancelScheduledTask = null;
        this.#schedule(true);
      });
      return;
    }
    this.#cancelScheduledTask?.();
    this.#cancelScheduledTask = null;
    this.#microScheduled = true;
    void Promise.resolve().then(() => {
      this.#microScheduled = false;
      this.#start();
    });
  }
  /**
   * What a query that ran since the start would have had to itself, in milliseconds: those that run
   * at once share the time. A quick query beside dear ones stays known as quick.
   */
  #share(): number {
    const now = performance.now();
    this.#shared += (now - this.#sharedAt) / Math.max(1, this.#places.size);
    this.#sharedAt = now;
    return this.#shared;
  }
  /** Gives the free places to the queries that wait, and sends what need not wait any more. */
  #start(): void {
    while (!this.#closed && this.#places.size < this.#width) {
      const place = this.#next();
      if (place === null) break;
      this.#share();
      this.#places.add(place);
      place.entry.running = true;
      this.#started(this.#run(place));
    }
    this.#sendFinished();
  }
  #started(run: Promise<void>): void {
    this.#runs.add(run);
    void run.finally(() => this.#runs.delete(run));
  }
  /** The next query to run, or null when none may start beside those that run. */
  #next(): Place | null {
    const queue = this.#queue;
    const usable = Math.max(0, this.governor.capBytes - this.governor.reserveBytes);
    let expected = 0,
      quick = 0;
    for (const place of this.#places) {
      expected += Math.max(0, place.estimate - place.observed);
      quick += Number(place.entry.quick);
    }
    const free = usable - this.governor.usedBytes - expected;
    // The last place is only for a quick query, unless one has it.
    const last = this.#width > 1 && quick === 0 && this.#places.size === this.#width - 1;
    for (let at = 0; at < queue.length; at++) {
      const entry = queue[at];
      if (entry === undefined || !this.#ready(entry)) {
        queue.splice(at--, 1);
        if (entry !== undefined) entry.queued = false;
        continue;
      }
      if ((last && !entry.quick) || entry.resultBytes >= this.#full) continue;
      const estimate = this.#estimate(entry, usable);
      // Memory stays free for writes and for the fixed buffers that a plan admits only later. A
      // quick query leaves less of it: it gives its own back soon.
      const floor = entry.quick
        ? Math.min(estimate, Math.floor(usable * 0.1))
        : Math.max(estimate, Math.floor(usable * 0.3));
      if (this.#places.size === 0 || free >= floor) {
        queue.splice(at, 1);
        entry.queued = false;
        return {
          entry,
          estimate,
          observed: 0,
          started: 0,
          room: 0,
          bytes: 0,
          since: entry.since,
          quiet:
            this.#places.size === 0 &&
            this.governor.progressStamp === this.#restStamp &&
            (this.governor.callerHeldBytes ?? 0) === 0 &&
            this.#used === LIVE_RUNTIME_BASE_BYTES + this.#totals.pinned,
        };
      }
      // Smaller ones go before it only for as long as it would run.
      if (performance.now() >= entry.since + (entry.cost ?? 0)) return null;
    }
    return null;
  }
  #estimate(entry: Entry, usable: number): number {
    if (entry.estimatedBytes > 0) return entry.estimatedBytes;
    return Math.min(4 << 20, Math.max(1 << 20, Math.floor(usable * 0.04)));
  }
  #dependencies(entry: Entry, plan: PlannedStatement, reuseIfSame = false): void {
    // Keep the old index intact if admission refuses the replacement.
    const tables = this.engine.readSet(plan);
    if (
      reuseIfSame &&
      tables.length === entry.tables.length &&
      tables.every((id, i) => id === entry.tables[i])
    ) {
      entry.dependenciesKnown = true;
      return;
    }
    const bytes = 256 * tables.length;
    this.#charge(bytes, "live dependency index", entry.metadata);
    if (entry.closed) {
      this.#free(bytes);
      return;
    }
    for (const table of entry.tables) {
      const bucket = this.#byTable.get(table);
      bucket?.delete(entry);
      if (bucket?.size === 0) this.#byTable.delete(table);
    }
    // Charge the complete new dependency index before allocating, including overlap.
    try {
      entry.tables = [...tables];
      for (const table of entry.tables) {
        let bucket = this.#byTable.get(table);
        if (bucket === undefined) {
          bucket = new Set();
          this.#byTable.set(table, bucket);
        }
        bucket.add(entry);
      }
    } catch (error) {
      this.#free(bytes);
      throw error;
    }
    this.#clearGate(entry);
    this.#free(entry.dependencyBytes);
    entry.dependencyBytes = bytes;
    entry.dependenciesKnown = true;
  }
  #clearDependencies(entry: Entry): void {
    for (const table of entry.tables) {
      const bucket = this.#byTable.get(table);
      bucket?.delete(entry);
      if (bucket?.size === 0) this.#byTable.delete(table);
    }
    entry.tables = EMPTY_CAPTURE;
    const depBytes = entry.dependencyBytes;
    if (depBytes > 0) {
      entry.dependencyBytes = 0;
      this.#free(depBytes);
    }
  }
  /** `alone`: the refused run had the memory to itself. */
  #prepareFailure(entry: Entry, error: unknown, alone = false): void {
    if (entry.closed) return;
    if (entry.waiting !== null) {
      entry.dirty = true;
      return;
    }
    // Memory that other work holds comes back: the query runs again soon. A subscriber with a
    // result keeps it; one without hears of it only if that goes on (`LIVE_REFUSAL_GRACE_MS`).
    const now = performance.now();
    if (!(error instanceof MemoryAdmissionError) || error.overCap || !alone)
      entry.aloneSince = null;
    else {
      entry.aloneSince ??= now;
      if (now - entry.aloneSince >= LIVE_REFUSAL_GRACE_MS) {
        error = deterministicAdmissionError(
          error.label,
          error.bytes,
          Math.min(error.capacity, error.bytes - 1),
          "does not fit with nothing else running: select fewer rows or columns, or raise memoryLimitBytes",
        );
        entry.aloneSince = null;
      }
    }
    if (error instanceof MemoryAdmissionError && !error.overCap) {
      this.#refuse(entry);
      if (entry.delivered) return;
      entry.refusedSince ??= now;
      if (entry.refusalReported || now - entry.refusedSince < LIVE_REFUSAL_GRACE_MS) return;
      entry.refusalReported = true;
    }
    // Admission can reenter close(). Keep the prepaid scratch alive until preparation returns.
    const running = entry.running;
    entry.running = true;
    const previous = entry.failureBytes;
    const largest = this.#limit - LIVE_RUNTIME_BASE_BYTES - entry.metadata;
    let waits = false;
    entry.failure = null;
    entry.failureBytes = 0;
    entry.failed = false;
    let bytes = 0;
    try {
      this.#freeError(entry, previous);
      const prepared = prepareLiveError(forRequest(error, "none"), (wanted) => {
        if (entry.closed) return false;
        const charged = this.#chargeError(entry, wanted);
        // One too large for the live share itself is replaced by a short one.
        waits = charged === null && wanted <= largest;
        bytes = charged ?? 0;
        return charged !== null;
      });
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- diagnostic admission can close the entry reentrantly.
      if (entry.closed) this.#freeError(entry, bytes);
      // The query runs again and its error then has another chance to be heard.
      else if (waits as boolean) {
        this.#refuse(entry);
        entry.refusalReported = false;
      } else {
        entry.failure = prepared;
        entry.failureBytes = bytes;
        entry.failed = true;
      }
    } finally {
      entry.running = running;
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- admission callbacks may have closed this entry.
      if (entry.closed && !entry.running) this.#retire(entry);
    }
  }
  #emitFailure(entry: Entry): void {
    if (entry.closed || entry.waiting !== null || entry.failure === null) return;
    const error = entry.failure;
    entry.failure = null;
    entry.failed = false;
    entry.cloneBytes = entry.failureBytes;
    entry.failureBytes = 0;
    const version = ++this.#version;
    entry.waiting = version;
    entry.waitingResult = false;
    entry.errored = true;
    entry.sentAt = performance.now();
    try {
      entry.error(error, version);
    } catch {
      // A direct consumer can ACK or close reentrantly, then throw.
      if (entry.waiting === version) {
        entry.waiting = null;
        const bytes = entry.cloneBytes;
        entry.cloneBytes = 0;
        this.#freeError(entry, bytes);
      }
    }
  }
  /** A run ended: a first result goes out at once, a changed one with its round. */
  #finish(entry: Entry): void {
    const late = entry.missed;
    entry.missed = false;
    if (entry.stage === null && !entry.failed) return;
    if (!entry.delivered) {
      if (entry.failed) this.#emitFailure(entry);
      else this.#publish(entry);
      return;
    }
    entry.finished = true;
    if (this.#finished.push(entry) === 1) {
      this.#finishedAt = performance.now();
      this.#late = late;
    } else this.#late &&= late;
  }
  /** Sends the finished results in one turn, unless the rest of their round will end soon. */
  #sendFinished(): void {
    if (this.#finished.length === 0) {
      this.#freeCopy();
      return;
    }
    const left = this.#finishedAt + LIVE_TOGETHER_MS - performance.now();
    if (left > 0 && this.#full === Infinity && !this.#closed && this.#roundGoesOn()) {
      this.#sendTimer ??= setTimeout(() => {
        this.#sendTimer = null;
        this.#sendFinished();
      }, left);
      return;
    }
    if (this.#sendTimer !== null) clearTimeout(this.#sendTimer);
    this.#sendTimer = null;
    const finished = this.#finished;
    this.#finished = [];
    for (const [entry] of this.#round(0)) entry.missed = true;
    // From the last one back: which results are followed by one for the same subscriber.
    const peers = new Set<unknown>(),
      follows = finished.map(() => false);
    for (let at = finished.length - 1; at >= 0; at--) {
      const entry = finished[at];
      if (entry === undefined) continue;
      entry.finished = false;
      if (entry.closed || entry.stage === null) continue;
      follows[at] = peers.has(entry.peer);
      peers.add(entry.peer);
    }
    for (const [at, entry] of finished.entries()) this.#publish(entry, follows[at]);
    for (const entry of finished) {
      if (entry.failed) this.#emitFailure(entry);
      this.#enqueue(entry);
    }
    this.#freeCopy();
  }
  /**
   * Whether a shown query still runs, or waits for a place, that was out of date before the first
   * of the finished results was there. One that takes far longer than the window, by its last run,
   * is not waited for.
   */
  #roundGoesOn(): boolean {
    const now = this.#share();
    for (const [entry, ran] of this.#round(now))
      if ((entry.cost ?? 0) - ran <= 2 * LIVE_TOGETHER_MS) return true;
    return false;
  }
  /** The shown queries still to come in the round of the finished results, and how long they ran. */
  *#round(now: number): Iterable<readonly [Entry, number]> {
    const inRound = (entry: Entry, since: number) =>
      entry.delivered && (this.#late || !entry.missed) && since <= this.#finishedAt;
    for (const { entry, since, started } of this.#places)
      if (inRound(entry, since)) yield [entry, now - started];
    for (const entry of this.#queue)
      if (this.#ready(entry) && inRound(entry, entry.since)) yield [entry, 0];
  }
  /** Gives the room for the copy back, unless a run just ended whose result is not sent yet. */
  #freeCopy(): void {
    for (const { entry } of this.#places) if (entry.stage !== null) return;
    this.#free(this.#copyBytes);
    this.#copyBytes = 0;
  }
  /**
   * Sends a finished result. It asks for no memory, so it cannot be refused: its run already took
   * the room for the copy, and this result's own charge pays for that copy from here on.
   */
  #publish(entry: Entry, more = false): void {
    const result = entry.stage;
    if (result === null) return;
    const { stageBytes, cloneBytes } = entry;
    entry.stage = null;
    entry.stageBytes = 0;
    entry.admitted();
    entry.sentLsn = result.lsn;
    entry.waiting = result.version;
    entry.waitingResult = true;
    entry.sentAt = performance.now();
    try {
      entry.deliver(result, more);
    } catch (error) {
      // A direct consumer can acknowledge or close before it throws.
      if (entry.waiting === result.version) {
        entry.waiting = null;
        entry.waitingResult = false;
        entry.fingerprint = null;
        // Nothing is left of it once the query closed.
        this.#free(entry.cloneBytes);
        entry.cloneBytes = 0;
        this.#prepareFailure(entry, error);
        this.#emitFailure(entry);
      }
    } finally {
      this.#free(stageBytes - cloneBytes);
    }
  }
  /** One run of a query, from its snapshot to its result. */
  async #run(place: Place): Promise<void> {
    const { entry } = place;
    place.started = this.#shared;
    try {
      const durable = this.engine.durable(this.feed.probe());
      if (durable !== null)
        await durable.catch((error: unknown) => {
          // Full storage refused that commit: it does not exist, and what does stays readable
          // (access/write-path.ts "Full storage"). The pin below takes the committed state.
          if (!(error instanceof StoreQuotaError)) throw error;
        });
      if (this.#plan(entry)) await this.#execute(place);
      const cost = this.#share() - place.started;
      // The first run also plans, and reads what is not in memory yet: it does not make a query dear.
      entry.cost = entry.cost === null ? Math.min(cost, DEAR_MS) : cost;
    } catch (error) {
      this.#prepareFailure(entry, error);
    } finally {
      entry.session?.close();
      entry.session = null;
      entry.plan = null;
      this.#share();
      this.#places.delete(place);
      entry.running = false;
      if (this.#refused.has(entry)) entry.since = Math.min(entry.since, place.since);
      else {
        this.#width = Math.min(MAX_WIDTH, this.#width + 1);
        this.#full = Infinity;
      }
      if (entry.closed) this.#retire(entry);
      else this.#finish(entry);
      this.#enqueue(entry);
      this.#start();
      // In a later task: the run's own memory is back by then.
      if (this.#places.size === 0 && this.#refused.size > 0)
        scheduleTurnTask(() => {
          if (this.#places.size === 0) this.#restStamp = this.governor.progressStamp ?? null;
        });
    }
  }
  /** Pins the committed state and plans the query for it; false when there is nothing to run. */
  #plan(entry: Entry): boolean {
    if (entry.closed || this.#closed) return false;
    // A commit from here on is not in this run: it marks the query again.
    entry.dirty = false;
    try {
      const session = this.engine.openSession("live", 0, `live:${String(++this.#id)}`);
      entry.session = session;
      entry.ready = session.begin(true, entry.abort.signal);
      void entry.ready.catch(() => undefined);
      // A read-only transaction takes its snapshot at its first statement, which runs after an
      // await (`#execute`): pin it here, so the plan is lowered at its snapshot's catalog. Always
      // plan through the engine's governor-accounted PlanCache (never retain an unbudgeted plan on
      // Entry).
      session.pinSnapshot();
      const hadKnownDeps = entry.dependenciesKnown;
      entry.dependenciesKnown = false;
      entry.plan = session.plan(entry.sql);
      if (entry.plan.kind !== "query") throw new TypeError("Live queries require SELECT");
      entry.planError = false;
      this.#dependencies(entry, entry.plan, hadKnownDeps);
      return !entry.failed;
    } catch (error) {
      const sqlState = (error as { sqlState?: unknown } | null)?.sqlState;
      entry.planError = typeof sqlState === "string" && sqlState.startsWith("42");
      if (entry.planError) {
        this.#clearDependencies(entry);
        this.#clearGate(entry);
      }
      this.#prepareFailure(entry, error);
      return false;
    }
  }
  async #execute(place: Place): Promise<void> {
    const { entry } = place;
    const { session, plan } = entry;
    if (session === null || plan === null) return;
    await entry.ready;
    const usedBefore = this.governor.usedBytes;
    const own = () => entry.metadata + entry.dependencyBytes + entry.gateBytes;
    const alone = () => this.#limit - LIVE_RUNTIME_BASE_BYTES - own();
    const take = (more: number, label: string): void => {
      place.bytes += more;
      if (place.bytes <= place.room) return;
      try {
        this.#charge(place.bytes - place.room, label, own() + place.room);
      } catch (error) {
        refusal = error;
        throw error;
      }
      place.room = place.bytes;
    };
    const giveBack = (): void => {
      const { room } = place;
      place.room = place.bytes = 0;
      this.#free(room);
    };
    let run: ReturnType<EngineSession["run"]> | null = null,
      squeezed = false,
      refusal: unknown = null;
    const size = new ResultSize();
    // The next run sets aside some more than that: its frames may be cut differently.
    const learn = (): void => {
      entry.resultBytes = size.bytes + (size.bytes >> 3);
    };
    try {
      // Room for the result first: without it the query would run for nothing. Never more than can
      // be free, beside what the open queries keep whether they run or not: it would wait for good.
      const free = this.#limit - LIVE_RUNTIME_BASE_BYTES - this.#totals.pinned;
      const wanted = Math.max(0, Math.min(entry.resultBytes, free));
      try {
        this.#charge(wanted, "live query result", own());
      } catch (error) {
        this.#full = Math.min(this.#full, wanted);
        throw error;
      }
      place.room = wanted;
      let nextGate: LiveQueryGate | null | undefined;
      run = session.run(plan, entry.params, {
        signal: entry.abort.signal,
        request: null,
        windowBytes: LIVE_FRAME_BYTES,
        frameRows: null,
        onLiveGate: (gate) => {
          nextGate = gate;
        },
      });
      // Observe the rejection while draining the stream; it may fail before next().
      void run.done.catch(() => undefined);
      void run.cleaned?.catch(() => undefined);
      const observe = () => {
        place.observed = Math.max(place.observed, this.governor.usedBytes - usedBefore);
        entry.estimatedBytes = Math.max(entry.estimatedBytes, place.observed);
      };
      observe();
      const frames: FramePayload[] = [];
      const transfer: ArrayBuffer[] = [];
      const fingerprinter = new LiveFingerprinter(plan.columns);
      let left: Left | undefined;
      for (;;) {
        const frame = await run.results.next();
        observe();
        if (frame === null) break;
        try {
          const durable = this.engine.durable(frame.requiresLsn);
          if (durable !== null) await durable;
          entry.abort.signal.throwIfAborted();
          const more = size.add(frame);
          squeezed ||= this.governor.canAdmitNow?.(0, false) === false;
          if (left !== undefined) {
            // Not while others wait for the memory that this run takes.
            if (squeezed) throw refusal;
            if (size.bytes > this.governor.capBytes) break;
            continue;
          }
          // The result keeps the frame's buffers and pays for them itself. The memory they were
          // made in goes back to the execution, which was admitted with just enough to make the
          // next frame.
          try {
            take(more, "live result frame");
          } catch (error) {
            if (squeezed || !(error instanceof MemoryAdmissionError)) throw error;
            // The rest is only counted: the next run then waits for the room it needs, or the error
            // says how much that is. Up to the whole memory: a query may have no end.
            left = this.#left(place.room);
            frames.length = transfer.length = 0;
            giveBack();
            continue;
          }
          frames.push(frame.payload);
          for (const buffer of frame.transfer) transfer.push(buffer);
          fingerprinter.add(frame.payload);
        } finally {
          frame.release();
        }
      }
      if (left !== undefined) {
        learn();
        throw this.#refusal("live query result", size.bytes, own(), left);
      }
      await run.done;
      await run.cleaned;
      if (nextGate !== undefined) this.#setGate(entry, nextGate);
      const snapshotLsn = session.snapshotLsn ?? this.feed.probe();
      // 0-row results skip per-frame durability checks above; ensure the pinned snapshot is
      // durable before publishing an empty result.
      if (frames.length === 0) {
        const snapshotDurable = this.engine.durable(snapshotLsn);
        if (snapshotDurable !== null) await snapshotDurable;
        entry.abort.signal.throwIfAborted();
      }
      const keysThrough = (await session.lastKeyChange?.()) ?? 0;
      const history = this.feed.rekeysSince(entry.acknowledgedLsn ?? -1, snapshotLsn);
      // The records belong to the feed, which may drop them while this result still names them.
      take(1024 + keyChangeBytes(history.rekeys), "live result history");
      const fingerprint = fingerprinter.digest();
      // Nobody needs to hear of a result that stays, whatever rows were written, removed or given
      // other keys for it. The next result shows those key changes too (`keysThrough`), and the
      // connection's stream tells them anyway.
      if (!entry.errored && sameFingerprint(entry.fingerprint, fingerprint)) {
        entry.admitted();
        entry.acknowledgedLsn = Math.max(entry.acknowledgedLsn ?? -1, snapshotLsn);
        learn();
        giveBack();
        return;
      }
      // The key changes it shows go before it. Without room for them it is dropped, and its query
      // runs again when the stream goes on.
      if ((await entry.keys()?.sent(keysThrough)) === false) {
        entry.dirty = true;
        learn();
        giveBack();
        // The room that this run gives back may be what the stream lacked.
        entry.keys()?.poke();
        return;
      }
      entry.abort.signal.throwIfAborted();
      const result: LiveDelivery = {
        version: ++this.#version,
        lsn: snapshotLsn,
        ...history,
        keysThrough,
        columns: plan.columns,
        frames,
        transfer,
      };
      // Everything that sending it takes, so that it cannot be refused any more: the copy that
      // stays until the acknowledgement replaces this charge, and what does not move exists twice
      // while it is made.
      const cloneBytes = valueBytes({ ...result, transfer: null });
      if (cloneBytes > place.bytes) take(cloneBytes - place.bytes, "live query result");
      // What was set aside and not used may be all there is for the copy.
      const spare = place.room - place.bytes;
      place.room = place.bytes;
      this.#free(spare);
      let copied = cloneBytes;
      for (const buffer of transfer)
        if (buffer.byteLength >= LIVE_MOVED_BYTES) copied -= buffer.byteLength;
      if (copied > this.#copyBytes) {
        // Over the live share if need be: it is short-lived, and smaller than the result.
        const more = copied - this.#copyBytes;
        if (this.#cache.charge(more, true)) this.#used += more;
        else throw (refusal = this.#refusal("live query result", more, own() + place.room));
        this.#copyBytes = copied;
      }
      learn();
      if (entry.closed) {
        giveBack();
        return;
      }
      entry.stage = result;
      entry.stageBytes = place.bytes;
      entry.cloneBytes = cloneBytes;
      entry.fingerprint = fingerprint;
      // The finished result has the charge now.
      place.room = place.bytes = 0;
    } catch (failure) {
      let error: unknown = failure;
      // That a result fits nowhere is only known from a run that could make full frames.
      if (
        error === refusal &&
        error instanceof MemoryAdmissionError &&
        error.overCap &&
        (squeezed || size.bytes <= alone())
      )
        error = new MemoryAdmissionError(
          error.label,
          error.bytes,
          error.capacity,
          "needs memory that waiting statements ask for: it runs again",
        );
      this.#prepareFailure(entry, error, place.quiet && this.#places.size === 1);
      run?.results.cancel();
      await run?.done.catch(() => undefined);
      await run?.cleaned?.catch(() => undefined);
      giveBack();
    }
  }
  #retire(entry: Entry): void {
    if (entry.retired) return;
    entry.retired = true;
    entry.params = EMPTY_CAPTURE;
    entry.failure = null;
    const failureBytes = entry.failureBytes;
    entry.failureBytes = 0;
    this.#freeError(entry, failureBytes);
    // A result that was not sent has no copy yet: `stageBytes` covers it.
    if (entry.stage === null) this.#free(entry.cloneBytes);
    entry.cloneBytes = 0;
    this.#clearGate(entry);
    this.#free(entry.dependencyBytes);
    entry.dependencyBytes = 0;
    entry.tables = EMPTY_CAPTURE;
    entry.stage = null;
    this.#free(entry.stageBytes);
    entry.stageBytes = 0;
    this.#free(entry.metadata);
  }
  #closeEntry(entry: Entry): void {
    if (entry.closed) return;
    entry.closed = true;
    this.#entries.delete(entry);
    entry.detach();
    this.#clearGate(entry);
    for (const table of entry.tables) {
      const bucket = this.#byTable.get(table);
      bucket?.delete(entry);
      if (bucket?.size === 0) this.#byTable.delete(table);
    }
    entry.abort.abort(new Error("Live query closed"));
    this.#refused.delete(entry);
    if (!entry.running) this.#retire(entry);
    this.#roomBack();
  }
  close(): Promise<void> {
    const ended = () => Promise.all(this.#runs).then(() => undefined);
    if (this.#closed) return ended();
    this.#closed = true;
    this.#cancelScheduledTask?.();
    this.#cancelScheduledTask = null;
    clearInterval(this.#poll);
    if (this.#retryTimer !== null) clearTimeout(this.#retryTimer);
    this.#retryTimer = null;
    this.#stop();
    this.#unregisterLifetime?.();
    this.#unregisterLifetime = null;
    for (const entry of this.#entries) this.#closeEntry(entry);
    for (const stream of this.#keyStreams) stream.close();
    this.#sendFinished();
    this.#free(LIVE_RUNTIME_BASE_BYTES);
    // Running cleanup still owns cache charges; unregister only removes eviction callbacks.
    this.#cache.unregister?.();
    return ended();
  }
}
