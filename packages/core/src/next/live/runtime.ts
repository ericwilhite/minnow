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
 * The room for a result is admitted together with the memory of its plan (`ResultRoom`).
 *
 * **Refusals.** A query that was refused memory runs again soon, and by then it knows the size of
 * its result. After `TRIES_BESIDE` refusals it waits for its turn to run with no other live query
 * beside it, at most `TRIES_ALONE` times. Then its subscriber gets the error, beside the rows it may
 * have, and the query rests until its data change or more memory is free (`#short`). So every
 * change costs a bounded number of runs, and no subscriber is late without hearing of it.
 */
import { ownedController } from "../signals.js";
import { CHANGE_LISTENER_BYTES, type ChangeFeed, type CommittedChange } from "../access/changes.js";
import { keyChangeBytes, type KeyChangeRun } from "../access/key-changes.js";
import { forwardsOf } from "../access/key-forwards.js";
import {
  MemoryAdmissionError,
  stringBytes,
  type Grant,
  type MemoryGovernor,
} from "../memory/governor.js";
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
import { taskClock } from "../task.js";
import { prepareLiveError } from "./errors.js";
import { KeptFrames } from "./join-frames.js";
import { KeyStream, type KeyStreamPeer } from "./key-stream.js";
import { LIVE_FRAME_BYTES, ResultSize, valueBytes } from "./result-size.js";
import { tightFrame } from "./tight-frame.js";
import { LiveFingerprinter, sameFingerprint, type LiveFingerprint } from "./fingerprint.js";
import {
  LIVE_ERROR_ROOM_BYTES,
  LIVE_ERROR_SCRATCH_BYTES,
  LIVE_HELD_MS,
  LIVE_MOVED_BYTES,
  LIVE_PROBE_MS,
  LIVE_IN_LINE_MS,
  LIVE_PASSED_RUNS,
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
  /** The subscribers that have open subscriptions. */
  readonly peers = new Map<unknown, Peer>();
}

/** One subscriber with open subscriptions: a tab. */
interface Peer {
  open: number;
  /** When it was last heard of. */
  heardAt: number;
  /** While it does not answer: when the next result is due that finds out whether it does. */
  quietUntil: number | null;
}

/** A connection's key stream: its record, and the views it reads. */
const KEY_STREAM_BYTES = 4096;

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
  /** The newest commit the runtime had heard of when something last marked it out of date. */
  changedLsn = 0;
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
  /** It has shown a result. */
  delivered = false;
  /** True only when the subscriber's shown rows belong to the last checked commit (never while resting with an error or old rows). */
  current = false;
  /** Refused runs since the last that was not, and how many of the last ones had no other beside. */
  tries = 0;
  alone = 0;
  /** Its result alone is larger than the live share, by its last run. */
  over = false;
  /** Until then (`performance.now()`) it does not run, whatever changes. */
  restsUntil = 0;
  /** How often it ran again for memory that came back, and was refused all the same. */
  woken = 0;
  /** When the refusals began (`performance.now()`). */
  refusedSince: number | null = null;
  /** The runs of all queries until then. */
  refusedAfter = 0;
  /**
   * What the subscriber was told about them, once each: it did not get its turn, the memory may come
   * back, or never will.
   */
  told: "in line" | "waits" | "never" | null = null;
  sentAt = 0;
  acknowledgedLsn: number | null = null;
  /** The snapshot of the last result sent, and what is left of that result here. */
  sentLsn: number | null = null;
  /** The gate was cleared since the run was planned: the one that the run brings is no longer right. */
  gateVoid = false;
  fingerprint: LiveFingerprint | null = null;
  /** A finished result, until it is sent. */
  stage: LiveDelivery | null = null;
  failure: WireError | null = null;
  failed = false;
  session: EngineSession | null = null;
  plan: PlannedStatement | null = null;
  gate: LiveQueryGate | null = null;
  unwatchGate: (() => void) | null = null;
  /** The memory that a run of it takes, about. */
  estimatedBytes = 0;
  /** The least that a row of a result too large took when it was last measured, or 0. */
  rowBytes = 0;
  /** Runs since then that ended at the number of rows. */
  judged = 0;
  /** The newest commit that the run which measured `rowBytes` saw: a schema change makes it void. */
  measuredLsn = 0;
  /** Tries since it rests that nothing asked for. */
  unasked = 0;
  /** What its last result took, also one that was refused: set aside before it runs. */
  resultBytes = FIRST_RESULT_BYTES;
  /** What its frames took when there was no memory to join them, or 0. */
  apartBytes = 0;
  /** Extra scratch above `JOINING_BYTES` for one joined frame's wrappers and validity bitmaps. */
  joiningOverhead = 0;
  /** What of it sending copies. */
  copiedBytes = 0;
  /** What its last run took in milliseconds of its own (`LiveRuntime.#share`); null before one. */
  cost: number | null = null;
  /** What a finished result holds until it is sent. */
  stageBytes = 0;
  /** The sent copy, until it is acknowledged: at most `stageBytes`, which covers it before. */
  cloneBytes = 0;
  /** The version its subscriber has not acknowledged, and whether that is a result or an error. */
  waiting: number | null = null;
  waitingResult = false;

  readonly tab: Peer;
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
    this.tab = totals.peers.get(peer) ?? { open: 0, heardAt: 0, quietUntil: null };
  }

  /** What it keeps until it closes. */
  get pinned(): number {
    return this.metadata + this.#dependencyBytes + this.#failureBytes + this.#gateBytes;
  }
  /** What there is beside its result even when nothing else is open, as is its connection's stream. */
  get own(): number {
    return (
      this.metadata +
      this.#dependencyBytes +
      this.#gateBytes +
      (this.keys() === null ? 0 : KEY_STREAM_BYTES)
    );
  }
  /** Runs `apply` with this entry's share of the totals taken out and put back after. */
  #moving(apply: () => void): void {
    if (!this.#attached) {
      apply();
      return;
    }
    const totals = this.totals;
    totals.pinned -= this.pinned;
    apply();
    totals.pinned += this.pinned;
  }

  /**
   * The room to set aside before it runs. One that was too large is only counted at first: it takes
   * nothing from the others until it is known to fit.
   */
  get wanted(): number {
    return this.over ? 0 : this.resultBytes;
  }
  get resting(): boolean {
    return this.restsUntil > 0 && performance.now() < this.restsUntil;
  }
  /** Its rows may be out of date, from the first change its next run will see. */
  invalidate(): void {
    this.current = false;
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

  /**
   * A run of it ended, and `bytes` more were in use at some time meanwhile. That is too little when
   * others gave some back, and then too many run at once. So the estimate goes down slowly.
   */
  learn(bytes: number): void {
    this.estimatedBytes = Math.max(Math.floor(this.estimatedBytes * 0.95), bytes);
  }

  /** A run had the memory it needed, or it is to start at once: refusals count from anew. */
  admitted(): void {
    this.tries = this.alone = this.woken = this.restsUntil = 0;
    this.over = false;
    this.rowBytes = this.judged = this.unasked = 0;
    this.refusedSince = null;
    this.told = null;
  }

  /** Counts this entry in the totals: it joined the runtime's set. */
  attach(): void {
    if (this.#attached) return;
    this.#attached = true;
    this.totals.pinned += this.pinned;
    this.tab.open++;
    this.totals.peers.set(this.peer, this.tab);
    if (!this.#dependenciesKnown) this.totals.unknown.add(this);
  }
  /** Stops counting this entry: it left the runtime's set. */
  detach(): void {
    if (!this.#attached) return;
    this.totals.pinned -= this.pinned;
    if (--this.tab.open === 0) this.totals.peers.delete(this.peer);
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
/** So often a query is refused beside others before it runs alone, and so often it then does. */
const TRIES_BESIDE = 2;
const TRIES_ALONE = 3;
/** What joining small frames takes at most while both they and the joined one exist, about. */
const JOINING_BYTES = 2 * LIVE_FRAME_BYTES;
/** Less than this comes and goes with every small statement: no reason to run again. */
const LITTLE_BYTES = 512 * 1024;
/** After this long a query that other work left no memory runs again, if any came back or not. */
const REST_MS = 2_000;
/**
 * After such a try none of the slow ones tries for so many times what it took: a fifth of the time
 * at most.
 */
const REST_TRIES = 4;
const REST_TRIES_MAX_MS = 30_000;
/**
 * A query whose result can never fit rests so many times as long as its run took, within these
 * bounds: it takes a tenth of the time at most, however often its tables change. The rest ends
 * early when one of its tables lost this part of its rows, or the schema changed, for the result may
 * fit then. Without a change of its tables it rests twice as long each time, up to a minute.
 */
const REST_RUNS = 10;
const REST_MAX_MS = 600_000;
const REST_UNASKED_MS = 60_000;
const FEWER_ROWS = 1 / 8;
/** So often its size is judged by the number of its rows before it is measured again. */
const JUDGED_RUNS = 3;

/** One run's place among those that run at once. */
interface Place {
  readonly entry: Entry;
  /** The memory it is expected to take, and the most it was seen to take. */
  readonly estimate: number;
  observed: number;
  /** The shared clock (`#share`) when it started. */
  started: number;
  /** When it started (`performance.now()`). */
  readonly at: number;
  /** What was free then (`#unused`). */
  readonly free: number;
  /** The rows of its tables as it began: those lost meanwhile are lost for its result too. */
  rows: readonly number[] | null;
  /** The newest commit in its snapshot. */
  lsn: number;
  /** Since when its subscriber's rows may have been out of date. */
  readonly since: number;
  /** No other live query runs beside it. */
  readonly alone: boolean;
  /** Bytes of the live share set aside for its result, and those the result has taken so far. */
  room: number;
  bytes: number;
  /** The memory asked for with its plan, its join scratch allowance, that grant, and what was taken beside it. */
  asked: number;
  readonly joining: number;
  grant: Grant | null;
  charged: number;
  /** The first rows of its result came. */
  seen: boolean;
  /** It waits until a commit that it read is stored. */
  stores: boolean;
  /** Its small frames could not be joined: that takes some memory for a moment. */
  cramped: boolean;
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
  /** The newest of them that may have changed the schema. */
  #schemaLsn = 0;
  #cancelScheduledTask: (() => void) | null = null;
  #microScheduled = false;
  /** The runs that have a place, and every run, a key stream's too, until its cleanup is done. */
  readonly #places = new Set<Place>();
  /** What was in use before the first of them started. */
  #usedBefore = 0;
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
  /**
   * Queries that rest after their last try: the bytes they missed, and what was free before it,
   * without any run (`#unused`). They run again once that much more is free. When other work had the memory
   * (`waits`) they also do when their data change, and after a while (`again`), one at a time: what
   * they missed is an estimate. The others can only fit after a change, and rest until then all the
   * same (`Entry.restsUntil`).
   */
  readonly #short = new Map<
    Entry,
    {
      readonly missing: number;
      free: number | null;
      readonly again: number;
      readonly waits: boolean;
      /**
       * Not before this, and the newest commit it saw and the rows its tables had when it was
       * refused (`#endRest`).
       */
      readonly least: number;
      readonly lsn: number;
      readonly rows: readonly number[];
    }
  >();
  /** Set while queries rest: tells of memory that comes back. */
  #unwatchFreed: (() => void) | null = null;
  #freedNoted = false;
  /** Errors their subscribers have not heard of: too early to tell, or no memory to tell it. */
  readonly #unheard = new Map<Entry, unknown>();
  /** How often it looked for something to do, the runs so far, and the results sent. */
  #turns = 0;
  #ran = 0;
  #sent = 0;
  /**
   * When a run last made a frame or ended, or a result was sent or gave its room back, or a run that
   * has its memory was seen to work (`#noteWork`).
   */
  #movedAt = 0;
  /** The steps of long work in this worker when that was last looked at. */
  #worked = 0;
  /** Until then no slow query that rests tries whether the memory it lacks came back. */
  #triesAt = 0;
  /** The errors of queries that did not run, because the results of others had the live share. */
  readonly #waitsInLine = new WeakSet<MemoryAdmissionError>();
  /** They run again after this long, or when an acknowledgement gives memory back. */
  #retryMs = RETRY_MS;
  #retryTimer: ReturnType<typeof setTimeout> | null = null;
  /** Whose error the prepaid room holds. */
  #errorRoomOf: Entry | null = null;
  /** Unregisters this runtime's lifetime holding (GOVERNOR-WAIT-POLICY). */
  #unregisterLifetime: (() => void) | null = null;
  #gateSkipped = 0;
  #gateRan = 0;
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
    const totals = this.#totals;
    this.#cache = governor.registerCache({
      label: "live query results",
      // Nothing to take back: a result leaves by itself once its page has it.
      evictableBytes: 0,
      evict: () => 0,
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
      let back = false;
      for (const entry of this.#entries) {
        if (entry.waiting === null) continue;
        const since = now - entry.sentAt;
        if (since >= LIVE_HELD_MS && (entry.cloneBytes > 0 || this.#errorRoomOf === entry)) {
          back = true;
          this.#takeBack(entry, now);
        }
        if (since >= LIVE_UNACKED_DROP_MS) {
          this.#closeEntry(entry);
          try {
            entry.ended();
          } catch {
            /* Consumer isolation. */
          }
        }
      }
      if (back) this.#roomBack();
      this.#tellUnheard();
      this.#retryShort(true);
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
      dirty += Number((entry.dirty && !entry.resting) || this.#refused.has(entry));
      running += Number(entry.running || entry.finished);
      waiting += Number(entry.waiting !== null);
    }
    return {
      subscriptions: this.#entries.size,
      /** Those to run as soon as they can: not one that rests. */
      dirty,
      running,
      waiting,
      /** Those that wait for memory after their last try, with an error or soon to have one. */
      short: this.#short.size,
      /** How often it looked for something to do, runs so far, and results sent. */
      turns: this.#turns,
      runs: this.#ran,
      results: this.#sent,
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
    return { skipped: this.#gateSkipped, ran: this.#gateRan, byShape };
  }
  resetSkipStats(): void {
    this.#gateSkipped = 0;
    this.#gateRan = 0;
    this.#byShape.clear();
  }
  #recordSkip(shape: string): void {
    this.#gateSkipped++;
    let counts = this.#byShape.get(shape);
    if (counts === undefined) {
      counts = { skipped: 0, ran: 0 };
      this.#byShape.set(shape, counts);
    }
    counts.skipped++;
  }
  #recordRun(shape: string): void {
    this.#gateRan++;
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
    entry.gateVoid = true;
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
  #refusal(
    label: string,
    bytes: number,
    own: number,
    left = this.#left(),
    /** Its run stopped there: `bytes` is what there was of it, or known of it. */
    stopped = false,
  ): MemoryAdmissionError {
    const alone = this.#limit - LIVE_RUNTIME_BASE_BYTES;
    if (own + bytes > alone)
      return deterministicAdmissionError(
        label,
        own + bytes,
        alone,
        `needs more than the database worker keeps for live queries${stopped ? ", at least about the size given at the end, where its run stopped" : ""}: select fewer rows or columns, pass smaller parameters, or raise memoryLimitBytes`,
      );
    if (bytes <= left.share)
      return new MemoryAdmissionError(
        label,
        bytes,
        Math.min(bytes - 1, left.memory),
        "needs memory other statements hold: retry once they end",
      );
    return new MemoryAdmissionError(
      label,
      bytes,
      left.share,
      "needs memory other live queries hold: retry once they close",
    );
  }
  /** The error of a query that did not get its turn: no other has to close for that. */
  #inLine(bytes: number, share: number): MemoryAdmissionError {
    const error = new MemoryAdmissionError(
      "live query result",
      bytes,
      share,
      "needs memory other live queries hold for their results: it runs by itself once they are sent",
    );
    this.#waitsInLine.add(error);
    return error;
  }
  /**
   * A run may sort for minutes before its first frame, and that moves the line too. The steps are
   * those of the whole worker: a run that waits for its first memory does not count, whatever else
   * works meanwhile, and nothing counts once the worker stands still.
   */
  #noteWork(now: number): void {
    const worked = taskClock.resumed;
    if (worked === this.#worked) return;
    this.#worked = worked;
    for (const { grant, stores } of this.#places)
      if (grant !== null && !stores) {
        this.#movedAt = now;
        return;
      }
  }
  /** Whether a run does anything but wait for a commit to be stored. */
  #works(): boolean {
    for (const { stores } of this.#places) if (!stores) return true;
    return false;
  }
  async #storedFor(place: Place, durable: Promise<void>): Promise<void> {
    place.stores = true;
    try {
      await durable;
    } finally {
      place.stores = false;
    }
  }
  #noteRefused(entry: Entry): void {
    if (entry.refusedSince !== null) return;
    entry.refusedSince = performance.now();
    entry.refusedAfter = this.#ran;
  }
  /** What other open live queries and cursors keep for as long as they are open. */
  #keptBeside(entry: Entry): number {
    return (
      this.#totals.pinned - entry.own - entry.failureBytes + (this.governor.callerHeldBytes ?? 0)
    );
  }
  /** The error of a result of `bytes` when its plan leaves it `room` of the whole memory. */
  #neverFits(entry: Entry, bytes: number, room: number): MemoryAdmissionError {
    const capacity = Math.min(room, bytes - 1);
    return bytes - capacity > this.#keptBeside(entry)
      ? deterministicAdmissionError(
          "live query result",
          bytes,
          capacity,
          "does not fit with nothing else running: select fewer rows or columns, or raise memoryLimitBytes",
        )
      : new MemoryAdmissionError(
          "live query result",
          bytes,
          capacity,
          "needs memory that other open live queries and cursors keep: close those you no longer use, or raise memoryLimitBytes",
        );
  }
  /** The most that a plan can have, also when only `entry` is still open. */
  #plannable(entry?: Entry): number {
    const { capBytes, reserveBytes, permanentBytes = 0, pinnedCacheBytes = 0 } = this.governor,
      beside =
        entry === undefined ? 0 : this.#keptBeside(entry) + (this.governor.passingBytes ?? 0);
    return capBytes - reserveBytes - permanentBytes - pinnedCacheBytes + beside;
  }
  /** The most that a result can have: what the open queries keep, run or not, is never free. */
  #most(): number {
    return this.#limit - LIVE_RUNTIME_BASE_BYTES - this.#totals.pinned;
  }
  /** What is free. */
  #left(): Left {
    const { capBytes, reserveBytes, usedBytes } = this.governor;
    return {
      share: Math.max(0, this.#limit - this.#used),
      memory: Math.max(0, capBytes - reserveBytes - usedBytes),
    };
  }
  #free(bytes: number): void {
    // It would wake whoever waits for memory, although nothing changed.
    if (bytes === 0) return;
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
      this.#heard(entry);
    } catch (failure) {
      this.#free(metadata);
      throw failure;
    }
    this.#enqueue(entry);
    this.#schedule();
    return {
      ack: (version, accepted = true) => {
        this.#heard(entry);
        if (!entry.closed && entry.waiting === version) {
          const result = entry.waitingResult;
          entry.waiting = null;
          entry.waitingResult = false;
          const cloneBytes = entry.cloneBytes;
          entry.cloneBytes = 0;
          // Returning error credit is not accepting any newer data or rekey watermark.
          if (result && accepted) {
            entry.acknowledgedLsn = entry.sentLsn;
            entry.errored = false;
            entry.delivered = true;
            entry.current = entry.fingerprint !== null && this.#isSettled(entry);
          } else {
            entry.current = false;
            // Failed decode is not a seen snapshot. Never suppress its retry against this wire image.
            if (result) entry.fingerprint = null;
          }
          this.#freeError(entry, cloneBytes);
          this.#enqueue(entry);
          this.#roomBack();
        }
      },
      refresh: () => {
        if (entry.closed) return;
        this.#heard(entry);
        // Somebody asks for it: it does not rest any longer.
        if (entry.restsUntil > 0) entry.admitted();
        this.#dirty(entry);
        this.#schedule();
      },
      close: () => {
        this.#heard(entry);
        this.#closeEntry(entry);
      },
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
        stored: () => engine.durable(this.feed.probe()),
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
      if (event.catalog || event.replacement) this.#schemaLsn = event.lsn;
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
              const shape = entry.gate?.shape ?? "alwaysRun";
              this.#clearGate(entry);
              this.#dirty(entry);
              this.#recordRun(shape);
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
              entry.current &&
              entry.delivered &&
              entry.fingerprint !== null &&
              entry.waiting === null &&
              !entry.waitingResult &&
              entry.cloneBytes === 0 &&
              (entry.sentLsn === null ||
                (entry.acknowledgedLsn !== null && entry.acknowledgedLsn >= entry.sentLsn)) &&
              this.#isSettled(entry);
            if (eligible && ensureEvaluator()?.canSkip(gate, event) === true) {
              entry.acknowledgedLsn = Math.max(entry.acknowledgedLsn ?? -1, event.lsn);
              if (entry.sentLsn !== null) entry.sentLsn = Math.max(entry.sentLsn, event.lsn);
              this.#recordSkip(gate.shape);
            } else if (
              gate !== null &&
              this.#isUnderway(entry) &&
              ensureEvaluator()?.canSkip(gate, event) === true
            ) {
              // The result on its way stays right. It is current up to its own snapshot.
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
    if (this.#refused.size === 0) this.#retryMs = RETRY_MS;
    // They are out of date since before: the wait counts.
    for (const entry of this.#refused) {
      entry.dirty = true;
      this.#enqueue(entry);
    }
    this.#refused.clear();
    this.#schedule(true);
  }
  /** What a request could have at once. */
  #unused(): number {
    const { capBytes, reserveBytes } = this.governor;
    return capBytes - reserveBytes - this.#inUse();
  }
  /** What is in use, without what caches give back as soon as somebody asks. */
  #inUse(): number {
    return this.governor.usedBytes - (this.governor.evictableCacheBytes ?? 0);
  }
  /** The rows of the tables that `entry` reads. */
  #rowsOf(entry: Entry): number[] {
    return entry.tables.map((table) => this.engine.tableRows?.(table) ?? 0);
  }
  /**
   * Queries that rest run again once what they missed may be free. At a look at the clock (`look`)
   * so does one that has rested for its while: if it gets its memory, the others follow (`#run`).
   */
  #retryShort(look = false): void {
    if (this.#short.size === 0) return;
    const free = this.#unused(),
      now = performance.now();
    let due = look;
    for (const [entry, short] of this.#short) {
      if (short.free !== null && free - short.free >= short.missing) entry.woken++;
      else if (!short.waits) {
        if (look) this.#endRest(entry, now);
        this.#enqueue(entry);
        continue;
      } else if (now < Math.max(short.again, entry.quick ? 0 : this.#triesAt)) continue;
      else if (due) due = false;
      else continue;
      this.#wake(entry);
    }
    this.#watchFreed();
  }
  /**
   * One that can never fit rests no longer once a table it reads lost a good part of its rows, or
   * the schema changed: its rows may be narrower now, or it may have another error.
   */
  #endRest(entry: Entry, now: number): void {
    const short = this.#short.get(entry);
    if (entry.restsUntil === 0 || short === undefined || now < short.least) return;
    const rows = this.#rowsOf(entry);
    if (
      this.#schemaLsn <= short.lsn &&
      !short.rows.some((had, at) => had > 0 && (rows[at] ?? 0) <= had * (1 - FEWER_ROWS))
    )
      return;
    entry.restsUntil = entry.unasked = 0;
    entry.invalidate();
  }
  /** A query that rests has one more try. */
  #wake(entry: Entry): void {
    this.#short.delete(entry);
    entry.restsUntil = 0;
    entry.alone = TRIES_ALONE - 1;
    this.#dirty(entry);
  }
  /** Listens for memory that comes back while a query rests, and only then. */
  #watchFreed(): void {
    if (this.#short.size === 0) {
      this.#unwatchFreed?.();
      this.#unwatchFreed = null;
      return;
    }
    this.#unwatchFreed ??=
      this.governor.watchFreed?.(() => {
        if (this.#freedNoted) return;
        this.#freedNoted = true;
        // Inside a release: whoever gives memory back does not wait for this.
        scheduleTurnTask(() => {
          this.#freedNoted = false;
          if (this.#closed) return;
          this.#retryShort();
          this.#schedule(true);
        });
      }) ?? null;
  }
  /** Tells the subscribers what they have not heard yet, where that is due and there is room. */
  #tellUnheard(): void {
    // A copy: one that must wait on is put back, and a walk over the map itself would meet it again.
    for (const [entry, error] of [...this.#unheard]) {
      if (entry.waiting !== null || entry.running || entry.finished) continue;
      this.#unheard.delete(entry);
      this.#tell(entry, error);
      this.#emitFailure(entry);
    }
  }
  /**
   * The copy that its tab does not acknowledge is on the way to that tab, and no longer paid for
   * here: a tab that the browser stopped would keep the room from the others for as long as it
   * likes. The subscription stays as it is. Its next run waits for the answer, however late, so the
   * tab gets each result after the one before, and what it lacks is counted from the last it took.
   */
  #takeBack(entry: Entry, now: number): void {
    const { cloneBytes, tab } = entry;
    entry.cloneBytes = 0;
    this.#freeError(entry, cloneBytes);
    // Its page may only lack the room for this one, and take others.
    if (tab.heardAt < entry.sentAt) tab.quietUntil = now + LIVE_PROBE_MS;
  }
  /** The tab of `entry` sent something. */
  #heard({ tab }: Entry): void {
    tab.heardAt = performance.now();
    if (tab.quietUntil === null) return;
    tab.quietUntil = null;
    this.#schedule();
  }
  /** Whether the tab of `entry` does not answer, and no result is due that finds out whether it does. */
  #isQuiet({ tab }: Entry): boolean {
    return tab.quietUntil !== null && performance.now() < tab.quietUntil;
  }
  /** Memory of the live share came back. */
  #roomBack(): void {
    this.#movedAt = performance.now();
    this.#tellUnheard();
    this.#retryShort();
    this.#schedule(true);
  }
  /** `entry` was refused memory that will come back: it runs again soon, and fewer at once do. */
  #refuse(entry: Entry): void {
    entry.current = false;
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
    // What changed while it rested does not put it before the others.
    entry.since = Math.max(entry.since, entry.restsUntil);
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
    entry.changedLsn = this.#seen;
    entry.invalidate();
    if (entry.restsUntil > 0) this.#endRest(entry, performance.now());
    this.#enqueue(entry);
  }
  /** Its run, or the result of its last run, is on its way to the page, and nothing asks for another run. */
  #isUnderway(entry: Entry): boolean {
    return (
      !entry.closed &&
      !entry.dirty &&
      !entry.queued &&
      (entry.running || entry.finished || entry.stage !== null || entry.waitingResult) &&
      !entry.errored &&
      !entry.failed &&
      entry.failure === null &&
      !entry.over &&
      !entry.resting &&
      entry.told === null &&
      !this.#refused.has(entry) &&
      !this.#short.has(entry) &&
      !this.#unheard.has(entry) &&
      entry.keys()?.waits !== true
    );
  }
  /** Whether `entry` has no pending dirty/queue/stage/refusal/rest/key-wait state. */
  #isSettled(entry: Entry, allowRunning = false): boolean {
    return (
      !entry.closed &&
      !entry.dirty &&
      !entry.queued &&
      (allowRunning || !entry.running) &&
      !entry.finished &&
      entry.stage === null &&
      !entry.errored &&
      !entry.failed &&
      entry.failure === null &&
      !entry.over &&
      !entry.resting &&
      entry.restsUntil === 0 &&
      entry.tries === 0 &&
      entry.alone === 0 &&
      entry.refusedSince === null &&
      entry.told === null &&
      !this.#refused.has(entry) &&
      !this.#short.has(entry) &&
      !this.#unheard.has(entry) &&
      entry.keys()?.waits !== true
    );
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
      !entry.resting &&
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
    this.#turns++;
    while (!this.#closed && this.#places.size < this.#width) {
      const place = this.#next();
      if (place === null) break;
      this.#share();
      this.#places.add(place);
      if (this.#short.delete(place.entry)) this.#watchFreed();
      this.#unheard.delete(place.entry);
      this.#ran++;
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
    const used = this.#inUse();
    if (this.#places.size === 0) this.#usedBefore = used;
    // With its first rows a run has passed the most it takes: a sort gives its memory back then.
    // What the others took so far counts once: it is in use, unless it may belong to one of those.
    let expected = 0,
      taken = used - this.#usedBefore,
      quick = 0;
    for (const place of this.#places) {
      if (place.seen) taken = 0;
      else expected += place.estimate;
      quick += Number(place.entry.quick);
    }
    // Beside others none starts whose memory the caches would have to give: the next run would read
    // the same pages again. One that is alone may take it.
    const free = usable - this.governor.usedBytes - Math.max(0, expected - Math.max(0, taken));
    for (const { alone } of this.#places) if (alone) return null;
    const most = this.#most(),
      { share } = this.#left();
    const now = performance.now();
    // The last place is only for a quick query, unless one has it.
    const last = this.#width > 1 && quick === 0 && this.#places.size === this.#width - 1;
    for (let at = 0; at < queue.length; at++) {
      const entry = queue[at];
      if (entry === undefined || !this.#ready(entry)) {
        queue.splice(at--, 1);
        if (entry !== undefined) entry.queued = false;
        continue;
      }
      const alone = !entry.over && entry.tries >= TRIES_BESIDE;
      if (last && !entry.quick && !alone) continue;
      if (this.#isQuiet(entry)) continue;
      const room = Math.max(0, Math.min(entry.wanted, most));
      if (room > share) {
        if (entry.tab.quietUntil !== null) continue;
        // It waits for acknowledgements. Meanwhile others run whose results have room. After a
        // while its subscriber is told, like that of a query that was refused.
        this.#noteRefused(entry);
        if (entry.told === null && !this.#unheard.has(entry))
          this.#unheard.set(entry, this.#inLine(room, share));
        continue;
      }
      const estimate = this.#estimate(entry, usable);
      // Memory stays free for writes and for the fixed buffers that a plan admits only later. A
      // quick query leaves less of it: it gives its own back soon.
      const floor = entry.quick
        ? Math.min(estimate, Math.floor(usable * 0.1))
        : Math.max(estimate, Math.floor(usable * 0.3));
      if (this.#places.size === 0 || (free >= floor && !alone)) {
        queue.splice(at, 1);
        entry.queued = false;
        if (entry.tab.quietUntil !== null) entry.tab.quietUntil = now + LIVE_PROBE_MS;
        this.#used += room;
        const joining = JOINING_BYTES + entry.joiningOverhead;
        return {
          entry,
          estimate,
          observed: 0,
          started: 0,
          at: now,
          free: this.#unused(),
          rows: null,
          lsn: this.#seen,
          room,
          bytes: 0,
          // One that was refused also asks for the room that sending and joining take.
          asked:
            entry.tries === 0 || entry.over
              ? room
              : Math.min(most, Math.max(room + entry.copiedBytes, entry.apartBytes)) + joining,
          joining,
          grant: null,
          charged: 0,
          seen: false,
          stores: false,
          cramped: false,
          since: entry.since,
          alone,
        };
      }
      // Smaller ones go before it only for as long as it would run.
      if (now >= entry.since + (entry.cost ?? 0)) return null;
    }
    return null;
  }
  #estimate(entry: Entry, usable: number): number {
    if (entry.estimatedBytes > 0) return entry.estimatedBytes;
    return Math.min(4 << 20, Math.max(1 << 20, Math.floor(usable * 0.04)));
  }
  #dependencies(place: Place, plan: PlannedStatement): void {
    const { entry } = place;
    // Keep the old index intact if admission refuses the replacement.
    const tables = this.engine.readSet(plan);
    if (tables.length === entry.tables.length && tables.every((id, i) => id === entry.tables[i])) {
      entry.dependenciesKnown = true;
      return;
    }
    const bytes = 256 * tables.length;
    // The room for its result may be all of the live share: then this comes out of that.
    const given = Math.min(place.room, bytes);
    place.room -= given;
    this.#used -= given;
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
  /**
   * Whether a refused query runs again now. If not, it rests: `place` is that of its last try, whose
   * result had all the memory it can have (`cut`), or is too large for any (`Entry.over`).
   */
  #runsAgain(
    entry: Entry,
    error: MemoryAdmissionError,
    place: Place | null,
    cut: boolean,
  ): boolean {
    entry.tries++;
    this.#noteRefused(entry);
    const alone = place?.alone === true;
    if (cut || entry.over) return this.#rests(entry, error, place);
    if (!error.overCap) {
      if (!alone || ++entry.alone < TRIES_ALONE) return true;
    } else if (place !== null && place.asked > 0 && (entry.told ?? "in line") === "in line") {
      // What it was refused for good may be the room asked beside its plan. Or its result was
      // measured while others left it only small frames, which take several times as much.
      entry.tries = Math.max(entry.tries, TRIES_BESIDE);
      if (!alone || ++entry.alone < 2) return true;
    }
    return this.#rests(entry, error, place);
  }
  /** It had its last try with `error`, in `place`: it does not run again before something changed. */
  #rests(entry: Entry, error: MemoryAdmissionError, place: Place | null): false {
    entry.tries = Math.max(entry.tries, TRIES_BESIDE);
    entry.alone = 0;
    // The shortage is an estimate, and small statements come and go all the time: each time that was
    // not enough it takes more to try again, up to twice the result.
    const more = Math.min(LITTLE_BYTES * 2 ** entry.woken, 2 * entry.resultBytes),
      waits = !error.overCap && !entry.over,
      now = performance.now(),
      ran = place === null ? 0 : now - place.at,
      // The memory of others is no help to one that is too large for the live share. Whether a plan
      // fits may change with the tables' statistics, which no commit tells of; and a run that ended
      // before its result was known has not seen the last change.
      unasked = !waits && (place?.seen !== true || (entry.over && !error.overCap)),
      least = unasked ? Math.min(REST_UNASKED_MS, REST_MS * 2 ** entry.unasked++) : REST_MS,
      again = now + (waits ? REST_MS : Math.min(REST_MAX_MS, Math.max(least, REST_RUNS * ran)));
    entry.restsUntil = waits ? 0 : again;
    if (unasked) entry.dirty = true;
    this.#short.set(entry, {
      missing: entry.over ? Infinity : Math.max(more, error.bytes - error.capacity),
      free: place?.alone === true ? place.free : null,
      again,
      waits,
      least: now + REST_MS,
      lsn: place?.lsn ?? this.#seen,
      rows: waits ? [] : (place?.rows ?? this.#rowsOf(entry)),
    });
    // A quick one takes no time from others, and does not wait for the rest of a slow one.
    if (waits && !entry.quick)
      this.#triesAt = Math.max(this.#triesAt, now + Math.min(REST_TRIES_MAX_MS, REST_TRIES * ran));
    this.#watchFreed();
    return false;
  }
  /** `place` and `cut`: see `#runsAgain`. */
  #prepareFailure(entry: Entry, error: unknown, place: Place | null = null, cut = false): void {
    entry.current = false;
    if (entry.closed) return;
    if (entry.waiting !== null) {
      entry.dirty = true;
      return;
    }
    if (error instanceof MemoryAdmissionError) {
      if (this.#runsAgain(entry, error, place, cut)) {
        this.#refuse(entry);
        return;
      }
      if (entry.told === "never" || (entry.told === "waits" && !error.overCap)) return;
    }
    this.#tell(entry, error);
  }
  /** Makes the error for the subscriber, or keeps it for later if it is not due or has no room. */
  #tell(entry: Entry, error: unknown): void {
    if (entry.closed) return;
    if (error instanceof MemoryAdmissionError) {
      // Memory that others hold may come back at once: that is not worth an error yet.
      const now = performance.now();
      this.#noteWork(now);
      const since = now - (entry.refusedSince ?? 0),
        inLine = this.#waitsInLine.has(error),
        // It is out of date, but the others before it get their results one after the other, however
        // long that takes on this machine. Not for ever: each may run a few times before it.
        moves =
          entry.delivered &&
          inLine &&
          now - this.#movedAt < (this.#works() ? LIVE_IN_LINE_MS : LIVE_REFUSAL_GRACE_MS) &&
          this.#ran - entry.refusedAfter <= LIVE_PASSED_RUNS * this.#entries.size;
      if (!error.overCap && (moves || since < LIVE_REFUSAL_GRACE_MS)) {
        this.#unheard.set(entry, error);
        return;
      }
      entry.told = error.overCap ? "never" : inLine ? "in line" : "waits";
    } else entry.told = null;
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
      // The next memory that comes back is for it.
      else if (waits as boolean) {
        this.#unheard.set(entry, error);
        entry.told = null;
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
    entry.current = false;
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
    if (left > 0 && !this.#roomWanted() && !this.#closed && this.#roundGoesOn()) {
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
  /** Whether something waits for the memory that the finished results hold. */
  #roomWanted(): boolean {
    if (this.governor.queued === true) return true;
    const { share } = this.#left();
    for (const entry of this.#queue)
      if (this.#ready(entry) && entry.wanted > share && !this.#isQuiet(entry)) return true;
    return false;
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
      if (this.#ready(entry) && inRound(entry, entry.since) && !this.#isQuiet(entry))
        yield [entry, 0];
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
    this.#movedAt = entry.sentAt = performance.now();
    this.#sent++;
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
      let full = false;
      if (durable !== null)
        await this.#storedFor(place, durable).catch((error: unknown) => {
          // Full storage refused that commit: it does not exist, and what does stays readable
          // (access/write-path.ts "Full storage"). The pin below takes the committed state.
          if (!(error instanceof StoreQuotaError)) throw error;
          full = true;
        });
      if (this.#plan(place, full)) await this.#execute(place);
      const cost = this.#share() - place.started;
      // The first run also plans, and reads what is not in memory yet: it does not make a query dear.
      entry.cost = entry.cost === null ? Math.min(cost, DEAR_MS) : cost;
    } catch (error) {
      this.#prepareFailure(entry, error, place);
    } finally {
      this.#giveBack(place);
      this.#movedAt = performance.now();
      entry.session?.close();
      entry.session = null;
      entry.plan = null;
      this.#share();
      this.#places.delete(place);
      // What the runs themselves took does not count as memory that comes back.
      if (this.#places.size === 0 && this.#short.size > 0) {
        for (const [other, short] of this.#short) {
          short.free ??= this.#unused();
          // One that rested had its memory: there may be some for the others.
          if (place.alone && entry.tries === 0 && short.waits) this.#wake(other);
        }
        this.#watchFreed();
      }
      entry.running = false;
      if (this.#refused.has(entry)) entry.since = Math.min(entry.since, place.since);
      else this.#width = Math.min(MAX_WIDTH, this.#width + 1);
      if (entry.closed) this.#retire(entry);
      else this.#finish(entry);
      // Memory may have come back while the last try ran.
      if (this.#places.size === 0) this.#retryShort();
      this.#enqueue(entry);
      this.#start();
    }
  }
  /** `bytes` more of the result in `place`: from the memory admitted for it, then from what is free. */
  #take(place: Place, bytes: number, label: string): void {
    const { entry, grant } = place;
    const own = entry.own + place.bytes;
    const share = Math.max(0, place.bytes + bytes - place.room);
    if (this.#used + share > this.#limit) throw this.#refusal(label, bytes, own);
    const admitted = grant === null ? 0 : Math.min(bytes, grant.held - grant.allocated);
    // Beside a plan that has the memory for its next step, there is no room even for nothing.
    if (bytes > admitted && !this.#cache.charge(bytes - admitted, true))
      throw this.#refusal(label, bytes, own);
    if (admitted > 0 && grant?.allocate(admitted) !== true) {
      this.#cache.release(bytes - admitted);
      throw this.#refusal(label, bytes, own);
    }
    this.#used += share;
    place.room += share;
    place.charged += bytes - admitted;
    place.bytes += bytes;
  }
  /** The result in `place` takes `bytes` less. What was set aside of the live share stays so. */
  #less(place: Place, bytes: number): void {
    const charged = Math.min(bytes, place.charged);
    place.bytes -= bytes;
    place.charged -= charged;
    this.#cache.release(charged);
    if (bytes > charged) place.grant?.free(bytes - charged);
  }
  /** Gives back what the result in `place` holds and what was set aside for it. */
  #giveBack(place: Place): void {
    const { grant, room, charged } = place;
    place.grant = null;
    place.room = place.bytes = place.charged = 0;
    this.#used -= room;
    this.#cache.release(charged);
    if (grant === null) return;
    grant.free(grant.allocated);
    grant.close();
  }
  /** Moves what the result in `place` holds to the runtime's own account, which pays from here on. */
  #keep(place: Place): void {
    const { grant, room, bytes } = place;
    if (grant !== null) {
      if (this.#cache.takeFrom?.(grant, grant.allocated) !== true)
        throw new Error("The room of a live result did not change hands");
      grant.close();
    }
    place.grant = null;
    place.charged = bytes;
    place.room = bytes;
    this.#used -= room - bytes;
  }
  /**
   * Pins the committed state and plans the query for it; false when there is nothing to run.
   * `full`: storage refused the commits it does not have yet, so it never gets them.
   */
  #plan(place: Place, full: boolean): boolean {
    const { entry } = place;
    if (entry.closed || this.#closed) return false;
    // A commit that is told of from here on marks the query again.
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
      // Under strict durability it shows only what is stored. A commit is told of before that: one
      // that came while this run waited for storage has marked the query, and is not in this run.
      place.lsn = full ? this.#seen : (session.snapshotLsn ?? this.#seen);
      if (entry.changedLsn > place.lsn) entry.invalidate();
      entry.dependenciesKnown = false;
      entry.plan = session.plan(entry.sql);
      if (entry.plan.kind !== "query") throw new TypeError("Live queries require SELECT");
      entry.planError = false;
      this.#dependencies(place, entry.plan);
      // The gate that this run brings is of this plan.
      entry.gateVoid = false;
      return !entry.failed;
    } catch (error) {
      const sqlState = (error as { sqlState?: unknown } | null)?.sqlState;
      entry.planError = typeof sqlState === "string" && sqlState.startsWith("42");
      if (entry.planError) {
        this.#clearDependencies(entry);
        this.#clearGate(entry);
      }
      this.#prepareFailure(entry, error, place);
      return false;
    }
  }
  async #execute(place: Place): Promise<void> {
    const { entry } = place;
    const { session, plan } = entry;
    if (session === null || plan === null) return;
    place.rows = this.#rowsOf(entry);
    await entry.ready;
    const usedBefore = this.#inUse(),
      // Then it has all the memory that a run can ever have, or about that: small statements beside
      // it, which come and go all the time, do not decide whether its result fits.
      nothingElse = () =>
        place.alone &&
        (this.governor.otherWorkHeldBytes?.({ grants: [] }) ?? 0) <=
          (this.governor.pinnedCacheBytes ?? 0) + LITTLE_BYTES,
      free = nothingElse();
    const alone = () => this.#limit - LIVE_RUNTIME_BASE_BYTES - entry.own;
    const take = (more: number, label: string): void => {
      try {
        this.#take(place, more, label);
      } catch (error) {
        refusal = error;
        throw error;
      }
    };
    let run: ReturnType<EngineSession["run"]> | null = null,
      squeezed = false,
      refusal: unknown = null,
      /** Its plan leaves too little for it. */
      beside: unknown = null;
    let cut = false;
    const size = new ResultSize();
    const needs = () => Math.max(size.bytes, place.bytes);
    // The next run sets aside some more than that: its frames may be cut differently.
    const learn = (bytes = needs()): void => {
      entry.resultBytes = Math.ceil(bytes * 1.125);
      entry.copiedBytes = size.copied;
      entry.apartBytes = place.cramped ? size.apart : 0;
      entry.joiningOverhead = size.joiningOverhead;
    };
    try {
      let nextGate: LiveQueryGate | null | undefined;
      run = session.run(plan, entry.params, {
        signal: entry.abort.signal,
        request: null,
        windowBytes: LIVE_FRAME_BYTES,
        frameRows: null,
        onLiveGate: (gate) => {
          nextGate = gate;
        },
        resultRoom: {
          bytes: place.asked,
          granted: (room) => {
            place.grant = room;
          },
          expects: (rows) => {
            const bytes = rows * entry.rowBytes;
            if (
              entry.judged >= JUDGED_RUNS ||
              this.#schemaLsn > entry.measuredLsn ||
              bytes <= alone()
            )
              return;
            entry.judged++;
            throw (refusal = this.#refusal("live query result", bytes, entry.own, undefined, true));
          },
        },
      });
      // Observe the rejection while draining the stream; it may fail before next().
      void run.done.catch(() => undefined);
      void run.cleaned?.catch(() => undefined);
      const observe = () => {
        place.observed = Math.max(place.observed, this.#inUse() - usedBefore);
      };
      observe();
      const joined = new KeptFrames();
      /** Until the small ones are gone both exist: that takes room over the live share if need be. */
      const join = (): boolean => {
        const { grant } = place;
        let freed = false;
        while (joined.joining > 0) {
          const { joining } = joined;
          const charged = this.#cache.charge(joining, true);
          if (!charged && grant?.allocate(joining) !== true) {
            place.cramped = true;
            return freed;
          }
          try {
            const less = joined.join();
            this.#less(place, less);
            if (less > 0) freed = true;
          } finally {
            if (charged) this.#cache.release(joining);
            else grant?.free(joining);
          }
        }
        place.cramped = joined.pending;
        return freed;
      };
      const fingerprinter = new LiveFingerprinter(plan.columns);
      let left: Left | undefined = entry.over ? { share: 0, memory: 0 } : undefined;
      for (;;) {
        const frame = await run.results.next();
        observe();
        if (frame === null) break;
        // One that is refused later may need more than it came to.
        entry.estimatedBytes = Math.max(entry.estimatedBytes, place.observed);
        try {
          this.#movedAt = performance.now();
          const durable = this.engine.durable(frame.requiresLsn);
          if (durable !== null) await this.#storedFor(place, durable);
          entry.abort.signal.throwIfAborted();
          const tight = tightFrame(frame);
          const more = size.add(tight);
          place.seen = true;
          // Alone it is their turn once it has ended, and until then it counts what it needs.
          squeezed ||= !place.alone && this.governor.queued === true;
          if (left !== undefined) {
            // Not while others wait for the memory that this run takes.
            if (squeezed && !entry.over) throw refusal;
            // By any count it is too large: what more there is of it helps nobody.
            if (size.least > alone()) break;
            continue;
          }
          // The result keeps the frame's buffers and pays for them itself. The memory they were
          // made in goes back to the execution, which was admitted with just enough to make the
          // next frame.
          try {
            try {
              take(more, "live result frame");
            } catch (error) {
              if (squeezed || !join()) throw error;
              take(more, "live result frame");
            }
          } catch (error) {
            if (squeezed || !(error instanceof MemoryAdmissionError)) throw error;
            // The rest is only counted, for as long as it may fit: the next run then waits for the
            // room it needs.
            const { share, memory } = this.#left(),
              unused = place.grant === null ? 0 : place.grant.held - place.grant.allocated;
            left = { share: share + place.room, memory: memory + place.bytes + unused };
            // Alone it had all that its plan can leave it: more never comes.
            cut = place.alone && place.asked > 0 && (place.grant?.held ?? 0) < place.asked;
            joined.clear();
            this.#giveBack(place);
            continue;
          }
          fingerprinter.add(tight.payload);
          if (joined.add(tight, more)) join();
        } finally {
          frame.release();
        }
      }
      entry.learn(place.observed);
      const over = size.least > alone();
      entry.over = over;
      if (over) {
        entry.rowBytes = size.least / size.rows;
        entry.judged = 0;
        entry.measuredLsn = place.lsn;
      }
      if (left !== undefined) {
        // It is more than there was room for, whatever the count says, unless its frames could have
        // been joined.
        const { share, memory } = left,
          least = squeezed || place.cramped ? 0 : Math.min(share, memory) + 1,
          bytes = Math.max(needs(), least);
        learn(bytes);
        // Beside a room for more than it needs, its plan did not take the form that leaves the most.
        // Small frames that were not joined say nothing, unless it is too large joined as well.
        cut &&=
          place.asked <=
            Math.max(entry.resultBytes + entry.copiedBytes, entry.apartBytes) + 2 * place.joining &&
          (needs() > memory || (!place.cramped && place.grant !== null));
        // Its plan left it too little room, and leaves it more now that the size is known.
        if (Math.min(bytes, this.#most()) > place.asked - place.joining)
          entry.alone = Math.min(entry.alone, TRIES_ALONE - 2);
        const refused = this.#refusal("live query result", bytes, entry.own, left, entry.over);
        const kept = bytes <= share && bytes - memory <= this.#keptBeside(entry);
        if ((cut || kept) && !refused.overCap)
          throw (beside = this.#neverFits(entry, bytes, memory));
        throw (refusal = refused);
      }
      join();
      const { frames, transfer } = joined.result();
      await run.done;
      await run.cleaned;
      if (nextGate !== undefined && !entry.gateVoid) this.#setGate(entry, nextGate);
      const snapshotLsn = session.snapshotLsn ?? this.feed.probe();
      // 0-row results skip per-frame durability checks above; ensure the pinned snapshot is
      // durable before publishing an empty result.
      if (frames.length === 0) {
        const snapshotDurable = this.engine.durable(snapshotLsn);
        if (snapshotDurable !== null) await this.#storedFor(place, snapshotDurable);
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
        entry.current =
          entry.delivered &&
          entry.fingerprint !== null &&
          entry.waiting === null &&
          !entry.waitingResult &&
          entry.cloneBytes === 0 &&
          this.#isSettled(entry, true);
        learn();
        return;
      }
      // The key changes it shows go before it. Without room for them it is dropped, and its query
      // runs again when the stream goes on.
      if ((await entry.keys()?.sent(keysThrough)) === false) {
        entry.dirty = true;
        learn();
        this.#giveBack(place);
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
      this.#keep(place);
      let copied = cloneBytes;
      for (const buffer of transfer)
        if (buffer.byteLength >= LIVE_MOVED_BYTES) copied -= buffer.byteLength;
      if (copied > this.#copyBytes) {
        // Over the live share if need be: it is short-lived, and smaller than the result.
        const more = copied - this.#copyBytes;
        if (this.#cache.charge(more, true)) this.#used += more;
        else {
          learn();
          throw (refusal = this.#refusal("live query result", more, entry.own + place.room));
        }
        this.#copyBytes = copied;
      }
      learn();
      if (entry.closed) return;
      entry.stage = result;
      entry.stageBytes = place.bytes;
      entry.cloneBytes = cloneBytes;
      entry.fingerprint = fingerprint;
      // The finished result has the charge now.
      place.room = place.bytes = place.charged = 0;
    } catch (failure) {
      let error: unknown = failure;
      const ended = async () => {
        run?.results.cancel();
        await run?.done.catch(() => undefined);
        await run?.cleaned?.catch(() => undefined);
      };
      // That a result fits nowhere is only known when it is too large by any count, or did not fit
      // beside nothing, before and after; and that a plan does not, when it is too large beside what
      // is held for good.
      if (
        error instanceof MemoryAdmissionError &&
        error.overCap &&
        (error === beside
          ? !free
          : error === refusal
            ? !entry.over &&
              (squeezed || !free || (place.cramped && (await ended(), !nothingElse())))
            : error.bytes <= this.#plannable())
      )
        error = new MemoryAdmissionError(
          error.label,
          error.bytes,
          error.capacity,
          "needs memory that other statements hold or wait for: it runs again once there is some",
        );
      else if (
        error instanceof MemoryAdmissionError &&
        error !== refusal &&
        error !== beside &&
        // Its plan may ask for little at a time. Refused beside nothing, before and after, it was
        // its own memory that was missing.
        (error.overCap ||
          error.bytes > this.#plannable(entry) ||
          (free && (await ended(), nothingElse())))
      )
        // What stands beside its plan is its own: its parameters. Whoever wrote the query plans no
        // batches, so the text of the executor does not help.
        error = deterministicAdmissionError(
          error.label,
          error.bytes,
          error.capacity,
          "does not fit with nothing else running: select fewer rows or columns, pass smaller parameters, or raise memoryLimitBytes",
        );
      this.#prepareFailure(entry, error, place, cut);
      await ended();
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
    this.#short.delete(entry);
    this.#watchFreed();
    this.#unheard.delete(entry);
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
