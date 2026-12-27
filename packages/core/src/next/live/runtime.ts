/** Owner-only live execution. Commit notifications are hints backed by ChangeFeed.probe().
 * Each subscription owns one dirty bit and at most one unacknowledged result. A sweep pins
 * its complete cohort synchronously, executes at most eight at once and delivers together.
 */
import { ownedController } from "../signals.js";
import { CHANGE_LISTENER_BYTES, type ChangeFeed, type CommittedChange } from "../access/changes.js";
import { keyChangeBytes, type KeyChangeRun } from "../access/key-changes.js";
import { forwardsOf } from "../access/key-forwards.js";
import { MemoryAdmissionError, stringBytes, type MemoryGovernor } from "../memory/governor.js";
import { deterministicAdmissionError } from "../memory-values.js";
import {
  arrayBufferState,
  isArrayBufferBrand,
  isSharedMemory,
  viewedBuffer,
} from "../buffer-brand.js";
import { forRequest, StoreQuotaError } from "../storage-errors.js";
import type { EngineSession, OwnerEngine, PlannedStatement } from "../owner/engine.js";
import type { FramePayload } from "../owner/frame.js";
import type { WireColumnMeta, WireValue } from "../owner/protocol.js";
import type { WireError } from "../owner/errors.js";
import { prepareLiveError } from "./errors.js";
import { KeyStream, type KeyStreamPeer } from "./key-stream.js";
import {
  LIVE_ERROR_SCRATCH_BYTES,
  LIVE_REFUSAL_GRACE_MS,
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
}
export interface LiveHandle {
  ack(version: number, accepted?: boolean): void;
  refresh(): void;
  close(): void;
}
interface ResultFingerprint {
  readonly h0: number;
  readonly h1: number;
  readonly h2: number;
  readonly h3: number;
  readonly columns: number;
  readonly frames: number;
}
/**
 * The sums the governor and the commit path read over every open subscription, kept as running
 * totals instead of scanned: the governor reads `evictableBytes` and `pinnedBytes` on every
 * eviction decision, and every commit visited every subscription to find those whose
 * dependencies are unknown. Only entries in the runtime's set count (`attach`/`detach`).
 */
class LiveTotals {
  /** Results an eviction may drop: an entry's `bytes` unless a data delivery awaits its ack. */
  evictable = 0;
  /** What open subscriptions keep until closed: metadata, dependency index, pending failure. */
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
  closed = false;
  running = false;
  errored = false;
  planError = false;
  /** Its last run was refused memory that other work held: the poll runs it again. */
  retry = false;
  /** When such refusals began (`performance.now()`), until a run succeeds. */
  refusedSince: number | null = null;
  /** The subscriber was told about them: once is enough. */
  refusalReported = false;
  sentAt = 0;
  acknowledgedLsn: number | null = null;
  /** The last commit heard of that updated or deleted rows of its tables. */
  rewrittenLsn = -1;
  retained: LiveDelivery | null = null;
  fingerprint: ResultFingerprint | null = null;
  stage: LiveDelivery | null = null;
  stageBytes = 0;
  cloneBytes = 0;
  failure: WireError | null = null;
  failed = false;
  session: EngineSession | null = null;
  plan: PlannedStatement | null = null;
  estimatedBytes = 0;

  #attached = false;
  #bytes = 0;
  #waiting: number | null = null;
  #waitingResult = false;
  #dependencyBytes = 0;
  #failureBytes = 0;
  #dependenciesKnown = false;

  constructor(
    readonly totals: LiveTotals,
    readonly sql: string,
    params: readonly WireValue[],
    readonly deliver: (result: LiveDelivery) => void,
    readonly error: (error: WireError, version: number) => void,
    readonly ended: () => void,
    readonly metadata: number,
    /** The key changes of its connection, if that asked for them. */
    readonly keys: () => KeyStream | null,
  ) {
    this.params = params;
  }

  #evictable(): number {
    return this.#waiting === null || !this.#waitingResult ? this.#bytes : 0;
  }
  #pinned(): number {
    return this.metadata + this.#dependencyBytes + this.#failureBytes;
  }
  /** Runs `apply` with this entry's share of the totals taken out and put back after. */
  #moving(apply: () => void): void {
    if (!this.#attached) {
      apply();
      return;
    }
    const totals = this.totals;
    totals.evictable -= this.#evictable();
    totals.pinned -= this.#pinned();
    apply();
    totals.evictable += this.#evictable();
    totals.pinned += this.#pinned();
  }

  /** A run had the memory it needed: refusals count from anew. */
  admitted(): void {
    this.refusedSince = null;
    this.refusalReported = false;
  }

  /** Counts this entry in the totals: it joined the runtime's set. */
  attach(): void {
    if (this.#attached) return;
    this.#attached = true;
    this.totals.evictable += this.#evictable();
    this.totals.pinned += this.#pinned();
    if (!this.#dependenciesKnown) this.totals.unknown.add(this);
  }
  /** Stops counting this entry: it left the runtime's set. */
  detach(): void {
    if (!this.#attached) return;
    this.totals.evictable -= this.#evictable();
    this.totals.pinned -= this.#pinned();
    this.totals.unknown.delete(this);
    this.#attached = false;
  }

  get bytes(): number {
    return this.#bytes;
  }
  set bytes(value: number) {
    this.#moving(() => {
      this.#bytes = value;
    });
  }
  get waiting(): number | null {
    return this.#waiting;
  }
  set waiting(value: number | null) {
    this.#moving(() => {
      this.#waiting = value;
    });
  }
  get waitingResult(): boolean {
    return this.#waitingResult;
  }
  set waitingResult(value: boolean) {
    this.#moving(() => {
      this.#waitingResult = value;
    });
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
const LIVE_RUNTIME_BASE_BYTES = 512;
const F64_SCRATCH = new Float64Array(1);
const U32_SCRATCH = new Uint32Array(F64_SCRATCH.buffer);

function fmix32(h: number): number {
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  h ^= h >>> 16;
  return h >>> 0;
}

class FingerprintHasher {
  h0 = 0x811c9dc5;
  h1 = 0x9e3779b9;
  h2 = 0x243f6a88;
  h3 = 0xb7e15162;

  mix32(v: number): void {
    const x = v >>> 0;
    this.h0 = Math.imul(this.h0 ^ x, 0x01000193) >>> 0;
    this.h1 = Math.imul((this.h1 + x) ^ (this.h1 >>> 13), 0x85ebca6b) >>> 0;
    this.h2 = Math.imul(this.h2 ^ ((x << 7) | (x >>> 25)), 0xc2b2ae35) >>> 0;
    this.h3 = Math.imul((this.h3 ^ x) + 0x9e3779b9, 0x27d4eb2f) >>> 0;
  }

  mixString(value: string): void {
    this.mix32(value.length);
    for (let i = 0; i < value.length; i++) this.mix32(value.charCodeAt(i));
  }

  mixBytes(bytes: Uint8Array): void {
    const len = bytes.length;
    this.mix32(len);
    let i = 0;
    for (; i + 3 < len; i += 4) {
      this.mix32(
        (bytes[i] ?? 0) |
          ((bytes[i + 1] ?? 0) << 8) |
          ((bytes[i + 2] ?? 0) << 16) |
          ((bytes[i + 3] ?? 0) << 24),
      );
    }
    for (; i < len; i++) this.mix32(bytes[i] ?? 0);
  }

  mixValue(value: unknown): void {
    if (value === undefined) {
      this.mix32(1);
      return;
    }
    if (value === null) {
      this.mix32(2);
      return;
    }
    const kind = typeof value;
    if (kind === "boolean") {
      this.mix32(3);
      this.mix32(value === true ? 1 : 0);
      return;
    }
    if (kind === "number") {
      const n = value as number;
      if (Number.isNaN(n)) {
        // Dedicated tag so NaN matches Object.is(NaN, NaN) and never aliases a finite float.
        this.mix32(10);
      } else {
        this.mix32(4);
        F64_SCRATCH[0] = n;
        this.mix32(U32_SCRATCH[0] ?? 0);
        this.mix32(U32_SCRATCH[1] ?? 0);
      }
      return;
    }
    if (kind === "bigint") {
      this.mix32(5);
      this.mixString((value as bigint).toString(16));
      return;
    }
    if (kind === "string") {
      this.mix32(6);
      this.mixString(value as string);
      return;
    }
    if (ArrayBuffer.isView(value)) {
      this.mix32(7);
      this.mixString(value.constructor.name);
      this.mixBytes(new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
      return;
    }
    if (Array.isArray(value)) {
      this.mix32(8);
      this.mix32(value.length);
      for (const item of value) this.mixValue(item);
      return;
    }
    this.mix32(9);
    const keys = Object.keys(value);
    this.mix32(keys.length);
    for (const key of keys) {
      this.mixString(key);
      this.mixValue(Reflect.get(value, key));
    }
  }
}

function fingerprintDelivery(
  columns: readonly WireColumnMeta[],
  frames: readonly FramePayload[],
): ResultFingerprint {
  const hasher = new FingerprintHasher();
  hasher.mixValue(columns);
  hasher.mixValue(frames);
  return {
    h0: fmix32(hasher.h0),
    h1: fmix32(hasher.h1),
    h2: fmix32(hasher.h2),
    h3: fmix32(hasher.h3),
    columns: columns.length,
    frames: frames.length,
  };
}

function fingerprintsEqual(left: ResultFingerprint, right: ResultFingerprint): boolean {
  return (
    left.h0 === right.h0 &&
    left.h1 === right.h1 &&
    left.h2 === right.h2 &&
    left.h3 === right.h3 &&
    left.columns === right.columns &&
    left.frames === right.frames
  );
}

function bytesEqual(left: ArrayBufferView, right: ArrayBufferView): boolean {
  if (left.constructor !== right.constructor || left.byteLength !== right.byteLength) return false;
  const a =
    left instanceof Uint8Array
      ? left
      : new Uint8Array(left.buffer, left.byteOffset, left.byteLength);
  const b =
    right instanceof Uint8Array
      ? right
      : new Uint8Array(right.buffer, right.byteOffset, right.byteLength);
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

function equal(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (left === null || right === null || typeof left !== "object" || typeof right !== "object")
    return false;
  if (ArrayBuffer.isView(left)) {
    return ArrayBuffer.isView(right) && bytesEqual(left, right);
  }
  if (ArrayBuffer.isView(right)) return false;
  if (Array.isArray(left)) {
    if (!Array.isArray(right) || left.length !== right.length) return false;
    for (let i = 0; i < left.length; i++) if (!equal(left[i], right[i])) return false;
    return true;
  }
  if (Array.isArray(right)) return false;
  const leftRec = left as Record<string, unknown>;
  const rightRec = right as Record<string, unknown>;
  let leftCount = 0;
  for (const key in leftRec) {
    if (!Object.hasOwn(leftRec, key)) continue;
    leftCount++;
    if (!Object.hasOwn(rightRec, key) || !equal(leftRec[key], rightRec[key])) return false;
  }
  let rightCount = 0;
  for (const key in rightRec) {
    if (Object.hasOwn(rightRec, key)) rightCount++;
  }
  return leftCount === rightCount;
}

/** Budget captured parameters before structured clone. Includes array/object/map descriptors. */
function valueBytes(value: unknown): number {
  if (typeof value === "string") return stringBytes(value);
  if (typeof value === "bigint") return 64 + value.toString(16).length;
  if (value === null || typeof value !== "object") return 32;
  if (isSharedMemory(value))
    throw new TypeError("The owner protocol does not accept SharedArrayBuffer values");
  if (isArrayBufferBrand(value)) return 128 + (arrayBufferState(value)?.byteLength ?? 0);
  if (ArrayBuffer.isView(value)) {
    // Structured clone copies the complete backing store, even for a narrow parameter view: its
    // real buffer (internal slot), not what an own `buffer` property claims.
    const buffer = viewedBuffer(value);
    return (
      128 + (buffer === undefined ? 0 : (arrayBufferState(buffer as ArrayBuffer)?.byteLength ?? 0))
    );
  }
  if (value instanceof Date) return 64;
  let bytes = 128;
  if (Array.isArray(value)) {
    for (const item of value) bytes += 48 + valueBytes(item);
    return bytes;
  }
  const rec = value as Record<string, unknown>;
  for (const key in rec) {
    if (Object.hasOwn(rec, key)) bytes += stringBytes(key) + valueBytes(rec[key]);
  }
  return bytes;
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

/** The query would show key changes that its connection has no room for yet. */
const waitsForKeys = (entry: Entry): boolean => entry.keys()?.waits === true;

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
  #sweeping = false;
  #work: Promise<void> | null = null;
  #closed = false;
  #id = 0;
  #version = 0;
  readonly #limit: number;
  /** Unregisters this runtime's lifetime holding (GOVERNOR-WAIT-POLICY). */
  #unregisterLifetime: (() => void) | null = null;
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
      get evictableBytes() {
        return totals.evictable;
      },
      // What each open subscription keeps until its client closes it, whatever runs here: its
      // record (SQL, parameters, scratch), its dependency index and a failure waiting to be
      // delivered. No eviction returns them (counted as finite, a bulk UPDATE beside a live
      // query would wait for them forever, or be refused as permanent). Not the
      // runtime's 512 B base: its lifetime holding counts that. Not a result (evictable, or
      // released by its acknowledgement or the unacknowledged-delivery drop) nor a run's staged
      // result or copy (released when the run or delivery ends).
      get pinnedBytes() {
        return totals.pinned;
      },
      evict: (wanted) => {
        let freed = 0;
        for (const entry of this.#entries) {
          // An error delivery owns copy credit, not the last accepted data baseline.
          if (entry.waiting !== null && entry.waitingResult) continue;
          if (entry.retained !== null && entry.fingerprint === null) {
            entry.fingerprint = fingerprintDelivery(entry.retained.columns, entry.retained.frames);
          }
          freed += entry.bytes;
          this.#releaseBaseline(entry, false);
          if (freed >= wanted) break;
        }
        return freed;
      },
    });
    try {
      this.#charge(LIVE_RUNTIME_BASE_BYTES);
      this.#seen = feed.probe();
      this.#stop = feed.observe((event) => this.#invalidate(event));
      // Lifetime holdings until close (database replacement or engine close): its 512 B base and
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
          entry.dirty = true;
          entry.rewrittenLsn = this.#seen;
          entry.dependenciesKnown = false;
          entry.planError = false;
        }
      }
      const now = performance.now();
      for (const entry of this.#entries) {
        if (entry.retry) entry.dirty = true;
        if (entry.waiting !== null && now - entry.sentAt >= LIVE_UNACKED_DROP_MS) {
          this.#closeEntry(entry);
          try {
            entry.ended();
          } catch {
            /* Consumer isolation. */
          }
        }
      }
      this.#schedule(true);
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
      dirty += Number(entry.dirty);
      running += Number(entry.running);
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
  get retainedBytes(): number {
    return this.#used;
  }
  /**
   * The running totals beside a full scan of the open subscriptions, which must agree (tests: the
   * scan is the definition the totals replace).
   */
  auditTotals(): {
    readonly tracked: { evictable: number; pinned: number; unknown: number };
    readonly scanned: { evictable: number; pinned: number; unknown: number };
  } {
    const scanned = { evictable: 0, pinned: 0, unknown: 0 };
    for (const entry of this.#entries) {
      if (entry.waiting === null || !entry.waitingResult) scanned.evictable += entry.bytes;
      scanned.pinned += entry.metadata + entry.dependencyBytes + entry.failureBytes;
      if (!entry.dependenciesKnown) scanned.unknown++;
    }
    const totals = this.#totals;
    return {
      tracked: { evictable: totals.evictable, pinned: totals.pinned, unknown: totals.unknown.size },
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
   */
  #charge(bytes: number, label = "live retained result", own = 0): void {
    if (this.#used + bytes > this.#limit || !this.#cache.charge(bytes))
      throw this.#refusal(label, bytes, own);
    this.#used += bytes;
  }
  /**
   * The refusal for a live charge of `bytes` beside `own`. Deterministic (`overCap`) only when the
   * subscription could not fit even alone, beside nothing but the runtime's own lifetime base: the
   * same request then fails the same way on every retry. Otherwise the room is taken by other live
   * queries or other work, which a retry can find again once they close: transient. (Reporting
   * `this.#limit - this.#used` as the capacity with no reason made the error's constructor call
   * any request above the room left `overCap`, so a second identical subscription was refused as
   * permanent while closing the first made the same request succeed.)
   */
  #refusal(label: string, bytes: number, own: number): MemoryAdmissionError {
    const alone = this.#limit - LIVE_RUNTIME_BASE_BYTES;
    if (own + bytes > alone)
      return own > 0
        ? deterministicAdmissionError(
            label,
            bytes,
            Math.max(0, alone - own),
            "needs memory its own live query keeps beside it: plan a smaller result",
          )
        : new MemoryAdmissionError(label, bytes, Math.max(1, alone));
    return new MemoryAdmissionError(
      label,
      bytes,
      Math.max(0, this.#limit - this.#used),
      "needs memory other live queries or statements hold: retry once they close",
    );
  }
  #free(bytes: number): void {
    this.#used -= bytes;
    this.#cache.release(bytes);
  }
  subscribe(
    sql: string,
    params: readonly WireValue[],
    deliver: Entry["deliver"],
    error: Entry["error"],
    ended: Entry["ended"],
    keys: Entry["keys"] = () => null,
  ): LiveHandle {
    if (this.#closed) throw new Error("Live runtime is closed");
    // Entry state and the bounded cohort/launcher continuations coexist with diagnostic scratch.
    const metadata = 2560 + LIVE_ERROR_SCRATCH_BYTES + stringBytes(sql) + valueBytes(params);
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
    this.#schedule();
    return {
      ack: (version, accepted = true) => {
        if (!entry.closed && entry.waiting === version) {
          const result = entry.waitingResult;
          // Returning error credit is not accepting any newer data or rekey watermark.
          if (result && accepted) {
            entry.acknowledgedLsn = entry.retained?.lsn ?? entry.acknowledgedLsn;
            entry.errored = false;
          }
          entry.waiting = null;
          entry.waitingResult = false;
          const cloneBytes = entry.cloneBytes;
          entry.cloneBytes = 0;
          // Failed decode is not a seen snapshot. Never suppress its retry against this wire image.
          if (result && !accepted) this.#releaseBaseline(entry);
          this.#free(cloneBytes);
          this.#schedule(true);
        }
      },
      refresh: () => {
        if (entry.closed) return;
        entry.dirty = true;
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
    let open = true;
    const end = () => {
      if (!open) return;
      open = false;
      this.#keyStreams.delete(stream);
      this.#free(KEY_STREAM_BYTES);
      this.#schedule();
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
        resumed: () => {
          this.#schedule(true);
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
  #invalidate(event: CommittedChange): void {
    if (event.lsn === this.#seen) return;
    const missed = event.previousLsn !== this.#seen;
    this.#seen = event.lsn;
    if (missed || event.keyChanges) for (const stream of this.#keyStreams) stream.poke();
    if (missed || event.catalog || event.replacement || event.unknown) {
      for (const entry of this.#entries) {
        entry.dirty = true;
        entry.rewrittenLsn = event.lsn;
        entry.dependenciesKnown = false;
        entry.planError = false;
      }
    } else {
      for (const entry of this.#totals.unknown) {
        if (event.rewrites) entry.rewrittenLsn = event.lsn;
        if (!entry.planError) entry.dirty = true;
      }
      for (let i = 0; i < event.tableCount; i++) {
        const table = event.tables[i] ?? 0;
        for (const entry of this.#byTable.get(table) ?? []) {
          if (event.rewrites) entry.rewrittenLsn = event.lsn;
          if (!entry.planError) entry.dirty = true;
        }
        // A query that names a key depends on what that key leads to. What clean-up deletes led
        // nowhere before: it writes no other table.
        if (event.keyChanges)
          for (const entry of this.#byTable.get(forwardsOf(table)) ?? []) entry.dirty = true;
      }
    }
    this.#schedule(true);
  }
  #launchSweep(): void {
    if (this.#closed || this.#sweeping || this.#microScheduled) return;
    this.#microScheduled = true;
    // Publish the resource fence before synchronous planning/admission can retire the owner.
    const work = Promise.resolve().then(() => {
      this.#microScheduled = false;
      return this.#sweep();
    });
    this.#work = work;
    void work.finally(() => {
      if (this.#work === work) this.#work = null;
    });
  }
  #schedule(immediate = false): void {
    if (this.#closed || this.#sweeping || this.#microScheduled) return;
    if (!immediate && this.#cancelScheduledTask !== null) return;
    let hasReady = false;
    for (const entry of this.#entries) {
      if (entry.dirty && entry.waiting === null && !waitsForKeys(entry)) {
        hasReady = true;
        break;
      }
    }
    if (!hasReady) return;
    if (immediate) {
      if (this.#cancelScheduledTask !== null) {
        this.#cancelScheduledTask();
        this.#cancelScheduledTask = null;
      }
      this.#launchSweep();
      return;
    }
    this.#cancelScheduledTask = scheduleTurnTask(() => {
      this.#cancelScheduledTask = null;
      this.#launchSweep();
    });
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
  #prepareFailure(entry: Entry, error: unknown): void {
    if (entry.closed) return;
    if (entry.waiting !== null) {
      entry.dirty = true;
      return;
    }
    // Memory that other work holds comes back: the last result stays, a poll later the query runs
    // again, and the subscriber hears of it only if that goes on (`LIVE_REFUSAL_GRACE_MS`).
    if (error instanceof MemoryAdmissionError && !error.overCap) {
      entry.retry = true;
      const now = performance.now();
      entry.refusedSince ??= now;
      if (entry.refusalReported || now - entry.refusedSince < LIVE_REFUSAL_GRACE_MS) return;
      entry.refusalReported = true;
    }
    // Admission can reenter close(). Keep the prepaid scratch alive until preparation returns.
    const running = entry.running;
    entry.running = true;
    const previous = entry.failureBytes;
    entry.failure = null;
    entry.failureBytes = 0;
    entry.failed = false;
    let bytes = 0;
    try {
      this.#free(previous);
      const prepared = prepareLiveError(forRequest(error, "none"), (wanted) => {
        if (entry.closed) return false;
        try {
          this.#charge(wanted);
          bytes = wanted;
          return true;
        } catch {
          return false;
        }
      });
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- diagnostic admission can close the entry reentrantly.
      if (entry.closed) this.#free(bytes);
      else {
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
        this.#free(bytes);
      }
    }
  }
  async #sweep(): Promise<void> {
    if (this.#closed) return;
    this.#sweeping = true;
    // Per-entry metadata prepays this bounded cohort and eight worker continuations.
    const cohort: Entry[] = [];
    for (const entry of this.#entries) {
      if (entry.dirty && entry.waiting === null && !waitsForKeys(entry)) cohort.push(entry);
    }
    const lsn = this.feed.probe();
    for (const entry of cohort) {
      entry.dirty = false;
      entry.retry = false;
      entry.running = true;
    }
    try {
      const durable = this.engine.durable(lsn);
      if (durable !== null)
        await durable.catch((error: unknown) => {
          // Full storage refused that commit: it does not exist, and what does stays readable
          // (access/write-path.ts "Full storage"). The pins below take the committed state.
          if (!(error instanceof StoreQuotaError)) throw error;
        });
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- close can run during durability/admission.
      if (this.#closed) return;
      // No await between these pins: every session captures the same committed state.
      for (const entry of cohort) {
        if (entry.closed) continue;

        try {
          entry.session = this.engine.openSession("live", 0, `live:${String(++this.#id)}`);
          entry.ready = entry.session.begin(true, entry.abort.signal);
          void entry.ready.catch(() => undefined);
          // A read-only transaction takes its snapshot at its first statement, which runs after
          // an await (`#execute`): pin it here, before planning, so the cohort shares one state
          // and each plan is lowered at its snapshot's catalog. Always plan through the engine's
          // governor-accounted PlanCache (never retain an unbudgeted plan on Entry).
          entry.session.pinSnapshot();
          const hadKnownDeps = entry.dependenciesKnown;
          entry.dependenciesKnown = false;
          entry.plan = entry.session.plan(entry.sql);
          if (entry.plan.kind !== "query") throw new TypeError("Live queries require SELECT");
          entry.planError = false;
          this.#dependencies(entry, entry.plan, hadKnownDeps);
        } catch (error) {
          const sqlState = (error as { sqlState?: unknown } | null)?.sqlState;
          entry.planError = typeof sqlState === "string" && sqlState.startsWith("42");
          if (entry.planError) this.#clearDependencies(entry);
          this.#prepareFailure(entry, error);
        }
      }
      // Headroom-aware worker gate: keeps up to 8 concurrent workers when governor headroom is
      // plentiful (overlapping async I/O) while accounting for each in-flight query's expected
      // working set (including async FTS/scan fixed-buffer reservations before they admit) so
      // concurrent sweeps never exhaust the governor cap or evict baselines. Always permits >= 1
      // active worker.
      const usable = Math.max(0, this.governor.capBytes - this.governor.reserveBytes);
      const headroomFloor = Math.floor(usable * 0.3);
      const defaultFtsEstimate = Math.min(36 << 20, Math.max(4 << 20, Math.floor(usable * 0.35)));
      const defaultSqlEstimate = Math.min(4 << 20, Math.max(1 << 20, Math.floor(usable * 0.04)));
      const initialEstimate = (entry: Entry): number => {
        if (entry.estimatedBytes > 0) return entry.estimatedBytes;
        const lowered = entry.plan?.lowered;
        const isFts =
          lowered?.kind === "query" &&
          ((lowered.plan.ftsQueries?.length ?? 0) > 0 || lowered.plan.root.op === "fts");
        return isFts ? defaultFtsEstimate : defaultSqlEstimate;
      };
      let inFlight = 0;
      const inFlightTokens = new Set<{ estimate: number; observed: number }>();
      const waiters: Array<{ readonly estimate: number; readonly wake: () => void }> = [];
      const reservedUnobserved = (): number => {
        let sum = 0;
        for (const token of inFlightTokens) sum += Math.max(0, token.estimate - token.observed);
        return sum;
      };
      const hasHeadroom = (estimate: number): boolean =>
        inFlight === 0 ||
        usable - this.governor.usedBytes - reservedUnobserved() >=
          Math.max(headroomFloor, estimate);
      const wakeWaiters = (): void => {
        for (let i = 0; i < waiters.length;) {
          const waiter = waiters[i];
          if (waiter !== undefined && hasHeadroom(waiter.estimate)) {
            waiters.splice(i, 1);
            waiter.wake();
            // Wake one waiter at a time; once it acquires, inFlight/reserved update.
            break;
          }
          i++;
        }
      };
      const gate = {
        acquire: async (entry: Entry): Promise<{ estimate: number; observed: number } | null> => {
          const estimate = initialEstimate(entry);
          while (!entry.closed && !this.#closed && !hasHeadroom(estimate)) {
            await new Promise<void>((resolve) => {
              const record = { estimate, wake: done };
              function onAbort() {
                const idx = waiters.indexOf(record);
                if (idx >= 0) waiters.splice(idx, 1);
                resolve();
              }
              function done() {
                entry.abort.signal.removeEventListener("abort", onAbort);
                resolve();
              }
              if (entry.abort.signal.aborted) {
                resolve();
                return;
              }
              entry.abort.signal.addEventListener("abort", onAbort, { once: true });
              waiters.push(record);
            });
          }
          if (entry.closed || this.#closed) {
            // If an awakened waiter closed before taking the token, hand the wakeup off so
            // subsequent queued subscriptions cannot deadlock.
            if (!this.#closed && waiters.length > 0) wakeWaiters();
            return null;
          }
          inFlight++;
          const token = { estimate, observed: 0 };
          inFlightTokens.add(token);
          // If more headroom remains, allow the next queued waiter to check.
          if (waiters.length > 0) wakeWaiters();
          return token;
        },
        observe: (
          entry: Entry,
          token: { estimate: number; observed: number },
          bytes: number,
        ): void => {
          if (bytes > token.observed) token.observed = bytes;
          if (bytes > entry.estimatedBytes) entry.estimatedBytes = bytes;
        },
        release: (token: { estimate: number; observed: number }): void => {
          inFlightTokens.delete(token);
          inFlight--;
          wakeWaiters();
        },
      };
      let next = 0;
      const worker = async () => {
        for (;;) {
          const entry = cohort[next++];
          if (entry === undefined) return;
          if (!entry.closed && !entry.failed && !entry.retry) await this.#execute(entry, lsn, gate);
        }
      };
      await Promise.all(Array.from({ length: Math.min(8, cohort.length) }, worker));
      if (this.#keyStreams.size > 0) await this.#sendKeys(cohort);
      // All affected queries publish in one synchronous turn.
      for (const entry of cohort) {
        if (entry.closed) continue;
        // Retirement stays fenced through copy admission and synchronous delivery.
        if (entry.failed) {
          this.#emitFailure(entry);
          continue;
        }
        const result = entry.stage;
        if (result === null) continue;
        // An update that the result does not show still gives it a new version.
        const unchanged =
          !entry.errored &&
          !result.reset &&
          entry.rewrittenLsn <= (entry.acknowledgedLsn ?? -1) &&
          (entry.retained !== null
            ? equal(entry.retained.columns, result.columns) &&
              equal(entry.retained.frames, result.frames)
            : entry.fingerprint !== null &&
              fingerprintsEqual(
                entry.fingerprint,
                fingerprintDelivery(result.columns, result.frames),
              ));
        if (unchanged) {
          entry.admitted();
          entry.acknowledgedLsn = Math.max(entry.acknowledgedLsn ?? -1, result.lsn);
          this.#free(entry.stageBytes);
          entry.stageBytes = 0;
          entry.stage = null;
          continue;
        }
        try {
          const cloneBytes = valueBytes(result);
          this.#charge(
            cloneBytes,
            "live retained result",
            entry.metadata + entry.dependencyBytes + entry.stageBytes,
          );
          entry.cloneBytes = cloneBytes;
          // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- cache admission can dispose reentrantly before returning credit.
          if (entry.closed) continue;
        } catch (error) {
          this.#free(entry.stageBytes);
          entry.stageBytes = 0;
          entry.stage = null;
          this.#prepareFailure(entry, error);
          this.#emitFailure(entry);
          continue;
        }
        this.#releaseBaseline(entry);
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- returning baseline credit may reenter disposal.
        if (entry.closed) continue;
        entry.retained = result;
        entry.bytes = entry.stageBytes;
        entry.stage = null;
        entry.stageBytes = 0;
        entry.admitted();
        entry.waiting = result.version;
        entry.waitingResult = true;
        entry.sentAt = performance.now();
        try {
          entry.deliver(result);
        } catch (error) {
          entry.waiting = null;
          entry.waitingResult = false;
          const cloneBytes = entry.cloneBytes;
          entry.cloneBytes = 0;
          this.#releaseBaseline(entry);
          this.#free(cloneBytes);
          this.#prepareFailure(entry, error);
          this.#emitFailure(entry);
        }
      }
    } catch (error) {
      for (const entry of cohort)
        if (!entry.closed) {
          this.#prepareFailure(entry, error);
          this.#emitFailure(entry);
        }
    } finally {
      for (const entry of cohort) {
        entry.session?.close();
        entry.session = null;
        entry.plan = null;
        entry.running = false;
        if (entry.stageBytes > 0) {
          this.#free(entry.stageBytes);
          entry.stageBytes = 0;
          entry.stage = null;
        }
        if (entry.closed) this.#retire(entry);
      }
      this.#sweeping = false;
      this.#schedule(true);
    }
  }
  /**
   * Sends the key changes the results show before them. A result whose stream has no room for them
   * is dropped: its query runs again when the stream goes on (`waitsForKeys`).
   */
  async #sendKeys(cohort: readonly Entry[]): Promise<void> {
    await Promise.all(
      cohort.map(async (entry) => {
        const stage = entry.stage;
        if (stage === null || (await entry.keys()?.sent(stage.keysThrough)) !== false) return;
        if (entry.closed) return;
        this.#free(entry.stageBytes);
        entry.stageBytes = 0;
        entry.stage = null;
        entry.dirty = true;
      }),
    );
  }
  async #execute(
    entry: Entry,
    lsn: number,
    gate: {
      acquire(entry: Entry): Promise<{ estimate: number; observed: number } | null>;
      observe(entry: Entry, token: { estimate: number; observed: number }, bytes: number): void;
      release(token: { estimate: number; observed: number }): void;
    },
  ): Promise<void> {
    const session = entry.session,
      plan = entry.plan;
    if (session === null || plan === null) return;
    try {
      await entry.ready;
    } catch (error) {
      this.#prepareFailure(entry, error);
      return;
    }
    const token = await gate.acquire(entry);
    if (token === null) {
      entry.session?.close();
      entry.session = null;
      entry.plan = null;
      return;
    }
    const usedBefore = this.governor.usedBytes;
    let run;
    try {
      run = session.run(plan, entry.params, {
        signal: entry.abort.signal,
        request: null,
        windowBytes: 64 * 1024,
        frameRows: null,
      });
      gate.observe(entry, token, this.governor.usedBytes - usedBefore);
    } catch (error) {
      this.#prepareFailure(entry, error);
      entry.session?.close();
      entry.session = null;
      entry.plan = null;
      gate.release(token);
      return;
    }
    // Observe the rejection while draining the stream; it may fail before next().
    void run.done.catch(() => undefined);
    void run.cleaned?.catch(() => undefined);
    const frames: FramePayload[] = [];
    let bytes = 0;
    try {
      for (;;) {
        const frame = await run.results.next();
        gate.observe(entry, token, this.governor.usedBytes - usedBefore);
        if (frame === null) break;
        try {
          const durable = this.engine.durable(frame.requiresLsn);
          if (durable !== null) await durable;
          entry.abort.signal.throwIfAborted();
          let takeAttempted = false;
          // The credit `adopt` asked to take: what the refusal must name, not the frame's size.
          let takeCharge = 0;
          const markAttempted = (charge: number) => {
            takeAttempted = true;
            takeCharge = charge;
          };
          const adopted = frame.adopt?.((source, charge) => {
            markAttempted(charge);
            if (
              this.#used + charge > this.#limit ||
              this.#cache.takeFrom?.(source, charge) !== true
            )
              return false;
            this.#used += charge;
            return true;
          });
          if (adopted !== undefined && adopted !== null) {
            bytes += adopted;
            frames.push(frame.payload);
          } else if (!(takeAttempted as boolean)) {
            // Frames whose `adopt` returns null without calling `take` (e.g., loan-backed frames
            // on wide sorted results, or non-adoptable frames) cannot transfer credit directly;
            // charge the live cache and clone an owned copy so `frame.release()` frees the source
            // frame and repays any loan at once.
            const copyCharge = valueBytes(frame.payload);
            this.#charge(
              copyCharge,
              "live frame adoption",
              entry.metadata + entry.dependencyBytes + bytes,
            );
            bytes += copyCharge;
            entry.abort.signal.throwIfAborted();
            frames.push(structuredClone(frame.payload));
          } else {
            throw this.#refusal(
              "live frame adoption",
              takeCharge,
              entry.metadata + entry.dependencyBytes + bytes,
            );
          }
        } finally {
          frame.release();
        }
      }
      await run.done;
      await run.cleaned;
      const snapshotLsn = session.snapshotLsn ?? lsn;
      // 0-row results skip per-frame durability checks above; ensure the pinned snapshot is
      // durable before publishing an empty result.
      if (frames.length === 0) {
        const snapshotDurable = this.engine.durable(snapshotLsn);
        if (snapshotDurable !== null) await snapshotDurable;
        entry.abort.signal.throwIfAborted();
      }
      const keysThrough = (await session.lastKeyChange?.()) ?? 0;
      const history = this.feed.rekeysSince(entry.acknowledgedLsn ?? -1, snapshotLsn);
      const historyCharge = 2048 + 2 * keyChangeBytes(history.rekeys);
      this.#charge(
        historyCharge,
        "live result history",
        entry.metadata + entry.dependencyBytes + bytes,
      );
      bytes += historyCharge;
      entry.stage = {
        version: ++this.#version,
        lsn: snapshotLsn,
        ...history,
        keysThrough,
        columns: plan.columns,
        frames,
      };
      entry.stageBytes = bytes;
    } catch (error) {
      this.#prepareFailure(entry, error);
      run.results.cancel();
      await run.done.catch(() => undefined);
      await run.cleaned?.catch(() => undefined);
      this.#free(bytes);
    } finally {
      entry.session?.close();
      entry.session = null;
      entry.plan = null;
      gate.release(token);
    }
  }
  #releaseBaseline(entry: Entry, clearFingerprint = true): void {
    entry.retained = null;
    if (clearFingerprint) entry.fingerprint = null;
    const bytes = entry.bytes;
    entry.bytes = 0;
    this.#free(bytes);
  }
  #retire(entry: Entry): void {
    if (entry.retired) return;
    entry.retired = true;
    entry.params = EMPTY_CAPTURE;
    entry.failure = null;
    const failureBytes = entry.failureBytes;
    entry.failureBytes = 0;
    this.#free(failureBytes);
    this.#releaseBaseline(entry);
    this.#free(entry.cloneBytes);
    entry.cloneBytes = 0;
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
    for (const table of entry.tables) {
      const bucket = this.#byTable.get(table);
      bucket?.delete(entry);
      if (bucket?.size === 0) this.#byTable.delete(table);
    }
    entry.abort.abort(new Error("Live query closed"));
    if (!entry.running) this.#retire(entry);
  }
  close(): Promise<void> {
    if (this.#closed) return this.#work ?? Promise.resolve();
    this.#closed = true;
    if (this.#cancelScheduledTask !== null) {
      this.#cancelScheduledTask();
      this.#cancelScheduledTask = null;
    }
    clearInterval(this.#poll);
    this.#stop();
    this.#unregisterLifetime?.();
    this.#unregisterLifetime = null;
    for (const entry of this.#entries) this.#closeEntry(entry);
    for (const stream of this.#keyStreams) stream.close();
    this.#free(512);
    // Running cleanup still owns cache charges; unregister only removes eviction callbacks.
    this.#cache.unregister?.();
    return this.#work ?? Promise.resolve();
  }
}
