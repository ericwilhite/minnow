/**
 * The log appender: group commit over a `StoreSession` log (access/write-path.ts "Commit",
 * format/log-frame.ts envelope and header slots).
 *
 * - `append(body)` is synchronous while its bounded queue fits, otherwise it waits for the
 *   storage drain (or a running streamed commit). It splits the body into parts of at most
 *   `MAX_FRAME_BODY_BYTES`, assigns contiguous LSNs, chains checksums, and queues the frames. The
 *   queued bytes reach `appendLog` in order on one promise chain.
 * - A flush takes every frame queued before it (a **group**), waits for their appends, writes the
 *   header slot not holding the newest header (generation + 1) acknowledging the previous durable
 *   group, and calls `flushLog` once. Frames queued meanwhile form the next group. Strict mode
 *   starts a flush as soon as the current task ends; relaxed mode within `RELAXED_DELAY_MS`.
 * - After the last flush, an idle flush writes a header acknowledging the newest group.
 *   Its target is `IDLE_FLUSH_MS` from the last append (commit), including the initial flush.
 *   The 45 ms timer budget starts at append; an initial flush that consumes that budget arms
 *   the idle timer immediately when it finishes. The 100 ms target assumes the initial flush,
 *   timer dispatch (up to ~55 ms under continuous execution), and acknowledging I/O fit that
 *   deadline. When a write transaction is actively holding the writer slot (`shouldDeferIdle`),
 *   the idle flush may defer in bounded steps up to `IDLE_DEFER_MAX_MS` (200 ms) so an in-flight
 *   transaction's commit flush can piggyback the acknowledgement. Slow storage or a suspended
 *   worker can exceed it; this is not an unconditional wall-clock guarantee. While commits continue
 *   each flush acknowledges the previous group.
 * - Any append or flush failure fails the appender: every waiter rejects with
 *   `WritePathFailedError` and later calls throw it. Whether the group reached storage is unknown.
 * - **Refused space** (`StoreQuotaError`) is not that failure, because its outcome can be settled:
 *   the log is cut back to the last durable group (`StoreSession.truncateLog`, which needs no
 *   space), durably, and only then do the group's waiters reject, with the `StoreQuotaError`. A
 *   partly written group could otherwise hold whole frames that a reopen would replay. If the cut
 *   fails too, the outcome is unknown and the appender fails as above. After a refusal the appender
 *   takes no more appends: rows of the refused commits are in memory above the durable LSN, and
 *   only a reopen removes them. **Relaxed** mode has acknowledged the group already, so it keeps
 *   the group's frames and `recover` writes them again, in order, at the same place.
 * - **Recycling** (access/write-path.ts "Log recycling"): `beginRecycle` fixes the cut (the last
 *   LSN appended); later appends keep their LSNs but are only kept as bodies (deferred). The
 *   engine makes everything through the cut durable (`flushEncoded`), publishes a root covering
 *   it with the new incarnation, resets the log, and calls `finishRecycle`, which starts the new
 *   incarnation empty at the cut and writes the deferred bodies as its first frames. A crash
 *   before then loses only deferred frames, which no caller waited for durably.
 *   `abandonRecycle` writes them into the old log instead: only while the root that names the new
 *   incarnation is surely not published, for a reopen under that root reads nothing of the old
 *   log. Once it may be, `failRecycle` ends the appender. If it is, and only the reset was refused
 *   space, `refuseRecycle` settles that refusal like any other: the deferred bodies are stored
 *   nowhere, so strict mode refuses them, and relaxed mode keeps them for `recover`, which then
 *   finishes the switch first.
 */
import { MinnowError } from "../../minnow-error.js";
import { MAX_LSN } from "../access/snapshot.js";
import { WritePathFailedError } from "../access/write-path.js";
import {
  encodeFrame,
  frameLength,
  FRAME_HEADER_BYTES,
  LOG_HEADER_BYTES,
  encodeLogHeader,
  MAX_FRAME_BODY_BYTES,
  MAX_FRAME_PARTS,
} from "../format/log-frame.js";
import { StoreQuotaError, type StoreSession } from "../storage/contract.js";
import { writesRefused } from "../storage-errors.js";
import { need } from "./bytes.js";
import type { MaybePromise } from "../access/key-index.js";
import { LOG_QUEUE_BYTES, COMMIT_BUFFER_OVERHEAD, type BufferAllocator } from "./commit-buffers.js";

/** Idle acknowledgement target from the last append, subject to scheduling and I/O latency. */
export const IDLE_FLUSH_MS = 100;
/** Timer budget from append, including initial flush time: leaves ~55 ms for dispatch and I/O. */
export const IDLE_ARM_MS = 45;
/** Single deferral step while a writer turn is active and expected to acknowledge via its commit. */
export const IDLE_DEFER_STEP_MS = 50;
/** Strict upper cap on idle-ack deferrals so the lying-flush detection window stays bounded. */
export const IDLE_DEFER_MAX_COUNT = 3;
/** Strict total delay cap from the last append before forcing the idle acknowledgement flush. */
export const IDLE_DEFER_MAX_MS = 200;
export const RELAXED_DELAY_MS = 5;

/** Patches only the final body's bytes, synchronously with its LSN assignment. No IO/admission. */
export type AppendSeal = (lastBody: Uint8Array) => void;

export interface LogPosition {
  readonly salt: number;
  /** Chain checksum at `end` (the next frame's seed). */
  readonly chain: number;
  /** Body length: where the next frame goes. */
  readonly end: number;
  /** LSN of the last frame (firstLsn − 1 when none). */
  readonly lastLsn: number;
  /** The header to write next: its generation and slot. */
  readonly generation: number;
  readonly nextSlot: 0 | 1;
  /** The newest boundary a header already acknowledges. */
  readonly acked: { readonly end: number; readonly chain: number; readonly lsn: number };
  readonly rootSequence: number;
}

/** What a recycle switches the log to. */
export interface LogIncarnation {
  readonly salt: number;
  readonly firstLsn: number;
  readonly rootSequence: number;
}

interface Boundary {
  readonly end: number;
  readonly chain: number;
  readonly lsn: number;
}

/**
 * The log has used every committed LSN (`MAX_LSN`, 2^52 − 1): the transaction was not appended and
 * nothing changed. Unreachable in practice (a million commits a second for 142 years).
 */
export class LogExhaustedError extends MinnowError {
  readonly code = "MINNOW_LOG_EXHAUSTED";
  constructor(
    readonly lastLsn: number,
    readonly parts: number,
  ) {
    super(
      `The log cannot take a ${String(parts)}-frame transaction after LSN ${String(lastLsn)}: committed LSNs end at ${String(MAX_LSN)}`,
    );
    this.name = "LogExhaustedError";
  }
}

export class LogAppender {
  readonly #session: StoreSession;
  readonly #strict: boolean;
  #salt: number;
  #chain: number;
  #end: number;
  #lastLsn: number;
  #generation: number;
  #nextSlot: 0 | 1;
  #acked: Boundary;
  /** The newest durable group's boundary. */
  #durable: Boundary;
  #rootSequence: number;
  /** LSN of the last frame encoded (`lastLsn` unless frames are deferred by a recycle). */
  #encodedLsn: number;
  /** Bodies appended since `beginRecycle` (copied), with their first LSNs; null when none is running. */
  #deferred: Array<{ readonly body: Uint8Array; readonly first: number }> | null = null;
  #recycled: Promise<void> | null = null;
  #recycledResolve: (() => void) | null = null;
  /** Frames appended and not yet written to the log file (written by the next flush). */
  #queued: Uint8Array[] = [];
  #queuedBytes = 0;
  #queuedCost = 0;
  #inFlightBytes = 0;
  #deferredBytes = 0;
  #streaming: Promise<number> | null = null;
  #header: Uint8Array | null;
  /** The frame header buffer, charged to the commit buffers until close. */
  get residentBytes(): number {
    return this.#header === null ? 0 : this.#header.byteLength + COMMIT_BUFFER_OVERHEAD;
  }
  #flushing: Promise<void> | null = null;
  #scheduled = false;
  #idle: ReturnType<typeof setTimeout> | null = null;
  #idleDefers = 0;
  #lastAppendAt = performance.now();
  #failure: Error | null = null;
  #refused: StoreQuotaError | null = null;
  /** The cut that settles a refusal, while it runs. */
  #settling: Promise<void> | null = null;
  /** Relaxed mode: frames written since the last completed flush, kept until it completes. */
  #unflushed: Uint8Array[] = [];
  /** Body length that is known flushed: `#unflushed`, then `#queued`, start there. */
  #flushedEnd: number;
  readonly #waiters: Array<{
    readonly lsn: number;
    /** `stored`: it waits on through a refusal that leaves its frames to `recover`. */
    readonly kept: boolean;
    readonly resolve: () => void;
    readonly reject: (error: Error) => void;
  }> = [];
  /** What `close` reported when it lost acknowledged frames: a receipt asked later hears it too. */
  #lost: Error | null = null;
  /** A refused reset (`refuseRecycle`, relaxed mode): the incarnation `recover` switches to. */
  #switch: LogIncarnation | null = null;
  readonly #onFailure: (error: Error) => void;
  /** Frames flushed (diagnostics) and bytes appended. */
  flushes = 0;
  bytes = 0;

  constructor(
    session: StoreSession,
    position: LogPosition,
    strict: boolean,
    onFailure: (error: Error) => void,
    readonly buffers?: BufferAllocator,
    readonly checkAppend?: () => void,
    readonly afterBuffersSettled?: () => void,
    readonly shouldDeferIdle?: () => boolean,
  ) {
    this.#header = buffers?.create(LOG_HEADER_BYTES) ?? null;
    this.#session = session;
    this.#strict = strict;
    this.#salt = position.salt;
    this.#chain = position.chain;
    this.#end = position.end;
    this.#lastLsn = position.lastLsn;
    this.#encodedLsn = position.lastLsn;
    this.#generation = position.generation;
    this.#nextSlot = position.nextSlot;
    this.#acked = position.acked;
    this.#durable = { end: position.end, chain: position.chain, lsn: position.lastLsn };
    this.#flushedEnd = position.end;
    this.#rootSequence = position.rootSequence;
    this.#onFailure = onFailure;
  }

  /**
   * Native prepaid WAL frames remain active through queueing and acknowledgement. Frames a refusal
   * left in memory are not: nothing writes them until `recover` is asked to (`heldBytes`).
   */
  get hasPendingWork(): boolean {
    if (this.#refused !== null) return this.#streaming !== null || this.#settling !== null;
    return (
      this.#streaming !== null ||
      this.#queuedBytes > 0 ||
      this.#inFlightBytes > 0 ||
      this.#deferredBytes > 0
    );
  }

  get lastLsn(): number {
    return this.#lastLsn;
  }

  get durableLsn(): number {
    return this.#durable.lsn;
  }

  get end(): number {
    return this.#end;
  }

  get failure(): Error | null {
    return this.#failure;
  }

  /** The refusal of space that ended appends, or null. `failure` stays null then. */
  get refused(): StoreQuotaError | null {
    return this.#refused;
  }

  /** Relaxed commits acknowledged and not stored: frames a refused flush left in memory. */
  get unsaved(): boolean {
    return !this.#strict && this.#refused !== null && this.#durable.lsn < this.#lastLsn;
  }

  /** What `recover` has to write for them, at most. */
  get unsavedBytes(): number {
    return this.unsaved ? this.#inFlightBytes + this.#queuedCost + this.#deferredBytes : 0;
  }

  /** Buffer bytes of the frames a refusal left in memory: held until `recover` or `close`. */
  get heldBytes(): number {
    if (this.#refused === null) return 0;
    let bytes = this.#inFlightBytes + this.#queuedCost;
    for (const { body } of this.#deferred ?? []) bytes += body.length + COMMIT_BUFFER_OVERHEAD;
    return bytes;
  }

  /** Buffer bytes `recover` takes beside `heldBytes`: it frames deferred bodies one by one. */
  get recoverNeeds(): number {
    return this.#switch === null ? 0 : this.#deferredBytes;
  }

  #check(): void {
    if (this.#failure !== null) throw this.#failure;
    if (this.#refused !== null) throw this.#refused;
  }

  /**
   * Whether `append(body)` will assign an LSN and queue synchronously without streaming, waiting
   * for a drain, or deferring across an active log recycle.
   */
  canAppendSync(bodyLength: number): boolean {
    if (this.#streaming !== null || this.#deferred !== null) return false;
    const frameParts = Math.max(1, Math.ceil(bodyLength / MAX_FRAME_BODY_BYTES));
    const framed = bodyLength + frameParts * (40 + COMMIT_BUFFER_OVERHEAD);
    return (
      this.buffers === undefined ||
      (framed <= LOG_QUEUE_BYTES &&
        this.#queuedCost + this.#inFlightBytes + this.#deferredBytes + framed <= LOG_QUEUE_BYTES)
    );
  }

  /**
   * Queues one transaction (one or more frames); returns its last LSN, waiting only under
   * bounded-queue pressure. A transaction
   * whose last frame would pass `MAX_LSN` (committed LSNs end there; pending statement seqs lie
   * above it) is refused with `LogExhaustedError` before anything changes;
   * so is one too large for the log.
   */
  append(body: Uint8Array, seal?: AppendSeal): MaybePromise<number> {
    this.#check();
    this.checkAppend?.();
    if (this.#streaming !== null) return this.#streaming.then(() => this.append(body, seal));
    const frameParts = Math.max(1, Math.ceil(body.length / MAX_FRAME_BODY_BYTES));
    const framed = body.length + frameParts * (40 + COMMIT_BUFFER_OVERHEAD);
    if (this.buffers !== undefined && framed > LOG_QUEUE_BYTES)
      return this.appendStream(
        body.length,
        (out, offset) => {
          out.set(body.subarray(offset, offset + out.length));
        },
        seal,
      );
    if (
      this.buffers !== undefined &&
      this.#queuedCost + this.#inFlightBytes + this.#deferredBytes + framed > LOG_QUEUE_BYTES
    ) {
      const drain = this.#deferred !== null ? this.#recycled : this.flushEncoded();
      return need(drain).then(() => this.append(body, seal));
    }
    const parts = Math.max(1, Math.ceil(body.length / MAX_FRAME_BODY_BYTES));
    if (parts > MAX_FRAME_PARTS) throw new RangeError("A transaction is too large for the log");
    this.#lastAppendAt = performance.now();
    const first = this.#lastLsn + 1;
    if (first + parts - 1 > MAX_LSN) throw new LogExhaustedError(this.#lastLsn, parts);
    if (this.#deferred !== null) {
      // A recycle is switching incarnations: keep the body (the caller may reuse its buffer).
      const copy = this.buffers?.create(body.length) ?? new Uint8Array(body.length);
      try {
        copy.set(body);
        seal?.(copy);
        this.#deferred.push({ body: copy, first });
      } catch (error) {
        this.buffers?.release(copy);
        throw error;
      }
      this.#deferredBytes += framed;
      this.#lastLsn = first + parts - 1;
      return this.#lastLsn;
    }
    this.#encode(body, first, parts, seal);
    this.#schedule();
    return this.#lastLsn;
  }

  /**
   * Buffer bytes that appending a one-frame body of `length` bytes takes now, and that it and
   * what is already queued or deferred still take until written: the frames of deferred bodies and
   * the buffer that joins a group's frames.
   */
  appendNeeds(length: number): number {
    const framed = frameLength(length) + COMMIT_BUFFER_OVERHEAD;
    return 3 * framed + this.#queuedBytes + this.#deferredBytes;
  }

  /** The end of the work that holds buffers now: a streamed append, a recycle, or the writes of
   * what is queued. Null when none does. */
  drain(): Promise<unknown> | null {
    if (this.#streaming !== null) return this.#streaming;
    if (this.#deferredBytes > 0) return this.#recycled;
    return this.#queuedBytes + this.#inFlightBytes > 0 ? this.flushEncoded() : null;
  }

  /** Encodes one transaction's frames at `first …` and queues them (all or nothing). */
  #encode(body: Uint8Array, first: number, parts: number, seal?: AppendSeal): void {
    // Frames are encoded first and committed together: a failure leaves the log unchanged.
    const frames: Uint8Array[] = [];
    let chain = this.#chain;
    try {
      for (let part = 0; part < parts; part++) {
        const slice =
          parts === 1
            ? body
            : body.subarray(part * MAX_FRAME_BODY_BYTES, (part + 1) * MAX_FRAME_BODY_BYTES);
        const output = this.buffers?.create(frameLength(slice.length));
        try {
          // Include allocation observers BEFORE the seal too. After it, only checksum,
          // private queue updates and LSN assignment run: no external callback or await.
          if (part === parts - 1) seal?.(slice);
          const frame = encodeFrame(
            { salt: this.#salt, lsn: first + part, partIndex: part, partCount: parts },
            slice,
            chain,
            output,
          );
          chain = frame.chain;
          frames.push(frame.bytes);
        } catch (error) {
          if (output) this.buffers?.release(output);
          throw error;
        }
      }
    } catch (error) {
      for (const frame of frames) this.buffers?.release(frame);
      throw error;
    }
    this.#chain = chain;
    for (const bytes of frames) {
      this.#end += bytes.length;
      this.bytes += bytes.length;
      this.#queued.push(bytes);
      this.#queuedBytes += bytes.length;
      this.#queuedCost += bytes.length + COMMIT_BUFFER_OVERHEAD;
    }
    this.#encodedLsn = first + parts - 1;
    if (this.#deferred === null) this.#lastLsn = this.#encodedLsn;
  }

  /**
   * Bounded multipart append. Only complete transactions advance the header boundary. A crash
   * after any prefix is discarded by the existing incremental scanner. Other appends wait so
   * every part keeps its existing contiguous LSN and byte position.
   */
  appendStream(
    length: number,
    fill: (body: Uint8Array, offset: number) => MaybePromise<void>,
    seal?: AppendSeal,
  ): Promise<number> {
    this.#check();
    if (this.#streaming !== null)
      return this.#streaming.then(() => this.appendStream(length, fill, seal));
    const parts = Math.max(1, Math.ceil(length / MAX_FRAME_BODY_BYTES));
    if (parts > MAX_FRAME_PARTS) throw new RangeError("A transaction is too large for the log");
    const run = (async () => {
      if (this.#recycled !== null) await this.#recycled;
      await this.flushEncoded();
      this.#check();
      const first = this.#lastLsn + 1;
      if (first + parts - 1 > MAX_LSN) throw new LogExhaustedError(this.#lastLsn, parts);
      let chain = this.#chain;
      let end = this.#end;
      try {
        for (let part = 0; part < parts; part++) {
          const offset = part * MAX_FRAME_BODY_BYTES;
          const bodyLength = Math.min(MAX_FRAME_BODY_BYTES, length - offset);
          const bytes =
            this.buffers?.create(frameLength(bodyLength)) ??
            new Uint8Array(frameLength(bodyLength));
          let queued = false;
          try {
            const body = bytes.subarray(FRAME_HEADER_BYTES, FRAME_HEADER_BYTES + bodyLength);
            await fill(body, offset);
            // A sealed transaction linearizes with its LAST frame. All prior frames and
            // every async encoder/drain are done. Queue the last frame instead of awaiting
            // storage here: seal -> checksum -> queue -> LSN is one synchronous section.
            // Its existing frame charge moves to the queue, with no copy or new credit.
            const last = (seal !== undefined || !this.#strict) && part === parts - 1;
            if (last) {
              // Relaxed: the commit is acknowledged at its LSN, so the parts no memory keeps must
              // be stored before it has one. A refusal here still refuses the commit.
              if (!this.#strict && part > 0) {
                await this.#session.flushLog();
                this.#check();
                this.#flushedEnd = end;
              }
              seal?.(body);
            }
            const frame = encodeFrame(
              { salt: this.#salt, lsn: first + part, partIndex: part, partCount: parts },
              body,
              chain,
              bytes,
            );
            // Resolution transfers responsibility for retained copies to storage; see #writeQueued.
            if (last) {
              this.#queued.push(bytes);
              this.#queuedBytes += bytes.length;
              this.#queuedCost += bytes.length + COMMIT_BUFFER_OVERHEAD;
              queued = true;
            } else await this.#session.appendLog(bytes);
            chain = frame.chain;
            end += bytes.length;
          } finally {
            if (!queued) this.buffers?.release(bytes);
          }
          this.#check();
        }
        this.bytes += end - this.#end;
        this.#end = end;
        this.#chain = chain;
        this.#encodedLsn = first + parts - 1;
        this.#lastLsn = this.#encodedLsn;
        this.#lastAppendAt = performance.now();
        this.#schedule();
        return this.#lastLsn;
      } catch (error) {
        await this.#failed(error);
        throw this.#failure ?? need(this.#refused);
      }
    })();
    this.#streaming = run;
    void run
      .finally(() => {
        this.#streaming = null;
      })
      .catch(() => undefined);
    return run;
  }

  /** Transactions deferred by the running recycle. */
  get deferredCount(): number {
    return this.#deferred?.length ?? 0;
  }

  /** True while a recycle defers appends. */
  get recycling(): boolean {
    return this.#deferred !== null;
  }

  /** Starts a recycle: returns the cut (every LSN ≤ it is in the old log). See "Recycling". */
  beginRecycle(): number {
    this.#check();
    if (this.#deferred !== null || this.#streaming !== null)
      throw new RangeError("A log recycle or streamed append is already running");
    this.#deferred = [];
    this.#recycled = new Promise<void>((resolve) => {
      this.#recycledResolve = resolve;
    });
    return this.#encodedLsn;
  }

  /** Makes every encoded frame (through the cut, during a recycle) durable. */
  async flushEncoded(): Promise<void> {
    this.#check();
    while (this.#durable.lsn < this.#encodedLsn) {
      if (this.#flushing !== null) await this.#flushing;
      else await this.#flush();
      this.#check();
    }
    if (this.#flushing !== null) await this.#flushing;
  }

  /**
   * Starts `incarnation` (the log was reset after the root naming it was published): empty at the
   * cut, with fresh header slots; then writes the deferred bodies as its first frames.
   */
  async finishRecycle(incarnation: LogIncarnation): Promise<void> {
    if (this.#deferred === null) throw new RangeError("No log recycle is running");
    if (this.#flushing !== null) await this.#flushing;
    this.#switchTo(incarnation);
  }

  #switchTo(incarnation: LogIncarnation): void {
    const deferred = this.#deferred;
    if (deferred === null) throw new RangeError("No log recycle is running");
    if (this.#idle !== null) {
      clearTimeout(this.#idle);
      this.#idle = null;
      this.#idleDefers = 0;
    }
    const cut = incarnation.firstLsn - 1;
    if (cut !== this.#encodedLsn || this.#durable.lsn !== cut)
      throw new RangeError("The new incarnation does not start at the durable cut");
    const salt = incarnation.salt >>> 0;
    this.#salt = salt;
    this.#chain = salt;
    this.#end = 0;
    this.#generation = 1;
    this.#nextSlot = 0;
    this.#acked = { end: 0, chain: salt, lsn: cut };
    this.#durable = { end: 0, chain: salt, lsn: cut };
    this.#flushedEnd = 0;
    this.#rootSequence = incarnation.rootSequence;
    this.#release(deferred);
  }

  /** Ends a recycle that did not switch: the deferred bodies go to the current log. Before its
   * root is prepared the engine may call it at any time (`#yieldRecycle`); the recycle then finds
   * `recycling` false and gives up. */
  abandonRecycle(): void {
    const deferred = this.#deferred;
    if (deferred === null) return;
    this.#release(deferred);
  }

  /**
   * A recycle failed after its root was, or may have been, published: which log a reopen reads is
   * unknown, so the appender fails, and waiters on the deferred reject.
   */
  failRecycle(cause: unknown): void {
    if (this.#deferred === null) return;
    this.#dropDeferred();
    this.#fail(cause);
    this.#endRecycle();
  }

  /**
   * The root that names `incarnation` is published, and storage refused what was left of the
   * switch. The outcome is known: that root covers the log through the cut, a reopen reads nothing
   * more of it, and the deferred bodies are in memory only. See "Recycling".
   */
  refuseRecycle(incarnation: LogIncarnation, refusal: StoreQuotaError): void {
    if (this.#deferred === null) return;
    if (this.#strict) this.#dropDeferred();
    else this.#switch = incarnation;
    const refused = (this.#refused ??= writesRefused(refusal));
    if (this.#idle !== null) clearTimeout(this.#idle);
    this.#idle = null;
    this.#onFailure(refused);
    this.#endRecycle();
    this.#refuseWaiters(refused);
  }

  #dropDeferred(): void {
    for (const item of this.#deferred ?? []) this.buffers?.release(item.body);
    this.#deferred = null;
    this.#deferredBytes = 0;
  }

  #endRecycle(): void {
    this.#recycledResolve?.();
    this.#recycled = null;
    this.#recycledResolve = null;
  }

  #release(deferred: ReadonlyArray<{ readonly body: Uint8Array; readonly first: number }>): void {
    const last = this.#lastLsn;
    this.#deferred = null;
    let released = 0;
    try {
      for (const { body, first } of deferred) {
        const parts = Math.max(1, Math.ceil(body.length / MAX_FRAME_BODY_BYTES));
        try {
          this.#encode(body, first, parts);
        } finally {
          this.buffers?.release(body);
          released++;
        }
      }
    } catch (error) {
      this.#fail(error);
    } finally {
      for (let k = released; k < deferred.length; k++)
        this.buffers?.release(need(deferred[k]).body);
    }
    this.#deferredBytes = 0;
    this.#lastLsn = last;
    this.#endRecycle();
    if (this.#lastLsn > this.#durable.lsn) this.#schedule();
  }

  #schedule(): void {
    if (this.#refused !== null) return;
    if (this.#idle !== null) {
      clearTimeout(this.#idle);
      this.#idle = null;
      this.#idleDefers = 0;
    }
    if (this.#scheduled || this.#flushing !== null) return;
    this.#scheduled = true;
    const start = () => {
      this.#scheduled = false;
      void this.#flush();
    };
    if (this.#strict) queueMicrotask(start);
    else setTimeout(start, RELAXED_DELAY_MS);
  }

  /** Resolves when every frame with LSN ≤ `lsn` is durable; null when already so. */
  durable(lsn: number): Promise<void> | null {
    if (this.#failure !== null) return Promise.reject(this.#failure);
    if (lsn <= this.#durable.lsn) return null;
    // Refused: not stored, once the cut that settles it has run.
    if (this.#refused !== null) {
      const refused = this.#refused;
      return (this.#settling ?? Promise.resolve()).then(() => {
        throw this.#failure ?? refused;
      });
    }
    return this.#wait(lsn, false);
  }

  /**
   * `durable`, for the receipt of a commit. A refusal leaves a relaxed commit acknowledged and in
   * memory, so "nothing was stored" would not stay true: this waits until `recover` has stored it,
   * and rejects only when that can no longer happen (the appender fails, or `close` loses it).
   */
  stored(lsn: number): Promise<void> | null {
    if (this.#strict || this.#failure !== null || lsn <= this.#durable.lsn)
      return this.durable(lsn);
    if (this.#lost !== null) return Promise.reject(this.#lost);
    return this.#wait(lsn, true);
  }

  #wait(lsn: number, kept: boolean): Promise<void> {
    return new Promise((resolve, reject) => {
      this.#waiters.push({ lsn, kept, resolve, reject });
      if (!this.#scheduled && this.#flushing === null) this.#schedule();
    });
  }

  /** A refusal is settled: every waiter hears it, except those whose frames `recover` may store. */
  #refuseWaiters(refused: Error): void {
    for (const waiter of this.#waiters.splice(0))
      if (waiter.kept && this.unsaved && this.#failure === null) this.#waiters.push(waiter);
      else waiter.reject(this.#failure ?? refused);
  }

  /** Flushes everything queued now; resolves when it is durable (after a running recycle). */
  async flush(): Promise<void> {
    this.#check();
    if (this.#streaming !== null) await this.#streaming;
    this.#check();
    if (this.#recycled !== null) await this.#recycled;
    this.#check();
    const target = this.#lastLsn;
    while (this.#durable.lsn < target) {
      if (this.#flushing !== null) await this.#flushing;
      else await this.#flush();
      this.#check();
    }
  }

  #flush(): Promise<void> {
    if (this.#flushing !== null) return this.#flushing;
    if (this.#refused !== null) return Promise.resolve();
    const group: Boundary = { end: this.#end, chain: this.#chain, lsn: this.#encodedLsn };
    if (group.lsn <= this.#durable.lsn) return Promise.resolve();
    const run = (async () => {
      try {
        await this.#writeQueued();
        await this.#writeHeader(this.#durable);
        await this.#session.flushLog();
        this.flushes += 1;
        this.#durable = group;
        this.#flushedEnd = group.end;
        this.#dropUnflushed();
      } catch (error) {
        await this.#failed(error);
        return;
      } finally {
        this.#flushing = null;
      }
      this.#settle();
      this.afterBuffersSettled?.();
      if (this.#encodedLsn > this.#durable.lsn) this.#schedule();
      else this.#armIdle();
    })();
    this.#flushing = run;
    return run;
  }

  /**
   * Writes the queued frames as one bounded append. The input charge ends when appendLog resolves;
   * any retained adapter copies belong to storage (IDB currently batches up to 4 MiB). Storage
   * must charge/backpressure those copies itself; they are not encoded-frame ownership here.
   */
  async #writeQueued(): Promise<void> {
    if (this.#queued.length === 0) return;
    const frames = this.#queued;
    const size = this.#queuedBytes;
    this.#queued = [];
    this.#queuedBytes = 0;
    let joined: Uint8Array | null = null;
    this.#inFlightBytes = this.#queuedCost;
    this.#queuedCost = 0;
    try {
      let bytes = need(frames[0]);
      if (frames.length > 1) {
        joined = this.buffers?.create(size) ?? new Uint8Array(size);
        this.#inFlightBytes += size + COMMIT_BUFFER_OVERHEAD;
        let at = 0;
        for (const frame of frames) {
          joined.set(frame, at);
          at += frame.length;
        }
        bytes = joined;
      }
      await this.#session.appendLog(bytes);
    } finally {
      if (joined !== null) this.buffers?.release(joined);
      if (this.#strict) {
        for (const frame of frames) this.buffers?.release(frame);
        this.#inFlightBytes = 0;
      } else {
        // Acknowledged already: kept (and counted) until the flush that makes them durable.
        for (const frame of frames) this.#unflushed.push(frame);
        if (joined !== null) this.#inFlightBytes -= size + COMMIT_BUFFER_OVERHEAD;
      }
    }
  }

  #dropUnflushed(): void {
    if (this.#strict) return;
    for (const frame of this.#unflushed.splice(0)) this.buffers?.release(frame);
    this.#inFlightBytes = 0;
  }

  /**
   * After a refusal, called when there may be room again: settles the log and, in relaxed mode,
   * writes the acknowledged frames it kept. Rejects with the `StoreQuotaError` while there is no
   * room; then nothing changed and it may be called again. Appends stay refused either way. The
   * refusal may have met other work of the engine, which has stopped appending: then what the log
   * holds is flushed first, and the cut to its own end only makes the session usable again
   * (contract.ts "Refused space").
   */
  async recover(): Promise<void> {
    if (this.#failure !== null) throw this.#failure;
    if (this.#refused === null)
      await this.flush().catch((error: unknown) => {
        if (this.#refused === null) throw error;
      });
    if (this.#settling !== null) await this.#settling;
    if (this.#flushing !== null) await this.#flushing;
    const failure = this.failure;
    if (failure !== null) throw failure;
    const run = (async () => {
      try {
        await this.#session.truncateLog(this.#flushedEnd);
        if (this.#switch !== null) {
          await this.#session.resetLog();
          this.#switchTo(this.#switch);
          this.#switch = null;
        }
        if (!this.unsaved) return;
        const group: Boundary = { end: this.#end, chain: this.#chain, lsn: this.#encodedLsn };
        for (const frame of this.#queued.splice(0)) this.#unflushed.push(frame);
        this.#inFlightBytes += this.#queuedCost;
        this.#queuedBytes = 0;
        this.#queuedCost = 0;
        for (const frame of this.#unflushed) await this.#session.appendLog(frame);
        await this.#writeHeader(this.#durable);
        await this.#session.flushLog();
        this.#durable = group;
        this.#flushedEnd = group.end;
        this.#dropUnflushed();
        this.#settle();
      } catch (error) {
        if (!(error instanceof StoreQuotaError)) this.#fail(error);
        throw error;
      } finally {
        this.#flushing = null;
      }
    })();
    this.#flushing = run.catch(() => undefined);
    await run;
  }

  /** A write to the log failed: refused space is settled (see the header), all else fails. */
  async #failed(error: unknown): Promise<void> {
    if (!(error instanceof StoreQuotaError) || this.#failure !== null) {
      this.#fail(error);
      return;
    }
    if (this.#refused !== null) return;
    const refused = writesRefused(error);
    this.#refused = refused;
    if (this.#idle !== null) clearTimeout(this.#idle);
    this.#idle = null;
    // Before anything runs on the session again: the engine stops every writer in this call.
    this.#onFailure(refused);
    const settling = (async () => {
      try {
        await this.#session.truncateLog(this.#flushedEnd);
      } catch (cut) {
        // Relaxed frames are still held, and `recover` cuts before it writes: try again there.
        if (!this.#strict && cut instanceof StoreQuotaError) return;
        this.#fail(
          new AggregateError([error, cut], "Refused log bytes could not be removed", {
            cause: error,
          }),
        );
        return;
      }
      if (this.#strict) {
        for (const frame of this.#queued.splice(0)) this.buffers?.release(frame);
        this.#queuedBytes = 0;
        this.#queuedCost = 0;
      }
    })();
    this.#settling = settling;
    await settling;
    this.#settling = null;
    this.#refuseWaiters(refused);
    // Often no statement or step of the engine is running whose end would reclaim.
    this.afterBuffersSettled?.();
  }

  async #writeHeader(ack: Boundary): Promise<void> {
    const output = this.#header ?? undefined;
    const header = encodeLogHeader(
      {
        salt: this.#salt,
        generation: this.#generation,
        ackEnd: ack.end,
        ackChain: ack.chain,
        ackLsn: ack.lsn,
        rootSequence: this.#rootSequence,
      },
      output,
    );
    await this.#session.writeLogHeader(this.#nextSlot, header);
    this.#generation += 1;
    this.#nextSlot = this.#nextSlot === 0 ? 1 : 0;
    this.#acked = ack;
  }

  #armIdle(delay?: number): void {
    if (this.#acked.lsn >= this.#durable.lsn || this.#idle !== null) return;
    if (delay === undefined) this.#idleDefers = 0;
    const waitMs = delay ?? Math.max(0, IDLE_ARM_MS - (performance.now() - this.#lastAppendAt));
    this.#idle = setTimeout(() => {
      this.#idle = null;
      void this.#idleFlush();
    }, waitMs);
    const timer = this.#idle as { unref?: () => void };
    timer.unref?.();
  }

  async #idleFlush(): Promise<void> {
    if (
      this.#failure !== null ||
      this.#refused !== null ||
      this.#flushing !== null ||
      this.#scheduled ||
      this.#streaming !== null
    )
      return;
    if (this.#acked.lsn >= this.#durable.lsn) return;
    if (this.shouldDeferIdle?.() === true && this.#idleDefers < IDLE_DEFER_MAX_COUNT) {
      const remaining = IDLE_DEFER_MAX_MS - (performance.now() - this.#lastAppendAt);
      if (remaining > 0) {
        this.#idleDefers += 1;
        this.#armIdle(Math.min(IDLE_DEFER_STEP_MS, remaining));
        return;
      }
    }
    this.#idleDefers = 0;
    const run = (async () => {
      try {
        await this.#writeHeader(this.#durable);
        await this.#session.flushLog();
      } catch (error) {
        await this.#failed(error);
      } finally {
        this.#flushing = null;
      }
      if (this.#encodedLsn > this.#durable.lsn) this.#schedule();
    })();
    this.#flushing = run;
    await run;
  }

  #settle(): void {
    for (let k = this.#waiters.length - 1; k >= 0; k--) {
      const waiter = this.#waiters[k];
      if (waiter !== undefined && waiter.lsn <= this.#durable.lsn) {
        this.#waiters.splice(k, 1);
        waiter.resolve();
      }
    }
  }

  #fail(error: unknown): void {
    if (this.#failure !== null) return;
    this.#failure = new WritePathFailedError({ cause: error });
    for (const waiter of this.#waiters.splice(0)) waiter.reject(this.#failure);
    this.#onFailure(this.#failure);
  }

  /** Flushes, acknowledges the newest group in a header, and stops the idle timer. */
  async close(): Promise<void> {
    try {
      if (this.#idle !== null) {
        clearTimeout(this.#idle);
        this.#idle = null;
      }
      if (this.#streaming !== null) await this.#streaming.catch(() => undefined);
      if (this.#flushing !== null) await this.#flushing;
      if (this.#settling !== null) await this.#settling;
      if (this.#failure === null && this.#refused === null)
        try {
          await this.flush();
          if (this.#flushing !== null) await this.#flushing;
          if (this.#acked.lsn < this.#durable.lsn) {
            await this.#writeHeader(this.#durable);
            await this.#session.flushLog();
          }
          return;
        } catch (error) {
          // Refused: a strict commit's caller has the error, and a header only saves replay work.
          if (this.failure !== null || !(error instanceof StoreQuotaError)) throw error;
        }
      // One last try to store what relaxed commits acknowledged. Only its refusal is reported.
      const unsaved =
        this.unsaved && this.failure === null
          ? await this.recover().then(
              () => null,
              (error: unknown) => (error instanceof Error ? error : new Error(String(error))),
            )
          : null;
      this.#dropUnflushed();
      for (const frame of this.#queued.splice(0)) this.buffers?.release(frame);
      this.#queuedBytes = 0;
      this.#queuedCost = 0;
      this.#dropDeferred();
      if (unsaved !== null) {
        this.#lost = unsaved;
        for (const waiter of this.#waiters.splice(0)) waiter.reject(unsaved);
        throw unsaved;
      }
    } finally {
      if (this.#header !== null) this.buffers?.release(this.#header);
      this.#header = null;
    }
  }

  /** The position a log reset or a root needs (salt, LSNs). */
  position(): { salt: number; lastLsn: number; end: number } {
    return { salt: this.#salt, lastLsn: this.#lastLsn, end: this.#end };
  }
}
