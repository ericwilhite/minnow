import { ownedController, ownedSignal } from "../signals.js";
import { replaySummary } from "../lower/create.js";
import type { LiveHandle } from "../live/runtime.js";
import {
  SnapshotConnection,
  SnapshotHandleError,
  isSnapshotOp,
  type OwnerSnapshotOperations,
} from "./snapshot-connection.js";
import { OwnedAdminReply } from "./admin-reply.js";
/**
 * The owner's protocol server: connections, request admission and outcomes, per-session ordering,
 * the idle-transaction timeout, result streaming with release windows, cancellation, liveness and
 * error mapping (protocol.ts), over an `OwnerEngine` (engine.ts, composed by compose.ts).
 *
 * ## One task per message, synchronous when it can be
 * Each incoming message is handled inside its `message` event. A request whose session is idle
 * starts at once, in that task; a point read the engine serves synchronously (`runNow`) is
 * admitted, run, settled and answered with one `postMessage` before the handler returns: no
 * promise, microtask or timer (ruling R6). Everything else continues asynchronously.
 *
 * ## Sessions
 * Requests of one session run one at a time, in arrival order (a FIFO per session). A session is
 * created on first use; session 0 is the connection's default session.
 *
 * ## Ledger (outcomes.ts; rulings R9, R12, R16, R18.2)
 * The server derives each request's ledger identity (`ledgerScope`, `ledgerIdentity`) when the
 * request reaches the head of its session's queue, admits it, and once answered applies
 * `ledgerAction`: the write path records commits; the server records failures of would-be commits
 * and session-scoped `statement` outcomes, and settles the rest. A resent request that is not
 * resendable is never executed on a new connection: the ledger answers it, or it fails with
 * `SessionLostError`.
 *
 * ## Results (rulings R3, R16.5)
 * The server drains the executor's stream with `poll()` and posts what was queued in one message,
 * awaiting `next()` only when nothing is ready. Under strict durability a frame waits for
 * `engine.durable(frame.requiresLsn)` first. Posted frames stay charged until the client's
 * `release` covers them, or the connection ends.
 *
 * ## Ending a connection
 * `bye`, a newer generation's `hello` from the same client, the client's liveness lock released
 * (`watchLiveness`), or `stepDown`: running requests are aborted up to the commit boundary, every
 * posted frame is released, every stream cancelled, every session rolled back and ended in the
 * ledger (`endSession`).
 */
import { RequestExpiredError, SessionLostError, DatabaseReplacedError } from "../errors.js";
import { LIVENESS_IDLE_RELEASE_MS } from "./election.js";
import { beginTask } from "../exec/pipeline.js";
import { QueryCancelledError } from "../exec/errors.js";
import type { ResultFrame, ResultStream } from "../exec/result.js";
import type { ReturnPool } from "../exec/return-pool.js";
import type { Admission, Outcome } from "../format/ledger.js";
import { CLIENT_RETRY_WINDOW_MS, MAX_OUTSTANDING_REQUESTS } from "../format/ledger.js";
import { BATCH_TARGET_BYTES } from "../vector/vector.js";
import type {
  EngineSession,
  OwnerEngine,
  PlannedStatement,
  Run,
  RunContext,
  RunOutcome,
  SyncRun,
} from "./engine.js";
import { IdleTransactionTimer } from "./engine.js";
import {
  CancelledError,
  CommittedWithoutResultError,
  RecordedFailureError,
  TransactionEndedError,
  toWireError,
} from "./errors.js";
import { transferFor, type FramePayload } from "./frame.js";
import { classifyStatementText } from "./sequence.js";
import { ledgerAction, ledgerIdentity, ledgerScope, type AnsweredRequest } from "./outcomes.js";
import {
  ABANDONED_STREAM_MS,
  ALIVE_INTERVAL_MS,
  DEFAULT_TRANSACTION_IDLE_TIMEOUT_MS,
  DEFAULT_RESULT_WINDOW_BYTES,
  LEASE_RELEASE_FAILURE_CONTEXT,
  PROTOCOL_VERSION,
  ProtocolError,
  parseClientMessage,
  type ClientMessage,
  type Hello,
  type OwnerMessage,
  type Request,
  type StatementRequest,
  type StatementSummary,
  type StepDown,
  type WireColumnMeta,
} from "./protocol.js";
import type { PhysicalType } from "../types.js";

/** The slice of a MessagePort the server needs (a Worker's own scope works too). */
export interface ServerPort {
  postMessage(message: unknown, transfer: Transferable[]): void;
  onmessage: ((event: MessageEvent) => void) | null;
  close?(): void;
}

export interface OwnerServerOptions {
  /** Unrecoverable native replacement: the host releases this owner and its lease. */
  readonly onFatal?: (error: unknown) => void;
  /** Native portable archive operations, owned by this worker composition. */
  readonly snapshots?: OwnerSnapshotOperations;
  /** Random per owner worker. */
  readonly ownerId: string;
  /** The storage fence epoch held. */
  readonly epoch: number;
  readonly build: string;
  /** The protocol this owner speaks; `PROTOCOL_VERSION` (other values are for skew tests). */
  readonly protocol?: number;
  readonly now?: () => number;
  readonly transactionIdleTimeoutMs?: number;
  readonly aliveIntervalMs?: number;
  readonly abandonedStreamMs?: number;
  /**
   * Watches a client's liveness lock (election.ts): `gone` aborts when the owner is granted the
   * client's lock, meaning the client released it while holding pins or live requests (it is
   * gone). The browser host passes a Web Locks implementation; absent, liveness is not watched.
   */
  readonly watchLiveness?: (lockName: string) => { readonly gone: AbortSignal; stop(): void };
  /** The Web Locks client id holding this owner's host lock, sent in `welcome` (null: unknown). */
  readonly lockHolder?: string | null;
}

export interface OwnerServerStats {
  readonly connections: number;
  /** Requests answered inside their message event, with no await (ruling R6). */
  readonly synchronous: number;
  readonly asynchronous: number;
  /** Frames posted and not yet released, across connections. */
  readonly outstandingFrames: number;
}

/** A running request's controls. */
interface Running {
  readonly abort: AbortController;
  readonly session: number | null;
  readonly retry: boolean;
  live: boolean;
  /** `cancel { close: true }` was asked: end with `done { closedEarly }`. */
  closeEarly: boolean;
  cancelled: boolean;
  /** Why the owner stopped it, when not the client's cancel: the error the client gets. */
  lost: Error | null;
  /** The run, once started: its `reachedCommit` makes cancellation a no-op. */
  run: Run | null;
}

interface QueuedDelivery {
  cancelled: boolean;
  close: boolean;
  lost?: boolean;
  text?: string | null;
}

/** Only a first delivery stopped before commit can prove it had no effect. An unrecorded
 * resend stopped by replacement answers uncertainty, not a new outcome for its sequence. */
function replacementLoss(
  seq: number,
  retry: boolean,
  reachedCommit = false,
  lost: "transaction" | "result" = "transaction",
): SessionLostError {
  return new SessionLostError(lost, seq, retry || reachedCommit ? "unknown" : "none");
}

interface Stream {
  readonly results: ResultStream;
  readonly session: number | null;
  /** Posted, unreleased, in sequence order. */
  readonly posted: ResultFrame[];
  finished: boolean;
  live: boolean;
  lastActivityMs: number;
}

interface SessionSlot {
  readonly id: number;
  engine: EngineSession | null;
  readonly queue: Array<() => void | Promise<void>>;
  busy: boolean;
  readonly timer: IdleTransactionTimer;
  /** Requests running or queued, for the idle timer. */
  pending: number;
  /** Terminal callback request, reclaimed only after every queued task finished. */
  retireSequence: number | null;
  /**
   * Running or queued tasks that are not autocommit DML. While it is zero and the session holds
   * no transaction, a read-only statement need not wait behind the queue (see #bypasses).
   */
  blocking: number;
  /** Bypassing reads still running: requests queued after them wait for them (#serveBeside). */
  readonly bypassing: Set<Promise<void>>;
  /**
   * The seqs of the BEGINs that name the open transaction (protocol.ts
   * `RequestHeader.transaction`): the one that opened it, and any BEGIN sent while it was open.
   */
  readonly transaction: Set<number>;
}

/** How many ended transactions' answers a connection remembers, for duplicate ends. */
const ENDED_TRANSACTIONS_KEPT = 256;

const hexToBytes = (hex: string): Uint8Array => {
  const bytes = new Uint8Array(hex.length >> 1);
  for (let i = 0; i < bytes.length; i++)
    bytes[i] = Number.parseInt(hex.slice(2 * i, 2 * i + 2), 16);
  return bytes;
};

const errorCode = (error: unknown): string => {
  if (typeof error === "object" && error !== null) {
    const code = (error as { code?: unknown }).code;
    if (typeof code === "string") return code;
    const name = (error as { name?: unknown }).name;
    if (typeof name === "string") return name;
  }
  return "Error";
};

/** The commands whose PostgreSQL tag carries a row count. */
const ROW_COUNT_COMMANDS: ReadonlySet<string> = new Set([
  "INSERT",
  "UPDATE",
  "DELETE",
  "MERGE",
  "SELECT",
  "COPY",
  "FETCH",
  "MOVE",
]);

/** The PostgreSQL SQLSTATE an error carries, or null. */
const sqlStateOf = (error: unknown): string | null => {
  const state =
    typeof error === "object" && error !== null
      ? (error as { sqlState?: unknown }).sqlState
      : undefined;
  return typeof state === "string" ? state : null;
};

const isPromise = (value: unknown): value is Promise<unknown> =>
  typeof value === "object" &&
  value !== null &&
  typeof (value as { then?: unknown }).then === "function";

export class OwnerServer {
  readonly #engine: OwnerEngine;
  readonly #options: OwnerServerOptions;
  readonly #now: () => number;
  readonly #connections = new Set<Connection>();
  /** Disconnected clients can still own work past the commit boundary or session cleanup. */
  readonly #draining = new Set<Connection>();
  /** Completion of each executing request, by `clientId:seq`; true if its delivery was lost. */
  readonly #inFlight = new Map<string, Promise<boolean>>();
  #steppingDown: StepDown["reason"] | null = null;
  #restorer: Connection | null = null;
  synchronous = 0;
  asynchronous = 0;

  constructor(engine: OwnerEngine, options: OwnerServerOptions) {
    this.#engine = engine;
    this.#options = options;
    this.#now = options.now ?? Date.now;
  }

  get engine(): OwnerEngine {
    return this.#engine;
  }

  get options(): OwnerServerOptions {
    return this.#options;
  }

  get steppingDown(): StepDown["reason"] | null {
    return this.#steppingDown;
  }

  now(): number {
    return this.#now();
  }

  get inFlight(): Map<string, Promise<boolean>> {
    return this.#inFlight;
  }

  /** Ordinary session slots, including disconnected work still draining. */
  get sessionCount(): number {
    let count = 0;
    for (const connection of this.#connections) count += connection.sessionCount;
    for (const connection of this.#draining)
      if (!this.#connections.has(connection)) count += connection.sessionCount;
    return count;
  }

  get stats(): OwnerServerStats {
    let outstandingFrames = 0;
    for (const connection of this.#connections) outstandingFrames += connection.outstandingFrames;
    return {
      connections: this.#connections.size,
      synchronous: this.synchronous,
      asynchronous: this.asynchronous,
      outstandingFrames,
    };
  }

  /** Serves one client connection on `port`. */
  accept(port: ServerPort): void {
    const connection = new Connection(this, port);
    this.#connections.add(connection);
    port.onmessage = (event: MessageEvent) => {
      // A message is a task entry point: the worker's task clock starts here (ruling R23.5).
      beginTask();
      connection.receive(event.data);
    };
  }

  /** Owns the import exclusion interval, including upload and native recovery. */
  async reserveReplacement(
    connection: Connection,
    seq: number,
    signal: AbortSignal,
  ): Promise<void> {
    if (this.#restorer !== null)
      throw new SnapshotHandleError("Another snapshot replacement is active");
    this.#restorer = connection;
    const current = `${connection.clientId}:${String(seq)}`;
    await Promise.all(
      [...this.#connections].map((other) =>
        other.drainForReplacement(other === connection ? seq : null),
      ),
    );
    await Promise.all(
      [...this.#inFlight].filter(([key]) => key !== current).map(([, done]) => done),
    );
    // Disconnected clients can still own started native cleanup after their request
    // has settled. Never close/reuse the native path or scratch beneath that work.
    await Promise.all([...this.#draining].map((other) => other.drained()));
    // Live sessions are outside ordinary request slots. Drain their native cleanup and
    // detach the old feed before import admission, path close or scratch reuse.
    await this.#engine.retireLive?.();
    signal.throwIfAborted();
  }

  replacementAllows(connection: Connection, request: Request): boolean {
    return (
      this.#restorer === null ||
      (this.#restorer === connection &&
        request.t === "admin" &&
        (request.op === "snapshotImportWrite" ||
          request.op === "snapshotImportFinish" ||
          request.op === "snapshotImportAbort"))
    );
  }

  finishReplacement(connection: Connection): void {
    if (this.#restorer !== connection) return;
    this.#restorer = null;
    // Connection generations and request sequences belong to this database incarnation.
    if (connection.databaseId !== this.#engine.databaseId) this.#generations.clear();
    for (const old of [...this.#connections]) {
      old.post(
        old.databaseId === this.#engine.databaseId
          ? { t: "connectionReset" }
          : { t: "databaseReplaced" },
      );
      old.end("reconnected");
    }
    const operations = this.#options.snapshots ?? this.#engine.snapshots;
    if (operations?.fatal === true) {
      this.stepDown("closing");
      this.#options.onFatal?.(operations.fatalError);
    }
  }

  /** Newest generation seen per client, kept a retry window after its last hello. */
  readonly #generations = new Map<string, { generation: number; atMs: number }>();

  /**
   * Records `generation` of `clientId`; false when it is not newer than one already seen (a stale
   * hello: its requests belong to an ended generation).
   */
  claimGeneration(clientId: string, generation: number): boolean {
    const now = this.#now();
    for (const [id, seen] of this.#generations)
      if (now - seen.atMs > CLIENT_RETRY_WINDOW_MS) this.#generations.delete(id);
    const seen = this.#generations.get(clientId);
    if (seen !== undefined && generation <= seen.generation) return false;
    this.#generations.set(clientId, { generation, atMs: now });
    return true;
  }

  /** A newer generation of `clientId` connected: older connections of it end. */
  supersede(clientId: string, generation: number, except: Connection): void {
    for (const connection of this.#connections)
      if (
        connection !== except &&
        connection.clientId === clientId &&
        connection.generation < generation
      )
        connection.end("reconnected");
  }

  /** Every connection sends `alive` if it is overdue (`Connection.aliveIfOverdue`). */
  aliveIfOverdue(): void {
    for (const connection of this.#connections) connection.aliveIfOverdue();
  }

  dropped(connection: Connection): void {
    this.#connections.delete(connection);
    if (!connection.isDrained) {
      this.#draining.add(connection);
      void connection.drained().then(() => this.#draining.delete(connection));
    }
  }

  /**
   * Refuses new work and ends sessions, but retains their ports until lease.release has settled.
   * Running storage is allowed to finish; pre-commit work is cancelled by end(). Closing the
   * engine waits for these tasks so session rollback never races a commit still using it.
   */
  quiesce(reason: StepDown["reason"]): {
    readonly drained: Promise<void>;
    finish(error?: unknown): void;
  } {
    this.#steppingDown = reason;
    const connections = [...this.#connections];
    for (const connection of connections) connection.end("stepDown", true);
    return {
      drained: Promise.all(
        [...new Set([...connections, ...this.#draining])].map((connection) => connection.drained()),
      ).then(() => undefined),
      finish(error) {
        for (const connection of connections) connection.finishStepDown(reason, error);
      },
    };
  }

  /** Tells every client the owner is leaving, then ends every connection. */
  stepDown(reason: StepDown["reason"]): void {
    this.#steppingDown = reason;
    for (const connection of [...this.#connections]) {
      connection.post({ t: "stepDown", reason });
      connection.end("stepDown");
    }
  }
}

class Connection {
  #databaseId = 0n;
  #drainingForRestore = false;
  #onRestoreSessionsClosed: (() => void) | undefined;
  #snapshots: SnapshotConnection | undefined;
  #snapshotClosing: Promise<void> | undefined;
  #snapshotActivityMs = 0;
  #returns: ReturnPool | null = null;
  readonly #server: OwnerServer;
  readonly #port: ServerPort;
  clientId = "";
  generation = 0;
  #clientBytes: Uint8Array = new Uint8Array(16);
  #livenessLock = "";
  #state: "handshake" | "open" | "closed" = "handshake";
  readonly #sessions = new Map<number, SessionSlot>();
  /** BEGINs and ends running, by seq, until answered (`#settleNaming`). */
  readonly #naming = new Map<
    number,
    { readonly slot: SessionSlot; readonly begins: boolean; readonly opens: boolean }
  >();
  /** Ends' answers, by `slot:end seq`, oldest first (`#namesEndedTransaction`). */
  readonly #ended = new Map<string, Extract<OwnerMessage, { t: "done" | "error" }>>();
  /**
   * Requests answered cancelled before they started, by seq (true: closed early), oldest first:
   * one delivered again gets that answer again and never runs (owner/errors.ts CancelledError:
   * no effect).
   */
  readonly #cancelledBeforeStart = new Map<number, boolean>();
  readonly #prepared: ReturnType<OwnerEngine["createPreparedCache"]>;
  readonly #running = new Map<number, Running>();
  /** Requests waiting behind their session, by seq: a cancel marks them. */
  readonly #queued = new Map<number, QueuedDelivery>();
  readonly #streams = new Map<number, Stream>();
  readonly #live = new Map<number, LiveHandle>();
  readonly #inspectionReplies = new Map<
    number,
    { reply: OwnedAdminReply<unknown>; live: boolean; postedAt: number }
  >();
  #aliveTimer: ReturnType<typeof setInterval> | null = null;
  #lastPostAt = 0;
  #sweepTimer: ReturnType<typeof setInterval> | null = null;
  #watch: { readonly gone: AbortSignal; stop(): void } | null = null;
  #watchIdle: ReturnType<typeof setTimeout> | null = null;
  #livenessHeld = false;
  #onDrained: (() => void) | null = null;
  #drainWait: Promise<void> | null = null;

  constructor(server: OwnerServer, port: ServerPort) {
    this.#server = server;
    this.#port = port;
    this.#prepared = server.engine.createPreparedCache();
  }

  get sessionCount(): number {
    return this.#sessions.size;
  }

  get databaseId(): bigint {
    return this.#databaseId;
  }

  /** Drain old work without closing the import command's port. Pending commit I/O settles;
   * result production is discarded as on disconnect, so credits cannot hold up replacement. */
  async drainForReplacement(except: number | null): Promise<void> {
    this.#drainingForRestore = true;
    for (const handle of this.#live.values()) handle.close();
    this.#live.clear();
    // Lost with the database, not cancelled: nobody asked (57014 answers only a cancel).
    for (const queued of this.#queued.values()) queued.lost = true;
    for (const [seq, running] of this.#running) {
      if (seq === except) continue;
      const reachedCommit = running.run?.reachedCommit === true;
      running.lost = replacementLoss(seq, running.retry, reachedCommit);
      if (!reachedCommit) running.abort.abort(running.lost);
    }
    for (const [seq, stream] of this.#streams) {
      for (const frame of stream.posted.splice(0)) frame.release();
      if (this.#running.get(seq)?.run?.reachedCommit !== true)
        stream.results.cancel(new SessionLostError("result", seq));
    }
    // Every old connection ends after restore, even if it fails. Retire the cache through
    // its public contract now; concrete cache-only methods cannot be required of an owner.
    this.#prepared.close();
    for (const slot of this.#sessions.values()) {
      this.#endGeneration(slot);
      if (slot.pending === 0) this.#closeSession(slot);
    }
    this.#returns?.close();
    this.#returns = null;
    if (except === null && this.#snapshots !== undefined) {
      const snapshots = this.#snapshots;
      this.#snapshots = undefined;
      await snapshots.close();
    }
    // Abandonment may already have moved a live connection's handle into cleanup.
    if (except === null) await this.#snapshotClosing;
    // Queued losses can start another strict flush after the current run's flight ends.
    // Wait for the SQL slots, not the import command (which is waiting for us).
    if (this.#sessions.size > 0)
      await new Promise<void>((resolve) => {
        this.#onRestoreSessionsClosed = resolve;
      });
  }

  /** Snapshot transport has generation-scoped handles, not replayable ledger outcomes.
   * In particular, upload commands must never touch a closed/replaced write-path ledger. */
  async #snapshotRequest(request: Extract<Request, { t: "admin" }>): Promise<void> {
    if (!isSnapshotOp(request.op)) throw new ProtocolError("Not a snapshot command");
    if (this.#running.has(request.seq)) return;
    if (request.retry || request.generation !== this.generation) {
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(
          new SnapshotHandleError("Snapshot connection changed; start a new transfer"),
        ),
      });
      return;
    }
    const abort = ownedController();
    const running: Running = {
      abort,
      session: null,
      retry: request.retry,
      live: request.live || this.#livenessHeld,
      closeEarly: false,
      cancelled: false,
      lost: null,
      run: null,
    };
    this.#running.set(request.seq, running);
    const key = `${this.clientId}:${String(request.seq)}`;
    let settle!: (lost: boolean) => void;
    this.#server.inFlight.set(
      key,
      new Promise<boolean>((resolve) => {
        settle = resolve;
      }),
    );
    this.#server.asynchronous++;
    this.#updateAlive();
    let reserved = false;
    try {
      if (request.op === "snapshotImportOpen") {
        if (this.#snapshots?.active === true)
          throw new SnapshotHandleError("Close this connection's active snapshot first");
        reserved = true;
        await this.#server.reserveReplacement(this, request.seq, abort.signal);
      }
      const value = await this.#snapshotCommand(request.op, request.args, abort.signal);
      const transfer =
        request.op === "snapshotExportRead" && value instanceof Uint8Array
          ? [value.buffer as ArrayBuffer]
          : [];
      this.post({ t: "value", seq: request.seq, value }, transfer, true);
    } catch (error) {
      this.post({ t: "error", seq: request.seq, error: toWireError(error) });
    } finally {
      this.#running.delete(request.seq);
      this.#server.inFlight.delete(key);
      settle(running.lost !== null);
      this.#updateAlive();
      this.#checkDrained();
      if (
        ((reserved ||
          request.op === "snapshotImportFinish" ||
          request.op === "snapshotImportAbort") &&
          this.#snapshots?.active !== true) ||
        (this.#server.options.snapshots ?? this.#server.engine.snapshots)?.fatal === true
      )
        this.#server.finishReplacement(this);
    }
  }

  get outstandingFrames(): number {
    let count = 0;
    for (const stream of this.#streams.values()) count += stream.posted.length;
    return count;
  }

  /**
   * Posts to the client. Result buffers are transferred, except below `TRANSFER_MIN_BYTES` in all,
   * where cloning is cheaper (ruling R22.1). Explicit exports always transfer; either way
   * frame credits stay charged until released, independently of export buffer returns.
   */
  post(message: OwnerMessage, transfer: ArrayBuffer[] = [], recycling = false): void {
    if (this.#state === "closed") return;
    if (this.#naming.size > 0 && (message.t === "done" || message.t === "error"))
      this.#settleNaming(message);
    this.#lastPostAt = this.#server.now();
    this.#port.postMessage(message, recycling ? transfer : transferFor(transfer));
  }

  /**
   * Sends `alive` now if this connection has requests running and has been sent nothing for an
   * alive interval. Called on the request path (any incoming message), not only by the interval
   * timer: a busy owner whose timers do not run (WebKit, while a long statement yields through
   * message tasks) still says it is alive whenever it handles anything.
   */
  aliveIfOverdue(): void {
    if (this.#state !== "open" || this.#running.size === 0) return;
    const interval = this.#server.options.aliveIntervalMs ?? ALIVE_INTERVAL_MS;
    if (this.#server.now() - this.#lastPostAt >= interval) this.post({ t: "alive" });
  }

  // ---- incoming ----

  receive(data: unknown): void {
    if (this.#state === "closed") return;
    this.#server.aliveIfOverdue();
    let message: ClientMessage;
    try {
      message = parseClientMessage(data);
    } catch (error) {
      this.#protocolFailure(data, error);
      return;
    }
    if (this.#state === "handshake") {
      // A client that found it already had a connection to this owner leaves without one.
      if (message.t === "bye") {
        this.end("bye");
        return;
      }
      if (message.t !== "hello") {
        this.#protocolFailure(data, new ProtocolError("The first message must be hello"));
        return;
      }
      this.#hello(message);
      return;
    }
    switch (message.t) {
      case "hello":
        this.#protocolFailure(data, new ProtocolError("hello after welcome"));
        return;
      case "cancel":
        this.#cancel(message.target, message.close);
        return;
      case "release":
        this.#release(message.target, message.through);
        return;
      case "returnBuffers":
        this.#returns?.release(message.through, message.buffers);
        return;
      case "liveness":
        this.#livenessHeld = message.held;
        for (const running of this.#running.values()) running.live = message.held;
        for (const stream of this.#streams.values()) stream.live = message.held;
        for (const reply of this.#inspectionReplies.values()) reply.live = message.held;
        if (this.#inspectionReplies.size !== 0) this.#sweepIfNeeded();
        this.#watchIfNeeded();
        return;
      case "liveAck":
        this.#live.get(message.target)?.ack(message.version, message.accepted !== false);
        return;
      case "ping":
        this.post({ t: "alive" });
        return;
      case "unprepare":
        this.#prepared.delete(String(message.id));
        return;
      case "bye":
        this.end("bye");
        return;
      default:
        // Releases riding on the request first (ruling R22.2): they free window for it.
        if (message.releases !== undefined)
          for (const release of message.releases) this.#release(release.target, release.through);
        this.#request(message);
    }
  }

  #protocolFailure(data: unknown, error: unknown): void {
    const seq =
      typeof data === "object" && data !== null ? (data as { seq?: unknown }).seq : undefined;
    if (typeof seq === "number") this.post({ t: "error", seq, error: toWireError(error) });
    else
      this.post({
        t: "diagnostic",
        kind: "coordination",
        context: "protocol",
        error: toWireError(error),
      });
  }

  #hello(hello: Hello): void {
    const server = this.#server;
    const protocol = server.options.protocol ?? PROTOCOL_VERSION;
    if (hello.protocol !== protocol) {
      this.post({
        t: "refused",
        reason: "version",
        ownerProtocol: protocol,
        ownerBuild: server.options.build,
      });
      return;
    }
    if (server.steppingDown !== null) {
      this.post({
        t: "refused",
        reason: server.steppingDown === "superseded" ? "superseded" : "steppingDown",
        ownerProtocol: protocol,
        ownerBuild: server.options.build,
      });
      return;
    }
    if (typeof hello.clientId !== "string" || !/^[0-9a-f]{32}$/u.test(hello.clientId)) {
      this.#protocolFailure(hello, new ProtocolError("clientId must be 32 hex digits"));
      return;
    }
    if (!Number.isSafeInteger(hello.generation) || hello.generation < 1) {
      this.#protocolFailure(hello, new ProtocolError("generation must be a positive integer"));
      return;
    }
    if (
      hello.databaseId !== null &&
      (typeof hello.databaseId !== "bigint" ||
        hello.databaseId <= 0n ||
        hello.databaseId >> 128n !== 0n)
    ) {
      this.#protocolFailure(hello, new ProtocolError("Invalid database identity"));
      return;
    }
    if (hello.databaseId !== null && hello.databaseId !== server.engine.databaseId) {
      this.post({
        t: "refused",
        reason: "databaseReplaced",
        ownerProtocol: protocol,
        ownerBuild: server.options.build,
      });
      this.end("reconnected");
      return;
    }
    this.#databaseId = server.engine.databaseId;
    if (!server.claimGeneration(hello.clientId, hello.generation)) {
      // A newer connection of this client exists (or existed): this one is stale.
      this.post({
        t: "refused",
        reason: "staleGeneration",
        ownerProtocol: PROTOCOL_VERSION,
        ownerBuild: server.options.build,
      });
      return;
    }
    this.clientId = hello.clientId;
    this.#clientBytes = hexToBytes(hello.clientId);
    this.generation = hello.generation;
    this.#livenessLock = hello.livenessLock;
    this.#state = "open";
    server.supersede(this.clientId, this.generation, this);
    this.post({
      t: "welcome",
      databaseId: this.#databaseId,
      protocol,
      build: server.options.build,
      ownerId: server.options.ownerId,
      epoch: server.options.epoch,
      durability: server.engine.durability,
      limits: {
        maxOutstanding: MAX_OUTSTANDING_REQUESTS,
        retryWindowMs: CLIENT_RETRY_WINDOW_MS,
        frameBytes: BATCH_TARGET_BYTES,
        aliveIntervalMs: server.options.aliveIntervalMs ?? ALIVE_INTERVAL_MS,
      },
      lockHolder: server.options.lockHolder ?? null,
    });
  }

  // ---- sessions ----

  #slot(id: number): SessionSlot {
    let slot = this.#sessions.get(id);
    if (slot === undefined) {
      const timeoutMs =
        this.#server.options.transactionIdleTimeoutMs ?? DEFAULT_TRANSACTION_IDLE_TIMEOUT_MS;
      const created: SessionSlot = {
        id,
        engine: null,
        queue: [],
        busy: false,
        pending: 0,
        blocking: 0,
        bypassing: new Set(),
        retireSequence: null,
        transaction: new Set(),
        timer: new IdleTransactionTimer(timeoutMs, () => {
          created.engine?.expire();
          this.post({ t: "sessionAborted", session: id, reason: "idleTimeout" });
        }),
      };
      slot = created;
      this.#sessions.set(id, slot);
    }
    return slot;
  }

  #engineSession(slot: SessionSlot): EngineSession {
    slot.engine ??= this.#server.engine.openSession(
      this.clientId,
      this.generation,
      String(slot.id),
    );
    return slot.engine;
  }

  /** Runs `task` when `slot` is free: at once (synchronously) if idle. */
  #enqueue(slot: SessionSlot, task: () => void | Promise<void>): void {
    slot.pending++;
    slot.timer.start();
    if (slot.busy) {
      slot.queue.push(task);
      return;
    }
    this.#runTask(slot, task);
  }

  /**
   * Runs `task`, then every task queued behind it that finishes synchronously, until one goes
   * asynchronous (its completion continues the queue) or the queue is empty. A synchronous answer
   * (a refusal, a replay) must not stall the requests waiting behind it.
   */
  #runTask(slot: SessionSlot, task: () => void | Promise<void>): void {
    let current: (() => void | Promise<void>) | undefined = task;
    while (current !== undefined) {
      let result: void | Promise<void>;
      try {
        result = current();
      } catch {
        result = undefined;
      }
      if (isPromise(result)) {
        slot.busy = true;
        result.then(
          () => {
            this.#taskDone(slot);
          },
          () => {
            this.#taskDone(slot);
          },
        );
        return;
      }
      this.#afterTask(slot);
      current = this.#state === "closed" ? undefined : slot.queue.shift();
    }
  }

  #taskDone(slot: SessionSlot): void {
    slot.busy = false;
    this.#afterTask(slot);
    const next = slot.queue.shift();
    if (next !== undefined && this.#state !== "closed") this.#runTask(slot, next);
    else if (this.#state === "closed") this.#closeSession(slot);
    this.#checkDrained();
  }

  #afterTask(slot: SessionSlot): void {
    slot.pending--;
    const state = slot.engine?.transaction ?? "idle";
    slot.timer.setOpen(state === "open" || state === "failed");
    slot.timer.end();
    if (slot.pending === 0 && slot.retireSequence !== null) this.#closeSession(slot);
    this.#watchIfNeeded();
    if (this.#drainingForRestore && slot.pending === 0) this.#closeSession(slot);
  }

  // ---- requests ----

  #refuseReplaced(request: Request): boolean {
    if (this.#databaseId === this.#server.engine.databaseId) return false;
    this.post({ t: "error", seq: request.seq, error: toWireError(new DatabaseReplacedError()) });
    return true;
  }

  #request(request: Request): void {
    if (this.#refuseReplaced(request)) return;
    if (!this.#server.replacementAllows(this, request)) {
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(new SnapshotHandleError("Database replacement is in progress")),
      });
      return;
    }
    if (request.t === "admin" && isSnapshotOp(request.op)) {
      void this.#snapshotRequest(request);
      return;
    }
    const session = "session" in request ? (request.session ?? null) : null;
    if (session !== null && (!Number.isSafeInteger(session) || session < 0)) {
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(new ProtocolError("Bad session id")),
      });
      return;
    }
    if (
      request.t === "admin" &&
      (request.op === "describeCatalog" || request.op === "explain") !== (session !== null)
    ) {
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(
          new ProtocolError(
            "Inspection requires a SQL session; other administration is session-free",
          ),
        ),
      });
      return;
    }
    const ending = request.t === "commit" || request.t === "rollback";
    if (
      ending &&
      (session === null ||
        (request.retire !== undefined && typeof request.retire !== "boolean") ||
        (request.retire === true && session === 0))
    ) {
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(new ProtocolError("Invalid transaction-end session or retire flag")),
      });
      return;
    }
    const slot = this.#slot(session ?? 0);
    if (ending && request.retire === true) slot.retireSequence = request.seq;
    if (
      (request.t === "prepare" && session === null) ||
      request.t === "subscribe" ||
      (request.t === "admin" && request.op !== "describeCatalog" && request.op !== "explain")
    ) {
      // Session-free requests do not wait behind a session.
      void this.#serveOne(request, null);
      return;
    }
    const kind = this.#classify(slot, request);
    if (kind === "read" && this.#bypasses(slot)) {
      this.#serveBeside(slot, request);
      return;
    }
    const blocks = kind !== "dml";
    if (blocks) slot.blocking++;
    const unblock = (): void => {
      if (blocks) slot.blocking--;
    };
    // A duplicate of a request still waiting shares its cancellation.
    const queued: QueuedDelivery = this.#queued.get(request.seq) ?? {
      cancelled: false,
      close: false,
    };
    // The drain closes the cache before serving the queue. A lost prepared SELECT still records
    // nothing, and a committed duplicate still needs its original SQL to describe the answer.
    if (request.t === "statement" && request.text === null && request.prepared !== null)
      queued.text ??= this.#prepared.get(String(request.prepared))?.text ?? null;
    this.#queued.set(request.seq, queued);
    // A read that bypassed the queue was issued before this request: whatever this is (BEGIN,
    // DDL, another write), it waits for those reads to settle, as strict order would have made it.
    // Only the write already ahead of a bypassing read runs beside it.
    const earlier = slot.bypassing.size === 0 ? null : [...slot.bypassing];
    const serve = (): void | Promise<void> => {
      this.#queued.delete(request.seq);
      let result: void | Promise<void>;
      try {
        result = this.#serveOne(request, slot, queued);
      } catch (error) {
        unblock();
        throw error;
      }
      if (isPromise(result)) return result.finally(unblock);
      unblock();
      return result;
    };
    this.#enqueue(slot, () =>
      earlier === null ? serve() : Promise.allSettled(earlier).then(serve),
    );
  }

  /**
   * What a statement request is for the read bypass, decided from its plan (never its text):
   * "dml" for an autocommit modification, "read" for a read-only query (`query()`, no row locks,
   * no volatile function: no sequence, lock or session effect), "other" for everything else,
   * including a statement that does not plan yet (it may depend on DDL queued ahead of it).
   */
  #classify(slot: SessionSlot, request: Request): "dml" | "read" | "other" {
    if (request.t !== "statement" || request.scopedTransaction === true || request.retry)
      return "other";
    let planned: PlannedStatement;
    try {
      planned = this.#planStatement(this.#engineSession(slot), request);
    } catch {
      return "other";
    }
    if (planned.controlsTransaction) return "other";
    if (planned.kind === "modify") return "dml";
    const lowered = planned.lowered;
    return planned.kind === "query" &&
      request.queryOnly === true &&
      lowered.kind === "query" &&
      lowered.plan.hasRowLocking !== true &&
      !lowered.plan.volatile
      ? "read"
      : "other";
  }

  /**
   * engine/transactions.mdx: reads through query() do not take turns and never wait behind a
   * callback. A session's read therefore need not queue behind that session's own autocommit
   * writes while they wait for the writer turn, provided the session holds no transaction (whose
   * staged rows the read must see in order) and nothing else is ahead of it (DDL, transaction
   * control, session state, an unplannable statement). It runs on the same session, so it keeps
   * that session's state, and reads the latest committed snapshot: every write the session has
   * had acknowledged, none it is still waiting on.
   */
  #bypasses(slot: SessionSlot): boolean {
    return (
      slot.busy &&
      slot.blocking === 0 &&
      slot.retireSequence === null &&
      (slot.engine?.transaction ?? "idle") === "idle" &&
      this.#state === "open" &&
      !this.#drainingForRestore
    );
  }

  /** Serves a bypassing read beside its session's queue; drain and close still wait for it. */
  #serveBeside(slot: SessionSlot, request: Request): void {
    slot.pending++;
    slot.timer.start();
    const done = (): void => {
      this.#afterTask(slot);
      if (this.#state === "closed" && !slot.busy) this.#closeSession(slot);
      this.#checkDrained();
    };
    let result: void | Promise<void>;
    try {
      result = this.#serveOne(request, slot);
    } catch {
      result = undefined;
    }
    if (!isPromise(result)) {
      done();
      return;
    }
    const settled = result.then(done, done);
    slot.bypassing.add(settled);
    void settled.then(() => slot.bypassing.delete(settled));
  }

  #answerCancelledBeforeStart(request: Request, slot: SessionSlot, close: boolean): void {
    // The client names every BEGIN it sends (client.ts `#openedBy`): one cancelled before it
    // ran, inside an open transaction, names that transaction too, as a refused one does.
    // A request by prepared handle carries no text: the handle's own SQL (review #91 r6).
    const text =
      request.t === "statement"
        ? (request.text ??
          (request.prepared === null
            ? null
            : (this.#prepared.get(String(request.prepared))?.text ?? null)))
        : null;
    // A duplicate of one already answered names nothing again.
    if (
      !this.#cancelledBeforeStart.has(request.seq) &&
      (slot.engine?.transaction ?? "idle") !== "idle" &&
      (request.t === "begin" || (text !== null && classifyStatementText(text) === "begin"))
    )
      slot.transaction.add(request.seq);
    this.#cancelledBeforeStart.set(request.seq, close);
    if (this.#cancelledBeforeStart.size > ENDED_TRANSACTIONS_KEPT) {
      const oldest = this.#cancelledBeforeStart.keys().next().value;
      if (oldest !== undefined) this.#cancelledBeforeStart.delete(oldest);
    }
    if (!close) {
      this.post({ t: "error", seq: request.seq, error: toWireError(new CancelledError()) });
      return;
    }
    this.post({
      t: "done",
      seq: request.seq,
      columns: null,
      frames: [],
      summary: {
        command: "",
        rowCount: null,
        counts: null,
        lsn: null,
        replayed: false,
        closedEarly: true,
        transaction: slot.engine?.transaction ?? "idle",
        catalogVersion: slot.engine?.catalogVersion ?? this.#server.engine.catalogVersion,
      },
    });
  }

  /** Admits and serves one request; returns a promise only if it continues asynchronously. */
  #serveOne(
    request: Request,
    slot: SessionSlot | null,
    queued?: QueuedDelivery,
  ): void | Promise<void> {
    // A queued request may have arrived before replacement. Check again at execution.
    if (this.#refuseReplaced(request)) return;
    const drained = queued?.lost === true;
    if (!drained && !this.#server.replacementAllows(this, request)) {
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(new SnapshotHandleError("Database replacement is in progress")),
      });
      return;
    }
    if (drained && request.t === "statement" && request.text === null && queued.text != null)
      request = { ...request, text: queued.text };
    const server = this.#server;
    const engine = server.engine;
    const recorded = request.retry ? engine.ledger.recorded(this.clientId, request.seq) : undefined;
    // The protocol forbids writes on this path, even when there is no parse tree to classify.
    const queryOnly = request.t === "statement" && request.queryOnly === true;
    // A recorded failure needs no plan to replay. Normal admission still checks ACK and expiry.
    // Otherwise plan first (synchronous, cached): the scope depends on what the statement is.
    const session = slot === null ? null : drained ? slot.engine : this.#engineSession(slot);
    let planned: PlannedStatement | null = null;
    let planError: unknown = null;
    // The text whose lowering threw, if planning failed there (not on a protocol error).
    const lowering: { text: string | null } = { text: null };
    if (request.t === "statement" && session !== null && recorded?.kind !== "failed") {
      try {
        planned = this.#planStatement(session, request, lowering);
        if (
          request.scopedTransaction === true &&
          (planned.control === "begin" ||
            planned.control === "commit" ||
            planned.control === "rollback")
        )
          throw new TypeError(
            "A callback transaction owns its BEGIN, COMMIT and ROLLBACK boundary",
          );
        if (queryOnly && planned.kind !== "query")
          throw new TypeError(
            "query() and cursor() accept SELECT statements; use execute() for other statements",
          );
      } catch (error) {
        planError = error;
        // A handle-only request can fail during re-lowering. Refusal policy needs the same SQL.
        if (request.text === null && lowering.text !== null)
          request = { ...request, text: lowering.text };
      }
    }
    const before = session?.transaction ?? "idle";
    const scope = ledgerScope({
      kind: request.t === "admin" && request.session !== undefined ? "statement" : request.t,
      control: queryOnly ? null : (planned?.control ?? null),
      before,
      retry: request.retry,
      resendable: request.resendable,
    });
    const identity = ledgerIdentity(this.clientId, request, slot?.id ?? 0, scope);
    const now = server.now();
    // A drained resend may inspect the first outcome but never reserves its sequence or runs.
    const admission: Admission =
      drained && request.retry
        ? recorded === undefined
          ? { kind: "inFlight" }
          : { kind: "duplicate", outcome: recorded }
        : engine.ledger.admit(identity, now);
    if (admission.kind !== "execute" && !(drained && admission.kind === "sessionLost"))
      return this.#answerAdmission(request, admission, planned, slot, drained);

    const answeredCancelled = this.#cancelledBeforeStart.get(request.seq);
    if (slot !== null && (queued?.cancelled === true || answeredCancelled !== undefined)) {
      const close = queued?.close === true || answeredCancelled === true;
      if (scope === "standalone" && !close) {
        // A lost cancellation reply must not let a reconnect execute this standalone write.
        const error = new CancelledError();
        const recording = this.#recordRefusal(request, planned, before, error);
        if (recording !== null) return this.#answerRefusal(request, error, recording);
      }
      engine.ledger.settle(this.clientId, request.seq);
      this.#answerCancelledBeforeStart(request, slot, close);
      return;
    }
    if (drained) {
      const lost = replacementLoss(request.seq, request.retry);
      // The drain ends the transaction. Only a standalone write loss can outlive it. Keep the
      // reservation through publication, so another delivery cannot record over this answer.
      const recording =
        scope === "standalone" ? this.#recordRefusal(request, planned, before, lost) : null;
      if (recording === null) engine.ledger.settle(this.clientId, request.seq);
      return this.#answerRefusal(request, lost, recording);
    }
    if (!queryOnly && slot !== null && this.#namesEndedTransaction(request, planned, slot)) return;
    if (request.retry && !request.resendable) {
      // First sight of a request that depended on its old connection: never run it here. What
      // the ledger's silence proves depends on the request. A BEGIN, COMMIT or ROLLBACK leaves
      // nothing durable but a commit, whose outcome the commit itself records (format/ledger.ts
      // "Durability"): absent, it did not commit. A statement inside a transaction records its
      // outcome in memory only, and its transaction may have committed after it: unknown.
      const control =
        !queryOnly &&
        (request.t === "begin" ||
          request.t === "commit" ||
          request.t === "rollback" ||
          planned?.control === "begin" ||
          planned?.control === "commit" ||
          planned?.control === "rollback");
      engine.ledger.settle(this.clientId, request.seq);
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(
          new SessionLostError("transaction", request.seq, control ? "none" : "unknown"),
        ),
      });
      return;
    }
    if (planError !== null) {
      // Admitted: a statement that failed to lower takes the snapshot it would have taken in
      // PostgreSQL before failing; an unadmitted, expired or refused retry above took none.
      if (lowering.text !== null) session?.statementFailed(lowering.text);
      session?.fail();
      if (
        scope === "standalone" &&
        (queryOnly ||
          planned?.kind === "query" ||
          (lowering.text !== null && replaySummary(lowering.text, {})?.query === true))
      ) {
        engine.ledger.settle(this.clientId, request.seq);
        return this.#answerRefusal(request, planError, null);
      }
      const recording = this.#recordRefusal(request, planned, before, planError);
      if (recording !== null) return this.#answerRefusal(request, planError, recording);
      if (scope === "standalone")
        // Other non-durable refusals can keep an in-memory answer.
        engine.ledger.record(this.clientId, request.seq, {
          kind: "failed",
          code: errorCode(planError),
          sqlState: sqlStateOf(planError),
          recordedAtMs: now,
        });
      else this.#finishLedger(request, planned, before, session, null, true, planError);
      return this.#answerRefusal(request, planError, null);
    }
    return this.#execute(request, planned, slot, session, before);
  }

  /** Plans against the session's catalog (a transaction's own DDL included). */
  #planStatement(
    session: EngineSession,
    request: StatementRequest,
    lowering: { text: string | null } = { text: null },
  ): PlannedStatement {
    const { text, prepared } = request;
    // Records the text being lowered: when lowering throws, it stays (`statementFailed`). The
    // lowerer fixes parameter types without their modifiers, as PostgreSQL fixes `param_types`
    // (lower/coerce.ts `ParameterTypes`): a re-plan after the target column's precision or length
    // changed assigns to the new column (#87 r5 review), and so does the first plan (r6 review).
    const plan = (sql: string, parameterTypes?: readonly PhysicalType[]): PlannedStatement => {
      lowering.text = sql;
      const planned = session.plan(sql, parameterTypes);
      lowering.text = null;
      return planned;
    };
    if (prepared !== null) {
      const entry = this.#prepared.get(String(prepared));
      if (entry === undefined) {
        // A resend on a new connection: the handle's SQL with the types it was prepared with,
        // never types inferred again (#87 r5 review).
        if (text !== null) return plan(text, request.parameterTypes);
        throw new ProtocolError(`Prepared statement ${String(prepared)} does not exist`);
      }
      if (text !== null && text !== entry.text)
        throw new ProtocolError("Prepared fallback SQL does not match its handle");
      // Re-planned against the session's catalog when it differs (the planned entry stays the
      // shared one, so a transaction's private plan never outlives it), with the types it was
      // prepared with: PostgreSQL's re-analysis keeps a prepared statement's parameter types, and
      // refuses with the planner's SQLSTATE a plan they no longer fit (#87 r4 review: a handle run
      // after a committed column swap inferred them again and committed another row).
      return entry.planned.catalogVersion === session.catalogVersion
        ? entry.planned
        : plan(entry.text, entry.planned.parameters);
    }
    if (text === null) throw new ProtocolError("A statement needs text or a prepared id");
    return plan(text);
  }

  /**
   * Tracks which transaction a BEGIN opens and a COMMIT or ROLLBACK ends (protocol.ts
   * `RequestHeader.transaction`; lead's #91 ruling: a resent end never ends a different
   * transaction). An end naming a transaction other than the session's open one is answered here,
   * without running: as that transaction's end was first answered, or, when the owner no longer
   * holds that answer and the session has another transaction open, `TransactionEndedError`. With
   * the session idle an unremembered end runs as an end outside a transaction does.
   */
  #namesEndedTransaction(
    request: Request,
    planned: PlannedStatement | null,
    slot: SessionSlot,
  ): boolean {
    // Only a statement that failed to plan is classified from its text: lexing every planned
    // statement's text cost the owner time in proportion to its length.
    const control =
      request.t !== "statement"
        ? request.t
        : planned !== null
          ? planned.control
          : request.text !== null && classifyStatementText(request.text) === "begin"
            ? "begin"
            : null;
    if (control === "begin") {
      this.#naming.set(request.seq, {
        slot,
        begins: true,
        opens: (slot.engine?.transaction ?? "idle") === "idle",
      });
      return false;
    }
    if (control !== "commit" && control !== "rollback") return false;
    const named = request.transaction;
    // A duplicate of an end gets that end's answer, named or not (review #91 r6: an unnamed end
    // delivered again ended the session's later transaction).
    const ended = this.#ended.get(`${String(slot.id)}:${String(request.seq)}`);
    const state = slot.engine?.transaction ?? "idle";
    if (
      ended === undefined &&
      named !== undefined &&
      !slot.transaction.has(named) &&
      state !== "idle"
    ) {
      this.#server.engine.ledger.settle(this.clientId, request.seq);
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(new TransactionEndedError(named)),
      });
      return true;
    }
    if (ended !== undefined) {
      this.#server.engine.ledger.settle(this.clientId, request.seq);
      if (ended.t === "done")
        this.post({
          ...ended,
          seq: request.seq,
          summary: {
            ...ended.summary,
            replayed: true,
            transaction: state,
            catalogVersion: slot.engine?.catalogVersion ?? this.#server.engine.catalogVersion,
          },
        });
      else this.post({ ...ended, seq: request.seq });
      return true;
    }
    this.#naming.set(request.seq, { slot, begins: false, opens: false });
    return false;
  }

  /** A BEGIN or an end answered: what its transaction is named, and an end's answer kept. */
  #settleNaming(message: Extract<OwnerMessage, { t: "done" | "error" }>): void {
    const naming = this.#naming.get(message.seq);
    if (naming === undefined) return;
    this.#naming.delete(message.seq);
    const { slot } = naming;
    const open = (slot.engine?.transaction ?? "idle") !== "idle";
    if (naming.begins) {
      if (!open) return;
      if (naming.opens && message.t === "done") slot.transaction.clear();
      slot.transaction.add(message.seq);
      return;
    }
    // An end that left a transaction open (refused before it ran) ended nothing.
    if (open) return;
    const kept = message.t === "done" ? { ...message, columns: null, frames: [] } : message;
    this.#ended.set(`${String(slot.id)}:${String(message.seq)}`, kept);
    if (this.#ended.size > ENDED_TRANSACTIONS_KEPT) {
      const oldest = this.#ended.keys().next().value;
      if (oldest !== undefined) this.#ended.delete(oldest);
    }
    slot.transaction.clear();
  }

  #answerAdmission(
    request: Request,
    admission: Exclude<Admission, { kind: "execute" }>,
    planned: PlannedStatement | null,
    slot: SessionSlot | null,
    drained: boolean,
  ): void | Promise<void> {
    const seq = request.seq;
    switch (admission.kind) {
      case "stale":
        return; // The client already holds the answer.
      case "expired":
        this.post({
          t: "error",
          seq,
          error: toWireError(new RequestExpiredError(seq, this.#server.now() - request.sentAtMs)),
        });
        return;
      case "window":
        this.post({
          t: "error",
          seq,
          error: toWireError(new ProtocolError("Request outside the outstanding window")),
        });
        return;
      case "sessionLost":
        // A transaction may have committed before its generation ended and its outcome was lost.
        this.post({
          t: "error",
          seq,
          error: toWireError(new SessionLostError("transaction", seq, "unknown")),
        });
        return;
      case "inFlight": {
        if (drained) {
          this.post({
            t: "error",
            seq,
            error: toWireError(replacementLoss(seq, true, false, "result")),
          });
          return;
        }
        const unknown = () => {
          this.post({
            t: "error",
            seq,
            error: toWireError(new SessionLostError("result", seq, "unknown")),
          });
        };
        const original = this.#server.inFlight.get(`${this.clientId}:${String(seq)}`);
        if (original === undefined) return unknown();
        // A live duplicate rechecks after the original finishes. A reconnect can lose the old
        // delivery without losing an outcome already making its way to durable storage. If it
        // left no outcome, this waiter cannot use the original's loss as its own answer.
        return original.then((lost) => {
          if (
            this.#drainingForRestore ||
            (lost && this.#server.engine.ledger.recorded(this.clientId, seq) === undefined)
          )
            return unknown();
          return this.#serveOne(request, slot);
        });
      }
      case "duplicate":
        this.#replay(request, admission.outcome, planned, slot);
        return;
    }
  }

  #replay(
    request: Request,
    outcome: Outcome,
    planned: PlannedStatement | null,
    slot: SessionSlot | null,
  ): void {
    if (
      outcome.kind === "failed" ||
      (outcome.kind === "statement" && outcome.status === "failed")
    ) {
      const code = outcome.kind === "failed" ? outcome.code : (outcome.code ?? "Error");
      const sqlState = outcome.sqlState ?? null;
      // Preserve the wire type so a client using an AbortSignal gets its own abort reason.
      const error =
        code === "MINNOW_CANCELLED"
          ? new CancelledError()
          : new RecordedFailureError(code, sqlState);
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(error),
      });
      return;
    }
    const counts = outcome.counts;
    // A replay answers from the statement's text and its recorded counts, not from a plan of it
    // today (#87 review: a CREATE TABLE AS's target exists now; #87 r6 review: a renamed column
    // leaves a committed INSERT or UPDATE unplannable). A request by prepared handle carries no
    // text: the handle's own SQL (#87 r2 review).
    const text =
      request.t === "statement"
        ? (request.text ??
          (request.prepared === null
            ? null
            : (this.#prepared.get(String(request.prepared))?.text ?? null)) ??
          planned?.text ??
          null)
        : null;
    const summary = text === null ? null : replaySummary(text, counts);
    // Rows the caller asked for are not kept by the ledger: say so, never answer with none. Whether
    // the statement returned rows comes from the statement (a query, SHOW, or RETURNING: a plan
    // with columns), whatever the caller asked for; a statement whose text is unknown cannot say,
    // and unknown is not none (#87 r5 and r6 reviews: a replayed INSERT ... RETURNING answered zero
    // rows, and a prepared CREATE TABLE answered that its rows were lost; r7 review: a SHOW
    // replayed inside its transaction answered `SHOW 0`).
    const returnsRows =
      request.t === "statement" &&
      (planned !== null && !(summary?.createTableAs ?? false)
        ? planned.kind === "query" || planned.columns.length > 0
        : (summary?.returnsRows ?? true));
    const wantedRows =
      (request.t === "statement" && request.result.wantRows && returnsRows) ||
      (request.t === "write" && request.returning !== null && request.result.wantRows);
    let rows = 0;
    for (const value of Object.values(counts)) rows += value;
    // A modify's RETURNING returns the rows it changed, so one that changed none returned none:
    // its answer is known, not lost (#91 r4 review: a resent no-op `UPDATE … RETURNING` answered
    // CommittedWithoutResultError where its first answer was `UPDATE 0` with no rows). Its
    // columns are known only from a plan at the catalog version its first answer was planned at
    // (#91 r5 review: after ADD COLUMN a resend reported a column the first answer never had).
    const noneReturned =
      wantedRows &&
      rows === 0 &&
      planned?.kind === "modify" &&
      planned.columns.length > 0 &&
      outcome.catalogVersion === planned.catalogVersion &&
      !(summary?.createTableAs ?? false);
    if (wantedRows && !noneReturned) {
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(new CommittedWithoutResultError(counts)),
      });
      return;
    }
    const command =
      (summary?.createTableAs === true ? summary.command : null) ??
      planned?.lowered.command ??
      summary?.command ??
      (request.t === "commit" ? "COMMIT" : request.t.toUpperCase());
    this.post({
      t: "done",
      seq: request.seq,
      columns: noneReturned
        ? this.#columnsFor(request, planned.columns, planned.catalogVersion)
        : null,
      frames: [],
      summary: {
        command,
        // A row count only where PostgreSQL's tag has one (a write); DDL and COMMIT have none,
        // as their first answer had none. A CREATE TABLE AS answers its own (`SELECT n`).
        rowCount:
          summary?.createTableAs === true
            ? summary.rowCount
            : request.t === "write" || ROW_COUNT_COMMANDS.has(command)
              ? rows
              : null,
        counts,
        lsn: outcome.kind === "committed" ? outcome.lsn : null,
        replayed: true,
        closedEarly: false,
        transaction: slot?.engine?.transaction ?? "idle",
        catalogVersion: slot?.engine?.catalogVersion ?? this.#server.engine.catalogVersion,
      },
    });
  }

  #context(
    request: Request,
    planned: PlannedStatement | null,
    signal: AbortSignal,
    commits: boolean,
  ): RunContext {
    const result = "result" in request ? request.result : null;
    return {
      signal,
      request: commits
        ? {
            clientId: this.#clientBytes,
            sequence: request.seq,
            resolvedThrough: request.resolvedThrough,
            sentAtMs: request.sentAtMs,
            // Its answer's columns came from this plan: a replay answers them only at this
            // catalog version (`#replay`).
            ...(planned === null ? {} : { catalogVersion: planned.catalogVersion }),
          }
        : null,
      windowBytes: result?.windowBytes ?? 2 * BATCH_TARGET_BYTES,
      frameRows: result?.frameRows ?? null,
      ...(request.t === "statement" && request.prepared !== null
        ? { preparedParameters: true }
        : {}),
      ...(result?.recycle === true ? { outputBuffers: this.#returnPool() } : {}),
    };
  }

  #returnPool(): ReturnPool {
    return (this.#returns ??= this.#server.engine.createReturnPool(
      2 * DEFAULT_RESULT_WINDOW_BYTES,
    ));
  }

  #frameReturns(
    request: Request,
    frames: readonly ResultFrame[],
  ): {
    readonly bufferIds?: ReadonlyArray<readonly number[]>;
  } {
    return "result" in request && request.result.recycle === true
      ? {
          bufferIds: frames.map((frame) =>
            this.#returnPool().issue(frame.payload.sequence, frame.transfer),
          ),
        }
      : {};
  }

  #execute(
    request: Request,
    planned: PlannedStatement | null,
    slot: SessionSlot | null,
    session: EngineSession | null,
    before: AnsweredRequest["before"],
  ): void | Promise<void> {
    const server = this.#server;
    const engine = server.engine;
    const abort = ownedController();
    const running: Running = {
      abort,
      session: slot?.id ?? null,
      retry: request.retry,
      live: request.live || this.#livenessHeld,
      closeEarly: false,
      cancelled: false,
      lost: null,
      run: null,
    };
    this.#running.set(request.seq, running);
    const key = `${this.clientId}:${String(request.seq)}`;
    // Registered only once the request goes asynchronous: a synchronous answer completes before
    // any other message, so no duplicate can find it in flight.
    let settleFlight: ((lost: boolean) => void) | null = null;
    const goAsync = () => {
      server.asynchronous++;
      server.inFlight.set(
        key,
        new Promise<boolean>((resolve) => {
          settleFlight = resolve;
        }),
      );
      this.#updateAlive();
    };
    const finish = () => {
      this.#running.delete(request.seq);
      if (settleFlight !== null) {
        server.inFlight.delete(key);
        settleFlight(running.lost !== null);
      }
      this.#updateAlive();
      this.#checkDrained();
    };

    // The commit identity goes to every run that may commit; the composition decides.
    const context = this.#context(request, planned, abort.signal, true);
    let run: Run | SyncRun | null = null;
    const inSession = (): EngineSession => {
      if (session === null) throw new ProtocolError(`${request.t} needs a session`);
      return session;
    };
    try {
      switch (request.t) {
        case "statement": {
          if (planned === null) throw new ProtocolError("A statement without a plan");
          if (request.result.recycle === true && planned.kind !== "query")
            throw new TypeError("Streaming export requires a query");
          const statement = planned;
          if (statement.pointRead && session !== null) {
            const now = session.runNow(statement, request.params, context);
            if (now !== null && "frames" in now) {
              this.#answerSync(request, statement, now, session, before);
              finish();
              server.synchronous++;
              return;
            }
            if (now !== null) run = now.continued;
          }
          run ??= inSession().run(statement, request.params, context);
          break;
        }
        case "begin":
          run = this.#beginRun(inSession(), request.readOnly, abort.signal);
          break;
        case "commit":
          run = inSession().commit(context);
          break;
        case "rollback":
          inSession().rollback();
          run = {
            results: emptyStreamLike(),
            done: Promise.resolve({ command: "ROLLBACK", rowCount: null, counts: null, lsn: null }),
            reachedCommit: false,
            commits: false,
          };
          break;
        case "write":
          run = inSession().write(
            {
              table: request.table,
              op: request.op,
              names: request.names,
              columns: request.columns,
              rowCount: request.rowCount,
              ignoreConflicts: request.ignoreConflicts,
              returning: request.returning,
            },
            context,
          );
          break;
        case "prepare":
          this.#prepare(request, session);
          finish();
          return;
        case "admin":
          this.#releaseInspection(request.seq);
          goAsync();
          return engine
            .admin(request.op, request.args, context, session ?? undefined)
            .then(
              (value) => {
                engine.ledger.settle(this.clientId, request.seq);
                const owned = value instanceof OwnedAdminReply ? value : null;
                // Admission may have completed before cancellation or connection teardown,
                // while its promise handler is still queued. Never resurrect that ownership.
                if (
                  owned !== null &&
                  (this.#state === "closed" || running.cancelled || abort.signal.aborted)
                ) {
                  owned.close();
                  this.post({
                    t: "error",
                    seq: request.seq,
                    error: toWireError(this.#mapError(new CancelledError(), running)),
                  });
                  return;
                }
                if (owned !== null) {
                  this.#inspectionReplies.set(request.seq, {
                    reply: owned,
                    live: running.live,
                    postedAt: server.now(),
                  });
                  this.#sweepIfNeeded();
                  this.#watchIfNeeded();
                }
                try {
                  this.post({
                    t: "value",
                    seq: request.seq,
                    value: owned === null ? value : owned.value,
                  });
                } catch (error) {
                  this.#releaseInspection(request.seq);
                  throw error;
                }
              },
              (error: unknown) => {
                engine.ledger.settle(this.clientId, request.seq);
                this.post({ t: "error", seq: request.seq, error: toWireError(error) });
              },
            )
            .finally(finish);
        case "subscribe": {
          engine.ledger.settle(this.clientId, request.seq);
          this.#subscribeLive(request);
          finish();
          return;
        }
      }
    } catch (error) {
      // Synchronous: nothing has lost this run yet (`running` is this call's own).
      const mapped = this.#mapError(error, running);
      const recording = this.#recordRefusal(request, planned, before, mapped, run);
      if (recording === null)
        this.#finishLedger(request, planned, before, session, null, true, error);
      const answer = this.#answerRefusal(request, mapped, recording);
      if (answer !== undefined) return answer.finally(finish);
      finish();
      return;
    }
    goAsync();
    running.run = run;
    return this.#stream(request, planned, run, session, before, running).finally(finish);
  }

  /** Live handles outlive the initial request slot; replay always registers a fresh read. */
  #subscribeLive(request: Extract<Request, { t: "subscribe" }>): void {
    this.#live.get(request.seq)?.close();
    this.#live.delete(request.seq);
    const runtime = this.#server.engine.live;
    if (runtime === undefined) throw new TypeError("Native live runtime is unavailable");
    let initial = true;
    const handle = runtime.subscribe(
      request.text,
      request.params,
      (result) => {
        if (initial) {
          initial = false;
          this.post({
            t: "done",
            seq: request.seq,
            columns: result.columns,
            frames: result.frames,
            liveVersion: result.version,
            liveReset: result.reset,
            keyChanges: result.rekeys,
            summary: {
              command: "SELECT",
              rowCount: result.frames.reduce((n, frame) => n + frame.rowCount, 0),
              counts: null,
              lsn: result.lsn,
              replayed: false,
              closedEarly: false,
              transaction: "idle",
              catalogVersion: this.#server.engine.catalogVersion,
            },
          });
        } else
          this.post({
            t: "live",
            seq: request.seq,
            version: result.version,
            lsn: result.lsn,
            reset: result.reset,
            keyChanges: result.rekeys,
            columns: result.columns,
            frames: result.frames,
          });
      },
      (error, version) => {
        initial = false;
        // The runtime already admitted and prepared this bounded diagnostic and its clone.
        this.post({ t: "error", seq: request.seq, error, liveVersion: version });
      },
      () => {
        this.#live.delete(request.seq);
        this.#watchIfNeeded();
        this.#updateAlive();
        this.post({ t: "liveEnded", seq: request.seq, reason: "unacknowledged" });
      },
    );
    // A cache admission can retire this peer before its handle has reached the map.
    if (this.#state === "closed" || this.#server.steppingDown !== null) {
      handle.close();
      return;
    }
    this.#live.set(request.seq, handle);
    this.#watchIfNeeded();
    this.#updateAlive();
  }

  #beginRun(session: EngineSession, readOnly: boolean, signal: AbortSignal): Run {
    return {
      results: emptyStreamLike(),
      done: session.begin(readOnly, signal).then(() => ({
        command: "BEGIN",
        rowCount: null,
        counts: null,
        lsn: null,
      })),
      reachedCommit: false,
      commits: false,
    };
  }

  #prepare(request: Extract<Request, { t: "prepare" }>, session: EngineSession | null): void {
    const engine = this.#server.engine;
    engine.ledger.settle(this.clientId, request.seq);
    let planned: PlannedStatement;
    try {
      planned = session === null ? engine.plan(request.text) : session.plan(request.text);
    } catch (error) {
      // PostgreSQL's failed Parse takes the snapshot for what it analyses, and aborts the
      // transaction (25P02); next/ keeps it open (divergence failed-prepare-keeps-transaction).
      session?.prepared(request.text, null);
      this.post({ t: "error", seq: request.seq, error: toWireError(error) });
      return;
    }
    session?.prepared(request.text, planned);
    // A private catalog's plan stays in its native session cache; retaining it in a connection
    // cache would outlive transaction end and could collide with a later catalog version.
    if (session === null || session.transaction === "idle")
      this.#prepared.set(String(request.id), { text: request.text, planned });
    this.post({
      t: "prepared",
      seq: request.seq,
      id: request.id,
      columns: planned.columns,
      parameters: planned.parameters,
      catalogVersion: planned.catalogVersion,
      controlsTransaction: planned.controlsTransaction,
      statementKind:
        planned.control === null
          ? "other"
          : planned.control === "other"
            ? "savepoint"
            : planned.control,
      readOnly: planned.lowered.kind === "transactionControl" && planned.lowered.readOnly,
    });
  }

  #columnsFor(
    request: Request,
    columns: readonly WireColumnMeta[],
    catalogVersion: number,
  ): readonly WireColumnMeta[] | null {
    if (
      request.t === "statement" &&
      request.prepared !== null &&
      request.knownColumnsVersion === catalogVersion
    )
      return null;
    return columns;
  }

  #summary(
    outcome: RunOutcome,
    session: EngineSession | null,
    closedEarly: boolean,
  ): StatementSummary {
    return {
      command: outcome.command,
      rowCount: outcome.rowCount,
      counts: outcome.counts,
      lsn: outcome.lsn,
      replayed: false,
      closedEarly,
      transaction: session?.transaction ?? "idle",
      catalogVersion: session?.catalogVersion ?? this.#server.engine.catalogVersion,
    };
  }

  /** The synchronous point read: one message, frames registered for release. */
  #answerSync(
    request: Extract<Request, { t: "statement" }>,
    planned: PlannedStatement,
    run: SyncRun,
    session: EngineSession,
    before: AnsweredRequest["before"],
  ): void {
    this.#finishLedger(request, planned, before, session, run.outcome, false, null);
    const frames = request.result.wantRows ? run.frames : [];
    if (!request.result.wantRows) for (const frame of run.frames) frame.release();
    const transfer: ArrayBuffer[] = [];
    const payloads: FramePayload[] = [];
    for (const frame of frames) {
      payloads.push(frame.payload);
      for (const buffer of frame.transfer) transfer.push(buffer);
    }
    if (frames.length > 0)
      this.#streams.set(request.seq, {
        results: noStream,
        session: request.session,
        posted: [...frames],
        finished: true,
        live: request.live || this.#livenessHeld,
        lastActivityMs: this.#server.now(),
      });
    this.post(
      {
        t: "done",
        seq: request.seq,
        columns: this.#columnsFor(request, run.columns, planned.catalogVersion),
        frames: payloads,
        ...this.#frameReturns(request, frames),
        summary: this.#summary(run.outcome, session, false),
      },
      transfer,
      request.result.recycle === true,
    );
    this.#sweepIfNeeded();
  }

  /** Pulls a run's frames, posts them, then the terminal reply; applies the ledger action. */
  async #stream(
    request: Request,
    planned: PlannedStatement | null,
    run: Run,
    session: EngineSession | null,
    before: AnsweredRequest["before"],
    running: Running,
  ): Promise<void> {
    const engine = this.#server.engine;
    run.done.catch(() => undefined);
    const wantRows = "result" in request ? request.result.wantRows : false;
    const columnsMeta = planned?.columns ?? [];
    let columnsSent = false;
    const stream: Stream = {
      results: run.results,
      session: running.session,
      posted: [],
      finished: false,
      live: running.live,
      lastActivityMs: this.#server.now(),
    };
    this.#streams.set(request.seq, stream);
    let pending: ResultFrame[] = [];
    const flush = () => {
      if (pending.length === 0) return;
      if (this.#state === "closed" || this.#drainingForRestore) {
        // Nobody will release them: free them now.
        for (const frame of pending) frame.release();
        pending = [];
        return;
      }
      const transfer: ArrayBuffer[] = [];
      for (const frame of pending) for (const buffer of frame.transfer) transfer.push(buffer);
      const columns = columnsSent
        ? null
        : this.#columnsFor(request, columnsMeta, planned?.catalogVersion ?? -1);
      columnsSent = true;
      this.post(
        {
          t: "rows",
          seq: request.seq,
          columns,
          frames: pending.map((frame) => frame.payload),
          ...this.#frameReturns(request, pending),
        },
        transfer,
        "result" in request && request.result.recycle === true,
      );
      for (const frame of pending) stream.posted.push(frame);
      stream.lastActivityMs = this.#server.now();
      pending = [];
      this.#sweepIfNeeded();
    };
    try {
      for (;;) {
        let frame = run.results.poll();
        if (frame === undefined) {
          flush();
          frame = await run.results.next();
          // The frame path: other clients' connections may be owed an `alive` by now.
          this.#server.aliveIfOverdue();
        }
        if (frame === null) break;
        if (this.#state === "closed" || this.#drainingForRestore) {
          frame.release();
          continue;
        }
        if (!wantRows) {
          frame.release();
          continue;
        }
        const wait = engine.durable(frame.requiresLsn);
        if (wait !== null) {
          flush();
          // Held in `pending` while it waits, so a failed wait releases it with the rest.
          pending.push(frame);
          await wait;
          continue;
        }
        pending.push(frame);
      }
      const outcome = await run.done;
      if (this.#drainingForRestore && !(run.reachedCommit && columnsMeta.length === 0))
        throw running.lost ?? new SessionLostError("result", request.seq);
      stream.finished = true;
      this.#finishLedger(request, planned, before, session, outcome, false, null, run);
      this.#terminalDone(
        request,
        planned,
        pending,
        columnsSent,
        columnsMeta,
        outcome,
        session,
        false,
        stream,
      );
    } catch (error) {
      stream.finished = true;
      // Frames already posted stay the client's to release; queued ones were never sent.
      for (const frame of pending) frame.release();
      pending = [];
      if (running.closeEarly) {
        // A cursor closed early: a normal end.
        run.results.cancel();
        this.#finishLedger(request, planned, before, session, null, false, null, run);
        const outcome: RunOutcome = {
          command: planned?.lowered.command ?? "",
          rowCount: null,
          counts: null,
          lsn: null,
        };
        this.#terminalDone(
          request,
          planned,
          [],
          columnsSent,
          columnsMeta,
          outcome,
          session,
          true,
          stream,
        );
        return;
      }
      // The stream fails as a consequence when the run itself failed (a failed commit discards
      // the RETURNING spool): report the run's error, not the stream's.
      let failure: unknown = error;
      await run.done.catch((runError: unknown) => {
        failure = runError;
      });
      const mapped = this.#mapError(failure, running);
      let recording: Promise<void> | null = null;
      if (!this.#settleLost(request, running, run)) {
        // A loss answered on an open connection is recorded as answered (`#settleLost`).
        recording = this.#recordRefusal(request, planned, before, mapped, run);
        if (recording === null)
          this.#finishLedger(
            request,
            planned,
            before,
            session,
            null,
            true,
            running.lost ?? failure,
            run,
          );
      }
      const answer = this.#answerRefusal(request, mapped, recording);
      if (answer !== undefined) await answer;
      if (stream.posted.length === 0) this.#streams.delete(request.seq);
    }
  }

  #terminalDone(
    request: Request,
    planned: PlannedStatement | null,
    frames: ResultFrame[],
    columnsSent: boolean,
    columnsMeta: readonly WireColumnMeta[],
    outcome: RunOutcome,
    session: EngineSession | null,
    closedEarly: boolean,
    stream: Stream,
  ): void {
    if (this.#state === "closed") {
      for (const frame of frames) frame.release();
      this.#streams.delete(request.seq);
      return;
    }
    const transfer: ArrayBuffer[] = [];
    for (const frame of frames) for (const buffer of frame.transfer) transfer.push(buffer);
    for (const frame of frames) stream.posted.push(frame);
    if (stream.posted.length === 0) this.#streams.delete(request.seq);
    // A finished stream with frames outstanding stays watched (live) or swept (not live).
    this.#sweepIfNeeded();
    this.#watchIfNeeded();
    this.post(
      {
        t: "done",
        seq: request.seq,
        columns: columnsSent
          ? null
          : this.#columnsFor(request, columnsMeta, planned?.catalogVersion ?? -1),
        frames: frames.map((frame) => frame.payload),
        ...this.#frameReturns(request, frames),
        summary: this.#summary(outcome, session, closedEarly),
      },
      transfer,
      "result" in request && request.result.recycle === true,
    );
  }

  /**
   * A run lost with its connection before the commit point (the connection ended, or the owner
   * stepped down) has no outcome: nobody saw its loss, and its error is not an answer (lead's
   * ruling, RESEND_AFTER_LOST_RUN_ANSWERS_57014: it was recorded with the run's own cancellation,
   * so a resend answered a 57014 nobody asked for). Its admission is settled and nothing is
   * recorded, so a resend runs it and it commits once. True when that applies. A loss answered on
   * an open connection (an import's drain, the idle-result sweep) is an answer like any other:
   * the caller records it, so a redelivery gets it again (#91 r7 review P-S1, lead's ruling),
   * unless it is uncertainty about an earlier delivery's effect, not an outcome.
   */
  #settleLost(request: Request, running: Running, run: Run | SyncRun | null | undefined): boolean {
    if (running.lost === null || (run != null && "reachedCommit" in run && run.reachedCommit))
      return false;
    const uncertainReplacement =
      this.#drainingForRestore &&
      running.lost instanceof SessionLostError &&
      running.lost.effect === "unknown";
    if (this.#state !== "closed" && !uncertainReplacement) return false;
    this.#server.engine.ledger.settle(this.clientId, request.seq);
    return true;
  }

  #mapError(error: unknown, running: Running): unknown {
    if (running.lost !== null) return running.lost;
    if (running.cancelled && (error instanceof QueryCancelledError || running.abort.signal.aborted))
      return new CancelledError();
    return error;
  }

  /**
   * A standalone request refused before its commit (while it was planned, or while it ran), but
   * not a query or a transaction control: records the refusal durably (`OwnerEngine.
   * recordFailure`), so a resend is refused the same way after an owner change too (format/
   * ledger.ts "Outcomes by kind"). Leave the admission in flight: the write path publishes the
   * outcome, after the log flush in strict mode. Null when a durable record does not apply.
   */
  #recordRefusal(
    request: Request,
    planned: PlannedStatement | null,
    before: AnsweredRequest["before"],
    error: unknown,
    run?: Run | SyncRun | null,
  ): Promise<void> | null {
    if (request.t !== "statement" && request.t !== "write") return null;
    if (request.t === "statement" && request.queryOnly === true) return null;
    // Past its commit boundary a failure's outcome is the write path's to tell (the ledger then
    // settles it); a synchronous point read never commits.
    if (before !== "idle" || (run != null && "reachedCommit" in run && run.reachedCommit))
      return null;
    if (planned !== null && (planned.kind === "query" || planned.control !== null)) return null;
    // A query that failed to plan is still a query: no durable record, and so no strict flush
    // wait before its answer (#91 r4 review: a mistyped SELECT paid both).
    if (planned === null && request.t === "statement" && request.text !== null)
      if (replaySummary(request.text, {})?.query === true) return null;
    if (this.#state === "closed") return null;
    return this.#server.engine.recordFailure(
      {
        clientId: this.#clientBytes,
        sequence: request.seq,
        resolvedThrough: request.resolvedThrough,
        sentAtMs: request.sentAtMs,
      },
      { code: errorCode(error), sqlState: sqlStateOf(error) },
    );
  }

  #answerRefusal(
    request: Request,
    error: unknown,
    recording: Promise<void> | null,
  ): void | Promise<void> {
    const answer = (failure: unknown) =>
      this.post({ t: "error", seq: request.seq, error: toWireError(failure) });
    if (recording === null) return answer(error);
    const completion = recording.then(
      () => {
        answer(error);
        return false;
      },
      (failure: unknown) => {
        // A failed publication is not the statement's outcome. Never replay it as a refusal.
        this.#server.engine.ledger.settle(this.clientId, request.seq);
        answer(failure);
        return true;
      },
    );
    const flights = this.#server.inFlight;
    const key = `${this.clientId}:${String(request.seq)}`;
    // An executing run already has a flight. A planning refusal or a queued loss does not.
    if (flights.has(key)) return completion.then(() => undefined);
    const flight = completion.finally(() => flights.delete(key));
    flights.set(key, flight);
    return flight.then(() => undefined);
  }

  /** Applies `ledgerAction` to an answered request. */
  #finishLedger(
    request: Request,
    planned: PlannedStatement | null,
    before: AnsweredRequest["before"],
    session: EngineSession | null,
    outcome: RunOutcome | null,
    failed: boolean,
    error: unknown,
    run?: Run,
  ): void {
    const ledger = this.#server.engine.ledger;
    const after = session?.transaction ?? "idle";
    const opened =
      before === "idle" &&
      after !== "idle" &&
      (request.t === "begin" || planned?.control === "begin");
    const action = ledgerAction({
      kind: request.t,
      plan: planned?.kind ?? null,
      control: planned?.control ?? null,
      before,
      opened,
      reachedCommit: run?.reachedCommit ?? false,
      commits: run?.commits ?? false,
      failed,
    });
    const now = this.#server.now();
    switch (action) {
      case "writePath":
        // The write path recorded a commit that wrote; a no-effect commit records nothing.
        if (outcome?.lsn === null) ledger.settle(this.clientId, request.seq);
        return;
      case "failed":
        ledger.record(this.clientId, request.seq, {
          kind: "failed",
          code: errorCode(error),
          sqlState: sqlStateOf(error),
          recordedAtMs: now,
        });
        return;
      case "statement":
        ledger.record(this.clientId, request.seq, {
          kind: "statement",
          status: failed ? "failed" : "ok",
          counts: outcome?.counts ?? {},
          ...(failed ? { code: errorCode(error), sqlState: sqlStateOf(error) } : {}),
          recordedAtMs: now,
          ...(planned === null ? {} : { catalogVersion: planned.catalogVersion }),
        });
        return;
      case "settle":
        ledger.settle(this.clientId, request.seq);
        return;
    }
  }

  // ---- signals ----

  #cancel(target: number, close: boolean): void {
    const live = this.#live.get(target);
    if (live !== undefined) {
      live.close();
      this.#live.delete(target);
      this.#watchIfNeeded();
      this.#updateAlive();
      this.post({ t: "liveEnded", seq: target, reason: "unknown" });
      return;
    }
    const queued = this.#queued.get(target);
    if (queued !== undefined) {
      queued.cancelled = true;
      queued.close ||= close;
      return;
    }
    this.#releaseInspection(target);
    const running = this.#running.get(target);
    if (running === undefined) {
      // Finished: closing it frees the frames the client will never take.
      const stream = this.#streams.get(target);
      if (stream?.finished === true) {
        for (const frame of stream.posted.splice(0)) frame.release();
        this.#streams.delete(target);
        this.#watchIfNeeded();
      }
      return;
    }
    // Past the commit boundary the target's own reply answers the cancel.
    if (running.run?.reachedCommit === true) return;
    running.cancelled = true;
    if (close) {
      running.closeEarly = true;
      this.#streams.get(target)?.results.cancel(new CancelledError());
      return;
    }
    running.abort.abort(new CancelledError());
    this.#streams.get(target)?.results.cancel(new CancelledError());
  }

  #releaseInspection(target: number): void {
    const owned = this.#inspectionReplies.get(target);
    if (owned === undefined) return;
    this.#inspectionReplies.delete(target);
    owned.reply.close();
    this.#sweepIfNeeded();
    this.#watchIfNeeded();
  }

  #release(target: number, through: number): void {
    if (through >= 0 && this.#inspectionReplies.size !== 0) this.#releaseInspection(target);
    const stream = this.#streams.get(target);
    if (stream === undefined) return;
    stream.lastActivityMs = this.#server.now();
    while (stream.posted.length > 0 && (stream.posted[0]?.payload.sequence ?? Infinity) <= through)
      stream.posted.shift()?.release();
    if (stream.session !== null) this.#sessions.get(stream.session)?.timer.touch();
    if (stream.finished && stream.posted.length === 0) {
      this.#streams.delete(target);
      this.#watchIfNeeded();
    }
  }

  async #snapshotCommand(
    op: import("./snapshot-api.js").SnapshotOp,
    args: ReadonlyArray<import("./protocol.js").WireValue>,
    signal: AbortSignal,
  ): Promise<unknown> {
    const operations = this.#server.options.snapshots ?? this.#server.engine.snapshots;
    if (operations === undefined)
      throw new SnapshotHandleError("Portable snapshots are unavailable on this owner");
    if (this.#snapshotClosing !== undefined)
      throw new SnapshotHandleError("Previous snapshot cleanup is still pending");
    this.#snapshots ??= new SnapshotConnection(operations);
    this.#snapshotActivityMs = this.#server.now();
    try {
      return await this.#snapshots.command(op, args, signal);
    } finally {
      this.#snapshotActivityMs = this.#server.now();
      this.#watchIfNeeded();
      this.#sweepIfNeeded();
    }
  }

  // ---- liveness, heartbeats, abandoned streams ----

  /** Whether this client's liveness matters now: live requests, live frames, open transactions. */
  #livenessNeeded(): boolean {
    if (this.#livenessHeld && this.#live.size > 0) return true;
    if (this.#livenessHeld && this.#snapshots?.active === true) return true;
    if (this.#inspectionReplies.size !== 0)
      for (const reply of this.#inspectionReplies.values()) if (reply.live) return true;
    for (const running of this.#running.values()) if (running.live) return true;
    // Frames posted to a live client hold the executor's charge: keep watching until released.
    for (const stream of this.#streams.values())
      if (stream.live && stream.posted.length > 0) return true;
    // Only a client that declared its lock held is watched for its sessions: an undeclared lock is
    // not held, and its grant would end a healthy client.
    if (this.#livenessHeld)
      for (const slot of this.#sessions.values())
        if ((slot.engine?.transaction ?? "idle") !== "idle") return true;
    return false;
  }

  /**
   * Starts watching the client's liveness lock when needed, and stops it only after
   * `LIVENESS_IDLE_RELEASE_MS` without need: a request loop pays one lock request, not one per
   * request (lock calls cross processes). A grant ends the connection only if the client still
   * has something to protect; granted while idle, it just ends the watch.
   */
  #watchIfNeeded(): void {
    const watch = this.#server.options.watchLiveness;
    if (watch === undefined || this.#state !== "open" || this.#livenessLock === "") return;
    const needs = this.#livenessNeeded();
    if (needs) {
      if (this.#watchIdle !== null) clearTimeout(this.#watchIdle);
      this.#watchIdle = null;
      if (this.#watch !== null) return;
      const started = watch(this.#livenessLock);
      this.#watch = started;
      ownedSignal(started.gone).addEventListener(
        "abort",
        () => {
          if (this.#watch !== started) return;
          this.#watch = null;
          if (this.#livenessNeeded()) this.end("livenessLost");
        },
        { once: true },
      );
      return;
    }
    if (this.#watch === null || this.#watchIdle !== null) return;
    this.#watchIdle = setTimeout(() => {
      this.#watchIdle = null;
      if (this.#livenessNeeded()) return;
      this.#watch?.stop();
      this.#watch = null;
    }, LIVENESS_IDLE_RELEASE_MS);
  }

  #updateAlive(): void {
    const interval = this.#server.options.aliveIntervalMs ?? ALIVE_INTERVAL_MS;
    if (
      (this.#running.size > 0 || this.#live.size > 0) &&
      this.#aliveTimer === null &&
      this.#state === "open"
    ) {
      this.#aliveTimer = setInterval(() => {
        this.post({ t: "alive" });
      }, interval);
    } else if (this.#running.size === 0 && this.#live.size === 0 && this.#aliveTimer !== null) {
      clearInterval(this.#aliveTimer);
      this.#aliveTimer = null;
    }
  }

  #sweepIfNeeded(): void {
    const limit = this.#server.options.abandonedStreamMs ?? ABANDONED_STREAM_MS;
    const hasNonLive =
      (this.#snapshots?.active === true && !this.#livenessHeld) ||
      [...this.#streams.values()].some((stream) => !stream.live && stream.posted.length > 0) ||
      [...this.#inspectionReplies.values()].some((reply) => !reply.live);
    if (hasNonLive && this.#sweepTimer === null) {
      this.#sweepTimer = setInterval(
        () => {
          this.#sweep(limit);
        },
        Math.max(1, limit / 2),
      );
    } else if (!hasNonLive && this.#sweepTimer !== null) {
      clearInterval(this.#sweepTimer);
      this.#sweepTimer = null;
    }
  }

  #sweep(limit: number): void {
    const now = this.#server.now();
    if (
      this.#snapshots?.active === true &&
      !this.#livenessHeld &&
      now - this.#snapshotActivityMs >= limit
    ) {
      const abandoned = this.#snapshots;
      this.#snapshots = undefined;
      this.#snapshotClosing = abandoned.close().finally(() => {
        this.#snapshotClosing = undefined;
        this.#server.finishReplacement(this);
        this.#checkDrained();
      });
      void this.#snapshotClosing.catch(() => undefined);
    }
    for (const [seq, reply] of this.#inspectionReplies)
      if (!reply.live && now - reply.postedAt >= limit) this.#releaseInspection(seq);
    for (const [seq, stream] of this.#streams) {
      if (stream.live || stream.posted.length === 0 || now - stream.lastActivityMs < limit)
        continue;
      for (const frame of stream.posted.splice(0)) frame.release();
      const running = this.#running.get(seq);
      // "Nothing took effect" only for a run stopped here before its commit point; a statement
      // that finished or committed may have changed data (an autocommit write's RETURNING).
      const before = running !== undefined && running.run?.reachedCommit !== true;
      const lost = new SessionLostError("result", seq, before ? "none" : "unknown");
      stream.results.cancel(lost);
      if (before) {
        running.lost = lost;
        running.abort.abort(running.lost);
      }
      if (stream.finished) this.#streams.delete(seq);
    }
    this.#sweepIfNeeded();
  }

  // ---- ending ----

  end(reason: "bye" | "reconnected" | "livenessLost" | "stepDown", keepPort = false): void {
    if (this.#state === "closed") return;
    this.#state = "closed";
    for (const handle of this.#live.values()) handle.close();
    this.#live.clear();
    if (this.#snapshots !== undefined) {
      const snapshots = this.#snapshots;
      this.#snapshots = undefined;
      this.#snapshotClosing = snapshots.close().finally(() => {
        this.#snapshotClosing = undefined;
        this.#server.finishReplacement(this);
        this.#checkDrained();
      });
      void this.#snapshotClosing.catch(() => undefined);
    }
    this.#returns?.close();
    this.#returns = null;
    for (const reply of this.#inspectionReplies.values()) reply.reply.close();
    this.#inspectionReplies.clear();
    void reason;
    // Requests past the commit boundary complete (their frames are released as they come).
    for (const running of this.#running.values()) {
      if (running.run?.reachedCommit === true) continue;
      running.lost = new SessionLostError("transaction");
      running.abort.abort(running.lost);
    }
    for (const [seq, stream] of this.#streams) {
      for (const frame of stream.posted.splice(0)) frame.release();
      const running = this.#running.get(seq);
      if (running?.run?.reachedCommit !== true)
        stream.results.cancel(
          new SessionLostError("result", seq, running === undefined ? "unknown" : "none"),
        );
    }
    this.#streams.clear();
    this.#prepared.close();
    // The ledger ends every session's generation now, busy or not: a retry arriving before a busy
    // session's task finishes must already find it ended (format/ledger.ts `endSession`; a late
    // completion is ignored). Only the engine session waits for its task.
    for (const slot of this.#sessions.values()) {
      this.#endGeneration(slot);
      if (!slot.busy) this.#closeSession(slot);
    }
    if (this.#aliveTimer !== null) clearInterval(this.#aliveTimer);
    if (this.#sweepTimer !== null) clearInterval(this.#sweepTimer);
    this.#aliveTimer = null;
    this.#sweepTimer = null;
    this.#watch?.stop();
    this.#watch = null;
    if (this.#watchIdle !== null) clearTimeout(this.#watchIdle);
    this.#watchIdle = null;
    this.#server.dropped(this);
    this.#port.onmessage = null;
    if (!keepPort) this.#port.close?.();
  }

  /** A closed connection has drained only after its tasks AND their session cleanup finished. */
  drained(): Promise<void> {
    this.#drainWait ??= new Promise((resolve) => {
      this.#onDrained = resolve;
    });
    this.#checkDrained();
    return this.#drainWait;
  }

  get isDrained(): boolean {
    return (
      this.#state === "closed" &&
      this.#running.size === 0 &&
      this.#sessions.size === 0 &&
      this.#snapshotClosing === undefined
    );
  }

  #checkDrained(): void {
    if (!this.isDrained) return;
    this.#onDrained?.();
    this.#onDrained = null;
  }

  /** The port was retained through release: report uncertainty before asking the client to leave. */
  finishStepDown(reason: StepDown["reason"], error?: unknown): void {
    if (error !== undefined) {
      this.#port.postMessage(
        {
          t: "diagnostic",
          kind: "coordination",
          context: LEASE_RELEASE_FAILURE_CONTEXT,
          error: toWireError(new SessionLostError("transaction", undefined, "unknown")),
        } satisfies OwnerMessage,
        [],
      );
    }
    this.#port.postMessage({ t: "stepDown", reason } satisfies OwnerMessage, []);
    this.#port.close?.();
  }

  /** Rolls back a session of an ended connection and ends its generation in the ledger. */
  #closeSession(slot: SessionSlot): void {
    if (this.#sessions.get(slot.id) !== slot) return;
    slot.queue.length = 0;
    slot.timer.dispose();
    try {
      slot.engine?.close();
    } finally {
      try {
        this.#endGeneration(slot);
      } finally {
        this.#sessions.delete(slot.id);
        if (this.#sessions.size === 0) {
          this.#onRestoreSessionsClosed?.();
          this.#onRestoreSessionsClosed = undefined;
        }
      }
    }
  }

  /** Ends this connection's generation of `slot`'s session in the ledger (idempotent). */
  #endGeneration(slot: SessionSlot): void {
    if (this.clientId !== "")
      this.#server.engine.ledger.endSession(
        this.clientId,
        String(slot.id),
        this.generation,
        this.#server.now(),
        slot.retireSequence ?? undefined,
      );
  }
}

/** A finished, empty result stream (no frames). */
const noStream: ResultStream = {
  columns: [],
  poll: () => null,
  next: () => Promise.resolve(null),
  cancel: () => undefined,
};

function emptyStreamLike(): ResultStream {
  return noStream;
}
