import { ownedController, ownedSignal } from "../signals.js";
import { NEVER_ABORTED_SIGNAL } from "../exec/run.js";
import { postOwnedMessage } from "./local-port.js";
import type { KeyStream } from "../live/key-stream.js";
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
 * promise, microtask or timer. Everything else continues asynchronously.
 *
 * ## Sessions
 * Requests of one session run one at a time, in arrival order (a FIFO per session). A session is
 * created on first use; session 0 is the connection's default session.
 *
 * ## Ledger (outcomes.ts)
 * The server derives each request's ledger identity (`ledgerScope`, `ledgerIdentity`) when the
 * request reaches the head of its session's queue, admits it, and once answered applies
 * `ledgerAction`: the write path records commits; the server records failures of would-be commits
 * and session-scoped `statement` outcomes, and settles the rest. A resent request that is not
 * resendable is never executed on a new connection: the ledger answers it, or it fails with
 * `SessionLostError`.
 *
 * ## Results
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
import { Fifo } from "../fifo.js";
import { LIVENESS_IDLE_RELEASE_MS, handoverTiming, helloTiming } from "./election.js";
import { ENGINE_VERSION } from "./engine-version.js";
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
import {
  forRequest,
  quotaRefusal,
  storageUnresponsive,
  type StorageUnresponsiveError,
  type StoreQuotaError,
} from "../storage-errors.js";
import { IdleTransactionTimer } from "./engine.js";
import {
  CancelledError,
  CommittedWithoutResultError,
  RecordedFailureError,
  StatementWithoutResultError,
  isFatalWriteFailure,
  toWireError,
} from "./errors.js";
import { transferFor, type FramePayload } from "./frame.js";
import { liveResultBytes } from "./live-bytes.js";
import {
  ledgerAction,
  ledgerIdentity,
  ledgerScope,
  type AnsweredRequest,
  type OwnerLedger,
} from "./outcomes.js";
import {
  ABANDONED_STREAM_MS,
  CURSOR_HOLDS_SESSION_MESSAGE,
  countsAffectedRows,
  ALIVE_INTERVAL_MS,
  DEFAULT_TRANSACTION_IDLE_TIMEOUT_MS,
  DEFAULT_RESULT_WINDOW_BYTES,
  COMMITS_LOST_CONTEXT,
  LEASE_RELEASE_FAILURE_CONTEXT,
  MIN_PROTOCOL_VERSION,
  PROTOCOL_CAPABILITIES,
  PROTOCOL_VERSION,
  ProtocolError,
  STORAGE_FULL_CONTEXT,
  helloProtocolRange,
  isSessionAdminOp,
  negotiateCapabilities,
  negotiateProtocol,
  parseClientMessage,
  type ClientMessage,
  type Hello,
  type OwnerMessage,
  type Request,
  type StatementSummary,
  type StepDown,
  type Successor,
  type WireColumnMeta,
} from "./protocol.js";

/** The slice of a MessagePort the server needs (a Worker's own scope works too). */
export interface ServerPort {
  postMessage(message: unknown, transfer: Transferable[]): void;
  onmessage: ((event: MessageEvent) => void) | null;
  close?(): void;
}

export interface OwnerServerOptions {
  /** Unrecoverable native replacement or fatal write-path/space failure: the host releases this owner and its lease. */
  readonly onFatal?: (error: unknown) => void;
  /**
   * Optional check for a sticky storage/write-path failure (e.g. background flush, merge,
   * recycle, or extent-space failure). Checked on incoming traffic so a wedged owner never
   * answers `ping` with `alive` and steps down cleanly when `onFatal` is wired.
   */
  readonly healthError?: () => Error | null;
  /** Native portable archive operations, owned by this worker composition. */
  readonly snapshots?: OwnerSnapshotOperations;
  /** Random per owner worker. */
  readonly ownerId: string;
  /** The storage fence epoch held. */
  readonly epoch: number;
  readonly build: string;
  /**
   * The newest protocol this owner speaks; `PROTOCOL_VERSION` (other values are for skew tests).
   */
  readonly protocol?: number;
  /**
   * The oldest protocol this owner speaks: `MIN_PROTOCOL_VERSION` by default, or `protocol` when
   * only `protocol` is overridden (a single-version owner, as skew tests expect).
   */
  readonly minProtocol?: number;
  /** This owner's build (default `ENGINE_VERSION`; other values are for skew tests). */
  readonly engineVersion?: number;
  /** The app version of the page that hosts this owner, and the oldest one it works beside. */
  readonly appVersion?: number;
  readonly minAppVersion?: number;
  /** A client came whose app the host page, or a connected tab, is too old for: `handOver`. */
  readonly makeWay?: (successor: Successor) => void;
  /** The optional features this owner supports (default `PROTOCOL_CAPABILITIES`). */
  readonly capabilities?: readonly string[];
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
  /** Requests answered inside their message event, with no await. */
  readonly synchronous: number;
  readonly asynchronous: number;
  /** Frames posted and not yet released, across connections. */
  readonly outstandingFrames: number;
}

/** A running request's controls. */
interface Running {
  /** Lazily omitted for `runNow` continued runs (cancelled through `run.results.cancel`). */
  readonly abort: AbortController | null;
  readonly session: number | null;
  live: boolean;
  /** `cancel { close: true }` was asked: end with `done { closedEarly }`. */
  closeEarly: boolean;
  cancelled: boolean;
  /** Why the owner stopped it, when not the client's cancel: the error the client gets. */
  lost: Error | null;
  /** The run, once started: its `reachedCommit` makes cancellation a no-op. */
  run: Run | null;
  /** True for non-buffered streaming cursors (`cursor()` / `exportStream()`). */
  readonly cursor?: boolean;
}

interface PostedFrame {
  readonly sequence: number;
  /** Its bytes in the result window (`ResultFrame.byteLength`). */
  readonly bytes: number;
  release(): void;
}

interface Stream {
  readonly results: ResultStream;
  readonly session: number | null;
  /** Posted, unreleased, in sequence order (retains no payload buffers). */
  readonly posted: Fifo<PostedFrame>;
  finished: boolean;
  live: boolean;
  lastActivityMs: number;
}

/** A request waiting in its session's queue (#request). */
interface QueuedRequest {
  readonly session: number;
  /** COMMIT or ROLLBACK (`t: "commit"`/`"rollback"`): never refused behind a cursor. */
  readonly ending: boolean;
  /**
   * A ROLLBACK (`t: "rollback"`, or SQL `ROLLBACK` / `ABORT` on session 0): it ends the cursor that
   * holds its session inside the transaction instead of waiting for it (#endHolderForRollback).
   */
  readonly rollback: boolean;
  /** The same request was already here, running or queued, when this one came. */
  readonly repeats: boolean;
  /** Sent again after a reconnect: an earlier owner may have run it. */
  readonly retry: boolean;
  cancelled: boolean;
  close: boolean;
  /** Already answered with this refusal (#refuseBehindCursor): its turn does nothing. */
  refused: boolean;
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
  /** When its last task ended, while the owner hands over (`Connection.occupied`). */
  askedAt: number;
  /**
   * Running or queued tasks that are not autocommit DML. While it is zero and the session holds
   * no transaction, a read-only statement need not wait behind the queue (see #bypasses).
   */
  blocking: number;
  /** Reads running beside the queue (#serveBeside): drain and close wait for every one. */
  readonly bypassing: Set<Promise<void>>;
  /**
   * The buffered ones among them: requests queued after one wait for it (#request). A streaming
   * cursor is not here: its view is fixed when it starts, and it ends only when its caller takes
   * its frames, which may wait for those very requests (#detaches).
   */
  readonly ordered: Set<Promise<void>>;
  /**
   * The streaming cursor running as this session's queue task, which the session's later
   * requests wait for: one that did not detach (#detaches), inside a transaction or row-locking.
   */
  holder: { readonly seq: number; readonly windowBytes: number } | null;
}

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

const isPromise = (value: unknown): value is Promise<unknown> =>
  typeof value === "object" &&
  value !== null &&
  typeof (value as { then?: unknown }).then === "function";

const engineHealthError = (engine: OwnerEngine): Error | null => {
  const writePath = (engine as { readonly writePath?: { readonly failure?: Error | null } })
    .writePath;
  return writePath?.failure ?? null;
};

/**
 * What a request loses with its connection: administration that names no session (`compact`,
 * `reindex`) depends on no transaction, so only its result; everything else, an inspection bound to
 * a session included (`isSessionAdminOp`), the transaction it ran in.
 */
const lostWith = (request: Request): "result" | "transaction" =>
  request.t === "admin" && request.session === undefined ? "result" : "transaction";

/** How often a handover looks whether everything that had started has ended. */
const HANDOVER_POLL_MS = 5;

/** The shortest time between two hello-time sweeps of the owner's per-client state. */
export const HELLO_SWEEP_INTERVAL_MS = 1_000;

export class OwnerServer {
  readonly #engine: OwnerEngine;
  readonly #options: OwnerServerOptions;
  readonly #now: () => number;
  readonly #connections = new Set<Connection>();
  /** Disconnected clients can still own work past the commit boundary or session cleanup. */
  readonly #draining = new Set<Connection>();
  /** Completion of each executing request, by `clientId:seq`, for `inFlight` admissions. */
  readonly #inFlight = new Map<string, Promise<void>>();
  #steppingDown: StepDown["reason"] | null = null;
  #successor: Successor | null = null;
  /** The highest `minAppVersion` heard. Not stored: every owner learns it from its clients. */
  #minAppVersion: number;
  #fatalReported = false;
  #restorer: Connection | null = null;
  synchronous = 0;
  asynchronous = 0;

  constructor(engine: OwnerEngine, options: OwnerServerOptions) {
    this.#engine = engine;
    this.#options = options;
    this.#now = options.now ?? Date.now;
    this.#minAppVersion = appVersionOf(options.minAppVersion);
  }

  get engine(): OwnerEngine {
    return this.#engine;
  }

  get protocolRange(): { readonly min: number; readonly max: number } {
    const { protocol: max = PROTOCOL_VERSION, minProtocol, protocol } = this.#options;
    return { min: minProtocol ?? (protocol === undefined ? MIN_PROTOCOL_VERSION : max), max };
  }

  get options(): OwnerServerOptions {
    return this.#options;
  }

  get steppingDown(): StepDown["reason"] | null {
    return this.#steppingDown;
  }

  /** The oldest version of the app that this owner welcomes. */
  get minAppVersion(): number {
    return this.#minAppVersion;
  }

  /** The newer build this owner makes way for (`handOver`). */
  get successor(): Successor | null {
    return this.#successor;
  }

  now(): number {
    return this.#now();
  }

  get inFlight(): Map<string, Promise<void>> {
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
      // A message is a task entry point: start the worker's task clock here.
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
    // An import whose connection ended meanwhile stops here: its reservation may already be
    // released (end() closes the connection's snapshot transport), and a later import's request,
    // which waits for this one, must not be waited for in turn.
    signal.throwIfAborted();
    await Promise.all(
      [...this.#inFlight].filter(([key]) => key !== current).map(([, done]) => done),
    );
    signal.throwIfAborted();
    // Disconnected clients can still own started native cleanup after their request
    // has settled. Never close/reuse the native path or scratch beneath that work.
    // Not the importer's own connection: it is drained only once this request has ended, so
    // waiting for it would wait for itself (its runs' cleanup was awaited by its drain above).
    await Promise.all(
      [...this.#draining].filter((other) => other !== connection).map((other) => other.drained()),
    );
    // An import whose connection ended during that wait no longer holds the reservation: the
    // live sessions now open may be a later client's, which are not this import's to retire.
    signal.throwIfAborted();
    // Live sessions are outside ordinary request slots. Drain their native cleanup and
    // detach the old feed before import admission, path close or scratch reuse.
    await this.#engine.retireLive?.();
    // Session queue finalizers follow their run's completion.
    await Promise.resolve();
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
      // Not greeted yet (its hello is still queued): it belongs to no incarnation, and its hello
      // is answered with the current database's identity.
      if (old.databaseId === 0n) continue;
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
    // Both sweeps walk every client the owner remembers. Run on every hello, a mass reconnect
    // (every tab of an origin after a restart) costs clients × remembered entries, so they run at
    // most once per `HELLO_SWEEP_INTERVAL_MS` (and again whenever the clock steps back). Neither
    // decides anything: an entry swept a moment late is only memory kept a moment longer, and the
    // generation check below reads this client's own entry against the window itself.
    if (
      now - this.#lastHelloSweepAtMs >= HELLO_SWEEP_INTERVAL_MS ||
      now < this.#lastHelloSweepAtMs
    ) {
      this.#lastHelloSweepAtMs = now;
      for (const [id, seen] of this.#generations)
        if (now - seen.atMs > CLIENT_RETRY_WINDOW_MS) this.#generations.delete(id);
      // Every page load is a new client, so its hello is what grows the ledger: prune it here.
      this.#engine.ledger.prune(now);
    }
    const seen = this.#generations.get(clientId);
    if (
      seen !== undefined &&
      now - seen.atMs <= CLIENT_RETRY_WINDOW_MS &&
      generation <= seen.generation
    )
      return false;
    this.#generations.set(clientId, { generation, atMs: now });
    return true;
  }

  /** When `claimGeneration` last swept the generations and pruned the ledger. */
  #lastHelloSweepAtMs = Number.NEGATIVE_INFINITY;

  /**
   * What a client of these app versions must make way for, or null if it may connect. If this
   * page, or a tab that is connected, is too old for it, the owner hands the database over: every
   * tab then ends what it does and learns whether it may connect again. A client that `waits` is
   * told `olderTabs` instead, and changes nothing.
   */
  tooOldFor(client: {
    readonly clientId: string;
    readonly appVersion: number;
    readonly minAppVersion: number;
    readonly waits: boolean;
  }): Successor | "olderTabs" | null {
    const least = client.minAppVersion;
    if (least > this.#minAppVersion) {
      const older =
        appVersionOf(this.#options.appVersion) < least ||
        [...this.#connections].some(({ isOpen, appVersion }) => isOpen && appVersion < least);
      if (older && client.waits) return "olderTabs";
      this.#minAppVersion = least;
      if (older) this.#options.makeWay?.({ ...this.#ownBuild(), clientId: client.clientId });
    }
    return this.#successor ?? (client.appVersion < this.#minAppVersion ? this.#ownBuild() : null);
  }

  #ownBuild(): Successor {
    const { min, max } = this.protocolRange;
    return {
      protocol: max,
      minProtocol: min,
      engine: this.#options.engineVersion ?? ENGINE_VERSION,
      minAppVersion: this.#minAppVersion,
    };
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
   * Makes way for `successor`: from now on nothing new starts (`held`) and nobody is welcomed.
   * Resolves once what had started has ended, or waits for a caller or runs for longer than a
   * successor waits (`handoverTiming`). A commit past its commit point is
   * always waited for. The caller then steps down, which cancels the rest with nothing applied.
   */
  async handOver(successor: Successor): Promise<void> {
    this.#successor = successor;
    const since = performance.now();
    for (const connection of this.#connections) connection.hold();
    while ([...this.#connections].some((connection) => connection.occupied(since)))
      await new Promise((resolve) => setTimeout(resolve, HANDOVER_POLL_MS));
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
      connection.stepDown(reason);
    }
  }

  /** Broadcasts an owner diagnostic to every open client connection. */
  broadcastDiagnostic(
    kind: "uncaught" | "unhandledRejection" | "maintenance" | "coordination",
    context: string,
    error: unknown,
  ): void {
    const wire = toWireError(error);
    for (const connection of [...this.#connections])
      connection.post({ t: "diagnostic", kind, context, error: wire });
  }

  /** Set once storage stopped answering: what this owner tells the requests it leaves. */
  silentStorage: StorageUnresponsiveError | null = null;

  /** The refusal, once this owner's storage is full. */
  storageFull: StoreQuotaError | null = null;

  /**
   * Tells every client that storage is full and writes are refused from now on; a client that
   * connects later is told when it is welcomed.
   */
  reportStorageFull(refusal: StoreQuotaError): void {
    this.storageFull = refusal;
    const error = toWireError(refusal);
    for (const connection of [...this.#connections])
      if (connection.isOpen)
        connection.post({
          t: "diagnostic",
          kind: "maintenance",
          context: STORAGE_FULL_CONTEXT,
          error,
        });
  }

  /**
   * Reports a sticky write-path or extent-space failure once: broadcasts a `maintenance`
   * diagnostic when `context` is provided and invokes `onFatal` so the host steps down cleanly
   * instead of wedging while holding its locks. When storage stopped answering, it does so a turn
   * later: the requests that waited for it end now and answer first (`end` answers the others).
   */
  reportFatal(error: unknown, context?: string): void {
    if (this.#fatalReported || this.#steppingDown !== null) return;
    this.#fatalReported = true;
    if (context !== undefined) this.broadcastDiagnostic("maintenance", context, error);
    this.silentStorage = storageUnresponsive(error);
    if (this.silentStorage === null) this.#options.onFatal?.(error);
    else setTimeout(() => this.#options.onFatal?.(error), 0);
  }

  /** Checks for a sticky background write-path or extent-space failure and triggers recovery. */
  checkHealth(): Error | null {
    if (this.#fatalReported || this.#steppingDown !== null) return null;
    const failure =
      this.#options.healthError !== undefined
        ? this.#options.healthError()
        : engineHealthError(this.#engine);
    if (failure !== null)
      this.reportFatal(failure, "write-path: background storage failure; stepping down");
    return failure;
  }
}

/** An app version from outside: a whole number, or 0 for anything else. */
const appVersionOf = (value: unknown): number =>
  Number.isSafeInteger(value) && (value as number) > 0 ? (value as number) : 0;

class Connection {
  /** The client's (its hello's). */
  appVersion = 0;
  #databaseId = 0n;
  #drainingForRestore = false;
  #snapshots: SnapshotConnection | undefined;
  #snapshotClosing: Promise<void> | undefined;
  #snapshotActivityMs = 0;
  #returns: ReturnPool | null = null;
  readonly #server: OwnerServer;
  readonly #port: ServerPort;
  clientId = "";
  generation = 0;
  /** The protocol version negotiated in the handshake (0 before `welcome`). */
  protocol = 0;
  /** The capabilities negotiated in the handshake (empty before `welcome`). */
  capabilities: readonly string[] = [];
  #clientBytes: Uint8Array = new Uint8Array(16);
  #livenessLock = "";
  #state: "handshake" | "open" | "closed" = "handshake";
  readonly #sessions = new Map<number, SessionSlot>();
  readonly #prepared: ReturnType<OwnerEngine["createPreparedCache"]>;
  readonly #running = new Map<number, Running>();
  /** Runs whose outcome is answered but whose resources are still retiring (`Run.cleaned`). */
  readonly #cleaning = new Set<Promise<void>>();
  /** Requests waiting behind their session, by seq: a cancel marks them. */
  readonly #queued = new Map<number, QueuedRequest>();
  /**
   * Cursors holding their session inside a transaction while they run (#request `holds`): their
   * `rows` and `done` say so (`holdsSession`), and the client refuses that session's next requests
   * until its caller closes the cursor or reads it to its end (client.ts `#heldBy`), whether or
   * not the owner has finished it by then.
   */
  readonly #holding = new Set<number>();
  /**
   * Seq numbers whose non-close `cancel` arrived before the request itself (e.g., abort during
   * structured clone of `postMessage` parameters). Pruned by `resolvedThrough` and capped.
   */
  readonly #voidedSeqs = new Set<number>();
  readonly #streams = new Map<number, Stream>();
  readonly #live = new Map<number, LiveHandle>();
  #keyStream: { readonly seq: number; readonly stream: KeyStream } | null = null;
  readonly #inspectionReplies = new Map<
    number,
    { reply: OwnedAdminReply<unknown>; live: boolean; postedAt: number }
  >();
  /** The highest request sequence read (`StepDown.through`). */
  #through = 0;
  /** The owner hands over: what has not started waits for the next owner (`hold`). */
  #leaving = false;
  #aliveTimer: ReturnType<typeof setInterval> | null = null;
  #lastPostAt = 0;
  #sweepTimer: ReturnType<typeof setInterval> | null = null;
  #watch: { readonly gone: AbortSignal; stop(): void } | null = null;
  #watchIdle: ReturnType<typeof setTimeout> | null = null;
  /** Until its `hello`. */
  readonly #greeting: ReturnType<typeof setTimeout>;
  #livenessHeld = false;
  #onDrained: (() => void) | null = null;
  #drainWait: Promise<void> | null = null;

  constructor(server: OwnerServer, port: ServerPort) {
    this.#server = server;
    this.#port = port;
    this.#prepared = server.engine.createPreparedCache();
    this.#greeting = setTimeout(() => {
      this.end("bye");
    }, helloTiming.boundMs);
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
    // Not greeted yet: it has run nothing, and replacement leaves it open for its hello
    // (`finishReplacement`), so it must not be left drained (every later result refused).
    if (this.#state === "handshake") return;
    this.#drainingForRestore = true;
    for (const handle of this.#live.values()) handle.close();
    this.#live.clear();
    this.#closeKeyChanges();
    for (const queued of this.#queued.values()) queued.cancelled = true;
    for (const [seq, running] of this.#running) {
      if (seq === except) continue;
      running.lost = new SessionLostError(
        running.cursor === true ? "cursor" : "transaction",
        seq,
        running.run?.reachedCommit === true ? "unknown" : "none",
      );
      if (running.run?.reachedCommit !== true) this.#abortRunning(running, running.lost);
    }
    for (const [seq, stream] of this.#streams) {
      for (const frame of stream.posted.takeAll()) frame.release();
      if (this.#running.get(seq)?.run?.reachedCommit !== true)
        stream.results.cancel(new SessionLostError("result", seq));
    }
    // Every old connection ends after restore, even if it fails. Retire the cache through
    // its public contract now; concrete cache-only methods cannot be required of an owner.
    this.#prepared.close();
    for (const slot of this.#sessions.values()) {
      this.#endGeneration(slot);
      if (!slot.busy && slot.bypassing.size === 0 && slot.pending === 0) this.#closeSession(slot);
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
    // A cancelled statement's read may still be running on the path this import replaces: wait
    // until every run this connection started has retired (`Run.cleaned`), as owner close does.
    while (this.#cleaning.size !== 0) await Promise.all(this.#cleaning);
  }

  /** Snapshot transport has generation-scoped handles, not replayable ledger outcomes.
   * In particular, upload commands must never touch a closed/replaced write-path ledger. */
  async #snapshotRequest(request: Extract<Request, { t: "admin" }>): Promise<void> {
    if (!isSnapshotOp(request.op)) throw new ProtocolError("Not a snapshot command");
    if (this.#running.has(request.seq)) return;
    // An open belongs to no earlier connection: its transfer starts here, and one a first send
    // may have started ended with that connection. So a resent open runs as a new one. That is an
    // ordinary case: a finished import resets every connection just after its answer, and the
    // caller's next transfer may be sent between the two.
    const opens = request.op === "snapshotImportOpen" || request.op === "snapshotExportOpen";
    if (!opens && (request.retry || request.generation !== this.generation)) {
      this.#voidedSeqs.delete(request.seq);
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(
          new SnapshotHandleError("Snapshot connection changed; start a new transfer"),
        ),
      });
      return;
    }
    if (request.cancelled === true || this.#voidedSeqs.delete(request.seq)) {
      this.post({ t: "error", seq: request.seq, error: toWireError(new CancelledError()) });
      return;
    }
    const abort = ownedController();
    const running: Running = {
      abort,
      session: null,
      live: request.live || this.#livenessHeld,
      closeEarly: false,
      cancelled: false,
      lost: null,
      run: null,
    };
    this.#running.set(request.seq, running);
    const key = `${this.clientId}:${String(request.seq)}`;
    let settle!: () => void;
    this.#server.inFlight.set(
      key,
      new Promise<void>((resolve) => {
        settle = resolve;
      }),
    );
    this.#server.asynchronous++;
    this.#updateAlive();
    let reserved = false;
    try {
      if (request.op === "snapshotImportOpen") {
        const refuseBesideSnapshot = () => {
          if (this.#snapshots?.active === true)
            throw new SnapshotHandleError("Close this connection's active snapshot first");
        };
        refuseBesideSnapshot();
        const asked = (
          this.#server.options.snapshots ?? this.#server.engine.snapshots
        )?.importable?.();
        if (asked != null) {
          await asked;
          abort.signal.throwIfAborted();
          // One may have opened during the wait: its reads could not go on once this reserves.
          refuseBesideSnapshot();
        }
        // Another import of this connection that waited too was aborted when the first reserved.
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
      // An import's own errors already say whether it published; any other published nothing.
      const said = errorCode(error).startsWith("MINNOW_IMPORT_");
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(said ? error : forRequest(error, "none")),
      });
      if (isFatalWriteFailure(error)) this.#server.reportFatal(error);
    } finally {
      this.#running.delete(request.seq);
      this.#server.inFlight.delete(key);
      settle();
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
    for (const stream of this.#streams.values()) count += stream.posted.size;
    return count;
  }

  /**
   * Posts to the client. Result buffers are transferred, except below `TRANSFER_MIN_BYTES` in all,
   * where cloning is cheaper. Explicit exports always transfer; either way frame credits stay
   * charged until released, independently of export buffer returns.
   */
  post(
    message: OwnerMessage,
    transfer: ArrayBuffer[] = [],
    recycling = false,
    owned = false,
  ): void {
    if (this.#state === "closed") return;
    this.#lastPostAt = this.#server.now();
    const list = recycling ? transfer : transferFor(transfer);
    if (owned) postOwnedMessage(this.#port, message, list);
    else this.#port.postMessage(message, list);
  }

  #abortRunning(running: Running, reason: unknown): void {
    if (running.abort !== null) running.abort.abort(reason);
    else running.run?.results.cancel(reason);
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

  #isClosed(): boolean {
    return this.#state === "closed";
  }

  receive(data: unknown): void {
    if (this.#isClosed()) return;
    this.#server.checkHealth();
    if (this.#isClosed()) return;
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
      clearTimeout(this.#greeting);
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
        if (this.#keyStream?.seq === message.target)
          this.#keyStream.stream.acknowledge(message.version);
        else this.#live.get(message.target)?.ack(message.version, message.accepted !== false);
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
        if (Number.isSafeInteger(message.seq)) this.#through = Math.max(this.#through, message.seq);
        // Apply releases riding on the request first so they free window space for it.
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

  #refuseSuperseded(successor: Successor): void {
    const { min, max } = this.#server.protocolRange;
    this.post({
      t: "refused",
      reason: "superseded",
      ownerProtocol: max,
      ownerMinProtocol: min,
      ownerBuild: this.#server.options.build,
      successor,
    });
    this.end("refused");
  }

  #hello(hello: Hello): void {
    const server = this.#server;
    const { min: minProtocol, max: protocol } = server.protocolRange;
    let negotiated: number | null;
    let capabilities: readonly string[];
    try {
      negotiated = negotiateProtocol(helloProtocolRange(hello), {
        min: minProtocol,
        max: protocol,
      });
      capabilities = negotiateCapabilities(
        server.options.capabilities ?? PROTOCOL_CAPABILITIES,
        hello.capabilities,
      );
    } catch (error) {
      this.#protocolFailure(hello, error);
      return;
    }
    // A refusal is terminal: the connection ends here, whether or not the client says `bye`
    // (a refused client drops its port, owner/client.ts `#refuseHandshake`).
    if (server.successor !== null) {
      this.#refuseSuperseded(server.successor);
      return;
    }
    // Only disjoint ranges refuse: an overlap is served at the highest version both speak.
    if (negotiated === null) {
      this.post({
        t: "refused",
        reason: "version",
        ownerProtocol: protocol,
        ownerMinProtocol: minProtocol,
        ownerBuild: server.options.build,
      });
      this.end("refused");
      return;
    }
    if (server.steppingDown !== null) {
      this.post({
        t: "refused",
        reason: "steppingDown",
        ownerProtocol: protocol,
        ownerBuild: server.options.build,
      });
      this.end("refused");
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
    const replaced = hello.databaseId !== null && hello.databaseId !== server.engine.databaseId;
    const app = {
      clientId: hello.clientId,
      appVersion: appVersionOf(hello.appVersion),
      // A page that must open a new client in any case makes no other tab leave.
      minAppVersion: replaced ? 0 : appVersionOf(hello.minAppVersion),
      waits: hello.waits === true,
    };
    const successor = server.tooOldFor(app);
    if (successor === "olderTabs") {
      this.post({
        t: "refused",
        reason: "olderTabs",
        ownerProtocol: protocol,
        ownerBuild: server.options.build,
      });
      this.end("refused");
      return;
    }
    if (successor !== null) {
      this.#refuseSuperseded(successor);
      return;
    }
    // Only now: a page that is too old needs a reload, not a new client.
    if (replaced) {
      this.post({
        t: "refused",
        reason: "databaseReplaced",
        ownerProtocol: protocol,
        ownerBuild: server.options.build,
      });
      this.end("refused");
      return;
    }
    this.appVersion = app.appVersion;
    this.#databaseId = server.engine.databaseId;
    if (!server.claimGeneration(hello.clientId, hello.generation)) {
      // A newer connection of this client exists (or existed): this one is stale.
      this.post({
        t: "refused",
        reason: "staleGeneration",
        ownerProtocol: protocol,
        ownerBuild: server.options.build,
      });
      this.end("refused");
      return;
    }
    this.clientId = hello.clientId;
    this.#clientBytes = hexToBytes(hello.clientId);
    this.generation = hello.generation;
    this.#livenessLock = hello.livenessLock;
    this.protocol = negotiated;
    this.capabilities = capabilities;
    this.#state = "open";
    server.supersede(this.clientId, this.generation, this);
    this.post({
      t: "welcome",
      databaseId: this.#databaseId,
      protocol: negotiated,
      capabilities,
      build: server.options.build,
      engine: server.options.engineVersion ?? ENGINE_VERSION,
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
    if (server.storageFull !== null)
      this.post({
        t: "diagnostic",
        kind: "maintenance",
        context: STORAGE_FULL_CONTEXT,
        error: toWireError(server.storageFull),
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
        ordered: new Set(),
        holder: null,
        retireSequence: null,
        askedAt: 0,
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
    else if (this.#state === "closed" && slot.bypassing.size === 0) this.#closeSession(slot);
    this.#checkDrained();
  }

  #afterTask(slot: SessionSlot): void {
    slot.pending--;
    if (this.#leaving) slot.askedAt = performance.now();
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

  /** What admission would answer this request, without admitting it (`RequestLedger.peek`). */
  #peek(request: Request): ReturnType<OwnerLedger["peek"]> {
    return this.#server.engine.ledger.peek(
      {
        clientId: this.clientId,
        sequence: request.seq,
        sentAtMs: request.sentAtMs,
        resolvedThrough: request.resolvedThrough,
        ...(request.unresolved === undefined ? {} : { unresolved: request.unresolved }),
      },
      this.#server.now(),
    );
  }

  /**
   * A replacement in progress (or a cancel before it ran) refuses the request. The ledger is
   * asked first, whatever the sender says, with admission's own checks (`RequestLedger.peek`) and
   * in its order: an expired request is expired here too, and a stale one is not answered. A
   * request whose outcome the ledger holds took effect, and is answered from it ("Exactly-once";
   * a peer may deliver the same request twice without `retry`). A request whose original is still
   * running has an effect no one knows yet: it waits for the original, then is answered from the
   * ledger, or as an unknown effect if nothing was recorded; the refusal records nothing.
   * Otherwise a request sent for the first time has run nowhere: "replacement in progress",
   * nothing took effect. A resent one may already have run on its old connection (an autocommit
   * write past its commit point commits there): an unknown effect, never "nothing took effect". A
   * held outcome is answered from the ledger record (`#replay`), not from a plan: a failure as
   * `RecordedFailureError`, a write that returned rows
   * as `CommittedWithoutResultError` when rows were asked for, any other commit as `done` with its
   * recorded command tag and counts.
   */
  #refuseForReplacement(
    request: Request,
    slot: SessionSlot | null,
    waited = false,
  ): void | Promise<void> {
    const known = this.#peek(request);
    switch (known.kind) {
      case "expired":
      case "stale":
      case "window":
      case "duplicate":
        return this.#answerAdmission(request, known, slot);
      case "inFlight": {
        const original = this.#server.inFlight.get(`${this.clientId}:${String(request.seq)}`);
        if (original !== undefined && !waited)
          return original.then(() => this.#refuseForReplacement(request, slot, true));
        break;
      }
      case "none":
        if (!request.retry && !waited) {
          this.post({
            t: "error",
            seq: request.seq,
            error: toWireError(new SnapshotHandleError("Database replacement is in progress")),
          });
          return;
        }
    }
    this.post({
      t: "error",
      seq: request.seq,
      error: toWireError(new SessionLostError("result", request.seq, "unknown")),
    });
  }

  #pruneVoided(resolvedThrough: number): void {
    if (this.#voidedSeqs.size === 0 || resolvedThrough <= 0) return;
    for (const seq of this.#voidedSeqs) if (seq <= resolvedThrough) this.#voidedSeqs.delete(seq);
  }

  #request(request: Request): void {
    this.#pruneVoided(request.resolvedThrough);
    if (this.#refuseReplaced(request)) return;
    if (!this.#server.replacementAllows(this, request)) {
      const session = "session" in request ? (request.session ?? 0) : 0;
      void this.#refuseForReplacement(request, this.#sessions.get(session) ?? null);
      return;
    }
    if (request.t === "admin" && isSnapshotOp(request.op)) {
      if (this.#leaving && this.#snapshots?.active !== true)
        this.post({ t: "held", seq: request.seq });
      else void this.#snapshotRequest(request);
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
    if (request.t === "admin" && isSessionAdminOp(request.op) !== (session !== null)) {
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
      request.t === "keyChangesOpen" ||
      (request.t === "admin" && !isSessionAdminOp(request.op))
    ) {
      // Session-free requests do not wait behind a session.
      void this.#serveOne(request, null);
      return;
    }
    const classified = this.#classify(slot, request);
    if (classified.kind === "read" && this.#bypasses(slot)) {
      this.#serveBeside(slot, request, classified.planned, !this.#detaches(request));
      return;
    }
    // PostgreSQL: ROLLBACK closes the transaction's cursors. One that holds the session would
    // otherwise keep the ROLLBACK waiting for its caller, who waits for the ROLLBACK. Only a
    // protocol rollback or a session-0 non-queryOnly SQL ROLLBACK closes a holder; illegal SQL
    // ROLLBACK inside a callback transaction or queryOnly call is refused normally.
    const rollback =
      request.t === "rollback" ||
      (slot.id === 0 &&
        request.t === "statement" &&
        request.scopedTransaction !== true &&
        request.queryOnly !== true &&
        classified.control === "rollback");
    if (rollback) this.#endHolderForRollback(slot);
    if (!ending && this.#holderWaitsForCaller(slot)) {
      this.#refuseBehindCursor(request.seq);
      return;
    }
    const blocks = classified.kind !== "dml";
    if (blocks) slot.blocking++;
    const unblock = (): void => {
      if (blocks) slot.blocking--;
    };
    const queued: QueuedRequest = {
      session: slot.id,
      ending,
      rollback,
      retry: request.retry,
      repeats:
        this.#queued.has(request.seq) ||
        this.#server.inFlight.has(`${this.clientId}:${String(request.seq)}`),
      cancelled: false,
      close: false,
      refused: false,
    };
    this.#queued.set(request.seq, queued);
    // A read that bypassed the queue was issued before this request: whatever this is (BEGIN,
    // DDL, another write), it waits for those reads to settle, as strict order would have made it.
    // Only the write already ahead of a bypassing read runs beside it. A streaming cursor is not
    // waited for (#detaches).
    const earlier = slot.ordered.size === 0 ? null : [...slot.ordered];
    const serve = (): void | Promise<void> => {
      this.#queued.delete(request.seq);
      if (queued.refused) {
        unblock();
        return;
      }
      // A cancelled queued request never ran here. A resend may have run on its old connection,
      // and a request the ledger knows (held, running, expired or stale) is answered as admission
      // would, however it was sent: whether a replacement's drain or its caller cancelled it,
      // answer from the ledger or as an unknown effect, never "cancelled before it took effect".
      if (queued.cancelled) {
        this.#voidedSeqs.delete(request.seq);
        unblock();
        // So is one whose first copy has run meanwhile, even if that left no record.
        const unrecorded = this.#peek(request).kind === "none";
        if (request.retry || queued.repeats || !unrecorded) {
          if (!this.#refuseReplaced(request))
            void this.#refuseForReplacement(request, slot, queued.repeats && unrecorded);
        } else this.#answerCancelledBeforeStart(request, slot, queued.close);
        return;
      }
      if (
        this.#detaches(request) &&
        (slot.engine?.transaction ?? "idle") === "idle" &&
        this.#state === "open" &&
        !this.#drainingForRestore
      ) {
        // Its turn came outside a transaction: it starts here, in order, and the queue moves on
        // once it has taken its snapshot, as for a cursor that bypassed the queue (#detaches).
        // Classified again: one that did not plan when it arrived (its table created by DDL
        // queued ahead of it) may plan now.
        const now = classified.kind === "read" ? classified : this.#classify(slot, request);
        if (now.kind === "read") {
          unblock();
          this.#serveBeside(slot, request, now.planned, false);
          return;
        }
      }
      // A streaming cursor that runs here holds the session until it ends (#holderWaitsForCaller).
      const holds = this.#detaches(request) && "result" in request;
      if (holds) {
        slot.holder = { seq: request.seq, windowBytes: request.result.windowBytes };
        if ((slot.engine?.transaction ?? "idle") !== "idle") this.#holding.add(request.seq);
      }
      const release = (): void => {
        if (holds && slot.holder?.seq === request.seq) slot.holder = null;
        if (holds) this.#holding.delete(request.seq);
        unblock();
      };
      let result: void | Promise<void>;
      try {
        result = this.#serveOne(request, slot);
      } catch (error) {
        release();
        throw error;
      }
      if (isPromise(result)) return result.finally(release);
      release();
      return result;
    };
    this.#enqueue(slot, () =>
      earlier === null ? serve() : Promise.allSettled(earlier).then(serve),
    );
  }

  /**
   * What a request is for the read bypass, decided from its type/plan (never its text):
   * "dml" for an autocommit modification (including non-retry batch `write` requests outside an
   * active transaction), "read" for a read-only query (`query()`, no row locks, no volatile
   * function: no sequence, lock or session effect; one sent again too, when it depended on no
   * transaction), "other" for everything else, including a
   * statement that does not plan yet (it may depend on DDL queued ahead of it).
   */
  #classify(
    slot: SessionSlot,
    request: Request,
  ): {
    readonly kind: "dml" | "read" | "other";
    readonly planned: PlannedStatement | null;
    /** Transaction control's action (`PlannedStatement.control`), when it plans as one. */
    readonly control?: PlannedStatement["control"];
  } {
    // A read sent again after a reconnect is still a read. As anything else, a cursor would hold
    // its session, and refuse every statement on it until its caller has read to the end.
    if (
      request.retry &&
      !(request.t === "statement" && request.queryOnly === true && request.resendable)
    )
      return { kind: "other", planned: null };
    if (request.t === "write")
      return {
        kind: (slot.engine?.transaction ?? "idle") === "idle" ? "dml" : "other",
        planned: null,
      };
    if (request.t !== "statement" || request.scopedTransaction === true)
      return { kind: "other", planned: null };
    let planned: PlannedStatement;
    try {
      planned = this.#planStatement(this.#engineSession(slot), request.text, request.prepared);
    } catch {
      return { kind: "other", planned: null };
    }
    if (planned.controlsTransaction)
      return { kind: "other", planned: null, control: planned.control };
    if (planned.kind === "modify") return { kind: "dml", planned: null };
    const lowered = planned.lowered;
    return planned.kind === "query" &&
      request.queryOnly === true &&
      lowered.kind === "query" &&
      lowered.plan.hasRowLocking !== true &&
      !lowered.plan.volatile
      ? { kind: "read", planned }
      : { kind: "other", planned: null };
  }

  /**
   * engine/transactions.mdx: reads through query() do not take turns and never wait behind a
   * callback. A session's read-only queries therefore never serialize behind each other or behind
   * that session's own autocommit writes (SQL DML or batch writes), provided the session holds no
   * transaction (whose staged rows the read must see in order) and nothing else is ahead of it
   * (DDL, transaction control, session state, an unplannable statement). Each read runs on the
   * same session, keeps that session's state, and reads the latest committed snapshot: every write
   * the session has had acknowledged, none it is still waiting on.
   */
  #bypasses(slot: SessionSlot): boolean {
    return (
      slot.blocking === 0 &&
      slot.retireSequence === null &&
      (slot.engine?.transaction ?? "idle") === "idle" &&
      this.#state === "open" &&
      !this.#drainingForRestore
    );
  }

  /**
   * Whether a read, once started outside a transaction, releases its session's queue before it
   * ends: a streaming cursor (`cursor()`, `exportStream()`), not a buffered read.
   *
   * engine/transactions.mdx and PostgreSQL: a cursor reads the snapshot it took when it opened.
   * Here that pin is taken synchronously as it starts (owner/compose.ts `#query`), so nothing
   * issued after it can change what it returns, and its failure fails no transaction opened
   * after it (compose.ts `#abortOnFailure`). Strict order would add nothing but a wait, and a
   * cursor larger than its result window cannot end until its caller takes the next frame: a
   * write issued between frames (`for await (const frame of db.cursor(...)) await
   * db.execute(...)`) would wait for the cursor that waits for it, until the abandoned-stream
   * sweep failed the cursor 30 s later. So requests after it run as if it had ended; drain and
   * close still wait for it (`bypassing`).
   */
  #detaches(request: Request): boolean {
    return request.t === "statement" && request.result.buffered !== true;
  }

  /**
   * Whether `slot`'s queue is held by a streaming cursor that cannot go on until its caller takes
   * frames: a full result window of frames posted and not released. A request queued behind it
   * would wait for that caller; a caller that waits for the request (a statement between frames
   * of `for await (const frame of tx.cursor(...))`) never takes another frame. Inside a
   * transaction the cursor's statement and the next one cannot overlap (one statement at a time,
   * write/transaction.ts `statement`), and a row-locking cursor holds the writer turn, so the
   * request is refused at once (#refuseBehindCursor) instead of waiting for the abandoned-stream
   * sweep. A cursor whose rows fit in its window ends without its caller: requests behind it wait.
   */
  #holderWaitsForCaller(slot: SessionSlot): boolean {
    const holder = slot.holder;
    if (holder === null) return false;
    if (this.#running.get(holder.seq)?.cancelled === true) return false;
    const stream = this.#streams.get(holder.seq);
    if (stream === undefined || stream.finished) return false;
    let bytes = 0;
    for (const frame of stream.posted) bytes += frame.bytes;
    return bytes >= holder.windowBytes;
  }

  /** Answers a request that would wait for a cursor that waits for its caller. */
  #refuseBehindCursor(seq: number): void {
    this.post({
      t: "error",
      seq,
      error: toWireError(new TypeError(CURSOR_HOLDS_SESSION_MESSAGE)),
    });
  }

  /** `holdsSession` on a reply of `seq` (#holding). */
  #holdsSession(seq: number): { readonly holdsSession?: true } {
    return this.#holding.has(seq) ? { holdsSession: true } : {};
  }

  /**
   * A ROLLBACK for `slot` arrived: the cursor holding its session inside the transaction is closed
   * now (as `cancel { close: true }` does), so the ROLLBACK runs as soon as the cursor's statement
   * has ended, not when its caller takes more frames. A cursor outside a transaction is not
   * closed: ROLLBACK ends nothing of it.
   */
  #endHolderForRollback(slot: SessionSlot): void {
    const holder = slot.holder;
    if (holder !== null && this.#holding.has(holder.seq)) this.#cancel(holder.seq, true);
  }

  /** The holder of `session`'s queue now waits for its caller: refuse what queued behind it. */
  #refuseQueuedBehindCursor(session: number): void {
    const slot = this.#sessions.get(session);
    if (slot === undefined || !this.#holderWaitsForCaller(slot)) return;
    // A ROLLBACK waiting behind it ends it instead: nothing behind it is refused.
    for (const queued of this.#queued.values())
      if (queued.session === session && queued.rollback && !queued.cancelled && !queued.refused) {
        this.#endHolderForRollback(slot);
        if (!this.#holderWaitsForCaller(slot)) return;
        break;
      }
    for (const [seq, queued] of this.#queued) {
      if (queued.session !== session || queued.ending || queued.cancelled || queued.refused)
        continue;
      queued.refused = true;
      this.#queued.delete(seq);
      this.#refuseBehindCursor(seq);
    }
  }

  /**
   * Serves a read beside its session's queue; drain and close still wait for it. Requests queued
   * after it wait for it when `ordered` (#request).
   */
  #serveBeside(
    slot: SessionSlot,
    request: Request,
    preplanned: PlannedStatement | null,
    ordered: boolean,
  ): void {
    slot.pending++;
    slot.timer.start();
    const entry: { promise?: Promise<void> } = {};
    const done = (): void => {
      if (entry.promise !== undefined) {
        slot.bypassing.delete(entry.promise);
        slot.ordered.delete(entry.promise);
      }
      this.#afterTask(slot);
      if (this.#state === "closed" && !slot.busy && slot.bypassing.size === 0)
        this.#closeSession(slot);
      this.#checkDrained();
    };
    let result: void | Promise<void>;
    try {
      result = this.#serveOne(request, slot, preplanned);
    } catch {
      result = undefined;
    }
    if (!isPromise(result)) {
      done();
      return;
    }
    const settled = result.then(done, done);
    entry.promise = settled;
    slot.bypassing.add(settled);
    if (ordered) slot.ordered.add(settled);
  }

  #answerCancelledBeforeStart(request: Request, slot: SessionSlot, close: boolean): void {
    if (!close) {
      this.post({ t: "error", seq: request.seq, error: toWireError(new CancelledError()) });
      return;
    }
    this.post({
      t: "done",
      seq: request.seq,
      columns: null,
      columnsCatalogVersion: -1,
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
    preplanned: PlannedStatement | null = null,
  ): void | Promise<void> {
    // The owner hands over: only the statements of a transaction that is open still start.
    if (this.#leaving && (slot?.engine?.transaction ?? "idle") === "idle") {
      this.post({ t: "held", seq: request.seq });
      return;
    }
    // A queued request may have arrived before replacement. Check again at execution.
    if (this.#refuseReplaced(request)) return;
    if (!this.#server.replacementAllows(this, request))
      return this.#refuseForReplacement(request, slot);
    const server = this.#server;
    const engine = server.engine;
    // Plan first (synchronous, cached): the scope depends on what the statement is.
    const session = slot === null ? null : this.#engineSession(slot);
    let planned: PlannedStatement | null = null;
    let planError: unknown = null;
    // The text whose lowering threw, if planning failed there (not on a protocol error).
    const lowering: { text: string | null } = { text: null };
    if (request.t === "statement" && session !== null) {
      if (preplanned !== null && preplanned.catalogVersion === session.catalogVersion) {
        planned = preplanned;
      } else {
        try {
          const plan = this.#planStatement(session, request.text, request.prepared, lowering);
          if (
            request.scopedTransaction === true &&
            (plan.control === "begin" || plan.control === "commit" || plan.control === "rollback")
          )
            throw new TypeError(
              "A callback transaction owns its BEGIN, COMMIT and ROLLBACK boundary",
            );
          if (request.queryOnly === true && plan.kind !== "query")
            throw new TypeError(
              "query() and cursor() accept SELECT statements; use execute() for other statements",
            );
          // Kept only once accepted: a refused BEGIN, COMMIT or ROLLBACK never ran, so its control
          // tag must not choose the ledger scope, the retry answer or the recorded action.
          planned = plan;
        } catch (error) {
          planError = error;
        }
      }
    }
    const before = session?.transaction ?? "idle";
    const scope = ledgerScope({
      kind: request.t === "admin" && request.session !== undefined ? "statement" : request.t,
      control: planned?.control ?? null,
      before,
      retry: request.retry,
      resendable: request.resendable,
    });
    const identity = ledgerIdentity(this.clientId, request, slot?.id ?? 0, scope);
    const now = server.now();
    const admission = engine.ledger.admit(identity, now);
    if (admission.kind !== "execute") return this.#answerAdmission(request, admission, slot);
    const voided = this.#voidedSeqs.delete(request.seq);
    if (request.retry && !request.resendable) {
      // First sight of a request that depended on its old connection: never run it here. What
      // the ledger's silence proves depends on the request. A BEGIN, COMMIT or ROLLBACK leaves
      // nothing durable but a commit, whose outcome the commit itself records (format/ledger.ts
      // "Durability"): absent, it did not commit. A statement inside a transaction records its
      // outcome in memory only, and its transaction may have committed after it: unknown.
      const control =
        request.t === "begin" ||
        request.t === "commit" ||
        request.t === "rollback" ||
        planned?.control === "begin" ||
        planned?.control === "commit" ||
        planned?.control === "rollback";
      engine.ledger.settle(this.clientId, request.seq);
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(
          new SessionLostError(lostWith(request), request.seq, control ? "none" : "unknown"),
        ),
      });
      return;
    }
    if (request.cancelled === true || voided) {
      engine.ledger.settle(this.clientId, request.seq);
      this.post({ t: "error", seq: request.seq, error: toWireError(new CancelledError()) });
      return;
    }
    if (planError !== null) {
      // Admitted: a statement that failed to lower takes the snapshot it would have taken in
      // PostgreSQL before failing; an unadmitted, expired or refused retry above took none.
      if (typeof lowering.text === "string") {
        try {
          session?.statementFailed(lowering.text);
        } catch {
          // Never drop the error reply or leave a transaction/write turn wedged on a failed rule check.
        }
      }
      session?.fail();
      this.#finishLedger(request, planned, before, session, null, true, planError);
      this.post({ t: "error", seq: request.seq, error: toWireError(planError) });
      return;
    }
    return this.#execute(request, planned, slot, session, before);
  }

  /** Plans against the session's catalog (a transaction's own DDL included). */
  #planStatement(
    session: EngineSession,
    text: string | null,
    prepared: number | null,
    lowering: { text: string | null } = { text: null },
  ): PlannedStatement {
    // Records the text being lowered: when lowering throws, it stays (`statementFailed`).
    const plan = (sql: string): PlannedStatement => {
      lowering.text = sql;
      const planned = session.plan(sql);
      lowering.text = null;
      return planned;
    };
    if (prepared !== null) {
      const entry = this.#prepared.get(String(prepared));
      if (entry === undefined) {
        if (text !== null) return plan(text);
        throw new ProtocolError(`Prepared statement ${String(prepared)} does not exist`);
      }
      if (text !== null && text !== entry.text)
        throw new ProtocolError("Prepared fallback SQL does not match its handle");
      // Re-planned against the session's catalog when it differs (the planned entry stays the
      // shared one, so a transaction's private plan never outlives it).
      return entry.planned.catalogVersion === session.catalogVersion
        ? entry.planned
        : plan(entry.text);
    }
    if (text === null) throw new ProtocolError("A statement needs text or a prepared id");
    if (typeof text !== "string") throw new ProtocolError("Statement text must be a string");
    return plan(text);
  }

  #answerAdmission(
    request: Request,
    admission: Exclude<Admission, { kind: "execute" }>,
    slot: SessionSlot | null,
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
        // A statement of an ended generation's transaction: that transaction may have committed
        // before the generation ended (its statements' outcomes went with it), so not "none".
        this.post({
          t: "error",
          seq,
          error: toWireError(new SessionLostError(lostWith(request), seq, "unknown")),
        });
        return;
      case "inFlight": {
        const original = this.#server.inFlight.get(`${this.clientId}:${String(seq)}`);
        if (original === undefined) {
          this.post({
            t: "error",
            seq,
            error: toWireError(new ProtocolError("Duplicate of an unknown request")),
          });
          return;
        }
        // Wait for the original, then answer from the ledger (or run, if it settled).
        return original.then(() => this.#serveOne(request, slot));
      }
      case "duplicate":
        this.#replay(request, admission.outcome, slot);
        return;
    }
  }

  /**
   * Answers a recorded duplicate from its ledger record: its tag, counts, RETURNING flag or failure
   * code come from the record, never from a plan of the duplicate. (An ordinary duplicate may
   * still have been planned before admission, and that plan may fail; the answer is the same.
   * The envelope reads the session's or engine's current catalog version.)
   */
  #replay(request: Request, outcome: Outcome, slot: SessionSlot | null): void {
    if (
      outcome.kind === "failed" ||
      (outcome.kind === "statement" && outcome.status === "failed")
    ) {
      const code = outcome.kind === "failed" ? outcome.code : (outcome.code ?? "Error");
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(new RecordedFailureError(code)),
      });
      return;
    }
    const counts = outcome.counts;
    // Rows the caller asked for are not kept by the ledger: say so, never answer with none.
    // Use the recorded outcome's `returning` flag rather than re-planning the duplicate, since a
    // renamed column or dropped prepared statement may no longer plan.
    const wantedRows =
      (request.t === "statement" && request.result.wantRows && outcome.returning) ||
      (request.t === "write" && request.returning !== null && request.result.wantRows);
    if (wantedRows) {
      // Only a commit proves durability: a statement of an open transaction may still roll back.
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(
          outcome.kind === "committed"
            ? new CommittedWithoutResultError(counts)
            : new StatementWithoutResultError(counts),
        ),
      });
      return;
    }
    // A DML tag reports its affected rows, the sum of its counts; any other tag (COMMIT, DDL)
    // has no row count, as its first answer had none.
    let rows: number | null = null;
    if (countsAffectedRows(outcome.command)) {
      rows = 0;
      for (const value of Object.values(counts)) rows += value;
    }
    this.post({
      t: "done",
      seq: request.seq,
      columns: null,
      columnsCatalogVersion: -1,
      frames: [],
      summary: {
        // The tag the first execution reported, from the ledger: the duplicate may no longer plan.
        command: outcome.command,
        rowCount: rows,
        counts,
        lsn: outcome.kind === "committed" ? outcome.lsn : null,
        replayed: true,
        closedEarly: false,
        transaction: slot?.engine?.transaction ?? "idle",
        catalogVersion: slot?.engine?.catalogVersion ?? this.#server.engine.catalogVersion,
      },
    });
  }

  #context(request: Request, signal: AbortSignal, commits: boolean): RunContext {
    const result = "result" in request ? request.result : null;
    return {
      signal,
      request: commits
        ? { clientId: this.#clientBytes, sequence: request.seq, sentAtMs: request.sentAtMs }
        : null,
      windowBytes: result?.windowBytes ?? 2 * BATCH_TARGET_BYTES,
      frameRows: result?.frameRows ?? null,
      ...(result?.recycle === true ? { outputBuffers: this.#returnPool() } : {}),
      ...(request.t === "statement" && request.queryOnly === true ? { queryOnly: true } : {}),
      ...(result !== null && result.buffered !== true ? { pacedByCaller: true } : {}),
      // Read when the run's statement ends: `cancel { close: true }` (#cancel) sets it first.
      closedEarly: () => this.#running.get(request.seq)?.closeEarly === true,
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
    // Synchronous point-read fast path: avoids per-request AbortController, Running record,
    // #running Map churn, and timer checks when `runNow` completes inside this task.
    let continuedFromNow: Run | null = null;
    if (
      request.t === "statement" &&
      planned !== null &&
      planned.pointRead &&
      session !== null &&
      request.result.recycle !== true
    ) {
      const syncContext = this.#context(request, NEVER_ABORTED_SIGNAL, false);
      try {
        const now = session.runNow(planned, request.params, syncContext);
        if (now !== null && "frames" in now) {
          this.#answerSync(request, planned, now, session, before);
          server.synchronous++;
          return;
        }
        if (now !== null) continuedFromNow = now.continued;
      } catch (error) {
        this.#finishLedger(request, planned, before, session, null, true, error);
        this.post({
          t: "error",
          seq: request.seq,
          error: toWireError(forRequest(error, "none")),
        });
        if (isFatalWriteFailure(error)) this.#server.reportFatal(error);
        return;
      }
    }
    if (request.t === "prepare") {
      try {
        this.#prepare(request, session);
      } catch (error) {
        this.#finishLedger(request, planned, before, session, null, true, error);
        this.post({
          t: "error",
          seq: request.seq,
          error: toWireError(forRequest(error, "none")),
        });
        if (isFatalWriteFailure(error)) this.#server.reportFatal(error);
      }
      return;
    }
    if (request.t === "subscribe" || request.t === "keyChangesOpen") {
      try {
        engine.ledger.settle(this.clientId, request.seq);
        if (request.t === "subscribe") this.#subscribeLive(request);
        else this.#openKeyChanges(request);
      } catch (error) {
        this.#finishLedger(request, planned, before, session, null, true, error);
        this.post({
          t: "error",
          seq: request.seq,
          error: toWireError(forRequest(error, "none")),
        });
        if (isFatalWriteFailure(error)) this.#server.reportFatal(error);
      }
      return;
    }
    const abort = continuedFromNow !== null ? null : ownedController();
    const running: Running = {
      abort,
      session: slot?.id ?? null,
      live: request.live || this.#livenessHeld,
      closeEarly: false,
      cancelled: false,
      lost: null,
      run: null,
      ...(request.t === "statement" && request.result.buffered !== true ? { cursor: true } : {}),
    };
    this.#running.set(request.seq, running);
    const key = `${this.clientId}:${String(request.seq)}`;
    // Registered only once the request goes asynchronous: a synchronous answer completes before
    // any other message, so no duplicate can find it in flight.
    let settleFlight: (() => void) | null = null;
    const goAsync = () => {
      server.asynchronous++;
      server.inFlight.set(
        key,
        new Promise<void>((resolve) => {
          settleFlight = resolve;
        }),
      );
      this.#updateAlive();
    };
    const finish = () => {
      this.#running.delete(request.seq);
      if (settleFlight !== null) {
        server.inFlight.delete(key);
        settleFlight();
      }
      this.#updateAlive();
      this.#checkDrained();
    };

    // The commit identity goes to every run that may commit; the composition decides.
    let run: Run | SyncRun | null = continuedFromNow;
    const inSession = (): EngineSession => {
      if (session === null) throw new ProtocolError(`${request.t} needs a session`);
      return session;
    };
    try {
      if (run === null) {
        const signal = (abort ?? ownedController()).signal;
        const context = this.#context(request, signal, true);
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
            run = this.#beginRun(inSession(), request.readOnly, signal);
            break;
          case "commit":
            run = inSession().commit(context);
            break;
          case "rollback": {
            const target = inSession();
            const rolled =
              target.rollbackAsync !== undefined
                ? target.rollbackAsync()
                : (target.rollback(), Promise.resolve());
            run = {
              results: emptyStreamLike(),
              done: rolled.then(() => ({
                command: "ROLLBACK",
                rowCount: null,
                counts: null,
                lsn: null,
              })),
              reachedCommit: false,
              commits: false,
            };
            break;
          }
          case "write":
            run = inSession().write(
              {
                table: request.table,
                op: request.op,
                names: request.names,
                columns: request.columns,
                rowCount: request.rowCount,
                ...(request.keys === undefined ? {} : { keys: request.keys }),
                ignoreConflicts: request.ignoreConflicts,
                ...(request.conflictWhere === undefined
                  ? {}
                  : { conflictWhere: request.conflictWhere }),
                returning: request.returning,
              },
              context,
            );
            break;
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
                    (this.#state === "closed" || running.cancelled || signal.aborted)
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
                  this.post({
                    t: "error",
                    seq: request.seq,
                    error: toWireError(this.#mapError(error, running)),
                  });
                  if (isFatalWriteFailure(error)) this.#server.reportFatal(error);
                },
              )
              .finally(finish);
        }
      }
    } catch (error) {
      this.#finishLedger(request, planned, before, session, null, true, error);
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(this.#mapError(error, running)),
      });
      finish();
      if (isFatalWriteFailure(error)) this.#server.reportFatal(error);
      return;
    }
    goAsync();
    running.run = run;
    const cleaned = run.cleaned;
    if (cleaned !== undefined) {
      // Drain (owner close) also waits for the run's resources, not only its outcome.
      const fence = cleaned.catch(() => undefined);
      this.#cleaning.add(fence);
      void fence.then(() => {
        this.#cleaning.delete(fence);
        this.#checkDrained();
      });
    }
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
      (result, more) => {
        const size = liveResultBytes(result.columns, result.frames);
        if (initial) {
          initial = false;
          this.post(
            {
              t: "done",
              seq: request.seq,
              columns: result.columns,
              frames: result.frames,
              liveVersion: result.version,
              liveReset: result.reset,
              liveSize: size,
              keysThrough: result.keysThrough,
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
            },
            [...result.transfer],
          );
        } else
          this.post(
            {
              t: "live",
              seq: request.seq,
              version: result.version,
              ...(more ? { more } : {}),
              size,
              lsn: result.lsn,
              reset: result.reset,
              keysThrough: result.keysThrough,
              ...(result.rekeys.length === 0 ? {} : { rekeys: result.rekeys }),
              columns: result.columns,
              frames: result.frames,
            },
            [...result.transfer],
          );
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
      this,
      () => this.#keyStream?.stream ?? null,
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

  #openKeyChanges(request: Extract<Request, { t: "keyChangesOpen" }>): void {
    const runtime = this.#server.engine.live;
    if (runtime === undefined) throw new TypeError("Native live runtime is unavailable");
    this.#closeKeyChanges();
    const { seq } = request;
    const ended = () => {
      if (this.#keyStream?.seq === seq) this.#closeKeyChanges();
    };
    const stream = runtime.openKeyStream(
      {
        opened: (through) => {
          this.post({ t: "keyChangesOpened", seq, through });
        },
        send: ({ gap, runs, through }) => {
          this.post({ t: "keyChanges", seq, through, gap, runs });
        },
        failed: (error) => {
          ended();
          this.post({ t: "error", seq, error: toWireError(forRequest(error, "none")) });
        },
        dropped: () => {
          ended();
          this.post({ t: "liveEnded", seq, reason: "unacknowledged" });
        },
      },
      request.after ?? null,
    );
    // Its admission can retire this peer too, as that of a live query can.
    if (this.#state === "closed" || this.#server.steppingDown !== null) {
      stream.close();
      return;
    }
    this.#keyStream = { seq, stream };
    this.#watchIfNeeded();
    this.#updateAlive();
  }

  #closeKeyChanges(): void {
    const open = this.#keyStream;
    if (open === null) return;
    this.#keyStream = null;
    open.stream.close();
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
      // transaction (25P02); Minnow keeps it open (divergence failed-prepare-keeps-transaction).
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
    session: EngineSession | null,
  ): readonly WireColumnMeta[] | null {
    if (
      request.t === "statement" &&
      request.knownColumnsVersion === catalogVersion &&
      (request.prepared !== null ||
        (columns.length > 0 &&
          request.text !== null &&
          request.session === 0 &&
          (session === null || session.transaction === "idle")))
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
    const posted = new Fifo<PostedFrame>();
    for (const frame of frames) {
      payloads.push(frame.payload);
      posted.push({
        sequence: frame.payload.sequence,
        bytes: frame.byteLength,
        release: () => frame.release(),
      });
      for (const b of frame.transfer) transfer.push(b);
    }
    if (posted.size > 0)
      this.#streams.set(request.seq, {
        results: noStream,
        session: request.session,
        posted,
        finished: true,
        live: request.live || this.#livenessHeld,
        lastActivityMs: this.#server.now(),
      });
    const summary = this.#summary(run.outcome, session, false);
    const columns = this.#columnsFor(request, run.columns, planned.catalogVersion, session);
    const recycle = request.result.recycle === true;
    const message: OwnerMessage = {
      t: "done",
      seq: request.seq,
      columns,
      ...(planned.catalogVersion !== summary.catalogVersion
        ? { columnsCatalogVersion: planned.catalogVersion }
        : {}),
      frames: payloads,
      ...this.#frameReturns(request, frames),
      summary,
      ...this.#holdsSession(request.seq),
    };
    this.post(message, transfer, recycle, !recycle && columns === null && summary.counts === null);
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
    // Read columns and catalogVersion lazily from `run` first: a query or autocommit write that
    // re-lowered against a pinned snapshot or newer transaction catalog populates `run.columns`
    // and `run.catalogVersion` with the actual execution schema (e.g. `SELECT *` / `RETURNING *`).
    const activeColumns = () => run.columns ?? planned?.columns ?? [];
    const activeCatalogVersion = () => run.catalogVersion ?? planned?.catalogVersion ?? -1;
    let columnsSent = false;
    const stream: Stream = {
      results: run.results,
      session: running.session,
      posted: new Fifo(),
      finished: false,
      live: running.live,
      lastActivityMs: this.#server.now(),
    };
    this.#streams.set(request.seq, stream);
    // A streaming cursor's frames return only as its caller reads them: once its window is full,
    // what its execution holds waits for that caller, not for work running here
    // (`ResultStream.pacedByCaller`, `MemoryGovernor.waitForCaller`).
    if ("result" in request && request.result.buffered !== true) run.results.pacedByCaller?.();
    let pending: ResultFrame[] = [];
    let pendingBytes = 0;
    const buffered =
      "result" in request &&
      request.result.buffered === true &&
      request.result.frameRows === null &&
      request.result.recycle !== true;
    const halfWindow = "result" in request ? request.result.windowBytes >>> 1 : 0;
    const postedBytes = () => {
      let bytes = 0;
      for (const frame of stream.posted) bytes += frame.bytes;
      return bytes;
    };
    const flush = () => {
      if (pending.length === 0) return;
      if (this.#state === "closed" || this.#drainingForRestore || running.closeEarly) {
        // Nobody will release them: free them now.
        for (const frame of pending) frame.release();
        pending = [];
        pendingBytes = 0;
        return;
      }
      const transfer: ArrayBuffer[] = [];
      for (const frame of pending) for (const buffer of frame.transfer) transfer.push(buffer);
      const columns = columnsSent
        ? null
        : this.#columnsFor(request, activeColumns(), activeCatalogVersion(), session);
      columnsSent = true;
      const recycle = "result" in request && request.result.recycle === true;
      this.post(
        {
          t: "rows",
          seq: request.seq,
          columns,
          frames: pending.map((frame) => frame.payload),
          ...this.#frameReturns(request, pending),
          ...this.#holdsSession(request.seq),
        },
        transfer,
        recycle,
        !recycle && columns === null,
      );
      for (const frame of pending)
        stream.posted.push({
          sequence: frame.payload.sequence,
          bytes: frame.byteLength,
          release: () => frame.release(),
        });
      stream.lastActivityMs = this.#server.now();
      pending = [];
      pendingBytes = 0;
      this.#sweepIfNeeded();
      if (running.session !== null) this.#refuseQueuedBehindCursor(running.session);
    };
    try {
      for (;;) {
        let frame = run.results.poll();
        if (frame === undefined) {
          if (pending.length > 0 && (!buffered || postedBytes() + pendingBytes >= halfWindow)) {
            flush();
            frame = await run.results.next();
          } else if (pending.length > 0) {
            // A buffered query (`query()` / `execute()`) resolves only on `done`, so allow a
            // fast producer to finish within this turn and coalesce into one terminal `done`
            // message. If `next()` does not settle before the next macrotask, flush held frames
            // inside `try` so the client releases credit and a producer waiting for window or
            // governor room (e.g. a wide row larger than `windowBytes`) can never deadlock.
            const nextFrame = run.results.next();
            nextFrame.catch(() => undefined);
            const flushNow = Symbol();
            let timer: ReturnType<typeof setTimeout> | undefined;
            const timeout = new Promise<typeof flushNow>((resolve) => {
              timer = setTimeout(() => {
                resolve(flushNow);
              }, 0);
            });
            let raced: ResultFrame | null | typeof flushNow;
            try {
              raced = await Promise.race([nextFrame, timeout]);
            } finally {
              clearTimeout(timer);
            }
            if (raced === flushNow) {
              try {
                flush();
              } catch (error) {
                void nextFrame.then(
                  (f) => f?.release(),
                  () => undefined,
                );
                throw error;
              }
              frame = await nextFrame;
            } else {
              frame = raced;
            }
          } else {
            frame = await run.results.next();
          }
          // The frame path: other clients' connections may be owed an `alive` by now.
          this.#server.aliveIfOverdue();
        }
        if (frame === null) break;
        if (this.#state === "closed" || this.#drainingForRestore || running.closeEarly) {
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
          pendingBytes += frame.byteLength;
          await wait;
          continue;
        }
        pending.push(frame);
        pendingBytes += frame.byteLength;
      }
      const outcome = await run.done;
      if (running.closeEarly) {
        for (const frame of pending) frame.release();
        pending = [];
        for (const frame of stream.posted.takeAll()) frame.release();
        this.#streams.delete(request.seq);
        stream.finished = true;
        this.#finishLedger(request, planned, before, session, outcome, false, null, run);
        this.#terminalDone(
          request,
          activeCatalogVersion(),
          [],
          columnsSent,
          activeColumns(),
          outcome,
          session,
          true,
          stream,
        );
        return;
      }
      if (this.#drainingForRestore && !(run.reachedCommit && activeColumns().length === 0))
        throw running.lost ?? new SessionLostError("result", request.seq);
      stream.finished = true;
      this.#finishLedger(request, planned, before, session, outcome, false, null, run);
      this.#terminalDone(
        request,
        activeCatalogVersion(),
        pending,
        columnsSent,
        activeColumns(),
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
        // A cursor closed early: a normal end. The client discarded unread frames, so release all
        // posted frames immediately and remove the stream entry.
        for (const frame of stream.posted.takeAll()) frame.release();
        this.#streams.delete(request.seq);
        run.results.cancel();
        // The session's next request starts once this one ends: only after its run has ended
        // too. Inside a transaction its statement must have ended (write/transaction.ts
        // `statement`: one at a time), or the next one fails with "The previous statement has
        // not ended".
        await run.done.catch(() => undefined);
        this.#finishLedger(request, planned, before, session, null, false, null, run);
        const outcome: RunOutcome = {
          command: planned?.lowered.command ?? "",
          rowCount: null,
          counts: null,
          lsn: null,
        };
        this.#terminalDone(
          request,
          activeCatalogVersion(),
          [],
          columnsSent,
          activeColumns(),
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
      // Nobody takes the rest of this result (a failed durability wait after a write-path
      // failure, a failed post): cancel it now, so its frames go back, a producer waiting for
      // window credit ends (a query's `done` waits for its last frame to be offered), and the
      // run's delivery ends, and with it `cleaned`, which the drain waits for. The cancel this
      // causes is not the run's own error: the stream's is reported then.
      run.results.cancel(error);
      await run.done.catch((runError: unknown) => {
        if (!(runError instanceof QueryCancelledError && runError.cause === error))
          failure = runError;
      });
      // An error inside a transaction aborts it, also when its run had finished before its
      // result failed (its `done` resolved, so `#abortOnFailure` never saw an error).
      if (before !== "idle") session?.fail();
      this.#finishLedger(
        request,
        planned,
        before,
        session,
        null,
        true,
        failure,
        run,
        this.#state === "closed" && running.lost !== null,
      );
      this.post({
        t: "error",
        seq: request.seq,
        error: toWireError(this.#mapError(failure, running)),
      });
      if (running.cancelled) {
        for (const frame of stream.posted.takeAll()) frame.release();
      }
      if (stream.posted.size === 0) {
        this.#streams.delete(request.seq);
        this.#sweepIfNeeded();
        this.#watchIfNeeded();
      }
      if (isFatalWriteFailure(failure)) this.#server.reportFatal(failure);
    }
  }

  #terminalDone(
    request: Request,
    columnsCatalog: number,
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
    for (const frame of frames)
      stream.posted.push({
        sequence: frame.payload.sequence,
        bytes: frame.byteLength,
        release: () => frame.release(),
      });
    if (stream.posted.size === 0) this.#streams.delete(request.seq);
    // A finished stream with frames outstanding stays watched (live) or swept (not live).
    this.#sweepIfNeeded();
    this.#watchIfNeeded();
    const summary = this.#summary(outcome, session, closedEarly);
    const columns = columnsSent
      ? null
      : this.#columnsFor(request, columnsMeta, columnsCatalog, session);
    const recycle = "result" in request && request.result.recycle === true;
    this.post(
      {
        t: "done",
        seq: request.seq,
        columns,
        ...(columnsCatalog !== summary.catalogVersion
          ? { columnsCatalogVersion: columnsCatalog }
          : {}),
        frames: frames.map((frame) => frame.payload),
        ...this.#frameReturns(request, frames),
        summary,
        ...this.#holdsSession(request.seq),
      },
      transfer,
      recycle,
      !recycle && columns === null && summary.counts === null,
    );
  }

  #mapError(error: unknown, running: Running): unknown {
    if (storageUnresponsive(error) !== null)
      return forRequest(error, running.run?.reachedCommit === true ? "unknown" : "none");
    if (running.lost !== null) return running.lost;
    if (
      running.cancelled &&
      (error instanceof QueryCancelledError || running.abort?.signal.aborted === true)
    )
      return new CancelledError();
    return error;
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
    lost = false,
  ): void {
    const ledger = this.#server.engine.ledger;
    const after = session?.transaction ?? "idle";
    const opened =
      before === "idle" &&
      after !== "idle" &&
      (request.t === "begin" || planned?.control === "begin");
    const action = ledgerAction({
      kind: request.t,
      plan:
        planned?.lowered.kind === "utility" && planned.lowered.show !== null
          ? "show"
          : (planned?.kind ?? null),
      control: planned?.control ?? null,
      before,
      opened,
      reachedCommit: run?.reachedCommit ?? false,
      commits: run?.commits ?? false,
      failed,
      lost,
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
          recordedAtMs: now,
        });
        return;
      case "statement":
        ledger.record(this.clientId, request.seq, {
          kind: "statement",
          status: failed ? "failed" : "ok",
          counts: outcome?.counts ?? {},
          returning:
            (planned?.kind === "modify" && (run?.columns?.length ?? planned.columns.length) > 0) ||
            (request.t === "write" && (run?.columns?.length ?? 0) > 0),
          command: outcome?.command ?? planned?.lowered.command ?? request.t.toUpperCase(),
          ...(failed ? { code: errorCode(error) } : {}),
          recordedAtMs: now,
        });
        return;
      case "settle":
        ledger.settle(this.clientId, request.seq);
        return;
    }
  }

  // ---- signals ----

  #cancel(target: number, close: boolean): void {
    if (this.#keyStream?.seq === target) {
      this.#closeKeyChanges();
      this.post({ t: "liveEnded", seq: target, reason: "unknown" });
      return;
    }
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
      // A close never turns an earlier abort into a clean close: the abort's error stands.
      if (!queued.cancelled) queued.close = close;
      queued.cancelled = true;
      return;
    }
    this.#releaseInspection(target);
    const running = this.#running.get(target);
    if (running === undefined) {
      // Finished: closing it frees the frames the client will never take.
      const stream = this.#streams.get(target);
      if (stream?.finished === true) {
        for (const frame of stream.posted.takeAll()) frame.release();
        this.#streams.delete(target);
        this.#sweepIfNeeded();
        this.#watchIfNeeded();
        return;
      }
      if (!close && Number.isSafeInteger(target) && target >= 1) {
        const cap = Math.max(MAX_OUTSTANDING_REQUESTS * 2, 256);
        if (this.#voidedSeqs.size >= cap && !this.#voidedSeqs.has(target)) {
          const oldest = this.#voidedSeqs.values().next();
          if (oldest.done !== true) this.#voidedSeqs.delete(oldest.value);
        }
        this.#voidedSeqs.add(target);
      }
      return;
    }
    // Past the commit boundary the target's own reply answers the cancel.
    if (running.run?.reachedCommit === true) return;
    // An abort already sent stands: a later close never turns it into a clean close, though it
    // still frees any frames the caller is discarding so `stream.posted` is not leaked.
    if (close && running.cancelled) {
      const stream = this.#streams.get(target);
      if (stream !== undefined) {
        for (const frame of stream.posted.takeAll()) frame.release();
        if (stream.finished) this.#streams.delete(target);
      }
      this.#sweepIfNeeded();
      this.#watchIfNeeded();
      return;
    }
    running.cancelled = true;
    if (close) {
      running.closeEarly = true;
      const stream = this.#streams.get(target);
      if (stream !== undefined) {
        for (const frame of stream.posted.takeAll()) frame.release();
        stream.results.cancel(new CancelledError());
      }
      this.#sweepIfNeeded();
      this.#watchIfNeeded();
      return;
    }
    this.#abortRunning(running, new CancelledError());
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
    for (
      let frame = stream.posted.peek();
      frame !== undefined && frame.sequence <= through;
      frame = stream.posted.peek()
    ) {
      stream.posted.take();
      frame.release();
    }
    if (stream.session !== null) this.#sessions.get(stream.session)?.timer.touch();
    if (stream.finished && stream.posted.size === 0) {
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

  /** Commits are told to this client as they happen. */
  get #watches(): boolean {
    return this.#live.size > 0 || this.#keyStream !== null;
  }

  /** Whether this client's liveness matters now: live requests, live frames, open transactions. */
  #livenessNeeded(): boolean {
    if (this.#livenessHeld && this.#watches) return true;
    if (this.#livenessHeld && this.#snapshots?.active === true) return true;
    if (this.#inspectionReplies.size !== 0)
      for (const reply of this.#inspectionReplies.values()) if (reply.live) return true;
    for (const running of this.#running.values()) if (running.live) return true;
    // Frames posted to a live client hold the executor's charge: keep watching until released.
    for (const stream of this.#streams.values())
      if (stream.live && stream.posted.size > 0) return true;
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
      (this.#running.size > 0 || this.#watches) &&
      this.#aliveTimer === null &&
      this.#state === "open"
    ) {
      this.#aliveTimer = setInterval(() => {
        this.post({ t: "alive" });
      }, interval);
    } else if (this.#running.size === 0 && !this.#watches && this.#aliveTimer !== null) {
      clearInterval(this.#aliveTimer);
      this.#aliveTimer = null;
    }
  }

  #hasNonLiveResources(): boolean {
    if (this.#snapshots?.active === true && !this.#livenessHeld) return true;
    if (this.#streams.size > 0) {
      for (const stream of this.#streams.values()) {
        if (!stream.live && stream.posted.size > 0) return true;
      }
    }
    if (this.#inspectionReplies.size > 0) {
      for (const reply of this.#inspectionReplies.values()) {
        if (!reply.live) return true;
      }
    }
    return false;
  }

  #sweepIfNeeded(): void {
    if (this.#sweepTimer !== null) return;
    if (!this.#hasNonLiveResources()) return;
    const limit = this.#server.options.abandonedStreamMs ?? ABANDONED_STREAM_MS;
    this.#sweepTimer = setInterval(
      () => {
        this.#sweep(limit);
      },
      Math.max(1, limit / 2),
    );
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
      if (stream.live || stream.posted.size === 0 || now - stream.lastActivityMs < limit) continue;
      for (const frame of stream.posted.takeAll()) frame.release();
      const running = this.#running.get(seq);
      // "Nothing took effect" only for a run stopped here before its commit point; a statement
      // that finished or committed may have changed data (an autocommit write's RETURNING).
      const before = running !== undefined && running.run?.reachedCommit !== true;
      const lost = new SessionLostError("result", seq, before ? "none" : "unknown");
      stream.results.cancel(lost);
      if (before) {
        running.lost = lost;
        this.#abortRunning(running, running.lost);
      }
      if (stream.finished) this.#streams.delete(seq);
    }
    if (!this.#hasNonLiveResources() && this.#sweepTimer !== null) {
      clearInterval(this.#sweepTimer);
      this.#sweepTimer = null;
    }
  }

  // ---- handing over ----

  /** Starts nothing new from now on (`OwnerServer.handOver`). */
  hold(): void {
    this.#leaving = true;
  }

  /** Whether a handover that began at `since` still waits for something of this connection. */
  occupied(since: number): boolean {
    const elapsed = performance.now() - since;
    const running = elapsed < handoverTiming.runningMs;
    const callerMayAsk = (idleMs: number) =>
      running && Math.min(elapsed, idleMs) < handoverTiming.idleMs;
    for (const [seq, request] of this.#running) {
      if (request.run?.reachedCommit === true) return true;
      const stream = request.cursor === true ? this.#streams.get(seq) : undefined;
      const unread = stream !== undefined && stream.posted.size > 0;
      if (unread ? callerMayAsk(this.#server.now() - stream.lastActivityMs) : running) return true;
    }
    for (const slot of this.#sessions.values())
      if (
        (slot.engine?.transaction ?? "idle") !== "idle" &&
        callerMayAsk(performance.now() - slot.askedAt)
      )
        return true;
    return running && this.#snapshots?.active === true;
  }

  // ---- ending ----

  end(
    reason: "bye" | "reconnected" | "livenessLost" | "stepDown" | "refused",
    keepPort = false,
  ): void {
    if (this.#state === "closed") return;
    const silent = this.#server.silentStorage;
    if (silent !== null && keepPort) this.#answerAll(silent);
    else if (this.#server.successor !== null) this.#answerCutTransactions();
    this.#state = "closed";
    for (const handle of this.#live.values()) handle.close();
    this.#live.clear();
    this.#closeKeyChanges();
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
      this.#abortRunning(running, running.lost);
    }
    for (const [seq, stream] of this.#streams) {
      for (const frame of stream.posted.takeAll()) frame.release();
      const running = this.#running.get(seq);
      if (running?.run?.reachedCommit !== true)
        stream.results.cancel(
          new SessionLostError("result", seq, running === undefined ? "unknown" : "none"),
        );
    }
    this.#streams.clear();
    this.#voidedSeqs.clear();
    this.#prepared.close();
    // The ledger ends every session's generation now, busy or not: a retry arriving before a busy
    // session's task finishes must already find it ended (format/ledger.ts `endSession`; a late
    // completion is ignored). Only the engine session waits for its task.
    for (const slot of this.#sessions.values()) {
      this.#endGeneration(slot);
      if (!slot.busy && slot.bypassing.size === 0) this.#closeSession(slot);
    }
    clearTimeout(this.#greeting);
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

  /** Answers what still runs or waits its turn, as `end` leaves it: past the commit point or not. */
  #answerAll(silent: StorageUnresponsiveError): void {
    const answer = (seq: number, effect: "none" | "unknown") => {
      this.post({ t: "error", seq, error: toWireError(forRequest(silent, effect)) });
    };
    for (const [seq, running] of this.#running)
      answer(seq, running.run?.reachedCommit === true ? "unknown" : "none");
    for (const [seq, queued] of this.#queued)
      if (!queued.refused && !this.#running.has(seq))
        answer(seq, queued.retry || queued.repeats ? "unknown" : "none");
  }

  /**
   * A handover cuts transactions short (`occupied`): their statements that run or wait are answered
   * here, where it is known that none commits. The next owner could only say that it does not know.
   */
  #answerCutTransactions(): void {
    const answer = (seq: number, session: number | null) => {
      const engine = session === null ? null : this.#sessions.get(session)?.engine;
      if ((engine?.transaction ?? "idle") === "idle") return;
      const error = toWireError(new SessionLostError("transaction", seq, "none"));
      this.post({ t: "error", seq, error });
    };
    for (const [seq, running] of this.#running)
      if (running.run?.reachedCommit !== true) answer(seq, running.session);
    for (const [seq, queued] of this.#queued)
      if (!queued.refused && !queued.retry && !queued.repeats && !this.#running.has(seq))
        answer(seq, queued.session);
  }

  /** A closed connection has drained only after its tasks AND their session cleanup finished. */
  drained(): Promise<void> {
    this.#drainWait ??= new Promise((resolve) => {
      this.#onDrained = resolve;
    });
    this.#checkDrained();
    return this.#drainWait;
  }

  /** Welcomed, and not ended. */
  get isOpen(): boolean {
    return this.#state === "open";
  }

  get isDrained(): boolean {
    return (
      this.#state === "closed" &&
      this.#running.size === 0 &&
      this.#cleaning.size === 0 &&
      this.#sessions.size === 0 &&
      this.#snapshotClosing === undefined
    );
  }

  #checkDrained(): void {
    if (!this.isDrained) return;
    this.#onDrained?.();
    this.#onDrained = null;
  }

  stepDown(reason: StepDown["reason"]): void {
    this.post(this.#stepDownMessage(reason));
    this.end("stepDown");
  }

  #stepDownMessage(reason: StepDown["reason"]): StepDown {
    const { successor } = this.#server;
    return {
      t: "stepDown",
      reason,
      through: this.#through,
      ...(reason === "superseded" && successor !== null ? { successor } : {}),
    };
  }

  /** The port was retained through release: report uncertainty before asking the client to leave. */
  finishStepDown(reason: StepDown["reason"], error?: unknown): void {
    const lost = quotaRefusal(error);
    if (lost !== null)
      this.#port.postMessage(
        {
          t: "diagnostic",
          kind: "maintenance",
          context: COMMITS_LOST_CONTEXT,
          error: toWireError(lost),
        } satisfies OwnerMessage,
        [],
      );
    else if (error !== undefined) {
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
    this.#port.postMessage(this.#stepDownMessage(reason), []);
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
