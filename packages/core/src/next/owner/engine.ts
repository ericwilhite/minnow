import type { MaybePromise } from "../access/key-index.js";
import type { KeyChangeView } from "../live/key-stream.js";
import type { LiveRuntime } from "../live/runtime.js";
import type { OwnerSnapshotOperations } from "./snapshot-connection.js";
/**
 * The owner worker's inside: the boundary between the protocol server and the
 * engine composed from the other tracks. The server owns connections, request admission and
 * outcomes, liveness, cancellation, frame delivery, session state and the idle-transaction
 * timeout; the engine owns planning, execution, writes and storage.
 *
 * The composition root (owner/compose.ts) implements `OwnerEngine` from:
 * - the front end + `Lowerer` (lower/lowerer.ts), with a plan cache keyed by (text, catalog
 *   version);
 * - the executor (exec/executor.ts): `Executor.prepare(plan)` → `PreparedPlan.bind/execute`
 *   → `Execution`, whose `results` (exec/result.ts `ResultStream`) the server pulls as is;
 * - the write path (access/write-path.ts): `WritePath.pin`, `begin` → `WriteTransaction`,
 *   `statement`, `commit(request)` → `CommitReceipt`, `durable(lsn)`, and its `RequestLedger`;
 * - the store behind `acquireFenced`.
 *
 * ## Startup
 * acquire the fence → open the store session → open the extent space (it walks the current and
 * previous roots from the store's root slots) → open the write path (`openWritePath`: the single
 * log scan, truncation and replay, including staged rows) → sweep the spill store → ready. Only
 * then does the owner register with the broker and answer `hello`.
 *
 * ## Threading and ordering
 * - Everything runs on the owner worker's one thread. Planning is synchronous; an execution runs
 *   synchronously until it meets a real Promise and yields at least every `YIELD_INTERVAL_MS` of
 *   work (0.5 ms).
 * - Requests of one session run one at a time, in arrival order. Sessions run concurrently;
 *   writers are serialized by the write path's single writer slot: a read-write transaction takes it
 *   at `begin` and holds it to COMMIT/ROLLBACK, an autocommit write for its statement.
 *
 * ## Completions
 * The executor's three completions belong to the `Execution` (exec/executor.ts):
 * 1. `executed`: the statement ran (a query's last frame offered; DML's `statement.end()`);
 * 2. committed: the owner's acknowledgement of an autocommit commit, signalled to the executor by
 *    `acknowledgeCommit()` (`returning: "atCommit"`) so the RETURNING spool may flow. Inside an
 *    explicit transaction RETURNING flows at `executed` (`"atExecuted"`);
 * 3. `delivered`: every frame released, the result grant closed.
 * `Run.done` is **owner-facing**, not a fourth completion: it settles when the server may send the
 * request's terminal `done`: for a query, at `executed`; for an autocommit write, once committed
 * (`commit()` called, then `receipt.durable` under strict, nothing more under relaxed, then
 * `acknowledgeCommit()`); for a statement inside a transaction, at `executed`. The server sends
 * `done` once `Run.done` has settled and the stream has ended (the last frames ride in it).
 * `delivered` only closes the grant; nothing waits on it.
 *
 * ## Results
 * - The server drains `results.poll()` until it returns `undefined`, posts the frames it got in
 *   one message (`postMessage(payload, transfer)` per exec/result.ts), and awaits `next()` only
 *   then. Under strict durability it first awaits `writePath.durable(frame.requiresLsn)` when that
 *   returns a promise (null, no await, in the common case).
 * - It calls a posted frame's `release()` when the client's `release` signal covers it, and every
 *   outstanding frame's when the connection ends (then `results.cancel()`).
 *
 * ## Outcomes (outcomes.ts)
 * The server admits every request through the ledger first and, once answered, applies
 * `ledgerAction`: the write path records commits; the server records failures and session-scoped
 * `statement` outcomes, and settles the rest.
 *
 * ## Cancellation
 * `RunContext.signal` aborts when the client cancels, the connection ends, the idle timeout rolls
 * the session back, or the owner steps down. Before the write path's `commit()` call the run
 * aborts (the executor cancels; the transaction rolls back). From that call on the signal is
 * ignored and the run completes.
 */
import type { CatalogView } from "../access/catalog.js";
import type { CommittedChange } from "../access/changes.js";
import type { CommitRequest, Durability } from "../access/write-path.js";
import type { StatementHoldings } from "../memory/governor.js";
import type { ResultRoom, SequenceSession } from "../exec/executor.js";
import type { ResultFrame, ResultStream } from "../exec/result.js";
import type { ReturnPool } from "../exec/return-pool.js";
import type { PhysicalType } from "../types.js";
import type { ParameterizedPlan, ParameterizedText } from "../lower/parameterize.js";
import type { LedgerSession, OwnerLedger } from "./outcomes.js";
import type { LoweredStatement } from "./planner.js";
import type {
  BatchWrite,
  StatementSummary,
  TransactionState,
  WireColumnMeta,
  WireValue,
  ResolvedKeys,
} from "./protocol.js";
import type { OwnedAdminReply } from "./admin-reply.js";

/** A statement planned for the current catalog version. Cached; shared across connections. */
export interface PlannedStatement {
  readonly text: string;
  readonly kind: "query" | "modify" | "ddl" | "transactionControl" | "utility";
  readonly columns: readonly WireColumnMeta[];
  readonly parameters: readonly PhysicalType[];
  readonly controlsTransaction: boolean;
  /** For transaction control: what it does (outcomes.ts `AnsweredRequest.control`). */
  readonly control: "begin" | "commit" | "rollback" | "other" | null;
  readonly catalogVersion: number;
  /** The planner's output (planner.ts), for the composition that runs it. */
  readonly lowered: LoweredStatement;
  /** A point read the owner tries on the synchronous path first. */
  readonly pointRead: boolean;
  /** This text's literal values for the cached family template; never shared between texts. */
  readonly parameterization?: {
    readonly template: ParameterizedPlan;
    readonly text: ParameterizedText;
  };
}

export interface RunContext {
  /** Only explicit relinquishing exports; ordinary credits never relinquish client views. */
  readonly outputBuffers?: ReturnPool;
  readonly signal: AbortSignal;
  /**
   * The request identity for the commit frame, or null if this run commits nothing itself. The
   * composition adds the affected-row counts it learns at execution, whether the statement
   * returned rows and its command tag, and passes the whole `CommitRequest` to `commit()`.
   */
  readonly request: Omit<CommitRequest, "counts" | "returning" | "command"> | null;
  /** Unreleased frame bytes allowed: the executor's `resultWindowBytes`. */
  readonly windowBytes: number;
  /** Upper bound on rows per frame, or null. */
  readonly frameRows: number | null;
  /**
   * The client asked for a read (`queryOnly`: `query()` and `cursor()`). Sequence mutations
   * (`nextval()`, `setval()`) refuse with 25006, so the statement writes nothing, and a client
   * that loses its reply may report its effect as none when the read was proven to run outside
   * any transaction (client.ts `changesNothing`).
   */
  readonly queryOnly?: boolean;
  /** Room for the rows that the caller keeps until the run has ended (exec/executor.ts). */
  readonly resultRoom?: ResultRoom;
  /** A streaming cursor: its rows wait for its caller, who may take them at any pace. */
  readonly pacedByCaller?: boolean;
  /**
   * Whether the client closed this run's cursor early (`cancel { close: true }`: a `break` out of
   * `for await`, or `cursor.close()`), read when the run's statement ends. As PostgreSQL's
   * `CLOSE`, that ends a query normally: the cancellation it causes does not abort the
   * transaction the query runs in. A cancel without `close` (an `AbortSignal`) still does.
   */
  readonly closedEarly?: () => boolean;
  /**
   * Optional live-query gate sink: receives the skip gate bound to the executed plan and
   * parameters of this run (including key-forwarding rewrites), or null when the query always runs.
   */
  readonly onLiveGate?: (gate: LiveQueryGate | null) => void;
}

/** Opaque skip gate derived from a live query's last executed plan and bound parameters. */
export interface LiveQueryGate {
  readonly columnsByTable: ReadonlyMap<number, readonly number[]>;
  readonly bytes: number;
  readonly shape: string;
}

/** Per-dispatch skip-gate evaluator backed by short-lived scratch buffers; call `close()` in finally. */
export interface LiveGateEvaluator {
  canSkip(gate: LiveQueryGate, event: CommittedChange): boolean;
  close(): void;
}

/** What a run reports; the server adds `replayed`, `closedEarly` and the session state. */
export type RunOutcome = Pick<StatementSummary, "command" | "rowCount" | "counts" | "lsn">;

export interface Run {
  /** The executor's stream, pulled by the server. Empty for statements without rows. */
  readonly results: ResultStream;
  /** Output column metadata when the request was not pre-planned or was re-lowered for a newer catalog. */
  readonly columns?: readonly WireColumnMeta[] | undefined;
  /** Catalog version the run was actually lowered against when it differs from the initial plan. */
  readonly catalogVersion?: number | undefined;
  /** Owner-facing: the terminal `done` may be sent (see "Completions"). */
  readonly done: Promise<RunOutcome>;
  /** After all frames return, fences result-grant/borrowed-IO cleanup. Live teardown awaits
   * this separately from the ledger's producer/outcome boundary. Absent on control/test runs. */
  readonly cleaned?: Promise<void> | undefined;
  /** Whether the composition has called the write path's `commit()` for this run (read it after `done` settles). */
  readonly reachedCommit: boolean;
  /**
   * The run commits if it succeeds (an autocommit write or DDL, or COMMIT of a read-write
   * transaction): its outcome is the write path's to record (outcomes.ts `commits`).
   */
  readonly commits: boolean;
}

/** The synchronous fast path's whole answer. */
export interface SyncRun {
  /** Every frame of the result (a point read has one or none). */
  readonly frames: readonly ResultFrame[];
  readonly columns: readonly WireColumnMeta[];
  readonly outcome: RunOutcome;
}

/** One session: its transaction, its pins, its sequence state. One per connection session id. */
export interface EngineSession {
  /** LSN of the pinned live/read-only snapshot, if one is open. */
  readonly snapshotLsn?: number | undefined;
  /** The ledger key of this session's `statement` outcomes (outcomes.ts). */
  readonly ledgerSession: LedgerSession;
  readonly transaction: TransactionState;
  readonly readOnly: boolean;
  /**
   * `currval`/`lastval` state, passed to every execution of the session as the executor's
   * `sequenceSession`. Survives rollback, as in PostgreSQL.
   */
  readonly sequences: SequenceSession;
  /**
   * The catalog version statements of this session see: the open transaction's (with its own
   * DDL), a read-only transaction's pinned one, or the committed one.
   */
  readonly catalogVersion: number;
  /** Read-only owner inspection. Never retain this catalog across admission/await. */
  inspectionCatalog?(): CatalogView;
  /**
   * What this session keeps while one of its requests waits (GOVERNOR-WAIT-POLICY point 5; the
   * session tier): the writer's holdings while its transaction holds the turn, a read-only
   * transaction's pin, by identity (`StatementHoldings`: two sessions keeping one hold count it
   * once). Null when it keeps nothing.
   */
  waitHoldings?(): StatementHoldings | null;
  /**
   * Plans `text` against that catalog. Plans of committed catalogs are shared across sessions;
   * plans against a transaction's uncommitted schema stay private to the session and are dropped
   * when the transaction ends or rolls back to a savepoint.
   */
  plan(text: string): PlannedStatement;
  /**
   * An admitted statement failed to plan (`text`'s lowering threw): it takes the open
   * transaction's snapshot as PostgreSQL's would once the text raw-parsed, by its first words
   * (lower/snapshot-rule.ts). Call before `fail`. Planning alone never takes it.
   */
  statementFailed(text: string): void;
  /**
   * A prepare request planned `text` (`planned`, or null when planning failed): it takes the open
   * transaction's snapshot where PostgreSQL's extended-protocol Parse does, for what it analyses.
   */
  prepared(text: string, planned: PlannedStatement | null): void;
  /**
   * Runs `statement` to completion synchronously when the executor finishes inside `execute`
   * (`state === "executed"` on return, frames ready in `poll()`), or returns null without
   * side effects when it cannot know that up front (not a point-read plan, a writer-slot wait).
   * A run that turns out to need an await continues as a `Run` (`continued`). No promise,
   * microtask or timer on the hit path.
   */
  runNow(
    statement: PlannedStatement,
    params: readonly WireValue[],
    context: RunContext,
  ): SyncRun | { readonly continued: Run } | null;
  /** The current keys of `keys` of `table`, as this session sees them; absent on test doubles. */
  resolveKeys?(
    table: string,
    keys: readonly WireValue[],
    context: RunContext,
  ): Promise<OwnedAdminReply<ResolvedKeys>>;
  /** The last key change its transaction's snapshot shows (access/key-changes.ts). */
  lastKeyChange?(): MaybePromise<number>;
  /** Runs `statement` (re-planned by the engine if the catalog moved). */
  run(statement: PlannedStatement, params: readonly WireValue[], context: RunContext): Run;
  /** A batch write (protocol.ts `WriteRequest`); RETURNING follows the completions above. */
  write(input: BatchWrite, context: RunContext): Run;
  /**
   * Read-write: waits for the write path's writer slot (FIFO). Read-only: opens the transaction
   * synchronously, without a snapshot: its first statement that needs one takes it
   * (`pinSnapshot` takes it now).
   */
  begin(readOnly: boolean, signal: AbortSignal): Promise<void>;
  /**
   * Takes the open transaction's snapshot now, synchronously, as its first statement would: a
   * live query pins it before it plans, so that its plan matches its snapshot's catalog
   * (live/runtime.ts `#plan`).
   */
  pinSnapshot(): void;
  /** Commits the open transaction; resolves when acknowledged per durability mode. */
  commit(context: RunContext): Run;
  /** Rolls back the open transaction (releasing the writer slot or the pin). Idempotent. */
  rollback(): void;
  /** Cooperative sliced rollback so undoing large transactions yields to other tasks. */
  rollbackAsync?(): Promise<void>;
  /**
   * The idle timeout fired: roll back and enter `timedOut` (protocol.ts "Idle transactions") until
   * the client sends ROLLBACK or COMMIT.
   */
  expire(): void;
  /**
   * A statement failed before reaching the engine (planning or binding): an open transaction
   * becomes `failed`, as PostgreSQL aborts it on any error.
   */
  fail(): void;
  /** Rolls back anything open and drops every pin. Idempotent. */
  close(): void;
}

export interface PreparedCache {
  get(id: string): { readonly text: string; readonly planned: PlannedStatement } | undefined;
  set(id: string, value: { readonly text: string; readonly planned: PlannedStatement }): boolean;
  delete(id: string): void;
  close(): void;
}
export interface OwnerEngine {
  /** Bounded, evictable, governor-charged owner handle cache. Fallback SQL permits re-planning. */
  createPreparedCache(): PreparedCache;

  /** Native live runtime; absent only on older test engines. */
  readonly live?: LiveRuntime;
  /** Exclusive replacement barrier: drain live execution and detach the old publication feed. */
  retireLive?(): Promise<void>;
  readonly snapshots?: OwnerSnapshotOperations | undefined;
  /** Recorded key changes at the newest commit; absent on test doubles. */
  keyChanges?(): KeyChangeView;
  /** Durable database incarnation; owner changes alone do not change it. */
  readonly databaseId: bigint;
  /** A connection-owned, governor-charged cache, closed when that connection ends. */
  createReturnPool(capBytes: number): ReturnPool;
  readonly durability: Durability;
  readonly catalogVersion: number;
  /** The write path's ledger (`WritePath.ledger`), as the owner uses it. */
  readonly ledger: OwnerLedger;
  /** Parses, rewrites and lowers `text`, or returns the cached plan. Throws SQL errors. */
  plan(text: string): PlannedStatement;
  /**
   * The write path's delivery rule (access/write-path.ts "Delivery"): null when everything up to
   * `lsn` is durable (or the mode is relaxed), else a promise for it. The server checks it per
   * frame before posting.
   */
  durable(lsn: number): Promise<void> | null;
  /** A new session; its ledger key comes from the connection's generation. */
  openSession(clientId: string, generation: number, sessionId?: string): EngineSession;
  /** Tables a statement's result depends on: subscriptions re-run after commits touching them. */
  readSet(statement: PlannedStatement): readonly number[];
  /** The rows of a table now, about: from its published statistics, without reading it. */
  tableRows?(tableId: number): number;
  /** Per-dispatch evaluator for live-query skip gates; optional for test/mock engines. */
  createGateEvaluator?(
    maxRows: number,
    charge: { allocate(bytes: number): boolean; free(bytes: number): void },
  ): LiveGateEvaluator;
  /** Calls `listener` after native publication. An empty list means globally dirty (catalog/unknown/reset). */
  onCommit(listener: (tables: readonly number[]) => void): () => void;
  /** Admin calls (protocol.ts `AdminOp`), each with its structured-clone value. */
  admin(
    op: string,
    args: readonly WireValue[],
    context: RunContext,
    session?: EngineSession,
  ): Promise<unknown>;
  /**
   * Starts a log flush now if relaxed commits are pending; resolves when they are durable, at
   * once if none are (called when the host reports `hidden`).
   */
  flushPending(): Promise<void>;
  /** Flushes, then closes the write path and the store (graceful step-down). */
  close(): Promise<void>;
}

/**
 * The idle-transaction timer of one session. The server calls `start()` when a request on the
 * session starts, `end()` when it ends, `touch()` when one of the session's streams is released,
 * and `setOpen` as its transaction opens and ends. It fires `onExpire` (which calls
 * `EngineSession.expire()` and sends `sessionAborted`) after `timeoutMs` with a transaction open
 * and no request running. A session without an open transaction arms no timer, so autocommit
 * requests pay nothing.
 */
export class IdleTransactionTimer {
  readonly #timeoutMs: number;
  readonly #onExpire: () => void;
  #timer: ReturnType<typeof setTimeout> | null = null;
  #running = 0;
  #open = false;

  constructor(timeoutMs: number, onExpire: () => void) {
    if (!(timeoutMs > 0)) throw new RangeError("transactionIdleTimeoutMs must be positive");
    this.#timeoutMs = timeoutMs;
    this.#onExpire = onExpire;
  }

  /** The session's transaction opened or ended. */
  setOpen(open: boolean): void {
    this.#open = open;
    this.#arm();
  }

  /** A request on the session started. */
  start(): void {
    this.#running++;
    this.#arm();
  }

  /** A request on the session ended. */
  end(): void {
    if (this.#running > 0) this.#running--;
    this.#arm();
  }

  /** Activity that is not a request (a frame release): restart the idle period. */
  touch(): void {
    this.#arm();
  }

  dispose(): void {
    this.#open = false;
    this.#arm();
  }

  #arm(): void {
    if (this.#timer !== null) clearTimeout(this.#timer);
    this.#timer = null;
    if (!this.#open || this.#running > 0) return;
    this.#timer = setTimeout(() => {
      this.#timer = null;
      this.#open = false;
      this.#onExpire();
    }, this.#timeoutMs);
  }
}
