import { ownedSignal, ownedOrNone } from "../signals.js";
import { defaultMemoryLimitBytes } from "./memory-limit.js";
import type { KeyChangeRun } from "../access/key-changes.js";
import { KEY_CHANGES_LABEL, KeyHistory, ToldKeys } from "./key-history.js";
import { LiveAccount } from "./live-account.js";
import { LIVE_REFUSAL_GRACE_MS, LIVE_REFUSAL_RETRY_MS } from "../live/constants.js";
import {
  SnapshotClient,
  type SnapshotExportOptions,
  type SnapshotImportOptions,
} from "./snapshot-api.js";
/**
 * The protocol client: one client's side of protocol.ts over a MessagePort — the handshake,
 * sequencing and the outstanding window (sequence.ts), resendability, frame releases, stream
 * dictionaries, cancellation, idle-timeout and step-down events, and reconnecting with resends.
 * The public API (api.ts) is built on it; Node tests drive it over a
 * MessageChannel.
 *
 * ## Releases
 * A buffered result releases its frames as they arrive, a cursor a frame when the caller takes it.
 * Releases ride on the next request (`releases`), or go alone after `RELEASE_DELAY_MS` or once
 * half the window is unreleased. Either way the owner's window, not this client, bounds what is in
 * flight. Explicit exports use cursor credit timing, but return their native buffers only when the
 * consumer calls the frame handle's release().
 *
 * ## Reconnect
 * `reconnect(port)` opens the next generation and resends, unchanged, every request without a
 * terminal reply, except streams whose frames it already handed out (those fail with
 * `SessionLostError`: effect `none` for a read proven outside any transaction, `changesNothing`;
 * `unknown` otherwise). The ledger answers duplicates; a non-resendable request the new owner has
 * not seen fails with `SessionLostError` and never runs. `connect(port)`, the first connection,
 * sends the same way every request made before it (while `connecting`), in issue order, with
 * the same request ids. Neither sends again a request already posted on the new connection
 * during its handshake.
 *
 * ## Giving up (connector.ts "unresponsive")
 * `giveUp(detail, cause?)`: no owner was reachable for `DEFAULT_UNRESPONSIVE_AFTER_MS` (the
 * connector passes `OwnerUnresponsiveError`), or the owner is gone for a known reason (an
 * in-process owner stopped: `detail` says why, and is the cause by default). Every waiting
 * sent classified mutation fails with `OutcomeUnknownError` and keeps its wire seq for late
 * terminal collection. Other requests use `OwnerUnreachableError`: effect `none` if never sent
 * or a read proven outside any transaction (`changesNothing`), `unknown` if sent and unanswered
 * otherwise. Unknown mutation results are discarded, not buffered. A sent BEGIN or unknown
 * statement leaves its session lost, as on a reconnect. New requests fail at once (`none`) until the next
 * connection.
 *
 * ## Sessions bound to their generation
 * A session with an open transaction (any state but `idle`) belongs to the connection generation
 * it ran on. Each request knows its kind (sequence.ts "Statement kinds": typed messages, the
 * owner's `statementKind` for prepared statements, `classifyStatementText` for SQL); one that may
 * open, end or change a transaction is never resendable. On a reconnect every sent, unanswered
 * request goes back unchanged, in send order, and the new owner's ledger resolves it (protocol.ts
 * "Exactly-once"): the client decides nothing but "never sent" (`none`) and "frames handed out"
 * (`none` for a read proven outside any transaction, `unknown` otherwise). A session open at the loss, or with a BEGIN or unknown request unanswered, is
 * lost: every new request on it fails with `SessionLostError("transaction")` without being
 * sent, until the owner confirms an explicit ROLLBACK ended it. Every failure, early or late,
 * reaches a cursor's consumer as well as its promise (`#refuse`, `#fail`).
 *
 * ## Handshake
 * `connect` and `reconnect` take an optional `AbortSignal`: the connector aborts a handshake whose
 * owner died or did not answer within `HANDSHAKE_TIMEOUT_MS`. A welcomed connection re-announces
 * the liveness lock (`liveness { held: true }`) before anything else is sent on it.
 */
import { SessionLostError, DatabaseReplacedError } from "../errors.js";
import { Fifo } from "../fifo.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { StoreQuotaError, quotaRefusal } from "../storage-errors.js";
import type { PhysicalType } from "../types.js";
import { decodeUtf8 } from "../vector/varlen.js";
import {
  ClientClosedError,
  CancelledError,
  ConnectionRefusedError,
  OwnerUnreachableError,
  OutcomeUnknownError,
  RequestExpiredError,
  SupersededError,
  fromWireError,
  ownerErrorRegistry,
  sqlErrorRegistry,
  type ErrorRegistry,
} from "./errors.js";
import {
  StreamDictionaries,
  payloadBytes,
  type FramePayload,
  type WireFlat,
  type WireVector,
} from "./frame.js";
import type { LiveResultBytes } from "./live-bytes.js";
import {
  CURSOR_HOLDS_SESSION_MESSAGE,
  DEFAULT_RESULT_WINDOW_BYTES,
  RELEASE_DELAY_MS,
  LEASE_RELEASE_FAILURE_CONTEXT,
  MIN_PROTOCOL_VERSION,
  PROTOCOL_CAPABILITIES,
  PROTOCOL_VERSION,
  ProtocolError,
  isSessionAdminOp,
  type Live,
  type OwnerMessage,
  type PreparedStatementKind,
  type Request,
  type StatementSummary,
  type StepDown,
  type Successor,
  type TransactionState,
  type Welcome,
  type WireColumnMeta,
  type WireValue,
} from "./protocol.js";
import {
  RequestSequencer,
  classifyStatementText,
  isResendable,
  type StatementKind,
} from "./sequence.js";
import { ENGINE_VERSION } from "./engine-version.js";
import { leave, postOwnedMessage, type ProtocolPort } from "./local-port.js";

/** Maximum SQL text length eligible for the client's idle session-0 column-metadata cache. */
const MAX_CACHED_TEXT_SQL_LENGTH = 4096;

export interface ClientResult {
  readonly columns: readonly WireColumnMeta[];
  readonly frames: readonly FramePayload[];
  readonly summary: StatementSummary;
  /** Already-applied dictionaries; ordinary result buffers are never relinquished. */
  readonly dictionaries: StreamDictionaries;
  /** PREPARE's input types (not returned for ordinary statements). */
  readonly parameters?: readonly PhysicalType[];
  /** Structured administrative reply, including null/false/zero. */
  readonly value?: unknown;
  /** Decoded rows (test helper: bool, int32, int64, float64, text and dictionary text). */
  rows(): unknown[][];
}

export interface ProtocolClientOptions {
  readonly clientId?: string;
  /**
   * The newest protocol this client speaks; `PROTOCOL_VERSION` (other values are for skew tests).
   */
  readonly protocol?: number;
  /**
   * The oldest protocol this client speaks: `MIN_PROTOCOL_VERSION` by default, or `protocol` when
   * only `protocol` is overridden (a single-version client, as skew tests expect).
   */
  readonly minProtocol?: number;
  /** The optional features this client offers (default `PROTOCOL_CAPABILITIES`). */
  readonly capabilities?: readonly string[];
  readonly build?: string;
  /** This client's build (default `ENGINE_VERSION`; other values are for skew tests). */
  readonly engine?: number;
  /** See `ClientConnectionOptions`. */
  readonly appVersion?: number;
  readonly minAppVersion?: number;
  readonly livenessLock?: string;
  readonly now?: () => number;
  /** Client-only domain prototypes; copied once. Owner error identities cannot be overridden. */
  readonly errorRegistry?: ErrorRegistry;
  /** What all live results of this client may keep on the page; by the device when omitted. */
  readonly liveMemoryBytes?: number;
}

/**
 * A `queryOnly` statement (`query()`, `cursor()`): the owner refuses every plan but a query before
 * execution and its sequence mutations when they run (engine.ts `RunContext.queryOnly`), so it is
 * never transaction control and never a write. It changes nothing only outside any transaction
 * (`changesNothing`): inside one, its error fails the transaction.
 */
const readOnly = (body: { readonly t: string; readonly queryOnly?: boolean }): boolean =>
  body.t === "statement" && body.queryOnly === true;

/**
 * A request proven to change nothing even if it ran: a `queryOnly` statement issued outside any
 * transaction (`resendable`: session 0 idle, no transaction control unresolved). Inside a
 * transaction a read still changes it: its error fails the transaction (25P02, then COMMIT rolls
 * back) and its first success fixes the snapshot, so its effect stays unknown there.
 */
const changesNothing = (pending: { readonly body: Body; readonly resendable: boolean }): boolean =>
  pending.resendable && readOnly(pending.body);

/** Facade-owned effect classification; a statement in an explicit transaction is still
 * provisional. Cancellation is acknowledged by the owner's terminal reply, never locally. */
export interface ProtocolCallOptions {
  readonly signal?: AbortSignal;
  readonly mutation?: boolean;
  readonly transfer?: readonly Transferable[];
  /**
   * The body is this request's own copy: the caller keeps no reference to any part of it, and the
   * client and owner only read it (the client builds every resend and wire message as a new object
   * over it). An in-process port (`LocalPort`) then delivers it without copying it again
   * (`postOwnedMessage`); a real port copies it as always.
   */
  readonly owned?: boolean;
}

/** `#request`'s options: a live subscription learns its seq there, at once or after a wait. */
interface RequestOptions extends ProtocolCallOptions {
  readonly live?: ClientLiveState;
}

/** Caller outcome and retained-input lifetime differ after OutcomeUnknown. */
export interface ProtocolTask {
  readonly seq: number;
  readonly promise: Promise<ClientResult>;
  /** This client will never resend the input again. Release input leases here, not on
   * caller rejection. Also resolves on proven never-sent refusal and irreversible close;
   * retirement alone is NOT proof of commitment. */
  readonly retired: Promise<void>;
  /** Whether the request was ever posted to an owner. False after it settles means no owner saw
   * it: nothing it asked for took effect, and nothing needs undoing. */
  sent(): boolean;
}

/** What comes with the rows of a live result. */
export interface LiveDeliveryInfo {
  readonly reset: boolean;
  /**
   * A reset within a subscription: the owner sends one with the values of the last result only
   * because rows may have other keys now.
   */
  readonly moved?: boolean;
  /** As on `Live`. */
  readonly keysThrough: number;
  readonly rekeys: readonly KeyChangeRun[];
  readonly size: LiveResultBytes;
}
/** Internal bridge for the live store's lossless decoder/external store. Delivery is backpressured until
 * the consumer's promise settles. Resolve after atomic decode/install; reject before installation
 * to preserve the last accepted watermark. Downstream listener errors must be isolated separately.
 * Generation changes cancel old deliveries without replaying SQL.
 */
/** What a subscriber gets with a live result. */
export interface ClientLiveDelivery extends LiveDeliveryInfo {
  /** The key changes since the last result that called `install`. Hold them to keep them. */
  readonly keys: ToldKeys;
  install(): void;
}
export interface ClientLiveOptions {
  onResult(
    result: ClientResult,
    version: number,
    generation: number,
    delivery: ClientLiveDelivery,
  ): void | Promise<void>;
  onError(error: Error): void | Promise<void>;
  onLoading?(): void;
  /** Terminal identity reset: discard rows/diffs and cancel decoding immediately, even while
   * an onResult promise is pending. A new database requires an explicit client reopen. */
  onReset?(reason: "databaseReplaced"): void;
}
export interface ClientLiveHandle {
  refresh(): void;
  close(): void;
}
type QueuedLiveDelivery =
  | {
      readonly kind: "result";
      readonly result: ClientResult;
      readonly version: number;
      readonly token: number;
      readonly delivery: LiveDeliveryInfo;
    }
  | {
      readonly kind: "error";
      readonly error: Error;
      readonly version: number | null;
      readonly token: number;
    };

interface ClientLiveState {
  /** Null for the stream of key changes. */
  readonly sql: string | null;
  params: readonly WireValue[];
  readonly options: ClientLiveOptions;
  /** The last key change that its installed results show; null before the first of them. */
  keysThrough: number | null;
  delivering: boolean;
  pendingRestart: boolean;
  initialErrorHandled: boolean;
  queued: QueuedLiveDelivery | null;
  /** Its subscribe request, or -1 while that waits for a window slot or was refused. */
  seq: number;
  /** Its subscribe request while that waits for a window slot. */
  waiter: WindowWaiter | null;
  /**
   * The client itself subscribes again (a new connection, an ended handle). No caller awaits that
   * read in a cursor's loop, so it may wait behind a cursor, and no request limit ends a live
   * query that was already open.
   */
  restarting: boolean;
  /** Since when the owner has had no memory for it (`performance.now()`), and whether it was told. */
  refusedSince: number | null;
  refusalReported: boolean;
  generation: number;
  token: number;
  closed: boolean;
}
const EMPTY_LIVE_PARAMS: readonly WireValue[] = Object.freeze([]);

/** A request body: the header is the client's. */
type Body = Request extends infer R
  ? R extends Request
    ? Omit<
        R,
        | "seq"
        | "sentAtMs"
        | "resolvedThrough"
        | "live"
        | "resendable"
        | "retry"
        | "generation"
        | "cancelled"
      >
    : never
  : never;

interface Pending {
  readonly seq: number;
  readonly sentAtMs: number;
  /**
   * The connection generation it belongs to (the ledger keys it by this): the one it was first
   * sent on. A request issued while no connection was open takes the next one's.
   */
  generation: number;
  readonly resendable: boolean;
  readonly body: Body;
  /** What it does to its session's transaction (null: not a session request). */
  readonly kind: StatementKind | null;
  /** It may open, end or change a transaction: `kind` is neither `other` nor null. */
  readonly control: boolean;
  readonly session: number | null;
  columns: readonly WireColumnMeta[] | null;
  /** True once the server sent `columns` for this request (vs pre-populated from local cache). */
  columnsFromServer: boolean;
  /** Catalog version attached as `knownColumnsVersion` on the last post (-1 if none). */
  sentKnownColumnsVersion: number;
  readonly frames: FramePayload[];
  /** Reset when the request is resent: a resent stream starts again at frame 0. */
  dictionaries: StreamDictionaries;
  /** Frames already handed to a cursor consumer: the request cannot be resent. */
  handedOut: boolean;
  /**
   * Counted resolved in the sequencer's watermark before its terminal reply: a read-only cursor
   * whose frames reached its caller (#releaseWatermark), or an administration command that
   * others would have waited for (#releaseAdministration).
   */
  watermarkReleased: boolean;
  /** A reconnect asked for it again as this request (#reissue). */
  reissued: ProtocolTask | null;
  /** Posted on a connection at least once (else it provably never reached an owner). */
  sent: boolean;
  /** The generation of the connection it was last posted on (0: never posted). */
  sentOn: number;
  readonly cursor: CursorQueue | null;
  signal: AbortSignal | undefined;
  /** Set once from the caller's options, after the request is registered (`#request`). */
  mutation: boolean;
  /** Whether liveness acquisition has already been attempted for this request (prevents retry loop if locks reject). */
  livenessAttempted: boolean;
  cancelCleanup: (() => void) | null;
  cancelRequested: boolean;
  /** Caller got unknown; retain the wire identity, but no longer retain result payloads. */
  abandoned: boolean;
  /** Exclusively-owned buffers to transfer zero-copy on first post; cleared once posted. */
  transfer: Transferable[] | null;
  /** True once `transfer` buffers were moved by `postMessage` (body buffers are detached). */
  bodyTransferred: boolean;
  /** The body is this request's own copy (`ProtocolCallOptions.owned`). */
  readonly owned: boolean;
  readonly resolve: (result: ClientResult) => void;
  readonly reject: (error: unknown) => void;
  readonly retire: () => void;
}

/** Frames waiting for a cursor consumer. Metadata can arrive before a result ends. */
class CursorQueue {
  readonly frames = new Fifo<FramePayload>();
  done: StatementSummary | null = null;
  error: Error | null = null;
  wake: (() => void) | null = null;
  stopped = false;
  /** The session it holds (`ProtocolClient.#heldBy`) while its caller keeps it open, or null. */
  holds: number | null = null;
  /** Its caller closed it, read it to its end, or it failed: it holds nothing from now on. */
  released = false;
  /** Its request's seq (-1 until issued): its place among its session's requests. */
  seq = -1;
  /** Closes it as its caller's `close()` does (`ProtocolClient.cursor`); a ROLLBACK uses it. */
  close: () => void = () => undefined;
  dictionaries = new StreamDictionaries();
  readonly columns: Promise<readonly WireColumnMeta[]>;
  resolveColumns: (columns: readonly WireColumnMeta[]) => void = () => undefined;
  rejectColumns: (error: Error) => void = () => undefined;
  constructor() {
    this.columns = new Promise((resolve, reject) => {
      this.resolveColumns = resolve;
      this.rejectColumns = reject;
    });
    this.columns.catch(() => undefined);
  }
}

export interface PreparedInfo {
  readonly id: number;
  readonly columns: readonly WireColumnMeta[];
  readonly parameters: readonly PhysicalType[];
  readonly catalogVersion: number;
}
export interface OrdinaryCursor {
  readonly seq: number;
  readonly columns: Promise<readonly WireColumnMeta[]>;
  readonly done: Promise<StatementSummary>;
  readonly frames: AsyncIterableIterator<FramePayload>;
  /** Stable immutable entry prefix for a Result retained after this cursor closes. */
  snapshotDictionaries(): StreamDictionaries;
  close(): void;
}

const randomClientId = (): string => {
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);
  return [...bytes].map((byte) => byte.toString(16).padStart(2, "0")).join("");
};

function valueAt(column: WireVector, row: number, dictionaries: StreamDictionaries): unknown {
  if (column.form === "constant") return flatValue(column.value, 0);
  if (column.form === "dictionary") {
    if (column.validity !== null && ((column.validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0)
      return null;
    const { entries, index } = dictionaries.locate(column.dictionary, column.codes[row] ?? 0);
    return flatValue(entries, index);
  }
  return flatValue(column, row);
}

function flatValue(column: WireFlat, row: number): unknown {
  if (column.validity !== null && ((column.validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0)
    return null;
  const data = column.data;
  switch (data.layout) {
    case "bool":
      return data.values[row] === 1;
    case "i32":
    case "f64":
    case "f32":
      return data.values[row];
    case "int64":
      return data.values.repr === "safe" ? data.values.values[row] : data.values.values[row];
    case "varlen":
      return decodeUtf8(data, row);
    default:
      return `<${data.layout}>`;
  }
}

function makeResult(
  columns: readonly WireColumnMeta[],
  frames: readonly FramePayload[],
  summary: StatementSummary,
  dictionaries: StreamDictionaries,
  extra?: Pick<Partial<ClientResult>, "parameters" | "value">,
): ClientResult {
  return {
    columns,
    frames,
    summary,
    dictionaries,
    ...extra,
    rows: () => {
      const rows: unknown[][] = [];
      for (const frame of frames)
        for (let row = 0; row < frame.rowCount; row++)
          rows.push(frame.columns.map((column) => valueAt(column, row, dictionaries)));
      return rows;
    },
  };
}

const WINDOW_PRIORITY_HEADROOM = 64;
/**
 * Maximum total in-flight + locally queued non-cursor requests. Open cursors keep the 256-request
 * protocol window bound (`maxOutstanding`) because a cursor waits for its own caller to pull
 * frames, so queueing further requests behind a window full of cursors would deadlock rather than
 * drain. Three are under neither limit: the next request of an open transaction (`#ownPlace`), a
 * ROLLBACK, and a live query the client itself subscribes again (`ClientLiveState.restarting`).
 */
const MAX_NON_CURSOR_WINDOW_WAITERS = 4_096;

/**
 * Administration commands that may be counted resolved while they still run
 * (#releaseAdministration), at a time. It bounds what one client has at its owner: a window of
 * requests and these.
 */
const MAX_RELEASED_ADMINISTRATION = 64;

/** The session a queued request belongs to, if any. */
const sessionOf = ({ body }: WindowWaiter): number | null =>
  (body as { readonly session?: number } | null)?.session ?? null;

/** A session-free administration command, other than the steps of a snapshot transfer. */
const isAdministration = (body: Body): boolean =>
  body.t === "admin" && body.session === undefined && !body.op.startsWith("snapshot");

const windowFull = () => new RangeError("Outstanding request window is full");

/** A request's outcome, and its retirement (`ProtocolTask.retired`), with their settlers. */
function outcome() {
  let resolve!: (result: ClientResult) => void;
  let reject!: (error: unknown) => void;
  let retire!: () => void;
  const promise = new Promise<ClientResult>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  const retired = new Promise<void>((res) => {
    retire = res;
  });
  return { promise, retired, resolve, reject, retire };
}

/** Validates SQL text and (when provided) its parameter array at client entry boundaries. */
export function assertSqlArgs(sql: unknown, params?: unknown): void {
  if (typeof sql !== "string") throw new TypeError("SQL statement must be a string");
  if (arguments.length >= 2 && !Array.isArray(params))
    throw new TypeError("SQL parameters must be an array");
}

interface WindowWaiter {
  body: Body | null;
  readonly options: RequestOptions;
  transfer: Transferable[] | null;
  readonly resolve: (result: ClientResult) => void;
  readonly reject: (error: unknown) => void;
  readonly retire: () => void;
  readonly onPromoted: (task: ProtocolTask) => void;
  cleanup: (() => void) | null;
  /** The queue it waits in: a session-0 COMMIT or ROLLBACK moves the statements before it. */
  queue: WaiterQueue;
}

/** In issue order. A waiter leaves it once it is about to be sent, or never will be. */
type WaiterQueue = Set<WindowWaiter>;

/** Taken as this module loads: fake timers installed later (`vi.useFakeTimers()`) do not hold it. */
const timeout = setTimeout;
/** Lets the page's other work run first: a message, a timer, its reload. */
export const nextTask = (): Promise<void> => new Promise((resolve) => timeout(resolve, 0));
/** Refusals that last, one after the other, before the page's other work gets its turn. */
const REFUSALS_PER_TASK = 100;
export class ProtocolClient {
  readonly clientId: string;
  readonly #build: string;
  /** Lasting refusals in this task (`#refusesTooOften`). */
  #refusals = 0;
  /**
   * The liveness lock this client holds and announces in `hello` (election.ts `clientLockName`).
   * The connector sets it before connecting; it must name the lock actually held, or the owner
   * watches a free lock and ends the connection.
   */
  livenessLock: string;
  readonly #now: () => number;
  readonly #errors: ErrorRegistry;
  /** The newest protocol this client speaks (its hello's `protocol` and `maxProtocol`). */
  readonly protocol: number;
  /** This client's build (its hello's `engine`). */
  readonly engine: number;
  /** The app's version, and the oldest one it works beside (its hello's; 0 if not given). */
  readonly appVersion: number;
  readonly minAppVersion: number;
  /**
   * This page's own owner did not start, or is of an older build: it asks no owner of an older
   * build to step aside for it.
   */
  asksNobody = false;
  /** `Hello.waits`: until its worker file has loaded, no older tab leaves for this client. */
  waits = true;
  /** The oldest protocol this client speaks (its hello's `minProtocol`). */
  readonly minProtocol: number;
  /** The optional features this client offers in its hello. */
  readonly capabilities: readonly string[];
  #negotiatedProtocol: number | null = null;
  #negotiatedCapabilities: readonly string[] = [];
  readonly #sequencer = new RequestSequencer();
  /** Each session's transaction state, from replies: a non-idle session pins a snapshot. */
  readonly #sessions = new Map<number, TransactionState>();
  /**
   * Callback sessions already retired while abandoned mutations on them are still collecting late
   * replies: prevents `#acceptSummary` / `sessionAborted` from re-inserting them into `#sessions`
   * (leaking `hasPins`). Cleared per session once its last abandoned pending entry settles.
   */
  readonly #retiredSessions = new Set<number>();
  /**
   * Why each session is lost, as the sequence numbers of its loss causes: 0 for a transaction open
   * when a connection was lost, else an unanswered BEGIN or unknown request. A boundary the owner
   * confirms left the session idle (a ROLLBACK, a COMMIT answered from the ledger) discharges only
   * the causes before it; the session is lost while any cause remains. So a replayed COMMIT does
   * not clear a later lost BEGIN.
   */
  readonly #lostCauses = new Map<number, number[]>();
  /** Whether the connector holds the liveness lock (re-announced on every new connection). */
  #livenessHeld = false;
  /** The front outbox request awaiting `ensureLiveness()` before posting (`BEGIN` / cursor). */
  #livenessWaiter: Pending | null = null;
  #cursors = 0;
  /**
   * Sessions held by a cursor inside a transaction, with those cursors: from when it is issued (a
   * callback session's cursor; a session-0 cursor issued inside a transaction, or behind a BEGIN
   * still in flight, `#session0InTransactionAt`), or else once a reply says `holdsSession`, until
   * its caller closes it, reads it to its end, or it fails, or its transaction ends (a later
   * session-0 reply says idle, or the idle timeout aborts it). A session-0 cursor held as it was
   * issued is released by a reply that does not say `holdsSession`: it ran outside a transaction.
   * A request on a held session other than a rollback is refused with a TypeError, nothing of it
   * sent: in a transaction one statement runs at a time, and the cursor's statement lasts until
   * its caller is done with it. A rollback closes the cursors holding its session first, as
   * PostgreSQL's ROLLBACK closes the transaction's cursors. Decided here, from what the caller
   * did, so the refusal does not depend on whether the owner has already sent the cursor's last
   * row (a small result) or waits for its caller to take more (owner/server.ts
   * `#refuseBehindCursor`).
   */
  readonly #heldBy = new Map<number, Set<CursorQueue>>();
  readonly #pending = new Map<number, Pending>();
  /** Administration commands in `#pending` counted resolved already (#releaseAdministration). */
  #releasedAdministration = 0;
  readonly #priorityWaiters: WaiterQueue = new Set();
  readonly #normalWaiters: WaiterQueue = new Set();
  /** The stream of key changes is the first of them, while there is one. */
  readonly #live = new Set<ClientLiveState>();
  #keyStream: ClientLiveState | null = null;
  /** For `onKeyChanges` and live results. */
  readonly keyHistory: KeyHistory;
  readonly #liveBySeq = new Map<number, ClientLiveState>();
  /** Live results of a turn whose last one is still to come (`Live.more`). */
  #liveTurn: Live[] = [];
  readonly #session0 = {
    transaction: "idle" as TransactionState,
    unresolvedControl: 0,
    /**
     * The highest seq whose reply said session 0 was idle after it: a cursor issued before it is
     * no longer in a transaction, so a late `holdsSession` does not hold the session (#heldBy).
     */
    idleThrough: -1,
  };
  #port: ProtocolPort | null = null;
  #generation = 0;
  #ownerId: string | null = null;
  #ownerLockHolder: string | null = null;
  #ownerEpoch = 0;
  #lastHeardAt = 0;
  #lastMessageAt = 0;
  /** Why the client gave up on reaching an owner (`giveUp`), until the next connection. */
  #unreachable: string | null = null;
  /** The true cause, where requests fail with it: full storage, or older tabs (`Hello.waits`). */
  #refusal: StoreQuotaError | SupersededError | null = null;
  #welcome: { resolve: (welcome: Welcome) => void; reject: (error: Error) => void } | null = null;
  /**
   * Whether requests may go on the current connection: its welcome came and the requests made
   * before it went first (`connect`, `reconnect`). Until then a request waits in `#pending`, so
   * the owner receives a client's requests in issue order.
   */
  #drained = false;
  /**
   * The requests waiting to be posted, in issue order: `#send` only adds here, and `#pump` alone
   * posts, in this order, once the connection is ready, so a request issued during another's
   * parameter copy or a connection drain cannot overtake earlier ones. A drain rebuilds it from
   * `#pending`.
   */
  #outbox: Array<
    | { readonly pending: Pending; readonly retry: boolean }
    /** A message that must follow the requests queued before it (a prepared handle's release). */
    | { readonly pending: null; readonly post: (port: ProtocolPort) => void }
  > = [];
  /** `#pump` is posting: a request it causes (a getter, a callback) waits behind it. */
  #pumping = false;
  #prepared = 0;
  /** Prepared id → its statement kind, as the owner's front end classified it (`Prepared`). */
  readonly #preparedKinds = new Map<number, PreparedStatementKind>();
  /**
   * Prepared id → the output columns an execution of it last returned, at that catalog version.
   * Sent as `knownColumnsVersion`, so the owner leaves them out while the catalog is unchanged
   * (server.ts `#columnsFor`); only an execution's own reply fills it, never the prepare reply.
   */
  readonly #preparedColumns = new Map<
    number,
    { readonly catalogVersion: number; readonly columns: readonly WireColumnMeta[] }
  >();
  /** Exact-text output columns for idle session-0 queries at `#textColumnsCatalog` (LRU, capped). */
  readonly #textColumns = new Map<
    string,
    { readonly catalogVersion: number; readonly columns: readonly WireColumnMeta[] }
  >();
  #textColumnsCatalog = -1;
  /** Releases waiting for a request to ride on, by target. */
  readonly #releases = new Map<number, { through: number; bytes: number }>();
  #releaseTimer: ReturnType<typeof setTimeout> | null = null;
  #closed = false;
  #databaseId: bigint | null = null;
  #replaced: DatabaseReplacedError | null = null;
  #superseded: SupersededError | null = null;
  /** Live queries of a superseded client that were not told yet (`endLives`). */
  readonly #supersededLives: ClientLiveState[] = [];
  /** The page is to reload: until it has, live queries wait instead of failing. */
  #keepsLives = false;
  onSessionAborted: ((session: number) => void) | null = null;
  /** Called whenever requests in flight or pins change (the connector's liveness and watcher). */
  onActivity: (() => void) | null = null;
  /** Acquires the liveness lock and announces `liveness { held: true }` before posting pins. */
  ensureLiveness: (() => Promise<boolean>) | null = null;
  onStepDown: ((reason: StepDown["reason"]) => void) | null = null;
  /** Whether to leave an owner that would welcome this client, before anything is sent to it. */
  declines: ((welcome: Welcome) => boolean) | null = null;
  /** The newer build the last owner made way for, or null. */
  successor: Successor | null = null;
  /** The last owner's build (`Welcome.engine`), 0 before the first welcome. */
  ownerEngine = 0;
  /** Optional handler for `connectionReset` (e.g. local in-page owner reattach). */
  onConnectionReset: (() => void) | null = null;
  /** Stops reconnecting: replacement requires a fresh client, never transparent replay. */
  onDatabaseReplaced: ((error: DatabaseReplacedError) => void) | null = null;
  onOwnerError: ((event: { kind: string; context: string; error: Error }) => void) | null = null;

  /** `ProtocolClientOptions.liveMemoryBytes`, for the live stores of this client. */
  readonly liveMemoryBytes: number;

  constructor(options: ProtocolClientOptions = {}) {
    this.liveMemoryBytes = options.liveMemoryBytes ?? defaultMemoryLimitBytes();
    this.keyHistory = new KeyHistory({
      account: LiveAccount.of(this),
      liveMemoryBytes: this.liveMemoryBytes,
      open: () => {
        this.#openKeyStream();
      },
      close: () => {
        this.#closeKeyStream();
      },
      connected: () => this.connected,
      lives: () =>
        [...this.#live].flatMap(({ sql, keysThrough }) => (sql === null ? [] : (keysThrough ?? 0))),
      lower: (ordinal) => {
        for (const live of this.#live)
          if (live.keysThrough !== null) live.keysThrough = Math.min(live.keysThrough, ordinal);
      },
    });
    this.clientId = options.clientId ?? randomClientId();
    this.#build = options.build ?? "test";
    this.engine = options.engine ?? ENGINE_VERSION;
    const { appVersion = 0, minAppVersion = 0 } = options;
    if (
      !Number.isSafeInteger(appVersion) ||
      !Number.isSafeInteger(minAppVersion) ||
      minAppVersion < 0 ||
      minAppVersion > appVersion
    )
      throw new RangeError("appVersion must be a whole number of at least minAppVersion");
    this.appVersion = appVersion;
    this.minAppVersion = minAppVersion;
    this.livenessLock = options.livenessLock ?? `client:${this.clientId}`;
    this.#now = options.now ?? Date.now;
    this.protocol = options.protocol ?? PROTOCOL_VERSION;
    this.minProtocol =
      options.minProtocol ??
      (options.protocol === undefined ? MIN_PROTOCOL_VERSION : this.protocol);
    if (
      !Number.isSafeInteger(this.minProtocol) ||
      !Number.isSafeInteger(this.protocol) ||
      this.minProtocol < 1 ||
      this.minProtocol > this.protocol
    )
      throw new RangeError("minProtocol and protocol must be positive integers, min ≤ max");
    this.capabilities = Object.freeze([...(options.capabilities ?? PROTOCOL_CAPABILITIES)]);
    // SQL errors default to Minnow's classes; the caller may replace them; owner errors never.
    const errors = new Map(sqlErrorRegistry);
    for (const [name, constructor] of options.errorRegistry ?? []) errors.set(name, constructor);
    for (const [name, constructor] of ownerErrorRegistry) errors.set(name, constructor);
    this.#errors = errors;
  }

  /** Requests sent and not yet answered (including those queued behind a full sequence window). */
  get pendingCount(): number {
    return this.#pending.size + this.#priorityWaiters.size + this.#normalWaiters.size;
  }

  /** Retained transaction-state entries (ordinary diagnostics, not live subscriptions). */
  get retainedSessionCount(): number {
    return this.#sessions.size;
  }
  get retainedPreparedCount(): number {
    return this.#preparedKinds.size;
  }
  get liveCount(): number {
    return this.#live.size - (this.#keyStream === null ? 0 : 1);
  }

  /** Whether the owner holds pins for this client: an open transaction or an open cursor. */
  get hasPins(): boolean {
    if (this.#cursors > 0 || this.#live.size > 0) return true;
    for (const state of this.#sessions.values()) if (state !== "idle") return true;
    return false;
  }

  /**
   * Whether the default SQL session (session 0) currently has an open transaction with no
   * COMMIT/ROLLBACK already in flight (meaning `close()` cannot wait for it to finish).
   */
  get hasOpenDefaultTransaction(): boolean {
    if (this.#session0.transaction === "idle") return false;
    for (const pending of this.#pending.values()) {
      if (pending.session === 0 && (pending.kind === "commit" || pending.kind === "rollback"))
        return false;
    }
    return true;
  }

  /**
   * Whether the default SQL session (session 0) currently has an open transaction or a pipelined
   * `BEGIN` in flight (so a standalone `db.cursor()` must open eagerly to enforce session order).
   */
  get hasActiveOrPendingDefaultTransaction(): boolean {
    if (this.#session0.transaction !== "idle") return true;
    for (const pending of this.#pending.values()) {
      if (pending.session === 0 && pending.kind === "begin") return true;
    }
    return false;
  }

  /** Whether a connection is open (welcomed and not lost). */
  get connected(): boolean {
    return this.#port !== null && this.#welcome === null;
  }

  get generation(): number {
    return this.#generation;
  }

  /** The current owner's id (`Welcome.ownerId`), or null before the first welcome. */
  get ownerId(): string | null {
    return this.#ownerId;
  }

  /** The protocol version negotiated with the current owner (`Welcome.protocol`), or null before. */
  get negotiatedProtocol(): number | null {
    return this.#negotiatedProtocol;
  }

  /** The capabilities negotiated with the current owner (`Welcome.capabilities`). */
  get negotiatedCapabilities(): readonly string[] {
    return this.#negotiatedCapabilities;
  }

  /** The current owner's fence epoch (`Welcome.epoch`), 0 before the first welcome. */
  get ownerEpoch(): number {
    return this.#ownerEpoch;
  }

  /** The Web Locks client id holding the current owner's host lock, if the owner said. */
  get ownerLockHolder(): string | null {
    return this.#ownerLockHolder;
  }

  /**
   * When the client last heard from its owner (any message), or when its requests came into
   * flight if later: the connector's silence deadline (protocol.ts `SILENCE_DEADLINE_MS`) counts
   * from here. On the `performance.now()` clock, which a change of the wall clock does not move.
   */
  get lastHeardAt(): number {
    return this.#lastHeardAt;
  }

  /** When the last message from an owner arrived (`performance.now()` clock), 0 before any. */
  get lastMessageAt(): number {
    return this.#lastMessageAt;
  }

  /** Asks the owner to answer `alive` on the current connection (protocol.ts `Ping`). */
  ping(): void {
    if (this.connected) this.#port?.postMessage({ t: "ping" });
  }

  get resolvedThrough(): number {
    return this.#sequencer.resolvedThrough;
  }

  /** Opens the first connection. */
  async connect(port: ProtocolPort, signal?: AbortSignal): Promise<Welcome> {
    const opening = this.#open(port, signal);
    const generation = this.#generation;
    const welcome = await opening;
    // A newer connection replaced this one meanwhile: its own continuation drains.
    if (generation !== this.#generation) return welcome;
    this.#unreachable = null;
    // Requests made while connecting were never sent: they go now, in issue order, as a
    // reconnect's would, and only then does a new request go at once.
    for (const live of [...this.#live]) {
      if (live.waiter !== null) continue; // Not issued yet: it keeps its place.
      if (this.#pending.has(live.seq)) live.generation = this.#generation;
      else {
        this.#retireLive(live);
        this.#startLive(live, true);
      }
    }
    this.#resendPending();
    return welcome;
  }

  /** Sessions a reconnect lost, refused until ended (see "Sessions bound to their generation"). */
  get lostSessions(): ReadonlySet<number> {
    return new Set(this.#lostCauses.keys());
  }

  #isLost(session: number): boolean {
    return this.#lostCauses.has(session);
  }

  #addCause(session: number, seq: number): void {
    if (this.#retiredSessions.has(session)) return;
    const causes = this.#lostCauses.get(session);
    if (causes === undefined) this.#lostCauses.set(session, [seq]);
    else if (!causes.includes(seq)) causes.push(seq);
  }

  /** The owner confirmed request `seq` left `session` idle: the causes before it are discharged. */
  #discharge(session: number, seq: number): void {
    const causes = this.#lostCauses.get(session);
    if (causes === undefined) return;
    const left = causes.filter((cause) => cause > seq);
    if (left.length === 0) this.#lostCauses.delete(session);
    else this.#lostCauses.set(session, left);
  }

  /** Opens the next generation on `port` and resends unanswered requests. */
  async reconnect(port: ProtocolPort, signal?: AbortSignal): Promise<Welcome> {
    const opening = this.#open(port, signal);
    const generation = this.#generation;
    const welcome = await opening;
    // A newer connection replaced this one meanwhile: its own continuation drains.
    if (generation !== this.#generation) return welcome;
    // Every session with a transaction open on the old generation is lost with it: a cause before
    // every unanswered request.
    for (const [session, state] of this.#sessions) if (state !== "idle") this.#addCause(session, 0);
    if (this.#session0.transaction !== "idle") this.#addCause(0, 0);
    for (const session of this.#lostCauses.keys())
      if (!this.#retiredSessions.has(session)) this.#sessions.set(session, "idle");
    this.#session0.transaction = "idle";
    this.#unreachable = null;
    this.#restartLives();
    this.#resendPending();
    return welcome;
  }

  /**
   * Sends every request without a terminal reply on the new connection (`connect`, `reconnect`):
   * once, in issue order, with its original request id. Nothing goes on a connection before
   * this runs (`#drained`), so requests issued during its handshake go here too, in their place.
   */
  #resendPending(): void {
    const outbox: Array<{ readonly pending: Pending; readonly retry: boolean }> = [];
    const again: Pending[] = [];
    // In send order. Nothing is decided here: every request that was sent goes back to the new
    // owner unchanged, whose ledger answers it (a recorded outcome, or a refusal saying what its
    // absence proves). A request that depended on the old connection is not resendable, so the
    // new owner never runs it.
    for (const pending of [...this.#pending.values()].sort((a, b) => a.seq - b.seq)) {
      if (pending.sentOn === this.#generation) continue;
      const { session, kind } = pending;
      // An unanswered BEGIN (or unknown text) that was sent may have opened a transaction there:
      // a cause at its place in the sequence, discharged only by a confirmed end after it. One
      // never sent opened nothing, on the first connection or a reconnect, and goes now like any
      // other.
      if (session !== null && (kind === "begin" || kind === "unknown") && pending.sent)
        this.#addCause(session, pending.seq);
      if (!pending.sent && session !== null && this.#isLost(session) && kind !== "rollback") {
        // Never sent, so nothing took effect; on the new owner it would run outside the lost
        // transaction.
        this.#fail(pending, new SessionLostError("transaction", pending.seq, "none"));
        continue;
      }
      if (pending.handedOut) {
        // Frames already reached the caller, so it cannot start again. An autocommit write's
        // RETURNING frames come only after its commit: the effect is not known to be none. A
        // read outside any transaction changed nothing (`changesNothing`).
        this.#fail(
          pending,
          new SessionLostError("cursor", pending.seq, changesNothing(pending) ? "none" : "unknown"),
        );
        continue;
      }
      if (pending.sent && isAdministration(pending.body)) {
        // Never sent again under its sequence, which may count as resolved already
        // (#releaseAdministration). A read is asked for anew. One that changes the store may have
        // done so and is never run twice: this is what the owner would answer its resend
        // (owner/server.ts `#serveOne`).
        if (!pending.resendable)
          this.#fail(pending, new SessionLostError("result", pending.seq, "unknown"));
        else if (pending.cancelRequested || pending.signal?.aborted === true)
          this.#fail(pending, new CancelledError());
        else again.push(pending);
        continue;
      }
      pending.frames.length = 0;
      pending.dictionaries = new StreamDictionaries();
      if (pending.cursor !== null) pending.cursor.dictionaries = pending.dictionaries;
      pending.columns = null;
      pending.columnsFromServer = false;
      pending.sentKnownColumnsVersion = -1;
      outbox.push({ pending, retry: pending.sent });
    }
    // Everything not yet on this connection, in issue order; nothing went before it.
    this.#outbox = outbox;
    this.#drained = true;
    this.#pump();
    for (const pending of again) this.#reissue(pending);
    this.#drainWindowWaiters();
  }

  /**
   * No owner was reachable for the unresponsive deadline (connector.ts): every waiting request
   * sent classified mutation fails with `OutcomeUnknownError` without settling its sequence.
   * Other requests retain `OwnerUnreachableError`, effect `none` if never sent or a read proven
   * outside any transaction (`changesNothing`), `unknown` if sent otherwise. A sent BEGIN or
   * unknown statement leaves its session lost (a cause at its place, as on a reconnect). New requests fail at once until the next connection.
   *
   * `cause` is why: the connector's deadline passes `OwnerUnresponsiveError`. Without one, the
   * cause is `detail` itself (an `OwnerUnreachableError`): an in-process owner that stopped is
   * reported with its stop reason, never as a timeout that did not happen.
   */
  giveUp(detail: string, cause: Error = new OwnerUnreachableError(detail)): void {
    if (this.#closed || this.#superseded !== null) return;
    this.#unreachable = detail;
    this.#refusal = cause instanceof SupersededError ? cause : quotaRefusal(cause);
    const awaitingRead = new Set(
      [...this.#live].filter((live) => live.waiter !== null || this.#pending.has(live.seq)),
    );
    for (const pending of [...this.#pending.values()].sort((a, b) => a.seq - b.seq)) {
      const effect = pending.sent && !changesNothing(pending) ? "unknown" : "none";
      if (
        pending.sent &&
        pending.session !== null &&
        (pending.kind === "begin" || pending.kind === "unknown")
      )
        this.#addCause(pending.session, pending.seq);
      if (pending.sent && pending.mutation) {
        if (!pending.abandoned) {
          pending.abandoned = true;
          pending.frames.length = 0; // Buffered frames already returned their owner credit.
          pending.columns = null;
          pending.columnsFromServer = false;
          pending.sentKnownColumnsVersion = -1;
          pending.dictionaries = new StreamDictionaries();
          // Formatted, with its cause, so a retained rejection cannot keep this client reachable.
          const error = formatted(
            new OutcomeUnknownError("unresponsive", { cause: formatted(cause) }),
          );
          if (pending.cursor !== null) {
            this.#releaseFrames(pending, pending.cursor.frames.takeAll());
            pending.cursor.error = error;
            pending.cursor.wake?.();
          }
          pending.reject(error);
          queueMicrotask(() => this.onActivity?.());
        }
      } else
        this.#fail(
          pending,
          effect === "none" && this.#refusal !== null
            ? this.#unreachableError(detail)
            : new OwnerUnreachableError(detail, {
                sequence: pending.seq,
                effect,
                read: pending.sent && changesNothing(pending),
                ...(this.#refusal === null ? {} : { cause: this.#refusal }),
              }),
        );
    }
    // Notify active live subscriptions that were not awaiting an initial subscribe request
    // (those with a pending or waiting subscribe request receive the error via `#startLive`'s
    // `.catch`).
    for (const live of [...this.#live]) {
      if (live.closed || awaitingRead.has(live)) continue;
      this.#liveError(live, formatted(this.#unreachableError(detail)));
    }
    this.#rejectWindowWaiters(formatted(this.#unreachableError(detail)));
  }

  /** What a request without effect fails with once the client gave up: its true cause. */
  #unreachableError(detail: string): Error {
    const refusal = this.#refusal;
    if (refusal === null) return new OwnerUnreachableError(detail, { effect: "none" });
    return refusal instanceof StoreQuotaError ? new StoreQuotaError(refusal.message) : refusal;
  }

  /**
   * After a give-up over full storage: whether the owner is being started again, or is now because
   * of this request, which then waits for the outcome (another give-up, or the connection).
   */
  onRequestWhileFull: (() => boolean) | null = null;

  /** Whether the client gave up (`giveUp`) and has not connected since. */
  get gaveUp(): boolean {
    return this.#unreachable !== null;
  }

  /** Terminal supersession error once a newer build superseded this client, or null. */
  get supersededError(): SupersededError | null {
    return this.#superseded;
  }

  /** Terminal replacement error once the database was replaced by a snapshot import, or null. */
  get replacedError(): DatabaseReplacedError | null {
    return this.#replaced;
  }

  /**
   * Marks this client permanently superseded by a newer build: fails pending
   * non-mutations and live subscriptions with `SupersededError`, preserves unknown-outcome
   * classification for already-sent writes/transactions, and refuses all future calls. With
   * `keepLives` live queries keep their last result until `endLives`: the page is to reload.
   */
  markSuperseded(cause: SupersededError, keepLives = false): SupersededError {
    if (this.#superseded !== null) return this.#superseded;
    const error = formatted(cause);
    this.#superseded = error;
    this.#liveBySeq.clear();
    for (const live of [...this.#live]) {
      this.#live.delete(live);
      live.token++;
      live.pendingRestart = false;
      live.queued = null;
      live.params = EMPTY_LIVE_PARAMS;
      this.#supersededLives.push(live);
    }
    this.#keyStream = null;
    this.#keepsLives = keepLives;
    if (!keepLives) this.endLives();
    this.#welcome?.reject(error);
    this.#welcome = null;
    for (const pending of [...this.#pending.values()].sort((a, b) => a.seq - b.seq)) {
      if (pending.sent && pending.mutation) {
        this.#fail(pending, formatted(new OutcomeUnknownError("unresponsive", { cause: error })));
      } else if (pending.sent && !changesNothing(pending)) {
        this.#fail(
          pending,
          new OwnerUnreachableError(
            "a newer database owner superseded this client; reload this page",
            { sequence: pending.seq, effect: "unknown" },
          ),
        );
      } else {
        this.#fail(pending, error);
      }
    }
    this.#rejectWindowWaiters(error);
    this.#clearReleases();
    const port = this.#port;
    this.#port = null;
    try {
      port?.postMessage({ t: "bye" });
    } finally {
      port?.close();
    }
    this.onActivity?.();
    return error;
  }

  /** Ends the live queries of a superseded client with its error (`markSuperseded`). */
  endLives(): void {
    this.#keepsLives = false;
    for (const live of this.#supersededLives.splice(0)) this.#liveError(live, this.#superseded);
  }

  #open(port: ProtocolPort, signal?: AbortSignal): Promise<Welcome> {
    if (this.#replaced !== null) {
      leave(port);
      return Promise.reject(this.#replaced);
    }
    if (this.#superseded !== null) {
      leave(port);
      return Promise.reject(this.#superseded);
    }
    // Releases name the old connection's streams, which ended with it.
    this.#clearReleases();
    this.#port?.close();
    // End any handshake still waiting on the replaced port so its promise settles and its abort
    // listener is removed.
    const superseded = this.#welcome;
    this.#welcome = null;
    // Format the stack immediately: V8 retains an unformatted stack's receivers (including this
    // client) for as long as the caller holds the error.
    superseded?.reject(
      formatted(new OwnerUnreachableError("a newer connection replaced this handshake")),
    );
    this.#port = port;
    this.#drained = false;
    this.#generation++;
    port.onmessage = (event: MessageEvent) => {
      if (this.#port !== port) return;
      this.#receive(event.data as OwnerMessage);
    };
    if (signal?.aborted === true) {
      // Refuse before registering a listener on the signal, which would keep a closed client
      // reachable.
      this.#port = null;
      leave(port);
      const refused = new OwnerUnreachableError("the owner did not answer the handshake");
      // Formatted now: V8 keeps an unformatted stack's receivers, this client among them, for as
      // long as the caller keeps the error.
      void refused.stack;
      return Promise.reject(refused);
    }
    return new Promise<Welcome>((resolve, reject) => {
      const onAbort = () => {
        if (this.#port !== port || this.#welcome === null) return;
        this.#welcome = null;
        this.#port = null;
        leave(port);
        reject(formatted(new OwnerUnreachableError("the owner did not answer the handshake")));
      };
      ownedOrNone(signal)?.addEventListener("abort", onAbort, { once: true });
      this.#welcome = {
        resolve: (welcome) => {
          ownedOrNone(signal)?.removeEventListener("abort", onAbort);
          resolve(welcome);
        },
        reject: (error) => {
          ownedOrNone(signal)?.removeEventListener("abort", onAbort);
          // Format every handshake rejection so retained refusals or failures do not retain this
          // client.
          reject(formatted(error));
        },
      };
      port.postMessage({
        t: "hello",
        databaseId: this.#databaseId,
        protocol: this.protocol,
        minProtocol: this.minProtocol,
        maxProtocol: this.protocol,
        capabilities: this.capabilities,
        build: this.#build,
        engine: this.engine,
        appVersion: this.appVersion,
        minAppVersion: this.minAppVersion,
        waits: this.waits,
        clientId: this.clientId,
        livenessLock: this.livenessLock,
        previousOwnerId: this.#ownerId,
        generation: this.#generation,
      });
    });
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    for (const live of this.#live) {
      live.closed = true;
      live.token++;
      live.queued = null;
      live.params = EMPTY_LIVE_PARAMS;
    }
    this.#live.clear();
    this.#liveBySeq.clear();
    this.#keyStream = null;
    this.keyHistory.close(formatted(new ClientClosedError()));
    // Pending releases and their timer go: `bye` makes the owner release every frame anyway.
    this.#clearReleases();
    this.#port?.postMessage({ t: "bye" });
    this.#port?.close();
    const welcome = this.#welcome;
    this.#welcome = null;
    welcome?.reject(formatted(new ClientClosedError()));
    for (const pending of [...this.#pending.values()]) {
      this.#fail(
        pending,
        pending.sent && pending.mutation
          ? formatted(
              new OutcomeUnknownError("closed", { cause: formatted(new ClientClosedError()) }),
            )
          : formatted(new ClientClosedError()),
      );
    }
    this.#rejectWindowWaiters(formatted(new ClientClosedError()));
    for (const held of [...this.#heldBy.values()]) for (const queue of held) this.#unhold(queue);
    this.#sessions.clear();
    this.#retiredSessions.clear();
    this.#lostCauses.clear();
    this.#preparedKinds.clear();
    this.#preparedColumns.clear();
    this.#heldReleases.clear();
    this.#livenessWaiter = null;
    this.#outbox = [];
    this.#session0.transaction = "idle";
  }

  // ---- live subscriptions (fresh reads, separate from mutation resends) ----

  subscribeLive(
    sql: string,
    params: readonly WireValue[],
    options: ClientLiveOptions,
  ): ClientLiveHandle {
    // An ended client says so in the query's snapshot: this may run inside a render.
    if (this.#closed && !this.#ended) throw new ClientClosedError();
    const state = this.#liveState(sql, structuredClone(params), options);
    if (this.#closed && !this.#ended) throw new ClientClosedError();
    if (!this.#ended) {
      if (this.#keyStream === null) this.#openKeyStream();
      this.#live.add(state);
    }
    this.#startLive(state);
    this.onActivity?.();
    return {
      refresh: () => {
        if (!state.closed) {
          this.#retireLive(state);
          this.#startLive(state);
        }
      },
      close: () => {
        if (!state.closed) {
          state.closed = true;
          this.#retireLive(state);
          state.params = EMPTY_LIVE_PARAMS;
          this.#live.delete(state);
          this.keyHistory.settle();
          this.onActivity?.();
        }
      },
    };
  }
  #liveState(
    sql: string | null,
    params: readonly WireValue[],
    options: ClientLiveOptions,
  ): ClientLiveState {
    return {
      sql,
      params,
      options,
      keysThrough: null,
      delivering: false,
      pendingRestart: false,
      initialErrorHandled: false,
      queued: null,
      seq: -1,
      waiter: null,
      restarting: false,
      refusedSince: null,
      refusalReported: false,
      generation: this.#generation,
      token: 0,
      closed: false,
    };
  }
  /** Superseded, or its database was replaced (which also closes it). */
  get #ended(): boolean {
    return this.#superseded !== null || this.#replaced !== null;
  }
  /** Opens the stream of key changes, or lets it start anew. An ended client tells its listeners. */
  #openKeyStream(): void {
    if (this.#closed && !this.#ended) return;
    if (this.#keyStream !== null) this.#retireLive(this.#keyStream);
    else {
      this.#keyStream = this.#liveState(null, EMPTY_LIVE_PARAMS, {
        onResult: () => undefined,
        onError: (error) => {
          this.keyHistory.failed(error, this.#ended);
        },
      });
      const lives = [...this.#live];
      this.#live.clear();
      for (const live of [this.#keyStream, ...lives]) this.#live.add(live);
      this.onActivity?.();
    }
    this.#startLive(this.#keyStream, true);
  }
  #closeKeyStream(): void {
    const stream = this.#keyStream;
    if (stream === null) return;
    this.#keyStream = null;
    this.#live.delete(stream);
    stream.closed = true;
    this.#retireLive(stream);
    this.onActivity?.();
  }
  #retireLive(state: ClientLiveState): void {
    state.token++;
    state.pendingRestart = false;
    state.queued = null;
    // Still waiting for a window slot: the owner never heard of it.
    if (state.waiter !== null) this.#withdrawWaiter(state.waiter, new SessionLostError("result"));
    if (state.seq < 0) return;
    this.#liveBySeq.delete(state.seq);
    const pending = this.#pending.get(state.seq);
    if (pending !== undefined) this.#fail(pending, new SessionLostError("result"));
    if (state.generation === this.#generation)
      this.#port?.postMessage({ t: "cancel", target: state.seq, close: true });
    state.seq = -1;
  }
  /**
   * `restarting`: the client subscribes again on its own (`ClientLiveState.restarting`).
   * `again`: the owner had no memory for it a moment ago, which its subscriber need not know.
   */
  #startLive(state: ClientLiveState, restarting = false, again = false): void {
    const token = ++state.token;
    const generation = this.#generation;
    state.initialErrorHandled = false;
    state.restarting = restarting;
    state.generation = generation;
    try {
      if (!again) state.options.onLoading?.();
    } catch {
      /* Consumer isolation. */
    }
    // Loading may close, refresh or reconnect synchronously. Only its current job registers.
    if (state.closed || state.token !== token || generation !== this.#generation) return;
    if (this.#replaced !== null) {
      this.#liveError(state, this.#replaced);
      return;
    }
    if (this.#superseded !== null) {
      this.#supersededLives.push(state);
      if (!this.#keepsLives) this.endLives();
      return;
    }
    if (this.#closed) return;
    const after = state.sql === null ? this.keyHistory.opens(generation) : undefined;
    const request = this.#request(
      state.sql === null
        ? { t: "keyChangesOpen", ...(after === undefined ? {} : { after }) }
        : { t: "subscribe", text: state.sql, params: state.params },
      null,
      { live: state },
    );
    void request.promise.then(
      () => {
        state.refusedSince = null;
        state.refusalReported = false;
      },
      (error: unknown) => {
        if (state.closed || this.#closed || state.token !== token || state.initialErrorHandled)
          return;
        // The stream of key changes asks again by itself (`KeyHistory.failed`).
        if (state.sql !== null && error instanceof MemoryAdmissionError && !error.overCap)
          this.#liveRefused(state, error);
        else this.#liveError(state, error);
      },
    );
  }
  /**
   * The owner had no memory left to register it: it asks again until it has a place. Its subscriber
   * hears of that only if it goes on, as for a first result (`live/runtime.ts`).
   */
  #liveRefused(state: ClientLiveState, error: MemoryAdmissionError): void {
    const now = performance.now();
    state.refusedSince ??= now;
    if (!state.refusalReported && now - state.refusedSince >= LIVE_REFUSAL_GRACE_MS) {
      state.refusalReported = true;
      this.#liveError(state, error);
    }
    const { token } = state;
    const timer: unknown = setTimeout(() => {
      if (state.closed || this.#closed || state.token !== token) return;
      this.#retireLive(state);
      this.#startLive(state, true, true);
    }, LIVE_REFUSAL_RETRY_MS);
    (timer as { unref?: () => void }).unref?.();
  }
  /** One that still waits for a window slot keeps its place: no owner knows it yet. */
  #restartLives(): void {
    for (const state of [...this.#live].filter((live) => live.waiter === null)) {
      if (!this.#live.has(state)) continue; // Ended by a consumer's callback meanwhile.
      this.#retireLive(state);
      this.#startLive(state, true);
    }
  }
  #liveError(state: ClientLiveState, error: unknown, version: number | null = null): void {
    this.#queueLive(state, {
      kind: "error",
      error: error instanceof Error ? error : new Error(String(error)),
      version,
      token: state.token,
    });
  }
  #deliverLive(
    state: ClientLiveState,
    result: ClientResult,
    version: number,
    delivery: LiveDeliveryInfo,
  ): void {
    this.#queueLive(state, { kind: "result", result, version, delivery, token: state.token });
  }
  /** The key changes that `job` shows and the last installed result did not. */
  #keysOf(
    state: ClientLiveState,
    { delivery, token }: Extract<QueuedLiveDelivery, { kind: "result" }>,
  ): ToldKeys | Promise<ToldKeys> {
    if (state.keysThrough === null) return ToldKeys.none;
    return this.keyHistory.between(
      state.keysThrough,
      delivery.keysThrough,
      () => !state.closed && state.token === token,
    );
  }
  #queueLive(state: ClientLiveState, job: QueuedLiveDelivery): void {
    if (state.closed || job.token !== state.token) return;
    if (state.delivering) {
      state.queued = job;
      return;
    }
    const generation = this.#generation;
    state.delivering = true;
    let accepted = false;
    void Promise.resolve()
      .then(() => {
        if (state.closed || job.token !== state.token) return;
        if (job.kind === "error") return state.options.onError(job.error);
        const { result, version, delivery, token } = job;
        const deliver = async (keys: ToldKeys): Promise<void> => {
          if (state.closed || token !== state.token) return;
          keys.hold();
          try {
            await state.options.onResult(result, version, generation, {
              ...delivery,
              keys,
              install: () => {
                if (token === state.token) state.keysThrough = delivery.keysThrough;
              },
            });
          } finally {
            keys.release();
          }
        };
        // Without a wait where the changes are here: results of one commit show in one turn.
        const keys = this.#keysOf(state, job);
        return keys instanceof ToldKeys ? deliver(keys) : keys.then(deliver);
      })
      .then(
        () => {
          accepted = job.kind === "result";
        },
        (error: unknown) => {
          // A failed error listener is isolated; it must not recursively enqueue another error.
          if (job.kind !== "result" || state.closed || state.token !== job.token) return;
          // Never sent again: this error tells that they are missing.
          if (error instanceof MemoryAdmissionError && error.label === KEY_CHANGES_LABEL)
            state.keysThrough = job.delivery.keysThrough;
          this.#liveError(state, error);
        },
      )
      .finally(() => {
        state.delivering = false;
        if (
          job.version !== null &&
          !state.closed &&
          job.token === state.token &&
          generation === this.#generation &&
          !state.pendingRestart
        )
          this.#port?.postMessage({
            t: "liveAck",
            target: state.seq,
            version: job.version,
            accepted,
          });
        if (state.pendingRestart) {
          state.pendingRestart = false;
          if (!state.closed && !this.#closed && this.#live.has(state)) {
            this.#retireLive(state);
            this.#startLive(state, true);
          }
          return;
        }
        const queued = state.queued;
        state.queued = null;
        if (!state.closed && queued?.token === state.token) this.#queueLive(state, queued);
      });
  }

  // ---- requests ----

  query(
    sql: string,
    params: readonly WireValue[] = [],
    options: {
      readonly session?: number;
      readonly windowBytes?: number;
      readonly wantRows?: boolean;
      readonly signal?: AbortSignal;
      readonly mutation?: boolean;
    } = {},
  ): Promise<ClientResult> {
    return this.#request(
      {
        t: "statement",
        session: options.session ?? 0,
        text: sql,
        prepared: null,
        knownColumnsVersion: -1,
        params,
        result: {
          windowBytes: options.windowBytes ?? DEFAULT_RESULT_WINDOW_BYTES,
          frameRows: null,
          wantRows: options.wantRows ?? true,
          buffered: true,
        },
      },
      null,
      options,
    ).promise;
  }

  prepare(sql: string, options: ProtocolCallOptions = {}): Promise<PreparedInfo> {
    return this.prepareTask(sql, undefined, options).promise;
  }

  /** Same opaque request, with scoped metadata and terminal-aware cancellation. */
  prepareTask(
    sql: string,
    session?: number,
    options: ProtocolCallOptions = {},
  ): {
    readonly seq: number;
    readonly promise: Promise<PreparedInfo>;
    readonly retired: Promise<void>;
  } {
    const id = ++this.#prepared;
    const task = this.#request(
      {
        t: "prepare",
        id,
        text: sql,
        ...(session === undefined ? {} : { session }),
      },
      null,
      options,
    );
    return {
      seq: task.seq,
      retired: task.retired,
      promise: task.promise.then((result) => ({
        id,
        columns: result.columns,
        parameters: result.parameters ?? [],
        catalogVersion: result.summary.catalogVersion,
      })),
    };
  }

  /** Releases a connection-scoped prepared handle. It cannot survive a reconnect. */
  unprepare(id: number): void {
    this.#preparedKinds.delete(id);
    this.#preparedColumns.delete(id);
    if (this.#closed) return;
    // Defer until prior requests using the handle have finished: the owner releases a handle at
    // once, while an execution may still wait behind its session. A reconnect drops it with the
    // handle.
    const uses = new Set<number>();
    for (const pending of this.#pending.values())
      if ((pending.body as { prepared?: unknown }).prepared === id) uses.add(pending.seq);
    if (uses.size > 0) this.#heldReleases.set(id, uses);
    else this.#queueUnprepare(id);
  }

  /** Posts a prepared handle's release behind every request queued before it. */
  #queueUnprepare(id: number): void {
    this.#outbox.push({
      pending: null,
      post: (port) => {
        port.postMessage({ t: "unprepare", id });
      },
    });
    this.#pump();
  }

  /** Prepared handles released while requests issued before still use them: id → their seqs. */
  readonly #heldReleases = new Map<number, Set<number>>();

  execute(
    id: number,
    params: readonly WireValue[] = [],
    session = 0,
    knownColumnsVersion = -1,
    options: ProtocolCallOptions = {},
  ): Promise<ClientResult> {
    return this.#request(
      {
        t: "statement",
        session,
        text: null,
        prepared: id,
        knownColumnsVersion,
        params,
        result: {
          windowBytes: DEFAULT_RESULT_WINDOW_BYTES,
          frameRows: null,
          wantRows: true,
          buffered: true,
        },
      },
      null,
      options,
    ).promise;
  }

  begin(
    session: number,
    readOnly = false,
    options: ProtocolCallOptions = {},
  ): Promise<ClientResult> {
    return this.#request({ t: "begin", session, readOnly }, null, options).promise;
  }

  commit(session: number, options: ProtocolCallOptions = {}): Promise<ClientResult> {
    return this.#request({ t: "commit", session }, null, { ...options, mutation: true }).promise;
  }

  rollback(session: number, options: ProtocolCallOptions = {}): Promise<ClientResult> {
    return this.#request({ t: "rollback", session }, null, options).promise;
  }

  /** An ended callback never reuses its positive session id. Forget local recovery state
   * only after all non-abandoned requests/cursors settled; abandoned mutations still collecting
   * late replies (or forced error-path retirement) defer full cleanup via `#retiredSessions`
   * without re-inserting `#sessions`. */
  retireSession(session: number, options?: { readonly force?: boolean }): void {
    if (!Number.isSafeInteger(session) || session <= 0)
      throw new TypeError("Only a callback session may retire");
    let hasRemaining = false;
    for (const pending of this.#pending.values()) {
      if (pending.session !== session) continue;
      if (!pending.abandoned && options?.force !== true)
        throw new TypeError("A callback session still has pending requests");
      hasRemaining = true;
    }
    this.#sessions.delete(session);
    this.#lostCauses.delete(session);
    for (const queue of [...(this.#heldBy.get(session) ?? [])]) this.#unhold(queue);
    if (hasRemaining) this.#retiredSessions.add(session);
    else this.#retiredSessions.delete(session);
    queueMicrotask(() => this.onActivity?.());
  }

  #snapshotClient: SnapshotClient | undefined;
  #snapshots(): SnapshotClient {
    return (this.#snapshotClient ??= new SnapshotClient(
      async (op, args, signal) => {
        signal?.throwIfAborted();
        const { seq, promise } = this.#request(
          { t: "admin", op, args },
          null,
          op === "snapshotImportFinish" ? { mutation: true } : {},
        );
        const abort = () => this.cancel(seq);
        ownedOrNone(signal)?.addEventListener("abort", abort, { once: true });
        if (signal?.aborted) abort();
        try {
          return (await promise).value;
        } catch (error) {
          // Ended by the caller's cancellation (refused as cancelled, or its transfer closed by
          // it): the caller gets the signal's reason, as `fetch` does (owner/errors.ts).
          if (
            signal?.aborted &&
            (error instanceof CancelledError || (error as Error | null)?.name === "AbortError")
          )
            throw signal.reason;
          throw error;
        } finally {
          ownedOrNone(signal)?.removeEventListener("abort", abort);
        }
      },
      () => {
        this.#cursors++;
        this.onActivity?.();
        return () => {
          this.#cursors--;
          this.onActivity?.();
        };
      },
    ));
  }
  exportSnapshot(options?: SnapshotExportOptions): Promise<Uint8Array> {
    return this.#snapshots().exportSnapshot(options);
  }
  exportSnapshotStream(options?: SnapshotExportOptions): AsyncGenerator<Uint8Array, void, void> {
    return this.#snapshots().exportSnapshotStream(options);
  }
  importSnapshot(bytes: Uint8Array, options?: SnapshotImportOptions): Promise<void> {
    return this.#snapshots().importSnapshot(bytes, options);
  }
  importSnapshotStream(
    source: AsyncIterable<Uint8Array>,
    options?: SnapshotImportOptions,
  ): Promise<void> {
    return this.#snapshots().importSnapshotStream(source, options);
  }

  /** Sends a request and returns its seq with its promise (for cancellation and retries in tests). */
  send(body: Body, options: ProtocolCallOptions = {}): ProtocolTask {
    return this.#request(body, null, options);
  }

  /** A cursor: frames released as they are taken. */
  cursor(
    sql: string,
    params: readonly WireValue[] = [],
    options: {
      readonly windowBytes?: number;
      readonly session?: number;
      readonly frameRows?: number;
      readonly queryOnly?: boolean;
      readonly prepared?: number;
      readonly onClose?: () => void;
    } = {},
  ): OrdinaryCursor {
    const queue = new CursorQueue();
    const session = options.session ?? 0;
    const { seq, promise } = this.#request(
      {
        t: "statement",
        session,
        text: sql,
        prepared: options.prepared ?? null,
        ...(options.queryOnly === undefined ? {} : { queryOnly: options.queryOnly }),
        knownColumnsVersion: -1,
        params,
        result: {
          windowBytes: options.windowBytes ?? DEFAULT_RESULT_WINDOW_BYTES,
          frameRows: options.frameRows ?? null,
          wantRows: true,
        },
      },
      queue,
    );
    queue.seq = seq;
    // A callback session is a transaction: its cursor holds it from the start (#heldBy). So does a
    // session-0 cursor that will run inside a transaction, as far as this client knows.
    if (seq >= 0 && (session > 0 || this.#session0InTransactionAt(seq))) this.#hold(queue, session);
    const done = promise.then((result) => result.summary);
    done.catch(() => {
      this.#unhold(queue);
    });
    const window = options.windowBytes ?? DEFAULT_RESULT_WINDOW_BYTES;
    const stop = () => {
      this.#unhold(queue);
      if (queue.stopped) return;
      queue.stopped = true;
      const last = queue.frames.takeAll().at(-1);
      // When an AbortSignal cancel already went out, `cancel(seq, true)` is suppressed so the
      // abort is not downgraded to a clean close; release any unread frames already buffered here
      // so the owner does not retain their `stream.posted` records indefinitely.
      if (last !== undefined && this.#pending.get(seq)?.cancelRequested === true) {
        this.#queueRelease(seq, last.sequence, window, window);
      }
      this.cancel(seq, true);
      queue.dictionaries = new StreamDictionaries();
      queue.wake?.();
      options.onClose?.();
    };
    queue.close = stop;
    const release = (frame: FramePayload) => {
      this.#queueRelease(seq, frame.sequence, payloadBytes(frame), window);
    };
    const frames: AsyncIterableIterator<FramePayload> = {
      [Symbol.asyncIterator]() {
        return this;
      },
      next: async (): Promise<IteratorResult<FramePayload>> => {
        for (;;) {
          if (queue.stopped) return { value: undefined, done: true };
          const frame = queue.frames.take();
          if (frame !== undefined) {
            release(frame);
            return { value: frame, done: false };
          }
          if (queue.error !== null) {
            this.#unhold(queue);
            throw queue.error instanceof SessionLostError && this.#replaced !== null
              ? this.#replaced
              : queue.error;
          }
          if (queue.done !== null) {
            // Read to its end: its caller is done with it.
            this.#unhold(queue);
            return { value: undefined, done: true };
          }
          await new Promise<void>((resolve) => {
            queue.wake = resolve;
          });
        }
      },
      return: async () => {
        stop();
        await done.catch(() => undefined);
        return { value: undefined, done: true };
      },
    };
    return {
      seq,
      frames,
      columns: queue.columns,
      done,
      snapshotDictionaries: () => queue.dictionaries.snapshot(),
      close: stop,
    };
  }

  /**
   * Whether a session-0 request issued now as `seq` runs inside a transaction, as far as this
   * client knows: the session's state, then the BEGIN, COMMIT and ROLLBACK still in flight before
   * it, in issue order. If an in-flight BEGIN later fails on the owner, the cursor's first reply
   * without `holdsSession` releases the hold (#heldBy).
   */
  #session0InTransactionAt(seq: number): boolean {
    let open = this.#session0.transaction !== "idle";
    if (this.#session0.unresolvedControl === 0) return open;
    for (const pending of this.#pending.values()) {
      if (pending.session !== 0 || pending.seq >= seq) continue;
      if (pending.kind === "begin") open = true;
      else if (pending.kind === "commit" || pending.kind === "rollback") open = false;
    }
    return open;
  }

  /** Releases every cursor holding `session` issued before `before` (#heldBy). */
  #unholdSession(session: number, before = Number.POSITIVE_INFINITY): void {
    for (const queue of [...(this.#heldBy.get(session) ?? [])])
      if (queue.seq < before) this.#unhold(queue);
  }

  /** `queue` holds `session` until its caller is done with it (#heldBy). */
  #hold(queue: CursorQueue, session: number): void {
    if (queue.released || queue.holds !== null || this.#closed) return;
    queue.holds = session;
    let held = this.#heldBy.get(session);
    if (held === undefined) this.#heldBy.set(session, (held = new Set()));
    held.add(queue);
  }

  /** `queue`'s caller is done with it: it holds nothing from now on (#heldBy). */
  #unhold(queue: CursorQueue): void {
    queue.released = true;
    const session = queue.holds;
    if (session === null) return;
    queue.holds = null;
    const held = this.#heldBy.get(session);
    if (held === undefined) return;
    held.delete(queue);
    if (held.size === 0) this.#heldBy.delete(session);
  }

  /**
   * Counts a read-only cursor resolved in the sequencer's watermark (`resolvedThrough`) once its
   * frames reach its caller, before its terminal reply. The watermark bounds what the owner's
   * ledger must keep for retries (format/ledger.ts), and such a cursor needs nothing kept: it is
   * never resent (a reconnect fails it with SessionLostError, #resendPending), and a read records
   * no outcome a retry could ask for. Held unresolved, the one open cursor of a loop that runs a
   * statement per frame pinned the watermark, and the 256th statement found the window full.
   * Concurrent requests stay bounded: `#pending` still counts the cursor (`MAX_OUTSTANDING_REQUESTS`).
   */
  #releaseWatermark(pending: Pending): void {
    if (pending.watermarkReleased || !pending.handedOut || !readOnly(pending.body)) return;
    pending.watermarkReleased = true;
    this.#sequencer.resolve(pending.seq);
    if (!this.#closed) this.#drainWindowWaiters();
  }

  cancel(seq: number, close = false): void {
    if (seq < 0) return; // Refused before a sequence was allocated.
    const pending = this.#pending.get(seq);
    // An abort already requested stands: a later close (`break`, `close()`, a ROLLBACK) never
    // turns it into a clean close, here or at the owner.
    if (close && pending?.cancelRequested === true) return;
    if (pending && !close) pending.cancelRequested = true;
    if (pending !== undefined && !pending.sent) {
      if (!close) this.#fail(pending, new CancelledError());
      else {
        this.#settle(seq);
        const summary: StatementSummary = {
          ...emptySummary(),
          closedEarly: true,
          transaction:
            pending.session === 0
              ? this.#session0.transaction
              : pending.session === null
                ? "idle"
                : (this.#sessions.get(pending.session) ?? "idle"),
        };
        if (pending.cursor) {
          pending.cursor.done = summary;
          pending.cursor.resolveColumns([]);
          pending.cursor.wake?.();
        }
        pending.resolve(makeResult([], [], summary, pending.dictionaries));
      }
      return;
    }
    if (this.connected) this.#port?.postMessage({ t: "cancel", target: seq, close });
  }

  /** Facade adapter for an already-issued task. The SAME pending request owns its listener. */
  attachSignal(seq: number, signal: AbortSignal): void {
    const pending = this.#pending.get(seq);
    if (pending) this.#bindSignal(pending, signal);
  }

  #bindSignal(pending: Pending, signal: AbortSignal): void {
    if (pending.signal && pending.signal !== signal)
      throw new TypeError("A request already has a different cancellation signal");
    if (pending.cancelCleanup) return;
    pending.signal = signal;
    const abort = () => {
      if (this.#pending.has(pending.seq)) this.cancel(pending.seq);
    };
    // Look up the owned signal once so removal always targets the same signal.
    const owned = ownedSignal(signal);
    owned.addEventListener("abort", abort, { once: true });
    pending.cancelCleanup = () => {
      owned.removeEventListener("abort", abort);
    };
    if (signal.aborted) abort();
  }

  /**
   * Declares the liveness lock held, or about to be released (protocol.ts `liveness`). Remembered:
   * a held lock is announced again on every new connection, before its resends.
   */
  liveness(held: boolean): void {
    this.#livenessHeld = held;
    if (this.connected) this.#port?.postMessage({ t: "liveness", held });
    if (held && this.#livenessWaiter !== null) {
      this.#livenessWaiter = null;
      this.#pump();
    }
  }

  /** What `body` does to its session's transaction (sequence.ts "Statement kinds"). */
  #kindOf(body: Body): StatementKind | null {
    switch (body.t) {
      case "begin":
      case "commit":
      case "rollback":
        return body.t;
      case "write":
        return "other";
      case "statement":
        // Prepared: the owner's front end said; an id it never answered for is unknown.
        if (body.text === null)
          return body.prepared === null
            ? "unknown"
            : (this.#preparedKinds.get(body.prepared) ?? "unknown");
        return classifyStatementText(body.text);
      default:
        return null;
    }
  }

  #request(
    body: Body,
    cursor: CursorQueue | null = null,
    options: RequestOptions = {},
    dequeued = false,
  ): ProtocolTask {
    // Read once: a getter runs caller code that may close this client, so a second read could
    // attach a listener on a signal that nothing later removes.
    const signal = options.signal;
    const transfer =
      options.transfer !== undefined && options.transfer.length > 0 ? [...options.transfer] : null;
    if (signal?.aborted) return this.#refuse(new CancelledError(), cursor, signal.reason);
    if (this.#replaced !== null) return this.#refuse(this.#replaced, cursor);
    if (this.#superseded !== null) return this.#refuse(this.#superseded, cursor);
    if (this.#closed) return this.#refuse(new ClientClosedError(), cursor);
    if (this.#refusal instanceof StoreQuotaError && this.onRequestWhileFull?.() === true) {
      this.#unreachable = null;
      this.#refusal = null;
    }
    if (this.#unreachable !== null) {
      // Gave up on reaching an owner: never sent, so nothing takes effect. Still activity: the
      // connector tries to connect again.
      const refused = this.#refuse(this.#unreachableError(this.#unreachable), cursor);
      this.onActivity?.();
      return refused;
    }
    const session = "session" in body ? (body.session ?? null) : null;
    // A queryOnly statement is never control or a write, whatever its text says: the owner refuses
    // it before execution unless it plans as a query.
    const kind = readOnly(body) ? "other" : this.#kindOf(body);
    const control = kind !== null && kind !== "other";
    // Never sent, so nothing took effect: on the new owner it would run outside the lost
    // transaction (autocommit). Only an explicit end (ROLLBACK, ABORT) goes through, and the
    // session stays lost until the owner's reply confirms it.
    if (session !== null && this.#isLost(session) && kind !== "rollback")
      return this.#refuse(new SessionLostError("transaction", undefined, "none"), cursor);
    // A cursor its caller has not closed holds the session's transaction (#heldBy). A rollback
    // ends that transaction, and with it the cursor: it is closed first, so its cancel reaches the
    // owner before the rollback, which then never waits for the cursor's caller. SQL ROLLBACK in
    // a callback transaction is refused by the owner (the callback owns its boundary): it is not
    // a rollback here.
    const rollback = kind === "rollback" && (body.t === "rollback" || session === 0);
    if (session !== null && this.#heldBy.has(session)) {
      if (!rollback) return this.#refuse(new TypeError(CURSOR_HOLDS_SESSION_MESSAGE), cursor);
      for (const queue of [...(this.#heldBy.get(session) ?? [])]) queue.close();
    }
    if (
      (body.t === "statement" && body.text !== null) ||
      body.t === "prepare" ||
      body.t === "subscribe"
    ) {
      try {
        assertSqlArgs(body.text);
      } catch (error) {
        return this.#refuse(error instanceof Error ? error : new TypeError(String(error)), cursor);
      }
    }
    this.#releaseAdministration();
    const maxOutstanding = this.#sequencer.maxOutstanding;
    const blocking = this.#pending.get(this.#sequencer.resolvedThrough + 1);
    const cursorBlocked = blocking !== undefined && blocking.cursor !== null;
    const restarting = options.live?.restarting === true;
    const totalInFlight = this.pendingCount;
    const passesCursors = this.#passesCursors(session, body);
    // Looked up only where it can matter: a transaction's every statement comes through here.
    const ownPlace =
      passesCursors &&
      (totalInFlight >= maxOutstanding ||
        this.#sequencer.remainingWindow <= WINDOW_PRIORITY_HEADROOM) &&
      this.#ownPlace(session);
    const limited = !restarting && !dequeued && !ownPlace && body.t !== "rollback";
    if (totalInFlight >= maxOutstanding && limited) {
      const hasCursor =
        cursor !== null ||
        (!passesCursors && [...this.#pending.values()].some((pending) => pending.cursor !== null));
      const maxQueued = hasCursor
        ? maxOutstanding
        : Math.max(maxOutstanding, MAX_NON_CURSOR_WINDOW_WAITERS);
      if (totalInFlight >= maxQueued) return this.#refuse(windowFull(), cursor);
    }
    const priority =
      cursor !== null ||
      (session !== null && session > 0 && body.t !== "begin") ||
      kind === "rollback" ||
      kind === "commit";
    // Requests on one session run in issue order (protocol.ts). A COMMIT or ROLLBACK of session 0
    // must not pass that session's queued statements: they would run after the transaction ended,
    // each committing on its own. They keep their order and go ahead of it with its priority.
    const behindWaiters =
      !dequeued &&
      session === 0 &&
      (kind === "rollback" || kind === "commit") &&
      this.#prioritizeDefaultSessionWaiters();
    const needsWindowWait =
      behindWaiters ||
      (!ownPlace &&
        (!this.#sequencer.canIssue ||
          (!priority &&
            !cursorBlocked &&
            this.#sequencer.remainingWindow <= WINDOW_PRIORITY_HEADROOM)));
    // A dequeued request has waited its turn, and the drain found room for it.
    if (needsWindowWait && !dequeued) {
      if (
        !this.#sequencer.canIssue &&
        ((cursorBlocked && !restarting && !passesCursors) || cursor !== null)
      )
        return this.#refuse(windowFull(), cursor);
      if (cursor === null) {
        const task = this.#enqueueWindowWaiter(body, options, signal, transfer, priority);
        // The statements moved ahead of it may use the slots kept for priority requests now.
        if (behindWaiters) this.#drainWindowWaiters();
        return task;
      }
    }
    const seq = this.#sequencer.issue(ownPlace);
    if (seq === null) return this.#refuse(windowFull(), cursor);
    // A request that may open, end or change a transaction never means the same on a fresh
    // connection: it is never resendable, so a new owner refuses it rather than running it.
    const resendable = !control && isResendable(body, this.#session0);
    const { promise, retired, resolve, reject, retire } = outcome();
    const pending: Pending = {
      seq,
      sentAtMs: this.#now(),
      generation: this.#generation,
      resendable,
      body,
      kind,
      control,
      session,
      columns: null,
      columnsFromServer: false,
      sentKnownColumnsVersion: -1,
      frames: [],
      dictionaries: new StreamDictionaries(),
      handedOut: false,
      watermarkReleased: false,
      reissued: null,
      sent: false,
      sentOn: 0,
      cursor,
      signal: undefined,
      mutation: body.t === "write" || kind === "commit",
      livenessAttempted: false,
      cancelCleanup: null,
      cancelRequested: false,
      abandoned: false,
      transfer,
      bodyTransferred: false,
      owned: options.owned === true,
      resolve,
      reject,
      retire,
    };
    if (control && session === 0) this.#session0.unresolvedControl++;
    // Silence is counted from when requests came into flight, not from an idle stretch before.
    if (this.#pending.size === 0) this.#lastHeardAt = performance.now();
    this.#pending.set(seq, pending);
    const { live } = options;
    if (live !== undefined) {
      live.seq = seq;
      live.generation = this.#generation;
      this.#liveBySeq.set(seq, live);
    }
    if (cursor !== null) {
      cursor.dictionaries = pending.dictionaries;
      this.#cursors++;
      const closeCursor = () => {
        this.#cursors--;
        this.onActivity?.();
      };
      promise.then(closeCursor, closeCursor);
    }
    // Registered before reading caller options: a getter runs caller code that may release a
    // prepared handle this request uses (held behind it, since it is pending) or close the client
    // (which settles it).
    if ((body.t === "statement" && (kind === "other" || kind === "unknown")) || body.t === "admin")
      pending.mutation = options.mutation === true && !readOnly(body);
    if (this.#pending.get(seq) !== pending)
      return { seq, promise, retired, sent: () => pending.sent };
    if (signal) this.#bindSignal(pending, signal);
    if (this.#pending.has(seq)) this.#send(pending, false);
    this.onActivity?.();
    if (body.t !== "admin") return { seq, promise, retired, sent: () => pending.sent };
    return {
      get seq() {
        return pending.reissued?.seq ?? seq;
      },
      promise,
      retired,
      sent: () => pending.sent,
    };
  }

  /**
   * Whether a request of `session` may go past a full window: the session has a transaction open
   * and nothing of it waits for a reply. What fills the window may be waiting for that very
   * transaction to end (one write transaction runs at a time), so it must always get on, or none
   * of them does (sequence.ts "Rules"). One place each is enough: a session's requests run one
   * after another. With requests of the session queued here, the first of them takes the place
   * (#drainWindowWaiters).
   */
  #ownPlace(session: number | null): boolean {
    if (!this.#hasTransaction(session)) return false;
    for (const pending of this.#pending.values()) if (pending.session === session) return false;
    return true;
  }

  /** Whether the owner's last reply left a transaction open in `session`, failed or not. */
  #hasTransaction(session: number | null): boolean {
    return session !== null && (this.#sessions.get(session) ?? "idle") !== "idle";
  }

  /**
   * Whether a request waits its turn behind an open cursor rather than being refused: one of an
   * open transaction, or a ROLLBACK. The transaction a ROLLBACK ends may still be about to begin
   * (`close()`), and then nobody else would end it.
   */
  #passesCursors(session: number | null, body: Body | null): boolean {
    return body?.t === "rollback" || this.#hasTransaction(session);
  }

  /** The first queued request of a session that has its own place (#ownPlace), if any. */
  #waiterWithOwnPlace(): WindowWaiter | undefined {
    const open = new Set<number>();
    for (const session of this.#sessions.keys()) if (this.#ownPlace(session)) open.add(session);
    if (open.size === 0) return undefined;
    // A session's requests are all in the first queue, or the ones there are the older ones
    // (#prioritizeDefaultSessionWaiters).
    for (const queue of [this.#priorityWaiters, this.#normalWaiters])
      for (const waiter of queue) {
        const session = sessionOf(waiter);
        if (session !== null && open.has(session)) return waiter;
      }
    return undefined;
  }

  /**
   * Makes room in the window while an administration command heads it (`checkIntegrity()`,
   * `compact()`, `reindex()`, `migrate()`, the catalog and the statistics): each is counted
   * resolved although it still runs, as a cursor is (#releaseWatermark). Such a command can run
   * for as long as the store is large, and every other request, a commit too, waited for it once
   * the window behind it was full. Two facts make it safe:
   * - The owner keeps no outcome for it (owner/outcomes.ts), so nothing is lost with its place.
   * - The owner admits it as it arrives (owner/server.ts `#request`), before any later request can
   *   carry a watermark past it: it is session-free, and never sent again (#resendPending). A
   *   request that waits there, for its session's turn or as a resend for its first run, would be
   *   dropped as `stale` instead, so no statement is released here.
   */
  #releaseAdministration(): void {
    while (this.#sequencer.remainingWindow <= WINDOW_PRIORITY_HEADROOM) {
      const head = this.#pending.get(this.#sequencer.resolvedThrough + 1);
      if (
        head?.sentOn !== this.#generation ||
        !isAdministration(head.body) ||
        this.#releasedAdministration >= MAX_RELEASED_ADMINISTRATION
      )
        return;
      head.watermarkReleased = true;
      this.#releasedAdministration++;
      this.#sequencer.resolve(head.seq);
    }
  }

  /**
   * Asks for an administration read again on a new connection, under a new sequence. It changed
   * nothing, so it means the same there (sequence.ts "Resendable"). Its caller keeps its promise.
   */
  #reissue(pending: Pending): void {
    this.#forget(pending);
    this.#sequencer.resolve(pending.seq);
    const task = this.#enqueueWindowWaiter(pending.body, {}, pending.signal, null, false);
    pending.reissued = task;
    task.promise.then(pending.resolve, pending.reject);
    void task.retired.then(pending.retire);
  }

  /** Takes `pending` off the requests that wait for a reply, and its listener off its signal. */
  #forget(pending: Pending): void {
    this.#pending.delete(pending.seq);
    if (pending.watermarkReleased && pending.body.t === "admin") this.#releasedAdministration--;
    pending.cancelCleanup?.();
    pending.cancelCleanup = null;
  }

  /** Queues `pending` behind every request issued before it (`#outbox`), and sends what it can. */
  #send(pending: Pending, retry: boolean): void {
    this.#outbox.push({ pending, retry });
    this.#pump();
  }

  /**
   * The one sender: posts the queued requests in issue order while the connection is ready (its
   * welcome came and the drain ran). Not reentrant: a request issued while it posts (a parameter
   * getter during the message's copy, a callback) waits in the queue behind the others.
   */
  #pump(): void {
    if (this.#pumping) return;
    this.#pumping = true;
    try {
      while (this.#outbox.length > 0 && this.#ready()) {
        const next = this.#outbox[0];
        if (next === undefined) break;
        if (next.pending === null) {
          this.#outbox.shift();
          if (this.#port !== null) next.post(this.#port);
          continue;
        }
        // Settled meanwhile (cancelled before it was sent, the client closed): not sent.
        if (this.#pending.get(next.pending.seq) !== next.pending) {
          this.#outbox.shift();
          if (this.#livenessWaiter === next.pending) this.#livenessWaiter = null;
          continue;
        }
        // Protocol contract (protocol.ts "Liveness"): opening a transaction or cursor pins a
        // snapshot and waits for the liveness lock so a tab crash releases the slot at once.
        if (
          this.ensureLiveness !== null &&
          !this.#livenessHeld &&
          !next.pending.livenessAttempted &&
          (next.pending.cursor !== null ||
            next.pending.kind === "begin" ||
            (next.pending.kind === "unknown" && !readOnly(next.pending.body)))
        ) {
          const waiter = next.pending;
          if (this.#livenessWaiter !== waiter) {
            this.#livenessWaiter = waiter;
            const resume = () => {
              waiter.livenessAttempted = true;
              if (this.#livenessWaiter === waiter) this.#livenessWaiter = null;
              this.#pump();
            };
            void this.ensureLiveness().then(resume, resume);
          }
          return;
        }
        this.#outbox.shift();
        this.#post(next.pending, next.retry);
      }
    } finally {
      this.#pumping = false;
    }
  }

  /** Requests may go now: a port whose welcome came, after the drain of the earlier requests. */
  #ready(): boolean {
    return this.#port !== null && this.#welcome === null && this.#drained;
  }

  #post(pending: Pending, retry: boolean): void {
    // Skip requests cancelled before they were ever sent (no effect). Check the signal directly
    // too, not only via its listener, in case an earlier listener stopped the abort event.
    if (!pending.sent && (pending.cancelRequested || pending.signal?.aborted === true)) {
      this.cancel(pending.seq);
      return;
    }
    const port = this.#port;
    if (port === null) return;
    // First sent now: it belongs to this connection (generation 0 means none was ever open).
    if (!pending.sent) pending.generation = this.#generation;
    pending.sent = true;
    pending.sentOn = this.#generation;
    const releases = this.#takeReleases();
    let body = pending.body;
    const resendable = pending.resendable;
    if (retry && pending.bodyTransferred && body.t === "write") {
      // Only non-resendable (in-transaction) writes transfer buffers; on reconnect the server
      // answers from the ledger or reports SessionLostError without reading `columns`.
      body = { ...body, names: [], columns: [], rowCount: 0 };
    }
    pending.sentKnownColumnsVersion = -1;
    if (
      !retry &&
      pending.columns === null &&
      body.t === "statement" &&
      body.text !== null &&
      body.text.length <= MAX_CACHED_TEXT_SQL_LENGTH &&
      body.prepared === null &&
      body.session === 0 &&
      body.knownColumnsVersion === -1
    ) {
      const cached = this.#textColumns.get(body.text);
      if (cached?.catalogVersion === this.#textColumnsCatalog) {
        pending.columns = cached.columns;
        pending.sentKnownColumnsVersion = cached.catalogVersion;
        body = { ...body, knownColumnsVersion: cached.catalogVersion };
      }
    } else if (
      !retry &&
      pending.columns === null &&
      body.t === "statement" &&
      body.prepared !== null &&
      body.knownColumnsVersion === -1
    ) {
      const cached = this.#preparedColumns.get(body.prepared);
      if (cached !== undefined) {
        pending.columns = cached.columns;
        pending.sentKnownColumnsVersion = cached.catalogVersion;
        body = { ...body, knownColumnsVersion: cached.catalogVersion };
      }
    }
    const cancelled = retry && (pending.cancelRequested || pending.signal?.aborted === true);
    const { unresolved } = this.#sequencer;
    const message = {
      ...body,
      ...(releases === null ? {} : { releases }),
      ...(cancelled ? { cancelled: true } : {}),
      seq: pending.seq,
      sentAtMs: pending.sentAtMs,
      resolvedThrough: this.#sequencer.resolvedThrough,
      ...(unresolved === null ? {} : { unresolved }),
      live: this.#livenessHeld,
      resendable,
      retry,
      generation: pending.generation,
    };
    // Transfer buffers zero-copy only when the request is not resendable (inside an explicit
    // transaction): autocommit writes (`resendable: true`) must keep `pending.body` intact so a
    // reconnect before owner admission can transparently resend the full write exactly once.
    // An owned body is posted as owned: an in-process port then skips its copy. The message is a
    // new object over the body, which neither side changes; a moved transfer is never read again
    // here (`bodyTransferred`).
    const transfer = !retry && !pending.resendable ? pending.transfer : null;
    if (transfer !== null && transfer.length > 0) {
      if (pending.owned) postOwnedMessage(port, message, transfer);
      else port.postMessage(message, transfer);
      pending.transfer = null;
      pending.bodyTransferred = true;
    } else if (pending.owned) {
      postOwnedMessage(port, message);
    } else {
      port.postMessage(message);
    }
    if (
      !cancelled &&
      (pending.cancelRequested || pending.signal?.aborted) &&
      this.#pending.has(pending.seq)
    )
      this.cancel(pending.seq);
  }

  /**
   * The owner did not start this request (`Held`), or never got it (`StepDown.through`). One first
   * sent to it counts as never sent and goes to the next owner as new; an earlier owner may have run
   * a resent one, which stays a resend.
   */
  #unsend(pending: Pending): void {
    if (pending.sentOn !== this.#generation || pending.generation !== this.#generation) return;
    pending.sent = false;
    pending.sentOn = 0;
    if (pending.cancelRequested || pending.signal?.aborted === true) {
      this.cancel(pending.seq);
    } else if (pending.bodyTransferred) {
      // Its buffers went to that owner. It belongs to a transaction, which cannot go on without it.
      if (pending.session !== null) this.#addCause(pending.session, pending.seq);
      this.#fail(pending, new SessionLostError("transaction", pending.seq, "none"));
    }
  }

  // ---- releases ----

  /**
   * Queues the release of `target`'s frames through `through`. It rides on the next request; with
   * none within `RELEASE_DELAY_MS`, or once the unreleased bytes reach half the window, it goes
   * alone.
   */
  #queueRelease(target: number, through: number, bytes: number, window: number): void {
    if (this.#closed) return;
    const queued = this.#releases.get(target);
    const next = {
      through: Math.max(queued?.through ?? -1, through),
      bytes: (queued?.bytes ?? 0) + bytes,
    };
    this.#releases.set(target, next);
    if (next.bytes * 2 >= window) {
      this.#flushReleases();
      return;
    }
    if (this.#releaseTimer === null) {
      const timer = setTimeout(() => {
        this.#releaseTimer = null;
        this.#flushReleases();
      }, RELEASE_DELAY_MS);
      (timer as { unref?: () => void }).unref?.();
      this.#releaseTimer = timer;
    }
  }

  #clearReleases(): void {
    if (this.#releaseTimer !== null) clearTimeout(this.#releaseTimer);
    this.#releaseTimer = null;
    this.#releases.clear();
  }

  #takeReleases(): Array<{ target: number; through: number }> | null {
    if (this.#releases.size === 0) return null;
    // Keep any armed release timer rather than cancelling and re-arming on every piggybacked
    // request; when it fires with nothing queued it simply clears itself.
    const releases = [...this.#releases].map(([target, { through }]) => ({ target, through }));
    this.#releases.clear();
    return releases;
  }

  #flushReleases(): void {
    for (const release of this.#takeReleases() ?? [])
      this.#port?.postMessage({ t: "release", target: release.target, through: release.through });
  }

  #settle(seq: number): void {
    const pending = this.#pending.get(seq);
    if (pending === undefined) return;
    this.#forget(pending);
    if (pending.session !== null && this.#retiredSessions.has(pending.session)) {
      let remaining = false;
      for (const other of this.#pending.values())
        if (other.session === pending.session) {
          remaining = true;
          break;
        }
      if (!remaining) this.#retiredSessions.delete(pending.session);
    }
    // Remove a settled request from the outbox now rather than waiting for the next pump: a
    // disconnected client may never pump again, and the entry retains the request body and signal.
    if (!pending.sent) {
      const at = this.#outbox.findIndex((entry) => entry.pending === pending);
      if (at >= 0) this.#outbox.splice(at, 1);
    }
    const unblocked = this.#livenessWaiter === pending;
    if (unblocked) this.#livenessWaiter = null;
    pending.transfer = null;
    for (const [id, uses] of this.#heldReleases)
      if (uses.delete(seq) && uses.size === 0) {
        this.#heldReleases.delete(id);
        if (!this.#closed) this.#queueUnprepare(id);
      }
    this.#sequencer.resolve(seq);
    if (pending.control && pending.session === 0) this.#session0.unresolvedControl--;
    pending.retire();
    if (!this.#closed) this.#drainWindowWaiters();
    if (unblocked && !this.#closed) this.#pump();
    queueMicrotask(() => this.onActivity?.());
  }

  /**
   * Queues a non-cursor request locally while the window is full (sequence.ts "Rules": beyond the
   * window, the client queues locally). Reserving `WINDOW_PRIORITY_HEADROOM` places keeps
   * standalone requests from starving an open transaction's statements, COMMIT, or ROLLBACK, and
   * each open transaction has a place of its own besides (#ownPlace).
   */
  #enqueueWindowWaiter(
    body: Body,
    options: RequestOptions,
    signal: AbortSignal | undefined,
    transfer: Transferable[] | null,
    priority: boolean,
  ): ProtocolTask {
    const { promise, retired, resolve, reject, retire } = outcome();
    let promoted: ProtocolTask | null = null;
    const queue = priority ? this.#priorityWaiters : this.#normalWaiters;
    const waiter: WindowWaiter = {
      body,
      options,
      transfer,
      resolve,
      reject,
      retire,
      onPromoted: (task) => {
        promoted = task;
      },
      cleanup: null,
      queue,
    };
    if (options.live !== undefined) options.live.waiter = waiter;
    if (signal !== undefined) {
      const onAbort = () => {
        this.#withdrawWaiter(waiter, signal.reason);
      };
      ownedOrNone(signal)?.addEventListener("abort", onAbort, { once: true });
      waiter.cleanup = () => {
        ownedOrNone(signal)?.removeEventListener("abort", onAbort);
      };
    }
    queue.add(waiter);
    this.onActivity?.();
    return {
      get seq() {
        return promoted === null ? -1 : promoted.seq;
      },
      promise,
      retired,
      sent: () => (promoted === null ? false : promoted.sent()),
    };
  }

  /**
   * Gives up the BEGIN of `session` if no owner has seen it: it opens nothing, and there is nothing
   * to roll back. False once it was sent. A ROLLBACK sent instead would pass a BEGIN that waits
   * here, end nothing, and leave the transaction that BEGIN then opens to nobody.
   */
  withdrawBegin(session: number): boolean {
    const mine = (body: Body | null) => body?.t === "begin" && body.session === session;
    for (const waiter of this.#normalWaiters)
      if (mine(waiter.body)) {
        this.#withdrawWaiter(waiter, formatted(new ClientClosedError()));
        return true;
      }
    for (const pending of this.#pending.values())
      if (!pending.sent && mine(pending.body)) {
        this.#fail(pending, formatted(new ClientClosedError()));
        return true;
      }
    return false;
  }

  /** Whether `waiter` still waited: it is about to be sent, or never will be. */
  #leaveQueue(waiter: WindowWaiter): boolean {
    if (!waiter.queue.delete(waiter)) return false;
    if (waiter.options.live !== undefined) waiter.options.live.waiter = null;
    return true;
  }

  /** Its caller gave `waiter` up: it is never sent. */
  #withdrawWaiter(waiter: WindowWaiter, reason: unknown): void {
    if (!this.#leaveQueue(waiter)) return;
    this.#dismissWaiter(waiter, reason);
    queueMicrotask(() => this.onActivity?.());
  }

  /** `waiter` keeps neither its request nor a listener on its signal. */
  #clearWaiter(waiter: WindowWaiter): void {
    waiter.body = null;
    waiter.transfer = null;
    waiter.cleanup?.();
    waiter.cleanup = null;
  }

  /** `waiter`, out of its queue, ends without a request. */
  #dismissWaiter(waiter: WindowWaiter, reason: unknown): void {
    this.#clearWaiter(waiter);
    waiter.retire();
    waiter.reject(reason);
  }

  /**
   * Moves session 0's queued statements, in order, to the priority queue. True when any session-0
   * request waits there: the caller's COMMIT or ROLLBACK then queues behind them.
   */
  #prioritizeDefaultSessionWaiters(): boolean {
    const priority = this.#priorityWaiters;
    const mine = (waiter: WindowWaiter) => sessionOf(waiter) === 0;
    for (const waiter of [...this.#normalWaiters].filter(mine)) {
      this.#normalWaiters.delete(waiter);
      waiter.queue = priority;
      priority.add(waiter);
    }
    return [...priority].some(mine);
  }

  /**
   * `blocked`: only those that wait for a cursor's caller. A live query's restart
   * (`ClientLiveState.restarting`) waits on, and so does a request of an open transaction, which
   * goes once the one before it is answered (#passesCursors).
   */
  #rejectWindowWaiters(error: Error, blocked = false): void {
    // All leave their queues before any is told.
    const waiters = [...this.#priorityWaiters, ...this.#normalWaiters].filter(
      (waiter) =>
        !blocked ||
        (waiter.options.live?.restarting !== true &&
          !this.#passesCursors(sessionOf(waiter), waiter.body)),
    );
    for (const waiter of waiters) this.#leaveQueue(waiter);
    for (const waiter of waiters) this.#dismissWaiter(waiter, error);
  }

  #drainWindowWaiters(): void {
    while (this.#priorityWaiters.size + this.#normalWaiters.size > 0) {
      this.#releaseAdministration();
      const blocking = this.#pending.get(this.#sequencer.resolvedThrough + 1);
      const cursorBlocked = blocking !== undefined && blocking.cursor !== null;
      let waiter: WindowWaiter | undefined;
      if (this.#sequencer.canIssue) {
        waiter = this.#priorityWaiters.values().next().value;
        if (cursorBlocked || this.#sequencer.remainingWindow > WINDOW_PRIORITY_HEADROOM)
          waiter ??= this.#normalWaiters.values().next().value;
      }
      waiter ??= this.#waiterWithOwnPlace();
      if (waiter === undefined) {
        // If an open user cursor now sits at the head of a completely full window, waiting would
        // deadlock the caller: reject queued waiters with the same full-window RangeError. A live
        // query's restart has no such caller and waits on.
        if (!this.#sequencer.canIssue && cursorBlocked) {
          this.#rejectWindowWaiters(formatted(windowFull()), true);
        }
        return;
      }
      const { body, transfer } = waiter;
      this.#leaveQueue(waiter);
      this.#clearWaiter(waiter);
      if (body === null) continue;
      const opts: RequestOptions =
        transfer === null ? waiter.options : { ...waiter.options, transfer };
      const task = this.#request(body, null, opts, true);
      waiter.onPromoted(task);
      task.promise.then(waiter.resolve, waiter.reject);
      void task.retired.then(waiter.retire);
    }
  }

  /** No frame payload or dictionary survives a caller's unknown outcome. */
  #releaseFrames(pending: Pending, frames: readonly FramePayload[]): void {
    const last = frames.at(-1);
    if (!last) return;
    let bytes = 0;
    for (const frame of frames) bytes += payloadBytes(frame);
    const window =
      "result" in pending.body ? pending.body.result.windowBytes : DEFAULT_RESULT_WINDOW_BYTES;
    this.#queueRelease(pending.seq, last.sequence, bytes, window);
  }

  #acceptSummary(pending: Pending, summary: StatementSummary): void {
    // Only an authoritative terminal boundary discharges earlier lost-session causes.
    if (
      pending.session !== null &&
      (pending.kind === "commit" || pending.kind === "rollback") &&
      summary.transaction === "idle"
    )
      this.#discharge(pending.session, pending.seq);
    if (pending.session === 0) {
      this.#session0.transaction = summary.transaction;
      if (summary.transaction === "idle") {
        // Every session-0 cursor issued before this request is outside a transaction now: none
        // holds the session any longer (#heldBy).
        this.#session0.idleThrough = Math.max(this.#session0.idleThrough, pending.seq);
        this.#unholdSession(0, pending.seq);
      }
    }
    if (pending.session !== null) {
      if (
        this.#retiredSessions.has(pending.session) ||
        ((pending.body.t === "commit" || pending.body.t === "rollback") &&
          pending.body.retire === true &&
          summary.transaction === "idle")
      )
        this.#sessions.delete(pending.session);
      else this.#sessions.set(pending.session, summary.transaction);
    }
  }

  /**
   * Whether a refusal that lasts (superseded, no owner) must wait for the page's other work: an
   * application that calls again at once, each time, must not keep the page from its reload or
   * from the next owner. The first ones in a task do not wait, so a page on its way out still
   * hears of its last call.
   */
  #refusesTooOften(error: Error): boolean {
    if (!(error instanceof SupersededError || error instanceof OwnerUnreachableError)) return false;
    if (this.#refusals++ === 0) void nextTask().then(() => (this.#refusals = 0));
    return this.#refusals > REFUSALS_PER_TASK;
  }

  /**
   * A request refused before it was issued (closed, a lost session, a full window): its promise
   * rejects, and so does a cursor's queue, which its consumer waits on.
   */
  #refuse(error: Error, cursor: CursorQueue | null, reason: unknown = error): ProtocolTask {
    formatted(error);
    const refuse = () => {
      if (cursor !== null) {
        cursor.error = error;
        cursor.rejectColumns(error);
        cursor.wake?.();
      }
      // AbortSignal.reason may be any value; preserve it as the cancellation contract requires.
      throw reason;
    };
    return {
      seq: -1,
      promise: this.#refusesTooOften(error) ? nextTask().then(refuse) : new Promise(refuse),
      retired: Promise.resolve(),
      sent: () => false,
    };
  }

  /**
   * Fails a request: settles it, then rejects both its promise and its cursor queue (a cursor's
   * consumer waits on the queue, not the promise). Every failure goes through here: an error
   * reply, a broken frame, a reconnect, `close()`.
   */
  #fail(pending: Pending, error: Error): void {
    // Format before the caller can keep the error so V8 does not retain this closed client.
    formatted(error);
    const reason: unknown =
      pending.signal?.aborted && "code" in error && error.code === "MINNOW_CANCELLED"
        ? pending.signal.reason
        : error;
    this.#settle(pending.seq);
    if (pending.abandoned) return; // The caller's original unknown outcome stays terminal.
    if (pending.cursor !== null) {
      if (pending.cancelRequested) {
        // The caller aborted this cursor via AbortSignal: release any buffered unread frames now
        // so they do not stay pinned on the owner if the caller never calls cursor.close().
        const last = pending.cursor.frames.takeAll().at(-1);
        if (last !== undefined && pending.sentOn === this.#generation) {
          const window =
            "result" in pending.body
              ? pending.body.result.windowBytes
              : DEFAULT_RESULT_WINDOW_BYTES;
          this.#queueRelease(pending.seq, last.sequence, window, window);
        }
      }
      pending.cursor.rejectColumns(error);
      pending.cursor.error = error;
      pending.cursor.wake?.();
    }
    pending.reject(reason);
  }

  // ---- incoming ----

  #markDatabaseReplaced(): DatabaseReplacedError {
    if (this.#replaced !== null) return this.#replaced;
    const error = new DatabaseReplacedError();
    this.#replaced = error;
    this.#liveBySeq.clear();
    // No replacement registration can enter this Set: subscribeLive refuses the sticky
    // identity error before capture. Remove before callbacks, which may close other handles.
    for (const live of this.#live) {
      this.#live.delete(live);
      live.token++;
      live.queued = null;
      live.params = EMPTY_LIVE_PARAMS;
      try {
        live.options.onReset?.("databaseReplaced");
      } catch {
        /* Reset callbacks do not own replacement or typed-error delivery. */
      }
      this.#liveError(live, error);
    }
    this.#keyStream = null;
    this.#welcome?.reject(error);
    this.#welcome = null;
    for (const pending of [...this.#pending.values()]) this.#fail(pending, error);
    this.#rejectWindowWaiters(error);
    this.#clearReleases();
    const port = this.#port;
    this.#port = null;
    try {
      port?.postMessage({ t: "bye" });
    } finally {
      port?.close();
    }
    this.onDatabaseReplaced?.(error);
    this.onActivity?.();
    return error;
  }

  /** A handshake the owner answered without a welcome: its connection never opened. */
  #refuseHandshake(error: Error): void {
    const welcome = this.#welcome;
    if (welcome === null) return;
    this.#welcome = null;
    this.#port?.close();
    this.#port = null;
    welcome.reject(error);
  }

  /** Hands out the results of a turn at once: whoever reads several of them renders once. */
  #endLiveTurn(): void {
    const turn = this.#liveTurn;
    if (turn.length === 0) return;
    this.#liveTurn = [];
    for (const message of turn) {
      const state = this.#liveBySeq.get(message.seq);
      if (state?.generation !== this.#generation) continue;
      try {
        const dictionaries = new StreamDictionaries();
        for (const frame of message.frames) dictionaries.apply(frame);
        const summary = {
          ...emptySummary(),
          command: "SELECT",
          lsn: message.lsn ?? null,
          rowCount: message.frames.reduce((n, frame) => n + frame.rowCount, 0),
        };
        this.#deliverLive(
          state,
          makeResult(message.columns ?? [], message.frames, summary, dictionaries),
          message.version,
          {
            reset: message.reset ?? false,
            moved: message.reset ?? false,
            keysThrough: message.keysThrough ?? 0,
            rekeys: message.rekeys ?? [],
            size: message.size,
          },
        );
      } catch (error) {
        this.#liveError(state, error, message.version);
      }
    }
  }
  #receive(message: OwnerMessage): void {
    this.#lastHeardAt = performance.now();
    this.#lastMessageAt = this.#lastHeardAt;
    if (message.t !== "live") this.#endLiveTurn();
    switch (message.t) {
      case "welcome": {
        if (
          typeof message.databaseId !== "bigint" ||
          message.databaseId <= 0n ||
          message.databaseId >> 128n !== 0n
        ) {
          this.#welcome?.reject(new ProtocolError("Invalid owner database identity"));
          this.#welcome = null;
          return;
        }
        // The owner answers with a version inside the range this client offered, never outside.
        // A welcome without one is from an owner that welcomed only its own, equal version.
        const negotiated: unknown = (message as Partial<Welcome>).protocol ?? this.protocol;
        if (
          typeof negotiated !== "number" ||
          !Number.isSafeInteger(negotiated) ||
          negotiated < this.minProtocol ||
          negotiated > this.protocol
        ) {
          this.#welcome?.reject(
            new ProtocolError(
              `Owner negotiated protocol ${String(negotiated)} outside [${String(this.minProtocol)}, ${String(this.protocol)}]`,
            ),
          );
          this.#welcome = null;
          return;
        }
        if (this.#databaseId !== null && this.#databaseId !== message.databaseId) {
          this.#markDatabaseReplaced();
          return;
        }
        this.successor = null;
        this.ownerEngine = message.engine ?? 0;
        if (this.declines?.(message) === true) {
          this.#port?.postMessage({ t: "bye" });
          this.#refuseHandshake(new ConnectionRefusedError("steppingDown", negotiated));
          return;
        }
        this.#negotiatedProtocol = negotiated;
        // Only what this client offered: an owner naming anything else grants nothing more.
        this.#negotiatedCapabilities = Array.isArray(message.capabilities)
          ? this.capabilities.filter((capability) => message.capabilities?.includes(capability))
          : [];
        this.#databaseId = message.databaseId;
        this.#ownerId = message.ownerId;
        this.#ownerLockHolder = message.lockHolder;
        this.#ownerEpoch = message.epoch;
        this.#textColumns.clear();
        this.#textColumnsCatalog = -1;
        // Prepared handles belong to the connection (the owner's cache is per connection), so
        // none answered before this welcome exists on the new one; a handle still in use fails
        // there as unknown. Ids are never reused, and a prepare resent on this connection is
        // answered after this welcome, so only dead entries go. A request already issued keeps
        // the kind it was classified with.
        this.#preparedKinds.clear();
        this.#preparedColumns.clear();
        const welcome = this.#welcome;
        this.#welcome = null;
        // Before any resend or new request: the owner watches the lock only once announced.
        if (this.#livenessHeld) this.#port?.postMessage({ t: "liveness", held: true });
        welcome?.resolve(message);
        return;
      }
      case "connectionReset":
        this.#port?.close();
        this.#port = null;
        if (this.onConnectionReset !== null) this.onConnectionReset();
        else {
          this.giveUp("snapshot import ended this connection; reconnect before continuing");
          this.onStepDown?.("closing");
        }
        return;
      case "databaseReplaced":
        this.#markDatabaseReplaced();
        return;
      case "refused":
        if (message.reason === "databaseReplaced") {
          this.#markDatabaseReplaced();
          return;
        }
        this.successor = message.successor ?? null;
        this.#refuseHandshake(new ConnectionRefusedError(message.reason, message.ownerProtocol));
        return;
      case "live":
        this.#liveTurn.push(message);
        if (message.more !== true) this.#endLiveTurn();
        return;
      case "keyChangesOpened": {
        const pending = this.#pending.get(message.seq);
        const state = this.#liveBySeq.get(message.seq);
        if (pending === undefined) return;
        this.#settle(message.seq);
        pending.resolve(makeResult([], [], emptySummary(), pending.dictionaries));
        if (state?.generation === this.#generation) this.keyHistory.opened(message.through);
        return;
      }
      case "keyChanges": {
        if (this.#liveBySeq.get(message.seq)?.generation !== this.#generation) return;
        this.keyHistory.part(message);
        this.#port?.postMessage({ t: "liveAck", target: message.seq, version: message.through });
        return;
      }
      case "liveEnded": {
        const state = this.#liveBySeq.get(message.seq);
        if (state !== undefined && !state.closed) {
          if (state.delivering) {
            this.#liveBySeq.delete(state.seq);
            const pending = this.#pending.get(state.seq);
            if (pending !== undefined) this.#fail(pending, new SessionLostError("result"));
            state.queued = null;
            state.pendingRestart = true;
          } else {
            this.#retireLive(state);
            this.#startLive(state, true);
          }
        }
        return;
      }
      case "rows":
      case "done": {
        const pending = this.#pending.get(message.seq);
        if (pending === undefined) return;
        if (pending.abandoned) {
          this.#releaseFrames(pending, message.frames);
          if (message.t === "done") {
            this.#acceptSummary(pending, message.summary);
            this.#settle(message.seq);
          }
          return;
        }
        if (message.columns !== null) {
          pending.columns = message.columns;
          pending.columnsFromServer = true;
        }
        // Before any frame reaches the caller, and before a settle issues waiting requests. A
        // session-0 cursor whose reply does not say it holds the session ran outside a
        // transaction; one issued before a reply that said the session was idle is outside one
        // too, whatever a late reply says (#heldBy).
        if (pending.cursor !== null && pending.session !== null) {
          if (message.holdsSession !== true) {
            if (pending.session === 0) this.#unhold(pending.cursor);
          } else if (pending.session !== 0 || pending.seq > this.#session0.idleThrough)
            this.#hold(pending.cursor, pending.session);
        }
        try {
          for (const frame of message.frames) pending.dictionaries.apply(frame);
        } catch (error) {
          // A frame out of order or a broken delta: fail this request, never the handler.
          this.cancel(message.seq);
          const raw = error instanceof Error ? error : new Error(String(error));
          this.#fail(
            pending,
            pending.sent && pending.mutation
              ? formatted(new OutcomeUnknownError("unresponsive", { cause: formatted(raw) }))
              : raw,
          );
          return;
        }
        if (pending.cursor !== null && (pending.columns !== null || message.t === "done")) {
          pending.cursor.resolveColumns(pending.columns ?? []);
          // Metadata has escaped too: a reconnect cannot silently change this cursor's schema.
          pending.handedOut = true;
        }
        const last = message.frames.at(-1);
        if (pending.cursor !== null) {
          if (!pending.cursor.stopped) {
            for (const frame of message.frames) pending.cursor.frames.push(frame);
          } else if (last !== undefined) {
            // Frames that arrived after a stopped cursor (e.g. abort followed by close) will
            // never be read by the caller: release them immediately on the owner.
            const window =
              "result" in pending.body
                ? pending.body.result.windowBytes
                : DEFAULT_RESULT_WINDOW_BYTES;
            this.#queueRelease(message.seq, last.sequence, window, window);
          }
          if (message.frames.length > 0) pending.handedOut = true;
          if (message.t === "rows") this.#releaseWatermark(pending);
        } else {
          for (const frame of message.frames) pending.frames.push(frame);
          // Buffered: released on receipt, riding on the next request when one follows soon.
          if (last !== undefined) {
            let bytes = 0;
            for (const frame of message.frames) bytes += payloadBytes(frame);
            const window =
              "result" in pending.body
                ? pending.body.result.windowBytes
                : DEFAULT_RESULT_WINDOW_BYTES;
            this.#queueRelease(message.seq, last.sequence, bytes, window);
          }
        }
        if (message.t === "done") {
          // The owner confirmed this boundary left the session idle (a COMMIT answered from the
          // ledger, a ROLLBACK that succeeded): the loss causes before it are discharged, not the
          // ones after it. Never on send.
          this.#acceptSummary(pending, message.summary);
          if (message.summary.catalogVersion !== this.#textColumnsCatalog) {
            this.#textColumns.clear();
            this.#textColumnsCatalog = message.summary.catalogVersion;
          }
          if (
            !message.summary.replayed &&
            !message.summary.closedEarly &&
            pending.body.t === "statement" &&
            pending.body.text !== null &&
            pending.body.text.length <= MAX_CACHED_TEXT_SQL_LENGTH &&
            pending.body.prepared === null &&
            pending.body.session === 0 &&
            message.summary.transaction === "idle" &&
            pending.columns !== null &&
            pending.columns.length > 0 &&
            (pending.columnsFromServer ||
              pending.sentKnownColumnsVersion === message.summary.catalogVersion) &&
            (message.columnsCatalogVersion === undefined ||
              message.columnsCatalogVersion === message.summary.catalogVersion)
          ) {
            const text = pending.body.text;
            if (this.#textColumns.has(text)) this.#textColumns.delete(text);
            else if (this.#textColumns.size >= 64) {
              const oldest = this.#textColumns.keys().next();
              if (oldest.done !== true) this.#textColumns.delete(oldest.value);
            }
            this.#textColumns.set(text, {
              catalogVersion: message.summary.catalogVersion,
              columns: pending.columns,
            });
          } else if (
            // As for text: only a committed catalog's columns (an open transaction's DDL may be
            // rolled back), and only what this execution's own reply carried.
            !message.summary.replayed &&
            !message.summary.closedEarly &&
            pending.body.t === "statement" &&
            pending.body.prepared !== null &&
            message.summary.transaction === "idle" &&
            pending.columnsFromServer &&
            pending.columns !== null &&
            (message.columnsCatalogVersion === undefined ||
              message.columnsCatalogVersion === message.summary.catalogVersion) &&
            this.#preparedKinds.has(pending.body.prepared)
          ) {
            this.#preparedColumns.set(pending.body.prepared, {
              catalogVersion: message.summary.catalogVersion,
              columns: pending.columns,
            });
          }
          this.#settle(message.seq);
          const result = makeResult(
            pending.columns ?? [],
            pending.frames,
            message.summary,
            pending.dictionaries,
          );
          if (pending.cursor !== null) pending.cursor.done = message.summary;
          pending.cursor?.wake?.();
          pending.resolve(result);
          if (message.liveVersion !== undefined && message.liveSize !== undefined) {
            const state = this.#liveBySeq.get(message.seq);
            if (state !== undefined)
              this.#deliverLive(state, result, message.liveVersion, {
                reset: message.liveReset ?? true,
                keysThrough: message.keysThrough ?? 0,
                rekeys: [],
                size: message.liveSize,
              });
          }
        } else pending.cursor?.wake?.();
        return;
      }
      case "prepared": {
        const pending = this.#pending.get(message.seq);
        if (pending === undefined) return;
        this.#preparedKinds.set(message.id, message.statementKind);
        this.#settle(message.seq);
        pending.resolve(
          makeResult(
            message.columns,
            [],
            {
              command: "PREPARE",
              rowCount: null,
              counts: null,
              lsn: null,
              replayed: false,
              closedEarly: false,
              transaction: "idle",
              catalogVersion: message.catalogVersion,
            },
            pending.dictionaries,
            { parameters: message.parameters },
          ),
        );
        return;
      }
      case "value":
      case "error": {
        const live = this.#liveBySeq.get(message.seq);
        if (message.t === "error" && live !== undefined && message.liveVersion !== undefined) {
          if (live.generation !== this.#generation) return;
          const error = fromWireError(message.error, this.#errors);
          const pending = this.#pending.get(message.seq);
          if (pending !== undefined) {
            live.initialErrorHandled = true;
            this.#fail(pending, error);
          }
          this.#liveError(live, error, message.liveVersion);
          return;
        }
        if (message.t === "error" && live !== undefined && !this.#pending.has(message.seq)) {
          this.#liveError(live, fromWireError(message.error, this.#errors));
          return;
        }
        const pending = this.#pending.get(message.seq);
        if (pending === undefined) return;
        if (message.t === "error") {
          const error = fromWireError(message.error, this.#errors);
          if (error instanceof DatabaseReplacedError) this.#markDatabaseReplaced();
          else
            this.#fail(
              pending,
              pending.mutation && pending.sent && error instanceof RequestExpiredError
                ? new OutcomeUnknownError("expired", { cause: error })
                : error,
            );
          return;
        }
        if (pending.body.t === "admin" && isSessionAdminOp(pending.body.op))
          this.#queueRelease(message.seq, 0, 1, 1); // Immediate receipt ACK; no engine-held copy escapes credit.
        this.#settle(message.seq);
        pending.resolve(
          makeResult([], [], emptySummary(), pending.dictionaries, { value: message.value }),
        );
        return;
      }
      case "held": {
        const pending = this.#pending.get(message.seq);
        if (pending !== undefined) this.#unsend(pending);
        return;
      }
      case "sessionAborted":
        // The idle timeout rolled the transaction back: no cursor holds it any longer (#heldBy).
        this.#unholdSession(message.session);
        if (message.session === 0) this.#session0.transaction = "timedOut";
        if (!this.#retiredSessions.has(message.session))
          this.#sessions.set(message.session, "timedOut");
        this.onSessionAborted?.(message.session);
        return;
      case "diagnostic": {
        const error = fromWireError(message.error, this.#errors);
        if (
          message.context === LEASE_RELEASE_FAILURE_CONTEXT &&
          error instanceof SessionLostError
        ) {
          // No pending strict commit can be called successful after an unsettled release. Keep
          // its session's barrier even if its BEGIN had not yet been acknowledged. An autocommit
          // statement (`resendable`) left no transaction to end: a barrier would refuse every
          // later statement of a caller that never opened one, until a ROLLBACK it has no reason
          // to send.
          for (const pending of [...this.#pending.values()]) {
            if (pending.session !== null && pending.sent && !pending.resendable)
              this.#addCause(pending.session, pending.seq);
            this.#fail(pending, new SessionLostError("transaction", pending.seq, "unknown"));
          }
        }
        if (this.onOwnerError !== null)
          this.onOwnerError({ kind: message.kind, context: message.context, error });
        else console.error(message.context, error);
        return;
      }
      case "stepDown": {
        this.successor = message.successor ?? null;
        if (typeof message.through === "number")
          for (const pending of [...this.#pending.values()])
            if (pending.seq > message.through) this.#unsend(pending);
        // An owner stepping down before it read our hello (its quiesce ended the connection
        // ungreeted) answers nothing else: the handshake is refused as its hello would be.
        this.#refuseHandshake(
          new ConnectionRefusedError(
            message.reason === "superseded" ? "superseded" : "steppingDown",
            this.protocol,
          ),
        );
        // The connection ends here: what is asked from now on waits for the next one.
        this.#port?.close();
        this.#port = null;
        this.onStepDown?.(message.reason);
        return;
      }
      default:
        return;
    }
  }
}

function emptySummary(): StatementSummary {
  return {
    command: "",
    rowCount: null,
    counts: null,
    lsn: null,
    replayed: false,
    closedEarly: false,
    transaction: "idle",
    catalogVersion: 0,
  };
}

/** `error` with its stack formatted now, so it keeps no receiver of the frames that made it. */
function formatted<E extends Error>(error: E): E {
  void error.stack;
  return error;
}
