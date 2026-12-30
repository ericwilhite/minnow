import { MinnowError } from "../../minnow-error.js";
import type { KeyChangeRun } from "../access/key-changes.js";
import type { SnapshotOp } from "./snapshot-api.js";
/**
 * The owner/client wire protocol: every message that crosses the MessagePort between a client
 * (any tab or worker) and the database's one owner worker.
 *
 * ## Topology
 * - One owner worker per database holds the storage fence (election.ts). Every other context is a
 *   client. The owner tab's own client uses the same protocol over a MessageChannel to its worker;
 *   a dedicated worker hosting in place talks to itself without a port.
 * - A client in another tab reaches the owner through a port handed out by the broker
 *   (election.ts `Broker`). After the handout the broker is off the path: the port connects the
 *   client straight to the owner worker.
 * - There is no SharedArrayBuffer. Result frames are **transferred** (frame.ts); batch-write input
 *   is cloned so the client can resend it.
 *
 * ## Connection
 * 1. The client sends `hello`. The owner answers `welcome` or `refused`. Nothing else is sent
 *    before `welcome`; requests made earlier wait in the client, not in the owner.
 * 2. A connection is one port. Sessions, cursors, prepared statements and subscriptions belong to
 *    the connection and die with it. A new port is a new connection, even to the same owner.
 * 3. There is no close event on a MessagePort (removed from the spec, 2026-10). A connection ends
 *    by `bye` (client), `stepDown` (owner), the owner seeing the client's liveness lock released,
 *    or the client's silence deadline (`OwnerUnresponsiveError`).
 * 4. When a connection ends, the owner cancels its running statements (except past the commit
 *    boundary, below), rolls back its sessions, drops its pins and releases every result frame it
 *    still has outstanding.
 *
 * ## Requests and replies
 * - Every request carries a `RequestHeader` with a per-client sequence `seq`. It is the ledger
 *   sequence (format/ledger.ts) and the request's id on the wire: replies, frames, cancellation
 *   and releases name it.
 * - Every request gets **exactly one terminal reply** (`done`, `error`, `prepared`, `value`),
 *   possibly preceded by `rows` messages. After its terminal reply a seq is never mentioned again
 *   by the owner.
 * - Signals (`cancel`, `release`, `returnBuffers`, `liveness`, `liveAck`, `unprepare`, `bye`) have no seq and no
 *   reply.
 * - The owner may answer requests out of order. Requests on one session run in arrival order.
 *
 * ## Result frames and the window
 * - The owner pulls frames from the executor's result stream (exec/result.ts `ResultStream`) and
 *   posts each one as soon as it has it; frames already queued go out together in one message.
 *   The last frames ride in the terminal `done`, so a small result is one message.
 * - A frame stays charged to the owner until the client releases it: in the `releases` of its
 *   next request, or in a standalone `release { target, through }` when no request follows within
 *   `RELEASE_DELAY_MS` or the unreleased bytes reach half the request's window (the owner accepts
 *   both). The client releases a cursor frame when the caller takes it from the iterator, and a
 *   buffered result's frames as they arrive. Unreleased bytes reach the request's `windowBytes` and
 *   the executor pauses: a slow consumer costs one window, never a growing buffer.
 * - Ordinary messages whose buffers total less than `TRANSFER_MIN_BYTES` (frame.ts) are cloned,
 *   larger ones transferred. Explicit streaming exports always transfer. Their credits return on
 *   handout as for cursors; only consumer `release()` sends `returnBuffers`. These one-use
 *   capabilities belong to their issuing connection, never to a replacement owner. Missing returns
 *   never block. Released views are detached and must not be accessed.
 * - RETURNING rows are delivered only once the write is committed: for an autocommit write, after
 *   its commit is acknowledged per durability mode (strict: durable; relaxed: applied). Until then
 *   the executor keeps them in a charged, spillable spool and offers no frames; if the commit
 *   fails they are discarded and the client gets only the error. Inside an explicit transaction
 *   they flow when the statement has executed, before COMMIT, as in PostgreSQL. A plain SELECT
 *   streams at once.
 * - Under strict durability a frame is posted only once `writePath.durable(frame.requiresLsn)`
 *   holds (no wait in the common case: a read snapshot sees only durable commits).
 * - A stream whose request is not `live` (below) and whose frames stay unreleased for
 *   `ABANDONED_STREAM_MS` is treated as abandoned: cancelled, frames released, `SessionLostError`.
 *
 * ## Live results
 * - A commit's changed results go out in one turn of the owner (live/runtime.ts). Each is a `live`
 *   message of its own; all but the last on a connection carry `more`, and the client hands them out
 *   together with the last one, so that whoever reads several of them renders once.
 * - Any other message ends the turn too, and so does the loss of the connection, after which the
 *   client subscribes again. A client without subscription `seq` ignores its results.
 * - The client acknowledges a result once it is installed. Until then the owner keeps it charged
 *   and sends no newer one, so what a turn keeps on the page is bounded by the owner's live share.
 *
 * ## Cancellation and its acknowledgement
 * - `cancel { target }` asks the owner to stop request `target`. Its acknowledgement is the
 *   target's terminal reply, which always follows:
 *   - `error` with code `MINNOW_CANCELLED`: stopped, with no effect.
 *   - its normal reply: it finished first.
 * - **The commit boundary** is the owner's call to the write path's `commit()`.
 *   Cancelling before it aborts the transaction; from that call on the request completes and its
 *   reply reports the commit. Explicit `COMMIT` and autocommit writes are the same here.
 * - `cancel { target, close: true }` ends a cursor or subscription early. Its terminal reply is
 *   `done` with `summary.closedEarly`, never an error. Like PostgreSQL's `CLOSE`, it ends the
 *   cursor's statement normally: inside a transaction it does not abort the transaction (a cancel
 *   without `close` does, 57014 then 25P02).
 * - A cancel for a seq the owner has already answered, or never saw, is ignored.
 *
 * ## Exactly-once (format/ledger.ts)
 * - The owner admits every request through `RequestLedger.admit` before running it; `sentAtMs`
 *   and `resolvedThrough` feed it, and the receiver enforces the retry window. The client keeps
 *   at most `MAX_OUTSTANDING_REQUESTS` seqs unresolved, and one for each open transaction besides
 *   (sequence.ts "Rules"). While they lie further apart than that, each request lists them
 *   (`unresolved`). A read-only cursor that has started streaming and up to 64 administration
 *   commands that still run are not among them.
 * - What a retry gets depends on the request (outcomes.ts `ledgerAction` decides):
 *   - **Commits are exactly-once** (an autocommit write or DDL, `COMMIT`): the write path records
 *     the committed outcome once durable (strict) or applied (relaxed); a retry gets it.
 *   - **Statements inside an open transaction** that change it (DML, DDL, savepoints, `BEGIN`,
 *     and any statement that fails, since failing aborts the transaction) get a session-scoped,
 *     in-memory `statement` outcome, keyed by (client, engine session, generation); a duplicate
 *     gets it back instead of running again. The session's end (`endSession`) clears that
 *     session's outcomes only.
 *   - **Everything else is at-least-once**: reads, standalone queries including
 *     `SELECT nextval(…)` (a lost value is a sequence gap, which PostgreSQL allows), queries
 *     inside a transaction (re-running reads the same transaction state), `ROLLBACK`, prepares and
 *     subscriptions are `settle`d: no outcome, and a retry runs again.
 *   - **Failures** of requests that would have committed are recorded by the owner (in memory);
 *     a retry gets the same error. One that the end of its connection stopped before the commit
 *     boundary failed at nothing of its own: it is `settle`d, and a retry runs it.
 * - The ledger identity is derived by the owner, never sent: `sessionId` is the
 *   request's session (`String(session)`), `generation` the request's, and `scope` comes from the
 *   routing table (outcomes.ts `ledgerScope`): `transaction` for a statement inside a transaction
 *   the client opened, `standalone` for everything else (autocommit writes and DDL, COMMIT,
 *   queries). A resent request that is not resendable is admitted with `transaction` scope, so an
 *   ended generation answers `sessionLost`.
 * - A connection is one **generation** of its sessions: the client numbers its connections
 *   (`Hello.generation`), and when one ends the owner ends each of its sessions in the ledger. In-transaction
 *   statements of an ended generation are dropped with its rolled-back transaction, and their
 *   late completions are not recorded; a commit already past the boundary still records.
 * - After a reconnect, the client resends every request it has no terminal reply for, unchanged
 *   (same seq, same `sentAtMs`, same cloned input), except those it already saw frames of (it
 *   fails those itself) and session-free administration commands: it asks for a read again under a
 *   new seq, and fails one that changes the store with an unknown outcome.
 * - The owner answers a recorded duplicate from the ledger record, not from its plan (the owner
 *   may still plan the text before admission; whether that succeeds changes nothing): a
 *   committed write gets `done` with `summary.replayed: true`, its original command tag and its
 *   original counts. RETURNING rows are not replayed: the outcome records whether the write
 *   returned rows, and the client rejects with `CommittedWithoutResultError` if it did and the
 *   caller asked for them; a statement of a transaction still open gets
 *   `StatementWithoutResultError`, which claims no commit. A resend refused by a replacement is
 *   answered the same way, from the ledger record, and is not planned.
 * - `resendable` says whether a request means the same thing on a fresh connection (sequence.ts
 *   rules). A resent request (`retry`) that the ledger admits as first sight and that is not
 *   resendable is refused with `SessionLostError` and never executed. So a transaction's
 *   statements never run outside it. A resend refused by a replacement or cancelled in its
 *   session queue replays a recorded outcome; without one even a COMMIT has effect `unknown`.
 *   Such a refusal asks the ledger what admission would answer, without admitting: a request
 *   past the retry window is `RequestExpiredError` there too, and a duplicate whose original is
 *   still running waits for it and is answered from its outcome, never "nothing took effect".
 * - A session with an open transaction belongs to its connection generation. What a request does
 *   to its session's transaction comes from authority: a prepared
 *   statement's kind from this owner's `prepared` reply (`statementKind`), SQL text from the
 *   client's classifier, which follows the front end's lexer (sequence.ts
 *   `classifyStatementText`; multi-statement text is `unknown`). A request that may open, end or
 *   change a transaction is never `resendable`.
 * - After a reconnect, every request the client sent and has no reply for goes back to the new
 *   owner unchanged, in send order, and the ledger resolves it: a recorded outcome is delivered;
 *   a non-resendable retry it has no outcome for is refused, never run. The client decides no
 *   outcome itself, except for a request it provably never sent (refused with `none`) and a
 *   cursor whose frames it already handed out, which is not resent because its rows cannot be
 *   replayed: `none` when it is a read proven to run outside any transaction (`queryOnly` and
 *   `resendable`: session 0 known idle), `unknown` when its effect depends on a transaction.
 * - A session open at the loss, or with a BEGIN or unknown request unanswered, is lost: every
 *   new request on it fails with `SessionLostError("transaction")` in the client, unsent, so
 *   nothing meant for the lost transaction runs as autocommit. Only ROLLBACK / ABORT is sent, and
 *   the session is usable again only once the owner's reply confirms it ended (a ROLLBACK that
 *   left it idle, or a COMMIT answered from the ledger), never on send.
 * - `SessionLostError.effect` says whether "nothing took effect" is proven. `none`: never sent;
 *   or a read proven to run outside any transaction, even one whose frames were handed out (its
 *   rows are incomplete; discard them); or a BEGIN, COMMIT or ROLLBACK the owner's ledger has no outcome for (a commit records its
 *   outcome atomically with its effect, format/ledger.ts "Durability"); or a run the owner stopped
 *   before its commit point. `unknown` otherwise: a statement of a transaction that may have
 *   committed after it (in memory only in the ledger), a multi-statement text, a cursor in a
 *   transaction whose frames were handed out, a result whose statement passed its commit point. *
 * ## Idle transactions
 * - The owner rolls back a transaction left idle for `transactionIdleTimeoutMs` (default 30 s, as
 *   in 0.19): no request of its session running and none arriving. The timer starts when the
 *   session's last running request ends, and is cleared by any request on that session or any
 *   `release` of one of its streams.
 * - On expiry the owner rolls the transaction back, which releases the writer slot (or the
 *   read-only pin), and sends `sessionAborted`. Until the client ends the transaction, every
 *   request on that session except `ROLLBACK` fails with `TransactionIdleTimeoutError` (SQLSTATE
 *   25P03); `COMMIT` fails the same way and ends it; `ROLLBACK` succeeds and ends it. So statements
 *   meant for the transaction never run in autocommit.
 *
 * ## Liveness (election.ts)
 * - `live: true` promises that the sender held its liveness lock when it sent the request and
 *   keeps holding it until the terminal reply. The owner watches that lock only while it has
 *   such requests or pins of the client; a grant ends the connection (above).
 * - Requests are never delayed to take the lock: the client sends `live: false` until the lock is
 *   granted, then sends `liveness { held: true }`, which makes its outstanding requests and pins
 *   watched; before releasing the lock it sends `liveness { held: false }`. Opening a
 *   cursor or a transaction (they pin a snapshot) waits for the lock.
 * - A held lock is declared again on every new connection, right after `welcome` and before any
 *   resend: an owner watches only what its own connection was told.
 * - While a client has requests in flight the owner sends `alive` at least every
 *   `ALIVE_INTERVAL_MS`. The client's deadline counts silence, not wall time:
 *   `SILENCE_DEADLINE_MS` without a message, it probes the connection (below).
 * - A new owner announces itself on the database's BroadcastChannel (`{ t: "owner", ownerId,
 *   epoch }`, its fence epoch). A hint: a connected client acts on it only if the epoch is above
 *   its owner's (`Welcome.epoch`) and the host lock no longer shows its owner's holder; then it
 *   reconnects at once, idle or not. Rediscovering the same live owner resumes the connection.
 * - The owner sends an overdue `alive` from the request and frame paths too, not only its timer.
 * - A silent connection is probed: past the deadline the client sends `ping`, which the owner
 *   answers with `alive` at once from its message handler (it runs between a statement's
 *   yields). Unanswered, the client checks the host lock or rediscovers; per-round wait doubles
 *   (`SILENCE_DEADLINE_MS` × 1, 2, 4) only below `MAX_SILENCE_BACKOFF_MS` (2.5 s), so at defaults
 *   production probes every 2.5 s (pings at 2.5, 6.0 and 9.5 s; connection replaced at 10.5 s).
 *   After `SILENT_PROBES_LIMIT` unanswered probes it ends the connection and opens a new
 *   generation, resolving through the ledger.
 *
 * ## Version skew
 * - `PROTOCOL_VERSION` changes with any change to these messages or to frame.ts. Each side speaks
 *   a range, `[MIN_PROTOCOL_VERSION, PROTOCOL_VERSION]`: a `hello` offers
 *   `[minProtocol ?? protocol, maxProtocol ?? protocol]`, and the owner answers `welcome` with the
 *   highest version both ranges hold (`negotiateProtocol`). It refuses (`refused { reason:
 *   "version" }`, carrying its own range) only when the ranges are disjoint. A build that adds a
 *   message the older side cannot read keeps the older version in its range, or advertises it as
 *   a capability, so a mixed deploy keeps working.
 * - Optional features are named capabilities (`PROTOCOL_CAPABILITIES`). The `welcome` carries the
 *   intersection of the owner's and the client's lists; a side uses a capability only when it is
 *   in that intersection.
 * - The newest build runs the database, also when the ranges overlap: a client with a higher
 *   `engine` than its owner's asks it to step aside (election.ts `SkewSignal`). The owner then
 *   names the `Successor` in `refused` and `stepDown`, and starts nothing new: it answers each
 *   request it does not start with `held`. Each client decides for itself whether it can follow.
 * - Fields and messages a side does not know are ignored, and an unknown `refused` or `stepDown`
 *   reason means "connect again".
 * - Tabs that share no protocol version still have to hand the database over. What they use for
 *   that never changes: `hello`, `welcome`, `refused`, `held`, `stepDown`, `bye`, the messages and
 *   names in election.ts, how each lock is asked for, the `minnow:*` messages between a page and
 *   its worker (host.ts), and the reload note (superseded-page.ts). `frozen-wire.test-support.ts`
 *   lists each field as 1.0.0 sends it; `owner-frozen-wire.test.ts` and
 *   `owner-frozen-broker.test.ts` hold this build to it.
 *
 * ## Latency
 * Targets for a warm primary-key read from another tab, measured at the client from `query()` to
 * its resolution, in the browser perf lane:
 *
 * | Engine   | Uncontended p50 | Under a concurrent analytic query, p95 | Owner-side work |
 * | -------- | --------------- | -------------------------------------- | --------------- |
 * | Chromium | ≤ 0.25 ms       | ≤ 5 ms                                 | ≤ 10 µs         |
 * | Firefox  | ≤ 0.4 ms        | ≤ 5 ms                                 | ≤ 10 µs         |
 * | WebKit   | ≤ 0.6 ms        | ≤ 5 ms                                 | ≤ 10 µs         |
 *
 * The bare round trip is ~55–65 µs, ~140 µs and ~280 µs (probe), so the path adds nothing it can
 * avoid:
 * - **Client:** `query()` issues the seq and posts synchronously: no await before `postMessage`,
 *   no lock wait (`live: false` is fine), no SQL parsing (prepared statements send an id), no
 *   per-request timer (one shared silence timer).
 * - **Owner:** the port's message handler runs the whole read synchronously: envelope check,
 *   `admit`, the plan-cache hit, a snapshot pin, the executor's synchronous point-read path when
 *   the key index and page cache hit (`EngineSession.runNow`), `settle`, unpin, and one
 *   `postMessage` of `done` with the frame inline. No promise, microtask or timer on the hit path;
 *   a miss falls back to the async run. Strict durability adds no wait: a read snapshot sees only
 *   durable commits.
 * - **Reply:** one message; `columns` omitted when the client already has them for that prepared
 *   statement and catalog version.
 * - **Under load:** cooperative loops yield on `YIELD_INTERVAL_MS` (0.5 ms; scans check between
 *   batches), and the owner handles each message as its own task. On the latency stand-in workload
 *   (`next-owner-latency.spec.ts`), loaded point-read p95 stays ~0.55–0.60 ms on Chromium and
 *   ~2.2 ms on WebKit (both well under the 5 ms target).
 * - On WebKit a busy main thread in the owner's page delays messages to its worker:
 *   outside these targets, documented.
 */
import type { PhysicalType } from "../types.js";
import type { WireError } from "./errors.js";
import type { FramePayload, WireFlat, WireInputColumn } from "./frame.js";
import type { LiveResultBytes } from "./live-bytes.js";

/** A session's transaction state as the owner reports it. */
export type TransactionState = "idle" | "open" | "failed" | "timedOut";

/** Default `transactionIdleTimeoutMs` (0.19's default). */
export const DEFAULT_TRANSACTION_IDLE_TIMEOUT_MS = 30_000;

/**
 * Bumped by every change to a message in this file or in frame.ts, and by every change to what a
 * client may conclude from one: 12 has owners refuse a `queryOnly` statement's sequence mutations,
 * so a client reports a lost `queryOnly` reply's effect as `none` when the read was proven to run
 * outside any transaction (client.ts `changesNothing`); inside one it stays `unknown`, because its
 * error fails the transaction. An owner of 11 does not, and a client of 12 must not reach it.
 *
 * 12 also lets a request list its client's unresolved seqs (`RequestHeader.unresolved`), and then be
 * further past `resolvedThrough` than the window: an owner without it refuses such a request.
 *
 * 13 has the calls that resolve and merge keys, and sends the changed primary keys before the live
 * results of their commit. The owner also counts what a client will keep for a live result
 * (`Done.liveSize`, `Live.size`): a client cannot show a result of an owner that does not say it.
 */
export const PROTOCOL_VERSION = 13;
/**
 * The oldest protocol version this build still speaks (owner and client alike). 1.0 is the first
 * release of the 1.0 protocol chain, so its range is the one version; a later build that keeps
 * reading 13's messages keeps 13 here.
 */
export const MIN_PROTOCOL_VERSION = 13;
/**
 * Optional protocol features this build supports, offered in `hello` and intersected in
 * `welcome`. Additive features land here instead of bumping `PROTOCOL_VERSION`; 1.0 has none.
 */
export const PROTOCOL_CAPABILITIES: readonly string[] = Object.freeze([]);

/** The owner sends `alive` at least this often while a client has requests in flight. */
export const ALIVE_INTERVAL_MS = 1_000;
/**
 * A client with requests in flight that has heard nothing from its owner for this long sends
 * `ping`. Answered: the owner is alive and only slow (the deadline restarts). Unanswered, it checks
 * the host lock: held by another context or by none, the owner was replaced or died, and the
 * client reconnects and resends (see "Liveness" for hidden holders, the backoff and
 * `SILENT_PROBES_LIMIT`). 2.5 × `ALIVE_INTERVAL_MS`: above the worst gap measured between `alive`
 * messages in Chromium and Firefox (1.04 s; headless Playwright, visible tabs: hidden tabs could
 * not be produced there). WebKit's owner sends no `alive` of its own while it runs a long
 * statement, so the probe, not the value, keeps a slow owner's clients connected: a false alarm
 * costs one message, never a reconnect.
 */
export const SILENCE_DEADLINE_MS = 2_500;
/**
 * Unanswered `ping`s after which a client treats its connection as dead, even when its owner still
 * holds the host lock or is the one rediscovery returns: a broker's answer, or a held lock, shows
 * the owner lives, not that the connection does. Per-round wait doubles (`× 1, 2, 4`) only below
 * `MAX_SILENCE_BACKOFF_MS` (or the configured deadline if larger). At defaults (`2.5 s` deadline
 * and `2.5 s` cap), production probes every 2.5 s with no doubling: pings at 2.5 s, 6.0 s and
 * 9.5 s of silence, replacement/failover at 10.5 s.
 */
export const SILENT_PROBES_LIMIT = 3;
/**
 * Upper bound on the per-round wait between silence probes: equals `SILENCE_DEADLINE_MS` (2.5 s),
 * so production probes every 2.5 s (replacing at ~10.5 s, well above a healthy busy owner's < 3 s
 * reply gap) while `× 1, 2, 4` doubling applies only below the cap (e.g. shorter configured
 * deadlines in tests).
 */
export const MAX_SILENCE_BACKOFF_MS = 2_500;
/**
 * How long a client may stay `unreachable` (connector.ts `ConnectorStatus`: no broker answer
 * within `BROKER_REQUEST_BOUND_MS`, or no way to host) with no connection since, before every
 * waiting request fails with `OwnerUnreachableError` (effect `none` if never sent or a read proven
 * to run outside any transaction, `unknown` if sent otherwise) and new ones fail at once, until
 * the next connection.
 */
export const DEFAULT_UNRESPONSIVE_AFTER_MS = 10_000;
/** Default result window: two frames of ~1 MiB, equal to the executor's `RESULT_WINDOW_BYTES`. */
export const DEFAULT_RESULT_WINDOW_BYTES = 2 * 1024 * 1024;
/** A release waits at most this long for a request to ride on. */
export const RELEASE_DELAY_MS = 10;
/** A non-live stream with frames unreleased this long is abandoned. */
export const ABANDONED_STREAM_MS = 30_000;

// --- Values ------------------------------------------------------------------------------------

/**
 * A parameter or input value as it crosses the port (structured clone). Wire value types:
 * int8 takes `bigint` or a safe-integer `number`; TIMESTAMP takes ISO/PostgreSQL text or a `Date`
 * (exact to the ms); NUMERIC takes text or a number; JSON takes text; arrays are JS arrays.
 * The owner converts each value to its slot's type and fails with a bind error naming the
 * parameter or input row, never by re-planning.
 */
export type WireValue =
  null | boolean | number | bigint | string | Date | Uint8Array | readonly WireValue[];

// --- Client → owner ----------------------------------------------------------------------------

export interface Hello {
  readonly t: "hello";
  /** Null only for a fresh client. Reconnects must name the originally opened database. */
  readonly databaseId: bigint | null;
  readonly protocol: number;
  /** The app build (bundle hash or version string); diagnostic only, never compared. */
  readonly build: string;
  /** Hex of the client's 16 random bytes; constant for the page's lifetime (format/ledger.ts). */
  readonly clientId: string;
  /** The name of this client's liveness lock (election.ts `clientLockName`). */
  readonly livenessLock: string;
  /** The owner this client last talked to, if any (diagnostics and step-down accounting). */
  readonly previousOwnerId: string | null;
  /**
   * This connection's generation: 1 for the client's first connection, +1 for each reconnect
   * (format/ledger.ts `SessionRef.generation`). A hello from a newer generation ends the client's
   * older connections to this owner.
   */
  readonly generation: number;
  /** The oldest version this client speaks; absent means `protocol` (a single-version client). */
  readonly minProtocol?: number;
  /** The newest version this client speaks; absent means `protocol`. Equals `protocol` if sent. */
  readonly maxProtocol?: number;
  /** The optional features this client supports (`PROTOCOL_CAPABILITIES`); absent means none. */
  readonly capabilities?: readonly string[];
  /** The client's `ENGINE_VERSION`; absent means 0. */
  readonly engine?: number;
  /** The app's own version, and the oldest one it still works beside; absent means 0. */
  readonly appVersion?: number;
  readonly minAppVersion?: number;
  /**
   * This client does not know that it could run the database, so the owner must not make way for
   * its `minAppVersion`: while the owner's page or a connected tab is too old for it, the owner
   * refuses this `hello` with `olderTabs`. Absent means false: the owner makes way.
   */
  readonly waits?: boolean;
}

/** The newer build an owner makes way for or, where that is the app's, that a client is too old for. */
export interface Successor {
  /** The newest and the oldest protocol it speaks. */
  readonly protocol: number;
  readonly minProtocol: number;
  /** Its `ENGINE_VERSION`. */
  readonly engine: number;
  /** The oldest version of the app that may still use the database; absent means any. */
  readonly minAppVersion?: number;
  /**
   * The client that asked. It holds its liveness lock (election.ts `clientLockName`) until it has
   * an owner again: the others leave the election to it for no longer than that.
   */
  readonly clientId?: string;
}

export interface RequestHeader {
  /** Per-client, increasing in send order; ≥ 1. The ledger sequence. */
  readonly seq: number;
  /** Client clock when first sent; unchanged on retry. */
  readonly sentAtMs: number;
  /** Highest S such that the client holds the terminal reply of every request ≤ S. */
  readonly resolvedThrough: number;
  /**
   * Every seq without its terminal reply when this was sent, in order, this one included; there
   * once the newest is more than `MAX_OUTSTANDING_REQUESTS` past `resolvedThrough`. The client
   * holds the reply of every other seq up to the last (format/ledger.ts "Identity").
   */
  readonly unresolved?: readonly number[];
  /** The sender holds its liveness lock until this request's terminal reply. */
  readonly live: boolean;
  /** Means the same on any connection (see "Exactly-once"). */
  readonly resendable: boolean;
  /** Resent after a reconnect; the first send may or may not have reached an owner. */
  readonly retry: boolean;
  /** The generation of the connection the request was first sent on (≤ the current one). */
  readonly generation: number;
  /**
   * Releases riding on this request: applied before the request runs, as if each had been a
   * `release` signal. Absent or empty when none are pending.
   */
  readonly releases?: ReadonlyArray<{ readonly target: number; readonly through: number }>;
  /**
   * True when the client already requested cancellation for this retried request before reposting
   * it on a replacement connection: the owner still consults the ledger first (to replay a commit
   * that already took effect), and if admitted for execution settles it as cancelled without
   * running it.
   */
  readonly cancelled?: boolean;
}

/**
 * The session a request runs in. Session 0 is the connection's default session: SQL `BEGIN`,
 * `COMMIT` and `ROLLBACK` text act on it, as on a PostgreSQL connection (the Kysely driver relies
 * on this). Sessions ≥ 1 are opened by `begin` with a client-chosen id, so a transaction's
 * statements can be pipelined behind its `begin` without waiting for a reply.
 */
export type SessionId = number;

/** How the rows of a statement come back. */
export interface ResultRequest {
  /** Explicit columnar export: return buffers only when its consumer relinquishes a frame. */
  readonly recycle?: boolean;
  /**
   * Caller buffers every frame and resolves only on `done` (`query()` / `execute()`, never a
   * cursor): the owner may coalesce frames below half the window with the terminal `done` reply
   * so single-frame queries cross the port in one message instead of `rows` + `done`.
   */
  readonly buffered?: boolean;
  /**
   * Unreleased frame bytes the stream may hold before the executor pauses (the executor's
   * `resultWindowBytes`). `DEFAULT_RESULT_WINDOW_BYTES` unless the caller asked for more prefetch.
   */
  readonly windowBytes: number;
  /** Upper bound on rows per frame, if the caller wants smaller frames than the byte target. */
  readonly frameRows: number | null;
  /** Statement returns rows the caller wants (SELECT, or RETURNING). False drops them unsent. */
  readonly wantRows: boolean;
}

/** Runs one SQL statement, by text or by prepared id. */
export interface StatementRequest extends RequestHeader {
  readonly t: "statement";
  readonly session: SessionId;
  /** SQL text. With a prepared id, also serves as its exact fallback after cache eviction or
   * reconnect. Null requires a live connection-owned cache entry. */
  readonly text: string | null;
  readonly prepared: number | null;
  /**
   * Familiar public query/cursor API: the owner refuses non-query plans before any execution and
   * sequence mutations (`nextval()`, 25006) when they run, so the statement writes nothing. Its
   * effect is `none` only outside any transaction: inside one, its error still fails the
   * transaction and its first success fixes the snapshot.
   */
  readonly queryOnly?: boolean;
  /** A callback transaction owns BEGIN/COMMIT/ROLLBACK; SQL savepoints remain allowed. */
  readonly scopedTransaction?: boolean;
  /** Catalog version of the columns the client already holds for `prepared`, or −1. */
  readonly knownColumnsVersion: number;
  readonly params: readonly WireValue[];
  readonly result: ResultRequest;
}

/** Plans `text` and names it `id` (client-chosen, unique on the connection). */
export interface PrepareRequest extends RequestHeader {
  readonly t: "prepare";
  /** Present for facade preparation against this session's catalog, including private DDL. */
  readonly session?: SessionId;
  readonly id: number;
  readonly text: string;
}

/**
 * Opens session `session` (client-chosen, ≥ 1) and its transaction. A read-write transaction
 * waits for the write path's single writer slot (FIFO) and holds it until commit or
 * rollback; `readOnly` only pins a snapshot.
 */
export interface BeginRequest extends RequestHeader {
  readonly t: "begin";
  readonly session: SessionId;
  readonly readOnly: boolean;
}

export interface EndRequest extends RequestHeader {
  readonly t: "commit" | "rollback";
  readonly session: SessionId;
  /** Final callback boundary. Retire after its queue drains; never reuse this session id.
   * The standalone terminal outcome remains retryable through the ordinary request ledger. */
  readonly retire?: boolean;
}

export type WireUpsertConflictOperator = "=" | "<>" | "<" | "<=" | ">" | ">=" | "is" | "is not";

export interface WireUpsertConflictWhere {
  readonly column: string;
  readonly operator: WireUpsertConflictOperator;
  readonly value: WireValue;
}

/**
 * A batch write without SQL: rows as client-owned read-only columns (frame.ts; the client keeps
 * them to resend, so the receiver must never mutate request columns). One transaction unless it
 * runs inside an open session transaction. Counts come back in `done.summary.counts`.
 */
export interface WriteRequest extends RequestHeader {
  readonly t: "write";
  readonly session: SessionId;
  readonly table: string;
  /** `merge` is `mergeKey`: `keys` holds two rows, the source and the target, and nothing else. */
  readonly op: "insert" | "upsert" | "update" | "delete" | "merge";
  /**
   * Input column names, parallel to `columns`. For `delete`, the primary key columns only. For
   * `update`, the primary key columns plus the columns to set.
   */
  readonly names: readonly string[];
  readonly columns: readonly WireInputColumn[];
  readonly rowCount: number;
  /**
   * For `update`: the primary keys of the rows to change, one input column per key column in key
   * order. `names` may then hold key columns: they are new values.
   */
  readonly keys?: readonly WireInputColumn[];
  /** INSERT … ON CONFLICT DO NOTHING semantics for `insert`; ignored otherwise. */
  readonly ignoreConflicts: boolean;
  /** Conditional ON CONFLICT DO UPDATE WHERE predicate for `upsert`; ignored otherwise. */
  readonly conflictWhere?: WireUpsertConflictWhere | null;
  /** Columns to return for each written row, or null. */
  readonly returning: readonly string[] | null;
  readonly result: ResultRequest;
}

/** What a batch write asks for, apart from its transport. */
export type BatchWrite = Pick<
  WriteRequest,
  | "table"
  | "op"
  | "names"
  | "columns"
  | "rowCount"
  | "keys"
  | "ignoreConflicts"
  | "conflictWhere"
  | "returning"
>;

/**
 * Subscribes to a query: the first reply is its result (`rows`/`done`, kept open), then `live`
 * whenever a commit may have changed it. No pin is held between updates: each update is a fresh
 * execution on the newest snapshot. Ends with `done` (after `cancel { close: true }`) or `error`.
 */
export interface SubscribeRequest extends RequestHeader {
  readonly t: "subscribe";
  readonly text: string;
  readonly params: readonly WireValue[];
}

/**
 * Opens the connection's stream of key changes (rekeys and merges, every table), one at most:
 * answered with `keyChangesOpened`, then `keyChanges` for the commits that recorded some, each
 * acknowledged with `liveAck` (`version`: its `through`). A client that shows key changes with live
 * results opens it before it subscribes. Ends with `cancel { close: true }`, `liveEnded` or `error`.
 */
export interface KeyChangesOpenRequest extends RequestHeader {
  readonly t: "keyChangesOpen";
  /**
   * The last ordinal this client delivered from the same database: later changes that are still
   * stored are sent first. Omit it to start with the next commit, and after `databaseReplaced`.
   */
  readonly after?: number;
}

/** Catalog and administration calls whose reply is a structured-clone `value`. */
export interface AdminRequest extends RequestHeader {
  readonly t: "admin";
  /** Inspection is bound to a SQL session; legacy session-free administration omits it. */
  readonly session?: number;
  readonly op: AdminOp;
  readonly args: readonly WireValue[];
}

/** Administration that reads what a SQL session sees; every other op names no session. */
const SESSION_ADMIN_OPS = ["describeCatalog", "explain", "resolveKeys"] as const;
export type SessionAdminOp = (typeof SESSION_ADMIN_OPS)[number];
export const isSessionAdminOp = (op: string): op is SessionAdminOp =>
  (SESSION_ADMIN_OPS as readonly string[]).includes(op);

/**
 * The value of `resolveKeys`, whose args are the table and the keys (composite ones as arrays). A
 * key in no part has not moved, or names no row, and comes back as it was given.
 */
export interface ResolvedKeys {
  /** The primary key's columns. */
  readonly columns: readonly WireColumnMeta[];
  /** `rows`: positions among the keys given; `columns`: their current keys. */
  readonly parts: ReadonlyArray<{
    readonly rows: Uint32Array;
    readonly columns: readonly WireFlat[];
  }>;
}

/**
 * The administrative surface (devtools, Kysely introspection). Each op's argument and value shape
 * is fixed by its client method in api.ts. Snapshot export streams through `rows` frames of bytes.
 */
export type AdminOp =
  | SnapshotOp
  | SessionAdminOp
  | "catalog"
  | "storageStats"
  | "memoryStats"
  | "checkIntegrity"
  | "reindex"
  | "compact"
  | "migrate"
  | "exportSnapshot"
  | "importSnapshot";

export type Request =
  | StatementRequest
  | PrepareRequest
  | BeginRequest
  | EndRequest
  | WriteRequest
  | SubscribeRequest
  | KeyChangesOpenRequest
  | AdminRequest;

export interface Cancel {
  readonly t: "cancel";
  readonly target: number;
  /** End a cursor or subscription normally instead of failing it. */
  readonly close: boolean;
}

/**
 * The client has taken every frame of request `target` with `sequence ≤ through`: the owner calls
 * their `release()`, which returns their bytes to the window. Cumulative and idempotent.
 */
export interface Release {
  readonly t: "release";
  readonly target: number;
  readonly through: number;
}

/** One-use frame capabilities on this connection. Independent of cumulative result credit. */
export interface ReturnBuffers {
  readonly t: "returnBuffers";
  readonly through: number;
  readonly buffers: ReadonlyArray<{ readonly id: number; readonly buffer: ArrayBuffer }>;
}

/**
 * `held: true`: the client now holds its liveness lock, so its outstanding requests and its pins
 * (open transactions, cursors) may be watched. `held: false`, sent before it releases the lock
 * (no pins, nothing in flight): stop watching.
 */
export interface Liveness {
  readonly t: "liveness";
  readonly held: boolean;
}

/**
 * The client has taken live update `version` of subscription `target`: its frames are released
 * and one more update may follow. For the stream of key changes, `version` is the `through` it took.
 */
export interface LiveAck {
  readonly t: "liveAck";
  readonly target: number;
  readonly version: number;
  /** False returns delivery credit while retaining the last successfully installed watermark. */
  readonly accepted?: boolean;
}

export interface Unprepare {
  readonly t: "unprepare";
  readonly id: number;
}

/**
 * Is this connection still there? The owner answers `alive` at once, whatever is in flight. Sent
 * by a client that has heard nothing for its silence deadline (see "Liveness").
 */
export interface Ping {
  readonly t: "ping";
}

/** The client is closing this connection: drop its sessions, cursors, pins and subscriptions. */
export interface Bye {
  readonly t: "bye";
}

export type Signal = Cancel | Release | ReturnBuffers | Liveness | LiveAck | Unprepare | Ping | Bye;

export type ClientMessage = Hello | Request | Signal;

// --- Owner → client ----------------------------------------------------------------------------

export interface OwnerLimits {
  /** format/ledger.ts `MAX_OUTSTANDING_REQUESTS`. */
  readonly maxOutstanding: number;
  /** format/ledger.ts `CLIENT_RETRY_WINDOW_MS`. */
  readonly retryWindowMs: number;
  /** Target bytes of one frame; a single larger row is a frame of one. */
  readonly frameBytes: number;
  readonly aliveIntervalMs: number;
}

export interface Welcome {
  readonly t: "welcome";
  readonly databaseId: bigint;
  /** The negotiated version: the highest both the client's and the owner's ranges hold. */
  readonly protocol: number;
  /** The negotiated capabilities: those both sides listed, in the owner's order. */
  readonly capabilities?: readonly string[];
  readonly build: string;
  /** The owner's `ENGINE_VERSION`; absent means 0. */
  readonly engine?: number;
  /** Random per owner worker; changes on every election. */
  readonly ownerId: string;
  /** The storage fence epoch this owner holds. */
  readonly epoch: number;
  readonly durability: "strict" | "relaxed";
  readonly limits: OwnerLimits;
  /**
   * The Web Locks client id holding the host lock for this owner (`navigator.locks.query()`), or
   * null where the platform does not say. A client whose owner falls silent compares it with the
   * lock's current holder before it gives up on the connection (`SILENCE_DEADLINE_MS`).
   */
  readonly lockHolder: string | null;
}

export interface Refused {
  readonly t: "refused";
  /**
   * - `version`: the client's and the owner's protocol ranges are disjoint; `ownerProtocol` (the
   *   owner's newest version) and `ownerMinProtocol` say which side is newer.
   * - `steppingDown`: this owner is leaving; reconnect through the broker.
   * - `superseded`: the owner makes way for `successor`. A client that shares a protocol with it
   *   connects again; one that does not is refused by the next owner, and must reload then.
   * - `staleGeneration`: this client already connected with this generation or a newer one; the
   *   hello belongs to an ended connection.
   * - `olderTabs`: only for a `hello` that `waits`.
   */
  readonly reason:
    | "version"
    | "steppingDown"
    | "superseded"
    | "staleGeneration"
    | "databaseReplaced"
    | "olderTabs";
  /** The newest version the owner speaks. */
  readonly ownerProtocol: number;
  /** The oldest version the owner speaks; absent means `ownerProtocol`. */
  readonly ownerMinProtocol?: number;
  readonly ownerBuild: string;
  /** With `superseded`. */
  readonly successor?: Successor;
}

/** Output column metadata, sent once per statement (or omitted, see `knownColumnsVersion`). */
export interface WireColumnMeta {
  readonly name: string;
  readonly type: PhysicalType;
  readonly nullable: boolean;
  /** The SQL type name as PostgreSQL prints it (`numeric(10,2)`, `timestamp with time zone`). */
  readonly sqlType: string;
  /**
   * How row access renders an int64-family column: `bigint` (every BIGINT) or `number`
   * (COUNT, and SUM over int2/int4, which are exact-or-RangeError by construction).
   */
  readonly render: "bigint" | "number" | null;
}

/** Whether a command tag's `rowCount` counts affected rows: INSERT, UPDATE, DELETE and MERGE. */
export const countsAffectedRows = (command: string): boolean =>
  /^(?:INSERT|UPDATE|DELETE|MERGE)$/u.test(command);

export interface StatementSummary {
  /** PostgreSQL command tag word: `SELECT`, `INSERT`, `CREATE TABLE`, `BEGIN`, … */
  readonly command: string;
  /** Rows returned (SELECT/RETURNING) or affected (INSERT/UPDATE/DELETE/MERGE), else null. */
  readonly rowCount: number | null;
  /** Per-table affected rows of a committed write; the ledger's `counts`. */
  readonly counts: Readonly<Record<string, number>> | null;
  /** The commit's log sequence number, when this request committed. */
  readonly lsn: number | null;
  /**
   * This reply comes from the ledger: the request had already run. No rows follow. It had
   * committed when `lsn` is set; a statement of a transaction still open (`lsn` null) takes effect
   * only if that transaction commits.
   */
  readonly replayed: boolean;
  /** A cursor or subscription ended by `cancel { close: true }`. */
  readonly closedEarly: boolean;
  /**
   * The session's transaction state after the request, like PostgreSQL's ReadyForQuery: `failed`
   * after an error inside it (25P02 until it ends), `timedOut` after the idle timeout.
   */
  readonly transaction: TransactionState;
  readonly catalogVersion: number;
}

/**
 * Why a request on a session is refused while a cursor holds that session: the owner's answer
 * when the cursor waits for its caller (server.ts `#refuseBehindCursor`), and the client's while
 * its caller still holds an unclosed cursor inside a transaction (client.ts `#heldBy`).
 */
export const CURSOR_HOLDS_SESSION_MESSAGE =
  "This session's cursor is still open. Inside a transaction, and behind a row-locking cursor (FOR UPDATE, FOR SHARE) or a cursor that calls a volatile function (random(), gen_random_uuid()), no other statement can run on the session until the cursor ends: read the cursor to its end or close it (break out of the loop) first, or run the statement on another session";

/** Frames of request `seq`'s rows, in sequence order (all those the stream had queued). */
export interface Rows {
  readonly t: "rows";
  readonly seq: number;
  /** Present on the first message of a result unless the client already has them. */
  readonly columns: readonly WireColumnMeta[] | null;
  /**
   * A cursor that holds its session inside a transaction (server.ts `#holding`): the client
   * refuses that session's later requests, except a rollback, until its caller closes the cursor
   * or reads it to its end, however many rows it has (client.ts `#heldBy`).
   */
  readonly holdsSession?: true;
  readonly frames: readonly FramePayload[];
  /** One capability list per frame, only for explicit recycling exports. */
  readonly bufferIds?: ReadonlyArray<readonly number[]>;
}

export interface Done {
  /** Initial live result acknowledgement token; the request slot itself is settled. */
  readonly liveVersion?: number;
  readonly liveReset?: boolean;
  /** As on `Live`. */
  readonly keysThrough?: number;
  readonly liveSize?: LiveResultBytes;
  readonly t: "done";
  readonly seq: number;
  readonly columns: readonly WireColumnMeta[] | null;
  /**
   * Present when the catalog version the statement was planned at differs from
   * `summary.catalogVersion` (e.g. concurrent DDL while a cursor stayed open), so clients do not
   * cache the older plan's column metadata under the newer summary version.
   */
  readonly columnsCatalogVersion?: number;
  /** The last frames, inline (often the only one: a small result is this one message). */
  readonly frames: readonly FramePayload[];
  readonly bufferIds?: ReadonlyArray<readonly number[]>;
  readonly summary: StatementSummary;
  /** As on `Rows`: a cursor that holds its session inside a transaction. */
  readonly holdsSession?: true;
}

export interface Prepared {
  readonly t: "prepared";
  readonly seq: number;
  readonly id: number;
  readonly columns: readonly WireColumnMeta[];
  readonly parameters: readonly PhysicalType[];
  readonly catalogVersion: number;
  /** The statement may open, end or change a transaction (sequence.ts `isResendable`). */
  readonly controlsTransaction: boolean;
  /**
   * What the statement does to its session's transaction, from the owner's front end: the
   * authority the client uses for a prepared statement after a reconnect (sequence.ts
   * "Statement kinds"). `savepoint` covers SAVEPOINT, RELEASE and ROLLBACK TO.
   */
  readonly statementKind: PreparedStatementKind;
  /** A BEGIN that opens a read-only transaction. */
  readonly readOnly: boolean;
}

/** A statement's effect on its session's transaction, as the owner's front end classified it. */
export type PreparedStatementKind = "begin" | "commit" | "rollback" | "savepoint" | "other";

export interface Value {
  readonly t: "value";
  readonly seq: number;
  readonly value: unknown;
}

export interface Failure {
  readonly t: "error";
  readonly seq: number;
  readonly error: WireError;
  /** Live errors use the same bounded ACK window; returning credit accepts no newer data. */
  readonly liveVersion?: number;
}

/**
 * A new result for subscription `seq`, sent only after the previous version was acknowledged
 * (`liveAck`, which also releases its frames, unless `LIVE_HELD_MS` did before); changes in between coalesce.
 * Unacknowledged subscriptions are dropped after `LIVE_UNACKED_DROP_MS` (election.ts) with
 * `liveEnded`; a client that wakes later resubscribes.
 */
export interface Live {
  readonly reset?: boolean;
  /**
   * The ordinal of the last key change its snapshot shows. The connection's `keyChanges` stream has
   * sent everything up to it before this message, so the key changes of this result are those after
   * the `keysThrough` of the last result the client installed. They are complete also with `reset`.
   */
  readonly keysThrough?: number;
  /**
   * With `keyForwardRetentionMs: 0` only, where nothing is told as a key change: the keys
   * that rows got since the last acknowledged result, so that a keyed diff can name a `rekey`. A
   * merge is not in it: no row got a key.
   */
  readonly rekeys?: readonly KeyChangeRun[];
  /** Snapshot LSN, distinct from the per-subscription acknowledgement token. */
  readonly lsn?: number;
  readonly t: "live";
  readonly seq: number;
  readonly version: number;
  /**
   * Another result of the same turn follows on this connection: the client hands them out together
   * once one without `more` or any other message arrives.
   */
  readonly more?: true;
  /** What the client will keep for this result, which the owner counts (live-bytes.ts). */
  readonly size: LiveResultBytes;
  readonly columns: readonly WireColumnMeta[] | null;
  readonly frames: readonly FramePayload[];
}

/**
 * The answer to `keyChangesOpen`: every change after `through` will be sent. When `through` is above
 * the `after` asked for, the changes in between have expired: the client goes on from `through` and
 * reports nothing for the gap. When it is below, the client lowers its watermark to it.
 */
export interface KeyChangesOpened {
  readonly t: "keyChangesOpened";
  readonly seq: number;
  readonly through: number;
}

/**
 * Key changes in ordinal order, complete through `through` (live-keys.ts `readKeyChanges`). A commit
 * with many comes in several parts. They precede the live results that show the same commit.
 */
export interface KeyChangesUpdate {
  readonly t: "keyChanges";
  readonly seq: number;
  readonly through: number;
  /** Changes before `through` expired before they were sent: `runs` is empty. */
  readonly gap: boolean;
  readonly runs: readonly KeyChangeRun[];
}

export interface LiveEnded {
  readonly t: "liveEnded";
  readonly seq: number;
  readonly reason: "unacknowledged" | "catalogChanged" | "unknown";
}

/** The owner is working on this client's requests (sent while any is in flight), or a `ping`'s answer. */
export interface Alive {
  readonly t: "alive";
}

/** The owner is leaving. Requests without a terminal reply will be resent to the next owner. */
/**
 * The owner rolled back session `session`'s transaction on its own: idle past
 * `transactionIdleTimeoutMs`. Requests on it fail with `TransactionIdleTimeoutError` until the
 * client ends it.
 */
export interface SessionAborted {
  readonly t: "sessionAborted";
  readonly session: SessionId;
  readonly reason: "idleTimeout";
}

export interface StepDown {
  readonly t: "stepDown";
  readonly reason: "freeze" | "pagehide" | "hidden" | "superseded" | "closing" | "lockLost";
  /**
   * The highest request `seq` the owner read on this connection. One first sent on it after that
   * never arrived. Absent means unknown.
   */
  readonly through?: number;
  /** With `superseded`, as in `Refused`. */
  readonly successor?: Successor;
}

/**
 * The owner makes way for a newer build and did not start this request: nothing of it took effect
 * on this connection. It gets no other answer here; the client sends it to the next owner.
 */
export interface Held {
  readonly t: "held";
  readonly seq: number;
}

/**
 * A coordination diagnostic with this context and SessionLostError(effect unknown) means lease
 * release did not settle. Clients fail pending calls before reconnecting.
 * This uses the existing diagnostic wire shape; it is not a successful commit acknowledgement.
 */
export const LEASE_RELEASE_FAILURE_CONTEXT = "lease.release: outcome unknown";

/** The context of the diagnostic an owner sends its clients while storage is full. */
export const STORAGE_FULL_CONTEXT =
  "storage: the browser refused space; writes are refused until space is freed";

/**
 * The context of the diagnostic an owner sends when it stops while storage is full and commits it
 * acknowledged under relaxed durability were never stored: they are gone. Its error is the
 * `StoreQuotaError`. The release itself was clean, so reconnecting is safe.
 */
export const COMMITS_LOST_CONTEXT =
  "storage: relaxed commits were lost because the browser refused space until the owner stopped";

/** A failure that belongs to no request (maintenance, coordination), for `onOwnerError`. */
export interface Diagnostic {
  readonly t: "diagnostic";
  readonly kind: "uncaught" | "unhandledRejection" | "maintenance" | "coordination";
  readonly context: string;
  readonly error: WireError;
}

export type Reply = Rows | Done | Prepared | Value | Failure;

export interface DatabaseReplaced {
  readonly t: "databaseReplaced";
}
export type OwnerMessage =
  | Welcome
  | Refused
  | Reply
  | Live
  | LiveEnded
  | KeyChangesOpened
  | KeyChangesUpdate
  | Alive
  | SessionAborted
  | StepDown
  | Held
  | Diagnostic
  | DatabaseReplaced
  | { readonly t: "connectionReset" };

// --- Parsing -----------------------------------------------------------------------------------

/** A message that is not a protocol message or breaks its shape: the connection is closed. */
export class ProtocolError extends MinnowError {
  readonly code = "MINNOW_PROTOCOL";
  constructor(message: string) {
    super(message);
    this.name = "ProtocolError";
  }
}

const CLIENT_KINDS = new Set<string>([
  "hello",
  "statement",
  "prepare",
  "begin",
  "commit",
  "rollback",
  "write",
  "subscribe",
  "keyChangesOpen",
  "admin",
  "cancel",
  "release",
  "returnBuffers",
  "liveness",
  "liveAck",
  "unprepare",
  "ping",
  "bye",
]);

const HEADER_KINDS = new Set<string>([
  "statement",
  "prepare",
  "begin",
  "commit",
  "rollback",
  "write",
  "subscribe",
  "keyChangesOpen",
  "admin",
]);

/** An inclusive range of protocol versions one side speaks. */
export interface ProtocolRange {
  readonly min: number;
  readonly max: number;
}

const isProtocolVersion = (value: unknown): value is number =>
  typeof value === "number" && Number.isSafeInteger(value) && value >= 1;

/**
 * The range a `hello` offers: `[minProtocol ?? protocol, maxProtocol ?? protocol]`. A hello from
 * a single-version client (no `minProtocol`/`maxProtocol`) offers just `protocol`. Throws
 * `ProtocolError` on a malformed range: a bound that is not a positive safe integer, `min > max`,
 * or a `protocol` outside it.
 */
export function helloProtocolRange(hello: Hello): ProtocolRange {
  const protocol: unknown = hello.protocol;
  if (!isProtocolVersion(protocol))
    throw new ProtocolError("Hello protocol must be a positive integer");
  const min: unknown = hello.minProtocol ?? protocol;
  const max: unknown = hello.maxProtocol ?? protocol;
  if (!isProtocolVersion(min) || !isProtocolVersion(max))
    throw new ProtocolError("Hello minProtocol and maxProtocol must be positive integers");
  if (min > max) throw new ProtocolError("Hello minProtocol must not exceed maxProtocol");
  if (protocol < min || protocol > max)
    throw new ProtocolError("Hello protocol must lie within [minProtocol, maxProtocol]");
  return { min, max };
}

/**
 * The version a client and an owner agree on: the highest both ranges hold, or `null` when they
 * are disjoint (the owner refuses with `version`).
 */
export function negotiateProtocol(client: ProtocolRange, owner: ProtocolRange): number | null {
  const negotiated = Math.min(client.max, owner.max);
  return negotiated >= Math.max(client.min, owner.min) ? negotiated : null;
}

/**
 * The capabilities both sides support, in `owner`'s order, without duplicates. `client` is wire
 * input: anything but an array of strings (absent included) offers none, and a non-array that is
 * present throws `ProtocolError`.
 */
export function negotiateCapabilities(
  owner: readonly string[],
  client: unknown,
): readonly string[] {
  if (client === undefined) return [];
  if (!Array.isArray(client) || client.some((item) => typeof item !== "string"))
    throw new ProtocolError("Hello capabilities must be an array of strings");
  const offered = new Set<unknown>(client);
  const agreed: string[] = [];
  for (const capability of owner)
    if (offered.has(capability) && !agreed.includes(capability)) agreed.push(capability);
  return agreed;
}

const isSeq = (value: unknown): value is number =>
  typeof value === "number" && Number.isSafeInteger(value) && value >= 1;

/**
 * Checks the envelope of an incoming client message: its kind, and for requests the header. The
 * owner runs it on every message before anything else; payload fields are checked where they are
 * used (a bad parameter is a bind error on that request, not a protocol error).
 */
export function parseClientMessage(value: unknown): ClientMessage {
  if (typeof value !== "object" || value === null) throw new ProtocolError("Not a message");
  const kind = (value as { t?: unknown }).t;
  if (typeof kind !== "string" || !CLIENT_KINDS.has(kind))
    throw new ProtocolError(`Unknown message kind ${String(kind)}`);
  if (HEADER_KINDS.has(kind)) {
    const header = value as Partial<RequestHeader>;
    if (!isSeq(header.seq)) throw new ProtocolError("Request seq must be a positive integer");
    if (typeof header.sentAtMs !== "number" || !Number.isFinite(header.sentAtMs))
      throw new ProtocolError("Request sentAtMs must be a finite number");
    if (
      typeof header.resolvedThrough !== "number" ||
      !Number.isSafeInteger(header.resolvedThrough) ||
      header.resolvedThrough < 0 ||
      header.resolvedThrough >= header.seq
    )
      throw new ProtocolError("Request resolvedThrough must be in [0, seq)");
    const unresolved: unknown = header.unresolved;
    if (
      unresolved !== undefined &&
      (!Array.isArray(unresolved) ||
        !unresolved.every(isSeq) ||
        unresolved.some((seq, at) => at > 0 && seq <= Number(unresolved[at - 1])) ||
        !unresolved.includes(header.seq))
    )
      throw new ProtocolError("Request unresolved must list seqs in order, its own among them");
    if (
      typeof header.generation !== "number" ||
      !Number.isSafeInteger(header.generation) ||
      header.generation < 1
    )
      throw new ProtocolError("Request generation must be a positive integer");
    if (
      typeof header.live !== "boolean" ||
      typeof header.resendable !== "boolean" ||
      typeof header.retry !== "boolean"
    )
      throw new ProtocolError("Request live, resendable and retry must be booleans");
    if (header.cancelled !== undefined && typeof header.cancelled !== "boolean")
      throw new ProtocolError("Request cancelled must be a boolean");
    const releases = (header as { releases?: unknown }).releases;
    if (
      releases !== undefined &&
      (!Array.isArray(releases) ||
        releases.some(
          (release: unknown) =>
            typeof release !== "object" ||
            release === null ||
            !isSeq((release as { target?: unknown }).target) ||
            typeof (release as { through?: unknown }).through !== "number",
        ))
    )
      throw new ProtocolError("Request releases must be { target, through } pairs");
  }
  if (kind === "statement") {
    const stmt = value as { text?: unknown; queryOnly?: unknown; scopedTransaction?: unknown };
    if (stmt.text !== null && typeof stmt.text !== "string")
      throw new ProtocolError("Statement text must be a string or null");
    if ("queryOnly" in value && typeof stmt.queryOnly !== "boolean")
      throw new ProtocolError("Statement queryOnly must be a boolean");
    if ("scopedTransaction" in value && typeof stmt.scopedTransaction !== "boolean")
      throw new ProtocolError("Statement scopedTransaction must be a boolean");
  }
  if (kind === "prepare" && typeof (value as { text?: unknown }).text !== "string")
    throw new ProtocolError("Prepare text must be a string");
  if (kind === "subscribe" && typeof (value as { text?: unknown }).text !== "string")
    throw new ProtocolError("Subscribe text must be a string");
  if (kind === "keyChangesOpen") {
    const { after } = value as { after?: unknown };
    if (after !== undefined && !(Number.isSafeInteger(after) && (after as number) >= 0))
      throw new ProtocolError("keyChangesOpen needs an ordinal or none");
  }
  if (kind === "hello" && (value as Partial<Hello>).protocol === undefined)
    throw new ProtocolError("Hello without a protocol version");
  if (kind === "returnBuffers") {
    const message = value as Partial<ReturnBuffers>;
    if (
      !Number.isSafeInteger(message.through) ||
      (message.through ?? -1) < 0 ||
      !Array.isArray(message.buffers) ||
      message.buffers.some(
        (item: unknown) =>
          typeof item !== "object" ||
          item === null ||
          !Number.isSafeInteger((item as { id?: unknown }).id) ||
          !((item as { buffer?: unknown }).buffer instanceof ArrayBuffer),
      )
    )
      throw new ProtocolError("Invalid frame buffer return");
  }
  return value as ClientMessage;
}
