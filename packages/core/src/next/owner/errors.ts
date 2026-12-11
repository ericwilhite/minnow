import {
  SnapshotHandleError,
  SnapshotScopeError,
  SnapshotFormatError,
  SnapshotBudgetError,
  LegacySnapshotError,
  SnapshotSourceChangedError,
} from "../snapshot-errors.js";
import { WritePathFailedError } from "../access/write-path.js";
import { DurableFormatError } from "../durable-format.js";
import { ManifestCorruptionError } from "../format/bytes.js";
import { LogCorruptionError } from "../format/log-frame.js";
/**
 * Errors of the owner/client boundary, and how any error crosses the port.
 *
 * - On the wire an error is a `WireError`: 0.19's `SerializedError` (worker-protocol), which
 *   keeps the name, message, cloneable own properties (`code` among them), the `cause` chain and
 *   `DOMException` identity. The client rehydrates it against a registry, so `instanceof` works and
 *   the stack is the owner's.
 * - Every class here has a stable `code` (`MINNOW_…`) and a literal `name`; match on either. The
 *   class identity holds only inside one realm; across the port it is the registry's.
 * - A silent owner fails sent, classified mutations with `OutcomeUnknownError`
 *   (`reason: "unresponsive"`), carrying the connector's reachability error as `cause`.
 *   Low-level reads retain their reachability errors.
 * - Errors from the SQL front end, the executor and storage cross the same way; the client's
 *   registry includes their classes (composition, Phase 2).
 */
import {
  OwnerUnresponsiveError,
  RequestExpiredError,
  SessionLostError,
  DatabaseReplacedError,
} from "../errors.js";
import {
  rehydrateError,
  serializeError,
  type ErrorRegistry,
  type SerializedError,
} from "../../worker-protocol/index.js";

/** Defined once for every track (next/errors.ts); re-exported for the client API. */
export {
  OwnerUnresponsiveError,
  RequestExpiredError,
  SessionLostError,
  DatabaseReplacedError,
  WritePathFailedError,
  DurableFormatError,
  ManifestCorruptionError,
  LogCorruptionError,
};

const matchesWireError = (
  prototype: object,
  instance: unknown,
  name: string,
  code: string,
): boolean =>
  (typeof instance === "object" &&
    instance !== null &&
    Object.prototype.isPrototypeOf.call(prototype, instance)) ||
  (instance instanceof Error &&
    instance.name === name &&
    (instance as { code?: unknown }).code === code);

/**
 * Page-safe wire classes for storage and spill errors whose owner-side implementations live under
 * `storage/` or `spill/` (client bundles must not pull in storage/spill implementations; see
 * `client-isolation.test.ts` and `entries.test.ts`). Across the wire `fromWireError` rehydrates
 * them with exact `name`, `code`, `cause` and own fields.
 */
export class SpaceFailedError extends Error {
  readonly code = "MINNOW_SPACE_FAILED";
  override readonly name = "SpaceFailedError";
  constructor(cause?: unknown) {
    super("The extent space failed after a rejected publish; reopen the store", { cause });
  }
  static override [Symbol.hasInstance](instance: unknown): boolean {
    return matchesWireError(
      SpaceFailedError.prototype,
      instance,
      "SpaceFailedError",
      "MINNOW_SPACE_FAILED",
    );
  }
}

export class StoreQuotaError extends Error {
  readonly code = "MINNOW_STORE_QUOTA";
  override readonly name = "StoreQuotaError";
  static override [Symbol.hasInstance](instance: unknown): boolean {
    return matchesWireError(
      StoreQuotaError.prototype,
      instance,
      "StoreQuotaError",
      "MINNOW_STORE_QUOTA",
    );
  }
}

export class SpillQuotaError extends Error {
  readonly code = "MINNOW_SPILL_QUOTA";
  override readonly name = "SpillQuotaError";
  static override [Symbol.hasInstance](instance: unknown): boolean {
    return matchesWireError(
      SpillQuotaError.prototype,
      instance,
      "SpillQuotaError",
      "MINNOW_SPILL_QUOTA",
    );
  }
}

export class StoreCorruptionError extends Error {
  readonly code = "MINNOW_STORE_CORRUPT";
  override readonly name = "StoreCorruptionError";
  static override [Symbol.hasInstance](instance: unknown): boolean {
    return matchesWireError(
      StoreCorruptionError.prototype,
      instance,
      "StoreCorruptionError",
      "MINNOW_STORE_CORRUPT",
    );
  }
}

export class LegacyDataError extends Error {
  readonly code = "MINNOW_LEGACY_DATA";
  override readonly name = "LegacyDataError";
  readonly store: "opfs" | "indexeddb";
  readonly location: string;
  constructor(store: "opfs" | "indexeddb", location: string) {
    super(
      `The database at ${store === "opfs" ? "OPFS" : "IndexedDB"} "${location}" was written by Minnow 0.x; Minnow 1.0 does not open it. The old data has not been changed. Use a new database name or explicitly delete the old database.`,
    );
    this.store = store;
    this.location = location;
  }
  static override [Symbol.hasInstance](instance: unknown): boolean {
    return matchesWireError(
      LegacyDataError.prototype,
      instance,
      "LegacyDataError",
      "MINNOW_LEGACY_DATA",
    );
  }
}

export type WireError = SerializedError;

export const toWireError = (error: unknown): WireError => serializeError(error);
export const fromWireError = (error: WireError, registry: ErrorRegistry): Error =>
  rehydrateError(error, registry);

/**
 * The write had already committed (its reply was lost with a connection, and the retry was
 * answered from the request ledger), and it returned rows the caller asked for. Requested
 * RETURNING rows are not kept. Only a committed write is reported this way; a statement of a
 * transaction that is still open gets `StatementWithoutResultError`. `counts` are the original
 * affected rows per table.
 */
export class CommittedWithoutResultError extends Error {
  readonly code = "MINNOW_COMMITTED_WITHOUT_RESULT";
  override readonly name = "CommittedWithoutResultError";
  readonly counts: Readonly<Record<string, number>>;
  constructor(counts: Readonly<Record<string, number>>) {
    super("The write committed, but its returned rows were lost with the connection");
    this.counts = counts;
  }
}

/**
 * A statement of a transaction that is still open had already run (its reply was lost, and the
 * duplicate was answered from the request ledger), and it returned rows the caller asked for.
 * Its returned rows are not kept. It says nothing about durability: the statement takes effect
 * only if its transaction commits, and a ROLLBACK undoes it. `counts` are the statement's affected
 * rows per table.
 */
export class StatementWithoutResultError extends Error {
  readonly code = "MINNOW_STATEMENT_WITHOUT_RESULT";
  override readonly name = "StatementWithoutResultError";
  readonly counts: Readonly<Record<string, number>>;
  constructor(counts: Readonly<Record<string, number>>) {
    super(
      "The statement ran in the open transaction, but its returned rows were lost; it takes effect only if the transaction commits",
    );
    this.counts = counts;
  }
}

/**
 * Whether a write committed cannot be learned now.
 * - `unresponsive`: the owner went silent (`cause` preserves the reachability error) while the write
 *   was in flight. It may still commit when the owner thaws; the client keeps its seq unresolved
 *   and collects the terminal reply in the background, so the ledger stays exact.
 * - `expired`: no owner answered within the retry window (format/ledger.ts
 *   `CLIENT_RETRY_WINDOW_MS`), so the ledger can no longer say.
 * `queryOnly` requests (`query()`, `cursor()`) never get this error; they keep their reachability
 * error. Any `execute()` statement (`queryOnly: false`) may write and receives this error on
 * `giveUp()`, retaining its wire seq for late terminal collection.
 */
export class OutcomeUnknownError extends Error {
  readonly code = "MINNOW_OUTCOME_UNKNOWN";
  override readonly name = "OutcomeUnknownError";
  readonly reason: "unresponsive" | "expired";
  constructor(reason: "unresponsive" | "expired", options?: ErrorOptions) {
    super(
      reason === "unresponsive"
        ? "The database owner stopped answering; the write may still commit"
        : "No database owner answered within the retry window; the write may or may not have committed",
      options,
    );
    this.reason = reason;
  }
}

/**
 * A snapshot import tried to publish the new database, the store failed, and the store shows that
 * nothing was published: the old database stands, unchanged. `cause` is the storage (or memory)
 * error. Only an import that attempted to publish answers this way (lead ruling 2026-12-01, #71
 * r11 review: a bare storage error after an attempt could not say which database is live); one
 * that failed before attempting answers with the failure itself, and one the caller cancelled
 * with the caller's reason. SQLSTATE 58030 (io_error), or the cause's own when it has one.
 */
export class ImportNotPublishedError extends Error {
  readonly code = "MINNOW_IMPORT_NOT_PUBLISHED";
  readonly sqlState: string;
  override readonly name = "ImportNotPublishedError";
  /**
   * When reopening the old database failed too (a memory refusal, say): that error. `cause` stays
   * the storage error that stopped the publish (#71 r12 review P3: the reopen's refusal took its
   * place, and with it the SQLSTATE).
   */
  readonly reopenError?: unknown;
  constructor(options?: ErrorOptions & { readonly reopenError?: unknown }) {
    super(
      "The snapshot import was not published: the store failed as it published, and the old " +
        "database stands unchanged",
      options,
    );
    const own = (options?.cause as { sqlState?: unknown } | null | undefined)?.sqlState;
    this.sqlState = typeof own === "string" ? own : "58030";
    if (options?.reopenError !== undefined) this.reopenError = options.reopenError;
  }
}

/**
 * Whether a snapshot import replaced the database cannot be known now: it was cancelled or could
 * not reopen, and the owner could not tell from the store whether the replacement was published
 * (its deciding read failed). `cause` is the storage or memory error. The owner stepped down: a
 * fresh open (reconnect) reads whichever database is live, the old one or the imported one, so
 * check before importing again (SQLSTATE 40003, PostgreSQL's statement_completion_unknown).
 */
export class ImportOutcomeUnknownError extends Error {
  readonly code = "MINNOW_IMPORT_OUTCOME_UNKNOWN";
  readonly sqlState = "40003";
  override readonly name = "ImportOutcomeUnknownError";
  constructor(options?: ErrorOptions) {
    super(
      "Whether the snapshot import replaced the database is unknown: the owner could not read " +
        "which root is published. Open the database again: it opens whichever database is live",
      options,
    );
  }
}

/**
 * Stopped by cancellation, with no effect. A caller that cancelled through an `AbortSignal` gets
 * the signal's reason instead (as `fetch` does); this class is what crosses the wire.
 */
export class CancelledError extends Error {
  readonly code = "MINNOW_CANCELLED";
  readonly sqlState = "57014";
  override readonly name = "CancelledError";
  constructor() {
    super("The request was cancelled before it took effect");
  }
}

/**
 * A newer build of the app owns the database, or is taking it over: this client's build can no
 * longer talk to it. In `whenSuperseded: "reload"` mode the page reloads (at most once a minute);
 * otherwise every call fails with this until the page reloads. (0.19: `StorageConnectionClosedError`
 * with `reason: "superseded"`.)
 */
export class SupersededError extends Error {
  readonly code = "MINNOW_SUPERSEDED";
  override readonly name = "SupersededError";
  readonly ownerProtocol: number;
  constructor(ownerProtocol: number) {
    super("A newer build of this app owns the database; reload the page");
    this.ownerProtocol = ownerProtocol;
  }
}

/**
 * No database owner could be reached or started: another context owns it and cannot be reached,
 * none was found within the discovery bound, or this context's own owner did not start. `detail`
 * says which.
 */
export class OwnerUnreachableError extends Error {
  readonly code = "MINNOW_OWNER_UNREACHABLE";
  override readonly name = "OwnerUnreachableError";
  /** The request it failed, when it failed one (connector.ts "unresponsive"). */
  readonly sequence: number | null;
  /**
   * What is known about that request's effect, as `SessionLostError.effect`. `none`: it was never
   * sent on any connection, or it was a read outside any transaction (`query()`, `cursor()`), so
   * nothing took effect; rows it already delivered are incomplete. `unknown`: it was sent and
   * never answered; it may have taken effect: check before retrying. `none` when no request failed (a connection attempt).
   */
  readonly effect: "none" | "unknown";
  /** Why the owner could not be reached, without the request part. */
  readonly detail: string;
  constructor(
    detail: string,
    options: {
      readonly sequence?: number;
      readonly effect?: "none" | "unknown";
      /** It was sent, but as a read outside any transaction: `effect` is `none`. */
      readonly read?: boolean;
    } = {},
  ) {
    const effect = options.effect ?? "none";
    super(
      `The database owner cannot be reached: ${detail}` +
        (options.sequence === undefined
          ? ""
          : effect === "none"
            ? options.read === true
              ? `; request ${String(options.sequence)} was a read outside any transaction and changed nothing; discard any rows it already returned before running it again`
              : `; request ${String(options.sequence)} was never sent, so nothing took effect`
            : `; request ${String(options.sequence)} was sent and never answered: it may have taken effect, check before retrying`),
    );
    this.sequence = options.sequence ?? null;
    this.effect = effect;
    this.detail = detail;
  }
}

/** The client was closed; nothing more can be sent. */
export class ClientClosedError extends Error {
  readonly code = "MINNOW_CLIENT_CLOSED";
  override readonly name = "ClientClosedError";
  constructor() {
    super("The database client is closed");
  }
}

/**
 * The session's transaction sat idle past `transactionIdleTimeoutMs` and was rolled back (ruling
 * R16.7; SQLSTATE 25P03, PostgreSQL's idle-in-transaction timeout). Every request on the session
 * fails with this until the client ends the transaction with ROLLBACK (or COMMIT, which commits
 * nothing). Nothing of the transaction took effect.
 */
export class TransactionIdleTimeoutError extends Error {
  readonly code = "MINNOW_TRANSACTION_IDLE_TIMEOUT";
  override readonly name = "TransactionIdleTimeoutError";
  readonly sqlState = "25P03";
  readonly timeoutMs: number;
  constructor(timeoutMs: number) {
    super(
      `The transaction was idle for more than ${String(timeoutMs)} ms and was rolled back; nothing of it took effect`,
    );
    this.timeoutMs = timeoutMs;
  }
}

/** SAVEPOINT, RELEASE or ROLLBACK TO outside a transaction (PostgreSQL 25P01). */
export class NoActiveTransactionError extends Error {
  readonly code = "MINNOW_NO_ACTIVE_TRANSACTION";
  override readonly name = "NoActiveTransactionError";
  readonly sqlState = "25P01";
  constructor(command: string) {
    super(`${command} can only be used in transaction blocks`);
  }
}

/** RELEASE or ROLLBACK TO a savepoint that does not exist (PostgreSQL 3B001). */
export class SavepointNotFoundError extends Error {
  readonly code = "MINNOW_SAVEPOINT_NOT_FOUND";
  override readonly name = "SavepointNotFoundError";
  readonly sqlState = "3B001";
  constructor(name: string) {
    super(`savepoint "${name}" does not exist`);
  }
}

/**
 * The owner refused the connection (protocol.ts `refused`): another protocol version, or the
 * owner is stepping down or superseded. The connector decides what follows (election.ts "Version
 * skew").
 */
export class ConnectionRefusedError extends Error {
  readonly code = "MINNOW_CONNECTION_REFUSED";
  override readonly name = "ConnectionRefusedError";
  readonly reason: "version" | "steppingDown" | "superseded" | "staleGeneration";
  readonly ownerProtocol: number;
  constructor(
    reason: "version" | "steppingDown" | "superseded" | "staleGeneration",
    ownerProtocol: number,
  ) {
    super(
      `The database owner refused the connection: ${reason} (owner protocol ${String(ownerProtocol)})`,
    );
    this.reason = reason;
    this.ownerProtocol = ownerProtocol;
  }
}

/** A statement inside a failed transaction (PostgreSQL 25P02): only ROLLBACK ends it. */
export class InFailedTransactionError extends Error {
  readonly code = "MINNOW_IN_FAILED_TRANSACTION";
  override readonly name = "InFailedTransactionError";
  readonly sqlState = "25P02";
  constructor() {
    super(
      "The current transaction is aborted; commands are ignored until the end of the transaction block",
    );
  }
}

/** A transaction attribute change forbidden by PostgreSQL snapshot/subtransaction rules (25001). */
export class TransactionModeError extends Error {
  readonly code = "MINNOW_TRANSACTION_MODE";
  override readonly name = "TransactionModeError";
  readonly sqlState = "25001";
  constructor(message = "The transaction mode cannot be changed here") {
    super(message);
  }
}

/** A write inside a READ ONLY transaction (PostgreSQL 25006). */
export class ReadOnlyTransactionError extends Error {
  readonly code = "MINNOW_READ_ONLY_TRANSACTION";
  override readonly name = "ReadOnlyTransactionError";
  readonly sqlState = "25006";
  constructor(command: string) {
    super(`Cannot execute ${command} in a read-only transaction`);
  }
}

/** currval or lastval before nextval in this session (PostgreSQL 55000). */
export class SequenceStateError extends Error {
  readonly code = "MINNOW_SEQUENCE_STATE";
  override readonly name = "SequenceStateError";
  readonly sqlState = "55000";
  constructor(fn: "currval" | "lastval", sequenceId: number | null) {
    super(
      fn === "currval"
        ? `currval of sequence ${String(sequenceId)} is not yet defined in this session`
        : "lastval is not yet defined in this session",
    );
  }
}

/**
 * The answer to a duplicate of a request that failed: the ledger keeps the failure's code, not the
 * whole error, so the client gets this with the original `code` (format/ledger.ts `failed`).
 */
export class RecordedFailureError extends Error {
  override readonly name = "RecordedFailureError";
  readonly code: string;
  constructor(code: string) {
    super(`The request already failed with ${code}; this is its recorded outcome`);
    this.code = code;
  }
}

/** Whether `error` (or its cause chain) is a sticky write-path or extent-space failure. */
export function isFatalWriteFailure(error: unknown): boolean {
  let current: unknown = error;
  for (let depth = 0; depth < 8 && typeof current === "object" && current !== null; depth++) {
    const record = current as { name?: unknown; code?: unknown; cause?: unknown };
    if (
      record.code === "MINNOW_WRITE_PATH_FAILED" ||
      record.code === "MINNOW_SPACE_FAILED" ||
      record.name === "WritePathFailedError" ||
      record.name === "SpaceFailedError"
    )
      return true;
    current = record.cause;
  }
  return false;
}

/** The classes above, keyed by name, for `fromWireError`. */
export const ownerErrorRegistry: ErrorRegistry = new Map<string, new (...args: never[]) => Error>([
  ["DatabaseReplacedError", DatabaseReplacedError],
  ["SnapshotSourceChangedError", SnapshotSourceChangedError],
  ["SnapshotHandleError", SnapshotHandleError],
  ["SnapshotScopeError", SnapshotScopeError],
  ["SnapshotFormatError", SnapshotFormatError],
  ["SnapshotBudgetError", SnapshotBudgetError],
  ["LegacySnapshotError", LegacySnapshotError],
  ["OwnerUnresponsiveError", OwnerUnresponsiveError],
  ["SessionLostError", SessionLostError],
  ["CommittedWithoutResultError", CommittedWithoutResultError],
  ["StatementWithoutResultError", StatementWithoutResultError],
  ["OutcomeUnknownError", OutcomeUnknownError],
  ["ImportOutcomeUnknownError", ImportOutcomeUnknownError],
  ["ImportNotPublishedError", ImportNotPublishedError],
  ["RequestExpiredError", RequestExpiredError],
  ["CancelledError", CancelledError],
  ["SupersededError", SupersededError],
  ["OwnerUnreachableError", OwnerUnreachableError],
  ["ClientClosedError", ClientClosedError],
  ["TransactionIdleTimeoutError", TransactionIdleTimeoutError],
  ["InFailedTransactionError", InFailedTransactionError],
  ["NoActiveTransactionError", NoActiveTransactionError],
  ["SavepointNotFoundError", SavepointNotFoundError],
  ["ReadOnlyTransactionError", ReadOnlyTransactionError],
  ["TransactionModeError", TransactionModeError],
  ["SequenceStateError", SequenceStateError],
  ["RecordedFailureError", RecordedFailureError],
  ["ConnectionRefusedError", ConnectionRefusedError],
  ["WritePathFailedError", WritePathFailedError],
  ["SpaceFailedError", SpaceFailedError],
  ["StoreQuotaError", StoreQuotaError],
  ["SpillQuotaError", SpillQuotaError],
  ["StoreCorruptionError", StoreCorruptionError],
  ["LogCorruptionError", LogCorruptionError],
  ["ManifestCorruptionError", ManifestCorruptionError],
  ["DurableFormatError", DurableFormatError],
  ["LegacyDataError", LegacyDataError],
]);
