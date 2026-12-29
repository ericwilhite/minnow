import { MinnowError } from "../../minnow-error.js";
import {
  SnapshotHandleError,
  SnapshotScopeError,
  SnapshotFormatError,
  SnapshotBudgetError,
  LegacySnapshotError,
  SnapshotSourceChangedError,
  SnapshotVersionError,
} from "../snapshot-errors.js";
import { SequenceExhaustedError, WritePathFailedError } from "../access/write-path.js";
import {
  BatchTooLargeError,
  CardinalityViolationError,
  CheckViolationError,
  ClosedSetViolationError,
  ForeignKeyViolationError,
  NotNullViolationError,
  RestrictViolationError,
  UniqueViolationError,
} from "../access/modify.js";
import {
  CannotConvertError,
  CardinalityError,
  DatetimeOverflowError,
  DivisionByZeroError,
  ExecutionError,
  NumericOutOfRangeError,
  ParameterBindError,
  PlanStaleError,
  QueryCancelledError,
} from "../exec/errors.js";
import { PlanningError } from "../planning-error.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { InvalidStoreNameError } from "../store-name.js";
import { DatetimeSyntaxError } from "../temporal.js";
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
 * - Errors from planning, the executor, constraints and storage cross the same way; the client's
 *   registry includes their classes, so `instanceof MinnowError` and `instanceof` the specific
 *   class both hold on the client, with `code` and `sqlState` preserved.
 */
import {
  SpaceFailedError,
  StoreQuotaError,
  SpillQuotaError,
  StoreCorruptionError,
  StorageUnresponsiveError,
  StoreLockedError,
  LegacyDataError,
  StoreConflictError,
} from "../storage-errors.js";
import {
  DatabaseIdentityExhaustedError,
  DurableFormatError,
  IndexKeyLimitError,
  LogCorruptionError,
  ManifestCorruptionError,
  OriginPersistenceRequiredError,
  OwnerUnresponsiveError,
  RequestExpiredError,
  SessionLostError,
  DatabaseReplacedError,
  UnsupportedCatalogError,
  UnsupportedEncodingError,
  UnsupportedPlanError,
} from "../errors.js";
import type { Key } from "./api.js";
export interface WireError {
  name: string;
  message: string;
  stack?: string;
  props?: Record<string, unknown>;
  domException?: true;
  cause?: WireError;
}

export type ErrorRegistry = ReadonlyMap<string, new (...args: never[]) => Error>;

const MAX_SERIALIZED_CAUSE_DEPTH = 8;

const builtinErrorNames = new Set([
  "TypeError",
  "RangeError",
  "SyntaxError",
  "ReferenceError",
  "EvalError",
  "URIError",
  "AggregateError",
]);

function serializeWireError(error: unknown, depth = 0): WireError {
  if (typeof DOMException !== "undefined" && error instanceof DOMException) {
    return {
      name: error.name,
      message: error.message,
      domException: true,
      ...(typeof error.stack === "string" ? { stack: error.stack } : {}),
    };
  }
  if (!(error instanceof Error)) {
    return { name: "Error", message: String(error) };
  }
  const props: Record<string, unknown> = {};
  for (const key of Object.keys(error)) {
    if (key === "name" || key === "message" || key === "stack" || key === "cause") continue;
    const value = (error as unknown as Record<string, unknown>)[key];
    try {
      structuredClone(value);
      props[key] = value;
    } catch {
      // Drop non-cloneable fields so postMessage succeeds.
    }
  }
  // A non-Error object cause (MemoryAdmissionError's figures, say) has nothing an `Error` could
  // carry but "[object Object]": it is dropped, and the error's own fields cross instead.
  const cause =
    error.cause === undefined ||
    depth >= MAX_SERIALIZED_CAUSE_DEPTH ||
    (typeof error.cause === "object" &&
      error.cause !== null &&
      !(error.cause instanceof Error) &&
      !(typeof DOMException !== "undefined" && error.cause instanceof DOMException))
      ? undefined
      : serializeWireError(error.cause, depth + 1);
  return {
    name: error.name,
    message: error.message,
    ...(error.stack === undefined ? {} : { stack: error.stack }),
    ...(Object.keys(props).length === 0 ? {} : { props }),
    ...(cause === undefined ? {} : { cause }),
  };
}

function hasMinnowCode({ props }: WireError): boolean {
  return typeof props?.code === "string" && props.code.startsWith("MINNOW_");
}

function rehydrateWireError(serialized: WireError, registry: ErrorRegistry): Error {
  const cause =
    serialized.cause === undefined ? undefined : rehydrateWireError(serialized.cause, registry);
  if (serialized.domException === true) {
    const exception = new DOMException(serialized.message, serialized.name);
    if (cause !== undefined) {
      Object.defineProperty(exception, "cause", {
        value: cause,
        writable: true,
        configurable: true,
      });
    }
    return exception;
  }
  const constructor = registry.get(serialized.name);
  // Allocate a real `Error` instance first so it owns the engine's `[[ErrorData]]` internal slot
  // (`Error.isError(err) === true`, `structuredClone(err)` keeps name/message/stack, and live
  // errors always have a stack even if none crossed the wire), then install the typed prototype.
  const error = new Error(serialized.message);
  if (constructor !== undefined) {
    Object.setPrototypeOf(error, constructor.prototype as object);
  } else if (builtinErrorNames.has(serialized.name)) {
    const builtin = (globalThis as Record<string, unknown>)[serialized.name];
    if (typeof builtin === "function") {
      Object.setPrototypeOf(error, (builtin as { prototype: object }).prototype);
    }
  } else if (hasMinnowCode(serialized)) {
    Object.setPrototypeOf(error, MinnowError.prototype);
  }
  Object.defineProperty(error, "message", {
    value: serialized.message,
    writable: true,
    configurable: true,
  });
  Object.defineProperty(error, "name", {
    value: serialized.name,
    writable: true,
    configurable: true,
  });
  if (serialized.stack !== undefined) {
    Object.defineProperty(error, "stack", {
      value: serialized.stack,
      writable: true,
      configurable: true,
    });
  }
  if (cause !== undefined) {
    Object.defineProperty(error, "cause", { value: cause, writable: true, configurable: true });
  }
  if (serialized.props !== undefined) Object.assign(error, serialized.props);
  return error;
}

/**
 * The classes to rebuild `wire` with where `error`, which it was made from, still is: its own and
 * its causes'. A registry would do the same, and bring every error class with it. `wire` may also
 * be the refusal to copy `error` (live/errors.ts), so `MemoryAdmissionError` is always known.
 */
export function errorClasses(error: unknown, wire: WireError): ErrorRegistry {
  const classes = new Map<string, new (...args: never[]) => Error>();
  let from = error;
  for (let copy: WireError | undefined = wire; copy !== undefined; copy = copy.cause) {
    if (!(from instanceof Error)) break;
    if (hasMinnowCode(copy))
      classes.set(copy.name, from.constructor as new (...args: never[]) => Error);
    // Only a cause that was copied is read: any other may be a getter of the application's.
    if (copy.cause !== undefined) from = from.cause;
  }
  return classes.set("MemoryAdmissionError", MemoryAdmissionError);
}

/** Shared error classes re-exported for the client API. */
export {
  OwnerUnresponsiveError,
  RequestExpiredError,
  SessionLostError,
  DatabaseReplacedError,
  WritePathFailedError,
  DurableFormatError,
  ManifestCorruptionError,
  LogCorruptionError,
  SpaceFailedError,
  StoreQuotaError,
  SpillQuotaError,
  StoreCorruptionError,
  StorageUnresponsiveError,
  StoreLockedError,
  LegacyDataError,
  StoreConflictError,
  OriginPersistenceRequiredError,
  UnsupportedCatalogError,
  UnsupportedEncodingError,
};

export const toWireError = (error: unknown): WireError => serializeWireError(error);
export const fromWireError = (error: WireError, registry: ErrorRegistry): Error =>
  rehydrateWireError(error, registry);

/**
 * The write had already committed (its reply was lost with a connection, and the retry was
 * answered from the request ledger), and it returned rows the caller asked for. Requested
 * RETURNING rows are not kept. Only a committed write is reported this way; a statement of a
 * transaction that is still open gets `StatementWithoutResultError`. `counts` are the original
 * affected rows per table.
 */
export class CommittedWithoutResultError extends MinnowError {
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
export class StatementWithoutResultError extends MinnowError {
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
 * - `closed`: the client closed while the write had already been sent to an owner (`cause`
 *   preserves `ClientClosedError`), so the write may or may not have committed.
 * `queryOnly` requests (`query()`, `cursor()`) never get this error; they keep their reachability
 * or close error. Any `execute()` statement (`queryOnly: false`) or batch write may mutate and
 * receives this error on `giveUp()` or `close()` after send.
 */
export class OutcomeUnknownError extends MinnowError {
  readonly code = "MINNOW_OUTCOME_UNKNOWN";
  override readonly name = "OutcomeUnknownError";
  readonly reason: "unresponsive" | "expired" | "closed";
  constructor(reason: "unresponsive" | "expired" | "closed", options?: ErrorOptions) {
    super(
      reason === "unresponsive"
        ? "The database owner stopped answering; the write may still commit"
        : reason === "closed"
          ? "The database client closed while the write was in flight; the write may or may not have committed"
          : "No database owner answered within the retry window; the write may or may not have committed",
      options,
    );
    this.reason = reason;
  }
}

/**
 * A snapshot import tried to publish the new database, the store failed, and the store shows that
 * nothing was published: the old database stands, unchanged. `cause` is the storage (or memory)
 * error. Only an import that attempted to publish answers this way (so callers can tell which
 * database is live); one that failed before attempting answers with the failure itself, and one
 * the caller cancelled with the caller's reason. SQLSTATE 58030 (io_error), or the cause's own
 * when it has one.
 */
export class ImportNotPublishedError extends MinnowError {
  readonly code = "MINNOW_IMPORT_NOT_PUBLISHED";
  override readonly sqlState: string;
  override readonly name = "ImportNotPublishedError";
  /**
   * When reopening the old database failed too (for example, a memory refusal): that error.
   * `cause` stays the storage error that stopped the publish so its SQLSTATE is preserved.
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
 * A snapshot import replaced the database, and then its owner could not open the store again, or
 * could not clean up: `cause` says why, `message` in which way. The imported data is stored. Do
 * not import again: open the database again to see it. Uses SQLSTATE 40003 regardless of cause so
 * a published import is never answered with a bare storage error: code that knows only the
 * SQLSTATE repeats a statement after 53200, never after 40003.
 */
export class ImportPublishedError extends MinnowError {
  readonly code = "MINNOW_IMPORT_PUBLISHED";
  override readonly sqlState = "40003";
  override readonly name = "ImportPublishedError";
  constructor(why: string, options?: ErrorOptions) {
    super(
      `The snapshot import was published, but ${why}: open the database again to see the imported data`,
      options,
    );
  }
}

/**
 * Whether a snapshot import replaced the database cannot be known now: it was cancelled or could
 * not reopen, and the owner could not tell from the store whether the replacement was published
 * (its deciding read failed). `cause` is the storage or memory error. The owner stepped down: a
 * fresh open (reconnect) reads whichever database is live, the old one or the imported one, so
 * check before importing again (SQLSTATE 40003, PostgreSQL's statement_completion_unknown).
 */
export class ImportOutcomeUnknownError extends MinnowError {
  readonly code = "MINNOW_IMPORT_OUTCOME_UNKNOWN";
  override readonly sqlState = "40003";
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
export class CancelledError extends MinnowError {
  readonly code = "MINNOW_CANCELLED";
  override readonly sqlState = "57014";
  override readonly name = "CancelledError";
  constructor() {
    super("The request was cancelled before it took effect");
  }
}

/**
 * A newer build of the app has the database, and this page's build can no longer use it. With
 * `whenSuperseded: "reload"` the page reloads by itself, never in a loop; every call fails with
 * this until then.
 */
export class SupersededError extends MinnowError {
  readonly code = "MINNOW_SUPERSEDED";
  override readonly name = "SupersededError";
  /**
   * - `protocol`: the newer build runs the database, and the two share no wire protocol version.
   * - `storedFormat`: the newer build stored the database in a format this one cannot read.
   * - `appVersion`: the newer build does not work beside this version of the app (`minAppVersion`).
   * - `workerUnavailable`: this page has to run the database itself and cannot: its worker file no
   *   longer loads (a deploy removed it, or the browser is offline), or is of another build. If
   *   the `cause` names older tabs, the page tries again by itself.
   */
  readonly reason: "protocol" | "storedFormat" | "appVersion" | "workerUnavailable";
  /** Nothing of the call that failed with this was stored. */
  readonly effect = "none";
  constructor(reason: SupersededError["reason"], options?: ErrorOptions) {
    super(
      reason === "workerUnavailable"
        ? "The database worker of this page's build cannot be loaded any more; reload the page"
        : `A newer build of this app ${reason === "storedFormat" ? "has stored" : "runs"} the database; reload the page`,
      options,
    );
    this.reason = reason;
  }
}

/**
 * No database owner could be reached or started: another context owns it and cannot be reached,
 * none was found within the discovery bound, or this context's own owner did not start. `detail`
 * says which.
 */
export class OwnerUnreachableError extends MinnowError {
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
      /** Why the owner could not start, when that is known. */
      readonly cause?: unknown;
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
      options.cause === undefined ? undefined : { cause: options.cause },
    );
    this.sequence = options.sequence ?? null;
    this.effect = effect;
    this.detail = detail;
  }
}

/**
 * `mergeKey` found no row for one of its keys, after following forwards. Nothing was written.
 * SQLSTATE P0002, PostgreSQL's no_data_found.
 */
export class MissingKeyError extends MinnowError {
  readonly code = "MINNOW_MISSING_KEY";
  override readonly sqlState = "P0002";
  override readonly name = "MissingKeyError";
  readonly tableName: string;
  readonly key: Key;
  /** Which argument named no row. */
  readonly argument: "from" | "to";
  constructor(tableName: string, key: Key, argument: "from" | "to") {
    super(`No row of "${tableName}" has the key that mergeKey was given as "${argument}"`);
    this.tableName = tableName;
    this.key = key;
    this.argument = argument;
  }
}

/** The client was closed; nothing more can be sent. */
export class ClientClosedError extends MinnowError {
  readonly code = "MINNOW_CLIENT_CLOSED";
  override readonly name = "ClientClosedError";
  constructor() {
    super("The database client is closed");
  }
}

/**
 * The session's transaction sat idle past `transactionIdleTimeoutMs` and was rolled back (SQLSTATE
 * 25P03, PostgreSQL's idle-in-transaction timeout). Every request on the session fails with this
 * until the client ends the transaction with ROLLBACK (or COMMIT, which commits nothing). Nothing
 * of the transaction took effect.
 */
export class TransactionIdleTimeoutError extends MinnowError {
  readonly code = "MINNOW_TRANSACTION_IDLE_TIMEOUT";
  override readonly name = "TransactionIdleTimeoutError";
  override readonly sqlState = "25P03";
  readonly timeoutMs: number;
  constructor(timeoutMs: number) {
    super(
      `The transaction was idle for more than ${String(timeoutMs)} ms and was rolled back; nothing of it took effect`,
    );
    this.timeoutMs = timeoutMs;
  }
}

/** SAVEPOINT, RELEASE or ROLLBACK TO outside a transaction (PostgreSQL 25P01). */
export class NoActiveTransactionError extends MinnowError {
  readonly code = "MINNOW_NO_ACTIVE_TRANSACTION";
  override readonly name = "NoActiveTransactionError";
  override readonly sqlState = "25P01";
  constructor(command: string) {
    super(`${command} can only be used in transaction blocks`);
  }
}

/** RELEASE or ROLLBACK TO a savepoint that does not exist (PostgreSQL 3B001). */
export class SavepointNotFoundError extends MinnowError {
  readonly code = "MINNOW_SAVEPOINT_NOT_FOUND";
  override readonly name = "SavepointNotFoundError";
  override readonly sqlState = "3B001";
  constructor(name: string) {
    super(`savepoint "${name}" does not exist`);
  }
}

/**
 * Why an owner refused a connection (protocol.ts `Refused.reason`):
 * - `version`: protocol mismatch; `ownerProtocol` says which side is newer.
 * - `steppingDown`: this owner is leaving; the client reconnects through the broker.
 * - `superseded`: a newer build owns (or is taking) the database.
 * - `staleGeneration`: the hello belongs to a connection that already ended.
 * - `olderTabs`: a tab is open that is too old for this client's `minAppVersion`.
 * A `databaseReplaced` refusal is not a `ConnectionRefusedError`: the client fails its calls with
 * `DatabaseReplacedError` instead.
 */
export type ConnectionRefusedReason =
  "version" | "steppingDown" | "superseded" | "staleGeneration" | "olderTabs";

/**
 * The owner refused the connection (protocol.ts `refused`): another protocol version, or the
 * owner is stepping down or superseded. The connector decides what follows (election.ts "Version
 * skew").
 */
export class ConnectionRefusedError extends MinnowError {
  readonly code = "MINNOW_CONNECTION_REFUSED";
  override readonly name = "ConnectionRefusedError";
  readonly reason: ConnectionRefusedReason;
  readonly ownerProtocol: number;
  constructor(reason: ConnectionRefusedReason, ownerProtocol: number) {
    super(
      `The database owner refused the connection: ${reason} (owner protocol ${String(ownerProtocol)})`,
    );
    this.reason = reason;
    this.ownerProtocol = ownerProtocol;
  }
}

/** A statement inside a failed transaction (PostgreSQL 25P02): only ROLLBACK ends it. */
export class InFailedTransactionError extends MinnowError {
  readonly code = "MINNOW_IN_FAILED_TRANSACTION";
  override readonly name = "InFailedTransactionError";
  override readonly sqlState = "25P02";
  constructor() {
    super(
      "The current transaction is aborted; commands are ignored until the end of the transaction block",
    );
  }
}

/** A transaction attribute change forbidden by PostgreSQL snapshot/subtransaction rules (25001). */
export class TransactionModeError extends MinnowError {
  readonly code = "MINNOW_TRANSACTION_MODE";
  override readonly name = "TransactionModeError";
  override readonly sqlState = "25001";
  constructor(message = "The transaction mode cannot be changed here") {
    super(message);
  }
}

/** A write inside a READ ONLY transaction (PostgreSQL 25006). */
export class ReadOnlyTransactionError extends MinnowError {
  readonly code = "MINNOW_READ_ONLY_TRANSACTION";
  override readonly name = "ReadOnlyTransactionError";
  override readonly sqlState = "25006";
  constructor(command: string) {
    super(`Cannot execute ${command} in a read-only transaction`);
  }
}

/** currval or lastval before nextval in this session (PostgreSQL 55000). */
export class SequenceStateError extends MinnowError {
  readonly code = "MINNOW_SEQUENCE_STATE";
  override readonly name = "SequenceStateError";
  override readonly sqlState = "55000";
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
export class RecordedFailureError extends MinnowError {
  override readonly name = "RecordedFailureError";
  readonly code: string;
  constructor(code: string) {
    super(`The request already failed with ${code}; this is its recorded outcome`);
    this.code = code;
  }
}

/**
 * Whether `error` (or its cause chain) ends the owner: a sticky write-path or extent-space failure,
 * or storage that stopped answering.
 */
export function isFatalWriteFailure(error: unknown): boolean {
  let current: unknown = error;
  for (let depth = 0; depth < 8 && typeof current === "object" && current !== null; depth++) {
    const record = current as { name?: unknown; code?: unknown; cause?: unknown };
    if (
      record.code === "MINNOW_WRITE_PATH_FAILED" ||
      record.code === "MINNOW_SPACE_FAILED" ||
      record.code === "MINNOW_STORAGE_UNRESPONSIVE" ||
      record.name === "WritePathFailedError" ||
      record.name === "SpaceFailedError"
    )
      return true;
    current = record.cause;
  }
  return false;
}

/**
 * The owner's own errors (transport, lifecycle, storage), keyed by name, for `fromWireError`. A
 * client's `errorRegistry` option cannot replace these identities.
 */
export const ownerErrorRegistry: ErrorRegistry = new Map<string, new (...args: never[]) => Error>([
  ["DatabaseReplacedError", DatabaseReplacedError],
  ["SnapshotSourceChangedError", SnapshotSourceChangedError],
  ["SnapshotHandleError", SnapshotHandleError],
  ["SnapshotScopeError", SnapshotScopeError],
  ["SnapshotFormatError", SnapshotFormatError],
  ["SnapshotVersionError", SnapshotVersionError],
  ["SnapshotBudgetError", SnapshotBudgetError],
  ["LegacySnapshotError", LegacySnapshotError],
  ["OwnerUnresponsiveError", OwnerUnresponsiveError],
  ["SessionLostError", SessionLostError],
  ["CommittedWithoutResultError", CommittedWithoutResultError],
  ["StatementWithoutResultError", StatementWithoutResultError],
  ["OutcomeUnknownError", OutcomeUnknownError],
  ["ImportOutcomeUnknownError", ImportOutcomeUnknownError],
  ["ImportNotPublishedError", ImportNotPublishedError],
  ["ImportPublishedError", ImportPublishedError],
  ["RequestExpiredError", RequestExpiredError],
  ["CancelledError", CancelledError],
  ["SupersededError", SupersededError],
  ["OwnerUnreachableError", OwnerUnreachableError],
  ["MissingKeyError", MissingKeyError],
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
  ["StorageUnresponsiveError", StorageUnresponsiveError],
  ["StoreLockedError", StoreLockedError],
  ["StoreConflictError", StoreConflictError],
  ["LogCorruptionError", LogCorruptionError],
  ["ManifestCorruptionError", ManifestCorruptionError],
  ["DurableFormatError", DurableFormatError],
  ["UnsupportedCatalogError", UnsupportedCatalogError],
  ["UnsupportedEncodingError", UnsupportedEncodingError],
  ["LegacyDataError", LegacyDataError],
  ["DatabaseIdentityExhaustedError", DatabaseIdentityExhaustedError],
  ["OriginPersistenceRequiredError", OriginPersistenceRequiredError],
  ["MemoryAdmissionError", MemoryAdmissionError],
  ["InvalidStoreNameError", InvalidStoreNameError],
]);

/**
 * The SQL statement errors (planning, execution, constraints), keyed by name: the default
 * prototypes a client rebuilds them with. They are domain errors, so a client's `errorRegistry`
 * option may supply its own classes for them.
 */
export const sqlErrorRegistry: ErrorRegistry = new Map<string, new (...args: never[]) => Error>([
  ["UnsupportedPlanError", UnsupportedPlanError],
  ["PlanningError", PlanningError],
  ["ExecutionError", ExecutionError],
  ["QueryCancelledError", QueryCancelledError],
  ["PlanStaleError", PlanStaleError],
  ["ParameterBindError", ParameterBindError],
  ["DivisionByZeroError", DivisionByZeroError],
  ["NumericOutOfRangeError", NumericOutOfRangeError],
  ["CardinalityError", CardinalityError],
  ["CannotConvertError", CannotConvertError],
  ["DatetimeOverflowError", DatetimeOverflowError],
  ["DatetimeSyntaxError", DatetimeSyntaxError],
  ["UniqueViolationError", UniqueViolationError],
  ["ForeignKeyViolationError", ForeignKeyViolationError],
  ["RestrictViolationError", RestrictViolationError],
  ["NotNullViolationError", NotNullViolationError],
  ["ClosedSetViolationError", ClosedSetViolationError],
  ["CheckViolationError", CheckViolationError],
  ["CardinalityViolationError", CardinalityViolationError],
  ["BatchTooLargeError", BatchTooLargeError],
  ["SequenceExhaustedError", SequenceExhaustedError],
  ["IndexKeyLimitError", IndexKeyLimitError],
]);
