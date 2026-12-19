/**
 * Classifies any Minnow 1.0 error (including worker-rehydrated errors, cross-realm clones,
 * wrapped cause chains, platform DOMExceptions, and PostgreSQL SQLSTATE errors) into the
 * caller-facing decision tuple: `kind`, `retryable`, `mayHavePublished`, `connectionUsable`,
 * and `sqlState`.
 *
 * Safety invariant for offline mutation queues: whenever a write or publish may have taken
 * effect (`OutcomeUnknownError`, `ImportOutcomeUnknownError`, `CommittedWithoutResultError`,
 * `StatementWithoutResultError`, `RequestExpiredError`, `WritePathFailedError`,
 * `SpaceFailedError`, or `SessionLostError` / `OwnerUnreachableError` with `effect: "unknown"`),
 * `mayHavePublished` is `true` and `retryable` is `false`.
 */
import { MemoryAdmissionError } from "../memory-values.js";
import {
  LegacySnapshotError,
  SnapshotFormatError,
  SnapshotSourceChangedError,
  SnapshotVersionError,
} from "../snapshot-errors.js";
import {
  CancelledError,
  ClientClosedError,
  CommittedWithoutResultError,
  ConnectionRefusedError,
  DatabaseReplacedError,
  DurableFormatError,
  ImportNotPublishedError,
  ImportOutcomeUnknownError,
  LegacyDataError,
  LogCorruptionError,
  ManifestCorruptionError,
  OutcomeUnknownError,
  OwnerUnreachableError,
  OwnerUnresponsiveError,
  RecordedFailureError,
  RequestExpiredError,
  SessionLostError,
  SpaceFailedError,
  SpillQuotaError,
  StatementWithoutResultError,
  StoreConflictError,
  StoreCorruptionError,
  StoreLockedError,
  StoreQuotaError,
  SupersededError,
  TransactionIdleTimeoutError,
  WritePathFailedError,
} from "./errors.js";

export type ErrorKind =
  | "transient"
  | "unknown-outcome"
  | "connection-lost"
  | "superseded"
  | "locked"
  | "legacy-data"
  | "unsupported-format"
  | "store-conflict"
  | "quota"
  | "corruption"
  | "cancelled"
  | "constraint"
  | "sql"
  | "closed"
  | "unknown";

export interface ErrorClassification {
  readonly kind: ErrorKind;
  readonly retryable: boolean;
  readonly mayHavePublished: boolean;
  readonly connectionUsable: boolean;
  readonly sqlState: string | null;
}

const MAX_CAUSE_DEPTH = 8;
const SQLSTATE_PATTERN = /^[0-9A-Z]{5}$/u;

function safeGet(record: object, key: string): unknown {
  try {
    return (record as Record<string, unknown>)[key];
  } catch {
    return undefined;
  }
}

function safeInstanceOf(error: unknown, ctor: abstract new (...args: never[]) => Error): boolean {
  try {
    return error instanceof ctor;
  } catch {
    return false;
  }
}

function asRecord(error: unknown): object | null {
  return typeof error === "object" && error !== null ? error : null;
}

function readSqlState(record: object): string | null {
  const first = safeGet(record, "sqlState");
  const raw = typeof first === "string" ? first : safeGet(record, "sqlstate");
  if (typeof raw !== "string") return null;
  const normalized = raw.toUpperCase();
  return SQLSTATE_PATTERN.test(normalized) ? normalized : null;
}

function matchIdentity(
  error: unknown,
  record: object,
  ctor: abstract new (...args: never[]) => Error,
  name: string,
  code?: string,
): boolean {
  if (safeInstanceOf(error, ctor)) return true;
  if (safeGet(record, "name") === name) return true;
  if (code !== undefined && safeGet(record, "code") === code) return true;
  return false;
}

function classifySqlState(sqlState: string): ErrorClassification {
  if (sqlState.startsWith("23")) {
    return {
      kind: "constraint",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState,
    };
  }
  if (sqlState === "40001" || sqlState === "40P01") {
    return {
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState,
    };
  }
  if (sqlState === "40003") {
    return {
      kind: "unknown-outcome",
      retryable: false,
      mayHavePublished: true,
      connectionUsable: true,
      sqlState,
    };
  }
  if (sqlState === "57014") {
    return {
      kind: "cancelled",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState,
    };
  }
  if (sqlState.startsWith("53")) {
    return {
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState,
    };
  }
  return {
    kind: "sql",
    retryable: false,
    mayHavePublished: false,
    connectionUsable: true,
    sqlState,
  };
}

const UNSUPPORTED_FORMAT_NAMES = new Set<string>([
  "DurableFormatError",
  "UnsupportedCatalogError",
  "UnsupportedPageLayoutError",
  "UnsupportedEncodingError",
]);

const UNSUPPORTED_FORMAT_CODES = new Set<string>([
  "MINNOW_FORMAT_UNSUPPORTED",
  "MINNOW_CATALOG_UNSUPPORTED",
  "MINNOW_PAGE_UNSUPPORTED_LAYOUT",
  "MINNOW_UNSUPPORTED_ENCODING",
]);

const CORRUPTION_NAMES = new Set<string>([
  "StoreCorruptionError",
  "LogCorruptionError",
  "ManifestCorruptionError",
  "SpillCorruptionError",
  "PageCorruptionError",
  "StructuredValueCorruptionError",
]);

const CORRUPTION_CODES = new Set<string>([
  "MINNOW_STORE_CORRUPT",
  "MINNOW_LOG_CORRUPT",
  "MINNOW_MANIFEST_CORRUPT",
  "MINNOW_SPILL_CORRUPT",
]);

const RECORDED_CODE_CLASSIFICATIONS: Readonly<Record<string, ErrorClassification>> = {
  MINNOW_UNIQUE_VIOLATION: classifySqlState("23505"),
  MINNOW_FOREIGN_KEY_VIOLATION: classifySqlState("23503"),
  MINNOW_RESTRICT_VIOLATION: classifySqlState("23001"),
  MINNOW_NOT_NULL_VIOLATION: classifySqlState("23502"),
  MINNOW_CHECK_VIOLATION: classifySqlState("23514"),
  MINNOW_CLOSED_SET_VIOLATION: classifySqlState("23514"),
  MINNOW_CARDINALITY_VIOLATION: classifySqlState("21000"),
  MINNOW_BATCH_TOO_LARGE: classifySqlState("54000"),
  MINNOW_MEMORY_ADMISSION: classifySqlState("53200"),
  MINNOW_CANCELLED: classifySqlState("57014"),
  MINNOW_QUERY_CANCELLED: classifySqlState("57014"),
  MINNOW_STORE_QUOTA: {
    kind: "quota",
    retryable: false,
    mayHavePublished: false,
    connectionUsable: true,
    sqlState: null,
  },
  MINNOW_SPILL_QUOTA: {
    kind: "quota",
    retryable: false,
    mayHavePublished: false,
    connectionUsable: true,
    sqlState: null,
  },
  MINNOW_PLANNING: {
    kind: "sql",
    retryable: false,
    mayHavePublished: false,
    connectionUsable: true,
    sqlState: null,
  },
  MINNOW_PARAMETER_BIND: {
    kind: "sql",
    retryable: false,
    mayHavePublished: false,
    connectionUsable: true,
    sqlState: null,
  },
  MINNOW_DIVISION_BY_ZERO: classifySqlState("22012"),
  MINNOW_NUMERIC_OUT_OF_RANGE: classifySqlState("22003"),
  MINNOW_CARDINALITY: classifySqlState("21000"),
  MINNOW_CANNOT_CONVERT: classifySqlState("0A000"),
  MINNOW_DATETIME_OVERFLOW: classifySqlState("22008"),
  MINNOW_UNSUPPORTED_PLAN: classifySqlState("0A000"),
  MINNOW_IN_FAILED_TRANSACTION: classifySqlState("25P02"),
  MINNOW_READ_ONLY_TRANSACTION: classifySqlState("25006"),
  MINNOW_NO_ACTIVE_TRANSACTION: classifySqlState("25P01"),
  MINNOW_SAVEPOINT_NOT_FOUND: classifySqlState("3B001"),
  MINNOW_TRANSACTION_MODE: classifySqlState("25001"),
  MINNOW_SEQUENCE_STATE: classifySqlState("55000"),
  MINNOW_TRANSACTION_IDLE_TIMEOUT: {
    kind: "transient",
    retryable: true,
    mayHavePublished: false,
    connectionUsable: true,
    sqlState: "25P03",
  },
};

function findUnknownOutcomeInCause(error: unknown): ErrorClassification | null {
  const seen = new Set<unknown>();
  if (typeof error === "object" && error !== null) seen.add(error);
  const rootRecord = asRecord(error);
  let current = rootRecord === null ? undefined : safeGet(rootRecord, "cause");
  for (
    let depth = 0;
    depth < MAX_CAUSE_DEPTH && current !== undefined && current !== null;
    depth++
  ) {
    if (seen.has(current)) break;
    seen.add(current);
    const classified = classifyDirect(current, false);
    if (classified?.mayHavePublished === true) return classified;
    const currentRecord = asRecord(current);
    current = currentRecord === null ? undefined : safeGet(currentRecord, "cause");
  }
  return null;
}

function classifyDirect(
  error: unknown,
  checkCauseBeforeSqlState = true,
): ErrorClassification | null {
  const record = asRecord(error);
  if (record === null) return null;
  const sqlState = readSqlState(record);
  const name = safeGet(record, "name");
  const code = safeGet(record, "code");
  const effect = safeGet(record, "effect");
  const reason = safeGet(record, "reason");
  const reopenError = safeGet(record, "reopenError");
  const cause = safeGet(record, "cause");

  // 1. Unknown-outcome / already-published-without-result errors (safety-critical).
  if (
    matchIdentity(
      error,
      record,
      OutcomeUnknownError,
      "OutcomeUnknownError",
      "MINNOW_OUTCOME_UNKNOWN",
    )
  ) {
    return {
      kind: "unknown-outcome",
      retryable: false,
      mayHavePublished: true,
      connectionUsable: reason === "expired",
      sqlState,
    };
  }
  if (
    matchIdentity(
      error,
      record,
      ImportOutcomeUnknownError,
      "ImportOutcomeUnknownError",
      "MINNOW_IMPORT_OUTCOME_UNKNOWN",
    )
  ) {
    return {
      kind: "unknown-outcome",
      retryable: false,
      mayHavePublished: true,
      connectionUsable: false,
      sqlState: sqlState ?? "40003",
    };
  }
  if (
    matchIdentity(
      error,
      record,
      CommittedWithoutResultError,
      "CommittedWithoutResultError",
      "MINNOW_COMMITTED_WITHOUT_RESULT",
    ) ||
    matchIdentity(
      error,
      record,
      StatementWithoutResultError,
      "StatementWithoutResultError",
      "MINNOW_STATEMENT_WITHOUT_RESULT",
    )
  ) {
    return {
      kind: "unknown-outcome",
      retryable: false,
      mayHavePublished: true,
      connectionUsable: true,
      sqlState,
    };
  }
  if (
    matchIdentity(
      error,
      record,
      RequestExpiredError,
      "RequestExpiredError",
      "MINNOW_REQUEST_EXPIRED",
    )
  ) {
    return {
      kind: "unknown-outcome",
      retryable: false,
      mayHavePublished: true,
      connectionUsable: true,
      sqlState,
    };
  }
  if (matchIdentity(error, record, SessionLostError, "SessionLostError", "MINNOW_SESSION_LOST")) {
    if (effect === "none") {
      return {
        kind: "transient",
        retryable: true,
        mayHavePublished: false,
        connectionUsable: true,
        sqlState,
      };
    }
    return {
      kind: "unknown-outcome",
      retryable: false,
      mayHavePublished: true,
      connectionUsable: true,
      sqlState,
    };
  }
  if (
    matchIdentity(
      error,
      record,
      OwnerUnreachableError,
      "OwnerUnreachableError",
      "MINNOW_OWNER_UNREACHABLE",
    )
  ) {
    if (effect === "none") {
      return {
        kind: "connection-lost",
        retryable: true,
        mayHavePublished: false,
        connectionUsable: false,
        sqlState,
      };
    }
    return {
      kind: "unknown-outcome",
      retryable: false,
      mayHavePublished: true,
      connectionUsable: false,
      sqlState,
    };
  }
  if (
    matchIdentity(
      error,
      record,
      WritePathFailedError,
      "WritePathFailedError",
      "MINNOW_WRITE_PATH_FAILED",
    ) ||
    matchIdentity(error, record, SpaceFailedError, "SpaceFailedError", "MINNOW_SPACE_FAILED") ||
    name === "ReleaseUnsettledError" ||
    code === "MINNOW_RELEASE_UNSETTLED"
  ) {
    return {
      kind: "unknown-outcome",
      retryable: false,
      mayHavePublished: true,
      connectionUsable: false,
      sqlState,
    };
  }

  // 2. Import proven NOT published.
  if (
    matchIdentity(
      error,
      record,
      ImportNotPublishedError,
      "ImportNotPublishedError",
      "MINNOW_IMPORT_NOT_PUBLISHED",
    )
  ) {
    const connectionUsable = reopenError === undefined;
    const causeClass = cause !== undefined ? classifyDirect(cause, false) : null;
    if (causeClass?.kind === "quota") {
      return {
        kind: "quota",
        retryable: false,
        mayHavePublished: false,
        connectionUsable,
        sqlState: sqlState ?? causeClass.sqlState,
      };
    }
    return {
      kind: "transient",
      retryable: connectionUsable,
      mayHavePublished: false,
      connectionUsable,
      sqlState: sqlState ?? "58030",
    };
  }

  // 3. Connection-lost and superseded states.
  if (matchIdentity(error, record, SupersededError, "SupersededError", "MINNOW_SUPERSEDED")) {
    return {
      kind: "superseded",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState,
    };
  }
  if (
    matchIdentity(
      error,
      record,
      ConnectionRefusedError,
      "ConnectionRefusedError",
      "MINNOW_CONNECTION_REFUSED",
    )
  ) {
    if (reason === "superseded" || reason === "version") {
      return {
        kind: "superseded",
        retryable: false,
        mayHavePublished: false,
        connectionUsable: false,
        sqlState,
      };
    }
    return {
      kind: "connection-lost",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState,
    };
  }
  if (
    matchIdentity(
      error,
      record,
      OwnerUnresponsiveError,
      "OwnerUnresponsiveError",
      "MINNOW_OWNER_UNRESPONSIVE",
    ) ||
    name === "OwnershipLostError" ||
    code === "MINNOW_OWNERSHIP_LOST"
  ) {
    return {
      kind: "connection-lost",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState,
    };
  }
  if (
    matchIdentity(
      error,
      record,
      DatabaseReplacedError,
      "DatabaseReplacedError",
      "MINNOW_DATABASE_REPLACED",
    ) ||
    name === "ProtocolError" ||
    code === "MINNOW_PROTOCOL"
  ) {
    return {
      kind: "connection-lost",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState,
    };
  }

  // 4. Open/storage refusal categories: locked, legacy-data, store-conflict.
  if (matchIdentity(error, record, StoreLockedError, "StoreLockedError", "MINNOW_STORE_LOCKED")) {
    return {
      kind: "locked",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState,
    };
  }
  if (matchIdentity(error, record, LegacySnapshotError, "LegacySnapshotError")) {
    return {
      kind: "legacy-data",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState,
    };
  }
  if (matchIdentity(error, record, LegacyDataError, "LegacyDataError", "MINNOW_LEGACY_DATA")) {
    return {
      kind: "legacy-data",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState,
    };
  }
  if (
    matchIdentity(error, record, StoreConflictError, "StoreConflictError", "MINNOW_STORE_CONFLICT")
  ) {
    return {
      kind: "store-conflict",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState,
    };
  }

  // 5. Corruption and unsupported stored formats.
  // 5. Unsupported format (newer/incompatible database or snapshot) vs. corruption.
  if (
    matchIdentity(
      error,
      record,
      SnapshotVersionError,
      "SnapshotVersionError",
      "MINNOW_SNAPSHOT_VERSION",
    )
  ) {
    return {
      kind: "unsupported-format",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState,
    };
  }
  if (
    safeInstanceOf(error, DurableFormatError) ||
    (typeof name === "string" && UNSUPPORTED_FORMAT_NAMES.has(name)) ||
    (typeof code === "string" && UNSUPPORTED_FORMAT_CODES.has(code))
  ) {
    return {
      kind: "unsupported-format",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState,
    };
  }
  if (
    matchIdentity(
      error,
      record,
      SnapshotFormatError,
      "SnapshotFormatError",
      "MINNOW_SNAPSHOT_FORMAT",
    )
  ) {
    return {
      kind: "corruption",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState,
    };
  }
  if (
    safeInstanceOf(error, StoreCorruptionError) ||
    safeInstanceOf(error, LogCorruptionError) ||
    safeInstanceOf(error, ManifestCorruptionError) ||
    (typeof name === "string" && CORRUPTION_NAMES.has(name)) ||
    (typeof code === "string" && CORRUPTION_CODES.has(code))
  ) {
    return {
      kind: "corruption",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState,
    };
  }

  // 6. Quota.
  if (
    matchIdentity(error, record, StoreQuotaError, "StoreQuotaError", "MINNOW_STORE_QUOTA") ||
    matchIdentity(error, record, SpillQuotaError, "SpillQuotaError", "MINNOW_SPILL_QUOTA") ||
    name === "QuotaExceededError"
  ) {
    return {
      kind: "quota",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState,
    };
  }

  // 7. Closed client/store.
  if (
    matchIdentity(error, record, ClientClosedError, "ClientClosedError", "MINNOW_CLIENT_CLOSED") ||
    name === "StoreClosedError" ||
    code === "MINNOW_STORE_CLOSED" ||
    name === "WritePathClosedError" ||
    code === "MINNOW_WRITE_PATH_CLOSED"
  ) {
    return {
      kind: "closed",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState,
    };
  }

  // 8. Cancellation (including AbortSignal.timeout -> DOMException("TimeoutError")).
  if (
    matchIdentity(error, record, CancelledError, "CancelledError", "MINNOW_CANCELLED") ||
    name === "QueryCancelledError" ||
    code === "MINNOW_QUERY_CANCELLED" ||
    name === "AbortError" ||
    name === "TimeoutError"
  ) {
    return {
      kind: "cancelled",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState,
    };
  }

  // 9. Transient resource / idle-timeout / retryable conditions.
  if (
    matchIdentity(
      error,
      record,
      MemoryAdmissionError,
      "MemoryAdmissionError",
      "MINNOW_MEMORY_ADMISSION",
    )
  ) {
    return {
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: sqlState ?? "53200",
    };
  }
  if (
    matchIdentity(
      error,
      record,
      TransactionIdleTimeoutError,
      "TransactionIdleTimeoutError",
      "MINNOW_TRANSACTION_IDLE_TIMEOUT",
    )
  ) {
    return {
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: sqlState ?? "25P03",
    };
  }
  if (
    matchIdentity(
      error,
      record,
      SnapshotSourceChangedError,
      "SnapshotSourceChangedError",
      "MINNOW_SNAPSHOT_SOURCE_CHANGED",
    ) ||
    name === "PlanStaleError" ||
    code === "MINNOW_PLAN_STALE"
  ) {
    return {
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState,
    };
  }

  // 10. Ledger-recorded failures carry only the original code.
  if (safeInstanceOf(error, RecordedFailureError) || name === "RecordedFailureError") {
    if (typeof code === "string") {
      const recorded = RECORDED_CODE_CLASSIFICATIONS[code];
      if (recorded !== undefined) return recorded;
    }
    return null;
  }

  // 11. PostgreSQL SQLSTATE errors (constraint violations, serialization, cancellation, SQL errors).
  // Never let a wrapper's SQLSTATE downgrade an unknown-outcome cause to mayHavePublished: false.
  if (sqlState !== null) {
    if (checkCauseBeforeSqlState) {
      const unknownOutcome = findUnknownOutcomeInCause(error);
      if (unknownOutcome !== null) return unknownOutcome;
    }
    return classifySqlState(sqlState);
  }

  return null;
}

/**
 * Classifies any thrown value into a structured `ErrorClassification`.
 *
 * Recognizes 1.0 error classes by `instanceof`, `name`, `code`, and `sqlState` (or legacy `sqlstate`) so
 * worker-rehydrated and cross-realm errors classify identically. Unrecognized wrapper errors
 * unwrap their `cause` chain (cycle-safe, bounded depth). Unrecognized plain errors and non-Error
 * values default to `{ kind: "unknown", retryable: false, mayHavePublished: false,
 * connectionUsable: true, sqlState: null }`.
 */
export function classifyError(error: unknown): ErrorClassification {
  const direct = classifyDirect(error);
  if (direct !== null) return direct;

  const seen = new Set<unknown>();
  if (typeof error === "object" && error !== null) seen.add(error);
  const rootRecord = asRecord(error);
  let current = rootRecord === null ? undefined : safeGet(rootRecord, "cause");
  for (
    let depth = 0;
    depth < MAX_CAUSE_DEPTH && current !== undefined && current !== null;
    depth++
  ) {
    if (seen.has(current)) break;
    seen.add(current);
    const classified = classifyDirect(current);
    if (classified !== null) return classified;
    const currentRecord = asRecord(current);
    current = currentRecord === null ? undefined : safeGet(currentRecord, "cause");
  }

  return {
    kind: "unknown",
    retryable: false,
    mayHavePublished: false,
    connectionUsable: true,
    sqlState: null,
  };
}
