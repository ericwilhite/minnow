/**
 * Classifies any Minnow 1.0 error (including worker-rehydrated errors, cross-realm clones,
 * wrapped cause chains, platform DOMExceptions, and PostgreSQL SQLSTATE errors) into the
 * caller-facing decision tuple: `kind`, `retryable`, `mayHavePublished`, `connectionUsable`,
 * and `sqlstate`.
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
  readonly sqlstate: string | null;
}

const MAX_CAUSE_DEPTH = 8;
const SQLSTATE_PATTERN = /^[0-9A-Z]{5}$/u;

interface ErrorLike {
  readonly name?: unknown;
  readonly code?: unknown;
  readonly sqlState?: unknown;
  readonly sqlstate?: unknown;
  readonly effect?: unknown;
  readonly reason?: unknown;
  readonly reopenError?: unknown;
  readonly cause?: unknown;
}

function asRecord(error: unknown): ErrorLike | null {
  return typeof error === "object" && error !== null ? error : null;
}

function readSqlState(error: ErrorLike): string | null {
  const raw = typeof error.sqlState === "string" ? error.sqlState : error.sqlstate;
  if (typeof raw !== "string") return null;
  const normalized = raw.toUpperCase();
  return SQLSTATE_PATTERN.test(normalized) ? normalized : null;
}

function matchIdentity(
  error: unknown,
  record: ErrorLike,
  ctor: abstract new (...args: never[]) => Error,
  name: string,
  code?: string,
): boolean {
  if (error instanceof ctor) return true;
  if (record.name === name) return true;
  if (code !== undefined && record.code === code) return true;
  return false;
}

function classifySqlState(sqlstate: string): ErrorClassification {
  if (sqlstate.startsWith("23")) {
    return {
      kind: "constraint",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlstate,
    };
  }
  if (sqlstate === "40001" || sqlstate === "40P01") {
    return {
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlstate,
    };
  }
  if (sqlstate === "40003") {
    return {
      kind: "unknown-outcome",
      retryable: false,
      mayHavePublished: true,
      connectionUsable: true,
      sqlstate,
    };
  }
  if (sqlstate === "57014") {
    return {
      kind: "cancelled",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlstate,
    };
  }
  if (sqlstate.startsWith("53")) {
    return {
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlstate,
    };
  }
  return {
    kind: "sql",
    retryable: false,
    mayHavePublished: false,
    connectionUsable: true,
    sqlstate,
  };
}

const CORRUPTION_NAMES = new Set<string>([
  "StoreCorruptionError",
  "LogCorruptionError",
  "ManifestCorruptionError",
  "DurableFormatError",
  "SpillCorruptionError",
  "PageCorruptionError",
  "UnsupportedPageLayoutError",
  "UnsupportedEncodingError",
  "StructuredValueCorruptionError",
]);

const CORRUPTION_CODES = new Set<string>([
  "MINNOW_STORE_CORRUPT",
  "MINNOW_LOG_CORRUPT",
  "MINNOW_MANIFEST_CORRUPT",
  "MINNOW_FORMAT_UNSUPPORTED",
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
    sqlstate: null,
  },
  MINNOW_SPILL_QUOTA: {
    kind: "quota",
    retryable: false,
    mayHavePublished: false,
    connectionUsable: true,
    sqlstate: null,
  },
  MINNOW_PLANNING: {
    kind: "sql",
    retryable: false,
    mayHavePublished: false,
    connectionUsable: true,
    sqlstate: null,
  },
  MINNOW_PARAMETER_BIND: {
    kind: "sql",
    retryable: false,
    mayHavePublished: false,
    connectionUsable: true,
    sqlstate: null,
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
    sqlstate: "25P03",
  },
};

function classifyDirect(error: unknown): ErrorClassification | null {
  const record = asRecord(error);
  if (record === null) return null;
  const sqlstate = readSqlState(record);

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
      connectionUsable: record.reason === "expired",
      sqlstate,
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
      sqlstate: sqlstate ?? "40003",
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
      sqlstate,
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
      sqlstate,
    };
  }
  if (matchIdentity(error, record, SessionLostError, "SessionLostError", "MINNOW_SESSION_LOST")) {
    if (record.effect === "none") {
      return {
        kind: "transient",
        retryable: true,
        mayHavePublished: false,
        connectionUsable: true,
        sqlstate,
      };
    }
    return {
      kind: "unknown-outcome",
      retryable: false,
      mayHavePublished: true,
      connectionUsable: true,
      sqlstate,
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
    if (record.effect === "unknown") {
      return {
        kind: "unknown-outcome",
        retryable: false,
        mayHavePublished: true,
        connectionUsable: false,
        sqlstate,
      };
    }
    return {
      kind: "connection-lost",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: false,
      sqlstate,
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
    record.name === "ReleaseUnsettledError" ||
    record.code === "MINNOW_RELEASE_UNSETTLED"
  ) {
    return {
      kind: "unknown-outcome",
      retryable: false,
      mayHavePublished: true,
      connectionUsable: false,
      sqlstate,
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
    const connectionUsable = record.reopenError === undefined;
    const causeClass = record.cause !== undefined ? classifyDirect(record.cause) : null;
    if (causeClass?.kind === "quota") {
      return {
        kind: "quota",
        retryable: false,
        mayHavePublished: false,
        connectionUsable,
        sqlstate: sqlstate ?? causeClass.sqlstate,
      };
    }
    return {
      kind: "transient",
      retryable: connectionUsable,
      mayHavePublished: false,
      connectionUsable,
      sqlstate: sqlstate ?? "58030",
    };
  }

  // 3. Connection-lost and superseded states.
  if (matchIdentity(error, record, SupersededError, "SupersededError", "MINNOW_SUPERSEDED")) {
    return {
      kind: "superseded",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlstate,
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
    if (record.reason === "superseded" || record.reason === "version") {
      return {
        kind: "superseded",
        retryable: false,
        mayHavePublished: false,
        connectionUsable: false,
        sqlstate,
      };
    }
    return {
      kind: "connection-lost",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: false,
      sqlstate,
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
    record.name === "OwnershipLostError" ||
    record.code === "MINNOW_OWNERSHIP_LOST"
  ) {
    return {
      kind: "connection-lost",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: false,
      sqlstate,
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
    record.name === "ProtocolError" ||
    record.code === "MINNOW_PROTOCOL"
  ) {
    return {
      kind: "connection-lost",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlstate,
    };
  }

  // 4. Open/storage refusal categories: locked, legacy-data, store-conflict.
  if (matchIdentity(error, record, StoreLockedError, "StoreLockedError", "MINNOW_STORE_LOCKED")) {
    return {
      kind: "locked",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlstate,
    };
  }
  if (matchIdentity(error, record, LegacySnapshotError, "LegacySnapshotError")) {
    return {
      kind: "legacy-data",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlstate,
    };
  }
  if (matchIdentity(error, record, LegacyDataError, "LegacyDataError", "MINNOW_LEGACY_DATA")) {
    return {
      kind: "legacy-data",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlstate,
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
      sqlstate,
    };
  }

  // 5. Corruption and unsupported stored formats.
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
      sqlstate,
    };
  }
  if (
    error instanceof StoreCorruptionError ||
    error instanceof LogCorruptionError ||
    error instanceof ManifestCorruptionError ||
    error instanceof DurableFormatError ||
    (typeof record.name === "string" && CORRUPTION_NAMES.has(record.name)) ||
    (typeof record.code === "string" && CORRUPTION_CODES.has(record.code))
  ) {
    return {
      kind: "corruption",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlstate,
    };
  }

  // 6. Quota.
  if (
    matchIdentity(error, record, StoreQuotaError, "StoreQuotaError", "MINNOW_STORE_QUOTA") ||
    matchIdentity(error, record, SpillQuotaError, "SpillQuotaError", "MINNOW_SPILL_QUOTA") ||
    record.name === "QuotaExceededError"
  ) {
    return {
      kind: "quota",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlstate,
    };
  }

  // 7. Closed client/store.
  if (
    matchIdentity(error, record, ClientClosedError, "ClientClosedError", "MINNOW_CLIENT_CLOSED") ||
    record.name === "StoreClosedError" ||
    record.code === "MINNOW_STORE_CLOSED" ||
    record.name === "WritePathClosedError" ||
    record.code === "MINNOW_WRITE_PATH_CLOSED"
  ) {
    return {
      kind: "closed",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlstate,
    };
  }

  // 8. Cancellation.
  if (
    matchIdentity(error, record, CancelledError, "CancelledError", "MINNOW_CANCELLED") ||
    record.name === "QueryCancelledError" ||
    record.code === "MINNOW_QUERY_CANCELLED" ||
    record.name === "AbortError"
  ) {
    return {
      kind: "cancelled",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlstate,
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
      sqlstate: sqlstate ?? "53200",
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
      sqlstate: sqlstate ?? "25P03",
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
    record.name === "PlanStaleError" ||
    record.code === "MINNOW_PLAN_STALE"
  ) {
    return {
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlstate,
    };
  }

  // 10. Ledger-recorded failures carry only the original code.
  if (error instanceof RecordedFailureError || record.name === "RecordedFailureError") {
    if (typeof record.code === "string") {
      const recorded = RECORDED_CODE_CLASSIFICATIONS[record.code];
      if (recorded !== undefined) return recorded;
    }
    return null;
  }

  // 11. PostgreSQL SQLSTATE errors (constraint violations, serialization, cancellation, SQL errors).
  if (sqlstate !== null) return classifySqlState(sqlstate);

  return null;
}

/**
 * Classifies any thrown value into a structured `ErrorClassification`.
 *
 * Recognizes 1.0 error classes by `instanceof`, `name`, `code`, and `sqlState`/`sqlstate` so
 * worker-rehydrated and cross-realm errors classify identically. Unrecognized wrapper errors
 * unwrap their `cause` chain (cycle-safe, bounded depth).
 */
export function classifyError(error: unknown): ErrorClassification {
  const direct = classifyDirect(error);
  if (direct !== null) return direct;

  const seen = new Set<unknown>();
  if (typeof error === "object" && error !== null) seen.add(error);
  let current = asRecord(error)?.cause;
  for (
    let depth = 0;
    depth < MAX_CAUSE_DEPTH && current !== undefined && current !== null;
    depth++
  ) {
    if (seen.has(current)) break;
    seen.add(current);
    const classified = classifyDirect(current);
    if (classified !== null) return classified;
    current = asRecord(current)?.cause;
  }

  return {
    kind: "unknown",
    retryable: false,
    mayHavePublished: false,
    connectionUsable: true,
    sqlstate: null,
  };
}
