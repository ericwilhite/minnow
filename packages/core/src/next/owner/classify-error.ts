/**
 * Classifies any Minnow 1.0 error (including worker-rehydrated errors, cross-realm clones,
 * wrapped cause chains, platform DOMExceptions, and PostgreSQL SQLSTATE errors) into the
 * caller-facing decision tuple: `kind`, `retryable`, `mayHavePublished`, `connectionUsable`,
 * and `sqlState`.
 *
 * Safety invariant for offline mutation queues: whenever a write or publish may have taken
 * effect (`OutcomeUnknownError`, `ImportOutcomeUnknownError`, `ImportPublishedError` (it did),
 * `CommittedWithoutResultError`,
 * `StatementWithoutResultError`, `RequestExpiredError`, `WritePathFailedError`,
 * `SpaceFailedError`, or `SessionLostError` / `OwnerUnreachableError` / `StorageUnresponsiveError`
 * with `effect: "unknown"`),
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
  ImportPublishedError,
  LegacyDataError,
  LogCorruptionError,
  ManifestCorruptionError,
  OriginPersistenceRequiredError,
  OutcomeUnknownError,
  OwnerUnreachableError,
  OwnerUnresponsiveError,
  RecordedFailureError,
  RequestExpiredError,
  SessionLostError,
  SpaceFailedError,
  SpillQuotaError,
  StatementWithoutResultError,
  StorageUnresponsiveError,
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
/**
 * How many errors one `classifyError` call may inspect in all, across every path that recurses
 * (the cause walk, the unknown-outcome search under a SQLSTATE wrapper, an import's cause): a
 * bound on the work any input can cause, however its `cause` links are arranged.
 */
const MAX_INSPECTED = 64;

/**
 * One `classifyError` call's state, shared by every recursive path: the errors being classified
 * now (a cause cycle back into one of them answers `null` instead of recursing), and the budget.
 */
interface Walk {
  readonly active: Set<unknown>;
  remaining: number;
}

function newWalk(): Walk {
  return { active: new Set(), remaining: MAX_INSPECTED };
}
const SQLSTATE_PATTERN = /^[0-9A-Z]{5}$/u;

type ErrorCtor = abstract new (...args: never[]) => Error;

type OutcomeTemplate = readonly [
  kind: ErrorKind,
  retryable: boolean,
  mayHavePublished: boolean,
  connectionUsable: boolean,
];

const UNKNOWN_OUTCOME_USABLE: OutcomeTemplate = ["unknown-outcome", false, true, true];
const UNKNOWN_OUTCOME_LOST: OutcomeTemplate = ["unknown-outcome", false, true, false];
const SUPERSEDED: OutcomeTemplate = ["superseded", false, false, false];
const CONNECTION_LOST_RETRYABLE: OutcomeTemplate = ["connection-lost", true, false, false];
const CONNECTION_LOST_FATAL: OutcomeTemplate = ["connection-lost", false, false, false];
const LOCKED: OutcomeTemplate = ["locked", false, false, false];
const LEGACY_IN_USE: OutcomeTemplate = ["locked", true, false, true];
const LEGACY_USABLE: OutcomeTemplate = ["legacy-data", false, false, true];
const LEGACY_FATAL: OutcomeTemplate = ["legacy-data", false, false, false];
const STORE_CONFLICT: OutcomeTemplate = ["store-conflict", false, false, false];
const UNSUPPORTED_FORMAT_USABLE: OutcomeTemplate = ["unsupported-format", false, false, true];
const UNSUPPORTED_FORMAT_FATAL: OutcomeTemplate = ["unsupported-format", false, false, false];
const CORRUPTION_USABLE: OutcomeTemplate = ["corruption", false, false, true];
const CORRUPTION_FATAL: OutcomeTemplate = ["corruption", false, false, false];
const QUOTA_USABLE: OutcomeTemplate = ["quota", false, false, true];
const QUOTA_FATAL: OutcomeTemplate = ["quota", false, false, false];
const CLOSED: OutcomeTemplate = ["closed", false, false, false];
const CANCELLED: OutcomeTemplate = ["cancelled", false, false, true];
const TRANSIENT: OutcomeTemplate = ["transient", true, false, true];
const CONSTRAINT: OutcomeTemplate = ["constraint", false, false, true];
const SQL_ERROR: OutcomeTemplate = ["sql", false, false, true];
const UNKNOWN_ERROR: OutcomeTemplate = ["unknown", false, false, true];

function withSqlState(
  [kind, retryable, mayHavePublished, connectionUsable]: OutcomeTemplate,
  sqlState: string | null,
): ErrorClassification {
  return { kind, retryable, mayHavePublished, connectionUsable, sqlState };
}

function safeGet(record: object, key: string): unknown {
  try {
    return (record as Record<string, unknown>)[key];
  } catch {
    return undefined;
  }
}

function safeInstanceOf(error: unknown, ctor: ErrorCtor): boolean {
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

function classifySqlState(sqlState: string): ErrorClassification {
  if (sqlState.startsWith("23")) return withSqlState(CONSTRAINT, sqlState);
  if (sqlState === "40001" || sqlState === "40P01" || sqlState.startsWith("53"))
    return withSqlState(TRANSIENT, sqlState);
  if (sqlState === "40003") return withSqlState(UNKNOWN_OUTCOME_USABLE, sqlState);
  if (sqlState === "57014") return withSqlState(CANCELLED, sqlState);
  return withSqlState(SQL_ERROR, sqlState);
}

/** A ledger-recorded failure's classification by its code. A `Map`, so an inherited key
 * (`"constructor"`, `"__proto__"`) is never found; each answer is copied before it is returned. */
const RECORDED_CODE_CLASSIFICATIONS: ReadonlyMap<string, ErrorClassification> = new Map(
  Object.entries({
    MINNOW_UNIQUE_VIOLATION: classifySqlState("23505"),
    MINNOW_FOREIGN_KEY_VIOLATION: classifySqlState("23503"),
    MINNOW_RESTRICT_VIOLATION: classifySqlState("23001"),
    MINNOW_NOT_NULL_VIOLATION: classifySqlState("23502"),
    MINNOW_CHECK_VIOLATION: classifySqlState("23514"),
    MINNOW_CLOSED_SET_VIOLATION: classifySqlState("23514"),
    MINNOW_CARDINALITY_VIOLATION: classifySqlState("21000"),
    MINNOW_MISSING_KEY: classifySqlState("P0002"),
    MINNOW_BATCH_TOO_LARGE: classifySqlState("54000"),
    MINNOW_MEMORY_ADMISSION: classifySqlState("53200"),
    MINNOW_CANCELLED: classifySqlState("57014"),
    MINNOW_QUERY_CANCELLED: classifySqlState("57014"),
    MINNOW_STORE_QUOTA: withSqlState(QUOTA_USABLE, null),
    MINNOW_SPILL_QUOTA: withSqlState(QUOTA_USABLE, null),
    MINNOW_PLANNING: withSqlState(SQL_ERROR, null),
    MINNOW_SQL_COMPILE: withSqlState(SQL_ERROR, null),
    MINNOW_PARAMETER_BIND: withSqlState(SQL_ERROR, null),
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
    MINNOW_TRANSACTION_IDLE_TIMEOUT: withSqlState(TRANSIENT, "25P03"),
    MINNOW_SEQUENCE_EXHAUSTED: classifySqlState("2200H"),
    MINNOW_DATETIME_SYNTAX: classifySqlState("22007"),
    MINNOW_INDEX_KEY_TOO_LONG: classifySqlState("54000"),
    MINNOW_VALUE_TOO_LARGE: classifySqlState("54000"),
    MINNOW_PLAN_STALE: withSqlState(TRANSIENT, "0A000"),
  } satisfies Record<string, ErrorClassification>),
);

interface MatchContext {
  readonly record: object;
  readonly sqlState: string | null;
  readonly code: unknown;
  readonly effect: unknown;
  readonly reason: unknown;
  readonly reopenError: unknown;
  readonly cause: unknown;
  readonly walk: Walk;
}

type RuleHandler = (ctx: MatchContext) => ErrorClassification | null;
type DirectRule = readonly [
  ctors: readonly ErrorCtor[],
  names: readonly string[],
  codes: readonly string[],
  result: OutcomeTemplate | RuleHandler,
  defaultSqlState?: string,
];

/**
 * Ordered direct-classification rules. Precedence matters for safety-critical unknown-outcome
 * errors and for newer stored formats vs. corruption. `UnsupportedPageLayoutError` has no rule: the
 * writer raises it for a value it cannot store, never a reader for stored data, so its own SQLSTATE
 * (0A000) classifies it.
 */
const DIRECT_RULES: readonly DirectRule[] = [
  // 1. Unknown-outcome / already-published-without-result errors (safety-critical).
  [
    [OutcomeUnknownError],
    ["OutcomeUnknownError"],
    ["MINNOW_OUTCOME_UNKNOWN"],
    ({ reason, sqlState }) =>
      withSqlState(reason === "expired" ? UNKNOWN_OUTCOME_USABLE : UNKNOWN_OUTCOME_LOST, sqlState),
  ],
  [
    [ImportOutcomeUnknownError, ImportPublishedError],
    ["ImportOutcomeUnknownError", "ImportPublishedError"],
    ["MINNOW_IMPORT_OUTCOME_UNKNOWN", "MINNOW_IMPORT_PUBLISHED"],
    UNKNOWN_OUTCOME_LOST,
    "40003",
  ],
  [
    [CommittedWithoutResultError, StatementWithoutResultError, RequestExpiredError],
    ["CommittedWithoutResultError", "StatementWithoutResultError", "RequestExpiredError"],
    [
      "MINNOW_COMMITTED_WITHOUT_RESULT",
      "MINNOW_STATEMENT_WITHOUT_RESULT",
      "MINNOW_REQUEST_EXPIRED",
    ],
    UNKNOWN_OUTCOME_USABLE,
  ],
  [
    [SessionLostError],
    ["SessionLostError"],
    ["MINNOW_SESSION_LOST"],
    ({ effect, sqlState }) =>
      withSqlState(effect === "none" ? TRANSIENT : UNKNOWN_OUTCOME_USABLE, sqlState),
  ],
  [
    [OwnerUnreachableError, StorageUnresponsiveError],
    ["OwnerUnreachableError", "StorageUnresponsiveError"],
    ["MINNOW_OWNER_UNREACHABLE", "MINNOW_STORAGE_UNRESPONSIVE"],
    ({ effect, sqlState }) =>
      withSqlState(effect === "none" ? CONNECTION_LOST_RETRYABLE : UNKNOWN_OUTCOME_LOST, sqlState),
  ],
  [
    [WritePathFailedError, SpaceFailedError],
    ["WritePathFailedError", "SpaceFailedError", "ReleaseUnsettledError"],
    ["MINNOW_WRITE_PATH_FAILED", "MINNOW_SPACE_FAILED", "MINNOW_RELEASE_UNSETTLED"],
    UNKNOWN_OUTCOME_LOST,
  ],

  // 2. Import proven NOT published.
  [
    [ImportNotPublishedError],
    ["ImportNotPublishedError"],
    ["MINNOW_IMPORT_NOT_PUBLISHED"],
    ({ reopenError, cause, walk, sqlState }) => {
      const connectionUsable = reopenError === undefined;
      const causeClass = cause !== undefined ? classifyDirect(cause, walk, false) : null;
      if (causeClass?.kind === "quota") {
        return withSqlState(
          connectionUsable ? QUOTA_USABLE : QUOTA_FATAL,
          sqlState ?? causeClass.sqlState,
        );
      }
      return {
        kind: "transient",
        retryable: connectionUsable,
        mayHavePublished: false,
        connectionUsable,
        sqlState: sqlState ?? "58030",
      };
    },
  ],

  // 3. Connection-lost and superseded states.
  [[SupersededError], ["SupersededError"], ["MINNOW_SUPERSEDED"], SUPERSEDED],
  [
    [ConnectionRefusedError],
    ["ConnectionRefusedError"],
    ["MINNOW_CONNECTION_REFUSED"],
    ({ reason, sqlState }) =>
      withSqlState(
        reason === "superseded" || reason === "version" ? SUPERSEDED : CONNECTION_LOST_RETRYABLE,
        sqlState,
      ),
  ],
  [
    [OwnerUnresponsiveError],
    ["OwnerUnresponsiveError", "OwnershipLostError"],
    ["MINNOW_OWNER_UNRESPONSIVE", "MINNOW_OWNERSHIP_LOST"],
    CONNECTION_LOST_RETRYABLE,
  ],
  [
    [DatabaseReplacedError],
    ["DatabaseReplacedError", "ProtocolError"],
    ["MINNOW_DATABASE_REPLACED", "MINNOW_PROTOCOL"],
    CONNECTION_LOST_FATAL,
  ],

  // 4. Open/storage refusal categories: locked, legacy-data, store-conflict.
  [[StoreLockedError], ["StoreLockedError"], ["MINNOW_STORE_LOCKED"], LOCKED],
  // By name only: a page that never deletes a 0.x store does not load the class.
  [[], ["LegacyDatabaseInUseError"], ["MINNOW_LEGACY_DATABASE_IN_USE"], LEGACY_IN_USE],
  [[LegacySnapshotError], ["LegacySnapshotError"], [], LEGACY_USABLE],
  [[LegacyDataError], ["LegacyDataError"], ["MINNOW_LEGACY_DATA"], LEGACY_FATAL],
  [[StoreConflictError], ["StoreConflictError"], ["MINNOW_STORE_CONFLICT"], STORE_CONFLICT],

  // 5. Unsupported format (newer/incompatible database or snapshot) vs. corruption.
  [
    [SnapshotVersionError],
    ["SnapshotVersionError"],
    ["MINNOW_SNAPSHOT_VERSION"],
    UNSUPPORTED_FORMAT_USABLE,
  ],
  [
    [DurableFormatError],
    ["DurableFormatError", "UnsupportedCatalogError", "UnsupportedEncodingError"],
    ["MINNOW_FORMAT_UNSUPPORTED", "MINNOW_CATALOG_UNSUPPORTED", "MINNOW_UNSUPPORTED_ENCODING"],
    UNSUPPORTED_FORMAT_FATAL,
  ],
  [[SnapshotFormatError], ["SnapshotFormatError"], ["MINNOW_SNAPSHOT_FORMAT"], CORRUPTION_USABLE],
  [
    [StoreCorruptionError, LogCorruptionError, ManifestCorruptionError],
    [
      "StoreCorruptionError",
      "LogCorruptionError",
      "ManifestCorruptionError",
      "SpillCorruptionError",
      "PageCorruptionError",
      "StructuredValueCorruptionError",
    ],
    [
      "MINNOW_STORE_CORRUPT",
      "MINNOW_LOG_CORRUPT",
      "MINNOW_MANIFEST_CORRUPT",
      "MINNOW_SPILL_CORRUPT",
    ],
    CORRUPTION_FATAL,
  ],

  // 6. Quota and required persistent-storage refusals. Without persistence the same open fails the
  // same way until the user grants it, and no store was opened: the connection is not usable.
  [
    [OriginPersistenceRequiredError],
    ["OriginPersistenceRequiredError"],
    ["MINNOW_ORIGIN_PERSISTENCE_REQUIRED"],
    QUOTA_FATAL,
  ],
  [
    [StoreQuotaError, SpillQuotaError],
    ["StoreQuotaError", "SpillQuotaError", "QuotaExceededError"],
    ["MINNOW_STORE_QUOTA", "MINNOW_SPILL_QUOTA"],
    QUOTA_USABLE,
  ],

  // 7. Closed client/store.
  [
    [ClientClosedError],
    ["ClientClosedError", "StoreClosedError", "WritePathClosedError"],
    ["MINNOW_CLIENT_CLOSED", "MINNOW_STORE_CLOSED", "MINNOW_WRITE_PATH_CLOSED"],
    CLOSED,
  ],

  // 8. Cancellation (including AbortSignal.timeout -> DOMException("TimeoutError")).
  [
    [CancelledError],
    ["CancelledError", "QueryCancelledError", "AbortError", "TimeoutError"],
    ["MINNOW_CANCELLED", "MINNOW_QUERY_CANCELLED"],
    CANCELLED,
  ],

  // 9. Transient resource / idle-timeout / retryable conditions and compile errors.
  [
    [MemoryAdmissionError],
    ["MemoryAdmissionError"],
    ["MINNOW_MEMORY_ADMISSION"],
    // A minimum above the cap (`overCap`) fails the same way on every retry: not retryable.
    ({ record, sqlState }) =>
      withSqlState(
        safeGet(record, "overCap") === true ? SQL_ERROR : TRANSIENT,
        sqlState ?? "53200",
      ),
  ],
  [
    [TransactionIdleTimeoutError],
    ["TransactionIdleTimeoutError"],
    ["MINNOW_TRANSACTION_IDLE_TIMEOUT"],
    TRANSIENT,
    "25P03",
  ],
  // PostgreSQL's SQLSTATE for a stale cached plan, also when a recorded failure kept only the code.
  [[], ["PlanStaleError"], ["MINNOW_PLAN_STALE"], TRANSIENT, "0A000"],
  [
    [SnapshotSourceChangedError],
    ["SnapshotSourceChangedError"],
    ["MINNOW_SNAPSHOT_SOURCE_CHANGED"],
    TRANSIENT,
  ],
  // The statement text is wrong: it fails the same way again, and nothing ran. The parser's
  // `SqlCompileError` (engine/errors.ts) is matched by name/code, never imported, keeping the
  // client bundle free of the SQL front end.
  [[], ["SqlCompileError"], ["MINNOW_SQL_COMPILE"], SQL_ERROR],

  // 10. Ledger-recorded failures carry only the original code.
  [
    [RecordedFailureError],
    ["RecordedFailureError"],
    [],
    ({ code }) => {
      if (typeof code === "string") {
        const recorded = RECORDED_CODE_CLASSIFICATIONS.get(code);
        if (recorded !== undefined) return { ...recorded };
      }
      return null;
    },
  ],
];

function matchesRule(
  error: unknown,
  name: unknown,
  code: unknown,
  [ctors, names, codes]: DirectRule,
): boolean {
  for (const ctor of ctors) if (safeInstanceOf(error, ctor)) return true;
  if (typeof name === "string" && names.includes(name)) return true;
  if (typeof code === "string" && codes.includes(code)) return true;
  return false;
}

function findUnknownOutcomeInCause(error: unknown, walk: Walk): ErrorClassification | null {
  const seen = new Set<unknown>();
  if (typeof error === "object" && error !== null) seen.add(error);
  const rootRecord = asRecord(error);
  let current = rootRecord === null ? undefined : safeGet(rootRecord, "cause");
  for (
    let depth = 0;
    depth < MAX_CAUSE_DEPTH && current !== undefined && current !== null && walk.remaining > 0;
    depth++
  ) {
    if (seen.has(current)) break;
    seen.add(current);
    const classified = classifyDirect(current, walk, false);
    if (classified?.mayHavePublished === true) return classified;
    const currentRecord = asRecord(current);
    current = currentRecord === null ? undefined : safeGet(currentRecord, "cause");
  }
  return null;
}

function classifyDirect(
  error: unknown,
  walk: Walk,
  checkCauseBeforeSqlState = true,
): ErrorClassification | null {
  const record = asRecord(error);
  if (record === null) return null;
  // A cause chain that leads back to an error being classified, or past the budget, adds nothing.
  if (walk.active.has(record) || walk.remaining <= 0) return null;
  walk.remaining--;
  walk.active.add(record);
  try {
    return classifyRecord(error, record, walk, checkCauseBeforeSqlState);
  } finally {
    walk.active.delete(record);
  }
}

function classifyRecord(
  error: unknown,
  record: object,
  walk: Walk,
  checkCauseBeforeSqlState: boolean,
): ErrorClassification | null {
  const sqlState = readSqlState(record);
  const name = safeGet(record, "name");
  const code = safeGet(record, "code");
  const effect = safeGet(record, "effect");
  const reason = safeGet(record, "reason");
  const reopenError = safeGet(record, "reopenError");
  const cause = safeGet(record, "cause");

  for (const rule of DIRECT_RULES) {
    if (!matchesRule(error, name, code, rule)) continue;
    const [, , , result, defaultSqlState] = rule;
    if (typeof result === "function") {
      return result({ record, sqlState, code, effect, reason, reopenError, cause, walk });
    }
    return withSqlState(result, sqlState ?? defaultSqlState ?? null);
  }

  // Program limits without a SQLSTATE of their own on every path (PostgreSQL 54000,
  // program_limit_exceeded): a key or value too large for this build fails the same way again.
  if (
    (sqlState === null &&
      (code === "MINNOW_INDEX_KEY_TOO_LONG" || name === "IndexKeyLimitError")) ||
    code === "MINNOW_VALUE_TOO_LARGE" ||
    name === "ValueTooLargeError"
  ) {
    return classifySqlState(sqlState ?? "54000");
  }

  // 11. PostgreSQL SQLSTATE errors (constraint violations, serialization, cancellation, SQL errors).
  // Never let a wrapper's SQLSTATE downgrade an unknown-outcome cause to mayHavePublished: false.
  if (sqlState !== null) {
    if (checkCauseBeforeSqlState) {
      const unknownOutcome = findUnknownOutcomeInCause(error, walk);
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
  const walk = newWalk();
  const direct = classifyDirect(error, walk);
  if (direct !== null) return direct;

  const seen = new Set<unknown>();
  if (typeof error === "object" && error !== null) seen.add(error);
  const rootRecord = asRecord(error);
  let current = rootRecord === null ? undefined : safeGet(rootRecord, "cause");
  for (
    let depth = 0;
    depth < MAX_CAUSE_DEPTH && current !== undefined && current !== null && walk.remaining > 0;
    depth++
  ) {
    if (seen.has(current)) break;
    seen.add(current);
    const classified = classifyDirect(current, walk);
    if (classified !== null) return classified;
    const currentRecord = asRecord(current);
    current = currentRecord === null ? undefined : safeGet(currentRecord, "cause");
  }

  return withSqlState(UNKNOWN_ERROR, null);
}
