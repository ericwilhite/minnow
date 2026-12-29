/** Public client-only entry: browser worker/local client with zero engine or storage code. */
export { MinnowDatabaseClient } from "../database-client.js";
export type {
  CheckIntegrityOptions,
  CompactOptions,
  CompactReport,
  CorruptIndexReport,
  IntegrityReport,
  InvalidIndexReport,
  MemoryStats,
  MigrationOptions,
  ReindexReport,
  WireMigrationPlan,
  WireMigrationStep,
} from "../database-client.js";
export { connectClient } from "../client-connect.js";
export type { ClientConnectionOptions } from "../client-connect.js";
export { classifyError } from "../classify-error.js";
export type { ErrorClassification, ErrorKind } from "../classify-error.js";
export { MinnowError } from "../../../minnow-error.js";
export { connectWorkerClient } from "../client-worker-connect.js";
export type { WorkerClientOptions } from "../client-worker-connect.js";
export { LiveStore } from "../live-store.js";
export type {
  KeyedLiveStore,
  LiveDriver,
  LiveStoreOptions,
  LiveStoreSnapshot,
} from "../live-store.js";
export type {
  CallOptions,
  ClientStatus,
  ColumnView,
  ColumnarInput,
  Cursor,
  CursorOptions,
  InsertOptions,
  Key,
  KeyChange,
  KeyChangeOptions,
  KeyInput,
  KeyValue,
  KeyedChanges,
  MinnowClient,
  Param,
  PreparedStatement,
  Result,
  ResultColumn,
  Row,
  SchemaCatalog,
  SqlExecutor,
  StorageStats,
  Transaction,
  TransactionOptions,
  UpsertConflictOperator,
  UpsertConflictWhere,
  UpsertOptions,
  ValidityBytes,
  Value,
  WriteInput,
  WriteOptions,
} from "../api.js";
export type { MinnowSqlDriver, MinnowSqlExecutor } from "../sql-driver.js";
export type {
  SnapshotApi,
  SnapshotExportOptions,
  SnapshotExportProgress,
  SnapshotImportOptions,
  SnapshotImportProgress,
  SnapshotSummary,
} from "../snapshot-api.js";

export { AmbiguousResultColumnError } from "../result.js";

export type {
  CatalogColumnDescription,
  CatalogDescription,
  CatalogIndexDescription,
  CatalogTableDescription,
  ExplainDescription,
} from "../inspection.js";

export {
  DatetimeSyntaxError,
  formatDate,
  formatTimestamp,
  parseDate,
  parseTimestamp,
  timestampFromDate,
  unixMillisFromTimestamp,
} from "../../temporal.js";
export type { PhysicalType } from "../../types.js";
export type { Int128Values, Int64Values, WideCoefficients } from "../../vector/vector.js";

export {
  CancelledError,
  ClientClosedError,
  CommittedWithoutResultError,
  ConnectionRefusedError,
  type ConnectionRefusedReason,
  DatabaseReplacedError,
  DurableFormatError,
  ImportNotPublishedError,
  ImportPublishedError,
  ImportOutcomeUnknownError,
  InFailedTransactionError,
  LegacyDataError,
  LogCorruptionError,
  ManifestCorruptionError,
  MissingKeyError,
  NoActiveTransactionError,
  OriginPersistenceRequiredError,
  OutcomeUnknownError,
  OwnerUnreachableError,
  OwnerUnresponsiveError,
  ReadOnlyTransactionError,
  RecordedFailureError,
  RequestExpiredError,
  SavepointNotFoundError,
  SequenceStateError,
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
  TransactionModeError,
  UnsupportedCatalogError,
  UnsupportedEncodingError,
  WritePathFailedError,
} from "../errors.js";
export {
  LegacySnapshotError,
  SnapshotBudgetError,
  SnapshotFormatError,
  SnapshotHandleError,
  SnapshotScopeError,
  SnapshotSourceChangedError,
  SnapshotVersionError,
} from "../../snapshot-errors.js";
export {
  DatabaseIdentityExhaustedError,
  IndexKeyLimitError,
  UnsupportedPlanError,
} from "../../errors.js";
export { SequenceExhaustedError } from "../../access/write-path.js";
export { PlanningError } from "../../planning-error.js";
export {
  CannotConvertError,
  CardinalityError,
  DatetimeOverflowError,
  DivisionByZeroError,
  ExecutionError,
  NumericOutOfRangeError,
  ParameterBindError,
  PlanStaleError,
  QueryCancelledError,
} from "../../exec/errors.js";
export {
  BatchTooLargeError,
  CardinalityViolationError,
  CheckViolationError,
  ClosedSetViolationError,
  ForeignKeyViolationError,
  NotNullViolationError,
  RestrictViolationError,
  UniqueViolationError,
} from "../../access/modify.js";
export { MemoryAdmissionError } from "../../memory-values.js";
export { InvalidStoreNameError } from "../../store-name.js";
