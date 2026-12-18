/** Public client-only entry: browser worker/local client with zero engine or storage code. */
export { MinnowDatabaseClient } from "../database-client.js";
export type {
  CheckIntegrityOptions,
  ClientLifecycle,
  CorruptIndexReport,
  IntegrityReport,
  InvalidIndexReport,
  MemoryStats,
  MigrationOptions,
  ReindexReport,
  StorageStats,
  WireMigrationPlan,
  WireMigrationStep,
  WritePathStats,
} from "../database-client.js";
export { connectNativeClient, subscribeClientStatus } from "../client-connect.js";
export type { NativeClientConnectionOptions } from "../client-connect.js";
export { classifyError } from "../classify-error.js";
export type { ErrorClassification, ErrorKind } from "../classify-error.js";
export { connectNativeWorkerClient } from "../client-worker-connect.js";
export type { NativeWorkerClientOptions } from "../client-worker-connect.js";
export { NativeLiveStore } from "../live-store.js";
export type {
  NativeKeyedLiveStore,
  NativeLiveDriver,
  NativeLiveOptions,
  NativeStoreSnapshot,
} from "../live-store.js";
export type {
  CallOptions,
  ClientOptions,
  ClientStatus,
  ColumnView,
  ColumnarInput,
  Cursor,
  CursorOptions,
  InsertOptions,
  // eslint-disable-next-line @typescript-eslint/no-deprecated -- Re-exported for compatibility until removal.
  LiveQuery,
  MinnowClient,
  Param,
  PreparedStatement,
  RelayLifecycle,
  Result,
  ResultColumn,
  Row,
  SqlExecutor,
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
  SnapshotImportOptions,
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

export {
  CancelledError,
  ClientClosedError,
  CommittedWithoutResultError,
  ConnectionRefusedError,
  DatabaseReplacedError,
  DurableFormatError,
  ImportNotPublishedError,
  ImportOutcomeUnknownError,
  InFailedTransactionError,
  LegacyDataError,
  LogCorruptionError,
  ManifestCorruptionError,
  NoActiveTransactionError,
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
  StoreConflictError,
  StoreCorruptionError,
  StoreLockedError,
  StoreQuotaError,
  SupersededError,
  TransactionIdleTimeoutError,
  TransactionModeError,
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
export { DatabaseIdentityExhaustedError, UnsupportedPlanError } from "../../errors.js";
export { MemoryAdmissionError } from "../../memory-values.js";
export { InvalidStoreNameError } from "../../store-name.js";
