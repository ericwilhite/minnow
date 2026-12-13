/** Internal native storage entry; no open, worker installation or 0.x fallback on import. */
export {
  chooseBackend,
  deleteDatabase,
  deleteLegacyDatabase,
  listDatabases,
  LegacyDataError,
  StoreConflictError,
  OPFS_NAMESPACE,
  INDEXEDDB_PREFIX,
  DEFAULT_DELETE_IN_USE_TIMEOUT_MS,
} from "../../../storage/select.js";
export type {
  ChooseBackendOptions,
  ChosenBackend,
  DatabaseInfo,
  DeleteDatabaseOptions,
  StoragePlatform,
} from "../../../storage/select.js";
export { StoreLockedError } from "../../../storage-errors.js";
export {
  ensureOriginPersistence,
  OriginPersistenceRequiredError,
} from "../../../storage/persistence.js";
export type {
  OriginPersistencePolicy,
  OriginPersistenceReason,
  OriginPersistenceStatus,
  PersistenceStorageManager,
} from "../../../storage/persistence.js";
