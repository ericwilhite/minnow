/** Internal native storage entry; no open, worker installation or 0.x fallback on import. */
export {
  chooseBackend,
  deleteDatabase,
  LegacyDataError,
  StoreConflictError,
  OPFS_NAMESPACE,
  INDEXEDDB_PREFIX,
  DEFAULT_DELETE_IN_USE_TIMEOUT_MS,
} from "../../../storage/select.js";
export type {
  ChosenBackend,
  DeleteDatabaseOptions,
  StoragePlatform,
} from "../../../storage/select.js";
