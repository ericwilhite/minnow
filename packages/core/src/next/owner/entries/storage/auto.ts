/** Automatic OPFS/IndexedDB storage selection, database listing/deletion, and origin persistence. */
export {
  chooseBackend,
  deleteDatabase,
  listDatabases,
  LegacyDataError,
  StoreConflictError,
} from "../../../storage/select.js";
export type {
  ChooseBackendOptions,
  ChosenBackend,
  DatabaseInfo,
  DeleteDatabaseOptions,
  ListDatabasesOptions,
  StoragePlatform,
} from "../../../storage/select.js";
export { deleteLegacyDatabase } from "../../../storage/legacy-delete.js";
export type { DeleteLegacyDatabaseOptions } from "../../../storage/legacy-delete.js";
export { LegacyDatabaseInUseError, StoreLockedError } from "../../../storage-errors.js";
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
