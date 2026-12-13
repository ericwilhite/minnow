/** Browser origin eviction-protection helper; zero engine or storage-backend imports. */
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
