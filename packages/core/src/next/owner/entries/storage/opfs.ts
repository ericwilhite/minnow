/** Internal native storage entry; no open, worker installation or 0.x fallback on import. */
export {
  createOpfsBackend,
  deleteOpfsDatabase,
  OPFS_NAMESPACE,
  DEFAULT_DELETE_IN_USE_TIMEOUT_MS,
} from "../../../storage/opfs.js";
export { StoreLockedError } from "../../../storage-errors.js";
export type {
  DeleteLockManagerLike,
  DeleteOpfsDatabaseOptions,
  OpfsBackendOptions,
  OpfsDirectoryLike,
  OpfsRootDirectoryLike,
} from "../../../storage/opfs.js";
