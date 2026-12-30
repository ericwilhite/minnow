/** OPFS durable storage backend and database deletion helpers. */
export { createOpfsBackend, deleteOpfsDatabase } from "../../../storage/opfs.js";
export { StoreLockedError } from "../../../storage-errors.js";
export type {
  DeleteLockManagerLike,
  DeleteOpfsDatabaseOptions,
  OpfsBackendOptions,
  OpfsDirectoryLike,
  OpfsRootDirectoryLike,
} from "../../../storage/opfs.js";
