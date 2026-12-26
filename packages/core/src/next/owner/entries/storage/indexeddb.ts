/** IndexedDB durable storage backend and database deletion helpers. */
export { createIndexedDbBackend, deleteIndexedDbDatabase } from "../../../storage/indexeddb.js";
export type {
  DeleteLockManagerLike,
  DeleteIndexedDbDatabaseOptions,
  IndexedDbBackendOptions,
} from "../../../storage/indexeddb.js";
export { openIndexedDb } from "../../../storage/idb-like.js";
export type { IdbDatabaseLike } from "../../../storage/idb-like.js";
