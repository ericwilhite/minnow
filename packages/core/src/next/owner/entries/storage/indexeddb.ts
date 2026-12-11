/** Internal native storage entry; no open, worker installation or 0.x fallback on import. */
export {
  createIndexedDbBackend,
  deleteIndexedDbDatabase,
  INDEXEDDB_PREFIX,
  DEFAULT_IDB_DELETE_BLOCKED_MS,
  DEFAULT_DELETE_IN_USE_TIMEOUT_MS,
} from "../../../storage/indexeddb.js";
export type {
  DeleteLockManagerLike,
  DeleteIndexedDbDatabaseOptions,
  IndexedDbBackendOptions,
} from "../../../storage/indexeddb.js";
export { openIndexedDb } from "../../../storage/idb-like.js";
