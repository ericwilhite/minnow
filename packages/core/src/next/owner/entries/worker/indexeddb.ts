/**
 * Worker recipe: `installOwnerWorker` over an IndexedDB store. Importing installs nothing.
 * Deleting a database is a page-level helper in `@minnowdb/core/storage/indexeddb`.
 */
export { installOwnerWorker } from "../../native-worker.js";
export type { OwnerWorkerScope } from "../../native-worker.js";
export type { OwnerBootOptions } from "../../native-boot.js";
export { createIndexedDbBackend, openIndexedDb } from "../storage/indexeddb.js";
export type { IndexedDbBackendOptions } from "../storage/indexeddb.js";
export { StoreLockedError } from "../storage/contracts.js";
