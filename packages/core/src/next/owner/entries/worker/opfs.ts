/**
 * Worker recipe: `installOwnerWorker` over an OPFS store. Importing installs nothing. Deleting a
 * database is a page-level helper in `@minnowdb/core/storage/opfs`.
 */
export { installOwnerWorker } from "../../native-worker.js";
export type { OwnerWorkerScope } from "../../native-worker.js";
export type { OwnerBootOptions } from "../../native-boot.js";
export { createOpfsBackend, StoreLockedError } from "../storage/opfs.js";
export type {
  OpfsBackendOptions,
  OpfsDirectoryLike,
  OpfsRootDirectoryLike,
} from "../storage/opfs.js";
