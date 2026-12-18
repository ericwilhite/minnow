/**
 * Worker recipe: `installOwnerWorker` over the store `chooseBackend` picks. Importing installs
 * nothing. Page-level helpers (deleting or listing databases, origin persistence) live in
 * `@minnowdb/core/storage/auto` and `@minnowdb/core/storage/persistence`.
 */
export { installOwnerWorker } from "../../native-worker.js";
export type { OwnerWorkerScope } from "../../native-worker.js";
export type { OwnerBootOptions } from "../../native-boot.js";
export {
  chooseBackend,
  LegacyDataError,
  StoreConflictError,
  StoreLockedError,
} from "../storage/auto.js";
export type { ChooseBackendOptions, ChosenBackend, StoragePlatform } from "../storage/auto.js";
