/** Native contracts only; retired 0.x block/transaction/lease formats are not adapted. */
export { StoreLockedError } from "../../../storage-errors.js";
export type {
  StorageBackend,
  StoreSession,
  OwnerLease,
  AcquireOptions,
} from "../../../storage/contract.js";
