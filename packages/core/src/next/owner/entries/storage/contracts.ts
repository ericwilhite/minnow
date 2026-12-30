/** Backend-independent storage contracts (`StorageBackend`, `StoreSession`, `OwnerLease`, `AcquireOptions`) and `StoreLockedError`. */
export { StoreLockedError } from "../../../storage-errors.js";
export type {
  StorageBackend,
  StoreSession,
  OwnerLease,
  AcquireOptions,
} from "../../../storage/contract.js";
