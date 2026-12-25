import { DatabaseIdentityExhaustedError, OriginPersistenceRequiredError } from "../errors.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { InvalidStoreNameError } from "../store-name.js";
import {
  DurableFormatError,
  LegacyDataError,
  LogCorruptionError,
  ManifestCorruptionError,
  StoreConflictError,
  StoreCorruptionError,
  StoreLockedError,
  StoreQuotaError,
} from "./errors.js";

/**
 * Deterministic refusals reported during owner startup: starting the same owner again on the same
 * store, settings and origin fails the same way, so the typed refusal surfaces on the first
 * failure (one spawn, its locks released) instead of being retried for the discovery bound and
 * wrapped in `OwnerUnreachableError`. A legacy, corrupt or newer-format store (`DurableFormatError`
 * covers `UnsupportedCatalogError` and `UnsupportedEncodingError`); a store another adapter or
 * process holds; a full origin (`StoreQuotaError`); an exhausted database identity; an invalid
 * store name; a memory minimum above the cap (`overCap`; plain memory pressure is transient and
 * retried); or required origin persistence declined inside a worker backend opener. Automatic
 * retries stop; an explicit `start()` after the condition changed (space freed, a larger cap,
 * persistence granted) tries again. Only a full origin ends without anything done here, so it is
 * asked again: by a request, never sooner than `fullStorageTiming.restartMs` after the last
 * refusal, and on a timer while there are live queries (`#retryWhileFull`).
 */
export function isTerminalStartupError(error: unknown): error is Error {
  return (
    error instanceof LegacyDataError ||
    error instanceof StoreCorruptionError ||
    error instanceof StoreConflictError ||
    error instanceof StoreLockedError ||
    error instanceof LogCorruptionError ||
    error instanceof ManifestCorruptionError ||
    error instanceof DurableFormatError ||
    error instanceof StoreQuotaError ||
    error instanceof DatabaseIdentityExhaustedError ||
    error instanceof OriginPersistenceRequiredError ||
    error instanceof InvalidStoreNameError ||
    (error instanceof MemoryAdmissionError && error.overCap)
  );
}
