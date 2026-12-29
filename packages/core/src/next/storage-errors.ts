/**
 * Shared leaf module for storage and spill error classes that cross the owner/client boundary.
 *
 * Defined once with zero runtime dependencies so storage, spill, owner, and thin-client bundles
 * share exact class identity (`===` and `instanceof`) without pulling storage/spill
 * implementations into client bundles.
 */
import { MinnowError } from "../minnow-error.js";

/** A publish was rejected (outcome unknown) or ownership was lost: reopen to continue writing. */
export class SpaceFailedError extends MinnowError {
  readonly code = "MINNOW_SPACE_FAILED";
  override readonly name = "SpaceFailedError";
  /** Set when full storage is why: a reopen settles it, and reads go on (`rootUnsettled`). */
  readonly storageFull?: true;
  constructor(cause?: unknown) {
    super(
      "The extent space failed after a rejected publish; reopen the store",
      cause === undefined ? undefined : { cause },
    );
  }
}

/**
 * The platform refused space. Implementations map every quota signal to it by error name:
 * `QuotaExceededError` everywhere, and `InvalidStateError` from a sync-handle *write* on WebKit
 * when the disk is full (bug 327929).
 */
export class StoreQuotaError extends MinnowError {
  readonly code = "MINNOW_STORE_QUOTA";
  override readonly name = "StoreQuotaError";
  constructor(message = "Storage quota exceeded") {
    super(message);
  }
}

/**
 * The refusal of space behind `error`: `error` itself, or a cause of it, that is a
 * `StoreQuotaError` (matched by code, so one rebuilt from a message counts too). Null when full
 * storage is not the reason. A refused *spill* is the statement's own failure and is not one.
 */
export function quotaRefusal(error: unknown): StoreQuotaError | null {
  let current: unknown = error;
  for (let depth = 0; depth < 8 && typeof current === "object" && current !== null; depth++) {
    const record = current as { readonly code?: unknown; readonly cause?: unknown };
    if (record.code === "MINNOW_STORE_QUOTA") return current as StoreQuotaError;
    current = record.cause;
  }
  return null;
}

/**
 * A root was written whole, and then storage refused to store it: a reopen may find it or not. It
 * is no `StoreQuotaError`, also not as a cause, since that promises that nothing changed.
 */
export function rootUnsettled(refusal: StoreQuotaError): SpaceFailedError {
  const error = new SpaceFailedError();
  error.message = `A root was written and may not be stored: ${refusal.message}`;
  Object.defineProperty(error, "storageFull", { value: true, enumerable: true });
  return error;
}

/** Whether full storage is the reason of `error`: a refusal, or a root that one left unsettled. */
export function failedForSpace(error: unknown): boolean {
  let current: unknown = error;
  for (let depth = 0; depth < 8 && typeof current === "object" && current !== null; depth++) {
    const record = current as { readonly storageFull?: unknown; readonly cause?: unknown };
    if (record.storageFull === true) return true;
    current = record.cause;
  }
  return quotaRefusal(error) !== null;
}

/** What writes fail with once storage is full: `refusal` in the words of an open database. */
export function writesRefused(refusal: StoreQuotaError): StoreQuotaError {
  const text =
    "The browser's storage for this site is full, so nothing was stored. " +
    "Reads still work; writes work again once space is freed.";
  return refusal.message.startsWith(text)
    ? refusal
    : new StoreQuotaError(`${text} (${refusal.message})`);
}

/**
 * The browser's storage stopped answering: an operation it had accepted neither ended nor showed a
 * sign of life for `silentMs` while the owner ran. The owner closes; opening the database again
 * works once the browser's storage does.
 */
export class StorageUnresponsiveError extends MinnowError {
  readonly code = "MINNOW_STORAGE_UNRESPONSIVE";
  override readonly name = "StorageUnresponsiveError";
  readonly silentMs: number;
  /**
   * What is known about the request's effect, as `SessionLostError.effect`. `none`: it had not
   * reached its commit, so nothing of it took effect. `unknown`: its commit may still be stored.
   */
  readonly effect: "none" | "unknown";
  constructor(silentMs: number, effect: "none" | "unknown" = "unknown", options?: ErrorOptions) {
    super(
      `The browser's storage has not answered for ${String(Math.round(silentMs / 1_000))} seconds; ` +
        (effect === "none"
          ? "nothing of this request took effect. "
          : "this request may or may not have taken effect: check before you repeat it. ") +
        "Open the database again; if that fails too, restart the browser",
      options,
    );
    this.silentMs = silentMs;
    this.effect = effect;
  }
}

/**
 * The `StorageUnresponsiveError` behind `error`: `error` itself, a cause of it, or one of several
 * errors of a cleanup. Null when silent storage is not the reason.
 */
export function storageUnresponsive(error: unknown): StorageUnresponsiveError | null {
  let current: unknown = error;
  for (let depth = 0; depth < 8 && typeof current === "object" && current !== null; depth++) {
    const record = current as { readonly code?: unknown; readonly cause?: unknown };
    if (record.code === "MINNOW_STORAGE_UNRESPONSIVE") return current as StorageUnresponsiveError;
    if (current instanceof AggregateError)
      for (const one of current.errors) {
        const found = one === current ? null : storageUnresponsive(one);
        if (found !== null) return found;
      }
    current = record.cause;
  }
  return null;
}

/** `error`, said for a request with this `effect` when silent storage is its reason. */
export function forRequest(error: unknown, effect: "none" | "unknown"): unknown {
  const silent = storageUnresponsive(error);
  return silent === null || (silent === error && silent.effect === effect)
    ? error
    : new StorageUnresponsiveError(silent.silentMs, effect, { cause: error });
}

/** The platform refused space for spill. The query fails; the database is unaffected. */
export class SpillQuotaError extends MinnowError {
  readonly code = "MINNOW_SPILL_QUOTA";
  override readonly name = "SpillQuotaError";
  constructor(message = "Spill quota exceeded") {
    super(message);
  }
}

/** Stored bytes that cannot be what was written: out-of-range reads, failed checksums. */
export class StoreCorruptionError extends MinnowError {
  readonly code = "MINNOW_STORE_CORRUPT";
  override readonly name = "StoreCorruptionError";
  constructor(message = "Store corruption detected") {
    super(message);
  }
}

/** Read-only identification of the shipped 0.x stores. This is a refusal, never an upgrade. */
export class LegacyDataError extends MinnowError {
  readonly code = "MINNOW_LEGACY_DATA";
  override readonly name = "LegacyDataError";
  readonly store: "opfs" | "indexeddb";
  readonly location: string;
  constructor(store: "opfs" | "indexeddb", location: string) {
    super(
      `The database at ${store === "opfs" ? "OPFS" : "IndexedDB"} "${location}" was written by Minnow 0.x; Minnow 1.0 does not open it. The old data has not been changed. Use a new database name or explicitly delete the old database.`,
    );
    this.store = store;
    this.location = location;
  }
}

/**
 * `deleteLegacyDatabase()` found tabs that still run Minnow 0.x: that store is unchanged. Try again
 * later, or ask them to reload (`openTabs: "ask"`).
 */
export class LegacyDatabaseInUseError extends MinnowError {
  readonly code = "MINNOW_LEGACY_DATABASE_IN_USE";
  override readonly name = "LegacyDatabaseInUseError";
  readonly store: "opfs" | "indexeddb";
  constructor(store: "opfs" | "indexeddb", databaseName: string, options?: ErrorOptions) {
    super(
      `The Minnow 0.x database "${databaseName}" was not deleted: ${
        store === "opfs"
          ? "a tab that runs Minnow 0.x has it open"
          : "a tab that runs Minnow 0.x may have it open (0.x does not say which IndexedDB database a tab uses)"
      }. Try again when those tabs are closed or reloaded.`,
      options,
    );
    this.store = store;
  }
}

/** The database exists in a store other than the one this context would open. */
export class StoreConflictError extends MinnowError {
  readonly code = "MINNOW_STORE_CONFLICT";
  override readonly name = "StoreConflictError";
  readonly location: string;
  constructor(location: string) {
    super(
      `This context would open OPFS, but the database exists in IndexedDB ("${location}"); refusing to open an empty store over it`,
    );
    this.location = location;
  }
}

/**
 * The exclusive ownership lock was acquired (no live Minnow owner holds it), but the platform's
 * file handles stayed busy past the acquisition timeout (for example, an OS/browser orphan file
 * lock after clearing site data while open).
 */
export class StoreLockedError extends MinnowError {
  readonly code = "MINNOW_STORE_LOCKED";
  override readonly name = "StoreLockedError";
  readonly storeName: string;
  readonly waitedMs: number;
  constructor(storeName: string, waitedMs: number, options?: ErrorOptions) {
    super(
      `The store "${storeName}" is locked by the browser or OS and did not become available within ${String(waitedMs)} ms`,
      options,
    );
    this.storeName = storeName;
    this.waitedMs = waitedMs;
  }
}
