/**
 * The slice of IndexedDB the IndexedDB backend (indexeddb.ts) uses, shaped like the platform so
 * its rules hold for both implementations: the real one (`openIndexedDb`, below) and the
 * simulated one with a crash model (sim-idb.ts), which the storage kit runs.
 *
 * ## Rules (the platform's)
 * - A transaction's requests are issued from its body and from its requests' callbacks only; it
 *   commits when the last callback returns with nothing pending (no awaits on other work).
 * - Read-write transactions whose scopes overlap run one at a time, in creation order.
 * - `strict` durability: when the transaction completes, it and every transaction committed before
 *   it are durable. `relaxed`: durable at the next strict commit (one write-ahead log per origin
 *   database: Chromium's LevelDB, Firefox's and WebKit's SQLite). A transaction that changed
 *   nothing need not flush, so callers that need a barrier write something.
 * - Requests execute in the order they are issued; a read sees every earlier request of its
 *   transaction and none after. Values cross a structured-clone boundary at `put` and at every
 *   read. A request issued while the transaction is not active (outside its body and its
 *   callbacks, or after it finished) throws `TransactionInactiveError`; an empty key range throws
 *   `DataError`; a write in a read-only transaction throws `ReadOnlyError`. `idb-scenarios.ts` pins
 *   these, and the browser suite checks the simulator against the platform on them.
 * - An exception in a callback, or `abort(reason)`, aborts the transaction: nothing it did
 *   applies, and the promise rejects with the reason. A quota failure rejects with
 *   `StoreQuotaError`.
 *
 * ## Values
 * Numeric keys for byte records (offset → `{ offset, bytes }`), string keys for small records.
 * Bytes are stored as exact-size `ArrayBuffer`s, never Blobs (Firefox writes Blobs at 8 MB/s with
 * one fsync each) and never views (structured clone would copy the whole underlying buffer).
 */
import { DURABLE_FORMATS, DurableFormatError } from "../durable-format.js";
import { SpaceFailedError } from "../storage-errors.js";
import {
  isLegacyIndexedDb,
  LegacyDataError,
  probeIndexedDb,
  refuseLegacyIndexedDb,
} from "./legacy-data.js";
import { StoreCorruptionError, StoreQuotaError } from "./contract.js";

export type IdbKey = number | string;

/** A numeric key range; an omitted bound is open-ended. */
export interface IdbRange {
  readonly lower?: number;
  readonly upper?: number;
  readonly lowerOpen?: boolean;
  readonly upperOpen?: boolean;
}

/** A byte record: `bytes` stored at data-space (or log, or scratch) offset `offset`. */
export interface ByteRecord {
  readonly offset: number;
  readonly bytes: ArrayBuffer;
}

export interface IdbStoreLike {
  get(key: IdbKey, then: (value: unknown) => void): void;
  /** Values with numeric keys in `range`, in key order (at most `count` when given). */
  getAll(range: IdbRange, then: (values: unknown[]) => void, count?: number): void;
  /** Keys in `range`, in key order (no values are read; at most `count` when given). */
  getAllKeys(range: IdbRange, then: (keys: IdbKey[]) => void, count?: number): void;
  /** The value with the highest key in `range` (or in the store), or undefined. */
  last(range: IdbRange | null, then: (value: unknown) => void): void;
  put(key: IdbKey, value: unknown): void;
  delete(key: IdbKey): void;
  deleteRange(range: IdbRange): void;
  clear(): void;
}

export interface IdbTransactionLike {
  store(name: string): IdbStoreLike;
  /** Aborts: the transaction's promise rejects with `reason`, and no callback runs any more. */
  abort(reason: Error): void;
  /** Calls `heard` whenever one of its requests, issued from now on, ends: it is alive. */
  onProgress?(heard: () => void): void;
}

export interface IdbDatabaseLike {
  transaction(
    stores: readonly string[],
    mode: "readonly" | "readwrite",
    durability: "strict" | "relaxed",
    body: (tx: IdbTransactionLike) => void,
  ): Promise<void>;
  close(): void;
}

/** The object stores of one database. */
export const IDB_STORES = [
  "meta",
  "roots",
  "data",
  "data-index",
  "log",
  "log-index",
  "spill",
  "spill-index",
] as const;
export const IDB_VERSION = DURABLE_FORMATS.indexedDb.version;

/**
 * What an IndexedDB database's object stores say it is: `native` (exactly the 1.0 stores),
 * `legacy` (the 0.x `catalog`/`manifests`/`blocks` stores), `empty` (no stores), or `unknown`
 * (anything else: another application's database, or a partial or extended layout).
 */
export type IdbLayout = "native" | "legacy" | "empty" | "unknown";

export function idbLayout(stores: readonly string[]): IdbLayout {
  if (stores.length === 0) return "empty";
  if (isLegacyIndexedDb(stores)) return "legacy";
  if (stores.length === IDB_STORES.length && IDB_STORES.every((store) => stores.includes(store)))
    return "native";
  return "unknown";
}

/**
 * The IndexedDB database `name` of a 1.0 store, or null when there is none. `published`: it has a
 * root, so it holds a database. A creation that ended before its first root holds none.
 */
export function inspectIndexedDb(
  factory: IDBFactory,
  name: string,
): Promise<{ readonly stores: readonly string[]; readonly published: boolean } | null> {
  return probeIndexedDb(factory, name, async (database) => {
    const stores = Array.from(database.objectStoreNames as ArrayLike<string>);
    if (!stores.includes("roots")) return { stores, published: false };
    const roots = await new Promise<number>((resolve, reject) => {
      const tx = database.transaction("roots", "readonly");
      const count = tx.objectStore("roots").count();
      count.onsuccess = () => {
        resolve(count.result);
      };
      tx.onabort = () => {
        reject(tx.error ?? new Error(`Cannot inspect IndexedDB ${name}`));
      };
    });
    return { stores, published: roots > 0 };
  });
}

/**
 * The typed refusal for a database whose layout is not this build's to `open` or `delete`, or
 * null. A 0.x layout is `LegacyDataError`; an unknown layout is `StoreCorruptionError`. Deleting
 * an empty database is allowed (it holds nothing); opening one is not, because a fresh native
 * database is created at version 0, never adopted.
 */
export function indexedDbLayoutRefusal(
  name: string,
  layout: IdbLayout,
  purpose: "open" | "delete",
): Error | null {
  if (layout === "native" || (layout === "empty" && purpose === "delete")) return null;
  if (layout === "legacy") return new LegacyDataError("indexeddb", name);
  return new StoreCorruptionError(
    `IndexedDB "${name}" does not hold the Minnow 1.0 layout (${layout === "empty" ? "it has no object stores" : "unrecognized object stores"}); refusing to ${purpose} it. Use a new database name or explicitly remove the old data`,
  );
}
const errorName = (error: unknown): string =>
  typeof error === "object" && error !== null && "name" in error ? String(error.name) : "";

function keyRange(range: IdbRange | null): IDBKeyRange | null {
  if (range === null) return null;
  const { lower, upper, lowerOpen = false, upperOpen = false } = range;
  if (lower !== undefined && upper !== undefined)
    return IDBKeyRange.bound(lower, upper, lowerOpen, upperOpen);
  if (lower !== undefined) return IDBKeyRange.lowerBound(lower, lowerOpen);
  if (upper !== undefined) return IDBKeyRange.upperBound(upper, upperOpen);
  return null;
}

const NATIVE_IDB_PREFIX = "minnow-core:";

/**
 * Opens (creating if needed) the IndexedDB database `name`, as the `database` option of
 * `createIndexedDbBackend` needs it.
 */
export async function openIndexedDb(factory: IDBFactory, name: string): Promise<IdbDatabaseLike> {
  // Unversioned inspection precedes the native schema upgrade, including direct callers. A 0.x
  // store of the same name counts only where there is no 1.0 store yet: a tab that still runs 0.x
  // may have made it since.
  const found = await inspectIndexedDb(factory, name);
  if (
    found?.published !== true &&
    name.startsWith(NATIVE_IDB_PREFIX) &&
    name.length > NATIVE_IDB_PREFIX.length
  )
    await refuseLegacyIndexedDb(factory, name.slice(NATIVE_IDB_PREFIX.length));
  // An existing database must already hold the native layout; anything else (0.x, another
  // application's, empty) refuses here, read-only, before the versioned open could upgrade it.
  if (found !== null) {
    const refusal = indexedDbLayoutRefusal(name, idbLayout(found.stores), "open");
    if (refusal !== null) throw refusal;
  }
  const database = await new Promise<IDBDatabase>((resolve, reject) => {
    let failure: Error | null = null;
    let settled = false;
    const request = factory.open(name, IDB_VERSION);
    request.onupgradeneeded = (event) => {
      // Only a database that did not exist (version 0, no stores) is initialized. Any existing
      // older database is refused before an edit: a 0.x layout (an old writer may have created
      // it since the preflight), another application's version-1 database, or an older native
      // development schema, which is not a supported predecessor (AGENTS.md). Aborting the
      // upgrade leaves its version and stores exactly as they were.
      const stores = Array.from(request.result.objectStoreNames);
      if (event.oldVersion !== 0 || stores.length !== 0) {
        const layout = idbLayout(stores);
        failure =
          layout === "native"
            ? new DurableFormatError(
                `IndexedDB "${name}" holds native schema version ${String(event.oldVersion)}, which this build (schema ${String(IDB_VERSION)}) does not upgrade`,
                "older",
              )
            : (indexedDbLayoutRefusal(name, layout, "open") ??
              new StoreCorruptionError(`IndexedDB "${name}" has an unrecognized layout`));
        request.transaction?.abort();
        return;
      }
      if (settled) {
        request.transaction?.abort();
        return;
      }
      for (const store of IDB_STORES) request.result.createObjectStore(store);
    };
    request.onsuccess = () => {
      // Same version: no upgrade ran, so nothing was changed. Only the exact native layout opens.
      failure ??= indexedDbLayoutRefusal(
        name,
        idbLayout(Array.from(request.result.objectStoreNames)),
        "open",
      );
      if (settled || failure !== null) request.result.close();
      if (!settled) {
        if (failure !== null) reject(failure);
        else resolve(request.result);
      }
      settled = true;
    };
    request.onerror = () => {
      const cause = failure ?? request.error ?? new Error(`Cannot open IndexedDB ${name}`);
      if (!settled) {
        // A racing old writer at I3–I8 can reject the native v2 open before upgrade fires.
        if (errorName(cause) === "VersionError")
          void refuseLegacyIndexedDb(factory, name).then(
            () => reject(new DurableFormatError("Unknown native IndexedDB schema version")),
            reject,
          );
        else reject(cause);
      }
      settled = true;
    };
    request.onblocked = (event) => {
      settled = true;
      // The native schema is v2. A blocked upgrade from v1 is the I1 legacy marker,
      // including a writer that won the race after preflight and kept its connection.
      // Another open would queue behind this blocked request and never inspect it.
      reject(
        event.oldVersion === 1
          ? new LegacyDataError("indexeddb", name)
          : new Error(`IndexedDB ${name} is blocked by an open connection of another version`),
      );
    };
  });
  let closed = false;
  let connectionLost: Error | null = null;
  const markLost = (error: unknown, fallbackMessage: string): Error => {
    connectionLost ??= error instanceof Error ? error : new Error(fallbackMessage);
    if (!closed) {
      closed = true;
      database.onclose = null;
      database.onversionchange = null;
      try {
        database.close();
      } catch {
        // Already closed.
      }
    }
    return connectionLost;
  };
  const isConnectionLostError = (error: unknown): boolean => {
    const name = errorName(error);
    return name === "InvalidStateError" || name === "UnknownError";
  };
  database.onversionchange = () => {
    markLost(null, `IndexedDB ${name} connection closed by versionchange`);
  };
  database.onclose = () => {
    if (!closed) {
      markLost(null, `IndexedDB ${name} connection closed unexpectedly`);
    }
  };
  return {
    transaction(stores, mode, durability, body) {
      if (connectionLost !== null) {
        return Promise.reject(new SpaceFailedError(connectionLost));
      }
      return new Promise<void>((resolve, reject) => {
        let failure: Error | null = null;
        let heard: (() => void) | null = null;
        let tx: IDBTransaction;
        try {
          tx = database.transaction([...stores], mode, { durability });
        } catch (error) {
          if (!closed && isConnectionLostError(error)) {
            reject(
              new SpaceFailedError(
                markLost(error, `IndexedDB ${name} connection lost (${errorName(error)})`),
              ),
            );
            return;
          }
          reject(error instanceof Error ? error : new Error(String(error)));
          return;
        }
        const fail = (error: unknown) => {
          failure ??= error instanceof Error ? error : new Error(String(error));
          try {
            tx.abort();
          } catch {
            // Already finished.
          }
        };
        /** Runs a request callback; an exception aborts the transaction. */
        const guarded =
          <T>(then: (value: T) => void) =>
          (value: T) => {
            heard?.();
            // Given up: the caller may use the buffers of its callbacks for something else.
            if (failure !== null) return;
            try {
              then(value);
            } catch (error) {
              fail(error);
            }
          };
        tx.oncomplete = () => {
          resolve();
        };
        tx.onabort = () => {
          const cause = failure ?? tx.error;
          if (errorName(cause) === "QuotaExceededError") {
            reject(new StoreQuotaError(`IndexedDB refused space (${errorName(cause)})`));
            return;
          }
          if (
            connectionLost !== null ||
            (!closed && failure === null && isConnectionLostError(cause))
          ) {
            reject(
              new SpaceFailedError(
                markLost(cause, `IndexedDB ${name} connection lost during transaction`),
              ),
            );
            return;
          }
          reject(cause ?? new Error("IndexedDB transaction aborted"));
        };
        const wrap = (name: string): IdbStoreLike => {
          const store = tx.objectStore(name);
          return {
            get(key, then) {
              const request = store.get(key);
              request.onsuccess = () => guarded(then)(request.result);
            },
            getAll(range, then, count) {
              const request = store.getAll(keyRange(range), count);
              request.onsuccess = () => guarded(then)(request.result);
            },
            getAllKeys(range, then, count) {
              const request = store.getAllKeys(keyRange(range), count);
              request.onsuccess = () => guarded(then)(request.result as IdbKey[]);
            },
            last(range, then) {
              const request = store.openCursor(keyRange(range), "prev");
              request.onsuccess = () => guarded(then)(request.result?.value);
            },
            put(key, value) {
              store.put(value, key).onsuccess = heard;
            },
            delete(key) {
              store.delete(key).onsuccess = heard;
            },
            deleteRange(range) {
              const bounds = keyRange(range);
              (bounds === null ? store.clear() : store.delete(bounds)).onsuccess = heard;
            },
            clear() {
              store.clear().onsuccess = heard;
            },
          };
        };
        try {
          body({
            store: wrap,
            abort: fail,
            onProgress(listener) {
              heard = listener;
            },
          });
        } catch (error) {
          fail(error);
        }
      });
    },
    close() {
      closed = true;
      database.onclose = null;
      database.onversionchange = null;
      database.close();
    },
  };
}
