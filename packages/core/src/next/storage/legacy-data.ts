import { LegacyDataError } from "../storage-errors.js";
import { StoreCorruptionError } from "./contract.js";

/** Defined once in next/storage-errors.ts: storage, owner and client share the same class. */
export { LegacyDataError };

/** Common to every shipped IndexedDB schema I1–I8; inspect shape, not an unrelated app's version. */
export function isLegacyIndexedDb(stores: readonly string[]): boolean {
  return ["catalog", "manifests", "blocks"].every((store) => stores.includes(store));
}

/** Missing databases are aborted during creation, so this probe leaves no database behind. */
export function indexedDbStores(
  factory: IDBFactory,
  name: string,
  timeoutMs?: number,
): Promise<string[] | null> {
  return new Promise((resolve, reject) => {
    let missing = false;
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const finish = (action: () => void) => {
      if (settled) return;
      settled = true;
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      action();
    };
    if (timeoutMs !== undefined) {
      timer = setTimeout(() => {
        finish(() => {
          reject(new Error(`IndexedDB ${name} probe timed out after ${String(timeoutMs)}ms`));
        });
      }, timeoutMs);
    }
    const request = factory.open(name);
    request.onupgradeneeded = () => {
      missing = true;
      request.transaction?.abort();
    };
    request.onsuccess = () => {
      const database = request.result;
      const stores = Array.from(database.objectStoreNames as ArrayLike<string>);
      database.close(); // Also close a late success after onblocked or timeout rejected.
      finish(() => {
        resolve(stores);
      });
    };
    request.onerror = (event) => {
      if (missing) {
        event.preventDefault();
        finish(() => {
          resolve(null);
        });
      } else {
        finish(() => {
          reject(request.error ?? new Error(`Cannot inspect IndexedDB ${name}`));
        });
      }
    };
    request.onblocked = () => {
      finish(() => {
        reject(new Error(`IndexedDB ${name} is blocked by another connection`));
      });
    };
  });
}

export async function refuseLegacyIndexedDb(factory: IDBFactory, name: string): Promise<void> {
  const stores = await indexedDbStores(factory, name);
  if (stores !== null && isLegacyIndexedDb(stores)) throw new LegacyDataError("indexeddb", name);
}

/** Native directory handles enumerate entries; internal storage-kit adapters need not do so. */
export async function refuseLegacyOpfs(
  directory: {
    keys?(): AsyncIterableIterator<string>;
    getFileHandle(name: string, options?: { create?: boolean }): Promise<unknown>;
  },
  location: string,
  nativeFiles: readonly string[],
): Promise<void> {
  if (directory.keys === undefined) return;
  // The browser's own listing also gives each entry's kind, which spares a lookup per file.
  // `instanceof` alone also accepts a proxy or a handle whose keys() was replaced: those, and
  // adapters that list only names, keep their own keys().
  const entries: AsyncIterable<readonly [string, { readonly kind: string }] | string> =
    typeof FileSystemDirectoryHandle === "function" &&
    directory instanceof FileSystemDirectoryHandle &&
    directory.keys === FileSystemDirectoryHandle.prototype.keys &&
    typeof FileSystemDirectoryHandle.prototype.entries === "function"
      ? FileSystemDirectoryHandle.prototype.entries.call(directory)
      : directory.keys();
  for await (const entry of entries) {
    const name = typeof entry === "string" ? entry : entry[0];
    if (
      [
        "format.json",
        "wal",
        "wal-acknowledgements",
        "checkpoint-a",
        "checkpoint-b",
        "extents",
        "temp",
        "snapshots-v1",
      ].includes(name) ||
      name.startsWith("upgrade-")
    )
      throw new LegacyDataError("opfs", location);
    // A partial old tree can lose every marker. Only native files are admitted; unknown
    // contents are not evidence of a fresh database. Do not label arbitrary junk as 0.x.
    if (!nativeFiles.includes(name))
      throw new StoreCorruptionError(
        `Unrecognized OPFS entry "${name}" at "${location}"; use a new database name or explicitly remove the old data`,
      );
    // The name alone is insufficient: a directory called "data" would otherwise fail only
    // after earlier native files had already been created. The lookup never creates a file.
    if (typeof entry !== "string" && entry[1].kind === "file") continue;
    try {
      await directory.getFileHandle(name, { create: false });
    } catch (error) {
      if (
        typeof error === "object" &&
        error !== null &&
        "name" in error &&
        error.name === "TypeMismatchError"
      )
        throw new StoreCorruptionError(
          `OPFS entry "${name}" at "${location}" is a directory, not a native file`,
        );
      throw error;
    }
  }
}
