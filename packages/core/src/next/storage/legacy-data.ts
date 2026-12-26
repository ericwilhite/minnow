import { LegacyDataError } from "../storage-errors.js";
import { StoreCorruptionError } from "./contract.js";
import { answered } from "../silence.js";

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
  const probe = new Promise<string[] | null>((resolve, reject) => {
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
  return timeoutMs === undefined ? answered(probe, "none") : probe;
}

export async function refuseLegacyIndexedDb(factory: IDBFactory, name: string): Promise<void> {
  const stores = await indexedDbStores(factory, name);
  if (stores !== null && isLegacyIndexedDb(stores)) throw new LegacyDataError("indexeddb", name);
}

/** Files and directories only Minnow 0.x OPFS layouts (O5–O13) ever created. */
const LEGACY_OPFS_ENTRIES: readonly string[] = [
  "format.json",
  "wal",
  "wal-acknowledgements",
  "checkpoint-a",
  "checkpoint-b",
  "extents",
  "temp",
  "snapshots-v1",
];

/**
 * Walks an OPFS database directory without creating or changing anything. Throws
 * `LegacyDataError` for any 0.x entry, wherever it appears in the walk. Otherwise returns the
 * `StoreCorruptionError` an entry outside `nativeFiles` (or a native name that is a directory)
 * earns, or `null`, and does NOT throw it: the caller first runs the format-version preflight,
 * because a newer Minnow may add files, and its store must be refused as a newer format
 * (`DurableFormatError`), never as damage. Native directory handles enumerate entries; internal
 * storage-kit adapters need not, and then nothing is found.
 */
export async function scanOpfsEntries(
  directory: {
    keys?(): AsyncIterableIterator<string>;
    getFileHandle(name: string, options?: { create?: boolean }): Promise<unknown>;
  },
  location: string,
  nativeFiles: readonly string[],
): Promise<StoreCorruptionError | null> {
  if (directory.keys === undefined) return null;
  // Bounded: only the native names seen (at most `nativeFiles.length`) and the first unknown
  // entry are kept, however many entries the directory holds. The walk still visits every entry,
  // because a 0.x marker anywhere outranks the unknown entry.
  const native = new Set<string>();
  let unknown: string | undefined;
  for await (const name of directory.keys()) {
    if (LEGACY_OPFS_ENTRIES.includes(name) || name.startsWith("upgrade-"))
      throw new LegacyDataError("opfs", location);
    if (nativeFiles.includes(name)) native.add(name);
    else unknown ??= name;
  }
  // A partial old tree can lose every marker. Only native files are admitted; unknown
  // contents are not evidence of a fresh database. Do not label arbitrary junk as 0.x.
  if (unknown !== undefined)
    return new StoreCorruptionError(
      `Unrecognized OPFS entry "${unknown}" at "${location}"; use a new database name or explicitly remove the old data`,
    );
  // The name alone is insufficient: a directory called "data" would otherwise fail only after
  // earlier native files had already been created. These lookups never create a file and run
  // together (each is a platform round trip); the first failure in `nativeFiles` order wins.
  const names = nativeFiles.filter((name) => native.has(name));
  const kinds = await Promise.allSettled(
    names.map((name) => directory.getFileHandle(name, { create: false })),
  );
  for (const [index, kind] of kinds.entries()) {
    if (kind.status === "fulfilled") continue;
    const error: unknown = kind.reason;
    if (
      typeof error === "object" &&
      error !== null &&
      "name" in error &&
      error.name === "TypeMismatchError"
    )
      return new StoreCorruptionError(
        `OPFS entry "${names[index] ?? ""}" at "${location}" is a directory, not a native file`,
      );
    throw error;
  }
  return null;
}
