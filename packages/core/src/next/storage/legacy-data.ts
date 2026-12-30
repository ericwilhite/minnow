import { LegacyDataError } from "../storage-errors.js";
import { StoreCorruptionError } from "./contract.js";
import { answered } from "../silence.js";

/** Defined once in next/storage-errors.ts: storage, owner and client share the same class. */
export { LegacyDataError };

/** Common to every shipped IndexedDB schema I1–I8; inspect shape, not an unrelated app's version. */
export function isLegacyIndexedDb(stores: readonly string[]): boolean {
  return ["catalog", "manifests", "blocks"].every((store) => stores.includes(store));
}

/** The object stores of a database, or null when there is none (`indexedDbShape`). */
export async function indexedDbStores(
  factory: IDBFactory,
  name: string,
  timeoutMs?: number,
): Promise<readonly string[] | null> {
  return (await indexedDbShape(factory, name, timeoutMs))?.stores ?? null;
}

interface IndexedDbShape {
  readonly version: number;
  readonly stores: readonly string[];
}

/** Somebody else's version change of the database runs or waits: nobody can open it until it ends. */
export class IndexedDbBusyError extends Error {
  override readonly name = "IndexedDbBusyError";
}

export function indexedDbShape(
  factory: IDBFactory,
  name: string,
  timeoutMs?: number,
): Promise<IndexedDbShape | null> {
  const shape = ({ version, objectStoreNames }: IDBDatabase): IndexedDbShape => ({
    version,
    stores: Array.from(objectStoreNames as ArrayLike<string>),
  });
  return probeIndexedDb(factory, name, shape, timeoutMs);
}

/**
 * What `read` says of an IndexedDB database, or null when there is none. Missing databases are
 * aborted during creation, so this probe leaves no database behind.
 */
export function probeIndexedDb<T>(
  factory: IDBFactory,
  name: string,
  read: (database: IDBDatabase) => T | Promise<T>,
  timeoutMs?: number,
): Promise<T | null> {
  const probe = new Promise<T | null>((resolve, reject) => {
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
          reject(
            new IndexedDbBusyError(
              `IndexedDB ${name} probe timed out after ${String(timeoutMs)}ms`,
            ),
          );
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
      const answer = (async () => read(database))();
      finish(() => {
        resolve(answer);
      });
      // Also a late success, after onblocked or the timeout rejected.
      const close = () => {
        database.close();
      };
      answer.then(close, close);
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
        reject(new IndexedDbBusyError(`IndexedDB ${name} is blocked by another connection`));
      });
    };
  });
  return timeoutMs === undefined ? answered(probe, "none") : probe;
}

/** Whether an IndexedDB database is the marker of `deleteLegacyDatabase` (`LEGACY_MARKER_VERSION`). */
export async function isLegacyIndexedDbMarker(factory: IDBFactory, name: string): Promise<boolean> {
  try {
    const shape = await indexedDbShape(factory, name, 1_000);
    return shape?.version === LEGACY_MARKER_VERSION && shape.stores.length === 0;
  } catch (error) {
    // Tabs of 0.x are asked to let go of it: it is a 0.x store still.
    if (error instanceof IndexedDbBusyError) return false;
    throw error;
  }
}

export async function refuseLegacyIndexedDb(factory: IDBFactory, name: string): Promise<void> {
  const stores = await indexedDbStores(factory, name);
  if (stores !== null && isLegacyIndexedDb(stores)) throw new LegacyDataError("indexeddb", name);
}

/**
 * The version of the empty store that `deleteLegacyDatabase` with `openTabs: "ask"` leaves in the
 * place of a 0.x store: the IndexedDB schema version, and the `formatVersion` in the OPFS
 * directory's `format.json`. Every 0.x reads it as the store of a newer build and refuses it.
 */
export const LEGACY_MARKER_VERSION = 1_000_000;
export const LEGACY_MARKER_FILE = "format.json";

/** Whether a 0.x OPFS directory was given up for good: what else is in it is no database. */
export async function isLegacyOpfsMarker(directory: {
  getFileHandle?(name: string): Promise<{ getFile?(): Promise<{ text?(): Promise<string> }> }>;
}): Promise<boolean> {
  try {
    const file = await (await directory.getFileHandle?.(LEGACY_MARKER_FILE))?.getFile?.();
    const marker = JSON.parse((await file?.text?.()) ?? "null") as {
      formatVersion?: unknown;
    } | null;
    return marker?.formatVersion === LEGACY_MARKER_VERSION;
  } catch {
    // Missing, held or torn: 0.x data, whatever it is.
    return false;
  }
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
  const needKindCheck = new Set<string>();
  const nonFileNative = new Set<string>();
  let unknown: string | undefined;
  for await (const entry of entries) {
    const name = typeof entry === "string" ? entry : entry[0];
    if (LEGACY_OPFS_ENTRIES.includes(name) || name.startsWith("upgrade-"))
      throw new LegacyDataError("opfs", location);
    if (nativeFiles.includes(name)) {
      if (typeof entry === "string") needKindCheck.add(name);
      else if (entry[1].kind !== "file") nonFileNative.add(name);
    } else unknown ??= name;
  }
  // A partial old tree can lose every marker. Only native files are admitted; unknown
  // contents are not evidence of a fresh database. Do not label arbitrary junk as 0.x.
  if (unknown !== undefined)
    return new StoreCorruptionError(
      `Unrecognized OPFS entry "${unknown}" at "${location}"; use a new database name or explicitly remove the old data`,
    );
  if (nonFileNative.size > 0) {
    for (const name of nativeFiles)
      if (nonFileNative.has(name))
        return new StoreCorruptionError(
          `OPFS entry "${name}" at "${location}" is a directory, not a native file`,
        );
  }
  // The name alone is insufficient: a directory called "data" would otherwise fail only after
  // earlier native files had already been created. These lookups never create a file and run
  // together (each is a platform round trip); the first failure in `nativeFiles` order wins.
  const names = nativeFiles.filter((name) => needKindCheck.has(name));
  if (names.length === 0) return null;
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
