import { StoreConflictError } from "../storage-errors.js";
import { validateStoreName, encodeStoreName } from "../store-name.js";
/**
 * Which backend a database gets (the ownership track calls this in the owner worker).
 *
 * ## Order (review B1-p2c findings 2 and 3)
 * 1. **Probe OPFS.** `navigator.storage.getDirectory()`, even without sync access handles.
 *    Only the refusals the private modes produce mean "no OPFS here" (`REFUSALS`: Firefox private
 *    browsing `SecurityError`, Safari private browsing `UnknownError`, `NotSupportedError`), as does
 *    a context without the API. Sync handles are required to select OPFS, not to inspect it.
 *    Anything else (quota, an I/O error, a bug) propagates: falling back
 *    would open an empty IndexedDB store over a database that exists in OPFS.
 * 2. **Refuse pre-reset data** (PROPOSAL "Refuse old data cleanly"), before anything is created:
 *    the old engine's OPFS directory `minnowdb/<name>` (its own segment encoding), or an IndexedDB
 *    database under the bare name holding the old engine's object stores. Either is a
 *    `LegacyDataError` naming what was found; the owner surfaces it, and deleting old data is an
 *    explicit call the application makes.
 * 3. **Never hide a database.** Choosing OPFS while this name's IndexedDB store exists (made when
 *    OPFS was refused) is a `StoreConflictError`, not a silent switch to an empty store.
 * 4. **Open:** OPFS `minnow-core/<encoded name>/`, else IndexedDB `minnow-core:<name>`, else memory
 *    (Safari Lockdown Mode has neither; nothing survives the owner).
 *
 * The probes create nothing: OPFS lookups use no `create`, and the IndexedDB probe aborts the
 * upgrade a missing database would need, which leaves no database behind.
 */
import type { StorageBackend } from "./contract.js";
import type { LockManagerLike } from "./fence.js";
import { openIndexedDb } from "./idb-like.js";
import {
  createIndexedDbBackend,
  DEFAULT_IDB_DELETE_BLOCKED_MS,
  deleteIndexedDbUnlocked,
  deleteRawIndexedDbUnlocked,
  INDEXEDDB_PREFIX,
  type IndexedDbBackendOptions,
} from "./indexeddb.js";
import {
  indexedDbStores,
  isLegacyIndexedDb,
  LegacyDataError,
  refuseLegacyIndexedDb,
} from "./legacy-data.js";
import { MemoryBackend } from "./memory-store.js";
import {
  createOpfsBackend,
  OPFS_NAMESPACE,
  removeOpfsDatabaseUnlocked,
  webLocks,
  type OpfsDirectoryLike,
  type OpfsRootDirectoryLike,
} from "./opfs.js";
import {
  DEFAULT_DELETE_IN_USE_TIMEOUT_MS,
  withExclusiveDeleteLock,
  type DeleteLockManagerLike,
} from "./owner-identity.js";

export { LegacyDataError } from "./legacy-data.js";
export { StoreConflictError };
export { OPFS_NAMESPACE, INDEXEDDB_PREFIX, DEFAULT_DELETE_IN_USE_TIMEOUT_MS };
/** The pre-reset engine's layout. */
export const LEGACY_OPFS_NAMESPACE = "minnowdb";
/** OPFS refusals that mean "this context has no OPFS" (observed in the private modes). */
export const REFUSALS: ReadonlySet<string> = new Set([
  "SecurityError",
  "UnknownError",
  "NotSupportedError",
]);

interface DirectoryHandleLike {
  getDirectoryHandle(name: string, options?: { create?: boolean }): Promise<DirectoryHandleLike>;
  entries?(): AsyncIterableIterator<[string, { readonly kind?: string }]>;
  keys?(): AsyncIterableIterator<string>;
}

/** Optional configuration accepted by `chooseBackend`. */
export interface ChooseBackendOptions extends Pick<
  IndexedDbBackendOptions,
  "memory" | "registerCache"
> {
  readonly indexeddb?: {
    /** IndexedDB transaction durability for barrier writes. Defaults to `"strict"`. */
    readonly durability?: "strict" | "relaxed";
  };
}

/** Summary of a discovered 1.0 or legacy 0.x Minnow database across persistent backends. */
export interface DatabaseInfo {
  readonly name: string;
  readonly backends: { readonly opfs: boolean; readonly indexeddb: boolean };
  readonly legacy: boolean;
}

/** What the chooser looks at; `globalThis` in a worker. Tests pass their own. */
export interface StoragePlatform {
  readonly navigator?: {
    readonly storage?: { getDirectory?: () => Promise<unknown> };
    readonly locks?: unknown;
  };
  readonly indexedDB?: IDBFactory;
  readonly FileSystemFileHandle?: { readonly prototype: object };
}

export interface ChosenBackend {
  readonly kind: "opfs" | "indexeddb" | "memory";
  readonly backend: StorageBackend;
  /** Why OPFS was not used (the platform's refusal, or "unsupported"), when it was not. */
  readonly opfsRefused: string | null;
}

const errorName = (error: unknown): string =>
  typeof error === "object" && error !== null && "name" in error ? String(error.name) : "";

/** The pre-reset engine's OPFS path segment for a database name (its `encodeSegment`). */
export function encodeLegacySegment(segment: string): string {
  if (segment.length === 0) return "%";
  let encoded = "";
  for (const char of segment) {
    if (/^[A-Za-z0-9._-]$/u.test(char) && !(encoded.length === 0 && char === ".")) {
      encoded += char;
      continue;
    }
    for (const byte of new TextEncoder().encode(char))
      encoded += `%${byte.toString(16).toUpperCase().padStart(2, "0")}`;
  }
  return encoded;
}

/** The inverse of `encodeLegacySegment`, or null when `segment` is not a valid legacy encoding. */
export function decodeLegacySegment(segment: string): string | null {
  if (segment === "%") return "";
  try {
    const decoded = decodeURIComponent(segment);
    return encodeLegacySegment(decoded) === segment ? decoded : null;
  } catch {
    return null;
  }
}

/** The inverse of `encodeStoreName`, or null when `segment` is not a valid 1.0 OPFS segment. */
function decodeStoreSegment(segment: string): string | null {
  try {
    const decoded = decodeURIComponent(segment);
    return encodeStoreName(decoded) === segment ? decoded : null;
  } catch {
    return null;
  }
}

async function childDirectoryNames(directory: DirectoryHandleLike): Promise<string[]> {
  const names: string[] = [];
  if (typeof directory.entries === "function") {
    for await (const [entryName, handle] of directory.entries()) {
      if (handle.kind === undefined || handle.kind === "directory") names.push(entryName);
    }
    return names;
  }
  if (typeof directory.keys === "function") {
    for await (const entryName of directory.keys()) names.push(entryName);
  }
  return names;
}

/** A directory's child, or null when it does not exist (never created). */
async function child(
  parent: DirectoryHandleLike,
  name: string,
): Promise<DirectoryHandleLike | null> {
  try {
    return await parent.getDirectoryHandle(name);
  } catch (error) {
    if (errorName(error) === "NotFoundError") return null;
    throw error;
  }
}

export async function chooseBackend(
  name: string,
  platform: StoragePlatform = globalThis,
  locks?: LockManagerLike,
  accounting: ChooseBackendOptions = {},
): Promise<ChosenBackend> {
  validateStoreName(name);
  const rawIdbDurability: unknown = accounting.indexeddb?.durability;
  if (
    rawIdbDurability !== undefined &&
    rawIdbDurability !== "strict" &&
    rawIdbDurability !== "relaxed"
  )
    throw new TypeError("IndexedDB durability must be strict or relaxed");
  const idbDurability: "strict" | "relaxed" | undefined = rawIdbDurability;
  locks ??= webLocks(platform.navigator?.locks as Parameters<typeof webLocks>[0]);
  // 1. The OPFS probe: only a recognized refusal (or no API) means "no OPFS".
  let root: DirectoryHandleLike | null = null;
  let opfsRefused: string | null = "unsupported";
  const getDirectory = platform.navigator?.storage?.getDirectory;
  const syncHandles =
    platform.FileSystemFileHandle !== undefined &&
    "createSyncAccessHandle" in platform.FileSystemFileHandle.prototype;
  if (getDirectory !== undefined)
    try {
      root = (await getDirectory.call(platform.navigator?.storage)) as DirectoryHandleLike;
      if (syncHandles) opfsRefused = null;
    } catch (error) {
      if (!REFUSALS.has(errorName(error))) throw error;
      opfsRefused = errorName(error);
    }
  const factory = platform.indexedDB;

  // 2. Pre-reset data, anywhere this context can see, before anything is created.
  if (root !== null) {
    const legacy = await child(root, LEGACY_OPFS_NAMESPACE);
    const segment = encodeLegacySegment(name);
    if (legacy !== null && (await child(legacy, segment)) !== null)
      throw new LegacyDataError("opfs", `${LEGACY_OPFS_NAMESPACE}/${segment}`);
  }
  if (factory !== undefined) await refuseLegacyIndexedDb(factory, name);

  // 3–4. OPFS, unless that would hide this database's IndexedDB store; else IndexedDB; else memory.
  if (root !== null && syncHandles) {
    if (
      factory !== undefined &&
      (await indexedDbStores(factory, `${INDEXEDDB_PREFIX}${name}`)) !== null
    )
      throw new StoreConflictError(`${INDEXEDDB_PREFIX}${name}`);
    const namespace = await root.getDirectoryHandle(OPFS_NAMESPACE, { create: true });
    const directory = await namespace.getDirectoryHandle(encodeStoreName(name), {
      create: true,
    });
    return {
      kind: "opfs",
      backend: createOpfsBackend({
        directory: directory as unknown as OpfsDirectoryLike,
        name,
        locks,
      }),
      opfsRefused: null,
    };
  }
  if (factory !== undefined)
    return {
      kind: "indexeddb",
      backend: createIndexedDbBackend({
        ...(accounting.memory === undefined ? {} : { memory: accounting.memory }),
        ...(accounting.registerCache === undefined
          ? {}
          : { registerCache: accounting.registerCache }),
        ...(idbDurability === undefined ? {} : { durability: idbDurability }),
        database: () => openIndexedDb(factory, `${INDEXEDDB_PREFIX}${name}`),
        name,
        locks,
      }),
      opfsRefused,
    };
  return {
    kind: "memory",
    backend: new MemoryBackend({ locks, name: `minnow:${name}` }),
    opfsRefused,
  };
}

/** Default per-database IndexedDB probe timeout during `listDatabases()` (ms). */
export const DEFAULT_IDB_PROBE_TIMEOUT_MS = 1_000;

/** Maximum character length enforced for legacy 0.x database names (0.4.0+). */
const MAX_LEGACY_DATABASE_NAME_CHARACTERS = 256;

function isWellFormedUnicode(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    const code = value.charCodeAt(i);
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = i + 1 < value.length ? value.charCodeAt(i + 1) : 0;
      if (next < 0xdc00 || next > 0xdfff) return false;
      i++;
    } else if (code >= 0xdc00 && code <= 0xdfff) {
      return false;
    }
  }
  return true;
}

function isValidLegacyStoreName(name: string): boolean {
  return name.length <= MAX_LEGACY_DATABASE_NAME_CHARACTERS && isWellFormedUnicode(name);
}

function validateLegacyStoreName(name: string): void {
  if (typeof name !== "string") throw new TypeError("Legacy database name must be a string");
  if (name.length > MAX_LEGACY_DATABASE_NAME_CHARACTERS)
    throw new RangeError(
      `Legacy database name exceeds ${String(MAX_LEGACY_DATABASE_NAME_CHARACTERS)} characters`,
    );
  if (!isWellFormedUnicode(name))
    throw new TypeError("Legacy database name must be well-formed Unicode");
}

export interface ListDatabasesOptions {
  /** Maximum time (ms) to wait when probing each unprefixed IndexedDB database for a 0.x layout. */
  readonly probeTimeoutMs?: number;
}

/**
 * Enumerates 1.0 and legacy 0.x Minnow databases visible on `platform` across OPFS and IndexedDB.
 *
 * - 1.0 OPFS databases live under `minnow-core/<encoded>` and are decoded to their logical name.
 * - 1.0 IndexedDB databases are prefixed with `minnow-core:`.
 * - Legacy 0.x OPFS databases live under `minnowdb/<legacy-encoded>`.
 * - Legacy 0.x IndexedDB databases are unprefixed databases whose object stores match the shipped
 *   0.x layout (`catalog`, `manifests`, `blocks`); unrelated application IndexedDB databases are
 *   never included.
 *
 * Gracefully skips OPFS when refused or unsupported, skips IndexedDB enumeration when
 * `indexedDB.databases()` is unavailable, and skips any unprefixed IndexedDB database whose layout
 * probe exceeds `options.probeTimeoutMs` (default `DEFAULT_IDB_PROBE_TIMEOUT_MS`). Results merge
 * OPFS + IndexedDB flags per `(name, legacy)` entry and are sorted deterministically by `name`
 * then `legacy` (`false` before `true`).
 */
export async function listDatabases(
  platform: StoragePlatform = globalThis,
  options: ListDatabasesOptions = {},
): Promise<readonly DatabaseInfo[]> {
  const probeTimeoutMs = options.probeTimeoutMs ?? DEFAULT_IDB_PROBE_TIMEOUT_MS;
  if (!Number.isSafeInteger(probeTimeoutMs) || probeTimeoutMs < 0)
    throw new RangeError("probeTimeoutMs must be a non-negative safe integer");
  const entries = new Map<
    string,
    { readonly name: string; opfs: boolean; indexeddb: boolean; readonly legacy: boolean }
  >();
  const record = (name: string, legacy: boolean, backend: "opfs" | "indexeddb") => {
    const key = `${legacy ? "1" : "0"}:${name}`;
    let entry = entries.get(key);
    if (entry === undefined) {
      entry = { name, opfs: false, indexeddb: false, legacy };
      entries.set(key, entry);
    }
    entry[backend] = true;
  };

  let root: DirectoryHandleLike | null = null;
  const getDirectory = platform.navigator?.storage?.getDirectory;
  if (getDirectory !== undefined) {
    try {
      root = (await getDirectory.call(platform.navigator?.storage)) as DirectoryHandleLike;
    } catch (error) {
      if (!REFUSALS.has(errorName(error))) throw error;
    }
  }
  if (root !== null) {
    const nativeDir = await child(root, OPFS_NAMESPACE);
    if (nativeDir !== null) {
      for (const segment of await childDirectoryNames(nativeDir)) {
        const decoded = decodeStoreSegment(segment);
        if (decoded !== null) record(decoded, false, "opfs");
      }
    }
    const legacyDir = await child(root, LEGACY_OPFS_NAMESPACE);
    if (legacyDir !== null) {
      for (const segment of await childDirectoryNames(legacyDir)) {
        const decoded = decodeLegacySegment(segment);
        if (decoded !== null && isValidLegacyStoreName(decoded)) record(decoded, true, "opfs");
      }
    }
  }

  const factory = platform.indexedDB;
  if (factory !== undefined && typeof factory.databases === "function") {
    let databases: IDBDatabaseInfo[] | null = null;
    try {
      databases = await factory.databases();
    } catch (error) {
      if (!REFUSALS.has(errorName(error))) throw error;
    }
    if (databases !== null) {
      for (const info of databases) {
        const dbName = info.name;
        if (typeof dbName !== "string" || dbName.length === 0) continue;
        if (dbName.startsWith(INDEXEDDB_PREFIX)) {
          const logical = dbName.slice(INDEXEDDB_PREFIX.length);
          try {
            validateStoreName(logical);
            record(logical, false, "indexeddb");
          } catch {
            // Skip invalid/corrupt minnow-core: names that 1.0 cannot open or delete.
          }
          continue;
        }
        if (!isValidLegacyStoreName(dbName)) continue;
        try {
          const stores = await indexedDbStores(factory, dbName, probeTimeoutMs);
          if (stores !== null && isLegacyIndexedDb(stores)) record(dbName, true, "indexeddb");
        } catch {
          // Do not let an unreadable, blocked, or stalled unrelated IndexedDB database break listing.
        }
      }
    }
  }

  return [...entries.values()]
    .sort((a, b) => {
      if (a.name < b.name) return -1;
      if (a.name > b.name) return 1;
      return Number(a.legacy) - Number(b.legacy);
    })
    .map(({ name, opfs, indexeddb, legacy }) => ({
      name,
      backends: { opfs, indexeddb },
      legacy,
    }));
}

export interface DeleteDatabaseOptions {
  /** Optional abort signal checked before platform access and during deletion. */
  readonly signal?: AbortSignal;
  /** How long to wait for a closing owner lock before refusing deletion. */
  readonly inUseTimeoutMs?: number;
  /** How long to wait if IndexedDB deletion reports `onblocked`. */
  readonly blockedTimeoutMs?: number;
}

/**
 * Deletes a 1.0 database from all available persistent backends on `platform` (OPFS
 * `minnow-core/<encoded>` and/or IndexedDB `minnow-core:<name>`). Validates the name first,
 * coordinates via Web Locks to refuse while an owner is open, succeeds idempotently when absent
 * or in memory-only contexts, and never touches the 0.x `minnowdb/` namespace or unprefixed 0.x
 * IndexedDB databases.
 */
export async function deleteDatabase(
  name: string,
  platform: StoragePlatform = globalThis,
  options: DeleteDatabaseOptions = {},
): Promise<void> {
  const encoded = encodeStoreName(name);
  const { signal, blockedTimeoutMs = DEFAULT_IDB_DELETE_BLOCKED_MS } = options;
  if (!Number.isSafeInteger(blockedTimeoutMs) || blockedTimeoutMs < 0)
    throw new RangeError("blockedTimeoutMs must be a non-negative safe integer");
  signal?.throwIfAborted();
  const locks = platform.navigator?.locks as DeleteLockManagerLike | undefined;
  await withExclusiveDeleteLock(
    name,
    {
      ...(locks === undefined ? {} : { locks }),
      ...(options.inUseTimeoutMs === undefined ? {} : { inUseTimeoutMs: options.inUseTimeoutMs }),
      ...(signal === undefined ? {} : { signal }),
    },
    async () => {
      let root: OpfsRootDirectoryLike | null = null;
      const getDirectory = platform.navigator?.storage?.getDirectory;
      if (getDirectory !== undefined) {
        try {
          root = (await getDirectory.call(platform.navigator?.storage)) as OpfsRootDirectoryLike;
        } catch (error) {
          if (!REFUSALS.has(errorName(error))) throw error;
        }
      }
      if (root !== null) {
        await removeOpfsDatabaseUnlocked(encoded, root, signal);
      }
      if (platform.indexedDB !== undefined) {
        await deleteIndexedDbUnlocked(name, platform.indexedDB, blockedTimeoutMs, signal);
      }
    },
  );
}

/**
 * Deletes ONLY legacy 0.x data for `name`: OPFS `minnowdb/<encodeLegacySegment(name)>` and/or
 * an unprefixed IndexedDB database `name` confirmed to hold the legacy 0.x Minnow layout
 * (`catalog`, `manifests`, `blocks`). Never touches 1.0 stores (`minnow-core/` or
 * `minnow-core:<name>`) and never deletes an unrelated application IndexedDB database of the same
 * name. Returns `true` if any legacy store was deleted, `false` if none existed.
 */
export async function deleteLegacyDatabase(
  name: string,
  platform: StoragePlatform = globalThis,
  options: DeleteDatabaseOptions = {},
): Promise<boolean> {
  validateLegacyStoreName(name);
  const { signal, blockedTimeoutMs = DEFAULT_IDB_DELETE_BLOCKED_MS } = options;
  if (!Number.isSafeInteger(blockedTimeoutMs) || blockedTimeoutMs < 0)
    throw new RangeError("blockedTimeoutMs must be a non-negative safe integer");
  signal?.throwIfAborted();

  let deleted = false;
  let root: OpfsRootDirectoryLike | null = null;
  const getDirectory = platform.navigator?.storage?.getDirectory;
  if (getDirectory !== undefined) {
    try {
      root = (await getDirectory.call(platform.navigator?.storage)) as OpfsRootDirectoryLike;
    } catch (error) {
      if (!REFUSALS.has(errorName(error))) throw error;
    }
  }
  if (root !== null) {
    signal?.throwIfAborted();
    let legacyNamespace: {
      removeEntry(entryName: string, opts?: { recursive?: boolean }): Promise<void>;
    } | null = null;
    try {
      legacyNamespace = await root.getDirectoryHandle(LEGACY_OPFS_NAMESPACE, { create: false });
    } catch (error) {
      if (errorName(error) !== "NotFoundError") throw error;
    }
    if (legacyNamespace !== null) {
      signal?.throwIfAborted();
      const segment = encodeLegacySegment(name);
      try {
        await legacyNamespace.removeEntry(segment, { recursive: true });
        deleted = true;
      } catch (error) {
        if (errorName(error) !== "NotFoundError") throw error;
      }
    }
  }

  if (platform.indexedDB !== undefined) {
    signal?.throwIfAborted();
    // Keep the plain open() layout probe bounded without letting a tiny fail-fast blockedTimeoutMs
    // time out a normal unblocked IndexedDB open().
    const probeTimeoutMs = Math.max(blockedTimeoutMs, DEFAULT_IDB_PROBE_TIMEOUT_MS);
    const stores = await indexedDbStores(platform.indexedDB, name, probeTimeoutMs);
    if (stores !== null && isLegacyIndexedDb(stores)) {
      await deleteRawIndexedDbUnlocked(name, platform.indexedDB, blockedTimeoutMs, signal);
      deleted = true;
    }
  }

  return deleted;
}
