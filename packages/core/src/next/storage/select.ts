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
 *    WebKit also raises `UnknownError` for a transient backend failure, where falling back would
 *    create an IndexedDB store that hides the OPFS one (and is a `StoreConflictError` once OPFS
 *    answers again), so `UnknownError` is retried (`OPFS_PROBE_RETRY_DELAYS_MS`) and only one
 *    that persists is taken as the private mode's refusal.
 *    Anything else (quota, an I/O error, a bug) propagates: falling back
 *    would open an empty IndexedDB store over a database that exists in OPFS.
 * 2. **Refuse pre-reset data** (PROPOSAL "Refuse old data cleanly"), before anything is created:
 *    the old engine's OPFS directory `minnowdb/<name>` (its own segment encoding), or an IndexedDB
 *    database under the bare name holding the old engine's object stores. Either is a
 *    `LegacyDataError` naming what was found; the owner surfaces it, and deleting old data is an
 *    explicit call the application makes.
 * 3. **Never hide a database.** Choosing OPFS while this name's IndexedDB store exists (made when
 *    OPFS was refused) is a `StoreConflictError`, and falling back to IndexedDB or memory while
 *    this name's OPFS store is visible (for example, main thread or SharedWorker without sync
 *    handles) is also a `StoreConflictError` — never a silent switch to an empty store.
 * 4. **Open:** OPFS `minnow-core/<encoded name>/`, else IndexedDB `minnow-core:<name>`, else memory
 *    (Safari Lockdown Mode, sandboxed iframes, or Firefox cookies-disabled mode where neither
 *    persistent store is available; nothing survives the owner).
 *
 * The probes create nothing: OPFS lookups use no `create`, and the IndexedDB probe aborts the
 * upgrade a missing database would need, which leaves no database behind.
 */
import type { StorageBackend } from "./contract.js";
import type { LockManagerLike } from "./fence.js";
import { idbLayout, openIndexedDb } from "./idb-like.js";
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
  type WebLocksLike,
} from "./opfs.js";
import { SimLocks } from "./sim-disk.js";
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
/**
 * Delays (ms) before each repeat of a `getDirectory()` that failed with `UnknownError`. Safari
 * private browsing refuses every call at once; a transient WebKit failure clears within these.
 */
export const OPFS_PROBE_RETRY_DELAYS_MS: readonly number[] = [10, 40, 100];

/** IndexedDB refusals that mean "this context has no IndexedDB" (private/sandboxed/disabled).
 * `UnknownError` is deliberately excluded: Chromium surfaces transient backing-store I/O errors
 * as `UnknownError`, and treating it as "no IndexedDB" would shadow an existing database. */
const IDB_REFUSALS: ReadonlySet<string> = new Set([
  "SecurityError",
  "InvalidStateError",
  "NotSupportedError",
]);

interface DirectoryFileHandleLike {
  getFile?(): Promise<{ readonly size: number }>;
}

interface DirectoryHandleLike {
  getDirectoryHandle(name: string, options?: { create?: boolean }): Promise<DirectoryHandleLike>;
  getFileHandle?(name: string, options?: { create?: boolean }): Promise<DirectoryFileHandleLike>;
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

function readIndexedDbFactory(platform: StoragePlatform): IDBFactory | undefined {
  try {
    return platform.indexedDB ?? undefined;
  } catch (error) {
    if (IDB_REFUSALS.has(errorName(error))) return undefined;
    throw error;
  }
}

function readNavigatorLocks(platform: StoragePlatform): WebLocksLike | undefined {
  try {
    const raw = platform.navigator?.locks;
    return raw !== null &&
      typeof raw === "object" &&
      typeof (raw as { request?: unknown }).request === "function"
      ? (raw as WebLocksLike)
      : undefined;
  } catch (error) {
    if (REFUSALS.has(errorName(error))) return undefined;
    throw error;
  }
}

async function probeOpfsRoot(
  platform: StoragePlatform,
): Promise<{ readonly root: DirectoryHandleLike | null; readonly refused: string | null }> {
  let storage: { getDirectory?: () => Promise<unknown> } | undefined;
  try {
    storage = platform.navigator?.storage;
  } catch (error) {
    if (REFUSALS.has(errorName(error))) return { root: null, refused: errorName(error) };
    throw error;
  }
  const getDirectory = storage?.getDirectory;
  if (getDirectory === undefined) return { root: null, refused: "unsupported" };
  for (let attempt = 0; ; attempt++) {
    try {
      const root = (await getDirectory.call(storage)) as DirectoryHandleLike;
      return { root, refused: null };
    } catch (error) {
      const name = errorName(error);
      if (!REFUSALS.has(name)) throw error;
      const wait = name === "UnknownError" ? OPFS_PROBE_RETRY_DELAYS_MS[attempt] : undefined;
      if (wait === undefined) return { root: null, refused: name };
      await new Promise<void>((resolve) => {
        setTimeout(resolve, wait);
      });
    }
  }
}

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

/** Whether an existing OPFS database directory holds any non-empty store files (matching `opfs.ts:existingUnused`). */
async function opfsStoreHasData(directory: DirectoryHandleLike): Promise<boolean> {
  if (typeof directory.getFileHandle !== "function") return true;
  for (const fileName of ["log", "data", "root-0", "root-1"]) {
    let handle: DirectoryFileHandleLike;
    try {
      handle = await directory.getFileHandle(fileName, { create: false });
    } catch (error) {
      if (errorName(error) === "NotFoundError") continue;
      throw error;
    }
    if (typeof handle.getFile !== "function") return true;
    if ((await handle.getFile()).size > 0) return true;
  }
  return false;
}

function requirePersistentLocks(
  locks: LockManagerLike | undefined,
  kind: "opfs" | "indexeddb",
): LockManagerLike {
  if (locks !== undefined) return locks;
  throw new Error(
    `Persistent ${kind} storage requires Web Locks (navigator.locks in a secure context); pass a custom locks manager or use MemoryBackend`,
  );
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
  const platformLocks = readNavigatorLocks(platform);
  const resolvedLocks =
    locks ?? (platformLocks !== undefined ? webLocks(platformLocks) : undefined);
  // 1. The OPFS probe: only a recognized refusal (or no API) means "no OPFS".
  const syncHandles =
    platform.FileSystemFileHandle !== undefined &&
    "createSyncAccessHandle" in platform.FileSystemFileHandle.prototype;
  const probed = await probeOpfsRoot(platform);
  const root = probed.root;
  const opfsRefused = root !== null ? (syncHandles ? null : "unsupported") : probed.refused;
  let factory = readIndexedDbFactory(platform);

  // 2. Pre-reset data, anywhere this context can see, before anything is created.
  if (root !== null) {
    const legacy = await child(root, LEGACY_OPFS_NAMESPACE);
    const segment = encodeLegacySegment(name);
    if (legacy !== null && (await child(legacy, segment)) !== null)
      throw new LegacyDataError("opfs", `${LEGACY_OPFS_NAMESPACE}/${segment}`);
  }
  if (factory !== undefined) {
    try {
      await refuseLegacyIndexedDb(factory, name);
    } catch (error) {
      if (IDB_REFUSALS.has(errorName(error))) factory = undefined;
      else throw error;
    }
  }

  // 3–4. OPFS, unless that would hide this database's IndexedDB store; else IndexedDB or memory,
  // unless that would hide this database's visible OPFS store.
  if (root !== null && syncHandles) {
    const persistentLocks = requirePersistentLocks(resolvedLocks, "opfs");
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
        locks: persistentLocks,
      }),
      opfsRefused: null,
    };
  }
  if (root !== null) {
    const namespace = await child(root, OPFS_NAMESPACE);
    const segment = encodeStoreName(name);
    const existingOpfs = namespace === null ? null : await child(namespace, segment);
    if (existingOpfs !== null && (await opfsStoreHasData(existingOpfs)))
      throw new StoreConflictError(`${OPFS_NAMESPACE}/${segment}`);
  }
  if (factory !== undefined) {
    const persistentLocks = requirePersistentLocks(resolvedLocks, "indexeddb");
    const idbFactory = factory;
    return {
      kind: "indexeddb",
      backend: createIndexedDbBackend({
        ...(accounting.memory === undefined ? {} : { memory: accounting.memory }),
        ...(accounting.registerCache === undefined
          ? {}
          : { registerCache: accounting.registerCache }),
        ...(idbDurability === undefined ? {} : { durability: idbDurability }),
        database: () => openIndexedDb(idbFactory, `${INDEXEDDB_PREFIX}${name}`),
        name,
        locks: persistentLocks,
      }),
      opfsRefused,
    };
  }
  return {
    kind: "memory",
    backend: new MemoryBackend({
      locks: resolvedLocks ?? new SimLocks(),
      name: `minnow:${name}`,
    }),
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
 * - 1.0 IndexedDB databases are prefixed with `minnow-core:` AND hold the 1.0 object stores. A
 *   `minnow-core:`-prefixed database holding the 0.x layout is a 0.x database whose own name
 *   starts with `minnow-core:` and is listed as legacy under that full name; any other layout is
 *   not listed.
 * - Legacy 0.x OPFS databases live under `minnowdb/<legacy-encoded>`.
 * - Legacy 0.x IndexedDB databases are unprefixed databases whose object stores match the shipped
 *   0.x layout (`catalog`, `manifests`, `blocks`); unrelated application IndexedDB databases are
 *   never included.
 *
 * Gracefully skips OPFS when refused or unsupported, skips IndexedDB enumeration when
 * `indexedDB.databases()` is unavailable, and skips any IndexedDB database whose read-only layout
 * probe fails or exceeds `options.probeTimeoutMs` (default `DEFAULT_IDB_PROBE_TIMEOUT_MS`). Results merge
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

  const { root } = await probeOpfsRoot(platform);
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

  const factory = readIndexedDbFactory(platform);
  if (factory !== undefined && typeof factory.databases === "function") {
    let databases: IDBDatabaseInfo[] | null = null;
    try {
      databases = await factory.databases();
    } catch (error) {
      if (!IDB_REFUSALS.has(errorName(error))) throw error;
    }
    if (databases !== null) {
      for (const info of databases) {
        const dbName = info.name;
        if (typeof dbName !== "string" || dbName.length === 0) continue;
        // The prefix alone does not prove 1.0 ownership: 0.x accepted any name, including
        // `minnow-core:orders`, and other applications may use one too. Every database's object
        // stores are inspected (read-only) and classified by layout, never by name.
        const prefixed = dbName.startsWith(INDEXEDDB_PREFIX);
        const logical = prefixed ? dbName.slice(INDEXEDDB_PREFIX.length) : null;
        let native = false;
        if (logical !== null)
          try {
            validateStoreName(logical);
            native = true;
          } catch {
            // Not a name 1.0 can open or delete: never a 1.0 database (maybe a 0.x one).
          }
        if (!native && !isValidLegacyStoreName(dbName)) continue;
        let stores: string[] | null;
        try {
          stores = await indexedDbStores(factory, dbName, probeTimeoutMs);
        } catch {
          // Do not let an unreadable, blocked, or stalled IndexedDB database break listing.
          continue;
        }
        if (stores === null) continue;
        const layout = idbLayout(stores);
        if (layout === "legacy" && isValidLegacyStoreName(dbName))
          record(dbName, true, "indexeddb");
        else if (layout === "native" && native && logical !== null)
          record(logical, false, "indexeddb");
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
 * IndexedDB databases. `minnow-core:<name>` is handled first and deleted only when it holds the
 * 1.0 layout: a 0.x database that happens to be named `minnow-core:<name>` is refused with
 * `LegacyDataError`, another layout with `StoreCorruptionError`, before anything is deleted from
 * either backend (the OPFS store of the same name included). OPFS is removed only after that
 * step, so no refusal can follow a removal.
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
  const locks = readNavigatorLocks(platform) as DeleteLockManagerLike | undefined;
  await withExclusiveDeleteLock(
    name,
    {
      ...(locks === undefined ? {} : { locks }),
      ...(options.inUseTimeoutMs === undefined ? {} : { inUseTimeoutMs: options.inUseTimeoutMs }),
      ...(signal === undefined ? {} : { signal }),
    },
    async () => {
      // IndexedDB goes first, and in one step: its layout is inspected and, only when it is the
      // 1.0 layout, deleted. That is the only refusal either backend can raise (OPFS removal has
      // no layout check), so a `minnow-core:<name>` database that is not 1.0 (0.x or another
      // application's) refuses here while the OPFS store of the same name is still whole. There
      // is no second inspection after OPFS is gone: a 0.x database created concurrently, after
      // this step, is left alone and cannot turn a finished OPFS removal into a refusal.
      const factory = readIndexedDbFactory(platform);
      if (factory !== undefined)
        await deleteIndexedDbUnlocked(name, factory, blockedTimeoutMs, signal);
      const { root } = await probeOpfsRoot(platform);
      if (root !== null) {
        await removeOpfsDatabaseUnlocked(encoded, root as unknown as OpfsRootDirectoryLike, signal);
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
  const { root } = await probeOpfsRoot(platform);
  if (root !== null) {
    signal?.throwIfAborted();
    let legacyNamespace: {
      removeEntry(entryName: string, opts?: { recursive?: boolean }): Promise<void>;
    } | null = null;
    try {
      legacyNamespace = await (root as unknown as OpfsRootDirectoryLike).getDirectoryHandle(
        LEGACY_OPFS_NAMESPACE,
        { create: false },
      );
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

  const factory = readIndexedDbFactory(platform);
  if (factory !== undefined) {
    signal?.throwIfAborted();
    // Keep the plain open() layout probe bounded without letting a tiny fail-fast blockedTimeoutMs
    // time out a normal unblocked IndexedDB open().
    const probeTimeoutMs = Math.max(blockedTimeoutMs, DEFAULT_IDB_PROBE_TIMEOUT_MS);
    let stores: string[] | null = null;
    try {
      stores = await indexedDbStores(factory, name, probeTimeoutMs);
    } catch (error) {
      if (!IDB_REFUSALS.has(errorName(error))) throw error;
    }
    if (stores !== null && isLegacyIndexedDb(stores)) {
      await deleteRawIndexedDbUnlocked(name, factory, blockedTimeoutMs, signal);
      deleted = true;
    }
  }

  return deleted;
}
