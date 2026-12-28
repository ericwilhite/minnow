/**
 * Deletes a Minnow 0.x store, also while tabs that run 0.x are open.
 *
 * What 0.x tabs do, frozen with 0.20.1, the last 0.x:
 * - Every OPFS connection (0.9.0 on) holds the Web Lock `minnowdb-opfs-connections:<name>` shared
 *   for its whole life. Holding it exclusively means no tab has the store, and one that loads
 *   meanwhile waits.
 * - From 0.19.0, `{ kind: "upgrade", layout }` with a higher layout on the BroadcastChannel
 *   `minnowdb-store:<name>` makes every connection finish what it accepted and close, and its page
 *   reload. IndexedDB's own `versionchange` event does the same.
 * - From 0.16.0, every engine holds a Web Lock `minnowdb-owner:<id>`. It names no database.
 * - A page that finds a store of a higher version reports a newer build, and reloads at most once a
 *   minute. A page that finds no store makes an empty one, and its user goes on writing to it.
 */
import { followAbort } from "../signals.js";
import { answered, SilenceWatch } from "../silence.js";
import { LegacyDatabaseInUseError, StorageUnresponsiveError } from "../storage-errors.js";
import { DEFAULT_IDB_DELETE_BLOCKED_MS, deleteRawIndexedDbUnlocked } from "./indexeddb.js";
import {
  IndexedDbBusyError,
  indexedDbStores,
  isLegacyIndexedDb,
  isLegacyOpfsMarker,
  LEGACY_MARKER_FILE,
  LEGACY_MARKER_VERSION,
} from "./legacy-data.js";
import {
  child,
  encodeLegacySegment,
  errorName,
  IDB_REFUSALS,
  isWellFormedUnicode,
  LEGACY_OPFS_NAMESPACE,
  MAX_LEGACY_DATABASE_NAME_CHARACTERS,
  probeOpfsRoot,
  readIndexedDbFactory,
  readNavigatorLocks,
  refuseOptionsAsPlatform,
  type StoragePlatform,
} from "./select.js";

export interface DeleteLegacyDatabaseOptions {
  /** Checked before anything changes. */
  readonly signal?: AbortSignal;
  /**
   * What to do about open tabs that still run Minnow 0.x.
   * - `"refuse"` (default): nothing is deleted while one is open (`LegacyDatabaseInUseError`), and no
   *   tab is disturbed. For a clean-up in the background.
   * - `"ask"`: tabs of 0.19.0 and later are asked to finish their work and reload. In place of the old
   *   store stays an empty one that 0.x does not open, so a page that still loads 0.x says that a
   *   newer version is needed instead of starting an empty database. `deleteDatabase()` removes it.
   *   If a tab keeps an IndexedDB store longer than the wait, pages of 0.x that load after that wait
   *   until it is closed: the browser cannot take the question back.
   */
  readonly openTabs?: "refuse" | "ask";
  /** How long to wait for those tabs. Default 1 second, and 10 seconds with `"ask"`. */
  readonly inUseTimeoutMs?: number;
}

/** How often tabs are asked: one that opens its channel late must hear it too. */
const ASK_INTERVAL_MS = 100;
/** What IndexedDB gets at least to answer in: a version change that waits for others says nothing. */
const ANSWER_MS = 1_000;

function validateLegacyStoreName(name: string): void {
  if (typeof name !== "string") throw new TypeError("Legacy database name must be a string");
  if (name.length > MAX_LEGACY_DATABASE_NAME_CHARACTERS)
    throw new RangeError(
      `Legacy database name exceeds ${String(MAX_LEGACY_DATABASE_NAME_CHARACTERS)} characters`,
    );
  if (!isWellFormedUnicode(name))
    throw new TypeError("Legacy database name must be well-formed Unicode");
}

interface Deletion {
  readonly name: string;
  readonly ask: boolean;
  readonly waitMs: number;
  readonly signal: AbortSignal | undefined;
}

/**
 * Deletes ONLY legacy 0.x data for `name`: OPFS `minnowdb/<encodeLegacySegment(name)>` and/or
 * an unprefixed IndexedDB database `name` confirmed to hold the legacy 0.x Minnow layout
 * (`catalog`, `manifests`, `blocks`). Never touches 1.0 stores (`minnow-core/` or
 * `minnow-core:<name>`) and never changes an unrelated application IndexedDB database of the same
 * name. Returns `true` if any legacy store was deleted, `false` if none existed. While a tab has the
 * store open it fails with `LegacyDatabaseInUseError`, and that store is unchanged.
 */
export async function deleteLegacyDatabase(
  name: string,
  platform: StoragePlatform = globalThis,
  options: DeleteLegacyDatabaseOptions = {},
): Promise<boolean> {
  validateLegacyStoreName(name);
  refuseOptionsAsPlatform(platform);
  const { signal } = options;
  const openTabs: string = options.openTabs ?? "refuse";
  if (openTabs !== "refuse" && openTabs !== "ask")
    throw new TypeError('openTabs must be "refuse" or "ask"');
  const ask = openTabs === "ask";
  const waitMs = options.inUseTimeoutMs ?? (ask ? 10_000 : 1_000);
  if (!Number.isSafeInteger(waitMs) || waitMs < 0)
    throw new RangeError("inUseTimeoutMs must be a non-negative safe integer");
  signal?.throwIfAborted();
  const deletion: Deletion = { name, ask, waitMs, signal };

  const { root } = await probeOpfsRoot(platform);
  const namespace = root === null ? null : await child(root, LEGACY_OPFS_NAMESPACE);
  const segment = encodeLegacySegment(name);
  const directory = namespace === null ? null : await child(namespace, segment);
  const factory = readIndexedDbFactory(platform);
  const indexedDb = factory !== undefined && (await holdsLegacyIndexedDb(factory, deletion));
  signal?.throwIfAborted();

  let deleted = false;
  if (indexedDb && !ask) await untilNoEngines(platform, deletion);
  // With a marker, all that can be left to do is to remove what an interrupted "ask" left behind.
  if (namespace !== null && directory !== null && (ask || !(await isLegacyOpfsMarker(directory)))) {
    if (ask) requireFileWrites(platform);
    await withoutConnections(platform, deletion, async () => {
      if (ask) deleted = await replaceByMarker(directory as unknown as WritableDirectory, name);
      else {
        await removeEntry(namespace as unknown as WritableDirectory, segment, name);
        deleted = true;
      }
    });
  }
  if (indexedDb) deleted = (await deleteIndexedDb(factory, deletion)) || deleted;
  return deleted;
}

async function holdsLegacyIndexedDb(
  factory: IDBFactory,
  { name, waitMs }: Deletion,
): Promise<boolean> {
  try {
    const stores = await indexedDbStores(factory, name, Math.max(waitMs, ANSWER_MS));
    return stores !== null && isLegacyIndexedDb(stores);
  } catch (error) {
    if (IDB_REFUSALS.has(errorName(error))) return false;
    if (error instanceof IndexedDbBusyError)
      throw new LegacyDatabaseInUseError("indexeddb", name, { cause: error });
    throw error;
  }
}

/** Waits until no context runs a 0.x engine that may be over IndexedDB: one without an OPFS store. */
async function untilNoEngines(
  platform: StoragePlatform,
  { name, waitMs, signal }: Deletion,
): Promise<void> {
  const locks = readNavigatorLocks(platform);
  const deadline = performance.now() + waitMs;
  for (;;) {
    const engines = new Map<string, number>();
    for (const { name: lock = "", clientId = "" } of (await locks?.query?.())?.held ?? []) {
      const counts = lock.startsWith("minnowdb-owner:")
        ? 1
        : lock.startsWith("minnowdb-opfs-connections:")
          ? -1
          : 0;
      engines.set(clientId, (engines.get(clientId) ?? 0) + counts);
    }
    if (![...engines.values()].some((count) => count > 0)) return;
    if (performance.now() >= deadline) throw new LegacyDatabaseInUseError("indexeddb", name);
    await new Promise((resolve) => setTimeout(resolve, 25));
    signal?.throwIfAborted();
  }
}

/** Runs `run` while no 0.x tab has the OPFS store open, and none can open it. */
async function withoutConnections(
  platform: StoragePlatform,
  { name, ask, waitMs, signal }: Deletion,
  run: () => Promise<void>,
): Promise<void> {
  const locks = readNavigatorLocks(platform);
  if (locks === undefined) return run();
  const waiting = new AbortController();
  const channel =
    ask && typeof BroadcastChannel === "function"
      ? new BroadcastChannel(`minnowdb-store:${name}`)
      : null;
  const askTabs = () => channel?.postMessage({ kind: "upgrade", layout: LEGACY_MARKER_VERSION });
  const asking = setInterval(askTabs, ASK_INTERVAL_MS);
  const timer = setTimeout(() => {
    waiting.abort(new LegacyDatabaseInUseError("opfs", name));
  }, waitMs);
  const unfollow =
    signal === undefined
      ? undefined
      : followAbort(signal, () => {
          waiting.abort(signal.reason);
        });
  const stopWaiting = () => {
    clearInterval(asking);
    clearTimeout(timer);
    unfollow?.();
    channel?.close();
  };
  askTabs();
  try {
    await locks.request(
      `minnowdb-opfs-connections:${name}`,
      waitMs === 0 ? { ifAvailable: true } : { signal: waiting.signal },
      async (lock) => {
        if (lock === null) throw new LegacyDatabaseInUseError("opfs", name);
        stopWaiting();
        await run();
      },
    );
  } catch (error) {
    throw waiting.signal.aborted ? waiting.signal.reason : error;
  } finally {
    stopWaiting();
  }
}

interface WritableDirectory {
  keys(): AsyncIterableIterator<string>;
  removeEntry(name: string, options: { recursive: boolean }): Promise<void>;
  getFileHandle(name: string, options: { create: boolean }): Promise<WritableFile>;
}
interface WritableFile {
  createWritable?(): Promise<{ write(text: string): Promise<void>; close(): Promise<void> }>;
  createSyncAccessHandle(): Promise<{
    truncate(size: number): void;
    write(bytes: Uint8Array): number;
    flush(): void;
    close(): void;
  }>;
}

/** Safari before 26 writes OPFS files only in a worker: said before anything changes. */
function requireFileWrites(platform: StoragePlatform): void {
  const files = platform.FileSystemFileHandle?.prototype ?? {};
  if (!("createWritable" in files) && !("createSyncAccessHandle" in files))
    throw new TypeError(
      'This browser writes OPFS files only in a worker: call deleteLegacyDatabase() with openTabs: "ask" there',
    );
}

/** A tab of 0.x before 0.9.0 holds no lock, only the files. */
async function removeEntry(directory: WritableDirectory, entry: string, name: string) {
  try {
    await answered(directory.removeEntry(entry, { recursive: true }), "unknown");
  } catch (error) {
    if (errorName(error) === "NoModificationAllowedError")
      throw new LegacyDatabaseInUseError("opfs", name, { cause: error });
    if (errorName(error) !== "NotFoundError") throw error;
  }
}

/**
 * The marker first: from there on a page that loads 0.x again, also after a crash in here, finds
 * the store of a newer build and not a missing one. Returns whether there was anything else.
 */
async function replaceByMarker(directory: WritableDirectory, name: string): Promise<boolean> {
  if (!(await isLegacyOpfsMarker(directory as object))) {
    const text = JSON.stringify({ formatVersion: LEGACY_MARKER_VERSION });
    const file = await directory.getFileHandle(LEGACY_MARKER_FILE, { create: true });
    if (typeof file.createWritable === "function") {
      const writable = await file.createWritable();
      await writable.write(text);
      await writable.close();
    } else {
      const handle = await file.createSyncAccessHandle();
      try {
        handle.truncate(0);
        handle.write(new TextEncoder().encode(text));
        handle.flush();
      } finally {
        handle.close();
      }
    }
  }
  const entries: string[] = [];
  for await (const entry of directory.keys()) if (entry !== LEGACY_MARKER_FILE) entries.push(entry);
  for (const entry of entries) await removeEntry(directory, entry, name);
  return entries.length > 0;
}

/**
 * Raises the version, which makes tabs of 0.x close (`versionchange`), and drops every object store in
 * the same transaction: a page that loads 0.x again finds either the old store or one of a newer
 * build. Without "ask" the empty database then goes too. Returns false if it is no 0.x store.
 */
async function deleteIndexedDb(
  factory: IDBFactory,
  { name, ask, waitMs, signal }: Deletion,
): Promise<boolean> {
  const emptied = await new Promise<boolean>((resolve, reject) => {
    let given = false; // The wait is over: a version change that comes later must change nothing.
    const inUse = () => {
      fail(new LegacyDatabaseInUseError("indexeddb", name));
    };
    let timer = setTimeout(inUse, Math.max(waitMs, ANSWER_MS));
    const finish = (settle: () => void) => {
      given = true;
      clearTimeout(timer);
      unfollow?.();
      watch.stop();
      settle();
    };
    const fail = (error: unknown) => {
      finish(() => {
        // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- AbortSignal.reason may be any caller value.
        reject(error);
      });
    };
    const watch = new SilenceWatch((silentMs) => {
      fail(new StorageUnresponsiveError(silentMs, "none"));
    });
    const unfollow =
      signal === undefined
        ? undefined
        : followAbort(signal, () => {
            fail(signal.reason);
          });
    watch.start();
    const request = factory.open(name, LEGACY_MARKER_VERSION);
    request.onblocked = () => {
      clearTimeout(timer);
      timer = setTimeout(inUse, waitMs);
    };
    request.onupgradeneeded = () => {
      const stores = Array.from(request.result.objectStoreNames as ArrayLike<string>);
      const legacy = isLegacyIndexedDb(stores);
      if (given || !legacy) {
        request.transaction?.abort();
        if (!given)
          finish(() => {
            resolve(false);
          });
        return;
      }
      clearTimeout(timer);
      unfollow?.();
      for (const store of stores) request.result.deleteObjectStore(store);
    };
    request.onsuccess = () => {
      request.result.close();
      if (given) return;
      finish(() => {
        resolve(true);
      });
    };
    request.onerror = (event) => {
      event.preventDefault();
      if (!given) fail(request.error ?? new Error(`Cannot delete IndexedDB "${name}"`));
    };
  });
  if (emptied && !ask)
    await deleteRawIndexedDbUnlocked(name, factory, DEFAULT_IDB_DELETE_BLOCKED_MS);
  return emptied;
}
