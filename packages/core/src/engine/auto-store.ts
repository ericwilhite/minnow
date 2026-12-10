import { DatabaseStoreUnavailableError } from "./errors.js";

/**
 * What the composition root knows that this module must not import: whether an OPFS database
 * directory of a name exists. The OPFS adapter provides it (`opfsDatabaseExists`); a root that
 * cannot bundle OPFS leaves it out, and OPFS is then never chosen for an unknown name anyway.
 */
export interface AutoStoreProbes {
  opfsDatabaseExists?: (name: string) => Promise<boolean>;
}

/**
 * The `{ kind: "auto" }` store: OPFS where this context can hold synchronous access handles,
 * IndexedDB where it cannot (Firefox or Safari private browsing, a page context, an older build).
 *
 * The choice is made once per database name and remembered in a small IndexedDB record, so a
 * database created on one store is never silently reopened, empty, on the other: a remembered
 * store that cannot open now is reported as `DatabaseStoreUnavailableError` instead. Delete the
 * record with `forgetStoreChoice` when the database itself is deleted.
 */

export type AutoStoreKind = "opfs" | "indexeddb";

const CHOICE_DATABASE = "minnowdb-store-choice";
const CHOICE_STORE = "choices";
const MAX_CHOICE_RESERVATION_ATTEMPTS = 8;
const CHOICE_REPAIR_TIMEOUT_MS = 2_000;
const OPFS_OPEN_REFUSALS: ReadonlySet<string> = new Set(["SecurityError", "NotSupportedError"]);

function errorName(error: unknown): string {
  return typeof error === "object" && error !== null && "name" in error ? String(error.name) : "";
}

/** Test seams: the OPFS probe and the IndexedDB factory that keeps the choices. */
export const autoStoreTestHooks: {
  opfsAvailable?: () => Promise<boolean>;
  /** Whether an OPFS database directory of this name exists; Node has no OPFS to ask. */
  opfsDatabaseExists?: (name: string) => Promise<boolean>;
  indexedDB?: IDBFactory;
} = {};

/**
 * Whether OPFS is usable here: the directory handle resolves, and file handles expose
 * synchronous access — which only a dedicated worker has, and Firefox or Safari private browsing
 * never.
 */
export async function opfsAvailable(): Promise<boolean> {
  if (autoStoreTestHooks.opfsAvailable !== undefined) return autoStoreTestHooks.opfsAvailable();
  const storage = (
    globalThis as { navigator?: { storage?: { getDirectory?: () => Promise<unknown> } } }
  ).navigator?.storage;
  if (typeof storage?.getDirectory !== "function") return false;
  const fileHandle = (globalThis as { FileSystemFileHandle?: { prototype?: object } })
    .FileSystemFileHandle;
  if (
    fileHandle?.prototype === undefined ||
    typeof (fileHandle.prototype as { createSyncAccessHandle?: unknown }).createSyncAccessHandle !==
      "function"
  ) {
    return false;
  }
  try {
    await storage.getDirectory();
    return true;
  } catch {
    return false;
  }
}

/**
 * Resolves `auto` for one database name: the remembered store, or the best one available.
 * A fresh choice is reserved with an insert-only write, so two workers deciding at the same
 * instant in contexts that disagree still end up on the one store the record names; the
 * caller reports through `settleAutoStoreChoice` whether that reservation produced a database.
 */
export async function resolveAutoStoreKind(
  name: string,
  probes: AutoStoreProbes = {},
): Promise<{ kind: AutoStoreKind; reserved: boolean }> {
  const { kind, reserved } = await resolveAutoStoreChoice(name, probes);
  return { kind, reserved };
}

async function resolveAutoStoreChoice(
  name: string,
  probes: AutoStoreProbes,
): Promise<{ kind: AutoStoreKind; reserved: boolean; fresh: boolean }> {
  for (let attempt = 0; attempt < MAX_CHOICE_RESERVATION_ATTEMPTS; attempt += 1) {
    const remembered = await readChoice(name);
    if (remembered === "indexeddb") return { kind: "indexeddb", reserved: false, fresh: false };
    // If nothing is remembered, a database that already exists under this name — created by an
    // explicit `{ kind: "indexeddb" }` or `{ kind: "opfs" }` descriptor, or whose memory was
    // lost — decides, so switching a descriptor to `auto` never reopens it, empty, elsewhere.
    const existing = remembered ?? (await existingDatabaseStore(name, probes));
    let kind: AutoStoreKind;
    if (existing === "opfs" && !(await opfsAvailable())) {
      throw new DatabaseStoreUnavailableError(
        "opfs",
        name,
        `Database "${name}" lives on the OPFS store, which this context cannot open; it is not ` +
          "reopened on IndexedDB, where it would be empty",
      );
    } else if (existing !== undefined) kind = existing;
    else kind = (await opfsAvailable()) ? "opfs" : "indexeddb";
    if (remembered !== undefined) return { kind, reserved: false, fresh: false };
    const reserved = await reserveChoice(name, kind);
    if (reserved) return { kind, reserved: true, fresh: existing === undefined };
    // Another connection reserved the name first; re-read its choice.
  }
  throw new Error(
    `Could not settle the auto store choice for "${name}" after ${String(MAX_CHOICE_RESERVATION_ATTEMPTS)} concurrent attempts`,
  );
}

/**
 * Opens the store `auto` resolves to. A reservation that produced no database is released
 * again, so a first open that failed does not pin the name to a store that never held data —
 * but only when the store really holds none: another connection may have opened the same
 * reservation successfully in the meantime, and its database must keep its memory.
 *
 * When a brand-new database (none existed on either store) chose OPFS and opening OPFS is
 * refused by the context (`SecurityError` or `NotSupportedError`) without leaving an OPFS
 * database behind, the reservation is released and the open self-heals onto IndexedDB.
 */
export async function openAutoStore<Store>(
  name: string,
  open: (kind: AutoStoreKind) => Promise<Store>,
  probes: AutoStoreProbes = {},
): Promise<{ store: Store; kind: AutoStoreKind }> {
  const { kind, reserved, fresh } = await resolveAutoStoreChoice(name, probes);
  try {
    return { store: await open(kind), kind };
  } catch (error) {
    if (reserved && (await existingDatabaseStore(name, probes).catch(() => kind)) !== kind) {
      await forgetStoreChoice(name).catch(() => undefined);
      if (fresh && kind === "opfs" && OPFS_OPEN_REFUSALS.has(errorName(error))) {
        return openIndexedDbFallback(name, open, probes, error);
      }
    }
    throw error;
  }
}

async function openIndexedDbFallback<Store>(
  name: string,
  open: (kind: AutoStoreKind) => Promise<Store>,
  probes: AutoStoreProbes,
  originalError: unknown,
): Promise<{ store: Store; kind: AutoStoreKind }> {
  const reserved = await reserveChoice(name, "indexeddb");
  if (!reserved) {
    const winner = await readChoice(name);
    if (winner !== "indexeddb") throw originalError;
  }
  try {
    return { store: await open("indexeddb"), kind: "indexeddb" };
  } catch (fallbackError) {
    if (
      reserved &&
      (await existingDatabaseStore(name, probes).catch(() => "indexeddb" as const)) !== "indexeddb"
    ) {
      await forgetStoreChoice(name).catch(() => undefined);
    }
    throw fallbackError;
  }
}

/**
 * Which store already holds a database of this name, when one does. OPFS is checked by its
 * directory, IndexedDB by the database list where the browser offers one and otherwise by an
 * open that aborts its own upgrade, so the probe never creates what it looks for. OPFS wins
 * when both exist: the IndexedDB one is then the older copy an explicit migration left behind.
 */
async function existingDatabaseStore(
  name: string,
  probes: AutoStoreProbes,
): Promise<AutoStoreKind | undefined> {
  const opfsExists = autoStoreTestHooks.opfsDatabaseExists ?? probes.opfsDatabaseExists;
  if (opfsExists !== undefined && (await opfsExists(name))) return "opfs";
  if (await indexedDbDatabaseExists(name)) return "indexeddb";
  return undefined;
}

async function indexedDbDatabaseExists(name: string): Promise<boolean> {
  const factory = choiceFactory();
  if (factory === undefined) return false;
  const list = (factory as { databases?: () => Promise<Array<{ name?: string }>> }).databases;
  if (typeof list === "function") {
    try {
      return (await list.call(factory)).some((entry) => entry.name === name);
    } catch {
      // Fall through to the open probe.
    }
  }
  return new Promise((resolve, reject) => {
    const request = factory.open(name);
    let created = false;
    let settled = false;
    request.addEventListener("upgradeneeded", () => {
      // A fresh database: abort its creation so the probe leaves no trace.
      created = true;
      request.transaction?.abort();
    });
    request.addEventListener("success", () => {
      // Also close a late success after `blocked` already settled this probe.
      request.result.close();
      if (!settled) {
        settled = true;
        resolve(!created);
      }
    });
    request.addEventListener("error", (event) => {
      // The one expected failure is the abort above, which proves this name was absent. An
      // existing database can also fail to open because storage is unavailable or unhealthy;
      // calling that "absent" would let `auto` create an empty same-named database in OPFS.
      if (created) {
        event.preventDefault();
        if (!settled) {
          settled = true;
          resolve(false);
        }
      } else if (!settled) {
        settled = true;
        reject(request.error ?? new Error("IndexedDB existence probe failed"));
      }
    });
    request.addEventListener("blocked", () => {
      if (!settled) {
        settled = true;
        resolve(true);
      }
    });
  });
}

/** Forgets which store `auto` chose for a database; call it when deleting the database. */
export async function forgetStoreChoice(name: string): Promise<void> {
  const database = await openChoices();
  if (database === undefined) return;
  try {
    await complete(
      database.transaction(CHOICE_STORE, "readwrite").objectStore(CHOICE_STORE).delete(name),
    );
  } finally {
    database.close();
  }
}

function choiceFactory(): IDBFactory | undefined {
  return (
    autoStoreTestHooks.indexedDB ??
    (globalThis as { indexedDB?: IDBFactory }).indexedDB ??
    undefined
  );
}

async function openChoices(): Promise<IDBDatabase | undefined> {
  const factory = choiceFactory();
  if (factory === undefined) return undefined;
  const database = await tryOpenChoicesDatabase(factory);
  if (database === undefined) return undefined;
  if (database.objectStoreNames.contains(CHOICE_STORE)) return database;
  // A choice database without its store holds no choices (e.g. an interrupted schema creation).
  // Rebuild it once rather than failing every subsequent open with NotFoundError.
  database.close();
  if (!(await tryDeleteChoicesDatabase(factory))) return undefined;
  const rebuilt = await tryOpenChoicesDatabase(factory);
  if (rebuilt === undefined) return undefined;
  if (rebuilt.objectStoreNames.contains(CHOICE_STORE)) return rebuilt;
  rebuilt.close();
  return undefined;
}

async function tryOpenChoicesDatabase(factory: IDBFactory): Promise<IDBDatabase | undefined> {
  const request = factory.open(CHOICE_DATABASE, 1);
  request.addEventListener("upgradeneeded", () => {
    if (!request.result.objectStoreNames.contains(CHOICE_STORE)) {
      request.result.createObjectStore(CHOICE_STORE);
    }
  });
  try {
    return await complete(request);
  } catch {
    // A context that refuses IndexedDB entirely gets no memory of the choice, and probes.
    return undefined;
  }
}

function tryDeleteChoicesDatabase(factory: IDBFactory): Promise<boolean> {
  return new Promise((resolve) => {
    let settled = false;
    const finish = (ok: boolean) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(ok);
    };
    const timer = setTimeout(() => finish(false), CHOICE_REPAIR_TIMEOUT_MS);
    try {
      const request = factory.deleteDatabase(CHOICE_DATABASE);
      request.addEventListener("success", () => finish(true), { once: true });
      request.addEventListener("error", () => finish(false), { once: true });
      request.addEventListener("blocked", () => finish(false), { once: true });
    } catch {
      finish(false);
    }
  });
}

async function readChoice(name: string): Promise<AutoStoreKind | undefined> {
  const database = await openChoices();
  if (database === undefined) return undefined;
  try {
    const value: unknown = await complete(
      database.transaction(CHOICE_STORE, "readonly").objectStore(CHOICE_STORE).get(name),
    );
    const kind =
      typeof value === "object" && value !== null ? (value as { kind?: unknown }).kind : undefined;
    return kind === "opfs" || kind === "indexeddb" ? kind : undefined;
  } finally {
    database.close();
  }
}

/** Records the choice unless one exists; false means another connection got there first. */
async function reserveChoice(name: string, kind: AutoStoreKind): Promise<boolean> {
  const database = await openChoices();
  if (database === undefined) return true;
  try {
    await complete(
      database.transaction(CHOICE_STORE, "readwrite").objectStore(CHOICE_STORE).add({ kind }, name),
    );
    return true;
  } catch (error) {
    if (errorName(error) === "ConstraintError") return false;
    throw error;
  } finally {
    database.close();
  }
}

function complete<T>(request: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    const transaction = request.transaction;
    // A successful request is still tentative. Reservations and deletions must not be
    // acknowledged until the containing transaction commits; an open request has none yet.
    (transaction ?? request).addEventListener(transaction === null ? "success" : "complete", () =>
      resolve(request.result),
    );
    transaction?.addEventListener("abort", () =>
      reject(transaction.error ?? new DOMException("IndexedDB transaction aborted", "AbortError")),
    );
    request.addEventListener("error", () =>
      reject(request.error ?? new Error("IndexedDB request failed")),
    );
  });
}
