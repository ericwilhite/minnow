/* eslint-disable no-restricted-imports -- Node-only test reads committed 0.x refusal fixtures; never shipped. */
import { readFileSync, readdirSync } from "node:fs";
import { build } from "esbuild";
import { IDBFactory as FakeIdbFactory, IDBKeyRange as FakeIdbKeyRange } from "fake-indexeddb";
import { describe, expect, it } from "vitest";
import { InvalidStoreNameError, encodeStoreName } from "../store-name.js";
import { MemoryAdmissionError } from "../memory-values.js";
import {
  formatDate,
  formatTimestamp,
  parseDate,
  parseTimestamp,
  timestampFromDate,
  unixMillisFromTimestamp,
} from "../temporal.js";
import {
  DEFAULT_DELETE_IN_USE_TIMEOUT_MS,
  OPFS_NAMESPACE,
  deleteOpfsDatabase,
  webLocks,
  type OpfsRootDirectoryLike,
} from "../storage/opfs.js";
import {
  INDEXEDDB_PREFIX,
  createIndexedDbBackend,
  deleteIndexedDbDatabase,
} from "../storage/indexeddb.js";
import { IDB_STORES, openIndexedDb } from "../storage/idb-like.js";
import {
  hydrateLegacyIdb,
  type LegacyIdbFixture,
} from "../storage/legacy-0x-fixtures.test-support.js";
import { readSnapshotSummary } from "../format/snapshot.js";
import { clientLockName, hostLockName, ownerLockName } from "../owner/election.js";
import { deleteHostLockName } from "../storage/owner-identity.js";
import {
  LEGACY_OPFS_NAMESPACE,
  StoreConflictError,
  chooseBackend,
  deleteDatabase,
  deleteLegacyDatabase,
  encodeLegacySegment,
  listDatabases,
  type StoragePlatform,
} from "../storage/select.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { SimLocks } from "../storage/sim-disk.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { LegacyDataError, StoreCorruptionError } from "../storage-errors.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { DEFAULT_MEMORY_LIMIT_BYTES } from "../owner/native-boot.js";
import { AmbiguousResultColumnError } from "../owner/result.js";
import { LiveStore } from "../owner/live-store.js";
import { LiveRows } from "../live/rows.js";
import { LiveState } from "../live/state.js";
import { SnapshotClient } from "../owner/snapshot-api.js";
import { FakeLockRegistry } from "./fake-locks.js";
import * as ownerErrors from "../owner/errors.js";
import * as snapshotErrors from "../snapshot-errors.js";
import * as clientEntry from "../owner/entries/client.js";
import * as rootEntry from "../owner/entries/index.js";
import * as liveEntry from "../owner/entries/live.js";
import * as snapshotsEntry from "../owner/entries/snapshots.js";
import * as opfsStorageEntry from "../owner/entries/storage/opfs.js";
import * as idbStorageEntry from "../owner/entries/storage/indexeddb.js";
import * as autoStorageEntry from "../owner/entries/storage/auto.js";
import * as opfsWorkerEntry from "../owner/entries/worker/opfs.js";
import * as idbWorkerEntry from "../owner/entries/worker/indexeddb.js";
import * as autoWorkerEntry from "../owner/entries/worker/auto.js";

const namedError = (name: string, message = name): Error =>
  Object.assign(new Error(message), { name });

interface FakeOpfsDir {
  readonly children: Map<string, FakeOpfsDir>;
  readonly files: Map<string, Uint8Array>;
  readonly accessed: string[];
  getDirectoryHandle(name: string, options?: { create?: boolean }): Promise<FakeOpfsDir>;
  removeEntry(name: string, options?: { recursive?: boolean }): Promise<void>;
}

function makeOpfsRoot(): FakeOpfsDir {
  const children = new Map<string, FakeOpfsDir>();
  const files = new Map<string, Uint8Array>();
  const accessed: string[] = [];
  const dir: FakeOpfsDir = {
    children,
    files,
    accessed,
    async getDirectoryHandle(name, options) {
      accessed.push(`getDirectory:${name}:${String(options?.create ?? false)}`);
      const existing = children.get(name);
      if (existing !== undefined) return existing;
      if (options?.create !== true) throw namedError("NotFoundError");
      const created = makeOpfsRoot();
      children.set(name, created);
      return created;
    },
    async removeEntry(name, options) {
      accessed.push(`removeEntry:${name}:${String(options?.recursive ?? false)}`);
      if (!children.has(name) && !files.has(name)) throw namedError("NotFoundError");
      const child = children.get(name);
      if (
        child !== undefined &&
        (child.children.size > 0 || child.files.size > 0) &&
        !options?.recursive
      )
        throw namedError("InvalidModificationError");
      children.delete(name);
      files.delete(name);
    },
  };
  return dir;
}

interface FakeIdbControl {
  readonly databases: Map<string, string[]>;
  readonly deletedNames: string[];
  readonly factory: IDBFactory;
  blockNextDelete?: { readonly unblockAfterMs?: number } | undefined;
  failNextDelete?: Error | undefined;
}

function makeIdbFactory(initial: ReadonlyArray<readonly [string, string[]]> = []): FakeIdbControl {
  const databases = new Map<string, string[]>(initial);
  const deletedNames: string[] = [];
  const control: FakeIdbControl = {
    databases,
    deletedNames,
    factory: {
      // Read-only layout probe (legacy-data.ts `indexedDbStores`): an existing database opens with
      // its stores; a missing one runs (and the probe aborts) an upgrade, then errors.
      open(name: string) {
        const request: Record<string, unknown> = {};
        queueMicrotask(() => {
          const stores = databases.get(name);
          if (stores === undefined) {
            (request.onupgradeneeded as (() => void) | undefined)?.();
            (request.onerror as ((event: { preventDefault(): void }) => void) | undefined)?.({
              preventDefault: () => undefined,
            });
            return;
          }
          request.result = { objectStoreNames: [...stores], close: () => undefined };
          (request.onsuccess as (() => void) | undefined)?.();
        });
        return request as unknown as IDBOpenDBRequest;
      },
      deleteDatabase(name: string) {
        deletedNames.push(name);
        const request: Record<string, unknown> = {};
        const block = control.blockNextDelete;
        control.blockNextDelete = undefined;
        const fail = control.failNextDelete;
        control.failNextDelete = undefined;
        queueMicrotask(() => {
          if (fail !== undefined) {
            request.error = fail;
            (request.onerror as (() => void) | undefined)?.();
            return;
          }
          if (block !== undefined) {
            (request.onblocked as (() => void) | undefined)?.();
            if (block.unblockAfterMs !== undefined) {
              setTimeout(() => {
                databases.delete(name);
                (request.onsuccess as (() => void) | undefined)?.();
              }, block.unblockAfterMs);
            }
            return;
          }
          databases.delete(name);
          (request.onsuccess as (() => void) | undefined)?.();
        });
        return request as unknown as IDBOpenDBRequest;
      },
    } as unknown as IDBFactory,
  };
  return control;
}

async function bundleEntry(relativePath: string) {
  const bundled = await build({
    stdin: {
      sourcefile: "entry-check.ts",
      resolveDir: import.meta.dirname,
      contents: `export * from ${JSON.stringify(relativePath.replace(/\.ts$/u, ".js"))};`,
    },
    bundle: true,
    platform: "browser",
    format: "esm",
    write: false,
    metafile: true,
  });
  const output = Object.values(bundled.metafile.outputs)[0];
  if (output === undefined) throw new Error(`Missing esbuild output for ${relativePath}`);
  const used = Object.entries(output.inputs)
    .filter(([, info]) => info.bytesInOutput > 0)
    .map(([path]) => path);
  return { exports: output.exports, used, text: bundled.outputFiles[0]?.text ?? "" };
}

describe("1.0 storage deletion helpers", () => {
  describe("deleteOpfsDatabase", () => {
    it("removes only minnow-core/<encoded>, preserves siblings, and never touches 0.x minnowdb/", async () => {
      const root = makeOpfsRoot();
      const targetName = "orders é/1";
      const encoded = encodeStoreName(targetName);
      const legacyEncoded = encodeLegacySegment(targetName);

      // Seed 1.0 target + 1.0 sibling + 0.x legacy store with the same logical name.
      const ns1 = await root.getDirectoryHandle(OPFS_NAMESPACE, { create: true });
      const targetDir = await ns1.getDirectoryHandle(encoded, { create: true });
      targetDir.files.set("log", new Uint8Array([1, 2, 3]));
      const siblingDir = await ns1.getDirectoryHandle(encodeStoreName("other"), { create: true });
      siblingDir.files.set("log", new Uint8Array([9]));

      const legacyNs = await root.getDirectoryHandle(LEGACY_OPFS_NAMESPACE, { create: true });
      const legacyDir = await legacyNs.getDirectoryHandle(legacyEncoded, { create: true });
      legacyDir.files.set("format.json", new Uint8Array([42]));
      root.accessed.length = 0;

      await deleteOpfsDatabase(targetName, { root });

      expect(ns1.children.has(encoded)).toBe(false);
      expect(ns1.children.has(encodeStoreName("other"))).toBe(true);
      expect(legacyNs.children.has(legacyEncoded)).toBe(true);
      expect(legacyDir.files.get("format.json")).toEqual(new Uint8Array([42]));
      expect(root.accessed.some((entry) => entry.includes(LEGACY_OPFS_NAMESPACE))).toBe(false);
      expect(ns1.accessed).toContain(`removeEntry:${encoded}:true`);
    });

    it("handles dot-only and non-normalized Unicode names distinctly", async () => {
      const root = makeOpfsRoot();
      const ns = await root.getDirectoryHandle(OPFS_NAMESPACE, { create: true });
      for (const name of [".", "..", "é", "e\u0301"]) {
        await ns.getDirectoryHandle(encodeStoreName(name), { create: true });
      }
      await deleteOpfsDatabase(".", { root });
      expect(ns.children.has("%2E")).toBe(false);
      expect(ns.children.has("%2E%2E")).toBe(true);

      await deleteOpfsDatabase("é", { root });
      expect(ns.children.has(encodeStoreName("é"))).toBe(false);
      expect(ns.children.has(encodeStoreName("e\u0301"))).toBe(true);
    });

    it("succeeds idempotently when namespace or database is absent without creating directories", async () => {
      const emptyRoot = makeOpfsRoot();
      await deleteOpfsDatabase("missing-db", { root: emptyRoot });
      expect(emptyRoot.children.size).toBe(0);

      const ns = await emptyRoot.getDirectoryHandle(OPFS_NAMESPACE, { create: true });
      await deleteOpfsDatabase("missing-db", { root: emptyRoot });
      await deleteOpfsDatabase("missing-db", { root: emptyRoot });
      expect(ns.children.size).toBe(0);
    });

    it("rejects invalid store names before touching options or platform", async () => {
      const untouchedOptions = new Proxy(
        {},
        {
          get() {
            throw new Error("options accessed before name validation");
          },
        },
      );
      for (const bad of ["", "\ud800", "\udfff", "x".repeat(81), "é".repeat(41)]) {
        await expect(deleteOpfsDatabase(bad, untouchedOptions as never)).rejects.toBeInstanceOf(
          InvalidStoreNameError,
        );
      }
    });

    it("propagates unexpected OPFS errors and honors AbortSignal", async () => {
      const root = makeOpfsRoot();
      const ns = await root.getDirectoryHandle(OPFS_NAMESPACE, { create: true });
      await ns.getDirectoryHandle(encodeStoreName("busy"), { create: true });
      ns.removeEntry = () => Promise.reject(namedError("NoModificationAllowedError"));
      await expect(deleteOpfsDatabase("busy", { root })).rejects.toMatchObject({
        name: "NoModificationAllowedError",
      });

      const aborted = new AbortController();
      aborted.abort(new Error("cancelled-opfs"));
      const untouchedRoot = {
        getDirectoryHandle() {
          throw new Error("root touched after abort");
        },
      } as unknown as OpfsRootDirectoryLike;
      await expect(
        deleteOpfsDatabase("busy", { root: untouchedRoot, signal: aborted.signal }),
      ).rejects.toThrow("cancelled-opfs");
    });

    it("exports deleteOpfsDatabase from storage/opfs, not from the worker/opfs entry", () => {
      expect(opfsStorageEntry.deleteOpfsDatabase).toBe(deleteOpfsDatabase);
      expect(Object.keys(opfsWorkerEntry).sort()).toEqual([
        "StoreLockedError",
        "createOpfsBackend",
        "installOwnerWorker",
      ]);
      expect(opfsStorageEntry.OPFS_NAMESPACE).toBe(OPFS_NAMESPACE);
      expect(opfsStorageEntry.DEFAULT_DELETE_IN_USE_TIMEOUT_MS).toBe(
        DEFAULT_DELETE_IN_USE_TIMEOUT_MS,
      );
    });

    it("refuses OPFS deletion while host or storage fence locks are held, waits for closing owner, and honors abort/validation", async () => {
      const root = makeOpfsRoot();
      const name = "busy-opfs";
      const encoded = encodeStoreName(name);
      const ns = await root.getDirectoryHandle(OPFS_NAMESPACE, { create: true });
      const dir = await ns.getDirectoryHandle(encoded, { create: true });
      dir.files.set("log", new Uint8Array([1, 2, 3]));
      ns.accessed.length = 0;

      const registry = new FakeLockRegistry();
      const ownerCtx = registry.context();
      const callerCtx = registry.context();

      // Lock name contract: deleteHostLockName must match owner/election.ts:hostLockName.
      expect(deleteHostLockName(name)).toBe(hostLockName(name));

      // 1. Real election host lock held -> refuses before touching OPFS.
      let releaseHost!: () => void;
      const hostHeld = new Promise<void>((resolve) => {
        releaseHost = resolve;
      });
      const hostReady = new Promise<void>((resolve) => {
        void ownerCtx.request(hostLockName(name), {}, async () => {
          resolve();
          await hostHeld;
        });
      });
      await hostReady;

      await expect(
        deleteOpfsDatabase(name, { root, locks: callerCtx, inUseTimeoutMs: 30 }),
      ).rejects.toThrow(/while it is open/u);
      await expect(
        deleteOpfsDatabase(name, { root, locks: callerCtx, inUseTimeoutMs: 0 }),
      ).rejects.toThrow(/while it is open/u);
      expect(ns.children.has(encoded)).toBe(true);
      expect(ns.accessed).toEqual([]);

      // Caller abort while waiting for host lock rejects with caller reason, not in-use timeout.
      const abort = new AbortController();
      const pendingAbort = deleteOpfsDatabase(name, {
        root,
        locks: callerCtx,
        inUseTimeoutMs: 5_000,
        signal: abort.signal,
      });
      setTimeout(() => {
        abort.abort(new Error("caller-aborted-lock"));
      }, 15);
      await expect(pendingAbort).rejects.toThrow("caller-aborted-lock");

      // Release host lock while delete waits -> succeeds cleanly.
      const waitingDelete = deleteOpfsDatabase(name, {
        root,
        locks: callerCtx,
        inUseTimeoutMs: 1_000,
      });
      setTimeout(() => {
        releaseHost();
      }, 20);
      await waitingDelete;
      expect(ns.children.has(encoded)).toBe(false);

      // 2. Direct storage fence lock held (without host lock) -> refuses before touching OPFS.
      await ns.getDirectoryHandle(encoded, { create: true });
      ns.accessed.length = 0;
      let releaseFence!: () => void;
      const fenceHeld = new Promise<void>((resolve) => {
        releaseFence = resolve;
      });
      const fenceReady = new Promise<void>((resolve) => {
        void ownerCtx.request(
          `minnow-owner:${String(name.length)}:${name}:1:1:1:1`,
          {},
          async () => {
            resolve();
            await fenceHeld;
          },
        );
      });
      await fenceReady;
      await expect(
        deleteOpfsDatabase(name, { root, locks: callerCtx, inUseTimeoutMs: 30 }),
      ).rejects.toThrow(/while it is open/u);
      expect(ns.children.has(encoded)).toBe(true);
      expect(ns.accessed).toEqual([]);
      releaseFence();
      await deleteOpfsDatabase(name, { root, locks: callerCtx, inUseTimeoutMs: 500 });
      expect(ns.children.has(encoded)).toBe(false);

      // 3. Active client liveness lock or legacy owner lock held -> also refuses before touching OPFS.
      for (const activeLock of [clientLockName(name, "tab-1"), ownerLockName(name)]) {
        await ns.getDirectoryHandle(encoded, { create: true });
        ns.accessed.length = 0;
        let releaseActive!: () => void;
        const activeHeld = new Promise<void>((resolve) => {
          releaseActive = resolve;
        });
        const activeReady = new Promise<void>((resolve) => {
          void ownerCtx.request(activeLock, {}, async () => {
            resolve();
            await activeHeld;
          });
        });
        await activeReady;
        await expect(
          deleteOpfsDatabase(name, { root, locks: callerCtx, inUseTimeoutMs: 30 }),
        ).rejects.toThrow(/while it is open/u);
        expect(ns.children.has(encoded)).toBe(true);
        expect(ns.accessed).toEqual([]);
        releaseActive();
        await deleteOpfsDatabase(name, { root, locks: callerCtx, inUseTimeoutMs: 500 });
        expect(ns.children.has(encoded)).toBe(false);
      }

      await expect(
        deleteOpfsDatabase(name, { root, locks: callerCtx, inUseTimeoutMs: -1 }),
      ).rejects.toBeInstanceOf(RangeError);
    });
  });

  describe("deleteIndexedDbDatabase", () => {
    it("deletes only minnow-core:<name> and never touches an unprefixed 0.x store", async () => {
      const idb = makeIdbFactory([
        ["orders", ["catalog", "manifests", "blocks"]],
        [`${INDEXEDDB_PREFIX}orders`, [...IDB_STORES]],
        [`${INDEXEDDB_PREFIX}other`, [...IDB_STORES]],
      ]);

      await deleteIndexedDbDatabase("orders", { indexedDB: idb.factory });

      expect(idb.deletedNames).toEqual([`${INDEXEDDB_PREFIX}orders`]);
      expect(idb.databases.has(`${INDEXEDDB_PREFIX}orders`)).toBe(false);
      expect(idb.databases.has("orders")).toBe(true);
      expect(idb.databases.has(`${INDEXEDDB_PREFIX}other`)).toBe(true);
    });

    it("succeeds idempotently when absent and on repeated deletes", async () => {
      const idb = makeIdbFactory();
      await deleteIndexedDbDatabase("absent", { indexedDB: idb.factory });
      await deleteIndexedDbDatabase("absent", { indexedDB: idb.factory });
      // The read-only layout probe finds nothing, so nothing is deleted (and nothing created).
      expect(idb.deletedNames).toEqual([]);
      expect(idb.databases.size).toBe(0);
    });

    it("rejects invalid store names before touching options or factory", async () => {
      const untouchedOptions = new Proxy(
        {},
        {
          get() {
            throw new Error("options accessed before name validation");
          },
        },
      );
      for (const bad of ["", "a\ud800", "\udfffb", "x".repeat(81), "😀".repeat(21)]) {
        await expect(
          deleteIndexedDbDatabase(bad, untouchedOptions as never),
        ).rejects.toBeInstanceOf(InvalidStoreNameError);
      }
    });

    it("propagates errors, bounds blocked deletes, and cancels cleanly via AbortSignal", async () => {
      const idb = makeIdbFactory([[`${INDEXEDDB_PREFIX}db`, [...IDB_STORES]]]);
      idb.failNextDelete = namedError("UnknownError", "disk io error");
      await expect(deleteIndexedDbDatabase("db", { indexedDB: idb.factory })).rejects.toThrow(
        "disk io error",
      );

      // Blocked delete that unblocks within timeout succeeds.
      idb.blockNextDelete = { unblockAfterMs: 15 };
      await deleteIndexedDbDatabase("db", { indexedDB: idb.factory, blockedTimeoutMs: 500 });
      expect(idb.databases.has(`${INDEXEDDB_PREFIX}db`)).toBe(false);

      // Permanently blocked delete fails cleanly once blockedTimeoutMs elapses.
      idb.databases.set(`${INDEXEDDB_PREFIX}db`, [...IDB_STORES]);
      idb.blockNextDelete = {};
      await expect(
        deleteIndexedDbDatabase("db", { indexedDB: idb.factory, blockedTimeoutMs: 10 }),
      ).rejects.toThrow(/blocked by an open connection/u);

      // AbortSignal cancels a pending blocked delete immediately.
      const controller = new AbortController();
      idb.blockNextDelete = {};
      const pending = deleteIndexedDbDatabase("db", {
        indexedDB: idb.factory,
        blockedTimeoutMs: 5_000,
        signal: controller.signal,
      });
      queueMicrotask(() => {
        controller.abort(new Error("user-aborted"));
      });
      await expect(pending).rejects.toThrow("user-aborted");

      // Negative or non-integer blockedTimeoutMs is rejected.
      await expect(
        deleteIndexedDbDatabase("db", { indexedDB: idb.factory, blockedTimeoutMs: -1 }),
      ).rejects.toBeInstanceOf(RangeError);
    });

    it("exports deleteIndexedDbDatabase from storage/indexeddb, not from worker/indexeddb", () => {
      expect(idbStorageEntry.deleteIndexedDbDatabase).toBe(deleteIndexedDbDatabase);
      expect(Object.keys(idbWorkerEntry).sort()).toEqual([
        "StoreLockedError",
        "createIndexedDbBackend",
        "installOwnerWorker",
        "openIndexedDb",
      ]);
      expect(idbStorageEntry.INDEXEDDB_PREFIX).toBe(INDEXEDDB_PREFIX);
      expect(idbStorageEntry.DEFAULT_DELETE_IN_USE_TIMEOUT_MS).toBe(
        DEFAULT_DELETE_IN_USE_TIMEOUT_MS,
      );
    });

    it("refuses IndexedDB deletion before calling deleteDatabase while a real backend lease is open, preserving data after close", async () => {
      const globals = globalThis as { IDBKeyRange?: typeof IDBKeyRange };
      globals.IDBKeyRange ??= FakeIdbKeyRange;
      const factory: IDBFactory = new FakeIdbFactory();
      const registry = new FakeLockRegistry();
      const ownerCtx = registry.context();
      const callerCtx = registry.context();
      const name = "live-idb";

      const backend = createIndexedDbBackend({
        database: () => openIndexedDb(factory, `${INDEXEDDB_PREFIX}${name}`),
        name,
        locks: webLocks(ownerCtx),
      });
      const lease = await backend.acquire({ timeoutMs: 2_000 });
      const session = await backend.open(lease);
      const payload = new Uint8Array([10, 20, 30, 40]);
      await session.writeData(0, payload);
      await session.flushLog();

      // Both direct deleteIndexedDbDatabase and auto deleteDatabase refuse BEFORE queuing
      // indexedDB.deleteDatabase while the backend holds its native fence lock.
      await expect(
        deleteIndexedDbDatabase(name, {
          indexedDB: factory,
          locks: callerCtx,
          inUseTimeoutMs: 30,
        }),
      ).rejects.toThrow(/while it is open/u);
      await expect(
        deleteDatabase(
          name,
          { indexedDB: factory, navigator: { locks: callerCtx } },
          { inUseTimeoutMs: 30 },
        ),
      ).rejects.toThrow(/while it is open/u);

      // Now close the owner and yield — if a browser deleteDatabase had been queued, it would
      // wipe the store now. Verify the store and its written bytes remain completely intact!
      await session.close();
      await lease.release();
      await new Promise((resolve) => setTimeout(resolve, 25));

      const reopenedLease = await backend.acquire({ timeoutMs: 2_000 });
      const reopenedSession = await backend.open(reopenedLease);
      const [readBack] = await reopenedSession.readData([{ offset: 0, length: payload.length }]);
      expect(readBack).toEqual(payload);
      await reopenedSession.close();
      await reopenedLease.release();

      // Once all owners are closed, deletion succeeds cleanly and removes the store.
      await deleteIndexedDbDatabase(name, {
        indexedDB: factory,
        locks: callerCtx,
        inUseTimeoutMs: 200,
      });
      const freshLease = await backend.acquire({ timeoutMs: 2_000 });
      const freshSession = await backend.open(freshLease);
      await expect(freshSession.readData([{ offset: 0, length: payload.length }])).rejects.toThrow(
        /Read outside the data space/u,
      );
      await freshSession.close();
      await freshLease.release();
    });
  });

  describe("deleteDatabase (auto)", () => {
    it("deletes both 1.0 OPFS and 1.0 IndexedDB stores without touching 0.x stores", async () => {
      const root = makeOpfsRoot();
      const name = "app-store";
      const ns1 = await root.getDirectoryHandle(OPFS_NAMESPACE, { create: true });
      await ns1.getDirectoryHandle(encodeStoreName(name), { create: true });
      const legacyNs = await root.getDirectoryHandle(LEGACY_OPFS_NAMESPACE, { create: true });
      await legacyNs.getDirectoryHandle(encodeLegacySegment(name), { create: true });

      const idb = makeIdbFactory([
        [name, ["catalog", "manifests", "blocks"]],
        [`${INDEXEDDB_PREFIX}${name}`, [...IDB_STORES]],
      ]);

      // Note: no FileSystemFileHandle.createSyncAccessHandle (simulating main thread).
      const platform: StoragePlatform = {
        navigator: { storage: { getDirectory: async () => root } },
        indexedDB: idb.factory,
      };
      await deleteDatabase(name, platform);

      expect(ns1.children.has(encodeStoreName(name))).toBe(false);
      expect(legacyNs.children.has(encodeLegacySegment(name))).toBe(true);
      expect(idb.databases.has(`${INDEXEDDB_PREFIX}${name}`)).toBe(false);
      expect(idb.databases.has(name)).toBe(true);
    });

    it("skips OPFS only on private-mode refusals, propagates unexpected OPFS errors, and handles memory-only", async () => {
      for (const refusal of ["SecurityError", "UnknownError", "NotSupportedError"]) {
        const idb = makeIdbFactory([[`${INDEXEDDB_PREFIX}db`, [...IDB_STORES]]]);
        await deleteDatabase("db", {
          navigator: { storage: { getDirectory: () => Promise.reject(namedError(refusal)) } },
          indexedDB: idb.factory,
        });
        expect(idb.databases.has(`${INDEXEDDB_PREFIX}db`)).toBe(false);
      }

      await expect(
        deleteDatabase("db", {
          navigator: {
            storage: { getDirectory: () => Promise.reject(namedError("QuotaExceededError")) },
          },
          indexedDB: makeIdbFactory().factory,
        }),
      ).rejects.toMatchObject({ name: "QuotaExceededError" });

      // Memory-only context (Safari Lockdown Mode): idempotent no-op.
      await deleteDatabase("db", {});

      // Invalid name fails before touching platform.
      const untouchedPlatform = new Proxy(
        {},
        {
          get() {
            throw new Error("platform touched");
          },
        },
      ) as StoragePlatform;
      await expect(deleteDatabase("", untouchedPlatform)).rejects.toBeInstanceOf(
        InvalidStoreNameError,
      );
    });

    it("exports deleteDatabase from storage/auto, not from the worker/auto entry", () => {
      expect(autoStorageEntry.deleteDatabase).toBe(deleteDatabase);
      expect(Object.keys(autoWorkerEntry).sort()).toEqual([
        "LegacyDataError",
        "StoreConflictError",
        "StoreLockedError",
        "chooseBackend",
        "installOwnerWorker",
      ]);
      expect(autoStorageEntry.DEFAULT_DELETE_IN_USE_TIMEOUT_MS).toBe(
        DEFAULT_DELETE_IN_USE_TIMEOUT_MS,
      );
    });

    it("holds the host lock across OPFS + IndexedDB deletion to exclude concurrent openers and validates timeout options", async () => {
      const root = makeOpfsRoot();
      const name = "excl-db";
      const ns = await root.getDirectoryHandle(OPFS_NAMESPACE, { create: true });
      await ns.getDirectoryHandle(encodeStoreName(name), { create: true });

      let releaseRemove!: () => void;
      const removeStarted = new Promise<void>((resolve) => {
        const origRemove = ns.removeEntry.bind(ns);
        ns.removeEntry = async (entryName, opts) => {
          resolve();
          await new Promise<void>((done) => {
            releaseRemove = done;
          });
          await origRemove(entryName, opts);
        };
      });

      const idb = makeIdbFactory([[`${INDEXEDDB_PREFIX}${name}`, [...IDB_STORES]]]);
      const registry = new FakeLockRegistry();
      const deleterCtx = registry.context();
      const openerCtx = registry.context();

      const deleting = deleteDatabase(name, {
        navigator: {
          storage: { getDirectory: async () => root },
          locks: deleterCtx,
        },
        indexedDB: idb.factory,
      });
      await removeStarted;

      // Concurrent tab attempting to acquire election host lock while deleteDatabase is mid-flight waits.
      let openerGranted = false;
      const openerPromise = openerCtx.request(hostLockName(name), {}, () => {
        openerGranted = true;
      });
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(openerGranted).toBe(false);

      releaseRemove();
      await deleting;
      await openerPromise;
      expect(openerGranted).toBe(true);
      expect(ns.children.has(encodeStoreName(name))).toBe(false);
      expect(idb.databases.has(`${INDEXEDDB_PREFIX}${name}`)).toBe(false);

      // Timeout option validation runs even on memory-only platforms.
      await expect(deleteDatabase(name, {}, { inUseTimeoutMs: -1 })).rejects.toBeInstanceOf(
        RangeError,
      );
      await expect(deleteDatabase(name, {}, { blockedTimeoutMs: -1 })).rejects.toBeInstanceOf(
        RangeError,
      );
    });
  });
});

/** Every database's version, stores, keys and values (bytes as hex), so any mutation shows. */
async function idbImage(factory: IDBFactory, name: string): Promise<string> {
  const db = await new Promise<IDBDatabase>((resolve, reject) => {
    const request = factory.open(name);
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error ?? new Error(`Cannot open ${name}`));
  });
  try {
    const stores = Array.from(db.objectStoreNames).sort();
    const records = await Promise.all(
      stores.map(
        (store) =>
          new Promise<unknown>((resolve, reject) => {
            const tx = db.transaction(store, "readonly");
            const keys = tx.objectStore(store).getAllKeys();
            const values = tx.objectStore(store).getAll();
            tx.oncomplete = () => resolve([store, keys.result, values.result]);
            tx.onabort = () => reject(tx.error ?? new Error(`Cannot read ${store}`));
          }),
      ),
    );
    return JSON.stringify([db.version, records], (_key, value: unknown) =>
      typeof value === "bigint"
        ? `bigint:${value.toString()}`
        : value instanceof ArrayBuffer
          ? `hex:${Buffer.from(value).toString("hex")}`
          : ArrayBuffer.isView(value)
            ? `hex:${Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString("hex")}`
            : value,
    );
  } finally {
    db.close();
  }
}

async function databaseNames(factory: IDBFactory): Promise<string[]> {
  return (await factory.databases()).map((info) => info.name ?? "").sort();
}

const formatFixturesDir = new URL("../../../format-fixtures/", import.meta.url);
const legacyFixturesDir = new URL("../../../format-fixtures/legacy-0x/", import.meta.url);
const frozenLegacyIdb = JSON.parse(
  readFileSync(new URL("indexeddb-0x.json", legacyFixturesDir), "utf8"),
) as LegacyIdbFixture;

/** Hydrates the frozen Minnow 0.x IndexedDB fixture (written by the real 0.x I8 writer). */
async function seedLegacyIdb(
  factory: IDBFactory,
  name: string,
  keepOpen = false,
): Promise<IDBDatabase | undefined> {
  return hydrateLegacyIdb(factory, name, frozenLegacyIdb, { keepOpen });
}

/** A real 1.0 IndexedDB database with a published root, closed. */
async function nativeStore(factory: IDBFactory, name: string): Promise<void> {
  const backend = createIndexedDbBackend({
    database: () => openIndexedDb(factory, `${INDEXEDDB_PREFIX}${name}`),
    name,
    locks: webLocks(new FakeLockRegistry().context()),
  });
  const lease = await backend.acquire({ timeoutMs: 2_000 });
  const session = await backend.open(lease);
  await session.resetLog();
  await session.writeData(0, new Uint8Array([7, 7, 7]));
  await session.publish(new Uint8Array([1, 2, 3]));
  await session.close();
  await lease.release();
}

/** Another application's database whose name happens to start with `minnow-core:`. */
async function foreignDatabase(factory: IDBFactory, name: string): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const request = factory.open(name, 3);
    request.onupgradeneeded = () => {
      request.result.createObjectStore("items").put({ title: "keep me" }, "first");
    };
    request.onsuccess = () => {
      request.result.close();
      resolve();
    };
    request.onerror = () => reject(request.error ?? new Error(`Cannot create ${name}`));
  });
}

describe("minnow-core:* IndexedDB databases are classified by layout, never by name", () => {
  const globals = globalThis as { IDBKeyRange?: typeof IDBKeyRange };
  globals.IDBKeyRange ??= FakeIdbKeyRange;

  it("lists, refuses to delete, and refuses to open a real 0.x database named minnow-core:orders", async () => {
    const factory: IDBFactory = new FakeIdbFactory();
    // Minnow 0.x accepted any name: this is a 0.x database whose own name is "minnow-core:orders".
    await seedLegacyIdb(factory, "minnow-core:orders");
    await nativeStore(factory, "native");
    await foreignDatabase(factory, "minnow-core:foreign");
    const names = await databaseNames(factory);
    expect(names).toEqual(["minnow-core:foreign", "minnow-core:native", "minnow-core:orders"]);
    const legacyBefore = await idbImage(factory, "minnow-core:orders");
    const foreignBefore = await idbImage(factory, "minnow-core:foreign");

    // Listed as the 0.x database it is (under its full name), never as a 1.0 "orders".
    expect(await listDatabases({ indexedDB: factory })).toEqual([
      { name: "minnow-core:orders", backends: { opfs: false, indexeddb: true }, legacy: true },
      { name: "native", backends: { opfs: false, indexeddb: true }, legacy: false },
    ]);

    // Both 1.0 deletion APIs refuse it before calling deleteDatabase.
    const platform: StoragePlatform = { indexedDB: factory };
    await expect(deleteDatabase("orders", platform)).rejects.toBeInstanceOf(LegacyDataError);
    await expect(deleteIndexedDbDatabase("orders", { indexedDB: factory })).rejects.toMatchObject({
      name: "LegacyDataError",
      code: "MINNOW_LEGACY_DATA",
      store: "indexeddb",
      location: "minnow-core:orders",
    });
    // Another application's database under the prefix is refused, not deleted.
    for (const attempt of [
      () => deleteDatabase("foreign", platform),
      () => deleteIndexedDbDatabase("foreign", { indexedDB: factory }),
    ])
      await expect(attempt()).rejects.toThrow(
        expect.objectContaining({
          name: "StoreCorruptionError",
          message: expect.stringMatching(/does not hold the Minnow 1\.0 layout/u) as string,
        }),
      );
    // Opening it as the 1.0 database "orders" refuses as 0.x data, without an upgrade.
    await expect(openIndexedDb(factory, "minnow-core:orders")).rejects.toBeInstanceOf(
      LegacyDataError,
    );
    await expect(openIndexedDb(factory, "minnow-core:foreign")).rejects.toBeInstanceOf(
      StoreCorruptionError,
    );

    // Nothing changed: same databases, versions, stores and records.
    expect(await databaseNames(factory)).toEqual(names);
    expect(await idbImage(factory, "minnow-core:orders")).toBe(legacyBefore);
    expect(await idbImage(factory, "minnow-core:foreign")).toBe(foreignBefore);

    // The real 1.0 database is deleted; the explicit 0.x API is what removes the 0.x one.
    await deleteDatabase("native", platform);
    expect(await databaseNames(factory)).toEqual(["minnow-core:foreign", "minnow-core:orders"]);
    expect(await deleteLegacyDatabase("minnow-core:orders", platform)).toBe(true);
    expect(await databaseNames(factory)).toEqual(["minnow-core:foreign"]);
  }, 30_000);

  it("refuses to delete a 1.0 OPFS store beside a minnow-core:orders IndexedDB database that is not 1.0, deleting nothing from either", async () => {
    for (const neighbour of ["0.x", "foreign"] as const) {
      const shim = new MemoryOpfs();
      const factory: IDBFactory = new FakeIdbFactory();
      const opfsPlatform: StoragePlatform = {
        navigator: { storage: { getDirectory: async () => shim.root } },
        FileSystemFileHandle: class {
          createSyncAccessHandle(): void {
            /* Capability only; the shim supplies the real handles. */
          }
        },
      };
      const locks = new SimLocks();
      const openOpfs = async () => {
        const { kind, backend } = await chooseBackend("orders", opfsPlatform, locks);
        expect(kind).toBe("opfs");
        return MinnowDatabase.open({ backend });
      };
      // A real 1.0 OPFS database "orders" with committed rows.
      const db = await openOpfs();
      await db.execute("CREATE TABLE orders (id INT PRIMARY KEY, item TEXT NOT NULL)");
      await db.execute("INSERT INTO orders VALUES (1, 'kettle'), (2, 'grinder'), (3, 'scale')");
      await db.close();
      const opfsFiles = () => {
        const directory = `${OPFS_NAMESPACE}/${encodeStoreName("orders")}`;
        return ["log", "data", "root-0", "root-1", "epoch"]
          .map((file) => {
            const bytes = shim.readFileBytes(`${directory}/${file}`);
            return `${file}:${bytes === undefined ? "-" : `${String(bytes.length)}/${String(xxHash32(bytes))}`}`;
          })
          .join(" ");
      };
      const opfsBefore = opfsFiles();
      expect(opfsBefore).not.toMatch(/data:-/u);
      // Beside it, an IndexedDB database of the prefixed name that 1.0 does not own.
      if (neighbour === "0.x") await seedLegacyIdb(factory, "minnow-core:orders");
      else await foreignDatabase(factory, "minnow-core:orders");
      const idbBefore = await idbImage(factory, "minnow-core:orders");

      const both: StoragePlatform = { ...opfsPlatform, indexedDB: factory };
      const refusal = deleteDatabase("orders", both);
      if (neighbour === "0.x") await expect(refusal).rejects.toBeInstanceOf(LegacyDataError);
      else
        await expect(refusal).rejects.toThrow(
          expect.objectContaining({
            name: "StoreCorruptionError",
            message: expect.stringMatching(/does not hold the Minnow 1\.0 layout/u) as string,
          }),
        );
      // Both survive whole: the OPFS store's every byte, the IndexedDB database's every record.
      expect(opfsFiles(), neighbour).toBe(opfsBefore);
      expect(await idbImage(factory, "minnow-core:orders"), neighbour).toBe(idbBefore);
      const reopened = await openOpfs();
      try {
        expect((await reopened.query("SELECT id, item FROM orders ORDER BY id")).rows()).toEqual([
          { id: 1, item: "kettle" },
          { id: 2, item: "grinder" },
          { id: 3, item: "scale" },
        ]);
        expect((await reopened.checkIntegrity()).ok).toBe(true);
      } finally {
        await reopened.close();
      }
    }
  }, 60_000);

  it("a 0.x minnow-core:orders database created while deleteDatabase runs never leaves the 1.0 OPFS store removed behind a refusal", async () => {
    // The race: a 0.x writer creates `minnow-core:orders` while `deleteDatabase("orders")` is
    // already running against a 1.0 OPFS store of the same name. Whatever the timing, a refusal
    // must leave OPFS whole, and the 0.x database must always survive with its rows.
    for (const when of ["inside the delete lock", "just before OPFS removal"] as const) {
      const shim = new MemoryOpfs();
      const factory: IDBFactory = new FakeIdbFactory();
      let armed = false;
      let injected = false;
      let legacyBefore = "";
      const injectLegacy = async (at: typeof when) => {
        if (!armed || injected || at !== when) return;
        injected = true;
        await seedLegacyIdb(factory, "minnow-core:orders");
        legacyBefore = await idbImage(factory, "minnow-core:orders");
      };
      const opfsPlatform: StoragePlatform = {
        navigator: {
          storage: {
            getDirectory: async () => {
              await injectLegacy("just before OPFS removal");
              return shim.root;
            },
          },
        },
        FileSystemFileHandle: class {
          createSyncAccessHandle(): void {
            /* Capability only; the shim supplies the real handles. */
          }
        },
      };
      const locks = new SimLocks();
      const openOpfs = async () => {
        const { kind, backend } = await chooseBackend("orders", opfsPlatform, locks);
        expect(kind).toBe("opfs");
        return MinnowDatabase.open({ backend });
      };
      const db = await openOpfs();
      await db.execute("CREATE TABLE orders (id INT PRIMARY KEY, item TEXT NOT NULL)");
      await db.execute("INSERT INTO orders VALUES (1, 'kettle'), (2, 'grinder'), (3, 'scale')");
      await db.close();
      const directory = `${OPFS_NAMESPACE}/${encodeStoreName("orders")}`;
      const opfsFiles = () =>
        ["log", "data", "root-0", "root-1", "epoch"]
          .map((file) => {
            const bytes = shim.readFileBytes(`${directory}/${file}`);
            return `${file}:${bytes === undefined ? "-" : `${String(bytes.length)}/${String(xxHash32(bytes))}`}`;
          })
          .join(" ");
      const opfsBefore = opfsFiles();
      expect(opfsBefore).not.toMatch(/data:-/u);
      expect(await databaseNames(factory)).toEqual([]);

      // Locks that let the 0.x writer in once the delete lock is held, before any backend is read.
      const lockManager = {
        request: async (
          _name: string,
          _options: { signal?: AbortSignal; ifAvailable?: boolean },
          callback: (lock: unknown) => Promise<void>,
        ) => {
          await injectLegacy("inside the delete lock");
          return callback({});
        },
      };
      armed = true;
      const outcome = await deleteDatabase("orders", {
        ...opfsPlatform,
        navigator: { ...opfsPlatform.navigator, locks: lockManager },
        indexedDB: factory,
      }).then(
        () => ({ status: "fulfilled" as const }),
        (reason: unknown) => ({ status: "rejected" as const, reason }),
      );
      armed = false;
      expect(injected, when).toBe(true);

      if (when === "inside the delete lock") {
        // Seen before anything was removed: refused, and both stores are whole.
        expect(outcome, when).toMatchObject({
          status: "rejected",
          reason: expect.any(LegacyDataError) as unknown,
        });
        expect(opfsFiles(), when).toBe(opfsBefore);
        const reopened = await openOpfs();
        try {
          expect((await reopened.query("SELECT id, item FROM orders ORDER BY id")).rows()).toEqual([
            { id: 1, item: "kettle" },
            { id: 2, item: "grinder" },
            { id: 3, item: "scale" },
          ]);
        } finally {
          await reopened.close();
        }
      } else {
        // Created after IndexedDB was handled: the deletion already happened from IndexedDB's
        // point of view, so OPFS removal completes and no refusal is raised after it.
        expect(outcome, when).toEqual({ status: "fulfilled" });
        expect(opfsFiles(), when).toBe("log:- data:- root-0:- root-1:- epoch:-");
      }
      // Either way the 0.x database is untouched byte-for-byte.
      expect(await databaseNames(factory), when).toEqual(["minnow-core:orders"]);
      expect(await idbImage(factory, "minnow-core:orders"), when).toBe(legacyBefore);
    }
  }, 60_000);

  it("refuses concurrent deletes and lists correctly while a 0.x connection stays open", async () => {
    const factory: IDBFactory = new FakeIdbFactory();
    const openLegacy = await seedLegacyIdb(factory, "minnow-core:orders", true);
    if (openLegacy === undefined) throw new Error("Expected open legacy IDBDatabase");
    let sawVersionChange = false;
    openLegacy.onversionchange = () => {
      sawVersionChange = true;
    };
    try {
      const before = await idbImage(factory, "minnow-core:orders");
      const platform: StoragePlatform = { indexedDB: factory };
      const results = await Promise.allSettled([
        deleteDatabase("orders", platform),
        deleteDatabase("orders", platform),
        deleteIndexedDbDatabase("orders", { indexedDB: factory }),
        listDatabases(platform),
        openIndexedDb(factory, "minnow-core:orders"),
      ]);
      for (const result of results.slice(0, 3))
        expect(result).toMatchObject({
          status: "rejected",
          reason: expect.any(LegacyDataError) as unknown,
        });
      expect(results[3]).toEqual({
        status: "fulfilled",
        value: [
          { name: "minnow-core:orders", backends: { opfs: false, indexeddb: true }, legacy: true },
        ],
      });
      expect(results[4]).toMatchObject({
        status: "rejected",
        reason: expect.any(LegacyDataError) as unknown,
      });
      expect(sawVersionChange).toBe(false);
      expect(await idbImage(factory, "minnow-core:orders")).toBe(before);
      // The open 0.x connection keeps working without seeing versionchange or deletion.
      await new Promise<void>((resolve, reject) => {
        const tx = openLegacy.transaction("blocks", "readwrite");
        tx.objectStore("blocks").put(new Uint8Array([9, 8, 7]), "still-writable");
        tx.oncomplete = () => resolve();
        tx.onabort = () => reject(tx.error ?? new Error("tx aborted"));
      });
      expect(await idbImage(factory, "minnow-core:orders")).not.toBe(before);
    } finally {
      openLegacy.close();
    }
    expect(await databaseNames(factory)).toEqual(["minnow-core:orders"]);
  }, 30_000);

  it("refuses real frozen 0.x snapshot files with LegacySnapshotError without mutating a 1.0 database", async () => {
    const legacySnapshots: Array<{ name: string; bytes: Uint8Array }> = [
      {
        name: "legacy-0x/snapshot-0x.minnow",
        bytes: new Uint8Array(readFileSync(new URL("snapshot-0x.minnow", legacyFixturesDir))),
      },
      ...readdirSync(formatFixturesDir)
        .filter((name) => name.endsWith(".minnow"))
        .sort()
        .map((name) => ({
          name,
          bytes: new Uint8Array(readFileSync(new URL(name, formatFixturesDir))),
        })),
    ];
    const factory: IDBFactory = new FakeIdbFactory();
    const db = await MinnowDatabase.open({
      backend: createIndexedDbBackend({
        database: () => openIndexedDb(factory, `${INDEXEDDB_PREFIX}keep`),
        name: "keep",
        locks: webLocks(new FakeLockRegistry().context()),
      }),
    });
    /** Every stored log record, page and root; "meta" holds the log header a flush rewrites. */
    const stored = async () => {
      const [, stores] = JSON.parse(await idbImage(factory, `${INDEXEDDB_PREFIX}keep`)) as [
        number,
        Array<[string, unknown, unknown]>,
      ];
      return stores.filter(([store]) => store !== "meta");
    };
    try {
      await db.execute("CREATE TABLE keep (id INTEGER PRIMARY KEY, label TEXT NOT NULL)");
      await db.execute("INSERT INTO keep VALUES (1, 'intact')");
      const before = await stored();
      expect(before.map(([store]) => store)).toEqual(
        expect.arrayContaining(["data", "log", "roots"]),
      );
      for (const snap of legacySnapshots) {
        expect(() => readSnapshotSummary(snap.bytes), snap.name).toThrow(
          snapshotErrors.LegacySnapshotError,
        );
        await expect(db.importSnapshot(snap.bytes), snap.name).rejects.toBeInstanceOf(
          snapshotErrors.LegacySnapshotError,
        );
        expect(await stored(), snap.name).toEqual(before);
      }
      expect((await db.query("SELECT id, label FROM keep ORDER BY id")).rows()).toEqual([
        { id: 1, label: "intact" },
      ]);
    } finally {
      await db.close();
    }
  });
});

describe("1.0 owner/entries barrel layer", () => {
  it("exports full thin-client runtime surface from entries/client.ts with exact class identity", () => {
    expect(clientEntry.MinnowDatabaseClient).toBe(MinnowDatabaseClient);
    expect(typeof clientEntry.connectClient).toBe("function");
    expect(typeof clientEntry.connectWorkerClient).toBe("function");
    expect(clientEntry.AmbiguousResultColumnError).toBe(AmbiguousResultColumnError);
    expect(clientEntry.LiveStore).toBe(LiveStore);

    // Temporal helpers (DECISIONS.md D1/C1)
    expect(clientEntry.parseTimestamp).toBe(parseTimestamp);
    expect(clientEntry.formatTimestamp).toBe(formatTimestamp);
    expect(clientEntry.timestampFromDate).toBe(timestampFromDate);
    expect(clientEntry.unixMillisFromTimestamp).toBe(unixMillisFromTimestamp);
    expect(clientEntry.parseDate).toBe(parseDate);
    expect(clientEntry.formatDate).toBe(formatDate);

    // Error classes from owner/errors.ts + snapshot-errors.ts + memory-values.ts + store-name.ts
    expect(clientEntry.MemoryAdmissionError).toBe(MemoryAdmissionError);
    expect(clientEntry.InvalidStoreNameError).toBe(InvalidStoreNameError);
    expect(clientEntry.LegacyDataError).toBe(ownerErrors.LegacyDataError);
    expect(clientEntry.StoreQuotaError).toBe(ownerErrors.StoreQuotaError);
    expect(clientEntry.SpillQuotaError).toBe(ownerErrors.SpillQuotaError);
    expect(clientEntry.StoreConflictError).toBe(StoreConflictError);
    expect(clientEntry.StoreCorruptionError).toBe(ownerErrors.StoreCorruptionError);
    expect(clientEntry.SpaceFailedError).toBe(ownerErrors.SpaceFailedError);
    expect(clientEntry.WritePathFailedError).toBe(ownerErrors.WritePathFailedError);
    expect(clientEntry.DurableFormatError).toBe(ownerErrors.DurableFormatError);
    expect(clientEntry.ManifestCorruptionError).toBe(ownerErrors.ManifestCorruptionError);
    expect(clientEntry.LogCorruptionError).toBe(ownerErrors.LogCorruptionError);
    expect(clientEntry.OwnerUnresponsiveError).toBe(ownerErrors.OwnerUnresponsiveError);
    expect(clientEntry.OwnerUnreachableError).toBe(ownerErrors.OwnerUnreachableError);
    expect(clientEntry.SessionLostError).toBe(ownerErrors.SessionLostError);
    expect(clientEntry.RequestExpiredError).toBe(ownerErrors.RequestExpiredError);
    expect(clientEntry.DatabaseReplacedError).toBe(ownerErrors.DatabaseReplacedError);
    expect(clientEntry.CommittedWithoutResultError).toBe(ownerErrors.CommittedWithoutResultError);
    expect(clientEntry.StatementWithoutResultError).toBe(ownerErrors.StatementWithoutResultError);
    expect(clientEntry.OutcomeUnknownError).toBe(ownerErrors.OutcomeUnknownError);
    expect(clientEntry.ImportNotPublishedError).toBe(ownerErrors.ImportNotPublishedError);
    expect(clientEntry.ImportPublishedError).toBe(ownerErrors.ImportPublishedError);
    expect(clientEntry.ImportOutcomeUnknownError).toBe(ownerErrors.ImportOutcomeUnknownError);
    expect(clientEntry.CancelledError).toBe(ownerErrors.CancelledError);
    expect(clientEntry.SupersededError).toBe(ownerErrors.SupersededError);
    expect(clientEntry.ClientClosedError).toBe(ownerErrors.ClientClosedError);
    expect(clientEntry.TransactionIdleTimeoutError).toBe(ownerErrors.TransactionIdleTimeoutError);
    expect(clientEntry.NoActiveTransactionError).toBe(ownerErrors.NoActiveTransactionError);
    expect(clientEntry.SavepointNotFoundError).toBe(ownerErrors.SavepointNotFoundError);
    expect(clientEntry.ConnectionRefusedError).toBe(ownerErrors.ConnectionRefusedError);
    expect(clientEntry.InFailedTransactionError).toBe(ownerErrors.InFailedTransactionError);
    expect(clientEntry.TransactionModeError).toBe(ownerErrors.TransactionModeError);
    expect(clientEntry.ReadOnlyTransactionError).toBe(ownerErrors.ReadOnlyTransactionError);
    expect(clientEntry.SequenceStateError).toBe(ownerErrors.SequenceStateError);
    expect(clientEntry.RecordedFailureError).toBe(ownerErrors.RecordedFailureError);
    expect(clientEntry.SnapshotFormatError).toBe(snapshotErrors.SnapshotFormatError);
    expect(clientEntry.SnapshotVersionError).toBe(snapshotErrors.SnapshotVersionError);
    expect(clientEntry.SnapshotBudgetError).toBe(snapshotErrors.SnapshotBudgetError);
    expect(clientEntry.LegacySnapshotError).toBe(snapshotErrors.LegacySnapshotError);
    expect(clientEntry.SnapshotScopeError).toBe(snapshotErrors.SnapshotScopeError);
    expect(clientEntry.SnapshotSourceChangedError).toBe(snapshotErrors.SnapshotSourceChangedError);
    expect(clientEntry.SnapshotHandleError).toBe(snapshotErrors.SnapshotHandleError);
  });

  it("exports root, live, and snapshots barrels with exact identities", () => {
    // Root barrel (entries/index.ts)
    expect(rootEntry.MinnowDatabase).toBe(MinnowDatabase);
    expect(rootEntry.MinnowDatabaseClient).toBe(MinnowDatabaseClient);
    expect(rootEntry.DEFAULT_MEMORY_LIMIT_BYTES).toBe(DEFAULT_MEMORY_LIMIT_BYTES);
    expect(rootEntry.DEFAULT_MEMORY_LIMIT_BYTES).toBe(256 * 1024 * 1024);
    expect(rootEntry.StoreConflictError).toBe(StoreConflictError);
    expect(rootEntry.MemoryAdmissionError).toBe(MemoryAdmissionError);
    expect(rootEntry.formatTimestamp).toBe(formatTimestamp);

    // Live barrel (entries/live.ts)
    expect(liveEntry.LiveStore).toBe(LiveStore);
    expect(liveEntry.LiveState).toBe(LiveState);
    expect(liveEntry.LiveRows).toBe(LiveRows);
    expect(liveEntry.MemoryAdmissionError).toBe(MemoryAdmissionError);
    expect(typeof liveEntry.prepareLiveError).toBe("function");
    expect(typeof liveEntry.sameLiveValue).toBe("function");
    expect(typeof liveEntry.liveValueBytes).toBe("function");

    // Snapshots barrel (entries/snapshots.ts)
    expect(snapshotsEntry.SnapshotClient).toBe(SnapshotClient);
    expect(snapshotsEntry.SnapshotFormatError).toBe(snapshotErrors.SnapshotFormatError);
    expect(snapshotsEntry.SnapshotVersionError).toBe(snapshotErrors.SnapshotVersionError);
    expect(snapshotsEntry.SnapshotBudgetError).toBe(snapshotErrors.SnapshotBudgetError);
    expect(snapshotsEntry.LegacySnapshotError).toBe(snapshotErrors.LegacySnapshotError);
    expect(snapshotsEntry.SnapshotScopeError).toBe(snapshotErrors.SnapshotScopeError);
    expect(snapshotsEntry.SnapshotSourceChangedError).toBe(
      snapshotErrors.SnapshotSourceChangedError,
    );
    expect(snapshotsEntry.SnapshotHandleError).toBe(snapshotErrors.SnapshotHandleError);
    expect(snapshotsEntry.ImportNotPublishedError).toBe(ownerErrors.ImportNotPublishedError);
    expect(snapshotsEntry.ImportPublishedError).toBe(ownerErrors.ImportPublishedError);
    expect(snapshotsEntry.ImportOutcomeUnknownError).toBe(ownerErrors.ImportOutcomeUnknownError);
    expect(snapshotsEntry.DatabaseReplacedError).toBe(ownerErrors.DatabaseReplacedError);
  });

  it("preserves strict thin-client bundle isolation across client, live, and snapshots entries", async () => {
    const forbidden = /\/engine\/|\/next\/(?:write|lower|storage|memory|spill|page)\//u;
    for (const rel of [
      "../owner/entries/client.ts",
      "../owner/entries/live.ts",
      "../owner/entries/snapshots.ts",
    ]) {
      const result = await bundleEntry(rel);
      expect(
        result.used.filter((path) => forbidden.test(path)),
        rel,
      ).toEqual([]);
      expect(result.text, rel).not.toMatch(/self\.onmessage\s*=/u);
    }
  });
});
