import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { describe, expect, it } from "vitest";
import { encodeStoreName } from "../store-name.js";
import {
  LegacyDataError,
  StoreConflictError,
  chooseBackend,
  decodeLegacySegment,
  deleteDatabase,
  deleteLegacyDatabase,
  encodeLegacySegment,
  listDatabases,
  type StoragePlatform,
} from "./select.js";
import { SimLocks } from "./sim-disk.js";
import { StoreCorruptionError } from "./contract.js";
import { IDB_STORES } from "./idb-like.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

const named = (name: string) => Object.assign(new Error(name), { name });

/** An OPFS directory tree: lookups without `create` throw NotFoundError, as the platform. */
interface FakeDirectory {
  readonly kind: "directory";
  readonly children: Map<string, FakeDirectory>;
  readonly files: Set<string>;
  readonly fileSizes: Map<string, number>;
  getDirectoryHandle(name: string, options?: { create?: boolean }): Promise<FakeDirectory>;
  getFileHandle(
    name: string,
    options?: { create?: boolean },
  ): Promise<{ createSyncAccessHandle(): Promise<object>; getFile(): Promise<{ size: number }> }>;
  removeEntry(name: string, options?: { recursive?: boolean }): Promise<void>;
  entries(): AsyncIterableIterator<[string, { readonly kind: "directory" | "file" }]>;
  keys(): AsyncIterableIterator<string>;
}
function directory(): FakeDirectory {
  const children = new Map<string, FakeDirectory>();
  const files = new Set<string>();
  const fileSizes = new Map<string, number>();
  return {
    kind: "directory",
    children,
    files,
    fileSizes,
    getDirectoryHandle: async (name, options) => {
      const found = children.get(name);
      if (found !== undefined) return found;
      if (options?.create !== true) throw named("NotFoundError");
      const created = directory();
      children.set(name, created);
      return created;
    },
    getFileHandle: async (name, options) => {
      if (!files.has(name)) {
        if (options?.create !== true) throw named("NotFoundError");
        files.add(name);
        fileSizes.set(name, 0);
      }
      return {
        createSyncAccessHandle: async () => ({}),
        getFile: async () => ({ size: fileSizes.get(name) ?? 0 }),
      };
    },
    removeEntry: async (name) => {
      if (children.delete(name) || files.delete(name)) {
        fileSizes.delete(name);
        return;
      }
      throw named("NotFoundError");
    },
    async *entries() {
      for (const [entryName, childDir] of children) yield [entryName, childDir];
      for (const fileName of files) yield [fileName, { kind: "file" as const }];
    },
    async *keys() {
      for (const entryName of children.keys()) yield entryName;
      for (const fileName of files) yield fileName;
    },
  };
}

/** An IDBFactory whose `open` fires upgradeneeded for a missing database and honours its abort. */
function factory(databases: Map<string, string[]>): IDBFactory {
  return {
    open(name: string) {
      const request: Record<string, unknown> = {};
      queueMicrotask(() => {
        const stores = databases.get(name);
        if (stores !== undefined) {
          request.result = { objectStoreNames: stores, close: () => undefined };
          (request.onsuccess as () => void)();
          return;
        }
        const upgrade = { aborted: false };
        request.transaction = { abort: () => (upgrade.aborted = true) };
        (request.onupgradeneeded as () => void)();
        if (upgrade.aborted) {
          request.error = named("AbortError");
          (request.onerror as (event: { preventDefault(): void }) => void)({
            preventDefault: () => undefined,
          });
        } else {
          databases.set(name, []);
          request.result = { objectStoreNames: [], close: () => undefined };
          (request.onsuccess as () => void)();
        }
      });
      return request;
    },
  } as unknown as IDBFactory;
}

class SyncCapableHandle {
  createSyncAccessHandle(): string {
    return "handle";
  }
}

const withOpfs = (
  root: FakeDirectory,
  databases = new Map<string, string[]>(),
): StoragePlatform => ({
  navigator: { storage: { getDirectory: async () => root } },
  FileSystemFileHandle: SyncCapableHandle,
  indexedDB: factory(databases),
});

describe("backend choice", () => {
  it("takes OPFS where a dedicated worker can open sync handles", async () => {
    const root = directory();
    const chosen = await chooseBackend("db", withOpfs(root), new SimLocks());
    expect(chosen.kind).toBe("opfs");
    expect(chosen.backend.fence).toBe("handle");
    expect([...root.children.keys()]).toEqual(["minnow-core"]);
  });

  it("falls back to IndexedDB only on the private modes' refusals, or with no OPFS API", async () => {
    for (const refusal of ["SecurityError", "UnknownError", "NotSupportedError"]) {
      const chosen = await chooseBackend(
        "db",
        {
          navigator: { storage: { getDirectory: () => Promise.reject(named(refusal)) } },
          FileSystemFileHandle: SyncCapableHandle,
          indexedDB: factory(new Map()),
        },
        new SimLocks(),
      );
      expect(chosen).toMatchObject({ kind: "indexeddb", opfsRefused: refusal });
    }
    const noSyncHandles = await chooseBackend(
      "db",
      { ...withOpfs(directory()), FileSystemFileHandle: { prototype: {} } },
      new SimLocks(),
    );
    expect(noSyncHandles).toMatchObject({ kind: "indexeddb", opfsRefused: "unsupported" });
  });

  it("propagates quota and unexpected OPFS errors instead of opening an empty store (finding 2)", async () => {
    for (const failure of ["QuotaExceededError", "InvalidStateError", "TypeError"])
      await expect(
        chooseBackend(
          "db",
          {
            navigator: { storage: { getDirectory: () => Promise.reject(named(failure)) } },
            FileSystemFileHandle: SyncCapableHandle,
            indexedDB: factory(new Map()),
          },
          new SimLocks(),
        ),
        failure,
      ).rejects.toThrow(failure);
    const root = directory();
    root.getDirectoryHandle = () => Promise.reject(named("QuotaExceededError"));
    await expect(chooseBackend("db", withOpfs(root), new SimLocks())).rejects.toThrow(
      "QuotaExceededError",
    );
  });

  it("refuses the pre-reset engine's data, in OPFS or IndexedDB, before creating anything (finding 3)", async () => {
    const name = "orders é/1";
    const encodedLegacyName = "orders%20%C3%A9%2F1";
    const root = directory();
    await (
      await root.getDirectoryHandle("minnowdb", { create: true })
    ).getDirectoryHandle(encodedLegacyName, { create: true });
    const opfs = chooseBackend(name, withOpfs(root), new SimLocks());
    await expect(opfs).rejects.toThrow(LegacyDataError);
    await expect(opfs).rejects.toMatchObject({
      store: "opfs",
      location: `minnowdb/${encodedLegacyName}`,
    });
    expect([...root.children.keys()]).toEqual(["minnowdb"]);

    const databases = new Map([[name, ["catalog", "manifests", "segments", "blocks", "temp"]]]);
    const idb = chooseBackend(name, withOpfs(directory(), databases), new SimLocks());
    await expect(idb).rejects.toMatchObject({
      name: "LegacyDataError",
      store: "indexeddb",
      location: name,
    });
    expect([...databases.keys()]).toEqual([name]);
    // An unrelated database of the same name is not the old engine's.
    const unrelated = new Map([[name, ["notes"]]]);
    expect((await chooseBackend(name, withOpfs(directory(), unrelated), new SimLocks())).kind).toBe(
      "opfs",
    );
  });

  it("never opens OPFS over this database's IndexedDB store (finding 2)", async () => {
    const databases = new Map([["minnow-core:db", ["meta", "roots", "data", "log", "spill"]]]);
    await expect(
      chooseBackend("db", withOpfs(directory(), databases), new SimLocks()),
    ).rejects.toThrow(StoreConflictError);
  });

  it("never opens IndexedDB or Memory over a visible OPFS store with data, but ignores an empty leftover OPFS directory", async () => {
    const root = directory();
    const databases = new Map<string, string[]>();
    const idb = factory(databases);

    // Step 1: Dedicated worker (sync handles available) creates the database in OPFS.
    const step1 = await chooseBackend("app", withOpfs(root, databases), new SimLocks());
    expect(step1.kind).toBe("opfs");
    const appDir = root.children.get("minnow-core")?.children.get(encodeStoreName("app"));
    expect(appDir).toBeDefined();

    // Before any store file is non-empty (leftover empty directory from an aborted open before
    // acquire), falling back to IndexedDB or Memory does NOT cause a false StoreConflictError.
    appDir?.files.add("epoch");
    appDir?.fileSizes.set("epoch", 1024);
    appDir?.files.add("root-0");
    appDir?.fileSizes.set("root-0", 0);
    const emptyLeftover = await chooseBackend(
      "app",
      {
        navigator: { storage: { getDirectory: async () => root } },
        FileSystemFileHandle: { prototype: {} },
        indexedDB: idb,
      },
      new SimLocks(),
    );
    expect(emptyLeftover.kind).toBe("indexeddb");

    // Once the OPFS store has non-empty data (root-0 / log / data), Step 2 (main thread /
    // SharedWorker without createSyncAccessHandle) MUST refuse with StoreConflictError instead
    // of silently creating a split-brain IndexedDB store.
    appDir?.fileSizes.set("root-0", 128);
    await expect(
      chooseBackend(
        "app",
        {
          navigator: { storage: { getDirectory: async () => root } },
          FileSystemFileHandle: { prototype: {} },
          indexedDB: idb,
        },
        new SimLocks(),
      ),
    ).rejects.toThrow(StoreConflictError);
    expect([...databases.keys()]).toEqual([]);

    // Falling back to Memory when indexedDB is absent must also refuse while OPFS store has data.
    await expect(
      chooseBackend(
        "app",
        {
          navigator: { storage: { getDirectory: async () => root } },
          FileSystemFileHandle: { prototype: {} },
        },
        new SimLocks(),
      ),
    ).rejects.toThrow(StoreConflictError);

    // Step 3: Dedicated worker still opens OPFS cleanly (no permanent worker lockout).
    const step3 = await chooseBackend("app", withOpfs(root, databases), new SimLocks());
    expect(step3.kind).toBe("opfs");
  });

  it("refuses persistent OPFS/IDB without navigator.locks, allows memory fallback, and refuses transient UnknownError", async () => {
    // Missing navigator.locks with no persistent storage (Safari Lockdown Mode) -> Memory succeeds.
    const memoryNoLocks = await chooseBackend("test", {});
    expect(memoryNoLocks.kind).toBe("memory");
    const memLease = await memoryNoLocks.backend.acquire();
    await memLease.release();

    // Missing navigator.locks with persistent IndexedDB or OPFS -> refuses instead of silently
    // attaching single-process SimLocks that would let two tabs fence each other.
    await expect(chooseBackend("shared", { indexedDB: new IDBFactory() })).rejects.toThrow(
      /Web Locks|navigator\.locks/u,
    );

    const opfsRoot = directory();
    await expect(
      chooseBackend("shared-opfs", {
        navigator: { storage: { getDirectory: async () => opfsRoot } },
        FileSystemFileHandle: SyncCapableHandle,
      }),
    ).rejects.toThrow(/Web Locks|navigator\.locks/u);
    expect([...opfsRoot.children.keys()]).toEqual([]);

    // Throwing indexedDB getter (sandboxed iframe / cookies disabled) falls back to OPFS or Memory.
    const throwingGetterPlatform = (withSyncOpfs: boolean): StoragePlatform => {
      const base: Record<string, unknown> = withSyncOpfs
        ? {
            navigator: { storage: { getDirectory: async () => directory() } },
            FileSystemFileHandle: SyncCapableHandle,
          }
        : {};
      Object.defineProperty(base, "indexedDB", {
        get() {
          throw named("SecurityError");
        },
      });
      return base;
    };
    expect((await chooseBackend("db", throwingGetterPlatform(true), new SimLocks())).kind).toBe(
      "opfs",
    );
    expect((await chooseBackend("db", throwingGetterPlatform(false))).kind).toBe("memory");
    expect(await listDatabases(throwingGetterPlatform(false))).toEqual([]);

    // indexedDB.open() rejecting SecurityError / InvalidStateError / NotSupportedError falls back cleanly.
    for (const errName of ["SecurityError", "InvalidStateError", "NotSupportedError"]) {
      const rejectingIdb = {
        open() {
          const req: Record<string, unknown> = {};
          queueMicrotask(() => {
            req.error = named(errName);
            (req.onerror as (e: { preventDefault(): void }) => void)({
              preventDefault: () => undefined,
            });
          });
          return req;
        },
        databases: () => Promise.reject(named(errName)),
      } as unknown as IDBFactory;

      const toOpfs = await chooseBackend(
        "db",
        {
          navigator: { storage: { getDirectory: async () => directory() } },
          FileSystemFileHandle: SyncCapableHandle,
          indexedDB: rejectingIdb,
        },
        new SimLocks(),
      );
      expect(toOpfs.kind, errName).toBe("opfs");

      const toMemory = await chooseBackend("db", { indexedDB: rejectingIdb });
      expect(toMemory.kind, errName).toBe("memory");

      expect(await listDatabases({ indexedDB: rejectingIdb }), errName).toEqual([]);
    }

    // Transient UnknownError from indexedDB.open (e.g. Chrome backing-store I/O error) MUST reject
    // and NEVER create an OPFS directory or silently fall back to Memory!
    const transientUnknownIdb = {
      open() {
        const req: Record<string, unknown> = {};
        queueMicrotask(() => {
          req.error = named("UnknownError");
          (req.onerror as (e: { preventDefault(): void }) => void)({
            preventDefault: () => undefined,
          });
        });
        return req;
      },
    } as unknown as IDBFactory;

    const cleanOpfs = directory();
    await expect(
      chooseBackend(
        "db",
        {
          navigator: { storage: { getDirectory: async () => cleanOpfs } },
          FileSystemFileHandle: SyncCapableHandle,
          indexedDB: transientUnknownIdb,
        },
        new SimLocks(),
      ),
    ).rejects.toThrow("UnknownError");
    expect([...cleanOpfs.children.keys()]).toEqual([]);

    await expect(
      chooseBackend("db", { indexedDB: transientUnknownIdb }, new SimLocks()),
    ).rejects.toThrow("UnknownError");

    // Conflict probe failure (after legacy probe succeeded) MUST also reject rather than assuming absent.
    let openCalls = 0;
    const flakyConflictIdb = {
      open() {
        openCalls++;
        const req: Record<string, unknown> = {};
        queueMicrotask(() => {
          if (openCalls === 1) {
            const upgrade = { aborted: false };
            req.transaction = { abort: () => (upgrade.aborted = true) };
            (req.onupgradeneeded as () => void)();
            req.error = named("AbortError");
            (req.onerror as (e: { preventDefault(): void }) => void)({
              preventDefault: () => undefined,
            });
          } else {
            req.error = named("SecurityError");
            (req.onerror as (e: { preventDefault(): void }) => void)({
              preventDefault: () => undefined,
            });
          }
        });
        return req;
      },
    } as unknown as IDBFactory;

    const cleanOpfs2 = directory();
    await expect(
      chooseBackend(
        "db",
        {
          navigator: { storage: { getDirectory: async () => cleanOpfs2 } },
          FileSystemFileHandle: SyncCapableHandle,
          indexedDB: flakyConflictIdb,
        },
        new SimLocks(),
      ),
    ).rejects.toThrow("SecurityError");
    expect([...cleanOpfs2.children.keys()]).toEqual([]);
  });

  it("deleteDatabase propagates failures from factory.deleteDatabase instead of silently succeeding", async () => {
    const failingDeleteIdb = {
      // The deletion first inspects the layout (read-only): this one is a 1.0 database.
      open() {
        const req: Record<string, unknown> = {};
        queueMicrotask(() => {
          req.result = { objectStoreNames: [...IDB_STORES], close: () => undefined };
          (req.onsuccess as () => void)();
        });
        return req;
      },
      deleteDatabase() {
        const req: Record<string, unknown> = {};
        queueMicrotask(() => {
          req.error = named("UnknownError");
          (req.onerror as () => void)();
        });
        return req;
      },
    } as unknown as IDBFactory;

    await expect(deleteDatabase("victim", { indexedDB: failingDeleteIdb })).rejects.toThrow(
      "UnknownError",
    );
  });

  it("encodes legacy names using the frozen 0.x OPFS path encoding", () => {
    // Frozen vectors from 0.x storage/opfs/files.ts `encodeSegment`: `[A-Za-z0-9_-]` and
    // non-leading `.` pass through, empty string encodes as `%`, everything else as uppercase UTF-8 `%XX`.
    const vectors: ReadonlyArray<readonly [string, string]> = [
      ["", "%"],
      ["db", "db"],
      [".hidden", "%2Ehidden"],
      ["a.b", "a.b"],
      ["orders é/1", "orders%20%C3%A9%2F1"],
      ["spaces and/slashes", "spaces%20and%2Fslashes"],
      ["é", "%C3%A9"],
      ["日本", "%E6%97%A5%E6%9C%AC"],
      ["x%y", "x%25y"],
      ["-_.", "-_."],
    ];
    for (const [name, expected] of vectors) {
      expect(encodeLegacySegment(name), name).toBe(expected);
    }
  });

  it("is memory only where neither exists (Safari Lockdown Mode)", async () => {
    const chosen = await chooseBackend("db", {}, new SimLocks());
    expect(chosen.kind).toBe("memory");
    const lease = await chosen.backend.acquire();
    await lease.release();
  });

  it("threads indexeddb.durability through chooseBackend and rejects invalid values", async () => {
    const idb = new IDBFactory();
    const seenDurabilities: string[] = [];
    const spyingFactory = new Proxy(idb, {
      get(target, prop, receiver) {
        const value: unknown = Reflect.get(target, prop, receiver);
        if (prop !== "open" || typeof value !== "function") return value;
        return (...args: unknown[]) => {
          const req = (value as (...a: unknown[]) => IDBOpenDBRequest).apply(target, args);
          const wrapDb = (db: IDBDatabase) => {
            const originalTx = db.transaction.bind(db);
            db.transaction = (
              storeNames: string | string[],
              mode?: IDBTransactionMode,
              options?: IDBTransactionOptions,
            ) => {
              if (mode === "readwrite") seenDurabilities.push(options?.durability ?? "default");
              return originalTx(storeNames, mode, options);
            };
          };
          const origOnSuccess = req.onsuccess;
          Object.defineProperty(req, "onsuccess", {
            configurable: true,
            get: () => origOnSuccess,
            set(fn: ((this: IDBRequest<IDBDatabase>, ev: Event) => unknown) | null) {
              Object.defineProperty(req, "onsuccess", {
                configurable: true,
                writable: true,
                value:
                  fn === null
                    ? null
                    : function (this: IDBRequest<IDBDatabase>, ev: Event) {
                        wrapDb(this.result);
                        return fn.call(this, ev);
                      },
              });
            },
          });
          return req;
        };
      },
    });
    const chosen = await chooseBackend(
      "relaxed-app",
      { indexedDB: spyingFactory },
      new SimLocks(),
      { indexeddb: { durability: "relaxed" } },
    );
    expect(chosen.kind).toBe("indexeddb");
    const lease = await chosen.backend.acquire();
    const session = await chosen.backend.open(lease);
    seenDurabilities.length = 0;
    await session.publish(new Uint8Array([1, 2, 3]));
    await session.flushLog();
    expect(seenDurabilities).toEqual(["relaxed", "relaxed"]);
    await session.close();
    await lease.release();

    await expect(
      chooseBackend("bad", { indexedDB: new IDBFactory() }, new SimLocks(), {
        indexeddb: { durability: "invalid" as never },
      }),
    ).rejects.toThrow(TypeError);
  });
});

describe("a transient OPFS UnknownError never hides a database", () => {
  /** A platform whose `getDirectory` fails with `failures` in turn, then answers `root`. */
  const flaky = (
    root: FakeDirectory,
    failures: string[],
    databases = new Map<string, string[]>(),
  ) => {
    const calls = { count: 0 };
    const platform: StoragePlatform = {
      navigator: {
        storage: {
          getDirectory: () => {
            const failure = failures[calls.count++];
            return failure === undefined ? Promise.resolve(root) : Promise.reject(named(failure));
          },
        },
      },
      FileSystemFileHandle: SyncCapableHandle,
      indexedDB: factory(databases),
    };
    return { platform, calls, databases };
  };

  it("retries getDirectory and opens the existing OPFS store, creating no IndexedDB store", async () => {
    const root = directory();
    const store = await (
      await root.getDirectoryHandle("minnow-core", { create: true })
    ).getDirectoryHandle(encodeStoreName("app"), { create: true });
    store.files.add("log");
    store.fileSizes.set("log", 4096);
    const { platform, calls, databases } = flaky(root, ["UnknownError", "UnknownError"]);
    const chosen = await chooseBackend("app", platform, new SimLocks());
    expect(chosen).toMatchObject({ kind: "opfs", opfsRefused: null });
    expect(calls.count).toBe(3);
    expect([...databases.keys()]).toEqual([]);
    // The next open, with OPFS answering at once, is not a StoreConflictError.
    expect((await chooseBackend("app", withOpfs(root, databases), new SimLocks())).kind).toBe(
      "opfs",
    );
  });

  it("takes only a persistent UnknownError as the private mode's refusal, and retries no other", async () => {
    const persistent = flaky(directory(), Array<string>(10).fill("UnknownError"));
    expect(await chooseBackend("db", persistent.platform, new SimLocks())).toMatchObject({
      kind: "indexeddb",
      opfsRefused: "UnknownError",
    });
    expect(persistent.calls.count).toBe(4);
    for (const refusal of ["SecurityError", "NotSupportedError"]) {
      const once = flaky(directory(), [refusal, refusal]);
      expect((await chooseBackend("db", once.platform, new SimLocks())).opfsRefused).toBe(refusal);
      expect(once.calls.count, refusal).toBe(1);
    }
  });

  it("deleteDatabase removes the OPFS store through a transient UnknownError", async () => {
    const root = directory();
    const namespace = await root.getDirectoryHandle("minnow-core", { create: true });
    await namespace.getDirectoryHandle(encodeStoreName("orders"), { create: true });
    const { platform } = flaky(root, ["UnknownError"]);
    await deleteDatabase("orders", platform);
    expect(namespace.children.has(encodeStoreName("orders"))).toBe(false);
  });
});

async function createFakeIdb(
  idbFactory: IDBFactory,
  name: string,
  stores: readonly string[],
): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const req = idbFactory.open(name, 1);
    req.onupgradeneeded = () => {
      for (const store of stores) req.result.createObjectStore(store);
    };
    req.onsuccess = () => {
      req.result.close();
      resolve();
    };
    req.onerror = () => reject(req.error ?? new Error(`Cannot create ${name}`));
  });
}

describe("listDatabases and deleteLegacyDatabase", () => {
  it("round-trips legacy segment encoding and decoding", () => {
    for (const name of ["db", ".hidden", "a.b", "spaces and/slashes", "é", "日本", "x%y", "-_."])
      expect(decodeLegacySegment(encodeLegacySegment(name)), name).toBe(name);
    expect(decodeLegacySegment("%")).toBe("");
    expect(decodeLegacySegment("%ZZ")).toBeNull();
  });

  it("enumerates 1.0 and legacy 0.x databases across OPFS and IndexedDB, excludes foreign IDBs, merges and sorts", async () => {
    const root = directory();
    const nativeNs = await root.getDirectoryHandle("minnow-core", { create: true });
    await nativeNs.getDirectoryHandle(encodeStoreName("alpha"), { create: true });
    await nativeNs.getDirectoryHandle(encodeStoreName("orders é/1"), { create: true });
    await nativeNs.getDirectoryHandle(encodeStoreName("."), { create: true });
    nativeNs.files.add("stray-file");
    await nativeNs.getDirectoryHandle("%ZZ", { create: true }); // malformed segment ignored

    const legacyNs = await root.getDirectoryHandle("minnowdb", { create: true });
    await legacyNs.getDirectoryHandle(encodeLegacySegment("alpha"), { create: true });
    await legacyNs.getDirectoryHandle(encodeLegacySegment(".hidden"), { create: true });
    await legacyNs.getDirectoryHandle(encodeLegacySegment("old-both"), { create: true });

    const idb = new IDBFactory();
    await createFakeIdb(idb, "minnow-core:alpha", IDB_STORES);
    await createFakeIdb(idb, "minnow-core:beta", IDB_STORES);
    // The prefix does not prove 1.0 ownership: a partial or foreign layout is not listed, and
    // a 0.x layout under a `minnow-core:` name is a 0.x database with that full name.
    await createFakeIdb(idb, "minnow-core:partial", ["meta", "roots", "data", "log", "spill"]);
    await createFakeIdb(idb, "minnow-core:foreign", ["items"]);
    await createFakeIdb(idb, "minnow-core:orders", ["catalog", "manifests", "blocks"]);
    await createFakeIdb(idb, "old-both", ["catalog", "manifests", "blocks"]);
    await createFakeIdb(idb, "old-idb-only", ["catalog", "manifests", "blocks", "segments"]);
    // Foreign application IndexedDB stores MUST NEVER appear.
    await createFakeIdb(idb, "fw-wq-cache", ["items"]);
    await createFakeIdb(idb, "notes", ["catalog", "blocks"]); // missing manifests -> not Minnow 0.x

    const listed = await listDatabases({
      navigator: { storage: { getDirectory: async () => root } },
      indexedDB: idb,
    });

    expect(listed).toEqual([
      { name: ".", backends: { opfs: true, indexeddb: false }, legacy: false },
      { name: ".hidden", backends: { opfs: true, indexeddb: false }, legacy: true },
      { name: "alpha", backends: { opfs: true, indexeddb: true }, legacy: false },
      { name: "alpha", backends: { opfs: true, indexeddb: false }, legacy: true },
      { name: "beta", backends: { opfs: false, indexeddb: true }, legacy: false },
      { name: "minnow-core:orders", backends: { opfs: false, indexeddb: true }, legacy: true },
      { name: "old-both", backends: { opfs: true, indexeddb: true }, legacy: true },
      { name: "old-idb-only", backends: { opfs: false, indexeddb: true }, legacy: true },
      { name: "orders é/1", backends: { opfs: true, indexeddb: false }, legacy: false },
    ]);
  });

  it("skips OPFS on refusal and skips IndexedDB when databases() is unsupported", async () => {
    const idbWithoutDatabases = {
      open: new IDBFactory().open.bind(new IDBFactory()),
    } as unknown as IDBFactory;
    const listed = await listDatabases({
      navigator: { storage: { getDirectory: () => Promise.reject(named("SecurityError")) } },
      indexedDB: idbWithoutDatabases,
    });
    expect(listed).toEqual([]);

    const root = directory();
    const nativeNs = await root.getDirectoryHandle("minnow-core", { create: true });
    await nativeNs.getDirectoryHandle(encodeStoreName("only-opfs"), { create: true });
    expect(
      await listDatabases({
        navigator: { storage: { getDirectory: async () => root } },
        indexedDB: idbWithoutDatabases,
      }),
    ).toEqual([{ name: "only-opfs", backends: { opfs: true, indexeddb: false }, legacy: false }]);
  });

  it("deleteLegacyDatabase removes only 0.x OPFS/IDB data, preserves 1.0 and foreign IDBs, and returns boolean", async () => {
    const root = directory();
    const nativeNs = await root.getDirectoryHandle("minnow-core", { create: true });
    await nativeNs.getDirectoryHandle(encodeStoreName("app"), { create: true });
    const legacyNs = await root.getDirectoryHandle("minnowdb", { create: true });
    await legacyNs.getDirectoryHandle(encodeLegacySegment("app"), { create: true });
    await legacyNs.getDirectoryHandle(encodeLegacySegment("keep-old"), { create: true });

    const idb = new IDBFactory();
    await createFakeIdb(idb, "minnow-core:app", ["meta", "roots"]);
    await createFakeIdb(idb, "app", ["catalog", "manifests", "blocks"]);
    await createFakeIdb(idb, "foreign-app", ["notes"]);

    const platform: StoragePlatform = {
      navigator: { storage: { getDirectory: async () => root } },
      indexedDB: idb,
    };

    // Deleting legacy "app" removes minnowdb/app and bare IDB "app", leaving 1.0 stores intact.
    expect(await deleteLegacyDatabase("app", platform)).toBe(true);
    expect(legacyNs.children.has(encodeLegacySegment("app"))).toBe(false);
    expect(legacyNs.children.has(encodeLegacySegment("keep-old"))).toBe(true);
    expect(nativeNs.children.has(encodeStoreName("app"))).toBe(true);
    expect((await idb.databases()).map((entry) => entry.name).sort()).toEqual([
      "foreign-app",
      "minnow-core:app",
    ]);

    // Second call is idempotent and reports false (nothing left to delete).
    expect(await deleteLegacyDatabase("app", platform)).toBe(false);

    // Foreign IndexedDB with matching name is NEVER deleted and returns false.
    expect(await deleteLegacyDatabase("foreign-app", platform)).toBe(false);
    expect((await idb.databases()).map((entry) => entry.name).sort()).toEqual([
      "foreign-app",
      "minnow-core:app",
    ]);

    // Validates legacy name length/well-formedness, blockedTimeoutMs, and AbortSignal.
    // Legacy 0.x allowed empty segment "%" and names up to 256 characters (longer than 1.0's 80-byte limit).
    const longLegacyName = "é".repeat(50); // 100 UTF-8 bytes (> 80-byte 1.0 cap), 50 chars (<= 256 0.x cap)
    await legacyNs.getDirectoryHandle(encodeLegacySegment(""), { create: true });
    await legacyNs.getDirectoryHandle(encodeLegacySegment(longLegacyName), { create: true });
    expect(await deleteLegacyDatabase("", platform)).toBe(true);
    expect(legacyNs.children.has(encodeLegacySegment(""))).toBe(false);
    expect(await deleteLegacyDatabase(longLegacyName, platform)).toBe(true);
    expect(legacyNs.children.has(encodeLegacySegment(longLegacyName))).toBe(false);

    await expect(deleteLegacyDatabase("a".repeat(257), platform)).rejects.toThrow(RangeError);
    await expect(deleteLegacyDatabase("\uD800", platform)).rejects.toThrow(TypeError);
    await expect(deleteLegacyDatabase("app", platform, { blockedTimeoutMs: -1 })).rejects.toThrow(
      RangeError,
    );
    const aborted = new AbortController();
    aborted.abort(new Error("cancelled"));
    await expect(
      deleteLegacyDatabase("keep-old", platform, { signal: aborted.signal }),
    ).rejects.toThrow("cancelled");
    expect(legacyNs.children.has(encodeLegacySegment("keep-old"))).toBe(true);
  });

  it("deleteDatabase refuses a minnow-core:<name> IndexedDB database that is not 1.0 before removing the OPFS store", async () => {
    for (const [layout, stores, refusal] of [
      ["0.x", ["catalog", "manifests", "blocks"], LegacyDataError],
      ["foreign", ["notes"], StoreCorruptionError],
    ] as const) {
      const root = directory();
      const nativeNs = await root.getDirectoryHandle("minnow-core", { create: true });
      const store = await nativeNs.getDirectoryHandle(encodeStoreName("orders"), {
        create: true,
      });
      for (const file of ["log", "data", "root-0", "root-1", "epoch"])
        await store.getFileHandle(file, { create: true });
      const idb = new IDBFactory();
      await createFakeIdb(idb, "minnow-core:orders", [...stores]);
      const platform: StoragePlatform = {
        navigator: { storage: { getDirectory: async () => root } },
        indexedDB: idb,
      };
      await expect(deleteDatabase("orders", platform), layout).rejects.toBeInstanceOf(refusal);
      // Nothing was removed from either backend.
      expect(nativeNs.children.get(encodeStoreName("orders")), layout).toBe(store);
      expect([...store.files].sort(), layout).toEqual(["data", "epoch", "log", "root-0", "root-1"]);
      expect(
        (await idb.databases()).map((entry) => entry.name),
        layout,
      ).toEqual(["minnow-core:orders"]);
    }
    // A 1.0 layout on both is deleted from both.
    const root = directory();
    const nativeNs = await root.getDirectoryHandle("minnow-core", { create: true });
    await nativeNs.getDirectoryHandle(encodeStoreName("orders"), { create: true });
    const idb = new IDBFactory();
    await createFakeIdb(idb, "minnow-core:orders", [...IDB_STORES]);
    await deleteDatabase("orders", {
      navigator: { storage: { getDirectory: async () => root } },
      indexedDB: idb,
    });
    expect(nativeNs.children.has(encodeStoreName("orders"))).toBe(false);
    expect(await idb.databases()).toEqual([]);
  });

  it("deleteLegacyDatabase honors blockedTimeoutMs when bare legacy IDB delete is blocked", async () => {
    const blockedFactory = {
      open() {
        const req: Record<string, unknown> = {};
        queueMicrotask(() => {
          req.result = {
            objectStoreNames: ["catalog", "manifests", "blocks"],
            close: () => undefined,
          };
          (req.onsuccess as () => void)();
        });
        return req;
      },
      deleteDatabase() {
        const req: Record<string, unknown> = {};
        queueMicrotask(() => {
          (req.onblocked as () => void)();
        });
        return req;
      },
    } as unknown as IDBFactory;

    await expect(
      deleteLegacyDatabase("stuck-old", { indexedDB: blockedFactory }, { blockedTimeoutMs: 15 }),
    ).rejects.toThrow(/blocked/u);
  });

  it("listDatabases skips stalled foreign IDB probes and invalid minnow-core: names", async () => {
    const stalledFactory = {
      async databases() {
        return [
          { name: "minnow-core:valid-10", version: 1 },
          { name: `minnow-core:${"x".repeat(200)}`, version: 1 },
          { name: "foreign-blocked-upgrade", version: 1 },
          { name: "legacy-ok", version: 1 },
        ];
      },
      open(name: string) {
        const req: Record<string, unknown> = {};
        if (name === "foreign-blocked-upgrade") {
          // Simulates a foreign IDB whose upgrade is blocked behind another tab's open connection:
          // neither onsuccess nor onerror fires.
          return req;
        }
        queueMicrotask(() => {
          req.result = {
            objectStoreNames: name.startsWith("minnow-core:")
              ? [...IDB_STORES]
              : ["catalog", "manifests", "blocks"],
            close: () => undefined,
          };
          (req.onsuccess as () => void)();
        });
        return req;
      },
    } as unknown as IDBFactory;

    const listed = await listDatabases({ indexedDB: stalledFactory }, { probeTimeoutMs: 25 });
    expect(listed).toEqual([
      { name: "legacy-ok", backends: { opfs: false, indexeddb: true }, legacy: true },
      { name: "valid-10", backends: { opfs: false, indexeddb: true }, legacy: false },
    ]);
  });

  it("deleteLegacyDatabase with small blockedTimeoutMs still deletes an unblocked store whose open takes > blockedTimeoutMs", async () => {
    let deletedName: string | null = null;
    const slowOpenFactory = {
      open() {
        const req: Record<string, unknown> = {};
        setTimeout(() => {
          req.result = {
            objectStoreNames: ["catalog", "manifests", "blocks"],
            close: () => undefined,
          };
          (req.onsuccess as () => void)();
        }, 12);
        return req;
      },
      deleteDatabase(name: string) {
        deletedName = name;
        const req: Record<string, unknown> = {};
        queueMicrotask(() => {
          (req.onsuccess as () => void)();
        });
        return req;
      },
    } as unknown as IDBFactory;

    const deleted = await deleteLegacyDatabase(
      "unblocked-old",
      { indexedDB: slowOpenFactory },
      { blockedTimeoutMs: 1 },
    );
    expect(deleted).toBe(true);
    expect(deletedName).toBe("unblocked-old");
  });

  it("listDatabases omits invalid legacy names (>256 chars or lone surrogates) matching deleteLegacyDatabase", async () => {
    const factory = {
      async databases() {
        return [
          { name: "a".repeat(300), version: 1 },
          { name: "bad\ud800", version: 1 },
          { name: "valid-legacy", version: 1 },
        ];
      },
      open() {
        const req: Record<string, unknown> = {};
        queueMicrotask(() => {
          req.result = {
            objectStoreNames: ["catalog", "manifests", "blocks"],
            close: () => undefined,
          };
          (req.onsuccess as () => void)();
        });
        return req;
      },
    } as unknown as IDBFactory;

    const listed = await listDatabases({ indexedDB: factory });
    expect(listed).toEqual([
      { name: "valid-legacy", backends: { opfs: false, indexeddb: true }, legacy: true },
    ]);
  });
});
