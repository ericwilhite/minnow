/**
 * `{ kind: "auto" }` with nothing remembered for a name: a database that already exists under it
 * — created by an explicit descriptor, or whose memory was lost — decides the store, so the
 * switch to `auto` never reopens it, empty, elsewhere. And a reservation another connection has
 * already opened successfully survives this connection's failed open.
 */
import { IDBFactory } from "fake-indexeddb";
import { afterEach, expect, it } from "vitest";
import { autoStoreTestHooks, openAutoStore, resolveAutoStoreKind } from "./auto-store.js";
import { DatabaseStoreUnavailableError } from "./errors.js";
import { IndexedDbBlockStore } from "../storage/indexeddb.js";
import { opfsDatabaseExists } from "../storage/opfs/store.js";
import { MemoryOpfs } from "../testing/opfs-shim.js";
import { MinnowDatabase } from "./database.js";
import { settled } from "./client-audit-harness.js";

afterEach(() => {
  delete autoStoreTestHooks.opfsAvailable;
  delete autoStoreTestHooks.opfsDatabaseExists;
  delete autoStoreTestHooks.indexedDB;
});

it("opens an existing IndexedDB database of that name when a descriptor switches to auto", async () => {
  const indexedDB = new IDBFactory();
  autoStoreTestHooks.indexedDB = indexedDB;
  autoStoreTestHooks.opfsDatabaseExists = async () => false;
  // Release N: { kind: "indexeddb", name: "app" } — real data lands in IndexedDB.
  const store = await IndexedDbBlockStore.open({ name: "app", indexedDB });
  const database = new MinnowDatabase(store);
  await database.createTable({
    name: "people",
    columns: [{ name: "id", type: "number" }],
    uniqueKey: "id",
  });
  await database.insert("people", { id: 1 });
  await database.close();
  expect((await indexedDB.databases()).map((d) => d.name)).toContain("app");
  // Release N+1: { kind: "auto", name: "app" } in a worker with OPFS.
  autoStoreTestHooks.opfsAvailable = async () => true;
  expect(await resolveAutoStoreKind("app")).toEqual({ kind: "indexeddb", reserved: true });
  // The choice is now remembered: the probe is not consulted again.
  expect(await resolveAutoStoreKind("app")).toEqual({ kind: "indexeddb", reserved: false });
});

it("opens an existing OPFS database of that name, and refuses where OPFS cannot open", async () => {
  autoStoreTestHooks.indexedDB = new IDBFactory();
  autoStoreTestHooks.opfsDatabaseExists = async (name) => name === "app";
  // A context without OPFS must not reserve IndexedDB for a database that lives on OPFS.
  autoStoreTestHooks.opfsAvailable = async () => false;
  await expect(resolveAutoStoreKind("app")).rejects.toBeInstanceOf(DatabaseStoreUnavailableError);
  // Nothing was reserved by the refusal: an OPFS-capable context still finds the data.
  autoStoreTestHooks.opfsAvailable = async () => true;
  expect(await resolveAutoStoreKind("app")).toEqual({ kind: "opfs", reserved: true });
  // Another name with no database anywhere still follows the probe.
  autoStoreTestHooks.opfsAvailable = async () => false;
  expect(await resolveAutoStoreKind("fresh")).toEqual({ kind: "indexeddb", reserved: true });
});

it("finds a database by its OPFS directory again after the remembered choice is lost", async () => {
  autoStoreTestHooks.indexedDB = new IDBFactory();
  autoStoreTestHooks.opfsAvailable = async () => true;
  let opfsHolds = false;
  autoStoreTestHooks.opfsDatabaseExists = async () => opfsHolds;
  expect((await resolveAutoStoreKind("db")).kind).toBe("opfs");
  opfsHolds = true;
  autoStoreTestHooks.indexedDB = new IDBFactory(); // the choice database is gone
  expect(await resolveAutoStoreKind("db")).toEqual({ kind: "opfs", reserved: true });
  // Memory gone AND OPFS gone in this context: refused, never silently IndexedDB and empty.
  autoStoreTestHooks.indexedDB = new IDBFactory();
  autoStoreTestHooks.opfsAvailable = async () => false;
  await expect(resolveAutoStoreKind("db")).rejects.toBeInstanceOf(DatabaseStoreUnavailableError);
});

it("does not call a failed IndexedDB open probe an absent database", async () => {
  const failingFactory = {
    open: () => {
      const request = new EventTarget() as IDBOpenDBRequest;
      Object.defineProperty(request, "error", {
        get: () => new DOMException("storage backend unavailable", "UnknownError"),
      });
      queueMicrotask(() => request.dispatchEvent(new Event("error")));
      return request;
    },
  } as unknown as IDBFactory;
  autoStoreTestHooks.indexedDB = failingFactory;
  autoStoreTestHooks.opfsAvailable = async () => true;
  autoStoreTestHooks.opfsDatabaseExists = async () => false;

  await expect(resolveAutoStoreKind("existing-ledger")).rejects.toMatchObject({
    name: "UnknownError",
  });
});

it("keeps a reservation another connection opened when this connection's open fails", async () => {
  autoStoreTestHooks.indexedDB = new IDBFactory();
  autoStoreTestHooks.opfsAvailable = async () => true;
  let opfsHolds = false;
  autoStoreTestHooks.opfsDatabaseExists = async () => opfsHolds;
  // Tab A resolves first and reserves OPFS, then its open fails transiently.
  const a = openAutoStore("db", async () => {
    await settled(40);
    throw new Error("transient OPFS open failure");
  });
  await settled(10);
  // Tab B reads A's reservation and opens on OPFS successfully; it now holds data there.
  const b = await openAutoStore("db", async (kind) => {
    opfsHolds = true;
    return kind;
  });
  expect(b.kind).toBe("opfs");
  await expect(a).rejects.toThrow("transient OPFS open failure");
  // A's failure did not delete the record B relies on: the choice stands...
  expect(await resolveAutoStoreKind("db")).toEqual({ kind: "opfs", reserved: false });
  // ...and a context that cannot open OPFS is refused rather than reserving IndexedDB.
  autoStoreTestHooks.opfsAvailable = async () => false;
  await expect(resolveAutoStoreKind("db")).rejects.toBeInstanceOf(DatabaseStoreUnavailableError);
});

it("releases a reservation whose failed open left no database behind", async () => {
  autoStoreTestHooks.indexedDB = new IDBFactory();
  autoStoreTestHooks.opfsAvailable = async () => true;
  autoStoreTestHooks.opfsDatabaseExists = async () => false;
  await expect(
    openAutoStore("db", async () => {
      throw new Error("open failed");
    }),
  ).rejects.toThrow("open failed");
  // Nothing held data, so the name is free to be chosen afresh — here by a context without OPFS.
  autoStoreTestHooks.opfsAvailable = async () => false;
  expect(await resolveAutoStoreKind("db")).toEqual({ kind: "indexeddb", reserved: true });
});

async function withOpfsGlobals(
  options: {
    getDirectory: () => Promise<FileSystemDirectoryHandle>;
    syncAccessHandle?: boolean;
  },
  run: () => Promise<void>,
): Promise<void> {
  const originalNavigator = Object.getOwnPropertyDescriptor(globalThis, "navigator");
  const originalFileHandle = Object.getOwnPropertyDescriptor(globalThis, "FileSystemFileHandle");
  Object.defineProperty(globalThis, "navigator", {
    configurable: true,
    value: { storage: { getDirectory: options.getDirectory } },
  });
  Object.defineProperty(globalThis, "FileSystemFileHandle", {
    configurable: true,
    value:
      options.syncAccessHandle === false
        ? { prototype: {} }
        : { prototype: { createSyncAccessHandle: () => undefined } },
  });
  try {
    await run();
  } finally {
    if (originalNavigator === undefined) delete (globalThis as { navigator?: Navigator }).navigator;
    else Object.defineProperty(globalThis, "navigator", originalNavigator);
    if (originalFileHandle === undefined) {
      delete (globalThis as { FileSystemFileHandle?: unknown }).FileSystemFileHandle;
    } else {
      Object.defineProperty(globalThis, "FileSystemFileHandle", originalFileHandle);
    }
  }
}

it("falls back to IndexedDB when Firefox or Safari private windows reject getDirectory()", async () => {
  for (const [name, message] of [
    ["SecurityError", "Security error when calling GetDirectory"],
    ["UnknownError", "The operation failed for an unknown transient reason"],
  ] as const) {
    autoStoreTestHooks.indexedDB = new IDBFactory();
    await withOpfsGlobals(
      {
        getDirectory: async () => {
          throw new DOMException(message, name);
        },
      },
      async () => {
        await expect(
          resolveAutoStoreKind("app", {
            opfsDatabaseExists: (candidate) => opfsDatabaseExists({ name: candidate }),
          }),
          name,
        ).resolves.toEqual({ kind: "indexeddb", reserved: true });
      },
    );
  }
});

it("still prefers OPFS when getDirectory() and sync access handles work", async () => {
  autoStoreTestHooks.indexedDB = new IDBFactory();
  const shim = new MemoryOpfs();
  await withOpfsGlobals(
    {
      getDirectory: async () => shim.root,
    },
    async () => {
      await expect(
        resolveAutoStoreKind("app", {
          opfsDatabaseExists: (candidate) => opfsDatabaseExists({ name: candidate }),
        }),
      ).resolves.toEqual({ kind: "opfs", reserved: true });
    },
  );
});

it("still refuses to fall back to IndexedDB when getDirectory() fails unexpectedly", async () => {
  autoStoreTestHooks.indexedDB = new IDBFactory();
  await withOpfsGlobals(
    {
      getDirectory: async () => {
        throw new DOMException("Quota exceeded", "QuotaExceededError");
      },
    },
    async () => {
      await expect(
        resolveAutoStoreKind("app", {
          opfsDatabaseExists: (candidate) => opfsDatabaseExists({ name: candidate }),
        }),
      ).rejects.toMatchObject({ name: "QuotaExceededError" });
    },
  );
});

it("self-heals a brand-new auto open onto IndexedDB when opening OPFS is refused", async () => {
  autoStoreTestHooks.indexedDB = new IDBFactory();
  autoStoreTestHooks.opfsAvailable = async () => true;
  autoStoreTestHooks.opfsDatabaseExists = async () => false;

  const attempts: string[] = [];
  const opened = await openAutoStore("fresh-refused", async (kind) => {
    attempts.push(kind);
    if (kind === "opfs") {
      throw new DOMException("OPFS handle creation blocked", "SecurityError");
    }
    return { adapter: kind };
  });

  expect(attempts).toEqual(["opfs", "indexeddb"]);
  expect(opened).toEqual({ kind: "indexeddb", store: { adapter: "indexeddb" } });
  // The self-healed choice is remembered so future opens go straight to IndexedDB.
  expect(await resolveAutoStoreKind("fresh-refused")).toEqual({
    kind: "indexeddb",
    reserved: false,
  });
});

it("never falls back to IndexedDB when an existing OPFS database fails to open with SecurityError", async () => {
  autoStoreTestHooks.indexedDB = new IDBFactory();
  autoStoreTestHooks.opfsAvailable = async () => true;
  autoStoreTestHooks.opfsDatabaseExists = async (name) => name === "existing-opfs";

  const attempts: string[] = [];
  await expect(
    openAutoStore("existing-opfs", async (kind) => {
      attempts.push(kind);
      throw new DOMException("OPFS handle creation blocked", "SecurityError");
    }),
  ).rejects.toMatchObject({ name: "SecurityError" });
  expect(attempts).toEqual(["opfs"]);
});

it("rebuilds a damaged minnowdb-store-choice database missing its choices store", async () => {
  const indexedDB = new IDBFactory();
  // Create a v1 choice database without the "choices" object store.
  await new Promise<void>((resolve, reject) => {
    const request = indexedDB.open("minnowdb-store-choice", 1);
    request.addEventListener("success", () => {
      request.result.close();
      resolve();
    });
    request.addEventListener("error", () => reject(request.error ?? new Error("open failed")));
  });

  autoStoreTestHooks.indexedDB = indexedDB;
  autoStoreTestHooks.opfsAvailable = async () => false;
  autoStoreTestHooks.opfsDatabaseExists = async () => false;

  expect(await resolveAutoStoreKind("repaired")).toEqual({ kind: "indexeddb", reserved: true });
  // The rebuilt choice database now remembers the choice cleanly.
  expect(await resolveAutoStoreKind("repaired")).toEqual({ kind: "indexeddb", reserved: false });
});

it("prevents default on the intentional AbortError during the IndexedDB open probe", async () => {
  let defaultPrevented = false;
  const backing = new IDBFactory();
  const probeFactory = {
    open: (candidate: string, version?: number) => {
      if (candidate !== "probe-abort") {
        return version === undefined ? backing.open(candidate) : backing.open(candidate, version);
      }
      const request = new EventTarget() as IDBOpenDBRequest;
      queueMicrotask(() => {
        Object.defineProperty(request, "transaction", {
          configurable: true,
          value: {
            abort: () => {
              queueMicrotask(() => {
                const errorEvent = new Event("error", { cancelable: true });
                request.dispatchEvent(errorEvent);
                defaultPrevented = errorEvent.defaultPrevented;
              });
            },
          },
        });
        request.dispatchEvent(new Event("upgradeneeded"));
      });
      return request;
    },
  } as unknown as IDBFactory;

  autoStoreTestHooks.indexedDB = probeFactory;
  autoStoreTestHooks.opfsAvailable = async () => true;
  autoStoreTestHooks.opfsDatabaseExists = async () => false;

  expect(await resolveAutoStoreKind("probe-abort")).toEqual({ kind: "opfs", reserved: true });
  expect(defaultPrevented).toBe(true);
});
