/**
 * `openIndexedDb` (idb-like.ts) initializes only a database that did not exist (version 0, no
 * object stores) and opens only the exact native layout. Every other existing database is
 * refused, typed, without changing its version, stores or records: another application's
 * version-1 database, a same-version database with extra or missing stores, an older native
 * development schema (not a supported predecessor, AGENTS.md), and one created by a racing
 * writer between the read-only preflight and the versioned open.
 */
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { describe, expect, it } from "vitest";
import { DurableFormatError } from "../durable-format.js";
import { StoreCorruptionError } from "../storage-errors.js";
import { IDB_STORES, IDB_VERSION, idbLayout, openIndexedDb } from "./idb-like.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

const NAME = "minnow-core:app";

async function create(
  factory: IDBFactory,
  version: number,
  stores: readonly string[],
): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const request = factory.open(NAME, version);
    request.onupgradeneeded = () => {
      for (const store of stores)
        request.result.createObjectStore(store).put(`kept in ${store}`, "record");
    };
    request.onsuccess = () => {
      request.result.close();
      resolve();
    };
    request.onerror = () => reject(request.error ?? new Error("Cannot create the fixture"));
  });
}

/** Version, stores and every record: what a refusal must leave exactly as it was. */
async function image(factory: IDBFactory): Promise<string> {
  const db = await new Promise<IDBDatabase>((resolve, reject) => {
    const request = factory.open(NAME);
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error ?? new Error("Cannot open the fixture"));
  });
  try {
    const stores = Array.from(db.objectStoreNames).sort();
    const records =
      stores.length === 0
        ? []
        : await new Promise<unknown[]>((resolve, reject) => {
            const tx = db.transaction(stores, "readonly");
            const reads = stores.map((store) => tx.objectStore(store).getAll());
            tx.oncomplete = () => resolve(reads.map((read): unknown => read.result));
            tx.onabort = () => reject(tx.error ?? new Error("Cannot read the fixture"));
          });
    return JSON.stringify({ version: db.version, stores, records });
  } finally {
    db.close();
  }
}

describe("openIndexedDb adopts nothing it did not create", () => {
  const cases: ReadonlyArray<{
    readonly what: string;
    readonly version: number;
    readonly stores: readonly string[];
    readonly error: typeof StoreCorruptionError | typeof DurableFormatError;
    readonly message: RegExp;
  }> = [
    {
      what: "another application's version-1 database",
      version: 1,
      stores: ["unrelated"],
      error: StoreCorruptionError,
      message: /unrecognized object stores/,
    },
    {
      what: "an empty version-1 database",
      version: 1,
      stores: [],
      error: StoreCorruptionError,
      message: /no object stores/,
    },
    {
      what: "an older native development schema",
      version: IDB_VERSION - 1,
      stores: IDB_STORES,
      error: DurableFormatError,
      message: /native schema version 1/,
    },
    {
      what: "a same-version database with an unexpected extra store",
      version: IDB_VERSION,
      stores: [...IDB_STORES, "extra"],
      error: StoreCorruptionError,
      message: /unrecognized object stores/,
    },
    {
      what: "a same-version database missing a native store",
      version: IDB_VERSION,
      stores: IDB_STORES.filter((store) => store !== "spill-index"),
      error: StoreCorruptionError,
      message: /unrecognized object stores/,
    },
    {
      what: "a same-version database holding only unrelated stores",
      version: IDB_VERSION,
      stores: ["unrelated"],
      error: StoreCorruptionError,
      message: /unrecognized object stores/,
    },
  ];
  for (const { what, version, stores, error, message } of cases)
    it(`refuses ${what} without changing it`, async () => {
      const factory = new IDBFactory();
      await create(factory, version, stores);
      const before = await image(factory);
      const refusal = await openIndexedDb(factory, NAME).then(
        (db) => {
          db.close();
          throw new Error("opened");
        },
        (reason: unknown) => reason,
      );
      expect(refusal).toBeInstanceOf(error);
      expect((refusal as Error).message).toMatch(message);
      expect(await image(factory)).toBe(before);
      expect(await factory.databases()).toEqual([{ name: NAME, version }]);
    });

  it("refuses a database another application creates between the preflight and the versioned open", async () => {
    for (const version of [1, IDB_VERSION]) {
      const inner = new IDBFactory();
      let raced = false;
      // The racing writer's open is queued before ours: our versioned open finds its database.
      const factory = {
        open(databaseName: string, target?: number) {
          if (target === IDB_VERSION && !raced) {
            raced = true;
            const other = inner.open(databaseName, version);
            other.onupgradeneeded = () => {
              other.result.createObjectStore("unrelated").put("kept", "record");
            };
            other.onsuccess = () => other.result.close();
          }
          return inner.open(databaseName, target);
        },
        databases: () => inner.databases(),
      } as IDBFactory;
      await expect(openIndexedDb(factory, NAME)).rejects.toBeInstanceOf(StoreCorruptionError);
      expect(raced).toBe(true);
      expect(await image(inner)).toBe(
        JSON.stringify({ version, stores: ["unrelated"], records: [["kept"]] }),
      );
    }
  });

  it("creates a missing database at the native schema and reopens it", async () => {
    const factory = new IDBFactory();
    const db = await openIndexedDb(factory, NAME);
    db.close();
    const again = await openIndexedDb(factory, NAME);
    again.close();
    expect(await factory.databases()).toEqual([{ name: NAME, version: IDB_VERSION }]);
    const created = JSON.parse(await image(factory)) as { stores: string[] };
    expect(idbLayout(created.stores)).toBe("native");
  });

  it("classifies layouts by their exact stores", () => {
    expect(idbLayout([])).toBe("empty");
    expect(idbLayout([...IDB_STORES].reverse())).toBe("native");
    expect(idbLayout(["catalog", "manifests", "blocks"])).toBe("legacy");
    expect(idbLayout(["catalog", "manifests", "blocks", "segments", "meta"])).toBe("legacy");
    expect(idbLayout([...IDB_STORES, "extra"])).toBe("unknown");
    expect(idbLayout(IDB_STORES.slice(1))).toBe("unknown");
    expect(idbLayout(["catalog", "blocks"])).toBe("unknown");
  });
});
