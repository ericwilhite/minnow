/**
 * `deleteLegacyDatabase` beside open tabs of Minnow 0.x. Law: its contract in legacy-delete.ts, and
 * reference/versioning.mdx "Moving from 0.x with tabs open". Either the old store is gone, and no
 * old page ever starts an empty one, or it is unchanged and the error says that a tab has it open.
 */
import fc from "fast-check";
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { expect, it } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { createReach, LEGACY_DELETE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { sleep, until } from "../async.test-support.js";
import { classifyError } from "../owner/classify-error.js";
import { LegacyDatabaseInUseError } from "../storage-errors.js";
import { FakeLockRegistry } from "./fake-locks.js";
import {
  createLegacyStore,
  LegacyTab,
  type LegacyTabOptions,
  type LegacyWorld,
} from "./legacy-0x-tab.test-support.js";
import {
  deleteLegacyDatabase,
  type DeleteLegacyDatabaseOptions,
} from "../storage/legacy-delete.js";
import {
  chooseBackend,
  deleteDatabase,
  listDatabases,
  type StoragePlatform,
} from "../storage/select.js";
import { SimLocks } from "../storage/sim-disk.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

class SyncFiles {
  createSyncAccessHandle(): void {
    /* Capability only; the shim supplies the real handles. */
  }
}

const NAME = "my app/é";
const newWorld = (): LegacyWorld => ({
  registry: new FakeLockRegistry(),
  opfs: new MemoryOpfs(),
  indexedDb: new IDBFactory(),
});
const platformOf = (world: LegacyWorld): StoragePlatform => ({
  navigator: {
    storage: { getDirectory: async () => world.opfs.root },
    locks: world.registry.context(),
  },
  indexedDB: world.indexedDb,
  FileSystemFileHandle: SyncFiles,
});
const listed = async (world: LegacyWorld) =>
  (await listDatabases(platformOf(world))).map(({ name, legacy }) => ({ name, legacy }));

/** The row a 0.x tab was told is stored, or null when the store is not there. */
async function row(world: LegacyWorld, store: LegacyTabOptions["store"]): Promise<unknown> {
  if (store === "opfs") {
    const wal = world.opfs.readFileBytes("minnowdb/my%20app%2F%C3%A9/wal");
    return wal === undefined
      ? null
      : (JSON.parse(new TextDecoder().decode(wal)) as { row: string }).row;
  }
  return new Promise((resolve, reject) => {
    const request = world.indexedDb.open(NAME);
    request.onerror = () => {
      reject(request.error ?? new Error("Cannot open"));
    };
    request.onsuccess = () => {
      const database = request.result;
      const has = database.objectStoreNames.contains("blocks");
      const value = has ? database.transaction("blocks").objectStore("blocks").get("row") : null;
      database.close();
      if (value === null) resolve(null);
      else
        value.onsuccess = () => {
          resolve(value.result);
        };
    };
  });
}

/** Fails by name what would otherwise only run into the limit of its test. */
const soon = <T>(what: string, work: Promise<T>): Promise<T> =>
  Promise.race([
    work,
    sleep(3_000).then(() => {
      throw new Error(`${what} waits for the open tabs`);
    }),
  ]);

const outcome = (deletion: Promise<boolean>): Promise<unknown> =>
  deletion.catch((error: unknown) => error);

const tabs = fc.array(
  fc.record({
    steps: fc.boolean(),
    drainMs: fc.constantFrom<number | null>(0, 5, 40, null),
  }),
  { maxLength: 3 },
);

for (const seed of seedsFor("next-legacy-delete", [0xde10, 0xde11]))
  it(`beside any tabs of 0.x: the store is gone for good, or unchanged; seed ${String(seed)}`, async () => {
    const reach = createReach("legacy delete", LEGACY_DELETE_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom("opfs" as const, "indexeddb" as const),
        tabs,
        fc.boolean(),
        fc.boolean(),
        async (store, options, ask, another) => {
          reach.beginHistory();
          const world = newWorld();
          await createLegacyStore(world, store, NAME);
          const open = options.map((tab) => new LegacyTab(world, NAME, { store, ...tab }));
          await Promise.all(open.map(({ loaded }) => loaded));
          const request: DeleteLegacyDatabaseOptions = {
            openTabs: ask ? "ask" : "refuse",
            inUseTimeoutMs: ask ? 120 : 30,
          };
          const calls = [outcome(deleteLegacyDatabase(NAME, platformOf(world), request))];
          if (another) calls.push(outcome(deleteLegacyDatabase(NAME, platformOf(world), request)));
          const outcomes = await soon("The deletion", Promise.all(calls));
          const lets = open.every(
            ({ options: { drainMs, steps } }) => drainMs !== null && (steps || store !== "opfs"),
          );
          const deletes = open.length === 0 || (ask && lets);
          if (deletes) {
            expect(outcomes).toContain(true);
            expect(outcomes.every((result) => typeof result === "boolean")).toBe(true);
            reach.reach(open.length === 0 ? "no tab" : `${store} asked`);
          } else {
            for (const result of outcomes) {
              expect(result).toBeInstanceOf(LegacyDatabaseInUseError);
              expect(result).toMatchObject({ store });
            }
            // IndexedDB cannot take a version change back: with "ask", whoever opens it now waits.
            if (!ask || store === "opfs")
              expect(await soon("Opening the store", row(world, store))).toBe("stored");
            reach.reach(ask ? `${store} in use` : `${store} refused`);
          }
          // Refusing disturbs nobody.
          if (!ask) expect(open.map(({ asked }) => asked)).toEqual(open.map(() => 0));
          await sleep(60);
          for (const tab of open) if (tab.options.drainMs === null) tab.close();
          await Promise.all(open.map(({ loaded }) => loaded));
          for (const tab of open) tab.close();
          await sleep(5);
          // Nothing of a call that failed happens later, and no page began an empty store.
          expect(await row(world, store)).toBe(deletes ? null : "stored");
          expect(open.map(({ startedEmpty }) => startedEmpty)).toEqual(open.map(() => 0));
          const again = new LegacyTab(world, NAME, { store, steps: true, drainMs: 0 });
          await again.loaded;
          if (deletes && ask) expect(again.state).toBe("newer");
          else expect([again.state, again.startedEmpty]).toEqual(["open", deletes ? 1 : 0]);
          again.close();
        },
      ),
      { seed, numRuns: 60 },
    );
    reach.assertReached();
  }, 60_000);

it("the error can be retried, and says whether 0.x told which database is open", () => {
  expect(classifyError(new LegacyDatabaseInUseError("opfs", "app"))).toMatchObject({
    kind: "locked",
    retryable: true,
    mayHavePublished: false,
  });
  expect(new LegacyDatabaseInUseError("opfs", "app").message).toContain("has it open");
  expect(new LegacyDatabaseInUseError("indexeddb", "app").message).toContain("may have it open");
});

it.each(["opfs", "indexeddb"] as const)(
  "%s: after 'ask', 1.0 opens the name, does not list a 0.x database, and deleteDatabase() ends it",
  async (store) => {
    const world = newWorld();
    await createLegacyStore(world, store, NAME);
    expect(await listed(world)).toEqual([{ name: NAME, legacy: true }]);
    expect(await deleteLegacyDatabase(NAME, platformOf(world), { openTabs: "ask" })).toBe(true);
    expect(await listed(world)).toEqual([]);
    for (const openTabs of ["ask", "refuse"] as const)
      expect(await deleteLegacyDatabase(NAME, platformOf(world), { openTabs })).toBe(false);
    const { kind } = await chooseBackend(NAME, platformOf(world), new SimLocks());
    expect(kind).toBe("opfs");
    await deleteDatabase(NAME, platformOf(world));
    const old = new LegacyTab(world, NAME, { store, steps: true, drainMs: 0 });
    await old.loaded;
    expect([old.state, old.startedEmpty]).toEqual(["open", 1]);
    old.close();
  },
);

it("an engine over OPFS does not count as one over IndexedDB; one over another database does", async () => {
  const world = newWorld();
  await createLegacyStore(world, "indexeddb", NAME);
  const options = { steps: true, drainMs: 0 };
  const other = new LegacyTab(world, "other", { store: "opfs", ...options });
  await other.loaded;
  const foreign = new LegacyTab(world, "foreign", { store: "indexeddb", ...options });
  await foreign.loaded;
  const once = () => outcome(deleteLegacyDatabase(NAME, platformOf(world), { inUseTimeoutMs: 0 }));
  expect(await once()).toBeInstanceOf(LegacyDatabaseInUseError);
  foreign.close();
  await until(() => foreign.state === "closed");
  expect(await once()).toBe(true);
  expect(other.state).toBe("open");
  other.close();
});

it("a crash while the OPFS store is replaced leaves no page a store to open, and the next call ends it", async () => {
  const world = newWorld();
  await createLegacyStore(world, "opfs", NAME);
  world.opfs.setDeleteFault(() => {
    throw new DOMException("The tab is gone", "InvalidStateError");
  });
  await expect(deleteLegacyDatabase(NAME, platformOf(world), { openTabs: "ask" })).rejects.toThrow(
    "The tab is gone",
  );
  world.opfs.setDeleteFault(null);
  const old = new LegacyTab(world, NAME, { store: "opfs", steps: true, drainMs: 0 });
  await old.loaded;
  expect(old.state).toBe("newer");
  expect(await listed(world)).toEqual([]);
  expect(await deleteLegacyDatabase(NAME, platformOf(world), { openTabs: "ask" })).toBe(true);
  expect(await row(world, "opfs")).toBeNull();
});

it("files held without the lock (before 0.9.0) are a tab that has the store open", async () => {
  const world = newWorld();
  await createLegacyStore(world, "opfs", NAME);
  const directory = await (
    await world.opfs.root.getDirectoryHandle("minnowdb")
  ).getDirectoryHandle("my%20app%2F%C3%A9");
  const wal = await (
    (await directory.getFileHandle("wal")) as unknown as {
      createSyncAccessHandle(): Promise<{ close(): void }>;
    }
  ).createSyncAccessHandle();
  const error = await outcome(deleteLegacyDatabase(NAME, platformOf(world)));
  expect(error).toBeInstanceOf(LegacyDatabaseInUseError);
  expect((error as Error).cause).toMatchObject({ name: "NoModificationAllowedError" });
  wal.close();
  expect(await row(world, "opfs")).toBe("stored");
});

it("where a page cannot write files, 'ask' says so and changes nothing", async () => {
  const world = newWorld();
  await createLegacyStore(world, "opfs", NAME);
  const page = { ...platformOf(world), FileSystemFileHandle: { prototype: {} } };
  await expect(deleteLegacyDatabase(NAME, page, { openTabs: "ask" })).rejects.toThrow(
    "in a worker",
  );
  expect(await row(world, "opfs")).toBe("stored");
  expect(await deleteLegacyDatabase(NAME, page)).toBe(true);
});

it("options in the place of the platform are refused: they would do nothing", async () => {
  const misplaced = { openTabs: "ask" } as unknown as StoragePlatform;
  await expect(deleteLegacyDatabase(NAME, misplaced)).rejects.toThrow(
    new TypeError("openTabs is an option: pass options as the third argument, after globalThis"),
  );
  const waiting = { inUseTimeoutMs: 0 } as unknown as StoragePlatform;
  await expect(deleteDatabase(NAME, waiting)).rejects.toThrow(TypeError);
});

it("a database of that name that is not 0.x's is never changed", async () => {
  const world = newWorld();
  const own = await new Promise<IDBDatabase>((resolve, reject) => {
    const request = world.indexedDb.open(NAME, 3);
    request.onupgradeneeded = () => {
      request.result.createObjectStore("notes");
    };
    request.onsuccess = () => {
      resolve(request.result);
    };
    request.onerror = () => {
      reject(request.error ?? new Error("Cannot open"));
    };
  });
  own.close();
  for (const openTabs of ["ask", "refuse"] as const)
    expect(await deleteLegacyDatabase(NAME, platformOf(world), { openTabs })).toBe(false);
  await deleteDatabase(NAME, platformOf(world));
  expect(await world.indexedDb.databases()).toEqual([{ name: NAME, version: 3 }]);
});

it("a tab that keeps the IndexedDB store does not hold up deleteDatabase()", async () => {
  const world = newWorld();
  await createLegacyStore(world, "indexeddb", NAME);
  const old = new LegacyTab(world, NAME, { store: "indexeddb", steps: true, drainMs: null });
  await old.loaded;
  const ask = { openTabs: "ask", inUseTimeoutMs: 0 } as const;
  for (let call = 0; call < 2; call++)
    expect(await outcome(deleteLegacyDatabase(NAME, platformOf(world), ask))).toBeInstanceOf(
      LegacyDatabaseInUseError,
    );
  await deleteDatabase(NAME, platformOf(world));
  old.close();
  expect(await row(world, "indexeddb")).toBe("stored");
}, 10_000);
