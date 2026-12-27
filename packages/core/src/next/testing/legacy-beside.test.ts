/* eslint-disable no-restricted-imports -- Reads the stores that released 0.x packages wrote. */
/**
 * Law: storage/select.ts "Order": 0.x data counts only while the database has no 1.0 store. A tab
 * that still runs 0.x makes a store beside a 1.0 one; 1.0 then opens its own, and never touches the
 * other. A 1.0 store exists from its first root on: a creation that ended before it hides no data.
 */
import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { expect, it } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { createReach, LEGACY_BESIDE_REACH } from "../../testing/reach.js";
import { MinnowDatabase } from "../owner/database.js";
import {
  hydrateLegacyIdb,
  hydrateLegacyOpfs,
  type LegacyIdbFixture,
  type LegacyOpfsFixture,
} from "../storage/legacy-0x-fixtures.test-support.js";
import { FakeLockRegistry } from "./fake-locks.js";
import { openIndexedDb } from "../storage/idb-like.js";
import { deleteLegacyDatabase } from "../storage/legacy-delete.js";
import { chooseBackend, LegacyDataError, type StoragePlatform } from "../storage/select.js";
import { SimLocks } from "../storage/sim-disk.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;
type Store = "opfs" | "indexeddb";
const written = JSON.parse(
  gunzipSync(
    readFileSync(
      new URL("../../../format-fixtures/legacy-0x/released-writers.json.gz", import.meta.url),
    ),
  ).toString("utf8"),
) as {
  readonly indexedDb: Readonly<Record<string, LegacyIdbFixture>>;
  readonly opfs: Readonly<Record<string, LegacyOpfsFixture>>;
};
const last = <T>(byVersion: Readonly<Record<string, T>>): T => {
  const fixture = Object.values(byVersion).at(-1);
  if (fixture === undefined) throw new Error("No store of a released 0.x");
  return fixture;
};

/** The storage of one browser, where 1.0 uses `store`. */
class Browser {
  readonly opfs = new MemoryOpfs();
  readonly factory = new IDBFactory();
  readonly platform: StoragePlatform;

  constructor(readonly store: Store) {
    this.platform = {
      indexedDB: this.factory,
      navigator: {
        locks: new FakeLockRegistry().context(),
        ...(store === "opfs" ? { storage: { getDirectory: async () => this.opfs.root } } : {}),
      },
      FileSystemFileHandle: { prototype: { createSyncAccessHandle: null } },
    };
  }

  /** As the owner worker opens it. */
  async open(): Promise<MinnowDatabase> {
    const { backend } = await chooseBackend("db", this.platform, new SimLocks());
    return MinnowDatabase.open({ backend, memoryLimitBytes: 32 * 1024 * 1024 });
  }

  /** What a tab that still runs 0.x makes. */
  async oldTab(store: Store): Promise<void> {
    if (store === "indexeddb") await hydrateLegacyIdb(this.factory, "db", last(written.indexedDb));
    else
      await hydrateLegacyOpfs(
        (path, bytes) => {
          this.opfs.writeFileBytes(path, bytes);
        },
        "db",
        last(written.opfs),
      );
  }

  /** Everything 0.x stored. */
  async old(): Promise<unknown> {
    const files = [];
    for await (const [path, bytes] of tree(this.opfs.root))
      if (path.startsWith("/minnowdb/")) files.push([path, bytes]);
    const infos = await this.factory.databases();
    if (!infos.some(({ name }) => name === "db")) return files;
    const db = await opened(this.factory.open("db"));
    const stores = Array.from(db.objectStoreNames);
    const tx = db.transaction(stores, "readonly");
    const records = await Promise.all(
      stores.map(async (name) => [name, await opened(tx.objectStore(name).getAll())]),
    );
    db.close();
    return [files, db.version, records];
  }

  /** The files as a killed process leaves them: nothing holds them any more. */
  async killed(): Promise<Browser> {
    const next = new Browser(this.store);
    for await (const [path, bytes] of tree(this.opfs.root))
      next.opfs.writeFileBytes(path.slice(1), bytes);
    return next;
  }
}

const opened = <T>(request: IDBRequest<T>): Promise<T> =>
  new Promise((resolve, reject) => {
    request.onsuccess = () => {
      resolve(request.result);
    };
    request.onerror = () => {
      reject(request.error ?? new Error("The request failed"));
    };
  });

async function* tree(
  directory: FileSystemDirectoryHandle,
  prefix = "",
): AsyncGenerator<readonly [string, Uint8Array]> {
  for await (const [name, handle] of directory.entries()) {
    const path = `${prefix}/${name}`;
    if (handle.kind === "directory") yield* tree(handle as FileSystemDirectoryHandle, path);
    else
      yield [
        path,
        new Uint8Array(await (await (handle as FileSystemFileHandle).getFile()).arrayBuffer()),
      ];
  }
}

const both = ["opfs", "indexeddb"] as const;
it.each(both.flatMap((store) => both.map((old) => [store, old] as const)))(
  "a 1.0 store over %s opens beside a later 0.x store in %s, and goes on",
  async (store, old) => {
    const browser = new Browser(store);
    let db = await browser.open();
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
    await db.execute("INSERT INTO t VALUES (1)");
    const snapshot = await db.exportSnapshot();
    await db.close();
    await browser.oldTab(old);
    const before = await browser.old();
    for (const id of [2, 3]) {
      db = await browser.open();
      await db.execute("INSERT INTO t VALUES ($1)", [id]);
      await db.close();
    }
    db = await browser.open();
    expect((await db.query("SELECT id FROM t ORDER BY id")).rows()).toEqual([
      { id: 1 },
      { id: 2 },
      { id: 3 },
    ]);
    await db.importSnapshot(snapshot);
    await db.close();
    db = await browser.open();
    expect((await db.query("SELECT id FROM t")).rows()).toEqual([{ id: 1 }]);
    await db.close();
    expect(await browser.old()).toEqual(before);
  },
);

/**
 * After a creation that ended early and a 0.x store of the same name: 1.0 opens its store if it has
 * one, else it refuses and changes nothing. Without the 0.x store it opens in both cases.
 */
async function endsWell(browser: Browser): Promise<"opened" | "refused"> {
  await browser.oldTab(browser.store);
  const before = await browser.old();
  const db = await browser.open().catch((error: unknown) => error);
  const refused = !(db instanceof MinnowDatabase);
  if (refused) expect(db).toBeInstanceOf(LegacyDataError);
  else await db.close();
  expect(await browser.old()).toEqual(before);
  if (refused) await deleteLegacyDatabase("db", browser.platform);
  const again = await browser.open();
  await again.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  await again.close();
  return refused ? "refused" : "opened";
}

it("a crash at any write while 1.0 creates its OPFS store: opened from the first root on", async () => {
  const reach = createReach("legacy beside", LEGACY_BESIDE_REACH);
  const outcomes: string[] = [];
  for (let crashAt = 0, whole = false; !whole; crashAt++) {
    const browser = new Browser("opfs");
    let writes = 0;
    browser.opfs.setWriteFault(() => {
      if (writes++ >= crashAt) throw new Error("the process is gone");
    });
    // Its handles go with the process: a whole creation is closed here, a failed one closed them.
    const db = await browser.open().catch(() => null);
    whole = writes <= crashAt;
    await db?.close().catch(() => undefined);
    const outcome = await endsWell(await browser.killed());
    outcomes.push(outcome);
    reach.beginHistory();
    reach.reach(outcome);
  }
  expect(outcomes, "once there is a root there always is one").toEqual(
    [...outcomes].sort().reverse(),
  );
  reach.assertReached();
});

it("an IndexedDB store without a root is none yet", async () => {
  const browser = new Browser("indexeddb");
  const name = "minnow-core:db";
  (await openIndexedDb(browser.factory, name)).close();
  expect(await endsWell(browser)).toBe("refused");
});

it("a 0.x store that waits for a version change does not hold up a 1.0 store", async () => {
  for (const store of both) {
    const browser = new Browser(store);
    await (await browser.open()).close();
    await browser.oldTab("indexeddb");
    // An old tab keeps its connection, so the deletion waits, and every later open behind it.
    const old = await opened(browser.factory.open("db"));
    const deletion = opened(browser.factory.deleteDatabase("db"));
    const started = performance.now();
    await (await browser.open()).close();
    expect(performance.now() - started).toBeLessThan(5_000);
    old.close();
    await deletion;
  }
});
