/**
 * An open tab of an app on Minnow 0.x, as far as another build can tell: the locks it holds, the
 * messages and events it reacts to, and what it does when it loads again. Read from the source of
 * 0.20.1 (storage/opfs/store.ts, storage/indexeddb.ts, engine/owner-presence.ts), and compared with
 * its published build in a browser.
 */
import type { MemoryOpfs } from "../../testing/opfs-shim.js";
import { sleep } from "../async.test-support.js";
import type { FakeLockContext, FakeLockRegistry } from "./fake-locks.js";
import { encodeLegacySegment } from "../storage/select.js";

export interface LegacyWorld {
  readonly registry: FakeLockRegistry;
  readonly opfs: MemoryOpfs;
  readonly indexedDb: IDBFactory;
}

export interface LegacyTabOptions {
  readonly store: "opfs" | "indexeddb";
  /** From 0.19.0: the tab lets go when a newer layout asks for the OPFS store. */
  readonly steps: boolean;
  /** How long it needs to finish what it accepted. Null: it never lets go. */
  readonly drainMs: number | null;
}

const OPFS_LAYOUT = 13;
const IDB_VERSION = 8;
const IDB_STORES = ["catalog", "manifests", "blocks"];
const text = (value: object) => new TextEncoder().encode(JSON.stringify(value));

/** A 0.x store with a row that a tab was told is stored. */
export async function createLegacyStore(
  world: LegacyWorld,
  store: "opfs" | "indexeddb",
  name: string,
): Promise<void> {
  if (store === "opfs") {
    const prefix = `minnowdb/${encodeLegacySegment(name)}`;
    world.opfs.writeFileBytes(`${prefix}/format.json`, text({ formatVersion: OPFS_LAYOUT }));
    world.opfs.writeFileBytes(`${prefix}/wal`, text({ row: "stored" }));
    world.opfs.writeFileBytes(`${prefix}/extents/1`, new Uint8Array(8));
    return;
  }
  const database = await openIdb(world.indexedDb, name);
  const tx = database.transaction("blocks", "readwrite");
  tx.objectStore("blocks").put("stored", "row");
  await new Promise((resolve) => (tx.oncomplete = resolve));
  database.close();
}

function openIdb(factory: IDBFactory, name: string, created?: () => void): Promise<IDBDatabase> {
  return new Promise((resolve, reject) => {
    const request = factory.open(name, IDB_VERSION);
    request.onupgradeneeded = () => {
      created?.();
      for (const store of IDB_STORES) request.result.createObjectStore(store);
    };
    request.onsuccess = () => {
      resolve(request.result);
    };
    request.onerror = () => {
      reject(request.error ?? new Error("Cannot open"));
    };
  });
}

export class LegacyTab {
  /** "newer": it found the store of a newer build, and does nothing any more. */
  state: "loading" | "open" | "newer" | "closed" = "loading";
  /** How often it was asked to let go. */
  asked = 0;
  reloads = 0;
  /** It found no store and began an empty one: what its user writes from here is lost. */
  startedEmpty = 0;
  loaded: Promise<void>;
  readonly #locks: FakeLockContext;
  #release: () => void = () => undefined;

  constructor(
    readonly world: LegacyWorld,
    readonly name: string,
    readonly options: LegacyTabOptions,
  ) {
    this.#locks = world.registry.context();
    this.loaded = this.#load();
  }

  async #load(): Promise<void> {
    this.state = "loading";
    const releases: Array<() => void> = [];
    this.#release = () => {
      for (const release of releases.splice(0).reverse()) release();
    };
    const hold = (name: string, mode: "exclusive" | "shared") =>
      new Promise<void>((granted, reject) => {
        this.#locks
          .request(
            name,
            { mode },
            () =>
              new Promise<void>((release) => {
                releases.push(release);
                granted();
              }),
          )
          .catch(reject);
      });
    await hold(`minnowdb-owner:${Math.random().toString(16).slice(2)}`, "exclusive");
    if (this.options.store === "opfs") {
      await hold(`minnowdb-opfs-connections:${this.name}`, "shared");
      const path = `minnowdb/${encodeLegacySegment(this.name)}/format.json`;
      const marker = this.world.opfs.readFileBytes(path);
      if (marker === undefined) {
        this.startedEmpty++;
        this.world.opfs.writeFileBytes(path, text({ formatVersion: OPFS_LAYOUT }));
      } else {
        const { formatVersion } = JSON.parse(new TextDecoder().decode(marker)) as {
          formatVersion: number;
        };
        if (formatVersion > OPFS_LAYOUT) {
          this.#end("newer");
          return;
        }
      }
      const channel = new BroadcastChannel(`minnowdb-store:${this.name}`);
      channel.onmessage = ({ data }: MessageEvent<{ kind: string; layout: number }>) => {
        if (data.kind === "upgrade" && data.layout > OPFS_LAYOUT) this.#asked();
      };
      releases.push(() => {
        channel.close();
      });
    } else {
      try {
        const database = await openIdb(this.world.indexedDb, this.name, () => this.startedEmpty++);
        database.onversionchange = () => {
          this.#asked();
        };
        releases.push(() => {
          database.close();
        });
      } catch (error) {
        if ((error as Error).name !== "VersionError") throw error;
        this.#end("newer");
        return;
      }
    }
    this.state = "open";
  }

  /** Finishes its work, closes and reloads, once. */
  #asked(): void {
    this.asked++;
    const { drainMs, steps, store } = this.options;
    if (this.asked > 1 || drainMs === null || (store === "opfs" && !steps)) return;
    void sleep(drainMs).then(() => {
      if (this.state !== "open") return;
      this.#release();
      this.reloads++;
      this.loaded = this.#load();
    });
  }

  #end(state: "newer" | "closed"): void {
    this.#release();
    this.state = state;
  }

  /** Its user closes it. */
  close(): void {
    this.#end("closed");
    this.#locks.kill();
  }
}
