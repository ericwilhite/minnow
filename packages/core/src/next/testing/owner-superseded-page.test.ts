/**
 * A page that a newer build leaves behind: they share no protocol, or it cannot read what the newer
 * one stored. Law: `whenSuperseded` and
 * `onSuperseded` in client-connect.ts, engine/workers.mdx "Different builds": it reloads by itself,
 * at most once a minute, and otherwise ends in one clear state.
 */
import { afterEach, beforeEach, expect, it } from "vitest";
import { sleep, until } from "../async.test-support.js";
import type { ClientConnectionOptions } from "../owner/client-connect.js";
import { ownerLockName, hostLockName, skewChannelName } from "../owner/election.js";
import { ENGINE_VERSION } from "../owner/engine-version.js";
import { SupersededError } from "../owner/errors.js";
import { PROTOCOL_VERSION } from "../owner/protocol.js";
import { claimReload, reloadNoteName, reloadTiming } from "../owner/superseded-page.js";
import { DURABLE_READER_VERSION } from "../durable-format.js";
import { xxHash32 } from "../hash/xxhash32.js";
import type { AcquireOptions } from "../storage/contract.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import { FullStorageWorld, deferred, type Tab } from "./full-storage.test-support.js";

const production = { ...reloadTiming };
let world: FullStorageWorld;
let tabs: Tab[];
let newerBuilds: NewerBuild[];
beforeEach(() => {
  newerBuilds = [];
  world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  tabs = [];
});
afterEach(async () => {
  Object.assign(reloadTiming, production);
  await Promise.allSettled([
    ...tabs.map(({ db }) => db.close()),
    ...newerBuilds.map((b) => b.close()),
  ]);
});

/** What outlives a reload, and the loads of the page. */
class Page extends EventTarget {
  readonly document = Object.assign(new EventTarget(), { visibilityState: "visible" });
  readonly notes = new Map<string, string>();
  reloads = 0;
  /** Whether no owner had the storage when the page reloaded last. */
  released: boolean | null = null;
  readonly sessionStorage = {
    getItem: (name: string) => this.notes.get(name) ?? null,
    setItem: (name: string, value: string) => void this.notes.set(name, value),
  };
  readonly location = {
    reload: () => {
      this.reloads++;
      this.released = !world.registry.query().held.some(({ name }) => name === ownerLockName("db"));
    },
  };
}

type Events = Array<{ readonly reloading: boolean }>;
function open(page: Page | null, events: Events, options: Partial<ClientConnectionOptions> = {}) {
  const tab = world.tab({
    announcements: true,
    lifecycleTarget: page as unknown as (Window & typeof globalThis) | null,
    onSuperseded: (event) => events.push(event),
    ...options,
  });
  tabs.push(tab);
  return tab;
}

/**
 * A tab of a build that shares no protocol with this one, as the others see it: it asks the owner
 * to make way, holds the host lock, and answers who owns the database.
 */
class NewerBuild {
  readonly #channel = new BroadcastChannel(skewChannelName("db"));
  readonly #left = deferred();
  readonly #lock: Promise<unknown>;
  readonly #versions = {
    engine: ENGINE_VERSION + 1,
    protocol: PROTOCOL_VERSION + 1,
    minProtocol: PROTOCOL_VERSION + 1,
  };

  constructor() {
    this.#channel.onmessage = ({ data }: MessageEvent<{ t: string }>) => {
      if (data.t === "whoOwns")
        this.#post({
          t: "owner",
          answer: true,
          build: "newer",
          ownerId: "newer",
          epoch: 9,
          broker: null,
        });
    };
    this.#lock = world.registry.context().request(hostLockName("db"), {}, () => this.#left.promise);
    this.#post({ t: "supersede" });
  }

  #post(message: object): void {
    this.#channel.postMessage({ ...message, ...this.#versions });
  }

  async close(): Promise<void> {
    this.#channel.close();
    this.#left.resolve();
    await this.#lock;
  }
}

function newer(): NewerBuild {
  const build = new NewerBuild();
  newerBuilds.push(build);
  return build;
}

async function filled(tab: Tab) {
  await tab.db.execute("CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY)");
  const live = tab.db.liveQuery("SELECT id FROM t");
  live.subscribe(() => undefined);
  await until(() => live.getSnapshot().status === "ready");
  return live;
}

it("reloads once its owner has let go; its live queries keep their rows until then", async () => {
  reloadTiming.staysMs = 700;
  world.wrap = (backend) => {
    const acquire = backend.acquire.bind(backend);
    return Object.assign(backend, {
      acquire: async (options?: AcquireOptions) => {
        const lease = await acquire(options);
        const release = lease.release.bind(lease);
        return Object.assign(lease, { release: () => sleep(100).then(release) });
      },
    });
  };
  const page = new Page();
  const events: Events = [];
  const old = open(page, events);
  const live = await filled(old);
  newer();
  await until(() => page.reloads === 1);
  expect(page.released).toBe(true);
  expect(events).toEqual([{ reloading: true }]);
  expect(live.getSnapshot().status).toBe("ready");
  expect(old.db.status).toBe("superseded");
  await expect(old.db.query("SELECT 1")).rejects.toBeInstanceOf(SupersededError);
  // The page stayed (its user kept it): the live query says so in the end.
  await until(() => live.getSnapshot().status === "error");
  expect(live.getSnapshot()).toMatchObject({ error: expect.any(SupersededError) as unknown });
  expect([page.reloads, events.length]).toEqual([1, 1]);
});

it("the old page comes back within the minute: it stays, superseded, also after a good start", async () => {
  const page = new Page();
  const events: Events = [];
  await open(page, events).db.ready();
  const next = newer();
  await until(() => page.reloads === 1);
  const second = open(page, events);
  await expect(second.db.ready()).rejects.toBeInstanceOf(SupersededError);
  expect(events).toEqual([{ reloading: true }, { reloading: false }]);
  // Alone, the old build starts well; that does not make a newer one a reason to reload again.
  await next.close();
  const third = open(page, events);
  const live = await filled(third);
  newer();
  await until(() => events.length === 3);
  await until(() => live.getSnapshot().status === "error");
  expect(events[2]).toEqual({ reloading: false });
  await sleep(50);
  expect(page.reloads).toBe(1);
});

/** Every root now needs a reader newer than this build, as a later build's upgrade leaves them. */
async function storeNewerFormat(store: "OPFS" | "IndexedDB") {
  const raise = (bytes: Uint8Array) => {
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    view.setUint32(16, DURABLE_READER_VERSION + 1, true);
    view.setUint32(bytes.length - 4, xxHash32(bytes, 0, 0, bytes.length - 4), true);
  };
  for (const slot of [0, 1]) {
    if (store === "OPFS") {
      const file = world.disk.open(`root-${String(slot)}`, true);
      const bytes = new Uint8Array(file.getSize());
      file.read(bytes, { at: 0 });
      if (bytes.length > 0) raise(bytes);
      file.write(bytes, { at: 0 });
      file.flush();
      file.close();
      continue;
    }
    const key = `slot-${String(slot)}`;
    const database = simIndexedDb(world.disk);
    await database.transaction(["roots"], "readwrite", "strict", (tx) => {
      const roots = tx.store("roots");
      roots.get(key, (value) => {
        if (value === undefined) return;
        const bytes = new Uint8Array((value as ArrayBuffer).slice(0));
        raise(bytes);
        roots.put(key, bytes.buffer);
      });
    });
    database.close();
  }
}

it.each(["OPFS", "IndexedDB"] as const)(
  "%s: a store in a newer format and no newer tab: one reload, then superseded",
  async (store) => {
    world = new FullStorageWorld({ store, durability: "strict" });
    const page = new Page();
    const events: Events = [];
    const writer = open(null, []);
    await filled(writer);
    await writer.db.close();
    await storeNewerFormat(store);
    for (const reloading of [true, false]) {
      const old = open(page, events);
      const refusal: unknown = await old.db.ready().catch((error: unknown) => error);
      expect(refusal).toBeInstanceOf(SupersededError);
      expect(refusal).toMatchObject({
        reason: "storedFormat",
        cause: { code: "MINNOW_FORMAT_UNSUPPORTED", writtenBy: "newer" },
      });
      expect(old.db.status).toBe("superseded");
      expect(events.at(-1)).toEqual({ reloading });
      expect(old.starts).toBe(1);
      await until(() => page.reloads === 1);
    }
    expect(events.length).toBe(2);
  },
);

const noNotes = (): Page => Object.assign(new Page(), { sessionStorage: null });
it.each<[string, () => Page | null, Partial<ClientConnectionOptions>]>([
  ["whenSuperseded: prompt", () => new Page(), { whenSuperseded: "prompt" }],
  ["outside a page", () => null, {}],
  ["a page that cannot keep a note", noNotes, {}],
])("%s: nothing reloads, and the app is told", async (_, make, options) => {
  const page = make();
  const events: Events = [];
  const old = open(page, events, options);
  const live = await filled(old);
  newer();
  await until(() => events.length === 1 && live.getSnapshot().status === "error");
  expect(events).toEqual([{ reloading: false }]);
  await sleep(50);
  expect(page?.reloads ?? 0).toBe(0);
});

it("the note counts for a minute, for its database, whatever the clock does", () => {
  const page = new Page();
  const start = 1_000_000_000;
  expect(claimReload(page, "db", start)).toBe(true);
  expect(claimReload(page, "other", start)).toBe(true);
  expect(claimReload(page, "db", start + 59_999)).toBe(false);
  expect(claimReload(page, "db", start - 59_999)).toBe(false);
  expect(claimReload(page, "db", start + 60_000)).toBe(true);
  // A clock set back by a day does not end reloads for a day.
  expect(claimReload(page, "db", start - 86_400_000)).toBe(true);
  expect(reloadNoteName("db")).toBe("minnow:superseded-reload:db");
});
