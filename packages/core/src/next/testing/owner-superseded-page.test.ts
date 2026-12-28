/**
 * A page that a newer build leaves behind: they share no protocol, or it cannot read what the newer
 * one stored. Law: `whenSuperseded` and
 * `onSuperseded` in client-connect.ts, engine/workers.mdx "Different builds": it reloads by itself,
 * at most once a minute, and otherwise ends in one clear state.
 */
import { afterEach, beforeEach, expect, it } from "vitest";
import { sleep, until } from "../async.test-support.js";
import {
  BROKER_PROTOCOL,
  ownerLockName,
  hostLockName,
  skewChannelName,
} from "../owner/election.js";
import { ENGINE_VERSION } from "../owner/engine-version.js";
import { OwnerUnreachableError, SupersededError } from "../owner/errors.js";
import { PROTOCOL_VERSION } from "../owner/protocol.js";
import { reloadNoteName, reloadTiming } from "../owner/superseded-page.js";
import { DURABLE_READER_VERSION } from "../durable-format.js";
import { xxHash32 } from "../hash/xxhash32.js";
import type { AcquireOptions } from "../storage/contract.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import {
  FullStorageWorld,
  deferred,
  type Tab,
  type TabOptions,
} from "./full-storage.test-support.js";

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
  readonly navigator = { onLine: true, serviceWorker: { controller: null as object | null } };
  reloads = 0;
  /** Whether no owner had the storage when the page reloaded last. */
  released: boolean | null = null;
  readonly sessionStorage = {
    getItem: (name: string) => this.notes.get(name) ?? null,
    setItem: (name: string, value: string) => void this.notes.set(name, value),
  };
  readonly location = {
    reload: () => {
      // As in a browser: the page's running code ends first.
      setTimeout(() => this.reloads++, 0);
      this.released = !world.registry.query().held.some(({ name }) => name === ownerLockName("db"));
    },
  };
}

type Events = Array<{ readonly reloading: boolean }>;
function open(page: Page | null, events: Events, options: TabOptions = {}) {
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
  expect(page.reloads).toBe(1);
  expect(events).toEqual([{ reloading: true }, { reloading: false }]);
});

it("a page that hosts stays until its owner has ended another tab's transaction", async () => {
  const page = new Page();
  const events: Events = [];
  const old = open(page, events);
  await filled(old);
  const [begun, go] = [deferred(), deferred()];
  const transaction = open(null, []).db.transaction(async (tx) => {
    await tx.execute("INSERT INTO t VALUES (1)");
    begun.resolve();
    await go.promise;
    await tx.execute("INSERT INTO t VALUES (2)");
  });
  await begun.promise;
  newer();
  await until(() => old.hosts[0]?.server.successor !== null);
  await sleep(100);
  expect([page.reloads, events]).toEqual([0, []]);
  go.resolve();
  await transaction;
  await until(() => page.reloads === 1);
  expect(page.released).toBe(true);
});

it("a live query opened afterwards says so in its snapshot; it never throws", async () => {
  reloadTiming.staysMs = 300;
  for (const whenSuperseded of ["prompt", "reload"] as const) {
    const old = open(new Page(), [], { whenSuperseded });
    await old.db.ready();
    const next = newer();
    await until(() => old.db.status === "superseded");
    const live = old.db.liveQuery("SELECT 1");
    const stop = live.subscribe(() => undefined);
    // The page that is to reload shows no error on its way out.
    if (whenSuperseded === "reload") {
      await sleep(50);
      expect(live.getSnapshot().status).toBe("loading");
    }
    await until(() => live.getSnapshot().status === "error");
    expect(live.getSnapshot()).toMatchObject({
      error: { code: "MINNOW_SUPERSEDED", reason: "protocol", effect: "none" },
    });
    stop();
    await next.close();
  }
});

it.each<[string, (db: Tab["db"]) => Promise<unknown>]>([
  ["query()", (db) => db.query("SELECT 1")],
  ["ready()", (db) => db.ready()],
])("an app that calls %s again at once, each time, does not stop the reload", async (_, call) => {
  const page = new Page();
  const superseded = deferred();
  const old = open(page, [], {
    onStatusChange: (status) => {
      if (status === "superseded") superseded.resolve();
    },
  });
  await old.db.ready();
  newer();
  await superseded.promise;
  let failures = 0;
  // Without a turn for the page's other work this would run to its end first.
  while (page.reloads === 0 && failures < 50_000) await call(old.db).catch(() => failures++);
  expect(page.reloads).toBe(1);
  expect(failures).toBeLessThan(1_000);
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
it.each<[string, () => Page | null, TabOptions]>([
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

it("the note counts for a minute, for its database, whatever the clock does", async () => {
  const minute = reloadTiming.intervalMs;
  expect(minute).toBe(60_000);
  const build = newer();
  // How long ago the page reloaded, by its clock, and whether it reloads now.
  for (const [ago, reloads] of [
    [minute - 5_000, 0],
    [5_000 - minute, 0],
    [minute, 1],
    // A clock set back by a day does not end reloads for a day.
    [-86_400_000, 1],
  ] as const) {
    const page = new Page();
    page.notes.set(reloadNoteName("other"), String(Date.now()));
    page.notes.set(reloadNoteName("db"), String(Date.now() - ago));
    await expect(open(page, []).db.ready()).rejects.toBeInstanceOf(SupersededError);
    await sleep(20);
    expect(page.reloads, String(ago)).toBe(reloads);
  }
  await build.close();
});

it("after the minute it reloads once more, then when the newer build has let go", async () => {
  reloadTiming.intervalMs = 400;
  const page = new Page();
  const load = async (): Promise<Events> => {
    const events: Events = [];
    await expect(open(page, events).db.ready()).rejects.toBeInstanceOf(SupersededError);
    return events;
  };
  const next = newer();
  await load();
  await until(() => page.reloads === 1);
  const second = await load();
  expect(second).toEqual([{ reloading: false }]);
  await until(() => page.reloads === 2);
  expect(second).toEqual([{ reloading: false }, { reloading: true }]);
  const third = await load();
  await sleep(900);
  expect(third).toEqual([{ reloading: false }]);
  expect(page.reloads).toBe(2);
  await next.close();
  await until(() => page.reloads === 3);
  // This load of the old build has the database to itself.
  await open(page, []).db.ready();
});

it("within the minute it reloads when the newer build has let go, not when a further tab of it hosts", async () => {
  reloadTiming.settlesMs = 200;
  const page = new Page();
  const events: Events = [];
  await open(page, events).db.ready();
  const next = newer();
  await until(() => page.reloads === 1);
  await expect(open(page, events).db.ready()).rejects.toBeInstanceOf(SupersededError);
  const further = newer();
  await next.close();
  await sleep(600);
  expect(page.reloads).toBe(1);
  await further.close();
  await until(() => page.reloads === 2);
  expect(events).toEqual([{ reloading: true }, { reloading: false }, { reloading: true }]);
  await open(page, []).db.ready();
});

it("its last call before the reload still ends", async () => {
  const page = new Page();
  const old = open(page, []);
  await old.db.ready();
  newer();
  await until(() => old.db.status === "superseded");
  let ended = false;
  void old.db.execute("SELECT 1").catch(() => (ended = true));
  for (let turn = 0; turn < 50; turn++) await Promise.resolve();
  expect(ended).toBe(true);
});

it("a closed client reloads nothing later", async () => {
  reloadTiming.intervalMs = 200;
  const page = new Page();
  page.notes.set(reloadNoteName("db"), String(Date.now()));
  newer();
  const old = open(page, []);
  await expect(old.db.ready()).rejects.toBeInstanceOf(SupersededError);
  await old.db.close();
  await sleep(400);
  expect(page.reloads).toBe(0);
});

it("offline it waits for the network, unless a service worker answers the reload", async () => {
  const page = new Page();
  page.navigator.onLine = false;
  const events: Events = [];
  const old = open(page, events);
  const live = await filled(old);
  const next = newer();
  await until(() => old.db.status === "superseded");
  await sleep(100);
  expect([page.reloads, live.getSnapshot().status]).toEqual([0, "ready"]);
  expect(events).toEqual([{ reloading: true }]);
  page.navigator.onLine = true;
  page.dispatchEvent(new Event("online"));
  await until(() => page.reloads === 1);
  await next.close();

  const cached = new Page();
  Object.assign(cached.navigator, { onLine: false, serviceWorker: { controller: {} } });
  await open(cached, []).db.ready();
  newer();
  await until(() => cached.reloads === 1);
});

/** A tab of the next build with work, which then hosts. */
async function hostedByNewer(): Promise<Tab> {
  const engine = ENGINE_VERSION + 1;
  const tab = open(null, [], { protocolOptions: { engine }, settings: { engine } });
  await tab.db.execute("INSERT INTO t VALUES (7)");
  expect(tab.starts).toBe(1);
  return tab;
}

it("its worker file is gone when it has to host again: it reloads", async () => {
  const page = new Page();
  const events: Events = [];
  const old = open(page, events);
  const live = await filled(old);
  old.unloaded = true;
  const next = await hostedByNewer();
  await until(() => live.getSnapshot().rows.length === 1);
  await next.db.close();
  await expect(old.db.query("SELECT 1")).rejects.toMatchObject({
    code: "MINNOW_SUPERSEDED",
    reason: "workerUnavailable",
    effect: "none",
  });
  await until(() => page.reloads === 1);
  expect(events).toEqual([{ reloading: true }]);
  expect(live.getSnapshot().status).toBe("ready");
  expect(old.starts).toBe(4);
});

it("a file that is back at the next try, or another tab that has its own, needs no reload", async () => {
  const page = new Page();
  const old = open(page, []);
  await filled(old);
  old.unloaded = true;
  const other = open(null, []);
  await other.db.ready();
  await (await hostedByNewer()).db.close();
  expect((await old.db.query("SELECT id FROM t")).rows()).toEqual([{ id: 7 }]);
  expect(other.starts).toBe(1);
  await other.db.close();
  const starts = old.starts;
  const read = old.db.query("SELECT id FROM t");
  await until(() => old.starts > starts);
  old.unloaded = false;
  expect((await read).rows()).toEqual([{ id: 7 }]);
  expect(old.starts).toBe(starts + 2);
  expect(page.reloads).toBe(0);
});

it("a worker file that never loaded fails the calls soon, and is tried again by a later one", async () => {
  const page = new Page();
  const failures: unknown[] = [];
  const tab = open(page, [], { onUnreachable: (error) => failures.push(error) });
  tab.unloaded = true;
  const started = performance.now();
  await expect(tab.db.query("SELECT 1")).rejects.toMatchObject({
    code: "MINNOW_OWNER_UNREACHABLE",
    effect: "none",
    message: expect.stringContaining("could not be loaded") as unknown,
  });
  expect(performance.now() - started).toBeLessThan(5_000);
  expect([failures.length, tab.starts, page.reloads]).toEqual([1, 3, 0]);
  expect(failures[0]).toBeInstanceOf(OwnerUnreachableError);
  // Calls without a pause start no worker each.
  for (let i = 0; i < 50; i++) await tab.db.query("SELECT 1").catch(() => undefined);
  expect(tab.starts).toBeLessThanOrEqual(4);
  tab.unloaded = false;
  for (let tries = 0; tries < 100 && tab.db.status !== "ready"; tries++) {
    await tab.db.query("SELECT 1").catch(() => undefined);
    await sleep(100);
  }
  expect((await tab.db.query("SELECT 1 AS one")).rows()).toEqual([{ one: 1 }]);
});

it.each([
  ["newer", { protocol: PROTOCOL_VERSION + 1, minProtocol: PROTOCOL_VERSION + 1 }],
  ["older", { protocol: PROTOCOL_VERSION - 1, minProtocol: PROTOCOL_VERSION - 1 }],
])(
  "a page %s than the worker file it gets: one start, one reload, then the error",
  async (_, protocolOptions) => {
    const page = new Page();
    for (const reloading of [true, false]) {
      const events: Events = [];
      const tab = open(page, events, { protocolOptions });
      await expect(tab.db.ready()).rejects.toMatchObject({ reason: "workerUnavailable" });
      expect(events).toEqual([{ reloading }]);
      await until(() => page.reloads === 1);
      expect(tab.starts).toBe(1);
      // It keeps the database from nobody.
      await until(
        () => !world.registry.query().held.some(({ name }) => name === hostLockName("db")),
      );
    }
  },
);

/** The broker of a later build, at the same URL. */
const laterBroker = (): MessagePort => {
  const { port1, port2 } = new MessageChannel();
  const range = { v: BROKER_PROTOCOL + 1, supportedMin: BROKER_PROTOCOL + 1 };
  port1.onmessage = ({ data }: MessageEvent<{ nonce?: number }>) => {
    port1.postMessage({
      t: "versionMismatch",
      ...range,
      supportedMax: range.v,
      nonce: data.nonce,
    });
  };
  port1.postMessage({ t: "instance", ...range, instance: "ffffffffffffffff" });
  return port2;
};

it("a broker of a later message format: it asks the owner itself, or hosts", async () => {
  const page = new Page();
  const owner = open(null, []);
  await filled(owner);
  const tab = open(page, [], { openBroker: laterBroker });
  await tab.db.execute("INSERT INTO t VALUES (1)");
  expect([owner.starts, tab.starts, page.reloads]).toEqual([1, 0, 0]);
  await owner.db.close();
  await tab.db.execute("INSERT INTO t VALUES (2)");
  expect([tab.starts, page.reloads]).toEqual([1, 0]);
});

it("a broker of a later message format, and no owner that it can talk to: superseded", async () => {
  const page = new Page();
  const events: Events = [];
  const left = deferred();
  const lock = world.registry.context().request(hostLockName("db"), {}, () => left.promise);
  const tab = open(page, events, { openBroker: laterBroker, noBrokerHostWaitMs: 200 });
  await expect(tab.db.ready()).rejects.toMatchObject({ reason: "protocol" });
  await until(() => page.reloads === 1);
  expect(events).toEqual([{ reloading: true }]);
  left.resolve();
  await lock;
});
