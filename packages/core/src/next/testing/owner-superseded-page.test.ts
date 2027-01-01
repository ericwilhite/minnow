/**
 * A page that a newer build leaves behind: they share no protocol, or it cannot read what the newer
 * one stored. Law: `whenSuperseded` and `onSuperseded` in client-connect.ts, engine/workers.mdx
 * "A tab that is too old": it reloads by itself, never in a loop and never into an error page, and
 * works again as soon as it can use the database.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { sleep, until } from "../async.test-support.js";
import { loadTiming } from "../owner/connector.js";
import { hostLockName } from "../owner/election.js";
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
import { NewerBuild, Page, laterBroker, silentBroker } from "./superseded-page.test-support.js";

const production = { ...reloadTiming };
const triesMs = loadTiming.triesMs;
/** The limiter's pauses, `scale` times as fast. */
const faster = (scale: number): void => {
  reloadTiming.pausesMs = production.pausesMs.map((pause) => pause / scale);
  reloadTiming.stillMs = production.stillMs.map((pause) => pause / scale);
};
/** The note of a page that reloaded `count` times, the last time `ago` ms ago. */
const reloaded = (count: number, ago = 0): string =>
  JSON.stringify({ v: 1, at: Date.now() - ago, count });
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
  loadTiming.triesMs = triesMs;
  await Promise.allSettled([
    ...tabs.map(({ db }) => db.close()),
    ...newerBuilds.map((b) => b.close()),
  ]);
});

type Events = Array<{ readonly reloading: boolean }>;
function open(page: Page | null, events: Events, options: TabOptions = {}) {
  const tab = world.tab({
    announcements: true,
    lifecycleTarget: page?.target ?? null,
    onSuperseded: (event) => events.push(event),
    ...options,
  });
  tabs.push(tab);
  return tab;
}

/** A page whose server or cache hands out the old build each time. */
function cached(page: Page, load: () => Tab): () => Tab {
  let current = load();
  page.onreload = () => {
    void current.db.close().catch(() => undefined);
    current = load();
    void current.db.ready().catch(() => undefined);
  };
  void current.db.ready().catch(() => undefined);
  return () => current;
}

function newer(): NewerBuild {
  const build = new NewerBuild(world);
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
  const page = new Page(world);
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
  const page = new Page(world);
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
    const old = open(new Page(world), [], { whenSuperseded });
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
    await expect(old.db.onKeyChanges(() => undefined)).rejects.toMatchObject({
      code: "MINNOW_SUPERSEDED",
    });
    await next.close();
  }
});

it.each<[string, (db: Tab["db"]) => Promise<unknown>]>([
  ["query()", (db) => db.query("SELECT 1")],
  ["ready()", (db) => db.ready()],
  ["transaction()", (db) => db.transaction((tx) => tx.execute("CREATE TABLE t (id INT)"))],
])("an app that calls %s again at once, each time, does not stop the reload", async (_, call) => {
  const page = new Page(world);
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
  const page = new Page(world);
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
    const page = new Page(world);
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

const noNotes = (): Page => Object.assign(new Page(world), { sessionStorage: null });
it.each<[string, () => Page | null, TabOptions]>([
  ["whenSuperseded: prompt", () => new Page(world), { whenSuperseded: "prompt" }],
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
  const minute = 60_000;
  expect(reloadTiming.pausesMs).toEqual([0, 1_000, 5_000, 30_000, minute]);
  const build = newer();
  // The note, and whether the page reloads now.
  for (const [note, reloads] of [
    [reloaded(1, minute - 5_000), 0],
    [reloaded(1, 5_000 - minute), 0],
    [reloaded(1, minute), 1],
    // A clock set back by a day does not end reloads for a day.
    [reloaded(4, -86_400_000), 1],
    // A page that worked since.
    [reloaded(0), 1],
    // One that nobody can read.
    ["1766793600000 again", 0],
    ["null", 0],
    ['{"v":1}', 0],
  ] as const) {
    const page = new Page(world);
    page.notes.set(reloadNoteName("other"), reloaded(1));
    page.notes.set(reloadNoteName("db"), note);
    await expect(open(page, []).db.ready()).rejects.toBeInstanceOf(SupersededError);
    await sleep(20);
    expect(page.reloads, note).toBe(reloads);
  }
  await build.close();
});

it("goes on trying while the newer build is open: after 1, 5 and 15 minutes, then every hour", async () => {
  const cov = process.env.MINNOW_COVERAGE_RUN === "1" ? 3 : 1;
  const minute = 50;
  faster(60_000 / minute);
  const page = new Page(world);
  const at: number[] = [];
  const next = newer();
  cached(page, () => {
    at.push(performance.now() / minute);
    return open(page, []);
  });
  await until(() => page.reloads === 6, 15_000 * cov);
  await next.close();
  const pauses = at.slice(2).map((time, i) => time - (at[i + 1] ?? 0));
  for (const [i, least] of [1, 4, 10, 60, 60].entries()) {
    expect(pauses[i], String(i)).toBeGreaterThanOrEqual(least - 0.5);
    expect(pauses[i], String(i)).toBeLessThan(least + 30 * cov);
  }
}, 45_000);

it("a note that nobody can read does not keep the page from the new build for an hour", async () => {
  faster(600);
  const page = new Page(world);
  page.notes.set(reloadNoteName("db"), "null");
  newer();
  void open(page, [])
    .db.ready()
    .catch(() => undefined);
  await until(() => page.reloads === 1, 2_000);
});

it("after the minute it reloads once more, then when the newer build has let go", async () => {
  faster(150);
  const page = new Page(world);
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
  const page = new Page(world);
  const events: Events = [];
  await open(page, events).db.ready();
  const next = newer();
  await until(() => page.reloads === 1);
  await expect(open(page, events).db.ready()).rejects.toBeInstanceOf(SupersededError);
  const further = newer();
  await next.close();
  await sleep(1_200);
  expect(page.reloads).toBe(1);
  await further.close();
  await until(() => page.reloads === 2);
  expect(events).toEqual([{ reloading: true }, { reloading: false }, { reloading: true }]);
  await open(page, []).db.ready();
});

it("each further reload waits longer, and a page that worked for a minute starts again", async () => {
  const cov = process.env.MINNOW_COVERAGE_RUN === "1" ? 3 : 1;
  faster(20);
  reloadTiming.settlesMs = 0;
  // Scale `worksMs` under V8 coverage so simulated owner+broker open latency does not exceed
  // `worksMs` and reset the reload backoff counter mid-loop.
  reloadTiming.worksMs = 200 * cov;
  const page = new Page(world);
  const at: number[] = [];
  const old = cached(page, () => {
    // From one reload to the next, as the page noted them: a slow start of a page is no pause.
    const note = page.notes.get(reloadNoteName("db"));
    at.push(note === undefined ? Date.now() : (JSON.parse(note) as { at: number }).at);
    return open(page, []);
  });
  // A newer tab comes whenever the old one works, and leaves as soon as that is superseded.
  for (let i = 0; i < 5; i++) {
    await until(() => old().db.status === "ready", 5_000 * cov);
    const next = newer();
    await until(() => old().db.status === "superseded", 5_000 * cov);
    await next.close();
    await until(() => page.reloads > i, 5_000 * cov);
  }
  const pauses = at.slice(1).map((time, i) => time - (at[i] ?? 0));
  // The first at once; the others after 1 s, 5 s, 30 s and a minute, 20 times as fast.
  for (const [i, least] of [0, 50, 250, 1_500, 3_000].entries())
    expect(pauses[i], String(i)).toBeGreaterThanOrEqual(least - 5);
  await until(() => old().db.status === "ready", 5_000 * cov);
  await sleep(300 * cov);
  const before = page.reloads;
  newer();
  await until(() => page.reloads > before, 1_000 * cov);
}, 60_000);

it("a newer tab that cannot host leaves the database to the old build", async () => {
  const page = new Page(world);
  const old = cached(page, () => open(page, [], { appVersion: 1 }));
  await old().db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  const next = open(null, [], { appVersion: 2, minAppVersion: 2 });
  next.unloaded = true;
  for (let i = 0; i < 20; i++) {
    await expect(next.db.execute("INSERT INTO t VALUES (1)")).rejects.toMatchObject({
      code: "MINNOW_SUPERSEDED",
      reason: "workerUnavailable",
    });
    expect((await old().db.query("SELECT id FROM t")).rows()).toEqual([]);
    await sleep(20);
  }
  expect([page.reloads, old().hosts.length]).toEqual([0, 1]);
});

it("a free database is no news to a page that found nobody there", async () => {
  faster(60);
  reloadTiming.settlesMs = 0;
  const page = new Page(world);
  const events: Events = [];
  // A broker of a later build, no owner, and a page that hosts none.
  const tab = cached(page, () => open(page, events, { openBroker: laterBroker, startOwner: null }));
  await until(() => page.reloads === 2, 3_000);
  await sleep(1_500);
  expect(page.reloads).toBe(2);
  expect(tab().db.status).toBe("superseded");
  expect(events.at(-1)).toEqual({ reloading: false });
  // An owner that it can use is news.
  await open(null, []).db.ready();
  await until(() => tab().db.status === "ready", 3_000);
  expect(page.reloads).toBe(3);
});

it.each([
  ["within the moment in which a further newer tab could come", 0],
  ["while the page was frozen", 1],
])("another old tab takes the database %s: it reloads too", async (_, frozen) => {
  const page = new Page(world);
  page.notes.set(reloadNoteName("db"), reloaded(2, 10_000));
  const app = { appVersion: 2, minAppVersion: 2 };
  const next = open(null, [], app);
  await next.db.ready();
  const old = cached(page, () => open(page, [], { appVersion: 1 }));
  await until(() => old().db.status === "superseded");
  if (frozen) page.document.dispatchEvent(new Event("freeze"));
  await next.db.close();
  const third = open(null, [], { appVersion: 1 });
  await third.db.ready();
  if (frozen) page.document.dispatchEvent(new Event("resume"));
  await until(() => old().db.status === "ready", 3_000);
  expect([page.reloads, third.starts, old().starts]).toEqual([1, 1, 0]);
});

it("an owner that does not accept this version of the app is no reason to reload", async () => {
  faster(60);
  const page = new Page(world);
  page.notes.set(reloadNoteName("db"), reloaded(2, 500));
  const app = { appVersion: 2, minAppVersion: 2 };
  const [next, further] = [open(null, [], app), open(null, [], app)];
  await next.db.ready();
  await further.db.ready();
  const old = open(page, [], { appVersion: 1 });
  await expect(old.db.ready()).rejects.toMatchObject({ reason: "appVersion" });
  await sleep(1_200);
  await next.db.close();
  await further.db.query("SELECT 1");
  await sleep(1_200);
  expect(page.reloads).toBe(0);
});

it("a frozen page asks for no lock; it looks again when it is back", async () => {
  const page = new Page(world);
  page.notes.set(reloadNoteName("db"), reloaded(2));
  const next = newer();
  await expect(open(page, []).db.ready()).rejects.toBeInstanceOf(SupersededError);
  const pending = () => world.registry.query().pending.length;
  for (const [leave, back] of [
    [() => page.document.dispatchEvent(new Event("freeze")), "resume"],
    [() => page.dispatchEvent(new Event("pagehide")), "pageshow"],
  ] as const) {
    await until(() => pending() === 1);
    leave();
    await until(() => pending() === 0);
    (back === "resume" ? page.document : page).dispatchEvent(new Event(back));
  }
  await until(() => pending() === 1);
  page.notes.set(reloadNoteName("db"), reloaded(2, 10_000));
  await next.close();
  await until(() => page.reloads === 1, 3_000);
});

it("its last call before the reload still ends", async () => {
  const page = new Page(world);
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
  faster(300);
  const page = new Page(world);
  page.notes.set(reloadNoteName("db"), reloaded(1));
  newer();
  const old = open(page, []);
  await expect(old.db.ready()).rejects.toBeInstanceOf(SupersededError);
  await old.db.close();
  await sleep(400);
  expect(page.reloads).toBe(0);
});

it.each<[string, Page["server"]]>([
  ["does not answer", null],
  ["answers with an error", { status: 503 }],
])("it reloads only once its server is back, which %s now", async (_, answer) => {
  reloadTiming.askAgainMs = [50, 100];
  const page = new Page(world);
  page.server = answer;
  const events: Events = [];
  const old = open(page, events);
  const live = await filled(old);
  const next = newer();
  await until(() => old.db.status === "superseded");
  await until(() => page.asked >= 3);
  expect([page.reloads, live.getSnapshot().status]).toEqual([0, "ready"]);
  expect(events).toEqual([{ reloading: true }]);
  expect(page.notes.get(reloadNoteName("db"))).toContain('"count":0');
  page.server = { status: 200 };
  await until(() => page.reloads === 1);
  await next.close();
});

it("back online, it asks its server at once", async () => {
  reloadTiming.askAgainMs = [60_000, 60_000];
  const page = new Page(world);
  page.server = null;
  const old = open(page, []);
  await old.db.ready();
  newer();
  await until(() => page.asked === 1);
  await sleep(50);
  page.server = { status: 200 };
  page.dispatchEvent(new Event("online"));
  await until(() => page.reloads === 1);
});

it.each<[string, (page: Page) => void]>([
  ["a service worker answers the reload", (page) => (page.navigator.serviceWorker.controller = {})],
  ["its policy forbids the question", (page) => (page.policy = true)],
  ["it leads elsewhere", (page) => (page.server = { status: 0, type: "opaqueredirect" })],
  ["the path is unknown to a static host", (page) => (page.server = { status: 404 })],
])("it reloads without an answer that says more: %s", async (_, change) => {
  const page = new Page(world);
  page.server = null;
  change(page);
  const old = open(page, []);
  await old.db.ready();
  newer();
  await until(() => page.reloads === 1);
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
  loadTiming.triesMs = 1_000;
  const page = new Page(world);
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
  expect(old.starts).toBeLessThanOrEqual(5);
});

it("a file that is back at the next try, or another tab that has its own, needs no reload", async () => {
  const page = new Page(world);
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

it("a server that is away for a while when it has to host again costs no reload", async () => {
  expect(loadTiming.triesMs).toBe(15_000);
  const page = new Page(world);
  const old = open(page, [], { brokerBoundMs: 1_000 });
  await filled(old);
  old.unloaded = true;
  await (await hostedByNewer()).db.close();
  setTimeout(() => (old.unloaded = false), 2_500);
  expect((await old.db.query("SELECT id FROM t")).rows()).toEqual([{ id: 7 }]);
  expect([page.asked, page.reloads]).toEqual([0, 0]);
  expect(old.starts).toBeLessThanOrEqual(7);
});

it("offline, a worker file that does not load says nothing about the page", async () => {
  loadTiming.triesMs = 600;
  const page = new Page(world);
  const old = open(page, []);
  await filled(old);
  old.unloaded = true;
  vi.stubGlobal("navigator", { onLine: false });
  try {
    await (await hostedByNewer()).db.close();
    await expect(old.db.query("SELECT 1")).rejects.toBeInstanceOf(OwnerUnreachableError);
    expect([old.db.status, page.reloads]).toEqual(["unresponsive", 0]);
    old.unloaded = false;
    vi.stubGlobal("navigator", { onLine: true });
    for (let tries = 0; tries < 100 && old.db.status !== "ready"; tries++) {
      await old.db.query("SELECT 1").catch(() => undefined);
      await sleep(50);
    }
    expect((await old.db.query("SELECT id FROM t")).rows()).toEqual([{ id: 7 }]);
  } finally {
    vi.unstubAllGlobals();
  }
});

it("a worker file that never loaded fails the calls soon, and is tried again by a later one", async () => {
  const page = new Page(world);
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
    const page = new Page(world);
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

it("a broker of a later message format: it asks the owner itself, or hosts", async () => {
  const page = new Page(world);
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
  const page = new Page(world);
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

it("a broker that never says a word: it goes on without one", async () => {
  const page = new Page(world);
  const host = open(page, [], { openBroker: silentBroker });
  const started = performance.now();
  await host.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  expect(performance.now() - started).toBeLessThan(5_000);
  const beside = open(page, [], { openBroker: silentBroker });
  await beside.db.execute("INSERT INTO t VALUES (1)");
  // One whose broker works shares the database with them.
  const usual = open(page, []);
  expect((await usual.db.query("SELECT id FROM t")).rows()).toEqual([{ id: 1 }]);
  expect([host.starts, beside.starts, usual.starts, page.reloads]).toEqual([1, 0, 0, 0]);
});

it("a broker that speaks late: it is used after all, by the owner here too", async () => {
  let speak: () => void = () => undefined;
  const lateBroker = (): MessagePort => {
    const { port1, port2 } = new MessageChannel();
    speak = () => {
      world.broker.accept(port1);
    };
    return port2;
  };
  const host = open(null, [], { openBroker: lateBroker, brokerTimeoutMs: 20 });
  await host.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  expect(world.broker.registrations.has("db")).toBe(false);
  const said = speak;
  said();
  await until(() => speak !== said);
  speak();
  await until(() => world.broker.registrations.has("db"));
  const usual = open(null, []);
  await usual.db.execute("INSERT INTO t VALUES (1)");
  expect([host.starts, usual.starts]).toEqual([1, 0]);
});

it.each([
  ["Apple Computer, Inc.", "Minnow uses no broker in this browser (WebKit)", false],
  ["Google Inc.", "no broker is configured", true],
])("without a broker, vendor %s: the error says why there is none", async (vendor, why, advice) => {
  vi.stubGlobal("navigator", { vendor });
  const left = deferred();
  const lock = world.registry.context().request(hostLockName("db"), {}, () => left.promise);
  try {
    const openBroker = advice ? { openBroker: null } : {};
    const tab = open(null, [], { ...openBroker, noBrokerHostWaitMs: 50, unresponsiveAfterMs: 50 });
    const error: unknown = await tab.db.query("SELECT 1").catch((reason: unknown) => reason);
    expect(error).toBeInstanceOf(OwnerUnreachableError);
    expect((error as Error).message).toContain(why);
    expect((error as Error).message.includes("configure a broker")).toBe(advice);
  } finally {
    vi.unstubAllGlobals();
    left.resolve();
    await lock;
  }
});
