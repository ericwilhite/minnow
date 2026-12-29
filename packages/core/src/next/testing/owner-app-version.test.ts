/**
 * A deploy that older code of the app cannot work with. Law: `appVersion` and `minAppVersion` in
 * client-connect.ts, engine/workers.mdx "Changes that older tabs cannot work with": from the moment
 * the new tab is ready, no older tab reads or writes the database, and none loses work it was told
 * is stored. Older tabs leave only for a tab that could run the database in their place.
 */
import { afterEach, beforeEach, expect, it } from "vitest";
import { sleep, until } from "../async.test-support.js";
import { loadTiming } from "../owner/connector.js";
import { ENGINE_VERSION } from "../owner/engine-version.js";
import { LegacyDataError, StoreLockedError, SupersededError } from "../owner/errors.js";
import { PROTOCOL_VERSION } from "../owner/protocol.js";
import { OwnershipLostError } from "../storage/contract.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { FullStorageWorld, type Tab, type TabOptions } from "./full-storage.test-support.js";
import { Page as Window } from "./superseded-page.test-support.js";

let world: FullStorageWorld;
let tabs: Tab[];
const production = { ...loadTiming };
beforeEach(() => {
  world = new FullStorageWorld({ store: "IndexedDB", durability: "strict" });
  tabs = [];
});
afterEach(async () => {
  Object.assign(loadTiming, production);
  await Promise.allSettled(tabs.map(({ db }) => db.close()));
});

function open(options: TabOptions = {}): Tab {
  const tab = world.tab({ announcements: true, ...options });
  tabs.push(tab);
  return tab;
}

const superseded = (tab: Tab) =>
  expect(tab.db.query("SELECT 1")).rejects.toMatchObject({
    name: "SupersededError",
    reason: "appVersion",
  });

it("ends every older tab, and only once their work is done, before the new one is ready", async () => {
  const old = open({ appVersion: 6 });
  await old.db.execute("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)");
  await old.db.execute("INSERT INTO t VALUES (1, 'a')");
  const unversioned = open();
  const accepted = open({ appVersion: 7 });
  const live = unversioned.db.liveQuery("SELECT name FROM t");
  const errors: unknown[] = [];
  live.subscribe(() => {
    const snapshot = live.getSnapshot();
    if (snapshot.status === "error") errors.push(snapshot.error);
  });
  await until(() => live.getSnapshot().status === "ready");
  await accepted.db.ready();
  let go: () => void = () => undefined;
  const gate = new Promise<void>((resolve) => (go = resolve));
  let began = false;
  const transaction = unversioned.db.transaction(async (tx) => {
    await tx.execute("INSERT INTO t VALUES (2, 'b')");
    began = true;
    await gate;
    await tx.execute("INSERT INTO t VALUES (3, 'c')");
  });
  await until(() => began);
  const next = open({ appVersion: 8, minAppVersion: 7 });
  let ready = false;
  const renamed = next.db.ready().then(() => {
    ready = true;
    return next.db.execute("ALTER TABLE t RENAME COLUMN name TO title");
  });
  await sleep(150);
  expect(ready).toBe(false);
  go();
  await transaction;
  await renamed;
  await superseded(old);
  await superseded(unversioned);
  const titles = await accepted.db.query("SELECT title FROM t ORDER BY id");
  expect(titles.rows()).toEqual([{ title: "a" }, { title: "b" }, { title: "c" }]);
  expect(old.db.status).toBe("superseded");
  await until(() => errors.length > 0);
  // Not the error of a query whose column is gone.
  expect(errors).toEqual([expect.any(SupersededError)]);
});

it("an older tab ends too when the tab that hosts is new enough", async () => {
  const host = open({ appVersion: 7 });
  await host.db.ready();
  const old = open({ appVersion: 6 });
  await old.db.ready();
  await open({ appVersion: 8, minAppVersion: 7 }).db.ready();
  await superseded(old);
  await host.db.query("SELECT 1");
});

it("an older tab that comes later is superseded at once, also after the owner changed", async () => {
  const first = open({ appVersion: 8, minAppVersion: 7 });
  await first.db.ready();
  await superseded(open({ appVersion: 6 }));
  const second = open({ appVersion: 9, minAppVersion: 7 });
  await second.db.ready();
  expect(second.starts).toBe(0);
  await first.db.close();
  await second.db.query("SELECT 1");
  await superseded(open());
});

it("an older tab must reload also when the new one has another database", async () => {
  // In memory each owner's database is its own.
  world.wrap = () => new MemoryBackend();
  const old = open({ appVersion: 1 });
  const same = open({ appVersion: 2 });
  await old.db.ready();
  await same.db.ready();
  await open({ appVersion: 2, minAppVersion: 2 }).db.ready();
  await superseded(old);
  expect(old.db.status).toBe("superseded");
  await expect(same.db.query("SELECT 1")).rejects.toMatchObject({ name: "DatabaseReplacedError" });
});

it("a new tab beside tabs that are all new enough changes nothing for them", async () => {
  const old = open({ appVersion: 7 });
  await old.db.ready();
  const next = open({ appVersion: 9, minAppVersion: 7 });
  await next.db.ready();
  await old.db.query("SELECT 1");
  expect([old.starts, next.starts]).toEqual([1, 0]);
});

/** The new tab fails its calls for the older ones that are open, and changes nothing for them. */
const waits = async (next: Tab, old: Tab) => {
  const error: unknown = await next.db.query("SELECT 1").then(
    () => null,
    (reason: unknown) => reason,
  );
  expect(error).toMatchObject({
    name: "SupersededError",
    reason: "workerUnavailable",
    effect: "none",
    cause: { message: expect.stringContaining("older version of this app") as string },
  });
  expect(next.db.status).not.toBe("ready");
  await old.db.query("SELECT 1");
};

it("a tab whose worker file is missing waits for the older tabs, until the file is back", async () => {
  Object.assign(loadTiming, { olderTabsMs: 20 });
  const old = open({ appVersion: 1 });
  await old.db.execute("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)");
  const next = open({ appVersion: 2, minAppVersion: 2 });
  next.unloaded = true;
  const live = next.db.liveQuery("SELECT 1 AS one");
  live.subscribe(() => undefined);
  await expect(next.db.ready()).rejects.toMatchObject({ reason: "workerUnavailable" });
  await waits(next, old);
  await until(() => live.getSnapshot().status === "error");
  expect(live.getSnapshot()).toMatchObject({ error: { reason: "workerUnavailable" } });
  next.unloaded = false;
  await until(() => next.db.status === "ready");
  await next.db.execute("ALTER TABLE t RENAME COLUMN name TO title");
  await superseded(old);
  await until(() => live.getSnapshot().status === "ready");
});

it("a tab whose worker failed once is not ready beside an older tab that came meanwhile", async () => {
  const next = open({ appVersion: 2, minAppVersion: 2 });
  next.unloaded = true;
  void next.db.ready().catch(() => undefined);
  await until(() => next.starts === 1);
  await sleep(10);
  next.unloaded = false;
  const old = open({ appVersion: 1 });
  await old.db.execute("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)");
  await next.db.ready();
  await next.db.execute("ALTER TABLE t RENAME COLUMN name TO title");
  await superseded(old);
  await superseded(open({ appVersion: 1 }));
});

it("a tab whose worker did not start once tries again beside an older tab, and says why", async () => {
  Object.assign(loadTiming, { olderTabsMs: 300 });
  const next = open({ appVersion: 2, minAppVersion: 2 });
  next.loadMs = 100;
  const old = open({ appVersion: 1 });
  world.wrap = (backend) => {
    if (old.starts === 0) throw new Error("no room for it");
    return backend;
  };
  void next.db.ready().catch(() => undefined);
  await until(() => next.starts === 1);
  await old.db.execute("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)");
  await expect(next.db.query("SELECT 1")).rejects.toMatchObject({
    reason: "workerUnavailable",
    cause: { message: expect.stringContaining("did not start (no room for it)") as string },
  });
  await until(() => next.db.status === "ready", 2_000);
  await next.db.execute("ALTER TABLE t RENAME COLUMN name TO title");
  await superseded(old);
});

it("a tab that waits works once the older tabs are gone, and asks the server ever less", async () => {
  Object.assign(loadTiming, { olderTabsMs: 20 });
  const host = open({ appVersion: 2 });
  await host.db.ready();
  const old = open({ appVersion: 1 });
  await old.db.ready();
  const next = open({ appVersion: 2, minAppVersion: 2 });
  next.unloaded = true;
  await expect(next.db.ready()).rejects.toMatchObject({ reason: "workerUnavailable" });
  await sleep(300);
  // At 0, 20, 60, 140 and 300 ms, and not each time that it looks for older tabs.
  expect(next.starts).toBeGreaterThan(1);
  expect(next.starts).toBeLessThanOrEqual(5);
  await waits(next, old);
  await old.db.close();
  await until(() => next.db.status === "ready");
  await superseded(open({ appVersion: 1 }));
});

/** What makes a tab one that the older ones cannot work beside. */
const later = { protocol: PROTOCOL_VERSION + 1, minProtocol: PROTOCOL_VERSION + 1 };
const INCOMPATIBLE: ReadonlyArray<readonly [string, TabOptions]> = [
  ["the app's version", { appVersion: 2, minAppVersion: 2 }],
  [
    "the protocol",
    {
      protocolOptions: { engine: ENGINE_VERSION + 1, ...later },
      settings: { engine: ENGINE_VERSION + 1 },
    },
  ],
];
const BESIDE: ReadonlyArray<readonly [string, TabOptions]> = [
  ["a broker", {}],
  ["no broker", { openBroker: null }],
];
const pairs = INCOMPATIBLE.flatMap(([what, options]) =>
  BESIDE.map(([broker, more]) => [what, broker, { ...options, ...more }] as const),
);

/** An older tab that writes all the time, and stays where it is when it is superseded. */
async function inUse(options: TabOptions) {
  const events: unknown[] = [];
  const old = open({
    ...options,
    appVersion: 1,
    whenSuperseded: "prompt",
    onSuperseded: (event) => events.push(event),
  });
  await old.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  const works = async (from: number, ms: number) => {
    let id = from;
    for (const end = performance.now() + ms; performance.now() < end; id++)
      await old.db.execute("INSERT INTO t VALUES ($1)", [id]);
    const stored = await old.db.query("SELECT id FROM t WHERE id >= $1", [from]);
    expect(stored.rows()).toHaveLength(id - from);
    expect(events).toEqual([]);
  };
  return { old, events, works };
}

it.each(pairs)(
  "it differs in %s, with %s: an older tab goes on beside a new one whose worker file is missing, until that is back",
  async (what, _, options) => {
    Object.assign(loadTiming, { olderTabsMs: 50 });
    const { openBroker } = options;
    const { old, events, works } = await inUse(openBroker === null ? { openBroker } : {});
    const next = open(options);
    next.unloaded = true;
    const failed = expect(next.db.ready()).rejects.toMatchObject({ reason: "workerUnavailable" });
    await works(0, 500);
    await failed;
    expect([old.starts, old.db.status]).toEqual([1, "ready"]);
    next.unloaded = false;
    await until(() => next.hosts.length === 1);
    if (what === "the protocol") return; // The worker of these tests speaks this build's.
    await until(() => next.db.status === "ready");
    await expect(old.db.query("SELECT 1")).rejects.toBeInstanceOf(SupersededError);
    expect(events).toHaveLength(1);
  },
);

it.each(
  pairs.flatMap(([what, broker, options]) => [
    [what, broker, "whatever it tries", new Error("This worker cannot start"), 3, options] as const,
    [what, broker, "for its data", new LegacyDataError("indexeddb", "db"), 1, options] as const,
  ]),
)(
  "it differs in %s, with %s: an older tab takes the database back from a new one that cannot start %s, and keeps it",
  async (_what, _broker, _why, error, takeovers, options) => {
    Object.assign(loadTiming, { olderTabsMs: 50 });
    const { openBroker } = options;
    const { old, works } = await inUse(openBroker === null ? { openBroker } : {});
    const next = open(options);
    next.fails = error;
    const failed = expect(next.db.ready()).rejects.toThrow();
    await works(0, 1_500);
    await failed;
    await expect(next.db.query("SELECT 1")).rejects.toMatchObject({ reason: "workerUnavailable" });
    const { starts } = old;
    await works(100_000, 500);
    // Each time one start to see that the file loads, and one for which the older tab left.
    expect([old.starts, next.starts]).toEqual([starts, 2 * takeovers]);
    next.fails = null;
    await old.db.close();
    await until(() => next.hosts.length === 1);
  },
);

it.each(
  pairs.flatMap(([what, broker, options]) =>
    [
      new StoreLockedError("db", 0),
      new OwnershipLostError(1),
      new DOMException("I/O error", "UnknownError"),
    ].map((error) => [what, broker, error.name, error, options] as const),
  ),
)(
  "it differs in %s, with %s: a new one whose first start fails with %s takes over a little later",
  async (what, _broker, _name, error, options) => {
    Object.assign(loadTiming, { olderTabsMs: 50 });
    const { openBroker } = options;
    const old = open({ appVersion: 1, ...(openBroker === null && { openBroker }) });
    await old.db.ready();
    const next = open(options);
    next.fails = error;
    void next.db.ready().catch(() => undefined);
    await until(() => next.starts === 2);
    await until(() => old.starts === 2 || next.db.status !== "connecting");
    next.fails = null;
    await until(() => next.hosts.length === 1);
    if (what === "the protocol") return; // The worker of these tests speaks this build's.
    await until(() => next.db.status === "ready");
    await superseded(old);
  },
);

it.each(["pagehide", "freeze"] as const)(
  "%s ends the look at the worker file, and the page looks again when it is back",
  async (event) => {
    const old = open({ appVersion: 1 });
    await old.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
    const window = new Window(world);
    const next = open({
      ...{ appVersion: 2, minAppVersion: 2, brokerBoundMs: 500 },
      lifecycleTarget: window.target,
    });
    next.loadMs = 60_000;
    let ended = 0;
    next.file = (enough) =>
      new Promise((resolve) => {
        enough.addEventListener("abort", () => resolve(ended++ < 0));
      });
    void next.db.ready().catch(() => undefined);
    await until(() => next.starts === 1);
    // The page has asked for the file by now.
    await sleep(700);
    expect([next.running, ended]).toEqual([1, 0]);
    (event === "freeze" ? window.document : window).dispatchEvent(new Event(event));
    await sleep(500);
    expect([next.running, ended, next.starts]).toEqual([0, 1, 1]);
    await old.db.execute("INSERT INTO t VALUES (1)");
    next.loadMs = 0;
    const back = event === "freeze" ? window.document : window;
    back.dispatchEvent(new Event(event === "freeze" ? "resume" : "pageshow"));
    await next.db.execute("ALTER TABLE t RENAME COLUMN id TO number");
    await superseded(old);
  },
);

it("a tab that cannot run the database never makes the older ones leave", async () => {
  const old = open({ appVersion: 1 });
  await old.db.ready();
  const next = open({ appVersion: 2, minAppVersion: 2, startOwner: null });
  await expect(next.db.ready()).rejects.toMatchObject({ reason: "workerUnavailable" });
  await waits(next, old);
});

it.each([
  [{ appVersion: 1.5 }],
  [{ appVersion: -1 }],
  [{ appVersion: 3, minAppVersion: 4 }],
  [{ minAppVersion: 1 }],
])("refuses %j: it could never connect, or not be compared", (versions) => {
  expect(() => open(versions)).toThrow(RangeError);
});
