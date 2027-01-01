/**
 * A page that stops without a word: an open `alert()`, a debugger, a long task. None of its code runs,
 * and no lifecycle event comes before. Law (election.ts "Locks", owner/web-locks.ts): it keeps no
 * other tab from the database, for as long as it is stopped, and works again afterwards. So does a
 * page that WebKit kept for the back button, without the locks that it held, one whose worker the
 * browser ended or loads slowly, and one of a newer version that left as its worker started.
 */
import * as fc from "fast-check";
import { afterEach, beforeEach, expect, it, onTestFinished, vi } from "vitest";
import { createReach, STOPPED_PAGE_STATES } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { sleep, until } from "../async.test-support.js";
import { classifyError } from "../owner/classify-error.js";
import { loadTiming, stoppedHostTiming } from "../owner/connector.js";
import { hostLockName, LIVENESS_IDLE_RELEASE_MS, ownerAliveLockName } from "../owner/election.js";
import { OwnerUnreachableError, SupersededError } from "../owner/errors.js";
import type { LiveStore } from "../owner/live-store.js";
import { watchHost } from "../owner/web-locks.js";
import type { WebLockManager } from "../web-locks.js";
import { FakeLockRegistry, type FakeLockContext } from "./fake-locks.js";
import {
  FullStorageWorld,
  deferred,
  type Tab,
  type TabOptions,
} from "./full-storage.test-support.js";
import { Page as Window } from "./superseded-page.test-support.js";

let world: FullStorageWorld;
let tabs: Tab[];
const production = [{ ...stoppedHostTiming }, { ...loadTiming }];
beforeEach(() => {
  world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  tabs = [];
});
afterEach(async () => {
  Object.assign(stoppedHostTiming, production[0]);
  Object.assign(loadTiming, production[1]);
  await Promise.allSettled(tabs.map(({ db }) => db.close()));
});

function open(options: TabOptions = {}): Tab {
  const tab = world.tab({ announcements: true, ...options });
  tabs.push(tab);
  return tab;
}

/** What reaches a page from outside, which waits while the page is stopped. */
class Page {
  #stopped: Promise<void> | null = null;
  #go: () => void = () => undefined;

  /** The browser grants its lock requests all the same; what the page does with a lock waits. */
  readonly locks: WebLockManager;

  constructor(private context: FakeLockContext) {
    this.locks = {
      request: async (name, options, callback) => {
        await this.#stopped;
        if (options.steal === true) this.onsteal(name);
        try {
          return await this.context.request(name, options, async (lock) => {
            if (lock !== null && this.stopsAt === name) {
              this.stopsAt = null;
              this.stop();
            }
            await this.#stopped;
            return callback(lock);
          });
        } finally {
          // That another page took the lock.
          await this.#stopped;
        }
      },
      query: async () => {
        await this.#stopped;
        return this.context.query();
      },
    };
  }

  get stopped(): boolean {
    return this.#stopped !== null;
  }

  /** The page stops as it is granted `name` next: the grant finds nobody. */
  stopsAt: string | null = null;

  /** It takes `name` from whoever has it. */
  onsteal: (name: string) => void = () => undefined;

  /** The locks of the page itself; its worker has its own. */
  get id(): string {
    return this.context.id;
  }

  /** WebKit, when the page goes: its locks are free, and no request of it hears so. */
  dropLocks(next: FakeLockContext): void {
    this.context.kill();
    this.context = next;
  }

  stop(): void {
    if (this.stopped) return;
    const stopped = deferred();
    this.#stopped = stopped.promise;
    this.#go = () => {
      stopped.resolve();
    };
  }

  goOn(): void {
    this.#stopped = null;
    this.#go();
  }

  /** The page's end of `port`: messages to it wait, also on the ports that it is sent. */
  port(port: MessagePort): MessagePort {
    const { port1, port2 } = new MessageChannel();
    port.onmessage = async ({ data }: MessageEvent<{ port?: MessagePort }>) => {
      await this.#stopped;
      if (data.port === undefined) port1.postMessage(data);
      else {
        const inner = this.port(data.port);
        port1.postMessage({ ...data, port: inner }, [inner]);
      }
    };
    port1.onmessage = ({ data }) => {
      port.postMessage(data);
    };
    return port2;
  }
}

async function within<T>(ms: number, answer: Promise<T>): Promise<T> {
  const late = Symbol("late");
  const first = await Promise.race([answer, sleep(ms).then(() => late)]);
  if (first === late) throw new Error(`no answer for ${String(ms)} ms`);
  return first as T;
}

/** The locks of the owners that live. */
const alive = () =>
  world.registry
    .query()
    .held.map(({ name }) => name)
    .filter((name) => name.startsWith(ownerAliveLockName(world.name, "")));

function openStoppable(): { readonly page: Page; readonly tab: Tab } {
  const page = new Page(world.registry.context());
  const tab = open({
    announcements: false,
    locks: page.locks,
    startOwner: null,
    pagePort: (port) => page.port(port),
  });
  return { page, tab };
}

it("the host closes while a page with a live query is stopped: the others go on at once", async () => {
  const first = open();
  await first.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  const third = open();
  const seen = third.db.liveQuery("SELECT id FROM t");
  seen.subscribe(() => undefined);
  const { page, tab } = openStoppable();
  const live = tab.db.liveQuery("SELECT id FROM t");
  live.subscribe(() => undefined);
  await until(() => live.getSnapshot().status === "ready" && seen.getSnapshot().status === "ready");
  await sleep(100);
  page.stop();
  await first.db.close();
  await within(2_000, open().db.execute("INSERT INTO t VALUES (1)"));
  await within(2_000, third.db.execute("INSERT INTO t VALUES (2)"));
  await until(() => seen.getSnapshot().rows.length === 2);
  // And once more, with the page stopped all the time.
  const host = tabs.find(({ hosts }) => hosts.length > 0 && hosts !== first.hosts);
  await host?.db.close();
  await within(2_000, open().db.execute("INSERT INTO t VALUES (3)"));
  expect(live.getSnapshot().rows).toEqual([]);
  page.goOn();
  await until(() => live.getSnapshot().rows.length === 3);
});

it("the end of an owner reaches every page that watches, also beside a stopped one", async () => {
  const registry = new FakeLockRegistry();
  const owner = registry.context();
  const stopped = new Page(registry.context());
  const watches = [stopped.locks, registry.context(), registry.context()].map((locks) =>
    watchHost(locks, "db"),
  );
  // Nobody has the database.
  await until(() => watches.every(({ gone }) => gone.aborted));
  const forever = () => new Promise<void>(() => undefined);
  void owner.request(hostLockName("db"), {}, forever).catch(() => undefined);
  // An owner that starts has no lock of its own for a moment.
  const first = watchHost(stopped.locks, "db");
  await sleep(50);
  void owner.request(ownerAliveLockName("db", "a"), {}, forever).catch(() => undefined);
  // The page that stops is the first in the queue.
  await until(() => registry.query().pending.length === 1);
  const second = watchHost(registry.context(), "db");
  const left = watchHost(registry.context(), "db");
  await until(() => registry.query().pending.length === 3);
  expect(registry.query().pending).toEqual(Array(3).fill({ name: ownerAliveLockName("db", "a") }));
  left.stop();
  stopped.stop();
  owner.kill();
  await until(() => second.gone.aborted);
  expect([first, left].map(({ gone }) => gone.aborted)).toEqual([false, false]);
  // The next owner needs nothing that the stopped page has.
  await registry.context().request(hostLockName("db"), {}, () => undefined);
  stopped.goOn();
  await until(() => first.gone.aborted);
});

const has = async ({ db }: Tab, id: number) =>
  (await db.query("SELECT id FROM t WHERE id = $1", [id])).rows().length > 0;

/** What a page does in its own `pagehide` handler, and whether the answer still arrives. */
const LEAVES = ["quietly", "with a call", "with a call that is answered"] as const;
it.each(
  LEAVES.flatMap((leaves) =>
    (["a page that hosted", "a connected page"] as const).flatMap((what) =>
      (["a broker", "no broker"] as const).map((broker) => [what, broker, leaves] as const),
    ),
  ),
)(
  "%s, with %s, comes back without its locks: each read is answered at once (it left %s)",
  async (what, broker, leaves) => {
    const window = new Window(world);
    const page = new Page(world.registry.context());
    const other = open();
    const hosts = what === "a page that hosted";
    if (!hosts) await other.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
    const tab = open({
      locks: page.locks,
      lifecycleTarget: window.target,
      ...(broker === "no broker" ? { openBroker: null } : {}),
    });
    if (hosts) await tab.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
    const live = tab.db.liveQuery("SELECT id FROM t");
    live.subscribe(() => undefined);
    await until(() => live.getSnapshot().status === "ready");
    window.dispatchEvent(new Event("pagehide"));
    let saved: Promise<boolean | null> = Promise.resolve(false);
    if (leaves !== "quietly") {
      saved = tab.db.execute("INSERT INTO t VALUES (9)").then(
        () => true,
        (error: unknown) => (classifyError(error).mayHavePublished ? null : false),
      );
      if (leaves === "with a call that is answered") {
        await saved;
        void tab.db.query("SELECT id FROM t").catch(() => undefined);
      }
    }
    page.stop();
    page.dropLocks(world.registry.context());
    await other.db.execute("INSERT INTO t VALUES (1)");
    await sleep(50);
    page.goOn();
    window.dispatchEvent(new Event("pageshow"));
    const stored = await within(2_000, saved);
    const ids = [1, ...((stored ?? (await has(other, 9))) ? [9] : [])];
    for (let i = 0; i < 4; i++) {
      const read = await within(2_000, tab.db.query("SELECT id FROM t ORDER BY id"));
      expect(read.rows(), `read ${String(i)}`).toEqual(ids.map((id) => ({ id })));
    }
    await until(() => live.getSnapshot().rows.length === ids.length);
    // Its transactions hold the lock again: the owner would end them if it did not.
    await tab.db.transaction(async (tx) => {
      await tx.execute("INSERT INTO t VALUES (2)");
      await sleep(100);
      await tx.execute("INSERT INTO t VALUES (3)");
    });
  },
);

it.each(["a broker", "no broker"])(
  "a page stops as it is granted the host lock, with %s: another one takes it over",
  async (broker) => {
    const options = broker === "no broker" ? { openBroker: null } : {};
    const page = new Page(world.registry.context());
    page.stopsAt = hostLockName("db");
    const tab = open({ ...options, locks: page.locks });
    const stopped = tab.db.execute("CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY)");
    await until(() => page.stopped);
    const next = open(options);
    await within(9_000, next.db.execute("CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY)"));
    page.goOn();
    await stopped;
    await tab.db.execute("INSERT INTO t VALUES (1)");
    expect((await next.db.query("SELECT id FROM t")).rows()).toEqual([{ id: 1 }]);
  },
);

it.each(["a broker", "no broker"])(
  "a page stops as it is granted the host lock, beside two that wait, with %s: one wait for all, and none for itself",
  async (broker) => {
    const options = broker === "no broker" ? { openBroker: null } : {};
    const first = open(options);
    await first.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
    const connected = Array.from({ length: 3 }, () => {
      const page = new Page(world.registry.context());
      return { page, tab: open({ ...options, locks: page.locks }) };
    });
    let id = 0;
    const write = ({ tab }: (typeof connected)[number]) =>
      tab.db.execute("INSERT INTO t VALUES ($1)", [++id]);
    await Promise.all(connected.map(write));
    for (const { page } of connected) page.stopsAt = hostLockName("db");
    await first.db.close();
    const writes = connected.map(write);
    await until(() => connected.some(({ page }) => page.stopped));
    for (const { page } of connected) page.stopsAt = null;
    await within(
      7_000,
      Promise.all(writes.filter((_, index) => connected[index]?.page.stopped === false)),
    );
    for (const { page } of connected) page.goOn();
    await within(1_000, Promise.all(writes));
    await within(1_000, Promise.all(connected.map(write)));
    expect((await open(options).db.query("SELECT id FROM t")).rows()).toHaveLength(id);
  },
);

it.each(["a broker", "no broker"])(
  "a worker file that loads for longer than a stopped page may have the host lock starts once, with %s",
  async (broker) => {
    stoppedHostTiming.ms = 200;
    const opened = Array.from({ length: 3 }, () => {
      const tab = open(broker === "no broker" ? { openBroker: null } : {});
      tab.loadMs = 1_500;
      return tab;
    });
    await within(4_000, Promise.all(opened.map(({ db }) => db.ready())));
    expect(opened.map(({ starts }) => starts).sort()).toEqual([0, 0, 1]);
  },
);

/**
 * The timers of pages that are hidden for minutes, as Chromium runs them: one that a timer callback
 * set itself, five times in a row, waits for the next of the browser's rare rounds.
 */
function slowTimers(roundMs: number): void {
  const { setTimeout, setInterval, clearInterval } = globalThis;
  let chain = 0;
  const slowed = (run: () => void, ms = 0): ReturnType<typeof setTimeout> => {
    const link = chain + 1;
    const wait = link > 5 ? Math.ceil(ms / roundMs) * roundMs : ms;
    return setTimeout(() => {
      chain = link;
      try {
        run();
      } finally {
        chain = 0;
      }
    }, wait);
  };
  const timers = new Map<unknown, ReturnType<typeof setTimeout>>();
  globalThis.setTimeout = slowed as typeof setTimeout;
  globalThis.setInterval = ((run: () => void, ms?: number) => {
    const again = () => {
      timers.set(first, slowed(again, ms));
      run();
    };
    const first = slowed(again, ms);
    return first;
  }) as typeof setInterval;
  globalThis.clearInterval = (id) => {
    clearTimeout(timers.get(id));
    timers.delete(id);
    clearInterval(id);
  };
  onTestFinished(() => {
    Object.assign(globalThis, { setTimeout, setInterval, clearInterval });
  });
}

it.each(["a broker", "no broker"])(
  "hidden pages with slowed timers leave the start to the one that began it, with %s",
  async (broker) => {
    stoppedHostTiming.ms = 200;
    slowTimers(1_000);
    const opened = Array.from({ length: 2 }, () => {
      // A browser grants a lock in a task of its own, not in the timer that asked for it.
      const { locks } = new Page(world.registry.context());
      const tab = open({ locks, ...(broker === "no broker" && { openBroker: null }) });
      tab.loadMs = 2_500;
      return tab;
    });
    await within(6_000, Promise.all(opened.map(({ db }) => db.ready())));
    expect(opened.map(({ starts }) => starts).sort()).toEqual([0, 1]);
  },
);

it.each(["a broker", "no broker"])(
  "a page stops as its worker file loads, beside three that wait, with %s: only the time of a stopped page",
  async (broker) => {
    stoppedHostTiming.ms = 500;
    const options = broker === "no broker" ? { openBroker: null } : {};
    const page = new Page(world.registry.context());
    const tab = open({ ...options, locks: page.locks });
    tab.loadMs = 60_000;
    const create = "CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY)";
    const stopped = tab.db.execute(create);
    await until(() => tab.starts === 1);
    page.stop();
    const next = Array.from({ length: 3 }, () => open(options));
    await within(2_500, Promise.all(next.map(({ db }) => db.execute(create))));
    page.goOn();
    await within(2_000, stopped);
    await within(2_000, tab.db.execute("INSERT INTO t VALUES (1)"));
    expect((await next[0]?.db.query("SELECT id FROM t"))?.rows()).toEqual([{ id: 1 }]);
  },
);

const LOADS = [1, 3].flatMap((count) =>
  (["a broker", "no broker"] as const).map((broker) => [count, broker] as const),
);
function openLoading(count: number, broker: string, loadMs: number, file: Tab["file"]): Tab[] {
  stoppedHostTiming.ms = 200;
  return Array.from({ length: count }, () => {
    const tab = open({
      ...{ brokerBoundMs: 800, noBrokerHostWaitMs: 800, unresponsiveAfterMs: 800 },
      ...(broker === "no broker" && { openBroker: null }),
    });
    return Object.assign(tab, { loadMs, file });
  });
}
const startsOf = (opened: readonly Tab[]) => opened.reduce((sum, { starts }) => sum + starts, 0);

it.each(LOADS)(
  "a worker file that keeps coming is loaded once, however long it takes, in %i tab(s), with %s",
  async (count, broker) => {
    const opened = openLoading(count, broker, 5_000, () => sleep(4_200).then(() => true));
    await within(8_000, Promise.all(opened.map(({ db }) => db.query("SELECT 1"))));
    expect(startsOf(opened)).toBe(1);
  },
);

it.each(
  LOADS.flatMap(([count, broker]) =>
    ([false, true] as const).map((there) => [there, count, broker] as const),
  ),
)(
  "a worker that says nothing, its file complete: %s, is started again, in %i tab(s), with %s",
  async (there, count, broker) => {
    const opened = openLoading(count, broker, 60_000, () => Promise.resolve(there));
    await until(() => startsOf(opened) === 1);
    for (const tab of opened) tab.loadMs = 0;
    await within(3_000, Promise.all(opened.map(({ db }) => db.query("SELECT 1"))));
    expect(startsOf(opened)).toBe(2);
  },
);

it("a server never answers: only one worker of a call gets the long wait for a first byte", async () => {
  const waits: number[] = [];
  const tab = open({ brokerBoundMs: 200, unresponsiveAfterMs: 50 });
  tab.loadMs = 60_000;
  tab.file = async (_, __, firstMs) => {
    waits.push(firstMs);
    await sleep(firstMs);
    return null;
  };
  const call = () => expect(tab.db.query("SELECT 1")).rejects.toBeInstanceOf(OwnerUnreachableError);
  const began = performance.now();
  await call();
  // A first word within 200, 400, 800 and 1,600 ms, and once 1,600 ms for a byte.
  expect(performance.now() - began).toBeGreaterThan(4_500);
  expect(performance.now() - began).toBeLessThan(
    process.env.MINNOW_COVERAGE_RUN === "1" ? 12_000 : 5_800,
  );
  expect([waits, tab.starts]).toEqual([[1_600], 4]);
  // Each worker but the first may wait for the request of the one before, also in the next call.
  expect(tab.fileHangs).toEqual([false, true, true, true]);
  tab.file = undefined;
  tab.loadMs = 0;
  // Such a call starts the next worker, and 50 ms may be too short for its own answer.
  const works = () =>
    tab.db.query("SELECT 1").then(
      () => true,
      () => false,
    );
  await expect.poll(works, { timeout: 2_000 }).toBe(true);
  expect(tab.fileHangs.slice(4)).toEqual([true]);
  // Once a worker ran, the file did come.
  tab.kill();
  await until(() => tab.starts === 6, 5_000);
  expect(tab.fileHangs[5]).toBe(false);
});

it.each([
  [true, false],
  [false, true],
] as const)(
  "a worker is silent: whether its file came (%s) says if the next one must ask anew (%s)",
  async (came, anew) => {
    const tab = open({ brokerBoundMs: 200, unresponsiveAfterMs: 50 });
    tab.loadMs = 60_000;
    tab.file = () => {
      tab.loadMs = 0;
      return Promise.resolve(came);
    };
    expect((await within(3_000, tab.db.query("SELECT 1 AS one"))).rows()).toEqual([{ one: 1 }]);
    expect(tab.fileHangs).toEqual([false, anew]);
  },
);

it("a page closes while its worker file loads, with no broker: those that waited for it go on", async () => {
  stoppedHostTiming.ms = 500;
  const options = { openBroker: null, noBrokerHostWaitMs: 1_000, retryMs: 50 };
  const first = open(options);
  first.loadMs = 60_000;
  void first.db.ready().catch(() => undefined);
  await until(() => first.starts === 1);
  const waiting = [open(options), open(options)].map(({ db }) => db.query("SELECT 1 AS one"));
  await sleep(1_500);
  void first.db.close();
  for (const call of waiting) expect((await within(3_000, call)).rows()).toEqual([{ one: 1 }]);
});

it.each(
  [1, 2, 4].flatMap((count) =>
    (["a broker", "no broker"] as const).map((broker) => [count, broker] as const),
  ),
)(
  "a worker file that needs longer than its first tries have loads in the end, in %i tab(s), with %s",
  async (count, broker) => {
    stoppedHostTiming.ms = 200;
    const opened = Array.from({ length: count }, () => {
      const tab = open({
        ...{ brokerBoundMs: 600, noBrokerHostWaitMs: 600, unresponsiveAfterMs: 100 },
        ...(broker === "no broker" && { openBroker: null }),
      });
      // It has 600 ms, 1.2 s, then 2.4 s.
      tab.loadMs = 1_500;
      return tab;
    });
    const calls = opened.map(({ db }) => db.query("SELECT 1 AS one"));
    await sleep(1_500);
    expect(opened.map(({ db }) => db.status)).toEqual(opened.map(() => "connecting"));
    for (const call of calls) expect((await within(6_000, call)).rows()).toEqual([{ one: 1 }]);
    expect(opened.reduce((sum, { starts }) => sum + starts, 0)).toBe(3);
  },
);

it("a worker that never says a word: the calls fail once it had the longest time, and the next one works", async () => {
  const opened = [1, 2].map(() => {
    const tab = open({ brokerBoundMs: 200, unresponsiveAfterMs: 50 });
    tab.loadMs = 60_000;
    return tab;
  });
  stoppedHostTiming.ms = 200;
  const began = performance.now();
  await Promise.all(
    opened.map(({ db }) =>
      expect(db.query("SELECT 1")).rejects.toBeInstanceOf(OwnerUnreachableError),
    ),
  );
  // 200, 400, 800 and 1,600 ms; the second tab may then try for as long as the first one last did.
  expect(performance.now() - began).toBeGreaterThan(2_900);
  expect(performance.now() - began).toBeLessThan(
    process.env.MINNOW_COVERAGE_RUN === "1" ? 14_000 : 7_000,
  );
  for (const tab of opened) tab.loadMs = 0;
  for (const { db } of opened) await db.query("SELECT 1").catch(() => undefined);
  await until(() => opened.every(({ db }) => db.status === "ready"));
});

it("a page of a newer version leaves while its worker starts: it takes over from an older one when it is back", async () => {
  const window = new Window(world);
  const page = new Page(world.registry.context());
  const newer = { appVersion: 2, minAppVersion: 2 };
  const next = open({ ...newer, locks: page.locks, lifecycleTarget: window.target });
  next.loadMs = 100;
  void next.db.ready().catch(() => undefined);
  await until(() => next.starts === 1);
  window.document.dispatchEvent(new Event("freeze"));
  page.stop();
  const old = open({ appVersion: 1 });
  await within(2_000, old.db.execute("CREATE TABLE t (id INT PRIMARY KEY)"));
  page.goOn();
  window.document.dispatchEvent(new Event("resume"));
  await within(2_000, next.db.execute("ALTER TABLE t RENAME COLUMN id TO number"));
  await expect(old.db.query("SELECT 1")).rejects.toMatchObject({ reason: "appVersion" });
});

it("a stopped page that watched the last owner does not pass for the next one", async () => {
  const first = open();
  await first.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  const watching = openStoppable();
  const live = watching.tab.db.liveQuery("SELECT id FROM t");
  live.subscribe(() => undefined);
  await until(() => live.getSnapshot().status === "ready");
  await sleep(50);
  watching.page.stop();
  await first.db.close();
  const page = new Page(world.registry.context());
  page.stopsAt = hostLockName("db");
  const stopped = open({ locks: page.locks }).db.execute("INSERT INTO t VALUES (1)");
  await until(() => page.stopped);
  await within(9_000, open().db.execute("INSERT INTO t VALUES (2)"));
  page.goOn();
  watching.page.goOn();
  await stopped;
  await until(() => live.getSnapshot().rows.length === 2);
});

it.each([
  ["alone", false],
  ["beside another tab", true],
])("the worker of a page ends without a word as it starts, %s", async (_, beside) => {
  const create = "CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY)";
  const tab = open();
  const done = tab.db.execute(create);
  // The first thing that an owner takes, long before it is ready.
  await until(() => alive().length > 0);
  tab.kill();
  if (beside) await within(2_000, open().db.execute(create));
  await within(2_000, done);
});

it("the worker of an idle page ends without a word: the next owner serves the page, which can close", async () => {
  const tab = open();
  await tab.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  // Idle for long enough that it does not watch its owner any more.
  await sleep(LIVENESS_IDLE_RELEASE_MS + 100);
  expect(world.registry.query().pending).toEqual([]);
  tab.kill();
  const next = open();
  await within(2_000, next.db.execute("INSERT INTO t VALUES (1)"));
  const read = await within(2_000, tab.db.query("SELECT id FROM t"));
  expect(read.rows()).toEqual([{ id: 1 }]);
  await within(1_000, tab.db.close());
  await within(2_000, next.db.execute("INSERT INTO t VALUES (2)"));
});

const step = fc.oneof(
  { weight: 4, arbitrary: fc.record({ t: fc.constant("open" as const), broker: fc.nat(2) }) },
  { weight: 4, arbitrary: fc.record({ t: fc.constant("slowStart" as const) }) },
  { weight: 5, arbitrary: fc.record({ t: fc.constant("deploy" as const), leaves: fc.boolean() }) },
  {
    weight: 3,
    arbitrary: fc.record({
      t: fc.constant("badDeploy" as const),
      why: fc.constantFrom("unloaded", "fails"),
    }),
  },
  { weight: 6, arbitrary: fc.record({ t: fc.constant("stop" as const), page: fc.nat() }) },
  { weight: 3, arbitrary: fc.record({ t: fc.constant("stopAtGrant" as const) }) },
  {
    weight: 6,
    arbitrary: fc.record({
      t: fc.constant("leave" as const),
      page: fc.nat(),
      calls: fc.boolean(),
      ms: fc.nat(30),
    }),
  },
  { weight: 4, arbitrary: fc.record({ t: fc.constant("goOn" as const), page: fc.nat() }) },
  { weight: 7, arbitrary: fc.record({ t: fc.constant("closeHost" as const) }) },
  { weight: 2, arbitrary: fc.record({ t: fc.constant("close" as const), page: fc.nat() }) },
  { weight: 3, arbitrary: fc.record({ t: fc.constant("kill" as const), page: fc.nat() }) },
  {
    weight: 6,
    arbitrary: fc.record({
      t: fc.constant("killStart" as const),
      // At once in half of them: on a slow machine the worker is ready before any timer fires.
      ms: fc.oneof(fc.constant(0), fc.nat(8)),
    }),
  },
);
const history = fc.array(fc.tuple(step, fc.nat(60)), { minLength: 9, maxLength: 15 });
/** Within this time a page that runs has its answer, whatever the others do. */
const RECOVERS_MS = 6_000;

it.each(seedsFor("next-owner-stopped-pages", [0x570f, 0x5710]))(
  "any page may stop or leave at any moment: the others go on, and no write is lost or doubled (seed %i)",
  async (seed) => {
    stoppedHostTiming.ms = 300;
    Object.assign(loadTiming, { olderTabsMs: 300, longestMs: 1_000 });
    const reach = createReach("next-owner-stopped-pages", STOPPED_PAGE_STATES, { minimum: 2 });
    const errors = vi.spyOn(console, "error");
    onTestFinished(() => {
      errors.mockRestore();
    });
    let histories = 0;
    await fc.assert(
      fc.asyncProperty(history, async (steps) => {
        const entered = new Set<string>();
        const name = `history-${String(seed)}-${String(++histories)}`;
        world = new FullStorageWorld({ store: "OPFS", durability: "strict", name });
        interface Open {
          readonly page: Page;
          readonly tab: Tab;
          readonly window: Window;
          readonly live: LiveStore<{ n: number }>;
          readonly version: number;
          /** What it loaded instead, as a tab of a newer version runs the database. */
          reloaded: Open | null;
          stops: number;
          /** WebKit keeps it for the back button, without its locks. */
          left: boolean;
        }
        let pages: Open[] = [];
        const closing: Array<Promise<unknown>> = [];
        const stored = new Set<number>();
        const refused = new Set<number>();
        const writes: Array<Promise<unknown>> = [];
        /** Locks that a page took from one that runs. */
        const stolen: string[] = [];
        let id = 0;
        let current = 1;
        const add = (none: boolean, version = current): Open => {
          const page = new Page(world.registry.context());
          page.onsteal = (name) => {
            if (runs().some((other) => holds(other, name))) stolen.push(name);
          };
          const window = new Window(world);
          const tab = world.tab({
            announcements: true,
            lifecycleTarget: window.target,
            locks: page.locks,
            noBrokerHostWaitMs: 500,
            appVersion: version,
            minAppVersion: version,
            pagePort: (port) => page.port(port),
            ...(none ? { openBroker: null } : {}),
          });
          if (none) entered.add("a page without a broker");
          // For a live query the owner watches the page's lock, and ends a page that lost it.
          const live = tab.db.liveQuery<{ n: number }>("SELECT count(*)::int AS n FROM t");
          live.subscribe(() => undefined);
          const opened: Open = {
            ...{ page, tab, window, live, version },
            ...{ reloaded: null, stops: 0, left: false },
          };
          if (pages.some((other) => other.version !== version))
            entered.add("a page is of an older version than another");
          pages.push(opened);
          return opened;
        };
        const reload = (opened: Open): Open => {
          if (opened.reloaded === null) {
            close(opened);
            opened.reloaded = add(false);
          }
          return opened.reloaded;
        };
        const insert = async (opened: Open): Promise<void> => {
          const row = ++id;
          try {
            await opened.tab.db.execute("INSERT INTO t VALUES ($1)", [row]);
            stored.add(row);
          } catch (error) {
            // Only a page that was away may not learn what became of a write.
            if (!classifyError(error).mayHavePublished) refused.add(row);
            else if (opened.stops === 0) throw error;
            if (opened.reloaded !== null || opened.tab.db.status === "superseded")
              return insert(reload(opened));
            if (!(error instanceof SupersededError)) throw error;
            // Its worker did not start, and an older page is there: it says so until it tries again.
            await sleep(50);
            return insert(opened);
          }
        };
        /** Writes in `opened`, and expects the answer soon if it is not stopped meanwhile. */
        const write = async (opened: Open) => {
          const { stops, tab, page } = opened;
          const done = insert(opened);
          writes.push(done.catch(() => undefined));
          const late = await Promise.race([
            done.then(
              () => false,
              (error: unknown) => {
                if (opened.stops === stops) throw error;
                return false;
              },
            ),
            sleep(RECOVERS_MS).then(() => true),
          ]);
          if (late && opened.stops === stops && !page.stopped)
            throw new Error(`no answer for ${String(RECOVERS_MS)} ms: ${tab.db.status}`);
        };
        const goOn = (opened: Open) => {
          opened.page.goOn();
          if (!opened.left) return;
          opened.left = false;
          opened.window.dispatchEvent(new Event("pageshow"));
        };
        const leave = async (opened: Open, calls: boolean, ms: number) => {
          opened.stops++;
          opened.left = true;
          opened.window.dispatchEvent(new Event("pagehide"));
          if (calls) void write(opened).catch(() => undefined);
          await sleep(ms);
          opened.page.stop();
          opened.page.dropLocks(world.registry.context());
          entered.add(calls ? "a page calls as it leaves" : "a page leaves");
        };
        const holds = ({ page }: Open, name: string) =>
          world.registry
            .query()
            .held.some((lock) => lock.name === name && lock.clientId === page.id);
        const runs = () => pages.filter(({ page }) => !page.stopped);
        const close = (opened: Open | undefined) => {
          if (opened === undefined) return;
          pages = pages.filter((other) => other !== opened);
          closing.push(opened.tab.db.close().catch(() => undefined));
        };
        const hosting = () =>
          runs().find(({ tab }) => tab.hosts.at(-1)?.registration.confirmed === true);
        const run = async ([next]: (typeof steps)[number]) => {
          switch (next.t) {
            case "open":
              if (pages.length < 5) add(next.broker === 0);
              return;
            case "slowStart": {
              // Whichever page hosts next, the others wait for it.
              while (runs().length < 3) add(false);
              await Promise.all(runs().map(write));
              const waiting = runs().filter((opened) => opened !== hosting());
              for (const { tab } of waiting) tab.loadMs = 2 * stoppedHostTiming.ms;
              const starts = () => waiting.reduce((sum, { tab }) => sum + tab.starts, 0);
              const before = starts();
              close(hosting());
              await Promise.all(runs().map(write));
              if (starts() > before)
                entered.add(
                  "a worker file loads for longer than a stopped page may have the host lock",
                );
              for (const { tab } of waiting) tab.loadMs = 0;
              return;
            }
            case "deploy": {
              current++;
              const opened = add(false);
              opened.tab.loadMs = 50;
              if (!next.leaves) return;
              const starts = () => holds(opened, hostLockName(name));
              await until(starts, 1_000).catch(() => undefined);
              if (starts()) entered.add("a page of a newer version leaves while its worker starts");
              await leave(opened, false, 0);
              await write(add(false, current - 1));
              goOn(opened);
              return;
            }
            case "badDeploy": {
              if (runs().length === 0) add(false);
              const newest = Math.max(...runs().map(({ version }) => version));
              const others = runs().filter(({ version }) => version === newest);
              await Promise.all(others.map(write));
              const opened = add(false, current + 1);
              if (next.why === "unloaded") opened.tab.unloaded = true;
              else opened.tab.fails = new Error("This worker cannot start");
              for (let i = 0; i < 3; i++) {
                await sleep(40);
                await Promise.all(others.map(write));
              }
              expect(others.map(({ tab }) => tab.db.status)).not.toContain("superseded");
              if (opened.tab.starts > 0)
                entered.add("a page of a newer version cannot run the database");
              close(opened);
              return;
            }
            case "stop": {
              if (runs().length < 2) add(false);
              const opened = runs()[next.page % runs().length];
              if (opened === undefined) return;
              const hosts = opened === hosting();
              entered.add(hosts ? "a page that hosts stops" : "a connected page stops");
              opened.stops++;
              opened.page.stop();
              return;
            }
            case "leave": {
              if (runs().length < 2) add(false);
              const opened = runs()[next.page % runs().length];
              if (opened !== undefined) await leave(opened, next.calls, next.ms);
              return;
            }
            case "stopAtGrant": {
              // Nobody has the database: the next page that asks for it stops there.
              const host = hosting();
              if (host === undefined) return;
              const opened = add(false);
              opened.stops++;
              opened.page.stopsAt = hostLockName(name);
              await sleep(20);
              const others = runs().filter((other) => other !== host && other !== opened);
              for (const other of others) close(other);
              close(host);
              await until(() => opened.page.stopped, 2_000).catch(() => undefined);
              opened.page.stopsAt = null;
              if (opened.page.stopped) entered.add("a page stops as it is granted the host lock");
              return;
            }
            case "goOn": {
              const stopped = pages.filter(({ page }) => page.stopped);
              const opened = stopped[next.page % stopped.length];
              if (opened === undefined) return;
              entered.add(opened.left ? "a page comes back" : "a stopped page goes on");
              goOn(opened);
              return;
            }
            case "kill": {
              const opened = pages.filter(({ tab }) => tab.starts > 0).at(next.page % 2 ? 0 : -1);
              if (opened !== undefined) entered.add("a worker that runs ends");
              opened?.tab.kill();
              return;
            }
            case "killStart": {
              // The next owner ends before it is ready.
              if (runs().length < 2) add(false);
              const starts = new Map(pages.map((opened) => [opened, opened.tab.starts]));
              const starting = () =>
                pages.find((opened) => opened.tab.starts > (starts.get(opened) ?? 0));
              const before = new Set(alive());
              close(hosting());
              // One that ends before it said a word is like a slow network: only time shows it.
              const begun = () => alive().some((name) => !before.has(name));
              // It is ready a few milliseconds later.
              const bound = performance.now() + 500;
              while (!(starting() !== undefined && begun()) && performance.now() < bound)
                await sleep(0);
              const opened = starting();
              if (opened === undefined || !begun()) return;
              const { hosts } = opened.tab;
              const ready = hosts.length;
              if (next.ms > 0) await sleep(next.ms);
              if (hosts.length === ready) entered.add("a worker ends as it starts");
              opened.tab.kill();
              return;
            }
            case "closeHost":
              await until(() => hosting() !== undefined, 500).catch(() => undefined);
              if (runs().length < pages.length && hosting() !== undefined)
                entered.add("the host closes beside a stopped page");
              close(hosting());
              return;
            case "close":
              close(runs()[next.page % runs().length]);
          }
        };
        try {
          const first = world.tab();
          await first.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
          await first.db.close();
          add(false);
          for (const next of steps) {
            await run(next);
            const now = runs().map(write);
            await sleep(next[1]);
            await Promise.all(now);
          }
          for (const opened of pages) goOn(opened);
          // Once this one is ready, every page of an older version loads again.
          const newest = add(false);
          await write(newest);
          await Promise.all(pages.map(write));
          await Promise.all(writes);
          const answer = newest.tab.db.query<{ id: number }>("SELECT id FROM t");
          const rows = (await within(RECOVERS_MS, answer)).rows();
          const found = rows.map((row) => row.id);
          expect(stolen).toEqual([]);
          // An owner that hears what is not for it reports that.
          expect(errors.mock.calls.filter(([context]) => context === "protocol")).toEqual([]);
          expect(new Set(found).size).toBe(found.length);
          expect([...stored].filter((row) => !found.includes(row))).toEqual([]);
          expect(found.filter((row) => refused.has(row))).toEqual([]);
          const shows = () => pages.map(({ live }) => live.getSnapshot().rows[0]?.n);
          await until(() => shows().every((n) => n === found.length), RECOVERS_MS);
        } finally {
          for (const opened of pages) {
            goOn(opened);
            closing.push(opened.tab.db.close().catch(() => undefined));
          }
          await within(RECOVERS_MS, Promise.all(closing));
        }
        reach.recordHistory(entered);
      }),
      { seed, numRuns: 25, endOnFailure: true },
    );
    reach.assertReached();
  },
  240_000,
);

/** No timer of the page runs meanwhile, and those that are due run once it is back. */
const frozen = (ms: number): void => {
  const until = performance.now() + ms;
  while (performance.now() < until);
};

it.each(
  (["pagehide", "freeze"] as const).flatMap((event) =>
    (["alone", "beside an older tab", "while it waits for another tab's worker"] as const).flatMap(
      (where) => [50, 1_500].map((awayMs) => [event, where, awayMs] as const),
    ),
  ),
)(
  "%s as a worker file loads, %s: a page that is back after %i ms has the whole time for its calls",
  async (event, where, awayMs) => {
    const older = where === "beside an older tab" ? open({ appVersion: 1 }) : null;
    await older?.db.ready();
    const first = where === "while it waits for another tab's worker" ? open() : null;
    if (first !== null) {
      first.loadMs = awayMs + 1_500;
      void first.db.ready().catch(() => undefined);
      await until(() => first.starts === 1);
    }
    const window = new Window(world);
    const tab = open({
      ...(older === null ? {} : { appVersion: 2, minAppVersion: 2 }),
      ...{ brokerBoundMs: 1_000, unresponsiveAfterMs: 300, lifecycleTarget: window.target },
    });
    tab.loadMs = 60_000;
    const before = tab.db.query("SELECT 1").then(
      () => null,
      (error: unknown) => error,
    );
    if (first === null) await until(() => tab.starts === 1);
    else await sleep(100);
    const target = event === "freeze" ? window.document : window;
    target.dispatchEvent(new Event(event));
    await sleep(20);
    frozen(awayMs);
    // The file still needs longer than the time without an owner may last.
    tab.loadMs = 700;
    target.dispatchEvent(new Event(event === "freeze" ? "resume" : "pageshow"));
    expect((await within(5_000, tab.db.query("SELECT 1 AS one"))).rows()).toEqual([{ one: 1 }]);
    expect(await before).toBe(null);
  },
);

it("a page that leaves after a failed start: the time without an owner counts again from its return", async () => {
  const window = new Window(world);
  const options = { brokerBoundMs: 200, unresponsiveAfterMs: 1_000 };
  const tab = open({ ...options, lifecycleTarget: window.target });
  tab.fails = new Error("no storage yet");
  const call = tab.db.query("SELECT 1 AS one");
  await until(() => tab.starts === 1);
  await sleep(300);
  window.dispatchEvent(new Event("pagehide"));
  frozen(1_200);
  tab.fails = null;
  tab.loadMs = 150;
  window.dispatchEvent(new Event("pageshow"));
  expect((await within(2_000, call)).rows()).toEqual([{ one: 1 }]);
});
