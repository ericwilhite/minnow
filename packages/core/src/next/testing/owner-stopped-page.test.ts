/**
 * A page that stops without a word: an open `alert()`, a debugger, a long task. None of its code runs,
 * and no lifecycle event comes before. Law (election.ts "Locks", owner/web-locks.ts): it keeps no
 * other tab from the database, for as long as it is stopped, and works again afterwards. So does a
 * page that WebKit kept for the back button, without the locks that it held, and one whose worker
 * the browser ended.
 */
import * as fc from "fast-check";
import { afterEach, beforeEach, expect, it } from "vitest";
import { createReach, STOPPED_PAGE_STATES } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { sleep, until } from "../async.test-support.js";
import { classifyError } from "../owner/classify-error.js";
import { stoppedHostTiming } from "../owner/connector.js";
import { hostLockName, LIVENESS_IDLE_RELEASE_MS, ownerAliveLockName } from "../owner/election.js";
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
const production = { ...stoppedHostTiming };
beforeEach(() => {
  world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  tabs = [];
});
afterEach(async () => {
  Object.assign(stoppedHostTiming, production);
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
        return this.context.request(name, options, async (lock) => {
          if (lock !== null && this.stopsAt === name) {
            this.stopsAt = null;
            this.stop();
          }
          await this.#stopped;
          return callback(lock);
        });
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
    .filter((name) => name.startsWith(ownerAliveLockName("db", "")));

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

it.each([
  ["a page that hosted", true, "a broker"],
  ["a connected page", false, "a broker"],
  ["a page that hosted", true, "no broker"],
  ["a connected page", false, "no broker"],
])(
  "%s comes back without its locks (%#): each read is answered at once",
  async (_, hosts, broker) => {
    const window = new Window(world);
    const page = new Page(world.registry.context());
    const other = open();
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
    page.dropLocks(world.registry.context());
    await other.db.execute("INSERT INTO t VALUES (1)");
    await sleep(50);
    window.dispatchEvent(new Event("pageshow"));
    for (let i = 0; i < 4; i++) {
      const read = await within(2_000, tab.db.query("SELECT id FROM t"));
      expect(read.rows(), `read ${String(i)}`).toEqual([{ id: 1 }]);
    }
    await until(() => live.getSnapshot().rows.length === 1);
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
  { weight: 6, arbitrary: fc.record({ t: fc.constant("stop" as const), page: fc.nat() }) },
  { weight: 3, arbitrary: fc.record({ t: fc.constant("stopAtGrant" as const) }) },
  { weight: 2, arbitrary: fc.record({ t: fc.constant("goOn" as const), page: fc.nat() }) },
  { weight: 7, arbitrary: fc.record({ t: fc.constant("closeHost" as const) }) },
  { weight: 2, arbitrary: fc.record({ t: fc.constant("close" as const), page: fc.nat() }) },
  { weight: 3, arbitrary: fc.record({ t: fc.constant("kill" as const), page: fc.nat() }) },
  { weight: 3, arbitrary: fc.record({ t: fc.constant("killStart" as const), ms: fc.nat(8) }) },
);
const history = fc.array(fc.tuple(step, fc.nat(60)), { minLength: 8, maxLength: 14 });
/** Within this time a page that runs has its answer, whatever the others do. */
const RECOVERS_MS = 6_000;

it.each(seedsFor("next-owner-stopped-pages", [0x570f, 0x5710]))(
  "any page may stop at any moment: the others go on, and no write is lost or doubled (seed %i)",
  async (seed) => {
    stoppedHostTiming.ms = 300;
    const reach = createReach("next-owner-stopped-pages", STOPPED_PAGE_STATES, { minimum: 2 });
    await fc.assert(
      fc.asyncProperty(history, async (steps) => {
        const entered = new Set<string>();
        world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
        interface Open {
          readonly page: Page;
          readonly tab: Tab;
          stops: number;
        }
        let pages: Open[] = [];
        const closing: Array<Promise<unknown>> = [];
        const stored = new Set<number>();
        const refused = new Set<number>();
        const writes: Array<Promise<unknown>> = [];
        let id = 0;
        const add = (none: boolean) => {
          const page = new Page(world.registry.context());
          const tab = world.tab({
            announcements: true,
            locks: page.locks,
            noBrokerHostWaitMs: 500,
            pagePort: (port) => page.port(port),
            ...(none ? { openBroker: null } : {}),
          });
          if (none) entered.add("a page without a broker");
          const opened = { page, tab, stops: 0 };
          pages.push(opened);
          return opened;
        };
        /** Writes in `opened`, and expects the answer soon if it is not stopped meanwhile. */
        const write = async (opened: Open) => {
          const row = ++id;
          const { stops, tab, page } = opened;
          const done = tab.db.execute("INSERT INTO t VALUES ($1)", [row]).then(
            () => stored.add(row),
            (error: unknown) => {
              if (!classifyError(error).mayHavePublished) refused.add(row);
              throw error;
            },
          );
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
            case "stopAtGrant": {
              // Nobody has the database: the next page that asks for it stops there.
              const host = hosting();
              if (host === undefined) return;
              const opened = add(false);
              opened.stops++;
              opened.page.stopsAt = hostLockName("db");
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
              entered.add("a stopped page goes on");
              opened.page.goOn();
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
              if (opened === undefined) return;
              const { hosts } = opened.tab;
              const ready = hosts.length;
              await sleep(2 + next.ms);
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
          await add(false).tab.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
          for (const next of steps) {
            await run(next);
            const now = runs().map(write);
            await sleep(next[1]);
            await Promise.all(now);
          }
          for (const { page } of pages) page.goOn();
          await Promise.all([add(false), ...pages].map(write));
          await Promise.all(writes);
          const last = pages[0]?.tab.db;
          const answer = last?.query<{ id: number }>("SELECT id FROM t");
          const rows = (
            await within(RECOVERS_MS, answer ?? Promise.reject(new Error("no page")))
          ).rows();
          const found = rows.map((row) => row.id);
          expect(new Set(found).size).toBe(found.length);
          expect([...stored].filter((row) => !found.includes(row))).toEqual([]);
          expect(found.filter((row) => refused.has(row))).toEqual([]);
        } finally {
          for (const { page, tab } of pages) {
            page.goOn();
            closing.push(tab.db.close().catch(() => undefined));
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
