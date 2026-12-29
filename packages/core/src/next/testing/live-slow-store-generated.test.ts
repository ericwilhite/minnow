/**
 * Live queries over a store that takes a while to store each commit, while several statements
 * change one row.
 *
 * Law: extensions/live-queries.mdx ("Results of one commit appear together": the last commit always
 * arrives) and sql/changing-keys.mdx (`onKeyChanges`). Once the runtime has nothing
 * left to do, every live result in every tab equals a fresh read, and every tab has heard of every
 * changed key, in order. The runtime hears of a commit before it is stored, and under strict
 * durability a run reads only what is stored: what a run did not read must be read by another one,
 * without waiting for the next commit.
 *
 * Each round, one statement or transaction changes a row, its key or not, and others change that row
 * by its old key and add children of it. In some rounds two tables are made, one after the other, and
 * a live query waits for the second. They start while the first one runs, so they wait for it,
 * and are often told of while a run waits for the first one to be stored. The store delays each flush
 * of its log by a random time, over the simulated IndexedDB and over OPFS files.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach, LIVE_SLOW_STORE_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { sleep, until as pollUntil } from "../async.test-support.js";
import type { KeyChange } from "../owner/api.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { LiveStore } from "../owner/live-store.js";
import type { StorageBackend } from "../storage/contract.js";
import { StoreQuotaError } from "../storage-errors.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { SimDisk, SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import { Harness } from "../write/test-support.js";
import { gatedBackend } from "./gated-storage.fixture.js";
import { WITH_FORWARDS } from "./live-runtime.test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: 120_000 });

const reach = createReach("live queries over a slow store", LIVE_SLOW_STORE_REACH);
afterAll(() => {
  reach.assertReached();
});
const until = (check: () => boolean) => pollUntil(check, 20_000, 1);
const ROUNDS = 12;
/** The longest that a flush is delayed, in milliseconds. */
const SLOW_MS = 8;
/** Many more runs than the live queries of a page need for one round. */
const MOST_RUNS = 1_000;

const STORES = {
  IndexedDB: () =>
    createIndexedDbBackend({
      database: () => simIndexedDb(new SimDisk()),
      name: "slow",
      locks: new SimLocks(),
    }),
  OPFS: () => {
    const disk = new SimDisk();
    return createOpfsBackend({
      name: "slow",
      locks: new SimLocks(),
      directory: {
        getFileHandle: async (name) => ({
          createSyncAccessHandle: async () => disk.open(name, true),
        }),
      },
    });
  },
} satisfies Record<string, () => StorageBackend>;

/** An owner whose store runs `flushes` before each flush of its log, and `tabs` pages. */
async function open(store: keyof typeof STORES, tabs: number, flushes: () => Promise<void>) {
  const harness = new Harness("strict", "memory");
  Object.defineProperty(harness, "backend", {
    value: gatedBackend(STORES[store](), "flushLog", flushes),
  });
  const owner = await publicOwner({
    core: new StorageCore(undefined, undefined, harness),
    keyForwarding: WITH_FORWARDS,
  });
  const { live } = owner.engine;
  if (live === undefined) throw new Error("Missing live runtime");
  const page = async () => {
    const client = new ProtocolClient();
    const { port1, port2 } = new MessageChannel();
    owner.server.accept(port1);
    await client.connect(port2);
    return new MinnowDatabaseClient(client, { ready: Promise.resolve() });
  };
  const first = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const pages: [MinnowDatabaseClient, ...MinnowDatabaseClient[]] = [first];
  while (pages.length < tabs) pages.push(await page());
  /** It shows nothing, and only wants to hear of keys. */
  const listener = await page();
  return {
    ...{ owner, live, pages, listener },
    /** The runtime has heard of every commit and has nothing left to do. */
    rest: () =>
      until(() => {
        const { dirty, running, waiting } = live.stats;
        return dirty + running + waiting === 0 && live.seenLsn === live.feed.probe();
      }),
    close: async () => {
      await Promise.all([...pages, listener].map((page) => page.close()));
      await owner.close();
    },
  };
}

interface Watched {
  readonly name: string;
  readonly page: MinnowDatabaseClient;
  readonly sql: string;
  readonly params: readonly string[];
  readonly store: Pick<LiveStore<Record<string, unknown>>, "getSnapshot" | "subscribe" | "close">;
}

for (const seed of seedsFor(
  "next-live-slow-store",
  Array.from({ length: 8 }, (_, at) => 0x51_0e + at),
))
  it(`shows every commit in the end (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const on = seed % 2 === 0 ? "IndexedDB" : "OPFS";
    const tabs = 1 + (Math.floor(seed / 2) % 2);
    reach.reach(on);
    reach.reach(tabs === 1 ? "one tab" : "two tabs");
    const { owner, live, pages, listener, rest, close } = await open(on, tabs, () =>
      sleep(int(SLOW_MS)),
    );
    let runs = 0;
    const openSession = owner.engine.openSession.bind(owner.engine);
    vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      if (args[0] !== "live") return openSession(...args);
      // Such runs would follow each other without a pause, and the test would never go on.
      if (++runs > MOST_RUNS) throw new Error("Live queries run again and again");
      const session = openSession(...args);
      const pin = session.pinSnapshot.bind(session);
      session.pinSnapshot = () => {
        pin();
        if ((session.snapshotLsn ?? Infinity) < live.seenLsn)
          reach.reach("a run read less than the runtime had heard of");
      };
      return session;
    });
    const [db] = pages;
    const any = () => pages[int(pages.length)] ?? db;
    const watch = (
      name: string,
      page: MinnowDatabaseClient,
      sql: string,
      params: string[] = [],
      keyed = false,
    ): Watched => {
      const store = keyed
        ? page.liveQuery<{ k: string }>(sql, params, { key: "k", table: "item" })
        : page.liveQuery<Record<string, unknown>>(sql, params);
      store.subscribe(() => undefined);
      return { name, page, sql, params, store };
    };
    const compare = async (all: readonly Watched[], label: string) => {
      for (const { name, page, sql, params, store } of all) {
        const now = store.getSnapshot();
        expect(now.status, `${label}: ${name}`).toBe("ready");
        const fresh = (await page.query(sql, params)).rows();
        expect(now.rows, `${label}: ${name}`).toEqual(fresh);
      }
    };
    try {
      await db.execute("CREATE TABLE item (k TEXT PRIMARY KEY, v TEXT, done BOOLEAN)");
      await db.execute(
        "CREATE TABLE part (id INTEGER PRIMARY KEY, item TEXT REFERENCES item (k) ON UPDATE CASCADE)",
      );
      const listeners = [...pages, listener];
      const heard = listeners.map((): KeyChange[] => []);
      for (const [at, page] of listeners.entries())
        await page.onKeyChanges((changes) => void heard[at]?.push(...changes));
      const always = pages.flatMap((page) => [
        watch("the list", page, "SELECT k, v FROM item ORDER BY k"),
        watch("the keyed list", page, "SELECT k, v, done FROM item ORDER BY k", [], true),
        watch(
          "the join",
          page,
          "SELECT p.id, i.k, i.v FROM part p LEFT JOIN item i ON i.k = p.item ORDER BY p.id",
        ),
        watch("the count", page, "SELECT count(*)::int AS n FROM item WHERE done"),
      ]);
      const moved: Array<readonly [string, string]> = [];
      let parts = 0;
      for (let round = 1; round <= ROUNDS; round++) {
        const old = `old${String(round)}`,
          key = `new${String(round)}`,
          label = `round ${String(round)}`;
        runs = 0;
        await db.execute("INSERT INTO item VALUES ($1, 'first', false)", [old]);
        const forms = pages.map((page) =>
          watch("the form", page, "SELECT * FROM item WHERE k = $1", [old]),
        );
        await until(() => forms.every(({ store }) => store.getSnapshot().status === "ready"));
        if (random() < 0.7) await rest();
        if ((round + seed) % 3 === 0) {
          const [other, table] = [`other${String(round)}`, `later${String(round)}`];
          const later = watch("the table made later", any(), `SELECT * FROM ${table}`);
          await until(() => later.store.getSnapshot().status === "error");
          const making = { other: true };
          const before = db.execute(`CREATE TABLE ${other} (a INTEGER)`);
          void before.then(() => (making.other = false));
          await sleep(int(4));
          if (making.other) reach.reach("a schema change beside another one");
          await Promise.all([before, any().execute(`CREATE TABLE ${table} (a INTEGER)`)]);
          await rest();
          await compare([later], label);
          await later.store.close();
        }

        const moves = random() < 0.5;
        reach.reach(moves ? "a key changed" : "only values changed");
        if (moves) moved.push([old, key]);
        const change: [string, string[]] = moves
          ? ["UPDATE item SET k = $1, done = true WHERE k = $2", [key, old]]
          : ["UPDATE item SET done = true WHERE k = $1", [old]];
        const first =
          random() < 0.5
            ? db.execute(...change)
            : db.transaction(async (tx) => {
                await tx.execute(...change);
                await tx.execute("UPDATE item SET v = 'second' WHERE k = $1", [old]);
              });
        const under = { way: true };
        void first.then(() => (under.way = false));
        // The others start one after the other, and do not wait for each other either.
        const others: Array<Promise<unknown>> = [];
        for (let count = 1 + int(3); count > 0; count--) {
          await sleep(int(4));
          if (under.way) reach.reach("a second writer beside the first one");
          const page = any();
          if (random() < 0.6)
            others.push(
              page.execute("UPDATE item SET v = v || $1, done = NOT done WHERE k = $2", [
                ` and ${String(count)}`,
                old,
              ]),
            );
          else {
            reach.reach("a child by the old key");
            others.push(page.execute("INSERT INTO part VALUES ($1, $2)", [++parts, old]));
          }
        }
        await Promise.all([first, ...others]);
        await rest();
        await compare([...always, ...forms], label);
        for (const [at, changes] of heard.entries())
          await pollUntil(() => changes.length >= moved.length, 5_000, 1).catch(() =>
            expect(
              changes.map(({ from, to }) => [from, to]),
              `${label}: tab ${String(at + 1)} heard of the keys`,
            ).toEqual(moved),
          );
        for (const changes of heard)
          expect(changes.map(({ from, to }) => [from, to])).toEqual(moved);
        await Promise.all(forms.map(({ store }) => store.close()));
      }
      await Promise.all(always.map(({ store }) => store.close()));
    } finally {
      await close();
    }
  });

it.each(["IndexedDB", "OPFS"] as const)(
  "a commit that full storage refuses on %s makes no live query run for ever",
  async (on) => {
    let flush = () => Promise.resolve();
    const { owner, live, pages, rest, close } = await open(on, 1, () => flush());
    let runs = 0;
    const openSession = owner.engine.openSession.bind(owner.engine);
    vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      // Such runs would follow each other without a pause, and the test would never go on.
      if (args[0] === "live" && ++runs > 50) throw new Error("It runs again and again");
      return openSession(...args);
    });
    const [db] = pages;
    try {
      await db.execute("CREATE TABLE item (k TEXT PRIMARY KEY, v TEXT)");
      await db.execute("INSERT INTO item VALUES ('a', 'first')");
      const list = db.liveQuery("SELECT k, v FROM item");
      list.subscribe(() => undefined);
      await until(() => list.getSnapshot().status === "ready");
      await rest();
      flush = async () => {
        await sleep(20);
        throw new StoreQuotaError("full");
      };
      await expect(db.execute("UPDATE item SET v = 'second'")).rejects.toThrow();
      await rest();
      const before = live.stats.runs;
      await sleep(100);
      expect(live.stats.runs).toBe(before);
      expect(list.getSnapshot()).toMatchObject({
        status: "ready",
        rows: [{ k: "a", v: "first" }],
      });
      await list.close();
    } finally {
      await close();
    }
  },
);
