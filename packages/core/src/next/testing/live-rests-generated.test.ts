/**
 * Live queries that wait for memory which other work keeps, where each of their runs is slow.
 *
 * Law (site docs, live queries, "When an update does not fit in the worker"): each says that it is
 * out of date, and tries again until it has its memory. The tries take a small part of the time,
 * however long one takes on this machine: at most a fifth. After all the memory came back each
 * shows its rows, and needs no more than one run for that. A quick query beside slow ones waits for
 * no rest of theirs.
 *
 * The clock moves here: a slow run is one that takes long by that clock.
 */
import { afterAll, expect, it, vi } from "vitest";
import { until as pollUntil } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

const reach = createReach("live queries that wait for memory with slow runs", [
  "several at once",
  "runs of more than a second",
  "each tried again",
  "a quick one beside slow ones",
]);
afterAll(() => reach.assertReached());

for (const seed of seedsFor("next-live-rests", [0x4e101, 0x4e102, 0x4e103, 0x4e104]))
  it(`their tries leave the time to others (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const count = 1 + Math.floor(random() * 5),
      beside = seed % 2 === 0,
      slow = Math.floor(beside ? 3_000 + 4_000 * random() : 500 + 2_500 * random());
    const real = performance.now.bind(performance);
    let ahead = 0;
    const clock = vi.spyOn(performance, "now").mockImplementation(() => real() + ahead);
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    const owner = await publicOwner({ capBytes: 40 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const live = owner.engine.live ?? expect.unreachable("no live runtime");
    const { governor } = owner.core.harness;
    let cursor: (() => void) | null = null;
    /** Keeps `bytes`, as a cursor that nobody reads on. */
    const openCursor = async (bytes: number) => {
      const grant = await governor.admit({
        label: "an open cursor",
        minimumBytes: bytes,
        spillable: false,
      });
      const ended = governor.waitForCaller(() => ({ grants: [grant] }));
      return () => {
        ended();
        grant.close();
      };
    };
    const quiet = () =>
      live.stats.dirty + live.stats.running + live.stats.waiting === 0 &&
      live.seenLsn === live.feed.probe();
    /** Small cursors come and go all the time: what they leave is more now and less then. */
    let small: (() => void) | null = null;
    const passes = async () => {
      const next = await openCursor(Math.floor((64 + 448 * random()) * 1024));
      small?.();
      small = next;
    };
    /** Lets seconds of the clock go by until `done`, beside what the runs take. */
    const seconds = async (most: number, done: () => boolean) => {
      for (let at = 0; at < most && !done(); at++) {
        if (beside) await passes();
        ahead += 1_000;
        vi.advanceTimersByTime(1_000);
        await new Promise((resolve) => setTimeout(resolve, 5));
        await pollUntil(quiet, 25_000, 2);
      }
    };
    try {
      if (count > 1) reach.reach("several at once");
      if (slow > 1_000) reach.reach("runs of more than a second");
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)");
      await db.execute(
        "INSERT INTO t SELECT i, 0, repeat('x', 5000) || i FROM generate_series(1, 1500) g(i)",
      );
      await db.execute("CREATE TABLE s (id INTEGER PRIMARY KEY, v INTEGER)");
      await db.execute("INSERT INTO s VALUES (1, 0)");
      const quickSql = "SELECT * FROM s";
      const stores = Array.from({ length: count }, (_, at) => {
        const store = db.liveQuery(`SELECT * FROM t ORDER BY id LIMIT ${String(1500 - at)}`, []);
        store.subscribe(() => undefined);
        return store;
      });
      const quick = beside ? db.liveQuery(quickSql, []) : null;
      quick?.subscribe(() => undefined);
      if (quick !== null) stores.push(quick);
      const shows = (store: (typeof stores)[number], v: number) => {
        const { status, rows } = store.getSnapshot();
        return status === "ready" && rows[0]?.v === v;
      };
      const current = (v: number) => stores.every((store) => shows(store, v));
      await pollUntil(() => current(0) && quiet(), 25_000, 5);
      // The runs after the commit find the cursor open.
      let goOn: () => void = () => undefined;
      const opened = new Promise<void>((resolve) => {
        goOn = resolve;
      });
      const openSession = owner.engine.openSession.bind(owner.engine);
      const tried = new Map<string, number>();
      const quickPlans = new WeakSet();
      vi.spyOn(owner.engine, "openSession").mockImplementation((...of) => {
        const session = openSession(...of);
        if (of[0] !== "live") return session;
        const begin = session.begin.bind(session),
          plan = session.plan.bind(session);
        session.begin = async (...how) => {
          await opened;
          await begin(...how);
        };
        session.plan = (sql, ...rest) => {
          tried.set(sql, (tried.get(sql) ?? 0) + 1);
          if (sql !== quickSql) ahead += slow;
          const made = plan(sql, ...rest);
          if (sql === quickSql) quickPlans.add(made);
          return made;
        };
        return session;
      });
      // The quick one lacks next to nothing each time, so whatever a small cursor gives back wakes it.
      const readSet = owner.engine.readSet.bind(owner.engine);
      const planted = vi.spyOn(owner.engine, "readSet").mockImplementation((of) => {
        if (quickPlans.has(of))
          throw new MemoryAdmissionError("plan", 2, 1, "needs memory other statements hold");
        return readSet(of);
      });
      await db.execute("UPDATE t SET v = 1 WHERE id = 1");
      await db.execute("UPDATE s SET v = 1 WHERE id = 1");
      cursor = await openCursor(30_000_000);
      goOn();
      const told = () => stores.every((store) => store.getSnapshot().status === "error");
      await seconds(120, told);
      expect(told(), "each says it").toBe(true);

      tried.clear();
      const from = performance.now();
      const slowTries = () =>
        [...tried].reduce((sum, [sql, times]) => sum + (sql === quickSql ? 0 : times), 0);
      await seconds(120, () => false);
      const took = slowTries() * slow;
      expect(told(), "no memory came back").toBe(true);
      expect(took / (performance.now() - from)).toBeLessThanOrEqual(0.21);
      if (tried.size === stores.length) reach.reach("each tried again");

      if (quick !== null) {
        // A slow one has just tried. The quick one has its memory from now on; nothing tells of it.
        const before = slowTries();
        await seconds(60, () => slowTries() > before);
        planted.mockRestore();
        const free = performance.now();
        await seconds(60, () => shows(quick, 1));
        expect(shows(quick, 1), "the quick one").toBe(true);
        expect(performance.now() - free).toBeLessThanOrEqual(5_000);
        reach.reach("a quick one beside slow ones");
      }
      planted.mockRestore();

      cursor();
      cursor = null;
      const back = performance.now();
      await seconds(60, () => current(1));
      expect(current(1), "all of them").toBe(true);
      // They run one after the other, and once is enough for each.
      expect(performance.now() - back).toBeLessThanOrEqual(count * slow + 5_000);
      for (const store of stores) await store.close();
    } finally {
      (small as (() => void) | null)?.();
      cursor?.();
      vi.useRealTimers();
      await owner.close();
      vi.restoreAllMocks();
      clock.mockRestore();
    }
    expect(governor.usedBytes).toBe(0);
  });
