/**
 * Live queries that wait for memory which other work keeps, where each of their runs is slow.
 *
 * Law (site docs, live queries, "When an update does not fit in the worker"): each says that it is
 * out of date, and tries again until it has its memory. The tries take a small part of the time,
 * however long one takes on this machine: at most a fifth. Within thirty seconds after the memory
 * came back, each shows its rows.
 *
 * The clock moves here: a slow run is one that takes long by that clock.
 */
import { afterAll, expect, it, vi } from "vitest";
import { until as pollUntil } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

const reach = createReach("live queries that wait for memory with slow runs", [
  "several at once",
  "runs of more than a second",
  "each tried again",
]);
afterAll(() => reach.assertReached());

for (const seed of seedsFor("next-live-rests", [0x4e101, 0x4e102, 0x4e103, 0x4e104]))
  it(`their tries leave the time to others (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const real = performance.now.bind(performance);
    let ahead = 0;
    const clock = vi.spyOn(performance, "now").mockImplementation(() => real() + ahead);
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    const owner = await publicOwner({ capBytes: 40 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const live = owner.engine.live ?? expect.unreachable("no live runtime");
    const { governor } = owner.core.harness;
    let cursor: (() => void) | null = null;
    /** Keeps most of the memory, as a cursor that nobody reads on. */
    const openCursor = async () => {
      const grant = await governor.admit({
        label: "an open cursor",
        minimumBytes: 30_000_000,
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
    /** Lets seconds of the clock go by until `done`, beside what the runs take. */
    const seconds = async (most: number, done: () => boolean) => {
      for (let at = 0; at < most && !done(); at++) {
        ahead += 1_000;
        vi.advanceTimersByTime(1_000);
        await new Promise((resolve) => setTimeout(resolve, 5));
        await pollUntil(quiet, 25_000, 2);
      }
    };
    try {
      const count = 1 + Math.floor(random() * 5),
        slow = Math.floor(500 + 2_500 * random());
      if (count > 1) reach.reach("several at once");
      if (slow > 1_000) reach.reach("runs of more than a second");
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)");
      await db.execute(
        "INSERT INTO t SELECT i, 0, repeat('x', 5000) || i FROM generate_series(1, 1500) g(i)",
      );
      const stores = Array.from({ length: count }, (_, at) => {
        const store = db.liveQuery(`SELECT * FROM t ORDER BY id LIMIT ${String(1500 - at)}`, []);
        store.subscribe(() => undefined);
        return store;
      });
      const current = (v: number) =>
        stores.every((store) => {
          const { status, rows } = store.getSnapshot();
          return status === "ready" && rows[0]?.v === v;
        });
      await pollUntil(() => current(0) && quiet(), 25_000, 5);
      // The runs after the commit find the cursor open.
      let goOn: () => void = () => undefined;
      const opened = new Promise<void>((resolve) => {
        goOn = resolve;
      });
      const openSession = owner.engine.openSession.bind(owner.engine);
      const tried = new Map<string, number>();
      vi.spyOn(owner.engine, "openSession").mockImplementation((...of) => {
        const session = openSession(...of);
        if (of[0] !== "live") return session;
        const begin = session.begin.bind(session),
          plan = session.plan.bind(session);
        session.begin = async (...how) => {
          await opened;
          await begin(...how);
          ahead += slow;
        };
        session.plan = (sql, ...rest) => {
          tried.set(sql, (tried.get(sql) ?? 0) + 1);
          return plan(sql, ...rest);
        };
        return session;
      });
      await db.execute("UPDATE t SET v = 1 WHERE id = 1");
      cursor = await openCursor();
      goOn();
      const told = () => stores.every((store) => store.getSnapshot().status === "error");
      await seconds(120, told);
      expect(told()).toBe(true);

      tried.clear();
      const from = performance.now(),
        { runs } = live.stats;
      await seconds(120, () => false);
      const took = (live.stats.runs - runs) * slow;
      expect(told()).toBe(true);
      expect(took / (performance.now() - from)).toBeLessThanOrEqual(0.21);
      if (tried.size === count) reach.reach("each tried again");

      cursor();
      cursor = null;
      const back = performance.now();
      await seconds(60, () => current(1));
      expect(current(1)).toBe(true);
      expect(performance.now() - back).toBeLessThanOrEqual(30_000);
      for (const store of stores) await store.close();
    } finally {
      cursor?.();
      vi.useRealTimers();
      await owner.close();
      vi.restoreAllMocks();
      clock.mockRestore();
    }
    expect(governor.usedBytes).toBe(0);
  });
