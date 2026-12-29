/**
 * A live query whose result is larger than all that the worker keeps for live queries, on a page
 * with others, while their table is written.
 *
 * Law (site docs, live queries, "When a result is too large"): its run stops as soon as it is over
 * that size. It then rests ten times as long as the run took, from 2 to 60 seconds, also when its
 * tables change; new parameters or `refresh()` start it at once. It recovers after that wait when
 * the result fits again. The other queries of the page do not wait for it.
 *
 * The clock of the owner is moved here, so that a run takes as long as the test says.
 */
import { afterAll, expect, it, vi } from "vitest";
import { until as pollUntil } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { LiveStore } from "../owner/live-store.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

const SHAPES = {
  "plain rows": "SELECT id, v FROM t",
  "sorted rows": "SELECT id, v FROM t ORDER BY v DESC, id",
  "joined rows": "SELECT t.id, t.v, k.n FROM t JOIN k ON k.id = t.id % 7 ORDER BY t.id",
  "a result without end": "SELECT a.id, b.id AS other, a.v FROM t a CROSS JOIN t b",
} as const;
type Shape = keyof typeof SHAPES;
const COSTS = { short: 5, middling: 900, long: 15_000 } as const;
type Cost = keyof typeof COSTS;
const reach = createReach("live queries that are too large", [
  ...(Object.keys(SHAPES) as Shape[]),
  ...(Object.keys(COSTS) as Cost[]),
  "shown before it grew",
  "a first load",
  "ran beside the others",
  "rested while its table changed",
  "went on after a rest",
  "went on by refresh()",
  "new parameters while it rests",
]);
afterAll(() => reach.assertReached());

const until = (check: () => boolean) => pollUntil(check, 20_000, 1);
const MIB = 1 << 20;
const TEXT = 20_000;
const ROW_BYTES = TEXT + 100;
interface Attempt {
  readonly from: number;
  to: number;
  rows: number;
  readonly first: number;
}
const rest = (ran: number) => Math.min(60_000, Math.max(2_000, 10 * ran));

for (const seed of seedsFor(
  "next-live-too-large",
  Array.from({ length: 16 }, (_, at) => 0x70a1 + at),
))
  it(`a result that can never fit does not slow the others (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const real = performance.now.bind(performance);
    let ahead = 0;
    const now = () => real() + ahead;
    const clock = vi.spyOn(performance, "now").mockImplementation(now);
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    const capBytes = ([48, 64, 96][int(3)] ?? 48) * MIB;
    const owner = await publicOwner({ capBytes });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const live = owner.engine.live;
    if (live === undefined) throw new Error("Missing live runtime");
    const pass = async (seconds: number) => {
      for (let second = 0; second < seconds; second++) {
        ahead += 1_000;
        vi.advanceTimersByTime(1_000);
        await new Promise((resolve) => setTimeout(resolve, 2));
      }
    };
    const idle = () =>
      live.stats.running + live.stats.waiting === 0 && live.seenLsn === live.feed.probe();

    const shape = (Object.keys(SHAPES) as Shape[])[seed % 4] ?? "plain rows";
    const cost = (Object.keys(COSTS) as Cost[])[int(3)] ?? "short";
    reach.reach(shape);
    reach.reach(cost);
    const sql = SHAPES[shape];
    // Every run of the large one: how long it took, and the rows it made.
    const attempts: Attempt[] = [];
    let beside: (() => Promise<void>) | null = null;
    const openSession = owner.engine.openSession.bind(owner.engine);
    vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      const session = openSession(...args);
      if (args[0] !== "live") return session;
      const from = now();
      const plan = session.plan.bind(session),
        run = session.run.bind(session),
        close = session.close.bind(session);
      let attempt: Attempt | null = null;
      vi.spyOn(session, "plan").mockImplementation((text) => {
        if (text === sql) attempts.push((attempt = { from, to: from, rows: 0, first: now() }));
        return plan(text);
      });
      vi.spyOn(session, "run").mockImplementation((...input) => {
        const execution = run(...input),
          mine = attempt;
        if (mine === null) return execution;
        const next = execution.results.next.bind(execution.results);
        vi.spyOn(execution.results, "next").mockImplementation(async () => {
          const frame = await next();
          if (mine.rows === 0) {
            ahead += COSTS[cost];
            // Stopped here, a sort cannot give the memory back that it took while nobody asked.
            const { capBytes: cap, usedBytes, evictableCacheBytes } = owner.core.harness.governor;
            if (beside !== null && usedBytes - evictableCacheBytes < cap / 2) {
              const others = beside;
              beside = null;
              await others();
              reach.reach("ran beside the others");
            }
          }
          mine.rows += frame?.payload.rowCount ?? 0;
          mine.to = now();
          return frame;
        });
        return execution;
      });
      vi.spyOn(session, "close").mockImplementation(() => {
        if (attempt !== null) attempt.to = Math.max(attempt.to, now());
        close();
      });
      return session;
    });

    const stores: LiveStore[] = [];
    const open = (text: string, params: readonly number[] = []) => {
      const store = db.liveQuery(text, params);
      store.subscribe(() => undefined);
      stores.push(store);
      return store;
    };
    try {
      const share = (capBytes * 7) / 8 / 4;
      const fitting = shape === "a result without end" ? 10 : Math.floor((share * 0.5) / ROW_BYTES);
      const total = Math.floor((share * (1.3 + random())) / ROW_BYTES);
      const insert = async (from: number, to: number) => {
        for (let at = from; at <= to; at += 100)
          await db.execute(
            `INSERT INTO t SELECT i, 0, repeat('x', ${String(TEXT)}) || i
             FROM generate_series(${String(at)}, ${String(Math.min(to, at + 99))}) g(i)`,
          );
      };
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, m INTEGER, v TEXT)");
      await db.execute("CREATE TABLE k (id INTEGER PRIMARY KEY, n INTEGER)");
      await db.execute("INSERT INTO k SELECT i, i FROM generate_series(0, 6) g(i)");
      await insert(1, fitting);
      const others = Array.from({ length: 1 + int(4) }, (_, at) =>
        open("SELECT max(m) AS m FROM t WHERE id > $1", [-at]),
      );
      let written = 0;
      const write = async () => {
        await db.execute("UPDATE t SET m = $1 WHERE id = 1", [++written]);
        // Without a look at the clock, and whatever the large one does.
        await until(() => others.every((store) => store.getSnapshot().rows[0]?.m === written));
      };
      await until(() => others.every((store) => store.getSnapshot().status === "ready"));

      const grew = random() < 0.5;
      reach.reach(grew ? "shown before it grew" : "a first load");
      let large = grew ? open(sql) : null;
      if (large !== null) await until(() => large?.getSnapshot().status === "ready");
      await insert(fitting + 1, total);
      const expected = shape === "a result without end" ? fitting ** 2 : fitting;
      large ??= open(sql);
      const store = large;
      const failed = () => store.getSnapshot().status === "error";
      await until(failed);
      await until(idle);
      expect(store.getSnapshot()).toMatchObject({
        status: "error",
        error: {
          code: "MINNOW_MEMORY_ADMISSION",
          overCap: true,
          message: expect.stringContaining(
            "more than the database worker keeps for live queries",
          ) as string,
        },
      });
      expect(store.getSnapshot().rows.length > 0).toBe(grew);

      const before = attempts.length;
      const small = open("SELECT id FROM t WHERE id <= $1", [3]);
      await until(() => small.getSnapshot().rows.length === 3);
      reach.reach("new parameters while it rests");
      // Its table changes all the time, and it runs only so often.
      const known = attempts.length;
      expect(known).toBe(before);
      for (let turn = 3 + int(6); turn > 0; turn--) {
        beside = write;
        await write();
        await pass(int(8));
        await until(idle);
      }
      const last = (at = attempts.length) => attempts[at - 1] ?? expect.unreachable("no run");
      const due = () => Math.ceil((last().to + rest(last().to - last().from) - now()) / 1_000) + 1;
      if (attempts.length === known) {
        reach.reach("rested while its table changed");
        await pass(Math.max(0, due()));
        await until(() => attempts.length > known);
      }
      await until(idle);
      beside = null;
      for (const [at, attempt] of attempts.entries()) {
        if (at < known) continue;
        const { from, to, first } = last(at);
        expect(attempt.from - to, `run ${String(at)}`).toBeGreaterThan(rest(to - first) - 100);
        // Nobody needs more of it.
        expect(attempt.rows * ROW_BYTES).toBeLessThan(share * 1.25);
        expect(from).toBeLessThanOrEqual(to);
      }
      expect(failed()).toBe(true);
      // Without a change it has nothing to find out.
      await pass(Math.max(0, due()));
      await until(idle);
      const now2 = attempts.length;
      await pass(130);
      await until(idle);
      expect(attempts.length).toBe(now2);

      // It starts at once now, and is too large: from here on it rests.
      await write();
      await until(() => attempts.length === now2 + 1);
      await until(idle);
      await db.execute("DELETE FROM t WHERE id > $1", [fitting]);
      await until(idle);
      expect(attempts.length).toBe(now2 + 1);
      if (random() < 0.5) {
        reach.reach("went on by refresh()");
        void store.refresh();
      } else {
        reach.reach("went on after a rest");
        await pass(Math.max(0, due()));
      }
      await until(() => store.getSnapshot().status === "ready");
      expect(store.getSnapshot().rows).toHaveLength(expected);
      expect(attempts.length).toBeLessThanOrEqual(now2 + 3);
      for (const each of stores) await each.close();
    } finally {
      vi.useRealTimers();
      await db.close();
      await owner.close();
      clock.mockRestore();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });
