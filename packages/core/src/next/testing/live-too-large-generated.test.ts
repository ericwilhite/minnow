/**
 * A live query whose result is larger than all that the worker keeps for live queries, on a page
 * with others, while their table is written.
 *
 * Law (site docs, live queries, "When a result is too large"): its run stops as soon as it is over
 * that size, or before it sorts more rows than can fit. It then rests ten times as long as the run
 * took, from 2 seconds to 10 minutes, also when its tables change. New parameters and `refresh()`
 * start it at once, and so does a table that lost an eighth of its rows, but not within 2 seconds.
 * It recovers after that wait when the result fits again. The other queries of the page do not wait
 * for it.
 *
 * The clock of the owner is moved here, so that a run takes as long as the test says.
 */
import { afterAll, expect, it, vi } from "vitest";
import { until as pollUntil } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { LiveStore } from "../owner/live-store.js";
import { MemoryAdmissionError } from "../memory/governor.js";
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
  "went on when rows were deleted",
  "rows were deleted while it ran",
  "long before its rest was over",
  "stopped before the sort",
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
const rest = (ran: number) => Math.min(600_000, Math.max(2_000, 10 * ran));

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
    const idle = () => {
      // Maintenance commits too, and tells nobody: that is seen at a look at the clock.
      if (live.seenLsn !== live.feed.probe()) vi.advanceTimersByTime(1_000);
      return live.stats.running + live.stats.waiting === 0 && live.seenLsn === live.feed.probe();
    };

    const shape = (Object.keys(SHAPES) as Shape[])[seed % 4] ?? "plain rows";
    const way = Math.floor(seed / 4) % (shape === "a result without end" ? 2 : 3);
    // Where rows are deleted its rest is long, so that it is seen to end early.
    const costs: readonly Cost[] =
      way === 1 ? ["middling", "long", "long"] : ["short", "middling", "long"];
    const cost = costs[int(3)] ?? "short";
    reach.reach(shape);
    reach.reach(cost);
    const sql = SHAPES[shape];
    // Every run of the large one: how long it took, and the rows it made.
    const attempts: Attempt[] = [];
    const refusals: string[] = [];
    let beside: (() => Promise<void>) | null = null,
      besides = Promise.resolve(),
      meanwhile: (() => Promise<unknown>) | null = null;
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
        execution.done.catch((error: unknown) => {
          if (error instanceof MemoryAdmissionError) refusals.push(error.message);
        });
        const next = execution.results.next.bind(execution.results);
        vi.spyOn(execution.results, "next").mockImplementation(async () => {
          const change = meanwhile;
          meanwhile = null;
          await change?.();
          const frame = await next();
          if (mine.rows === 0) {
            ahead += COSTS[cost];
            if (beside !== null) {
              // Where they have no room beside it, they wait until it goes on.
              besides = beside();
              beside = null;
              const held = new Promise<false>((resolve) => setTimeout(resolve, 1_000, false));
              if (await Promise.race([besides.then(() => true), held]))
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
          // The run stopped before it had seen all of the result.
          message: expect.stringContaining(
            "more than the database worker keeps for live queries, at least about the size",
          ) as string,
        },
      });
      expect(store.getSnapshot().rows.length > 0).toBe(grew);
      refusals.push(String((store.getSnapshot() as { error?: unknown }).error));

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
        await besides;
        await pass(int(8));
        await until(idle);
      }
      const last = (at = attempts.length) => attempts[at - 1] ?? expect.unreachable("no run");
      const due = () => Math.ceil((last().to + rest(last().to - last().from) - now()) / 1_000) + 1;
      if (attempts.length === known) {
        reach.reach("rested while its table changed");
        await pass(Math.max(0, due()));
        // The runtime counts a little more as the run, and rests ten times as long.
        for (let turn = 0; turn < 60 && attempts.length === known; turn++) await pass(1);
        expect(attempts.length).toBeGreaterThan(known);
      }
      await until(idle);
      await besides;
      beside = null;
      for (const [at, attempt] of attempts.entries()) {
        if (at < known) continue;
        const { from, to, first } = last(at);
        // What the runtime itself does at both ends is not in its count of the run.
        const least = rest(Math.max(0, to - first - 200)) - 100;
        expect(attempt.from - to, `run ${String(at)}`).toBeGreaterThan(least);
        // Nobody needs more of it.
        expect(attempt.rows * ROW_BYTES).toBeLessThan(share * 1.25);
        expect(from).toBeLessThanOrEqual(to);
      }
      expect(failed()).toBe(true);
      if (shape === "sorted rows" && attempts.length > known) {
        // It has as many rows as before, and was measured then.
        expect(attempts.some(({ rows }) => rows === 0)).toBe(true);
        reach.reach("stopped before the sort");
      }
      // Without a change it has nothing to find out, once it was measured again.
      let now2 = 0;
      for (let turn = 0; turn < 6 && now2 !== attempts.length; turn++) {
        now2 = attempts.length;
        // It rests a minute at most before it finds that out.
        await pass(Math.max(65, due()));
        await until(idle);
      }
      expect(attempts.length).toBe(now2);
      await pass(130);
      await until(idle);
      expect(attempts.length).toBe(now2);

      // It starts at once now, and is too large: from here on it rests.
      const lessRows = () => db.execute("DELETE FROM t WHERE id > $1", [fitting]);
      const ranThen = way === 1 && seed % 2 === 0;
      if (ranThen) meanwhile = lessRows;
      await write();
      await until(() => attempts.length === now2 + 1);
      await until(idle);
      if (ranThen) reach.reach("rows were deleted while it ran");
      else if (way < 2) await lessRows();
      else await db.execute("UPDATE t SET v = '' WHERE id > $1", [fitting]);
      await until(idle);
      expect(attempts.length).toBe(now2 + 1);
      const ready = () => store.getSnapshot().status === "ready";
      if (way === 0) {
        reach.reach("went on by refresh()");
        void store.refresh();
        await until(ready);
      } else if (way === 1) {
        reach.reach("went on when rows were deleted");
        if (due() > 6) reach.reach("long before its rest was over");
        await pass(3);
        await until(ready);
      } else {
        reach.reach("went on after a rest");
        // By the number of its rows it is still too large, until it is measured again.
        for (let turn = 0; turn < 6 && !ready(); turn++) {
          await pass(Math.max(65, due()));
          await until(idle);
        }
      }
      expect(ready()).toBe(true);
      expect(store.getSnapshot().rows).toHaveLength(way < 2 ? expected : total);
      expect(attempts.length).toBeLessThanOrEqual(now2 + (way < 2 ? 3 : 6));
      // Whole bytes, whether they were counted or estimated.
      for (const text of refusals) expect(text).toMatch(/\((-?\d+) bytes, (-?\d+) available\)/);
      for (const each of stores) await each.close();
    } finally {
      vi.useRealTimers();
      await db.close();
      await owner.close();
      clock.mockRestore();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });
