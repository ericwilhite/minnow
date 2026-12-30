/**
 * Small live queries while a large one runs and gives nothing back.
 *
 * Law (site docs, live queries, "Results of one commit appear together": the others go on
 * meanwhile; and the contract of `LiveRuntime`): others start beside a run while their estimates
 * and a share of the memory are free, the page cache counted as taken. However long the large run
 * takes, they need not wait for it then. Without that room they wait, and run when it goes on.
 *
 * The large one is held after its first row, with memory of its own like a sort. How much that is
 * follows from the runtime's own rule, with the estimates counted here once more: what the runs of
 * a query were seen to take.
 */
import { afterAll, expect, it, vi } from "vitest";
import { until as pollUntil } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 180_000 });

const MIB = 1 << 20;
const CAPS = [48, 64, 96, 128] as const;
const reach = createReach("small live queries beside a large one that is held", [
  ...CAPS.flatMap((cap) => [
    `room for them at ${String(cap)} MiB`,
    `too little room at ${String(cap)} MiB`,
  ]),
  "hardly more room than they need",
]);
afterAll(() => reach.assertReached());

/** What a query that is not known to be quick leaves free, and more than a quick one does. */
const FLOOR = 0.3;
const LARGE = "SELECT t.id, t.m, k.n FROM t CROSS JOIN k ORDER BY t.v, t.id";
const SMALL: ReadonlyArray<(k: number) => string> = [
  (k) => `SELECT max(m) AS m FROM t WHERE id > ${String(-k)}`,
  (k) => `SELECT id, m FROM t WHERE id <= ${String(5 + k)} ORDER BY m DESC`,
  (k) => `SELECT id % 5 AS g, max(m) AS m FROM t WHERE id > ${String(-k)} GROUP BY 1 ORDER BY 2`,
  (k) => `SELECT a.id, a.m FROM t a JOIN t b ON b.id = a.id WHERE a.id <= ${String(20 + k)}`,
];
const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
/** However slow the machine is: only what never comes takes that long. */
const until = (check: () => boolean) => pollUntil(check, 20_000, 1);

for (const seed of seedsFor(
  "next-live-beside-large",
  Array.from({ length: 12 }, (_, at) => 0xbe1d0 + at),
))
  it(`they wait for it only without room (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const mebibytes = CAPS[seed % CAPS.length] ?? 48;
    const owner = await publicOwner({ capBytes: mebibytes * MIB });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const live = owner.engine.live ?? expect.unreachable("no live runtime");
    const { governor } = owner.core.harness;
    const usable = governor.capBytes - governor.reserveBytes;
    const inUse = () => governor.usedBytes - governor.evictableCacheBytes;

    /** The runtime's estimate of each query, and the runs of all of them. */
    const estimates = new Map<string, number>();
    let runs = 0,
      parks = false,
      goOn: (() => void) | null = null;
    const openSession = owner.engine.openSession.bind(owner.engine);
    vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      const session = openSession(...args);
      if (args[0] !== "live") return session;
      const plan = session.plan.bind(session),
        run = session.run.bind(session);
      let sql = "";
      vi.spyOn(session, "plan").mockImplementation((text) => {
        sql = text;
        return plan(text);
      });
      vi.spyOn(session, "run").mockImplementation((...input) => {
        runs++;
        const before = inUse(),
          least = Math.floor((estimates.get(sql) ?? 0) * 0.95);
        const execution = run(...input);
        const observe = () => {
          estimates.set(sql, Math.max(estimates.get(sql) ?? 0, inUse() - before));
        };
        estimates.set(sql, least);
        observe();
        const next = execution.results.next.bind(execution.results);
        let frames = 0;
        vi.spyOn(execution.results, "next").mockImplementation(async () => {
          if (++frames === 2 && sql === LARGE && parks)
            await new Promise<void>((resolve) => {
              goOn = resolve;
            });
          const frame = await next();
          observe();
          return frame;
        });
        return execution;
      });
      return session;
    });

    let hold: ReturnType<typeof governor.tryAdmit> = null;
    const holds = (bytes: number) => {
      hold = governor.tryAdmit({
        label: "the sort of the large one",
        minimumBytes: Math.floor(bytes),
        spillable: false,
      });
      expect(hold, "memory for the large one").not.toBeNull();
    };
    const release = (goes = true) => {
      hold?.close();
      hold = null;
      if (!goes) return;
      parks = false;
      goOn?.();
      goOn = null;
    };
    try {
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, m INTEGER, v TEXT)");
      await db.execute("CREATE TABLE k (id INTEGER PRIMARY KEY, n INTEGER)");
      await db.execute("INSERT INTO k VALUES (1, 0)");
      const rows = 50 + Math.floor(random() * 500);
      await db.execute(
        `INSERT INTO t SELECT i, 0, repeat('x', 50) || i FROM generate_series(1, ${String(rows)}) g(i)`,
      );
      const texts = SMALL.map((sql) => sql(Math.floor(random() * 9)));
      // Two or three of them, in any order.
      for (let drop = 1 + Math.floor(random() * 2); drop > 0; drop--)
        texts.splice(Math.floor(random() * texts.length), 1);
      if (random() < 0.5) texts.reverse();
      const open = (sql: string) => {
        const store = db.liveQuery<{ m: number; n?: number }>(sql, []);
        store.subscribe(() => undefined);
        return store;
      };
      // One after the other, so that each is known by its own memory.
      const shows = (store: ReturnType<typeof open>, m: number) =>
        store.getSnapshot().rows.some((row) => row.m === m);
      const stores: Array<ReturnType<typeof open>> = [];
      for (const sql of [LARGE, ...texts]) {
        const store = open(sql);
        await until(() => shows(store, 0) && live.stats.running === 0);
        stores.push(store);
      }
      const [large = expect.unreachable("no large one"), ...small] = stores;
      let written = 0,
        touched = 0;
      const touch = () => db.execute("UPDATE k SET n = $1", [++touched]);
      const write = () => db.execute("UPDATE t SET m = $1 WHERE id = 1", [++written]);
      const current = () => small.every((store) => shows(store, written));

      for (let round = 0; round < 2; round++) {
        parks = true;
        // Only the large one reads it.
        await touch();
        await until(() => goOn !== null);
        // It is not to stop again when it runs for the next change.
        parks = false;

        // Nothing is cached then, and the writer keeps nothing: both give way to who needs memory.
        // What they had may be taken again.
        const kept = inUse(),
          pages = governor.evictableCacheBytes;
        holds(usable - inUse());
        const touching = touch();
        await Promise.race([touching, pause(100)]);
        release(false);
        await touching;
        const again = pages + Math.max(0, kept - inUse());
        const each = () => texts.map((sql) => estimates.get(sql) ?? expect.unreachable("no run"));
        const left = () => usable - governor.usedBytes;
        // All at once, the last one with what a dear query leaves free.
        const needs = () =>
          each().reduce((sum, bytes) => sum + bytes, again) + Math.max(...each(), usable * FLOOR);
        // What others took while one ran counts as its own, and then they may not all fit.
        while (round === 0 && small.length > 1 && left() <= needs()) {
          texts.pop();
          await small.pop()?.close();
        }
        const ran = runs;
        if (round === 0) {
          const most = left() - needs();
          expect(most, "the queries of this suite are too large").toBeGreaterThan(0);
          const spare = most * (random() < 0.5 ? 0.02 : random());
          if (spare < MIB) reach.reach("hardly more room than they need");
          holds(most - spare);
          reach.reach(`room for them at ${String(mebibytes)} MiB`);
          await write();
          await until(current);
          expect(goOn, "the large one is still held").not.toBeNull();
          expect(shows(large, written)).toBe(false);
        } else {
          // Less than the smallest of them takes, and than a quick one leaves free.
          holds(left() - Math.min(...each(), usable * 0.1) * 0.9 * random());
          reach.reach(`too little room at ${String(mebibytes)} MiB`);
          // A write would wait for memory as well.
          for (const store of small) void store.refresh();
          await pause(300);
          expect(runs, "runs without room").toBe(ran);
          expect(goOn, "the large one is still held").not.toBeNull();
          release();
          await until(() => runs >= ran + small.length);
        }
        release();
        await until(() => current() && shows(large, written) && live.stats.running === 0);
      }
      for (const store of [...small, large]) await store.close();
    } finally {
      release();
      await db.close();
      await owner.close();
    }
    expect(governor.usedBytes).toBe(0);
  });
