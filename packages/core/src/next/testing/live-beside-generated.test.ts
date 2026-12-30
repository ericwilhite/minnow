/**
 * Live queries that load while a large one runs.
 *
 * Law (site docs, live queries, "Results of one commit appear together": the others go on
 * meanwhile): what a run holds counts once, and only for as long as it holds it. While a third of
 * the memory is left, others load beside it, before and after its first rows.
 *
 * The large one here holds a part of the memory of its own, as a sort does.
 *
 * Nor do they start before there is room for them: a run that is refused memory was for nothing.
 * After a commit, about as many runs are made as there are live queries. Nor is there room as long
 * as pages in the cache have to go for it, which the next of them reads again.
 */
import { afterAll, expect, it, vi } from "vitest";
import { until as pollUntil } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 60_000 });

const reach = createReach("live queries beside a large one", [
  "it holds more than a third of the memory",
  "it holds less",
  "before its first rows",
  "after its first rows",
]);
afterAll(() => reach.assertReached());

const MIB = 1 << 20;

for (const seed of seedsFor(
  "next-live-beside",
  Array.from({ length: 12 }, (_, at) => 0xbe51d + at),
))
  it(`others load beside it (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const cap = 128 * MIB;
    const owner = await publicOwner({ capBytes: cap });
    const { governor } = owner.core.harness;
    const usable = cap - governor.reserveBytes;
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const sql = "SELECT id, m FROM t ORDER BY m, id";
    // Afterwards it holds nothing, so it may have been more.
    const after = seed % 2 === 0,
      part = 0.2 + (after ? 0.5 : 0.35) * random();
    let waiting: (() => void) | null = null,
      parks = false;
    const openSession = owner.engine.openSession.bind(owner.engine);
    vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      const session = openSession(...args);
      const plan = session.plan.bind(session),
        run = session.run.bind(session);
      let mine = false;
      vi.spyOn(session, "plan").mockImplementation((text) => {
        mine = text === sql;
        return plan(text);
      });
      vi.spyOn(session, "run").mockImplementation((...input) => {
        const execution = run(...input);
        if (!mine) return execution;
        const next = execution.results.next.bind(execution.results);
        let frames = 0,
          sort: ReturnType<typeof governor.tryAdmit> = null;
        const park = async () => {
          if (parks)
            await new Promise<void>((resolve) => {
              waiting = resolve;
            });
        };
        vi.spyOn(execution.results, "next").mockImplementation(async () => {
          if (++frames === 1) {
            sort = governor.tryAdmit({
              label: "the sort of the large one",
              minimumBytes: Math.floor(usable * part),
              spillable: false,
            });
            if (!after) await park();
          } else {
            sort?.close();
            sort = null;
            if (after && frames === 2) await park();
          }
          return next();
        });
        return execution;
      });
      return session;
    });
    const go = () => {
      waiting?.();
      waiting = null;
    };
    try {
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, m INTEGER)");
      await db.execute("INSERT INTO t SELECT i, 0 FROM generate_series(1, 50) g(i)");
      const large = db.liveQuery<{ m: number }>(sql, []);
      large.subscribe(() => undefined);
      await pollUntil(() => large.getSnapshot().status === "ready", 20_000, 1);
      for (let round = 1; round <= 3; round++) {
        parks = true;
        await db.execute("UPDATE t SET m = $1 WHERE id = 1", [round]);
        await pollUntil(() => waiting !== null, 20_000, 1);
        reach.reach(part > 1 / 3 ? "it holds more than a third of the memory" : "it holds less");
        reach.reach(after ? "after its first rows" : "before its first rows");
        // Nobody knows yet that they are quick.
        const others = Array.from({ length: 1 + Math.floor(random() * 3) }, (_, at) =>
          db.liveQuery<{ m: number }>("SELECT max(m) AS m FROM t WHERE id > $1", [-at - 9 * round]),
        );
        for (const store of others) store.subscribe(() => undefined);
        await pollUntil(
          () => others.every((store) => store.getSnapshot().rows[0]?.m === round),
          5_000,
          1,
        );
        parks = false;
        go();
        await pollUntil(() => large.getSnapshot().rows.some(({ m }) => m === round), 20_000, 1);
        for (const store of others) await store.close();
      }
      await large.close();
    } finally {
      parks = false;
      go();
      await db.close();
      await owner.close();
    }
    expect(governor.usedBytes).toBe(0);
  });

/** Queries that need memory of their own for a sort, for groups, a join or a window. */
const KINDS: ReadonlyArray<(k: number) => string> = [
  (k) =>
    `SELECT g, max(n) AS n, count(DISTINCT v) AS c FROM a WHERE id % 50 <> ${String(k)} GROUP BY g ORDER BY g`,
  (k) => `SELECT id, n, v FROM a WHERE g < ${String(3 + (k % 7))} ORDER BY v DESC, id`,
  (k) =>
    `SELECT a.g, max(a.n) AS n, count(*) AS c, max(b.w) AS w FROM a JOIN b ON b.g = a.g
     WHERE a.id % 40 <> ${String(k)} AND b.id < 400 GROUP BY a.g ORDER BY 1`,
  (k) =>
    `SELECT id, n, row_number() OVER (PARTITION BY g ORDER BY v) AS r FROM a
     WHERE id % 9 = ${String(k % 9)} ORDER BY id`,
];
const PAGE = 65_536;
const manyReach = createReach("many live queries of one commit", [
  "all current",
  "several run at a time",
  "a cap of 40 MiB",
  "a cap of 64 MiB",
  "a cap of 128 MiB with pages in the cache",
]);
afterAll(() => manyReach.assertReached());

for (const seed of seedsFor(
  "next-live-beside-many",
  Array.from({ length: 12 }, (_, at) => 0xbe5a1 + at),
))
  it(`many run at a time, and hardly any for nothing (seed ${String(seed)})`, async () => {
    manyReach.beginHistory();
    const random = mulberry32(seed);
    const [mebibytes, state] =
      (
        [
          [40, "a cap of 40 MiB"],
          [64, "a cap of 64 MiB"],
          [128, "a cap of 128 MiB with pages in the cache"],
        ] as const
      )[seed % 3] ?? expect.unreachable("three caps");
    manyReach.reach(state);
    const owner = await publicOwner({ capBytes: mebibytes * MIB });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const live = owner.engine.live ?? expect.unreachable("no live runtime");
    const { governor } = owner.core.harness;
    let runs = 0,
      most = 0,
      cached = 0,
      dropped = 0;
    const cache = governor.registerCache({
      get evictableBytes() {
        return cached;
      },
      evict: (bytes) => {
        const pages = Math.min(cached, Math.ceil(bytes / PAGE) * PAGE);
        cached -= pages;
        dropped += pages;
        cache.release(pages);
        return pages;
      },
    });
    const usable = governor.capBytes - governor.reserveBytes,
      pages = mebibytes === 128 ? (0.25 + 0.3 * random()) * usable : 0;
    const openSession = owner.engine.openSession.bind(owner.engine);
    vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      const session = openSession(...args);
      if (args[0] !== "live") return session;
      const run = session.run.bind(session);
      vi.spyOn(session, "run").mockImplementation((...input) => {
        const execution = run(...input);
        runs++;
        most = Math.max(most, live.stats.running);
        return execution;
      });
      return session;
    });
    try {
      await db.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, g INTEGER, n INTEGER, v TEXT)");
      await db.execute("CREATE TABLE b (id INTEGER PRIMARY KEY, g INTEGER, w TEXT)");
      for (let from = 1; from <= 12_000; from += 2_000)
        await db.execute(
          `INSERT INTO a SELECT i, i % 97, 0, repeat(chr(97 + i % 26), 60) || i
           FROM generate_series(${String(from)}, ${String(from + 1_999)}) s(i)`,
        );
      await db.execute(
        "INSERT INTO b SELECT i, i % 97, 'w' || i FROM generate_series(1, 3000) s(i)",
      );
      const stores = Array.from({ length: 24 + Math.floor(random() * 8) }, (_, k) =>
        db.liveQuery<{ n: number }>((KINDS[k % KINDS.length] ?? KINDS[0])?.(k) ?? "", []),
      );
      for (const store of stores) store.subscribe(() => undefined);
      const current = (round: number) =>
        stores.every((store) => {
          const { status, rows } = store.getSnapshot();
          return status === "ready" && rows.some(({ n }) => n === round);
        });
      await pollUntil(() => current(0), 60_000, 2);
      // After some rounds it knows what each of them takes.
      const FIRST = 4,
        LAST = 9;
      for (let round = 1; round <= LAST; round++) {
        if (round === FIRST) {
          runs = dropped = 0;
          while (cached < pages && cache.charge(PAGE)) cached += PAGE;
        }
        await db.execute("UPDATE a SET n = $1 WHERE id % 9 <> 0 OR id < 1000", [round]);
        await pollUntil(() => current(round), 60_000, 2);
      }
      manyReach.reach("all current");
      if (most > 1) manyReach.reach("several run at a time");
      // One of them alone may need some of the pages, or two that are quick.
      expect(dropped).toBeLessThanOrEqual(0.3 * pages);
      // One for each of them after a commit, and hardly any that ended without a result.
      expect(runs - stores.length * (LAST - FIRST + 1)).toBeLessThan(stores.length / 10);
    } finally {
      await db.close();
      await owner.close();
    }
  });
