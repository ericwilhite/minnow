/**
 * Live queries that had no memory for as long as other work held it, and what happens when that ends.
 *
 * Law (site docs, live queries, "How many fit"): a live query in error for want of memory goes on by
 * itself once there is room, and `overCap` is `true` only for a result that is too large by itself.
 *
 * The oracle opens each query with nothing else running first: what loads then is never too large.
 * The owner's looks at its clock are made here, one by one, and none once the memory is free. So
 * what goes on then was told of the memory, and did not find it by looking.
 */
import { afterAll, expect, it, vi } from "vitest";
import { until } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { LiveStore } from "../owner/live-store.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

const HOLDERS = ["a running statement", "an open cursor", "several statements"] as const;
const reach = createReach("live queries when memory comes back", [
  ...HOLDERS,
  "nearly all memory held",
  "a little memory held",
  "refused beside a little",
  "held for ten minutes",
  "small statements come and go",
  "several queries",
  "a shown query",
  "a first load",
  "a result too large by itself",
  "a result that only just fits",
  "came to rest and went on",
  "several rest at once",
]);
afterAll(() => reach.assertReached());

/** The real clock's: the tests move that of the owner. */
const { setInterval: everyReal, clearInterval: endReal } = globalThis;
const MIB = 1 << 20;
const TEXT = 340;
/** What a row of three such texts takes in the owner, about. */
const ROW_BYTES = 1_130;
interface Row extends Record<string, unknown> {
  readonly id: number;
}

for (const seed of seedsFor("next-live-memory-returns", [
  ...Array.from({ length: 24 }, (_, at) => 0x3e001 + at),
  0x3e026,
]))
  // `vi.waitFor` would move the owner's clock, which stands still here.
  it(`a query without memory goes on once there is some (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const real = performance.now.bind(performance);
    let ahead = 0;
    const clock = vi.spyOn(performance, "now").mockImplementation(() => real() + ahead);
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    // Nearly the largest result there is, beside work that leaves enough for small frames only.
    const close = random() < 0.3;
    const capBytes = close ? 32 : ([28, 32, 40][seed % 3] ?? 28);
    const owner = await publicOwner({ capBytes: capBytes * MIB });
    const { governor } = owner.core.harness;
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    /** Time passes, and the owner looks at its clock once a second. */
    const pass = async (seconds: number) => {
      for (let second = 0; second < seconds; second++) {
        ahead += 1_000;
        vi.advanceTimersByTime(1_000);
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
    };
    const stores: Array<LiveStore<Row>> = [];
    const release: Array<() => void> = [];
    try {
      // The live share is a quarter of what the reserve leaves.
      const most = Math.floor((capBytes * MIB * 7) / 8 / 4 / ROW_BYTES);
      const tight = close || random() < 0.4;
      const rows = Math.floor(
        most *
          (close ? 0.98 + 0.04 * random() : tight ? 0.94 + 0.1 * random() : 0.2 + 0.6 * random()),
      );
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT)");
      for (let from = 1; from <= rows; from += 500)
        await db.execute(
          `INSERT INTO t SELECT i, ${["1", "2", "3"]
            .map((n) => `rpad('v' || (i * ${n}), ${String(TEXT)}, 'x')`)
            .join(
              ", ",
            )} FROM generate_series(${String(from)}, ${String(Math.min(rows, from + 499))}) g(i)`,
        );
      const live = owner.engine.live;
      if (live === undefined) throw new Error("Missing live runtime");
      const open = (limit: number) => {
        const store: LiveStore<Row> = db.liveQuery<Row>(
          `SELECT * FROM t ORDER BY id LIMIT ${String(limit)}`,
        );
        store.subscribe(() => undefined);
        return store;
      };
      /** Nothing is under way: a run that waits for memory is not. */
      const still = () => {
        const { running, dirty, waiting } = live.stats;
        return (
          (running + dirty + waiting === 0 || governor.queued) && live.seenLsn === live.feed.probe()
        );
      };
      /** Shown, or known to be too large: the clock goes on for what the owner does behind. */
      const settled = async (store: LiveStore<Row>) => {
        const known = () => {
          const now = store.getSnapshot();
          if (now.status === "error") return (now.error as MemoryAdmissionError).overCap;
          return now.status === "ready";
        };
        // The rows written before may still be on their way to storage, and that takes real time.
        for (const began = real(); !known();) {
          expect(real() - began).toBeLessThan(60_000);
          await pass(1);
          await until(() => known() || still(), 20_000, 1);
        }
      };
      const count = tight ? 1 : 1 + int(4);
      if (count > 1) reach.reach("several queries");
      const limits = Array.from({ length: count }, (_, at) => rows - at);
      // One after the other, with nothing else running.
      const fits: boolean[] = [];
      for (const limit of limits) {
        const alone = open(limit);
        await settled(alone);
        const now = alone.getSnapshot();
        fits.push(now.status === "ready");
        if (now.status === "error") {
          expect(now.error).toBeInstanceOf(MemoryAdmissionError);
          expect((now.error as MemoryAdmissionError).overCap, String(now.error)).toBe(true);
        }
        await alone.close();
      }
      if (fits.includes(false)) reach.reach("a result too large by itself");
      else if (tight) reach.reach("a result that only just fits");

      const shown = !close && random() < 0.5;
      reach.reach(shown ? "a shown query" : "a first load");
      if (shown)
        for (const limit of limits) {
          const store = open(limit);
          stores.push(store);
          await settled(store);
        }

      // Beside statements that run, a live query waits in line; beside a cursor it is refused.
      const holder =
        !close && random() < 0.7 ? "an open cursor" : (HOLDERS[int(2) * 2] ?? HOLDERS[0]);
      reach.reach(holder);
      const free =
        governor.capBytes -
        governor.reserveBytes -
        governor.usedBytes +
        governor.evictableCacheBytes;
      const little = close || random() < 0.3;
      reach.reach(little ? "a little memory held" : "nearly all memory held");
      const held = Math.floor(
        little
          ? (close ? 4.2 + 1.3 * random() : 1 + 3 * random()) * MIB
          : free - (2 + 3 * random()) * MIB,
      );
      const hold = async (bytes: number) => {
        const grant = await governor.admit({
          label: holder,
          minimumBytes: Math.max(1, Math.floor(bytes)),
          spillable: false,
        });
        const parked =
          holder === "an open cursor"
            ? governor.waitForCaller(() => ({ grants: [grant] }))
            : () => undefined;
        release.push(() => {
          parked();
          grant.close();
        });
      };
      // The write that changes the shown rows needs some memory of its own, and then gives it back.
      const last = shown && !little ? 6 * MIB : 0;
      const parts = holder === "several statements" ? 3 : 1;
      for (let part = 0; part < parts; part++) await hold((held - last) / parts);
      // Small statements come and go meanwhile.
      if (random() < 0.4) {
        reach.reach("small statements come and go");
        const label = "a small statement",
          minimumBytes = MIB / 4;
        let small = governor.tryAdmit({ label, minimumBytes, spillable: false });
        const turn = everyReal(() => {
          small?.close();
          small =
            small === null ? governor.tryAdmit({ label, minimumBytes, spillable: false }) : null;
        }, 2);
        release.unshift(() => {
          endReal(turn);
          small?.close();
        });
      }
      if (shown) await db.execute("UPDATE t SET a = 'new' WHERE id = 1");
      else for (const limit of limits) stores.push(open(limit));
      if (last > 0) await hold(last);

      await pass(30);
      await until(still, 20_000, 1);
      // On a slow machine that time went by while the first run was at work: a refusal is told five
      // seconds after it.
      for (let second = 0; second < 10; second++) {
        await pass(1);
        await until(still, 20_000, 1);
      }
      const resting = live.stats.short;
      if (resting > 2) reach.reach("several rest at once");
      for (const [at, store] of stores.entries()) {
        const now = store.getSnapshot();
        if (now.status !== "error") continue;
        expect(now.error).toBeInstanceOf(MemoryAdmissionError);
        const { overCap, message } = now.error as MemoryAdmissionError;
        if (fits[at] !== true) continue;
        expect(overCap, message).toBe(false);
        if (little) reach.reach("refused beside a little");
      }
      // While nothing changes each tries once in two seconds, and one of them at a time. What small
      // work gives back may add a try: each time it takes twice as much.
      const { runs } = live.stats;
      const seconds = random() < 0.3 ? 600 : 10;
      if (seconds === 600) reach.reach("held for ten minutes");
      ahead += (seconds - 10) * 1_000;
      for (let second = 0; second < 10; second++) {
        await pass(1);
        await until(still, 20_000, 1);
      }
      expect(live.stats.runs - runs).toBeLessThanOrEqual(Math.min(10, 5 * count) + 3);

      for (const end of release.splice(0)) {
        end();
        if (random() < 0.5) await new Promise((resolve) => setTimeout(resolve, int(20)));
      }
      // One that rests with its old rows is "ready" too, until it goes on.
      const done = (store: LiveStore<Row>, at: number) => {
        const { status, rows: now } = store.getSnapshot();
        return fits[at] === true
          ? status === "ready" && (!shown || now[0]?.a === "new")
          : status === "error";
      };
      const idle = () => still() && live.stats.running + live.stats.dirty === 0;
      await until(() => stores.every((store, at) => done(store, at)) && idle(), 20_000).catch(
        () => undefined,
      );
      for (const [at, store] of stores.entries()) {
        const now = store.getSnapshot();
        expect(now, now.status === "error" ? String(now.error) : "").toMatchObject({
          status: fits[at] === true ? "ready" : "error",
        });
        if (fits[at] !== true) continue;
        expect(now.rows).toHaveLength(limits[at] ?? 0);
        if (shown) expect(now.rows[0]?.a).toBe("new");
      }
      if (resting > 0 && fits.includes(true)) reach.reach("came to rest and went on");
      for (const store of stores) await store.close();
    } finally {
      for (const end of release) end();
      vi.useRealTimers();
      await db.close();
      await owner.close();
      clock.mockRestore();
    }
    expect(governor.usedBytes).toBe(0);
  });
