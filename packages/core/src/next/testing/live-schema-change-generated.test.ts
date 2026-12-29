/**
 * Live queries that take most of the live share, while tables and indexes are made and dropped.
 *
 * Law (site docs, live queries: a live query shows the rows of the newest commit, or says why it
 * cannot): when all is quiet, each shows what the same ordinary query returns, or an error that a
 * fresh live query gives too. A schema change makes every query plan again: that is no change of
 * its rows, and must not cost it the room it had.
 * One that breaks a query and one that mends it are told as well.
 *
 * And whatever refuses its run, its subscriber hears of it after five seconds (`live/constants.ts`
 * `LIVE_REFUSAL_GRACE_MS`), unless it did not get its turn yet.
 */
import { afterAll, expect, it, vi } from "vitest";
import { until as pollUntil } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { KeyChangeRun } from "../access/key-changes.js";
import { Harness } from "../write/test-support.js";
import { gatedBackend } from "./gated-storage.fixture.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: 180_000 });

const CHANGES = [
  "another table made",
  "a column added",
  "an index made",
  "its table dropped and made again",
  "a column it names dropped and added again",
] as const;
const reach = createReach("live queries beside schema changes", [
  ...CHANGES,
  "schema change beside a result larger than half of the share",
  "several of them at once",
  "a memory error after another error",
  "a result too large before the change, and small after it",
  "rows of many short columns",
  "a column dropped while the query rests after a slow run",
]);
afterAll(() => reach.assertReached());

const CAP = 40 << 20;
/** The live share, about. */
const SHARE = (CAP * 7) / 8 / 4;
/** Rows of this many text columns this wide, and what one takes in a result, about. */
const SHAPES = [
  { columns: 75, width: 7, bytes: 2_350, many: true },
  { columns: 3, width: 700, bytes: 2_150, many: false },
] as const;

type Rows = ReadonlyArray<Readonly<Record<string, unknown>>>;
/** Whatever the order of the names: rows that stay the same keep theirs. */
const sameRows = (shown: Rows, rows: Rows | null) =>
  shown.length === rows?.length &&
  shown.every((row, at) => {
    const other = rows[at] ?? {},
      names = Object.keys(row);
    return (
      names.length === Object.keys(other).length &&
      names.every((name) => name in other && row[name] === other[name])
    );
  });

/** Each run of a live query takes ten seconds of the clock, as on a slow device with large tables. */
function slowRuns(engine: Awaited<ReturnType<typeof publicOwner>>["engine"]) {
  const real = performance.now.bind(performance),
    open = engine.openSession.bind(engine);
  let ahead = 0;
  vi.spyOn(engine, "openSession").mockImplementation((...args) => {
    if (args[0] === "live") ahead += 10_000;
    return open(...args);
  });
  return vi.spyOn(performance, "now").mockImplementation(() => real() + ahead);
}

for (const seed of seedsFor(
  "next-live-schema-change",
  Array.from({ length: 12 }, (_, at) => 0xdd100 + at),
))
  it(`they follow their tables (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const { columns, width, bytes, many } = SHAPES[seed % 2] ?? SHAPES[0];
    if (many) reach.reach("rows of many short columns");
    const owner = await publicOwner({ capBytes: CAP });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const live = owner.engine.live ?? expect.unreachable("no live runtime");
    const slow = Math.floor(seed / 2) % 2 === 1 && seed % 8 !== 7;
    const clock = slow ? slowRuns(owner.engine) : null;
    const names = Array.from({ length: columns }, (_, at) => `c${String(at)}`);
    const insert = async (from: number, to: number) => {
      for (let at = from; at <= to; at += 500)
        await db.execute(
          `INSERT INTO t (id, ${names.join(", ")})
           SELECT i, ${names.map((_, n) => `rpad('v' || (i * ${String(n + 1)}), ${String(width)}, 'x')`).join(", ")}
           FROM generate_series(${String(at)}, ${String(Math.min(to, at + 499))}) g(i)`,
        );
    };
    const create = () =>
      db.execute(
        `CREATE TABLE t (id INTEGER PRIMARY KEY, extra INTEGER, ${names.map((name) => `${name} TEXT`).join(", ")})`,
      );
    // Most of the share, or well beyond it.
    const tooLarge = Math.floor(seed / 2) % 2 === 1;
    const most = Math.floor((SHARE / bytes) * (tooLarge ? 2.2 : 0.88 + 0.07 * random()));
    let rows = most;
    try {
      await create();
      await insert(1, rows);
      const count = 1 + int(3);
      const stores = Array.from({ length: count }, (_, at) => {
        // Two large ones have the room in turn.
        const limit = at === 0 || (at === 1 && !many) ? most - 10 * at : 40 * at;
        const sql = `SELECT * FROM t WHERE extra IS NULL ORDER BY id LIMIT ${String(limit)}`;
        const store = db.liveQuery(sql, []);
        store.subscribe(() => undefined);
        return { sql, store };
      });
      if (count > 1 && !many) reach.reach("several of them at once");
      const quiet = () => {
        const { dirty, running, waiting } = live.stats;
        return dirty + running + waiting === 0 && live.seenLsn === live.feed.probe();
      };
      const codeOf = (store: (typeof stores)[number]["store"]) => {
        const now = store.getSnapshot();
        return now.status === "error" ? (now.error as { code?: unknown }).code : null;
      };
      const holds = async (after: string) => {
        const codes = [];
        for (const { sql, store } of stores) {
          const rows = await db.query(sql).then(
            (result) => result.rows(),
            () => null,
          );
          const right = () => {
            const { status, rows: shown } = store.getSnapshot();
            return status === "ready" && sameRows(shown, rows);
          };
          const wrong = () => {
            const now = store.getSnapshot();
            const said = now.status === "error" ? `: ${String(now.error)}` : "";
            return `${now.status} with ${String(now.rows.length)} rows after ${after}${said}`;
          };
          await pollUntil(
            () => right() || (quiet() && store.getSnapshot().status === "error"),
            25_000,
            10,
          ).catch(() => expect.unreachable(wrong()));
          if (!right()) {
            const fresh = db.liveQuery(sql, []);
            fresh.subscribe(() => undefined);
            await pollUntil(() => fresh.getSnapshot().status !== "loading", 25_000, 10);
            const code = codeOf(fresh);
            await fresh.close();
            // It may be on its way out of an error that was right before.
            await pollUntil(
              () => right() || (code !== null && codeOf(store) === code),
              25_000,
              10,
            ).catch(() => expect.unreachable(`${wrong()}, and a fresh one ${String(code)}`));
          }
          codes.push(codeOf(store));
        }
        return codes[0];
      };
      await holds("the first run");
      for (let step = 0; step < 3; step++) {
        const change = CHANGES[(seed + step) % CHANGES.length] ?? CHANGES[0];
        const share = (rows * bytes) / SHARE;
        if (change === "another table made")
          await db.execute(`CREATE TABLE u${String(step)} (a INTEGER)`);
        else if (change === "a column added")
          await db.execute(`ALTER TABLE t ADD COLUMN z${String(step)} INTEGER`);
        else if (change === "an index made")
          await db.execute(`CREATE INDEX i${String(step)} ON t (c${String(step)})`);
        else if (change === "a column it names dropped and added again") {
          const [first] = stores;
          if (slow && first !== undefined && codeOf(first.store) === "MINNOW_MEMORY_ADMISSION")
            reach.reach("a column dropped while the query rests after a slow run");
          await db.execute("ALTER TABLE t DROP COLUMN extra");
          expect(await holds("its column was dropped")).toBe("MINNOW_PLANNING");
          await db.execute("ALTER TABLE t ADD COLUMN extra INTEGER");
          if ((await holds("its column came back")) === "MINNOW_MEMORY_ADMISSION")
            reach.reach("a memory error after another error");
        } else {
          await db.execute("DROP TABLE t");
          if (random() < 0.5) await pollUntil(quiet, 25_000, 5);
          await create();
          await insert(1, rows);
        }
        reach.reach(change);
        if (share > 0.5 && share < 1)
          reach.reach("schema change beside a result larger than half of the share");
        // Whether or not it has run again since.
        if (random() < 0.5) await holds(change);
        if (step === 0 && !tooLarge) {
          await db.execute("UPDATE t SET c1 = 'other' WHERE id % 100 = 1");
        } else {
          rows = Math.floor(rows * (tooLarge ? 0.05 + 0.3 * random() : 0.9));
          await db.execute("DELETE FROM t WHERE id > $1", [rows]);
          if (tooLarge && step === 0)
            reach.reach("a result too large before the change, and small after it");
        }
        await holds(`${change} and a write`);
      }
      for (const { store } of stores) await store.close();
    } finally {
      clock?.mockRestore();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });

it("a result that was too large is shown once its wide column is dropped", async () => {
  const owner = await publicOwner({ capBytes: CAP });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const clock = slowRuns(owner.engine);
  try {
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, wide TEXT)");
    await db.execute(
      "INSERT INTO t SELECT i, i * 2, repeat('x', 20000) || i FROM generate_series(1, 1000) g(i)",
    );
    const store = db.liveQuery("SELECT * FROM t ORDER BY id", []);
    store.subscribe(() => undefined);
    await pollUntil(() => store.getSnapshot().status === "error", 25_000, 5);
    expect(store.getSnapshot()).toMatchObject({ error: { overCap: true } });
    await db.execute("ALTER TABLE t DROP COLUMN wide");
    await pollUntil(() => store.getSnapshot().status === "ready", 10_000, 5).catch(() => undefined);
    expect(store.getSnapshot()).toMatchObject({ status: "ready" });
    expect(store.getSnapshot().rows).toHaveLength(1000);
    expect(store.getSnapshot().rows[999]).toEqual({ id: 1000, n: 2000 });
    await store.close();
  } finally {
    clock.mockRestore();
    await owner.close();
  }
});

it("a column dropped while the run that is refused waits for storage ends its rest as well", async () => {
  /** What the next flushes of the log wait for. */
  const flushes: Array<Promise<void>> = [];
  const harness = new Harness("strict", "memory");
  Object.defineProperty(harness, "backend", {
    value: gatedBackend(harness.backend, "flushLog", () => flushes.shift() ?? Promise.resolve()),
  });
  const owner = await publicOwner({
    capBytes: CAP,
    core: new StorageCore(undefined, undefined, harness),
  });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const live = owner.engine.live ?? expect.unreachable("no live runtime");
  const clock = slowRuns(owner.engine);
  const ends: Array<() => void> = [];
  const gate = () => {
    flushes.push(new Promise((resolve) => ends.push(resolve)));
  };
  try {
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, wide TEXT)");
    await db.execute(
      "INSERT INTO t SELECT i, i * 2, repeat('x', 20000) || i FROM generate_series(1, 1000) g(i)",
    );
    const store = db.liveQuery("SELECT * FROM t ORDER BY id", []);
    store.subscribe(() => undefined);
    const idle = () => live.stats.running + live.stats.dirty === 0;
    await pollUntil(() => store.getSnapshot().status === "error" && idle(), 25_000, 5);
    // The run waits until the first commit is stored. It goes on once it is told of the second one,
    // which is stored only after the run was refused.
    gate();
    gate();
    const { runs } = live.stats;
    const first = db.execute("CREATE TABLE u (a INTEGER)");
    await pollUntil(() => flushes.length === 1, 5_000, 1);
    const heard = live.seenLsn,
      durable = owner.engine.durable.bind(owner.engine);
    vi.spyOn(owner.engine, "durable").mockImplementationOnce(async (lsn) => {
      await durable(lsn);
      await pollUntil(() => live.seenLsn > heard, 5_000, 1);
    });
    void store.refresh();
    await pollUntil(() => live.stats.running === 1, 5_000, 1);
    const second = db.execute("ALTER TABLE t DROP COLUMN wide");
    ends[0]?.();
    await pollUntil(() => live.stats.runs > runs && live.stats.running === 0, 25_000, 1);
    ends[1]?.();
    await Promise.all([first, second]);
    await pollUntil(() => store.getSnapshot().status === "ready", 10_000, 5).catch(() => undefined);
    expect(store.getSnapshot()).toMatchObject({ status: "ready" });
    expect(store.getSnapshot().rows).toHaveLength(1000);
    expect(store.getSnapshot().rows[0]).toEqual({ id: 1, n: 2 });
    await store.close();
  } finally {
    for (const end of ends) end();
    clock.mockRestore();
    await owner.close();
  }
});

it("says after five seconds that it was refused, whatever small thing its run asked for", async () => {
  const real = performance.now.bind(performance);
  let ahead = 0;
  const clock = vi.spyOn(performance, "now").mockImplementation(() => real() + ahead);
  vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
  const owner = await publicOwner({ capBytes: CAP });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const live = owner.engine.live ?? expect.unreachable("no live runtime");
  const quiet = () =>
    live.stats.dirty + live.stats.running + live.stats.waiting === 0 &&
    live.seenLsn === live.feed.probe();
  const open = async (sql: string, params: ReadonlyArray<string | number>) => {
    const store = db.liveQuery(sql, params);
    store.subscribe(() => undefined);
    await pollUntil(() => store.getSnapshot().status === "ready" && quiet(), 25_000, 5);
    return store;
  };
  /** Lets seconds of the runtime's clock go by until `done`; returns how many. */
  const seconds = async (most: number, done: (at: number) => boolean | Promise<boolean>) => {
    for (let at = 0; ; at++) {
      await pollUntil(quiet, 25_000, 2);
      if ((await done(at)) || at === most) return at;
      ahead += 1_000;
      vi.advanceTimersByTime(1_000);
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
  };
  try {
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
    await db.execute("CREATE TABLE u (n INTEGER PRIMARY KEY)");
    await db.execute(
      "INSERT INTO t SELECT i, repeat('x', 20000) || i FROM generate_series(1, 200) g(i)",
    );
    // It keeps this much of the share for as long as it is open.
    const other = await open("SELECT id FROM t WHERE v = $1", ["p".repeat(1 << 20)]);
    const store = await open("SELECT id, v FROM t ORDER BY id", []);
    // Many more are open, so that no number of runs says before the time does that it was passed.
    const still = [];
    for (let at = 0; at < 12; at++) still.push(await open("SELECT v FROM t WHERE id = $1", [at]));
    // Results of this one go out all the time.
    const moving = await open("SELECT max(n) AS n FROM u", []);
    const move = async (n: number) => {
      await db.execute("INSERT INTO u VALUES ($1)", [n]);
      await pollUntil(() => moving.getSnapshot().rows[0]?.n === n, 25_000, 2);
    };
    await move(1);
    await pollUntil(quiet, 25_000, 2);
    // The result has room. What its run asks for after that, here for the key changes since the
    // last result, has none beside what the other query keeps.
    const loaded = live.feed.probe();
    const planted = vi.spyOn(live.feed, "rekeysSince").mockImplementation((after) => ({
      reset: false,
      rekeys: after < loaded ? [{ bytes: 4 << 20 } as KeyChangeRun] : [],
    }));
    await db.execute("DELETE FROM t WHERE id > 190");
    const waited = await seconds(12, async (at) => {
      await move(at + 2);
      return store.getSnapshot().status === "error";
    });
    expect(planted).toHaveBeenCalled();
    expect(store.getSnapshot()).toMatchObject({
      status: "error",
      error: { code: "MINNOW_MEMORY_ADMISSION", overCap: false },
    });
    expect(store.getSnapshot().rows).toHaveLength(200);
    expect(waited).toBeGreaterThanOrEqual(4);
    // Once nothing refuses it any more it runs again by itself.
    planted.mockRestore();
    await seconds(12, () => store.getSnapshot().status === "ready");
    expect(store.getSnapshot()).toMatchObject({ status: "ready" });
    expect(store.getSnapshot().rows).toHaveLength(190);
    for (const one of [moving, ...still]) await one.close();
    await other.close();
    await store.close();
  } finally {
    vi.useRealTimers();
    await owner.close();
    clock.mockRestore();
  }
});
