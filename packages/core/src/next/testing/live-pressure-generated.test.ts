/**
 * Many live queries on little memory: any number of them, results of any size, a page and an owner
 * with room for all or for some, rows of a few long or many short columns, and other work that
 * takes memory away for a while.
 *
 * Law (site docs, live queries, "How many fit"): a live query that shows rows keeps them without an
 * error when there is no room, and catches up by itself when there is. One without rows waits its
 * turn, says so after five seconds, and loads once there is room. No write is refused for them, and
 * no statement that waits for memory (memory/governor.ts, rule 6).
 */
import { afterAll, expect, it, vi } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { createReach } from "../../testing/reach.js";
import { MemoryAdmissionError, type Grant } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { ProtocolClient } from "../owner/client.js";
import { LiveStore } from "../owner/live-store.js";
import { publicOwner } from "./public-owner.test.fixture.js";

interface LiveRow extends Record<string, unknown> {
  readonly id: number;
  readonly v: number;
  readonly pad: string;
}
const reach = createReach("live queries under memory pressure", [
  "one live query",
  "rows of many columns",
  "hundreds of live queries",
  "results of thousands of rows",
  "more results than the owner's share holds at once",
  "a commit that changes every result",
  "a commit while other work holds the memory",
  "a statement waits for memory while live queries run",
  "a page with room for some of the results",
  "loaded without a write once others closed",
]);
afterAll(() => reach.assertReached());

const ROWS = 3_000;
const PAD_LENGTH = 500;
/** Wide rows have their bytes in this many columns: a small frame of them is nearly all overhead. */
const WIDE_COLUMNS = 30;
/** The owner's share for live queries: a quarter of what is left beside its reserve. */
const OWNER_SHARE = 0.2;

/** What one more commit may keep, beside what was kept before it. */
const STATEMENT_ROOM_BYTES = 3 << 20;

/** Another page on the owner, with its own memory for live queries. */
async function page(owner: Awaited<ReturnType<typeof publicOwner>>, liveMemoryBytes?: number) {
  const client = new ProtocolClient(liveMemoryBytes === undefined ? {} : { liveMemoryBytes });
  const channel = new MessageChannel();
  owner.server.accept(channel.port2);
  await client.connect(channel.port1);
  return {
    client,
    db: new MinnowDatabaseClient(client, { ready: Promise.resolve() }),
    close: () => {
      client.close();
      channel.port1.close();
      channel.port2.close();
    },
  };
}
interface Watched {
  readonly store: LiveStore<LiveRow>;
  readonly from: number;
  /** It has shown rows. */
  shown: boolean;
}

const SIZES = [
  [1, 3_000],
  [8, 2_000],
  [40, 400],
  [250, 50],
  [60, 250],
  // More than run at once, each with a result that is a good part of the owner's share.
  [24, 2_000],
] as const;

for (const seed of seedsFor(
  "next-live-pressure-generated",
  [0x1f0e1, 0x1f0e2, 0x1f0e3, 0x1f0e4, 0x1f0e5, 0x1f0e6, 0x1f0e7, 0x1f0e8, 0x1f0eb],
))
  it(`live queries stay and catch up whatever the memory (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const [count, limit] = SIZES[seed % SIZES.length] ?? SIZES[0];
    const wide = Math.floor(seed / SIZES.length) % 2 === 1;
    // To read 3,000 wide rows takes 25 MiB by itself: the result has no room beside that in 32.
    const capBytes = [wide ? 40 : 32, 40, 64][int(3)] ?? 40;
    const owner = await publicOwner({ capBytes: capBytes << 20 });
    const writer = await page(owner);
    const wrong: string[] = [];
    const more = Array.from({ length: wide ? WIDE_COLUMNS : 0 }, (_, at) => `c${String(at)}`);
    const model = Array.from({ length: ROWS }, (_, at) => ({
      id: at + 1,
      v: 0,
      pad: String(at).padEnd(wide ? 8 : PAD_LENGTH, "p"),
      ...Object.fromEntries(
        more.map((name, column) => [
          name,
          `${String(at)}-${String(column)}`.padEnd(PAD_LENGTH / WIDE_COLUMNS, "c"),
        ]),
      ),
    }));
    if (wide) reach.reach("rows of many columns");
    const sql = `SELECT * FROM t WHERE id > $1 ORDER BY id LIMIT ${String(limit)}`;
    const expected = (from: number) => model.slice(from, from + limit);
    let others = null as Grant | null;
    const pages = [writer];
    try {
      await writer.db.execute(
        `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT${more.map((name) => `, ${name} TEXT`).join("")})`,
      );
      for (let at = 0; at < ROWS; at += 1_000)
        await writer.db.insert("t", model.slice(at, at + 1_000));

      // How much one of them keeps on a page.
      const first = writer.db.liveQuery<LiveRow>(sql, [0]);
      first.subscribe(() => undefined);
      await vi.waitFor(
        () => expect(first.getSnapshot()).toMatchObject({ status: "ready" }),
        20_000,
      );
      const oneBytes = first.usedBytes;
      await first.close();

      const tight = count > 1 && random() < 0.5;
      const reader = await page(
        owner,
        tight ? Math.ceil(oneBytes * count * 0.7) + 65_536 : undefined,
      );
      pages.push(reader);
      const watched: Watched[] = [];
      const watch = (from: number) => {
        const store = reader.db.liveQuery<LiveRow>(
          sql,
          [from],
          random() < 0.5 ? { key: "id" as never } : {},
        );
        const one: Watched = { store, from, shown: false };
        store.subscribe(() => {
          const now = store.getSnapshot();
          if (now.status === "ready") one.shown = true;
          else if (now.status === "error" && (one.shown || !isWaiting(now.error)))
            wrong.push(`${one.shown ? "shown" : "first"} ${String(from)}: ${String(now.error)}`);
        });
        watched.push(one);
      };
      for (let at = 0; at < count; at++) watch(int(ROWS - Math.min(limit, ROWS - 1)));

      if (count === 1) reach.reach("one live query");
      if (count >= 200) reach.reach("hundreds of live queries");
      if (limit >= 1_000) reach.reach("results of thousands of rows");
      if (count * limit * (PAD_LENGTH + 16) > capBytes * 1024 * 1024 * OWNER_SHARE)
        reach.reach("more results than the owner's share holds at once");

      /** Every live query that has rows has the current ones, and all have some unless the page is full. */
      const settled = async (after: string, all = !tight) => {
        await vi.waitFor(
          () => {
            const late = watched.filter(({ store, from, shown }) => {
              const now = store.getSnapshot();
              const rows = expected(from);
              if (!shown && !all) return false;
              return (
                now.status !== "ready" ||
                now.rows.length !== rows.length ||
                now.rows.some((row, at) => row.v !== rows[at]?.v)
              );
            });
            expect(late.length, `${after}: late of ${String(watched.length)}`).toBe(0);
          },
          { timeout: 40_000, interval: 10 },
        );
        for (const { store, from, shown } of watched)
          if (shown) expect(store.getSnapshot().rows).toEqual(expected(from));
        expect(wrong, after).toEqual([]);
      };
      if (tight)
        await vi.waitFor(() => expect(watched.some((one) => one.shown)).toBe(true), 20_000);
      await settled("loading");

      const { governor } = owner.core.harness;
      const kept = () => governor.usedBytes - governor.evictableCacheBytes;
      let keptIdle: number | null = null,
        statement: Promise<void> | null = null;
      for (let step = 1; step <= 8; step++) {
        const roll = random();
        if (others === null && roll < 0.3) {
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          others = governor.tryAdmit({
            label: "other work",
            minimumBytes: Math.max(0, free - (1 << 20)),
            spillable: false,
          });
          setTimeout(
            () => {
              others?.close();
              others = null;
            },
            50 + int(400),
          );
        }
        if (others !== null) reach.reach("a commit while other work holds the memory");
        if (random() < 0.6) {
          await writer.db.execute("UPDATE t SET v = $1", [step]);
          for (const [at, row] of model.entries()) model[at] = { ...row, v: step };
          reach.reach("a commit that changes every result");
        } else {
          const id = 1 + int(ROWS);
          await writer.db.execute("UPDATE t SET v = $1 WHERE id = $2", [step, id]);
          const row = model[id - 1];
          if (row !== undefined) model[id - 1] = { ...row, v: step };
        }
        if (others === null && keptIdle !== null && random() < 0.6) {
          // It fits beside what stayed when all was quiet, not beside what live queries take to run.
          const running = () => (owner.engine.live?.stats.running ?? 0) > 0;
          for (let turn = 0; turn < 200 && !running(); turn++)
            await new Promise((resolve) => setImmediate(resolve));
          const whileRunning = running();
          statement = governor
            .admit({
              label: "a statement",
              minimumBytes: Math.max(
                0,
                governor.capBytes - governor.reserveBytes - keptIdle - STATEMENT_ROOM_BYTES,
              ),
              spillable: false,
            })
            .then(
              async (grant) => {
                await new Promise((resolve) => setTimeout(resolve, int(100)));
                grant.close();
              },
              (error: unknown) => void wrong.push(`statement: ${String(error)}`),
            );
          if (whileRunning && governor.queued)
            reach.reach("a statement waits for memory while live queries run");
        }
        keptIdle = null;
        if (random() < 0.7) {
          await settled(`step ${String(step)}`);
          await statement;
          if (others === null) keptIdle = kept();
        }
      }
      await settled("the last commit");
      await statement;
      if (tight) {
        const missing = watched.filter(({ shown }) => !shown).length;
        if (missing > 0) reach.reach("a page with room for some of the results");
        for (const one of watched.splice(0, Math.ceil(count * 0.6))) await one.store.close();
        await settled("others closed", true);
        if (missing > 0) reach.reach("loaded without a write once others closed");
      }
      expect(LiveStore.clientUsedBytes(reader.client)).toBeLessThanOrEqual(
        reader.client.liveMemoryBytes,
      );
      for (const { store } of watched) await store.close();
      expect(LiveStore.clientUsedBytes(reader.client)).toBe(0);
    } finally {
      others?.close();
      for (const one of pages) one.close();
      await owner.close();
    }
  }, 120_000);

/** Memory that others hold, which comes back. */
const isWaiting = (error: unknown): boolean =>
  error instanceof MemoryAdmissionError && !error.overCap;

it("queries without room ask again when 6 of 24 close, without a write", async () => {
  const owner = await publicOwner({ capBytes: 40 << 20 });
  const writer = await page(owner);
  const pages = [writer];
  try {
    await writer.db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)");
    await writer.db.insert(
      "t",
      // Texts that differ: one text many times over takes less once the table is flushed.
      Array.from({ length: 1_000 }, (_, at) => ({
        id: at + 1,
        v: 0,
        pad: String(at).padEnd(PAD_LENGTH, "p"),
      })),
    );
    const sql = "SELECT id, v, pad FROM t WHERE id > $1 ORDER BY id";
    const open = (db: MinnowDatabaseClient, from: number) => {
      const store = db.liveQuery<LiveRow>(sql, [from]);
      store.subscribe(() => undefined);
      return store;
    };
    const ready = (stores: ReadonlyArray<LiveStore<LiveRow>>) =>
      stores.filter((store) => store.getSnapshot().status === "ready");
    const one = open(writer.db, 0);
    await vi.waitFor(() => expect(ready([one])).toHaveLength(1), 20_000);
    const { usedBytes } = one;
    await one.close();
    // 20 of them, of which a fifth stays free for updates.
    const reader = await page(owner, 20 * usedBytes + 65_536);
    pages.push(reader);
    const stores = Array.from({ length: 24 }, (_, from) => open(reader.db, from));
    await vi.waitFor(
      () => {
        expect(ready(stores).length).toBeGreaterThan(12);
        // The others left the owner: it keeps nothing for them.
        expect(owner.engine.live?.stats).toMatchObject({ running: 0, dirty: 0, waiting: 0 });
        expect(owner.engine.live?.stats.subscriptions).toBe(ready(stores).length);
      },
      { timeout: 20_000, interval: 10 },
    );
    const shown = ready(stores),
      without = stores.filter((store) => !shown.includes(store));
    expect(without.length).toBeGreaterThanOrEqual(6);
    // The shown ones follow a commit meanwhile.
    await writer.db.execute("UPDATE t SET v = 1 WHERE id = 500");
    await vi.waitFor(
      () => {
        for (const store of shown)
          expect(store.getSnapshot().rows.find((row) => row.id === 500)?.v).toBe(1);
      },
      { timeout: 20_000, interval: 10 },
    );
    for (const store of shown.slice(0, 6)) await store.close();
    await vi.waitFor(() => expect(ready(without).length).toBeGreaterThanOrEqual(5), {
      timeout: 20_000,
      interval: 10,
    });
    for (const store of ready(without))
      expect(store.getSnapshot().rows.find((row) => row.id === 500)?.v).toBe(1);
    for (const store of stores) await store.close();
    expect(LiveStore.clientUsedBytes(reader.client)).toBe(0);
  } finally {
    for (const each of pages) each.close();
    await owner.close();
  }
}, 120_000);
