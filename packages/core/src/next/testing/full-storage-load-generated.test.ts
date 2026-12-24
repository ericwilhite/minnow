/**
 * Two tabs that write, read, export and check a database at once, in a 32 MB memory limit, while
 * the disk fills and frees.
 *
 * Law (docs, storage, "When storage is full", and engine/memory: a statement finishes, or is
 * refused with 53200): a full disk stops writes only. Every request gets its answer or a typed
 * refusal in bounded time, also when the rows the full disk could not take fill the memory limit,
 * and a strict commit that was acknowledged is there afterwards.
 */
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { createReach, FULL_STORAGE_LOAD_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { fullStorageTiming } from "../owner/full-storage-timing.js";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import { FullStorageWorld } from "./full-storage.test-support.js";

vi.setConfig({ testTimeout: 180_000 });

const SEEDS = seedsFor(
  "next-full-storage-load-generated",
  Array.from({ length: 10 }, (_, index) => index + 1),
);
const reach = createReach("next-full-storage-load-generated", FULL_STORAGE_LOAD_REACH);

/** A request without an answer for this long hangs: with room, each takes well under a second. */
const ANSWER_MS = 30_000;
/** What a request may be refused with, by name. Anything else is a defect. */
const REFUSALS = {
  write: ["StoreQuotaError", "MemoryAdmissionError"],
  read: ["StoreQuotaError", "MemoryAdmissionError"],
  // Its snapshot, or its owner, went while the database reopened.
  export: [
    "StoreQuotaError",
    "MemoryAdmissionError",
    "SnapshotHandleError",
    "OwnerUnreachableError",
  ],
  integrity: ["StoreQuotaError", "MemoryAdmissionError", "ParseBudgetError", "ReadDeniedError"],
};

const TIMING = { ...fullStorageTiming };
beforeEach(() => {
  vi.spyOn(console, "error").mockImplementation(() => undefined);
  Object.assign(fullStorageTiming, {
    probeMs: 10,
    probeMaxMs: 40,
    restartMs: 100,
    restartMaxMs: 400,
  });
});
afterEach(() => {
  Object.assign(fullStorageTiming, TIMING);
  vi.restoreAllMocks();
});
afterAll(() => {
  reach.assertReached();
});

const pause = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

for (const seed of SEEDS) {
  it(`answers every request while the disk fills and frees (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const chance = (p: number) => random() < p;
    const store = chance(0.5) ? "IndexedDB" : "OPFS";
    const durability = chance(0.3) ? "strict" : "relaxed";
    reach.beginHistory();
    reach.reach(store);
    reach.reach(durability);
    const world = new FullStorageWorld({ store, durability, seed });
    const { disk } = world;
    const tabs = [world.tab().db, world.tab().db] as const;
    const [db] = tabs;
    await db.ready();
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, b TEXT)");
    const stored: number[] = [];
    let id = 0;
    const insert = async (on: MinnowDatabaseClient, bytes: number) => {
      const mine = ++id;
      await on.execute(`INSERT INTO t VALUES (${String(mine)}, '${"x".repeat(bytes)}')`);
      if (durability === "strict") stored.push(mine);
    };
    const wide = () => 200_000 + int(900_000);
    for (let rows = 8 + int(14); rows > 0; rows--) await insert(db, wide());

    const full = () => disk.quota <= disk.used;
    const requests = {
      write: (on: MinnowDatabaseClient) => insert(on, chance(0.3) ? wide() : 100),
      read: async (on: MinnowDatabaseClient) => {
        const [row] = await on.query<{ n: number; m: number }>(
          "SELECT count(*)::int AS n, (SELECT count(*)::int FROM t) AS m FROM t",
        );
        expect(row?.n).toBe(row?.m);
      },
      export: (on: MinnowDatabaseClient) => on.exportSnapshot(),
      integrity: async (on: MinnowDatabaseClient) => {
        expect(await on.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
      },
    };
    const waiting = new Set<string>();
    const ask = async (on: MinnowDatabaseClient) => {
      const roll = random();
      const kind =
        roll < 0.45 ? "write" : roll < 0.7 ? "read" : roll < 0.88 ? "export" : "integrity";
      const wasFull = full();
      const name = `${kind} ${String(waiting.size)}`;
      waiting.add(name);
      const refused = await Promise.race([
        requests[kind](on).then(
          () => null,
          (error: unknown) => error as Error,
        ),
        pause(ANSWER_MS).then(() => {
          throw new Error(`No answer in ${String(ANSWER_MS)} ms: ${[...waiting].join(", ")}`);
        }),
      ]);
      waiting.delete(name);
      if (refused === null) {
        if (wasFull && full() && kind !== "write") reach.reach(`${kind} while full`);
        return;
      }
      if (!REFUSALS[kind].includes(refused.name)) throw refused;
      if (kind === "write" && refused.name === "StoreQuotaError") reach.reach("write refused");
      if (refused.name !== "StoreQuotaError" && kind === "export")
        reach.reach("export refused as retryable");
    };

    const over = new AbortController();
    const filling = (async () => {
      while (!over.signal.aborted) {
        disk.fill(chance(0.5) ? 0 : int(2_500_000));
        await pause(20 + int(200));
        if (chance(0.5)) {
          disk.free();
          if (waiting.size > 0) reach.reach("freed while requests ran");
        }
        await pause(int(100));
      }
    })();
    try {
      await Promise.all(
        tabs.flatMap((tab) =>
          Array.from({ length: 2 + int(2) }, async () => {
            for (let left = 3 + int(6); left > 0; left--) await ask(tab);
          }),
        ),
      );
    } finally {
      over.abort();
      await filling;
      disk.free();
    }
    const ids = async () => Array.from(await db.query<{ id: number }>("SELECT id FROM t"));
    await expect.poll(ids, { timeout: ANSWER_MS }).toBeDefined();
    const there = new Set((await ids()).map((row) => row.id));
    expect(stored.filter((mine) => !there.has(mine))).toEqual([]);
    for (const tab of tabs) await tab.close();
  });
}
