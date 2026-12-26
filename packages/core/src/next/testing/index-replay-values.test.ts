/**
 * An index build replayed at open, over stored groups that hold large values out of line.
 *
 * Law: a committed transaction survives a crash (docs, transactions: durability), so a store that
 * committed CREATE INDEX opens again under the cap it was built with, with every row and with
 * every index as its rows say. Memory a replayed read is refused is asked for again
 * (write/engine.ts `#replayRead`), never the end of the open while the cap allows more.
 *
 * Generated: rows, how many of them are large and how large (from just past what a page holds in
 * line to over a megabyte), rows deleted, rows not yet in a group, the indexes, and the cap.
 *
 * Limits: one table, its text column first in each index; the simulated OPFS store, killed after
 * the last commit. Rows with large values have a null in the index's other column, as an index
 * holds no key that long.
 */
import { afterAll, afterEach, expect, it } from "vitest";
import { createReach, INDEX_REPLAY_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { LARGE_VALUE_BYTES } from "../page/large-value.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import { ReplayReadBudget } from "../write/replay-read-budget.js";

const MIB = 1024 * 1024;
const reach = createReach("index replay values", INDEX_REPLAY_REACH);
afterAll(() => {
  reach.assertReached();
});
const observe = ReplayReadBudget.observe;
afterEach(() => {
  ReplayReadBudget.observe = observe;
});

it.each(seedsFor("next-index-replay-values", [1, 2, 3, 4, 5, 6, 7, 8]))(
  "opens a store whose log ends with index builds over large values (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const int = (from: number, to: number) => from + Math.floor(random() * (to - from + 1));
    reach.beginHistory();
    const disk = new SimDisk({ seed });
    const memoryLimitBytes = int(28, 96) * MIB;
    const open = () => MinnowDatabase.open({ backend: new SimBackend(disk), memoryLimitBytes });

    /** Each row's text, as one character repeated, and its number. */
    const model = new Map<number, { readonly text: string; readonly n: number | null }>();
    const db = await open();
    let nextId = 1;
    const insert = async (count: number, large: number) => {
      const from = nextId;
      nextId += count;
      const every = large === 0 ? 0 : Math.ceil(count / large);
      const size =
        random() < 0.5 ? LARGE_VALUE_BYTES + int(1, 4_096) : int(LARGE_VALUE_BYTES, 1_200_000);
      const isLarge = (id: number) => every > 0 && (id - from) % every === 0;
      for (let id = from; id < nextId; id++)
        model.set(
          id,
          isLarge(id) ? { text: "x".repeat(size), n: null } : { text: `k${String(id)}`, n: id },
        );
      const test = every === 0 ? "false" : `(g - ${String(from)}) % ${String(every)} = 0`;
      await db.execute(
        `INSERT INTO t SELECT g, CASE WHEN ${test} THEN repeat('x', ${String(size)}) ELSE 'k' || g END,
                CASE WHEN ${test} THEN NULL ELSE g END
           FROM generate_series(${String(from)}, ${String(nextId - 1)}) s(g)`,
      );
    };
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, k TEXT, n INT)");
    for (let batch = int(1, 3); batch > 0; batch--) await insert(int(200, 5_000), int(1, 6));
    await db.compact();
    reach.reach("values stored out of line in a group");
    if (random() < 0.5) {
      const step = int(2, 9);
      await db.execute(`DELETE FROM t WHERE id % ${String(step)} = 1`);
      for (const id of [...model.keys()]) if (id % step === 1) model.delete(id);
      reach.reach("rows deleted from a group");
    }
    if (random() < 0.5) {
      await insert(int(1, 300), int(0, 2));
      reach.reach("rows in memory beside groups");
    }
    const indexes = int(1, 2);
    for (let i = 0; i < indexes; i++)
      await db.execute(`CREATE INDEX t_k${String(i)} ON t (k, n${i === 0 ? "" : ", id"})`);
    if (indexes > 1) reach.reach("several indexes replayed");

    disk.kill();
    await db.close().catch(() => undefined);
    const reads: ReplayReadBudget[] = [];
    ReplayReadBudget.observe = (budget) => reads.push(budget);
    const again = await open();
    try {
      // The request that failed the read is more than any its budget refused.
      if (reads.some((read) => read.fatal > 0 && !read.refusedRequest(read.fatal)))
        reach.reach("a read refused memory for its values and a part of a large one");
      const rows = await again.query("SELECT id, k, n FROM t ORDER BY id");
      expect(rows.tuples()).toEqual([...model].map(([id, { text, n }]) => [id, text, n]));
      expect(await again.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
    } finally {
      await again.close();
    }
  },
  120_000,
);
