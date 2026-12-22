/**
 * Compaction flushes its table before it rewrites it. That flush is one of the table's flushes, so
 * it must not run beside another: both would fold the same frozen memtable and retire the same
 * directory and statistics.
 *
 * Law: an extent is retired exactly once, by the publication that replaces it (access/write-path.ts
 * `ExtentDelta`, which storage's extent list checks), and maintenance changes no rows (docs,
 * "Snapshots and maintenance").
 *
 * Each case holds compaction's own flush just before it publishes, asks for another flush of the
 * same table (`quiesce`, as an idle reclaim under memory pressure does), then lets both go.
 */
import { expect, it } from "vitest";
import {
  Harness,
  INT,
  autocommit,
  batch,
  column,
  ints,
  locatedRowsOf,
  locators,
  rowsOf,
  rules,
  tableInput,
} from "./test-support.js";

const ROWS = 8;

/** Lets every task and timer already due run, so a flush that can start has started. */
async function settle(): Promise<void> {
  for (let turn = 0; turn < 20; turn++) await new Promise((resolve) => setTimeout(resolve, 1));
}

for (const [name, explicit] of [
  ["background compaction", false],
  ["compact()", true],
] as const)
  it(`${name} never flushes its table beside another flush`, async () => {
    let armed = false,
      publishing = 0,
      together = 0;
    let entered: () => void = () => undefined,
      resume: () => void = () => undefined;
    const atPublish = new Promise<void>((resolve) => (entered = resolve));
    const held = new Promise<void>((resolve) => (resume = resolve));
    const harness = new Harness("strict", "sim", ROWS, undefined, {
      merges: { mode: "manual" },
      compaction: {
        mode: explicit ? "manual" : "auto",
        minSparseGroupRows: 1,
        minSmallGroupRun: 2,
      },
      beforeFlushPublish: async () => {
        if (!armed) return;
        publishing += 1;
        together = Math.max(together, publishing);
        entered();
        await held;
        publishing -= 1;
      },
    });
    try {
      const path = await harness.open();
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false)]),
            })
          ).id ?? 0;
      });
      const kept: number[] = [];
      const ids = (from: number, count: number) => {
        const made = Array.from({ length: count }, (_, k) => from + k);
        kept.push(...made);
        return batch(ints(made));
      };
      await autocommit(path, (s) => s.table(t).insert(ids(0, ROWS), null));
      await path.quiesce();

      // Three quarters of the first group deleted, beside a full memtable that folds them.
      const view = path.pin();
      const doomed = (await locatedRowsOf(view, t)).filter((row) => Number(row.values[0]) % 4 > 0);
      view.release();
      await autocommit(path, async (s) => {
        await s.table(t).delete(
          batch(
            locators(
              doomed.map((row) => row.locator),
              t,
            ),
          ),
          null,
        );
        await s.table(t).insert(ids(ROWS, ROWS), null);
      });
      for (const row of doomed) kept.splice(kept.indexOf(Number(row.values[0])), 1);

      // Each writer's first row freezes the full memtable before it, whose flush runs while the
      // writer holds the slot, so no compaction starts. The second flush leaves the sparse group
      // with nothing in memory: work for compaction. That writer's commit starts the background
      // pass, and leaves two rows in the live memtable for compaction to flush.
      for (const [from, count] of [
        [2 * ROWS, ROWS],
        [3 * ROWS, 2],
      ] as const) {
        const { flushes } = path.maintenance;
        const tx = await path.begin();
        const statement = tx.statement({ rules });
        await statement.table(t).insert(ids(from, count), null);
        await statement.end();
        while (path.maintenance.flushes === flushes) await settle();
        armed = count < ROWS;
        await (
          await tx.commit(null)
        ).durable;
      }

      const compacting = explicit ? path.compact() : null;
      await atPublish;
      const flushed = path.quiesce();
      await settle();
      expect(together, "two flushes of one table wrote at once").toBe(1);
      armed = false;
      resume();
      await compacting;
      await flushed;
      await path.quiesce();

      expect(path.failure).toBeNull();
      for (let open = 0; open < 2; open++) {
        const now = (open === 0 ? path : await harness.reopen()).pin();
        try {
          expect((await rowsOf(now, t)).map((row) => Number(row[0])).sort((a, b) => a - b)).toEqual(
            [...kept].sort((a, b) => a - b),
          );
        } finally {
          now.release();
        }
      }
      await harness.space.audit();
    } finally {
      armed = false;
      resume();
      await harness.close();
    }
  }, 20_000);
