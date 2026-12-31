/** One worker clock slices admission work across many small tables, including cancellation. */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { taskClock } from "../exec/pipeline.js";
import { createReach, WRITE_MINIMUM_CLOCK_STATES } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Harness, autocommit, batch, column, ints, tableInput, INT } from "./test-support.js";

const reach = createReach("write minimum task clock", WRITE_MINIMUM_CLOCK_STATES);
for (const seed of seedsFor("next-write-minimum-clock", [0xb3c4]))
  it(`slices the whole publication minimum and settles close (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.record({ tables: fc.integer({ min: 8, max: 16 }), cancel: fc.boolean() }),
        async (s) => {
          reach.beginHistory();
          const h = new Harness("strict", "memory");
          const path = await h.open();
          try {
            await autocommit(path, async (st) => {
              for (let i = 0; i < s.tables; i++)
                await st.changeCatalog({
                  kind: "createTable",
                  table: tableInput(`t${String(i)}`, [column("id", INT, false)]),
                });
            });
            let checks = 0,
              taskRan = false;
            // Host speed cannot erase the yield state (same seam as staging-retirement.test.ts).
            const clock = vi.spyOn(taskClock, "due").mockImplementation(() => ++checks % 4 === 0);
            let tx: Awaited<ReturnType<typeof path.begin>> | null = null;
            let timer: ReturnType<typeof setImmediate> | undefined;
            try {
              tx = await path.begin();
              const st = tx.statement({
                rules: () => ({ check: () => null, generate: () => undefined }),
              });
              timer = setImmediate(() => {
                taskRan = true;
                if (s.cancel) void path.close();
              });
              const pending = Promise.resolve(
                st.changeCatalog({
                  kind: "createTable",
                  table: tableInput("last", [column("id", INT, false)]),
                }),
              );
              if (s.cancel) {
                await expect(pending).rejects.toMatchObject({ code: "MINNOW_WRITE_PATH_CLOSED" });
                await path.close();
                reach.reach("close drains sliced state pin");
              } else {
                await pending;
                expect(taskRan).toBe(true);
                await st.end();
                await (
                  await tx.commit(null)
                ).durable;
                expect(path.catalog.tables).toHaveLength(s.tables + 1);
                reach.reach("task turn during cumulative small tables");
              }
              reach.reach("shared clock due repeatedly");
              expect(checks).toBeGreaterThanOrEqual(4);
            } finally {
              if (timer !== undefined) clearImmediate(timer);
              clock.mockRestore();
              tx?.rollback();
            }
          } finally {
            await h.close();
          }
          expect(h.governor.usedBytes).toBe(0);
          reach.reach("all state credit returned");
        },
      ),
      { seed, numRuns: 16 },
    );
  }, 120000);
it("reaches admission task-clock states", () => reach.assertReached());

it("does not yield per memtable column chunk when the task clock is not due", async () => {
  const h = new Harness("strict", "memory");
  const path = await h.open();
  try {
    const cols = Array.from({ length: 12 }, (_, i) => column(`c${String(i)}`, INT, false));
    let tableId = 0;
    await autocommit(path, async (st) => {
      const created = await st.changeCatalog({
        kind: "createTable",
        table: tableInput("wide_mem", cols, { primaryKey: null }),
      });
      tableId = created.id ?? 0;
    });
    const rows = Array.from({ length: 2_000 }, (_, i) => i);
    await autocommit(path, (st) =>
      st.table(tableId).insert(batch(...cols.map(() => ints(rows))), null),
    );
    let clockDueChecks = 0;
    let tasksDuringDdl = 0;
    const clock = vi.spyOn(taskClock, "due").mockImplementation(() => {
      clockDueChecks++;
      return false;
    });
    const timer = setInterval(() => {
      tasksDuringDdl++;
    }, 0);
    try {
      await autocommit(path, (st) =>
        st.changeCatalog({
          kind: "createTable",
          table: tableInput("after_wide", [column("id", INT, false)]),
        }),
      );
      // Stepping `nativeGroupOptions` must consult `taskClock.due()` without forcing a task yield
      // per chunk/column (12 columns × 2+ chunks would otherwise force >= 36 task turns).
      expect(clockDueChecks).toBeGreaterThan(20);
      expect(tasksDuringDdl).toBeLessThanOrEqual(4);
    } finally {
      clearInterval(timer);
      clock.mockRestore();
    }
  } finally {
    await h.close();
  }
});
