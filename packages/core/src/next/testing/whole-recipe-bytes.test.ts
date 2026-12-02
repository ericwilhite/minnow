/**
 * A one-segment table's whole recipe is charged at least what it keeps once installed, and not
 * much more. #82 round 5 review (P2): twelve whole recipes, about 804 B each at two columns, ran
 * with no charge. Round 6 review (P2, P3): the charge left out the runtime's bookkeeping of an
 * installed recipe (1,988 B kept for 804 B held), a published memtable's replacement group (about
 * 3,107 B more), and priced the catalog's columns where the recipe keeps the memtable's physical
 * ones; and the check measured the pricing helper, not the grant a live recipe holds. Law:
 * memory/governor.ts rule 2 (an owner keeps a charge for as long as it keeps the memory).
 *
 * Generated over its dimensions: the column count, a resident or a published memtable, and the
 * schema (as written; columns dropped or added by a catalog-only ALTER after the row was written).
 * Recipes are installed through the query runtime's own path (`retryResidentSources`, which
 * retains a one-segment table whole), one per view of the same table, all held at once; the heap's
 * growth per recipe under forced collection is what one installed recipe keeps, and the governor's
 * held bytes per recipe are its charge. Views and their segments stay alive across the baseline,
 * so only the recipes are counted.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the heap measurement.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the heap measurement.
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import type { Snapshot, TableReadOptions } from "../access/snapshot.js";
import { PreparationGovernor } from "../exec/preparation.js";
import { QueryRuntime } from "../exec/run.js";
import { Governor } from "../memory/governor.js";
import { StorageCore } from "./storage-core.js";

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;

async function heap(): Promise<number> {
  for (let round = 0; round < 3; round++) {
    await new Promise((resolve) => setImmediate(resolve));
    gc();
  }
  return process.memoryUsage().heapUsed;
}

const RECIPES = 1024;
/** A charge may exceed what is kept by this factor: V8's layout between builds. */
const SLACK = 1.1;

type Schema = "as written" | "columns dropped" | "columns added";

for (const columns of [2, 32, 128])
  for (const published of [false, true])
    for (const schema of ["as written", "columns dropped", "columns added"] as Schema[])
      it(`a whole recipe over ${String(columns)} columns (${published ? "published" : "resident"}, ${schema}) is charged what it keeps`, async () => {
        const core = await new StorageCore(8192).open();
        let reader: Snapshot | undefined;
        try {
          // The row is written with `physical` columns; the catalog then has `columns`.
          const physical = schema === "columns added" ? 2 : columns;
          const names = Array.from({ length: physical - 1 }, (_, i) => `v${String(i)}`);
          await core.execute(
            `CREATE TABLE t(id INT PRIMARY KEY, ${names.map((name) => `${name} INT`).join(", ")})`,
          );
          await core.writeBatch("insertBatch", "t", [
            { id: 1, ...Object.fromEntries(names.map((name) => [name, 1])) },
          ]);
          if (schema === "columns dropped")
            for (const name of names.slice(1))
              await core.execute(`ALTER TABLE t DROP COLUMN ${name}`);
          if (schema === "columns added")
            for (let i = 0; i < columns - 2; i++)
              await core.execute(`ALTER TABLE t ADD COLUMN a${String(i)} INT`);
          reader = core.harness.path.pin();
          // Published after the reader's snapshot: its one segment is a published memtable.
          if (published) {
            await core.harness.path.recycleLog();
            await core.harness.path.quiesce();
          }
          const id = reader.catalog.tableByName("t")?.id;
          if (id === undefined) throw new Error("table t");
          const budget = {
            allocate: () => false,
            free: () => undefined,
          } as unknown as TableReadOptions["budget"];
          const pinned = reader;
          const views = Array.from({ length: RECIPES }, () => pinned.table(id, { budget }));
          for (const view of views)
            expect(view instanceof Promise ? null : view.segmentAt?.(0)?.kind).toBe("memory");
          // Table id i is the i-th view: each recipe is installed in its own slot, as a UNION's.
          const view = { table: (index: number) => views[index], pages: pinned.pages } as never;
          const plan = { root: { op: "scan" }, clockSlot: null, parameters: [] } as never;
          const kept: number[] = [];
          let held = 0;
          for (let round = 0; round < 4; round++) {
            const governor = new Governor(256 << 20);
            const preparation = new PreparationGovernor(governor);
            const runtime = new QueryRuntime(
              plan,
              { governor, queryId: 1, parameters: [] } as never,
              view,
              new AbortController().signal,
              null,
              preparation,
            );
            const before = await heap();
            for (let index = 0; index < RECIPES; index++) {
              const installed = runtime.retryResidentSources([{ tableId: index }]);
              expect(installed instanceof Promise ? await installed : installed).toBe(true);
            }
            const during = await heap();
            held = governor.usedBytes / RECIPES;
            await runtime.close();
            preparation.close();
            expect(governor.usedBytes, "every recipe's charge returned").toBe(0);
            kept.push((during - before) / RECIPES);
          }
          kept.sort((a, b) => a - b);
          const median = ((kept[1] ?? 0) + (kept[2] ?? 0)) / 2;
          const rounds = kept.map((k) => k.toFixed(0)).join(", ");
          expect(median, "an installed recipe keeps something").toBeGreaterThan(0);
          expect(held, `charged at least what one keeps (rounds ${rounds})`).toBeGreaterThanOrEqual(
            median,
          );
          expect(held, `and not far above it (rounds ${rounds})`).toBeLessThanOrEqual(
            median * SLACK,
          );
        } finally {
          reader?.release();
          await core.close();
        }
      }, 120_000);
