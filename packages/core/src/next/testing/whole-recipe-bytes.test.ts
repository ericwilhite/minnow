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
import { currentInput } from "../lower/ddl.js";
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
/**
 * Rounds a case measures: enough that Node 22's low mode, which took one to three of eight rounds
 * in 32 runs (#82 round 9 review, P2), never takes the highest.
 */
const ROUNDS = 8;

function medianOf(sorted: number[]): number {
  const middle = sorted.length / 2;
  return ((sorted[Math.ceil(middle) - 1] ?? 0) + (sorted[Math.floor(middle)] ?? 0)) / 2;
}

/**
 * A charge may exceed what is kept by this factor: V8's layout between builds. It bounds the
 * charge against the highest round, not the median: on Node 22 (the oldest supported) what a
 * recipe keeps falls in two modes about 800 B apart (rounds 1,453, 1,464, 1,478 and 2,264 B at
 * 32 columns, CI run 46890131048), so a median between them is no measure of what one may keep,
 * while a charge twice what it keeps still exceeds the highest.
 */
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
          for (let round = 0; round < ROUNDS; round++) {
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
          const median = medianOf(kept);
          const highest = kept.at(-1) ?? 0;
          const rounds = kept.map((k) => k.toFixed(0)).join(", ");
          expect(median, "an installed recipe keeps something").toBeGreaterThan(0);
          expect(held, `charged at least what one keeps (rounds ${rounds})`).toBeGreaterThanOrEqual(
            median,
          );
          expect(held, `and not far above it (rounds ${rounds})`).toBeLessThanOrEqual(
            highest * SLACK,
          );
        } finally {
          reader?.release();
          await core.close();
        }
      }, 120_000);

/**
 * A point recipe (`retainSourceRow`, a memtable of more than one chunk or a table of several
 * segments) keeps a chunk reference per physical column, so it is priced by the memtable's
 * physical columns, not the catalog's. #82 round 7 review (P3): 1,278 of 1,280 columns dropped by
 * a catalog-only ALTER, a point recipe charged 9,248 B kept 13,294-13,432 B.
 */
it("a point recipe is charged by the memtable's physical columns after catalog-only drops", async () => {
  const physical = 1280;
  const names = Array.from({ length: physical - 1 }, (_, i) => `x${String(i)}`);
  // Two rows a memtable: three rows make two memtable segments, so the key read takes a point
  // recipe rather than retaining the table whole.
  // The log is never recycled, so the memtables stay resident through the ALTERs.
  const core = await new StorageCore(2, { logRecycleBytes: 2 ** 32 }).open();
  let reader: Snapshot | undefined;
  try {
    await core.execute(
      `CREATE TABLE t(id INT PRIMARY KEY, ${names.map((name) => `${name} INT`).join(", ")})`,
    );
    await core.writeBatch(
      "insertBatch",
      "t",
      Array.from({ length: 3 }, (_, id) => ({
        id,
        ...Object.fromEntries(names.map((name) => [name, 1])),
      })),
    );
    // Keep the last physical column at the third catalog position, then drop x0 through SQL:
    // the final DROP sees a remapped column, and the priced catalog keeps x1278 at visible
    // position 1 over physical 1,279, while the rows' chunk references stay in place.
    const table = core.harness.path.catalog.tableByName("t");
    if (table === undefined) throw new Error("table t");
    expect(table.columns).toHaveLength(physical);
    const { input, columns } = currentInput(
      table,
      table.columns.filter((_, i) => i < 2 || i === physical - 1),
    );
    await core.change({ kind: "alterTable", tableId: table.id, table: { ...input, columns } });
    await core.execute("ALTER TABLE t DROP COLUMN x0");
    reader = core.harness.path.pin();
    const id = table.id;
    const budget = {
      allocate: () => false,
      free: () => undefined,
    } as unknown as TableReadOptions["budget"];
    const pinned = reader;
    const points = 512;
    const views = Array.from({ length: points }, () => pinned.table(id, { budget }));
    for (const view of views) {
      if (view instanceof Promise) throw new Error("a resident view");
      expect(view.columns, "the catalog's columns").toHaveLength(2);
      expect(view.segmentCount, "segments").toBeGreaterThan(1);
      for (const at of [0, 1]) {
        const segment = view.segmentAt?.(at);
        expect(segment?.kind).toBe("memory");
        if (view === views[0])
          expect(segment, "the point's physical column count").toHaveProperty(
            "memtable.chunks.length",
            physical,
          );
      }
    }
    const view = { table: (index: number) => views[index], pages: pinned.pages } as never;
    const plan = { root: { op: "scan" }, clockSlot: null, parameters: [] } as never;
    // A frozen memtable's row and the live memtable's row: both are older than the catalog.
    for (const locator of [0, 65536]) {
      const kept: number[] = [];
      let held = 0;
      for (let round = 0; round < 4; round++) {
        const governor = new Governor(128 << 20);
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
        for (let index = 0; index < points; index++) {
          const installed = runtime.retainSourceRow(index, locator);
          expect(installed instanceof Promise ? await installed : installed, "a point recipe").toBe(
            true,
          );
        }
        const during = await heap();
        held = governor.usedBytes / points;
        await runtime.close();
        preparation.close();
        expect(governor.usedBytes, "every recipe's charge returned").toBe(0);
        kept.push((during - before) / points);
      }
      kept.sort((a, b) => a - b);
      const median = medianOf(kept);
      const rounds = kept.map((k) => k.toFixed(0)).join(", ");
      expect(
        held,
        `locator ${String(locator)} charged at least what one keeps (rounds ${rounds})`,
      ).toBeGreaterThanOrEqual(median);
    }
  } finally {
    reader?.release();
    await core.close();
  }
}, 600_000);

/**
 * One whole recipe in each of many runtimes, as a key read installs it: the runtime's first
 * recipe allocates its bookkeeping's backing stores, which a runtime sharing 1,024 recipes spreads
 * thin (`RECIPE_RUNTIME_BYTES`). #82 round 7 review (an earlier reviewer's probe,
 * `single-runtime-heap`): charged 2,036 B, kept 2,195-2,322 B; published, 4,352 B against 4,369-
 * 4,391 B.
 */
for (const published of [false, true])
  it(`one whole recipe per runtime (${published ? "published" : "resident"}) is charged what it keeps`, async () => {
    const core = await new StorageCore(8192).open();
    const runtimes = 1536;
    const pins: Snapshot[] = [];
    try {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v INT)");
      await core.writeBatch("insertBatch", "t", [{ id: 1, v: 1 }]);
      for (let i = 0; i < ROUNDS * runtimes; i++) pins.push(core.harness.path.pin());
      if (published) {
        await core.harness.path.recycleLog();
        await core.harness.path.quiesce();
      }
      const id = pins[0]?.catalog.tableByName("t")?.id;
      if (id === undefined) throw new Error("table t");
      const budget = {
        allocate: () => false,
        free: () => undefined,
      } as unknown as TableReadOptions["budget"];
      const plan = { root: { op: "scan" }, clockSlot: null, parameters: [] } as never;
      const kept: number[] = [];
      let held = 0;
      for (let round = 0; round < ROUNDS; round++) {
        const governor = new Governor(128 << 20);
        const cases = pins.slice(round * runtimes, (round + 1) * runtimes).map((pin, i) => {
          const table = pin.table(id, { budget });
          if (table instanceof Promise) throw new Error("a resident view");
          expect(table.segmentAt?.(0)?.kind).toBe("memory");
          const preparation = new PreparationGovernor(governor);
          const runtime = new QueryRuntime(
            plan,
            { governor, queryId: i + 1, parameters: [] } as never,
            { table: () => table, pages: pin.pages } as never,
            new AbortController().signal,
            null,
            preparation,
          );
          return { runtime, preparation };
        });
        const before = await heap();
        for (const { runtime } of cases) {
          const installed = runtime.retryResidentSources([{ tableId: id }]);
          expect(installed instanceof Promise ? await installed : installed).toBe(true);
        }
        const during = await heap();
        held = governor.usedBytes / runtimes;
        for (const { runtime, preparation } of cases) {
          await runtime.close();
          preparation.close();
        }
        expect(governor.usedBytes, "every recipe's charge returned").toBe(0);
        kept.push((during - before) / runtimes);
      }
      kept.sort((a, b) => a - b);
      const median = medianOf(kept);
      const rounds = kept.map((k) => k.toFixed(0)).join(", ");
      expect(held, `charged at least what one keeps (rounds ${rounds})`).toBeGreaterThanOrEqual(
        median,
      );
      // Each runtime pays its first recipe's stores: not far above what it keeps.
      // Against the highest round, as above (`SLACK`): Node 22 keeps in two modes.
      expect(held, `and not far above it (rounds ${rounds})`).toBeLessThanOrEqual(
        (kept.at(-1) ?? 0) * 1.25,
      );
    } finally {
      for (const pin of pins) pin.release();
      await core.close();
    }
  }, 300_000);
