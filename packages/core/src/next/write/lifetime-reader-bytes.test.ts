/**
 * What the open readers of a table's index runs hold, as the governor counts it.
 *
 * Law (next/memory/README.md, lifetime holdings): the figure is what the current state keeps until
 * close, exact at every moment. Every admission asks for it, several times, so its cost must not
 * grow with the table: seen as two thirds of the work of the statements beside an upsert at 24 MiB,
 * over a table that memory pressure had left in many small runs.
 *
 * Other suites check the kept sum against a new one on every read (`VERIFY_CACHED_BYTES`); this one
 * counts what a read costs, so it turns that off.
 */
import { expect, it, vi } from "vitest";
import { need } from "./bytes.js";
import { autocommit, batch, column, Harness, INT, ints, tableInput } from "./test-support.js";

vi.hoisted(() => {
  process.env.MINNOW_VERIFY_CACHED_BYTES = "0";
});

const MEMTABLE_ROWS = 16;

it("follows the open readers, and goes through the runs only when they changed", async () => {
  const harness = new Harness("strict", "memory", MEMTABLE_ROWS);
  let path = await harness.open();
  const tables: number[] = [];
  for (const name of ["t", "other"])
    await autocommit(path, async (statement) => {
      const made = await statement.changeCatalog({
        kind: "createTable",
        table: tableInput(name, [column("id", INT, false)]),
      });
      tables.push(made.id ?? 0);
    });
  const [t, other] = [need(tables[0]), need(tables[1])];
  const insert = (table: number, from: number, rows: number) =>
    autocommit(path, (statement) =>
      statement
        .table(table)
        .insert(batch(ints(Array.from({ length: rows }, (_, at) => from + at))), null),
    );
  for (let k = 0; k < 12; k++) await insert(t, k * MEMTABLE_ROWS, MEMTABLE_ROWS);
  await insert(other, 0, 4 * MEMTABLE_ROWS);
  await path.recycleLog();
  await path.quiesce();
  // Opened again, no reader is open yet.
  path = await harness.reopen();
  await path.quiesce();

  const { governor } = harness;
  const runsOf = (table: number) => need(path.state().tables.get(table)).runs;
  const refs = [...runsOf(t).values()].flat();
  expect(refs.length).toBeGreaterThan(1);

  // Each reader counts from the moment it opens.
  let opened = 0;
  for (const ref of refs) {
    const before = governor.permanentBytes;
    const reader = await path.shared.runReader(ref);
    expect(governor.permanentBytes - before).toBe(reader.bytes);
    opened += reader.bytes;
  }
  const all = governor.permanentBytes;

  // Asked for again, nothing goes through the runs.
  const runs = runsOf(t);
  let walks = 0;
  Object.defineProperty(runs, "values", {
    value: () => {
      walks++;
      return Map.prototype.values.call(runs) as ReturnType<typeof runs.values>;
    },
  });
  for (let k = 0; k < 1_000; k++) expect(governor.permanentBytes).toBe(all);
  expect(walks).toBe(0);

  // And no longer once its table is gone.
  await autocommit(path, async (statement) => {
    await statement.changeCatalog({ kind: "dropTable", tableId: t });
  });
  await path.quiesce();
  expect(all - governor.permanentBytes).toBeGreaterThanOrEqual(opened);
  await path.close();
});
