/**
 * TRUNCATE survives a power loss at every physical step (crash-sweep.test-support.ts `sweep`):
 * its commit (the log frame), the root that first carries the empty table and retires the
 * replaced storage, and the flushes after it. A truncate the client was told committed never
 * gives its rows back after reopen; an interrupted one keeps the table whole or empties it whole;
 * a transaction that inserts, truncates and inserts again keeps exactly its later rows.
 *
 * Law: PostgreSQL TRUNCATE is transactional (it commits and rolls back atomically); the write
 * path's durability contract (access/write-path.ts: an acknowledged commit survives a crash);
 * and extent-list reachability (every root reaches what its extent list names, checked by `verify`).
 */
import { it, vi } from "vitest";
import type { SimDisk } from "../storage/sim-disk.js";
import { MEMTABLE_ROWS, sweep, type Outcome } from "./crash-sweep.test-support.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rules,
  tableInput,
} from "./test-support.js";

vi.setConfig({ testTimeout: 1_200_000 });

/** A table over several groups and an index, truncated, written, truncated in a transaction. */
async function truncateScenario(harness: Harness, outcome: Outcome): Promise<void> {
  let path = await harness.open();
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false), column("v", INT)]),
        })
      ).id ?? 0;
  });
  const present = (): number[] =>
    [...outcome.acked].filter(([, state]) => state !== "deleted").map(([id]) => id);
  const insert = async (ids: number[], value: (id: number) => number) => {
    for (const id of ids) outcome.uncertain.set(id, [outcome.acked.get(id) ?? "absent", value(id)]);
    outcome.atomic?.push(ids);
    await autocommit(path, (s) => s.table(t).insert(batch(ints(ids), ints(ids.map(value))), null));
    for (const id of ids) {
      outcome.uncertain.delete(id);
      outcome.acked.set(id, value(id));
    }
  };
  /** Every acknowledged row goes, all or none, until the truncate is acknowledged. */
  const truncate = async (work: () => Promise<unknown>) => {
    const ids = present();
    for (const id of ids) outcome.uncertain.set(id, [outcome.acked.get(id) ?? "absent", "deleted"]);
    outcome.replacements?.push({ before: ids, after: [] });
    await work();
    for (const id of ids) {
      outcome.uncertain.delete(id);
      outcome.acked.set(id, "deleted");
    }
  };
  for (let k = 0; k < 5; k++)
    await insert(
      Array.from({ length: MEMTABLE_ROWS }, (_, j) => k * MEMTABLE_ROWS + j),
      (id) => id * 10,
    );
  const v = path.catalog.table(t)?.columns[1]?.id ?? 0;
  await autocommit(path, (s) =>
    s.changeCatalog({
      kind: "createIndex",
      index: { tableId: t, name: "v_idx", columnIds: [v], unique: false, role: "secondary" },
    }),
  );
  await path.quiesce();
  // The truncate's commit, then rows in the empty table, then the root that retires the old one.
  await truncate(() =>
    autocommit(path, (s) => s.changeCatalog({ kind: "truncateTable", tableId: t })),
  );
  await insert([1000, 1001, 1002], (id) => id * 3);
  await path.quiesce();
  // In one transaction: rows, a truncate, rows. Its effect is atomic: only the later rows stay.
  const before = present();
  const later = [2000, 2001, 2002, 2003];
  for (const id of before)
    outcome.uncertain.set(id, [outcome.acked.get(id) ?? "absent", "deleted"]);
  for (const id of later) outcome.uncertain.set(id, ["absent", id * 7]);
  for (const id of [1500, 1501]) outcome.uncertain.set(id, ["absent"]);
  // One unit: the old rows and the later ones never coexist, and are never both gone.
  outcome.replacements?.push({ before, after: later });
  const tx = await path.begin();
  let statement = tx.statement({ rules });
  await statement.table(t).insert(batch(ints([1500, 1501]), ints([1, 1])), null);
  await statement.end();
  statement = tx.statement({ rules });
  await statement.changeCatalog({ kind: "truncateTable", tableId: t });
  await statement.end();
  statement = tx.statement({ rules });
  await statement.table(t).insert(batch(ints(later), ints(later.map((id) => id * 7))), null);
  await statement.end();
  await (
    await tx.commit(null)
  ).durable;
  for (const id of before) outcome.acked.set(id, "deleted");
  for (const id of later) outcome.acked.set(id, id * 7);
  for (const id of [...before, ...later, 1500, 1501]) outcome.uncertain.delete(id);
  // A truncate rolled back changes nothing.
  const undone = await path.begin();
  statement = undone.statement({ rules });
  await statement.changeCatalog({ kind: "truncateTable", tableId: t });
  await statement.end();
  undone.rollback();
  await path.quiesce();
  path = await harness.reopen();
  await insert([3000, 3001], (id) => id + 1);
  // Enough rows after the truncates for the sweep's own check (several published groups).
  for (let k = 0; k < 3; k++)
    await insert(
      Array.from({ length: MEMTABLE_ROWS }, (_, j) => 4000 + k * MEMTABLE_ROWS + j),
      (id) => id,
    );
  await path.quiesce();
  await harness.close();
}

it("TRUNCATE recovers from a power loss at every step", async () => {
  await sweep(
    (disk?: SimDisk) => new Harness("strict", "sim", MEMTABLE_ROWS, disk),
    truncateScenario,
  );
});
