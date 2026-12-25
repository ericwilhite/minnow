/**
 * A statement that fails is undone in slices, as ROLLBACK and ROLLBACK TO are.
 *
 * Law: apps/site/content/docs/changelog.mdx ("Large inserts, updates, deletes, upserts, rollbacks
 * ... now yield between small slices of work").
 *
 * Open defect (the release branch undoes at once too): the executor's failure path
 * (exec/run.ts `QueryExecution.#fail`) calls the synchronous `Statement.rollback()`, so an UPDATE of
 * 200,000 rows that fails at its last row, or is cancelled, blocks the thread for about 85 to 115 ms.
 *
 * Counts undo work, not time: no test here depends on the clock.
 */
import { afterEach, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { TransactionImpl } from "../write/transaction.js";

const ROWS = 20_000;
/** One slice undoes 256 index entries between two looks at the clock; a chunk of rows is 2,048. */
const MOST_AT_ONCE = 8_192;

afterEach(() => {
  vi.restoreAllMocks();
});

const undone = () => {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its receiver below.
  const real = TransactionImpl.prototype.undoTo;
  const seen = { most: 0 };
  vi.spyOn(TransactionImpl.prototype, "undoTo").mockImplementation(function (
    this: TransactionImpl,
    length: number,
  ) {
    let entries = 0;
    for (const entry of this.undo.slice(length)) if (entry.kind === "delta") entries += entry.count;
    seen.most = Math.max(seen.most, entries);
    real.call(this, length);
  });
  return seen;
};

const open = async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT)");
  await db.execute("CREATE INDEX t_a ON t(a)");
  await db.execute(`INSERT INTO t SELECT i, i FROM generate_series(0, ${String(ROWS - 1)}) s(i)`);
  return db;
};

for (const where of ["on its own", "in a transaction"] as const)
  it.fails(`an UPDATE that fails at its last row is undone in slices (${where})`, async () => {
    const db = await open();
    try {
      const seen = undone();
      const sql = `UPDATE t SET a = 1000 / (${String(ROWS - 1)} - id)`;
      if (where === "on its own") await expect(db.execute(sql)).rejects.toThrow();
      else
        await db.transaction(async (tx) => {
          await tx.execute("SAVEPOINT s");
          await expect(tx.execute(sql)).rejects.toThrow();
          await tx.execute("ROLLBACK TO s");
        });
      const left = (await db.query("SELECT count(*)::int FROM t WHERE a <> id")).tuples();
      if (JSON.stringify(left) !== "[[0]]") throw new Error("The failed UPDATE left rows behind");
      expect(seen.most).toBeLessThanOrEqual(MOST_AT_ONCE);
    } finally {
      await db.close();
    }
  });

it("a ROLLBACK TO of a large UPDATE is undone in slices", async () => {
  const db = await open();
  try {
    const seen = undone();
    await db.transaction(async (tx) => {
      await tx.execute("SAVEPOINT s");
      await tx.execute("UPDATE t SET a = a + 1");
      await tx.execute("ROLLBACK TO s");
    });
    expect((await db.query("SELECT count(*)::int FROM t WHERE a <> id")).tuples()).toEqual([[0]]);
    expect(seen.most).toBeLessThanOrEqual(MOST_AT_ONCE);
  } finally {
    await db.close();
  }
});
