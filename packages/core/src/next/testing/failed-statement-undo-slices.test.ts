/**
 * ROLLBACK and ROLLBACK TO of a large write are undone in slices.
 *
 * Law: apps/site/content/docs/changelog.mdx (large writes and rollbacks share the thread).
 *
 * A statement that fails or is cancelled is undone in one go instead: the executor's failure path
 * (exec/run.ts `QueryExecution.#fail`) calls the synchronous `Statement.rollback()`. An UPDATE of
 * 200,000 rows that fails at its last row blocks the thread for about 90 to 200 ms. That is accepted
 * for 1.0, and the changelog says so.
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
