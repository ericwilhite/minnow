/**
 * A write that returns no rows keeps nothing of its own when its commit asks for memory.
 *
 * Law: apps/site/content/docs/engine/memory.mdx (a statement that fits finishes) and
 * memory/governor.ts `WaitingHoldings`: what a statement keeps while it waits is what does not come
 * back. The commit goes right after the statement, whose result credit (3.5 MB, none of it used)
 * closed a few microtasks later. Counted as kept, it had 3 to 4 of 100 plain INSERTs of 20,000 rows
 * refused at 22 MiB on an otherwise idle database, one run and not the next.
 */
import { afterEach, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { WriteCredits } from "../write/credits.js";

afterEach(() => {
  vi.restoreAllMocks();
});

it("holds nothing at its commit, and is not refused beside itself", async () => {
  const kept: number[] = [];
  // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
  const prepare = WriteCredits.prototype.prepareCommit;
  vi.spyOn(WriteCredits.prototype, "prepareCommit").mockImplementation(function (
    this: WriteCredits,
    ...args: Parameters<typeof prepare>
  ) {
    const grants = args[1]?.().grants;
    if (grants !== undefined) kept.push(grants.reduce((sum, grant) => sum + grant.held, 0));
    return prepare.apply(this, args);
  });
  // Which came first, the commit or the end of the credit, changed from run to run.
  for (let round = 0; round < 15; round++) {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 22 << 20,
    });
    try {
      for (const sql of [
        "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, g INT, u INT, pad TEXT)",
        "CREATE UNIQUE INDEX t_u ON t(u)",
        "CREATE INDEX t_g ON t(g, v)",
        "CREATE TABLE lg (id INT)",
        "CREATE TRIGGER td AFTER DELETE ON t FOR EACH ROW BEGIN INSERT INTO lg VALUES (OLD.id); END",
      ])
        await db.execute(sql);
      kept.length = 0;
      const writes = [
        "INSERT INTO t SELECT i, i % 101, i % 997, i * 2, md5(i::text) FROM generate_series(1, 20000) s(i)",
        "UPDATE t SET v = v + 1 WHERE id <= 5000",
        "INSERT INTO t VALUES (1, 1, 1, 1, 'x') ON CONFLICT (id) DO UPDATE SET pad = 'y'",
        "MERGE INTO t USING (VALUES (2), (3)) s(k) ON t.id = s.k WHEN MATCHED THEN DELETE",
        "DELETE FROM t WHERE id BETWEEN 4 AND 5000",
      ];
      for (const sql of writes) await db.execute(sql);
      expect(kept.length).toBeGreaterThanOrEqual(writes.length);
      expect(kept.filter((bytes) => bytes > 0)).toEqual([]);
    } finally {
      await db.close();
    }
  }
}, 60_000);
