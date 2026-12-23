/**
 * An index of existing rows whose keys are larger than the whole memory cap (write/index-build.ts).
 *
 * Law: memory bounds what a database holds at once, not how much data it indexes (docs, SQL
 * limits: "Memory"). Before builds wrote sorted pieces this was refused with 53200, and a store
 * whose log ended with such a CREATE INDEX could not open under that cap.
 */
import { expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

it("an index larger than the memory cap is built, read, and built again at open", async () => {
  // 40 MB of keys under a 32 MB cap: refused with 53200 when one delta held them all.
  const backend = new MemoryBackend();
  const open = (mb = 32) => MinnowDatabase.open({ backend, memoryLimitBytes: mb * 1024 * 1024 });
  let db = await open();
  await db.execute("CREATE TABLE t (id INT PRIMARY KEY, k TEXT)");
  for (let from = 1; from < 40_000; from += 5_000)
    await db.execute(
      `INSERT INTO t SELECT g, md5(g::text) || repeat('x', 992) FROM generate_series(${String(from)}, ${String(from + 4_999)}) s(g)`,
    );
  await db.execute("CREATE UNIQUE INDEX t_k ON t (k)");
  const check = async () => {
    for (const id of [1, 20_000, 40_000]) {
      const key = `md5('${String(id)}') || repeat('x', 992)`;
      expect((await db.query(`SELECT id FROM t WHERE k = ${key}`)).tuples()).toEqual([[id]]);
    }
    const ordered = (await db.query("SELECT k FROM t ORDER BY k LIMIT 100")).tuples();
    expect(ordered).toEqual([...ordered].sort());
  };
  await check();
  await db.close();
  db = await open();
  await check();
  await expect(
    db.execute("INSERT INTO t VALUES (0, md5('77') || repeat('x', 992))"),
  ).rejects.toMatchObject({ sqlState: "23505" });
  await db.close();
  // (The check rereads the rows in key order: slow when few of their pages fit in memory.)
  db = await open(256);
  expect((await db.checkIntegrity()).ok).toBe(true);
  await db.close();
}, 120_000);
