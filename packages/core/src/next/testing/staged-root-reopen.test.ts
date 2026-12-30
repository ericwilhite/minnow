/**
 * A write too large for the memory limit leaves a database that opens again at that limit.
 *
 * Law: apps/site/content/docs/engine/memory.mdx ("When a statement cannot fit, Minnow refuses it
 * with `MemoryAdmissionError` (SQLSTATE `53200`) before it changes anything, and the database stays
 * usable").
 *
 * A bulk write stages its rows: each staged memtable adds a run for each index to the published
 * root, and they stay there after a rollback, a close or a power loss, until a later publication.
 * An open keeps two such roots and their extent lists, about 38 bytes for each byte of a root. At
 * 22 MiB an empty database leaves 0.8 MiB for them, so a root of 23 KB could not be opened again:
 * the open was refused, and so was every later one at that limit.
 */
import { expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { FastSimDisk } from "../storage/fast-sim-disk.test-support.js";
import { SimBackend, SimLocks } from "../storage/sim-disk.js";

const MiB = 1024 * 1024;
const BEFORE = 1_000;
/**
 * The rows' text. A constant, because a statement with no free memory computes text row by row,
 * each with its own small loan: most of the time would go there and not to the staged roots.
 */
const TEXT = "x".repeat(150);

for (const [cap, rows, indexes] of [
  [22, 300_000, ["a", "c, v"]],
  [22, 300_000, ["a", "c, v", "v", "a, v", "v, a"]],
] as const)
  it(`opens again at ${String(cap)} MiB after a refused INSERT, ${String(indexes.length)} indexes`, async () => {
    const open = (disk: FastSimDisk) =>
      MinnowDatabase.open({
        backend: new SimBackend(disk, "handle", { name: "b", locks: new SimLocks() }),
        memoryLimitBytes: cap * MiB,
        transactionIdleTimeoutMs: 1e8,
      });
    /** Opens, holds the rows committed before, writes, and opens once more. */
    const usable = async (disk: FastSimDisk) => {
      for (const count of [BEFORE, BEFORE + 1]) {
        const db = await open(disk);
        try {
          const rowsNow = (await db.query("SELECT count(*)::int FROM t")).tuples()[0]?.[0];
          expect(rowsNow).toBe(count);
          expect((await db.checkIntegrity()).ok).toBe(true);
          await db.execute("INSERT INTO t VALUES ($1, 1, 1, 'x')", [-count]);
        } finally {
          await db.close();
        }
      }
    };
    const lost: Array<ReturnType<FastSimDisk["snapshotPreCrash"]>> = [];
    const disk = new FastSimDisk({ seed: 0x22 });
    const db = await open(disk);
    try {
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, v INT, c TEXT)");
      for (const [k, columns] of indexes.entries())
        await db.execute(`CREATE INDEX t_${String(k)} ON t(${columns})`);
      const insert = (from: number, to: number) =>
        `INSERT INTO t SELECT i, i % 1000, 1, '${TEXT}'
         FROM generate_series(${String(from)}, ${String(to)}) s(i)`;
      await db.execute(insert(1, BEFORE));
      await expect(
        db.transaction(async (tx) => {
          await tx.execute("UPDATE t SET v = v + 1 WHERE id = 1");
          try {
            await tx.execute(insert(BEFORE + 1, BEFORE + rows));
          } finally {
            lost.push(disk.snapshotPreCrash());
          }
        }),
      ).rejects.toMatchObject({ sqlState: "53200" });
      lost.push(disk.snapshotPreCrash());
    } finally {
      await db.close();
    }
    await usable(disk);
    // The power lost while the statement's rows are staged, and just after it was rolled back.
    for (const [seed, snapshot] of lost.entries())
      await usable(FastSimDisk.crashedFrom(snapshot, seed + 1));
  }, 60_000);
