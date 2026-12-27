/**
 * An index of existing rows whose keys are larger than the whole memory cap (write/index-build.ts).
 *
 * Law: memory bounds what a database holds at once, not how much data it indexes (docs, SQL
 * limits: "Memory"). Before builds wrote sorted pieces this was refused with 53200, and a store
 * whose log ended with such a CREATE INDEX could not open under that cap.
 */
import { expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { MinnowDatabase } from "../owner/database.js";
import type { StorageBackend } from "../storage/contract.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

/** Counts the bytes read of the store's data from the next open on; `stored` is its size. */
function watchReads(backend: MemoryBackend): { bytes: number; stored: () => Promise<number> } {
  const reads = { bytes: 0, stored: () => Promise.resolve(0) };
  const open = backend.open.bind(backend);
  backend.open = async (lease) => {
    const session = await open(lease);
    reads.stored = () => session.dataLength();
    const readData = session.readData.bind(session),
      readDataInto = session.readDataInto.bind(session);
    session.readData = (ranges) => {
      for (const { length } of ranges) reads.bytes += length;
      return readData(ranges);
    };
    session.readDataInto = (offset, target, options) => {
      reads.bytes += target.length;
      return readDataInto(offset, target, options);
    };
    return session;
  };
  return reads;
}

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
  // The check reads what is stored a fixed number of times, however few of its pages fit in
  // memory: the table's pages twice (their checksums, their keys), the index once, and what its
  // sort writes once or twice. (It read them again for every 256 entries: over 1 GB at 32 MB.)
  const reads = watchReads(backend);
  for (const mb of [32, 64, 256]) {
    db = await open(mb);
    const stored = await reads.stored();
    reads.bytes = 0;
    expect((await db.checkIntegrity()).ok).toBe(true);
    expect(reads.bytes, `${String(mb)} MB`).toBeLessThan(3 * stored);
    await db.close();
  }
});

it.each<[string, () => StorageBackend]>([
  ["memory", () => new MemoryBackend()],
  ["simulated", () => new SimBackend(new SimDisk())],
])(
  "releases each backfill chunk of a large-value durable group before loading the next (%s)",
  async (_name, makeBackend) => {
    // One durable group of 16,000 rows (4 chunks of 4,096 rows): one 1.5 MB out-of-line TEXT value
    // per chunk (v IS NULL so the composite index (k, v) stays valid). Holding all 4 chunks' large
    // values at once fails under the smallest openable 22 MB cap; releasing per chunk fits cleanly.
    const backend = makeBackend();
    const seed = await MinnowDatabase.open({ backend, memoryLimitBytes: 256 * 1024 * 1024 });
    await seed.execute("CREATE TABLE t (id INT PRIMARY KEY, k TEXT, v INT)");
    await seed.execute(`
      INSERT INTO t
      SELECT
        g,
        CASE
          WHEN g IN (1, 4097, 8193, 12289) THEN md5(g::text) || repeat('x', 1500000)
          ELSE 'short_' || g::text
        END,
        CASE WHEN g IN (1, 4097, 8193, 12289) THEN NULL ELSE g END
      FROM generate_series(1, 16000) s(g)
    `);
    await seed.compact();
    await seed.close();

    const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 22 * 1024 * 1024 });
    try {
      await db.execute("CREATE INDEX t_kv ON t (k, v)");
      expect((await db.checkIntegrity()).ok).toBe(true);
      expect(
        (await db.query("SELECT id FROM t WHERE k = 'short_12345' AND v = 12345")).tuples(),
      ).toEqual([[12345]]);
      expect((await db.query("SELECT count(*) FROM t WHERE v IS NULL")).tuples()).toEqual([[4]]);
    } finally {
      await db.close();
    }
  },
  heavyTestTimeout(120_000),
);
