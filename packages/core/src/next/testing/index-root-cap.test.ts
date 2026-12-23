/**
 * An index build larger than its share of a 32 MB cap, logged with another table's TRUNCATE and
 * index, then replayed by an open: the product's own bounds, nothing mocked.
 *
 * Law: as index-root-generated.test.ts. A commit is there whole after a reopen or a power loss,
 * and the database keeps taking writes and `compact()` whatever its last change was.
 */
import { expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { MinnowDatabase } from "../owner/database.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import { powerLossImage } from "../write/test-support.js";

vi.setConfig({ testTimeout: heavyTestTimeout(180_000) });

const ROWS = 120_000;
const open = (disk: SimDisk, mb: number) =>
  MinnowDatabase.open({ backend: new SimBackend(disk), memoryLimitBytes: mb * 1024 * 1024 });

// Under 256 MB the build stays in memory, and the open under 32 MB writes it in pieces.
for (const [made, reopened, end] of [
  [32, 32, "power loss"],
  [256, 32, "close"],
] as const)
  it(`replays both indexes: made under ${String(made)} MB, ${end}, opened under ${String(reopened)} MB`, async () => {
    let disk = new SimDisk();
    let db = await open(disk, made);
    try {
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY, b TEXT)");
      await db.execute("CREATE TABLE s (id INT PRIMARY KEY, a INT)");
      for (let from = 1; from <= ROWS; from += 10_000)
        await db.execute(
          `INSERT INTO t SELECT g, 'key-number-' || g || repeat('x', 40) FROM generate_series(${String(from)}, ${String(from + 9_999)}) x(g)`,
        );
      await db.execute("INSERT INTO s SELECT g, g % 7 FROM generate_series(1, 300) x(g)");
      await db.compact();
      await db.transaction(async (tx) => {
        await tx.execute("TRUNCATE s");
        await tx.execute("CREATE INDEX s_a ON s (a)");
        await tx.execute("CREATE INDEX t_b ON t (b)");
      });
      if (end === "power loss") disk = powerLossImage(disk);
      else await db.close();
      const before = db;
      db = await open(disk, reopened);
      await before.close();
      for (let round = 1; round <= 2; round++) {
        await db.execute(`INSERT INTO s VALUES (${String(round)}, 1)`);
        await db.compact();
        const wanted = Array.from({ length: round }, (_, k) => [k + 1]);
        expect((await db.query("SELECT id FROM s WHERE a = 1 ORDER BY id")).tuples()).toEqual(
          wanted,
        );
        const key = `'key-number-777' || repeat('x', 40)`;
        expect((await db.query(`SELECT id FROM t WHERE b = ${key}`)).tuples()).toEqual([[777]]);
        expect((await db.query("SELECT count(*)::int FROM t")).tuples()).toEqual([[ROWS]]);
        await db.close();
        db = await open(disk, reopened);
      }
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
    } finally {
      await db.close().catch(() => undefined);
    }
  });
