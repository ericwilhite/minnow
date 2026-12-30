import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { StorageCore } from "./storage-core.js";
import { publicOwner } from "./public-owner.test.fixture.js";

/**
 * A scan's read step is admitted for its widest single row. A batch holding several values over
 * 64 KiB must still be readable: the reader may not turn them into one read of their summed size.
 */
const BATCH = 300;
const ROWS = BATCH * 16;
const text = (id: number) =>
  id % 100 === 0
    ? `${String(id)} ${"L".repeat(70_000)}`
    : `row ${String(id)}${"p".repeat((id * 37) % 80)}`;

for (const compacted of [false, true]) {
  it(`reads many out-of-line values from one ${compacted ? "compacted" : "flushed"} group`, async () => {
    const owner = await publicOwner({ core: new StorageCore() });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT)");
    for (let from = 0; from < ROWS; from += BATCH) {
      await db.insert(
        "t",
        Array.from({ length: BATCH }, (_, j) => ({ id: from + j, s: text(from + j) })),
      );
      if (compacted) await owner.core.harness.path.recycleLog();
    }
    if (compacted) await db.compact();
    else await owner.core.harness.path.recycleLog();

    for (const sql of ["SELECT id, s FROM t", "SELECT id, s FROM t ORDER BY id"]) {
      const rows = (await db.query(sql)).rows() as Array<{ id: number; s: string }>;
      expect(rows).toHaveLength(ROWS);
      expect(rows.filter((row) => row.s !== text(row.id))).toEqual([]);
    }
    await owner.close();
  });
}
