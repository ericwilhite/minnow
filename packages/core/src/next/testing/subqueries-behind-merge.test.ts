/**
 * A read with several subqueries right after a large write, while the merge that the write made
 * necessary waits for memory.
 *
 * Law (docs/engine/memory.mdx, "Large values and the cap"): a statement that needs memory other work
 * still uses waits for that work, and runs when the memory is free.
 */
import { expect, it, vi } from "vitest";
import { BehindOwnWorkError } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

/** One update and one read in a new database: how often the read was refused beside the merge. */
async function readBehindMerge(): Promise<number> {
  const rows = 70_000;
  const store = await publicOwner({ capBytes: 24 << 20 });
  const db = new MinnowDatabaseClient(store.client, { ready: Promise.resolve() });
  const { path, governor } = store.core.harness;
  let refusedBehind = 0;
  const admitGroup = governor.admitGroup.bind(governor);
  vi.spyOn(governor, "admitGroup").mockImplementation(async (options) => {
    try {
      return await admitGroup(options);
    } catch (error) {
      if (error instanceof BehindOwnWorkError) refusedBehind++;
      throw error;
    }
  });
  try {
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, g INT, u INT, pad TEXT)");
    await db.execute("CREATE UNIQUE INDEX t_u ON t (u)");
    await db.execute("CREATE INDEX t_g ON t (g, v)");
    await db.execute("CREATE TABLE kid (id INT PRIMARY KEY, n INT)");
    await db.execute("CREATE TABLE aud (n INT)");
    await db.execute(
      `INSERT INTO t SELECT i, 0, i % 97, i * 2, 'pad' || i::text FROM generate_series(1, ${String(rows)}) s(i)`,
    );
    await db.execute(
      "CREATE TRIGGER tr AFTER UPDATE ON t FOR EACH ROW BEGIN INSERT INTO kid VALUES (NEW.id, NEW.v); END",
    );
    await path.quiesce();
    await db.execute("UPDATE t SET v = v + 1");
    const read = await db.query(
      "SELECT (SELECT sum(v) FROM t)::int t, (SELECT count(*) FROM kid)::int kid, (SELECT count(*) FROM aud)::int aud, (SELECT count(DISTINCT v) FROM t)::int d",
    );
    expect(read.rows()).toEqual([{ t: rows, kid: rows, aud: 0, d: 1 }]);
  } finally {
    await db.close();
    await store.close();
  }
  expect(governor.usedBytes).toBe(0);
  return refusedBehind;
}

it("reads three tables behind the merge of a large update", async () => {
  // The merge can be over before the read asks. Then the read shows nothing, and another follows.
  let refusedBehind = 0;
  for (let turn = 0; turn < 5 && refusedBehind === 0; turn++)
    refusedBehind = await readBehindMerge();
  expect(refusedBehind).toBeGreaterThan(0);
});
