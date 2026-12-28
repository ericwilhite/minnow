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

it("reads three tables behind the merge of a large update", async () => {
  const rows = 70_000;
  const store = await publicOwner({ capBytes: 26 << 20 });
  const db = new MinnowDatabaseClient(store.client, { ready: Promise.resolve() });
  const { path, governor } = store.core.harness;
  // The merge asks for its memory once the read holds some. The read asks again after that.
  let large = false,
    updated = false,
    granted = 0,
    refusedBehind = 0;
  let readHolds!: () => void, mergeAsked!: () => void;
  const reading = new Promise<void>((resolve) => (readHolds = resolve)),
    merging = new Promise<void>((resolve) => (mergeAsked = resolve));
  const admitGroup = governor.admitGroup.bind(governor);
  vi.spyOn(governor, "admitGroup").mockImplementation(async (options) => {
    const merge = large && options.label.endsWith("write merge credit"),
      read = updated && options.label.startsWith("query#");
    if (merge) await reading;
    if (read && granted === 2) await merging;
    try {
      const asked = admitGroup(options);
      if (merge) mergeAsked();
      const grants = await asked;
      if (read && ++granted === 2) readHolds();
      return grants;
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
    large = true;
    await db.execute("UPDATE t SET v = v + 1");
    updated = true;
    const read = await db.query(
      "SELECT (SELECT sum(v) FROM t)::int t, (SELECT count(*) FROM kid)::int kid, (SELECT count(*) FROM aud)::int aud, (SELECT count(DISTINCT v) FROM t)::int d",
    );
    expect(read.rows()).toEqual([{ t: rows, kid: rows, aud: 0, d: 1 }]);
    expect(refusedBehind).toBeGreaterThan(0);
  } finally {
    await db.close();
    await store.close();
  }
  expect(governor.usedBytes).toBe(0);
});
