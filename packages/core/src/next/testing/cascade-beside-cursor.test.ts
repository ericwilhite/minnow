/**
 * A large key UPDATE with ON UPDATE CASCADE beside a cursor its client does not read.
 *
 * Law: next/README.md, "Row triggers in batches", and docs engine/memory.mdx: no statement runs for
 * minutes because memory is short. What does not fit beside the memory the cursor keeps is refused
 * with 53200, which says so and can be retried; it leaves nothing behind, and the same statement
 * succeeds once the cursor is closed.
 *
 * The bound is in work, not in seconds: rows changed until the refusal, and none one at a time.
 *
 * Limits: one owner on the memory store.
 */
import { afterEach, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { NativeCommandRoot } from "../owner/command-root.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { ROW_BY_ROW_ROWS, triggerBatchWork } from "../owner/trigger-batches.js";
import { StatementImpl } from "../write/transaction.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
afterEach(() => {
  vi.restoreAllMocks();
});

const ROWS = 40_000;

it("is refused in one pass or two, and is done once the cursor is closed", async () => {
  const owner = await publicOwner({ capBytes: 45 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const sql of [
      "CREATE TABLE t (id INT PRIMARY KEY, v INT, g INT, u INT, pad TEXT)",
      "CREATE UNIQUE INDEX t_u ON t (u)",
      "CREATE INDEX t_g ON t (g, v)",
      "CREATE TABLE c (id INT PRIMARY KEY, p INT REFERENCES t (id) ON UPDATE CASCADE)",
      "CREATE INDEX c_p ON c (p)",
    ])
      await db.execute(sql);
    for (let from = 1; from <= ROWS; from += 5_000)
      await db.execute(
        "INSERT INTO t SELECT i, i % 101, i % 997, i * 2, md5(i::text) " +
          `FROM generate_series(${String(from)}, ${String(from + 4_999)}) s(i)`,
      );
    await db.execute("INSERT INTO c SELECT id, id FROM t");
    const cursor = db.cursor("SELECT * FROM t", [], { frameRows: 100 })[Symbol.asyncIterator]();
    await cursor.next();

    const rowByRow = vi.spyOn(NativeCommandRoot, "create");
    const noteChanged = vi.spyOn(StatementImpl.prototype, "noteChanged");
    const changed = () => noteChanged.mock.calls.reduce((sum, [count]) => sum + count, 0);
    Object.assign(triggerBatchWork, { fallbacks: 0 });
    const move = `UPDATE t SET id = id + ${String(ROWS)}`;
    await expect(db.execute(move)).rejects.toMatchObject({
      sqlState: "53200",
      overCap: false,
      message: expect.stringContaining("cursor") as string,
    });
    // An update deletes and inserts, a parent and its child: four changes for each row, twice when
    // the writer had idle memory to give back after the first try.
    expect(changed()).toBeGreaterThan(ROW_BY_ROW_ROWS);
    expect(changed()).toBeLessThanOrEqual(2 * 4 * ROWS);
    expect(rowByRow).not.toHaveBeenCalled();
    expect(triggerBatchWork.fallbacks).toBe(0);
    const state = "SELECT min(p), max(p), count(*)::int, (SELECT min(id) FROM t) FROM c";
    expect((await db.query(state)).tuples()).toEqual([[1, ROWS, ROWS, 1]]);

    await cursor.return?.();
    await db.execute(move);
    expect((await db.query(state)).tuples()).toEqual([[ROWS + 1, 2 * ROWS, ROWS, ROWS + 1]]);
    expect(rowByRow).not.toHaveBeenCalled();
    expect(await db.checkIntegrity()).toMatchObject({ ok: true });
  } finally {
    await db.close();
    await owner.close();
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  }
});
