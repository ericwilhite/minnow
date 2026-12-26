/**
 * A large UPDATE with a row trigger as a later statement of a transaction, at a small cap: alone,
 * beside clients that read over and over, and undone. It counts the work done, not seconds.
 *
 * Laws:
 * - next/README.md, "Row triggers in batches": committed rows that no flush has written yet are
 *   written before the statement of a transaction starts, so an earlier write of the transaction is
 *   no reason to refuse what fits alone. A large statement that would not fit alone is refused, and
 *   not run row by row.
 * - docs/engine/transactions.mdx: a transaction commits or is undone as a whole. The flush changes
 *   nothing that it, a reader or a rollback sees.
 *
 * Limits: one owner on the memory store.
 */
import { afterEach, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient as DatabaseClient } from "../owner/database-client.js";
import { triggerBatchWork } from "../owner/trigger-batches.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });

const MIB = 1024 * 1024;
const UPDATE_SQL = "UPDATE t SET v = v + 1";

afterEach(() => {
  vi.restoreAllMocks();
});

async function setup(rows: number, readers = 0) {
  const owner = await publicOwner({ capBytes: 28 * MIB });
  const db = new DatabaseClient(owner.client, { ready: Promise.resolve() });
  for (const sql of [
    "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, g INT, u INT, pad TEXT)",
    "CREATE UNIQUE INDEX t_u ON t (u)",
    "CREATE INDEX t_g ON t (g, v)",
    "CREATE TABLE kid (id INT PRIMARY KEY, n INT)",
    "CREATE TABLE aud (n INT)",
    `INSERT INTO t SELECT i, 0, i % 97, i * 2, 'pad' || i::text FROM generate_series(1, ${String(rows)}) s(i)`,
    "CREATE TRIGGER tr AFTER UPDATE ON t FOR EACH ROW BEGIN INSERT INTO kid VALUES (NEW.id, NEW.v); END",
  ])
    await db.execute(sql);
  await owner.core.harness.path.quiesce();
  Object.assign(triggerBatchWork, { statements: 0, batches: 0, fallbacks: 0 });
  const others = await Promise.all(
    Array.from({ length: readers }, async () => {
      const { port1, port2 } = new MessageChannel();
      owner.server.accept(port2);
      const protocol = new ProtocolClient();
      await protocol.connect(port1);
      return new DatabaseClient(protocol, { ready: Promise.resolve() });
    }),
  );
  return {
    owner,
    db,
    /** Runs `work` while the other clients read over and over what it changes; how often they did. */
    async besideReaders(work: () => Promise<unknown>): Promise<number> {
      const state = { running: true };
      let reads = 0;
      const reading = others.map(async (other) => {
        while (state.running) {
          const [read] = (await other.query("SELECT count(*)::int, sum(v)::int FROM t")).tuples();
          // All of the transaction or nothing.
          expect([0, rows]).toContain(read?.[1]);
          expect(read?.[0]).toBe(rows);
          reads++;
          await new Promise((resolve) => setTimeout(resolve, 0));
        }
      });
      await work().finally(() => {
        state.running = false;
      });
      await Promise.all(reading);
      return reads;
    },
    async expectState(updates: number, kids: number, audits: number): Promise<void> {
      const read = async (sql: string) => (await db.query(sql)).tuples()[0];
      expect(await read("SELECT count(*)::int, sum(v)::int, sum(u)::float8 FROM t")).toEqual([
        rows,
        updates * rows,
        rows * (rows + 1),
      ]);
      expect(await read("SELECT count(*)::int FROM kid")).toEqual([kids]);
      expect(await read("SELECT count(*)::int FROM aud")).toEqual([audits]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true });
    },
    async close(): Promise<void> {
      await db.close();
      await owner.close();
      expect(owner.core.harness.governor.usedBytes).toBe(0);
    },
  };
}

it.each([0, 1, 2])(
  "commits an UPDATE that follows another write of its transaction, beside %i readers",
  async (readers) => {
    const env = await setup(35_000, readers);
    const reads = await env.besideReaders(() =>
      env.db.transaction(async (tx) => {
        await tx.execute("INSERT INTO aud VALUES (1)");
        await tx.execute(UPDATE_SQL);
      }),
    );
    if (readers > 0) expect(reads).toBeGreaterThan(0);
    // Tried once, in batches.
    expect(triggerBatchWork).toMatchObject({ statements: 1, fallbacks: 0 });
    await env.expectState(1, 35_000, 1);
    await env.close();
  },
);

it("keeps the rows a flush wrote inside a transaction when the transaction is undone", async () => {
  const env = await setup(29_000);
  await expect(
    env.db.transaction(async (tx) => {
      await tx.execute("INSERT INTO aud VALUES (1)");
      await tx.execute(UPDATE_SQL);
      expect((await tx.query("SELECT sum(v)::int FROM t")).tuples()).toEqual([[29_000]]);
      throw new Error("undone");
    }),
  ).rejects.toThrow("undone");
  await env.expectState(0, 0, 0);
  await env.db.execute(UPDATE_SQL);
  expect(triggerBatchWork.fallbacks).toBe(0);
  await env.expectState(1, 29_000, 0);
  await env.close();
});

it.each([
  [1_000, "leaves"],
  [29_000, "flushes"],
] as const)("%i committed rows: the statement %s them first", async (rows, does) => {
  const env = await setup(rows);
  const { path } = env.owner.core.harness;
  const flush = path.flushCommittedRows.bind(path);
  const held: number[] = [];
  vi.spyOn(path, "flushCommittedRows").mockImplementation(async (signal) => {
    held.push(path.stats().memtableBytes);
    await flush(signal);
    held.push(path.stats().memtableBytes);
  });
  await env.db.transaction(async (tx) => {
    await tx.execute("INSERT INTO aud VALUES (1)");
    await tx.execute(UPDATE_SQL);
  });
  const [before = 0, after = 0] = held;
  expect(held).toHaveLength(2);
  if (does === "leaves") expect(after).toBe(before);
  else {
    expect(before).toBeGreaterThan((28 * MIB) / 8);
    // The transaction's own row stays.
    expect(after).toBeGreaterThan(0);
    expect(after).toBeLessThan(MIB);
  }
  await env.expectState(1, rows, 1);
  await env.close();
});
