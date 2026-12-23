/**
 * What bulk writes may do, in counts and not in time: the rows they read, the columns of them, the
 * steps they cut themselves into, and the keys they sort. Law: next/README.md, "Bulk writes".
 * Row and count correctness is bulk-write-pglite.test.ts's.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type * as Batches from "../exec/index-batch-fetch.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { KeyDelta } from "../write/key-hash.js";
import type * as Rows from "../write/rows.js";

const work = vi.hoisted(() => ({
  /** Old rows read, the reads they took, and the most columns one read decoded. */
  rows: 0,
  reads: 0,
  columns: 0,
  /** Rows an index range's batches read. */
  fetched: 0,
  /** The part of each batch the memory lasts for. */
  lasts: 1,
  /** Reads of more rows are refused as the memory cap would refuse them. */
  most: Infinity,
}));
vi.mock("../write/rows.js", async (original) => {
  const real = await original<typeof Rows>();
  const seen = (rows: number, columns: number): void => {
    if (rows > work.most) throw new MemoryAdmissionError("write path row read", 1, 0, "");
    work.rows += rows;
    work.reads++;
    work.columns = Math.max(work.columns, columns);
  };
  return {
    ...real,
    readRows: (...args: Parameters<typeof real.readRows>) => {
      seen(args[1].length, args[0].columns.length);
      return real.readRows(...args);
    },
    readRowColumns: (...args: Parameters<typeof real.readRowColumns>) => {
      seen(args[1].length, args[2]?.size ?? args[0].columns.length);
      return real.readRowColumns(...args);
    },
  };
});
vi.mock("../exec/index-batch-fetch.js", async (original) => {
  const real = await original<typeof Batches>();
  return {
    ...real,
    fetchLocatorBatch: async (batch: Batches.LocatorBatch) => {
      const locators = batch.locators.subarray(0, Math.floor(batch.locators.length * work.lasts));
      const rows = await real.fetchLocatorBatch({ ...batch, locators });
      work.fetched += rows;
      return rows;
    },
  };
});

let db: MinnowDatabase;
/** Entries the index deltas took, and the calls that brought them. */
let entries = { batches: 0, batched: 0, single: 0 };
beforeEach(async () => {
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute(
    "CREATE TABLE t (id INT PRIMARY KEY, k INT, status TEXT, amount NUMERIC(12,2), note TEXT)",
  );
  await db.execute("CREATE INDEX t_k ON t (k)");
  await db.execute(
    "INSERT INTO t SELECT g, (g * 7919) % 1000, 'new', g / 100.0, md5(g::text) FROM generate_series(1, 20000) s(g)",
  );
  // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
  const { add, addBatch } = KeyDelta.prototype;
  vi.spyOn(KeyDelta.prototype, "add").mockImplementation(function (
    this: KeyDelta,
    ...args: Parameters<typeof add>
  ) {
    entries.single++;
    return add.apply(this, args);
  });
  vi.spyOn(KeyDelta.prototype, "addBatch").mockImplementation(function (
    this: KeyDelta,
    ...args: Parameters<typeof addBatch>
  ) {
    entries.batches++;
    entries.batched += args[2];
    addBatch.apply(this, args);
  });
});
afterEach(async () => {
  vi.restoreAllMocks();
  await db.close();
});

/** Runs `sql` and returns its row count; the counters then hold its work alone. */
async function count(sql: string): Promise<number> {
  Object.assign(work, { rows: 0, reads: 0, columns: 0, fetched: 0 });
  entries = { batches: 0, batched: 0, single: 0 };
  return (await db.execute(sql)).affectedRows ?? -1;
}

it("a DELETE of every row reads no row and logs no key", async () => {
  expect(await count("DELETE FROM t")).toBe(20_000);
  expect(work).toMatchObject({ rows: 0, reads: 0, columns: 0, fetched: 0 });
  expect(entries).toEqual({ batches: 0, batched: 0, single: 0 });
  expect((await db.query("SELECT count(*)::int FROM t")).tuples()).toEqual([[0]]);
});

it("a DELETE of half the rows reads their keys once, a step of 2,048 at a time", async () => {
  expect(await count("DELETE FROM t WHERE id % 2 = 0")).toBe(10_000);
  expect(work).toMatchObject({ rows: 10_000, columns: 2 });
  expect(work.reads).toBeLessThanOrEqual(Math.ceil(10_000 / 2048));
  // A tombstone in each of the two indexes, in one batch an index and step.
  expect(entries).toEqual({ batches: 2 * work.reads, batched: 20_000, single: 0 });
});

it("an UPDATE of scattered rows reads them together and orders their keys in a few batches", async () => {
  const rows = await count("UPDATE t SET status = 'paid' WHERE k BETWEEN 100 AND 200");
  expect(rows).toBe(2020);
  // Each row is fetched with its batch, not alone.
  expect(work.fetched).toBe(rows);
  // The old rows are read once, after a small step that shows how wide they are.
  expect(work.rows).toBe(rows);
  expect(work.reads).toBe(2);
  // Old and new version, two indexes, two steps.
  expect(entries).toEqual({ batches: 8, batched: 4 * rows, single: 0 });
});

it("rows a batch had no memory left for are read one at a time, every row once", async () => {
  const before = await db.query(
    "SELECT count(*)::int, sum(id)::int FROM t WHERE k BETWEEN 100 AND 200",
  );
  work.lasts = 0.5;
  try {
    expect(await count("UPDATE t SET status = 'paid' WHERE k BETWEEN 100 AND 200")).toBe(2020);
    expect(work.fetched).toBeGreaterThan(900);
    expect(work.fetched).toBeLessThanOrEqual(1010);
  } finally {
    work.lasts = 1;
  }
  const after = await db.query("SELECT count(*)::int, sum(id)::int FROM t WHERE status = 'paid'");
  expect(after.tuples()).toEqual(before.tuples());
});

it("a step whose old rows do not fit is done in halves, every row once", async () => {
  work.most = 300;
  try {
    expect(await count("UPDATE t SET amount = amount + 1")).toBe(20_000);
    expect(work.rows).toBe(20_000);
    expect(await count("DELETE FROM t WHERE id % 2 = 0")).toBe(10_000);
    expect(work.rows).toBe(10_000);
  } finally {
    work.most = Infinity;
  }
  expect(
    (await db.query("SELECT count(*)::int, sum(id)::int, sum(amount)::text FROM t")).tuples(),
  ).toEqual([[10_000, 100_000_000, "1010000.00"]]);
});

it("a MERGE writes each clause's rows of a batch together", async () => {
  expect(
    await count(
      "MERGE INTO t USING (SELECT g AS id, g * 2 AS v FROM generate_series(19501, 20500) s(g)) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET k = s.v WHEN NOT MATCHED THEN INSERT (id, k, status) VALUES (s.id, s.v, 'new')",
    ),
  ).toBe(1000);
  expect(work.rows).toBe(500);
  expect(entries.single).toBe(0);
  // 1,000 source rows in batches of 256: two clauses, two versions, two indexes each at most.
  expect(entries.batches).toBeLessThanOrEqual(4 * 6);
  expect(entries.batched).toBe(500 * 4 + 500 * 2);
});

it("an index build sorts the keys it holds once", async () => {
  const before = KeyDelta.sortedSlots;
  await count("CREATE INDEX t_note ON t (note)");
  expect(KeyDelta.sortedSlots - before).toBeLessThanOrEqual(20_000);
  expect((await db.query("SELECT id FROM t WHERE note = md5('77') ORDER BY id")).tuples()).toEqual([
    [77],
  ]);
});
