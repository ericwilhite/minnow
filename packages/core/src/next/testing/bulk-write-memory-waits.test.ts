/**
 * One bulk UPDATE or upsert at a small memory limit ends: it finishes, or is refused with 53200.
 *
 * Law: memory/governor.ts `NativeGrantGroupOptions.holdings` (a request that could never be served
 * beside what its own statement and writer keep is refused, not left waiting),
 * apps/site/content/docs/engine/transactions.mdx ("queues briefly until memory frees (or returns
 * `53200`"), and the comment on `WritePathImpl.#admitBeside` (the no-progress backstop).
 * The sizes are a small part of a grid of 31 (rows, limit) pairs for each statement, 24 to 64 MiB,
 * on three kinds of storage. "done" is asked wherever the size fits: earlier versions left some of
 * these waiting for ever, and refused others that fit, because
 * - credit funded for a retry was missing from what the writer keeps (`retainedWhileOpen`);
 * - a memtable's rows were staged only once memory had run out, with no room left for the index
 *   entries staging leaves (`WritePathImpl.#stageBeforeRoomEnds`), several memtables at once
 *   whatever they needed, and beside credit kept idle for the rows of the step that waited.
 */
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { afterEach, beforeEach, expect, it } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { Governor } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { openIndexedDb } from "../storage/idb-like.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { SimLocks } from "../storage/sim-disk.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

const MiB = 1024 * 1024;
const FILL = 20_000;
const row = (value: number) =>
  `i, ((i % 100000) * 7919) % 100003, i % 97, 'text ' || (i % 5000), ${String(value)}`;

let stall: number | null = null;
beforeEach(() => {
  stall = Governor.stallAfterMs;
  Governor.stallAfterMs = 3_000; // A wait nothing can end is an error, not a timeout.
});
afterEach(() => {
  Governor.stallAfterMs = stall;
});

const STORES = {
  memory: () => new MemoryBackend(),
  OPFS: () =>
    createOpfsBackend({ name: "bulk", directory: new MemoryOpfs().root, locks: new SimLocks() }),
  IndexedDB: () => {
    const factory = new IDBFactory();
    return createIndexedDbBackend({
      name: "bulk",
      locks: new SimLocks(),
      database: () => openIndexedDb(factory, "bulk"),
    });
  },
};
const STATEMENTS = {
  /** Every row, in an indexed column. */
  UPDATE: () => "UPDATE t SET a = a + 1",
  /** Half of its rows exist: they are updated, the others inserted. */
  upsert: (rows: number) =>
    `INSERT INTO t SELECT ${row(1)} FROM generate_series(${String(rows / 2)}, ${String(rows + rows / 2 - 1)}) s(i) ON CONFLICT (id) DO UPDATE SET v = t.v + excluded.v`,
};

/** What becomes of `statement` over `rows` rows at `cap` MiB, and that what is stored fits it. */
async function outcome(
  store: keyof typeof STORES,
  statement: keyof typeof STATEMENTS,
  cap: number,
  rows: number,
): Promise<"done" | "refused"> {
  const db = await MinnowDatabase.open({ backend: STORES[store](), memoryLimitBytes: cap * MiB });
  try {
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c TEXT, v INT)");
    await db.execute("CREATE INDEX t_a ON t(a)");
    for (let from = 0; from < rows; from += FILL)
      await db.execute(
        `INSERT INTO t SELECT ${row(0)} FROM generate_series(${String(from)}, ${String(Math.min(rows, from + FILL) - 1)}) s(i)`,
      );
    const sum = async () =>
      (await db.query("SELECT count(*)::int, sum(a)::float8, sum(v)::int FROM t")).tuples()[0] as [
        number,
        number,
        number,
      ];
    const [, before] = await sum();
    const ended = await db.execute(STATEMENTS[statement](rows)).then(
      () => "done" as const,
      (error: unknown) => {
        expect(error).toMatchObject({ name: "MemoryAdmissionError", sqlState: "53200" });
        return "refused" as const;
      },
    );
    const [count, after, values] = await sum();
    if (ended === "refused") expect([count, after, values]).toEqual([rows, before, 0]);
    else if (statement === "UPDATE") expect([count, after]).toEqual([rows, before + rows]);
    else expect([count, values]).toEqual([1.5 * rows, rows]);
    return ended;
  } finally {
    await db.close();
  }
}

// Sizes earlier versions finished or were expected to: a refusal of one is a regression.
for (const [store, statement, cap, rows] of [
  ["memory", "UPDATE", 32, 60_000],
  ["memory", "UPDATE", 32, 90_000],
  ["memory", "UPDATE", 40, 150_000],
  ["memory", "UPDATE", 64, 250_000],
  ["OPFS", "UPDATE", 28, 60_000],
  ["OPFS", "UPDATE", 40, 120_000],
  ["IndexedDB", "UPDATE", 28, 90_000],
  ["memory", "upsert", 24, 60_000],
  ["memory", "upsert", 24, 90_000],
  ["memory", "upsert", 32, 120_000],
  ["OPFS", "upsert", 24, 60_000],
  ["IndexedDB", "upsert", 28, 60_000],
] as const)
  it(`${statement} of ${rows.toLocaleString("en")} rows fits in ${String(cap)} MiB (${store})`, async () => {
    expect(await outcome(store, statement, cap, rows)).toBe("done");
  }, 120_000);

for (const [cap, rows] of [
  [24, 90_000],
  [32, 150_000],
] as const)
  it(`UPDATE of ${rows.toLocaleString("en")} rows ends at ${String(cap)} MiB`, async () => {
    // Too large: the entries that mark its old rows stay in memory until COMMIT.
    expect(["done", "refused"]).toContain(await outcome("memory", "UPDATE", cap, rows));
  }, 120_000);
