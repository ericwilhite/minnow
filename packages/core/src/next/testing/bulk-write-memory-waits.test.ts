/**
 * One bulk UPDATE or upsert at a small memory limit ends: it finishes, or is refused with 53200.
 *
 * Law: memory/governor.ts `NativeGrantGroupOptions.holdings` (a request that could never be served
 * beside what its own statement and writer keep is refused, not left waiting),
 * apps/site/content/docs/engine/transactions.mdx ("queues briefly until memory frees (or returns
 * `53200`"), and the comment on `WritePathImpl.#admitBeside` (the no-progress backstop).
 *
 * Open defects, each with default tuning, one connection and nothing else running:
 * - The wait: `WriteCredits.#growTo` has no such backstop, and three figures leave out bytes that
 *   stay: the metadata credit funded for a retry (`MetadataBudget.fundedBytes`, which
 *   `retainedWhileOpen` does not count), the upsert's `repeat-tracker` grants
 *   (exec/modify-target-set.ts), and the run readers only the statement's own snapshot still uses.
 *   The release branch (527b6283a) has the same waits at other sizes.
 * - The room: a frozen memtable's residual index entries are asked for in one piece (4.5 MB for
 *   32,768 updated rows), and several memtables are staged together unless less than 2 MiB is free,
 *   whatever they need: sizes the release branch finishes are refused or wait.
 */
import { afterEach, beforeEach, expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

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

/** Runs `sql` over `rows` rows at `cap` MiB: "done", "refused" (53200), or the error's name. */
async function outcome(cap: number, rows: number, sql: string): Promise<string> {
  const db = await MinnowDatabase.open({
    backend: new MemoryBackend(),
    memoryLimitBytes: cap * MiB,
  });
  try {
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c TEXT, v INT)");
    await db.execute("CREATE INDEX t_a ON t(a)");
    for (let from = 0; from < rows; from += FILL)
      await db.execute(
        `INSERT INTO t SELECT ${row(0)} FROM generate_series(${String(from)}, ${String(Math.min(rows, from + FILL) - 1)}) s(i)`,
      );
    return await db.execute(sql).then(
      () => "done",
      (error: unknown) => {
        const { name, sqlState } = error as { name: string; sqlState?: string };
        return name === "MemoryAdmissionError" && sqlState === "53200" ? "refused" : name;
      },
    );
  } finally {
    await db.close();
  }
}

const update = "UPDATE t SET a = a + 1";
/** Half of its rows exist: they are updated, the others inserted. */
const upsert = (rows: number) =>
  `INSERT INTO t SELECT ${row(1)} FROM generate_series(${String(rows / 2)}, ${String(rows + rows / 2 - 1)}) s(i) ON CONFLICT (id) DO UPDATE SET v = t.v + excluded.v`;

it.fails(
  "an UPDATE of an indexed column over 150,000 rows ends at 40 MiB",
  async () => {
    expect(["done", "refused"]).toContain(await outcome(40, 150_000, update));
  },
  120_000,
);

for (const [cap, rows] of [
  [24, 90_000],
  [32, 120_000],
] as const)
  it.fails(
    `an upsert of ${String(rows)} rows ends at ${String(cap)} MiB`,
    async () => {
      expect(["done", "refused"]).toContain(await outcome(cap, rows, upsert(rows)));
    },
    120_000,
  );

// The release branch finishes this one.
it.fails(
  "an UPDATE of an indexed column over 60,000 rows fits in 32 MiB",
  async () => {
    expect(await outcome(32, 60_000, update)).toBe("done");
  },
  120_000,
);

it("an UPDATE of an indexed column over 250,000 rows fits in 64 MiB", async () => {
  expect(await outcome(64, 250_000, update)).toBe("done");
}, 120_000);
