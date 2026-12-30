/**
 * A trigger body's keyed read sizes its source without visiting the memtable's rows (design A,
 * write/memtable.ts sizing summaries). Before, page/read-bounds.ts sized a one-row source with one
 * `readHint` per memtable row, so each lookup cost O(memtable rows) and a trigger statement
 * O(rows²). Law: the sizing work per lookup (hints and summaries read) is independent of the
 * memtable's size; rows are still exactly PostgreSQL's (each mirror row takes the new value). The
 * same holds for rows a reopen recovers from the log.
 */
import { afterEach, expect, it, vi } from "vitest";
import { createReach, MEMORY_SIZING_WORK_REACH } from "../../testing/reach.js";
import { MemoryReads } from "../write/memory-read.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { Governor } from "../memory/governor.js";
import { boundSource } from "../page/read-bounds.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

afterEach(() => vi.restoreAllMocks());

const LOOKUPS = 50;

/** Hints and summaries read while `LOOKUPS` trigger-body lookups run against a memtable of `rows`. */
async function sizingWork(rows: number): Promise<{ hints: number; summaries: number }> {
  const owner = await publicOwner({ capBytes: 64 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
    await db.execute("CREATE TABLE mirror(id INT PRIMARY KEY, v TEXT)");
    await db.execute(`INSERT INTO mirror SELECT g, 'm' FROM generate_series(1, ${String(rows)}) g`);
    await db.execute(`INSERT INTO t SELECT g, 'x' FROM generate_series(1, ${String(LOOKUPS)}) g`);
    await db.execute(
      "CREATE TRIGGER follow AFTER UPDATE ON t FOR EACH ROW BEGIN UPDATE mirror SET v=NEW.v WHERE id=NEW.id; END",
    );
    const hint = vi.spyOn(MemoryReads.prototype, "hint");
    // Counted where it exists (an engine without summaries sizes with hints alone).
    const summary =
      "summary" in MemoryReads.prototype ? vi.spyOn(MemoryReads.prototype, "summary") : null;
    await db.execute("UPDATE t SET v = $1 || id::text", ["new-"]);
    const work = { hints: hint.mock.calls.length, summaries: summary?.mock.calls.length ?? 0 };
    hint.mockRestore();
    summary?.mockRestore();
    expect(
      (await db.query("SELECT count(*) AS n FROM mirror WHERE v = 'new-' || id::text")).rows(),
    ).toEqual([{ n: LOOKUPS }]);
    expect((await db.query("SELECT count(*) AS n FROM mirror WHERE v = 'm'")).rows()).toEqual([
      { n: rows - LOOKUPS },
    ]);
    return work;
  } finally {
    await db.close();
    await owner.close();
  }
}

it("sizes trigger-body lookups with work independent of the memtable's size", async () => {
  const reach = createReach("memory sizing work", MEMORY_SIZING_WORK_REACH);
  reach.beginHistory();
  const work = new Map<number, { hints: number; summaries: number }>();
  for (const [rows, state] of [
    [100, "100-row memtable"],
    [1_000, "1,000-row memtable"],
    [20_000, "20,000-row memtable"],
  ] as const) {
    work.set(rows, await sizingWork(rows));
    reach.reach(state);
  }
  const small = work.get(100),
    large = work.get(20_000);
  if (small === undefined || large === undefined) throw new Error("missing measurement");
  if (large.summaries > 0) reach.reach("summaries read");
  for (const [rows, counts] of work) {
    // Per lookup: a handful of reads (the root's own scan of t adds a fixed few), never a
    // number that tracks the memtable's rows.
    const perLookup = (counts.hints + counts.summaries) / LOOKUPS;
    expect(perLookup, `sizing reads per lookup at ${String(rows)} memtable rows`).toBeLessThan(8);
    expect(counts, `sizing reads at ${String(rows)} rows equal those at 100`).toEqual(small);
  }

  // The first statement after a reopen reads rows recovered from the log, whose groups keep no
  // summaries: measured once per column and chunk, never one hint per row (a top-N over 200,000
  // recovered rows spent 10 seconds on 1,048,588 hints, each opening its page).
  const recovered = await recoveredWork(50_000);
  if (recovered.replayed) reach.reach("recovered rows");
  expect(recovered.hints, "hints of a top-N over 50,000 recovered rows").toBeLessThan(500);
  reach.assertReached();
}, 600_000);

// The recipe before a statement is refused emits one row a step (`prefixRows` 1): sized from the
// same summaries, at a cost independent of the rows, and never below the hints of its rows.
it("sizes a one-row prefix over memory rows without a hint per row", async () => {
  const work = new Map<number, { hints: number; bytes: number }>();
  for (const rows of [100, 5_000]) {
    const core = await new StorageCore().open();
    try {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
      await core.execute(
        `INSERT INTO t SELECT g, repeat('w', g % 100) FROM generate_series(1, ${String(rows)}) g`,
      );
      const path = core.harness.path;
      const table = path.catalog.tableByName("t");
      if (table === undefined) throw new Error("missing table");
      const view = path.pin();
      const hint = vi.spyOn(MemoryReads.prototype, "hint");
      try {
        const source = {
          id: 0,
          tableId: table.id,
          columns: table.columns.map((column) => column.id),
          types: [{ kind: "int32" as const, bits: 32 as const }, { kind: "text" as const }],
          windowBytes: 0,
          stagingBytes: 4096,
          rows: null,
        };
        const signal = new AbortController().signal;
        const bound = await boundSource(view, source, new Governor(1 << 30), signal, 4096, 1);
        work.set(rows, { hints: hint.mock.calls.length, bytes: bound.bytes });
      } finally {
        hint.mockRestore();
        view.release();
      }
    } finally {
      await core.close();
    }
  }
  expect(work.get(5_000)?.hints, "hints over 5,000 rows").toBe(work.get(100)?.hints);
  expect(work.get(5_000)?.bytes ?? 0, "the same widest row").toBeGreaterThanOrEqual(
    work.get(100)?.bytes ?? Infinity,
  );
}, 60_000);

async function recoveredWork(rows: number): Promise<{ hints: number; replayed: boolean }> {
  const backend = new MemoryBackend();
  const open = () => MinnowDatabase.open({ backend, memoryLimitBytes: 64 << 20 });
  let db = await open();
  try {
    await db.execute("CREATE TABLE t(id INT PRIMARY KEY, pad TEXT NOT NULL, v INT NOT NULL)");
    await db.execute(
      `INSERT INTO t SELECT g, md5(g::text), g % 7 FROM generate_series(1, ${String(rows)}) g`,
    );
    const expected = (await db.query("SELECT * FROM t ORDER BY pad LIMIT 20")).rows();
    await db.close();
    db = await open();
    const hint = vi.spyOn(MemoryReads.prototype, "hint");
    const summary = vi.spyOn(MemoryReads.prototype, "summary");
    expect((await db.query("SELECT * FROM t ORDER BY pad LIMIT 20")).rows()).toEqual(expected);
    const work = { hints: hint.mock.calls.length, replayed: summary.mock.calls.length > 0 };
    hint.mockRestore();
    summary.mockRestore();
    return work;
  } finally {
    await db.close();
  }
}
