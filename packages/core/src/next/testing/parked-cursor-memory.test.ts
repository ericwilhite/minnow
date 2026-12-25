/**
 * Writes beside cursors that their callers opened and left alone.
 *
 * Law (memory/README.md, "Waiting for the caller"): memory a parked cursor holds stays until its
 * caller reads on, and a write that does not fit beside it is refused. So a cursor holds what it
 * uses and what its next step needs, no more; and it goes on with that alone, whatever happened
 * meanwhile: every row of its snapshot, once.
 *
 * Before, a cursor over recent rows held about 36 MB while it used 3: room to read all its pages
 * should they be flushed meanwhile. One over stored rows held a read-ahead window of 10 MB or more.
 * With four such cursors at 64 or 128 MB, every write was refused.
 *
 * Generated: 2 to 4 cursors over one table with recent rows, stored rows or both, at 64 to 256 MB;
 * INSERT, UPDATE and DELETE beside them, sometimes a compaction; then each cursor is read to its
 * end, or closed.
 *
 * Limits: whole-table reads. A cursor over a sort, a join or a grouping keeps the rows it gathered.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach, PARKED_CURSOR_MEMORY_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MemorySegmentScan } from "../exec/memory-scan.js";
import type { SourceItem } from "../exec/pipeline.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });
const SUITE = "parked cursor memory";
const reach = createReach(SUITE, PARKED_CURSOR_MEMORY_REACH);
const MIB = 1024 * 1024;
/** What one parked cursor over the whole table may hold, on average: its unread frames (twice, as
 * the result's grants report them), one batch, and a window of 1/128 of the cap. One cursor's window is at
 * least 1 MiB. */
const mostHeld = (cap: number, count: number) =>
  8 * MIB + (3 * cap) / 128 + (3 * Math.max(0, MIB - cap / 128)) / count;

/** Every cursor has filled its window and waits for its caller, holding more than `than`. */
async function parked(governor: { readonly callerHeldBytes: number }, than: number) {
  let held = -1;
  await vi.waitFor(
    () => {
      const before = held;
      held = governor.callerHeldBytes;
      expect(held).toBeGreaterThan(than);
      expect(held).toBe(before);
    },
    { interval: 40 },
  );
}

interface Row {
  readonly id: number;
  readonly v: number;
  readonly pad: string;
}

it.each(seedsFor(SUITE, [1, 2, 3, 4, 5, 6, 7, 8]))(
  "leaves writes their room, and reads on to its end (seed %i)",
  async (seed) => {
    reach.beginHistory();
    const random = mulberry32(seed * 7_919);
    const int = (n: number) => Math.floor(random() * n);
    const cap = ([64, 64, 128, 256][int(4)] ?? 64) * MIB;
    const kind = (["recent", "stored", "both"] as const)[int(3)] ?? "both";
    const rows = 30_000 + int(20_000);
    const count = 2 + int(3);
    const label = `${String(count)} cursors, ${kind} rows, ${String(cap / MIB)} MB`;
    const owner = await publicOwner({ capBytes: cap });
    const { governor, path } = owner.core.harness;
    try {
      const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
      const insert = (from: number, to: number) =>
        db.execute(
          "INSERT INTO t SELECT i, 0, repeat('p', i % 300) FROM generate_series($1::int, $2::int) s(i)",
          [from, to],
        );
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, pad TEXT NOT NULL)");
      const recent = kind === "both" ? 5_000 : 0;
      await insert(1, rows - recent);
      if (kind !== "recent") await db.compact();
      if (recent > 0) await insert(rows - recent + 1, rows);
      if (kind !== "stored") reach.reach("recent rows");
      if (kind !== "recent") reach.reach("stored rows");

      const cursors = [];
      for (let k = 0; k < count; k++) {
        const cursor = db.cursor<Row>("SELECT * FROM t", [], { frameRows: 100 });
        const frames = cursor[Symbol.asyncIterator]();
        const first = await frames.next();
        cursors.push({ cursor, frames, first });
      }
      await vi.waitFor(() => {
        expect(governor.callerHeldBytes, label).toBeGreaterThan(0);
      });
      expect(governor.callerHeldBytes / count, label).toBeLessThan(mostHeld(cap, count));

      let last = rows;
      for (let k = 0; k < 8; k++) {
        const statement = int(3);
        if (statement === 0) {
          await insert(last + 1, last + 4_000);
          last += 4_000;
        } else if (statement === 1)
          await db.execute("UPDATE t SET v = v + 1 WHERE id % 5 = $1", [int(5)]);
        else await db.execute("DELETE FROM t WHERE id % 50 = $1", [int(50)]);
      }
      if (random() < 0.5) {
        await db.compact();
        reach.reach("compacted beside a cursor");
      }
      await path.quiesce();

      for (const { cursor, frames, first } of cursors) {
        if (random() < 0.25) {
          await cursor.close();
          reach.reach("closed before its end");
          continue;
        }
        // The rows as they were when it opened: ids 1 to `rows`, none changed.
        let seen = 0,
          sum = 0;
        for (let frame = first; frame.done !== true; frame = await frames.next())
          for (const row of frame.value.rows()) {
            seen++;
            sum += row.id;
            if (row.v !== 0 || row.pad.length !== row.id % 300)
              throw new Error(`${label}: row ${String(row.id)} is not the snapshot's`);
          }
        expect({ seen, sum }, label).toEqual({ seen: rows, sum: (rows * (rows + 1)) / 2 });
        reach.reach("read to its end after the writes");
      }
      expect(path.failure, label).toBeNull();
      expect(await db.checkIntegrity(), label).toMatchObject({ ok: true });
    } finally {
      await owner.close();
    }
  },
);

it("leaves the window at 64 MB to the first cursor that can use it", async () => {
  const owner = await publicOwner({ capBytes: 64 * MIB });
  const { governor } = owner.core.harness;
  try {
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, pad TEXT NOT NULL)");
    await db.execute(
      "INSERT INTO t SELECT i, 0, repeat('p', i % 300) FROM generate_series(1, 40000) s(i)",
    );
    await db.compact();
    /** What one more parked cursor holds. */
    const open = async (sql: string) => {
      const before = governor.callerHeldBytes;
      const cursor = db.cursor<Row>(sql, [], { frameRows: 100 });
      await cursor[Symbol.asyncIterator]().next();
      await parked(governor, before);
      return { cursor, held: governor.callerHeldBytes - before };
    };
    // Only a read of every column reads ahead: this one leaves the window to others.
    const some = await open("SELECT id, pad FROM t");
    const first = await open("SELECT * FROM t");
    const second = await open("SELECT * FROM t");
    expect(first.held - second.held).toBeGreaterThan(MIB);
    // The first gives it back when it ends.
    await first.cursor.close();
    const third = await open("SELECT * FROM t");
    expect(third.held - second.held).toBeGreaterThan(MIB);
    for (const { cursor } of [some, second, third]) await cursor.close();
  } finally {
    await owner.close();
  }
});

it("lets every write through beside six cursors at 64 MB", async () => {
  // Each cursor with a window of 1 MiB leaves the writes 1 of 8 (the review of a4ac15aca).
  const owner = await publicOwner({ capBytes: 64 * MIB });
  const { governor } = owner.core.harness;
  try {
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, pad TEXT NOT NULL)");
    for (const [from, to] of [
      [1, 20_000],
      [20_001, 40_000],
    ] as const)
      await db.execute(
        "INSERT INTO t SELECT i, 0, repeat('p', i % 300) FROM generate_series($1::int, $2::int) s(i)",
        [from, to],
      );
    await db.compact();
    const cursors = [];
    for (let k = 0; k < 6; k++) {
      const cursor = db.cursor<Row>("SELECT * FROM t", [], { frameRows: 100 });
      await cursor[Symbol.asyncIterator]().next();
      cursors.push(cursor);
    }
    await parked(governor, 0);
    for (let k = 0; k < 8; k++) await db.execute("UPDATE t SET v = v + 1");
    for (const cursor of cursors) await cursor.close();
    expect((await db.query("SELECT min(v) AS n FROM t")).rows()).toEqual([{ n: 8 }]);
  } finally {
    await owner.close();
  }
});

/**
 * Law (memory/README.md, "Waiting for the caller"): keeping its recent rows costs a cursor no reads.
 * It reads the batches a query reads that keeps none, whatever its rows' widths.
 *
 * Before, a cursor's batches were sized for 64 bytes a text. Rows a little wider were read in two
 * steps a batch: 9 to 30% slower than the same query.
 */
it.each(seedsFor("parked cursor batches", [1, 2, 3, 4, 5, 6]))(
  "a cursor reads as many batches as a query (seed %i)",
  async (seed) => {
    const random = mulberry32(seed * 104_729);
    const rows = 100 + Math.floor(random() * 6_000);
    const width = 60 + Math.floor(random() * 100);
    const owner = await publicOwner({ capBytes: 256 * MIB });
    const next = Reflect.get(MemorySegmentScan.prototype, "next");
    let batches = 0;
    const spy = vi.spyOn(MemorySegmentScan.prototype, "next").mockImplementation(function (
      this: MemorySegmentScan,
      most?: number,
    ) {
      const count = (item: SourceItem | null) => {
        if (item !== null) batches++;
        return item;
      };
      const item = next.call(this, most);
      return item instanceof Promise ? item.then(count) : count(item);
    });
    try {
      const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)");
      await db.execute(
        "INSERT INTO t SELECT i, repeat('p', $2::int) FROM generate_series(1, $1::int) s(i)",
        [rows, width],
      );
      batches = 0;
      await db.query("SELECT * FROM t");
      const query = batches;
      batches = 0;
      let seen = 0;
      for await (const frame of db.cursor("SELECT * FROM t")) seen += frame.rows().length;
      expect(seen).toBe(rows);
      expect(query).toBeGreaterThan(0);
      expect(batches, `${String(rows)} rows of ${String(width)} bytes`).toBe(query);
    } finally {
      spy.mockRestore();
      await owner.close();
    }
  },
);

afterAll(() => {
  reach.assertReached();
});
