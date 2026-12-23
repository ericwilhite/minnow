/**
 * `compact()` beside a reader that keeps memory while it waits for its caller.
 *
 * Law (docs, storage, "Automatic maintenance & compacting storage"): the call runs in
 * the memory the reader leaves or is refused with `MemoryAdmissionError` (53200), and never waits
 * for the reader: nothing says when an application reads its cursor again. Either way it changes no
 * rows, and it runs once the reader is gone.
 *
 * Each phase of a compaction asks for memory of its own, so what the reader leaves is drawn from
 * the bands where one phase fits and the next does not: a few hundred bytes to a few KiB (the
 * writer's own credit covers the flush, and the root after it is short), and 3 to 5 MiB (the merges
 * fit and later reads of group metadata are short).
 */
import { expect, it, vi } from "vitest";
import { COMPACTION_MEMORY_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { MiB, parkRest, timed } from "./cursor-caller-wait.test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: 300_000 });

const SEEDS = seedsFor("next-compaction-memory", [3, 17, 58, 104]);
const reach = createReach("next-compaction-memory", COMPACTION_MEMORY_REACH);
const PAD = "q".repeat(2_000);

for (const seed of SEEDS)
  it(`runs or is refused, never waits (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const between = (from: number, to: number) => from + Math.floor(random() * (to - from));
    const shapes = [
      { room: 0, memtableRows: undefined },
      { room: between(256, 8 << 10), memtableRows: undefined },
      { room: between(3 * MiB, 5 * MiB), memtableRows: 64 },
      { room: between(3 * MiB, 5 * MiB), memtableRows: 256 },
    ];
    for (const { room, memtableRows } of shapes) {
      reach.beginHistory();
      const core = new StorageCore(memtableRows);
      const owner = await publicOwner({ core, capBytes: 24 * MiB });
      const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
      const count = async () =>
        Number((await db.query("SELECT count(*) AS n FROM t")).rows()[0]?.n);
      try {
        await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT NOT NULL, pad TEXT)");
        await db.execute("CREATE INDEX t_k ON t (k)");
        let id = 0;
        const insert = (rows: number) =>
          db.insert(
            "t",
            Array.from({ length: rows }, () => ({ id: ++id, k: `k${String(id % 50)}`, pad: PAD })),
          );
        for (let batch = 0; batch < 10; batch++) await insert(120);
        const cursor = db.cursor("SELECT id, k, pad FROM t ORDER BY pad DESC", [], {
          frameRows: 256,
          prefetchBytes: 4 * MiB,
        });
        await cursor.next();
        // Rows that wait for a flush: opening the cursor may have flushed the ones before.
        for (let batch = 0; batch < 8; batch++) await insert(50);
        const { governor } = core.harness;
        const left =
          room === 0
            ? null
            : await governor.admit({ label: "left free", minimumBytes: room, spillable: false });
        const rest = await parkRest(governor, 1 << 10);
        left?.close();
        const about = `compact() with ${String(room)} bytes free`;
        const beside = await timed(about, db.compact(), 20_000);
        if (beside.error === null) reach.reach("compact() ran beside the reader");
        else {
          expect(beside.error, about).toBeInstanceOf(MemoryAdmissionError);
          reach.reach("compact() refused for memory");
        }
        rest();
        await cursor.close();
        expect(await count()).toBe(id);
        await db.compact();
        await insert(5);
        expect(await count()).toBe(id);
        expect((await db.checkIntegrity()).ok).toBe(true);
      } finally {
        await db.close();
        await owner.close();
      }
    }
  });

it("reached every declared state", () => {
  reach.assertReached();
});
