/**
 * A cursor beside a merge that the database runs by itself.
 *
 * Law (docs/engine/memory.mdx, "Large values and the cap"): memory that Minnow only keeps ready for
 * the next write is given at once to a running statement that would fail without it, also while a
 * flush or merge runs.
 */
import { afterAll, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { COMMIT_MINIMUM_BYTES } from "../write/commit-buffers.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const MIB = 1 << 20;
const reach = createReach("cursor beside a merge", ["merge held", "write beside the merge"]);
afterAll(() => reach.assertReached());

/** A database whose first merge stops before its publication until `release`. */
async function heldMerge(cap: number) {
  let release!: () => void;
  let entered!: () => void;
  const held = new Promise<void>((resolve) => {
    entered = resolve;
  });
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  const store = await publicOwner({
    capBytes: cap * MIB,
    memtableRows: 65_536,
    tuning: {
      rootSelectionBoundary: async (phase, kind) => {
        if (phase !== "before" || kind !== "merge") return;
        entered();
        await gate;
      },
    },
  });
  return { store, held, release };
}

it.each([
  { cap: 56, width: 150_000, live: 0 },
  { cap: 64, width: 100_000, live: 0 },
  { cap: 64, width: 150_000, live: 0 },
  // The row account is full of rows not flushed yet, and a log recycle holds the writer slot: only
  // the commit's window is idle.
  { cap: 64, width: 150_000, live: 27 },
])(
  "reads rows of $width bytes beside a merge and $live rows in memory, at $cap MiB",
  async ({ cap, width, live }) => {
    reach.beginHistory();
    const { store, held, release } = await heldMerge(cap);
    const db = new MinnowDatabaseClient(store.client, { ready: Promise.resolve() });
    const { path, governor } = store.core.harness;
    try {
      await db.execute("CREATE TABLE t(id INT PRIMARY KEY,w TEXT)");
      const rows = Math.floor((cap * MIB * 0.56) / width);
      const insert = (from: number, to: number) =>
        db.execute(
          `INSERT INTO t SELECT g,md5(g::text)||repeat('y',${String(width - 32)}) FROM generate_series(${String(from)},${String(to)}) x(g)`,
        );
      await insert(1, rows - live);
      // Settles only if the insert left nothing to merge.
      await Promise.race([held, path.quiesce()]);
      expect(path.maintenanceState.merging).toBe(true);
      reach.reach("merge held");
      if (live > 0) await insert(rows - live + 1, rows);
      let seen = 0;
      for await (const frame of db.queryCursor("SELECT id,upper(w) h FROM t WHERE w>''"))
        seen += frame.rows().length;
      expect(seen).toBe(rows);
      // The next write takes its memory again, though the merge still runs. With rows in memory a
      // log recycle holds the writer slot, and it ends after the merge.
      if (live > 0) release();
      await db.execute("INSERT INTO t VALUES (0,'next')");
      if (live === 0) {
        expect(path.maintenanceState.merging).toBe(true);
        reach.reach("write beside the merge");
      }
      release();
      await path.quiesce();
      expect((await db.query("SELECT count(*)::int n FROM t")).rows()).toEqual([{ n: rows + 1 }]);
    } finally {
      release();
      await db.close();
      await store.close();
    }
    expect(governor.usedBytes).toBe(0);
  },
  heavyTestTimeout(15_000),
);

it("a query beside a merge gets the row memory and the commit's window, and a write gets them back", async () => {
  const { store, held, release } = await heldMerge(64);
  const db = new MinnowDatabaseClient(store.client, { ready: Promise.resolve() });
  const { path, governor } = store.core.harness;
  try {
    await db.execute("CREATE TABLE t(id INT PRIMARY KEY,w TEXT)");
    await db.execute(
      "INSERT INTO t SELECT g,md5(g::text)||repeat('y',149968) FROM generate_series(1,250) x(g)",
    );
    await Promise.race([held, path.quiesce()]);
    expect(path.maintenanceState.merging).toBe(true);
    const query = await governor.admit({ label: "query", minimumBytes: 0, spillable: true });
    query.takesIdle = true;
    const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
    for (let step = 4 * MIB; step >= 1024; step /= 2) while (query.tryGrow(step));
    // More than the window of a commit alone.
    expect(query.held - free).toBeGreaterThan(COMMIT_MINIMUM_BYTES + MIB);
    query.close();
    await db.execute("INSERT INTO t VALUES (0,'next')");
    expect(path.maintenanceState.merging).toBe(true);
    // A cursor (it never takes idle memory) keeps what it grows by while its caller writes: such a
    // growth leaves the commit's window alone, and only a step that fails without it takes it.
    const cursor = await governor.admit({ label: "cursor", minimumBytes: 0, spillable: true });
    for (let step = 4 * MIB; step >= 1024; step /= 2)
      while (await cursor.reclaimRoom?.(step)) cursor.allocate(step);
    expect(await cursor.reclaimRoom?.(4 * MIB)).toBe(false);
    expect(await cursor.reclaimRoom?.(4 * MIB, undefined, true)).toBe(true);
    cursor.free(cursor.allocated);
    cursor.close();
    release();
    await path.quiesce();
    expect((await db.query("SELECT count(*)::int n FROM t")).rows()).toEqual([{ n: 251 }]);
  } finally {
    release();
    await db.close();
    await store.close();
  }
  expect(governor.usedBytes).toBe(0);
}, 15_000);
