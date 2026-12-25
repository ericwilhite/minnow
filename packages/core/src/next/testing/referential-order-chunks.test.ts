/**
 * Chunked `#inOrder` referential actions: memory-cap stability (24 MiB / 64 MiB), yielding,
 * cancellation, covering supporting indexes, and grandchild FIFO queue order.
 */
import { afterEach, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { taskClock } from "../task.js";
import { deleteOrderWork } from "../write/referential-order.js";
import { ViewIndex } from "../write/view.js";

afterEach(() => {
  vi.restoreAllMocks();
});

/** Calls `seen` with the children each lookup of a foreign key's index found. */
function watchLookups(seen: (children: number) => void): void {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its own `this`
  const holders = ViewIndex.prototype.holders;
  vi.spyOn(ViewIndex.prototype, "holders").mockImplementation(function (
    this: ViewIndex,
    key,
    prefix,
  ) {
    const found = holders.call(this, key, prefix);
    if (!(found instanceof Promise)) seen(found.length);
    return found;
  });
}

const MiB = 1024 * 1024;

it("completes large CASCADE + NO ACTION and late-refused DELETEs under 24 MiB and 64 MiB caps", async () => {
  for (const capMiB of [24, 64]) {
    // 1. CASCADE + NO ACTION meeting on one child table (20,000 parent rows).
    {
      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: capMiB * MiB,
      });
      await db.execute("CREATE TABLE p (id INT PRIMARY KEY, u INT UNIQUE)");
      await db.execute(
        "CREATE TABLE c (id INT PRIMARY KEY, a INT REFERENCES p(id) ON DELETE CASCADE, b INT REFERENCES p(u) ON DELETE NO ACTION)",
      );
      await db.execute("INSERT INTO p SELECT n, n + 100000 FROM generate_series(1, 20000) s(n)");
      await db.execute("INSERT INTO c SELECT n, n, n + 100000 FROM generate_series(1, 20000) s(n)");
      const before = { ...deleteOrderWork };
      const res = await db.execute("DELETE FROM p");
      expect(res.affectedRows).toBe(20000);
      expect((await db.query("SELECT count(*)::int FROM p")).tuples()).toEqual([[0]]);
      expect((await db.query("SELECT count(*)::int FROM c")).tuples()).toEqual([[0]]);
      expect(deleteOrderWork.batchedWrites).toBeGreaterThan(before.batchedWrites);
      expect(deleteOrderWork.inChunkFiltered).toBeGreaterThan(before.inChunkFiltered);
      expect((await db.checkIntegrity()).ok).toBe(true);
      await db.close();
    }

    // 2. Late NO ACTION refusal over 20,000 parent rows with a covering supporting PK.
    {
      const backend = new MemoryBackend();
      let db = await MinnowDatabase.open({ backend, memoryLimitBytes: capMiB * MiB });
      await db.execute("CREATE TABLE p (id INT PRIMARY KEY)");
      await db.execute(
        "CREATE TABLE c (p_id INT REFERENCES p(id) ON DELETE NO ACTION, seq INT, PRIMARY KEY (p_id, seq))",
      );
      await db.execute("INSERT INTO p SELECT n FROM generate_series(1, 40000) s(n)");
      await db.execute("INSERT INTO c SELECT n * 2 - 1, 1 FROM generate_series(1, 20000) s(n)");
      await db.close();
      db = await MinnowDatabase.open({ backend, memoryLimitBytes: capMiB * MiB });
      const before = { ...deleteOrderWork };
      await expect(
        db.execute("DELETE FROM p WHERE id % 2 = 0 OR id = 39999"),
      ).rejects.toMatchObject({ sqlState: "23503" });
      expect(deleteOrderWork.askOnlyBatched).toBeGreaterThan(before.askOnlyBatched);
      expect((await db.query("SELECT count(*)::int FROM p")).tuples()).toEqual([[40000]]);
      expect((await db.checkIntegrity()).ok).toBe(true);
      await db.close();
    }
  }
}, 60_000);

it("cancels cleanly mid-DELETE in both ask-only and chunked-write `#inOrder` paths", async () => {
  for (const mode of ["cascade+noAction", "ask-only"] as const) {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await db.execute("CREATE TABLE p (id INT PRIMARY KEY, u INT UNIQUE)");
    if (mode === "cascade+noAction") {
      await db.execute(
        "CREATE TABLE c (id INT PRIMARY KEY, a INT REFERENCES p(id) ON DELETE CASCADE, b INT REFERENCES p(u) ON DELETE NO ACTION)",
      );
      await db.execute("INSERT INTO p SELECT n, n + 100000 FROM generate_series(1, 30000) s(n)");
      await db.execute("INSERT INTO c SELECT n, n, n + 100000 FROM generate_series(1, 30000) s(n)");
    } else {
      await db.execute(
        "CREATE TABLE c (id INT PRIMARY KEY, p_id INT REFERENCES p(id) ON DELETE RESTRICT)",
      );
      await db.execute("INSERT INTO p SELECT n, n + 100000 FROM generate_series(1, 30000) s(n)");
      await db.execute("INSERT INTO c VALUES (1, 30000)");
    }
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 5);
    let aborted = false;
    try {
      await db.execute("DELETE FROM p", [], { signal: controller.signal });
    } catch (error: unknown) {
      if ((error as { name?: string }).name === "AbortError" || controller.signal.aborted) {
        aborted = true;
      } else {
        throw error;
      }
    } finally {
      clearTimeout(timer);
    }
    expect(aborted, mode).toBe(true);
    expect((await db.query("SELECT count(*)::int FROM p")).tuples()).toEqual([[30000]]);
    expect((await db.checkIntegrity()).ok).toBe(true);
    await db.close();
  }
}, 30_000);

it("yields to the event loop during large chunked `#inOrder` DELETEs", async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE p (id INT PRIMARY KEY, u INT UNIQUE)");
  await db.execute(
    "CREATE TABLE c (id INT PRIMARY KEY, a INT REFERENCES p(id) ON DELETE CASCADE, b INT REFERENCES p(u) ON DELETE NO ACTION)",
  );
  await db.execute("INSERT INTO p SELECT n, n + 100000 FROM generate_series(1, 20000) s(n)");
  await db.execute("INSERT INTO c SELECT n, n, n + 100000 FROM generate_series(1, 20000) s(n)");

  let ticks = 0;
  const start = performance.now();
  const timer = setInterval(() => {
    ticks++;
  }, 1);
  try {
    await db.execute("DELETE FROM p");
  } finally {
    clearInterval(timer);
  }
  const elapsed = performance.now() - start;
  // A 20k-row ordered DELETE yields repeatedly rather than starving timers.
  if (elapsed > 20) expect(ticks).toBeGreaterThan(2);
  await db.close();
}, 30_000);

it("preserves exact grandchild FIFO queue order across batched deletes of two child tables", async () => {
  // Parent rows 1 and 2 cascade into child tables `c` (fk1) and `d` (fk2) in out-of-order rowIds:
  //   parent 1 deletes c(id=20) then d(id=10)
  //   parent 2 deletes c(id=10) then d(id=20)
  // Grandchild `g` has:
  //   - k_g1: c_id REFERENCES c(id) ON DELETE NO ACTION  (violated by c(id=10)!)
  //   - k_g2: d_id REFERENCES d(id) ON DELETE RESTRICT   (violated by d(id=10)!)
  // PostgreSQL's FIFO queue runs: c(20), d(10) [REFUSES k_g2 (23001)!], c(10), d(20).
  // If `c`'s batch ran before `d`'s batch, c(10) would refuse k_g1 (23503) instead!
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE p (id INT PRIMARY KEY)");
  await db.execute(
    "CREATE TABLE c (id INT PRIMARY KEY, p_id INT REFERENCES p(id) ON DELETE CASCADE)",
  );
  await db.execute(
    "CREATE TABLE d (id INT PRIMARY KEY, p_id INT REFERENCES p(id) ON DELETE CASCADE)",
  );
  await db.execute(
    "CREATE TABLE g (id INT PRIMARY KEY, c_id INT CONSTRAINT k_g1 REFERENCES c(id) ON DELETE NO ACTION, d_id INT CONSTRAINT k_g2 REFERENCES d(id) ON DELETE RESTRICT)",
  );
  await db.execute("INSERT INTO p VALUES (1), (2)");
  // Insert c(10) before c(20) so c(10) has a smaller rowId than c(20)!
  await db.execute("INSERT INTO c VALUES (10, 2), (20, 1)");
  await db.execute("INSERT INTO d VALUES (10, 1), (20, 2)");
  await db.execute("INSERT INTO g VALUES (1, 10, NULL), (2, NULL, 10)");

  await expect(db.execute("DELETE FROM p")).rejects.toMatchObject({
    sqlState: "23001",
    constraintName: "k_g2",
  });
  // Reverse: if parent 1 deletes c(10) and parent 2 deletes d(10), c(10) comes first -> k_g1 (23503).
  await db.execute("DELETE FROM g");
  await db.execute("DELETE FROM c");
  await db.execute("DELETE FROM d");
  await db.execute("INSERT INTO c VALUES (10, 1), (20, 2)");
  await db.execute("INSERT INTO d VALUES (10, 2), (20, 1)");
  await db.execute("INSERT INTO g VALUES (1, 10, NULL), (2, NULL, 10)");

  await expect(db.execute("DELETE FROM p")).rejects.toMatchObject({
    sqlState: "23503",
    constraintName: "k_g1",
  });
  await db.close();
});

it("offers to yield after a bounded number of children, however many each parent has", async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE p (id INT PRIMARY KEY)");
  await db.execute("CREATE TABLE c (id INT PRIMARY KEY, a INT REFERENCES p(id) ON DELETE CASCADE)");
  await db.execute("INSERT INTO p SELECT n FROM generate_series(1, 100) s(n)");
  await db.execute("INSERT INTO c SELECT n, 1 + n % 100 FROM generate_series(1, 20000) s(n)");
  let epoch = -1;
  let held = 0;
  let most = 0;
  watchLookups((children) => {
    if (taskClock.epoch !== epoch) held = 0;
    epoch = taskClock.epoch;
    held += children;
    most = Math.max(most, held);
  });
  // A task that is always due yields wherever the statement offers to.
  vi.spyOn(taskClock, "due").mockReturnValue(true);
  expect((await db.execute("DELETE FROM p")).affectedRows).toBe(100);
  vi.restoreAllMocks();
  expect((await db.query("SELECT count(*)::int FROM c")).tuples()).toEqual([[0]]);
  // Each parent has 200 children: those of one or two, never of the 100.
  expect(most).toBeGreaterThan(0);
  expect(most).toBeLessThanOrEqual(400);
  await db.close();
}, 30_000);

it("looks up each parent a bounded number of times where an action stops every chunk", async () => {
  // SET NULL of a column with a CHECK may refuse, so it is not written with the rest of its chunk.
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE p (id INT PRIMARY KEY, u INT UNIQUE)");
  await db.execute(
    "CREATE TABLE c (id INT PRIMARY KEY, a INT REFERENCES p(id) ON DELETE SET NULL, b INT REFERENCES p(u) ON DELETE CASCADE, CHECK (a IS NULL OR a > 0))",
  );
  await db.execute("INSERT INTO p SELECT n, n + 10000 FROM generate_series(1, 1500) s(n)");
  await db.execute("INSERT INTO c SELECT n, n, NULL FROM generate_series(1, 1500) s(n)");
  let lookups = 0;
  watchLookups(() => lookups++);
  const before = deleteOrderWork.barriers;
  expect((await db.execute("DELETE FROM p")).affectedRows).toBe(1500);
  expect(deleteOrderWork.barriers - before).toBeGreaterThan(500);
  expect((await db.query("SELECT count(*)::int, count(a)::int FROM c")).tuples()).toEqual([
    [1500, 0],
  ]);
  // Two keys of 1,500 parents, each asked a few times.
  expect(lookups).toBeLessThan(2 * 1500 * 6);
  await db.close();
}, 30_000);

it("asks again from where the actions began when two rules could refuse", async () => {
  // `c` goes with `p` before its own keys are asked, key by key: k_g1 (row 2) refuses first. Asked
  // again row by row, the rows of `c` have to be back, or nothing leads to k_g2 (row 1).
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE p (id INT PRIMARY KEY)");
  await db.execute(
    "CREATE TABLE c (id INT PRIMARY KEY, u INT UNIQUE, a INT REFERENCES p(id) ON DELETE CASCADE)",
  );
  await db.execute(
    "CREATE TABLE g1 (id INT PRIMARY KEY, c INT CONSTRAINT k_g1 REFERENCES c(id) ON DELETE NO ACTION)",
  );
  await db.execute(
    "CREATE TABLE g2 (id INT PRIMARY KEY, c INT CONSTRAINT k_g2 REFERENCES c(u) ON DELETE RESTRICT)",
  );
  await db.execute("INSERT INTO p VALUES (1), (2)");
  await db.execute("INSERT INTO c VALUES (1, 101, 1), (2, 102, 2)");
  await db.execute("INSERT INTO g1 VALUES (1, 2)");
  await db.execute("INSERT INTO g2 VALUES (1, 101)");
  const before = { ...deleteOrderWork };
  await expect(db.execute("DELETE FROM p")).rejects.toMatchObject({
    sqlState: "23001",
    constraintName: "k_g2",
  });
  expect(deleteOrderWork.again - before.again).toBe(1);
  expect(deleteOrderWork.other - before.other).toBe(1);
  // The refused statement left nothing behind, and the next one finds all of it.
  expect((await db.query("SELECT * FROM c ORDER BY id")).tuples()).toEqual([
    [1, 101, 1],
    [2, 102, 2],
  ]);
  await db.execute("DELETE FROM g1");
  await db.execute("DELETE FROM g2");
  expect((await db.execute("DELETE FROM p")).affectedRows).toBe(2);
  expect((await db.query("SELECT * FROM c")).tuples()).toEqual([]);
  expect((await db.checkIntegrity()).ok).toBe(true);
  await db.close();
});

it("runs a parent with more children than a chunk holds by itself", async () => {
  // Two keys share the 2,048 children of a chunk; every parent has 1,100 of the first key.
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE p (id INT PRIMARY KEY, u INT UNIQUE)");
  await db.execute(
    "CREATE TABLE c (id INT PRIMARY KEY, b INT REFERENCES p(u) ON DELETE NO ACTION, a INT REFERENCES p(id) ON DELETE CASCADE)",
  );
  await db.execute("INSERT INTO p SELECT n, n + 100000 FROM generate_series(1, 20) s(n)");
  await db.execute("INSERT INTO c SELECT n, NULL, 1 + n % 20 FROM generate_series(1, 22000) s(n)");
  let lookups = 0;
  watchLookups(() => lookups++);
  const before = { ...deleteOrderWork };
  expect((await db.execute("DELETE FROM p")).affectedRows).toBe(20);
  expect(deleteOrderWork.ordered - before.ordered).toBe(1);
  expect(deleteOrderWork.batchedWrites - before.batchedWrites).toBe(0);
  // The first key's lookups are not repeated for all the parents that follow.
  expect(lookups).toBeLessThan(2 * 20 * 4);
  expect((await db.query("SELECT count(*)::int FROM c")).tuples()).toEqual([[0]]);
  expect((await db.checkIntegrity()).ok).toBe(true);
  await db.close();
}, 30_000);
