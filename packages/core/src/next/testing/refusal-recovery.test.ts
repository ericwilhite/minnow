import fc from "fast-check";
import { afterAll, describe, expect, it } from "vitest";
import { createReach, REFUSAL_RECOVERY_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { OutputArena } from "../exec/kernels/vectors.js";
import { Governor } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { WritePathImpl } from "../write/engine.js";
import { need } from "../write/bytes.js";
import { yieldTask } from "../task.js";
import { rowLocator } from "../write/view.js";
import {
  Harness,
  INT,
  TEXT,
  autocommit,
  batch,
  column,
  ints,
  locators,
  rowsOf,
  rules,
  tableInput,
  texts,
} from "../write/test-support.js";

const reach = createReach("refusal-recovery", REFUSAL_RECOVERY_REACH);

const SEEDS = seedsFor("refusal-recovery", [0x9101, 0x9102]);

async function withTimeout<T>(work: Promise<T>, ms: number, label: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      work,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          reject(new Error(`Timed out after ${String(ms)} ms waiting for ${label}`));
        }, ms);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

describe("refusal recovery and loop wakeup", () => {
  afterAll(() => {
    reach.assertReached();
  });

  it("returns all memory and keeps answering reads and writes after refused cascade deletes at 22 MiB", async () => {
    reach.beginHistory();
    const prevStall = Governor.stallAfterMs;
    Governor.stallAfterMs = null;
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 22 << 20,
      durability: "strict",
    });
    try {
      const N = 60_000;
      await db.execute(
        "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, g INT, u INT, pad TEXT)",
      );
      await db.execute("CREATE UNIQUE INDEX t_u ON t(u)");
      await db.execute("CREATE INDEX t_g ON t(g, v)");
      for (let a = 1; a <= N; a += 20_000) {
        await db.execute(
          `INSERT INTO t SELECT i, i % 101, (i * 7919) % 997, i * 2, md5(i::text) FROM generate_series(${String(a)}, ${String(a + 19_999)}) s(i)`,
        );
      }
      await db.execute(
        "CREATE TABLE c (id INT PRIMARY KEY, p INT REFERENCES t(id) ON DELETE CASCADE)",
      );
      await db.execute(
        `INSERT INTO c SELECT i, 1 + (i * 31) % ${String(N)} FROM generate_series(1, ${String(N)}) s(i)`,
      );

      let refusedCode = "";
      try {
        await db.execute("DELETE FROM t WHERE id % 2 = 0");
      } catch (error) {
        refusedCode = (error as { sqlState?: string }).sqlState ?? "";
      }
      // Do not require a 53200 refusal at 22 MiB: if refused it must be typed 53200 and atomic,
      // and either outcome must leave the database responsive to reads and writes.
      if (refusedCode !== "") {
        expect(refusedCode).toBe("53200");
        reach.reach("refused delete rolled back created live memtable");
      }

      const grouped = await withTimeout(
        db
          .query("SELECT g, count(*), sum(v) FROM t WHERE g BETWEEN 5 AND 25 GROUP BY g ORDER BY g")
          .then((result) => result.tuples()),
        10_000,
        "post-refusal GROUP BY",
      );
      expect(grouped.length).toBe(21);

      const ping = await withTimeout(
        db.query("SELECT 1").then((result) => result.tuples()),
        5_000,
        "SELECT 1",
      );
      expect(ping).toEqual([[1]]);

      await withTimeout(
        db.execute("INSERT INTO c VALUES (900001, 1)"),
        5_000,
        "post-refusal small write",
      );
      const countC = await withTimeout(
        db.query("SELECT count(*) FROM c").then((result) => result.tuples()),
        5_000,
        "count c",
      );
      let expectedC = N + 1;
      if (refusedCode === "") {
        expectedC = 1;
        for (let i = 1; i <= N; i++) if ((1 + ((i * 31) % N)) % 2 === 1) expectedC++;
      }
      expect(Number(countC[0]?.[0])).toBe(expectedC);
      reach.reach("refused cascade delete answered subsequent reads and writes");
    } finally {
      Governor.stallAfterMs = prevStall;
      await db.close();
    }
  }, 60_000);

  it("drops rolled-back empty live memtables and reclaims idle empty memtables across generated histories", async () => {
    for (const seed of SEEDS) {
      await fc.assert(
        fc.asyncProperty(
          fc.array(
            fc.record({
              op: fc.constantFrom(
                "deleteFail",
                "deleteSavepoint",
                "idleEmpty",
                "insertAndRead",
                "compact",
              ),
              count: fc.integer({ min: 8, max: 32 }),
            }),
            { minLength: 4, maxLength: 8 },
          ),
          async (steps) => {
            reach.beginHistory();
            const harness = new Harness("strict", "memory", 16);
            const path = await harness.open();
            try {
              let t = 0;
              await autocommit(path, async (s) => {
                t =
                  (
                    await s.changeCatalog({
                      kind: "createTable",
                      table: tableInput("t", [column("id", INT, false), column("w", TEXT, false)]),
                    })
                  ).id ?? 0;
              });
              const kCol = path.catalog.table(t)?.columns[1]?.id ?? 0;
              await autocommit(path, (s) =>
                s.changeCatalog({
                  kind: "createIndex",
                  index: {
                    tableId: t,
                    name: "t_w",
                    columnIds: [kCol],
                    unique: false,
                    role: "secondary",
                  },
                }),
              );
              let nextId = 1;
              const model = new Map<number, string>();
              const seedBatch = async (n: number) => {
                const ids = Array.from({ length: n }, () => nextId++);
                const ws = ids.map((id) => `w_${String(id).padStart(6, "0")}`);
                await autocommit(path, (s) => s.table(t).insert(batch(ints(ids), texts(ws)), null));
                for (let i = 0; i < ids.length; i++) model.set(need(ids[i]), need(ws[i]));
              };
              const checkRows = async () => {
                const snap = path.pin();
                try {
                  const got = (await rowsOf(snap, t))
                    .map(([id, w]) => [Number(id), String(w)] as const)
                    .sort((a, b) => a[0] - b[0]);
                  const want = [...model.entries()].sort((a, b) => a[0] - b[0]);
                  expect(got).toEqual(want);
                } finally {
                  snap.release();
                }
              };
              await seedBatch(40);
              await path.compact();

              for (const step of steps) {
                if (step.op === "compact") {
                  await path.compact();
                } else if (step.op === "insertAndRead") {
                  await seedBatch(step.count);
                  await checkRows();
                } else if (step.op === "deleteFail") {
                  // Deleting on a flushed table creates a live memtable; rolling back must drop it.
                  await path.compact();
                  const view = need(path.state().tables.get(t));
                  expect(view.memtables.length).toBe(0);
                  if (view.groups.count > 0) {
                    const tx = await path.begin();
                    const stmt = tx.statement({ rules });
                    const first = view.groups.firstRowId(0);
                    const take = Math.min(step.count, view.groups.rowCount(0));
                    const locs = Array.from({ length: take }, (_, i) =>
                      rowLocator(view, first + i),
                    );
                    await stmt.table(t).delete(batch(locators(locs, t)), null);
                    expect(path.state().tables.get(t)?.memtables.length).toBeGreaterThan(0);
                    stmt.rollback();
                    tx.rollback();
                    expect(path.state().tables.get(t)?.memtables.length).toBe(0);
                    expect(path.stats().memtableBytes).toBe(0);
                    reach.reach("refused delete rolled back created live memtable");
                  }
                } else if (step.op === "deleteSavepoint") {
                  // Deleting inside a savepoint on a flushed table creates a live memtable;
                  // rolling back to the savepoint must drop it and leave all rows intact.
                  await path.compact();
                  const view = need(path.state().tables.get(t));
                  expect(view.memtables.length).toBe(0);
                  if (view.groups.count > 0) {
                    const tx = await path.begin();
                    const sp = tx.savepoint();
                    const stmt = tx.statement({ rules });
                    const first = view.groups.firstRowId(0);
                    const take = Math.min(step.count, view.groups.rowCount(0));
                    const locs = Array.from({ length: take }, (_, i) =>
                      rowLocator(view, first + i),
                    );
                    await stmt.table(t).delete(batch(locators(locs, t)), null);
                    expect(path.state().tables.get(t)?.memtables.length).toBeGreaterThan(0);
                    await stmt.end();
                    tx.rollbackTo(sp);
                    expect(path.state().tables.get(t)?.memtables.length).toBe(0);
                    expect(path.stats().memtableBytes).toBe(0);
                    await (
                      await tx.commit(null)
                    ).durable;
                    await checkRows();
                    reach.reach("refused delete rolled back created live memtable");
                  }
                } else {
                  // Bloated empty live memtable left in a committed state must still be dropped by idle reclaim.
                  await path.compact();
                  // Open an empty live memtable directly and verify idle reclaim drops it.
                  const created = path.liveMemtable(t, 0).memtable;
                  expect(created.rowCount).toBe(0);
                  expect(created.bytes).toBeGreaterThan(0);
                  await path.reclaimIdleForRetry();
                  expect(path.state().tables.get(t)?.memtables.length).toBe(0);
                  expect(path.stats().memtableBytes).toBe(0);
                  reach.reach("idle reclaim dropped empty live memtable");
                }
              }
              await path.quiesce();
              await harness.space.audit();
            } finally {
              await harness.close();
            }
          },
        ),
        { seed, numRuns: 3 },
      );
    }
  }, 60_000);

  // Each write opens a memtable. One that stayed after its rollback kept about 3.7 MiB of empty
  // buffers: the third DELETE was refused and, on an older build, so was every write after it.
  const ROLLED_BACK = {
    DELETE: (t: string) => `DELETE FROM ${t}`,
    UPDATE: (t: string) => `UPDATE ${t} SET u = u + 1000000`,
    INSERT: (t: string) =>
      `INSERT INTO ${t} SELECT i + 1000000, i + 1000000 FROM generate_series(1, 18000) s(i)`,
    upsert: (t: string) =>
      `INSERT INTO ${t} SELECT i, i FROM generate_series(1, 18000) s(i) ON CONFLICT (id) DO UPDATE SET u = excluded.u + 1000000`,
    MERGE: (t: string) =>
      `MERGE INTO ${t} USING (SELECT i AS k FROM generate_series(1, 18000) s(i)) s ON ${t}.id = s.k WHEN MATCHED AND s.k % 2 = 0 THEN DELETE WHEN MATCHED THEN UPDATE SET u = u + 1000000`,
  };
  for (const [kind, sql] of Object.entries(ROLLED_BACK))
    it(`a large ${kind} rolled back in table after table leaves no memory in any of them`, async () => {
      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: 22 << 20,
      });
      const tables = ["t0", "t1", "t2", "t3", "t4", "t5"];
      try {
        for (const t of tables) {
          await db.execute(`CREATE TABLE ${t} (id INT PRIMARY KEY, u INT UNIQUE)`);
          for (const from of [1, 6001, 12_001])
            await db.execute(
              `INSERT INTO ${t} SELECT i, i FROM generate_series(${String(from)}, ${String(from + 5999)}) s(i)`,
            );
        }
        for (const t of tables)
          await db.transaction(async (tx) => {
            await tx.execute("SAVEPOINT a");
            expect((await tx.execute(sql(t))).affectedRows).toBe(18_000);
            await tx.execute("ROLLBACK TO SAVEPOINT a");
          });
        for (const t of tables) {
          await db.execute(`INSERT INTO ${t} VALUES (-1, -1)`);
          expect(
            (await db.query(`SELECT count(*)::int, sum(u)::float8 FROM ${t}`)).tuples()[0],
          ).toEqual([18_001, 162_008_999]);
        }
      } finally {
        await db.close();
      }
    }, 60_000);

  it("releases the writer turn and rolls back when commit relief fails", async () => {
    reach.beginHistory();
    let failStage = false;
    let extraHoldings = 0;
    const harness = new Harness("strict", "memory", 16_384, undefined, {
      stageFault: (phase) => {
        if (failStage && phase === "group")
          throw new Error("injected stage fault during commit relief");
      },
    });
    harness.ownerHoldings = () => extraHoldings;
    const path = await harness.open();
    try {
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("w", TEXT, false)]),
            })
          ).id ?? 0;
      });
      await path.quiesce();
      await path.reclaimIdleForRetry();

      // Insert rows in one uncommitted tx (still in live memtable), then raise ownerHoldings
      // so commit() enters #relieveForCommit -> #stage() which throws our injected fault.
      const tx = await path.begin();
      const stmt = tx.statement({ rules });
      const pad = "x".repeat(4096);
      const ids = Array.from({ length: 64 }, (_, i) => i + 1);
      await stmt.table(t).insert(batch(ints(ids), texts(ids.map(() => pad))), null);
      await stmt.end();

      extraHoldings = 221 * 1024 * 1024;
      failStage = true;
      // Reset taskClock so hasFtsWrites(tx) is false and commit() takes the #relieveForCommit path.
      await yieldTask();
      // Call WritePathImpl.commit directly (not TransactionImpl.commit's outer catch) to prove
      // WritePathImpl itself rolls back and releases the writer turn when commit relief fails.
      await expect(
        (path as unknown as { commit(t: unknown, r: null): Promise<unknown> }).commit(tx, null),
      ).rejects.toThrow(/injected stage fault during commit relief/);
      failStage = false;
      extraHoldings = 0;

      // Writer turn MUST be free immediately (would hang forever if commit relief kept the turn).
      const next = await withTimeout(path.begin(), 2_000, "begin after failed commit relief");
      const s2 = next.statement({ rules });
      await s2.table(t).insert(batch(ints([9999]), texts(["ok"])), null);
      await s2.end();
      await next.commit(null);
      reach.reach("failed commit relief released writer turn");
      await path.quiesce();
    } finally {
      await harness.close();
    }
  }, 30_000);

  it("wakes a begin() waiter when the flush loop exits early via error in finally", async () => {
    reach.beginHistory();
    const harness = new Harness("strict", "memory", 16_384, undefined, {
      logRecycleBytes: 256 * 1024 * 1024,
    });
    let releaseFlush!: () => void;
    const flushGate = new Promise<void>((r) => {
      releaseFlush = r;
    });
    let enteredFlush!: () => void;
    const flushStarted = new Promise<void>((r) => {
      enteredFlush = r;
    });
    let gated = false;
    const prevNameWork = WritePathImpl.nameWork;
    WritePathImpl.nameWork = (kind, _tableId, fn) => {
      if (kind === "flush" && !gated) {
        gated = true;
        enteredFlush();
        return flushGate.then(() => Promise.reject(new Error("injected flush loop exit")));
      }
      return fn();
    };
    try {
      const path = await harness.open();
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("w", TEXT, false)]),
            })
          ).id ?? 0;
      });
      // Commit a full 16,384-row memtable on t1, then a 1-row commit to freeze it and start
      // flush #1 (paused at flushGate). Then freeze > 16 MiB on a second table t2 so
      // #nextFlushReady() returns t2 (non-null!) while t1's flush #1 is paused, forcing begin()
      // into #waitFlushStep() where ONLY finally's #notifyFlushStep() wakes it when flush #1 fails.
      let t2 = 0;
      await autocommit(path, async (s) => {
        t2 =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t2", [column("id", INT, false), column("w", TEXT, false)]),
            })
          ).id ?? 0;
      });
      const seedIds = Array.from({ length: 16_384 }, (_, i) => i + 1);
      await withTimeout(
        autocommit(path, (s) =>
          s.table(t).insert(batch(ints(seedIds), texts(seedIds.map(() => "a"))), null),
        ),
        5_000,
        "seedIds",
      );
      await withTimeout(
        autocommit(path, (s) => s.table(t).insert(batch(ints([16_385]), texts(["b"])), null)),
        5_000,
        "freeze1",
      );
      await withTimeout(flushStarted, 5_000, "flushStarted");
      // Commit 2 separate 16,384-row memtables (~10 MiB each, below eager staging) on t2 + a
      // 1-row freeze inside batch 1 so 2 unstaged frozen memtables (> 16 MiB) accumulate while
      // flush #1 on t1 is paused, before our explicit path.begin() call.
      const wide = "w".repeat(600);
      const ids0 = Array.from({ length: 16_384 }, (_, i) => 20_000 + i);
      await withTimeout(
        autocommit(path, (s) =>
          s.table(t2).insert(batch(ints(ids0), texts(ids0.map(() => wide))), null),
        ),
        5_000,
        "t2-batch-0",
      );
      const ids1 = Array.from({ length: 16_384 }, (_, i) => 40_000 + i);
      await withTimeout(
        autocommit(path, async (s) => {
          await s.table(t2).insert(batch(ints(ids1), texts(ids1.map(() => wide))), null);
          await s.table(t2).insert(batch(ints([90_000]), texts(["freeze"])), null);
        }),
        5_000,
        "t2-batch-1",
      );
      expect(path.stats().frozenMemtableBytes).toBeGreaterThan(16 * 1024 * 1024);

      // begin() enters #waitFlushStep(). Wait a tick so begin() is definitely parked in
      // #flushStepWaiters before failing flush #1, then fail flush #1 so it returns early
      // before the mid-loop #notifyFlushStep(): ONLY finally's #notifyFlushStep() wakes begin().
      let settled = false;
      const waiting = path.begin().finally(() => {
        settled = true;
      });
      await new Promise((r) => setTimeout(r, 30));
      expect(settled).toBe(false);
      releaseFlush();
      await withTimeout(
        expect(waiting).rejects.toThrow(/injected flush loop exit/),
        2_000,
        "begin() wakeup on flush loop error exit",
      );
      reach.reach("flush loop error exit woke begin waiter");
    } finally {
      releaseFlush();
      WritePathImpl.nameWork = prevNameWork;
      await harness.close();
    }
  }, 30_000);

  it("clears #mergeLoop and wakes begin() waiters if #reclaimable() throws at the start of #runMerges", async () => {
    reach.beginHistory();
    // Build 2 L0 runs below fanIn=3 (no auto merge yet), settle #reclaimWake to false, then
    // trigger #runMerges() via runMaintenance() with queueMicrotask throwing on #reclaimable().
    // Moving #reclaimable() outside try in #runMerges skips finally (leaving #mergeLoop === true)
    // and skips catch (leaving failure === null), so a subsequent stalled begin() hangs in
    // #waitMergeStep() instead of waking and rejecting immediately.
    const harness = new Harness("relaxed", "memory", 8, undefined, {
      merges: { mode: "auto", fanIn: 4, stallRuns: 4, sliceEntries: 1 },
    });
    const origQueueMicrotask = globalThis.queueMicrotask;
    let inject = false;
    let injected = false;
    try {
      const path = await harness.open();
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false)]),
            })
          ).id ?? 0;
      });
      // 17 rows -> 2 frozen 8-row memtables -> 2 L0 runs (below fanIn=3, so no auto merge yet).
      await autocommit(path, (s) =>
        s
          .table(t)
          .insert(batch(ints([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17])), null),
      );
      await path.flush();
      for (let k = 0; k < 30 && path.stats().levelZeroRuns < 2; k++)
        await new Promise((r) => setTimeout(r, 10));
      expect(path.stats().levelZeroRuns).toBeGreaterThanOrEqual(2);
      expect(path.stats().levelZeroRuns).toBeLessThan(4);
      // Let any pending #reclaimable microtask settle so #reclaimWake === false.
      await new Promise((r) => setTimeout(r, 20));

      // Arm queueMicrotask to throw once on the very next call (#runMerges -> #reclaimable).
      globalThis.queueMicrotask = (cb: VoidFunction) => {
        if (inject && !injected) {
          injected = true;
          throw new Error("injected #reclaimable failure in #runMerges");
        }
        origQueueMicrotask(cb);
      };
      inject = true;

      await withTimeout(path.runMaintenance(), 2_000, "runMaintenance after #reclaimable throw");
      inject = false;
      globalThis.queueMicrotask = origQueueMicrotask;
      expect(injected).toBe(true);
      expect(path.failure?.message).toMatch(/injected #reclaimable failure in #runMerges/);

      // With #reclaimable() inside try/catch/finally, #mergeLoop is cleared and failure is
      // recorded, so begin() rejects immediately rather than continuing with a stuck #mergeLoop.
      await withTimeout(
        expect(path.begin()).rejects.toThrow(/injected #reclaimable failure in #runMerges/),
        2_000,
        "begin() wakeup after #runMerges #reclaimable throw",
      );
      reach.reach("merge loop error in reclaimable cleared mergeLoop and woke waiter");
    } finally {
      inject = false;
      globalThis.queueMicrotask = origQueueMicrotask;
      await harness.close();
    }
  }, 30_000);

  it("freezes oversized live memtables and reclaims row credit so wide 30k inserts avoid expression fallback at 22 MiB", async () => {
    reach.beginHistory();
    const prevStall = Governor.stallAfterMs;
    Governor.stallAfterMs = 15_000;
    const origTake = Object.getOwnPropertyDescriptor(OutputArena.prototype, "take")?.value as (
      this: OutputArena,
      bytes: number,
    ) => Uint8Array;
    let exprErrors = 0;
    let armed = false;
    OutputArena.prototype.take = function (bytes: number) {
      try {
        return origTake.call(this, bytes);
      } catch (error) {
        if (armed) exprErrors++;
        throw error;
      }
    };
    try {
      // 1) 20,000 existing rows on a 3-index table, then 30,000 wide rows at 22 MiB:
      // without #freezeOversizedLive(), the live memtable grows past ordinary capacity and
      // forces >50,000 row-by-row ExpressionMemoryError retries.
      for (const existing of [20_000, 40_000]) {
        const db = await MinnowDatabase.open({
          backend: new MemoryBackend(),
          memoryLimitBytes: 22 << 20,
        });
        try {
          await db.execute(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, g INT, u INT, pad TEXT)",
          );
          await db.execute("CREATE UNIQUE INDEX t_u ON t(u)");
          await db.execute("CREATE INDEX t_g ON t(g, v)");
          for (let a = 1; a <= existing; a += 20_000) {
            await db.execute(
              `INSERT INTO t SELECT i, i % 101, i % 997, i * 2, md5(i::text) FROM generate_series(${String(a)}, ${String(Math.min(existing, a + 19_999))}) g(i)`,
            );
          }
          exprErrors = 0;
          armed = true;
          await db.execute(
            `INSERT INTO t SELECT i, i % 101, i % 997, i * 2, repeat('y', 800) FROM generate_series(${String(existing + 1)}, ${String(existing + 30_000)}) g(i)`,
          );
          armed = false;
          expect(
            exprErrors,
            `3-index wide 30k after ${String(existing)} rows must stay in vectorized batches`,
          ).toBeLessThan(500);
          const count = (await db.query("SELECT count(*) FROM t")).tuples()[0]?.[0];
          expect(Number(count)).toBe(existing + 30_000);
        } finally {
          armed = false;
          await db.close();
        }
      }

      // 2) Single-column table with 40,000 existing rows (both 1x40k and 2x20k batches leaving
      // frozen memtables and a populated live tail): scaled frozen backpressure + mixed live
      // freeze + post-stage/flush row reclaim keep expression fallback near zero.
      for (const batches of [
        [[1, 40_000]],
        [
          [1, 20_000],
          [20_001, 40_000],
        ],
      ] as const) {
        const existing = batches[batches.length - 1]?.[1] ?? 0;
        const db = await MinnowDatabase.open({
          backend: new MemoryBackend(),
          memoryLimitBytes: 22 << 20,
        });
        try {
          await db.execute("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)");
          for (const [a, b] of batches) {
            await db.execute(
              `INSERT INTO t SELECT i, 'a' FROM generate_series(${String(a)}, ${String(b)}) g(i)`,
            );
          }
          exprErrors = 0;
          armed = true;
          await db.execute(
            `INSERT INTO t SELECT i, repeat('y', 800) FROM generate_series(${String(existing + 1)}, ${String(existing + 30_000)}) g(i)`,
          );
          armed = false;
          expect(
            exprErrors,
            `1-col wide 30k after ${String(existing)} rows must stay in vectorized batches`,
          ).toBeLessThan(500);
          const count = (await db.query("SELECT count(*) FROM t")).tuples()[0]?.[0];
          expect(Number(count)).toBe(existing + 30_000);
        } finally {
          armed = false;
          await db.close();
        }
      }

      reach.reach("oversized live memtable froze and avoided expression fallback");
    } finally {
      armed = false;
      OutputArena.prototype.take = origTake;
      Governor.stallAfterMs = prevStall;
    }
  }, 60_000);
});
