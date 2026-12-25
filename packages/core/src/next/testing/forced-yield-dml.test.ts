/** Forced-yield DML differential tests under `withAlwaysDueClock` with concurrent flushes,
 * merges, mid-statement aborts, savepoint/transaction rollbacks, and trigger/no-trigger paths. */
import fc from "fast-check";
import { afterAll, describe, expect, it } from "vitest";
import { createReach, FORCED_YIELD_DML_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { withAlwaysDueClock } from "./always-due-clock.test-support.js";
import { batch, Harness, ints, rowsOf, rules, texts } from "../write/test-support.js";
import { StorageCore } from "./storage-core.js";

const reach = createReach("forced-yield-dml", FORCED_YIELD_DML_REACH);
const SEEDS = seedsFor("forced-yield-dml", [0x51c1, 0x51c2]);

function need<T>(value: T | null | undefined, label: string): T {
  if (value === null || value === undefined) throw new Error(`Missing ${label}`);
  return value;
}

describe("forced-yield DML differential suite", () => {
  afterAll(() => {
    reach.assertReached();
  });

  it("preserves exact update and delete behavior with and without triggers under withAlwaysDueClock (9daa1c696)", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE plain (id INT PRIMARY KEY, v INT NOT NULL)");
      await db.execute("CREATE TABLE logged (id INT PRIMARY KEY, v INT NOT NULL)");
      await db.execute("CREATE TABLE audit (op TEXT NOT NULL, row_id INT NOT NULL)");
      await db.execute(
        "CREATE TRIGGER log_upd AFTER UPDATE ON logged FOR EACH ROW BEGIN INSERT INTO audit VALUES ('U', NEW.id); END",
      );
      await db.execute(
        "CREATE TRIGGER log_del AFTER DELETE ON logged FOR EACH ROW BEGIN INSERT INTO audit VALUES ('D', OLD.id); END",
      );
      await db.execute("INSERT INTO plain SELECT i, i FROM generate_series(1, 20) g(i)");
      await db.execute("INSERT INTO logged SELECT i, i FROM generate_series(1, 20) g(i)");

      await withAlwaysDueClock(async () => {
        await db.execute("UPDATE plain SET v = v + 10 WHERE id <= 10");
        await db.execute("DELETE FROM plain WHERE id > 15");
        await db.execute("UPDATE logged SET v = v + 10 WHERE id <= 5");
        await db.execute("DELETE FROM logged WHERE id > 18");
      });

      expect((await db.query("SELECT count(*), sum(v) FROM plain")).tuples()).toEqual([[15, 220]]);
      expect((await db.query("SELECT count(*), sum(v) FROM logged")).tuples()).toEqual([[18, 221]]);
      expect(
        (await db.query("SELECT op, count(*) FROM audit GROUP BY op ORDER BY op")).tuples(),
      ).toEqual([
        ["D", 2],
        ["U", 5],
      ]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
    } finally {
      await db.close();
    }
  });

  it("matches shadow model across forced-yield DML with concurrent flushes, merges, aborts, and rollbacks", async () => {
    for (const seed of SEEDS) {
      await fc.assert(
        fc.asyncProperty(
          fc.array(
            fc.record({
              op: fc.constantFrom(
                "bulkInsert",
                "updateRange",
                "deleteMod",
                "upsertMulti",
                "upsertSingle",
                "abortMidInsert",
                "savepointRollback",
                "txRollback",
              ),
              base: fc.integer({ min: 1, max: 300 }),
              span: fc.integer({ min: 15, max: 60 }),
              delta: fc.integer({ min: 1, max: 7 }),
            }),
            { minLength: 10, maxLength: 14 },
          ),
          async (steps) => {
            reach.beginHistory();
            const harness = new Harness("strict", "memory", 32, undefined, {
              merges: { mode: "auto", fanIn: 2 },
            });
            const core = new StorageCore(32, undefined, harness);
            await core.open();
            try {
              await core.execute(
                "CREATE TABLE t (id INT PRIMARY KEY, u INT UNIQUE, v INT NOT NULL, tag TEXT NOT NULL)",
              );
              await core.execute("CREATE INDEX t_v ON t(v)");

              const model = new Map<number, { u: number; v: number; tag: string }>();
              let nextUnique = 10_000;
              const checkOracle = async () => {
                const tableId = need(harness.path.catalog.tableByName("t")?.id, "t");
                const pin = harness.path.pin();
                try {
                  const got = (await rowsOf(pin, tableId))
                    .map((r) => [Number(r[0]), Number(r[1]), Number(r[2]), String(r[3])])
                    .sort((a, b) => Number(a[0]) - Number(b[0]));
                  const want = [...model.entries()]
                    .sort(([a], [b]) => a - b)
                    .map(([id, r]) => [id, r.u, r.v, r.tag]);
                  expect(got).toEqual(want);
                } finally {
                  pin.release();
                }
              };

              await withAlwaysDueClock(async () => {
                // Seed > 256 rows so #suspect yields in bulk insert and flush/merge kick off.
                await core.execute(
                  "INSERT INTO t SELECT i, i * 10, i % 13, 'init_' || i FROM generate_series(1, 270) g(i)",
                );
                for (let i = 1; i <= 270; i++) {
                  model.set(i, { u: i * 10, v: i % 13, tag: `init_${String(i)}` });
                }
                reach.reach("forced-yield bulk insert with concurrent flush and merge");

                for (const step of steps) {
                  if (step.op === "bulkInsert") {
                    const from = 1000 + step.base * 10;
                    const to = from + step.span;
                    const vals: string[] = [];
                    for (let id = from; id <= to; id++) {
                      if (model.has(id)) continue;
                      const u = nextUnique++;
                      const v = (id + step.delta) % 19;
                      const tag = `ins_${String(id)}`;
                      vals.push(`(${String(id)}, ${String(u)}, ${String(v)}, '${tag}')`);
                      model.set(id, { u, v, tag });
                    }
                    if (vals.length > 0) {
                      await core.execute(`INSERT INTO t VALUES ${vals.join(",")}`);
                    }
                  } else if (step.op === "updateRange") {
                    const lo = step.base;
                    const hi = step.base + step.span;
                    await core.execute(
                      `UPDATE t SET v = v + ${String(step.delta)}, tag = 'upd_' || id WHERE id BETWEEN ${String(lo)} AND ${String(hi)}`,
                    );
                    for (const [id, row] of model) {
                      if (id >= lo && id <= hi) {
                        row.v += step.delta;
                        row.tag = `upd_${String(id)}`;
                      }
                    }
                    reach.reach(
                      "forced-yield update and delete across flushed groups and memtables",
                    );
                  } else if (step.op === "deleteMod") {
                    const mod = 5 + (step.delta % 5);
                    const rem = step.base % mod;
                    await core.execute(
                      `DELETE FROM t WHERE id % ${String(mod)} = ${String(rem)} AND id > 100`,
                    );
                    for (const id of [...model.keys()]) {
                      if (id % mod === rem && id > 100) model.delete(id);
                    }
                    reach.reach(
                      "forced-yield update and delete across flushed groups and memtables",
                    );
                  } else if (step.op === "upsertMulti") {
                    const from = step.base;
                    const to = step.base + Math.min(step.span, 40);
                    const vals: string[] = [];
                    for (let id = from; id <= to; id++) {
                      const u = nextUnique++;
                      const v = step.delta;
                      const tag = `upm_${String(id)}`;
                      vals.push(`(${String(id)}, ${String(u)}, ${String(v)}, '${tag}')`);
                      const existing = model.get(id);
                      if (existing !== undefined) {
                        existing.v += v;
                        existing.tag = tag;
                      } else {
                        model.set(id, { u, v, tag });
                      }
                    }
                    await core.execute(
                      `INSERT INTO t VALUES ${vals.join(",")} ON CONFLICT (id) DO UPDATE SET v = t.v + excluded.v, tag = excluded.tag`,
                    );
                    reach.reach("forced-yield upsert with 1-row and multi-row conflict paths");
                  } else if (step.op === "upsertSingle") {
                    const id = step.base;
                    const u = nextUnique++;
                    const tag = `ups_${String(id)}`;
                    await core.execute(
                      `INSERT INTO t VALUES (${String(id)}, ${String(u)}, ${String(step.delta)}, '${tag}') ON CONFLICT (id) DO UPDATE SET v = t.v + excluded.v, tag = excluded.tag`,
                    );
                    const existing = model.get(id);
                    if (existing !== undefined) {
                      existing.v += step.delta;
                      existing.tag = tag;
                    } else {
                      model.set(id, { u, v: step.delta, tag });
                    }
                    reach.reach("forced-yield upsert with 1-row and multi-row conflict paths");
                  } else if (step.op === "abortMidInsert") {
                    const ac = new AbortController();
                    const tx = await harness.path.begin({ signal: ac.signal });
                    const stmt = tx.statement({ rules, signal: ac.signal });
                    const bigIds = Array.from({ length: 320 }, (_, i) => 900_000 + i);
                    const bigUs = bigIds.map((id) => 9_000_000 + id);
                    const bigVs = bigIds.map((id) => id % 7);
                    const bigTags = bigIds.map((id) => `ab_${String(id)}`);
                    const insertPromise = stmt
                      .table(need(harness.path.catalog.tableByName("t")?.id, "t"))
                      .insert(batch(ints(bigIds), ints(bigUs), ints(bigVs), texts(bigTags)), null);
                    setImmediate(() => {
                      ac.abort(new Error("aborted at yield"));
                    });
                    let aborted = false;
                    try {
                      await insertPromise;
                      await stmt.end();
                      tx.rollback();
                    } catch {
                      aborted = true;
                      tx.rollback();
                    }
                    if (aborted) reach.reach("forced-yield mid-statement abort");
                  } else if (step.op === "savepointRollback") {
                    const tx = await harness.path.begin();
                    try {
                      const tableId = need(harness.path.catalog.tableByName("t")?.id, "t");
                      const sp = tx.savepoint();
                      const s = tx.statement({ rules });
                      const tmpIds = Array.from({ length: 64 }, (_, i) => 800_000 + i);
                      await s
                        .table(tableId)
                        .insert(
                          batch(
                            ints(tmpIds),
                            ints(tmpIds.map((id) => 8_000_000 + id)),
                            ints(tmpIds.map(() => 1)),
                            texts(tmpIds.map(() => "sp")),
                          ),
                          null,
                        );
                      await s.end();
                      tx.rollbackTo(sp);
                      const receipt = await tx.commit(null);
                      await receipt.durable;
                      reach.reach("forced-yield savepoint and transaction rollback");
                    } catch (error) {
                      tx.rollback();
                      throw error;
                    }
                  } else {
                    const tx = await harness.path.begin();
                    const tableId = need(harness.path.catalog.tableByName("t")?.id, "t");
                    const s = tx.statement({ rules });
                    const tmpIds = Array.from({ length: 64 }, (_, i) => 700_000 + i);
                    await s
                      .table(tableId)
                      .insert(
                        batch(
                          ints(tmpIds),
                          ints(tmpIds.map((id) => 7_000_000 + id)),
                          ints(tmpIds.map(() => 2)),
                          texts(tmpIds.map(() => "rb")),
                        ),
                        null,
                      );
                    await s.end();
                    tx.rollback();
                    reach.reach("forced-yield savepoint and transaction rollback");
                  }
                }
              });

              await harness.path.quiesce();
              await checkOracle();
            } finally {
              await core.close();
            }
          },
        ),
        { seed, numRuns: 2 },
      );
    }
  }, 60_000);
});
