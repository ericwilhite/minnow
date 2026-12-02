/**
 * Every held release reports what it returns. A release the write path holds for older readers
 * (write/state.ts `ReaderRegistry.holdUntilOlderClose`: a flush's memtables and published pin, a
 * staged writer's memtables and staging pins, a rollback's memtables, a dropped table's state, a
 * merge's inputs) states its bytes, and an older reader's `exclusiveBytes` adds those it alone
 * keeps: a statement waiting for memory counts them among its own holdings (GOVERNOR-WAIT-POLICY
 * point 5). Law: what the reader is told it keeps is what closing it returns, no less (#82 round 6
 * review, P1: a flush left out its memtables' staging pins, 338 B each, and a phase that could
 * never fit waited on them) and no more (P2: a rollback reported each staged memtable twice, 894 B
 * a memtable over).
 *
 * For each scenario, one reader older than the release is the only one left; closing it must
 * return, in the writer's actual allocations, exactly what it reported.
 */
import { expect, it } from "vitest";
import { batch, ints, rules } from "../write/test-support.js";
import { StorageCore } from "./storage-core.js";

type Scenario =
  | "flush"
  | "two flushes"
  | "drop after flush"
  | "staged commit"
  | "staged rollback"
  | "statement rollback"
  | "merge";

const CASES: Array<[Scenario, number]> = [
  ["flush", 1],
  ["two flushes", 1],
  ["drop after flush", 1],
  ["staged commit", 1],
  ["staged commit", 6],
  ["staged rollback", 1],
  ["staged rollback", 6],
  ["staged rollback", 14],
  ["statement rollback", 3],
  ["merge", 4],
];

it.each(CASES)(
  "%s (%i): an older reader's release returns what it reported",
  async (scenario, n) => {
    const core = await new StorageCore(8, { merges: { mode: "manual", fanIn: 2 } }).open();
    const path = core.harness.path;
    let reader: ReturnType<typeof path.pin> | undefined;
    try {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v INT)");
      await core.execute("CREATE INDEX t_v ON t(v)");
      const id = path.catalog.tableByName("t")?.id;
      if (id === undefined) throw new Error("table t");
      const rows = (block: number) => Array.from({ length: 8 }, (_, i) => 1000 + 8 * block + i);
      const flush = async () => {
        await path.recycleLog();
        await path.quiesce();
      };
      const stage = async (blocks: number) => {
        const tx = await path.begin();
        for (let b = 0; b < blocks; b++) {
          const statement = tx.statement({ rules });
          const keys = rows(b);
          await statement.table(id).insert(batch(ints(keys), ints(keys)), null);
          await statement.end();
        }
        return tx;
      };
      await core.writeBatch(
        "insertBatch",
        "t",
        Array.from({ length: 4 }, (_, i) => ({ id: i, v: i })),
      );
      switch (scenario) {
        case "flush":
        case "two flushes":
        case "drop after flush":
          reader = path.pin();
          await flush();
          if (scenario === "two flushes") {
            await core.writeBatch("insertBatch", "t", [{ id: 99, v: 99 }]);
            await flush();
          }
          if (scenario === "drop after flush") {
            await core.execute("DROP TABLE t");
            await path.quiesce();
          }
          break;
        case "staged commit": {
          reader = path.pin();
          const tx = await stage(n);
          try {
            const receipt = await tx.commit(null);
            await receipt.durable;
          } finally {
            tx.rollback();
          }
          await flush();
          break;
        }
        case "staged rollback": {
          const tx = await stage(n);
          reader = path.pin();
          tx.rollback();
          await path.quiesce();
          break;
        }
        case "statement rollback": {
          // Each statement's memtable is undone with it (`undoFreeze`); the transaction then ends.
          const tx = await path.begin();
          try {
            for (let b = 0; b < n; b++) {
              const statement = tx.statement({ rules });
              const keys = rows(b);
              await statement.table(id).insert(batch(ints(keys), ints(keys)), null);
              if (b === 0) reader = path.pin();
              statement.rollback();
            }
          } finally {
            tx.rollback();
          }
          await path.quiesce();
          break;
        }
        case "merge":
          for (let b = 0; b < n; b++) {
            await core.writeBatch(
              "insertBatch",
              "t",
              rows(b).map((key) => ({ id: key, v: key })),
            );
            await flush();
          }
          // The inputs' run readers are resident once an index read loads them.
          for (let b = 0; b < n; b++)
            await core.execute(`SELECT id FROM t WHERE v = ${String(rows(b)[3])}`);
          reader = path.pin();
          await path.runMaintenance();
          await path.quiesce();
          break;
      }
      if (reader === undefined) throw new Error("a reader");
      const grants = path.writerHoldings().grants;
      const allocated = () => grants.reduce((sum, grant) => sum + grant.allocated, 0);
      const reported = reader.blockedBytes();
      const before = allocated();
      reader.release();
      reader = undefined;
      expect(before - allocated(), `returned by the last older reader (${scenario})`).toBe(
        reported,
      );
      expect(reported, "something was held for it").toBeGreaterThan(0);
    } finally {
      reader?.release();
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  },
);
