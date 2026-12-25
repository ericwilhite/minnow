/** Write-path operations slice onto the shared task clock so bulk DML does not starve other work. */
import { afterAll, describe, expect, it } from "vitest";
import { createReach, WRITE_TASK_SLICING_REACH } from "../../testing/reach.js";
import { ConflictKind, type ConflictOutput } from "../access/modify.js";
import { TransactionStateError } from "../access/write-path.js";
import { SimDisk } from "../storage/sim-disk.js";
import { taskClock, withAlwaysDueClock } from "../task.js";
import type { TransactionImpl } from "./transaction.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  rowsOf,
  rules,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";
import { rowLocator } from "./view.js";

const reach = createReach("write-task-slicing", WRITE_TASK_SLICING_REACH);

function need<T>(value: T | null | undefined, label: string): T {
  if (value === null || value === undefined) throw new Error(`Missing ${label}`);
  return value;
}

describe("write-path task slicing on the shared task clock", () => {
  afterAll(() => {
    reach.assertReached();
  });

  it("yields on withAlwaysDueClock across insert, update, delete, and conflicts", async () => {
    const harness = new Harness("relaxed", "memory", 16);
    const path = await harness.open();
    try {
      let t = 0;
      await autocommit(path, async (s) => {
        t = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", TEXT, false)]),
            })
          ).id,
          "table id",
        );
      });
      const vCol = need(path.catalog.table(t)?.columns[1]?.id, "v column");

      await withAlwaysDueClock(async () => {
        // 1) insert yields and advances taskClock.epoch
        const beforeInsert = taskClock.epoch;
        await autocommit(path, async (s) => {
          const ids = Array.from({ length: 48 }, (_, i) => i + 1);
          const vals = ids.map((id) => `v_${String(id)}`);
          await s.table(t).insert(batch(ints(ids), texts(vals)), null);
        });
        expect(taskClock.epoch).toBeGreaterThan(beforeInsert);

        // 2) conflicts yields and advances taskClock.epoch
        const beforeConflicts = taskClock.epoch;
        const txC = await path.begin();
        const stmtC = txC.statement({ rules });
        const out: ConflictOutput = {
          kinds: new Uint8Array(80),
          locators: new Float64Array(80),
          earlier: new Int32Array(80),
          indexIds: new Int32Array(80),
        };
        const cIds = Array.from({ length: 80 }, (_, i) => i + 1);
        const cVals = cIds.map((id) => `c_${String(id)}`);
        await stmtC.table(t).conflicts(batch(ints(cIds), texts(cVals)), [], out);
        expect(out.kinds[0]).toBe(ConflictKind.existing);
        expect(out.kinds[60]).toBe(ConflictKind.none);
        expect(taskClock.epoch).toBeGreaterThan(beforeConflicts);
        await stmtC.end();
        txC.rollback();

        // 3) update yields and advances taskClock.epoch
        const beforeUpdate = taskClock.epoch;
        const viewForUpdate = need(path.state().tables.get(t), "table view for update");
        const firstRowId = need(viewForUpdate.memtables[0]?.firstRowId, "firstRowId");
        await autocommit(path, async (s) => {
          const locs = Array.from({ length: 48 }, (_, i) =>
            rowLocator(viewForUpdate, firstRowId + i),
          );
          const nextVals = Array.from({ length: 48 }, (_, i) => `u_${String(i + 1)}`);
          await s
            .table(t, { assigned: [vCol] })
            .update(batch(locators(locs, t), texts(nextVals)), null);
        });
        expect(taskClock.epoch).toBeGreaterThan(beforeUpdate);

        // 4) delete yields and advances taskClock.epoch (updated rows sit at firstRowId + 48)
        const beforeDelete = taskClock.epoch;
        const viewForDelete = need(path.state().tables.get(t), "table view for delete");
        const delRowId = firstRowId + 48;
        await autocommit(path, async (s) => {
          const locs = Array.from({ length: 24 }, (_, i) =>
            rowLocator(viewForDelete, delRowId + i),
          );
          await s.table(t).delete(batch(locators(locs, t)), null);
        });
        expect(taskClock.epoch).toBeGreaterThan(beforeDelete);
      });

      const pin = path.pin();
      try {
        const remaining = await rowsOf(pin, t);
        expect(remaining).toHaveLength(24);
        expect(remaining[0]?.[1]).toBe("u_25");
      } finally {
        pin.release();
      }
    } finally {
      await harness.close();
    }
  });

  it("enforces UNIQUE checks at and past the #suspect yield boundary under withAlwaysDueClock", async () => {
    // Kills both mutants in write/transaction.ts #suspect:
    //  - run(entry + 1) after yield (skips entry 256 -> commits duplicate in UNIQUE index)
    //  - returning early at the yield (skips entries >= 256 -> commits duplicate at entry 270)
    const harness = new Harness("strict", "memory", 1024);
    const path = await harness.open();
    try {
      let t = 0;
      await autocommit(path, async (s) => {
        t = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("u", INT, false)]),
            })
          ).id,
          "table id",
        );
      });
      const uCol = need(path.catalog.table(t)?.columns[1]?.id, "u column");
      await autocommit(path, (s) =>
        s.changeCatalog({
          kind: "createIndex",
          index: {
            tableId: t,
            name: "t_u_uniq",
            columnIds: [uCol],
            unique: true,
            role: "secondary",
          },
        }),
      );
      // Seed one committed row holding u = 999_999 so entry 256 / 270 is the ONLY batch entry
      // colliding with it (entries 0..255 are all distinct from 999_999).
      await autocommit(path, async (s) => {
        await s.table(t).insert(batch(ints([1]), ints([999_999])), null);
      });

      await withAlwaysDueClock(async () => {
        for (const dupAt of [64, 256, 270] as const) {
          reach.beginHistory();
          const ids = Array.from({ length: 300 }, (_, i) => 1000 + dupAt * 1000 + i);
          const us = Array.from({ length: 300 }, (_, i) =>
            i === dupAt ? 999_999 : 1000 + dupAt * 1000 + i,
          );
          const beforeEpoch = taskClock.epoch;
          await expect(
            autocommit(path, async (s) => {
              await s.table(t).insert(batch(ints(ids), ints(us)), null);
            }),
          ).rejects.toMatchObject({ sqlState: "23505" });
          expect(taskClock.epoch).toBeGreaterThan(beforeEpoch);
          if (dupAt === 256) reach.reach("unique violation at exact suspect yield boundary");
          else if (dupAt === 270) reach.reach("unique violation past suspect yield boundary");
        }
      });

      const pin = path.pin();
      try {
        expect(await rowsOf(pin, t)).toEqual([[1, 999_999]]);
      } finally {
        pin.release();
      }
    } finally {
      await harness.close();
    }
  });

  it("refuses to stage a memtable holding a non-uniform delta undo entry", async () => {
    // Kills the "always uniform" mutant in BOTH places:
    //  - write/engine.ts #ownPutsOrOthers returning true unconditionally
    //  - write/transaction.ts #putValidKeys setting uniformOwn = true unconditionally
    // Commit 16 rows (memtableRows = 16) and compact so committed rows sit in a durable group
    // (rowIds 1..16). In a new transaction at catalog epoch 0: insert 4 uncommitted rows into a
    // fresh live memtable (committedRows === 0, rowIds 17..20), then record ONE delta undo entry
    // via TableWriterImpl.putKeys mixing a foreign rowId (1, own=false) and an own rowId (17,
    // own=true) in the same memtable at epoch 0. Freezing targetMemtable and inserting more rows
    // triggers #stageCandidates -> #stageable -> #ownPutsOrOthers, which MUST reject staging
    // (targetMemtable.staged === null), and rolling back to the savepoint must restore clean state.
    reach.beginHistory();
    const harness = new Harness("strict", "memory", 16);
    const path = await harness.open();
    try {
      let t = 0;
      await autocommit(path, async (s) => {
        t = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", INT, false)]),
            })
          ).id,
          "table id",
        );
      });
      const vCol = need(path.catalog.table(t)?.columns[1]?.id, "v column");
      await autocommit(path, (s) =>
        s.changeCatalog({
          kind: "createIndex",
          index: {
            tableId: t,
            name: "t_v_idx",
            columnIds: [vCol],
            unique: false,
            role: "secondary",
          },
        }),
      );
      const vIdx = need(
        path.catalog.table(t)?.indexes.find((idx) => idx.name === "t_v_idx"),
        "t_v_idx",
      );
      await autocommit(path, async (s) => {
        const ids = Array.from({ length: 16 }, (_, i) => i + 1);
        await s.table(t).insert(batch(ints(ids), ints(ids.map((id) => id * 10))), null);
      });
      await path.compact();
      expect(path.state().tables.get(t)?.memtables.length ?? 0).toBe(0);
      const committedRowId = need(path.state().tables.get(t)?.groups.firstRowId(0), "group rowId");

      await withAlwaysDueClock(async () => {
        const tx = await path.begin();
        try {
          const s1 = tx.statement({ rules });
          await s1.table(t).insert(batch(ints([17, 18, 19, 20]), ints([170, 180, 190, 200])), null);
          const targetMemtable = need(
            path.state().tables.get(t)?.memtables.at(-1),
            "uncommitted live memtable",
          );
          expect(targetMemtable.rowCount).toBe(4);
          await s1.end();

          const sp = tx.savepoint();
          const s2 = tx.statement({ rules });
          const writer = s2.table(t);
          // One delta undo entry mixing foreign rowId (own=false) and own rowId (own=true)
          // inside targetMemtable at the same catalog epoch (0).
          await writer.putKeys(
            [vIdx],
            [ints([1, 17]), ints([10, 170])],
            null,
            [committedRowId, targetMemtable.firstRowId],
            targetMemtable,
          );
          await s2.end();

          // Insert enough rows to freeze targetMemtable, then admit one more batch so
          // #admitRows invokes #stageCandidates -> #stageable -> #ownPutsOrOthers on the frozen memtable.
          const s3 = tx.statement({ rules });
          const moreIds = Array.from({ length: 40 }, (_, i) => 100 + i);
          const moreVs = moreIds.map((id) => id * 10);
          await s3.table(t).insert(batch(ints(moreIds), ints(moreVs)), null);
          await s3.end();
          const s4 = tx.statement({ rules });
          await s4.table(t).insert(batch(ints([999]), ints([9990])), null);
          await s4.end();

          // targetMemtable MUST NOT have been staged because its delta undo entry mixes
          // foreign puts (committedRowId) and own puts (targetMemtable.firstRowId).
          expect(targetMemtable.staged).toBeNull();
          reach.reach("non-uniform backfill delta rejected from staging");

          tx.rollbackTo(sp);
          const receipt = await tx.commit(null);
          await receipt.durable;
        } catch (error) {
          tx.rollback();
          throw error;
        }
      });

      const pin = path.pin();
      try {
        const expected = Array.from({ length: 20 }, (_, i) => [i + 1, (i + 1) * 10]);
        expect(await rowsOf(pin, t)).toEqual(expected);
      } finally {
        pin.release();
      }
    } finally {
      await harness.close();
    }
  });

  it("preserves exact conflict, mark-byte, slab-copy, and short-key packing paths (9daa1c696)", async () => {
    const harness = new Harness("strict", "memory", 64);
    const path = await harness.open();
    try {
      let t = 0;
      await autocommit(path, async (s) => {
        t = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [
                column("id", INT, false),
                column("k", TEXT, true),
                column("v", TEXT, false),
              ]),
            })
          ).id,
          "table id",
        );
      });
      const kCol = need(path.catalog.table(t)?.columns[1]?.id, "k column");
      const vCol = need(path.catalog.table(t)?.columns[2]?.id, "v column");
      await autocommit(path, (s) =>
        s.changeCatalog({
          kind: "createIndex",
          index: {
            tableId: t,
            name: "t_k_uniq",
            columnIds: [kCol],
            unique: true,
            role: "secondary",
          },
        }),
      );
      // Seed committed rows spanning a flushed group + frozen/live memtables for #markBytes tests.
      await autocommit(path, async (s) => {
        const ids = Array.from({ length: 80 }, (_, i) => i + 1);
        const ks = ids.map((id) => (id === 1 ? "" : id === 2 ? "a" : `seed_${String(id)}`));
        const vs = ids.map((id) => `init_${String(id)}`);
        await s.table(t).insert(batch(ints(ids), texts(ks), texts(vs)), null);
      });
      await path.compact();
      await autocommit(path, async (s) => {
        const ids = Array.from({ length: 80 }, (_, i) => 81 + i);
        const ks = ids.map((id) => `mem_${String(id)}`);
        const vs = ids.map((id) => `init_${String(id)}`);
        await s.table(t).insert(batch(ints(ids), texts(ks), texts(vs)), null);
      });

      const tx = await path.begin();
      try {
        const stmt = tx.statement({ rules });
        // Insert one uncommitted row so we also observe ConflictKind.statement.
        await stmt.table(t).insert(batch(ints([500]), texts(["stmt_k"]), texts(["sv"])), null);

        // 1a) Single-row conflicts() fast path: existing, statement, and none.
        for (const [id, k, expectedKind] of [
          [1, "fresh1", ConflictKind.existing],
          [500, "fresh2", ConflictKind.statement],
          [999, "fresh3", ConflictKind.none],
        ] as const) {
          const out1: ConflictOutput = {
            kinds: new Uint8Array(1),
            locators: new Float64Array(1),
            earlier: new Int32Array(1),
            indexIds: new Int32Array(1),
          };
          await stmt.table(t).conflicts(batch(ints([id]), texts([k]), texts(["x"])), [], out1);
          expect(out1.kinds[0]).toBe(expectedKind);
        }

        // 1b) Multi-row (>512 rows, spanning multiple encode slabs) conflicts() covering:
        //     - short keys <= 6 encoded bytes: "" (2B), "\u0001" (3B), "\u0001\u0001" (4B), "abcd" (6B)
        //     - long keys >= 7 encoded bytes: "abcde" (7B)
        //     - NULLs (must NOT collide with each other)
        //     - batch duplicates, existing duplicates, and statement duplicates
        const batchIds: number[] = [];
        const batchKs: Array<string | null> = [];
        const batchVs: string[] = [];
        const special: Array<[number, string | null]> = [
          [10_000, "\u0001"],
          [10_001, "\u0001\u0001"],
          [10_002, "\u0001"],
          [10_003, "abcd"],
          [10_004, "abcd"],
          [10_005, "abcde"],
          [10_006, "abcde"],
          [10_007, null],
          [10_008, null],
          [1, "unique_for_existing_id"],
          [500, "unique_for_stmt_id"],
          [10_009, ""],
          [10_010, "stmt_k"],
        ];
        for (const [id, k] of special) {
          batchIds.push(id);
          batchKs.push(k);
          batchVs.push("sp");
        }
        // Pad past 600 rows so #encode crosses multiple slabs and tests single-slab copy.
        for (let i = 0; i < 600; i++) {
          batchIds.push(20_000 + i);
          batchKs.push(i === 550 ? "abcde" : `slab_key_${String(i)}`);
          batchVs.push(`v_${String(i)}`);
        }
        const total = batchIds.length;
        const outN: ConflictOutput = {
          kinds: new Uint8Array(total),
          locators: new Float64Array(total),
          earlier: new Int32Array(total),
          indexIds: new Int32Array(total),
        };
        await withAlwaysDueClock(async () => {
          await stmt
            .table(t)
            .conflicts(batch(ints(batchIds), texts(batchKs), texts(batchVs)), [], outN);
        });
        expect(outN.kinds[0]).toBe(ConflictKind.none);
        expect(outN.kinds[1]).toBe(ConflictKind.none);
        expect(outN.kinds[2]).toBe(ConflictKind.batch);
        expect(outN.earlier[2]).toBe(0);
        expect(outN.kinds[3]).toBe(ConflictKind.none);
        expect(outN.kinds[4]).toBe(ConflictKind.batch);
        expect(outN.earlier[4]).toBe(3);
        expect(outN.kinds[5]).toBe(ConflictKind.none);
        expect(outN.kinds[6]).toBe(ConflictKind.batch);
        expect(outN.earlier[6]).toBe(5);
        expect(outN.kinds[7]).toBe(ConflictKind.none);
        expect(outN.kinds[8]).toBe(ConflictKind.none);
        expect(outN.kinds[9]).toBe(ConflictKind.existing);
        expect(outN.kinds[10]).toBe(ConflictKind.statement);
        expect(outN.kinds[11]).toBe(ConflictKind.existing);
        expect(outN.kinds[12]).toBe(ConflictKind.statement);
        expect(outN.kinds[13 + 550]).toBe(ConflictKind.batch);
        expect(outN.earlier[13 + 550]).toBe(5);
        await stmt.end();
        tx.rollback();
      } catch (error) {
        tx.rollback();
        throw error;
      }

      // 2) #markBytes 1-row, single-segment (flushed group), and multi-segment
      //    (spanning flushed group + frozen/live memtables) updates and deletes.
      await withAlwaysDueClock(async () => {
        const view1 = need(path.state().tables.get(t), "view1");
        const base = view1.groups.firstRowId(0);
        await autocommit(path, async (s) => {
          await s
            .table(t, { assigned: [vCol] })
            .update(batch(locators([rowLocator(view1, base)], t), texts(["one_row"])), null);
        });
        const view2 = need(path.state().tables.get(t), "view2");
        await autocommit(path, async (s) => {
          const rids = Array.from({ length: 10 }, (_, i) => base + i + 1);
          await s.table(t, { assigned: [vCol] }).update(
            batch(
              locators(
                rids.map((r) => rowLocator(view2, r)),
                t,
              ),
              texts(rids.map((_, i) => `seg_${String(i + 1)}`)),
            ),
            null,
          );
        });
        const view3 = need(path.state().tables.get(t), "view3");
        const multiRids = [20, 21, 22, 23, 24, 25, 80, 81, 82, 83, 84, 85, 145, 146].map(
          (offset) => base + offset,
        );
        await autocommit(path, async (s) => {
          await s.table(t).delete(
            batch(
              locators(
                multiRids.map((r) => rowLocator(view3, r)),
                t,
              ),
            ),
            null,
          );
        });
      });

      const pin = path.pin();
      try {
        const finalRows = await rowsOf(pin, t);
        expect(finalRows).toHaveLength(160 - 14);
        const byId = new Map(finalRows.map((r) => [Number(r[0]), String(r[2])]));
        expect(byId.get(1)).toBe("one_row");
        expect(byId.get(2)).toBe("seg_1");
        expect(byId.get(11)).toBe("seg_10");
        expect(byId.has(21)).toBe(false);
        expect(byId.has(81)).toBe(false);
      } finally {
        pin.release();
      }
    } finally {
      await harness.close();
    }
  });

  it("aborts conflicts() after a yield when the statement is rolled back (kills missing upsert yield guard)", async () => {
    const harness = new Harness("relaxed", "memory", 64);
    const path = await harness.open();
    try {
      let t = 0;
      await autocommit(path, async (s) => {
        t = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", TEXT, false)]),
            })
          ).id,
          "table id",
        );
      });
      await autocommit(path, async (s) => {
        const ids = Array.from({ length: 200 }, (_, i) => i + 1);
        await s
          .table(t)
          .insert(batch(ints(ids), texts(ids.map((id) => `v_${String(id)}`))), null);
      });

      await withAlwaysDueClock(async () => {
        const tx = await path.begin();
        const stmt = tx.statement({ rules });
        const ids = Array.from({ length: 300 }, (_, i) => i + 1);
        const vals = ids.map((id) => `u_${String(id)}`);
        const out: ConflictOutput = {
          kinds: new Uint8Array(300),
          locators: new Float64Array(300),
          earlier: new Int32Array(300),
          indexIds: new Int32Array(300),
        };
        const pending = Promise.resolve(
          stmt.table(t).conflicts(batch(ints(ids), texts(vals)), [], out),
        );
        // Wait until #decideConflicts has processed row 0..127 and yielded at k=127, then roll
        // back the statement so the guard on decide's resume is exercised directly.
        const triggerRollback = () => {
          if (out.kinds[0] !== 0) {
            stmt.rollback();
            return;
          }
          setImmediate(triggerRollback);
        };
        setImmediate(triggerRollback);
        await expect(pending).rejects.toThrow(TransactionStateError);
        tx.rollback();
      });
    } finally {
      await harness.close();
    }
  });

  it("aborts insert() after a yield when the statement is rolled back (kills missing insert yield guard)", async () => {
    const harness = new Harness("relaxed", "memory", 16);
    const path = await harness.open();
    try {
      let t = 0;
      await autocommit(path, async (s) => {
        t = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", INT, false)]),
            })
          ).id,
          "table id",
        );
      });

      await withAlwaysDueClock(async () => {
        const tx = (await path.begin()) as TransactionImpl;
        const stmt = tx.statement({ rules });
        const ids = Array.from({ length: 64 }, (_, i) => i + 1);
        const pending = Promise.resolve(
          stmt.table(t).insert(batch(ints(ids), ints(ids.map((id) => id * 3))), null),
        );
        // Wait until the first memtable has accepted rows and #insertRows has yielded, then roll
        // back the statement so the guard on #insertRows's resume is exercised directly.
        const triggerRollback = () => {
          if ((path.state().tables.get(t)?.memtables[0]?.rowCount ?? 0) > 0) {
            stmt.rollback();
            return;
          }
          setImmediate(triggerRollback);
        };
        setImmediate(triggerRollback);
        await expect(pending).rejects.toThrow(TransactionStateError);
        // No leaked rows or undo entries may be appended after stmt.rollback() ended the statement.
        expect(tx.undo.length).toBe(0);
        expect(
          (path.state().tables.get(t)?.memtables ?? []).every((m) => m.rowCount === 0),
        ).toBe(true);
        tx.rollback();
      });

      const pin = path.pin();
      try {
        expect(await rowsOf(pin, t)).toEqual([]);
      } finally {
        pin.release();
      }
    } finally {
      await harness.close();
    }
  });

  it("restores tableCatalogEpoch on savepoint rollback of CREATE INDEX so later writes still stage", async () => {
    const harness = new Harness("strict", "memory", 16);
    const path = await harness.open();
    try {
      let t = 0;
      await autocommit(path, async (s) => {
        t = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", INT, false)]),
            })
          ).id,
          "table id",
        );
      });
      const vCol = need(path.catalog.table(t)?.columns[1]?.id, "v column");
      await autocommit(path, async (s) => {
        const ids = Array.from({ length: 16 }, (_, i) => i + 1);
        await s.table(t).insert(batch(ints(ids), ints(ids)), null);
      });
      await path.compact();

      const tx = (await path.begin()) as TransactionImpl;
      try {
        const sp = tx.savepoint();
        const sDdl = tx.statement({ rules });
        await sDdl.changeCatalog({
          kind: "createIndex",
          index: {
            tableId: t,
            name: "t_v_temp",
            columnIds: [vCol],
            unique: false,
            role: "secondary",
          },
        });
        await sDdl.end();
        expect(tx.tableCatalogEpoch.get(t)).toBe(1);

        // Rolling back to the savepoint must decrement tableCatalogEpoch back to 0 (deleted).
        await tx.rollbackToAsync(sp);
        expect(tx.tableCatalogEpoch.get(t)).toBeUndefined();

        // Subsequent writes at epoch 0 must be eligible to stage immediately.
        const sIns = tx.statement({ rules });
        for (let b = 0; b < 4; b++) {
          const ids = Array.from({ length: 16 }, (_, i) => 100 + b * 16 + i);
          await sIns.table(t).insert(batch(ints(ids), ints(ids)), null);
        }
        await sIns.end();
        expect(path.maintenance.stages).toBeGreaterThan(0);
      } finally {
        await tx.rollbackAsync();
      }
    } finally {
      await harness.close();
    }
  });

  it("wakes a writer blocked on level-zero debt as soon as a merge step finishes (kills missing #notifyMergeStep)", async () => {
    const disk = new SimDisk();
    const seed = new Harness("relaxed", "sim", 4, disk, { merges: { mode: "off" } });
    let t = 0;
    {
      const path = await seed.open();
      await autocommit(path, async (s) => {
        t = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", INT, false)]),
            })
          ).id,
          "table id",
        );
      });
      // Build 6 L0 runs by committing 6 separate full memtables with merges off.
      for (let b = 0; b < 6; b++) {
        const ids = Array.from({ length: 4 }, (_, i) => b * 10 + i + 1);
        await autocommit(path, async (s) => {
          await s.table(t).insert(batch(ints(ids), ints(ids)), null);
        });
        await path.quiesce();
      }
      expect(path.state().tables.get(t)?.runs.values().next().value?.length ?? 0).toBeGreaterThanOrEqual(
        5,
      );
      await seed.close();
    }

    let pauseOnce = true;
    let mergePaused!: () => void;
    const paused = new Promise<void>((resolve) => {
      mergePaused = resolve;
    });
    let releaseMerge!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseMerge = resolve;
    });

    const harness = new Harness("relaxed", "sim", 4, disk, {
      merges: { mode: "auto", fanIn: 2, stallRuns: 4 },
      rootSelectionBoundary: async (phase, kind) => {
        if (phase === "before" && kind === "merge" && pauseOnce) {
          pauseOnce = false;
          mergePaused();
          await gate;
        }
      },
    });
    const path = await harness.open();
    try {
      await paused;
      // Now #mergeLoop is active and L0 runs >= stallRuns (4): begin() awaits #waitMergeStep().
      const beginPromise = path.begin();
      await new Promise((r) => setTimeout(r, 20));
      releaseMerge();
      const tx = await Promise.race([
        beginPromise,
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error("merge waiter was not woken after merge step")), 2000),
        ),
      ]);
      tx.rollback();
    } finally {
      releaseMerge();
      await harness.close();
    }
  });

  it("rollbackAsync and rollbackToAsync yield on taskClock and cooperate safely with concurrent sync rollback", async () => {
    const harness = new Harness("strict", "memory", 128);
    const path = await harness.open();
    try {
      let t = 0;
      await autocommit(path, async (s) => {
        t = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", INT, false)]),
            })
          ).id,
          "table id",
        );
      });
      const vCol = need(path.catalog.table(t)?.columns[1]?.id, "v column");
      await autocommit(path, async (s) => {
        const ids = Array.from({ length: 400 }, (_, i) => i + 1);
        await s.table(t).insert(batch(ints(ids), ints(ids)), null);
      });

      await withAlwaysDueClock(async () => {
        // 1. rollbackToAsync yields and restores exact pre-savepoint state.
        const tx1 = (await path.begin()) as TransactionImpl;
        const sp = tx1.savepoint();
        const s1 = tx1.statement({ rules });
        const ids1 = Array.from({ length: 400 }, (_, i) => 1000 + i);
        await s1.table(t).insert(batch(ints(ids1), ints(ids1)), null);
        await s1.end();
        const beforeSp = taskClock.epoch;
        await tx1.rollbackToAsync(sp);
        expect(taskClock.epoch).toBeGreaterThan(beforeSp);
        expect(tx1.undo.length).toBe(0);
        await tx1.rollbackAsync();

        // 2. rollbackAsync yields AND handles concurrent sync rollback() cleanly without double-undo.
        const tx2 = (await path.begin()) as TransactionImpl;
        const s2 = tx2.statement({ rules });
        const view = need(path.state().tables.get(t), "view");
        const firstRowId = need(view.memtables[0]?.firstRowId, "firstRowId");
        const locs = Array.from({ length: 128 }, (_, i) => rowLocator(view, firstRowId + i));
        await s2
          .table(t, { assigned: [vCol] })
          .update(batch(locators(locs, t), ints(Array.from({ length: 128 }, () => 999))), null);
        await s2.end();
        const beforeRb = taskClock.epoch;
        const rbPromise = tx2.rollbackAsync();
        setImmediate(() => {
          tx2.rollback();
        });
        await rbPromise;
        expect(taskClock.epoch).toBeGreaterThanOrEqual(beforeRb);
        expect(tx2.state).toBe("rolledBack");
      });

      const pin = path.pin();
      try {
        const rows = await rowsOf(pin, t);
        expect(rows).toHaveLength(400);
        expect(rows[0]).toEqual([1, 1]);
      } finally {
        pin.release();
      }
      const integrity = await path.checkIntegrity();
      expect(integrity.ok, integrity.issues.join("; ")).toBe(true);
    } finally {
      await harness.close();
    }
  });
});
