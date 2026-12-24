/** Write-path operations slice onto the shared task clock so bulk DML does not starve other work. */
import { describe, expect, it, vi } from "vitest";
import { ConflictKind, type ConflictOutput } from "../access/modify.js";
import { taskClock } from "../task.js";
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

function need<T>(value: T | null | undefined, label: string): T {
  if (value === null || value === undefined) throw new Error(`Missing ${label}`);
  return value;
}

describe("write-path task slicing on the shared task clock", () => {
  it("yields on taskClock.due() across insert, update, delete, and conflicts", async () => {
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

      // Force taskClock.due() to report true so slicing is deterministic and independent of wall clock.
      const due = vi.spyOn(taskClock, "due").mockReturnValue(true);
      try {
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
      } finally {
        due.mockRestore();
      }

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
});
