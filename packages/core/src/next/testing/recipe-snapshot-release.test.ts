/**
 * A key read's recipe returns its lent memtable chunk whether the query closes it before or after
 * its snapshot is released. #82 round 3 review (P3): closing the snapshot first left a
 * 1,064,964 B loan lent until the recipe closed. Law: the snapshot's borrow contract in
 * access/snapshot.ts ("Pin lifetime and ownership": release ends every borrow of every table
 * snapshot taken from it), so `borrowedChunkBytes` is 0 right after the snapshot is released.
 */
import { expect, it } from "vitest";
import type { TableReadRecipe } from "../access/snapshot.js";
import type { Grant } from "../memory/governor.js";
import type { SnapshotImpl } from "../write/view.js";
import { StorageCore } from "./storage-core.js";

it.each(["point", "whole"])(
  "returns the %s recipe's lent chunk when its snapshot closes first",
  async (shape) => {
    const core = await new StorageCore(2).open();
    const { path, governor } = core.harness;
    let recipe: TableReadRecipe | null = null;
    let pin: SnapshotImpl | undefined;
    let bystander: SnapshotImpl | undefined;
    let grant: Grant | undefined;
    try {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY,v TEXT)");
      await core.writeBatch("insertBatch", "t", [{ id: 1, v: "x".repeat(1 << 20) }]);
      bystander = path.pin(); // Keep the publication live without borrowing the chunk.
      pin = path.pin();
      grant = await governor.admit({
        label: "reader",
        minimumBytes: 64 << 10,
        spillable: false,
      });
      const def = pin.catalog.tableByName("t");
      if (def === undefined) throw new Error("table t is missing");
      const table = pin.table(def.id, { budget: grant });
      recipe = table.prepareRead({
        budget: grant,
        ...(shape === "point" ? { locator: 0 } : {}),
      });
      expect(recipe).toBeTruthy();
      if (recipe === null) throw new Error("the table made no recipe");
      await core.writeBatch("insertBatch", "t", [
        { id: 2, v: "y" },
        { id: 3, v: "z" },
      ]);
      await path.quiesce();
      const active = path.stats().borrowedChunkBytes;
      expect(active).toBeGreaterThanOrEqual(1 << 20);
      pin.release();
      const afterSnapshot = path.stats().borrowedChunkBytes;
      recipe.close();
      const afterRecipe = path.stats().borrowedChunkBytes;
      expect(afterRecipe).toBe(0);
      expect(
        afterSnapshot,
        "write/view.ts: query close and snapshot close both release retention",
      ).toBe(0);
    } finally {
      recipe?.close();
      pin?.release();
      bystander?.release();
      grant?.close();
      await core.close();
      expect(governor.usedBytes).toBe(0);
    }
  },
);
