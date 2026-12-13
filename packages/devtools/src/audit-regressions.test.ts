import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { isEditableTarget, resolveTarget } from "./target.js";

describe("devtools P2 audit regressions", () => {
  it("lazily populates primaryKeys on updateBatch and executes PK edits atomically", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)");
      await db.execute("INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c')");
      const target = resolveTarget(db);
      expect(isEditableTarget(target)).toBe(true);
      if (!isEditableTarget(target)) return;

      // Call updateBatch WITHOUT calling listTables() first.
      const res = await target.updateBatch("items", {
        keys: [1],
        changes: { name: ["a-updated"] },
      });
      expect(res.updatedRowCount).toBe(1);

      // Multi-row PK edit where the second row collides with existing PK 3 must roll back the first!
      await expect(
        target.updateBatch("items", {
          keys: [1, 2],
          changes: { id: [10, 3] },
        }),
      ).rejects.toThrow();

      const after = await db.query("SELECT id, name FROM items ORDER BY id");
      expect(after.rows()).toEqual([
        { id: 1, name: "a-updated" },
        { id: 2, name: "b" },
        { id: 3, name: "c" },
      ]);
    } finally {
      await db.close();
    }
  });
});
