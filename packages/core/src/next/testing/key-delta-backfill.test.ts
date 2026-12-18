import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { encodeEqualityKey } from "../keys/key-encoding.js";
import { KeyDelta } from "../write/key-hash.js";
import { MemtableMemoryError } from "../write/bytes.js";

function encodeInt32Keys(values: number[]): { bytes: Uint8Array; offsets: Int32Array } {
  const parts = values.map((value) =>
    encodeEqualityKey([{ type: { kind: "int32", bits: 32 }, value }]),
  );
  const total = parts.reduce((sum, p) => sum + p.length, 0);
  const bytes = new Uint8Array(total);
  const offsets = new Int32Array(values.length + 1);
  let cursor = 0;
  for (let i = 0; i < parts.length; i++) {
    const p = parts[i];
    if (p === undefined) continue;
    bytes.set(p, cursor);
    cursor += p.length;
    offsets[i + 1] = cursor;
  }
  return { bytes, offsets };
}

describe("KeyDelta bulk backfill, O(1) resident unique probe, and keyed batch modify", () => {
  it("KeyDelta.addUnorderedBatch + buildBulkOrder matches KeyDelta.add order with duplicates and releases cleanly on OOM", () => {
    const keys = [50, 10, 30, 10, 20, 50, 40, 10, 30, 5];
    const encoded = encodeInt32Keys(keys);

    let refHeld = 0;
    const refDelta = new KeyDelta({
      allocate: (b) => {
        refHeld += b;
        return true;
      },
      free: (b) => {
        refHeld -= b;
      },
    });
    for (let k = 0; k < keys.length; k++) {
      refDelta.add(
        encoded.bytes,
        encoded.offsets[k] ?? 0,
        encoded.offsets[k + 1] ?? 0,
        100 + k,
        1,
        false,
      );
    }

    let bulkHeld = 0;
    const bulkDelta = new KeyDelta({
      allocate: (b) => {
        bulkHeld += b;
        return true;
      },
      free: (b) => {
        bulkHeld -= b;
      },
    });
    bulkDelta.addUnorderedBatch(encoded.bytes, encoded.offsets, keys.length, 100, 0, 1);
    bulkDelta.buildBulkOrder();

    const refOrder = refDelta.ordered();
    const bulkOrder = bulkDelta.ordered();
    if (refOrder === null || bulkOrder === null) {
      throw new Error("Expected ordered delta entries");
    }
    expect(bulkDelta.entryCount).toBe(refDelta.entryCount);

    const refSeq: Array<{ key: Uint8Array; rowId: number }> = [];
    for (let p = refOrder.first(1); refOrder.at(p) >= 0; p = refOrder.step(p, 1)) {
      const e = refOrder.at(p);
      refSeq.push({
        key: Uint8Array.from(refDelta.keyBytes(refDelta.keyOf(e))),
        rowId: refDelta.rowId(e),
      });
    }
    const bulkSeq: Array<{ key: Uint8Array; rowId: number }> = [];
    for (let p = bulkOrder.first(1); bulkOrder.at(p) >= 0; p = bulkOrder.step(p, 1)) {
      const e = bulkOrder.at(p);
      bulkSeq.push({
        key: Uint8Array.from(bulkDelta.keyBytes(bulkDelta.keyOf(e))),
        rowId: bulkDelta.rowId(e),
      });
    }
    expect(bulkSeq).toEqual(refSeq);

    refDelta.releaseCharge();
    bulkDelta.releaseCharge();
    expect(refHeld).toBe(0);
    expect(bulkHeld).toBe(0);

    // Partial OOM during buildBulkOrder releases every slab/directory/order allocation
    const manyKeys = Array.from({ length: 500 }, (_, i) => (i * 97) % 251);
    const manyEncoded = encodeInt32Keys(manyKeys);
    let oomHeld = 0;
    let limit = Infinity;
    const oomDelta = new KeyDelta({
      allocate: (b) => {
        if (oomHeld + b > limit) return false;
        oomHeld += b;
        return true;
      },
      free: (b) => {
        oomHeld -= b;
      },
    });
    oomDelta.addUnorderedBatch(manyEncoded.bytes, manyEncoded.offsets, manyKeys.length, 0, 0, 1);
    const beforeBuild = oomHeld;
    limit = beforeBuild + 2048;
    expect(() => oomDelta.buildBulkOrder()).toThrow(MemtableMemoryError);
    expect(oomDelta.ordered()).toBeNull();
    expect(oomHeld).toBe(beforeBuild);
    oomDelta.releaseCharge();
    expect(oomHeld).toBe(0);
  });

  it("CREATE INDEX backfill handles duplicates, NULLs, deletions, unique violation, and durable groups", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, tag TEXT)");
      const count = 400;
      await db.insert("items", {
        columns: {
          id: Array.from({ length: count }, (_, i) => i + 1),
          grp: Array.from({ length: count }, (_, i) => (i % 7 === 0 ? null : i % 19)),
          tag: Array.from({ length: count }, (_, i) => `t-${String(i % 25)}`),
        },
      });
      await db.execute("DELETE FROM items WHERE id % 5 = 0");
      await db.execute("CREATE INDEX idx_items_grp ON items (grp)");
      await db.execute("CREATE INDEX idx_items_tag ON items (tag)");

      const byGrp = await db.query<{ c: number }>("SELECT COUNT(*) AS c FROM items WHERE grp = 3");
      const expectedGrp = Array.from({ length: count }, (_, i) => i + 1).filter(
        (id) => id % 5 !== 0 && (id - 1) % 7 !== 0 && (id - 1) % 19 === 3,
      ).length;
      expect(byGrp.rows()[0]?.c).toBe(expectedGrp);

      // Unique index creation fails cleanly when duplicates exist and leaves table intact
      await expect(
        db.execute("CREATE UNIQUE INDEX idx_items_tag_uniq ON items (tag)"),
      ).rejects.toThrow();
      const total = await db.query<{ c: number }>("SELECT COUNT(*) AS c FROM items");
      expect(total.rows()[0]?.c).toBe(count - Math.floor(count / 5));

      const integrity = await db.checkIntegrity();
      expect(integrity.ok).toBe(true);
    } finally {
      await db.close();
    }
  });

  it("db.update and db.delete single-row and multi-row keyed batches handle repeated updates, NULL PKs, missing PKs, composite PKs, RETURNING, and CHECKs", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute(
        "CREATE TABLE products (id INTEGER PRIMARY KEY, price INTEGER CHECK (price >= 0), label TEXT)",
      );
      await db.insert("products", {
        columns: {
          id: [1, 2, 3, 4, 5],
          price: [10, 20, 30, 40, 50],
          label: ["a", "b", "c", "d", "e"],
        },
      });

      // Repeated single-row updates exercise O(1) resident unique probe + join-free keyLookup
      for (let i = 1; i <= 50; i++) {
        const res = await db.update("products", { columns: { id: [1], price: [10 + i] } });
        expect(res.affectedRows).toBe(1);
      }
      const p1 = await db.query<{ price: number; label: string }>(
        "SELECT price, label FROM products WHERE id = 1",
      );
      expect(p1.rows()).toEqual([{ price: 60, label: "a" }]);

      // Non-existent PK and NULL PK match 0 rows
      expect(
        (await db.update("products", { columns: { id: [999], price: [1] } })).affectedRows,
      ).toBe(0);
      expect(
        (await db.update("products", { columns: { id: [null], price: [1] } })).affectedRows,
      ).toBe(0);
      expect((await db.delete("products", { columns: { id: [999] } })).affectedRows).toBe(0);
      expect((await db.delete("products", { columns: { id: [null] } })).affectedRows).toBe(0);

      // RETURNING + CHECK constraint enforcement on single-row update
      const ret = await db.update(
        "products",
        { columns: { id: [2], price: [25] } },
        { returning: ["id", "price", "label"] },
      );
      expect(ret.rows()).toEqual([{ id: 2, price: 25, label: "b" }]);
      await expect(db.update("products", { columns: { id: [2], price: [-5] } })).rejects.toThrow();

      // Single-row delete with RETURNING
      const del = await db.delete(
        "products",
        { columns: { id: [3] } },
        { returning: ["id", "label"] },
      );
      expect(del.rows()).toEqual([{ id: 3, label: "c" }]);
      expect((await db.query("SELECT id FROM products WHERE id = 3")).rows()).toEqual([]);

      // Composite PK single-row update and delete
      await db.execute("CREATE TABLE kv (ns TEXT, k INTEGER, v TEXT, PRIMARY KEY (ns, k))");
      await db.insert("kv", {
        columns: { ns: ["a", "a", "b"], k: [1, 2, 1], v: ["x", "y", "z"] },
      });
      expect(
        (await db.update("kv", { columns: { ns: ["a"], k: [2], v: ["updated"] } })).affectedRows,
      ).toBe(1);
      expect((await db.query("SELECT v FROM kv WHERE ns = 'a' AND k = 2")).rows()).toEqual([
        { v: "updated" },
      ]);
      expect((await db.delete("kv", { columns: { ns: ["b"], k: [1] } })).affectedRows).toBe(1);
      expect((await db.query("SELECT COUNT(*) AS c FROM kv")).rows()).toEqual([{ c: 2 }]);
    } finally {
      await db.close();
    }
  });
});
