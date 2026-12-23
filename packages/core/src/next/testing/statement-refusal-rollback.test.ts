/**
 * A typed 53200 raised partway through a DELETE or UPDATE step, after one key change already
 * landed, still undoes the whole statement: the rows, their unique keys and later writes are as
 * if it never ran.
 *
 * Law: next/memory/README.md: a write path refusal is a typed 53200 before the step it refuses;
 * PostgreSQL: a failed statement leaves no partial effect. If a step cannot fit, refuse before the
 * work; a late refusal still must undo the statement.
 *
 * Runs through the storage core, so it lives in testing/ (write/ may not import it).
 */
import { expect, it, vi } from "vitest";
import { MemtableMemoryError } from "../write/bytes.js";
import { KeyDelta } from "../write/key-hash.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

for (const command of ["DELETE FROM t", "UPDATE t SET v = v + 100"])
  it(`rolls back a typed refusal partway through ${command}`, async () => {
    const core = await new StorageCore().open();
    try {
      await core.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT UNIQUE)");
      await core.execute("INSERT INTO t VALUES (1, 17), (2, 29), (3, 41)");
      // Let the first tombstone really change its delta, then refuse the next one before it
      // mutates. This forces the intra-step failure even when the whole step was admitted.
      // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
      const add = KeyDelta.prototype.add;
      let attempted = 0;
      const refusal = vi.spyOn(KeyDelta.prototype, "add").mockImplementation(function (
        this: KeyDelta,
        ...args: Parameters<typeof add>
      ) {
        if (args[5] && ++attempted === 2) throw new MemtableMemoryError(256);
        return add.apply(this, args);
      });
      // A batch of tombstones is refused at its second key too, with its first one added.
      // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
      const addBatch = KeyDelta.prototype.addBatch;
      const batchRefusal = vi.spyOn(KeyDelta.prototype, "addBatch").mockImplementation(function (
        this: KeyDelta,
        ...args: Parameters<typeof addBatch>
      ) {
        const [bytes, offsets, count, rowIds, rowOffset, seq, tombstone, skip] = args;
        const before = 2 - attempted;
        if (!tombstone || count < before) {
          if (tombstone) attempted += count;
          addBatch.apply(this, args);
          return;
        }
        addBatch.call(this, bytes, offsets, before - 1, rowIds, rowOffset, seq, tombstone, skip);
        attempted = 2;
        throw new MemtableMemoryError(256);
      });
      try {
        await expect(core.execute(command)).rejects.toMatchObject({
          name: "MemoryAdmissionError",
          sqlState: "53200",
        });
        expect(attempted).toBe(2);
      } finally {
        refusal.mockRestore();
        batchRefusal.mockRestore();
      }
      const rows = await core.execute("SELECT id, v FROM t ORDER BY id");
      if (!("batches" in rows)) throw new Error("Expected SELECT rows");
      expect(oracleRows(rows)).toEqual([
        { id: 1, v: 17 },
        { id: 2, v: 29 },
        { id: 3, v: 41 },
      ]);
      await expect(core.execute("INSERT INTO t VALUES (1, 99)")).rejects.toMatchObject({
        sqlState: "23505",
      });
      await core.execute("UPDATE t SET v = 12 WHERE id = 1");
      const later = await core.execute("SELECT v FROM t WHERE id = 1");
      if (!("batches" in later)) throw new Error("Expected SELECT rows");
      expect(oracleRows(later)).toEqual([{ v: 12 }]);
    } finally {
      await core.close();
    }
  });
