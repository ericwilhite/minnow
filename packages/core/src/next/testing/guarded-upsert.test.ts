import { describe, expect, it } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabase } from "../owner/database.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { openNativeOwner } from "../owner/native-boot.js";
import { MemoryBackend } from "../storage/memory-store.js";

function sqlStateOf(error: unknown): string | undefined {
  return (error as { sqlState?: string } | null | undefined)?.sqlState;
}

describe("guarded columnar upsert(..., { conflictWhere })", () => {
  it("guards updates with boolean equality (_synced = true), inserts new rows, skips false/NULL, and matches affectedRows/RETURNING", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute(
        `CREATE TABLE orders (
          id int PRIMARY KEY,
          _synced boolean,
          total int NOT NULL
        )`,
      );
      await db.insert("orders", [
        { id: 1, _synced: true, total: 10 },
        { id: 2, _synced: false, total: 20 },
        { id: 3, _synced: null, total: 30 },
      ]);

      const res = await db.upsert(
        "orders",
        [
          { id: 1, _synced: true, total: 100 }, // conflict, _synced = true -> UPDATE
          { id: 2, _synced: true, total: 200 }, // conflict, _synced = false -> SKIP
          { id: 3, _synced: true, total: 300 }, // conflict, _synced IS NULL -> SKIP (3VL)
          { id: 4, _synced: true, total: 400 }, // no conflict -> INSERT
        ],
        {
          conflictWhere: { column: "_synced", operator: "=", value: true },
          returning: ["id", "total"],
        },
      );

      expect(res.affectedRows).toBe(2);
      expect(res.rows()).toEqual([
        { id: 1, total: 100 },
        { id: 4, total: 400 },
      ]);

      const all = await db.query("SELECT id, _synced, total FROM orders ORDER BY id");
      expect(all.rows()).toEqual([
        { id: 1, _synced: true, total: 100 },
        { id: 2, _synced: false, total: 20 },
        { id: 3, _synced: null, total: 30 },
        { id: 4, _synced: true, total: 400 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("supports comparison operators (<>, <, <=, >, >=) and NULL comparison 3VL", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute(
        `CREATE TABLE items (
          id int PRIMARY KEY,
          version int,
          label text
        )`,
      );
      await db.insert("items", [
        { id: 1, version: 1, label: "v1" },
        { id: 2, version: 5, label: "v5" },
        { id: 3, version: 10, label: "v10" },
        { id: 4, version: null, label: "vnull" },
      ]);

      // < 5 updates only id=1 (NULL < 5 is UNKNOWN -> skipped).
      const r1 = await db.upsert(
        "items",
        [
          { id: 1, version: 2, label: "lt" },
          { id: 2, version: 6, label: "lt" },
          { id: 4, version: 1, label: "lt" },
        ],
        { conflictWhere: { column: "version", operator: "<", value: 5 } },
      );
      expect(r1.affectedRows).toBe(1);

      // <= 5 updates id=1 (now 2) and id=2 (5), skips id=3 (10).
      const r2 = await db.upsert(
        "items",
        [
          { id: 1, version: 3, label: "lte" },
          { id: 2, version: 6, label: "lte" },
          { id: 3, version: 11, label: "lte" },
        ],
        { conflictWhere: { column: "version", operator: "<=", value: 5 } },
      );
      expect(r2.affectedRows).toBe(2);

      // > 6 updates only id=3 (10).
      const r3 = await db.upsert(
        "items",
        [
          { id: 2, version: 7, label: "gt" },
          { id: 3, version: 12, label: "gt" },
        ],
        { conflictWhere: { column: "version", operator: ">", value: 6 } },
      );
      expect(r3.affectedRows).toBe(1);

      // >= 12 updates id=3 (12).
      const r4 = await db.upsert("items", [{ id: 3, version: 13, label: "gte" }], {
        conflictWhere: { column: "version", operator: ">=", value: 12 },
      });
      expect(r4.affectedRows).toBe(1);

      // <> 6 updates id=1 (3) and skips id=2 (6) and id=4 (NULL).
      const r5 = await db.upsert(
        "items",
        [
          { id: 1, version: 4, label: "neq" },
          { id: 2, version: 99, label: "neq" },
          { id: 4, version: 99, label: "neq" },
        ],
        { conflictWhere: { column: "version", operator: "<>", value: 6 } },
      );
      expect(r5.affectedRows).toBe(1);

      // = NULL is always UNKNOWN in SQL 3VL: conflicting rows are skipped, new row inserts.
      const r6 = await db.upsert(
        "items",
        [
          { id: 4, version: 1, label: "eq-null" },
          { id: 5, version: 1, label: "new-row" },
        ],
        { conflictWhere: { column: "version", operator: "=", value: null } },
      );
      expect(r6.affectedRows).toBe(1);

      const rows = (await db.query("SELECT id, version, label FROM items ORDER BY id")).rows();
      expect(rows).toEqual([
        { id: 1, version: 4, label: "neq" },
        { id: 2, version: 6, label: "lte" },
        { id: 3, version: 13, label: "gte" },
        { id: 4, version: null, label: "vnull" },
        { id: 5, version: 1, label: "new-row" },
      ]);
    } finally {
      await db.close();
    }
  });

  it("supports IS / IS NOT with null and boolean values (including NULL 3VL)", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute(
        `CREATE TABLE flags (
          id int PRIMARY KEY,
          flag boolean,
          note text
        )`,
      );
      await db.insert("flags", [
        { id: 1, flag: true, note: "orig-t" },
        { id: 2, flag: false, note: "orig-f" },
        { id: 3, flag: null, note: "orig-n" },
      ]);

      // IS NULL updates only id=3.
      const rNull = await db.upsert(
        "flags",
        [
          { id: 1, flag: true, note: "is-null" },
          { id: 2, flag: false, note: "is-null" },
          { id: 3, flag: null, note: "is-null" },
        ],
        { conflictWhere: { column: "flag", operator: "is", value: null } },
      );
      expect(rNull.affectedRows).toBe(1);

      // IS NOT NULL updates id=1 and id=2, skips id=3.
      const rNotNull = await db.upsert(
        "flags",
        [
          { id: 1, flag: true, note: "not-null" },
          { id: 2, flag: false, note: "not-null" },
          { id: 3, flag: null, note: "not-null" },
        ],
        { conflictWhere: { column: "flag", operator: "is not", value: null } },
      );
      expect(rNotNull.affectedRows).toBe(2);

      // IS TRUE updates only id=1 (skips false and NULL).
      const rTrue = await db.upsert(
        "flags",
        [
          { id: 1, flag: true, note: "is-true" },
          { id: 2, flag: false, note: "is-true" },
          { id: 3, flag: null, note: "is-true" },
        ],
        { conflictWhere: { column: "flag", operator: "is", value: true } },
      );
      expect(rTrue.affectedRows).toBe(1);

      // IS NOT TRUE updates id=2 (false) AND id=3 (NULL) per PostgreSQL semantics!
      const rNotTrue = await db.upsert(
        "flags",
        [
          { id: 1, flag: true, note: "not-true" },
          { id: 2, flag: false, note: "not-true" },
          { id: 3, flag: null, note: "not-true" },
        ],
        { conflictWhere: { column: "flag", operator: "is not", value: true } },
      );
      expect(rNotTrue.affectedRows).toBe(2);

      // IS FALSE updates only id=2 (skips true and NULL).
      const rFalse = await db.upsert(
        "flags",
        [
          { id: 1, flag: true, note: "is-false" },
          { id: 2, flag: false, note: "is-false" },
          { id: 3, flag: null, note: "is-false" },
        ],
        { conflictWhere: { column: "flag", operator: "is", value: false } },
      );
      expect(rFalse.affectedRows).toBe(1);

      // IS NOT FALSE updates id=1 (true) AND id=3 (NULL).
      const rNotFalse = await db.upsert(
        "flags",
        [
          { id: 1, flag: true, note: "not-false" },
          { id: 2, flag: false, note: "not-false" },
          { id: 3, flag: null, note: "not-false" },
        ],
        { conflictWhere: { column: "flag", operator: "is not", value: false } },
      );
      expect(rNotFalse.affectedRows).toBe(2);

      expect((await db.query("SELECT id, note FROM flags ORDER BY id")).rows()).toEqual([
        { id: 1, note: "not-false" },
        { id: 2, note: "is-false" },
        { id: 3, note: "not-false" },
      ]);
    } finally {
      await db.close();
    }
  });

  it("works with composite PKs, columnar typed-array inputs, generated columns, DEFAULT CURRENT_TIMESTAMP, and transactions", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute(
        `CREATE TABLE ledger (
          tenant text NOT NULL,
          seq int NOT NULL,
          amount int NOT NULL,
          doubled int GENERATED ALWAYS AS (amount * 2) STORED,
          synced boolean NOT NULL,
          touched timestamptz DEFAULT CURRENT_TIMESTAMP,
          PRIMARY KEY (tenant, seq)
        )`,
      );

      await db.insert("ledger", [
        { tenant: "a", seq: 1, amount: 10, synced: true },
        { tenant: "a", seq: 2, amount: 20, synced: false },
      ]);

      // Columnar input inside an explicit transaction.
      const returned = await db.transaction(async (tx) => {
        return tx.upsert(
          "ledger",
          {
            columns: {
              tenant: ["a", "a", "b"],
              seq: Int32Array.of(1, 2, 1),
              amount: Int32Array.of(50, 60, 70),
              synced: [true, true, false],
            },
          },
          {
            conflictWhere: { column: "synced", operator: "=", value: true },
            returning: ["tenant", "seq", "amount", "doubled"],
          },
        );
      });

      expect(returned.affectedRows).toBe(2);
      expect(returned.rows()).toEqual([
        { tenant: "a", seq: 1, amount: 50, doubled: 100 },
        { tenant: "b", seq: 1, amount: 70, doubled: 140 },
      ]);

      const rows = (
        await db.query(
          "SELECT tenant, seq, amount, doubled, synced FROM ledger ORDER BY tenant, seq",
        )
      ).rows();
      expect(rows).toEqual([
        { tenant: "a", seq: 1, amount: 50, doubled: 100, synced: true },
        { tenant: "a", seq: 2, amount: 20, doubled: 40, synced: false },
        { tenant: "b", seq: 1, amount: 70, doubled: 140, synced: false },
      ]);

      // Transaction rollback undoes guarded upsert cleanly.
      await expect(
        db.transaction(async (tx) => {
          await tx.upsert("ledger", [{ tenant: "a", seq: 1, amount: 999, synced: true }], {
            conflictWhere: { column: "synced", operator: "=", value: true },
          });
          throw new Error("abort");
        }),
      ).rejects.toThrow("abort");

      const afterRb = (
        await db.query("SELECT amount FROM ledger WHERE tenant = 'a' AND seq = 1")
      ).rows();
      expect(afterRb).toEqual([{ amount: 50 }]);
    } finally {
      await db.close();
    }
  });

  it("works across the worker protocol boundary via MinnowDatabaseClient", async () => {
    const owner = await openNativeOwner({ backend: new MemoryBackend() });
    const channel = new MessageChannel();
    const protocol = new ProtocolClient();
    owner.accept(channel.port2);
    await protocol.connect(channel.port1);
    const client = new MinnowDatabaseClient(protocol, {
      ready: Promise.resolve(),
      status: () => "ready",
      close: async () => {
        await owner.close();
        channel.port1.close();
        channel.port2.close();
      },
    });
    try {
      await client.execute("CREATE TABLE sync_rows (id int PRIMARY KEY, synced boolean, v text)");
      await client.insert("sync_rows", [
        { id: 1, synced: true, v: "old1" },
        { id: 2, synced: false, v: "dirty2" },
      ]);

      const res = await client.upsert(
        "sync_rows",
        [
          { id: 1, synced: true, v: "server1" },
          { id: 2, synced: true, v: "server2" },
          { id: 3, synced: true, v: "server3" },
        ],
        {
          conflictWhere: { column: "synced", operator: "=", value: true },
          returning: ["id", "v"],
        },
      );
      expect(res.affectedRows).toBe(2);
      expect(res.rows()).toEqual([
        { id: 1, v: "server1" },
        { id: 3, v: "server3" },
      ]);
      expect((await client.query("SELECT id, v FROM sync_rows ORDER BY id")).rows()).toEqual([
        { id: 1, v: "server1" },
        { id: 2, v: "dirty2" },
        { id: 3, v: "server3" },
      ]);
    } finally {
      await client.close();
    }
  });

  it("rejects unknown column (42703), invalid operators (TypeError), and invalid IS operands", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE t (id int PRIMARY KEY, n int)");
      await db.insert("t", [{ id: 1, n: 10 }]);

      await expect(
        db.upsert("t", [{ id: 1, n: 20 }], {
          conflictWhere: { column: "does_not_exist", operator: "=", value: 1 },
        }),
      ).rejects.toSatisfy((err: unknown) => sqlStateOf(err) === "42703");

      await expect(
        db.upsert("t", [{ id: 1, n: 20 }], {
          conflictWhere: {
            column: "n",
            operator: "!=" as unknown as "=",
            value: 1,
          },
        }),
      ).rejects.toThrow(TypeError);

      await expect(
        db.upsert("t", [{ id: 1, n: 20 }], {
          conflictWhere: { column: "n", operator: "is", value: 123 },
        }),
      ).rejects.toThrow(TypeError);

      await expect(
        db.upsert("t", [{ id: 1, n: 20 }], {
          conflictWhere: { column: "n", operator: "is", value: true },
        }),
      ).rejects.toSatisfy((err: unknown) => sqlStateOf(err) === "42804");

      await expect(
        db.upsert("t", [{ id: 1, n: 20 }], {
          conflictWhere: { column: "", operator: "=", value: 1 },
        }),
      ).rejects.toThrow(TypeError);

      await expect(
        db.insert("t", [{ id: 2, n: 20 }], {
          conflictWhere: { column: "n", operator: "=", value: 10 },
        } as unknown as Record<string, unknown>),
      ).rejects.toThrow(TypeError);

      await expect(
        db.upsert("t", [{ id: 1, n: 20 }], {
          ignoreConflicts: true,
        } as unknown as Record<string, unknown>),
      ).rejects.toThrow(TypeError);
    } finally {
      await db.close();
    }
  });
});
