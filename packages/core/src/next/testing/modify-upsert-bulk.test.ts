/**
 * Vectorized bulk upsert regression suite covering 0-conflict, all-conflict, mixed batches,
 * RETURNING order, intra-batch duplicates, conflictWhere, CHECK/NOT NULL/GENERATED columns,
 * and arbiter-updating fallbacks.
 */
import { describe, expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { setup } from "./live-runtime.test-support.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";

describe("vectorized bulk upsert", () => {
  it("handles 0-conflict, all-conflict, and mixed bulk db.upsert with secondary indexes", async () => {
    const active = await setup(128 << 20);
    const db = new MinnowDatabaseClient(active.client, {
      ready: Promise.resolve(),
      close: () => Promise.resolve(),
    });
    try {
      await db.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, sku TEXT, cat TEXT, price INTEGER, stock INTEGER)",
      );
      await db.execute("CREATE INDEX idx_sku ON items (sku)");
      await db.execute("CREATE INDEX idx_cat ON items (cat)");
      await db.execute("CREATE INDEX idx_price ON items (price)");

      const count = 4096;
      const initial = Array.from({ length: count }, (_, i) => ({
        id: i,
        sku: `SKU-${String(i).padStart(5, "0")}`,
        cat: `cat_${String(i % 16)}`,
        price: (i * 13) % 500,
        stock: i % 50,
      }));
      // 0-conflict fresh bulk upsert
      await db.upsert("items", initial);
      expect((await db.query("SELECT COUNT(*) AS n FROM items")).rows()).toEqual([{ n: count }]);

      // All-conflict bulk upsert updating indexed columns
      const updated = initial.map((r) => ({
        ...r,
        sku: `NEW-${String(r.id).padStart(5, "0")}`,
        price: r.price + 1000,
        stock: r.stock + 5,
      }));
      await db.upsert("items", updated);
      expect(
        (await db.query("SELECT COUNT(*) AS n FROM items WHERE price >= 1000")).rows(),
      ).toEqual([{ n: count }]);
      expect(
        (await db.query("SELECT sku, price, stock FROM items WHERE sku = 'NEW-00042'")).rows(),
      ).toEqual([{ sku: "NEW-00042", price: ((42 * 13) % 500) + 1000, stock: (42 % 50) + 5 }]);

      // Mixed batch: even IDs update existing rows, odd IDs >= count insert fresh rows
      const mixed = Array.from({ length: 1000 }, (_, k) => {
        const id = k % 2 === 0 ? k : count + k;
        return {
          id,
          sku: `MIX-${String(id).padStart(5, "0")}`,
          cat: "mixed",
          price: 777,
          stock: 11,
        };
      });
      await db.upsert("items", mixed);
      expect((await db.query("SELECT COUNT(*) AS n FROM items")).rows()).toEqual([
        { n: count + 500 },
      ]);
      expect(
        (await db.query("SELECT COUNT(*) AS n FROM items WHERE cat = 'mixed'")).rows(),
      ).toEqual([{ n: 1000 }]);
    } finally {
      await active.close();
    }
    expect(active.h.governor.usedBytes).toBe(0);
  }, 60_000);

  it("preserves exact PostgreSQL semantics for duplicates, RETURNING, WHERE, CHECK, and GENERATED", async () => {
    const core = await new StorageCore(128).open();
    try {
      await core.execute(
        "CREATE TABLE kv (id INTEGER PRIMARY KEY, tag TEXT UNIQUE, v INTEGER NOT NULL CHECK (v >= 0))",
      );
      await core.execute("INSERT INTO kv VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)");

      // Mixed insert + update with RETURNING preserves exact proposal order
      const ret = await core.execute(
        "INSERT INTO kv VALUES (4, 'd', 40), (2, 'b', 25), (5, 'e', 50), (1, 'a', 15) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v",
      );
      if (!("returning" in ret)) throw new Error("Expected returning");
      expect(oracleRows(ret.returning)).toEqual([
        { id: 4, v: 40 },
        { id: 2, v: 25 },
        { id: 5, v: 50 },
        { id: 1, v: 15 },
      ]);

      // DO NOTHING with intra-batch duplicates keeps first occurrence and skips rest
      const dn = await core.execute(
        "INSERT INTO kv VALUES (10, 't10', 1), (10, 't10b', 2), (1, 'dup', 3), (11, 't11', 4), (11, 't11b', 5) ON CONFLICT (id) DO NOTHING RETURNING id, v",
      );
      if (!("returning" in dn)) throw new Error("Expected returning");
      expect(oracleRows(dn.returning)).toEqual([
        { id: 10, v: 1 },
        { id: 11, v: 4 },
      ]);

      // DO UPDATE with EXCLUDED-only WHERE filters vectorized updates cleanly
      await core.execute(
        "INSERT INTO kv VALUES (1, 'a', 5), (2, 'b', 200), (3, 'c', 300) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v WHERE EXCLUDED.v > 100",
      );
      const afterWhere = await core.execute("SELECT id, v FROM kv WHERE id <= 3 ORDER BY id");
      if (!("batches" in afterWhere)) throw new Error("Expected rows");
      expect(oracleRows(afterWhere)).toEqual([
        { id: 1, v: 15 },
        { id: 2, v: 200 },
        { id: 3, v: 300 },
      ]);

      // Intra-batch duplicate existing key under DO UPDATE raises exact PG 21000 message
      await expect(
        core.execute(
          "INSERT INTO kv VALUES (1, 'a', 101), (1, 'a', 102) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        ),
      ).rejects.toMatchObject({
        sqlState: "21000",
        message: "ON CONFLICT DO UPDATE command cannot affect row a second time",
      });

      // Intra-batch duplicate new key under DO UPDATE raises exact PG 21000 message
      await expect(
        core.execute(
          "INSERT INTO kv VALUES (99, 't99', 1), (99, 't99b', 2) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        ),
      ).rejects.toMatchObject({
        sqlState: "21000",
        message: "ON CONFLICT DO UPDATE command cannot affect row a second time",
      });

      // CHECK constraint violation enforced on vectorized DO UPDATE
      await expect(
        core.execute(
          "INSERT INTO kv VALUES (1, 'a', 1), (2, 'b', 2) ON CONFLICT (id) DO UPDATE SET v = -5",
        ),
      ).rejects.toMatchObject({ sqlState: "23514" });

      // Generated columns with bulk ON CONFLICT DO UPDATE and DO NOTHING
      await core.execute(
        "CREATE TABLE gen (id INTEGER PRIMARY KEY, x INTEGER, doubled INTEGER GENERATED ALWAYS AS (x * 2) STORED)",
      );
      await core.execute(
        "INSERT INTO gen (id, x) VALUES (1, 5), (2, 10), (3, 15) ON CONFLICT (id) DO NOTHING",
      );
      await core.execute(
        "INSERT INTO gen (id, x) VALUES (2, 20), (3, 30), (4, 40) ON CONFLICT (id) DO UPDATE SET x = EXCLUDED.x",
      );
      const genRows = await core.execute("SELECT id, x, doubled FROM gen ORDER BY id");
      if (!("batches" in genRows)) throw new Error("Expected rows");
      expect(oracleRows(genRows)).toEqual([
        { id: 1, x: 5, doubled: 10 },
        { id: 2, x: 20, doubled: 40 },
        { id: 3, x: 30, doubled: 60 },
        { id: 4, x: 40, doubled: 80 },
      ]);
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 60_000);
});
