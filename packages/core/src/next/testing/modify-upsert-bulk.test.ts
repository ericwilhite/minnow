/**
 * Vectorized bulk upsert regression suite covering 0-conflict, all-conflict, mixed batches,
 * RETURNING order, intra-batch duplicates, conflictWhere, CHECK/NOT NULL/GENERATED columns,
 * and arbiter-updating fallbacks.
 */
import { describe, expect, it, vi } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { setup } from "./live-runtime.test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";
import { autocommit, column, INT, tableInput } from "../write/test-support.js";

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

  it("raises 21000 on repeated existing key with changing WHERE and preserves prior state (R2 P1 #1)", async () => {
    const core = await new StorageCore(128).open();
    try {
      await core.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
      await core.execute("INSERT INTO t VALUES (1, 1)");

      // First proposal matches WHERE (updates row 1); second hits same row with WHERE false -> 21000!
      await expect(
        core.execute(
          "INSERT INTO t VALUES (1, 2), (1, 0) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v WHERE EXCLUDED.v > 0",
        ),
      ).rejects.toMatchObject({
        sqlState: "21000",
        message: "ON CONFLICT DO UPDATE command cannot affect row a second time",
      });

      const preserved = await core.execute("SELECT id, v FROM t ORDER BY id");
      if (!("batches" in preserved)) throw new Error("Expected rows");
      expect(oracleRows(preserved)).toEqual([{ id: 1, v: 1 }]);

      // Reverse order: first proposal skipped by WHERE false, second updates row 1 -> succeeds!
      await core.execute(
        "INSERT INTO t VALUES (1, 0), (1, 2) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v WHERE EXCLUDED.v > 0",
      );
      const updated = await core.execute("SELECT id, v FROM t ORDER BY id");
      if (!("batches" in updated)) throw new Error("Expected rows");
      expect(oracleRows(updated)).toEqual([{ id: 1, v: 2 }]);
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 30_000);

  it("does not invent duplicate updates when WHERE-filtered vectorized DO UPDATE falls back on memory pressure (R2 P1 #3)", async () => {
    const owner = await publicOwner({ capBytes: 48 << 20 });
    try {
      await owner.client.query("CREATE TABLE big_u (id INTEGER PRIMARY KEY, v TEXT)");
      const seedVals = Array.from({ length: 256 }, (_, i) => `(${String(i)}, 'init')`).join(", ");
      await owner.client.query(`INSERT INTO big_u VALUES ${seedVals}`);

      const huge = "z".repeat(140_000);
      // 255 rows pass WHERE (id > 0) while id = 0 fails WHERE; 255 * 140 KiB = 35.7 MB expression
      // buffer exceeds the 48 MiB governor cap and forces Path C fallback without stale-tail 21000.
      const proposals = Array.from({ length: 256 }, (_, i) => `(${String(i)}, 'p')`).join(", ");
      await owner.client.query(
        `INSERT INTO big_u VALUES ${proposals} ON CONFLICT (id) DO UPDATE SET v = CASE WHEN EXCLUDED.id > 0 THEN '${huge}' ELSE EXCLUDED.v END WHERE EXCLUDED.id > 0`,
      );

      const counts = await owner.client.query(
        "SELECT COUNT(*) FILTER (WHERE v = 'init') AS kept, COUNT(*) FILTER (WHERE length(v) = 140000) AS grown FROM big_u",
      );
      expect(counts.rows()).toEqual([[1, 255]]);
    } finally {
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  }, 60_000);

  it("updates rows whose old or new values do not fit beside each other", async () => {
    // Law: docs, engine/transactions.mdx: a statement is refused where its own work cannot fit, not
    // where a smaller step would. 512 rows of 20,000 characters are 10 MB, of 140,000 are 72 MB.
    const owner = await publicOwner({ capBytes: 24 << 20 });
    const { client } = owner;
    try {
      await client.query("CREATE TABLE wide (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)");
      for (let from = 1; from < 512; from += 64)
        await client.query(
          `INSERT INTO wide SELECT i, i, repeat('ab', 10000) FROM generate_series(${String(from)}, ${String(from + 63)}) s(i)`,
        );
      const upsert = (set: string) =>
        client.query(
          `INSERT INTO wide SELECT i, 1, 'q' FROM generate_series(1, 512) s(i) ON CONFLICT (id) DO UPDATE SET ${set}`,
        );
      await upsert("v = wide.v + excluded.v");
      await upsert("pad = wide.pad || excluded.pad");
      const read =
        "SELECT count(*)::int, sum(v)::int, min(length(pad)), max(length(pad)) FROM wide";
      expect((await client.query(read)).rows()).toEqual([[512, 131_840, 20_001, 20_001]]);
      await upsert(`pad = '${"z".repeat(140_000)}'`);
      expect((await client.query(read)).rows()).toEqual([[512, 131_840, 140_000, 140_000]]);
    } finally {
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  }, 60_000);

  it("preserves RETURNING first-error precedence for DO NOTHING before later constraint errors (R3 P2 #2)", async () => {
    const core = await new StorageCore(64).open();
    try {
      await core.execute(
        "CREATE TABLE ret_ord (id INTEGER PRIMARY KEY, v INTEGER NOT NULL CHECK (v >= 0))",
      );
      await expect(
        core.execute(
          "INSERT INTO ret_ord VALUES (1, 0), (2, NULL) ON CONFLICT (id) DO NOTHING RETURNING 10 / v",
        ),
      ).rejects.toMatchObject({ sqlState: "22012" });
      await expect(
        core.execute(
          "INSERT INTO ret_ord VALUES (1, 0), (2, -1) ON CONFLICT (id) DO NOTHING RETURNING 10 / v",
        ),
      ).rejects.toMatchObject({ sqlState: "22012" });

      const rows = await core.execute("SELECT id, v FROM ret_ord ORDER BY id");
      if (!("batches" in rows)) throw new Error("Expected rows");
      expect(oracleRows(rows)).toEqual([]);
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 30_000);

  it("does not let a later oversized arbiter key mask earlier 22012 or 21000 errors (R3 P2 #3)", async () => {
    const core = await new StorageCore(64).open();
    try {
      await core.execute("CREATE TABLE k (id TEXT PRIMARY KEY, v INTEGER)");
      await core.execute("INSERT INTO k VALUES ('a', 1)");
      const tooLong = "x".repeat(16385);

      await expect(
        core.execute(
          `INSERT INTO k VALUES ('a', 0), ('${tooLong}', 2) ON CONFLICT (id) DO UPDATE SET v = 10 / EXCLUDED.v`,
        ),
      ).rejects.toMatchObject({ sqlState: "22012" });

      await expect(
        core.execute(
          `INSERT INTO k VALUES ('a', 1), ('a', 2), ('${tooLong}', 3) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v`,
        ),
      ).rejects.toMatchObject({
        sqlState: "21000",
        message: "ON CONFLICT DO UPDATE command cannot affect row a second time",
      });

      const preserved = await core.execute("SELECT id, v FROM k ORDER BY id");
      if (!("batches" in preserved)) throw new Error("Expected rows");
      expect(oracleRows(preserved)).toEqual([{ id: "a", v: 1 }]);

      // Composite PK with TEXT + two NUMERIC(10, 800) columns (R4 P2 #1a):
      // rendered key > 16,384 units even though TEXT alone is 1,900 bytes (< 2,048).
      await core.execute(
        "CREATE TABLE k_num (a TEXT, b NUMERIC(10, 800), c NUMERIC(10, 800), v INTEGER, PRIMARY KEY (a, b, c))",
      );
      await core.execute("INSERT INTO k_num VALUES ('a', 0, 0, 1)");
      const text1900 = "x".repeat(1900);
      await expect(
        core.execute(
          `INSERT INTO k_num VALUES ('a', 0, 0, 0), ('${text1900}', 1e-800, 1e-800, 2) ON CONFLICT (a, b, c) DO UPDATE SET v = 10 / EXCLUDED.v`,
        ),
      ).rejects.toMatchObject({ sqlState: "22012" });
      await expect(
        core.execute(
          `INSERT INTO k_num VALUES ('a', 0, 0, 2), ('a', 0, 0, 3), ('${text1900}', 1e-800, 1e-800, 4) ON CONFLICT (a, b, c) DO UPDATE SET v = EXCLUDED.v`,
        ),
      ).rejects.toMatchObject({ sqlState: "21000" });

      // Composite PK with TEXT (2,048 bytes) + 22 UUID columns (R4 P2 #1b):
      // 22 * 285 + 5 * 2048 + 5 = 16,515 > 16,384 units.
      const uuidCols = Array.from({ length: 22 }, (_, i) => `u${String(i)} UUID`).join(", ");
      const uuidNames = Array.from({ length: 22 }, (_, i) => `u${String(i)}`).join(", ");
      const uuidVals = Array.from(
        { length: 22 },
        () => "'00000000-0000-4000-8000-000000000000'::uuid",
      ).join(", ");
      await core.execute(
        `CREATE TABLE k_uuid (a TEXT, ${uuidCols}, v INTEGER, PRIMARY KEY (a, ${uuidNames}))`,
      );
      await core.execute(`INSERT INTO k_uuid VALUES ('a', ${uuidVals}, 1)`);
      const text2048 = "x".repeat(2048);
      await expect(
        core.execute(
          `INSERT INTO k_uuid VALUES ('a', ${uuidVals}, 0), ('${text2048}', ${uuidVals}, 2) ON CONFLICT (a, ${uuidNames}) DO UPDATE SET v = 10 / EXCLUDED.v`,
        ),
      ).rejects.toMatchObject({ sqlState: "22012" });

      // DO NOTHING: earlier oversized key must not be masked by later row's CHECK or NOT NULL (R4 P2 #2).
      await core.execute(
        "CREATE TABLE k_dn (id TEXT PRIMARY KEY, v INTEGER NOT NULL CHECK (v >= 0))",
      );
      await expect(
        core.execute(
          `INSERT INTO k_dn VALUES ('${tooLong}', 1), ('b', -1) ON CONFLICT (id) DO NOTHING`,
        ),
      ).rejects.toMatchObject({ code: "MINNOW_INDEX_KEY_TOO_LONG" });
      await expect(
        core.execute(
          `INSERT INTO k_dn VALUES ('${tooLong}', 1), ('b', NULL) ON CONFLICT (id) DO NOTHING`,
        ),
      ).rejects.toMatchObject({ code: "MINNOW_INDEX_KEY_TOO_LONG" });
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 30_000);

  it("propagates 23502 instead of MINNOW_TRANSACTION_STATE on NOT NULL violation during DO UPDATE (R2 P2 #6)", async () => {
    const core = await new StorageCore(64).open();
    try {
      await core.execute("CREATE TABLE nn (id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
      await expect(
        core.execute(
          "INSERT INTO nn VALUES (1, 'foo'), (2, NULL) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        ),
      ).rejects.toMatchObject({ sqlState: "23502" });

      const rows = await core.execute("SELECT id, v FROM nn ORDER BY id");
      if (!("batches" in rows)) throw new Error("Expected rows");
      expect(oracleRows(rows)).toEqual([]);
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 30_000);

  it("preserves exact first-failing-row error precedence across CHECK and expression errors (R2 P2 #7)", async () => {
    const core = await new StorageCore(64).open();
    try {
      await core.execute("CREATE TABLE chk (id INTEGER PRIMARY KEY, v INTEGER CHECK (v >= 0))");
      await core.execute("INSERT INTO chk VALUES (1, 1), (2, 2)");

      // Row 1 fails CHECK (v = -1 -> 23514); row 2 fails expression (-10/0 -> 22012).
      // PostgreSQL processes row 1 first and raises 23514, never 22012.
      await expect(
        core.execute(
          "INSERT INTO chk VALUES (1, 10), (2, 0) ON CONFLICT (id) DO UPDATE SET v = -10 / EXCLUDED.v",
        ),
      ).rejects.toMatchObject({ sqlState: "23514" });

      // Non-arbiter unique constraint: colliding on u raises 23505; swapping/moving u succeeds.
      await core.execute("CREATE TABLE uq (id INTEGER PRIMARY KEY, u INTEGER UNIQUE)");
      await core.execute("INSERT INTO uq VALUES (1, 10)");
      await expect(
        core.execute(
          "INSERT INTO uq VALUES (2, 10), (1, 10) ON CONFLICT (id) DO UPDATE SET u = EXCLUDED.u",
        ),
      ).rejects.toMatchObject({ sqlState: "23505" });
      await core.execute(
        "INSERT INTO uq VALUES (1, 20), (2, 10) ON CONFLICT (id) DO UPDATE SET u = EXCLUDED.u",
      );
      const uqRows = await core.execute("SELECT id, u FROM uq ORDER BY id");
      if (!("batches" in uqRows)) throw new Error("Expected rows");
      expect(oracleRows(uqRows)).toEqual([
        { id: 1, u: 20 },
        { id: 2, u: 10 },
      ]);
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 30_000);

  it("preserves row-1 MINNOW_INDEX_KEY_TOO_LONG over row-2 CHECK/NOT NULL on updated unique indexes (R5 P2 #1)", async () => {
    const core = await new StorageCore(64).open();
    try {
      await core.execute(
        "CREATE TABLE u_upd (id INTEGER PRIMARY KEY, s TEXT UNIQUE, v INTEGER NOT NULL CHECK (v >= 0))",
      );
      await core.execute("INSERT INTO u_upd VALUES (1, 'a', 1), (2, 'b', 2)");

      // Single-column unique index updated to 13,107 chars (65,540 tuple units > 65,536) on row 1
      // while row 2 fails CHECK (v = -1) or NOT NULL (NULLIF(2, 2) = NULL).
      await expect(
        core.execute(
          "INSERT INTO u_upd VALUES (1, 'c', 1), (2, 'd', 2) ON CONFLICT (id) DO UPDATE SET s = repeat('x', 13107), v = 1 - EXCLUDED.v",
        ),
      ).rejects.toMatchObject({ code: "MINNOW_INDEX_KEY_TOO_LONG" });

      await expect(
        core.execute(
          "INSERT INTO u_upd VALUES (1, 'c', 1), (2, 'd', 2) ON CONFLICT (id) DO UPDATE SET s = repeat('x', 13107), v = NULLIF(EXCLUDED.v, 2)",
        ),
      ).rejects.toMatchObject({ code: "MINNOW_INDEX_KEY_TOO_LONG" });

      // Composite unique index mixing unchanged stored text (10,000 chars) + assigned text (4,000 chars):
      // combined 70,010 tuple units > 65,536 on row 1 must win over row 2's CHECK violation.
      await core.execute(
        "CREATE TABLE u_comp (id INTEGER PRIMARY KEY, u TEXT, s TEXT, v INTEGER NOT NULL CHECK (v >= 0), UNIQUE (u, s))",
      );
      const tenK = "y".repeat(10_000);
      await core.execute(`INSERT INTO u_comp VALUES (1, '${tenK}', 'a', 1), (2, 'short', 'b', 2)`);
      await expect(
        core.execute(
          "INSERT INTO u_comp VALUES (1, 'z', 'c', 1), (2, 'z', 'd', 2) ON CONFLICT (id) DO UPDATE SET s = repeat('x', 4000), v = 1 - EXCLUDED.v",
        ),
      ).rejects.toMatchObject({ code: "MINNOW_INDEX_KEY_TOO_LONG" });
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 30_000);

  it("preserves earlier 22012/21000/CHECK errors before later closed-set allowedValues violations (R5 P2 #2)", async () => {
    const core = await new StorageCore(64).open();
    try {
      await autocommit(core.harness.path, (st) =>
        st.changeCatalog({
          kind: "createTable",
          table: tableInput("closed_rows", [
            column("id", INT, false),
            {
              ...column("tag", { kind: "text" }),
              declared: {
                ...column("tag", { kind: "text" }).declared,
                enumValues: ["ok", "yes"],
              },
              allowedValues: ["ok", "yes"],
            },
            column("v", INT),
          ]),
        }),
      );
      await core.execute("INSERT INTO closed_rows VALUES (1, 'ok', 1)");

      // Row 1 fails 22012 (10 / 0) before row 2's invalid closed-set value 'bad'.
      await expect(
        core.execute(
          "INSERT INTO closed_rows VALUES (1, 'ok', 0), (2, 'bad', 2) ON CONFLICT (id) DO UPDATE SET v = 10 / EXCLUDED.v",
        ),
      ).rejects.toMatchObject({ sqlState: "22012" });

      // Row 1+2 repeat existing key (21000) before row 3's invalid closed-set value 'bad'.
      await expect(
        core.execute(
          "INSERT INTO closed_rows VALUES (1, 'ok', 1), (1, 'ok', 2), (2, 'bad', 3) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        ),
      ).rejects.toMatchObject({
        sqlState: "21000",
        message: "ON CONFLICT DO UPDATE command cannot affect row a second time",
      });

      // Row 1 has no error; row 2's 'bad' still raises MINNOW_CLOSED_SET_VIOLATION.
      await expect(
        core.execute(
          "INSERT INTO closed_rows VALUES (1, 'ok', 5), (2, 'bad', 2) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        ),
      ).rejects.toMatchObject({ code: "MINNOW_CLOSED_SET_VIOLATION" });

      const preserved = await core.execute("SELECT id, tag, v FROM closed_rows ORDER BY id");
      if (!("batches" in preserved)) throw new Error("Expected rows");
      expect(oracleRows(preserved)).toEqual([{ id: 1, tag: "ok", v: 1 }]);

      // Large unused allowedValues label must not trigger eager TextEncoder.encode() copies (R6 P2).
      const bigUnusedLabel = "u".repeat(1 << 20);
      await autocommit(core.harness.path, (st) =>
        st.changeCatalog({
          kind: "createTable",
          table: tableInput("closed_big", [
            column("id", INT, false),
            {
              ...column("tag", { kind: "text" }),
              declared: {
                ...column("tag", { kind: "text" }).declared,
                enumValues: ["ok", bigUnusedLabel],
              },
              allowedValues: ["ok", bigUnusedLabel],
            },
            column("v", INT),
          ]),
        }),
      );
      await core.execute("INSERT INTO closed_big VALUES (1, 'ok', 1)");
      const encodeSpy = vi.spyOn(TextEncoder.prototype, "encode");
      try {
        await expect(
          core.execute(
            "INSERT INTO closed_big VALUES (1, 'ok', 0), (2, 'bad', 2) ON CONFLICT (id) DO UPDATE SET v = 10 / EXCLUDED.v",
          ),
        ).rejects.toMatchObject({ sqlState: "22012" });
        await core.execute(
          "INSERT INTO closed_big VALUES (1, 'ok', 7), (2, 'ok', 8) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        );
        const largeEncodes = encodeSpy.mock.calls.filter(
          ([input]) => input !== undefined && input.length >= 1 << 18,
        ).length;
        expect(largeEncodes).toBe(0);
      } finally {
        encodeSpy.mockRestore();
      }
      const bigRows = await core.execute("SELECT id, tag, v FROM closed_big ORDER BY id");
      if (!("batches" in bigRows)) throw new Error("Expected rows");
      expect(oracleRows(bigRows)).toEqual([
        { id: 1, tag: "ok", v: 7 },
        { id: 2, tag: "ok", v: 8 },
      ]);
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 30_000);
});
