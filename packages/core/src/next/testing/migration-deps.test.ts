/**
 * Dependent-object protection across `migrate()`, `ALTER TABLE`, and `DROP` (docs/schema/index.mdx
 * and PostgreSQL dependency refusal SQLSTATE 2BP01): column renames and drops are refused while a
 * CHECK, generated column, foreign key, view, or trigger names the column; declared views may read
 * columns/tables added in the same `migrate()`, and an invalid view leaves the schema unchanged.
 */
import { describe, expect, it } from "vitest";
import { column, schema, table, view } from "../../engine/schema.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

describe("renames and drops refuse dependent catalog objects", () => {
  it("refuses migrate() column rename when a CHECK names the column", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const v1 = table(
        "t",
        { id: column.integer().unique(), qty: column.integer() },
        { checks: [{ name: "pos", sql: "qty > 0" }] },
      );
      await db.migrate(schema([v1]));
      await db.execute("INSERT INTO t VALUES (1, 5)");
      const stale = table(
        "t",
        { id: column.integer().unique(), quantity: column.integer().renamedFrom("qty") },
        { checks: [{ name: "pos", sql: "qty > 0" }] },
      );
      await expect(db.migrate(schema([stale]))).rejects.toThrow(/CHECK|pos|depend/i);
      const updated = table(
        "t",
        { id: column.integer().unique(), quantity: column.integer().renamedFrom("qty") },
        { checks: [{ name: "pos", sql: "quantity > 0" }] },
      );
      await expect(db.migrate(schema([updated]))).rejects.toThrow(/CHECK|pos|depend/i);
      expect((await db.query("SELECT * FROM t")).columns.map((c) => c.name)).toEqual(["id", "qty"]);
      await expect(db.execute("INSERT INTO t VALUES (2, -1)")).rejects.toMatchObject({
        sqlState: "23514",
      });
    } finally {
      await db.close();
    }
  });

  it("refuses migrate() column rename when a generated column, FK, or view names it", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const p = table("p", { id: column.integer().unique(), label: column.string() });
      const t1 = table("t", {
        id: column.integer().unique(),
        a: column.integer(),
        b: column.integer().generatedSql("a * 2"),
        pid: column.integer().references("p", "id", { onDelete: "cascade" }),
        qty: column.integer(),
      });
      const v = view("v", {
        sql: "SELECT id, qty FROM t",
        columns: { id: column.integer(), qty: column.integer() },
      });
      await db.migrate(schema([p, t1], { views: [v] }));
      const renamedA = table("t", {
        id: column.integer().unique(),
        x: column.integer().renamedFrom("a"),
        b: column.integer().generatedSql("a * 2"),
        pid: column.integer().references("p", "id", { onDelete: "cascade" }),
        qty: column.integer(),
      });
      await expect(db.migrate(schema([p, renamedA], { views: [v] }))).rejects.toThrow(
        /prevents renaming t\.a/u,
      );
      const renamedPid = table("t", {
        id: column.integer().unique(),
        a: column.integer(),
        b: column.integer().generatedSql("a * 2"),
        parent: column.integer().renamedFrom("pid").references("p", "id", { onDelete: "cascade" }),
        qty: column.integer(),
      });
      await expect(db.migrate(schema([p, renamedPid], { views: [v] }))).rejects.toThrow(
        /prevents renaming t\.pid/u,
      );
      const renamedQty = table("t", {
        id: column.integer().unique(),
        a: column.integer(),
        b: column.integer().generatedSql("a * 2"),
        pid: column.integer().references("p", "id", { onDelete: "cascade" }),
        quantity: column.integer().renamedFrom("qty"),
      });
      await expect(db.migrate(schema([p, renamedQty], { views: [v] }))).rejects.toMatchObject({
        sqlState: "2BP01",
      });
      expect((await db.query("SELECT * FROM t")).columns.map((c) => c.name)).toEqual([
        "id",
        "a",
        "b",
        "pid",
        "qty",
      ]);
    } finally {
      await db.close();
    }
  });

  it.each([
    ["a CHECK", {}, { checks: [{ name: "pos", sql: "qty > 0" }] }],
    ["a CHECK over two columns", {}, { checks: [{ name: "pos", sql: "qty > z" }] }],
    ["a generated column", { twice: column.integer().generatedSql("qty * 2") }, {}],
  ])("refuses to drop or rename a column of %s in migrate() with 2BP01", async (_, more, rules) => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const rest = { id: column.integer(), z: column.integer(), ...more };
      await db.migrate(schema([table("t", { ...rest, qty: column.integer() }, rules)]));
      await db.execute("INSERT INTO t (id, z, qty) VALUES (1, 2, 5)");
      const before = (await db.query("SELECT * FROM t")).rows();
      const renamed = { ...rest, amount: column.integer().renamedFrom("qty") };
      // With the object left out of the schema too: migrate() does not drop it by itself.
      for (const next of [table("t", rest), table("t", renamed)])
        await expect(db.migrate(schema([next]), { allowDestructive: true })).rejects.toMatchObject({
          sqlState: "2BP01",
        });
      expect((await db.query("SELECT * FROM t")).rows()).toEqual(before);
    } finally {
      await db.close();
    }
  });

  it("migrates to a schema without the column once SQL dropped it with its CHECK", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const columns = { id: column.integer().unique(), z: column.integer() };
      const checks = [{ name: "pos", sql: "qty > z" }];
      await db.migrate(schema([table("t", { ...columns, qty: column.integer() }, { checks })]));
      await db.execute("ALTER TABLE t DROP COLUMN qty");
      expect((await db.migrate(schema([table("t", columns)]))).steps).toEqual([]);
      await db.execute("INSERT INTO t VALUES (1, 100)");
    } finally {
      await db.close();
    }
  });

  it("refuses ALTER TABLE RENAME/DROP COLUMN and DROP TABLE when dependent objects exist", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE p (id INTEGER PRIMARY KEY, label TEXT)");
      await db.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, qty INTEGER NOT NULL CHECK (qty > 0), pid INTEGER REFERENCES p(id), twice INTEGER GENERATED ALWAYS AS (qty * 2) STORED, note TEXT, spare TEXT)",
      );
      await db.execute("CREATE VIEW v AS SELECT id, note FROM t");
      await db.execute("CREATE TABLE audit (id INTEGER, n TEXT)");
      await db.execute(
        "CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO audit (id, n) VALUES (NEW.id, NEW.spare); END",
      );

      for (const sql of [
        "ALTER TABLE t RENAME COLUMN qty TO quantity",
        "ALTER TABLE t RENAME COLUMN spare TO memo",
        "ALTER TABLE t RENAME COLUMN note TO memo",
        "ALTER TABLE t DROP COLUMN qty",
        "ALTER TABLE t DROP COLUMN spare",
        "ALTER TABLE t DROP COLUMN note",
        "ALTER TABLE p DROP COLUMN id",
        "DROP TABLE p",
        "DROP TABLE audit",
      ]) {
        await expect(db.execute(sql), sql).rejects.toMatchObject({ sqlState: "2BP01" });
      }
      // Like PostgreSQL, renaming a column bound by a foreign key succeeds by column identity and
      // keeps the foreign key enforced; unreferenced columns also rename cleanly.
      await db.execute("ALTER TABLE t RENAME COLUMN pid TO parent");
      await db.execute("ALTER TABLE p RENAME COLUMN id TO pk");
      await db.execute("ALTER TABLE p RENAME COLUMN label TO name");
      await db.execute("INSERT INTO p (pk, name) VALUES (1, 'ok')");
      await db.execute("INSERT INTO t (id, qty, parent, note, spare) VALUES (1, 2, 1, 'a', 'b')");
      await expect(
        db.execute("INSERT INTO t (id, qty, parent, note, spare) VALUES (2, 2, 999, 'a', 'b')"),
      ).rejects.toThrow(/foreign key/i);
      expect((await db.query("SELECT pk, name FROM p")).rows()).toEqual([{ pk: 1, name: "ok" }]);
    } finally {
      await db.close();
    }
  });

  it("allows a declared view to read columns/tables added in the same migrate() and rejects invalid views atomically", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const v1 = table("orders", { id: column.integer().unique(), total: column.integer() });
      await db.migrate(schema([v1]));
      await db.execute("INSERT INTO orders VALUES (1, 50)");

      const v2 = table("orders", {
        id: column.integer().unique(),
        total: column.integer(),
        tag: column.string().backfill("std"),
      });
      const summary = view("order_summary", {
        sql: "SELECT id, tag FROM orders",
        columns: { id: column.integer(), tag: column.string() },
      });
      await db.migrate(schema([v2], { views: [summary] }));
      expect((await db.query("SELECT * FROM order_summary")).rows()).toEqual([
        { id: 1, tag: "std" },
      ]);

      // Invalid view fails atomically without adding the new column.
      const v3 = table("orders", {
        id: column.integer().unique(),
        total: column.integer(),
        tag: column.string().backfill("std"),
        extra: column.string().nullable(),
      });
      const badView = view("broken", {
        sql: "SELECT id, nonexistent FROM orders",
        columns: { id: column.integer(), nonexistent: column.string() },
      });
      await expect(db.migrate(schema([v3], { views: [summary, badView] }))).rejects.toMatchObject({
        sqlState: "42703",
      });
      expect((await db.query("SELECT * FROM orders")).columns.map((c) => c.name)).toEqual([
        "id",
        "total",
        "tag",
      ]);
    } finally {
      await db.close();
    }
  });
});
