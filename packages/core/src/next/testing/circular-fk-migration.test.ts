import { describe, expect, it } from "vitest";
import { column, isDestructiveStep, planMigration, schema, table } from "../../engine/schema.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { Catalog } from "../write/catalog.js";
import { column as writeCol, INT, tableInput } from "../write/test-support.js";

function sqlStateOf(error: unknown): string | undefined {
  return (error as { sqlState?: string } | null | undefined)?.sqlState;
}

describe("circular foreign keys in single-pass migrate()", () => {
  it("migrates 2-table enforced circular FKs in one pass without mutating inputs, enforces them, is idempotent, and survives reopen", async () => {
    const customers = table("customers", {
      id: column.integer().unique(),
      name: column.string(),
      last_order_id: column
        .integer()
        .nullable()
        .references("orders", "id", { onDelete: "set null" }),
    });
    const orders = table("orders", {
      id: column.integer().unique(),
      customer_id: column.integer().references("customers", "id", { onDelete: "restrict" }),
      total: column.integer(),
    });
    const appSchema = schema([customers, orders]);

    // Planner strips only forward references on create-table and defers alter-foreign-keys.
    const planned = planMigration({ tables: [], views: [] }, appSchema);
    expect(planned.steps.some(isDestructiveStep)).toBe(false);
    expect(planned.steps.filter((s) => s.kind === "create-table")).toHaveLength(2);
    expect(planned.steps.filter((s) => s.kind === "alter-foreign-keys")).toHaveLength(1);
    // Original table definitions remain completely untouched.
    expect(customers.columns.last_order_id.reference).toEqual({
      table: "orders",
      column: "id",
      onDelete: "set null",
      enforced: true,
    });
    expect(orders.columns.customer_id.reference).toEqual({
      table: "customers",
      column: "id",
      onDelete: "restrict",
      enforced: true,
    });

    const backend = new MemoryBackend();
    const db = await MinnowDatabase.open({ backend });
    try {
      const first = await db.migrate(appSchema);
      expect(first.steps.length).toBeGreaterThanOrEqual(3);

      // Re-running with the identical schema must be 100% idempotent (0 steps).
      const second = await db.migrate(appSchema);
      expect(second.steps).toEqual([]);

      // Enforced FK rejects missing parent on orders -> customers.
      await expect(
        db.execute("INSERT INTO orders (id, customer_id, total) VALUES (10, 999, 50)"),
      ).rejects.toSatisfy((err: unknown) => sqlStateOf(err) === "23503");

      // Enforced FK rejects missing parent on customers -> orders.
      await expect(
        db.execute("INSERT INTO customers (id, name, last_order_id) VALUES (1, 'Alice', 999)"),
      ).rejects.toSatisfy((err: unknown) => sqlStateOf(err) === "23503");

      // Valid mutual cycle insertion works via NULL then UPDATE.
      await db.execute("INSERT INTO customers (id, name, last_order_id) VALUES (1, 'Alice', NULL)");
      await db.execute("INSERT INTO orders (id, customer_id, total) VALUES (10, 1, 100)");
      await db.execute("UPDATE customers SET last_order_id = 10 WHERE id = 1");

      // ON DELETE RESTRICT blocks deleting referenced customer (PostgreSQL 18: 23001).
      await expect(db.execute("DELETE FROM customers WHERE id = 1")).rejects.toSatisfy(
        (err: unknown) => sqlStateOf(err) === "23001",
      );

      // ON DELETE SET NULL clears customers.last_order_id when order 10 is deleted.
      await db.execute("DELETE FROM orders WHERE id = 10");
      const afterDelete = await db.query("SELECT id, last_order_id FROM customers WHERE id = 1");
      expect(afterDelete.rows()).toEqual([{ id: 1, last_order_id: null }]);
    } finally {
      await db.close();
    }

    // Reopen from persisted backend and verify FKs + idempotency survive WAL replay.
    const reopened = await MinnowDatabase.open({ backend });
    try {
      expect((await reopened.migrate(appSchema)).steps).toEqual([]);
      await expect(
        reopened.execute("INSERT INTO orders (id, customer_id, total) VALUES (20, 888, 10)"),
      ).rejects.toSatisfy((err: unknown) => sqlStateOf(err) === "23503");
      await expect(
        reopened.execute("UPDATE customers SET last_order_id = 888 WHERE id = 1"),
      ).rejects.toSatisfy((err: unknown) => sqlStateOf(err) === "23503");
    } finally {
      await reopened.close();
    }
  });

  it("migrates 2-table table-level composite circular FKs and informational circular FKs", async () => {
    const tA = table(
      "a",
      {
        k1: column.integer(),
        k2: column.integer(),
        b1: column.integer().nullable(),
        b2: column.integer().nullable(),
      },
      {
        primaryKey: ["k1", "k2"],
        foreignKeys: [
          {
            name: "a_to_b_fkey",
            columns: ["b1", "b2"],
            references: { table: "b", columns: ["k1", "k2"] },
            onDelete: "set null",
          },
        ],
      },
    );
    const tB = table(
      "b",
      {
        k1: column.integer(),
        k2: column.integer(),
        a1: column.integer().nullable(),
        a2: column.integer().nullable(),
      },
      {
        primaryKey: ["k1", "k2"],
        foreignKeys: [
          {
            name: "b_to_a_fkey",
            columns: ["a1", "a2"],
            references: { table: "a", columns: ["k1", "k2"] },
            enforced: false,
          },
        ],
      },
    );
    const s = schema([tA, tB]);
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.migrate(s);
      expect((await db.migrate(s)).steps).toEqual([]);
      // Table-level definitions untouched.
      expect(tA.foreignKeys).toHaveLength(1);
      expect(tB.foreignKeys).toHaveLength(1);

      // Enforced a -> b rejects bogus reference.
      await expect(
        db.execute("INSERT INTO a (k1, k2, b1, b2) VALUES (1, 1, 9, 9)"),
      ).rejects.toSatisfy((err: unknown) => sqlStateOf(err) === "23503");

      // Informational b -> a allows unverified reference.
      await db.execute("INSERT INTO b (k1, k2, a1, a2) VALUES (2, 2, 99, 99)");
      await db.execute("INSERT INTO a (k1, k2, b1, b2) VALUES (1, 1, 2, 2)");
    } finally {
      await db.close();
    }
  });

  it("migrates 3-table circular FKs (a -> b -> c -> a) in a single pass", async () => {
    const a = table("node_a", {
      id: column.integer().unique(),
      b_id: column.integer().nullable().references("node_b", "id"),
    });
    const b = table("node_b", {
      id: column.integer().unique(),
      c_id: column.integer().nullable().references("node_c", "id"),
    });
    const c = table("node_c", {
      id: column.integer().unique(),
      a_id: column.integer().nullable().references("node_a", "id"),
    });
    const triSchema = schema([a, b, c]);

    const backend = new MemoryBackend();
    const db = await MinnowDatabase.open({ backend });
    try {
      await db.migrate(triSchema);
      expect((await db.migrate(triSchema)).steps).toEqual([]);

      await expect(db.execute("INSERT INTO node_a (id, b_id) VALUES (1, 99)")).rejects.toSatisfy(
        (err: unknown) => sqlStateOf(err) === "23503",
      );
      await expect(db.execute("INSERT INTO node_b (id, c_id) VALUES (1, 99)")).rejects.toSatisfy(
        (err: unknown) => sqlStateOf(err) === "23503",
      );
      await expect(db.execute("INSERT INTO node_c (id, a_id) VALUES (1, 99)")).rejects.toSatisfy(
        (err: unknown) => sqlStateOf(err) === "23503",
      );

      await db.execute("INSERT INTO node_a (id, b_id) VALUES (1, NULL)");
      await db.execute("INSERT INTO node_b (id, c_id) VALUES (2, NULL)");
      await db.execute("INSERT INTO node_c (id, a_id) VALUES (3, 1)");
      await db.execute("UPDATE node_b SET c_id = 3 WHERE id = 2");
      await db.execute("UPDATE node_a SET b_id = 2 WHERE id = 1");
    } finally {
      await db.close();
    }

    const reopened = await MinnowDatabase.open({ backend });
    try {
      expect((await reopened.migrate(triSchema)).steps).toEqual([]);
      expect((await reopened.query("SELECT id, b_id FROM node_a")).rows()).toEqual([
        { id: 1, b_id: 2 },
      ]);
    } finally {
      await reopened.close();
    }
  });

  it("keeps self-referencing foreign keys inline on create-table", async () => {
    const employees = table("employees", {
      id: column.integer().unique(),
      manager_id: column.integer().nullable().references("employees", "id"),
    });
    const s = schema([employees]);

    const plan = planMigration({ tables: [], views: [] }, s);
    expect(plan.steps.map((step) => step.kind)).toEqual(["create-table"]);

    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.migrate(s);
      expect((await db.migrate(s)).steps).toEqual([]);
      await expect(
        db.execute("INSERT INTO employees (id, manager_id) VALUES (1, 99)"),
      ).rejects.toSatisfy((err: unknown) => sqlStateOf(err) === "23503");
      await db.execute("INSERT INTO employees (id, manager_id) VALUES (1, NULL)");
      await db.execute("INSERT INTO employees (id, manager_id) VALUES (2, 1)");
    } finally {
      await db.close();
    }
  });

  it("supports existing tables adding mutual enforced FKs and validates existing rows", async () => {
    const v1 = schema([
      table("alpha", {
        id: column.integer().unique(),
        beta_id: column.integer().nullable(),
      }),
      table("beta", {
        id: column.integer().unique(),
        alpha_id: column.integer().nullable(),
      }),
    ]);
    const v2 = schema([
      table("alpha", {
        id: column.integer().unique(),
        beta_id: column.integer().nullable().references("beta", "id"),
      }),
      table("beta", {
        id: column.integer().unique(),
        alpha_id: column.integer().nullable().references("alpha", "id"),
      }),
    ]);

    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.migrate(v1);
      await db.execute("INSERT INTO alpha (id, beta_id) VALUES (1, 999)");
      await db.execute("INSERT INTO beta (id, alpha_id) VALUES (2, 1)");

      // Invalid existing row must reject the migration with 23503.
      await expect(db.migrate(v2)).rejects.toSatisfy((err: unknown) => sqlStateOf(err) === "23503");

      // Fix the row so both mutual FKs are satisfied, then migrate succeeds.
      await db.execute("UPDATE alpha SET beta_id = 2 WHERE id = 1");
      await db.migrate(v2);
      expect((await db.migrate(v2)).steps).toEqual([]);

      // New invalid writes are rejected.
      await expect(db.execute("INSERT INTO alpha (id, beta_id) VALUES (3, 777)")).rejects.toSatisfy(
        (err: unknown) => sqlStateOf(err) === "23503",
      );
      await expect(db.execute("INSERT INTO beta (id, alpha_id) VALUES (4, 777)")).rejects.toSatisfy(
        (err: unknown) => sqlStateOf(err) === "23503",
      );
    } finally {
      await db.close();
    }
  });

  it("supports mutual FKs between an existing table and a newly created table in either order", async () => {
    for (const order of ["new-first", "existing-first"] as const) {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        await db.migrate(
          schema([
            table("existing_t", {
              id: column.integer().unique(),
              new_id: column.integer().nullable(),
            }),
          ]),
        );
        const existingWithFk = table("existing_t", {
          id: column.integer().unique(),
          new_id: column.integer().nullable().references("new_t", "id"),
        });
        const newWithFk = table("new_t", {
          id: column.integer().unique(),
          existing_id: column.integer().nullable().references("existing_t", "id"),
        });
        const nextSchema =
          order === "new-first"
            ? schema([newWithFk, existingWithFk])
            : schema([existingWithFk, newWithFk]);

        await db.migrate(nextSchema);
        expect((await db.migrate(nextSchema)).steps).toEqual([]);

        await expect(
          db.execute("INSERT INTO existing_t (id, new_id) VALUES (1, 99)"),
        ).rejects.toSatisfy((err: unknown) => sqlStateOf(err) === "23503");
        await expect(
          db.execute("INSERT INTO new_t (id, existing_id) VALUES (1, 99)"),
        ).rejects.toSatisfy((err: unknown) => sqlStateOf(err) === "23503");
      } finally {
        await db.close();
      }
    }
  });

  it("keeps direct unvalidated Catalog.change() guarded against adding enforced FKs", () => {
    let cat = Catalog.empty();
    cat = cat.change(
      { kind: "createTable", table: tableInput("p", [writeCol("id", INT, false)]) },
      1,
    ).catalog;
    cat = cat.change(
      {
        kind: "createTable",
        table: tableInput("c", [writeCol("id", INT, false), writeCol("pid", INT, true)]),
      },
      2,
    ).catalog;
    const p = cat.tableByName("p");
    const c = cat.tableByName("c");
    if (p === undefined || c === undefined || p.primaryKey === null) {
      throw new Error("Expected tables p and c with primary keys");
    }
    expect(() =>
      cat.change(
        {
          kind: "alterTable",
          tableId: c.id,
          table: {
            name: c.name,
            columns: c.columns.map((col) => ({
              id: col.id,
              name: col.name,
              type: col.type,
              declared: col.declared,
              nullable: col.nullable,
              defaultSql: col.defaultSql,
              generatedSql: col.generatedSql,
              identitySequence: col.identitySequence,
              missing: col.missing,
            })),
            primaryKey: [0],
            unique: [],
            checks: [],
            foreignKeys: [
              {
                name: "c_pid_fkey",
                columns: [1],
                parentTableId: p.id,
                parentIndexId: "primary",
                onDelete: "restrict",
                enforced: true,
              },
            ],
          },
        },
        3,
      ),
    ).toThrow(/Changing enforced foreign keys requires data validation/);
  });
});
