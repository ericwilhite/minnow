import { describe, expect, it } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import {
  autocommit,
  batch,
  column as writeCol,
  Harness,
  INT,
  ints,
  rowsOf,
  tableInput,
} from "../write/test-support.js";

describe("multi-table migrate() memtable flush deadlock regression", () => {
  it("flushes cleanly without deadlock after creating 2+ indexed tables in one db.migrate() and inserting 60k rows", async () => {
    const orders = table(
      "orders",
      {
        id: column.integer().unique(),
        customer_id: column.integer(),
        note: column.string(),
      },
      { indexes: [{ name: "idx_orders_customer", columns: ["customer_id"] }] },
    );
    const events = table(
      "events",
      {
        id: column.integer().unique(),
        kind: column.string(),
        payload: column.string(),
      },
      { indexes: [{ name: "idx_events_kind", columns: ["kind"] }] },
    );
    const appSchema = schema([orders, events]);

    const backend = new MemoryBackend();
    const db = await MinnowDatabase.open({ backend });
    try {
      const migrated = await db.migrate(appSchema);
      expect(migrated.steps.length).toBeGreaterThanOrEqual(2);

      // Insert 60,000 rows (30,000 into each table) with enough payload width to freeze and flush
      // multiple memtables per table.
      const pad = "x".repeat(300);
      const batchSize = 1_000;
      const rowsPerTable = 30_000;
      for (let start = 0; start < rowsPerTable; start += batchSize) {
        const orderPlaceholders: string[] = [];
        const orderParams: Array<number | string> = [];
        const eventPlaceholders: string[] = [];
        const eventParams: Array<number | string> = [];
        for (let i = 0; i < batchSize; i++) {
          const id = start + i + 1;
          const base = i * 3;
          orderPlaceholders.push(
            `($${String(base + 1)}, $${String(base + 2)}, $${String(base + 3)})`,
          );
          orderParams.push(id, id % 1000, `o-${String(id)}-${pad}`);
          eventPlaceholders.push(
            `($${String(base + 1)}, $${String(base + 2)}, $${String(base + 3)})`,
          );
          eventParams.push(id, `k${String(id % 50)}`, `e-${String(id)}-${pad}`);
        }
        await db.execute(
          `INSERT INTO orders (id, customer_id, note) VALUES ${orderPlaceholders.join(", ")}`,
          orderParams,
        );
        await db.execute(
          `INSERT INTO events (id, kind, payload) VALUES ${eventPlaceholders.join(", ")}`,
          eventParams,
        );
      }

      // Let background flushes settle briefly and inspect storage stats.
      let stats = await db.storageStats();
      for (
        let wait = 0;
        wait < 20 && (stats.frozenMemtables > 0 || stats.levelZeroRuns === 0);
        wait++
      ) {
        await new Promise((resolve) => setTimeout(resolve, 25));
        stats = await db.storageStats();
      }
      expect(stats.levelZeroRuns).toBeGreaterThan(0);
      expect(stats.backpressure).toBe(false);
      // Bounded WAL (does not accumulate unboundedly due to deadlocked flushes).
      expect(stats.logBytes).toBeLessThan(64 * 1024 * 1024);

      const orderCount = (await db.query<{ c: number }>("SELECT COUNT(*) AS c FROM orders")).rows();
      const eventCount = (await db.query<{ c: number }>("SELECT COUNT(*) AS c FROM events")).rows();
      expect(Number(orderCount[0]?.c)).toBe(rowsPerTable);
      expect(Number(eventCount[0]?.c)).toBe(rowsPerTable);

      const indexedOrder = (
        await db.query<{ id: number }>("SELECT id FROM orders WHERE customer_id = 42 ORDER BY id")
      ).rows();
      expect(indexedOrder.length).toBe(30);
    } finally {
      await db.close();
    }

    // Reopen and verify all 60k rows and secondary indexes survived cleanly.
    const reopened = await MinnowDatabase.open({ backend });
    try {
      const orderCount = (
        await reopened.query<{ c: number }>("SELECT COUNT(*) AS c FROM orders")
      ).rows();
      const eventCount = (
        await reopened.query<{ c: number }>("SELECT COUNT(*) AS c FROM events")
      ).rows();
      expect(Number(orderCount[0]?.c)).toBe(30_000);
      expect(Number(eventCount[0]?.c)).toBe(30_000);

      const indexedEvent = (
        await reopened.query<{ id: number }>(
          "SELECT id FROM events WHERE kind = 'k7' ORDER BY id LIMIT 5",
        )
      ).rows();
      expect(indexedEvent.map((row) => row.id)).toEqual([7, 57, 107, 157, 207]);
      const integrity = await reopened.checkIntegrity();
      expect(integrity.ok).toBe(true);
    } finally {
      await reopened.close();
    }
  }, 60_000);

  it("co-flushes cleanly without deadlock when 2 pre-existing populated tables both get new indexes in one db.migrate()", async () => {
    const v1 = schema([
      table("accounts", {
        id: column.integer().unique(),
        email: column.string(),
        bio: column.string(),
      }),
      table("ledger", {
        id: column.integer().unique(),
        account_id: column.integer(),
        memo: column.string(),
      }),
    ]);

    const v2 = schema([
      table(
        "accounts",
        {
          id: column.integer().unique(),
          email: column.string(),
          bio: column.string(),
        },
        { indexes: [{ name: "idx_accounts_email", columns: ["email"] }] },
      ),
      table(
        "ledger",
        {
          id: column.integer().unique(),
          account_id: column.integer(),
          memo: column.string(),
        },
        { indexes: [{ name: "idx_ledger_account", columns: ["account_id"] }] },
      ),
    ]);

    const backend = new MemoryBackend();
    const db = await MinnowDatabase.open({ backend });
    try {
      await db.migrate(v1);

      const pad = "m".repeat(450);
      const insertBatch = async (
        tableName: string,
        cols: string,
        from: number,
        count: number,
        rowFn: (id: number) => [number | string, number | string, number | string],
      ) => {
        const placeholders: string[] = [];
        const params: Array<number | string> = [];
        for (let i = 0; i < count; i++) {
          const base = i * 3;
          placeholders.push(`($${String(base + 1)}, $${String(base + 2)}, $${String(base + 3)})`);
          params.push(...rowFn(from + i));
        }
        await db.execute(
          `INSERT INTO ${tableName} (${cols}) VALUES ${placeholders.join(", ")}`,
          params,
        );
      };

      // Populate both tables BEFORE adding secondary indexes.
      for (let start = 1; start <= 4_000; start += 1_000) {
        await insertBatch("accounts", "id, email, bio", start, 1_000, (id) => [
          id,
          `user${String(id)}@example.com`,
          pad,
        ]);
        await insertBatch("ledger", "id, account_id, memo", start, 1_000, (id) => [
          id,
          ((id - 1) % 500) + 1,
          pad,
        ]);
      }

      // Single migrate() commit adds secondary indexes to BOTH populated tables simultaneously.
      const migrated = await db.migrate(v2);
      expect(migrated.steps.filter((s) => s.kind === "create-index")).toHaveLength(2);

      // Continue writing enough rows to force memtable freezes & background co-flushes across both tables.
      for (let start = 4_001; start <= 24_000; start += 1_000) {
        await insertBatch("accounts", "id, email, bio", start, 1_000, (id) => [
          id,
          `user${String(id)}@example.com`,
          pad,
        ]);
        await insertBatch("ledger", "id, account_id, memo", start, 1_000, (id) => [
          id,
          ((id - 1) % 500) + 1,
          pad,
        ]);
      }

      let stats = await db.storageStats();
      for (
        let wait = 0;
        wait < 20 && (stats.frozenMemtables > 0 || stats.levelZeroRuns === 0);
        wait++
      ) {
        await new Promise((resolve) => setTimeout(resolve, 25));
        stats = await db.storageStats();
      }
      expect(stats.backpressure).toBe(false);
      expect(stats.levelZeroRuns).toBeGreaterThan(0);

      // Query through both newly created secondary indexes (covering pre-migration AND post-migration rows).
      const preAccount = (
        await db.query<{ id: number }>("SELECT id FROM accounts WHERE email = 'user42@example.com'")
      ).rows();
      expect(preAccount.map((r) => r.id)).toEqual([42]);

      const postAccount = (
        await db.query<{ id: number }>(
          "SELECT id FROM accounts WHERE email = 'user23999@example.com'",
        )
      ).rows();
      expect(postAccount.map((r) => r.id)).toEqual([23999]);

      const ledgerEntries = (
        await db.query<{ c: number }>("SELECT COUNT(*) AS c FROM ledger WHERE account_id = 7")
      ).rows();
      expect(Number(ledgerEntries[0]?.c)).toBe(48);

      const integrity = await db.checkIntegrity();
      expect(integrity.ok).toBe(true);
    } finally {
      await db.close();
    }

    // Reopen and verify durability and index consistency.
    const reopened = await MinnowDatabase.open({ backend });
    try {
      const preAccount = (
        await reopened.query<{ id: number }>(
          "SELECT id FROM accounts WHERE email = 'user42@example.com'",
        )
      ).rows();
      expect(preAccount.map((r) => r.id)).toEqual([42]);

      const postAccount = (
        await reopened.query<{ id: number }>(
          "SELECT id FROM accounts WHERE email = 'user23999@example.com'",
        )
      ).rows();
      expect(postAccount.map((r) => r.id)).toEqual([23999]);

      const ledgerEntries = (
        await reopened.query<{ c: number }>("SELECT COUNT(*) AS c FROM ledger WHERE account_id = 7")
      ).rows();
      expect(Number(ledgerEntries[0]?.c)).toBe(48);

      const integrity = await reopened.checkIntegrity();
      expect(integrity.ok).toBe(true);
    } finally {
      await reopened.close();
    }
  }, 60_000);

  it("recycleLog() co-flushes 2 pre-existing tables indexed in the same commit without abandoning", async () => {
    const harness = new Harness("strict", "memory", 4, undefined, { merges: { mode: "off" } });
    const path = await harness.open();
    let t1 = 0;
    let t2 = 0;
    await autocommit(path, async (s) => {
      t1 =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("a", [writeCol("id", INT, false), writeCol("v", INT)]),
          })
        ).id ?? 0;
      t2 =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("b", [writeCol("id", INT, false), writeCol("v", INT)]),
          })
        ).id ?? 0;
    });
    await autocommit(path, async (s) => {
      await s.table(t1).insert(batch(ints([1, 2, 3, 4]), ints([10, 20, 30, 40])), null);
      await s.table(t2).insert(batch(ints([1, 2, 3, 4]), ints([11, 22, 33, 44])), null);
    });
    await autocommit(path, async (s) => {
      await s.table(t1).insert(batch(ints([5]), ints([50])), null);
      await s.table(t2).insert(batch(ints([5]), ints([55])), null);
    });
    await path.quiesce();

    // Add secondary indexes to BOTH pre-existing populated tables in one atomic commit.
    const c1 = path.catalog.table(t1)?.columns[1]?.id;
    const c2 = path.catalog.table(t2)?.columns[1]?.id;
    if (c1 === undefined || c2 === undefined) throw new Error("missing v columns");
    await autocommit(path, async (s) => {
      await s.changeCatalog({
        kind: "createIndex",
        index: { tableId: t1, name: "a_v", columnIds: [c1], unique: false, role: "secondary" },
      });
      await s.changeCatalog({
        kind: "createIndex",
        index: { tableId: t2, name: "b_v", columnIds: [c2], unique: false, role: "secondary" },
      });
    });

    await path.recycleLog();
    expect(path.maintenance.recycles).toBe(1);
    expect(path.maintenance.recyclesAbandoned).toBe(0);
    await harness.space.audit();

    const reopened = await harness.reopen();
    const view = reopened.pin();
    try {
      expect((await rowsOf(view, t1)).length).toBe(5);
      expect((await rowsOf(view, t2)).length).toBe(5);
    } finally {
      view.release();
    }
    const integrity = await reopened.checkIntegrity();
    expect(integrity.ok).toBe(true);
    await harness.close();
  });
});
