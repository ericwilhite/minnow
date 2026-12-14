/**
 * PostgreSQL differential tests for UPDATE and DELETE with correlated subqueries in WHERE
 * (EXISTS, NOT EXISTS, IN, NOT IN, correlated scalar subqueries, UPDATE ... FROM, DELETE ... USING,
 * RETURNING, NULL join keys, empty inner tables, and multiple matching inner rows).
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { resultCell } from "../owner/result.js";

let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
});

async function executeObjects(
  db: MinnowDatabase,
  sql: string,
): Promise<Array<Record<string, unknown>>> {
  const res = await db.execute(sql);
  const rows: Array<Record<string, unknown>> = [];
  for (let r = 0; r < res.rowCount; r++) {
    const obj: Record<string, unknown> = {};
    for (let c = 0; c < res.columns.length; c++) {
      const col = res.columns[c];
      if (col !== undefined) obj[col.name] = resultCell(res, r, c);
    }
    rows.push(obj);
  }
  return rows;
}

async function runDiff(
  setup: readonly string[],
  mutation: string,
  verifyQueries: readonly string[],
  hasReturning = false,
): Promise<void> {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
  try {
    for (const stmt of setup) {
      await db.execute(stmt);
      await pg.exec(stmt);
    }
    if (hasReturning) {
      const minnowRet = await executeObjects(db, mutation);
      const pgRet = (await pg.query(mutation)).rows as Array<Record<string, unknown>>;
      const sortRows = (rows: Array<Record<string, unknown>>) =>
        [...rows].sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)));
      expect(sortRows(minnowRet), `RETURNING mismatch for: ${mutation}`).toEqual(sortRows(pgRet));
    } else {
      await db.execute(mutation);
      await pg.exec(mutation);
    }
    for (const checkSql of verifyQueries) {
      const minnowRows = await executeObjects(db, checkSql);
      const pgRows = (await pg.query(checkSql)).rows;
      expect(minnowRows, `state mismatch after: ${mutation}\ncheck: ${checkSql}`).toEqual(pgRows);
    }
  } finally {
    await db.close();
  }
}

const BASE_SCHEMA = [
  "CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT NOT NULL, status TEXT, score INTEGER)",
  "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, amount INTEGER, tag TEXT)",
  "CREATE TABLE empty_orders (id INTEGER PRIMARY KEY, customer_id INTEGER, amount INTEGER)",
  "CREATE TABLE adjustments (id INTEGER PRIMARY KEY, customer_id INTEGER, delta INTEGER NOT NULL, label TEXT)",
  "INSERT INTO customers VALUES (1, 'Ada', 'active', 10), (2, 'Bo', 'active', 20), (3, 'Cy', 'active', 30), (4, 'Di', 'active', NULL), (5, 'Ed', 'active', 50)",
  // Customer 1 has multiple orders (tests no duplicate target updates/deletes), customer 2 has 1 order,
  // customer 3 has none, order 105 has NULL customer_id, order 106 references non-existent customer 99.
  "INSERT INTO orders VALUES (100, 1, 25, 'vip'), (101, 1, 75, 'vip'), (102, 1, 50, 'std'), (103, 2, 20, 'std'), (104, 4, 40, 'vip'), (105, NULL, 100, 'vip'), (106, 99, 10, 'vip')",
  "INSERT INTO adjustments VALUES (1, 1, 5, 'bonus'), (2, 2, 10, 'promo'), (3, 3, 15, 'manual'), (4, 5, 20, 'manual')",
];

describe("UPDATE and DELETE with correlated subqueries (PGlite differential)", () => {
  it("UPDATE with correlated WHERE EXISTS (including multiple inner matches)", async () => {
    await runDiff(
      BASE_SCHEMA,
      "UPDATE customers SET status = 'has_orders' WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = customers.id)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
  });

  it("UPDATE with aliased target and correlated WHERE EXISTS + RETURNING", async () => {
    await runDiff(
      BASE_SCHEMA,
      "UPDATE customers AS c SET score = COALESCE(c.score, 0) + 100 WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id AND o.tag = 'vip') RETURNING c.id, c.score",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
      true,
    );
  });

  it("UPDATE with correlated WHERE NOT EXISTS (NULL join keys and empty inner table)", async () => {
    await runDiff(
      BASE_SCHEMA,
      "UPDATE customers SET status = 'no_orders' WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = customers.id)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
    await runDiff(
      BASE_SCHEMA,
      "UPDATE customers SET status = 'all_unmatched' WHERE NOT EXISTS (SELECT 1 FROM empty_orders eo WHERE eo.customer_id = customers.id)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
    await runDiff(
      BASE_SCHEMA,
      "UPDATE customers SET status = 'none_matched' WHERE EXISTS (SELECT 1 FROM empty_orders eo WHERE eo.customer_id = customers.id)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
  });

  it("UPDATE with correlated scalar subquery in WHERE", async () => {
    await runDiff(
      BASE_SCHEMA,
      "UPDATE customers SET status = 'exact_match' WHERE score = (SELECT MAX(o.amount) FROM orders o WHERE o.customer_id = customers.id)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
  });

  it("UPDATE with subqueries in both SET and WHERE", async () => {
    await runDiff(
      BASE_SCHEMA,
      "UPDATE customers SET score = (SELECT SUM(o.amount) FROM orders o WHERE o.customer_id = customers.id) WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = customers.id) RETURNING id, score",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
      true,
    );
  });

  it("UPDATE with WHERE IN and NOT IN subqueries (including NULLs and empty inner table)", async () => {
    await runDiff(
      BASE_SCHEMA,
      "UPDATE customers SET status = 'in_orders' WHERE id IN (SELECT customer_id FROM orders)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
    // orders.customer_id contains NULL, so NOT IN must match zero rows (PostgreSQL 3VL).
    await runDiff(
      BASE_SCHEMA,
      "UPDATE customers SET status = 'not_in_orders' WHERE id NOT IN (SELECT customer_id FROM orders)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
    // Empty inner table: NOT IN matches all rows.
    await runDiff(
      BASE_SCHEMA,
      "UPDATE customers SET status = 'not_in_empty' WHERE id NOT IN (SELECT customer_id FROM empty_orders)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
  });

  it("UPDATE ... FROM with correlated WHERE EXISTS and RETURNING", async () => {
    await runDiff(
      BASE_SCHEMA,
      "UPDATE customers c SET score = COALESCE(c.score, 0) + a.delta FROM adjustments a WHERE c.id = a.customer_id AND EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id) RETURNING c.id, c.score",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
      true,
    );
  });

  it("DELETE with correlated WHERE EXISTS (multiple inner matches without duplicate target errors)", async () => {
    await runDiff(
      BASE_SCHEMA,
      "DELETE FROM customers WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = customers.id) RETURNING id, name",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
      true,
    );
  });

  it("DELETE with correlated WHERE NOT EXISTS (NULL join keys and empty inner table)", async () => {
    await runDiff(
      BASE_SCHEMA,
      "DELETE FROM customers WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = customers.id) RETURNING id, name",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
      true,
    );
    await runDiff(
      BASE_SCHEMA,
      "DELETE FROM customers WHERE NOT EXISTS (SELECT 1 FROM empty_orders eo WHERE eo.customer_id = customers.id)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
    await runDiff(
      BASE_SCHEMA,
      "DELETE FROM customers WHERE EXISTS (SELECT 1 FROM empty_orders eo WHERE eo.customer_id = customers.id)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
  });

  it("DELETE with correlated scalar subquery in WHERE", async () => {
    await runDiff(
      BASE_SCHEMA,
      "DELETE FROM customers c WHERE c.score = (SELECT MIN(o.amount) FROM orders o WHERE o.customer_id = c.id) RETURNING c.id",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
      true,
    );
  });

  it("DELETE with WHERE IN and NOT IN subqueries (NULLs and empty inner table)", async () => {
    await runDiff(
      BASE_SCHEMA,
      "DELETE FROM customers WHERE id IN (SELECT customer_id FROM orders WHERE tag = 'vip') RETURNING id",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
      true,
    );
    await runDiff(
      BASE_SCHEMA,
      "DELETE FROM customers WHERE id NOT IN (SELECT customer_id FROM orders)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
    await runDiff(
      BASE_SCHEMA,
      "DELETE FROM customers WHERE id NOT IN (SELECT customer_id FROM empty_orders)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
  });

  it("DELETE ... USING with correlated WHERE EXISTS and RETURNING", async () => {
    await runDiff(
      BASE_SCHEMA,
      "DELETE FROM customers c USING adjustments a WHERE c.id = a.customer_id AND EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id AND o.amount >= 20) RETURNING c.id, c.name",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
      true,
    );
  });

  it("UPDATE with SET DEFAULT and correlated WHERE EXISTS", async () => {
    await runDiff(
      [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT DEFAULT 'reset', grp INTEGER)",
        "CREATE TABLE flags (grp INTEGER)",
        "INSERT INTO items VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 10)",
        "INSERT INTO flags VALUES (10), (10)",
      ],
      "UPDATE items SET label = DEFAULT WHERE EXISTS (SELECT 1 FROM flags f WHERE f.grp = items.grp)",
      ["SELECT id, label, grp FROM items ORDER BY id"],
    );
  });

  it("UPDATE and DELETE with unqualified outer column correlation", async () => {
    await runDiff(
      BASE_SCHEMA,
      "UPDATE customers SET status = 'matched_score' WHERE EXISTS (SELECT 1 FROM orders o WHERE o.amount = score)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
    await runDiff(
      BASE_SCHEMA,
      "DELETE FROM customers WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.amount = score)",
      ["SELECT id, name, status, score FROM customers ORDER BY id"],
    );
  });
});
