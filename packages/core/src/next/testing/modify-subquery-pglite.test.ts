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

  it("preserves LIMIT 0 and refuses unsupported LIMIT/OFFSET in correlated EXISTS/IN subqueries", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20)",
      "INSERT INTO u VALUES (1, 1, 10), (2, 1, 20), (3, 2, 20)",
    ];
    // EXISTS (... LIMIT 0) must delete/update zero rows; NOT EXISTS (... LIMIT 0) matches all rows.
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.id LIMIT 0) RETURNING id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.id LIMIT 0) RETURNING id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = 99 WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.id LIMIT 0) RETURNING id, v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = 99 WHERE v = (SELECT MAX(x) FROM u WHERE u.k = t.id LIMIT 0) RETURNING id, v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      for (const stmt of schema) await db.execute(stmt);
      // Correlated EXISTS with OFFSET > 0 or parameterized LIMIT/OFFSET must refuse (0A000).
      await expect(
        db.execute("DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.id OFFSET 1)"),
      ).rejects.toMatchObject({ sqlState: "0A000" });
      await expect(
        db.execute("DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.id LIMIT $1)", [0]),
      ).rejects.toMatchObject({ sqlState: "0A000" });
      await expect(
        db.execute("DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.id OFFSET $1)", [1]),
      ).rejects.toMatchObject({ sqlState: "0A000" });
      // Correlated IN / NOT IN with LIMIT or OFFSET must refuse (0A000) rather than drop it.
      await expect(
        db.execute(
          "DELETE FROM t WHERE v IN (SELECT x FROM u WHERE u.k = t.id ORDER BY x DESC LIMIT 1)",
        ),
      ).rejects.toMatchObject({ sqlState: "0A000" });
      await expect(
        db.execute("DELETE FROM t WHERE v NOT IN (SELECT x FROM u WHERE u.k = t.id LIMIT 0)"),
      ).rejects.toMatchObject({ sqlState: "0A000" });
      // Verify no rows were mutated by any refused statement.
      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("validates EXISTS projection column names without evaluating runtime expressions like 1/0", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "INSERT INTO t VALUES (1, 10)",
      "INSERT INTO u VALUES (1, 1, 10)",
    ];
    // Runtime div-by-zero inside EXISTS projection is never evaluated in PostgreSQL.
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1/0 FROM u WHERE u.k = t.id) RETURNING id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      for (const stmt of schema) {
        await db.execute(stmt);
        await pg.exec(stmt);
      }
      const badMissing = "DELETE FROM t WHERE EXISTS (SELECT missing FROM u WHERE u.k = t.id)";
      await expect(pg.query(badMissing)).rejects.toThrow();
      await expect(db.execute(badMissing)).rejects.toMatchObject({ sqlState: "42703" });

      const badQualified =
        "UPDATE t SET v = 99 WHERE EXISTS (SELECT u.missing FROM u WHERE u.k = t.id)";
      await expect(pg.query(badQualified)).rejects.toThrow();
      await expect(db.execute(badQualified)).rejects.toMatchObject({ sqlState: "42703" });

      const badAlias = "DELETE FROM t WHERE EXISTS (SELECT ghost.id FROM u WHERE u.k = t.id)";
      await expect(pg.query(badAlias)).rejects.toThrow();
      await expect(db.execute(badAlias)).rejects.toMatchObject({ sqlState: "42P01" });

      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("decorrelates subqueries inside FROM/USING JOIN ON clauses", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 1), (2, 2, 2), (3, 3, 1)",
    ];
    await runDiff(
      schema,
      "DELETE FROM t USING u JOIN t b ON u.k = b.id AND EXISTS (SELECT 1 FROM u u2 WHERE u2.k = b.id AND u2.x = 2) WHERE t.id = b.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 100 FROM u JOIN t b ON u.k = b.id AND EXISTS (SELECT 1 FROM u u2 WHERE u2.k = b.id AND u2.x = 2) WHERE t.id = b.id RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
  });

  it("does not raise 21000 from a SET scalar subquery on rows filtered out by WHERE EXISTS", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      // Row 1 has 2 matching rows in u (would trigger 21000 if not filtered out by WHERE).
      // Row 2 has 1 matching row with x = 3.
      "INSERT INTO t VALUES (1, 10), (2, 20)",
      "INSERT INTO u VALUES (1, 1, 1), (2, 1, 2), (3, 2, 3)",
    ];
    await runDiff(
      schema,
      "UPDATE t SET v = (SELECT x FROM u WHERE u.k = t.id) WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.id AND u.x = 3) RETURNING id, v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = (SELECT x FROM u WHERE u.k = t.id) WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.id AND u.x = 999) RETURNING id, v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
  });

  it("refuses LIMIT/OFFSET in top-level correlated ANY/ALL and parameterized LIMIT/OFFSET in correlated scalar subqueries", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
      "INSERT INTO u VALUES (1, 1, 10), (2, 2, 99), (3, 3, 30)",
    ];
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      for (const stmt of schema) await db.execute(stmt);
      for (const [sql, params] of [
        ["DELETE FROM t WHERE v = ANY (SELECT x FROM u WHERE u.k = t.id LIMIT 0) RETURNING id", []],
        [
          "DELETE FROM t WHERE v = ALL (SELECT x FROM u WHERE u.k = t.id OFFSET 1) RETURNING id",
          [],
        ],
        [
          "DELETE FROM t WHERE v = ANY (SELECT x FROM u WHERE u.k = t.id ORDER BY x DESC LIMIT 1) RETURNING id",
          [],
        ],
        [
          "DELETE FROM t WHERE v = ANY (SELECT x FROM u WHERE u.k = t.id LIMIT $1) RETURNING id",
          [0],
        ],
        [
          "DELETE FROM t WHERE (SELECT MAX(x) FROM u WHERE u.k = t.id LIMIT $1) IS NULL RETURNING id",
          [-1],
        ],
        [
          "DELETE FROM t WHERE (SELECT MAX(x) FROM u WHERE u.k = t.id OFFSET $1) IS NULL RETURNING id",
          [-1],
        ],
        [
          "DELETE FROM t WHERE EXISTS (SELECT COUNT(*) FROM u WHERE u.k = t.id LIMIT $1) RETURNING id",
          [-1],
        ],
      ] as const) {
        await expect(
          db.execute(sql, [...params] as never),
          `should refuse with 0A000: ${sql}`,
        ).rejects.toMatchObject({ sqlState: "0A000" });
      }
      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
        { id: 4, v: 40 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("validates nested subqueries, derived tables, aggregate shortcuts, and operator types inside EXISTS", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20)",
      "INSERT INTO u VALUES (1, 1, 10)",
    ];
    // Valid aggregate EXISTS, derived-table wildcard EXISTS, and 1/0 projection still match PGlite.
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT COUNT(*) FROM u WHERE u.k = t.id) RETURNING id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT q.id FROM (SELECT * FROM u) q WHERE q.k = t.id) RETURNING id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      for (const stmt of schema) {
        await db.execute(stmt);
        await pg.exec(stmt);
      }
      for (const [sql, expectedState] of [
        [
          "DELETE FROM t WHERE EXISTS (SELECT (SELECT missing) FROM u WHERE u.k = t.id) RETURNING id",
          "42703",
        ],
        [
          "DELETE FROM t WHERE EXISTS (SELECT (SELECT 1 FROM z) FROM u WHERE u.k = t.id) RETURNING id",
          "42P01",
        ],
        [
          "DELETE FROM t WHERE EXISTS (SELECT missing FROM (SELECT * FROM u) q WHERE q.k = t.id) RETURNING id",
          "42703",
        ],
        [
          "DELETE FROM t WHERE EXISTS (SELECT COUNT(*) FROM u WHERE missing = t.id) RETURNING id",
          "42703",
        ],
        [
          "DELETE FROM t WHERE EXISTS (SELECT COUNT(*) FROM z WHERE k = t.id) RETURNING id",
          "42P01",
        ],
        [
          "DELETE FROM t WHERE EXISTS (SELECT u.x + true FROM u WHERE u.k = t.id) RETURNING id",
          "42883",
        ],
      ] as const) {
        await expect(pg.query(sql), `pg should reject: ${sql}`).rejects.toThrow();
        await expect(
          db.execute(sql),
          `minnow should reject (${expectedState}): ${sql}`,
        ).rejects.toMatchObject({ sqlState: expectedState });
      }
      // Verify no rows were deleted by any invalid statement.
      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("rejects forward join references in JOIN ON subqueries and preserves NULL-extended rows before FULL JOIN", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
      "INSERT INTO u VALUES (1, 1, 10), (2, 3, 30)",
    ];
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      for (const stmt of schema) {
        await db.execute(stmt);
        await pg.exec(stmt);
      }
      // Forward reference to later join alias `c` inside earlier JOIN ON EXISTS must fail with 42P01.
      const fwdSql =
        "DELETE FROM t USING u JOIN t b ON u.k = b.id AND EXISTS (SELECT 1 FROM t a WHERE a.id = c.id) JOIN t c ON c.id = b.id WHERE t.id = u.k RETURNING t.id";
      await expect(pg.query(fwdSql)).rejects.toThrow();
      await expect(db.execute(fwdSql)).rejects.toMatchObject({ sqlState: "42P01" });
      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
        { id: 4, v: 40 },
      ]);

      // INNER JOIN ON (... AND EXISTS (...)) followed by FULL JOIN must preserve NULL-extended rows!
      const fullJoinSql =
        "SELECT u.id AS uid, b.id AS bid, c.id AS cid FROM u JOIN t b ON u.k = b.id AND EXISTS (SELECT 1 FROM t) FULL JOIN t c ON c.id = b.id ORDER BY c.id NULLS LAST, u.id NULLS LAST";
      const minnowRows = await executeObjects(db, fullJoinSql);
      const pgRows = (await pg.query(fullJoinSql)).rows;
      expect(minnowRows).toEqual(pgRows);
    } finally {
      await db.close();
    }
  });
});
