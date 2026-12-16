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

  it("refuses LIMIT/OFFSET in top-level correlated ANY/ALL and correlated aggregate EXISTS", async () => {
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

  const PARAMETERIZED_DIFF_SCHEMA = [
    "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
    "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
    "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
    "INSERT INTO u VALUES (1, 1, 100), (2, 1, 200), (3, 1, 300), (4, 2, 400)",
  ] as const;

  const createParameterizedDiffHarness = (): {
    run: (
      sql: string,
      params: ReadonlyArray<number | bigint | null>,
      emptyOuter?: boolean,
    ) => Promise<void>;
    invalidateSchema: () => void;
    close: () => Promise<void>;
  } => {
    let pgSchemaReady = false;
    let pgDirty = false;
    let pgEmpty = false;

    const ensurePgSchema = async (): Promise<void> => {
      if (pgSchemaReady) return;
      await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
      for (const stmt of PARAMETERIZED_DIFF_SCHEMA) {
        await pg.exec(stmt);
      }
      pgSchemaReady = true;
      pgDirty = false;
      pgEmpty = false;
    };

    return {
      invalidateSchema: () => {
        pgSchemaReady = false;
      },
      close: async () => {
        pgSchemaReady = false;
      },
      run: async (sql, params, emptyOuter = false) => {
        await ensurePgSchema();
        if (emptyOuter) {
          if (!pgEmpty) {
            await pg.exec("DELETE FROM t");
            pgEmpty = true;
            pgDirty = true;
          }
        } else if (pgDirty) {
          await pg.exec("DELETE FROM t; INSERT INTO t VALUES (1, 10), (2, 20), (3, 30);");
          pgDirty = false;
          pgEmpty = false;
        }
        const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
        try {
          for (const stmt of PARAMETERIZED_DIFF_SCHEMA) {
            await db.execute(stmt);
          }
          if (emptyOuter) {
            await db.execute("DELETE FROM t");
          }
          const pgParams = params.map((v) => (typeof v === "bigint" ? v.toString() : v));
          let pgErr: { code?: string } | undefined;
          let pgRows: Array<Record<string, unknown>> | undefined;
          try {
            pgRows = (await pg.query(sql, pgParams)).rows as Array<Record<string, unknown>>;
          } catch (error) {
            pgErr = error as { code?: string };
          }
          let minnowErr: { sqlState?: string } | undefined;
          let minnowRows: Array<Record<string, unknown>> | undefined;
          try {
            const res = await db.execute(sql, [...params]);
            minnowRows = [];
            for (let r = 0; r < res.rowCount; r++) {
              const obj: Record<string, unknown> = {};
              for (let c = 0; c < res.columns.length; c++) {
                const col = res.columns[c];
                if (col !== undefined) obj[col.name] = resultCell(res, r, c);
              }
              minnowRows.push(obj);
            }
          } catch (error) {
            minnowErr = error as { sqlState?: string };
          }
          const label = `${sql} params=${JSON.stringify(pgParams)} emptyOuter=${String(emptyOuter)}`;
          if (pgErr !== undefined) {
            expect(minnowErr?.sqlState, label).toBe(pgErr.code);
          } else {
            expect(minnowErr, label).toBeUndefined();
            const sortRows = (rows: Array<Record<string, unknown>>) =>
              [...rows].sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)));
            expect(sortRows(minnowRows ?? []), label).toEqual(sortRows(pgRows ?? []));
          }
          expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id"), label).toEqual(
            (await pg.query("SELECT id, v FROM t ORDER BY id")).rows,
          );
          if (pgErr === undefined && !sql.trimStart().toUpperCase().startsWith("SELECT")) {
            pgDirty = true;
          }
        } finally {
          await db.close();
        }
      },
    };
  };

  it("matches PostgreSQL for parameterized LIMIT/OFFSET in correlated scalar subqueries (negative, zero, NULL, INT8_MAX, derived aggregates)", async () => {
    const schema = PARAMETERIZED_DIFF_SCHEMA;
    const harness = createParameterizedDiffHarness();
    const runParameterizedDiff = harness.run;
    try {
      const maxInt8 = 9223372036854775807n;
      const minInt8 = -9223372036854775808n;

      // 1. Correlated aggregate scalar subquery with parameterized LIMIT / OFFSET
      for (const limit of [-1, 0, 1, null, maxInt8, minInt8] as const) {
        await runParameterizedDiff(
          "DELETE FROM t WHERE (SELECT MAX(x) FROM u WHERE u.k = t.id LIMIT $1) IS NULL RETURNING id",
          [limit],
        );
        await runParameterizedDiff(
          "DELETE FROM t WHERE (SELECT MAX(x) FROM u WHERE u.k = t.id OFFSET $1) IS NULL RETURNING id",
          [limit],
        );
      }
      // LIMIT 0 OFFSET -1 still raises 2201X when an outer row reaches the subquery.
      await runParameterizedDiff(
        "DELETE FROM t WHERE (SELECT MAX(x) FROM u WHERE u.k = t.id LIMIT 0 OFFSET $1) IS NULL RETURNING id",
        [-1],
      );
      // When no outer row reaches the subquery (empty table or false conjunct), PG skips SubPlan.
      await runParameterizedDiff(
        "DELETE FROM t WHERE (SELECT MAX(x) FROM u WHERE u.k = t.id LIMIT $1 OFFSET $2) IS NULL RETURNING id",
        [-1, -1],
        true,
      );
      await runParameterizedDiff(
        "DELETE FROM t WHERE (SELECT MAX(x) FROM u WHERE u.k = t.id LIMIT $1) IS NULL RETURNING id",
        [-1],
        true,
      );
      await runParameterizedDiff(
        "DELETE FROM t WHERE t.id = 999 AND (SELECT MAX(x) FROM u WHERE u.k = t.id LIMIT $1) IS NULL RETURNING id",
        [-1],
      );

      // 2. Non-aggregate correlated scalar subquery with parameterized LIMIT & OFFSET (and OFFSET-only)
      for (const offset of [-1, minInt8, 0, 2, null] as const) {
        await runParameterizedDiff(
          "DELETE FROM t WHERE (SELECT x FROM u WHERE u.k = t.id ORDER BY x OFFSET $1) IS NULL RETURNING id",
          [offset],
        );
      }
      for (const [limit, offset] of [
        [-1, 0],
        [1, -1],
        [-1, -1],
        [minInt8, 0],
        [1, minInt8],
        [0, 0],
        [1, 0],
        [1, 1],
        [1, 2],
        [1, null],
        [null, 0], // raises 21000 (cardinality violation) because k=1 has 3 rows
        [null, 2], // keeps only row 3 for k=1 (1 row -> valid!)
        [maxInt8, 2], // no INT8 overflow
        [1, maxInt8], // no INT8 overflow -> all NULL
      ] as const) {
        await runParameterizedDiff(
          "DELETE FROM t WHERE (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1 OFFSET $2) IS NULL RETURNING id",
          [limit, offset],
        );
        await runParameterizedDiff(
          "SELECT id, (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1 OFFSET $2) AS top_x FROM t ORDER BY id",
          [limit, offset],
        );
      }

      // 3. Outer aggregate wrapping a limited correlated derived table (Kysely jsonArrayFrom(...).limit(n) shape)
      for (const [limit, offset] of [
        [-1, 0],
        [2, -1],
        [0, 0],
        [2, 0],
        [2, 1],
        [null, 0],
        [2, null],
        [maxInt8, 1],
      ] as const) {
        await runParameterizedDiff(
          "SELECT id, (SELECT SUM(s.x)::INT FROM (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1 OFFSET $2) s) AS sum_x FROM t ORDER BY id",
          [limit, offset],
        );
      }

      // 4. Typed NULL preservation when aggregate LIMIT 0 / positive OFFSET discards the row
      for (const offset of [0, -1] as const) {
        await runParameterizedDiff(
          "UPDATE t SET v = (SELECT MAX(x) FROM u WHERE u.k = t.id LIMIT 0 OFFSET $1) RETURNING id, v",
          [offset],
        );
      }

      // 5. Unqualified WHERE predicate filters correlation probes regardless of projection order or nesting
      await runParameterizedDiff(
        "SELECT t.id, (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) AS top_x FROM t WHERE id = 2",
        [2],
      );
      await runParameterizedDiff(
        "SELECT id, (SELECT MAX(x) FROM u WHERE u.k = t.id) AS a, (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) AS b FROM t WHERE id = 2",
        [2],
      );
      await runParameterizedDiff(
        "SELECT sub.id, sub.b FROM (SELECT id, (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) AS b FROM t WHERE id = 2) sub",
        [2],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) FROM (SELECT id AS other FROM t) j WHERE t.id = j.other AND id = 2 RETURNING t.id, t.v",
        [2],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) FROM (SELECT id AS other FROM t) j WHERE t.id = j.other AND other = 2 RETURNING t.id, t.v",
        [2],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) FROM (SELECT id AS other FROM t) j WHERE t.id = j.other AND j.other = 2 RETURNING t.id, t.v",
        [2],
      );
      await runParameterizedDiff(
        "SELECT t.id, (SELECT MAX(x) FROM u WHERE u.k = t.id) AS a, (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) AS b FROM t JOIN (SELECT id AS other FROM t) j ON t.id = j.other WHERE id = 2",
        [2],
      );
      await runParameterizedDiff(
        "SELECT t.id, (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) AS top_x FROM t LEFT JOIN (SELECT id AS other FROM t) j ON t.id = j.other WHERE other = 2",
        [2],
      );
      await runParameterizedDiff(
        "SELECT t.id, (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) AS top_x FROM t LEFT JOIN (SELECT id AS other FROM t) j ON t.id = j.other WHERE j.other = 2",
        [2],
      );

      // 6. Post-LIMIT vs pre-LIMIT expression evaluation boundary, inner predicates, unmatched inner rows, and alias shadowing
      for (const limit of [2, -1] as const) {
        await runParameterizedDiff(
          "SELECT id, (SELECT SUM(1 / (s.x - 100))::INT FROM (SELECT x FROM u WHERE u.k = t.id ORDER BY x DESC LIMIT $1) s) AS sum_inv FROM t ORDER BY id",
          [limit],
        );
      }
      await runParameterizedDiff(
        "SELECT id, (SELECT 1 / (s.x - 100) FROM (SELECT x FROM u WHERE u.k = t.id ORDER BY x DESC LIMIT $1) s) AS inv FROM t ORDER BY id",
        [1],
      );
      for (const limit of [0, -1, 1] as const) {
        await runParameterizedDiff(
          "UPDATE t SET v = (SELECT 1 / (x - 100) FROM u WHERE u.k = t.id ORDER BY x DESC LIMIT $1) RETURNING id, v",
          [limit],
        );
        await runParameterizedDiff(
          "UPDATE t SET v = (SELECT x FROM u WHERE u.k = t.id AND 1 / (x - 100) = 0 ORDER BY x LIMIT $1) RETURNING id, v",
          [limit],
        );
      }
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE u.k = t.id AND 1 / (x - 100) = 0 ORDER BY x OFFSET $1) RETURNING id, v",
        [-1],
      );
      for (const limit of [0, -1] as const) {
        await runParameterizedDiff(
          "UPDATE t SET v = (SELECT u.x FROM u JOIN u z ON z.id = u.id AND 1 / (u.x - 100) = 0 WHERE u.k = t.id ORDER BY u.x LIMIT $1) RETURNING id, v",
          [limit],
        );
      }
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT u.x FROM u JOIN u z ON z.id = u.id AND 1 / (u.x - 100) = 0 WHERE u.k = t.id ORDER BY u.x OFFSET $1) RETURNING id, v",
        [-1],
      );
      for (const limit of [0, -1] as const) {
        await runParameterizedDiff(
          "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id ORDER BY a.x LIMIT $1) RETURNING id, v",
          [limit],
        );
      }
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id ORDER BY a.x OFFSET $1) RETURNING id, v",
        [-1],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT 1 / (x - 100) FROM u WHERE u.k = t.id ORDER BY x DESC LIMIT $1) WHERE id = 2 RETURNING id, v",
        [1],
      );
      await runParameterizedDiff(
        "DELETE FROM t WHERE (SELECT s.y + 1 FROM (SELECT 1 / (x - 100) AS y FROM u WHERE u.k = t.id ORDER BY x DESC LIMIT 1) s) >= 0 RETURNING id",
        [],
      );
      await runParameterizedDiff(
        "DELETE FROM t WHERE (SELECT SUM(s.y) FROM (SELECT 1 / (x - 100) AS y FROM u WHERE u.k = t.id ORDER BY x DESC LIMIT $1) s) >= 0 RETURNING id",
        [1],
      );
      await runParameterizedDiff(
        "DELETE FROM t USING t j WHERE t.id = j.id AND (SELECT s.y + t.id FROM (SELECT x AS y FROM u t WHERE t.k = j.id ORDER BY x DESC LIMIT $1) s) = 303 RETURNING t.id",
        [1],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT s.y + t.id FROM (SELECT x AS y FROM u t WHERE t.k = j.id ORDER BY x DESC LIMIT $1) s) FROM t j WHERE t.id = j.id RETURNING t.id, t.v",
        [1],
      );
      await runParameterizedDiff(
        "SELECT id, (SELECT s.x + 1 FROM (SELECT * FROM u WHERE u.k = t.id ORDER BY x DESC LIMIT $1) s) AS val FROM t ORDER BY id",
        [1],
      );
      await runParameterizedDiff(
        "DELETE FROM t USING t j WHERE t.id = j.id AND (SELECT t.y + t.id FROM (SELECT x AS y FROM u t WHERE t.k = j.id ORDER BY x DESC LIMIT $1) t) = 303 RETURNING t.id",
        [1],
      );
      await runParameterizedDiff(
        "DELETE FROM t WHERE (SELECT s.y + k FROM (SELECT x AS y FROM u a WHERE a.k = t.id ORDER BY x DESC LIMIT $1) s) = 301 RETURNING id",
        [1],
      );
      await runParameterizedDiff(
        "DELETE FROM t WHERE (SELECT s.y + s.id FROM (SELECT x AS y, id, k AS id FROM u a WHERE a.k = t.id ORDER BY x DESC LIMIT $1) s) = 303 RETURNING id",
        [1],
      );
      await runParameterizedDiff(
        "DELETE FROM t WHERE (SELECT s.y + k FROM (SELECT x AS y FROM u a WHERE a.k = t.id AND a.id = 3) s) = 301 RETURNING id",
        [],
      );
      await runParameterizedDiff(
        "DELETE FROM t WHERE (SELECT s.y + s.id FROM (SELECT x AS y, id, k AS id FROM u a WHERE a.k = t.id AND a.id = 3) s) = 303 RETURNING id",
        [],
      );
      // Unmatched inner row (99, 99, 900) must not trigger 22012 in inner WHERE predicate (both plain and probeLifted)
      for (const proj of ["x", "x + t.id"] as const) {
        const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
        await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
        try {
          for (const stmt of [...schema, "INSERT INTO u VALUES (99, 99, 900)"]) {
            await db.execute(stmt);
            await pg.exec(stmt);
          }
          const sql = `UPDATE t SET v = (SELECT ${proj} FROM u WHERE u.k = t.id AND 1 / (x - 900) = 0 ORDER BY x LIMIT $1) RETURNING id, v`;
          const minnowRes = await db.execute(sql, [1]);
          const minnowRows = Array.from({ length: minnowRes.rowCount }, (_, r) => ({
            id: resultCell(minnowRes, r, 0),
            v: resultCell(minnowRes, r, 1),
          })).sort((a, b) => Number(a.id) - Number(b.id));
          const pgRows = (
            (await pg.query(sql, [1])).rows as Array<{ id: number; v: number | null }>
          ).sort((a, b) => a.id - b.id);
          expect(minnowRows, sql).toEqual(pgRows);
        } finally {
          await db.close();
        }
      }
      // Joined sequence source must execute once (never cloned into correlation probes)
      for (const limitClause of ["LIMIT 1", "LIMIT $1"] as const) {
        const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
        await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
        try {
          for (const stmt of ["CREATE SEQUENCE seq", ...schema]) {
            await db.execute(stmt);
            await pg.exec(stmt);
          }
          const sql = `DELETE FROM t USING (SELECT nextval('seq')::int AS other) j WHERE t.id = j.other AND (SELECT x FROM u WHERE u.k = t.id ORDER BY x ${limitClause}) IS NULL RETURNING t.id`;
          const params = limitClause === "LIMIT $1" ? [1] : [];
          const minnowRet = await db.execute(sql, params);
          const pgRet = await pg.query(sql, params);
          expect(minnowRet.rowCount, limitClause).toBe(pgRet.rows.length);
          const minnowNext = await executeObjects(db, "SELECT nextval('seq')::int AS n");
          const pgNext = (await pg.query("SELECT nextval('seq')::int AS n")).rows;
          expect(minnowNext, limitClause).toEqual(pgNext);
        } finally {
          await db.close();
        }
      }
      harness.invalidateSchema();

      // 7. Nested parameterized bounds, deferred cardinality (CASE / OR / COALESCE / LEFT JOIN /
      //    volatile LEFT JOIN / WITH TIES), range-join short-circuiting, derived predicate lifting,
      //    and ambiguous outer column 42702
      for (const [l1, l2] of [
        [0, -1],
        [1, -1],
        [-1, -1],
        [1, 2],
        [1, 0],
      ] as const) {
        await runParameterizedDiff(
          "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u ORDER BY x LIMIT $2) a WHERE a.k = t.id ORDER BY a.x LIMIT $1) RETURNING id, v",
          [l1, l2],
        );
      }
      for (const [l1, o2] of [
        [0, -1],
        [1, -1],
        [1, 1],
        [1, 0],
      ] as const) {
        await runParameterizedDiff(
          "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u ORDER BY x OFFSET $2) a WHERE a.k = t.id ORDER BY a.x LIMIT $1) RETURNING id, v",
          [l1, o2],
        );
      }
      await runParameterizedDiff(
        "SELECT t.id, (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) AS val FROM t LEFT JOIN (SELECT id AS other FROM t) j ON t.id = j.other WHERE j.other = (SELECT 2)",
        [2],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = CASE WHEN t.id = 2 THEN (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) ELSE v END RETURNING id, v",
        [2],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = CASE WHEN t.id = 2 THEN (SELECT x FROM u WHERE u.k = t.id) ELSE v END RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "SELECT t.id, COALESCE(CASE WHEN t.id = 1 THEN 999 ELSE NULL END, (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1)) AS val FROM t ORDER BY t.id",
        [2],
      );
      await runParameterizedDiff(
        "SELECT t.id FROM t WHERE t.id = 1 OR (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) = 400 ORDER BY t.id",
        [2],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id ORDER BY a.x LIMIT $1) WHERE id = 2 RETURNING id, v",
        [1],
      );
      await runParameterizedDiff(
        "DELETE FROM t USING t j WHERE t.id = j.id AND (SELECT s.y + v FROM (SELECT x AS y FROM u a WHERE a.k = t.id ORDER BY x DESC LIMIT $1) s) = 310 RETURNING t.id",
        [1],
      );
      // Non-equality correlation key with outlier 1/(x-900)=0 must short-circuit unmatched inner rows
      {
        const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
        await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
        try {
          for (const stmt of [...schema, "INSERT INTO u VALUES (99, 99, 900)"]) {
            await db.execute(stmt);
            await pg.exec(stmt);
          }
          const sql =
            "UPDATE t SET v = (SELECT x + t.id FROM u WHERE u.k <= t.id AND 1 / (x - 900) = 0 ORDER BY x LIMIT $1) RETURNING id, v";
          const minnowRes = await db.execute(sql, [1]);
          const minnowRows = Array.from({ length: minnowRes.rowCount }, (_, r) => ({
            id: resultCell(minnowRes, r, 0),
            v: resultCell(minnowRes, r, 1),
          })).sort((a, b) => Number(a.id) - Number(b.id));
          const pgRows = (
            (await pg.query(sql, [1])).rows as Array<{ id: number; v: number | null }>
          ).sort((a, b) => a.id - b.id);
          expect(minnowRows, sql).toEqual(pgRows);
        } finally {
          await db.close();
        }
      }
      // Volatile LEFT JOIN filtering outer rows defers 21000 and advances sequence exactly once
      {
        const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
        await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
        try {
          for (const stmt of ["CREATE SEQUENCE seq", ...schema]) {
            await db.execute(stmt);
            await pg.exec(stmt);
          }
          const sql =
            "SELECT t.id, (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) AS val FROM t LEFT JOIN (SELECT nextval('seq')::int + 1 AS other) j ON t.id = j.other WHERE j.other = 2";
          const minnowRes = await db.execute(sql, [2]);
          const minnowRows = Array.from({ length: minnowRes.rowCount }, (_, r) => ({
            id: resultCell(minnowRes, r, 0),
            val: resultCell(minnowRes, r, 1),
          }));
          const pgRows = (await pg.query(sql, [2])).rows;
          expect(minnowRows).toEqual(pgRows);
          const minnowNext = await executeObjects(db, "SELECT nextval('seq')::int AS n");
          const pgNext = (await pg.query("SELECT nextval('seq')::int AS n")).rows;
          expect(minnowNext).toEqual(pgNext);
        } finally {
          await db.close();
        }
      }
    } finally {
      await harness.close();
    }
  }, 60_000);

  it("matches PostgreSQL for R7–R18 derived pull-up, predicate cost ordering, and constant folding", async () => {
    const schema = PARAMETERIZED_DIFF_SCHEMA;
    const harness = createParameterizedDiffHarness();
    const runParameterizedDiff = harness.run;
    try {
      // 8. R7 & R8 regressions: plain derived pull-up (filtering/computed/fallible projections and
      //    aggregates), typed CASE/WHERE arithmetic never mirrored across differing key types or
      //    unmatched zero keys, and short-circuited COALESCE(v, CASE WHEN ...) / CASE guards
      for (const colType of ["double precision", "real", "numeric"] as const) {
        for (const sql of [
          "UPDATE t SET v = CASE WHEN 1 / t.id = 0 THEN (SELECT x FROM z WHERE k = t.id) ELSE v END RETURNING id, v",
          "UPDATE t SET v = (SELECT x FROM z WHERE k = t.id) WHERE 1 / t.id = 0 RETURNING id, v",
        ]) {
          const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
          await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
          try {
            for (const stmt of [
              ...schema,
              `CREATE TABLE z (k ${colType}, x INTEGER)`,
              "INSERT INTO z VALUES (2, 400), (3, 500)",
            ]) {
              await db.execute(stmt);
              await pg.exec(stmt);
            }
            const minnowRes = await db.execute(sql);
            const minnowRows = Array.from({ length: minnowRes.rowCount }, (_, r) => ({
              id: resultCell(minnowRes, r, 0),
              v: resultCell(minnowRes, r, 1),
            })).sort((a, b) => Number(a.id) - Number(b.id));
            const pgRows = (
              (await pg.query(sql)).rows as Array<{ id: number; v: number | null }>
            ).sort((a, b) => a.id - b.id);
            expect(minnowRows, `${colType}: ${sql}`).toEqual(pgRows);
          } finally {
            await db.close();
          }
        }
      }
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, 600 / (x - 100) AS x FROM u WHERE x <> 100) a WHERE a.k = t.id ORDER BY a.x LIMIT 1) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.val FROM (SELECT k, 600 / (x - 100) AS val FROM u) a WHERE a.k = t.id) WHERE id + 0 = 2 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.val FROM (SELECT k, x + 1 AS val FROM u WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT MAX(a.val) FROM (SELECT k, x + 1 AS val FROM u WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "DELETE FROM t WHERE CASE WHEN id = 2 THEN (SELECT 1 / (x - 100) FROM u WHERE k = t.id ORDER BY x LIMIT 1) ELSE 0 END IS NULL RETURNING id",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = CASE WHEN t.id = 2 THEN (SELECT x FROM u WHERE u.k = t.id AND 1 / (x - 100) = 0 ORDER BY x LIMIT 1) ELSE v END RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "SELECT t.id, CASE WHEN 1 / (t.id - 1) > 0 THEN (SELECT x FROM u WHERE u.k = t.id) ELSE 0 END AS val FROM t WHERE t.v > 10 ORDER BY t.id",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = COALESCE(v, CASE WHEN (SELECT x FROM u) > 1 THEN (SELECT x FROM u WHERE k = t.id LIMIT 1) ELSE 0 END) RETURNING id, v",
        [],
      );
      // R9 regressions: preserve derived ORDER BY, never hoist fallible CASE guards ahead of joins,
      // keep pure-projection predicate lifting fallback for joins/alias-shadowing, and support
      // skipped CASE aggregates & computed derived WHERE predicates
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u ORDER BY x DESC) a WHERE a.k = t.id LIMIT 1) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u ORDER BY u.missing) a WHERE a.k = t.id LIMIT 1) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u ORDER BY 1 / (x - 100)) a WHERE a.k = t.id LIMIT 1) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = CASE WHEN 1 / (t.id - 1) > 0 THEN (SELECT x FROM u WHERE k = t.id) ELSE v END WHERE t.id IN (SELECT k FROM u WHERE k = 2) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = CASE WHEN 1 / (t.id - 1) > 0 THEN (SELECT x FROM u WHERE k = t.id) ELSE v END WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.id AND u.k = 2) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = CASE WHEN 1 / (t.id - 1) > 0 THEN (SELECT x FROM u WHERE k = t.id) ELSE v END WHERE t.id NOT IN (SELECT id FROM t WHERE id = 1) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = CASE WHEN 1 / (t.id - 1) > 0 THEN (SELECT x FROM u WHERE k = t.id) ELSE v END FROM (SELECT 2 AS k) f WHERE t.id = f.k RETURNING t.id, t.v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u t WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = CASE WHEN id = 2 THEN (SELECT MAX(1 / (x - 100)) FROM u WHERE u.k = t.id) ELSE v END RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.val FROM (SELECT k, 600 / (x - 100) AS val FROM u WHERE x <> 100) a WHERE a.k = t.id AND a.val > 0 ORDER BY a.val LIMIT 1) RETURNING id, v",
        [],
      );
      // R10 regressions: preserve pulled-up derived ORDER BY through correlation joins and defer
      // fallible ORDER BY expressions, isolate fallible CASE probe guards above IN/EXISTS/NOT IN/
      // FROM joins, and preserve derived WHERE before fallible join ON and enclosing predicates
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u ORDER BY x) a WHERE a.k = t.id LIMIT 1) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u ORDER BY x) a WHERE a.k = t.id LIMIT $1) RETURNING id, v",
        [1],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u ORDER BY x DESC) a WHERE a.k = t.id LIMIT $1) RETURNING id, v",
        [1],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u ORDER BY 1 / (x - 100)) a WHERE a.k = t.id LIMIT 1) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = CASE WHEN 1 / id = 1 THEN (SELECT 1 / (x - 400) FROM u WHERE k = t.id) ELSE v END WHERE t.id IN (SELECT k FROM u WHERE k = 2) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = CASE WHEN 1 / t.id = 1 THEN (SELECT 1 / (x - 400) FROM u WHERE k = t.id) ELSE v END FROM (SELECT 2 AS k) f WHERE t.id = f.k RETURNING t.id, t.v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = CASE WHEN 1 / t.id = 1 THEN (SELECT 1 / (x - 400) FROM u WHERE k = t.id) ELSE v END WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.id AND u.k = 2) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = CASE WHEN 1 / t.id = 1 THEN (SELECT 1 / (x - 400) FROM u WHERE k = t.id) ELSE v END WHERE t.id NOT IN (SELECT id FROM t WHERE id <> 2) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE x <> 100) a JOIN u z ON z.x = 10000 / (a.x - 100) WHERE a.k = t.id) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u t WHERE x <> 100) a WHERE a.k = t.id AND 10000 / (a.x - 100) > 0) RETURNING id, v",
        [],
      );
      // R11 regressions: preserve derived ORDER BY errors when unwindowed or aggregated, lift
      // fallible derived predicates past arithmetic join ONs while keeping protective filters,
      // order fallible-free predicates ahead of fallible ones, and pull up shadowed-alias ORDER BY
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u ORDER BY 1 / (x - 400)) a WHERE a.k = t.id) WHERE id = 2 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT MAX(a.x) FROM (SELECT k, x FROM u ORDER BY 1 / (x - 400)) a WHERE a.k = t.id LIMIT 1) WHERE id = 2 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT k, x FROM u ORDER BY 1 / (x - 400)) a WHERE a.k = t.id LIMIT $1) WHERE id = 2 RETURNING id, v",
        [1],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x + 0 WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = abs(a.x) WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = coalesce(a.x, 0) WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u t WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id AND a.x = 400) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u t ORDER BY x) a WHERE a.k = t.id LIMIT 1) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u t ORDER BY x DESC) a WHERE a.k = t.id LIMIT $1) RETURNING id, v",
        [1],
      );
      // R12 regressions: push correlation probes beneath derived bases via SEMI JOIN without
      // lifting predicates past joins, preserve evaluation boundaries for protective filters and
      // derived ORDER BY on unmatched keys, and order pulled-up predicates by cost (not safe-first)
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x / 2 WHERE a.k = t.id) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x / 2 WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id AND a.x IN (400, 401, 402, 403, 404, 405, 406)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id AND (a.x = 400 OR a.x = 401 OR a.x = 402 OR a.x = 403)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id AND CASE WHEN a.x = 400 THEN true WHEN a.x = 401 THEN true WHEN a.x = 402 THEN true WHEN a.x = 403 THEN true ELSE false END) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u ORDER BY 1 / (x - 100)) a WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT * FROM u ORDER BY 1 / (x - 100)) a WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.xx FROM (SELECT k, x FROM u ORDER BY 1 / (x - 100)) AS a(kk, xx) WHERE a.kk = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT MAX(a.x) FROM (SELECT k, x FROM u ORDER BY 1 / (x - 100)) a WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT MAX(a.x) FROM (SELECT k, x FROM u ORDER BY 1 / (x - 100)) a WHERE a.k = t.id LIMIT 1) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT k, x FROM u ORDER BY 1 / (x - 100)) a WHERE a.k = t.id LIMIT $1) WHERE v = 20 RETURNING id, v",
        [1],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT k, x FROM u ORDER BY 1 / (x - 400)) a WHERE a.k = t.id LIMIT $1) WHERE id = 2 RETURNING id, v",
        [0],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT k, x FROM u ORDER BY 1 / (x - 400)) a WHERE a.k = t.id LIMIT $1) WHERE id = 2 RETURNING id, v",
        [-1],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE abs(x) <> 100) a JOIN u z ON z.x = 10000 / (a.x - 100) WHERE a.k = t.id) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE x + 0 <> 100) a JOIN u z ON z.x = 10000 / (a.x - 100) WHERE a.k = t.id) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE coalesce(x, 0) <> 100) a JOIN u z ON z.x = 10000 / (a.x - 100) WHERE a.k = t.id) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE x::bigint <> 100) a JOIN u z ON z.x = 10000 / (a.x - 100) WHERE a.k = t.id) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = 10000 / (a.x - 100) WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "DELETE FROM t WHERE (SELECT a.x FROM (SELECT k, x FROM u ORDER BY 1 / (x - 100)) a WHERE a.k = t.id) = 400 AND v = 20 RETURNING id",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT u.k, u.x FROM u JOIN u z ON z.x = 10000 / (u.x - 100) WHERE 1 / (u.x - 100) = 0) a WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT u.x FROM u JOIN u z ON z.x = 10000 / (u.x - 100) WHERE u.x <> 100 AND u.k = t.id) RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT b.x FROM (SELECT a.k, a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a) b JOIN u z ON z.x = b.x WHERE b.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.mx FROM (SELECT k, MAX(x) AS mx FROM u WHERE 1 / (x - 100) = 0 GROUP BY k) a WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x + t.v FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM u z JOIN (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a ON z.x = a.x WHERE a.k = t.id) WHERE v = 20 RETURNING id, v",
        [],
      );
      // R13 regressions: cost-order predicates pushed into joined derived tables, match PostgreSQL's
      // hashed IN-list (9+ constants) and 3-clause OR/CASE cost boundaries, sort predicates for
      // unfiltered derived sources, and handle partial columnAliases
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND a.x = 200) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE x IN (400, 401, 402, 403, 404, 405, 406)) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND 1 / (a.x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id AND a.x IN (400, 401, 402, 403, 404, 405)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id AND a.x IN (400, 401, 402, 403, 404, 405, 406, 407)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id AND a.x IN (400, 401, 402, 403, 404, 405, 406, 407, 408)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id AND (a.x = 400 OR a.x = 401 OR a.x = 402)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a WHERE a.k = t.id AND CASE WHEN a.x = 400 THEN true WHEN a.x = 401 THEN true WHEN a.x = 402 THEN true ELSE false END) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u) a WHERE a.k = t.id AND 1 / (a.x - 100) = 0 AND a.x = 200) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.xx FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) AS a(kk, xx) JOIN u z ON z.x = a.xx WHERE a.kk = t.id AND a.xx = 200) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.xx FROM (SELECT k, x FROM u WHERE x IN (400, 401, 402, 403, 404, 405, 406)) AS a(kk, xx) JOIN u z ON z.x = a.xx WHERE a.kk = t.id AND 1 / (a.xx - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      // R14 regressions: preserve predicate eval costs through synthetic CASE guards and OR-to-IN
      // coalescing (both directions across joined derived tables), and recognize foldable constants
      // (-1, casts, constant arithmetic, bound $1) in IN/NOT IN lists
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND a.x IN (400, 401, 402, 403, 404, 405)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND a.x IN (400, 401, 402, 403, 404, 405, 406)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND a.x IN (400, 401, 402, 403, 404, 405, 406, 407, 408)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE x IN (400, 401, 402, 403, 404, 405)) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND 1 / (a.x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE x IN (400, 401, 402, 403, 404, 405, 406, 407, 408)) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND 1 / (a.x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND 1 / (a.x - 100) = 0 AND (a.x = 400 OR a.x = 401 OR a.x = 402)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND 1 / (a.x - 100) = 0 AND (a.x = 400 OR a.x = 401 OR a.x = 402 OR a.x = 403)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE x = 400 OR x = 401 OR x = 402) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND 1 / (a.x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE x = 400 OR x = 401 OR x = 402 OR x = 403) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND 1 / (a.x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND CASE WHEN a.x = 400 THEN true WHEN a.x = 401 THEN true WHEN a.x = 402 THEN true WHEN a.x = 403 THEN true ELSE false END) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE CASE WHEN x = 400 THEN true WHEN x = 401 THEN true WHEN x = 402 THEN true ELSE false END) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND 1 / (a.x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x IN (-1, 2, 3, 4, 5, 6, 7, 8, 9) AND 1 / (x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x IN (1, 2::int, 1 + 1, 4, 5, 6, 7, 8, 9) AND 1 / (x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x IN ($1, 2, 3, 4, 5, 6, 7, 8, 9) AND 1 / (x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [400],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x IN ($1, 2, 3, 4, 5, 6, 7) AND 1 / (x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [400],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x NOT IN (100, 200, 300, 400, 500, 600, 700) AND 1 / (x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x NOT IN (100, 200, 300, 400, 500, 600, 700, 800, 900) AND 1 / (x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      // R15 regressions: prioritize constant-expression errors ahead of row filters, support
      // foldable non-literal divisors (10/(1+1), 10/(2::int)) in hashed IN lists, and apply PG OR
      // simplifications (dropping NULL/FALSE/1=2 branches and collapsing all-identical equalities)
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 1 / 0 AND x IN (-1, 400, 401)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 1 / 0 AND x IN (-1, 400, 401, 402)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 1 / 0 AND x IN (-1, 400, 401, 402, 403, 404, 405, 406, 407)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 1 / (2 - 2) AND x IN (-1, 400, 401)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = 2147483647 + 1) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = 'abc'::int) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE x = 400) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND a.x = 1 / 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x IN (10 / (1 + 1), 2, 3, 4, 5, 6, 7, 8, 9) AND 1 / (x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x IN (10 / (2::int), 2, 3, 4, 5, 6, 7, 8, 9) AND 1 / (x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 401 OR a.x = 402 OR a.x = NULL)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 401 OR a.x = 402 OR 1 = 2)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = 400)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND 1 / (x - 100) = 0 AND (x = 400 OR x = 400 OR x = 400 OR x = 400)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 401 OR a.x = 402 OR a.x = 400)) WHERE id = 1 RETURNING id, v",
        [],
      );
      // R16 regressions: BigInt-safe OR parameterization, short-circuiting COALESCE/CASE in constant
      // error detection, preserving mixed-orientation OR equalities, int32 CAST/MOD/DIV folding
      await runParameterizedDiff(
        "SELECT id FROM t WHERE id + 9007199254740992 = 9007199254740993 OR id = 2 ORDER BY id",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND 1 / (x - 100) = coalesce(0, 1 / 0)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND 1 / (x - 100) = CASE WHEN false THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND 1 / (x - 100) = CASE WHEN true THEN 0 ELSE 1 / 0 END) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR 400 = a.x)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (400 = a.x OR 400 = a.x OR 400 = a.x OR 400 = a.x)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = 2147483647::int + 1) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = 1 / (1::int / 2)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = 400::int)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x IN (10 / mod(5, 3), 2, 3, 4, 5, 6, 7, 8, 9) AND 1 / (x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      // R17 regressions: carry SQL types in folded OR keys, round (not truncate) float/numeric->int
      // casts, type DIV as numeric, exclude NULL branches from OR orientation tracking, and evaluate
      // constant CASE values inside constant arithmetic
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = 400::bigint)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = 400.6::int)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN div(1, 1) / 2 > 0 THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = 400 OR NULL = a.x)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = 1 / (CASE WHEN false THEN 1 / 0 ELSE 0 END)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = 1 / (CASE WHEN true THEN 0 ELSE 1 / 0 END)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = '400.6'::int) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x IN (CASE WHEN true THEN 1 ELSE 1 / 0 END, 2, 3, 4, 5, 6, 7, 8, 9) AND 1 / (x - 100) = 0) WHERE id = 1 RETURNING id, v",
        [],
      );
      // R18 regressions: CASE/COALESCE resolved result type across all branches, REAL binary32
      // rounding via Math.fround, exact NUMERIC literal rounding via exactText, and O(N) memoized
      // nested CASE evaluation
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = CASE WHEN true THEN 400 ELSE 0::bigint END)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (CASE WHEN true THEN 1 ELSE 0.0 END) / 2 > 0 THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = COALESCE(400, 0::bigint))) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = 32767.49999::real::smallint) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = 400.50001::real::int)) WHERE id = 1 RETURNING id, v",
        [],
      );
      await runParameterizedDiff(
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = 400.49999999999999::int)) WHERE id = 1 RETURNING id, v",
        [],
      );
      let deepCase = "0";
      for (let depth = 0; depth < 25; depth++) {
        deepCase = `CASE WHEN (${deepCase}) = 0 THEN 0 ELSE 1 END`;
      }
      await runParameterizedDiff(
        `UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND 1 / (x - 100) = ${deepCase}) WHERE id = 1 RETURNING id, v`,
        [],
      );
    } finally {
      await harness.close();
    }
  }, 60_000);

  it("matches PostgreSQL for R19–R37 numeric/float/cast folding and error ordering", async () => {
    const harness = createParameterizedDiffHarness();
    const runParameterizedDiff = harness.run;
    try {
      // R19: mixed real arithmetic promotes to float8; float4/float8 underflow raises 22003;
      // exact BigInt/Decimal comparisons, bigint overflow, and OR dedup preserve precision;
      // single-rounding strtof for decimal -> real; COALESCE/CASE with ::numeric; explicit
      // ::numeric and ::numeric(p, s) (including negative scale) typmod casts.
      for (const sql of [
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1::real + 16777216 > 16777216 THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1::real + 16777216::real > 16777216 THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = '1e-60'::real) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = '1e-400'::double precision) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = 1e-30::real * 1e-30::real) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = '0e-400'::double precision) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 100000000000000000001 > 100000000000000000000 THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = 9223372036854775807::bigint + 1) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(1, 0::numeric) / 2 > 0 THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (CASE WHEN true THEN 1 ELSE 0::numeric END) / 2 > 0 THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = 32767.50000000000001::numeric::smallint) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = '400.50001525878906251'::real::int)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = '400.50001525878906250'::real::int)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = 400.49999999999999::numeric::int)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = 400.49999999999999::numeric(5, 1)::int)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = 405::numeric(5, -1)::int)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = 404::numeric(5, -1)::int)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 100000000000000000000 OR a.x = 100000000000000000000 OR a.x = 100000000000000000000 OR a.x = 100000000000000000001)) WHERE id = 1 RETURNING id, v",
        // R20: mixed float comparisons convert exact operands to float8; float4/float8 -> numeric
        // uses PG 6/15 significant digits; OR dedup preserves numeric typmods and signed zero;
        // CASE/COALESCE handle `1 + NULL`, untyped string literals, and implicit float overflow/underflow.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 0.1::double precision = 0.1 THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 9007199254740993::bigint = 9007199254740992::double precision THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 0.1::real::numeric = 0.1 THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1.0000000000000002::double precision::numeric = 1 THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = 400.49997::real::numeric::int)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = 400.49999999999994::double precision::numeric::int)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400.00 OR a.x = 400.00 OR a.x = 400.00 OR a.x = 400::numeric(5, 2))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400::numeric(5, 2) OR a.x = 400::numeric(5, 2) OR a.x = 400::numeric(5, 2) OR a.x = 400::numeric(6, 2))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400::numeric OR a.x = 400::numeric OR a.x = 400::numeric OR a.x = 400::numeric(5, -1))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400::numeric(5, 2) OR a.x = 400::numeric(5, 2) OR a.x = 400::numeric(5, 2) OR a.x = COALESCE(400::numeric(5, 2), 1::numeric(6, 2)))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = COALESCE(400, 1 + NULL))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = COALESCE(400, '0'))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = CASE WHEN true THEN 400 ELSE 1 + NULL END)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = CASE WHEN true THEN 400 ELSE '0' END)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = COALESCE(1e-60, 0::real)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN true THEN 1e40 ELSE 0::real END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = COALESCE(1e-400, 0::double precision)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = '-0'::real OR a.x = '-0'::real OR a.x = '-0'::real OR a.x = 0::real)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = '-0'::double precision OR a.x = '-0'::double precision OR a.x = '-0'::double precision OR a.x = 0::double precision)) WHERE id = 1 RETURNING id, v",
        // R21: ABS(unknown|untyped NULL) resolves to float8; typed NULL comparisons coerce
        // non-null constants; negated out-of-cap literals (-1e4000) and reachable non-constant
        // CASE branches detect implicit float overflow/underflow.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(1, ABS('1')) / 2 > 0 THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (CASE WHEN true THEN 1 ELSE ABS('1') END) / 2 > 0 THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = COALESCE(400, ABS('1')))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = COALESCE(400, ABS(NULL)))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1e400 = NULL::double precision THEN 1 / 0 ELSE 0 END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = COALESCE(-1e4000, 0::real)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN x = 200 THEN 1e40 ELSE 0::real END) WHERE id = 1 RETURNING id, v",
        // R22: (-0.0)::real/float8 stays positive zero; PG16+ integer text input ('1_0', '0x1',
        // '0o17', '0b10', long leading zeros) does not trigger false error ordering; ABS preserves
        // computed typed NULLs from MOD/DIV/SQRT instead of defaulting them to float8.
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = '-0'::real OR a.x = '-0'::real OR a.x = '-0'::real OR a.x = (-0.0)::real)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 0::real OR a.x = 0::real OR a.x = 0::real OR a.x = (-0.0)::real)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = '-0'::double precision OR a.x = '-0'::double precision OR a.x = '-0'::double precision OR a.x = (-0.0)::double precision)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 0::double precision OR a.x = 0::double precision OR a.x = 0::double precision OR a.x = (-0.0)::double precision)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN NULL::int = '1_0' THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN '0x1' = NULL::int THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN NULL::int = '0o17' THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN NULL::int = '0b10' THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN NULL::int = '00000000000000000000000000000000000000001' THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ABS(MOD(NULL::integer, 2)) = 1e400 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ABS(DIV(NULL::integer, 2)) = 1e400 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ABS(SQRT(NULL::numeric)) = 1e400 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R23: 2-arg LOG returns numeric (not float8); PG16+ numeric radix text ('0x1', '0o17',
        // '0b10') is accepted without false error ordering; COALESCE/CASE raw-literal fallback
        // normalizes numeric -0e4000 to positive +0.0 consistently with CAST.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ABS(LOG(NULL::integer, 2)) = 1e400 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ABS(DIV(NULL::integer, 2)) = '0x1' THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ABS(DIV(NULL::integer, 2)) = '0o17' THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ABS(DIV(NULL::integer, 2)) = '0b10' THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = (-0.0)::real OR a.x = (-0.0)::real OR a.x = (-0.0)::real OR a.x = COALESCE(-0e4000, 0::real))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = (-0.0)::double precision OR a.x = (-0.0)::double precision OR a.x = (-0.0)::double precision OR a.x = CASE WHEN true THEN -0e4000 ELSE 0::double precision END)) WHERE id = 1 RETURNING id, v",
        // R24: nested 2-arg LOG preserves constant domain errors when the other arg is non-foldable
        // (and handles quoted unknown operands); C-locale ASCII whitespace trimming rejects Unicode
        // NBSP (\u00a0) in numeric/float/bool text casts.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, LOG(2, 8)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(LOG(2, 8), 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG('1', 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CAST(E'\\u00a00x1'::text AS numeric) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CAST(E'\\u00a01'::text AS real) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CAST(E'\\u00a01'::text AS integer) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R25: unreachable CASE/COALESCE column branches do not suppress folded LOG domain errors;
        // non-foldable NULL/NaN/Infinity siblings do not trigger false LOG errors; O(N) ASCII trim.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, COALESCE(2, x::int)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(CASE WHEN false THEN x::numeric ELSE 1 END, 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, NULLIF(1, 1)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULLIF(2, 2), 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, ROUND(NULL::numeric)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG('0', 'NaN') = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG('1', 'Infinity') = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        `UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CAST('1${" ".repeat(32000)}2'::text AS real) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v`,
        // R26: 2-arg LOG preserves domain errors with finite function siblings (NULLIF, ROUND,
        // FLOOR, CEIL, TRUNC, POWER, GREATEST, LEAST, LENGTH) and ±Infinity siblings while
        // keeping LOG(1, Infinity) and LOG(..., NaN) non-erroring.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, NULLIF(2, 1)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(1, ROUND(2::numeric)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, FLOOR(2.2)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, CEIL(2.2)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, TRUNC(2.2)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, POWER(2::numeric, 3)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, GREATEST(1, 2)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, LEAST(1, 2)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, LENGTH('abc')) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, 'Infinity') = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG('Infinity', 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, '-Infinity') = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, 'Infinity'::numeric) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(1, 'Infinity'::numeric) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R27: strict NULL propagation in 2-arg LOG never suppresses constant errors inside
        // argument subtrees (ROUND/TRUNC/POWER(..., 1/0 | overflow)); NULLIF applies PostgreSQL's
        // `=` left-operand type promotion (numeric, int4, unknown -> typed).
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, ROUND(NULL::numeric, 1 / 0)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, TRUNC(NULL::numeric, 1 / 0)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, POWER(NULL::numeric, 1 / 0)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, ROUND(NULL::numeric, 2147483647 + 1)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(2, NULLIF(1, 2.0) / 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (NULLIF(1, 2.0) / 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(NULLIF('2', 1), 3) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, NULLIF('2', 1)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R28: strict LOG NULL does not visit dead COALESCE/CASE branches; COALESCE short-circuits
        // on proven non-null calls like LENGTH('a'); NULLIF with unknown/unfolded right operand
        // does not suppress enclosing zero-divisor or LOG domain errors.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, COALESCE(LENGTH('a'), 2147483647 + 1)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, ROUND(NULL::numeric, COALESCE(LENGTH('a'), 1 / 0))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN ROUND(2.0) > 0 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, COALESCE(2, NULLIF(1, ROUND(2.0)))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / COALESCE(0, NULLIF(1, x)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (CASE WHEN TRUE THEN 0 ELSE NULLIF(1, LENGTH('a')) END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, COALESCE(2, x)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(CASE WHEN false THEN x ELSE 1 END, 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R29: direct NULL in LOG still visits non-foldable sibling error subtrees; COALESCE does
        // not treat strict(NaN, unknown) as non-NULL; untyped 'NaN' / 0 does not trigger false
        // zero-divisor errors; nested COALESCE and ROUND/LENGTH constant folding.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, ROUND(2.0, 1 / 0)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(ROUND(NULL::numeric, 1 / 0), NULL::numeric) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(ROUND('NaN'::numeric, x), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LOG('NaN', x), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 'NaN' / COALESCE(0.0, x) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 'NaN' % COALESCE(0.0, x) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / COALESCE(COALESCE(0, x), 1) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, COALESCE(COALESCE(2, x), 1)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, ROUND(NULL::numeric, CASE WHEN LENGTH('a') > 0 THEN 2 ELSE 1 / 0 END)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R30: VARCHAR(n) cast truncates by code points (CHAR(n) stays unfolded); LOG(NULL, ...)
        // checks only unconditional sibling errors (never descending into unfolded CASE branches);
        // strict text-to-text calls like UPPER('a') stay classified as non-NULL inside LENGTH/COALESCE.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (CASE WHEN LENGTH('abc'::varchar(1)) > 1 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (CASE WHEN LENGTH('😀b'::varchar(1)) > 1 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN FLOOR(2.0) > 0 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN CEIL(1.0) > 0 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN TRUNC(1.0) > 0 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN SQRT(4.0) > 0 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(ROUND('NaN'::numeric, LENGTH(UPPER('a'))), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LOG('NaN', LENGTH(UPPER('a'))), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R31: constant-fold FLOOR/CEIL/TRUNC/SIGN/SQRT and SUBSTR/SUBSTRING; use full
        // hasConstantErrorCandidate on LOG(NULL, ...) matching PostgreSQL eval_const_expressions;
        // exclude STABLE CONCAT and fallible text/power functions from constant non-NULL claims.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN FLOOR(2.0) < 0 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(CASE WHEN FLOOR(2.0) < 0 THEN 2 ELSE 1 / 0 END, NULL::numeric) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN x > 0 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN CEIL(1.0) < 0 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN TRUNC(1.0) < 0 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN SQRT(4.0) < 0 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(ROUND('NaN'::numeric, LENGTH(CONCAT('a', 'b'))), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(ROUND('NaN'::numeric, LENGTH(SUBSTR('a', 1, -1))), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(ROUND('NaN'::numeric, LENGTH(SUBSTRING('a', 1, -1))), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(ROUND('NaN'::numeric, LENGTH(SUBSTR('a', 1, 1))), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, LENGTH(CONCAT('a', x))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, LENGTH(CONCAT('a', 'b'))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, LENGTH(UPPER(x::text))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(ROUND('NaN'::numeric, LENGTH(UPPER(x::text))), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(POWER(0, -1), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, SQRT('-Infinity'::numeric)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LN('-Infinity'::numeric) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R32: fold immutable text functions (UPPER/LOWER/INITCAP/REVERSE/TRIM/REPLACE/LEFT/RIGHT/
        // REPEAT/LPAD/RPAD/OCTET_LENGTH/ASCII) and use exact PG domain/overflow rules for POWER/EXP.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, LENGTH(REPEAT('a', 2))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, POWER(10.0, 101)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LENGTH(LEFT('abc', 1)), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(POWER(-2, 2), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(EXP(501), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN LENGTH(UPPER('a')) > 0 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(CASE WHEN LENGTH(UPPER('a')) > 0 THEN 2 ELSE 1 / 0 END, NULL::numeric) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN LENGTH(UPPER('a')) < 0 THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LENGTH(RIGHT('abc', 1)), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LENGTH(LPAD('a', 3, 'x')), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LENGTH(RPAD('a', 3, 'x')), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(EXP(710), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(POWER(-2, 0.5), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R33: mixed numeric+float POWER selects float8; exact PG 6000 ln / 131072 digit numeric
        // overflow, underflow-to-0, and (-1)^2 = 1 classification; Unicode code-point text compare.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(-2::float8, 2.0000000000000001) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(POWER(10.0, 400::float8), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(POWER(-2.0, 2.000000000000001::float8), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(EXP(6000.0), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(POWER(10.0, 2606.5), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(POWER(10.0, 100001), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LN(EXP(-2304.0)), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LN(POWER(10.0, -1001)), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LOG(POWER(-1.0, 2), 2), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN REVERSE('😀') < 'Ｚ' THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(NULL::numeric, CASE WHEN REVERSE('😀') > 'Ｚ' THEN 2 ELSE 1 / 0 END) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R34: separate proven non-NULL finiteness (`non_null_finite`) from exact 0/1 uncertainty;
        // align `power_var_int` INT4_MAX fast-path gate with math.ts:455; coerce float8 POWER
        // operands before strict NULL shortcut.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(EXP(1e-16), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(POWER(2.0, 1e-16), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(EXP(5999.5), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(POWER(10.0, 2605.7), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(POWER(10.0, -1000.30), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, EXP(1e-16)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(1, POWER(2.0, 1e-16)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, EXP(5999.9)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, POWER(10.0, -1000.305)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(POWER(1.00011, 2147483648), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(POWER(0.9999, -2400000000), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(NULL::float4, 1e400) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(1e400, NULL::float8) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R35: signed INT4_MIN in power_var_int (math.ts & optimizer); exact-near-1 ln(a) without
        // 15-digit cancellation; safe underflow-to-0 band; unfolded EXP/POWER float conversion
        // overflow/underflow in COALESCE; non_null_finite for nested ROUND/TRUNC/LN/LOG/SQRT;
        // unwrap ::numeric in rawNumericLiteralText.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(0.999997, -2147483648) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(0.999997, -2147483649) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(POWER(1.0000000000000001, 1), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LN(POWER(10.0, -1000.301031)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(EXP(5999.5), (1 / 0)::float8) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(POWER(10.0, -1000.30), (1 / 0)::float8) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LOG(ROUND(EXP(1e-16)), 2), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LN(TRUNC(EXP(-1e-16))), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LN(LN(EXP(-1e-16))), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(NULL::float8, 1e4000::numeric) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R36: split positive interval into (0, 1) (`unit_open`) vs (1, +inf) (`gt_one`) for nested
        // LN/LOG/SQRT/ROUND/FLOOR/CEIL/TRUNC; tighten rounding band to 0.3009..0.3011; use Math.log1p
        // near 1; exact IEEE 754 float4/float8 and int2/int4/int8 overflow/underflow thresholds.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LN(LN(10.0)), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, LN(LN(10.0))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(1, LN(LN(10.0))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LN(ROUND(EXP(1.0))), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, SQRT(TRUNC(EXP(1.0)))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LN(POWER(10.0, -1000.305)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LN(EXP(-2303.28)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LN(POWER(10.0, -1000.30)), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(POWER(1.0000000000000001, 0.49), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(POWER(1.01, 5e-15), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(1.0000001, 60000000000) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(0.9999999, -59999999000) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN EXP(-745.0)::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN EXP(-103.5)::float4 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN EXP(709.78270)::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN EXP(88.72282)::float4 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 308.25471)::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN EXP(10.4)::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN EXP(21.49)::int4 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN EXP(43.67)::int8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(EXP(1000.0), 1)::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R37: exact GREATEST/LEAST interval lattice; full-precision IEEE 754 float4/float8 bounds;
        // exclude negative-scale ROUND/TRUNC from unrounded magnitude propagation; evaluate nested
        // rounding before EXP/POWER shortcut; log-space POWER estLn for 1+1e-301; signed int bounds.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LN(LEAST(EXP(1.0), 0.5)), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, LN(LEAST(EXP(1.0), 0.5))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(1, LN(GREATEST(EXP(-1.0), 1))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN COALESCE(LN(GREATEST(EXP(-1.0), 0)), 1 / 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN EXP(709.7827129)::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN EXP(88.7228391)::float4 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN EXP(-103.972078)::float4 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 308.25471557)::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 38.53183948)::float4 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(EXP(10.4), -3)::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(EXP(10.4), -3)::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(EXP(10.4), -2)::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(EXP(10.4), -4)::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(EXP(21.49), -8)::int4 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(EXP(43.67), -18)::int8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(EXP(709.8), -308)::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(FLOOR(CEIL(EXP(0.1))), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(ROUND(CEIL(EXP(0.1))), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(TRUNC(ROUND(EXP(0.6))), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(FLOOR(SQRT(CEIL(EXP(1.2)))), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(1.0 + 1e-301, 1e304)::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LN(POWER(1.0 + 1e-301, -1e305)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LN(LN(POWER(1.0 + 1e-301, 1e301))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LN(TRUNC(POWER(1.0 + 1e-301, 1e301))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (-EXP(10.39721))::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (-EXP(10.39722))::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (-POWER(10.0, 4.515455))::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
      ]) {
        await runParameterizedDiff(sql, []);
      }
    } finally {
      await harness.close();
    }
  }, 60_000);

  it("matches PostgreSQL for R38–R55 high-scale numeric math folding", async () => {
    const harness = createParameterizedDiffHarness();
    const runParameterizedDiff = harness.run;
    try {
      for (const sql of [
        // R38: exact BigInt numeric-math folding across EXP/LN/LOG10/LOG/POWER/SQRT eliminates
        // float-approximation drift on nested rounding, IEEE 754 subnormal boundaries, negative-scale
        // TRUNC, nested LOG/LOG10/SQRT, underflowing near-1 POWER, and numeric(p,s)/large-SQRT casts.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN FLOOR(EXP(10.3972))::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(EXP(10.3972))::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(EXP(10.3972), 0)::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN FLOOR(EXP(21.4875625972))::int4 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(EXP(21.4875625972))::int4 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN FLOOR(-EXP(10.39721))::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (-CEIL(EXP(10.39721)))::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(32770.0, 1), -1)::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(32770.0, 1.0000000000000000000000000000000001), -1)::int2 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN EXP(-745.13321910194121)::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, -323.6072453387797849)::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, -45.1544993495971783)::float4 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(FLOOR(LOG10(CEIL(EXP(2.2)))), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(ROUND(LOG10(ROUND(EXP(2.3)))), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(ROUND(LOG(EXP(300.0), SQRT(EXP(1000.0)))), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(ROUND(LOG(SQRT(EXP(1000.0)), EXP(600.0))), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(FLOOR(LOG(EXP(200.0), SQRT(EXP(1000.0)))), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(ROUND(LOG(EXP(2e-16), EXP(3e-16))), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(ROUND(POWER(1.0 + 1e-301, -1e305)), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(CEIL(POWER(1.0 + 1e-301, -1e305)), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(SIGN(POWER(1.0 + 1e-301, -1e305)), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(ROUND(POWER(1.0 - 1e-303, 2304e303)), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(1.0 + 1e-301, 6000e301) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(1.0 + 1e-301, 5999.999e301) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 100000)::numeric(10, 0) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN SQRT(EXP(5999.9) * EXP(5999.9))::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R39: exact POWER log10 display scale (no *LN10/LN10 loss, -Infinity -> 1000), near-1 LOG
        // precision guard (`LOG(1+1e-21,1+2e-21)` & `LOG(1+1e-1021,2)`), SQRT display scale cap at
        // 1000 (`SQRT(1e-2001)`), and budgeted folding + NUMERIC_MAX_INTEGER_DIGITS overflow on `*`.
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = (398 + FLOOR(LOG(1 + 1e-21, 1 + 2e-21)))::int)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = (399 + SIGN(SQRT(1e-2001)))::int)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = (400 + SIGN(EXP(1 + POWER(10.0, -1e301)) - 2.7182818284590452))::int)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = (400 + SIGN(LN(2.0 + POWER(10.0, -31)) - 0.6931471805599453094172321214582265680755001344))::int)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (FLOOR(LOG(1 + 1e-21, 1 + 2e-21)) - 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(1 + 1e-1021, 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN SQRT(1e-2001)::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        `UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ${Array.from({ length: 40 }, () => "EXP(5999.9)").join("*")} = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v`,
        `UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ${Array.from({ length: 51 }, () => "EXP(5999.9)").join("*")} = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v`,
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, EXP(5999.9) * EXP(5999.9)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R40: no arbitrary product cap (`1e1500*1e1501`), budget-exhausted POWER magnitude fallback
        // across `*`, `+`, `/` and exact 131072 overflow boundary, PG `div_var(rscale+8)` + `round_var`
        // in `numericLogBase`, PG 2-NBASE-digit POWER display scale, and near-1 `POWER(1+1e-31, 0.5)`.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (1e1500 * 1e1501 % 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM u WHERE 1 / (x - 100) = 0) a JOIN u z ON z.x = a.x WHERE a.k = t.id AND (a.x = 400 OR a.x = 400 OR a.x = 400 OR a.x = (399 + SIGN(1e1500 * 1e1501))::int)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 2397) * POWER(10.0, 2398) * POWER(10.0, 2399) * POWER(10.0, 2400) * POWER(10.0, 2402))::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 2500) + POWER(10.0, 2501) + POWER(10.0, 2502) + POWER(10.0, 2503) + POWER(10.0, 2504))::float8 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(0, POWER(10.0, 2500) * POWER(10.0, 2501) * POWER(10.0, 2502) * POWER(10.0, 2503) * POWER(10.0, 2504)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (LOG(1 + 1e-15, 1 + 1e-16) - 0.10000000000000005) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (LOG(1 - 1e-15, 1 - 1e-16) - 0.09999999999999996) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(3.16227766016838, -62) - 9.99999999999987e-32) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(1 + 1e-31, 0.5) - 1) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 65535) * POWER(10.0, 65536) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 65536) * POWER(10.0, 65536) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) * 10.001 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) / 0.01 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) + 9 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R41: 4-NBASE-digit POWER display scale (`POWER(3.16228, -2)`, `POWER(1.23459, -10.9262446)`),
        // `localScale = rscale + 12` in `numericLogBase` (`LOG(1-1e-8, 1+1e-8)`), scientific-notation
        // `(exp10, mantissa)` magnitude tracking avoiding false 131072 overflow, zero-operand guard in
        // magnitude fallback, and division-underflow / zero-divisor / opposite-sign subtraction checks.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(3.16228, -2) - 0.09999985201621899) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(1.23459, -10.9262446) - 0.09999999844470438) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (LOG(1 - 1e-8, 1 + 1e-8) - (-0.99999999)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) * 9.9999999999 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) / 0.100000000001 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) + 8.9999999999 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ((1 / 2) * POWER(10.0, 4000))::int = 1 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, -2000) * POWER(10.0, 4000))::int = 1 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ((1.0 / POWER(10.0, 3000)) * POWER(10.0, 4000))::int = 1 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) - (-9 * POWER(10.0, 131071)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) / 0 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(1 / POWER(10.0, 3000), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R42: verbatim PostgreSQL 18 `power_var_int`/`power_var`/`log_var` scale & precision
        // (`POWER(0.464158883361278, 3)`, `POWER(1.23456789, -10.92717314)`, `LOG(1+4e-13, 1+1e-14)`),
        // exact rational mantissa in unfolded magnitude tracking (`* 1.2 * 3 / 0.36`, `- (-8.999...9)`,
        // `* 9.999...9`, non-terminating `(POWER / 3) * 30`), exact half-away-from-zero division
        // underflow to zero (`LOG(1e1999/POWER(10.0,3000),2)`, `1/(1/POWER(10.0,3000))`, `ABS(...)`,
        // `4.999999999999999e1999` vs `5e1999`), finite*0 zero-divisor (`(POWER(10.0,3000)*0)/0`),
        // and O(1)-guarded `exactPowerOfTenExponent` (`16 x 1e2900`).
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(0.464158883361278, 3) - 0.10000000000000007) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(1.23456789, -10.92717314) - 0.0999999999005824) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (LOG(1 + 4e-13, 1 + 1e-14) - 0.02500000000000488) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) * 1.2 * 3 / 0.36 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) - (-8.99999999999999999 * POWER(10.0, 131071)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) * 9.999999999999999 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 131071) / 3) * 30 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(1e1999 / POWER(10.0, 3000), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(4.999999999999999e1999 / POWER(10.0, 3000), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(5e1999 / POWER(10.0, 3000), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(ABS(1e1999 / POWER(10.0, 3000)), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (1 / POWER(10.0, 3000)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (4.999999999999999e1999 / POWER(10.0, 3000)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (5e1999 / POWER(10.0, 3000)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 3000) * 0) / 0 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        `UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(${Array(16).fill("1e2900").join("*")}, 2) * 1 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v`,
        // R43: 0.5-ULP `libm`-exact `log10(f)` in `pgPowerIntDisplayScale`, PG 18 `div_var`
        // `var2ndigits <= 12` exact/approx threshold in `numericLogBase`, O(log N) trailing-zero
        // stripping for folded `POWER`/`SQRT`/`1e19`, PG `select_div_scale` cap at 1000, exact
        // modular division rounding direction (`/6*60` vs `/3*30` vs `/7*70`), exact rounded
        // near-underflow division propagation (`5e1999/POWER(10.0,3000)/2`), and zero propagation
        // through `/` and `SQRT`.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(2030.9176209047357, -13) - 1.0000000000000001e-43) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (LOG(1 + 4e-50, 1 + 1e-49) - (2.5 - 7e-50)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) / 6 * 60 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) / 7 * 70 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(1e19, 6898) * 1e10 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 1000) * POWER(10.0, 130072) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN SQRT(POWER(10.0, 2000)) * POWER(10.0, 130072) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(1e1999 / POWER(10.0, 3000) / 2, 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (5e1999 / POWER(10.0, 3000) / 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(1e-1001 * POWER(10.0, 3000) / POWER(10.0, 3000), 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / ((POWER(10.0, 3000) * 0) / 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / SQRT(1 / POWER(10.0, 3000)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (0 / POWER(10.0, 3000)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (1e-1001 * POWER(10.0, 3000) / POWER(10.0, 3000)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R44: IEEE-754 fdlibm/musl `log10(double)` in `pgPowerIntDisplayScale`, exact rational offset
        // tracking across chained `/`, `*`, `+`, `FLOOR`/`TRUNC`/`CEIL`/`ROUND`, weight-aware unfolded
        // `SQRT` display scale, and `'NaN'`/`'Infinity'::numeric` zero-division classification.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(0.9120108393559097, 25) - 0.09999999999999988) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(0.9120108393559097, 25) - 0.0999999999999999) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / ((POWER(0.0218416636182868, 56) - 1e-93) * 1e110 - 160) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN FLOOR(POWER(10.0, 131071) / 6) * 60 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 131071) / 6) * 60 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CEIL(POWER(10.0, 131071) / 6) * 60 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) / 3 / 2 * 60 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) / 3 * 30 + 1 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN SQRT(POWER(10.0, 6000)) / 7 * 7 * POWER(10.0, 128072) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 3000) * 0 / 'NaN') = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(POWER(10.0, 3000) * 0 / 'NaN', 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 3000) * 0 / 'Infinity'::numeric) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(POWER(10.0, 3000) * 0 / 'Infinity'::numeric, 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R45: TwoSum compensation in `fdlibmLog10`, untyped negative/zero text divisors in
        // `isUnfoldedZeroConstant`/`isZeroConstantValue`, exact `shift >= 0` & monotonic/large-scale
        // rounding fallback, opposing exact offset cancellation, dominant large `+`, and `SQRT(10^(2k)+off)`.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(0.3593813663804633, 9) - 0.00010000000000000143) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(0.3593813663804633, 9) - 0.0001000000000000014) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 3000) * 0 / '-2') = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN LOG(POWER(10.0, 3000) * 0 / '-2', 2) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 3000) * 0 / '0') = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(POWER(10.0, 131071) / 6, -101) * 60 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 131071), -131055) * 10 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(POWER(10.0, 131071), -131055) * 10 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CEIL(POWER(10.0, 131071) / 6::numeric(102, 101)) * 60 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN FLOOR(-POWER(10.0, 131071) / 6::numeric(102, 101)) * 60 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CEIL(ROUND(POWER(10.0, 131071), 101) / 6) * 60 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN FLOOR(-ROUND(POWER(10.0, 131071), 101) / 6) * 60 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN SQRT(POWER(10.0, 6000) + 1) * POWER(10.0, 128072) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 131071) / 3 + POWER(10.0, 131071) / 6) * 20 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 131071) / 3 - (-POWER(10.0, 131071) / 6)) * 20 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 131071) / 3 * 30 + 1e101) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R46: `DIV('NaN','0')` / `MOD('NaN','0')` NaN numerator before zero-divisor error, and exact
        // small-digit materialization for large negative rounding scales (`shift <= 118`) plus
        // `shift > 118` guard on monotonic/sign-only rounding.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN DIV('NaN', '0') = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN MOD('NaN', '0') = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 131071) / 3, -131058) * 30.0000000000001 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(POWER(10.0, 131071) / 3, -131058) * 30.0000000000001 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 131071) / 3, -131058) * 30.0000000000004 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R47: bounded prior rounding error (`roundErrExp10`) enables exact `shift <= 118`
        // materialization after high-scale division or nested `TRUNC`/`ROUND`.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 131071) / 3::numeric(102, 101), -131050) * 30.00000000001 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(TRUNC(POWER(10.0, 131071) / 3, -130951), -130952) * 30.00000000001 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 131071) / 3::numeric(102, 101), -131058) * 30.0000000000001 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 131071) / 3::numeric(102, 101), -130951) * 30.00000000001 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R48: preserve non-zero `roundDir` as non-exact when `roundErrExp10` is absent, and
        // propagate conservative `roundErrExp10` across multiplication and same-sign addition.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 130970) / 3 * 3e101, -131050) * 10 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 131071) / 3::numeric(102, 101) + POWER(10.0, 131071) / 3::numeric(102, 101) * 2, -131050) * 10 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R49: tight scientific `roundErr = (mant, exp10)` avoids 10x power-of-10 inflation across
        // chained `TRUNC`/`ROUND` + addition/multiplication at adjacent negative scales, including
        // `shift > 118` bounded-error grid resolution.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(TRUNC(POWER(10.0, 131071) / 3, -130951) + TRUNC(POWER(10.0, 131071) / 3, -130951), -130952) * 15 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(POWER(10.0, 126071) / 3 * TRUNC(POWER(10.0, 5000) / 6, -4880), -130952) * 180 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(TRUNC(POWER(10.0, 131071) / 3, -130951) + TRUNC(POWER(10.0, 131071) / 3, -130951) * 2, -130953) * 10 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(TRUNC(POWER(10.0, 131071) / 3, -130951) + TRUNC(POWER(10.0, 131071) / 3, -130951) * 2, -130952) * 10 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(TRUNC(POWER(10.0, 131071) / 3, -130951) + TRUNC(POWER(10.0, 131071) / 3, -130951) * 2, -130951) * 10 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(TRUNC(POWER(10.0, 131071) / 3, -130800) * 3, -130801) * 10 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CEIL(POWER(10.0, 131071) / 3::numeric(102, 101) * 3) * 10 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(TRUNC(POWER(10.0, 131071) / 6, -130800), -130801) * 60 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R50: exact BigInt comparison against rational distance to rounding boundaries avoids fixed
        // 1e-9 absolute-margin loss when `eps` and boundary distance are both < 1e-9.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(TRUNC(POWER(10.0, 131071) / 6666666666, -130941), -130951) * 66666666660 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(TRUNC(-POWER(10.0, 131071) / 6666666666, -130941), -130951) * 66666666660 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(ROUND(POWER(10.0, 131071) / 9090909091, -130940), -130950) * 90909090910 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(TRUNC(POWER(10.0, 131071) / 6666666666, -130931), -130941) * 66666666660 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R51: when `exact.num > exact.den` at `exp10 = 131072` with a negative rounding error
        // (`roundDir < 0`), only report overflow when `roundErr < ((num - den) / den) * 10^131072`
        // (`10 + 1e-119` fits, while `10 + 2e-119` overflows with `22003`).
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(ROUND(POWER(10.0, 131071) / 4000000000.4, -130931) * 0.2, -130941) * 20000000002 * (10 + 1e-119) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(ROUND(POWER(10.0, 131071) / 4000000000.4, -130931) * 0.2, -130941) * 20000000002 * (10 + 2e-119) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R52: scaled `ExactRationalOffset` (`(num / den) * 10^exp10`) preserves exact rounding
        // corrections across arbitrary scales, repeated idempotent TRUNC, exact offset cancellation
        // (`TRUNC(10^131071/3,-130951)*30 + 10^130952 = 10^131072`), and positive-offset overflow.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 131071) / 3, -130951) * 30 + POWER(10.0, 130952) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 131071) / 3, -130951) * 30 + POWER(10.0, 130952) * 1.1 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(TRUNC(POWER(10.0, 131071) / 3, -130951), -130951) * 3 * (10 + 2e-119) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND(POWER(10.0, 131071) / 6, -130951) * 6 * (10 - 1e-119) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R53: keep significant main-term addends in `hi.exact` (only fold into `hi.offset` when
        // `lo.exp10 <= hi.offset.exp10 + 2` or `diff > 125`), and check `effectiveRoundDir(mag) >= 0`
        // on the `exactExp10` overflow fallback so negative offsets are never ignored.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (TRUNC(POWER(10.0, 131071) / 3, -130951) + POWER(10.0, 131066)) / 3 * 90 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (TRUNC(POWER(10.0, 131071) / 3, -130951) + POWER(10.0, 131066)) * 29.9999 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 131071) / 3, -130951) * 30 + POWER(10.0, 130949) * (1 + 1e-119) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R54: compute `exactOverflow` from full normalized `(rawNum, rawDen)` before discarding
        // rationals over the 100-hex cap, and fold `lo` into `hi.offset` when `hi.exact + lo.exact`
        // exceeds the cap (`10^121 + 1`).
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 131071) / 3, -130947) * 30 + POWER(10.0, 130951) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (TRUNC(POWER(10.0, 131071) / 3, -130947) * 3 + POWER(10.0, 130950)) * 10 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (TRUNC(POWER(10.0, 131071) / 3, -130831) + POWER(10.0, 130971)) * 3 * (10 - 1e-100) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R55: never fold addends within float64 mantissa precision (`diff <= 16`) into `hi.offset`,
        // preserving exact float64 mantissa for downstream approximate multiplication and division.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 131071) + POWER(10.0, 131068) * (1 + 1e-119)) * 9.999 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) * 1.0001 / ((POWER(10.0, 5000) + POWER(10.0, 4997) * (1 + 1e-118)) / POWER(10.0, 5001)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
      ]) {
        await runParameterizedDiff(sql, []);
      }
    } finally {
      await harness.close();
    }
  }, 60_000);

  it("matches PostgreSQL for R56–R79 numeric offsets, constant barriers, and JSON LIMIT deferral", async () => {
    const schema = PARAMETERIZED_DIFF_SCHEMA;
    const harness = createParameterizedDiffHarness();
    const runParameterizedDiff = harness.run;
    try {
      for (const sql of [
        // R56: absorb compact offsets back into `exact`, recenter carry/borrow offsets across 10/1,
        // and keep `mantissa` accurate to float64 precision for `diff <= 16` offsets so both exact
        // (`* 10`, `/ 0.1`, `TRUNC`) and approximate (`* 9.999`, `/ 0.100013`) follow-ups match PG.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 131071) + POWER(10.0, 131055) * (1 + 1e-118)) * 10 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 131071) + POWER(10.0, 131055) * (1 + 1e-118)) / 0.1 = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) * (1 + 11e-12) / ((POWER(10.0, 5000) + POWER(10.0, 4989) * (1 + 1e-117)) / POWER(10.0, 5001)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) * (1 + 11e-12) / (TRUNC((POWER(10.0, 5000) + POWER(10.0, 4989) * (1 + 1e-117)), -4879) / POWER(10.0, 5001)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 5000) + POWER(10.0, 4997) * (1 + 1e-118)) / 0.100013 * POWER(10.0, 126071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 5000) + POWER(10.0, 4997) * (1 + 1e-115)) * 9.999 * 1.0001 * POWER(10.0, 126071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 5000) + POWER(10.0, 4985) * (1 + 1e-115)) * 9.999999999999999 * POWER(10.0, 126071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(POWER(10.0, 5000) / 3, -4996) * 3 / 0.9999 * POWER(10.0, 126072) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R57: keep division rounding offsets separate (absorb lazily only for divisors) so subsequent
        // multiplications with high-precision factors do not overflow the 100-hex exact rational cap.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (6 + 1e-101) * 10 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ((POWER(10.0, 5000) / (POWER(10.0, 5000) * 3)) * (3 + 1e-101) + 1e-20) * 10 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R58: lazily absorb compact offsets when both multiplication operands carry offsets so
        // products of rounded quotients preserve overflow (22003) and division-by-zero (22012) errors.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 5000) / (POWER(10.0, 5000) * 3)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * 180 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) / ((POWER(10.0, 5000) / (POWER(10.0, 5000) * 3)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 3)) * 0.9) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / ((POWER(10.0, 5000) / (POWER(10.0, 5000) * 3)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 3)) * 9 * POWER(10.0, 4000) / (POWER(10.0, 5000) * 2)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R59: retain a compact positive lowerBound alongside absorbed dual-offset products so later
        // high-precision multiplications that exceed 100 hex digits still prove 22003 overflow.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (36 + 1e-101) * 10 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6.00000000000000000000000000000000000000000000000000000)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6.0000000000000000000000000000000000000000000000000000000000000000000000000000000)) * (36 + 1e-101) * 10 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6.0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (36 + 1e-101) * 10 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R60: never overwrite primary magnitude with lowerBound (keep primary for float64 magnitude
        // and division denominators; consult lowerBound only to independently prove 22003 overflow).
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 5000) + POWER(10.0, 4997) * (1 + 1e-119)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (59.99 + 1e-101) * POWER(10.0, 126071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (((POWER(10.0, 5000) + POWER(10.0, 4997) * (1 + 1e-119)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * 6) + (POWER(10.0, 5000) / (1 + 1e-101))) * 4.999 * POWER(10.0, 126071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 4000) * 0.5001 / ((POWER(10.0, 5000) + POWER(10.0, 4997) * (1 + 1e-119)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (6 + 1e-101))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R61: propagate proven rounded lowerBounds through ROUND/TRUNC/FLOOR/CEIL (keeping primary
        // independent) and restrict the hi-only addition fallback to diff > 125 && !hiNearOff.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND((POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (36 + 1e-101), 0) * 10 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC((POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (36 + 1e-101), 0) * 10 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (POWER(10.0, 5000) / 6 * 12 + (POWER(10.0, 5000) + POWER(10.0, 4997) * (1 + 1e-119))) * 4 * POWER(10.0, 126071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R62: never round an approximate float64 mantissa across integer/half-integer boundaries;
        // use the interval-proven exact rounded result from lowerBound across small and large shifts.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ROUND((POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (54 - 1e-16 + 1e-101)) * 6 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 4000) * 0.75 / (TRUNC((POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (72 - 1e-16 + 1e-101), 0) * POWER(10.0, 5000))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 4012) * 0.99999999999975 / (FLOOR(((POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (72 - 1e-16 + 1e-101)) * POWER(10.0, 12)) * POWER(10.0, 5000))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 4013) * 0.999999999999975 / (CEIL(((POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (POWER(10.0, 5000) / (POWER(10.0, 5000) * 6)) * (72 - 1e-16 + 1e-101)) * POWER(10.0, 13)) * POWER(10.0, 5000))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R63: compute exact base-10000 (weight, firstDigit) across arbitrarily distant offsets
        // (including borrows across 10000^k) so pgSelectDivScale matches PG 18.3 select_div_scale.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 4000) * (1.0 - 1e-18) / (TRUNC(((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30) / 9.4e20) * ((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30) / 9.4e20) * (1.7672 + 1e-101)) * POWER(10.0, 5000))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 4000) * (1.5 - 1e-18) / (FLOOR(-(((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30) / 9.4e20) * ((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30) / 9.4e20) * (1.7672 + 1e-101))) * POWER(10.0, 5000))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 4000) * (2 - 1e-18) / (CEIL((ABS(-(((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30) / 9.4e20) * ((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30) / 9.4e20) * (1.7672 + 1e-101))) + 1)) * POWER(10.0, 5000))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 4012) * (1.0000000000005 - 1e-18) / (CEIL(((((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30) / 9.4e20) * ((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30) / 9.4e20) * (1.7672 + 1e-101)) * POWER(10.0, 12))) * POWER(10.0, 5000))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 4000) * (1.0 - 1e-18) / (TRUNC(((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 3) / 9.4e19) * ((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 3) / 9.4e19) * (1.7672 + 1e-101)) * POWER(10.0, 5000))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R64: retain signed compactBound for dual negative offsets (`roundDir = -1`, upper-anchored
        // interval `[exact - roundErr, exact)`) so subsequent high-precision rounding preserves
        // 22003 overflow and 22012 division-by-zero errors without false positives.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC(((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30) / 9.4e20) * ((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30) / 9.4e20) * (1 + 1e-101)) * 10 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 4012) * (1 - 1e-18) / (TRUNC(((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30) / 9.4e20) * ((POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30) / 9.4e20) * (1.76720000000000001 + 1e-101) * 1e12) * POWER(10.0, 5000))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R65: derive exact net offset direction for opposite-sign dual-offset products via
        // comparePositiveScaledRatios so mixed-offset products retain sound compactBounds.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN TRUNC((POWER(10.0, 5000) / (POWER(10.0, 4980) * 6) * 60 / 9.4e20) * (POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30 / 9.4e20) * (1.7672 + 1e-101) * 1e12) * 5 * POWER(10.0, 131059) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 4000) * 1000000000000.25 / (CEIL((POWER(10.0, 5000) / (POWER(10.0, 4980) * 6) * 60 / 9.4e20) * (POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30 / 9.4e20) * (1.7672 + 1e-101) * 1e12) * POWER(10.0, 5000))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R66: preserve a 110-decimal-digit sound directional compactBound when a normalized exact
        // rational exceeds MAX_EXACT_RATIONAL_HEX and retain the tighter compactBound across
        // multiplication/addition so CEIL/FLOOR/TRUNC/ROUND near integer boundaries match PG 18.3.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CEIL(((POWER(10.0, 5000) / (POWER(10.0, 4980) * 6) * 60.00000000000000000000 / 91e19) * (POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30 / 97e19) * (1.7654 + 1e-101) * 1e12)) * 5 * POWER(10.0, 131059) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 4000) * 999999999999.99 / (CEIL(((POWER(10.0, 5000) / (POWER(10.0, 4980) * 6) * 60.00000000000000000000 / 91e19) * (POWER(10.0, 5000) / (POWER(10.0, 4980) * 3) * 30 / 97e19) * (1.7654 + 1e-101) * 1e12)) * POWER(10.0, 5000))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R67: use round-to-nearest directional truncation and opposite-direction bound intersection
        // so balanced cancellation products near integers retain upper/lower rounding proofs, and
        // recognize strict upper-bounded quotients at 0.5 ULP as division underflow to zero.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CEIL(POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 3) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 11)) * 33 * (1 + 1e-62) + (1 - 1e-62)) * 5 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (9e-1001 / CEIL(POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 3) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 11)) * 33 * (1 + 1e-62) + (1 - 1e-62))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (POWER(10.0, 4000) * (1 + 2e-61) / (2 * POWER(10.0, 5000) * (1 + 1e-61) * (1 + 1e-61))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R68: use tight rational truncation error (rem/rawDen or (rawDen-rem)/rawDen) in
        // makeTruncatedCompactBound instead of a full ULP so retruncating upper/lower bounds
        // preserves integer-boundary proofs for FLOOR/CEIL/TRUNC/ROUND.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN FLOOR((POWER(10.0, 5000) / POWER(10.0, 5000)) * (2 + 1e-111) * (1 + 2e-111) * (1 - 1e-11) + (8 + 2e-11)) * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (49e-1001 / FLOOR((POWER(10.0, 5000) / POWER(10.0, 5000)) * (2 + 1e-111) * (1 + 2e-111) * (1 - 1e-11) + (8 + 2e-11))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R69: promote a sound exact rounded compactBound in roundUnfoldedMagnitude when primary
        // cannot prove the rounding boundary (e.g. partial-absorbed 1/13 * 1/7 * 13 * 7 + 1).
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CEIL((POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 13)) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 7)) * 13 * 7 + 1) * 5 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (9e-1001 / CEIL((POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 13)) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 7)) * 13 * 7 + 1)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R70/R71: retain both strict interval endpoints (compactBound lower + compactBoundHi upper)
        // through downstream arithmetic and rounding so both sides of a rounding boundary stay proven.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CEIL((POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 73)) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 31)) * 73 * (1 - 1e-111) * 31 + (1 + 1e-111)) * 5 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (9e-1001 / CEIL((POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 73)) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 31)) * 73 * (1 - 1e-111) * 31 + (1 + 1e-111))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CEIL((POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 73)) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 31)) * 73 * (1 - 1e-111) * 31 + (1 + 2e-111)) * 4 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CEIL((POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 73)) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 41)) * 73 * (1 - 1e-111) * 41 + (1 + 18e-112)) * 4 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R72: subtract floored anchor gap during same-direction intersection (`e_other - (U_other - U_best)`)
        // and handle opposite-sign directional operand pairs (`lDir > 0, rDir < 0` and `lDir < 0, rDir > 0`)
        // in divideUnfoldedMagnitudes(forDirectCheck=true).
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN CEIL((POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 73)) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 61)) * 73 * (1 - 1e-111) * 61 + (1 + 2e-111)) * 4 * POWER(10.0, 131071) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (11e-1001 / CEIL((POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 73)) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 61)) * 73 * (1 - 1e-111) * 61 + (1 + 2e-111))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / ((((POWER(10.0, 5000) / POWER(10.0, 5000)) * (1 + 1e-65) * (1 - 1e-65)) * 5e-1001) / ((POWER(10.0, 5000) / POWER(10.0, 5000)) * (1 + 1e-65) * (1 + 1e-65))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / ((((POWER(10.0, 5000) / POWER(10.0, 5000)) * (1 + 1e-65) * (1 + 1e-65)) * 5e-1001) / ((POWER(10.0, 5000) / POWER(10.0, 5000)) * (1 + 1e-65) * (1 - 1e-65))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (((POWER(10.0, 5000) / POWER(10.0, 5000)) * (1 + 1e-65) * (1 + 1e-65)) * POWER(10.0, 131071)) / (((POWER(10.0, 5000) / POWER(10.0, 5000)) * (1 + 1e-65) * (1 - 1e-65)) * 0.1) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN (((POWER(10.0, 5000) / POWER(10.0, 5000)) * (1 + 1e-65) * (1 - 1e-65)) * POWER(10.0, 131071)) / (((POWER(10.0, 5000) / POWER(10.0, 5000)) * (1 + 1e-65) * (1 + 1e-65)) * 0.1) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R73: retain compact endpoints alongside exact/absorbed-offset primaries in
        // divideUnfoldedMagnitudes(forDirectCheck=true) so mixed-offset/truncated quotients match PG.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (((POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 3)) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 3)) * 9 * 5e-1001) / ((POWER(10.0, 5000) / POWER(10.0, 5000)) * (1 + 1e-65) * (1 + 1e-65))) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ((POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 3)) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 3)) * 9 * POWER(10.0, 131071)) / ((POWER(10.0, 5000) / POWER(10.0, 5000)) * (1 + 1e-65) * (1 + 1e-65) * 0.1) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / (((POWER(10.0, 5000) / POWER(10.0, 5000)) * (1 + 1e-65) * (1 + 1e-65) * 5e-1001) / ((POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 3)) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 3)) * 9)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ((POWER(10.0, 5000) / POWER(10.0, 5000)) * (1 + 1e-65) * (1 + 1e-65) * POWER(10.0, 131071)) / ((POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 3)) * (POWER(10.0, 5000) * 1e-60 / (POWER(10.0, 4940) * 3)) * 9 * 0.1) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R74: exact cross-product sign `(L_off * R_main - L_main * R_off)` in direct division
        // resolves same-direction offsets and exact cancellation at arbitrary `offDiff` (22012, 22003,
        // OK controls, and exact offset cancellation 22003).
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / ((POWER(10.0, 3000) / 3e2900 * 5e-1000) / (POWER(10.0, 3000) / 3e2899)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) / 3 / (POWER(10.0, 3000) / 3e2900 * 1e-101) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN 1 / ((POWER(10.0, 3000) / 3e2899 * 5e-1002) / (POWER(10.0, 3000) / 3e2900)) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN POWER(10.0, 131071) / 3 / (POWER(10.0, 3000) / 6e2900 * 2e-101) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = CASE WHEN ((POWER(10.0, 5000) * 1e-100 / (POWER(10.0, 4900) * 3)) * 3 * POWER(10.0, 131071)) / ((POWER(10.0, 5000) * 1e-100 / (POWER(10.0, 4900) * 3)) * 3 * 0.1) = 0 THEN 0 ELSE 1 / (x - 100) END) WHERE id = 1 RETURNING id, v",
        // R75: exact 4-term threshold comparison `(L_main + L_off) - K * (R_main + R_off)` for
        // near-threshold perturbations (22003, 22012, and OK controls — both correlated and
        // uncorrelated), plus left-to-right constant-FALSE AND short-circuiting.
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = POWER(10.0, 131071) / 3 * (1 - 1e-102) / (POWER(10.0, 3000) / 3e2900 * 1e-101)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = 1 / (POWER(10.0, 3000) / 3e2900 * 5e-1000 * (1 + 1e-102) / (POWER(10.0, 3000) / 3e2899))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = POWER(10.0, 131071) / 3 * (1 - 1e-101) / (POWER(10.0, 3000) / 3e2900 * 1e-101)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 400 AND x = 1 / (POWER(10.0, 3000) / 3e2900 * 5e-1000 * (1 + 1e-101) / (POWER(10.0, 3000) / 3e2899))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE x = 400 AND x = POWER(10.0, 131071) / 3 * (1 - 1e-102) / (POWER(10.0, 3000) / 3e2900 * 1e-101)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE x = 400 AND x = 1 / (POWER(10.0, 3000) / 3e2900 * 5e-1000 * (1 + 1e-102) / (POWER(10.0, 3000) / 3e2899))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE x = 400 AND x = POWER(10.0, 131071) / 3 * (1 - 1e-101) / (POWER(10.0, 3000) / 3e2900 * 1e-101)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE x = 400 AND x = 1 / (POWER(10.0, 3000) / 3e2900 * 5e-1000 * (1 + 1e-101) / (POWER(10.0, 3000) / 3e2899))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND FALSE AND x = POWER(10.0, 131071) / 3 / (POWER(10.0, 3000) / 3e2900 * 1e-101)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND FALSE AND x = 1 / (POWER(10.0, 3000) / 3e2900 * 5e-1000 / (POWER(10.0, 3000) / 3e2899))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = POWER(10.0, 131071) / 3 / (POWER(10.0, 3000) / 3e2900 * 1e-101) AND FALSE) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id AND x = 1 / (POWER(10.0, 3000) / 3e2900 * 5e-1000 / (POWER(10.0, 3000) / 3e2899)) AND FALSE) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE FALSE AND x = POWER(10.0, 131071) / 3 / (POWER(10.0, 3000) / 3e2900 * 1e-101)) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE FALSE AND x = 1 / (POWER(10.0, 3000) / 3e2900 * 5e-1000 / (POWER(10.0, 3000) / 3e2899))) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE x = POWER(10.0, 131071) / 3 / (POWER(10.0, 3000) / 3e2900 * 1e-101) AND FALSE) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE x = 1 / (POWER(10.0, 3000) / 3e2900 * 5e-1000 / (POWER(10.0, 3000) / 3e2899)) AND FALSE) WHERE id = 1 RETURNING id, v",
        // R76: correlated joins with base filters + constant errors / FALSE, casted FALSE,
        // IS FALSE, 1=2, 0::boolean, 'false'::boolean, and NULL::boolean controls.
        "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id = c.id WHERE b.id = t.id AND b.v = 4 AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT b.v FROM t b LEFT JOIN t c ON b.id = c.id WHERE b.id = t.id AND b.v = 4 AND NULL::boolean AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id = c.id WHERE b.id = t.id AND b.v = 4 AND 1 / 0 = 0 AND FALSE) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id = c.id WHERE b.id = t.id AND FALSE AND b.v = 1 / 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT v FROM t WHERE FALSE::boolean AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT v FROM t WHERE TRUE IS FALSE AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT v FROM t WHERE 1 = 2 AND v = 1 / 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT v FROM t WHERE NOT TRUE AND v = 1 / 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT v FROM t WHERE 1 IS DISTINCT FROM 1 AND v = 1 / 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT v FROM t WHERE 'false'::boolean AND v = 1 / 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT b.x FROM (SELECT k, x FROM u) b JOIN t c ON c.id = b.k WHERE FALSE AND c.v = 1 / 0) WHERE id = 1 RETURNING id, v",
        // R77: derivedjoin error-before-FALSE, PG boolean prefixes, 3VL logicals, boolean
        // comparisons, UTF-8/BOM text comparisons, and decimal literal comparisons.
        "UPDATE t SET v = (SELECT b.v FROM (SELECT id, v FROM t) b JOIN t c ON b.id = c.id WHERE b.v = 4 AND 1 / 0 = 0 AND FALSE) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id = c.id WHERE b.id = t.id AND b.v = 4 AND 'fa'::text::bool AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id = c.id WHERE b.id = t.id AND b.v = 4 AND (NULL OR FALSE) IS TRUE AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id = c.id WHERE b.id = t.id AND b.v = 4 AND (NULL AND TRUE) IS TRUE AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id = c.id WHERE b.id = t.id AND b.v = 4 AND (1 = 2) = TRUE AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT v FROM t WHERE '😀' < 'Ｚ' AND v = 1 / 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT v FROM t WHERE 'x' = '\uFEFFx' AND v = 1 / 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT v FROM t WHERE 1.0 = 2.0 AND v = 1 / 0) WHERE id = 1 RETURNING id, v",
        // R78: constant-comparison auto-parameterization guard, decimal zero comparison at large
        // scale, left-to-right zeroSourceMayError in OR, and open-conjunct join error barrier.
        "UPDATE t SET v = (SELECT v FROM t WHERE 1 / 2 = 1 AND v = 4 AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT v FROM t WHERE ABS(1) = 2 AND v = 4 AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT v FROM t WHERE '1'::text::int = 2 AND v = 4 AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT v FROM t WHERE 1e-1002 < 0.0 AND v = 1 / 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT v FROM t WHERE (1 / 0 = 0 OR TRUE) AND v = 4) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT b.v FROM t b, t c WHERE 1 / 0 = 0 AND b.v + c.v = 4) WHERE id = 1 RETURNING id, v",
        // R79: zero-column uncertain/CASE/COALESCE constant-FALSE short-circuiting before later
        // constant errors, plus equijoin hash-join preservation under zero-source predicates.
        "UPDATE t SET v = (SELECT b.v FROM t b, t c WHERE 'x' LIKE 'y' AND b.id = c.v AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT b.v FROM t b, t c WHERE 2 IN (1, 3) AND b.id = c.v AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT b.v FROM t b, t c WHERE COALESCE(FALSE, TRUE) AND b.id = c.v AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT b.v FROM t b, t c WHERE (CASE WHEN TRUE THEN FALSE ELSE ABS(1) = 1 END) AND b.id = c.v AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
        "UPDATE t SET v = (SELECT b.v FROM t b, t c WHERE (CASE WHEN FALSE THEN 1 / 0 = 0 ELSE FALSE END) AND b.v + c.v = 4 AND 1 / 0 = 0) WHERE id = 1 RETURNING id, v",
      ]) {
        await runParameterizedDiff(sql, []);
      }
      for (const sql of [
        "UPDATE t SET v = CASE WHEN 10 / t.id > 1 THEN (SELECT x FROM u WHERE k = t.id ORDER BY x LIMIT 1) ELSE v END RETURNING id, v",
        "UPDATE t SET v = (SELECT x FROM u WHERE k = t.id ORDER BY x LIMIT 1) WHERE 10 / t.id > 1 RETURNING id, v",
      ]) {
        const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
        await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
        try {
          for (const stmt of [...schema, "INSERT INTO u VALUES (5, 0, 500)"]) {
            await db.execute(stmt);
            await pg.exec(stmt);
          }
          const minnowRes = await db.execute(sql);
          const minnowRows = Array.from({ length: minnowRes.rowCount }, (_, r) => ({
            id: resultCell(minnowRes, r, 0),
            v: resultCell(minnowRes, r, 1),
          })).sort((a, b) => Number(a.id) - Number(b.id));
          const pgRows = (
            (await pg.query(sql)).rows as Array<{ id: number; v: number | null }>
          ).sort((a, b) => a.id - b.id);
          expect(minnowRows, sql).toEqual(pgRows);
        } finally {
          await db.close();
        }
      }
      harness.invalidateSchema();

      // 9. JSON projection under LIMIT defers row-demanded CardinalityError (21000) on rows beyond LIMIT
      await runParameterizedDiff(
        "SELECT (JSON_OBJECT('a' VALUE CASE WHEN id = 2 THEN (SELECT x FROM u) ELSE 1 END))->>'a' AS val FROM t LIMIT 1",
        [],
      );
      await runParameterizedDiff(
        "SELECT (JSON_OBJECT('a' VALUE CASE WHEN id = 2 THEN (SELECT x FROM u) ELSE 1 END))->>'a' AS val FROM t LIMIT 2",
        [],
      );
    } finally {
      await harness.close();
    }
  }, 60_000);

  it("matches PostgreSQL for R80/R81 zero-source constant barriers, FULL JOIN WHERE FALSE, and nullable IN ordering", async () => {
    const cases = [
      // R80: true uncertain constants still reach later errors ahead of row filters, and
      // leading zero-source errors run on ready[0] before nonmatching equijoins.
      "UPDATE t SET v = (SELECT v FROM t WHERE 'x' LIKE 'x' AND v = 4 AND 1 / 0 = 0) RETURNING v",
      "UPDATE t SET v = (SELECT v FROM t WHERE 2 IN (1, 2) AND v = 4 AND 1 / 0 = 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b, t c WHERE 1 / 0 = 0 AND b.v = c.id) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b, t c WHERE 'x' LIKE 'x' AND b.id = c.v AND 1 / 0 = 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id = c.v WHERE NULL::boolean AND 1 / 0 = 0 AND FALSE) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b WHERE 1 / 0 = 0 AND 'x' LIKE 'y' AND 2 / 0 = 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b, t c WHERE b.id = t.id AND 'x' LIKE 'y' AND b.v = c.id AND 1 / 0 = 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b, t c WHERE b.id = t.id AND 'x' LIKE 'x' AND b.v = c.id AND 1 / 0 = 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id = c.v WHERE b.id = t.id AND 'x' LIKE 'y' AND b.v = 4 AND 1 / 0 = 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b LEFT JOIN t c ON b.id = c.id WHERE b.v = 4 AND 1 / 0 = 0) RETURNING v",
      // R81: FULL JOIN WHERE FALSE, unattached FALSE/LIKE/NULL barriers, nullable IN, and
      // preserving earlier fallible predicates ahead of later zero-source constants.
      "UPDATE t SET v = (SELECT d.id FROM t b CROSS JOIN t c FULL JOIN t d ON c.id = d.id WHERE FALSE) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b, t c WHERE b.id = c.id AND FALSE AND b.v = 1 / 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b, t c WHERE b.id = c.id AND 'x' LIKE 'y' AND 1 / (b.id - c.id) = 0) RETURNING v",
      "UPDATE t SET v = (SELECT v FROM t WHERE v = 1 / 0 AND ABS(1) = 2) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b WHERE b.id = t.id AND 1 IN (2, NULL) AND 1 / 0 = 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON NULL::boolean AND b.v = 1 / 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.v WHERE (SELECT TRUE) AND 1 / (c.id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.v WHERE 1 / (c.id - 1) = 1 AND ABS(1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id = c.id WHERE b.id = c.id AND NULL::boolean AND 1 / (b.id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b WHERE b.v = 1 / 0 AND CASE WHEN 'a' LIKE 'a' THEN FALSE ELSE 1 / 0 = 0 END) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM (SELECT * FROM t) b JOIN t c ON b.id = c.id WHERE 1 / (b.id - 1) = 1 AND 2 IN (1, 3)) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM (SELECT * FROM t) b JOIN t c ON b.id = c.id WHERE FALSE AND 1 / (c.id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT c.id FROM t b JOIN t c ON NULL::boolean WHERE (SELECT 1 / (id - 1) FROM t) = 1) RETURNING v",
      // R82: derived join error preservation, mixed-type NOT IN, init-plan/zero-source ordering,
      // and trailing LIKE escape error preservation.
      "UPDATE t SET v = (SELECT b.id FROM (SELECT * FROM t) b JOIN t c ON c.id = 1 / 0 WHERE 2 IN (3, 4)) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM (SELECT * FROM t) b FULL JOIN t c ON b.id = c.id WHERE c.id = 1 / 0 AND 2 IN (3, 4)) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM (SELECT * FROM t) b LEFT JOIN t c ON b.id = 1 / 0 WHERE FALSE) RETURNING v",
      "UPDATE t SET v = (SELECT id FROM t WHERE '01' NOT IN ('1', 2) AND 1 / 0 = 0) RETURNING v",
      "UPDATE t SET v = (SELECT id FROM t WHERE 9007199254740993 NOT IN (9007199254740992, 0::float8) AND 1 / 0 = 0) RETURNING v",
      "UPDATE t SET v = (SELECT id FROM t WHERE (SELECT FALSE) AND 1 / (id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT id FROM t WHERE 1 / (id - 1) = 1 AND ABS(1) = 2) RETURNING v",
      "UPDATE t SET v = (SELECT id FROM t WHERE id = 8 AND ABS(1) = 1 AND v = 1 / 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.v WHERE 'a' LIKE 'a' AND b.v = 1 / 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.v WHERE 'a' LIKE '\\') RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b CROSS JOIN t c FULL JOIN t d ON c.id = d.id WHERE b.id = 1 / 0 AND FALSE) RETURNING v",
      "UPDATE t SET v = (SELECT c.id FROM t b JOIN t c ON b.v = 1 / 0 WHERE (SELECT FALSE)) RETURNING v",
      "UPDATE t SET v = (SELECT c.id FROM t b JOIN t c ON b.id = c.v AND (SELECT TRUE) AND 1 / (b.id - 1) = 1 WHERE TRUE) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id = c.v WHERE b.id = c.id AND (SELECT TRUE) AND 1 / (c.id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.v WHERE 16777217 IN (16777216, 0::real) AND 1 / (c.id - 1) = 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.v WHERE 1.1 IN (1.1::real, 0) AND 1 / (c.id - 1) = 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b WHERE FALSE NOT IN (NULL, TRUE) AND 1 / 0 = 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b WHERE 1 NOT IN (2, NULL) AND 1 / 0 = 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b WHERE 1 NOT IN (1, NULL) AND 1 / 0 = 0) RETURNING v",
      // R83 cases: 3-table initPlan nested memory admission, numeric(p,s) / OR constant errors,
      // multi-guard accumulation, right-side ON constant error with initPlan, and build-side equivalence.
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id JOIN t d ON c.id = d.id WHERE (SELECT TRUE) AND b.id + 0 = 1) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id JOIN t d ON c.id = d.v WHERE (SELECT TRUE) AND 1 / (b.id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id AND b.id = c.v WHERE c.v = 100::numeric(1, 0)) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id AND b.id = c.v WHERE 1 / (c.id - 1) = 1 OR 1 / 0 = 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id AND b.id = c.v WHERE 'a' LIKE 'a' AND 1 / (b.id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id WHERE (SELECT TRUE) AND b.id + 0 = 1 AND 'a' LIKE 'b' AND 1 / (b.id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id WHERE 'a' LIKE 'a' AND b.id + 0 = 1 AND 'a' LIKE 'b' AND 1 / (b.id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON c.v = 1 / 0 WHERE (SELECT FALSE)) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON c.v = 1 / 0 WHERE (SELECT NULL::bool)) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id AND b.id = c.v WHERE ABS(1) = 1 AND 1 / (b.id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id AND b.id = c.v WHERE 2 IN (1, 2) AND 1 / (b.id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id AND b.id = c.v WHERE 1 / 2 = 0 AND 1 / (b.id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id AND b.id = c.v WHERE div(4, 2) = 2 AND 1 / (b.id - 1) = 1) RETURNING v",
      // R84 cases: skipEmptyProbe must not hide constant/initPlan errors in hash join probe keys,
      // while still skipping safe row-dependent probe key errors on empty builds.
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id + 1 / 0 = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id + 100::numeric(1, 0) = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id + (SELECT 1 / 0) = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id + 1 / (b.id - 1) = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id = c.id WHERE c.v = 999 AND ABS(-32768::smallint) = 0) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id = c.id WHERE c.v = 999 AND (-32768::smallint / -1::smallint) = 0) RETURNING v",
      // R85 cases: smallint overflow in hash keys, harmless probe key subexprs (initPlan, numeric(p,s),
      // length, ABS(1.0)), CASE/COALESCE/subquery constant folding on skipped empty-build probes.
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id::smallint + ABS((-32768)::smallint) = c.id::smallint WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id::smallint + ((-32768)::smallint / (-1)::smallint) = c.id::smallint WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON 1 / (b.id - (SELECT 1)) = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON 1 / (b.id - 1::numeric(2, 0)) = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON 1 / (b.id - length('a')) = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON 1 / (b.id - ABS(1.0)) = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON CASE WHEN b.id = 2 THEN 1 / 0 ELSE b.id END = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id + CASE WHEN FALSE THEN 1 / 0 ELSE 0 END = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON COALESCE(b.id, 1 / 0) = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id + (SELECT 1 / 0 FROM t WHERE FALSE) = c.id WHERE c.v = 999) RETURNING v",
      // R86 cases: partial constant folding (COALESCE/CASE/AND), nested initPlan keyLookup sizing,
      // and >1 MiB pure-constant probe keys without scratch fallback.
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id + 1 / COALESCE(0, (SELECT 1)) = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id + 1 / COALESCE(0, b.id) = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id + 1 / CASE WHEN TRUE THEN 0 ELSE b.id END = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON CASE WHEN b.id = 2 THEN 1 WHEN TRUE THEN 2 ELSE 1 / 0 END = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON CASE WHEN b.id = 2 AND FALSE THEN 1 / 0 ELSE b.id END = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.id FROM t b WHERE b.id = (SELECT 1)) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON 1 / (b.id - length(repeat('x', 1048577)) + 1048576) = c.id WHERE c.v = 999) RETURNING v",
      // R87 cases: >32 MiB pure-constant probe keys must not fall back to scanning the probe.
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON 1 / (b.id - length(repeat('x', 33554433)) + 33554432) = c.id WHERE c.v = 999) RETURNING v",
      // R88 cases: nested keyLookup and generate_series inside skipped empty-build probe keys.
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id + (SELECT 1 FROM t WHERE id = (SELECT 1 / 0)) = c.id WHERE c.v = 999) RETURNING v",
      "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id + (SELECT 1 FROM generate_series(1, 1 / 0)) = c.id WHERE c.v = 999) RETURNING v",
      // R89 case: join residual constant error on skipped empty-build hash join.
      "SELECT COUNT(*) AS c FROM t b JOIN t c ON b.id = c.id AND b.id + c.id = 1 / 0 WHERE c.v = 999",
      // R90 cases: preserve name resolution, type checking, and literal parsing after FALSE in
      // decorrelated subqueries.
      "UPDATE t a SET v = (SELECT b.v FROM t b WHERE b.id = a.id AND FALSE AND b.nope = 1) RETURNING v",
      "UPDATE t a SET v = (SELECT b.v FROM t b WHERE b.id = a.id AND FALSE AND b.v = TRUE) RETURNING v",
      "UPDATE t a SET v = (SELECT b.v FROM t b WHERE b.id = a.id AND FALSE AND b.v = 'oops') RETURNING v",
      // R91 cases: foldable FALSE predicates in decorrelated subqueries and runtime errors in
      // empty CROSS JOIN probes.
      "UPDATE t a SET v = (SELECT b.v FROM t b WHERE b.id = a.id AND 1 = 2 AND b.v = 1 / 0) RETURNING v",
      "UPDATE t a SET v = (SELECT b.v FROM t b WHERE b.id = a.id AND NOT TRUE AND b.v = 1 / 0) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v = (SELECT id FROM t) AND c.v = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE 1 / (b.id - 1) = 1 AND c.v = 999) WHERE id = 1 RETURNING v",
      // R92 cases: indexed point-lookup build side skips non-unique-key CROSS JOIN probes.
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v = (SELECT id FROM t) AND c.id = 999) WHERE id = 1 RETURNING v",
      // R93 cases: multi-key IN lookup and multi-conjunct scan do not suppress runtime errors.
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE 1 / (b.id - 1) = 1 AND c.id IN (998, 999)) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v = 10 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t c CROSS JOIN t b WHERE b.v = 10 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      // R94 cases: range predicates do not count as selective equalities against single-key lookup.
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      // R95 cases: PG selfuncs.h range-pair / BETWEEN / IN(k) selectivity vs single-key lookup.
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v < 20 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t c CROSS JOIN t b WHERE b.v > 0 AND b.v < 20 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v BETWEEN 0 AND 20 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v IN (10, 11) AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      // R96 cases: redundant same-direction bounds, NOT IN, IS NOT NULL, and negated ranges.
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v > 1 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v < 20 AND b.v < 30 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v NOT IN (3, 4) AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v IS NOT NULL AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND NOT (b.v < 1) AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND NOT (b.v >= 20) AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE (b.v > 0 OR b.v < 0) AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND (CASE WHEN b.v > 0 THEN TRUE ELSE FALSE END) AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      // R97 cases: PG additive IN selectivity (26 vs 27 elems), PG like_selectivity (%33),
      // and RangeQuery pseudoconstant/cast separation.
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27) AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26) AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v::text NOT LIKE '%33' AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v > b.id + 1 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v::bigint > 1 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v::bigint > 0 AND b.v::bigint > 1 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      // R98 cases: IN NULL skipping, multiplicative large NOT IN (200 elems), general expr
      // RangeQuery grouping (abs/add/implicit int4->int8), and case-invariant ILIKE prefix.
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,NULL) AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      `UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v NOT IN (${Array.from({ length: 199 }, (_, i) => i + 11).join(",")}) AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v`,
      `UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v NOT IN (${Array.from({ length: 200 }, (_, i) => i + 11).join(",")}) AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v`,
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE abs(b.v) > 0 AND abs(b.v) > 1 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v + 1 > 0 AND b.v + 1 > 1 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v > 1::bigint AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v > 1.5 AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v::text ILIKE '1%' AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v::text ILIKE 'a%' AND 1 / (b.id - 1) = 1 AND c.id = 999) WHERE id = 1 RETURNING v",
      // R99/R100 cases: decimal literal keys, distinct LIKE ESCAPE keys, and equivalent folded LIKE/ILIKE ESCAPE keys.
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v + 1.1 > 0 AND b.v + 2.2 < 20 AND 1 / (b.id - 1) IN (1, 2) AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE (b.v::text LIKE '1!%' ESCAPE '!') >= FALSE AND (b.v::text LIKE '1!%' ESCAPE '#') <= TRUE AND 1 / (b.id - 1) IN (1, 2) AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE (b.v::text LIKE '1%' ESCAPE '!') >= FALSE AND (b.v::text LIKE '1%' ESCAPE '#') <= TRUE AND 1 / (b.id - 1) IN (1, 2) AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE (b.v::text ILIKE '1%' ESCAPE '!') >= FALSE AND (b.v::text ILIKE '1%' ESCAPE '#') <= TRUE AND 1 / (b.id - 1) IN (1, 2) AND c.id = 999) WHERE id = 1 RETURNING v",
      // R101 cases: preserve leading U+FEFF BOM in LIKE/ILIKE keys and fold trailing custom escapes to '\\'.
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE (b.v::text LIKE '\uFEFF1%') >= FALSE AND (b.v::text LIKE '1%') <= TRUE AND 1 / (b.id - 1) IN (1, 2) AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE (b.v::text LIKE '9!' ESCAPE '!') >= FALSE AND (b.v::text LIKE '9#' ESCAPE '#') <= TRUE AND 1 / (b.id - 1) IN (1, 2) AND c.id = 999) WHERE id = 1 RETURNING v",
      // R102 cases: PostgreSQL order_qual_clauses evaluates cheaper LIKE/ILIKE before 1/(b.id-1)=1.
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE 1 / (b.id - 1) = 1 AND b.v::text LIKE '\uFEFF%' AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE 1 / (b.id - 1) = 1 AND b.v::text ILIKE '\uFEFF%' AND c.id = 999) WHERE id = 1 RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE 1 / (b.id - 1) = 1 AND b.v::text LIKE 'a%' AND c.id = 999) WHERE id = 1 RETURNING v",
      // R103/R104 cases: break equal-cost ties strictly by original written order (direct & derived).
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE 1 / (id - 1) = 1 AND (id = 2) = (v = 10)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 2) = (v = 10) AND 1 / (id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE 1 / (id - 1) = 1 AND (id = 2) = (v = 10)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE (id = 2) = (v = 10) AND 1 / (id - 1) = 1) RETURNING v",
      // R105/R106 cases: PG boolean simplification (OR FALSE/NULL, = TRUE/FALSE, <> FALSE/TRUE,
      // IS TRUE vs IS NOT DISTINCT FROM, De Morgan) before eval-cost & EC tiebreak (direct & derived).
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE 1 / (id - 1) = 1 AND (id + id + 1 = 0 OR FALSE)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id + id + 1 = 0 OR FALSE) AND 1 / (id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE 1 / (id - 1) = 1 AND (id + id + 1 = 0 OR FALSE)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE (id + id + 1 = 0 OR FALSE) AND 1 / (id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE 1 / (id - 1) = 1 AND (v = 11 OR id = 2) = TRUE) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (v = 11 OR id = 2) = TRUE AND 1 / (id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE 1 / (id - 1) = 1 AND (v = 11 OR id = 2) = TRUE) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE (v = 11 OR id = 2) = TRUE AND 1 / (id - 1) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE 1 / (id - 1) = 1 AND (v = 11 OR id = 2) = (1 = 1)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE 1 / (id - 1) = 1 AND (id + id + 1 = 3 OR v = 10) = FALSE) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE 1 / (id - 1) = 1 AND (id + id + 1 = 0) IS TRUE) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE 1 / (id - 1) = 1 AND (id + id + 1 = 0) IS NOT DISTINCT FROM TRUE) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE 1 / (id - 1) = 1 AND NOT (v = 10 AND NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE 1 / (id - 1) = 1 AND NOT (id + id + 1 = 0 OR NULL)) RETURNING v",
      // R106/R107 cases: constant-boolean equality/inequality expansion (`= (1 = 1)`, `= (1 = 2)`)
      // must split inner AND / De Morgan OR before eval-cost ordering (direct & derived).
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE v + v + v + v = 0 AND (1 / (id - 1) = 1 AND id = 2) = (1 = 1)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE v + v + v + v = 0 AND (1 / (id - 1) = 1 AND id = 2) = (1 = 1)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE v + v + v + v = 0 AND (1 / (id - 1) <> 1 OR id <> 2) = (1 = 2)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE v + v + v + v = 0 AND (1 / (id - 1) <> 1 OR id <> 2) = (1 = 2)) RETURNING v",
      // R107/R108/R109 cases: never drop untyped/mismatched constant boolean comparisons (`42883`)
      // or non-boolean NOT operands (`42804`), keep valid constant-bool expansions (`1 + 1 = 2`,
      // `TRUE::boolean`, `1::bigint = 1`), and normalize LIKE ESCAPE per PG `like_escape()`.
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = (NULL::integer IS DISTINCT FROM FALSE)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = (NULL::date::boolean IS DISTINCT FROM FALSE)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = (TRUE OR 1)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = (FALSE AND (NULL::integer = FALSE))) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = (CASE WHEN TRUE THEN TRUE WHEN 1 THEN FALSE END)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = (NULL::bigint::boolean IS DISTINCT FROM FALSE)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = (COALESCE(NULL, NULL) IS DISTINCT FROM FALSE)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE ((NOT id) = FALSE) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (NOT NOT id) = 1) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE ((NOT 'true') = FALSE) = 't') RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (NOT NOT 'true') = 't') RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (1 / (id - 1) = 1 AND id = 2) = (1 + 1 = 2)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE (1 / (id - 1) = 1 AND id = 2) = (1 + 1 = 2)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (1 / (id - 1) = 1 AND id = 2) = TRUE::boolean) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (1 / (id - 1) = 1 AND id = 2) = (1::bigint = 1)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (1 / (id - 1) = 1 AND id = 2) = (1::numeric(1,0) = 1)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = (10::numeric(1,0) = 10)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = (1e-16384 IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = (1e-16384 IS DISTINCT FROM NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = ((1e-16384 = NULL) IS NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = (1e131072 IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = (0e-16384 IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE v + v + v + v = 0 AND (1 / (id - 1) = 1) = (1e-3000 IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE v + v + v + v = 0 AND (1 / (id - 1) = 1) = (1e-3000 IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE v + v + v + v = 0 AND (1 / (id - 1) = 1) = (1e-16383 IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE v + v + v + v = 0 AND (1 / (id - 1) = 1) = (1e131071 IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE v + v + v + v = 0 AND (1 / (id - 1) = 1) = (0e131072 IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = ((-09223372036854775808 - 1) IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE (id = 1) = ((-09223372036854775808 - 1) IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE id = 2 AND (id = 1) = ((COALESCE(-09223372036854775808, 0) - 1) IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE id = 2 AND (id = 1) = ((COALESCE(-09223372036854775808, 0) - 1) IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE id = 2 AND (id = 1) = (((CASE WHEN TRUE THEN -09223372036854775808 ELSE 0 END) - 1) IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = ((-02147483648 - 1) IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE v + v + v + v = 0 AND (1 / (id - 1) = 1) = ((-1e-3000) IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = ((-1e-16384) IS NOT NULL)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE v + v + v + v = 0 AND (1 / (id - 1) = 1) = COALESCE(TRUE, FALSE)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE v + v + v + v = 0 AND (1 / (id - 1) = 1) = COALESCE(TRUE, FALSE)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (1 / (id - 1) = 1 AND id = 2) = COALESCE(TRUE, FALSE)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE (1 / (id - 1) = 1 AND id = 2) = COALESCE(TRUE, FALSE)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (1 / (id - 1) = 1 AND id = 2) = (CASE WHEN TRUE THEN TRUE ELSE FALSE END)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (1 / (id - 1) = 1 AND id = 2) = (TRUE IS TRUE)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE (id = 1) = (CASE WHEN TRUE THEN NULL ELSE NULL END IS DISTINCT FROM FALSE)) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE 1 / (id - 1) = 1 AND ((v::text LIKE '9%' ESCAPE '!' AND id > 0) OR (v::text LIKE '9%' ESCAPE '#' AND id > 0))) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT * FROM t) d WHERE 1 / (id - 1) = 1 AND ((v::text LIKE '9%' ESCAPE '!' AND id > 0) OR (v::text LIKE '9%' ESCAPE '#' AND id > 0))) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE 1 / (id - 1) = 1 AND ((v::text LIKE '1!%' ESCAPE '!' AND id > 0) OR (v::text LIKE '1!%' ESCAPE '#' AND id > 0))) RETURNING v",
      "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE 1 / (id - 1) = 1 AND ((v::text LIKE '1\\\\%' AND id > 0) OR (v::text LIKE '1\\\\%' ESCAPE '!' AND id > 0))) RETURNING v",
    ];
    for (const sql of cases) {
      await pg.exec(
        "DROP SCHEMA public CASCADE; CREATE SCHEMA public; CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER); INSERT INTO t VALUES (1, 10);",
      );
      let pgErr: { code?: string } | undefined;
      let pgRows: Array<Record<string, unknown>> | undefined;
      try {
        pgRows = (await pg.query(sql)).rows as Array<Record<string, unknown>>;
      } catch (error) {
        pgErr = error as { code?: string };
      }
      const pgAfter = (await pg.query("SELECT id, v FROM t ORDER BY id")).rows as Array<
        Record<string, unknown>
      >;

      const backend = new MemoryBackend();
      let db = await MinnowDatabase.open({ backend });
      try {
        await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
        await db.execute("INSERT INTO t VALUES (1, 10)");
        let minnowErr: { sqlState?: string } | undefined;
        let minnowRows: Array<Record<string, unknown>> | undefined;
        try {
          minnowRows = await executeObjects(db, sql);
        } catch (error) {
          minnowErr = error as { sqlState?: string };
        }
        await db.close();
        db = await MinnowDatabase.open({ backend });
        const minnowAfter = await executeObjects(db, "SELECT id, v FROM t ORDER BY id");
        if (pgErr !== undefined) {
          expect(minnowErr?.sqlState, sql).toBe(pgErr.code);
        } else {
          expect(minnowErr, sql).toBeUndefined();
          expect(minnowRows, sql).toEqual(pgRows);
        }
        expect(minnowAfter, `${sql} (persisted)`).toEqual(pgAfter);
      } finally {
        await db.close();
      }
    }

    // Volatile zero-source predicate must not attach to one side of a CROSS JOIN (R83 Case 3),
    // must not duplicate sequence calls on 3-table initPlan joins (R85 Finding 2), and must still
    // allow safe single-source predicates like c.id = 1 / c.id = 999 to push down (R85 Finding 3).
    for (const [twoRows, volatileSql] of [
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE (SELECT TRUE) AND nextval('s') = 1) RETURNING v",
      ],
      [
        false,
        "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id JOIN t d ON c.id = d.id WHERE b.id = nextval('s') AND (SELECT TRUE) AND b.id + 0 = 1) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE nextval('s') <= 2 AND c.id = 1) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE nextval('s') <= 2 AND c.id = 999) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE nextval('s') = 1 / 0 AND c.id = 999) RETURNING v",
      ],
      [
        false,
        "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id JOIN t d ON c.id = d.id WHERE b.id = nextval('s') AND b.id + 0 = (SELECT 1)) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE (nextval('s') <= 2 OR FALSE) AND c.id = 1) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE COALESCE(nextval('s'), 0) <= 2 AND c.id = 1) RETURNING v",
      ],
      [
        false,
        "UPDATE t SET v = (SELECT b.id FROM t b JOIN t c ON b.id = c.id WHERE b.id <> nextval('s') AND b.id = (SELECT 1)) RETURNING v",
      ],
      [
        false,
        "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id + length(repeat('x', 1048577)) + nextval('s') = c.id WHERE c.v = 999) RETURNING v",
      ],
      // R87 cases: preserve left-to-right volatile operand order, selective initPlan pushdown
      // before/beside volatile predicates, and >32 MiB constant probe key without sequence advance.
      [false, "SELECT nextval('s') = currval('s') AS eq"],
      [false, "SELECT nextval('s') < (SELECT nextval('s')) AS lt"],
      [false, "SELECT nextval('s') = 1 / (id - 1) AS eq FROM t"],
      [false, "SELECT nextval('s') IS DISTINCT FROM 1 / (id - 1) AS neq FROM t"],
      [true, "SELECT COUNT(*) AS c FROM t WHERE id = (SELECT 2) AND id = nextval('s')"],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b WHERE b.id = (SELECT 2) AND b.id = nextval('s')) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE nextval('s') <= 2 AND c.id = (SELECT 1)) RETURNING v",
      ],
      [
        false,
        "UPDATE t SET v = (SELECT b.v FROM t b JOIN t c ON b.id + length(repeat('x', 33554433)) + nextval('s') = c.id WHERE c.v = 999) RETURNING v",
      ],
      // R88 cases: TableScan DeferredInitPlanError sequenceAttempt preservation, volatile constant
      // validation on values/project/scan, and selective initPlan lookup after volatile predicate.
      [
        false,
        "UPDATE t SET v = (SELECT id FROM t WHERE id + nextval('s') = (SELECT 2)) RETURNING v",
      ],
      [false, "SELECT nextval('s') = 1 / 0 AS eq"],
      [false, "SELECT id FROM t WHERE nextval('s') = id + 1 / 0"],
      [true, "SELECT COUNT(*) AS c FROM t WHERE id = nextval('s') AND id = (SELECT 2)"],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t WHERE id = nextval('s') AND id = (SELECT 2)) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b JOIN t c ON b.id = c.id WHERE b.id = nextval('s') AND b.id = (SELECT 2)) RETURNING v",
      ],
      // R89 cases: single-source volatile+initPlan pushdown on CROSS JOIN, cast-wrapped indexed
      // initPlan eq, row-at-a-time nextval in TableScan (initPlan + LIMIT 1), and volatile LIMIT 0 /
      // values constant validation.
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.id + (SELECT 0) = nextval('s')) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE (SELECT TRUE) AND b.id = nextval('s')) RETURNING v",
      ],
      [
        true,
        "SELECT COUNT(*) AS c FROM t b CROSS JOIN t c WHERE b.id = nextval('s') AND b.id = (SELECT 2::smallint)",
      ],
      [true, "SELECT id FROM t WHERE id + nextval('s') = (SELECT nextval('s'))"],
      [true, "SELECT id FROM t WHERE id + nextval('s') = (SELECT 2) LIMIT 1"],
      [false, "SELECT (SELECT nextval('s')) AS n, 1 / 0 AS x"],
      [false, "SELECT nextval('s') = 1 / 0 AS x FROM t LIMIT 0"],
      // R90 cases: non-volatile empty build side skips probing volatile side (CROSS & INNER JOIN),
      // whole-plan pure-constant validation precedes volatile scans/setOps/keyLookup LIMIT 0.
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.id + (SELECT 0) = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b JOIN t c ON b.id = c.id WHERE b.id + (SELECT 0) = nextval('s') AND c.v = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "SELECT COUNT(*) AS c FROM t b CROSS JOIN t c WHERE b.id + (SELECT 0) = nextval('s') AND c.id + b.id = 1 / 0",
      ],
      [true, "SELECT 1 / 0 AS x FROM t WHERE id = (SELECT nextval('s')::int) LIMIT 0"],
      [false, "VALUES ((SELECT nextval('s'))), (1 / 0)"],
      // R91 cases: empty CROSS JOIN without initPlan preserves sequence calls, unused EXISTS
      // projection is not folded, and variable text casts work during volatile constant check.
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.id = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE EXISTS (SELECT 1 / 0 FROM t t2 WHERE FALSE) RETURNING v",
      ],
      [true, "SELECT nextval('s') AS n FROM t WHERE id::text = (SELECT 2::text)"],
      // R92 cases: UNION distinct validates all arms, EXISTS DISTINCT/ORDER BY skips unused
      // projections, and indexed c.id=999 vs non-unique b.v=nextval vs separate initPlan+PK eq.
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT 1 / 0 AS x FROM t WHERE FALSE UNION SELECT 1 FROM t) u) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v = (SELECT 10) AND b.id = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE EXISTS (SELECT DISTINCT 1 / 0 FROM t t2 WHERE FALSE) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE EXISTS (SELECT 1 / 0 FROM t t2 WHERE FALSE ORDER BY 1) RETURNING v",
      ],
      // R93 cases: COUNT(*) over DISTINCT/ORDER BY/GROUP BY/OFFSET, EXISTS with OFFSET/GROUP BY,
      // and reversed FROM order with point lookup.
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT DISTINCT 1 / 0 AS x FROM t WHERE FALSE) u) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT 1 / 0 AS x FROM t WHERE FALSE ORDER BY 1) u) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT 1 / 0 AS x FROM t WHERE FALSE GROUP BY 1) u) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM (SELECT 1 / 0 AS x FROM t WHERE FALSE OFFSET 1) u) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE EXISTS (SELECT 1 / 0 FROM t t2 WHERE FALSE GROUP BY 1) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE EXISTS (SELECT 1 / 0 FROM t t2 WHERE FALSE OFFSET 1) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t c CROSS JOIN t b WHERE b.v = (SELECT 10) AND b.id = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      // R94 cases: range predicate + volatile/scalar subquery vs c.id=999, two-row 21000 vs
      // c.id IN (998,999), and NOT EXISTS over derived table with OFFSET/DISTINCT/ORDER BY.
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v = (SELECT id FROM t) AND c.id = 999) WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v = (SELECT id FROM t) AND c.id IN (998, 999)) WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE NOT EXISTS (SELECT 1 FROM (SELECT 1 / 0 AS x FROM t WHERE FALSE OFFSET 1) u) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE NOT EXISTS (SELECT 1 FROM (SELECT DISTINCT 1 / 0 AS x FROM t WHERE FALSE) u) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE NOT EXISTS (SELECT 1 FROM (SELECT 1 / 0 AS x FROM t WHERE FALSE ORDER BY 1) u) RETURNING v",
      ],
      // R95 cases: bounded range / BETWEEN / IN(k) selectivity and passthrough derived-table ORDER BY in EXISTS.
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v < 20 AND b.v = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t c CROSS JOIN t b WHERE b.v > 0 AND b.v < 20 AND b.v = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v < 20 AND b.v = (SELECT id FROM t) AND c.id = 999) WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v BETWEEN 0 AND 20 AND b.v = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v IN (10, 11) AND b.v = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE NOT EXISTS (SELECT x FROM (SELECT 1 / 0 AS x FROM t WHERE FALSE ORDER BY 1) u) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE NOT EXISTS (SELECT * FROM (SELECT 1 / 0 AS x FROM t WHERE FALSE ORDER BY 1) u) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE EXISTS (SELECT 1 / 0 FROM t WHERE FALSE ORDER BY 1) RETURNING v",
      ],
      // R96 cases: direct EXISTS hidden ORDER BY expression, derived hidden ORDER BY, and LIMIT 0.
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE NOT EXISTS (SELECT 1 FROM t WHERE FALSE ORDER BY 1 / 0) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE NOT EXISTS (SELECT 1 FROM t WHERE FALSE ORDER BY 1 / 0 LIMIT 1) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE NOT EXISTS (SELECT x FROM (SELECT 1 AS x FROM t WHERE FALSE ORDER BY 1 / 0) u) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE EXISTS (SELECT 1 / 0 FROM t WHERE FALSE LIMIT 0) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v > 1 AND b.v = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v NOT IN (3, 4) AND b.v = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v IS NOT NULL AND b.v = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      // R97 cases: HAVING prevents EXISTS simplification over hidden ORDER BY, volatile non-constant range bound, and 27-element IN.
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE NOT EXISTS (SELECT 1 FROM t GROUP BY id HAVING FALSE ORDER BY 1 / 0) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v > 0 AND b.v > nextval('s') AND 1 / (b.id - 1) = 1 AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = (SELECT COUNT(*) FROM t b CROSS JOIN t c WHERE b.v IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27) AND b.v = nextval('s') AND c.id = 999) + nextval('s') WHERE id = 1 RETURNING v",
      ],
      // R98 cases: nested derived-table LIMIT 0 / OFFSET 0 / OFFSET 1 inside NOT EXISTS.
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE NOT EXISTS (SELECT * FROM (SELECT 1 / 0 AS x FROM t WHERE FALSE LIMIT 0) u) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE NOT EXISTS (SELECT * FROM (SELECT 1 / 0 AS x FROM t WHERE FALSE OFFSET 0) u) RETURNING v",
      ],
      [
        true,
        "UPDATE t SET v = nextval('s') WHERE NOT EXISTS (SELECT * FROM (SELECT 1 / 0 AS x FROM t WHERE FALSE OFFSET 1) u) RETURNING v",
      ],
    ] as const) {
      await pg.exec(
        `DROP SCHEMA public CASCADE; CREATE SCHEMA public; CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER); CREATE SEQUENCE s; INSERT INTO t VALUES (1, 10)${twoRows ? ", (2, 1)" : ""};`,
      );
      let pgErr: { code?: string } | undefined;
      let pgRows: Array<Record<string, unknown>> | undefined;
      try {
        pgRows = (await pg.query(volatileSql)).rows as Array<Record<string, unknown>>;
      } catch (error) {
        pgErr = error as { code?: string };
      }
      const pgAfter = (await pg.query("SELECT id, v FROM t ORDER BY id")).rows as Array<
        Record<string, unknown>
      >;
      const pgNext = (await pg.query("SELECT nextval('s') AS n")).rows as Array<
        Record<string, unknown>
      >;
      const backend = new MemoryBackend();
      let db = await MinnowDatabase.open({ backend });
      try {
        await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
        await db.execute("CREATE SEQUENCE s");
        await db.execute(`INSERT INTO t VALUES (1, 10)${twoRows ? ", (2, 1)" : ""}`);
        let minnowErr: { sqlState?: string } | undefined;
        let minnowRows: Array<Record<string, unknown>> | undefined;
        try {
          minnowRows = await executeObjects(db, volatileSql);
        } catch (error) {
          minnowErr = error as { sqlState?: string };
        }
        const minnowNext = await executeObjects(db, "SELECT nextval('s') AS n");
        await db.close();
        db = await MinnowDatabase.open({ backend });
        const minnowAfter = await executeObjects(db, "SELECT id, v FROM t ORDER BY id");
        if (pgErr !== undefined) {
          expect(minnowErr?.sqlState, volatileSql).toBe(pgErr.code);
        } else {
          expect(minnowErr, volatileSql).toBeUndefined();
          const norm = (rows: ReadonlyArray<Record<string, unknown>> | undefined) =>
            rows?.map((r) =>
              Object.fromEntries(
                Object.entries(r).map(([k, v]) => [k, typeof v === "bigint" ? Number(v) : v]),
              ),
            );
          expect(norm(minnowRows), volatileSql).toEqual(norm(pgRows));
        }
        expect(Number(minnowNext[0]?.n), `${volatileSql} (nextval)`).toBe(Number(pgNext[0]?.n));
        expect(minnowAfter, `${volatileSql} (persisted)`).toEqual(pgAfter);
      } finally {
        await db.close();
      }
    }
    // R92 parameterized sort LIMIT/OFFSET initPlan remapping cases.
    for (const [paramSql, params] of [
      [
        "UPDATE t SET v = (SELECT id FROM t WHERE id > $2 ORDER BY v LIMIT 1 OFFSET $1) WHERE id = 1 RETURNING v",
        [1, 0],
      ],
      ["SELECT (SELECT id FROM t ORDER BY v LIMIT $1) AS x", [1]],
      ["SELECT (SELECT id FROM t WHERE id > $1 ORDER BY v LIMIT $2 OFFSET $3) AS x", [0, 1, 1]],
    ] as const) {
      await pg.exec(
        "DROP SCHEMA public CASCADE; CREATE SCHEMA public; CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER); INSERT INTO t VALUES (1, 10), (2, 1);",
      );
      const pgRows = (await pg.query(paramSql, [...params])).rows as Array<Record<string, unknown>>;
      const pgAfter = (await pg.query("SELECT id, v FROM t ORDER BY id")).rows as Array<
        Record<string, unknown>
      >;
      const backend = new MemoryBackend();
      let db = await MinnowDatabase.open({ backend });
      try {
        await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
        await db.execute("INSERT INTO t VALUES (1, 10), (2, 1)");
        const res = await db.execute(paramSql, [...params]);
        const minnowRows: Array<Record<string, unknown>> = [];
        for (let r = 0; r < res.rowCount; r++) {
          const obj: Record<string, unknown> = {};
          for (let c = 0; c < res.columns.length; c++) {
            const col = res.columns[c];
            if (col !== undefined) obj[col.name] = resultCell(res, r, c);
          }
          minnowRows.push(obj);
        }
        await db.close();
        db = await MinnowDatabase.open({ backend });
        const minnowAfter = await executeObjects(db, "SELECT id, v FROM t ORDER BY id");
        expect(minnowRows, paramSql).toEqual(pgRows);
        expect(minnowAfter, `${paramSql} (persisted)`).toEqual(pgAfter);
      } finally {
        await db.close();
      }
    }
    // R93: parameterized FTS initPlan preserves remapped ftsParameters.
    {
      const ftsDb = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        await ftsDb.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, a TEXT)");
        await ftsDb.execute("INSERT INTO docs VALUES (1, 'alpha'), (2, 'beta')");
        const res = await ftsDb.execute(
          "SELECT (SELECT id FROM docs ORDER BY BM25(a) AGAINST $1 DESC LIMIT 1) AS id",
          ["beta"],
        );
        expect(resultCell(res, 0, 0)).toBe(2);
      } finally {
        await ftsDb.close();
      }
    }
  }, 60_000);

  it("refuses WITH TIES + OFFSET and nested correlated aggregate derived tables (0A000)", async () => {
    const schema = [
      "CREATE SEQUENCE seq",
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 100), (2, 1, 100), (3, 1, 300), (4, 2, 400)",
    ];
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      for (const stmt of schema) await db.execute(stmt);
      for (const [sql, params] of [
        [
          "DELETE FROM t WHERE (SELECT x FROM u WHERE u.k = t.id ORDER BY x OFFSET $1 ROWS FETCH FIRST $2 ROWS WITH TIES) IS NULL RETURNING id",
          [1, 2],
        ],
        [
          "DELETE FROM t WHERE (SELECT x FROM u WHERE u.k = t.id ORDER BY x OFFSET 1 ROWS FETCH FIRST 2 ROWS WITH TIES) IS NULL RETURNING id",
          [],
        ],
        [
          "SELECT t.id, (SELECT COUNT(*) FROM (SELECT MAX(x) AS y FROM u WHERE u.k = t.id LIMIT $1) s) FROM t ORDER BY t.id",
          [2],
        ],
        [
          "DELETE FROM t WHERE (SELECT 42 FROM (SELECT MAX(x) FROM u WHERE u.k = t.id LIMIT $1) s) IS NULL RETURNING id",
          [1],
        ],
        [
          "UPDATE t SET v = (SELECT 1 / (s.y - 300) FROM (SELECT MAX(x) AS y FROM u WHERE u.k = t.id OFFSET $1) s) RETURNING id, v",
          [1],
        ],
        [
          "DELETE FROM t WHERE id = 1 AND (SELECT nextval('seq')::int FROM u WHERE u.k = t.id ORDER BY x DESC LIMIT $1) = 3 RETURNING id",
          [1],
        ],
        [
          "DELETE FROM t WHERE id = 1 AND (SELECT nextval('seq')::int FROM (SELECT x FROM u WHERE u.k = t.id ORDER BY x DESC LIMIT $1) s) = 3 RETURNING id",
          [1],
        ],
        [
          "DELETE FROM t USING (SELECT nextval('seq')::int AS other) j WHERE t.id = j.other AND (SELECT x FROM u WHERE u.k = j.other ORDER BY x LIMIT $1) IS NULL RETURNING t.id",
          [1],
        ],
        [
          "DELETE FROM t USING (SELECT nextval('seq')::int AS other) j WHERE t.id = j.other AND (SELECT x FROM u WHERE u.k = j.other ORDER BY x LIMIT 1) IS NULL RETURNING t.id",
          [],
        ],
        [
          "UPDATE t SET v = (SELECT x FROM u WHERE u.k = j.other ORDER BY x LIMIT $1) FROM (SELECT nextval('seq')::int AS other) j WHERE t.id = j.other RETURNING t.id, t.v",
          [1],
        ],
        [
          "SELECT (SELECT x FROM u WHERE u.k = b.other ORDER BY x LIMIT $1) FROM (SELECT nextval('seq')::int AS other) b",
          [1],
        ],
        [
          "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM (SELECT k, x FROM u LIMIT $3) b LIMIT $2) a WHERE a.k = t.id ORDER BY a.x LIMIT $1) RETURNING id, v",
          [1, 0, -1],
        ],
        [
          "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM (SELECT k, x FROM u OFFSET $3) b LIMIT $2) a WHERE a.k = t.id ORDER BY a.x LIMIT $1) RETURNING id, v",
          [1, 0, -1],
        ],
        [
          "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM (SELECT k, x FROM u LIMIT $2) b LIMIT $1) a WHERE a.k = t.id LIMIT 1) RETURNING id, v",
          [0, -1],
        ],
        [
          "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM (SELECT k, x FROM u OFFSET $2) b LIMIT $1) a WHERE a.k = t.id LIMIT 1) RETURNING id, v",
          [0, -1],
        ],
        [
          "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM (SELECT k, x FROM u LIMIT $2) b LIMIT $1) a WHERE a.k = t.id) RETURNING id, v",
          [0, -1],
        ],
        [
          "UPDATE t SET v = (SELECT a.x FROM (SELECT k, x FROM (SELECT k, x FROM u OFFSET $2) b LIMIT $1) a WHERE a.k = t.id) RETURNING id, v",
          [0, -1],
        ],
        [
          "DELETE FROM t WHERE CASE WHEN id = 2 THEN (SELECT x FROM u WHERE k = t.id AND nextval('seq') = 1) ELSE 0 END IS NULL RETURNING id",
          [],
        ],
        [
          "DELETE FROM t WHERE CASE WHEN id = 2 THEN EXISTS (SELECT 1 FROM u WHERE k = t.id AND nextval('seq') = 1) ELSE FALSE END RETURNING id",
          [],
        ],
        [
          "UPDATE t SET v = (SELECT a.val FROM (SELECT k, nextval('seq')::int AS val FROM u) a WHERE a.k = t.id) WHERE id + 0 = 2 RETURNING id, v",
          [],
        ],
        [
          "UPDATE t SET v = (SELECT a.x FROM (SELECT k, nextval('seq')::int AS x FROM u WHERE k = 2) a WHERE a.k = t.id) RETURNING id, v",
          [],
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
      ]);
      // Sequence must remain unadvanced after refused volatile-source statements.
      expect(await executeObjects(db, "SELECT nextval('seq')::int AS n")).toEqual([{ n: 1 }]);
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

  it("rejects outer-only aggregates in EXISTS (42803) while allowing outer refs outside/mixed in inner aggregates", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (2, 2, 6)",
    ];
    // Repro B: outer column outside aggregate (`count(*) + t.id`), mixed (`count(t.id + u.x)`),
    // and FILTER with inner column (`sum(t.id) FILTER (WHERE u.x > 0)`) must all succeed like PGlite.
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT count(*) + t.id FROM u WHERE u.k = t.id) RETURNING id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT count(t.id + u.x) FROM u WHERE u.k = t.id) RETURNING id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT sum(t.id) FILTER (WHERE u.x > 0) FROM u WHERE u.k = t.id) RETURNING id",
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
      // Repro A: aggregate referencing ONLY outer columns belongs to outer query -> 42803.
      for (const sql of [
        "DELETE FROM t WHERE EXISTS (SELECT count(t.id) FROM u WHERE u.k = t.id) RETURNING id",
        "DELETE FROM t WHERE EXISTS (SELECT sum(t.v + 1) FROM u WHERE u.k = t.id) RETURNING id",
        "DELETE FROM t WHERE EXISTS (SELECT count(t.id) FROM u WHERE u.k = t.id LIMIT 0) RETURNING id",
        "DELETE FROM t WHERE EXISTS (SELECT count(*) + u.x FROM u WHERE u.k = t.id) RETURNING id",
      ]) {
        await expect(pg.query(sql), `pg should reject 42803: ${sql}`).rejects.toMatchObject({
          code: "42803",
        });
        await expect(db.execute(sql), `minnow should reject 42803: ${sql}`).rejects.toMatchObject({
          sqlState: "42803",
        });
      }
      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("propagates runtime errors in correlated aggregate EXISTS WHERE and aggregate arguments (22012)", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20)",
      "INSERT INTO u VALUES (1, 1, 5)",
    ];
    // LIMIT 0 still short-circuits cleanly without evaluating 10/(x-x), matching PGlite.
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.id AND 10 / (u.x - u.x) > 0 LIMIT 0) RETURNING id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT sum(10 / (u.x - u.x)) FROM u WHERE u.k = t.id LIMIT 0) RETURNING id",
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
      for (const sql of [
        "DELETE FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.id AND 10 / (u.x - u.x) > 0) RETURNING id",
        "DELETE FROM t WHERE EXISTS (SELECT sum(10 / (u.x - u.x)) FROM u WHERE u.k = t.id) RETURNING id",
        "DELETE FROM t WHERE EXISTS (SELECT count(*) + 1 / 0 FROM u WHERE u.k = t.id) RETURNING id",
      ]) {
        await expect(pg.query(sql), `pg should throw 22012: ${sql}`).rejects.toMatchObject({
          code: "22012",
        });
        await expect(db.execute(sql), `minnow should throw 22012: ${sql}`).rejects.toMatchObject({
          sqlState: "22012",
        });
      }
      // Verify no rows were deleted after the division-by-zero errors.
      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("rejects unqualified forward refs and mutation-target refs in JOIN ON subqueries", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (2, 2, 6), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];
    // Legal unqualified reference to `b.v` inside USING JOIN ON (where `t` is excluded from scope)
    // must remain unambiguous and match PGlite after hoisting.
    await runDiff(
      schema,
      "DELETE FROM t USING u JOIN t b ON u.k = b.id AND v = 10 AND EXISTS (SELECT 1 FROM t a WHERE a.id = b.id) WHERE t.id = u.k RETURNING t.id",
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
      // Repro A: unqualified forward ref to `key2` (only on later join `u2 c`) -> 42703.
      const unqualFwd =
        "DELETE FROM t USING u JOIN t b ON u.k = b.id AND key2 = b.id AND EXISTS (SELECT 1 FROM t a WHERE a.id = b.id) JOIN u2 c ON c.key2 = b.id WHERE t.id = u.k RETURNING t.id";
      await expect(pg.query(unqualFwd)).rejects.toMatchObject({ code: "42703" });
      await expect(db.execute(unqualFwd)).rejects.toMatchObject({ sqlState: "42703" });

      // Unqualified forward ref inside subquery in JOIN ON -> 42703.
      const subUnqualFwd =
        "SELECT u.id FROM u JOIN t b ON u.k = b.id AND EXISTS (SELECT 1 FROM t a WHERE a.id = key2) JOIN u2 c ON c.key2 = b.id";
      await expect(pg.query(subUnqualFwd)).rejects.toMatchObject({ code: "42703" });
      await expect(db.execute(subUnqualFwd)).rejects.toMatchObject({ sqlState: "42703" });

      // Repro B: illegal reference to mutation target `t` inside USING JOIN ON subquery -> 42P01.
      const targetRef =
        "DELETE FROM t USING u JOIN t b ON u.k = b.id AND EXISTS (SELECT 1 FROM t a WHERE a.id = t.id AND a.id = b.id) WHERE t.id = u.k RETURNING t.id";
      await expect(pg.query(targetRef)).rejects.toMatchObject({ code: "42P01" });
      await expect(db.execute(targetRef)).rejects.toMatchObject({ sqlState: "42P01" });

      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("handles correlated EXISTS with ORDER BY and literal LIMIT >= 1 while validating ORDER BY columns", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
      "INSERT INTO u VALUES (1, 1, 50), (2, 2, 20), (3, 3, 10), (4, 3, 99)",
    ];
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = t.id ORDER BY x LIMIT 1) RETURNING id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE k = t.id ORDER BY x DESC LIMIT 1) RETURNING id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE v = 40 OR EXISTS (SELECT 1 FROM u WHERE k = t.id ORDER BY x LIMIT 1) RETURNING id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = t.id ORDER BY x LIMIT 0) RETURNING id",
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
      const badOrder =
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = t.id ORDER BY missing LIMIT 1) RETURNING id";
      await expect(pg.query(badOrder)).rejects.toMatchObject({ code: "42703" });
      await expect(db.execute(badOrder)).rejects.toMatchObject({ sqlState: "42703" });

      const badOrderType =
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = t.id ORDER BY x + true LIMIT 1) RETURNING id";
      await expect(pg.query(badOrderType)).rejects.toMatchObject({ code: "42883" });
      await expect(db.execute(badOrderType)).rejects.toMatchObject({ sqlState: "42883" });

      const ungroupedOrder =
        "DELETE FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE k = t.id ORDER BY x LIMIT 1) RETURNING id";
      await expect(pg.query(ungroupedOrder)).rejects.toMatchObject({ code: "42803" });
      await expect(db.execute(ungroupedOrder)).rejects.toMatchObject({ sqlState: "0A000" });

      // P0-2 (R5): aggregate EXISTS with ORDER BY refuses cleanly with 0A000 instead of
      // stripping ORDER BY and suppressing runtime errors like 22012.
      for (const sql of [
        "DELETE FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE k = t.id ORDER BY sum(10 / (x - x))) RETURNING id",
        "DELETE FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE k = t.id ORDER BY 10 / (t.id - 2) LIMIT 1) RETURNING id",
      ]) {
        await expect(pg.query(sql), `pg should throw 22012: ${sql}`).rejects.toMatchObject({
          code: "22012",
        });
        await expect(db.execute(sql), `minnow should refuse 0A000: ${sql}`).rejects.toMatchObject({
          sqlState: "0A000",
        });
      }

      const offsetOrder =
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = t.id ORDER BY x OFFSET 1) RETURNING id";
      await expect(db.execute(offsetOrder)).rejects.toMatchObject({ sqlState: "0A000" });

      const paramOrder =
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = t.id ORDER BY x LIMIT $1) RETURNING id";
      await expect(db.execute(paramOrder, [0])).rejects.toMatchObject({ sqlState: "0A000" });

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

  it("closes R4 gaps: derived sources in JOIN ON, join.left/right scope, and unsupported aggregate EXISTS forms", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (2, 2, 6), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      for (const stmt of schema) {
        await db.execute(stmt);
        await pg.exec(stmt);
      }

      // P0-1: hidden ORDER BY derived wrapper inside JOIN ON EXISTS referencing mutation target `t` -> 42P01.
      const derivedTargetRef =
        "DELETE FROM t USING u JOIN t b ON u.k = b.id AND EXISTS (SELECT 1 FROM t a WHERE a.id = t.id AND a.id = b.id ORDER BY a.v LIMIT 1) WHERE t.id = u.k RETURNING t.id";
      await expect(pg.query(derivedTargetRef)).rejects.toMatchObject({ code: "42P01" });
      await expect(db.execute(derivedTargetRef)).rejects.toMatchObject({ sqlState: "42P01" });

      // P0-4 Repro A: equality JOIN ON (`join.left`/`join.right`) referencing mutation target `t` -> 42P01.
      const eqTargetRef =
        "DELETE FROM t USING u JOIN t b ON t.id = b.id WHERE EXISTS (SELECT 1 FROM t a WHERE a.id = b.id) RETURNING t.id";
      await expect(pg.query(eqTargetRef)).rejects.toMatchObject({ code: "42P01" });
      await expect(db.execute(eqTargetRef)).rejects.toMatchObject({ sqlState: "42P01" });

      // P0-4 Repro B: equality JOIN ON (`join.left`/`join.right`) with unqualified forward ref `key2` -> 42703.
      const eqForwardRef =
        "DELETE FROM t USING u JOIN t b ON key2 = b.id JOIN u2 c ON c.key2 = b.id WHERE EXISTS (SELECT 1 FROM t a WHERE a.id = b.id) RETURNING t.id";
      await expect(pg.query(eqForwardRef)).rejects.toMatchObject({ code: "42703" });
      await expect(db.execute(eqForwardRef)).rejects.toMatchObject({ sqlState: "42703" });

      // P0-2: multi-projection aggregate EXISTS refuses cleanly with 0A000 (never falsely 21000 or silent delete).
      for (const sql of [
        "DELETE FROM t WHERE EXISTS (SELECT count(*), 10 / (t.id - 2) FROM u WHERE k = t.id) RETURNING id",
        "DELETE FROM t WHERE EXISTS (SELECT count(*), 1 FROM u WHERE k = t.id) RETURNING id",
      ]) {
        await expect(db.execute(sql), `should refuse 0A000: ${sql}`).rejects.toMatchObject({
          sqlState: "0A000",
        });
      }

      // P0-3: aggregate EXISTS with OFFSET > 0 refuses cleanly with 0A000 instead of skipping evaluation.
      const aggOffset =
        "DELETE FROM t WHERE NOT EXISTS (SELECT sum(10 / (x - x)) FROM u WHERE k = t.id OFFSET 1) RETURNING id";
      await expect(pg.query(aggOffset)).rejects.toMatchObject({ code: "22012" });
      await expect(db.execute(aggOffset)).rejects.toMatchObject({ sqlState: "0A000" });

      // P1: conditional/expression-nested correlated aggregate EXISTS refuses cleanly with 0A000
      // instead of eagerly evaluating the ELSE branch.
      const caseAggExists =
        "DELETE FROM t WHERE CASE WHEN t.id = 1 THEN true ELSE EXISTS (SELECT sum(10 / (x - x)) FROM u WHERE k = t.id) END RETURNING id";
      await expect(db.execute(caseAggExists)).rejects.toMatchObject({ sqlState: "0A000" });

      // P0-1 (R5): wildcard `EXISTS (SELECT * ...)` and no-subquery USING joins still enforce
      // mutation-target exclusion (42P01) and forward-ref rejection (42703).
      const wildcardTargetRef =
        "DELETE FROM t USING u JOIN t b ON t.id = b.id WHERE EXISTS (SELECT * FROM t a WHERE a.id = b.id) RETURNING t.id";
      await expect(pg.query(wildcardTargetRef)).rejects.toMatchObject({ code: "42P01" });
      await expect(db.execute(wildcardTargetRef)).rejects.toMatchObject({ sqlState: "42P01" });

      const wildcardForwardRef =
        "DELETE FROM t USING u JOIN t b ON key2 = b.id JOIN u2 c ON c.key2 = b.id WHERE EXISTS (SELECT * FROM t a WHERE a.id = b.id) RETURNING t.id";
      await expect(pg.query(wildcardForwardRef)).rejects.toMatchObject({ code: "42703" });
      await expect(db.execute(wildcardForwardRef)).rejects.toMatchObject({ sqlState: "42703" });

      const plainTargetRef =
        "DELETE FROM t USING u JOIN t b ON t.id = b.id WHERE t.id = u.k RETURNING t.id";
      await expect(pg.query(plainTargetRef)).rejects.toMatchObject({ code: "42P01" });
      await expect(db.execute(plainTargetRef)).rejects.toMatchObject({ sqlState: "42P01" });

      const plainForwardRef =
        "DELETE FROM t USING u JOIN t b ON key2 = b.id JOIN u2 c ON c.key2 = b.id WHERE t.id = u.k RETURNING t.id";
      await expect(pg.query(plainForwardRef)).rejects.toMatchObject({ code: "42703" });
      await expect(db.execute(plainForwardRef)).rejects.toMatchObject({ sqlState: "42703" });

      // Verify none of the rejected statements mutated `t`.
      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
    } finally {
      await db.close();
    }

    // P1 (R5): unambiguous bare column `v = 10` (`b.v`) inside USING JOIN ON works both with
    // and without a WHERE EXISTS subquery without colliding with target `t.v` (42702).
    await runDiff(
      schema,
      "DELETE FROM t USING u JOIN t b ON v = 10 WHERE EXISTS (SELECT 1 FROM t a WHERE a.id = b.id) RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t USING u JOIN t b ON v = 10 WHERE t.id = u.k RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
  });

  it("closes R6 gaps: wildcard derived source ambiguity, parenthesized join ON target exclusion, and comma FROM boundaries", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (2, 2, 6), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];
    // Valid derived-source join with unambiguous bare `v = 10` (`b.v`), both with and without EXISTS.
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT * FROM u) s JOIN t b ON v = 10 WHERE EXISTS (SELECT 1 FROM t a WHERE a.id = b.id) RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT * FROM u) s JOIN t b ON v = 10 WHERE t.id = s.k RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    // Explicit CROSS JOIN keeps `u` in scope for subsequent `JOIN t b ON u.k = b.id`.
    await runDiff(
      schema,
      "DELETE FROM t USING u CROSS JOIN u2 c JOIN t b ON u.k = b.id WHERE t.id = u.k RETURNING t.id",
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

      // P0 #1: `(SELECT * FROM u) s JOIN t b ON id = b.id` is ambiguous (`s.id` vs `b.id`) -> 42702
      // both with `SELECT 1` and `SELECT *` in EXISTS, and without a subquery.
      for (const sql of [
        "DELETE FROM t USING (SELECT * FROM u) s JOIN t b ON id = b.id WHERE EXISTS (SELECT 1 FROM t a WHERE a.id = b.id) RETURNING t.id",
        "DELETE FROM t USING (SELECT * FROM u) s JOIN t b ON id = b.id WHERE EXISTS (SELECT * FROM t a WHERE a.id = b.id) RETURNING t.id",
        "DELETE FROM t USING (SELECT * FROM u) s JOIN t b ON id = b.id WHERE t.id = s.k RETURNING t.id",
      ]) {
        await expect(pg.query(sql), `pg should reject 42702: ${sql}`).rejects.toMatchObject({
          code: "42702",
        });
        await expect(db.execute(sql), `minnow should reject 42702: ${sql}`).rejects.toMatchObject({
          sqlState: "42702",
        });
      }

      // P0 #2: parenthesized join outer ON referencing mutation target `t` -> 42P01.
      const parenTargetRef =
        "DELETE FROM t USING u JOIN (t b JOIN u2 c ON c.key2 = b.id) ON t.id = b.id RETURNING t.id";
      await expect(pg.query(parenTargetRef)).rejects.toMatchObject({ code: "42P01" });
      await expect(db.execute(parenTargetRef)).rejects.toMatchObject({ sqlState: "42P01" });

      // P0 #3: comma-separated USING item starts a fresh lexical scope (`u` not visible in `c JOIN b ON`).
      const commaQualRef = "DELETE FROM t USING u, u2 c JOIN t b ON u.k = b.id RETURNING t.id";
      await expect(pg.query(commaQualRef)).rejects.toMatchObject({ code: "42P01" });
      await expect(db.execute(commaQualRef)).rejects.toMatchObject({ sqlState: "42P01" });

      const commaBareRef = "DELETE FROM t USING u, u2 c JOIN t b ON k = b.id RETURNING t.id";
      await expect(pg.query(commaBareRef)).rejects.toMatchObject({ code: "42703" });
      await expect(db.execute(commaBareRef)).rejects.toMatchObject({ sqlState: "42703" });

      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("closes R7 gaps: NATURAL outer ON, parse-time parenthesized/comma join scopes, USING across comma, and USING wildcard output columns", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (2, 2, 6), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];
    // P0-1: NATURAL JOIN inside parenthesized join keeps outer `ON 1 = 0` intact (deletes 0 rows).
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT u.id FROM u JOIN (t b NATURAL JOIN u2 c) ON 1 = 0) s WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    // P1 #3: `u, u2 c JOIN t b USING(id)` resolves USING against `c` (current comma window), not `u`.
    await runDiff(
      schema,
      "DELETE FROM t USING u, u2 c JOIN t b USING (id) RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    // P1 #4: `(SELECT * FROM u JOIN u2 USING(id)) s JOIN t b ON v = 10` computes exact USING output columns.
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT * FROM u JOIN u2 USING (id)) s JOIN t b ON v = 10 WHERE t.id = s.k RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM (SELECT * FROM u JOIN u2 USING (id)) s JOIN t b ON v = 10 WHERE t.id = s.k RETURNING t.id, t.v",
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
        // P0-2: parenthesized LEFT JOIN outer ON referencing mutation target `t` -> 42P01.
        [
          "DELETE FROM t USING u JOIN (t b LEFT JOIN u2 c ON c.key2 = b.id) ON t.id = b.id RETURNING t.id",
          "42P01",
        ],
        [
          "UPDATE t SET v = 99 FROM u JOIN (t b LEFT JOIN u2 c ON c.key2 = b.id) ON t.id = b.id RETURNING t.id",
          "42P01",
        ],
        // P0-3: inner parenthesized JOIN ON referencing outer `u` / bare `k` -> 42P01 / 42703.
        [
          "DELETE FROM t USING u JOIN (t b JOIN u2 c ON u.k = b.id) ON u.id = b.id RETURNING t.id",
          "42P01",
        ],
        [
          "DELETE FROM t USING u JOIN (t b JOIN u2 c ON k = b.id) ON u.id = b.id RETURNING t.id",
          "42703",
        ],
        [
          "UPDATE t SET v = 99 FROM u JOIN (t b JOIN u2 c ON u.k = b.id) ON u.id = b.id RETURNING t.id",
          "42P01",
        ],
        // P0-4: derived SELECT inside USING / UPDATE FROM with comma boundary violation -> 42P01 / 42703.
        [
          "DELETE FROM t USING (SELECT u.id FROM u, u2 c JOIN t b ON u.k = b.id) s WHERE t.id = s.id RETURNING t.id",
          "42P01",
        ],
        [
          "DELETE FROM t USING (SELECT u.id FROM u, u2 c JOIN t b ON k = b.id) s WHERE t.id = s.id RETURNING t.id",
          "42703",
        ],
        [
          "UPDATE t SET v = 99 FROM (SELECT u.id FROM u, u2 c JOIN t b ON u.k = b.id) s WHERE t.id = s.id RETURNING t.id",
          "42P01",
        ],
        // Top-level SELECT comma boundary violation -> 42P01.
        ["SELECT u.id FROM u, u2 c JOIN t b ON u.k = b.id", "42P01"],
      ] as const) {
        await expect(
          pg.query(sql),
          `pg should reject ${expectedState}: ${sql}`,
        ).rejects.toMatchObject({
          code: expectedState,
        });
        await expect(
          db.execute(sql),
          `minnow should reject ${expectedState}: ${sql}`,
        ).rejects.toMatchObject({ sqlState: expectedState });
      }

      // Verify post-error table contents remain completely unchanged.
      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("closes R8 gaps: comma-window USING wildcard, parenthesized NATURAL left operand, step-by-step surviving owners, and hoisted bare qualification", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (2, 2, 6), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];

    // P0-2 Repro A: parenthesized NATURAL JOIN pairs `c` ONLY with `b` (not `u`), so b.id=2 AND c.id=1 matches 0 rows.
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT u.id FROM u JOIN (t b NATURAL JOIN u2 c) ON b.id = 2 AND c.id = 1) s WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM (SELECT u.id FROM u JOIN (t b NATURAL JOIN u2 c) ON b.id = 2 AND c.id = 1) s WHERE t.id = s.id RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    // P0-2 Repro B: direct mutation USING with parenthesized NATURAL JOIN expands NATURAL cleanly against `b` only.
    await runDiff(
      schema,
      "DELETE FROM t USING u JOIN (t b NATURAL JOIN u2 c) ON b.id = 2 AND c.id = 1 WHERE t.id = u.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM u JOIN (t b NATURAL JOIN u2 c) ON b.id = 2 AND c.id = 1 WHERE t.id = u.id RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    // P1-2: NATURAL JOIN collapses `u.id` and `c.id` into 1 surviving owner, so bare `id = 1` is unambiguous.
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT u.id FROM u NATURAL JOIN u2 c JOIN (SELECT v FROM t) b ON id = 1) s WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    // P1-1: unambiguous bare `v = 10` in hoisted parenthesized outer ON qualifies to `b.v = 10` without colliding with `t.v`.
    await runDiff(
      schema,
      "DELETE FROM t USING u JOIN (t b JOIN u2 c ON b.id = c.id) ON v = 10 WHERE t.id = b.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM u JOIN (t b JOIN u2 c ON b.id = c.id) ON v = 10 WHERE t.id = b.id RETURNING t.id, t.v",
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
        // P0-1: comma-separated `u, u2 c JOIN t b USING(id)` preserves `u.id` alongside merged `id`, making `s.id` ambiguous (42702).
        [
          "DELETE FROM t USING (SELECT * FROM u, u2 c JOIN t b USING (id)) s JOIN t z ON s.id = z.id RETURNING t.id",
          "42702",
        ],
        [
          "UPDATE t SET v = 99 FROM (SELECT * FROM u, u2 c JOIN t b USING (id)) s JOIN t z ON s.id = z.id RETURNING t.id",
          "42702",
        ],
        // P0-3: merged `id` from `u JOIN u2 c USING(id)` still conflicts with subsequent `JOIN t b ON id = b.id` (42702).
        [
          "DELETE FROM t USING (SELECT u.id FROM u JOIN u2 c USING (id) JOIN t b ON id = b.id) s WHERE t.id = s.id RETURNING t.id",
          "42702",
        ],
        [
          "UPDATE t SET v = 99 FROM (SELECT u.id FROM u JOIN u2 c USING (id) JOIN t b ON id = b.id) s WHERE t.id = s.id RETURNING t.id",
          "42702",
        ],
      ] as const) {
        await expect(
          pg.query(sql),
          `pg should reject ${expectedState}: ${sql}`,
        ).rejects.toMatchObject({ code: expectedState });
        await expect(
          db.execute(sql),
          `minnow should reject ${expectedState}: ${sql}`,
        ).rejects.toMatchObject({ sqlState: expectedState });
      }

      // Verify post-error table contents remain completely unchanged.
      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("closes R9 gaps: scoped merged-column rewrites, duplicate left-side NATURAL owners, and inner parenthesized ON bare qualification", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (2, 2, 6), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];

    // P0-3: comma group 2's `ON id = 1` resolves to `b.id = 1` (NOT comma group 1's merged `u.id = 1`),
    // so `WHERE b.id = 2` matches 0 rows just like PGlite.
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT u.id FROM u JOIN u2 c USING (id), t b JOIN (SELECT k FROM u) d ON id = 1 WHERE b.id = 2) s WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM (SELECT u.id FROM u JOIN u2 c USING (id), t b JOIN (SELECT k FROM u) d ON id = 1 WHERE b.id = 2) s WHERE t.id = s.id RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    // P1: inner parenthesized `ON id = 1` qualifies to `b.id = 1` without colliding with outer `u.id` or target `t.id`.
    await runDiff(
      schema,
      "DELETE FROM t USING u JOIN (t b JOIN (SELECT k FROM u) c ON id = 1) ON b.id = 1 WHERE t.id = u.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM u JOIN (t b JOIN (SELECT k FROM u) c ON id = 1) ON b.id = 1 WHERE t.id = u.id RETURNING t.id, t.v",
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
        // P0-1: `WHERE id = 1` conflicts between target `t.id` and merged `u NATURAL JOIN u2 c` -> 42702.
        ["DELETE FROM t USING u NATURAL JOIN u2 c WHERE id = 1 RETURNING t.id", "42702"],
        ["UPDATE t SET v = 99 FROM u NATURAL JOIN u2 c WHERE id = 1 RETURNING t.id", "42702"],
        // P0-2: duplicate left-side owners (`u.id` and `c.id`) feeding `NATURAL JOIN t b` -> 42702.
        [
          "DELETE FROM t USING (SELECT u.id FROM u JOIN u2 c ON u.id = c.id NATURAL JOIN t b JOIN (SELECT v FROM t) d ON id = 1) s WHERE t.id = s.id RETURNING t.id",
          "42702",
        ],
        [
          "UPDATE t SET v = 99 FROM (SELECT u.id FROM u JOIN u2 c ON u.id = c.id NATURAL JOIN t b JOIN (SELECT v FROM t) d ON id = 1) s WHERE t.id = s.id RETURNING t.id",
          "42702",
        ],
      ] as const) {
        await expect(
          pg.query(sql),
          `pg should reject ${expectedState}: ${sql}`,
        ).rejects.toMatchObject({ code: expectedState });
        await expect(
          db.execute(sql),
          `minnow should reject ${expectedState}: ${sql}`,
        ).rejects.toMatchObject({ sqlState: expectedState });
      }

      // Verify post-error table contents remain completely unchanged.
      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("closes R10 regression: FULL JOIN USING merged column qualifies to COALESCE(u.id, c.id) in subsequent JOIN ON", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];

    // With `u` missing id=2, FULL JOIN USING(id) yields merged `id = COALESCE(u.id, c.id) = 2` (NOT NULL!).
    // `ON id IS NULL` must match 0 rows, while `ON id = 2` must match id=2, even with a later CROSS JOIN
    // (including a later source `e` that also exposes an `id` column).
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT c.id FROM u FULL JOIN u2 c USING (id) JOIN (SELECT k FROM u) b ON id IS NULL CROSS JOIN (SELECT 1 AS z) e) s WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT c.id FROM u FULL JOIN u2 c USING (id) JOIN (SELECT k FROM u) b ON id = 2 CROSS JOIN (SELECT 1 AS z) e) s WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT c.id FROM u FULL JOIN u2 c USING (id) JOIN (SELECT k FROM u) b ON id = 2 CROSS JOIN (SELECT 1 AS id) e) s WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM (SELECT c.id FROM u FULL JOIN u2 c USING (id) JOIN (SELECT k FROM u) b ON id IS NULL CROSS JOIN (SELECT 1 AS z) e) s WHERE t.id = s.id RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM (SELECT c.id FROM u FULL JOIN u2 c USING (id) JOIN (SELECT k FROM u) b ON id = 2 CROSS JOIN (SELECT 1 AS id) e) s WHERE t.id = s.id RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
  });

  it("closes R11 gaps: correlated subquery reads COALESCE(u.id, c.id) from FULL JOIN USING and outerProbePrefix retains FULL JOIN NULL-extended rows", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];

    // P0 #1: correlated scalar `(SELECT id)` over `u FULL JOIN u2 c USING(id)` resolves to `COALESCE(u.id, c.id)`,
    // both WITH and WITHOUT an outer `CROSS JOIN (SELECT 1 AS w) h`, for both DELETE and UPDATE.
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT c.id FROM u FULL JOIN u2 c USING (id) WHERE (SELECT id) IS NULL) s CROSS JOIN (SELECT 1 AS w) h WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT c.id FROM u FULL JOIN u2 c USING (id) WHERE (SELECT id) = 2) s CROSS JOIN (SELECT 1 AS w) h WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT c.id FROM u FULL JOIN u2 c USING (id) WHERE (SELECT id) IS NULL) s WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT c.id FROM u FULL JOIN u2 c USING (id) WHERE (SELECT id) = 2) s WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM (SELECT c.id FROM u FULL JOIN u2 c USING (id) WHERE (SELECT id) IS NULL) s WHERE t.id = s.id RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM (SELECT c.id FROM u FULL JOIN u2 c USING (id) WHERE (SELECT id) = 2) s CROSS JOIN (SELECT 1 AS w) h WHERE t.id = s.id RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    // P0 #2: `outerProbePrefix` includes subsequent FULL JOIN so NULL-extended `u.id IS NULL` rows are probed.
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT c.id FROM u FULL JOIN u2 c ON u.id = c.id WHERE NOT EXISTS (SELECT 1 WHERE u.id IS NULL)) s WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT c.id FROM u FULL JOIN u2 c ON u.id = c.id WHERE EXISTS (SELECT 1 WHERE u.id IS NULL)) s WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM (SELECT c.id FROM u FULL JOIN u2 c ON u.id = c.id WHERE NOT EXISTS (SELECT 1 WHERE u.id IS NULL)) s WHERE t.id = s.id RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM (SELECT c.id FROM u FULL JOIN u2 c ON u.id = c.id WHERE EXISTS (SELECT 1 WHERE u.id IS NULL)) s WHERE t.id = s.id RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
  });

  it("closes R12 gaps: refuses right-nested/post-comma FULL or RIGHT JOIN (0A000) and qualifies parenthesized correlated ON subqueries", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];

    // P1: parenthesized correlated `ON EXISTS (SELECT 1 WHERE id = 2)` qualifies `id` against
    // the parenthesized scope `(u LEFT/INNER JOIN u2 c USING(id) JOIN b)`, excluding outer `e.id`.
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT c.id FROM (SELECT 9 AS id) e CROSS JOIN (u LEFT JOIN u2 c USING (id) JOIN (SELECT 1 AS z) b ON EXISTS (SELECT 1 WHERE id = 1))) s WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT c.id FROM (SELECT 9 AS id) e CROSS JOIN (u INNER JOIN u2 c USING (id) JOIN (SELECT 1 AS z) b ON EXISTS (SELECT 1 WHERE id = 3))) s WHERE t.id = s.id RETURNING t.id",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM (SELECT c.id FROM (SELECT 9 AS id) e CROSS JOIN (u LEFT JOIN u2 c USING (id) JOIN (SELECT 1 AS z) b ON EXISTS (SELECT 1 WHERE id = 1))) s WHERE t.id = s.id RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    // Leftmost parenthesized FULL JOIN remains valid left-deep SQL.
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT c.id FROM (u FULL JOIN u2 c ON u.id = c.id) JOIN (SELECT 1 AS w) e ON true WHERE EXISTS (SELECT 1 WHERE u.id IS NULL)) s WHERE t.id = s.id RETURNING t.id",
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

      // P0: right-nested and post-comma FULL / RIGHT JOIN cannot be flattened into a left-deep
      // spine; refuse cleanly with 0A000 without mutating any rows.
      for (const sql of [
        "DELETE FROM t USING (SELECT c.id FROM (SELECT 1 AS w WHERE FALSE) e CROSS JOIN (u FULL JOIN u2 c ON u.id = c.id) WHERE EXISTS (SELECT 1 WHERE u.id IS NULL)) s WHERE t.id = s.id RETURNING t.id",
        "DELETE FROM t USING (SELECT c.id FROM (SELECT 1 AS w) e CROSS JOIN (u FULL JOIN u2 c ON u.id = c.id) WHERE EXISTS (SELECT 1 WHERE u.id IS NULL)) s WHERE t.id = s.id RETURNING t.id",
        "DELETE FROM t USING (SELECT c.id FROM (SELECT 1 AS w WHERE FALSE) e, u FULL JOIN u2 c ON u.id = c.id WHERE EXISTS (SELECT 1 WHERE u.id IS NULL)) s WHERE t.id = s.id RETURNING t.id",
        "DELETE FROM t USING (SELECT c.id FROM (SELECT 1 AS w) e, (u FULL JOIN u2 c ON u.id = c.id)) s WHERE t.id = s.id RETURNING t.id",
        "DELETE FROM t USING (SELECT c.id FROM (SELECT 1 AS w WHERE FALSE) e CROSS JOIN (u RIGHT JOIN u2 c ON u.id = c.id)) s WHERE t.id = s.id RETURNING t.id",
      ]) {
        await expect(db.execute(sql), `minnow should refuse 0A000: ${sql}`).rejects.toMatchObject({
          sqlState: "0A000",
        });
      }

      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("closes R13 gaps: refuses direct mutation FULL JOIN, FULL JOIN after parenthesized ON, shadowed outer alias, and correlated derived FROM in EXISTS (0A000)", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];

    // Controls: non-shadowed inner alias in parenthesized correlated ON and LEFT JOIN after
    // parenthesized ON still match PostgreSQL.
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT c.id FROM (SELECT 9 AS id) e CROSS JOIN (u LEFT JOIN u2 c USING (id) JOIN (SELECT 1 AS z) b ON EXISTS (SELECT 1 FROM (SELECT 1 AS z) x WHERE id = 1))) s WHERE t.id = s.id RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t USING (SELECT u.id FROM u JOIN (u2 c CROSS JOIN u2 b) ON u.id = c.id LEFT JOIN u2 e ON u.id = e.id) s WHERE t.id = s.id RETURNING t.id, t.v",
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

      for (const sql of [
        // P0 #1: direct FULL JOIN in DELETE USING / UPDATE FROM cannot be flattened after target CROSS JOIN.
        "DELETE FROM t USING (u FULL JOIN u2 c ON u.id = c.id) JOIN (SELECT 1 AS w) e ON TRUE WHERE t.id = c.id AND EXISTS (SELECT 1 WHERE u.id IS NULL) RETURNING t.id, t.v",
        "DELETE FROM t USING u FULL JOIN u2 c ON u.id = c.id WHERE t.id = c.id RETURNING t.id, t.v",
        "UPDATE t SET v = t.v + 1 FROM u FULL JOIN u2 c ON u.id = c.id WHERE t.id = c.id RETURNING t.id, t.v",
        // P0 #2: FULL JOIN after a parenthesized join with ON cannot hoist the ON past the FULL JOIN.
        "DELETE FROM t USING (SELECT e.id FROM u JOIN (u2 c CROSS JOIN u2 b) ON u.id = c.id FULL JOIN u2 e ON u.id = e.id WHERE u.id IS NULL) s WHERE t.id = s.id RETURNING t.id, t.v",
        "UPDATE t SET v = t.v + 1 FROM (SELECT e.id FROM u JOIN (u2 c CROSS JOIN u2 b) ON u.id = c.id FULL JOIN u2 e ON u.id = e.id WHERE u.id IS NULL) s WHERE t.id = s.id RETURNING t.id, t.v",
        "DELETE FROM t USING (SELECT e.id FROM (u JOIN (u2 c CROSS JOIN u2 b) ON u.id = c.id) FULL JOIN u2 e ON u.id = e.id WHERE u.id IS NULL) s WHERE t.id = s.id RETURNING t.id, t.v",
        // P1 Repro A: inner alias shadowing an outer correlated owner alias refuses cleanly (0A000, never 42703).
        "DELETE FROM t USING (SELECT c.id FROM (SELECT 9 AS id) e CROSS JOIN (u LEFT JOIN u2 c USING (id) JOIN (SELECT 1 AS z) b ON EXISTS (SELECT 1 FROM (SELECT 1 AS z) u WHERE id = 1))) s WHERE t.id = s.id RETURNING t.id, t.v",
        "UPDATE t SET v = t.v + 1 FROM (SELECT c.id FROM (SELECT 9 AS id) e CROSS JOIN (u LEFT JOIN u2 c USING (id) JOIN (SELECT 1 AS z) b ON EXISTS (SELECT 1 FROM (SELECT 1 AS z) u WHERE id = 1))) s WHERE t.id = s.id RETURNING t.id, t.v",
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM (SELECT 1 AS z) t WHERE v = 10) RETURNING id",
        // P1 Repro B: correlated reference inside a derived FROM source of EXISTS refuses cleanly (0A000, never internal 42P01).
        "DELETE FROM t USING (SELECT c.id FROM (SELECT 9 AS id) e CROSS JOIN (u LEFT JOIN u2 c USING (id) JOIN (SELECT 1 AS z) b ON EXISTS (SELECT 1 FROM (SELECT id AS x) d WHERE d.x = 1))) s WHERE t.id = s.id RETURNING t.id, t.v",
        "UPDATE t SET v = t.v + 1 FROM (SELECT c.id FROM (SELECT 9 AS id) e CROSS JOIN (u LEFT JOIN u2 c USING (id) JOIN (SELECT 1 AS z) b ON EXISTS (SELECT 1 FROM (SELECT id AS x) d WHERE d.x = 1))) s WHERE t.id = s.id RETURNING t.id, t.v",
      ]) {
        await expect(db.execute(sql), `minnow should refuse 0A000: ${sql}`).rejects.toMatchObject({
          sqlState: "0A000",
        });
      }

      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("closes R14 gaps: preserves inner/derived alias shadowing in probe replacement and refuses correlated outer LEFT/FULL JOIN ON (0A000)", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];

    // P0 #1: nested EXISTS re-declaring alias `t` (`FROM u t`) keeps its local `t.id`.
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 WHERE t.id = 2 AND EXISTS (SELECT 1 FROM u t WHERE t.id = 2)) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 WHERE t.id = 2 AND EXISTS (SELECT 1 FROM u t WHERE t.id = 2)) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 WHERE t.id = 2 AND EXISTS (SELECT 1 FROM u t WHERE t.id = 1)) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    // P1 #1: derived FROM source re-declaring alias `t` (`FROM u t`) keeps its local `t.id`.
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 FROM (SELECT t.id AS z FROM u t) d WHERE t.id = 2 AND d.z = 1) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 FROM (SELECT 1 AS w) e WHERE EXISTS (SELECT 1 FROM (SELECT t.id AS z FROM u t) d WHERE t.id = 2 AND d.z = 1) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    // INNER JOIN ON referencing outer `t.id` inside EXISTS also executes cleanly matching PostgreSQL.
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u INNER JOIN u2 c ON u.id = c.id AND t.id = u.id) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    // P1 #2: correlated outer LEFT / FULL JOIN ON inside EXISTS refuses cleanly with 0A000 (never XX000).
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      for (const stmt of schema) {
        await db.execute(stmt);
        await pg.exec(stmt);
      }

      for (const sql of [
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u LEFT JOIN u2 c ON u.id = c.id AND t.id = u.id WHERE c.id IS NOT NULL) RETURNING t.id, t.v",
        "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 FROM u LEFT JOIN u2 c ON u.id = c.id AND t.id = u.id WHERE c.id IS NOT NULL) RETURNING t.id, t.v",
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u FULL JOIN u2 c ON u.id = c.id AND t.id = u.id WHERE c.id IS NOT NULL) RETURNING t.id, t.v",
        "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 FROM u FULL JOIN u2 c ON u.id = c.id AND t.id = u.id WHERE c.id IS NOT NULL) RETURNING t.id, t.v",
      ]) {
        await expect(db.execute(sql), `minnow should refuse 0A000: ${sql}`).rejects.toMatchObject({
          sqlState: "0A000",
        });
      }

      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("closes R15 gaps: per-join local-alias visibility and correlated scalar/aggregate FULL JOIN refusal (0A000)", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];

    // P0 #1: later `CROSS JOIN u2 t` must not shadow outer `t` in earlier `JOIN ON t.id = u.id`.
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 WHERE t.id = 2 AND EXISTS (SELECT 1 FROM u JOIN u2 c ON u.id = c.id AND t.id = u.id CROSS JOIN u2 t)) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 WHERE t.id = 2 AND EXISTS (SELECT 1 FROM u JOIN u2 c ON u.id = c.id AND t.id = u.id CROSS JOIN u2 t)) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 WHERE t.id = 1 AND EXISTS (SELECT 1 FROM u JOIN u2 c ON u.id = c.id AND t.id = u.id CROSS JOIN u2 t)) RETURNING t.id, t.v",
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

      for (const sql of [
        // P1 #1: later `CROSS JOIN u2 t` must not bypass the outer LEFT/FULL JOIN ON 0A000 guard.
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u LEFT JOIN u2 c ON u.id = c.id AND t.id = u.id CROSS JOIN u2 t WHERE c.id IS NOT NULL) RETURNING t.id, t.v",
        "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 FROM u LEFT JOIN u2 c ON u.id = c.id AND t.id = u.id CROSS JOIN u2 t WHERE c.id IS NOT NULL) RETURNING t.id, t.v",
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u FULL JOIN u2 c ON u.id = c.id AND t.id = u.id CROSS JOIN u2 t WHERE c.id IS NOT NULL) RETURNING t.id, t.v",
        "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 FROM u FULL JOIN u2 c ON u.id = c.id AND t.id = u.id CROSS JOIN u2 t WHERE c.id IS NOT NULL) RETURNING t.id, t.v",
        // P0 #2: correlated scalar / aggregate subquery with inner FULL JOIN refuses cleanly (0A000).
        "DELETE FROM t WHERE (SELECT COUNT(*) FROM u FULL JOIN u2 c ON u.id = c.id WHERE c.id = t.id + 0) = 0 RETURNING t.id, t.v",
        "UPDATE t SET v = t.v + 1 WHERE (SELECT COUNT(*) FROM u FULL JOIN u2 c ON u.id = c.id WHERE c.id = t.id + 0) = 0 RETURNING t.id, t.v",
        "DELETE FROM t WHERE EXISTS (SELECT SUM(10 / (c.id - 2)) FROM u FULL JOIN u2 c ON u.id = c.id WHERE c.id = t.id + 0) RETURNING t.id, t.v",
        "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT SUM(10 / (c.id - 2)) FROM u FULL JOIN u2 c ON u.id = c.id WHERE c.id = t.id + 0) RETURNING t.id, t.v",
      ]) {
        await expect(db.execute(sql), `minnow should refuse 0A000: ${sql}`).rejects.toMatchObject({
          sqlState: "0A000",
        });
      }

      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("closes R16 gaps: scalar MAX(t.id) local shadowing and parse-time parenthesized JOIN ON / hoisted predicate alias scopes", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];

    // P0 #1: scalar `shape.expression` (`MAX(t.id)`) keeps local `CROSS JOIN u2 t` while earlier
    // `JOIN ON t.id = u.id` binds to outer `t`.
    await runDiff(
      schema,
      "DELETE FROM t WHERE (SELECT MAX(t.id) FROM u JOIN u2 c ON u.id = c.id AND t.id = u.id CROSS JOIN u2 t) = 1 RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 WHERE (SELECT MAX(t.id) FROM u JOIN u2 c ON u.id = c.id AND t.id = u.id CROSS JOIN u2 t) = 1 RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE (SELECT MAX(t.id) FROM u JOIN u2 c ON u.id = c.id AND t.id = u.id CROSS JOIN u2 t) = 3 RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    // P0 #2: parenthesized inner join `(u JOIN u2 c ON u.id=c.id AND t.id=u.id)` after `u2 t CROSS JOIN`
    // does not see preceding `u2 t` inside its ON clause; `t.id` binds to outer `t`.
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u JOIN u2 c ON u.id = c.id AND t.id = u.id)) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u JOIN u2 c ON u.id = c.id AND t.id = u.id)) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    // P0 #3: hoisted parenthesized `ON u.id = c.id AND t.id = u.id` before `CROSS JOIN u2 t`
    // preserves its parse-time scope `{u, c, b}`, so `t.id` binds to outer `t`.
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u JOIN (u2 c CROSS JOIN u2 b) ON u.id = c.id AND t.id = u.id CROSS JOIN u2 t) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 FROM u JOIN (u2 c CROSS JOIN u2 b) ON u.id = c.id AND t.id = u.id CROSS JOIN u2 t) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 WHERE t.id = 2 AND EXISTS (SELECT 1 FROM u JOIN (u2 c CROSS JOIN u2 b) ON u.id = c.id AND t.id = u.id CROSS JOIN u2 t)) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    // P0 #2 LEFT JOIN variant: preceding `u2 t CROSS JOIN (u LEFT JOIN u2 c ON ... AND t.id = u.id)`
    // must still trigger the outer LEFT JOIN ON 0A000 guard (never bypass into XX000).
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      for (const stmt of schema) {
        await db.execute(stmt);
        await pg.exec(stmt);
      }

      for (const sql of [
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u LEFT JOIN u2 c ON u.id = c.id AND t.id = u.id) WHERE c.id IS NOT NULL) RETURNING t.id, t.v",
        "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u LEFT JOIN u2 c ON u.id = c.id AND t.id = u.id) WHERE c.id IS NOT NULL) RETURNING t.id, t.v",
      ]) {
        await expect(db.execute(sql), `minnow should refuse 0A000: ${sql}`).rejects.toMatchObject({
          sqlState: "0A000",
        });
      }

      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("closes R17 P1: qualifyCorrelatedReferences honors scopedAliasesOf(join) when preceding alias shares outer table name", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];

    // Inner parenthesized `ON t.v = 10` sees only `{u, c}`, so `t.v` resolves to outer `t`
    // (not preceding `u2 t`, which lacks `v`), even with trailing `CROSS JOIN u2 b` or nested EXISTS.
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u JOIN u2 c ON t.v = 10) CROSS JOIN u2 b) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u JOIN u2 c ON t.v = 10) CROSS JOIN u2 b) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u JOIN u2 c ON t.v = 10 AND EXISTS (SELECT 1)) CROSS JOIN u2 b) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u JOIN u2 c ON t.v = 10 AND EXISTS (SELECT 1)) CROSS JOIN u2 b) RETURNING t.id, t.v",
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

      for (const sql of [
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u LEFT JOIN u2 c ON t.v = 10) CROSS JOIN u2 b) RETURNING t.id, t.v",
        "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u LEFT JOIN u2 c ON t.v = 10) CROSS JOIN u2 b) RETURNING t.id, t.v",
      ]) {
        await expect(db.execute(sql), `minnow should refuse 0A000: ${sql}`).rejects.toMatchObject({
          sqlState: "0A000",
        });
      }

      expect(await executeObjects(db, "SELECT id, v FROM t ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("closes R18 P1: validateBlockScope and validateBlockRecordedScopes honor parse-time scopedAliases in nested JOIN ON and hoisted predicates", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE u2 (id INTEGER PRIMARY KEY, key2 INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 5), (3, 3, 7)",
      "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)",
    ];

    // Repro #1 (validateBlockScope): nested EXISTS inside JOIN ON containing a parenthesized
    // join `(u JOIN u2 c ON t.v = 10)` after `u2 t CROSS JOIN` (and hoisted-predicate variant).
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u d JOIN u2 e ON EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u JOIN u2 c ON t.v = 10))) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 FROM u d JOIN u2 e ON EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u JOIN u2 c ON t.v = 10))) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u d JOIN u2 e ON EXISTS (SELECT 1 FROM u JOIN (u2 c CROSS JOIN u2 b) ON t.v = 10 CROSS JOIN u2 t)) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );

    // Repro #2 (validateBlockRecordedScopes scopesOnly): subquery nested inside a parenthesized
    // JOIN ON (`u2 t CROSS JOIN (u JOIN u2 c ON EXISTS (SELECT 1 FROM u d JOIN u2 e ON t.v = 10))`).
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u JOIN u2 c ON EXISTS (SELECT 1 FROM u d JOIN u2 e ON t.v = 10))) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "UPDATE t SET v = t.v + 1 WHERE EXISTS (SELECT 1 FROM u2 t CROSS JOIN (u JOIN u2 c ON EXISTS (SELECT 1 FROM u d JOIN u2 e ON t.v = 10))) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
    await runDiff(
      schema,
      "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u JOIN (u2 c CROSS JOIN u2 b) ON EXISTS (SELECT 1 FROM u d JOIN u2 e ON t.v = 10) CROSS JOIN u2 t) RETURNING t.id, t.v",
      ["SELECT id, v FROM t ORDER BY id"],
      true,
    );
  });

  it("matches PostgreSQL on correlated LATERAL with parameterized LIMIT and OFFSET", async () => {
    const schema = [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE empty_t (id INTEGER PRIMARY KEY)",
      "CREATE TABLE empty_u (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
      "CREATE TABLE null_t (id INTEGER PRIMARY KEY, k INTEGER)",
      "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO u VALUES (1, 1, 100), (2, 1, 200), (3, 2, 300)",
      "INSERT INTO null_t VALUES (1, NULL), (2, 1)",
    ];
    const cases: ReadonlyArray<readonly [string, ReadonlyArray<number | string | boolean | null>]> =
      [
        // Supported simple single-table CROSS JOIN / ON TRUE parameterized LIMIT & OFFSET.
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ORDER BY t.id, s.x",
          [1],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ORDER BY t.id, s.x",
          [0],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ORDER BY t.id, s.x",
          [null],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x OFFSET $1) s ORDER BY t.id, s.x",
          [1],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x OFFSET $1) s",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1 OFFSET $2) s ORDER BY t.id, s.x",
          [1, 1],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1 OFFSET $2) s",
          [-1, -1],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ORDER BY t.id, s.x",
          ["9223372036854775807"],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s",
          [1.5],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s",
          ["abc"],
        ],
        [
          "SELECT t.id, s.x FROM t INNER JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x DESC LIMIT $1) s ON TRUE ORDER BY t.id",
          [1],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ON TRUE ORDER BY t.id, s.x",
          [1],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ON TRUE ORDER BY t.id",
          [0],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ON TRUE ORDER BY t.id",
          [-1],
        ],
        // Simple outer WHERE filtering: matching row validates bounds; non-matching / empty outer skips.
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s WHERE t.id = 3",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ON TRUE WHERE t.id = 3",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s WHERE t.id = 999",
          [-1],
        ],
        [
          "SELECT e.id, s.x FROM empty_t e CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = e.id ORDER BY x LIMIT $1) s",
          [-1],
        ],
        // Empty inner table and NULL correlation keys still validate bounds when an outer row exists.
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM empty_u u WHERE u.k = t.id ORDER BY x LIMIT $1) s",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM empty_u u WHERE u.k = t.id ORDER BY x LIMIT $1) s ON TRUE",
          [-1],
        ],
        [
          "SELECT n.id, s.x FROM null_t n CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = n.k ORDER BY x LIMIT $1) s WHERE n.k IS NULL",
          [-1],
        ],
        [
          "SELECT n.id, s.x FROM null_t n LEFT JOIN LATERAL (SELECT x FROM u WHERE u.k = n.k ORDER BY x LIMIT $1) s ON TRUE ORDER BY n.id",
          [1],
        ],
      ];
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      for (const stmt of schema) {
        await db.execute(stmt);
        await pg.exec(stmt);
      }
      for (const [sql, params] of cases) {
        const minnowParams = params.map((p) =>
          typeof p === "string" && /^-?\d+$/.test(p) ? BigInt(p) : p,
        );
        let pgErr: string | null = null;
        let pgRows: Array<Record<string, unknown>> | null = null;
        try {
          pgRows = (await pg.query(sql, [...params])).rows as Array<Record<string, unknown>>;
        } catch (error) {
          pgErr = (error as { code?: string }).code ?? "ERR";
        }
        let minnowErr: string | null = null;
        let minnowRows: Array<Record<string, unknown>> | null = null;
        try {
          const res = await db.execute(sql, minnowParams);
          minnowRows = [];
          for (let r = 0; r < res.rowCount; r++) {
            const obj: Record<string, unknown> = {};
            for (let c = 0; c < res.columns.length; c++) {
              const col = res.columns[c];
              if (col !== undefined) obj[col.name] = resultCell(res, r, c);
            }
            minnowRows.push(obj);
          }
        } catch (error) {
          minnowErr = (error as { sqlState?: string }).sqlState ?? "ERR";
        }
        expect(minnowErr, `SQLSTATE mismatch for ${sql} params=${JSON.stringify(params)}`).toBe(
          pgErr,
        );
        if (pgErr === null) {
          expect(minnowRows, `Rows mismatch for ${sql} params=${JSON.stringify(params)}`).toEqual(
            pgRows,
          );
        }
      }

      await db.execute("CREATE SEQUENCE seq");
      await db.execute("CREATE TABLE w (id INTEGER PRIMARY KEY, v INTEGER)");
      await db.execute("INSERT INTO w VALUES (1, 10), (2, 20), (3, 30)");
      await db.execute("CREATE TABLE pat_u (id INTEGER PRIMARY KEY, k INTEGER, v TEXT, pat TEXT)");
      await db.execute("INSERT INTO pat_u VALUES (1, 1, 'abc', 'a\\')");
      await db.execute("CREATE TABLE mix_t (id INTEGER PRIMARY KEY, k DOUBLE PRECISION)");
      await db.execute("CREATE TABLE mix_u (id INTEGER PRIMARY KEY, k BIGINT)");
      await db.execute("INSERT INTO mix_t VALUES (1, 9007199254740992)");
      await db.execute("INSERT INTO mix_u VALUES (1, 9007199254740992), (2, 9007199254740993)");
      await db.execute("CREATE VIEW v_seq AS SELECT id, nextval('seq') AS x FROM t");
      await db.execute("CREATE VIEW v_div AS SELECT id, 1 / (id - 1) AS x FROM t");
      await db.execute("CREATE VIEW v_ids AS SELECT id FROM t");
      await db.execute("CREATE TABLE qv (id INTEGER PRIMARY KEY, k INTEGER, v INTEGER)");
      await db.execute("INSERT INTO qv VALUES (1, 1, 20), (2, 1, 10)");
      await db.execute("CREATE TABLE qe (id INTEGER PRIMARY KEY, expression INTEGER, x INTEGER)");
      await db.execute("INSERT INTO qe VALUES (1, 20, 100), (2, 10, 50)");
      await db.execute('CREATE TABLE qd (id INTEGER PRIMARY KEY, "b.v" INTEGER, v INTEGER)');
      await db.execute("INSERT INTO qd VALUES (1, 20, 1), (2, 10, 2)");
      await db.execute(
        "CREATE TABLE qt (id INTEGER PRIMARY KEY, s TEXT, t VARCHAR, vc VARCHAR(10))",
      );
      await db.execute("INSERT INTO qt VALUES (1, 'hi', 'abc', 'yo')");
      await db.execute(
        "CREATE TABLE uu (n INTEGER PRIMARY KEY, k INTEGER, name VARCHAR(4), d NUMERIC(4,1))",
      );
      await db.execute("INSERT INTO uu VALUES (100, 1, 'aa', 10.1), (200, 2, 'bb', 20.2)");
      await pg.exec(
        "CREATE TABLE qv (id INTEGER PRIMARY KEY, k INTEGER, v INTEGER); INSERT INTO qv VALUES (1, 1, 20), (2, 1, 10); CREATE TABLE qe (id INTEGER PRIMARY KEY, expression INTEGER, x INTEGER); INSERT INTO qe VALUES (1, 20, 100), (2, 10, 50); CREATE TABLE qd (id INTEGER PRIMARY KEY, \"b.v\" INTEGER, v INTEGER); INSERT INTO qd VALUES (1, 20, 1), (2, 10, 2); CREATE TABLE qt (id INTEGER PRIMARY KEY, s TEXT, t VARCHAR, vc VARCHAR(10)); INSERT INTO qt VALUES (1, 'hi', 'abc', 'yo'); CREATE TABLE uu (n INTEGER PRIMARY KEY, k INTEGER, name VARCHAR(4), d NUMERIC(4,1)); INSERT INTO uu VALUES (100, 1, 'aa', 10.1), (200, 2, 'bb', 20.2);",
      );
      // Ordinary correlated scalar subquery and uncorrelated LATERAL over views must still work.
      const scalarViewRes = await db.execute(
        "SELECT (SELECT b.id FROM t b WHERE b.id = a.id LIMIT $1) AS id FROM v_ids a ORDER BY a.id",
        [1],
      );
      expect(
        Array.from({ length: scalarViewRes.rowCount }, (_, r) => resultCell(scalarViewRes, r, 0)),
      ).toEqual([1, 2, 3]);
      for (const [sql, params, expected] of [
        [
          "SELECT s.* FROM v_ids a CROSS JOIN LATERAL (SELECT b.v FROM t b ORDER BY b.id LIMIT 1) s",
          [],
          [10, 10, 10],
        ],
        [
          "SELECT s.* FROM v_ids a CROSS JOIN LATERAL (SELECT b.v FROM t b ORDER BY b.id LIMIT $1) s",
          [1],
          [10, 10, 10],
        ],
        ["SELECT s.* FROM v_ids a CROSS JOIN LATERAL (SELECT 1 AS v LIMIT 1) s", [], [1, 1, 1]],
        ["SELECT s.* FROM v_ids a CROSS JOIN LATERAL (SELECT 1 AS v LIMIT $1) s", [1], [1, 1, 1]],
        [
          "SELECT s.* FROM v_ids a CROSS JOIN LATERAL (SELECT v FROM (SELECT v FROM t ORDER BY id) b LIMIT 1) s",
          [],
          [10, 10, 10],
        ],
        [
          "SELECT s.* FROM v_ids a CROSS JOIN LATERAL (SELECT v FROM (SELECT v FROM t ORDER BY id) b LIMIT $1) s",
          [1],
          [10, 10, 10],
        ],
        [
          "SELECT s.* FROM v_ids a CROSS JOIN LATERAL (SELECT v FROM (SELECT * FROM t ORDER BY id) b LIMIT 1) s",
          [],
          [10, 10, 10],
        ],
        [
          "SELECT s.* FROM v_ids a CROSS JOIN LATERAL (SELECT v FROM (SELECT * FROM t ORDER BY id) b LIMIT $1) s",
          [1],
          [10, 10, 10],
        ],
        [
          "SELECT s.* FROM v_ids a CROSS JOIN LATERAL (SELECT v FROM (SELECT v FROM t UNION ALL SELECT v FROM t) b LIMIT 1) s",
          [],
          [10, 10, 10],
        ],
        [
          "SELECT s.* FROM v_ids a CROSS JOIN LATERAL (SELECT v FROM (SELECT v FROM t UNION ALL SELECT v FROM t) b LIMIT $1) s",
          [1],
          [10, 10, 10],
        ],
        [
          "SELECT s.* FROM v_ids a CROSS JOIN LATERAL (SELECT val AS x FROM (SELECT * FROM t ORDER BY id) b(k, val) LIMIT 1) s",
          [],
          [10, 10, 10],
        ],
        [
          "SELECT s.* FROM v_ids a CROSS JOIN LATERAL (SELECT val AS x FROM (SELECT * FROM t ORDER BY id) b(k, val) LIMIT $1) s",
          [1],
          [10, 10, 10],
        ],
        [
          "SELECT s.expression FROM t a CROSS JOIN LATERAL (SELECT b.v AS expression, 42 FROM t b WHERE b.id = a.id LIMIT 1) s ORDER BY a.id",
          [],
          [10, 20, 30],
        ],
        [
          'SELECT s.expression FROM t a CROSS JOIN LATERAL (SELECT b.v AS "?column?", 42 AS expression FROM t b WHERE b.id = a.id LIMIT $1) s ORDER BY a.id',
          [1],
          [42, 42, 42],
        ],
        [
          "SELECT a.id, 42 AS n FROM t a CROSS JOIN LATERAL (SELECT b.id AS expression FROM t b WHERE b.id = a.id LIMIT $1) s ORDER BY expression DESC, a.id",
          [1],
          [3, 2, 1],
        ],
        [
          'SELECT s.* FROM qv a CROSS JOIN LATERAL (SELECT b.id AS v FROM qv b WHERE b.k = a.id ORDER BY "v" LIMIT $1) s',
          [1],
          [1],
        ],
        [
          'SELECT a.id, 42 AS x FROM t a CROSS JOIN LATERAL (SELECT b.id AS x FROM t b WHERE b.id = a.id LIMIT $1) s ORDER BY "x" DESC, a.id',
          [1],
          [1, 2, 3],
        ],
      ] as ReadonlyArray<readonly [string, readonly number[], readonly number[]]>) {
        const res = await db.execute(sql, [...params]);
        expect(
          Array.from({ length: res.rowCount }, (_, r) => resultCell(res, r, 0)),
          sql,
        ).toEqual(expected);
      }

      // Direct PostgreSQL differential check (full rows + exact SQLSTATE) for quoted/dotted
      // ORDER BY aliases, ordinal ORDER BY, duplicate aliases, and anonymous expressions.
      const orderAliasDiffCases: ReadonlyArray<readonly [string, readonly number[]]> = [
        ['SELECT 1 AS x, 2 AS x ORDER BY "x"', []],
        ["SELECT 1 AS x, 2 AS x ORDER BY x", []],
        ['SELECT 1 AS x, 1 AS x ORDER BY "x"', []],
        ["SELECT 1 AS x, 1 AS x ORDER BY x", []],
        ["SELECT 1 AS x, 2 AS x ORDER BY 1", []],
        ["SELECT 1 AS x, 2 AS x ORDER BY 2", []],
        ["SELECT 1 AS x, 2 AS x FROM qe ORDER BY x", []],
        ['SELECT 1 AS x, 2 AS x FROM qe ORDER BY "x"', []],
        ["SELECT id AS x, qv.id AS x FROM qv ORDER BY x", []],
        ["SELECT id, v AS id FROM qv ORDER BY id", []],
        ["SELECT id, v AS id FROM qv ORDER BY qv.id", []],
        ["SELECT id, v AS id FROM qv ORDER BY 1", []],
        ["SELECT id, v AS id FROM qv ORDER BY 2", []],
        ['SELECT 42, id AS expression FROM qv ORDER BY "expression" DESC, id LIMIT 1', []],
        ["SELECT 42, id AS expression FROM qv ORDER BY expression DESC, id LIMIT 1", []],
        ['SELECT 42, id AS expression FROM qe ORDER BY "expression" DESC, id LIMIT 1', []],
        ["SELECT 42, id AS expression FROM qe ORDER BY expression DESC, id LIMIT 1", []],
        ['SELECT id, 42 FROM qe ORDER BY "expression", id LIMIT 1', []],
        ["SELECT id, 42 FROM qe ORDER BY expression, id LIMIT 1", []],
        ['SELECT 42 FROM qv ORDER BY "expression"', []],
        ["SELECT 42 FROM qv ORDER BY expression", []],
        ["SELECT 42, 43 FROM qv ORDER BY 1", []],
        ['SELECT 42, id AS expression FROM qv ORDER BY "expression" DESC, v + 1', []],
        ['SELECT 1 AS "a.b", 2 AS "a.b" FROM qv ORDER BY "a.b", v + 1', []],
        ['SELECT id AS "a.b", qv.id AS "a.b" FROM qv ORDER BY "a.b", v + 1', []],
        ['SELECT "b.v" AS x, b.v AS y FROM qd b ORDER BY "b.v" LIMIT 1', []],
        ['SELECT "b.v" AS x, b.v AS y FROM qd b ORDER BY b.v LIMIT 1', []],
        ["SELECT 1 AS x, 1 + 0 AS x ORDER BY x", []],
        ["SELECT 1 AS x, 1 + 0 AS x FROM qv ORDER BY x, v + 1", []],
        ["SELECT row_number() OVER () AS x, row_number() OVER () AS x ORDER BY x", []],
        ["SELECT row_number() OVER () AS x, rank() OVER () AS x ORDER BY x", []],
        [
          "SELECT row_number() OVER (ORDER BY id) AS x, row_number() OVER (ORDER BY id) AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT row_number() OVER (ORDER BY id) AS x, row_number() OVER (ORDER BY qv.id) AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT 42, v AS expression, row_number() OVER (ORDER BY id) AS n FROM qv ORDER BY 1, 3 LIMIT 1",
          [],
        ],
        [
          "SELECT 42, v AS expression, row_number() OVER (ORDER BY id) AS n FROM qv ORDER BY 2, 3 LIMIT 1",
          [],
        ],
        [
          "SELECT id AS x, v AS x, row_number() OVER (ORDER BY id) AS n FROM qv ORDER BY 1 LIMIT 1",
          [],
        ],
        [
          'SELECT row_number() OVER (ORDER BY "b.v") AS x, row_number() OVER (ORDER BY b.v) AS x FROM qd b ORDER BY x',
          [],
        ],
        [
          "SELECT row_number() OVER (ORDER BY id) AS x, row_number() OVER (ORDER BY id ASC) AS x FROM qv ORDER BY x",
          [],
        ],
        [
          'SELECT row_number() OVER (ORDER BY "b.v") AS x, row_number() OVER (ORDER BY b.v) AS y FROM qd b ORDER BY x',
          [],
        ],
        ["SELECT 1 AS x, 1::integer AS x ORDER BY x", []],
        ["SELECT 1 AS x, 1::bigint AS x ORDER BY x", []],
        ["SELECT 1 AS x, 1 AS x, row_number() OVER () AS n ORDER BY x", []],
        [
          'SELECT row_number() OVER () AS "a.b", row_number() OVER () AS "a.b" FROM qv ORDER BY "a.b", v + 1',
          [],
        ],
        [
          'SELECT row_number() OVER () AS "a.b", rank() OVER () AS "a.b" FROM qv ORDER BY "a.b", v + 1',
          [],
        ],
        [
          'SELECT a.id, s.* FROM qv a CROSS JOIN LATERAL (SELECT count(*) AS "b.v" FROM qv b WHERE b.k = a.id ORDER BY min(b.v)) s ORDER BY a.id',
          [],
        ],
        [
          'SELECT a.id, "b.v" FROM qv a CROSS JOIN LATERAL (SELECT count(*) AS "b.v" FROM qv b WHERE b.k = a.id ORDER BY min(b.v)) s ORDER BY a.id',
          [],
        ],
        [
          'SELECT a.id, s."b.v" FROM qv a CROSS JOIN LATERAL (SELECT count(*) AS "b.v" FROM qv b WHERE b.k = a.id ORDER BY min(b.v)) s ORDER BY a.id',
          [],
        ],
        [
          'SELECT a.id FROM qv a CROSS JOIN LATERAL (SELECT count(*) AS "b.v" FROM qv b WHERE b.k = a.id ORDER BY min(b.v)) s WHERE "b.v" = 0 ORDER BY a.id',
          [],
        ],
        [
          "SELECT a.id, cnt FROM qv a CROSS JOIN LATERAL (SELECT count(*) AS cnt FROM qv b WHERE b.k = a.id) s ORDER BY a.id",
          [],
        ],
        [
          "SELECT a.id, v FROM qv a CROSS JOIN LATERAL (SELECT count(*) AS v FROM qv b WHERE b.k = a.id) s",
          [],
        ],
        [
          'SELECT a.id, "b.v" FROM qd a CROSS JOIN LATERAL (SELECT count(*) AS "b.v" FROM qv b WHERE b.k = a.id) s',
          [],
        ],
        [
          'SELECT row_number() OVER (ORDER BY id) AS x, row_number() OVER (ORDER BY "id") AS x FROM qv ORDER BY x',
          [],
        ],
        [
          'SELECT row_number() OVER (PARTITION BY id) AS x, row_number() OVER (PARTITION BY "id") AS x FROM qv ORDER BY x',
          [],
        ],
        ["SELECT -1 AS x, -1::integer AS x ORDER BY x", []],
        ["SELECT -1 AS x, (-1)::integer AS x ORDER BY x", []],
        ["SELECT -1::integer AS x, -1::integer AS x ORDER BY x", []],
        ["SELECT v AS x, qv.v::integer AS x FROM qv ORDER BY x", []],
        ["SELECT v AS x, qv.v::bigint AS x FROM qv ORDER BY x", []],
        ["SELECT s AS x, s::text AS x FROM qt ORDER BY x", []],
        ["SELECT vc AS x, vc::text AS x FROM qt ORDER BY x", []],
        ["SELECT vc AS x, vc::varchar(10) AS x FROM qt ORDER BY x", []],
        [
          "SELECT a.id AS cnt FROM qv a CROSS JOIN LATERAL (SELECT count(*) AS cnt FROM qv b WHERE b.k = a.id) s ORDER BY cnt LIMIT 1",
          [],
        ],
        [
          "SELECT a.id AS cnt FROM qv a CROSS JOIN LATERAL (SELECT count(*) AS cnt FROM qv b WHERE b.k = a.id) s ORDER BY 1 LIMIT 1",
          [],
        ],
        [
          'SELECT a.id AS "b.v" FROM qv a CROSS JOIN LATERAL (SELECT count(*) AS "b.v" FROM qv b WHERE b.k = a.id) s ORDER BY "b.v" LIMIT 1',
          [],
        ],
        [
          "SELECT a.id AS cnt FROM qv a CROSS JOIN LATERAL (SELECT count(*) AS cnt FROM qv b WHERE b.k = a.id) s ORDER BY s.cnt LIMIT 1",
          [],
        ],
        [
          'SELECT a.id, s.cnt FROM qv a CROSS JOIN LATERAL (SELECT count(*) AS cnt FROM qv b WHERE b.k = a."id") s ORDER BY a.id',
          [],
        ],
        [
          'SELECT a.id, s.cnt FROM qv a CROSS JOIN LATERAL (SELECT count(*) AS cnt FROM qv b WHERE b.k = "a".id) s ORDER BY a.id',
          [],
        ],
        ["SELECT s AS x, s::varchar AS x FROM qt ORDER BY x", []],
        ["SELECT t AS x, t::text AS x FROM qt ORDER BY x", []],
        ["SELECT t AS x, t::varchar AS x FROM qt ORDER BY x", []],
        ["SELECT v AS x, v::integer AS x FROM (SELECT v FROM qv) q ORDER BY x", []],
        ["SELECT v AS x, v::integer AS x FROM qv a(id, k, v) ORDER BY x", []],
        ["SELECT v + 1 AS x, (v + 1)::integer AS x FROM qv ORDER BY x", []],
        ["SELECT v::bigint AS x, v::bigint::bigint AS x FROM qv ORDER BY x", []],
        ["SELECT -0 AS x, 0 AS x ORDER BY x", []],
        ["SELECT -(-1) AS x, 1 AS x ORDER BY x", []],
        ["SELECT -(-(-1)) AS x, -1 AS x ORDER BY x", []],
        ["SELECT -(-1::integer) AS x, 1 AS x ORDER BY x", []],
        [
          'SELECT a.id, (SELECT count(*) FROM qv b WHERE b.k = a."id") FROM (SELECT * FROM qv) a ORDER BY a.id',
          [],
        ],
        [
          'SELECT a.id FROM (SELECT * FROM qv) a WHERE EXISTS (SELECT 1 FROM qv b WHERE b.k = a."id") ORDER BY a.id',
          [],
        ],
        [
          'SELECT a.id, (SELECT count(*) FROM (SELECT * FROM qv) b WHERE b."k" = a.id) FROM qv a ORDER BY a.id',
          [],
        ],
        [
          'SELECT a.id FROM qv a WHERE EXISTS (SELECT 1 FROM (SELECT * FROM qv) b WHERE b."k" = a.id) ORDER BY a.id',
          [],
        ],
        [
          "SELECT 'abc'::varchar(3) || 'abc'::varchar(3) AS x, ('abc'::varchar(3) || 'abc'::varchar(3))::varchar(3) AS x ORDER BY x",
          [],
        ],
        [
          "SELECT 'abc'::varchar(3) || 'abc'::varchar(3) AS x, ('abc'::varchar(3) || 'abc'::varchar(3))::text AS x ORDER BY x",
          [],
        ],
        ["SELECT 16777216::real + 1 AS x, (16777216::real + 1)::real AS x ORDER BY x", []],
        [
          "SELECT 16777216::real + 1 AS x, (16777216::real + 1)::double precision AS x ORDER BY x",
          [],
        ],
        [
          "SELECT 16777216::real + 1::real AS x, (16777216::real + 1::real)::real AS x ORDER BY x",
          [],
        ],
        ["SELECT avg(id) OVER () AS x, (avg(id) OVER ())::integer AS x FROM qv ORDER BY x", []],
        ["SELECT sum(v) OVER () AS x, (sum(v) OVER ())::integer AS x FROM qv ORDER BY x", []],
        ["SELECT sum(v) OVER () AS x, (sum(v) OVER ())::bigint AS x FROM qv ORDER BY x", []],
        ["SELECT count(*) AS x, count(*)::bigint AS x FROM qv ORDER BY x", []],
        ["SELECT sum(v) AS x, sum(v)::bigint AS x FROM qv ORDER BY x", []],
        [
          "SELECT v AS x, v::integer AS x FROM (SELECT v FROM qv UNION ALL SELECT v FROM qv) q ORDER BY x",
          [],
        ],
        ["SELECT id::text AS x, id::varchar AS x FROM qt ORDER BY x", []],
        ["SELECT 1::text AS x, 1::character varying AS x ORDER BY x", []],
        ["SELECT 1::varchar AS x, 1::character varying AS x ORDER BY x", []],
        ["SELECT (1 = 1) AS x, (1 = 1)::boolean AS x ORDER BY x", []],
        [
          "SELECT * FROM (SELECT 42, 1 AS expression UNION ALL SELECT 43, 0) t ORDER BY expression LIMIT 1",
          [],
        ],
        [
          "SELECT * FROM (SELECT 42, 1 AS expression UNION ALL SELECT 43, 0) t ORDER BY t.expression LIMIT 1",
          [],
        ],
        ["SELECT 42, 1 AS expression UNION ALL SELECT 43, 0 ORDER BY expression", []],
        ["SELECT 1 AS x, 1 AS x UNION ALL SELECT 3, 4 ORDER BY x", []],
        ["SELECT * FROM (SELECT 42, 1 AS expression) sub ORDER BY expression", []],
        ['SELECT b.id AS "b.v", b.v AS other FROM qv b ORDER BY "b.v"', []],
        ['SELECT b.id AS "b.v", b.v AS other FROM qv b ORDER BY b.v', []],
        ['SELECT b.id AS "b.v" FROM qv b ORDER BY 1', []],
        [
          'SELECT s.* FROM qv a CROSS JOIN LATERAL (SELECT b.id AS "b.v" FROM qv b WHERE b.k = a.id ORDER BY b.v LIMIT 1) s',
          [],
        ],
        [
          'SELECT s.* FROM qv a CROSS JOIN LATERAL (SELECT b.id AS "b.v" FROM qv b WHERE b.k = a.id ORDER BY b.v LIMIT $1) s',
          [1],
        ],
        [
          'SELECT s.* FROM qv a CROSS JOIN LATERAL (SELECT b.id AS "b.v" FROM qv b WHERE b.k = a.id ORDER BY "b.v" LIMIT $1) s',
          [1],
        ],
        [
          'SELECT s.* FROM qv a CROSS JOIN LATERAL (SELECT b.id AS "b.v" FROM qv b WHERE b.k = a.id ORDER BY 1 LIMIT $1) s',
          [1],
        ],
        [
          'SELECT s.* FROM qv a CROSS JOIN LATERAL (SELECT b.id AS "b.v", b.v AS other FROM qv b WHERE b.k = a.id ORDER BY "b.v" LIMIT $1) s',
          [1],
        ],
        [
          'SELECT s.* FROM qv a CROSS JOIN LATERAL (SELECT b.id AS "b.v", b.v AS other FROM qv b WHERE b.k = a.id ORDER BY 1 LIMIT $1) s',
          [1],
        ],
        [
          'SELECT s.* FROM qv a CROSS JOIN LATERAL (SELECT b.id AS "b.v", b.v AS other FROM qv b WHERE b.k = a.id ORDER BY b.v LIMIT $1) s',
          [1],
        ],
        [
          'SELECT s.* FROM qv a CROSS JOIN LATERAL (SELECT b.id AS "b.v", b.v AS other FROM qv b WHERE b.k = a.id ORDER BY "b.v" LIMIT 1) s',
          [],
        ],
        [
          'SELECT s.* FROM qv a CROSS JOIN LATERAL (SELECT b.id AS expression, 42 FROM qv b WHERE b.k = a.id ORDER BY "expression" DESC LIMIT 1) s',
          [],
        ],
        // Duplicate wildcard output ambiguity vs USING/NATURAL merging
        ['SELECT a."id" FROM (SELECT * FROM qv b JOIN qt t ON b.k = t.id) a ORDER BY 1', []],
        ['SELECT a."id" FROM (SELECT b.*, t.* FROM qv b JOIN qt t USING (id)) a ORDER BY 1', []],
        ['SELECT a."id" FROM (SELECT * FROM qv b JOIN qt t USING (id)) a ORDER BY 1', []],
        ['SELECT a."k" FROM (SELECT * FROM qv b JOIN qt t USING (id)) a ORDER BY 1', []],
        ['SELECT a."s" FROM (SELECT * FROM qv b JOIN qt t USING (id)) a ORDER BY 1', []],
        ['SELECT "id" FROM qv b JOIN qt t USING (id) ORDER BY 1', []],
        ['SELECT a."id" FROM (SELECT * FROM qv b NATURAL JOIN qt t) a ORDER BY 1', []],
        ['SELECT a."id" FROM (SELECT id, id FROM qv) a ORDER BY 1', []],
        [
          'SELECT (SELECT b."id" FROM qv c LIMIT 1) FROM (SELECT * FROM qv x JOIN qt y ON x.k = y.id) b',
          [],
        ],
        [
          'SELECT (SELECT b."id" FROM qv c LIMIT 1) FROM (SELECT * FROM qv x JOIN qt y USING (id)) b',
          [],
        ],
        // Authoritative lowerer type equivalence for NTILE, MIN/MAX, value windows, UNION, binary ops, CASE/COALESCE/NULLIF, subqueries, and error precedence
        [
          "SELECT ntile(2) OVER (ORDER BY id) AS x, (ntile(2) OVER (ORDER BY id))::integer AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT ntile(2) OVER (ORDER BY id) AS x, (ntile(2) OVER (ORDER BY id))::bigint AS x FROM qv ORDER BY x",
          [],
        ],
        ["SELECT min(t) AS x, min(t)::varchar AS x FROM qt ORDER BY x", []],
        ["SELECT min(t) AS x, min(t)::text AS x FROM qt ORDER BY x", []],
        ["SELECT max(t) AS x, max(t)::varchar AS x FROM qt ORDER BY x", []],
        ["SELECT max(t) AS x, max(t)::text AS x FROM qt ORDER BY x", []],
        [
          "SELECT min(v::numeric(4,1)) AS x, min(v::numeric(4,1))::numeric(4,1) AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT min(v::numeric(4,1)) AS x, min(v::numeric(4,1))::numeric AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT first_value(v::numeric(4,1)) OVER (ORDER BY id) AS x, (first_value(v::numeric(4,1)) OVER (ORDER BY id))::numeric(4,1) AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT first_value(v::numeric(4,1)) OVER (ORDER BY id) AS x, (first_value(v::numeric(4,1)) OVER (ORDER BY id))::numeric AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT first_value(t) OVER (ORDER BY id) AS x, (first_value(t) OVER (ORDER BY id))::varchar AS x FROM qt ORDER BY x",
          [],
        ],
        [
          "SELECT first_value(t) OVER (ORDER BY id) AS x, (first_value(t) OVER (ORDER BY id))::text AS x FROM qt ORDER BY x",
          [],
        ],
        [
          "SELECT lag(v::numeric(4,1)) OVER (ORDER BY id) AS x, (lag(v::numeric(4,1)) OVER (ORDER BY id))::numeric AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT lag(v::numeric(4,1)) OVER (ORDER BY id) AS x, (lag(v::numeric(4,1)) OVER (ORDER BY id))::numeric(4,1) AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT lead(t) OVER (ORDER BY id) AS x, (lead(t) OVER (ORDER BY id))::varchar AS x FROM qt ORDER BY x",
          [],
        ],
        [
          "SELECT lead(t) OVER (ORDER BY id) AS x, (lead(t) OVER (ORDER BY id))::text AS x FROM qt ORDER BY x",
          [],
        ],
        [
          "SELECT v AS x, v::bigint AS x FROM (SELECT v FROM qv UNION ALL SELECT v::bigint FROM qv) q ORDER BY x",
          [],
        ],
        [
          "SELECT v AS x, v::bigint AS x FROM (SELECT v::bigint AS v FROM qv UNION ALL SELECT v FROM qv) q ORDER BY x",
          [],
        ],
        [
          "SELECT v AS x, v::integer AS x FROM (SELECT v FROM qv UNION ALL SELECT NULL) q ORDER BY x",
          [],
        ],
        [
          "SELECT t AS x, t::varchar AS x FROM (SELECT t FROM qt UNION ALL SELECT s FROM qt) q ORDER BY x",
          [],
        ],
        [
          "SELECT t AS x, t::text AS x FROM (SELECT t FROM qt UNION ALL SELECT s FROM qt) q ORDER BY x",
          [],
        ],
        [
          "SELECT s AS x, s::text AS x FROM (SELECT s FROM qt UNION ALL SELECT t FROM qt) q ORDER BY x",
          [],
        ],
        [
          "SELECT s AS x, s::varchar AS x FROM (SELECT s FROM qt UNION ALL SELECT t FROM qt) q ORDER BY x",
          [],
        ],
        [
          "SELECT '2025-01-01'::date - '2024-01-01'::date AS x, ('2025-01-01'::date - '2024-01-01'::date)::integer AS x ORDER BY x",
          [],
        ],
        ["SELECT v + NULL AS x, (v + NULL)::integer AS x FROM qv ORDER BY x", []],
        ["SELECT v + '1' AS x, (v + '1')::integer AS x FROM qv ORDER BY x", []],
        ["SELECT v AS x, v::int AS x FROM (SELECT v FROM qv) a(z) ORDER BY x", []],
        ["SELECT COALESCE(t, s) AS x, COALESCE(t, s)::varchar AS x FROM qt ORDER BY x", []],
        ["SELECT COALESCE(t, s) AS x, COALESCE(t, s)::text AS x FROM qt ORDER BY x", []],
        ["SELECT COALESCE(s, t) AS x, COALESCE(s, t)::text AS x FROM qt ORDER BY x", []],
        ["SELECT COALESCE(s, t) AS x, COALESCE(s, t)::varchar AS x FROM qt ORDER BY x", []],
        [
          "SELECT (CASE WHEN true THEN t ELSE s END) AS x, (CASE WHEN true THEN t ELSE s END)::text AS x FROM qt ORDER BY x",
          [],
        ],
        [
          "SELECT (CASE WHEN true THEN t ELSE s END) AS x, (CASE WHEN true THEN t ELSE s END)::varchar AS x FROM qt ORDER BY x",
          [],
        ],
        [
          "SELECT (CASE WHEN true THEN s ELSE t END) AS x, (CASE WHEN true THEN s ELSE t END)::varchar AS x FROM qt ORDER BY x",
          [],
        ],
        [
          "SELECT (CASE WHEN true THEN s ELSE t END) AS x, (CASE WHEN true THEN s ELSE t END)::text AS x FROM qt ORDER BY x",
          [],
        ],
        ["SELECT NULLIF(t, 'z') AS x, NULLIF(t, 'z')::text AS x FROM qt ORDER BY x", []],
        ["SELECT NULLIF(t, 'z') AS x, NULLIF(t, 'z')::varchar AS x FROM qt ORDER BY x", []],
        [
          "SELECT (SELECT t FROM qt LIMIT 1) AS x, (SELECT t FROM qt LIMIT 1)::varchar AS x ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT t FROM qt LIMIT 1) AS x, (SELECT t FROM qt LIMIT 1)::text AS x ORDER BY x",
          [],
        ],
        ["SELECT (1::text)::varchar AS x, 1::varchar AS x ORDER BY x", []],
        ["SELECT s::varchar::text AS x, s AS x FROM qt ORDER BY x", []],
        ["SELECT t::text::varchar AS x, t AS x FROM qt ORDER BY x", []],
        ["SELECT (1 + 0)::bigint AS x, 1::bigint AS x ORDER BY x", []],
        ["SELECT (1 + 0)::integer AS x, 1::integer AS x ORDER BY x", []],
        ["SELECT (1 + 0)::integer AS x, 1 + 0 AS x ORDER BY x", []],
        ["SELECT -1::bigint AS x, (-1)::bigint AS x ORDER BY x", []],
        ["SELECT -(1::bigint) AS x, -1::bigint AS x ORDER BY x", []],
        ["SELECT NULL AS x, NULL::text AS x ORDER BY x", []],
        ["SELECT NULL AS x, NULL::integer AS x ORDER BY x", []],
        ["SELECT 'a' AS x, 'a'::text AS x ORDER BY x", []],
        ["SELECT 'a' AS x, 'a'::varchar AS x ORDER BY x", []],
        ["SELECT '1'::varchar AS x, 1::varchar AS x ORDER BY x", []],
        ["SELECT NULL::varchar AS x, ''::varchar AS x ORDER BY x", []],
        ["SELECT min(v) AS x, min(qv.v) AS x FROM qv ORDER BY x", []],
        ["SELECT min(v) AS x, min(v + 0) AS x FROM qv ORDER BY x", []],
        ["SELECT t AS x, t::varchar AS x FROM qt GROUP BY t ORDER BY x", []],
        ["SELECT t AS x, t::text AS x FROM qt GROUP BY t ORDER BY x", []],
        // Nested USING / NATURAL column order, self-join qualified wildcards, correlated subqueries, select_common_typmod, NULLIF typmods, folded literal casts, and left-to-right ORDER BY error precedence
        [
          'SELECT a."k", a."id" FROM (SELECT * FROM (SELECT * FROM qv JOIN uu USING (k)) x) a ORDER BY 2',
          [],
        ],
        [
          'SELECT a."k" FROM (SELECT * FROM (SELECT * FROM qv JOIN uu USING (k)) x) a ORDER BY 1',
          [],
        ],
        ['SELECT a."k" FROM (SELECT * FROM (SELECT * FROM qv NATURAL JOIN uu) x) a ORDER BY 1', []],
        [
          'SELECT "k" FROM (SELECT * FROM (SELECT * FROM qv b JOIN uu t USING (k)) xx) a ORDER BY 1',
          [],
        ],
        [
          'SELECT "k" FROM (SELECT * FROM (SELECT * FROM qv b NATURAL JOIN uu t) xx) a ORDER BY 1',
          [],
        ],
        ['SELECT a."id" FROM (SELECT qv.* FROM qv JOIN qv t ON qv.k = t.id) a ORDER BY 1', []],
        ['SELECT a."id" FROM (SELECT qv.* FROM qv JOIN qv t USING (id)) a ORDER BY 1', []],
        ['SELECT a."id" FROM (SELECT t.* FROM qv JOIN qv t USING (id)) a ORDER BY 1', []],
        [
          "SELECT (SELECT b.v FROM qv b WHERE b.id = qv.id) AS x, (SELECT b.v FROM qv b WHERE b.id = qv.id) AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT b.v FROM qv b WHERE b.id = qv.id) AS x, (SELECT b.v FROM qv b WHERE b.id = qv.id)::integer AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT b.v FROM qv b WHERE b.id = qv.id) AS x, (SELECT b.v FROM qv b WHERE b.id = qv.id)::bigint AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT b.v FROM qv b WHERE b.id = qv.id) AS x, (SELECT b.k FROM qv b WHERE b.id = qv.id) AS x FROM qv ORDER BY x",
          [],
        ],
        ["SELECT EXISTS(SELECT 1 FROM qv) AS x, EXISTS(SELECT 1 FROM qv) AS x ORDER BY x", []],
        [
          "SELECT EXISTS(SELECT 1 FROM qv) AS x, EXISTS(SELECT 1 FROM qv) AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT count(*) FROM qt WHERE qt.id = qv.id) AS x, (SELECT count(*) FROM qt WHERE qt.id = qv.id) AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT count(*) FROM qt WHERE qt.id = qv.id) AS x, (SELECT count(*) FROM qt WHERE qt.id = qv.id)::bigint AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT count(*) FROM qt WHERE qt.id = qv.id) AS x, (SELECT count(*) FROM qt WHERE qt.id = qv.id)::integer AS x FROM qv ORDER BY x",
          [],
        ],
        [
          "SELECT (id IN (SELECT id FROM qv)) AS x, (id IN (SELECT id FROM qv)) AS x FROM qv ORDER BY x",
          [],
        ],
        ["SELECT coalesce(d, NULL) AS x, coalesce(d, NULL)::numeric AS x FROM uu ORDER BY x", []],
        [
          "SELECT coalesce(d, NULL) AS x, coalesce(d, NULL)::numeric(4,1) AS x FROM uu ORDER BY x",
          [],
        ],
        ["SELECT coalesce(d, d) AS x, coalesce(d, d)::numeric(4,1) AS x FROM uu ORDER BY x", []],
        ["SELECT coalesce(d, d) AS x, coalesce(d, d)::numeric AS x FROM uu ORDER BY x", []],
        [
          "SELECT coalesce(name, NULL) AS x, coalesce(name, NULL)::varchar AS x FROM uu ORDER BY x",
          [],
        ],
        [
          "SELECT coalesce(name, NULL) AS x, coalesce(name, NULL)::varchar(4) AS x FROM uu ORDER BY x",
          [],
        ],
        [
          "SELECT CASE WHEN n > 0 THEN name END AS x, (CASE WHEN n > 0 THEN name END)::varchar AS x FROM uu ORDER BY x",
          [],
        ],
        [
          "SELECT CASE WHEN n > 0 THEN name END AS x, (CASE WHEN n > 0 THEN name END)::varchar(4) AS x FROM uu ORDER BY x",
          [],
        ],
        [
          "SELECT CASE WHEN n > 0 THEN name ELSE name END AS x, (CASE WHEN n > 0 THEN name ELSE name END)::varchar(4) AS x FROM uu ORDER BY x",
          [],
        ],
        [
          "SELECT CASE WHEN n > 0 THEN name ELSE name END AS x, (CASE WHEN n > 0 THEN name ELSE name END)::varchar AS x FROM uu ORDER BY x",
          [],
        ],
        [
          "SELECT CASE WHEN 1 = 1 THEN d END AS x, (CASE WHEN 1 = 1 THEN d END)::numeric AS x FROM uu ORDER BY x",
          [],
        ],
        [
          "SELECT CASE WHEN 1 = 1 THEN d END AS x, (CASE WHEN 1 = 1 THEN d END)::numeric(4,1) AS x FROM uu ORDER BY x",
          [],
        ],
        [
          "SELECT CASE WHEN 1 = 1 THEN d ELSE d END AS x, (CASE WHEN 1 = 1 THEN d ELSE d END)::numeric(4,1) AS x FROM uu ORDER BY x",
          [],
        ],
        [
          "SELECT CASE WHEN 1 = 1 THEN d ELSE d END AS x, (CASE WHEN 1 = 1 THEN d ELSE d END)::numeric AS x FROM uu ORDER BY x",
          [],
        ],
        ["SELECT nullif(d, d) AS x, nullif(d, d)::numeric(4,1) AS x FROM uu ORDER BY x", []],
        ["SELECT nullif(d, d) AS x, nullif(d, d)::numeric AS x FROM uu ORDER BY x", []],
        ["SELECT nullif(d, 0) AS x, nullif(d, 0)::numeric(4,1) AS x FROM uu ORDER BY x", []],
        ["SELECT nullif(d, 0) AS x, nullif(d, 0)::numeric AS x FROM uu ORDER BY x", []],
        ["SELECT nullif(name, name) AS x, nullif(name, name)::text AS x FROM uu ORDER BY x", []],
        [
          "SELECT nullif(name, name) AS x, nullif(name, name)::varchar(4) AS x FROM uu ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::numeric AS x FROM (SELECT d AS a FROM uu UNION ALL SELECT NULL) z ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::numeric(4,1) AS x FROM (SELECT d AS a FROM uu UNION ALL SELECT NULL) z ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::numeric AS x FROM (SELECT d AS a FROM uu UNION ALL SELECT d::numeric FROM uu) z ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::numeric(4,1) AS x FROM (SELECT d AS a FROM uu UNION ALL SELECT d::numeric FROM uu) z ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::numeric AS x FROM (SELECT d AS a FROM uu UNION ALL SELECT d::numeric(5,1) FROM uu) z ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::numeric(4,1) AS x FROM (SELECT d AS a FROM uu UNION ALL SELECT d::numeric(5,1) FROM uu) z ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::numeric(4,1) AS x FROM (SELECT d AS a FROM uu UNION ALL SELECT d FROM uu) z ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::numeric AS x FROM (SELECT d AS a FROM uu UNION ALL SELECT d FROM uu) z ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::varchar AS x FROM (SELECT name AS a FROM uu UNION ALL SELECT NULL FROM uu) z ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::varchar(4) AS x FROM (SELECT name AS a FROM uu UNION ALL SELECT NULL FROM uu) z ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::varchar AS x FROM (SELECT name AS a FROM uu UNION ALL SELECT name::varchar FROM uu) z ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::varchar(4) AS x FROM (SELECT name AS a FROM uu UNION ALL SELECT name::varchar FROM uu) z ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::varchar AS x FROM (SELECT name AS a FROM uu UNION ALL SELECT name::text FROM uu) z ORDER BY x",
          [],
        ],
        [
          "SELECT a AS x, a::varchar(4) AS x FROM (SELECT name AS a FROM uu UNION ALL SELECT name::text FROM uu) z ORDER BY x",
          [],
        ],
        ["SELECT 1::bigint AS x, '1'::bigint AS x ORDER BY x", []],
        ["SELECT 1::numeric AS x, '1'::numeric AS x ORDER BY x", []],
        ["SELECT v AS x, id AS x FROM qv ORDER BY x, missing", []],
        ["SELECT v AS x, id AS x FROM qv ORDER BY missing, x", []],
        // Semantic subquery ORDER BY equivalence (qualified refs, redundant/non-redundant casts, varchar vs text, resname FigureColname)
        [
          "SELECT (SELECT v FROM qv LIMIT 1) AS x, (SELECT qv.v FROM qv LIMIT 1) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT EXISTS(SELECT v FROM qv) AS x, EXISTS(SELECT qv.v FROM qv) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT o.id IN (SELECT v FROM qv) AS x, o.id IN (SELECT qv.v FROM qv) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT o.id = ANY (SELECT v FROM qv) AS x, o.id = ANY (SELECT qv.v FROM qv) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT v FROM qv WHERE qv.id = o.id LIMIT 1) AS x, (SELECT qv.v FROM qv WHERE qv.id = o.id LIMIT 1) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT EXISTS(SELECT v FROM qv WHERE qv.id = o.id) AS x, EXISTS(SELECT qv.v FROM qv WHERE qv.id = o.id) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT o.id IN (SELECT v FROM qv WHERE qv.id = o.id) AS x, o.id IN (SELECT qv.v FROM qv WHERE qv.id = o.id) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT o.id = ANY (SELECT v FROM qv WHERE qv.id = o.id) AS x, o.id = ANY (SELECT qv.v FROM qv WHERE qv.id = o.id) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT v FROM qv LIMIT 1) AS x, (SELECT v::int FROM qv LIMIT 1) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT EXISTS(SELECT v FROM qv) AS x, EXISTS(SELECT v::int FROM qv) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT o.id IN (SELECT v FROM qv) AS x, o.id IN (SELECT v::int FROM qv) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT v FROM qv WHERE qv.id = o.id LIMIT 1) AS x, (SELECT v::int FROM qv WHERE qv.id = o.id LIMIT 1) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT EXISTS(SELECT v FROM qv WHERE qv.id = o.id) AS x, EXISTS(SELECT v::int FROM qv WHERE qv.id = o.id) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT o.id IN (SELECT v FROM qv WHERE qv.id = o.id) AS x, o.id IN (SELECT v::int FROM qv WHERE qv.id = o.id) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT v FROM qv LIMIT 1) AS x, (SELECT v::bigint FROM qv LIMIT 1) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT EXISTS(SELECT v FROM qv WHERE qv.id = o.id) AS x, EXISTS(SELECT v::bigint FROM qv WHERE qv.id = o.id) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT o.id IN (SELECT v FROM qv WHERE qv.id = o.id) AS x, o.id IN (SELECT v::bigint FROM qv WHERE qv.id = o.id) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT '1'::varchar FROM qv LIMIT 1) AS x, (SELECT '1'::text FROM qv LIMIT 1) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT EXISTS(SELECT '1'::varchar FROM qv WHERE qv.id = o.id) AS x, EXISTS(SELECT '1'::text FROM qv WHERE qv.id = o.id) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT NULL::varchar FROM qv LIMIT 1) AS x, (SELECT NULL::text FROM qv LIMIT 1) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT 1 FROM qv LIMIT 1) AS x, (SELECT 1::integer FROM qv LIMIT 1) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT 1 AS a FROM qv LIMIT 1) AS x, (SELECT 1::integer AS a FROM qv LIMIT 1) AS x FROM qv o ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT v AS a FROM qv LIMIT 1) AS x, (SELECT v AS b FROM qv LIMIT 1) AS x FROM qv o ORDER BY x",
          [],
        ],
        // Aggregate subqueries, source-alias distinction, and WHERE operand order inside subqueries
        ["SELECT (SELECT min(v) FROM qv) AS x, (SELECT min(v) FROM qv) AS x ORDER BY x", []],
        ["SELECT (SELECT min(v) FROM qv) AS x, (SELECT min(qv.v) FROM qv) AS x ORDER BY x", []],
        [
          "SELECT (SELECT max(t) FROM qt) AS x, (SELECT max(t) FROM qt) AS x FROM qv ORDER BY x",
          [],
        ],
        ["SELECT (SELECT count(*) FROM qv) AS x, (SELECT count(*) FROM qv) AS x ORDER BY x", []],
        ["SELECT (SELECT count(v) FROM qv) AS x, (SELECT count(v) FROM qv) AS x ORDER BY x", []],
        [
          "SELECT (SELECT min(v) + 1 FROM qv) AS x, (SELECT min(qv.v) + 1 FROM qv) AS x ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT min(v) FROM qv GROUP BY k LIMIT 1) AS x, (SELECT min(qv.v) FROM qv GROUP BY qv.k LIMIT 1) AS x ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT min(v) FROM qv HAVING count(*) > 0) AS x, (SELECT min(qv.v) FROM qv HAVING count(*) > 0) AS x ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT min(v) FROM qv HAVING min(v) > 0) AS x, (SELECT min(qv.v) FROM qv HAVING min(qv.v) > 0) AS x ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT sum(v) FILTER (WHERE id > 0) FROM qv) AS x, (SELECT sum(qv.v) FILTER (WHERE qv.id > 0) FROM qv) AS x ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT v FROM qv a LIMIT 1) AS x, (SELECT v FROM qv b LIMIT 1) AS x ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT v FROM qv WHERE id = 1) AS x, (SELECT v FROM qv b WHERE id = 1) AS x ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT v FROM qv WHERE id = 1) AS x, (SELECT v FROM qv WHERE id = 1) AS x ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT v FROM qv WHERE id = 1) AS x, (SELECT qv.v FROM qv WHERE qv.id = 1) AS x ORDER BY x",
          [],
        ],
        [
          "SELECT (SELECT v FROM qv WHERE id = 1) AS x, (SELECT v FROM qv WHERE 1 = id) AS x ORDER BY x",
          [],
        ],
      ];
      for (const [sql, params] of orderAliasDiffCases) {
        let pgErr: string | null = null;
        let pgTuples: unknown[][] = [];
        try {
          const r = await pg.query(sql, [...params], { rowMode: "array" });
          pgTuples = r.rows as unknown[][];
        } catch (error) {
          pgErr = (error as { code?: string }).code ?? "ERR";
        }
        let minnowErr: string | null = null;
        let minnowTuples: unknown[][] = [];
        try {
          const r = await db.execute(sql, [...params]);
          minnowTuples = Array.from({ length: r.rowCount }, (_, row) =>
            Array.from({ length: r.columns.length }, (_, col) => {
              const cell = resultCell(r, row, col);
              return typeof cell === "bigint" ? Number(cell) : cell;
            }),
          );
        } catch (error) {
          minnowErr = (error as { sqlState?: string }).sqlState ?? "ERR";
        }
        expect(minnowErr, `SQLSTATE mismatch for ${sql}`).toBe(pgErr);
        if (pgErr === null) {
          expect(minnowTuples, `Rows mismatch for ${sql}`).toEqual(pgTuples);
        }
      }
      expect(await executeObjects(db, "SELECT length(pat)::int AS n FROM pat_u")).toEqual([
        { n: 2 },
      ]);
      let directLikeCode: string | null = null;
      try {
        await db.execute("SELECT a.v FROM pat_u a WHERE a.v LIKE a.pat");
      } catch (error) {
        directLikeCode = (error as { sqlState?: string }).sqlState ?? "ERR";
      }
      expect(directLikeCode).toBe("22025");

      // Nested subqueries (DELETE/UPDATE/IN/NOT IN/EXISTS/derived), mixed correlation key types
      // (float8 vs int8), non-trivial ON/WHERE predicates, outer LIMIT/GROUP BY/multi-join,
      // volatile/arithmetic/complex inner blocks, and global aggregates with LIMIT/OFFSET must
      // refuse cleanly with 0A000 and leave w, mix_u, and seq completely intact.
      const unsupportedLateral: ReadonlyArray<
        readonly [string, ReadonlyArray<number | string | boolean | null>]
      > = [
        [
          "SELECT s.id FROM mix_t CROSS JOIN LATERAL (SELECT id FROM mix_u WHERE mix_u.k = mix_t.k ORDER BY id LIMIT $1) s",
          [1],
        ],
        [
          "SELECT s.id FROM mix_t CROSS JOIN LATERAL (SELECT id FROM mix_u WHERE mix_u.k = mix_t.k ORDER BY id LIMIT 1) s",
          [],
        ],
        [
          "DELETE FROM mix_u WHERE id IN (SELECT s.id FROM mix_t CROSS JOIN LATERAL (SELECT id FROM mix_u WHERE mix_u.k = mix_t.k ORDER BY id LIMIT $1) s) RETURNING id",
          [1],
        ],
        [
          "DELETE FROM mix_u WHERE id IN (SELECT s.id FROM mix_t CROSS JOIN LATERAL (SELECT id FROM mix_u WHERE mix_u.k = mix_t.k ORDER BY id LIMIT 1) s) RETURNING id",
          [],
        ],
        [
          "SELECT s.x FROM t a CROSS JOIN LATERAL (SELECT b.x FROM v_seq b WHERE b.id = a.id LIMIT $1) s",
          [0],
        ],
        [
          "SELECT s.x FROM t a CROSS JOIN LATERAL (SELECT b.x FROM v_seq b WHERE b.id = a.id LIMIT 0) s",
          [],
        ],
        [
          "SELECT s.x FROM t a CROSS JOIN LATERAL (SELECT b.x FROM v_div b WHERE b.id = a.id LIMIT $1) s",
          [0],
        ],
        [
          "SELECT s.* FROM t a CROSS JOIN LATERAL (SELECT b.x FROM v_div b WHERE b.id = a.id ORDER BY b.id LIMIT 0) s",
          [],
        ],
        [
          "SELECT s.v FROM t a CROSS JOIN LATERAL (SELECT b.* FROM t b WHERE b.id = a.id ORDER BY b.id LIMIT $1) s(v, id) WHERE a.id = 1",
          [1],
        ],
        [
          "SELECT a.id, s.id FROM t a CROSS JOIN LATERAL (SELECT b.id FROM t b WHERE b.id = a.id LIMIT $1) s ORDER BY id",
          [1],
        ],
        [
          'SELECT s.*, 42 FROM t a CROSS JOIN LATERAL (SELECT b.id FROM t b WHERE b.id = a.id LIMIT $1) s ORDER BY "?column?", a.id',
          [1],
        ],
        [
          "SELECT a.id, 42 FROM t a CROSS JOIN LATERAL (SELECT b.id AS expression FROM t b WHERE b.id = a.id LIMIT $1) s ORDER BY expression DESC, a.id",
          [1],
        ],
        [
          'SELECT a.id, 42 FROM t a CROSS JOIN LATERAL (SELECT b.id AS expression FROM t b WHERE b.id = a.id LIMIT $1) s ORDER BY "?column?", a.id',
          [1],
        ],
        [
          "SELECT s.id FROM t a CROSS JOIN LATERAL (SELECT b.id, 42 FROM t b WHERE b.id = a.id ORDER BY expression, b.id LIMIT $1) s",
          [1],
        ],
        [
          "SELECT s.expression FROM t a CROSS JOIN LATERAL (SELECT 42 FROM t b WHERE b.id = a.id LIMIT $1) s",
          [1],
        ],
        [
          'SELECT s."?column?" FROM t a CROSS JOIN LATERAL (SELECT 42 FROM t b WHERE b.id = a.id LIMIT $1) s',
          [1],
        ],
        [
          "SELECT s.expression FROM t a CROSS JOIN LATERAL (SELECT 42, b.v AS expression FROM t b WHERE b.id = a.id LIMIT 1) s",
          [],
        ],
        [
          "SELECT s.expression FROM t a CROSS JOIN LATERAL (SELECT 42, b.v AS expression FROM t b WHERE b.id = a.id ORDER BY b.id LIMIT 1) s",
          [],
        ],
        [
          'SELECT s."?column?" FROM t a CROSS JOIN LATERAL (SELECT b.v AS "?column?", 42 FROM t b WHERE b.id = a.id LIMIT $1) s',
          [1],
        ],
        [
          'SELECT s."?column?" FROM t a CROSS JOIN LATERAL (SELECT b.v AS "?column?", 42 FROM t b WHERE b.id = a.id ORDER BY b.id LIMIT $1) s',
          [1],
        ],
        [
          "SELECT s.expression FROM t a CROSS JOIN LATERAL (SELECT b.v AS expression, 42 FROM t b WHERE b.id = a.id LIMIT $1) s",
          [1],
        ],
        [
          "SELECT s.v FROM t a CROSS JOIN LATERAL (SELECT b.id AS v, b.v FROM t b WHERE b.id = a.id LIMIT $1) s",
          [1],
        ],
        [
          "SELECT s.v FROM t a CROSS JOIN LATERAL (SELECT b.id AS v, b.* FROM t b WHERE b.id = a.id LIMIT $1) s",
          [1],
        ],
        [
          "SELECT s.v FROM t a CROSS JOIN LATERAL (SELECT b.id, b.v FROM t b WHERE b.id = a.id ORDER BY b.id LIMIT $1) s(v, id) WHERE a.id = 1",
          [1],
        ],
        [
          "SELECT s.v FROM t a CROSS JOIN LATERAL (SELECT b.id, b.v FROM t b WHERE b.id = a.id ORDER BY 1 LIMIT 1) s(v, id) WHERE a.id = 1",
          [],
        ],
        [
          "SELECT s.x FROM t a CROSS JOIN LATERAL (SELECT $2 AS x FROM t b WHERE b.id = a.id AND b.id <> $2 LIMIT $1) s",
          [1, 2],
        ],
        [
          "SELECT s.x FROM t a CROSS JOIN LATERAL (SELECT $2 IS NULL AS x FROM t b WHERE b.id = a.id LIMIT $1) s",
          [1, null],
        ],
        [
          "SELECT a.id FROM t a CROSS JOIN LATERAL (SELECT $1 AS x FROM t b WHERE b.id = a.id LIMIT $1) s",
          [1],
        ],
        [
          "SELECT a.id FROM t a CROSS JOIN LATERAL (SELECT b.id FROM t b WHERE b.id = a.id AND b.id <> $1 LIMIT $1) s",
          [2147483648],
        ],
        [
          "INSERT INTO w (id) SELECT a.id FROM t a CROSS JOIN LATERAL (SELECT $1 AS x FROM t b WHERE b.id = a.id LIMIT $1) s RETURNING id",
          [1],
        ],
        [
          "INSERT INTO w (id) SELECT a.id FROM t a CROSS JOIN LATERAL (SELECT b.id FROM t b WHERE b.id = a.id LIMIT $1) s RETURNING id",
          [1],
        ],
        [
          "CREATE TABLE ctas_out AS SELECT a.id FROM t a CROSS JOIN LATERAL (SELECT b.id FROM t b WHERE b.id = a.id LIMIT $1) s",
          [1],
        ],
        [
          "DELETE FROM w WHERE id IN (SELECT t.id FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s) RETURNING id",
          [-1],
        ],
        [
          "DELETE FROM w WHERE FALSE AND id IN (SELECT a.id FROM t a CROSS JOIN LATERAL (SELECT b.id FROM t b WHERE b.id = a.id LIMIT $1) s) RETURNING id",
          [-1],
        ],
        [
          "DELETE FROM w WHERE FALSE AND id IN (SELECT a.id FROM t a CROSS JOIN LATERAL (SELECT b.id FROM t b WHERE b.id = a.id OFFSET $1) s) RETURNING id",
          [-1],
        ],
        [
          "DELETE FROM w WHERE id = 999 AND id NOT IN (SELECT a.id FROM t a CROSS JOIN LATERAL (SELECT b.id FROM t b WHERE b.id = a.id LIMIT $1) s) RETURNING id",
          [-1],
        ],
        [
          "SELECT * FROM (SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s) d WHERE FALSE",
          [-1],
        ],
        [
          "SELECT id FROM w WHERE FALSE AND EXISTS (SELECT 1 FROM t a CROSS JOIN LATERAL (SELECT b.id FROM t b WHERE b.id = a.id LIMIT $1) s)",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ON FALSE",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ON NULL",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ON (t.id IS NULL) IS NULL",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ON CASE WHEN t.id = 1 AND FALSE THEN 1 / 0 = 0 ELSE FALSE END",
          [1],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ON (1 / COALESCE(0, t.id)) IS NULL AND FALSE",
          [1],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ON (t.id = 1 OR 1 / 0 = 0) AND FALSE",
          [1],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ON COALESCE(t.id + NULL, 1) = 2",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s ON TRUE WHERE FALSE AND 1 / 0 = 0",
          [1],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s WHERE t.id = 1 AND t.id = 2",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s WHERE s.x = 100",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s WHERE t.id = $2",
          [-1, null],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s LIMIT 0",
          [-1],
        ],
        [
          "SELECT t.id FROM t CROSS JOIN LATERAL (SELECT COUNT(*) FROM u WHERE u.k = t.id LIMIT $1) s",
          [0],
        ],
        [
          "SELECT t.id, s.n FROM t CROSS JOIN LATERAL (SELECT nextval('seq') AS n FROM u WHERE u.k = t.id ORDER BY u.x LIMIT $1) s",
          [1],
        ],
        [
          "SELECT t.id, s.n FROM t LEFT JOIN LATERAL (SELECT nextval('seq') AS n FROM u WHERE u.k = t.id ORDER BY u.x LIMIT $1) s ON NULL",
          [-1],
        ],
        [
          "SELECT t.id, s.r FROM t CROSS JOIN LATERAL (SELECT 1 / (u.x - 200) AS r FROM u WHERE u.k = t.id ORDER BY u.x LIMIT $1) s",
          [1],
        ],
        [
          "SELECT t.id, s.v FROM t CROSS JOIN LATERAL (SELECT a.v FROM pat_u a WHERE a.k = t.id AND a.v LIKE a.pat ORDER BY a.id LIMIT $1) s",
          [0],
        ],
        [
          "SELECT t.id, s.x FROM t LEFT JOIN LATERAL (SELECT x FROM (SELECT * FROM u ORDER BY x OFFSET $2) a WHERE a.k = t.id ORDER BY x LIMIT $1) s ON TRUE",
          [0, -1],
        ],
        [
          "SELECT t.id, s.c FROM t CROSS JOIN LATERAL (SELECT COUNT(*) AS c FROM u WHERE u.k = t.id LIMIT 0) s",
          [],
        ],
        [
          "SELECT t.id, s.c FROM t CROSS JOIN LATERAL (SELECT COUNT(*) AS c FROM u WHERE u.k = t.id OFFSET 1) s",
          [],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN w CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id AND u.id = w.id ORDER BY x LIMIT $1) s",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t JOIN w ON t.id = w.id AND w.v = 999 CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s",
          [-1],
        ],
        [
          "SELECT t.id, s.x FROM t CROSS JOIN LATERAL (SELECT x FROM u WHERE u.k = t.id ORDER BY x LIMIT $1) s JOIN w ON t.id = w.id AND w.v = 999",
          [-1],
        ],
      ];
      for (const [sql, params] of unsupportedLateral) {
        let code: string | null = null;
        try {
          await db.execute(sql, [...params]);
        } catch (error) {
          code = (error as { sqlState?: string }).sqlState ?? "ERR";
        }
        expect(code, `Expected 0A000 for ${sql}`).toBe("0A000");
      }
      // Verify the refused statements left w, mix_u, and seq completely intact.
      expect(await executeObjects(db, "SELECT id, v FROM w ORDER BY id")).toEqual([
        { id: 1, v: 10 },
        { id: 2, v: 20 },
        { id: 3, v: 30 },
      ]);
      expect(await executeObjects(db, "SELECT id FROM mix_u ORDER BY id")).toEqual([
        { id: 1 },
        { id: 2 },
      ]);
      expect(await executeObjects(db, "SELECT nextval('seq')::int AS n")).toEqual([{ n: 1 }]);
    } finally {
      await db.close();
    }
  }, 60_000);

  it("matches PostgreSQL on duplicate ORDER BY aliases with correlated views, nested correlations, windows, markJoin, and nested derived aliases", async () => {
    const schema = [
      "CREATE TABLE qv (id INTEGER PRIMARY KEY, k INTEGER, v INTEGER)",
      "INSERT INTO qv VALUES (1, 1, 20), (2, 1, 10)",
      'CREATE TABLE qa ("b.id" INTEGER PRIMARY KEY, v INTEGER, "a.v" INTEGER)',
      "INSERT INTO qa VALUES (1, 2, 3), (4, 5, 6)",
      'CREATE TABLE qb (id INTEGER PRIMARY KEY, v INTEGER, "b.v" INTEGER)',
      "INSERT INTO qb VALUES (7, 8, 9), (10, 11, 12)",
      'CREATE TABLE qu (id INTEGER, "o.id" INTEGER, n INTEGER)',
      "INSERT INTO qu VALUES (1, 2, 3), (1, 7, 3)",
      "CREATE TABLE qk (k INTEGER)",
      "INSERT INTO qk VALUES (1), (2)",
      "CREATE TABLE qn (id INTEGER, v NUMERIC(4,2), b BIGINT)",
      "INSERT INTO qn VALUES (1, 1.00, 1)",
      "CREATE TABLE tb (b BOOLEAN, i INTEGER, t TEXT, arr INTEGER[])",
      "INSERT INTO tb VALUES (true, 1, 'a', ARRAY[1, 2])",
      "CREATE VIEW vv AS SELECT id, k, v FROM qv",
      "CREATE VIEW vv2 AS SELECT id, v FROM vv",
      "CREATE SEQUENCE order_dedup_seq",
    ];
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      for (const stmt of schema) {
        await db.execute(stmt);
        await pg.exec(stmt);
      }
      const norm = (v: unknown): string | null =>
        v === null || v === undefined
          ? null
          : typeof v === "string" ||
              typeof v === "number" ||
              typeof v === "boolean" ||
              typeof v === "bigint"
            ? String(v)
            : JSON.stringify(v);
      const runPair = async (sql: string) => {
        let pgOk = true;
        let pgRows: Array<Array<string | null>> = [];
        let pgCode: string | null = null;
        try {
          const r = await pg.query(sql, [], { rowMode: "array" });
          pgRows = (r.rows as unknown[][]).map((row) => row.map(norm));
        } catch (err) {
          pgOk = false;
          pgCode = (err as { code?: string }).code ?? "ERR";
        }
        let mnOk = true;
        const mnRows: Array<Array<string | null>> = [];
        let mnCode: string | null = null;
        try {
          const r = await db.execute(sql);
          for (let i = 0; i < r.rowCount; i++) {
            const row: Array<string | null> = [];
            for (let c = 0; c < r.columns.length; c++) row.push(norm(resultCell(r, i, c)));
            mnRows.push(row);
          }
        } catch (err) {
          mnOk = false;
          mnCode = (err as { sqlState?: string }).sqlState ?? "ERR";
        }
        expect(
          mnOk,
          `status mismatch for: ${sql} (pg=${pgCode ?? "ok"}, mn=${mnCode ?? "ok"})`,
        ).toBe(pgOk);
        if (pgOk) {
          expect(mnRows, `rows mismatch for: ${sql}`).toEqual(pgRows);
        } else {
          expect(mnCode, `sqlState mismatch for: ${sql}`).toBe(pgCode);
        }
      };

      const queries = [
        // 1. Correlated view (and view-over-view, uppercase unquoted) in duplicate ORDER BY aliases
        "SELECT (SELECT b.v FROM vv b WHERE b.id=o.id) AS x, (SELECT b.v FROM vv b WHERE b.id=o.id) AS x FROM qv o ORDER BY x",
        "SELECT (SELECT b.v FROM vv2 b WHERE b.id=o.id) AS x, (SELECT b.v FROM vv2 b WHERE b.id=o.id) AS x FROM qv o ORDER BY x",
        "SELECT (SELECT B.V FROM VV B WHERE B.ID=O.ID) AS x, (SELECT b.v FROM vv b WHERE b.id=o.id) AS x FROM qv o ORDER BY x",
        // 2. Nested scalar-passthrough correlation materialized in owning block scope + 42702 control
        "SELECT (SELECT (SELECT b.id) FROM qv b WHERE b.id=1) AS x, (SELECT (SELECT b.id) FROM qv b WHERE b.id=1) AS x ORDER BY x",
        "SELECT (SELECT (SELECT b.id) FROM qv b WHERE b.id=1) AS x, (SELECT b.id FROM qv b WHERE b.id=1) AS x ORDER BY x",
        // 3. Nested decorrelated subquery with minted correlation window partition aliases
        "SELECT (SELECT (SELECT v FROM qv c WHERE c.id=b.id) FROM qv b ORDER BY b.id LIMIT 1) AS x, (SELECT (SELECT v FROM qv c WHERE c.id=b.id) FROM qv b ORDER BY b.id LIMIT 1) AS x ORDER BY x",
        // 4. Windowed outer query with duplicate decorrelated view subquery aliases
        "SELECT (SELECT b.v FROM vv b WHERE b.id=o.id) AS x, (SELECT b.v FROM vv b WHERE b.id=o.id) AS x, row_number() OVER (ORDER BY o.id) FROM qv o ORDER BY x",
        // 5. Nested markJoin IN / NOT IN and quantified > ANY inside duplicate subquery aliases
        "SELECT (SELECT b.id IN (SELECT c.id FROM qv c) FROM qv b ORDER BY b.id LIMIT 1) AS x, (SELECT b.id IN (SELECT c.id FROM qv c) FROM qv b ORDER BY b.id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT b.id NOT IN (SELECT c.id FROM qv c) FROM qv b ORDER BY b.id LIMIT 1) AS x, (SELECT b.id NOT IN (SELECT c.id FROM qv c) FROM qv b ORDER BY b.id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT b.v > ANY (SELECT c.v FROM qv c WHERE c.k=b.k) FROM qv b ORDER BY b.id LIMIT 1) AS x, (SELECT b.v > ANY (SELECT c.v FROM qv c WHERE c.k=b.k) FROM qv b ORDER BY b.id LIMIT 1) AS x ORDER BY x",
        // 6. Nested EXISTS in WHERE of subquery (same vs different alias -> 42702)
        "SELECT (SELECT b.id FROM qv b WHERE EXISTS (SELECT 1 FROM qv z WHERE z.id=b.id) ORDER BY b.id LIMIT 1) AS x, (SELECT b.id FROM qv b WHERE EXISTS (SELECT 1 FROM qv z WHERE z.id=b.id) ORDER BY b.id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT b.id FROM qv b WHERE EXISTS (SELECT 1 FROM qv z WHERE z.id=b.id) ORDER BY b.id LIMIT 1) AS x, (SELECT b.id FROM qv b WHERE EXISTS (SELECT 1 FROM qv w WHERE w.id=b.id) ORDER BY b.id LIMIT 1) AS x ORDER BY x",
        // 7. Nested derived-table alias & explicit vs implicit table alias (PG rte->alias) -> 42702
        "SELECT (SELECT v FROM (SELECT v FROM qv a) d ORDER BY v LIMIT 1) AS x, (SELECT v FROM (SELECT v FROM qv a) d ORDER BY v LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT v FROM (SELECT v FROM qv a) d ORDER BY v LIMIT 1) AS x, (SELECT v FROM (SELECT v FROM qv b) d ORDER BY v LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT v FROM qv ORDER BY v LIMIT 1) AS x, (SELECT v FROM qv qv ORDER BY v LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT v FROM qv qv ORDER BY v LIMIT 1) AS x, (SELECT v FROM qv qv ORDER BY v LIMIT 1) AS x ORDER BY x",
        // 8. Grandparent correlations (with and without duplicate aliases and over views)
        "SELECT (SELECT (SELECT c.id FROM qv c WHERE c.id=o.id) FROM qv b LIMIT 1) FROM qv o ORDER BY o.id",
        "SELECT (SELECT (SELECT c.id FROM qv c WHERE c.id=o.id) FROM qv b LIMIT 1) AS x, (SELECT (SELECT c.id FROM qv c WHERE c.id=o.id) FROM qv b LIMIT 1) AS x FROM qv o ORDER BY x",
        "SELECT (SELECT (SELECT c.id FROM vv c WHERE c.id=o.id) FROM vv b LIMIT 1) FROM qv o ORDER BY o.id",
        "SELECT (SELECT (SELECT c.id FROM vv c WHERE c.id=o.id) FROM vv b LIMIT 1) AS x, (SELECT (SELECT c.id FROM vv c WHERE c.id=o.id) FROM vv b LIMIT 1) AS x FROM qv o ORDER BY x",
        // 9. Window specs inside separate scalar subqueries (analyzed WindowClause) vs same-block (raw WindowDef)
        "SELECT (SELECT row_number() OVER (ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (ORDER BY qv.id) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        'SELECT (SELECT row_number() OVER (ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (ORDER BY "id") FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x',
        "SELECT (SELECT row_number() OVER (ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (ORDER BY id::int) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (ORDER BY id ASC) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (ORDER BY id NULLS LAST) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (PARTITION BY id ORDER BY v) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (PARTITION BY qv.id ORDER BY qv.v) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (ORDER BY id DESC) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (ORDER BY v) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (ORDER BY id::int) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (ORDER BY id::bigint) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (ORDER BY id + 0) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT row_number() OVER (ORDER BY id) AS x, row_number() OVER (ORDER BY qv.id) AS x FROM qv ORDER BY x",
        'SELECT row_number() OVER (ORDER BY id) AS x, row_number() OVER (ORDER BY "id") AS x FROM qv ORDER BY x',
        "SELECT row_number() OVER (ORDER BY id) AS x, row_number() OVER (ORDER BY id::int) AS x FROM qv ORDER BY x",
        "SELECT row_number() OVER (ORDER BY id) AS x, row_number() OVER (ORDER BY id ASC) AS x FROM qv ORDER BY x",
        "SELECT row_number() OVER (ORDER BY id) AS x, row_number() OVER (ORDER BY id NULLS LAST) AS x FROM qv ORDER BY x",
        // 10. Redundant window/ORDER BY/GROUP BY keys deduplicated across subqueries (PG addTargetToSortList/GroupList) while distinct in same block
        "SELECT (SELECT row_number() OVER (ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (ORDER BY id, id) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (ORDER BY id, id DESC) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (ORDER BY id, qv.id) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (ORDER BY id, id::int) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (PARTITION BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (PARTITION BY id, id) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (PARTITION BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (PARTITION BY id, qv.id) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (PARTITION BY id, v) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (PARTITION BY id, v, id) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (PARTITION BY id ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (PARTITION BY id ORDER BY id, id) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (PARTITION BY id ORDER BY id) FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER (PARTITION BY id) FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT id FROM qv ORDER BY id LIMIT 1) AS x, (SELECT id FROM qv ORDER BY id, id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT id FROM qv ORDER BY id LIMIT 1) AS x, (SELECT id FROM qv ORDER BY id, id DESC LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT id FROM qv ORDER BY id LIMIT 1) AS x, (SELECT id FROM qv ORDER BY id, qv.id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT id FROM qv GROUP BY id ORDER BY id LIMIT 1) AS x, (SELECT id FROM qv GROUP BY id, id ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT id FROM qv GROUP BY id ORDER BY id LIMIT 1) AS x, (SELECT id FROM qv GROUP BY id, qv.id ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT id FROM qv GROUP BY id ORDER BY id LIMIT 1) AS x, (SELECT id FROM qv GROUP BY id, id::int ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT row_number() OVER (ORDER BY id) AS x, row_number() OVER (ORDER BY id, id) AS x FROM qv ORDER BY x",
        "SELECT row_number() OVER (PARTITION BY id) AS x, row_number() OVER (PARTITION BY id, id) AS x FROM qv ORDER BY x",
        // 11. Hidden ORDER BY keys pruned & empty ordered wrapper collapsed
        "SELECT (SELECT v FROM qv ORDER BY id LIMIT 1) AS x, (SELECT v FROM qv ORDER BY id, id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT v FROM qv ORDER BY id LIMIT 1) AS x, (SELECT v FROM qv ORDER BY id, id DESC LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT v FROM qv ORDER BY id LIMIT 1) AS x, (SELECT v FROM qv ORDER BY id, qv.id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT v FROM qv ORDER BY id LIMIT 1) AS x, (SELECT v FROM qv ORDER BY id, id::int LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT id FROM qv ORDER BY id LIMIT 1) AS x, (SELECT id FROM qv ORDER BY id, id::int LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT id FROM qv ORDER BY id LIMIT 1) AS x, (SELECT id FROM qv ORDER BY qv.id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT id FROM qv ORDER BY id LIMIT 1) AS x, (SELECT id FROM qv ORDER BY id::int LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT v FROM qv ORDER BY id LIMIT 1) AS x, (SELECT v FROM qv ORDER BY id DESC LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT v FROM qv ORDER BY id LIMIT 1) AS x, (SELECT v FROM qv ORDER BY id, v LIMIT 1) AS x ORDER BY x",
        // 12. Duplicate volatile keys deduplicated across subqueries (PG addTargetToSortList/GroupList) + same-block controls
        "SELECT (SELECT row_number() OVER (ORDER BY random())) AS x, (SELECT row_number() OVER (ORDER BY random(), random())) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (PARTITION BY random())) AS x, (SELECT row_number() OVER (PARTITION BY random(), random())) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (ORDER BY nextval('order_dedup_seq'))) AS x, (SELECT row_number() OVER (ORDER BY nextval('order_dedup_seq'), nextval('order_dedup_seq'))) AS x ORDER BY x",
        "SELECT (SELECT v FROM qv WHERE id = 1 ORDER BY random() LIMIT 1) AS x, (SELECT v FROM qv WHERE id = 1 ORDER BY random(), random() LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT v FROM qv WHERE id = 1 ORDER BY nextval('order_dedup_seq') LIMIT 1) AS x, (SELECT v FROM qv WHERE id = 1 ORDER BY nextval('order_dedup_seq'), nextval('order_dedup_seq') LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT id FROM qv GROUP BY id, random() ORDER BY id LIMIT 1) AS x, (SELECT id FROM qv GROUP BY id, random(), random() ORDER BY id LIMIT 1) AS x ORDER BY x",
        "SELECT row_number() OVER (ORDER BY random()) AS x, row_number() OVER (ORDER BY random(), random()) AS x ORDER BY x",
        "SELECT row_number() OVER (PARTITION BY random()) AS x, row_number() OVER (PARTITION BY random(), random()) AS x ORDER BY x",
        // 13. BigInt window keys (no JSON.stringify crash)
        "SELECT row_number() OVER (ORDER BY 9007199254740992)",
        "SELECT row_number() OVER (PARTITION BY 9007199254740992)",
        "SELECT (SELECT row_number() OVER (ORDER BY 9007199254740992)) AS x, (SELECT row_number() OVER (ORDER BY 9007199254740992, 9007199254740992)) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER (ORDER BY 9007199254740992)) AS x, (SELECT row_number() OVER (ORDER BY 9007199254740993)) AS x ORDER BY x",
        // 14. Windowed hidden ORDER BY duplicates and dotted ORDER BY aliases inside scalar subqueries
        "SELECT (SELECT row_number() OVER () FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER () FROM qv ORDER BY id, id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER () FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER () FROM qv ORDER BY id, qv.id LIMIT 1) AS x ORDER BY x",
        "SELECT (SELECT row_number() OVER () FROM qv ORDER BY id LIMIT 1) AS x, (SELECT row_number() OVER () FROM qv ORDER BY id, id::int LIMIT 1) AS x ORDER BY x",
        'SELECT (SELECT id AS "a.b" FROM qv ORDER BY id LIMIT 1)',
        'SELECT (SELECT id AS "a.b" FROM qv ORDER BY "a.b" LIMIT 1)',
        'SELECT (SELECT id AS "a.b" FROM qv ORDER BY id LIMIT 1) AS x, (SELECT id AS "a.b" FROM qv ORDER BY id LIMIT 1) AS x ORDER BY x',
        // 15. Aliased DISTINCT ORDER BY & correlated outer ORDER BY on dotted window alias
        "SELECT DISTINCT id AS x FROM (SELECT 1 AS id) t ORDER BY id",
        "SELECT DISTINCT id AS x FROM qv ORDER BY id",
        "SELECT DISTINCT id + 1 AS x FROM qv ORDER BY id + 1",
        'SELECT (SELECT row_number() OVER () AS "o.id" ORDER BY o.id) FROM (SELECT 1 AS id) o',
        'SELECT (SELECT row_number() OVER () AS "o.id" ORDER BY o.id) AS x, (SELECT row_number() OVER () AS "o.id" ORDER BY o.id) AS x FROM (SELECT 1 AS id) o ORDER BY x',
        'SELECT (SELECT row_number() OVER () AS "o.id" ORDER BY "o.id") FROM (SELECT 1 AS id) o',
        'SELECT (SELECT row_number() OVER () AS "o.id" FROM qv ORDER BY o.id, v LIMIT 1) FROM (SELECT 1 AS id) o',
        'SELECT (SELECT row_number() OVER () AS "o.id" ORDER BY o.missing) FROM (SELECT 1 AS id) o',
        // Genuine outer reference to a quoted dotted column name must stay supported
        'SELECT (SELECT "o.id") FROM (SELECT 7 AS "o.id") o',
        // 16. Qualified o.id must not match literal dotted column "o.id" (columnParts + probe idSource)
        'SELECT (SELECT row_number() OVER () ORDER BY o.id) FROM (SELECT 7 AS "o.id") o',
        'SELECT (SELECT row_number() OVER () ORDER BY o.id) FROM (SELECT 7 AS "o.id", 1 AS id) o',
        'SELECT (SELECT row_number() OVER () AS "o.id" ORDER BY o.id) FROM (SELECT 7 AS "o.id") o',
        'SELECT (SELECT row_number() OVER () ORDER BY "o"."id") FROM (SELECT 7 AS "o.id") o',
        'SELECT (SELECT row_number() OVER () ORDER BY o."id") FROM (SELECT 7 AS "o.id") o',
        'SELECT o.id FROM (SELECT 7 AS "o.id") o',
        'SELECT "o.id" FROM (SELECT 7 AS "o.id") o',
        'SELECT o."o.id" FROM (SELECT 7 AS "o.id") o',
        'SELECT (SELECT o.id) FROM (SELECT 7 AS "o.id") o',
        'SELECT (SELECT "o.id" FROM qv LIMIT 1) FROM (SELECT 7 AS "o.id") o',
        'SELECT (SELECT o.id FROM qv LIMIT 1) FROM (SELECT 7 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM qv WHERE qv.id = o.id) FROM (SELECT 7 AS "o.id") o',
        'SELECT "a.b"."c.d" FROM (SELECT 7 AS "c.d") AS "a.b" ORDER BY "a.b"."c.d"',
        'SELECT o.id FROM (SELECT 7 AS "o.id") o GROUP BY 1',
        // 17. Mixed quoted "o.id" vs qualified o.id across scalar probes, EXISTS, duplicate ORDER BY aliases, and UNION wildcards
        'SELECT (SELECT i.id FROM (VALUES (2),(7)) i(id) WHERE i.id = o.id ORDER BY "o.id") FROM (SELECT 7 AS "o.id") t CROSS JOIN (SELECT 2 AS id) o',
        'SELECT (SELECT i.id FROM (VALUES (2),(7)) i(id) WHERE i.id = o.id ORDER BY "o.id") FROM (SELECT 2 AS id) o CROSS JOIN (SELECT 7 AS "o.id") t',
        'SELECT (SELECT i.id FROM (VALUES (2),(7)) i(id) WHERE i.id = "o.id" ORDER BY o.id) FROM (SELECT 7 AS "o.id") t CROSS JOIN (SELECT 2 AS id) o',
        'SELECT (SELECT i.id FROM (VALUES (2),(7)) i(id) WHERE i.id = "o.id" ORDER BY o.id) FROM (SELECT 2 AS id) o CROSS JOIN (SELECT 7 AS "o.id") t',
        'SELECT (SELECT "o.id" + o.id FROM (SELECT 1 AS k) q LIMIT 1) FROM (SELECT 7 AS "o.id", 10 AS id) o',
        'SELECT (SELECT "o.id" + o.id FROM (SELECT 1 AS k) q LIMIT 1) FROM (SELECT 7 AS "o.id") t CROSS JOIN (SELECT 10 AS id) o',
        'SELECT (SELECT "o.id" + o.id FROM (SELECT 1 AS k) q LIMIT 1) FROM (SELECT 10 AS id) o CROSS JOIN (SELECT 7 AS "o.id") t',
        'SELECT EXISTS (SELECT 1 WHERE "o.id" = 7) FROM (SELECT 7 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 WHERE "o.id" = 9) FROM (SELECT 7 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 WHERE o.id = 7) FROM (SELECT 7 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM (VALUES (2),(7)) i(id) WHERE i.id = o.id AND "o.id" = 7) FROM (SELECT 2 AS id) o CROSS JOIN (SELECT 7 AS "o.id") t',
        'SELECT EXISTS (SELECT 1 FROM (VALUES (2),(7)) i(id) WHERE i.id = o.id AND "o.id" = 2) FROM (SELECT 2 AS id) o CROSS JOIN (SELECT 7 AS "o.id") t',
        'SELECT EXISTS (SELECT 1 FROM (VALUES (2),(7)) i(id) WHERE i.id = "o.id" AND o.id = 2) FROM (SELECT 7 AS "o.id") t CROSS JOIN (SELECT 2 AS id) o',
        'SELECT (SELECT "o.id" FROM (SELECT 1 AS n) i) AS x, (SELECT "o.id" FROM (SELECT 1 AS n) i) AS x FROM (SELECT 7 AS "o.id") o ORDER BY x',
        'SELECT (SELECT "o.id" FROM (SELECT 1 AS n) i) AS x, (SELECT o.id FROM (SELECT 1 AS n) i) AS x FROM (SELECT 7 AS "o.id", 2 AS id) o ORDER BY x',
        'SELECT (SELECT "o.id" FROM (SELECT 1 AS n) i) AS x, (SELECT "o.id" FROM (SELECT 1 AS n) i) AS x FROM (SELECT 7 AS "o.id") t CROSS JOIN (SELECT 2 AS id) o ORDER BY x',
        'SELECT (SELECT row_number() OVER () ORDER BY o.id) FROM (SELECT 7 AS "o.id" UNION ALL SELECT 5) o',
        'SELECT (SELECT row_number() OVER () ORDER BY o.id) FROM (SELECT 7 AS "o.id" UNION SELECT 5) o',
        'SELECT (SELECT row_number() OVER () ORDER BY o.id) FROM (SELECT 7 AS "o.id" INTERSECT SELECT 7) o',
        'SELECT (SELECT row_number() OVER () ORDER BY o.id) FROM (SELECT 7 AS "o.id" EXCEPT SELECT 5) o',
        'SELECT o.id FROM (SELECT 7 AS "o.id" UNION ALL SELECT 5) o',
        'SELECT "o.id" FROM (SELECT 7 AS "o.id" UNION ALL SELECT 5) o ORDER BY "o.id"',
        'SELECT * FROM (SELECT 7 AS "o.id" UNION ALL SELECT 5) o ORDER BY "o.id"',
        'SELECT * FROM (SELECT 7 AS "o.id") AS "a.b"',
        // 18. Inner vs outer single-part quoted dotted columns, shadowed alias, cached resolver nullability, missing qualifier, and DISTINCT missing column
        'SELECT EXISTS (SELECT 1 FROM (SELECT 10 AS "o.id") i WHERE "o.id" < o.id) FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT (SELECT count(*) FROM (SELECT 10 AS "o.id") i WHERE "o.id" < o.id) FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM (SELECT 10 AS "o.id") i WHERE "o.id" = o.id) FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM (SELECT 7 AS "o.id") i WHERE "o.id" = o.id) FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM (SELECT 2 AS id) o WHERE "o.id" = 7) FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM (SELECT 2 AS id) o WHERE "o.id" = 2) FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM (SELECT 9 AS id) o WHERE "o.id" = 2) FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM (SELECT 2 AS id) o WHERE "o.id" = 7) FROM (SELECT 2 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM (SELECT 2 AS id) o WHERE "o.id" = 2) FROM (SELECT 2 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM (SELECT 2 AS id) o WHERE "o.id" = 2) FROM (SELECT 2 AS "o.id") t',
        'SELECT EXISTS (SELECT 1 FROM (SELECT 2 AS id) o WHERE o.id = "o.id") FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM (SELECT 9 AS id) o WHERE o.id = "o.id") FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT (SELECT "o.id" FROM (SELECT 2 AS id) o LIMIT 1) FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM (SELECT 2 AS id) o WHERE "o.id" = 7) FROM (SELECT 7 AS id) o',
        'SELECT (SELECT o.id FROM (SELECT 1 AS n) i) AS x, (SELECT "o"."id" FROM (SELECT 1 AS n) i) AS x FROM (SELECT 7 AS id) o ORDER BY x',
        'SELECT (SELECT "o"."id" FROM (SELECT 1 AS n) i) AS x, (SELECT o.id FROM (SELECT 1 AS n) i) AS x FROM (SELECT 7 AS id) o ORDER BY x',
        'SELECT (SELECT o."id" FROM (SELECT 1 AS n) i) AS x, (SELECT o.id FROM (SELECT 1 AS n) i) AS x FROM (SELECT 7 AS id) o ORDER BY x',
        'SELECT (SELECT o.id FROM (SELECT 1 AS n) i) AS x, (SELECT "o"."id" FROM (SELECT 1 AS n) i) AS x FROM (SELECT 7 AS id, 2 AS "o.id") o ORDER BY x',
        'SELECT (SELECT "o.id" FROM (SELECT 1 AS n) i) AS x, (SELECT "o"."id" FROM (SELECT 1 AS n) i) AS x FROM (SELECT 7 AS id, 2 AS "o.id") o ORDER BY x',
        'SELECT o.id FROM (SELECT 7 AS id, 2 AS "o.id") t ORDER BY "o.id"',
        'SELECT o.id FROM (SELECT 7 AS id, 2 AS "o.id") t',
        'SELECT x.id FROM (SELECT 7 AS "x.id") o',
        'SELECT DISTINCT "o.id" FROM (SELECT 7 AS id) o ORDER BY o.id',
        "SELECT DISTINCT missing FROM (SELECT 7 AS id) o ORDER BY o.id",
        // Local quoted single-part "o.id" in windowed ORDER BY resolves to inner b("o.id") (not outer o.id)
        'SELECT (SELECT row_number() OVER (ORDER BY id) FROM (VALUES (1,2),(2,1)) b(id,"o.id") ORDER BY "o.id" LIMIT 1) FROM (SELECT 1 AS id) o',
        // 19. Derived aggregate inlineDerivedProjection, catalog-backed outer "o.id", GROUP BY dotted identity, and FROM-less duplicate ORDER BY aliases
        'SELECT (SELECT max("o.id") + o.id FROM (SELECT 10 AS "o.id") i) FROM (VALUES (7,2),(2,7)) o(id,"o.id") ORDER BY o.id',
        'SELECT (SELECT min("o.id") + o.id FROM (SELECT 10 AS "o.id") i) FROM (VALUES (7,2),(2,7)) o(id,"o.id") ORDER BY o.id',
        'SELECT (SELECT max("o.id") + o.id FROM (SELECT 10 AS "o.id" UNION ALL SELECT 20) i) FROM (VALUES (7,2),(2,7)) o(id,"o.id") ORDER BY o.id',
        'SELECT (SELECT count(*) + max("o.id") + o.id FROM (SELECT 10 AS "o.id") i WHERE "o.id" > 0) FROM (VALUES (7,2),(2,7)) o(id,"o.id") ORDER BY o.id',
        'SELECT (SELECT o.id FROM qv ORDER BY "o.id" LIMIT 1) FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM qv WHERE "o.id" = 2) FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT EXISTS (SELECT 1 FROM qv WHERE "o.id" = 9) FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT o.id FROM (SELECT 7 AS id, 2 AS "o.id") o WHERE EXISTS (SELECT 1 FROM qv WHERE "o.id" = 2)',
        'SELECT o.id FROM (SELECT 7 AS id, 2 AS "o.id") o WHERE EXISTS (SELECT 1 FROM qv WHERE "o.id" = 9)',
        'SELECT (SELECT qv.id FROM qv WHERE qv.id = "o.id" LIMIT 1) FROM (SELECT 7 AS id, 2 AS "o.id") o',
        'SELECT (SELECT qv.id FROM qv WHERE qv.id = o.id ORDER BY "o.id" LIMIT 1) FROM (SELECT 2 AS id, 9 AS "o.id") o',
        'SELECT (SELECT o.id) AS z, (SELECT "o"."id") AS z FROM (SELECT 7 AS id) o ORDER BY z',
        'SELECT (SELECT "o"."id") AS z, (SELECT o.id) AS z FROM (SELECT 7 AS id) o ORDER BY z',
        'SELECT (SELECT o."id") AS z, (SELECT o.id) AS z FROM (SELECT 7 AS id) o ORDER BY z',
        'SELECT (SELECT "o.id") AS z, (SELECT "o.id") AS z FROM (SELECT 7 AS "o.id") o ORDER BY z',
        'SELECT (SELECT "o.id") AS z, (SELECT o.id) AS z FROM (SELECT 7 AS id, 2 AS "o.id") o ORDER BY z',
        'SELECT "o"."id" + 1 FROM (SELECT 7 AS id, 2 AS "o.id") o GROUP BY o.id + 1',
        'SELECT o.id, "o.id" FROM (SELECT 7 AS id, 2 AS "o.id") o GROUP BY o.id, "o.id"',
        'SELECT "o.id" FROM (SELECT 7 AS id, 2 AS "o.id") o GROUP BY o.id',
        // 20. Equivalent GROUP BY dotted aliases/columns, multi-row catalog EXISTS, LIMIT derived inlining, and qualified o."o.id"
        'SELECT "id", count(*) FROM (SELECT 7 AS id) "a.b" GROUP BY "a.b".id',
        'SELECT "o.id", count(*) FROM (SELECT 7 AS id, 2 AS "o.id") o GROUP BY o."o.id" ORDER BY 1',
        'SELECT o."o.id", count(*) FROM (SELECT 7 AS id, 2 AS "o.id") o GROUP BY "o.id" ORDER BY 1',
        'SELECT "o.id" + 1 FROM (SELECT 7 AS id, 2 AS "o.id") o GROUP BY o."o.id" ORDER BY 1',
        'SELECT o.id, count(*) FROM (SELECT 7 AS id) o GROUP BY "o"."id" ORDER BY 1',
        'SELECT o.id FROM (VALUES (7,2),(2,7)) o(id,"o.id") WHERE EXISTS (SELECT 1 FROM qv WHERE "o.id" = 2) ORDER BY 1',
        'SELECT (SELECT max("o.id") + o.id FROM (SELECT 10 AS "o.id" LIMIT 1) i) FROM (VALUES (7,2),(2,7)) o(id,"o.id") ORDER BY o.id',
        'SELECT (SELECT max(o.id + "o.id") FROM (SELECT 10 AS "o.id", 2 AS id) i) FROM (SELECT 2 AS id, 7 AS "o.id") o',
        'SELECT (SELECT o."o.id" FROM (SELECT 1 AS n) i) FROM (SELECT 7 AS "o.id") o',
        'SELECT (SELECT o."o.id" FROM (SELECT 1 AS n) i) FROM (SELECT 7 AS "o.id") t CROSS JOIN (SELECT 2 AS id) o',
        // 21. 2-part dotted correlation keys (a."b.id" vs "a.b".id), PK GROUP BY dependencies,
        // single-source GROUP BY "id" / quoted "o.id" non-unification, and catalog-backed derived aggregates
        'SELECT (SELECT a."b.id" - "a.b".id FROM (SELECT 1 AS x) i) FROM (SELECT 2 AS "b.id") a CROSS JOIN (SELECT 7 AS id) "a.b"',
        'SELECT EXISTS (SELECT 1 FROM (SELECT 1 AS x) i WHERE a."b.id" < "a.b".id) FROM (SELECT 2 AS "b.id") a CROSS JOIN (SELECT 7 AS id) "a.b"',
        'SELECT EXISTS (SELECT 1 FROM (SELECT 1 AS x) i WHERE "a.b".id < a."b.id") FROM (SELECT 2 AS "b.id") a CROSS JOIN (SELECT 7 AS id) "a.b"',
        'SELECT "a.b".v, count(*) FROM (SELECT 1 AS "b.id") a CROSS JOIN qv "a.b" GROUP BY a."b.id"',
        'SELECT "a.b".v, count(*) FROM qa a CROSS JOIN qb "a.b" GROUP BY a."b.id"',
        'SELECT "a.b".v, count(*) FROM qa a CROSS JOIN qb "a.b" GROUP BY id ORDER BY 1, 2',
        'SELECT "b.v", count(*) FROM qa a CROSS JOIN qb "a.b" GROUP BY id ORDER BY 1, 2',
        'SELECT id, count(*) FROM (VALUES (7), (7)) o(id) GROUP BY "id"',
        'SELECT "o.id", count(*) FROM (VALUES (7, 2, 3), (7, 5, 4)) o(id, "o.id", "a.b") GROUP BY id ORDER BY 1, 2',
        'SELECT "o.id", count(*) FROM (VALUES (7, 2, 3), (7, 5, 4)) o(id, "o.id", "a.b") GROUP BY "id" ORDER BY 1, 2',
        'SELECT "o.id", count(*) FROM (SELECT 7 AS id) o GROUP BY id ORDER BY 1, 2',
        'SELECT o."o.id", count(*) FROM (VALUES (7, 2, 3), (7, 5, 4)) o(id, "o.id", "a.b") GROUP BY "o.id" ORDER BY 1, 2',
        'SELECT (SELECT max("o.id" + x) FROM (SELECT id AS x FROM qv) i) FROM (VALUES (2), (7)) o("o.id") ORDER BY 1',
        'SELECT (SELECT max("o.id" + x) FROM (SELECT id AS x FROM qv) i) FROM (VALUES (2), (7)) o(id) ORDER BY 1',
        'SELECT (SELECT max(a."b.id" + "a.b".id + x) FROM (SELECT id AS x FROM qv) i) FROM (SELECT 2 AS "b.id") a CROSS JOIN (SELECT 7 AS id) "a.b"',
        // 22. Quoted columns in ROLLUP/CUBE/GROUPING SETS, structured grouped correlation,
        // derived wildcard GROUP BY input-column precedence, CoW projection pruning, and ORDER BY dotted aliases
        'SELECT o."id", count(*) FROM qu o GROUP BY ROLLUP(id) ORDER BY 1, 2',
        'SELECT o."id", count(*) FROM qu o GROUP BY CUBE(id) ORDER BY 1, 2',
        'SELECT o."id", count(*) FROM qu o GROUP BY GROUPING SETS ((id), ()) ORDER BY 1, 2',
        'SELECT o."id" AS "o.id", count(*) FROM qu o GROUP BY ROLLUP(id) ORDER BY o.id, 1, 2',
        'SELECT o."o.id" AS "o.id", count(*) FROM qu o GROUP BY ROLLUP("o.id") ORDER BY o.id, 1, 2',
        'SELECT o."o.id", count(*) FROM (SELECT id, "o.id" FROM qu) o CROSS JOIN (SELECT 1 AS x) j GROUP BY ROLLUP(id) ORDER BY 1, 2',
        'SELECT (SELECT "o.id"), count(*) FROM (VALUES (1, 2), (1, 7)) o(id, "o.id") GROUP BY o.id ORDER BY 1',
        'SELECT (SELECT "o.id"), count(*) FROM qu o GROUP BY o.id ORDER BY 1',
        'SELECT (SELECT "o.id"), count(*) FROM qu o GROUP BY "o.id" ORDER BY 1',
        'SELECT (SELECT a."b.id"), count(*) FROM (VALUES (1), (2)) a("b.id") CROSS JOIN (VALUES (3), (4)) "a.b"(id) GROUP BY a."b.id" ORDER BY 1',
        'SELECT (SELECT "a.b".id), count(*) FROM (VALUES (1), (2)) a("b.id") CROSS JOIN (VALUES (3), (4)) "a.b"(id) GROUP BY a."b.id" ORDER BY 1',
        'SELECT "o.id" AS id, count(*) FROM (SELECT * FROM qu) o GROUP BY id ORDER BY 1',
        'SELECT "o.id" AS id, count(*) FROM (SELECT * FROM qu) o GROUP BY "id" ORDER BY 1',
        'SELECT n AS id, count(*) FROM (SELECT * FROM (SELECT 1 AS id, 2 AS "o.id") a) o GROUP BY id ORDER BY 1, 2',
        // 23. Sibling ungrouped cols next to correlated subqueries, sibling aggregates next to correlated subqueries,
        // and grouped ORDER BY expressions in ROLLUP/CUBE/GROUPING SETS
        "SELECT (SELECT o.id) + v, count(*) FROM (VALUES (1, 2), (1, 7)) o(id, v) GROUP BY id",
        'SELECT (SELECT o.id) + "o.id", count(*) FROM (VALUES (1, 2), (1, 7)) o(id, "o.id") GROUP BY id ORDER BY 1',
        "SELECT (SELECT o.id) + count(*) FROM (VALUES (1, 2), (1, 7)) o(id, v) GROUP BY id",
        'SELECT o.id + 1 AS "o.id", count(*) FROM (VALUES (1), (1)) o(id) GROUP BY ROLLUP(o.id + 1) ORDER BY o.id + 1',
        'SELECT o.id + 1 AS "o.id", count(*) FROM (VALUES (1), (1)) o(id) GROUP BY ROLLUP(o.id + 1) ORDER BY o.id + 1 + 1',
        'SELECT o.id AS "o.id", count(*) FROM (VALUES (1), (2)) o(id) GROUP BY ROLLUP(o.id) ORDER BY o.id + 1',
        'SELECT id AS "o.id", count(*) FROM qu o GROUP BY ROLLUP(id) ORDER BY id, 1, 2',
        "SELECT o.id + 1 AS x, count(*) FROM qu o GROUP BY ROLLUP(o.id + 1) ORDER BY count(*) + o.n, 1, 2",
        // 24. Grouped ORDER BY output-alias vs input-column precedence, hidden grouping-set ORDER BY,
        // grouped quantified subqueries (IN/ANY/ALL), and independent subqueries in ROLLUP
        "SELECT id, count(*) AS n FROM (VALUES (1, 2), (1, 7)) o(id, n) GROUP BY ROLLUP(id) ORDER BY count(*) + n",
        "SELECT id AS x, count(*) AS id FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY count(*) + id",
        "SELECT id AS x, count(*) AS id FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY count(*) + o.id",
        "SELECT o.id AS x, count(*) AS id FROM (VALUES (1, 2), (1, 7), (3, 4)) o(id, n) GROUP BY ROLLUP(id) ORDER BY o.id + 1, 1, 2",
        "SELECT count(*) FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(o.id + 1) ORDER BY o.id + 1",
        "SELECT n IN (SELECT i.x FROM (VALUES (1), (2)) i(x) WHERE i.x = o.id), count(*) FROM (VALUES (1, 1), (1, 2)) o(id, n) GROUP BY id ORDER BY 1",
        "SELECT n = ANY (SELECT i.x FROM (VALUES (1), (2)) i(x) WHERE i.x = o.id), count(*) FROM (VALUES (1, 1), (1, 2)) o(id, n) GROUP BY id ORDER BY 1",
        "SELECT n <> ALL (SELECT i.x FROM (VALUES (1), (2)) i(x) WHERE i.x = o.id), count(*) FROM (VALUES (1, 1), (1, 2)) o(id, n) GROUP BY id ORDER BY 1",
        "SELECT id IN (SELECT i.x FROM (VALUES (1), (2)) i(x) WHERE i.x = o.id), count(*) FROM (VALUES (1, 1), (1, 2)) o(id, n) GROUP BY id ORDER BY 1",
        "SELECT (SELECT id FROM (SELECT 42 AS id) i), count(*) FROM (VALUES (1), (1)) o(id) GROUP BY ROLLUP(id)",
        "SELECT (SELECT max(id) FROM qv), count(*) FROM (VALUES (1), (1)) o(id) GROUP BY ROLLUP(id)",
        // 25. Deferred nested-agg subqueries, grouped quantified expr/PK probes, normalized hidden ROLLUP
        // sort expressions, dotted aliases with hidden ROLLUP sorts, qualified ORDER BY alias collision,
        // single-set GROUPING SETS ORDER BY/LIMIT, and independent subqueries with ORDER BY output alias
        "SELECT (SELECT max((SELECT count(*) FROM qk j WHERE j.k = o.id) + i.k) FROM (VALUES (1), (2)) i(k)) FROM (VALUES (1), (7)) o(id) ORDER BY 1",
        'SELECT (SELECT max((SELECT min(v) FROM qv WHERE k = o.id)) FILTER (WHERE x > 0) FROM (SELECT 1 AS x) i) FROM (VALUES (2, 7), (7, 2)) o(id, "o.id") ORDER BY 1',
        "SELECT n + 1 IN (SELECT i.x FROM (VALUES (1), (2)) i(x) WHERE i.x = o.id), count(*) FROM (VALUES (1, 0), (1, 0), (1, 2)) o(id, n) GROUP BY id, n + 1 ORDER BY 1, 2",
        "SELECT k IN (SELECT j.k FROM qv j WHERE j.k = o.id), count(*) FROM qv o GROUP BY id ORDER BY 1, 2",
        "SELECT count(*) AS id FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(o.id + 1) ORDER BY id + 1 DESC LIMIT 1",
        "SELECT count(*) FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id + 1) ORDER BY o.id + 1",
        "SELECT count(*) AS id FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY o.id LIMIT 1",
        "SELECT count(*) AS id FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY id LIMIT 1",
        'SELECT count(*) AS "x.y" FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY id',
        'SELECT count(*) AS "o.id" FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY o.id DESC LIMIT 1',
        'SELECT count(*) AS "a.b" FROM (VALUES (1, 5), (1, 7), (3, 1)) o(id, n) GROUP BY ROLLUP(id) ORDER BY sum(n)',
        'SELECT id AS "a.b", count(*) AS "a.b" FROM (VALUES (1, 5), (1, 7), (3, 1)) o(id, n) GROUP BY ROLLUP(id) ORDER BY sum(n), "a.b"',
        "SELECT o.id, EXISTS (SELECT 2 AS id ORDER BY id), count(*) FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(o.id) ORDER BY 1",
        "SELECT o.id, (SELECT 2 AS id ORDER BY id), count(*) FROM qu o GROUP BY CUBE(o.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS ((id)) ORDER BY id DESC LIMIT 1",
        // 26. Empty grouping set without aggregates, single-set/multi-set GROUPING() and normalized
        // expression ORDER BY, identical vs distinct duplicate output aliases in ROLLUP/GROUPING SETS,
        // and multi-source joined grouping expression qualification equivalence
        "SELECT EXISTS (SELECT 2 AS id ORDER BY id) FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY 1",
        "SELECT EXISTS (SELECT 2 AS id ORDER BY id) FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS (()) ORDER BY 1",
        "SELECT (SELECT 2 AS id ORDER BY id) FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY 1",
        "SELECT 1 FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY 1",
        "SELECT 1 FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS (()) ORDER BY 1",
        "SELECT 1 FROM (VALUES (1)) o(id) WHERE false GROUP BY GROUPING SETS (())",
        "SELECT 1 FROM (VALUES (1)) o(id) WHERE false GROUP BY ROLLUP(id)",
        "SELECT 1 FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS (()) HAVING true",
        "SELECT 1 FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS (()) HAVING false",
        "SELECT id FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS (()) ORDER BY 1",
        "SELECT 1 FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS ((), ()) ORDER BY 1",
        "SELECT count(*) FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS ((id)) ORDER BY grouping(id), id",
        "SELECT count(*) FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS ((id + 1)) ORDER BY o.id + 1",
        "SELECT count(*) FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS ((o.id + 1)) ORDER BY id + 1",
        "SELECT count(*) FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS ((id + 1)) ORDER BY grouping(o.id + 1), o.id + 1",
        "SELECT id FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY grouping(id) DESC, id ASC",
        "SELECT count(*) FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(o.id + 1) ORDER BY grouping(id + 1) DESC, id + 1 ASC",
        "SELECT 1 FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS (()) ORDER BY grouping(id)",
        "SELECT count(*) FROM (VALUES (1, 2), (1, 3)) o(id, n) GROUP BY ROLLUP(id) ORDER BY grouping(id + 1)",
        'SELECT count(*) AS "a.b", count(*) AS "a.b" FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY "a.b"',
        'SELECT id AS "a.b", id AS "a.b" FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY "a.b"',
        'SELECT count(*) AS "a.b", id AS "a.b" FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY "a.b"',
        "SELECT count(*) AS x, count(*) AS x FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY x",
        "SELECT id AS x, o.id AS x FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY x",
        "SELECT id AS x, count(*) AS x FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY x",
        "SELECT id AS x, count(*) AS x FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY 2, 1",
        "SELECT o.id AS id, count(*) AS id FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(o.id) ORDER BY id + 1 DESC NULLS LAST",
        "SELECT o.id FROM (VALUES (1), (1), (3)) o(id) CROSS JOIN (VALUES (5)) s(x) GROUP BY ROLLUP(o.id) ORDER BY id + 1 DESC NULLS LAST",
        "SELECT id FROM (VALUES (1), (1), (3)) o(id) CROSS JOIN (VALUES (5)) s(x) GROUP BY ROLLUP(o.id) ORDER BY o.id + 1 DESC NULLS LAST",
        "SELECT o.id FROM qu o CROSS JOIN (SELECT 5 AS x) s GROUP BY ROLLUP(o.id) ORDER BY id + 1 DESC NULLS LAST",
        'SELECT o."o.id" FROM qu o CROSS JOIN (SELECT 5 AS x) s GROUP BY ROLLUP("o.id") ORDER BY "o.id"',
        "SELECT o.id FROM qu o CROSS JOIN qv s GROUP BY ROLLUP(o.id) ORDER BY id + 1",
        "SELECT count(*) FROM qu o CROSS JOIN (SELECT 5 AS x) s GROUP BY GROUPING SETS ((o.id + 1)) ORDER BY id + 1",
        "SELECT count(*) FROM qu o CROSS JOIN (SELECT 5 AS x) s GROUP BY ROLLUP(o.id) ORDER BY grouping(id), id",
        // 27. Empty rollup GROUPING() masks, derived/CTE column-alias ORDER BY remapping,
        // and merged USING / NATURAL join key ownership + GROUP BY ambiguity precedence
        "SELECT grouping(id + 1) FROM (VALUES (1)) o(id) WHERE false GROUP BY ROLLUP(o.id + 1)",
        "SELECT grouping(id) FROM (VALUES (1)) o(id) CROSS JOIN (VALUES (1)) s(x) WHERE false GROUP BY ROLLUP(o.id)",
        "SELECT grouping(id + 1, v), count(*) FROM (VALUES (1, 2)) o(id, v) WHERE false GROUP BY ROLLUP(o.id + 1, v) ORDER BY 1, 2",
        "SELECT grouping(id) + 10 FROM (VALUES (1)) o(id) WHERE false GROUP BY ROLLUP(id)",
        "SELECT CASE WHEN grouping(id) = 1 THEN 99 ELSE id END FROM (VALUES (1)) o(id) WHERE false GROUP BY ROLLUP(id)",
        "SELECT * FROM (SELECT id AS x, count(*) AS y FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS ((id)) ORDER BY x LIMIT 1) z(y, x)",
        "SELECT * FROM (SELECT id AS x, count(*) AS y FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS ((id)) ORDER BY 1 LIMIT 1) z(y, x)",
        "SELECT * FROM (SELECT id AS x, count(*) AS y FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS ((id)) ORDER BY grouping(id), x LIMIT 1) z(y, x)",
        "SELECT z.a FROM (SELECT id AS x FROM (VALUES (1)) o(id) GROUP BY GROUPING SETS ((id)) ORDER BY x) z(a)",
        "SELECT z.a FROM (SELECT id AS x FROM (VALUES (1)) o(id) GROUP BY GROUPING SETS ((id)) ORDER BY 1) z(a)",
        "SELECT * FROM (SELECT id AS a, count(*) AS b FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS ((id)) ORDER BY id LIMIT 1) z(b, id)",
        "SELECT * FROM (SELECT id AS x, count(*) AS y FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY x NULLS FIRST LIMIT 1) z(y, x)",
        "SELECT * FROM (SELECT id AS x, count(*) AS y FROM (VALUES (1), (1), (3)) o(id) GROUP BY id UNION ALL SELECT 2, 5 ORDER BY x LIMIT 1) z(y, x)",
        "WITH z(y, x) AS (SELECT id AS x, count(*) AS y FROM (VALUES (1), (1), (3)) o(id) GROUP BY GROUPING SETS ((id)) ORDER BY x LIMIT 1) SELECT * FROM z",
        "SELECT o.id FROM (VALUES (1)) o(id) JOIN (VALUES (1)) s(id) USING (id) GROUP BY ROLLUP(o.id) ORDER BY id + 1",
        "SELECT s.id FROM (VALUES (1)) o(id) JOIN (VALUES (1)) s(id) USING (id) GROUP BY ROLLUP(s.id) ORDER BY id + 1",
        "SELECT o.id FROM (VALUES (1)) o(id) NATURAL JOIN (VALUES (1)) s(id) GROUP BY ROLLUP(o.id) ORDER BY id + 1",
        "SELECT o.id FROM (VALUES (1)) o(id) LEFT JOIN (VALUES (1)) s(id) USING (id) GROUP BY ROLLUP(o.id) ORDER BY id + 1",
        "SELECT s.id FROM (VALUES (1)) o(id) RIGHT JOIN (VALUES (1)) s(id) USING (id) GROUP BY ROLLUP(s.id) ORDER BY id + 1",
        "SELECT o.id FROM (VALUES (1)) o(id) FULL JOIN (VALUES (1)) s(id) USING (id) GROUP BY ROLLUP(o.id) ORDER BY id + 1",
        "SELECT o.id FROM qu o JOIN qv s USING (id) GROUP BY ROLLUP(o.id) ORDER BY id + 1",
        "SELECT count(*) FROM (VALUES (1)) o(id) CROSS JOIN (VALUES (1)) s(id) GROUP BY ROLLUP(id) ORDER BY o.id",
        "SELECT count(*) FROM qu o CROSS JOIN qv s GROUP BY ROLLUP(id) ORDER BY o.id",
        // 28. Renamed compound ROLLUP ORDER BY targets, mixed-type INNER/LEFT/RIGHT USING & NATURAL
        // join merged-key ownership, and semantically equivalent vs ambiguous renamed duplicate ORDER BY aliases
        "SELECT * FROM (SELECT id AS x, -id AS y FROM (VALUES (1), (2)) o(id) GROUP BY ROLLUP(id) ORDER BY id + 1 LIMIT 1) z(id, x)",
        "SELECT * FROM (SELECT id AS x, count(*) AS y FROM (VALUES (1), (1), (3)) o(id) GROUP BY ROLLUP(id) ORDER BY id + 1 LIMIT 1) z(id, x)",
        "SELECT * FROM (SELECT id AS x FROM (VALUES (1)) o(id) GROUP BY ROLLUP(id) ORDER BY id + 1) z(id)",
        "WITH z(id, x) AS (SELECT id AS x, -id AS y FROM (VALUES (1), (2)) o(id) GROUP BY ROLLUP(id) ORDER BY id + 1 LIMIT 1) SELECT * FROM z",
        "SELECT id, count(*) FROM (VALUES (1)) o(id) JOIN (VALUES (1::bigint)) s(id) USING (id) GROUP BY ROLLUP(o.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1)) o(id) JOIN (VALUES (1::bigint)) s(id) USING (id) GROUP BY ROLLUP(s.id) ORDER BY 1",
        "SELECT s.id FROM (VALUES (1)) o(id) JOIN (VALUES (1::bigint)) s(id) USING (id) GROUP BY ROLLUP(s.id) ORDER BY id + 1",
        "SELECT id FROM (VALUES (1)) o(id) NATURAL JOIN (VALUES (1::bigint)) s(id) GROUP BY ROLLUP(o.id)",
        "SELECT id, count(*) FROM (VALUES (1::int)) o(id) LEFT JOIN (VALUES (1::bigint)) s(id) USING (id) GROUP BY ROLLUP(o.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1::int)) o(id) RIGHT JOIN (VALUES (1::bigint)) s(id) USING (id) GROUP BY ROLLUP(s.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1::int)) o(id) JOIN (VALUES (1::numeric)) s(id) USING (id) GROUP BY ROLLUP(s.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1::int)) o(id) JOIN (VALUES (1::numeric)) s(id) USING (id) GROUP BY ROLLUP(o.id) ORDER BY 1",
        "SELECT * FROM (SELECT id AS x, o.id AS x FROM (VALUES (1)) o(id) ORDER BY x) z(y, x)",
        "SELECT * FROM (SELECT id AS x, o.id AS x FROM (VALUES (1)) o(id) ORDER BY x LIMIT 1) z(y, x)",
        "SELECT * FROM (SELECT id AS x, -o.id AS x FROM (VALUES (1)) o(id) ORDER BY x) z(y, x)",
        "SELECT * FROM (SELECT id AS x, count(*) AS x FROM (VALUES (1, 3), (1, 3), (3, 1)) o(id, v) ORDER BY x LIMIT 1) z(a, b)",
        "SELECT * FROM (SELECT id AS x, qv.id AS x FROM qv ORDER BY x) z(y, x)",
        // 29. Projection pruning with renamed duplicate ORDER BY aliases, quoted duplicate aliases,
        // numeric typmod & outer-join merged-key coercion, chained USING/NATURAL joins,
        // and derived expression type inference (aggregates, ABS/NULLIF/CASE/DATE/TIMESTAMP)
        "SELECT c, d FROM (SELECT 99 AS unused, 1 AS x, 2 AS x ORDER BY x) z(b, c, d)",
        "SELECT z.b FROM (SELECT id AS x, id AS x FROM (VALUES (1)) o(id) ORDER BY x) z(a, b)",
        "SELECT d FROM (SELECT 99 AS u, 1 AS x, 2 AS x ORDER BY x) z(a, b, d)",
        'SELECT * FROM (SELECT 1 AS x, 1 AS x ORDER BY "x") z(a, b)',
        'SELECT * FROM (SELECT 1 AS x, 2 AS x ORDER BY "x") z(a, b)',
        'SELECT * FROM (SELECT count(*) AS "x", count(*) AS "x" FROM (VALUES (1)) t(id) GROUP BY GROUPING SETS ((id)) ORDER BY "x") z(a, b)',
        'SELECT z.b FROM (SELECT count(*) AS "a.b", count(*) AS "a.b" FROM (VALUES (1, 20), (1, 30), (3, 10)) o(id, v) GROUP BY GROUPING SETS ((id)) ORDER BY "a.b") z(a, b)',
        "SELECT id, count(*) FROM (VALUES (1)) o(id) JOIN (VALUES (1::numeric(3,2))) s(id) USING (id) GROUP BY ROLLUP(s.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1)) o(id) JOIN (VALUES (1::numeric(3,2))) s(id) USING (id) GROUP BY ROLLUP(o.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1::numeric(3,2))) o(id) JOIN (VALUES (1::numeric(3,2))) s(id) USING (id) GROUP BY ROLLUP(o.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1::numeric(3,2))) o(id) JOIN (VALUES (1::numeric(4,2))) s(id) USING (id) GROUP BY ROLLUP(o.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1::numeric(3,2))) o(id) JOIN (VALUES (1::numeric(4,2))) s(id) USING (id) GROUP BY ROLLUP(s.id) ORDER BY 1",
        "SELECT a.id FROM (VALUES (1)) a(id) LEFT JOIN (VALUES (1::bigint)) b(id) USING (id) GROUP BY ROLLUP(id) ORDER BY 1",
        "SELECT id FROM (VALUES (1)) a(id) LEFT JOIN (VALUES (1::bigint)) b(id) USING (id) JOIN (VALUES (1::bigint)) c(id) USING (id) GROUP BY c.id ORDER BY 1",
        "SELECT id FROM (VALUES (1)) a(id) LEFT JOIN (VALUES (1::bigint)) b(id) USING (id) JOIN (VALUES (1::bigint)) c(id) USING (id) GROUP BY a.id ORDER BY 1",
        "SELECT id FROM (VALUES (1)) a(id) RIGHT JOIN (VALUES (1::bigint)) b(id) USING (id) GROUP BY b.id ORDER BY 1",
        "SELECT a.id FROM (VALUES (1)) a(id) RIGHT JOIN (VALUES (1::bigint)) b(id) USING (id) GROUP BY id ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1)) o(id) JOIN (SELECT count(*) AS id) s USING (id) GROUP BY ROLLUP(o.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1)) o(id) JOIN (SELECT count(*) AS id) s USING (id) GROUP BY ROLLUP(s.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1)) o(id) JOIN (SELECT sum(1) AS id) s USING (id) GROUP BY ROLLUP(s.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1)) o(id) JOIN (SELECT abs(1::bigint) AS id) s USING (id) GROUP BY ROLLUP(s.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1)) o(id) JOIN (SELECT nullif(1, 2::bigint) AS id) s USING (id) GROUP BY ROLLUP(o.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1)) o(id) JOIN (SELECT nullif(1, 2::bigint) AS id) s USING (id) GROUP BY ROLLUP(s.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1)) o(id) JOIN (SELECT CASE WHEN true THEN 1::bigint END AS id) s USING (id) GROUP BY ROLLUP(s.id) ORDER BY 1",
        "SELECT count(*) FROM (VALUES (DATE '2020-01-01')) o(id) JOIN (SELECT TIMESTAMP '2020-01-01' AS id) s USING (id) GROUP BY ROLLUP(o.id) ORDER BY 1",
        "SELECT count(*) FROM (VALUES (DATE '2020-01-01')) o(id) JOIN (SELECT TIMESTAMP '2020-01-01' AS id) s USING (id) GROUP BY ROLLUP(s.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (DATE '2020-01-01')) o(id) JOIN (SELECT TIMESTAMP '2020-01-01' AS id) s USING (id) GROUP BY ROLLUP(o.id) ORDER BY 1",
        "SELECT o.id, count(*) FROM (VALUES (DATE '2020-01-01')) o(id) LEFT JOIN (SELECT TIMESTAMP '2020-01-01' AS id) s USING (id) GROUP BY ROLLUP(id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1::numeric(3,2))) o(id) JOIN (SELECT COALESCE(NULL, 1::numeric(3,2)) AS id) s USING (id) GROUP BY ROLLUP(o.id) ORDER BY 1",
        "SELECT id, count(*) FROM (VALUES (1)) o(id) JOIN (SELECT * FROM (SELECT 1::bigint AS id) inner_s) s USING (id) GROUP BY ROLLUP(s.id) ORDER BY 1",
        // 30. Chained column renames over duplicate ORDER BY aliases, PG NULLIF operator-resolution
        // type promotion, omitted CASE ELSE typmod stripping, windowed derived outputs, chained
        // coerced USING/NATURAL join conditions, and wildcard-derived USING merged-key types
        "WITH z(a, b, c, d) AS (SELECT id AS x, id AS x, -id, -id FROM (VALUES (1), (2)) t(id) ORDER BY x LIMIT 1) SELECT * FROM z m(c, d, a, b)",
        "WITH z(a, b, c, d) AS (SELECT id AS x, -id AS x, 1, 1 FROM (VALUES (1), (2)) t(id) ORDER BY x LIMIT 1) SELECT * FROM z m(c, d, a, b)",
        "WITH z(id, b) AS (SELECT v AS x, -v AS y FROM (VALUES (1, 20), (2, 10)) t(id, v) ORDER BY id LIMIT 1) SELECT * FROM z m(p, q)",
        "SELECT id / 2 FROM (VALUES (1)) a(id) JOIN (SELECT NULLIF(1, 2.0) AS id) b USING (id)",
        "SELECT id / 2 FROM (VALUES (1)) a(id) JOIN (SELECT NULLIF(1, 2::bigint) AS id) b USING (id)",
        "SELECT id / 2 FROM (VALUES (1)) a(id) JOIN (SELECT NULLIF(1, 2::real) AS id) b USING (id)",
        "SELECT id, count(*) FROM (VALUES (1::numeric(3,2))) a(id) JOIN (SELECT NULLIF(1::numeric(3,2), 2::numeric(5,2)) AS id) b USING (id) GROUP BY ROLLUP(a.id) ORDER BY 1",
        "SELECT b.id FROM (VALUES (1)) a(id) RIGHT JOIN (SELECT CASE WHEN true THEN 1::numeric(3,2) END AS id) b USING (id) GROUP BY id",
        "SELECT b.id FROM (VALUES (1)) a(id) RIGHT JOIN (SELECT CASE WHEN true THEN 1::numeric(3,2) ELSE NULL END AS id) b USING (id) GROUP BY id",
        "SELECT id::text FROM (VALUES (1)) a(id) JOIN (SELECT SUM(1::numeric(3,2)) OVER () AS id) b USING (id)",
        "SELECT id FROM (VALUES (1)) a(id) JOIN (SELECT row_number() OVER () AS id) b USING (id) GROUP BY b.id",
        "SELECT count(*) FROM (VALUES (16777217)) a(id) LEFT JOIN (VALUES (0::real)) b(id) USING (id) JOIN (VALUES (16777216)) c(id) USING (id)",
        "SELECT count(*) FROM (VALUES (16777217)) a(id) NATURAL LEFT JOIN (VALUES (0::real)) b(id) NATURAL JOIN (VALUES (16777216)) c(id)",
        "SELECT id / 2 FROM (VALUES (1)) a(id) JOIN (SELECT * FROM (VALUES (1)) p(id) JOIN (VALUES (1::numeric)) s(id) USING (id)) b USING (id)",
        "SELECT * FROM (VALUES (1)) p(id) JOIN (VALUES (1::bigint)) s(id) USING (id) GROUP BY p.id",
        "SELECT * FROM (VALUES (1)) p(id) JOIN (VALUES (1::bigint)) s(id) USING (id) GROUP BY s.id",
        "SELECT * FROM (VALUES (1)) p(id) LEFT JOIN (VALUES (1::bigint)) s(id) USING (id) GROUP BY p.id",
        // 31. NULLIF unknown-arg safety & integer functions, C11 AVG(int) numeric cast in merged joins,
        // duplicate wildcard ORDER BY ambiguity, quoted dotted USING/NATURAL keys, and temporal arithmetic
        "SELECT * FROM (VALUES (1)) a(id) NATURAL JOIN (SELECT NULLIF(gcd(1, 2), 2::bigint) AS id) b GROUP BY a.id",
        "SELECT id FROM (VALUES (1::int)) a(id) JOIN (SELECT NULLIF(ascii(chr(1)), 2::bigint) AS id) b USING (id) GROUP BY a.id",
        "SELECT id FROM (VALUES (1::int)) a(id) JOIN (SELECT NULLIF(width_bucket(1, 0, 10, 5), 2::bigint) AS id) b USING (id) GROUP BY a.id",
        "SELECT (id / 3) * 3 = 1 FROM (VALUES (1::numeric(4,2))) a(id) JOIN (SELECT avg(1) OVER () AS id) b USING (id)",
        "SELECT (id / 3)::text FROM (VALUES (1::numeric(4,2))) a(id) JOIN (SELECT avg(1::int) OVER (ORDER BY 1) AS id) b USING (id)",
        "SELECT (id / 3)::text FROM (VALUES (1::numeric(4,2))) a(id) JOIN (SELECT avg(1::int) OVER (ORDER BY 1) + 0 AS id) b USING (id)",
        "SELECT id / 2 FROM (VALUES (1::numeric(4,2))) a(id) JOIN (SELECT avg(1::bigint) OVER () AS id) b USING (id)",
        "SELECT (id / 3) * 3 = 1 FROM (VALUES (1::int)) a(id) JOIN (SELECT avg(1::int) OVER () AS id) b USING (id)",
        'SELECT *, a.* FROM (VALUES (1)) a(id) JOIN (VALUES (1::bigint)) b(id) USING (id) ORDER BY "id"',
        'SELECT *, a.* FROM (VALUES (1)) a("id") JOIN (VALUES (1::numeric(4,2))) b("id") USING ("id") ORDER BY "id"',
        'SELECT *, "a.id" FROM (VALUES (1)) a("a.id") LEFT JOIN (VALUES (1::bigint)) b("a.id") USING ("a.id") GROUP BY a."a.id"',
        'SELECT *, "a.id" FROM (VALUES (1)) a("a.id") LEFT JOIN (VALUES (1::numeric(4,2))) b("a.id") USING ("a.id") GROUP BY a."a.id"',
        "SELECT id, count(*) FROM (VALUES (DATE '2000-01-01')) a(id) JOIN (SELECT DATE '2000-01-01' + INTERVAL '0 days' AS id) b USING (id) GROUP BY ROLLUP(a.id)",
        "SELECT (id / 3)::text FROM (VALUES (1::int)) a(id) JOIN (SELECT NULLIF(DATE '2000-01-02' - DATE '2000-01-01', 2::numeric(4,2)) AS id) b USING (id)",
        "SELECT id FROM (VALUES (1::int)) a(id) JOIN (SELECT NULLIF(DATE '2000-01-02' - DATE '2000-01-01', 2::numeric(4,2)) AS id) b USING (id) GROUP BY a.id",
        "SELECT id FROM (VALUES (1::int)) a(id) JOIN (SELECT NULLIF('1', 2::bigint) AS id) b USING (id) GROUP BY b.id",
        "SELECT id FROM (VALUES (1::int)) a(id) JOIN (SELECT NULLIF('1', 2::numeric(4,2)) AS id) b USING (id) GROUP BY b.id",
        // 32. Complete scalar math/temporal catalog (acos/degrees/cbrt/log10/date_trunc(date)),
        // transparent C11 AVG(int) casts for GROUP BY & ORDER BY equivalence, gcd(int2,int2) 42725,
        // dotted cross-join & FULL JOIN merged keys
        "SELECT id / 2 FROM (VALUES (1)) a(id) JOIN (SELECT NULLIF(1::bigint, acos(1)) AS id) b USING (id)",
        "SELECT (id / 3) * 3 = 1 FROM (VALUES (1::int)) a(id) JOIN (SELECT NULLIF(1::bigint, (degrees(0) + 1) + 1) AS id) b USING (id)",
        "SELECT a.id = 1 FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY id",
        "SELECT a.id = 1 FROM (SELECT avg(1) AS id) a JOIN (SELECT avg(1) AS id) b USING (id) GROUP BY id",
        "SELECT b.id FROM (VALUES (1::numeric(4,2))) a(id) JOIN (SELECT round(avg(1)) AS id) b USING (id) GROUP BY id",
        "SELECT *, a.* FROM (SELECT round(avg(1)) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY id",
        "SELECT a.id FROM (VALUES (1::numeric(2))) a(id) JOIN (SELECT gcd(1::smallint, 2::smallint) AS id) b USING (id) GROUP BY id",
        'SELECT "a.id" FROM (VALUES (1)) c(x) CROSS JOIN (VALUES (1)) "a.a"("a.id") LEFT JOIN (VALUES (1::bigint)) b("a.id") USING ("a.id") GROUP BY b."a.id"',
        "SELECT id, count(*) FROM (VALUES (TIMESTAMP '2000-01-01')) a(id) JOIN (SELECT date_trunc('day', DATE '2000-01-01') AS id) b USING (id) GROUP BY ROLLUP(a.id)",
        "SELECT (id / 3) * 3 = 1 FROM (VALUES (1::numeric(4,2))) a(id) FULL JOIN (SELECT avg(1) OVER () AS id) b USING (id)",
        'SELECT * FROM (VALUES (1)) a("a.id") FULL JOIN (VALUES (1::bigint)) b("a.id") USING ("a.id")',
        'SELECT *, "a.a".* FROM (VALUES (1)) "a.a"("a.id") JOIN (VALUES (1::bigint)) b("a.id") USING ("a.id") ORDER BY "a.id"',
        "SELECT id / 2 FROM (VALUES (1)) a(id) JOIN (SELECT avg(1) AS id) b USING (id) GROUP BY b.id",
        "SELECT (id / 3) * 3 = 1 FROM (SELECT avg(1) AS id) a JOIN (SELECT avg(1) AS id) b USING (id) GROUP BY a.id",
        // 33. Transparent C11 AVG(int) compound GROUP BY/HAVING/ROLLUP/CUBE/GROUPING SETS/FULL JOIN
        // COALESCE, DISTINCT & compound duplicate ORDER BY equivalence, strict overload validation
        // in inferMergedExpressionType (preserving 42883/42804), and deferred catalog-table USING ownership
        "SELECT count(*) FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY id + 1 HAVING id + 1 > 0",
        "SELECT count(*) FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY a.id + 1 HAVING id + 1 > 0",
        "SELECT id + 1 = 2 FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY id + 1",
        "SELECT a.id + 1 = 2 FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY id + 1",
        "SELECT id + 1 = 2, count(*) FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY ROLLUP(id + 1) ORDER BY 1",
        "SELECT id + 1 = 2, count(*) FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY CUBE(id + 1) ORDER BY 1",
        "SELECT id + 1 = 2, count(*) FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY GROUPING SETS ((id + 1), ()) ORDER BY 1",
        "SELECT count(*) FROM (SELECT avg(1) AS id) a FULL JOIN (VALUES (1)) b(id) USING (id) GROUP BY id HAVING COALESCE(a.id, b.id) > 0",
        "SELECT id + 1 = 2, sum(count(*)) OVER () FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY id + 1",
        "SELECT DISTINCT id, a.id FROM (VALUES (1)) a(id) JOIN (VALUES (1)) b(id) USING (id) GROUP BY id ORDER BY id",
        "SELECT DISTINCT id = 1 AS x, a.id = 1 AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY id ORDER BY x",
        "SELECT a.id FROM (VALUES (1::numeric(2))) a(id) JOIN (SELECT div(1::float8, 2::float8) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::numeric(2))) a(id) JOIN (SELECT round(1::float8, 1) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::numeric(2))) a(id) JOIN (SELECT trunc(1::float8, 1) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::numeric(2))) a(id) JOIN (SELECT log(2::float8, 8::float8) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::numeric(2))) a(id) JOIN (SELECT 1::float8 % 2::float8 AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT NULLIF(1::int, DATE '2000-01-01') AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT COALESCE(1::int, DATE '2000-01-01') AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT CASE WHEN true THEN 1::int ELSE DATE '2000-01-01' END AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::numeric(2))) a(id) JOIN (SELECT acos('a'::text) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT width_bucket('a'::text, 0, 10, 5) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (DATE '2000-01-01')) a(id) JOIN (SELECT make_timestamp('a'::text, 1, 1, 0, 0, 0) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::numeric(2))) a(id) JOIN (SELECT EXTRACT(day FROM 1) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length(1) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::numeric(4,2))) a(id) JOIN (SELECT v AS id FROM qn) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::numeric(5,2))) a(id) JOIN (SELECT v AS id FROM qn) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::numeric(4,2))) a(id) JOIN (SELECT min(v) AS id FROM qn) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::numeric(4,2))) a(id) JOIN (SELECT abs(v) AS id FROM qn) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::numeric(4,2))) a(id) JOIN (SELECT -v AS id FROM qn) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::int)) a(id) JOIN (SELECT b AS id FROM qn) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::bigint)) a(id) JOIN (SELECT b AS id FROM qn) b USING (id) GROUP BY id",
        // 34. Unstripped-first C11 duplicate ORDER BY (div/round/%), correlated subqueries under
        // C11 GROUP BY id, windowed/DISTINCT/DISTINCT ON C11 duplicate ORDER BY provenance across
        // mapColumns, and boolean/array/DATE_PART/DATE_TRUNC/DATE_ADD overload guards
        "SELECT div(id, 1) AS x, div(id, 1) AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        "SELECT round(id, 1) AS x, round(id, 1) AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        "SELECT div(id, 1) AS x, div(id, 1) AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY id ORDER BY x",
        "SELECT DISTINCT div(id, 1) AS x, div(id, 1) AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        "SELECT count(*) FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY id ORDER BY (SELECT id)",
        "SELECT DISTINCT id = 1 AS x, a.id = 1 AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY a.id ORDER BY x",
        "SELECT DISTINCT ON (id) id AS x, a.id AS x FROM (VALUES (1)) a(id) JOIN (VALUES (1)) b(id) USING (id) ORDER BY id, x",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT ascii(true) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length(true) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT char_length(1 = 1) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT octet_length(ARRAY[1]) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length(1::int::boolean) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT strpos(true, 'a') AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (DATE '2000-01-01')) a(id) JOIN (SELECT to_timestamp(true, 'YYYY') AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT date_part(1, DATE '2000-01-01') AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT date_part(true, DATE '2000-01-01') AS id) b USING (id) GROUP BY id",
        // 35. Preserve orderCastTag (varchar vs text) in C11 ORDER BY normalization, traverse
        // structured window/aggregate orderOrigin & propagate C11 markers in mapOrderOrigin /
        // canonicalizeRelForOrder, positive text allowlist in inferMergedExpressionType, and
        // right-owner/coerced merged USING expressions in qualifyCorrelatedReferences
        "SELECT CAST(id AS varchar) AS x, CAST(id AS text) AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        "SELECT CAST(id AS varchar) AS x, CAST(a.id AS text) AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        "SELECT CAST(id AS varchar) AS x, CAST(id AS text) AS x, count(*) OVER () FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        "SELECT (id::varchar || 'a') AS x, (id::text || 'a') AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        "SELECT DISTINCT ON (id) CAST(id AS varchar) AS x, CAST(id AS text) AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY id, x",
        "SELECT count(id) OVER () AS x, count(a.id) OVER () AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT ascii(b) AS id FROM tb) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length(b) AS id FROM tb) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length(arr) AS id FROM tb) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length(t) AS id FROM tb) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT strpos(b, 'a') AS id FROM tb) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT date_part(b, DATE '2000-01-01') AS id FROM tb) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length(CASE WHEN true THEN true ELSE false END) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length(COALESCE(true, false)) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length((SELECT true)) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length(array_agg(1)) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length(to_json(1)) AS id) b USING (id) GROUP BY id",
        "SELECT (SELECT id) FROM (VALUES (1)) a(id) JOIN (VALUES (1::bigint)) b(id) USING (id) GROUP BY id",
        "SELECT (SELECT id / 2) FROM (VALUES (1)) a(id) JOIN (VALUES (1.00)) b(id) USING (id)",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length((SELECT 'a', 'b')) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length((SELECT CASE WHEN true THEN 'a' ELSE 'b' END)) AS id) b USING (id) GROUP BY id",
        "SELECT a.id FROM (VALUES (1::smallint)) a(id) JOIN (SELECT length((SELECT 'a' || 'b')) AS id) b USING (id) GROUP BY id",
      ];
      for (const sql of queries) {
        await runPair(sql);
      }
      // C11 AVG(int) DISTINCT/windowed/DISTINCT ON/correlated/compound ORDER BY equivalence
      // (Minnow formats avg(int) as compact "1"/"2" vs PG's 20-decimal string):
      expect(
        await executeObjects(
          db,
          "SELECT DISTINCT *, a.* FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY id",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT DISTINCT id, a.id FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY id ORDER BY id",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT id + 1 AS x, a.id + 1 AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT -id AS x, -a.id AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT id % 2 AS x, id % 2 AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT (SELECT id + x FROM (VALUES (1)) t(x)) AS v FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY id",
        ),
      ).toEqual([{ v: "2" }]);
      expect(
        await executeObjects(
          db,
          "SELECT id, a.id, count(*) OVER () FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY id",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT id + 1 AS x, a.id + 1 AS x, count(*) OVER () FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT id + sum(1) OVER () AS x, a.id + sum(1) OVER () AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT DISTINCT id + 1 AS x, a.id + 1 AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY a.id ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT DISTINCT -id AS x, -a.id AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) GROUP BY a.id ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT DISTINCT id + 1 AS x, a.id + 1 AS x, count(*) OVER () FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT DISTINCT ON (id) id, a.id FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY id",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT sum(id) OVER () AS x, sum(a.id) OVER () AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT avg(id) OVER () AS x, avg(a.id) OVER () AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT min(id) OVER () AS x, min(a.id) OVER () AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT sum(id + 1) OVER () AS x, sum(a.id + 1) OVER () AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT id + sum(id) OVER () AS x, a.id + sum(a.id) OVER () AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT DISTINCT sum(id) AS x, sum(a.id) AS x FROM (SELECT avg(1) AS id) a JOIN (VALUES (1)) b(id) USING (id) ORDER BY x",
        ),
      ).toHaveLength(1);
      expect(
        await executeObjects(
          db,
          "SELECT (SELECT id) AS v FROM (VALUES (1)) a(id) JOIN (SELECT avg(1) AS id) b USING (id) GROUP BY id",
        ),
      ).toEqual([{ v: "1" }]);
      // Quoted single-part "o.id" in windowed ORDER BY without a local column must NOT be hoisted,
      // outer-only aggregates inside correlated scalar subqueries (including nested catalog-backed
      // subquery arguments with shadowed column names), correlated subqueries over rolled-up
      // GROUPING SETS columns, and correlated quantified subqueries over aggregates must refuse with 0A000.
      for (const refusedSql of [
        'SELECT (SELECT row_number() OVER () ORDER BY "o.id") FROM (SELECT 1 AS id) o',
        'SELECT (SELECT max("o.id") FROM (SELECT 10 AS x) o) FROM (VALUES (7,2),(2,7)) o(id,"o.id") ORDER BY 1',
        'SELECT (SELECT max(o.id) FROM (SELECT 10 AS x) i) FROM (VALUES (7,2),(2,7)) o(id,"o.id") ORDER BY 1',
        'SELECT (SELECT max("o.id") FROM (SELECT 10 AS x) o ORDER BY count(*)) FROM (VALUES (7,2),(2,7)) o(id,"o.id") ORDER BY 1',
        'SELECT (SELECT t.m FROM (SELECT max("o.id") AS m FROM (SELECT 10 AS x) o) t) FROM (VALUES (7,2),(2,7)) o(id,"o.id") ORDER BY 1',
        'SELECT (SELECT max((SELECT o."o.id")) FROM (SELECT 1) i) FROM (VALUES (2),(7)) o("o.id") ORDER BY 1',
        'SELECT (SELECT max((SELECT o."o.id")) FROM (VALUES (1),(2)) i(x)) FROM (VALUES (2),(7)) o("o.id") ORDER BY 1',
        'SELECT (SELECT max((SELECT id)) FROM (SELECT id AS x FROM qv) i) FROM (VALUES (2,7),(7,2)) o(id,"o.id") ORDER BY 1',
        'SELECT (SELECT max((SELECT o."o.id")+x) FROM (VALUES (1),(2)) i(x)) FROM (VALUES (2),(7)) o(id) ORDER BY 1',
        'SELECT (SELECT max((SELECT count(*) FROM qv j WHERE k=o."o.id")) FROM (SELECT 1 AS x) i) FROM (VALUES (1),(7)) o("o.id") ORDER BY 1',
        'SELECT (SELECT max((SELECT count(*) FROM qv j WHERE k=o."o.id")) FROM (VALUES (1),(2)) i(x)) FROM (VALUES (1),(7)) o("o.id") ORDER BY 1',
        'SELECT (SELECT max((SELECT count(*) FROM qk j WHERE k=o."o.id")) FROM (SELECT 1 AS k) i) FROM (VALUES (1),(7)) o("o.id") ORDER BY 1',
        'SELECT (SELECT max((SELECT count(*) FROM qk j WHERE k=o."o.id")) FROM (VALUES (1),(2)) i(k)) FROM (VALUES (1),(7)) o("o.id") ORDER BY 1',
        'SELECT (SELECT max((SELECT count(*) FROM (SELECT k FROM qk) j WHERE j.k=o."o.id")) FROM (VALUES (1),(2)) i(k)) FROM (VALUES (1),(7)) o("o.id") ORDER BY 1',
        "SELECT id, (SELECT count(*) FROM (VALUES (1),(2)) i(x) WHERE i.x=o.id), count(*) FROM (VALUES (1),(1)) o(id) GROUP BY ROLLUP(id) ORDER BY 1",
        "SELECT id, (SELECT count(*) FROM (VALUES (1),(2)) i(x) WHERE i.x=o.id), count(*) FROM (VALUES (1),(1)) o(id) GROUP BY CUBE(id) ORDER BY 1",
        "SELECT id, (SELECT count(*) FROM (VALUES (1),(2)) i(x) WHERE i.x=o.id), count(*) FROM (VALUES (1),(1)) o(id) GROUP BY GROUPING SETS ((),(id)) ORDER BY 1",
        "SELECT id, count(*) IN (SELECT i.x FROM (VALUES (1),(2)) i(x) WHERE i.x=o.id), count(*) FROM (VALUES (1,1),(1,2),(2,3)) o(id,n) GROUP BY id ORDER BY 1,2",
      ]) {
        await expect(
          db.execute(refusedSql),
          `must not hoist quoted "o.id": ${refusedSql}`,
        ).rejects.toMatchObject({
          sqlState: "0A000",
        });
      }
    } finally {
      await db.close();
    }
  }, 60_000);
});
