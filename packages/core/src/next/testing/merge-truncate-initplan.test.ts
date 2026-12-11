/** PGlite differential tests for MERGE INTO, TRUNCATE, CTAS, initPlan scalar subqueries,
 * WITH ... DML, and ON CONFLICT DO REPLACE / DO UPDATE on the 1.0 MinnowDatabaseClient. */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

async function openPair(capBytes = 64 << 20) {
  const owner = await publicOwner({ capBytes });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const pg = new PGlite();
  await pg.waitReady;
  const both = async (sql: string, params: readonly unknown[] = []) => {
    const [actual, expected] = await Promise.all([
      db.query(sql, params as never),
      pg.query(sql, [...params]),
    ]);
    return { actual: actual.rows(), expected: expected.rows };
  };
  const execBoth = async (sql: string, params: readonly unknown[] = []) => {
    const [actual, expected] = await Promise.all([
      db.execute(sql, params as never),
      pg.query(sql, [...params]),
    ]);
    return { actual: actual.rows(), expected: expected.rows };
  };
  const expectSameRows = async (sql: string, params: readonly unknown[] = []) => {
    const { actual, expected } = await both(sql, params);
    expect(actual).toEqual(expected);
    return actual;
  };
  const expectSameExecRows = async (sql: string, params: readonly unknown[] = []) => {
    const { actual, expected } = await execBoth(sql, params);
    expect(actual).toEqual(expected);
    return actual;
  };
  const close = async () => {
    await owner.close();
    await pg.close();
    expect(owner.core.harness.governor.usedBytes).toBe(0);
    expect(owner.core.spill.bytesInUse).toBe(0);
  };
  return { owner, db, pg, both, execBoth, expectSameRows, expectSameExecRows, close };
}

describe("Wave 9 Lane 3: MERGE INTO", () => {
  it("matches PGlite on UPDATE, INSERT, DELETE, DO NOTHING, and multi-branch WHEN clauses", async () => {
    const h = await openPair();
    try {
      await h.execBoth(
        "CREATE TABLE keyed (name TEXT PRIMARY KEY, score INTEGER NOT NULL, bonus INTEGER)",
      );
      await h.execBoth(
        "INSERT INTO keyed (name, score, bonus) VALUES ('a', 10, 1), ('b', 20, 2), ('c', 30, 3), ('z', 5, NULL)",
      );

      // Feature-matrix mutation.merge example
      await h.execBoth(
        "MERGE INTO keyed k USING (SELECT 'z' AS name, 9 AS score) s ON k.name = s.name WHEN MATCHED THEN UPDATE SET score = s.score WHEN NOT MATCHED THEN INSERT (name, score) VALUES (s.name, s.score)",
      );
      await h.expectSameRows("SELECT name, score, bonus FROM keyed ORDER BY name");

      // Multi-branch WHEN MATCHED (DELETE / DO NOTHING / UPDATE) and WHEN NOT MATCHED (DO NOTHING / INSERT)
      await h.execBoth(
        `MERGE INTO keyed k
         USING (
           SELECT 'a' AS name, 0 AS score, 10 AS bonus
           UNION ALL SELECT 'b', 999, 20
           UNION ALL SELECT 'c', 35, 30
           UNION ALL SELECT 'skip_new', -1, 0
           UNION ALL SELECT 'd', 40, 4
         ) s
         ON k.name = s.name
         WHEN MATCHED AND s.score = 0 THEN DELETE
         WHEN MATCHED AND s.score > 500 THEN DO NOTHING
         WHEN MATCHED THEN UPDATE SET score = s.score, bonus = k.bonus + s.bonus
         WHEN NOT MATCHED AND s.score < 0 THEN DO NOTHING
         WHEN NOT MATCHED THEN INSERT (name, score, bonus) VALUES (s.name, s.score, s.bonus)`,
      );
      await h.expectSameRows("SELECT name, score, bonus FROM keyed ORDER BY name");
    } finally {
      await h.close();
    }
  });

  it("rejects duplicate target row mutations with SQLSTATE 21000, while allowing DO NOTHING before UPDATE", async () => {
    const h = await openPair();
    try {
      await h.execBoth("CREATE TABLE items (id INTEGER PRIMARY KEY, qty INTEGER NOT NULL)");
      await h.execBoth("INSERT INTO items VALUES (1, 10), (2, 20)");

      // Two source rows updating the same target row -> 21000
      const dupUpdate = `
        MERGE INTO items t
        USING (SELECT 1 AS id, 5 AS d UNION ALL SELECT 1, 7) s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET qty = t.qty + s.d
      `;
      await expect(h.db.execute(dupUpdate)).rejects.toMatchObject({ sqlState: "21000" });
      await expect(h.pg.query(dupUpdate)).rejects.toMatchObject({ code: "21000" });
      await h.expectSameRows("SELECT * FROM items ORDER BY id");

      // Update then delete on same target row -> 21000
      const dupUpdateDelete = `
        MERGE INTO items t
        USING (SELECT 1 AS id, 1 AS op UNION ALL SELECT 1, 2) s
        ON t.id = s.id
        WHEN MATCHED AND s.op = 1 THEN UPDATE SET qty = 99
        WHEN MATCHED AND s.op = 2 THEN DELETE
      `;
      await expect(h.db.execute(dupUpdateDelete)).rejects.toMatchObject({ sqlState: "21000" });
      await expect(h.pg.query(dupUpdateDelete)).rejects.toMatchObject({ code: "21000" });
      await h.expectSameRows("SELECT * FROM items ORDER BY id");

      // First source row hits DO NOTHING, second source row updates -> allowed
      const nothingThenUpdate = `
        MERGE INTO items t
        USING (SELECT 1 AS id, 0 AS d UNION ALL SELECT 1, 5) s
        ON t.id = s.id
        WHEN MATCHED AND s.d = 0 THEN DO NOTHING
        WHEN MATCHED THEN UPDATE SET qty = t.qty + s.d
      `;
      await h.execBoth(nothingThenUpdate);
      await h.expectSameRows("SELECT * FROM items ORDER BY id");
    } finally {
      await h.close();
    }
  });

  it("enforces CHECK, NOT NULL, UNIQUE, generated columns, FKs, parameters, and initPlans", async () => {
    const h = await openPair();
    try {
      await h.execBoth("CREATE TABLE parents (id INTEGER PRIMARY KEY)");
      await h.execBoth("INSERT INTO parents VALUES (1), (2)");
      await h.execBoth(
        `CREATE TABLE products (
          id INTEGER PRIMARY KEY,
          sku TEXT UNIQUE NOT NULL,
          price INTEGER NOT NULL CHECK (price > 0),
          doubled INTEGER GENERATED ALWAYS AS (price * 2) STORED,
          parent_id INTEGER REFERENCES parents(id)
        )`,
      );
      await h.execBoth(
        "INSERT INTO products (id, sku, price, parent_id) VALUES (1, 'A', 10, 1), (2, 'B', 20, 2)",
      );

      // Valid MERGE with parameters + initPlan + generated column recomputation
      await h.execBoth(
        `MERGE INTO products p
         USING (SELECT 1 AS id, 'A' AS sku, 15 AS price, 2 AS pid UNION ALL SELECT 3, 'C', 30, 1) s
         ON p.id = s.id
         WHEN MATCHED THEN UPDATE SET price = s.price + $1, parent_id = s.pid
         WHEN NOT MATCHED THEN INSERT (id, sku, price, parent_id) VALUES (s.id, s.sku, (SELECT MAX(price) FROM products) + s.price, s.pid)`,
        [5],
      );
      await h.expectSameRows("SELECT id, sku, price, doubled, parent_id FROM products ORDER BY id");

      // CHECK violation -> 23514 (atomic rollback)
      const badCheck = `
        MERGE INTO products p
        USING (SELECT 1 AS id, -5 AS price UNION ALL SELECT 2, 100) s
        ON p.id = s.id
        WHEN MATCHED THEN UPDATE SET price = s.price
      `;
      await expect(h.db.execute(badCheck)).rejects.toMatchObject({ sqlState: "23514" });
      await expect(h.pg.query(badCheck)).rejects.toMatchObject({ code: "23514" });
      await h.expectSameRows("SELECT id, sku, price, doubled, parent_id FROM products ORDER BY id");

      // UNIQUE violation -> 23505
      const badUnique = `
        MERGE INTO products p
        USING (SELECT 4 AS id, 'A' AS sku, 50 AS price, 1 AS pid) s
        ON p.id = s.id
        WHEN NOT MATCHED THEN INSERT (id, sku, price, parent_id) VALUES (s.id, s.sku, s.price, s.pid)
      `;
      await expect(h.db.execute(badUnique)).rejects.toMatchObject({ sqlState: "23505" });
      await expect(h.pg.query(badUnique)).rejects.toMatchObject({ code: "23505" });

      // FK violation -> 23503
      const badFk = `
        MERGE INTO products p
        USING (SELECT 1 AS id, 999 AS pid) s
        ON p.id = s.id
        WHEN MATCHED THEN UPDATE SET parent_id = s.pid
      `;
      await expect(h.db.execute(badFk)).rejects.toMatchObject({ sqlState: "23503" });
      await expect(h.pg.query(badFk)).rejects.toMatchObject({ code: "23503" });
      await h.expectSameRows("SELECT id, sku, price, doubled, parent_id FROM products ORDER BY id");
    } finally {
      await h.close();
    }
  });

  it("fires BEFORE and AFTER triggers identically to PostgreSQL and rolls back atomically", async () => {
    const h = await openPair();
    try {
      await h.execBoth("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)");
      await h.execBoth("CREATE TABLE audit_log (tag TEXT, a INTEGER, b INTEGER)");
      await h.execBoth("INSERT INTO accounts VALUES (1, 100), (2, 200)");

      // Install matching triggers on Minnow and PGlite
      await h.db.execute(
        `CREATE TRIGGER trg_bi BEFORE INSERT ON accounts FOR EACH ROW BEGIN
          INSERT INTO audit_log VALUES ('bi', NEW.id, NEW.balance);
        END`,
      );
      await h.db.execute(
        `CREATE TRIGGER trg_ai AFTER INSERT ON accounts FOR EACH ROW BEGIN
          INSERT INTO audit_log VALUES ('ai', NEW.id, NEW.balance);
        END`,
      );
      await h.db.execute(
        `CREATE TRIGGER trg_bu BEFORE UPDATE ON accounts FOR EACH ROW BEGIN
          INSERT INTO audit_log VALUES ('bu', OLD.balance, NEW.balance);
        END`,
      );
      await h.db.execute(
        `CREATE TRIGGER trg_au AFTER UPDATE ON accounts FOR EACH ROW BEGIN
          INSERT INTO audit_log VALUES ('au', OLD.balance, NEW.balance);
        END`,
      );
      await h.db.execute(
        `CREATE TRIGGER trg_ad AFTER DELETE ON accounts FOR EACH ROW BEGIN
          INSERT INTO audit_log VALUES ('ad', OLD.id, OLD.balance);
        END`,
      );

      await h.pg.exec(`
        CREATE FUNCTION f_bi() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_log VALUES ('bi', NEW.id, NEW.balance); RETURN NEW; END $$;
        CREATE FUNCTION f_ai() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_log VALUES ('ai', NEW.id, NEW.balance); RETURN NEW; END $$;
        CREATE FUNCTION f_bu() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_log VALUES ('bu', OLD.balance, NEW.balance); RETURN NEW; END $$;
        CREATE FUNCTION f_au() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_log VALUES ('au', OLD.balance, NEW.balance); RETURN NEW; END $$;
        CREATE FUNCTION f_ad() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_log VALUES ('ad', OLD.id, OLD.balance); RETURN OLD; END $$;
        CREATE TRIGGER trg_bi BEFORE INSERT ON accounts FOR EACH ROW EXECUTE FUNCTION f_bi();
        CREATE TRIGGER trg_ai AFTER INSERT ON accounts FOR EACH ROW EXECUTE FUNCTION f_ai();
        CREATE TRIGGER trg_bu BEFORE UPDATE ON accounts FOR EACH ROW EXECUTE FUNCTION f_bu();
        CREATE TRIGGER trg_au AFTER UPDATE ON accounts FOR EACH ROW EXECUTE FUNCTION f_au();
        CREATE TRIGGER trg_ad AFTER DELETE ON accounts FOR EACH ROW EXECUTE FUNCTION f_ad();
      `);

      await h.execBoth(`
        MERGE INTO accounts a
        USING (
          SELECT 1 AS id, 150 AS bal
          UNION ALL SELECT 2, -1
          UNION ALL SELECT 3, 300
        ) s
        ON a.id = s.id
        WHEN MATCHED AND s.bal < 0 THEN DELETE
        WHEN MATCHED THEN UPDATE SET balance = s.bal
        WHEN NOT MATCHED THEN INSERT (id, balance) VALUES (s.id, s.bal)
      `);

      await h.expectSameRows("SELECT id, balance FROM accounts ORDER BY id");
      await h.expectSameRows("SELECT tag, a, b FROM audit_log ORDER BY tag, a, b");

      // Savepoint rollback undoes both MERGE and trigger writes
      await h.execBoth("BEGIN");
      await h.execBoth("SAVEPOINT sp1");
      await h.execBoth(`
        MERGE INTO accounts a
        USING (SELECT 1 AS id, 999 AS bal) s
        ON a.id = s.id
        WHEN MATCHED THEN UPDATE SET balance = s.bal
      `);
      await h.execBoth("ROLLBACK TO SAVEPOINT sp1");
      await h.execBoth("COMMIT");
      await h.expectSameRows("SELECT id, balance FROM accounts ORDER BY id");
      await h.expectSameRows("SELECT tag, a, b FROM audit_log ORDER BY tag, a, b");
    } finally {
      await h.close();
    }
  });

  it("enforces tight memory cap with SQLSTATE 53200 and zero leaked bytes, and respects AbortSignal", async () => {
    // 24 MiB accommodates startup + write owner minimum (~19.3 MiB) while leaving tight headroom;
    // a 16 MiB string parameter in MERGE / initPlan must reject with 53200 and zero leaks.
    const owner = await publicOwner({ capBytes: 24 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE tiny (id INTEGER PRIMARY KEY, v TEXT)");
      const huge = "x".repeat(16 << 20);
      await expect(
        db.execute(
          "MERGE INTO tiny t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = $1 WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, $1)",
          [huge],
        ),
      ).rejects.toMatchObject({ sqlState: "53200" });

      // Also verify tight cap on initPlan scalar subquery with zero leaks
      await expect(db.query("SELECT (SELECT $1::text) AS big", [huge])).rejects.toMatchObject({
        sqlState: "53200",
      });

      // Already-aborted signal cancels MERGE cleanly with zero leaks
      const controller = new AbortController();
      controller.abort(new Error("cancelled"));
      await expect(
        db.execute(
          "MERGE INTO tiny t USING (SELECT 1 AS id, 'ok' AS v) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
          [],
          { signal: controller.signal },
        ),
      ).rejects.toThrow();
    } finally {
      await owner.close();
      expect(owner.core.harness.governor.usedBytes).toBe(0);
      expect(owner.core.spill.bytesInUse).toBe(0);
    }
  });
});

describe("Wave 9 Lane 3: TRUNCATE and CTAS", () => {
  it("executes TRUNCATE atomically with FK refusal, index clearing, and rollback/savepoint recovery", async () => {
    const h = await openPair();
    try {
      await h.execBoth("CREATE TABLE parent (id INTEGER PRIMARY KEY, code TEXT UNIQUE)");
      await h.execBoth(
        "CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id))",
      );
      await h.execBoth("INSERT INTO parent VALUES (1, 'p1'), (2, 'p2')");
      await h.execBoth("INSERT INTO child VALUES (10, 1)");

      // Refused when referenced by another table's FK -> 0A000
      await expect(h.db.execute("TRUNCATE TABLE parent")).rejects.toMatchObject({
        sqlState: "0A000",
      });
      await expect(h.pg.query("TRUNCATE TABLE parent")).rejects.toMatchObject({ code: "0A000" });

      // Child truncates cleanly inside savepoint and rolls back cleanly
      await h.execBoth("BEGIN");
      await h.execBoth("SAVEPOINT before_trunc");
      await h.execBoth("TRUNCATE TABLE child");
      await h.expectSameRows("SELECT * FROM child ORDER BY id");
      await h.execBoth("ROLLBACK TO SAVEPOINT before_trunc");
      await h.expectSameRows("SELECT * FROM child ORDER BY id");
      await h.execBoth("TRUNCATE TABLE child");
      await h.execBoth("COMMIT");
      await h.expectSameRows("SELECT * FROM child ORDER BY id");

      // Re-inserting previously existing PKs after TRUNCATE works (indexes cleared)
      await h.execBoth("INSERT INTO child VALUES (10, 2)");
      await h.expectSameRows("SELECT * FROM child ORDER BY id");

      // Standalone autocommit TRUNCATE on table without incoming FKs
      await h.execBoth("CREATE TABLE keyed (name TEXT PRIMARY KEY, score INTEGER)");
      await h.execBoth("INSERT INTO keyed VALUES ('z', 3), ('a', 1)");
      await h.execBoth("TRUNCATE TABLE keyed");
      await h.expectSameRows("SELECT * FROM keyed ORDER BY name");
      await h.execBoth("INSERT INTO keyed VALUES ('z', 99)");
      await h.expectSameRows("SELECT * FROM keyed ORDER BY name");
    } finally {
      await h.close();
    }
  });

  it("executes CREATE TABLE AS SELECT atomically in autocommit, transactions, IF NOT EXISTS, and WITH NO DATA", async () => {
    const h = await openPair();
    try {
      await h.execBoth("CREATE TABLE src (id INTEGER PRIMARY KEY, region TEXT, amount INTEGER)");
      await h.execBoth("INSERT INTO src VALUES (1, 'west', 10), (2, 'east', 25), (3, 'west', 15)");

      // Autocommit CTAS (matches feature-matrix ddl.create-table-as-select)
      await h.execBoth("CREATE TABLE copied AS SELECT region FROM src");
      await h.expectSameRows("SELECT region FROM copied ORDER BY region");

      // IF NOT EXISTS no-op
      await h.execBoth("CREATE TABLE IF NOT EXISTS copied AS SELECT region FROM src");
      await h.expectSameRows("SELECT region FROM copied ORDER BY region");

      // Duplicate without IF NOT EXISTS -> 42P07
      await expect(
        h.db.execute("CREATE TABLE copied AS SELECT region FROM src"),
      ).rejects.toMatchObject({ sqlState: "42P07" });

      // WITH NO DATA creates empty table with inferred schema
      await h.execBoth(
        "CREATE TABLE empty_copy AS SELECT id, region, amount FROM src WITH NO DATA",
      );
      await h.expectSameRows("SELECT * FROM empty_copy");
      await h.execBoth("INSERT INTO empty_copy VALUES (9, 'north', 42)");
      await h.expectSameRows("SELECT * FROM empty_copy");

      // Failed SELECT rolls back CREATE TABLE atomically
      await expect(
        h.db.execute("CREATE TABLE failed_copy AS SELECT id, 10 / (id - 2) AS q FROM src"),
      ).rejects.toMatchObject({ sqlState: "22012" });
      await expect(h.db.query("SELECT * FROM failed_copy")).rejects.toMatchObject({
        sqlState: "42P01",
      });

      // Explicit transaction + rollback undoes CTAS
      await h.execBoth("BEGIN");
      await h.execBoth(
        "CREATE TABLE tx_copy AS SELECT region, SUM(amount)::int AS total FROM src GROUP BY region",
      );
      await h.expectSameRows("SELECT region, total FROM tx_copy ORDER BY region");
      await h.execBoth("ROLLBACK");
      await expect(h.db.query("SELECT * FROM tx_copy")).rejects.toMatchObject({
        sqlState: "42P01",
      });
    } finally {
      await h.close();
    }
  });
});

describe("Wave 9 Lane 3: initPlan scalar subqueries, WITH ... DML, and Upsert", () => {
  let shared: Awaited<ReturnType<typeof openPair>>;

  beforeAll(async () => {
    shared = await openPair();
    await shared.execBoth(
      "CREATE TABLE rows (id INTEGER PRIMARY KEY, region TEXT, amount INTEGER)",
    );
    await shared.execBoth(
      "INSERT INTO rows VALUES (1, 'north', 10), (2, 'south', 30), (3, 'east', 20)",
    );
    await shared.execBoth(
      "CREATE TABLE keyed (name TEXT PRIMARY KEY, score INTEGER, bonus INTEGER)",
    );
    await shared.execBoth("INSERT INTO keyed VALUES ('x', 10, 1), ('y', 25, 2), ('w', 15, 3)");
  });

  afterAll(async () => {
    await shared.close();
  });

  it("matches PGlite on scalar subqueries in SELECT, WHERE, UPDATE SET, INSERT VALUES, and nested initPlans", async () => {
    // select.scalar-subquery
    await shared.expectSameRows("SELECT (SELECT MAX(amount) FROM rows) AS peak FROM rows LIMIT 1");
    // where.scalar-subquery
    await shared.expectSameRows(
      "SELECT region FROM rows WHERE amount > (SELECT AVG(amount) FROM rows) ORDER BY region",
    );
    // Nested uncorrelated scalar subquery (initPlan reading earlier initPlan)
    await shared.expectSameRows(
      "SELECT (SELECT region FROM rows WHERE amount = (SELECT MAX(amount) FROM rows)) AS top_region",
    );
    // 0 rows -> NULL
    await shared.expectSameRows(
      "SELECT (SELECT region FROM rows WHERE amount > 9999) AS empty_scalar",
    );
    // >= 2 rows -> SQLSTATE 21000 (exact boundary of 2 rows)
    await expect(
      shared.db.query("SELECT (SELECT region FROM rows LIMIT 2) AS too_many"),
    ).rejects.toMatchObject({ sqlState: "21000" });
    await expect(
      shared.pg.query("SELECT (SELECT region FROM rows LIMIT 2) AS too_many"),
    ).rejects.toMatchObject({ code: "21000" });

    // Parameterized scalar subquery
    await shared.expectSameRows(
      "SELECT region FROM rows WHERE amount >= (SELECT amount FROM rows WHERE region = $1) ORDER BY region",
      ["east"],
    );

    // mutation.update-subquery-assignment
    await shared.execBoth(
      "UPDATE keyed SET bonus = (SELECT MAX(score) FROM keyed) + (SELECT COUNT(*) FROM keyed k WHERE k.score > keyed.score) WHERE name = 'x'",
    );
    await shared.expectSameRows("SELECT name, score, bonus FROM keyed ORDER BY name");

    // mutation.insert-subquery-value
    await shared.execBoth(
      "INSERT INTO keyed (name, score) VALUES ('q', (SELECT MAX(score) + 1 FROM keyed))",
    );
    await shared.expectSameRows("SELECT name, score, bonus FROM keyed ORDER BY name");
  });

  it("supports WITH ... DELETE / UPDATE / INSERT and ON CONFLICT DO REPLACE", async () => {
    // mutation.with-cte
    await shared.expectSameExecRows(
      "WITH totals AS (SELECT MAX(score) AS top FROM keyed) DELETE FROM keyed WHERE score >= (SELECT top FROM totals) RETURNING name",
    );
    await shared.expectSameRows("SELECT name, score, bonus FROM keyed ORDER BY name");

    // WITH ... UPDATE
    await shared.expectSameExecRows(
      "WITH bump AS (SELECT MIN(score) AS lo FROM keyed) UPDATE keyed SET bonus = bonus + (SELECT lo FROM bump) WHERE name = 'w' RETURNING name, bonus",
    );
    await shared.expectSameRows("SELECT name, score, bonus FROM keyed ORDER BY name");

    // WITH ... INSERT
    await shared.expectSameExecRows(
      "WITH next_row AS (SELECT 'm' AS name, MAX(score) + 5 AS score FROM keyed) INSERT INTO keyed (name, score) SELECT name, score FROM next_row RETURNING name, score",
    );
    await shared.expectSameRows("SELECT name, score, bonus FROM keyed ORDER BY name");

    // mutation.upsert-replace (Minnow extension)
    const replaced = await shared.db.execute(
      "INSERT INTO keyed (name, score, bonus) VALUES ('x', 50, 9) ON CONFLICT (name) DO REPLACE RETURNING name, score, bonus",
    );
    expect(replaced.rows()).toEqual([{ name: "x", score: 50, bonus: 9 }]);
    await shared.pg.query(
      "INSERT INTO keyed (name, score, bonus) VALUES ('x', 50, 9) ON CONFLICT (name) DO UPDATE SET score = EXCLUDED.score, bonus = EXCLUDED.bonus",
    );
    await shared.expectSameRows("SELECT name, score, bonus FROM keyed ORDER BY name");

    // Key-only table DO REPLACE
    await shared.db.execute("CREATE TABLE key_only (id INTEGER PRIMARY KEY)");
    await shared.db.execute("INSERT INTO key_only VALUES (1)");
    const keyOnlyReplaced = await shared.db.execute(
      "INSERT INTO key_only VALUES (1) ON CONFLICT (id) DO REPLACE RETURNING id",
    );
    expect(keyOnlyReplaced.rows()).toEqual([{ id: 1 }]);

    // Qualified ON CONFLICT DO UPDATE matches PGlite; unqualified stays 42702 (PG law / R21)
    await shared.execBoth(
      "INSERT INTO keyed (name, score) VALUES ('x', 2) ON CONFLICT (name) DO UPDATE SET score = keyed.score + EXCLUDED.score",
    );
    await shared.expectSameRows("SELECT name, score, bonus FROM keyed ORDER BY name");
    await expect(
      shared.db.execute(
        "INSERT INTO keyed (name, score) VALUES ('x', 2) ON CONFLICT (name) DO UPDATE SET score = score + EXCLUDED.score",
      ),
    ).rejects.toMatchObject({ sqlState: "42702" });
    await expect(
      shared.pg.query(
        "INSERT INTO keyed (name, score) VALUES ('x', 2) ON CONFLICT (name) DO UPDATE SET score = score + EXCLUDED.score",
      ),
    ).rejects.toMatchObject({ code: "42702" });
  });
});
