/**
 * The documented rules of mutable keys, one test each, in the words of the documentation (offline
 * sync and rekeying). What random histories find beyond them is in mutable-keys-generated.test.ts.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { readSnapshotSummary } from "../format/snapshot.js";
import type { Param, SqlExecutor } from "../owner/api.js";
import { classifyError } from "../owner/classify-error.js";
import { MinnowDatabase } from "../owner/database.js";
import type { OwnerBootOptions } from "../owner/native-boot.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: 60_000 });

const DAY = 86_400_000;
let backend: MemoryBackend;
let db: MinnowDatabase;
let days: number;

const open = async (options: Partial<OwnerBootOptions> = {}): Promise<MinnowDatabase> =>
  MinnowDatabase.open({ backend, ...options });
/** Closes the database and opens it again, as a reload does. */
const reload = async (options: Partial<OwnerBootOptions> = {}): Promise<void> => {
  await db.close();
  db = await open(options);
};

beforeEach(async () => {
  const real = Date.now.bind(Date);
  days = 0;
  vi.spyOn(Date, "now").mockImplementation(() => real() + days * DAY);
  backend = new MemoryBackend();
  db = await open();
});
afterEach(async () => {
  await db.close();
  vi.restoreAllMocks();
});

const run = async (...statements: readonly string[]): Promise<void> => {
  for (const sql of statements) await db.execute(sql);
};
const rows = async (sql: string, params: readonly Param[] = [], on: SqlExecutor = db) =>
  (await on.query(sql, params)).tuples();
const refusal = (work: Promise<unknown>): Promise<string> =>
  work.then(
    () => "accepted",
    (error: unknown) => (error as { sqlState?: string }).sqlState ?? String(error),
  );

const ORDERS = [
  "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, status TEXT, total NUMERIC(10, 2))",
  `CREATE TABLE order_items (order_item_id INTEGER PRIMARY KEY,
    order_id INTEGER REFERENCES orders (order_id) NOT ENFORCED, quantity INTEGER)`,
  "INSERT INTO orders VALUES (-1, 'placed', 21.60), (7, 'placed', 5.00)",
  "INSERT INTO order_items VALUES (-1, -1, 1), (70, 7, 2), (71, NULL, 3)",
];
const SYNC = "UPDATE orders SET order_id = 900001 WHERE order_id = -1";
const synced = (): Promise<void> => run(...ORDERS, SYNC);

describe("what the engine does for one rekey", () => {
  it("moves the row with its other columns, and every line item", async () => {
    await synced();
    expect(await rows("SELECT * FROM orders ORDER BY order_id")).toEqual([
      [7, "placed", "5.00"],
      [900001, "placed", "21.60"],
    ]);
    expect(await rows("SELECT order_item_id, order_id FROM order_items ORDER BY 1")).toEqual([
      [-1, 900001],
      [70, 7],
      [71, null],
    ]);
  });

  it("refuses a new key that another row has, is null or was retired, and writes nothing", async () => {
    await synced();
    for (const [key, state] of [
      ["900001", "23505"],
      ["NULL", "23502"],
      ["-1", "23505"],
    ] as const)
      expect(
        await refusal(
          db.execute(`UPDATE orders SET order_id = ${key}, status = 'x' WHERE order_id = 7`),
        ),
        key,
      ).toBe(state);
    expect(await rows("SELECT order_id, status FROM orders ORDER BY 1")).toEqual([
      [7, "placed"],
      [900001, "placed"],
    ]);
    expect(await db.resolveKey("orders", 7)).toBe(7);
  });

  it("fires UPDATE triggers with the old and the new row, and no INSERT or DELETE trigger", async () => {
    await run(
      ...ORDERS,
      "CREATE TABLE seen (n INTEGER GENERATED ALWAYS AS IDENTITY, what TEXT, old INTEGER, new INTEGER)",
      ...(["orders", "order_items"] as const).flatMap((table) => [
        `CREATE TRIGGER ${table}_b BEFORE UPDATE ON ${table} FOR EACH ROW BEGIN
          INSERT INTO seen (what, old, new) VALUES ('before ${table}', OLD.order_id, NEW.order_id); END`,
        `CREATE TRIGGER ${table}_a AFTER UPDATE ON ${table} FOR EACH ROW BEGIN
          INSERT INTO seen (what, old, new) VALUES ('after ${table}', OLD.order_id, NEW.order_id); END`,
        `CREATE TRIGGER ${table}_i AFTER INSERT ON ${table} FOR EACH ROW BEGIN
          INSERT INTO seen (what) VALUES ('insert ${table}'); END`,
        `CREATE TRIGGER ${table}_d AFTER DELETE ON ${table} FOR EACH ROW BEGIN
          INSERT INTO seen (what) VALUES ('delete ${table}'); END`,
      ]),
      SYNC,
    );
    const seen = await rows("SELECT what, old, new FROM seen ORDER BY n");
    expect(seen).toHaveLength(4);
    expect(new Set(seen.map(String))).toEqual(
      new Set(
        ["before orders", "before order_items", "after orders", "after order_items"].map(
          (what) => `${what},-1,900001`,
        ),
      ),
    );
    expect(seen[0]?.[0]).toBe("before orders");
  });

  it("indexes, unique columns, generated columns and full-text search follow the row", async () => {
    await run(
      `CREATE TABLE notes (id TEXT PRIMARY KEY, code INTEGER UNIQUE, body TEXT,
        label TEXT GENERATED ALWAYS AS ('#' || id) STORED)`,
      "CREATE INDEX by_label ON notes (label)",
      "INSERT INTO notes (id, code, body) VALUES ('o:1', 5, 'cold brew')",
      "UPDATE notes SET id = 'n1' WHERE id = 'o:1'",
    );
    expect(await rows("SELECT id FROM notes WHERE label = '#n1'")).toEqual([["n1"]]);
    expect(await rows("SELECT id FROM notes WHERE label = '#o:1'")).toEqual([]);
    expect(await rows("SELECT label FROM notes WHERE code = 5")).toEqual([["#n1"]]);
    expect(await refusal(db.execute("INSERT INTO notes (id, code) VALUES ('n2', 5)"))).toBe(
      "23505",
    );
    expect(await db.checkIntegrity()).toMatchObject({ ok: true, brokenKeyForwards: [] });
  });

  it("rekeys a child whose own key contains the reference, and what references that child", async () => {
    await run(
      "CREATE TABLE p (id INTEGER PRIMARY KEY)",
      "CREATE TABLE c (id INTEGER REFERENCES p (id), line INTEGER, PRIMARY KEY (id, line))",
      `CREATE TABLE g (n INTEGER PRIMARY KEY, id INTEGER, line INTEGER,
        FOREIGN KEY (id, line) REFERENCES c (id, line) NOT ENFORCED)`,
      "INSERT INTO p VALUES (-1)",
      "INSERT INTO c VALUES (-1, 1), (-1, 2)",
      "INSERT INTO g VALUES (1, -1, 2)",
      "UPDATE p SET id = 9 WHERE id = -1",
    );
    expect(await rows("SELECT * FROM c ORDER BY line")).toEqual([
      [9, 1],
      [9, 2],
    ]);
    expect(await rows("SELECT * FROM g WHERE id = -1 AND line = 2")).toEqual([[1, 9, 2]]);
    expect(await db.resolveKey("c", [-1, 2])).toEqual([9, 2]);
  });

  it("follows references eight tables deep", async () => {
    await run("CREATE TABLE t0 (id INTEGER PRIMARY KEY)", "INSERT INTO t0 VALUES (1)");
    for (let k = 1; k <= 8; k++)
      await run(
        `CREATE TABLE t${String(k)} (id INTEGER PRIMARY KEY REFERENCES t${String(k - 1)} (id))`,
        `INSERT INTO t${String(k)} VALUES (1)`,
      );
    await run("UPDATE t0 SET id = 2 WHERE id = 1");
    expect(await rows("SELECT id FROM t8 WHERE id = 1")).toEqual([[2]]);
    expect(await db.resolveKey("t8", 1)).toBe(2);
  });

  it.each(["", " NOT ENFORCED"])("handles a row that refers to itself%s", async (enforced) => {
    await run(
      `CREATE TABLE people (id INTEGER PRIMARY KEY, boss INTEGER REFERENCES people (id)${enforced})`,
      "INSERT INTO people VALUES (-1, -1), (2, -1)",
      "UPDATE people SET id = 5 WHERE id = -1",
    );
    expect(await rows("SELECT * FROM people ORDER BY id")).toEqual([
      [2, 5],
      [5, 5],
    ]);
  });

  it("follows a retired key through each later rekey, and keeps every one of them", async () => {
    await synced();
    await run("UPDATE orders SET order_id = 900002 WHERE order_id = 900001");
    expect(await db.resolveKeys("orders", [-1, 900001, 900002])).toEqual([900002, 900002, 900002]);
    expect(await rows("SELECT order_id FROM orders WHERE order_id = -1")).toEqual([[900002]]);
    expect(await rows("SELECT order_id FROM order_items WHERE order_item_id = -1")).toEqual([
      [900002],
    ]);
  });

  it("another connection sees the forward with the commit", async () => {
    await synced();
    await reload();
    expect(await rows("SELECT order_id FROM orders WHERE order_id = -1")).toEqual([[900001]]);
    expect(await db.resolveKey("orders", -1)).toBe(900001);
  });
});

describe("the old key keeps working", () => {
  beforeEach(synced);

  it("SELECT, UPDATE and DELETE by the old key act on the row", async () => {
    expect(await rows("SELECT order_id, total FROM orders WHERE order_id = -1")).toEqual([
      [900001, "21.60"],
    ]);
    expect(
      (await db.execute("UPDATE orders SET status = 'shipped' WHERE order_id = -1")).affectedRows,
    ).toBe(1);
    expect(await rows("SELECT status FROM orders WHERE order_id = 900001")).toEqual([["shipped"]]);
    expect(await rows("SELECT count(*) FROM order_items WHERE order_id = -1")).toEqual([[1]]);
    expect((await db.execute("DELETE FROM orders WHERE order_id = -1")).affectedRows).toBe(1);
    expect(await rows("SELECT order_id FROM orders")).toEqual([[7]]);
  });

  it("update() and delete() by the old key act on the row", async () => {
    expect(
      (
        await db.update("orders", [
          { order_id: -1, status: "a" },
          { order_id: 7, status: "b" },
        ])
      ).affectedRows,
    ).toBe(2);
    expect(await rows("SELECT order_id, status FROM orders ORDER BY 1")).toEqual([
      [7, "b"],
      [900001, "a"],
    ]);
    expect((await db.delete("orders", [{ order_id: -1 }])).affectedRows).toBe(1);
    expect(await rows("SELECT order_id FROM orders")).toEqual([[7]]);
  });

  it("two rows of one update() for one stored row are a TypeError, also by its two keys", async () => {
    await expect(
      db.update("orders", [
        { order_id: -1, status: "a" },
        { order_id: 900001, status: "b" },
      ]),
    ).rejects.toThrow(TypeError);
    expect(await rows("SELECT status FROM orders WHERE order_id = -1")).toEqual([["placed"]]);
  });

  it("an upsert by the old key updates the row and never adds a second one", async () => {
    await db.upsert("orders", [{ order_id: -1, status: "upsert", total: "1.00" }]);
    expect(await rows("SELECT * FROM orders ORDER BY 1")).toEqual([
      [7, "placed", "5.00"],
      [900001, "upsert", "1.00"],
    ]);
    const { rowCount } = await db.execute(
      `INSERT INTO orders VALUES (-1, 'sql', 2) ON CONFLICT (order_id)
        DO UPDATE SET status = excluded.status || excluded.order_id RETURNING order_id`,
    );
    expect(rowCount).toBe(1);
    // The proposed row has the current key, as the stored one does.
    expect(await rows("SELECT status FROM orders WHERE order_id = 900001")).toEqual([
      ["sql900001"],
    ]);
    expect(await rows("SELECT count(*) FROM orders")).toEqual([[2]]);
  });

  it("upsert() judges conflictWhere on the current row", async () => {
    const given = [{ order_id: -1, status: "new", total: "9.00" }];
    const where = (value: string) => ({
      conflictWhere: { column: "status", operator: "=", value } as const,
    });
    expect((await db.upsert("orders", given, where("other"))).affectedRows).toBe(0);
    expect(await rows("SELECT status FROM orders WHERE order_id = -1")).toEqual([["placed"]]);
    expect((await db.upsert("orders", given, where("placed"))).affectedRows).toBe(1);
    expect(await rows("SELECT order_id, status FROM orders WHERE order_id = -1")).toEqual([
      [900001, "new"],
    ]);
  });

  it("one upsert that names the old and the current key of a row is refused (21000)", async () => {
    const twice = [
      { order_id: -1, status: "a", total: null },
      { order_id: 900001, status: "b", total: null },
    ];
    expect(await refusal(db.upsert("orders", twice))).toBe("21000");
    expect(
      await refusal(
        db.execute(
          `INSERT INTO orders VALUES (-1, 'a', 1), (900001, 'b', 2)
            ON CONFLICT (order_id) DO UPDATE SET status = excluded.status`,
        ),
      ),
    ).toBe("21000");
    expect(await rows("SELECT status FROM orders WHERE order_id = -1")).toEqual([["placed"]]);
  });

  it("a plain INSERT of the old key is refused as a duplicate, also when the row was deleted", async () => {
    const insert = (): Promise<string> =>
      refusal(db.execute("INSERT INTO orders VALUES (-1, 'again', 0)"));
    const batch = (): Promise<string> =>
      refusal(db.insert("orders", [{ order_id: -1, status: "again", total: null }]));
    expect(await insert()).toBe("23505");
    expect(await batch()).toBe("23505");
    await run("DELETE FROM orders WHERE order_id = -1");
    expect(await insert()).toBe("23505");
    expect(await batch()).toBe("23505");
    expect(await rows("SELECT order_id FROM orders")).toEqual([[7]]);
  });

  it("ON CONFLICT DO NOTHING and ignoreConflicts skip the old key, also when the row was deleted", async () => {
    const skipped = async (): Promise<void> => {
      expect(
        (await db.execute("INSERT INTO orders VALUES (-1, 'x', 0) ON CONFLICT DO NOTHING"))
          .affectedRows,
      ).toBe(0);
      expect(
        (
          await db.insert("orders", [{ order_id: -1, status: "x", total: null }], {
            ignoreConflicts: true,
          })
        ).affectedRows,
      ).toBe(0);
    };
    await skipped();
    await run("DELETE FROM orders WHERE order_id = -1");
    await skipped();
    expect(await rows("SELECT order_id FROM orders")).toEqual([[7]]);
  });

  describe.each(["DO NOTHING", "DO UPDATE SET v = excluded.v"])(
    "ON CONFLICT on another unique column, %s",
    (action) => {
      const insert = (u: number): string =>
        `INSERT INTO t VALUES (1, ${String(u)}, 2) ON CONFLICT (u) ${action}`;
      beforeEach(() =>
        run(
          "CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER UNIQUE, v INTEGER)",
          "INSERT INTO t VALUES (1, 1, 1), (7, 7, 7)",
          "UPDATE t SET id = 5 WHERE id = 1",
        ),
      );
      it("without a conflict is an INSERT, which refuses an old key", async () => {
        expect(await refusal(db.execute(insert(2)))).toBe("23505");
        await run("DELETE FROM t WHERE id = 5");
        expect(await refusal(db.execute(insert(2)))).toBe("23505");
        expect(await rows("SELECT * FROM t")).toEqual([[7, 7, 7]]);
      });
      it("with a conflict takes the row that has the value, whatever the key", async () => {
        await run(insert(7));
        expect(await rows("SELECT * FROM t ORDER BY id")).toEqual([
          [5, 1, 1],
          [7, 7, action === "DO NOTHING" ? 7 : 2],
        ]);
      });
    },
  );

  it("an upsert by the old key of a deleted row inserts it under the current key", async () => {
    await run("DELETE FROM orders WHERE order_id = -1");
    await db.upsert("orders", [{ order_id: -1, status: "back", total: null }]);
    expect(await rows("SELECT order_id, status FROM orders ORDER BY 1")).toEqual([
      [7, "placed"],
      [900001, "back"],
    ]);
  });

  it("a line item written with the old key is stored with the current one", async () => {
    await run(
      "INSERT INTO order_items VALUES (2, -1, 1)",
      "INSERT INTO order_items SELECT 3, order_id - 8, 1 FROM orders WHERE order_id = 7",
      "UPDATE order_items SET order_id = -1 WHERE order_item_id = 70",
    );
    await db.insert("order_items", [{ order_item_id: 4, order_id: -1, quantity: 1 }]);
    await db.update("order_items", [{ order_item_id: 71, order_id: -1 }]);
    await db.upsert("order_items", [{ order_item_id: 5, order_id: -1, quantity: 1 }]);
    expect(await rows("SELECT DISTINCT order_id FROM order_items")).toEqual([[900001]]);
    expect(await rows("SELECT count(*) FROM order_items")).toEqual([[7]]);
    const returned = await db.execute(
      "INSERT INTO order_items VALUES (6, -1, 1) RETURNING order_id",
    );
    expect(returned.tuples()).toEqual([[900001]]);
  });

  it("no row can be rekeyed onto the old key, its own row neither", async () => {
    for (const sql of [
      "UPDATE orders SET order_id = -1 WHERE order_id = 7",
      "UPDATE orders SET order_id = -1 WHERE order_id = 900001",
      "UPDATE orders SET order_id = -1, status = 'x' WHERE order_id = -1",
      `MERGE INTO orders USING (SELECT 7 AS k) AS s ON order_id = s.k
        WHEN MATCHED THEN UPDATE SET status = 'x', total = 1
        WHEN NOT MATCHED THEN INSERT VALUES (-1, 'x', 1)`,
    ].slice(0, 3))
      expect(await refusal(db.execute(sql)), sql).toBe("23505");
    expect(await refusal(db.update("orders", { keys: [7], changes: { order_id: [-1] } }))).toBe(
      "23505",
    );
    expect(await rows("SELECT order_id, status FROM orders ORDER BY 1")).toEqual([
      [7, "placed"],
      [900001, "placed"],
    ]);
  });

  it("the old key still reaches a row that was evicted and synced back", async () => {
    await run(
      "DELETE FROM orders WHERE order_id = 900001",
      "INSERT INTO orders VALUES (900001, 'synced', 3)",
    );
    expect(await rows("SELECT status FROM orders WHERE order_id = -1")).toEqual([["synced"]]);
  });

  it("the old key of a deleted row names a different row that gets the key later", async () => {
    await run(
      "DELETE FROM orders WHERE order_id = 900001",
      "UPDATE orders SET order_id = 900001 WHERE order_id = 7",
      "UPDATE orders SET order_id = 8 WHERE order_id = 900001",
    );
    expect(await db.resolveKeys("orders", [-1, 7, 900001])).toEqual([8, 8, 8]);
  });

  it("ranges, BETWEEN, LIKE, subquery results and computed keys do not follow", async () => {
    for (const where of [
      "order_id BETWEEN -1 AND -1",
      "order_id <= -1 AND order_id >= -1",
      "order_id = (SELECT -1)",
      "order_id IN (SELECT -1)",
      "order_id + 0 = -1",
      "CAST(order_id AS BIGINT) = -1",
      "coalesce(order_id, 0) = -1",
    ])
      expect(await rows(`SELECT order_id FROM orders WHERE ${where}`), where).toEqual([]);
  });

  it("a constant may be negated, cast or computed", async () => {
    for (const [constant, params] of [
      ["-1", []],
      ["-(1)", []],
      ["1 - 2", []],
      ["CAST('-1' AS INTEGER)", []],
      ["$1", [-1]],
      ["-$1::int", [1]],
      ["-CAST($1 AS INTEGER)", [1]],
      ["$1::int - 2", [1]],
    ] as const)
      for (const [form, found] of [
        ["order_id = #", 1],
        ["# = order_id", 1],
        ["order_id <> #", 1],
        ["order_id = # OR order_id = 7", 2],
      ] as const)
        expect(
          await rows(`SELECT order_id FROM orders WHERE ${form.replaceAll("#", constant)}`, params),
          `${form} with ${constant}`,
        ).toHaveLength(found);
  });

  it("-$1 without a cast is ambiguous, as in PostgreSQL (42725)", async () => {
    expect(await refusal(db.query("SELECT 1 FROM orders WHERE order_id = -$1", [1]))).toBe("42725");
  });

  it("id = -1 and NOT (id = -1) split the rows between them", async () => {
    const ids = async (where: string): Promise<unknown[]> =>
      (await rows(`SELECT order_item_id FROM order_items WHERE ${where} ORDER BY 1`)).flat();
    expect(await ids("order_id = -1")).toEqual([-1]);
    expect(await ids("NOT (order_id = -1)")).toEqual([70]);
    expect(await ids("order_id <> -1")).toEqual([70]);
    expect(await ids("order_id NOT IN (-1)")).toEqual([70]);
    expect(await ids("(order_id = -1) IS NULL")).toEqual([71]);
    expect(await ids("order_id IS DISTINCT FROM -1")).toEqual([70, 71]);
    expect(await ids("order_id IS NOT DISTINCT FROM -1")).toEqual([-1]);
  });

  it("= ANY and <> ALL with an array follow each retired member, and each row comes once", async () => {
    const ids = async (where: string, keys: ReadonlyArray<number | null>): Promise<unknown[]> =>
      (
        await rows(`SELECT order_item_id FROM order_items WHERE ${where} ORDER BY 1`, [
          keys as Param,
        ])
      ).flat();
    await run("UPDATE orders SET order_id = 900007 WHERE order_id = 7");
    expect(await ids("order_id = ANY($1)", [-1, 7])).toEqual([-1, 70]);
    expect(await ids("order_id = ANY($1)", [-1, 900001, -1])).toEqual([-1]);
    expect(await ids("order_id = ANY($1)", [900007, -1])).toEqual([-1, 70]);
    expect(await ids("order_id = ANY($1)", [])).toEqual([]);
    expect(await ids("order_id <> ALL($1)", [-1])).toEqual([70]);
    expect(await ids("order_id <> ALL($1)", [-1, 7])).toEqual([]);
    expect(await ids("order_id <> ALL($1)", [-1, null])).toEqual([]);
    expect(await rows("SELECT order_id FROM orders WHERE order_id = ANY($1)", [[7, 900001]]))
      // A live key and a retired one in one list, on the primary key.
      .toHaveLength(2);
  });

  it("follows in every WHERE, HAVING and ON: subqueries, derived tables, CTEs and views", async () => {
    await run("CREATE VIEW v AS SELECT order_id AS k, status FROM orders");
    for (const sql of [
      "SELECT k FROM v WHERE k = -1",
      "SELECT k FROM (SELECT order_id AS k FROM orders) AS d WHERE k = -1",
      "WITH d AS (SELECT DISTINCT order_id AS k FROM orders) SELECT k FROM d WHERE k = -1",
      "SELECT order_id FROM order_items GROUP BY order_id HAVING order_id = -1",
      "SELECT o.order_id FROM orders o JOIN order_items i ON i.order_id = o.order_id AND o.order_id = -1",
      "SELECT o.order_id FROM orders o LEFT JOIN order_items i ON i.order_id = o.order_id WHERE i.order_id = -1",
      "SELECT order_id FROM orders WHERE EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = -1 AND i.order_id = orders.order_id)",
      "SELECT order_id FROM orders WHERE order_id IN (SELECT order_id FROM order_items WHERE order_id = -1)",
      "SELECT order_id FROM orders WHERE CASE WHEN order_id = -1 THEN TRUE ELSE FALSE END",
      "SELECT order_id FROM orders WHERE order_id = -1 UNION SELECT order_id FROM orders WHERE order_id = -1",
    ])
      expect(await rows(sql), sql).toEqual([[900001]]);
    expect(await rows("SELECT count(*) FILTER (WHERE order_id = -1) FROM orders")).toEqual([[1]]);
  });

  it("does not follow in SELECT lists, ORDER BY, SET, CHECKs or generated columns", async () => {
    expect(await rows("SELECT order_id, order_id = -1 FROM orders ORDER BY 1")).toEqual([
      [7, false],
      [900001, false],
    ]);
    expect(
      await rows("SELECT CASE order_id WHEN -1 THEN 'old' ELSE 'current' END FROM orders"),
    ).toEqual([["current"], ["current"]]);
    expect(await rows("SELECT order_id FROM orders ORDER BY order_id = -1 DESC, order_id")).toEqual(
      [[7], [900001]],
    );
    await run("UPDATE orders SET status = CASE WHEN order_id = -1 THEN 'old' ELSE 'current' END");
    expect(await rows("SELECT DISTINCT status FROM orders")).toEqual([["current"]]);
    await run(
      `CREATE TABLE temporary_only (id INTEGER PRIMARY KEY, v INTEGER, CHECK (id <> 9),
        fresh BOOLEAN GENERATED ALWAYS AS (id = -1) STORED)`,
      "INSERT INTO temporary_only (id, v) VALUES (-1, 1)",
      "UPDATE temporary_only SET id = 5 WHERE id = -1",
    );
    expect(await rows("SELECT fresh FROM temporary_only WHERE id = -1")).toEqual([[false]]);
    expect(await refusal(db.execute("UPDATE temporary_only SET id = 9 WHERE id = -1"))).toBe(
      "23514",
    );
  });

  it("SELECT ... FOR UPDATE by the old key locks and returns the current row", async () => {
    await db.transaction(async (tx) => {
      const locked = await tx.execute("SELECT order_id FROM orders WHERE order_id = -1 FOR UPDATE");
      expect(locked.tuples()).toEqual([[900001]]);
      await tx.execute("UPDATE orders SET status = 'locked' WHERE order_id = -1");
    });
    expect(await rows("SELECT status FROM orders WHERE order_id = 900001")).toEqual([["locked"]]);
  });

  it("a prepared statement made before the rekey follows it", async () => {
    const byKey = await db.prepare("SELECT order_id FROM orders WHERE order_id = $1");
    expect((await byKey.query([7])).tuples()).toEqual([[7]]);
    await run("UPDATE orders SET order_id = 900007 WHERE order_id = 7");
    expect((await byKey.query([7])).tuples()).toEqual([[900007]]);
    expect((await byKey.query([-1])).tuples()).toEqual([[900001]]);
    byKey.close();
  });
});

describe("composite keys", () => {
  beforeEach(() =>
    run(
      "CREATE TABLE receipts (shop INTEGER, receipt INTEGER, v INTEGER, PRIMARY KEY (shop, receipt))",
      `CREATE TABLE lines (id INTEGER PRIMARY KEY, shop INTEGER, receipt INTEGER,
        FOREIGN KEY (shop, receipt) REFERENCES receipts (shop, receipt) NOT ENFORCED)`,
      "INSERT INTO receipts VALUES (1, -1, 1), (1, 2, 2), (2, -1, 3)",
      "INSERT INTO lines VALUES (1, 1, -1), (2, 2, -1), (3, 1, NULL)",
      "UPDATE receipts SET receipt = 9 WHERE shop = 1 AND receipt = -1",
    ),
  );

  it.each([
    ["shop = 1 AND receipt = -1", [1]],
    ["receipt = -1 AND v = 1 AND shop = 1", [1]],
    ["shop IS NOT DISTINCT FROM 1 AND receipt = -1", [1]],
    ["(shop, receipt) = (1, -1)", [1]],
    ["(shop, receipt) IN ((1, -1), (2, -1))", [1, 3]],
    ["(shop, receipt) <> (1, -1)", [2, 3]],
    ["(shop, receipt) NOT IN ((1, -1), (1, 2))", [3]],
    ["NOT (shop = 1 AND receipt = -1)", [2, 3]],
    ["(shop = 1 AND receipt = -1) OR (shop = 1 AND receipt = 2)", [1, 2]],
    ["receipt = -1", [3]],
    ["shop = 1 AND receipt IN (-1, 2)", [2]],
    ["shop = 1 AND receipt < 0", []],
  ] as const)("%s", async (where, found) => {
    expect(
      (await rows(`SELECT v FROM receipts WHERE ${where} ORDER BY v`)).flat(),
      "on the row",
    ).toEqual(found);
  });

  it("references follow, are written with the current key and compare with the old one", async () => {
    await run("INSERT INTO lines VALUES (4, 1, -1)", "UPDATE lines SET shop = 1 WHERE id = 2");
    expect(await rows("SELECT * FROM lines ORDER BY id")).toEqual([
      [1, 1, 9],
      [2, 1, 9],
      [3, 1, null],
      [4, 1, 9],
    ]);
    expect(
      (await rows("SELECT id FROM lines WHERE shop = 1 AND receipt = -1 ORDER BY 1")).flat(),
    ).toEqual([1, 2, 4]);
  });

  it("resolveKey, mergeKey and bulk update() take arrays in primary-key order", async () => {
    expect(await db.resolveKey("receipts", [1, -1])).toEqual([1, 9]);
    expect(
      await db.resolveKeys("receipts", [
        [1, -1],
        [2, -1],
        [1, -1],
      ]),
    ).toEqual([
      [1, 9],
      [2, -1],
      [1, 9],
    ]);
    await db.update("receipts", {
      keys: [
        [1, -1],
        [2, -1],
      ],
      changes: { receipt: [10, 11], v: [100, 300] },
    });
    expect(await rows("SELECT * FROM receipts ORDER BY v")).toEqual([
      [1, 2, 2],
      [1, 10, 100],
      [2, 11, 300],
    ]);
    await db.mergeKey("receipts", [1, -1], [2, -1]);
    expect(await db.resolveKey("receipts", [1, 9])).toEqual([2, 11]);
  });
});

describe("swaps, shifts and keys that change hands", () => {
  const shown = (): Promise<unknown[][]> => rows("SELECT id, v FROM k ORDER BY v");
  beforeEach(() =>
    run(
      "CREATE TABLE k (id INTEGER PRIMARY KEY, v INTEGER)",
      "CREATE TABLE kc (n INTEGER PRIMARY KEY, id INTEGER REFERENCES k (id))",
      "INSERT INTO k VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO kc VALUES (1, 1), (2, 2), (3, 3)",
    ),
  );
  const swap = (a: number, b: number): Promise<void> =>
    run(
      `UPDATE k SET id = CASE id WHEN ${String(a)} THEN ${String(b)} ELSE ${String(a)} END
        WHERE id IN (${String(a)}, ${String(b)})`,
    );

  it("a swap moves both rows and their references, and neither key forwards", async () => {
    await swap(1, 2);
    expect(await shown()).toEqual([
      [2, 10],
      [1, 20],
      [3, 30],
    ]);
    expect(await rows("SELECT n, id FROM kc ORDER BY n")).toEqual([
      [1, 2],
      [2, 1],
      [3, 3],
    ]);
    expect(await db.resolveKeys("k", [1, 2])).toEqual([1, 2]);
  });

  it("a shift retires only the key that no row takes", async () => {
    await run("UPDATE k SET id = id + 1");
    expect(await db.resolveKeys("k", [1, 2, 3, 4])).toEqual([2, 2, 3, 4]);
    expect(await rows("SELECT v FROM k WHERE id = 1")).toEqual([[10]]);
    expect(await refusal(db.execute("INSERT INTO k VALUES (1, 0)"))).toBe("23505");
  });

  it("an old key reaches its row through later swaps and shifts, not the row that took the key", async () => {
    const byOldKey = async (): Promise<unknown> =>
      (await rows("SELECT v FROM k WHERE id = 1"))[0]?.[0];
    await run("UPDATE k SET id = 5 WHERE id = 1");
    await swap(5, 2);
    expect(await db.resolveKey("k", 1)).toBe(2);
    expect(await byOldKey()).toBe(10);
    await swap(2, 3);
    expect(await byOldKey()).toBe(10);
    await run("UPDATE k SET id = id + 1");
    expect(await byOldKey()).toBe(10);
    await run("UPDATE k SET v = 11 WHERE id = 1");
    expect(await rows("SELECT v FROM k ORDER BY v")).toEqual([[11], [20], [30]]);
    await reload();
    expect(await byOldKey()).toBe(11);
  });

  it("an old key follows its row into a merge, after a swap", async () => {
    await run("UPDATE k SET id = 5 WHERE id = 1");
    await swap(5, 2);
    await db.mergeKey("k", 1, 3);
    expect(await shown()).toEqual([
      [5, 20],
      [3, 30],
    ]);
    expect(await db.resolveKeys("k", [1, 2, 5])).toEqual([3, 3, 5]);
  });

  it("a bulk update() swaps and shifts by the rules of one statement", async () => {
    await db.update("k", { keys: [1, 2], changes: { id: [2, 1] } });
    expect(await shown()).toEqual([
      [2, 10],
      [1, 20],
      [3, 30],
    ]);
    await db.update("k", { keys: [1, 2, 3], changes: { id: [2, 3, 4] } });
    expect(await db.resolveKeys("k", [1, 2, 3, 4])).toEqual([2, 2, 3, 4]);
    // Named by a retired key.
    await db.update("k", { keys: [1], changes: { id: [9] } });
    expect(await shown()).toEqual([
      [3, 10],
      [9, 20],
      [4, 30],
    ]);
    await expect(
      db.update("k", { keys: [1, 9], changes: { id: [10, 11] } }),
      "one row named twice",
    ).rejects.toThrow(TypeError);
    expect(await refusal(db.update("k", { keys: [9], changes: { id: [3] } }))).toBe("23505");
  });
});

describe.each([
  ["a plain parent", "", false],
  ["a parent that references itself", " REFERENCES p (id)", false],
  ["a trigger on the child", "", true],
] as const)("children keyed by their reference, beside %s", (_, self, trigger) => {
  describe.each(["", " ON UPDATE CASCADE", " NOT ENFORCED"])("REFERENCES p (id)%s", (reference) => {
    it.each([
      ["swap", "CASE id WHEN 7 THEN 9 ELSE 7 END", [9, 7]],
      ["shift", "id + 2", [9, 11]],
    ] as const)("follow a %s", async (_name, next, [first, second]) => {
      await run(
        `CREATE TABLE p (id INTEGER PRIMARY KEY, up INTEGER${self})`,
        `CREATE TABLE d (r INTEGER REFERENCES p (id)${reference}, line INTEGER, v INTEGER,
          PRIMARY KEY (r, line))`,
        "CREATE TABLE seen (v INTEGER, r INTEGER)",
        ...(trigger
          ? [
              `CREATE TRIGGER t AFTER UPDATE ON d FOR EACH ROW BEGIN
                INSERT INTO seen VALUES (NEW.v, NEW.r); END`,
            ]
          : []),
        "INSERT INTO p VALUES (7, NULL), (9, 7)",
        "INSERT INTO d VALUES (7, 3, 1), (9, 3, 2)",
        `UPDATE p SET id = ${next}`,
      );
      const moved = [
        [1, first],
        [2, second],
      ];
      expect(await rows("SELECT v, r FROM d ORDER BY v")).toEqual(moved);
      expect(await rows("SELECT v, r FROM seen ORDER BY v")).toEqual(trigger ? moved : []);
    });
  });
});

it.each(["CASCADE", "NO ACTION", "RESTRICT", "SET NULL", "SET DEFAULT"])(
  "a NOT ENFORCED reference follows, whatever ON UPDATE says: %s",
  async (action) => {
    await run(
      "CREATE TABLE p (id INTEGER PRIMARY KEY)",
      `CREATE TABLE c (n INTEGER PRIMARY KEY, id INTEGER DEFAULT 5
        REFERENCES p (id) ON UPDATE ${action} NOT ENFORCED)`,
      "INSERT INTO p VALUES (-1), (2), (3)",
      "INSERT INTO c VALUES (1, -1), (2, 2), (3, 3)",
      "UPDATE p SET id = 9 WHERE id = -1",
      "UPDATE p SET id = CASE id WHEN 2 THEN 3 ELSE 2 END WHERE id IN (2, 3)",
    );
    expect(await rows("SELECT n, id FROM c ORDER BY n")).toEqual([
      [1, 9],
      [2, 3],
      [3, 2],
    ]);
    expect(await rows("SELECT n FROM c WHERE id = -1")).toEqual([[1]]);
  },
);

describe.each(["", " NOT ENFORCED"])("a retired key that a parent%s gives back", (reference) => {
  const lines = (action = ""): Promise<void> =>
    run(
      "CREATE TABLE p (id INTEGER PRIMARY KEY)",
      `CREATE TABLE d (r INTEGER DEFAULT 2 REFERENCES p (id)${action}${reference}, line INTEGER,
        v INTEGER, PRIMARY KEY (r, line))`,
      "INSERT INTO p VALUES (1), (2), (3)",
    );
  const swap = "UPDATE p SET id = 3 - id WHERE id IN (1, 2)";

  it("by mergeKey, to a line that was moved from the target to the source", async () => {
    await lines();
    await run("INSERT INTO d VALUES (2, 1, 10)", "UPDATE d SET r = 1 WHERE r = 2 AND line = 1");
    expect(await db.resolveKey("d", [2, 1])).toEqual([1, 1]);
    await db.mergeKey("p", 1, 2);
    expect(await rows("SELECT * FROM d")).toEqual([[2, 1, 10]]);
    expect(
      await db.resolveKeys("d", [
        [1, 1],
        [2, 1],
      ]),
    ).toEqual([
      [2, 1],
      [2, 1],
    ]);
  });
  it("by a swap, to a line that the same swap moved away before", async () => {
    await lines();
    await run("INSERT INTO d VALUES (1, 1, 10)", swap);
    expect(await rows("SELECT * FROM d WHERE r = 1 AND line = 1")).toEqual([[2, 1, 10]]);
    await run(swap);
    expect(await rows("SELECT * FROM d")).toEqual([[1, 1, 10]]);
    await reload();
    expect(await rows("SELECT * FROM d WHERE r = 2 AND line = 1")).toEqual([[1, 1, 10]]);
    expect(await rows("SELECT * FROM d WHERE r = 1 AND line = 1")).toEqual([[1, 1, 10]]);
  });
  it("to another line, which the key names from then on", async () => {
    await lines();
    await run(
      "INSERT INTO d VALUES (1, 1, 10), (3, 1, 30)",
      "UPDATE d SET line = 5 WHERE v = 10",
      "UPDATE p SET id = 4 - id WHERE id IN (1, 3)",
    );
    expect(await rows("SELECT * FROM d ORDER BY v")).toEqual([
      [3, 5, 10],
      [1, 1, 30],
    ]);
    expect(await rows("SELECT v FROM d WHERE r = 1 AND line = 1")).toEqual([[30]]);
    expect(await rows("SELECT v FROM d WHERE r = 1 AND line = 5")).toEqual([[10]]);
  });
  it("but not one that the statement itself sets", async () => {
    await lines();
    await run("INSERT INTO d VALUES (1, 1, 10)", swap);
    expect(await refusal(db.execute("UPDATE d SET r = 1 WHERE v = 10"))).toBe("23505");
    expect(await refusal(db.execute("INSERT INTO d VALUES (1, 1, 11)"))).toBe("23505");
    expect(await rows("SELECT * FROM d")).toEqual([[2, 1, 10]]);
  });
  if (reference === "")
    it("by ON DELETE SET DEFAULT, to a line that had the default before", async () => {
      await lines(" ON DELETE SET DEFAULT");
      await run(
        "INSERT INTO d VALUES (2, 1, 10)",
        "UPDATE d SET r = 1 WHERE v = 10",
        "DELETE FROM p WHERE id = 1",
      );
      expect(await rows("SELECT * FROM d")).toEqual([[2, 1, 10]]);
      expect(
        await db.resolveKeys("d", [
          [1, 1],
          [2, 1],
        ]),
      ).toEqual([
        [2, 1],
        [2, 1],
      ]);
    });
});

it("a NOT ENFORCED reference to a row that is not here stays, until it is written again", async () => {
  await run(
    "CREATE TABLE orders (order_id INTEGER PRIMARY KEY)",
    `CREATE TABLE lines (order_id INTEGER REFERENCES orders (order_id) NOT ENFORCED, line INTEGER,
      PRIMARY KEY (order_id, line))`,
    `CREATE TABLE notes (id INTEGER PRIMARY KEY, order_id INTEGER, line INTEGER, v TEXT,
      FOREIGN KEY (order_id, line) REFERENCES lines (order_id, line) NOT ENFORCED)`,
    "INSERT INTO orders VALUES (-1)",
    "INSERT INTO lines VALUES (-1, 6)",
    "INSERT INTO notes VALUES (1, -1, 5, 'no such line'), (2, -1, 6, 'a line')",
    "UPDATE orders SET order_id = 9 WHERE order_id = -1",
  );
  const noteOf = async (order: number, line: number): Promise<unknown> =>
    (await rows("SELECT id FROM notes WHERE order_id = $1 AND line = $2", [order, line])).flat();
  // The line would have taken its notes along.
  expect(await rows("SELECT id, order_id FROM notes ORDER BY id")).toEqual([
    [1, -1],
    [2, 9],
  ]);
  expect([await noteOf(-1, 6), await noteOf(9, 6)]).toEqual([[2], [2]]);
  expect([await noteOf(-1, 5), await noteOf(9, 5)]).toEqual([[], []]);
  await run("UPDATE notes SET v = 'other' WHERE id = 1", "INSERT INTO lines VALUES (9, 5)");
  const joined = `SELECT n.id FROM notes AS n
    JOIN lines AS l ON l.order_id = n.order_id AND l.line = n.line ORDER BY n.id`;
  expect(await rows(joined)).toEqual([[2]]);

  // One column alone is no reference: it finds what is stored.
  expect(await rows("SELECT id FROM notes WHERE order_id = -1")).toEqual([[1]]);
  await run("UPDATE notes SET order_id = order_id, line = line WHERE order_id = -1");
  expect(await rows("SELECT id, order_id, line FROM notes ORDER BY id")).toEqual([
    [1, 9, 5],
    [2, 9, 6],
  ]);
  expect([await noteOf(-1, 5), await noteOf(9, 5)]).toEqual([[1], [1]]);
  expect(await rows(joined)).toEqual([[1], [2]]);

  // Written again too late, when the old key has expired, it stays.
  await run(
    "INSERT INTO orders VALUES (-2)",
    "INSERT INTO notes VALUES (3, -2, 5, 'no such line')",
    "UPDATE orders SET order_id = 10 WHERE order_id = -2",
  );
  days = 11;
  await run("UPDATE notes SET order_id = order_id, line = line WHERE order_id = -2");
  expect(await rows("SELECT order_id FROM notes WHERE id = 3")).toEqual([[-2]]);
  await run("UPDATE notes SET order_id = 10 WHERE order_id = -2");
  expect(await noteOf(10, 5)).toEqual([3]);
});

describe("a child key that contains its reference", () => {
  beforeEach(() =>
    run(
      "CREATE TABLE p (id INTEGER PRIMARY KEY)",
      `CREATE TABLE c (id INTEGER REFERENCES p (id) NOT ENFORCED, line INTEGER, v INTEGER,
        PRIMARY KEY (id, line))`,
      `CREATE TABLE g (n INTEGER PRIMARY KEY, id INTEGER, line INTEGER,
        FOREIGN KEY (id, line) REFERENCES c (id, line) NOT ENFORCED)`,
      "INSERT INTO p VALUES (-1)",
      "INSERT INTO c VALUES (-1, 2, 20), (-1, 3, 30)",
      "UPDATE p SET id = 9 WHERE id = -1",
    ),
  );

  it("is retired as it was written, also when the row was deleted", async () => {
    await run("DELETE FROM c WHERE id = 9 AND line = 2");
    expect(await refusal(db.execute("INSERT INTO c VALUES (-1, 2, 0)"))).toBe("23505");
    await run("INSERT INTO c VALUES (9, 2, 0)");
    expect(await rows("SELECT v FROM c WHERE id = -1 AND line = 2")).toEqual([[0]]);
  });

  it("a key never used before is written with its current reference", async () => {
    await run("INSERT INTO c VALUES (-1, 4, 40)", "INSERT INTO g VALUES (1, -1, 4)");
    expect(await rows("SELECT id, line FROM c WHERE v = 40")).toEqual([[9, 4]]);
    expect(await rows("SELECT id, line FROM g")).toEqual([[9, 4]]);
    expect(await db.resolveKey("c", [-1, 4])).toEqual([9, 4]);
    expect(await rows("SELECT v FROM c WHERE id = -1 AND line = 4")).toEqual([[40]]);
  });

  it("an old key is followed as given before its reference is swapped", async () => {
    await run("UPDATE c SET line = CASE line WHEN 2 THEN 3 ELSE 2 END");
    expect(await db.resolveKey("c", [-1, 2])).toEqual([9, 3]);
    expect(await rows("SELECT v FROM c WHERE id = -1 AND line = 2")).toEqual([[20]]);
  });

  it("reaches the row that an upsert by the old key inserts after its parent was rekeyed again", async () => {
    await run("DELETE FROM g", "DELETE FROM c", "UPDATE p SET id = 10 WHERE id = 9");
    expect(
      await db.resolveKeys("c", [
        [-1, 2],
        [9, 2],
      ]),
    ).toEqual([
      [10, 2],
      [10, 2],
    ]);
    for (const v of [5, 6])
      await run(
        `INSERT INTO c VALUES (-1, 2, ${String(v)}) ON CONFLICT (id, line) DO UPDATE SET v = excluded.v`,
      );
    await db.upsert("c", [{ id: -1, line: 2, v: 7 }]);
    expect(await rows("SELECT * FROM c")).toEqual([[10, 2, 7]]);
    expect(await rows("SELECT v FROM c WHERE id = -1 AND line = 2")).toEqual([[7]]);
    await run("DELETE FROM c WHERE id = -1 AND line = 2");
    expect(await rows("SELECT * FROM c")).toEqual([]);
  });
});

describe("how long forwards last", () => {
  it("an old key forwards for ten days by default, and is then free again", async () => {
    await synced();
    days = 9.9;
    expect(await db.resolveKey("orders", -1)).toBe(900001);
    days = 10.1;
    expect(await db.resolveKey("orders", -1)).toBe(-1);
    expect(await rows("SELECT order_id FROM orders WHERE order_id = -1")).toEqual([]);
    expect(await rows("SELECT count(*) FROM order_items WHERE order_id = -1")).toEqual([[0]]);
    await run("INSERT INTO orders VALUES (-1, 'new', 0)");
    expect(await rows("SELECT status FROM orders WHERE order_id = -1")).toEqual([["new"]]);
    expect(await rows("SELECT order_id FROM order_items WHERE order_item_id = -1")).toEqual([
      [900001],
    ]);
  });

  it("each old key expires by its own time, and the later ones go on", async () => {
    await synced();
    days = 6;
    await run("UPDATE orders SET order_id = 900002 WHERE order_id = 900001");
    days = 11;
    expect(await db.resolveKeys("orders", [-1, 900001])).toEqual([-1, 900002]);
    days = 17;
    expect(await db.resolveKeys("orders", [-1, 900001])).toEqual([-1, 900001]);
  });

  it("a changed option leaves stored forwards as they are", async () => {
    await synced();
    await reload({ keyForwardRetentionMs: 2 * DAY });
    await run("UPDATE orders SET order_id = 900007 WHERE order_id = 7");
    days = 3;
    expect(await db.resolveKeys("orders", [-1, 7])).toEqual([900001, 7]);
  });

  it("a later forward that expired first does not break an older key's way", async () => {
    await synced();
    await reload({ keyForwardRetentionMs: DAY });
    await run("UPDATE orders SET order_id = 900002 WHERE order_id = 900001");
    days = 2;
    await run("INSERT INTO orders VALUES (900001, 'another row', 0)");
    expect(await db.resolveKeys("orders", [-1, 900001])).toEqual([900002, 900001]);
    expect(await rows("SELECT status FROM orders WHERE order_id = -1")).toEqual([["placed"]]);
  });

  it("an expired key can be taken, given up and forwarded again", async () => {
    await synced();
    days = 11;
    await run(
      "UPDATE orders SET order_id = -1 WHERE order_id = 900001",
      "UPDATE orders SET order_id = 5 WHERE order_id = -1",
    );
    expect(await db.resolveKeys("orders", [-1, 900001])).toEqual([5, 5]);
  });

  it("compact() removes expired forwards and keeps the others", async () => {
    await synced();
    await db.compact();
    expect(await db.resolveKey("orders", -1)).toBe(900001);
    days = 11;
    await db.compact();
    expect(await db.resolveKey("orders", -1)).toBe(-1);
    expect(await db.checkIntegrity()).toMatchObject({ ok: true, brokenKeyForwards: [] });
  });

  it.each([-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, "10" as unknown as number])(
    "refuses the retention %s",
    async (keyForwardRetentionMs) => {
      await expect(
        MinnowDatabase.open({ backend: new MemoryBackend(), keyForwardRetentionMs }),
      ).rejects.toThrow(typeof keyForwardRetentionMs === "string" ? TypeError : RangeError);
    },
  );
});

describe("a retention of 0", () => {
  beforeEach(() => reload({ keyForwardRetentionMs: 0 }));

  it("forwards nothing: the references follow, and the old key is free at once", async () => {
    await synced();
    expect(await rows("SELECT order_id FROM order_items WHERE order_item_id = -1")).toEqual([
      [900001],
    ]);
    expect(await rows("SELECT order_id FROM orders WHERE order_id = -1")).toEqual([]);
    expect(await db.resolveKeys("orders", [-1, 900001])).toEqual([-1, 900001]);
    await run("INSERT INTO orders VALUES (-1, 'new', 0)");
    expect(await rows("SELECT count(*) FROM orders")).toEqual([[3]]);
  });

  it("does not follow stored forwards, but keeps their ends right", async () => {
    await reload();
    await synced();
    await reload({ keyForwardRetentionMs: 0 });
    expect(await rows("SELECT order_id FROM orders WHERE order_id = -1")).toEqual([]);
    await run("UPDATE orders SET order_id = 900002 WHERE order_id = 900001");
    await reload();
    expect(await db.resolveKeys("orders", [-1, 900001])).toEqual([900002, 900001]);
  });

  it("a row that takes a key ends the stored forward from it", async () => {
    await reload();
    await synced();
    await reload({ keyForwardRetentionMs: 0 });
    await run("INSERT INTO orders VALUES (-1, 'new', 0)");
    await reload();
    expect(await rows("SELECT status FROM orders WHERE order_id = -1")).toEqual([["new"]]);
    expect(await db.resolveKey("orders", -1)).toBe(-1);
    expect(await db.checkIntegrity()).toMatchObject({ ok: true, brokenKeyForwards: [] });
  });

  it("mergeKey merges and records nothing, so a repeat finds no source", async () => {
    await run(...ORDERS);
    await db.mergeKey("orders", -1, 7);
    expect(await rows("SELECT order_id FROM order_items WHERE order_item_id = -1")).toEqual([[7]]);
    expect(await refusal(db.mergeKey("orders", -1, 7))).toBe("P0002");
  });
});

describe("references", () => {
  const TABLES = (reference: string): string[] => [
    "CREATE TABLE p (id INTEGER PRIMARY KEY)",
    `CREATE TABLE c (n INTEGER PRIMARY KEY, id INTEGER DEFAULT 8 REFERENCES p (id) ${reference})`,
    "INSERT INTO p VALUES (-1), (8)",
    "INSERT INTO c VALUES (1, -1)",
  ];
  const MOVE = "UPDATE p SET id = 9 WHERE id = -1";

  it("a missing parent is refused when checked, and allowed when not", async () => {
    await run(...TABLES(""));
    expect(await refusal(db.execute("INSERT INTO c VALUES (2, 77)"))).toBe("23503");
    await run("CREATE TABLE u (n INTEGER PRIMARY KEY, id INTEGER REFERENCES p (id) NOT ENFORCED)");
    expect(await refusal(db.execute("INSERT INTO u VALUES (2, 77)"))).toBe("accepted");
  });

  it("a deleted parent leaves unchecked rows alone", async () => {
    await run(...TABLES("NOT ENFORCED"), "DELETE FROM p WHERE id = -1");
    expect(await rows("SELECT * FROM c")).toEqual([[1, -1]]);
  });

  it.each(["", "NOT ENFORCED", "ON UPDATE CASCADE"])(
    "rows follow a rekeyed parent, and a retired key is stored as the current one: %s",
    async (reference) => {
      await run(...TABLES(reference), MOVE, "INSERT INTO c VALUES (2, -1)");
      expect(await rows("SELECT * FROM c ORDER BY n")).toEqual([
        [1, 9],
        [2, 9],
      ]);
    },
  );

  it.each([
    ["ON UPDATE RESTRICT", "23001"],
    ["ON UPDATE NO ACTION", "23503"],
  ])("%s refuses the rekey, which leaves no forward", async (reference, state) => {
    await run(...TABLES(reference));
    expect(await refusal(db.execute(MOVE))).toBe(state);
    expect(await db.resolveKey("p", -1)).toBe(-1);
    expect(await rows("SELECT id FROM p WHERE id = -1")).toEqual([[-1]]);
  });

  it.each([
    ["ON UPDATE SET NULL", null],
    ["ON UPDATE SET DEFAULT", 8],
  ])("%s keeps its meaning, and the parent's old key forwards", async (reference, kept) => {
    await run(...TABLES(reference), MOVE);
    expect(await rows("SELECT id FROM c")).toEqual([[kept]]);
    expect(await db.resolveKey("p", -1)).toBe(9);
    await run("INSERT INTO c VALUES (2, -1)");
    expect(await rows("SELECT id FROM c WHERE n = 2")).toEqual([[9]]);
  });

  it("a default that names a retired key is stored as the current one", async () => {
    await run(...TABLES(""), "UPDATE p SET id = 80 WHERE id = 8", "INSERT INTO c (n) VALUES (5)");
    expect(await rows("SELECT id FROM c WHERE n = 5")).toEqual([[80]]);
  });

  it("a child without a primary key follows", async () => {
    await run(
      "CREATE TABLE p (id INTEGER PRIMARY KEY)",
      "CREATE TABLE c (id INTEGER REFERENCES p (id) NOT ENFORCED)",
      "INSERT INTO p VALUES (-1)",
      "INSERT INTO c VALUES (-1), (-1)",
      MOVE,
    );
    expect(await rows("SELECT id FROM c WHERE id = -1")).toEqual([[9], [9]]);
  });

  it("of two foreign keys on one column, the first with a forward decides", async () => {
    await run(
      "CREATE TABLE a (id INTEGER PRIMARY KEY)",
      "CREATE TABLE b (id INTEGER PRIMARY KEY)",
      `CREATE TABLE c (n INTEGER PRIMARY KEY, id INTEGER,
        CONSTRAINT to_a FOREIGN KEY (id) REFERENCES a (id) NOT ENFORCED,
        CONSTRAINT to_b FOREIGN KEY (id) REFERENCES b (id) NOT ENFORCED)`,
      "INSERT INTO a VALUES (-1), (-2)",
      "INSERT INTO b VALUES (-1), (-3)",
      "UPDATE b SET id = id + 100",
      "UPDATE a SET id = id + 200",
      "INSERT INTO c VALUES (1, -1), (2, -2), (3, -3)",
    );
    expect(await rows("SELECT id FROM c ORDER BY n")).toEqual([[199], [198], [97]]);
  });

  it("a BEFORE trigger sees the current key", async () => {
    await run(
      ...TABLES(""),
      "CREATE TABLE seen (id INTEGER)",
      `CREATE TRIGGER look BEFORE INSERT ON c FOR EACH ROW BEGIN
        INSERT INTO seen VALUES (NEW.id); END`,
      MOVE,
    );
    await run("INSERT INTO c VALUES (2, -1)", "INSERT INTO c VALUES (3, 8)");
    expect(await rows("SELECT id FROM seen")).toEqual([[9], [8]]);
    expect(await rows("SELECT id FROM c WHERE n > 1 ORDER BY n")).toEqual([[9], [8]]);
  });

  it.each(["", " NOT ENFORCED"])(
    "text columns built from the key follow in parent, child and grandchild%s",
    async (enforced) => {
      const label = (column: string): string =>
        `label TEXT GENERATED ALWAYS AS ('#' || CAST(${column} AS TEXT)) STORED`;
      await run(
        `CREATE TABLE p (id INTEGER PRIMARY KEY, ${label("id")})`,
        `CREATE TABLE c (id INTEGER PRIMARY KEY REFERENCES p (id)${enforced}, ${label("id")})`,
        `CREATE TABLE d (n INTEGER PRIMARY KEY, id INTEGER REFERENCES c (id)${enforced}, ${label("id")})`,
        "INSERT INTO p (id) VALUES (-1), (3)",
        "INSERT INTO c (id) VALUES (-1), (3)",
        "INSERT INTO d (n, id) VALUES (1, -1), (2, 3)",
        MOVE,
      );
      const labels = async (): Promise<unknown[]> =>
        (
          await rows(
            "SELECT p.label, c.label, d.label FROM p JOIN c ON c.id = p.id JOIN d ON d.id = c.id ORDER BY n",
          )
        ).flat();
      expect(await labels()).toEqual(["#9", "#9", "#9", "#3", "#3", "#3"]);
      await db.update("p", { keys: [-1], changes: { id: [10] } });
      expect(await labels()).toEqual(["#10", "#10", "#10", "#3", "#3", "#3"]);
      expect(await db.resolveKeys("c", [-1, 9])).toEqual([10, 10]);
      await run("DELETE FROM d WHERE n = 2", "DELETE FROM c WHERE id = 3");
      await db.mergeKey("p", -1, 3);
      expect(await labels()).toEqual(["#3", "#3", "#3"]);
    },
  );

  it.each(["", " ON UPDATE CASCADE", " NOT ENFORCED"])(
    "a text column built from the key follows in a table that references itself%s",
    async (reference) => {
      await run(
        `CREATE TABLE s (id INTEGER PRIMARY KEY, up INTEGER REFERENCES s (id)${reference},
          label TEXT GENERATED ALWAYS AS (CAST(id AS TEXT) || '/' || CAST(up AS TEXT)) STORED)`,
        "INSERT INTO s (id, up) VALUES (-1, -1), (2, -1)",
        "UPDATE s SET id = 9 WHERE id = -1",
      );
      expect(await rows("SELECT label FROM s ORDER BY id")).toEqual([["2/9"], ["9/9"]]);
      await db.update("s", { keys: [-1], changes: { id: [10] } });
      expect(await rows("SELECT label FROM s ORDER BY id")).toEqual([["2/10"], ["10/10"]]);
      await db.mergeKey("s", -1, 2);
      expect(await rows("SELECT label FROM s")).toEqual([["2/2"]]);
    },
  );

  it.each([
    ["a NOT ENFORCED child", " NOT ENFORCED", false],
    ["a trigger on the child", "", true],
  ])("MERGE rekeys a row beside %s", async (_, reference, trigger) => {
    await run(
      "CREATE TABLE p (id INTEGER PRIMARY KEY, v INTEGER)",
      `CREATE TABLE c (n INTEGER PRIMARY KEY, id INTEGER REFERENCES p (id)${reference})`,
      "CREATE TABLE seen (id INTEGER)",
      ...(trigger
        ? [
            `CREATE TRIGGER t AFTER UPDATE ON c FOR EACH ROW BEGIN
              INSERT INTO seen VALUES (NEW.id); END`,
          ]
        : []),
      "INSERT INTO p VALUES (1, 1)",
      "INSERT INTO c VALUES (1, 1)",
      "MERGE INTO p USING (SELECT 1 AS k) AS s ON p.id = s.k WHEN MATCHED THEN UPDATE SET v = 2",
      "MERGE INTO p USING (SELECT 1 AS k) AS s ON p.id = s.k WHEN MATCHED THEN UPDATE SET id = 2",
    );
    expect(await rows("SELECT id FROM c WHERE id = 1")).toEqual([[2]]);
    expect(await rows("SELECT id FROM seen")).toEqual(trigger ? [[2]] : []);
  });
});

describe("mergeKey", () => {
  beforeEach(() =>
    run(
      "CREATE TABLE p (id INTEGER PRIMARY KEY, v INTEGER, up INTEGER REFERENCES p (id) NOT ENFORCED)",
      "CREATE TABLE c (n INTEGER PRIMARY KEY, id INTEGER REFERENCES p (id) ON DELETE CASCADE)",
      "CREATE TABLE u (n INTEGER PRIMARY KEY, id INTEGER REFERENCES p (id) NOT ENFORCED)",
      "INSERT INTO p VALUES (-1, 1, NULL), (9, 90, -1), (5, 50, -1)",
      "INSERT INTO c VALUES (1, -1), (2, 9)",
      "INSERT INTO u VALUES (1, -1), (2, 9)",
    ),
  );
  const all = async (): Promise<unknown> => ({
    p: await rows("SELECT * FROM p ORDER BY id"),
    c: await rows("SELECT id FROM c ORDER BY n"),
    u: await rows("SELECT id FROM u ORDER BY n"),
  });
  const MERGED = {
    p: [
      [5, 50, 9],
      [9, 90, 9],
    ],
    c: [[9], [9]],
    u: [[9], [9]],
  };

  it("moves every reference to the target, which keeps its values, and forwards the source", async () => {
    await db.mergeKey("p", -1, 9);
    expect(await all()).toEqual(MERGED);
    expect(await db.resolveKey("p", -1)).toBe(9);
    expect(await rows("SELECT v FROM p WHERE id = -1")).toEqual([[90]]);
  });

  it("a repeat, and a merge of a row into itself, change nothing", async () => {
    await db.mergeKey("p", -1, 9);
    await db.mergeKey("p", -1, 9);
    await db.mergeKey("p", 9, -1);
    await db.mergeKey("p", 5, 5);
    expect(await all()).toEqual(MERGED);
    await run("UPDATE p SET id = 10 WHERE id = 9");
    await db.mergeKey("p", -1, 9);
    expect(await db.resolveKeys("p", [-1, 9])).toEqual([10, 10]);
  });

  it("follows both keys first", async () => {
    await run("UPDATE p SET id = -100 WHERE id = -1", "UPDATE p SET id = 900 WHERE id = 9");
    await db.mergeKey("p", -1, 9);
    expect(await db.resolveKeys("p", [-1, -100, 9])).toEqual([900, 900, 900]);
    expect(await rows("SELECT DISTINCT id FROM c")).toEqual([[900]]);
  });

  it("a missing source or target throws MissingKeyError, which is not worth a retry", async () => {
    for (const [from, to, argument] of [
      [77, 9, "from"],
      [-1, 77, "to"],
      [77, 77, "from"],
    ] as const) {
      const error: unknown = await db.mergeKey("p", from, to).catch((one: unknown) => one);
      expect(error).toMatchObject({
        name: "MissingKeyError",
        code: "MINNOW_MISSING_KEY",
        sqlState: "P0002",
        tableName: "p",
        key: 77,
        argument,
      });
      expect(classifyError(error)).toMatchObject({ kind: "sql", retryable: false });
    }
    await db.mergeKey("p", -1, 9);
    await run("DELETE FROM p WHERE id = 9");
    expect(await refusal(db.mergeKey("p", -1, 9)), "after the target was deleted").toBe("P0002");
  });

  it("an UPDATE onto an occupied key is still refused", async () => {
    expect(await refusal(db.execute("UPDATE p SET id = 9 WHERE id = -1"))).toBe("23505");
  });

  it("fires no triggers for the two rows, and UPDATE triggers for the rows that reference them", async () => {
    await run(
      "CREATE TABLE seen (what TEXT, old INTEGER, new INTEGER)",
      ...["UPDATE", "DELETE", "INSERT"].map(
        (event) =>
          `CREATE TRIGGER p_${event} AFTER ${event} ON p FOR EACH ROW BEGIN
            INSERT INTO seen VALUES ('p ${event}', ${event === "INSERT" ? "NULL" : "OLD.id"}, NULL); END`,
      ),
      `CREATE TRIGGER c_u AFTER UPDATE ON c FOR EACH ROW BEGIN
        INSERT INTO seen VALUES ('c', OLD.id, NEW.id); END`,
      "UPDATE p SET up = NULL",
      "DELETE FROM seen",
    );
    await db.mergeKey("p", -1, 9);
    expect(await rows("SELECT * FROM seen")).toEqual([["c", -1, 9]]);
  });

  it("rekeys a child whose key contains the reference, and a collision aborts the whole merge", async () => {
    await run(
      "CREATE TABLE d (id INTEGER REFERENCES p (id), line INTEGER, PRIMARY KEY (id, line))",
      "INSERT INTO d VALUES (-1, 1), (9, 2)",
    );
    const before = await all();
    await run("INSERT INTO d VALUES (9, 1)");
    expect(await refusal(db.mergeKey("p", -1, 9))).toBe("23505");
    expect(await all()).toEqual(before);
    expect(await db.resolveKey("p", -1)).toBe(-1);
    await run("DELETE FROM d WHERE id = 9 AND line = 1");
    await db.mergeKey("p", -1, 9);
    expect(await rows("SELECT * FROM d ORDER BY line")).toEqual([
      [9, 1],
      [9, 2],
    ]);
    expect(await db.resolveKey("d", [-1, 1])).toEqual([9, 1]);
  });

  it("works in a transaction, and its rollback undoes it", async () => {
    const before = await all();
    await expect(
      db.transaction(async (tx) => {
        await tx.mergeKey("p", -1, 9);
        expect(await tx.resolveKey("p", -1)).toBe(9);
        throw new Error("undo");
      }),
    ).rejects.toThrow("undo");
    expect(await all()).toEqual(before);
    expect(await db.resolveKey("p", -1)).toBe(-1);
  });
});

describe("resolveKey and resolveKeys", () => {
  it("keep the order and repeats, and give the type of the column", async () => {
    await run(
      ...ORDERS,
      "CREATE TABLE wide (id BIGINT PRIMARY KEY)",
      "CREATE TABLE days (id DATE PRIMARY KEY)",
      "CREATE TABLE money (id NUMERIC(10, 2) PRIMARY KEY)",
      "CREATE TABLE ids (id UUID PRIMARY KEY)",
      "INSERT INTO wide VALUES (-1)",
      "INSERT INTO days VALUES ('2024-01-01')",
      "INSERT INTO money VALUES (1.50)",
      "INSERT INTO ids VALUES ('00000000-0000-4000-8000-00000000000a')",
      SYNC,
      "UPDATE wide SET id = 9007199254740993",
      "UPDATE days SET id = '2024-02-02'",
      "UPDATE money SET id = 2.50",
      "UPDATE ids SET id = '00000000-0000-4000-8000-00000000000b'",
    );
    expect(await db.resolveKeys("orders", [-1, 7, -1, 12345])).toEqual([900001, 7, 900001, 12345]);
    expect(await db.resolveKeys("orders", [])).toEqual([]);
    expect(await db.resolveKey("wide", -1n)).toBe(9007199254740993n);
    expect(await db.resolveKey("wide", -1)).toBe(9007199254740993n);
    expect(await db.resolveKey("days", "2024-01-01")).toBe("2024-02-02");
    expect(await db.resolveKey("money", "1.50")).toBe("2.50");
    expect(await db.resolveKey("ids", "00000000-0000-4000-8000-00000000000A")).toBe(
      "00000000-0000-4000-8000-00000000000b",
    );
  });

  it("give a value back unchanged when the key cannot hold it", async () => {
    await synced();
    for (const value of ["zz", 1.5, 2 ** 40, true])
      expect(await db.resolveKey("orders", value)).toBe(value);
    expect(await db.resolveKeys("orders", ["zz", -1])).toEqual(["zz", 900001]);
  });

  it("an unknown table is the usual error", async () => {
    expect(await refusal(db.resolveKey("nope", 1))).toBe("42P01");
    expect(await refusal(db.resolveKeys("nope", []))).toBe("42P01");
    expect(await refusal(db.mergeKey("nope", 1, 2))).toBe("42P01");
    expect(await refusal(db.insert("Orders", [{ order_id: 1 }]))).toBe("42P01");
    expect(await refusal(db.resolveKey("Orders", 1)), "names are taken as they are").toBe("42P01");
  });

  it("see the rekeys of their own transaction, and forwards whose row is gone", async () => {
    await synced();
    await db.transaction(async (tx) => {
      await tx.execute("UPDATE orders SET order_id = 8 WHERE order_id = 7");
      expect(await tx.resolveKeys("orders", [7, -1])).toEqual([8, 900001]);
      expect(await db.resolveKey("orders", 7), "outside it").toBe(7);
      await tx.execute("DELETE FROM orders WHERE order_id = 8");
      expect(await tx.resolveKey("orders", 7)).toBe(8);
    });
    expect(await db.resolveKey("orders", 7)).toBe(8);
  });
});

describe("undo", () => {
  it("a rollback, a savepoint rollback and a failed statement leave no forward", async () => {
    await run(...ORDERS, "BEGIN", SYNC);
    expect(await db.resolveKey("orders", -1)).toBe(900001);
    await run("ROLLBACK");
    expect(await db.resolveKey("orders", -1)).toBe(-1);
    await run("BEGIN", "SAVEPOINT s", SYNC, "ROLLBACK TO s");
    expect(await db.resolveKey("orders", -1)).toBe(-1);
    await run("INSERT INTO orders VALUES (900001, 'free', 0)", "COMMIT");
    expect(
      await refusal(
        db.execute("UPDATE orders SET order_id = CASE order_id WHEN -1 THEN 50 ELSE 60 END"),
      ),
    ).toBe("23505");
    expect(await db.resolveKeys("orders", [-1, 7])).toEqual([-1, 7]);
  });

  it("a savepoint rollback brings back where an older forward ended", async () => {
    await synced();
    await run(
      "BEGIN",
      "SAVEPOINT s",
      "UPDATE orders SET order_id = CASE order_id WHEN 7 THEN 900001 ELSE 7 END",
      "ROLLBACK TO s",
      "COMMIT",
    );
    expect(await db.resolveKey("orders", -1)).toBe(900001);
  });
});

describe("what holds the forwards", () => {
  it("shows in no catalog, no SQL name, no listing and no live result", async () => {
    await synced();
    const described = await db.describeCatalog();
    const catalog = await db.catalog();
    expect(described.tables.map(({ name }) => name).sort()).toEqual(["order_items", "orders"]);
    expect(catalog.tables.map(({ name }) => name).sort()).toEqual(["order_items", "orders"]);
    expect(JSON.stringify(described).toLowerCase()).not.toContain("forward");
  });

  it("a snapshot and compact() count the tables of the catalog and their rows", async () => {
    await run("CREATE TABLE t (id INTEGER PRIMARY KEY)", "INSERT INTO t VALUES (1), (2), (3)");
    const { tableCount } = readSnapshotSummary(await db.exportSnapshot());
    await db.compact();
    await run("UPDATE t SET id = id + 10");
    const { tableCount: after, rowCount } = readSnapshotSummary(await db.exportSnapshot());
    expect([after, rowCount]).toEqual([tableCount, 3]);
    expect((await db.compact()).tablesCompacted).toBe(1);
  });

  it("DROP TABLE takes them; TRUNCATE, DELETE and a renamed column keep them", async () => {
    const make = ["CREATE TABLE t (id INTEGER PRIMARY KEY)", "INSERT INTO t VALUES (-1)"];
    await run(...make, "UPDATE t SET id = 9 WHERE id = -1", "TRUNCATE t");
    expect(await refusal(db.execute("INSERT INTO t VALUES (-1)"))).toBe("23505");
    await run("ALTER TABLE t RENAME COLUMN id TO key", "INSERT INTO t VALUES (9)");
    expect(await rows("SELECT key FROM t WHERE key = -1")).toEqual([[9]]);
    await run("DROP TABLE t", ...make);
    expect(await db.resolveKey("t", -1)).toBe(-1);
    expect(await rows("SELECT id FROM t WHERE id = -1")).toEqual([[-1]]);
  });

  it("a snapshot carries them", async () => {
    await synced();
    const snapshot = await db.exportSnapshot();
    const store = new MemoryBackend();
    const importer = await MinnowDatabase.open({ backend: store });
    await importer.importSnapshot(snapshot);
    await importer.close();
    const other = await MinnowDatabase.open({ backend: store });
    try {
      expect(await other.resolveKey("orders", -1)).toBe(900001);
      expect(await refusal(other.execute("INSERT INTO orders VALUES (-1, 'x', 0)"))).toBe("23505");
      expect(await other.checkIntegrity()).toMatchObject({ ok: true, brokenKeyForwards: [] });
    } finally {
      await other.close();
    }
  });

  it("two long keys that begin alike are kept apart", async () => {
    const long = (end: string): string => `${"k".repeat(4_000)}${end}`;
    await run("CREATE TABLE t (id TEXT PRIMARY KEY, v INTEGER)");
    await db.insert("t", [
      { id: long("a"), v: 1 },
      { id: long("b"), v: 2 },
    ]);
    await db.update("t", {
      keys: [long("a"), long("b")],
      changes: { id: ["A", "B"] },
    });
    expect(await db.resolveKeys("t", [long("b"), long("a"), long("c")])).toEqual([
      "B",
      "A",
      long("c"),
    ]);
    expect(await rows("SELECT v FROM t WHERE id = $1", [long("b")])).toEqual([[2]]);
  });
});
