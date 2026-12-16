import { IDBFactory } from "fake-indexeddb";
import { IndexedDbBlockStore, MemoryBlockStore, type BlockStore } from "../storage/index.js";
import { describe, expect, it } from "vitest";
import { MinnowDatabase, type DatabaseRow } from "./database.js";
import { SqlCompileError } from "./errors.js";
import { DEFAULT_QUERY_MEMORY_BUDGET_BYTES, QueryMemoryBudgetError } from "./memory.js";
import {
  compileQuery,
  compileStatement,
  createPreparedQuery,
  executeQuery,
  executeRowQuery,
  topLevelFtsMatchConjuncts,
  clonePlanTree,
  applyWindowFunctions,
  bindPlanParameters,
  foldIdentifierCase,
  expandRowReferences,
  type QueryValue,
} from "./query.js";

interface QueryStoreHarness {
  readonly store: BlockStore;
  reopen(): Promise<BlockStore>;
  close(): void;
}

function queryStoreImplementations(): Array<{
  name: string;
  create(): Promise<QueryStoreHarness>;
}> {
  return [
    {
      name: "memory",
      create: async () => {
        const store = new MemoryBlockStore();
        return { store, reopen: async () => store, close: () => undefined };
      },
    },
    {
      name: "fake IndexedDB reopen",
      create: async () => {
        const indexedDB = new IDBFactory();
        const name = crypto.randomUUID();
        let store = await IndexedDbBlockStore.open({ name, indexedDB });
        return {
          store,
          reopen: async () => {
            store.close();
            store = await IndexedDbBlockStore.open({ name, indexedDB });
            return store;
          },
          close: () => store.close(),
        };
      },
    },
  ];
}

describe("public SQL queries", () => {
  it("executes filters, arithmetic, grouping, joins, and multi-column ordering", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore(), { rowsPerBlock: 2 });
    await database.createTable({
      name: "customers",
      uniqueKey: "customer_id",
      columns: [
        { name: "customer_id", type: "number" },
        { name: "segment", type: "string" },
      ],
    });
    await database.createTable({
      name: "orders",
      uniqueKey: "order_id",
      columns: [
        { name: "order_id", type: "number" },
        { name: "customer_id", type: "number" },
        { name: "status", type: "string" },
        { name: "total", type: "number" },
      ],
    });
    await database.insertBatch("customers", {
      columns: { customer_id: [1, 2, 3], segment: ["business", "consumer", "business"] },
    });
    await database.insertBatch("orders", {
      columns: {
        order_id: [1, 2, 3, 4],
        customer_id: [1, 2, 1, 3],
        status: ["paid", "paid", "pending", "paid"],
        total: [10.125, 20, 5, 30],
      },
    });

    expect(
      await database.query(
        "SELECT order_id, total * 2 AS doubled FROM orders WHERE total >= 10 ORDER BY order_id DESC LIMIT 2",
      ),
    ).toEqual({
      columns: ["order_id", "doubled"],
      columnDomains: [null, null],
      rows: [
        { order_id: 4, doubled: 60 },
        { order_id: 2, doubled: 40 },
      ],
    });
    expect(
      await database.query(
        "SELECT c.segment, o.status, COUNT(*) AS order_count, ROUND(SUM(o.total), 2) AS revenue FROM customers c JOIN orders o ON o.customer_id = c.customer_id GROUP BY c.segment, o.status ORDER BY c.segment, o.status DESC",
      ),
    ).toEqual({
      columns: ["segment", "status", "order_count", "revenue"],
      columnDomains: [null, null, null, null],
      rows: [
        { segment: "business", status: "pending", order_count: 1, revenue: 5 },
        { segment: "business", status: "paid", order_count: 2, revenue: 40.13 },
        { segment: "consumer", status: "paid", order_count: 1, revenue: 20 },
      ],
    });
  });

  it("applies a trailing ORDER BY and LIMIT to the whole set operation", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore(), { rowsPerBlock: 2 });
    await database.createTable({
      name: "items",
      uniqueKey: "id",
      columns: [
        { name: "id", type: "number" },
        { name: "kind", type: "string" },
      ],
    });
    await database.insertBatch("items", {
      columns: { id: [1, 2, 3, 4], kind: ["a", "b", "a", "b"] },
    });
    const values = async (sql: string): Promise<unknown[]> =>
      (await database.query(sql)).rows.map((row) => Object.values(row));
    // The tail names the first member's output columns, including an alias only it declares.
    expect(await values("SELECT 1 AS n UNION SELECT 2 ORDER BY n DESC")).toEqual([[2], [1]]);
    expect(
      await values(
        "SELECT id AS key FROM items WHERE id < 3 UNION SELECT id FROM items WHERE id > 2 ORDER BY key DESC LIMIT 3",
      ),
    ).toEqual([[4], [3], [2]]);
    // Three members, where the last one has no column named id at all.
    expect(
      await values(
        "SELECT id FROM items WHERE id = 1 UNION ALL SELECT id FROM items WHERE id = 2 UNION ALL SELECT 9 ORDER BY id DESC",
      ),
    ).toEqual([[9], [2], [1]]);
    // Aggregate members: the ordering column is not a group key of either member.
    expect(
      await values(
        "SELECT COUNT(*) AS n FROM items UNION ALL SELECT COUNT(*) FROM items WHERE kind = 'a' ORDER BY n",
      ),
    ).toEqual([[2], [4]]);
    expect(
      await values(
        "SELECT kind, COUNT(*) AS n FROM items GROUP BY kind UNION ALL SELECT 'all', COUNT(*) FROM items ORDER BY n DESC, kind",
      ),
    ).toEqual([
      ["all", 4],
      ["a", 2],
      ["b", 2],
    ]);
    // INTERSECT binds tighter; the tail still belongs to the outermost compound.
    expect(
      await values(
        "SELECT id FROM items WHERE id < 4 INTERSECT SELECT id FROM items WHERE id > 1 UNION SELECT 7 ORDER BY id DESC LIMIT 2 OFFSET 1",
      ),
    ).toEqual([[3], [2]]);
    expect(await values("VALUES (2), (1), (3) ORDER BY 1 DESC LIMIT 2")).toEqual([[3], [2]]);
    expect(
      await values("SELECT id FROM items WHERE id = 1 UNION ALL VALUES (7), (8) ORDER BY 1 DESC"),
    ).toEqual([[8], [7], [1]]);
    // A member-level ORDER BY still needs parentheses, as in PostgreSQL.
    await expect(
      database.query("SELECT id FROM items ORDER BY id UNION SELECT id FROM items"),
    ).rejects.toThrow("requires parentheses");
  });

  it("reads untyped strings in the typed side's type, casts with ::, and concatenates typed values", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore(), { rowsPerBlock: 2 });
    await database.createTable({
      name: "events",
      uniqueKey: "id",
      columns: [
        { name: "id", type: "number" },
        { name: "at", type: "datetime" },
        { name: "flag", type: "boolean" },
        { name: "amount", type: "number" },
        { name: "label", type: "string" },
      ],
    });
    await database.insertBatch("events", {
      columns: {
        id: [1, 2, 3],
        at: [
          new Date("2026-01-02T03:04:05Z"),
          new Date("2026-02-01T00:00:00Z"),
          new Date("2026-03-15T12:00:00Z"),
        ],
        flag: [true, false, true],
        amount: [10.5, 20.5, 30],
        label: ["a", "b", "c"],
      },
    });
    const ids = async (sql: string, params?: QueryValue[]): Promise<unknown[]> =>
      (await database.query(sql, params === undefined ? {} : { params })).rows.map((row) => row.id);
    expect(await ids("SELECT id FROM events WHERE at >= '2026-02-01' ORDER BY id")).toEqual([2, 3]);
    expect(await ids("SELECT id FROM events WHERE at = '2026-01-02 03:04:05' ORDER BY id")).toEqual(
      [1],
    );
    expect(
      await ids("SELECT id FROM events WHERE at BETWEEN '2026-01-01' AND '2026-02-01' ORDER BY id"),
    ).toEqual([1, 2]);
    expect(await ids("SELECT id FROM events WHERE at > ? ORDER BY id", ["2026-02-01"])).toEqual([
      3,
    ]);
    expect(await ids("SELECT id FROM events WHERE amount = '20.5'")).toEqual([2]);
    expect(await ids("SELECT id FROM events WHERE id IN ('1', '3') ORDER BY id")).toEqual([1, 3]);
    expect(await ids("SELECT id FROM events WHERE id = ?", ["3"])).toEqual([3]);
    expect(await ids("SELECT id FROM events WHERE flag = 't' ORDER BY id")).toEqual([1, 3]);
    expect(await ids("SELECT id FROM events WHERE flag <> 'true' ORDER BY id")).toEqual([2]);
    expect(
      await ids("SELECT id FROM events WHERE CAST(at AS DATE) >= '2026-02-01' ORDER BY id"),
    ).toEqual([2, 3]);
    // Text that does not parse in the typed side's type is still a type error, and a text
    // column beside a number literal has no operator, as in PostgreSQL.
    await expect(database.query("SELECT id FROM events WHERE at >= 'yesterday'")).rejects.toThrow(
      "comparable SQL types",
    );
    await expect(database.query("SELECT id FROM events WHERE label = 5")).rejects.toThrow(
      "comparable SQL types",
    );
    // :: is CAST and binds tighter than every operator; float8 -> integer rounds ties to even.
    expect(
      (
        await database.query(
          "SELECT amount::INTEGER AS whole, -amount::INTEGER * 2 AS scaled, (amount * 2)::INTEGER AS doubled FROM events ORDER BY id",
        )
      ).rows,
    ).toEqual([
      { whole: 10, scaled: -20, doubled: 21 },
      { whole: 20, scaled: -40, doubled: 41 },
      { whole: 30, scaled: -60, doubled: 60 },
    ]);
    expect(
      (
        await database.query(
          "SELECT CAST(2.5 AS INTEGER) AS a, CAST(3.5 AS INTEGER) AS b, CAST(-2.5 AS INTEGER) AS c, CAST(2.7 AS INTEGER) AS d",
        )
      ).rows,
    ).toEqual([{ a: 3, b: 4, c: -3, d: 3 }]);
    expect(
      (
        await database.query(
          "SELECT 'e-' || id || '/' || amount || '/' || flag AS tag FROM events ORDER BY id LIMIT 1",
        )
      ).rows,
    ).toEqual([{ tag: "e-1/10.5/true" }]);
    await expect(database.query("SELECT 1 || 2 AS n")).rejects.toThrow(
      "|| requires a string operand",
    );
  });

  it("resolves qualified ORDER BY, GROUP BY ordinals and aliases, NOW(), and LIMIT 0", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore(), { rowsPerBlock: 2 });
    await database.createTable({
      name: "sales",
      uniqueKey: "id",
      columns: [
        { name: "id", type: "number" },
        { name: "region", type: "string", nullable: true },
        { name: "amount", type: "number" },
        { name: "sold_at", type: "datetime" },
      ],
    });
    await database.insertBatch("sales", {
      columns: {
        id: [1, 2, 3, 4],
        region: ["west", null, "east", "west"],
        amount: [10, 30, 60, 80],
        sold_at: [
          new Date("2026-01-01T00:00:00Z"),
          new Date("2026-02-01T00:00:00Z"),
          new Date("2026-03-01T00:00:00Z"),
          new Date("2026-04-01T00:00:00Z"),
        ],
      },
    });
    const rows = async (sql: string): Promise<unknown[]> => (await database.query(sql)).rows;
    // The select list carries `id` unqualified; ORDER BY names it through the source alias.
    expect(await rows("SELECT id FROM sales AS s WHERE s.amount > 20 ORDER BY s.id DESC")).toEqual([
      { id: 4 },
      { id: 3 },
      { id: 2 },
    ]);
    expect(await rows("SELECT id, amount FROM sales ORDER BY sales.amount DESC LIMIT 1")).toEqual([
      { id: 4, amount: 80 },
    ]);
    // GROUP BY ordinals and output aliases resolve to the select expressions.
    expect(
      await rows(
        "SELECT COALESCE(region, 'none') AS place, COUNT(*) AS n FROM sales GROUP BY 1 ORDER BY place",
      ),
    ).toEqual([
      { place: "east", n: 1 },
      { place: "none", n: 1 },
      { place: "west", n: 2 },
    ]);
    expect(
      await rows(
        "SELECT COALESCE(region, 'none') AS place, COUNT(*) AS n FROM sales GROUP BY place ORDER BY place",
      ),
    ).toEqual([
      { place: "east", n: 1 },
      { place: "none", n: 1 },
      { place: "west", n: 2 },
    ]);
    // A select expression over a grouping expression is grouped, as PostgreSQL rules.
    expect(
      await rows(
        "SELECT FLOOR(amount / 50) * 50 AS bucket, COUNT(*) AS n FROM sales GROUP BY FLOOR(amount / 50) ORDER BY bucket",
      ),
    ).toEqual([
      { bucket: 0, n: 2 },
      { bucket: 50, n: 2 },
    ]);
    // A name that is both an alias and a source column keeps the column meaning.
    expect(
      await rows(
        "SELECT region AS region, COUNT(*) AS n FROM sales GROUP BY region ORDER BY n DESC, region",
      ),
    ).toEqual([
      { region: "west", n: 2 },
      { region: "east", n: 1 },
      { region: null, n: 1 },
    ]);
    await expect(rows("SELECT region, COUNT(*) AS n FROM sales GROUP BY 3")).rejects.toThrow(
      "GROUP BY ordinal is out of range",
    );
    await expect(rows("SELECT region, COUNT(*) AS n FROM sales GROUP BY 2")).rejects.toThrow(
      "cannot name an aggregate",
    );
    // now() is the statement clock, resolved once, including under a hidden ORDER BY column.
    expect(
      await rows(
        "SELECT id FROM sales WHERE sold_at < NOW() AND sold_at < now() ORDER BY amount DESC",
      ),
    ).toEqual([{ id: 4 }, { id: 3 }, { id: 2 }, { id: 1 }]);
    // LIMIT 0 is an empty page that still reports the column shape.
    expect(await database.query("SELECT id, amount FROM sales ORDER BY id LIMIT 0")).toEqual({
      columns: ["id", "amount"],
      columnDomains: [null, null],
      rows: [],
    });
    expect(await rows("SELECT id FROM sales ORDER BY id LIMIT 0 OFFSET 2")).toEqual([]);
  });

  it("expands SELECT DISTINCT * across executors and joins", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore(), { rowsPerBlock: 2 });
    await database.createTable({
      name: "pairs",
      columns: [
        { name: "a", type: "number" },
        { name: "b", type: "string", nullable: true },
      ],
    });
    await database.insertBatch("pairs", {
      columns: { a: [1, 1, 2, 1, 2], b: ["x", "x", "y", "z", "y"] },
    });
    const single = await database.query("SELECT DISTINCT * FROM pairs ORDER BY a, b");
    expect(single).toEqual({
      columns: ["a", "b"],
      columnDomains: [null, null],
      rows: [
        { a: 1, b: "x" },
        { a: 1, b: "z" },
        { a: 2, b: "y" },
      ],
    });
    // NULLs group as equal under DISTINCT, and the row reference agrees with the engine.
    await database.insertBatch("pairs", { columns: { a: [3, 3], b: [null, null] } });
    const withNulls = await database.query("SELECT DISTINCT * FROM pairs WHERE a = 3");
    expect(withNulls.rows).toEqual([{ a: 3, b: null }]);
    const reference = executeQuery(
      compileQuery("SELECT DISTINCT * FROM pairs WHERE a = 3"),
      new Map([
        [
          "pairs",
          [
            { a: 3, b: null },
            { a: 3, b: null },
          ] as DatabaseRow[],
        ],
      ]),
    );
    expect(reference.rows).toEqual([{ a: 3, b: null }]);

    // Joined wildcard outputs keep bare names except where two sources contribute the same
    // name, exactly like plain SELECT *: `a` comes from both sides, `b` and `tag` do not.
    await database.createTable({
      name: "tags",
      columns: [
        { name: "a", type: "number" },
        { name: "tag", type: "string" },
      ],
    });
    await database.insertBatch("tags", { columns: { a: [1, 1], tag: ["t", "t"] } });
    const joined = await database.query(
      "SELECT DISTINCT * FROM pairs p JOIN tags t ON t.a = p.a WHERE p.b = 'x'",
    );
    expect(joined).toEqual({
      columns: ["p.a", "b", "t.a", "tag"],
      columnDomains: [null, null, null, null],
      rows: [{ "p.a": 1, b: "x", "t.a": 1, tag: "t" }],
    });
  });

  it("pins a snapshot scope while fresh queries observe new commits", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.createTable({
      name: "events",
      columns: [{ name: "value", type: "number" }],
    });
    await database.insertBatch("events", { columns: { value: [1, 2] } });
    const observed = await database.snapshot(async (session) => {
      const before = await session.query("SELECT COUNT(*) AS count FROM events");
      await database.insertBatch("events", { columns: { value: [3] } });
      const still = await session.query("SELECT COUNT(*) AS count FROM events");
      const fresh = await database.query("SELECT COUNT(*) AS count FROM events");
      return { before: before.rows, still: still.rows, fresh: fresh.rows };
    });
    expect(observed.before).toEqual([{ count: 2 }]);
    expect(observed.still).toEqual([{ count: 2 }]);
    expect(observed.fresh).toEqual([{ count: 3 }]);
  });

  it("applies the execution memory budget through MinnowDatabase query preparation", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.createTable({
      name: "events",
      columns: [{ name: "value", type: "number" }],
    });
    await database.insertBatch("events", { columns: { value: [1, 2, 3] } });
    const sql = "SELECT value FROM events WHERE value >= 2 ORDER BY value";
    // A budget too small for anything must reject with spill disabled, and a generous budget
    // must execute identically; the modeled-byte precision itself is covered at the executor
    // level in vector.test.ts.
    await expect(
      database.query(sql, { executionMemoryBudgetBytes: 8, spillToStorage: false }),
    ).rejects.toThrow(QueryMemoryBudgetError);
    const generous = await database.query(sql, {
      executionMemoryBudgetBytes: 1_000_000,
      spillToStorage: false,
    });
    expect(generous.rows).toEqual([{ value: 2 }, { value: 3 }]);
  });

  it("bounds low-level query preparation and pre-resolution subqueries by default", () => {
    const tables = new Map([["rows", [{ value: 1 }, { value: 2 }, { value: 3 }] as DatabaseRow[]]]);
    const prepared = createPreparedQuery(compileQuery("SELECT value FROM rows"), tables);
    expect(prepared.memoryUsage.budgetBytes).toBe(DEFAULT_QUERY_MEMORY_BUDGET_BYTES);
    prepared.close();

    expect(() =>
      createPreparedQuery(
        compileQuery(
          "SELECT value FROM rows WHERE value IN (SELECT value FROM rows) ORDER BY value",
        ),
        tables,
        { executionMemoryBudgetBytes: 20 },
      ),
    ).toThrow(QueryMemoryBudgetError);
  });

  it("keeps catalog-typed empty MinnowDatabase queries inside the memory model", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.createTable({
      name: "empty_events",
      columns: [{ name: "value", type: "number" }],
    });
    const sql = "SELECT COUNT(*) AS count FROM empty_events";
    const exact = await database.query(sql, {
      executionMemoryBudgetBytes: 49,
      spillToStorage: false,
    });
    expect(exact).toEqual({ columns: ["count"], columnDomains: [null], rows: [{ count: 0 }] });
  });

  it("implements left joins and SQL null comparison semantics", () => {
    const plan = compileQuery(
      "SELECT a.id, b.value FROM a LEFT JOIN b ON b.id = a.id WHERE b.value != NULL ORDER BY a.id",
    );
    expect(
      executeQuery(
        plan,
        new Map([
          ["a", [{ id: 1 }, { id: 2 }]],
          ["b", [{ id: 1, value: "one" }]],
        ]),
      ).rows,
    ).toEqual([]);

    expect(
      executeQuery(
        compileQuery("SELECT a.id, b.value FROM a LEFT JOIN b ON b.id = a.id"),
        new Map([
          ["a", [{ id: null }]],
          ["b", [{ id: null, value: "must not match" }]],
        ]),
      ).rows,
    ).toEqual([{ id: null, value: null }]);
  });

  it("keeps a derived ORDER BY column that only a differently-aliased item projects", () => {
    // Projection pruning must not drop `b AS y`: the derived block's ORDER BY names the
    // source column, not the alias, and the ordering decides which rows survive the LIMIT.
    const plan = compileQuery("SELECT x FROM (SELECT x AS x, b AS y FROM t ORDER BY b LIMIT 2) d");
    const input = new Map([
      [
        "t",
        [
          { x: "third", b: 3 },
          { x: "first", b: 1 },
          { x: "fourth", b: 4 },
          { x: "second", b: 2 },
        ],
      ],
    ]);
    expect(executeQuery(plan, input).rows).toEqual([{ x: "first" }, { x: "second" }]);
    expect(executeQuery(plan, input)).toEqual(executeRowQuery(plan, input));
  });

  it("keeps ordinary row-table text out of the internal SQL-domain namespace", () => {
    const values = [
      "\0minnow-domain:numeric:10",
      "\0minnow-domain:interval:not-json",
      "\0minnow-domain:text:\0minnow-domain:uuid:not-a-uuid",
    ];
    // The unrelated empty table selects the row executor, whose public input boundary must have
    // the same escaping semantics as the columnar executor and MinnowDatabase storage scans.
    const input = new Map<string, DatabaseRow[]>([
      ["t", values.map((value, index) => ({ id: index + 1, value }))],
      ["empty", []],
    ]);
    const plan = compileQuery("SELECT value FROM t ORDER BY id");
    const expected = {
      columns: ["value"],
      columnDomains: [null],
      rows: values.map((value) => ({ value })),
    };
    expect(executeQuery(plan, input)).toEqual(expected);
    expect(executeRowQuery(plan, input)).toEqual(expected);
  });

  it("refuses DISTINCT ON positions over SELECT * rather than reading them as constants", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.execute("CREATE TABLE b (id INTEGER, v INTEGER)");
    await database.execute("INSERT INTO b VALUES (1, 2), (1, 8), (2, 7)");
    for (const sql of [
      "SELECT DISTINCT ON (1) * FROM b ORDER BY 1, 2 DESC",
      "SELECT DISTINCT ON (id) * FROM b ORDER BY 1, 2 DESC",
    ])
      await expect(database.query(sql), sql).rejects.toThrow(
        "positions cannot be used with SELECT *",
      );
    // Names work with `*`.
    const named = await database.query("SELECT DISTINCT ON (id) * FROM b ORDER BY id, v DESC");
    expect(named.rows).toEqual([
      { id: 1, v: 8 },
      { id: 2, v: 7 },
    ]);
  });

  it("refuses a statement that names a source twice (42712), UPDATE and DELETE targets included", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER)");
    await database.execute("CREATE TABLE b (id INTEGER PRIMARY KEY, v INTEGER)");
    for (const sql of [
      "SELECT a.id FROM a a, b a",
      "UPDATE a SET v = 1 FROM a WHERE a.id = 1",
      "UPDATE a t SET v = 1 FROM b t WHERE t.id = 1",
      "DELETE FROM a USING a WHERE a.id = 1",
      "DELETE FROM a t USING b t WHERE t.id = 1",
      "DELETE FROM a USING b, b WHERE a.id = b.id",
    ])
      await expect(database.execute(sql), sql).rejects.toThrow("specified more than once");
    // Distinct names, and a name reused in a subquery's own FROM, are fine.
    await database.execute("UPDATE a t SET v = 1 FROM a WHERE t.id = a.id");
    await database.query("SELECT x.id FROM a x WHERE EXISTS (SELECT 1 FROM b x WHERE x.id = 1)");
  });

  it("orders a wildcard select by a qualified column reference", async () => {
    // A wildcard select names its outputs after the source columns, so a qualified ORDER BY
    // reference has to be rewritten into that naming. Looking it up verbatim used to match no
    // output column at all, leaving the rows in insertion order with no error raised.
    const database = new MinnowDatabase(new MemoryBlockStore(), { rowsPerBlock: 4 });
    await database.createTable({
      name: "people",
      uniqueKey: "id",
      columns: [
        { name: "id", type: "number" },
        { name: "name", type: "string" },
      ],
    });
    for (let id = 0; id < 10; id += 1) {
      await database.insert("people", { id, name: `p${String(id % 3)}` });
    }
    const sorted = ["p0/0", "p0/3", "p0/6", "p0/9", "p1/1", "p1/4", "p1/7", "p2/2", "p2/5", "p2/8"];
    for (const sql of [
      "SELECT * FROM people ORDER BY name, id LIMIT 10",
      "SELECT * FROM people ORDER BY people.name, people.id LIMIT 10",
      "SELECT * FROM people p ORDER BY p.name, p.id LIMIT 10",
      "SELECT people.* FROM people ORDER BY people.name, people.id LIMIT 10",
      'SELECT "people".* FROM people ORDER BY "people"."name", "people"."id" LIMIT 10',
      "SELECT p.* FROM people p ORDER BY p.name, p.id LIMIT 10",
      'SELECT "p".* FROM people p ORDER BY "p"."name", "p"."id" LIMIT 10',
    ]) {
      const result = await database.query(sql);
      expect(result.rows.map((row) => `${String(row.name)}/${String(row.id)}`)).toEqual(sorted);
    }

    // Several sources keep bare output names unless they collide (none do here), and a
    // qualified reference resolves to the output that the wildcard expansion produced.
    await database.createTable({
      name: "pets",
      uniqueKey: "pet_id",
      columns: [
        { name: "pet_id", type: "number" },
        { name: "owner", type: "number" },
        { name: "pet_name", type: "string" },
      ],
    });
    for (let petId = 0; petId < 5; petId += 1) {
      await database.insert("pets", {
        pet_id: petId,
        owner: 9 - petId,
        pet_name: `pet${String(petId)}`,
      });
    }
    const petNames = ["pet0", "pet1", "pet2", "pet3", "pet4"];
    for (const sql of [
      "SELECT * FROM people JOIN pets ON people.id = pets.owner ORDER BY pet_name",
      "SELECT * FROM people JOIN pets ON people.id = pets.owner ORDER BY pets.pet_name",
      "SELECT * FROM people o JOIN pets t ON o.id = t.owner ORDER BY t.pet_name",
    ]) {
      const result = await database.query(sql);
      expect(result.rows.map((row) => row.pet_name)).toEqual(petNames);
    }

    // Shape-dependent lowerings bind the wildcard before they run: an unselected joined sort
    // key becomes hidden, DISTINCT groups exactly the chosen source, and windows receive the
    // expanded columns rather than an unresolved `people.*` sentinel.
    expect(
      (
        await database.query(
          "SELECT people.* FROM people JOIN pets ON people.id = pets.owner " +
            "ORDER BY pets.pet_name",
        )
      ).rows.map((row) => row.id),
    ).toEqual([9, 8, 7, 6, 5]);
    expect(
      (
        await database.query(
          "SELECT DISTINCT people.* FROM people JOIN pets ON people.id = pets.owner " +
            "ORDER BY people.id",
        )
      ).rows.map((row) => row.id),
    ).toEqual([5, 6, 7, 8, 9]);
    expect(
      (
        await database.query(
          "SELECT people.*, ROW_NUMBER() OVER (ORDER BY people.id) AS position " +
            "FROM people JOIN pets ON people.id = pets.owner ORDER BY people.id",
        )
      ).rows.map((row) => [row.id, row.position]),
    ).toEqual([
      [5, 1],
      [6, 2],
      [7, 3],
      [8, 4],
      [9, 5],
    ]);

    // A qualified reference that resolves to nothing is rejected, never dropped.
    await expect(database.query("SELECT * FROM people ORDER BY people.nope")).rejects.toThrow(
      "Unknown column: people.nope",
    );
    await expect(database.query("SELECT * FROM people p ORDER BY people.name")).rejects.toThrow(
      "Unknown table alias: people",
    );

    // Both executors resolve the same way, including for a schema-less row table.
    const plan = compileQuery("SELECT * FROM t ORDER BY t.x DESC");
    const input = new Map([
      [
        "t",
        [
          { x: 1, y: "a" },
          { x: 3, y: "b" },
          { x: 2, y: "c" },
        ],
      ],
    ]);
    expect(executeQuery(plan, input).rows).toEqual([
      { x: 3, y: "b" },
      { x: 2, y: "c" },
      { x: 1, y: "a" },
    ]);
    expect(executeRowQuery(plan, input)).toEqual(executeQuery(plan, input));
    // `u` is no source of this block: PostgreSQL's "missing FROM-clause entry for table u". The
    // qualified key is never matched to the output `x` by its bare name.
    expect(() => executeRowQuery(compileQuery("SELECT * FROM t ORDER BY u.x"), input)).toThrow(
      "Unknown table alias: u",
    );
  });

  it("rejects a grouped full-text select item missing from GROUP BY", () => {
    // MATCH(*) carries no column children before expansion, but it is never constant across
    // a group; both executors share this rejection through validateGrouping.
    const input = new Map([["t", [{ x: "quick fox" }, { x: "lazy dog" }]]]);
    for (const sql of [
      "SELECT MATCH(*) AGAINST 'quick' AS m, COUNT(*) AS c FROM t",
      "SELECT MATCH(x) AGAINST 'quick' AS m, COUNT(*) AS c FROM t",
    ]) {
      const plan = compileQuery(sql);
      expect(() => executeQuery(plan, input)).toThrow("must appear in GROUP BY");
      expect(() => executeRowQuery(plan, input)).toThrow("must appear in GROUP BY");
    }
  });

  it("rejects unsafe and malformed statements", async () => {
    expect(() => compileQuery("DELETE FROM events")).toThrow("Expected SELECT");
    expect(() => compileQuery("SELECT * FROM events; SELECT * FROM events")).toThrow(
      "one SELECT statement",
    );
    expect(() => compileQuery("SELECT ROUND(value, 1, 2) FROM events")).toThrow(
      "ROUND requires one or two arguments",
    );
    expect(() => compileQuery("SELECT 'unfinished FROM events")).toThrow(
      "Unterminated string literal",
    );
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.createTable({ name: "events", columns: [{ name: "value", type: "number" }] });
    await expect(database.query("SELECT missing FROM events")).rejects.toThrow(
      "Ambiguous or missing column",
    );
    await expect(database.query("SELECT value, COUNT(*) AS count FROM events")).rejects.toThrow(
      "must appear in GROUP BY",
    );
    await expect(
      database.query("SELECT e.value FROM events e JOIN events e ON e.value = e.value"),
    ).rejects.toThrow('table name "e" specified more than once');
  });

  it("allows comment markers and statement delimiters inside string literals", () => {
    const plan = compileQuery("SELECT '--;/*' AS marker FROM events;");
    expect(executeQuery(plan, new Map([["events", [{ value: 1 }]]]))).toEqual({
      columns: ["marker"],
      columnDomains: [null],
      rows: [{ marker: "--;/*" }],
    });
    // The same markers outside a literal are comments (E161, T351), and skipping one leaves the
    // statement exactly as it would read without it.
    const commented = new Map([["events", [{ value: 1 }]]]);
    expect(executeQuery(compileQuery("SELECT value FROM events -- comment"), commented)).toEqual(
      executeQuery(compileQuery("SELECT value FROM events"), commented),
    );
    expect(executeQuery(compileQuery("SELECT /* comment */ value FROM events"), commented)).toEqual(
      executeQuery(compileQuery("SELECT value FROM events"), commented),
    );
    expect(() => compileQuery("SELECT value FROM events /* unterminated")).toThrow(
      "Unterminated comment",
    );
  });

  it("executes an already materialized prepared plan repeatedly", () => {
    const plan = compileQuery("SELECT COUNT(*) AS count FROM rows");
    const prepared = createPreparedQuery(plan, new Map([["rows", [{ value: 1 }, { value: 2 }]]]));
    expect(prepared.execute()).toEqual({
      columns: ["count"],
      columnDomains: [null],
      rows: [{ count: 2 }],
    });
    expect(prepared.execute()).toEqual({
      columns: ["count"],
      columnDomains: [null],
      rows: [{ count: 2 }],
    });
  });

  it("isolates every prepared result from caller mutations", () => {
    const prepared = createPreparedQuery(
      compileQuery("SELECT id, happened FROM rows ORDER BY id"),
      new Map([
        [
          "rows",
          [
            { id: 1, happened: new Date("2025-01-01T00:00:00.000Z") },
            { id: 2, happened: new Date("2025-01-02T00:00:00.000Z") },
          ],
        ],
      ]),
    );
    const first = prepared.execute();
    first.columns[0] = "changed";
    const firstDate = first.rows[0]?.happened;
    if (!(firstDate instanceof Date)) throw new Error("Prepared datetime result is missing");
    firstDate.setUTCFullYear(2030);
    if (first.rows[0] !== undefined) first.rows[0].id = 99;
    first.rows.push({ id: 3, happened: null });

    expect(prepared.execute()).toEqual({
      columns: ["id", "happened"],
      columnDomains: [null, null],
      rows: [
        { id: 1, happened: new Date("2025-01-01T00:00:00.000Z") },
        { id: 2, happened: new Date("2025-01-02T00:00:00.000Z") },
      ],
    });
    prepared.close();
    prepared.close();
    expect(() => prepared.execute()).toThrow("Prepared query is closed");
  });

  it("streams multi-batch joins directly into aggregate state", () => {
    const customers = Array.from({ length: 3_000 }, (_, index) => ({
      customer_id: index + 1,
      segment: ["business", "consumer", "public"][index % 3] ?? "business",
    }));
    const orders = Array.from({ length: 7_000 }, (_, index) => ({
      order_id: index + 1,
      customer_id: (index % customers.length) + 1,
      total: (index % 17) + 0.25,
    }));
    const sql =
      "SELECT c.segment, COUNT(*) AS order_count, SUM(o.total) AS revenue FROM customers c JOIN orders o ON o.customer_id = c.customer_id GROUP BY c.segment ORDER BY c.segment";
    const plan = compileQuery(sql);
    const input = new Map<string, DatabaseRow[]>([
      ["customers", customers],
      ["orders", orders],
    ]);

    expect(executeQuery(plan, input)).toEqual(executeRowQuery(plan, input));
  });

  it("deduplicates DISTINCT output through the grouped executor", () => {
    const rows = [
      { region: "west", tier: 1 },
      { region: "west", tier: 1 },
      { region: "east", tier: 1 },
      { region: "west", tier: 2 },
      { region: null, tier: 1 },
      { region: null, tier: 1 },
      { region: "east", tier: null },
    ];
    const input = new Map([["rows", rows]]);
    for (const sql of [
      "SELECT DISTINCT region FROM rows",
      "SELECT DISTINCT region, tier FROM rows ORDER BY region, tier LIMIT 4",
      "SELECT DISTINCT tier + 1 AS bumped FROM rows ORDER BY bumped",
    ]) {
      const plan = compileQuery(sql);
      const columnar = executeQuery(plan, input);
      expect(columnar).toEqual(executeRowQuery(plan, input));
    }
    const distinctPairs = executeQuery(
      compileQuery("SELECT DISTINCT region, tier FROM rows"),
      input,
    );
    expect(distinctPairs.rows).toHaveLength(5);
  });

  it("filters groups with HAVING in both executors", () => {
    const rows = [
      { category: "a", value: 1 },
      { category: "a", value: 2 },
      { category: "b", value: 10 },
      { category: "b", value: 20 },
      { category: "b", value: 30 },
      { category: "c", value: null },
    ];
    const input = new Map([["rows", rows]]);
    for (const sql of [
      "SELECT category, COUNT(*) AS count FROM rows GROUP BY category HAVING COUNT(*) > 1 ORDER BY category",
      "SELECT category, SUM(value) AS total FROM rows GROUP BY category HAVING SUM(value) >= 3 AND category != 'b' ORDER BY category",
      "SELECT category, AVG(value) AS mean FROM rows GROUP BY category HAVING MIN(value) > 1 ORDER BY category",
      "SELECT COUNT(*) AS count FROM rows HAVING COUNT(*) > 100",
      "SELECT COUNT(*) AS count FROM rows HAVING COUNT(*) > 1",
    ]) {
      const plan = compileQuery(sql);
      expect(executeQuery(plan, input)).toEqual(executeRowQuery(plan, input));
    }
    const filtered = executeQuery(
      compileQuery(
        "SELECT category, COUNT(*) AS count FROM rows GROUP BY category HAVING COUNT(*) > 1 ORDER BY category",
      ),
      input,
    );
    expect(filtered.rows).toEqual([
      { category: "a", count: 2 },
      { category: "b", count: 3 },
    ]);
  });

  it("executes derived tables and non-recursive CTEs in both executors", () => {
    const rows = [
      { region: "west", amount: 10 },
      { region: "west", amount: 20 },
      { region: "east", amount: 5 },
      { region: "east", amount: 40 },
      { region: null, amount: 7 },
    ];
    const input = new Map([["rows", rows]]);
    for (const sql of [
      "SELECT d.doubled FROM (SELECT amount * 2 AS doubled FROM rows) d WHERE d.doubled > 10 ORDER BY d.doubled",
      "SELECT t.region, t.total FROM (SELECT region, SUM(amount) AS total FROM rows GROUP BY region) t ORDER BY t.total DESC",
      "WITH totals AS (SELECT region, SUM(amount) AS total FROM rows GROUP BY region) SELECT COUNT(*) AS regions, MAX(total) AS peak FROM totals",
      "WITH big AS (SELECT amount FROM rows WHERE amount >= 10), bigger AS (SELECT amount FROM big WHERE amount >= 20) SELECT COUNT(*) AS count FROM bigger",
      "WITH west AS (SELECT region, amount FROM rows WHERE region = 'west') SELECT r.amount, w.amount AS west_amount FROM rows r JOIN west w ON w.amount = r.amount ORDER BY r.amount",
    ]) {
      const plan = compileQuery(sql);
      expect(executeQuery(plan, input)).toEqual(executeRowQuery(plan, input));
    }
    const nested = executeQuery(
      compileQuery(
        "WITH totals AS (SELECT region, SUM(amount) AS total FROM rows GROUP BY region) SELECT COUNT(*) AS regions, MAX(total) AS peak FROM totals",
      ),
      input,
    );
    expect(nested.rows).toEqual([{ regions: 3, peak: 45 }]);
  });

  it("evaluates IN lists and uncorrelated subqueries in both executors", () => {
    const rows = [
      { region: "west", amount: 10 },
      { region: "west", amount: 20 },
      { region: "east", amount: 5 },
      { region: "east", amount: 40 },
      { region: "north", amount: 15 },
      { region: null, amount: 7 },
    ];
    const input = new Map([["rows", rows]]);
    for (const sql of [
      "SELECT region, amount FROM rows WHERE region IN ('west', 'north') ORDER BY amount",
      "SELECT region, amount FROM rows WHERE amount NOT IN (5, 40) ORDER BY amount",
      "SELECT region, amount FROM rows WHERE amount IN (5, 10, 15, 100) ORDER BY amount",
      "SELECT region FROM rows WHERE amount > (SELECT AVG(amount) FROM rows) ORDER BY region",
      "SELECT region, amount FROM rows WHERE region IN (SELECT region FROM rows WHERE amount > 15) ORDER BY amount",
      "SELECT (SELECT MAX(amount) FROM rows) AS peak FROM rows LIMIT 1",
      "SELECT region FROM rows WHERE amount > (SELECT MIN(amount) FROM rows WHERE amount > 100) ORDER BY region",
    ]) {
      const plan = compileQuery(sql);
      expect(executeQuery(plan, input)).toEqual(executeRowQuery(plan, input));
    }

    const notInWithNull = executeQuery(
      compileQuery("SELECT amount FROM rows WHERE region NOT IN ('west', NULL)"),
      input,
    );
    expect(notInWithNull.rows).toEqual([]);
    const emptyScalar = executeQuery(
      compileQuery(
        "SELECT region FROM rows WHERE amount > (SELECT MAX(amount) FROM rows WHERE amount > 100)",
      ),
      input,
    );
    expect(emptyScalar.rows).toEqual([]);
  });

  it("computes ROW_NUMBER, RANK, and DENSE_RANK windows in both executors", () => {
    const rows = [
      { region: "west", amount: 10 },
      { region: "west", amount: 20 },
      { region: "west", amount: 20 },
      { region: "east", amount: 5 },
      { region: "east", amount: 40 },
      { region: null, amount: 7 },
    ];
    const input = new Map([["rows", rows]]);
    for (const sql of [
      "SELECT region, amount, ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount DESC) AS rn FROM rows ORDER BY region, rn",
      "SELECT region, amount, RANK() OVER (PARTITION BY region ORDER BY amount) AS r, DENSE_RANK() OVER (PARTITION BY region ORDER BY amount) AS dr FROM rows ORDER BY region, amount",
      "SELECT amount, ROW_NUMBER() OVER (ORDER BY amount) AS rn FROM rows WHERE amount > 5 ORDER BY rn LIMIT 3",
      "SELECT region, ROW_NUMBER() OVER () AS rn FROM rows ORDER BY rn",
    ]) {
      const plan = compileQuery(sql);
      expect(executeQuery(plan, input)).toEqual(executeRowQuery(plan, input));
    }
    const ranked = executeQuery(
      compileQuery(
        "SELECT region, amount, RANK() OVER (PARTITION BY region ORDER BY amount) AS r, DENSE_RANK() OVER (PARTITION BY region ORDER BY amount) AS dr FROM rows WHERE region = 'west' ORDER BY amount",
      ),
      input,
    );
    expect(ranked.rows).toEqual([
      { region: "west", amount: 10, r: 1, dr: 1 },
      { region: "west", amount: 20, r: 2, dr: 2 },
      { region: "west", amount: 20, r: 2, dr: 2 },
    ]);
    expect(() => compileQuery("SELECT region FROM rows WHERE ROW_NUMBER() OVER () > 1")).toThrow(
      "Window functions are only allowed in the select list",
    );
    // A window is an expression, so it composes like one: the arithmetic around it happens after
    // the window has run, over the column it produced.
    const composed = compileQuery(
      `SELECT region,
              amount,
              ROW_NUMBER() OVER (ORDER BY amount, region) + 1 AS rn,
              amount - LAG(amount) OVER (ORDER BY amount, region) AS change,
              ROUND(100.0 * amount / SUM(amount) OVER (), 1) AS pct
       FROM rows ORDER BY amount, region`,
    );
    expect(executeQuery(composed, input).rows).toEqual([
      { region: "east", amount: 5, rn: 2, change: null, pct: 4.9 },
      { region: null, amount: 7, rn: 3, change: 2, pct: 6.9 },
      { region: "west", amount: 10, rn: 4, change: 3, pct: 9.8 },
      { region: "west", amount: 20, rn: 5, change: 10, pct: 19.6 },
      { region: "west", amount: 20, rn: 6, change: 0, pct: 19.6 },
      { region: "east", amount: 40, rn: 7, change: 20, pct: 39.2 },
    ]);
    expect(executeQuery(composed, input)).toEqual(executeRowQuery(composed, input));
    // A window over a grouped block ranks the groups: SQL runs it after GROUP BY and HAVING, so
    // its ORDER BY reads the aggregates.
    const rankedGroups = compileQuery(
      `SELECT region, COUNT(*) AS c, SUM(amount) AS total,
              ROW_NUMBER() OVER (ORDER BY SUM(amount) DESC) AS rn,
              SUM(SUM(amount)) OVER () AS everything
       FROM rows GROUP BY region HAVING COUNT(*) > 1 ORDER BY rn`,
    );
    expect(executeQuery(rankedGroups, input).rows).toEqual([
      { region: "west", c: 3, total: 50, rn: 1, everything: 95 },
      { region: "east", c: 2, total: 45, rn: 2, everything: 95 },
    ]);
    expect(executeQuery(rankedGroups, input)).toEqual(executeRowQuery(rankedGroups, input));
    // What is still refused is a window reading a column the grouping threw away.
    expect(() =>
      compileQuery(
        "SELECT region, COUNT(*) AS c, ROW_NUMBER() OVER (ORDER BY amount) AS rn FROM rows GROUP BY region",
      ),
    ).toThrow("OVER(...) must use aggregates or GROUP BY expressions");
    const windowTotal = executeQuery(
      compileQuery("SELECT region, SUM(amount) OVER () AS s FROM rows ORDER BY region"),
      input,
    );
    expect(windowTotal.rows.every((row) => row.s === 102)).toBe(true);
  });

  it("combines UNION and UNION ALL members in both executors", () => {
    const west = [
      { region: "west", amount: 10 },
      { region: "west", amount: 10 },
      { region: "west", amount: 20 },
    ];
    const east = [
      { region: "east", amount: 10 },
      { region: "west", amount: 10 },
    ];
    const input = new Map([
      ["west", west],
      ["east", east],
    ]);
    for (const sql of [
      "SELECT region, amount FROM west UNION SELECT region, amount FROM east ORDER BY region, amount",
      "SELECT region, amount FROM west UNION ALL SELECT region, amount FROM east ORDER BY amount, region",
      "SELECT region, amount FROM west UNION SELECT region, amount FROM east UNION ALL SELECT region, amount FROM east ORDER BY region, amount LIMIT 4",
      "(SELECT region, amount FROM west ORDER BY amount DESC LIMIT 1) UNION (SELECT region, amount FROM east LIMIT 1) ORDER BY region",
      "SELECT amount FROM west WHERE amount IN (SELECT amount FROM east) UNION SELECT amount FROM east ORDER BY amount",
    ]) {
      const plan = compileQuery(sql);
      expect(executeQuery(plan, input)).toEqual(executeRowQuery(plan, input));
    }
    const distinctUnion = executeQuery(
      compileQuery(
        "SELECT region, amount FROM west UNION SELECT region, amount FROM east ORDER BY region, amount",
      ),
      input,
    );
    expect(distinctUnion.rows).toEqual([
      { region: "east", amount: 10 },
      { region: "west", amount: 10 },
      { region: "west", amount: 20 },
    ]);
    const allUnion = executeQuery(
      compileQuery("SELECT region, amount FROM west UNION ALL SELECT region, amount FROM east"),
      input,
    );
    expect(allUnion.rows).toHaveLength(5);
    expect(() =>
      compileQuery("SELECT region FROM west ORDER BY region UNION SELECT region FROM east"),
    ).toThrow("ORDER BY or LIMIT in a UNION member requires parentheses");
    expect(() =>
      executeRowQuery(
        compileQuery("SELECT region, amount FROM west UNION SELECT region FROM east"),
        input,
      ),
    ).toThrow("UNION members must select the same number of columns");

    const signedZero = compileQuery("SELECT -0 AS value UNION SELECT 0 AS value");
    expect(executeRowQuery(signedZero, new Map()).rows).toHaveLength(1);
    expect(executeQuery(signedZero, new Map()).rows).toHaveLength(1);
  });

  it("rejects unsupported subquery forms explicitly", () => {
    const rows = [{ region: "west", amount: 10 }];
    const input = new Map([["rows", rows]]);
    expect(() =>
      executeRowQuery(
        compileQuery("SELECT region FROM rows WHERE amount > (SELECT amount FROM rows)"),
        new Map([["rows", [...rows, { region: "east", amount: 4 }]]]),
      ),
    ).toThrow("A scalar subquery returned 2 rows");
    expect(() =>
      executeRowQuery(
        compileQuery("SELECT region FROM rows WHERE amount > (SELECT region, amount FROM rows)"),
        input,
      ),
    ).toThrow("A scalar subquery must select exactly one column");
    // Correlated predicates decorrelate inside larger boolean expressions too.
    const nestedCorrelation = compileQuery(
      "SELECT region FROM rows r WHERE amount < 0 OR amount IN " +
        "(SELECT amount FROM rows q WHERE q.amount = r.amount)",
    );
    expect(executeRowQuery(nestedCorrelation, input).rows).toEqual([{ region: "west" }]);
    expect(executeQuery(nestedCorrelation, input).rows).toEqual([{ region: "west" }]);
    expect(() => compileQuery("SELECT region FROM rows WHERE region IN (*)")).toThrow(
      "IN lists accept only scalar expressions",
    );
    const havingIn = compileQuery(
      "SELECT region, COUNT(*) AS count FROM rows GROUP BY region HAVING region IN ('west')",
    );
    expect(executeRowQuery(havingIn, input).rows).toEqual(executeQuery(havingIn, input).rows);
  });

  it("rejects unsupported derived table and CTE forms explicitly", () => {
    expect(() => compileQuery("SELECT * FROM (SELECT value FROM rows)")).toThrow(
      "A derived table requires an alias",
    );
    // Non-recursive CTEs can shadow a base table of the same name (inner references resolve to
    // the base table, matching PostgreSQL, rather than failing at parse time as recursive).
    const selfNamed = compileQuery(
      "WITH r AS (SELECT value FROM r WHERE value > 1) SELECT value FROM r",
    );
    const baseInput = new Map([["r", [{ value: 1 }, { value: 2 }, { value: 3 }]]]);
    expect(executeQuery(selfNamed, baseInput).rows).toEqual([{ value: 2 }, { value: 3 }]);
    expect(executeRowQuery(selfNamed, baseInput).rows).toEqual([{ value: 2 }, { value: 3 }]);
    expect(() =>
      compileQuery(
        "WITH a AS (SELECT value FROM rows), a AS (SELECT value FROM rows) SELECT value FROM a",
      ),
    ).toThrow("Duplicate CTE name: a");
  });

  it("evaluates IS NULL, BETWEEN, and COUNT(DISTINCT) in both executors", () => {
    const rows = [
      { region: "west", amount: 10 },
      { region: "west", amount: 20 },
      { region: null, amount: 5 },
      { region: "east", amount: null },
      { region: "east", amount: 20 },
      { region: "west", amount: 20 },
    ];
    const input = new Map([["rows", rows]]);
    for (const sql of [
      "SELECT amount FROM rows WHERE region IS NULL",
      "SELECT region, amount FROM rows WHERE region IS NOT NULL AND amount IS NOT NULL ORDER BY region, amount",
      "SELECT region FROM rows WHERE amount BETWEEN 10 AND 20 ORDER BY region",
      "SELECT COUNT(DISTINCT region) AS regions FROM rows",
      "SELECT region, COUNT(DISTINCT amount) AS amounts FROM rows GROUP BY region ORDER BY region",
      "SELECT COUNT(DISTINCT amount) AS amounts FROM rows WHERE region IS NOT NULL",
      "SELECT region, COUNT(*) AS count FROM rows GROUP BY region HAVING MAX(amount) IS NOT NULL",
    ]) {
      const plan = compileQuery(sql);
      expect(executeQuery(plan, input), sql).toEqual(executeRowQuery(plan, input));
    }
    const distinctRegions = executeQuery(
      compileQuery("SELECT COUNT(DISTINCT region) AS regions FROM rows"),
      input,
    );
    expect(distinctRegions.rows).toEqual([{ regions: 2 }]);
    const grouped = executeQuery(
      compileQuery(
        "SELECT region, COUNT(DISTINCT amount) AS amounts FROM rows GROUP BY region ORDER BY region",
      ),
      input,
    );
    expect(grouped.rows).toEqual([
      { region: "east", amounts: 1 },
      { region: "west", amounts: 2 },
      { region: null, amounts: 1 },
    ]);
    const constants = executeQuery(
      compileQuery("SELECT 'total' AS tag, COUNT(*) AS count FROM rows"),
      input,
    );
    expect(constants.rows).toEqual([{ tag: "total", count: 6 }]);
    expect(() => compileQuery("SELECT UPPER(DISTINCT region) AS r FROM rows")).toThrow(
      "DISTINCT is only supported inside aggregate functions",
    );
    // A DISTINCT aggregate sits beside ordinary ones, several to a select, and inside arithmetic:
    // each carries its own set of seen values rather than the select carrying one.
    const mixed = compileQuery(
      `SELECT COUNT(DISTINCT region) AS regions,
              COUNT(DISTINCT amount) AS amounts,
              SUM(amount) AS total,
              COUNT(*) AS rows_seen,
              SUM(amount) / COUNT(DISTINCT region) AS per_region
       FROM rows`,
    );
    expect(executeQuery(mixed, input).rows).toEqual([
      { regions: 2, amounts: 3, total: 75, rows_seen: 6, per_region: 37.5 },
    ]);
    expect(executeQuery(mixed, input)).toEqual(executeRowQuery(mixed, input));
    const notBetween = compileQuery("SELECT region FROM rows WHERE amount NOT BETWEEN 1 AND 5");
    expect(executeQuery(notBetween, input)).toEqual(executeRowQuery(notBetween, input));
    expect(executeQuery(notBetween, input).rows).toEqual([
      { region: "west" },
      { region: "west" },
      { region: "east" },
      { region: "west" },
    ]);
  });

  it("rejects unsupported DISTINCT and HAVING forms explicitly", () => {
    // DISTINCT * compiles; its wildcard expands against input schemas at execution.
    expect(compileQuery("SELECT DISTINCT * FROM rows").distinctWildcard).toBe(true);
    // DISTINCT over a grouped, aggregated, or windowed block takes the distinct rows of that
    // block's output, as PostgreSQL does; the block runs inside a derived table.
    for (const sql of [
      "SELECT DISTINCT COUNT(*) AS count FROM rows",
      "SELECT DISTINCT category FROM rows GROUP BY category",
      "SELECT DISTINCT category FROM rows GROUP BY category HAVING COUNT(*) > 1",
      "SELECT DISTINCT category, ROW_NUMBER() OVER (ORDER BY category) AS rn FROM rows",
    ]) {
      expect(compileQuery(sql).base.alias, sql).toBe("(distinct)");
    }
    expect(() => compileQuery("SELECT value FROM rows HAVING value > 1")).toThrow(
      "HAVING requires GROUP BY or aggregate functions",
    );
    // Whether a HAVING side is grouped is judged at execution, once a primary key in GROUP BY
    // can make its row's other columns legal; the statement alone cannot tell.
    expect(() =>
      executeRowQuery(
        compileQuery(
          "SELECT category, COUNT(*) AS count FROM rows GROUP BY category HAVING value > 1",
        ),
        new Map([["rows", []]]),
      ),
    ).toThrow("HAVING conditions must use aggregates, literals, or GROUP BY expressions");
  });

  it("matches the row reference for empty and null aggregate groups", () => {
    const rows = [
      { category: null, value: null },
      { category: null, value: 2 },
      { category: "x", value: 4 },
    ];
    for (const sql of [
      "SELECT COUNT(*) AS count, SUM(value) AS sum, AVG(value) AS average FROM rows",
      "SELECT category, COUNT(value) AS count, MIN(value) AS minimum, MAX(value) AS maximum FROM rows GROUP BY category ORDER BY category",
    ]) {
      const plan = compileQuery(sql);
      const input = new Map([["rows", rows]]);
      expect(executeQuery(plan, input)).toEqual(executeRowQuery(plan, input));
    }
  });

  it("replays mutation segments into column vectors before execution", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore(), { rowsPerBlock: 2 });
    await database.createTable({
      name: "accounts",
      uniqueKey: "account_id",
      columns: [
        { name: "account_id", type: "number" },
        { name: "kind", type: "string" },
        { name: "balance", type: "number" },
      ],
    });
    await database.insertBatch("accounts", {
      columns: {
        account_id: [1, 2, 3],
        kind: ["personal", "business", "personal"],
        balance: [10, 20, 30],
      },
    });
    await database.update("accounts", 2, { balance: 25 });
    await database.deleteBatch("accounts", { keys: [1] });
    await database.upsertBatch("accounts", {
      columns: {
        account_id: [3, 4],
        kind: ["business", "personal"],
        balance: [35, 40],
      },
    });

    expect(
      await database.query(
        "SELECT kind, COUNT(*) AS count, SUM(balance) AS total FROM accounts GROUP BY kind ORDER BY kind",
      ),
    ).toEqual({
      columns: ["kind", "count", "total"],
      columnDomains: [null, null, null],
      rows: [
        { kind: "business", count: 2, total: 60 },
        { kind: "personal", count: 1, total: 40 },
      ],
    });
  });

  it("queries projected columns directly from compacted append-only segments", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore(), { rowsPerBlock: 2 });
    await database.createTable({
      name: "events",
      uniqueKey: "event_id",
      columns: [
        { name: "event_id", type: "number" },
        { name: "category", type: "string" },
        { name: "value", type: "number" },
      ],
    });
    await database.insertBatch("events", {
      columns: { event_id: [1, 2], category: ["a", "b"], value: [10, 20] },
    });
    await database.insertBatch("events", {
      columns: { event_id: [3, 4], category: ["a", "b"], value: [30, 40] },
    });
    expect((await database.compactTable("events")).compacted).toBe(true);

    expect(
      await database.query(
        "SELECT category, COUNT(*) AS count, SUM(value) AS total FROM events GROUP BY category ORDER BY category",
      ),
    ).toEqual({
      columns: ["category", "count", "total"],
      columnDomains: [null, null, null],
      rows: [
        { category: "a", count: 2, total: 40 },
        { category: "b", count: 2, total: 60 },
      ],
    });
  });

  for (const implementation of queryStoreImplementations()) {
    it(`preserves typed mutation queries across snapshots and compaction in ${implementation.name}`, async () => {
      const harness = await implementation.create();
      try {
        let database = new MinnowDatabase(harness.store, { compression: "raw", rowsPerBlock: 2 });
        await database.createTable({
          name: "accounts",
          uniqueKey: "account_id",
          columns: [
            { name: "account_id", type: "string" },
            { name: "kind", type: "string" },
            { name: "active", type: "boolean", nullable: true },
            { name: "balance", type: "number", nullable: true },
            { name: "opened", type: "datetime" },
          ],
        });
        const base = await database.insertBatch("accounts", {
          columns: {
            account_id: ["a", "b", "c"],
            kind: ["personal", "business", "personal"],
            active: [true, false, null],
            balance: [10, 20, null],
            opened: [
              new Date("2025-01-01T00:00:00.000Z"),
              new Date("2025-01-02T00:00:00.000Z"),
              new Date("2025-01-03T00:00:00.000Z"),
            ],
          },
        });
        await database.update("accounts", "b", { active: true, balance: 25 });
        await database.deleteBatch("accounts", { keys: ["a"] });
        await database.insert("accounts", {
          account_id: "a",
          kind: "returned",
          active: false,
          balance: 11,
          opened: new Date("2025-02-01T00:00:00.000Z"),
        });
        await database.upsertBatch("accounts", {
          columns: {
            account_id: ["c", "d"],
            kind: ["business", "personal"],
            active: [true, true],
            balance: [30, 40],
            opened: [new Date("2025-02-03T00:00:00.000Z"), new Date("2025-02-04T00:00:00.000Z")],
          },
        });

        const aggregateSql =
          "SELECT kind, active, COUNT(*) AS count, SUM(balance) AS total FROM accounts GROUP BY kind, active ORDER BY kind, active";
        const historical = {
          columns: ["kind", "active", "count", "total"],
          columnDomains: [null, null, null, null],
          rows: [
            { kind: "business", active: false, count: 1, total: 20 },
            { kind: "personal", active: true, count: 1, total: 10 },
            { kind: "personal", active: null, count: 1, total: null },
          ],
        };
        const current = {
          columns: ["kind", "active", "count", "total"],
          columnDomains: [null, null, null, null],
          rows: [
            { kind: "business", active: true, count: 2, total: 55 },
            { kind: "personal", active: true, count: 1, total: 40 },
            { kind: "returned", active: false, count: 1, total: 11 },
          ],
        };
        expect(await database.query(aggregateSql, { version: base.version })).toEqual(historical);
        expect(await database.query(aggregateSql)).toEqual(current);

        const compaction = await database.compactTable("accounts", { maxBlocksPerStep: 1 });
        expect(compaction.compacted).toBe(true);
        expect(await database.query(aggregateSql)).toEqual(current);
        expect(await database.query(aggregateSql, { version: base.version })).toEqual(historical);

        database = new MinnowDatabase(await harness.reopen());
        expect(await database.query(aggregateSql)).toEqual(current);
        expect(await database.query(aggregateSql, { version: base.version })).toEqual(historical);
        expect(
          await database.query("SELECT account_id, opened FROM accounts ORDER BY account_id"),
        ).toEqual({
          columns: ["account_id", "opened"],
          columnDomains: [null, null],
          rows: [
            { account_id: "a", opened: new Date("2025-02-01T00:00:00.000Z") },
            { account_id: "b", opened: new Date("2025-01-02T00:00:00.000Z") },
            { account_id: "c", opened: new Date("2025-02-03T00:00:00.000Z") },
            { account_id: "d", opened: new Date("2025-02-04T00:00:00.000Z") },
          ],
        });
      } finally {
        harness.close();
      }
    });
  }

  it("evaluates OR, NOT, LIKE, and CASE with SQL null semantics in both executors", () => {
    const rows = [
      { region: "west", amount: 10, active: true },
      { region: "west coast", amount: null, active: false },
      { region: null, amount: 5, active: null },
      { region: "east", amount: -2, active: true },
      { region: "least", amount: 7, active: false },
    ];
    const input = new Map([["rows", rows]]);
    for (const sql of [
      "SELECT region FROM rows WHERE amount > 6 OR region = 'east'",
      "SELECT region FROM rows WHERE NOT amount > 6",
      "SELECT region FROM rows WHERE NOT (region = 'west' OR amount < 0)",
      "SELECT region FROM rows WHERE region LIKE 'w%'",
      "SELECT region FROM rows WHERE region LIKE '%east%' OR region NOT LIKE '_est%'",
      "SELECT region FROM rows WHERE region LIKE '%st' AND (active OR amount > 4)",
      "SELECT region FROM rows WHERE amount NOT BETWEEN 0 AND 6",
      "SELECT region, CASE WHEN amount > 6 THEN 'big' WHEN amount > 0 THEN 'small' ELSE 'other' END AS size FROM rows",
      "SELECT region, CASE region WHEN 'west' THEN 1 WHEN 'east' THEN 2 END AS code FROM rows",
      "SELECT region, amount > 5 AS high FROM rows",
      "SELECT region, COUNT(*) AS count FROM rows GROUP BY region HAVING COUNT(*) > 1 OR MAX(amount) >= 7",
    ]) {
      const plan = compileQuery(sql);
      const raw = compileQuery(sql, { optimize: false });
      expect(executeQuery(plan, input), sql).toEqual(executeRowQuery(raw, input));
    }
    // NULL region: LIKE is unknown, so the row filters out; NOT does not resurrect it.
    const notLike = executeQuery(
      compileQuery("SELECT amount FROM rows WHERE region NOT LIKE 'w%'"),
      input,
    );
    expect(notLike.rows).toEqual([{ amount: -2 }, { amount: 7 }]);
    const orNull = executeQuery(
      compileQuery("SELECT region FROM rows WHERE active OR amount > 4"),
      input,
    );
    expect(orNull.rows).toEqual([
      { region: "west" },
      { region: null },
      { region: "east" },
      { region: "least" },
    ]);

    const unicodeLike = compileQuery("SELECT '😀' LIKE '_' AS one, '😀' LIKE '__' AS two");
    const unicodeResult = {
      columns: ["one", "two"],
      columnDomains: [null, null],
      rows: [{ one: true, two: false }],
    };
    expect(executeRowQuery(unicodeLike, new Map())).toEqual(unicodeResult);
    expect(executeQuery(unicodeLike, new Map())).toEqual(unicodeResult);
  });

  it("evaluates EXISTS, set operations, and OFFSET in both executors", () => {
    const rows = [
      { region: "west", amount: 4 },
      { region: "east", amount: 2 },
      { region: "east", amount: 2 },
      { region: "north", amount: 9 },
    ];
    const dims = [{ region: "east" }, { region: "south" }];
    const input = new Map<string, DatabaseRow[]>([
      ["rows", rows],
      ["dims", dims],
    ]);
    for (const sql of [
      "SELECT region FROM rows WHERE EXISTS (SELECT region FROM dims WHERE region = 'east')",
      "SELECT region FROM rows WHERE NOT EXISTS (SELECT region FROM dims WHERE region = 'missing')",
      "SELECT region FROM rows INTERSECT SELECT region FROM dims",
      "SELECT region FROM rows EXCEPT SELECT region FROM dims",
      "SELECT region FROM rows EXCEPT SELECT region FROM dims UNION SELECT region FROM dims INTERSECT SELECT region FROM rows",
      "SELECT region, amount FROM rows ORDER BY amount, region LIMIT 2 OFFSET 1",
    ]) {
      const plan = compileQuery(sql);
      const raw = compileQuery(sql, { optimize: false });
      expect(executeQuery(plan, input), sql).toEqual(executeRowQuery(raw, input));
    }
    const intersect = executeQuery(
      compileQuery("SELECT region FROM rows INTERSECT SELECT region FROM dims"),
      input,
    );
    expect(intersect.rows).toEqual([{ region: "east" }]);
    const except = executeQuery(
      compileQuery("SELECT region FROM rows EXCEPT SELECT region FROM dims"),
      input,
    );
    expect(except.rows).toEqual([{ region: "west" }, { region: "north" }]);
    const offset = executeQuery(
      compileQuery("SELECT amount FROM rows ORDER BY amount DESC LIMIT 2 OFFSET 1"),
      input,
    );
    expect(offset.rows).toEqual([{ amount: 4 }, { amount: 2 }]);
  });

  it("computes aggregate windows, general joins, and recursive CTEs in both executors", () => {
    const rows = [
      { region: "west", amount: 10 },
      { region: "west", amount: 20 },
      { region: "west", amount: 20 },
      { region: "east", amount: 5 },
      { region: "east", amount: null },
    ];
    const dims = [
      { region: "west", weight: 3 },
      { region: "east", weight: 12 },
    ];
    const input = new Map<string, DatabaseRow[]>([
      ["rows", rows],
      ["dims", dims],
    ]);
    for (const sql of [
      "SELECT region, amount, SUM(amount) OVER (PARTITION BY region) AS total FROM rows ORDER BY region, amount",
      "SELECT region, amount, SUM(amount) OVER (PARTITION BY region ORDER BY amount) AS running FROM rows ORDER BY region, amount",
      "SELECT region, COUNT(*) OVER (PARTITION BY region) AS size, MIN(amount) OVER (PARTITION BY region) AS low FROM rows ORDER BY region",
      "SELECT r.region, d.weight FROM rows r JOIN dims d ON d.weight > r.amount",
      "SELECT r.region, r.amount, d.weight FROM rows r LEFT JOIN dims d ON d.region = r.region AND d.weight > r.amount ORDER BY region, amount",
      "SELECT r.region, d.weight FROM rows r RIGHT JOIN dims d ON d.region = r.region ORDER BY weight",
      "WITH RECURSIVE n AS (SELECT MIN(amount) AS v FROM rows UNION ALL SELECT v + 5 FROM n WHERE v < 20) SELECT v FROM n",
      "WITH RECURSIVE n AS (SELECT region FROM dims UNION SELECT region FROM rows WHERE region IN (SELECT region FROM n)) SELECT region FROM n",
    ]) {
      const plan = compileQuery(sql);
      const raw = compileQuery(sql, { optimize: false });
      expect(executeQuery(plan, input), sql).toEqual(executeRowQuery(raw, input));
    }
    const running = executeQuery(
      compileQuery(
        "SELECT region, amount, SUM(amount) OVER (PARTITION BY region ORDER BY amount) AS running FROM rows WHERE region = 'west' ORDER BY amount",
      ),
      input,
    );
    expect(running.rows).toEqual([
      { region: "west", amount: 10, running: 10 },
      { region: "west", amount: 20, running: 50 },
      { region: "west", amount: 20, running: 50 },
    ]);
    const counts = executeQuery(
      compileQuery(
        "WITH RECURSIVE n AS (SELECT MIN(amount) AS v FROM rows UNION ALL SELECT v * 2 FROM n WHERE v < 30) SELECT v FROM n ORDER BY v",
      ),
      input,
    );
    expect(counts.rows).toEqual([{ v: 5 }, { v: 10 }, { v: 20 }, { v: 40 }]);
    expect(() =>
      executeRowQuery(
        compileQuery(
          "WITH RECURSIVE n AS (SELECT MIN(amount) AS v FROM rows UNION ALL SELECT v FROM n) SELECT v FROM n",
        ),
        input,
      ),
    ).toThrow("Recursive CTE exceeded");
  });
});

describe("top-level full-text conjunct extraction", () => {
  // Pins the pairing between splitCondition's predicate shape and the extraction that index
  // pruning relies on: if a parser or optimizer change rewraps a bare MATCH conjunct, this
  // fails loudly instead of pruning silently turning off.
  it("extracts exactly the conjuncts every result row must satisfy", () => {
    const single = compileQuery(
      "SELECT a FROM rows WHERE MATCH(a, b) AGAINST 'quick fox' AND n > 1",
    );
    expect(topLevelFtsMatchConjuncts(single)).toEqual([
      {
        columns: [
          { kind: "column", reference: "a" },
          { kind: "column", reference: "b" },
        ],
        query: "quick fox",
      },
    ]);
    const two = compileQuery(
      "SELECT a FROM rows WHERE MATCH(a) AGAINST 'x' AND MATCH(b) AGAINST 'y'",
    );
    expect(topLevelFtsMatchConjuncts(two)).toHaveLength(2);
    // Negated, OR-wrapped, and unexpanded-star matches are not guaranteed by every row.
    expect(
      topLevelFtsMatchConjuncts(
        compileQuery("SELECT a FROM rows WHERE NOT (MATCH(a) AGAINST 'x')"),
      ),
    ).toEqual([]);
    expect(
      topLevelFtsMatchConjuncts(
        compileQuery("SELECT a FROM rows WHERE MATCH(a) AGAINST 'x' OR n > 1"),
      ),
    ).toEqual([]);
    expect(
      topLevelFtsMatchConjuncts(compileQuery("SELECT a FROM rows WHERE MATCH(*) AGAINST 'x'")),
    ).toEqual([]);
    // The optimizer must preserve the conjunct through its rewrites.
    const optimized = compileQuery(
      "SELECT a FROM rows WHERE MATCH(a) AGAINST 'x' AND 1 + 1 = 2 AND n >= 0",
    );
    expect(topLevelFtsMatchConjuncts(optimized)).toHaveLength(1);
  });
});

describe("scalar functions", () => {
  const rows: DatabaseRow[] = [
    { region: "west", amount: 10, joined: new Date("2026-02-14T13:45:30.500Z") },
    { region: null, amount: 6, joined: new Date("2025-12-30T00:00:00.000Z") },
    { region: "east", amount: 3, joined: null },
  ];
  const tables = new Map([["rows", rows]]);

  function both(sql: string): unknown[] {
    const plan = compileQuery(sql);
    const vectorized = executeQuery(plan, tables);
    expect(vectorized.rows, sql).toEqual(executeRowQuery(compileQuery(sql), tables).rows);
    return vectorized.rows;
  }

  it("CAST to TIMESTAMP reads zoneless text as UTC, like the literal", () => {
    // `new Date("2026-01-02 03:04:05")` reads the host's zone; a CAST that did the same would
    // answer differently on two machines. Both executors share castValue, so one check covers them.
    expect(
      both(
        "SELECT CAST('2026-01-02 03:04:05' AS TIMESTAMP) AS spaced, CAST('2026-01-02' AS TIMESTAMP) AS midnight, CAST('2026-01-02T03:04:05.250Z' AS TIMESTAMP) AS iso, CAST('2026-01-02T03:04:05+02:00' AS TIMESTAMP) AS zoned FROM rows LIMIT 1",
      ),
    ).toEqual([
      {
        spaced: new Date("2026-01-02T03:04:05.000Z"),
        midnight: new Date("2026-01-02T00:00:00.000Z"),
        iso: new Date("2026-01-02T03:04:05.250Z"),
        zoned: new Date("2026-01-02T01:04:05.000Z"),
      },
    ]);
  });

  it("refuses text that does not read as a number beside a number, on both executors", () => {
    // The vectorized path once re-read the same unreadable text forever (a stack overflow);
    // both executors now raise the arithmetic type error PostgreSQL's input error stands for.
    for (const sql of [
      "SELECT 'abc' + 1 AS x FROM rows",
      "SELECT 1 + '' AS x FROM rows",
      "SELECT region + 1 AS x FROM rows",
    ]) {
      expect(() => executeQuery(compileQuery(sql), tables)).toThrow(TypeError);
      expect(() => executeQuery(compileQuery(sql), tables)).not.toThrow(RangeError);
      expect(() => executeRowQuery(compileQuery(sql), tables)).toThrow(TypeError);
    }
    expect(
      both("SELECT '5' + 1 AS x, '7' / 2 AS q, amount / '4' AS h FROM rows WHERE amount = 10"),
    ).toEqual([{ x: 6, q: 3, h: 2.5 }]);
  });

  it("renders TO_HEX at the integer's width and reads substring(text, 'pattern') as a regex", () => {
    expect(
      both(
        "SELECT TO_HEX(-1) AS a, TO_HEX(255) AS b, TO_HEX(-2147483649) AS c, SUBSTRING('foobar', 'o+') AS d, SUBSTRING('foobar', 'f(o+)') AS e, SUBSTRING('foobar', '2') AS f, SUBSTRING('foobar', 2) AS g, ROUND(1250, -2) AS h, ROUND(-1250, -2) AS i, ROUND(12345.678, -2) AS j FROM rows WHERE amount = 10",
      ),
    ).toEqual([
      {
        a: "ffffffff",
        b: "ff",
        c: "ffffffff7fffffff",
        d: "oo",
        e: "oo",
        f: null,
        g: "oobar",
        h: 1300,
        i: -1300,
        j: 12300,
      },
    ]);
  });

  it("formats, hashes, splits, and matches the way PostgreSQL does", () => {
    const one = (sql: string): Record<string, unknown> =>
      both(`${sql} FROM rows WHERE amount = 10`)[0] as Record<string, unknown>;
    expect(
      one(
        "SELECT TO_CHAR(95, '999.99') AS a, TO_CHAR(95, 'FM999.00') AS b, TO_CHAR(-95, '9999.9') AS c, TO_CHAR(95, '00009') AS d, TO_CHAR(1234567.891, '9,999,999.99') AS e, TO_CHAR(0.5, '9.9') AS f, TO_CHAR(95, 'S999.99') AS g, TO_CHAR(-95, '999MI') AS h, TO_CHAR(12345, '999') AS i",
      ),
    ).toEqual({
      a: "  95.00",
      b: "95.00",
      c: "  -95.0",
      d: " 00095",
      e: " 1,234,567.89",
      f: "  .5",
      g: " +95.00",
      h: " 95-",
      i: "####",
    });
    expect(() => both("SELECT TO_CHAR(1, '9RN') AS r FROM rows")).toThrow(
      "numeric template element",
    );
    expect(
      one(
        "SELECT TO_CHAR(joined, 'YYYY-MM-DD HH24:MI:SS.MS') AS a, TO_CHAR(joined, 'Day') AS b, TO_CHAR(joined, 'FMDay, FMMonth FMDD') AS c, TO_CHAR(joined, 'HH12:MI PM') AS d, TO_CHAR(joined, 'YYYY\"Q\"Q') AS e",
      ),
    ).toEqual({
      a: "2026-02-14 13:45:30.500",
      b: "Saturday ",
      c: "Saturday, February 14",
      d: "01:45 PM",
      e: "2026Q1",
    });
    expect(
      one(
        "SELECT TO_DATE('March 5, 2026', 'Month DD, YYYY') AS a, TO_TIMESTAMP('2026-01-02 03:04 PM', 'YYYY-MM-DD HH12:MI AM') AS b, TO_TIMESTAMP(0) AS c",
      ),
    ).toEqual({
      a: "2026-03-05",
      b: new Date("2026-01-02T15:04:00.000Z"),
      c: new Date("1970-01-01T00:00:00.000Z"),
    });
    expect(() => both("SELECT TO_DATE('2026-02-30', 'YYYY-MM-DD') AS d FROM rows")).toThrow(
      "invalid date",
    );
    expect(one("SELECT MD5('') AS a, MD5('abc') AS b, MD5('héllo') AS c")).toEqual({
      a: "d41d8cd98f00b204e9800998ecf8427e",
      b: "900150983cd24fb0d6963f7d28e17f72",
      c: "be50e8478cf24ff3595bc7307fb91b50",
    });
    expect(
      one(
        "SELECT FORMAT('%s-%s', 'a', 1) AS a, FORMAT('%2$s %1$s', 'x', 'y') AS b, FORMAT('%I.%L', 'a b', 'it''s') AS c, FORMAT('100%%') AS d, FORMAT('%s', NULL) AS e",
      ),
    ).toEqual({
      a: "a-1",
      b: "y x",
      c: `"a b".'it''s'`,
      d: "100%",
      e: "",
    });
    expect(
      one(
        "SELECT SPLIT_PART('a-b-c', '-', 2) AS a, SPLIT_PART('a-b-c', '-', 5) AS b, SPLIT_PART('a-b-c', '-', -1) AS c, LEFT('hello', -1) AS d, RIGHT('hello', -1) AS e, CONCAT_WS('-', NULL, 'x', NULL, 'y') AS f, CONCAT(NULL, NULL) AS g, INITCAP('hello wORLD-foo') AS h, BTRIM('xyhixy', 'xy') AS i, TRANSLATE('abcabc', 'ab', 'x') AS j",
      ),
    ).toEqual({
      a: "b",
      b: "",
      c: "c",
      d: "hell",
      e: "ello",
      f: "x-y",
      g: "",
      h: "Hello World-Foo",
      i: "hi",
      j: "xcxc",
    });
    expect(
      one(
        "SELECT 'hello' ~ 'l+' AS a, 'hello' !~ 'z' AS b, 'HELLO' ~* 'hel' AS c, 'HELLO' !~* 'hel' AS d, ('ab' ~ 'a') || 'b' AS e, REGEXP_REPLACE('abc', '(a)(b)', '\\2\\1') AS f, REGEXP_REPLACE('a1b2', '\\d', '#', 'g') AS g",
      ),
    ).toEqual({
      a: true,
      b: true,
      c: true,
      d: false,
      e: "trueb",
      f: "bac",
      g: "a#b#",
    });
    expect(() => both("SELECT 'x' ~ '(' AS bad FROM rows")).toThrow("Invalid regular expression");
    expect(
      one(
        "SELECT 2 ^ 3 ^ 2 AS a, -2 ^ 2 AS b, 2 * 3 ^ 2 AS c, DIV(-7, 2) AS d, WIDTH_BUCKET(10, 0, 10, 5) AS e, TRUNC(-3.14159, 2) AS f, LOG(2, 8) AS g",
      ),
    ).toEqual({
      a: 64,
      b: 4,
      c: 18,
      d: -3,
      e: 6,
      f: -3.14,
      g: 3,
    });
    expect(() => both("SELECT LN(0) AS x FROM rows")).toThrow("positive");
    expect(
      one(
        "SELECT AGE(TIMESTAMP '2026-03-15 12:00:00', TIMESTAMP '2025-01-31 08:30:00') AS a, AGE(DATE '2026-03-01', DATE '2026-01-31') AS b, AGE(TIMESTAMP '2025-01-01', TIMESTAMP '2026-03-15') AS c, EXTRACT(DOY FROM DATE '2026-03-04') AS d, EXTRACT(ISODOW FROM DATE '2026-03-08') AS e, DATE_PART('isoyear', DATE '2027-01-01') AS f",
      ),
    ).toEqual({
      a: "1 year 1 mon 15 days 03:30:00",
      b: "1 mon 1 day",
      c: "-1 years -2 mons -14 days",
      d: 63,
      e: 7,
      f: 2026,
    });
  });

  it("COALESCE returns the first non-null argument and stays lazy over nulls", () => {
    expect(
      both("SELECT COALESCE(region, 'unknown') AS label, amount FROM rows ORDER BY amount"),
    ).toEqual([
      { label: "east", amount: 3 },
      { label: "unknown", amount: 6 },
      { label: "west", amount: 10 },
    ]);
    expect(both("SELECT COALESCE(NULL, NULL) AS value, amount FROM rows ORDER BY amount")).toEqual([
      { value: null, amount: 3 },
      { value: null, amount: 6 },
      { value: null, amount: 10 },
    ]);
    expect(both("SELECT SUM(COALESCE(NULL, amount, 0)) AS total FROM rows")).toEqual([
      { total: 19 },
    ]);
    expect(() => compileQuery("SELECT COALESCE() AS value FROM rows")).toThrow(
      "COALESCE requires at least one argument",
    );
  });

  it("DATE_TRUNC truncates in UTC for every supported unit and propagates NULL", () => {
    const truncated = both(
      "SELECT DATE_TRUNC('month', joined) AS month, DATE_TRUNC('year', joined) AS year, DATE_TRUNC('quarter', joined) AS quarter, DATE_TRUNC('week', joined) AS week, DATE_TRUNC('day', joined) AS day, DATE_TRUNC('hour', joined) AS hour, amount FROM rows ORDER BY amount",
    );
    expect(truncated[2]).toEqual({
      month: new Date("2026-02-01T00:00:00.000Z"),
      year: new Date("2026-01-01T00:00:00.000Z"),
      quarter: new Date("2026-01-01T00:00:00.000Z"),
      // 2026-02-14 is a Saturday; the Monday of that week is 2026-02-09.
      week: new Date("2026-02-09T00:00:00.000Z"),
      day: new Date("2026-02-14T00:00:00.000Z"),
      hour: new Date("2026-02-14T13:00:00.000Z"),
      amount: 10,
    });
    expect(truncated[0]).toEqual({
      month: null,
      year: null,
      quarter: null,
      week: null,
      day: null,
      hour: null,
      amount: 3,
    });
    expect(() => compileQuery("SELECT DATE_TRUNC('fortnight', joined) FROM rows")).toThrow(
      "Unsupported DATE_TRUNC unit: fortnight",
    );
    expect(() => compileQuery("SELECT DATE_TRUNC(joined) FROM rows")).toThrow(
      "DATE_TRUNC requires a unit and a datetime argument",
    );
    expect(() =>
      executeRowQuery(compileQuery("SELECT DATE_TRUNC('day', amount) AS d FROM rows"), tables),
    ).toThrow("DATE_TRUNC requires a date or datetime value");
  });

  it("keeps SQL NULL semantics for literal IN lists on the hashed membership path", () => {
    // Large enough literal lists take the cached-set path in both executors; semantics
    // must not change: a NULL probe never matches, and NOT IN over a list containing
    // NULL matches nothing.
    expect(both("SELECT amount FROM rows WHERE amount IN (3, 10, 99) ORDER BY amount")).toEqual([
      { amount: 3 },
      { amount: 10 },
    ]);
    expect(both("SELECT amount FROM rows WHERE amount NOT IN (3, NULL) ORDER BY amount")).toEqual(
      [],
    );
    expect(
      both("SELECT amount FROM rows WHERE region IN ('west', 'east') ORDER BY amount"),
    ).toEqual([{ amount: 3 }, { amount: 10 }]);
    expect(both("SELECT amount FROM rows WHERE amount NOT IN (10, 99) ORDER BY amount")).toEqual([
      { amount: 3 },
      { amount: 6 },
    ]);
  });
});

describe("compile error positions", () => {
  /** The text a `SqlCompileError` points at, sliced back out of the caller's own SQL. */
  function failurePoint(compile: () => unknown, sql: string): { at: string; message: string } {
    try {
      compile();
    } catch (error) {
      if (!(error instanceof SqlCompileError)) throw error;
      expect(error.offset).toBeGreaterThanOrEqual(0);
      expect(error.offset + error.length).toBeLessThanOrEqual(sql.length);
      return {
        at: sql.slice(error.offset, error.offset + error.length),
        message: error.message,
      };
    }
    throw new Error(`Expected compilation to fail: ${sql}`);
  }

  function queryFailure(sql: string): { at: string; message: string } {
    return failurePoint(() => compileQuery(sql), sql);
  }

  it("points tokenizer failures at the offending characters", () => {
    expect(queryFailure("SELECT * FROM events WHERE x = 'oops")).toEqual({
      at: "'oops",
      message: "Unterminated string literal",
    });
    expect(queryFailure("SELECT * FROM events /* note").at).toBe("/* note");
    expect(queryFailure("SELECT # FROM events").at).toBe("#");
    expect(queryFailure("SELECT * FROM a; SELECT * FROM b").at).toBe(";");
    expect(queryFailure("SELECT 1.2.3 FROM events").at).toBe("1.2.3");
  });

  it("points parser failures at the token that failed", () => {
    expect(queryFailure("DELETE FROM events")).toEqual({
      at: "DELETE",
      message: "Expected SELECT, found DELETE",
    });
    // A query that ends early has nowhere to point but the end, so the span is empty.
    expect(queryFailure("SELECT * FROM")).toEqual({
      at: "",
      message: "Expected identifier, found end of query",
    });
    expect(queryFailure("")).toEqual({ at: "", message: "Enter a SELECT query" });
  });

  it("reports positions in the caller's text, not the trimmed copy", () => {
    // compileQuery trims before parsing; the offset must still index the string it was given.
    expect(queryFailure("\n   DELETE FROM events").at).toBe("DELETE");
    expect(queryFailure("\t\t SELECT # FROM events").at).toBe("#");
  });

  it("maps positions through the TABLE name rewrite back onto the written text", () => {
    // `TABLE events` is read as `SELECT * FROM events`, which is longer than what was typed;
    // an error after the table name must still point into the caller's statement.
    expect(queryFailure("TABLE events LIMIT x")).toEqual({
      at: "x",
      message: "Expected number, found x",
    });
    expect(queryFailure("  table events WHERE 1 +").at).toBe("");
    expect(queryFailure("TABLE events WHERE #").at).toBe("#");
    const statement = "TABLE events LIMIT x";
    expect(failurePoint(() => compileStatement(statement), statement).at).toBe("x");
  });

  it("locates statement failures too", () => {
    // INSERT ... SELECT is a statement now, so the failing keyword is a misspelled one.
    const sql = "  INSERT INTO t (a) SELEC a FROM t";
    expect(failurePoint(() => compileStatement(sql), sql)).toEqual({
      at: "SELEC",
      message: "Expected VALUES, found SELEC",
    });
  });

  it("stays a TypeError so existing handling keeps working", () => {
    const error = (() => {
      try {
        compileQuery("DELETE FROM events");
      } catch (thrown) {
        return thrown;
      }
      throw new Error("Expected compilation to fail");
    })();
    expect(error).toBeInstanceOf(TypeError);
    expect(error).toBeInstanceOf(SqlCompileError);
  });
});

describe("identifier case folding", () => {
  const tables = new Map<string, readonly string[]>([
    ["users", ["id", "name", "Name"]],
    ["Orders", ["id", "total"]],
  ]);

  it("keeps an ORDER BY name that is an output alias, and a written alias's spelling", () => {
    // PostgreSQL reads `ORDER BY NAME` as the output column NAME labels, not the folded
    // table column; a fold that rewrote it lost the alias and refused the query.
    const plan = foldIdentifierCase(
      compileQuery('SELECT LOWER(name) AS NAME, id AS "Id", ID FROM USERS ORDER BY NAME'),
      tables,
    );
    expect(plan.base.table).toBe("users");
    expect(plan.orderBy.map((order) => order.expression)).toEqual([
      { kind: "column", reference: "NAME" },
    ]);
    // A written alias (`AS "Id"`) is the user's spelling; only an implicit one follows the fold.
    expect(plan.select.map((item) => item.alias)).toEqual(["NAME", "Id", "id"]);
    expect(plan.select[2]?.expression).toEqual({ kind: "column", reference: "id" });
    const implicit = foldIdentifierCase(compileQuery("SELECT ID FROM users"), tables);
    expect(implicit.select.map((item) => item.alias)).toEqual(["id"]);
  });

  it("prefers the lower-cased name when the table has several case-insensitive matches", () => {
    // `users` has both `name` and `Name`: PostgreSQL's own reading of NAME is `name`.
    const plan = foldIdentifierCase(compileQuery("SELECT NAME FROM users"), tables);
    expect(plan.select[0]?.expression).toEqual({ kind: "column", reference: "name" });
    const orders = foldIdentifierCase(compileQuery("SELECT total FROM ORDERS"), tables);
    expect(orders.base.table).toBe("Orders");
  });

  it("does not enumerate the catalog when table names match exactly", () => {
    class CatalogMap extends Map<string, readonly string[]> {
      iterations = 0;

      override keys(): MapIterator<string> {
        this.iterations += 1;
        return super.keys();
      }
    }
    const catalog = new CatalogMap([
      ["data", ["id"]],
      ["Orders", ["id"]],
      ...Array.from({ length: 100 }, (_, index) => [`spare_${String(index)}`, ["id"]] as const),
    ]);

    const exact = compileQuery("SELECT COUNT(*) AS n FROM data");
    expect(foldIdentifierCase(exact, catalog)).toBe(exact);
    expect(catalog.iterations).toBe(0);

    const folded = foldIdentifierCase(compileQuery("SELECT COUNT(*) AS n FROM ORDERS"), catalog);
    expect(folded.base.table).toBe("Orders");
    expect(catalog.iterations).toBe(1);
  });
});

describe("row reference expansion", () => {
  const tables = new Map<string, readonly string[]>([["users", ["id", "name", "age"]]]);

  it("leaves a cached plan's expression objects untouched when nothing expands", () => {
    // The probe runs on the shared compiled plan for every query. A probe that wrote back
    // copies of the nodes it visited kept the plan's content but replaced its objects, so
    // caches keyed on node identity (IN-list membership sets) missed on every execution.
    const plan = compileQuery(
      "SELECT age + 1 AS n, COUNT(*) AS c FROM users u WHERE age IN (1, 2, 3) " +
        "GROUP BY age + 1 HAVING COUNT(*) > 1 ORDER BY age + 1",
    );
    const before = {
      select: plan.select.map((item) => item.expression),
      predicates: plan.predicates.map((predicate) => predicate.right),
      groupBy: [...plan.groupBy],
      having: plan.having.map((predicate) => predicate.left),
      orderBy: plan.orderBy.map((order) => order.expression),
    };
    expect(expandRowReferences(plan, (table) => tables.get(table))).toBe(plan);
    expect(plan.select.map((item) => item.expression)).toEqual(before.select);
    plan.select.forEach((item, index) => expect(item.expression).toBe(before.select[index]));
    plan.predicates.forEach((predicate, index) =>
      expect(predicate.right).toBe(before.predicates[index]),
    );
    plan.groupBy.forEach((expression, index) => expect(expression).toBe(before.groupBy[index]));
    plan.having.forEach((predicate, index) => expect(predicate.left).toBe(before.having[index]));
    plan.orderBy.forEach((order, index) => expect(order.expression).toBe(before.orderBy[index]));
  });

  it("expands a row reference on a clone and leaves the original plan alone", () => {
    const plan = compileQuery("SELECT to_json(u) AS j FROM users u");
    const snapshot = JSON.stringify(plan);
    const expanded = expandRowReferences(plan, (table) => tables.get(table));
    expect(expanded).not.toBe(plan);
    expect(JSON.stringify(plan)).toBe(snapshot);
    expect(expanded.select[0]?.expression).toMatchObject({
      kind: "call",
      name: "TO_JSON",
      arguments: [{ kind: "call", name: "JSON_OBJECT" }],
    });
  });
});

describe("plan copies", () => {
  const corpus = [
    "SELECT 1 AS one",
    "SELECT id, amount FROM data WHERE amount > ? AND region = ? ORDER BY id LIMIT ? OFFSET ?",
    "SELECT region, COUNT(*) AS c, SUM(amount) AS s FROM data GROUP BY region HAVING COUNT(*) > ?",
    "SELECT d.id FROM data d JOIN dims m ON m.region = d.region WHERE d.joined > ?",
    "SELECT id FROM data WHERE id IN (SELECT id FROM data WHERE amount < ?) AND label LIKE ?",
    "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < ?) SELECT x FROM n",
    "SELECT id, SUM(amount) OVER (PARTITION BY region ORDER BY id) AS running FROM data WHERE id <= ?",
    "SELECT CASE WHEN amount > ? THEN 'big' ELSE 'small' END AS size, DATE_TRUNC('day', joined) AS day FROM data",
  ];

  it("copies a compiled plan exactly, and shares nothing with the original", () => {
    for (const sql of corpus) {
      const plan = compileQuery(sql);
      const copy = clonePlanTree(plan);
      expect(copy).toEqual(structuredClone(plan));
      expect(copy).not.toBe(plan);
      expect(copy.select).not.toBe(plan.select);
      expect(copy.base).not.toBe(plan.base);
    }
  });

  it("leaves the original plan untouched by binding, and copies Date literals as new instances", () => {
    const plan = compileQuery("SELECT id FROM data WHERE joined > ? AND amount > ?");
    const before = structuredClone(plan);
    const when = new Date("2024-05-06T07:08:09.010Z");
    const bound = bindPlanParameters(plan, [when, 5]);
    expect(plan).toEqual(before);
    expect(bound.predicates[0]?.right).toEqual({ kind: "literal", value: when });
    // Binding again from the same cached plan yields an equal but distinct bound plan, and a
    // copy of a bound plan owns its Date literals.
    const again = bindPlanParameters(plan, [when, 5]);
    expect(again).toEqual(bound);
    expect(again).not.toBe(bound);
    const copy = clonePlanTree(bound);
    const literal = copy.predicates[0]?.right as { value: Date };
    expect(literal.value).toEqual(when);
    expect(literal.value).not.toBe(when);
  });

  it("falls back to structuredClone for values a plan is not expected to hold", () => {
    const odd = {
      items: new Map([["a", 1]]),
      bytes: new Uint8Array([1, 2, 3]),
      nested: [{ d: new Date(0) }],
    };
    const copy = clonePlanTree(odd);
    expect(copy).toEqual(odd);
    expect(copy.items).not.toBe(odd.items);
    expect(copy.bytes).not.toBe(odd.bytes);
    expect(copy.nested[0]?.d).not.toBe(odd.nested[0]?.d);
  });
});

describe("window functions over shared and private rows", () => {
  it("answers a windowed query the same whether its inner rows were cached or not", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore());
    await database.createTable({
      name: "w",
      columns: [
        { name: "id", type: "number" },
        { name: "region", type: "string" },
        { name: "amount", type: "number" },
      ],
    });
    await database.insertBatch("w", [
      { id: 1, region: "west", amount: 5 },
      { id: 2, region: "west", amount: 7 },
      { id: 3, region: "east", amount: 1 },
    ]);
    const sql =
      "SELECT id, SUM(amount) OVER (PARTITION BY region ORDER BY id) AS running FROM w ORDER BY id";
    const expected = [
      { id: 1, running: 5 },
      { id: 2, running: 12 },
      { id: 3, running: 1 },
    ];
    // Twice without the memo: the second run reads the inner block from the block cache, which
    // the window step must not have written its aliases into the first time.
    expect((await database.query(sql, { memoize: false })).rows).toEqual(expected);
    expect((await database.query(sql, { memoize: false })).rows).toEqual(expected);
    expect((await database.query(sql)).rows).toEqual(expected);
    expect((await database.query(sql)).rows).toEqual(expected);
  });

  it("copies rows it may share and writes in place rows it owns", () => {
    const plan = compileQuery(
      "SELECT id, SUM(amount) OVER (PARTITION BY region ORDER BY id) AS running FROM w",
    );
    const windowed = plan.base.windowed;
    if (windowed === undefined) throw new Error("Expected a windowed source");
    // The inner block's rows carry the hidden partition/order aliases the window reads.
    const inner = windowed.block;
    const aliasOf = (index: number): string => inner.select[index]?.alias ?? "";
    const make = () => ({
      columns: inner.select.map((item) => item.alias),
      columnDomains: inner.select.map(() => null),
      rows: [
        { [aliasOf(0)]: 1, [aliasOf(1)]: "west", [aliasOf(2)]: 5 },
        { [aliasOf(0)]: 2, [aliasOf(1)]: "west", [aliasOf(2)]: 7 },
        { [aliasOf(0)]: 3, [aliasOf(1)]: "east", [aliasOf(2)]: 1 },
      ].map((row) => {
        // Every alias the window names, from whichever select item it came from.
        const full: Record<string, unknown> = { ...row };
        for (const item of inner.select) {
          if (!(item.alias in full)) {
            const ref = item.expression;
            const name = ref.kind === "column" ? ref.reference.split(".").pop() : undefined;
            full[item.alias] =
              name === "id"
                ? row[aliasOf(0)]
                : name === "region"
                  ? row[aliasOf(1)]
                  : name === "amount"
                    ? row[aliasOf(2)]
                    : null;
          }
        }
        return full as Record<string, number | string | null>;
      }),
    });
    const shared = make();
    const before = structuredClone(shared.rows[0]);
    const windowedCopy = applyWindowFunctions(shared, windowed.windows);
    expect(windowedCopy.rows.map((row) => row.running)).toEqual([5, 12, 1]);
    expect(shared.rows[0]).toEqual(before);
    const owned = make();
    const windowedInPlace = applyWindowFunctions(owned, windowed.windows, { copyRows: false });
    expect(windowedInPlace.rows.map((row) => row.running)).toEqual([5, 12, 1]);
    expect(owned.rows[0]?.running).toBe(5);
  });
});
