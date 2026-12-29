import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { MinnowDatabase, type Param } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { retailBatches, retailDefinition } from "./retail";

/** The SQL in the public guides, executed exactly as published. */

const guide = fileURLToPath(new URL("../../content/docs/sql/select.mdx", import.meta.url));
const docsRoot = fileURLToPath(new URL("../../content/docs", import.meta.url));

function sqlBlocks(path: string): string[] {
  return [...readFileSync(path, "utf8").matchAll(/```sql\n([\s\S]*?)```/g)]
    .map((match) => (match[1] ?? "").trim())
    .filter((block) => block.length > 0);
}

describe("the SELECT guide's examples", () => {
  it("all run against the playground dataset", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await database.migrate(retailDefinition);
      for (const batch of retailBatches({ scale: 0.05 })) {
        await database.insert(batch.table, batch.rows);
      }

      const blocks = sqlBlocks(guide);
      expect(blocks.length).toBeGreaterThan(5);
      const failures: string[] = [];
      for (const block of blocks) {
        try {
          await database.query(block);
        } catch (error) {
          const first = block.split("\n")[0] ?? "";
          failures.push(`${first} … — ${error instanceof Error ? error.message : String(error)}`);
        }
      }
      expect(failures.map(reason)).toEqual(knownGaps);
    } finally {
      await database.close();
    }
  }, 120_000);
});

/** The message an example failed with, without the example, so the list below stays readable. */
function reason(failure: string): string {
  return failure.slice(failure.indexOf("— ") + 2);
}

/**
 * Empty, and meant to stay that way. An example this page makes that the engine cannot keep is
 * listed here by its exact message rather than removed from the page, because each one is
 * ordinary SQL that belongs in a SELECT guide — the list is what has to shrink, not the
 * documentation. Adding a line is admitting a gap, so say why in a comment beside it.
 */
const knownGaps: string[] = [];

interface DocumentedSqlCase {
  file: string;
  block: number;
  setup?: string[];
  split?: (sql: string) => string[];
  params?: Param[][];
}

function splitBefore(sql: string, keyword: string): string[] {
  const marker = `\n${keyword}`;
  const at = sql.indexOf(marker);
  if (at < 0) throw new Error(`Expected ${keyword} in documented SQL`);
  return [sql.slice(0, at), sql.slice(at + 1)];
}

const CREATE_ORDERS = [
  `CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER, store_id INTEGER,
    channel TEXT, status TEXT, payment_method TEXT, item_count INTEGER, subtotal NUMERIC,
    discount NUMERIC, tax NUMERIC, shipping NUMERIC, total NUMERIC, placed_at TIMESTAMPTZ)`,
  `CREATE TABLE order_items (order_item_id INTEGER PRIMARY KEY,
    order_id INTEGER REFERENCES orders (order_id) NOT ENFORCED, product_id INTEGER, quantity INTEGER,
    unit_price NUMERIC, discount NUMERIC, line_total NUMERIC)`,
];

const CUSTOMERS_AND_ORDERS = [
  "CREATE TABLE customers (customer_id INTEGER PRIMARY KEY)",
  "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers (customer_id), status TEXT)",
];

const documentedSqlCases: DocumentedSqlCase[] = [
  // sql/ddl.mdx (11 blocks)
  { file: "sql/ddl.mdx", block: 1 },
  {
    file: "sql/ddl.mdx",
    block: 2,
    setup: [
      "CREATE TABLE orders (order_id INTEGER PRIMARY KEY)",
      "CREATE TABLE products (product_id INTEGER PRIMARY KEY)",
    ],
  },
  { file: "sql/ddl.mdx", block: 3 },
  { file: "sql/ddl.mdx", block: 4 },
  {
    file: "sql/ddl.mdx",
    block: 5,
    setup: [
      "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER, placed_at TIMESTAMPTZ)",
    ],
  },
  {
    file: "sql/ddl.mdx",
    block: 6,
    setup: ["CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, email TEXT)"],
  },
  {
    file: "sql/ddl.mdx",
    block: 7,
    setup: [
      "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, status TEXT, total NUMERIC(12, 2), placed_at TIMESTAMPTZ)",
    ],
  },
  {
    file: "sql/ddl.mdx",
    block: 8,
    setup: ["CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, tier TEXT)"],
  },
  {
    file: "sql/ddl.mdx",
    block: 9,
    setup: ["CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, phone TEXT)"],
  },
  {
    file: "sql/ddl.mdx",
    block: 10,
    setup: ["CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, mobile_phone TEXT)"],
  },
  {
    file: "sql/ddl.mdx",
    block: 11,
    setup: ["CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, country TEXT)"],
  },
  // sql/dml.mdx (14 blocks)
  {
    file: "sql/dml.mdx",
    block: 1,
    setup: [
      "CREATE TABLE products (product_id INTEGER PRIMARY KEY, sku TEXT, name TEXT, category TEXT, unit_price NUMERIC(12, 2))",
    ],
  },
  {
    file: "sql/dml.mdx",
    block: 2,
    setup: [
      "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, status TEXT, total NUMERIC(12, 2), placed_at TIMESTAMP)",
      "CREATE TABLE archive_orders (order_id INTEGER PRIMARY KEY, total NUMERIC(12, 2), placed_at TIMESTAMP)",
      "INSERT INTO orders VALUES (1, 'completed', 10.00, TIMESTAMP '2024-06-01')",
    ],
  },
  {
    file: "sql/dml.mdx",
    block: 3,
    setup: [
      "CREATE TABLE products (product_id INTEGER PRIMARY KEY, sku TEXT NOT NULL UNIQUE, name TEXT, category TEXT, unit_price NUMERIC(12, 2))",
      "INSERT INTO products VALUES (1001, 'MUG-01', 'Travel Mug', 'Kitchen', 24.00)",
    ],
  },
  {
    file: "sql/dml.mdx",
    block: 4,
    setup: [
      "CREATE TABLE products (product_id INTEGER PRIMARY KEY, category TEXT, unit_price NUMERIC(12, 2))",
      "INSERT INTO products VALUES (1, 'Kitchen', 24.00)",
    ],
  },
  {
    file: "sql/dml.mdx",
    block: 5,
    setup: [
      "CREATE TABLE products (product_id INTEGER PRIMARY KEY, category TEXT, unit_price NUMERIC(12, 2))",
      "INSERT INTO products VALUES (1, 'Kitchen', 24.00), (2, NULL, 1.00)",
    ],
  },
  {
    file: "sql/dml.mdx",
    block: 6,
    setup: [
      "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, status TEXT)",
      "CREATE TABLE returns (return_id INTEGER PRIMARY KEY, order_id INTEGER)",
      "INSERT INTO orders VALUES (1, 'completed')",
      "INSERT INTO returns VALUES (1, 1)",
    ],
  },
  {
    file: "sql/dml.mdx",
    block: 7,
    setup: [
      "CREATE TABLE order_items (order_item_id INTEGER PRIMARY KEY, order_id INTEGER)",
      "INSERT INTO order_items VALUES (1, 42)",
    ],
  },
  {
    file: "sql/dml.mdx",
    block: 8,
    setup: [
      "CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, active BOOLEAN)",
      "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER)",
      "INSERT INTO customers VALUES (1, FALSE)",
      "INSERT INTO orders VALUES (10, 1)",
    ],
  },
  {
    file: "sql/dml.mdx",
    block: 9,
    setup: [
      "CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, name TEXT)",
      "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER, status TEXT)",
      "INSERT INTO customers VALUES (1, 'Ada')",
      "INSERT INTO orders VALUES (10, 1, 'cancelled')",
    ],
  },
  {
    file: "sql/dml.mdx",
    block: 10,
    setup: [
      "CREATE TABLE products (product_id INTEGER PRIMARY KEY, sku TEXT NOT NULL UNIQUE, name TEXT, category TEXT, unit_price NUMERIC(12, 2))",
      "CREATE TABLE staged_products (product_id INTEGER PRIMARY KEY, sku TEXT NOT NULL, name TEXT, category TEXT, unit_price NUMERIC(12, 2), discontinued BOOLEAN NOT NULL)",
      "INSERT INTO products VALUES (1001, 'MUG-01', 'Travel Mug', 'Kitchen', 24.00)",
      "INSERT INTO staged_products VALUES (1001, 'MUG-01', 'Travel Mug', 'Kitchen', 26.00, FALSE), (1002, 'CUP-02', 'Ceramic Cup', 'Kitchen', 18.00, FALSE)",
    ],
  },
  {
    file: "sql/dml.mdx",
    block: 11,
    setup: [
      "CREATE TABLE staged_products (product_id INTEGER PRIMARY KEY)",
      "INSERT INTO staged_products VALUES (1)",
    ],
  },
  {
    file: "sql/dml.mdx",
    block: 12,
    setup: [
      "CREATE TABLE orders (order_id TEXT PRIMARY KEY)",
      "INSERT INTO orders VALUES ('tmp:42')",
    ],
  },
  { file: "sql/dml.mdx", block: 13, split: (sql) => sql.split(/;\n/) },
  {
    file: "sql/dml.mdx",
    block: 14,
    setup: ["CREATE TABLE tenants (id INT PRIMARY KEY)", "INSERT INTO tenants VALUES (1), (2)"],
    split: (sql) => sql.split(/;\n/),
  },
  // sql/changing-keys.mdx (3 blocks)
  ...[1, 2, 3].map<DocumentedSqlCase>((block) => ({
    file: "sql/changing-keys.mdx",
    block,
    setup: [
      ...CREATE_ORDERS,
      ...(block === 1 ? [] : ["INSERT INTO orders (order_id, total) VALUES (-1, 21.6)"]),
    ],
    ...(block === 1 ? { split: (sql: string) => sql.split("\n\n") } : {}),
  })),
  // sql/full-text-search.mdx (4 blocks)
  ...[1, 2, 3, 4].map<DocumentedSqlCase>((block) => ({
    file: "sql/full-text-search.mdx",
    block,
    setup: [
      "CREATE TABLE products (product_id INTEGER PRIMARY KEY, name TEXT, brand TEXT)",
      "INSERT INTO products VALUES (1, 'espresso grinder', 'Acme'), (2, 'copper kettle', 'Yirgacheffe')",
    ],
    ...(block === 2 ? { split: (sql: string) => splitBefore(sql, "SELECT") } : {}),
  })),
  // sql/triggers.mdx (5 blocks)
  {
    file: "sql/triggers.mdx",
    block: 1,
    setup: [
      "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, status TEXT)",
      "CREATE TABLE order_audit (order_id INTEGER, old_status TEXT, new_status TEXT, changed_at TIMESTAMPTZ)",
    ],
  },
  {
    file: "sql/triggers.mdx",
    block: 2,
    setup: [
      "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER, total NUMERIC(12, 2))",
      "CREATE TABLE customer_stats (customer_id INTEGER PRIMARY KEY, order_count INTEGER, total_spent NUMERIC(12, 2))",
    ],
  },
  {
    file: "sql/triggers.mdx",
    block: 3,
    // One statement a paragraph, except the two tables; the trigger's body has its own semicolon.
    split: (sql) => sql.split(/\n\n|\n(?=CREATE TABLE note_audit)/),
  },
  {
    file: "sql/triggers.mdx",
    block: 4,
    setup: CUSTOMERS_AND_ORDERS,
  },
  {
    file: "sql/triggers.mdx",
    block: 5,
    setup: [
      "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, status TEXT)",
      "CREATE TABLE order_audit (order_id INTEGER, old_status TEXT, new_status TEXT, changed_at TIMESTAMPTZ)",
      "CREATE TRIGGER audit_order_status AFTER UPDATE ON orders FOR EACH ROW BEGIN INSERT INTO order_audit (order_id, old_status, new_status, changed_at) VALUES (NEW.order_id, OLD.status, NEW.status, CURRENT_TIMESTAMP); END",
    ],
  },
];

it("the guide to changing keys tells what the engine does", async () => {
  const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    await database.migrate(retailDefinition);
    const [create, change, read] = sqlBlocks(`${docsRoot}/sql/changing-keys.mdx`);
    for (const statement of [...(create ?? "").split("\n\n"), change ?? ""])
      await database.execute(statement);
    expect((await database.query(read ?? "")).tuples()).toEqual([[900001, 21.6]]);
    expect((await database.query("SELECT order_id FROM order_items")).tuples()).toEqual([[900001]]);
    expect(await database.resolveKeys("orders", [-1, 7])).toEqual([900001, 7]);
    await expect(database.execute((create ?? "").split("\n\n")[0] ?? "")).rejects.toMatchObject({
      sqlState: "23505",
    });
  } finally {
    await database.close();
  }
});

it("the guide to triggers tells whose children a trigger finds by a key", async () => {
  const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    for (const statement of [
      ...CUSTOMERS_AND_ORDERS,
      "INSERT INTO customers VALUES (1), (2), (3)",
      "INSERT INTO orders VALUES (10, 1, 'new'), (20, 2, 'new'), (30, 3, 'new')",
      sqlBlocks(`${docsRoot}/sql/triggers.mdx`)[3] ?? "",
      "UPDATE customers SET customer_id = customer_id - 1 WHERE customer_id < 3",
    ])
      await database.execute(statement);
    const orders = async () => (await database.query("SELECT * FROM orders ORDER BY 1")).tuples();
    const changed = [
      [10, 0, "review"],
      [20, 1, "review"],
      [30, 3, "new"],
    ];
    expect(await orders()).toEqual(changed);
    await expect(
      database.execute("UPDATE customers SET customer_id = 1 - customer_id WHERE customer_id < 2"),
    ).rejects.toMatchObject({ sqlState: "0A000" });
    expect(await orders()).toEqual(changed);
  } finally {
    await database.close();
  }
});

describe("the other SQL guides' examples", () => {
  it("execute every published SQL fence against its required schema", async () => {
    const files = [...new Set(documentedSqlCases.map(({ file }) => file))];
    const blocksByFile = new Map(
      files.map((file) => [file, sqlBlocks(`${docsRoot}/${file}`)] as const),
    );
    expect([...blocksByFile.values()].reduce((count, blocks) => count + blocks.length, 0)).toBe(37);
    expect(
      new Set(documentedSqlCases.map(({ file, block }) => `${file}#${String(block)}`)).size,
    ).toBe(37);

    const failures: string[] = [];
    for (const testCase of documentedSqlCases) {
      const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
      const label = `${testCase.file} SQL block ${String(testCase.block)}`;
      try {
        for (const statement of testCase.setup ?? []) await database.execute(statement);
        const block = blocksByFile.get(testCase.file)?.[testCase.block - 1];
        if (block === undefined) throw new Error("documented SQL block is missing");
        const statements = testCase.split?.(block) ?? [block];
        if (testCase.params !== undefined && testCase.params.length !== statements.length) {
          throw new Error("documented parameter sets do not match statement count");
        }
        for (const [index, statement] of statements.entries()) {
          await database.execute(statement, testCase.params?.[index]);
        }
      } catch (error) {
        failures.push(`${label}: ${error instanceof Error ? error.message : String(error)}`);
      } finally {
        await database.close();
      }
    }
    expect(failures).toEqual([]);
  }, 120_000);
});
