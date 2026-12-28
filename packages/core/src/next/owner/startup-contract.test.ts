/**
 * What opening a database may and may not do, whatever work the engine moves to start-up:
 * the first queries answer exactly as later ones do, opening writes nothing and is not visible in
 * the catalog, a client can close at any moment, and the shipped engine runs under a content
 * security policy without `unsafe-eval` (it never compiles source text at run time).
 */
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import ts from "typescript";
import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "./entries/index.js";
import { MemoryBackend } from "./entries/storage/memory.js";

const SEED = [
  "CREATE TABLE customers (id INTEGER PRIMARY KEY, segment TEXT, active BOOLEAN)",
  "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, total DOUBLE PRECISION, amount NUMERIC(12,2), placed_at TIMESTAMP, note TEXT)",
  "CREATE INDEX orders_customer ON orders (customer_id)",
  "INSERT INTO customers SELECT i, CASE i % 3 WHEN 0 THEN 'starter' WHEN 1 THEN 'growth' END, i % 4 = 0 FROM generate_series(1, 50) AS g(i)",
];
/** One statement per operator family a first screen commonly reaches. */
const FIRST_QUERIES = [
  "SELECT * FROM orders WHERE id = 42",
  "SELECT id, total FROM orders WHERE customer_id = 7 ORDER BY id LIMIT 5",
  "SELECT customer_id % 5 AS bucket, COUNT(*) AS n, COUNT(note) AS notes, SUM(amount) AS amount, AVG(total) AS total FROM orders GROUP BY customer_id % 5 ORDER BY bucket",
  "SELECT c.segment, COUNT(*) AS n, MIN(o.placed_at) AS first, MAX(o.note) AS last FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.segment ORDER BY c.segment NULLS FIRST",
  "SELECT c.id, o.id AS oid FROM customers c LEFT JOIN orders o ON o.customer_id = c.id AND o.total > 4490 ORDER BY c.id, oid LIMIT 12",
  "SELECT id, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY total DESC) AS r, SUM(total) OVER (PARTITION BY customer_id ORDER BY id) AS running FROM orders WHERE customer_id < 4 ORDER BY id LIMIT 20",
  "SELECT DISTINCT segment FROM customers WHERE segment LIKE '%row%' OR segment IS NULL ORDER BY segment",
  "SELECT DATE_TRUNC('month', placed_at) AS m, COUNT(*) AS n FROM orders GROUP BY 1 HAVING COUNT(*) > 10 ORDER BY 1",
];

async function seeded(): Promise<MemoryBackend> {
  const backend = new MemoryBackend();
  const database = await MinnowDatabase.open({ backend });
  for (const sql of SEED) await database.execute(sql);
  const ids = Array.from({ length: 3000 }, (_, index) => index + 1);
  await database.insert("orders", {
    columns: {
      id: ids,
      customer_id: ids.map((id) => (id % 50) + 1),
      total: ids.map((id) => id * 1.5),
      amount: ids.map((id) => (id * 0.25).toFixed(2)),
      placed_at: ids.map((id) => new Date(Date.UTC(2025, 0, 1, id))),
      note: ids.map((id) => (id % 7 === 0 ? null : `order ${String(id)}`)),
    },
  });
  await database.close();
  return backend;
}

describe("database start-up", () => {
  it("answers queries sent at once on a fresh open exactly as it answers them warm", async () => {
    const backend = await seeded();
    const database = await MinnowDatabase.open({ backend });
    const first = await Promise.all(
      FIRST_QUERIES.map(async (sql) => (await database.query(sql)).rows()),
    );
    for (let round = 0; round < 5; round += 1)
      for (const [index, sql] of FIRST_QUERIES.entries())
        expect((await database.query(sql)).rows(), sql).toEqual(first[index]);
    expect(first.map((rows) => rows.length)).toEqual([1, 5, 5, 3, 12, 20, 2, 5]);
    await database.close();
  });

  it("commits nothing and shows nothing in the catalog on open", async () => {
    const backend = await seeded();
    const before = await MinnowDatabase.open({ backend });
    const catalog = JSON.stringify(await before.catalog());
    const { logBytes } = await before.storageStats();
    await before.close();
    for (let turn = 0; turn < 3; turn += 1) {
      const database = await MinnowDatabase.open({ backend });
      await new Promise((resolve) => setTimeout(resolve, 60));
      expect(JSON.stringify(await database.catalog())).toBe(catalog);
      expect((await database.storageStats()).logBytes).toBe(logBytes);
      await database.close();
    }
  });

  it("closes cleanly right after open, with and without queries in flight", async () => {
    const backend = await seeded();
    for (const delay of [0, 0, 1, 5, 20]) {
      const database = await MinnowDatabase.open({ backend });
      if (delay > 0) await new Promise((resolve) => setTimeout(resolve, delay));
      await database.close();
    }
    const database = await MinnowDatabase.open({ backend });
    const flying = Promise.allSettled(FIRST_QUERIES.map((sql) => database.query(sql)));
    await database.close();
    await flying;
    const again = await MinnowDatabase.open({ backend });
    expect((await again.query("SELECT COUNT(*) AS n FROM orders")).rows()).toEqual([{ n: 3000 }]);
    await again.close();
  });

  it("reports the same error for a bad first query as for a later one, and stays usable", async () => {
    const database = await MinnowDatabase.open({ backend: await seeded() });
    const failure = async (sql: string) =>
      database.query(sql).then(
        () => "answered",
        (error: unknown) => (error instanceof Error ? `${error.name}: ${error.message}` : "?"),
      );
    const bad = "SELECT missing FROM orders";
    const first = await failure(bad);
    expect(first).toContain("missing");
    expect(await failure(bad)).toBe(first);
    expect((await database.query("SELECT COUNT(*) AS n FROM customers")).rows()).toEqual([
      { n: 50 },
    ]);
    await database.close();
  });

  it("re-plans one SQL text after its table changes shape", async () => {
    const database = await MinnowDatabase.open({ backend: await seeded() });
    const text = "SELECT * FROM customers WHERE id = 3";
    expect((await database.query(text)).rows()).toEqual([
      { id: 3, segment: "starter", active: false },
    ]);
    await database.execute("ALTER TABLE customers ADD COLUMN tier TEXT DEFAULT 'basic'");
    expect((await database.query(text)).rows()).toEqual([
      { id: 3, segment: "starter", active: false, tier: "basic" },
    ]);
    await database.execute("DROP TABLE customers");
    await expect(database.query(text)).rejects.toThrow(/customers/u);
    await database.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT)");
    await database.execute("INSERT INTO customers VALUES (3, 'Ada')");
    expect((await database.query(text)).rows()).toEqual([{ id: 3, name: "Ada" }]);
    await database.close();
  });
});

describe("shipped engine source", () => {
  it.each(["worker/auto", "index", "client", "broker"])(
    "never compiles source text at run time (%s)",
    async (entry) => {
      const bundled = await build({
        entryPoints: [fileURLToPath(new URL(`./entries/${entry}.ts`, import.meta.url))],
        bundle: true,
        platform: "browser",
        format: "esm",
        write: false,
        metafile: true,
        absWorkingDir: fileURLToPath(new URL("../../../../..", import.meta.url)),
      });
      const found: string[] = [];
      for (const input of Object.keys(bundled.metafile.inputs)) {
        const file = fileURLToPath(new URL(`../../../../../${input}`, import.meta.url));
        const source = ts.createSourceFile(
          file,
          readFileSync(file, "utf8"),
          ts.ScriptTarget.Latest,
        );
        const visit = (node: ts.Node): void => {
          if (
            (ts.isCallExpression(node) || ts.isNewExpression(node)) &&
            ts.isIdentifier(node.expression) &&
            ["eval", "Function"].includes(node.expression.text)
          )
            found.push(`${input}: ${node.expression.text}`);
          ts.forEachChild(node, visit);
        };
        visit(source);
      }
      expect(found).toEqual([]);
    },
  );
});

describe("shipped worker entries", () => {
  // Vite 5, 6 and 7 bundle workers as one IIFE by default and refuse a build that needs a second
  // chunk, and an inlined worker has no base URL to load one from. A split engine needs its own entry.
  it.each(["auto", "opfs", "indexeddb", "memory"])("keep %s in one script", async (store) => {
    const { metafile } = await build({
      entryPoints: [fileURLToPath(new URL(`./entries/worker/${store}.ts`, import.meta.url))],
      bundle: true,
      splitting: true,
      outdir: "out",
      platform: "browser",
      format: "esm",
      write: false,
      metafile: true,
    });
    expect(Object.keys(metafile.outputs)).toHaveLength(1);
  });
});
