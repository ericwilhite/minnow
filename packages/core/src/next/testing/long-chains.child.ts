/** Runs the statements of long-chains.ts in a process whose parent chose its stack size. */
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { CHAINS } from "./long-chains.js";

const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
await db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, k INT)");
await db.execute(
  "INSERT INTO t VALUES (1, 1, 1), (2, 2, NULL), (3, NULL, 2), (4, 4, 3), (9, 9, 9)",
);
for (const [name, { sql, terms, expected }] of Object.entries(CHAINS)) {
  const result: unknown = await db.query(sql(terms)).then(
    (rows) =>
      rows
        .tuples()
        .map((row) => row.map((value) => (typeof value === "bigint" ? Number(value) : value))),
    (error: unknown) => (error as { sqlState?: unknown }).sqlState ?? String(error),
  );
  const same = JSON.stringify(result) === JSON.stringify(expected(terms));
  console.log(`${name}: ${same ? "as expected" : JSON.stringify(result)}`);
}
await db.close();
