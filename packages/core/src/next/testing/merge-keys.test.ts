/** `mergeKey` where a row references the source more than once, or by another key than the primary. */
import { beforeEach, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

let db: MinnowDatabase;
beforeEach(async () => {
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  return async () => {
    expect((await db.checkIntegrity()).ok).toBe(true);
    await db.close();
  };
});
const run = async (...statements: readonly string[]): Promise<void> => {
  for (const sql of statements) await db.execute(sql);
};
const rows = async (sql: string): Promise<unknown[][]> => (await db.query(sql)).tuples();

it("updates a row with several references to the source once", async () => {
  await run(
    "CREATE TABLE p (id INT PRIMARY KEY)",
    "CREATE TABLE c (n INT PRIMARY KEY, a INT REFERENCES p (id), b INT REFERENCES p (id) NOT ENFORCED, d INT REFERENCES p (id) ON UPDATE SET NULL)",
    "CREATE TABLE seen (n INT, a INT, b INT, d INT)",
    "INSERT INTO p VALUES (-1), (5), (9)",
    "INSERT INTO c VALUES (1, -1, -1, -1), (2, 5, -1, NULL), (3, -1, 5, -1), (4, 5, 5, -1), (5, 5, 5, 5)",
    `CREATE TRIGGER t AFTER UPDATE ON c FOR EACH ROW BEGIN
       INSERT INTO seen VALUES (NEW.n, NEW.a, NEW.b, NEW.d); END`,
  );
  await db.mergeKey("p", -1, 9);
  const moved = [
    [1, 9, 9, 9],
    [2, 5, 9, null],
    [3, 9, 5, 9],
    [4, 5, 5, 9],
  ];
  expect(await rows("SELECT * FROM c ORDER BY n")).toEqual([...moved, [5, 5, 5, 5]]);
  expect(await rows("SELECT * FROM seen ORDER BY n")).toEqual(moved);
});

it("moves references to another unique key, and to a key of several columns", async () => {
  await run(
    'CREATE TABLE "P q" (a INT, "b ""x" TEXT, code NUMERIC(6, 2) UNIQUE, PRIMARY KEY (a, "b ""x"))',
    'CREATE TABLE c (n INT PRIMARY KEY, a INT, b TEXT, code NUMERIC(6, 2) REFERENCES "P q" (code), FOREIGN KEY (a, b) REFERENCES "P q" (a, "b ""x"))',
    `INSERT INTO "P q" VALUES (1, 'it''s', 1.50), (2, 'é', 2.25), (3, 'none', NULL)`,
    `INSERT INTO c VALUES (1, 1, 'it''s', 1.50), (2, 2, 'é', 1.50), (3, 1, 'it''s', NULL)`,
  );
  await db.mergeKey("P q", [1, "it's"], [2, "é"]);
  expect(await rows("SELECT * FROM c ORDER BY n")).toEqual([
    [1, 2, "é", "2.25"],
    [2, 2, "é", "2.25"],
    [3, 2, "é", null],
  ]);
  await db.mergeKey("P q", [2, "é"], [3, "none"]);
  expect(await rows("SELECT * FROM c ORDER BY n")).toEqual([
    [1, 3, "none", null],
    [2, 3, "none", null],
    [3, 3, "none", null],
  ]);
  expect(await db.resolveKey("P q", [1, "it's"])).toEqual([3, "none"]);
});

it("in a table that references itself, only the rows beside the two fire triggers", async () => {
  await run(
    "CREATE TABLE s (id INT PRIMARY KEY, up INT REFERENCES s (id), other INT REFERENCES s (id))",
    "CREATE TABLE seen (id INT, up INT)",
    "INSERT INTO s VALUES (-1, -1, 9), (9, -1, -1), (7, 9, -1), (8, -1, 7)",
    `CREATE TRIGGER t AFTER UPDATE ON s FOR EACH ROW BEGIN
       INSERT INTO seen VALUES (NEW.id, NEW.up); END`,
  );
  await db.mergeKey("s", -1, 9);
  expect(await rows("SELECT * FROM s ORDER BY id")).toEqual([
    [7, 9, 9],
    [8, 9, 7],
    [9, 9, 9],
  ]);
  expect(await rows("SELECT * FROM seen ORDER BY id")).toEqual([
    [7, 9],
    [8, 9],
  ]);
});

it("what a trigger writes with the old key goes to the target", async () => {
  await run(
    "CREATE TABLE p (id INT PRIMARY KEY)",
    "CREATE TABLE c (n INT PRIMARY KEY, id INT REFERENCES p (id))",
    "CREATE TABLE was (id INT REFERENCES p (id) ON DELETE CASCADE)",
    "INSERT INTO p VALUES (-1), (9)",
    "INSERT INTO c VALUES (1, -1)",
    "CREATE TRIGGER t AFTER UPDATE ON c FOR EACH ROW BEGIN INSERT INTO was VALUES (OLD.id); END",
  );
  await db.mergeKey("p", -1, 9);
  expect(await rows("SELECT id FROM was")).toEqual([[9]]);
});

it("refuses a merge whose own cascades take the target away", async () => {
  await run(
    "CREATE TABLE s (id INT, up INT, PRIMARY KEY (id, up), FOREIGN KEY (up, id) REFERENCES s (id, up) NOT ENFORCED)",
    "INSERT INTO s VALUES (1, 2), (2, 1)",
  );
  await expect(db.mergeKey("s", [1, 2], [2, 1])).rejects.toThrow(TypeError);
  expect(await rows("SELECT * FROM s ORDER BY id")).toEqual([
    [1, 2],
    [2, 1],
  ]);
  for (const key of [1, [1], [1, 2, 3]])
    await expect(db.mergeKey("s", key, key), "a key of another width").rejects.toThrow(TypeError);
});

it("fires the triggers of many referencing rows, and keeps no memory", async () => {
  await run(
    "CREATE TABLE p (id INT PRIMARY KEY)",
    "CREATE TABLE c (n INT PRIMARY KEY, id INT REFERENCES p (id) NOT ENFORCED)",
    "CREATE TABLE d (id INT REFERENCES p (id), line INT, PRIMARY KEY (id, line))",
    "INSERT INTO p VALUES (-1), (9)",
    "INSERT INTO c SELECT i, -1 FROM generate_series(1, 5000) s(i)",
    "INSERT INTO d SELECT -1, i FROM generate_series(1, 5000) s(i)",
  );
  await db.mergeKey("p", -1, 9);
  expect(await rows("SELECT id, count(*)::int FROM c GROUP BY id")).toEqual([[9, 5000]]);
  expect(await rows("SELECT id, count(*)::int FROM d GROUP BY id")).toEqual([[9, 5000]]);
  expect(
    await db.resolveKeys("d", [
      [-1, 1],
      [-1, 5000],
    ]),
  ).toEqual([
    [9, 1],
    [9, 5000],
  ]);
});
