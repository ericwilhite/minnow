/** Old keys in trigger bodies and beside undeclared references, and where forwards do not show. */
import { afterEach, beforeEach, expect, it } from "vitest";
import { KEY_FORWARDS_TABLE } from "../access/key-forwards.js";
import { MinnowDatabase } from "../owner/database.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import { triggerBatchTuning } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";

let db: MinnowDatabase;
beforeEach(async () => {
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
});
afterEach(() => db.close());

const run = async (...statements: readonly string[]): Promise<void> => {
  for (const statement of statements) await db.execute(statement);
};
const rows = async (sql: string) => (await db.query(sql)).tuples();

/** Row 1 of `p` moved to 9. */
const moved = [
  "CREATE TABLE p (id INT PRIMARY KEY, n INT)",
  "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id))",
  "CREATE TABLE loose (id INT PRIMARY KEY, pid INT)",
  "INSERT INTO p VALUES (1, 0)",
  "UPDATE p SET id = 9 WHERE id = 1",
];

/** Statements that fire the triggers below, each on another path of the engine. */
const fire: Readonly<Record<string, () => Promise<unknown>>> = {
  INSERT: () => db.execute("INSERT INTO log VALUES (2, 1)"),
  "many rows": () => db.insert("log", [{ id: 2, pid: 1 }]),
  "a transaction": () =>
    db.transaction(async (tx) => {
      await tx.execute("INSERT INTO log VALUES (2, 1)");
    }),
  "a nested trigger": () => db.execute("INSERT INTO outside VALUES (2)"),
  MERGE: () =>
    db.execute(
      `MERGE INTO log AS t USING (SELECT 2 AS id) AS s ON t.id = s.id
       WHEN NOT MATCHED THEN INSERT (id, pid) VALUES (s.id, 1)`,
    ),
};

/** The ways to run the triggers of a statement: `false` leaves the next one. */
const RUNNERS = [
  { batches: true, hooks: true },
  { batches: false, hooks: true },
  { batches: false, hooks: false },
];
afterEach(() => {
  triggerBatchTuning.enabled = true;
  rowHooksTuning.enabled = true;
});

for (const [name, write] of Object.entries(fire))
  it.each(RUNNERS)(`${name} fires a body that names old keys (%o)`, async ({ batches, hooks }) => {
    triggerBatchTuning.enabled = batches;
    rowHooksTuning.enabled = hooks;
    await run(
      ...moved,
      "CREATE TABLE lines (pid INT, line INT, n INT, PRIMARY KEY (pid, line))",
      "CREATE TABLE log (id INT PRIMARY KEY, pid INT)",
      "CREATE TABLE outside (id INT PRIMARY KEY)",
      "INSERT INTO lines VALUES (1, 1, 0), (1, 2, 0)",
      "UPDATE lines SET pid = 9",
      "INSERT INTO c VALUES (5, 1), (6, 1)",
      `CREATE TRIGGER t AFTER INSERT ON log FOR EACH ROW BEGIN
         UPDATE p SET n = n + 1 WHERE id = 1 AND NEW.id = 2;
         UPDATE lines SET n = n + 1 WHERE pid = 1 AND line = 2;
         DELETE FROM c WHERE pid IN (1, 7) AND id = 5;
       END`,
      `CREATE TRIGGER o AFTER INSERT ON outside FOR EACH ROW BEGIN
         INSERT INTO log VALUES (NEW.id, 1);
       END`,
    );
    await write();
    expect(await rows("SELECT id, n FROM p")).toEqual([[9, 1]]);
    expect(await rows("SELECT line, n FROM lines ORDER BY line")).toEqual([[1, 0], [2, 1]]); // prettier-ignore
    expect(await rows("SELECT id FROM c")).toEqual([[6]]);
  });

it("a trigger body with an old key goes by the forwards of the statement that fires it", async () => {
  await run(
    ...moved,
    `CREATE TRIGGER t AFTER INSERT ON loose FOR EACH ROW BEGIN
       UPDATE p SET n = n + 1 WHERE id = 1;
     END`,
    "INSERT INTO loose VALUES (1, 0)",
    "UPDATE p SET id = 10 WHERE id = 9",
    "INSERT INTO loose VALUES (2, 0)",
  );
  expect(await rows("SELECT id, n FROM p")).toEqual([[10, 2]]);
  // Not by those it makes: 10 is no old key yet.
  await run(
    "INSERT INTO c VALUES (1, 10)",
    `CREATE TRIGGER u AFTER UPDATE ON c FOR EACH ROW BEGIN
       UPDATE p SET n = 0 WHERE id = 10;
     END`,
    "UPDATE p SET id = 11 WHERE id = 10",
  );
  expect(await rows("SELECT id, n FROM p")).toEqual([[11, 2]]);
});

it("NEW holds the current key of a declared reference, and what was written to any other column", async () => {
  await run(
    ...moved,
    ...["c", "loose"].map(
      (table) => `CREATE TRIGGER ${table}_t AFTER INSERT ON ${table} FOR EACH ROW BEGIN
         UPDATE p SET n = n + 1 WHERE id = NEW.pid;
       END`,
    ),
    "INSERT INTO loose VALUES (1, 1)",
  );
  expect(await rows("SELECT id, n FROM p")).toEqual([[9, 0]]);
  await run("INSERT INTO c VALUES (1, 1)");
  expect(await rows("SELECT id, n FROM p")).toEqual([[9, 1]]);
});

it("an undeclared reference is a plain column", async () => {
  await run(...moved, "INSERT INTO loose VALUES (1, 1), (2, 9)");
  expect(await rows("SELECT id FROM loose WHERE pid = 1")).toEqual([[1]]);
  expect(await rows("SELECT id FROM loose WHERE pid = 9")).toEqual([[2]]);
});

it("a statement that changes a key twice retires the key before it only", async () => {
  await run(
    "CREATE TABLE p (id INT PRIMARY KEY)",
    "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id))",
    "INSERT INTO p VALUES (1)",
    "INSERT INTO c VALUES (1, 1)",
    `CREATE TRIGGER onward AFTER UPDATE ON c FOR EACH ROW BEGIN
       UPDATE p SET id = 3 WHERE id = 2 AND NEW.pid = 2;
     END`,
    "UPDATE p SET id = 2 WHERE id = 1",
  );
  expect(await rows("SELECT p.id, c.pid FROM p, c")).toEqual([[3, 3]]);
  expect(await db.resolveKeys("p", [1, 2, 3])).toEqual([3, 2, 3]);
  await run("INSERT INTO p VALUES (2)");
});

it("SQL reaches the table of forwards by no name", async () => {
  await run(...moved);
  await expect(db.query(`SELECT * FROM "${KEY_FORWARDS_TABLE.name}"`)).rejects.toMatchObject({
    sqlState: "0A000",
  });
});

it("a reference to a row that is not here is brought up to date when it is written again", async () => {
  await run(
    "CREATE TABLE orders (id INT PRIMARY KEY)",
    `CREATE TABLE lines (order_id INT REFERENCES orders (id) NOT ENFORCED, line INT,
       PRIMARY KEY (order_id, line))`,
    `CREATE TABLE notes (id INT PRIMARY KEY, order_id INT, line INT,
       FOREIGN KEY (order_id, line) REFERENCES lines (order_id, line) NOT ENFORCED)`,
    "INSERT INTO orders VALUES (-1)",
    "INSERT INTO notes VALUES (1, -1, 5)",
    "UPDATE orders SET id = 9",
  );
  const notes = "SELECT id, order_id, line FROM notes";
  expect(await rows(`${notes} WHERE order_id = -1`)).toEqual([[1, -1, 5]]);
  await run("INSERT INTO lines VALUES (9, 5)", "UPDATE notes SET order_id = order_id, line = line");
  for (const order of [-1, 9])
    expect(await rows(`${notes} WHERE order_id = ${String(order)} AND line = 5`)).toEqual([
      [1, 9, 5],
    ]);
});

it("says that a refused key is an old one, and not that a row has it", async () => {
  await run(...moved);
  const old =
    'Duplicate key in unique index "p_pkey" on table "p": a row had this key until its key changed, and it still stands for that row (keyForwardRetentionMs)';
  for (const write of [
    () => db.execute("INSERT INTO p VALUES (1, 5)"),
    () => db.insert("p", [{ id: 1, n: 5 }]),
    () => db.execute("UPDATE p SET id = 1 WHERE id = 9"),
    () => db.update("p", { keys: [9], changes: { id: [1] } }),
  ])
    await expect(write()).rejects.toMatchObject({
      name: "UniqueViolationError",
      sqlState: "23505",
      constraintName: "p_pkey",
      message: old,
    });
  await expect(db.execute("INSERT INTO p VALUES (9, 5)")).rejects.toMatchObject({
    message: 'Duplicate key in unique index "p_pkey" on table "p"',
  });
});

it.each(["(1, 1, NULL)", "(1, 1, 7)"])(
  "a child %s whose parent's key contains a reference",
  async (row) => {
    await run(
      "CREATE TABLE r (t INT PRIMARY KEY)",
      "CREATE TABLE s (t INT REFERENCES r (t), m INT, PRIMARY KEY (t, m))",
      `CREATE TABLE v (id INT PRIMARY KEY, t INT, m INT,
       FOREIGN KEY (t, m) REFERENCES s (t, m), FOREIGN KEY (t) REFERENCES r (t))`,
      "INSERT INTO r VALUES (1)",
      "INSERT INTO s VALUES (1, 7)",
      "UPDATE r SET t = 9",
      `INSERT INTO v VALUES ${row}`,
    );
    // With a NULL it names no row of s: the reference to r alone leads to the current key.
    expect(await rows("SELECT id, t, m FROM v")).toEqual([[1, 9, row.includes("NULL") ? null : 7]]);
  },
);

/** One statement of a table changes a key, and its trigger writes the old one. */
it.each(RUNNERS)(
  "a trigger body may name the key that its statement retires (%o)",
  async ({ batches, hooks }) => {
    triggerBatchTuning.enabled = batches;
    rowHooksTuning.enabled = hooks;
    await run(
      "CREATE TABLE p (id INT PRIMARY KEY, n INT)",
      "CREATE TABLE was (id INT PRIMARY KEY, pid INT REFERENCES p (id), at INT)",
      "INSERT INTO p VALUES (1, 0), (2, 0)",
      "INSERT INTO was VALUES (100, 2, 0)",
      `CREATE TRIGGER t AFTER UPDATE ON p FOR EACH ROW BEGIN
       INSERT INTO was VALUES (NEW.id, OLD.id, OLD.id);
       UPDATE was SET pid = OLD.id WHERE id = 100;
     END`,
      "UPDATE p SET id = id + 10",
      "UPDATE p SET id = id + 10 WHERE id = 11",
    );
    expect(await rows("SELECT id, pid, at FROM was ORDER BY id")).toEqual([
      [11, 21, 1],
      [12, 12, 2],
      [21, 21, 11],
      [100, 21, 0],
    ]);
  },
);

/** The keys lie apart from every stored one, so no index is asked for them. */
it("batches of thousands of rows treat old keys as single rows do", async () => {
  await db.close();
  const backend = new MemoryBackend();
  db = await MinnowDatabase.open({ backend });
  const keys = Array.from({ length: 5_000 }, (_, k) => k - 5_000);
  const fresh = [3, 5, 8];
  const under = (ids: readonly number[], n: number) => ids.map((id) => ({ id, n }));
  await run(
    "CREATE TABLE p (id INT PRIMARY KEY, n INT)",
    `CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id),
       twice INT GENERATED ALWAYS AS (pid * 2) STORED)`,
  );
  await db.insert("p", under(keys, 0));
  await run("UPDATE p SET id = 100000 - id", "DELETE FROM p WHERE id > 102500");
  await db.compact();
  await db.close();
  db = await MinnowDatabase.open({ backend });

  await db.insert(
    "c",
    keys.filter((key) => key >= -2_500).map((key) => ({ id: -key, pid: key })),
  );
  expect(await rows("SELECT COUNT(*) FROM c WHERE pid = 100000 + id AND twice = 2 * pid")).toEqual([
    [2_500],
  ]);

  await expect(db.insert("p", under(keys, 1))).rejects.toMatchObject({ sqlState: "23505" });
  const skipped = await db.insert("p", under([...keys, ...fresh], 2), { ignoreConflicts: true });
  expect(skipped.affectedRows).toBe(fresh.length);
  expect(await rows("SELECT id FROM p WHERE n = 2 ORDER BY id")).toEqual(fresh.map((id) => [id]));

  // The rows that are gone come back under their current keys.
  await db.upsert("p", under(keys, 3));
  expect(await rows("SELECT COUNT(*), MIN(id), MAX(id) FROM p WHERE n = 3")).toEqual([
    [5_000, 100_001, 105_000],
  ]);
  expect(await rows("SELECT COUNT(*) FROM p")).toEqual([[5_003]]);
});
