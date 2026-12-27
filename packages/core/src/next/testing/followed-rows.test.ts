/** A row written with a retired key in a reference is stored as if it had been written with the current one. */
import { expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const TRIGGERS = {
  "no trigger": [],
  "a row trigger": [
    `CREATE TRIGGER seen AFTER UPDATE ON node FOR EACH ROW BEGIN
       INSERT INTO log VALUES (NEW.id, NEW.up, NEW.twice, NEW.next);
     END`,
  ],
} as const;

/** Each sets `up` of row 3 to the retired key 1. */
const WRITES: Readonly<Record<string, (db: MinnowDatabase) => Promise<unknown>>> = {
  UPDATE: (db) => db.execute("UPDATE node SET up = 1 WHERE id = 3"),
  "UPDATE of more columns": (db) => db.execute("UPDATE node SET v = 3, up = 1 WHERE id = 3"),
  "UPDATE with RETURNING": async (db) => {
    const result = await db.execute("UPDATE node SET up = 1 WHERE id = 3 RETURNING *");
    expect(result.rows()).toEqual([{ id: 3, up: 9, v: 3, twice: 6, next: 10 }]);
  },
  "UPDATE FROM": (db) =>
    db.execute("UPDATE node SET up = s.k FROM (SELECT 1 AS k) AS s WHERE node.id = 3"),
  "ON CONFLICT DO UPDATE": (db) =>
    db.execute(
      "INSERT INTO node (id, up, v) VALUES (3, 1, 3) ON CONFLICT (id) DO UPDATE SET up = excluded.up",
    ),
  MERGE: (db) =>
    db.execute(
      `MERGE INTO node AS t USING (SELECT 3 AS id, 1 AS up) AS s ON t.id = s.id
       WHEN MATCHED THEN UPDATE SET up = s.up`,
    ),
  "update()": (db) => db.update("node", [{ id: 3, up: 1 }]),
  "upsert()": (db) => db.upsert("node", [{ id: 3, up: 1, v: 3 }]),
};

for (const [triggers, statements] of Object.entries(TRIGGERS))
  for (const [name, write] of Object.entries(WRITES))
    it(`${name} keeps the generated columns, ${triggers}`, async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      await db.execute(
        `CREATE TABLE node (
           id INT PRIMARY KEY, up INT REFERENCES node (id), v INT,
           twice INT GENERATED ALWAYS AS (id * 2) STORED,
           next INT GENERATED ALWAYS AS (up + 1) STORED)`,
      );
      await db.execute("CREATE TABLE log (id INT, up INT, twice INT, next INT)");
      await db.execute("INSERT INTO node (id, up, v) VALUES (1, NULL, 1), (3, NULL, 3)");
      await db.execute("UPDATE node SET id = 9 WHERE id = 1");
      for (const sql of statements) await db.execute(sql);
      await write(db);
      const result = await db.query("SELECT * FROM node WHERE id = 3");
      expect(result.rows()).toEqual([{ id: 3, up: 9, v: 3, twice: 6, next: 10 }]);
      expect((await db.query("SELECT * FROM log")).tuples()).toEqual(
        statements.length === 0 ? [] : [[3, 9, 6, 10]],
      );
      await db.close();
    });

it("a retired key of its own keeps the generated columns", async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute(
    `CREATE TABLE node (id INT PRIMARY KEY, up INT REFERENCES node (id), v INT,
       twice INT GENERATED ALWAYS AS (id * 2) STORED)`,
  );
  await db.execute("INSERT INTO node (id, v) VALUES (1, 1)");
  await db.execute("UPDATE node SET id = 9 WHERE id = 1");
  await db.update("node", [{ id: 1, up: 9 }]);
  await db.upsert("node", [{ id: 1, up: 1, v: 2 }]);
  const result = await db.query("SELECT * FROM node");
  expect(result.rows()).toEqual([{ id: 9, up: 9, v: 2, twice: 18 }]);
  await db.close();
});

it("a retired key beside another conflict target is refused, whatever the action", async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE t (id INT PRIMARY KEY, u INT UNIQUE, v INT)");
  await db.execute("INSERT INTO t VALUES (1, 1, 1), (2, 7, 7)");
  await db.execute("UPDATE t SET id = 5 WHERE id = 1");
  const upsert = (u: number, action: string) =>
    db.execute(`INSERT INTO t VALUES (1, ${String(u)}, 3) ON CONFLICT (u) DO ${action}`);
  const refused = async () => {
    for (const action of ["UPDATE SET v = excluded.v", "NOTHING"])
      await expect(upsert(2, action)).rejects.toMatchObject({ sqlState: "23505" });
  };
  await refused();
  await db.execute("DELETE FROM t WHERE id = 5");
  await refused();
  // A row that has the value is the one updated, whatever key was proposed.
  await upsert(7, "UPDATE SET v = excluded.v");
  expect((await db.query("SELECT * FROM t")).tuples()).toEqual([[2, 7, 3]]);
  await db.close();
});

it("a computed NUMERIC key is followed whatever its digits are held in", async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    await db.execute("CREATE TABLE p (k NUMERIC PRIMARY KEY, id INT)");
    await db.execute("CREATE TABLE c (n INT PRIMARY KEY, k NUMERIC REFERENCES p (k))");
    const wide = "12345678901234567890123456789.25";
    await db.execute(`INSERT INTO p VALUES (1, 1), (2.50, 2), (${wide}, 3), ('NaN', 4)`);
    await db.execute("UPDATE p SET k = CASE id WHEN 4 THEN 8 ELSE k + 30100 + 0.25 END");
    const now = ["30101.25", "30102.75", "12345678901234567890123486889.50", "8"];
    expect(await db.resolveKeys("p", ["1", "2.50", wide, "NaN"])).toEqual(now);
    await db.execute(`INSERT INTO c VALUES (1, 1), (2, 2.5), (3, ${wide}), (4, 'NaN')`);
    expect((await db.query("SELECT k FROM c ORDER BY n")).tuples()).toEqual(now.map((k) => [k]));
    // The same key with another scale.
    await db.execute("UPDATE p SET k = k * 1.0 WHERE id = 1");
    expect((await db.query("SELECT k FROM p WHERE k = 1")).tuples()).toEqual([["30101.250"]]);
    expect((await db.checkIntegrity()).ok).toBe(true);
  } finally {
    await db.close();
  }
});

it("CREATE TABLE AS reads the row that an old key names", async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE p (id INT PRIMARY KEY, v TEXT)");
  await db.execute("INSERT INTO p VALUES (-1, 'a'), (2, 'b')");
  await db.execute("UPDATE p SET id = 9 WHERE id = -1");
  await db.execute("CREATE TABLE one AS SELECT * FROM p WHERE id = -1");
  await db.transaction(async (tx) => {
    await tx.execute("UPDATE p SET id = 20 WHERE id = 2");
    await tx.execute("CREATE TABLE two AS SELECT * FROM p WHERE id IN (-1, 2)");
  });
  expect((await db.query("SELECT * FROM one")).tuples()).toEqual([[9, "a"]]);
  expect((await db.query("SELECT * FROM two ORDER BY id")).tuples()).toEqual([
    [9, "a"],
    [20, "b"],
  ]);
  await db.close();
});

it("a NUMERIC key that contains its reference is found by the parent's old key", async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const sql of [
    "CREATE TABLE p (id NUMERIC(12, 2) PRIMARY KEY)",
    "CREATE TABLE c (id NUMERIC(12, 2) REFERENCES p (id), line INT, v INT, PRIMARY KEY (id, line))",
    "INSERT INTO p VALUES (1.25)",
    "UPDATE p SET id = 6.00 WHERE id = 1.25",
    "INSERT INTO c VALUES (6.00, 1, 1)",
  ])
    await db.execute(sql);
  for (const where of ["id = 1.25 AND line = 1", "(id, line) IN ((1.25, 1), (8, 8))"])
    expect((await db.query(`SELECT v FROM c WHERE ${where}`)).tuples()).toEqual([[1]]);
  await db.execute("UPDATE c SET v = 2 WHERE id = $1 AND line = $2", ["1.25", 1]);
  expect((await db.query("SELECT * FROM c")).tuples()).toEqual([["6.00", 1, 2]]);
  await db.close();
});

for (const [triggers, statements] of Object.entries(TRIGGERS))
  for (const keyForwardRetentionMs of [undefined, 0])
    it.each(["CASCADE", "NO ACTION", "RESTRICT", "SET NULL", "SET DEFAULT"])(
      `a NOT ENFORCED reference follows whatever ON UPDATE says, ${triggers}, retention ${String(keyForwardRetentionMs)}: %s`,
      async (action) => {
        const db = await MinnowDatabase.open({
          backend: new MemoryBackend(),
          ...(keyForwardRetentionMs === undefined ? {} : { keyForwardRetentionMs }),
        });
        for (const sql of [
          "CREATE TABLE p (id INT PRIMARY KEY)",
          `CREATE TABLE node (id INT PRIMARY KEY, up INT DEFAULT 5 REFERENCES p (id)
             ON UPDATE ${action} NOT ENFORCED, twice INT, next INT)`,
          "CREATE TABLE log (id INT, up INT, twice INT, next INT)",
          ...statements,
          "INSERT INTO p VALUES (-1), (2), (3), (4)",
          "INSERT INTO node (id, up) VALUES (1, -1), (2, 2), (3, 3), (4, 4)",
          "UPDATE p SET id = 9 WHERE id = -1",
          "UPDATE p SET id = 5 - id WHERE id IN (2, 3)",
          // Deleting a parent leaves the row as it is.
          "DELETE FROM p WHERE id = 4",
        ])
          await db.execute(sql);
        const rows = async (sql: string) => (await db.query(sql)).tuples();
        expect(await rows("SELECT id, up FROM node ORDER BY id")).toEqual([
          [1, 9],
          [2, 3],
          [3, 2],
          [4, 4],
        ]);
        expect(await rows("SELECT id, up FROM log ORDER BY id")).toEqual(
          statements.length === 0
            ? []
            : [
                [1, 9],
                [2, 3],
                [3, 2],
              ],
        );
        if (keyForwardRetentionMs === undefined)
          expect(await rows("SELECT id FROM node WHERE up = -1")).toEqual([[1]]);
        expect(await db.checkIntegrity()).toMatchObject({ ok: true });
        await db.close();
      },
    );
