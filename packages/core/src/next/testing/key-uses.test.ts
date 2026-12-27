/** Which statements the reader of key constants takes, and what counts as a constant there. */
import { expect, it } from "vitest";
import { parseOperands } from "../../engine/query.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

it("a subquery without FROM stays a subquery", () => {
  const { statement } = parseOperands("SELECT a FROM t WHERE id IN (SELECT -1)");
  const [predicate] = "query" in statement ? statement.query.predicates : [];
  expect(predicate?.right.kind).toBe("subquery");
});

it("every form of statement runs while a key is retired", async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
  await db.execute("CREATE TABLE copied (id INT, v INT)");
  await db.execute("INSERT INTO t VALUES (1, 10), (2, 20)");
  await db.execute("UPDATE t SET id = 5 WHERE id = 1");
  const reads: ReadonlyArray<readonly [string, unknown[][]]> = [
    ["VALUES (1)", [[1]]],
    [
      "TABLE t ORDER BY id",
      [
        [2, 20],
        [5, 10],
      ],
    ],
    ["(SELECT v FROM t WHERE id = 1)", [[10]]],
    ["WITH a AS (SELECT v FROM t WHERE id = 1) SELECT * FROM a", [[10]]],
    ["SELECT v FROM t WHERE id = 1 UNION ALL SELECT v FROM t WHERE id = 2", [[10], [20]]],
    ["SELECT count(*) FROM t WHERE id IN (SELECT 1)", [[0]]],
  ];
  for (const [sql, rows] of reads) expect((await db.query(sql)).tuples(), sql).toEqual(rows);
  const writes = [
    "INSERT INTO copied SELECT * FROM t WHERE id = 1",
    "WITH a AS (SELECT 5 AS id) UPDATE t SET v = 11 FROM a WHERE t.id = a.id AND t.id = 1",
    "WITH a AS (SELECT 1) DELETE FROM t WHERE id = 1",
  ];
  for (const sql of writes) expect((await db.execute(sql)).affectedRows, sql).toBe(1);
  await db.execute("TRUNCATE t");
  expect((await db.query("SELECT * FROM t")).tuples()).toEqual([]);
  expect((await db.query("SELECT * FROM copied")).tuples()).toEqual([[5, 10]]);
  await db.close();
});
