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

it("a constant alone in an ON names the row", async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT)");
  await db.execute("INSERT INTO t VALUES (1, 1), (2, 2)");
  await db.execute("UPDATE t SET id = 9 WHERE id = 1");
  await db.execute(
    "CREATE VIEW joined AS SELECT x.n, s.n AS m FROM t AS s JOIN t AS x ON x.id = 1",
  );
  const from = "FROM t AS s JOIN t AS x ON";
  for (const sql of [
    `SELECT x.n ${from} x.id = 1 WHERE s.n = 2`,
    `SELECT x.n ${from} 1 = x.id WHERE s.n = 2`,
    `SELECT x.n ${from} x.id = CAST(1 AS INT) WHERE s.n = 2`,
    `SELECT x.n ${from} x.id = 1 AND x.n = 1 WHERE s.n = 2`,
    "SELECT x.n FROM t AS s LEFT JOIN t AS x ON x.id = 1 WHERE s.n = 2",
    "SELECT n FROM joined WHERE m = 2",
  ])
    expect((await db.query(sql)).tuples(), sql).toEqual([[1]]);
  const bound = await db.query(`SELECT x.n ${from} x.id = $1 WHERE s.n = 2`, [1]);
  expect(bound.tuples()).toEqual([[1]]);
  const updated = await db.execute(
    "UPDATE t SET n = 5 FROM t AS s JOIN t AS x ON x.id = 1 WHERE t.n = 2 AND s.n = 2",
  );
  expect(updated.affectedRows).toBe(1);
  await db.close();
});

it("keys of every type are followed", async () => {
  const types: ReadonlyArray<readonly [string, unknown, unknown, unknown]> = [
    ["NUMERIC(12, 2)", "2.50", "2.75", "1.25"],
    ["NUMERIC", "2.5", "10000000000000000000.125", "1.25"],
    ["BIGINT", 9007199254740993n, 9007199254740995n, 7n],
    ["TEXT", "it's", "\\ \u00e9", "kept"],
    ["UUID", ...["1", "2", "3"].map((d) => `${d.repeat(8)}-0000-4000-8000-000000000000`)] as never,
    ["DATE", "2020-01-01", "2021-02-03", "2022-01-01"],
    ["TIMESTAMP", "2020-01-01 00:00:00", "2021-02-03 04:05:06.123456", "2022-01-01 00:00:00"],
    ["DOUBLE PRECISION", 0.1, 0.30000000000000004, 2],
  ];
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const [at, [type, retired, current, other]] of types.entries()) {
    const t = `t${String(at)}`;
    await db.execute(`CREATE TABLE ${t} (id ${type} PRIMARY KEY, n INT)`);
    await db.execute(`INSERT INTO ${t} VALUES ($1, 1), ($2, 2)`, [other, retired] as never);
    await db.execute(`UPDATE ${t} SET id = $1 WHERE n = 2`, [current] as never);
    const n = async (where: string, ...params: unknown[]) =>
      (await db.query(`SELECT n FROM ${t} WHERE ${where} ORDER BY n`, params as never)).tuples();
    const literal = `CAST('${String(retired).replaceAll("'", "''")}' AS ${type})`;
    expect(await n("id = $1", retired), type).toEqual([[2]]);
    expect(await n(`id = ${literal}`), type).toEqual([[2]]);
    expect(await n("id = ANY($1)", [other, retired]), type).toEqual([[1], [2]]);
    expect(await n("id IN ($1, $2)", other, retired), type).toEqual([[1], [2]]);
    expect(await n("id <> $1", retired), type).toEqual([[1]]);
    await db.execute(`CREATE VIEW v${String(at)} AS SELECT n FROM ${t} WHERE id = ${literal}`);
    expect((await db.query(`SELECT n FROM v${String(at)}`)).tuples(), type).toEqual([[2]]);
  }
  await db.close();
});
