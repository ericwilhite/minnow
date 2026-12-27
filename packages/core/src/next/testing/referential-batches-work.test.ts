/**
 * What foreign-key actions may cost, in counts and not in time, how a statement that runs them
 * together ends when it is cancelled, and which definitions keep them parent by parent.
 *
 * Law: next/README.md, "Foreign-key actions in batches". Writes, plans and admissions are the
 * statement's, never its rows'; a statement that is stopped leaves nothing behind. Rows and errors
 * are referential-batches-pglite.test.ts's; the expected rows here are PostgreSQL's too.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { triggerBatchWork } from "../owner/trigger-batches.js";
import { TableWriterImpl } from "../write/transaction.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const MiB = 1 << 20;
let owner: Awaited<ReturnType<typeof publicOwner>>;
let db: MinnowDatabaseClient;
beforeEach(async () => {
  owner = await publicOwner({ capBytes: 64 * MiB });
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
});
afterEach(async () => {
  vi.restoreAllMocks();
  await db.close();
  await owner.close();
  expect(owner.core.harness.governor.usedBytes).toBe(0);
});

const rows = async (sql: string): Promise<unknown[][]> => (await db.query(sql)).tuples();

/** Parents 0 to `parents`, two children for each but the first. */
async function family(action: string, parents: number): Promise<void> {
  for (const sql of [
    "CREATE TABLE p (id INT PRIMARY KEY, v INT)",
    `CREATE TABLE c (id INT PRIMARY KEY, pid INT DEFAULT 0 REFERENCES p (id) ${action})`,
    `INSERT INTO p SELECT g, g FROM generate_series(0, ${String(parents)}) s(g)`,
    `INSERT INTO c SELECT g, 1 + g % ${String(parents)} FROM generate_series(0, ${String(2 * parents - 1)}) s(g)`,
  ])
    await db.execute(sql);
}

/** Runs `sql` and returns what it took. */
async function cost(sql: string): Promise<{ admissions: number; writes: number; rows: number }> {
  const { governor } = owner.core.harness;
  const admitted = [
    vi.spyOn(governor, "admit"),
    vi.spyOn(governor, "admitGroup"),
    vi.spyOn(governor, "tryAdmit"),
  ];
  const written = (["applyDelete", "applyUpdate", "applyFollowBatch"] as const).map((name) =>
    vi.spyOn(TableWriterImpl.prototype, name),
  );
  const result = await db.execute(sql);
  const calls = (spies: ReadonlyArray<{ mock: { calls: unknown[] } }>): number =>
    spies.reduce((sum, spy) => sum + spy.mock.calls.length, 0);
  const taken = { admissions: calls(admitted), writes: calls(written) };
  vi.restoreAllMocks();
  return { ...taken, rows: result.affectedRows ?? -1 };
}

const REMOVE = (from: number, to: number): string =>
  `DELETE FROM p WHERE id BETWEEN ${String(from)} AND ${String(to)}`;
const MOVE = (from: number, to: number): string =>
  `UPDATE p SET id = id + 100000 WHERE id BETWEEN ${String(from)} AND ${String(to)}`;
const CASES = [
  ["ON DELETE CASCADE", REMOVE, "SELECT count(*)::int, NULL FROM c", [[0, null]]],
  ["ON DELETE SET NULL", REMOVE, "SELECT count(*)::int, max(pid) FROM c", [[12_000, null]]],
  ["ON DELETE SET DEFAULT", REMOVE, "SELECT count(*)::int, max(pid) FROM c", [[12_000, 0]]],
  ["ON UPDATE CASCADE", MOVE, "SELECT count(*)::int, min(pid) FROM c", [[12_000, 100_001]]],
  ["ON UPDATE SET NULL", MOVE, "SELECT count(*)::int, max(pid) FROM c", [[12_000, null]]],
  ["ON UPDATE SET DEFAULT", MOVE, "SELECT count(*)::int, max(pid) FROM c", [[12_000, 0]]],
] as const;
for (const [action, statement, query, expected] of CASES)
  it(`${action} costs writes and admissions by the statement, not by the parent row`, async () => {
    await family(action, 6_000);
    const few = await cost(statement(1, 50));
    const many = await cost(statement(51, 6_000));
    expect([few.rows, many.rows]).toEqual([50, 5_950]);
    expect(few.writes).toBe(1);
    // 11,900 children, at least 2,048 in a write.
    expect(many.writes).toBeLessThanOrEqual(6);
    expect(few.admissions).toBeLessThanOrEqual(40);
    expect(many.admissions).toBeLessThanOrEqual(40);
    expect(await rows(query)).toEqual(expected);
  });

it("finds the refused one of many parent rows in a few writes, not one for each", async () => {
  const parents = 6000;
  // Both keys refuse the last row, d's first: it is the older one.
  for (const sql of [
    "CREATE TABLE p (id INT PRIMARY KEY)",
    "CREATE TABLE d (id INT PRIMARY KEY, pid INT REFERENCES p (id) ON DELETE CASCADE, CONSTRAINT must_d CHECK (id <> 6000 OR pid = 6000))",
    "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id) ON DELETE CASCADE, CONSTRAINT must_c CHECK (id <> 6000 OR pid = 6000))",
    `INSERT INTO p SELECT g FROM generate_series(1, ${String(parents)}) s(g)`,
    `INSERT INTO d SELECT g, g FROM generate_series(1, ${String(parents)}) s(g)`,
    `INSERT INTO c SELECT g, g FROM generate_series(1, ${String(parents)}) s(g)`,
  ])
    await db.execute(sql);
  const written = vi.spyOn(TableWriterImpl.prototype, "applyFollowBatch");
  await expect(db.execute("UPDATE p SET id = id + 100000")).rejects.toMatchObject({
    sqlState: "23514",
    constraintName: "must_d",
  });
  // Up to it 4,096 rows at a time, and from there half as many each time.
  expect(written.mock.calls.length).toBeGreaterThan(0);
  expect(written.mock.calls.length).toBeLessThan(80);
  expect(await rows("SELECT count(*), min(pid), max(pid) FROM c")).toEqual([[parents, 1, parents]]);
});

it("a cancelled statement stops between two writes of its actions and leaves nothing", async () => {
  await family("ON DELETE SET DEFAULT", 6_000);
  const stop = new AbortController();
  const reason = new Error("stopped after the first write");
  // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
  const apply = TableWriterImpl.prototype.applyUpdate;
  let writes = 0;
  vi.spyOn(TableWriterImpl.prototype, "applyUpdate").mockImplementation(async function (
    this: TableWriterImpl,
    ...args
  ) {
    await apply.apply(this, args);
    writes++;
    stop.abort(reason);
  });
  Object.assign(triggerBatchWork, { fallbacks: 0 });
  await expect(db.execute(REMOVE(1, 6_000), undefined, { signal: stop.signal })).rejects.toBe(
    reason,
  );
  vi.restoreAllMocks();
  expect([writes, triggerBatchWork.fallbacks]).toEqual([1, 0]);
  expect(await rows("SELECT count(*)::int FROM p")).toEqual([[6_001]]);
  expect(await rows("SELECT count(*)::int, min(pid) FROM c")).toEqual([[12_000, 1]]);
  expect((await cost(REMOVE(1, 6_000))).rows).toBe(6_000);
});

it.each([
  ["a constant", "INT", "0"],
  ["a negative number", "INT", "-1"],
  ["a cast", "INT", "CAST('0' AS INT)"],
  ["NULL", "INT", "NULL"],
])("SET DEFAULT runs together where the default is %s", async (_, type, value) => {
  await db.execute(`CREATE TABLE p (id ${type} PRIMARY KEY)`);
  await db.execute(
    `CREATE TABLE c (id INT PRIMARY KEY, pid ${type} DEFAULT ${value} REFERENCES p (id) ON DELETE SET DEFAULT)`,
  );
  await db.execute("INSERT INTO p VALUES (-1), (0), (1), (2)");
  await db.execute("INSERT INTO c VALUES (1, 1), (2, 2)");
  Object.assign(triggerBatchWork, { statements: 0, fallbacks: 0 });
  await db.execute("DELETE FROM p WHERE id > 0");
  expect(triggerBatchWork).toMatchObject({ statements: 1, fallbacks: 0 });
  const expected = value === "NULL" ? null : value === "-1" ? -1 : 0;
  expect(await rows("SELECT id, pid FROM c ORDER BY id")).toEqual([
    [1, expected],
    [2, expected],
  ]);
});

it.each([
  ["a CHECK", "CONSTRAINT one CHECK (pid IS NOT NULL OR 10 / (k - 1) < 100)"],
  [
    "a generated column",
    "g INT GENERATED ALWAYS AS (10 / (k - COALESCE(pid - pid + 9, 1))) STORED",
  ],
])("SET NULL fails as the first parent's child does, though %s raises later", async (_, rule) => {
  for (const sql of [
    "CREATE TABLE p (id INT PRIMARY KEY)",
    `CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id) ON DELETE SET NULL, k INT, ${rule}, CONSTRAINT two CHECK (pid IS NOT NULL OR k <> 2))`,
    "INSERT INTO p VALUES (1), (2), (3)",
    "INSERT INTO c (id, pid, k) VALUES (1, 1, 3), (2, 2, 2), (3, 3, 1)",
  ])
    await db.execute(sql);
  await expect(db.execute("DELETE FROM p")).rejects.toMatchObject({
    sqlState: "23514",
    message: expect.stringContaining("two") as string,
  });
  await expect(db.execute("DELETE FROM p WHERE id = 3")).rejects.toMatchObject({
    sqlState: "22012",
  });
  expect(await rows("SELECT count(*)::int FROM c WHERE pid IS NOT NULL")).toEqual([[3]]);
});

it.each([
  ["CASCADE", "other", [[3, 3, 30]]],
  ["CASCADE", "id", [[3, 3, 3]]],
  [
    "SET NULL",
    "other",
    [
      [1, null, null],
      [2, null, null],
      [3, 3, 30],
      [4, 3, null],
    ],
  ],
  [
    "SET NULL",
    "id",
    [
      [1, null, null],
      [2, null, null],
      [3, 3, 3],
      [4, 3, null],
    ],
  ],
])("a child meets ON DELETE %s through a key and through p (%s)", async (mode, second, left) => {
  const at = (n: number): number => (second === "id" ? n : n * 10);
  for (const sql of [
    "CREATE TABLE p (id INT PRIMARY KEY, other INT UNIQUE)",
    `CREATE TABLE c (id INT PRIMARY KEY, a INT REFERENCES p (id) ON DELETE ${mode}, b INT REFERENCES p (${second}) ON DELETE ${mode})`,
    "INSERT INTO p VALUES (1, 10), (2, 20), (3, 30)",
    `INSERT INTO c VALUES (1, 1, ${String(at(1))}), (2, 1, ${String(at(2))}), (3, 3, ${String(at(3))}), (4, 3, ${String(at(2))})`,
  ])
    await db.execute(sql);
  await db.execute("DELETE FROM p WHERE id < 3");
  expect(await rows("SELECT id, a, b FROM c ORDER BY id")).toEqual(left);
  expect(await rows(`SELECT id FROM c WHERE a = 1 OR b = ${String(at(2))}`)).toEqual([]);
  expect((await db.checkIntegrity()).ok).toBe(true);
});

/** Definitions the actions of several parents could be told apart by: each runs parent by parent. */
const REFUSED: ReadonlyArray<
  readonly [
    name: string,
    setup: readonly string[],
    statement: string,
    query: string,
    expected: unknown[][],
  ]
> = [
  [
    "a table references itself",
    [
      "CREATE TABLE t (id INT PRIMARY KEY, up INT REFERENCES t (id) ON UPDATE CASCADE)",
      "INSERT INTO t VALUES (1, NULL), (2, 1), (3, 2)",
    ],
    "UPDATE t SET id = id + 10",
    "SELECT id, up FROM t ORDER BY id",
    [
      [11, null],
      [12, 11],
      [13, 12],
    ],
  ],
  [
    "two keys reach one row",
    [
      "CREATE TABLE p (id INT PRIMARY KEY)",
      "CREATE TABLE c (id INT PRIMARY KEY, a INT REFERENCES p (id) ON UPDATE CASCADE, b INT REFERENCES p (id) ON UPDATE SET NULL)",
      "INSERT INTO p VALUES (1), (2)",
      "INSERT INTO c VALUES (1, 1, 2), (2, 2, NULL)",
    ],
    "UPDATE p SET id = id + 10",
    "SELECT id, a, b FROM c ORDER BY id",
    [
      [1, 11, null],
      [2, 12, null],
    ],
  ],
  [
    "one action deletes the rows another key asks for",
    [
      "CREATE TABLE p (id INT PRIMARY KEY)",
      "CREATE TABLE q (id INT PRIMARY KEY, pid INT DEFAULT 9 REFERENCES p (id) ON DELETE SET DEFAULT)",
      "CREATE TABLE c (id INT PRIMARY KEY, a INT REFERENCES p (id) ON DELETE CASCADE, b INT REFERENCES p (id) ON DELETE NO ACTION)",
      "INSERT INTO p VALUES (1), (9)",
      "INSERT INTO q VALUES (1, 1)",
      "INSERT INTO c VALUES (1, 1, 1)",
    ],
    "DELETE FROM p WHERE id = 1",
    "SELECT id, pid, (SELECT count(*)::int FROM c) FROM q",
    [[1, 9, 0]],
  ],
];
for (const [name, setup, statement, query, expected] of REFUSED)
  it(`runs parent by parent where ${name}`, async () => {
    for (const sql of setup) await db.execute(sql);
    Object.assign(triggerBatchWork, { statements: 0 });
    await db.execute(statement);
    expect(triggerBatchWork.statements).toBe(0);
    expect(await rows(query)).toEqual(expected);
  });
