/**
 * DDL that waits for the writer turn behind another connection's transaction, which changes the
 * catalog the waiting statement was planned against; and the same refusals on one connection.
 *
 * Law:
 * - The writer-turn rule (#69 r9): a waiting write runs, by name, after the holder, so it answers
 *   what it answers serially after the holder's transaction. PostgreSQL checks the catalog again
 *   after its lock wait: a waiting ALTER TABLE keeps the holder's committed columns and their
 *   values, a duplicate CREATE is 42P07 (42710 for a type), a second DROP 42P01, and a column a
 *   view reads cannot be dropped (2BP01).
 * - Every catalog refusal a client can reach carries PostgreSQL's SQLSTATE, never XX000 (lead's
 *   #87 r9 ruling 1). DROP INDEX of the index a primary key or a foreign key requires is 2BP01
 *   (PostgreSQL "cannot drop index … because constraint … requires it", observed in PGlite);
 *   RENAME COLUMN of a column a view reads is a feature refusal, 0A000 (#87 r9 ruling 2; next/
 *   cannot rewrite its dependents' text yet).
 *
 * #87 r9 review: only CREATE TABLE AS was planned again under the turn. A waiting ADD COLUMN,
 * RENAME or DROP COLUMN wrote a table definition computed before the holder committed, so the
 * holder's new column and its values were lost; the duplicate CREATEs and the second DROP reached
 * the catalog's own refusal, XX000. These are owner-level tests, independent of how the owner
 * re-plans (#69 replaces that code and keeps them).
 */
import { afterEach, expect, it, vi } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { droppingLink, setup, until } from "./live-runtime.test-support.js";

vi.setConfig({ testTimeout: 60_000 });

type Db = Awaited<ReturnType<typeof setup>>;
const open: Array<() => Promise<void>> = [];
afterEach(async () => {
  for (const close of open.splice(0)) await close();
  vi.restoreAllMocks();
});

const answer = (run: Promise<{ summary: { command: string } }>) =>
  run.then(
    (result) => result.summary.command,
    (error: unknown) =>
      (error as { sqlState?: string }).sqlState ?? `no SQLSTATE: ${String(error)}`,
  );

/** The table every case starts from: t(id, v) with two rows, and an audit table. */
async function fresh(): Promise<Db> {
  const db = await setup();
  open.push(() => db.close());
  await db.client.query("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
  await db.client.query("INSERT INTO t VALUES (1, 10), (2, 20)");
  await db.client.query("CREATE TABLE audit (x INT)");
  return db;
}

/**
 * The holder runs `holder` in a transaction; another connection's `waiter`, sent while it is
 * open, waits for the writer turn; the holder commits. The waiter's answer: its command tag or
 * its SQLSTATE.
 */
async function race(db: Db, holder: readonly string[], waiter: string): Promise<string> {
  const link = droppingLink(db.server);
  const other = new ProtocolClient();
  open.unshift(async () => {
    other.close();
    link.close();
  });
  await other.connect(link.port);
  await db.client.query("BEGIN");
  for (const sql of holder) await db.client.query(sql);
  // The waiter asks for the write path once it is planned; the holder's turn makes it wait.
  let waiting = false;
  const begin = db.h.path.begin.bind(db.h.path);
  vi.spyOn(db.h.path, "begin").mockImplementation((...args) => {
    waiting = true;
    return begin(...args);
  });
  let settled = false;
  const answered = answer(other.query(waiter)).finally(() => {
    settled = true;
  });
  // A statement its first plan refuses answers at once, without waiting.
  await until(() => waiting || settled);
  await db.client.query("COMMIT");
  return answered;
}

const read = async (db: Db, sql = "SELECT * FROM t ORDER BY id") => {
  const result = await db.client.query(sql);
  return { columns: result.columns.map((column) => column.name), rows: result.rows() };
};

for (const [waiter, columns, rows] of [
  [
    "ALTER TABLE t ADD COLUMN z INT",
    ["id", "v", "y", "z"],
    [
      [1, 10, 7, null],
      [2, 20, 7, null],
    ],
  ],
  [
    "ALTER TABLE t RENAME COLUMN v TO w",
    ["id", "w", "y"],
    [
      [1, 10, 7],
      [2, 20, 7],
    ],
  ],
  [
    "ALTER TABLE t DROP COLUMN v",
    ["id", "y"],
    [
      [1, 7],
      [2, 7],
    ],
  ],
] as const)
  it(`a waiting ${waiter} keeps the column and values the holder committed`, async () => {
    const db = await fresh();
    const holder = ["ALTER TABLE t ADD COLUMN y INT", "UPDATE t SET y = 7"];
    expect(await race(db, holder, waiter)).toBe("ALTER TABLE");
    expect(await read(db)).toEqual({ columns, rows });
  });

it("a waiting ADD COLUMN of the column the holder added is 42701, and the holder's values stay", async () => {
  const db = await fresh();
  const holder = ["ALTER TABLE t ADD COLUMN z INT", "UPDATE t SET z = 7"];
  expect(await race(db, holder, "ALTER TABLE t ADD COLUMN z INT")).toBe("42701");
  expect(await read(db)).toEqual({
    columns: ["id", "v", "z"],
    rows: [
      [1, 10, 7],
      [2, 20, 7],
    ],
  });
});

for (const [holder, waiter, code] of [
  ["CREATE TABLE x (a INT)", "CREATE TABLE x (a INT)", "42P07"],
  ["CREATE TABLE x (a INT)", "CREATE TABLE x AS SELECT 1 AS a", "42P07"],
  ["CREATE TABLE x (a INT)", "CREATE VIEW x AS SELECT 1 AS a", "42P07"],
  ["CREATE INDEX i ON t (v)", "CREATE INDEX i ON t (v)", "42P07"],
  ["CREATE SEQUENCE s", "CREATE SEQUENCE s", "42P07"],
  ["CREATE TYPE e AS ENUM ('a')", "CREATE TYPE e AS ENUM ('a')", "42710"],
  ["DROP TABLE audit", "DROP TABLE audit", "42P01"],
  ["CREATE VIEW w AS SELECT id, v FROM t", "ALTER TABLE t DROP COLUMN v", "2BP01"],
  ["CREATE VIEW w AS SELECT id, v FROM t", "ALTER TABLE t RENAME COLUMN v TO v2", "0A000"],
  ["ALTER TABLE t DROP COLUMN v", "ALTER TABLE t ADD COLUMN z INT", "ALTER TABLE"],
] as const)
  it(`after ${holder}, a waiting ${waiter} answers ${code}`, async () => {
    expect(await race(await fresh(), [holder], waiter)).toBe(code);
  });

it("a waiting CREATE TRIGGER or CREATE VIEW sees the column the holder added", async () => {
  const db = await fresh();
  const trigger =
    "CREATE TRIGGER r AFTER INSERT ON t FOR EACH ROW BEGIN INSERT INTO audit VALUES (NEW.id); END";
  expect(await race(db, ["ALTER TABLE t ADD COLUMN z INT"], trigger)).toBe("CREATE TRIGGER");
  await db.client.query("INSERT INTO t VALUES (3, 30, 5)");
  expect((await read(db, "SELECT x FROM audit")).rows).toEqual([[3]]);

  const other = await fresh();
  expect(
    await race(other, ["ALTER TABLE t ADD COLUMN z INT"], "CREATE VIEW w AS SELECT * FROM t"),
  ).toBe("CREATE VIEW");
  expect((await read(other, "SELECT * FROM w ORDER BY id")).columns).toEqual(["id", "v", "z"]);
});

it("an index a constraint requires is not dropped, and a column a view reads is not renamed", async () => {
  const db = await fresh();
  const run = (sql: string) => answer(db.client.query(sql));
  await run("CREATE TABLE ch (x INT REFERENCES t (id))");
  await run("CREATE UNIQUE INDEX tv ON t (v)");
  await run("CREATE VIEW w AS SELECT id, v FROM t");
  expect(await run("DROP INDEX t_pkey")).toBe("2BP01");
  // The index next/ makes for the foreign key on the child (write/catalog.ts names it).
  expect(await run("DROP INDEX ch_ch_x_fkey_fkey_idx")).toBe("2BP01");
  expect(await run("ALTER TABLE t RENAME COLUMN v TO v2")).toBe("0A000");
  // A CREATE UNIQUE INDEX's index is dropped, as in PostgreSQL.
  expect(await run("DROP INDEX tv")).toBe("DROP INDEX");
  expect(await run("INSERT INTO t VALUES (3, 10)")).toBe("INSERT");
});
