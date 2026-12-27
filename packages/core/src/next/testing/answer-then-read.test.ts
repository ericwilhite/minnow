/**
 * Two tabs under strict durability, while the log write of the first tab's commit is held.
 *
 * Law: a commit is acknowledged, and its rows are delivered, only once it is stored
 * (access/write-path.ts "Delivery"). So an answer that rests on another tab's commit waits for it
 * too, also when the statement changed nothing or failed: PostgreSQL makes a commit visible after
 * its WAL is flushed, and READ COMMITTED never lets a later statement of a session see less than an
 * earlier one did (https://www.postgresql.org/docs/current/transaction-iso.html).
 */
import { expect, it } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { Governor } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import { StorageCore } from "./storage-core.js";

async function twoTabs() {
  const core = new StorageCore();
  Object.defineProperty(core.harness, "governor", { value: new Governor(256 << 20) });
  let held: { readonly entered: () => void; readonly released: Promise<void> } | null = null;
  const real = core.harness.backend.open.bind(core.harness.backend);
  core.harness.backend.open = async (lease) => {
    const session = await real(lease);
    const flush = session.flushLog.bind(session);
    session.flushLog = async () => {
      if (held !== null) {
        held.entered();
        await held.released;
      }
      return flush();
    };
    return session;
  };
  await core.open();
  const engine = composeEngine({
    planner: core.lowerer,
    writePath: core.harness.path,
    governor: core.harness.governor,
    spill: core.spill,
    reads: chunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "two-tabs", epoch: 1, build: "test" });
  const connect = async () => {
    const { port1, port2 } = new MessageChannel();
    server.accept(port1);
    const client = new ProtocolClient();
    await client.connect(port2);
    return { client, port1, port2 };
  };
  const tabs = [await connect(), await connect()] as const;
  return {
    first: tabs[0].client,
    second: tabs[1].client,
    /** Holds log writes from now on. */
    hold() {
      let release: () => void = () => undefined;
      let entered: () => void = () => undefined;
      const reached = new Promise<void>((resolve) => (entered = resolve));
      held = { entered, released: new Promise<void>((resolve) => (release = resolve)) };
      return {
        reached,
        release: () => {
          held = null;
          release();
        },
      };
    },
    async close() {
      for (const { client, port1, port2 } of tabs) {
        client.close();
        port1.close();
        port2.close();
      }
      const closing = server.quiesce("closing");
      await closing.drained;
      closing.finish();
      await engine.close();
      await core.close();
    },
  };
}

const stateOf = (error: unknown) => (error as { sqlState?: string }).sqlState ?? String(error);

const TABLE = "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)";
interface Case {
  readonly name: string;
  readonly setup: readonly string[];
  /** The first tab's commit, not stored yet. */
  readonly other: string;
  /** What the second tab runs meanwhile, and its last answer: a SQLSTATE, or null for success. */
  readonly answer: readonly string[];
  readonly state: string | null;
  readonly read: string;
  readonly rows: readonly unknown[] | string;
}
const CASES: readonly Case[] = [
  {
    name: "CREATE TABLE IF NOT EXISTS",
    setup: [],
    other: TABLE,
    answer: [TABLE.replace("TABLE", "TABLE IF NOT EXISTS")],
    state: null,
    read: "SELECT * FROM t",
    rows: [],
  },
  {
    name: "CREATE TABLE of a table that exists",
    setup: [],
    other: TABLE,
    answer: [TABLE],
    state: "42P07",
    read: "SELECT * FROM t",
    rows: [],
  },
  {
    name: "DROP TABLE IF EXISTS",
    setup: [TABLE],
    other: "DROP TABLE t",
    answer: ["DROP TABLE IF EXISTS t"],
    state: null,
    read: "SELECT * FROM t",
    rows: "42P01",
  },
  {
    name: "INSERT ... ON CONFLICT DO NOTHING",
    setup: [TABLE],
    other: "INSERT INTO t VALUES (1, 1)",
    answer: ["INSERT INTO t VALUES (1, 2) ON CONFLICT DO NOTHING"],
    state: null,
    read: "SELECT v FROM t",
    rows: [[1]],
  },
  {
    name: "a duplicate key",
    setup: [TABLE],
    other: "INSERT INTO t VALUES (1, 1)",
    answer: ["INSERT INTO t VALUES (1, 2)"],
    state: "23505",
    read: "SELECT v FROM t",
    rows: [[1]],
  },
  {
    name: "an UPDATE of no rows",
    setup: [TABLE, "INSERT INTO t VALUES (1, 1)"],
    other: "UPDATE t SET v = 2",
    answer: ["UPDATE t SET v = 3 WHERE v = 1"],
    state: null,
    read: "SELECT v FROM t",
    rows: [[2]],
  },
  {
    name: "a DELETE of no rows",
    setup: [TABLE, "INSERT INTO t VALUES (1, 1)"],
    other: "DELETE FROM t",
    answer: ["DELETE FROM t WHERE id = 1"],
    state: null,
    read: "SELECT v FROM t",
    rows: [],
  },
  {
    name: "a transaction that changes nothing",
    setup: [TABLE],
    other: "INSERT INTO t VALUES (1, 1)",
    answer: ["BEGIN", "UPDATE t SET v = 3 WHERE v = 9", "COMMIT"],
    state: null,
    read: "SELECT v FROM t",
    rows: [[1]],
  },
  {
    name: "a transaction that fails and rolls back",
    setup: [TABLE],
    other: "INSERT INTO t VALUES (1, 1)",
    answer: ["BEGIN", "INSERT INTO t VALUES (1, 2)", "ROLLBACK"],
    state: null,
    read: "SELECT v FROM t",
    rows: [[1]],
  },
];

it.each(CASES)("$name: the next read sees what it rested on", async (test) => {
  const tabs = await twoTabs();
  try {
    for (const sql of test.setup) await tabs.first.query(sql);
    const flush = tabs.hold();
    const other = tabs.first.query(test.other);
    await flush.reached;
    let stored = false;
    const answered = (async () => {
      let state: string | null = null;
      for (const sql of test.answer) state = await tabs.second.query(sql).then(() => null, stateOf);
      const storedAtAnswer = stored;
      const rows = await tabs.second
        .query(test.read)
        .then((result): readonly unknown[] | string => result.rows(), stateOf);
      return { state, storedAtAnswer, rows };
    })();
    // Long enough for a wrong answer and its read to come back before the commit is stored.
    await new Promise((resolve) => setTimeout(resolve, 100));
    stored = true;
    flush.release();
    await other;
    const { state, storedAtAnswer, rows } = await answered;
    expect(rows).toEqual(test.rows);
    expect(state).toBe(test.state);
    // Success says the database is in this state: true only once it is stored. A ROLLBACK says
    // nothing about it.
    if (test.state === null && test.answer.at(-1) !== "ROLLBACK") expect(storedAtAnswer).toBe(true);
  } finally {
    await tabs.close();
  }
});

it.each([
  ["DROP TABLE t", "SELECT * FROM t", ["id", "v"], [[1, 1]]],
  ["ALTER TABLE t ADD COLUMN w INTEGER", "SELECT * FROM t", ["id", "v"], [[1, 1]]],
  ["CREATE TABLE u (id INTEGER PRIMARY KEY)", "SELECT * FROM u", [], "42P01"],
  ["UPDATE t SET v = 2", "SELECT * FROM t", ["id", "v"], [[1, 1]]],
] as const)("%s: a query sees the tables as they were until it is stored", async (...test) => {
  const [other, read, columns, rows] = test;
  const tabs = await twoTabs();
  try {
    for (const sql of [TABLE, "INSERT INTO t VALUES (1, 1)"]) await tabs.first.query(sql);
    const flush = tabs.hold();
    const commit = tabs.first.query(other);
    await flush.reached;
    const answered = tabs.second.query(read).then(
      (result) => ({ columns: result.columns.map(({ name }) => name), rows: result.rows() }),
      (error: unknown) => ({ columns: [], rows: stateOf(error) }),
    );
    // It rests on nothing that is not stored, so it does not wait either.
    const seen = await Promise.race([
      answered,
      new Promise((resolve) => setTimeout(resolve, 5_000, "waited for the commit")),
    ]);
    flush.release();
    await commit;
    expect(seen).toEqual({ columns, rows });
  } finally {
    await tabs.close();
  }
});
