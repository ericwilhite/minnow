/**
 * Rules an application sees through the client, checked end to end.
 *
 * Law: extensions/live-queries.mdx ("Snapshot lifecycle": an error keeps the rows; `key`,
 * `maxRows`), engine/transactions.mdx ("Idle timeout": a transaction ends when it sits idle), and
 * each call works on the arguments it was given, not on later changes to them.
 */
import { expect, it, vi } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

type Owner = Awaited<ReturnType<typeof publicOwner>>;

/** A client of `owner` that is not connected until `connect()`. */
function client(owner: Owner) {
  const protocol = new ProtocolClient();
  let ready: () => void = () => undefined;
  const db = new MinnowDatabaseClient(protocol, {
    ready: new Promise<void>((resolve) => {
      ready = resolve;
    }),
  });
  const connect = async () => {
    const channel = new MessageChannel();
    owner.server.accept(channel.port2);
    await protocol.connect(channel.port1);
    ready();
  };
  return { db, connect };
}

async function withTabs(
  body: (db: MinnowDatabaseClient, other: MinnowDatabaseClient, owner: Owner) => Promise<void>,
): Promise<void> {
  const owner = await publicOwner();
  const tabs = [client(owner), client(owner)] as const;
  try {
    for (const tab of tabs) await tab.connect();
    const [{ db }, { db: other }] = tabs;
    await db.execute("CREATE TABLE t (id INTEGER, a INTEGER)");
    await db.execute("INSERT INTO t VALUES (1, 1), (2, 2)");
    await body(db, other, owner);
  } finally {
    for (const { db } of tabs) await db.close();
    await owner.close();
  }
}

it.each([
  {
    rule: "a repeated key",
    options: { key: "id" },
    breaks: "INSERT INTO t VALUES (1, 3)",
    mends: "UPDATE t SET id = 3 WHERE a = 3",
    after: [1, 2, 3],
  },
  {
    rule: "a NULL key",
    options: { key: "id" },
    breaks: "INSERT INTO t VALUES (NULL, 3)",
    mends: "DELETE FROM t WHERE id IS NULL",
    after: [1, 2],
  },
  {
    rule: "more rows than maxRows",
    options: { maxRows: 2 },
    breaks: "INSERT INTO t VALUES (3, 3)",
    mends: "DELETE FROM t WHERE id = 1",
    after: [2, 3],
  },
  {
    rule: "a dropped table",
    options: {},
    breaks: "DROP TABLE t",
    mends: "CREATE TABLE t AS SELECT 7 AS id, 7 AS a",
    after: [7],
  },
] as const)(
  "a live query with $rule keeps its rows beside the error, then recovers",
  async ({ options, breaks, mends, after }) => {
    await withTabs(async (db, other) => {
      const store = db.liveQuery<{ id: number; a: number }>(
        "SELECT id, a FROM t ORDER BY a",
        [],
        options,
      );
      store.subscribe(() => undefined);
      const ids = async (status: string, expected: readonly number[]) =>
        vi.waitFor(() => {
          const now = store.getSnapshot();
          expect(now.status).toBe(status);
          expect(now.rows.map(({ id }) => id)).toEqual(expected);
        });
      await ids("ready", [1, 2]);
      await other.execute(breaks);
      await ids("error", [1, 2]);
      await other.execute(mends);
      await ids("ready", after);
      await store.close();
    });
  },
);

it("a jump of the device clock ends no transaction, cursor or live query", async () => {
  await withTabs(async (db, other) => {
    const real = Date.now.bind(Date);
    let jump = 0;
    const clock = vi.spyOn(Date, "now").mockImplementation(() => real() + jump);
    const day = 86_400_000;
    try {
      const store = other.liveQuery<{ n: number }>("SELECT count(*) AS n FROM t");
      store.subscribe(() => undefined);
      let rows = 2;
      for (const by of [day, -3 * day, day / 2]) {
        await db.transaction(async (tx) => {
          await tx.execute("INSERT INTO t VALUES (9, 9)");
          jump += by;
          const cursor = tx.cursor("SELECT id FROM generate_series(1, 5000) AS g (id)");
          let read = 0;
          for await (const batch of cursor) {
            read += batch.rowCount;
            jump += by;
          }
          expect(read).toBe(5_000);
          await tx.execute("INSERT INTO t VALUES (10, 10)");
        });
        rows += 2;
        await vi.waitFor(() => {
          expect(store.getSnapshot()).toMatchObject({ status: "ready", rows: [{ n: rows }] });
        });
      }
      await store.close();
    } finally {
      clock.mockRestore();
    }
  });
});

it("a call made before the connection uses the arguments as they were", async () => {
  await withTabs(async (db, _other, owner) => {
    const early = client(owner);
    const params = [1];
    const date = new Date("2025-01-01T00:00:00Z");
    const rows = [{ id: 20, a: 20 }];
    const read = early.db.query("SELECT a FROM t WHERE id = $1", params);
    const dated = early.db.query("SELECT CAST($1 AS timestamptz) = '2025-01-01Z' AS same", [date]);
    const written = early.db.insert("t", rows);
    const cursor = early.db.cursor<{ a: number }>("SELECT a FROM t WHERE id = $1", params);
    const store = early.db.liveQuery<{ a: number }>("SELECT a FROM t WHERE id = $1", params);
    store.subscribe(() => undefined);
    params[0] = 2;
    date.setTime(0);
    rows[0] = { id: 21, a: 21 };
    rows.push({ id: 22, a: 22 });
    await early.connect();
    expect((await read).rows()).toEqual([{ a: 1 }]);
    expect((await dated).rows()).toEqual([{ same: true }]);
    await written;
    for await (const batch of cursor) expect(batch.rows()).toEqual([{ a: 1 }]);
    expect((await db.query("SELECT id FROM t WHERE id >= 20")).rows()).toEqual([{ id: 20 }]);
    await vi.waitFor(() => {
      expect(store.getSnapshot()).toMatchObject({ status: "ready", rows: [{ a: 1 }] });
    });
    await early.db.close();
  });
});

it("a value that cannot be sent fails its own call only", async () => {
  await withTabs(async (db) => {
    const beside = db.query("SELECT count(*) AS n FROM t");
    await expect(db.query("SELECT $1", [(() => 1) as never])).rejects.toMatchObject({
      name: "DataCloneError",
    });
    expect((await beside).rows()).toEqual([{ n: 2 }]);
    await db.execute("INSERT INTO t VALUES (3, 3)");
    expect((await db.query("SELECT count(*) AS n FROM t")).rows()).toEqual([{ n: 3 }]);
  });
});

it("tabs that migrate a new database at once all succeed", async () => {
  await withTabs(async (db, other) => {
    const wanted = schema([
      table("orders", { id: column.integer().unique(), note: column.text().nullable() }),
      table("lines", { id: column.integer().unique() }),
    ]);
    await Promise.all([db.migrate(wanted), other.migrate(wanted), db.migrate(wanted)]);
    await other.insert("orders", [{ id: 1, note: null }]);
    expect((await db.query("SELECT * FROM orders")).rows()).toEqual([{ id: 1, note: null }]);
  });
});

it("close() ends a transaction waiting for its turn, whatever the other tab does", async () => {
  await withTabs(async (db, other) => {
    let finish: () => void = () => undefined;
    const held = new Promise<void>((resolve) => {
      finish = resolve;
    });
    let open: Promise<void> | undefined;
    await new Promise<void>((begun) => {
      open = db.transaction(async (tx) => {
        await tx.execute("INSERT INTO t VALUES (3, 3)");
        begun();
        await held;
      });
    });
    try {
      const body = vi.fn(async () => Promise.resolve());
      const waiting = expect(other.transaction(body)).rejects.toMatchObject({
        code: "MINNOW_CLIENT_CLOSED",
      });
      // Answered, so the BEGIN issued before it has reached the owner.
      await other.query("SELECT 1");
      const closed = vi.fn();
      void other.close().then(closed);
      await vi.waitFor(() => {
        expect(closed).toHaveBeenCalled();
      }, 2_000);
      await waiting;
      expect(body).not.toHaveBeenCalled();
    } finally {
      finish();
    }
    await open;
    expect((await db.query("SELECT count(*) AS n FROM t")).rows()).toEqual([{ n: 3 }]);
  });
});
