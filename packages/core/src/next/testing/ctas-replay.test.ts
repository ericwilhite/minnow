/**
 * A committed CREATE TABLE AS answers a re-delivered request with its original result (owner
 * server.ts `#replay`, lower/create.ts `replaySummary`).
 *
 * Law: owner/protocol.ts ("The owner answers a recorded duplicate from the ledger: a committed
 * write gets `done` with `summary.replayed: true` and the original counts"); PostgreSQL's tags for
 * CREATE TABLE AS (`SELECT n` when the query ran, `CREATE TABLE AS` otherwise). #87 review: the
 * replay of `SELECT 1` answered `STATEMENT 0`, planned again against a catalog where its target
 * now existed. #87 r2 ruling: a skipped IF NOT EXISTS is recorded too (its commit writes a frame
 * carrying only the request), so a resend replays the skip instead of running again: run again
 * after its target was dropped, it would create the table, an effect the original never had.
 */
import { expect, it } from "vitest";
import { setup, until } from "./live-runtime.test-support.js";
import { raw } from "./owner-harness.js";
import { mutationOwner } from "./mutation-owner.test-support.js";
import { CommittedWithoutResultError } from "../owner/errors.js";

const CASES = [
  { sql: "CREATE TABLE one_row AS SELECT 1 AS i", command: "SELECT", rowCount: 1, rows: 1 },
  {
    sql: "CREATE TABLE none AS SELECT 1 AS i WHERE false",
    command: "SELECT",
    rowCount: 0,
    rows: 0,
  },
  {
    sql: "CREATE TABLE no_data AS SELECT 1 AS i WITH NO DATA",
    command: "CREATE TABLE AS",
    rowCount: null,
    rows: 0,
  },
  {
    sql: "CREATE TABLE IF NOT EXISTS existing AS SELECT 2 AS i",
    command: "CREATE TABLE AS",
    rowCount: null,
    rows: 1,
  },
] as const;

it("a replayed CREATE TABLE AS answers its original result", async () => {
  const db = await setup();
  try {
    await db.client.query("CREATE TABLE existing (i INT)");
    await db.client.query("INSERT INTO existing VALUES (7)");
    const c = raw(db.server);
    let seq = 0;
    for (const entry of CASES) {
      seq += 1;
      const request = c.statement(seq, entry.sql);
      c.deliver(request);
      const first = await c.reply(seq);
      expect(first, entry.sql).toMatchObject({
        t: "done",
        summary: { command: entry.command, rowCount: entry.rowCount },
      });
      c.deliver({ ...request, retry: true });
      const at = seq;
      await until(
        () =>
          c.replies.filter(
            (message) => message.t === "done" && "seq" in message && message.seq === at,
          ).length === 2,
      );
      const second = c.replies.filter(
        (message) => message.t === "done" && "seq" in message && message.seq === at,
      )[1];
      const original = (first as { summary: { lsn: number | null } }).summary;
      // Every form is recorded (a skip by its request alone): the ledger answers the duplicate.
      expect(original.lsn, `${entry.sql}: recorded`).not.toBeNull();
      expect(second, `${entry.sql}: replayed`).toMatchObject({
        summary: {
          replayed: true,
          command: entry.command,
          rowCount: entry.rowCount,
          lsn: original.lsn,
        },
      });
      const table = /TABLE (?:IF NOT EXISTS )?(\w+)/u.exec(entry.sql)?.[1] ?? "";
      expect(
        (await db.client.query(`SELECT * FROM ${table}`)).rows().length,
        "rows stored once",
      ).toBe(entry.rows);
    }
  } finally {
    await db.close();
  }
});

for (const restart of [false, true])
  it(`a resent IF NOT EXISTS skip answers the skip after its target is dropped${restart ? ", across an owner change" : ""}`, async () => {
    const db = await setup();
    try {
      await db.client.query("CREATE TABLE kept (i INT)");
      const sql = "CREATE TABLE IF NOT EXISTS kept AS SELECT 2 AS i";
      let c = raw(db.server);
      const request = c.statement(1, sql);
      c.deliver(request);
      const first = await c.reply(1);
      expect(first).toMatchObject({
        t: "done",
        summary: { command: "CREATE TABLE AS", rowCount: null, replayed: false },
      });
      await db.client.query("DROP TABLE kept");
      if (restart) {
        await db.changeOwner();
        c = raw(db.server);
      }
      c.deliver({ ...request, retry: true });
      await until(
        () =>
          c.replies.filter(
            (message) => message.t === "done" && "seq" in message && message.seq === 1,
          ).length === (restart ? 1 : 2),
      );
      const resent = c.replies.filter(
        (message) => message.t === "done" && "seq" in message && message.seq === 1,
      )[restart ? 0 : 1];
      expect(resent, "the original answer").toMatchObject({
        summary: {
          command: "CREATE TABLE AS",
          rowCount: null,
          replayed: true,
          lsn: (first as { summary: { lsn: number | null } }).summary.lsn,
        },
      });
      await expect(
        db.client.query("SELECT * FROM kept"),
        "no table was created",
      ).rejects.toMatchObject({ sqlState: "42P01" });
    } finally {
      await db.close();
    }
  });

/** The `done` or `error` replies to `seq`, in order. */
function answers(c: ReturnType<typeof raw>, seq: number) {
  return c.replies.filter(
    (message) =>
      (message.t === "done" || message.t === "error") && "seq" in message && message.seq === seq,
  );
}

it("a resend of a request refused during analysis is refused again, after the schema changed", async () => {
  // #87 r2 review: refused with 42703, then `i` was added: the resend ran and committed the copy.
  const db = await setup();
  try {
    await db.client.query("CREATE TABLE src (v INT)");
    await db.client.query("INSERT INTO src VALUES (0)");
    const c = raw(db.server);
    const request = c.statement(1, "CREATE TABLE x AS SELECT i FROM src");
    c.deliver(request);
    const first = await c.reply(1);
    expect(first.t).toBe("error");
    expect(JSON.stringify(first), "refused with 42703").toContain("42703");
    await db.client.query("ALTER TABLE src ADD COLUMN i INT DEFAULT 7");
    c.deliver({ ...request, retry: true });
    await until(() => answers(c, 1).length === 2);
    expect(answers(c, 1)[1], "the original refusal").toMatchObject({ t: "error" });
    await expect(db.client.query("SELECT * FROM x"), "no copy").rejects.toMatchObject({
      sqlState: "42P01",
    });
  } finally {
    await db.close();
  }
});

it("a resent copy run from a prepared handle replays its original tag", async () => {
  const db = await setup();
  try {
    const c = raw(db.server);
    const prepare = {
      ...c.statement(1, ""),
      t: "prepare",
      id: 1,
      text: "CREATE TABLE x AS SELECT 7 AS i",
    };
    c.deliver(prepare);
    expect(await c.reply(1)).toMatchObject({ t: "prepared" });
    const run = c.statement(2, null as unknown as string, [], { prepared: 1, text: null });
    c.deliver(run);
    const first = await c.reply(2);
    expect(first).toMatchObject({ t: "done", summary: { command: "SELECT", rowCount: 1 } });
    c.deliver({ ...run, retry: true });
    await until(() => answers(c, 2).length === 2);
    expect(answers(c, 2)[1], "the original answer").toMatchObject({
      summary: {
        command: "SELECT",
        rowCount: 1,
        replayed: true,
        lsn: (first as { summary: { lsn: number | null } }).summary.lsn,
      },
    });
    expect((await db.client.query("SELECT * FROM x")).rows(), "one copy").toEqual([[7]]);
  } finally {
    await db.close();
  }
});

for (const [sql, command, rowCount] of [
  ["CREATE TABLE x AS SELECT 7 AS i", "SELECT", 1],
  ["CREATE TABLE IF NOT EXISTS t AS SELECT 7 AS i", "CREATE TABLE AS", null],
] as const)
  it(`a prepared ${command} whose answer was lost replays it after a reconnect`, async () => {
    // #87 r4 review: the client resends by handle to a new connection, where the handle does not
    // exist; with no text the replay answered `STATEMENT n`. The resend carries the handle's SQL,
    // the fallback the protocol defines (protocol.ts `StatementRequest.text`).
    const f = await mutationOwner("direct", 0);
    try {
      await f.connect();
      const { id } = await f.client.prepare(sql);
      const done = () => f.packets.filter((m) => m.t === "done").length;
      const before = done();
      f.drop((m) => m.t === "done" || m.t === "error");
      const pending = f.client.execute(id);
      await until(() => done() > before); // It committed; only its answer was lost.
      const target = command === "SELECT" ? "x" : "t";
      await f.core.execute(`DROP TABLE ${target}`);
      f.drop(null);
      await f.reconnect();
      expect((await pending).summary, "the original answer").toMatchObject({
        command,
        rowCount,
        replayed: true,
      });
      expect(f.core.harness.path.catalog.tableByName(target), "no new effect").toBeUndefined();
    } finally {
      await f.close();
    }
  });

it("a copy resent inside its transaction replays its own count", async () => {
  const db = await setup();
  try {
    const c = raw(db.server);
    c.deliver(c.statement(1, "BEGIN", [], { session: 1 }));
    expect(await c.reply(1)).toMatchObject({ t: "done" });
    const copy = c.statement(2, "CREATE TABLE x AS SELECT 7 AS i", [], { session: 1 });
    c.deliver(copy);
    expect(await c.reply(2)).toMatchObject({
      t: "done",
      summary: { command: "SELECT", rowCount: 1 },
    });
    c.deliver({ ...copy, retry: true });
    await until(() => answers(c, 2).length === 2);
    expect(answers(c, 2)[1], "the original answer").toMatchObject({
      summary: { command: "SELECT", rowCount: 1, replayed: true },
    });
    c.deliver(c.statement(3, "COMMIT", [], { session: 1 }));
    expect(await c.reply(3)).toMatchObject({ t: "done" });
    expect((await db.client.query("SELECT * FROM x")).rows(), "one copy").toEqual([[7]]);
  } finally {
    await db.close();
  }
});

for (const [sql, answer] of [
  ["SHOW max_identifier_length", "rows lost"],
  ["INSERT INTO t VALUES (2) RETURNING i", "rows lost"],
  ["INSERT INTO t VALUES (3)", "tag"],
  ["SET application_name TO 'x'", "tag"],
  // A query is not recorded: its duplicate runs again.
  ["SELECT 7 AS i", "run again"],
] as const)
  it(`a duplicate of ${sql} inside its transaction: ${answer}`, async () => {
    // #87 r7 review: a SHOW (a utility statement that returns one row) delivered again inside its
    // transaction replayed `SHOW 0` with no rows. Law: the changelog, "one that returns rows ...
    // gets an error that says its rows were lost ... never an empty result".
    const db = await setup();
    try {
      await db.client.query("CREATE TABLE t (i INT)");
      const c = raw(db.server);
      c.deliver(c.statement(1, "BEGIN", [], { session: 1 }));
      expect(await c.reply(1)).toMatchObject({ t: "done" });
      const request = c.statement(2, sql, [], { session: 1 });
      c.deliver(request);
      expect(await c.reply(2), "the original").toMatchObject({ t: "done" });
      c.deliver({ ...request, retry: true });
      await until(() => answers(c, 2).length === 2);
      const duplicate = answers(c, 2)[1];
      if (answer === "rows lost")
        expect(duplicate, "unknown rows are not none").toMatchObject({
          t: "error",
          error: { name: "CommittedWithoutResultError" },
        });
      else
        expect(duplicate).toMatchObject({
          t: "done",
          summary: { replayed: answer === "tag" },
        });
      c.deliver(c.statement(3, "ROLLBACK", [], { session: 1 }));
      expect(await c.reply(3)).toMatchObject({ t: "done" });
    } finally {
      await db.close();
    }
  });

for (const [label, sql, answer] of [
  ["copy", "CREATE TABLE x AS SELECT 7 AS i", { command: "SELECT", rowCount: 1, replayed: true }],
  ["skip", "CREATE TABLE IF NOT EXISTS t AS SELECT 7 AS i", { command: "CREATE TABLE AS" }],
  ["insert", "INSERT INTO t VALUES (9, 1)", { command: "INSERT", rowCount: 1, replayed: true }],
  ["insert returning", "INSERT INTO t VALUES (9, 1) RETURNING id", null],
] as const)
  it(`a prepared ${label} whose answer was lost, its handle closed, replays it after a reconnect`, async () => {
    // #87 r5 review: the resend carried the handle's SQL only while the client kept the handle,
    // so after unprepare it replayed `STATEMENT n`, and an INSERT ... RETURNING replayed zero
    // rows. A request keeps its handle's SQL and types until it settles.
    const f = await mutationOwner("direct", 0);
    try {
      await f.connect();
      const { id } = await f.client.prepare(sql);
      const done = () => f.packets.filter((m) => m.t === "done").length;
      const before = done();
      f.drop((m) => m.t === "done" || m.t === "error");
      const pending = f.client.execute(id).then(
        (result) => result.summary as unknown,
        (error: unknown) => error,
      );
      await until(() => done() > before); // It committed; only its answer was lost.
      f.client.unprepare(id);
      f.drop(null);
      await f.reconnect();
      const result = await pending;
      if (answer === null)
        expect(result, "unknown rows are not none").toBeInstanceOf(CommittedWithoutResultError);
      else expect(result, "the original answer").toMatchObject({ ...answer, replayed: true });
      expect(f.client.retainedPreparedCount, "released once it settled").toBe(0);
    } finally {
      await f.close();
    }
  });

for (const [label, sql, after, answer] of [
  ["CREATE TABLE", "CREATE TABLE x (i int)", null, { command: "CREATE TABLE" }],
  ["CREATE INDEX", "CREATE INDEX u_i ON u (i)", null, { command: "CREATE INDEX" }],
  [
    "INSERT, its column renamed since",
    "INSERT INTO u (i) VALUES (9)",
    "ALTER TABLE u RENAME COLUMN i TO j",
    { command: "INSERT", rowCount: 1 },
  ],
  [
    "UPDATE, its column renamed since",
    "UPDATE u SET i = 2",
    "ALTER TABLE u RENAME COLUMN i TO j",
    { command: "UPDATE" },
  ],
  [
    "INSERT ... RETURNING, its column renamed since",
    "INSERT INTO u (i) VALUES (9) RETURNING i",
    "ALTER TABLE u RENAME COLUMN i TO j",
    null,
  ],
] as const)
  for (const via of ["prepared", "text"] as const)
    it(`a ${via} ${label} whose answer was lost replays from its statement, not a plan of it`, async () => {
      // #87 r6 review: a replay with no plan (its target exists now, or a column it named is
      // gone) answered "its returned rows were lost" whenever the request asked for rows, which
      // ProtocolClient.execute always does: a committed CREATE TABLE, CREATE INDEX, INSERT or
      // UPDATE was reported as an error, and a retried CREATE TABLE met 42P07. Whether rows were
      // returned comes from the statement (a query, or RETURNING); a text INSERT ... RETURNING
      // replayed zero rows (on main too), never a fabricated result now.
      const f = await mutationOwner("direct", 0);
      try {
        await f.core.execute("CREATE TABLE u (i INT)");
        await f.core.execute("INSERT INTO u VALUES (1)");
        await f.connect();
        const { id } = via === "prepared" ? await f.client.prepare(sql) : { id: null };
        const done = () => f.packets.filter((m) => m.t === "done").length;
        const before = done();
        f.drop((m) => m.t === "done" || m.t === "error");
        const pending = (id === null ? f.client.query(sql) : f.client.execute(id)).then(
          (result) => result.summary as unknown,
          (error: unknown) => error,
        );
        await until(() => done() > before); // It committed; only its answer was lost.
        if (after !== null) await f.core.execute(after);
        f.drop(null);
        await f.reconnect();
        const result = await pending;
        if (answer === null)
          expect(result, "unknown rows are not none").toBeInstanceOf(CommittedWithoutResultError);
        else expect(result, "the original tag").toMatchObject({ ...answer, replayed: true });
      } finally {
        await f.close();
      }
    });

it("a duplicate SHOW that can no longer be planned answers that its rows were lost", async () => {
  // #87 r8 review P3: a duplicate that does not plan is answered from its text (lower/create.ts
  // `replaySummary`), which did not count SHOW as returning rows: it answered `SHOW 0` with no
  // columns. Reached by a client that reuses a prepared id: id 7 is a SHOW, run by handle with its
  // text inside a transaction; then id 7 is prepared again as another statement, so the resent
  // SHOW no longer matches its handle and is not planned. Law: the changelog, "one that returns
  // rows ... gets an error that says its rows were lost ... never an empty result".
  const db = await setup();
  try {
    const c = raw(db.server);
    c.deliver({ ...c.statement(1, ""), t: "prepare", id: 7, text: "SHOW max_identifier_length" });
    expect(await c.reply(1)).toMatchObject({ t: "prepared" });
    c.deliver(c.statement(2, "BEGIN", [], { session: 1 }));
    expect(await c.reply(2)).toMatchObject({ t: "done" });
    const show = c.statement(3, "SHOW max_identifier_length", [], { session: 1, prepared: 7 });
    c.deliver(show);
    expect(await c.reply(3), "the original").toMatchObject({ t: "done" });
    c.deliver({ t: "unprepare", id: 7 });
    c.deliver({ ...c.statement(4, ""), t: "prepare", id: 7, text: "SELECT 1" });
    expect(await c.reply(4)).toMatchObject({ t: "prepared" });
    c.deliver({ ...show, retry: true });
    await until(() => answers(c, 3).length === 2);
    expect(answers(c, 3)[1], "unknown rows are not none").toMatchObject({
      t: "error",
      error: { name: "CommittedWithoutResultError" },
    });
    c.deliver(c.statement(5, "ROLLBACK", [], { session: 1 }));
    expect(await c.reply(5)).toMatchObject({ t: "done" });
  } finally {
    await db.close();
  }
});

it("a resend by a handle the owner no longer has, without its SQL, never answers with no rows", async () => {
  // #87 r5 review: with no text and no handle there is no plan; a recorded request that asked
  // for rows is answered CommittedWithoutResult, never a fabricated empty result.
  const db = await setup();
  try {
    await db.client.query("CREATE TABLE t1 (i int)");
    const c = raw(db.server);
    c.deliver({ ...c.statement(1, ""), t: "prepare", id: 1, text: "INSERT INTO t1 VALUES (7)" });
    expect(await c.reply(1)).toMatchObject({ t: "prepared" });
    const run = c.statement(2, null as unknown as string, [], { prepared: 1, text: null });
    c.deliver(run);
    expect(await c.reply(2)).toMatchObject({ t: "done", summary: { command: "INSERT" } });
    c.deliver({ t: "unprepare", id: 1 });
    c.deliver({ ...run, retry: true });
    await until(() => answers(c, 2).length === 2);
    expect(answers(c, 2)[1]).toMatchObject({
      t: "error",
      error: { name: "CommittedWithoutResultError" },
    });
    expect((await db.client.query("SELECT * FROM t1")).rows(), "one insert").toEqual([[7]]);
  } finally {
    await db.close();
  }
});

it("a failed Prepare leaves nothing in the client", async () => {
  // #87 r5 review: the client kept the SQL of every Prepare it sent, and a failed one gives the
  // caller no id to release.
  const f = await mutationOwner("direct", 0);
  try {
    await f.connect();
    for (let n = 0; n < 32; n++)
      await expect(f.client.prepare(`SELECT * FROM missing_${String(n)}`)).rejects.toMatchObject({
        sqlState: "42P01",
      });
    expect(f.client.retainedPreparedCount).toBe(0);
    const { id } = await f.client.prepare("SELECT 1");
    expect(f.client.retainedPreparedCount).toBe(1);
    f.client.unprepare(id);
    expect(f.client.retainedPreparedCount).toBe(0);
  } finally {
    await f.close();
  }
});
