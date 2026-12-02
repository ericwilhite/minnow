/**
 * A committed CREATE TABLE AS answers a re-delivered request with its original result (owner
 * server.ts `#replay`, lower/create.ts `ctasReplaySummary`).
 *
 * Law: owner/protocol.ts ("The owner answers a recorded duplicate from the ledger: a committed
 * write gets `done` with `summary.replayed: true` and the original counts"); PostgreSQL's tags for
 * CREATE TABLE AS (`SELECT n` when the query ran, `CREATE TABLE AS` otherwise). #87 review: the
 * replay of `SELECT 1` answered `STATEMENT 0`, planned again against a catalog where its target
 * now existed.
 */
import { expect, it } from "vitest";
import { setup, until } from "./live-runtime.test-support.js";
import { raw } from "./owner-harness.js";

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
      // A skip writes nothing (no LSN): nothing is recorded, so the duplicate runs again and
      // answers the same. A copy or WITH NO DATA committed: the ledger answers it.
      expect(second, `${entry.sql}: replayed`).toMatchObject({
        summary: {
          replayed: original.lsn !== null,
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
