/**
 * A key changes on one connection while another adds a child that names the old key.
 *
 * Law: docs, sql/dml.mdx ("Rekeying offline records"): the child rows follow in the same statement. A
 * child committed before the UPDATE takes its turn is one of them, however long its transaction was
 * open; no child row that was there is left with the old key.
 *
 * Generated: nothing. Every pair of a reference and an order runs.
 * Limits: what a child added after the UPDATE gets is what the engine does without key forwarding
 * (`AFTER`): dml.mdx says it for a NOT ENFORCED key. With forwarding it is the new key for both.
 */
import { expect, it } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

/** The reference of a child that is added with the old key after the UPDATE, or its refusal. */
const AFTER = { enforced: "23503", loose: "tmp" };

const stateOf = (work: Promise<unknown>): Promise<string | null> =>
  work.then(
    () => null,
    (error: unknown) => (error as { readonly sqlState?: string }).sqlState ?? String(error),
  );

it.each(
  [
    { mode: "", after: AFTER.enforced },
    { mode: "ON UPDATE CASCADE", after: AFTER.enforced },
    { mode: "NOT ENFORCED", after: AFTER.loose },
  ].flatMap((key) =>
    ["the child first", "the key first", "the key first, undone", "one after the other"].flatMap(
      (order) => [false, true].map((trigger) => ({ ...key, order, trigger })),
    ),
  ),
)(
  "a child added on a second connection, $mode, $order, a trigger: $trigger",
  async ({ mode, after, order, trigger }) => {
    const owner = await publicOwner();
    const channel = new MessageChannel();
    const other = new ProtocolClient();
    owner.server.accept(channel.port2);
    await other.connect(channel.port1);
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const second = new MinnowDatabaseClient(other, { ready: Promise.resolve() });
    try {
      for (const sql of [
        "CREATE TABLE p (id TEXT PRIMARY KEY)",
        `CREATE TABLE c (id INT PRIMARY KEY, r TEXT REFERENCES p (id) ${mode})`,
        "CREATE TABLE log (id INT PRIMARY KEY)",
        ...(trigger
          ? [
              "CREATE TRIGGER t AFTER UPDATE ON c FOR EACH ROW BEGIN INSERT INTO log VALUES (NEW.id); END",
            ]
          : []),
        "INSERT INTO p VALUES ('tmp')",
        "INSERT INTO c VALUES (1, 'tmp')",
      ])
        await db.execute(sql);
      const change = "UPDATE p SET id = 'srv' WHERE id = 'tmp'";
      const add = "INSERT INTO c VALUES (2, 'tmp')";
      const undone = order.endsWith("undone");
      let added: string | null;
      if (order === "one after the other") {
        await db.execute(change);
        added = await stateOf(second.execute(add));
      } else {
        const childFirst = order === "the child first";
        // The second statement is sent while the first one's transaction is open, and waits for it.
        let waiting: Promise<string | null> = Promise.resolve(null);
        const open = await stateOf(
          db.transaction(async (tx) => {
            await tx.execute(childFirst ? add : change);
            waiting = stateOf(second.execute(childFirst ? change : add));
            await new Promise((resolve) => setTimeout(resolve, 20));
            if (undone) throw Object.assign(new Error("undone"), { sqlState: "undone" });
          }),
        );
        expect(open).toBe(undone ? "undone" : null);
        const waited = await waiting;
        added = childFirst ? open : waited;
        if (childFirst) expect(waited).toBeNull();
      }
      const late = !undone && order !== "the child first";
      const isRefused = late && after === AFTER.enforced;
      expect(added).toBe(isRefused ? after : null);
      const now = undone ? "tmp" : "srv";
      for (const reader of [db, second]) {
        expect((await reader.query("SELECT id, r FROM c ORDER BY id")).tuples()).toEqual([
          [1, now],
          ...(isRefused ? [] : [[2, late ? after : now]]),
        ]);
        expect((await reader.query("SELECT count(*)::int FROM log")).tuples()).toEqual([
          [!trigger || undone ? 0 : late ? 1 : 2],
        ]);
      }
      expect((await db.checkIntegrity()).ok).toBe(true);
    } finally {
      other.close();
      channel.port1.close();
      channel.port2.close();
      await owner.close();
    }
  },
);
