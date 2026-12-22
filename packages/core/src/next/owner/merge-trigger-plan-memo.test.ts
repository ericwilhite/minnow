/** A MERGE lowers each trigger body once per statement, not once per fired row (compose.ts). */
import { describe, expect, it, vi } from "vitest";
import type { Lowerer } from "../lower/lowerer.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { ProtocolClient } from "./client.js";
import { MinnowDatabaseClient } from "./database-client.js";
import { openOwner } from "./native-boot.js";

describe("MERGE trigger bodies", () => {
  it("lowers each body once per statement and fires it for every row, in order", async () => {
    const owner = await openOwner({ backend: new MemoryBackend() });
    const channel = new MessageChannel();
    const protocol = new ProtocolClient();
    owner.accept(channel.port2);
    await protocol.connect(channel.port1);
    const db = new MinnowDatabaseClient(protocol, {
      ready: Promise.resolve(),
      status: () => "ready",
      close: async () => {
        await owner.close();
        channel.port1.close();
        channel.port2.close();
      },
    });
    try {
      await db.execute("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)");
      await db.execute("CREATE TABLE audit_log (seq INTEGER, tag TEXT, a INTEGER, b INTEGER)");
      await db.execute("CREATE SEQUENCE audit_seq");
      await db.execute("INSERT INTO accounts SELECT i, i FROM generate_series(1, 50) g(i)");
      await db.execute(
        `CREATE TRIGGER t_bi BEFORE INSERT ON accounts FOR EACH ROW BEGIN
          INSERT INTO audit_log VALUES (nextval('audit_seq'), 'bi', NEW.id, NEW.balance);
        END`,
      );
      await db.execute(
        `CREATE TRIGGER t_au AFTER UPDATE ON accounts FOR EACH ROW BEGIN
          INSERT INTO audit_log VALUES (nextval('audit_seq'), 'au', OLD.balance, NEW.balance);
        END`,
      );
      const planner = (owner.engine as unknown as { options: { planner: Lowerer } }).options
        .planner;
      const lower = vi.spyOn(planner, "lower");
      await db.execute(`
        MERGE INTO accounts a
        USING (SELECT i AS id, i * 10 AS balance FROM generate_series(1, 100) g(i)) s
        ON a.id = s.id
        WHEN MATCHED THEN UPDATE SET balance = s.balance
        WHEN NOT MATCHED THEN INSERT (id, balance) VALUES (s.id, s.balance)
      `);
      const bodies = lower.mock.calls.filter(([text]) => text.includes("audit_log"));
      lower.mockRestore();
      // One lowering per body (two bodies), where every fired row used to lower its own.
      expect(bodies).toHaveLength(2);

      const counts = await db.query<{ tag: string; n: bigint }>(
        "SELECT tag, count(*) AS n FROM audit_log GROUP BY tag ORDER BY tag",
      );
      expect(counts.rows().map((r) => [r.tag, Number(r.n)])).toEqual([
        ["au", 50],
        ["bi", 50],
      ]);
      // Each row's values reached its own firing: the plan is shared, the parameters are not.
      const updates = await db.query<{ a: number; b: number }>(
        "SELECT a, b FROM audit_log WHERE tag = 'au' ORDER BY a",
      );
      expect(updates.rows()).toEqual(
        Array.from({ length: 50 }, (_, i) => ({ a: i + 1, b: (i + 1) * 10 })),
      );
      const inserts = await db.query<{ a: number; b: number }>(
        "SELECT a, b FROM audit_log WHERE tag = 'bi' ORDER BY a",
      );
      expect(inserts.rows()).toEqual(
        Array.from({ length: 50 }, (_, i) => ({ a: i + 51, b: (i + 51) * 10 })),
      );
      const seqs = await db.query<{ n: bigint; d: bigint }>(
        "SELECT count(*) AS n, count(DISTINCT seq) AS d FROM audit_log",
      );
      expect(seqs.rows().map((r) => [Number(r.n), Number(r.d)])).toEqual([[100, 100]]);
    } finally {
      await db.close();
    }
  });
});
