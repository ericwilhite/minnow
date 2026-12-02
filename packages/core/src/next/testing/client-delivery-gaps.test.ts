/**
 * Client request delivery. A prepared handle's release follows the requests issued before it that
 * use the handle (#84 round 7 review, P2: posted at once, it overtook an execution, which failed
 * with "Prepared statement 1 does not exist"). Law: next/README.md (a client's statements are a
 * sequence, delivered in issue order).
 *
 * Two gaps main has too are pinned for the follow-up (#84b: the owner enforces each client's
 * sequence, so the transport and reconnects cannot reorder or replay what the client cancelled).
 * Each is `it.fails`: it fails at its law today, and turns red here when #84b closes it.
 * - An INSERT cancelled before a replacement connection's welcome still commits there (47 of 48
 *   on native MessagePorts).
 * - A request issued while an earlier numbered request binds its options reaches the owner first:
 *   the port receives [2, 1] and the row stores 21, where issue order gives 12.
 */
import { expect, it } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

it("releasing a prepared handle follows an execution issued before it", async () => {
  const owner = await publicOwner(),
    client = new ProtocolClient(),
    channel = new MessageChannel();
  const wire: string[] = [];
  channel.port2.addEventListener("message", (event: MessageEvent) => {
    const data = event.data as { t: string; prepared?: number | null };
    if (data.t === "unprepare") wire.push("release");
    else if (data.t === "statement") wire.push(data.prepared == null ? "outer" : "execute");
  });
  try {
    await owner.client.query("CREATE TABLE t(v int)");
    owner.server.accept(channel.port2);
    await client.connect(channel.port1);
    const statement = await client.prepare("INSERT INTO t VALUES (7)");
    const state: { executed: Promise<string> | null } = { executed: null };
    const params: number[] = [1];
    Object.defineProperty(params, 0, {
      get() {
        state.executed = client.execute(statement.id).then(
          (result) => result.summary.command,
          (error: unknown) => (error as Error).message,
        );
        client.unprepare(statement.id);
        return 1;
      },
    });
    await client.query("SELECT $1::int", params);
    expect(await state.executed, "the execution issued first").toBe("INSERT");
    expect((await owner.client.query("SELECT v FROM t")).rows()).toEqual([[7]]);
    expect(wire.indexOf("execute"), "on the wire before the release").toBeLessThan(
      wire.indexOf("release"),
    );
  } finally {
    client.close();
    channel.port2.close();
    await owner.close();
  }
});

it.fails(
  "#84b: an INSERT cancelled before a replacement's welcome never commits there",
  async () => {
    const owner = await publicOwner();
    try {
      await owner.client.query("CREATE TABLE t(id int PRIMARY KEY)");
      const cycle = async (id: number): Promise<unknown> => {
        const a = new MessageChannel(),
          b = new MessageChannel(),
          client = new ProtocolClient();
        const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
        try {
          owner.server.accept(a.port2);
          await client.connect(a.port1);
          a.port2.close();
          await new Promise<void>((resolve) => setImmediate(resolve));
          const stop = new AbortController();
          const work = db.execute("INSERT INTO t VALUES ($1)", [id], { signal: stop.signal }).then(
            () => "committed",
            (error: unknown) => error,
          );
          const next = client.reconnect(b.port1);
          stop.abort("cancelled");
          owner.server.accept(b.port2);
          await next;
          return await work;
        } finally {
          client.close();
          a.port2.close();
          b.port2.close();
        }
      };
      const outcomes: unknown[] = [];
      for (let id = 1; id <= 48; id++) outcomes.push(await cycle(id));
      expect((await owner.client.query("SELECT id FROM t")).rows(), "rows committed").toEqual([]);
      expect(outcomes.filter((outcome) => outcome === "cancelled")).toHaveLength(48);
    } finally {
      await owner.close();
    }
  },
);

it.fails(
  "#84b: a request issued while an earlier one binds its options reaches the owner after it",
  async () => {
    const owner = await publicOwner(),
      client = new ProtocolClient(),
      channel = new MessageChannel();
    const seqs: number[] = [];
    channel.port2.addEventListener("message", (event: MessageEvent) => {
      const data = event.data as { t: string; seq: number };
      if (data.t === "statement") seqs.push(data.seq);
    });
    try {
      await owner.client.query("CREATE TABLE t(v int)");
      await owner.client.query("INSERT INTO t VALUES (0)");
      owner.server.accept(channel.port2);
      await client.connect(channel.port1);
      const sql = "UPDATE t SET v = 10 * v + $1";
      const state: { second: Promise<unknown> | null } = { second: null };
      // The option getter runs while the first request binds its signal, after it is numbered.
      const options = {
        get signal() {
          if (client.pendingCount === 1 && state.second === null)
            state.second = client.query(sql, [2]);
          return undefined;
        },
      } as unknown as { signal?: AbortSignal };
      const first = client.query(sql, [1], options);
      await Promise.all([first, state.second]);
      expect((await owner.client.query("SELECT v FROM t")).rows(), "issue order's value").toEqual([
        [12],
      ]);
      expect(seqs, "wire order").toEqual([1, 2]);
    } finally {
      client.close();
      channel.port2.close();
      await owner.close();
    }
  },
);
