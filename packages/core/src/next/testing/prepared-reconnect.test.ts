/**
 * A prepared handle belongs to its connection: the owner keeps prepared statements per
 * connection (server.ts `#prepared`), and the client's `unprepare` contract says a handle "cannot
 * survive a reconnect". So after a reconnect the client keeps nothing for the handles answered on
 * an earlier connection: a tab that fails over again and again, never closing its dead handles,
 * must not grow `#preparedKinds` / `#preparedColumns` (client.ts `retainedPreparedCount`). A
 * dead handle still fails on the new owner as unknown, and a prepare resent across the reconnect
 * stays usable.
 */
import { expect, it } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

it("forgets the handles of earlier connections on reconnect, and keeps new ones", async () => {
  const owner = await publicOwner();
  const client = new ProtocolClient();
  const channels: MessageChannel[] = [];
  const connect = (first: boolean) => {
    const channel = new MessageChannel();
    channels.push(channel);
    owner.server.accept(channel.port2);
    return first ? client.connect(channel.port1) : client.reconnect(channel.port1);
  };
  const values = (result: { rows(): unknown[][] }) => result.rows().map((row) => row[0]);
  try {
    await owner.client.query("CREATE TABLE t (id int PRIMARY KEY, v int)");
    await owner.client.query("INSERT INTO t VALUES (1, 10), (2, 20)");
    await connect(true);
    let dead: number | null = null;
    for (let failover = 0; failover < 6; failover++) {
      const prepared = await client.prepare("SELECT v FROM t WHERE id = $1");
      // Twice: the second execution sends known columns, so both maps hold the handle.
      expect(values(await client.execute(prepared.id, [1]))).toEqual([10]);
      expect(values(await client.execute(prepared.id, [2]))).toEqual([20]);
      expect(client.retainedPreparedCount).toBe(1);
      // A prepare in flight across the reconnect is resent and answered on the new connection.
      const resent = client.prepare("SELECT v * 2 FROM t WHERE id = $1");
      await connect(false);
      const kept = await resent;
      expect(client.retainedPreparedCount).toBe(1);
      expect(values(await client.execute(kept.id, [2]))).toEqual([40]);
      client.unprepare(kept.id);
      expect(client.retainedPreparedCount).toBe(0);
      // The handle answered on the old connection is gone from the owner, and from the client.
      await expect(client.execute(prepared.id, [1])).rejects.toThrow(
        `Prepared statement ${String(prepared.id)} does not exist`,
      );
      expect(client.retainedPreparedCount).toBe(0);
      dead = prepared.id;
    }
    // Releasing a dead handle late is harmless, and the connection still answers.
    if (dead !== null) client.unprepare(dead);
    expect(values(await client.query("SELECT v FROM t WHERE id = 1"))).toEqual([10]);
    expect(client.retainedPreparedCount).toBe(0);
  } finally {
    client.close();
    for (const channel of channels) {
      channel.port1.close();
      channel.port2.close();
    }
    await owner.close();
  }
});
