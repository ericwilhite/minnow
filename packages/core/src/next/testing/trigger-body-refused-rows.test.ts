/**
 * A trigger body whose rows find no memory half way.
 *
 * Law (next/memory/README.md): what never fits is refused with 53200, and a refused statement keeps
 * nothing. The body's query still has rows to give when it is refused.
 */
import { expect, it } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { sqlWorld } from "./sql-world.test-support.js";

for (const time of ["BEFORE", "AFTER"] as const)
  it(`${time}: a refused body gives back all its query held`, async () => {
    const world = await sqlWorld(40, 1);
    const [client] = world.clients as readonly [ProtocolClient];
    const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    for (const sql of [
      "CREATE TABLE t (id INT PRIMARY KEY)",
      "CREATE TABLE src (id INT PRIMARY KEY, p TEXT)",
      `CREATE TRIGGER z ${time} INSERT ON t FOR EACH ROW BEGIN
         UPDATE src SET p = p || 'u' WHERE id > 0; END`,
    ])
      await db.execute(sql);
    // 48 MiB of text, more than the cap: only RETURNING keeps the statement from the disk.
    for (let first = 1; first <= 480; first += 10)
      await db.execute(
        `INSERT INTO src SELECT i, repeat('v', 100000) || i
         FROM generate_series(${String(first)}, ${String(first + 9)}) s(i)`,
      );
    await expect(db.execute("INSERT INTO t VALUES (1) RETURNING id")).rejects.toMatchObject({
      sqlState: "53200",
    });
    expect((await db.query("SELECT count(*)::int FROM t")).tuples()).toEqual([[0]]);
    // The writer turn is free again, and so is the memory.
    await db.execute("INSERT INTO src VALUES (1000, 'x')");
    await world.close();
    expect(world.governor.usedBytes).toBe(0);
  });
