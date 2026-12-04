/**
 * A held prepared write whose shape changed waits for the lock and is re-analysed after the
 * holder, whose commit may restore the shape it was prepared with (#69 r9 review P2 3: refused
 * 0A000 at once, and no row stored).
 *
 * Law (PostgreSQL 18 PREPARE: a prepared statement is re-analysed when its objects change, with
 * the parameter types it was prepared with, and refused 0A000 "cached plan must not change result
 * type" while its result columns differ; an INSERT waits for a conflicting lock first). Recorded
 * on PostgreSQL 18.3 by the review (review69-r9/prepared-restore.jsonl): the EXECUTE waits; on
 * COMMIT it returns row 7 and stores it; on ROLLBACK it is 0A000 and stores nothing.
 *
 * History: `INSERT INTO t (id) VALUES (7) RETURNING *` prepared against t(id); ALTER TABLE t ADD
 * COLUMN v committed; A runs BEGIN; ALTER TABLE t DROP COLUMN v; B executes the handle while A is
 * open; A ends.
 */
import { expect, it, vi } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Harness } from "../write/test-support.js";

const POSTGRES = {
  COMMIT: { phase: "waiting", reply: [[7]], data: [[7]] },
  ROLLBACK: { phase: "waiting", reply: "0A000", data: [] },
} as const;

for (const end of ["COMMIT", "ROLLBACK"] as const)
  it(`waits for the lock and re-analyses a held prepared write after the holder (${end})`, async () => {
    const harness = new Harness("strict", "memory");
    await harness.open();
    const engine = composeEngine({
      planner: createLowerer(),
      writePath: harness.path,
      governor: harness.governor,
      spill: new MemorySpillService(),
      reads: chunkReads,
    });
    const server = new OwnerServer(engine, { ownerId: "prepared", epoch: 1, build: "test" });
    const clients: ProtocolClient[] = [],
      ports: MessagePort[] = [];
    try {
      for (let i = 0; i < 2; i++) {
        const { port1, port2 } = new MessageChannel();
        ports.push(port1, port2);
        server.accept(port1);
        const client = new ProtocolClient();
        await client.connect(port2);
        clients.push(client);
      }
      const [a, b] = clients;
      if (a === undefined || b === undefined) throw new Error("no clients");
      await a.query("CREATE TABLE t (id integer PRIMARY KEY)");
      const handle = await b.prepare("INSERT INTO t (id) VALUES (7) RETURNING *");
      await a.query("ALTER TABLE t ADD COLUMN v integer");
      await a.query("BEGIN");
      await a.query("ALTER TABLE t DROP COLUMN v");
      let done = false as boolean;
      const pending = b
        .execute(handle.id, [])
        .then(
          (result) => result.rows(),
          (error: unknown) => (error as { sqlState?: string }).sqlState ?? String(error),
        )
        .finally(() => {
          done = true;
        });
      await vi.waitFor(() => {
        expect(done || harness.path.waitingWriters > 0).toBe(true);
      });
      const phase = done ? "early" : "waiting";
      await a.query(end);
      const reply = await pending;
      const data = (await a.query("SELECT id FROM t")).rows();
      expect({ phase, reply, data }).toEqual(POSTGRES[end]);
    } finally {
      for (const client of clients) client.close();
      const stop = server.quiesce("closing");
      await stop.drained;
      stop.finish();
      for (const port of ports) port.close();
      await engine.close();
      await harness.close();
    }
  });
