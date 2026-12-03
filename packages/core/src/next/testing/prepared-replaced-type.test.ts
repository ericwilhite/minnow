/**
 * A held prepared write whose objects are replaced while it waits is re-analysed after the holder,
 * and the types it was prepared with are identities, not shapes (#69 r10 review P1 1: an enum
 * dropped and created again with the same labels let the handle run, and its row was stored where
 * no serial order stores it).
 *
 * Law (PostgreSQL 18 PREPARE: re-analysed when its objects change, with the parameter types it was
 * prepared with; refused 0A000 "cached plan must not change result type" while its result types
 * differ, which compares type OIDs). Recorded on PostgreSQL 18.3 (2026-12-02, both ends, both
 * serial orders; the review's prepared-enum.test.ts for the first case):
 * - **enum in the result**: on COMMIT, 0A000 and no row (run first, A's DROP removes it; run after,
 *   the result type is another type); on ROLLBACK, the row.
 * - **enum as a parameter type**: on COMMIT, PostgreSQL fails XX000 "cache lookup failed for type"
 *   and stores nothing; next/ refuses 0A000 (declared `PREPARED_PARAMETER_TYPE_REPLACED`).
 * - **table alone replaced** (control): re-analysis finds the new table by name, the result type is
 *   the same: the row is stored at both ends.
 * - **enum not returned** (control): the result is an integer, the same type: the row is stored.
 * - **bound CREATE TABLE AS**: its parameter is bound to the INSERT … SELECT that copies its rows
 *   (#69 r10 review P3: refused 42P02, here and on main); recorded by the review on PostgreSQL 18.3
 *   (bound-ctas.jsonl): the table holds (3, 17) at both ends.
 *
 * Each runs through the held handle and through its fallback (the handle evicted: the facade's
 * text and the shape its client was told, `StatementRequest.preparedShape`).
 */
import { expect, it, vi } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import type { WireValue } from "../owner/protocol.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Harness } from "../write/test-support.js";
import { PREPARED_PARAMETER_TYPE_REPLACED } from "./divergences.js";

const ENUM = "CREATE TYPE mood AS ENUM ('calm', 'busy')";
const TABLE_WITH_ENUM = "CREATE TABLE t (id integer PRIMARY KEY, m mood)";

interface Case {
  readonly setup: readonly string[];
  readonly replace: readonly string[];
  readonly insert: string;
  readonly params: readonly WireValue[];
  readonly read: string;
  /** PostgreSQL 18.3's answers, by how A ended. */
  readonly postgres: Record<"COMMIT" | "ROLLBACK", { reply: unknown; data: unknown }>;
}

const CASES: Record<string, Case> = {
  "enum in the result": {
    setup: [ENUM, TABLE_WITH_ENUM],
    replace: ["DROP TABLE t", "DROP TYPE mood", ENUM, TABLE_WITH_ENUM],
    insert: "INSERT INTO t (id, m) VALUES (7, 'calm') RETURNING m",
    params: [],
    read: "SELECT id, m FROM t ORDER BY id",
    postgres: {
      COMMIT: { reply: "0A000", data: [] },
      ROLLBACK: { reply: [["calm"]], data: [[7, "calm"]] },
    },
  },
  "enum as a parameter type": {
    setup: [ENUM, TABLE_WITH_ENUM],
    replace: ["DROP TABLE t", "DROP TYPE mood", ENUM, TABLE_WITH_ENUM],
    insert: "INSERT INTO t (id, m) VALUES (7, $1::mood) RETURNING id",
    params: ["calm"],
    read: "SELECT id, m FROM t ORDER BY id",
    postgres: {
      // PostgreSQL: XX000, "cache lookup failed for type" (PREPARED_PARAMETER_TYPE_REPLACED).
      COMMIT: { reply: "0A000", data: [] },
      ROLLBACK: { reply: [[7]], data: [[7, "calm"]] },
    },
  },
  "table alone replaced": {
    setup: ["CREATE TABLE t (id integer PRIMARY KEY)"],
    replace: ["DROP TABLE t", "CREATE TABLE t (id integer PRIMARY KEY)"],
    insert: "INSERT INTO t (id) VALUES (7) RETURNING id",
    params: [],
    read: "SELECT id FROM t ORDER BY id",
    postgres: {
      COMMIT: { reply: [[7]], data: [[7]] },
      ROLLBACK: { reply: [[7]], data: [[7]] },
    },
  },
  "enum not returned": {
    setup: [ENUM, TABLE_WITH_ENUM],
    replace: ["DROP TABLE t", "DROP TYPE mood", ENUM, TABLE_WITH_ENUM],
    insert: "INSERT INTO t (id, m) VALUES (7, 'calm') RETURNING id",
    params: [],
    read: "SELECT id, m FROM t ORDER BY id",
    postgres: {
      COMMIT: { reply: [[7]], data: [[7, "calm"]] },
      ROLLBACK: { reply: [[7]], data: [[7, "calm"]] },
    },
  },
  "bound CREATE TABLE AS": {
    setup: ["CREATE TABLE src (id integer)", "INSERT INTO src VALUES (3)"],
    replace: ["ALTER TABLE src ADD COLUMN v integer"],
    insert: "CREATE TABLE dest AS SELECT id, CAST($1 AS integer) AS bound FROM src",
    params: [17],
    read: "SELECT * FROM dest",
    postgres: {
      COMMIT: { reply: [], data: [[3, 17]] },
      ROLLBACK: { reply: [], data: [[3, 17]] },
    },
  },
};

async function history(c: Case, end: "COMMIT" | "ROLLBACK", fallback: boolean) {
  const harness = new Harness("strict", "memory");
  await harness.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: harness.path,
    governor: harness.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "replaced", epoch: 1, build: "test" });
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
    for (const sql of c.setup) await a.query(sql);
    const handle = await b.prepare(c.insert);
    // The fallback: the handle is gone on the owner, and the client sends its text and the shape
    // it was told at prepare (the public facade's path on a miss).
    if (fallback) b.unprepare(handle.id);
    const execute = () =>
      fallback
        ? b.send({
            t: "statement",
            session: 0,
            prepared: handle.id,
            text: c.insert,
            preparedShape: {
              columns: handle.columns,
              parameters: handle.parameters,
              ...(handle.parameterTypeIds === undefined
                ? {}
                : { parameterTypeIds: handle.parameterTypeIds }),
            },
            knownColumnsVersion: -1,
            params: c.params,
            result: { windowBytes: 65536, frameRows: null, wantRows: true },
          }).promise
        : b.execute(handle.id, c.params);
    await a.query("BEGIN");
    for (const sql of c.replace) await a.query(sql);
    let done = false as boolean;
    const pending = execute()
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
    const data = (await a.query(c.read)).rows();
    return { phase, reply, data };
  } finally {
    for (const client of clients) client.close();
    const stop = server.quiesce("closing");
    await stop.drained;
    stop.finish();
    for (const port of ports) port.close();
    await engine.close();
    await harness.close();
  }
}

for (const [name, c] of Object.entries(CASES))
  for (const end of ["COMMIT", "ROLLBACK"] as const)
    for (const fallback of [false, true])
      it(`re-analyses a held prepared write after the holder: ${name} (${end}${fallback ? ", fallback" : ""})`, async () => {
        const outcome = await history(c, end, fallback);
        expect(outcome).toEqual({ phase: "waiting", ...c.postgres[end] });
      });

it("declares PostgreSQL's internal error for a replaced parameter type", () => {
  expect(PREPARED_PARAMETER_TYPE_REPLACED.id).toBe("prepared-parameter-type-replaced");
});
