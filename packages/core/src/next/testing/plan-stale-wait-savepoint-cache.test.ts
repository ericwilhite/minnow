/**
 * A savepoint's rollback, then a new statement, never brings back a lock set cached for what the
 * holder ran before (#69 r8 review P1 4: the cache was keyed on the holder's statement array and
 * its length; ROLLBACK TO truncated that array in place, so one more statement restored the key
 * and a waiter was judged against the locks of statements the holder no longer ran).
 *
 * Law: live PostgreSQL 18.3 (the review's savepoint-cache.jsonl; `key` and `read` recorded again
 * on 18.3 for #69 r16, every shape for #69 r17 from the r16 review's probes). A: `SAVEPOINT s; UPDATE t …`; a third connection's `DROP TABLE IF EXISTS
 * missing` (answered at once, which reads the holder's locks); A: `ROLLBACK TO s; UPDATE u …`.
 * PostgreSQL releases the savepoint's row locks: B on t runs at once, B on u waits for A's row.
 * next/ waits for the turn and orders by what PostgreSQL ran at once (SINGLE_WRITER_TURN_WAIT).
 *
 * - `key`: B moves key 1 to 2, C inserts key 2. On t, B wins key 2 (C 23505). On u, PostgreSQL
 *   runs C at once and C wins key 2 (B 23505); next/ runs C behind the waiting B, which changes
 *   keys of u, so B wins it (ROW_LOCKS_BY_TABLE, the lead's ruling for #69 r16). A stale lock set
 *   gives the same answers, so this shape no longer tells the two apart.
 * - `read`: B sets row 1's non-key column, C copies row 1 (`INSERT … SELECT`). On t both run at
 *   once, B first: C copies 5. On u, PostgreSQL's C runs at once and copies the committed row (4);
 *   next/'s C reads u, which the waiting B writes, so it waits behind B and copies B's 5: main's
 *   answer, arrival order (ROW_LOCKS_BY_TABLE, #69 r16 review P1; r16's C passed B and copied
 *   A's 8, neither PostgreSQL's nor main's).
 * - `copy-x`: the same, C copying row 1 into x.
 * The `read` and `copy-x` shapes on t tell a stale lock set apart only through the order of B
 * and C; `ddl` does not rest on it (#69 r16 review P3): A's savepoint indexes t (Share, which an
 * INSERT waits for) and is rolled back, A writes u, B inserts into t or u naming a column z nobody
 * has, and A then adds it. PostgreSQL runs B at once: 42703. Judged on the rolled-back Share lock,
 * B waits for A, is planned after A's ALTER, and stores its row.
 */
import { expect, it } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Harness } from "../write/test-support.js";
import { ROW_LOCKS_BY_TABLE } from "./divergences.js";

type Shape = "key" | "read" | "copy-x" | "ddl";
type Target = "t" | "u";
type End = "COMMIT" | "ROLLBACK";

/** B's answer, C's answer, and the target's rows, as PostgreSQL 18.3 gave them. */
const POSTGRES: Record<`${Shape} ${Target} ${End}`, string> = {
  "key t COMMIT": "ok 23505 [[2,4]]",
  "key t ROLLBACK": "ok 23505 [[2,4]]",
  "key u COMMIT": "23505 ok [[1,8],[2,7]]",
  "key u ROLLBACK": "23505 ok [[1,4],[2,7]]",
  "read t COMMIT": "ok ok [[1,5],[3,5]]",
  "read t ROLLBACK": "ok ok [[1,5],[3,5]]",
  "read u COMMIT": "ok ok [[1,5],[3,4]]",
  "read u ROLLBACK": "ok ok [[1,5],[3,4]]",
  // x's rows.
  "copy-x t COMMIT": "ok ok [[3,5]]",
  "copy-x t ROLLBACK": "ok ok [[3,5]]",
  "copy-x u COMMIT": "ok ok [[3,4]]",
  "copy-x u ROLLBACK": "ok ok [[3,4]]",
  // B's answer only, and the target's row count.
  "ddl t COMMIT": "42703 [[1]]",
  "ddl t ROLLBACK": "42703 [[1]]",
  "ddl u COMMIT": "42703 [[1]]",
  "ddl u ROLLBACK": "42703 [[1]]",
};

/** Where next/ answers otherwise, the declared divergence and its answer. */
const DECLARED: Partial<Record<keyof typeof POSTGRES, readonly [string, string]>> = {
  "key u COMMIT": [ROW_LOCKS_BY_TABLE.id, "ok 23505 [[2,8]]"],
  "key u ROLLBACK": [ROW_LOCKS_BY_TABLE.id, "ok 23505 [[2,4]]"],
  "read u COMMIT": [ROW_LOCKS_BY_TABLE.id, "ok ok [[1,5],[3,5]]"],
  "read u ROLLBACK": [ROW_LOCKS_BY_TABLE.id, "ok ok [[1,5],[3,5]]"],
  "copy-x u COMMIT": [ROW_LOCKS_BY_TABLE.id, "ok ok [[3,5]]"],
  "copy-x u ROLLBACK": [ROW_LOCKS_BY_TABLE.id, "ok ok [[3,5]]"],
};

async function run(target: Target, end: End, shape: Shape): Promise<string> {
  const harness = new Harness("strict", "memory");
  await harness.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: harness.path,
    governor: harness.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "savepoint-cache", epoch: 1, build: "test" });
  const clients: ProtocolClient[] = [],
    ports: MessagePort[] = [];
  try {
    for (let i = 0; i < 4; i++) {
      const { port1, port2 } = new MessageChannel();
      ports.push(port1, port2);
      server.accept(port1);
      const client = new ProtocolClient();
      await client.connect(port2);
      clients.push(client);
    }
    const [a, prime, b, c] = clients;
    if (a === undefined || prime === undefined || b === undefined || c === undefined)
      throw new Error("connections");
    for (const sql of [
      "CREATE TABLE t (id integer PRIMARY KEY, k integer)",
      "CREATE TABLE u (id integer PRIMARY KEY, k integer)",
      "CREATE TABLE x (id integer PRIMARY KEY, k integer)",
      "INSERT INTO t VALUES (1, 4)",
      "INSERT INTO u VALUES (1, 4)",
    ])
      await a.query(sql);
    await a.query("BEGIN");
    await a.query("SAVEPOINT s");
    await a.query(shape === "ddl" ? "CREATE INDEX ti ON t (k)" : "UPDATE t SET k = 9 WHERE id = 1");
    // Answered at once (nothing to drop): it reads the holder's locks, and the cache keeps them.
    await prime.query("DROP TABLE IF EXISTS missing");
    await a.query("ROLLBACK TO SAVEPOINT s");
    await a.query("UPDATE u SET k = 8 WHERE id = 1");
    const answer = (client: ProtocolClient, sql: string) =>
      client.query(sql).then(
        () => "ok",
        (error: unknown) => String((error as { sqlState?: unknown }).sqlState),
      );
    const queued = async (n: number) => {
      const deadline = Date.now() + 5_000;
      while (harness.path.waitingWriters < n) {
        if (Date.now() > deadline) throw new Error("never queued");
        await new Promise((resolve) => setTimeout(resolve, 1));
      }
    };
    if (shape === "ddl") {
      // PostgreSQL answers it at once; queued, it would wait for A, and A's ALTER would come first.
      const only = await Promise.race([
        answer(b, `INSERT INTO ${target} (id, z) VALUES (5, 1)`),
        queued(1).then(() => "queued"),
      ]);
      await a.query(`ALTER TABLE ${target} ADD COLUMN z integer`).catch(() => undefined);
      await a.query(end);
      const count = (await a.query(`SELECT CAST(count(*) AS integer) FROM ${target}`)).rows();
      return `${only} ${JSON.stringify(count)}`;
    }
    const first = answer(
      b,
      shape === "key"
        ? `UPDATE ${target} SET id = 2 WHERE id = 1`
        : `UPDATE ${target} SET k = 5 WHERE id = 1`,
    );
    await queued(1);
    const second = answer(
      c,
      shape === "key"
        ? `INSERT INTO ${target} VALUES (2, 7)`
        : `INSERT INTO ${shape === "copy-x" ? "x" : target} SELECT 3, k FROM ${target} WHERE id = 1`,
    );
    await queued(2);
    await a.query(end);
    const answers = await Promise.all([first, second]);
    const rows = (
      await a.query(`SELECT * FROM ${shape === "copy-x" ? "x" : target} ORDER BY id`)
    ).rows();
    return `${answers.join(" ")} ${JSON.stringify(rows)}`;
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

for (const shape of ["key", "read", "copy-x", "ddl"] as const)
  for (const target of ["t", "u"] as const)
    for (const end of ["COMMIT", "ROLLBACK"] as const)
      it(`judges waiters by what the holder runs after its savepoint's rollback (${shape}, ${target}, ${end})`, async () => {
        const id = `${shape} ${target} ${end}` as const;
        expect(await run(target, end, shape)).toBe(DECLARED[id]?.[1] ?? POSTGRES[id]);
      });
