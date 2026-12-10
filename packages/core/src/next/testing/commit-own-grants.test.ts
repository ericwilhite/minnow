/**
 * An autocommit statement's commit never waits on memory its own statement holds.
 *
 * `INSERT … RETURNING` beside seeded wide rows (the radix sort confirmation run's F4): the
 * statement executed, and its commit then waited in `WriteCredits.prepareCommit` for the commit
 * prepayment (about 7.7 MB) while its own RETURNING spool (`modify#…/progress`, 4.9 to 8.2 MB)
 * and result grant (`result/minimum`, `result/progress`) held what it lacked. The commit's wait
 * carried no holdings, so the governor neither reclaimed them nor refused it, until the stall
 * watchdog failed it (GovernorStallError, no SQLSTATE).
 *
 * Law (GOVERNOR-WAIT-POLICY, next/memory/README.md): a statement finishes exactly, or refuses
 * with 53200 before its effect; it never waits forever, and never on memory its own statement
 * holds. PostgreSQL statement atomicity for a refusal, read back through the write path's own
 * view, which needs no admission.
 */
import { afterEach, expect, it } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { Governor } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import { rowsOf } from "../write/test-support.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const KiB = 1024,
  MiB = 1 << 20;
const TYPED = { name: "MemoryAdmissionError", code: "MINNOW_MEMORY_ADMISSION", sqlState: "53200" };

afterEach(() => {
  Governor.stallAfterMs = null;
});

const cases = [
  {
    name: "two wide rows",
    capMiB: 28,
    width: 1200,
    sql: "INSERT INTO s VALUES (3, 30, $1), (4, 40, $1) RETURNING id, v",
    returned: [3, 4],
  },
  {
    name: "ON CONFLICT DO NOTHING",
    capMiB: 30,
    width: 1500,
    sql: "INSERT INTO s VALUES (3, 30, $1), (1, 10, $1) ON CONFLICT (id) DO NOTHING RETURNING id, v",
    returned: [3],
  },
  {
    name: "one wide row",
    capMiB: 32,
    width: 2000,
    sql: "INSERT INTO s VALUES (3, 30, $1) RETURNING id, v",
    returned: [3],
  },
] as const;

for (const { name, capMiB, width, sql, returned } of cases)
  it(`INSERT … RETURNING (${name}) at ${String(capMiB)} MiB commits exactly or refuses 53200`, async () => {
    Governor.stallAfterMs = 5_000;
    const core = new StorageCore();
    Object.defineProperty(core.harness, "governor", { value: new Governor(capMiB * MiB) });
    await core.open();
    try {
      await core.execute("CREATE TABLE s (id INT PRIMARY KEY, k INT, v TEXT)");
      const seeded = new Map([
        [1, "A".repeat(width * KiB)],
        [2, "B".repeat(width * KiB)],
      ]);
      for (const [id, v] of seeded)
        await core.execute(`INSERT INTO s VALUES (${String(id)}, ${String(id * 10)}, $1)`, [v]);
      const wide = "C".repeat(width * KiB);
      const result: unknown = await core.execute(sql, [wide]).then(
        (rows) => rows,
        (error: unknown) => error,
      );
      const written = typeof result === "object" && result !== null && "returning" in result;
      if (written) {
        const rows = oracleRows(
          (result as { returning: Parameters<typeof oracleRows>[0] }).returning,
        );
        expect(rows.map((row) => [row.id, row.v === wide])).toEqual(
          returned.map((id) => [id, true]),
        );
      } else expect(result).toMatchObject(TYPED);
      const expected = new Map(seeded);
      if (written) for (const id of returned) expected.set(id, wide);
      // The table still takes writes after either outcome.
      await core.execute("INSERT INTO s VALUES (9, 90, 'small')");
      expected.set(9, "small");
      const path = core.harness.path;
      const table = path.catalog.tableByName("s")?.id;
      if (table === undefined) throw new Error("table s");
      const view = path.pin();
      try {
        const stored = (await rowsOf(view, table))
          .map((row) => [Number(row[0]), row[2] === expected.get(Number(row[0]))] as const)
          .sort((a, b) => a[0] - b[0]);
        expect(stored).toEqual([...expected.keys()].sort((a, b) => a - b).map((id) => [id, true]));
      } finally {
        view.release();
      }
      expect(path.failure).toBeNull();
    } finally {
      await core.close();
    }
  }, 60_000);

// The same histories through the owner's own autocommit (owner/compose.ts `#autocommit`), over the
// worker protocol: its commit carries the execution's holdings, not only the test adapter's.
for (const { name, capMiB, width, sql, returned } of cases)
  it(`through the owner: INSERT … RETURNING (${name}) at ${String(capMiB)} MiB commits exactly or refuses 53200`, async () => {
    Governor.stallAfterMs = 5_000;
    const core = new StorageCore();
    Object.defineProperty(core.harness, "governor", { value: new Governor(capMiB * MiB) });
    await core.open();
    const engine = composeEngine({
      planner: core.lowerer,
      writePath: core.harness.path,
      governor: core.harness.governor,
      spill: core.spill,
      reads: chunkReads,
    });
    const server = new OwnerServer(engine, {
      ownerId: "commit-own-grants",
      epoch: 1,
      build: "test",
    });
    const { port1, port2 } = new MessageChannel();
    server.accept(port1);
    const client = new ProtocolClient();
    await client.connect(port2);
    try {
      await client.query("CREATE TABLE s (id INT PRIMARY KEY, k INT, v TEXT)");
      const seeded = new Map([
        [1, "A".repeat(width * KiB)],
        [2, "B".repeat(width * KiB)],
      ]);
      for (const [id, v] of seeded)
        await client.query(`INSERT INTO s VALUES (${String(id)}, ${String(id * 10)}, $1)`, [v]);
      const wide = "C".repeat(width * KiB);
      const result = await client.query(sql, [wide]).then(
        (answer) => ({ rows: answer.rows() }),
        (error: unknown) => ({ error }),
      );
      const written = "rows" in result;
      if (written)
        expect(result.rows.map((row) => [row[0], row[1] === wide])).toEqual(
          returned.map((id) => [id, true]),
        );
      else expect(result.error).toMatchObject({ sqlState: "53200" });
      const expected = new Map(seeded);
      if (written) for (const id of returned) expected.set(id, wide);
      await client.query("INSERT INTO s VALUES (9, 90, 'small')");
      expected.set(9, "small");
      const path = core.harness.path;
      const table = path.catalog.tableByName("s")?.id;
      if (table === undefined) throw new Error("table s");
      const view = path.pin();
      try {
        const stored = (await rowsOf(view, table))
          .map((row) => [Number(row[0]), row[2] === expected.get(Number(row[0]))] as const)
          .sort((a, b) => a[0] - b[0]);
        expect(stored).toEqual([...expected.keys()].sort((a, b) => a - b).map((id) => [id, true]));
      } finally {
        view.release();
      }
      expect(path.failure).toBeNull();
    } finally {
      client.close();
      port1.close();
      port2.close();
      const closing = server.quiesce("closing");
      await closing.drained;
      closing.finish();
      await engine.close();
      await core.close();
    }
  }, 60_000);
