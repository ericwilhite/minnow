/**
 * Through a public owner, an aggregate whose restored phase can never fit is refused (53200),
 * never left waiting on memory that only its own statement keeps, at every cap up to the one that
 * serves it. #82 round 4 review (P1): the restore waited in a window just below its boundary, 9,248
 * B wide (the retained recipe's grant, dropped from the query's holdings at the phase change), then
 * about 350 B (a flushed memtable's published pin, left out of what an older reader keeps:
 * `ReaderRegistry.exclusiveBytes`). Main waits the same way, about 500 B below its own boundary.
 * Law: the governor's wait policy (memory/governor.ts `servableNow`: what is beyond the statement's
 * own holdings and what only its snapshots keep is refused at once) and the executor's admission
 * contract.
 *
 * For each parameter width the boundary is bisected in fresh public owners; the governor's
 * no-progress detector marks a wait that cannot end.
 *
 * Staged flushes too (#82 round 6 review, P1): a read-only transaction holds its snapshot while
 * another writer's transaction stages rows over several memtables and commits (a flush folds them,
 * releasing each staging pin) or rolls back. The aggregate's restore then counts the staging pins
 * only its snapshot keeps; uncounted (338 B each), it waited in a window as wide as they were.
 */
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const sql = "SELECT MAX(CAST($1 AS TEXT)) AS x FROM t WHERE id IN (2100, 2101)";

for (const widthMiB of [1, 3])
  it(`a ${String(widthMiB)} MiB aggregate is refused or served, never left waiting`, async () => {
    const value = "p".repeat(widthMiB << 20);
    const stalls: number[] = [];
    const run = async (cap: number): Promise<"rows" | "53200" | "stall"> => {
      let owner: Awaited<ReturnType<typeof publicOwner>>;
      try {
        owner = await publicOwner({ capBytes: cap });
      } catch (error) {
        // Below the owner's own minimum: nothing opens, the query included.
        expect(error, `cap ${String(cap)}: the owner's refusal`).toMatchObject({
          sqlState: "53200",
        });
        return "53200";
      }
      const governor = owner.core.harness.governor;
      const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
      try {
        await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)");
        await owner.core.writeBatch(
          "insertBatch",
          "t",
          Array.from({ length: 2300 }, (_, id) => ({ id, v: "n" })),
        );
        try {
          const rows = (await db.query(sql, [value])).rows() as Array<{ x: unknown }>;
          expect(rows).toHaveLength(1);
          expect(rows[0]?.x === value, "the parameter's value").toBe(true);
          return "rows";
        } catch (error) {
          const e = error as { message?: string; sqlState?: string };
          if (e.message?.includes("Governor stall") === true) {
            stalls.push(cap);
            return "stall";
          }
          expect(e.sqlState, `cap ${String(cap)}: a typed refusal`).toBe("53200");
          return "53200";
        }
      } finally {
        await db.close();
        await owner.close();
        expect(governor.usedBytes, `cap ${String(cap)}: everything returned`).toBe(0);
      }
    };
    Governor.stallAfterMs = 1250;
    try {
      let lo = 16 << 20,
        hi = 96 << 20;
      expect(await run(hi), "the roomy cap").toBe("rows");
      while (hi - lo > 1) {
        const cap = Math.floor((lo + hi) / 2);
        if ((await run(cap)) === "rows") hi = cap;
        else lo = cap;
      }
      // Just below the boundary, where the windows were: refused, never waiting.
      for (const below of [1, 64, 342, 4096, 9248]) await run(hi - below);
      expect(stalls, "caps where the restore waited on itself").toEqual([]);
    } finally {
      Governor.stallAfterMs = null;
    }
  }, 300_000);

for (const end of ["commit", "rollback"] as const)
  for (const blocks of [3, 8])
    it(`an aggregate beside ${String(blocks)} staged memtables (${end}) is refused or served, never left waiting`, async () => {
      const value = "x".repeat(4 << 20);
      const stalls: number[] = [];
      const run = async (cap: number): Promise<"rows" | "53200" | "stall"> => {
        let owner: Awaited<ReturnType<typeof publicOwner>>;
        try {
          owner = await publicOwner({ capBytes: cap, memtableRows: 8 });
        } catch (error) {
          expect(error, `cap ${String(cap)}: the owner's refusal`).toMatchObject({
            sqlState: "53200",
          });
          return "53200";
        }
        const governor = owner.core.harness.governor;
        const path = owner.core.harness.path;
        const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
        // A holder: the callback's write is invisible to narrowing.
        const phase = { reading: false };
        try {
          await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
          await db.execute("INSERT INTO t VALUES (1, 42), (2, 43)");
          await path.recycleLog();
          await path.quiesce();
          return await db.transaction(
            async (reader) => {
              expect((await reader.query("SELECT v FROM t WHERE id = 1")).rows()).toEqual([
                { v: 42 },
              ]);
              const rollback = new Error("roll back the staged writer");
              await db
                .transaction(async (writer) => {
                  for (let b = 0; b < blocks; b++) {
                    const rows = Array.from({ length: 8 }, (_, i) => 100 + 8 * b + i)
                      .map((n) => `(${String(n)}, ${String(n)})`)
                      .join(", ");
                    await writer.execute(`INSERT INTO t VALUES ${rows}`);
                  }
                  if (end === "rollback") throw rollback;
                })
                .catch((error: unknown) => {
                  if (error !== rollback) throw error;
                });
              await path.quiesce();
              phase.reading = true;
              const rows = (
                await reader.query("SELECT MAX(CAST($1 AS TEXT)) AS x FROM t WHERE id IN (1, 2)", [
                  value,
                ])
              ).rows() as Array<{ x: unknown }>;
              expect(rows).toHaveLength(1);
              expect(rows[0]?.x === value, "the parameter's value").toBe(true);
              return "rows" as const;
            },
            { readOnly: true },
          );
        } catch (error) {
          const e = error as { message?: string; sqlState?: string };
          if (!phase.reading) throw error;
          if (e.message?.includes("Governor stall") === true) {
            stalls.push(cap);
            return "stall";
          }
          expect(e.sqlState, `cap ${String(cap)}: a typed refusal`).toBe("53200");
          return "53200";
        } finally {
          await db.close();
          await owner.close();
          expect(governor.usedBytes, `cap ${String(cap)}: everything returned`).toBe(0);
        }
      };
      Governor.stallAfterMs = 1250;
      try {
        let lo = 48 << 20,
          hi = 100 << 20;
        expect(await run(hi), "the roomy cap").toBe("rows");
        while (hi - lo > 1) {
          const cap = Math.floor((lo + hi) / 2);
          if ((await run(cap)) === "rows") hi = cap;
          else lo = cap;
        }
        // Below the boundary by less than, and more than, the staging pins' bytes.
        for (const below of [1, 338, 2028, 4732]) await run(hi - below);
        expect(stalls, "caps where the restore waited on itself").toEqual([]);
      } finally {
        Governor.stallAfterMs = null;
      }
    }, 300_000);
