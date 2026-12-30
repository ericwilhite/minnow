/**
 * Staged memtables' open RunReaders belong to the active transaction and stay resident until the
 * transaction commits or rolls back.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5, next/memory/README.md): memory kept by a waiting statement or
 * its active transaction must never be counted as releasable by other finite snapshots; a request
 * that exceeds the room left beside it is refused immediately with 53200 rather than waiting
 * forever. Discarded staged memtables must also drop their cached RunReaders so metadata memory
 * does not leak across rollbacks.
 */
import { describe, expect, it, vi } from "vitest";
import { Governor } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { need, UNCHARGED } from "../write/bytes.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rules,
  tableInput,
  TEXT,
  texts,
} from "../write/test-support.js";
import type { StatementImpl } from "../write/transaction.js";

vi.setConfig({ testTimeout: 120_000 });

const MiB = 1 << 20;

describe("staged RunReaders count as staying metadata and release on rollback", () => {
  it("counts open staged RunReaders in stayingMetadataBytes so metadata growth refuses 53200 instead of stalling", async () => {
    const previousStall = Governor.stallAfterMs;
    Governor.stallAfterMs = 2_000;
    const h = new Harness("strict", "memory", 16);
    await h.open();
    try {
      let tableId = 0;
      await autocommit(h.path, async (stmt) => {
        const created = await stmt.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false), column("pad", TEXT)]),
        });
        tableId = created.id ?? 0;
        const padCol = need((stmt as StatementImpl).tx.catalog.table(tableId)?.columns[1]);
        await stmt.changeCatalog({
          kind: "createIndex",
          index: {
            tableId,
            name: "t_pad",
            columnIds: [padCol.id],
            unique: false,
            role: "secondary",
          },
        });
      });
      await h.path.quiesce();
      const def = need(h.path.catalog.table(tableId));
      const padIndex = need(def.indexes.find((idx) => idx.name === "t_pad"));

      const tx = await h.path.begin();
      try {
        const stmt = tx.statement({ rules });
        try {
          const table = stmt.table(tableId);
          // Insert 4 batches of 16 rows so earlier memtables freeze and stage to disk on admission.
          for (let start = 1; start <= 64; start += 16) {
            const ids = Array.from({ length: 16 }, (_, i) => start + i);
            const pads = ids.map((i) => `v-${String(i).padStart(4, "0")}-${"x".repeat(40)}`);
            await table.insert(batch(ints(ids), texts(pads)), null);
          }
          expect(h.path.maintenance.stages).toBeGreaterThan(0);

          const beforeProbe = h.path.stayingMetadataBytes;
          // Probe the secondary index across the staged runs so their RunReaders open and cache.
          const view = stmt.current();
          const probeKeys = new KeyBatch(UNCHARGED);
          encodeKeyBatch(
            "equality",
            [
              {
                vector: texts(["v-0001-" + "x".repeat(40), "v-0020-" + "x".repeat(40)]),
                direction: "asc",
                nulls: "last",
              },
            ],
            { length: 2, selection: null },
            probeKeys,
          );
          const out = { probes: new Int32Array(8), locators: new Float64Array(8), count: 0 };
          await view.index(def.id, padIndex.id).probe(probeKeys, out);
          expect(out.count).toBe(2);

          const afterProbe = h.path.stayingMetadataBytes;
          const readerBytes = afterProbe - beforeProbe;
          expect(
            readerBytes,
            `before=${String(beforeProbe)} after=${String(afterProbe)} heldPins=${String(h.path.shared.readers.heldPins)} stages=${String(h.path.maintenance.stages)}`,
          ).toBeGreaterThan(0);

          const holdings = stmt.waitingHoldings();
          const s = h.governor.servableNow(holdings, true);

          // Exact: `s` must be served immediately (if staged RunReaders were omitted from
          // stayingMetadataBytes, `s` would exceed true servable room by `readerBytes` and
          // this admission would hang until GovernorStallError).
          const served = await h.governor.admitGroup({
            label: "complete grow write path metadata",
            includesProgress: true,
            grants: [
              {
                label: "write growth write path metadata",
                minimumBytes: s,
                spillable: false,
              },
            ],
            holdings: () => holdings,
          });
          for (const grant of served) grant.close();

          // Requesting 1 byte above what fits beside the staged RunReaders must refuse with 53200
          // immediately rather than hanging in the governor.
          await expect(
            h.governor.admitGroup({
              label: "complete grow write path metadata",
              includesProgress: true,
              grants: [
                {
                  label: "write growth write path metadata",
                  minimumBytes: s + 1,
                  spillable: false,
                },
              ],
              holdings: () => holdings,
            }),
          ).rejects.toMatchObject({ name: "MemoryAdmissionError", sqlState: "53200" });
        } finally {
          await stmt.end();
        }
        tx.rollback();
      } catch (error) {
        if (tx.state === "open") tx.rollback();
        throw error;
      }

      // After rollback, discarded staged memtables' RunReaders must be dropped (no metadata leak).
      await h.path.quiesce();
      expect(h.path.stayingMetadataBytes).toBe(0);
    } finally {
      Governor.stallAfterMs = previousStall;
      await h.close();
    }
  });

  it("refuses with 53200 instead of hanging on the 22 MiB multi-statement savepoint sequence", async () => {
    const previousStall = Governor.stallAfterMs;
    Governor.stallAfterMs = 3_000;
    const ROWS = 40_000;
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 22 * MiB,
      durability: "strict",
    });
    try {
      await db.execute(
        "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, g INT, u INT, pad TEXT)",
      );
      await db.execute("CREATE UNIQUE INDEX t_u ON t(u)");
      await db.execute("CREATE INDEX t_g ON t(g, v)");
      for (let from = 1; from <= ROWS; from += 20_000)
        await db.execute(
          `INSERT INTO t SELECT i, i % 101, (i * 7919) % 997, i * 2, md5(i::text) FROM generate_series(${String(from)}, ${String(from + 19_999)}) s(i)`,
        );

      const outcomes: string[] = [];
      try {
        await db.transaction(async (tx) => {
          const run = async (sp: string, sql: string) => {
            await tx.execute(`SAVEPOINT ${sp}`);
            try {
              await tx.execute(sql);
              outcomes.push("applied");
            } catch (error) {
              const code =
                (error as { sqlState?: string; code?: string }).sqlState ??
                (error as { code?: string }).code ??
                String(error);
              expect(code, `${sp} must not stall`).toBe("53200");
              outcomes.push(code);
              await tx.execute(`ROLLBACK TO SAVEPOINT ${sp}`);
            }
          };
          await run("s1", "UPDATE t SET v = v + 1");
          await run("s2", "DELETE FROM t WHERE id % 3 = 0");
          await run(
            "s3",
            `INSERT INTO t SELECT ${String(ROWS * 10)} + i, i, i % 997, ${String(ROWS * 10)} + i * 2, repeat(md5(i::text), 12) FROM generate_series(1, 8000) s(i)`,
          );
        });
      } catch (error) {
        expect((error as { sqlState?: string }).sqlState).toBe("53200");
      }
      expect(outcomes.length).toBe(3);
      expect((await db.query("SELECT 1")).tuples()).toEqual([[1]]);
    } finally {
      Governor.stallAfterMs = previousStall;
      await db.close();
    }
  });
});
