/**
 * Post-flush idle writer credit reclamation (P0-M1):
 * After a bulk load flushes and the writer turn is free, dormant multi-MiB row/commit/merge
 * credit above the owner's fixed floors returns promptly to the governor so hot page caches
 * are not evicted ahead of idle writer holdings, while keeping the commit and merge floors
 * intact (review #51) and never reclaiming while a writer turn is held.
 */
import { afterEach, describe, expect, it } from "vitest";
import { Governor, type Grant } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { COMMIT_MINIMUM_BYTES } from "../write/commit-buffers.js";
import { WriteCredits } from "../write/credits.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  tableInput,
  TEXT,
  texts,
} from "../write/test-support.js";
import { yieldTask } from "../task.js";

const MiB = 1024 * 1024;

describe("post-flush idle writer credit reclamation", () => {
  afterEach(() => {
    Governor.observeHoldings = null;
  });

  it("releases multi-MiB idle write-path credit back to the fixed floor after flush while keeping commit and merge floors intact", async () => {
    const heldByLabel = new Map<string, number>();
    let peakWritePathHeld = 0;
    Governor.observeHoldings = (grant: Grant, delta: number) => {
      const next = (heldByLabel.get(grant.label) ?? 0) + delta;
      heldByLabel.set(grant.label, next);
      if (grant.label === "write path" && next > peakWritePathHeld) peakWritePathHeld = next;
    };

    const h = new Harness("strict", "sim");
    // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally
    const origOpen = WriteCredits.open;
    let credits: WriteCredits | undefined;
    WriteCredits.open = async function (...args: Parameters<typeof origOpen>) {
      return (credits = await origOpen.apply(this, args));
    };
    const path = await h.open().finally(() => {
      WriteCredits.open = origOpen;
    });

    try {
      let tableId = 0;
      await autocommit(path, async (s) => {
        tableId =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("bulk", [column("id", INT, false), column("payload", TEXT, false)]),
            })
          ).id ?? 0;
      });

      // Bulk-load enough data (~24 MiB of payload) to grow the write-path grant well above 12 MiB.
      const pad = "x".repeat(1024);
      const batchSize = 512;
      const totalBatches = 48; // 24,576 rows * ~1 KiB = ~24 MiB
      for (let b = 0; b < totalBatches; b++) {
        const base = b * batchSize;
        const ids = Array.from({ length: batchSize }, (_, i) => base + i);
        const payloads = Array.from({ length: batchSize }, (_, i) => `${String(base + i)}:${pad}`);
        await autocommit(path, (s) =>
          s.table(tableId).insert(batch(ints(ids), texts(payloads)), null),
        );
      }

      // Flush everything to storage and let background work settle.
      await path.recycleLog();
      await path.quiesce();
      for (let i = 0; i < 4; i++) await yieldTask();

      if (credits === undefined) throw new Error("Expected WriteCredits");
      const c = credits;
      // Sanity check: the bulk load actually grew `write path` well past its 4 MiB floor.
      expect(peakWritePathHeld).toBeGreaterThan(12 * MiB);

      // Post-flush idle: write-path holdings dropped promptly back to the 4 MiB fixed floor
      // (observed via both Grant.held and Governor.observeHoldings).
      expect(c.rows.held).toBeLessThanOrEqual(c.rowMinimum);
      expect(heldByLabel.get("write path") ?? 0).toBeLessThanOrEqual(c.rowMinimum);

      // Commit and merge floors remain intact (review #51).
      expect(c.commits.held).toBeGreaterThanOrEqual(COMMIT_MINIMUM_BYTES);
      expect(c.merge.held).toBeGreaterThanOrEqual(c.minimum.merge);
      expect(h.governor.usedBytes).toBeLessThan(peakWritePathHeld + COMMIT_MINIMUM_BYTES);
    } finally {
      await h.close();
    }
  });

  it("never reclaims idle writer credit while a writer turn is held, then releases once the turn ends", async () => {
    const h = new Harness("strict", "sim");
    // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally
    const origOpen = WriteCredits.open;
    let credits: WriteCredits | undefined;
    WriteCredits.open = async function (...args: Parameters<typeof origOpen>) {
      return (credits = await origOpen.apply(this, args));
    };
    const path = await h.open().finally(() => {
      WriteCredits.open = origOpen;
    });

    try {
      await path.quiesce();
      if (credits === undefined) throw new Error("Expected WriteCredits");
      const c = credits;
      const tx = await path.begin();
      try {
        // Grow rows well past the 12 MiB high-water trigger while holding the writer turn.
        const extra = 12 * MiB;
        expect(c.rows.tryGrow(extra)).toBe(true);
        const heldWhileTurnOpen = c.rows.held;
        expect(heldWhileTurnOpen).toBeGreaterThanOrEqual(c.rowMinimum + extra);

        // Trigger reclaimable notification while the writer turn is still held.
        path.statementEnded();
        for (let i = 0; i < 4; i++) await yieldTask();

        // Invariant: NEVER reclaim while a writer turn is held.
        expect(c.rows.held).toBe(heldWhileTurnOpen);
      } finally {
        tx.rollback();
      }

      // Once the turn is released and the writer is idle, the excess returns promptly.
      for (let i = 0; i < 4; i++) await yieldTask();
      expect(c.rows.held).toBe(c.rowMinimum);
    } finally {
      await h.close();
    }
  });

  it("drops memoryStats().usedBytes near the baseline floor after a bulk insertBatch + flush", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 128 * MiB,
    });
    try {
      await db.execute("CREATE TABLE items(id INT PRIMARY KEY, body TEXT NOT NULL)");
      const baseline = await db.memoryStats();

      // Bulk-load ~20 MiB across batches to trigger memtable growth and background flushes.
      const pad = "a".repeat(1024);
      for (let b = 0; b < 40; b++) {
        const base = b * 500;
        const rows = Array.from({ length: 500 }, (_, i) => ({
          id: base + i,
          body: `${String(base + i)}:${pad}`,
        }));
        await db.insert("items", rows);
      }

      // Wait briefly for background flushes to settle.
      for (let i = 0; i < 20; i++) await yieldTask();
      const after = await db.memoryStats();

      // After bulk load + flush, idle usedBytes should be well below peak (not retaining ~20+ MiB).
      expect(after.peakBytes).toBeGreaterThan(baseline.usedBytes + 12 * MiB);
      expect(after.usedBytes).toBeLessThan(baseline.usedBytes + 12 * MiB);
    } finally {
      await db.close();
    }
  });
});
