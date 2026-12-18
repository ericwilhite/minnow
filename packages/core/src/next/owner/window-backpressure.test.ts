import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "./database.js";
import { MemoryBackend } from "../storage/memory-store.js";

describe("ProtocolClient request window backpressure", () => {
  it("queues non-priority reads behind a blocked head request instead of throwing RangeError while allowing in-tx priority requests to commit", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)");
      await db.insert("accounts", { columns: { id: [1, 2], balance: [1000, 1000] } });

      // Hold the single write slot open while queuing a second transaction (pins resolvedThrough)
      // and running 4 concurrent reader loops (>320 total lock-free reads, exceeding the 256-seq window).
      let releaseHolder!: () => void;
      let tx1Done!: Promise<void>;
      const holderReady = new Promise<void>((resolve) => {
        tx1Done = db.transaction(async (tx) => {
          await tx.execute("UPDATE accounts SET balance = balance - 10 WHERE id = 1");
          resolve();
          await new Promise<void>((r) => {
            releaseHolder = r;
          });
          await tx.execute("UPDATE accounts SET balance = balance + 10 WHERE id = 2");
        });
      });
      await holderReady;

      // Queue a second writer whose BEGIN blocks on the write slot, pinning resolvedThrough.
      const tx2Promise = db.transaction(async (tx) => {
        await tx.execute("UPDATE accounts SET balance = balance - 5 WHERE id = 1");
        await tx.execute("UPDATE accounts SET balance = balance + 5 WHERE id = 2");
      });

      // Run 4 concurrent reader loops (90 sequential reads each = 360 total reads > MAX_OUTSTANDING_REQUESTS = 256).
      // Once seqs advance 192 ahead of tx2's blocked BEGIN, reads wait in #windowWaiters instead of
      // throwing RangeError("Outstanding request window is full"), leaving 64 priority slots for tx1.
      let completedReads = 0;
      const readerLoops = Array.from({ length: 4 }, async () => {
        for (let i = 0; i < 90; i++) {
          const result = await db.query<{ total: number }>(
            "SELECT SUM(balance) AS total FROM accounts",
          );
          expect(result.rows()[0]?.total).toBe(2000);
          completedReads++;
        }
      });

      // Wait until readers fill the non-priority portion of the sequence window (192 reads) and park in #windowWaiters.
      const deadline = Date.now() + 2_000;
      while (completedReads < 190 && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 10));
      }
      // Give parked readers a moment to enter #windowWaiters.
      await new Promise((r) => setTimeout(r, 25));

      // Release tx1: its final UPDATE + COMMIT use priority headroom and succeed without RangeError,
      // unblocking tx2's BEGIN, advancing resolvedThrough, and draining all parked readers.
      releaseHolder();

      await Promise.all([tx1Done, tx2Promise, ...readerLoops]);
      expect(completedReads).toBe(360);

      const finalRows = await db.query<{ id: number; balance: number }>(
        "SELECT id, balance FROM accounts ORDER BY id",
      );
      expect(finalRows.rows()).toEqual([
        { id: 1, balance: 985 },
        { id: 2, balance: 1015 },
      ]);
    } finally {
      await db.close();
    }
  });
});
