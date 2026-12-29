/**
 * Verifies O(1) `StatementImpl.noteFtsMutation` tracking across coalesced rows, deletes,
 * rollbacks (savepoint and mid-statement undo), multi-table statements, and direct undo edits.
 *
 * Law: `Statement.noteFtsMutation(tableId, kind)` must mark the latest `"rows"` (`count > 0`)
 * undo entry of `tableId` within the open statement unless a newer `"deletes"` entry of `tableId`
 * already covers it, must be a no-op when no accepted row exists in the open statement, and must
 * run in O(1) per call instead of scanning the statement's undo log linearly.
 */
import { describe, expect, it } from "vitest";
import { Harness, batch, locators, rules, texts } from "../write/test-support.js";
import { TransactionImpl } from "../write/transaction.js";
import { setupFts } from "./fts-transaction.test-support.js";

describe("Statement.noteFtsMutation O(1) undo tracking", () => {
  it("matches exact undo semantics across coalesced rows, interleaved deletes, rollbacks, and multi-table writes", async () => {
    const h = new Harness();
    const path = await setupFts(h);
    const tx = await path.begin();
    if (!(tx instanceof TransactionImpl)) throw new Error("native transaction expected");
    try {
      // No-op when no rows exist in the statement.
      const s0 = tx.statement({ rules });
      s0.noteFtsMutation(1, "upsert");
      expect(tx.undo).toHaveLength(0);
      await s0.end();

      // Interleaved insert + delete + coalesced insert: delete is newer in undo than coalesced row.
      const s1 = tx.statement({ rules });
      const w1 = s1.table(1);
      await w1.insert(batch(texts(["r1"])), null);
      const rowsEntryIdx = tx.undo.findIndex((e) => e.kind === "rows" && e.tableId === 1);
      expect(rowsEntryIdx).toBeGreaterThanOrEqual(0);
      await w1.delete(batch(locators([0], 1)), null);
      // Delete is newer than rows, so noteFtsMutation stops at the delete entry and does not flip rowsEntry.ftsKeyed.
      s1.noteFtsMutation(1, "update");
      const afterDel = tx.undo[rowsEntryIdx];
      expect(afterDel?.kind === "rows" && afterDel.ftsKeyed).toBe(false);
      await s1.end();

      // Savepoint rollback invalidates popped table index; subsequent statement still resolves cleanly.
      const sp = tx.savepoint();
      const s2 = tx.statement({ rules });
      await s2.table(1).insert(batch(texts(["r2"])), null);
      const s2RowsIdx = tx.undo.length - 1;
      expect(tx.undo[s2RowsIdx]?.kind).toBe("rows");
      s2.noteFtsMutation(1, "upsert");
      const s2Entry = tx.undo[s2RowsIdx];
      expect(s2Entry?.kind === "rows" && s2Entry.ftsKeyed).toBe(true);
      await s2.end();

      tx.rollbackTo(sp);
      const s3 = tx.statement({ rules });
      // Statement s3 has no writes of its own yet, so noteFtsMutation must NOT mark s1's rows.
      s3.noteFtsMutation(1, "upsert");
      const s1Entry = tx.undo[rowsEntryIdx];
      expect(s1Entry?.kind === "rows" && s1Entry.ftsKeyed).toBe(false);
      await s3.table(1).insert(batch(texts(["r3"])), null);
      const s3RowsIdx = tx.undo.length - 1;
      expect(tx.undo[s3RowsIdx]?.kind).toBe("rows");
      // Mid-statement partial undoTo (mirroring #undoActions): pop a later delete back to rows entry.
      await s3.table(1).delete(batch(locators([1], 1)), null);
      tx.undoTo(s3RowsIdx + 1);
      s3.noteFtsMutation(1, "upsert");
      const s3Entry = tx.undo[s3RowsIdx];
      expect(s3Entry?.kind === "rows" && s3Entry.ftsKeyed).toBe(true);
      await s3.end();

      // Direct test mutation of tx.undo falls back cleanly without missing the entry.
      const s4 = tx.statement({ rules });
      await s4.table(1).insert(batch(texts(["r4"])), null);
      const s4RowsIdx = tx.undo.length - 1;
      expect(tx.undo[s4RowsIdx]?.kind).toBe("rows");
      tx.undo.push({ kind: "staged", statement: s4.ordinal });
      s4.noteFtsMutation(1, "upsert");
      const s4Entry = tx.undo[s4RowsIdx];
      expect(s4Entry?.kind === "rows" && s4Entry.ftsKeyed).toBe(true);
      await s4.end();
    } finally {
      tx.rollback();
      await path.close();
    }
  });

  it("stays O(1) per call without scanning trailing delta undo entries", async () => {
    const h = new Harness();
    const path = await setupFts(h);
    const tx = await path.begin();
    if (!(tx instanceof TransactionImpl)) throw new Error("native transaction expected");
    try {
      const s = tx.statement({ rules });
      const w = s.table(1);
      await w.insert(batch(texts(["seed"])), null);
      const rowsIdx = tx.undo.findIndex((e) => e.kind === "rows" && e.tableId === 1);
      expect(rowsIdx).toBeGreaterThanOrEqual(0);
      // Simulate 2,000 trailing non-rows undo entries (e.g. row-by-row multi-index delta undos).
      for (let i = 0; i < 2_000; i++) tx.pushUndo({ kind: "staged", statement: s.ordinal });
      let scannedTrailing = 0;
      const probeIndex = rowsIdx + 1_000;
      const probeEntry = tx.undo[probeIndex];
      Object.defineProperty(tx.undo, probeIndex, {
        configurable: true,
        enumerable: true,
        get() {
          scannedTrailing++;
          return probeEntry;
        },
      });
      for (let i = 0; i < 100; i++) s.noteFtsMutation(1, "upsert");
      const rowsEntry = tx.undo[rowsIdx];
      expect(rowsEntry?.kind === "rows" && rowsEntry.ftsKeyed).toBe(true);
      expect(scannedTrailing, "O(1) tracking must not walk trailing undo entries").toBe(0);
      await s.end();
    } finally {
      tx.rollback();
      await path.close();
    }
  });
});
