/**
 * Regression test for the MVCC state-pin / publication-generation race:
 *
 * Inside `space.publish()`, `RootPins.advance()` increments `space.generation` from `G` to `G + 1`
 * before `space.publish()` resolves (while `disposeSnapshot` / `releaseWorklist` yield). Until the
 * publisher resumes and installs the new `ManifestRoot` and `TableView`s, `this.#root` and
 * `this.#tables[*].view` still reference extents from generation `G` — including deletion bitmaps
 * and group extents retired in ticket `G + 1`.
 *
 * If a concurrent transaction commits during that yield and calls `#publishState()`, the new
 * `WriteState` still points to `R_G`, so it MUST reuse `R_G`'s pin at generation `G` rather than
 * calling `space.pin()` at `G + 1`. Otherwise releasing `#currentPin` drops the last pin at `G`,
 * allowing the next publication (`G + 2`) to reclaim and overwrite `G`'s retired 4-byte deletion
 * bitmaps while active readers holding that `WriteState` are still scanning them
 * (`StoreCorruptionError: The blob at ... (4 bytes) failed its checksum`).
 */
import { describe, expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { ByteBudget } from "../storage/extents.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const unlimitedBudget = (): ByteBudget => ({
  allocate: () => true,
  free: () => undefined,
});

describe("MVCC state pin across publication generation switch", () => {
  it("keeps generation G pinned when a concurrent commit publishes state while G+1 is settling", async () => {
    const owner = await publicOwner({
      memtableRows: 32,
      capBytes: 32 << 20,
      tuning: {
        merges: { mode: "manual" },
        compaction: { mode: "manual" },
      },
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const path = owner.core.harness.path;
    const space = owner.core.harness.space;
    const captured: { snapshot: ReturnType<typeof path.pin> | null } = { snapshot: null };
    try {
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)");
      const tableDef = path.catalog.tableByName("t");
      if (tableDef === undefined) throw new Error("Expected table t");

      // G1: flush 32 rows into durable group g1 (<= 32 rows -> 4-byte deletion bitmap).
      await db.insert(
        "t",
        Array.from({ length: 32 }, (_, i) => ({
          id: i + 1,
          v: i + 1,
          pad: `row-${String(i + 1)}`,
        })),
      );
      await path.recycleLog();

      // G2: delete row 1 and flush so g1 gets its first 4-byte deletion bitmap B1.
      await db.execute("DELETE FROM t WHERE id = 1");
      await path.recycleLog();

      // Delete row 2 (unflushed): the next flush (G3) will write B2 and retire B1.
      await db.execute("DELETE FROM t WHERE id = 2");

      // Intercept right after space.publish() advances generation from G2 -> G3 (the exact window
      // that occurs during space.publish()'s post-advance disposeSnapshot/releaseWorklist awaits
      // before WritePathImpl resumes and switches this.#root / state.view).
      const origPublish = space.publish.bind(space);
      let armed = true;
      let hookPromise: Promise<void> | null = null;
      space.publish = async (root, change) => {
        const gen = await origPublish(root, change);
        if (armed) {
          armed = false;
          // While space.generation === G3 and WritePathImpl.#root is still R_G2:
          // 1) A concurrent write freezes a memtable, calling #publishState().
          // 2) A concurrent reader snapshots this.#state (which still references B1 from R_G2!).
          hookPromise = (async () => {
            await db.insert(
              "t",
              Array.from({ length: 33 }, (_, i) => ({
                id: 1000 + i,
                v: 1000 + i,
                pad: `concurrent-${String(i)}`,
              })),
            );
            captured.snapshot = path.pin({ label: "racing-reader" });
          })();
          await hookPromise;
        }
        return gen;
      };

      // Trigger G3 via a normal background flush: insert 32 rows (fills memtable 1) then 1 row
      // (freezes memtable 1 and starts #writeFlushBatch without holding the writer slot, so a
      // concurrent commit can run inside the space.publish -> #publishState window!).
      await db.insert(
        "t",
        Array.from({ length: 32 }, (_, i) => ({
          id: 100 + i,
          v: 100 + i,
          pad: `g3-${String(i)}`,
        })),
      );
      await db.insert("t", [{ id: 132, v: 132, pad: "trigger-freeze" }]);
      await path.quiesce();
      const snap = captured.snapshot;
      if (snap === null) throw new Error("Expected racingSnapshot to be captured");

      // Inspect the retired bitmap extent referenced by `snap`.
      const tableSnap = snap.table(tableDef.id, { budget: unlimitedBudget() });
      const seg0 = tableSnap.segmentAt(0);
      if (seg0?.kind !== "group") throw new Error("Expected durable group segment 0");
      const retiredBitmapRef = seg0.group.deletions;
      if (retiredBitmapRef === null) throw new Error("Expected retired deletion bitmap ref");

      // Now publish G4 (delete row 3 + flush) and settle reclaim.
      // If `snap` was wrongly pinned at G3 instead of G2, ticket G3 is now eligible (gen=G4 >= G3+1
      // and oldestPin=G3 >= G3) and B1's extent is freed!
      await db.execute("DELETE FROM t WHERE id = 3");
      await path.recycleLog();
      await space.settled?.();

      // Overwrite any freed 4 KiB slots with new data AND evict PageCache entries by writing
      // enough groups so B1 is no longer cached and its freed slot (if wrongly reclaimed) is reused.
      const bigPad = "x".repeat(4000);
      for (let b = 0; b < 40; b++) {
        await db.insert(
          "t",
          Array.from({ length: 32 }, (_, i) => {
            const id = 2000 + b * 32 + i;
            return { id, v: id, pad: `${bigPad}-${String(id)}` };
          }),
        );
      }
      await path.recycleLog();
      await space.settled?.();

      // Force a cold read of B1 through `snap` (bypassing any cached copy via space.read with retain:false
      // or after cache churn): reading B1's extent must verify checksum and reflect only row 1 deleted.
      const lease = await space.read([retiredBitmapRef], {
        budget: unlimitedBudget(),
        retain: false,
      });
      try {
        expect(lease.bytes[0]?.length).toBe(4);
      } finally {
        lease.release();
      }

      const vec = await seg0.deletions(unlimitedBudget());
      expect(vec?.isDeleted(0)).toBe(true); // row id=1 deleted in G2
      expect(vec?.isDeleted(1)).toBe(true); // row id=2 deleted in memory before racingSnapshot
      expect(vec?.isDeleted(2)).toBe(false); // row id=3 deleted AFTER racingSnapshot!

      // Also verify live queries and integrity.
      snap.release();
      captured.snapshot = null;
      await space.settled?.();
      await space.audit();
      expect((await db.checkIntegrity()).ok).toBe(true);
    } finally {
      captured.snapshot?.release();
      await owner.close();
    }
  });
});
