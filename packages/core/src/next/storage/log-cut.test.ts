/**
 * What `truncateLog` and `resetLog` promise across a power loss.
 *
 * Law (storage/contract.ts "Refused space"): once `truncateLog(length)` resolves, nothing past
 * `length` will ever be replayed. A commit whose log bytes the browser refused is reported as not
 * stored on that promise alone. `resetLog` empties the log durably.
 */
import { expect, it } from "vitest";
import type { StoreSession } from "./contract.js";
import { createIndexedDbBackend } from "./indexeddb.js";
import { SimBackend, SimDisk, SimLocks } from "./sim-disk.js";
import { simIndexedDb } from "./sim-idb.js";

const SEEDS = 64;
const filled = (length: number, fill: number) => new Uint8Array(length).fill(fill);

function backendOver(store: "OPFS" | "IndexedDB", disk: SimDisk) {
  return store === "OPFS"
    ? new SimBackend(disk)
    : createIndexedDbBackend({
        name: "db",
        locks: new SimLocks(),
        database: () => simIndexedDb(disk),
      });
}

const cuts = {
  truncateLog: { run: (session: StoreSession, kept: number) => session.truncateLog(kept) },
  resetLog: { run: (session: StoreSession) => session.resetLog() },
} as const;

for (const store of ["OPFS", "IndexedDB"] as const)
  for (const [name, cut] of Object.entries(cuts))
    it(`leaves nothing that was cut off for the next open to replay (${store}, ${name})`, async () => {
      let kept = 0;
      for (let seed = 1; seed <= SEEDS; seed++) {
        const disk = new SimDisk({ seed });
        const backend = backendOver(store, disk);
        const session = await backend.open(await backend.acquire());
        await session.resetLog();
        await session.appendLog(filled(1_000, 1));
        await session.flushLog();
        const flushed = session.logLength();
        // Bytes of a group that was refused: on the disk or not, never flushed.
        await session.appendLog(filled(3_000, 2));
        await cut.run(session, flushed);
        const end = session.logLength();
        disk.powerLoss();
        const again = backendOver(store, disk);
        const reopened = await again.open(await again.acquire());
        const label = `seed ${String(seed)}`;
        expect(reopened.logLength(), label).toBe(end);
        expect([...new Set(await reopened.readLog(0, end))], label).toEqual(end === 0 ? [] : [1]);
        kept += end;
        await reopened.close();
      }
      expect(kept).toBe(name === "resetLog" ? 0 : SEEDS * 1_000);
    });
