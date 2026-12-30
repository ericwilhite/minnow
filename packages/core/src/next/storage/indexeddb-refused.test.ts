/**
 * An IndexedDB session after the browser refused it space. One transaction holds many writers'
 * queued bytes, so a refusal loses writes whose calls had already returned.
 *
 * Law (storage/contract.ts "Refused space"): the refused writes and those queued behind them were
 * not stored, and reading them says so, never zeros or damage; cutting the log needs no space,
 * whatever else is queued; after the cut the log goes on, and no root is published any more.
 */
import { describe, expect, it } from "vitest";
import { createReach, IDB_FAILED_QUEUE_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { StoreQuotaError } from "./contract.js";
import { IDB_BATCH_BYTES, LOG_COALESCE_BYTES, createIndexedDbBackend } from "./indexeddb.js";
import { QuotaDisk } from "./quota-disk.test-support.js";
import { SimDisk, SimLocks } from "./sim-disk.js";
import { simIndexedDb } from "./sim-idb.js";
import { countingMemory } from "./space-test-support.js";

const BLOCK = 4096;
const filled = (length: number, fill: number) => new Uint8Array(length).fill(fill);
const outcome = (work: Promise<unknown>) =>
  work.then(
    () => "ok",
    (error: unknown) => (error instanceof Error ? error.name : String(error)),
  );

async function open() {
  const disk = new QuotaDisk({ refusal: () => new StoreQuotaError("no room") });
  const backend = createIndexedDbBackend({
    name: "db",
    locks: new SimLocks(),
    database: () => simIndexedDb(disk),
  });
  const session = await backend.open(await backend.acquire());
  await session.resetLog();
  await session.publish(filled(100, 7));
  await session.writeData(0, filled(BLOCK, 1));
  await session.appendLog(filled(100, 1));
  await session.flushLog();
  return { disk, session, flushed: session.logLength() };
}

it("cuts the log without space for the data writes queued before the cut", async () => {
  const { disk, session, flushed } = await open();
  disk.fill();
  await session.appendLog(filled(100_000, 2));
  const flush = outcome(session.flushLog());
  // Another writer's page, queued while the refused transaction runs.
  const page = outcome(session.writeData(BLOCK, filled(16 * BLOCK, 3)));
  expect(await flush).toBe("StoreQuotaError");
  expect(await outcome(session.truncateLog(flushed))).toBe("ok");
  await page;
  expect(await outcome(session.readData([{ offset: BLOCK, length: BLOCK }]))).toBe(
    "StoreQuotaError",
  );
  disk.free();
  await session.appendLog(filled(50, 4));
  await session.flushLog();
  expect([...(await session.readLog(flushed, 50))]).toEqual([...filled(50, 4)]);
  await session.close();
});

it("refuses reads of writes queued behind a refused one, before and after the cut", async () => {
  const { disk, session, flushed } = await open();
  disk.fill();
  const refused = session.writeData(BLOCK, filled(BLOCK, 2));
  const flush = outcome(session.flushLog());
  const behind = session.writeData(2 * BLOCK, filled(BLOCK, 3));
  const second = outcome(session.flushLog());
  await Promise.allSettled([refused, behind]);
  expect([await flush, await second]).toEqual(["StoreQuotaError", "StoreQuotaError"]);
  for (const cut of [false, true]) {
    if (cut) await session.truncateLog(flushed);
    for (const block of [1, 2])
      expect(
        await outcome(session.readData([{ offset: block * BLOCK, length: BLOCK }])),
        `block ${String(block)}, ${cut ? "after" : "before"} the cut`,
      ).toBe("StoreQuotaError");
    expect((await session.readData([{ offset: 0, length: BLOCK }]))[0]?.[0]).toBe(1);
  }
  await session.close();
});

it("publishes no root once space was refused, also after the cut and with room again", async () => {
  const { disk, session, flushed } = await open();
  disk.fill();
  await session.writeData(BLOCK, filled(BLOCK, 2));
  expect(await outcome(session.flushLog())).toBe("StoreQuotaError");
  disk.free();
  await session.truncateLog(flushed);
  // It could name the page that was lost, whose writer was told that it is written.
  expect(await outcome(session.publish(filled(100, 8)))).toBe("StoreQuotaError");
  expect((await session.readRoot())?.[0]).toBe(7);
  await session.close();
});

// Law (contract.ts "Refused space"): a refused call stored nothing, so what the session says of the
// log is still what is stored, and `truncateLog` at the last flushed end still runs.
it("keeps the stored log's end when its reset is refused", async () => {
  const { disk, session, flushed } = await open();
  disk.fill();
  // A page queued before the reset goes into its transaction, and needs room.
  const page = outcome(session.writeData(BLOCK, filled(16 * BLOCK, 3)));
  expect(await outcome(session.resetLog())).toBe("StoreQuotaError");
  expect(await page).toBe("ok");
  expect(session.logLength()).toBe(flushed);
  expect([...(await session.readLog(0, flushed))]).toEqual([...filled(flushed, 1)]);
  expect(await outcome(session.truncateLog(flushed))).toBe("ok");
  expect(await outcome(session.resetLog())).toBe("ok");
  expect(session.logLength()).toBe(0);
  await session.close();
});

it("keeps the stored log's end when a cut is refused", async () => {
  const { disk, session, flushed } = await open();
  await session.appendLog(filled(100, 2));
  await session.flushLog();
  const end = session.logLength();
  // The cut writes the last record again, shorter: a browser may refuse that too.
  disk.fill(-BLOCK);
  expect(await outcome(session.truncateLog(flushed))).toBe("StoreQuotaError");
  expect(session.logLength()).toBe(end);
  expect([...(await session.readLog(flushed, 100))]).toEqual([...filled(100, 2)]);
  disk.free();
  expect(await outcome(session.truncateLog(flushed))).toBe("ok");
  expect(session.logLength()).toBe(flushed);
  await session.close();
});

/**
 * Law (indexeddb.ts `#commit`: a batch returns its charges "on success and every failure path";
 * contract.ts "Refused space"): what waited behind a failed transaction is not stored either, so
 * its memory comes back when that transaction ends, without another call, and every later write,
 * flush and publish rejects with the same error.
 */
describe("writes queued behind a failed transaction", () => {
  const reach = createReach("a queue behind a failure", IDB_FAILED_QUEUE_REACH);
  const turn = () => new Promise<void>((resolve) => setTimeout(resolve, 0));

  it.each(seedsFor("next-idb-failed-queue", [0xfa11, 0xfa12, 0xfa13, 0xfa14, 0xfa15, 0xfa16]))(
    "returns their memory at once and tells every later writer (seed %i)",
    async (seed) => {
      reach.beginHistory();
      const random = mulberry32(seed);
      const refusal = random() < 0.5;
      const failure = refusal ? new StoreQuotaError("no room") : new Error("The platform aborted");
      reach.reach(refusal ? "refused space" : "another failure");
      const inner = simIndexedDb(new SimDisk());
      const memory = countingMemory(Infinity);
      let failing = false;
      let started!: () => void;
      let end!: () => void;
      const running = new Promise<void>((resolve) => (started = resolve));
      const ended = new Promise<void>((resolve) => (end = resolve));
      const backend = createIndexedDbBackend({
        name: "db",
        locks: new SimLocks(),
        memory,
        database: () => ({
          close: () => undefined,
          transaction: async (stores, mode, durability, body) => {
            if (failing && mode === "readwrite") {
              started();
              await ended;
              throw failure;
            }
            await inner.transaction(stores, mode, durability, body);
          },
        }),
      });
      const session = await backend.open(await backend.acquire());
      await session.writeData(0, filled(BLOCK, 1));
      await session.flushLog();
      const before = memory.used;
      failing = true;
      const first = outcome(session.flushLog());
      await running;
      // Whole records only: a shorter append keeps its record's buffer with the session.
      const pages: number[] = [];
      for (let count = 2 + Math.floor(random() * 8); count > 0; count--) {
        if (random() < 0.5) {
          const block = 1 + pages.length * 16;
          pages.push(block);
          reach.reach("data behind it");
          await session.writeData(block * BLOCK, filled(1 + Math.floor(random() * 9000), 2));
        } else {
          reach.reach("log bytes behind it");
          await session.appendLog(filled(LOG_COALESCE_BYTES + Math.floor(random() * 90_000), 3));
        }
        if (random() < 0.5) await turn();
      }
      let full: Promise<string> | null = null;
      if (random() < 0.5) {
        // This one waits for its batch, so it hears of the failure itself.
        reach.reach("a full batch behind it");
        full = outcome(session.writeData(4096 * BLOCK, filled(IDB_BATCH_BYTES, 4)));
        await session.appendLog(filled(LOG_COALESCE_BYTES, 5));
      }
      end();
      expect(await first).toBe(failure.name);
      if (full !== null) expect(await full).toBe(failure.name);
      await turn();
      expect(memory.used - before, "memory of the queued writes").toBe(0);
      expect(await session.dataLength(), "nothing queued counts as stored").toBe(BLOCK);
      for (const write of [
        () => session.writeData(BLOCK, filled(1, 6)),
        () => session.appendLog(filled(1, 6)),
        () => session.flushLog(),
        () => session.publish(filled(1, 6)),
      ])
        await expect(write()).rejects.toBe(failure);
      if (refusal)
        for (const block of pages)
          await expect(session.readData([{ offset: block * BLOCK, length: 1 }])).rejects.toBe(
            failure,
          );
      expect((await session.readData([{ offset: 0, length: BLOCK }]))[0]?.[0]).toBe(1);
      await session.close();
    },
  );

  it("the histories reached every kind of queue and failure", () => {
    reach.assertReached();
  });
});
