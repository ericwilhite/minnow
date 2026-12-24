/**
 * An IndexedDB session after the browser refused it space. One transaction holds many writers'
 * queued bytes, so a refusal loses writes whose calls had already returned.
 *
 * Law (storage/contract.ts "Refused space"): the refused writes and those queued behind them were
 * not stored, and reading them says so, never zeros or damage; cutting the log needs no space,
 * whatever else is queued; after the cut the log goes on, and no root is published any more.
 */
import { expect, it } from "vitest";
import { StoreQuotaError } from "./contract.js";
import { createIndexedDbBackend } from "./indexeddb.js";
import { QuotaDisk } from "./quota-disk.test-support.js";
import { SimLocks } from "./sim-disk.js";
import { simIndexedDb } from "./sim-idb.js";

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
