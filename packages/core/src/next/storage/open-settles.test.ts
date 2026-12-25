/**
 * Law (storage/contract.ts guarantee 8): the roots and the log that a session reads are durable by
 * the time it answers; if they cannot be made durable, the read rejects, every time.
 */
import { expect, it } from "vitest";
import { ROOT_SLOT_MAX_BYTES } from "../durable-format.js";
import { DATA_ALIGN, type StoreSession } from "./contract.js";
import { FILE_NAMES, FileStoreSession } from "./file-store.js";
import { createIndexedDbBackend } from "./indexeddb.js";
import { encodeRootSlot } from "./root-slot.js";
import { SimDisk, SimLocks } from "./sim-disk.js";
import { simIndexedDb } from "./sim-idb.js";

const ROOT = Uint8Array.of(1, 2, 3);
/** What a power loss keeps of an unflushed write differs by seed: some of these lose it. */
const SEEDS = Array.from({ length: 12 }, (_, index) => index + 1);

/** A disk whose steps on the files that `fails` names fail, before they do anything. */
class FaultDisk extends SimDisk {
  fails: ((file: string, flush: boolean) => boolean) | null = null;
  override step(...[state, operation]: Parameters<SimDisk["step"]>): void {
    const file = [...this.files].find(([, each]) => each === state)?.[0] ?? "?";
    if (this.fails?.(file, operation === null) === true)
      throw new DOMException("The disk failed", "UnknownError");
    super.step(state, operation);
  }
}

function fileSession(disk: SimDisk): FileStoreSession {
  const [log, data, root0, root1] = FILE_NAMES.map((name) => disk.open(name, true));
  if (!log || !data || !root0 || !root1) throw new Error("A file is missing");
  return new FileStoreSession({ log, data, roots: [root0, root1] }, 1, () => undefined);
}

const reads: ReadonlyArray<
  readonly [name: string, file: RegExp, read: (session: StoreSession) => Promise<unknown>]
> = [
  ["readRoot", /^root-/u, (session) => session.readRoot()],
  ["readPreviousRoot", /^root-/u, (session) => session.readPreviousRoot()],
  ["readRootSlot", /^root-/u, (session) => session.readRootSlot?.(0) ?? Promise.resolve(null)],
  ["readLogHeaders", /^log$/u, (session) => session.readLogHeaders()],
];

it.each(reads)("%s rejects again while the flush goes on failing", async (_, file, read) => {
  const disk = new FaultDisk();
  await fileSession(disk).publish(ROOT);
  disk.kill();
  const session = fileSession(disk);
  disk.fails = (name, flush) => flush && file.test(name);
  for (let time = 0; time < 3; time++)
    await expect(read(session), `time ${String(time)}`).rejects.toThrow("The disk failed");
  disk.fails = null;
  await expect(read(session)).resolves.toBeDefined();
});

it("does not show a root whose own flush failed until it is stored", async () => {
  for (const seed of SEEDS) {
    const disk = new FaultDisk({ seed });
    const session = fileSession(disk);
    expect(await session.readRoot()).toBeNull();
    await session.writeData(0, new Uint8Array(DATA_ALIGN));
    disk.fails = (file, flush) => flush && file.startsWith("root-");
    await expect(session.publish(ROOT)).rejects.toThrow("The disk failed");
    // An import asks this session whether its root was published.
    await expect(session.readRoot()).rejects.toThrow("The disk failed");
    disk.fails = null;
    expect(await session.readRoot()).toEqual(ROOT);
    disk.powerLoss();
    expect(await fileSession(disk).readRoot(), `seed ${String(seed)}`).toEqual(ROOT);
  }
});

it("stores the sibling that stands in for an oversized slot", async () => {
  for (const seed of SEEDS) {
    const disk = new SimDisk({ seed });
    const torn = disk.open("root-0", true);
    torn.write(new Uint8Array(ROOT_SLOT_MAX_BYTES + 1), { at: 0 });
    torn.flush();
    disk.open("root-1", true).write(encodeRootSlot(1, ROOT), { at: 0 });
    disk.kill();
    expect(await fileSession(disk).readRootSlot(0)).toBeNull();
    disk.powerLoss();
    expect(await fileSession(disk).readRoot(), `seed ${String(seed)}`).toEqual(ROOT);
  }
});

it("stores the log of an IndexedDB lease whose last flush failed", async () => {
  for (const seed of SEEDS) {
    const disk = new FaultDisk({ seed });
    const backend = () =>
      createIndexedDbBackend({
        name: "db",
        locks: new SimLocks(),
        database: async () => simIndexedDb(disk),
      });
    const first = backend();
    const lease = await first.acquire();
    const session = await first.open(lease);
    await session.resetLog();
    await session.appendLog(ROOT);
    expect(await session.readLog(0, 3)).toEqual(ROOT); // Commits the append, relaxed.
    disk.fails = (_, flush) => !flush;
    await expect(session.flushLog()).rejects.toThrow();
    disk.fails = null;
    await session.close().catch(() => undefined);
    const second = await first.open(lease);
    await second.readLogHeaders();
    expect(await second.readLog(0, 3)).toEqual(ROOT);
    disk.powerLoss();
    const next = backend();
    const after = await next.open(await next.acquire());
    expect(after.logLength(), `seed ${String(seed)}`).toBe(3);
  }
});
