/**
 * What the review of the "open stores what it trusts" change found. `it.fails`: not fixed yet; make
 * it a plain `it` with the fix.
 *
 * Law:
 * - Docs, storage, "When storage is full": Minnow keeps answering reads. After a `SpaceFailedError`
 *   with `storageFull` it "reopens the database by itself, in the page as in a worker, so the next
 *   query works".
 * - owner/api.ts: every request resolves or rejects; docs, snapshots: an import that fails leaves the
 *   database as it was.
 * - storage/contract.ts guarantee 8: the log that a session reads, its headers included, is durable
 *   by the time it answers.
 */
import { beforeEach, expect, it, vi } from "vitest";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { SimDisk, SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import { FullStorageWorld } from "./full-storage.test-support.js";

vi.setConfig({ testTimeout: 60_000 });
beforeEach(() => {
  vi.spyOn(console, "error").mockImplementation(() => undefined);
});

/** Compacts new rows twice, each refused as it flushes their root, and reads after each. */
async function readAfterTwoRefusals(kind: "page" | "worker"): Promise<unknown[]> {
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const db: MinnowDatabaseClient = kind === "page" ? await world.page() : world.tab().db;
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  const answers: unknown[] = [];
  for (const id of [1, 2]) {
    await db.execute(`INSERT INTO t VALUES (${String(id)})`);
    const seen = { refused: false }; // Set from the disk's callback.
    world.disk.onFlush = (file) => {
      if (seen.refused || !file.startsWith("root-")) return false;
      seen.refused = true;
      throw new DOMException("The quota has been exceeded.", "QuotaExceededError");
    };
    // The owner may be replaced before its answer comes: then the session is lost instead.
    await expect(db.compact()).rejects.toBeInstanceOf(Error);
    expect(seen.refused, "a root's flush was refused").toBe(true);
    answers.push(
      await db.query<{ id: number }>("SELECT id FROM t ORDER BY id").then(
        (result) => result.rows().map((row) => row.id),
        (error: unknown) => String(error),
      ),
    );
  }
  world.disk.onFlush = null;
  await db.close().catch(() => undefined);
  return answers;
}

it("answers the next query after each of two refusals in a row (worker)", async () => {
  expect(await readAfterTwoRefusals("worker")).toEqual([[1], [1, 2]]);
});

// The page keeps the failed owner until `restartMs` after its start: 5 s without any read.
it.fails("answers the next query after each of two refusals in a row (page)", async () => {
  expect(await readAfterTwoRefusals("page")).toEqual([[1], [1, 2]]);
});

it("reopens at once after each of two imports that ended their owner", async () => {
  // `Owner.onReopenDue`: only a failure for full storage waits for `soonest`.
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  let refuse = false;
  world.wrap = (backend) => ({
    fence: backend.fence,
    acquire: (options) => backend.acquire(options),
    scratch: (lease) => backend.scratch(lease),
    open: async (lease) => {
      // The import opens the store again on its own lease, and then the page does.
      if (refuse) {
        refuse = false;
        throw new DOMException("The disk failed", "UnknownError");
      }
      return backend.open(lease);
    },
  });
  const db = await world.page();
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  await db.execute("INSERT INTO t VALUES (1)");
  const bytes = await db.exportSnapshot();
  bytes.fill(255, bytes.length >> 1); // Refused before it replaces anything.
  for (let time = 0; time < 2; time++) {
    refuse = true;
    await expect(db.importSnapshot(bytes)).rejects.toBeInstanceOf(Error);
    expect(refuse, "the reopen was refused").toBe(false);
    const since = performance.now();
    expect((await db.query<{ id: number }>("SELECT id FROM t")).rows()).toEqual([{ id: 1 }]);
    expect(performance.now() - since, `time ${String(time)}`).toBeLessThan(3_000);
  }
  await db.close();
});

/** What `work` answered: its value, its error, or that no answer came. */
const answered = async (work: Promise<unknown>): Promise<string> => {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<string>((resolve) => {
    timer = setTimeout(() => resolve("no answer"), 2_000);
  });
  const end = work.then(
    () => "ok",
    (error: unknown) => String(error),
  );
  try {
    return await Promise.race([end, late]);
  } finally {
    clearTimeout(timer);
  }
};

// The import reserves the database after it waited for relaxed commits (`importable`). An export
// that opened meanwhile makes it fail, and then `Connection.#snapshotRequest` keeps the reservation
// because that export is active, whose own steps the reservation refuses.
it.fails("goes on after an import that met an export opened while it waited", async () => {
  const world = new FullStorageWorld({ store: "OPFS", durability: "relaxed" });
  let held: Promise<void> | null = null;
  world.wrap = (backend) => ({
    fence: backend.fence,
    acquire: (options) => backend.acquire(options),
    scratch: (lease) => backend.scratch(lease),
    open: async (lease) => {
      const session = await backend.open(lease);
      const flush = session.flushLog.bind(session);
      session.flushLog = async () => {
        await held;
        await flush();
      };
      return session;
    },
  });
  const db = await world.page();
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  const bytes = await db.exportSnapshot();
  let release!: () => void;
  held = new Promise((resolve) => {
    release = resolve;
  });
  await db.execute("INSERT INTO t VALUES (1)");
  const imported = answered(db.importSnapshot(bytes)); // Waits until the row is stored.
  const parts = db.exportSnapshotStream();
  await parts.next();
  release();
  expect(await imported).toContain("active snapshot");
  await answered(parts.return());
  const read = await answered(db.query("SELECT id FROM t"));
  void db.close().catch(() => undefined);
  expect(read).toBe("ok");
});

// `IdbLease.write` marks the lease for writes to the `log` store; headers are in `meta`.
it.fails("stores a log header that an earlier session of the IndexedDB lease left", async () => {
  for (let seed = 1; seed <= 20; seed++) {
    const disk = new SimDisk({ seed });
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
    await session.appendLog(Uint8Array.of(1, 2, 3));
    await session.flushLog();
    await session.writeLogHeader(1, Uint8Array.of(9));
    await session.close(); // Without the flush.
    const shown = await (await first.open(lease)).readLogHeaders();
    disk.powerLoss();
    const next = backend();
    const kept = await (await next.open(await next.acquire())).readLogHeaders();
    expect(kept, `seed ${String(seed)}`).toEqual(shown);
  }
});
