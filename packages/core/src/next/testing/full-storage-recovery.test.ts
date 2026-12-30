/**
 * Recovery after failed root flushes, abrupt kills before root flush, refused schema changes, and
 * partial identity writes under full storage.
 *
 * Law:
 * - Docs, storage, "When storage is full": no committed row is lost, reads keep answering from the
 *   rows committed so far, and writes work again once there is room.
 * - Strict durability (docs, storage): what a statement answered from after a reopen is stored. A
 *   power loss afterwards takes nothing of it away, and the database opens.
 *   (storage/contract.ts guarantee 8.) An open therefore flushes the roots and the log it reads: the
 *   tab that wrote them may have been killed, or refused, just before its own flush.
 */
import { beforeEach, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { StoreQuotaError } from "../storage/contract.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { QuotaDisk } from "../storage/quota-disk.test-support.js";
import { SimLocks } from "../storage/sim-disk.js";

vi.setConfig({ testTimeout: 60_000 });
beforeEach(() => {
  vi.spyOn(console, "error").mockImplementation(() => undefined);
});

type Step = Parameters<QuotaDisk["step"]>;

/** Fails the flushes of the files that `fails` names, without a trace on the disk itself. */
class FlushFaultDisk extends QuotaDisk {
  fails: ((file: string) => Error | null) | null = null;
  /** True once the process that uses the disk was killed: nothing it does reaches it. */
  dead: (() => boolean) | null = null;

  override step(...[state, operation]: Step): void {
    if (this.dead?.() === true) throw new Error("killed");
    if (operation === null && this.fails !== null) {
      const file = [...this.files].find(([, each]) => each === state)?.[0] ?? "?";
      const error = this.fails(file);
      if (error !== null) throw error;
    }
    super.step(state, operation);
  }
}

function open(disk: QuotaDisk, locks: SimLocks, durability: "strict" | "relaxed" = "strict") {
  return MinnowDatabase.open({
    backend: createOpfsBackend({
      name: "db",
      locks,
      directory: {
        getFileHandle: async (name) => ({
          createSyncAccessHandle: async () => disk.open(name, true),
        }),
      },
    }),
    durability,
  });
}

const refused = (work: Promise<unknown>): Promise<unknown> =>
  work.then(
    () => null,
    (error: unknown) => error,
  );

const ids = async (db: MinnowDatabase): Promise<number[]> =>
  Array.from(await db.query<{ id: number }>("SELECT id FROM t ORDER BY id")).map((row) => row.id);

/** What a crash keeps of an unflushed write differs by seed: some of these lose it. */
const SEEDS = Array.from({ length: 12 }, (_, index) => index + 1);

it("opens after a power loss that follows a root whose flush failed", async () => {
  for (const seed of SEEDS) {
    const disk = new FlushFaultDisk({ seed });
    const locks = new SimLocks();
    let db = await open(disk, locks);
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    await db.execute("INSERT INTO t VALUES (1), (2)");
    // The third root of a compaction is the one that starts a new log.
    let roots = 0;
    disk.fails = (file) =>
      file.startsWith("root-") && ++roots === 3
        ? new DOMException("The quota has been exceeded.", "QuotaExceededError")
        : null;
    expect(await refused(db.compact())).toBeInstanceOf(Error);
    expect(roots, "the fault was met").toBeGreaterThanOrEqual(3);
    disk.fails = null;
    await db.close().catch(() => undefined);
    // The page is loaded again, and goes on writing.
    db = await open(disk, locks);
    await db.execute("INSERT INTO t VALUES (3)");
    disk.powerLoss();
    const after = await open(disk, new SimLocks());
    expect(await ids(after), `seed ${String(seed)}`).toEqual([1, 2, 3]);
    await after.close();
  }
});

it("opens after a power loss that follows a tab killed before it flushed a root", async () => {
  for (const seed of SEEDS) {
    const disk = new FlushFaultDisk({ seed });
    let db = await open(disk, new SimLocks());
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    await db.execute("INSERT INTO t VALUES (1), (2)");
    // From the flush of the root that starts a new log on, this process stores nothing more.
    let roots = 0;
    disk.fails = (file) =>
      roots >= 3 || (file.startsWith("root-") && ++roots === 3) ? new Error("killed") : null;
    disk.dead = () => roots >= 3;
    expect(await refused(db.compact())).toBeInstanceOf(Error);
    expect(roots, "it was killed there").toBe(3);
    await db.close().catch(() => undefined);
    disk.fails = null;
    disk.dead = null;
    db = await open(disk, new SimLocks());
    await db.execute("INSERT INTO t VALUES (3)");
    disk.powerLoss();
    const after = await open(disk, new SimLocks());
    expect(await ids(after), `seed ${String(seed)}`).toEqual([1, 2, 3]);
    await after.close();
  }
});

it("keeps through a power loss a row that a strict database showed after a reopen", async () => {
  for (const seed of SEEDS) {
    const disk = new FlushFaultDisk({ seed });
    const locks = new SimLocks();
    let db = await open(disk, locks);
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    disk.fails = (file) => (file === "log" ? new DOMException("I/O error", "UnknownError") : null);
    expect(await refused(db.execute("INSERT INTO t VALUES (1)"))).toBeInstanceOf(Error);
    disk.fails = null;
    await db.close().catch(() => undefined);
    db = await open(disk, locks);
    const shown = await ids(db);
    disk.powerLoss();
    const after = await open(disk, new SimLocks());
    expect(await ids(after), `seed ${String(seed)}`).toEqual(shown);
    await after.close();
  }
});

it("reads with the stored schema after a schema change was refused", async () => {
  const disk = new QuotaDisk({ tear: true });
  const db = await open(disk, new SimLocks());
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, b TEXT)");
  await db.execute("INSERT INTO t VALUES (1, 'x')");
  disk.fill();
  // The first refusal is the one whose change was already applied in memory.
  expect(await refused(db.execute("DROP TABLE t"))).toBeInstanceOf(StoreQuotaError);
  expect(await ids(db)).toEqual([1]);
  expect(await refused(db.execute("CREATE TABLE u (id INTEGER)"))).toBeInstanceOf(StoreQuotaError);
  expect(await refused(db.query("SELECT * FROM u"))).toMatchObject({ sqlState: "42P01" });
  expect((await db.catalog()).tables.map((table) => table.name)).toEqual(["t"]);
  await db.close();
});

it("reserves both identity slots after a create whose first bytes were refused in part", async () => {
  const disk = new QuotaDisk({ tear: true });
  const locks = new SimLocks();
  disk.fill(100);
  expect(await refused(open(disk, locks))).toBeInstanceOf(StoreQuotaError);
  disk.free();
  const db = await open(disk, locks);
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  await db.execute("INSERT INTO t VALUES (1)");
  await db.close();
  // The next owner's identity goes to the other slot, which a full disk could not add.
  disk.fill();
  const again = await open(disk, locks);
  expect(await ids(again)).toEqual([1]);
  await again.close();
});

it.each(["root-0", "root-1", "log"])(
  "refuses an open that cannot store what it read of %s, and shows it once it can",
  async (name) => {
    const disk = new FlushFaultDisk();
    const locks = new SimLocks();
    let db = await open(disk, locks);
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    await db.execute("INSERT INTO t VALUES (1)");
    await db.compact();
    await db.execute("INSERT INTO t VALUES (2)");
    await db.close();
    disk.fails = (file) =>
      file === name ? new DOMException("The quota has been exceeded.", "QuotaExceededError") : null;
    expect(await refused(open(disk, locks))).toBeInstanceOf(StoreQuotaError);
    disk.fails = (file) => (file === name ? new DOMException("I/O error", "UnknownError") : null);
    expect(await refused(open(disk, locks))).toMatchObject({ name: "UnknownError" });
    disk.fails = null;
    db = await open(disk, locks);
    expect(await ids(db)).toEqual([1, 2]);
    await db.close();
  },
);
