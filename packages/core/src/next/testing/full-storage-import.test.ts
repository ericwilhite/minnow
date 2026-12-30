/**
 * Imports and full storage: `importSnapshot()` either replaces the database or leaves it as it was.
 *
 * Law (docs, storage, "When storage is full" and "Relaxed durability"): `StoreQuotaError` means that
 * nothing changed. An import is not among the ways to lose a relaxed commit, so one that would drop
 * commits storage has not taken yet is refused before it starts.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import { fullStorageTiming } from "../owner/full-storage-timing.js";
import { DatabaseReplacedError, ImportNotPublishedError } from "../owner/errors.js";
import { OwnerServer } from "../owner/server.js";
import { StoreQuotaError } from "../storage/contract.js";
import { FullStorageWorld } from "./full-storage.test-support.js";

vi.setConfig({ testTimeout: 300_000 });

const TIMING = { ...fullStorageTiming };
beforeEach(() => {
  vi.spyOn(console, "error").mockImplementation(() => undefined);
  Object.assign(fullStorageTiming, { probeMs: 10, probeMaxMs: 40, restartMs: 200 });
});
afterEach(() => {
  Object.assign(fullStorageTiming, TIMING);
  vi.restoreAllMocks();
});

type Store = "OPFS" | "IndexedDB";
const ids = async (db: MinnowDatabaseClient): Promise<number[]> =>
  (await db.query<{ id: number }>("SELECT id FROM t ORDER BY id")).rows().map((row) => row.id);
const outcome = (work: Promise<unknown>): Promise<unknown> =>
  work.then(
    () => null,
    (error: unknown) => error,
  );
const insert = (db: MinnowDatabaseClient, id: number) =>
  db.execute(`INSERT INTO t VALUES (${String(id)}, repeat('x', 400))`);
const CREATE = "CREATE TABLE t (id INTEGER PRIMARY KEY, b TEXT)";
const range = (from: number, count: number) => Array.from({ length: count }, (_, k) => from + k);

/** A snapshot of another database, with rows this one does not have. */
async function otherSnapshot(): Promise<{ bytes: Uint8Array; rows: number[] }> {
  const db = await new FullStorageWorld({ store: "OPFS", durability: "strict" }).page();
  await db.execute(CREATE);
  const rows = range(5_000, 60);
  for (const id of rows) await insert(db, id);
  const bytes = await db.exportSnapshot();
  await db.close();
  return { bytes, rows };
}

const cases = (["OPFS", "IndexedDB"] as const).flatMap((store) =>
  (["strict", "relaxed"] as const).map((durability) => ({ store, durability })),
);

it("a live query opened after the database was replaced says so in its snapshot; it never throws", async () => {
  const other = await otherSnapshot();
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const [db, beside] = [world.tab().db, world.tab().db];
  await db.execute(CREATE);
  const early = [db, beside].map((client) => client.liveQuery("SELECT id FROM t"));
  await beside.query("SELECT id FROM t");
  await db.importSnapshot(other.bytes);
  await expect.poll(() => outcome(beside.query("SELECT 1"))).toBeInstanceOf(DatabaseReplacedError);
  const late = [db, beside].map((client) => client.liveQuery("SELECT id FROM t"));
  for (const live of [...early, ...late]) {
    const stop = live.subscribe(() => undefined);
    await expect.poll(() => live.getSnapshot().status).toBe("error");
    expect(live.getSnapshot()).toHaveProperty("error.code", "MINNOW_DATABASE_REPLACED");
    stop();
  }
  for (const client of [db, beside])
    expect(await outcome(client.onKeyChanges(() => undefined))).toBeInstanceOf(
      DatabaseReplacedError,
    );
  await db.close();
  await beside.close();
});

it.each(cases)(
  "replaces everything or nothing when any write of an import is refused ($store, $durability)",
  async ({ store, durability }) => {
    const other = await otherSnapshot();
    const seen = { refused: 0, imported: 0 };
    for (let at = 0; seen.imported === 0; at++) {
      const world = new FullStorageWorld({ store, durability, seed: at, tear: at % 2 === 1 });
      const page = await world.page();
      await page.execute(CREATE);
      const rows = range(1, 12);
      for (const id of rows) await insert(page, id);
      // Acknowledged just now: under relaxed durability the last ones are in memory only.
      let growths = 0;
      world.disk.onGrow = () => {
        if (growths++ === at) world.disk.fill();
      };
      let db = page;
      const error = await outcome(db.importSnapshot(other.bytes));
      if (error === null) {
        await db.close(); // The client of the replaced database has ended.
        world.disk.onGrow = null;
        world.disk.free(); // An IndexedDB database needs a few bytes to open.
        db = await world.page();
      }
      const reached = growths > at;
      const label = `refused at growing write ${String(at)}: ${String(error)}`;
      if (error !== null && !(error instanceof ImportNotPublishedError))
        expect(error, label).toBeInstanceOf(StoreQuotaError);
      const expected = error === null ? other.rows : rows;
      expect(await ids(db), label).toEqual(expected);
      if (reached) seen.refused += 1;
      else seen.imported += 1;
      // It stays so once writes work again, and after a power loss.
      world.disk.onGrow = null;
      world.disk.free();
      await expect.poll(() => outcome(insert(db, 9_000)), { timeout: 30_000 }).toBeNull();
      await db.close();
      world.powerLoss();
      const again = await world.page();
      expect(await ids(again), `${label}, reopened`).toEqual([...expected, 9_000]);
      await again.close();
    }
    expect(seen.refused).toBeGreaterThan(3);
  },
);

const refusedCases = (["OPFS", "IndexedDB"] as const).flatMap((store: Store) =>
  (["page", "tabs"] as const).flatMap((kind) =>
    (["a snapshot", "garbage"] as const).map((input) => ({ store, kind, input })),
  ),
);
it.each(refusedCases)(
  "keeps commits that are not stored yet when an import is asked for ($store, $kind, $input)",
  async ({ store, kind, input }) => {
    const other = await otherSnapshot();
    const world = new FullStorageWorld({ store, durability: "relaxed" });
    const db = kind === "page" ? await world.page() : world.tab().db;
    // Tabs: another one watches the same database, and must not notice.
    const second = kind === "page" ? null : world.tab().db;
    await db.execute(CREATE);
    await insert(db, 1);
    if (second !== null) expect(await ids(second)).toEqual([1]);
    world.disk.fill();
    let next = 2;
    while ((await outcome(insert(db, next))) === null) next += 1;
    const rows = range(1, next - 1);
    expect(await ids(db)).toEqual(rows);
    const bytes = input === "garbage" ? new Uint8Array([1, 2, 3, 4, 5, 6, 7, 8]) : other.bytes;
    const error = await outcome(db.importSnapshot(bytes));
    expect(error).toBeInstanceOf(StoreQuotaError);
    expect(String(error)).toMatch(/import did not start.*commits that are not stored yet/s);
    expect(await ids(db)).toEqual(rows);
    // With room again they are stored, and the import works.
    world.disk.free();
    await expect.poll(() => outcome(insert(db, 9_000)), { timeout: 30_000 }).toBeNull();
    expect(await ids(db)).toEqual([...rows, 9_000]);
    if (input === "a snapshot") {
      await db.importSnapshot(other.bytes);
      await second?.close();
      const reopened = kind === "page" ? null : world.tab().db;
      if (reopened !== null) expect(await ids(reopened)).toEqual(other.rows);
      await reopened?.close();
    }
    await second?.close();
    await db.close();
  },
);

it.each([
  ["a commit", (db: MinnowDatabaseClient) => insert(db, 2)],
  // Refused before it made any commit: every commit is stored, and there is still no room.
  ["compact()", (db: MinnowDatabaseClient) => db.compact()],
] as const)(
  "refuses an import of a full strict database before another tab loses its connection (%s)",
  async (_, refused) => {
    const other = await otherSnapshot();
    const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
    const db = world.tab().db;
    const second = world.tab().db;
    await db.execute(CREATE);
    await insert(db, 1);
    world.disk.fill();
    expect(await outcome(refused(db))).toBeInstanceOf(StoreQuotaError);
    const reader = await second.transaction(
      async (transaction) => {
        const before = (await transaction.query("SELECT id FROM t")).rows().length;
        const error = await outcome(db.importSnapshot(other.bytes));
        expect(error).toBeInstanceOf(StoreQuotaError);
        expect(String(error)).toMatch(/import did not start/);
        expect(String(error)).not.toMatch(/not stored yet/);
        return [before, (await transaction.query("SELECT id FROM t")).rows().length];
      },
      { readOnly: true },
    );
    expect(reader).toEqual([1, 1]);
    await second.close();
    await db.close();
  },
);

it("keeps a commit acknowledged while the import was already disconnecting the other tabs", async () => {
  const other = await otherSnapshot();
  const world = new FullStorageWorld({ store: "OPFS", durability: "relaxed" });
  const db = world.tab().db;
  const second = world.tab().db;
  await db.execute(CREATE);
  await insert(db, 1);
  expect(await ids(second)).toEqual([1]);
  // The import passed its first check; the other tabs are not disconnected yet.
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its own `this` below
  const reserve = OwnerServer.prototype.reserveReplacement;
  const spy = vi
    .spyOn(OwnerServer.prototype, "reserveReplacement")
    .mockImplementationOnce(async function (this: OwnerServer, ...args) {
      world.disk.fill();
      await insert(second, 2);
      await reserve.apply(this, args);
    });
  const error = await outcome(db.importSnapshot(other.bytes));
  expect(spy).toHaveBeenCalledTimes(1);
  expect(error).toBeInstanceOf(StoreQuotaError);
  expect(String(error)).toMatch(/import did not start.*commits that are not stored yet/s);
  expect(await ids(db)).toEqual([1, 2]);
  world.disk.free();
  await expect.poll(() => outcome(insert(db, 3)), { timeout: 30_000 }).toBeNull();
  await db.close();
  await second.close();
  world.powerLoss();
  const again = await world.page();
  expect(await ids(again)).toEqual([1, 2, 3]);
  await again.close();
});
