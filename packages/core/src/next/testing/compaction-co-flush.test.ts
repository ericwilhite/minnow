/**
 * Compaction after one transaction indexed several tables. No root can name one of those indexes
 * without the others, so none of the tables can flush alone: compaction flushes them together.
 *
 * Law (docs, storage, "Automatic maintenance & compacting storage"): `compact()` flushes what is
 * in memory, rewrites sparse groups, recycles the log and changes no rows, and a second call with
 * no writes in between rewrites nothing. A crash at any step of it loses no committed row.
 */
import { expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { SimDisk } from "../storage/sim-disk.js";
import { Harness, powerLossImage } from "../write/test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });

const ROWS = 40;
const KEPT = 10;

type Tuning = ConstructorParameters<typeof Harness>[4];

async function open(disk: SimDisk, memtableRows?: number, tuning?: Tuning) {
  const harness = new Harness("strict", "sim", memtableRows, disk, tuning);
  const owner = await publicOwner({ core: new StorageCore(undefined, undefined, harness) });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  return { path: owner.core.harness.path, db, close: () => owner.close() };
}
type Db = MinnowDatabaseClient;

const values = (from: number, count: number) =>
  Array.from({ length: count }, (_, k) => ({ id: from + k, v: (from + k) % 7 }));

/** Tables with rows in memory only, all indexed by one transaction, then mostly deleted. */
async function indexTogether(db: Db, tables: readonly string[]): Promise<void> {
  for (const table of tables) {
    await db.execute(`CREATE TABLE ${table} (id INTEGER PRIMARY KEY, v INTEGER)`);
    await db.insert(table, values(1, ROWS));
  }
  await db.transaction(async (tx) => {
    for (const table of tables) await tx.execute(`CREATE INDEX ${table}_v ON ${table} (v)`);
  });
  for (const table of tables) await db.execute(`DELETE FROM ${table} WHERE id > ${String(KEPT)}`);
}

/** Every table by scan and by its new index, and the storage's own checks. */
async function verify(db: Db, tables: readonly string[], extra: number[] = []): Promise<void> {
  const ids = [...values(1, KEPT).map((row) => row.id), ...extra];
  for (const table of tables) {
    const scanned = (await db.query<{ id: number }>(`SELECT id FROM ${table} ORDER BY id`)).rows();
    expect(
      scanned.map((row) => row.id),
      table,
    ).toEqual(ids);
    for (const v of [0, 3]) {
      const sql = `SELECT id FROM ${table} WHERE v = ${String(v)} ORDER BY id`;
      const found = (await db.query<{ id: number }>(sql)).rows().map((row) => row.id);
      expect(found, table).toEqual(ids.filter((id) => id % 7 === v));
    }
  }
  expect(await db.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
}

for (const tables of [
  ["a", "b"],
  ["a", "b", "c"],
])
  it(`compacts ${String(tables.length)} tables indexed in one transaction, then does no work`, async () => {
    const disk = new SimDisk();
    const { db, close } = await open(disk);
    try {
      await indexTogether(db, tables);
      const report = await db.compact();
      expect(report.tablesCompacted).toBe(tables.length);
      expect(await db.storageStats()).toMatchObject({ frozenMemtables: 0, logBytes: 0 });
      await verify(db, tables);
      const { steps } = disk;
      expect(await db.compact()).toMatchObject({ tablesCompacted: 0, indexRunsMerged: 0 });
      expect(disk.steps, "a second compact() wrote").toBe(steps);
    } finally {
      await close();
    }
  });

it("compacts one named table with the tables that hold it back", async () => {
  const { db, close } = await open(new SimDisk());
  try {
    await indexTogether(db, ["a", "b", "c"]);
    const report = await db.compact({ tableName: "b" });
    expect(report).toMatchObject({ tablesCompacted: 1, groupsRewritten: 1 });
    expect((await db.storageStats()).frozenMemtables).toBe(0);
    await verify(db, ["a", "b", "c"]);
  } finally {
    await close();
  }
});

it("follows a chain of transactions that each indexed two tables", async () => {
  const { db, close } = await open(new SimDisk());
  try {
    await indexTogether(db, ["a", "b"]);
    await db.execute("CREATE TABLE c (id INTEGER PRIMARY KEY, v INTEGER)");
    await db.insert("c", values(1, KEPT));
    await db.transaction(async (tx) => {
      await tx.execute("CREATE INDEX b_id_v ON b (id, v)");
      await tx.execute("CREATE INDEX c_v ON c (v)");
    });
    await db.compact();
    expect(await db.storageStats()).toMatchObject({ frozenMemtables: 0, logBytes: 0 });
    await verify(db, ["a", "b", "c"]);
  } finally {
    await close();
  }
});

it("lets a writer in beside it", async () => {
  const tables = ["a", "b", "c"];
  const { db, close } = await open(new SimDisk());
  try {
    await indexTogether(db, tables);
    const extra = [101, 102, 103, 104];
    await Promise.all([
      db.compact(),
      ...tables.map(async (table) => {
        for (const id of extra) await db.insert(table, values(id, 1));
      }),
    ]);
    await verify(db, tables, extra);
    await db.compact();
    expect(await db.storageStats()).toMatchObject({ frozenMemtables: 0, logBytes: 0 });
    await verify(db, tables, extra);
  } finally {
    await close();
  }
});

it("loses no row to a power cut at any step of the shared flush, or before any later sync", async () => {
  const tables = ["a", "b", "c"];
  const disk = new SimDisk();
  const { path, db, close } = await open(disk);
  const images: SimDisk[] = [];
  let flushing = 0;
  try {
    await indexTogether(db, tables);
    const { flushes } = path.maintenance;
    const step = disk.step.bind(disk);
    disk.step = (state, operation) => {
      // Between syncs only which unsynced writes survive differs.
      const shared = path.maintenance.flushes === flushes;
      if (shared) flushing += 1;
      if (shared || operation === null) images.push(powerLossImage(disk));
      step(state, operation);
    };
    await db.compact();
    disk.step = step;
    images.push(powerLossImage(disk));
  } finally {
    await close();
  }
  expect(flushing, "steps before the shared flush published").toBeGreaterThan(20);
  for (const image of images) {
    const { db, close } = await open(image);
    try {
      await verify(db, tables);
      await db.compact();
      expect(await db.storageStats()).toMatchObject({ frozenMemtables: 0, logBytes: 0 });
      await verify(db, tables);
    } finally {
      await close();
    }
  }
});

it("rewrites in the background a table that another table's index build holds back", async () => {
  const memtableRows = 8;
  const { path, db, close } = await open(new SimDisk(), memtableRows, {
    merges: { mode: "manual" },
    compaction: { mode: "auto", minSparseGroupRows: 1, minSmallGroupRun: 2 },
  });
  try {
    for (const table of ["a", "b"])
      await db.execute(`CREATE TABLE ${table} (id INTEGER PRIMARY KEY, v INTEGER)`);
    await db.insert("a", values(1, memtableRows));
    await path.quiesce();
    await db.execute("DELETE FROM a WHERE id > 2 AND id <= 8");
    await db.insert("a", values(9, memtableRows));
    await db.transaction(async (tx) => {
      // The first row freezes the full memtable, whose flush folds the deletions: the first group
      // is sparse, and no pass can start before this transaction ends.
      const { flushes } = path.maintenance;
      await tx.insert("a", values(17, 1));
      while (path.maintenance.flushes === flushes)
        await new Promise((resolve) => setTimeout(resolve, 1));
      await tx.insert("b", values(1, 2));
      await tx.execute("CREATE INDEX a_v ON a (v)");
      await tx.execute("CREATE INDEX b_v ON b (v)");
    });
    expect(path.maintenance.groupsCreatedByCompaction).toBe(0);
    await expect
      .poll(() => path.maintenance.groupsCreatedByCompaction, { timeout: 5_000 })
      .toBeGreaterThan(0);
    const rows = (await db.query<{ id: number }>("SELECT id FROM a ORDER BY id")).rows();
    expect(rows.map((row) => row.id)).toEqual([1, 2, 9, 10, 11, 12, 13, 14, 15, 16, 17]);
    expect(await db.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
  } finally {
    await close();
  }
});
