/**
 * A relaxed DROP that a power loss takes back, while a root below it is published.
 *
 * Law: relaxed durability may lose the last commits, each whole (docs, storage, durability;
 * access/write-path.ts), so losing the DROP brings its table or sequence back as it was: rows,
 * index entries, and a sequence that never gives a value again. The root published meanwhile
 * claims an LSN below the DROP, so it still names both and must have them as they were.
 *
 * Pinned: the flush of another table is held just before it chooses its root, the DROP commits
 * there with the log's sync held back, and power is lost at the root's switch. The dropped table
 * is in no root yet, or in one made before its index was, which the root then must not claim.
 */
import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { SimDisk } from "../storage/sim-disk.js";
import { Harness, powerLossImage } from "../write/test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

const MEMTABLE_ROWS = 16;

async function client(harness: Harness) {
  const owner = await publicOwner({ core: new StorageCore(undefined, undefined, harness) });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  return { db, path: owner.core.harness.path, close: () => owner.close() };
}

/**
 * The store after `setup`, then `drop`, lost to a power loss at the switch of a root below it.
 * With `late`, `setup` is in a compacted root, and `late` commits durably just before `drop`.
 */
async function losing(setup: readonly string[], drop: string, late: readonly string[] = []) {
  let beforePublish: (() => Promise<void>) | null = null;
  const images: SimDisk[] = [];
  let dropped = false;
  const disk = new SimDisk();
  const harness = new Harness("relaxed", "sim", MEMTABLE_ROWS, disk, {
    beforeFlushPublish: async () => {
      const run = beforePublish;
      beforePublish = null;
      await run?.();
    },
    publicationSwitch: (phase) => {
      if (phase === "switched" && dropped) images.push(powerLossImage(disk));
    },
  });
  // The log's syncs wait here while `gate` is set: the DROP is applied and not durable.
  let gate: Promise<void> | null = null;
  const open = harness.backend.open.bind(harness.backend);
  harness.backend.open = async (...input) => {
    const session = await open(...input);
    const flushLog = session.flushLog.bind(session);
    session.flushLog = async () => {
      if (gate !== null) await gate;
      await flushLog();
    };
    return session;
  };
  const { db, path, close } = await client(harness);
  try {
    await db.execute("CREATE TABLE u (id INT PRIMARY KEY, v INT)");
    for (const sql of setup) await db.execute(sql);
    await path.flush();
    if (late.length > 0) await db.compact();
    let release: () => void = () => undefined;
    const commits = async () => {
      for (const sql of late) await db.execute(sql);
      if (late.length > 0)
        await expect.poll(() => path.durableLsn).toBeGreaterThanOrEqual(path.appliedLsn);
      gate = new Promise((resume) => (release = resume));
      await db.execute(drop);
      expect(path.durableLsn, "the DROP is not durable yet").toBeLessThan(path.appliedLsn);
      dropped = true;
    };
    const ran = new Promise<void>((resolve, reject) => {
      beforePublish = () => commits().then(resolve, reject);
    });
    const rows = `generate_series(1, ${String(3 * MEMTABLE_ROWS)})`;
    await db.execute(`INSERT INTO u SELECT g, g FROM ${rows} x(g)`);
    await ran;
    await expect.poll(() => images.length, { timeout: 10_000 }).toBeGreaterThan(0);
    gate = null;
    release();
    await path.quiesce();
  } finally {
    await close();
  }
  return client(new Harness("relaxed", "sim", MEMTABLE_ROWS, images[0]));
}

const TABLE = [
  "CREATE TABLE a (id INT PRIMARY KEY, v INT)",
  "INSERT INTO a SELECT g, g % 3 FROM generate_series(1, 9) x(g)",
];
const INDEX = ["CREATE INDEX a_ix ON a (v)"];

it.each([
  ["in no root yet", [...TABLE, ...INDEX], []],
  ["in a root made before its index", TABLE, INDEX],
])("brings a dropped table back with its index entries: %s", async (_, setup, late) => {
  const { db, close } = await losing(setup, "DROP TABLE a", late);
  try {
    expect((await db.query("SELECT count(*)::int FROM a")).tuples()).toEqual([[9]]);
    expect((await db.query("SELECT id FROM a WHERE v = 1 ORDER BY id")).tuples()).toEqual([
      [1],
      [4],
      [7],
    ]);
    expect(await db.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
  } finally {
    await close();
  }
});

it("brings a dropped sequence back past every value it gave", async () => {
  const { db, close } = await losing(
    [
      "CREATE SEQUENCE s",
      "CREATE TABLE used (id INT)",
      "INSERT INTO used SELECT nextval('s') FROM generate_series(1, 40)",
    ],
    "DROP SEQUENCE s",
  );
  try {
    await db.execute("INSERT INTO used VALUES (nextval('s'))");
    const [value, rows, given] =
      (
        await db.query("SELECT max(id), count(*)::int, count(DISTINCT id)::int FROM used")
      ).tuples()[0] ?? [];
    expect(value).toBeGreaterThan(40);
    expect([rows, given]).toEqual([41, 41]);
  } finally {
    await close();
  }
});
