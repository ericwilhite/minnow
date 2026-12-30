/**
 * What an import writes follows its bytes, not the portable blocks (at most 256 rows each) it
 * reads: blocks gather into ordinary row groups and index runs (write/snapshot-table.ts,
 * write/snapshot-index.ts).
 *
 * Law (docs, storage, "Snapshots"): an import restores every row and rebuilds every index. The
 * count is the work itself: IndexedDB transactions, each a round trip to the browser's storage.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, SNAPSHOT_IMPORT_BLOCKS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimDisk, SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";

/** An IndexedDB store that counts the transactions opened on it. */
function counted() {
  const disk = new SimDisk(),
    count = { transactions: 0 };
  const backend = createIndexedDbBackend({
    name: "import",
    locks: new SimLocks(),
    database: () => {
      const db = simIndexedDb(disk),
        transaction = db.transaction.bind(db);
      db.transaction = (...args) => {
        count.transactions++;
        return transaction(...args);
      };
      return Promise.resolve(db);
    },
  });
  return { backend, count };
}

async function exported(db: MinnowDatabase): Promise<Uint8Array> {
  return await db.exportSnapshot();
}

const TABLE = "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, u INTEGER, n INTEGER, s TEXT)";
const row = (id: number) => ({
  id,
  k: (id * 7919) % 1000,
  u: (id * 104729) % 1000003,
  n: id % 3 === 0 ? null : id % 50,
  s: `word${String((id * 31) % 997)} text ${String(id)}`,
});

const SHAPES: ReadonlyArray<{
  readonly name: string;
  readonly indexes: readonly string[];
  readonly probe: string;
}> = [
  { name: "a primary key", indexes: [], probe: "id = 777" },
  { name: "a unique index", indexes: ["CREATE UNIQUE INDEX i ON t (u)"], probe: "u = 104729" },
  { name: "a multi-column index", indexes: ["CREATE INDEX i ON t (k, u)"], probe: "k = 919" },
  { name: "a nullable index", indexes: ["CREATE INDEX i ON t (n)"], probe: "n = 7" },
  { name: "a text index", indexes: ["CREATE INDEX i ON t (s)"], probe: "s = 'word31 text 1'" },
  {
    name: "five indexes",
    indexes: ["k", "u", "n, k", "s"].map((c, i) => `CREATE INDEX i${String(i)} ON t (${c})`),
    probe: "s = 'word31 text 1'",
  },
];

for (const { name, indexes, probe } of SHAPES)
  it(`imports eight times the blocks in few more transactions, with ${name}`, async () => {
    const taken: number[] = [];
    for (const rows of [1024, 8192]) {
      const source = await MinnowDatabase.open({ backend: new MemoryBackend() });
      await source.execute(TABLE);
      for (const sql of indexes) await source.execute(sql);
      await source.insert(
        "t",
        Array.from({ length: rows }, (_, id) => row(id)),
      );
      const archive = await exported(source);
      const query = `SELECT * FROM t WHERE ${probe} ORDER BY id`;
      const expected = (await source.query(query)).rows();
      await source.close();
      expect(expected.length).toBeGreaterThan(0);

      const { backend, count } = counted();
      const importer = await MinnowDatabase.open({ backend });
      count.transactions = 0;
      await importer.importSnapshot(archive);
      taken.push(count.transactions);
      await importer.close().catch(() => undefined);

      const db = await MinnowDatabase.open({ backend });
      try {
        expect((await db.query(query)).rows()).toEqual(expected);
        expect((await db.query("SELECT COUNT(*) AS c FROM t")).rows()).toEqual([{ c: rows }]);
        expect(await db.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
      } finally {
        await db.close();
      }
    }
    const [few = 0, many = 0] = taken;
    // 28 more blocks, about 300 KB more: less than one transaction a block, whatever the indexes.
    expect(many - few, `transactions: ${taken.join(", ")}`).toBeLessThan(28);
    expect(many, "transactions").toBeLessThan(64);
  }, 60_000);

const BLOCK = 256;
const TYPED =
  "CREATE TABLE t (id INTEGER PRIMARY KEY, b BOOLEAN, f DOUBLE PRECISION, d NUMERIC(12, 3), " +
  "ts TIMESTAMP, u UUID, a INTEGER[], j JSONB, s TEXT)";
type Block = "small" | "wide" | "large" | "null";
/** `large` is staged in storage (its column block passes 2 MiB); `wide` fills a group in a few. */
const TEXT_BYTES = { small: 12, wide: 3000, large: 9000, null: 0 } as const;
const typedRow = (id: number, kind: Block) =>
  kind === "null"
    ? { id, b: null, f: null, d: null, ts: null, u: null, a: null, j: null, s: null }
    : {
        id,
        b: id % 2 === 0,
        f: id / 7,
        d: `${String(id)}.125`,
        ts: new Date(1_700_000_000_000 + id * 1000),
        u: `00000000-0000-4000-8000-${String(id).padStart(12, "0")}`,
        a: [id, -id],
        j: JSON.stringify({ id, tag: id % 5 }),
        s: `${String(id % 13)}-${"x".repeat(TEXT_BYTES[kind])}`,
      };

for (const seed of seedsFor("next-snapshot-import-blocks", [0xb2c1, 0xb2c2]))
  it(`restores every row of blocks of any size, with their bounds (seed ${String(seed)})`, async () => {
    const reach = createReach("next-snapshot-import-blocks", SNAPSHOT_IMPORT_BLOCKS_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.constantFrom<Block>("small", "small", "wide", "wide", "large", "null"), {
          minLength: 2,
          maxLength: 9,
        }),
        fc.boolean(),
        async (blocks, sparse) => {
          reach.beginHistory();
          const source = await MinnowDatabase.open({ backend: new MemoryBackend() });
          await source.execute(TYPED);
          await source.execute("CREATE INDEX t_s ON t (s)");
          await source.insert(
            "t",
            blocks.flatMap((kind, at) =>
              Array.from({ length: BLOCK }, (_, i) => typedRow(at * BLOCK + i, kind)),
            ),
          );
          if (sparse) {
            await source.execute("DELETE FROM t WHERE id % 5 = 1");
            reach.reach("deleted rows before the export");
          }
          const archive = await exported(source);
          const queries = [
            "SELECT * FROM t ORDER BY id",
            "SELECT id FROM t WHERE ts >= '2023-11-14 22:30:00' AND d < 900 ORDER BY id",
            "SELECT COUNT(*) AS c FROM t WHERE s IS NULL",
          ];
          const expected: unknown[] = [];
          for (const sql of queries) expected.push((await source.query(sql)).rows());
          await source.close();

          const backend = new MemoryBackend();
          const importer = await MinnowDatabase.open({ backend });
          await importer.importSnapshot(archive);
          await importer.close().catch(() => undefined);
          const db = await MinnowDatabase.open({ backend });
          try {
            for (const [i, sql] of queries.entries())
              expect((await db.query(sql)).rows(), sql).toEqual(expected[i]);
            expect(await db.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
            await db.insert("t", [typedRow(1_000_000, "small")]);
          } finally {
            await db.close();
          }
          const large = blocks.indexOf("large");
          if (large >= 0) reach.reach("a block too large to gather");
          if (large >= 0 && blocks.slice(large + 1).includes("small"))
            reach.reach("small blocks after a large one");
          if (large !== 0 && large !== 1) reach.reach("blocks gathered into one group");
          if (blocks.filter((kind) => kind === "wide").length > 2)
            reach.reach("a group ended by its bytes");
        },
      ),
      { seed, numRuns: 8 },
    );
    reach.assertReached();
  }, 120_000);
