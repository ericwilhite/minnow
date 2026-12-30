/**
 * Writes the frozen 1.0 stored-format fixtures in `packages/core/format-fixtures/next-v1/`
 * through the ordinary 1.0 API: `MinnowDatabase.open` over the backend `chooseBackend` picks
 * (OPFS over the in-memory OPFS shim, IndexedDB over fake-indexeddb) and `exportSnapshot()`.
 *
 * Run explicitly (`pnpm exec vite-node scripts/write-next-format-fixture.mts`); tests never
 * regenerate these bytes. Randomness (database identity, log salts) is seeded and the clock is
 * frozen, so a rerun writes identical OPFS and snapshot bytes. The IndexedDB image can differ in
 * one field: the client acknowledgement (`resolvedThrough`) the flush's root records, which
 * depends on when fake-indexeddb completes the triggering request. The stored rows are the same.
 *
 * Once 1.0 ships, these files are the first supported predecessor of the stored-format chain
 * (AGENTS.md "Changes"): never regenerate them after release. A later format registers an
 * upgrade step in `packages/core/src/next/storage/upgrade.ts` and keeps opening these bytes.
 * Before release, regenerate them whenever the unreleased development format changes.
 *
 * The dataset is described in `packages/core/src/next/testing/format-v1-compat.test.ts`, which
 * states every expected value independently of this script.
 */
import { createHash } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { gzipSync } from "node:zlib";

import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { format, resolveConfig } from "prettier";

import {
  DURABLE_READER_VERSION,
  DURABLE_WRITER_VERSION,
  MANIFEST_FORMAT_VERSION,
} from "../packages/core/src/next/durable-format.ts";
import { readSnapshotSummary } from "../packages/core/src/next/format/snapshot.ts";
import { MinnowDatabase } from "../packages/core/src/next/owner/database.ts";
import { IDB_STORES, IDB_VERSION } from "../packages/core/src/next/storage/idb-like.ts";
import { INDEXEDDB_PREFIX } from "../packages/core/src/next/storage/indexeddb.ts";
import { OPFS_FILE_NAMES, OPFS_NAMESPACE } from "../packages/core/src/next/storage/opfs.ts";
import { chooseBackend } from "../packages/core/src/next/storage/select.ts";
import { SimLocks } from "../packages/core/src/next/storage/sim-disk.ts";
import { MemoryOpfs } from "../packages/core/src/testing/opfs-shim.ts";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

const root = fileURLToPath(new URL("..", import.meta.url));
const output = `${root}packages/core/format-fixtures/next-v1/`;
const databaseName = "fixture";
/** Rows the bulk table needs to fill one memtable (`MEMTABLE_ROWS`): the flush publishes groups. */
const BULK_ROWS = 65_536;

// ---------------------------------------------------------------------------------------------
// Determinism: seeded randomness, reset before each database is written, and a frozen clock. Log
// frames carry the wall clock, and how often the engine reads it depends on scheduling.
// ---------------------------------------------------------------------------------------------
let seed = 0;
function nextRandom(): number {
  seed = (seed + 0x6d2b79f5) >>> 0;
  let mixed = seed;
  mixed = Math.imul(mixed ^ (mixed >>> 15), mixed | 1);
  mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), mixed | 61);
  return (mixed ^ (mixed >>> 14)) >>> 0;
}
function reseed(): void {
  seed = 0x10f10;
}
crypto.getRandomValues = (<T extends ArrayBufferView | null>(array: T): T => {
  if (array === null) return array;
  const bytes = new Uint8Array(array.buffer, array.byteOffset, array.byteLength);
  for (let index = 0; index < bytes.length; index++) bytes[index] = nextRandom() & 0xff;
  return array;
}) as typeof crypto.getRandomValues;
const FROZEN_NOW = Date.UTC(2026, 11, 1);
let now = FROZEN_NOW;
Date.now = () => now;
/** 50 years: the forwards of `FROZEN_NOW` stay active, and one of 1971 has expired. */
const KEY_FORWARD_RETENTION_MS = 50 * 365 * 86_400_000;
const EXPIRED_NOW = Date.UTC(1971, 0, 1);

// ---------------------------------------------------------------------------------------------
// The dataset.
// ---------------------------------------------------------------------------------------------
/** The out-of-line value: 72,000 characters, past 64 KiB. The test rebuilds it the same way. */
function largeValue(): string {
  return Array.from({ length: 8_000 }, (_, index) => `blk${String(index).padStart(6, "0")}`).join(
    "",
  );
}

const SCHEMA = [
  "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
  "CREATE SEQUENCE ticket_seq START 100 INCREMENT 5",
  `CREATE TABLE customers (
    id INT PRIMARY KEY,
    email TEXT NOT NULL UNIQUE,
    region TEXT NOT NULL,
    tier INT NOT NULL CHECK (tier BETWEEN 1 AND 5)
  )`,
  "CREATE INDEX customers_region_tier ON customers (region, tier)",
  `CREATE TABLE orders (
    id INT PRIMARY KEY,
    customer_id INT NOT NULL REFERENCES customers (id) ON DELETE CASCADE ON UPDATE CASCADE,
    qty INT NOT NULL CHECK (qty > 0),
    price NUMERIC(12, 2) NOT NULL,
    qty_doubled INT GENERATED ALWAYS AS (qty * 2) STORED
  )`,
  `CREATE TABLE kinds (
    id BIGINT PRIMARY KEY,
    i INT,
    b BIGINT,
    d DOUBLE PRECISION,
    n NUMERIC(12, 2),
    flag BOOLEAN,
    t TEXT,
    day DATE,
    at TIMESTAMP,
    atz TIMESTAMPTZ,
    u UUID,
    j JSON,
    jb JSONB,
    m mood,
    tags TEXT[],
    nums INT[],
    d_twice DOUBLE PRECISION GENERATED ALWAYS AS (d * 2) STORED
  )`,
  "CREATE TABLE kinds_audit (kind_id BIGINT NOT NULL, note TEXT)",
  "CREATE TRIGGER kinds_insert_audit AFTER INSERT ON kinds BEGIN INSERT INTO kinds_audit VALUES (NEW.id, NEW.t); END",
  "CREATE VIEW west_customers AS SELECT id, email, tier FROM customers WHERE region = 'west'",
  "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL)",
  "CREATE TABLE blobs (id INT PRIMARY KEY, payload TEXT NOT NULL)",
  "CREATE TABLE tickets (id INT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, note TEXT NOT NULL)",
  "CREATE TABLE bulk (v INT NOT NULL)",
];

const KINDS_COLUMNS = "id, i, b, d, n, flag, t, day, at, atz, u, j, jb, m, tags, nums";
const ROWS = [
  `INSERT INTO customers VALUES
    (1, 'ada@example.com', 'west', 1), (2, 'bo@example.com', 'east', 2),
    (3, 'cy@example.com', 'west', 2), (4, 'di@example.com', 'north', 3),
    (5, 'ed@example.com', 'east', 4), (6, 'fa@example.com', 'west', 5),
    (7, 'gu@example.com', 'south', 3), (8, 'hal@example.com', 'north', 1)`,
  `INSERT INTO orders (id, customer_id, qty, price) VALUES
    (1, 1, 2, 19.99), (2, 2, 3, 5.00), (3, 3, 4, 0.01), (4, 4, 5, 1234.50),
    (5, 5, 1, 99999.99), (6, 6, 2, 7.25), (7, 7, 3, 42.00), (8, 8, 4, 0.99),
    (9, 1, 5, 10.10), (10, 7, 1, 3.33), (11, 8, 2, 8.80), (12, 2, 3, 12.00)`,
  `INSERT INTO kinds (${KINDS_COLUMNS}) VALUES
    (1, -2147483648, 9007199254740993, 1.5, 1234567890.12, true, 'plain ascii',
     '2026-01-02', '2026-01-02 03:04:05.123456', '2026-01-02 03:04:05+02',
     '123e4567-e89b-12d3-a456-426614174000', '{"a":1,"b":[true,null]}',
     '{"z":2,"a":{"k":"v"}}', 'happy', ARRAY['x', 'y,z', 'q"q'], ARRAY[1, 2, 3])`,
  `INSERT INTO kinds (${KINDS_COLUMNS}) VALUES
    (2, 2147483647, -9223372036854775808, -1e300, -0.01, false, 'unicode é 😀 中文',
     '1970-01-01', '1999-12-31 23:59:59', '2000-01-01 00:00:00+00',
     '00000000-0000-0000-0000-000000000001', '[1,"two",3.5]', '[]', 'sad',
     '{}', '{NULL,5}')`,
  `INSERT INTO kinds (${KINDS_COLUMNS}) VALUES
    (3, 0, 0, 3.141592653589793, 0.00, NULL, '', '2400-02-29', '2026-06-15 12:00:00',
     '2026-06-15 12:00:00-07', 'ffffffff-ffff-ffff-ffff-ffffffffffff', '"text"', 'null', 'ok',
     ARRAY['solo'], ARRAY[-1])`,
  "INSERT INTO kinds (id) VALUES (4)",
  `INSERT INTO docs VALUES
    (1, 'espresso grinder with copper burrs'), (2, 'copper kettle for pour over'),
    (3, 'ceramic pour over dripper'), (4, 'burr grinder hand crank'),
    (5, '日本のコーヒー焙煎'), (6, 'Café crème naïve')`,
  "INSERT INTO tickets (note) VALUES ('first'), ('second'), ('third')",
];

/** Longer than a key that is stored in line: its forward holds a digest. */
const LONG_PATH = `${"folder/".repeat(50)}file.txt`;

/**
 * Changed primary keys, one of every kind that is stored (access/key-forwards.ts). Compacted, so
 * these are read from groups; those of `KEY_TAIL` are replayed from the log.
 */
const KEYS = [
  "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT NOT NULL)",
  `CREATE TABLE account_lines (account_id INT REFERENCES accounts (id), line INT, note TEXT,
    PRIMARY KEY (account_id, line))`,
  "CREATE TABLE files (path TEXT PRIMARY KEY, size INT NOT NULL)",
  `INSERT INTO accounts VALUES (-4, 'four'), (1, 'one'), (2, 'two'), (3, 'three'), (5, 'five'),
    (6, 'six'), (7, 'seven'), (8, 'eight')`,
  "INSERT INTO account_lines VALUES (1, 1, 'one'), (3, 1, 'three'), (5, 1, 'five'), (6, 2, 'six')",
  `INSERT INTO files VALUES ('${LONG_PATH}', 10)`,
];
const KEY_CHANGES = [
  "UPDATE accounts SET id = 40 WHERE id = -4",
  // The end of the first forward moves.
  "UPDATE accounts SET id = 41 WHERE id = 40",
  // A child takes another key, and gets the first one back.
  "UPDATE accounts SET id = 3 - id WHERE id IN (1, 2)",
  "UPDATE accounts SET id = 3 - id WHERE id IN (1, 2)",
  `UPDATE files SET path = 'short.txt' WHERE path = '${LONG_PATH}'`,
];
const KEY_TAIL = [
  "UPDATE accounts SET id = 30 WHERE id = 3",
  "UPDATE accounts SET id = 42 WHERE id = 41",
];

/** Committed after the flush, so these stay in the log: the reopen replays them. */
const TAIL = [
  `INSERT INTO kinds (${KINDS_COLUMNS}) VALUES
    (5, 5, 5, 0.25, 5.50, true, 'tail row', '2026-12-01', '2026-12-01 08:30:00',
     '2026-12-01 08:30:00+00', '55555555-5555-4555-8555-555555555555', '{"tail":true}',
     '{"tail":[1,2]}', 'ok', ARRAY['t'], ARRAY[5, 5])`,
  "UPDATE customers SET tier = 5 WHERE id = 2",
  "UPDATE customers SET id = 80 WHERE id = 8",
  "DELETE FROM customers WHERE id = 7",
  "DELETE FROM bulk WHERE v = 15",
  "INSERT INTO docs VALUES (7, 'late arrival grinder')",
  "SELECT nextval('ticket_seq')",
  "INSERT INTO tickets (note) VALUES ('tail')",
];

class SyncHandle {
  createSyncAccessHandle(): void {
    /* Capability only; the shim supplies the real handles. */
  }
}

interface WriterStats {
  readonly levelZeroRuns: number;
  readonly appliedLsn: number;
  readonly durableLsn: number;
}

async function settleFlush(db: MinnowDatabase): Promise<void> {
  for (let attempt = 0; attempt < 1_000; attempt++) {
    const stats = await db.storageStats();
    if (stats.levelZeroRuns > 0 && stats.frozenMemtables === 0) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error("The bulk memtable never flushed");
}

/** Writes the whole dataset: schema and rows, a flushed bulk table, then a committed log tail. */
async function writeDataset(db: MinnowDatabase): Promise<WriterStats> {
  for (const sql of KEYS) await db.execute(sql);
  // Its forward is cleared away by those that `KEY_CHANGES` records.
  now = EXPIRED_NOW;
  await db.execute("UPDATE accounts SET id = 80 WHERE id = 8");
  now = FROZEN_NOW;
  for (const sql of KEY_CHANGES) await db.execute(sql);
  await db.mergeKey("accounts", 5, 6);
  await db.compact();
  for (const sql of SCHEMA) await db.execute(sql);
  for (const sql of ROWS) await db.execute(sql);
  await db.execute("INSERT INTO blobs VALUES (1, $1), (2, 'small')", [largeValue()]);
  for (let index = 0; index < 3; index++) await db.execute("SELECT nextval('ticket_seq')");
  await db.insert("bulk", {
    columns: { v: Array.from({ length: BULK_ROWS }, (_, index) => index % 16) },
  });
  // The memtable froze full; the next write lands in a new one and the frozen one flushes.
  await db.execute("INSERT INTO bulk VALUES (-1)");
  await settleFlush(db);
  for (const sql of [...TAIL, ...KEY_TAIL]) await db.execute(sql);
  // The last one: recording another would clear it away.
  now = EXPIRED_NOW;
  await db.execute("UPDATE accounts SET id = 70 WHERE id = 7");
  now = FROZEN_NOW;
  const stats = await db.storageStats();
  if (stats.levelZeroRuns < 1) throw new Error("No flushed groups");
  if (stats.memtableBytes === 0) throw new Error("No log tail");
  return {
    levelZeroRuns: stats.levelZeroRuns,
    appliedLsn: stats.appliedLsn,
    durableLsn: stats.durableLsn,
  };
}

// ---------------------------------------------------------------------------------------------
// Images.
// ---------------------------------------------------------------------------------------------
/** IndexedDB values, as JSON: byte buffers become `{ "$bytes": base64 }`. Anything else refuses. */
function encodeValue(value: unknown): unknown {
  if (value instanceof ArrayBuffer) return { $bytes: Buffer.from(value).toString("base64") };
  if (typeof value === "number" || typeof value === "string" || value === null) return value;
  if (typeof value === "object" && Object.getPrototypeOf(value) === Object.prototype)
    return Object.fromEntries(
      Object.entries(value as Record<string, unknown>).map(([key, inner]) => [
        key,
        encodeValue(inner),
      ]),
    );
  throw new Error(`Unexpected IndexedDB value ${Object.prototype.toString.call(value)}`);
}

async function indexedDbImage(factory: IDBFactory, name: string): Promise<unknown> {
  const database = await new Promise<IDBDatabase>((resolve, reject) => {
    const request = factory.open(name);
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error ?? new Error(`Cannot open ${name}`));
  });
  try {
    const stores = Array.from(database.objectStoreNames).sort();
    if (stores.join() !== [...IDB_STORES].sort().join())
      throw new Error(`Unexpected object stores ${stores.join()}`);
    const records: Record<string, Array<[IDBValidKey, unknown]>> = {};
    for (const store of stores) {
      records[store] = await new Promise((resolve, reject) => {
        const transaction = database.transaction(store, "readonly");
        const keys = transaction.objectStore(store).getAllKeys();
        const values = transaction.objectStore(store).getAll();
        transaction.oncomplete = () =>
          resolve(keys.result.map((key, index) => [key, encodeValue(values.result[index])]));
        transaction.onabort = () => reject(transaction.error ?? new Error(`Cannot read ${store}`));
      });
    }
    return { name, version: database.version, records };
  } finally {
    database.close();
  }
}

const sha256 = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");
const gzip = (text: string) => gzipSync(Buffer.from(text), { level: 9 });

// ---------------------------------------------------------------------------------------------
// Main.
// ---------------------------------------------------------------------------------------------
const packageVersion = (
  JSON.parse(await readFile(`${root}packages/core/package.json`, "utf8")) as { version: string }
).version;

// OPFS.
reseed();
const shim = new MemoryOpfs();
const opfsLocks = new SimLocks();
const openOpfs = async () =>
  MinnowDatabase.open({
    keyForwardRetentionMs: KEY_FORWARD_RETENTION_MS,
    backend: (
      await chooseBackend(
        databaseName,
        {
          navigator: { storage: { getDirectory: async () => shim.root } },
          FileSystemFileHandle: SyncHandle,
        },
        opfsLocks,
      )
    ).backend,
  });
const opfsDb = await openOpfs();
const opfsStats = await writeDataset(opfsDb);
await opfsDb.close();
const directory = `${OPFS_NAMESPACE}/${databaseName}`;
const opfsFiles: Record<string, string> = {};
for (const file of OPFS_FILE_NAMES) {
  const bytes = shim.readFileBytes(`${directory}/${file}`);
  if (bytes === undefined) throw new Error(`Missing OPFS file ${file}`);
  opfsFiles[file] = Buffer.from(bytes).toString("base64");
}
// The snapshot reads the closed OPFS database; its image is captured above, before this open.
const exporter = await openOpfs();
const snapshot = await exporter.exportSnapshot();
await exporter.close();
const summary = readSnapshotSummary(snapshot);

// IndexedDB.
reseed();
const factory = new IDBFactory();
const idbDb = await MinnowDatabase.open({
  keyForwardRetentionMs: KEY_FORWARD_RETENTION_MS,
  backend: (await chooseBackend(databaseName, { indexedDB: factory }, new SimLocks())).backend,
});
const idbStats = await writeDataset(idbDb);
await idbDb.close();
const idbImage = await indexedDbImage(factory, `${INDEXEDDB_PREFIX}${databaseName}`);

const opfsBytes = gzip(JSON.stringify({ directory, files: opfsFiles }));
const idbBytes = gzip(JSON.stringify(idbImage));
const snapshotBytes = gzipSync(snapshot, { level: 9 });
await mkdir(output, { recursive: true });
await writeFile(`${output}opfs-v1.json.gz`, opfsBytes);
await writeFile(`${output}indexeddb-v1.json.gz`, idbBytes);
await writeFile(`${output}snapshot-v1.minnow.gz`, snapshotBytes);
const manifest = {
  description:
    "Frozen next/ 1.0 stored-format fixtures. Written by scripts/write-next-format-fixture.mts; opened by packages/core/src/next/testing/format-v1-compat.test.ts.",
  writerPackageVersion: packageVersion,
  databaseName,
  durableReaderVersion: DURABLE_READER_VERSION,
  durableWriterVersion: DURABLE_WRITER_VERSION,
  manifestFormatVersion: MANIFEST_FORMAT_VERSION,
  indexedDbSchemaVersion: IDB_VERSION,
  snapshotFormatVersion: summary.version,
  writer: { opfs: opfsStats, indexeddb: idbStats },
  snapshot: {
    bytes: snapshot.length,
    sha256: sha256(snapshot),
    tableCount: summary.tableCount,
    rowCount: summary.rowCount,
  },
  files: {
    "opfs-v1.json.gz": { bytes: opfsBytes.length, sha256: sha256(opfsBytes) },
    "indexeddb-v1.json.gz": { bytes: idbBytes.length, sha256: sha256(idbBytes) },
    "snapshot-v1.minnow.gz": { bytes: snapshotBytes.length, sha256: sha256(snapshotBytes) },
  },
};
const style = await resolveConfig(`${output}manifest.json`);
await writeFile(
  `${output}manifest.json`,
  await format(JSON.stringify(manifest), { ...style, parser: "json" }),
);
console.info(JSON.stringify(manifest.files), `snapshot ${String(snapshot.length)} bytes`);
