/* eslint-disable no-restricted-imports -- Node-only law reads the frozen 1.0 fixtures; never shipped. */
/**
 * The frozen 1.0 stored-format fixtures (`format-fixtures/next-v1/`, written by
 * `scripts/write-next-format-fixture.mts`) open through the ordinary API and keep working
 * (AGENTS.md "Changes"): `chooseBackend` + `MinnowDatabase.open` for the OPFS and IndexedDB
 * images, `importSnapshot` for the portable snapshot.
 *
 * Each image holds flushed durable groups (the 65,536-row bulk table's memtable, published by its
 * flush) and a committed log tail written after that flush (inserts, updates, FK cascades, and a
 * delete against the flushed groups), so every open reads groups AND replays the log.
 *
 * Every expected value below is stated from the dataset and PostgreSQL's semantics, not copied
 * from engine output. Sequences follow next/README.md "Sequences are not transactional": a reopen
 * may skip reserved values, never reuse one.
 *
 * After 1.0 ships these bytes never change. A later stored format registers an upgrade step
 * (storage/upgrade.ts) and these tests keep passing through the ordinary open.
 */
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { describe, expect, it } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import {
  DURABLE_READER_VERSION,
  DURABLE_WRITER_VERSION,
  MANIFEST_FORMAT_VERSION,
} from "../durable-format.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { readSnapshotSummary } from "../format/snapshot.js";
import { MinnowDatabase } from "../owner/database.js";
import { DurableFormatError } from "../errors.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { chooseBackend } from "../storage/select.js";
import { SimLocks } from "../storage/sim-disk.js";
import {
  CURRENT_FORMAT_VERSION,
  FIRST_SUPPORTED_FORMAT_VERSION,
  NATIVE_FORMAT_UPGRADES,
  planFormatUpgradePath,
} from "../storage/upgrade.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

// ---------------------------------------------------------------------------------------------
// Fixtures.
// ---------------------------------------------------------------------------------------------
const directory = new URL("../../../format-fixtures/next-v1/", import.meta.url);
const raw = (name: string) => readFileSync(new URL(name, directory));
interface Manifest {
  readonly writerPackageVersion: string;
  readonly databaseName: string;
  readonly durableReaderVersion: number;
  readonly durableWriterVersion: number;
  readonly manifestFormatVersion: number;
  readonly indexedDbSchemaVersion: number;
  readonly snapshotFormatVersion: number;
  readonly writer: Record<
    "opfs" | "indexeddb",
    { readonly levelZeroRuns: number; readonly appliedLsn: number }
  >;
  readonly snapshot: {
    readonly bytes: number;
    readonly sha256: string;
    readonly tableCount: number;
    readonly rowCount: number;
  };
  readonly files: Record<string, { readonly bytes: number; readonly sha256: string }>;
}
const manifest = JSON.parse(raw("manifest.json").toString("utf8")) as Manifest;
const NAME = manifest.databaseName;
const opfsImage = JSON.parse(gunzipSync(raw("opfs-v1.json.gz")).toString("utf8")) as {
  readonly directory: string;
  readonly files: Record<string, string>;
};
interface IdbImage {
  readonly name: string;
  readonly version: number;
  readonly records: Record<string, ReadonlyArray<readonly [IDBValidKey, unknown]>>;
}
const idbImage = JSON.parse(gunzipSync(raw("indexeddb-v1.json.gz")).toString("utf8")) as IdbImage;
const snapshotBytes = new Uint8Array(gunzipSync(raw("snapshot-v1.minnow.gz")));
const sha256 = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");

class SyncHandle {
  createSyncAccessHandle(): void {
    /* Capability only; the shim supplies the real handles. */
  }
}

type Backend = "opfs" | "indexeddb";

/** One browser's copy of a fixture: its storage and its lock manager, shared by its openers. */
interface Copy {
  open(signal?: AbortSignal): Promise<MinnowDatabase>;
  /** Flips one byte of a stored file (OPFS) or record (IndexedDB) in place. */
  corrupt(file: string, at: number): Promise<void>;
  /** The payload bytes a refusal must leave alone (OPFS files / IndexedDB records). */
  payload(): Promise<string>;
  /** Rewrites a root slot or the epoch fence in place (whole OPFS file / IndexedDB record). */
  edit(file: "root-0" | "root-1" | "epoch", change: (bytes: Uint8Array) => void): Promise<void>;
  /** Every stored byte, the epoch fence included: a refusal must not even advance the epoch. */
  image(): Promise<string>;
  /**
   * Takes both root slots away (OPFS: emptied files, or removed files with `remove`; IndexedDB:
   * deleted records) and returns what puts the original slots back.
   */
  dropRoots(remove?: boolean): Promise<() => Promise<void>>;
  /** The data space: its size (OPFS bytes / IndexedDB records) and a hash of all of it. */
  data(): Promise<{ readonly size: number; readonly sha256: string }>;
  /** The log's bytes or records, hashed. */
  log(): Promise<string>;
}

function opfsCopy(): Copy & { readonly shim: MemoryOpfs } {
  const shim = new MemoryOpfs();
  for (const [file, bytes] of Object.entries(opfsImage.files))
    shim.writeFileBytes(`${opfsImage.directory}/${file}`, Buffer.from(bytes, "base64"));
  const locks = new SimLocks();
  return {
    shim,
    async open(signal) {
      const { kind, backend } = await chooseBackend(
        NAME,
        {
          navigator: { storage: { getDirectory: async () => shim.root } },
          FileSystemFileHandle: SyncHandle,
        },
        locks,
      );
      expect(kind).toBe("opfs");
      return MinnowDatabase.open({ backend, ...(signal === undefined ? {} : { signal }) });
    },
    async corrupt(file, at) {
      shim.corruptFileByte(`${opfsImage.directory}/${file}`, at);
    },
    async payload() {
      return ["log", "data", "root-0", "root-1"]
        .map((file) => {
          const bytes = shim.readFileBytes(`${opfsImage.directory}/${file}`);
          return `${file}:${bytes === undefined ? "-" : sha256(bytes)}`;
        })
        .join(" ");
    },
    async edit(file, change) {
      const path = `${opfsImage.directory}/${file}`;
      const bytes = shim.readFileBytes(path);
      if (bytes === undefined) throw new Error(`The fixture has no ${file}`);
      // A real copy: the fixture's files are Node Buffers, whose slice() shares their memory.
      const copy = Uint8Array.from(bytes);
      change(copy);
      shim.writeFileBytes(path, copy);
    },
    async image() {
      return Object.keys(opfsImage.files)
        .map((file) => {
          const bytes = shim.readFileBytes(`${opfsImage.directory}/${file}`);
          return `${file}:${bytes === undefined ? "-" : sha256(bytes)}`;
        })
        .join(" ");
    },
    async dropRoots(remove = false) {
      const [first, second] = opfsImage.directory.split("/");
      const parent = await (
        await shim.root.getDirectoryHandle(first ?? "")
      ).getDirectoryHandle(second ?? "");
      const originals = new Map<string, Uint8Array>();
      for (const file of ["root-0", "root-1"]) {
        const path = `${opfsImage.directory}/${file}`;
        const bytes = shim.readFileBytes(path);
        if (bytes === undefined || bytes.length === 0)
          throw new Error(`The fixture has no ${file}`);
        originals.set(path, Uint8Array.from(bytes));
        if (remove) await parent.removeEntry(file);
        else shim.writeFileBytes(path, new Uint8Array(0));
      }
      return async () => {
        for (const [path, bytes] of originals) shim.writeFileBytes(path, bytes);
      };
    },
    async data() {
      const bytes = shim.readFileBytes(`${opfsImage.directory}/data`) ?? new Uint8Array(0);
      return { size: bytes.length, sha256: sha256(bytes) };
    },
    async log() {
      const bytes = shim.readFileBytes(`${opfsImage.directory}/log`);
      return bytes === undefined ? "-" : sha256(bytes);
    },
  };
}

function decodeIdbValue(value: unknown): unknown {
  if (typeof value === "object" && value !== null) {
    if ("$bytes" in value) {
      const bytes = Buffer.from((value as { $bytes: string }).$bytes, "base64");
      return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
    }
    return Object.fromEntries(
      Object.entries(value as Record<string, unknown>).map(([k, inner]) => [
        k,
        decodeIdbValue(inner),
      ]),
    );
  }
  return value;
}
function request<T>(make: () => IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    const req = make();
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error ?? new Error("IndexedDB request failed"));
  });
}
async function nativeIdb(factory: IDBFactory, create = false): Promise<IDBDatabase> {
  return new Promise((resolve, reject) => {
    const req = create
      ? factory.open(idbImage.name, idbImage.version)
      : factory.open(idbImage.name);
    req.onupgradeneeded = () => {
      for (const store of Object.keys(idbImage.records)) req.result.createObjectStore(store);
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error ?? new Error("Cannot open the fixture"));
  });
}
function flipByte(buffer: ArrayBuffer, at: number): ArrayBuffer {
  const copy = buffer.slice(0);
  const view = new Uint8Array(copy);
  view[at] = (view[at] ?? 0) ^ 0xff;
  return copy;
}

async function idbCopy(): Promise<Copy> {
  const factory = new IDBFactory();
  const db = await nativeIdb(factory, true);
  await new Promise<void>((resolve, reject) => {
    const tx = db.transaction(Object.keys(idbImage.records), "readwrite");
    for (const [store, records] of Object.entries(idbImage.records))
      for (const [key, value] of records) tx.objectStore(store).put(decodeIdbValue(value), key);
    tx.oncomplete = () => resolve();
    tx.onabort = () => reject(tx.error ?? new Error("Cannot hydrate the fixture"));
  });
  db.close();
  const locks = new SimLocks();
  /** Rewrites one record of `store` through `edit`, in its own transaction. */
  const rewrite = async (store: string, pick: (key: IDBValidKey, value: unknown) => unknown) => {
    const native = await nativeIdb(factory);
    try {
      const keys = await request(() => native.transaction(store).objectStore(store).getAllKeys());
      for (const key of keys) {
        const value = await request<unknown>(() =>
          native.transaction(store).objectStore(store).get(key),
        );
        const next = pick(key, value);
        if (next !== value)
          await request(() =>
            native.transaction(store, "readwrite").objectStore(store).put(next, key),
          );
      }
    } finally {
      native.close();
    }
  };
  return {
    async open(signal) {
      const { kind, backend } = await chooseBackend(NAME, { indexedDB: factory }, locks);
      expect(kind).toBe("indexeddb");
      return MinnowDatabase.open({ backend, ...(signal === undefined ? {} : { signal }) });
    },
    async corrupt(file, at) {
      // OPFS file names map to IndexedDB stores: byte spaces (data, log) hold
      // `{ offset, bytes }` records; root slots and the epoch fence are whole-record buffers.
      if (file === "data" || file === "log")
        await rewrite(file, (_key, value) => {
          const record = value as { offset: number; bytes: ArrayBuffer };
          if (at < record.offset || at >= record.offset + record.bytes.byteLength) return value;
          return { ...record, bytes: flipByte(record.bytes, at - record.offset) };
        });
      else {
        const [store, key] =
          file === "epoch" ? ["meta", "epoch"] : ["roots", file.replace("root", "slot")];
        await rewrite(store, (k, value) =>
          k === key ? flipByte(value as ArrayBuffer, at) : value,
        );
      }
    },
    async edit(file, change) {
      const [store, key] =
        file === "epoch" ? ["meta", "epoch"] : ["roots", file.replace("root", "slot")];
      await rewrite(store, (k, value) => {
        if (k !== key) return value;
        const copy = new Uint8Array((value as ArrayBuffer).slice(0));
        change(copy);
        return copy.buffer;
      });
    },
    async image() {
      const native = await nativeIdb(factory);
      try {
        const parts: string[] = [`version:${String(native.version)}`];
        for (const store of Array.from(native.objectStoreNames).sort()) {
          const values = await request(() => native.transaction(store).objectStore(store).getAll());
          parts.push(`${store}:${sha256(Buffer.from(JSON.stringify(values, replacer)))}`);
        }
        return parts.join(" ");
      } finally {
        native.close();
      }
    },
    async dropRoots() {
      const native = await nativeIdb(factory);
      const originals: Array<readonly [IDBValidKey, unknown]> = [];
      try {
        for (const key of ["slot-0", "slot-1"]) {
          const value = await request<unknown>(() =>
            native.transaction("roots").objectStore("roots").get(key),
          );
          if (value === undefined) throw new Error(`The fixture has no ${key}`);
          originals.push([key, value]);
          await request(() =>
            native.transaction("roots", "readwrite").objectStore("roots").delete(key),
          );
        }
      } finally {
        native.close();
      }
      return async () => {
        const again = await nativeIdb(factory);
        try {
          for (const [key, value] of originals)
            await request(() =>
              again.transaction("roots", "readwrite").objectStore("roots").put(value, key),
            );
        } finally {
          again.close();
        }
      };
    },
    async data() {
      const native = await nativeIdb(factory);
      try {
        const values = await request(() => native.transaction("data").objectStore("data").getAll());
        const keys = await request(() =>
          native.transaction("data").objectStore("data").getAllKeys(),
        );
        return {
          size: values.length,
          sha256: sha256(Buffer.from(JSON.stringify([keys, values], replacer))),
        };
      } finally {
        native.close();
      }
    },
    async log() {
      const native = await nativeIdb(factory);
      try {
        const values = await request(() => native.transaction("log").objectStore("log").getAll());
        const keys = await request(() => native.transaction("log").objectStore("log").getAllKeys());
        return sha256(Buffer.from(JSON.stringify([keys, values], replacer)));
      } finally {
        native.close();
      }
    },
    async payload() {
      const native = await nativeIdb(factory);
      try {
        const parts: string[] = [];
        for (const store of ["data", "log", "roots"]) {
          const values = await request(() => native.transaction(store).objectStore(store).getAll());
          parts.push(`${store}:${sha256(Buffer.from(JSON.stringify(values, replacer)))}`);
        }
        return parts.join(" ");
      } finally {
        native.close();
      }
    },
  };
}
function replacer(_key: string, value: unknown): unknown {
  return value instanceof ArrayBuffer ? Buffer.from(value).toString("base64") : value;
}

const copyOf = async (backend: Backend): Promise<Copy> =>
  backend === "opfs" ? opfsCopy() : idbCopy();

// ---------------------------------------------------------------------------------------------
// The dataset, as written (see the generator) after its log tail.
// ---------------------------------------------------------------------------------------------
/** 72,000 characters, past 64 KiB: stored out of line. */
const LARGE = Array.from({ length: 8_000 }, (_, i) => `blk${String(i).padStart(6, "0")}`).join("");

const CUSTOMERS = [
  { id: 1, email: "ada@example.com", region: "west", tier: 1 },
  { id: 2, email: "bo@example.com", region: "east", tier: 5 }, // tail: tier 2 → 5
  { id: 3, email: "cy@example.com", region: "west", tier: 2 },
  { id: 4, email: "di@example.com", region: "north", tier: 3 },
  { id: 5, email: "ed@example.com", region: "east", tier: 4 },
  { id: 6, email: "fa@example.com", region: "west", tier: 5 },
  // tail: customer 7 deleted (its orders cascade); customer 8 renumbered to 80
  { id: 80, email: "hal@example.com", region: "north", tier: 1 },
];
const order = (id: number, customer: number, qty: number, price: string) => ({
  id,
  customer_id: customer,
  qty,
  price,
  qty_doubled: qty * 2,
});
const ORDERS = [
  order(1, 1, 2, "19.99"),
  order(2, 2, 3, "5.00"),
  order(3, 3, 4, "0.01"),
  order(4, 4, 5, "1234.50"),
  order(5, 5, 1, "99999.99"),
  order(6, 6, 2, "7.25"),
  order(8, 80, 4, "0.99"), // ON UPDATE CASCADE from customer 8
  order(9, 1, 5, "10.10"),
  order(11, 80, 2, "8.80"),
  order(12, 2, 3, "12.00"),
];
const NULL_KIND = {
  i: null,
  b: null,
  d: null,
  n: null,
  flag: null,
  t: null,
  day: null,
  at: null,
  atz: null,
  u: null,
  j: null,
  jb: null,
  m: null,
  tags: null,
  nums: null,
  d_twice: null,
};
const KINDS = [
  {
    id: 1n,
    i: -2147483648,
    b: 9007199254740993n,
    d: 1.5,
    n: "1234567890.12",
    flag: true,
    t: "plain ascii",
    day: "2026-01-02",
    at: "2026-01-02T03:04:05.123456",
    atz: "2026-01-02T01:04:05.000000Z",
    u: "123e4567-e89b-12d3-a456-426614174000",
    j: '{"a":1,"b":[true,null]}', // json keeps its text
    jb: '{"a": {"k": "v"}, "z": 2}', // jsonb normalizes key order and spacing
    m: "happy",
    tags: ["x", "y,z", 'q"q'],
    nums: [1, 2, 3],
    d_twice: 3,
  },
  {
    id: 2n,
    i: 2147483647,
    b: -9223372036854775808n,
    d: -1e300,
    n: "-0.01",
    flag: false,
    t: "unicode é 😀 中文",
    day: "1970-01-01",
    at: "1999-12-31T23:59:59.000000",
    atz: "2000-01-01T00:00:00.000000Z",
    u: "00000000-0000-0000-0000-000000000001",
    j: '[1,"two",3.5]',
    jb: "[]",
    m: "sad",
    tags: [],
    nums: [null, 5],
    d_twice: -2e300,
  },
  {
    id: 3n,
    i: 0,
    b: 0n,
    d: 3.141592653589793,
    n: "0.00",
    flag: null,
    t: "",
    day: "2400-02-29",
    at: "2026-06-15T12:00:00.000000",
    atz: "2026-06-15T19:00:00.000000Z",
    u: "ffffffff-ffff-ffff-ffff-ffffffffffff",
    j: '"text"',
    jb: "null",
    m: "ok",
    tags: ["solo"],
    nums: [-1],
    d_twice: 6.283185307179586,
  },
  { id: 4n, ...NULL_KIND },
  {
    // The log tail's insert.
    id: 5n,
    i: 5,
    b: 5n,
    d: 0.25,
    n: "5.50",
    flag: true,
    t: "tail row",
    day: "2026-12-01",
    at: "2026-12-01T08:30:00.000000",
    atz: "2026-12-01T08:30:00.000000Z",
    u: "55555555-5555-4555-8555-555555555555",
    j: '{"tail":true}',
    jb: '{"tail": [1, 2]}',
    m: "ok",
    tags: ["t"],
    nums: [5, 5],
    d_twice: 0.5,
  },
];
/** The AFTER INSERT trigger wrote one row per kinds insert, the tail's included. */
const AUDIT = [
  { kind_id: 1n, note: "plain ascii" },
  { kind_id: 2n, note: "unicode é 😀 中文" },
  { kind_id: 3n, note: "" },
  { kind_id: 4n, note: null },
  { kind_id: 5n, note: "tail row" },
];
const DOCS = [
  { id: 1, body: "espresso grinder with copper burrs" },
  { id: 2, body: "copper kettle for pour over" },
  { id: 3, body: "ceramic pour over dripper" },
  { id: 4, body: "burr grinder hand crank" },
  { id: 5, body: "日本のコーヒー焙煎" },
  { id: 6, body: "Café crème naïve" },
  { id: 7, body: "late arrival grinder" },
];
const TICKETS = [
  { id: 1, note: "first" },
  { id: 2, note: "second" },
  { id: 3, note: "third" },
  { id: 4, note: "tail" },
];
/** 65,536 rows of `i % 16` plus a -1 sentinel; the tail deleted every 15. */
const BULK = [{ v: -1, c: 1 }, ...Array.from({ length: 15 }, (_, v) => ({ v, c: 4096 }))];
/** Sequence `ticket_seq` (START 100 INCREMENT 5) emitted 100, 105, 110, then 115 in the tail. */
const LAST_TICKET_SEQ = 115;

/** Changed primary keys: one of every kind that is stored (see the generator). */
const LONG_PATH = `${"folder/".repeat(50)}file.txt`;
const ACCOUNTS = [
  { id: 1, name: "one" },
  { id: 2, name: "two" },
  { id: 6, name: "six" },
  { id: 30, name: "three" },
  { id: 42, name: "four" },
  { id: 70, name: "seven" },
  { id: 80, name: "eight" },
];
const LINES = [
  { account_id: 1, line: 1, note: "one" },
  { account_id: 6, line: 1, note: "five" },
  { account_id: 6, line: 2, note: "six" },
  { account_id: 30, line: 1, note: "three" },
];
async function expectKeys(db: MinnowDatabase): Promise<void> {
  expect(await rows(db, "SELECT * FROM accounts ORDER BY id")).toEqual(ACCOUNTS);
  expect(await rows(db, "SELECT * FROM account_lines ORDER BY account_id, line")).toEqual(LINES);
  // 5 was merged into 6, the forwards of 7 and 8 have expired, and 1 and 2 changed places twice.
  expect(await db.resolveKeys("accounts", [-4, 40, 41, 3, 5, 7, 1, 2, 8])).toEqual([
    42, 42, 42, 30, 6, 7, 1, 2, 8,
  ]);
  expect(
    await db.resolveKeys("account_lines", [
      [1, 1],
      [2, 1],
      [3, 1],
      [5, 1],
      [-4, 9],
    ]),
  ).toEqual([
    [1, 1],
    [1, 1],
    [30, 1],
    [6, 1],
    [42, 9],
  ]);
  expect(await db.resolveKey("files", LONG_PATH)).toBe("short.txt");
  expect(await rows(db, "SELECT name FROM accounts WHERE id = -4")).toEqual([{ name: "four" }]);
  expect(await rows(db, "SELECT name FROM accounts WHERE id = 7")).toEqual([]);
}

/** The error a promise rejects with (a test then checks its type and message). */
async function rejection(promise: Promise<unknown>): Promise<Error> {
  try {
    await promise;
  } catch (error) {
    if (error instanceof Error) return error;
    throw error;
  }
  throw new Error("Expected a rejection");
}

async function rows(db: MinnowDatabase, sql: string): Promise<unknown[]> {
  return (await db.query(sql)).rows();
}
async function nextTicketSeq(db: MinnowDatabase): Promise<number> {
  const result = (await db.execute("SELECT nextval('ticket_seq') AS v")) as unknown as {
    rows(): Array<{ v: bigint }>;
  };
  return Number(result.rows()[0]?.v);
}

/** Every stored value of the dataset, its indexes, view, scan-path FTS, and integrity. */
async function expectDataset(db: MinnowDatabase): Promise<void> {
  expect(await rows(db, "SELECT * FROM customers ORDER BY id")).toEqual(CUSTOMERS);
  expect(await rows(db, "SELECT * FROM orders ORDER BY id")).toEqual(ORDERS);
  expect(await rows(db, "SELECT * FROM kinds ORDER BY id")).toEqual(KINDS);
  expect(await rows(db, "SELECT * FROM kinds_audit ORDER BY kind_id")).toEqual(AUDIT);
  expect(await rows(db, "SELECT * FROM docs ORDER BY id")).toEqual(DOCS);
  expect(await rows(db, "SELECT * FROM blobs ORDER BY id")).toEqual([
    { id: 1, payload: LARGE },
    { id: 2, payload: "small" },
  ]);
  expect(await rows(db, "SELECT * FROM tickets ORDER BY id")).toEqual(TICKETS);
  expect(await rows(db, "SELECT v, count(*)::INT AS c FROM bulk GROUP BY v ORDER BY v")).toEqual(
    BULK,
  );
  // Unique and composite secondary index lookups, and the view.
  expect(await rows(db, "SELECT id, tier FROM customers WHERE email = 'di@example.com'")).toEqual([
    { id: 4, tier: 3 },
  ]);
  expect(
    await rows(db, "SELECT id FROM customers WHERE region = 'west' AND tier = 2 ORDER BY id"),
  ).toEqual([{ id: 3 }]);
  expect(await rows(db, "SELECT * FROM west_customers ORDER BY id")).toEqual([
    { id: 1, email: "ada@example.com", tier: 1 },
    { id: 3, email: "cy@example.com", tier: 2 },
    { id: 6, email: "fa@example.com", tier: 5 },
  ]);
  // Full-text search (scan-path MATCH/BM25 over docs): terms, prefixes, NFKC + lowercase, CJK bigrams.
  const match = (query: string) =>
    rows(db, `SELECT id FROM docs WHERE MATCH(body) AGAINST '${query}' ORDER BY id`);
  expect(await match("grinder")).toEqual([{ id: 1 }, { id: 4 }, { id: 7 }]);
  expect(await match("gri*")).toEqual([{ id: 1 }, { id: 4 }, { id: 7 }]);
  expect(await match("pour over")).toEqual([{ id: 2 }, { id: 3 }]);
  expect(await match("CAFÉ")).toEqual([{ id: 6 }]);
  expect(await match("コー")).toEqual([{ id: 5 }]);
  const ranked = (await rows(
    db,
    "SELECT id, BM25(body) AGAINST 'copper burrs' AS s FROM docs WHERE MATCH(body) AGAINST 'copper' ORDER BY s DESC, id",
  )) as Array<{ id: number; s: number }>;
  expect(ranked.map((row) => row.id)).toEqual([1, 2]);
  const [best, next] = ranked;
  expect(best?.s).toBeGreaterThan(next?.s ?? Infinity);
  await expectKeys(db);
  const integrity = await db.checkIntegrity();
  expect(integrity).toMatchObject({ ok: true, storageOk: true, checkedTables: 11 });
  expect(integrity.checkedIndexes).toBe(12);
}

// ---------------------------------------------------------------------------------------------
// The tests.
// ---------------------------------------------------------------------------------------------
describe("the frozen 1.0 fixtures", () => {
  it("are the bytes the manifest records, written by the supported baseline format", () => {
    for (const [file, entry] of Object.entries(manifest.files)) {
      const bytes = raw(file);
      expect(bytes.length, file).toBe(entry.bytes);
      expect(sha256(bytes), file).toBe(entry.sha256);
    }
    expect(snapshotBytes.length).toBe(manifest.snapshot.bytes);
    expect(sha256(snapshotBytes)).toBe(manifest.snapshot.sha256);
    // The fixtures are the first supported predecessor of the 1.x chain.
    expect(manifest.durableWriterVersion).toBe(FIRST_SUPPORTED_FORMAT_VERSION);
    expect(manifest.durableReaderVersion).toBeLessThanOrEqual(DURABLE_READER_VERSION);
    expect(manifest.indexedDbSchemaVersion).toBe(idbImage.version);
    // This build reaches their format directly or through registered steps.
    expect(() =>
      planFormatUpgradePath(
        NATIVE_FORMAT_UPGRADES,
        manifest.durableWriterVersion,
        CURRENT_FORMAT_VERSION,
      ),
    ).not.toThrow();
    expect(manifest.writer.opfs.levelZeroRuns).toBeGreaterThanOrEqual(1);
    expect(manifest.writer.indexeddb.levelZeroRuns).toBeGreaterThanOrEqual(1);
  });
});

describe.each(["opfs", "indexeddb"] as const)("the frozen 1.0 %s image", (backend) => {
  it("opens through the ordinary API: flushed groups and a replayed log tail, every value intact", async () => {
    const copy = await copyOf(backend);
    const db = await copy.open();
    try {
      const stats = await db.storageStats();
      // The bulk table's flush published level-0 runs; the tail after it replays into memory.
      expect(stats.levelZeroRuns).toBe(manifest.writer[backend].levelZeroRuns);
      expect(stats.memtableBytes).toBeGreaterThan(0);
      expect(stats.appliedLsn).toBe(manifest.writer[backend].appliedLsn);
      await expectDataset(db);
    } finally {
      await db.close();
    }
  }, 60_000);

  it("enforces its constraints and fires its trigger, sequence and identity on new writes", async () => {
    const copy = await copyOf(backend);
    const db = await copy.open();
    let lastSeq: number;
    try {
      // CHECK, FOREIGN KEY, UNIQUE, NOT NULL and the enum's closed set all still refuse.
      await expect(
        db.execute("INSERT INTO customers VALUES (9, 'x@example.com', 'west', 9)"),
      ).rejects.toMatchObject({ code: "MINNOW_CHECK_VIOLATION", sqlState: "23514" });
      await expect(
        db.execute("INSERT INTO orders (id, customer_id, qty, price) VALUES (20, 1, 0, 1)"),
      ).rejects.toMatchObject({ code: "MINNOW_CHECK_VIOLATION" });
      await expect(
        db.execute("INSERT INTO orders (id, customer_id, qty, price) VALUES (20, 7, 1, 1)"),
      ).rejects.toMatchObject({ code: "MINNOW_FOREIGN_KEY_VIOLATION", sqlState: "23503" });
      await expect(
        db.execute("INSERT INTO customers VALUES (9, 'ada@example.com', 'west', 1)"),
      ).rejects.toMatchObject({ code: "MINNOW_UNIQUE_VIOLATION", sqlState: "23505" });
      await expect(db.execute("INSERT INTO docs VALUES (8, NULL)")).rejects.toMatchObject({
        code: "MINNOW_NOT_NULL_VIOLATION",
      });
      await expect(db.execute("INSERT INTO kinds (id, m) VALUES (9, 'angry')")).rejects.toThrow();
      // The trigger and generated columns fire on new rows.
      await db.execute("INSERT INTO kinds (id, d, t, m) VALUES (6, 2, 'after reopen', 'happy')");
      expect(await rows(db, "SELECT kind_id, note FROM kinds_audit WHERE kind_id = 6")).toEqual([
        { kind_id: 6n, note: "after reopen" },
      ]);
      expect(await rows(db, "SELECT d_twice, m FROM kinds WHERE id = 6")).toEqual([
        { d_twice: 4, m: "happy" },
      ]);
      await db.execute("INSERT INTO orders (id, customer_id, qty, price) VALUES (20, 3, 7, 1.5)");
      expect(await rows(db, "SELECT qty_doubled, price FROM orders WHERE id = 20")).toEqual([
        { qty_doubled: 14, price: "1.50" },
      ]);
      // FK actions: ON DELETE CASCADE and ON UPDATE CASCADE.
      await db.execute("DELETE FROM customers WHERE id = 1");
      expect(await rows(db, "SELECT id FROM orders WHERE id IN (1, 9)")).toEqual([]);
      await db.execute("UPDATE customers SET id = 30 WHERE id = 3");
      expect(
        await rows(db, "SELECT id, customer_id FROM orders WHERE id IN (3, 20) ORDER BY id"),
      ).toEqual([
        { id: 3, customer_id: 30 },
        { id: 20, customer_id: 30 },
      ]);
      // The sequence continues past every emitted value on its INCREMENT 5 lattice.
      const first = await nextTicketSeq(db);
      expect(first).toBeGreaterThan(LAST_TICKET_SEQ);
      expect((first - 100) % 5).toBe(0);
      lastSeq = await nextTicketSeq(db);
      expect(lastSeq).toBe(first + 5);
      // The identity column continues past its rows.
      await db.execute("INSERT INTO tickets (note) VALUES ('after reopen')");
      const [ticket] = (await rows(
        db,
        "SELECT id FROM tickets WHERE note = 'after reopen'",
      )) as Array<{
        id: number;
      }>;
      expect(ticket?.id).toBeGreaterThan(4);
      expect((await db.checkIntegrity()).ok).toBe(true);
    } finally {
      await db.close();
    }
    const reopened = await copy.open();
    try {
      expect(await rows(reopened, "SELECT id FROM customers ORDER BY id")).toEqual([
        { id: 2 },
        { id: 4 },
        { id: 5 },
        { id: 6 },
        { id: 30 },
        { id: 80 },
      ]);
      expect(await rows(reopened, "SELECT count(*)::INT AS c FROM kinds_audit")).toEqual([
        { c: 6 },
      ]);
      expect(await nextTicketSeq(reopened)).toBeGreaterThan(lastSeq);
    } finally {
      await reopened.close();
    }
  }, 60_000);

  it("follows, refuses, moves and clears its retired keys", async () => {
    const copy = await copyOf(backend);
    const db = await copy.open();
    try {
      for (const id of [5, -4, 41])
        await expect(
          db.execute(`INSERT INTO accounts VALUES (${String(id)}, 'x')`),
        ).rejects.toMatchObject({ sqlState: "23505" });
      await expect(
        db.execute(`INSERT INTO files VALUES ('${LONG_PATH}', 1)`),
      ).rejects.toMatchObject({ sqlState: "23505" });
      // Its forward has expired, so the key is free.
      await db.execute("INSERT INTO accounts VALUES (7, 'new seven')");
      await db.execute("INSERT INTO account_lines VALUES (-4, 3, 'new line')");
      await db.execute("UPDATE accounts SET id = 43 WHERE id = 40");
      await db.execute("UPDATE accounts SET id = 3 - id WHERE id IN (1, 2)");
    } finally {
      await db.close();
    }
    const reopened = await copy.open();
    try {
      expect(await reopened.resolveKeys("accounts", [-4, 40, 41, 42, 7, 5])).toEqual([
        43, 43, 43, 43, 7, 6,
      ]);
      expect(await rows(reopened, "SELECT * FROM account_lines WHERE account_id = 43")).toEqual([
        { account_id: 43, line: 3, note: "new line" },
      ]);
      expect(await reopened.resolveKey("account_lines", [1, 1])).toEqual([2, 1]);
      expect(await reopened.checkIntegrity()).toMatchObject({ ok: true });
    } finally {
      await reopened.close();
    }
  }, 60_000);

  it("keeps writing (DML on flushed groups and the tail, DDL), closes and reopens cleanly", async () => {
    const copy = await copyOf(backend);
    const db = await copy.open();
    try {
      // Updates and deletes against the flushed bulk groups, and new rows.
      await db.execute("UPDATE bulk SET v = 99 WHERE v = 14");
      await db.execute("DELETE FROM bulk WHERE v = 13");
      await db.insert("bulk", { columns: { v: Array.from({ length: 100 }, () => 7) } });
      await db.execute("UPDATE docs SET body = 'espresso grinder, steel burrs' WHERE id = 1");
      await db.execute("DELETE FROM docs WHERE id = 7");
      await db.execute("UPDATE blobs SET payload = payload || '!' WHERE id = 1");
      // DDL: a column, an index, a table, a view, a type.
      await db.execute("ALTER TABLE customers ADD COLUMN nickname TEXT");
      await db.execute("UPDATE customers SET nickname = 'Hal' WHERE id = 80");
      await db.execute("CREATE INDEX orders_qty ON orders (qty)");
      await db.execute("CREATE TYPE size AS ENUM ('s', 'm', 'l')");
      await db.execute("CREATE TABLE extra (id INT PRIMARY KEY, s size NOT NULL)");
      await db.execute("INSERT INTO extra VALUES (1, 'm'), (2, 'l')");
      await db.execute("CREATE VIEW big_orders AS SELECT id FROM orders WHERE qty >= 4");
    } finally {
      await db.close();
    }
    const reopened = await copy.open();
    try {
      const bulk = BULK.filter((row) => row.v !== 13 && row.v !== 14).map((row) =>
        row.v === 7 ? { v: 7, c: row.c + 100 } : row,
      );
      expect(
        await rows(reopened, "SELECT v, count(*)::INT AS c FROM bulk GROUP BY v ORDER BY v"),
      ).toEqual([...bulk, { v: 99, c: 4096 }]);
      expect(
        await rows(reopened, "SELECT id FROM docs WHERE MATCH(body) AGAINST 'grinder' ORDER BY id"),
      ).toEqual([{ id: 1 }, { id: 4 }]);
      expect(await rows(reopened, "SELECT id FROM docs WHERE MATCH(body) AGAINST 'steel'")).toEqual(
        [{ id: 1 }],
      );
      expect(await rows(reopened, "SELECT payload FROM blobs WHERE id = 1")).toEqual([
        { payload: `${LARGE}!` },
      ]);
      expect(
        await rows(reopened, "SELECT id, nickname FROM customers WHERE id IN (6, 80) ORDER BY id"),
      ).toEqual([
        { id: 6, nickname: null },
        { id: 80, nickname: "Hal" },
      ]);
      expect(await rows(reopened, "SELECT id, s::TEXT AS s FROM extra ORDER BY id")).toEqual([
        { id: 1, s: "m" },
        { id: 2, s: "l" },
      ]);
      expect(await rows(reopened, "SELECT id FROM big_orders ORDER BY id")).toEqual([
        { id: 3 },
        { id: 4 },
        { id: 8 },
        { id: 9 },
      ]);
      // The untouched tables are exactly as stored.
      expect(await rows(reopened, "SELECT * FROM kinds ORDER BY id")).toEqual(KINDS);
      expect(await rows(reopened, "SELECT * FROM orders ORDER BY id")).toEqual(ORDERS);
      const integrity = await reopened.checkIntegrity();
      expect(integrity).toMatchObject({ ok: true, storageOk: true, checkedTables: 12 });
      expect(integrity.checkedIndexes).toBe(14);
    } finally {
      await reopened.close();
    }
  }, 60_000);

  it("serves concurrent reads and writes, and a queued second opener sees every commit", async () => {
    const copy = await copyOf(backend);
    const db = await copy.open();
    try {
      const work: Array<Promise<unknown>> = [];
      for (let i = 0; i < 20; i++) {
        work.push(
          db.execute("INSERT INTO docs VALUES ($1, $2)", [100 + i, `concurrent ${String(i)}`]),
        );
        work.push(rows(db, "SELECT count(*)::INT AS c FROM bulk"));
        work.push(rows(db, "SELECT id FROM docs WHERE MATCH(body) AGAINST 'copper' ORDER BY id"));
      }
      work.push(
        db.transaction(async (tx) => {
          await tx.execute("UPDATE customers SET tier = 4 WHERE id = 5");
          await tx.execute("INSERT INTO orders (id, customer_id, qty, price) VALUES (50, 5, 1, 2)");
        }),
      );
      const results = await Promise.all(work);
      for (let i = 0; i < 20; i++) {
        expect(results[i * 3 + 1]).toEqual([{ c: 61441 }]);
        expect(results[i * 3 + 2]).toEqual([{ id: 1 }, { id: 2 }]);
      }
    } catch (error) {
      await db.close();
      throw error;
    }
    // A second opener queues behind this owner's lock until it closes.
    const second = copy.open();
    await db.close();
    const next = await second;
    try {
      expect(await rows(next, "SELECT count(*)::INT AS c FROM docs WHERE id >= 100")).toEqual([
        { c: 20 },
      ]);
      expect(await rows(next, "SELECT id, customer_id FROM orders WHERE id = 50")).toEqual([
        { id: 50, customer_id: 5 },
      ]);
      expect((await next.checkIntegrity()).ok).toBe(true);
    } finally {
      await next.close();
    }
  }, 60_000);

  const corruptions: ReadonlyArray<{
    readonly what: string;
    readonly damage: Array<readonly [string, number]>;
    readonly code: string;
    readonly message: RegExp;
  }> = [
    {
      what: "both root slots",
      damage: [
        ["root-0", 40],
        ["root-1", 40],
      ],
      code: "MINNOW_STORE_CORRUPT",
      message: /Both root slots are corrupt/,
    },
    {
      what: "the epoch fence",
      damage: [["epoch", 4]],
      code: "MINNOW_STORE_CORRUPT",
      message: /epoch|fence/,
    },
    {
      what: "the last acknowledged log frame",
      damage: [["log", 383_000]],
      code: "MINNOW_LOG_CORRUPT",
      message: /Acknowledged log frames are missing/,
    },
    {
      // The bulk table's statistics blob, which the open reads eagerly.
      what: "an eagerly read metadata extent",
      damage: [["data", 151_562]],
      code: "MINNOW_STORE_CORRUPT",
      message: /blob at 151552 .* failed its checksum/,
    },
  ];
  for (const { what, damage, code, message } of corruptions)
    it(`refuses ${what} typed, never as an empty store, and leaves the payload alone`, async () => {
      const copy = await copyOf(backend);
      const before = await copy.payload();
      for (const [file, at] of damage) await copy.corrupt(file, at);
      const damaged = await copy.payload();
      const refusal = await rejection(copy.open());
      expect(refusal).toMatchObject({ code });
      expect(refusal.message).toMatch(message);
      // The refusal wrote nothing over the stored root, log or data.
      expect(await copy.payload()).toBe(damaged);
      // Undoing the damage opens the whole database: nothing was replaced by an empty store.
      for (const [file, at] of damage) await copy.corrupt(file, at);
      expect(await copy.payload()).toBe(before);
      const db = await copy.open();
      try {
        await expectDataset(db);
      } finally {
        await db.close();
      }
    }, 60_000);

  /** Re-seals a root slot's trailing checksum after an edit (root-slot.ts layout). */
  const resealRoot = (bytes: Uint8Array) => {
    new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).setUint32(
      bytes.length - 4,
      xxHash32(bytes, 0, 0, bytes.length - 4),
      true,
    );
  };
  const rootField = (offset: number, value: number, width: 1 | 4) => (bytes: Uint8Array) => {
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    if (width === 1) view.setUint8(offset, value);
    else view.setUint32(offset, value, true);
    resealRoot(bytes);
  };
  /** Raises the epoch identity's writer capability (the barrier) in every intact slot. */
  const futureEpochBarrier = (bytes: Uint8Array) => {
    for (let start = 0; start + 40 <= bytes.length; start += 512) {
      const slot = bytes.subarray(start, start + 40);
      const view = new DataView(slot.buffer, slot.byteOffset, 40);
      if (view.getUint32(36, true) !== xxHash32(slot, 0, 0, 36)) continue;
      view.setUint32(28, DURABLE_WRITER_VERSION + 1, true);
      view.setUint32(36, xxHash32(slot, 0, 0, 36), true);
    }
  };
  const newer: ReadonlyArray<{
    readonly what: string;
    readonly edits: ReadonlyArray<
      readonly ["root-0" | "root-1" | "epoch", (bytes: Uint8Array) => void]
    >;
    readonly message: RegExp;
  }> = [
    {
      what: "a future minimum reader in both root slots",
      edits: [
        ["root-0", rootField(16, DURABLE_READER_VERSION + 1, 4)],
        ["root-1", rootField(16, DURABLE_READER_VERSION + 1, 4)],
      ],
      message: /minimum reader/,
    },
    {
      what: "a future minimum writer barrier in both root slots",
      edits: [
        ["root-0", rootField(20, DURABLE_WRITER_VERSION + 1, 4)],
        ["root-1", rootField(20, DURABLE_WRITER_VERSION + 1, 4)],
      ],
      message: /minimum writer/,
    },
    {
      what: "a future manifest format in both root slots",
      edits: [
        ["root-0", rootField(11, MANIFEST_FORMAT_VERSION - 1, 1)],
        ["root-1", rootField(11, MANIFEST_FORMAT_VERSION - 1, 1)],
      ],
      message: /manifest format/,
    },
    {
      what: "a future epoch barrier",
      edits: [["epoch", futureEpochBarrier]],
      message: /fence|capabilit|writer|reader/i,
    },
    {
      what: "a future root beside a damaged older root",
      edits: [
        ["root-0", rootField(16, DURABLE_READER_VERSION + 1, 4)],
        [
          "root-1",
          (bytes) => {
            bytes[40] = (bytes[40] ?? 0) ^ 0xff;
          },
        ],
      ],
      message: /minimum reader/,
    },
    {
      what: "a damaged root beside a future older root",
      edits: [
        [
          "root-0",
          (bytes) => {
            bytes[40] = (bytes[40] ?? 0) ^ 0xff;
          },
        ],
        ["root-1", rootField(16, DURABLE_READER_VERSION + 1, 4)],
      ],
      message: /minimum reader/,
    },
  ];
  for (const { what, edits, message } of newer)
    it(`refuses ${what} as a newer format, writing nothing`, async () => {
      const copy = await copyOf(backend);
      const pristine = await copy.image();
      const originals = new Map<"root-0" | "root-1" | "epoch", Uint8Array>();
      for (const [file, change] of edits)
        await copy.edit(file, (bytes) => {
          originals.set(file, Uint8Array.from(bytes));
          change(bytes);
        });
      const edited = await copy.image();
      expect(edited).not.toBe(pristine);
      const refusal = await rejection(copy.open());
      expect(refusal).toBeInstanceOf(DurableFormatError);
      expect(refusal).toMatchObject({ code: "MINNOW_FORMAT_UNSUPPORTED", writtenBy: "newer" });
      expect(refusal.message).toMatch(message);
      // Not one byte changed, the epoch fence included.
      expect(await copy.image()).toBe(edited);
      for (const [file, original] of originals)
        await copy.edit(file, (bytes) => {
          bytes.set(original);
        });
      expect(await copy.image()).toBe(pristine);
      const db = await copy.open();
      try {
        await expectDataset(db);
      } finally {
        await db.close();
      }
    }, 60_000);

  it("refuses a beta's store as an older format, writing nothing", async () => {
    const copy = await copyOf(backend);
    // What the 1.0 betas wrote: reader and writer 15, manifest 18.
    for (const file of ["root-0", "root-1"] as const)
      await copy.edit(file, (bytes) => {
        if (bytes.length === 0) return;
        rootField(11, 16, 1)(bytes);
        rootField(16, 15, 4)(bytes);
        rootField(20, 15, 4)(bytes);
      });
    const edited = await copy.image();
    const refusal = await rejection(copy.open());
    expect(refusal).toBeInstanceOf(DurableFormatError);
    expect(refusal).toMatchObject({ code: "MINNOW_FORMAT_UNSUPPORTED", writtenBy: "older" });
    expect(await copy.image()).toBe(edited);
  });

  for (const remove of backend === "opfs" ? [false, true] : [false])
    it(`refuses both root slots ${remove ? "removed" : backend === "opfs" ? "emptied" : "deleted"} over an intact log, then opens whole once they are back`, async () => {
      const copy = await copyOf(backend);
      const data = await copy.data();
      const log = await copy.log();
      // The fixture's data space and log both hold the dataset.
      expect(data.size).toBeGreaterThan(0);
      const restore = await copy.dropRoots(remove);
      const refusal = await rejection(copy.open());
      expect(refusal).toMatchObject({ name: "StoreCorruptionError", code: "MINNOW_STORE_CORRUPT" });
      expect(refusal.message).toMatch(/durable WAL exists with no valid root/);
      // Never a fresh store over it: not one data byte or record was released, nor the log.
      expect(await copy.data()).toEqual(data);
      expect(await copy.log()).toBe(log);
      // Putting the roots back opens the whole database.
      await restore();
      const db = await copy.open();
      try {
        await expectDataset(db);
        expect((await db.checkIntegrity()).ok).toBe(true);
      } finally {
        await db.close();
      }
    }, 60_000);

  it("recovers a torn newer root from the older root and the whole log", async () => {
    const copy = await copyOf(backend);
    await copy.corrupt("root-1", 40);
    const db = await copy.open();
    try {
      await expectDataset(db);
    } finally {
      await db.close();
    }
  }, 60_000);

  it("refuses a corrupt flushed group page at the consuming read, and integrity names it", async () => {
    const copy = await copyOf(backend);
    // Inside the bulk table's published group pages (see the fixture's root).
    await copy.corrupt("data", 213_000);
    const db = await copy.open();
    try {
      await expect(rows(db, "SELECT sum(v)::INT AS s FROM bulk")).rejects.toMatchObject({
        code: "MINNOW_STORE_CORRUPT",
      });
      const integrity = await db.checkIntegrity();
      expect(integrity).toMatchObject({ ok: false, storageOk: false });
      expect(integrity.storageError).toMatch(/table "bulk" .* checksum mismatch/);
      // Tables whose pages are intact still read.
      expect(await rows(db, "SELECT * FROM customers ORDER BY id")).toEqual(CUSTOMERS);
    } finally {
      await db.close();
    }
  }, 60_000);
});

it("refuses a second concurrent owner of either image typed, then serves it after the first closes", async () => {
  await Promise.all(
    (["opfs", "indexeddb"] as const).map(async (backend) => {
      const copy = await copyOf(backend);
      const first = await copy.open();
      const before = await copy.payload();
      // The in-page owner holds the store; a second in-page owner cannot take it.
      await expect(copy.open()).rejects.toMatchObject({ code: "MINNOW_OWNER_UNRESPONSIVE" });
      expect(await copy.payload()).toBe(before);
      await first.execute("INSERT INTO docs VALUES (200, 'held')");
      await first.close();
      const second = await copy.open();
      try {
        expect(await rows(second, "SELECT body FROM docs WHERE id = 200")).toEqual([
          { body: "held" },
        ]);
        expect((await second.checkIntegrity()).ok).toBe(true);
      } finally {
        await second.close();
      }
    }),
  );
}, 60_000);

describe("the frozen 1.0 OPFS image without its log", () => {
  const LOG = `${opfsImage.directory}/log`;
  const HEADER_REGION = 1024;
  for (const damage of ["removed", "zero-length", "short header region"] as const)
    it(`refuses a ${damage} log under its published root, without recreating it or advancing the epoch`, async () => {
      const copy = opfsCopy();
      const log = copy.shim.readFileBytes(LOG);
      if (log === undefined) throw new Error("The fixture has no log");
      // The fixture's log holds committed frames past its header region (the replayed tail).
      expect(log.length).toBeGreaterThan(HEADER_REGION);
      if (damage === "removed") {
        const parent = await (
          await copy.shim.root.getDirectoryHandle(opfsImage.directory.split("/")[0] ?? "")
        ).getDirectoryHandle(opfsImage.directory.split("/")[1] ?? "");
        await parent.removeEntry("log");
      } else
        copy.shim.writeFileBytes(
          LOG,
          Uint8Array.from(log.subarray(0, damage === "zero-length" ? 0 : 1023)),
        );
      const damaged = await copy.image();
      const refusal = await rejection(copy.open());
      expect(refusal).toMatchObject({ name: "StoreCorruptionError", code: "MINNOW_STORE_CORRUPT" });
      expect(refusal.message).toMatch(
        damage === "removed" ? /log file is missing/ : /less than its 1024-byte header region/,
      );
      // Never an empty store: no log was created, nothing grew, and the epoch did not advance.
      expect(await copy.image()).toBe(damaged);
      if (damage === "removed") expect(copy.shim.readFileBytes(LOG)).toBeUndefined();
      copy.shim.writeFileBytes(LOG, log);
      const db = await copy.open();
      try {
        await expectDataset(db);
      } finally {
        await db.close();
      }
    }, 60_000);

  it("refuses a fresh store whose committed rows are only in its removed log", async () => {
    const shim = new MemoryOpfs();
    const locks = new SimLocks();
    const platform = {
      navigator: { storage: { getDirectory: async () => shim.root } },
      FileSystemFileHandle: SyncHandle,
    };
    const open = async () =>
      MinnowDatabase.open({ backend: (await chooseBackend("fresh", platform, locks)).backend });
    const db = await open();
    await db.execute("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT)");
    await db.execute("INSERT INTO notes VALUES (1, 'kept'), (2, 'also kept')");
    await db.close();
    const directory = await (
      await shim.root.getDirectoryHandle("minnow-core")
    ).getDirectoryHandle("fresh");
    const log = shim.readFileBytes("minnow-core/fresh/log");
    if (log === undefined) throw new Error("No log");
    const files = () =>
      ["log", "data", "root-0", "root-1", "epoch"]
        .map((file) => {
          const bytes = shim.readFileBytes(`minnow-core/fresh/${file}`);
          return `${file}:${bytes === undefined ? "-" : sha256(bytes)}`;
        })
        .join(" ");
    await directory.removeEntry("log");
    const before = files();
    await expect(open()).rejects.toMatchObject({
      name: "StoreCorruptionError",
      message: expect.stringMatching(/log file is missing/) as string,
    });
    expect(files()).toBe(before);
    shim.writeFileBytes("minnow-core/fresh/log", log);
    const reopened = await open();
    try {
      expect(await rows(reopened, "SELECT * FROM notes ORDER BY id")).toEqual([
        { id: 1, body: "kept" },
        { id: 2, body: "also kept" },
      ]);
      expect((await reopened.checkIntegrity()).ok).toBe(true);
    } finally {
      await reopened.close();
    }
  }, 60_000);
});

describe("the frozen 1.0 portable snapshot", () => {
  it("is a 1.0 snapshot of the whole dataset", () => {
    expect(readSnapshotSummary(snapshotBytes)).toMatchObject({
      version: manifest.snapshotFormatVersion,
      tableCount: manifest.snapshot.tableCount,
      rowCount: manifest.snapshot.rowCount,
      byteLength: snapshotBytes.length,
    });
    // 7 customers, 10 orders, 5 kinds, 5 audit rows, 7 docs, 2 blobs, 4 tickets, 61,441 bulk,
    // 7 accounts, 4 account lines, 1 file. The stored old keys are in no count.
    expect(manifest.snapshot.rowCount).toBe(7 + 10 + 5 + 5 + 7 + 2 + 4 + 61_441 + 7 + 4 + 1);
  });

  for (const target of ["memory", "opfs", "indexeddb"] as const)
    it(`imports into a ${target} database, keeps working, and survives a reopen`, async () => {
      const fresh = async () => {
        if (target === "memory") {
          const backend = new MemoryBackend();
          return { open: () => MinnowDatabase.open({ backend }) };
        }
        // An empty store of the same name, through the ordinary chooser.
        if (target === "opfs") {
          const shim = new MemoryOpfs();
          const locks = new SimLocks();
          return {
            open: async () =>
              MinnowDatabase.open({
                backend: (
                  await chooseBackend(
                    NAME,
                    {
                      navigator: { storage: { getDirectory: async () => shim.root } },
                      FileSystemFileHandle: SyncHandle,
                    },
                    locks,
                  )
                ).backend,
              }),
          };
        }
        const factory = new IDBFactory();
        const locks = new SimLocks();
        return {
          open: async () =>
            MinnowDatabase.open({
              backend: (await chooseBackend(NAME, { indexedDB: factory }, locks)).backend,
            }),
        };
      };
      const store = await fresh();
      const importer = await store.open();
      try {
        await importer.execute("CREATE TABLE replaced (id INT PRIMARY KEY)");
        await importer.importSnapshot(snapshotBytes);
      } finally {
        // The import replaced the database under this client; a new client reads the result.
        await importer.close();
      }
      const db = await store.open();
      try {
        await expect(rows(db, "SELECT * FROM replaced")).rejects.toThrow(/replaced/);
        await expectDataset(db);
        expect(await nextTicketSeq(db)).toBeGreaterThan(LAST_TICKET_SEQ);
        // Triggers did not fire during import, and fire on new writes.
        await db.execute("INSERT INTO kinds (id, t) VALUES (7, 'imported')");
        expect(await rows(db, "SELECT count(*)::INT AS c FROM kinds_audit")).toEqual([{ c: 6 }]);
        await db.execute("DELETE FROM bulk WHERE v = 0");
      } finally {
        await db.close();
      }
      const reopened = await store.open();
      try {
        expect(await rows(reopened, "SELECT count(*)::INT AS c FROM bulk")).toEqual([
          { c: 61_441 - 4096 },
        ]);
        expect(await rows(reopened, "SELECT note FROM kinds_audit WHERE kind_id = 7")).toEqual([
          { note: "imported" },
        ]);
        expect((await reopened.checkIntegrity()).ok).toBe(true);
      } finally {
        await reopened.close();
      }
    }, 60_000);

  it("refuses a damaged or truncated snapshot typed and leaves the target unchanged", async () => {
    const backend = new MemoryBackend();
    const db = await MinnowDatabase.open({ backend });
    const flipped = snapshotBytes.slice();
    try {
      await db.execute("CREATE TABLE kept (id INT PRIMARY KEY)");
      await db.execute("INSERT INTO kept VALUES (1)");
      for (const at of [64, snapshotBytes.length >> 1, snapshotBytes.length - 8]) {
        flipped[at] = (flipped[at] ?? 0) ^ 0xff;
        await expect(db.importSnapshot(flipped)).rejects.toMatchObject({
          code: "MINNOW_SNAPSHOT_FORMAT",
        });
        flipped[at] = (flipped[at] ?? 0) ^ 0xff;
      }
      await expect(
        db.importSnapshot(snapshotBytes.subarray(0, snapshotBytes.length - 100)),
      ).rejects.toMatchObject({ code: "MINNOW_SNAPSHOT_FORMAT" });
      // Every refusal left the target as it was, and this client still works.
      expect(await rows(db, "SELECT id FROM kept")).toEqual([{ id: 1 }]);
      // The restored bytes import.
      await db.importSnapshot(flipped);
    } finally {
      await db.close();
    }
    const imported = await MinnowDatabase.open({ backend });
    try {
      await expect(rows(imported, "SELECT id FROM kept")).rejects.toThrow(/kept/);
      expect(await rows(imported, "SELECT count(*)::INT AS c FROM customers")).toEqual([{ c: 7 }]);
    } finally {
      await imported.close();
    }
  }, 60_000);
});
