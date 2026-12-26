import {
  tryEncodeGroupAggregate,
  decodeGroupAggregate,
  decodeGroupAggregateRecord,
} from "../format/group-aggregate.js";
import { readDatabaseIdentity } from "../format/database-identity.js";
import { encodeFtsJournal, decodeFtsJournal } from "../format/fts-journal.js";
import { encodeFts, decodeFts, type FtsValues } from "../format/fts-codec.js";
import {
  encodeSnapshotCatalogHeader,
  decodeSnapshotCatalog,
  encodeSnapshotSequence,
  decodeSnapshotSequence,
} from "../write/snapshot-catalog.js";
import { ftsSemantics } from "../fts-config.js";
import {
  encodeCatalogStream,
  decodeCatalogStream,
  encodeCatalogChange,
  type CatalogStreamData,
} from "../write/catalog-stream.js";
import {
  encodeCatalogRoot,
  decodeCatalogRoot,
  encodeCatalogPage,
  decodeCatalogPage,
} from "../format/catalog-pages.js";
/** Registry law: unknown durable identities/tags/reserved bits never mean empty or decoded data. */
import fc from "fast-check";
import {
  encodeSnapshotColumnHeader,
  decodeSnapshotColumnHeader,
} from "../write/snapshot-column.js";
import {
  encodeSnapshotHeader,
  decodeSnapshotHeader,
  encodeSnapshotFrame,
  decodeSnapshotFrame,
  encodeSnapshotFooter,
  decodeSnapshotFooter,
  snapshotCrc32,
} from "../format/snapshot.js";
import {
  discoverDurableSources,
  DURABLE_EMISSIONS,
  DURABLE_REFERENCES,
} from "./durable-inventory.js";
import { expect, it } from "vitest";
import { IDBFactory } from "fake-indexeddb";
import {
  createReach,
  DURABLE_REGISTRY_REACH,
  DURABLE_FIELD_REACH,
  DURABLE_NATIVE_REACH,
  DURABLE_ALIAS_REACH,
  DURABLE_CATALOG_REACH,
  DURABLE_READ_REACH,
  DURABLE_STARTUP_REACH,
  DURABLE_OCTET_REACH,
  DURABLE_EMBEDDED_OCTET_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import {
  DURABLE_FORMATS,
  durableFields,
  DURABLE_READER_VERSION,
  DURABLE_WRITER_VERSION,
  MANIFEST_FORMAT_VERSION,
  type DurableFormatName,
  type FormatField,
} from "../durable-format.js";
import { readRunEncoding } from "../format/encoding.js";
import { ByteWriter as MetadataWriter } from "../format/bytes.js";
import { readKeyPointer, writeKeyPointer } from "../format/key-pointer.js";
import { readRunKey, writeRunKey } from "../format/run-key.js";
import { OverflowKeys, overflowKeyBytes } from "../write/overflow-keys.js";
import { DurableFormatError } from "../errors.js";
import { ByteReader as MetadataReader, ManifestCorruptionError } from "../format/bytes.js";
import { decodeDeletionBitmap } from "../format/deletion-bitmap.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { decodeRootSlot, encodeRootSlot } from "../storage/root-slot.js";
import { encodeEpochSlot, createOpfsBackend, type OpfsDirectoryLike } from "../storage/opfs.js";
import { openIndexedDb } from "../storage/idb-like.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { SimLocks } from "../storage/sim-disk.js";
import { decodeListPage, encodeListPage } from "../storage/extent-list.js";
import type { ByteBudget, ExtentReader } from "../storage/extents.js";
import {
  decodeLogHeader,
  encodeLogHeader,
  encodeFrame,
  scanLog,
  scanLogIncremental,
} from "../format/log-frame.js";
import {
  decodeGroupRoot,
  tryDecodeGroupRootView,
  decodeManifestRoot,
  decodeGroupPage,
  decodeGroupIndex,
  decodeTableStatistics,
  encodeGroupRoot,
  encodeManifestRoot,
  encodeGroupPage,
  encodeGroupIndex,
  encodeTableStatistics,
  type Parsed,
} from "../format/manifest-codec.js";
import type { ManifestRoot, GroupRoot, BlobRef, PageEntry } from "../format/manifest.js";
import { parsePage, parseDictionary } from "../page/decode.js";
import { encodeDirectory, parseDirectory } from "../page/directory.js";
import { decodePointer, encodePointer, LARGE_VALUE_BYTES } from "../page/large-value.js";
import { DistinctSketch, validateSketch } from "../page/sketch.js";
import { encodeBody, decodeBody } from "../write/body.js";
import { encodeColumn, decodeColumn } from "../write/columns.js";
import { Catalog, decodeLogged, encodeLogged } from "../write/catalog.js";
import { ByteReader } from "../write/bytes.js";
import { runRef, RunReader, blockEntries } from "../write/runs.js";
import { encodeRun } from "../write/test-support.js";
import { encodeArrayValue, decodeArrayValue } from "../vector/array-value.js";
import type { FlatVector } from "../vector/vector.js";

const budget = (): ByteBudget & { held: number } => ({
  held: 0,
  allocate(n) {
    this.held += n;
    return true;
  },
  free(n) {
    this.held -= n;
  },
});
const blob: BlobRef = {
  extent: { offset: 4096, length: 4096 },
  offset: 0,
  length: 16,
  checksum: 7,
};
const manifest: ManifestRoot = {
  formatVersion: MANIFEST_FORMAT_VERSION,
  databaseId: 1n,
  fts: { checkpoint: null, staged: null },
  sequence: 1,
  epoch: 1,
  log: { salt: 7, firstLsn: 1, rootSequence: 1 },
  globalLsn: 0,
  catalogVersion: 0,
  catalog: blob,
  nextTableId: 1,
  tables: [],
  sequences: [],
  clients: [],
  extentList: [],
};
const root: GroupRoot = {
  rowCount: 2,
  rowIds: { kind: "dense" },
  columns: [
    {
      columnId: 1,
      type: { kind: "int32", bits: 32 },
      data: { extent: blob.extent, offset: 32, length: 8 },
      directory: blob,
      statistics: { nullCount: 0, min: 3, max: 9, dictionarySize: null },
      distinctSketch: null,
      aggregateSummary: null,
    },
  ],
};
const group = {
  groupId: 1,
  firstRowId: 1,
  lastRowId: 2,
  rowCount: 2,
  liveRowCount: 2,
  root: blob,
  deletions: null,
};
const pageEntry: PageEntry = {
  offset: 0,
  length: 24,
  firstRow: 0,
  rowCount: 2,
  nullCount: 0,
  checksum: 0,
  encoding: 1,
  min: null,
  max: null,
};
const rawPage = new Uint8Array(24);
rawPage.set([1, 2, 0, 4]);
new DataView(rawPage.buffer).setUint32(4, 2, true);
new Int32Array(rawPage.buffer, 16, 2).set([3, 9]);
const directory = {
  tag: 2,
  rowCount: 2,
  scale: 0,
  hasSpecials: false,
  pages: [pageEntry],
  dictionary: null,
  sketch: null,
};
const integer: FlatVector = {
  form: "flat",
  type: { kind: "int32", bits: 32 },
  length: 2,
  validity: null,
  data: { layout: "i32", values: new Int32Array([3, 9]) },
};
interface Adapter {
  bytes: Uint8Array;
  decode: (bytes: Uint8Array, funding: ReturnType<typeof budget>) => unknown;
  repair?(bytes: Uint8Array): void;
  also?: ReadonlyArray<(bytes: Uint8Array, funding: ReturnType<typeof budget>) => unknown>;
}
const parsed =
  (decode: (bytes: Uint8Array, b: ByteBudget) => Parsed<unknown> | null) =>
  (bytes: Uint8Array, b: ReturnType<typeof budget>) => {
    const result = decode(bytes, b);
    if (result === null) throw new Error("Unexpected optional parse refusal");
    b.free(result.charge);
    return result.value;
  };
const checksum = (bytes: Uint8Array, end = bytes.length - 4, seed = 0) =>
  new DataView(bytes.buffer, bytes.byteOffset).setUint32(end, xxHash32(bytes, seed, 0, end), true);
function unsupportedEpoch(bytes: Uint8Array): boolean {
  return (
    new DataView(bytes.buffer, bytes.byteOffset).getUint32(0, true) !==
      DURABLE_FORMATS.epochSlot.magic ||
    (new DataView(bytes.buffer, bytes.byteOffset).getUint32(8, true) & 0xffe00000) !== 0 ||
    (new DataView(bytes.buffer, bytes.byteOffset).getUint32(20, true) & 0xffe00000) !== 0 ||
    new DataView(bytes.buffer, bytes.byteOffset).getUint32(24, true) !== DURABLE_READER_VERSION ||
    new DataView(bytes.buffer, bytes.byteOffset).getUint32(28, true) !== DURABLE_WRITER_VERSION ||
    new DataView(bytes.buffer, bytes.byteOffset).getUint32(32, true) !== 0
  );
}
async function epoch(bytes: Uint8Array) {
  const shim = new MemoryOpfs();
  shim.writeFileBytes("epoch", bytes);
  // Unknown identities must be refused before even creating another native file.
  const unsupported = unsupportedEpoch(bytes);
  if (unsupported)
    shim.setWriteFault(() => {
      throw new Error("mutation before format refusal");
    });
  const backend = createOpfsBackend({
    name: "registry",
    directory: shim.root,
    locks: new SimLocks(),
  });
  const lease = await backend.acquire();
  await lease.release();
  return 1;
}
async function epochIdb(bytes: Uint8Array) {
  const factory = new IDBFactory(),
    raw = await openIndexedDb(factory, "epoch-registry");
  await raw.transaction(["meta"], "readwrite", "strict", (tx) =>
    tx.store("meta").put("epoch", bytes.slice().buffer),
  );
  const backend = createIndexedDbBackend({
    name: "epoch-registry",
    locks: new SimLocks(),
    database: () => ({
      close: () => raw.close(),
      transaction: (stores, mode, durability, body) =>
        raw.transaction(stores, mode, durability, (tx) =>
          body({
            abort: (error) => tx.abort(error),
            store: (name) => {
              const store = tx.store(name);
              return {
                ...store,
                put: (key, value) => {
                  if (unsupportedEpoch(bytes)) throw new Error("mutation before format refusal");
                  store.put(key, value);
                },
              };
            },
          }),
        ),
    }),
  });
  const lease = await backend.acquire();
  await lease.release();
  return 1;
}
function runAdapter(
  part: "runBlock" | "runBloom" | "runIndex" | "runFences" | "runBloomDirectory",
): Adapter {
  const run = encodeRun([{ key: new Uint8Array([97]), entries: [{ rowId: 1, tombstone: false }] }]);
  if (run === null) throw new Error("Missing run");
  let offset = 0;
  const extent = { offset: 4096, length: 4096 };
  const refs = run.parts.map((bytes) => {
    const ref = { extent, offset, length: bytes.length, checksum: xxHash32(bytes) };
    offset += bytes.length;
    return ref;
  });
  const target =
    part === "runBlock"
      ? 0
      : part === "runBloom"
        ? 1
        : part === "runIndex"
          ? run.parts.length - 3
          : part === "runFences"
            ? run.parts.length - 2
            : run.parts.length - 1;
  const bytes = run.parts[target];
  if (bytes === undefined) throw new Error("Missing run part");
  const spaceFor = (changed: Uint8Array): ExtentReader => ({
    peek: (ref) => {
      const index = refs.findIndex((r) => r.offset === ref.offset);
      return index === target ? changed : (run.parts[index] ?? null);
    },
    read: () => Promise.reject(new Error("Resident run unexpectedly read storage")),
  });
  const visit = async (changed: Uint8Array, b: ReturnType<typeof budget>, cursor: boolean) => {
    const space = spaceFor(changed),
      reader = await RunReader.open(space, runRef(run, refs), b, b);
    const out: Array<{ rowId: number; tombstone: boolean }> = [];
    try {
      if (cursor)
        await reader.cursor(space, b, (_key, rowId, tombstone) => {
          out.push({ rowId, tombstone });
          return false;
        });
      else await reader.lookup(space, new Uint8Array([97]), out, b);
      expect(out).toHaveLength(1); // Proves Bloom/bounds did not bypass the block.
      return out;
    } finally {
      b.free(reader.bytes);
    }
  };
  return {
    bytes,
    also:
      part === "runBlock"
        ? [(changed, b) => visit(changed, b, false), (changed, b) => visit(changed, b, true)]
        : [],
    decode: (changed, b) => {
      if (part === "runBlock") {
        const out: Array<{ key: Uint8Array; rowId: number; tombstone: boolean }> = [];
        blockEntries(changed, out);
        return out;
      }
      const space = spaceFor(changed);
      const reader = RunReader.open(space, runRef(run, refs), b, b);
      if (reader instanceof Promise) throw new Error("Unexpected asynchronous resident run");
      b.free(reader.bytes);
      return reader;
    },
  };
}
function overflowAdapters(): Pick<
  Record<DurableFormatName, Adapter>,
  "runKeyPointer" | "runKeyDescriptor" | "runKeyDirectory" | "runKeyPayload"
> {
  const payload = new Uint8Array(2049).fill(97),
    key = {
      kind: "overflow" as const,
      length: payload.length,
      prefix: payload.slice(0, 32),
      chunks: [{ offset: 0, length: payload.length, checksum: xxHash32(payload) }],
    },
    descriptor = new MetadataWriter();
  writeRunKey(descriptor, key, payload.length);
  const directory = new MetadataWriter();
  directory.u32(DURABLE_FORMATS.runKeyDirectory.magic);
  directory.u8(1);
  for (const byte of descriptor.finish()) directory.u8(byte);
  const dir = directory.finish(),
    pointer = {
      kind: "overflow" as const,
      length: payload.length,
      prefix: key.prefix,
      directory: { offset: payload.length, length: dir.length, checksum: xxHash32(dir) },
    },
    encoded = new MetadataWriter();
  writeKeyPointer(encoded, pointer, 4096);
  const decode =
    (which: "directory" | "payload") =>
    async (bytes: Uint8Array, funding: ReturnType<typeof budget>) => {
      const run = encodeRun([
        { key: Uint8Array.of(97), entries: [{ rowId: 1, tombstone: false }] },
      ]);
      if (run === null) throw new Error("missing run");
      const ref = {
        ...runRef(
          run,
          run.parts.map((part, i) => ({ ...blob, offset: i * 128, length: part.length })),
        ),
        encoding: 2 as const,
        entries: { ...blob, offset: 4096 },
        keyStorage: {
          minimum: encoded.finish(),
          maximum: encoded.finish(),
          maxKeyBytes: payload.length,
        },
      };
      const space: ExtentReader = {
        peek: (ref) =>
          ref.offset === payload.length
            ? which === "directory"
              ? bytes
              : dir
            : which === "payload"
              ? bytes
              : payload,
        read: () => Promise.reject(new Error("unexpected cold read")),
      };
      const charge = overflowKeyBytes(ref);
      funding.allocate(charge);
      const keys = new OverflowKeys(ref, space, funding, new AbortController().signal);
      try {
        expect(await keys.resolve(pointer)).toEqual(payload);
        return 1;
      } finally {
        keys.close();
        funding.free(charge);
      }
    };
  return {
    runKeyPointer: {
      bytes: encoded.finish(),
      decode: (bytes) => {
        const r = new MetadataReader(bytes),
          p = readKeyPointer(r, 4096);
        r.end();
        return p;
      },
    },
    runKeyDescriptor: {
      bytes: descriptor.finish(),
      decode: (bytes) => {
        const r = new MetadataReader(bytes),
          p = readRunKey(r, payload.length);
        r.end();
        return p;
      },
    },
    runKeyDirectory: { bytes: dir, decode: decode("directory") },
    runKeyPayload: { bytes: payload, decode: decode("payload") },
  };
}
function ftsAdapters(): Pick<
  Record<Exclude<DurableFormatName, "indexedDb">, Adapter>,
  keyof FtsValues
> {
  const values: FtsValues = {
    ftsRoot: {
      kind: "column",
      ftsId: 1,
      tableId: 1,
      columnId: 1,
      schemaVersion: 1,
      generation: 1,
      mutationEpoch: 0,
      state: "ready",
      owner: null,
      leaseUntil: 0,
      baseLsn: 0,
      throughLsn: 0,
      nextRowId: 1,
      documentCount: 0,
      tokenCount: 0n,
      terms: null,
      documents: null,
      deltas: null,
      ...ftsSemantics(),
    },
    ftsTerms: {
      kind: "leaf",
      entries: [{ term: "a", postings: { ref: blob, first: 1, last: 1, count: 1, tokens: 1n } }],
    },
    ftsPostings: { kind: "leaf", ids: Float64Array.of(1, 4), frequencies: Uint16Array.of(2, 3) },
    ftsDocuments: {
      kind: "leaf",
      ids: Float64Array.of(1, 4),
      lengths: Uint16Array.of(0, 3),
      renderable: Uint8Array.of(0, 1),
    },
    ftsDelta: { kind: "leaf", ftsId: 1, generation: 1, mutationEpoch: 0, entries: [] },
  };
  const adapter = (kind: keyof FtsValues): Adapter => {
    const account = budget(),
      encoded = encodeFts(kind, values[kind], account);
    const bytes = encoded.bytes.slice();
    encoded.close();
    expect(account.held).toBe(0);
    return {
      bytes,
      decode(source) {
        const parsed = decodeFts(kind, source, account);
        try {
          return parsed.value;
        } finally {
          account.free(parsed.charge);
        }
      },
    };
  };
  return {
    ftsRoot: adapter("ftsRoot"),
    ftsTerms: adapter("ftsTerms"),
    ftsPostings: adapter("ftsPostings"),
    ftsDocuments: adapter("ftsDocuments"),
    ftsDelta: adapter("ftsDelta"),
  };
}
function ackFrame(bytes: Uint8Array): Uint8Array {
  return encodeLogHeader({
    salt: 7,
    generation: 1,
    ackEnd: bytes.length,
    ackChain: new DataView(bytes.buffer, bytes.byteOffset).getUint32(bytes.length - 4, true),
    ackLsn: 1,
    rootSequence: manifest.log.rootSequence,
  });
}
function adapters(): Record<Exclude<DurableFormatName, "indexedDb">, Adapter> {
  const header = { id: new Uint8Array(16), sourceLsn: 3 };
  const snapshot = new Uint8Array(64);
  encodeSnapshotHeader(header, snapshot);
  const snapshotFrame = new Uint8Array(48);
  encodeSnapshotFrame(
    { kind: 1, ordinal: 0, objectId: 1, partIndex: 0, payload: new Uint8Array(0) },
    snapshotFrame,
  );
  const footer = new Uint8Array(80);
  encodeSnapshotFooter(
    header,
    { frames: 3, objects: 1, tables: 0, rows: 0, columnBytes: 0, catalogCrc: 1, streamCrc: 1 },
    footer,
  );
  const portable = new Uint8Array(16);
  encodeSnapshotColumnHeader(integer.type, 2, portable);
  const journal = encodeFtsJournal(
    {
      kind: "prepared",
      transaction: 1,
      ordinal: 1,
      previous: null,
      entries: [
        {
          kind: "invalidate",
          tableId: 1,
          schemaVersion: 1,
          ftsId: 1,
          columnId: 1,
          generation: 1,
          mutationEpoch: 0,
        },
      ],
    },
    budget(),
  );
  const journalBytes = journal.bytes.slice();
  journal.close();
  const nativeCatalog = Catalog.empty().encode(),
    portableCatalog = new Uint8Array(24 + nativeCatalog.length);
  encodeSnapshotCatalogHeader(nativeCatalog.length, 0, portableCatalog.subarray(0, 24));
  portableCatalog.set(nativeCatalog, 24);
  const sequenceBudget = budget(),
    encodedSequence = encodeSnapshotSequence(
      { sequenceId: 1, reservedThrough: -2n },
      sequenceBudget,
    ),
    sequence = encodedSequence.bytes.slice();
  encodedSequence.close();
  expect(sequenceBudget.held).toBe(0);
  const aggregateFunding = budget();
  const aggregateSource = root.columns[0];
  if (aggregateSource === undefined) throw new Error("Missing aggregate registry source");
  const aggregate = tryEncodeGroupAggregate(
    {
      nonNullCount: 2,
      sum: {
        coefficient: 12n,
        coefficientScale: 0,
        resultScale: 0,
        nanCount: 0,
        positiveInfinityCount: 0,
        negativeInfinityCount: 0,
      },
    },
    root.rowCount,
    aggregateSource,
    aggregateFunding,
  );
  if (aggregate === null) throw new Error("Missing aggregate registry bytes");
  const aggregateBytes = aggregate.bytes.slice();
  aggregateFunding.free(aggregate.charge);
  expect(aggregateFunding.held).toBe(0);
  return {
    groupAggregate: {
      bytes: aggregateBytes,
      decode: parsed((bytes, b) => decodeGroupAggregate(bytes, root.rowCount, aggregateSource, b)),
      also: [
        parsed((bytes, b) => decodeGroupAggregateRecord(bytes, root.rowCount, aggregateSource, b)),
      ],
    },
    ftsJournal: { bytes: journalBytes, decode: parsed(decodeFtsJournal) },
    ...ftsAdapters(),
    snapshotCatalog: { bytes: portableCatalog, decode: parsed(decodeSnapshotCatalog) },
    snapshotSequence: { bytes: sequence, decode: parsed(decodeSnapshotSequence) },
    snapshotColumn: {
      bytes: portable,
      decode: (bytes) => decodeSnapshotColumnHeader(integer.type, bytes),
    },
    snapshot: {
      bytes: snapshot,
      decode: decodeSnapshotHeader,
      repair: (bytes) =>
        new DataView(bytes.buffer).setUint32(60, snapshotCrc32(bytes.subarray(0, 60)), true),
    },
    snapshotFrame: {
      bytes: snapshotFrame,
      decode: decodeSnapshotFrame,
      repair: (bytes) => {
        const v = new DataView(bytes.buffer);
        v.setUint32(36, snapshotCrc32(bytes.subarray(0, 36)), true);
        v.setUint32(40, snapshotCrc32(bytes.subarray(0, 40)), true);
      },
    },
    snapshotFooter: { bytes: footer, decode: (bytes) => decodeSnapshotFooter(header, bytes) },
    rootSlot: {
      bytes: encodeRootSlot(1, new Uint8Array([1, 2, 3])),
      decode: (bytes) => decodeRootSlot(bytes),
      repair: checksum,
    },
    epochSlot: {
      bytes: encodeEpochSlot(1),
      decode: epoch,
      also: [epochIdb],
      repair: (bytes) => {
        checksum(bytes, 12);
        checksum(bytes);
      },
    },
    logHeader: {
      bytes: encodeLogHeader({
        salt: 7,
        generation: 1,
        ackEnd: 0,
        ackChain: 7,
        ackLsn: 0,
        rootSequence: 1,
      }),
      decode: decodeLogHeader,
      repair: (bytes) => checksum(bytes, 48),
    },
    logFrame: {
      bytes: encodeFrame(
        { salt: 7, lsn: 1, partIndex: 0, partCount: 1 },
        encodeBody({ request: null, effects: [] }),
        7,
      ).bytes,
      decode: (bytes) => scanLog(bytes, [ackFrame(bytes), null], manifest.log),
      repair: (bytes) => checksum(bytes, bytes.length - 4, 7),
      also: [
        async (bytes, b) => {
          let delivered = 0;
          try {
            return await scanLogIncremental(
              {
                length: bytes.length,
                read: (offset, length) => Promise.resolve(bytes.subarray(offset, offset + length)),
              },
              [ackFrame(bytes), null],
              manifest.log,
              {
                part: () => {
                  delivered++;
                },
                commit: () => undefined,
                abandon: () => undefined,
              },
              b,
            );
          } catch (error) {
            expect(delivered).toBe(0);
            throw error;
          }
        },
      ],
    },
    manifest: { bytes: encodeManifestRoot(manifest), decode: parsed(decodeManifestRoot) },
    databaseIdentity: {
      bytes: new Uint8Array([1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
      decode: (bytes) => {
        const reader = new MetadataReader(bytes);
        readDatabaseIdentity(reader);
        reader.end();
      },
    },
    groupRoot: {
      bytes: encodeGroupRoot(root),
      decode: parsed(decodeGroupRoot),
      also: [parsed(tryDecodeGroupRootView)],
    },
    deletionBitmap: {
      bytes: new Uint8Array([1, 0, 0, 0]),
      decode: (bytes) => decodeDeletionBitmap(bytes, 2),
    },
    groupPage: { bytes: encodeGroupPage([group]), decode: parsed(decodeGroupPage) },
    groupIndex: {
      bytes: encodeGroupIndex([
        { ref: blob, firstRowId: 1, lastRowId: 2, groupCount: 1, rowCount: 2, liveRowCount: 2 },
      ]),
      decode: parsed(decodeGroupIndex),
    },
    tableStatistics: {
      bytes: encodeTableStatistics({
        groupCount: 1,
        columns: [
          { columnId: 1, nullCount: 0, values: 2, bytes: 8, unbounded: false, min: 3, max: 9 },
        ],
      }),
      decode: parsed(decodeTableStatistics),
    },
    extentList: {
      bytes: encodeListPage([{ offset: 4096, length: 4096 }]),
      decode: (bytes) => decodeListPage(bytes, { blob, first: 4096, count: 1 }),
    },
    pageDirectory: {
      bytes: encodeDirectory(directory),
      decode: (bytes) => parseDirectory(bytes, 4096),
    },
    page: { bytes: rawPage, decode: (bytes) => parsePage(bytes, pageEntry, 2) },
    largeValue: {
      bytes: encodePointer({ offset: 0, length: LARGE_VALUE_BYTES + 1, checksums: [7] }),
      decode: (bytes) => decodePointer(bytes, 0, bytes.length),
    },
    sketch: {
      bytes: new DistinctSketch().serialize(),
      decode: (bytes) => DistinctSketch.parse(bytes),
      also: [(bytes) => validateSketch(bytes)],
    },
    commitBody: { bytes: encodeBody({ request: null, effects: [] }), decode: decodeBody },
    column: {
      bytes: encodeColumn(integer, 0, 2),
      decode: (bytes) => decodeColumn(bytes, integer.type),
    },
    catalogRoot: {
      bytes: encodeCatalogRoot({
        depth: 0,
        bytes: 1,
        pages: 1,
        children: [{ ref: blob, bytes: 1, pages: 1 }],
      }),
      decode: parsed(decodeCatalogRoot),
    },
    catalogPage: {
      bytes: encodeCatalogPage({ offset: 0, data: new Uint8Array([1]) }),
      decode: parsed(decodeCatalogPage),
    },
    catalog: { bytes: Catalog.empty().encode(), decode: (bytes) => Catalog.decode(bytes) },
    catalogChange: {
      bytes: encodeLogged({ op: "dropTable", tableId: 1, expectedVersion: 0, version: 1 }),
      decode: decodeLogged,
    },
    ...overflowAdapters(),
    runBlock: runAdapter("runBlock"),
    runIndex: runAdapter("runIndex"),
    runFences: runAdapter("runFences"),
    runBloomDirectory: runAdapter("runBloomDirectory"),
    runBloom: runAdapter("runBloom"),
    arrayValue: {
      bytes: encodeArrayValue(
        { kind: "bool" },
        { dimensions: [1], lowerBounds: [1], elements: [true] },
      ),
      decode: (bytes) => decodeArrayValue({ kind: "bool" }, bytes),
    },
  };
}
function fieldValue(view: DataView, field: FormatField, value: number): void {
  if (field.width === 1) view.setUint8(field.offset, value);
  else if (field.width === 2) view.setUint16(field.offset, value, true);
  else view.setUint32(field.offset, value, true);
}
async function refused(adapter: Adapter, bytes: Uint8Array, label: string): Promise<void> {
  const before = bytes.slice();
  for (const decode of [adapter.decode, ...(adapter.also ?? [])]) {
    const b = budget();
    let failure: unknown;
    try {
      await decode(bytes, b);
    } catch (error) {
      failure = error;
    }
    expect(failure, label).toBeInstanceOf(Error);
    const code = (failure as { code?: unknown }).code;
    expect(typeof code, label).toBe("string");
    expect(code, label).toMatch(/^MINNOW_/u);
    expect(b.held, label).toBe(0);
    expect(bytes, label).toEqual(before);
  }
}
for (const seed of seedsFor("next-durable-registry", [0xb221, 0xb222]))
  it(`sweeps every registered decoder with unknown identity/tag and reserved bits seed ${String(seed)}`, async () => {
    const all = adapters();
    const names = Object.keys(all) as Array<keyof typeof all>;
    const reach = createReach("durable decoder registry", DURABLE_REGISTRY_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 2, max: 255 }),
        fc.integer({ min: 0, max: 31 }),
        async (unknown, bit) => {
          reach.beginHistory();
          for (const name of names) {
            const adapter = all[name],
              b = budget();
            await adapter.decode(adapter.bytes, b);
            for (const decode of adapter.also ?? []) await decode(adapter.bytes, b);
            expect(b.held, name).toBe(0);
            reach.reach(name);
            for (const field of durableFields(name)) {
              const original = new DataView(adapter.bytes.buffer, adapter.bytes.byteOffset);
              const old =
                field.width === 1
                  ? original.getUint8(field.offset)
                  : field.width === 2
                    ? original.getUint16(field.offset, true)
                    : original.getUint32(field.offset, true);
              const values: number[] = [];
              if (field.values !== undefined) {
                let probe =
                  field.name === "magic" ? (Number(field.values[0]) ^ (1 << bit)) >>> 0 : unknown;
                while (field.values.includes(probe)) probe = (probe + 1) >>> 0;
                const maximum = 2 ** (8 * field.width) - 1;
                for (const value of [
                  probe,
                  0,
                  1,
                  (old | 256) >>> 0,
                  (old | 65536) >>> 0,
                  (old | 16777216) >>> 0,
                ])
                  if (value <= maximum && !field.values.includes(value)) values.push(value);
              } else
                for (let bit = 0; bit < field.width * 8; bit++)
                  if (((field.mask ?? 0) & (1 << bit)) === 0) values.push((old | (1 << bit)) >>> 0);
              for (const value of new Set(values)) {
                const bytes = adapter.bytes.slice();
                fieldValue(new DataView(bytes.buffer), field, value);
                adapter.repair?.(bytes);
                await refused(adapter, bytes, `${name}.${field.name}:${String(value)}`);
              }
            }
            // Exercise the actual named parent, not an unrelated version gate.
            const format = DURABLE_FORMATS[name];
            if (format.versionIn === "parent") {
              const parentName = format.parent as keyof typeof all;
              const parent = all[parentName];
              const field = DURABLE_FORMATS[parentName].fields.find((f) => f.name === "version");
              if (field === undefined) throw new Error(`Missing parent version: ${parentName}`);
              const bytes = parent.bytes.slice();
              let future = unknown;
              while ((field as FormatField).values?.includes(future)) future++;
              fieldValue(new DataView(bytes.buffer), field, future);
              parent.repair?.(bytes);
              await refused(
                {
                  bytes: adapter.bytes,
                  decode: async (child, b) => {
                    await parent.decode(bytes, b);
                    return adapter.decode(child, b);
                  },
                },
                adapter.bytes.slice(),
                `${name}.${parentName} version`,
              );
            }
          }
        },
      ),
      { seed, numRuns: 12 },
    );
    reach.assertReached();
  }, 60_000);

for (const seed of seedsFor("next-durable-aliases", [0xb227, 0xb228]))
  it(`sweeps lazy roots and dictionary parsing independently seed ${String(seed)}`, async () => {
    const reach = createReach("durable aliases", DURABLE_ALIAS_REACH);
    await fc.assert(
      fc.asyncProperty(fc.integer({ min: 2, max: 255 }), async (unknown) => {
        reach.beginHistory();
        const manifestBytes = encodeManifestRoot(manifest),
          metadata = new MetadataReader(manifestBytes);
        metadata.u32();
        metadata.u8();
        const extents = metadata.count(2);
        for (let i = 0; i < extents; i++) {
          metadata.uint();
          metadata.uint();
        }
        for (const version of [0, 1, MANIFEST_FORMAT_VERSION + 1 + (unknown % 124)]) {
          const bytes = manifestBytes.slice();
          bytes[metadata.at] = version;
          await refused(
            { bytes, decode: parsed(decodeManifestRoot) },
            bytes,
            "logical manifest version",
          );
        }
        reach.reach("logical manifest");
        const rootBytes = encodeGroupRoot(root);
        rootBytes[4] = unknown;
        await refused(
          { bytes: rootBytes, decode: parsed(tryDecodeGroupRootView) },
          rootBytes,
          "lazy root version",
        );
        reach.reach("lazy root");
        const bytes = new Uint8Array(27);
        bytes.set([1, 6, 0, 4]);
        const view = new DataView(bytes.buffer);
        view.setUint32(4, 1, true);
        view.setUint32(8, 3, true);
        view.setUint32(20, 3, true);
        bytes.set([97, 98, 99], 24);
        const entry = { ...pageEntry, rowCount: 1, length: bytes.length };
        const adapter: Adapter = { bytes, decode: (bytes) => parseDictionary(bytes, entry, 6) };
        adapter.decode(bytes, budget());
        for (const field of DURABLE_FORMATS.page.fields) {
          const mutated = bytes.slice();
          fieldValue(new DataView(mutated.buffer), field, field.mask === 0 ? 1 : 255);
          await refused(adapter, mutated, `dictionary.${field.name}`);
        }
        reach.reach("dictionary");
      }),
      { seed, numRuns: 12 },
    );
    reach.assertReached();
  });

it("has a real adapter for every implemented byte decoder including portable snapshot1", () => {
  const all = adapters();
  expect(DURABLE_READER_VERSION).toBeGreaterThanOrEqual(1);
  expect(DURABLE_READER_VERSION).toBeLessThanOrEqual(0xffffffff);
  expect(DURABLE_WRITER_VERSION).toBeGreaterThanOrEqual(1);
  expect(DURABLE_WRITER_VERSION).toBeLessThanOrEqual(0xffffffff);
  expect(MANIFEST_FORMAT_VERSION).toBeGreaterThanOrEqual(2);
  expect(MANIFEST_FORMAT_VERSION).toBeLessThanOrEqual(257);
  const discovered = discoverDurableSources();
  expect([...discovered.sites.keys()].sort()).toEqual(Object.keys(DURABLE_EMISSIONS).sort());
  for (const [site, count] of discovered.sites)
    expect(count, site).toBe(DURABLE_EMISSIONS[site]?.count);
  expect(discovered.refs).toEqual(Object.keys(DURABLE_REFERENCES).sort());
  const emitted = new Set(Object.values(DURABLE_EMISSIONS).flatMap((site) => site.kinds));
  for (const kinds of Object.values(DURABLE_REFERENCES))
    for (const kind of kinds) expect(emitted.has(kind), `unemitted reference ${kind}`).toBe(true);
  expect(
    Object.keys(DURABLE_FORMATS)
      .filter((name) => name !== "indexedDb")
      .sort(),
  ).toEqual([...emitted].filter((kind) => kind !== "indexedDb").sort());
  expect(Object.keys(all).sort()).toEqual(
    [...emitted].filter((kind) => kind !== "indexedDb").sort(),
  );
  expect([...DURABLE_REGISTRY_REACH].sort()).toEqual(Object.keys(all).sort());
  expect(DURABLE_FORMATS.snapshot.state).toBe("implemented");
  expect(Object.isFrozen(DURABLE_FORMATS.page.fields)).toBe(true);
}, 60_000); // The source inventory builds a TypeScript program, independently of decoder execution.

for (const seed of seedsFor("next-durable-fields", [0xb223, 0xb224]))
  it(`refuses embedded discriminators before returning decoded values seed ${String(seed)}`, async () => {
    const reach = createReach("embedded durable fields", DURABLE_FIELD_REACH);
    await fc.assert(
      fc.asyncProperty(fc.integer({ min: 2, max: 255 }), async (unknown) => {
        reach.beginHistory();
        const body = encodeBody({ request: null, effects: [] });
        body[1] = unknown;
        await refused({ bytes: body, decode: decodeBody }, body, "commit request flag");
        reach.reach("request flag");
        const column = encodeColumn(integer, 0, 2);
        column[2] = unknown;
        await refused(
          { bytes: column, decode: (bytes) => decodeColumn(bytes, integer.type) },
          column,
          "column validity flag",
        );
        reach.reach("column flag");
        // NULL payloads are ignored (vector contract); the same live byte is a strict boolean.
        const boolean: FlatVector = {
          form: "flat",
          type: { kind: "bool" },
          length: 1,
          validity: new Uint32Array([0]),
          data: { layout: "bool", values: new Uint8Array([unknown]) },
        };
        expect(decodeColumn(encodeColumn(boolean, 0, 1), boolean.type).validity).toEqual(
          boolean.validity,
        );
        reach.reach("NULL payload");
        const live = encodeColumn({ ...boolean, validity: null }, 0, 1);
        await refused(
          { bytes: live, decode: (bytes) => decodeColumn(bytes, boolean.type) },
          live,
          "live boolean payload",
        );
        reach.reach("column boolean");
        const array = encodeArrayValue(
          { kind: "bool" },
          { dimensions: [1], lowerBounds: [1], elements: [true] },
        );
        array[array.length - 1] = unknown;
        await refused(
          { bytes: array, decode: (bytes) => decodeArrayValue({ kind: "bool" }, bytes) },
          array,
          "array boolean",
        );
        reach.reach("array boolean");
        const change = encodeCatalogChange({
          op: `future-${String(unknown)}`,
          expectedVersion: 0,
          version: 1,
          tableId: 1,
        } as unknown as Parameters<typeof encodeCatalogChange>[0]);
        await refused({ bytes: change, decode: decodeLogged }, change, "catalog operation");
        reach.reach("catalog operation");
        const run = adapters().runBlock.bytes.slice();
        run[run.length - 1] = unknown | 2;
        await refused(runAdapter("runBlock"), run, "run flags");
        reach.reach("run flags");
        const nullArray = encodeArrayValue(
          { kind: "bool" },
          { dimensions: [1], lowerBounds: [1], elements: [null] },
        );
        nullArray[12] = (nullArray[12] ?? 0) | 128;
        await refused(
          { bytes: nullArray, decode: (bytes) => decodeArrayValue({ kind: "bool" }, bytes) },
          nullArray,
          "array bitmap reserved bits",
        );
        reach.reach("array bitmap");
        const padding = new Uint8Array(32);
        padding.set([1, 2, 1, 4]);
        new DataView(padding.buffer).setUint32(4, 2, true);
        padding[16] = 1;
        padding[20] = 1; // bit words end20; bytes20..23 reserved alignment.
        await refused(
          {
            bytes: padding,
            decode: (bytes) => parsePage(bytes, { ...pageEntry, nullCount: 1, length: 32 }, 2),
          },
          padding,
          "page alignment padding",
        );
        reach.reach("page padding");
        const allNull = new Uint8Array(16);
        const family = 11 + (unknown % 245);
        allNull.set([2, family, 2, 0]);
        new DataView(allNull.buffer).setUint32(4, 1, true);
        await refused(
          {
            bytes: allNull,
            decode: (bytes) =>
              parsePage(
                bytes,
                { ...pageEntry, length: 16, encoding: 2, rowCount: 1, nullCount: 1 },
                family,
              ),
          },
          allNull,
          "unknown all-null family",
        );
        const frame = adapters().logFrame;
        const invalidPadding = frame.bytes.slice();
        invalidPadding[invalidPadding.length - 5] = unknown;
        frame.repair?.(invalidPadding);
        await refused(frame, invalidPadding, "frame alignment padding");
      }),
      { seed, numRuns: 16 },
    );
    reach.assertReached();
  });

for (const seed of seedsFor("next-durable-idb", [0xb225, 0xb226]))
  it(`refuses future native IDB versions without changing the database seed ${String(seed)}`, async () => {
    await fc.assert(
      fc.asyncProperty(fc.integer({ min: 3, max: 100 }), async (version) => {
        const factory = new IDBFactory();
        await new Promise<void>((resolve, reject) => {
          const request = factory.open("future", version);
          request.onupgradeneeded = () =>
            request.result.createObjectStore("meta").put("kept", "witness");
          request.onsuccess = () => {
            request.result.close();
            resolve();
          };
          request.onerror = () => reject(request.error ?? new Error("fixture"));
        });
        let failure: unknown;
        try {
          const db = await openIndexedDb(factory, "future");
          db.close();
        } catch (error) {
          failure = error;
        }
        expect(failure).toBeInstanceOf(Error);
        expect(typeof (failure as { code?: unknown }).code).toBe("string");
        expect((failure as { code?: unknown }).code).toMatch(/^MINNOW_/u);
        expect(await factory.databases()).toEqual([{ name: "future", version }]);
      }),
      { seed, numRuns: 8 },
    );
  });

for (const seed of seedsFor("next-durable-native-open", [0xb229, 0xb22a]))
  it(`refuses unknown native roots and log headers before writes seed ${String(seed)}`, async () => {
    const reach = createReach("durable native", DURABLE_NATIVE_REACH);
    await fc.assert(
      fc.asyncProperty(fc.integer({ min: 2, max: 255 }), async (unknown) => {
        reach.beginHistory();
        const all = adapters();
        for (const name of ["rootSlot", "logHeader"] as const) {
          reach.reach(name);
          const adapter = all[name];
          // A changed identity or capability lane is another version's format; a set reserved bit
          // under this version's identity is damage (logHeader's u53 high words).
          const mutations: Array<{ bytes: Uint8Array; code: string }> = [];
          for (const field of durableFields(name)) {
            const code =
              field.mask === undefined ? "MINNOW_FORMAT_UNSUPPORTED" : "MINNOW_STORE_CORRUPT";
            const original = new DataView(adapter.bytes.buffer, adapter.bytes.byteOffset);
            const old =
              field.width === 1
                ? original.getUint8(field.offset)
                : field.width === 2
                  ? original.getUint16(field.offset, true)
                  : original.getUint32(field.offset, true);
            const values: number[] = [];
            if (field.values !== undefined) {
              let value = unknown;
              while (field.values.includes(value)) value++;
              values.push(value);
            } else {
              for (let bit = 0; bit < field.width * 8; bit++)
                if (((field.mask ?? 0) & (1 << bit)) === 0) values.push((old | (1 << bit)) >>> 0);
            }
            for (const value of values) {
              const bytes = adapter.bytes.slice();
              fieldValue(new DataView(bytes.buffer), field, value);
              adapter.repair?.(bytes);
              mutations.push({ bytes, code });
            }
          }
          reach.reach("all registered native fields");
          if (name === "logHeader") reach.reach("reserved u53 bits");
          for (const { bytes, code } of mutations) {
            const shim = new MemoryOpfs();
            const file = name === "rootSlot" ? "root-0" : "log";
            shim.writeFileBytes(file, bytes);
            let writes = 0;
            shim.setWriteFault(() => {
              writes++;
              throw new Error("native mutation before format refusal");
            });
            const backend = createOpfsBackend({
              name: "future",
              directory: shim.root,
              locks: new SimLocks(),
            });
            let failure: unknown;
            try {
              const lease = await backend.acquire();
              await lease.release();
            } catch (error) {
              failure = error;
            }
            expect(failure).toBeInstanceOf(Error);
            expect((failure as { code?: unknown }).code).toBe(code);
            expect(writes).toBe(0);
            const names: string[] = [];
            for await (const name of shim.root.keys()) names.push(name);
            expect(names).toEqual([file]);
            expect(shim.readFileBytes(file)).toEqual(bytes);
            reach.reach("OPFS");
            const factory = new IDBFactory();
            const raw = await openIndexedDb(factory, "future");
            await raw.transaction(["meta", "roots"], "readwrite", "strict", (tx) => {
              tx.store("meta").put("epoch", encodeEpochSlot(7).buffer);
              tx.store(name === "rootSlot" ? "roots" : "meta").put(
                name === "rootSlot" ? "slot-0" : "header-0",
                bytes.slice().buffer,
              );
            });
            const idb = createIndexedDbBackend({
              name: "future",
              database: () => raw,
              locks: new SimLocks(),
            });
            let idbFailure: unknown;
            try {
              const lease = await idb.acquire();
              await lease.release();
            } catch (error) {
              idbFailure = error;
            }
            expect(idbFailure).toBeInstanceOf(Error);
            expect((idbFailure as { code?: unknown }).code).toBe(code);
            const verify = await openIndexedDb(factory, "future");
            try {
              await verify.transaction(["meta", "roots"], "readonly", "relaxed", (tx) => {
                tx.store("meta").get("epoch", (value) =>
                  expect(value).toEqual(encodeEpochSlot(7).buffer),
                );
                tx.store(name === "rootSlot" ? "roots" : "meta").get(
                  name === "rootSlot" ? "slot-0" : "header-0",
                  (value) => expect(new Uint8Array(value as ArrayBuffer)).toEqual(bytes),
                );
              });
            } finally {
              verify.close();
            }
            reach.reach("IDB");
          }
        }
      }),
      { seed, numRuns: 12 },
    );
    reach.assertReached();
  }, 60_000);

for (const seed of seedsFor("next-durable-catalog", [0xb22b, 0xb22c]))
  it(`refuses unknown catalog and scalar tags before publishing a catalog seed ${String(seed)}`, async () => {
    const reach = createReach("durable catalog", DURABLE_CATALOG_REACH);
    const source = Catalog.empty().change(
      {
        kind: "createTable",
        table: {
          name: "registry",
          columns: [
            {
              name: "id",
              type: { kind: "int32", bits: 32 },
              declared: { type: "number", integer: true, declaredTypeName: "INTEGER" },
              nullable: false,
              defaultSql: null,
              generatedSql: null,
              identitySequence: null,
              missing: null,
            },
          ],
          primaryKey: [0],
          unique: [],
          foreignKeys: [
            {
              name: "self",
              columns: [0],
              parentTableId: "self",
              parentIndexId: "primary",
              onDelete: "restrict",
              enforced: true,
            },
          ],
          checks: [],
        },
      },
      1,
    ).catalog;
    const clone = () =>
      decodeCatalogStream(source.encode()) as unknown as {
        version: unknown;
        tables: Array<{
          columns: Array<{ type: { kind: string }; missing: unknown }>;
          indexes: Array<{ kind: string; role: string }>;
          foreignKeys: Array<{ onDelete: string }>;
        }>;
      };
    await fc.assert(
      fc.asyncProperty(fc.integer({ min: 2, max: 255 }), async (unknown) => {
        reach.beginHistory();
        for (const kind of DURABLE_CATALOG_REACH) {
          reach.reach(kind);
          const data = clone(),
            table = data.tables[0],
            column = table?.columns[0],
            index = table?.indexes[0],
            foreign = table?.foreignKeys[0];
          if (
            table === undefined ||
            column === undefined ||
            index === undefined ||
            foreign === undefined
          )
            throw new Error("Incomplete genuine catalog fixture");
          const future = `future-${String(unknown)}`;
          if (kind === "physical") column.type.kind = future;
          if (kind === "index kind") index.kind = future;
          if (kind === "index role") index.role = future;
          if (kind === "foreign action") foreign.onDelete = future;
          if (kind === "scalar number") data.version = { $number: future };
          if (kind === "missing form") column.missing = { ...integer, length: 1, form: future };
          if (kind === "missing layout")
            column.missing = { ...integer, length: 1, data: { ...integer.data, layout: future } };
          // Invalid scalar type has no writer representation: corrupt the version's TLV payload.
          const bytes =
            kind === "scalar number"
              ? source.encode()
              : encodeCatalogStream(data as unknown as CatalogStreamData);
          if (kind === "scalar number") {
            // MCAT header16, metadata kind/version/length, first tag/length, then u53 version.
            const input = new ByteReader(bytes.subarray(16));
            input.varuint();
            input.varuint();
            input.varuint();
            input.varuint();
            input.varuint();
            bytes[16 + input.offset] = 0xff;
          }
          await refused(
            { bytes, decode: (bytes) => Catalog.decode(bytes) },
            bytes,
            `catalog ${kind}`,
          );
        }
      }),
      { seed, numRuns: 12 },
    );
    reach.assertReached();
  });

for (const seed of seedsFor("next-durable-header-read", [0xb22d, 0xb22e]))
  it(`never treats an unread epoch header as an empty store seed ${String(seed)}`, async () => {
    const reach = createReach("durable read", DURABLE_READ_REACH);
    await fc.assert(
      fc.asyncProperty(fc.boolean(), async (blocked) => {
        reach.beginHistory();
        reach.reach(blocked ? "blocked" : "progress");
        const shim = new MemoryOpfs();
        for (const name of [
          "log",
          "data",
          "root-0",
          "root-1",
          "spill",
          "epoch",
          "space-meta",
          "space-meta-index",
          "spill-meta",
        ])
          shim.writeFileBytes(name, name === "epoch" ? encodeEpochSlot(7) : new Uint8Array());
        const original = shim.readFileBytes("epoch");
        let writes = 0;
        shim.setWriteFault(() => {
          writes++;
        });
        if (blocked)
          shim.setTransferLimit((path, operation) =>
            path === "epoch" && operation === "read" ? 0 : undefined,
          );
        const backend = createOpfsBackend({
          name: "header",
          directory: shim.root,
          locks: new SimLocks(),
        });
        let failure: unknown;
        try {
          const lease = await backend.acquire();
          expect(lease.epoch).toBe(8);
          await lease.release();
        } catch (error) {
          failure = error;
        }
        if (blocked) {
          expect(writes).toBe(0);
          expect(shim.readFileBytes("epoch")).toEqual(original);
          expect(failure).toBeInstanceOf(Error);
          expect((failure as { code?: unknown }).code).toBe("MINNOW_STORE_CORRUPT");
        } else {
          expect(failure).toBeUndefined();
          expect(writes).toBeGreaterThan(0);
        }
      }),
      { seed, numRuns: 16 },
    );
    reach.assertReached();
  });

// First supported1.0 root envelope: newer inner codecs must refuse BEFORE fencing.
const futureRootCapability = fc.integer({
  min: Math.max(DURABLE_READER_VERSION, DURABLE_WRITER_VERSION) + 1,
  max: 136,
});
for (const seed of seedsFor("next-durable-before-fence", [0xb22f, 0xb230]))
  it(`refuses a newer root before all native mutations seed ${String(seed)}`, async () => {
    const reach = createReach("durable startup", DURABLE_STARTUP_REACH);
    await fc.assert(
      fc.asyncProperty(futureRootCapability, async (future) => {
        reach.beginHistory();
        for (const field of ["minimum reader", "minimum writer", "manifest format"] as const)
          for (const slot of ["root-0", "root-1"] as const)
            for (const [complete, stale] of [
              [false, false],
              [false, true],
              [true, false],
              [true, true],
            ] as const) {
              reach.reach(stale ? "stale snapshot" : "fresh snapshot");
              reach.reach(field);
              reach.reach(slot);
              reach.reach(complete ? "complete tree" : "partial tree");
              const bytes = encodeRootSlot(9, encodeManifestRoot(manifest));
              const header = new DataView(bytes.buffer);
              if (field === "minimum reader") header.setUint32(16, future, true);
              else if (field === "minimum writer") header.setUint32(20, future, true);
              else header.setUint8(11, MANIFEST_FORMAT_VERSION + future - 2); // Independently newer manifest, biased by2.
              checksum(bytes);
              const shim = new MemoryOpfs();
              // Good older slot must not conceal a future current/previous slot.
              const image = new Map<string, Uint8Array>([
                [slot, bytes],
                [slot === "root-0" ? "root-1" : "root-0", encodeRootSlot(8, new Uint8Array([9]))],
                ["epoch", encodeEpochSlot(7)],
              ]);
              if (complete)
                for (const name of [
                  "log",
                  "data",
                  "spill",
                  "space-meta",
                  "space-meta-index",
                  "spill-meta",
                ])
                  image.set(name, new Uint8Array([19, 31, 47]));
              for (const [name, contents] of image) shim.writeFileBytes(name, contents);
              const directory: OpfsDirectoryLike = {
                keys: () => shim.root.keys(),
                getFileHandle: async (name, options) => {
                  const handle = await shim.root.getFileHandle(name, options);
                  return {
                    createSyncAccessHandle: () => handle.createSyncAccessHandle(),
                    getFile: async () => {
                      if (stale && name === slot) {
                        // Snapshot the older root, then let the departing writer publish the
                        // future root before the incoming owner obtains its exclusive handle.
                        const before = new Blob([
                          encodeRootSlot(8, new Uint8Array([9])).slice().buffer,
                        ]);
                        return before;
                      }
                      return handle.getFile();
                    },
                  };
                },
              };
              let opfsWrites = 0;
              shim.setWriteFault(() => {
                opfsWrites++;
              });
              await expect(
                createOpfsBackend({
                  name: "future",
                  directory,
                  locks: new SimLocks(),
                }).acquire(),
              ).rejects.toMatchObject({ code: "MINNOW_FORMAT_UNSUPPORTED" });
              expect(opfsWrites).toBe(0);
              const after = new Map<string, Uint8Array | undefined>();
              for await (const name of shim.root.keys()) after.set(name, shim.readFileBytes(name));
              expect(after).toEqual(image);
              reach.reach("OPFS unchanged");

              const factory = new IDBFactory();
              const raw = await openIndexedDb(factory, "future");
              const witness = new Uint8Array([7, 13, 23]).buffer,
                futureSlot = slot === "root-0" ? "slot-0" : "slot-1",
                supportedSlot = slot === "root-0" ? "slot-1" : "slot-0",
                supportedBytes = encodeRootSlot(8, new Uint8Array([9]));
              await raw.transaction(
                ["meta", "roots", "log", "data"],
                "readwrite",
                "strict",
                (tx) => {
                  tx.store("meta").put("epoch", encodeEpochSlot(7).buffer);
                  tx.store("roots").put(futureSlot, bytes.slice().buffer);
                  tx.store("roots").put(supportedSlot, supportedBytes.slice().buffer);
                  for (const name of ["log", "data", "meta"]) tx.store(name).put(0, witness);
                },
              );
              let idbWrites = 0;
              const backend = createIndexedDbBackend({
                name: "future",
                locks: new SimLocks(),
                database: () => ({
                  close: () => raw.close(),
                  transaction: (stores, mode, durability, body) =>
                    raw.transaction(stores, mode, durability, (tx) =>
                      body({
                        abort: (error) => tx.abort(error),
                        store: (name) => {
                          const store = tx.store(name);
                          return {
                            ...store,
                            put: (key, value) => {
                              idbWrites++;
                              store.put(key, value);
                            },
                            delete: (key) => {
                              idbWrites++;
                              store.delete(key);
                            },
                          };
                        },
                      }),
                    ),
                }),
              });
              await expect(backend.acquire()).rejects.toMatchObject({
                code: "MINNOW_FORMAT_UNSUPPORTED",
              });
              expect(idbWrites).toBe(0);
              const verify = await openIndexedDb(factory, "future");
              try {
                await verify.transaction(
                  ["meta", "roots", "log", "data"],
                  "readonly",
                  "relaxed",
                  (tx) => {
                    tx.store("meta").get("epoch", (value) =>
                      expect(value).toEqual(encodeEpochSlot(7).buffer),
                    );
                    tx.store("roots").get(futureSlot, (value) =>
                      expect(new Uint8Array(value as ArrayBuffer)).toEqual(bytes),
                    );
                    tx.store("roots").get(supportedSlot, (value) =>
                      expect(new Uint8Array(value as ArrayBuffer)).toEqual(supportedBytes),
                    );
                    for (const name of ["log", "data", "meta"])
                      tx.store(name).get(0, (value) => expect(value).toEqual(witness));
                  },
                );
              } finally {
                verify.close();
              }
              reach.reach("IDB unchanged");
              reach.reach("zero writes");
            }
      }),
      { seed, numRuns: 9 },
    );
    reach.assertReached();
  });

/** The old generator sampled u8 values. A shuffled exhaustive domain catches holes between
 * those samples without replacing or shrinking the original seeded populations. */
for (const seed of seedsFor("next-durable-octets", [0xb2a3, 0xb2a4]))
  it(`refuses every unknown octet of each registered selector seed ${String(seed)}`, async () => {
    const reach = createReach("exhaustive durable octets", DURABLE_OCTET_REACH);
    const all = adapters();
    await fc.assert(
      fc.asyncProperty(
        fc.shuffledSubarray(
          Array.from({ length: 256 }, (_, value) => value),
          {
            minLength: 256,
            maxLength: 256,
          },
        ),
        async (values) => {
          reach.beginHistory();
          let checked = 0;
          for (const [name, adapter] of Object.entries(all))
            for (const field of DURABLE_FORMATS[name as keyof typeof all]
              .fields as readonly FormatField[]) {
              if (field.width !== 1 || field.values === undefined) continue;
              for (const value of values) {
                if (field.values.includes(value)) continue;
                const bytes = adapter.bytes.slice();
                bytes[field.offset] = value;
                adapter.repair?.(bytes);
                await refused(adapter, bytes, `${name}.${field.name}:${String(value)}`);
                checked++;
              }
              if (name === "page" && field.name === "encoding") reach.reach("page encodings");
              else if (name === "page" && field.name === "value tag")
                reach.reach("page value tags");
              else if (["manifest", "groupRoot", "groupPage", "groupIndex"].includes(name))
                reach.reach("metadata versions");
              else if (name === "rootSlot") reach.reach("outer selectors");
              else reach.reach("other nested selectors");
            }
          expect(checked).toBeGreaterThan(7000);
          reach.reach("every unknown octet");
        },
      ),
      { seed, numRuns: 2 },
    );
    reach.assertReached();
  }, 180_000);

function groupPrefix(bytes: Uint8Array) {
  const reader = new MetadataReader(bytes);
  reader.u32();
  reader.u8();
  const count = reader.count(2);
  for (let at = 0; at < count; at++) {
    reader.uint();
    reader.uint();
  }
  reader.uint();
  reader.uint();
  const rowIds = reader.at;
  expect(reader.u8()).toBe(0);
  expect(reader.count(1)).toBe(1);
  return { rowIds, type: reader.at };
}
function groupStatistic(bytes: Uint8Array): number {
  const reader = new MetadataReader(bytes);
  const prefix = groupPrefix(bytes);
  reader.at = prefix.type;
  const tag = reader.u8();
  if (tag === 2) expect(reader.u8()).toBe(32);
  else expect(tag).toBe(1);
  expect(reader.count(1)).toBe(1);
  reader.uint();
  reader.uint(); // columnId,typeIndex
  for (let field = 0; field < 6; field++) reader.uint(); // data, then directory Data
  reader.u32();
  reader.uint(); // directory checksum,nullCount
  return reader.at;
}
for (const seed of seedsFor("next-durable-embedded-octets", [0xb2ab, 0xb2ac]))
  it(`refuses every unknown embedded tag under the supported outer grammar seed ${String(seed)}`, async () => {
    const reach = createReach("embedded durable octets", DURABLE_EMBEDDED_OCTET_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.shuffledSubarray(
          Array.from({ length: 256 }, (_, n) => n),
          { minLength: 256, maxLength: 256 },
        ),
        fc.integer({ min: 0, max: 8 }),
        async (values, depth) => {
          reach.beginHistory();
          const column = root.columns[0];
          if (column === undefined) throw new Error("Missing root column fixture");
          const unknownBounds = { nullCount: 0, min: null, max: null, dictionarySize: null };
          // No payload follows these tags: a bogus unknown-as-default decoder must not be
          // rejected accidentally by an unrelated leftover payload or EOF check.
          const bytes = encodeGroupRoot({
              ...root,
              columns: [{ ...column, type: { kind: "bool" }, statistics: unknownBounds }],
            }),
            prefix = groupPrefix(bytes),
            statistic = groupStatistic(bytes);
          const view: Adapter = {
            bytes,
            decode: parsed(decodeGroupRoot),
            also: [parsed(tryDecodeGroupRootView)],
          };
          await view.decode(bytes, budget());
          for (const decode of view.also ?? []) await decode(bytes, budget());
          const mutations: Array<{
            offset: number;
            known: readonly number[];
            label: "row-id kind" | "physical type" | "statistic";
          }> = [
            { offset: prefix.rowIds, known: [0, 1], label: "row-id kind" },
            {
              offset: prefix.type,
              known: Array.from({ length: 16 }, (_, i) => i + 1),
              label: "physical type",
            },
            { offset: statistic, known: [0, 1, 2, 3, 4, 5], label: "statistic" },
          ];
          for (const mutation of mutations) {
            for (const value of values)
              if (!mutation.known.includes(value)) {
                const changed = bytes.slice();
                changed[mutation.offset] = value;
                await refused(view, changed, mutation.label);
              }
            reach.reach(mutation.label);
          }
          for (const type of [
            { kind: "json", binary: true },
            { kind: "timestamp", zoned: true },
            { kind: "decimal", precision: null, scale: 0 },
            { kind: "int32", bits: 32 },
          ] as const) {
            const encoded = encodeGroupRoot({
                ...root,
                columns: [{ ...column, type, statistics: unknownBounds }],
              }),
              start = groupPrefix(encoded).type + (type.kind === "decimal" ? 2 : 1);
            const adapter = {
              bytes: encoded,
              decode: parsed(decodeGroupRoot),
              also: [parsed(tryDecodeGroupRootView)],
            };
            await adapter.decode(encoded, budget());
            const known = type.kind === "int32" ? [16, 32] : [0, 1];
            for (const value of values)
              if (!known.includes(value)) {
                const changed = encoded.slice();
                changed[start] = value;
                await refused(adapter, changed, "physical conditional discriminator");
              }
          }
          reach.reach("physical flags and widths");
          let type: GroupRoot["columns"][number]["type"] = { kind: "bool" };
          for (let at = 0; at < depth; at++) type = { kind: "array", element: type };
          const nested = encodeGroupRoot({
              ...root,
              columns: [{ ...column, type, statistics: unknownBounds }],
            }),
            leaf = groupPrefix(nested).type + depth;
          for (const value of values)
            if (value === 0 || value > 16) {
              const changed = nested.slice();
              changed[leaf] = value;
              await refused(
                {
                  bytes: nested,
                  decode: parsed(decodeGroupRoot),
                  also: [parsed(tryDecodeGroupRootView)],
                },
                changed,
                "nested physical tag",
              );
            }
          reach.reach("nested physical tag");
          const dir = encodeDirectory(directory);
          parseDirectory(dir, 4096);
          // No dictionary: first page record starts20; encoding is its byte24.
          for (const value of values)
            if (![1, 2, 3, 4, 5, 6, 129, 130, 131, 132, 133, 134].includes(value)) {
              const changed = dir.slice();
              changed[44] = value;
              await refused(
                { bytes: dir, decode: (bytes) => parseDirectory(bytes, 4096) },
                changed,
                "directory page encoding",
              );
            }
          reach.reach("directory page encoding");
          const decimal = { kind: "decimal", precision: null, scale: null } as const,
            array = encodeArrayValue(decimal, {
              dimensions: [1],
              lowerBounds: [1],
              elements: [{ coefficient: 0n, scale: 0, special: "NaN" }],
            });
          for (const value of values) {
            if (value > 3) {
              const changed = array.slice();
              changed[12] = value;
              await refused(
                { bytes: array, decode: (bytes) => decodeArrayValue(decimal, bytes) },
                changed,
                "array decimal special",
              );
            }
            if (value !== 1 && value !== 2) {
              expect(() => readRunEncoding(value)).toThrow(
                expect.objectContaining({ code: "MINNOW_UNSUPPORTED_ENCODING" }),
              );
              // A newer build's encoding: refused as an unsupported format, never as corruption.
              expect(() => readRunEncoding(value)).toThrow(DurableFormatError);
              expect(() => readRunEncoding(value)).not.toThrow(ManifestCorruptionError);
              expect(() => readRunEncoding(value)).toThrow(/^Unknown run encoding/u);
            }
          }
          reach.reach("array decimal special");
          reach.reach("run encoding");
        },
      ),
      { seed, numRuns: 2 },
    );
    reach.assertReached();
  }, 180_000);
