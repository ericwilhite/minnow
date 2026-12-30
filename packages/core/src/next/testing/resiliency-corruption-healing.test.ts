/**
 * Storage corruption self-healing, IDB interior orphan reclamation, idle unclaimed-staging
 * cleanup, and end-to-end `checkIntegrity()` / `memoryStats()` verification.
 */
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { describe, expect, it } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import {
  DURABLE_READER_VERSION,
  DurableFormatError,
  ROOT_SLOT_MAX_BYTES,
} from "../durable-format.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { LogCorruptionError, encodeLogHeader, newestLogHeader } from "../format/log-frame.js";
import { decodeManifestRoot } from "../format/manifest-codec.js";
import { listedRootExtents, reachableExtents } from "../format/reachable.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import {
  DATA_ALIGN,
  LOG_HEADER_SLOT_BYTES,
  StoreCorruptionError,
  type DataRange,
  type StoreSession,
} from "../storage/contract.js";
import {
  checkLogHeaderSlots,
  logHeaderRootSequence,
  validLogHeaderEnvelope,
} from "../storage/durable-header.js";
import { openIndexedDb } from "../storage/idb-like.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { LegacyDataError } from "../storage/legacy-data.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { createOpfsBackend, encodeEpochSlot } from "../storage/opfs.js";
import { chooseRoot, decodeRootSlot, encodeRootSlot } from "../storage/root-slot.js";
import { SimBackend, SimDisk, SimLocks } from "../storage/sim-disk.js";
import { openExtentSpace } from "../storage/space.js";
import {
  bytesOf,
  countingBudget,
  countingMemory,
  jsonReachable,
  openOver,
  rootOf,
} from "../storage/space-test-support.js";
import { Governor } from "../memory/governor.js";
import type { ByteBudget } from "../storage/extents.js";
import { exportSnapshot } from "../write/snapshot-capture.js";
import { loadSnapshot } from "../write/snapshot-load.js";
import type { ReplayableSnapshotInput } from "../write/snapshot-source.js";
import { snapshotTestTarget } from "../write/snapshot-test-support.js";
import {
  Harness,
  INT,
  autocommit,
  batch,
  column,
  ints,
  rowsOf,
  rules,
  tableInput,
  texts,
} from "../write/test-support.js";
import { openFtsHarness, setupFts } from "./fts-transaction.test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

const pause = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

function futureRootSlot(sequence: number, payload: Uint8Array): Uint8Array {
  const bytes = encodeRootSlot(sequence, payload);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  view.setUint32(16, DURABLE_READER_VERSION + 1, true);
  view.setUint32(bytes.length - 4, xxHash32(bytes, 0, 0, bytes.length - 4), true);
  return bytes;
}

function paddedLogHeader(
  header: Parameters<typeof encodeLogHeader>[0],
  corruptPaddingOffset?: number,
): Uint8Array {
  const slot = new Uint8Array(LOG_HEADER_SLOT_BYTES);
  slot.set(encodeLogHeader(header), 0);
  if (corruptPaddingOffset !== undefined) slot[corruptPaddingOffset] = 0x5a;
  return slot;
}

describe("oversized torn root slot fallback and refusal", () => {
  const payload = new TextEncoder().encode("intact-root-payload");

  it("decodeRootSlot and chooseRoot treat an oversized slot as invalid and fall back to an intact sibling", () => {
    const oversized = new Uint8Array(ROOT_SLOT_MAX_BYTES + 16).fill(0xaa);
    const valid = encodeRootSlot(3, payload);
    expect(decodeRootSlot(oversized)).toBeNull();
    expect(chooseRoot(oversized, valid)).toMatchObject({
      current: { sequence: 3, root: payload },
      previous: null,
      nextSlot: 0,
      nextSequence: 4,
    });
    expect(chooseRoot(valid, oversized)).toMatchObject({
      current: { sequence: 3, root: payload },
      previous: null,
      nextSlot: 1,
      nextSequence: 4,
    });
    expect(() => chooseRoot(oversized, null)).toThrow(StoreCorruptionError);
    expect(() => chooseRoot(oversized, oversized)).toThrow(StoreCorruptionError);
    expect(() => chooseRoot(oversized, new Uint8Array([1, 2, 3]))).toThrow(StoreCorruptionError);
    expect(() => chooseRoot(oversized, futureRootSlot(4, payload))).toThrow(DurableFormatError);
  });

  it("FileStoreSession falls back to intact sibling on oversized root slot and refuses when both are unusable", async () => {
    const oversized = new Uint8Array(ROOT_SLOT_MAX_BYTES + 32).fill(0xbb);
    const valid = encodeRootSlot(6, payload);
    const disk = new SimDisk();
    const r0 = disk.open("root-0", true);
    r0.write(oversized, { at: 0 });
    r0.flush();
    r0.close();
    const r1 = disk.open("root-1", true);
    r1.write(valid, { at: 0 });
    r1.flush();
    r1.close();
    const backend = new SimBackend(disk);
    const lease = await backend.acquire();
    const session = await backend.open(lease);
    expect(await session.readRootSlot?.(0)).toBeNull();
    expect(await session.readRootSlot?.(1)).toEqual(valid);
    expect(await session.readRoot()).toEqual(payload);
    await session.close();
    await lease.release();

    // Truncate sibling too -> readRootSlot and readRoot must throw StoreCorruptionError.
    const clear1 = disk.open("root-1", false);
    clear1.truncate(0);
    clear1.flush();
    clear1.close();
    const lease2 = await backend.acquire();
    const session2 = await backend.open(lease2);
    await expect(session2.readRootSlot?.(0)).rejects.toThrow(StoreCorruptionError);
    await expect(session2.readRoot()).rejects.toThrow(StoreCorruptionError);
    await session2.close();
    await lease2.release();
  });

  it("OPFS falls back to intact sibling when one root slot exceeds ROOT_SLOT_MAX_BYTES, refuses both-corrupt, future format, and 0.x legacy untouched", async () => {
    const oversized = new Uint8Array(ROOT_SLOT_MAX_BYTES + 64).fill(0x55);
    const valid = encodeRootSlot(2, payload);

    // root-0 oversized, root-1 valid -> recovers root-1
    for (const [badSlot, goodSlot] of [
      ["root-0", "root-1"],
      ["root-1", "root-0"],
    ] as const) {
      const shim = new MemoryOpfs();
      shim.writeFileBytes(`db/${badSlot}`, oversized);
      shim.writeFileBytes(`db/${goodSlot}`, valid);
      shim.writeFileBytes("db/epoch", encodeEpochSlot(1));
      shim.writeFileBytes("db/log", new Uint8Array(LOG_HEADER_SLOT_BYTES * 2));
      const dir = await shim.root.getDirectoryHandle("db");
      const backend = createOpfsBackend({ name: "db", directory: dir, locks: new SimLocks() });
      const lease = await backend.acquire();
      try {
        const session = await backend.open(lease);
        try {
          expect(await session.readRoot()).toEqual(payload);
          expect(await session.readRootSlot?.(badSlot === "root-0" ? 0 : 1)).toBeNull();
          expect(await session.readRootSlot?.(goodSlot === "root-0" ? 0 : 1)).toEqual(valid);
        } finally {
          await session.close();
        }
      } finally {
        await lease.release();
      }
    }

    // Both unusable (root-0 oversized, root-1 torn) -> refuses with StoreCorruptionError
    {
      const shim = new MemoryOpfs();
      shim.writeFileBytes("db/root-0", oversized);
      shim.writeFileBytes("db/root-1", new Uint8Array([0xde, 0xad, 0xbe, 0xef]));
      shim.writeFileBytes("db/epoch", encodeEpochSlot(1));
      const dir = await shim.root.getDirectoryHandle("db");
      const backend = createOpfsBackend({ name: "db", directory: dir, locks: new SimLocks() });
      await expect(backend.acquire()).rejects.toThrow(StoreCorruptionError);
    }

    // root-0 oversized, root-1 intact unsupported future format -> DurableFormatError
    {
      const shim = new MemoryOpfs();
      shim.writeFileBytes("db/root-0", oversized);
      shim.writeFileBytes("db/root-1", futureRootSlot(5, payload));
      shim.writeFileBytes("db/epoch", encodeEpochSlot(1));
      const dir = await shim.root.getDirectoryHandle("db");
      const backend = createOpfsBackend({ name: "db", directory: dir, locks: new SimLocks() });
      await expect(backend.acquire()).rejects.toThrow(DurableFormatError);
    }

    // 0.x legacy data stays refused with LegacyDataError without mutation
    {
      const shim = new MemoryOpfs();
      const legacyMarker = new TextEncoder().encode('{"formatVersion":13}');
      shim.writeFileBytes("legacy/format.json", legacyMarker);
      shim.writeFileBytes("legacy/root-0", oversized);
      let writes = 0;
      shim.setWriteFault(() => {
        writes++;
        throw new Error("must not mutate 0.x data");
      });
      const dir = await shim.root.getDirectoryHandle("legacy");
      const backend = createOpfsBackend({ name: "legacy", directory: dir, locks: new SimLocks() });
      await expect(backend.acquire()).rejects.toThrow(LegacyDataError);
      expect(writes).toBe(0);
      expect(shim.readFileBytes("legacy/format.json")).toEqual(legacyMarker);
    }
  });

  it("IndexedDB falls back to intact sibling when one root slot exceeds ROOT_SLOT_MAX_BYTES and refuses both-corrupt or future format", async () => {
    const oversized = new Uint8Array(ROOT_SLOT_MAX_BYTES + 64).fill(0x77);
    const valid = encodeRootSlot(4, payload);

    // slot-0 oversized, slot-1 valid -> recovers slot-1
    {
      const factory = new IDBFactory();
      const raw = await openIndexedDb(factory, "oversized-idb-ok");
      await raw.transaction(["meta", "roots"], "readwrite", "strict", (tx) => {
        tx.store("meta").put("epoch", encodeEpochSlot(1).buffer);
        tx.store("roots").put("slot-0", oversized.slice().buffer);
        tx.store("roots").put("slot-1", valid.slice().buffer);
      });
      raw.close();
      const backend = createIndexedDbBackend({
        name: "oversized-idb-ok",
        locks: new SimLocks(),
        database: () => openIndexedDb(factory, "oversized-idb-ok"),
      });
      const lease = await backend.acquire();
      try {
        const session = await backend.open(lease);
        try {
          expect(await session.readRoot()).toEqual(payload);
          expect(await session.readRootSlot?.(0)).toBeNull();
          expect(await session.readRootSlot?.(1)).toEqual(valid);
        } finally {
          await session.close();
        }
      } finally {
        await lease.release();
      }
    }

    // slot-0 oversized, slot-1 missing -> StoreCorruptionError
    {
      const factory = new IDBFactory();
      const raw = await openIndexedDb(factory, "oversized-idb-bad");
      await raw.transaction(["meta", "roots"], "readwrite", "strict", (tx) => {
        tx.store("meta").put("epoch", encodeEpochSlot(1).buffer);
        tx.store("roots").put("slot-0", oversized.slice().buffer);
      });
      raw.close();
      const backend = createIndexedDbBackend({
        name: "oversized-idb-bad",
        locks: new SimLocks(),
        database: () => openIndexedDb(factory, "oversized-idb-bad"),
      });
      await expect(backend.acquire()).rejects.toThrow(StoreCorruptionError);
    }

    // slot-0 oversized, slot-1 intact future format -> DurableFormatError
    {
      const factory = new IDBFactory();
      const raw = await openIndexedDb(factory, "oversized-idb-future");
      await raw.transaction(["meta", "roots"], "readwrite", "strict", (tx) => {
        tx.store("meta").put("epoch", encodeEpochSlot(1).buffer);
        tx.store("roots").put("slot-0", oversized.slice().buffer);
        tx.store("roots").put("slot-1", futureRootSlot(5, payload).slice().buffer);
      });
      raw.close();
      const backend = createIndexedDbBackend({
        name: "oversized-idb-future",
        locks: new SimLocks(),
        database: () => openIndexedDb(factory, "oversized-idb-future"),
      });
      await expect(backend.acquire()).rejects.toThrow(DurableFormatError);
    }
  });
});

describe("unchecksummed log-header padding fallback and refusal", () => {
  const SALT = 0x12345678;
  const older = paddedLogHeader({
    salt: SALT,
    generation: 1,
    ackEnd: 0,
    ackChain: SALT,
    ackLsn: 0,
    rootSequence: 1,
  });
  const newerCorruptPadding = paddedLogHeader(
    {
      salt: SALT,
      generation: 2,
      ackEnd: 0,
      ackChain: SALT,
      ackLsn: 0,
      rootSequence: 1,
    },
    100,
  );
  const alsoCorruptPadding = paddedLogHeader(
    {
      salt: SALT,
      generation: 1,
      ackEnd: 0,
      ackChain: SALT,
      ackLsn: 0,
      rootSequence: 1,
    },
    511,
  );

  it("treats nonzero padding as torn/invalid so newestLogHeader falls back to the valid sibling, and refuses when no valid sibling exists", () => {
    expect(validLogHeaderEnvelope(newerCorruptPadding)).toBe(false);
    expect(validLogHeaderEnvelope(older)).toBe(true);
    expect(newestLogHeader([newerCorruptPadding, older], SALT)).toMatchObject({
      header: { generation: 1, rootSequence: 1 },
      nextSlot: 0,
    });
    expect(() => checkLogHeaderSlots([newerCorruptPadding, older])).not.toThrow();
    expect(() => checkLogHeaderSlots([newerCorruptPadding, alsoCorruptPadding])).toThrow(
      StoreCorruptionError,
    );
    expect(() => checkLogHeaderSlots([newerCorruptPadding, null], LogCorruptionError)).toThrow(
      LogCorruptionError,
    );
  });

  it("OPFS and IndexedDB fall back when one log header has nonzero padding and refuse when both are corrupt", async () => {
    // OPFS: one corrupt-padding slot + one intact sibling -> acquire succeeds
    {
      const shim = new MemoryOpfs();
      const log = new Uint8Array(2 * LOG_HEADER_SLOT_BYTES);
      log.set(newerCorruptPadding, 0);
      log.set(older, LOG_HEADER_SLOT_BYTES);
      shim.writeFileBytes("db/log", log);
      shim.writeFileBytes("db/epoch", encodeEpochSlot(1));
      const dir = await shim.root.getDirectoryHandle("db");
      const backend = createOpfsBackend({ name: "db", directory: dir, locks: new SimLocks() });
      const lease = await backend.acquire();
      await lease.release();
    }

    // OPFS: both log headers have nonzero padding -> refuses with StoreCorruptionError
    {
      const shim = new MemoryOpfs();
      const log = new Uint8Array(2 * LOG_HEADER_SLOT_BYTES);
      log.set(newerCorruptPadding, 0);
      log.set(alsoCorruptPadding, LOG_HEADER_SLOT_BYTES);
      shim.writeFileBytes("db/log", log);
      shim.writeFileBytes("db/epoch", encodeEpochSlot(1));
      const dir = await shim.root.getDirectoryHandle("db");
      const backend = createOpfsBackend({ name: "db", directory: dir, locks: new SimLocks() });
      await expect(backend.acquire()).rejects.toThrow(StoreCorruptionError);
    }

    // IndexedDB: one corrupt-padding slot + one intact sibling -> acquire succeeds
    {
      const factory = new IDBFactory();
      const raw = await openIndexedDb(factory, "log-pad-ok");
      await raw.transaction(["meta"], "readwrite", "strict", (tx) => {
        tx.store("meta").put("epoch", encodeEpochSlot(1).buffer);
        tx.store("meta").put("header-0", newerCorruptPadding.slice().buffer);
        tx.store("meta").put("header-1", older.slice().buffer);
      });
      raw.close();
      const backend = createIndexedDbBackend({
        name: "log-pad-ok",
        locks: new SimLocks(),
        database: () => openIndexedDb(factory, "log-pad-ok"),
      });
      const lease = await backend.acquire();
      await lease.release();
    }

    // IndexedDB: both log headers have nonzero padding -> refuses with StoreCorruptionError
    {
      const factory = new IDBFactory();
      const raw = await openIndexedDb(factory, "log-pad-bad");
      await raw.transaction(["meta"], "readwrite", "strict", (tx) => {
        tx.store("meta").put("epoch", encodeEpochSlot(1).buffer);
        tx.store("meta").put("header-0", newerCorruptPadding.slice().buffer);
        tx.store("meta").put("header-1", alsoCorruptPadding.slice().buffer);
      });
      raw.close();
      const backend = createIndexedDbBackend({
        name: "log-pad-bad",
        locks: new SimLocks(),
        database: () => openIndexedDb(factory, "log-pad-bad"),
      });
      await expect(backend.acquire()).rejects.toThrow(StoreCorruptionError);
    }
  });

  it("openWritePath recovers when one log header slot has corrupt padding and refuses when both do", async () => {
    const harness = new Harness("strict", "sim", 8);
    const path = await harness.open();
    let tableId = 0;
    await autocommit(path, async (s) => {
      tableId =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false)]),
          })
        ).id ?? 0;
    });
    await autocommit(path, (s) => s.table(tableId).insert(batch(ints([1, 2, 3])), null));
    await path.flush();
    await autocommit(path, (s) => s.table(tableId).insert(batch(ints([4, 5])), null));
    await path.flush();
    await harness.close();

    // Corrupt padding in log header slot 0 (byte 200) while keeping slot 1 valid.
    const disk = harness.disk;
    const logHandle = disk.open("log", false);
    const savedHeaders = new Uint8Array(2 * LOG_HEADER_SLOT_BYTES);
    logHandle.read(savedHeaders, { at: 0 });
    const slot0 = savedHeaders.subarray(0, LOG_HEADER_SLOT_BYTES);
    const slot1 = savedHeaders.subarray(LOG_HEADER_SLOT_BYTES, 2 * LOG_HEADER_SLOT_BYTES);
    if (!validLogHeaderEnvelope(slot1)) slot1.set(slot0);
    const oneCorrupt = savedHeaders.slice();
    oneCorrupt[200] = 0x99;
    logHandle.write(oneCorrupt, { at: 0 });
    logHandle.flush();
    logHandle.close();

    await harness.reopen();
    await harness.space.audit();
    await harness.close();

    // Corrupt padding of BOTH slots -> openWritePath refuses with LogCorruptionError!
    const logHandle2 = disk.open("log", false);
    const bothCorrupt = savedHeaders.slice();
    bothCorrupt[200] = 0x99;
    bothCorrupt[LOG_HEADER_SLOT_BYTES + 200] = 0x88;
    logHandle2.write(bothCorrupt, { at: 0 });
    logHandle2.flush();
    logHandle2.close();
    await expect(harness.reopen()).rejects.toThrow(LogCorruptionError);
  });
});

describe("root extent-list isolation and rollback boundary", () => {
  async function seedTwoNativeRoots() {
    const harness = new Harness("strict", "memory", 8, undefined, { merges: { mode: "off" } });
    const path = await harness.open();
    let tableId = 0;
    await autocommit(path, async (s) => {
      tableId =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false)]),
          })
        ).id ?? 0;
    });
    await autocommit(path, (s) =>
      s.table(tableId).insert(batch(ints([1, 2, 3, 4, 5, 6, 7, 8])), null),
    );
    await autocommit(path, (s) => s.table(tableId).insert(batch(ints([9])), null));
    await path.quiesce();
    await autocommit(path, (s) =>
      s.table(tableId).insert(batch(ints([10, 11, 12, 13, 14, 15, 16, 17])), null),
    );
    await autocommit(path, (s) => s.table(tableId).insert(batch(ints([18])), null));
    await path.quiesce();
    await harness.close();
    return harness.backend;
  }

  it("discards a corrupt previousRoot extent-list blob when currentRoot is intact", async () => {
    const backend = await seedTwoNativeRoots();
    const lease = await backend.acquire();
    const session = await backend.open(lease);
    const currentBytes = await session.readRoot();
    const previousBytes = await session.readPreviousRoot();
    if (currentBytes === null || previousBytes === null)
      throw new Error("Expected current and previous roots");
    const currentManifest = decodeManifestRoot(currentBytes, countingBudget(Infinity)).value;
    const previousManifest = decodeManifestRoot(previousBytes, countingBudget(Infinity)).value;
    const currentPageOffsets = new Set(currentManifest.extentList.map((p) => p.blob.extent.offset));
    const uniquePrevPage = previousManifest.extentList.find(
      (p) => !currentPageOffsets.has(p.blob.extent.offset),
    );
    if (uniquePrevPage === undefined) throw new Error("Expected unique previous extent-list page");
    // Corrupt the previousRoot's unique extent-list page on disk.
    await session.writeData(uniquePrevPage.blob.extent.offset, bytesOf(DATA_ALIGN, 0xff));
    const space = await openExtentSpace(session, {
      reachable: listedRootExtents(),
      walk: reachableExtents(),
      budget: countingBudget(Infinity),
      registerCache: () => countingMemory(Infinity),
    });
    try {
      expect(space.root).toEqual(currentBytes);
      expect(space.previousRoot).toBeNull();
      await space.audit();
    } finally {
      await space.close();
      await session.close();
      await lease.release();
    }
  });

  it("falls back to previousRoot when currentRoot extent-list is corrupt and log allows rollback, and refuses when log proves advancement", async () => {
    // Case A: Safe rollback boundary (log header rootSequence <= previousRoot.sequence)
    {
      const backend = await seedTwoNativeRoots();
      const lease = await backend.acquire();
      const session = await backend.open(lease);
      const slot0 = decodeRootSlot((await session.readRootSlot?.(0)) ?? null);
      const slot1 = decodeRootSlot((await session.readRootSlot?.(1)) ?? null);
      if (slot0 === null || slot1 === null) throw new Error("Expected both root slots");
      const currentSlot = slot0.sequence > slot1.sequence ? slot0 : slot1;
      const previousSlot = slot0.sequence > slot1.sequence ? slot1 : slot0;
      const currentManifest = decodeManifestRoot(currentSlot.root, countingBudget(Infinity)).value;
      const previousManifest = decodeManifestRoot(
        previousSlot.root,
        countingBudget(Infinity),
      ).value;
      const prevOffsets = new Set(previousManifest.extentList.map((p) => p.blob.extent.offset));
      const uniqueCurrPage = currentManifest.extentList.find(
        (p) => !prevOffsets.has(p.blob.extent.offset),
      );
      if (uniqueCurrPage === undefined) throw new Error("Expected unique current extent-list page");
      // Ensure log header has rootSequence <= previousSlot.sequence.
      const headers = await session.readLogHeaders();
      for (const h of headers) {
        const seq = logHeaderRootSequence(h);
        if (seq !== null) expect(seq).toBeLessThanOrEqual(previousSlot.sequence);
      }
      // Corrupt currentRoot's unique extent-list page.
      await session.writeData(uniqueCurrPage.blob.extent.offset, bytesOf(DATA_ALIGN, 0xee));
      const space = await openExtentSpace(session, {
        reachable: listedRootExtents(),
        walk: reachableExtents(),
        budget: countingBudget(Infinity),
        registerCache: () => countingMemory(Infinity),
      });
      try {
        expect(space.root).toEqual(previousSlot.root);
        expect(space.previousRoot).toBeNull();
        await space.audit();
        // Verify subsequent publish overwrites the corrupt slot with a strictly higher sequence
        // and leaves the fallback root as previousRoot on the next reopen.
        const w = space.beginWrite("after-fallback");
        const nextBlob = await w.write([bytesOf(DATA_ALIGN, 0x99)]);
        await space.publish(previousSlot.root, { writers: [w], retired: [] });
        await space.audit();
        // Check both slots: the corrupt slot itself was overwritten with currentSlot.sequence + 1
        // and the intact slot still holds previousSlot.
        const after0 = decodeRootSlot((await session.readRootSlot?.(0)) ?? null);
        const after1 = decodeRootSlot((await session.readRootSlot?.(1)) ?? null);
        if (after0 === null || after1 === null)
          throw new Error("Expected both root slots after publish");
        const corruptWasSlot0 = slot0.sequence > slot1.sequence;
        const replacedSlot = corruptWasSlot0 ? after0 : after1;
        const keptSlot = corruptWasSlot0 ? after1 : after0;
        expect(replacedSlot.sequence).toBe(currentSlot.sequence + 1);
        expect(keptSlot.sequence).toBe(previousSlot.sequence);
        expect(nextBlob.extent.length).toBe(DATA_ALIGN);
      } finally {
        await space.close();
        await session.close();
        await lease.release();
      }
    }

    // Case B: Unsafe rollback boundary (valid log header proves rootSequence > previousSlot.sequence)
    {
      const backend = await seedTwoNativeRoots();
      const lease = await backend.acquire();
      const session = await backend.open(lease);
      const slot0 = decodeRootSlot((await session.readRootSlot?.(0)) ?? null);
      const slot1 = decodeRootSlot((await session.readRootSlot?.(1)) ?? null);
      if (slot0 === null || slot1 === null) throw new Error("Expected both root slots");
      const currentSlot = slot0.sequence > slot1.sequence ? slot0 : slot1;
      const previousSlot = slot0.sequence > slot1.sequence ? slot1 : slot0;
      const currentManifest = decodeManifestRoot(currentSlot.root, countingBudget(Infinity)).value;
      const previousManifest = decodeManifestRoot(
        previousSlot.root,
        countingBudget(Infinity),
      ).value;
      const prevOffsets = new Set(previousManifest.extentList.map((p) => p.blob.extent.offset));
      const uniqueCurrPage = currentManifest.extentList.find(
        (p) => !prevOffsets.has(p.blob.extent.offset),
      );
      if (uniqueCurrPage === undefined) throw new Error("Expected unique current extent-list page");
      // Write a valid log header proving writes were acknowledged past previousSlot.sequence.
      await session.writeLogHeader(
        0,
        encodeLogHeader({
          salt: 0x9999,
          generation: 1,
          ackEnd: 0,
          ackChain: 0x9999,
          ackLsn: 0,
          rootSequence: currentSlot.sequence,
        }),
      );
      await session.flushLog();
      // Corrupt currentRoot's unique extent-list page.
      await session.writeData(uniqueCurrPage.blob.extent.offset, bytesOf(DATA_ALIGN, 0xee));
      try {
        await expect(
          openExtentSpace(session, {
            reachable: listedRootExtents(),
            walk: reachableExtents(),
            budget: countingBudget(Infinity),
            registerCache: () => countingMemory(Infinity),
          }),
        ).rejects.toThrow(StoreCorruptionError);
      } finally {
        await session.close();
        await lease.release();
      }
    }

    // Case C: Unsafe rollback after recycleLog() — both log headers are absent ([null, null]),
    // and previousRoot's log incarnation is gone, so rolling back would silently lose acknowledged
    // commits covered only by the recycle root. Must refuse with StoreCorruptionError.
    {
      const harness = new Harness("strict", "memory", 8, undefined, { merges: { mode: "off" } });
      const path = await harness.open();
      let t1 = 0;
      await autocommit(path, async (s) => {
        t1 =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t1", [column("id", INT, false)]),
            })
          ).id ?? 0;
      });
      await autocommit(path, (s) =>
        s.table(t1).insert(batch(ints([1, 2, 3, 4, 5, 6, 7, 8, 9])), null),
      );
      await path.quiesce();
      await path.recycleLog();
      await path.quiesce();
      await autocommit(path, async (s) => {
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t2", [column("id", INT, false)]),
        });
      });
      await path.recycleLog();
      await path.quiesce();
      await harness.close();

      const lease = await harness.backend.acquire();
      const session = await harness.backend.open(lease);
      const slot0 = decodeRootSlot((await session.readRootSlot?.(0)) ?? null);
      const slot1 = decodeRootSlot((await session.readRootSlot?.(1)) ?? null);
      if (slot0 === null || slot1 === null) throw new Error("Expected both root slots");
      const currentSlot = slot0.sequence > slot1.sequence ? slot0 : slot1;
      const previousSlot = slot0.sequence > slot1.sequence ? slot1 : slot0;
      const headers = await session.readLogHeaders();
      expect(headers.map((h) => logHeaderRootSequence(h))).toEqual([null, null]);
      const currentManifest = decodeManifestRoot(currentSlot.root, countingBudget(Infinity)).value;
      const previousManifest = decodeManifestRoot(
        previousSlot.root,
        countingBudget(Infinity),
      ).value;
      const prevOffsets = new Set(previousManifest.extentList.map((p) => p.blob.extent.offset));
      const uniqueCurrPage = currentManifest.extentList.find(
        (p) => !prevOffsets.has(p.blob.extent.offset),
      );
      if (uniqueCurrPage === undefined) throw new Error("Expected unique current extent-list page");
      await session.writeData(uniqueCurrPage.blob.extent.offset, bytesOf(DATA_ALIGN, 0xee));
      await session.close();
      await lease.release();

      await expect(harness.open()).rejects.toThrow(StoreCorruptionError);
    }

    // Case A2 (end-to-end row survival): same-incarnation flush rollback via full Harness reopen
    // must recover every committed row (both flushed and WAL-replayed).
    {
      const h = new Harness("strict", "memory", 8, undefined, { merges: { mode: "off" } });
      const seeded = await h.open();
      let tid = 0;
      await autocommit(seeded, async (s) => {
        tid =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false)]),
            })
          ).id ?? 0;
      });
      await autocommit(seeded, (s) =>
        s.table(tid).insert(batch(ints([1, 2, 3, 4, 5, 6, 7, 8])), null),
      );
      await autocommit(seeded, (s) => s.table(tid).insert(batch(ints([9])), null));
      await seeded.quiesce();
      await autocommit(seeded, (s) =>
        s.table(tid).insert(batch(ints([10, 11, 12, 13, 14, 15, 16, 17])), null),
      );
      await autocommit(seeded, (s) => s.table(tid).insert(batch(ints([18])), null));
      await seeded.quiesce();
      await h.close();

      const lease = await h.backend.acquire();
      const session = await h.backend.open(lease);
      const slot0 = decodeRootSlot((await session.readRootSlot?.(0)) ?? null);
      const slot1 = decodeRootSlot((await session.readRootSlot?.(1)) ?? null);
      if (slot0 === null || slot1 === null) throw new Error("Expected both root slots");
      const currentSlot = slot0.sequence > slot1.sequence ? slot0 : slot1;
      const previousSlot = slot0.sequence > slot1.sequence ? slot1 : slot0;
      const currentManifest = decodeManifestRoot(currentSlot.root, countingBudget(Infinity)).value;
      const previousManifest = decodeManifestRoot(
        previousSlot.root,
        countingBudget(Infinity),
      ).value;
      const prevOffsets = new Set(previousManifest.extentList.map((p) => p.blob.extent.offset));
      const uniqueCurrPage = currentManifest.extentList.find(
        (p) => !prevOffsets.has(p.blob.extent.offset),
      );
      if (uniqueCurrPage === undefined) throw new Error("Expected unique current extent-list page");
      await session.writeData(uniqueCurrPage.blob.extent.offset, bytesOf(DATA_ALIGN, 0xee));
      await session.close();
      await lease.release();

      const reopenedPath = await h.open();
      try {
        const snap = reopenedPath.pin();
        try {
          const allRows = await rowsOf(snap, tid);
          expect(allRows.length).toBe(18);
        } finally {
          snap.release();
        }
      } finally {
        await h.close();
      }
    }

    // Case D: Unsafe rollback after loadSnapshot() — loadSnapshot publishes a new log incarnation
    // without resetting old log headers (whose rootSequence <= previousSlot.sequence). Rolling back
    // would silently drop the acknowledged import. Must refuse with StoreCorruptionError on both
    // single-import (D1) and owner-style double-import (D2) flows.
    const exportSingleTable = async (values: readonly number[]): Promise<Uint8Array> => {
      const src = new Harness("strict", "memory", 8, undefined, { merges: { mode: "off" } });
      const srcPath = await src.open();
      try {
        let tid = 0;
        await autocommit(srcPath, async (s) => {
          tid =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("items", [column("id", INT, false)]),
              })
            ).id ?? 0;
        });
        await autocommit(srcPath, (s) => s.table(tid).insert(batch(ints([...values])), null));
        await srcPath.quiesce();
        const chunks: Uint8Array[] = [];
        await exportSnapshot(
          srcPath,
          new Uint8Array(16).fill(1),
          {
            write(chunk) {
              chunks.push(chunk.slice());
            },
          },
          countingBudget(Infinity),
        );
        const total = chunks.reduce((sum, c) => sum + c.byteLength, 0);
        const archive = new Uint8Array(total);
        let at = 0;
        for (const chunk of chunks) {
          archive.set(chunk, at);
          at += chunk.byteLength;
        }
        return archive;
      } finally {
        await src.close();
      }
    };
    const replayableArchive = (archive: Uint8Array): ReplayableSnapshotInput => ({
      byteLength: archive.byteLength,
      readInto(offset, into, signal) {
        signal.throwIfAborted();
        const end = Math.min(archive.byteLength, offset + into.byteLength);
        const count = Math.max(0, end - offset);
        into.set(archive.subarray(offset, offset + count), 0);
        return Promise.resolve();
      },
    });
    const loadBudget = (): Governor & ByteBudget => {
      const g = new Governor(32 << 20);
      let used = 0;
      return Object.assign(g, {
        allocate(n: number) {
          if (used + n > 32 << 20) return false;
          used += n;
          return true;
        },
        free(n: number) {
          used -= n;
        },
      });
    };
    const corruptCurrentUniquePage = async (h: Harness): Promise<void> => {
      const lease = await h.backend.acquire();
      const session = await h.backend.open(lease);
      try {
        const slot0 = decodeRootSlot((await session.readRootSlot?.(0)) ?? null);
        const slot1 = decodeRootSlot((await session.readRootSlot?.(1)) ?? null);
        if (slot0 === null || slot1 === null) throw new Error("Expected both root slots");
        const cur = slot0.sequence > slot1.sequence ? slot0 : slot1;
        const prev = slot0.sequence > slot1.sequence ? slot1 : slot0;
        const cm = decodeManifestRoot(cur.root, countingBudget(Infinity)).value;
        const pm = decodeManifestRoot(prev.root, countingBudget(Infinity)).value;
        const prevOffsets = new Set(pm.extentList.map((p) => p.blob.extent.offset));
        const unique = cm.extentList.find((p) => !prevOffsets.has(p.blob.extent.offset));
        if (unique === undefined) throw new Error("Expected unique current extent-list page");
        await session.writeData(unique.blob.extent.offset, bytesOf(DATA_ALIGN, 0xee));
      } finally {
        await session.close();
        await lease.release();
      }
    };

    // Case D1: insert [777], close, loadSnapshot([10, 20, 30]), corrupt import root, reopen -> refuse.
    {
      const archive = await exportSingleTable([10, 20, 30]);
      const h = new Harness("strict", "memory", 8, undefined, { merges: { mode: "off" } });
      const p = await h.open();
      let tid = 0;
      await autocommit(p, async (s) => {
        tid =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("items", [column("id", INT, false)]),
            })
          ).id ?? 0;
      });
      await autocommit(p, (s) => s.table(tid).insert(batch(ints([777])), null));
      const lsn = p.appliedLsn;
      await h.close();

      await loadSnapshot(
        replayableArchive(archive),
        () => snapshotTestTarget(h, lsn, false),
        loadBudget(),
        { replace: true },
      );
      await corruptCurrentUniquePage(h);
      await expect(h.open()).rejects.toThrow(StoreCorruptionError);
    }

    // Case D2: owner-style double import: import A [1], reopen, import B [2, 3], reopen, close,
    // corrupt B's extent-list page, reopen -> refuse (both canRollback and absent log headers guard).
    {
      const archiveA = await exportSingleTable([1]);
      const archiveB = await exportSingleTable([2, 3]);
      const h = new Harness("strict", "memory", 8, undefined, { merges: { mode: "off" } });
      const p0 = await h.open();
      const lsn0 = p0.appliedLsn;
      await h.close();

      await loadSnapshot(
        replayableArchive(archiveA),
        () => snapshotTestTarget(h, lsn0, true),
        loadBudget(),
        { replace: true },
      );
      const p1 = await h.open();
      const lsn1 = p1.appliedLsn;
      await h.close();

      await loadSnapshot(
        replayableArchive(archiveB),
        () => snapshotTestTarget(h, lsn1, false),
        loadBudget(),
        { replace: true },
      );
      const p2 = await h.open();
      const snap2 = p2.pin();
      try {
        expect(await rowsOf(snap2, 1)).toEqual([[2], [3]]);
      } finally {
        snap2.release();
      }
      await h.close();

      await corruptCurrentUniquePage(h);
      await expect(h.open()).rejects.toThrow(StoreCorruptionError);
    }

    // Case E: Non-destructive refusal when currentRoot holds a committed large-transaction staged
    // root in the SAME log incarnation as previousRoot. Rolling back in openExtentSpace would
    // truncate the staged row groups' tail extents before WAL replay rejects; canRollback must
    // refuse with StoreCorruptionError while leaving dataLength completely unchanged.
    {
      const h = new Harness("strict", "memory", 8, undefined, { merges: { mode: "off" } });
      const p = await h.open();
      let tid = 0;
      await autocommit(p, async (s) => {
        tid =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("staged_t", [column("id", INT, false)]),
            })
          ).id ?? 0;
      });
      await autocommit(p, (s) => s.table(tid).insert(batch(ints([1, 2, 3, 4, 5, 6, 7, 8])), null));
      await autocommit(p, (s) => s.table(tid).insert(batch(ints([9])), null));
      await p.quiesce();
      // Commit a large transaction that stages row groups into currentRoot (same log incarnation).
      await autocommit(p, async (s) => {
        for (let i = 0; i < 64; i += 8) {
          await s
            .table(tid)
            .insert(batch(ints(Array.from({ length: 8 }, (_, k) => 100 + i + k))), null);
        }
      });
      expect(p.maintenance.stages).toBeGreaterThan(0);
      await h.close();

      const leaseBefore = await h.backend.acquire();
      const sessionBefore = await h.backend.open(leaseBefore);
      let dataLengthBefore: number;
      try {
        const slot0 = decodeRootSlot((await sessionBefore.readRootSlot?.(0)) ?? null);
        const slot1 = decodeRootSlot((await sessionBefore.readRootSlot?.(1)) ?? null);
        if (slot0 === null || slot1 === null) throw new Error("Expected both root slots");
        const cur = slot0.sequence > slot1.sequence ? slot0 : slot1;
        const prev = slot0.sequence > slot1.sequence ? slot1 : slot0;
        const cm = decodeManifestRoot(cur.root, countingBudget(Infinity)).value;
        const pm = decodeManifestRoot(prev.root, countingBudget(Infinity)).value;
        // Confirm same log incarnation and currentRoot holds new staged groups absent from previousRoot.
        expect(cm.log).toEqual(pm.log);
        expect(cm.tables.some((t) => t.staged.length > 0)).toBe(true);
        expect(cm.tables.find((t) => t.tableId === tid)?.staged).not.toEqual(
          pm.tables.find((t) => t.tableId === tid)?.staged,
        );
        const prevOffsets = new Set(pm.extentList.map((entry) => entry.blob.extent.offset));
        const unique = cm.extentList.find((entry) => !prevOffsets.has(entry.blob.extent.offset));
        if (unique === undefined) throw new Error("Expected unique current extent-list page");
        await sessionBefore.writeData(unique.blob.extent.offset, bytesOf(DATA_ALIGN, 0xee));
        dataLengthBefore = await sessionBefore.dataLength();
      } finally {
        await sessionBefore.close();
        await leaseBefore.release();
      }

      await expect(h.open()).rejects.toThrow(StoreCorruptionError);

      // Verify zero truncation / zero bytes destroyed during the refused open.
      const leaseAfter = await h.backend.acquire();
      const sessionAfter = await h.backend.open(leaseAfter);
      try {
        expect(await sessionAfter.dataLength()).toBe(dataLengthBefore);
      } finally {
        await sessionAfter.close();
        await leaseAfter.release();
      }
    }

    // Case F: Non-destructive refusal when currentRoot advances FTS staged/checkpoint refs in the
    // SAME log incarnation as previousRoot (ordinary small writes to an FTS-indexed table). Without
    // the FTS guard in canRollback(), openExtentSpace would truncate the FTS staged extents before
    // WAL replay rejects with "FTS claim lacks protected staging".
    {
      const h = new Harness("strict", "memory", 8, undefined, { merges: { mode: "off" } });
      const p = await setupFts(h);
      for (let i = 0; i < 3; i++) {
        await autocommit(p, (s) => s.table(1).insert(batch(texts([`alpha ${String(i)}`])), null));
      }
      await h.close();

      const leaseBefore = await h.backend.acquire();
      const sessionBefore = await h.backend.open(leaseBefore);
      let dataLengthBefore: number;
      try {
        const slot0 = decodeRootSlot((await sessionBefore.readRootSlot?.(0)) ?? null);
        const slot1 = decodeRootSlot((await sessionBefore.readRootSlot?.(1)) ?? null);
        if (slot0 === null || slot1 === null) throw new Error("Expected both root slots");
        const cur = slot0.sequence > slot1.sequence ? slot0 : slot1;
        const prev = slot0.sequence > slot1.sequence ? slot1 : slot0;
        const cm = decodeManifestRoot(cur.root, countingBudget(Infinity)).value;
        const pm = decodeManifestRoot(prev.root, countingBudget(Infinity)).value;
        // Same log incarnation, no table staging, and different FTS staged/checkpoint blobs.
        expect(cm.log).toEqual(pm.log);
        expect(cm.tables.every((t) => t.staged.length === 0)).toBe(true);
        expect(cm.fts).not.toEqual(pm.fts);
        const prevOffsets = new Set(pm.extentList.map((entry) => entry.blob.extent.offset));
        const unique = cm.extentList.find((entry) => !prevOffsets.has(entry.blob.extent.offset));
        if (unique === undefined) throw new Error("Expected unique current extent-list page");
        await sessionBefore.writeData(unique.blob.extent.offset, bytesOf(DATA_ALIGN, 0xee));
        dataLengthBefore = await sessionBefore.dataLength();
      } finally {
        await sessionBefore.close();
        await leaseBefore.release();
      }

      await expect(openFtsHarness(h)).rejects.toThrow(StoreCorruptionError);

      // Verify zero truncation / zero bytes destroyed during the refused open.
      const leaseAfter = await h.backend.acquire();
      const sessionAfter = await h.backend.open(leaseAfter);
      try {
        expect(await sessionAfter.dataLength()).toBe(dataLengthBefore);
      } finally {
        await sessionAfter.close();
        await leaseAfter.release();
      }
    }
  });
});

describe("IndexedDB automatic interior crash-orphan reclamation", () => {
  it("reclaims interior crash-orphan records on reopen while keeping reachable data and audit clean", async () => {
    const factory = new IDBFactory();
    const backend = createIndexedDbBackend({
      name: "idb-orphans",
      locks: new SimLocks(),
      database: () => openIndexedDb(factory, "idb-orphans"),
    });
    const lease1 = await backend.acquire();
    const session1 = await backend.open(lease1);
    expect(session1.reclaimsInterior).toBe(true);
    const budget = countingBudget(Infinity);
    const space1 = await openExtentSpace(session1, {
      reachable: jsonReachable,
      budget,
      registerCache: () => countingMemory(Infinity),
    });
    // Allocate extent A at 0, orphan B at 4096..16384 (3 extents), and extent C at 16384.
    const wA = space1.beginWrite("a");
    const a = await wA.write([bytesOf(DATA_ALIGN, 0x11)]);
    const wOrphan = space1.beginWrite("crash-orphan");
    const o1 = await wOrphan.write([bytesOf(DATA_ALIGN, 0x22)]);
    const o2 = await wOrphan.write([bytesOf(2 * DATA_ALIGN, 0x33)]);
    const wC = space1.beginWrite("c");
    const c = await wC.write([bytesOf(DATA_ALIGN, 0x44)]);
    // Publish A and C only; crash before wOrphan publishes or aborts!
    await space1.publish(rootOf([...a.blobs, ...c.blobs]), { writers: [wA, wC], retired: [] });
    // Simulate crash by closing session/lease without aborting wOrphan.
    await space1.close();
    await session1.close();
    await lease1.release();

    // Confirm orphan records exist in IndexedDB before reopen.
    const readDataKeys = async (): Promise<number[]> => {
      const raw = await openIndexedDb(factory, "idb-orphans");
      try {
        let keys: unknown[] = [];
        await raw.transaction(["data-index"], "readonly", "relaxed", (tx) => {
          tx.store("data-index").getAllKeys({}, (found) => {
            keys = found;
          });
        });
        return keys as number[];
      } finally {
        raw.close();
      }
    };
    const keysBefore = await readDataKeys();
    expect(keysBefore).toContain(o1.extent.offset);
    expect(keysBefore).toContain(o2.extent.offset);

    // Reopen: background orphan reclamation deletes interior orphan records automatically.
    const lease2 = await backend.acquire();
    const session2 = await backend.open(lease2);
    const space2 = await openExtentSpace(session2, {
      reachable: jsonReachable,
      budget: countingBudget(Infinity),
      registerCache: () => countingMemory(Infinity),
    });
    try {
      await (space2 as unknown as { settled(): Promise<void> }).settled();
      await space2.audit();
      // Reachable blobs A and C remain readable and exact.
      const leaseRead = await space2.read([...a.blobs, ...c.blobs], {
        budget: countingBudget(Infinity),
      });
      expect(leaseRead.bytes[0]).toEqual(bytesOf(DATA_ALIGN, 0x11));
      expect(leaseRead.bytes[1]).toEqual(bytesOf(DATA_ALIGN, 0x44));
      leaseRead.release();
      // Concurrent writer allocating into the reclaimed gap works cleanly.
      const wNew = space2.beginWrite("reuse");
      const reused = await wNew.write([bytesOf(DATA_ALIGN, 0x55)]);
      expect(reused.extent.offset).toBe(o1.extent.offset);
      await space2.publish(rootOf([...a.blobs, ...c.blobs, ...reused.blobs]), {
        writers: [wNew],
        retired: [],
      });
      await space2.audit();
    } finally {
      await space2.close();
      await session2.close();
      await lease2.release();
    }

    // Verify o2 (unreused orphan gap) was physically deleted from IDB data-index.
    const keysAfter = await readDataKeys();
    expect(keysAfter).not.toContain(o2.extent.offset);
    expect(keysAfter).toContain(a.extent.offset);
    expect(keysAfter).toContain(c.extent.offset);
  });

  it("reclaims startup interior orphans even when gap count overflows BoundedFreeSpaceMap's 256 KiB arena", async () => {
    // BoundedFreeSpaceMap max capacity is floor((256*1024 - 320) / 16) = 16,364 runs.
    // Create 16,500 alternating live + orphan 4 KiB extents so >130 gaps become untrackedFreeBytes.
    const LIVE_COUNT = 16_500;
    const STRIDE = 2 * DATA_ALIGN;
    const totalLength = LIVE_COUNT * STRIDE;
    const backend = new MemoryBackend();
    const lease = await backend.acquire();
    const rawSession = await backend.open(lease);
    await rawSession.writeData(totalLength - DATA_ALIGN, bytesOf(DATA_ALIGN, 0x11));
    await rawSession.publish(new TextEncoder().encode("dense-gaps"));

    const released: DataRange[] = [];
    const session: StoreSession = {
      epoch: rawSession.epoch,
      ...(rawSession.rootWriterToken === undefined
        ? {}
        : { rootWriterToken: rawSession.rootWriterToken }),
      reclaimsInterior: true,
      readRootSlot: (slot) => rawSession.readRootSlot?.(slot) ?? Promise.resolve(null),
      metadata: () => rawSession.metadata?.() ?? null,
      readRoot: () => rawSession.readRoot(),
      readPreviousRoot: () => rawSession.readPreviousRoot(),
      publish: (root) => rawSession.publish(root),
      writeData: (offset, bytes, options) => rawSession.writeData(offset, bytes, options),
      readData: (ranges) => rawSession.readData(ranges),
      readDataInto: (offset, target, options) => rawSession.readDataInto(offset, target, options),
      releaseData: async (ranges) => {
        for (const r of ranges) released.push(r);
        await rawSession.releaseData(ranges);
      },
      dataLength: () => rawSession.dataLength(),
      logLength: () => rawSession.logLength(),
      readLog: (offset, length) => rawSession.readLog(offset, length),
      readLogHeaders: () => rawSession.readLogHeaders(),
      appendLog: (bytes) => rawSession.appendLog(bytes),
      writeLogHeader: (slot, bytes) => rawSession.writeLogHeader(slot, bytes),
      flushLog: () => rawSession.flushLog(),
      truncateLog: (length) => rawSession.truncateLog(length),
      resetLog: () => rawSession.resetLog(),
      close: () => rawSession.close(),
    };

    const alternatingReachable = Object.assign(
      async function* () {
        for (let i = 0; i < LIVE_COUNT; i++) {
          yield { offset: i * STRIDE, length: DATA_ALIGN };
        }
      },
      { ordered: true as const },
    );

    const space = await openExtentSpace(session, {
      reachable: alternatingReachable,
      budget: countingBudget(Infinity),
      registerCache: () => countingMemory(Infinity),
    });
    try {
      await (space as unknown as { settled(): Promise<void> }).settled();
      // Confirm the 256 KiB arena overflowed into untrackedFreeBytes.
      expect(space.stats.untrackedFreeBytes).toBeGreaterThan(0);
      // Every single interior gap (LIVE_COUNT - 1 = 16,499 gaps, BOTH tracked AND untracked!)
      // must have been passed to releaseData!
      const interiorReleased = released.filter(
        (r) => r.offset < (LIVE_COUNT - 1) * STRIDE && r.length === DATA_ALIGN,
      );
      expect(interiorReleased.length).toBe(LIVE_COUNT - 1);
      await space.audit();
    } finally {
      await space.close();
      await session.close();
      await lease.release();
    }
  }, 30_000);
});

describe("automatic unclaimed-staging cleanup on idle reopen", () => {
  it("reclaims crashed uncommitted bulk staging on idle reopen without unrelated writes", async () => {
    const harness = new Harness("strict", "sim", 8, undefined, { merges: { mode: "off" } });
    const path = await harness.open();
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("bulk", [column("id", INT, false)]),
          })
        ).id ?? 0;
    });
    // Begin a large transaction that stages multiple groups, then crash without committing.
    const tx = await path.begin();
    const s = tx.statement({ rules });
    for (let i = 0; i < 64; i += 8)
      await s.table(t).insert(batch(ints(Array.from({ length: 8 }, (_, k) => i + k))), null);
    await s.end();
    expect(path.maintenance.stages).toBeGreaterThan(0);

    // Crash and reopen completely idle (no new writes!).
    const reopened = await harness.crash();
    expect(reopened.maintenance.stagingDropped).toBe(1);

    // Wait for automatic idle publishes to drop unclaimed staging and release waitingBytes.
    const deadline = Date.now() + 5_000;
    while (
      Date.now() < deadline &&
      (reopened.maintenance.idlePublishes < 2 || harness.space.stats.waitingBytes > 0)
    ) {
      await pause(30);
    }
    expect(reopened.maintenance.idlePublishes).toBeGreaterThanOrEqual(2);
    expect(harness.space.stats.waitingBytes).toBe(0);
    // Verify no further idle publish timers remain armed.
    const settledPublishes = reopened.maintenance.idlePublishes;
    await pause(200);
    expect(reopened.maintenance.idlePublishes).toBe(settledPublishes);
    await harness.space.audit();
    await harness.close();
  }, 15_000);
});

describe("MinnowDatabaseClient checkIntegrity() and memoryStats()", () => {
  it("reports healthy integrity and structured memoryStats on a live database", async () => {
    const capBytes = 32 << 20;
    const owner = await publicOwner({ capBytes });
    const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await client.execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)");
      await client.execute("CREATE INDEX idx_items_name ON items (name)");
      await client.execute("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta')");
      await owner.core.harness.path.quiesce();

      const integrity = await client.checkIntegrity();
      expect(integrity).toEqual({
        ok: true,
        storageOk: true,
        storageChecked: true,
        storageError: null,
        invalidIndexes: [],
        corruptIndexes: [],
        brokenKeyForwards: [],
        issues: [],
        checkedTables: 1,
        checkedIndexes: 2,
      });

      const mem = await client.memoryStats();
      expect(mem.capBytes).toBe(capBytes);
      expect(mem.usedBytes).toBeGreaterThan(0);
      expect(mem.peakBytes).toBeGreaterThanOrEqual(mem.usedBytes);
      expect(mem.reserveBytes).toBeGreaterThan(0);
      expect(mem.retainedBytes).toBeGreaterThan(0);
      expect(mem.waitingRequests).toBe(0);
      expect(mem.waitingBytes).toBeGreaterThanOrEqual(0);
      expect(mem.memtableBytes).toBeGreaterThanOrEqual(0);
      expect(mem.queues).toEqual({
        loans: 0,
        reads: 0,
        holders: 0,
        session: 0,
        admissions: 0,
        turnstile: 0,
      });
    } finally {
      await client.close();
      await owner.close();
    }
  });

  it("reports invalid secondary indexes through checkIntegrity()", async () => {
    const owner = await publicOwner({ capBytes: 32 << 20 });
    const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await client.execute("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT)");
      await client.execute("CREATE INDEX idx_docs_body ON docs (body)");
      // Exceed non-unique scalar index key limit (> 8 KiB / 13 KiB) to invalidate the secondary index.
      const huge = "x".repeat(20_000);
      await client.execute("INSERT INTO docs VALUES (1, $1)", [huge]);
      await owner.core.harness.path.quiesce();

      const integrity = await client.checkIntegrity();
      expect(integrity.ok).toBe(false);
      expect(integrity.storageOk).toBe(true);
      expect(integrity.storageError).toBeNull();
      expect(integrity.invalidIndexes).toHaveLength(1);
      expect(integrity.invalidIndexes[0]).toMatchObject({
        table: "docs",
        index: "idx_docs_body",
      });
      expect(integrity.issues.some((issue) => issue.includes("idx_docs_body"))).toBe(true);
    } finally {
      await client.close();
      await owner.close();
    }
  });

  it("reports storage corruption through checkIntegrity() when extent-space audit fails", async () => {
    const owner = await publicOwner({ capBytes: 32 << 20 });
    const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await client.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT)");
      await client.execute("INSERT INTO items VALUES (1, 100)");
      await owner.core.harness.path.quiesce();
      // Introduce an unaccounted extent allocation in the space map to trigger extent audit failure.
      (
        owner.core.harness.space as unknown as { map: { allocate(bytes: number): number } }
      ).map.allocate(DATA_ALIGN);

      const integrity = await client.checkIntegrity();
      expect(integrity.ok).toBe(false);
      expect(integrity.storageOk).toBe(false);
      expect(integrity.storageError).toMatch(/unaccounted.*a leak/u);
      expect(integrity.issues.length).toBeGreaterThanOrEqual(1);
    } finally {
      await client.close();
      await owner.close();
    }
  });
});

describe("space.ts helper: verify openOver remains clean on single-root corruption refusal", () => {
  it("still refuses when the only root is corrupt (no sibling fallback)", async () => {
    const backend = new MemoryBackend();
    const { space, session } = await openOver(backend);
    const writer = space.beginWrite("t");
    const { extent } = await writer.write([bytesOf(2 * DATA_ALIGN, 1)]);
    const bogus = { offset: extent.offset + DATA_ALIGN, length: 10 };
    await session.publish(new TextEncoder().encode(JSON.stringify({ extents: [extent, bogus] })));
    await space.close();
    await expect(openOver(backend, { reuseLock: true })).rejects.toThrow(StoreCorruptionError);
  });
});

describe("single root-slot 1-bit flip refusal without wiping WAL/data (OPFS & IndexedDB)", () => {
  it("OPFS: 1-bit flip in root-0 on a committed 1-root DB throws StoreCorruptionError without mutating WAL/data/root/epoch", async () => {
    const shim = new MemoryOpfs();
    const dir = await shim.root.getDirectoryHandle("one-root-opfs", { create: true });
    const makeBackend = () =>
      createOpfsBackend({ name: "one-root-opfs", directory: dir, locks: new SimLocks() });

    const h1 = new Harness("strict", "memory", 1024, undefined, { merges: { mode: "off" } });
    Object.assign(h1, { backend: makeBackend() });
    const path = await h1.open();
    await autocommit(path, async (s) => {
      const t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("v", INT)]),
          })
        ).id ?? 0;
      await s.table(t).insert(batch(ints([1, 2, 3]), ints([10, 20, 30])), null);
    });
    await h1.close();

    // Confirm only root-0 was written (root-1 is empty) and WAL has committed bytes.
    const mustBytes = (path: string): Uint8Array => {
      const value = shim.readFileBytes(path);
      if (value === undefined) throw new Error(`Missing OPFS file ${path}`);
      return value;
    };
    const origRoot0 = mustBytes("one-root-opfs/root-0");
    const origRoot1 = mustBytes("one-root-opfs/root-1");
    expect(origRoot0.length).toBeGreaterThan(0);
    expect(origRoot1.length).toBe(0);
    expect(mustBytes("one-root-opfs/log").length).toBeGreaterThan(1024);

    // Flip 1 bit in root-0.
    const flippedRoot0 = origRoot0.slice();
    flippedRoot0[Math.floor(flippedRoot0.length / 2)] =
      (flippedRoot0[Math.floor(flippedRoot0.length / 2)] ?? 0) ^ 0x01;
    shim.writeFileBytes("one-root-opfs/root-0", flippedRoot0);

    const beforeLog = mustBytes("one-root-opfs/log").slice();
    const beforeData = mustBytes("one-root-opfs/data").slice();
    const beforeRoot0 = mustBytes("one-root-opfs/root-0").slice();
    const beforeRoot1 = mustBytes("one-root-opfs/root-1").slice();
    const beforeEpoch = mustBytes("one-root-opfs/epoch").slice();

    const h2 = new Harness("strict", "memory", 1024, undefined, { merges: { mode: "off" } });
    Object.assign(h2, { backend: makeBackend() });
    await expect(h2.open()).rejects.toThrow(StoreCorruptionError);

    // Nothing was wiped or mutated.
    expect(mustBytes("one-root-opfs/log")).toEqual(beforeLog);
    expect(mustBytes("one-root-opfs/data")).toEqual(beforeData);
    expect(mustBytes("one-root-opfs/root-0")).toEqual(beforeRoot0);
    expect(mustBytes("one-root-opfs/root-1")).toEqual(beforeRoot1);
    expect(mustBytes("one-root-opfs/epoch")).toEqual(beforeEpoch);
  });

  it("IndexedDB: 1-bit flip in slot-0 on a committed 1-root DB throws StoreCorruptionError without mutating WAL/data/root/epoch", async () => {
    const factory = new IDBFactory();
    const dbName = "one-root-idb";
    const makeBackend = () =>
      createIndexedDbBackend({
        name: dbName,
        locks: new SimLocks(),
        database: () => openIndexedDb(factory, dbName),
      });

    const h1 = new Harness("strict", "memory", 1024, undefined, { merges: { mode: "off" } });
    Object.assign(h1, { backend: makeBackend() });
    const path = await h1.open();
    await autocommit(path, async (s) => {
      const t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("v", INT)]),
          })
        ).id ?? 0;
      await s.table(t).insert(batch(ints([1, 2, 3]), ints([10, 20, 30])), null);
    });
    await h1.close();

    // Flip 1 bit in roots["slot-0"] and capture pre-reopen snapshot of roots, meta, log, and data.
    const raw = await openIndexedDb(factory, dbName);
    let flippedSlot0!: Uint8Array;
    let beforeEpoch!: Uint8Array;
    let beforeLogKeys: unknown[] = [];
    let beforeDataKeys: unknown[] = [];
    await raw.transaction(["roots", "meta", "log", "data"], "readwrite", "strict", (tx) => {
      tx.store("roots").get("slot-0", (value) => {
        expect(value).toBeInstanceOf(ArrayBuffer);
        const bytes = new Uint8Array(value as ArrayBuffer).slice();
        bytes[Math.floor(bytes.length / 2)] = (bytes[Math.floor(bytes.length / 2)] ?? 0) ^ 0x01;
        flippedSlot0 = bytes;
        tx.store("roots").put("slot-0", bytes.slice().buffer);
      });
      tx.store("roots").get("slot-1", (value) => {
        expect(value).toBeUndefined();
      });
      tx.store("meta").get("epoch", (value) => {
        beforeEpoch = new Uint8Array(value as ArrayBuffer).slice();
      });
      tx.store("log").getAllKeys({}, (keys) => {
        beforeLogKeys = keys.slice();
      });
      tx.store("data").getAllKeys({}, (keys) => {
        beforeDataKeys = keys.slice();
      });
    });
    raw.close();
    expect(beforeLogKeys.length).toBeGreaterThan(0);

    const h2 = new Harness("strict", "memory", 1024, undefined, { merges: { mode: "off" } });
    Object.assign(h2, { backend: makeBackend() });
    await expect(h2.open()).rejects.toThrow(StoreCorruptionError);

    // Verify nothing was mutated on reopen refusal.
    const check = await openIndexedDb(factory, dbName);
    let afterSlot0!: Uint8Array;
    let afterSlot1: unknown;
    let afterEpoch!: Uint8Array;
    let afterLogKeys: unknown[] = [];
    let afterDataKeys: unknown[] = [];
    await check.transaction(["roots", "meta", "log", "data"], "readonly", "strict", (tx) => {
      tx.store("roots").get("slot-0", (value) => {
        afterSlot0 = new Uint8Array(value as ArrayBuffer).slice();
      });
      tx.store("roots").get("slot-1", (value) => {
        afterSlot1 = value;
      });
      tx.store("meta").get("epoch", (value) => {
        afterEpoch = new Uint8Array(value as ArrayBuffer).slice();
      });
      tx.store("log").getAllKeys({}, (keys) => {
        afterLogKeys = keys.slice();
      });
      tx.store("data").getAllKeys({}, (keys) => {
        afterDataKeys = keys.slice();
      });
    });
    check.close();

    expect(afterSlot0).toEqual(flippedSlot0);
    expect(afterSlot1).toBeUndefined();
    expect(afterEpoch).toEqual(beforeEpoch);
    expect(afterLogKeys).toEqual(beforeLogKeys);
    expect(afterDataKeys).toEqual(beforeDataKeys);
  });
});

describe("checkIntegrity() detects corrupted non-indexed table data blobs (OPFS & IndexedDB)", () => {
  const findPayloadColumnOffset = async (
    harness: Harness,
    path: Awaited<ReturnType<Harness["open"]>>,
  ): Promise<number> => {
    const def = path.catalog.tableByName("docs");
    if (def === undefined) throw new Error("missing docs table");
    const payloadCol = def.columns.find((c) => c.name === "payload");
    if (payloadCol === undefined) throw new Error("missing payload column");
    const snap = path.pin({ label: "locate-blob", atLeastLsn: path.appliedLsn });
    try {
      const table = snap.internalTable(def.id);
      const group = table.tableView.groups.get(0);
      const lease = await harness.space.read([group.root], {
        budget: { allocate: () => true, free: () => undefined },
      });
      try {
        const rootBlob = lease.bytes[0];
        if (rootBlob === undefined) throw new Error("missing group root blob");
        const { decodeGroupRoot } = await import("../format/manifest-codec.js");
        const parsed = decodeGroupRoot(rootBlob, {
          allocate: () => true,
          free: () => undefined,
        });
        const chunk = parsed.value.columns.find((c) => c.columnId === payloadCol.id);
        if (chunk === undefined) throw new Error("missing payload chunk");
        const dirLease = await harness.space.read([chunk.directory], {
          budget: { allocate: () => true, free: () => undefined },
        });
        try {
          const dirBlob = dirLease.bytes[0];
          if (dirBlob === undefined) throw new Error("missing directory blob");
          const { parseDirectory } = await import("../page/directory.js");
          const dir = parseDirectory(dirBlob, chunk.data.length);
          const firstPage = dir.pages[0];
          if (firstPage === undefined) throw new Error("missing payload page");
          // Byte inside the column chunk's first data page (non-indexed payload column).
          return chunk.data.extent.offset + chunk.data.offset + firstPage.offset;
        } finally {
          dirLease.release();
        }
      } finally {
        lease.release();
      }
    } finally {
      snap.release();
    }
  };

  it("OPFS: flipping a byte in a non-indexed column blob reports ok: false, storageOk: false", async () => {
    const shim = new MemoryOpfs();
    const dir = await shim.root.getDirectoryHandle("corrupt-col-opfs", { create: true });
    const makeBackend = () =>
      createOpfsBackend({ name: "corrupt-col-opfs", directory: dir, locks: new SimLocks() });

    const h1 = new Harness("strict", "memory", 4, undefined, { merges: { mode: "off" } });
    Object.assign(h1, { backend: makeBackend() });
    const p1 = await h1.open();
    let tableId = 0;
    await autocommit(p1, async (s) => {
      tableId =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("docs", [column("id", INT, false), column("payload", INT)]),
          })
        ).id ?? 0;
    });
    for (let i = 0; i < 8; i += 4)
      await autocommit(p1, (s) =>
        s
          .table(tableId)
          .insert(batch(ints([i, i + 1, i + 2, i + 3]), ints([10, 20, 30, 40])), null),
      );
    await p1.quiesce();
    const byteOffset = await findPayloadColumnOffset(h1, p1);
    await h1.close();

    // Flip 1 byte in the non-indexed column's data blob in OPFS `data` file.
    const rawData = shim.readFileBytes("corrupt-col-opfs/data");
    if (rawData === undefined) throw new Error("missing OPFS data file");
    const dataBytes = rawData.slice();
    dataBytes[byteOffset] = (dataBytes[byteOffset] ?? 0) ^ 0xff;
    shim.writeFileBytes("corrupt-col-opfs/data", dataBytes);

    const h2 = new Harness("strict", "memory", 4, undefined, { merges: { mode: "off" } });
    Object.assign(h2, { backend: makeBackend() });
    const p2 = await h2.open();
    try {
      const full = await p2.checkIntegrity();
      expect(full.ok).toBe(false);
      expect(full.storageOk).toBe(false);
      expect(full.storageError).toMatch(/Corrupt table data blob/u);
      expect(full.corruptIndexes).toEqual([]);
      expect(full.issues.some((issue) => issue.includes("docs"))).toBe(true);

      const storageOnly = await p2.checkIntegrity({ verifyIndexes: false });
      expect(storageOnly.ok).toBe(false);
      expect(storageOnly.storageOk).toBe(false);
      expect(storageOnly.corruptIndexes).toEqual([]);
    } finally {
      await h2.close();
    }
  });

  it("IndexedDB: flipping a byte in a non-indexed column blob reports ok: false, storageOk: false", async () => {
    const factory = new IDBFactory();
    const dbName = "corrupt-col-idb";
    const makeBackend = () =>
      createIndexedDbBackend({
        name: dbName,
        locks: new SimLocks(),
        database: () => openIndexedDb(factory, dbName),
      });

    const h1 = new Harness("strict", "memory", 4, undefined, { merges: { mode: "off" } });
    Object.assign(h1, { backend: makeBackend() });
    const p1 = await h1.open();
    let tableId = 0;
    await autocommit(p1, async (s) => {
      tableId =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("docs", [column("id", INT, false), column("payload", INT)]),
          })
        ).id ?? 0;
    });
    for (let i = 0; i < 8; i += 4)
      await autocommit(p1, (s) =>
        s
          .table(tableId)
          .insert(batch(ints([i, i + 1, i + 2, i + 3]), ints([10, 20, 30, 40])), null),
      );
    await p1.quiesce();
    const byteOffset = await findPayloadColumnOffset(h1, p1);
    await h1.close();

    // Flip 1 byte in the IndexedDB `data` record covering `byteOffset`.
    const raw = await openIndexedDb(factory, dbName);
    let mutated = false;
    await raw.transaction(["data"], "readwrite", "strict", (tx) => {
      tx.store("data").getAll({}, (records) => {
        for (const rec of records as Array<{ offset: number; bytes: ArrayBuffer }>) {
          if (byteOffset >= rec.offset && byteOffset < rec.offset + rec.bytes.byteLength) {
            const copy = new Uint8Array(rec.bytes).slice();
            const rel = byteOffset - rec.offset;
            copy[rel] = (copy[rel] ?? 0) ^ 0xff;
            tx.store("data").put(rec.offset, { offset: rec.offset, bytes: copy.buffer });
            mutated = true;
            break;
          }
        }
      });
    });
    raw.close();
    expect(mutated).toBe(true);

    const h2 = new Harness("strict", "memory", 4, undefined, { merges: { mode: "off" } });
    Object.assign(h2, { backend: makeBackend() });
    const p2 = await h2.open();
    try {
      const full = await p2.checkIntegrity();
      expect(full.ok).toBe(false);
      expect(full.storageOk).toBe(false);
      expect(full.storageError).toMatch(/Corrupt table data blob/u);
      expect(full.corruptIndexes).toEqual([]);
      expect(full.issues.some((issue) => issue.includes("docs"))).toBe(true);

      const storageOnly = await p2.checkIntegrity({ verifyIndexes: false });
      expect(storageOnly.ok).toBe(false);
      expect(storageOnly.storageOk).toBe(false);
      expect(storageOnly.corruptIndexes).toEqual([]);
    } finally {
      await h2.close();
    }
  });

  it("checkIntegrity({ signal }) runs session.audit once and threads AbortSignal through space.audit", async () => {
    const factory = new IDBFactory();
    const dbName = "audit-once-idb";
    let auditCalls = 0;
    const seen: Array<AbortSignal | undefined> = [];
    let duringAudit: (() => void) | null = null;
    const rawBackend = createIndexedDbBackend({
      name: dbName,
      locks: new SimLocks(),
      database: () => openIndexedDb(factory, dbName),
    });
    const spyingBackend: typeof rawBackend = {
      fence: rawBackend.fence,
      acquire: (opts) => rawBackend.acquire(opts),
      scratch: (lease) => rawBackend.scratch(lease),
      async open(lease) {
        const session = await rawBackend.open(lease);
        const origAudit = session.audit?.bind(session);
        (session as { audit?: (signal?: AbortSignal) => Promise<void> }).audit = async (
          signal?: AbortSignal,
        ) => {
          auditCalls++;
          seen.push(signal);
          duringAudit?.();
          await origAudit?.(signal);
        };
        return session;
      },
    };
    const h = new Harness("strict", "memory", 4, undefined, { merges: { mode: "off" } });
    Object.assign(h, { backend: spyingBackend });
    const p = await h.open();
    try {
      auditCalls = 0;
      const controller = new AbortController();
      const report = await p.checkIntegrity({ signal: controller.signal, verifyIndexes: false });
      expect(report.ok).toBe(true);
      expect(auditCalls).toBe(1);
      expect(seen.at(-1)?.aborted).toBe(false);

      // The audit's signal is its own, which ends with the caller's (and with the path's close).
      auditCalls = 0;
      const reason = new Error("stop integrity check");
      duringAudit = () => {
        controller.abort(reason);
      };
      await expect(
        p.checkIntegrity({ signal: controller.signal, verifyIndexes: false }),
      ).rejects.toBe(reason);
      expect(auditCalls).toBe(1);
      expect(seen.at(-1)?.reason).toBe(reason);

      auditCalls = 0;
      await expect(
        p.checkIntegrity({ signal: controller.signal, verifyIndexes: false }),
      ).rejects.toThrow("stop integrity check");
      expect(auditCalls).toBe(0);
    } finally {
      await h.close();
    }
  });
});
