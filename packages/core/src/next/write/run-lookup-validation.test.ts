/**
 * A run lookup or cursor validates every block it reads, once per page cache residency.
 *
 * Law (write/runs.ts "Stored form", storage/verify-cached.ts, storage/extents.ts `attach`): a run
 * block whose structure is invalid is refused with `StoreCorruptionError`, whatever its checksum.
 * Cached, verified bytes are immutable, so a validated block may carry a mark on its cache entry
 * (as a parsed page does) and a later read of the same entry's bytes need not walk it again. The
 * mark goes with the entry: a block read again after eviction is validated again. A block that
 * failed validation carries no mark, and a caller-owned buffer (`blockEntries`) is always
 * validated: nothing ties its contents to what was validated before.
 *
 * Runs live in a real `MemoryExtentSpace`, which verifies each blob's checksum when it reads it.
 * A block is damaged before its checksum is recorded in the run's block index, as
 * testing/corrupt-maintenance.test.ts does, so the checksum names the damaged bytes and only
 * structural validation can refuse them.
 */
import { describe, expect, it, vi } from "vitest";
import type { BlobRef } from "../format/manifest.js";
import { ParseBudgetError } from "../format/manifest-codec.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { Governor } from "../memory/governor.js";
import { MemoryExtentSpace } from "../page/memory-extents.js";
import { StoreCorruptionError } from "../storage/contract.js";
import type { ByteBudget } from "../storage/extents.js";
import { ByteReader, need, UNCHARGED } from "./bytes.js";
import {
  blockEntries,
  PARTITION_BLOCKS,
  RunBuilder,
  RunReader,
  runRef,
  type RunEntry,
} from "./runs.js";
import { autocommit, batch, column, Harness, INT, ints, tableInput } from "./test-support.js";

const KEYS = 2000;
const KEY_BYTES = 8;

function key(ordinal: number): Uint8Array {
  const bytes = new Uint8Array(KEY_BYTES);
  new DataView(bytes.buffer).setUint32(4, ordinal);
  return bytes;
}

const DAMAGE = {
  "zero entry count": (view: DataView) => {
    view.setUint16(0, 0, true);
  },
  "offset tiling": (view: DataView) => {
    view.setUint16(2, view.getUint16(2, true) + 1, true);
  },
  "entry flags": (view: DataView) => {
    // The first entry: one key-length byte, the key, a 6-byte row id, then its flags byte.
    view.setUint8(view.getUint16(2, true) + 1 + KEY_BYTES + 6, 0xfe);
  },
  "trailing bytes": (view: DataView) => {
    const count = view.getUint16(0, true),
      last = view.getUint16(2 + 2 * (count - 1), true);
    view.setUint8(last, view.getUint8(last) - 1);
  },
} as const;
type Damage = keyof typeof DAMAGE;

const MESSAGES: Record<Damage, RegExp> = {
  "zero entry count": /Run block offsets are invalid/,
  "offset tiling": /Run block entries do not tile its bytes/,
  "entry flags": /run entry flags/,
  "trailing bytes": /Run block has trailing bytes/,
};

const viewOf = (bytes: Uint8Array) => new DataView(bytes.buffer, bytes.byteOffset, bytes.length);

/** A run of `KEYS` keys stored in a real extent space, block 0 optionally damaged before hashing. */
async function storedRun(damage?: Damage) {
  const builder = new RunBuilder();
  for (let k = 0; k < KEYS; k++) builder.add(key(k), k, false);
  const run = need(builder.finish());
  // Blocks and Bloom partitions first, then index, fences and directory: part 0 is block 0.
  const block = need(run.parts[0]);
  if (damage !== undefined) {
    DAMAGE[damage](viewOf(block));
    // The block index records each block's checksum: record the damaged bytes'.
    const index = need(run.parts[run.parts.length - 3]);
    const reader = new ByteReader(index);
    expect(reader.varuint()).toBeGreaterThan(1);
    expect(reader.varuint(), "block 0 is the run's first part").toBe(0);
    expect(reader.varuint()).toBe(block.length);
    viewOf(index).setUint32(reader.offset, xxHash32(block), true);
  }
  const total = run.parts.reduce((n, part) => n + part.length, 0);
  const space = new MemoryExtentSpace();
  const extent = { offset: 0, length: total };
  let at = 0;
  const refs: BlobRef[] = run.parts.map((part) => {
    space.write(at, part);
    const ref = { extent, offset: at, length: part.length, checksum: xxHash32(part) };
    at += part.length;
    return ref;
  });
  const reader = await RunReader.open(space, runRef(run, refs), UNCHARGED, UNCHARGED);
  const lookup = async (k: number): Promise<RunEntry[]> => {
    const out: RunEntry[] = [];
    await reader.lookup(space, key(k), out, UNCHARGED);
    return out;
  };
  const firstEntries = async (count: number): Promise<number[]> => {
    const rows: number[] = [];
    await reader.cursor(space, UNCHARGED, (_, rowId) => {
      rows.push(rowId);
      return rows.length === count;
    });
    return rows;
  };
  return { space, lookup, firstEntries, block: block.slice() };
}

describe("a damaged block", () => {
  for (const damage of Object.keys(DAMAGE) as Damage[])
    it(`is refused by every read (${damage})`, async () => {
      const { space, lookup, firstEntries } = await storedRun(damage);
      const refused = {
        name: "StoreCorruptionError",
        message: expect.stringMatching(MESSAGES[damage]) as unknown,
      };
      // Read from storage (checksum verified), then served from the cache: refused both times.
      await expect(lookup(0), "first lookup").rejects.toMatchObject(refused);
      await expect(lookup(0), "the same cached block again").rejects.toBeInstanceOf(
        StoreCorruptionError,
      );
      await expect(lookup(1), "another key in it").rejects.toMatchObject(refused);
      await expect(firstEntries(1), "a cursor over it").rejects.toMatchObject(refused);
      expect(space.attached, "a refused block carries no validation mark").toBe(0);
      // A key in an undamaged block is still served.
      expect(await lookup(KEYS - 1)).toEqual([{ rowId: KEYS - 1, tombstone: false }]);
    });
});

it("validates a cached block once per residency, and again after eviction", async () => {
  const { space, lookup, firstEntries } = await storedRun();
  expect(await lookup(0)).toEqual([{ rowId: 0, tombstone: false }]);
  const marked = space.attached;
  expect(marked, "the validated block is marked on its cache entry").toBe(1);
  const hits = space.parsedHits;
  for (let round = 0; round < 3; round++)
    for (const k of [0, 1, 2])
      expect(await lookup(k), `key ${String(k)}, round ${String(round)}`).toEqual([
        { rowId: k, tombstone: false },
      ]);
  expect(await firstEntries(3)).toEqual([0, 1, 2]);
  expect(space.attached, "later reads of the same bytes add no mark").toBe(marked);
  expect(space.parsedHits - hits, "every later read found the mark").toBe(10);
  space.evict();
  expect(await lookup(0)).toEqual([{ rowId: 0, tombstone: false }]);
  expect(space.attached, "bytes read again after eviction are validated again").toBe(marked + 1);
  expect(await lookup(KEYS + 5)).toEqual([]);
});

it("always validates a caller-owned buffer in blockEntries, even one it decoded before", async () => {
  const { block } = await storedRun();
  const out: Parameters<typeof blockEntries>[1] = [];
  blockEntries(block, out);
  expect(out.length).toBeGreaterThan(1);
  expect(out[0]).toMatchObject({ rowId: 0, tombstone: false });
  for (const damage of Object.keys(DAMAGE) as Damage[]) {
    const buffer = block.slice();
    blockEntries(buffer, []);
    // The same array, rewritten in place after a valid decode.
    DAMAGE[damage](viewOf(buffer));
    expect(() => blockEntries(buffer, []), damage).toThrow(MESSAGES[damage]);
  }
});

it("checks every Bloom partition spanning a block-range boundary (not only the first partition)", async () => {
  // Build a multi-partition run (> 2 * PARTITION_BLOCKS blocks -> >= 3 Bloom partitions)
  // using 128-byte keys so the start key of block p * PARTITION_BLOCKS has candidate range
  // [p * PARTITION_BLOCKS - 1, p * PARTITION_BLOCKS + 1), spanning partition (p - 1) and
  // partition p while the key lives only in partition p.
  const makeKey = (ordinal: number): Uint8Array => {
    const buf = new Uint8Array(128);
    new DataView(buf.buffer).setUint32(0, ordinal);
    buf.fill((ordinal & 0x7f) | 0x20, 4);
    return buf;
  };
  const builder = new RunBuilder();
  const targetBlocks = PARTITION_BLOCKS * 3 + 2;
  // ~115 keys per 16 KiB block at 128-byte keys -> ~125 * targetBlocks covers > 3 partitions.
  const totalKeys = targetBlocks * 130;
  for (let k = 0; k < totalKeys; k++) builder.add(makeKey(k), k, false);
  const run = need(builder.finish());

  const total = run.parts.reduce((n, part) => n + part.length, 0);
  const space = new MemoryExtentSpace();
  const extent = { offset: 0, length: total };
  let at = 0;
  const refs: BlobRef[] = run.parts.map((part) => {
    space.write(at, part);
    const ref = { extent, offset: at, length: part.length, checksum: xxHash32(part) };
    at += part.length;
    return ref;
  });
  const ref = runRef(run, refs);
  const reader = await RunReader.open(space, ref, UNCHARGED, UNCHARGED);

  // Extract fence keys (firstKey of each block) directly from the stored fences blob.
  const fencesBlob = need(run.parts[run.parts.length - 2]);
  const fenceReader = new ByteReader(fencesBlob);
  const blockCount = fenceReader.varuint();
  expect(blockCount).toBeGreaterThanOrEqual(PARTITION_BLOCKS * 3);
  const firstKeys: Uint8Array[] = [];
  for (let b = 0; b < blockCount; b++) {
    firstKeys.push(fenceReader.blob().slice());
  }

  // Test the first key of blocks PARTITION_BLOCKS, 2*PARTITION_BLOCKS, 3*PARTITION_BLOCKS:
  // each spans [b - 1, b + 1) across a Bloom partition boundary while the key exists only in
  // partition b / PARTITION_BLOCKS.
  const ac = new AbortController();
  for (const boundaryBlock of [PARTITION_BLOCKS, PARTITION_BLOCKS * 2, PARTITION_BLOCKS * 3]) {
    const boundaryKey = need(firstKeys[boundaryBlock]);
    const expectedRowId = new DataView(
      boundaryKey.buffer,
      boundaryKey.byteOffset,
      boundaryKey.byteLength,
    ).getUint32(0);

    expect(reader.mayContain(boundaryKey)).toBe(true);

    const out1: RunEntry[] = [];
    await reader.lookup(space, boundaryKey, out1, UNCHARGED);
    expect(out1, `lookup at partition boundary block ${String(boundaryBlock)}`).toEqual([
      { rowId: expectedRowId, tombstone: false },
    ]);

    const out2: RunEntry[] = [];
    await reader.lookupBounded(space, boundaryKey, out2, UNCHARGED, ac.signal);
    expect(out2, `lookupBounded at partition boundary block ${String(boundaryBlock)}`).toEqual([
      { rowId: expectedRowId, tombstone: false },
    ]);
  }
});

describe("resident Bloom filter memory charging (M4)", () => {
  function boundedBudget(limit: number): ByteBudget & { readonly used: number } {
    let used = 0;
    return {
      get used() {
        return used;
      },
      allocate(bytes: number): boolean {
        if (used + bytes > limit) return false;
        used += bytes;
        return true;
      },
      free(bytes: number): void {
        used -= bytes;
      },
    };
  }

  it("charges every Bloom partition in RunReader.open and refuses cleanly when 1 byte short", async () => {
    const makeKey = (ordinal: number): Uint8Array => {
      const buf = new Uint8Array(16);
      new DataView(buf.buffer).setUint32(0, ordinal);
      buf.fill((ordinal & 0x7f) | 0x20, 4);
      return buf;
    };
    const builder = new RunBuilder();
    const totalKeys = 20_000;
    for (let k = 0; k < totalKeys; k++) builder.add(makeKey(k), k, false);
    const run = need(builder.finish());

    const total = run.parts.reduce((n, part) => n + part.length, 0);
    const space = new MemoryExtentSpace();
    const extent = { offset: 0, length: total };
    let at = 0;
    const byOffset = new Map<number, Uint8Array>();
    const refs: BlobRef[] = run.parts.map((part) => {
      space.write(at, part);
      byOffset.set(at, part);
      const ref = { extent, offset: at, length: part.length, checksum: xxHash32(part) };
      at += part.length;
      return ref;
    });
    const ref = runRef(run, refs);

    // Parse the stored Bloom directory to compute the exact Bloom byte size independently.
    const fencesBlob = need(run.parts[run.parts.length - 2]);
    const bloomDirBlob = need(run.parts[run.parts.length - 1]);
    const dir = new ByteReader(bloomDirBlob);
    expect(dir.varuint()).toBe(PARTITION_BLOCKS);
    const partCount = dir.varuint();
    expect(partCount).toBeGreaterThanOrEqual(1);
    const bloomBlobs: Uint8Array[] = [];
    let bloomBytes = 0;
    for (let p = 0; p < partCount; p++) {
      const offset = dir.varuint();
      const length = dir.varuint();
      dir.u32();
      const part = need(byOffset.get(offset));
      expect(part.length).toBe(length);
      bloomBlobs.push(part);
      bloomBytes += part.length;
    }
    // 20,000 keys at 10 bits/key ≈ 25,000 B of resident Bloom bitsets.
    expect(bloomBytes).toBeGreaterThan(20_000);

    const exactCharge = RunReader.residentCharge(fencesBlob, bloomBlobs);
    const withoutBlooms = RunReader.residentCharge(fencesBlob, []);
    expect(exactCharge - withoutBlooms).toBe(bloomBytes);

    // 1 byte below the exact charge (still well above fences + block refs alone) must refuse
    // with ParseBudgetError and leak 0 bytes.
    const tooTight = boundedBudget(exactCharge - 1);
    await expect(
      Promise.resolve().then(() => RunReader.open(space, ref, UNCHARGED, tooTight)),
    ).rejects.toBeInstanceOf(ParseBudgetError);
    expect(tooTight.used, "refused open leaks zero bytes").toBe(0);

    // Exact charge succeeds and records the full resident bytes (fences + block refs + Blooms).
    const exact = boundedBudget(exactCharge);
    const reader = await RunReader.open(space, ref, UNCHARGED, exact);
    expect(reader.bytes).toBe(exactCharge);
    expect(exact.used).toBe(exactCharge);

    const out: RunEntry[] = [];
    await reader.lookup(space, makeKey(12_345), out, UNCHARGED);
    expect(out).toEqual([{ rowId: 12_345, tombstone: false }]);
  });

  it("reopens 40 compacted tables at 32 MiB, charges resident RunReaders, and answers point lookups", async () => {
    const TABLES = 40;
    const ROWS = 2_000;
    const CAP = 32 << 20;

    const builder = new Harness("relaxed", "sim", ROWS);
    const buildPath = await builder.open();
    const tableIds: number[] = [];
    const pkIndexIds: number[] = [];
    try {
      await autocommit(buildPath, async (s) => {
        for (let t = 0; t < TABLES; t++) {
          const id = need(
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput(`m4_${String(t)}`, [column("id", INT, false), column("v", INT)]),
              })
            ).id,
          );
          tableIds.push(id);
          const idCol = Array.from({ length: ROWS }, (_, i) => i + 1);
          const vCol = Array.from({ length: ROWS }, (_, i) => (i + 1) * 3 + t);
          await s.table(id).insert(batch(ints(idCol), ints(vCol)), null);
        }
      });
      await buildPath.compact();
      await buildPath.quiesce();
      for (const id of tableIds) {
        const def = need(buildPath.catalog.table(id));
        pkIndexIds.push(need(def.indexes[0]?.id));
      }
    } finally {
      await builder.close();
    }

    // Reopen over the same disk under a 32 MiB governor cap.
    const reopened = new Harness("relaxed", "sim", undefined, builder.disk);
    Object.assign(reopened, { governor: new Governor(CAP) });
    const chargeSpy = vi.spyOn(RunReader, "residentCharge");
    const path = await reopened.open();
    try {
      // Lazy open: RunReaders (and their Bloom filters) are not loaded until probed.
      expect(chargeSpy).toHaveBeenCalledTimes(0);

      const keys = new KeyBatch(UNCHARGED);
      encodeKeyBatch(
        "equality",
        [{ vector: ints([1_234, 999_999]), direction: "asc", nulls: "first" }],
        { length: 2, selection: null },
        keys,
      );
      const snap = path.pin();
      try {
        const out = {
          probes: new Int32Array(4),
          locators: new Float64Array(4),
          count: 0,
        };
        for (let t = 0; t < TABLES; t++) {
          out.count = 0;
          const idx = need(pkIndexIds[t]);
          await snap.index(need(tableIds[t]), idx).probe(keys, out);
          expect(out.count, `table ${String(t)} hit+miss`).toBe(1);
          expect(out.probes[0], `table ${String(t)} matched hit probe 0`).toBe(0);
        }
      } finally {
        snap.release();
        keys.close();
      }

      // Every table's compacted PK run was opened and charged (including its Bloom filter).
      expect(chargeSpy).toHaveBeenCalledTimes(TABLES);
      let chargedRunBytes = 0;
      for (const result of chargeSpy.mock.results) {
        if (result.type === "return") chargedRunBytes += result.value;
      }
      // 40 tables × 2,000 keys × 10 bits/key ≈ 100 KiB+ of Blooms plus fences/block refs.
      expect(chargedRunBytes).toBeGreaterThan(TABLES * 2_500);
      expect(reopened.governor.peakBytes).toBeLessThanOrEqual(CAP);
    } finally {
      chargeSpy.mockRestore();
      await reopened.close();
    }
  }, 60_000);
});
