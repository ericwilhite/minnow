import { describe, expect, it } from "vitest";
import {
  OwnershipLostError,
  StoreQuotaError,
  type DataRange,
  type ScratchMetadata,
  type ScratchSpace,
} from "../storage/contract.js";
import { FileScratch } from "../storage/file-store.js";
import { MemoryFile } from "../storage/memory-store.js";
import { expectBytes } from "../storage/space-test-support.js";
import { SpillQuotaError, type SpillPageRef } from "./contract.js";
import { SPILL_BATCH_BYTES, ScratchSpillService } from "./scratch-spill.js";

const freshFile = () => new MemoryFile({ bytes: new Uint8Array(0), size: 0, holder: null });

const page = (length: number, seed: number) =>
  Uint8Array.from({ length }, (_, index) => (seed * 37 + index * 13) & 0xff);

function budget(limit: number) {
  const state = {
    used: 0,
    allocate(bytes: number) {
      if (state.used + bytes > limit) return false;
      state.used += bytes;
      return true;
    },
    free(bytes: number) {
      state.used -= bytes;
    },
  };
  return state;
}

describe("ScratchSpillService quota recovery", () => {
  it("recovers cleanly after payload StoreQuotaError, reclaims space, and serves subsequent spills", async () => {
    const dataFile = freshFile();
    const metaFile = freshFile();
    const backing = new FileScratch(dataFile, () => undefined, metaFile);
    let quotaBytes = 64 * 1024;
    const space: ScratchSpace = {
      metadata: () => backing.metadata(),
      async write(offset, bytes) {
        if (offset + bytes.length > quotaBytes)
          throw new StoreQuotaError("Simulated scratch payload quota exceeded");
        await backing.write(offset, bytes);
      },
      readInto: (offset, target) => backing.readInto(offset, target),
      release: (ranges) => backing.release(ranges),
      truncate: (size) => backing.truncate(size),
    };
    const service = new ScratchSpillService(space, { budget: budget(Infinity) });
    const q1Budget = budget(1 << 20);
    const heavy = await service.create(1, q1Budget);
    // Write unbatched oversized or multiple pages until payload quota trips.
    const smallBudget = budget(0);
    const heavyDirect = await service.create(2, smallBudget);
    const p1 = await heavyDirect.append(page(32 * 1024, 1));
    expectBytes(await heavyDirect.read(p1), page(32 * 1024, 1));
    await expect(heavyDirect.append(page(48 * 1024, 2))).rejects.toThrow(SpillQuotaError);
    // Close both files: space and budgets must be completely reclaimed.
    await heavyDirect.close();
    await heavy.close();
    expect(q1Budget.used).toBe(0);
    expect(smallBudget.used).toBe(0);
    expect(service.bytesInUse).toBe(0);
    expect(dataFile.getSize()).toBe(0);

    // Subsequent spilling query must succeed immediately without requiring restart or sweep.
    const q3Budget = budget(1 << 20);
    const next = await service.create(3, q3Budget);
    const ref = await next.append(page(24 * 1024, 3));
    expectBytes(await next.read(ref), page(24 * 1024, 3));
    await next.close();
    expect(q3Budget.used).toBe(0);
    expect(service.bytesInUse).toBe(0);
    // Raising quota also lets larger batched spills succeed cleanly.
    quotaBytes = 2 << 20;
    const big = await service.create(4, q3Budget);
    const refs: SpillPageRef[] = [];
    for (let i = 0; i < 16; i++) refs.push(await big.append(page(30_000, i + 10)));
    for (const [i, r] of refs.entries()) expectBytes(await big.read(r), page(30_000, i + 10));
    await big.close();
    expect(service.bytesInUse).toBe(0);
  });

  it("does not poison ScratchSpillService.#failure when allocator metadata hits StoreQuotaError", async () => {
    const dataFile = freshFile();
    const metaFile = freshFile();
    const backing = new FileScratch(dataFile, () => undefined, metaFile);
    const rawMeta = backing.metadata();
    let failMetaWrites = false;
    const meta: ScratchMetadata = {
      read: (pageIndex, target) => rawMeta.read(pageIndex, target),
      async write(pageIndex, bytes) {
        if (failMetaWrites) throw new StoreQuotaError("Simulated scratch metadata quota exceeded");
        await rawMeta.write(pageIndex, bytes);
      },
      reset: () => rawMeta.reset(),
    };
    const space: ScratchSpace = {
      metadata: () => meta,
      write: (offset, bytes) => backing.write(offset, bytes),
      readInto: (offset, target) => backing.readInto(offset, target),
      release: (ranges) => backing.release(ranges),
      truncate: (size) => backing.truncate(size),
    };
    const service = new ScratchSpillService(space, { budget: budget(Infinity) });

    // Interleave two files so metadata pages are dirtied and flushed across switches.
    const f1 = await service.create(1, budget(0));
    const f2 = await service.create(2, budget(0));
    const r1 = await f1.append(page(8192, 1));
    await f2.append(page(8192, 2));

    // Trip StoreQuotaError on allocator metadata writes while allocating a new extent on f2.
    failMetaWrites = true;
    await expect(f2.append(page(8192, 3))).rejects.toThrow(SpillQuotaError);

    // Even with metadata writes failing, closing both files reclaims the whole scratch space
    // without poisoning the service.
    await f2.close();
    // f1's already-written page must still be intact and readable.
    expectBytes(await f1.read(r1), page(8192, 1));
    await f1.close();
    expect(service.bytesInUse).toBe(0);
    expect(dataFile.getSize()).toBe(0);

    // Once quota pressure clears, new spilling queries succeed cleanly without sweep/restart.
    failMetaWrites = false;
    const f3 = await service.create(3, budget(1 << 20));
    const refs: SpillPageRef[] = [];
    for (let i = 0; i < 10; i++) refs.push(await f3.append(page(40_000, i + 20)));
    for (const [i, ref] of refs.entries()) expectBytes(await f3.read(ref), page(40_000, i + 20));
    await f3.close();
    expect(service.bytesInUse).toBe(0);
  });

  it("closes a file whose space cannot be reset on a full disk, and resets it at a later close", async () => {
    const dataFile = freshFile();
    const backing = new FileScratch(dataFile, () => undefined, freshFile());
    let full = false;
    const refuse = () => {
      if (full) throw new StoreQuotaError("Simulated full disk");
    };
    const space: ScratchSpace = {
      metadata: () => backing.metadata(),
      async write(offset, bytes) {
        refuse();
        await backing.write(offset, bytes);
      },
      async readInto(offset, target) {
        refuse(); // IndexedDB stores what is queued before it reads.
        await backing.readInto(offset, target);
      },
      async release(ranges) {
        refuse();
        await backing.release(ranges);
      },
      async truncate(size) {
        refuse();
        await backing.truncate(size);
      },
    };
    const service = new ScratchSpillService(space, { budget: budget(Infinity) });
    const file = await service.create(1, budget(0));
    const ref = await file.append(page(8192, 1));
    full = true;
    await expect(file.read(ref), "a read names the full disk too").rejects.toThrow(SpillQuotaError);
    // The statement may have ended well: its answer is not lost to the cleanup.
    await file.close();
    full = false;
    const next = await service.create(2, budget(0));
    const other = await next.append(page(8192, 2));
    expectBytes(await next.read(other), page(8192, 2));
    await next.close();
    expect(service.bytesInUse).toBe(0);
    expect(dataFile.getSize(), "the space of the first file came back too").toBe(0);
  });

  it("repairs chain tail when StoreQuotaError hits during a metadata page split (>254 runs)", async () => {
    const dataFile = freshFile();
    const metaFile = freshFile();
    const backing = new FileScratch(dataFile, () => undefined, metaFile);
    const rawMeta = backing.metadata();
    let metaWriteQuota = Infinity;
    let metaWrites = 0;
    const meta: ScratchMetadata = {
      read: (pageIndex, target) => rawMeta.read(pageIndex, target),
      async write(pageIndex, bytes) {
        if (metaWrites >= metaWriteQuota)
          throw new StoreQuotaError("Simulated metadata page-split quota exceeded");
        metaWrites++;
        await rawMeta.write(pageIndex, bytes);
      },
      reset: () => rawMeta.reset(),
    };
    const space: ScratchSpace = {
      metadata: () => meta,
      write: (offset, bytes) => backing.write(offset, bytes),
      readInto: (offset, target) => backing.readInto(offset, target),
      release: (ranges) => backing.release(ranges),
      truncate: (size) => backing.truncate(size),
    };
    const service = new ScratchSpillService(space, { budget: budget(Infinity) });
    // Interleave fA and fB so fA gets non-contiguous runs and fills its first metadata page (254 pairs).
    const fA = await service.create(1, budget(0));
    const fB = await service.create(2, budget(0));
    const aRefs: SpillPageRef[] = [];
    const bRefs: SpillPageRef[] = [];
    for (let i = 0; i < 254; i++) {
      aRefs.push(await fA.append(page(4096, i)));
      bRefs.push(await fB.append(page(4096, 1000 + i)));
    }
    // The 255th non-contiguous run on fA will trigger a page split inside ScratchRanges.append().
    // Allow the pre-append flush to succeed, then fail the #initialize flush inside append().
    metaWriteQuota = metaWrites + 1;
    await expect(fA.append(page(4096, 9999))).rejects.toThrow(SpillQuotaError);

    // Restore quota: both files' existing pages must remain readable and close cleanly with zero corruption.
    metaWriteQuota = Infinity;
    for (const idx of [0, 127, 253]) {
      const aRef = aRefs[idx];
      const bRef = bRefs[idx];
      if (aRef === undefined || bRef === undefined) throw new Error("Missing spill ref");
      expectBytes(await fA.read(aRef), page(4096, idx));
      expectBytes(await fB.read(bRef), page(4096, 1000 + idx));
    }
    await fA.close();
    await fB.close();
    expect(service.bytesInUse).toBe(0);
    expect(dataFile.getSize()).toBe(0);

    // Service remains completely usable afterwards.
    const fC = await service.create(3, budget(SPILL_BATCH_BYTES));
    const refC = await fC.append(page(16_384, 42));
    expectBytes(await fC.read(refC), page(16_384, 42));
    await fC.close();
    expect(service.bytesInUse).toBe(0);
  });

  it("still poisons #failure on non-quota fatal errors like OwnershipLostError until sweep()", async () => {
    const backing = new FileScratch(freshFile(), () => undefined, freshFile());
    const rawMeta = backing.metadata();
    let lost = false;
    const meta: ScratchMetadata = {
      read: (p, t) => rawMeta.read(p, t),
      async write(p, b) {
        if (lost) throw new OwnershipLostError(1);
        await rawMeta.write(p, b);
      },
      reset: () => rawMeta.reset(),
    };
    const space: ScratchSpace = {
      metadata: () => meta,
      write: (o, b) => backing.write(o, b),
      readInto: (o, t) => backing.readInto(o, t),
      release: (r: readonly DataRange[]) => backing.release(r),
      truncate: (s) => backing.truncate(s),
    };
    const service = new ScratchSpillService(space, { budget: budget(Infinity) });
    const f1 = await service.create(1, budget(0));
    await f1.append(page(4096, 1));
    const f2 = await service.create(2, budget(0));
    lost = true;
    await expect(f2.append(page(4096, 2))).rejects.toThrow(OwnershipLostError);
    // Subsequent create() must still observe the poisoned fatal error.
    await expect(service.create(3, budget(0))).rejects.toThrow(OwnershipLostError);
    lost = false;
    await service.sweep();
    const f4 = await service.create(4, budget(0));
    const ref = await f4.append(page(4096, 4));
    expectBytes(await f4.read(ref), page(4096, 4));
    await f4.close();
  });
});
