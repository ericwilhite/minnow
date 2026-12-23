import { describe, expect, it, vi } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import {
  OwnershipLostError,
  StoreQuotaError,
  type DataRange,
  type ScratchSpace,
} from "../storage/contract.js";
import { FileScratch } from "../storage/file-store.js";
import { MemoryFile } from "../storage/memory-store.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import { expectBytes } from "../storage/space-test-support.js";
import { SpillCorruptionError, SpillQuotaError, type SpillPageRef } from "./contract.js";
import { SPILL_BATCH_BYTES, ScratchSpillService } from "./scratch-spill.js";

const fresh = () => new MemoryFile({ bytes: new Uint8Array(0), size: 0, holder: null });

const page = (length: number, seed: number) =>
  Uint8Array.from({ length }, (_, index) => (seed * 31 + index * 7) & 0xff);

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

async function scratchOver(disk = new SimDisk()) {
  const backend = new SimBackend(disk);
  const lease = await backend.acquire();
  const scratch = backend.scratch(lease);
  if (scratch === null) throw new Error("no scratch");
  return { backend, lease, scratch, disk };
}

describe("scratch spill service", () => {
  it("batches pages, serves reads from the batch and from the scratch space, and frees on close", async () => {
    // An in-memory file: the simulated disk copies its whole image on every write.
    const file_ = new MemoryFile({ bytes: new Uint8Array(0), size: 0, holder: null });
    const scratch = new FileScratch(file_, () => undefined, fresh());
    const service = new ScratchSpillService(scratch, { budget: budget(Infinity) });
    const charge = budget(1 << 20);
    const file = await service.create(1, charge);
    expect(charge.used).toBe(SPILL_BATCH_BYTES);
    const refs: SpillPageRef[] = [];
    for (let index = 0; index < 40; index++) refs.push(await file.append(page(20_000, index)));
    // 40 × 20 KB crossed the 256 KiB batch several times; every page reads back.
    for (const [index, ref] of refs.entries())
      expectBytes(await file.read(ref), page(20_000, index), `page ${String(index)}`);
    for (const index of [0, 39]) {
      const ref = refs[index];
      if (ref === undefined) throw new Error("no ref");
      const target = new Uint8Array(ref.length);
      await file.readInto(ref, target);
      expectBytes(target, page(20_000, index));
      structuredClone(null, { transfer: [target.buffer] });
      expect(target.byteLength).toBe(0);
      expectBytes(await file.read(ref), page(20_000, index));
    }
    // Batches are written as consecutive extents: a run reads back sequentially.
    const offsets = refs.map((ref) => ref.offset);
    expect(offsets).toEqual([...offsets].sort((a, b) => a - b));
    expect(file_.getSize()).toBeGreaterThan(0);
    await file.close();
    await file.close();
    expect(charge.used).toBe(0);
    expect(service.bytesInUse).toBe(0);
    const next = await service.create(2, charge);
    expect((await next.append(page(10, 1))).offset).toBe(0);
    await expect(file.append(page(1, 1))).rejects.toThrow(TypeError);
  });

  it("takes a batch once the budget has room, and none after seal", async () => {
    const scratch = new FileScratch(fresh(), () => undefined, fresh());
    const writes = vi.spyOn(scratch, "write");
    const service = new ScratchSpillService(scratch, { budget: budget(Infinity) });
    let limit = 0;
    const charge = {
      used: 0,
      allocate(bytes: number) {
        if (charge.used + bytes > limit) return false;
        charge.used += bytes;
        return true;
      },
      free(bytes: number) {
        charge.used -= bytes;
      },
    };
    const file = await service.create(1, charge);
    const refs = [await file.append(page(1000, 0)), await file.append(page(1000, 1))];
    expect(charge.used).toBe(0);
    const direct = writes.mock.calls.length;
    expect(direct).toBeGreaterThanOrEqual(2);
    // Room for the smallest batch, then for the largest when a page needs it.
    limit = 16 * 1024;
    for (let i = 2; i < 10; i++) refs.push(await file.append(page(1000, i)));
    expect(charge.used).toBe(16 * 1024);
    expect(writes.mock.calls.length).toBe(direct);
    limit = SPILL_BATCH_BYTES + 16 * 1024;
    refs.push(await file.append(page(100_000, 10)));
    expect(charge.used).toBe(SPILL_BATCH_BYTES);
    for (let i = 11; i < 20; i++) refs.push(await file.append(page(1000, i)));
    expect(writes.mock.calls.length).toBe(direct + 1);
    await file.seal?.();
    expect(charge.used).toBe(0);
    refs.push(await file.append(page(1000, 20)));
    expect(charge.used).toBe(0);
    for (const [i, ref] of refs.entries())
      expectBytes(await file.read(ref), page(i === 10 ? 100_000 : 1000, i), `page ${String(i)}`);
    await file.close();
    expect(charge.used).toBe(0);
    expect(service.bytesInUse).toBe(0);
  });

  it("writes each page directly when the budget refuses the batch, and oversized pages alone", async () => {
    const scratch = new FileScratch(
      new MemoryFile({ bytes: new Uint8Array(0), size: 0, holder: null }),
      () => undefined,
      fresh(),
    );
    const service = new ScratchSpillService(scratch, { budget: budget(Infinity) });
    const refused = budget(0);
    const file = await service.create(1, refused);
    const small = await file.append(page(100, 1));
    const big = await file.append(page(SPILL_BATCH_BYTES + 5, 2));
    expect(await file.read(small)).toEqual(page(100, 1));
    expectBytes(await file.read(big), page(SPILL_BATCH_BYTES + 5, 2));
    const batched = await service.create(2, budget(1 << 20));
    const before = await batched.append(page(10, 3));
    const huge = await batched.append(page(SPILL_BATCH_BYTES + 1, 4));
    expect(await batched.read(before)).toEqual(page(10, 3));
    expectBytes(await batched.read(huge), page(SPILL_BATCH_BYTES + 1, 4));
  });

  it("refuses a corrupted page, maps quota to SpillQuotaError, and fences a lost owner", async () => {
    const { backend, scratch, disk } = await scratchOver();
    const service = new ScratchSpillService(scratch, { budget: budget(Infinity) });
    const file = await service.create(1, budget(0));
    const ref = await file.append(page(5000, 1));
    const state = disk.files.get("spill");
    if (state === undefined) throw new Error("no spill file");
    state.current[ref.offset + 10] = (state.current[ref.offset + 10] ?? 0) ^ 0xff;
    await expect(file.read(ref)).rejects.toThrow(SpillCorruptionError);

    const full: ScratchSpace = {
      metadata: () => {
        const meta = scratch.metadata?.();
        if (meta === undefined) throw new Error("metadata missing");
        return meta;
      },
      write: () => Promise.reject(new StoreQuotaError("full")),
      readInto: (offset, target) => scratch.readInto(offset, target),
      release: (ranges: readonly DataRange[]) => scratch.release(ranges),
      truncate: (size) => scratch.truncate(size),
    };
    const quota = await new ScratchSpillService(full, { budget: budget(Infinity) }).create(
      1,
      budget(0),
    );
    await expect(quota.append(page(10, 1))).rejects.toThrow(SpillQuotaError);

    await backend.acquire({ steal: true, timeoutMs: 2_000 });
    await expect(file.append(page(10, 1))).rejects.toThrow(OwnershipLostError);
  });

  it("sweeps everything at startup: the space is empty and old files are dead", async () => {
    const { scratch, disk } = await scratchOver();
    const service = new ScratchSpillService(scratch, { budget: budget(Infinity) });
    const file = await service.create(1, budget(0));
    await file.append(page(9000, 1));
    await service.sweep();
    expect(disk.files.get("spill")?.current.length).toBe(0);
    expect(service.bytesInUse).toBe(0);
    await expect(file.append(page(1, 1))).rejects.toThrow(TypeError);
    await file.close();
    const fresh = await service.create(2, budget(0));
    expect((await fresh.append(page(10, 2))).offset).toBe(0);
  });

  it.each(seedsFor("next-scratch-spill", [0x5b11, 23]))(
    "keeps every page of interleaved files intact (seed %i)",
    async (seed) => {
      const random = mulberry32(seed);
      // A growable in-memory file: the simulated disk copies its whole image on every write.
      const scratch = new FileScratch(
        new MemoryFile({ bytes: new Uint8Array(0), size: 0, holder: null }),
        () => undefined,
        fresh(),
      );
      const service = new ScratchSpillService(scratch, { budget: budget(Infinity) });
      const files = new Map<
        number,
        {
          file: Awaited<ReturnType<ScratchSpillService["create"]>>;
          pages: Array<[SpillPageRef, Uint8Array]>;
        }
      >();
      let next = 1;
      for (let step = 0; step < 300; step++) {
        const roll = random();
        if (files.size === 0 || roll < 0.1) {
          const id = next++;
          files.set(id, {
            file: await service.create(id, budget(random() < 0.5 ? 0 : 1 << 20)),
            pages: [],
          });
          continue;
        }
        const ids = [...files.keys()];
        const id = ids[Math.floor(random() * ids.length)] ?? 0;
        const entry = files.get(id);
        if (entry === undefined) continue;
        if (roll < 0.15) {
          await entry.file.close();
          files.delete(id);
        } else if (roll < 0.7) {
          const bytes = page(1 + Math.floor(random() * 70_000), step);
          entry.pages.push([await entry.file.append(bytes), bytes]);
        } else if (entry.pages.length > 0) {
          const [ref, bytes] = entry.pages[Math.floor(random() * entry.pages.length)] ?? [];
          if (ref !== undefined && bytes !== undefined)
            expectBytes(await entry.file.read(ref), bytes);
        }
      }
      for (const { file, pages } of files.values()) {
        for (const [ref, bytes] of pages) expectBytes(await file.read(ref), bytes);
        await file.close();
      }
      expect(service.bytesInUse).toBe(0);
    },
  );

  it("keeps O(1) bookkeeping per flush: a sequential file is one coalesced run (review B1-p2b 3)", async () => {
    const scratch = new FileScratch(
      new MemoryFile({ bytes: new Uint8Array(0), size: 0, holder: null }),
      () => undefined,
      fresh(),
    );
    const service = new ScratchSpillService(scratch, { budget: budget(Infinity) });
    const charge = budget(1 << 20);
    const file = await service.create(1, charge);
    for (let index = 0; index < 1000; index++)
      await file.append(new Uint8Array(SPILL_BATCH_BYTES / 2));
    expect((file as unknown as { extentRuns: number }).extentRuns).toBe(1);
    expect(service.bytesInUse).toBe(1000 * (SPILL_BATCH_BYTES / 2));
    await file.close();
    expect(charge.used).toBe(0);
  });

  it.each([100 * 1024, 133 * 1024, 70_000])(
    "keeps a sequential file of %i-byte pages one run, unbloated, with no metadata reads",
    async (size) => {
      const data = fresh();
      const backing = new FileScratch(data, () => undefined, fresh());
      const raw = backing.metadata();
      let reads = 0;
      const scratch: ScratchSpace = {
        metadata: () => ({
          read: (index, target) => {
            reads++;
            return raw.read(index, target);
          },
          write: (index, bytes) => raw.write(index, bytes),
          reset: () => raw.reset(),
        }),
        write: (offset, bytes) => backing.write(offset, bytes),
        readInto: (offset, target) => backing.readInto(offset, target),
        release: (ranges) => backing.release(ranges),
        truncate: (bytes) => backing.truncate(bytes),
      };
      const service = new ScratchSpillService(scratch, { budget: budget(Infinity) });
      const charge = budget(1 << 20);
      const file = await service.create(1, charge);
      const count = 200;
      const refs: SpillPageRef[] = [];
      for (let index = 0; index < count; index++) refs.push(await file.append(page(size, index)));
      const logical = count * size;
      // Each batch trimmed at the end of the space lowers the end: the next batch extends the
      // same run instead of leaving a hole behind and starting a new one.
      expect((file as unknown as { extentRuns: number }).extentRuns).toBe(1);
      // Only 4 KiB alignment per batch and the open batch's reservation sit above the payload
      // (a hole per batch used to cost up to 2x).
      expect(service.bytesInUse).toBeLessThan(logical * 1.03 + SPILL_BATCH_BYTES);
      expect(data.getSize()).toBeLessThan(logical * 1.03);
      // One cached ownership page, an empty free list: no scratch metadata page is read back.
      expect(reads).toBe(0);
      for (const index of [0, 1, count / 2, count - 1]) {
        const ref = refs[index];
        if (ref === undefined) throw new Error("no ref");
        expectBytes(await file.read(ref), page(size, index));
      }
      await file.close();
      expect(service.bytesInUse).toBe(0);
      expect(data.getSize()).toBe(0);
      expect(charge.used).toBe(0);
    },
  );

  it("bounds metadata reads per allocation when interleaved files fragment the free list", async () => {
    const backing = new FileScratch(fresh(), () => undefined, fresh());
    const raw = backing.metadata();
    let reads = 0;
    const scratch: ScratchSpace = {
      metadata: () => ({
        read: (index, target) => {
          reads++;
          return raw.read(index, target);
        },
        write: (index, bytes) => raw.write(index, bytes),
        reset: () => raw.reset(),
      }),
      write: (offset, bytes) => backing.write(offset, bytes),
      readInto: (offset, target) => backing.readInto(offset, target),
      release: (ranges) => backing.release(ranges),
      truncate: (bytes) => backing.truncate(bytes),
    };
    const service = new ScratchSpillService(scratch, { budget: budget(Infinity) });
    // Two batched writers interleave: every batch the earlier one trims leaves a small hole that
    // the next, full-size batch cannot use. The free list grows; allocations must not rescan it.
    const a = await service.create(1, budget(1 << 20));
    const b = await service.create(2, budget(1 << 20));
    const rounds = 600;
    const data = page(100 * 1024, 0);
    const perRound: number[] = [];
    for (let round = 0; round < rounds; round++) {
      const before = reads;
      await a.append(data);
      await b.append(data);
      await a.append(data);
      await b.append(data);
      perRound.push(reads - before);
    }
    // Quadratic scanning reads every free-list page per allocation; the bound keeps late rounds
    // as cheap as early ones.
    const early = perRound.slice(10, 60).reduce((sum, n) => sum + n, 0);
    const late = perRound.slice(rounds - 50).reduce((sum, n) => sum + n, 0);
    expect(late).toBeLessThanOrEqual(early + 50);
    await a.close();
    await b.close();
    expect(service.bytesInUse).toBe(0);
  });

  it("clears a non-quota failure once the last file holding extents closes", async () => {
    const data = fresh();
    const backing = new FileScratch(data, () => undefined, fresh());
    const raw = backing.metadata();
    let broken = false;
    const scratch: ScratchSpace = {
      metadata: () => ({
        read: (index, target) => raw.read(index, target),
        write: (index, bytes) =>
          broken
            ? Promise.reject(new Error("transient metadata I/O failure"))
            : raw.write(index, bytes),
        reset: () => raw.reset(),
      }),
      write: (offset, bytes) => backing.write(offset, bytes),
      readInto: (offset, target) => backing.readInto(offset, target),
      release: (ranges) => backing.release(ranges),
      truncate: (bytes) => backing.truncate(bytes),
    };
    const service = new ScratchSpillService(scratch, { budget: budget(Infinity) });
    const first = await service.create(1, budget(0));
    const second = await service.create(2, budget(0));
    await first.append(page(8192, 1));
    await second.append(page(8192, 2));
    broken = true;
    const failure = await first.append(page(8192, 3)).catch((error: unknown) => error);
    expect(failure).toBeInstanceOf(Error);
    broken = false;
    // Poisoned while any file still holds extents: a fresh error naming the original as cause.
    const refused = await service.create(3, budget(0)).catch((error: unknown) => error);
    expect(refused).toBeInstanceOf(Error);
    expect(refused).not.toBe(failure);
    expect((refused as Error).cause).toBe(failure);
    await first.close().catch(() => undefined);
    await expect(service.create(4, budget(0))).rejects.toThrow(/failed earlier/);
    // The last file holding extents closes: the space is discarded and spilling works again.
    await second.close();
    expect(data.getSize()).toBe(0);
    const next = await service.create(5, budget(1 << 20));
    const refs: SpillPageRef[] = [];
    for (let index = 0; index < 8; index++) refs.push(await next.append(page(90_000, index)));
    for (const [index, ref] of refs.entries())
      expectBytes(await next.read(ref), page(90_000, index));
    const other = await service.create(6, budget(0));
    expect((await other.append(page(10, 1))).offset).toBeGreaterThan(0);
    await other.close();
    await next.close();
    expect(service.bytesInUse).toBe(0);
  });

  it("shares one cleanup between concurrent close calls (review B1-p2b 4)", async () => {
    let unblock!: () => void;
    const gate = new Promise<void>((resolve) => (unblock = resolve));
    const backing = new FileScratch(
      new MemoryFile({ bytes: new Uint8Array(0), size: 0, holder: null }),
      () => undefined,
      fresh(),
    );
    const slow: ScratchSpace = {
      metadata: () => backing.metadata(),
      write: async (offset, bytes) => {
        await gate;
        await backing.write(offset, bytes);
      },
      readInto: (offset, target) => backing.readInto(offset, target),
      release: (ranges) => backing.release(ranges),
      truncate: (size) => backing.truncate(size),
    };
    const service = new ScratchSpillService(slow, { budget: budget(Infinity) });
    const charge = budget(1 << 20);
    const file = await service.create(2, charge);
    const appending = file.append(page(SPILL_BATCH_BYTES + 1, 1));
    await new Promise((resolve) => setTimeout(resolve, 0));
    let settled = 0;
    const first = file.close().then(() => (settled += 1));
    const second = file.close().then(() => (settled += 1));
    await new Promise((resolve) => setTimeout(resolve, 5));
    expect(settled).toBe(0);
    unblock();
    await appending;
    await Promise.all([first, second]);
    expect(settled).toBe(2);
    expect(charge.used).toBe(0);
    expect(service.bytesInUse).toBe(0);
  });

  it("recovers cleanly after a non-quota failure inside release() instead of wedging permanently", async () => {
    const data = fresh();
    const backing = new FileScratch(data, () => undefined, fresh());
    const raw = backing.metadata();
    let failRelease = true;
    const scratch: ScratchSpace = {
      metadata: () => ({
        read: (index, target) => raw.read(index, target),
        write: (index, bytes) => raw.write(index, bytes),
        reset: () => raw.reset(),
      }),
      write: (offset, bytes) => backing.write(offset, bytes),
      readInto: (offset, target) => backing.readInto(offset, target),
      release: (ranges) =>
        failRelease
          ? Promise.reject(new Error("transient release failure"))
          : backing.release(ranges),
      truncate: (bytes) => backing.truncate(bytes),
    };
    const service = new ScratchSpillService(scratch, { budget: budget(Infinity) });
    const first = await service.create(1, budget(0));
    await first.append(page(8192, 1));
    // Sole open file closes while release() hits a non-quota error: atomic recovery inside #queue
    // resets the space immediately so subsequent create() succeeds without wedging.
    await first.close();
    expect(data.getSize()).toBe(0);
    failRelease = false;

    const next = await service.create(2, budget(1 << 20));
    const ref = await next.append(page(12_000, 7));
    expectBytes(await next.read(ref), page(12_000, 7));
    await next.close();
    expect(service.bytesInUse).toBe(0);
  });

  it("preserves reset errors on transient #recover() failure and recovers on subsequent create()", async () => {
    const data = fresh();
    const backing = new FileScratch(data, () => undefined, fresh());
    const raw = backing.metadata();
    let failWrite = false;
    let failTruncate = false;
    const scratch: ScratchSpace = {
      metadata: () => ({
        read: (index, target) => raw.read(index, target),
        write: (index, bytes) =>
          failWrite
            ? Promise.reject(new Error("initial metadata write failure"))
            : raw.write(index, bytes),
        reset: () => raw.reset(),
      }),
      write: (offset, bytes) => backing.write(offset, bytes),
      readInto: (offset, target) => backing.readInto(offset, target),
      release: (ranges) => backing.release(ranges),
      truncate: (bytes) =>
        failTruncate
          ? Promise.reject(new Error("transient truncate reset failure"))
          : backing.truncate(bytes),
    };
    const service = new ScratchSpillService(scratch, { budget: budget(Infinity) });
    const file = await service.create(1, budget(0));
    await file.append(page(8192, 1));
    // Poison the service during append, then fail truncate(0) during close()'s #recover().
    failWrite = true;
    await expect(file.append(page(8192, 2))).rejects.toThrow("initial metadata write failure");
    failWrite = false;
    failTruncate = true;
    const closeErr = await file.close().catch((err: unknown) => err);
    expect(closeErr).toBeInstanceOf(Error);
    expect((closeErr as Error).message).toContain("transient truncate reset failure");
    expect((closeErr as Error).cause).toBeInstanceOf(Error);
    expect(((closeErr as Error).cause as Error).message).toContain(
      "transient truncate reset failure",
    );

    // While truncate is still failing, create() retries recovery and surfaces the reset failure.
    await expect(service.create(2, budget(0))).rejects.toThrow("transient truncate reset failure");

    // Once the transient clears, create() recovers the space cleanly and spilling resumes.
    failTruncate = false;
    const recovered = await service.create(3, budget(1 << 20));
    const ref = await recovered.append(page(16_384, 9));
    expectBytes(await recovered.read(ref), page(16_384, 9));
    await recovered.close();
    expect(data.getSize()).toBe(0);
    expect(service.bytesInUse).toBe(0);
  });
});
