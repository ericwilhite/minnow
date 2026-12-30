/**
 * Allocator pages kept in memory (scratch-pages.ts). Law: they change how often the metadata file
 * is written and nothing else. spill/contract.ts: a page reads back as it was appended until its
 * file closes, whatever other files do; a full disk refuses the append with `SpillQuotaError` and
 * loses nothing already acknowledged; closed files give all their space back.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach, SCRATCH_PAGES_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { StoreQuotaError, type ScratchMetadata } from "../storage/contract.js";
import { FileScratch } from "../storage/file-store.js";
import { MemoryFile } from "../storage/memory-store.js";
import { SpillQuotaError, type SpillFile, type SpillPageRef } from "./contract.js";
import { ScratchPages } from "./scratch-pages.js";
import { ScratchSpillService } from "./scratch-spill.js";

const reach = createReach("scratch pages", SCRATCH_PAGES_REACH);
afterAll(() => reach.assertReached());
const fresh = () => new MemoryFile({ bytes: new Uint8Array(0), size: 0, holder: null });
const unbounded = { allocate: () => true, free: () => undefined };
/** Refuses the write batch, so every append allocates an extent of its own. */
const direct = { allocate: () => false, free: () => undefined };

/** A metadata backing that counts writes and, while `full`, refuses them. */
class CountedMetadata implements ScratchMetadata {
  reads = 0;
  writes = 0;
  refused = 0;
  full = false;
  constructor(readonly raw: ScratchMetadata) {}
  read(page: number, target: Uint8Array): Promise<void> {
    this.reads++;
    return this.raw.read(page, target);
  }
  write(page: number, bytes: Uint8Array): Promise<void> {
    if (this.full) {
      this.refused++;
      return Promise.reject(new StoreQuotaError("full"));
    }
    this.writes++;
    return this.raw.write(page, bytes);
  }
  reset(): Promise<void> {
    return this.raw.reset();
  }
}

interface Step {
  readonly kind: "append" | "read" | "close" | "full" | "free";
  readonly file: number;
  readonly size: number;
}
const step: fc.Arbitrary<Step> = fc.record({
  kind: fc.constantFrom("append", "append", "append", "append", "read", "close", "full", "free"),
  file: fc.nat(5),
  size: fc.integer({ min: 1, max: 9000 }),
});

/** Runs the steps on six files; returns the metadata I/O. */
async function run(steps: readonly Step[], metadataPages: number, faults: boolean) {
  const data = new FileScratch(fresh(), () => undefined, fresh()),
    metadata = new CountedMetadata(data.metadata()),
    service = new ScratchSpillService(
      {
        metadata: () => metadata,
        write: (offset, bytes) => data.write(offset, bytes),
        readInto: (offset, target) => data.readInto(offset, target),
        release: (ranges) => data.release(ranges),
        truncate: (size) => data.truncate(size),
      },
      { budget: unbounded, metadataPages },
    );
  const files = new Map<number, { file: SpillFile; pages: Array<[SpillPageRef, number]> }>();
  let refusals = 0,
    stamp = 0;
  const check = async (file: SpillFile, [ref, value]: [SpillPageRef, number]) => {
    const page = await file.read(ref);
    expect(page.every((byte) => byte === value)).toBe(true);
  };
  for (const { kind, file: id, size } of steps) {
    if (kind === "full" || kind === "free") {
      metadata.full = faults && kind === "full";
      continue;
    }
    const open = files.get(id);
    if (kind === "append") {
      const entry = open ?? { file: await service.create(id, direct), pages: [] };
      files.set(id, entry);
      const value = stamp++ % 256;
      try {
        entry.pages.push([await entry.file.append(new Uint8Array(size).fill(value)), value]);
        if (refusals > 0 && !metadata.full) reach.reach("service usable after a refusal");
      } catch (error) {
        expect(error).toBeInstanceOf(SpillQuotaError);
        expect(metadata.full).toBe(true);
        refusals++;
        reach.reach("append refused by quota");
      }
    } else if (open !== undefined && kind === "read") {
      for (const page of open.pages) await check(open.file, page);
    } else if (open !== undefined) {
      await open.file.close();
      files.delete(id);
    }
  }
  // Whatever was refused, every acknowledged page is still what was appended.
  for (const { file, pages } of files.values()) for (const page of pages) await check(file, page);
  metadata.full = false;
  for (const { file } of files.values()) await file.close();
  expect(service.bytesInUse).toBe(0);
  await service.close();
  return metadata;
}

it.each(seedsFor("scratch-pages", [0x5c70, 0x5c71]))(
  "keeps every acknowledged page through evictions and a full disk (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(step, { minLength: 40, maxLength: 160 }),
        fc.constantFrom(1, 2, 4, 16),
        async (steps, pages) => {
          reach.beginHistory();
          const faulty = await run(steps, pages, true);
          if (faulty.refused > 0) reach.reach("eviction refused by quota");
          const kept = await run(steps, pages, false),
            direct = await run(steps, 0, false);
          expect(kept.writes).toBeLessThanOrEqual(direct.writes);
          expect(kept.reads).toBeLessThanOrEqual(direct.reads);
          if (kept.reads < direct.reads) reach.reach("page read from memory");
          if (kept.reads > 0) reach.reach("page read back after eviction");
          if (direct.writes > 0 && kept.writes === 0) reach.reach("no metadata written");
        },
      ),
      { seed, numRuns: 40 },
    );
  },
);

it("keeps the page that could not be written back, and the new page out", async () => {
  const written = new Map<number, number>();
  let full = false;
  const pages = new ScratchPages(
    {
      read: (page, target) => {
        target.fill(written.get(page) ?? 0);
        return Promise.resolve();
      },
      write: (page, bytes) => {
        if (full) return Promise.reject(new StoreQuotaError("full"));
        written.set(page, bytes[0] ?? 0);
        return Promise.resolve();
      },
      reset: () => {
        written.clear();
        return Promise.resolve();
      },
    },
    2,
    8,
  );
  const page = (value: number) => new Uint8Array(8).fill(value);
  const read = async (at: number) => {
    const target = page(0);
    await pages.read(at, target);
    return target[0];
  };
  await pages.write(1, page(11));
  await pages.write(2, page(22));
  expect(written.size).toBe(0);
  full = true;
  await expect(pages.write(3, page(33))).rejects.toBeInstanceOf(StoreQuotaError);
  expect([await read(1), await read(2)]).toEqual([11, 22]);
  full = false;
  await pages.write(3, page(33));
  // The least recently used page left, and reads back from the disk.
  expect([...written]).toEqual([[1, 11]]);
  expect([await read(1), await read(2), await read(3)]).toEqual([11, 22, 33]);
  await pages.reset();
  expect(await read(2)).toBe(0);
});
