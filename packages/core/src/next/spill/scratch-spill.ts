/**
 * Shared scratch allocator. Ownership and coalesced free ranges live in checksummed scratch
 * pages, with one cached page, two I/O frames and sixteen pooled release descriptors. The owner
 * admits SCRATCH_CONTROL_BYTES before construction; this fixed workspace remains charged until
 * all file I/O and releases settle. Metadata growth never asks an operator for more memory.
 * Optional batching (256 KiB, stepping down to 64 KiB / 16 KiB under tight budgets; refusal
 * selects direct writes) uses the operator's budget. A batched file defers its first scratch
 * extent allocation until the batch overflows, so small spills read back from the already-charged
 * batch and close with zero scratch or metadata I/O. File handles retain scalar chain coordinates,
 * never a resident extent list or per-page batch map.
 * Allocator operations are serialized, with no admission wait while holding that serialization.
 * Released ranges become reusable only after the native release succeeds. Nothing is recovered:
 * startup sweep discards payload and private allocator pages under the owner's fence.
 */
import { MinnowError } from "../../minnow-error.js";
import { xxHash32 } from "../hash/xxhash32.js";
import {
  DATA_ALIGN,
  StoreCorruptionError,
  StoreQuotaError,
  type DataRange,
  type ScratchSpace,
} from "../storage/contract.js";
import type { ByteBudget, CacheMemory } from "../storage/extents.js";
import { RangeChain, ScratchRanges, SCRATCH_RELEASE_BATCH } from "./scratch-ranges.js";
import {
  SPILL_BATCH_BYTES,
  SpillCorruptionError,
  SpillQuotaError,
  type SpillFile,
  type SpillPageRef,
  type SpillService,
} from "./contract.js";

export { SPILL_BATCH_BYTES };
/** Stepped fallback batch sizes when a tight or bounded budget refuses 256 KiB. */
const SPILL_BATCH_FALLBACKS = [SPILL_BATCH_BYTES, 64 * 1024, 16 * 1024] as const;

function spillError(error: unknown): Error {
  return error instanceof StoreQuotaError
    ? new SpillQuotaError(error.message)
    : error instanceof Error
      ? error
      : new Error(String(error));
}

/**
 * The error a caller sees while the service is poisoned: a fresh one, so its stack names the
 * operation that ran into the poison, with the stored failure as `cause`. Corruption keeps its
 * class (and so its code). Any other Minnow error (OwnershipLostError fences the owner) is
 * rethrown as it is, because callers dispatch on its identity.
 */
function poisonedError(failure: Error): Error {
  const message = `The spill space failed earlier and is unusable until its files close: ${failure.message}`;
  if (failure instanceof SpillCorruptionError)
    return Object.assign(new SpillCorruptionError(message), { cause: failure });
  if (failure instanceof StoreCorruptionError)
    return Object.assign(new StoreCorruptionError(message), { cause: failure });
  if (failure instanceof MinnowError) return failure;
  return new Error(message, { cause: failure });
}

function isQuotaError(error: unknown): boolean {
  return error instanceof StoreQuotaError || error instanceof SpillQuotaError;
}

export class ScratchSpillService implements SpillService {
  readonly #scratch: ScratchSpace;
  readonly #ranges: ScratchRanges;
  readonly #pool: Array<{ offset: number; length: number }>;
  readonly #release: DataRange[];
  #first: ScratchSpillFile | null = null;
  #generation = 0;
  #identity = 0;
  #end = 0;
  #queue: Promise<unknown> = Promise.resolve();
  #failure: Error | null = null;
  #leakedOnQuota = false;
  #closing: Promise<void> | null = null;
  #sweeping = false;

  constructor(
    scratch: ScratchSpace,
    options: {
      readonly budget: ByteBudget;
      readonly memory?: CacheMemory;
      /** Allocator pages kept in memory, charged to `budget` (default 0). */
      readonly metadataPages?: number;
    },
  ) {
    this.#scratch = scratch;
    this.#ranges = new ScratchRanges(
      () => {
        const metadata = scratch.metadata?.();
        if (metadata === undefined)
          throw new TypeError("Scratch allocator needs a metadata backing");
        return metadata;
      },
      options.budget,
      options.metadataPages,
    );
    this.#pool = Array.from({ length: SCRATCH_RELEASE_BATCH }, () => ({ offset: 0, length: 0 }));
    this.#release = [];
    try {
      if (options.memory !== undefined) scratch.chargeTo?.(options.memory);
    } catch (error) {
      this.#ranges.close();
      throw error;
    }
  }

  get residentExtentEntries(): number {
    return this.#ranges.residentEntries + this.#pool.length + this.#release.length;
  }
  get bytesInUse(): number {
    let bytes = 0;
    for (let file = this.#first; file !== null; file = file.next) bytes += file.extentBytes;
    return bytes;
  }

  #isUnavailable(): boolean {
    return this.#closing !== null || this.#sweeping;
  }

  async create(queryId: number, budget: ByteBudget): Promise<SpillFile> {
    if (this.#isUnavailable()) throw new TypeError("The spill service is closed or sweeping");
    if (this.#failure !== null) {
      if (this.#hasOtherAllocatedFiles(null)) throw poisonedError(this.#failure);
      await this.#recover();
      if (this.#isUnavailable()) throw new TypeError("The spill service is closed or sweeping");
    }
    const file = new ScratchSpillFile(this, queryId, budget, this.#generation, ++this.#identity);
    file.next = this.#first;
    if (this.#first !== null) this.#first.previous = file;
    this.#first = file;
    return file;
  }

  #unlink(file: ScratchSpillFile): void {
    if (file.previous !== null) file.previous.next = file.next;
    else this.#first = file.next;
    if (file.next !== null) file.next.previous = file.previous;
    file.previous = null;
    file.next = null;
  }

  #serial<T>(work: () => Promise<T>): Promise<T> {
    const run = this.#queue.then(async () => {
      if (this.#failure !== null) throw poisonedError(this.#failure);
      try {
        return await work();
      } catch (error) {
        const mapped = spillError(error);
        // A quota refusal fails only the current query's spill; keep the shared spill service
        // healthy so the query's close() can reclaim its extents and subsequent spilling queries
        // continue to work.
        if (mapped instanceof SpillQuotaError) throw mapped;
        this.#failure = mapped;
        throw this.#failure;
      }
    });
    this.#queue = run.catch(() => undefined);
    return run;
  }

  async #drain(): Promise<void> {
    while (this.#first !== null) await this.#first.close().catch(() => undefined);
    await this.#queue;
  }

  async sweep(): Promise<void> {
    if (this.#closing !== null || this.#sweeping)
      throw new TypeError("The spill service is closed or sweeping");
    this.#sweeping = true;
    try {
      // Keep the workspace and batches charged until all previously started I/O has settled.
      await this.#drain();
      this.#generation++;
      await this.#scratch.truncate(0);
      await this.#ranges.reset();
      await this.#scratch.dispose?.();
      this.#end = 0;
      this.#failure = null;
      this.#leakedOnQuota = false;
    } finally {
      this.#sweeping = false;
    }
  }

  close(): Promise<void> {
    this.#closing ??= this.#close();
    return this.#closing;
  }
  async #close(): Promise<void> {
    try {
      await this.#drain();
      await this.#scratch.dispose?.();
    } finally {
      this.#generation++;
      this.#pool.length = 0;
      this.#release.length = 0;
      this.#ranges.close();
    }
  }
  get generation(): number {
    return this.#generation;
  }

  allocate(bytes: number, chain: RangeChain, minOffset = 0): Promise<DataRange> {
    const size = Math.ceil(bytes / DATA_ALIGN) * DATA_ALIGN;
    if (!Number.isSafeInteger(size) || size <= 0)
      return Promise.reject(new RangeError("Invalid spill allocation"));
    return this.#serial(async () => {
      // Persist any dirty metadata page before mutating free/file chains so a quota error leaves
      // all existing chains intact.
      await this.#ranges.flush();
      const after = chain.lastOffset + chain.lastLength;
      let offset: number | null = null;
      let fromFree = false;
      let prevEnd = this.#end;
      const prevTail = chain.tail;
      const prevCount = chain.count;
      const prevLastOffset = chain.lastOffset;
      const prevLastLength = chain.lastLength;
      try {
        // A free run that ends the space is not space to search: give it back to `#end` so this
        // chain can extend contiguously (a quota-interrupted release can leave one behind).
        if (chain.tail !== 0 && after < this.#end)
          this.#end = prevEnd = await this.#ranges.dropTail(this.#end);
        offset = chain.tail === 0 ? null : await this.#ranges.take(size, after);
        fromFree = offset !== null;
        if (offset === null && chain.tail !== 0 && after === this.#end) offset = this.#end;
        // When a file flushed a deferred batch 0 to a non-zero disk offset, keep later extents at
        // or above `minOffset` so they can never alias batch 0's `[0, minOffset)` logical offsets,
        // while still reusing any free hole at or above `minOffset`.
        if (offset === null) {
          offset = await this.#ranges.take(size, null, minOffset);
          fromFree = offset !== null;
        }
        offset ??= this.#end;
        // Persist any free-list mutation before modifying the file's ownership chain.
        await this.#ranges.flush();
        await this.#ranges.append(chain, offset, size);
      } catch (error) {
        if (isQuotaError(error)) {
          // Repair any partial link written to the cached tail page before #initialize failed.
          if (prevTail === 0) {
            chain.head = 0;
            chain.tail = 0;
            chain.count = 0;
            chain.lastOffset = 0;
            chain.lastLength = 0;
          } else if (chain.tail === prevTail && this.#ranges.next !== 0) {
            this.#ranges.next = 0;
            chain.count = prevCount;
            chain.lastOffset = prevLastOffset;
            chain.lastLength = prevLastLength;
          }
          if (fromFree && offset !== null) {
            try {
              await this.#ranges.add(offset, size);
            } catch (rollbackError) {
              if (!isQuotaError(rollbackError)) throw rollbackError;
              this.#leakedOnQuota = true;
            }
          } else if (offset === null) {
            // Quota hit inside take() (e.g. #remove -> recycle or dirty-page flush): mark leaked
            // so closing the last spill file resets the free space cleanly.
            this.#leakedOnQuota = true;
          }
          this.#end = prevEnd;
          throw spillError(error);
        }
        throw error;
      }
      this.#end = Math.max(prevEnd, offset + size);
      return { offset, length: size };
    });
  }

  async write(offset: number, bytes: Uint8Array): Promise<void> {
    try {
      await this.#scratch.write(offset, bytes);
    } catch (error) {
      throw spillError(error);
    }
  }
  async readInto(offset: number, target: Uint8Array): Promise<void> {
    try {
      await this.#scratch.readInto(offset, target);
    } catch (error) {
      throw spillError(error);
    }
  }

  trim(extent: DataRange, used: number, chain: RangeChain): Promise<number> {
    return this.#serial(async () => {
      const freed = extent.length - Math.ceil(used / DATA_ALIGN) * DATA_ALIGN;
      if (freed > 0) {
        await this.#ranges.flush();
        await this.#ranges.trim(chain, freed);
        if (extent.offset + extent.length === this.#end) {
          // The extent ends the space: lower the end instead of leaving a hole there. The chain's
          // next extent then starts exactly at its end and coalesces into the same run, so a
          // sequential file stays one run whatever its page sizes, and the free list stays empty.
          this.#end -= freed;
          return freed;
        }
        try {
          await this.#ranges.add(extent.offset + extent.length - freed, freed);
        } catch (error) {
          if (isQuotaError(error)) {
            this.#leakedOnQuota = true;
            throw spillError(error);
          }
          throw error;
        }
      }
      return freed;
    });
  }

  /**
   * Discards the whole space and clears the poison, in queue order so no allocation interleaves.
   * Only succeeds when no open file holds extents. A reset that fails keeps `#failure` set so
   * later calls can retry recovery once the fault clears, while surfacing the reset error cleanly
   * instead of discarding it.
   */
  #recover(): Promise<void> {
    const run = this.#queue.then(() => this.#recoverLocked(null));
    this.#queue = run.catch(() => undefined);
    return run;
  }

  async #recoverLocked(exclude: ScratchSpillFile | null): Promise<void> {
    const failure = this.#failure;
    if (failure === null) return;
    if (this.#hasOtherAllocatedFiles(exclude)) throw poisonedError(failure);
    try {
      await this.#scratch.truncate(0);
      await this.#ranges.reset();
    } catch (resetError) {
      const mapped = spillError(resetError);
      if (mapped instanceof MinnowError) throw mapped;
      const message = `The spill space failed earlier (${failure.message}) and recovery reset failed: ${mapped.message}`;
      if (failure instanceof SpillCorruptionError)
        throw Object.assign(new SpillCorruptionError(message), { cause: resetError });
      if (failure instanceof StoreCorruptionError)
        throw Object.assign(new StoreCorruptionError(message), { cause: resetError });
      if (failure instanceof MinnowError) throw failure;
      throw new Error(message, { cause: resetError });
    }
    this.#end = 0;
    this.#leakedOnQuota = false;
    this.#failure = null;
  }

  #hasOtherAllocatedFiles(target: ScratchSpillFile | null): boolean {
    for (let cursor = this.#first; cursor !== null; cursor = cursor.next)
      if (cursor !== target && cursor.chain.head !== 0) return true;
    return false;
  }

  async release(file: ScratchSpillFile): Promise<void> {
    if (file.chain.head === 0 && !this.#leakedOnQuota && this.#failure === null) {
      this.#unlink(file);
      return;
    }
    const run = this.#queue.then(async () => {
      try {
        if (this.#failure !== null) {
          // Poisoned: the allocator's pages cannot be trusted, so the file's chain is not walked.
          // Checked atomically inside `#queue`: once no other file holds extents, the whole space
          // is discarded and spilling works again.
          await this.#recoverLocked(file);
          return;
        }
        const ranges = this.#ranges,
          frame = ranges.releaseFrame,
          view = new DataView(frame.buffer);
        const resetWholeSpace = async (): Promise<void> => {
          await this.#scratch.truncate(0);
          await ranges.reset();
          this.#end = 0;
          this.#leakedOnQuota = false;
        };
        let quotaDuringRelease = false;
        let id = file.chain.head;
        try {
          while (id !== 0) {
            await ranges.read(id, file.chain.owner, frame);
            const next = view.getFloat64(16, true),
              count = view.getUint32(24, true);
            for (let start = 0; start < count; start += SCRATCH_RELEASE_BATCH) {
              this.#release.length = 0;
              for (let i = 0; i < Math.min(SCRATCH_RELEASE_BATCH, count - start); i++) {
                const range = this.#pool[i];
                if (range === undefined) throw new Error("Missing release descriptor");
                range.offset = view.getFloat64(32 + (start + i) * 16, true);
                range.length = view.getFloat64(40 + (start + i) * 16, true);
                this.#release.push(range);
              }
              await this.#scratch.release(this.#release);
              for (const range of this.#release) {
                try {
                  await ranges.add(range.offset, range.length);
                } catch (error) {
                  if (!isQuotaError(error)) throw error;
                  quotaDuringRelease = true;
                  this.#leakedOnQuota = true;
                }
              }
            }
            try {
              await ranges.recycle(id);
            } catch (error) {
              if (!isQuotaError(error)) throw error;
              quotaDuringRelease = true;
              this.#leakedOnQuota = true;
            }
            id = next;
          }
          if (!quotaDuringRelease) {
            this.#end = await ranges.dropTail(this.#end);
            // Truncate only after release and free-directory updates have both settled.
            await this.#scratch.truncate(this.#end);
          }
        } catch (error) {
          if (!isQuotaError(error)) {
            this.#failure = spillError(error);
            if (!this.#hasOtherAllocatedFiles(file)) {
              await this.#recoverLocked(file);
              return;
            }
            throw this.#failure;
          }
          quotaDuringRelease = true;
          this.#leakedOnQuota = true;
        }
        // When no other file holds extents, reclaim any quota-orphaned space and reset allocator
        // metadata in one shot without needing additional metadata writes.
        if ((quotaDuringRelease || this.#leakedOnQuota) && !this.#hasOtherAllocatedFiles(file)) {
          try {
            await resetWholeSpace();
          } catch (error) {
            // Refused: nobody has lost anything, and the next file to close tries it again.
            if (isQuotaError(error)) {
              this.#leakedOnQuota = true;
              return;
            }
            this.#failure = spillError(error);
            throw this.#failure;
          }
        }
      } finally {
        this.#unlink(file);
      }
    });
    this.#queue = run.catch(() => undefined);
    return run;
  }
}

class ScratchSpillFile implements SpillFile {
  readonly queryId: number;
  readonly generation: number;
  readonly #service: ScratchSpillService;
  readonly #budget: ByteBudget;
  readonly chain: RangeChain;
  next: ScratchSpillFile | null = null;
  previous: ScratchSpillFile | null = null;
  #extentBytes = 0;
  #closing: Promise<void> | null = null;
  /** The batch buffer, or null when the budget refused it or the file is closed. */
  #batch: Uint8Array | null;
  /** Exact byte charge held on `#budget` for `#batch` (0 when `#batch` is null). */
  #batchBytes = 0;
  /** The writer said it is done: a later append takes no new batch. */
  #sealed = false;
  /** Valid bytes currently buffered inside `#batch`. */
  #batchLength = 0;
  /** True while batch 0 stays in RAM without an allocated scratch extent yet. */
  #batchDeferred = false;
  /** Non-zero disk offset where a deferred batch 0 was flushed, when another file held offset 0. */
  #deferredDiskOffset = 0;
  /** Logical byte length of a deferred batch 0 that flushed to `#deferredDiskOffset > 0`. */
  #deferredSize = 0;
  #length = 0;
  #state: "open" | "closed" | "dead" = "open";
  /** Appends and reads run one at a time (the batch buffer is shared state). */
  #queue: Promise<unknown> = Promise.resolve();

  constructor(
    service: ScratchSpillService,
    queryId: number,
    budget: ByteBudget,
    generation: number,
    identity: number,
  ) {
    this.chain = new RangeChain(identity);
    this.#service = service;
    this.queryId = queryId;
    this.#budget = budget;
    this.generation = generation;
    this.#batchBytes = this.#reserve(1);
    this.#batch = this.#batchBytes > 0 ? new Uint8Array(this.#batchBytes) : null;
  }

  /** Charges the largest batch of at least `least` bytes the budget has room for; else 0. */
  #reserve(least: number): number {
    for (const candidate of SPILL_BATCH_FALLBACKS)
      if (candidate >= least && this.#budget.allocate(candidate)) return candidate;
    return 0;
  }

  get length(): number {
    return this.#length;
  }

  get extentBytes(): number {
    return this.#extentBytes;
  }

  /** Runs of contiguous space the file holds (diagnostics: a sequential file holds one). */
  get extentRuns(): number {
    return this.chain.count;
  }

  #serial<T>(work: () => Promise<T>): Promise<T> {
    const run = this.#queue.then(() => {
      if (this.#state !== "open")
        throw new TypeError(`Spill file ${String(this.queryId)} is ${this.#state}`);
      return work();
    });
    this.#queue = run.catch(() => undefined);
    return run;
  }

  append(page: Uint8Array): Promise<SpillPageRef> {
    return this.#serial(async () => {
      const checksum = xxHash32(page);
      if (!this.#sealed && page.length > this.#batchBytes) {
        // The budget refused a batch when the file was made, often because the operator was
        // full and had only just begun to spill. It may have the room by now.
        const larger = this.#reserve(page.length);
        if (larger > 0) {
          try {
            await this.#flush();
          } catch (error) {
            this.#budget.free(larger);
            throw error;
          }
          this.#dropBatch();
          this.#batchBytes = larger;
          this.#batch = new Uint8Array(larger);
        }
      }
      const batch = this.#batch;
      if (batch !== null && page.length <= batch.length) {
        if (this.#batchLength + page.length > batch.length) await this.#flush();
        const ref = await this.#placeInBatch(page, checksum);
        return ref;
      }
      // No batch buffer, or a page larger than it: flush what is batched, then write it alone.
      await this.#flush();
      const extent = await this.#service.allocate(page.length, this.chain, this.#deferredSize);
      this.#extentBytes += extent.length;
      await this.#service.write(extent.offset, page);
      this.#length += page.length;
      return { offset: extent.offset, length: page.length, checksum };
    });
  }

  /** Copies a page into the batch, deferring batch 0's extent allocation until flush. */
  async #placeInBatch(page: Uint8Array, checksum: number): Promise<SpillPageRef> {
    const batch = this.#batch;
    if (batch === null) throw new Error("No batch buffer");
    if (this.#batchLength === 0) {
      if (this.chain.head === 0) {
        this.#batchDeferred = true;
      } else {
        this.#batchExtent = await this.#service.allocate(
          batch.length,
          this.chain,
          this.#deferredSize,
        );
        this.#extentBytes += this.#batchExtent.length;
      }
    }
    const baseOffset = this.#batchDeferred ? 0 : this.#batchExtent?.offset;
    if (baseOffset === undefined) throw new Error("No batch extent");
    const offset = baseOffset + this.#batchLength;
    batch.set(page, this.#batchLength);
    this.#batchLength += page.length;
    this.#length += page.length;
    return { offset, length: page.length, checksum };
  }

  #batchExtent: DataRange | null = null;

  /** Writes the batch into its extent and returns the extent's unused tail. */
  async #flush(): Promise<void> {
    const batch = this.#batch;
    if (batch === null || this.#batchLength === 0) return;
    if (this.#batchDeferred) {
      const length = this.#batchLength;
      let extent = this.#batchExtent;
      if (extent === null || extent.length < length) {
        extent = await this.#service.allocate(length, this.chain);
        this.#extentBytes += extent.length;
        this.#batchExtent = extent;
      }
      await this.#service.write(extent.offset, batch.subarray(0, length));
      this.#batchDeferred = false;
      this.#batchLength = 0;
      this.#batchExtent = null;
      if (extent.offset > 0) {
        this.#deferredDiskOffset = extent.offset;
        this.#deferredSize = length;
      }
      return;
    }
    const extent = this.#batchExtent;
    if (extent === null) return;
    await this.#service.write(extent.offset, batch.subarray(0, this.#batchLength));
    // The batch's reservation is the tail of the last entry: give back its unused part there.
    const freed = await this.#service.trim(extent, this.#batchLength, this.chain);
    this.#extentBytes -= freed;
    this.#batchLength = 0;
    this.#batchExtent = null;
  }

  read(ref: SpillPageRef): Promise<Uint8Array> {
    return this.#serial(async () => {
      const target = new Uint8Array(ref.length);
      await this.#fill(ref, target);
      return target;
    });
  }

  readInto(ref: SpillPageRef, target: Uint8Array): Promise<void> {
    if (target.length !== ref.length)
      return Promise.reject(new RangeError("Spill read target has the wrong size"));
    return this.#serial(() => this.#fill(ref, target));
  }

  async #fill(ref: SpillPageRef, target: Uint8Array): Promise<void> {
    if (this.#batchDeferred) {
      if (ref.offset >= 0 && ref.offset + ref.length <= this.#batchLength && this.#batch !== null)
        target.set(this.#batch.subarray(ref.offset, ref.offset + ref.length));
      else throw new SpillCorruptionError(`Spill page at ${String(ref.offset)} is out of range`);
    } else if (this.#deferredSize > 0 && ref.offset < this.#deferredSize) {
      await this.#service.readInto(this.#deferredDiskOffset + ref.offset, target);
    } else {
      const inBatch = this.#batchExtent === null ? -1 : ref.offset - this.#batchExtent.offset;
      if (inBatch >= 0 && inBatch + ref.length <= this.#batchLength && this.#batch !== null)
        target.set(this.#batch.subarray(inBatch, inBatch + ref.length));
      else await this.#service.readInto(ref.offset, target);
    }
    if (xxHash32(target) !== ref.checksum)
      throw new SpillCorruptionError(`Spill page at ${String(ref.offset)} failed verification`);
  }

  #dropBatch(): void {
    if (this.#batch === null) return;
    const charged = this.#batchBytes;
    this.#batch = null;
    this.#batchBytes = 0;
    this.#batchLength = 0;
    this.#batchDeferred = false;
    this.#batchExtent = null;
    if (charged > 0) this.#budget.free(charged);
  }

  seal(): Promise<void> {
    return this.#serial(async () => {
      await this.#flush();
      this.#dropBatch();
      this.#sealed = true;
    });
  }

  /** Every caller shares one cleanup (review B1-p2b finding 4): all resolve when it is done. */
  close(): Promise<void> {
    this.#closing ??= this.#close();
    return this.#closing;
  }

  async #close(): Promise<void> {
    this.#state = "closed";
    await this.#queue;
    this.#dropBatch();
    this.#deferredDiskOffset = 0;
    this.#deferredSize = 0;
    this.#extentBytes = 0;
    this.#length = 0;
    try {
      await this.#service.release(this);
    } finally {
      this.chain.head = 0;
      this.chain.tail = 0;
      this.chain.count = 0;
      this.chain.lastOffset = 0;
      this.chain.lastLength = 0;
    }
  }
}
