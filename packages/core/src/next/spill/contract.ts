/**
 * The spill service: engine-owned temporary space for sort runs, join partitions, aggregate
 * partitions and DISTINCT streams. One service serves every operator.
 *
 * ## Never in the recovery path
 * - Spill state is in memory only: no root, catalog, log or checkpoint names spill space, and no
 *   spill write is flushed for durability.
 * - The space is the backend's long-lived scratch space (`StorageBackend.scratch`, a
 *   `ScratchSpace`): OPFS's `spill` file, its sync handle opened at acquisition with the store's
 *   files; IndexedDB's dedicated `spill` object store (lead ruling R8), epoch-checked in every
 *   transaction. Nothing is created or deleted per query: browsers do not return quota on truncate
 *   (Chromium, WebKit), so space is reused inside it. At startup, after the write path has
 *   recovered (format/manifest.ts "Startup order"), the whole space is free
 *   (`SpillService.sweep`), whatever it holds. A crash, kill,
 *   cancellation or timeout mid-spill can cost disk space until the next open, never correctness
 *   or the ability to open. A fenced owner's late spill call is refused by the scratch space, so
 *   it never lands in its successor's space.
 * - There are no per-query caps on files, pages or runs. The limits are the platform quota
 *   (`SpillQuotaError`) and the memory governor.
 *
 * ## Files and pages
 * - A `SpillFile` is one query's append-only logical stream inside the shared space (a list of
 *   extents the service allocates). `append` writes one typed spill page and returns its
 *   `SpillPageRef`; `read` returns the page's bytes after checking its checksum.
 * - A spill page is a batch in vector layout (vector.ts), not JSON:
 *     header: magic u32 "MNSP" | query id u32 | run u32 | partition u32 | sequence u32 |
 *             row count u32 | column count u32 | flags u32
 *     per column: layout u8, physical-type tag, decimal tier and uniform scale (or the per-slot
 *             scale array), then validity words,
 *             data buffers (int128 limbs, wide decimals as length-prefixed two's complement),
 *             varlen offsets and bytes, display scales and specials, each 8-byte aligned
 *   Pages are uncompressed (spill is bandwidth-bound and short-lived). The codec belongs to the
 *   executor track and must round-trip every `VectorData` variant exactly, locators included.
 * - Implementations batch small appends into large sequential writes (≥256 KiB). The batching
 *   buffer is charged to the `budget` given to `create` (the writing operator's grant); when the
 *   budget refuses it, appends write each page directly, so operators need no additional workspace beyond the
 *   page they already hold. The owner prepays the shared allocator's fixed 20 KiB workspace;
 *   ownership and free-range growth page to scratch instead of growing resident arrays. `readInto` reads into the caller's own (charged, reused)
 *   buffer; `read` borrows verified bytes that the caller accounts for but must not mutate or detach.
 *
 * ## Implementations
 * - The scratch service (storage track, phase 2: `spill/scratch-spill.ts`), for OPFS and
 *   IndexedDB alike: paged ownership and sorted/coalesced free ranges over the backend's
 *   `ScratchSpace`. Each `SpillFile` holds scalar chain coordinates; it extends its last extent when
 *   the space after it is free, so a run is written and read back sequentially
 *   (on IndexedDB, one record per batched write). Writes are never flushed. Closed files' extents
 *   go to `ScratchSpace.release` before reuse. `sweep` drains old files and discards payload and private metadata. A close streams at most
 *   sixteen ranges per native release. Metadata pages are recycled as files close; there are no
 *   per-query native files. OPFS opens one extra `spill-meta` handle; IndexedDB uses positive
 *   numeric keys in `meta`, separate from negative extent-space metadata keys and durable string
 *   keys. Neither namespace is recovered, so this does not change the supported database format.
 * - `MemorySpillService` (memory-spill.ts): the test double, and the service for the in-memory
 *   backend only (`scratch` is null there: the whole database is already in memory).
 *
 * ## Lifetime
 * - A file belongs to one query (`queryId`). `close` frees its extents. Cancellation and errors
 *   close every file the query opened; a query is restarted, never resumed.
 * - Only the engine owner touches spill space. Helpers receive page bytes by transfer.
 */
import { MinnowError } from "../../minnow-error.js";
import type { ByteBudget } from "../storage/extents.js";

export interface SpillPageRef {
  readonly offset: number;
  readonly length: number;
  /** xxHash32 (seed 0) of the page bytes. */
  readonly checksum: number;
}

export interface SpillFile {
  readonly queryId: number;
  /** Bytes appended so far. */
  readonly length: number;
  /** Appends one page. The caller may reuse `page` once it resolves. */
  append(page: Uint8Array): Promise<SpillPageRef>;
  /** Borrowed, verified page bytes. Do not mutate or detach the returned buffer. */
  read(ref: SpillPageRef): Promise<Uint8Array>;
  /** Reads and verifies the page into a caller-owned, caller-charged `target` of `ref.length`
   * bytes. The caller may mutate or detach the target after the read settles. */
  readInto(ref: SpillPageRef, target: Uint8Array): Promise<void>;
  /**
   * The writer is done: writes what is batched and returns the batch buffer to the budget. A file
   * kept for reading otherwise holds up to 256 KiB of its operator's memory. A later append
   * still works, unbatched. Absent where a file has no buffer.
   */
  seal?(): Promise<void>;
  /** Frees the file's extents for reuse. Idempotent. */
  close(): Promise<void>;
}

export interface SpillService {
  /** A new file for `queryId`; its write batching is charged to `budget` (see "Files and pages"). */
  create(queryId: number, budget: ByteBudget): Promise<SpillFile>;
  /** Marks the whole spill space free. Called once on open, after the owner's fence. */
  sweep(): Promise<void>;
  /** Spill bytes currently held (diagnostics). */
  readonly bytesInUse: number;
}

export class SpillCorruptionError extends MinnowError {
  readonly code = "MINNOW_SPILL_CORRUPT";
  constructor(message: string) {
    super(message);
    this.name = "SpillCorruptionError";
  }
}

/** Defined once in next/storage-errors.ts (re-exported via storage/contract.ts to satisfy layer rules). */
export { SpillQuotaError } from "../storage/contract.js";

/** What a file's write batch holds when its budget has the room (see "Files and pages"). */
export const SPILL_BATCH_BYTES = 256 * 1024;

export const SPILL_PAGE_MAGIC = 0x50534e4d; // "MNSP"
