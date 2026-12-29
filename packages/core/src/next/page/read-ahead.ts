/**
 * Reads the blobs a caller is about to need together, and serves them through `peek`.
 *
 * A caller that visits one blob at a time (sizing a source, opening a group's column readers)
 * otherwise pays one platform request per blob, on IndexedDB a transaction: 2,400 for the
 * directories of 200 columns over 12 groups. It names the blobs in the order it visits them;
 * `read` takes the missing ones up to one slab, and holds them until the next `read` or `drop`.
 *
 * Reading ahead is optional throughout: its memory never waits for anything (`admit` answers at
 * once), and when the bytes are refused it asks for fewer, then for none, and the caller reads each
 * blob alone exactly as it would without it. A later read asks for more again: what is free changes
 * while a sort or a join beside it grows and spills.
 */
import type { TaskWork } from "../task.js";
import {
  blobAddress,
  type BlobRef,
  type ByteBudget,
  type ExtentReader,
  type ReadLease,
  ReadDeniedError,
} from "../storage/extents.js";
import { MAX_SLAB } from "../storage/slabs.js";

/** Fewer bytes than this are not worth asking for again after a refusal. */
const MIN_AHEAD_BYTES = 16 * 1024;

/** Memory for one read ahead: funds exactly the bytes it was admitted for. */
export interface AheadBudget extends ByteBudget {
  close(): void;
}

export interface ReadAheadOptions {
  readonly signal: AbortSignal;
  readonly task?: TaskWork | undefined;
  /** As `ReadOptions.retain`: false keeps nothing it reads in the page cache. */
  readonly retain?: boolean;
  /** Room for `bytes` now, or null: it must neither wait nor count as a required allocation. */
  admit(bytes: number): AheadBudget | null;
}

/** Whether a read failed only for want of memory, in any account it passes through. */
export function readRefused(error: unknown): boolean {
  const code = error instanceof Error && "code" in error ? error.code : null;
  return (
    code === "MINNOW_READ_DENIED" ||
    code === "MINNOW_PAGE_BUDGET" ||
    code === "MINNOW_PARSE_BUDGET" ||
    code === "MINNOW_READ_STEP_BOUNDARY"
  );
}

/** The bytes a refused read asked for; null for any other error. */
export function refusedReadBytes(error: unknown): number | null {
  if (!readRefused(error)) return null;
  const { bytes } = error as { bytes?: unknown };
  return typeof bytes === "number" ? bytes : null;
}

export class ReadAhead {
  readonly #space: ExtentReader;
  readonly #options: ReadAheadOptions;
  readonly #bytes = new Map<number, Uint8Array>();
  #budget: AheadBudget | null = null;
  #lease: ReadLease | null = null;
  /** Its memory was asked for while a read into it was in flight. */
  #askedBack = false;
  /** The largest read to try: less after each refusal, twice as much for the next read. */
  #limit = MAX_SLAB;

  constructor(space: ExtentReader, options: ReadAheadOptions) {
    this.#space = space;
    this.#options = options;
  }

  #view(ref: BlobRef): Uint8Array | null {
    if (this.#bytes.size === 0) return null;
    const bytes = this.#bytes.get(blobAddress(ref));
    return bytes?.length === ref.length ? bytes : null;
  }

  /**
   * The bytes of `ref` when it is held, else null. They outlive `drop`: a cached blob has a buffer
   * of its own, and one read past the cache, which is a view of a whole slab, is copied out so
   * that its reader does not keep the slab alive uncharged.
   */
  peek(ref: BlobRef): Uint8Array | null {
    const bytes = this.#view(ref);
    return bytes !== null && this.#options.retain === false ? bytes.slice() : bytes;
  }

  /** Whether it holds blobs now (a read still in flight does not count: nothing uses it yet). */
  get held(): boolean {
    return this.#lease !== null;
  }

  /** A lease on `refs` when all of them are held, charged to `budget` as a read of them is. */
  lease(refs: readonly BlobRef[], budget: ByteBudget): ReadLease | null {
    const bytes: Uint8Array[] = [];
    const distinct = new Set<number>();
    let total = 0;
    for (const ref of refs) {
      const blob = this.#view(ref);
      if (blob === null) return null;
      bytes.push(blob);
      const address = blobAddress(ref);
      if (!distinct.has(address)) total += ref.length;
      distinct.add(address);
    }
    if (!budget.allocate(total)) throw new ReadDeniedError(total);
    let live = true;
    return {
      bytes: this.#options.retain === false ? bytes.map((blob) => blob.slice()) : bytes,
      release: () => {
        if (live) budget.free(total);
        live = false;
      },
    };
  }

  /** Whether the caller would have to read `ref` from the store. */
  misses(ref: BlobRef): boolean {
    return this.#view(ref) === null && this.#space.peek(ref, { once: true }) === null;
  }

  /**
   * Replaces what is held with the first blobs of `wanted()` that are not resident. Reads nothing
   * when only one is missing: the caller reads that one itself.
   */
  async read(wanted: () => Iterable<BlobRef>): Promise<void> {
    this.drop();
    this.#limit = Math.min(MAX_SLAB, 2 * Math.max(MIN_AHEAD_BYTES, this.#limit));
    while (this.#limit > 0) {
      const refs: BlobRef[] = [];
      const seen = new Set<number>();
      let bytes = 0;
      for (const ref of wanted()) {
        const address = blobAddress(ref);
        if (seen.has(address)) continue;
        if (bytes + ref.length > this.#limit) break;
        if (this.#space.peek(ref, { once: true }) !== null) continue;
        seen.add(address);
        refs.push(ref);
        bytes += ref.length;
      }
      if (refs.length < 2) return;
      const budget = this.#options.admit(bytes);
      if (budget !== null)
        try {
          const { signal, task, retain } = this.#options;
          const lease = await this.#space.read(refs, {
            budget,
            signal,
            ...(task === undefined ? {} : { task }),
            ...(retain === undefined ? {} : { retain }),
            ahead: true,
            site: "read-ahead",
          });
          this.#budget = budget;
          this.#lease = lease;
          for (const [k, ref] of refs.entries()) {
            const blob = lease.bytes[k];
            if (blob !== undefined) this.#bytes.set(blobAddress(ref), blob);
          }
          if (this.#askedBack) this.drop();
          return;
        } catch (error) {
          budget.close();
          if (!readRefused(error)) throw error;
        }
      this.#limit = bytes >= 2 * MIN_AHEAD_BYTES ? Math.floor(bytes / 2) : 0;
    }
  }

  /** Its memory is asked for: at once what it holds, and a read in flight when it settles. */
  giveBack(): void {
    if (this.#lease === null) this.#askedBack = true;
    else this.drop();
  }

  /** Lets go of what it holds. A read in flight keeps its memory: drop again when it settles. */
  drop(): void {
    this.#askedBack = false;
    this.#bytes.clear();
    this.#lease?.release();
    this.#lease = null;
    this.#budget?.close();
    this.#budget = null;
  }
}
