/**
 * Reads ahead for a caller that visits the columns of one group in turn: first their directories,
 * then the pages and dictionaries it names from them (read-ahead.ts). Optional throughout: with
 * its memory refused, every method answers as if nothing were ahead and the caller reads alone.
 */
import type { BlobCache } from "../format/blob-cache.js";
import type { ColumnChunk } from "../format/manifest.js";
import type { Grant, MemoryGovernor } from "../memory/governor.js";
import type { BlobRef, ExtentReader } from "../storage/extents.js";
import { parseDirectory, type ChunkDirectory } from "./directory.js";
import { ReadAhead, type ReadAheadOptions } from "./read-ahead.js";
import { directoryCharge, directoryChargeOf } from "./reader.js";

export interface ColumnsAheadOptions extends ReadAheadOptions {
  /** The store's parsed directories. A directory in it is not read, and a parse is kept there. */
  readonly directories: BlobCache<ChunkDirectory> | undefined;
}

export class ColumnsAhead {
  readonly #space: ExtentReader;
  readonly #options: ColumnsAheadOptions;
  readonly #directories: ReadAhead;
  readonly #blobs: ReadAhead;

  constructor(space: ExtentReader, options: ColumnsAheadOptions) {
    this.#space = space;
    this.#options = options;
    this.#directories = new ReadAhead(space, options);
    this.#blobs = new ReadAhead(space, options);
  }

  /** The bytes of a blob read ahead, for the caller's reader to try before the store's. */
  peek(ref: BlobRef): Uint8Array | null {
    return this.#directories.peek(ref) ?? this.#blobs.peek(ref);
  }

  /**
   * Before `chunk` opens: reads its directory with those of `rest()`, the chunks the caller opens
   * from here on (`chunk` first). Null when `chunk` has nothing to wait for.
   */
  open(chunk: ColumnChunk, rest: () => Iterable<ColumnChunk>): Promise<void> | null {
    const { directories } = this.#options;
    const parsed = (ref: BlobRef): boolean => (directories?.peek(ref) ?? null) !== null;
    if (parsed(chunk.directory) || !this.#directories.misses(chunk.directory)) return null;
    return this.#directories.read(function* () {
      for (const { directory } of rest()) if (!parsed(directory)) yield directory;
    });
  }

  /**
   * Before the blobs `now` load: reads those of `rest()`, the blobs the caller loads from here on
   * (`now` first). Null when `now` has nothing to wait for.
   */
  load(now: Iterable<BlobRef>, rest: () => Iterable<BlobRef>): Promise<void> | null {
    for (const ref of now) if (this.#blobs.misses(ref)) return this.#blobs.read(rest);
    return null;
  }

  /**
   * The parsed directory of a chunk the caller has not opened yet, when its bytes are already
   * here, else null. The parse is kept for that chunk's own turn, unless this read keeps nothing.
   */
  directory(chunk: ColumnChunk): ChunkDirectory | null {
    const { directories, retain } = this.#options;
    const ref = chunk.directory;
    const kept = directories?.peek(ref) ?? null;
    if (kept !== null) return kept;
    const bytes = this.#directories.peek(ref) ?? this.#space.peek(ref, { once: true });
    if (bytes === null) return null;
    const scratch = this.#options.admit(directoryChargeOf(bytes));
    if (scratch === null) return null;
    try {
      const directory = parseDirectory(bytes, chunk.data.length);
      if (directories !== undefined && retain !== false) {
        directories.admit(ref, directory, directoryCharge(directory));
        directories.unpin(ref);
      }
      return directory;
    } finally {
      scratch.close();
    }
  }

  drop(): void {
    this.#directories.drop();
    this.#blobs.drop();
  }
}

/**
 * As `admitAhead`, for a reader that keeps what it read ahead while other work runs: `giveBack`
 * runs as soon as anything else asks for the memory.
 */
export function admitSpare(
  governor: MemoryGovernor,
  label: string,
  bytes: number,
  giveBack: () => void,
): Grant | null {
  if (bytes > governor.capBytes - governor.reserveBytes) return null;
  const grant = governor.tryAdmit({ label, minimumBytes: bytes, spillable: true });
  grant?.onReclaimRequest(giveBack);
  grant?.onIdleRequest?.(giveBack);
  return grant;
}

/** Read-ahead memory from the governor: a grant of its own that never waits. */
export function admitAhead(
  governor: MemoryGovernor,
  label: string,
): (bytes: number) => Grant | null {
  return (bytes) =>
    bytes > governor.capBytes - governor.reserveBytes
      ? null
      : governor.tryAdmit({ label, minimumBytes: bytes, spillable: false });
}
