/**
 * The durable store over four long-lived files, written through sync handles:
 * - `log`: two `LOG_HEADER_SLOT_BYTES` header slots, then the log body;
 * - `data`: the data space (extents at `DATA_ALIGN` offsets, reused in place);
 * - `root-0`, `root-1`: the two root slots (root-slot.ts), written alternately.
 *
 * OPFS gives it `FileSystemSyncAccessHandle`s; tests give it sim-disk.ts handles. All work is
 * synchronous on open handles: the ownership check (`guard`) and each file effect happen in
 * one step. Native root publication first awaits its coordination gate, then checks ownership
 * again before flushing or writing.
 *
 * Publication order (guarantee 1): make sure the log's header region exists (flushed); flush the
 * data file; write the inactive root slot; flush it.
 * A torn slot fails its checksum and the other slot, the previous root, stays current.
 *
 * What an open reads as a root or as the log is flushed first (guarantee 8): the process that wrote
 * it may have ended before its own flush. A root is chosen and the log it covers is cleared, or a
 * row is shown, only from bytes that a power loss can no longer take away.
 */
import type { PublicationGate } from "./fence.js";
import { ROOT_SLOT_MAX_BYTES } from "../durable-format.js";
import { chooseRoot, decodeRootSlot, encodeRootSlot } from "./root-slot.js";
import { preparedRoot } from "./root-memory.js";
import {
  DATA_ALIGN,
  METADATA_PAGE_BYTES,
  METADATA_SMALL_BYTES,
  type MetadataStore,
  LOG_HEADER_SLOT_BYTES,
  StoreClosedError,
  StoreCorruptionError,
  StoreQuotaError,
  type DataRange,
  type ScratchSpace,
  type ScratchMetadata,
  type StoreSession,
  type SyncFile,
} from "./contract.js";
import { planSlabs } from "./slabs.js";

export type { SyncFile } from "./contract.js";

export interface FileSet {
  readonly log: SyncFile;
  readonly data: SyncFile;
  readonly roots: readonly [SyncFile, SyncFile];
  readonly metadata?: SyncFile;
  readonly metadataIndex?: SyncFile;
  readonly spillMetadata?: SyncFile;
}

export const FILE_NAMES = ["log", "data", "root-0", "root-1"] as const;
const HEADER_REGION = 2 * LOG_HEADER_SLOT_BYTES;

function readFully(file: SyncFile, at: number, buffer: Uint8Array): Uint8Array {
  let done = 0;
  while (done < buffer.length) {
    const read = file.read(buffer.subarray(done), { at: at + done });
    if (read <= 0) throw new StoreCorruptionError("Short read inside the file");
    done += read;
  }
  return buffer;
}

const readExact = (file: SyncFile, at: number, length: number): Uint8Array =>
  readFully(file, at, new Uint8Array(length));

function writeAll(file: SyncFile, bytes: Uint8Array, at: number): void {
  let done = 0;
  while (done < bytes.length) {
    const written = file.write(bytes.subarray(done), { at: at + done });
    // A count past what was asked is no more trustworthy than none (opfs.ts, QuotaMappedFile).
    if (written <= 0 || written > bytes.length - done)
      throw new StoreCorruptionError(`Write reported ${String(written)} bytes`);
    done += written;
  }
}

export class FileStoreSession implements StoreSession {
  readonly epoch: number;
  readonly rootWriterToken = {};
  readonly reclaimsInterior = false;
  readonly #files: FileSet;
  readonly #guard: () => void;
  #logLength: number;
  #closed = false;
  /** Files whose bytes this session does not know to be stored: read only after a flush. */
  readonly #unsettled: Set<SyncFile>;

  /** `guard` throws `OwnershipLostError` once the lease is lost; it runs before every effect. */
  constructor(
    files: FileSet,
    epoch: number,
    guard: () => void,
    readonly publication?: PublicationGate,
    /** `StoreSession.estimateRoom`, for files whose platform limits them. */
    readonly estimateRoom: () => Promise<number | null> = () => Promise.resolve(null),
  ) {
    this.#files = files;
    this.epoch = epoch;
    this.#guard = guard;
    this.#logLength = Math.max(0, files.log.getSize() - HEADER_REGION);
    this.#unsettled = new Set([files.log, ...files.roots]);
  }

  /** `file`, stored as far as it is written. If that fails, nothing may be read from it. */
  #settled(file: SyncFile): SyncFile {
    if (this.#unsettled.has(file)) {
      file.flush();
      this.#unsettled.delete(file);
    }
    return file;
  }

  #live(): FileSet {
    if (this.#closed) throw new StoreClosedError();
    return this.#files;
  }

  #owned(): FileSet {
    const files = this.#live();
    this.#guard();
    return files;
  }

  #metadata: MetadataStore | null = null;
  metadata(): MetadataStore | null {
    this.#owned();
    const file = this.#files.metadata;
    const index = this.#files.metadataIndex;
    if (file === undefined || index === undefined) return null;
    return (this.#metadata ??= new FileMetadata(file, index, () => {
      this.#owned();
    }));
  }

  async readRoot(): Promise<Uint8Array | null> {
    return this.#chooseRoot().current?.root ?? null;
  }

  async readRootSlot(slot: 0 | 1): Promise<Uint8Array | null> {
    const roots = this.#live().roots;
    const file = this.#settled(roots[slot]),
      length = file.getSize();
    if (length > ROOT_SLOT_MAX_BYTES) {
      // An oversized torn slot falls back to an intact sibling; if both are unusable, refuse.
      const sibling = this.#settled(roots[slot === 0 ? 1 : 0]);
      const siblingLength = sibling.getSize();
      if (
        siblingLength === 0 ||
        siblingLength > ROOT_SLOT_MAX_BYTES ||
        decodeRootSlot(readExact(sibling, 0, siblingLength), true) === null
      )
        throw new StoreCorruptionError("Root slot exceeds 1 MiB payload");
      return null;
    }
    return length === 0 ? null : readExact(file, 0, length);
  }

  async readPreviousRoot(): Promise<Uint8Array | null> {
    return this.#chooseRoot().previous?.root ?? null;
  }

  #chooseRoot() {
    let oversized = false;
    const roots = this.#live().roots;
    const slots: [Uint8Array | null, Uint8Array | null] = [null, null];
    for (const index of [0, 1] as const) {
      const file = this.#settled(roots[index]);
      const size = file.getSize();
      if (size > ROOT_SLOT_MAX_BYTES) {
        oversized = true;
      } else if (size > 0) {
        slots[index] = readExact(file, 0, size);
      }
    }
    const chosen = chooseRoot(slots[0], slots[1]);
    if (chosen.current === null && oversized)
      throw new StoreCorruptionError("Root slot exceeds 1 MiB payload");
    return chosen;
  }

  async publish(root: Uint8Array): Promise<void> {
    if (this.publication !== undefined)
      return this.publication(() => {
        this.#publish(root);
      });
    this.#publish(root);
  }

  #publish(root: Uint8Array): void {
    const files = this.#owned();
    const prepared = preparedRoot(this, root);
    const chosen = prepared === undefined ? this.#chooseRoot() : null;
    const nextSlot = prepared?.slot ?? chosen?.nextSlot ?? 0;
    // A published root implies the log's header region exists (opfs.ts refuses a missing or
    // shorter log under a valid root). The engine resets the log before its first root; a direct
    // storage caller that never touched the log gets an empty, durable header region here.
    if (files.log.getSize() < HEADER_REGION) {
      files.log.truncate(HEADER_REGION);
      files.log.flush();
    }
    files.data.flush();
    const slot = prepared?.frame.slotBytes ?? encodeRootSlot(chosen?.nextSequence ?? 1, root);
    const file = files.roots[nextSlot];
    this.#unsettled.add(file);
    writeAll(file, slot, 0);
    try {
      file.truncate(slot.length);
      file.flush();
      this.#unsettled.delete(file);
    } catch (error) {
      if (!(error instanceof StoreQuotaError)) throw error;
      // The slot is whole by now, so a reopen may find this root. A refusal would say it cannot
      // (contract.ts "Refused space"), also as a cause.
      // eslint-disable-next-line preserve-caught-error -- the cause would call the root refused
      throw new Error(`A root was written and may not be stored: ${error.message}`);
    }
  }

  async writeData(offset: number, bytes: Uint8Array): Promise<void> {
    if (offset % DATA_ALIGN !== 0 || offset < 0) throw new RangeError("Unaligned data extent");
    writeAll(this.#owned().data, bytes, offset);
  }

  async readData(ranges: readonly DataRange[]): Promise<Uint8Array[]> {
    const data = this.#live().data;
    const size = data.getSize();
    for (const { offset, length } of ranges)
      if (offset < 0 || length < 0 || offset + length > size)
        throw new StoreCorruptionError("Read outside the data space");
    const results = new Array<Uint8Array>(ranges.length);
    for (const slab of planSlabs(ranges)) {
      const bytes = readExact(data, slab.offset, slab.length);
      for (const position of slab.members) {
        const range = ranges[position];
        if (range === undefined) continue;
        const start = range.offset - slab.offset;
        results[position] = bytes.subarray(start, start + range.length);
      }
    }
    return results;
  }

  async readDataInto(offset: number, target: Uint8Array): Promise<void> {
    const data = this.#live().data;
    if (offset < 0 || offset + target.length > data.getSize())
      throw new StoreCorruptionError("Read outside the data space");
    readFully(data, offset, target);
  }

  async releaseData(ranges: readonly DataRange[]): Promise<void> {
    const data = this.#owned().data;
    // Only a free tail can be returned; interior space is reused by the engine's allocator.
    let size = data.getSize();
    for (const range of [...ranges].sort((a, b) => b.offset - a.offset))
      if (range.offset + range.length >= size && range.offset < size) size = range.offset;
    if (size < data.getSize()) data.truncate(size);
  }

  async dataLength(): Promise<number> {
    return this.#live().data.getSize();
  }

  logLength(): number {
    this.#live();
    return this.#logLength;
  }

  async readLog(offset: number, length: number): Promise<Uint8Array> {
    const log = this.#live().log;
    if (offset < 0 || length < 0 || offset + length > this.#logLength)
      throw new StoreCorruptionError("Read outside the log");
    return readExact(log, HEADER_REGION + offset, length);
  }

  async readLogHeaders(): Promise<readonly [Uint8Array | null, Uint8Array | null]> {
    const log = this.#settled(this.#live().log);
    const size = log.getSize();
    const slot = (index: number) =>
      size >= (index + 1) * LOG_HEADER_SLOT_BYTES
        ? readExact(log, index * LOG_HEADER_SLOT_BYTES, LOG_HEADER_SLOT_BYTES)
        : null;
    return [slot(0), slot(1)];
  }

  async appendLog(bytes: Uint8Array): Promise<number> {
    const log = this.#owned().log;
    const offset = this.#logLength;
    if (log.getSize() < HEADER_REGION) log.truncate(HEADER_REGION);
    writeAll(log, bytes, HEADER_REGION + offset);
    this.#logLength += bytes.length;
    return offset;
  }

  async writeLogHeader(slot: 0 | 1, bytes: Uint8Array): Promise<void> {
    if (bytes.length > LOG_HEADER_SLOT_BYTES) throw new RangeError("Log header slot overflow");
    const log = this.#owned().log;
    const padded = new Uint8Array(LOG_HEADER_SLOT_BYTES);
    padded.set(bytes);
    writeAll(log, padded, slot * LOG_HEADER_SLOT_BYTES);
  }

  async flushLog(): Promise<void> {
    this.#owned().log.flush();
  }

  async truncateLog(length: number): Promise<void> {
    const log = this.#owned().log;
    if (length < 0 || length > this.#logLength) throw new RangeError("Truncate outside the log");
    log.truncate(HEADER_REGION + length);
    log.flush();
    this.#logLength = length;
  }

  async resetLog(): Promise<void> {
    const log = this.#owned().log;
    log.truncate(HEADER_REGION);
    writeAll(log, new Uint8Array(HEADER_REGION), 0);
    log.flush();
    this.#logLength = 0;
  }

  async close(): Promise<void> {
    this.#closed = true;
  }
}

/**
 * The scratch space over one sync handle (OPFS `spill`, or a simulated file). `guard` is the
 * lease's ownership check, run before every call touches the handle, so a fenced owner gets
 * `OwnershipLostError` rather than the closed handle's `InvalidStateError`.
 */
export class FileScratch implements ScratchSpace {
  readonly #file: SyncFile;
  readonly #guard: () => void;

  constructor(
    file: SyncFile,
    guard: () => void,
    readonly metadataFile?: SyncFile,
  ) {
    this.#file = file;
    this.#guard = guard;
  }

  metadata(): ScratchMetadata {
    const file = this.metadataFile;
    if (file === undefined) throw new TypeError("Scratch allocator metadata backing is missing");
    const check = (page: number, bytes: Uint8Array) => {
      if (!Number.isSafeInteger(page) || page < 0 || bytes.byteLength !== DATA_ALIGN)
        throw new RangeError("Invalid scratch metadata page");
    };
    return {
      read: async (page, target) => {
        check(page, target);
        this.#guard();
        readFully(file, page * DATA_ALIGN, target);
      },
      write: async (page, bytes) => {
        check(page, bytes);
        this.#guard();
        writeAll(file, bytes, page * DATA_ALIGN);
      },
      reset: async () => {
        this.#guard();
        file.truncate(0);
      },
    };
  }

  async write(offset: number, bytes: Uint8Array): Promise<void> {
    if (offset % DATA_ALIGN !== 0 || offset < 0) throw new RangeError("Unaligned scratch extent");
    this.#guard();
    writeAll(this.#file, bytes, offset);
  }

  async readInto(offset: number, target: Uint8Array): Promise<void> {
    this.#guard();
    if (offset < 0 || offset + target.length > this.#file.getSize())
      throw new StoreCorruptionError("Read outside the scratch space");
    readFully(this.#file, offset, target);
  }

  async release(ranges: readonly DataRange[]): Promise<void> {
    this.#guard();
    // Only a free tail can be returned; interior space is reused by the spill service's map.
    let size = this.#file.getSize();
    for (const range of [...ranges].sort((a, b) => b.offset - a.offset))
      if (range.offset + range.length >= size && range.offset < size) size = range.offset;
    if (size < this.#file.getSize()) this.#file.truncate(size);
  }

  async truncate(size: number): Promise<void> {
    this.#guard();
    if (size < this.#file.getSize()) this.#file.truncate(size);
  }
}

/** Fixed pages over a dedicated file: no record directory or growable managed buffers. */
/** Fixed data-page addresses and a compact512-byte directory. Small records live entirely
 * in the directory; neither file needs a resident page/offset index. Both reset per owner. */
class FileMetadata implements MetadataStore {
  readonly #header = new Uint8Array(4);
  readonly #smallFrame = new Uint8Array(4 + METADATA_SMALL_BYTES);
  readonly #smallFrameView = new DataView(this.#smallFrame.buffer);
  constructor(
    readonly file: SyncFile,
    readonly index: SyncFile,
    readonly guard: () => void,
  ) {}
  #check(page: number, bytes: Uint8Array, reading: boolean): void {
    if (
      !Number.isSafeInteger(page) ||
      page < 0 ||
      !Number.isSafeInteger((page + 1) * METADATA_PAGE_BYTES)
    )
      throw new RangeError("Bad metadata page");
    if (
      bytes.byteLength !== METADATA_PAGE_BYTES &&
      (reading || bytes.byteLength !== METADATA_SMALL_BYTES)
    )
      throw new RangeError("Bad metadata frame");
  }
  async read(page: number, target: Uint8Array): Promise<void> {
    this.guard();
    this.#check(page, target, true);
    const at = page * 512;
    if (at + 4 > this.index.getSize()) throw new StoreCorruptionError("Missing metadata page");
    readFully(this.index, at, this.#header);
    const length = new DataView(this.#header.buffer).getUint32(0, true);
    if (length !== METADATA_PAGE_BYTES && length !== METADATA_SMALL_BYTES)
      throw new StoreCorruptionError("Malformed metadata directory");
    const file = length === METADATA_SMALL_BYTES ? this.index : this.file;
    const offset = length === METADATA_SMALL_BYTES ? at + 4 : page * METADATA_PAGE_BYTES;
    if (offset + length > file.getSize())
      throw new StoreCorruptionError("Missing metadata page body");
    target.fill(0);
    readFully(file, offset, target.subarray(0, length));
  }
  async write(page: number, bytes: Uint8Array): Promise<void> {
    this.guard();
    this.#check(page, bytes, false);
    const at = page * 512;
    if (bytes.length === METADATA_SMALL_BYTES) {
      // Single 260-byte write of [4-byte length][256-byte body]: page checksums cover torn writes
      // and owner-private metadata resets on reopen.
      this.#smallFrameView.setUint32(0, bytes.length, true);
      this.#smallFrame.set(bytes, 4);
      writeAll(this.index, this.#smallFrame, at);
      return;
    }
    writeAll(this.file, bytes, page * METADATA_PAGE_BYTES);
    // The body precedes the directory publication. Interrupted scratch is discarded on open.
    new DataView(this.#header.buffer).setUint32(0, bytes.length, true);
    writeAll(this.index, this.#header, at);
  }
  async reset(): Promise<void> {
    this.guard();
    this.file.truncate(0);
    this.index.truncate(0);
  }
}
