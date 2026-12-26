/**
 * The durable store contract: what the engine owner needs from OPFS, IndexedDB, or memory, and
 * nothing more. Bytes in, bytes out; the store knows no table, page format or SQL.
 *
 * ## Ownership comes first (`StorageBackend.acquire`)
 * Exactly one owner may mutate a database. Acquisition is separate from opening and has two
 * layers, both owned by the backend (the fence is pluggable):
 * 1. **Web Lock** (FIFO; `steal` takes it from a live holder). Native names include the
 *    durable owner identity; memory/simulator names remain logical. See native-fence.ts.
 * 2. **Backend fence**:
 *    - `handle` (OPFS): opening the store's files with sync access handles. While one owner holds
 *      them no other context can open, write, remove or move them, even after stealing the lock.
 *      The lock frees 2 ms–2 s before the handles, so acquisition retries the open with backoff;
 *      `NoModificationAllowedError` (Chromium, Firefox) and `InvalidStateError` (WebKit) mean busy
 *      (`isBusyError`). An owner whose lock is stolen (AbortError) closes its handles at once.
 *    - `epoch` (IndexedDB, which has no exclusive handle): acquisition increments a durable epoch
 *      record; every readwrite transaction reads it first and aborts if it moved.
 * Before advancing the durable epoch or creating missing native files, acquisition validates both
 * checksummed root-slot reader/writer/manifest barriers (root-slot.ts). A non-mutating preflight
 * precedes even a side-effecting Web Lock steal; readable-but-unrewritable stores refuse too. There is no
 * read-only owner fallback. Opaque manifest replay still follows ownership. OPFS rechecks existing
 * exclusive handles before creating missing files; IDB checks before enqueueing its epoch put.
 * If the fence is still held when `timeoutMs` passes, acquisition fails with
 * `OwnerUnresponsiveError` (a frozen or hung owner: the caller reports it and retries later).
 * A lock steal never lets a second owner write while the first still holds the handle fence.
 *
 * ## Objects
 * - **Root.** One small byte string (the manifest root). `publish` replaces it atomically.
 * - **Data space.** One long-lived byte space (OPFS: one file; IndexedDB: chunk records) in which
 *   the engine allocates extents (`DATA_ALIGN`-aligned). Space is reused in place: the engine
 *   frees an extent only when neither the current nor the previous durable root reaches it and no
 *   pin does (format/manifest.ts "Reclaim": two generations; extents.ts) and writes new extents there. Files are never created or deleted per object: browsers do not
 *   return quota on truncate (Chromium, WebKit), and WebKit does not let IndexedDB reuse space
 *   freed by deleting OPFS files.
 * - **Log.** An append-only byte sequence with two fixed header slots. The write path appends
 *   commit frames and flushes once per commit group.
 * - **Scratch** (`ScratchSpace`). The spill service's byte space: never flushed, never named by a
 *   root, emptied on open. OPFS: the `spill` file. IndexedDB: a dedicated `spill` object store.
 *
 * ## Startup order
 * 1. `acquire` the fence (Web Lock, then handles or epoch).
 * 2. `open` the store session.
 * 3. Open the extent space (`extents.ts` `OpenExtentSpace`): read the current and previous roots
 *    from the root slots, walk both, build the free map, start the cache. It reads no log.
 * 4. Open the write path over the extent space and the session. It does the **single** log scan:
 *    validate the acknowledged boundary, truncate an invalid tail, replay (`publishedRows` staging
 *    included), restore the ledger (format/replay.ts).
 * 5. Sweep the scratch space (`SpillService.sweep`).
 * 6. Ready: serve requests.
 * Each step needs the ones before it. Nothing writes the data space before step 3 has built the
 * free map, and nothing appends to the log before step 4 has truncated it.
 *
 * ## Calls
 * Every mutating call is async and checks ownership in the same synchronous step that applies
 * its effect, so an owner that resumes after losing ownership changes nothing. Every call must be
 * implementable either as synchronous work on open sync handles, or as staging in memory plus one
 * IndexedDB transaction whose requests are all issued from its own callbacks (no await on non-IDB
 * work inside a transaction). No call holds a transaction across calls. File handles are opened
 * at acquisition, never on the hot path (WebKit delays a busy tab's worker's async OPFS calls;
 * reads and writes on an open handle are not delayed).
 *
 * ## Guarantees ("durable" = survives a crash, tab kill or power loss, given an honest flush)
 * 1. **Publish is atomic and durable.** When `publish(root)` resolves, every data write made
 *    before it, and then the root, are durable, in that order. A crash before it resolves leaves
 *    the previous root or the new one; `readRoot` never returns a torn or mixed root.
 * 2. **Data reads are exact.** A read of written bytes returns them; a read past the data length
 *    throws `StoreCorruptionError` (no short reads). Unwritten space inside the length reads as
 *    unspecified bytes.
 * 3. **Log flush is a barrier.** When `flushLog` resolves, every byte appended and every header
 *    slot written before the call is durable. One flush costs one platform flush (3.4–4.7 ms on
 *    every engine measured), which is why commits are grouped.
 * 4. **Unflushed bytes are undetermined after a crash.** Each log or data byte written after the
 *    last barrier covering it may read back new, previous, or zero; writes may land in any
 *    subset (torn and reordered). The observed log length is at least the flushed length. An
 *    unflushed header slot may read back old, new or torn. Checksums detect all of this.
 * 5. **Release is a hint.** `releaseData` tells the store the bytes are free; it may return
 *    space (truncating a free tail) or do nothing. Released bytes read as unspecified.
 * 6. **Truncate and reset are durable on resolve.** A crash during either may leave any state
 *    between the old log and the result.
 * 7. **Fencing.** Once a newer owner has acquired, every mutating call of an older session
 *    rejects with `OwnershipLostError` and changes nothing. Its reads may reject the same way
 *    (OPFS closes its handles; IndexedDB checks the epoch in every read transaction), and are never
 *    answered from a store the newer owner has rearranged.
 * 8. **What an open reads stays.** The roots and the log that a session reads are durable by the
 *    time it answers, also when the process that wrote them was killed before its own flush. An
 *    owner clears a log because a root covers it, and shows rows because the log holds them, so a
 *    later power loss must take neither away. If they cannot be made durable, the read rejects and
 *    the open fails: nothing is shown that the store may still lose. Flushing takes no new space,
 *    so a full disk does not stand in the way. The file store flushes each file before its first
 *    read; on IndexedDB the strict commit that takes the epoch covers every earlier commit.
 *
 * With an honest flush every acknowledged commit survives. With a lying flush (a write-back cache
 * lost on power failure) a cleanly truncated log loses at most the newest group, and that loss is
 * detected; an in-order cache loss can silently drop a run of recent acknowledged groups, which no
 * on-device format can detect. The log never reorders or invents a group, and a rolled-back root is
 * detected (format/log-frame.ts).
 *
 * ## Engine obligations (the store cannot check them)
 * - Write data only into free space: never over an extent the current or previous durable root, or
 *   a pinned root, reaches.
 * - Never `resetLog` or `truncateLog` below a byte the durable root still needs.
 *
 * ## Who calls what
 * - The data space (`writeData`, `readData`, `readDataInto`, `releaseData`, `publish`) has one
 *   caller: the extent space (`extents.ts`), which allocates, caches, reclaims and publishes. No
 *   other module writes data or publishes a root directly.
 * - The log calls belong to the write path (group commit, recovery).
 *
 * ## Implementations
 * - `file-store.ts`: the store over four long-lived files (log, data, two root slots; OPFS adds
 *   `spill`, `epoch`, `space-meta` and `space-meta-index`) through a
 *   `SyncFile` interface with the shape of `FileSystemSyncAccessHandle`. OPFS supplies real
 *   handles (`opfs.ts`); `sim-disk.ts` supplies simulated ones with a physical crash model.
 * - `indexeddb.ts`: the same contract on IndexedDB (Safari and Firefox private browsing), with the
 *   epoch fence checked inside every read-write transaction, ArrayBuffer values (never Blobs) and
 *   byte records keyed by offset; over the platform's IndexedDB in browsers, over `sim-idb.ts` (a
 *   write-ahead log on the simulated disk, same crash model) in the storage kit.
 *   **Platform assumption**: data, log and spill writes commit `relaxed`;
 *   `publish` and `flushLog` commit `strict`. Guarantees 1 and 3 then rest on each engine keeping
 *   one write-ahead log per database and committing in order, so that a strict commit makes every
 *   earlier relaxed commit durable too (Chromium's LevelDB log, Firefox's and WebKit's SQLite in
 *   WAL mode; the storage probe's device-flush counts agree: relaxed transactions issue no flush,
 *   strict ones one). It is not power-cut tested in a browser. **Backstop:** if an engine broke
 *   it, a write lost under a durable root is still caught, never read: every blob a root names
 *   carries its checksum, and the log is checksum-chained, so the loss surfaces as
 *   `StoreCorruptionError` / `LogCorruptionError`.
 * - `memory-store.ts`: the file store over in-memory files (in-memory databases, the M1 suites).
 * - `select.ts` (`chooseBackend`): OPFS where sync handles work, else IndexedDB, else memory.
 * Every implementation runs `storage/conformance.ts`.
 */
import { MinnowError } from "../../minnow-error.js";
import type { StorageUnresponsiveError } from "../storage-errors.js";
import type { ByteBudget, CacheMemory } from "./extents.js";

/** Data-space extents start at multiples of this. */
export const DATA_ALIGN = 4096;
/** Size of each log header slot. A slot write is at most this many bytes. */
export const LOG_HEADER_SLOT_BYTES = 512;

/**
 * The subset of `FileSystemSyncAccessHandle` the stores use. Every method is synchronous (Safari
 * 16.4+), so a call on an open handle is never delayed by its page's main thread (WebKit bug
 * 326345 delays only the async OPFS calls).
 */
export interface SyncFile {
  read(buffer: Uint8Array, options: { at: number }): number;
  write(buffer: Uint8Array, options: { at: number }): number;
  truncate(size: number): void;
  getSize(): number;
  flush(): void;
  close(): void;
}

/**
 * The spill service's byte space. Nothing in it is durable or recovered: writes are never flushed,
 * and a crash leaves garbage that the next owner's sweep (`truncate(0)`) discards. Every call
 * checks ownership like a store mutation (`OwnershipLostError`), so a fenced owner's late spill
 * write can never land in its successor's scratch space. Quota is `StoreQuotaError`.
 * - OPFS: synchronous calls on the open `spill` sync handle.
 * - IndexedDB: records in the `spill` object store keyed by extent offset (ArrayBuffers), one
 *   transaction per call with the epoch check inside it.
 */
export interface ScratchSpace {
  /** Owner-private spill allocator pages. Independent of payload and extent-space metadata;
   * reset on spill sweep, never recovered. Backends reserve this namespace per store, not query. */
  metadata?(): ScratchMetadata;
  /** Writes `bytes` at `offset` (a multiple of `DATA_ALIGN`). */
  write(offset: number, bytes: Uint8Array): Promise<void>;
  /** Reads exactly `target.length` bytes written at `offset`; `StoreCorruptionError` past the end. */
  readInto(offset: number, target: Uint8Array): Promise<void>;
  /** Space the spill service freed (IndexedDB deletes the records; OPFS returns a free tail). */
  release(ranges: readonly DataRange[]): Promise<void>;
  /** Drops everything at or past `size`. The sweep on open is `truncate(0)`. */
  truncate(size: number): Promise<void>;
  /**
   * Optional (additive): charge the space's resident bookkeeping to `memory` from now on; the spill
   * service calls it before first use with the registration it owns. IndexedDB keeps its spill
   * index on disk (native predecessor lookups), without resident per-record state; a file
   * (OPFS) keeps nothing per extent and has no such method.
   */
  chargeTo?(memory: CacheMemory): void;
  /**
   * Optional (additive): dedicated I/O batching floor in bytes for a scratch backend whose writes
   * each cost a platform transaction (IndexedDB). When positive, the owner admits a permanent
   * grant of this size and passes it to `attachIoBudget` so spill writes can batch even while
   * spilling operators occupy all ordinary memory.
   */
  ioBufferBytes?(capBytes: number): number;
  /** Optional (additive): installs the dedicated I/O batching budget returned by `ioBufferBytes`. */
  attachIoBudget?(budget: ByteBudget, bytes: number): void;
  /** Optional (additive): drop that bookkeeping and return its charge (sweep, close). */
  dispose?(): Promise<void>;
}

/** Fixed pages for the spill allocator; writes borrow the prepaid standalone buffer. */
export interface ScratchMetadata {
  read(page: number, target: Uint8Array): Promise<void>;
  write(page: number, bytes: Uint8Array): Promise<void>;
  reset(): Promise<void>;
}

/** Owner-private reconstructible metadata; separate from the operator-spill sweep.
 * Fixed page addressing requires no resident per-record index. Input remains borrowed and
 * immutable until write settles. Writes accept a full frame or the compact256-byte frame;
 * reads return a full zero-padded logical page. IndexedDB requires standalone whole buffers.
 * One native read response of this size can coexist with the target: callers reserve both.
 * reset is only used before opening the extent space.
 */
export const METADATA_PAGE_BYTES = 60 * 1024;
/** Standalone compact frame for small private records; read expands it with zero padding. */
export const METADATA_SMALL_BYTES = 256;
export interface MetadataStore {
  read(page: number, target: Uint8Array): Promise<void>;
  write(page: number, bytes: Uint8Array): Promise<void>;
  reset(): Promise<void>;
}

/** Raw data reads used by the prepaid list cursors. */
export interface ReadDataOptions {
  /** Page index selection at128 entries and issue record gets in callback order,
   * so at most one index page and one native data response are live. */
  readonly serialRecords?: boolean;
}

/** `StoreSession.writeData` options. */
export interface WriteDataOptions {
  /** The caller hands the bytes' buffer over (see `writeData`). */
  readonly transfer?: boolean;
}

export interface DataRange {
  readonly offset: number;
  readonly length: number;
}

export interface AcquireOptions {
  /** Take the Web Lock from a live holder. The handle fence still waits for it to let go. */
  readonly steal?: boolean;
  /** Give up with `OwnerUnresponsiveError` after this long. Default 5,000 ms. */
  readonly timeoutMs?: number;
}

export interface OwnerLease {
  /** Strictly increasing across acquisitions of one database. */
  readonly epoch: number;
  /** Aborted when ownership is lost (lock stolen, epoch moved). The session refuses mutations. */
  readonly signal: AbortSignal;
  /**
   * Calls `listener` once if the platform's storage stops answering, after the operations that
   * waited for it failed with `StorageUnresponsiveError`: every later one does too, so the owner
   * should release the lease. Absent where nothing can wait without an end.
   */
  onUnresponsive?(listener: (error: StorageUnresponsiveError) => void): void;
  /**
   * Closes handles and releases the lock. Idempotent. The owner awaits it before terminating its
   * worker (IndexedDB: in-flight transactions finish, bounded, then any left are aborted, and the
   * connection closes before the lock is released, so WebKit cannot leave IndexedDB blocked for the
   * session). Backends with transactions to settle report them.
   *
   * Rejects with `ReleaseUnsettledError` when an aborted transaction never reported its end within
   * a second bound: the lock is released and the connection closed anyway, so a successor can take
   * over, but the outcome of those transactions is unknown. The owner host decides the policy (log,
   * terminate, suggest a reload); it must not treat this as a clean release.
   */
  // Additive: a lease with nothing to settle (OPFS, memory) still returns `Promise<void>`.
  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type
  release(): Promise<ReleaseReport | void>;
}

/**
 * One request a backend issued to the platform (test instrumentation): an IndexedDB transaction
 * (`target` its stores other than `meta`, joined by `+`; `op` its mode and durability) or an OPFS
 * sync access handle call (`target` the file, `op` the call).
 */
export interface PlatformRequest {
  readonly target: string;
  readonly op: string;
}

/**
 * Told when a backend issues a platform request (an IndexedDB transaction once created, an OPFS
 * sync call before it runs); the function it returns is called when the request has ended. Test
 * instrumentation (the storage kill campaign): it must not throw.
 */
export type StorageObserver = (request: PlatformRequest) => () => void;

/** What a lease release did with the transactions in flight on its connection (IndexedDB). */
export interface ReleaseReport {
  /** Transactions that settled by themselves (committed or failed) while the release waited. */
  readonly drained: number;
  /**
   * Transactions the release aborted once the wait ran out, or refused before they began: none of
   * their effects applied, and each rejected with `StoreClosedError`.
   */
  readonly aborted: number;
}

export interface StorageBackend {
  readonly fence: "handle" | "epoch";
  acquire(options?: AcquireOptions): Promise<OwnerLease>;
  /** A session over the store, valid while `lease` is held. */
  open(lease: OwnerLease): Promise<StoreSession>;
  /**
   * The spill service's scratch space under this lease (OPFS: the `spill` file, opened under the
   * same fence at acquisition; IndexedDB: the `spill` object store, epoch-checked in every
   * transaction), or null for the in-memory backend. Its contents mean nothing across leases.
   */
  scratch(lease: OwnerLease): ScratchSpace | null;
}

/** One range of `StoreSession.readDataRanges`: fills `target` from `offset`. */
export interface RangeRead {
  readonly offset: number;
  readonly target: Uint8Array;
}

/** Runs one bounded step of an audit when its caller has room for it. */
export type AuditTurn = (step: () => Promise<void>) => Promise<void>;

export interface StoreSession {
  readonly epoch: number;
  /** Owner-private identity for prepared root frames; wrappers preserve this value. */
  readonly rootWriterToken?: object;
  /** Read one borrowed native root slot. Extent-space startup prepays the native response and
   * processes it before reading the next. The legacy root APIs remain for raw store callers. */
  readRootSlot?(slot: 0 | 1): Promise<Uint8Array | null>;
  /** Private metadata backing under this session's fence; never recovered as database state. */
  metadata?(): MetadataStore | null;
  /**
   * True when `writeData` keeps the caller's bytes until a later commit (the IndexedDB session
   * queues them), so handing a buffer over (`transfer`) saves a copy. A session that writes at
   * once copies into its file anyway; a caller then keeps reusing its buffer (an additive member,
   * absent meaning false).
   */
  readonly keepsWrites?: boolean;
  /**
   * True when `releaseData` reclaims interior byte ranges (IndexedDB deletes the records and
   * returns quota), false/absent when only a free tail can be truncated (OPFS / file stores).
   */
  readonly reclaimsInterior?: boolean;

  /** The durable root, or null for a new store. */
  readRoot(): Promise<Uint8Array | null>;
  /**
   * The previous durable root (the one the current replaced): the other root slot's root when that
   * slot is valid and older, else null (a new store, one publish only, or a slot torn by an
   * interrupted publish). A reopen falls back to it if the current root's slot is lost, so startup
   * reads what both reach and the extent space keeps the extents either reaches until the next publish is
   * durable (format/manifest.ts "Reclaim": two generations).
   */
  readPreviousRoot(): Promise<Uint8Array | null>;
  /** Guarantee 1. */
  publish(root: Uint8Array): Promise<void>;

  /**
   * Writes bytes at `offset` (a multiple of `DATA_ALIGN`). Durable at the next publish. The caller
   * may reuse `bytes` once the call resolves (the extent space writes from one reused slab).
   *
   * With `transfer` (an additive option), the caller hands `bytes` and its whole buffer over: the
   * session may keep them instead of copying (the IndexedDB session queues them as they are), and
   * the caller must never read, write or reuse that buffer again. A session that writes at once
   * (the file store) ignores it; callers transfer only to a session that `keepsWrites`.
   */
  writeData(offset: number, bytes: Uint8Array, options?: WriteDataOptions): Promise<void>;
  /**
   * Reads byte ranges. Adjacent ranges may be coalesced into one platform read. Results are in
   * request order, may share one ArrayBuffer, and must not be mutated or transferred (copy first).
   */
  readData(ranges: readonly DataRange[]): Promise<Uint8Array[]>;
  /**
   * Reads `target.length` bytes at `offset` into `target` (one platform read on OPFS). The page
   * cache reads coalesced slabs into one reused buffer this way. Throws `StoreCorruptionError` past
   * the data length.
   */
  readDataInto(offset: number, target: Uint8Array, options?: ReadDataOptions): Promise<void>;
  /**
   * `readDataInto` for several disjoint ranges, ascending by offset, in ONE platform request. Only
   * a session whose reads each cost a transaction has it (IndexedDB: a wide table's directories,
   * one small range per column, took one transaction each). The session bounds the platform's own
   * copies in flight. Absent, a range read alone costs no more than it would in a group, and the
   * caller loops.
   */
  readDataRanges?(reads: readonly RangeRead[]): Promise<void>;
  /** Guarantee 5. */
  releaseData(ranges: readonly DataRange[]): Promise<void>;
  /** Bytes in the data space (the allocator's high-water mark on open). */
  dataLength(): Promise<number>;
  /**
   * About how many more bytes the platform would store, or null when it does not say. An estimate:
   * a write within it may still be refused. Absent for a store without a limit it knows of. One
   * that throws, rejects, gives NaN, or does not answer within a second counts as null too.
   */
  estimateRoom?(): Promise<number | null>;
  /**
   * Optional backend-wide physical integrity check; called by audit and test-build open. Writes may
   * run beside it: it reads in steps, each consistent in itself, and `turn` runs one step at a time.
   */
  audit?(signal?: AbortSignal, turn?: AuditTurn): Promise<void>;

  /** Body length in bytes (excluding header slots), as this session sees it. */
  logLength(): number;
  /** Reads `length` body bytes at `offset`; throws `StoreCorruptionError` past the end. */
  readLog(offset: number, length: number): Promise<Uint8Array>;
  /** Both header slots as stored (zeros or null for a slot never written since the last reset). */
  readLogHeaders(): Promise<readonly [Uint8Array | null, Uint8Array | null]>;
  /**
   * Appends at the end of the body and returns the offset. Not durable until `flushLog`.
   * The caller keeps the input immutable and charged until this promise settles. A backend may
   * borrow it until then; any copy retained after resolution is the backend's charged memory.
   * A bounded queue applies backpressure by delaying resolution, never by an uncharged copy.
   */
  appendLog(bytes: Uint8Array): Promise<number>;
  /** Replaces one header slot (≤ LOG_HEADER_SLOT_BYTES). Not durable until `flushLog`. */
  writeLogHeader(slot: 0 | 1, bytes: Uint8Array): Promise<void>;
  /** Guarantee 3. */
  flushLog(): Promise<void>;
  /**
   * Cuts the body to `length` bytes, durably. Recovery uses it to drop an invalid tail, and the
   * log appender to settle a refused append.
   *
   * **Refused space.** Any call may reject with `StoreQuotaError`. It then stored nothing that
   * counts: `publish` did not publish (the previous root stays the durable one), a data write may
   * have left bytes no root reaches, and log bytes appended since the last `flushLog` may or may
   * not be there. A session may refuse every later mutation with the same error, except that
   * `truncateLog(length)`, for a `length` no later than the last flushed end, still runs. It needs
   * no space, so other writes still queued are dropped, not stored with it. (An IndexedDB record
   * that a later batch had already extended is written again, shorter. If that is refused, the
   * outcome is unknown, and the caller must say so.) Once it resolves
   * nothing past `length` will ever be replayed, the log may be written or reset again, and fresh
   * data written. No root may be published through that session afterwards.
   */
  truncateLog(length: number): Promise<void>;
  /** Empties the body and both header slots, durably. */
  resetLog(): Promise<void>;

  /** Ends the session (the lease keeps the handles until released). */
  close(): Promise<void>;
}

/** Error names a sync-handle open throws while another context holds the file (probe 2026-11-05). */
export function isBusyError(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    "name" in error &&
    (error.name === "NoModificationAllowedError" || error.name === "InvalidStateError")
  );
}

/** A mutation from a session whose ownership has been lost (stolen lock or moved epoch). */
export class OwnershipLostError extends MinnowError {
  readonly code = "MINNOW_OWNERSHIP_LOST";
  constructor(epoch: number) {
    super(`Store ownership of epoch ${String(epoch)} was lost`);
    this.name = "OwnershipLostError";
  }
}

/** Defined once in next/errors.ts: storage acquisition and the owner/client protocol share it. */
export { OwnerUnresponsiveError } from "../errors.js";

/** Defined once in next/storage-errors.ts: storage, spill, owner and client share the same classes. */
export {
  SpillQuotaError,
  StorageUnresponsiveError,
  StoreCorruptionError,
  StoreLockedError,
  StoreQuotaError,
} from "../storage-errors.js";

export class StoreClosedError extends MinnowError {
  readonly code = "MINNOW_STORE_CLOSED";
  constructor(message = "Store session is closed") {
    super(message);
    this.name = "StoreClosedError";
  }
}

/**
 * One transaction a release gave up on (diagnostics): the platform created it, the release aborted
 * it, and it never reported complete or abort. Work that was never created is refused instead and
 * counted under `aborted`.
 */
export interface UnsettledTransaction {
  readonly stores: readonly string[];
  readonly mode: "readonly" | "readwrite";
  readonly durability: "strict" | "relaxed";
}

/**
 * A lease release gave up waiting for aborted transactions to end (`OwnerLease.release`). The lock
 * is released and the connection close requested, but `unsettled` transactions have an unknown
 * outcome: each of their operations rejects with this error, so a strict commit among them is
 * never acknowledged (it may or may not be durable). Repeated releases reject with the same error.
 */
export class ReleaseUnsettledError extends Error {
  readonly code = "MINNOW_RELEASE_UNSETTLED";
  readonly drained: number;
  readonly aborted: number;
  readonly unsettled: number;
  readonly transactions: readonly UnsettledTransaction[];
  /** From the start of the release to giving up. */
  readonly waitedMs: number;
  constructor(
    report: ReleaseReport & {
      readonly unsettled: number;
      readonly transactions: readonly UnsettledTransaction[];
      readonly waitedMs: number;
    },
    options?: ErrorOptions,
  ) {
    super(
      `The lease was released with ${String(report.unsettled)} transaction(s) that never ended ` +
        `after being aborted (${String(report.waitedMs)} ms): their outcome is unknown`,
      options,
    );
    this.name = "ReleaseUnsettledError";
    this.drained = report.drained;
    this.aborted = report.aborted;
    this.unsettled = report.unsettled;
    this.transactions = report.transactions;
    this.waitedMs = report.waitedMs;
  }
}
