/**
 * The OPFS backend (`createOpfsBackend`): the file store (file-store.ts) over real
 * `FileSystemSyncAccessHandle`s, fenced by them.
 *
 * ## Files
 * One directory per database, holding nine long-lived files, each with one sync handle opened at
 * acquisition and kept open until the lease is released:
 * - `log`, `data`, `root-0`, `root-1` (file-store.ts);
 * - `space-meta` and `space-meta-index`: owner-private reconstructible extent-space metadata;
 * - `spill` and `spill-meta`: scratch payload and allocator pages; `spill` is the scratch file the spill service uses (`StorageBackend.scratch`);
 * - `epoch`: the epoch counter, two checksummed identity slots (`writeIdentity`). Each acquisition writes the
 *   next value into the other slot and flushes it before the lease exists, so epochs increase
 *   across acquisitions and crashes (`OwnerLease.epoch`); the flush costs one platform flush per
 *   acquisition, never per commit.
 * No file is created or removed after the first acquisition: Chromium and WebKit keep quota
 * charged after a truncate (300 MiB written then truncated still counts 384 MiB), WebKit fails
 * opens after ~252 handles per origin (bug 293955), and every
 * `createSyncAccessHandle` is async, costs 0.2–12 ms, and waits behind a busy page on WebKit.
 *
 * ## Acquisition (`storage/fence.ts` `acquireFenced`)
 * 1. The identity-specific Web Lock (`owner-identity.ts`) (`navigator.locks`, adapted to `LockManagerLike`).
 * 2. Every file's sync handle, opened together (one platform round trip each, so not in
 *    sequence) with bounded retry: the lock frees 2 ms–2 s before a dead owner's handles.
 *    Read-only root/log/epoch snapshots (one parallel pass) reject unsupported headers before
 *    file creation; the root minimum-reader barrier is rechecked under the handles before the
 *    epoch advances. Busy is `NoModificationAllowedError` (Chromium, Firefox) or
 *    `InvalidStateError` (WebKit). Handles that opened beside a busy one are closed before the
 *    retry. `mode` is not passed: Firefox and WebKit ignore it and Chromium's non-default
 *    modes do not exclude.
 * 3. On lock loss (`AbortError` on the held request) the lease closes every handle at once: the
 *    handle, not the lock, is what stops a hung owner.
 *
 * ## Errors
 * - `QuotaExceededError` from any write or truncate, and `InvalidStateError` from a *write* whose
 *   ownership guard passed (WebKit's disk-full, bug 327929), become `StoreQuotaError`. Matched by
 *   name, never by class (the subclass with `quota`/`requested` ships only in Chrome 138+).
 * - A short read inside the file is `StoreCorruptionError`.
 *
 * ## Not here
 * Page lifecycle (`pagehide` terminate, `freeze` step-down) belongs to the ownership track. The
 * engine uses read-only Blob snapshots for pre-fence format checks; afterward it uses only
 * these handles. Clients never open these files: any
 * other opener would block the owner.
 */
import { followAbort } from "../signals.js";
import { encodeStoreName } from "../store-name.js";
import {
  ROOT_SLOT_MAX_BYTES,
  DURABLE_READER_VERSION,
  DURABLE_WRITER_VERSION,
  DurableFormatError,
} from "../durable-format.js";
import { decodeRootSlot } from "./root-slot.js";
import { checkLogHeaderSlots, inspectEvery } from "./durable-header.js";
import { upgradeNativeStoreOnOpen } from "./upgrade.js";
import {
  DATA_ALIGN,
  LOG_HEADER_SLOT_BYTES,
  OwnershipLostError,
  OwnerUnresponsiveError,
  isBusyError,
  StoreCorruptionError,
  StoreLockedError,
  StoreQuotaError,
  type AcquireOptions,
  type DataRange,
  type OwnerLease,
  type ScratchMetadata,
  type ScratchSpace,
  type StorageBackend,
  type StoreSession,
  type StorageObserver,
  type SyncFile,
} from "./contract.js";
import type { CacheMemory, EvictableCacheLike } from "./extents.js";
import { IdbMetadataCache } from "./idb-metadata-cache.js";
import { IdbScratchCache } from "./idb-scratch-cache.js";
import { registerAccountingOpener, type StorageSessionAccounting } from "./session-accounting.js";
import {
  DEFAULT_ACQUIRE_TIMEOUT_MS,
  type HeldLock,
  type LockManagerLike,
  type PublicationGate,
} from "./fence.js";
import { acquireNative, NativeAuthority } from "./native-fence.js";
import {
  DEFAULT_DELETE_IN_USE_TIMEOUT_MS,
  EMPTY_IDENTITY,
  OWNER_IDENTITY_BYTES,
  decodeOwnerIdentity,
  encodeOwnerIdentity,
  requireIdentity,
  sameIdentity,
  identityFromNames,
  withExclusiveDeleteLock,
  type DeleteLockManagerLike,
  type OwnerIdentity,
} from "./owner-identity.js";
import { LegacyDataError, scanOpfsEntries } from "./legacy-data.js";
import { FileScratch, FileStoreSession, type FileSet } from "./file-store.js";
import { estimatedRoom } from "./persistence.js";
import { answered } from "../silence.js";

/** `FileSystemFileHandle`, as far as the backend uses it. */
export interface OpfsFileHandleLike {
  /** Native read-only snapshot, used before creating files in a possibly future store. */
  getFile?(): Promise<Blob>;
  createSyncAccessHandle(): Promise<SyncFile>;
}

/** `FileSystemDirectoryHandle`, as far as the backend uses it. */
export interface OpfsDirectoryLike {
  /** Present on native handles: inspect before opening any writable sync handle. */
  keys?(): AsyncIterableIterator<string>;
  getFileHandle(name: string, options?: { create?: boolean }): Promise<OpfsFileHandleLike>;
}

export interface OpfsBackendOptions {
  /** The database's own directory (under `navigator.storage.getDirectory()`). */
  readonly directory: OpfsDirectoryLike;
  /** The logical database name; native owner/gate lock names include its durable identity. */
  readonly name: string;
  readonly locks: LockManagerLike;
  /** Told about every sync call the sessions make (test instrumentation). */
  readonly observe?: StorageObserver;
}

/**
 * The nine OPFS files of a 1.0 store, in acquisition order.
 *
 * Reserved forever: any future 1.x OPFS file added to this list must NOT use any 0.x legacy
 * name in `legacy-data.ts` (including `upgrade-*`), because legacy 0.x detection runs before
 * format-version preflight so 0.x stores always refuse with `LegacyDataError`.
 */
export const OPFS_FILE_NAMES = [
  "log",
  "data",
  "root-0",
  "root-1",
  "spill",
  "epoch",
  "space-meta",
  "space-meta-index",
  "spill-meta",
] as const;

const errorName = (error: unknown): string =>
  typeof error === "object" && error !== null && "name" in error ? String(error.name) : "";

/**
 * Runs every format check of a preflight even after one finds damage: a checksummed header from
 * another Minnow version anywhere outranks damage found earlier, so `DurableFormatError` is
 * thrown at once and the first other failure only by `finish`.
 */
class FormatChecks {
  #failed = false;
  #failure: unknown = undefined;
  run(check: () => void): void {
    try {
      check();
    } catch (error) {
      this.fail(error);
    }
  }
  fail(error: unknown): void {
    if (error instanceof DurableFormatError) throw error;
    if (this.#failed) return;
    this.#failed = true;
    this.#failure = error;
  }
  finish(): void {
    if (this.#failed) throw this.#failure;
  }
}

/**
 * The refusal order of an OPFS store, pre-lock and in-lock alike:
 * 1. 0.x data (`LegacyDataError`), found by the directory walk;
 * 2. a format from another Minnow version (`DurableFormatError`) in `epoch`, `root-0`, `root-1` or
 *    `log`, even beside files this build does not know, which a newer build may have added;
 * 3. a busy sync-handle error (`isBusyError`, which also matches WebKit's `InvalidStateError`), so
 *    the caller can inspect the active owner's lock name and report `DurableFormatError` when a
 *    newer build currently holds the store open alongside a 10th file;
 * 4. an entry this build does not know, or a native name that is a directory
 *    (`StoreCorruptionError`), then any other failure of the format checks.
 */
function orderRefusals<T>(
  entries: PromiseSettledResult<StoreCorruptionError | null>,
  checked: PromiseSettledResult<T>,
): T {
  if (entries.status === "rejected" && entries.reason instanceof LegacyDataError)
    throw entries.reason;
  if (checked.status === "rejected" && checked.reason instanceof DurableFormatError)
    throw checked.reason;
  if (checked.status === "rejected" && isBusyError(checked.reason)) throw checked.reason;
  if (entries.status === "rejected") throw entries.reason;
  if (entries.value !== null) throw entries.value;
  if (checked.status === "rejected") throw checked.reason;
  return checked.value;
}

/**
 * The existing files' format checks over every handle that opened, then the open failure: a
 * newer format (`DurableFormatError`) in a file that opened outranks a handle that failed beside
 * it; otherwise the first open failure (busy first, for the caller's retry) precedes damage.
 */
function checkAfterOpen(opened: {
  readonly opened: ReadonlyArray<SyncFile | null>;
  readonly failed: ReadonlySet<string>;
  readonly failure: { readonly error: unknown } | null;
}): PromiseSettledResult<ReturnType<typeof checkOpenedFormats>> {
  const checked = settle(() => checkOpenedFormats(opened.opened, opened.failed));
  if (checked.status === "rejected" && checked.reason instanceof DurableFormatError) return checked;
  if (opened.failure !== null) return { status: "rejected", reason: opened.failure.error };
  return checked;
}

function settle<T>(check: () => T): PromiseSettledResult<T> {
  try {
    return { status: "fulfilled", value: check() };
  } catch (reason) {
    return { status: "rejected", reason };
  }
}

/**
 * A sync handle whose quota signals become `StoreQuotaError`: `QuotaExceededError` from a write
 * a truncate or a flush (space for buffered writes can be refused as late as that),
 * `InvalidStateError` from a write while the lease still holds (WebKit's disk-full, bug 327929),
 * and a write that reports anything but its whole length. After the
 * lease is lost, `InvalidStateError` means a closed handle and passes through (the session's
 * guard reports `OwnershipLostError` first anyway).
 *
 * The count matters: Chromium 151 does not throw for a write the quota cuts short; it writes what
 * fits and returns 2^32 − 8 (a 1 MiB write with 0.5 MiB left; probed 2026-11-05 while adding the
 * B1-p2d quota continuation). Taken at its word, that count is "everything and more", and a
 * caller would publish bytes that never landed.
 */
class QuotaMappedFile implements SyncFile {
  readonly #handle: SyncFile;
  readonly #lost: () => boolean;

  constructor(handle: SyncFile, lost: () => boolean) {
    this.#handle = handle;
    this.#lost = lost;
  }

  read(buffer: Uint8Array, options: { at: number }): number {
    return this.#handle.read(buffer, options);
  }

  write(buffer: Uint8Array, options: { at: number }): number {
    let written: number;
    try {
      written = this.#handle.write(buffer, options);
    } catch (error) {
      const name = errorName(error);
      if (name === "QuotaExceededError" || (name === "InvalidStateError" && !this.#lost()))
        throw new StoreQuotaError(`OPFS refused a ${String(buffer.length)}-byte write (${name})`);
      throw error;
    }
    if (written !== buffer.length)
      throw new StoreQuotaError(
        `OPFS cut a ${String(buffer.length)}-byte write short (it reported ${String(written)})`,
      );
    return written;
  }

  truncate(size: number): void {
    try {
      this.#handle.truncate(size);
    } catch (error) {
      if (errorName(error) === "QuotaExceededError")
        throw new StoreQuotaError(`OPFS refused to grow a file to ${String(size)} bytes`);
      throw error;
    }
  }

  getSize(): number {
    return this.#handle.getSize();
  }

  flush(): void {
    try {
      this.#handle.flush();
    } catch (error) {
      if (errorName(error) === "QuotaExceededError")
        throw new StoreQuotaError("OPFS refused to store what was written (QuotaExceededError)");
      throw error;
    }
  }

  close(): void {
    this.#handle.close();
  }
}

/** A sync handle whose calls are reported to `observe` before they run and after they return. */
class ObservedFile implements SyncFile {
  readonly #handle: SyncFile;
  readonly #name: string;
  readonly #observe: StorageObserver;

  constructor(handle: SyncFile, name: string, observe: StorageObserver) {
    this.#handle = handle;
    this.#name = name;
    this.#observe = observe;
  }

  #call<T>(op: string, call: () => T): T {
    const done = this.#observe({ target: this.#name, op });
    try {
      return call();
    } finally {
      done();
    }
  }

  read(buffer: Uint8Array, options: { at: number }): number {
    return this.#call("read", () => this.#handle.read(buffer, options));
  }

  write(buffer: Uint8Array, options: { at: number }): number {
    return this.#call("write", () => this.#handle.write(buffer, options));
  }

  truncate(size: number): void {
    this.#call("truncate", () => {
      this.#handle.truncate(size);
    });
  }

  getSize(): number {
    return this.#handle.getSize();
  }

  flush(): void {
    this.#call("flush", () => {
      this.#handle.flush();
    });
  }

  close(): void {
    this.#handle.close();
  }
}

interface OpenFiles {
  readonly files: FileSet;
  readonly scratch: SyncFile;
  readonly identity: OwnerIdentity;
  /** The current root's minimum-writer selector, read by the in-lock checks (null: no root). */
  readonly rootWriter: number | null;
  readonly epochFile: SyncFile;
  readonly handles: readonly SyncFile[];
}

class OpfsLease implements OwnerLease {
  readonly epoch: number;
  readonly files: FileSet;
  readonly scratchFile: SyncFile;
  /** The durable versions the in-lock checks read: the open-time upgrade starts from them. */
  readonly formatState: { readonly root: number; readonly barrier: number };
  readonly #handles: readonly SyncFile[];
  readonly #lock: NativeAuthority;
  readonly publication: PublicationGate;
  registerCache: ((cache: EvictableCacheLike) => CacheMemory) | null = null;
  /** The lease's loss, handed to the backend's caller (its `signal`): a plain signal, which the
   * engine follows through its owned signal (#84 round 6 review, P2: an owned one let a
   * forwarding backend's listener and the engine's share a target). */
  readonly #lost = new AbortController();
  /** Removes the lock's loss listener on a voluntary release (`followAbort`). */
  #unwatch: () => void = () => undefined;

  constructor(lock: NativeAuthority, opened: OpenFiles, observe: StorageObserver | null) {
    this.#lock = lock;
    this.#handles = opened.handles;
    this.epoch = opened.identity.epoch;
    this.formatState = {
      root: opened.rootWriter ?? opened.identity.writer,
      barrier: opened.identity.writer,
    };
    this.publication = lock.publication(
      async (expected, next) => {
        this.guard();
        writeIdentity(opened.epochFile, expected, next, false);
      },
      async (expected) => {
        this.guard();
        requireIdentity(readIdentity(opened.epochFile, false).identity, expected);
      },
    );
    const lost = () => this.#lost.signal.aborted;
    const wrap = (file: SyncFile, name: string): SyncFile => {
      const mapped = new QuotaMappedFile(file, lost);
      return observe === null ? mapped : new ObservedFile(mapped, name, observe);
    };
    this.files = {
      log: wrap(opened.files.log, "log"),
      data: wrap(opened.files.data, "data"),
      roots: [wrap(opened.files.roots[0], "root-0"), wrap(opened.files.roots[1], "root-1")],
      ...(opened.files.metadata === undefined
        ? {}
        : { metadata: wrap(opened.files.metadata, "space-meta") }),
      ...(opened.files.metadataIndex === undefined
        ? {}
        : { metadataIndex: wrap(opened.files.metadataIndex, "space-meta-index") }),
      ...(opened.files.spillMetadata === undefined
        ? {}
        : { spillMetadata: wrap(opened.files.spillMetadata, "spill-meta") }),
    };
    this.scratchFile = wrap(opened.scratch, "spill");
    // The handle, not the lock, stops a hung owner: close every handle the moment the lock goes.
    if (lock.lost.aborted) this.#lose();
    else
      this.#unwatch = followAbort(lock.lost, () => {
        this.#lose();
      });
  }

  get signal(): AbortSignal {
    return this.#lost.signal;
  }

  guard(): void {
    if (this.#lost.signal.aborted) throw new OwnershipLostError(this.epoch);
  }

  #lose(): void {
    if (this.#lost.signal.aborted) return;
    this.#lost.abort(new OwnershipLostError(this.epoch));
    closeAll(this.#handles);
  }

  async release(): Promise<void> {
    this.#unwatch();
    this.#lose();
    this.#lock.release();
  }
}

/** Closes every handle, even when some close throws (a handle the platform already closed). */
function closeAll(handles: readonly SyncFile[]): void {
  for (const handle of handles) {
    try {
      handle.close();
    } catch {
      // Keep closing the rest: one leaked handle blocks every later owner.
    }
  }
}

/**
 * The native owner fence: two checksummed MNE2 records, one per512-byte sector.
 * Both identities are validated before selection. The higher generation wins; acquisition
 * advances epoch and generation, bounded publication recovery advances generation only.
 * owner-identity.ts defines the exact40-byte record, reserved bits and capability floors.
 */
export const EPOCH_SLOT_BYTES = 512;
/** Test/fixture convenience: production passes the full identity. */
export function encodeEpochSlot(value: number): Uint8Array {
  return encodeOwnerIdentity({
    epoch: value,
    generation: value,
    reader: DURABLE_READER_VERSION,
    writer: DURABLE_WRITER_VERSION,
  });
}

function readAll(file: SyncFile, at: number, length: number): Uint8Array {
  const buffer = new Uint8Array(length);
  let done = 0;
  while (done < length) {
    const read = file.read(buffer.subarray(done), { at: at + done });
    if (read <= 0)
      throw new StoreCorruptionError("Native header read made no progress inside the file");
    done += read;
  }
  return buffer;
}

/**
 * Reads the counter, writes the next value into the other slot and flushes. No valid slot is a
 * fresh start only while the store has never been used (`unused`: every other file empty), which
 * is also the only time a torn write can leave none: once one slot is flushed, every later write
 * goes to the other. Otherwise it is `StoreCorruptionError`, never a silent restart at 1. A counter
 * that cannot increase within safe integers is refused.
 */
function chooseIdentity(
  slots: ReadonlyArray<OwnerIdentity | null>,
  unused: boolean,
): { identity: OwnerIdentity; slot: number } {
  const [first, second] = slots;
  if (first == null && second == null) {
    if (!unused) throw new StoreCorruptionError("The epoch file holds no valid identity");
    return { identity: EMPTY_IDENTITY, slot: 0 };
  }
  if (first != null && second != null) {
    if (first.generation === second.generation && !sameIdentity(first, second))
      throw new StoreCorruptionError("Conflicting native fence identities");
    const older = first.generation < second.generation ? first : second,
      newer = older === first ? second : first;
    if (older.epoch > newer.epoch) throw new StoreCorruptionError("Native fence epoch regressed");
  }
  return first != null && (second == null || first.generation >= second.generation)
    ? { identity: first, slot: 1 }
    : { identity: second ?? EMPTY_IDENTITY, slot: 0 };
}
function readIdentity(file: SyncFile, unused: boolean): { identity: OwnerIdentity; slot: number } {
  const size = file.getSize();
  return chooseIdentity(
    [0, 1].map((slot) =>
      decodeOwnerIdentity(
        readAll(
          file,
          slot * EPOCH_SLOT_BYTES,
          Math.min(OWNER_IDENTITY_BYTES, Math.max(0, size - slot * EPOCH_SLOT_BYTES)),
        ),
      ),
    ),
    unused,
  );
}
function writeIdentity(
  file: SyncFile,
  expected: OwnerIdentity,
  next: OwnerIdentity,
  unused: boolean,
): void {
  const current = readIdentity(file, unused);
  requireIdentity(current.identity, expected);
  file.write(encodeOwnerIdentity(next), { at: current.slot * EPOCH_SLOT_BYTES });
  file.flush();
}

/** Only an unused store may recover a torn first fence as virtual identity zero. */
async function existingUnused(directory: OpfsDirectoryLike): Promise<boolean> {
  for (const name of ["log", "data", "root-0", "root-1"]) {
    let handle: OpfsFileHandleLike;
    try {
      handle = await directory.getFileHandle(name, { create: false });
    } catch (error) {
      if (errorName(error) === "NotFoundError") continue;
      throw error;
    }
    if (handle.getFile !== undefined) {
      if ((await handle.getFile()).size !== 0) return false;
    } else {
      const file = await handle.createSyncAccessHandle();
      try {
        if (file.getSize() !== 0) return false;
      } finally {
        closeAll([file]);
      }
    }
  }
  return true;
}

/**
 * One read-only Blob snapshot of a store file: its size and the bounded root/header bytes the
 * pre-fence checks read. `null` for a missing file; `"raw"` for a trusted storage-kit adapter
 * handle without `getFile`.
 */
type FileSnapshot =
  | null
  | "raw"
  | { readonly size: number; readonly root: Uint8Array | null; readonly slots: Uint8Array[] };

/** The files a pre-fence inspection reads, in the order their checks run. */
const SNAPSHOT_FILES = ["root-0", "root-1", "log", "epoch", "data"] as const;

async function snapshotFile(
  directory: OpfsDirectoryLike,
  name: (typeof SNAPSHOT_FILES)[number],
): Promise<FileSnapshot> {
  let handle: OpfsFileHandleLike;
  try {
    handle = await directory.getFileHandle(name, { create: false });
  } catch (error) {
    if (errorName(error) === "NotFoundError") return null;
    throw error;
  }
  if (handle.getFile === undefined) return "raw";
  const file = await handle.getFile();
  const slices = (step: number, length: number): Promise<Uint8Array[]> =>
    Promise.all(
      [0, 1].map(
        async (slot) =>
          new Uint8Array(await file.slice(slot * step, slot * step + length).arrayBuffer()),
      ),
    );
  switch (name) {
    case "root-0":
    case "root-1":
      return {
        size: file.size,
        root:
          file.size === 0 || file.size > ROOT_SLOT_MAX_BYTES
            ? null
            : new Uint8Array(await file.arrayBuffer()),
        slots: [],
      };
    case "epoch":
      return {
        size: file.size,
        root: null,
        slots: await slices(EPOCH_SLOT_BYTES, OWNER_IDENTITY_BYTES),
      };
    case "log":
      return {
        size: file.size,
        root: null,
        slots: await slices(LOG_HEADER_SLOT_BYTES, LOG_HEADER_SLOT_BYTES),
      };
    case "data":
      return { size: file.size, root: null, slots: [] };
  }
}

/**
 * The pre-fence inspection: native Blob snapshots read only bounded root/header bytes before
 * missing files are created, then the durable owner identity. Every file is snapshotted once and
 * in parallel (each `getFile` is a platform round trip, slow on mobile flash); the checks then run
 * in the order a sequential read would have failed them. Payload roots stay opaque to storage;
 * taking the owner fence still precedes semantic replay.
 */
async function inspectSnapshots(directory: OpfsDirectoryLike): Promise<OwnerIdentity> {
  const settled = await Promise.allSettled(
    SNAPSHOT_FILES.map((name) => snapshotFile(directory, name)),
  );
  const snapshots = new Map<string, FileSnapshot>();
  const checks = new FormatChecks();
  for (const [index, name] of SNAPSHOT_FILES.entries()) {
    const result = settled[index];
    if (result === undefined) continue;
    if (result.status === "rejected") {
      // `data` is read only for an existing epoch's unused check, after the format checks.
      if (name === "data") continue;
      checks.fail(result.reason); // A readable sibling's newer format still outranks it.
      continue;
    }
    snapshots.set(name, result.value);
  }
  // An object, not locals: the checks below update it from inside `checks.run` closures.
  const seen = { oversizedRoot: false, validRoots: 0, nonEmptyInvalidRoots: 0, logHasData: false };
  for (const name of ["root-0", "root-1", "log", "epoch"] as const) {
    const snapshot = snapshots.get(name) ?? null;
    if (snapshot === null || snapshot === "raw") continue; // Raw: trusted storage-kit adapters.
    checks.run(() => {
      if (name === "root-0" || name === "root-1") {
        if (snapshot.size > ROOT_SLOT_MAX_BYTES) {
          seen.oversizedRoot = true;
          seen.nonEmptyInvalidRoots++;
          return;
        }
        if (snapshot.root === null) return;
        if (decodeRootSlot(snapshot.root, true) !== null) seen.validRoots++;
        else seen.nonEmptyInvalidRoots++;
      } else if (name === "epoch") {
        // Both slots: a newer identity in the second outranks damage in the first.
        for (const bytes of snapshot.slots) checks.run(() => decodeOwnerIdentity(bytes));
      } else {
        const logSlots: [Uint8Array | null, Uint8Array | null] = [
          snapshot.slots[0] ?? null,
          snapshot.slots[1] ?? null,
        ];
        checkLogHeaderSlots(logSlots);
        if (
          snapshot.size > 2 * LOG_HEADER_SLOT_BYTES ||
          logSlots.some((slot) => slot?.some((byte) => byte !== 0) === true)
        )
          seen.logHasData = true;
      }
    });
  }
  checks.finish();
  if (seen.validRoots === 0) {
    if (seen.oversizedRoot) throw new StoreCorruptionError("Root slot exceeds 1 MiB payload");
    if (seen.nonEmptyInvalidRoots === 2)
      throw new StoreCorruptionError("Both root slots are corrupt");
    if (seen.nonEmptyInvalidRoots > 0 && seen.logHasData)
      throw new StoreCorruptionError("Root slot is corrupt while durable WAL exists");
  }
  // A missing log under a valid root is refused only by the in-lock checks (`checkOpenedFormats`),
  // still before any file is created or the epoch advances: this snapshot may be stale, and the
  // handles may then show a newer root, which must refuse as `DurableFormatError` instead.
  const epoch = snapshots.get("epoch") ?? null;
  if (epoch === null) return EMPTY_IDENTITY;
  const dataResult = settled[SNAPSHOT_FILES.indexOf("data")];
  if (dataResult?.status === "rejected") throw dataResult.reason;
  const used = ["log", "data", "root-0", "root-1"].map((name) =>
    name === "data"
      ? dataResult?.status === "fulfilled"
        ? dataResult.value
        : null
      : (snapshots.get(name) ?? null),
  );
  const unused = used.some((snapshot) => snapshot === "raw")
    ? await existingUnused(directory)
    : used.every((snapshot) => snapshot === null || (snapshot !== "raw" && snapshot.size === 0));
  if (epoch !== "raw") {
    return chooseIdentity(
      epoch.slots.map((bytes) => decodeOwnerIdentity(bytes)),
      unused,
    ).identity;
  }
  const file = await (
    await directory.getFileHandle("epoch", { create: false })
  ).createSyncAccessHandle();
  try {
    return readIdentity(file, unused).identity;
  } finally {
    closeAll([file]);
  }
}

/**
 * Opens one sync handle per name, all at once: each `getFileHandle` + `createSyncAccessHandle` is
 * a platform round trip (0.2–12 ms, more on mobile flash), and opening nine in sequence put their
 * sum on every acquisition. Every handle that opens is pushed onto `handles` before any failure is
 * rethrown, so the caller's cleanup closes it (a leaked handle blocks every later owner); the
 * failure thrown is the first in `names` order, the one a sequential open would have met. Without
 * `create`, a missing file is `null`.
 */
async function openHandles(
  directory: OpfsDirectoryLike,
  names: readonly string[],
  create: boolean,
  handles: SyncFile[],
): Promise<Array<SyncFile | null>> {
  const { opened, failure } = await openEachHandle(directory, names, create, handles);
  if (failure !== null) throw failure.error;
  return opened;
}

/**
 * `openHandles` without throwing: every handle that opened (pushed onto `handles`), each name's
 * handle or `null` (missing, or failed), which names failed, and the first failure in `names`
 * order. The existing files' format checks run over the handles that did open, so a newer format
 * beside a handle that failed still refuses as `DurableFormatError`.
 */
async function openEachHandle(
  directory: OpfsDirectoryLike,
  names: readonly string[],
  create: boolean,
  handles: SyncFile[],
): Promise<{
  readonly opened: Array<SyncFile | null>;
  readonly failed: ReadonlySet<string>;
  readonly failure: { readonly error: unknown } | null;
}> {
  const settled = await Promise.allSettled(
    names.map(async (name): Promise<SyncFile | null> => {
      let file: OpfsFileHandleLike;
      try {
        file = await directory.getFileHandle(name, { create });
      } catch (error) {
        if (!create && errorName(error) === "NotFoundError") return null;
        throw error;
      }
      return file.createSyncAccessHandle();
    }),
  );
  for (const result of settled)
    if (result.status === "fulfilled" && result.value !== null) handles.push(result.value);
  const failed = new Set<string>();
  let failure: { readonly error: unknown } | null = null;
  for (const [index, result] of settled.entries())
    if (result.status === "rejected") {
      failed.add(names[index] ?? "");
      failure ??= { error: result.reason };
    }
  return {
    opened: settled.map((result) => (result.status === "fulfilled" ? result.value : null)),
    failed,
    failure,
  };
}

/** Bytes of the log's two header slots: what every published root requires to exist. */
const LOG_HEADER_REGION = 2 * LOG_HEADER_SLOT_BYTES;

/**
 * A published root names a log: the engine initializes the log's header region before it
 * publishes its first root and never shrinks the log below it. A missing or shorter log under a
 * valid root is damage (the root's WAL tail is gone), refused before any file is created or the
 * epoch advances; recreating it would reopen the database without its committed log.
 */
function requirePublishedLog(size: number | null): void {
  if (size === null)
    throw new StoreCorruptionError(
      "The OPFS log file is missing while a published root exists; refusing to recreate it",
    );
  if (size < LOG_HEADER_REGION)
    throw new StoreCorruptionError(
      `The OPFS log file holds ${String(size)} bytes, less than its ${String(LOG_HEADER_REGION)}-byte header region, while a published root exists`,
    );
}

/**
 * The in-lock format checks over the existing files' own handles (the same checks, in the same
 * precedence, as `inspectSnapshots`); returns the existing files by name.
 */
function checkOpenedFormats(
  opened: ReadonlyArray<SyncFile | null>,
  failed: ReadonlySet<string> = new Set(),
): { readonly existing: Map<string, SyncFile>; readonly rootWriter: number | null } {
  const existing = new Map<string, SyncFile>();
  const checks = new FormatChecks();
  // An object, not locals: the checks below update it from inside `checks.run` closures.
  const seen = {
    oversizedRoot: false,
    validRoots: 0,
    nonEmptyInvalidRoots: 0,
    logHasData: false,
    current: null as { readonly sequence: number; readonly writer: number } | null,
  };
  for (const [index, name] of OPFS_FILE_NAMES.entries()) {
    const handle = opened[index];
    if (handle == null) continue;
    existing.set(name, handle);
    checks.run(() => {
      if (name.startsWith("root-")) {
        const length = handle.getSize();
        if (length > ROOT_SLOT_MAX_BYTES) {
          seen.oversizedRoot = true;
          seen.nonEmptyInvalidRoots++;
          return;
        }
        if (length === 0) return;
        const bytes = readAll(handle, 0, length);
        const slot = decodeRootSlot(bytes, true);
        if (slot === null) {
          seen.nonEmptyInvalidRoots++;
          return;
        }
        seen.validRoots++;
        if (seen.current === null || slot.sequence > seen.current.sequence)
          seen.current = {
            sequence: slot.sequence,
            writer: new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(
              20,
              true,
            ),
          };
      } else if (name === "epoch") {
        for (const slot of [0, 1]) {
          checks.run(() => {
            const start = slot * EPOCH_SLOT_BYTES;
            decodeOwnerIdentity(
              readAll(
                handle,
                start,
                Math.min(OWNER_IDENTITY_BYTES, Math.max(0, handle.getSize() - start)),
              ),
            );
          });
        }
      } else if (name === "log") {
        const logSize = handle.getSize();
        // Each slot is read on its own, and the slots that read are decoded before any read
        // failure is thrown: a failed read of one (a zero-progress read, say) never hides the
        // other's newer format, in either slot order. An unread slot counts as absent.
        const logSlots: [Uint8Array | null, Uint8Array | null] = [null, null];
        const readFailures: Array<() => void> = [];
        for (const slot of [0, 1] as const) {
          const start = slot * LOG_HEADER_SLOT_BYTES;
          try {
            logSlots[slot] = readAll(
              handle,
              start,
              Math.min(LOG_HEADER_SLOT_BYTES, Math.max(0, logSize - start)),
            );
          } catch (error) {
            if (error instanceof DurableFormatError) throw error;
            readFailures.push(() => {
              throw error;
            });
          }
        }
        inspectEvery([...readFailures, () => checkLogHeaderSlots(logSlots)]);
        if (
          logSize > 2 * LOG_HEADER_SLOT_BYTES ||
          logSlots.some((slot) => slot?.some((byte) => byte !== 0) === true)
        )
          seen.logHasData = true;
      }
    });
  }
  checks.finish();
  if (seen.validRoots === 0) {
    if (seen.oversizedRoot) throw new StoreCorruptionError("Root slot exceeds 1 MiB payload");
    if (seen.nonEmptyInvalidRoots === 2)
      throw new StoreCorruptionError("Both root slots are corrupt");
    if (seen.nonEmptyInvalidRoots > 0 && seen.logHasData)
      throw new StoreCorruptionError("Root slot is corrupt while durable WAL exists");
  } else if (!failed.has("log")) {
    requirePublishedLog(existing.get("log")?.getSize() ?? null);
  }
  return { existing, rootWriter: seen.current?.writer ?? null };
}

/**
 * WebKit's OPFS backend sporadically fails an operation with `UnknownError` ("for an unknown
 * transient reason") under handle churn. Acquisition retries it after these delays (ms), only in
 * its read-only phase: Blob inspection, and `openFiles` before its first mutation, which closes
 * every handle it opened on failure. Persistence past the budget propagates.
 */
export const OPFS_TRANSIENT_RETRY_DELAYS_MS: readonly number[] = [5, 25];

const isTransientOpfsError = (error: unknown): boolean => errorName(error) === "UnknownError";

/**
 * Opens every file's handle in parallel and advances the epoch; on any failure closes every handle
 * it opened, then throws (quota failures as `StoreQuotaError`), so a retry finds the files free.
 */
async function openFiles(
  directory: OpfsDirectoryLike,
  location: string,
  expected: OwnerIdentity,
  next: OwnerIdentity,
  beforeMutation: () => void,
): Promise<OpenFiles> {
  const handles: SyncFile[] = [];
  try {
    // Own and validate existing files BEFORE creating missing files. A departing owner may
    // have replaced a root since the Blob snapshot; a partial future tree must stay partial.
    // The directory walk and the existing files' handles run together: both only read, and every
    // handle that opened is closed below if either fails.
    const [entries, opened] = await Promise.allSettled([
      scanOpfsEntries(directory, location, OPFS_FILE_NAMES),
      openEachHandle(directory, OPFS_FILE_NAMES, false, handles),
    ]);
    const { existing, rootWriter } = orderRefusals(
      entries,
      opened.status === "rejected" ? opened : checkAfterOpen(opened.value),
    );
    const unused = ["log", "data", "root-0", "root-1"].every(
      (name) => (existing.get(name)?.getSize() ?? 0) === 0,
    );
    let epochFile = existing.get("epoch");
    beforeMutation();
    if (epochFile === undefined) {
      if (!unused) throw new StoreCorruptionError("A used store has no native fence");
      requireIdentity(EMPTY_IDENTITY, expected);
      const file = await directory.getFileHandle("epoch", { create: true });
      epochFile = await file.createSyncAccessHandle();
      handles.push(epochFile);
      existing.set("epoch", epochFile);
    }
    // The durable identity is recorded before any other file is created or changed.
    // Pre-allocate both 512-byte epoch slots at initial creation so reopens near quota never fail
    // trying to grow `epoch` from 40 B to 552 B. Written as zeros, not only sized: a browser may
    // charge a sparse file for its bytes when they are first written, and a full disk would then
    // refuse the next owner its identity.
    beforeMutation();
    const mappedEpoch = new QuotaMappedFile(epochFile, () => false);
    if (epochFile.getSize() === 0) {
      try {
        mappedEpoch.write(new Uint8Array(2 * EPOCH_SLOT_BYTES), { at: 0 });
      } catch (error) {
        epochFile.truncate(0); // Unsized again, so the next open reserves both slots.
        throw error;
      }
    }
    writeIdentity(mappedEpoch, expected, next, unused);
    const missing = OPFS_FILE_NAMES.filter((name) => !existing.has(name));
    const created = await openHandles(directory, missing, true, handles);
    for (const [index, name] of missing.entries()) {
      const handle = created[index];
      if (handle != null) existing.set(name, handle);
    }
    const ordered = OPFS_FILE_NAMES.map((name) => {
      const handle = existing.get(name);
      if (handle === undefined) throw new Error(`OPFS file "${name}" did not open`);
      return handle;
    });
    const [log, data, root0, root1, scratch, , metadata, metadataIndex, spillMetadata] =
      ordered as [
        SyncFile,
        SyncFile,
        SyncFile,
        SyncFile,
        SyncFile,
        SyncFile,
        SyncFile,
        SyncFile,
        SyncFile,
      ];
    return {
      files: { log, data, roots: [root0, root1], metadata, metadataIndex, spillMetadata },
      scratch,
      identity: next,
      rootWriter,
      epochFile: new QuotaMappedFile(epochFile, () => false),
      handles,
    };
  } catch (error) {
    closeAll(handles);
    throw error;
  }
}

/**
 * Governed writeback scratch cache over OPFS `FileScratch`.
 *
 * Uses the evictable payload (`IdbScratchCache`) and allocator-metadata (`IdbMetadataCache`)
 * caches under the owner governor's `registerCache` contract so short-lived modify spools and
 * target-set spills stay in bounded memory without hitting synchronous OPFS handles, while still
 * evicting cleanly to `spill` / `spill-meta` whenever the cache cap is exceeded or memory
 * pressure asks to evict.
 */
class OpfsScratch implements ScratchSpace {
  readonly #lease: OpfsLease;
  readonly #raw: FileScratch;
  readonly #cache: IdbScratchCache;
  #metadataCache: IdbMetadataCache | null = null;
  #diskTouched = false;

  constructor(
    lease: OpfsLease,
    raw: FileScratch,
    register: (cache: EvictableCacheLike) => CacheMemory,
  ) {
    this.#lease = lease;
    this.#raw = raw;
    const guard = () => {
      lease.guard();
    };
    this.#cache = new IdbScratchCache(
      {
        writeBatch: async (items, nativeSettled) => {
          try {
            if (items.length > 0) this.#diskTouched = true;
            for (const item of items) await raw.write(item.offset, item.bytes);
          } finally {
            nativeSettled();
          }
        },
        readInto: (offset, target) => raw.readInto(offset, target),
        idbEnd: async () => {
          guard();
          return lease.scratchFile.getSize();
        },
        release: (ranges) => raw.release(ranges),
        truncate: async (size) => {
          await raw.truncate(size);
          if (size <= 0) this.#diskTouched = false;
        },
        disposeBacking: async () => undefined,
      },
      register,
      guard,
      lease.signal,
    );
  }

  metadata(): ScratchMetadata {
    const register = this.#lease.registerCache;
    if (register === null) return this.#raw.metadata();
    if (this.#metadataCache === null) {
      const rawMeta = this.#raw.metadata();
      const metaFile = this.#lease.files.spillMetadata;
      const guard = () => {
        this.#lease.guard();
      };
      this.#metadataCache = new IdbMetadataCache(
        {
          validate: (page, bytes) => {
            if (!Number.isSafeInteger(page) || page < 0 || bytes.byteLength !== DATA_ALIGN)
              throw new RangeError("Invalid scratch metadata page");
          },
          load: async (page, target) => {
            await rawMeta.read(page, target);
            return target.byteLength;
          },
          read: (page, target) => rawMeta.read(page, target),
          write: (page, bytes) => rawMeta.write(page, bytes),
          writeRetained: async (page, bytes, nativeSettled) => {
            try {
              await rawMeta.write(page, bytes);
            } finally {
              nativeSettled();
            }
          },
          reset: async () => {
            guard();
            if (metaFile !== undefined && metaFile.getSize() > 0) metaFile.truncate(0);
          },
        },
        register,
        guard,
        this.#lease.signal,
      );
    }
    const cache = this.#metadataCache;
    return {
      read: (page, target) => cache.read(page, target),
      write: (page, bytes) => cache.write(page, bytes),
      reset: () => cache.reset(),
    };
  }

  write(offset: number, bytes: Uint8Array): Promise<void> {
    return this.#cache.write(offset, bytes);
  }

  readInto(offset: number, target: Uint8Array): Promise<void> {
    return this.#cache.readInto(offset, target);
  }

  release(ranges: readonly DataRange[]): Promise<void> {
    return this.#cache.release(ranges);
  }

  async truncate(size: number): Promise<void> {
    await this.#cache.truncate(size);
    if (size <= 0 && this.#diskTouched && !this.#lease.signal.aborted) {
      await this.#raw.truncate(0);
      this.#diskTouched = false;
    }
  }

  async dispose(): Promise<void> {
    await this.#cache.dispose();
    if (this.#metadataCache !== null && !this.#lease.signal.aborted) {
      await this.#metadataCache.reset().catch(() => undefined);
    }
  }
}

/** The OPFS `StorageBackend`: handle fence, scratch file, quota errors mapped by name. */
export function createOpfsBackend(options: OpfsBackendOptions): StorageBackend {
  const leases = new WeakSet<OpfsLease>();
  const own = (lease: OwnerLease): OpfsLease => {
    if (!(lease instanceof OpfsLease) || !leases.has(lease))
      throw new TypeError("The lease was not acquired from this backend");
    return lease;
  };
  async function openSession(
    lease: OwnerLease,
    accounting?: StorageSessionAccounting,
  ): Promise<StoreSession> {
    const owned = own(lease);
    owned.guard();
    if (accounting !== undefined && owned.registerCache === null)
      owned.registerCache = accounting.registerCache;
    const guard = () => {
      owned.guard();
    };
    const session = new FileStoreSession(
      owned.files,
      owned.epoch,
      guard,
      owned.publication,
      estimatedRoom,
    );
    // Every ordinary open runs the automatic upgrade (a no-op without I/O on a current store).
    await upgradeNativeStoreOnOpen({
      state: owned.formatState,
      session,
      guard,
      signal: owned.signal,
    });
    return session;
  }
  const backend: StorageBackend = {
    fence: "handle",
    async acquire(acquire: AcquireOptions = {}): Promise<OwnerLease> {
      const timeoutMs = acquire.timeoutMs ?? DEFAULT_ACQUIRE_TIMEOUT_MS;
      const acquireDeadline = Date.now() + timeoutMs;
      const readInspect = async (): Promise<OwnerIdentity> => {
        // Both only read. 0.x data first, then another version's format, then unknown entries.
        const [entries, identity] = await Promise.allSettled([
          scanOpfsEntries(options.directory, options.name, OPFS_FILE_NAMES),
          inspectSnapshots(options.directory),
        ]);
        return orderRefusals(entries, identity);
      };
      let lastBusyError: unknown = null;
      /** Waits out one transient `UnknownError`, or returns false when the budget is spent. */
      const retryTransient = async (
        error: unknown,
        attempt: { count: number },
        deadline: number,
      ): Promise<boolean> => {
        const wait = OPFS_TRANSIENT_RETRY_DELAYS_MS[attempt.count];
        if (!isTransientOpfsError(error) || wait === undefined || Date.now() + wait > deadline)
          return false;
        attempt.count++;
        await new Promise<void>((resolve) => {
          setTimeout(resolve, wait);
        });
        return true;
      };
      const inspect = async (): Promise<OwnerIdentity> => {
        let delay = 1;
        const transient = { count: 0 };
        for (;;) {
          try {
            const identity = await readInspect();
            lastBusyError = null;
            return identity;
          } catch (error) {
            // Inspection only reads, so a transient failure is always safe to repeat.
            if (await retryTransient(error, transient, acquireDeadline)) continue;
            if (!isBusyError(error)) throw error;
            lastBusyError = error;
            // Some engines deny even read-only Blob snapshots while a SAH is held. A names
            // snapshot supplies only the immutable target hint; owned handles still do the CAS.
            const held = await options.locks.query?.();
            const hinted = identityFromNames(options.name, held ?? []);
            if (hinted !== undefined) {
              lastBusyError = null;
              return hinted;
            }
            if (Date.now() + delay > acquireDeadline) {
              throw acquire.steal === true || held === undefined
                ? new OwnerUnresponsiveError(timeoutMs)
                : new StoreLockedError(options.name, timeoutMs, { cause: error });
            }
            await new Promise<void>((resolve) => {
              setTimeout(resolve, delay);
            });
            delay = Math.min(delay * 2, 100);
          }
        }
      };
      let authority: NativeAuthority;
      let opened: OpenFiles;
      try {
        ({ authority, opened } = await acquireNative(
          options.locks,
          options.name,
          inspect,
          async (expected, next, deadline) => {
            const beforeMutation = () => {
              if (Date.now() > deadline) throw new OwnerUnresponsiveError(timeoutMs);
            };
            let delay = 1;
            const transient = { count: 0 };
            for (;;) {
              // No Blob re-inspection before the first attempt: `openFiles` re-validates every
              // format under the handles, and its epoch compare-and-swap refuses any identity but
              // `expected` before anything is written. A busy attempt re-inspects below.
              beforeMutation();
              const attempt = { mutating: false };
              try {
                const files = await openFiles(
                  options.directory,
                  options.name,
                  expected,
                  next,
                  () => {
                    beforeMutation();
                    attempt.mutating = true;
                  },
                );
                lastBusyError = null;
                return files;
              } catch (error) {
                // Before its first mutation `openFiles` has only opened (and closed) handles, so a
                // transient failure there is repeated as it is. After it, the epoch may have
                // moved: the failure propagates rather than meeting a compare-and-swap it lost.
                if (!attempt.mutating && (await retryTransient(error, transient, deadline)))
                  continue;
                if (!isBusyError(error)) throw error;
                lastBusyError = error;
                // A busy open can outlive the pre-fence snapshot while a healthy owner recovers.
                requireIdentity(await inspect(), expected);
                if (Date.now() + delay > deadline) {
                  throw acquire.steal === true
                    ? new OwnerUnresponsiveError(timeoutMs)
                    : new StoreLockedError(options.name, timeoutMs, { cause: error });
                }
                await new Promise<void>((resolve) => {
                  setTimeout(resolve, delay);
                });
                delay = Math.min(delay * 2, 100);
              }
            }
          },
          (files) => closeAll(files.handles),
          acquire,
        ));
      } catch (error) {
        if (
          error instanceof OwnerUnresponsiveError &&
          lastBusyError !== null &&
          acquire.steal !== true
        ) {
          const held = await options.locks.query?.();
          if (held !== undefined && identityFromNames(options.name, held) === undefined) {
            throw new StoreLockedError(options.name, timeoutMs, { cause: lastBusyError });
          }
        }
        throw error;
      }
      const lease = new OpfsLease(authority, opened, options.observe ?? null);
      leases.add(lease);
      return lease;
    },
    async open(lease: OwnerLease): Promise<StoreSession> {
      return openSession(lease);
    },
    scratch(lease: OwnerLease): ScratchSpace {
      const owned = own(lease);
      const raw = new FileScratch(
        owned.scratchFile,
        () => {
          owned.guard();
        },
        owned.files.spillMetadata,
      );
      return owned.registerCache === null ? raw : new OpfsScratch(owned, raw, owned.registerCache);
    },
  };
  registerAccountingOpener(backend, (lease, accounting) => openSession(lease, accounting));
  return backend;
}

/** The 1.0 OPFS root subdirectory; 0.x stores live under `minnowdb/` and are never touched here. */
export const OPFS_NAMESPACE = "minnow-core";

/** Minimal OPFS root handle shape used to delete a 1.0 database directory. */
export interface OpfsRootDirectoryLike {
  getDirectoryHandle(
    name: string,
    options?: { create?: boolean },
  ): Promise<{
    removeEntry(name: string, options?: { recursive?: boolean }): Promise<void>;
  }>;
}

export { DEFAULT_DELETE_IN_USE_TIMEOUT_MS, type DeleteLockManagerLike };

export interface DeleteOpfsDatabaseOptions {
  /** OPFS root directory; defaults to `navigator.storage.getDirectory()`. */
  readonly root?: OpfsRootDirectoryLike;
  /** Web Locks manager used to serialize deletions and refuse while an owner lock is held. */
  readonly locks?: DeleteLockManagerLike;
  /** How long to wait for a closing owner before refusing (default: 1 second). */
  readonly inUseTimeoutMs?: number;
  /** Optional abort signal checked before platform access and before deletion. */
  readonly signal?: AbortSignal;
}

/** Internal unlocked OPFS removal used by `deleteOpfsDatabase` and `select.ts:deleteDatabase`. */
export async function removeOpfsDatabaseUnlocked(
  encoded: string,
  root: OpfsRootDirectoryLike,
  signal?: AbortSignal,
): Promise<void> {
  signal?.throwIfAborted();
  let namespace: {
    removeEntry(entryName: string, opts?: { recursive?: boolean }): Promise<void>;
  };
  try {
    namespace = await root.getDirectoryHandle(OPFS_NAMESPACE, { create: false });
  } catch (error) {
    if (errorName(error) === "NotFoundError") return;
    throw error;
  }
  signal?.throwIfAborted();
  try {
    await answered(namespace.removeEntry(encoded, { recursive: true }), "unknown");
  } catch (error) {
    if (errorName(error) === "NotFoundError") return;
    throw error;
  }
}

/**
 * Deletes a 1.0 OPFS database (`minnow-core/<encoded>`). Validates the name before touching the
 * platform, coordinates via Web Locks to refuse while an owner is open, succeeds idempotently when
 * absent, and never touches the 0.x `minnowdb/` namespace.
 */
export async function deleteOpfsDatabase(
  name: string,
  options: DeleteOpfsDatabaseOptions = {},
): Promise<void> {
  const encoded = encodeStoreName(name);
  options.signal?.throwIfAborted();
  await withExclusiveDeleteLock(
    name,
    {
      ...(options.locks === undefined ? {} : { locks: options.locks }),
      ...(options.inUseTimeoutMs === undefined ? {} : { inUseTimeoutMs: options.inUseTimeoutMs }),
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    },
    async () => {
      let root: OpfsRootDirectoryLike;
      if (options.root !== undefined) {
        root = options.root;
      } else {
        const storage = (
          globalThis as { navigator?: { storage?: { getDirectory?: () => Promise<unknown> } } }
        ).navigator?.storage;
        if (typeof storage?.getDirectory !== "function") return;
        root = (await answered(storage.getDirectory(), "none")) as OpfsRootDirectoryLike;
      }
      await removeOpfsDatabaseUnlocked(encoded, root, options.signal);
    },
  );
}

/** The slice of `navigator.locks` the adapter uses. */
export interface WebLocksLike {
  query?(): Promise<{ held?: ReadonlyArray<{ name?: string }> }>;
  request(
    name: string,
    options: { steal?: boolean; signal?: AbortSignal },
    callback: (lock: unknown) => Promise<void>,
  ): Promise<unknown>;
}

/**
 * `navigator.locks` as a `LockManagerLike`. The lock is held while the request's callback
 * promise is pending; `release` settles it. A steal makes the holder's request reject with
 * `AbortError` after the grant, which aborts `lost`. (`steal` and `signal` cannot be combined in
 * the platform API, so a stealing request is not cancellable; it is granted at once anyway.)
 */
export function webLocks(locks: WebLocksLike): LockManagerLike {
  return {
    ...(locks.query === undefined
      ? {}
      : {
          query: async () =>
            (await locks.query?.())?.held?.flatMap(({ name }) =>
              name === undefined ? [] : [name],
            ) ?? [],
        }),
    request(name, { steal, signal }) {
      return new Promise<HeldLock>((resolve, reject) => {
        // Handed to the lock's holder: a plain controller, followed by the engine through its
        // owned signal (#84 round 6 review, P2: this adapter still handed out an owned one).
        const lost = new AbortController();
        let granted = false;
        let release!: () => void;
        const held = new Promise<void>((done) => {
          release = done;
        });
        locks
          .request(
            name,
            steal === true ? { steal: true } : signal === undefined ? {} : { signal },
            () => {
              granted = true;
              resolve({ lost: lost.signal, release });
              return held;
            },
          )
          .catch((error: unknown) => {
            if (granted) lost.abort(error);
            else reject(error instanceof Error ? error : new Error(String(error)));
          });
      });
    },
  };
}
