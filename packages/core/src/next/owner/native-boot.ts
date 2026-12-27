/** The engine's composition for local and worker owners. Backend selection/namespace preflight belongs to the storage adapter. */
import { ownedSignal } from "../signals.js";
import {
  DATA_ALIGN,
  OwnershipLostError,
  StoreCorruptionError,
  type ScratchSpace,
  type StorageBackend,
  type OwnerLease,
  type StoreSession,
} from "../storage/contract.js";
import { FIXED_CACHE_BYTES } from "../storage/page-cache.js";
import { ROOT_BANK_BYTES } from "../storage/root-memory.js";
import { METADATA_WORKSPACE_BYTES } from "../storage/metadata-journal.js";
import { ROOT_SLOT_MAX_BYTES } from "../durable-format.js";
import {
  returnIdleOnReclaim,
  type Grant,
  type MemoryGovernor,
  type WaitingHoldings,
} from "../memory/governor.js";
import { Governor, holderChain, waitOnly } from "../memory/governor.js";
import { SpaceFailedError, type CacheMemory, type ExtentSpace } from "../storage/extents.js";
import {
  failedForSpace,
  forRequest,
  quotaRefusal,
  storageUnresponsive,
  StoreQuotaError,
  type StorageUnresponsiveError,
} from "../storage-errors.js";
import { openBackendSession } from "../storage/session-accounting.js";
import { openExtentSpace } from "../storage/space.js";
import { listedRootExtents, reachableExtents } from "../format/reachable.js";
import { openWritePath, WritePathImpl } from "../write/engine.js";
import { exportSnapshot } from "../write/snapshot-capture.js";
import { loadSnapshot, validateSnapshotScope } from "../write/snapshot-load.js";
import { snapshotSpoolGrants, spoolSnapshotInput } from "../write/snapshot-source.js";
import { SnapshotScopeError } from "../snapshot-errors.js";
import { createLowerer } from "../lower/create.js";
import { evalConstScalar } from "./const-eval.js";
import { directChunkReads } from "../exec/scan.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { ScratchSpillService } from "../spill/scratch-spill.js";
import { SCRATCH_OWNER_BYTES, SCRATCH_OWNER_PAGES } from "../spill/scratch-ranges.js";
import type { SpillService } from "../spill/contract.js";
import { composeEngine, type CatalogOwnerEngine } from "./compose.js";
import type { OwnerEngine } from "./engine.js";
import { isFatalWriteFailure } from "./errors.js";
import { SNAPSHOT_TRANSFER_BYTES } from "./snapshot-api.js";
import { createSnapshotCheckValidator, createSnapshotFtsRenderer } from "./snapshot-check.js";
import type { OwnerSnapshotOperations } from "./snapshot-connection.js";
import {
  importAnswer,
  published,
  rootSequence,
  type ImportFaults,
  type Publication,
} from "./snapshot-import-outcome.js";
import { fullStorageTiming, notBefore } from "./full-storage-timing.js";
import { OwnerServer, type ServerPort } from "./server.js";
import { MIN_PROTOCOL_VERSION, PROTOCOL_VERSION } from "./protocol.js";
import {
  startOwnerHost,
  type OwnerEngineFactory,
  type OwnerHostInit,
  type OwnerHostDeps,
  type StorageFullWatch,
} from "./host.js";
/** The default owner memory cap (256 MiB). Never an unbounded/null fallback. */
export const DEFAULT_MEMORY_LIMIT_BYTES = 256 * 1024 * 1024;

/**
 * The owner memory cap when `memoryLimitBytes` is omitted. `DEFAULT_MEMORY_LIMIT_BYTES` unless the
 * platform reports a low-memory device (`navigator.deviceMemory`, in GiB; Chromium reports it in
 * windows and workers, rounded to 0.25–8): 64 MiB at 2 GiB or less, 128 MiB at 4 GiB or less, so a
 * phone keeps headroom for the page and the JavaScript heap. Without the report (Node, Firefox,
 * Safari) it is `DEFAULT_MEMORY_LIMIT_BYTES`.
 */
export function defaultMemoryLimitBytes(
  deviceMemory: unknown = (globalThis as { navigator?: { deviceMemory?: unknown } }).navigator
    ?.deviceMemory,
): number {
  if (typeof deviceMemory !== "number" || !(deviceMemory > 0)) return DEFAULT_MEMORY_LIMIT_BYTES;
  if (deviceMemory <= 2) return 64 * 1024 * 1024;
  if (deviceMemory <= 4) return 128 * 1024 * 1024;
  return DEFAULT_MEMORY_LIMIT_BYTES;
}

/** Default `keyForwardRetentionMs`: 10 days. */
export const DEFAULT_KEY_FORWARD_RETENTION_MS = 864_000_000;

export interface OwnerBootOptions {
  readonly backend: StorageBackend;
  /**
   * Memory cap in bytes. Defaults to 256 MiB, or less on a device that reports little memory:
   * 128 MiB at 4 GiB or less, 64 MiB at 2 GiB or less.
   */
  readonly memoryLimitBytes?: number;
  readonly durability?: "strict" | "relaxed";
  /** Optional IndexedDB backend configuration threaded to `chooseBackend` / backend factories. */
  readonly indexeddb?: {
    readonly durability?: "strict" | "relaxed";
  };
  readonly transactionIdleTimeoutMs?: number;
  /**
   * How long an old primary key still names its row after a rekey or a merge, in milliseconds:
   * 864,000,000 (10 days) by default. 0 turns forwarding off: old keys are neither recorded nor
   * followed. The owner that runs a rekey uses its own value, and a stored forward keeps the expiry
   * it was given, so every tab of an app must pass the same value.
   */
  readonly keyForwardRetentionMs?: number;
  readonly signal?: AbortSignal;
}
interface ResolvedNativeBootOptions {
  readonly memoryLimitBytes: number;
  readonly durability?: "strict" | "relaxed";
  readonly indexeddb?: {
    readonly durability?: "strict" | "relaxed";
  };
  readonly transactionIdleTimeoutMs?: number;
  readonly keyForwardRetentionMs: number;
  readonly signal?: AbortSignal;
}
function checkLease(lease: OwnerLease): void {
  if (lease.signal.aborted) throw new OwnershipLostError(lease.epoch);
}
function validateDurability(value: unknown): void {
  if (value !== undefined && value !== "strict" && value !== "relaxed")
    throw new TypeError("durability must be strict or relaxed");
}
function validateIndexedDbOptions(
  value: unknown,
): { readonly durability?: "strict" | "relaxed" } | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "object" || value === null || Array.isArray(value))
    throw new TypeError("indexeddb must be an object");
  const durability = (value as { readonly durability?: unknown }).durability;
  if (durability !== undefined && durability !== "strict" && durability !== "relaxed")
    throw new TypeError("indexeddb.durability must be strict or relaxed");
  return durability === undefined ? {} : { durability };
}
function resolveMemoryLimit(value: unknown): number {
  if (value === undefined) return defaultMemoryLimitBytes();
  if (typeof value !== "number") throw new TypeError("memoryLimitBytes must be a number");
  if (!Number.isSafeInteger(value) || value <= 0)
    throw new RangeError("memoryLimitBytes must be a positive finite safe integer");
  return value;
}
function resolveKeyForwardRetention(value: unknown): number {
  if (value === undefined) return DEFAULT_KEY_FORWARD_RETENTION_MS;
  if (typeof value !== "number") throw new TypeError("keyForwardRetentionMs must be a number");
  if (!Number.isSafeInteger(value) || value < 0)
    throw new RangeError("keyForwardRetentionMs must be a non-negative safe integer");
  return value;
}
function validate(options: Omit<OwnerBootOptions, "backend">): ResolvedNativeBootOptions {
  const memoryLimitBytes = resolveMemoryLimit(options.memoryLimitBytes);
  validateDurability(options.durability);
  const indexeddb = validateIndexedDbOptions(options.indexeddb);
  if (
    options.transactionIdleTimeoutMs !== undefined &&
    (!Number.isSafeInteger(options.transactionIdleTimeoutMs) ||
      options.transactionIdleTimeoutMs <= 0)
  )
    throw new RangeError("transactionIdleTimeoutMs must be a positive finite safe integer");
  options.signal?.throwIfAborted();
  return {
    memoryLimitBytes,
    keyForwardRetentionMs: resolveKeyForwardRetention(options.keyForwardRetentionMs),
    ...(options.durability === undefined ? {} : { durability: options.durability }),
    ...(indexeddb === undefined ? {} : { indexeddb }),
    ...(options.transactionIdleTimeoutMs === undefined
      ? {}
      : { transactionIdleTimeoutMs: options.transactionIdleTimeoutMs }),
    ...(options.signal === undefined ? {} : { signal: options.signal }),
  };
}
interface Resources {
  readonly engine: OwnerEngine;
  readonly governor: Governor;
  readonly spill: SpillService;
  healthError(): Error | null;
  onFailure(listener: (error: Error) => void): () => void;
  /** Reports full storage, at once if it already is; one watch at a time. Returns its end. */
  watchFullStorage(watch: StorageFullWatch): () => void;
  /** host.ts `OwnerEngineFactory.unsavedCommits`. */
  unsavedCommits(): StoreQuotaError | null;
  /** host.ts `OwnerEngineFactory.owesCommits`. */
  owesCommits(): boolean;
  closeStorage(): Promise<void>;
  close(): Promise<void>;
}

const MUTATING_SESSION_METHODS = new Set<PropertyKey>([
  "publish",
  "writeData",
  "releaseData",
  "appendLog",
  "writeLogHeader",
  "flushLog",
  "truncateLog",
  "resetLog",
]);

/**
 * Observes mutating `StoreSession` rejections without altering `this` binding, `rootWriterToken`,
 * `keepsWrites`, or any synchronous/async semantics. On a rejection, invokes `onRejection` so the
 * owner can inspect `WritePath.failure` / `ExtentSpace.failed` on the next turn with zero idle timers.
 */
function watchSession(session: StoreSession, onRejection: () => void): StoreSession {
  const bound = new Map<PropertyKey, unknown>();
  return new Proxy(session, {
    get(target, prop) {
      if (bound.has(prop)) return bound.get(prop);
      const value: unknown = Reflect.get(target, prop, target);
      if (typeof value !== "function") return value;
      const fn = value as (...args: unknown[]) => unknown;
      const wrapped = MUTATING_SESSION_METHODS.has(prop)
        ? (...args: unknown[]) => {
            try {
              const result = fn.apply(target, args);
              if (result instanceof Promise) {
                result.then(undefined, () => {
                  onRejection();
                });
              }
              return result;
            } catch (error) {
              onRejection();
              throw error;
            }
          }
        : fn.bind(target);
      bound.set(prop, wrapped);
      return wrapped;
    },
  });
}
async function cleanup(steps: ReadonlyArray<() => unknown>): Promise<void> {
  const errors: unknown[] = [];
  for (const step of steps)
    try {
      await step();
    } catch (error) {
      errors.push(error);
    }
  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) throw new AggregateError(errors, "Native owner cleanup failed");
}

const MEMORY_SCRATCH_PAGE_BYTES = 65_536;

/**
 * Governor-charged, fixed-page in-memory spool space used only when an in-memory backend
 * (`MemoryBackend`) provides no persistent scratch. Charges every 64 KiB page to `governor`
 * before allocation (refusing with SQLSTATE 53200 on cap exhaustion with zero doubling/copy
 * overhead) and retires all grants on `release()` / `truncate(0)`.
 */
class MemorySnapshotScratch implements ScratchSpace {
  readonly #pages = new Map<number, Uint8Array>();
  readonly #grants: Grant[] = [];
  #length = 0;
  #signal: AbortSignal | undefined;
  #holdings: (() => WaitingHoldings) | undefined;
  readonly #lease: OwnerLease;
  readonly #governor: MemoryGovernor;

  constructor(lease: OwnerLease, governor: MemoryGovernor) {
    this.#lease = lease;
    this.#governor = governor;
  }

  get grants(): readonly Grant[] {
    return this.#grants;
  }

  get chargedBytes(): number {
    let total = 0;
    for (const grant of this.#grants) total += grant.held;
    return total;
  }

  beginImport(signal: AbortSignal, holdings: () => WaitingHoldings): void {
    this.#signal = signal;
    this.#holdings = holdings;
  }

  endImport(): void {
    this.#signal = undefined;
    this.#holdings = undefined;
  }

  async #chargePages(bytes: number): Promise<void> {
    if (bytes === 0) return;
    const signal = this.#signal;
    const holdings = this.#holdings;
    const label = "in-memory snapshot scratch";
    // An import keeps its other grants while it waits for a page.
    const chain = holdings === undefined ? null : holderChain(this.#governor, label);
    let admitted: Grant;
    try {
      admitted = await this.#governor.admit({
        label,
        minimumBytes: bytes,
        spillable: false,
        ...(signal === undefined ? {} : { signal }),
        ...(chain === null || holdings === undefined ? {} : { holdsCredit: chain, holdings }),
      });
    } finally {
      chain?.close();
    }
    if (!admitted.allocate(bytes)) {
      admitted.close();
      throw new TypeError("Lost in-memory snapshot scratch admission");
    }
    this.#grants.push(admitted);
  }

  #releaseAllGrants(): void {
    for (const grant of this.#grants.splice(0)) grant.close();
  }

  async write(offset: number, bytes: Uint8Array): Promise<void> {
    checkLease(this.#lease);
    this.#signal?.throwIfAborted();
    const end = offset + bytes.length;
    if (bytes.length > 0) {
      const firstPage = Math.floor(offset / MEMORY_SCRATCH_PAGE_BYTES);
      const lastPage = Math.floor((end - 1) / MEMORY_SCRATCH_PAGE_BYTES);
      let missing = 0;
      for (let page = firstPage; page <= lastPage; page++) {
        if (!this.#pages.has(page)) missing++;
      }
      if (missing > 0) {
        await this.#chargePages(missing * MEMORY_SCRATCH_PAGE_BYTES);
        checkLease(this.#lease);
        for (let page = firstPage; page <= lastPage; page++) {
          if (!this.#pages.has(page))
            this.#pages.set(page, new Uint8Array(MEMORY_SCRATCH_PAGE_BYTES));
        }
      }
      let srcAt = 0;
      let dstAt = offset;
      while (srcAt < bytes.length) {
        const pageIndex = Math.floor(dstAt / MEMORY_SCRATCH_PAGE_BYTES);
        const pageOffset = dstAt - pageIndex * MEMORY_SCRATCH_PAGE_BYTES;
        const take = Math.min(bytes.length - srcAt, MEMORY_SCRATCH_PAGE_BYTES - pageOffset);
        const page = this.#pages.get(pageIndex);
        if (page === undefined)
          throw new StoreCorruptionError("Missing in-memory snapshot scratch page");
        page.set(bytes.subarray(srcAt, srcAt + take), pageOffset);
        srcAt += take;
        dstAt += take;
      }
    }
    if (end > this.#length) this.#length = end;
  }

  readInto(offset: number, target: Uint8Array): Promise<void> {
    checkLease(this.#lease);
    if (offset < 0 || offset + target.length > this.#length)
      return Promise.reject(new StoreCorruptionError("Short read from in-memory snapshot scratch"));
    let dstAt = 0;
    let srcAt = offset;
    while (dstAt < target.length) {
      const pageIndex = Math.floor(srcAt / MEMORY_SCRATCH_PAGE_BYTES);
      const pageOffset = srcAt - pageIndex * MEMORY_SCRATCH_PAGE_BYTES;
      const take = Math.min(target.length - dstAt, MEMORY_SCRATCH_PAGE_BYTES - pageOffset);
      const page = this.#pages.get(pageIndex);
      if (page === undefined) target.fill(0, dstAt, dstAt + take);
      else target.set(page.subarray(pageOffset, pageOffset + take), dstAt);
      dstAt += take;
      srcAt += take;
    }
    return Promise.resolve();
  }

  /** Dedicated single-archive scratch at offset 0; releasing frees all pages and grants. */
  release(): Promise<void> {
    this.#pages.clear();
    this.#length = 0;
    this.#releaseAllGrants();
    return Promise.resolve();
  }

  truncate(size: number): Promise<void> {
    if (size <= 0) {
      this.#pages.clear();
      this.#length = 0;
      this.#releaseAllGrants();
      return Promise.resolve();
    }
    if (size < this.#length) {
      const keepPages = Math.ceil(size / MEMORY_SCRATCH_PAGE_BYTES);
      let freedBytes = 0;
      for (const pageIndex of [...this.#pages.keys()]) {
        if (pageIndex >= keepPages) {
          this.#pages.delete(pageIndex);
          freedBytes += MEMORY_SCRATCH_PAGE_BYTES;
        }
      }
      const tailOffset = size % MEMORY_SCRATCH_PAGE_BYTES;
      if (tailOffset !== 0) {
        this.#pages.get(keepPages - 1)?.fill(0, tailOffset);
      }
      this.#length = size;
      while (freedBytes > 0 && this.#grants.length > 0) {
        const last = this.#grants.at(-1);
        if (last === undefined) break;
        const drop = Math.min(freedBytes, last.allocated);
        last.free(drop);
        last.release(drop);
        freedBytes -= drop;
        if (last.held === 0) {
          last.close();
          this.#grants.pop();
        }
      }
    }
    return Promise.resolve();
  }
}

async function openResources(
  backend: StorageBackend,
  lease: OwnerLease,
  options: ResolvedNativeBootOptions,
): Promise<Resources> {
  const governor = new Governor(options.memoryLimitBytes);
  let session: StoreSession | null = null,
    sessionMemory: CacheMemory | null = null,
    startup: Grant | null = null,
    scratchControl: Grant | null = null,
    unregisterScratch: (() => void) | null = null,
    scratchMemory: CacheMemory | null = null,
    memoryScratch: MemorySnapshotScratch | null = null,
    space: ExtentSpace | null = null,
    path: WritePathImpl | null = null,
    spill: SpillService | null = null,
    engine: CatalogOwnerEngine | null = null,
    storageClosing: Promise<void> | null = null,
    healthTimer: ReturnType<typeof setTimeout> | null = null,
    silent: StorageUnresponsiveError | null = null,
    importing = false,
    notified = false;
  const failureListeners = new Set<(error: Error) => void>();
  // Full storage is not a failure: the frozen write path still answers reads. While an import is
  // replacing the store, its own recovery decides publication and reopen outcomes.
  const healthError = (): Error | null =>
    importing
      ? null
      : (silent ??
        path?.failure ??
        (space?.failed && path?.storageFull == null ? new SpaceFailedError(space.failed) : null));
  const openedAt = performance.now();
  let fullWatch: StorageFullWatch | null = null,
    probing: Promise<void> | null = null,
    probesStopped = false,
    probeTimer: ReturnType<typeof setTimeout> | null = null;
  /** Stops asking for room, once a question already asked is answered. */
  const stopProbing = async () => {
    probesStopped = true;
    if (probeTimer !== null) clearTimeout(probeTimer);
    probeTimer = null;
    await probing;
  };
  /**
   * While `frozen` is full, asks for room, each time later (`fullStorageTiming`): soon while someone
   * tries to write or acknowledged commits are not stored, seldom while the database is only read.
   * Once there is room, the owner is told to reopen, but never sooner after its own start than
   * `restartMs`: a disk that is full again at once would otherwise have it reopen in a loop.
   */
  const probeLater = (frozen: WritePathImpl, refusals = 0, wroteBytes = 0) => {
    const { probeMs, probeMaxMs, probeIdleMaxMs, probeBytesPerMs, probeIdleBytesPerMs } =
      fullStorageTiming;
    const since = performance.now();
    const refusedWrites = frozen.refusedWrites;
    const doubled = probeMs * 2 ** refusals;
    const soon = Math.max(Math.min(doubled, probeMaxMs), wroteBytes / probeBytesPerMs);
    const seldom = Math.max(Math.min(doubled, probeIdleMaxMs), wroteBytes / probeIdleBytesPerMs);
    const current = () => !probesStopped && path === frozen && !frozen.closed;
    const wait = () => {
      const wanted = frozen.refusedWrites !== refusedWrites || frozen.unsavedCommits !== null;
      const rest = since + (wanted ? soon : seldom) - performance.now();
      probeTimer = setTimeout(
        rest <= probeMaxMs ? ask : wait,
        Math.max(0, Math.min(rest, probeMaxMs)),
      );
    };
    const ask = () => {
      probeTimer = null;
      if (!current()) return;
      const before = frozen.probedBytes;
      probing = frozen
        .probeStorage()
        .then(
          () => {
            if (!current()) return;
            notBefore(
              openedAt + fullStorageTiming.restartMs,
              (timer) => (probeTimer = timer),
              () => {
                probeTimer = null;
                if (current()) fullWatch?.room();
              },
            );
          },
          () => {
            if (current() && frozen.failure === null)
              probeLater(frozen, refusals + 1, frozen.probedBytes - before);
            else notifyIfFailed();
          },
        )
        .finally(() => {
          probing = null;
        });
    };
    wait();
  };
  /**
   * Before the write path is closed for an import: every commit it acknowledged so far is stored
   * (null if that is so already), or this rejects and nothing changed. Relaxed commits may be in
   * memory only, and a close drops those that storage refuses. A strict commit is acknowledged once
   * it is stored. Once storage is full an import has no room either: it waits for the reopen.
   */
  const settleForImport = (current: WritePathImpl): Promise<void> | null => {
    const refused = (error: unknown) => {
      // Any other failure is the path's own, and an import may still replace what it cannot write.
      if (quotaRefusal(error) === null) return;
      throw new StoreQuotaError(
        "The browser's storage for this site is full, so the import did not start and this " +
          "database did not change. " +
          (current.unsavedCommits === null
            ? ""
            : "It holds commits that are not stored yet, which an import would lose. ") +
          "Free space, then import again once writes work.",
      );
    };
    try {
      current.checkWritable();
    } catch (error) {
      refused(error);
      return null;
    }
    if (current.durability === "strict") return null;
    return current.durable(current.appliedLsn)?.catch(refused) ?? null;
  };
  const watchFull = (opened: WritePathImpl) => {
    probesStopped = false;
    opened.onStorageFull((refusal) => {
      fullWatch?.full(refusal);
      probeLater(opened);
    });
  };
  const clearHealthTimer = () => {
    if (healthTimer !== null) {
      clearTimeout(healthTimer);
      healthTimer = null;
    }
  };
  const notifyIfFailed = () => {
    if (importing || notified || storageClosing !== null || failureListeners.size === 0) return;
    const failure = healthError();
    if (failure === null) return;
    notified = true;
    for (const listener of [...failureListeners]) listener(failure);
  };
  const scheduleHealthCheck = () => {
    if (importing || notified || storageClosing !== null || healthTimer !== null) return;
    // Defer to the next macrotask so foreground request handlers finish posting their typed error
    // reply and reporting fatal failure first; background flush/merge/recycle failures surface here.
    healthTimer = setTimeout(() => {
      healthTimer = null;
      notifyIfFailed();
    }, 0);
  };
  // Also when only background work, or nobody any more, waited for it.
  lease.onUnresponsive?.((error) => {
    silent = error;
    scheduleHealthCheck();
  });
  const openSession = async () => {
    const memory = governor.registerCache({
      label: "storage session",
      evictableBytes: 0,
      evict: () => 0,
    });
    sessionMemory = memory;
    try {
      return watchSession(
        await openBackendSession(backend, lease, {
          memory,
          registerCache: (cache) =>
            Object.assign(governor.registerCache(cache), { capBytes: governor.capBytes }),
        }),
        scheduleHealthCheck,
      );
    } catch (error) {
      sessionMemory = null;
      memory.unregister();
      throw error;
    }
  };
  const closeSessionStorage = async () => {
    const currentSpace = space,
      currentStartup = startup,
      currentSession = session,
      currentSessionMemory = sessionMemory;
    space = null;
    startup = null;
    session = null;
    sessionMemory = null;
    try {
      await currentSpace?.close();
    } finally {
      currentStartup?.close();
      try {
        await currentSession?.close();
      } finally {
        currentSessionMemory?.unregister?.();
      }
    }
  };
  const closeStorage = () =>
    (storageClosing ??= cleanup([
      () => {
        clearHealthTimer();
        failureListeners.clear();
      },
      () => (spill instanceof ScratchSpillService ? spill.close() : spill?.sweep()),
      () => memoryScratch?.truncate(0),
      () => {
        unregisterScratch?.();
        scratchControl?.close();
        scratchMemory?.unregister?.();
      },
      closeSessionStorage,
    ]));
  const reopen = async (kept: readonly Grant[] = [], signal?: AbortSignal) => {
    await closeSessionStorage();
    session = await openSession();
    const reopening = holderChain(governor, "owner startup");
    try {
      startup = await governor.admit({
        label: "owner startup",
        minimumBytes: FIXED_CACHE_BYTES + ROOT_BANK_BYTES + METADATA_WORKSPACE_BYTES,
        spillable: true,
        holdsCredit: reopening,
        holdings: () => ({ grants: kept }),
        ...waitOnly(signal),
      });
    } finally {
      reopening.close();
    }
    returnIdleOnReclaim(startup);
    // The space charges its page cache and root bank to their own cache accounts, in its first
    // synchronous step: their share of the minimum is given back for them just before, or the
    // reopen would need it twice.
    startup.release(FIXED_CACHE_BYTES + ROOT_BANK_BYTES);
    space = await openExtentSpace(session, {
      reachable: listedRootExtents(),
      walk: reachableExtents(),
      budget: startup,
      registerCache: (cache) => governor.registerCache(cache),
    });
    startup.release(startup.held - startup.allocated - startup.loaned);
    const control = scratchControl;
    const opened = await openWritePath({
      session,
      space,
      governor,
      options: {
        durability: options.durability ?? "strict",
        keyForwardRetentionMs: resolveKeyForwardRetention(options.keyForwardRetentionMs),
      },
      ...(control === null ? {} : { ownerHoldings: () => control.held }),
      ...(kept.length === 0 ? {} : { ownerKept: () => kept }),
      ...(signal === undefined ? {} : { waitSignal: signal }),
    });
    if (!(opened instanceof WritePathImpl)) throw new TypeError("Expected native WritePathImpl");
    const openedPath = opened;
    path = openedPath;
    watchFull(openedPath);
    engine?.installWritePath(openedPath);
    return openedPath;
  };
  try {
    options.signal?.throwIfAborted();
    checkLease(lease);
    session = await openSession();
    startup = await governor.admit({
      label: "owner startup",
      minimumBytes: 0,
      spillable: true,
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    });
    returnIdleOnReclaim(startup);
    // Exact startup allocations grow this grant synchronously; lifetime roots/cache transfer
    // their charges to native handles before ready. There is no hardcoded 8 MiB test reserve.
    space = await openExtentSpace(session, {
      reachable: listedRootExtents(),
      walk: reachableExtents(),
      budget: startup,
      registerCache: (cache) => governor.registerCache(cache),
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    });
    options.signal?.throwIfAborted();
    checkLease(lease);
    const opening = openWritePath({
      session,
      space,
      governor,
      options: {
        durability: options.durability ?? "strict",
        keyForwardRetentionMs: resolveKeyForwardRetention(options.keyForwardRetentionMs),
      },
      // The open's signal cancels recovery where it waits (log replay); it is not the write
      // path's lifetime signal.
      ...(options.signal === undefined ? {} : { openSignal: options.signal }),
    });
    startup.release(startup.held - startup.allocated - startup.loaned);
    const openedWritePath = await opening;
    if (!(openedWritePath instanceof WritePathImpl))
      throw new TypeError("Expected native WritePathImpl");
    const openedPath = openedWritePath;
    path = openedPath;
    watchFull(openedPath);
    options.signal?.throwIfAborted();
    checkLease(lease);
    const persistentScratch = backend.scratch(lease);
    if (persistentScratch === null) {
      // The native spill contract explicitly permits this for an in-memory backend only.
      spill = new MemorySpillService();
      memoryScratch = new MemorySnapshotScratch(lease, governor);
    } else {
      // The write path is open: its owner minimum stays held through this wait. Boot is exclusive
      // owner work (no writing transaction can be open yet): an owner holder chain.
      const ioBytes =
        persistentScratch.attachIoBudget !== undefined
          ? (persistentScratch.ioBufferBytes?.(governor.capBytes) ?? 0)
          : 0;
      const boot = holderChain(governor, "native boot");
      try {
        scratchControl = await governor.admit({
          label: "shared scratch control",
          holdsCredit: boot,
          // What it keeps: the open write path's holdings, by the writer's one figure.
          holdings: () => ({ grants: [], lent: openedPath.writerHoldings() }),
          minimumBytes: SCRATCH_OWNER_BYTES + ioBytes,
          spillable: false,
          ...(options.signal === undefined ? {} : { signal: options.signal }),
        });
      } finally {
        boot.close();
      }
      if (ioBytes > 0) persistentScratch.attachIoBudget?.(scratchControl, ioBytes);
      scratchMemory = governor.registerCache({
        label: "native scratch",
        evictableBytes: 0,
        evict: () => 0,
      });
      spill = new ScratchSpillService(persistentScratch, {
        budget: scratchControl,
        memory: scratchMemory,
        metadataPages: SCRATCH_OWNER_PAGES,
      });
      // Permanent beside the write engine: part of every write growth step's complete minimum.
      const control = scratchControl;
      openedPath.retainOwnerHoldings(() => control.held);
      // Held for the owner's lifetime, never released on a reclaim request: permanent.
      unregisterScratch = governor.registerPermanent(
        () => control.held,
        "native scratch control",
        control,
      );
    }
    // Native recovery must finish before old temporary ownership is swept.
    await spill.sweep();
    options.signal?.throwIfAborted();
    checkLease(lease);
    const snapshotScratch: ScratchSpace | null = persistentScratch ?? memoryScratch;
    const snapshots: OwnerSnapshotOperations = {
      governor,
      fatal: false,
      exportMinimumBytes: 8 << 20,
      importGrants: snapshotSpoolGrants(SNAPSHOT_TRANSFER_BYTES),
      importable: () => (path === null ? null : settleForImport(path)),
      async export(sink, signal, grant) {
        if (path === null) throw new SnapshotScopeError("Native owner is not open");
        validateSnapshotScope(path.catalog);
        if (!grant.allocate(80)) throw new SnapshotScopeError("Lost export identity admission");
        try {
          const id = crypto.getRandomValues(new Uint8Array(16));
          await exportSnapshot(path, id, sink, grant, { signal });
        } finally {
          grant.free(80);
        }
      },
      async import(source, signal, funding) {
        if (path === null || space === null || spill === null || snapshotScratch === null)
          throw new SnapshotScopeError("Native owner is not open");
        // Again: commits may have been acknowledged since `importable`.
        await settleForImport(path);
        const previousId = path.databaseId;
        let archive: Awaited<ReturnType<typeof spoolSnapshotInput>> | undefined;
        const faults: ImportFaults = {};
        let slots: boolean | { readonly unknown: unknown } | null = null;
        let rootBefore: number | null = null;
        const check: Grant[] = [];
        const checkHeld = () => check.reduce((sum, grant) => sum + grant.held, 0);
        const releaseCheck = () => {
          for (const grant of check.splice(0)) grant.close();
        };
        let publication = "none" as Publication;
        const keeps = (kept: readonly Grant[]): WaitingHoldings => ({
          grants: [
            funding.transport,
            ...funding.work,
            ...(memoryScratch?.grants ?? []),
            ...kept,
            ...(startup === null ? [] : [startup]),
          ],
          retainedInput: () => (space?.stats.retainedBytes ?? 0) + FIXED_CACHE_BYTES,
        });
        const reserveCheck = async (bytes: number, kept: readonly Grant[]) => {
          const checking = holderChain(governor, "snapshot publication check");
          try {
            check.push(
              await governor.admit({
                label: "snapshot publication check",
                minimumBytes: bytes,
                spillable: false,
                signal,
                holdsCredit: checking,
                holdings: () => keeps(kept),
              }),
            );
          } finally {
            checking.close();
          }
        };
        importing = true;
        memoryScratch?.beginImport(signal, () => keeps(check));
        try {
          try {
            await stopProbing();
            await path.close();
            await reserveCheck(ROOT_SLOT_MAX_BYTES, []);
            rootBefore = await rootSequence(session);
            releaseCheck();
            const currentLsn = path.appliedLsn;
            await spill.sweep();
            archive = await spoolSnapshotInput(
              source,
              {
                scratch: snapshotScratch,
                offset: 0,
                capacity: Math.floor(Number.MAX_SAFE_INTEGER / DATA_ALIGN) * DATA_ALIGN,
              },
              governor,
              { signal, maxChunkBytes: SNAPSHOT_TRANSFER_BYTES, funding: funding.work },
            );
            await loadSnapshot(
              archive,
              async () => {
                if (space === null || session === null)
                  throw new SnapshotScopeError("Replacement target closed");
                return {
                  space,
                  epoch: session.epoch,
                  currentLsn,
                  empty: false,
                  close: () => Promise.resolve(),
                };
              },
              governor,
              {
                signal,
                replace: true,
                checkValidator: createSnapshotCheckValidator(),
                ftsRenderer: createSnapshotFtsRenderer(),
                permanentBytes: () => scratchControl?.held ?? 0,
                beforePublish: async (_rootBytes, kept) => {
                  const need = ROOT_SLOT_MAX_BYTES - checkHeld();
                  if (need > 0) await reserveCheck(need, kept);
                },
                durableWrite: {
                  attempting: () => {
                    publication = "attempted";
                  },
                  durable: () => {
                    publication = "acknowledged";
                    releaseCheck();
                  },
                },
                retainedBytes: () =>
                  checkHeld() +
                  funding.transport.held +
                  (scratchControl?.held ?? 0) +
                  (memoryScratch?.chargedBytes ?? 0) +
                  (startup?.held ?? 0) +
                  (space?.stats.retainedBytes ?? 0) +
                  FIXED_CACHE_BYTES,
              },
            );
          } catch (error) {
            faults.load = { error };
          } finally {
            try {
              try {
                await archive?.close();
              } finally {
                await spill.sweep();
                await memoryScratch?.truncate(0);
                memoryScratch?.endImport();
              }
              if (archive === undefined) {
                for (const grant of funding.work) grant.close();
                await source[Symbol.asyncIterator]().return?.();
              }
            } catch (error) {
              faults.cleanup = { error };
            }
            if (publication === "attempted") slots = await published(session, rootBefore);
            releaseCheck();
            try {
              await reopen([funding.transport, ...funding.work], signal);
            } catch (error) {
              faults.reopen = { error };
            } finally {
              releaseCheck();
            }
          }
        } finally {
          importing = false;
          // The checks a rejected write of the reopened store asked for meanwhile were skipped.
          scheduleHealthCheck();
        }
        const answer = importAnswer({
          publication,
          slots,
          reopened: faults.reopen === undefined ? path.databaseId !== previousId : null,
          faults,
          signal,
        });
        if (answer.fatal) {
          snapshots.fatal = true;
          snapshots.fatalError = answer.cancelled === true ? signal.reason : answer.error;
        }
        if (answer.cancelled === true) throw signal.reason;
        if (answer.error !== undefined) throw answer.error;
      },
    };
    engine = composeEngine({
      planner: createLowerer({ evalConst: evalConstScalar }),
      writePath: path,
      governor,
      spill,
      snapshots,
      reads: directChunkReads,
      ...(options.transactionIdleTimeoutMs === undefined
        ? {}
        : { transactionIdleTimeoutMs: options.transactionIdleTimeoutMs }),
    });
    const opened = engine,
      originalClose = opened.close.bind(opened);
    let engineClosing: Promise<void> | null = null,
      closing: Promise<void> | null = null;
    opened.close = () =>
      (engineClosing ??=
        probing === null && probeTimer === null
          ? originalClose()
          : stopProbing().then(originalClose));
    return {
      engine: opened,
      governor,
      spill,
      healthError,
      watchFullStorage(watch) {
        fullWatch = watch;
        const refusal = path?.storageFull ?? null;
        if (refusal !== null) watch.full(refusal);
        return () => {
          if (fullWatch === watch) fullWatch = null;
        };
      },
      unsavedCommits: () => path?.unsavedCommits ?? null,
      owesCommits: () => path?.owesCommits ?? false,
      onFailure(listener) {
        failureListeners.add(listener);
        const existing = healthError();
        if (existing !== null && !notified) {
          notified = true;
          listener(existing);
        }
        return () => {
          failureListeners.delete(listener);
        };
      },
      closeStorage,
      close: () => (closing ??= cleanup([() => opened.close(), closeStorage])),
    };
  } catch (error) {
    try {
      await cleanup([stopProbing, () => engine?.close() ?? path?.close(), closeStorage]);
    } catch (closing) {
      throw new AggregateError([error, closing], "Native open and cleanup failed", {
        cause: closing,
      });
    }
    throw error;
  }
}

export interface Owner {
  readonly server: OwnerServer;
  readonly engine: OwnerEngine;
  readonly governor: Governor;
  readonly spill: SpillService;
  accept(port: ServerPort): void;
  /**
   * Calls `listener` once when this owner should be closed and opened again: there is room again
   * after full storage; or this owner failed, and answers no reads any more, because of full
   * storage or because an import could not reopen the store. A failed one is replaced at once, but
   * after full storage not before `soonest` (`performance.now()`): a store that keeps failing is
   * not reopened in a loop. After any other failure the owner closes itself.
   */
  onReopenDue(listener: () => void, soonest?: number): void;
  close(): Promise<void>;
}
export async function openOwner(input: OwnerBootOptions): Promise<Owner> {
  const options = { ...input };
  const resolved = validate(options);
  const lease = await options.backend.acquire();
  let resources: Resources;
  try {
    resources = await openResources(options.backend, lease, resolved);
  } catch (error) {
    await lease.release().catch((released: unknown) => {
      if (storageUnresponsive(error) === null) throw released;
    });
    throw forRequest(error, "none");
  }
  let reopenDue: (() => void) | null = null;
  let soonest = 0;
  let reopenTimer: ReturnType<typeof setTimeout> | undefined;
  const reopen = () => {
    if (closing === null) reopenDue?.();
  };
  const server = new OwnerServer(resources.engine, {
    onFatal: (error) => {
      // Stepping down before it is closed: an import ended this owner (`finishReplacement`).
      if (reopenDue !== null && (failedForSpace(error) || server.steppingDown !== null)) {
        // Until then this owner answers each request with the failure, typed (host.ts).
        const from = server.steppingDown === null ? soonest : 0;
        if (performance.now() >= from) reopen();
        else notBefore(from, (timer) => (reopenTimer = timer), reopen);
        return;
      }
      console.error("Native owner fatal storage/write-path failure; closing", error);
      void close().catch((closeError: unknown) => {
        console.error("Native owner close after fatal storage failure failed", closeError);
      });
    },
    healthError: () => resources.healthError(),
    ownerId: crypto.randomUUID(),
    epoch: lease.epoch,
    build: "native-internal",
    ...(options.transactionIdleTimeoutMs === undefined
      ? {}
      : { transactionIdleTimeoutMs: options.transactionIdleTimeoutMs }),
  });
  const unwatchFull = resources.watchFullStorage({
    full: (refusal) => server.reportStorageFull(refusal),
    room: reopen,
  });
  let unwatchFailure: (() => void) | null = null;
  let closing: Promise<void> | null = null;
  const close = () =>
    (closing ??= (async () => {
      unwatchFailure?.();
      unwatchFull();
      clearTimeout(reopenTimer);
      ownedSignal(lease.signal).removeEventListener("abort", lost);
      const drain = server.quiesce("closing");
      try {
        await cleanup([() => drain.drained, () => resources.close(), () => lease.release()]);
      } catch (error) {
        // Relaxed commits may be lost, and a commit under way may still be stored.
        throw forRequest(error, "unknown");
      } finally {
        drain.finish();
      }
    })());
  const lost = () => {
    server.stepDown("lockLost");
    void close().catch((error: unknown) => {
      console.error("Native owner close after ownership loss failed", error);
    });
  };
  ownedSignal(lease.signal).addEventListener("abort", lost, { once: true });
  const isClosing = () => closing !== null;
  unwatchFailure = resources.onFailure((error) => {
    server.reportFatal(error, "write-path: background storage failure; stepping down");
  });
  if (isClosing()) unwatchFailure();
  if (lease.signal.aborted) {
    await close();
    checkLease(lease);
  }
  return {
    server,
    engine: resources.engine,
    governor: resources.governor,
    spill: resources.spill,
    accept: (port) => {
      if (closing !== null) throw new TypeError("Native owner is closed");
      checkLease(lease);
      server.accept(port);
    },
    onReopenDue: (listener, from = 0) => {
      reopenDue = listener;
      soonest = from;
    },
    close,
  };
}
/** The real worker host uses the same boot resources, plus the election/lifecycle
 * machinery. */
export async function startNativeOwnerHost(
  init: OwnerHostInit,
  backendFor: (
    database: string,
    options?: { readonly indexeddb?: { readonly durability?: "strict" | "relaxed" } },
  ) => StorageBackend | Promise<StorageBackend>,
  options: Omit<OwnerBootOptions, "backend" | "signal">,
  deps: OwnerHostDeps,
) {
  const supplied = { ...init.settings },
    defaults = { ...options };
  const rawMemoryLimit =
    Object.hasOwn(supplied, "memoryLimitBytes") && supplied.memoryLimitBytes !== undefined
      ? supplied.memoryLimitBytes
      : defaults.memoryLimitBytes;
  const memoryLimitBytes = resolveMemoryLimit(rawMemoryLimit);
  const durability = Object.hasOwn(supplied, "durability")
    ? supplied.durability
    : defaults.durability;
  const rawIndexedDb =
    Object.hasOwn(supplied, "indexeddb") && supplied.indexeddb !== undefined
      ? supplied.indexeddb
      : defaults.indexeddb;
  const indexeddb = validateIndexedDbOptions(rawIndexedDb);
  const idle = Object.hasOwn(supplied, "transactionIdleTimeoutMs")
    ? supplied.transactionIdleTimeoutMs
    : defaults.transactionIdleTimeoutMs;
  if (durability !== undefined && durability !== "strict" && durability !== "relaxed")
    throw new TypeError("durability must be strict or relaxed");
  if (idle !== undefined && typeof idle !== "number")
    throw new TypeError("transactionIdleTimeoutMs must be a number");
  const settings = validate({
    memoryLimitBytes,
    ...(durability === undefined ? {} : { durability }),
    ...(indexeddb === undefined ? {} : { indexeddb }),
    ...(idle === undefined ? {} : { transactionIdleTimeoutMs: idle }),
    keyForwardRetentionMs: resolveKeyForwardRetention(
      supplied.keyForwardRetentionMs ?? defaults.keyForwardRetentionMs,
    ),
  }); // Refuse bad settings before the first mutation-authority acquisition.
  interface Fence {
    backend: StorageBackend;
    lease: OwnerLease;
    resources: Resources | null;
  }
  const factory: OwnerEngineFactory<Fence> = {
    async openFence(database, acquireOptions) {
      const startedAt = Date.now();
      const backend =
        settings.indexeddb === undefined
          ? await backendFor(database)
          : await backendFor(database, { indexeddb: settings.indexeddb });
      let leaseTimeoutMs: number | undefined;
      if (acquireOptions?.timeoutMs !== undefined) {
        const remaining = acquireOptions.timeoutMs - (Date.now() - startedAt);
        // Leave a small cushion before the outer acquireFenced deadline so a specific inner
        // refusal (such as StoreLockedError on an orphan OPFS handle) surfaces instead of being
        // raced out by the outer OwnerUnresponsiveError timer.
        const cushion = Math.min(50, Math.floor(Math.max(0, remaining) / 5));
        leaseTimeoutMs = Math.max(1, remaining - cushion);
      }
      const lease =
        leaseTimeoutMs === undefined
          ? await backend.acquire()
          : await backend.acquire({ timeoutMs: leaseTimeoutMs });
      return { backend, lease, resources: null };
    },
    async open(fence) {
      const resources = await openResources(fence.backend, fence.lease, settings);
      fence.resources = resources;
      return resources.engine;
    },
    closeSession: (fence) => fence.resources?.closeStorage() ?? Promise.resolve(),
    async closeFence(fence) {
      const wasFatal = fence.resources?.healthError() !== null;
      let failure: { error: unknown } | null = null;
      try {
        await fence.resources?.close();
      } catch (error) {
        if (!wasFatal || !isFatalWriteFailure(error)) failure = { error };
      }
      const report = await fence.lease.release();
      if (failure !== null) throw failure.error;
      return report;
    },
    epochOf: (fence) => fence.lease.epoch,
    healthError: (fence) => fence.resources?.healthError() ?? null,
    onFatalFailure: (fence, listener) => fence.resources?.onFailure(listener) ?? (() => undefined),
    watchFullStorage: (fence, watch) =>
      fence.resources?.watchFullStorage(watch) ?? (() => undefined),
    unsavedCommits: (fence) => fence.resources?.unsavedCommits() ?? null,
    owesCommits: (fence) => fence.resources?.owesCommits() ?? false,
  };
  // The worker speaks its own build's whole range, whatever the page sent: `protocol` alone would
  // make it a single-version owner (host.ts) that refuses an older tab it can still serve.
  return startOwnerHost(
    {
      ...init,
      settings: {
        ...supplied,
        ...settings,
        protocol: PROTOCOL_VERSION,
        minProtocol: MIN_PROTOCOL_VERSION,
      },
    },
    factory,
    deps,
  );
}
