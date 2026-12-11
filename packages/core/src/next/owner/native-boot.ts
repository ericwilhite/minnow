/** Real native composition for local and worker owners. No simulator/test executor or 0.x
 * engine fallback. Backend selection/namespace preflight belongs to the storage adapter. */
import { ownedSignal } from "../signals.js";
import {
  OwnershipLostError,
  type StorageBackend,
  type OwnerLease,
  type StoreSession,
} from "../storage/contract.js";
import type { Grant } from "../memory/governor.js";
import { Governor, holderChain } from "../memory/governor.js";
import { SpaceFailedError, type CacheMemory, type ExtentSpace } from "../storage/extents.js";
import { openExtentSpace } from "../storage/space.js";
import { listedRootExtents, reachableExtents } from "../format/reachable.js";
import { openWritePath } from "../write/engine.js";
import type { WritePath } from "../access/write-path.js";
import { createLowerer } from "../lower/create.js";
import { directChunkReads } from "../exec/scan.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { ScratchSpillService } from "../spill/scratch-spill.js";
import { SCRATCH_CONTROL_BYTES } from "../spill/scratch-ranges.js";
import type { SpillService } from "../spill/contract.js";
import { composeEngine } from "./compose.js";
import type { OwnerEngine } from "./engine.js";
import { isFatalWriteFailure } from "./errors.js";
import { OwnerServer, type ServerPort } from "./server.js";
import { PROTOCOL_VERSION } from "./protocol.js";
import {
  startOwnerHost,
  type OwnerEngineFactory,
  type OwnerHostInit,
  type OwnerHostDeps,
} from "./host.js";
/** Reviewed public default owner memory cap (128 MiB). Never an unbounded/null fallback. */
export const DEFAULT_MEMORY_LIMIT_BYTES = 128 * 1024 * 1024;

export interface NativeBootOptions {
  readonly backend: StorageBackend;
  /** Optional owner memory cap in bytes. Defaults to `DEFAULT_MEMORY_LIMIT_BYTES` (128 MiB). */
  readonly memoryLimitBytes?: number;
  readonly durability?: "strict" | "relaxed";
  readonly transactionIdleTimeoutMs?: number;
  readonly signal?: AbortSignal;
}
interface ResolvedNativeBootOptions {
  readonly memoryLimitBytes: number;
  readonly durability?: "strict" | "relaxed";
  readonly transactionIdleTimeoutMs?: number;
  readonly signal?: AbortSignal;
}
function checkLease(lease: OwnerLease): void {
  if (lease.signal.aborted) throw new OwnershipLostError(lease.epoch);
}
function validateDurability(value: unknown): void {
  if (value !== undefined && value !== "strict" && value !== "relaxed")
    throw new TypeError("durability must be strict or relaxed");
}
function resolveMemoryLimit(value: unknown): number {
  if (value === undefined) return DEFAULT_MEMORY_LIMIT_BYTES;
  if (typeof value !== "number") throw new TypeError("memoryLimitBytes must be a number");
  if (!Number.isSafeInteger(value) || value <= 0)
    throw new RangeError("memoryLimitBytes must be a positive finite safe integer");
  return value;
}
function validate(options: Omit<NativeBootOptions, "backend">): ResolvedNativeBootOptions {
  const memoryLimitBytes = resolveMemoryLimit(options.memoryLimitBytes);
  validateDurability(options.durability);
  if (
    options.transactionIdleTimeoutMs !== undefined &&
    (!Number.isSafeInteger(options.transactionIdleTimeoutMs) ||
      options.transactionIdleTimeoutMs <= 0)
  )
    throw new RangeError("transactionIdleTimeoutMs must be a positive finite safe integer");
  options.signal?.throwIfAborted();
  return {
    memoryLimitBytes,
    ...(options.durability === undefined ? {} : { durability: options.durability }),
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
async function openResources(
  backend: StorageBackend,
  lease: OwnerLease,
  options: ResolvedNativeBootOptions,
): Promise<Resources> {
  const governor = new Governor(options.memoryLimitBytes);
  let session: StoreSession | null = null,
    startup: Grant | null = null,
    scratchControl: Grant | null = null,
    unregisterScratch: (() => void) | null = null,
    scratchMemory: CacheMemory | null = null,
    space: ExtentSpace | null = null,
    path: WritePath | null = null,
    spill: SpillService | null = null,
    engine: OwnerEngine | null = null,
    storageClosing: Promise<void> | null = null,
    healthTimer: ReturnType<typeof setTimeout> | null = null,
    notified = false;
  const failureListeners = new Set<(error: Error) => void>();
  const healthError = (): Error | null =>
    path?.failure ?? (space?.failed ? new SpaceFailedError(space.failed) : null);
  const clearHealthTimer = () => {
    if (healthTimer !== null) {
      clearTimeout(healthTimer);
      healthTimer = null;
    }
  };
  const notifyIfFailed = () => {
    if (notified || storageClosing !== null || failureListeners.size === 0) return;
    const failure = healthError();
    if (failure === null) return;
    notified = true;
    for (const listener of [...failureListeners]) listener(failure);
  };
  const scheduleHealthCheck = () => {
    if (notified || storageClosing !== null || healthTimer !== null) return;
    // Defer to the next macrotask so foreground request handlers finish posting their typed error
    // reply and reporting fatal failure first; background flush/merge/recycle failures surface here.
    healthTimer = setTimeout(() => {
      healthTimer = null;
      notifyIfFailed();
    }, 0);
  };
  const closeStorage = () =>
    (storageClosing ??= cleanup([
      () => {
        clearHealthTimer();
        failureListeners.clear();
      },
      () => (spill instanceof ScratchSpillService ? spill.close() : spill?.sweep()),
      () => {
        unregisterScratch?.();
        scratchControl?.close();
        scratchMemory?.unregister?.();
      },
      () => space?.close(),
      () => {
        startup?.close();
      },
      () => session?.close(),
    ]));
  try {
    options.signal?.throwIfAborted();
    checkLease(lease);
    session = watchSession(await backend.open(lease), scheduleHealthCheck);
    startup = await governor.admit({
      label: "owner startup",
      minimumBytes: 0,
      spillable: true,
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    });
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
      options: { durability: options.durability ?? "strict" },
      // The open's signal cancels recovery where it waits (log replay); it is not the write
      // path's lifetime signal.
      ...(options.signal === undefined ? {} : { openSignal: options.signal }),
    });
    startup.release(startup.held - startup.allocated - startup.loaned);
    const openedPath = await opening;
    path = openedPath;
    options.signal?.throwIfAborted();
    checkLease(lease);
    const scratch = backend.scratch(lease);
    if (scratch === null) {
      // The native spill contract explicitly permits this for an in-memory backend only.
      spill = new MemorySpillService();
    } else {
      // The write path is open: its owner minimum stays held through this wait. Boot is exclusive
      // owner work (no writing transaction can be open yet): an owner holder chain.
      const boot = holderChain(governor, "native boot");
      try {
        scratchControl = await governor.admit({
          label: "shared scratch control",
          holdsCredit: boot,
          // What it keeps: the open write path's holdings, by the writer's one figure.
          holdings: () => ({ grants: [], lent: openedPath.writerHoldings() }),
          minimumBytes: SCRATCH_CONTROL_BYTES,
          spillable: false,
          ...(options.signal === undefined ? {} : { signal: options.signal }),
        });
      } finally {
        boot.close();
      }
      scratchMemory = governor.registerCache({
        label: "native scratch",
        evictableBytes: 0,
        evict: () => 0,
      });
      spill = new ScratchSpillService(scratch, { budget: scratchControl, memory: scratchMemory });
      // Permanent beside the write engine: part of every write growth step's complete minimum.
      const control = scratchControl;
      openedPath.retainOwnerHoldings(() => control.held);
      // Held for the owner's lifetime, never released on a reclaim request: permanent.
      unregisterScratch = governor.registerPermanent(() => control.held, "native scratch control");
    }
    // Native recovery must finish before old temporary ownership is swept.
    await spill.sweep();
    options.signal?.throwIfAborted();
    checkLease(lease);
    engine = composeEngine({
      planner: createLowerer(),
      writePath: path,
      governor,
      spill,
      reads: directChunkReads,
      ...(options.transactionIdleTimeoutMs === undefined
        ? {}
        : { transactionIdleTimeoutMs: options.transactionIdleTimeoutMs }),
    });
    const opened = engine,
      originalClose = opened.close.bind(opened);
    let engineClosing: Promise<void> | null = null,
      closing: Promise<void> | null = null;
    opened.close = () => (engineClosing ??= originalClose());
    return {
      engine: opened,
      governor,
      spill,
      healthError,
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
      await cleanup([() => engine?.close() ?? path?.close(), closeStorage]);
    } catch (closing) {
      throw new AggregateError([error, closing], "Native open and cleanup failed", {
        cause: closing,
      });
    }
    throw error;
  }
}
export interface NativeOwner {
  readonly server: OwnerServer;
  readonly engine: OwnerEngine;
  readonly governor: Governor;
  readonly spill: SpillService;
  accept(port: ServerPort): void;
  close(): Promise<void>;
}
export async function openNativeOwner(input: NativeBootOptions): Promise<NativeOwner> {
  const options = { ...input };
  const resolved = validate(options);
  const lease = await options.backend.acquire();
  let resources: Resources;
  try {
    resources = await openResources(options.backend, lease, resolved);
  } catch (error) {
    await lease.release();
    throw error;
  }
  const server = new OwnerServer(resources.engine, {
    onFatal: (error) => {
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
  let unwatchFailure: (() => void) | null = null;
  let closing: Promise<void> | null = null;
  const close = () =>
    (closing ??= (async () => {
      unwatchFailure?.();
      ownedSignal(lease.signal).removeEventListener("abort", lost);
      const drain = server.quiesce("closing");
      try {
        await cleanup([() => drain.drained, () => resources.close(), () => lease.release()]);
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
    close,
  };
}
/** The real worker host uses the same boot resources, plus the existing election/lifecycle
 * machinery. Entry-point side effects and exported worker barrels remain a cutover step. */
export async function startNativeOwnerHost(
  init: OwnerHostInit,
  backendFor: (database: string) => StorageBackend | Promise<StorageBackend>,
  options: Omit<NativeBootOptions, "backend" | "signal">,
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
    ...(idle === undefined ? {} : { transactionIdleTimeoutMs: idle }),
  }); // Refuse bad settings before the first mutation-authority acquisition.
  interface Fence {
    backend: StorageBackend;
    lease: OwnerLease;
    resources: Resources | null;
  }
  const factory: OwnerEngineFactory<Fence> = {
    async openFence(database) {
      const backend = await backendFor(database);
      return { backend, lease: await backend.acquire(), resources: null };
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
  };
  return startOwnerHost(
    { ...init, settings: { ...supplied, ...settings, protocol: PROTOCOL_VERSION } },
    factory,
    deps,
  );
}
