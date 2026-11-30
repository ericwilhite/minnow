/** Native owner composition. The host owns the lease; this engine owns sessions/spaces.
 * Replacement runs only under OwnerServer's exclusive snapshot barrier. */
import type { StorageBackend, OwnerLease, StoreSession } from "../storage/contract.js";
import { DATA_ALIGN } from "../storage/contract.js";
import { decodeRootSlot } from "../storage/root-slot.js";
import { ROOT_SLOT_OVERHEAD } from "../durable-format.js";
import { ImportOutcomeUnknownError } from "./errors.js";
import {
  waitOnly,
  holderChain,
  MemoryAdmissionError,
  type MemoryGovernor,
  type Grant,
} from "../memory/governor.js";
import type { ExtentSpace } from "../storage/extents.js";
import { openExtentSpace } from "../storage/space.js";
import { listedRootExtents, reachableExtents } from "../format/reachable.js";
import { ScratchSpillService } from "../spill/scratch-spill.js";
import { SCRATCH_CONTROL_BYTES } from "../spill/scratch-ranges.js";
import { WritePathImpl, type EngineInput } from "../write/engine.js";
import { exportSnapshot } from "../write/snapshot-capture.js";
import { loadSnapshot, validateSnapshotScope } from "../write/snapshot-load.js";
import { snapshotSpoolGrants, spoolSnapshotInput } from "../write/snapshot-source.js";
import { SnapshotScopeError } from "../snapshot-errors.js";
import { FIXED_CACHE_BYTES } from "../storage/page-cache.js";
import { ChunkReader } from "../page/reader.js";
import { composeEngine, type CatalogOwnerEngine } from "./compose.js";
import type { StatementPlanner } from "./planner.js";
import { SNAPSHOT_TRANSFER_BYTES } from "./snapshot-api.js";
import type { OwnerSnapshotOperations } from "./snapshot-connection.js";

/**
 * The highest sequence of the store's two root slots (each publish writes the next), or null
 * when the session cannot read them.
 */
async function rootSequence(session: StoreSession | undefined): Promise<number | null> {
  if (session?.readRootSlot === undefined) return null;
  let most = -1;
  for (const slot of [0, 1] as const) {
    const value = decodeRootSlot(await session.readRootSlot(slot), true);
    if (value !== null && value.sequence > most) most = value.sequence;
  }
  return most;
}

/**
 * Whether the import published, from the store's root slots: their highest sequence against the
 * one read before it (`true`/`false`), or `{ unknown }` with the error when they cannot be read.
 */
async function published(
  session: StoreSession | undefined,
  before: number | null,
): Promise<boolean | { readonly unknown: unknown }> {
  try {
    const after = await rootSequence(session);
    if (after === null || before === null)
      return { unknown: new Error("The store's root slots cannot be read") };
    return after > before;
  } catch (error) {
    return { unknown: error };
  }
}

/**
 * The snapshot was published, but the owner could not reopen: its caller cancelled while the
 * reopen waited for memory, the reopen could not fit, or it failed (a storage fault, its `cause`).
 * SQLSTATE 53200 either way, so a published import is never answered with a bare storage error
 * (#71 r9 review P1 1). The owner steps down unopened, and a fresh open sees the imported database.
 */
function publishedUnopened(
  cause: unknown,
  why: "cancelled" | "memory" | "failed",
): MemoryAdmissionError {
  const error = new MemoryAdmissionError("native owner reopen after a published import", 0, 0);
  error.message =
    "The snapshot import was published, but " +
    (why === "cancelled"
      ? "it was cancelled while the owner's reopen waited for memory"
      : why === "memory"
        ? "the owner could not reopen in the memory available"
        : "the owner's reopen failed") +
    ": open the database again to see the imported data";
  Object.defineProperty(error, "cause", { value: cause, configurable: true, writable: true });
  return error;
}

export interface NativeOwnerOptions {
  readonly backend: StorageBackend;
  readonly lease: OwnerLease;
  readonly governor: MemoryGovernor;
  readonly planner: StatementPlanner;
  readonly options?: EngineInput["options"];
}

export async function openNativeOwnerEngine(
  input: NativeOwnerOptions,
): Promise<CatalogOwnerEngine> {
  const { backend, lease, governor } = input;
  const scratch = backend.scratch(lease);
  if (scratch === null) throw new SnapshotScopeError("Native owner needs persistent scratch");
  let session: StoreSession | undefined, space: ExtentSpace | undefined, startup: Grant | undefined;
  let path: WritePathImpl | undefined, engine: CatalogOwnerEngine | undefined;
  let closed = false;
  const spillCredit = await governor.admit({
    label: "owner scratch control",
    minimumBytes: SCRATCH_CONTROL_BYTES,
    spillable: false,
  });
  // Held for the owner's lifetime and never released on a reclaim request: a permanent holding,
  // so an admission that only its release could serve is refused at once (53200).
  const unregisterPermanent =
    governor.registerPermanent?.(() => spillCredit.held, "native spill credit") ??
    (() => undefined);
  const scratchMemory = governor.registerCache({
    label: "native scratch",
    evictableBytes: 0,
    evict: () => 0,
  });
  let spill: ScratchSpillService | undefined;
  const closeStorage = async () => {
    const s = space,
      g = startup,
      io = session;
    space = undefined;
    startup = undefined;
    session = undefined;
    try {
      await s?.close();
    } finally {
      g?.close();
      await io?.close();
    }
  };
  /**
   * `kept`: grants the caller still holds through both startup waits (an import's funding: its
   * transport, and its spool copy and source credit until the spool owns them). `signal` ends a
   * wait, never an admission that fits at once (`waitOnly`).
   */
  const reopen = async (kept: readonly Grant[] = [], signal?: AbortSignal) => {
    await closeStorage();
    session = await backend.open(lease);
    // The owner's scratch control grant stays held through this wait. Reopen is exclusive owner
    // work (the old write path is closed): an owner holder chain.
    const reopening = holderChain(governor, "native owner startup");
    try {
      startup = await governor.admit({
        label: "native owner startup",
        minimumBytes: 8 << 20,
        spillable: true,
        holdsCredit: reopening,
        // Its scratch control is a registered permanent holding, which every bound counts
        // already: the wait keeps nothing else but what its caller holds (`kept`).
        holdings: () => ({ grants: kept }),
        ...waitOnly(signal),
      });
    } finally {
      reopening.close();
    }
    space = await openExtentSpace(session, {
      reachable: listedRootExtents(),
      walk: reachableExtents(),
      budget: startup,
      registerCache: (cache) => governor.registerCache(cache),
    });
    // Its surplus is released before the write minimum is admitted: queued behind it for even a
    // moment, a cancelled import's reopen would be withdrawn (`waitOnly`: no grace period).
    startup.release(startup.held - startup.allocated - startup.loaned);
    const opening = WritePathImpl.open({
      session,
      space,
      governor,
      options: input.options ?? { durability: "strict" },
      // The owner's scratch control is held before and during open and recovery.
      ownerHoldings: () => spillCredit.held,
      ownerKept: () => kept,
      ...(signal === undefined ? {} : { waitSignal: signal }),
    });
    path = await opening;
    engine?.installWritePath(path);
    return path;
  };
  const operations: OwnerSnapshotOperations = {
    governor,
    fatal: false,
    exportMinimumBytes: 8 << 20,
    importGrants: snapshotSpoolGrants(SNAPSHOT_TRANSFER_BYTES),
    async export(sink, signal, grant) {
      if (path === undefined) throw new SnapshotScopeError("Native owner is not open");
      validateSnapshotScope(path.catalog);
      // Identity bytes belong to the existing complete export grant.
      if (!grant.allocate(80)) throw new SnapshotScopeError("Lost export identity admission");
      try {
        const id = crypto.getRandomValues(new Uint8Array(16));
        await exportSnapshot(path, id, sink, grant, { signal });
      } finally {
        grant.free(80);
      }
    },
    async import(source, signal, funding) {
      if (path === undefined || space === undefined || spill === undefined)
        throw new SnapshotScopeError("Native owner is not open");
      // Server has drained all sessions, pins and output pools. Close maintenance too.
      const previousId = path.databaseId;
      let archive: Awaited<ReturnType<typeof spoolSnapshotInput>> | undefined;
      let failure: { error: unknown } | undefined;
      // The stored root's slot sequence once the old path has closed: a higher one later means
      // this import published, whatever its acknowledgement said (#71 r7 P1).
      let rootBefore: number | null = null;
      let recoveryFailure: { error: unknown } | undefined;
      let cleanupFailure: { error: unknown } | undefined;
      // The bytes of reading the root slots back (`rootSequence`), held from the start: to learn
      // whether a publication whose acknowledgement was lost took effect when no memory is left
      // (#71 r8 P2: the read was outside the cap). Sized to the larger stored slot, and grown to
      // the new root's before it is published (`beforePublish`), or the import is refused.
      const slotBytes = (root: Uint8Array | null) =>
        root === null ? 0 : root.length + ROOT_SLOT_OVERHEAD;
      const check: Grant[] = [];
      const checkHeld = () => check.reduce((sum, grant) => sum + grant.held, 0);
      const checkBytes = Math.max(slotBytes(space.root), slotBytes(space.previousRoot), 1);
      // How far publication got (#71 r9 review P1 1, P2): never tried (the old database stands:
      // nothing to read back), attempted without an acknowledgement (the store decides), or
      // acknowledged (durable: storage/contract.ts guarantee 1).
      // Set in the load's callbacks (`beforePublish`, `afterPublish`): read as the union.
      let publication = "none" as "none" | "attempted" | "acknowledged";
      try {
        await path.close();
        // Owner work beside the import's own funding, which it reports: served before ordinary
        // admissions, and bounded by what it keeps (#71 r9 review P1 2: queued behind an
        // admission waiting for the import's own grants, neither could ever go).
        const checking = holderChain(governor, "snapshot publication check");
        try {
          check.push(
            await governor.admit({
              label: "snapshot publication check",
              minimumBytes: checkBytes,
              spillable: false,
              signal,
              holdsCredit: checking,
              holdings: () => ({ grants: [funding.transport, ...funding.work] }),
            }),
          );
        } finally {
          checking.close();
        }
        rootBefore = await rootSequence(session);
        const currentLsn = path.appliedLsn;
        await spill.sweep();
        archive = await spoolSnapshotInput(
          source,
          {
            scratch,
            offset: 0,
            capacity: Math.floor(Number.MAX_SAFE_INTEGER / DATA_ALIGN) * DATA_ALIGN,
          },
          governor,
          { signal, maxChunkBytes: SNAPSHOT_TRANSFER_BYTES, funding: funding.work },
        );
        await loadSnapshot(
          archive,
          async () => {
            if (space === undefined || session === undefined)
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
            // The spill credit is a registered permanent holding (counted by every bound).
            permanentBytes: () => spillCredit.held,
            beforePublish: (rootBytes) => {
              const need = rootBytes + ROOT_SLOT_OVERHEAD - checkHeld();
              if (need > 0) {
                const more = governor.tryAdmit({
                  label: "snapshot publication check",
                  minimumBytes: need,
                  spillable: false,
                });
                if (more === null)
                  throw new MemoryAdmissionError("snapshot publication check", need, 0);
                check.push(more);
              }
              // The check is funded: the publish call follows.
              publication = "attempted";
            },
            afterPublish: () => {
              publication = "acknowledged";
            },
            // The check grant is the import's too (#71 r9 review P1 3: left out, a retry one byte
            // over budget waited instead of being refused).
            retainedBytes: () =>
              checkHeld() +
              funding.transport.held +
              spillCredit.held +
              (startup?.held ?? 0) +
              (space?.stats.retainedBytes ?? 0) +
              FIXED_CACHE_BYTES,
          },
        );
      } catch (error) {
        failure = { error };
      } finally {
        try {
          try {
            await archive?.close();
          } finally {
            await spill.sweep();
          }
        } catch (error) {
          cleanupFailure = { error };
          operations.fatal = true;
          operations.fatalError = error;
        } finally {
          // Publication failure is indeterminate. Read physical slots; never keep the old path.
          // What an import that failed before its spool finished no longer needs is released
          // before the reopen, so recovery fits where the old owner did (#71 r7 P2): spool credit
          // the spool never took, and input it never read (its transport payload; a spool that
          // stopped part way has ended it already).
          if (archive === undefined) {
            for (const grant of funding.work) grant.close();
            await source[Symbol.asyncIterator]().return?.();
          }
          try {
            // What the import still holds is held through this reopen's waits (#71 r6 P1), and
            // its cancellation ends a wait there, never a reopen that fits at once (`waitOnly`).
            await reopen([funding.transport, ...funding.work, ...check], signal);
          } catch (error) {
            // The reopen was withdrawn by the cancellation, refused for memory (at once, by its
            // precheck, or in its wait), or failed (a storage fault): what the caller is told
            // follows what the store holds, not the acknowledgement (one may be lost after a durable
            // publish; #71 r8 P1). Published: the typed 53200 saying so, whatever ended the reopen.
            // Unpublished: the caller's own reason when it cancelled, else the refusal or the fault
            // itself (a bare storage error always means the old database stands). Unknown (the
            // deciding read failed): `ImportOutcomeUnknownError` with that error (#71 r9 review
            // P1 1: never a bare storage error).
            let ended: unknown;
            const cancelled = signal.aborted && error === signal.reason;
            const memory = (error as { sqlState?: unknown } | null)?.sqlState === "53200";
            // How far publication got decides what is read: nothing when it was never tried
            // (the old database stands) or was acknowledged (it is durable); the root slots only
            // when an attempt's acknowledgement was lost (#71 r9 review P1 1 and P2).
            const decided =
              publication === "none"
                ? false
                : publication === "acknowledged"
                  ? true
                  : await published(session, rootBefore);
            if (decided === true)
              ended = publishedUnopened(
                error,
                cancelled ? "cancelled" : memory ? "memory" : "failed",
              );
            else if (decided === false)
              ended = (cancelled || memory) && signal.aborted ? signal.reason : error;
            // Neither the acknowledgement nor the slots can say: the deciding read's error, or for
            // a storage fault in the reopen that fault (the slots read through the same store).
            else
              ended = new ImportOutcomeUnknownError({
                cause: cancelled || memory ? decided.unknown : error,
              });
            operations.fatal = true;
            operations.fatalError = ended;
            recoveryFailure = { error: ended };
          } finally {
            for (const grant of check) grant.close();
          }
        }
      }
      // Native publication is atomic. A recovered new identity proves that this
      // import committed, even if a post-publication I/O or cancellation rejected.
      if (recoveryFailure !== undefined)
        throw recoveryFailure.error instanceof Error
          ? recoveryFailure.error
          : new Error("Native snapshot recovery failed", { cause: recoveryFailure.error });
      if (cleanupFailure !== undefined)
        throw cleanupFailure.error instanceof Error
          ? cleanupFailure.error
          : new Error("Snapshot scratch cleanup failed", { cause: cleanupFailure.error });
      // The old database recovered: nothing was published. A caller that cancelled gets its own
      // reason, whatever else failed beside it (#71 r8 P2: a publish refused as it cancelled).
      if (failure !== undefined && path.databaseId === previousId) {
        if (signal.aborted) throw signal.reason;
        throw failure.error instanceof Error
          ? failure.error
          : new Error("Native snapshot load failed", { cause: failure.error });
      }
    },
  };
  try {
    spill = new ScratchSpillService(scratch, { budget: spillCredit, memory: scratchMemory });
    await spill.sweep();
    const opened = await reopen();
    engine = composeEngine({
      writePath: opened,
      planner: input.planner,
      governor,
      spill,
      snapshots: operations,
      reads: { open: (pages, chunk, options) => ChunkReader.open(pages, chunk, options) },
      async closeStorage() {
        if (closed) return;
        closed = true;
        try {
          await closeStorage();
        } finally {
          try {
            await spill?.close();
          } finally {
            scratchMemory.unregister?.();
            unregisterPermanent();
            spillCredit.close();
          }
        }
      },
    });
    return engine;
  } catch (error) {
    try {
      await path?.close();
    } finally {
      try {
        await closeStorage();
      } finally {
        try {
          await spill?.close();
        } finally {
          scratchMemory.unregister?.();
          unregisterPermanent();
          spillCredit.close();
        }
      }
    }
    throw error;
  }
}
