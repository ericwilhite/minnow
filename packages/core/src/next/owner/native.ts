/** Native owner composition. The host owns the lease; this engine owns sessions/spaces.
 * Replacement runs only under OwnerServer's exclusive snapshot barrier. */
import type { StorageBackend, OwnerLease, StoreSession } from "../storage/contract.js";
import { DATA_ALIGN } from "../storage/contract.js";
import { decodeRootSlot } from "../storage/root-slot.js";
import { ROOT_SLOT_MAX_BYTES } from "../durable-format.js";
import { ImportNotPublishedError, ImportOutcomeUnknownError } from "./errors.js";
import {
  waitOnly,
  holderChain,
  MemoryAdmissionError,
  type MemoryGovernor,
  type Grant,
  type WaitingHoldings,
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
import { directChunkReads } from "../exec/scan.js";
import { composeEngine, type CatalogOwnerEngine } from "./compose.js";
import type { StatementPlanner } from "./planner.js";
import { SNAPSHOT_TRANSFER_BYTES } from "./snapshot-api.js";
import { createSnapshotCheckValidator, createSnapshotFtsRenderer } from "./snapshot-check.js";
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
 * Whether the import published, from the store's root slots against the highest sequence read
 * before it: `true` when either slot holds a newer root (each publish writes the next sequence,
 * so one readable newer slot proves it, whatever the other does; #71 r10 review P2), `false` when
 * both read and neither is newer, else `{ unknown }` with what prevented the read.
 */
async function published(
  session: StoreSession | undefined,
  before: number | null,
): Promise<boolean | { readonly unknown: unknown }> {
  if (session?.readRootSlot === undefined || before === null)
    return { unknown: new Error("The store's root slots cannot be read") };
  let unread: { readonly error: unknown } | undefined;
  for (const slot of [0, 1] as const)
    try {
      const value = decodeRootSlot(await session.readRootSlot(slot), true);
      if (value !== null && value.sequence > before) return true;
    } catch (error) {
      unread ??= { error };
    }
  return unread === undefined ? false : { unknown: unread.error };
}

type Publication = "none" | "attempted" | "acknowledged";

/** A memory refusal (SQLSTATE 53200). */
const isMemoryRefusal = (error: unknown): boolean =>
  typeof error === "object" &&
  error !== null &&
  (error as { sqlState?: unknown }).sqlState === "53200";

/** An import's faults, by where each arose. */
interface ImportFaults {
  /** The spool or the load, the publish among them. */
  load?: { readonly error: unknown };
  /** Closing the spooled archive, sweeping scratch, ending unread input. */
  cleanup?: { readonly error: unknown };
  /** Reopening the store (never the old path). */
  reopen?: { readonly error: unknown };
}

/** What an import answers: its error (none: it succeeded), and whether the owner steps down. */
interface ImportAnswer {
  readonly error?: Error;
  /** Answered with the caller's own cancellation reason, as it gave it (`AbortSignal.reason`). */
  readonly cancelled?: true;
  readonly fatal: boolean;
}

/**
 * The one answer of an import that has run (#71 r10 review P1 1): every fault after the root
 * write was called comes here, the cleanup's among them. Whether it published is decided first:
 * - never attempted: it did not; acknowledged: it did (durable);
 * - attempted without an acknowledgement: the reopened store's identity says, else the root slots
 *   (`slots`), else nobody can.
 *
 * Then:
 * - published: success when the owner reopened and cleaned up; else the typed 53200 saying it was
 *   published (`publishedUnopened`), the fault as its cause;
 * - not published: the caller's own reason when it cancelled, whatever else failed (#71 r8 P2,
 *   r10 review P2); after an attempt, `ImportNotPublishedError`, its cause the fault that stopped the
 *   publish and a failed reopen beside it (`reopenError`); else
 *   (no attempt) the fault itself, so a bare storage error means no publish was attempted;
 * - unknown: `ImportOutcomeUnknownError` (40003), its cause what prevented the decision (the
 *   slots' read fault), even when the reopen failed too.
 *
 * A fault in the reopen or the cleanup leaves the owner unusable: it steps down (`fatal`).
 */
function importAnswer(input: {
  readonly publication: Publication;
  readonly slots: boolean | { readonly unknown: unknown } | null;
  readonly reopened: boolean | null;
  readonly faults: ImportFaults;
  readonly signal: AbortSignal;
}): ImportAnswer {
  const { publication, slots, reopened, faults, signal } = input;
  const fatal = faults.reopen !== undefined || faults.cleanup !== undefined;
  const decided =
    publication === "none"
      ? false
      : publication === "acknowledged"
        ? true
        : (reopened ?? slots ?? { unknown: new Error("The store's root slots were not read") });
  if (decided === true) {
    if (faults.reopen !== undefined) {
      const error = faults.reopen.error;
      const cancelled = signal.aborted && error === signal.reason;
      return {
        error: publishedUnopened(
          error,
          cancelled ? "cancelled" : isMemoryRefusal(error) ? "memory" : "failed",
        ),
        fatal,
      };
    }
    if (faults.cleanup !== undefined)
      return { error: publishedUnopened(faults.cleanup.error, "cleanup"), fatal };
    return { fatal };
  }
  if (decided === false) {
    const fault = faults.reopen ?? faults.load ?? faults.cleanup;
    if (fault === undefined) return { fatal };
    if (signal.aborted) return { cancelled: true, fatal };
    // After an attempt, typed: the store failed as it published, and nothing was published (lead
    // ruling 2026-12-01, #71 r11 review P2). A bare error means no publish was attempted. Its
    // cause is the fault that stopped the publish; a reopen that failed too is beside it (#71
    // r12 review P3).
    if (publication !== "none") {
      const stopped = faults.load ?? fault;
      return {
        error: new ImportNotPublishedError({
          cause: stopped.error,
          ...(faults.reopen !== undefined && faults.reopen !== stopped
            ? { reopenError: faults.reopen.error }
            : {}),
        }),
        fatal,
      };
    }
    return {
      error:
        fault.error instanceof Error
          ? fault.error
          : new Error("Native snapshot import failed", { cause: fault.error }),
      fatal,
    };
  }
  // Neither the acknowledgement, the reopened store nor the slots can say: what prevented the
  // decision (#71 r10 review: the reopen's own fault, when it failed too, used to take its place).
  return { error: new ImportOutcomeUnknownError({ cause: decided.unknown }), fatal };
}

/**
 * The snapshot was published, but the owner could not reopen: its caller cancelled while the
 * reopen waited for memory, the reopen could not fit, or it failed (a storage fault, its `cause`);
 * or cleaning up after it failed (#71 r10 review P1 1, the fault its `cause`).
 * SQLSTATE 53200 either way, so a published import is never answered with a bare storage error
 * (#71 r9 review P1 1). The owner steps down unopened, and a fresh open sees the imported database.
 */
function publishedUnopened(
  cause: unknown,
  why: "cancelled" | "memory" | "failed" | "cleanup",
): MemoryAdmissionError {
  const error = new MemoryAdmissionError("native owner reopen after a published import", 0, 0);
  error.message =
    "The snapshot import was published, but " +
    (why === "cancelled"
      ? "it was cancelled while the owner's reopen waited for memory"
      : why === "memory"
        ? "the owner could not reopen in the memory available"
        : why === "cleanup"
          ? "cleaning up after it failed"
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
      // Every fault of the import, by where it arose: answered once, by `importAnswer` (#71 r10
      // review P1 1: a cleanup fault after a durable publish was answered bare).
      const faults: ImportFaults = {};
      // The root slots read when an attempt's acknowledgement was lost (`published`).
      let slots: boolean | { readonly unknown: unknown } | null = null;
      // The stored root's slot sequence once the old path has closed: a higher one later means
      // this import published, whatever its acknowledgement said (#71 r7 P1).
      let rootBefore: number | null = null;
      // The bytes of reading the root slots back (`rootSequence`): the most a slot holds, torn or
      // not (`ROOT_SLOT_MAX_BYTES`; #71 r9 review P2, lead ruling 2026-11-30: a torn slot has no
      // decoded root to size from, and was read past the cap). Admitted beside the import's own
      // funding before the baseline read (a cap too small for it refuses the import there, typed)
      // and released after it; reserved again from the publish attempt to its acknowledgement,
      // and through the deciding read when the acknowledgement is lost.
      const check: Grant[] = [];
      const checkHeld = () => check.reduce((sum, grant) => sum + grant.held, 0);
      const releaseCheck = () => {
        for (const grant of check.splice(0)) grant.close();
      };
      // How far publication got (#71 r9 review P1 1, P2): never tried (the old database stands:
      // nothing to read back), attempted without an acknowledgement (the store decides), or
      // acknowledged (durable: storage/contract.ts guarantee 1). Set at the store's own boundary,
      // immediately around its root write (`durableWrite`; #71 r10 review P1 2: set around the
      // whole publish, a metadata fault before the write read as attempted and one after the
      // acknowledgement as unacknowledged). Read as the union.
      let publication = "none" as Publication;
      // What the import keeps while its check waits: its funding, the load's grant (`kept`) once
      // there is one, and the owner's startup grant; its space's retained bytes and fixed cache as
      // the load counts them (outside any grant).
      const keeps = (kept: readonly Grant[]): WaitingHoldings => ({
        grants: [
          funding.transport,
          ...funding.work,
          ...kept,
          ...(startup === undefined ? [] : [startup]),
        ],
        retainedInput: () => (space?.stats.retainedBytes ?? 0) + FIXED_CACHE_BYTES,
      });
      // Owner work beside what the import keeps, which it reports: served before ordinary
      // admissions, and bounded by what it keeps (#71 r9 review P1 2: queued behind an admission
      // waiting for the import's own grants, neither could ever go). A bound that can never hold
      // it refuses at once (typed).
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
      try {
        await path.close();
        await reserveCheck(ROOT_SLOT_MAX_BYTES, []);
        rootBefore = await rootSequence(session);
        // Nothing reads a slot again before a publish is attempted: the common path holds the
        // reserve only for the reads.
        releaseCheck();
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
            checkValidator: createSnapshotCheckValidator(),
            ftsRenderer: createSnapshotFtsRenderer(),
            // The spill credit is a registered permanent holding (counted by every bound).
            permanentBytes: () => spillCredit.held,
            beforePublish: async (_rootBytes, kept) => {
              // Again, now beside the load's own grant too. Refused, the old database stands.
              const need = ROOT_SLOT_MAX_BYTES - checkHeld();
              if (need > 0) await reserveCheck(need, kept);
            },
            durableWrite: {
              attempting: () => {
                publication = "attempted";
              },
              durable: () => {
                publication = "acknowledged";
                // Durable: no slot is read to decide it.
                releaseCheck();
              },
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
        faults.load = { error };
      } finally {
        try {
          try {
            await archive?.close();
          } finally {
            await spill.sweep();
          }
          // What an import that failed before its spool finished no longer needs is released
          // before the reopen, so recovery fits where the old owner did (#71 r7 P2): spool credit
          // the spool never took, and input it never read (its transport payload; a spool that
          // stopped part way has ended it already).
          if (archive === undefined) {
            for (const grant of funding.work) grant.close();
            await source[Symbol.asyncIterator]().return?.();
          }
        } catch (error) {
          faults.cleanup = { error };
        }
        // A lost acknowledgement is decided from the slots now, while the check's reserve funds
        // the read; the reserve is released before the reopen, which needs what the old owner did
        // (lead ruling 2026-11-30: held only from the attempt to the outcome).
        if (publication === "attempted") slots = await published(session, rootBefore);
        releaseCheck();
        try {
          // Never the old path. What the import still holds is held through this reopen's waits
          // (#71 r6 P1), and its cancellation ends a wait there, never a reopen that fits at once
          // (`waitOnly`).
          await reopen([funding.transport, ...funding.work], signal);
        } catch (error) {
          faults.reopen = { error };
        } finally {
          releaseCheck();
        }
      }
      // What the reopened store holds, when it reopened: a new identity is this import's.
      const answer = importAnswer({
        publication,
        slots,
        reopened: faults.reopen === undefined ? path.databaseId !== previousId : null,
        faults,
        signal,
      });
      if (answer.fatal) {
        operations.fatal = true;
        operations.fatalError = answer.cancelled === true ? signal.reason : answer.error;
      }
      if (answer.cancelled === true) throw signal.reason;
      if (answer.error !== undefined) throw answer.error;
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
      reads: directChunkReads,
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
