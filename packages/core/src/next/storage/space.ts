import { ownedController } from "../signals.js";
import { makeResidentWriterInput } from "./writer-resident.js";
import { createWriterExtentView } from "./writer-view.js";
import {
  WriterInventory,
  WRITER_INVENTORY_WINDOW,
  writerInventoryBytes,
} from "./writer-inventory.js";
/** Extent allocation and ownership over StoreSession. Two-generation reclaim keeps a disk queue of
 * immutable before/after snapshots; the capped free-run arena never treats its unknown complement
 * as ownership. Every ownership removal/transition is serialized through one mutation barrier.
 */
import { pauseIfDue, type TaskWork } from "../task.js";
import { countOperations } from "./operations.js";
import { xxHash32 } from "../hash/xxhash32.js";
import {
  DATA_ALIGN,
  OwnershipLostError,
  StoreClosedError,
  StoreCorruptionError,
  type DataRange,
  type StoreSession,
} from "./contract.js";
import {
  MAX_BLOB_BYTES,
  ReadDeniedError,
  SpaceFailedError,
  type WriteOptions,
  type BlobRef,
  type ByteBudget,
  type ExtentBuilder,
  type ExtentRef,
  type ExtentReader,
  type ExtentSpace,
  type ExtentWriter,
  type OpenExtentSpace,
  type OpenSpaceOptions,
  type PeekOptions,
  type PendingBlob,
  type PublishChange,
  type ReachableExtents,
  type ReadLease,
  type ReadOptions,
  type SpaceStats,
  type WriterState,
  type WrittenExtent,
} from "./extents.js";
import type { ExtentList } from "./extent-list.js";
import { BoundedFreeSpaceMap, runArenaBytes } from "./bounded-free-space.js";
import { PageCache } from "./page-cache.js";
import { RootPins, type RootPin } from "./root-pins.js";
import { ExtentReservation, type SealPlan } from "./reservation.js";
import { MAX_SLAB } from "./slabs.js";
import { ROOT_SLOT_MAX_BYTES } from "../durable-format.js";
import { RootMemory, rootBytesAtOpen, type RootFrame } from "./root-memory.js";
import { decodeRootSlot } from "./root-slot.js";
import { quotaRefusal, StoreQuotaError } from "../storage-errors.js";
import { logHeaderRootSequence } from "./durable-header.js";
import { MetadataMutex } from "./metadata-mutex.js";
import {
  prepareRetirementInventory,
  RETIREMENT_PREPARATION_BYTES,
  type RetirementPreparationContext,
} from "./retirement-prepare.js";
import {
  borrowRetirementInventory,
  makeRetirementInventory,
  RETIREMENT_OWNER_BYTES,
} from "./retirement-inventory.js";
import type {
  RetirementInput,
  RetirementOptions,
  RetirementInventory,
} from "./retirement-contract.js";
import { captureAudit, clearCapture, flattenCapture, type AuditCapture } from "./audit-capture.js";
import { MetadataJournal, MetadataWorkspace, type ChainPosition } from "./metadata-journal.js";
import { MetadataOverflow } from "./metadata-overflow.js";
import {
  saveNativeList,
  saveExtentInput,
  reconstructState,
  reconstructNativeState,
  disposeAll as discardPrepared,
  disposeSnapshot,
  type ReconstructedState,
} from "./extent-snapshot.js";
import { RetirementTickets } from "./retirement-tickets.js";
import { PAIR_FRAMES_START, pairPhase, type MetadataWork } from "./metadata-work.js";
import { sortExtents, mergeExtents, openPairs } from "./metadata-extents.js";
import { validatePublication, releaseWorklist } from "./publication-validation.js";
const alignDown = (value: number) => value - (value % DATA_ALIGN);
export const BUILDER_BUFFER_BYTES = 256 * 1024;
class Mutex {
  #tail: Promise<void> = Promise.resolve();
  async run<T>(work: () => Promise<T>): Promise<T> {
    const previous = this.#tail;
    let done!: () => void;
    this.#tail = new Promise<void>((resolve) => {
      done = resolve;
    });
    await previous;
    try {
      return await work();
    } finally {
      done();
    }
  }
}
interface MutationGuard {
  readonly space: Space;
}
/** A copy of the allocator's side of the books. */
interface FreeRuns {
  /** Tracked runs in order, as `start, end` pairs. */
  readonly pairs: Float64Array;
  readonly end: number;
  readonly untracked: number;
}
type ListLease = ReturnType<NonNullable<ReachableExtents["openList"]>>;
function listLease(
  root: Uint8Array | null,
  source: ReachableExtents,
  budget: ByteBudget,
  supplied?: ExtentList,
): ListLease | null {
  if (supplied !== undefined || root === null)
    return { list: supplied ?? [], release: () => undefined };
  return source.openList?.(root, budget) ?? null;
}
/** Format descriptors are immutable and admitted before return. Keep their credit in C,
 * instead of keeping the startup grant alive or decoding again during publication.
 */
function retainedListLease(
  root: Uint8Array | null,
  source: ReachableExtents,
  startup: ByteBudget,
  roots: RootMemory,
): ListLease | null {
  const budget = roots.leaseBudget(startup);
  let lease: ListLease | null = null;
  try {
    lease = listLease(root, source, budget);
    if (lease === null) {
      budget.close();
      return null;
    }
    budget.transfer();
    const owned = lease;
    let held = true;
    return {
      list: owned.list,
      release() {
        if (!held) return;
        held = false;
        try {
          owned.release();
        } finally {
          budget.close();
        }
      },
    };
  } catch (error) {
    try {
      lease?.release();
    } finally {
      budget.close();
    }
    throw error;
  }
}

function rootInput(
  root: Uint8Array | null,
  source: ReachableExtents,
  reader: ExtentReader,
  budget: ByteBudget,
  work?: TaskWork,
): AsyncIterable<ExtentRef> {
  return (async function* () {
    if (root === null) return;
    for await (const ref of source(root, reader, budget, work))
      yield "extent" in ref ? ref.extent : ref;
  })();
}
async function snapshotRoot(
  root: Uint8Array | null,
  source: ReachableExtents,
  reader: ExtentReader,
  budget: ByteBudget,
  dataLength: number,
  journal: MetadataJournal,
  cache: PageCache,
  work?: TaskWork,
): Promise<number> {
  const lease = listLease(root, source, budget);
  try {
    return lease === null
      ? await saveExtentInput(
          journal,
          rootInput(root, source, reader, budget, work),
          source.ordered === true,
          dataLength,
          work,
        )
      : await saveNativeList(journal, cache, lease.list, dataLength, work);
  } finally {
    lease?.release();
  }
}
/**
 * Refuses a store that has no valid root while its log holds frames or a written header: its
 * data is the log's and the lost root's, so it must never be opened as a fresh, empty store.
 */
async function refuseLogWithoutRoot(session: StoreSession): Promise<void> {
  if (session.logLength() > 0)
    throw new StoreCorruptionError(
      "Cannot initialize a fresh store: durable WAL exists with no valid root",
    );
  const headers = await session.readLogHeaders();
  if (headers.some((header) => header?.some((byte) => byte !== 0) === true))
    throw new StoreCorruptionError(
      "Cannot initialize a fresh store: durable WAL exists with no valid root",
    );
}

export const openExtentSpace: OpenExtentSpace = async (source, options) => {
  options.signal?.throwIfAborted();
  const session = countOperations(source);
  const cache = new PageCache(session);
  cache.attach(options.registerCache(cache), true);
  let roots: RootMemory | null = null,
    currentFrame: RootFrame | null = null,
    previousFrame: RootFrame | null = null,
    nextSlot: 0 | 1 = 0,
    nextSequence = 1;
  let workspace: MetadataWorkspace | null = null,
    map: BoundedFreeSpaceMap | null = null,
    opened: Space | null = null,
    overflow: MetadataOverflow | null = null;
  let initialCurrent: ListLease | null = null,
    initialPrevious: ListLease | null = null;
  try {
    roots = RootMemory.create(options.registerCache);
    const rootMemory = roots;
    if (session.readRootSlot === undefined)
      throw new TypeError("Extent space needs admitted native root slots");
    // S is charged but its slab buffers do not exist yet: one native root response at a time
    // borrows that allowance. Copy into C, drop the response, then request the other slot.
    const readSlot = async (slot: 0 | 1) => {
      const raw = await session.readRootSlot?.(slot);
      if (raw !== null && raw !== undefined && raw.length > ROOT_SLOT_MAX_BYTES)
        return { decoded: null, oversized: true, nonEmptyInvalid: true };
      const value = decodeRootSlot(raw ?? null, true);
      if (value === null)
        return {
          decoded: null,
          oversized: false,
          nonEmptyInvalid: raw !== null && raw !== undefined && raw.length > 0,
        };
      return {
        decoded: {
          slot,
          sequence: value.sequence,
          frame: await rootMemory.copy(value.root, options.budget, options),
        },
        oversized: false,
        nonEmptyInvalid: false,
      };
    };
    const slot0 = await readSlot(0);
    const first = slot0.decoded;
    currentFrame = first?.frame ?? null;
    const slot1 = await readSlot(1);
    const second = slot1.decoded;
    const oversizedRoot = slot0.oversized || slot1.oversized;
    const nonEmptyInvalidRoots = (slot0.nonEmptyInvalid ? 1 : 0) + (slot1.nonEmptyInvalid ? 1 : 0);
    let currentSlot: {
      readonly slot: 0 | 1;
      readonly sequence: number;
      readonly frame: RootFrame;
    } | null = null;
    let previousSlot: {
      readonly slot: 0 | 1;
      readonly sequence: number;
      readonly frame: RootFrame;
    } | null = null;
    if (first !== null && (second === null || first.sequence > second.sequence)) {
      currentSlot = first;
      previousSlot = second;
      currentFrame = first.frame;
      previousFrame = second?.frame ?? null;
      nextSlot = 1;
      nextSequence = first.sequence + 1;
    } else if (second !== null) {
      currentSlot = second;
      previousSlot = first !== null && first.sequence < second.sequence ? first : null;
      currentFrame = second.frame;
      previousFrame = previousSlot?.frame ?? null;
      if (first !== null && previousSlot === null) first.frame.release();
      nextSlot = 0;
      nextSequence = second.sequence + 1;
    } else if (oversizedRoot) {
      throw new StoreCorruptionError("Root slot exceeds 1 MiB payload");
    } else if (nonEmptyInvalidRoots === 2) {
      throw new StoreCorruptionError("Both root slots are corrupt");
    }
    // No valid root over a durable log is a damaged store, not a fresh one. Refuse it here,
    // before the opening audit, the tail release or the orphan reclaim below can shrink or
    // delete a single data byte: with no root nothing is reachable, so they would free it all,
    // and putting the roots back could no longer recover the data the log refers to.
    if (currentSlot === null && options.allowLogWithoutRoot !== true)
      await refuseLogWithoutRoot(session);
    cache.activateReadSlab();
    const dataLength = await session.dataLength();
    workspace = MetadataWorkspace.create(options.budget);
    // No cursor frames are live during the paged physical audit; its native index page uses W.
    if (options.verifyAtOpen === true) await session.audit?.(options.signal);
    const pages = session.metadata?.();
    if (pages === undefined || pages === null)
      throw new TypeError("Extent space needs fenced private metadata backing");
    const backing = (overflow = new MetadataOverflow(pages, options.registerCache));
    const reader = {
      dataLength,
      read: (refs: readonly BlobRef[], read: ReadOptions) => cache.read(refs, read),
      peek: (ref: BlobRef, peek?: PeekOptions) => cache.peek(ref, peek),
    };
    const recordOrphans = session.reclaimsInterior === true;
    const activeWorkspace = workspace;
    const reconstructPair = async (
      activeCurrent: RootFrame | null,
      activePrevious: RootFrame | null,
    ): Promise<{
      readonly journal: MetadataJournal;
      readonly current: number;
      readonly previous: number;
      readonly initialLists: readonly [ListLease, ListLease] | null;
      readonly reconstruction: ReconstructedState;
    }> => {
      await backing.reset();
      const attemptJournal = new MetadataJournal(backing, activeWorkspace);
      let attemptCurrentLease: ListLease | null = null,
        attemptPreviousLease: ListLease | null = null,
        attemptCurrent = 0,
        attemptPrevious = 0;
      try {
        attemptCurrentLease = retainedListLease(
          activeCurrent?.bytes ?? null,
          options.reachable,
          options.budget,
          rootMemory,
        );
        attemptPreviousLease = retainedListLease(
          activePrevious?.bytes ?? null,
          options.reachable,
          options.budget,
          rootMemory,
        );
        let attemptLists: readonly [ListLease, ListLease] | null = null;
        let attemptReconstruction: ReconstructedState;
        if (attemptCurrentLease !== null && attemptPreviousLease !== null) {
          attemptLists = [attemptCurrentLease, attemptPreviousLease];
          if (
            activeCurrent === null &&
            activePrevious === null &&
            dataLength === 0 &&
            attemptCurrentLease.list.length === 0 &&
            attemptPreviousLease.list.length === 0
          ) {
            options.signal?.throwIfAborted();
            attemptReconstruction = {
              map: BoundedFreeSpaceMap.create(DATA_ALIGN, runArenaBytes(0), options.budget),
              previousOnlyBytes: 0,
              trackedOrphans: 0,
              untrackedOrphans: 0,
            };
          } else {
            attemptReconstruction = await reconstructNativeState(
              attemptJournal,
              cache,
              attemptCurrentLease.list,
              attemptPreviousLease.list,
              dataLength,
              options.budget,
              options,
              recordOrphans,
            );
          }
        } else {
          attemptCurrentLease?.release();
          attemptCurrentLease = null;
          attemptPreviousLease?.release();
          attemptPreviousLease = null;
          attemptCurrent = await snapshotRoot(
            activeCurrent?.bytes ?? null,
            options.reachable,
            reader,
            options.budget,
            dataLength,
            attemptJournal,
            cache,
            options,
          );
          attemptPrevious = await snapshotRoot(
            activePrevious?.bytes ?? null,
            options.reachable,
            reader,
            options.budget,
            dataLength,
            attemptJournal,
            cache,
            options,
          );
          attemptReconstruction = await reconstructState(
            attemptJournal,
            cache,
            attemptCurrent,
            attemptPrevious,
            dataLength,
            options.budget,
            options,
            recordOrphans,
          );
        }
        return {
          journal: attemptJournal,
          current: attemptCurrent,
          previous: attemptPrevious,
          initialLists: attemptLists,
          reconstruction: attemptReconstruction,
        };
      } catch (error) {
        try {
          attemptCurrentLease?.release();
        } finally {
          attemptPreviousLease?.release();
        }
        throw error;
      }
    };
    const discardAttempt = (attempt: Awaited<ReturnType<typeof reconstructPair>>): void => {
      try {
        attempt.initialLists?.[0].release();
      } finally {
        try {
          attempt.initialLists?.[1].release();
        } finally {
          attempt.reconstruction.map.close();
        }
      }
    };
    let built: Awaited<ReturnType<typeof reconstructPair>>;
    try {
      built = await reconstructPair(currentFrame, previousFrame);
    } catch (error) {
      if (!(error instanceof StoreCorruptionError) || currentSlot === null || previousSlot === null)
        throw error;
      let previousValid = false;
      try {
        const probePrevious = await reconstructPair(previousSlot.frame, null);
        discardAttempt(probePrevious);
        previousValid = true;
      } catch (previousError) {
        if (!(previousError instanceof StoreCorruptionError)) throw previousError;
      }
      if (!previousValid) {
        // Isolate a corrupt previousRoot when currentRoot reconstructs cleanly.
        built = await reconstructPair(currentSlot.frame, null);
        previousSlot.frame.release();
        previousSlot = null;
        previousFrame = null;
      } else {
        // previousRoot is intact; check whether currentRoot is itself damaged or whether both
        // roots are individually valid and contradict each other across roots.
        let currentError: StoreCorruptionError | null = null;
        try {
          const probeCurrent = await reconstructPair(currentSlot.frame, null);
          discardAttempt(probeCurrent);
        } catch (probeError) {
          if (!(probeError instanceof StoreCorruptionError)) throw probeError;
          currentError = probeError;
        }
        if (currentError === null) throw error;
        // currentRoot's extent-list is corrupt. Fall back to previousRoot only when canRollback
        // proves both roots share the same log incarnation and currentRoot holds no new staged
        // table/FTS state absent from previousRoot (so loadSnapshot, recycleLog, and staged bulk
        // commits never roll back or truncate data before WAL replay), AND positive log-header
        // evidence confirms no writes were acknowledged past previousRoot.
        if (
          options.reachable.canRollback?.(
            currentSlot.frame.bytes,
            previousSlot.frame.bytes,
            options.budget,
          ) !== true
        )
          throw currentError;
        const headers = await session.readLogHeaders();
        let evidence = false;
        for (const slot of headers) {
          const seq = logHeaderRootSequence(slot, StoreCorruptionError);
          if (seq !== null && seq > previousSlot.sequence) throw currentError;
          if (seq !== null) evidence = true;
        }
        if (!evidence) throw currentError;
        built = await reconstructPair(previousSlot.frame, null);
        const corruptSlot = currentSlot;
        currentSlot = previousSlot;
        previousSlot = null;
        currentFrame = currentSlot.frame;
        previousFrame = null;
        corruptSlot.frame.release();
        nextSlot = corruptSlot.slot;
        nextSequence = Math.max(corruptSlot.sequence, currentSlot.sequence) + 1;
      }
    }
    const { journal, current, previous, initialLists, reconstruction } = built;
    initialCurrent = initialLists?.[0] ?? null;
    initialPrevious = initialLists?.[1] ?? null;
    map = reconstruction.map;
    workspace.transfer(options.registerCache);
    map.transfer(options.registerCache);
    const space = new Space(
      session,
      options,
      cache,
      map,
      dataLength,
      workspace,
      journal,
      backing,
      current,
      previous,
      roots,
      currentFrame,
      previousFrame,
      nextSlot,
      nextSequence,
      initialLists,
    );
    opened = space;
    initialCurrent = null;
    initialPrevious = null;
    // Semantic verification precedes every release/truncate. A structurally valid but incomplete
    // list must not destroy the very extent whose full walk proves it incomplete.
    if (options.verifyAtOpen === true && options.walk !== undefined) await space.audit();
    await space.initialize(
      reconstruction.previousOnlyBytes,
      reconstruction.trackedOrphans,
      reconstruction.untrackedOrphans,
    );
    const pending = pauseIfDue(options);
    if (pending !== undefined) await pending;
    return space;
  } catch (error) {
    if (opened !== null) await opened.close();
    else {
      try {
        initialCurrent?.release();
      } finally {
        initialPrevious?.release();
      }
      currentFrame?.release();
      previousFrame?.release();
      roots?.close();
    }
    map?.close();
    workspace?.close();
    overflow?.close();
    cache.close();
    throw error;
  }
};

/** What a failed space refuses writers with: full storage by its own name, else the failure. */
const failedAs = (failed: Error): Error => quotaRefusal(failed) ?? new SpaceFailedError(failed);

class Space implements ExtentSpace {
  readonly #session: StoreSession;
  readonly #reachable: ReachableExtents;
  readonly #walk: ReachableExtents | null;
  readonly #budget: ByteBudget;
  readonly #cache: PageCache;
  readonly #map: BoundedFreeSpaceMap;
  readonly #ledger: RootPins;
  readonly #metadata = new MetadataMutex();
  readonly #auditing = new Mutex();
  readonly #audits = new Set<Promise<void>>();
  readonly #retirementPreparing = new Set<{
    readonly stop: AbortController;
    readonly run: Promise<RetirementInventory>;
  }>();
  readonly #retirementInventories = new Set<RetirementInventory>();
  readonly #tickets: RetirementTickets;
  #currentSnapshot: number;
  #previousSnapshot: number;
  #initialRetiredBytes = 0;
  #initialized = false;
  #reclaimWanted = false;
  #reclaimPending: Promise<void> | null = null;
  /** Unpublished owners, including abort ranges whose platform release failed. */
  readonly writers = new Set<Writer>();
  readonly #publishing = new Mutex();
  readonly #mutations = new Mutex();
  #activeMutation: MutationGuard | null = null;
  #closing = false;
  #closePromise: Promise<void> | null = null;
  readonly writeLock = new Mutex();
  #writeSlab = new Uint8Array(0);
  get writeSlab(): Uint8Array {
    if (this.#writeSlab.length === 0 && !this.#closed) this.#writeSlab = new Uint8Array(MAX_SLAB);
    return this.#writeSlab;
  }
  /** The builder whose bytes the write slab holds, from its aligned logical `start`. */
  staged: { builder: Builder; start: number; length: number } | null = null;
  readonly #background = new Set<Promise<void>>();
  #rootFrame: RootFrame | null;
  #previousFrame: RootFrame | null;
  #failed: Error | null = null;
  #closed = false;
  #releasingBytes = 0;
  /** The retired part of `#releasingBytes` (so waiting debt excludes it). */
  #releasingRetired = 0;
  #relocations = 0;
  /** Bytes the data space holds as far as this space knows (written or kept since open). */
  #fileLength: number;

  constructor(
    session: StoreSession,
    options: OpenSpaceOptions,
    cache: PageCache,
    map: BoundedFreeSpaceMap,
    dataLength: number,
    readonly workspace: MetadataWorkspace,
    readonly journal: MetadataJournal,
    readonly overflow: MetadataOverflow,
    currentSnapshot: number,
    previousSnapshot: number,
    readonly roots: RootMemory,
    currentFrame: RootFrame | null,
    previousFrame: RootFrame | null,
    private nextSlot: 0 | 1,
    private nextSequence: number,
    private initialLists: readonly [ListLease, ListLease] | null,
  ) {
    this.#session = session;
    this.#reachable = options.reachable;
    this.#walk = options.walk ?? null;
    this.#budget = options.budget;
    this.#cache = cache;
    this.#map = map;
    this.#rootFrame = currentFrame;
    this.#previousFrame = previousFrame;
    this.#fileLength = dataLength;
    this.#ledger = new RootPins(
      options.registerCache({ label: "root pins", evictableBytes: 0, evict: () => 0 }),
      () => {
        // A pin release while the head ticket is still protected (by a pin or by the generation)
        // has nothing to free: decide that from memory, without the metadata lock, the read slab,
        // the mutation barrier or a ticket read. Whatever makes it eligible later (a publication,
        // or the oldest pin's release) schedules again.
        if (this.#tickets.reclaimIdle(this.generation, this.#ledger.oldestPinned)) return;
        this.#scheduleReclaim();
      },
    );
    this.#tickets = new RetirementTickets(journal);
    this.#currentSnapshot = currentSnapshot;
    this.#previousSnapshot = previousSnapshot;
  }

  async initialize(
    previousOnlyBytes: number,
    trackedOrphans = 0,
    untrackedOrphans = 0,
  ): Promise<void> {
    this.#initialRetiredBytes = previousOnlyBytes;
    this.#initialized = true;
    if (this.initialLists === null) await this.#metadata.run(() => this.#prepareInitialTicket());
    await this.mutate((guard) => this.#releaseTail(guard));
    if (trackedOrphans !== 0 || untrackedOrphans !== 0)
      this.#scheduleOrphanReclaim(trackedOrphans, untrackedOrphans);
  }

  async #prepareInitialTicket(): Promise<void> {
    await this.#tickets.prepare(
      0,
      this.#previousSnapshot,
      this.#currentSnapshot,
      this.#initialRetiredBytes,
    );
    this.#tickets.commit();
    this.#initialRetiredBytes = 0;
  }

  /** The two native lists remain immutable and rooted until this complete handoff. This runs
   * under the workspace lock, before publication's final barrier. It uses only prepaid S/W,
   * never a closed startup grant or a new admission. Generation zero cannot reclaim yet.
   */
  async #ensureInitialSnapshots(work?: TaskWork): Promise<void> {
    const lists = this.initialLists;
    if (lists === null) return;
    if (this.generation !== 0) throw new TypeError("Native initial lists outlived generation zero");
    let current = 0,
      previous = 0,
      failed = false;
    try {
      current = await saveNativeList(
        this.journal,
        this.#cache,
        lists[0].list,
        this.#fileLength,
        work,
      );
      previous = await saveNativeList(
        this.journal,
        this.#cache,
        lists[1].list,
        this.#fileLength,
        work,
      );
      if (this.#initialized) {
        await this.#tickets.prepare(0, previous, current, this.#initialRetiredBytes);
        work?.signal?.throwIfAborted();
        this.#tickets.commit();
        this.#initialRetiredBytes = 0;
      }
      this.#currentSnapshot = current;
      this.#previousSnapshot = previous;
      current = 0;
      previous = 0;
      this.initialLists = null;
      try {
        lists[0].release();
      } finally {
        lists[1].release();
      }
    } catch (error) {
      failed = true;
      if (this.#initialized) await this.#tickets.abort().catch(() => undefined);
      if (this.journal.failed) this.fail(error);
      throw error;
    } finally {
      await discardPrepared(this.journal, [current, previous], failed);
    }
  }

  get root(): Uint8Array | null {
    return this.#rootFrame?.bytes ?? null;
  }

  get previousRoot(): Uint8Array | null {
    return this.#previousFrame?.bytes ?? null;
  }

  get generation(): number {
    return this.#ledger.generation;
  }

  get failed(): Error | null {
    return this.#failed;
  }

  get map(): BoundedFreeSpaceMap {
    return this.#map;
  }

  get dataLength(): number {
    return this.#fileLength;
  }
  get transactionalReads(): boolean {
    return this.#cache.transactionalReads;
  }
  get stats(): SpaceStats {
    let writerBytes = 0;
    for (const writer of this.writers) writerBytes += writer.bytes;
    const retired = this.#tickets.waitingBytes + this.#initialRetiredBytes - this.#releasingRetired;
    return {
      dataBytes: this.#map.end,
      freeBytes: this.#map.freeBytes,
      untrackedFreeBytes: this.#map.untrackedFreeBytes,
      writerBytes,
      waitingBytes: retired,
      awaitingPublishBytes:
        this.#tickets.awaitingPublish(this.generation) + this.#initialRetiredBytes,
      releasingBytes: this.#releasingBytes,
      relocations: this.#relocations,
      retainedBytes: this.workspace.bytes + this.#map.bytes + this.roots.bytes + this.#ledger.bytes,
      permanentBytes: this.workspace.bytes + this.#map.bytes + this.roots.bytes,
      pinCount: this.#ledger.pinCount,
      oldestPin: this.#ledger.oldestPin,
      cache: this.#cache.stats,
    };
  }

  permanentBytesAtOpen(rootLength: number, listBytes: number): number {
    return this.workspace.bytes + this.#map.bytes + rootBytesAtOpen(rootLength, listBytes);
  }

  // ── Reading ──────────────────────────────────────────────────────────────────────────────────

  async read(refs: readonly BlobRef[], options: ReadOptions): Promise<ReadLease> {
    this.cleanupAllowed();
    return this.#cache.read(refs, options);
  }

  peek(ref: BlobRef, options?: PeekOptions): Uint8Array | null {
    return this.#cache.peek(ref, options);
  }

  parsed(ref: BlobRef): object | null {
    return this.#cache.parsed(ref);
  }

  attach(ref: BlobRef, parsed: object, bytes: number, of: Uint8Array): boolean {
    return this.#cache.attachParsed(ref, parsed, bytes, of);
  }

  // ── Writing ──────────────────────────────────────────────────────────────────────────────────

  beginWrite(label: string, options: WriteOptions = {}): ExtentWriter {
    this.accepting();
    let capacity = WRITER_INVENTORY_WINDOW;
    let funding: { close(): void };
    for (;;) {
      try {
        funding = this.roots.descriptorLease(
          options.ownershipBudget ?? this.#budget,
          writerInventoryBytes(capacity),
          capacity > 1,
          true,
          this.#budget,
        );
        break;
      } catch (error) {
        if (!(error instanceof ReadDeniedError) || capacity === 1) throw error;
        capacity = Math.max(1, Math.floor(capacity / 2));
      }
    }
    let writer: Writer;
    try {
      this.accepting();
      writer = new Writer(
        this,
        label,
        options.budget ?? null,
        new WriterInventory(this.journal, capacity, funding),
      );
    } catch (error) {
      funding.close();
      throw error;
    }
    this.writers.add(writer);
    return writer;
  }

  /** Metadata turn always precedes data ownership barriers. No fresh admission here. */
  metadataTurn<T>(work: (io: MetadataWork) => Promise<T>): Promise<T> {
    return this.#metadata
      .run(() => this.#cache.withReadSlab((slab) => work({ slab })))
      .catch((error: unknown) => {
        if (this.journal.failed || error instanceof StoreCorruptionError) this.fail(error);
        throw error;
      });
  }
  /** Bounded input snapshot, not a retirement authority; no journal until the tail is insufficient. */
  captureResidentWriter(
    writer: Writer,
    since: number,
    budget: ByteBudget,
    work: TaskWork,
  ): RetirementInventory | undefined {
    writer.usable();
    if (!writer.inventory.canCopyTail(since)) return undefined;
    // A clock-due copy is speculative. Keep its prepayment in the originating
    // grant until it succeeds, so falling back cannot consume that grant twice.
    const funding = this.roots.leaseBudget(budget);
    if (!funding.allocate(RETIREMENT_OWNER_BYTES)) {
      funding.close();
      return undefined;
    }
    let copied: { bytes: Uint8Array; count: number } | undefined,
      transferred = false;
    try {
      writer.usable();
      work.signal?.throwIfAborted();
      copied = writer.inventory.copyTail(since, work);
      if (copied === undefined) {
        funding.close();
        return undefined;
      }
      writer.usable();
      work.signal?.throwIfAborted();
      funding.transfer();
      transferred = true;
      writer.usable();
      work.signal?.throwIfAborted();
      const inventory = makeResidentWriterInput(
        copied.bytes,
        copied.count,
        descriptorOwnerBudget(funding),
        this.#retirementInventories,
      );
      this.#retirementInventories.add(inventory);
      return inventory;
    } catch (error) {
      // Drop the speculative payload before refunding its owner allowance.
      // eslint-disable-next-line no-useless-assignment -- ownership ends before refund
      copied = undefined;
      funding.close();
      if (!transferred && error instanceof ReadDeniedError) return undefined;
      throw error;
    }
  }
  async snapshotWriter(
    writer: Writer,
    options: { budget: ByteBudget; since?: number } & TaskWork,
  ): Promise<RetirementInventory> {
    options.signal?.throwIfAborted();
    const funding = this.roots.descriptorLease(
      options.budget,
      RETIREMENT_OWNER_BYTES,
      false,
      options.since === undefined,
      this.#budget,
    );
    let captured = 0,
      transferred = false;
    try {
      return await this.metadataTurn(async (io) => {
        this.accepting();
        options.signal?.throwIfAborted();
        const result = await writer.inventory.captureInside(io, options.since ?? 0, options);
        captured = result.handle;
        options.signal?.throwIfAborted();
        this.accepting();
        const inventory = makeRetirementInventory(
          this.#retirementContext(),
          captured,
          result.count,
          descriptorOwnerBudget(funding),
        );
        this.#retirementInventories.add(inventory);
        captured = 0;
        transferred = true;
        return inventory;
      });
    } finally {
      try {
        if (captured !== 0) await this.#metadata.run(() => disposeSnapshot(this.journal, captured));
      } finally {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- async metadata callback transfers only on success
        if (!transferred) funding.close();
      }
    }
  }

  /** Throws unless writes and publishes are allowed. */
  usable(): void {
    if (this.#closed) throw new StoreClosedError();
    if (this.#failed !== null) throw failedAs(this.#failed);
  }

  accepting(): void {
    this.usable();
    this.cleanupAllowed();
  }
  cleanupAllowed(): void {
    if (this.#closing || this.#closed) throw new StoreClosedError();
  }
  /** Every removal and transition of ownership runs here: abort, free, discard, relocate, seal and
   * publication. A reservation (`beginWrite`, `open`, `extend`) does not: it only adds ownership,
   * from tracked holes or contiguous EOF, so it cannot take bytes a root or a sealed writer owns.
   */
  mutate<T>(work: (guard: MutationGuard) => Promise<T>): Promise<T> {
    return this.#mutations.run(async () => {
      const guard: MutationGuard = { space: this };
      this.#activeMutation = guard;
      try {
        return await work(guard);
      } finally {
        this.#activeMutation = null;
      }
    });
  }
  #guard(guard: MutationGuard): void {
    if (guard !== this.#activeMutation || guard.space !== this)
      throw new TypeError("Ownership transition outside its barrier");
  }

  /** A session call that writes: ownership loss fails the space, and so does refused space. */
  /** `transfer`: the space hands `bytes` (a whole buffer it will never touch again) over. */
  async sessionWrite(offset: number, bytes: Uint8Array, transfer = false): Promise<void> {
    try {
      await this.#session.writeData(offset, bytes, transfer ? { transfer } : undefined);
      this.#fileLength = Math.max(this.#fileLength, offset + bytes.length);
    } catch (error) {
      if (error instanceof OwnershipLostError || quotaRefusal(error) !== null) this.fail(error);
      throw error;
    }
  }

  async sessionRead(offset: number, target: Uint8Array): Promise<void> {
    await this.#session.readDataInto(offset, target);
  }

  onRefused: ((refusal: StoreQuotaError) => void) | null = null;

  fail(error: unknown): void {
    if (this.#failed !== null) return;
    this.#failed = error instanceof Error ? error : new Error(String(error));
    const refusal = quotaRefusal(error);
    if (refusal !== null) this.onRefused?.(refusal);
  }

  refuse(refusal: StoreQuotaError): void {
    this.fail(refusal);
  }

  relocated(): void {
    this.#relocations += 1;
  }

  /**
   * Writes the staged bytes. With `keepTail`, the slab keeps the partial last sector (the
   * builder is still appending). When parking for another builder (`!keepTail && !writeTail`),
   * only complete aligned sectors are written and the partial tail stays on `builder.tail` until
   * the builder resumes or seals, avoiding self-overlapping sector writes on record-based stores.
   * With `writeTail` (at seal), the final partial sector is written too.
   * A write error belongs to the staged builder (its next call rethrows it), not to the caller.
   */
  async flushStaged(keepTail: boolean, writeTail = false): Promise<void> {
    const staged = this.staged;
    if (staged === null || staged.length === 0) {
      if (!keepTail) this.staged = null;
      return;
    }
    const { builder, start, length } = staged;
    const writable = writeTail ? length : alignDown(length);
    if (writable > 0) {
      try {
        let done = 0;
        for (const piece of builder.reservation.pieces(start, writable)) {
          await this.sessionWrite(piece.offset, this.writeSlab.subarray(done, done + piece.length));
          done += piece.length;
        }
      } catch (error) {
        builder.failure ??= error instanceof Error ? error : new Error(String(error));
        this.staged = null;
        return;
      }
    }
    if (keepTail) {
      this.writeSlab.copyWithin(0, writable, length);
      staged.start = start + writable;
      staged.length = length - writable;
    } else {
      builder.tail =
        !writeTail && length > writable ? this.writeSlab.slice(writable, length) : null;
      this.staged = null;
    }
  }

  /** Writes a parked builder's remaining partial tail sector at seal time. */
  async flushTail(builder: Builder): Promise<void> {
    const tail = builder.tail;
    builder.tail = null;
    if (tail === null || tail.length === 0 || builder.failure !== null) return;
    const start = builder.written - tail.length;
    try {
      let done = 0;
      for (const piece of builder.reservation.pieces(start, tail.length)) {
        await this.sessionWrite(piece.offset, tail.subarray(done, done + piece.length));
        done += piece.length;
      }
    } catch (error) {
      builder.failure ??= error instanceof Error ? error : new Error(String(error));
    }
  }

  /**
   * Writes everything in a builder's own buffer: when it is full (its size is a multiple of
   * `DATA_ALIGN`, so every flush but the last ends on a sector boundary and nothing partial is
   * left) and at seal. To a session that `keepsWrites`, a full buffer that maps to one contiguous
   * range is transferred, never copied, and replaced; the builder never sees it again. A write
   * error belongs to the builder.
   */
  async flushOwn(builder: Builder): Promise<void> {
    const own = builder.own;
    if (own === null || own.length === 0) return;
    try {
      const pieces = builder.reservation.pieces(own.start, own.length);
      const [only] = pieces;
      if (
        this.#session.keepsWrites === true &&
        pieces.length === 1 &&
        only !== undefined &&
        own.length === own.buffer.length
      ) {
        // A full buffer that is one contiguous write, to a session that keeps what it is given:
        // hand it over whole (no copy there) and stage on in a fresh buffer of the same size; the
        // budget charge is the same. A session that writes at once copies into its file, so the
        // buffer is simply reused (a fresh one would cost an allocation for nothing).
        const full = own.buffer;
        own.buffer = new Uint8Array(full.length);
        await this.sessionWrite(only.offset, full, true);
      } else {
        let done = 0;
        for (const piece of pieces) {
          await this.sessionWrite(piece.offset, own.buffer.subarray(done, done + piece.length));
          done += piece.length;
        }
      }
    } catch (error) {
      builder.failure ??= error instanceof Error ? error : new Error(String(error));
      return;
    }
    own.start += own.length;
    own.length = 0;
  }

  /** Copies `parts` into the builder's own buffer, writing its aligned prefix as it fills. */
  async #stageOwn(
    builder: Builder,
    own: NonNullable<Builder["own"]>,
    parts: readonly Uint8Array[],
  ): Promise<void> {
    for (const part of parts) {
      let done = 0;
      while (done < part.length) {
        const take = Math.min(part.length - done, own.buffer.length - own.length);
        own.buffer.set(part.subarray(done, done + take), own.length);
        own.length += take;
        done += take;
        if (own.length === own.buffer.length) await this.flushOwn(builder);
        if (builder.failure !== null) throw builder.failure;
      }
      builder.written += part.length;
    }
  }

  /**
   * Copies `parts` into the builder's own buffer, or else into the shared slab after the
   * builder's bytes, writing as either fills.
   */
  async stage(builder: Builder, parts: readonly Uint8Array[]): Promise<void> {
    if (builder.own !== null) return this.#stageOwn(builder, builder.own, parts);
    if (this.staged !== null && this.staged.builder !== builder) await this.flushStaged(false);
    if (this.staged === null) {
      const tail = builder.tail ?? new Uint8Array(0);
      this.writeSlab.set(tail, 0);
      this.staged = { builder, start: builder.written - tail.length, length: tail.length };
      builder.tail = null;
    }
    for (const part of parts) {
      let done = 0;
      while (done < part.length) {
        const staged = this.staged as { length: number };
        const take = Math.min(part.length - done, this.writeSlab.length - staged.length);
        this.writeSlab.set(part.subarray(done, done + take), staged.length);
        staged.length += take;
        done += take;
        if (staged.length === this.writeSlab.length) await this.flushStaged(true);
        if (builder.failure !== null) throw builder.failure;
      }
      builder.written += part.length;
    }
  }

  // ── Freeing ──────────────────────────────────────────────────────────────────────────────────

  /**
   * Frees ranges no root, pin or writer can reach: drop their cached blobs, release them to the
   * platform, then make them allocatable.
   */
  free(ranges: Iterable<DataRange>): Promise<void> {
    return this.mutate((guard) => this.freeGuarded(ranges, guard));
  }
  async freeGuarded(
    ranges: Iterable<DataRange>,
    guard: MutationGuard,
    retired = false,
    transfer?: (bytes: number) => void,
  ): Promise<void> {
    this.#guard(guard);
    let batch: DataRange[] = [];
    for (const range of ranges) {
      batch.push(range);
      if (batch.length === 256) {
        if (!(await this.#releaseBatch(batch, guard, retired, transfer))) return;
        batch = [];
      }
    }
    if (batch.length > 0) await this.#releaseBatch(batch, guard, retired, transfer);
  }
  async #releaseBatch(
    ranges: readonly DataRange[],
    guard: MutationGuard,
    retired: boolean,
    transfer?: (bytes: number) => void,
  ): Promise<boolean> {
    this.#guard(guard);
    let bytes = 0;
    for (const range of ranges) {
      this.#cache.dropExtent(range.offset);
      bytes += range.length;
    }
    // Move ownership synchronously into releasingBytes before the platform await.
    // On failure the map still owns these ranges, so return them to their writer.
    transfer?.(bytes);
    this.#releasingBytes += bytes;
    if (retired) this.#releasingRetired += bytes;
    try {
      await this.#session.releaseData(ranges);
    } catch (error) {
      this.fail(error);
      transfer?.(-bytes);
      this.#releasingBytes -= bytes;
      if (retired) this.#releasingRetired -= bytes;
      return false;
    }
    this.#releasingBytes -= bytes;
    if (retired) this.#releasingRetired -= bytes;
    for (const range of ranges) this.#map.releaseKnownAllocated(range.offset, range.length);
    await this.#releaseTail(guard);
    return this.#failed === null;
  }

  async #releaseTail(guard: MutationGuard): Promise<void> {
    this.#guard(guard);
    const end = this.#map.end;
    if (end >= this.#fileLength || this.#closed) return;
    const length = this.#fileLength - end;
    this.#fileLength = end;
    try {
      await this.#session.releaseData([{ offset: end, length }]);
    } catch (error) {
      this.fail(error);
    }
  }

  /**
   * Reclaims startup-discovered interior crash-orphan gaps in bounded 256-range batches on
   * backends where `releaseData` deletes interior records (IndexedDB). Tracked gaps are claimed
   * via `allocateAt` under the mutation barrier so concurrent writers cannot overwrite them mid-
   * release; untracked gaps overflowed the 256 KiB free-run arena and are never allocated.
   */
  #scheduleOrphanReclaim(tracked: number, untracked: number): void {
    const run = (async () => {
      try {
        if (tracked !== 0) await this.#drainOrphanHandle(tracked, true);
        if (untracked !== 0) await this.#drainOrphanHandle(untracked, false);
      } finally {
        await this.#metadata
          .run(() => discardPrepared(this.journal, [tracked, untracked], this.#failed !== null))
          .catch(() => undefined);
      }
    })();
    this.#background_(run);
  }

  #orphanReclaimStopped(): boolean {
    return this.#closing || this.#closed || this.#failed !== null;
  }

  async #drainOrphanHandle(handle: number, tracked: boolean): Promise<void> {
    let position: ChainPosition | undefined;
    let pageOffset = 0;
    for (;;) {
      if (this.#orphanReclaimStopped()) return;
      const { batch, done } = await this.#metadata.run(() =>
        this.journal.workspace.run("release", async () => {
          const ranges: DataRange[] = [];
          const cursor = await this.journal.cursor(handle, 1, true, position);
          try {
            const page = await cursor.next();
            if (page === null) return { batch: ranges, done: true };
            const view = new DataView(page.buffer, page.byteOffset, page.byteLength);
            const total = page.byteLength;
            while (pageOffset < total && ranges.length < 256) {
              ranges.push({
                offset: view.getFloat64(pageOffset, true),
                length: view.getFloat64(pageOffset + 8, true),
              });
              pageOffset += 16;
            }
            if (pageOffset >= total) {
              position = cursor.position;
              pageOffset = 0;
            }
            return { batch: ranges, done: false };
          } finally {
            await cursor.close();
          }
        }),
      );
      if (batch.length > 0) {
        if (this.#orphanReclaimStopped()) return;
        await this.mutate((guard) => this.#releaseStartupOrphans(batch, guard, tracked));
      }
      if (done) return;
      const pending = pauseIfDue();
      if (pending !== undefined) await pending;
    }
  }

  #freeSubranges(start: number, end: number): DataRange[] {
    const count = this.#map.runCount;
    let low = 0,
      high = count;
    while (low < high) {
      const mid = (low + high) >>> 1;
      if (this.#map.runOffset(mid) + this.#map.runLength(mid) <= start) low = mid + 1;
      else high = mid;
    }
    const ranges: DataRange[] = [];
    for (let i = low; i < count; i++) {
      const runStart = this.#map.runOffset(i);
      if (runStart >= end) break;
      const runEnd = runStart + this.#map.runLength(i);
      const subStart = Math.max(start, runStart);
      const subEnd = Math.min(end, runEnd);
      if (subEnd > subStart) ranges.push({ offset: subStart, length: subEnd - subStart });
    }
    return ranges;
  }

  async #releaseStartupOrphans(
    ranges: readonly DataRange[],
    guard: MutationGuard,
    tracked: boolean,
  ): Promise<void> {
    this.#guard(guard);
    if (this.#closing || this.#closed || this.#failed !== null) return;
    if (!tracked) {
      let bytes = 0;
      for (const range of ranges) {
        this.#cache.dropExtent(range.offset);
        bytes += range.length;
      }
      this.#releasingBytes += bytes;
      try {
        await this.#session.releaseData(ranges);
      } catch (error) {
        this.fail(error);
      } finally {
        this.#releasingBytes -= bytes;
      }
      return;
    }
    const claimed: DataRange[] = [];
    let bytes = 0;
    for (const range of ranges) {
      for (const sub of this.#freeSubranges(range.offset, range.offset + range.length)) {
        if (this.#map.allocateAt(sub.offset, sub.length)) {
          this.#cache.dropExtent(sub.offset);
          claimed.push(sub);
          bytes += sub.length;
        }
      }
    }
    if (claimed.length === 0) return;
    this.#releasingBytes += bytes;
    try {
      await this.#session.releaseData(claimed);
    } catch (error) {
      this.fail(error);
      this.#releasingBytes -= bytes;
      return;
    }
    this.#releasingBytes -= bytes;
    for (const range of claimed) this.#map.releaseKnownAllocated(range.offset, range.length);
    await this.#releaseTail(guard);
  }

  /** Tracks a release in flight; a failure fails the space (its space stays allocated). */
  #background_(work: Promise<void>): void {
    const tracked = work.catch((error: unknown) => {
      this.fail(error);
    });
    this.#background.add(tracked);
    void tracked.finally(() => this.#background.delete(tracked));
  }

  /** Settles every release in flight (tests and close). */
  async settled(): Promise<void> {
    while (this.#background.size > 0) await Promise.all([...this.#background]);
  }

  /** Total and largest contiguous tracked free run strictly below `maxOffset`. */
  freeSpaceBelow(maxOffset: number): { readonly total: number; readonly largest: number } {
    if (this.#closed || this.#failed !== null) return { total: 0, largest: 0 };
    return this.#map.freeSummaryBelow(maxOffset);
  }

  /** No input/observer wait owns the metadata workspace: captureAudit yields it cooperatively. */
  async prepareRetirements(
    input: RetirementInput,
    options: RetirementOptions,
  ): Promise<RetirementInventory> {
    this.accepting();
    options.signal?.throwIfAborted();
    const budget = options.budget;
    if (!budget.allocate(RETIREMENT_PREPARATION_BYTES))
      throw new ReadDeniedError(RETIREMENT_PREPARATION_BYTES);
    const ownerFunding =
      options.retainedOwner === true ? this.roots.leaseBudget(budget) : undefined;
    let retained = false;
    let record:
      { readonly stop: AbortController; readonly run: Promise<RetirementInventory> } | undefined;
    try {
      this.accepting();
      options.signal?.throwIfAborted();
      const stop = ownedController(),
        signal =
          options.signal === undefined
            ? stop.signal
            : AbortSignal.any([stop.signal, options.signal]);
      // Register the preparation before user budget/source callbacks can reenter close().
      const run = Promise.resolve()
        .then(() =>
          prepareRetirementInventory(this.#retirementContext(), input, {
            ...options,
            ...(ownerFunding === undefined ? {} : { ownerBudget: ownerFunding }),
            signal,
          }),
        )
        .then(async (inventory) => {
          try {
            signal.throwIfAborted();
            this.accepting();
            ownerFunding?.transfer();
            signal.throwIfAborted();
            this.accepting();
          } catch (error) {
            await inventory.release();
            throw error;
          }
          this.#retirementInventories.add(inventory);
          retained = true;
          return inventory;
        });
      record = { stop, run };
      this.#retirementPreparing.add(record);
      return await run;
    } catch (error) {
      if (this.journal.failed) this.fail(error);
      throw error;
    } finally {
      if (record !== undefined) this.#retirementPreparing.delete(record);
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- async preparation callback transfers only on success
      if (!retained) ownerFunding?.close();
      budget.free(RETIREMENT_PREPARATION_BYTES);
    }
  }
  /** Context methods capture only the space, never caller inputs or source iterators. */
  #retirementContext(): RetirementPreparationContext {
    return {
      owner: this,
      journal: this.journal,
      mutex: this.#metadata,
      check: () => this.usable(),
      withSlab: (work) => this.#cache.withReadSlab((slab) => work({ slab })),
      read: (handle, position, target, work) =>
        this.#metadata.run(() =>
          this.journal.workspace.run("spool", async () => {
            work.signal?.throwIfAborted();
            this.usable();
            const cursor = await this.journal.cursor(handle, 1, true, position);
            try {
              const page = await cursor.next(work);
              work.signal?.throwIfAborted();
              this.usable();
              if (page !== null) {
                if (page.length > target.byteLength)
                  throw new StoreCorruptionError("Retirement page exceeds its record bound");
                target.set(page);
              }
              return { position: cursor.position, bytes: page?.length ?? 0 };
            } finally {
              await cursor.close();
            }
          }),
        ),
      dispose: (handle) => this.#metadata.run(() => disposeSnapshot(this.journal, handle)),
      finished: (inventory) => {
        this.#retirementInventories.delete(inventory);
      },
    };
  }

  /** Existing metadata sort/union proves ownership; no caller-sized descriptor vector. */
  async #writerOwnership(
    writers: Iterable<ExtentWriter>,
    io: MetadataWork,
    work: TaskWork | undefined,
    /** What the writers' open builders hold, where that counts too. */
    builders: Iterable<DataRange> | null,
  ): Promise<number> {
    const capture: AuditCapture = { head: 0, tail: 0 };
    let part = 0,
      raw = 0,
      result = 0;
    const enqueue = (handle: number) =>
      this.journal.workspace.run("spool", async () => {
        if (handle === 0) return;
        part = handle;
        if (capture.tail !== 0) await this.journal.link(capture.tail, part);
        else capture.head = part;
        capture.tail = part;
        part = 0;
      });
    try {
      for (const writer of writers) {
        if (!(writer instanceof Writer) || writer.space !== this)
          throw new TypeError("Foreign native ownership source");
        // A failed abort keeps only an exact scalar ownership count. Its old sealed
        // records may already be released; do not audit them as live extents.
        if (writer.state === "aborted" && this.#failed !== null) throw failedAs(this.#failed);
        await enqueue((await writer.inventory.captureInside(io, 0, work)).handle);
      }
      if (builders !== null)
        await enqueue(
          await saveExtentInput(this.journal, builders, false, Infinity, work, io, true),
        );
      if (builders === null && capture.head !== 0 && capture.head === capture.tail) {
        // One writer's capture is already ordered.
        result = capture.head;
        capture.head = capture.tail = 0;
      } else {
        raw = await flattenCapture(this.journal, capture, io, work);
        result = await pairPhase(this.journal, io, "merge", (slots) =>
          sortExtents(this.journal, raw, "refuse", work, slots),
        );
      }
      const handle = result;
      result = 0;
      return handle;
    } finally {
      if (part !== 0) await disposeSnapshot(this.journal, part);
      if (raw !== 0) await disposeSnapshot(this.journal, raw);
      if (result !== 0) await disposeSnapshot(this.journal, result);
      await clearCapture(this.journal, capture);
    }
  }

  // ── Publication ──────────────────────────────────────────────────────────────────────────────

  async publish(root: Uint8Array, change: PublishChange): Promise<number> {
    this.accepting();
    if (
      change.retireCurrentRoot === true &&
      (change.retired.length !== 0 || change.retiredInventory !== undefined)
    )
      throw new TypeError(
        "publish: retireCurrentRoot cannot be combined with explicit retirements",
      );
    const borrowed =
      change.retiredInventory === undefined
        ? null
        : borrowRetirementInventory(change.retiredInventory, this, change.budget ?? this.#budget);
    try {
      return await this.#publishing.run(() =>
        this.#metadata.run(async () => {
          const budget = change.budget ?? this.#budget;
          // Codec/callback admission is preparation, outside the final barrier and slab scope.
          const lease = listLease(root, this.#reachable, budget, change.list);
          let frame: RootFrame | null = null;
          let raw = 0,
            claimed = 0,
            arrayClaims = 0,
            orderedArrayClaims = 0,
            combinedClaims = 0,
            failed = false;
          try {
            frame = await this.roots.copy(root, budget, change);
            const ownedRoot = frame;
            if (lease === null)
              raw = await saveExtentInput(
                this.journal,
                rootInput(root, this.#reachable, this, budget, change),
                this.#reachable.ordered === true,
                this.#fileLength,
                change,
                undefined,
                true,
              );
            if (change.retireCurrentRoot === true) {
              await this.#ensureInitialSnapshots(change);
              await this.journal.workspace.run("spool", () =>
                this.journal.retain(this.#currentSnapshot),
              );
              claimed = this.#currentSnapshot;
            } else if (borrowed !== null) {
              await this.journal.workspace.run("spool", () => this.journal.retain(borrowed.handle));
              claimed = borrowed.handle;
              if (change.retired.length > 0) {
                arrayClaims = await saveExtentInput(
                  this.journal,
                  change.retired,
                  false,
                  Infinity,
                  change,
                  undefined,
                  true,
                );
                await this.#cache.withReadSlab(async (slab) => {
                  const io = { slab };
                  orderedArrayClaims = await pairPhase(this.journal, io, "merge", (slots) =>
                    sortExtents(this.journal, arrayClaims, "refuse", change, slots),
                  );
                  combinedClaims = await pairPhase(this.journal, io, "merge", (slots) =>
                    mergeExtents(
                      this.journal,
                      claimed,
                      orderedArrayClaims,
                      "union",
                      change,
                      "refuse",
                      slots,
                    ),
                  );
                  await disposeSnapshot(this.journal, claimed);
                  claimed = combinedClaims;
                  combinedClaims = 0;
                });
              }
            } else {
              claimed = await saveExtentInput(
                this.journal,
                (function* () {
                  for (const extent of change.retired) {
                    if (!Number.isSafeInteger(extent.length) || extent.length <= 0)
                      throw new RangeError("publish: retirement is not an extent");
                    yield {
                      offset: extent.offset,
                      length: Math.ceil(extent.length / DATA_ALIGN) * DATA_ALIGN,
                    };
                  }
                })(),
                false,
                Infinity,
                change,
                undefined,
                true,
              );
            }
            await this.#ensureInitialSnapshots(change);
            return await this.#cache.withReadSlab((slab) =>
              this.mutate((guard) =>
                this.#publishNow(
                  ownedRoot,
                  change,
                  lease?.list ?? null,
                  raw,
                  claimed,
                  { slab },
                  guard,
                ),
              ),
            );
          } catch (error) {
            failed = true;
            if (this.journal.failed) this.fail(error);
            throw error;
          } finally {
            if (frame !== null && frame !== this.#rootFrame) frame.release();
            lease?.release();
            await discardPrepared(
              this.journal,
              [raw, claimed, arrayClaims, orderedArrayClaims, combinedClaims],
              failed,
            );
          }
        }),
      );
    } finally {
      borrowed?.release();
    }
  }

  async #publishNow(
    root: RootFrame,
    change: PublishChange,
    list: ExtentList | null,
    raw: number,
    claimed: number,
    io: MetadataWork,
    guard: MutationGuard,
  ): Promise<number> {
    this.#guard(guard);
    this.usable();
    let marked = 0,
      next = 0,
      sortedClaims = 0,
      ownerRaw = 0,
      owners = 0,
      unused = 0,
      attempted = false,
      installed = false,
      failed = false;
    try {
      // Mark supplied writers before the first yielding validation step. Monotonic reservations
      // on OTHER writers are safe; these supplied writers must have no new builders or transitions.
      for (const candidate of change.writers) {
        if (!(candidate instanceof Writer) || candidate.space !== this)
          throw new TypeError("publish: a writer from another space");
        if (candidate.abortRequested || candidate.state !== "open")
          throw new TypeError(
            `publish: writer ${candidate.label} is ${candidate.state} or aborting`,
          );
        if (candidate.builders.size > 0 || candidate.busy > 0)
          throw new TypeError(`publish: writer ${candidate.label} has an unsealed builder`);
        candidate.state = "publishing";
        marked++;
      }
      next =
        list === null
          ? await pairPhase(this.journal, io, "merge", (slots) =>
              sortExtents(this.journal, raw, "exact", change, slots),
            )
          : await saveNativeList(this.journal, this.#cache, list, this.#fileLength, change, io);
      try {
        sortedClaims = await pairPhase(this.journal, io, "merge", (slots) =>
          sortExtents(this.journal, claimed, "refuse", change, slots),
        );
      } catch (error) {
        if (error instanceof StoreCorruptionError && !this.journal.failed)
          throw new RangeError(`publish: an extent is retired twice or invalid: ${error.message}`, {
            cause: error,
          });
        throw error;
      }
      ownerRaw = await this.#writerOwnership(change.writers, io, change, null);
      owners = ownerRaw;
      ownerRaw = 0;
      // Retirement authority is ONLY the two immutable root lists. No free-map complement,
      // allocator allocation test or mutable unpublished-writer observation authorizes it.
      const validated = await validatePublication(
        this.journal,
        this.#currentSnapshot,
        next,
        sortedClaims,
        owners,
        io,
        change,
      );
      unused = validated.unused;
      await this.#tickets.prepare(
        this.generation + 1,
        this.#currentSnapshot,
        next,
        validated.retiredBytes,
        sortedClaims,
      );
      change.signal?.throwIfAborted();
      // Frees/transitions remain blocked through native publish. Other reservations can only
      // consume tracked free bytes or EOF; they cannot take rooted or supplied sealed ownership.
      attempted = true;
      root.prepare(this.#session, this.nextSlot, this.nextSequence);
      change.durableWrite?.attempting();
      try {
        await this.#session.publish(root.bytes);
      } catch (error) {
        if (error instanceof StoreQuotaError) change.durableWrite?.refused?.();
        throw error;
      }
      change.durableWrite?.durable();
      this.#tickets.commit();
      const oldPrevious = this.#previousSnapshot;
      this.#previousSnapshot = this.#currentSnapshot;
      this.#currentSnapshot = next;
      next = 0;
      this.#previousFrame?.release();
      this.#previousFrame = this.#rootFrame;
      this.#rootFrame = root;
      this.nextSlot = this.nextSlot === 0 ? 1 : 0;
      this.nextSequence++;
      const generation = this.#ledger.advance();
      for (const candidate of change.writers)
        if (candidate instanceof Writer) {
          candidate.publishedBytes = candidate.inventory.bytes;
          candidate.state = "published";
          this.writers.delete(candidate);
          await candidate.inventory.closeInside();
        }
      installed = true;
      await disposeSnapshot(this.journal, oldPrevious);
      await releaseWorklist(this.journal, unused, async (ranges) => {
        await this.freeGuarded(ranges, guard);
        if (this.#failed !== null) throw failedAs(this.#failed);
      });
      this.#scheduleReclaim();
      return generation;
    } catch (error) {
      failed = true;
      if (!attempted) await this.#tickets.abort().catch(() => undefined);
      if (attempted || this.journal.failed) this.fail(error);
      let at = 0;
      for (const candidate of change.writers) {
        if (at++ >= marked) break;
        if (candidate instanceof Writer && !installed)
          candidate.state = attempted ? "indeterminate" : "open";
      }
      throw error;
    } finally {
      await discardPrepared(this.journal, [next, sortedClaims, ownerRaw, owners, unused], failed);
    }
  }

  pin(label?: string, budget?: ByteBudget): RootPin {
    this.cleanupAllowed();
    return this.#ledger.pin(label, budget);
  }

  #scheduleReclaim(): void {
    // The generation-zero ticket cannot become eligible before the first publication.
    // Startup pin churn must not start pointless private I/O during the host-ready interval.
    if (this.generation === 0 || this.#tickets.waitingBytes === 0) return;
    if (this.#closing || this.#closed || this.#failed !== null) return;
    this.#reclaimWanted = true;
    if (this.#reclaimPending !== null) return;
    const run = (async () => {
      while (this.#reclaimWanted && !this.#closing && !this.#closed && this.#failed === null) {
        this.#reclaimWanted = false;
        await this.#metadata.run(() =>
          this.#cache.withReadSlab((slab) =>
            this.mutate((guard) =>
              this.#tickets.reclaim(
                this.generation,
                this.#ledger.oldestPinned,
                async (ranges) => {
                  await this.freeGuarded(ranges, guard, true);
                  if (this.#failed !== null) throw failedAs(this.#failed);
                },
                undefined,
                { slab },
              ),
            ),
          ),
        );
      }
    })();
    this.#reclaimPending = run;
    this.#background_(run);
    void run
      .catch(() => undefined)
      .finally(() => {
        this.#reclaimPending = null;
        if (this.#reclaimWanted) this.#scheduleReclaim();
      });
  }

  // ── Audit ────────────────────────────────────────────────────────────────────────────────────

  /**
   * Whether the store holds what its roots reach, and accounts for every byte once.
   *
   * It ends under any load: it reads the current and the previous root to the end, whatever is
   * published meanwhile, and never starts over. Writers wait for one of its steps at most: a turn of the metadata
   * workspace, as for a publication, and the mutation barrier only while the owners outside the
   * roots are copied (`#copyOwners`).
   */
  async audit(signal?: AbortSignal): Promise<void> {
    this.cleanupAllowed();
    signal?.throwIfAborted();
    const run = this.#auditing.run(() => this.#auditNow(signal === undefined ? {} : { signal }));
    this.#audits.add(run);
    void run.then(
      () => this.#audits.delete(run),
      () => this.#audits.delete(run),
    );
    return run;
  }

  async #auditNow(work: TaskWork): Promise<void> {
    work.signal?.throwIfAborted();
    await this.#session.audit?.(work.signal, (step) => this.#metadata.run(() => step()));
    await this.#auditRoots(work);
    work.signal?.throwIfAborted();
    await this.#auditOwnership(work);
  }

  /** Each root's extent list names exactly what a walk of that root reaches, all of it allocated. */
  async #auditRoots(work: TaskWork): Promise<void> {
    const roots = await this.#metadata.run(async () => {
      await this.#ensureInitialSnapshots(work);
      // A ticket's extents are the root's before it: while the generation before the current one
      // is held, nothing that either root reaches is freed.
      const release = this.#ledger.hold(this.generation - 1);
      const current = this.#currentSnapshot,
        previous = this.#previousSnapshot;
      try {
        await this.journal.workspace.run("spool", async () => {
          await this.journal.retain(current);
          try {
            await this.journal.retain(previous);
          } catch (error) {
            await this.journal.release(current).catch(() => undefined);
            throw error;
          }
        });
      } catch (error) {
        release();
        throw error;
      }
      return {
        release,
        current: { label: "current", listed: current, frame: this.#rootFrame?.retain() ?? null },
        previous: {
          label: "previous",
          listed: previous,
          frame: this.#previousFrame?.retain() ?? null,
        },
      };
    });
    let failed = true;
    try {
      await this.#auditRoot(roots.current, work);
      await this.#auditRoot(roots.previous, work);
      failed = false;
    } finally {
      roots.current.frame?.release();
      roots.previous.frame?.release();
      try {
        await this.#metadata.run(() =>
          discardPrepared(this.journal, [roots.current.listed, roots.previous.listed], failed),
        );
      } finally {
        roots.release();
      }
    }
  }

  async #auditRoot(
    root: { readonly label: string; readonly listed: number; readonly frame: RootFrame | null },
    work: TaskWork,
  ): Promise<void> {
    let input: AuditCapture | null = null,
      raw = 0,
      walked = 0,
      failed = true;
    try {
      const source = this.#walk ?? this.#reachable;
      input = await captureAudit(
        this.journal,
        this.#metadata,
        rootInput(root.frame?.bytes ?? null, source, this, this.#budget, work),
        work,
      );
      const walk = input;
      await this.#auditTurn(async (io) => {
        raw = await flattenCapture(this.journal, walk, io, work);
        walked = await pairPhase(this.journal, io, "merge", (slots) =>
          sortExtents(this.journal, raw, "exact", work, slots),
        );
        await this.#sameSnapshot(root.listed, walked, root.label, io);
        await this.#rootAllocated(root.listed, root.label, io);
      });
      failed = false;
    } finally {
      await this.#metadata.run(async () => {
        if (input !== null) await clearCapture(this.journal, input);
        await discardPrepared(this.journal, [raw, walked], failed);
      });
    }
  }

  /** `metadataTurn` for reads: what an audit finds does not fail the space. */
  #auditTurn<T>(work: (io: MetadataWork) => Promise<T>): Promise<T> {
    return this.#metadata.run(() => this.#cache.withReadSlab((slab) => work({ slab })));
  }

  /** Every byte up to the allocator's end has one owner (a root, a ticket or a writer) or is free. */
  async #auditOwnership(work: TaskWork): Promise<void> {
    await this.#auditTurn(async (io) => {
      let rooted = 0,
        writers = 0,
        owned = 0,
        failed = true;
      try {
        // Publications, tickets and reclaims wait for the metadata workspace, so the roots' side
        // stands still. Only what writers and the allocator hold needs the barrier.
        const { free, held } = await this.mutate(() => this.#copyOwners(io, work));
        writers = held;
        rooted = await this.#rootedExtents(io, work);
        owned = await pairPhase(this.journal, io, "merge", (slots) =>
          mergeExtents(this.journal, rooted, writers, "union", work, "refuse", slots),
        );
        await this.#accounted(owned, free, io);
        failed = false;
      } finally {
        await discardPrepared(this.journal, [rooted, writers, owned], failed);
      }
    });
  }

  /**
   * The allocator's free runs and what unpublished writers hold, as of one moment. The runs and the
   * open builders' ranges are copied before the first await: a reservation may change both then.
   * The copy lies in the read slab, below the frames `pairPhase` uses.
   */
  async #copyOwners(
    io: MetadataWork,
    work: TaskWork,
  ): Promise<{ readonly free: FreeRuns; readonly held: number }> {
    if (this.#failed !== null) throw new SpaceFailedError(this.#failed);
    const room = new Float64Array(io.slab.buffer, io.slab.byteOffset, PAIR_FRAMES_START / 8);
    let used = this.#map.copyRuns(room);
    const free: FreeRuns = {
      pairs: room.subarray(0, used),
      end: this.#map.end,
      untracked: this.#map.untrackedFreeBytes,
    };
    const writers = [...this.writers],
      first = used;
    for (const writer of writers)
      for (const builder of writer.builders)
        for (const { offset, length } of builder.ownedRanges()) {
          if (used + 2 > room.length) throw new ReadDeniedError(io.slab.length);
          room[used++] = offset;
          room[used++] = length;
        }
    const builders = room.subarray(first, used);
    const ranges = function* () {
      for (let at = 0; at < builders.length; at += 2)
        yield { offset: builders[at] ?? 0, length: builders[at + 1] ?? 0 };
    };
    const held = await this.#writerOwnership(
      writers,
      io,
      work,
      builders.length > 0 ? ranges() : null,
    );
    return { free, held };
  }

  /** What the current root reaches and what waiting tickets retired, each extent once, in order. */
  async #rootedExtents(io: MetadataWork, work: TaskWork): Promise<number> {
    // Lists of like weight are merged first, so many tickets do not each pass over the whole store.
    const lists: Array<{ readonly handle: number; readonly weight: number }> = [];
    const merged = (a: number, b: number, mode: "union" | "difference") =>
      pairPhase(this.journal, io, "merge", (slots) =>
        mergeExtents(this.journal, a, b, mode, work, "refuse", slots),
      );
    const union = async () => {
      const [a, b] = lists.slice(-2);
      if (a === undefined || b === undefined) throw new TypeError("Nothing to merge");
      const handle = await merged(a.handle, b.handle, "union");
      lists.splice(-2, 2, { handle, weight: a.weight + b.weight });
      await disposeSnapshot(this.journal, a.handle);
      await disposeSnapshot(this.journal, b.handle);
    };
    const retained = async (handle: number) => {
      await this.journal.workspace.run("spool", () => this.journal.retain(handle));
      return handle;
    };
    try {
      const retired = async (before: number, after: number, difference = 0) => {
        const handle =
          difference === 0 ? await merged(before, after, "difference") : await retained(difference);
        lists.push({ handle, weight: 1 });
        while (lists.length > 1 && (lists.at(-2)?.weight ?? 0) <= (lists.at(-1)?.weight ?? 0))
          await union();
      };
      // An audit while the space opens runs before the first ticket is made.
      if (!this.#initialized) await retired(this.#previousSnapshot, this.#currentSnapshot);
      await this.#tickets.forEachWaiting(
        ({ before, after, difference }) => retired(before, after, difference),
        work,
      );
      lists.push({ handle: await retained(this.#currentSnapshot), weight: 1 });
      while (lists.length > 1) await union();
      const [all] = lists.splice(0);
      if (all === undefined) throw new TypeError("No root list");
      return all.handle;
    } finally {
      await discardPrepared(
        this.journal,
        lists.map(({ handle }) => handle),
        true,
      );
    }
  }

  #accounted(owned: number, free: FreeRuns, io: MetadataWork): Promise<void> {
    return pairPhase(this.journal, io, "merge", async (slots) => {
      const pairs = await openPairs(this.journal, owned, slots.left, true);
      let cursor = 0,
        run = 0,
        gapBytes = 0,
        tracked = 0,
        steps = 0;
      const gap = (first: number, last: number) => {
        gapBytes += last - first;
        for (; run < free.pairs.length && (free.pairs[run] ?? 0) < last; run += 2) {
          const start = free.pairs[run] ?? 0,
            end = free.pairs[run + 1] ?? 0;
          if (start < first || end > last)
            throw new StoreCorruptionError("Extent audit: tracked free run overlaps owned space");
          tracked += end - start;
        }
      };
      try {
        while (await pairs.next()) {
          if (steps++ % 128 === 0) {
            const pending = pauseIfDue();
            if (pending !== undefined) await pending;
          }
          if (pairs.offset < cursor)
            throw new StoreCorruptionError("Extent audit: space is accounted twice");
          if (pairs.offset > cursor) gap(cursor, pairs.offset);
          cursor = pairs.offset + this.#map.sizeOf(pairs.length);
        }
        if (cursor > free.end)
          throw new StoreCorruptionError("Extent audit: owned space is past allocator end");
        gap(cursor, free.end);
        if (run !== free.pairs.length || gapBytes - tracked !== free.untracked)
          throw new StoreCorruptionError(
            "Extent audit: allocated but unaccounted space (a leak or incorrect untracked-free debt)",
          );
      } finally {
        await pairs.close();
      }
    });
  }

  #sameSnapshot(listed: number, walked: number, label: string, io: MetadataWork): Promise<void> {
    return pairPhase(this.journal, io, "merge", async (slots) => {
      const a = await openPairs(this.journal, listed, slots.left, true);
      let b: Awaited<ReturnType<typeof openPairs>> | null = null;
      try {
        b = await openPairs(this.journal, walked, slots.right, true);
        let hasA = await a.next(),
          hasB = await b.next(),
          steps = 0;
        while (hasA || hasB) {
          if (steps++ % 128 === 0) {
            const pending = pauseIfDue();
            if (pending !== undefined) await pending;
          }
          if (!hasA || (hasB && b.offset < a.offset))
            throw new StoreCorruptionError(
              `The ${label} root's extent list misses the extent at ${String(b.offset)} that it reaches`,
            );
          if (!hasB || a.offset < b.offset)
            throw new StoreCorruptionError(
              `The ${label} root's extent list names the extent at ${String(a.offset)}, which it does not reach`,
            );
          if (a.length !== b.length)
            throw new StoreCorruptionError(
              `The ${label} root's extent list and walk differ in length at ${String(a.offset)}`,
            );
          hasA = await a.next();
          hasB = await b.next();
        }
      } finally {
        try {
          await b?.close();
        } finally {
          await a.close();
        }
      }
    });
  }

  #rootAllocated(handle: number, label: string, io: MetadataWork): Promise<void> {
    return pairPhase(this.journal, io, "merge", async (slots) => {
      const pairs = await openPairs(this.journal, handle, slots.left, true);
      try {
        let steps = 0;
        while (await pairs.next()) {
          if (steps++ % 128 === 0) {
            const pending = pauseIfDue();
            if (pending !== undefined) await pending;
          }
          const state = this.#map.allocationState(pairs.offset, pairs.length);
          if (state === "free" || state === "outside")
            throw new StoreCorruptionError(
              `Extent audit: the ${label} root's extent at ${String(pairs.offset)} is free`,
            );
        }
      } finally {
        await pairs.close();
      }
    });
  }

  close(): Promise<void> {
    if (this.#closePromise !== null) return this.#closePromise;
    let resolve!: () => void, reject!: (error: unknown) => void;
    const closing = new Promise<void>((yes, no) => {
      resolve = yes;
      reject = no;
    });
    this.#closePromise = closing;
    this.#closing = true;
    void this.#closeNow().then(resolve, reject);
    return closing;
  }
  async #closeNow(): Promise<void> {
    for (const preparation of this.#retirementPreparing)
      preparation.stop.abort(new StoreClosedError());
    // Stop descriptor readers now; each inventory independently fences accepted publications.
    for (const inventory of this.#retirementInventories)
      void inventory.release().catch((error: unknown) => this.fail(error));
    await this.#publishing.run(async () => undefined);
    // Await busy operations outside the barrier: a queued seal/abort needs it to finish.
    for (const writer of this.writers) {
      try {
        await writer.settled();
      } catch (error) {
        this.fail(error);
      }
    }
    await this.writeLock.run(async () => undefined);
    await this.settled();
    await this.#mutations.run(async () => undefined);
    for (const audit of this.#audits) await audit.catch(() => undefined);
    for (const preparation of this.#retirementPreparing)
      await preparation.run.catch(() => undefined);
    for (const inventory of this.#retirementInventories)
      await inventory.release().catch((error: unknown) => this.fail(error));
    await this.#metadata.run(async () => {
      for (const writer of this.writers) {
        for (const builder of writer.builders) builder.releaseBuffer();
        await writer.inventory.closeInside().catch((error: unknown) => this.fail(error));
      }
      this.writers.clear();
    });
    await this.#cache.settled();
    this.#closed = true;
    this.staged = null;
    this.#writeSlab = new Uint8Array(0);
    this.#rootFrame?.release();
    this.#previousFrame?.release();
    this.#rootFrame = null;
    this.#previousFrame = null;
    const initial = this.initialLists;
    this.initialLists = null;
    try {
      initial?.[0].release();
    } finally {
      initial?.[1].release();
    }
    this.roots.close();
    this.#ledger.close();
    this.#cache.close();
    this.#map.close();
    this.workspace.close();
    this.overflow.close();
  }
}

class Writer implements ExtentWriter {
  readonly space: Space;
  readonly label: string;
  state: WriterState = "open";
  /** Scalar diagnostic survives publication; the ownership records do not. */
  publishedBytes = 0;
  readonly builders = new Set<Builder>();
  readonly #seals = new Mutex();
  readonly #extentView: readonly ExtentRef[];
  /** Calls in flight (appends, whole seals): abort waits for them. */
  busy = 0;
  readonly #idle: Array<() => void> = [];
  #abortPromise: Promise<void> | null = null;
  /** Detached abort ownership; in-flight releases temporarily belong to Space instead. */
  #abortingBytes = 0;
  get abortRequested(): boolean {
    return this.#abortPromise !== null;
  }
  async settled(): Promise<void> {
    while (this.busy > 0) await new Promise<void>((resolve) => this.#idle.push(resolve));
    await this.#abortPromise;
  }

  /** Charged for each builder's own staging buffer; null: builders share the space's slab. */
  readonly budget: ByteBudget | null;

  constructor(
    space: Space,
    label: string,
    budget: ByteBudget | null,
    readonly inventory: WriterInventory,
  ) {
    this.space = space;
    this.label = label;
    this.budget = budget;
    this.#extentView = createWriterExtentView(
      this,
      () => this.inventory.resident,
      () => this.inventory.count,
      (since, budget, work) => this.space.captureResidentWriter(this, since, budget, work),
    );
  }

  get extents(): readonly ExtentRef[] {
    return this.#extentView;
  }

  get bytes(): number {
    let bytes = this.#abortingBytes;
    for (const builder of this.builders) bytes += builder.ownedBytes;
    if (this.state !== "aborted")
      bytes += this.state === "published" ? this.publishedBytes : this.inventory.bytes;
    return bytes;
  }

  get extentOrdinal(): number {
    return this.inventory.ordinal;
  }
  snapshotExtents(
    options: { budget: ByteBudget; since?: number } & TaskWork,
  ): Promise<RetirementInventory> {
    this.usable();
    return this.track(() => this.space.snapshotWriter(this, options));
  }
  sealTurn<T>(work: () => Promise<T>): Promise<T> {
    return this.track(() =>
      this.#seals.run(async () => {
        if (this.inventory.needsFlush)
          await this.space.metadataTurn(() => this.inventory.flushInside());
        if (this.abortRequested)
          throw new TypeError(`Writer ${this.label} was aborted during the seal`);
        this.usable();
        return work();
      }),
    );
  }

  usable(): void {
    if (this.state !== "open") throw new TypeError(`Writer ${this.label} is ${this.state}`);
    if (this.abortRequested) throw new TypeError(`Writer ${this.label} is aborting`);
    this.space.accepting();
  }

  async track<T>(work: () => Promise<T>): Promise<T> {
    this.busy += 1;
    try {
      return await work();
    } finally {
      this.busy -= 1;
      if (this.busy === 0) for (const resolve of this.#idle.splice(0)) resolve();
    }
  }

  open(capacity: number): ExtentBuilder {
    this.usable();
    if (!(Number.isSafeInteger(capacity) && capacity > 0))
      throw new RangeError("A builder needs a positive capacity");
    const builder = new Builder(this, new ExtentReservation(this.space.map, capacity));
    // Its own staging buffer when the budget grants one: no larger than the builder needs.
    const size = Math.min(BUILDER_BUFFER_BYTES, this.space.map.sizeOf(capacity));
    if (this.budget?.allocate(size) === true)
      builder.own = { buffer: new Uint8Array(size), start: 0, length: 0 };
    this.builders.add(builder);
    return builder;
  }

  sealed(builder: Builder, extent: ExtentRef | null): void {
    this.builders.delete(builder);
    if (extent !== null) this.inventory.append(extent, this.space.map.sizeOf(extent.length));
  }

  async write(parts: readonly Uint8Array[]): Promise<WrittenExtent> {
    const total = parts.reduce((sum, part) => sum + part.length, 0);
    if (parts.length === 0 || total === 0) throw new RangeError("write needs at least one byte");
    const builder = this.open(total);
    await builder.append(parts);
    const written = await builder.seal();
    if (written === null) throw new Error("A non-empty builder sealed empty");
    return written;
  }

  async sealMany(input: readonly ExtentBuilder[]): Promise<Array<WrittenExtent | null>> {
    if (input.length === 0) return [];
    const seen = new Set<Builder>();
    const builders: Builder[] = [];
    for (const item of input) {
      if (!(item instanceof Builder) || item.writer !== this)
        throw new TypeError(`Builder does not belong to writer ${this.label}`);
      if (seen.has(item)) throw new TypeError("Duplicate builder in sealMany");
      seen.add(item);
      item.checkSealable();
      builders.push(item);
    }
    for (const builder of builders) builder.beginSeal();
    return this.sealChecked(builders);
  }

  async sealChecked(builders: readonly Builder[]): Promise<Array<WrittenExtent | null>> {
    const results: Array<WrittenExtent | null> = [];
    let at = 0;
    try {
      while (at < builders.length) {
        const batch = await this.sealTurn(() =>
          this.space.writeLock.run(() =>
            this.space.mutate(async (guard) => {
              const room = Math.max(1, this.inventory.freeSlots);
              const slice = builders.slice(at, at + room);
              const emptyRelease: DataRange[] = [];
              const ready: Array<{
                readonly index: number;
                readonly builder: Builder;
                readonly plan: SealPlan;
              }> = [];
              const batchResults: Array<WrittenExtent | null> = new Array<WrittenExtent | null>(
                slice.length,
              ).fill(null);
              try {
                for (let i = 0; i < slice.length; i++) {
                  const builder = slice[i];
                  if (builder === undefined) continue;
                  const plan = await builder.prepareSeal();
                  if (plan === null) {
                    for (const range of builder.reservation.abort()) emptyRelease.push(range);
                    this.sealed(builder, null);
                  } else {
                    ready.push({ index: i, builder, plan });
                  }
                }
              } catch (error) {
                if (emptyRelease.length > 0)
                  await this.space.freeGuarded(emptyRelease, guard).catch(() => undefined);
                throw error;
              }
              const allRelease: DataRange[] = [...emptyRelease];
              for (const { index, builder, plan } of ready) {
                batchResults[index] = builder.commitSeal(plan);
                for (const range of plan.release) allRelease.push(range);
              }
              if (allRelease.length > 0) await this.space.freeGuarded(allRelease, guard);
              if (ready.length > 0 && this.abortRequested)
                throw new TypeError(`Writer ${this.label} was aborted during the seal`);
              return batchResults;
            }),
          ),
        );
        for (const item of batch) results.push(item);
        at += batch.length;
      }
      return results;
    } catch (error) {
      for (const written of results)
        if (written !== null) await this.discard(written.extent).catch(() => undefined);
      throw error;
    }
  }

  async discard(extent: ExtentRef): Promise<void> {
    this.usable();
    await this.track(() =>
      this.#seals.run(() =>
        this.space.metadataTurn(async () => {
          const location = await this.inventory.findInside(extent);
          if (location === undefined)
            throw new RangeError(`Writer ${this.label} did not seal that extent`);
          await this.space.mutate(async (guard) => {
            if (this.state !== "open")
              throw new TypeError(`Writer ${this.label} cannot discard now`);
            this.space.usable();
            await this.inventory.clearInside(location, this.space.map.sizeOf(extent.length));
            await this.space.freeGuarded(
              [{ offset: extent.offset, length: this.space.map.sizeOf(extent.length) }],
              guard,
            );
          });
        }),
      ),
    );
  }
  abort(): Promise<void> {
    if (this.#abortPromise !== null) return this.#abortPromise;
    if (this.state === "aborted") return Promise.resolve();
    if (this.state !== "open")
      return Promise.reject(new TypeError(`Writer ${this.label} is ${this.state}`));
    this.space.cleanupAllowed();
    let resolve!: () => void, reject!: (error: unknown) => void;
    const closing = new Promise<void>((yes, no) => {
      resolve = yes;
      reject = no;
    });
    this.#abortPromise = closing;
    void this.#abortNow().then(resolve, reject);
    return closing;
  }
  async #abortNow(): Promise<void> {
    while (this.busy > 0) await new Promise<void>((resolve) => this.#idle.push(resolve));
    await this.space.metadataTurn(async (io) => {
      let handle = 0;
      try {
        handle = (await this.inventory.captureInside(io)).handle;
        await this.space.writeLock.run(() =>
          this.space.mutate(async (guard) => {
            if (this.state !== "open") throw new TypeError(`Writer ${this.label} is ${this.state}`);
            this.state = "aborted";
            this.#abortingBytes = this.inventory.bytes;
            const transfer = (bytes: number) => {
              this.#abortingBytes -= bytes;
            };
            for (const builder of this.builders) {
              if (this.space.staged?.builder === builder) this.space.staged = null;
              // Detach before abandon can empty its reservation. Stats never dereference
              // that consumed reservation; its ranges keep exactly one scalar owner.
              this.#abortingBytes += builder.ownedBytes;
              this.builders.delete(builder);
              await this.space.freeGuarded(builder.abandon(), guard, false, transfer);
            }
            await pairPhase(this.space.journal, io, "merge", async (slots) => {
              const pairs = await openPairs(this.space.journal, handle, slots.left, true);
              let batch: DataRange[] = [];
              try {
                for (;;) {
                  const pending = pairs.next();
                  if (!(typeof pending === "boolean" ? pending : await pending)) break;
                  batch.push({ offset: pairs.offset, length: this.space.map.sizeOf(pairs.length) });
                  if (batch.length === this.inventory.capacity) {
                    await this.space.freeGuarded(batch, guard, false, transfer);
                    batch = [];
                  }
                }
                if (batch.length > 0) await this.space.freeGuarded(batch, guard, false, transfer);
              } finally {
                await pairs.close();
              }
            });
            // A failed platform release leaves ranges allocated. Keep their scalar
            // ownership visible until the failed space closes, even after inventory IO ends.
            if (this.#abortingBytes === 0) this.space.writers.delete(this);
          }),
        );
      } finally {
        try {
          if (handle !== 0) await disposeSnapshot(this.space.journal, handle);
        } finally {
          for (const builder of this.builders) builder.releaseBuffer();
          // A failed abort remains in Space.writers. Its bounded controls stay funded
          // until space close drains that owner, as well as preserving its disk-byte count.
          if (!this.space.writers.has(this)) await this.inventory.closeInside();
        }
      }
    });
  }
}

class Builder implements ExtentBuilder {
  readonly writer: Writer;
  readonly reservation: ExtentReservation;
  /** Bytes appended (logical length). */
  #length = 0;
  /** Bytes handed to the write slab or written (trails `#length` only inside `append`). */
  written = 0;
  /** The partial last sector, kept while another builder holds the slab. */
  tail: Uint8Array | null = null;
  /** Its own staging buffer (charged to the writer's budget), from aligned logical `start`. */
  own: { buffer: Uint8Array; start: number; length: number } | null = null;
  failure: Error | null = null;
  readonly #pending: PendingBlob[] = [];
  #state: "open" | "sealed" = "open";
  /** Space a failed seal left behind (the relocation target and the old segments). */
  #leftover: DataRange[] | null = null;
  #appending = false;

  constructor(writer: Writer, reservation: ExtentReservation) {
    this.writer = writer;
    this.reservation = reservation;
  }

  get capacity(): number {
    return this.reservation.capacity;
  }

  get ownedBytes(): number {
    return this.#leftover === null
      ? this.capacity
      : this.#leftover.reduce((bytes, range) => bytes + range.length, 0);
  }

  get length(): number {
    return this.#length;
  }

  #usable(): void {
    // First: a seal that failed says why, not that the builder is sealed.
    if (this.failure !== null) throw this.failure;
    if (this.#state !== "open") throw new TypeError("The builder is sealed");
    this.writer.usable();
  }

  /** Returns the own staging buffer to the writer's budget. */
  releaseBuffer(): void {
    if (this.own === null) return;
    this.writer.budget?.free(this.own.buffer.length);
    this.own = null;
  }

  *ownedRanges(): IterableIterator<DataRange> {
    if (this.#leftover !== null) yield* this.#leftover;
    else yield* this.reservation.ownedRanges();
  }

  /** Everything this builder holds, for its writer's abort. */
  abandon(): Iterable<DataRange> {
    this.releaseBuffer();
    if (this.#leftover !== null) return this.#leftover;
    this.tail = null;
    return this.reservation.abortRanges();
  }

  extend(bytes: number): boolean {
    this.#usable();
    if (!(Number.isSafeInteger(bytes) && bytes >= 0)) throw new RangeError("Bad extend size");
    return this.reservation.extend(bytes);
  }

  async append(parts: readonly Uint8Array[]): Promise<PendingBlob[]> {
    this.#usable();
    if (this.#appending) throw new TypeError("Appends to one builder must not overlap");
    let total = 0;
    for (const part of parts) {
      if (part.length > MAX_BLOB_BYTES)
        throw new RangeError(`A blob of ${String(part.length)} bytes exceeds MAX_BLOB_BYTES`);
      total += part.length;
    }
    if (this.#length + total > this.capacity)
      throw new RangeError("The parts do not fit the builder's capacity: extend first");
    const blobs = parts.map((part) => {
      const blob = { offset: this.#length, length: part.length, checksum: xxHash32(part) };
      this.#length += part.length;
      return blob;
    });
    this.#appending = true;
    const space = this.writer.space;
    try {
      await this.writer.track(() => space.writeLock.run(() => space.stage(this, parts)));
    } catch (error) {
      this.failure ??= error instanceof Error ? error : new Error(String(error));
      throw error;
    } finally {
      this.#appending = false;
    }
    for (const blob of blobs) this.#pending.push(blob);
    return blobs;
  }

  checkSealable(): void {
    this.#usable();
    if (this.#appending) throw new TypeError("seal during an append");
  }

  beginSeal(): void {
    this.#state = "sealed";
  }

  /**
   * Flushes staged/tail/own bytes, seals the reservation and relocates if needed, keeping
   * `#leftover` owning all ranges until `commitSeal` transfers them synchronously.
   */
  async prepareSeal(): Promise<SealPlan | null> {
    const space = this.writer.space;
    if (this.#length === 0) {
      if (space.staged?.builder === this) space.staged = null;
      this.releaseBuffer();
      return null;
    }
    try {
      if (space.staged?.builder === this) await space.flushStaged(false, true);
      else await space.flushTail(this);
      await space.flushOwn(this);
      if (this.failure !== null) throw this.failure;
      this.releaseBuffer();
      const sealed = this.reservation.seal(this.#length);
      this.#leftover = [
        { offset: sealed.extent.offset, length: space.map.sizeOf(sealed.extent.length) },
        ...sealed.release,
      ];
      if (sealed.moves.length > 0) {
        // Relocation: the slab carries every segment's bytes to the contiguous extent.
        if (space.staged !== null) await space.flushStaged(false);
        for (const move of sealed.moves)
          for (let done = 0; done < move.length; done += MAX_SLAB) {
            const chunk = space.writeSlab.subarray(0, Math.min(MAX_SLAB, move.length - done));
            await space.sessionRead(move.from + done, chunk);
            await space.sessionWrite(move.to + done, chunk);
          }
        space.relocated();
      }
      this.tail = null;
      return sealed;
    } catch (error) {
      this.failure ??= error instanceof Error ? error : new Error(String(error));
      throw error;
    }
  }

  /** Moves sealed ownership from `#leftover` into `Writer` synchronously; caller frees `plan.release`. */
  commitSeal(plan: SealPlan): WrittenExtent {
    this.#leftover = null;
    this.writer.sealed(this, plan.extent);
    const extent: ExtentRef = plan.extent;
    return { extent, blobs: this.#pending.map((blob) => ({ extent, ...blob })) };
  }

  /**
   * The whole seal is one tracked call (abort waits for it), and ownership moves in single
   * synchronous steps: the reservation is the builder's until the plan is made; then the plan's
   * ranges (`#leftover`) until the bytes are in place; then the extent is the writer's and the
   * trimmed or vacated ranges are this call's to free. A failed relocation leaves `#leftover` to
   * the writer's abort.
   */
  async seal(): Promise<WrittenExtent | null> {
    this.checkSealable();
    this.beginSeal();
    const [written = null] = await this.writer.sealChecked([this]);
    return written;
  }
}

function descriptorOwnerBudget(funding: { close(): void }): ByteBudget {
  let live = true;
  return {
    allocate: () => false,
    free: (bytes) => {
      if (!live || bytes !== RETIREMENT_OWNER_BYTES)
        throw new RangeError("Invalid inventory descriptor refund");
      live = false;
      funding.close();
    },
  };
}
