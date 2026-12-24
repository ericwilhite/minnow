/**
 * Write-path reservation sharing (governor.ts rules 4, 5 and 7).
 * `free` returns allocations to a grant, not to the governor. A wide batch's conservative
 * estimate must not leave its unused high-water holdings blocking merges or resident metadata.
 */
import { yieldTask } from "../exec/pipeline.js";
import { checkRetries, macrotaskEpoch, RETRY_GUARD_LIMIT } from "../memory/retry-guard.js";
import type { MaybePromise } from "../access/key-index.js";
import { ParseBudgetError } from "../format/manifest-codec.js";
import type { Grant } from "../memory/governor.js";
import type { ByteBudget } from "../storage/extents.js";

/** Return only idle, non-loan holdings, retaining the admitted working minimum. */
export function releaseIdle(grant: Grant, minimum = 0): number {
  const bytes = grant.held - Math.max(minimum, grant.allocated + grant.loaned);
  if (bytes <= 0) return 0;
  grant.release(bytes);
  return bytes;
}

/** A single resident allocation cannot fit even if every other holder releases. */
export class MetadataAllocationTooLargeError extends RangeError {
  readonly code = "MINNOW_METADATA_ALLOCATION_TOO_LARGE";
  readonly sqlState = "53200";
  constructor(
    readonly bytes: number,
    readonly cap: number,
  ) {
    super(`Metadata allocation ${String(bytes)} exceeds the whole cap ${String(cap)}`);
    this.name = "MetadataAllocationTooLargeError";
  }
}

/** Only the owning async operation handles pressure, after unwinding its provisional state. */
export class MetadataPressure extends ParseBudgetError {
  constructor(
    bytes: number,
    readonly wanted: number,
  ) {
    super(bytes);
  }
}

/**
 * A refused attempt's funding, from its refusal until it settles. The owner's credits set `parked`
 * when a commit needs the room while this attempt's growth still waits (`WriteCredits.#growTo`):
 * the attempt has unwound and uses nothing, so nothing is kept for it. Served, it is kept again.
 */
export interface MetadataFunding {
  readonly bytes: number;
  parked: boolean;
}

/**
 * Resident metadata shares the cap with the writer. Every synchronous allocation uses this
 * budget, including directories and run readers. Under temporary pressure its async owner
 * unwinds and calls `retry`; live buffers and loans are never shed to obtain headroom.
 */
export class MetadataBudget implements ByteBudget {
  constructor(
    readonly grant: Grant,
    readonly reclaimWriter: () => number,
    readonly capBytes: number,
    readonly grow?: (wanted: number, funding?: MetadataFunding) => Promise<void>,
    readonly changed?: () => void,
  ) {}

  readonly #funded = new Set<MetadataFunding>();

  /** Metadata credit a refused attempt was funded for and has not yet settled: reclaim keeps
   * it (the writer's working minimum includes it), unless the attempt is parked. */
  get fundedBytes(): number {
    let most = 0;
    for (const { bytes, parked } of this.#funded) if (!parked) most = Math.max(most, bytes);
    return most;
  }

  ordinarySource(): ByteBudget {
    return this.grant;
  }

  preflightAllocation(bytes: number, optionalBytes = 0): void {
    const wanted = this.grant.allocated + bytes;
    // Other snapshots can still own resident metadata. Only this complete working
    // minimum is an intrinsic size refusal; its overlap with them is transient.
    if (bytes > this.capBytes) throw new MetadataAllocationTooLargeError(bytes, this.capBytes);
    if (this.grant.held < wanted && !this.grant.tryGrow(wanted - this.grant.held)) {
      this.reclaimWriter();
      if (this.grant.held < wanted && !this.grant.tryGrow(wanted - this.grant.held))
        throw new MetadataPressure(bytes, wanted);
    }
    // Optional layouts may take currently free credit before construction. They
    // never reclaim, wait, or turn their spare allowance into a required minimum.
    const optional = wanted + optionalBytes;
    if (optionalBytes > 0 && optional <= this.capBytes && optional > this.grant.held)
      this.grant.tryGrow(optional - this.grant.held);
  }

  tryAllocate(bytes: number, reserve = 0, grow = false): boolean {
    // Optional layouts use prepaid surplus. They must not reclaim an owner or wait merely to
    // beat their bounded plain/disk fallback, or steal the mandatory buffers that the rest of
    // this same step has not allocated yet. `grow` (a group dictionary) may also take the
    // shortfall from free governor credit, never waiting: without it the stored encoding of the
    // same rows would follow wherever this grant's surplus happened to sit at the flush.
    const wanted = this.grant.allocated + bytes + reserve;
    if (wanted > this.capBytes) return false;
    if (grow && wanted > this.grant.held) this.grant.tryGrow(wanted - this.grant.held);
    const accepted = wanted <= this.grant.held && this.grant.allocate(bytes);
    if (accepted && bytes) this.changed?.();
    return accepted;
  }

  allocate(bytes: number): boolean {
    if (bytes > this.capBytes) throw new MetadataAllocationTooLargeError(bytes, this.capBytes);
    if (this.grant.allocate(bytes)) {
      if (bytes) this.changed?.();
      return true;
    }
    if (this.reclaimWriter() > 0 && this.grant.allocate(bytes)) {
      if (bytes) this.changed?.();
      return true;
    }
    throw new MetadataPressure(bytes, this.grant.allocated + bytes);
  }

  /**
   * `work` must unwind provisional allocations/writers/locks on failure. Cached fast paths stay
   * synchronous. A retry waits on real tasks for the refused attempt's high-water headroom;
   * it does not repeatedly encode/abort while a reader still owns that memory. The budget takes
   * no loan. Publication owners place their retry outside their provisional writer and lock.
   */
  retry<T>(
    work: () => MaybePromise<T>,
    check: () => void,
    grow?: (wanted: number, funding?: MetadataFunding) => Promise<void>,
    funded = 0,
    rounds = 0,
    reached = 0,
    epoch = -1,
  ): MaybePromise<T> {
    const refused = (error: unknown): MaybePromise<T> => {
      if (!(error instanceof MetadataPressure)) throw error;
      // An earlier attempt of this work was funded to `funded`, and the grant fell below it
      // without this refusal's allocations: the attempt itself moved credit out (a page read's
      // charge handed to the cache). Fund that again on top, or every retry falls short by the
      // same bytes and grows by just that much again.
      const lost = Math.max(0, funded - this.grant.held);
      const target = error.wanted + lost;
      // The credit grown for this attempt is the attempt's from the moment it arrives: reclaim
      // keeps it until the attempt settles. Recorded before the growth, since the growth's own
      // close drains the governor, and a reclaim that drain runs would take it back (and grow and
      // retry would repeat forever: #77 r2 review P3). An attempt also awaits (a lock, a writer)
      // before it allocates.
      const funding: MetadataFunding = { bytes: target, parked: false };
      this.#funded.add(funding);
      const settle = () => {
        this.#funded.delete(funding);
      };
      return this.#wait(funding, check, grow).then(
        () => {
          check();
          // Progress: the credit this work's funding has reached (a grant above every earlier
          // retry's). Only retries funded no further count toward the retry guard; asking for more
          // is not progress when nothing more arrives.
          // A retry after a macrotask (the wait ran a timer or I/O) is not a microtask spin.
          const held = this.grant.held;
          const now = macrotaskEpoch();
          const next = held > reached || now !== epoch ? 0 : rounds + 1;
          if (RETRY_GUARD_LIMIT !== null) checkRetries(`metadata ${this.grant.label}`, next);
          let result: MaybePromise<T>;
          try {
            result = this.retry(work, check, grow, target, next, Math.max(reached, held), now);
          } catch (error) {
            settle();
            throw error;
          }
          if (result instanceof Promise) return result.finally(settle);
          settle();
          return result;
        },
        (failure: unknown) => {
          settle();
          throw failure;
        },
      );
    };
    try {
      const result = work();
      return result instanceof Promise ? result.catch(refused) : result;
    } catch (error) {
      return refused(error);
    }
  }

  async #wait(
    funding: MetadataFunding,
    check: () => void,
    override?: (wanted: number, funding?: MetadataFunding) => Promise<void>,
  ): Promise<void> {
    const wanted = funding.bytes;
    const grow = override ?? this.grow;
    if (grow !== undefined) {
      check();
      await grow(wanted, funding);
      check();
      return;
    }
    for (;;) {
      check();
      if (this.grant.held >= wanted || this.grant.tryGrow(wanted - this.grant.held)) return;
      this.reclaimWriter();
      await yieldTask();
    }
  }

  free(bytes: number): void {
    this.grant.free(bytes);
    if (bytes) this.changed?.();
  }
}
