/** Fixed plan buffers are reserved atomically before any breaker can grow data-dependent state. */
import {
  GrantClosedError,
  type Grant,
  type Loan,
  type MemoryGovernor,
} from "../memory/governor.js";
import { StepLoans } from "../memory/step-loans.js";

/**
 * The most a required step borrows from the governor's reserve: an ordinary row's values, or those
 * of a few small rows. A cursor may stop with it, so it stays a small part of the reserve; a step
 * over larger values has its room admitted before the statement starts, or is refused.
 */
export const REQUIRED_STEP_LOAN_BYTES = 64 * 1024;

/** Releases idle (unallocated, unloaned) credit held by `grant` above `keep`. */
export function releaseIdle(grant: Grant, keep = 0): void {
  const idle = grant.held - Math.max(keep, grant.allocated) - grant.loaned;
  if (idle > 0) grant.release(idle);
}

/** Registers a reclaim listener that releases any idle credit held by `grant`. */
export function returnIdleOnReclaim(grant: Grant): void {
  grant.onReclaimRequest(() => releaseIdle(grant));
}

/**
 * A share of the plan's fixed reservation plus an ordinary, independent spillable grant for
 * growth and progress loans. Unstarted pipelines keep their share: a full hash build cannot
 * consume the later probe's minimum and then wait for its admission. Each loan still belongs
 * to its own governor grant; two operators never accidentally share the one-loan slot.
 * The reservation holds bytes; only actual buffers allocate them (governor rule 4).
 */
export class ReservedGrant implements Grant {
  readonly spillable = true;
  #credit: number;
  #used = 0;
  #closed = false;
  #closing = false;
  #closeHolds = 0;
  #closeRequested = false;
  /** Bytes of the loans that are out, and the part of them that the progress lane backs. */
  #loaned = 0;
  #loanExtra = 0;
  /** The fixed credit that the loans count on: `#unpromised` leaves it to them. */
  #promised = 0;
  #extraAllowedBytes = 0;
  #reclaim: ((bytes: number) => unknown) | null = null;
  constructor(
    readonly fixed: Grant,
    readonly extra: Grant,
    minimum: number,
    readonly progress: StepLoans | null = null,
    readonly bounded = false,
    readonly onClosed?: () => void,
    readonly closeFixed = false,
    /** A `lease`: the reservation keeps its credit and lanes when this grant closes. */
    readonly leased = false,
  ) {
    this.#credit = minimum;
  }
  /**
   * This reservation for one run of a recipe that runs again (exec/recursive.ts). Closing the lease
   * returns its buffers and growth and leaves the reservation whole for the next run; the
   * reservation itself must stay unused, and closes at the end of the query as any other.
   */
  lease(): ReservedGrant {
    if (this.#closed || this.#closing) throw new GrantClosedError(this.label);
    const lane = this.progress;
    return new ReservedGrant(
      this.fixed,
      this.extra,
      this.#credit,
      lane === null ? null : new StepLoans(lane.budget.owner, lane.capacity, lane.label),
      this.bounded,
      undefined,
      false,
      true,
    );
  }
  /** A terminal result frame may move its ordinary fixed allocation to a retention cache.
   * Progress and mixed accounts remain nontransferable; a refusal changes no ownership. */
  adopt(take: (source: Grant, bytes: number) => boolean, bytes: number): boolean {
    if (
      this.#closed ||
      bytes > this.#used ||
      this.extra.allocated !== 0 ||
      (this.progress?.budget.allocated ?? 0) !== 0 ||
      this.#loaned !== 0
    )
      return false;
    if (!take(this.fixed, bytes)) return false;
    this.#used -= bytes;
    this.#credit -= bytes;
    return true;
  }
  get label(): string {
    return this.extra.label;
  }
  /** The governor's grants that hold its bytes (`accountsOf`). */
  get accounts(): readonly Grant[] {
    const lane = this.progress?.budget.owner;
    return lane !== undefined && "held" in lane
      ? [this.fixed, this.extra, lane as Grant]
      : [this.fixed, this.extra];
  }
  get held(): number {
    return this.#closed ? 0 : this.#credit + this.extra.held + (this.progress?.capacity ?? 0);
  }
  get allocated(): number {
    return this.#used + this.extra.allocated + (this.progress?.budget.allocated ?? 0);
  }
  get loaned(): number {
    return this.extra.loaned + this.#loaned;
  }
  get lendable(): number | undefined {
    return this.progress === null
      ? this.extra.lendable
      : this.progress.available + this.#unpromised();
  }
  #unpromised(): number {
    return Math.max(0, this.#credit - this.#used - this.#promised);
  }
  allocate(bytes: number): boolean {
    if (!Number.isSafeInteger(bytes) || bytes < 0)
      throw new RangeError("nonnegative byte count required");
    if (this.#closed || this.#closing) return false;
    const base = Math.min(bytes, this.#credit - this.#used);
    // A step may also have taken lane bytes without a loan (`StepCharge`).
    const lane = Math.max(0, this.#loanExtra - (this.progress?.budget.allocated ?? 0));
    const loan = Math.min(bytes - base, lane);
    const overflow = bytes - base - loan;
    if (
      overflow > 0 &&
      ((this.bounded && this.extra.allocated + overflow > this.#extraAllowedBytes) ||
        !this.extra.allocate(overflow))
    )
      return false;
    if (base > 0 && !this.fixed.allocate(base))
      throw new Error("reserved fixed buffers were not held");
    this.#used += base;
    if (loan > 0 && !this.progress?.budget.allocate(loan))
      throw new Error("admitted step loan exhausted");
    return true;
  }
  free(bytes: number): void {
    if (this.#closed) return;
    if (!Number.isSafeInteger(bytes) || bytes < 0 || bytes > this.allocated)
      throw new RangeError("free exceeds reserved grant allocation");
    const loan = Math.min(bytes, this.progress?.budget.allocated ?? 0);
    if (loan > 0) this.progress?.budget.free(loan);
    const extra = Math.min(bytes - loan, this.extra.allocated);
    if (extra > 0) this.extra.free(extra);
    const base = bytes - loan - extra;
    if (base > 0) {
      this.fixed.free(base);
      this.#used -= base;
    }
    if (this.#closing && this.allocated === 0) this.close();
  }
  tryGrow(bytes: number): boolean {
    return !this.#closed && !this.#closing && !this.bounded && this.extra.tryGrow(bytes);
  }
  async makeRoom(bytes: number, signal?: AbortSignal): Promise<boolean> {
    if (this.#closed || this.#closing) return false;
    if (this.held - this.allocated >= bytes) return true;
    // Ask for room in the independent account. A concurrent reclaim can surrender unused
    // fixed credit while this waits; extra room remains owned by this reader either way.
    return (await this.extra.makeRoom?.(bytes, signal)) ?? false;
  }
  reclaimRoom(bytes: number, signal?: AbortSignal, required?: boolean): Promise<boolean> {
    if (this.#closed || this.#closing || this.bounded) return Promise.resolve(false);
    const needed = Math.max(0, bytes - (this.#credit - this.#used));
    return this.extra.reclaimRoom?.(needed, signal, required) ?? Promise.resolve(false);
  }
  #isInactive(): boolean {
    return this.#closed || this.#closing;
  }
  /**
   * Temporarily acquires reclaimable credit on `this.extra` for a required single-row expression
   * step (such as a pushed scan filter) even when `this.bounded` keeps ordinary scan buffers
   * capped. Enforces `needed` as an upper bound on extra allocation while the loan is active, and
   * calling `repay()` revokes that bound and returns idle `this.extra` credit to the governor.
   */
  async growRequiredExtra(bytes: number, signal?: AbortSignal): Promise<Loan | null> {
    if (this.#isInactive()) return null;
    const needed = Math.max(0, bytes - (this.#credit - this.#used));
    if (needed === 0) {
      return { bytes: 0, repay: () => undefined };
    }
    const ok = (await this.extra.reclaimRoom?.(needed, signal, true)) ?? false;
    if (!ok || this.#isInactive() || this.extra.held - this.extra.allocated < needed) {
      const idle = this.extra.held - this.extra.allocated - this.extra.loaned;
      if (idle > 0) this.extra.release(idle);
      return null;
    }
    this.#extraAllowedBytes += needed;
    let repaid = false;
    return {
      bytes: needed,
      repay: () => {
        if (repaid) return;
        repaid = true;
        this.#extraAllowedBytes -= needed;
        const idle = this.extra.held - this.extra.allocated - this.extra.loaned;
        if (idle > 0) this.extra.release(idle);
      },
    };
  }
  /**
   * Lends `bytes` for one required single-row step from the governor's reserve, when neither its
   * growth nor its own progress lane covers them. The caller asks only for what can be lent at
   * once: a statement never waits here while it holds its buffers.
   */
  async borrowRequired(bytes: number, signal?: AbortSignal): Promise<Loan | null> {
    if (this.#isInactive() || this.extra.loaned > 0) return null;
    const loan = await this.extra.borrow(bytes, signal);
    if (this.#isInactive()) {
      loan.repay();
      return null;
    }
    this.#extraAllowedBytes += bytes;
    let repaid = false;
    return {
      bytes,
      repay: () => {
        if (repaid) return;
        repaid = true;
        this.#extraAllowedBytes -= bytes;
        loan.repay();
      },
    };
  }
  release(bytes: number): void {
    if (!Number.isSafeInteger(bytes) || bytes < 0)
      throw new RangeError("nonnegative byte count required");
    if (this.#closed) return;
    if (this.progress !== null || this.leased) {
      // The execution's whole minimum is immutable until this operator closes. Growth can
      // spill/release, but another execution cannot take its next step's fixed buffers.
      const returned = Math.min(bytes, this.extra.held - this.extra.allocated - this.extra.loaned);
      if (returned > 0) this.extra.release(returned);
      return;
    }
    const base = Math.min(bytes, this.#credit - this.#used);
    if (bytes > base) this.extra.release(bytes - base);
    if (base > 0) {
      this.#credit -= base;
      this.fixed.release(base);
    }
  }
  borrow(bytes: number, signal?: AbortSignal): Promise<Loan> {
    if (this.progress !== null) {
      if (this.#closed) return Promise.reject(new GrantClosedError(this.label));
      // The existing unused minimum already covers part of this bounded step. Only its
      // shortfall needs the separately admitted progress lane.
      const promised = Math.min(bytes, this.#unpromised()),
        additional = bytes - promised;
      this.#promised += promised;
      const broken = (): void => {
        if (!this.#closed) this.#promised -= promised;
      };
      return this.progress.borrow(additional, signal).then(
        (loan) => {
          if (this.#closed || signal?.aborted) {
            loan.repay();
            broken();
            signal?.throwIfAborted();
            throw new GrantClosedError(this.label);
          }
          // A local loan can be backed entirely by unused fixed credit. It must still be visible to
          // callers' repay guards.
          this.#loanExtra += additional;
          this.#loaned += bytes;
          let repaid = false;
          return {
            bytes,
            repay: () => {
              loan.repay();
              if (repaid || this.#closed) return;
              repaid = true;
              this.#loanExtra -= additional;
              this.#loaned -= bytes;
              this.#promised -= promised;
            },
          };
        },
        (error: unknown) => {
          broken();
          throw error;
        },
      );
    }
    return this.extra.borrow(bytes, signal);
  }
  onReclaimRequest(callback: (bytes: number) => unknown): void {
    this.#reclaim = callback;
    this.extra.onReclaimRequest(callback);
  }
  reclaim(bytes: number): unknown {
    if (!this.#closed) return this.#reclaim?.(bytes);
  }
  /** Retire a dedicated, quiescent phase account into the owner's idle pool.
   * Native transfers never take a live buffer or loan; the wrapper's ledger is
   * reduced before callbacks can run from a donation waking FIFO admission.
   */
  parkIdle(governor: MemoryGovernor, pool: Grant, progressGrant: Grant | null): void {
    if (
      this.#closed ||
      this.#closing ||
      !this.closeFixed ||
      this.allocated !== 0 ||
      this.loaned !== 0
    )
      throw new TypeError("Phase credit requires an open, dedicated, idle reservation");
    if (pool === this.fixed || pool === this.extra || pool === progressGrant)
      throw new TypeError("A phase must park into a separate shared idle account");
    if ((this.progress?.budget.owner ?? null) !== progressGrant)
      throw new TypeError("Wrong native progress account");
    this.#closing = true;
    const credit = this.#credit;
    this.#credit = 0;
    if (!governor.transferCredit(this.fixed, pool, credit)) {
      this.#credit = credit;
      this.#closing = false;
      throw new TypeError("Phase fixed credit is not native idle credit");
    }
    for (const native of [this.extra, progressGrant]) {
      if (native && !governor.transferCredit(native, pool, native.held))
        throw new TypeError("Phase progress/growth credit is not idle");
    }
    this.close();
  }
  /** Compiler buffers share this account with a native breaker. Keep their existing
   * charge alive until the recipe's last expression borrow ends; no new credit or loan. */
  holdClose(): () => void {
    if (this.#closed) throw new GrantClosedError(this.label);
    this.#closeHolds++;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.#closeHolds--;
      if (this.#closeHolds === 0 && this.#closeRequested) {
        this.#closeRequested = false;
        this.close();
      }
    };
  }
  close(): void {
    if (this.#closed) return;
    if (this.#closeHolds > 0) {
      this.#closeRequested = true;
      return;
    }
    if (this.bounded && this.allocated > 0) {
      // Dedicated terminal frames can retain dictionary readers after the producer ends.
      // Their source minimum remains charged until the last transfer releases its leases.
      this.#closing = true;
      return;
    }
    this.#closed = true;
    this.#reclaim = null;
    this.progress?.close();
    this.#loaned = 0;
    this.#loanExtra = 0;
    this.#promised = 0;
    if (this.leased) {
      if (this.extra.allocated > 0) this.extra.free(this.extra.allocated);
      const idle = this.extra.held - this.extra.loaned;
      if (idle > 0) this.extra.release(idle);
      if (this.#used > 0) this.fixed.free(this.#used);
      this.#used = 0;
      this.#credit = 0;
      this.onClosed?.();
      return;
    }
    this.extra.close();
    if (this.#used > 0) this.fixed.free(this.#used);
    const returned = this.#credit + (this.closeFixed ? 0 : (this.progress?.capacity ?? 0));
    if (returned > 0) this.fixed.release(returned);
    if (this.closeFixed) this.fixed.close();
    this.#used = 0;
    this.#credit = 0;
    this.onClosed?.();
  }
}
