/**
 * The budget one replay read attempt charges (write/engine.ts `#replayRead`): the write path's row
 * account, capped at what the attempt was admitted. A read past its admission is refused here, as
 * the account itself refuses one past its credit, so an attempt never allocates more than its
 * replay step was charged, and a denied attempt is known to need more than it had (#70 round 7:
 * an attempt drew on all of the account's free credit, so what it was admitted said nothing of
 * what it needed).
 */
import type { Grant } from "../memory/governor.js";
import type { ByteBudget } from "../storage/extents.js";

/** The attempt a replay read attempt repeats, and why: it was denied past its admission, or its
 * own admission was refused (the retry is cut to what fits). */
export interface ReplayRetry {
  readonly attempt: ReplayReadBudget;
  readonly after: "denied" | "admission";
}

export class ReplayReadBudget implements ByteBudget {
  /** Test observation only: each attempt's budget as it is made. Production never sets it. */
  static observe: ((budget: ReplayReadBudget) => void) | null = null;
  /** The account's allocations (and loans) when the attempt began. */
  readonly #start: number;
  /** The first allocation this budget refused (0 while none was). */
  readonly #refused: number[] = [];
  /** The request that failed the attempt, as `#replayRead` found it (0: none did). A refusal the
   * reader tolerates (an optional view it decodes without) is not one (#70 round 8). */
  fatal = 0;
  /** Whether this budget refused a request of `bytes`: the error that failed the attempt is a
   * refusal of its own, not another budget's. */
  refusedRequest(bytes: number): boolean {
    return this.#refused.includes(bytes);
  }
  /** The most the attempt held at once. */
  peak = 0;
  constructor(
    readonly grant: Grant,
    /** Bytes the attempt was admitted. */
    readonly limit: number,
    /** The attempt this one repeats (`ReplayRetry`); null for a read's first attempt. */
    readonly retries: ReplayRetry | null = null,
  ) {
    this.#start = grant.allocated + grant.loaned;
    ReplayReadBudget.observe?.(this);
  }

  ordinarySource(): ByteBudget {
    return this.grant;
  }

  /** What the attempt holds now, beyond what the account held when it began. */
  get used(): number {
    return this.grant.allocated + this.grant.loaned - this.#start;
  }

  allocate(bytes: number): boolean {
    if (this.used + bytes > this.limit || !this.grant.allocate(bytes)) {
      this.#refused.push(bytes);
      return false;
    }
    this.peak = Math.max(this.peak, this.used);
    return true;
  }

  free(bytes: number): void {
    this.grant.free(bytes);
  }
}
