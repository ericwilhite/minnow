/** Progress belongs to one admitted operator; it never queues behind another execution. */
import { GrantClosedError, MemoryAdmissionError, type Loan, type Grant } from "./governor.js";
import { MinimumBudget } from "./working-set.js";

type ByteBudget = Pick<Grant, "allocate" | "free">;

export class StepLoans {
  readonly budget: MinimumBudget;
  #active = false;
  #closed = false;
  /** Bytes of the active loan, extensions included. */
  #lent = 0;
  constructor(
    owner: ByteBudget,
    readonly capacity: number,
    readonly label: string,
  ) {
    this.budget = new MinimumBudget(owner, capacity);
  }
  async borrow(bytes: number, signal?: AbortSignal): Promise<Loan> {
    signal?.throwIfAborted();
    if (this.#closed) throw new GrantClosedError(this.label);
    if (this.#active)
      throw new RangeError(`${this.label} must repay its step loan before borrowing`);
    if (bytes > this.capacity) throw new MemoryAdmissionError(this.label, bytes, this.capacity);
    this.#active = true;
    this.#lent = bytes;
    let repaid = false;
    return {
      bytes,
      repay: () => {
        if (repaid || this.#closed) return;
        if (this.budget.allocated !== 0)
          throw new RangeError(`${this.label} must free its step loan before repaying`);
        repaid = true;
        this.#active = false;
        this.#lent = 0;
      },
    };
  }

  /**
   * Grows the active loan by `bytes` within this lane's capacity: the step it pays for found
   * more to hold. Never waits; false when no loan is active or the capacity would be passed.
   */
  extend(bytes: number): boolean {
    if (!Number.isSafeInteger(bytes) || bytes <= 0)
      throw new RangeError("positive byte count required");
    if (this.#closed || !this.#active || this.#lent + bytes > this.capacity) return false;
    this.#lent += bytes;
    return true;
  }
  close(): void {
    if (this.#closed) return;
    if (this.budget.allocated > 0) this.budget.free(this.budget.allocated);
    this.#closed = true;
    this.#active = false;
    this.#lent = 0;
  }
}
