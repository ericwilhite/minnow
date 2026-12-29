/**
 * Progress belongs to one admitted operator; it never queues behind another execution. Two steps of
 * one operator may be out at once (a window writes a row while the sort under it holds the merge
 * step that made the row): the capacity is held already, so a second loan waits for nothing.
 */
import { GrantClosedError, MemoryAdmissionError, type Loan, type Grant } from "./governor.js";
import { MinimumBudget } from "./working-set.js";

type ByteBudget = Pick<Grant, "allocate" | "free">;

export class StepLoans {
  readonly budget: MinimumBudget;
  /** The loans that are out, and their bytes. */
  #out = 0;
  #lent = 0;
  #closed = false;
  constructor(
    owner: ByteBudget,
    readonly capacity: number,
    readonly label: string,
  ) {
    this.budget = new MinimumBudget(owner, capacity);
  }
  /** The most a loan taken now could be. */
  get available(): number {
    return this.capacity - this.#lent;
  }
  async borrow(bytes: number, signal?: AbortSignal): Promise<Loan> {
    signal?.throwIfAborted();
    if (this.#closed) throw new GrantClosedError(this.label);
    if (this.#out > 0 && bytes > this.available)
      throw new MemoryAdmissionError(
        this.label,
        bytes,
        this.available,
        "must repay its step loan before borrowing",
      );
    if (bytes > this.capacity) throw new MemoryAdmissionError(this.label, bytes, this.capacity);
    this.#out++;
    this.#lent += bytes;
    let repaid = false;
    return {
      bytes,
      repay: () => {
        if (repaid || this.#closed) return;
        if (this.budget.allocated > this.#lent - bytes)
          throw new RangeError(`${this.label} must free its step loan before repaying`);
        repaid = true;
        this.#out--;
        this.#lent -= bytes;
      },
    };
  }
  close(): void {
    if (this.#closed) return;
    if (this.budget.allocated > 0) this.budget.free(this.budget.allocated);
    this.#closed = true;
    this.#out = 0;
    this.#lent = 0;
  }
}
