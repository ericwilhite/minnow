/**
 * A simulated disk with a byte quota: the refusal model under the full-storage suites.
 *
 * - **Charge.** A file is charged for the highest byte ever written to it (as Chromium charges
 *   OPFS), so writing over old bytes, truncating and flushing need no space.
 * - **Freeing.** A write marked `frees` (an IndexedDB transaction of deletes) always fits.
 * - **Refusal.** A write that would exceed the quota fails. With `tear`, the bytes that still fit
 *   land first, as a refused write is allowed to leave them; otherwise nothing does.
 * - **Planned.** `refuseAt` makes the n-th growing write (from 0) meet a full disk: from then on
 *   `quota` is what is used, until a test raises it again (`free`).
 * - **Killed before a flush.** `onFlush` may end the process there: what was written stays, not
 *   stored, until another process flushes it or the power goes.
 */
import { SimDisk, SimulatedCrash, type SimDiskOptions } from "./sim-disk.js";

type State = Parameters<SimDisk["step"]>[0];
type Operation = Parameters<SimDisk["step"]>[1];

export interface QuotaDiskOptions extends SimDiskOptions {
  readonly refuseAt?: number;
  readonly tear?: boolean;
  /** The platform's refusal; a named `DOMException` by default. */
  readonly refusal?: () => Error;
}

export class QuotaDisk extends SimDisk {
  quota = Infinity;
  used = 0;
  /** Growing writes tried so far. */
  growths = 0;
  /**
   * The most a file could have grown at any moment since the last refusal: also into bytes it was
   * charged for before it was cut shorter, so a full disk can have room without `free`.
   */
  roomiest = 0;
  /** The files whose writes were refused, in order. */
  readonly refused: string[] = [];
  /** Called before each growing write is charged: it may fill the disk, so that this one fails. */
  onGrow: (() => void) | null = null;
  /** Called at each refusal, before the write fails. */
  onRefuse: ((file: string) => void) | null = null;
  /** Called before each flush: true kills the process that asked for it. */
  onFlush: ((file: string) => boolean) | null = null;
  readonly #plan: QuotaDiskOptions;
  #planned = true;
  readonly #charged = new Map<State, number>();

  constructor(options: QuotaDiskOptions = {}) {
    super(options);
    this.#plan = options;
  }

  /** Space is freed elsewhere in the origin; a refusal still planned no longer happens. */
  free(): void {
    this.#planned = false;
    this.quota = Infinity;
  }

  /** The disk has `bytes` left from now on. */
  fill(bytes = 0): void {
    this.quota = this.used + bytes;
  }

  #name(state: State): string {
    return [...this.files].find(([, file]) => file === state)?.[0] ?? "?";
  }

  override step(state: State, operation: Operation): void {
    if (operation === null && this.onFlush?.(this.#name(state)) === true) {
      this.onFlush = null;
      this.kill();
      throw new SimulatedCrash();
    }
    if (operation?.kind === "write") {
      const charged = this.#charged.get(state) ?? 0;
      const end = operation.at + operation.bytes.length;
      if (end > charged && this.frees) {
        this.quota += end - charged; // What is left for others stays the same.
        this.used += end - charged;
        this.#charged.set(state, end);
      } else if (end > charged) {
        if (this.growths++ === this.#plan.refuseAt && this.#planned) this.fill();
        this.onGrow?.();
        const room = this.quota - this.used;
        if (end - charged > room) {
          const name = this.#name(state);
          const landed = charged + room - operation.at;
          if (this.#plan.tear === true && landed > 0) {
            super.step(state, { ...operation, bytes: operation.bytes.slice(0, landed) });
            this.#charged.set(state, charged + room);
            this.used += room;
          }
          this.refused.push(name);
          this.roomiest = 0;
          this.onRefuse?.(name);
          throw (
            this.#plan.refusal?.() ??
            new DOMException("The quota has been exceeded.", "QuotaExceededError")
          );
        }
        this.used += end - charged;
        this.#charged.set(state, end);
      }
    }
    super.step(state, operation);
    const slack = (this.#charged.get(state) ?? 0) - state.current.length;
    this.roomiest = Math.max(this.roomiest, this.quota - this.used + slack);
  }
}
