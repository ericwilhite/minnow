/** Snapshot-owned descriptors, in monotonic generation order. No per-generation Maps or
 * capacity growth. The descriptor and label are admitted before allocation and kept charged
 * through release, including a release after the space closes.
 */
import { ReadDeniedError, type ByteBudget, type CacheMemory } from "./extents.js";

export interface RootPin {
  /** The root generation this pin holds (memory only, starts at 0 on each open). */
  readonly generation: number;
  /** Diagnostic label (backpressure reports the oldest pin by it). */
  readonly label: string;
  readonly released: boolean;
  /** Bytes the pin charges while held, when its registry charges pins. */
  readonly bytes?: number;
  /** Idempotent. */
  release(): void;
}
export const PIN_HEADER_BYTES = 320;
/** What a pin with this label charges (`RootPins.pin`). */
export function pinBytes(label: string): number {
  return PIN_HEADER_BYTES + 2 * label.length;
}
interface Credit {
  free(bytes: number): void;
}
class Pin implements RootPin {
  previous: Pin | null = null;
  next: Pin | null = null;
  #owner: RootPins | null;
  constructor(
    owner: RootPins,
    readonly generation: number,
    readonly label: string,
    readonly since: number,
    readonly bytes: number,
    private credit: Credit | null,
  ) {
    this.#owner = owner;
  }
  get released(): boolean {
    return this.#owner === null;
  }
  release(): void {
    const owner = this.#owner;
    if (owner === null) return;
    this.#owner = null;
    owner.remove(this);
    const credit = this.credit;
    this.credit = null;
    credit?.free(this.bytes);
    owner.changed();
  }
}
export class RootPins {
  #head: Pin | null = null;
  #tail: Pin | null = null;
  #count = 0;
  #generation = 0;
  #closed = false;
  #cacheBytes = 0;
  #held: number | null = null;
  constructor(
    readonly memory: CacheMemory,
    changed: () => void,
    readonly now: () => number = Date.now,
  ) {
    this.#changed = changed;
  }
  #changed: (() => void) | null;
  changed(): void {
    this.#changed?.();
  }
  get generation(): number {
    return this.#generation;
  }
  get pinCount(): number {
    return this.#count;
  }
  /** The oldest generation that a pin or `hold` keeps. */
  get oldestPinned(): number | null {
    const pinned = this.#head?.generation ?? null;
    if (this.#held === null) return pinned;
    return pinned === null ? this.#held : Math.min(pinned, this.#held);
  }
  get oldestPin(): { label: string; ageMs: number } | null {
    const head = this.#head;
    return head === null ? null : { label: head.label, ageMs: this.now() - head.since };
  }
  /** Space-owned fallback only; caller-budget pins remain charged to that snapshot owner. */
  get bytes(): number {
    return this.#cacheBytes;
  }
  advance(): number {
    return ++this.#generation;
  }
  pin(label = "pin", budget?: ByteBudget): RootPin {
    if (this.#closed) throw new TypeError("Root pins closed");
    const bytes = pinBytes(label);
    let credit: Credit;
    if (budget === undefined) {
      if (!this.memory.charge(bytes)) throw new ReadDeniedError(bytes);
      this.#cacheBytes += bytes;
      credit = {
        free: (count) => {
          this.#cacheBytes -= count;
          this.memory.release(count);
          if (this.#closed && this.#cacheBytes === 0) this.memory.unregister?.();
        },
      };
    } else {
      if (!budget.allocate(bytes)) throw new ReadDeniedError(bytes);
      credit = budget;
    }
    const pin = new Pin(this, this.#generation, label, this.now(), bytes, credit);
    pin.previous = this.#tail;
    if (this.#tail === null) this.#head = pin;
    else this.#tail.next = pin;
    this.#tail = pin;
    this.#count++;
    return pin;
  }
  /**
   * Keeps `generation` until the returned call, for the space's audit: one at a time, so it takes
   * no memory and cannot be refused. Unlike a pin's, its generation may be before the current one.
   */
  hold(generation: number): () => void {
    if (this.#held !== null) throw new TypeError("A generation is held already");
    this.#held = generation;
    return () => {
      this.#held = null;
      this.changed();
    };
  }
  remove(pin: Pin): void {
    if (pin.previous === null) this.#head = pin.next;
    else pin.previous.next = pin.next;
    if (pin.next === null) this.#tail = pin.previous;
    else pin.next.previous = pin.previous;
    pin.previous = null;
    pin.next = null;
    this.#count--;
  }
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#changed = null; // late pins must not retain the closed space or its backend
    if (this.#cacheBytes === 0) this.memory.unregister?.();
  }
}
