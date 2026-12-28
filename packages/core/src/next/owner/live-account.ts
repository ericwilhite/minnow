/** What the live stores of one client keep together, and the deliveries that wait for room in it. */
import type { ProtocolClient } from "./client.js";

interface Waiting {
  /** The next attempt can only work once `used` is this low. */
  readonly below: number;
  /** A first result waits behind the updates of results already shown. */
  readonly first: boolean;
  readonly wake: () => void;
}
const accounts = new WeakMap<ProtocolClient, LiveAccount>();

export class LiveAccount {
  static of(client: ProtocolClient): LiveAccount {
    let account = accounts.get(client);
    if (account === undefined) accounts.set(client, (account = new LiveAccount()));
    return account;
  }
  static usedBytes(client: ProtocolClient): number {
    return accounts.get(client)?.used ?? 0;
  }
  used = 0;
  readonly #waiting = new Set<Waiting>();
  /** What each shown result will need for its next delivery, at least. */
  readonly #updates = new Map<object, number>();
  #headroom: number | null = 0;
  #waking = false;
  free(bytes: number): void {
    this.used = Math.max(0, this.used - bytes);
    this.wake();
  }
  /** The most that the next delivery of one of the shown results needs beside it. */
  get headroom(): number {
    if (this.#headroom === null) {
      this.#headroom = 0;
      for (const bytes of this.#updates.values()) this.#headroom = Math.max(this.#headroom, bytes);
    }
    return this.#headroom;
  }
  /** `bytes`: null once `store` shows nothing any more. */
  updates(store: object, bytes: number | null): void {
    const before = this.#updates.get(store) ?? 0;
    if (bytes === null) this.#updates.delete(store);
    else this.#updates.set(store, bytes);
    if (this.#headroom === null) return;
    if ((bytes ?? 0) >= this.#headroom) this.#headroom = bytes ?? 0;
    else if (before === this.#headroom) this.#headroom = null;
  }
  /** Resolves once no more than `below` bytes are used, or when `signal` aborts. */
  room(below: number, first: boolean, signal: AbortSignal): Promise<void> {
    return new Promise((resolve) => {
      const wake = () => {
        this.#waiting.delete(waiting);
        signal.removeEventListener("abort", wake);
        resolve();
      };
      const waiting: Waiting = { below, first, wake };
      if (signal.aborted) return resolve();
      signal.addEventListener("abort", wake, { once: true });
      this.#waiting.add(waiting);
      this.wake();
    });
  }
  /**
   * Lets one waiting delivery try again: the oldest that has room, updates first. It calls this
   * again when it is done, so deliveries never take the room from each other.
   */
  wake(): void {
    if (this.#waking || this.#waiting.size === 0) return;
    this.#waking = true;
    queueMicrotask(() => {
      this.#waking = false;
      let next: Waiting | null = null;
      for (const waiting of this.#waiting)
        if (this.used <= waiting.below && (next === null || (next.first && !waiting.first)))
          next = waiting;
      next?.wake();
    });
  }
}
