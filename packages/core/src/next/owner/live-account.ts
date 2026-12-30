/** What the live stores of one client keep together, and the deliveries that wait for room in it. */
import type { ProtocolClient } from "./client.js";

interface Waiting {
  /** The next attempt can only work once this much is free of `limit`. */
  readonly bytes: () => number;
  readonly limit: number;
  /**
   * What waits: an `update` of a result already shown goes first. A `first` result is held only
   * while another delivery is at work, which may leave room. `unheld`: that one was given back.
   */
  readonly kind: "update" | "first" | "unheld";
  /** `room`: whether there is room now; otherwise a first result is not to be held any longer. */
  readonly wake: (room: boolean) => void;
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
  /** Deliveries at work: those that do not wait for room. */
  #working = 0;
  get working(): number {
    return this.#working;
  }
  /** A delivery is at work until `ended`. */
  started(): void {
    this.#working++;
  }
  ended(): void {
    this.#working--;
    this.wake();
  }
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
  /**
   * Resolves once `bytes` of `limit` are free, or when `signal` aborts. With false: a first result
   * has no room and nothing at work will make any.
   */
  room(
    bytes: () => number,
    limit: number,
    kind: Waiting["kind"],
    signal: AbortSignal,
  ): Promise<boolean> {
    return new Promise((resolve) => {
      const wake = (room: boolean) => {
        this.#waiting.delete(waiting);
        signal.removeEventListener("abort", stop);
        resolve(room);
      };
      const stop = () => wake(true);
      const waiting: Waiting = { bytes, limit, kind, wake };
      if (signal.aborted) return resolve(true);
      signal.addEventListener("abort", stop, { once: true });
      this.#waiting.add(waiting);
      this.wake();
    });
  }
  /**
   * Lets one waiting delivery try again: the oldest that has room, updates first. It calls this
   * again when it is done, so deliveries never take the room from each other. Of the first results
   * that were given back, as many are asked for again as there is room for.
   */
  wake(): void {
    if (this.#waking || this.#waiting.size === 0) return;
    this.#waking = true;
    queueMicrotask(() => {
      this.#waking = false;
      let next: Waiting | null,
        asked = 0;
      do {
        next = null;
        for (const waiting of this.#waiting)
          if (
            this.used + asked + waiting.bytes() <= waiting.limit &&
            (next === null || (next.kind !== "update" && waiting.kind === "update"))
          )
            next = waiting;
        next?.wake(true);
        asked += next?.bytes() ?? 0;
      } while (next?.kind === "unheld");
      if (asked === 0 && this.#working === 0)
        for (const waiting of [...this.#waiting]) if (waiting.kind === "first") waiting.wake(false);
    });
  }
}
