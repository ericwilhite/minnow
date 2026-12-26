/**
 * Notices storage that stopped answering (and, for a page that closes, an owner worker that did): an operation the platform accepted and never ends, with
 * no event in between (WebKit can leave every IndexedDB transaction like that until the browser
 * restarts).
 *
 * Only silence counts, never how long an operation takes: each event of a pending operation starts
 * the count again. The count also covers only time in which this worker ran, on the monotonic
 * clock: a tick that comes late says the worker was paused (a frozen page, a sleeping laptop,
 * throttled timers, a long computation), and an event may then be waiting behind it.
 *
 * One timer per watch, and only while something is pending: an operation costs two calls.
 */
import { StorageUnresponsiveError } from "./storage-errors.js";

/** Fixed for users; tests shorten it (ms). */
export const silenceTiming = {
  /** How often a watch looks. A tick adds at most this much to the count. */
  tickMs: 1_000,
  /** A tick that comes this long after the last one starts the count again. */
  pauseMs: 5_000,
  /**
   * How long storage may be silent. A strict commit is one silent wait for the disk, which takes
   * seconds on a slow and busy one, so this is far above that; and it is short enough that a
   * person still waits for the answer.
   */
  silentMs: 30_000,
};

export class SilenceWatch {
  readonly #onSilent: (silentMs: number) => void;
  #pending = 0;
  /** An event came since the last tick. */
  #heard = false;
  #silentMs = 0;
  #tickedAt = 0;
  #timer: ReturnType<typeof setTimeout> | null = null;
  #stopped = false;

  /** `onSilent` is called at most once; the watch is over then. */
  constructor(onSilent: (silentMs: number) => void) {
    this.#onSilent = onSilent;
  }

  /** The platform got an operation. */
  start(): void {
    this.#pending++;
    this.#heard = true;
    if (this.#timer !== null || this.#stopped) return;
    this.#silentMs = 0;
    this.#tickedAt = performance.now();
    this.#arm();
  }

  /** An operation ended. */
  end(): void {
    this.#pending--;
    this.#heard = true;
  }

  /** A pending operation showed that it goes on. */
  readonly heard = (): void => {
    this.#heard = true;
  };

  stop(): void {
    this.#stopped = true;
    if (this.#timer !== null) clearTimeout(this.#timer);
    this.#timer = null;
  }

  #arm(): void {
    this.#timer = setTimeout(this.#tick, silenceTiming.tickMs);
  }

  readonly #tick = (): void => {
    this.#timer = null;
    if (this.#pending === 0) return;
    const now = performance.now();
    const passed = now - this.#tickedAt;
    this.#tickedAt = now;
    if (this.#heard || passed > silenceTiming.pauseMs) this.#silentMs = 0;
    else this.#silentMs += Math.min(passed, silenceTiming.tickMs);
    this.#heard = false;
    if (this.#silentMs < silenceTiming.silentMs) {
      this.#arm();
      return;
    }
    this.stop();
    this.#onSilent(this.#silentMs);
  };
}

/** `work`, one platform call without events of its own, or `StorageUnresponsiveError`. */
export function answered<T>(work: Promise<T>, effect: "none" | "unknown"): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const watch = new SilenceWatch((silentMs) => {
      reject(new StorageUnresponsiveError(silentMs, effect));
    });
    watch.start();
    work.then(resolve, reject).finally(() => {
      watch.stop();
    });
  });
}
