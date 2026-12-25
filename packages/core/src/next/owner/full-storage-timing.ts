/**
 * How an owner and its clients wait out full storage (ms). Fixed for users; tests shorten it.
 * Apart, so that the page's bundle can read it without the engine.
 */
export const fullStorageTiming = {
  /** From the refusal to the first question whether there is room again. */
  probeMs: 1_000,
  /** Each refused question doubles the wait to the next: up to this while someone tries to write, */
  probeMaxMs: 4_000,
  /** and up to this while nobody does. */
  probeIdleMaxMs: 60_000,
  /**
   * A question may write megabytes before it is refused (IndexedDB takes what fits). The wait to
   * the next is at least long enough to keep the average below this many bytes per ms: 256 KiB/s
   * while someone tries to write, 16 KiB/s while nobody does.
   */
  probeBytesPerMs: 256,
  probeIdleBytesPerMs: 16,
  /**
   * The least time between two owner starts for a disk that is full: an owner that has served this
   * long may be replaced by one that can write, and a tab tries a start that storage refused again
   * after this. Also the longest wait of `RestartPace`, which replaces owners that failed.
   */
  restartMs: 5_000,
  /** Refused starts double the wait to the next, up to this, while only live queries wait. */
  restartMaxMs: 60_000,
};

/**
 * How long each owner that one client starts lasts at least, before another replaces it because
 * storage failed: the first ones make room at once, then each start in a row doubles the time, from
 * 1 ms up to `restartMs`. So the next query after a failure works, and storage that goes on failing
 * does not have owners start and stop in a loop. A long enough rest starts over.
 */
export class RestartPace {
  #startedAt = Number.NEGATIVE_INFINITY;
  #leastMs = 0;

  /** An owner starts now, or a start is tried. */
  started(): void {
    const { restartMs } = fullStorageTiming;
    const now = performance.now();
    const rested = now - this.#startedAt > 2 * restartMs;
    this.#leastMs = rested ? 0 : Math.min(restartMs, Math.max(1, 2 * this.#leastMs));
    this.#startedAt = now;
  }

  /** How long the owner started last lasts at least (ms). */
  get leastMs(): number {
    return this.#leastMs;
  }

  /** When the next may start (`performance.now()`). */
  get due(): number {
    return this.#startedAt + this.#leastMs;
  }

  /** Whether the wait has grown to its limit: storage failed again and again. */
  get slowest(): boolean {
    return this.#leastMs >= fullStorageTiming.restartMs;
  }
}

/**
 * Runs `then` once `performance.now()` has reached `due`, never sooner: a timer counts whole
 * milliseconds from when its loop turn began, so it can fire a little early. `keep` gets each timer
 * that waits for it, to clear.
 */
export function notBefore(
  due: number,
  keep: (timer: ReturnType<typeof setTimeout>) => void,
  then: () => void,
): void {
  const wait = () => {
    keep(
      setTimeout(
        () => {
          if (performance.now() < due) wait();
          else then();
        },
        Math.max(0, due - performance.now()),
      ),
    );
  };
  wait();
}
