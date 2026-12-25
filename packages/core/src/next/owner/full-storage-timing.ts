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
   * The least time between two owner starts: an owner that has served this long may be replaced
   * by one that can write, and a start that storage refused is tried again after this. Without
   * it a disk that is full again at once would have owners start and stop in a loop.
   */
  restartMs: 5_000,
  /** Refused starts double the wait to the next, up to this, while only live queries wait. */
  restartMaxMs: 60_000,
};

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
