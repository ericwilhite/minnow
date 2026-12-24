/**
 * How an owner and its clients wait out full storage (ms). Fixed for users; tests shorten it.
 * Apart, so that the page's bundle can read it without the engine.
 */
export const fullStorageTiming = {
  /** From the refusal to the first question whether there is room again. */
  probeMs: 1_000,
  /** Each refused question doubles the wait to the next, up to this. */
  probeMaxMs: 4_000,
  /**
   * The least time between two owner starts: an owner that has served this long may be replaced
   * by one that can write, and a start that storage refused is tried again after this. Without
   * it a disk that is full again at once would have owners start and stop in a loop.
   */
  restartMs: 5_000,
};
