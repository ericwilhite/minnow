// @ts-check
/**
 * Splits test files into parts that take about the same time, for the parallel CI runners.
 *
 * Both runners shard whole files: Vitest by a hash of the path into equal counts, Playwright by
 * equal counts in file order. A handful of files here take minutes and most take milliseconds, so
 * equal counts gave one runner more than twice another's work. These parts are chosen by measured
 * duration instead (longest first, each to the part with the least work so far).
 *
 * The weights only steer the split. A missing, stale, or wrong weight makes a part slower; it can
 * never drop a file or run one twice, because every part computes the same deterministic
 * assignment from the same file list and keeps only its own share.
 */

/**
 * Assigns every key to one of `count` parts and returns, for each input position, its zero-based
 * part. `reserved[p]` is work part `p` already has (an extra suite it also runs). Deterministic for
 * a given set of distinct keys and weights, whatever order they arrive in.
 *
 * `apart` keeps contention away from long, CPU-bound keys. Marked keys are placed first, greedily:
 * each joins the least loaded part already holding one while that stays within an even share, and
 * otherwise opens another part. When some unmarked key is `unsafe` and there are two parts or
 * more, one part is kept free of marked keys, and every unsafe key goes to a part without one.
 * The packing is greedy, so marked keys may fill more parts than an optimal packing would.
 *
 * @param {readonly string[]} keys
 * @param {readonly number[]} weights
 * @param {number} count
 * @param {readonly number[]} [reserved]
 * @param {{ readonly marked: readonly boolean[]; readonly unsafe: readonly boolean[] }} [apart]
 * @returns {number[]}
 */
export function assignParts(keys, weights, count, reserved = [], apart) {
  if (!Number.isInteger(count) || count < 1)
    throw new RangeError(`bad part count ${String(count)}`);
  if (new Set(keys).size !== keys.length) throw new Error("part keys must be distinct");
  const order = keys
    .map((key, index) => ({ key, index, weight: weights[index] ?? 0 }))
    // Marked keys first, so none can land beside a heavy key placed before it.
    .sort(
      (a, b) =>
        Number(apart?.marked[b.index] === true) - Number(apart?.marked[a.index] === true) ||
        b.weight - a.weight ||
        (a.key < b.key ? -1 : a.key > b.key ? 1 : 0),
    );
  const load = Array.from({ length: count }, (_, p) => reserved[p] ?? 0);
  const share = (weights.reduce((a, b) => a + b, 0) + load.reduce((a, b) => a + b, 0)) / count;
  const holdsMarked = new Array(count).fill(false);
  const isUnsafe = (/** @type {number} */ i) =>
    apart !== undefined && apart.marked[i] !== true && apart.unsafe[i] === true;
  // Marked keys may open parts until only the clean part that unsafe keys need is left.
  const markedLimit = count > 1 && keys.some((_, i) => isUnsafe(i)) ? count - 1 : count;
  let markedParts = 0;
  /** @type {number[]} */
  const part = new Array(keys.length).fill(0);
  for (const item of order) {
    const marked = apart?.marked[item.index] === true;
    /** The least loaded part `allowed` accepts, or -1. */
    const choose = (/** @type {(p: number) => boolean} */ allowed) => {
      let best = -1;
      let least = Infinity;
      load.forEach((sum, p) => {
        if (allowed(p) && sum < least) [best, least] = [p, sum];
      });
      return best;
    };
    let best = -1;
    if (marked) {
      best = choose((p) => holdsMarked[p] && (load[p] ?? 0) + item.weight <= share);
      if (best < 0 && markedParts < markedLimit) best = choose((p) => !holdsMarked[p]);
      if (best < 0) best = choose((p) => holdsMarked[p]);
    } else if (isUnsafe(item.index)) best = choose((p) => !holdsMarked[p]);
    if (best < 0) best = choose(() => true);
    part[item.index] = best;
    load[best] = (load[best] ?? 0) + item.weight;
    if (marked && !holdsMarked[best]) {
      holdsMarked[best] = true;
      markedParts++;
    }
  }
  return part;
}

/**
 * The weight for a file a table has not measured yet: the median of the ones it has.
 *
 * @param {Readonly<Record<string, number>>} profile
 * @returns {number}
 */
export function defaultWeight(profile) {
  const known = Object.values(profile).sort((a, b) => a - b);
  return known[Math.floor(known.length / 2)] ?? 1;
}

/**
 * Parses a one-based `index/count` part (`"2/4"`), or returns null for an unset value.
 *
 * @param {string | undefined} value
 * @returns {{ index: number; count: number } | null}
 */
export function parsePart(value) {
  if (value === undefined || value.trim() === "") return null;
  const match = /^(\d+)\/(\d+)$/u.exec(value.trim());
  const index = Number(match?.[1]),
    count = Number(match?.[2]);
  if (!match || count < 1 || index < 1 || index > count)
    throw new Error(`expected a part like 2/4, got ${JSON.stringify(value)}`);
  return { index, count };
}

/**
 * Each file's peak for judging timeout headroom: its longest time in any of `runs` that tested the
 * file as it is now. A run's `stale` files changed since its commit, so its times for them are
 * evidence about other code and count for nothing. A file no run measured gets no peak.
 *
 * @param {ReadonlyArray<{ readonly measured: Readonly<Record<string, number>>; readonly stale: ReadonlySet<string> }>} runs
 * @returns {Record<string, number>}
 */
export function measuredPeaks(runs) {
  /** @type {Record<string, number>} */
  const peaks = {};
  for (const { measured, stale } of runs)
    for (const [file, ms] of Object.entries(measured))
      if (!stale.has(file)) peaks[file] = Math.max(peaks[file] ?? 0, ms);
  return peaks;
}
