/**
 * Seed control for the generative suites.
 *
 * The differential harnesses generate their corpora from a seeded RNG. With the seed hard-coded,
 * every run asks exactly the same thousand questions forever: that is a fine regression net and a
 * useless bug finder, because the frontier never moves. With the seed free, a run finds new
 * shapes but stops being reproducible, which is worse.
 *
 * The way out is the one Turso's simulator and SQLite's fuzzers both take. A committed run is
 * deterministic — the checked-in seeds, plus every seed that has ever failed. A soak run varies
 * the seed and prints the one that broke, and that seed is then committed to
 * `regression-seeds.json`, where it joins the deterministic set permanently. The explored space
 * only ever grows, and it grows by exactly the amount the soak discovered.
 *
 * Every seeded suite asks `seedsFor` for its list and runs each seed as its own test case, so
 * a recorded seed is executed on every commit rather than merely listed. A suite that builds one
 * corpus per run loops the same way; there is deliberately no single-seed helper, because the
 * first element of a list that starts with the default is never the regression.
 *
 * Set `MINNOW_SEED` to replay one specific seed:
 *
 *     MINNOW_SEED=123456 pnpm exec vitest run packages/core/src/testing/interaction-simulator.test.ts
 */
import regressions from "../../regression-seeds.json" with { type: "json" };

const registry = regressions as { readonly suites: Record<string, readonly number[]> };

/**
 * The seeded RNG every generative suite draws from. One implementation, so a seed recorded by one
 * suite replays the same stream anywhere. Published modules cannot import this file — it is
 * excluded from the tarball — so `testing/simulator.ts` carries its own stream-identical copy.
 */
export function mulberry32(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let mixed = state;
    mixed = Math.imul(mixed ^ (mixed >>> 15), mixed | 1);
    mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), mixed | 61);
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4294967296;
  };
}

/** Reads `MINNOW_SEED`, if this process was given one. Non-numeric values are a mistake, not a hint. */
function overrideSeed(): number | undefined {
  const raw = process.env.MINNOW_SEED;
  if (raw === undefined || raw.trim() === "") return undefined;
  const seed = Number(raw);
  if (!Number.isFinite(seed)) throw new Error(`MINNOW_SEED must be a number, got: ${raw}`);
  return Math.trunc(seed);
}

/**
 * The seeds a suite runs. `MINNOW_SEED` replaces the set entirely, so a soak failure replays on
 * its own without the rest of the corpus obscuring it. Otherwise the suite runs its own defaults
 * plus every regression seed recorded for it, de-duplicated and in a stable order.
 */
export function seedsFor(suite: string, defaults: readonly number[]): number[] {
  const override = overrideSeed();
  if (override !== undefined) return [override];
  return committedSeeds(suite, defaults);
}

/**
 * The seeds a suite runs without `MINNOW_SEED`, whatever this process was given. A campaign that
 * splits its seeds across files by their place in this list uses it to replay a committed seed
 * in the same files that ran it.
 */
export function committedSeeds(suite: string, defaults: readonly number[]): number[] {
  return [...new Set([...defaults, ...(registry.suites[suite] ?? [])])];
}

/**
 * Options for a seeded fast-check property that also carries pinned `examples`:
 * - On the first seed of `seeds`, runs every pinned example once plus `randomRuns` drawn from
 *   `seed` (`numRuns: examples.length + randomRuns`), so examples never displace or drop random
 *   draws.
 * - On later seeds of the same campaign, omits `examples` and draws `randomRuns` from `seed`
 *   (fast-check draws the identical random stream with or without `examples`).
 */
export function seededExamples<T>(
  seed: number,
  seeds: readonly number[],
  randomRuns: number,
  examples: readonly T[],
): { readonly seed: number; readonly numRuns: number; readonly examples?: T[] } {
  if (!Number.isInteger(randomRuns) || randomRuns < 1) {
    throw new RangeError(`randomRuns must be a positive integer, got ${String(randomRuns)}`);
  }
  if (seed === seeds[0]) {
    return {
      seed,
      numRuns: examples.length + randomRuns,
      examples: [...examples],
    };
  }
  return { seed, numRuns: randomRuns };
}
