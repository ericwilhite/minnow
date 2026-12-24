import type { ExtentSpace } from "../storage/extents.js";

/**
 * R10's idle publication predicate also runs while unrelated writers unwind. It counts only the
 * space a publication makes reusable. Space an open reader's pin holds would keep the predicate
 * true after every publication, and the idle database would publish again and again.
 */
export function idleGarbageOverBound(space: Pick<ExtentSpace, "stats">, floor: number): boolean {
  const stats = space.stats;
  return stats.awaitingPublishBytes > Math.max(floor, 0.05 * stats.dataBytes);
}
