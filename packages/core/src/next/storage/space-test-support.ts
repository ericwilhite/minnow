/**
 * Shared helpers for the extent space suites: a JSON root that lists blobs or extents, its
 * `reachable` walk, counting budgets and cache memory, and opening a space over a backend.
 * Test support only; nothing in the engine imports it.
 */
import { pauseIfDue, type TaskWork } from "../task.js";
import {
  DATA_ALIGN,
  StoreCorruptionError,
  type StorageBackend,
  type StoreSession,
} from "./contract.js";
import type {
  BlobRef,
  ByteBudget,
  CacheMemory,
  EvictableCacheLike,
  ExtentRef,
  ExtentSpace,
  ReachableExtents,
} from "./extents.js";
import { openPairs, type ExtentPairs } from "./metadata-extents.js";
import type { MetadataJournal } from "./metadata-journal.js";
import { pairPhase, type MetadataWork } from "./metadata-work.js";
import { openExtentSpace } from "./space.js";

/** `items[index]`, which must exist. */
export function at<T>(items: readonly T[], index: number): T {
  const item = items[index];
  if (item === undefined) throw new RangeError(`No item at ${String(index)}`);
  return item;
}

/**
 * The first offset where `actual` and `expected` differ (the shorter length when one is a prefix
 * of the other), or -1 when they are equal. Four bytes a step where both views are aligned: a
 * deep `toEqual` walks byte arrays element by element, which cost the extent-space interleaving
 * test 14 s, and under coverage every loop iteration is counted.
 */
export function firstDifference(actual: Uint8Array, expected: Uint8Array): number {
  const length = Math.min(actual.length, expected.length);
  let index = 0;
  if (actual.byteOffset % 4 === 0 && expected.byteOffset % 4 === 0) {
    const words = length >>> 2;
    const a = new Int32Array(actual.buffer, actual.byteOffset, words);
    const b = new Int32Array(expected.buffer, expected.byteOffset, words);
    let word = 0;
    while (word < words && a[word] === b[word]) word += 1;
    index = word << 2;
  }
  while (index < length && actual[index] === expected[index]) index += 1;
  return index === length && actual.length === expected.length ? -1 : index;
}

export function sameBytes(left: Uint8Array | undefined, right: Uint8Array | undefined): boolean {
  return left !== undefined && right !== undefined && firstDifference(left, right) === -1;
}

/**
 * Asserts that `actual` holds exactly `expected`, naming the first differing offset on failure.
 * Throws a plain Error (this module is also loaded by the browser worker, without vitest).
 */
export function expectBytes(
  actual: Uint8Array | null | undefined,
  expected: Uint8Array,
  label = "bytes",
): void {
  if (actual === undefined || actual === null)
    throw new Error(`${label}: expected ${String(expected.length)} bytes, got ${String(actual)}`);
  const at = firstDifference(actual, expected);
  if (at === -1) return;
  throw new Error(
    `${label}: ${String(actual.length)} bytes against ${String(expected.length)} expected; first difference at offset ${String(at)} (${String(actual[at])} vs ${String(expected[at])})`,
  );
}

/** `length` bytes of a pattern derived from `seed` (period 256: built once, then doubled). */
export function bytesOf(length: number, seed: number): Uint8Array {
  const bytes = new Uint8Array(length);
  const period = Math.min(length, 256);
  for (let index = 0; index < period; index++) bytes[index] = (seed * 131 + index * 7) & 0xff;
  for (let filled = period; filled < length; filled *= 2)
    bytes.copyWithin(filled, 0, Math.min(filled, length - filled));
  return bytes;
}

/** A root that names `blobs` (and, optionally, bare extents). */
export function rootOf(blobs: readonly BlobRef[], extents: readonly ExtentRef[] = []): Uint8Array {
  return new TextEncoder().encode(JSON.stringify({ blobs, extents }));
}

export function blobsOf(root: Uint8Array): BlobRef[] {
  return (JSON.parse(new TextDecoder().decode(root)) as { blobs?: BlobRef[] }).blobs ?? [];
}

/** The reachable walk of `rootOf` roots: every blob (its extent) and bare extent. */
export const jsonReachable: ReachableExtents = function* (root) {
  const parsed = JSON.parse(new TextDecoder().decode(root)) as {
    blobs?: BlobRef[];
    extents?: ExtentRef[];
  };
  yield* parsed.blobs ?? [];
  yield* parsed.extents ?? [];
};

export interface TrackedBudget extends ByteBudget {
  held: number;
  peak: number;
}

/** A byte budget (unlimited by default) that records current (`held`) and high-water (`peak`) allocations. */
export function trackedBudget(limit = Number.POSITIVE_INFINITY): TrackedBudget {
  const budget: TrackedBudget = {
    held: 0,
    peak: 0,
    allocate(bytes: number) {
      if (budget.held + bytes > limit) return false;
      budget.held += bytes;
      budget.peak = Math.max(budget.peak, budget.held);
      return true;
    },
    free(bytes: number) {
      budget.held -= bytes;
    },
  };
  return budget;
}

export interface CountingBudget extends ByteBudget {
  used: number;
  readonly limit: number;
}

export function countingBudget(limit: number): CountingBudget {
  const budget = {
    used: 0,
    limit,
    allocate(bytes: number) {
      if (budget.used + bytes > limit) return false;
      budget.used += bytes;
      return true;
    },
    free(bytes: number) {
      budget.used -= bytes;
    },
  };
  return budget;
}

export interface CountingMemory extends CacheMemory {
  used: number;
  setLimit(bytes: number): void;
  readonly limit: number;
  cache: EvictableCacheLike | null;
}

export function countingMemory(limit: number): CountingMemory {
  const memory = {
    used: 0,
    get limit() {
      return limit;
    },
    setLimit(bytes: number) {
      if (bytes < memory.used) throw new RangeError("Limit below current use");
      limit = bytes;
    },
    cache: null as EvictableCacheLike | null,
    charge(bytes: number) {
      if (memory.used + bytes > limit) return false;
      memory.used += bytes;
      return true;
    },
    release(bytes: number) {
      memory.used -= bytes;
    },
  };
  return memory;
}

export async function openOver(
  backend: StorageBackend,
  options: {
    reuseLock?: boolean;
    memory?: CountingMemory;
    wrap?: (session: StoreSession) => StoreSession;
  } = {},
): Promise<{ space: ExtentSpace; session: StoreSession; budget: CountingBudget }> {
  const lease = await backend.acquire({ steal: options.reuseLock === true, timeoutMs: 2_000 });
  const opened = await backend.open(lease);
  const session = options.wrap?.(opened) ?? opened;
  const memory = options.memory ?? countingMemory(Infinity);
  const budget = countingBudget(Infinity);
  const space = await openExtentSpace(session, {
    reachable: jsonReachable,
    budget,
    registerCache: (cache) => {
      memory.cache ??= cache;
      return memory;
    },
  });
  return { space, session, budget };
}

/** Test oracle: verifies `claims` (when non-null) matches `before - after` and returns retired
 * bytes. */
export function validateRetirements(
  journal: MetadataJournal,
  before: number,
  after: number,
  claims: number | null,
  io: MetadataWork,
  work?: TaskWork,
): Promise<number> {
  const sizeOf = (length: number) => Math.ceil(length / DATA_ALIGN) * DATA_ALIGN;
  const check = async () => {
    const pending = pauseIfDue(work);
    if (pending !== undefined) await pending;
  };
  const closeAll = async (
    a: ExtentPairs | null,
    b: ExtentPairs | null,
    c: ExtentPairs | null,
    failed: boolean,
  ) => {
    let first: Error | undefined;
    for (const close of [() => a?.close(), () => b?.close(), () => c?.close()]) {
      try {
        await close();
      } catch (error) {
        first ??= error instanceof Error ? error : new Error(String(error));
      }
    }
    if (!failed && first !== undefined) throw first;
  };
  return pairPhase(journal, io, "merge", async (slots) => {
    let a: ExtentPairs | null = null,
      b: ExtentPairs | null = null,
      c: ExtentPairs | null = null,
      failed = false;
    try {
      a = await openPairs(journal, before, slots.left, true);
      b = await openPairs(journal, after, slots.right, true);
      if (claims !== null) c = await openPairs(journal, claims, slots.right + 1, true);
      let hasA = await a.next(work),
        hasB = await b.next(work),
        hasC = await c?.next(work),
        total = 0,
        steps = 0;
      while (hasA) {
        if (steps++ % 128 === 0) await check();
        if (hasB && b.offset < a.offset) {
          const nextB = b.next(work);
          hasB = typeof nextB === "boolean" ? nextB : await nextB;
          continue;
        }
        if (hasB && a.offset === b.offset) {
          if (a.length !== b.length)
            throw new StoreCorruptionError("Current/new roots disagree on extent length");
          const nextA = a.next(work);
          hasA = typeof nextA === "boolean" ? nextA : await nextA;
          const nextB = b.next(work);
          hasB = typeof nextB === "boolean" ? nextB : await nextB;
          continue;
        }
        const size = sizeOf(a.length);
        if (c !== null) {
          if (!hasC || c.offset !== a.offset || sizeOf(c.length) !== size)
            throw new RangeError(
              `publish: retirement does not match the current/new root difference at ${String(a.offset)}`,
            );
          const nextC = c.next(work);
          hasC = typeof nextC === "boolean" ? nextC : await nextC;
        }
        total += size;
        const nextA = a.next(work);
        hasA = typeof nextA === "boolean" ? nextA : await nextA;
      }
      if (hasC)
        throw new RangeError("publish: retirement is not in the current/new root difference");
      await check();
      return total;
    } catch (error) {
      failed = true;
      throw error;
    } finally {
      await closeAll(a, b, c, failed);
    }
  });
}
