/**
 * The Bloom filter encoder (perf step 2) sets exactly the bits of the stored formula, runs.ts
 * "Stored form": probe p of a key sets bit (h1 + p·h2) mod bits. Generated (fast-check,
 * `seedsFor`): partitions of up to 600 keys with arbitrary 32-bit hash pairs.
 */
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { encodeBloom, RunBuilder } from "./runs.js";
import { taskClock } from "../task.js";
import { withAlwaysDueClock } from "../testing/always-due-clock.test-support.js";
import { createReach, RUN_BLOOM_STEP_STATES } from "../../testing/reach.js";

const reach = createReach("stored run Bloom probes", RUN_BLOOM_STEP_STATES);

function reference(hashes: Uint32Array, count: number): Uint8Array {
  const keys = count / 2;
  const bits = Math.max(64, Math.ceil((keys * 10) / 8) * 8);
  const out = new Uint8Array(5 + bits / 8);
  new DataView(out.buffer).setUint32(0, bits, true);
  out[4] = 7;
  for (let k = 0; k < count; k += 2) {
    const h1 = hashes[k] ?? 0;
    const h2 = hashes[k + 1] ?? 0;
    for (let p = 0; p < 7; p++) {
      const bit = (h1 + p * h2) % bits;
      out[5 + (bit >>> 3)] = (out[5 + (bit >>> 3)] ?? 0) | (1 << (bit & 7));
    }
  }
  return out;
}

describe("encodeBloom", () => {
  for (const seed of seedsFor("next-write-run-bloom", [0x5b1f]))
    it(`sets the stored formula's bits (seed ${String(seed)})`, () => {
      fc.assert(
        fc.property(
          fc.array(fc.tuple(fc.nat({ max: 2 ** 32 - 1 }), fc.nat({ max: 2 ** 32 - 1 })), {
            maxLength: 600,
          }),
          (pairs) => {
            reach.beginHistory();
            const bits = Math.max(64, Math.ceil((pairs.length * 10) / 8) * 8);
            reach.reach(bits === 64 ? "minimum bitmap" : "rounded bitmap");
            for (const [h1, h2] of pairs) {
              if (h1 >= 2 ** 31) reach.reach("unsigned high hash");
              if ((h1 % bits) + (((h2 | 1) >>> 0) % bits) >= bits) reach.reach("wrapped step");
            }
            const hashes = Uint32Array.from(pairs.flatMap(([h1, h2]) => [h1, (h2 | 1) >>> 0]));
            expect(encodeBloom(hashes, hashes.length)).toEqual(reference(hashes, hashes.length));
          },
        ),
        { seed, numRuns: 1000 },
      );
    });
  it("reaches the stored-probe boundary states", () => reach.assertReached());

  it("slices deferred Bloom partition encoding across taskClock yields with identical bytes and zero leak on close", async () => {
    const encoder = new TextEncoder();
    // 10,000 sorted 200-byte keys cross >128 16 KiB blocks (more than PARTITION_BLOCKS),
    // exercising both mid-run #closePartition and final finishAsync Bloom slicing.
    const keys = Array.from({ length: 10_000 }, (_, i) =>
      encoder.encode(`key_${String(i).padStart(8, "0")}_${"x".repeat(187)}`),
    );

    const sync = new RunBuilder();
    for (let i = 0; i < keys.length; i++) sync.add(keys[i] ?? new Uint8Array(0), i + 1, false);
    const syncRun = sync.finish();
    expect(syncRun).not.toBeNull();

    let allocated = 0;
    const budget = {
      allocate(bytes: number) {
        allocated += bytes;
        return true;
      },
      free(bytes: number) {
        allocated -= bytes;
      },
    };
    const deferred = new RunBuilder(false, false, budget, 1, null, true);
    let sawPending = false;
    const deferredRun = await withAlwaysDueClock(async () => {
      const epochBefore = taskClock.epoch;
      for (let i = 0; i < keys.length; i++) {
        deferred.add(keys[i] ?? new Uint8Array(0), i + 1, false);
        if (deferred.hasPendingBloom) {
          sawPending = true;
          await deferred.drainBloom();
        }
      }
      const run = await deferred.finishAsync();
      expect(taskClock.epoch).toBeGreaterThan(epochBefore);
      return run;
    });
    expect(sawPending).toBe(true);
    expect(deferredRun).not.toBeNull();
    expect(deferredRun?.parts.length).toBe(syncRun?.parts.length);
    for (let p = 0; p < (syncRun?.parts.length ?? 0); p++) {
      expect(deferredRun?.parts[p]).toEqual(syncRun?.parts[p]);
    }
    expect(deferredRun?.minKey).toEqual(syncRun?.minKey);
    expect(deferredRun?.maxKey).toEqual(syncRun?.maxKey);
    deferredRun?.release();
    deferred.close();
    expect(allocated).toBe(0);

    // Abort mid-Bloom (close() while hasPendingBloom === true) must release every byte.
    const aborted = new RunBuilder(false, false, budget, 1, null, true);
    for (let i = 0; i < keys.length; i++) {
      aborted.add(keys[i] ?? new Uint8Array(0), i + 1, false);
      if (aborted.hasPendingBloom) break;
    }
    expect(aborted.hasPendingBloom).toBe(true);
    aborted.close();
    expect(allocated).toBe(0);
  });

  it("flushes a pending deferred Bloom before emitting the next partition's block even when drainBloom is not called", () => {
    const encoder = new TextEncoder();
    const keys = Array.from({ length: 10_000 }, (_, i) =>
      encoder.encode(`key_${String(i).padStart(8, "0")}_${"x".repeat(187)}`),
    );
    const sync = new RunBuilder(false, false, undefined, 1, null, false);
    const deferredNoDrain = new RunBuilder(false, false, undefined, 1, null, true);
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i] ?? new Uint8Array(0);
      sync.add(k, i + 1, false);
      deferredNoDrain.add(k, i + 1, false);
    }
    const syncRun = sync.finish();
    const deferredRun = deferredNoDrain.finish();
    expect(syncRun).not.toBeNull();
    expect(deferredRun).not.toBeNull();
    expect(deferredRun?.parts.length).toBe(syncRun?.parts.length);
    for (let p = 0; p < (syncRun?.parts.length ?? 0); p++) {
      expect(deferredRun?.parts[p]).toEqual(syncRun?.parts[p]);
    }
    syncRun?.release();
    deferredRun?.release();
  });
});
