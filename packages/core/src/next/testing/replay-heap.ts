/**
 * The heap side of the replay allocation oracle (#70 round 8): memory replay holds that no account
 * charges. The four write accounts' oracle (testing/replay-allocations.ts) cannot see an
 * allocation made without asking a grant (the round-7 review found a logged commit's body held
 * about 3.3 times over, uncharged). This samples the process's live memory after a full
 * collection and compares it with everything the governor holds.
 */
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import type { SimDisk } from "../storage/sim-disk.js";

/**
 * The simulated store's own bytes (its files' buffers, pending and queued writes): JS memory in
 * tests only, which a real store (OPFS, IndexedDB) keeps outside the page. The sim disk copies a
 * file when it is first written after a restart, so an open grows the heap by its log's size.
 */
export function simDiskBytes(disk: SimDisk): number {
  const buffers = new Set<ArrayBufferLike>();
  for (const state of disk.files.values()) {
    buffers.add(state.current.buffer);
    buffers.add(state.durable.buffer);
    if (state.append !== null) buffers.add(state.append.buffer);
    for (const operation of [...state.pending, ...state.queued])
      if (operation.kind === "write") buffers.add(operation.bytes.buffer);
  }
  let bytes = 0;
  for (const buffer of buffers) bytes += buffer.byteLength;
  return bytes;
}

let collect: (() => void) | null = null;
/** A full collection (V8's gc(), exposed once per process). */
function gc(): void {
  if (collect === null) {
    setFlagsFromString("--expose-gc");
    collect = runInNewContext("gc") as () => void;
  }
  collect();
}

/** Live JS memory: heap in use plus the ArrayBuffers outside it, after full collections. */
export function liveBytes(): number {
  return live();
}

function live(): number {
  // Until two readings agree: V8 sweeps freed ArrayBuffers' backing stores on a background
  // thread, and `arrayBuffers` keeps counting them until that sweep ends; the next full collection
  // completes it first. One collection reported 14 frame buffers a log scan had dropped as live
  // (round 8); two still reported 3.5 MB of an ALTER tail's dropped buffers in about one sample of
  // ten under load, which a third collection returned (round 9).
  gc();
  let last = reading();
  for (let collections = 1; collections < 8; collections++) {
    gc();
    const now = reading();
    if (Math.abs(now - last) < 64 * 1024) return now;
    last = now;
  }
  return last;
}

function reading(): number {
  const usage = process.memoryUsage();
  return usage.heapUsed + usage.arrayBuffers;
}

export interface HeapWatch {
  /**
   * One sample: how much more live memory there is than at the first sample, less how much more
   * `charged()` (what the governor's holders have allocated, caches included) reports.
   */
  sample(at: string, charged: () => number): void;
  /** The most live memory grew past the charged bytes' growth, and where. */
  readonly worst: { uncharged: number; live: number; charged: number; at: string };
  readonly samples: number;
}

/**
 * Samples relative to the first one (the first replay step): memory that exists before replay
 * (the previous case's garbage, the harness) cancels out, and what replay holds beyond what it
 * charges shows as growth. `outside` is memory that is neither replay's nor charged by design
 * (`simDiskBytes`).
 */
export function watchHeap(outside: () => number = () => 0): HeapWatch {
  const worst = { uncharged: 0, live: 0, charged: 0, at: "" };
  let samples = 0;
  let first: { live: number; charged: number } | null = null;
  return {
    worst,
    get samples() {
      return samples;
    },
    sample(at, charged) {
      samples++;
      // Live memory less the store's own (`outside`: the simulated disk's files).
      const now = live() - outside();
      const held = charged();
      if (first === null) {
        first = { live: now, charged: held };
        return;
      }
      const grown = now - first.live,
        chargedGrowth = held - first.charged;
      if (grown - chargedGrowth > worst.uncharged) {
        worst.uncharged = grown - chargedGrowth;
        worst.live = grown;
        worst.charged = chargedGrowth;
        worst.at = at;
      }
    },
  };
}
