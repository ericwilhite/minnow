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
/**
 * A full collection (V8's gc(), exposed once per process), with nothing kept alive that V8 frees
 * only later (`live()`). V8 keeps garbage past two collections in two ways: a map that optimized
 * code used stays alive for two old-space collections after it dies (`--retain-maps-for-n-gc`,
 * default 2), and a compile job running in the background keeps what it compiles against until the
 * main thread installs its result. Either keeps a prototype and what it holds. So the first call
 * sets the flag to 0, and each collection first waits for and installs the background jobs (V8's
 * `%FinalizeOptimization`, called with natives syntax on only while it runs).
 *
 * Why both, and why this way (#70 round 19; a prototype holding 8 MiB, read by optimized code,
 * dropped, then read as `live()` reads; stale trials of 200 to 400 on Node 22 / 24 / 26, on an
 * idle machine): with neither, 200, 173 and 155 of 200; the flag only, 0, 70 and 25 of 200; the
 * install only, 400, 400 and 398 of 400; both, 0 of 400 on each.
 *
 * And Maglev off (`--no-maglev`, Node 22's default). Under load the two parts above still left the
 * dropped 8 MiB counted now and then on Node 24 and 26 (#70 round 19 gate): 10 of 3,800 trials on
 * Node 24, and 3 of 2,600 on Node 26; with Maglev off too, 0 of 3,000 and 0 of 1,200 (Node 22,
 * Maglev off by default: 0 of 800). That link is a measured correlation, and weak on Node 26; the
 * mechanism is not known. With Maglev off, removing the install leaves 0 to 3 of 60 trials stale
 * on Node 24 and 26, against 17 to 28 with it on, so what the install covers there is mostly
 * Maglev's compile jobs.
 *
 * All three are set at run time. Turning background compilation off instead works only as a
 * startup flag (0 of 400; set here at run time, 1 to 6 of 200 stayed stale, as V8 sets its compile
 * threads up at startup), so the heap files would need their own Vitest project with `execArgv`,
 * which moves every shard's weights (scripts/test-shards.ts keys them by project). That project is
 * the fallback if a run-time flag stops working, if stale readings come back on some Node, or if
 * V8 drops `%FinalizeOptimization`: the install then throws a SyntaxError ("is not defined"), the
 * only SyntaxError it can throw, since it always compiles with natives syntax on. V8 ignores a
 * flag it no longer knows; testing/replay-heap.test.ts fails on a Node where the retained-maps
 * flag or the install stops working, but it sees Maglev left on only in about 1 run of 6 on
 * Node 24.
 *
 * Only files that read the heap call this: testing/*-heap.test.ts, key-delta-layout.test.ts and
 * the replay campaign's parts (through testing/replay-allocations.ts). Vitest runs each test file
 * in its own process (the default `forks` pool, isolated), so these flags never reach other files.
 */
function gc(): void {
  if (collect === null) {
    setFlagsFromString("--expose-gc");
    setFlagsFromString("--retain-maps-for-n-gc=0");
    // And no new Maglev code, as on Node 22, where Maglev is off by default (see above: a
    // measured correlation, mechanism unknown).
    setFlagsFromString("--no-maglev");
    setFlagsFromString("--allow-natives-syntax");
    const source = "(function () { %FinalizeOptimization(); })";
    const install = runInNewContext(source) as () => void;
    // Called once at setup: a SyntaxError here means V8 dropped the function.
    install();
    setFlagsFromString("--no-allow-natives-syntax");
    // And off it is: no other code in the process may call V8's runtime functions. Other source
    // than `source`, which V8's compilation cache would return compiled without parsing it again.
    let off = false;
    try {
      runInNewContext("%FinalizeOptimization()");
    } catch (error) {
      // Thrown in the new context, so not an instance of this realm's Error.
      off = (error as { name?: unknown }).name === "SyntaxError";
    }
    if (!off) throw new Error("V8 natives syntax stayed on after the heap oracle compiled");
    const full = runInNewContext("gc") as () => void;
    collect = () => {
      // With natives syntax on while it runs: V8 flushes the bytecode of a function that has not
      // run during six of the collections it starts itself (`--bytecode-old-age`), and compiles it
      // again from source at its next call (#70 round 19 gate: a SyntaxError at the next reading
      // whenever the engine collected that often within the oracle's first few readings).
      setFlagsFromString("--allow-natives-syntax");
      try {
        install();
      } finally {
        setFlagsFromString("--no-allow-natives-syntax");
      }
      full();
    };
  }
  collect();
}

/** Live JS memory: heap in use plus the ArrayBuffers outside it, after full collections. */
export function liveBytes(): number {
  return live();
}

function live(): number {
  // Until two readings agree. V8 sweeps freed ArrayBuffers' backing stores on a background
  // thread, and `arrayBuffers` keeps counting them until that sweep ends; the next full collection
  // completes it first: one collection reported 14 frame buffers a log scan had dropped as live
  // (round 8). Garbage that outlived two collections (see gc()) passed as two agreeing
  // readings: on Node 22, a decoded body's 9.5 MB, freed only by the third (round 19; round 9 saw
  // the same, 3.5 MB of an ALTER tail's buffers).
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
