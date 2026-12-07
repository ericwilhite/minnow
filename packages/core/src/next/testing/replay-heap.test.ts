/**
 * The heap oracle's reading does not count garbage that V8 frees only later (#70 round 19).
 *
 * Law: the replay heap law (testing/replay-heap.ts; next/README.md) compares live memory after full
 * collections with what the governor holds. Garbage is not live.
 *
 * V8 keeps a map that optimized code used alive for two collections after it dies, and a
 * background compile job keeps what it compiles against until the main thread installs it. Either
 * keeps a prototype and what it holds past two agreeing readings, and a replay case failed its heap
 * law on Node 22 over a decoded body's 9.5 MB. The oracle's gc() sets a V8 flag and calls a V8
 * runtime function against them; V8 ignores a flag it no longer knows, so this checks on whatever
 * Node runs it that the reading still leaves such garbage out.
 */
import { expect, it } from "vitest";
import { liveBytes } from "./replay-heap.js";

const MiB = 2 ** 20;

/** A prototype holding `bytes`, read 300,000 times by its own new code, then dropped. */
function trial(bytes: number, held: (o: object) => void): void {
  // Each trial's own functions, so no optimized code or feedback carries over between trials.
  // eslint-disable-next-line @typescript-eslint/no-implied-eval -- a fresh function per trial
  const drive = new Function(
    "bytes",
    "held",
    `const read = (o) => o.n;
     const o = Object.create({ big: new Uint8Array(bytes) }, { n: { value: 1, writable: true } });
     let sum = 0;
     for (let i = 0; i < 300000; i++) sum += read(o);
     held(o);
     return sum;`,
  ) as (bytes: number, held: (o: object) => void) => number;
  expect(drive(bytes, held)).toBe(300_000);
}

it("does not count a dropped prototype's buffer that optimized code read", () => {
  liveBytes();
  // One baseline for every trial: a trial's garbage still counted in the next trial's own
  // baseline would cancel against that trial's.
  const before = liveBytes();
  const stale: string[] = [];
  for (let n = 0; n < 60; n++) {
    trial(8 * MiB, () => undefined);
    const after = liveBytes() - before;
    if (after >= MiB) stale.push(`trial ${String(n)}: ${String(after)} B`);
  }
  expect(stale, "trials whose reading still counted the dropped buffer").toEqual([]);
  // And the reading sees the buffer while it is held (last: reading inside a trial changes when
  // V8 keeps its map).
  let whileHeld = 0;
  trial(8 * MiB, () => (whileHeld = liveBytes() - before));
  expect(whileHeld, "the buffer counted while held").toBeGreaterThan(8 * MiB - 64 * 1024);
});
