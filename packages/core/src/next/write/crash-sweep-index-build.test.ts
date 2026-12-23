/**
 * The exhaustive crash sweep over an index of existing rows that is built as sorted pieces
 * (write/index-build.ts): power is lost at every physical step of the build, its commit, the
 * build an open repeats, and the flush that publishes its runs.
 *
 * Law: a commit is there whole or not at all (access/write-path.ts), so every open finds no index
 * or a complete one; and extents no root reaches are free (the space's audit, at each open and
 * after more writes).
 *
 * `MINNOW_CRASH_STEP=n` starts the sweep at step n (to replay a failure first).
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import type { SimDisk } from "../storage/sim-disk.js";
import { indexBuildScenario, sweep } from "./crash-sweep.test-support.js";
import { WritePathImpl } from "./engine.js";
import { IndexBuild } from "./index-build.js";
import { Harness } from "./test-support.js";

afterEach(() => {
  vi.restoreAllMocks();
});

describe("crash sweep", () => {
  it("survives a crash at every physical step of an index build in pieces", async () => {
    // About eight integer keys a piece: some 12 pieces a build, a merge of the first eight.
    vi.spyOn(WritePathImpl.prototype, "indexBuildBytes", "get").mockReturnValue(BOUND);
    const pieces: number[] = [];
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const { add } = IndexBuild.prototype;
    const spy = vi.spyOn(IndexBuild.prototype, "add").mockImplementation(async function (
      this: IndexBuild,
      delta,
    ) {
      await add.call(this, delta);
      pieces.push(Math.max(...this.runs.map((run) => run.level)));
    });
    const make = (disk?: SimDisk) =>
      new Harness("strict", "sim", 32, disk, { merges: { mode: "off" } });
    await indexBuildScenario(make(), { acked: new Map(), uncertain: new Map() });
    spy.mockRestore();
    // Three builds (undone, committed, replayed), each merging.
    expect(pieces.length).toBeGreaterThanOrEqual(27);
    expect(Math.max(...pieces)).toBe(2);
    await sweep(make, indexBuildScenario);
  }, 1_800_000);
});

const BOUND = 512;
