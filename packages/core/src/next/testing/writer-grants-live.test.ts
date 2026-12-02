/**
 * The writer's holdings name the grants it holds now, through a merge step (#71 r10 perf: the
 * holdings are one object for the engine's life and the grant list is cached per merge step).
 *
 * Law (`WriteCredits.grants`, `LentHoldings.grants`; memory/README.md "Execution admission"):
 * what a waiting statement lends is what the writer holds then: its four accounts, and the active
 * merge grant while a merge step runs. The list is read before any merge starts, so a list kept
 * across the step's start or end would name the wrong grants.
 */
import { expect, it, onTestFinished, vi } from "vitest";
import type { Grant } from "../memory/governor.js";
import { WriteCredits } from "../write/credits.js";
import { StorageCore } from "./storage-core.js";

it("names the active merge grant while a merge step runs, and not after", async () => {
  const core = await new StorageCore(64).open();
  const seen = { releases: 0, during: [] as boolean[], after: [] as boolean[] };
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Rebound below.
  const release = WriteCredits.prototype.releaseMerge;
  const spy = vi.spyOn(WriteCredits.prototype, "releaseMerge").mockImplementation(function (
    this: WriteCredits,
    grant: Grant,
  ) {
    seen.releases++;
    seen.during.push(core.harness.path.writerHoldings().grants.includes(grant));
    release.call(this, grant);
    seen.after.push(core.harness.path.writerHoldings().grants.includes(grant));
  });
  onTestFinished(() => {
    spy.mockRestore();
  });
  try {
    const writer = core.harness.path.writerHoldings();
    expect(writer.grants.length, "the four accounts, before any merge").toBe(4);
    await core.execute("CREATE TABLE t(id INT PRIMARY KEY, s TEXT)");
    await core.execute(`INSERT INTO t SELECT g, 'a' FROM generate_series(1, 20000) AS g`);
    await core.execute(`UPDATE t SET s = '${"q".repeat(48)}'`);
    await core.harness.path.quiesce();
    expect(seen.releases, "a merge step ran").toBeGreaterThan(0);
    expect(seen.during.every(Boolean), "the active merge grant is named").toBe(true);
    expect(seen.after.some(Boolean), "a released merge grant is not named").toBe(false);
    expect(core.harness.path.writerHoldings(), "one object").toBe(writer);
  } finally {
    await core.close();
  }
});
