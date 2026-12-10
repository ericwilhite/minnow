/** Which seeds each seed slot's files of the replay admission campaign run, with and without
 * `MINNOW_SEED`: a replayed failure must run in the files its test name came from. Expectations
 * come from the committed list, so recording a regression seed does not invalidate them. */
import { afterEach, expect, it, vi } from "vitest";
import { committedSeeds } from "../../testing/seeds.js";
import { slotSeeds } from "./replay-admission.test-support.js";

const committed = committedSeeds("next-replay-admission", [0x70, 0x71]);
const bySlot = (slot: number) => committed.filter((_, i) => i % 2 === slot - 1);

afterEach(() => vi.unstubAllEnvs());

it("keeps every committed seed in its own slot under MINNOW_SEED", () => {
  vi.stubEnv("MINNOW_SEED", "");
  expect([slotSeeds(1), slotSeeds(2)]).toEqual([bySlot(1), bySlot(2)]);
  expect(bySlot(2)).toContain(0x71);
  for (const [i, seed] of committed.entries()) {
    vi.stubEnv("MINNOW_SEED", String(seed));
    expect([slotSeeds(1), slotSeeds(2)]).toEqual(i % 2 === 0 ? [[seed], []] : [[], [seed]]);
  }
});

it("replays any other seed in slot 1", () => {
  const other = Math.max(...committed) + 1;
  vi.stubEnv("MINNOW_SEED", String(other));
  expect([slotSeeds(1), slotSeeds(2)]).toEqual([[other], []]);
});
