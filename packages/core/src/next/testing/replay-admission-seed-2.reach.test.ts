/** Seed slot 2 of the replay admission campaign: its reach, asserted over the union of what its
 * three files' drawn histories reached (replay-admission-generated-4..6.test.ts;
 * testing/reach-union.ts). The test sequencer keeps those files in the same run part as this one,
 * and the `reach` project runs it after them. */
import { it } from "vitest";
import { REPLAY_ADMISSION_REACH } from "../../testing/reach.js";
import { assertReachUnion } from "../../testing/reach-union.js";

it("reached every declared replay admission state from seed slot 2's drawn histories", () =>
  assertReachUnion("next-replay-admission-seed-2", REPLAY_ADMISSION_REACH));
