/** Part 11 of 16 of the replay admission campaign: seed slot 2, one drawn history of each of its first 24 corners. Its cases and laws
 * are in replay-admission.test-support.ts; the slot's reach is asserted over its parts 7 to 12 in
 * replay-admission-seed-2.reach.test.ts. */
import { createReach, REPLAY_ADMISSION_REACH } from "../../testing/reach.js";
import { recordReach } from "../../testing/reach-union.js";
import { replayAdmissionSeed } from "./replay-admission.test-support.js";

replayAdmissionSeed(
  2,
  "corners-1",
  recordReach(
    "next-replay-admission-seed-2",
    createReach("replay admission", REPLAY_ADMISSION_REACH),
    import.meta.url,
  ),
);
