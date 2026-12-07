/** Part 5 of 8 of the replay admission campaign: seed slot 2, the second half of its 64 drawn histories. Its cases and laws are in
 * replay-admission.test-support.ts; the slot's reach is asserted over its parts 4 to 6 in
 * replay-admission-seed-2.reach.test.ts. */
import { createReach, REPLAY_ADMISSION_REACH } from "../../testing/reach.js";
import { recordReach } from "../../testing/reach-union.js";
import { replayAdmissionSeed } from "./replay-admission.test-support.js";

replayAdmissionSeed(
  2,
  "draws-2",
  recordReach(
    "next-replay-admission-seed-2",
    createReach("replay admission", REPLAY_ADMISSION_REACH),
    import.meta.url,
  ),
);
