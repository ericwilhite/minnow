/** The write form suite's reach, asserted over the union of what its six files' histories reached
 * (testing/reach-union.ts). The test sequencer keeps those files in the same run part as this one,
 * and the `reach` project runs it after them. */
import { it } from "vitest";
import { WRITE_FORM_PRESSURE_REACH } from "../../testing/reach.js";
import { assertReachUnion } from "../../testing/reach-union.js";

it("finished every write form, and every shape around one", () =>
  assertReachUnion("next-write-form-pressure", WRITE_FORM_PRESSURE_REACH));
