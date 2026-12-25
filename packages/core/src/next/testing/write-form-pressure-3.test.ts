/** Part 3 of 6 of the write form suite: its law, forms and shapes are in
 * write-form-pressure.test.fixture.ts, and its reach is asserted with the other parts' in
 * write-form-pressure.reach.test.ts. */
import { createReach, WRITE_FORM_PRESSURE_REACH } from "../../testing/reach.js";
import { recordReach } from "../../testing/reach-union.js";
import { writeFormPart } from "./write-form-pressure.test.fixture.js";

writeFormPart(
  3,
  recordReach(
    "next-write-form-pressure",
    createReach("next-write-form-pressure", WRITE_FORM_PRESSURE_REACH),
    import.meta.url,
  ),
);
