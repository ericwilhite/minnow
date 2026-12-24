/** Part 1 of 4 of the index root campaign: its laws, cases and random histories are in
 * index-root-generated.test-support.ts, and its reach is asserted with the other parts' in
 * index-root-generated.reach.test.ts. */
import { createReach, INDEX_ROOT_REACH } from "../../testing/reach.js";
import { recordReach } from "../../testing/reach-union.js";
import { indexRootPart } from "./index-root-generated.test-support.js";

indexRootPart(
  1,
  recordReach("next-index-root", createReach("next-index-root", INDEX_ROOT_REACH), import.meta.url),
);
