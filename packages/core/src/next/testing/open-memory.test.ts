/**
 * Opening a database at any memory cap either opens it or refuses with 53200 (out_of_memory).
 *
 * Law: docs/engine/memory: what does not fit is refused with `MemoryAdmissionError` (53200). The
 * metadata budget's own refusal (`ParseBudgetError`) is for the engine's retries and carries no
 * SQLSTATE. Between the owner's minimum and the cap that also holds the first commit's metadata,
 * that refusal used to leave the open as it was.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach, OPEN_MEMORY_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const reach = createReach("opening at every memory cap", OPEN_MEMORY_REACH);
afterAll(() => {
  reach.assertReached();
});

it.each(seedsFor("open-memory", [0x09e1, 0x09e2]))(
  "opens a database or refuses with 53200 at every cap (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(fc.integer({ min: 16 << 20, max: 28 << 20 }), async (capBytes) => {
        reach.beginHistory();
        let owner: Awaited<ReturnType<typeof publicOwner>>;
        try {
          owner = await publicOwner({ capBytes });
        } catch (error) {
          expect(error, `cap ${String(capBytes)}`).toMatchObject({ sqlState: "53200" });
          reach.reach(
            (error as Error).message.startsWith("Opening the database")
              ? "refused for the opening's metadata"
              : "refused below the owner's minimum",
          );
          return;
        }
        await owner.close();
        expect(owner.core.harness.governor.usedBytes).toBe(0);
        reach.reach("opened");
      }),
      // The cap at which a restore was seen to throw the budget's own error, with no SQLSTATE.
      { seed, numRuns: 60, examples: [[22_675_456]] },
    );
  },
);
