/**
 * Work whose metadata need shows only step by step (a flush of a transaction's many small
 * memtables), under `MetadataBudget.retry`.
 *
 * Law (memory/README.md, "The backstop"; the memory guide): a statement finishes, or is refused; it
 * is never left waiting for work that does not end. A refused attempt starts over from nothing, so
 * the attempts must be few next to the steps: at most one for each doubling of what the work grew
 * by. And what it is given ahead is there at once: it never waits for it, is never refused for it,
 * and it all comes back.
 *
 * Seen at a 22 MiB cap as a read and an upsert that waited for minutes: a flush of 422 one-row
 * memtables encoded them all again for every 170 bytes it was short.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach, METADATA_STEPS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MetadataBudget } from "./budget.js";
import { WriteCredits } from "./credits.js";

const reach = createReach("metadata steps", METADATA_STEPS_REACH);
const MIB = 1 << 20;
const CAP = 24 * MIB;

const shapes = fc.record({
  /** What the work allocates, one piece at a time. */
  steps: fc.array(fc.integer({ min: 16, max: 600 }), {
    minLength: 1,
    maxLength: 1200,
    size: "max",
  }),
  /** Metadata others keep, before it. */
  before: fc.integer({ min: 0, max: MIB }),
  /** Where the room is: unused in the writer's own accounts, free, free but for no more than the
   * work needs, or nowhere yet. */
  room: fc.constantFrom("own", "free", "tight", "none"),
  /** A read waits for more than there is. */
  read: fc.boolean(),
  /** It awaits between two steps, as a flush does for its extents. */
  yields: fc.boolean(),
});

it("work that grows step by step is attempted a few times", async () => {
  for (const seed of seedsFor("next-metadata-steps", [0x5e01, 0x5e02, 0x5e03]))
    for (const shape of fc.sample(shapes, { seed, numRuns: 60 })) {
      const total = shape.steps.reduce((sum, bytes) => sum + bytes, 0);
      const label = JSON.stringify({ seed, ...shape, steps: shape.steps.length, total });
      reach.beginHistory();
      const governor = new Governor(CAP);
      const ordinary = governor.capBytes - governor.reserveBytes;
      const own = shape.room === "own" ? 4 * MIB : 0;
      const credits = await WriteCredits.open(governor, {
        rows: 0,
        metadata: shape.before,
        commits: own,
        merge: 0,
      });
      expect(credits.metadata.allocate(shape.before), label).toBe(true);
      const others = await governor.admit({ label: "others", minimumBytes: 0, spillable: true });
      const left = shape.room === "free" ? 4 * MIB : shape.room === "tight" ? total : 0;
      expect(others.tryGrow(ordinary - governor.usedBytes - left), label).toBe(true);
      const stop = new AbortController();
      const read = shape.read
        ? governor
            .admit({ label: "read", minimumBytes: 6 * MIB, spillable: false, signal: stop.signal })
            .then(
              (grant) => {
                grant.close();
              },
              () => undefined,
            )
        : Promise.resolve();

      const budget: MetadataBudget = new MetadataBudget(
        credits.metadata,
        () => 0,
        CAP,
        (wanted, funding) =>
          credits.growTo(credits.metadata, wanted, undefined, false, false, undefined, funding),
        undefined,
        (wanted, funding) => {
          const used = governor.usedBytes;
          credits.growAhead(wanted, funding);
          // Beside a waiting read, only the writer's own unused memory changes accounts.
          if (shape.read) expect(governor.usedBytes, `${label}: ahead of the read`).toBe(used);
          expect(governor.usedBytes, label).toBeLessThanOrEqual(ordinary);
        },
      );
      credits.bindWorkingMinimum(() => ({ metadata: budget.fundedBytes }));
      // As the engine's: a queued request asks the writer for what it does not use.
      credits.metadata.onReclaimRequest(() => credits.reclaimMetadata());
      let attempts = 0;
      const work = async () => {
        attempts += 1;
        let taken = 0;
        try {
          for (const [k, bytes] of shape.steps.entries()) {
            if (shape.yields && k % 64 === 0) await Promise.resolve();
            // Another request's reclaim, whenever it comes, leaves the attempt what it was given.
            if (k % 100 === 0) credits.reclaimIdleMetadata();
            budget.allocate(bytes);
            taken += bytes;
          }
        } finally {
          budget.free(taken);
        }
      };
      const done = Promise.resolve(budget.retry(work, () => undefined)).finally(() =>
        credits.retireMetadataHeadroom(0),
      );
      if (shape.room === "none") {
        for (let k = 0; k < 3; k++) await new Promise<void>((resolve) => setImmediate(resolve));
        expect(attempts, `${label}: it waits for the others`).toBe(1);
        // They end, one after another, and what they give back is the read's before it is spare.
        others.close();
        reach.reach("no memory but what another holder gives back");
      }
      // Nothing that it waits for ever comes in the other cases: it needs none of it.
      let timer: ReturnType<typeof setTimeout> | undefined;
      const late = new Promise<string>((resolve) => {
        timer = setTimeout(resolve, 5_000, "waits");
      });
      expect(await Promise.race([done, late]), label).toBe(undefined);
      clearTimeout(timer);
      // The first refusal, the first growth, one for each doubling, and one for a last short step.
      const most = 3 + Math.ceil(Math.log2(total / Math.min(...shape.steps) + 1));
      expect(attempts, label).toBeLessThanOrEqual(most);
      if (shape.steps.length >= 300) {
        if (shape.room === "own" && shape.read)
          reach.reach(
            "hundreds of steps from the writer's own unused memory beside a waiting read",
          );
        if (shape.room === "tight" && shape.read)
          reach.reach("hundreds of steps that need all the free memory beside a waiting read");
        if (shape.room === "free" && !shape.read) reach.reach("hundreds of steps from free memory");
      }
      expect(budget.fundedBytes, `${label}: nothing stays funded`).toBe(0);
      expect(credits.metadata.allocated, label).toBe(shape.before);
      expect(credits.metadata.held, `${label}: what it did not use came back`).toBe(shape.before);
      stop.abort(new Error("the case ended"));
      others.close();
      await read;
      credits.metadata.free(shape.before);
      credits.close();
      expect(governor.usedBytes, label).toBe(0);
    }
});

afterAll(() => {
  reach.assertReached();
});
