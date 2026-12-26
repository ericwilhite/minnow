/**
 * A restored aggregate cancelled between its restored output batches fails with the reason
 * before it pushes a batch downstream, and both governors and the spill service end empty (#84
 * round 2 review).
 */
import { expect, it } from "vitest";
import { batchesOf } from "../exec/join-fixtures.js";
import { HashTape } from "../exec/agg/hash-tape.js";
import { withRestoredAggregate } from "../exec/agg/restored-fixture.test-support.js";

it("cancels between restored output batches; retires phase and governor", async () => {
  const stop = new AbortController(),
    reason = new Error("restored output");
  let pushes = 0,
    decoded = 0;
  await withRestoredAggregate({
    groups: 12,
    size: 24,
    signal: stop.signal,
    sink: {
      push() {
        pushes++;
        return "ready";
      },
      abort: () => undefined,
      finish: () => undefined,
      ready: () => Promise.resolve(),
    },
    prepareOutput: async ({ directory, io, staging, input }) => {
      const completed = new HashTape(directory);
      const original = completed.read.bind(completed);
      completed.read = async function* (types) {
        for await (const batch of original(types)) {
          const started = performance.now();
          while (performance.now() - started < 8) {
            // Busy-wait: a slow decode.
          }
          decoded++;
          setImmediate(() => stop.abort(reason));
          yield batch;
        }
      };
      for (const batch of batchesOf(
        [...input],
        [
          [-1, "prior"],
          [-2, "prior"],
        ],
        { batchRows: 1 },
      )) {
        await io.stage(staging, completed, { run: 0, partition: 0 }, batch.columns, null, 0, 1);
        await io.flush(staging, completed, { run: 0, partition: 0 });
      }
      return completed;
    },
    run: async ({ operator }) => {
      await expect(operator.finish()).rejects.toBe(reason);
      expect(decoded).toBe(1);
      expect(pushes).toBe(0);
    },
  });
});
