/**
 * `fast-check` as Vitest runs it (vitest.config.ts aliases the package here).
 *
 * fast-check takes pinned `examples` out of `numRuns` first: a property with as many examples as
 * runs draws no random case, and one with more also drops the last examples, both without a word.
 * Here `assert` and `check` refuse such a property, however its options were computed. A replay
 * (`path`) is passed through: it runs the one case it names. Everything else the package exports is
 * the package's own. packages/core/src/testing/seeds.test.ts tests the refusal.
 */
import * as fastCheck from "../node_modules/fast-check/lib/fast-check.js";

export * from "../node_modules/fast-check/lib/fast-check.js";

function requireRandomDraws(options: fastCheck.Parameters<never> | undefined): void {
  const examples = options?.examples?.length ?? 0;
  if (examples === 0 || (options?.path ?? "") !== "") return;
  const numRuns = options?.numRuns ?? fastCheck.readConfigureGlobal().numRuns ?? 100;
  if (examples >= numRuns)
    throw new RangeError(
      `${String(examples)} pinned examples leave none of the ${String(numRuns)} runs for random ` +
        "cases: raise numRuns past the examples, or use seededExamples (testing/seeds.ts)",
    );
}

const checked = <F extends (property: never, options?: never) => unknown>(run: F): F =>
  ((property: never, options?: never) => {
    requireRandomDraws(options);
    return run(property, options);
  }) as F;

export const assert = checked(fastCheck.assert);
export const check = checked(fastCheck.check);

export default { ...fastCheck.default, assert, check };
