/** Watches the joins on a range (join-range.ts) and on an OR of equalities (join-either.ts). */
import { vi } from "vitest";
import { EitherIndex } from "./join-either.js";
import { RangeIndex, type JoinRange } from "./join-range.js";

/**
 * Calls `seen` after each index a hash table got ("built"), and after each probe of one with the
 * pairs it gave ("offered"). Returns the function that stops watching.
 */
export function spyEitherJoins(
  seen: (event: "built" | "offered", pairs: number) => void,
): () => void {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- applied to the class below
  const { buildJob } = EitherIndex;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- applied to its instance below
  const { offer } = EitherIndex.prototype;
  const spies = [
    vi.spyOn(EitherIndex, "buildJob").mockImplementation(function* (...args) {
      const index = yield* buildJob.apply(EitherIndex, args);
      if (index !== null) seen("built", 0);
      return index;
    }),
    vi.spyOn(EitherIndex.prototype, "offer").mockImplementation(function (
      this: EitherIndex,
      ...args
    ) {
      const [, , , before] = args;
      const after = offer.apply(this, args);
      seen("offered", after - before);
      return after;
    }),
  ];
  return () => {
    for (const spy of spies) spy.mockRestore();
  };
}

/**
 * Calls `seen` after each index a hash table got ("built"), and after each probe of one: "exact"
 * when the rows it located need no further check, else "narrowed". Returns the function that
 * stops watching.
 */
export function spyRangeJoins(
  seen: (event: "built" | "exact" | "narrowed", range: JoinRange) => void,
): () => void {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- applied to the class below
  const { buildJob } = RangeIndex;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- applied to its instance below
  const { locate } = RangeIndex.prototype;
  const spies = [
    vi.spyOn(RangeIndex, "buildJob").mockImplementation(function* (...args) {
      const index = yield* buildJob.apply(RangeIndex, args);
      if (index !== null) seen("built", index.range);
      return index;
    }),
    vi.spyOn(RangeIndex.prototype, "locate").mockImplementation(function (
      this: RangeIndex,
      ...args
    ) {
      const exact = locate.apply(this, args);
      seen(exact ? "exact" : "narrowed", this.range);
      return exact;
    }),
  ];
  return () => {
    for (const spy of spies) spy.mockRestore();
  };
}
