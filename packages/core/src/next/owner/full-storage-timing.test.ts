/**
 * Law (the lead's ruling): the first owner that storage fails is replaced at once or nearly so, and
 * the wait grows from there to `restartMs`, whoever starts the owners.
 */
import { afterEach, expect, it, vi } from "vitest";
import { fullStorageTiming, RestartPace } from "./full-storage-timing.js";

afterEach(() => {
  vi.restoreAllMocks();
});

it("doubles the wait with each start in a row, up to restartMs, and starts over after a rest", () => {
  let now = 1_000;
  vi.spyOn(performance, "now").mockImplementation(() => now);
  const { restartMs } = fullStorageTiming;
  const pace = new RestartPace();
  const waits = (): number[] => {
    const seen: number[] = [];
    for (let start = 0; start < 17; start++) {
      pace.started();
      seen.push(pace.leastMs);
      expect(pace.due).toBe(now + pace.leastMs);
      expect(pace.slowest).toBe(pace.leastMs === restartMs);
      now = pace.due; // Each owner fails at once, and is replaced as soon as it may be.
    }
    return seen;
  };
  const doubling = Array.from({ length: 13 }, (_, power) => 2 ** power);
  const expected = [0, ...doubling, restartMs, restartMs, restartMs];
  expect(waits()).toEqual(expected);
  now += restartMs; // The last start is not long past: still the longest wait.
  pace.started();
  expect(pace.slowest).toBe(true);
  now += 2 * restartMs + 1;
  expect(waits()).toEqual(expected);
});
