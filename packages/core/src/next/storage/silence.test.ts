/**
 * Law (storage/silence.ts): only silence of the platform while this worker runs counts. Storage
 * that shows a sign of life is never given up, however slow it is, and neither is storage whose
 * worker was paused; storage that shows none for 30 s is, once.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { StorageUnresponsiveError } from "../storage-errors.js";
import { answered, SilenceWatch, silenceTiming } from "./silence.js";

let silent: number[] = [];
let watch!: SilenceWatch;
let pausedMs = 0;
beforeEach(() => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance", "Date"] });
  const running = performance.now.bind(performance);
  pausedMs = 0;
  vi.spyOn(performance, "now").mockImplementation(() => running() + pausedMs);
  silent = [];
  watch = new SilenceWatch((ms) => silent.push(ms));
});
afterEach(() => {
  watch.stop();
  vi.restoreAllMocks();
  vi.useRealTimers();
});
/** The worker does not run for `ms`: the clock goes on, and its next timer fires that much late. */
const pauseWorker = (ms: number) => {
  pausedMs += ms;
  vi.advanceTimersToNextTimer();
};

describe("SilenceWatch", () => {
  it("gives up 30 s after the last sign of life, once", () => {
    watch.start();
    vi.advanceTimersByTime(30_000);
    expect(silent).toEqual([]);
    vi.advanceTimersByTime(2_000);
    expect(silent).toEqual([silenceTiming.silentMs]);
    vi.advanceTimersByTime(120_000);
    expect(silent).toHaveLength(1);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("never gives up a transaction that takes ten minutes and answers every 25 s", () => {
    watch.start();
    for (let k = 0; k < 24; k++) {
      vi.advanceTimersByTime(25_000);
      watch.heard();
    }
    watch.end();
    vi.advanceTimersByTime(60_000);
    expect(silent).toEqual([]);
  });

  it("counts from the last operation that ended, not from the first that waits", () => {
    for (let k = 0; k < 10; k++) watch.start();
    for (let k = 0; k < 9; k++) {
      vi.advanceTimersByTime(20_000);
      watch.end();
    }
    expect(silent).toEqual([]);
    vi.advanceTimersByTime(32_000);
    expect(silent).toHaveLength(1);
  });

  it("starts again after an idle time and after a wall clock that jumped", () => {
    watch.start();
    vi.advanceTimersByTime(20_500);
    watch.end();
    vi.advanceTimersByTime(600);
    watch.start();
    vi.setSystemTime(Date.now() + 86_400_000);
    vi.advanceTimersByTime(29_000);
    expect(silent).toEqual([]);
    watch.end();
    vi.advanceTimersByTime(5_000);
    expect(vi.getTimerCount()).toBe(0);
    watch.start();
    vi.advanceTimersByTime(29_000);
    expect(silent).toEqual([]);
    vi.advanceTimersByTime(3_000);
    expect(silent).toHaveLength(1);
  });

  it.each([
    ["a laptop that slept for an hour", 3_600_000],
    ["a long computation", 6_000],
  ])("does not count %s, and gives the storage its whole time after it", (_what, ms) => {
    watch.start();
    vi.advanceTimersByTime(29_000);
    pauseWorker(ms);
    vi.advanceTimersByTime(29_000);
    expect(silent).toEqual([]);
    vi.advanceTimersByTime(3_000);
    expect(silent).toHaveLength(1);
  });

  it("does not count a hidden tab whose timers fire once a minute", () => {
    watch.start();
    for (let k = 0; k < 60; k++) pauseWorker(60_000);
    expect(silent).toEqual([]);
  });

  it("counts a late tick as one tick, so short stalls of the worker add up to no more", () => {
    watch.start();
    for (let k = 0; k < 29; k++) pauseWorker(4_000);
    expect(silent).toEqual([]);
  });

  it("has one timer however many operations wait, and none without one", () => {
    expect(vi.getTimerCount()).toBe(0);
    for (let k = 0; k < 1_000; k++) watch.start();
    expect(vi.getTimerCount()).toBe(1);
    for (let k = 0; k < 1_000; k++) watch.end();
    vi.advanceTimersByTime(1_000);
    expect(vi.getTimerCount()).toBe(0);
  });
});

describe("answered", () => {
  it("passes on what the platform answers, and its refusals", async () => {
    await expect(answered(Promise.resolve(3), "none")).resolves.toBe(3);
    const refused = new Error("no");
    await expect(answered(Promise.reject(refused), "none")).rejects.toBe(refused);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("ends a call that is never answered, with what it may have done", async () => {
    const ended = answered(new Promise<never>(() => undefined), "unknown").catch(
      (error: unknown) => error,
    );
    await vi.advanceTimersByTimeAsync(32_000);
    const error = await ended;
    expect(error).toBeInstanceOf(StorageUnresponsiveError);
    expect(error).toMatchObject({ effect: "unknown", silentMs: 30_000 });
  });
});
