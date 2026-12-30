import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { SMOKE_DATASETS, analyticsCells, analyticsDataset } from "./browser-perf/catalogue.ts";
import {
  parseBrowserPerfBaseline,
  type BrowserPerfBaseline,
  type CellObservation,
} from "./lib/browser-perf-baseline.mts";
import {
  LIMIT_MIN_RUNS,
  evaluateLimit,
  isPending,
  limitSamples,
  recordedLimits,
} from "./lib/browser-perf-limits.mts";
import { browserWorkload } from "./lib/browser-perf-workload.mts";

const workload = "a".repeat(64);
const limit = { workload, coldMs: 400, warmMs: 40 };
const observation = (warmMs: number): CellObservation => ({
  cell: "W50K/q",
  workload,
  reference: "duckdb",
  minnow: {
    ok: true,
    check: "match",
    timing: { median: warmMs, p95: warmMs, best: warmMs, worst: warmMs, count: 5 },
  },
});

describe("1.0 lane time limits", () => {
  it("flags a cold run or a warm median over its limit, for a fresh browser to confirm", () => {
    expect(evaluateLimit(observation(40), 400, limit)).toMatchObject([
      { kind: "ok", fatal: false, confirmable: false },
    ]);
    for (const [warmMs, coldMs, message] of [
      [41, 400, "warm median 41.0 ms exceeds 40 ms"],
      [40, 401, "cold run 401.0 ms exceeds 400 ms"],
      [41, 401, "cold run 401.0 ms exceeds 400 ms; warm median 41.0 ms exceeds 40 ms"],
    ] as const)
      expect(evaluateLimit(observation(warmMs), coldMs, limit)).toMatchObject([
        { kind: "time-limit", fatal: false, confirmable: true, message },
      ]);
  });

  it("fails a cell nobody can judge, and only notes one marked pending", () => {
    expect(evaluateLimit(observation(1), 1, undefined)).toMatchObject([
      { kind: "uncalibrated", fatal: true },
    ]);
    expect(evaluateLimit(observation(1), 1, { ...limit, workload: "b".repeat(64) })).toMatchObject([
      { kind: "changed-workload", fatal: true },
    ]);
    expect(evaluateLimit(observation(1), undefined, limit)).toMatchObject([
      { kind: "missing-evidence", fatal: true },
    ]);
    expect(evaluateLimit(observation(9e9), 9e9, { pending: "why" })).toMatchObject([
      { kind: "limit-pending", fatal: false, confirmable: false, message: "why" },
    ]);
  });

  const checkedIn: BrowserPerfBaseline = parseBrowserPerfBaseline(
    JSON.parse(
      readFileSync(new URL("../packages/core/browser-perf-baseline.json", import.meta.url), "utf8"),
    ),
  );
  it.each(["next-opfs", "next-idb"] as const)("covers every nightly cell on %s", (variant) => {
    const cells = SMOKE_DATASETS.flatMap((id) => analyticsCells(analyticsDataset(id)));
    const limits = checkedIn.limits[variant]?.cells ?? {};
    expect(Object.keys(limits).sort()).toEqual(cells.map(({ id }) => id).sort());
    for (const [cell, entry] of Object.entries(limits))
      if (!isPending(entry)) expect(entry.workload, cell).toBe(browserWorkload(cell, variant));
  });

  it("refuses a limit without times, or a pending one without a reason", () => {
    const parse = (entry: unknown) =>
      parseBrowserPerfBaseline({
        schemaVersion: 2,
        limits: { "next-opfs": { cells: { "W50K/q": entry } } },
      });
    expect(() => parse({ workload, coldMs: 1 })).toThrow("warmMs must be a positive");
    expect(() => parse({ coldMs: 1, warmMs: 1 })).toThrow("workload identity");
    expect(() => parse({ pending: " " })).toThrow("must say what it waits for");
    expect(() => parse({ pending: "why", warmMs: 1 })).toThrow("has no times");
  });
});

describe("recording time limits", () => {
  const profile = "linux-x64-chromium151-ci-next-opfs";
  const run = (coldMs: number, warmMs: number, extra: object = {}): string =>
    [
      { type: "run", profile, workloads: { "W50K/q": workload, "W50K/r": workload }, ...extra },
      ...["initial", "confirm"].map((attempt) => ({
        type: "cell",
        engine: "minnow",
        attempt,
        cell: "W50K/q",
        ok: true,
        // The confirmation re-runs only flagged cells, so its times are not a fair sample.
        coldMs: attempt === "initial" ? coldMs : 9e9,
        timing: { median: attempt === "initial" ? warmMs : 9e9 },
      })),
      { type: "cell", engine: "minnow", attempt: "initial", cell: "W50K/r", ok: false },
      { type: "cell", engine: "duckdb", attempt: "initial", cell: "W50K/q", ok: true, coldMs: 1 },
    ]
      .map((record) => `${JSON.stringify(record)}\n`)
      .join("");
  const runs = [100, 110, 90, 105, 5_000].map((ms) => limitSamples("next-opfs", run(ms, ms / 10)));
  const current = new Map([
    ["W50K/q", workload],
    ["W50K/r", workload],
  ]);
  const previous = { recorded: "", cells: { "W50K/r": { pending: "why" } } };

  it("sets four times the median and keeps cells the runs did not complete", () => {
    expect(recordedLimits(previous, runs, current, "now")).toEqual({
      recorded: "now",
      cells: { "W50K/q": { workload, coldMs: 420, warmMs: 42 }, "W50K/r": { pending: "why" } },
    });
  });

  it("refuses too few runs, other workloads and runs from another profile", () => {
    expect(() =>
      recordedLimits(previous, runs.slice(0, LIMIT_MIN_RUNS - 1), current, "now"),
    ).toThrow("4 completed run(s); a limit needs 5");
    expect(() =>
      recordedLimits(previous, runs, new Map([["W50K/q", "b".repeat(64)]]), "now"),
    ).toThrow("another workload than this checkout's");
    const other = limitSamples(
      "next-opfs",
      run(100, 10, { workloads: { "W50K/q": "b".repeat(64) } }),
    );
    expect(() => recordedLimits(previous, [...runs, other], current, "now")).toThrow(
      "measured different workloads",
    );
    expect(() => limitSamples("next-idb", run(1, 1))).toThrow("come from its hosted runs");
    expect(() =>
      limitSamples("next-opfs", run(1, 1, { profile: "darwin-arm64-chromium151-next-opfs" })),
    ).toThrow("come from its hosted runs");
    expect(() => limitSamples("next-opfs", run(1, 1, { workloads: undefined }))).toThrow(
      "recorded no workload",
    );
  });
});
