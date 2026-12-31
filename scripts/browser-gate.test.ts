import { expect, it } from "vitest";
import { judge, webkitPassedSince, type Job } from "./lib/browser-gate.mts";

const job = (name: string, extra: Partial<Job> = {}): Job => ({
  name: `Real browser (${name})`,
  status: "completed",
  conclusion: "success",
  runner_id: 7,
  steps: [{}],
  ...extra,
});
const unassigned = { conclusion: "cancelled", runner_id: 0, steps: [] } as const;

it("warns only for a WebKit job cancelled before any runner took it", () => {
  const verdict = judge([
    job("chromium 1/2"),
    job("webkit 1/3", unassigned),
    job("webkit owner", unassigned),
    job("webkit site", unassigned),
    job("webkit 2/3"),
  ]);
  expect(verdict).toEqual({
    unassigned: [
      "Real browser (webkit 1/3)",
      "Real browser (webkit owner)",
      "Real browser (webkit site)",
    ],
    failed: [],
    unassignedParts: ["1/3"],
  });
});

it("fails a WebKit job that failed, ran before cancelling, or lacks runner or step data", () => {
  const failed = (extra: Partial<Job>) => judge([job("webkit 1/3", extra)]).failed;
  // A failure whose runner_id is missing must not read as never assigned.
  expect(failed({ conclusion: "failure", runner_id: null, steps: [] })).toHaveLength(1);
  expect(failed({ conclusion: "failure", runner_id: 0, steps: [] })).toHaveLength(1);
  // Cancelled mid-job: it had a runner and steps.
  expect(failed({ conclusion: "cancelled", runner_id: 12, steps: [{}, {}] })).toHaveLength(1);
  const noRunner: Job = { ...job("webkit 1/3", unassigned) };
  delete (noRunner as { runner_id?: unknown }).runner_id;
  expect(judge([noRunner]).failed).toHaveLength(1);
  expect(failed({ conclusion: "cancelled", runner_id: 0, steps: null })).toHaveLength(1);
  expect(failed({ ...unassigned, status: "in_progress" })).toHaveLength(1);
  // Other engines never get the exemption.
  expect(judge([job("firefox 2/2", unassigned)]).failed).toHaveLength(1);
  expect(judge([]).failed).toEqual(["no browser jobs found"]);
});

it("counts a WebKit pass by when the job completed, not when its run began", () => {
  const since = new Date("2026-12-10T00:00:00Z");
  const done = (at: string | null, conclusion = "success") =>
    job("webkit 2/3", { completed_at: at, conclusion });
  expect(webkitPassedSince([done("2026-12-10T01:00:00Z")], since)).toBe(true);
  expect(webkitPassedSince([done("2026-12-09T23:00:00Z")], since)).toBe(false);
  expect(webkitPassedSince([done(null)], since)).toBe(false);
  expect(webkitPassedSince([done("2026-12-10T01:00:00Z", "failure")], since)).toBe(false);
  expect(
    webkitPassedSince([job("chromium 1/2", { completed_at: "2026-12-10T01:00:00Z" })], since),
  ).toBe(false);
});
