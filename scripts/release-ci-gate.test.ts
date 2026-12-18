import { describe, expect, it } from "vitest";
import {
  REQUIRED_RELEASE_CI_JOBS,
  verifyReleaseCiJobs,
  type WorkflowJob,
} from "./lib/release-ci-gate.mts";

const okJob = (name: string, attempt = 1): WorkflowJob => ({
  name,
  status: "completed",
  conclusion: "success",
  run_attempt: attempt,
});

describe("verifyReleaseCiJobs", () => {
  it("passes when every required release conformance job succeeded", () => {
    const jobs = REQUIRED_RELEASE_CI_JOBS.map((name) => okJob(name));
    expect(verifyReleaseCiJobs(jobs)).toEqual({ ok: true, missing: [], failed: [] });
  });

  it("uses the latest attempt per job name across reruns", () => {
    const jobs: WorkflowJob[] = [
      ...REQUIRED_RELEASE_CI_JOBS.map((name) => okJob(name, 1)),
      {
        name: "Release browser conformance (webkit 2/2)",
        status: "completed",
        conclusion: "cancelled",
        run_attempt: 1,
      },
      okJob("Release browser conformance (webkit 2/2)", 2),
    ];
    expect(verifyReleaseCiJobs(jobs)).toEqual({ ok: true, missing: [], failed: [] });

    // A later failed attempt overrides an earlier success.
    const regressed: WorkflowJob[] = [
      ...REQUIRED_RELEASE_CI_JOBS.map((name) => okJob(name, 1)),
      {
        name: "Release browser conformance (webkit 2/2)",
        status: "completed",
        conclusion: "failure",
        run_attempt: 2,
      },
    ];
    const verdict = verifyReleaseCiJobs(regressed);
    expect(verdict.ok).toBe(false);
    expect(verdict.failed).toHaveLength(1);
  });

  it("rejects missing, skipped, cancelled, or in-progress release conformance jobs", () => {
    const missingOne = REQUIRED_RELEASE_CI_JOBS.slice(1).map((name) => okJob(name));
    expect(verifyReleaseCiJobs(missingOne)).toEqual({
      ok: false,
      missing: [REQUIRED_RELEASE_CI_JOBS[0]],
      failed: [],
    });

    const skippedOne = REQUIRED_RELEASE_CI_JOBS.map((name, i) =>
      i === 0 ? { name, status: "completed", conclusion: "skipped", run_attempt: 1 } : okJob(name),
    );
    const verdict = verifyReleaseCiJobs(skippedOne);
    expect(verdict.ok).toBe(false);
    expect(verdict.missing).toEqual([]);
    expect(verdict.failed[0]).toContain("conclusion=skipped");
  });
});
