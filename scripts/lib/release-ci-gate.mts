/**
 * Verifies that a triggering `CI` workflow run on `main` executed and passed every exhaustive
 * release conformance job before `release.yml` is allowed to publish to npm.
 *
 * Moving release conformance into `ci.yml` (running in parallel with the rest of `main` CI when
 * unpublished versions are detected) eliminates the serial 40–60 minute post-merge wait in
 * `release.yml`, while this verifier preserves the strict guarantee that nothing can ever publish
 * without all SQL, simulator, and three-browser conformance suites passing on that exact commit.
 */

export interface WorkflowJob {
  readonly name: string;
  readonly status?: string;
  readonly conclusion?: string | null;
  readonly run_attempt?: number;
}

/** Exact job names that `ci.yml` must pass on `main` whenever unpublished versions exist. */
export const REQUIRED_RELEASE_CI_JOBS: readonly string[] = [
  "Release SQL and simulator conformance",
  "Release browser conformance (chromium 1/2)",
  "Release browser conformance (chromium 2/2)",
  "Release browser conformance (firefox 1/2)",
  "Release browser conformance (firefox 2/2)",
  "Release browser conformance (webkit 1/2)",
  "Release browser conformance (webkit 2/2)",
  "Release conformance gate",
];

export interface ReleaseCiVerdict {
  readonly ok: boolean;
  readonly missing: readonly string[];
  readonly failed: readonly string[];
}

/**
 * Selects the latest attempt per job name (so rerunning a failed shard carries earlier successes
 * forward, matching GitHub Actions' own run-attempt semantics) and verifies every required release
 * conformance job completed with `conclusion === "success"`.
 */
export function verifyReleaseCiJobs(
  jobs: readonly WorkflowJob[],
  required: readonly string[] = REQUIRED_RELEASE_CI_JOBS,
): ReleaseCiVerdict {
  const latest = new Map<string, WorkflowJob>();
  for (const job of jobs) {
    const prev = latest.get(job.name);
    const prevAttempt = prev?.run_attempt ?? 0;
    const nextAttempt = job.run_attempt ?? 0;
    if (prev === undefined || nextAttempt >= prevAttempt) {
      latest.set(job.name, job);
    }
  }

  const missing: string[] = [];
  const failed: string[] = [];
  for (const name of required) {
    const job = latest.get(name);
    if (job === undefined) {
      missing.push(name);
    } else if (job.status !== "completed" || job.conclusion !== "success") {
      failed.push(`${name}: status=${String(job.status)} conclusion=${String(job.conclusion)}`);
    }
  }

  return {
    ok: missing.length === 0 && failed.length === 0,
    missing,
    failed,
  };
}
