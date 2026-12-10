/**
 * How CI's `Real browsers` check judges the browser jobs (scripts/browser-gate.mts).
 *
 * Hosted macOS capacity sometimes never assigns a runner to a WebKit job; GitHub then cancels it
 * with no runner and no steps. Only that warns. Anything else that is not a success fails,
 * including a job whose runner or steps are missing from the API's answer.
 */

/** A job as the GitHub Actions jobs API returns it; only the fields used here. */
export interface Job {
  readonly name: string;
  readonly status?: string;
  readonly conclusion?: string | null;
  readonly runner_id?: number | null;
  readonly steps?: readonly unknown[] | null;
  readonly completed_at?: string | null;
}

const WEBKIT = /^Real browser \(webkit /u;

/** A WebKit job GitHub cancelled before any runner took it. */
export function neverAssigned(job: Job): boolean {
  return (
    WEBKIT.test(job.name) &&
    job.status === "completed" &&
    job.conclusion === "cancelled" &&
    job.runner_id === 0 &&
    Array.isArray(job.steps) &&
    job.steps.length === 0
  );
}

export interface Verdict {
  /** WebKit jobs never assigned a runner: warned about, not failed. */
  readonly unassigned: readonly string[];
  /** Jobs that fail the check, with their conclusion. */
  readonly failed: readonly string[];
  /** The library parts (`1/3`) among the unassigned, whose completeness cannot be checked. */
  readonly unassignedParts: readonly string[];
  /** Whether a WebKit job passed in this run. */
  readonly webkitPassed: boolean;
}

export function judge(jobs: readonly Job[]): Verdict {
  const browsers = jobs.filter((job) => job.name.startsWith("Real browser ("));
  const unassigned = browsers.filter(neverAssigned);
  const failed = browsers
    .filter((job) => job.conclusion !== "success" && !neverAssigned(job))
    .map((job) => `${job.name}: ${String(job.conclusion)}`);
  if (browsers.length === 0) failed.push("no browser jobs found");
  return {
    unassigned: unassigned.map((job) => job.name),
    failed,
    unassignedParts: unassigned.flatMap((job) => /(\d+\/\d+)\)$/u.exec(job.name)?.[1] ?? []),
    webkitPassed: browsers.some((job) => WEBKIT.test(job.name) && job.conclusion === "success"),
  };
}

/** Whether any of these jobs is a WebKit job that passed at or after `since`. */
export function webkitPassedSince(jobs: readonly Job[], since: Date): boolean {
  return jobs.some(
    (job) =>
      WEBKIT.test(job.name) &&
      job.conclusion === "success" &&
      typeof job.completed_at === "string" &&
      Date.parse(job.completed_at) >= since.getTime(),
  );
}
