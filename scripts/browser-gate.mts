/**
 * CI's `Real browsers` check (`.github/workflows/ci.yml`): judges this run's browser jobs with
 * scripts/lib/browser-gate.mts, and on main fails when no WebKit job has passed on main in 24 hours.
 *
 *   vite-node scripts/browser-gate.mts
 *
 * Needs GH_TOKEN, GITHUB_REPOSITORY, GITHUB_RUN_ID and GITHUB_REF. Writes `webkit_parts`, the
 * WebKit library parts that ran (space-separated), to GITHUB_OUTPUT for the completeness check.
 */
import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { judge, webkitPassedSince, type Job } from "./lib/browser-gate.mts";

const repo = process.env.GITHUB_REPOSITORY ?? "";
const runId = process.env.GITHUB_RUN_ID ?? "";

function api<T>(path: string): T[] {
  const pages = JSON.parse(
    execFileSync("gh", ["api", "--paginate", "--slurp", path], {
      encoding: "utf8",
      maxBuffer: 256 << 20,
    }),
  ) as T[];
  return pages;
}

const jobsOf = (run: string, filter: "latest" | "all") =>
  api<{ jobs: Job[] }>(
    `repos/${repo}/actions/runs/${run}/jobs?filter=${filter}&per_page=100`,
  ).flatMap((page) => page.jobs);

const output = (line: string) => {
  if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `${line}\n`);
};
const summary = (line: string) => {
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${line}\n`);
};

const jobs = jobsOf(runId, "latest");
for (const job of jobs.filter((j) => j.name.startsWith("Real browser (")))
  console.log(
    `${job.name}: ${String(job.status)} ${String(job.conclusion)} (runner ${String(job.runner_id)}, ${String(job.steps?.length)} steps)`,
  );
const verdict = judge(jobs);
const allParts = ["1/3", "2/3", "3/3"];
output(`webkit_parts=${allParts.filter((p) => !verdict.unassignedParts.includes(p)).join(" ")}`);
if (verdict.unassigned.length > 0) {
  const names = verdict.unassigned.join(", ");
  console.log(`::warning::WebKit not run, no macOS runner was assigned: ${names}`);
  summary(`### ⚠️ WebKit did not run: no macOS runner was assigned (${names})`);
}
if (verdict.failed.length > 0) {
  console.error(`Failed: ${verdict.failed.join(", ")}`);
  process.exit(1);
}

// On main, Safari coverage may skip a run for capacity but not lapse for a day. Every pass,
// this run's included, counts by when its job completed: a rerun carries old successes forward.
const since = new Date(Date.now() - 24 * 3600_000);
if (process.env.GITHUB_REF === "refs/heads/main" && !webkitPassedSince(jobs, since)) {
  // GitHub reruns a run up to 30 days after it was created, so a job that passed in the window can
  // belong to a run that old; a run's updated_at moves when any attempt ends, so only runs updated
  // in the window are read job by job.
  const created = new Date(Date.now() - 31 * 24 * 3600_000).toISOString().slice(0, 19) + "Z";
  const runs = api<{
    workflow_runs: Array<{ id: number; event: string; updated_at: string }>;
  }>(`repos/${repo}/actions/workflows/ci.yml/runs?branch=main&created=>=${created}&per_page=100`)
    .flatMap((page) => page.workflow_runs)
    .filter(
      (run) =>
        (run.event === "push" || run.event === "workflow_dispatch") &&
        Date.parse(run.updated_at) >= since.getTime(),
    );
  const found = runs.find((run) => webkitPassedSince(jobsOf(String(run.id), "all"), since));
  if (found === undefined) {
    console.error(
      `::error::No WebKit job has passed on main in the last 24 hours (${String(runs.length)} main runs updated in that window checked).`,
    );
    process.exit(1);
  }
  console.log(`WebKit last passed on main within 24 hours, in run ${String(found.id)}`);
}
