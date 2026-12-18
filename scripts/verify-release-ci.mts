/**
 * CLI used by `.github/workflows/release.yml` to verify that the triggering `CI` run on `main`
 * passed every required release conformance job before `publish` runs.
 *
 *   vite-node scripts/verify-release-ci.mts --run-id <workflow_run.id>
 */
import { execFileSync } from "node:child_process";
import { verifyReleaseCiJobs, type WorkflowJob } from "./lib/release-ci-gate.mts";

const argv = process.argv.slice(2);
const runIdIndex = argv.indexOf("--run-id");
const runId = runIdIndex >= 0 ? (argv[runIdIndex + 1] ?? "") : "";
const repo = process.env.GITHUB_REPOSITORY ?? "";

if (!runId || !repo) {
  console.error(
    "usage: verify-release-ci.mts --run-id <workflow_run.id> (needs GITHUB_REPOSITORY)",
  );
  process.exit(2);
}

const pages = JSON.parse(
  execFileSync(
    "gh",
    [
      "api",
      "--paginate",
      "--slurp",
      `repos/${repo}/actions/runs/${runId}/jobs?filter=all&per_page=100`,
    ],
    { encoding: "utf8", maxBuffer: 256 << 20 },
  ),
) as Array<{ jobs: WorkflowJob[] }>;

const jobs = pages.flatMap((page) => page.jobs);
const verdict = verifyReleaseCiJobs(jobs);

if (!verdict.ok) {
  for (const name of verdict.missing) {
    console.error(`::error::Triggering CI run ${runId} is missing required release job: ${name}`);
  }
  for (const item of verdict.failed) {
    console.error(`::error::Triggering CI run ${runId} did not pass required release job: ${item}`);
  }
  process.exit(1);
}

console.log(`Verified all required release conformance jobs passed in triggering CI run ${runId}.`);
