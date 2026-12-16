/**
 * CLI for PR and pre-push gate planning (`scripts/lib/pr-gate.mts`).
 *
 *   pnpm exec vite-node scripts/pr-gate.mts --base HEAD^1 --github-output
 *   pnpm exec vite-node scripts/pr-gate.mts --base origin/main --json
 */
import { execFileSync } from "node:child_process";
import { appendFileSync, existsSync, readFileSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { planPrGate } from "./lib/pr-gate.mts";

const root = resolve(fileURLToPath(new URL("..", import.meta.url)));
const argv = process.argv.slice(2).filter((arg) => arg !== "--");

function optionValue(name: string): string | undefined {
  const index = argv.indexOf(name);
  return index >= 0 ? argv[index + 1] : undefined;
}

const baseRef = optionValue("--base") ?? process.env.MINNOW_FAST_BASE ?? "origin/main";
const labelsRaw = optionValue("--labels") ?? process.env.MINNOW_PR_LABELS ?? "";
const labels = labelsRaw
  .split(",")
  .map((entry) => entry.trim())
  .filter((entry) => entry.length > 0);
const writeGithubOutput = argv.includes("--github-output");
const emitJson = argv.includes("--json");

function git(...args: string[]): string {
  return execFileSync("git", args, { cwd: root, encoding: "utf8", maxBuffer: 64 << 20 });
}

const splitPaths = (output: string) => output.split("\0").filter((entry) => entry !== "");

let base: string;
try {
  base = git("merge-base", baseRef, "HEAD").trim();
} catch {
  console.error(`pr-gate: no merge base with ${baseRef}.`);
  process.exit(2);
}

const changedFiles = [
  ...new Set([
    ...splitPaths(git("diff", "--no-renames", "--name-only", "-z", base)),
    ...splitPaths(git("ls-files", "--others", "--exclude-standard", "-z")),
  ]),
].sort();

const readAtBase = (file: string): string | null => {
  try {
    return git("show", `${base}:${file}`);
  } catch {
    return null;
  }
};

const readCurrent = (file: string): string | null => {
  const full = resolve(root, file);
  return existsSync(full) ? readFileSync(full, "utf8") : null;
};

const plan = planPrGate({ changedFiles, readAtBase, readCurrent, labels });

if (writeGithubOutput && process.env.GITHUB_OUTPUT) {
  const lines = [
    `release_pr=${plan.releasePr ? "true" : "false"}`,
    `full_ci=${plan.fullCi ? "true" : "false"}`,
    `run_site_browser=${plan.runSiteBrowser ? "true" : "false"}`,
    `run_consumer_smoke=${plan.runConsumerSmoke ? "true" : "false"}`,
    `coverage_packages=${JSON.stringify(plan.coveragePackages)}`,
  ];
  appendFileSync(process.env.GITHUB_OUTPUT, `${lines.join("\n")}\n`);
}

if (writeGithubOutput && process.env.GITHUB_STEP_SUMMARY) {
  const mode = plan.releasePr
    ? "Release PR (full main gate + release preflight + release conformance)"
    : plan.fullCi
      ? "Full CI PR (full main gate)"
      : "Affected PR lane + full static parity";
  const lines = [`### Gate mode: ${mode}`];
  if (plan.fullCiTriggers.length > 0) {
    lines.push("Escalated because:");
    for (const trigger of plan.fullCiTriggers) lines.push(`- ${trigger}`);
  } else {
    const extras: string[] = [];
    if (plan.coveragePackages.length > 0)
      extras.push(`per-package coverage (${plan.coveragePackages.join(", ")})`);
    if (plan.runSiteBrowser) extras.push("Chromium site browser tests");
    if (plan.runConsumerSmoke) extras.push("packed consumer smoke");
    if (extras.length > 0) lines.push(`Targeted PR parity gates: ${extras.join(", ")}.`);
  }
  appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${lines.join("\n")}\n\n`);
}

if (emitJson) {
  process.stdout.write(`${JSON.stringify({ ...plan, changedFiles })}\n`);
} else {
  const mode = plan.releasePr ? "release" : plan.fullCi ? "full-ci" : "affected";
  console.log(
    `pr-gate: mode=${mode} site=${String(plan.runSiteBrowser)} consumer=${String(plan.runConsumerSmoke)} coverage=[${plan.coveragePackages.join(",")}]`,
  );
}
