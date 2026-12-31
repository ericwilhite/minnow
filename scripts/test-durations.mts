/**
 * Refreshes the measured durations that balance the CI test parts (scripts/test-parts.mjs).
 *
 *   gh run download <run id> --pattern 'durations-*' --dir .cache/durations/<run id>
 *   gh run view <run id> --json headSha -q .headSha > .cache/durations/<run id>/commit
 *   npm run test:durations -- .cache/durations/<older run id> .cache/durations/<newer run id>
 *
 * Each argument is one run's reports, settled in the order given, oldest first. Its `commit` file
 * names the commit the run tested.
 *
 * CI uploads one JSON report per part: `vitest-coverage-*.json` from the coverage parts,
 * `vitest-plain-*.json` from the oldest-Node parts, and `playwright-<browser>-*.json` from each
 * real-browser part. A file's time varies by half from run to run with what shares its runner,
 * so a measured file's new weight is the mean of its committed weight and this measurement, and the
 * table settles over refreshes rather than chasing one run. A file measured for the first time
 * takes its measurement; a file this refresh did not measure keeps its weight while it exists and
 * leaves the table once it is deleted. The weights only steer the split, never which files run, so
 * a stale table costs time, not coverage.
 *
 * The Vitest table also keeps what decides which files may run beside the replay campaigns
 * (`safeBesideCampaigns` in scripts/test-shards.ts), rebuilt by every refresh from its own runs
 * alone: each file's peak, the longest of its runs in this refresh that tested the file as it is
 * now (a file changed since a run's commit gets nothing from that run, and a file no run measured
 * has no peak, so it counts as unsafe); and its limits, the shortest per-test timeout in each file
 * with `CI` set, collected afresh by Vitest (a few minutes).
 */
import { execFileSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { measuredPeaks } from "./test-parts.mjs";

const root = resolve(fileURLToPath(new URL("..", import.meta.url)));
const vitestTable = join(root, "scripts/test-durations.json");
const browserTable = join(root, "scripts/browser-durations.json");

type Profile = Record<string, number>;

interface VitestReport {
  testResults: Array<{ name: string; startTime: number; endTime: number }>;
}

interface PlaywrightSuite {
  file?: string;
  suites?: PlaywrightSuite[];
  specs?: Array<{
    file: string;
    tests: Array<{ projectName: string; results: Array<{ duration: number; retry: number }> }>;
  }>;
}

interface PlaywrightReport {
  config: { rootDir: string };
  suites: PlaywrightSuite[];
}

function files(path: string): string[] {
  if (!statSync(path).isDirectory()) return [path];
  return readdirSync(path).flatMap((name) => files(join(path, name)));
}

/** Repository-relative with forward slashes, whatever machine wrote the report. */
function repositoryPath(path: string): string {
  const posix = path.split("\\").join("/");
  // CI checkouts live at /home/runner/work/minnow/minnow/; local ones anywhere.
  for (const marker of ["/packages/", "/scripts/", "/apps/"]) {
    const at = posix.indexOf(marker);
    if (at >= 0) return posix.slice(at + 1);
  }
  return relative(root, path).split("\\").join("/");
}

/** Each test file's shortest per-test limit as CI runs it, from Vitest's own collection. */
async function collectLimits(): Promise<Profile> {
  process.env.CI ??= "true";
  const { createVitest } = await import("vitest/node");
  const vitest = await createVitest("test", { root, watch: false, run: false }, {});
  try {
    const { testModules } = await vitest.collect();
    const limits: Profile = {};
    for (const module of testModules) {
      let least = Infinity;
      for (const test of module.children.allTests())
        least = Math.min(least, test.options.timeout ?? Infinity);
      const key = relative(root, module.moduleId).split("\\").join("/");
      if (Number.isFinite(least)) limits[key] = Math.min(limits[key] ?? Infinity, least);
    }
    return sorted(limits);
  } finally {
    await vitest.close();
  }
}

/** The committed profile updated with a refresh's measurements (see the header). */
function settle(committed: Profile | undefined, measured: Profile): Profile {
  const next: Profile = {};
  for (const [file, weight] of Object.entries(committed ?? {}))
    if (!(file in measured) && existsSync(join(root, file))) next[file] = weight;
  for (const [file, weight] of Object.entries(measured)) {
    const before = committed?.[file];
    next[file] = before === undefined ? weight : Math.round((before + weight) / 2);
  }
  return sorted(next);
}

function sorted(profile: Profile): Profile {
  return Object.fromEntries(Object.entries(profile).sort(([a], [b]) => (a < b ? -1 : 1)));
}

function addPlaywright(suite: PlaywrightSuite, dir: string, into: Map<string, Profile>): void {
  for (const spec of suite.specs ?? [])
    for (const test of spec.tests) {
      // The first attempt: a retry is a flaky sample the reporter already fails on.
      const first = test.results.find((result) => result.retry === 0);
      if (first === undefined) continue;
      const profile = into.get(test.projectName) ?? {};
      const key = repositoryPath(join(dir, spec.file));
      profile[key] = (profile[key] ?? 0) + Math.round(first.duration);
      into.set(test.projectName, profile);
    }
  for (const child of suite.suites ?? []) addPlaywright(child, dir, into);
}

const runs = process.argv.slice(2);
if (runs.length === 0) {
  console.error("usage: npm run test:durations -- <run directory>... (oldest first)");
  process.exit(2);
}

/** Files this checkout changed since `commit`: a run of that commit measured other versions. */
function changedSince(commit: string): Set<string> {
  const out = execFileSync("git", ["diff", "--name-only", "-z", commit, "--"], {
    cwd: root,
    encoding: "utf8",
  });
  return new Set(out.split("\0").filter((path) => path !== ""));
}

const vitestRuns: Array<Map<string, Profile>> = [];
const browserRuns: Array<Map<string, Profile>> = [];
const conformanceBrowserRuns: Array<Map<string, Profile>> = [];
/** Per profile, each run's measurements and the files it measured in another version. */
const samples = new Map<string, Array<{ measured: Profile; stale: Set<string> }>>();
for (const run of runs) {
  const commitFile = join(run, "commit");
  if (!existsSync(commitFile)) {
    console.error(`${run}: no commit file naming the commit this run tested (see the header)`);
    process.exit(2);
  }
  const stale = changedSince(readFileSync(commitFile, "utf8").trim());
  const vitest = new Map<string, Profile>();
  const browsers = new Map<string, Profile>();
  const conformanceBrowsers = new Map<string, Profile>();
  for (const input of files(run).filter((path) => path.endsWith(".json"))) {
    const name = input.split(/[\\/]/u).at(-1) ?? "";
    const report = JSON.parse(readFileSync(input, "utf8")) as unknown;
    const profile = /^vitest-(coverage|plain)-/u.exec(name)?.[1];
    if (profile !== undefined) {
      const into = vitest.get(profile) ?? {};
      for (const file of (report as VitestReport).testResults)
        into[repositoryPath(file.name)] = Math.max(0, Math.round(file.endTime - file.startTime));
      vitest.set(profile, into);
    } else if (name.startsWith("playwright-conformance-")) {
      const { config, suites } = report as PlaywrightReport;
      for (const suite of suites) addPlaywright(suite, config.rootDir, conformanceBrowsers);
    } else if (name.startsWith("playwright-")) {
      const { config, suites } = report as PlaywrightReport;
      for (const suite of suites) addPlaywright(suite, config.rootDir, browsers);
    } else if (name !== "commit")
      console.warn(`skipping ${input}: not a vitest-* or playwright-* report`);
  }
  vitestRuns.push(vitest);
  for (const [profile, measured] of vitest)
    samples.set(profile, [...(samples.get(profile) ?? []), { measured, stale }]);
  browserRuns.push(browsers);
  conformanceBrowserRuns.push(conformanceBrowsers);
}

const peaks = new Map([...samples].map(([profile, runs]) => [profile, measuredPeaks(runs)]));
if (peaks.size > 0) {
  const table = JSON.parse(readFileSync(vitestTable, "utf8")) as {
    peaks?: Record<string, Profile>;
    limits?: Profile;
  } & Record<string, Profile>;
  for (const vitest of vitestRuns)
    for (const [profile, measured] of vitest) table[profile] = settle(table[profile], measured);
  // Both profiles every time: one this refresh did not measure has no peaks, so nothing in it
  // counts as safe beside a campaign until a refresh measures it.
  table.peaks = {
    coverage: sorted(peaks.get("coverage") ?? {}),
    plain: sorted(peaks.get("plain") ?? {}),
  };
  console.log("collecting each file's per-test limits (a few minutes)");
  table.limits = await collectLimits();
  writeFileSync(vitestTable, `${JSON.stringify(table, null, 2)}\n`);
  for (const [profile, peak] of peaks)
    console.log(`vitest ${profile}: peaks for ${String(Object.keys(peak).length)} current files`);
}
if (
  browserRuns.some((browsers) => browsers.size > 0) ||
  conformanceBrowserRuns.some((browsers) => browsers.size > 0)
) {
  const table = JSON.parse(readFileSync(browserTable, "utf8")) as {
    conformance?: Record<string, Profile>;
  } & Record<string, Profile | Record<string, Profile>>;
  for (const browsers of browserRuns)
    for (const [browser, measured] of browsers)
      table[browser] = settle(table[browser] as Profile | undefined, measured);
  if (conformanceBrowserRuns.some((browsers) => browsers.size > 0)) {
    const conformanceTable = (table.conformance ??= {});
    for (const browsers of conformanceBrowserRuns)
      for (const [browser, measured] of browsers)
        conformanceTable[browser] = settle(conformanceTable[browser], measured);
  }
  writeFileSync(browserTable, `${JSON.stringify(table, null, 2)}\n`);
}
