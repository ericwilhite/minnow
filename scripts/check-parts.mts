/**
 * Proves a split run ran everything exactly once: the union of what CI's parts actually ran
 * equals what one unsplit run would run, with nothing twice.
 *
 *   vite-node scripts/check-parts.mts vitest <dir of vitest JSON reports> [vitest args...]
 *   vite-node scripts/check-parts.mts plan <selection.json> <dir of vitest JSON reports>
 *   vite-node scripts/check-parts.mts playwright <browser> <dir of Playwright JSON reports> [parts]
 *
 * The parts choose their files by measured duration (scripts/test-parts.mjs); every part must
 * compute the same assignment, so anything that differs between them (an environment variable
 * set on one matrix entry, a file list that differs) silently skips or repeats work while every
 * part passes. This reads the reports the parts uploaded, which list what each one ran, and
 * compares them with the runner's own listing of the unsplit run. Run it after the parts.
 */
import { execFileSync } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = resolve(fileURLToPath(new URL("..", import.meta.url)));

function reports(dir: string): string[] {
  if (!statSync(dir).isDirectory()) return [dir];
  return readdirSync(dir).flatMap((name) => reports(join(dir, name)));
}

/** Repository-relative with forward slashes, whatever machine wrote the path. */
function repositoryPath(path: string): string {
  const posix = path.split("\\").join("/");
  for (const marker of ["/packages/", "/scripts/", "/apps/"]) {
    const at = posix.indexOf(marker);
    if (at >= 0) return posix.slice(at + 1);
  }
  return relative(root, path).split("\\").join("/");
}

function compare(what: string, expected: readonly string[], ran: readonly string[]): string[] {
  const problems: string[] = [];
  const counts = new Map<string, number>();
  for (const item of ran) counts.set(item, (counts.get(item) ?? 0) + 1);
  const wanted = new Set(expected);
  for (const item of wanted) if (!counts.has(item)) problems.push(`${what} never ran: ${item}`);
  for (const [item, count] of counts) {
    if (!wanted.has(item)) problems.push(`${what} ran but is not in the unsplit run: ${item}`);
    if (count > 1) problems.push(`${what} ran ${String(count)} times: ${item}`);
  }
  return problems;
}

/** What the Vitest reports in `dir` say ran, repository-relative, once per report entry. */
function vitestRan(dir: string): string[] {
  return reports(dir)
    .filter((path) => path.endsWith(".json"))
    .flatMap(
      (path) =>
        (JSON.parse(readFileSync(path, "utf8")) as { testResults: Array<{ name: string }> })
          .testResults,
    )
    .map((result) => repositoryPath(result.name));
}

/**
 * A pull request's affected-test parts against the plan they split: the selected files in
 * `selection.json` themselves, not a fresh listing, which would silently drop a planned file
 * that no longer matches anything.
 */
function checkPlan(selection: string, dir: string): string[] {
  const { files } = JSON.parse(readFileSync(selection, "utf8")) as { files: string[] };
  const ran = vitestRan(dir);
  console.log(`plan: ${String(files.length)} files selected, ${String(ran.length)} run`);
  return compare("selected test file", files, ran);
}

function checkVitest(dir: string, args: readonly string[]): string[] {
  // `--json=<file>`, not a bare `--json`: Vitest takes the argument after a bare `--json` as the
  // file to write, so a file filter there would be overwritten with the listing.
  const scratch = mkdtempSync(join(tmpdir(), "minnow-parts-"));
  const out = join(scratch, "listing.json");
  let listing: Array<{ file: string; projectName?: string }>;
  try {
    execFileSync("pnpm", ["exec", "vitest", "list", "--filesOnly", `--json=${out}`, ...args], {
      cwd: root,
      stdio: ["ignore", "ignore", "inherit"],
    });
    listing = JSON.parse(readFileSync(out, "utf8")) as typeof listing;
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
  const expected = listing.map((entry) => repositoryPath(entry.file));
  const ran = vitestRan(dir);
  console.log(`vitest: ${String(expected.length)} files listed, ${String(ran.length)} run`);
  return compare("test file", expected, ran);
}

interface Suite {
  title?: string;
  suites?: Suite[];
  specs?: Array<{
    title: string;
    file: string;
    line: number;
    tests: Array<{ projectName: string }>;
  }>;
}

function playwrightTests(
  report: { config: { rootDir: string }; suites: Suite[] },
  browser: string,
) {
  const out: string[] = [];
  const walk = (suite: Suite, path: readonly string[]) => {
    const here = suite.title === undefined ? path : [...path, suite.title];
    for (const spec of suite.specs ?? [])
      for (const test of spec.tests)
        if (test.projectName === browser)
          out.push(
            `${repositoryPath(join(report.config.rootDir, spec.file))}:${String(spec.line)} ${[...here.slice(1), spec.title].join(" > ")}`,
          );
    for (const child of suite.suites ?? []) walk(child, here);
  };
  for (const suite of report.suites) walk(suite, []);
  return out;
}

/**
 * `parts` limits the expected list to what those parts were assigned (`1/3 3/3`), for a run where
 * some parts never got a runner; empty means the whole unsplit run.
 */
function checkPlaywright(browser: string, dir: string, parts: readonly string[] = []): string[] {
  const listFor = (part: string | undefined) => {
    const env: NodeJS.ProcessEnv = { ...process.env, MINNOW_BROWSER: browser };
    if (part === undefined) delete env.MINNOW_BROWSER_PART;
    else env.MINNOW_BROWSER_PART = part;
    return listPlaywright(browser, env);
  };
  const expected = parts.length === 0 ? listFor(undefined) : parts.flatMap((part) => listFor(part));
  const ran = reports(dir)
    .filter((path) => path.endsWith(".json"))
    .flatMap((path) =>
      playwrightTests(
        JSON.parse(readFileSync(path, "utf8")) as { config: { rootDir: string }; suites: Suite[] },
        browser,
      ),
    );
  console.log(
    `playwright ${browser}${parts.length === 0 ? "" : ` (parts ${parts.join(", ")})`}: ` +
      `${String(expected.length)} tests listed, ${String(ran.length)} run`,
  );
  return compare(`${browser} test`, expected, ran);
}

function listPlaywright(browser: string, env: NodeJS.ProcessEnv): string[] {
  const listing = JSON.parse(
    execFileSync(
      "pnpm",
      [
        "exec",
        "playwright",
        "test",
        "--config",
        "playwright.library.config.ts",
        "--project",
        browser,
        "--list",
        "--reporter=json",
      ],
      { cwd: root, encoding: "utf8", env, maxBuffer: 64 << 20 },
    ),
  ) as { config: { rootDir: string }; suites: Suite[] };
  return playwrightTests(listing, browser);
}

const [mode, ...rest] = process.argv.slice(2);
let problems: string[];
if (mode === "vitest" && rest[0] !== undefined) problems = checkVitest(rest[0], rest.slice(1));
else if (mode === "plan" && rest[0] !== undefined && rest[1] !== undefined)
  problems = checkPlan(rest[0], rest[1]);
else if (mode === "playwright" && rest[0] !== undefined && rest[1] !== undefined)
  problems = checkPlaywright(rest[0], rest[1], rest.slice(2));
else {
  console.error(
    "usage: check-parts.mts vitest <reports> [vitest args] | plan <selection.json> <reports> | playwright <browser> <reports>",
  );
  process.exit(2);
}
for (const problem of problems) console.error(problem);
if (problems.length > 0) process.exit(1);
console.log("every part's work ran exactly once");
