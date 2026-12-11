/**
 * Proves one change quickly: the static checks plus only the unit tests the change can affect.
 *
 *   npm run check:fast                     # against the merge base with origin/main
 *   npm run check:fast -- --base <ref>     # against another base
 *   npm run check:fast -- --list           # build, print the selected tests and why, run none
 *   npm run check:fast -- --shard=1/2      # any other argument goes to vitest
 *   --skip-tests, --skip-static            # only one half (CI runs them as separate jobs)
 *   --emit <file>, --selection <file>      # select once, run the tests elsewhere (CI)
 *
 * Changed files are the commits since the base plus the working tree, including untracked files.
 * It builds the packages incrementally (tests import their `dist/`), then runs, side by side:
 * version check, Prettier and ESLint on the changed files, the whole typecheck, and the affected
 * unit tests (scripts/lib/affected-tests.mts says how a test counts as affected).
 *
 * This is the pre-merge fast path, not the whole gate. Lint sees only the changed files (the
 * whole repository when the lint configuration or a global input changed), coverage floors are not
 * judged, and the browser, oldest-Node and latency suites do not run. CI's whole gate, on every
 * push to main and on dispatch (`.github/workflows/ci.yml`), runs all of them; `npm run check`
 * runs the whole unit suite with coverage locally.
 */
import { execFileSync, spawn } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir, totalmem } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { ESLint } from "eslint";
import { createVitest } from "vitest/node";
import {
  isGlobalInput,
  onlyScriptsChanged,
  REACH,
  reachChange,
  type ReachChange,
  selectTests,
  type Selection,
  testNodes,
} from "./lib/affected-tests.mts";
import { pruneStaleOutputs } from "./lib/stale-output.mts";
import { durations } from "./test-shards.ts";
import { defaultWeight } from "./test-parts.mjs";

const root = resolve(fileURLToPath(new URL("..", import.meta.url)));

// Its own flags; any other argument goes to Vitest.
const argv = process.argv.slice(2).filter((arg) => arg !== "--");
const valued = new Set(["--base", "--emit", "--selection"]);
const flags = new Set(["--list", "--skip-tests", "--skip-static", "--prepared"]);
const own: string[] = [];
const vitestArgs: string[] = [];
for (let i = 0; i < argv.length; i += 1) {
  const arg = argv[i] ?? "";
  if (valued.has(arg)) own.push(arg, argv[(i += 1)] ?? "");
  else if (flags.has(arg)) own.push(arg);
  else vitestArgs.push(arg);
}
const listOnly = own.includes("--list");
/** Writes the selection to this file and runs nothing (CI's planning job; the selecting child). */
const emitAt = own.indexOf("--emit");
/** Runs the selection a `--emit` wrote instead of selecting again (CI's test parts). */
const selectionAt = own.indexOf("--selection");
const skipTests = own.includes("--skip-tests");
const skipStatic = own.includes("--skip-static");
const baseAt = own.indexOf("--base");
const baseArg = baseAt >= 0 ? own[baseAt + 1] : process.env.MINNOW_FAST_BASE;

function git(...args: string[]): string {
  return execFileSync("git", args, { cwd: root, encoding: "utf8", maxBuffer: 64 << 20 });
}

/** NUL-separated, so paths come back verbatim (no quoting of `café`, no trimmed spaces). */
const paths = (output: string) => output.split("\0").filter((path) => path !== "");

// A given selection needs no diff: a CI test part may not have the base at all. The static
// checks do need it, so a replay runs only the tests.
const replay = selectionAt >= 0;
if (replay && !skipStatic) {
  console.error("check:fast: --selection runs only tests; pass --skip-static with it.");
  process.exit(2);
}
const base = ((): string => {
  if (replay) return "";
  const ref = baseArg ?? "origin/main";
  try {
    return git("merge-base", ref, "HEAD").trim();
  } catch {
    console.error(
      `check:fast: no merge base with ${ref}. Fetch it (git fetch origin main) or pass --base <ref>.`,
    );
    process.exit(2);
  }
})();
const changed = replay
  ? []
  : [
      ...new Set([
        ...paths(git("diff", "--no-renames", "--name-only", "-z", base)),
        ...paths(git("ls-files", "--others", "--exclude-standard", "-z")),
      ]),
    ].sort();
if (emitAt < 0 && !replay)
  console.log(`check:fast: ${String(changed.length)} changed files since ${base.slice(0, 10)}`);

const started = Date.now();
const seconds = () => `${((Date.now() - started) / 1000).toFixed(0)}s`;

interface Result {
  readonly name: string;
  readonly code: number;
  readonly output: string;
}

/**
 * The package build and the type-aware tools outgrow Node's default heap, which is about 2 GiB on
 * an 8 GiB machine (the build ran out of memory there). Keep a heap size the caller chose.
 */
const childEnv = /--max[-_]old[-_]space[-_]size/u.test(process.env.NODE_OPTIONS ?? "")
  ? process.env
  : {
      ...process.env,
      NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --max-old-space-size=4096`.trim(),
    };

/** Runs a command, buffering its output unless `live`, so parallel steps do not interleave. */
function run(name: string, command: string, args: readonly string[], live = false) {
  return new Promise<Result>((done) => {
    const child = spawn(command, args, {
      cwd: root,
      stdio: live ? "inherit" : ["ignore", "pipe", "pipe"],
      env: childEnv,
    });
    let output = "";
    child.stdout?.on("data", (chunk: Buffer) => (output += chunk.toString()));
    child.stderr?.on("data", (chunk: Buffer) => (output += chunk.toString()));
    child.on("close", (code) => {
      console.log(`check:fast: ${name} ${code === 0 ? "passed" : "FAILED"} at ${seconds()}`);
      done({ name, code: code ?? 1, output });
    });
  });
}

// Tests import the packages through their built entry points, and the console snippet tests read
// the declaration bundle generated from them.
// Before selecting too: the graph runs through `dist/`, and a missing or stale build hides edges.
// A replayed selection was planned against a build already; its tests still need one.
if (!own.includes("--prepared")) {
  // The build is incremental and keeps output whose source is gone (a deleted file, or another
  // branch's); packing and tests would then load it.
  const pruned = pruneStaleOutputs(root);
  if (pruned.length > 0)
    console.log(`check:fast: removed ${String(pruned.length)} built files with no source left`);
  const prepared = await run("build", "npm", ["run", "test:prepare"]);
  if (prepared.code !== 0) {
    process.stdout.write(prepared.output);
    process.exit(1);
  }
}

const atBase = (file: string): string | null => {
  try {
    return git("show", `${base}:${file}`);
  } catch {
    return null;
  }
};
const inert = new Set(
  changed.filter(
    (file) =>
      /(^|\/)package\.json$/u.test(file) &&
      onlyScriptsChanged(
        atBase(file),
        existsSync(resolve(root, file)) ? readFileSync(resolve(root, file), "utf8") : null,
      ),
  ),
);

const plain = durations.plain;
const fallback = defaultWeight(plain);

/** How a constants-only change to the reach constants narrows selection, or null. */
function reachNarrowing(): ReachChange | null {
  if (!changed.includes(REACH) || !existsSync(resolve(root, REACH))) return null;
  const before = atBase(REACH);
  if (before === null) return null;
  const names = reachChange(before, readFileSync(resolve(root, REACH), "utf8"));
  if (names === null) return null;
  const texts = new Map<string, string | null>();
  const text = (file: string): string | null => {
    if (!texts.has(file))
      try {
        texts.set(file, readFileSync(resolve(root, file), "utf8"));
      } catch {
        texts.set(file, null);
      }
    return texts.get(file) ?? null;
  };
  return { names, text };
}

/** Selects in this process: Vite's graph of every test file, held until the process exits. */
async function select(): Promise<Selection> {
  const vitest = await createVitest("test", { watch: false, run: true }, {});
  const selected = selectTests(await testNodes(vitest), changed, inert, reachNarrowing());
  await vitest.close();
  return selected;
}

interface Emitted {
  files: string[];
  /** Their measured time on the plain profile, milliseconds: CI's planning job sizes its parts by it. */
  cpuMs: number;
  reasons: Array<[string, string]>;
  global: string | null;
  /** The changed files it was selected for. */
  changed: string[];
}

if (emitAt >= 0) {
  const selected = await select();
  const emitted: Emitted = {
    files: [...selected.files],
    cpuMs: selected.files.reduce((sum, file) => sum + (plain[file] ?? fallback), 0),
    reasons: [...selected.reasons],
    global: selected.global,
    changed,
  };
  writeFileSync(own[emitAt + 1] ?? "", JSON.stringify(emitted));
  process.exit(0);
}

// The graph takes gigabytes that lint and the compilers then need, so a full run selects in a
// child process and keeps only its answer.
async function selectApart(): Promise<Selection> {
  const dir = mkdtempSync(join(tmpdir(), "minnow-fast-"));
  const out = join(dir, "selection.json");
  try {
    const child = await run("test selection", "npx", [
      "vite-node",
      fileURLToPath(import.meta.url),
      "--base",
      base,
      "--emit",
      out,
      "--prepared",
    ]);
    if (child.code !== 0) {
      process.stdout.write(child.output);
      process.exit(1);
    }
    return readSelection(out);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

function readSelection(path: string): Selection {
  const emitted = JSON.parse(readFileSync(path, "utf8")) as Emitted;
  return { files: emitted.files, reasons: new Map(emitted.reasons), global: emitted.global };
}

const selection: Selection =
  selectionAt >= 0
    ? readSelection(own[selectionAt + 1] ?? "")
    : listOnly
      ? await select()
      : skipTests
        ? { files: [], reasons: new Map(), global: null }
        : await selectApart();

const total = selection.files.reduce((sum, file) => sum + (plain[file] ?? fallback), 0);
if (!skipTests)
  console.log(
    `check:fast: ${String(selection.files.length)} test files selected` +
      ` (~${(total / 60_000).toFixed(1)} CPU-min measured)` +
      (selection.global === null ? "" : `; ${selection.global} is a global input, so all of them`),
  );
if (listOnly) {
  for (const file of selection.files)
    console.log(`  ${file}  (${selection.reasons.get(file) ?? ""})`);
  process.exit(0);
}

const existing = changed.filter((file) => existsSync(resolve(root, file)));
// Any changed path, deleted ones included: a deleted lint configuration must lint everything.
const lintAll = changed.some(
  (file) => /^eslint\.config\./u.test(file) || isGlobalInput(file, inert),
);
const lintable = existing.filter((file) => /\.(c|m)?(t|j)sx?$/u.test(file));

const skip = (name: string): Promise<Result> => Promise.resolve({ name, code: 0, output: "" });
/** One after another: type-aware lint and the compilers each take gigabytes. */
async function staticChecks(): Promise<Result[]> {
  const results: Result[] = [];
  // The docs site's content module, which the site typecheck and lint import. Its `postinstall`
  // generates it, so a worktree that shares another checkout's `node_modules` lacks it.
  if (!existsSync(resolve(root, "apps/site/.source")))
    results.push(
      await run("site content module", "npm", [
        "exec",
        "--workspace",
        "@minnowdb/site",
        "--",
        "fumadocs-mdx",
      ]),
    );
  results.push(await run("version check", "npm", ["run", "--silent", "version:check"]));
  results.push(
    await (existing.length > 0
      ? run("format", "npx", ["prettier", "--check", "--ignore-unknown", ...existing])
      : skip("format")),
  );
  // The package build above already type-checked the packages; these are the rest of
  // `npm run typecheck`, against that build.
  results.push(
    await run("typecheck", "sh", [
      "-c",
      "npm exec --workspace @minnowdb/site -- tsc --noEmit" +
        " && npx tsc --noEmit --pretty false -p scripts" +
        " && npx tsc --noEmit --pretty false -p packages/core/browser" +
        " && npx tsc --noEmit --pretty false -p packages/core/browser-tests",
    ]),
  );
  if (lintAll) results.push(...(await lintRepository()));
  else
    results.push(
      await (lintable.length > 0
        ? run("lint", "npx", ["eslint", "--no-warn-ignored", ...lintable])
        : skip("lint")),
    );
  return results;
}

/**
 * `eslint .` in parts of a few hundred files, one after another: a single type-aware run over the
 * whole repository outgrows the heap on an 8 GB machine. ESLint's own discovery picks the files,
 * through a pass whose processor hands the linter no code, so the parts lint exactly what
 * `eslint .` would. Sorted paths keep each TypeScript project's files together.
 */
async function lintRepository(): Promise<Result[]> {
  const name = "lint (whole repository)";
  let files: string[];
  try {
    const planner = new ESLint({
      cwd: root,
      overrideConfig: { processor: { preprocess: () => [], postprocess: () => [] } },
    });
    files = (await planner.lintFiles(["."])).map((result) => result.filePath).sort();
  } catch (error) {
    // Such as every file being ignored, which `eslint .` fails on too.
    return [{ name, code: 1, output: `${String(error)}\n` }];
  }
  const size = 400;
  const count = Math.ceil(files.length / size);
  const results: Result[] = [];
  for (let part = 0; part < count; part += 1)
    results.push(
      // Absolute paths: a file named like an option stays a file.
      await run(`${name}, ${String(part + 1)}/${String(count)}`, "npx", [
        "eslint",
        ...files.slice(part * size, (part + 1) * size),
      ]),
    );
  return results;
}

// Beside the tests where there is memory for both (a hosted runner's 16 GB); before them otherwise.
const roomy = totalmem() >= 15 * 2 ** 30;
const statics = skipStatic
  ? Promise.resolve([])
  : roomy
    ? staticChecks()
    : Promise.resolve(await staticChecks());

const tests =
  skipTests || selection.files.length === 0
    ? { name: "unit tests", code: 0, output: "" }
    : await run(
        "unit tests",
        "npx",
        [
          "vitest",
          "run",
          // A part of a split selection may be left with no files.
          "--passWithNoTests",
          // Every file when every file is affected: no filter list to match.
          ...(selection.global === null ? selection.files : []),
          ...vitestArgs,
        ],
        true,
      );
const results = [tests, ...(await statics)];
for (const result of results)
  if (result.code !== 0 && result.output !== "") {
    console.log(`\n── ${result.name} ──`);
    process.stdout.write(result.output);
  }
const failed = results.filter((result) => result.code !== 0).map((result) => result.name);
console.log(
  `\ncheck:fast: ${failed.length === 0 ? "passed" : `FAILED (${failed.join(", ")})`} in ${seconds()}`,
);
process.exit(failed.length === 0 ? 0 : 1);
