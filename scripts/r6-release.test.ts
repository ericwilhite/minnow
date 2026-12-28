import { spawnSync } from "node:child_process";
import {
  chmodSync,
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it } from "vitest";

const fixtures: string[] = [];
afterEach(() => {
  for (const path of fixtures.splice(0)) rmSync(path, { recursive: true, force: true });
});
function fixture(version: string) {
  const root = mkdtempSync(join(tmpdir(), "minnow-r6-release-"));
  fixtures.push(root);
  const owner = "packages/core/src/next/owner";
  for (const dir of ["scripts/lib", owner, "apps/site/public", "apps/site/content/docs"])
    mkdirSync(join(root, dir), { recursive: true });
  copyFileSync(new URL("./version.mts", import.meta.url), join(root, "scripts/version.mts"));
  for (const lib of ["r6-acceptance.mts", "release.mts"]) {
    const helper = new URL(`./lib/${lib}`, import.meta.url);
    if (existsSync(helper)) copyFileSync(helper, join(root, "scripts/lib", lib));
  }
  writeFileSync(
    join(root, "package.json"),
    JSON.stringify({
      name: "r6-fixture",
      private: true,
      type: "module",
      version,
      workspaces: ["packages/*"],
    }),
  );
  writeFileSync(
    join(root, "packages/core/package.json"),
    JSON.stringify({ name: "@minnowdb/core", version }),
  );
  const [major = 0, minor = 0, patch = 0] = version.split(/[.-]/).map(Number);
  writeFileSync(
    join(root, owner, "engine-version.ts"),
    `export const ENGINE_VERSION = ${String(major * 1_000_000 + minor * 1_000 + patch)};\n`,
  );
  writeFileSync(
    join(root, "apps/site/public/versions.json"),
    JSON.stringify({
      current: { version, label: `${version.split(".")[0]}.x`, path: "/" },
      archived: [],
    }),
  );
  writeFileSync(
    join(root, "apps/site/content/docs/changelog.mdx"),
    `## ${version} — test\n\n\`@minnowdb/core@${version}\`\n`,
  );
  return root;
}
/** Strip inherited hook GIT_* variables so fixture repos never touch a parent repository. */
function cleanGitEnv(base: NodeJS.ProcessEnv = process.env): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = {};
  for (const [key, value] of Object.entries(base)) {
    if (key.startsWith("GIT_") || value === undefined) continue;
    env[key] = value;
  }
  return env;
}

function check(root: string, env: NodeJS.ProcessEnv = process.env) {
  return spawnSync(process.execPath, [join(root, "scripts/version.mts"), "check"], {
    cwd: root,
    encoding: "utf8",
    env: cleanGitEnv(env),
  });
}
it("keeps 0.x releasable without R6 acceptance", () => {
  const result = check(fixture("0.20.1"));
  expect(result.status, result.stderr).toBe(0);
});
it("refuses 1.0 and later versions without a committed R6 acceptance record", () => {
  for (const version of ["1.0.0", "1.0.0-rc.1", "1.2.3", "2.0.0"]) {
    const result = check(fixture(version));
    expect(result.status).not.toBe(0);
    expect(result.stderr).toContain("R6 NOT ACCEPTED");
  }
});

function git(root: string, ...args: string[]) {
  return gitWithEnv(root, process.env, ...args);
}
function gitWithEnv(root: string, env: NodeJS.ProcessEnv, ...args: string[]) {
  const result = spawnSync(
    "git",
    [
      "-c",
      "user.name=R6 fixture",
      "-c",
      "user.email=r6@fixture.invalid",
      "-c",
      "commit.gpgsign=false",
      "-c",
      "core.hooksPath=/dev/null",
      ...args,
    ],
    { cwd: root, encoding: "utf8", env: cleanGitEnv(env) },
  );
  expect(result.status, result.stderr).toBe(0);
  return result.stdout.trim();
}
function validRecord() {
  return {
    schemaVersion: 1 as const,
    runner: "qualified-fixture",
    recordedAt: "2026-11-16T00:00:00.000Z",
    commit: "a".repeat(40),
    qualification: { platform: "linux" as const, maxLoad1: 0.5, sampleCount: 20 },
    browsers: (["chromium", "firefox", "webkit"] as const).map((name) => ({
      name,
      runs: 5 as const,
      p50Us: 100,
      loadedP95Us: 1000,
    })),
  };
}
it("requires the exact acceptance bytes in HEAD, not merely an untracked or staged file", () => {
  const root = fixture("1.0.0");
  git(root, "init", "--quiet");
  git(root, "add", ".");
  git(root, "commit", "-qm", "fixture");
  const record = { ...validRecord(), commit: git(root, "rev-parse", "HEAD") };
  const path = join(root, "packages/core/r6-acceptance.json");
  const text = JSON.stringify(record);
  writeFileSync(path, text);
  expect(check(root).stderr).toContain("must be committed");
  git(root, "add", "packages/core/r6-acceptance.json");
  expect(check(root).stderr).toContain("must be committed");
  git(root, "commit", "-qm", "qualified acceptance");
  expect(check(root).status).toBe(0);
  writeFileSync(path, text + "\n");
  expect(check(root).stderr).toContain("uncommitted edits");
  writeFileSync(path, JSON.stringify({ ...record, browsers: record.browsers.slice(1) }));
  git(root, "add", ".");
  git(root, "commit", "-qm", "incomplete evidence");
  expect(check(root).stderr).toContain("all three browsers");
});

it("isolates fixture git commands from inherited hook GIT_* variables", () => {
  const canary = mkdtempSync(join(tmpdir(), "minnow-r6-canary-"));
  fixtures.push(canary);
  writeFileSync(join(canary, "keep.txt"), "intact\n");
  git(canary, "init", "--quiet");
  git(canary, "add", ".");
  git(canary, "commit", "-qm", "canary");
  const beforeHead = git(canary, "rev-parse", "HEAD");
  const poisonedEnv: NodeJS.ProcessEnv = {
    ...process.env,
    GIT_DIR: join(canary, ".git"),
    GIT_WORK_TREE: canary,
    GIT_INDEX_FILE: join(canary, ".git/index"),
    GIT_COMMON_DIR: join(canary, ".git"),
  };

  const root = fixture("1.0.0");
  gitWithEnv(root, poisonedEnv, "init", "--quiet");
  gitWithEnv(root, poisonedEnv, "add", ".");
  gitWithEnv(root, poisonedEnv, "commit", "-qm", "fixture");
  const record = { ...validRecord(), commit: gitWithEnv(root, poisonedEnv, "rev-parse", "HEAD") };
  writeFileSync(join(root, "packages/core/r6-acceptance.json"), JSON.stringify(record));
  gitWithEnv(root, poisonedEnv, "add", "packages/core/r6-acceptance.json");
  gitWithEnv(root, poisonedEnv, "commit", "-qm", "qualified acceptance");
  expect(check(root, poisonedEnv).status).toBe(0);

  expect(git(canary, "rev-parse", "HEAD")).toBe(beforeHead);
  expect(git(canary, "status", "--porcelain")).toBe("");
  expect(existsSync(join(canary, "keep.txt"))).toBe(true);
});

import fc from "fast-check";
import {
  acceptanceFromQuietRun,
  parseR6Acceptance,
  requiresR6Acceptance,
} from "./lib/r6-acceptance.mts";
import { seedsFor } from "../packages/core/src/testing/seeds.js";
import { createReach, R6_RELEASE_REACH } from "../packages/core/src/testing/reach.js";
for (const seed of seedsFor("r6-release", [47144, 47145]))
  it(`refuses invalid acceptance and never hides an over-target history seed ${seed}`, () => {
    const reach = createReach("R6 release", R6_RELEASE_REACH);
    fc.assert(
      fc.property(
        fc.record({
          p50: fc.integer({ min: 0, max: 250 }),
          p95: fc.integer({ min: 0, max: 5000 }),
          excess: fc.integer({ min: 1, max: 1000 }),
          index: fc.integer({ min: 0, max: 4 }),
          major: fc.integer({ min: 0, max: 5 }),
        }),
        ({ p50, p95, excess, index, major }) => {
          reach.beginHistory();
          const record = validRecord();
          const metric = () => ({
            timers: { isolated: true },
            lockCalls: 0,
            uncontended: { count: 3000, p50 },
            loaded: { count: 1000, p95 },
          });
          const histories = record.browsers.map((b) => ({
            browser: b.name,
            lane: "latency",
            exit: 0,
            metrics: Array.from({ length: 5 }, metric),
          }));
          const report = {
            status: "pass",
            qualifiedRunner: record.runner,
            revision: record.commit,
            records: histories,
          };
          const samples = [{ load: [0.25, 2, 3] }, { load: [1, 1, 1] }];
          const receipt = acceptanceFromQuietRun(report, samples, "linux", record.recordedAt);
          expect(parseR6Acceptance(receipt)).toBe(receipt);
          const limits = { chromium: 250, firefox: 400, webkit: 600 } as const;
          const boundary = {
            ...receipt,
            browsers: receipt.browsers.map((b) => ({
              ...b,
              p50Us: limits[b.name],
              loadedP95Us: 5000,
            })),
          };
          expect(parseR6Acceptance(boundary)).toBe(boundary);
          for (const browser of boundary.browsers)
            expect(() =>
              parseR6Acceptance({
                ...boundary,
                browsers: boundary.browsers.map((b) =>
                  b.name === browser.name ? { ...b, p50Us: b.p50Us + excess } : b,
                ),
              }),
            ).toThrow("targets");
          reach.reach("valid record");
          expect(requiresR6Acceptance([`${major}.0.0-rc.1`])).toBe(major >= 1);
          reach.reach(major === 0 ? "0.x unchanged" : "1.x gated");
          expect(() =>
            parseR6Acceptance({
              ...receipt,
              browsers: receipt.browsers.map((b, i) =>
                i === 0 ? { ...b, p50Us: 250 + excess } : b,
              ),
            }),
          ).toThrow("targets");
          for (const value of [5000 + excess, NaN, Infinity, -excess])
            expect(() =>
              parseR6Acceptance({
                ...receipt,
                browsers: receipt.browsers.map((b, i) =>
                  i === 0 ? { ...b, loadedP95Us: value } : b,
                ),
              }),
            ).toThrow("targets");
          reach.reach("over target refused");
          expect(() =>
            acceptanceFromQuietRun(
              report,
              [{ load: [1 + excess / 10000, 0, 0] }],
              "linux",
              record.recordedAt,
            ),
          ).toThrow("host-load");
          expect(() =>
            parseR6Acceptance({
              ...receipt,
              qualification: { ...receipt.qualification, sampleCount: 0 },
            }),
          ).toThrow("host-load");
          reach.reach("unqualified refused");
          expect(() =>
            parseR6Acceptance({ ...receipt, browsers: receipt.browsers.slice(1) }),
          ).toThrow("three browsers");
          expect(() =>
            parseR6Acceptance({
              ...receipt,
              browsers: [receipt.browsers[0], receipt.browsers[0], receipt.browsers[2]],
            }),
          ).toThrow("duplicate");
          reach.reach("incomplete browsers refused");
          const history = histories[0]?.metrics[index];
          if (history === undefined) throw new Error("Missing generated history");
          history.loaded.p95 = 5000 + excess;
          expect(() => acceptanceFromQuietRun(report, samples, "linux", record.recordedAt)).toThrow(
            "targets",
          );
          reach.reach("per-run overshoot refused");
        },
      ),
      {
        seed,
        numRuns: 64,
        examples: [
          [{ p50: 250, p95: 5000, excess: 1, index: 0, major: 1 }],
          [{ p50: 0, p95: 0, excess: 1, index: 4, major: 0 }],
        ],
      },
    );
    for (const patch of [
      { schemaVersion: 2 },
      { runner: "" },
      { recordedAt: "2026-02-30T00:00:00.000Z" },
      { commit: "0".repeat(40) },
    ])
      expect(() => parseR6Acceptance({ ...validRecord(), ...patch })).toThrow("R6 NOT ACCEPTED");
    reach.assertReached();
  });

// The fake registry command keeps this test safe even if the publication guard is removed.
it("refuses a 1.x publisher before registry access, even for a dry run", () => {
  const root = fixture("1.0.0");
  copyFileSync(
    new URL("./publish-packages.mts", import.meta.url),
    join(root, "scripts/publish-packages.mts"),
  );
  const bin = join(root, "bin");
  mkdirSync(bin);
  const called = join(root, "registry-called");
  const npm = join(bin, "npm");
  writeFileSync(
    npm,
    `#!${process.execPath}\nimport {writeFileSync} from 'node:fs'; writeFileSync(${JSON.stringify(called)}, 'called'); process.exit(79);\n`,
  );
  chmodSync(npm, 0o755);
  const result = spawnSync(
    process.execPath,
    [join(root, "scripts/publish-packages.mts"), "--dry-run"],
    {
      cwd: root,
      encoding: "utf8",
      env: { ...process.env, PATH: bin },
    },
  );
  expect(result.status).not.toBe(0);
  expect(result.stderr).toContain("R6 NOT ACCEPTED");
  expect(existsSync(called)).toBe(false);
});

it("enforces CPU-aware baselineLoad1 and maxLoad1 qualification bounds without rounding", () => {
  const base = validRecord();
  // 2-vCPU dedicated VM (e.g. t3box): baseline <= 1.0, in-flight <= 4.0
  expect(
    parseR6Acceptance({
      ...base,
      qualification: {
        platform: "linux",
        cpus: 2,
        baselineLoad1: 1,
        maxLoad1: 4,
        sampleCount: 40,
      },
    }).qualification.cpus,
  ).toBe(2);
  expect(() =>
    parseR6Acceptance({
      ...base,
      qualification: {
        platform: "linux",
        cpus: 2,
        baselineLoad1: 1.0001,
        maxLoad1: 2.5,
        sampleCount: 40,
      },
    }),
  ).toThrow("baseline");
  expect(() =>
    parseR6Acceptance({
      ...base,
      qualification: {
        platform: "linux",
        cpus: 2,
        baselineLoad1: 0.4,
        maxLoad1: 4.0001,
        sampleCount: 40,
      },
    }),
  ).toThrow("host-load");

  // 12-core workstation: baseline <= 6.0, in-flight <= 9.0
  expect(
    parseR6Acceptance({
      ...base,
      qualification: {
        platform: "darwin",
        cpus: 12,
        baselineLoad1: 6,
        maxLoad1: 9,
        sampleCount: 40,
      },
    }).qualification.maxLoad1,
  ).toBe(9);
  expect(() =>
    parseR6Acceptance({
      ...base,
      qualification: {
        platform: "darwin",
        cpus: 12,
        baselineLoad1: 6.0001,
        maxLoad1: 7,
        sampleCount: 40,
      },
    }),
  ).toThrow("baseline");
  expect(() =>
    parseR6Acceptance({
      ...base,
      qualification: {
        platform: "darwin",
        cpus: 12,
        baselineLoad1: 2,
        maxLoad1: 9.0001,
        sampleCount: 40,
      },
    }),
  ).toThrow("host-load");
});

it("cannot generate an acceptance record from a failed or incomplete quiet run", () => {
  expect(() =>
    acceptanceFromQuietRun({ status: "targets-missed" }, [{ load: [0, 0, 0] }], "linux"),
  ).toThrow("did not pass");
  for (const records of [[], [{ lane: "latency", browser: "chromium", exit: 0, metrics: [] }]])
    expect(() =>
      acceptanceFromQuietRun({ status: "pass", records }, [{ load: [0, 0, 0] }], "linux"),
    ).toThrow("incomplete browser");
});

it("orders prerelease dependency floors strictly in version:check", () => {
  const root = fixture("1.0.0-beta.1");
  mkdirSync(join(root, "packages/kysely"), { recursive: true });
  writeFileSync(
    join(root, "packages/kysely/package.json"),
    JSON.stringify({
      name: "@minnowdb/kysely",
      version: "1.0.0-beta.1",
      dependencies: { "@minnowdb/core": ">=1.0.0-beta.2 <2.0.0" },
    }),
  );
  writeFileSync(
    join(root, "apps/site/content/docs/changelog.mdx"),
    "## 1.0.0-beta.1 — test\n\n`@minnowdb/core@1.0.0-beta.1`, `@minnowdb/kysely@1.0.0-beta.1`\n",
  );
  git(root, "init", "--quiet");
  git(root, "add", ".");
  git(root, "commit", "-qm", "fixture");
  const record = { ...validRecord(), commit: git(root, "rev-parse", "HEAD") };
  writeFileSync(join(root, "packages/core/r6-acceptance.json"), JSON.stringify(record));
  git(root, "add", ".");
  git(root, "commit", "-qm", "acceptance");

  const tooHigh = check(root);
  expect(tooHigh.status).not.toBe(0);
  expect(tooHigh.stderr).toContain("requires @minnowdb/core@>=1.0.0-beta.2 <2.0.0");

  writeFileSync(
    join(root, "packages/kysely/package.json"),
    JSON.stringify({
      name: "@minnowdb/kysely",
      version: "1.0.0-beta.1",
      dependencies: { "@minnowdb/core": ">=1.0.0-beta.1 <2.0.0" },
    }),
  );
  expect(check(root).status).toBe(0);
});

it("publishes prereleases under their channel dist-tag without clobbering latest", () => {
  const runPublish = (version: string) => {
    const root = fixture(version);
    copyFileSync(
      new URL("./publish-packages.mts", import.meta.url),
      join(root, "scripts/publish-packages.mts"),
    );
    git(root, "init", "--quiet");
    git(root, "add", ".");
    git(root, "commit", "-qm", "fixture");
    const record = { ...validRecord(), commit: git(root, "rev-parse", "HEAD") };
    writeFileSync(join(root, "packages/core/r6-acceptance.json"), JSON.stringify(record));
    git(root, "add", ".");
    git(root, "commit", "-qm", "acceptance");

    const bin = join(root, "bin");
    mkdirSync(bin);
    const logFile = join(root, "npm-calls.json");
    writeFileSync(logFile, "[]");
    const npm = join(bin, "npm");
    writeFileSync(
      npm,
      `#!${process.execPath}
import { readFileSync, writeFileSync } from "node:fs";
const args = process.argv.slice(2);
const log = JSON.parse(readFileSync(${JSON.stringify(logFile)}, "utf8"));
log.push(args);
writeFileSync(${JSON.stringify(logFile)}, JSON.stringify(log));
if (args[0] === "view") {
  process.stderr.write("E404 Not Found\\n");
  process.exit(1);
}
if (args[0] === "pack") {
  process.stdout.write(JSON.stringify([{ files: [{ path: "dist/index.js" }] }]));
  process.exit(0);
}
process.exit(0);
`,
    );
    chmodSync(npm, 0o755);
    const result = spawnSync(
      process.execPath,
      [join(root, "scripts/publish-packages.mts"), "--dry-run"],
      {
        cwd: root,
        encoding: "utf8",
        env: { ...cleanGitEnv(), PATH: `${bin}:${process.env.PATH ?? ""}` },
      },
    );
    return {
      result,
      calls: JSON.parse(readFileSync(logFile, "utf8")) as string[][],
    };
  };

  const beta = runPublish("1.0.0-beta.1");
  expect(beta.result.status, beta.result.stderr).toBe(0);
  expect(beta.calls.find((c) => c[0] === "publish")).toEqual([
    "publish",
    "--access",
    "public",
    "--tag",
    "beta",
    "--dry-run",
  ]);

  const stable = runPublish("1.0.0");
  expect(stable.result.status, stable.result.stderr).toBe(0);
  expect(stable.calls.find((c) => c[0] === "publish")).toEqual([
    "publish",
    "--access",
    "public",
    "--dry-run",
  ]);

  const badNumeric = runPublish("1.0.0-0");
  expect(badNumeric.result.status).not.toBe(0);
  expect(badNumeric.result.stderr).toContain("alphabetic dist-tag channel");
});

it("catches invalid prerelease channels, private manifest drift, and site.spec.ts changelog date mismatches in version:check", () => {
  // Invalid numeric prerelease channel fails in version:check (not 40 minutes later in publish).
  const badPrerelease = fixture("0.21.0-0");
  const badResult = check(badPrerelease);
  expect(badResult.status).not.toBe(0);
  expect(badResult.stderr).toContain("alphabetic dist-tag channel");

  // Private root manifest version drift is caught by version:check.
  const privateDrift = fixture("0.21.0");
  writeFileSync(
    join(privateDrift, "package.json"),
    JSON.stringify({
      name: "r6-fixture",
      private: true,
      type: "module",
      version: "0.20.9",
      workspaces: ["packages/*"],
    }),
  );
  const driftResult = check(privateDrift);
  expect(driftResult.status).not.toBe(0);
  expect(driftResult.stderr).toContain("private manifest is on 0.20.9");

  // Hardcoded changelog heading date in apps/site/tests/site.spec.ts must match changelog.mdx.
  const dateMismatch = fixture("0.21.0");
  writeFileSync(
    join(dateMismatch, "apps/site/content/docs/changelog.mdx"),
    "## 0.21.0 — December 16, 2026\n\n`@minnowdb/core@0.21.0`\n",
  );
  mkdirSync(join(dateMismatch, "apps/site/tests"), { recursive: true });
  writeFileSync(
    join(dateMismatch, "apps/site/tests/site.spec.ts"),
    'expect(releases).toContain("## 0.21.0 — December 15, 2026");\n',
  );
  const mismatchResult = check(dateMismatch);
  expect(mismatchResult.status).not.toBe(0);
  expect(mismatchResult.stderr).toContain('expects "## 0.21.0 — December 15, 2026"');
  expect(mismatchResult.stderr).toContain('has "## 0.21.0 — December 16, 2026"');

  writeFileSync(
    join(dateMismatch, "apps/site/tests/site.spec.ts"),
    'expect(releases).toContain("## 0.21.0 — December 16, 2026");\n',
  );
  expect(check(dateMismatch).status).toBe(0);
});

it("supports --detect mode and validates every pending tarball before publishing the first package", () => {
  const root = fixture("0.21.0");
  mkdirSync(join(root, "packages/export"), { recursive: true });
  writeFileSync(
    join(root, "packages/export/package.json"),
    JSON.stringify({ name: "@minnowdb/export", version: "0.21.0" }),
  );
  copyFileSync(
    new URL("./publish-packages.mts", import.meta.url),
    join(root, "scripts/publish-packages.mts"),
  );

  const bin = join(root, "bin");
  mkdirSync(bin);
  const logFile = join(root, "npm-calls.json");
  const modeFile = join(root, "npm-mode.txt");
  const ghOutput = join(root, "github-output.txt");
  writeFileSync(logFile, "[]");
  writeFileSync(modeFile, "already-published");
  writeFileSync(ghOutput, "");
  const npm = join(bin, "npm");
  writeFileSync(
    npm,
    `#!${process.execPath}
import { readFileSync, writeFileSync } from "node:fs";
const args = process.argv.slice(2);
const mode = readFileSync(${JSON.stringify(modeFile)}, "utf8").trim();
const log = JSON.parse(readFileSync(${JSON.stringify(logFile)}, "utf8"));
log.push({ cwd: process.cwd(), args });
writeFileSync(${JSON.stringify(logFile)}, JSON.stringify(log));
if (args[0] === "view") {
  if (mode === "already-published") {
    process.stdout.write("0.21.0\\n");
    process.exit(0);
  }
  process.stderr.write("E404 Not Found\\n");
  process.exit(1);
}
if (args[0] === "pack") {
  if (mode === "stray-second" && process.cwd().endsWith("export")) {
    process.stdout.write(JSON.stringify([{ files: [{ path: "dist/index.js" }, { path: "dist/index.test.js" }] }]));
    process.exit(0);
  }
  process.stdout.write(JSON.stringify([{ files: [{ path: "dist/index.js" }] }]));
  process.exit(0);
}
process.exit(0);
`,
  );
  chmodSync(npm, 0o755);

  // When everything is already published, --detect writes has_pending=false.
  const nonePending = spawnSync(
    process.execPath,
    [join(root, "scripts/publish-packages.mts"), "--detect", "--json", "--github-output"],
    {
      cwd: root,
      encoding: "utf8",
      env: { ...cleanGitEnv(), PATH: `${bin}:${process.env.PATH ?? ""}`, GITHUB_OUTPUT: ghOutput },
    },
  );
  expect(nonePending.status, nonePending.stderr).toBe(0);
  expect(JSON.parse(nonePending.stdout)).toEqual({
    hasPending: false,
    pending: [],
    alreadyPublished: ["@minnowdb/core@0.21.0", "@minnowdb/export@0.21.0"],
  });
  expect(readFileSync(ghOutput, "utf8")).toContain("has_pending=false\n");

  // When unpublished packages exist, --detect writes has_pending=true and lists them.
  writeFileSync(modeFile, "stray-second");
  writeFileSync(ghOutput, "");
  const hasPending = spawnSync(
    process.execPath,
    [join(root, "scripts/publish-packages.mts"), "--detect", "--json", "--github-output"],
    {
      cwd: root,
      encoding: "utf8",
      env: { ...cleanGitEnv(), PATH: `${bin}:${process.env.PATH ?? ""}`, GITHUB_OUTPUT: ghOutput },
    },
  );
  expect(hasPending.status, hasPending.stderr).toBe(0);
  expect(JSON.parse(hasPending.stdout)).toEqual({
    hasPending: true,
    pending: ["@minnowdb/core@0.21.0", "@minnowdb/export@0.21.0"],
    alreadyPublished: [],
  });
  expect(readFileSync(ghOutput, "utf8")).toContain("has_pending=true\n");

  // Atomic preflight: a stray test file in @minnowdb/export stops BEFORE publishing @minnowdb/core.
  writeFileSync(logFile, "[]");
  const atomicFail = spawnSync(
    process.execPath,
    [join(root, "scripts/publish-packages.mts"), "--dry-run"],
    {
      cwd: root,
      encoding: "utf8",
      env: { ...cleanGitEnv(), PATH: `${bin}:${process.env.PATH ?? ""}` },
    },
  );
  expect(atomicFail.status).not.toBe(0);
  expect(atomicFail.stderr).toContain("@minnowdb/export would ship 1 file(s)");
  const calls = JSON.parse(readFileSync(logFile, "utf8")) as Array<{ args: string[] }>;
  expect(calls.some((call) => call.args[0] === "publish")).toBe(false);
});
