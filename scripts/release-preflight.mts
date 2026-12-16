/**
 * End-to-end release preflight verification, run before merging or pushing a release.
 *
 *   pnpm run release:preflight                      # full preflight (build, API, pack, registry, consumer)
 *   pnpm run release:preflight -- --require-clean   # also require a clean git working tree
 *   pnpm run release:preflight -- --built           # reuse already-built dist/ + site output
 *   pnpm run release:preflight -- --skip-consumer   # skip Chromium packed-consumer smoke
 *   pnpm run release:preflight -- --skip-registry   # skip live npm view / publish --dry-run checks
 *   pnpm run release:preflight -- --require-pending # fail if every package version is already on npm
 */
import { spawnSync } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { findPublishablePackages, prereleaseDistTag } from "./lib/release.mts";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const argv = process.argv.slice(2).filter((arg) => arg !== "--");
const requireClean = argv.includes("--require-clean");
const alreadyBuilt = argv.includes("--built");
const skipConsumer = argv.includes("--skip-consumer");
const skipRegistry = argv.includes("--skip-registry");
const requirePending = argv.includes("--require-pending");

const childEnv = /--max[-_]old[-_]space[-_]size/u.test(process.env.NODE_OPTIONS ?? "")
  ? process.env
  : {
      ...process.env,
      NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --max-old-space-size=4096`.trim(),
    };

function step(label: string, command: string, args: readonly string[], cwd = repoRoot): void {
  console.log(`\n── release:preflight: ${label} ──`);
  const result = spawnSync(command, args, { cwd, stdio: "inherit", env: childEnv });
  if (result.status !== 0) {
    console.error(`release:preflight FAILED at "${label}".`);
    process.exit(result.status ?? 1);
  }
}

function capture(command: string, args: readonly string[], cwd = repoRoot): string {
  const result = spawnSync(command, args, { cwd, encoding: "utf8", env: childEnv });
  if (result.status !== 0) {
    throw new Error(
      `${command} ${args.join(" ")} failed:\n${result.stdout.trim()}\n${result.stderr.trim()}`,
    );
  }
  return result.stdout;
}

if (requireClean) {
  console.log("\n── release:preflight: git working tree ──");
  const status = capture("git", ["status", "--porcelain"]).trim();
  if (status.length > 0) {
    console.error("release:preflight: working tree has uncommitted changes:\n" + status);
    process.exit(1);
  }
  console.log("Working tree is clean.");
}

step("version, changelog, dist-tag, and R6 acceptance", "pnpm", ["run", "version:check"]);

if (!alreadyBuilt) {
  step("clean build (packages + site)", "pnpm", ["run", "build"]);
}

step("API declaration contract", "pnpm", ["run", "api:check:built"]);

console.log("\n── release:preflight: tarball contents & dist-tags ──");
const packages = findPublishablePackages(repoRoot);
for (const entry of packages) {
  const tag = prereleaseDistTag(entry.version);
  const output = capture("npm", ["pack", "--dry-run", "--json"], entry.directory);
  const jsonStart = output.indexOf("[");
  const [report] = JSON.parse(jsonStart >= 0 ? output.slice(jsonStart) : output) as Array<{
    files: Array<{ path: string }>;
    size?: number;
  }>;
  const files = (report?.files ?? []).map((file) => file.path);
  const stray = files.filter((file) => /\.(test|spec)\.|\.tsbuildinfo$|\.map$/.test(file));
  if (stray.length > 0) {
    console.error(
      `release:preflight: ${entry.name}@${entry.version} would ship ${String(stray.length)} stray file(s), starting with ${stray[0] ?? ""}`,
    );
    process.exit(1);
  }
  const channel = tag === undefined ? "latest" : tag;
  console.log(
    `  ok ${entry.name}@${entry.version} (tag: ${channel}, ${String(files.length)} files, ${String(report?.size ?? 0)} B)`,
  );
}

if (!skipRegistry) {
  console.log("\n── release:preflight: npm registry & publish dry-run ──");
  const raw = capture("pnpm", [
    "exec",
    "vite-node",
    "scripts/publish-packages.mts",
    "--detect",
    "--json",
  ]);
  const jsonStart = raw.indexOf("{");
  const detection = JSON.parse(jsonStart >= 0 ? raw.slice(jsonStart) : raw) as {
    hasPending: boolean;
    pending: string[];
    alreadyPublished: string[];
  };
  console.log(
    `Pending on npm (${String(detection.pending.length)}): ${detection.pending.join(", ") || "none"}`,
  );
  console.log(
    `Already on npm (${String(detection.alreadyPublished.length)}): ${detection.alreadyPublished.join(", ") || "none"}`,
  );
  if (requirePending && !detection.hasPending) {
    console.error("release:preflight: --require-pending set, but every version is already on npm.");
    process.exit(1);
  }
  if (detection.hasPending) {
    step("publish dry-run", "pnpm", ["run", "release:publish", "--", "--dry-run"]);
  }
}

if (!skipConsumer) {
  step("packed consumer smoke (tarballs + tsc + Vite + Chromium)", "pnpm", [
    "run",
    "test:consumer",
  ]);
}

console.log("\nrelease:preflight: PASSED.");
