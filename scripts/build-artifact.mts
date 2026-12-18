/**
 * Cross-platform (Linux + macOS) SHA-256 manifest recorder and verifier for CI build artifacts.
 *
 *   vite-node scripts/build-artifact.mts record --manifest build.sha256 --commit-file build.commit <paths...>
 *   vite-node scripts/build-artifact.mts verify --manifest build.sha256 --commit-file build.commit <paths...>
 *
 * Every downstream CI job refuses an artifact unless its commit matches `GITHUB_SHA` (or
 * `--commit`) and the exact set of files under `<paths...>` matches every recorded SHA-256 digest
 * with no missing, modified, or extra files.
 */
import { createHash } from "node:crypto";
import { existsSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";

export interface BuildArtifactOptions {
  readonly root: string;
  readonly manifestPath: string;
  readonly commitPath: string;
  readonly commit: string;
  readonly targets: readonly string[];
}

function collectFiles(root: string, target: string): string[] {
  const full = resolve(root, target);
  if (!existsSync(full)) {
    throw new Error(`Build artifact target is missing: ${target}`);
  }
  const stat = statSync(full);
  if (stat.isFile()) {
    return [relative(root, full).split("\\").join("/")];
  }
  if (!stat.isDirectory()) return [];
  const entries = readdirSync(full, { withFileTypes: true }).sort((a, b) =>
    a.name < b.name ? -1 : a.name > b.name ? 1 : 0,
  );
  const out: string[] = [];
  for (const entry of entries) {
    const child = join(full, entry.name);
    if (entry.isDirectory()) {
      out.push(...collectFiles(root, relative(root, child)));
    } else if (entry.isFile()) {
      out.push(relative(root, child).split("\\").join("/"));
    }
  }
  return out;
}

function sha256File(path: string): string {
  return createHash("sha256").update(readFileSync(path)).digest("hex");
}

function listAllFiles(root: string, targets: readonly string[]): string[] {
  const unique = new Set<string>();
  for (const target of targets) {
    for (const file of collectFiles(root, target)) unique.add(file);
  }
  return [...unique].sort();
}

export function recordBuildArtifact(options: BuildArtifactOptions): number {
  if (!options.commit.trim()) {
    throw new Error("Cannot record build artifact without a non-empty commit SHA.");
  }
  const files = listAllFiles(options.root, options.targets);
  if (files.length === 0) {
    throw new Error("No files found to record in build artifact manifest.");
  }
  const lines = files.map((file) => `${sha256File(resolve(options.root, file))}  ${file}`);
  writeFileSync(resolve(options.root, options.manifestPath), `${lines.join("\n")}\n`, "utf8");
  writeFileSync(resolve(options.root, options.commitPath), `${options.commit.trim()}\n`, "utf8");
  return files.length;
}

export function verifyBuildArtifact(options: BuildArtifactOptions): number {
  const expectedCommit = options.commit.trim();
  if (!expectedCommit) {
    throw new Error("Cannot verify build artifact without a non-empty expected commit SHA.");
  }
  const commitFull = resolve(options.root, options.commitPath);
  const manifestFull = resolve(options.root, options.manifestPath);
  if (!existsSync(commitFull) || !existsSync(manifestFull)) {
    throw new Error("The build artifact manifest or commit file is missing.");
  }
  const recordedCommit = readFileSync(commitFull, "utf8").trim();
  if (recordedCommit !== expectedCommit) {
    throw new Error(`The build is from ${recordedCommit}, not ${expectedCommit}.`);
  }
  const rawLines = readFileSync(manifestFull, "utf8")
    .split(/\r?\n/u)
    .filter((line) => line.length > 0);
  if (rawLines.length === 0) {
    throw new Error("The build artifact manifest is empty.");
  }
  const recorded = new Map<string, string>();
  for (const line of rawLines) {
    const match = /^([0-9a-f]{64}) {2}(.+)$/u.exec(line);
    const hash = match?.[1];
    const file = match?.[2];
    if (hash === undefined || file === undefined) {
      throw new Error(`Malformed manifest entry: ${line}`);
    }
    recorded.set(file, hash);
  }

  const present = listAllFiles(options.root, options.targets);
  const presentSet = new Set(present);
  for (const file of recorded.keys()) {
    if (!presentSet.has(file)) {
      throw new Error(`Built file listed in manifest is missing: ${file}`);
    }
  }
  for (const file of present) {
    const expectedHash = recorded.get(file);
    if (expectedHash === undefined) {
      throw new Error(`Unexpected built file not listed in manifest: ${file}`);
    }
    const actualHash = sha256File(resolve(options.root, file));
    if (actualHash !== expectedHash) {
      throw new Error(`SHA-256 mismatch for ${file}: expected ${expectedHash}, got ${actualHash}`);
    }
  }
  return present.length;
}

const isMain =
  process.argv[1] !== undefined && resolve(process.argv[1]) === fileURLToPath(import.meta.url);

if (isMain) {
  const argv = process.argv.slice(2);
  const mode = argv[0];
  let manifestPath = "build.sha256";
  let commitPath = "build.commit";
  let commit = process.env.GITHUB_SHA ?? "";
  const targets: string[] = [];

  for (let i = 1; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === undefined) continue;
    const next = argv[i + 1];
    if (arg === "--manifest" && next !== undefined) {
      manifestPath = next;
      i++;
    } else if (arg === "--commit-file" && next !== undefined) {
      commitPath = next;
      i++;
    } else if (arg === "--commit" && next !== undefined) {
      commit = next;
      i++;
    } else if (arg !== "--") {
      targets.push(arg);
    }
  }

  const root = resolve(fileURLToPath(new URL("..", import.meta.url)));
  if ((mode !== "record" && mode !== "verify") || targets.length === 0) {
    console.error(
      "usage: build-artifact.mts <record|verify> [--manifest FILE] [--commit-file FILE] [--commit SHA] <paths...>",
    );
    process.exit(2);
  }

  try {
    const options: BuildArtifactOptions = { root, manifestPath, commitPath, commit, targets };
    const count = mode === "record" ? recordBuildArtifact(options) : verifyBuildArtifact(options);
    console.log(
      `${mode === "record" ? "Recorded" : "Verified"} ${String(count)} built files from ${commit.trim()}`,
    );
  } catch (error) {
    console.error(`::error::${error instanceof Error ? error.message : String(error)}`);
    process.exit(1);
  }
}
