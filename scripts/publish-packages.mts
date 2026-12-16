/**
 * Publishes any package whose version is not on the registry yet.
 *
 * The version in the manifest is the release. There is nothing else to remember: bump a package
 * with `npm run version:set`, push it, and once CI is green this publishes exactly the packages
 * whose version npm does not already have, then tags each one. Major 1+ additionally requires
 * committed qualified R6 acceptance evidence, checked before registry access. Re-running publishes nothing,
 * because the registry is the record of what has shipped — so a rerun after a failure is safe,
 * and a push that changes no version is a no-op.
 *
 * In CI there is no token: npm is configured to trust the release workflow and hands it a
 * short-lived credential when it asks, which is also what signs the provenance attestation.
 * Provenance is only attached when the repository being built is the one the manifests name,
 * because npm rejects a statement that points anywhere else.
 *
 * Run locally it publishes with whatever `npm whoami` says, which is how a package is created in
 * the first place — a trusted publisher can only be configured for a package that exists.
 */
import { assertR6ReleaseReady } from "./lib/r6-acceptance.mts";
import { spawnSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const dryRun = process.argv.includes("--dry-run");
const inCI = process.env.GITHUB_ACTIONS === "true";

interface Manifest {
  name?: string;
  version?: string;
  private?: boolean;
  repository?: { url?: string } | string;
}

interface Publishable {
  name: string;
  version: string;
  directory: string;
}

function run(
  command: string,
  args: string[],
  cwd = repoRoot,
): { status: number; stdout: string; stderr: string } {
  const result = spawnSync(command, args, { cwd, encoding: "utf8" });
  return { status: result.status ?? 1, stdout: result.stdout ?? "", stderr: result.stderr ?? "" };
}

/** Every publishable package in the workspace, read from the manifests rather than a list here. */
function publishable(): Publishable[] {
  return readdirSync(path.join(repoRoot, "packages"), { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => ({
      directory: path.join(repoRoot, "packages", entry.name),
      file: path.join(repoRoot, "packages", entry.name, "package.json"),
    }))
    .filter(({ file }) => existsSync(file))
    .map(({ directory, file }) => ({
      directory,
      manifest: JSON.parse(readFileSync(file, "utf8")) as Manifest,
    }))
    .filter(
      (
        entry,
      ): entry is {
        directory: string;
        manifest: Manifest & { name: string; version: string };
      } =>
        entry.manifest.private !== true &&
        typeof entry.manifest.name === "string" &&
        typeof entry.manifest.version === "string",
    )
    .map(({ directory, manifest }) => ({
      name: manifest.name,
      version: manifest.version,
      directory,
    }))
    .sort((a, b) => a.name.localeCompare(b.name));
}

/**
 * Whether the registry already has this exact version. A missing package and a missing version
 * both answer no; anything else — a network failure, an expired token — throws, because treating
 * "I could not tell" as "already published" would skip a release in silence.
 */
function alreadyPublished(entry: Publishable): boolean {
  const result = run("npm", ["view", `${entry.name}@${entry.version}`, "version"]);
  if (result.status === 0 && result.stdout.trim().length > 0) return true;
  if (/E404|404 Not Found|No match found/.test(result.stderr)) return false;
  throw new Error(`npm view ${entry.name}@${entry.version} failed:\n${result.stderr.trim()}`);
}

/**
 * What a package would actually ship. Tests and build metadata are compiled into `dist` beside
 * the code, so an unguarded `files` field publishes them — 40% of the engine's tarball, once.
 */
function packedFiles(entry: Publishable): string[] {
  const result = run("npm", ["pack", "--dry-run", "--json"], entry.directory);
  if (result.status !== 0)
    throw new Error(`npm pack ${entry.name} failed:\n${result.stderr.trim()}`);
  const [report] = JSON.parse(result.stdout) as Array<{ files: Array<{ path: string }> }>;
  return (report?.files ?? []).map((file) => file.path);
}

function refuseStrayFiles(entry: Publishable): void {
  const stray = packedFiles(entry).filter((file) =>
    /\.(test|spec)\.|\.tsbuildinfo$|\.map$/.test(file),
  );
  if (stray.length > 0) {
    throw new Error(
      `${entry.name} would ship ${String(stray.length)} file(s) that are not part of the ` +
        `package, starting with ${stray[0] ?? ""}. Narrow "files" in its manifest.`,
    );
  }
}

/** True when the manifests name the repository this is running in, which is what npm verifies. */
function provenanceAvailable(): boolean {
  if (!inCI) return false;
  const manifest = JSON.parse(
    readFileSync(path.join(repoRoot, "packages/core/package.json"), "utf8"),
  ) as Manifest;
  const declared =
    typeof manifest.repository === "string"
      ? manifest.repository
      : (manifest.repository?.url ?? "");
  const building = process.env.GITHUB_REPOSITORY ?? "";
  return building.length > 0 && declared.includes(building);
}

/**
 * Derive the npm dist-tag for a prerelease version (e.g. `1.0.0-beta.1` -> `"beta"`).
 * Stable versions return `undefined` so npm updates `latest`. A prerelease whose first
 * identifier is not an alphabetic channel name throws rather than accidentally publishing
 * a prerelease to `latest`.
 */
function prereleaseDistTag(version: string): string | undefined {
  const dash = version.indexOf("-");
  if (dash < 0) return undefined;
  const channel = version.slice(dash + 1).split(".")[0] ?? "";
  if (!/^[A-Za-z][0-9A-Za-z-]*$/.test(channel)) {
    throw new Error(
      `Prerelease version "${version}" must start with an alphabetic dist-tag channel (for example, "-beta.1").`,
    );
  }
  return channel;
}

const provenance = provenanceAvailable();
const candidates = publishable();
assertR6ReleaseReady(
  candidates.map((entry) => entry.version),
  repoRoot,
);
const pending = candidates.filter((entry) => !alreadyPublished(entry));

if (pending.length === 0) {
  console.log("Every package's version is already on npm. Nothing to publish.");
  process.exit(0);
}

console.log(
  `${dryRun ? "Would publish" : "Publishing"} ${pending
    .map((entry) => {
      const distTag = prereleaseDistTag(entry.version);
      return distTag === undefined
        ? `${entry.name}@${entry.version}`
        : `${entry.name}@${entry.version} (--tag ${distTag})`;
    })
    .join(", ")}${provenance ? " with provenance" : ""}.`,
);

for (const entry of pending) {
  refuseStrayFiles(entry);

  const distTag = prereleaseDistTag(entry.version);
  const args = ["publish", "--access", "public"];
  if (distTag !== undefined) args.push("--tag", distTag);
  if (provenance) args.push("--provenance");
  if (dryRun) args.push("--dry-run");

  const published = spawnSync("npm", args, { cwd: entry.directory, stdio: "inherit" });
  if (published.status !== 0) {
    console.error(`Publishing ${entry.name}@${entry.version} failed.`);
    process.exit(published.status ?? 1);
  }

  // The tag records what was published, after the fact, so a failed publish leaves no tag behind
  // claiming otherwise. Run locally it is written but not pushed, because pushing is the kind of
  // thing to decide for yourself.
  const tag = `${entry.name}@${entry.version}`;
  if (dryRun) {
    console.log(`Would tag ${tag}.`);
    continue;
  }
  const tagged = run("git", ["tag", tag]);
  if (tagged.status !== 0) {
    console.error(`Could not tag ${tag}: ${tagged.stderr.trim()}`);
    process.exit(tagged.status);
  }
  if (!inCI) {
    console.log(`Tagged ${tag}. Push it with \`git push origin ${tag}\`.`);
    continue;
  }
  // --no-verify because this repository's pre-push hook runs the whole gate, which is what you
  // want from a person's machine and absurd from here: CI has just run it, and the hook ran a
  // second copy of the site build inside npm's publish environment, failed, and took the tag with
  // it. The tags for 0.1.1 were lost to exactly that.
  const pushed = run("git", ["push", "--no-verify", "origin", tag]);
  if (pushed.status !== 0) {
    console.error(`Could not push ${tag}: ${pushed.stderr.trim()}`);
    process.exit(pushed.status);
  }
}

console.log(
  dryRun
    ? `Dry run complete: ${String(pending.length)} package${pending.length === 1 ? "" : "s"}; nothing published or tagged.`
    : `Published ${String(pending.length)} package${pending.length === 1 ? "" : "s"}.`,
);
