/**
 * Publishes any package whose version is not on the registry yet.
 *
 * The version in the manifest is the release. There is nothing else to remember: bump a package
 * with `pnpm run version:set`, push it, and once CI is green this publishes exactly the packages
 * whose version npm does not already have, then tags each one. Major 1+ additionally requires
 * committed qualified R6 acceptance evidence, checked before registry access. Re-running publishes nothing,
 * because the registry is the record of what has shipped — so a rerun after a failure is safe,
 * and a push that changes no version is a no-op.
 *
 * Flags:
 *   --detect          Check R6 readiness + registry status only; write `has_pending` / `pending`
 *                     to GITHUB_OUTPUT when `--github-output` is passed, and exit 0.
 *   --github-output   With `--detect`, append outputs to `$GITHUB_OUTPUT` and `$GITHUB_STEP_SUMMARY`.
 *   --json            With `--detect`, print JSON `{ hasPending, pending, alreadyPublished }`.
 *   --dry-run         Validate every pending package and run `npm publish --dry-run`.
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
import {
  findPublishablePackages,
  prereleaseDistTag,
  type PublishablePackage,
} from "./lib/release.mts";
import { spawnSync } from "node:child_process";
import { appendFileSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const argv = process.argv.slice(2);
const dryRun = argv.includes("--dry-run");
const detectOnly = argv.includes("--detect");
const writeGithubOutput = argv.includes("--github-output");
const emitJson = argv.includes("--json");
const inCI = process.env.GITHUB_ACTIONS === "true";

interface Manifest {
  repository?: { url?: string } | string;
}

function run(
  command: string,
  args: string[],
  cwd = repoRoot,
): { status: number; stdout: string; stderr: string } {
  const result = spawnSync(command, args, { cwd, encoding: "utf8" });
  return { status: result.status ?? 1, stdout: result.stdout ?? "", stderr: result.stderr ?? "" };
}

/**
 * Whether the registry already has this exact version. A missing package and a missing version
 * both answer no; anything else — a network failure, an expired token — throws, because treating
 * "I could not tell" as "already published" would skip a release in silence.
 */
function alreadyPublished(entry: PublishablePackage): boolean {
  const result = run("npm", ["view", `${entry.name}@${entry.version}`, "version"]);
  if (result.status === 0 && result.stdout.trim().length > 0) return true;
  if (/E404|404 Not Found|No match found/.test(result.stderr)) return false;
  throw new Error(`npm view ${entry.name}@${entry.version} failed:\n${result.stderr.trim()}`);
}

/**
 * What a package would actually ship. Tests and build metadata are compiled into `dist` beside
 * the code, so an unguarded `files` field publishes them — 40% of the engine's tarball, once.
 */
function packedFiles(entry: PublishablePackage): string[] {
  const result = run("npm", ["pack", "--dry-run", "--json"], entry.directory);
  if (result.status !== 0)
    throw new Error(`npm pack ${entry.name} failed:\n${result.stderr.trim()}`);
  const jsonStart = result.stdout.indexOf("[");
  const [report] = JSON.parse(
    jsonStart >= 0 ? result.stdout.slice(jsonStart) : result.stdout,
  ) as Array<{ files: Array<{ path: string }> }>;
  return (report?.files ?? []).map((file) => file.path);
}

function refuseStrayFiles(entry: PublishablePackage): void {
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

const provenance = provenanceAvailable();
const candidates = findPublishablePackages(repoRoot);
assertR6ReleaseReady(
  candidates.map((entry) => entry.version),
  repoRoot,
);

const pending: PublishablePackage[] = [];
const publishedAlready: PublishablePackage[] = [];
for (const entry of candidates) {
  if (alreadyPublished(entry)) publishedAlready.push(entry);
  else pending.push(entry);
}

// Validate every pending dist-tag before publishing or announcing pending packages.
for (const entry of pending) {
  prereleaseDistTag(entry.version);
}

if (detectOnly) {
  const pendingIds = pending.map((entry) => `${entry.name}@${entry.version}`);
  const alreadyIds = publishedAlready.map((entry) => `${entry.name}@${entry.version}`);
  if (writeGithubOutput && process.env.GITHUB_OUTPUT) {
    appendFileSync(
      process.env.GITHUB_OUTPUT,
      `has_pending=${pending.length > 0 ? "true" : "false"}\npending=${pendingIds.join(",")}\n`,
    );
  }
  if (writeGithubOutput && process.env.GITHUB_STEP_SUMMARY) {
    const summary =
      pending.length > 0
        ? `### Release pending for ${String(pending.length)} package(s)\n${pendingIds.map((id) => `- \`${id}\``).join("\n")}\n`
        : "### No unpublished package versions — skipping release conformance and npm publish\n";
    appendFileSync(process.env.GITHUB_STEP_SUMMARY, summary);
  }
  if (emitJson) {
    process.stdout.write(
      `${JSON.stringify({
        hasPending: pending.length > 0,
        pending: pendingIds,
        alreadyPublished: alreadyIds,
      })}\n`,
    );
  } else if (pending.length === 0) {
    console.log("Every package's version is already on npm. Nothing to publish.");
  } else {
    console.log(`Pending publication (${String(pending.length)}): ${pendingIds.join(", ")}.`);
  }
  process.exit(0);
}

if (pending.length === 0) {
  console.log("Every package's version is already on npm. Nothing to publish.");
  process.exit(0);
}

// Validate every pending tarball BEFORE publishing the first package so a stray file in a later
// package cannot leave a half-published release on npm.
for (const entry of pending) {
  refuseStrayFiles(entry);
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
