/**
 * Dependency-free release metadata and version/changelog validation helpers.
 *
 * Uses only Node built-ins so `scripts/version.mts` and `scripts/publish-packages.mts` continue
 * running cleanly under bare `node` in isolated fixtures as well as `vite-node`.
 */
import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";

export interface PublishablePackage {
  readonly name: string;
  readonly version: string;
  readonly directory: string;
  readonly relativePath: string;
}

interface RawManifest {
  name?: string;
  version?: string;
  private?: boolean;
}

/**
 * Derive the npm dist-tag for a prerelease version (e.g. `1.0.0-beta.1` -> `"beta"`).
 * Stable versions return `undefined` so npm updates `latest`. A prerelease whose first
 * identifier is not an alphabetic channel name throws rather than accidentally publishing
 * a prerelease to `latest`.
 */
export function prereleaseDistTag(version: string): string | undefined {
  const dash = version.indexOf("-");
  if (dash < 0) return undefined;
  const channel = version.slice(dash + 1).split(".")[0] ?? "";
  if (!/^[A-Za-z][0-9A-Za-z-]*$/u.test(channel)) {
    throw new Error(
      `Prerelease version "${version}" must start with an alphabetic dist-tag channel (for example, "-beta.1").`,
    );
  }
  return channel;
}

/** Every non-private workspace package under `packages/`, sorted by package name. */
export function findPublishablePackages(repoRoot: string): PublishablePackage[] {
  const packagesDir = path.join(repoRoot, "packages");
  if (!existsSync(packagesDir)) return [];
  return readdirSync(packagesDir, { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => ({
      directory: path.join(packagesDir, entry.name),
      relativePath: `packages/${entry.name}/package.json`,
      file: path.join(packagesDir, entry.name, "package.json"),
    }))
    .filter(({ file }) => existsSync(file))
    .map(({ directory, relativePath, file }) => ({
      directory,
      relativePath,
      manifest: JSON.parse(readFileSync(file, "utf8")) as RawManifest,
    }))
    .filter(
      (
        entry,
      ): entry is {
        directory: string;
        relativePath: string;
        manifest: RawManifest & { name: string; version: string };
      } =>
        entry.manifest.private !== true &&
        typeof entry.manifest.name === "string" &&
        typeof entry.manifest.version === "string",
    )
    .map(({ directory, relativePath, manifest }) => ({
      name: manifest.name,
      version: manifest.version,
      directory,
      relativePath,
    }))
    .sort((a, b) => a.name.localeCompare(b.name));
}

function escapeRegExp(text: string): string {
  return text.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");
}

/**
 * Find the line-anchored release heading for `engineVersion` in `changelog.mdx`, e.g.
 * `## 1.0.0-beta.1 — December 16, 2026`. Returns `null` when missing or missing its date/suffix.
 */
export function extractChangelogHeading(
  changelogText: string,
  engineVersion: string,
): string | null {
  const pattern = new RegExp(`^(## ${escapeRegExp(engineVersion)} — \\S.*)$`, "mu");
  const match = pattern.exec(changelogText);
  return match?.[1]?.trim() ?? null;
}

/**
 * Find hardcoded `## <engineVersion> — ...` assertions in `apps/site/tests/site.spec.ts` that
 * disagree with the actual heading in `apps/site/content/docs/changelog.mdx`.
 */
export function findMismatchedSiteChangelogHeadings(
  siteSpecText: string,
  engineVersion: string,
  expectedHeading: string,
): string[] {
  const pattern = new RegExp(`## ${escapeRegExp(engineVersion)} — [^"'\`\\r\\n]+`, "gu");
  const mismatches: string[] = [];
  for (const match of siteSpecText.matchAll(pattern)) {
    const found = match[0].trim();
    if (found !== expectedHeading && !mismatches.includes(found)) {
      mismatches.push(found);
    }
  }
  return mismatches;
}

/** Extract the `version` of a publishable package manifest JSON string, or `null` if private/invalid. */
export function extractPublishableVersion(manifestText: string | null): string | null {
  if (manifestText === null) return null;
  try {
    const parsed = JSON.parse(manifestText) as RawManifest;
    if (parsed.private === true || typeof parsed.version !== "string") return null;
    return parsed.version;
  } catch {
    return null;
  }
}

/** Format a Date in deterministic UTC human-readable changelog form (e.g. `December 16, 2026`). */
export function formatUtcChangelogDate(date: Date = new Date()): string {
  return new Intl.DateTimeFormat("en-US", {
    month: "long",
    day: "numeric",
    year: "numeric",
    timeZone: "UTC",
  }).format(date);
}
