/**
 * The workspace's versions.
 *
 * Every published package shares a major version, and moves independently inside it. A major is
 * the compatibility line: `@minnowdb/kysely@2.x` works with later `@minnowdb/core@2.x` releases
 * at or above its declared dependency floor. The adapter is built on the engine's published
 * primitives, and a change that breaks that cross-package contract is by definition a major one.
 * Below that line each package releases at its own pace, so a fix to the devtools console does not
 * have to drag the engine's version along with it.
 *
 * That invariant is what this script writes and checks. Internal dependencies use a floor at the
 * sibling release this package was built against and a ceiling at the next shared major, so npm
 * refuses an incompatible engine version on its own.
 *
 *   pnpm run version:check                      verify the workspace agrees with itself
 *   pnpm run version:set -- minor @minnowdb/core  move one package inside the shared major
 *   pnpm run version:set -- 0.1.1 @minnowdb/kysely
 *   pnpm run version:set -- major               move every package to the next major, together
 *
 * The private packages — the repository root and the docs site — mirror `@minnowdb/core`, which
 * is the version the site documents.
 *
 * None of this describes the data the engine writes. Stored formats carry their own versions
 * (`DURABLE_FORMATS` in packages/core/src/next/durable-format.ts), which move on their own
 * schedule; the frozen fixtures in packages/core/format-fixtures/ are keyed to those.
 */
import { assertR6ReleaseReady } from "./lib/r6-acceptance.mts";
import {
  extractChangelogHeading,
  findMismatchedSiteChangelogHeadings,
  formatUtcChangelogDate,
  prereleaseDistTag,
} from "./lib/release.mts";
import { spawnSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const versionsFile = path.join(repoRoot, "apps/site/public/versions.json");
const changelogFile = path.join(repoRoot, "apps/site/content/docs/changelog.mdx");
const engineOrderFile = path.join(repoRoot, "packages/core/src/next/owner/engine-version.ts");
const siteSpecFile = path.join(repoRoot, "apps/site/tests/site.spec.ts");
const SEMVER = /^(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?$/;
const DEPENDENCY_FIELDS = ["dependencies", "devDependencies", "peerDependencies"] as const;
/** The package the docs describe, and the one the private manifests follow. */
const ENGINE = "@minnowdb/core";

interface Manifest {
  name?: string;
  version?: string;
  private?: boolean;
  workspaces?: string[];
  [field: string]: unknown;
}

interface WorkspacePackage {
  /** Path relative to the repository root, as it reads in an error message. */
  relativePath: string;
  file: string;
  manifest: Manifest;
}

interface Version {
  major: number;
  minor: number;
  patch: number;
  prerelease: readonly string[];
}

function parseVersion(version: string | undefined): Version | undefined {
  const parsed = SEMVER.exec(version ?? "");
  if (parsed === null) return undefined;
  return {
    major: Number(parsed[1]),
    minor: Number(parsed[2]),
    patch: Number(parsed[3]),
    prerelease: parsed[4] === undefined ? [] : parsed[4].split("."),
  };
}

function comparePrerelease(a: readonly string[], b: readonly string[]): number {
  if (a.length === 0 && b.length === 0) return 0;
  if (a.length === 0) return 1;
  if (b.length === 0) return -1;
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    const left = a[i] ?? "";
    const right = b[i] ?? "";
    if (left === right) continue;
    const leftNum = /^\d+$/.test(left);
    const rightNum = /^\d+$/.test(right);
    if (leftNum && rightNum) return Number(left) < Number(right) ? -1 : 1;
    if (leftNum !== rightNum) return leftNum ? -1 : 1;
    return left < right ? -1 : 1;
  }
  return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
}

/** Ordered SemVer 2.0.0 comparison, so a dependency floor can be checked against what is actually installed. */
function atMost(floor: Version, version: Version): boolean {
  if (floor.major !== version.major) return floor.major < version.major;
  if (floor.minor !== version.minor) return floor.minor < version.minor;
  if (floor.patch !== version.patch) return floor.patch < version.patch;
  return comparePrerelease(floor.prerelease, version.prerelease) <= 0;
}

/** The range a package depends on a sibling by: this version or later, inside the shared major. */
function dependencyRange(siblingVersion: string, major: number): string {
  return `>=${siblingVersion} <${String(major + 1)}.0.0`;
}

/** Which major compatibility line a documentation build belongs to. */
function docsLabel(version: string): string {
  const parsed = parseVersion(version);
  if (parsed === undefined) return version;
  return `${String(parsed.major)}.x`;
}

/** Where a frozen major line is served after the next major replaces it at the site root. */
function docsArchivePath(version: string): string {
  const parsed = parseVersion(version);
  return parsed === undefined ? `/${version}/` : `/v${String(parsed.major)}/`;
}

const ENGINE_ORDER = /^(export const ENGINE_VERSION = )([\d_]+)(;)$/m;

/** The engine's place in the order of builds (owner/engine-version.ts); a pre-release has its release's. */
function engineOrder(version: string): number {
  const { major, minor, patch } = parseVersion(version) ?? { major: 0, minor: 0, patch: 0 };
  if (minor > 999 || patch > 999)
    throw new Error(`${version}: ENGINE_VERSION has room for minor and patch versions up to 999`);
  return major * 1_000_000 + minor * 1_000 + patch;
}

function readManifest(file: string): Manifest {
  return JSON.parse(readFileSync(file, "utf8")) as Manifest;
}

function packageAt(relativePath: string): WorkspacePackage {
  const file = path.join(repoRoot, relativePath);
  return { relativePath, file, manifest: readManifest(file) };
}

const root = packageAt("package.json");

/** Every package the root manifest claims, plus the root itself, in a stable order. */
function workspacePackages(): WorkspacePackage[] {
  const directories = (root.manifest.workspaces ?? []).flatMap((pattern) => {
    // The manifest uses `packages/*` and `apps/*`; anything fancier is not worth a glob library.
    if (!pattern.endsWith("/*")) return [pattern];
    const parent = pattern.slice(0, -2);
    return readdirSync(path.join(repoRoot, parent), { withFileTypes: true })
      .filter((entry) => entry.isDirectory())
      .map((entry) => `${parent}/${entry.name}`)
      .sort();
  });

  // A directory without a manifest is not a workspace, whatever the glob matched.
  return [
    root,
    ...directories
      .map((directory) => `${directory}/package.json`)
      .filter((relativePath) => existsSync(path.join(repoRoot, relativePath)))
      .map(packageAt),
  ];
}

/** The packages that are actually published, which is what a user can install a mismatch of. */
function isPublished(entry: WorkspacePackage): boolean {
  return entry.manifest.private !== true && entry !== root;
}

function internalDependencies(manifest: Manifest): Array<[string, string]> {
  return DEPENDENCY_FIELDS.flatMap((field) => {
    const dependencies = manifest[field] as Record<string, string> | undefined;
    return Object.entries(dependencies ?? {}).filter(([name]) => name.startsWith("@minnowdb/"));
  });
}

interface DocsVersion {
  version: string;
  label: string;
  path: string;
}

interface DocsVersions {
  current: DocsVersion;
  archived: DocsVersion[];
}

function readDocsVersions(): DocsVersions {
  return JSON.parse(readFileSync(versionsFile, "utf8")) as DocsVersions;
}

function check(): number {
  const packages = workspacePackages();
  const published = packages.filter(isPublished);
  const problems: string[] = [];
  const versions = new Map<string, string>();

  for (const entry of published) {
    const version = entry.manifest.version;
    if (parseVersion(version) === undefined) {
      problems.push(`${entry.relativePath}: version "${version ?? ""}" is not a semantic version`);
      continue;
    }
    try {
      prereleaseDistTag(version ?? "");
    } catch (error) {
      problems.push(
        `${entry.relativePath}: ${error instanceof Error ? error.message : String(error)}`,
      );
    }
    versions.set(entry.manifest.name ?? entry.relativePath, version ?? "");
  }

  try {
    assertR6ReleaseReady([...versions.values()], repoRoot);
  } catch (error) {
    problems.push(error instanceof Error ? error.message : String(error));
  }

  const majors = new Set([...versions.values()].map((version) => parseVersion(version)?.major));
  if (majors.size > 1) {
    problems.push(
      `the published packages are on different majors, and a major is the compatibility line: ${[
        ...versions,
      ]
        .map(([name, version]) => `${name}@${version}`)
        .join(", ")}`,
    );
  }
  const major = [...majors][0] ?? 0;

  const engineVersion = versions.get(ENGINE);
  if (engineVersion !== undefined) {
    for (const entry of packages) {
      if (isPublished(entry)) continue;
      if (entry.manifest.version !== undefined && entry.manifest.version !== engineVersion) {
        problems.push(
          `${entry.relativePath}: private manifest is on ${entry.manifest.version}, and must mirror ${ENGINE}@${engineVersion}`,
        );
      }
    }
  }

  // Open tabs of two builds decide by this number which of them runs the database.
  if (engineVersion !== undefined) {
    const found = ENGINE_ORDER.exec(readFileSync(engineOrderFile, "utf8"))?.[2] ?? "missing";
    const expected = engineOrder(engineVersion);
    if (Number(found.replaceAll("_", "")) !== expected)
      problems.push(
        `${path.relative(repoRoot, engineOrderFile)}: ENGINE_VERSION is ${found}, and ${ENGINE}@${engineVersion} is ${String(expected)}`,
      );
  }

  for (const entry of packages) {
    for (const [name, range] of internalDependencies(entry.manifest)) {
      const siblingVersion = versions.get(name);
      if (siblingVersion === undefined) continue;
      const expectedCeiling = `<${String(major + 1)}.0.0`;
      const floorText = /^>=(\S+)/.exec(range)?.[1];
      const floor = parseVersion(floorText);
      if (floor === undefined || !range.endsWith(expectedCeiling)) {
        problems.push(
          `${entry.relativePath}: depends on ${name}@${range}, and the compatibility range is ` +
            `"${dependencyRange(siblingVersion, major)}" or an older floor below the same ceiling`,
        );
      } else if (!atMost(floor, parseVersion(siblingVersion) ?? floor)) {
        problems.push(
          `${entry.relativePath}: requires ${name}@${range}, and ${name} is on ${siblingVersion}`,
        );
      }
    }
  }

  // The site publishes this file, and the picker in the docs sidebar reads it. A version left
  // behind here is a reader told they are on a release that no longer exists.
  const docsVersions = readDocsVersions();
  const documented = docsVersions.current;
  if (engineVersion !== undefined && documented.version !== engineVersion) {
    problems.push(
      `apps/site/public/versions.json: the current docs claim ${documented.version}, and ${ENGINE} is on ${engineVersion}`,
    );
  }
  if (engineVersion !== undefined && documented.label !== docsLabel(engineVersion)) {
    problems.push(
      `apps/site/public/versions.json: the current docs label is "${documented.label}", and major ${String(major)} must be listed as "${docsLabel(engineVersion)}"`,
    );
  }
  if (documented.path !== "/") {
    problems.push(
      `apps/site/public/versions.json: the current docs must be served at "/", not "${documented.path}"`,
    );
  }

  // A package version is not releasable until a reader can find its notes. Checking every
  // current published version also catches an adapter-only release where the engine does not
  // move and a core-version heading alone would be insufficient.
  const changelog = readFileSync(changelogFile, "utf8");
  const changelogHeading =
    engineVersion === undefined ? null : extractChangelogHeading(changelog, engineVersion);
  if (engineVersion !== undefined && changelogHeading === null) {
    problems.push(
      `apps/site/content/docs/changelog.mdx: add a "## ${engineVersion} — ${formatUtcChangelogDate()}" release heading`,
    );
  }
  if (engineVersion !== undefined && changelogHeading !== null && existsSync(siteSpecFile)) {
    const siteSpec = readFileSync(siteSpecFile, "utf8");
    for (const mismatch of findMismatchedSiteChangelogHeadings(
      siteSpec,
      engineVersion,
      changelogHeading,
    )) {
      problems.push(
        `apps/site/tests/site.spec.ts: expects "${mismatch}", but apps/site/content/docs/changelog.mdx has "${changelogHeading}"`,
      );
    }
  }
  for (const [name, version] of versions) {
    const release = `\`${name}@${version}\``;
    if (!changelog.includes(release)) {
      problems.push(`apps/site/content/docs/changelog.mdx: add release notes naming ${release}`);
    }
  }

  const documentedMajors = new Set<number>();
  if (engineVersion !== undefined)
    documentedMajors.add(parseVersion(engineVersion)?.major ?? major);
  for (const archived of docsVersions.archived) {
    const archivedVersion = parseVersion(archived.version);
    if (archivedVersion === undefined) {
      problems.push(
        `apps/site/public/versions.json: archived docs version "${archived.version}" is not semantic`,
      );
      continue;
    }
    if (documentedMajors.has(archivedVersion.major)) {
      problems.push(
        `apps/site/public/versions.json: major ${String(archivedVersion.major)} is listed more than once`,
      );
    }
    documentedMajors.add(archivedVersion.major);
    if (archived.label !== docsLabel(archived.version)) {
      problems.push(
        `apps/site/public/versions.json: ${archived.version} must be labeled "${docsLabel(archived.version)}"`,
      );
    }
    if (archived.path !== docsArchivePath(archived.version)) {
      problems.push(
        `apps/site/public/versions.json: ${archived.version} must be served at "${docsArchivePath(archived.version)}"`,
      );
    }
  }

  if (problems.length > 0) {
    console.error("The workspace's versions disagree:\n");
    for (const problem of problems) console.error(`  ${problem}`);
    console.error("\nRun `pnpm run version:set` to write them, or fix the manifests by hand.");
    return 1;
  }

  console.log(
    `Major ${String(major)}: ${[...versions].map(([name, version]) => `${name}@${version}`).join(", ")}.`,
  );
  return 0;
}

/** Resolve `major`/`minor`/`patch` against a current version, or take a literal one. */
function resolveVersion(argument: string, current: string): string {
  if (SEMVER.test(argument)) return argument;
  const parsed = parseVersion(current);
  if (parsed === undefined) throw new Error(`the version "${current}" is not a semantic version`);

  switch (argument) {
    case "major":
      return `${String(parsed.major + 1)}.0.0`;
    case "minor":
      return `${String(parsed.major)}.${String(parsed.minor + 1)}.0`;
    case "patch":
      return `${String(parsed.major)}.${String(parsed.minor)}.${String(parsed.patch + 1)}`;
    default:
      throw new Error(`"${argument}" is neither a semantic version nor major, minor, or patch`);
  }
}

/**
 * A textual edit rather than a rewrite of the parsed object: package.json files are read by
 * people and diffed in review, and JSON.stringify would reorder nothing but reformat plenty.
 */
function writeManifest(
  entry: WorkspacePackage,
  version: string | undefined,
  major: number,
  updateDependencies: boolean,
): void {
  let text = readFileSync(entry.file, "utf8");
  if (version !== undefined) {
    text = text.replace(
      /^(\s*"version":\s*")[^"]*(",?)$/m,
      (_match, prefix: string, suffix: string) => `${prefix}${version}${suffix}`,
    );
  }
  if (updateDependencies) {
    for (const [name] of internalDependencies(entry.manifest)) {
      const sibling = siblingVersions.get(name);
      if (sibling === undefined) continue;
      const dependency = new RegExp(`^(\\s*"${name.replace("/", "\\/")}":\\s*")[^"]*(",?)$`, "m");
      text = text.replace(
        dependency,
        (_match, prefix: string, suffix: string) =>
          `${prefix}${dependencyRange(sibling, major)}${suffix}`,
      );
    }
  }
  writeFileSync(entry.file, text);
}

const siblingVersions = new Map<string, string>();

function set(argument: string, packageName: string | undefined): number {
  const packages = workspacePackages();
  const published = packages.filter(isPublished);
  const currentMajor = parseVersion(published[0]?.manifest.version)?.major ?? 0;

  const allFlag = packageName === "--all";
  const target =
    packageName === undefined || allFlag
      ? undefined
      : published.find((entry) => entry.manifest.name === packageName);
  if (packageName !== undefined && !allFlag && target === undefined) {
    console.error(
      `"${packageName}" is not a published package. They are: ${published.map((entry) => entry.manifest.name).join(", ")}.`,
    );
    return 2;
  }

  // A major is the compatibility line, so it never moves for one package on its own.
  const wholeWorkspace =
    allFlag ||
    argument === "major" ||
    (SEMVER.test(argument) && parseVersion(argument)?.major !== currentMajor);

  if (wholeWorkspace && target !== undefined) {
    console.error(
      `${argument} moves the major, which every package shares. Run it without a package name.`,
    );
    return 2;
  }
  if (!wholeWorkspace && target === undefined) {
    console.error(
      "Inside a major each package moves on its own, so this needs a package name (or --all):\n" +
        `  pnpm run version:set -- ${argument} ${ENGINE}`,
    );
    return 2;
  }

  const moved = new Map<string, string>();
  let major = currentMajor;

  if (wholeWorkspace) {
    const next = resolveVersion(argument, published[0]?.manifest.version ?? "0.0.0");
    major = parseVersion(next)?.major ?? currentMajor;
    for (const entry of packages) {
      moved.set(entry.relativePath, next);
    }
  } else {
    const next = resolveVersion(argument, target?.manifest.version ?? "0.0.0");
    if (parseVersion(next)?.major !== currentMajor) {
      console.error(`${next} leaves major ${String(currentMajor)}, which every package shares.`);
      return 2;
    }
    moved.set(target?.relativePath ?? "", next);
    // The private manifests mirror the engine, since that is the version the site documents.
    if (target?.manifest.name === ENGINE) {
      for (const entry of packages.filter((candidate) => !isPublished(candidate))) {
        moved.set(entry.relativePath, next);
      }
    }
  }

  // A released package's floor records the siblings that release was built against. Do not
  // silently change an unchanged published manifest: the publisher keys on version and would not
  // publish those new bytes. Moved packages and private workspace manifests follow the versions
  // selected by this command.
  siblingVersions.clear();
  for (const entry of published) {
    siblingVersions.set(
      entry.manifest.name ?? "",
      moved.get(entry.relativePath) ?? entry.manifest.version ?? "",
    );
  }

  for (const entry of packages) {
    const next = moved.get(entry.relativePath);
    writeManifest(entry, next, major, next !== undefined || !isPublished(entry));
  }

  const engineVersion = siblingVersions.get(ENGINE) ?? "";
  const list = readDocsVersions();
  const previous = list.current;
  list.current = { version: engineVersion, label: docsLabel(engineVersion), path: "/" };
  writeFileSync(versionsFile, `${JSON.stringify(list, null, 2)}\n`);

  writeFileSync(
    engineOrderFile,
    readFileSync(engineOrderFile, "utf8").replace(
      ENGINE_ORDER,
      (_match, before: string, _old: string, after: string) =>
        `${before}${engineOrder(engineVersion).toLocaleString("en-US").replaceAll(",", "_")}${after}`,
    ),
  );

  // pnpm install --frozen-lockfile fails outright when the lockfile disagrees with a manifest, so
  // the lockfile is part of the version bump rather than something to remember afterwards.
  const install = spawnSync("pnpm", ["install", "--lockfile-only"], {
    cwd: repoRoot,
    stdio: "inherit",
  });
  if (install.status !== 0) {
    console.error("The manifests were written, but refreshing pnpm-lock.yaml failed.");
    return install.status ?? 1;
  }

  for (const entry of published) {
    const next = moved.get(entry.relativePath);
    if (next !== undefined) console.log(`${entry.manifest.name ?? ""} -> ${next}`);
  }
  if (docsLabel(engineVersion) !== previous.label) {
    const archivePath = docsArchivePath(previous.version).replace(/\/$/, "");
    console.log(
      `The docs at / now document ${docsLabel(engineVersion)}. To keep ${previous.label} readable, ` +
        `build @minnowdb/core@${previous.version} with SITE_BASE_PATH=${archivePath}, copy its ` +
        `static output into apps/site/public${archivePath}, and add it to the \`archived\` list ` +
        "in apps/site/public/versions.json before publishing the new major.",
    );
  }
  console.log(
    `Add "## ${engineVersion} — ${formatUtcChangelogDate()}" and the published versions/migration notes to apps/site/content/docs/changelog.mdx, then commit the result. After publication succeeds, the release workflow tags each published package.`,
  );
  return 0;
}

const [mode, argument, packageName] = process.argv.slice(2);
if (mode === "check") {
  process.exit(check());
} else if (mode === "set" && argument !== undefined) {
  process.exit(set(argument, packageName));
} else {
  console.error(
    "Usage: version.mts check | set major | set <minor|patch|version> <@minnowdb/package>",
  );
  process.exit(2);
}
