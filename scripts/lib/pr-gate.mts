/**
 * Pull-request and pre-push gate escalation planner.
 *
 * Closes the PR-to-main parity gap without slowing down ordinary feature PRs:
 * - Release PRs (version bump, `versions.json`, `r6-acceptance.json`, or `release` label)
 *   escalate to the full main CI gate AND release preflight + conformance gates before merge.
 * - CI/release/test-config PRs (or `full-ci` label) escalate to the full main CI gate before merge.
 * - Site PRs (`apps/site/**`) run Chromium site Playwright tests on the PR itself.
 * - Manifest/packaging PRs run `test:consumer` on the PR itself.
 * - Companion package source PRs (`devtools`, `export`, `kysely`, `react`) enforce their exact
 *   per-package coverage floors on the PR itself in seconds.
 */
import { onlyScriptsChanged } from "./affected-tests.mts";
import { extractPublishableVersion } from "./release.mts";

/** Companion packages whose suites are fast enough to enforce coverage floors on every PR. */
export const FAST_COVERAGE_PACKAGES = ["devtools", "export", "kysely", "react"] as const;
export type FastCoveragePackage = (typeof FAST_COVERAGE_PACKAGES)[number];

export interface PrGateInput {
  readonly changedFiles: readonly string[];
  readonly readAtBase: (file: string) => string | null;
  readonly readCurrent: (file: string) => string | null;
  readonly labels?: readonly string[];
}

export interface PrGatePlan {
  readonly releasePr: boolean;
  readonly fullCi: boolean;
  readonly runSiteBrowser: boolean;
  readonly runConsumerSmoke: boolean;
  readonly coveragePackages: readonly FastCoveragePackage[];
  readonly releaseTriggers: readonly string[];
  readonly fullCiTriggers: readonly string[];
}

const PUBLISHABLE_MANIFEST = /^packages\/[^/]+\/package\.json$/u;

const FULL_CI_INFRA_PATTERNS: readonly RegExp[] = [
  /^\.github\/(workflows|actions)\//u,
  /^\.githooks\//u,
  /^pnpm-lock\.yaml$/u,
  /^pnpm-workspace\.yaml$/u,
  /^package\.json$/u,
  /^vitest[^/]*\.config\.ts$/u,
  /^vite\.[^/]+\.config\.ts$/u,
  /^playwright[^/]*\.config\./u,
  /^playwright\.shared\.mjs$/u,
  /^playwright-flaky-reporter\.mjs$/u,
  /^eslint\.config\./u,
  /(?:^|\/)tsconfig[^/]*\.json$/u,
  /^scripts\/ci-install\.sh$/u,
  /^scripts\/(version|publish-packages|release-preflight|consumer-smoke|fast-check|pr-gate|check-package-coverage|build-artifact|verify-release-ci|test-durations|slim-vitest-durations)\.mts$/u,
  /^scripts\/(prepare-package|strip-dist-comments|test-parts|test-shards|check-parts)\.m?js$/u,
  /^scripts\/(test-parts|test-shards|check-parts|browser-gate)\.(?:mts|ts)$/u,
  /^scripts\/(test-durations|browser-durations)\.json$/u,
  /^scripts\/lib\/(release|release-ci-gate|pr-gate|affected-tests|r6-acceptance|browser-gate)\.mts$/u,
];

export function planPrGate(input: PrGateInput): PrGatePlan {
  const changed = [...new Set(input.changedFiles)].sort();
  const labels = new Set((input.labels ?? []).map((label) => label.trim().toLowerCase()));
  const releaseTriggers: string[] = [];
  const fullCiTriggers: string[] = [];

  for (const file of changed) {
    if (PUBLISHABLE_MANIFEST.test(file)) {
      const before = extractPublishableVersion(input.readAtBase(file));
      const after = extractPublishableVersion(input.readCurrent(file));
      if (after !== null && before !== after) {
        releaseTriggers.push(`version bump in ${file} (${before ?? "new"} -> ${after})`);
      }
    }
    if (file === "apps/site/public/versions.json") {
      releaseTriggers.push("apps/site/public/versions.json changed");
    }
    if (file === "packages/core/r6-acceptance.json") {
      releaseTriggers.push("packages/core/r6-acceptance.json changed");
    }
  }
  if (labels.has("release")) {
    releaseTriggers.push('PR label "release"');
  }

  const releasePr = releaseTriggers.length > 0;
  fullCiTriggers.push(...releaseTriggers);

  if (labels.has("full-ci")) {
    fullCiTriggers.push('PR label "full-ci"');
  }
  for (const file of changed) {
    if (FULL_CI_INFRA_PATTERNS.some((pattern) => pattern.test(file))) {
      fullCiTriggers.push(`CI/release infrastructure file ${file}`);
    }
  }

  const fullCi = fullCiTriggers.length > 0;
  const runSiteBrowser = fullCi || changed.some((file) => file.startsWith("apps/site/"));
  const runConsumerSmoke =
    fullCi ||
    changed.some(
      (file) =>
        file === "scripts/prepare-package.mjs" ||
        file.startsWith("scripts/consumer-smoke/") ||
        (PUBLISHABLE_MANIFEST.test(file) &&
          !onlyScriptsChanged(input.readAtBase(file), input.readCurrent(file))),
    );

  const coveragePackages: FastCoveragePackage[] = fullCi
    ? []
    : FAST_COVERAGE_PACKAGES.filter((pkg) =>
        changed.some((file) => file.startsWith(`packages/${pkg}/src/`)),
      );

  return {
    releasePr,
    fullCi,
    runSiteBrowser,
    runConsumerSmoke,
    coveragePackages,
    releaseTriggers,
    fullCiTriggers,
  };
}
