import { describe, expect, it } from "vitest";
import { planPrGate } from "./lib/pr-gate.mts";
import {
  extractChangelogHeading,
  findMismatchedSiteChangelogHeadings,
  formatUtcChangelogDate,
  prereleaseDistTag,
} from "./lib/release.mts";

const manifest = (name: string, version: string, extra: Record<string, unknown> = {}) =>
  JSON.stringify({ name, version, ...extra });

describe("release helpers", () => {
  it("extracts line-anchored changelog headings and finds site.spec.ts date mismatches", () => {
    const changelog = [
      "# Changelog",
      "",
      "## 1.0.0-beta.1 — December 16, 2026",
      "",
      "Release packages: `@minnowdb/core@1.0.0-beta.1`.",
    ].join("\n");
    const heading = extractChangelogHeading(changelog, "1.0.0-beta.1");
    expect(heading).toBe("## 1.0.0-beta.1 — December 16, 2026");
    expect(extractChangelogHeading("mentions ## 1.0.0-beta.1 — inline", "1.0.0-beta.1")).toBeNull();
    expect(extractChangelogHeading("## 1.0.0-beta.1 —   \n", "1.0.0-beta.1")).toBeNull();

    const staleSpec = [
      'expect(releases).toContain("## 1.0.0-beta.1 — December 15, 2026");',
      'expect(releases).toContain("## 0.5.0 — August 26, 2026");',
    ].join("\n");
    expect(findMismatchedSiteChangelogHeadings(staleSpec, "1.0.0-beta.1", heading ?? "")).toEqual([
      "## 1.0.0-beta.1 — December 15, 2026",
    ]);

    const syncedSpec = staleSpec.replace("December 15, 2026", "December 16, 2026");
    expect(findMismatchedSiteChangelogHeadings(syncedSpec, "1.0.0-beta.1", heading ?? "")).toEqual(
      [],
    );
  });

  it("formats changelog dates deterministically in UTC across day boundaries", () => {
    // 2026-12-16T02:04:29Z is Dec 15 in EST (UTC-5), but always Dec 16 in UTC.
    expect(formatUtcChangelogDate(new Date("2026-12-16T02:04:29Z"))).toBe("December 16, 2026");
  });

  it("derives valid npm prerelease dist-tags and rejects numeric-only channels", () => {
    expect(prereleaseDistTag("1.0.0")).toBeUndefined();
    expect(prereleaseDistTag("1.0.0-beta.1")).toBe("beta");
    expect(prereleaseDistTag("1.0.0-rc.2")).toBe("rc");
    expect(() => prereleaseDistTag("1.0.0-0")).toThrow(/alphabetic dist-tag channel/u);
  });
});

describe("planPrGate", () => {
  const emptyReads = {
    readAtBase: () => null,
    readCurrent: () => null,
  };

  it("keeps ordinary core PRs on the fast affected-test lane", () => {
    const plan = planPrGate({
      changedFiles: ["packages/core/src/next/exec/run.ts"],
      ...emptyReads,
    });
    expect(plan).toMatchObject({
      releasePr: false,
      fullCi: false,
      runSiteBrowser: false,
      runConsumerSmoke: false,
      coveragePackages: [],
    });
  });

  it("enforces per-package coverage on companion package source PRs", () => {
    const plan = planPrGate({
      changedFiles: [
        "packages/export/src/index.ts",
        "packages/kysely/src/live.ts",
        "packages/kysely/src/live.test.ts",
      ],
      ...emptyReads,
    });
    expect(plan).toMatchObject({
      releasePr: false,
      fullCi: false,
      runSiteBrowser: false,
      runConsumerSmoke: false,
      coveragePackages: ["export", "kysely"],
    });
  });

  it("enables Chromium site tests on apps/site/** PRs", () => {
    const plan = planPrGate({
      changedFiles: ["apps/site/content/docs/changelog.mdx"],
      ...emptyReads,
    });
    expect(plan).toMatchObject({
      releasePr: false,
      fullCi: false,
      runSiteBrowser: true,
      runConsumerSmoke: false,
      coveragePackages: [],
    });
  });

  it("enables consumer smoke on non-scripts package manifest changes without escalating to release", () => {
    const base = manifest("@minnowdb/core", "1.0.0-beta.1", {
      files: ["dist"],
      scripts: { build: "tsc" },
    });
    const next = manifest("@minnowdb/core", "1.0.0-beta.1", {
      files: ["dist", "README.md"],
      scripts: { build: "tsc" },
    });
    const plan = planPrGate({
      changedFiles: ["packages/core/package.json"],
      readAtBase: () => base,
      readCurrent: () => next,
    });
    expect(plan).toMatchObject({
      releasePr: false,
      fullCi: false,
      runConsumerSmoke: true,
    });

    const scriptsOnly = planPrGate({
      changedFiles: ["packages/core/package.json"],
      readAtBase: () => base,
      readCurrent: () =>
        manifest("@minnowdb/core", "1.0.0-beta.1", {
          files: ["dist"],
          scripts: { build: "tsc -b" },
        }),
    });
    expect(scriptsOnly.runConsumerSmoke).toBe(false);
    expect(scriptsOnly.releasePr).toBe(false);
  });

  it("escalates release PRs on version bumps, versions.json, r6-acceptance.json, or release label", () => {
    const bump = planPrGate({
      changedFiles: ["packages/core/package.json", "packages/export/src/index.ts"],
      readAtBase: (file) =>
        file === "packages/core/package.json" ? manifest("@minnowdb/core", "1.0.0-beta.1") : null,
      readCurrent: (file) =>
        file === "packages/core/package.json" ? manifest("@minnowdb/core", "1.0.0-beta.2") : null,
    });
    expect(bump).toMatchObject({
      releasePr: true,
      fullCi: true,
      runSiteBrowser: true,
      runConsumerSmoke: true,
      coveragePackages: [],
    });
    expect(bump.releaseTriggers[0]).toContain("1.0.0-beta.1 -> 1.0.0-beta.2");

    for (const file of ["apps/site/public/versions.json", "packages/core/r6-acceptance.json"]) {
      const plan = planPrGate({ changedFiles: [file], ...emptyReads });
      expect(plan.releasePr, file).toBe(true);
      expect(plan.fullCi, file).toBe(true);
    }

    const labeled = planPrGate({
      changedFiles: ["README.md"],
      labels: ["Release"],
      ...emptyReads,
    });
    expect(labeled.releasePr).toBe(true);
    expect(labeled.fullCi).toBe(true);
  });

  it("escalates CI/workflow/config PRs and full-ci labeled PRs to full CI without release conformance", () => {
    for (const file of [
      ".github/workflows/ci.yml",
      ".githooks/pre-push",
      "pnpm-lock.yaml",
      "pnpm-workspace.yaml",
      "package.json",
      "vitest.config.ts",
      "vite.library.config.ts",
      "vite.next-owner.config.ts",
      "playwright.shared.mjs",
      "playwright-flaky-reporter.mjs",
      "eslint.config.js",
      "packages/core/tsconfig.json",
      "scripts/ci-install.sh",
      "scripts/build-artifact.mts",
      "scripts/verify-release-ci.mts",
      "scripts/lib/release-ci-gate.mts",
      "scripts/strip-dist-comments.mjs",
      "scripts/test-parts.mjs",
      "scripts/test-shards.ts",
      "scripts/test-durations.mts",
      "scripts/test-durations.json",
      "scripts/browser-durations.json",
      "scripts/slim-vitest-durations.mts",
      "scripts/version.mts",
    ]) {
      const plan = planPrGate({ changedFiles: [file], ...emptyReads });
      expect(plan.fullCi, file).toBe(true);
      expect(plan.releasePr, file).toBe(false);
    }

    const labeled = planPrGate({
      changedFiles: ["packages/core/src/next/exec/run.ts"],
      labels: ["full-ci"],
      ...emptyReads,
    });
    expect(labeled.fullCi).toBe(true);
    expect(labeled.releasePr).toBe(false);
  });
});
