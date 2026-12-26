import { fileURLToPath } from "node:url";
import { availableParallelism } from "node:os";
import { configDefaults, defineConfig } from "vitest/config";
import DurationSequencer from "./scripts/test-shards.ts";

const maintenanceWorkload = "packages/core/src/engine/maintenance-under-load.test.ts";
const modifyPressureWorkload = "packages/core/src/next/testing/modify-large-targets.test.ts";
/**
 * The preparation scaling check samples allocation with V8's optimizing tiers off and constant
 * sampling intervals, so its measure repeats exactly. Those are process-wide V8 flags: they are
 * startup arguments of this project's own workers, never toggled at run time, so no other test
 * file shares a worker with them.
 */
const preparationScaling = "packages/core/src/next/testing/native-preparation-scaling.test.ts";
const reachUnions = "packages/**/*.reach.test.ts";

/**
 * Set by CI on each part of the unit suite it spreads across runners (`.github/workflows/ci.yml`).
 * A part's coverage is partial by construction, so the part neither prints it nor judges it: it
 * travels in the part's blob report, and `vitest run --merge-reports --coverage` reports the
 * combined coverage of every part and enforces the floors below on it, exactly as one whole run
 * does. A whole run must never set this.
 */
const coveragePart = process.env.MINNOW_COVERAGE_PART === "1";

/**
 * Single source of truth for per-package coverage ratchets. Also read when
 * `MINNOW_COVERAGE_PACKAGES` narrows a PR coverage check to modified companion packages
 * (`scripts/check-package-coverage.mts`) so PRs enforce the exact same floors as `main`.
 */
const packageCoverageThresholds: Record<
  string,
  { statements: number; branches: number; functions: number; lines: number }
> = {
  "packages/core/src/**": { statements: 87, branches: 78, functions: 91, lines: 89 },
  "packages/devtools/src/**": { statements: 50, branches: 48, functions: 47, lines: 51 },
  "packages/export/src/**": { statements: 91, branches: 81, functions: 99, lines: 97 },
  "packages/kysely/src/**": { statements: 93, branches: 84, functions: 99, lines: 95 },
  "packages/react/src/**": { statements: 70, branches: 49, functions: 59, lines: 79 },
};

const coveragePackagesRaw = (process.env.MINNOW_COVERAGE_PACKAGES ?? "").trim();
const scopedCoveragePackages =
  coveragePackagesRaw === ""
    ? null
    : coveragePackagesRaw
        .split(",")
        .map((pkg) => pkg.trim())
        .filter((pkg) => pkg.length > 0);

if (scopedCoveragePackages !== null) {
  for (const pkg of scopedCoveragePackages) {
    const key = `packages/${pkg}/src/**`;
    if (!(key in packageCoverageThresholds)) {
      throw new Error(
        `MINNOW_COVERAGE_PACKAGES contains unknown package "${pkg}" (no threshold for "${key}")`,
      );
    }
  }
}

export default defineConfig({
  // The site's own modules import each other through the `@/` alias its tsconfig declares, so a
  // test of one of them resolves the same way the browser build does.
  resolve: {
    alias: [
      { find: "@/", replacement: `${fileURLToPath(new URL("./apps/site", import.meta.url))}/` },
      // A default-option PGlite starts from the run's initdb snapshot instead of running initdb
      // (scripts/pglite-snapshot.client.ts); exactly the bare package name, nothing under it.
      {
        find: /^@electric-sql\/pglite$/u,
        replacement: fileURLToPath(new URL("./scripts/pglite-snapshot.client.ts", import.meta.url)),
      },
      // A property whose pinned examples leave no random run throws
      // (scripts/fast-check-draws.client.ts).
      {
        find: /^fast-check$/u,
        replacement: fileURLToPath(
          new URL("./scripts/fast-check-draws.client.ts", import.meta.url),
        ),
      },
    ],
  },
  test: {
    // Each file may start whole engines and durable-store simulations. Unbounded file-level
    // parallelism turns CPU/heap contention into unrelated timeouts on large developer hosts.
    // Keep the existing deadlines and bound simultaneous heavy suites instead.
    maxWorkers: Math.min(4, availableParallelism()),
    // `--shard` splits by measured file duration rather than file count, and every run starts its
    // longest files first, so a quarter-hour file never starts last (scripts/test-shards.ts).
    sequence: { sequencer: DurationSequencer },
    // A fresh directory per run where split reach campaigns record what their files reached
    // (packages/core/src/testing/reach-union.ts).
    // And one just-initialised PGlite data directory per run (scripts/pglite-snapshot.ts).
    globalSetup: ["./scripts/reach-directory.ts", "./scripts/pglite-snapshot.ts"],
    // Test builds re-verify a cached blob's checksum when its lease is released or it is evicted
    // (packages/core/src/next/storage/verify-cached.ts): a consumer that writes into bytes the
    // cache treats as immutable fails loudly in whichever suite does it.
    // And a retry loop that goes round 64 times without progress throws instead of spinning in
    // microtasks, where no timeout can see it (packages/core/src/next/memory/retry-guard.ts).
    // And holder growth that reports nothing of what it keeps, without saying so, is an invariant
    // error, so every suite proves the engine's holders report (memory/README.md "Holder
    // inventory"; packages/core/src/next/memory/governor.ts `REQUIRE_HOLDER_REPORTS`).
    // And every hit of the knot check's cache runs the whole safety order too, and throws if it
    // finds a knot the cache skipped (governor.ts `VERIFY_KNOT_CACHE`).
    env: {
      MINNOW_VERIFY_CACHED_BYTES: "1",
      MINNOW_RETRY_GUARD: "64",
      MINNOW_REQUIRE_HOLDER_REPORTS: "1",
      MINNOW_VERIFY_KNOT_CACHE: "1",
      // An instrumented run: a test of wall-clock bounds may allow for V8 coverage's slowdown.
      MINNOW_COVERAGE_RUN: process.argv.some((arg) => arg.startsWith("--coverage")) ? "1" : "",
    },
    projects: [
      {
        extends: true,
        test: {
          name: "unit",
          include: [
            "packages/**/*.test.ts",
            "scripts/**/*.test.ts",
            "apps/site/{lib,bench,components}/**/*.test.ts",
          ],
          exclude: [
            ...configDefaults.exclude,
            maintenanceWorkload,
            // Wall-clock stalls run unchanged in the isolated one-worker CI project.
            "packages/core/src/engine/event-loop-latency.test.ts",
            modifyPressureWorkload,
            preparationScaling,
            reachUnions,
          ],
          // `npm run test:packed`: every segment the engine can pack is packed.
          setupFiles: [
            ...(process.env.MINNOW_FORCE_PACKING === "1"
              ? ["scripts/forced-packing.setup.ts"]
              : []),
            // A governor wait with no progress for this long fails, naming every holder.
            ...(process.env.MINNOW_GOVERNOR_STALL_MS ? ["scripts/governor-stall.setup.ts"] : []),
          ],
          // Nonzero groups also preserve this order with Vitest's single-worker shortcut.
          sequence: { groupOrder: 1 },
        },
      },
      {
        extends: true,
        test: {
          name: "maintenance",
          include: [maintenanceWorkload],
          // The 20,000-row update loop drives its own writer/maintenance concurrency. Running
          // unrelated database simulators beside it under coverage exhausted its existing CI
          // deadline. Run the unchanged workload alone, then merge coverage from both projects.
          fileParallelism: false,
          sequence: { groupOrder: 2 },
        },
      },
      {
        extends: true,
        test: {
          name: "modify-pressure",
          include: [modifyPressureWorkload],
          // Complete histories retain their own 120s cancellation/cleanup deadline. As with
          // maintenance, isolate this bounded-cap campaign from unrelated database suites;
          // its rows, seeds, differential checks and memory cap stay unchanged.
          fileParallelism: false,
          sequence: { groupOrder: 3 },
        },
      },
      {
        extends: true,
        test: {
          name: "preparation-scaling",
          include: [preparationScaling],
          execArgv: [
            "--no-turbofan",
            "--no-maglev",
            "--sampling-heap-profiler-suppress-randomness",
          ],
          sequence: { groupOrder: 1 },
        },
      },
      {
        extends: true,
        test: {
          name: "reach",
          // Each asserts the union of what a split campaign's files reached, so it runs after
          // them; scripts/test-shards.ts keeps it in their run part.
          include: [reachUnions],
          sequence: { groupOrder: 4 },
        },
      },
    ],
    /**
     * Heavy tests drive whole databases and simulated durable stores. Hosted CPU contention and
     * V8 coverage make the same work substantially slower than an uninstrumented local run. Keep
     * these existing deadlines while isolating the maintenance workload from unrelated files;
     * a stalled engine still fails, and growing the regression corpus cannot starve that test.
     *
     * This is not the performance guard. A test that gets slower still passes here; the
     * benchmark gate is what reports that, and it runs on its own schedule for the same reason
     * these numbers have to be generous.
     */
    testTimeout: process.env.CI ? 300_000 : 20_000,
    hookTimeout: process.env.CI ? 90_000 : 20_000,
    coverage: {
      reporter: coveragePart ? [] : ["text", "html", "json-summary"],
      // A failed run is exactly when the report is worth reading, and CI uploads it either way.
      reportOnFailure: true,
      // Only the shipped library. The site is covered by its own browser runner, and measuring
      // it here would average a docs app into the engine's numbers.
      include:
        scopedCoveragePackages === null
          ? ["packages/*/src/**/*.ts"]
          : scopedCoveragePackages.map((pkg) => `packages/${pkg}/src/**/*.ts`),
      // Test code moved out of *.test.ts files only so their cases can run in parallel files, and
      // the split campaigns' reach union, stay out of the measured code, as test code always was.
      exclude: [
        "**/*.test.ts",
        "**/*.spec.ts",
        "packages/core/src/next/write/crash-sweep.test-support.ts",
        "packages/core/src/next/write/directory-publication-compat.test-support.ts",
        "packages/core/src/next/testing/prototype-runs.test-support.ts",
        "packages/core/src/next/testing/index-root-generated.test-support.ts",
        "packages/core/src/engine/event-loop-work.test-support.ts",
        "packages/core/src/engine/event-loop-stalls.test-support.ts",
        "packages/core/src/engine/sql-regex-parent.test-support.ts",
        "packages/core/src/testing/reach-union.ts",
        "packages/core/src/testing/reach-unions.ts",
        "packages/core/src/testing/directory-compat-seeds.test-support.ts",
        "packages/core/src/next/exec/agg/restored-fixture.test-support.ts",
        "packages/core/src/next/exec/agg/operator.test-support.ts",
        "packages/core/src/next/testing/json-pressure.test-support.ts",
        "packages/core/src/next/testing/progress-pressure.test-support.ts",
        "packages/react/src/worker-fixture.test.fixture.ts",
      ],
      /**
       * A ratchet, not a target. Each floor sits just under what the suite measured when it was
       * written, so the gate fails when coverage falls rather than when it merely stops rising.
       * Raise a floor after a run comes in comfortably above it; never lower one to make a red
       * gate green -- that is the failure the floor exists to report.
       *
       * The per-package floors matter more than the global one: averaging a thinner package in
       * would let the engine's coverage fall a long way while the total still looked healthy.
       * The devtools' DOM modules run under happy-dom (each test file opts in with a
       * `@vitest-environment` comment); the site browser runner covers what a real browser adds.
       */
      thresholds: coveragePart
        ? {}
        : scopedCoveragePackages !== null
          ? Object.fromEntries(
              scopedCoveragePackages.map((pkg) => {
                const key = `packages/${pkg}/src/**`;
                return [key, packageCoverageThresholds[key]];
              }),
            )
          : {
              statements: 82,
              branches: 75,
              functions: 84,
              lines: 84,
              ...packageCoverageThresholds,
            },
    },
  },
});
