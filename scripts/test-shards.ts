/**
 * Balances `vitest --shard` by how long each test file takes rather than by file count.
 *
 * Vitest's own sharding sorts files by a hash of their path and cuts the list into equal counts.
 * With a few files taking a quarter of an hour and most taking under a second, equal counts gave
 * one CI part 6,500 s of test time and another 2,800 s. This sequencer gives each part the same
 * files a whole run would have — every file lands in exactly one part — but chooses the parts so
 * their measured durations are even, and starts each part's longest files first so none of them
 * begins near the end.
 *
 * The weights in `test-durations.json` only steer the split. A missing, stale, or wrong weight
 * makes a part slower; it can never drop a file or run one twice, because every part computes the
 * same deterministic assignment from the same file list. `npm run test:durations` refreshes them.
 */
import { relative } from "node:path";
import { BaseSequencer, type TestSpecification } from "vitest/node";
import table from "./test-durations.json" with { type: "json" };
import { REACH_UNIONS } from "../packages/core/src/testing/reach-unions.ts";
import { assignParts, defaultWeight } from "./test-parts.mjs";

/**
 * Files that must share a part: a split reach campaign's files and the file that asserts their
 * union, which reads what they recorded in this run (packages/core/src/testing/reach-union.ts).
 */
const together = new Map<string, string>(
  Object.entries(REACH_UNIONS).flatMap(([campaign, { files, union }]) =>
    [...files, union].map((file) => [file, `reach:${campaign}`] as const),
  ),
);

/**
 * The replay-admission campaigns: each file replays crash tails for about ten minutes,
 * CPU-bound throughout. Beside them, other long tests slowed past their limits (the paged directory
 * and point-recipe cases in run 48353013074, two import-publication cases at 180 s in run
 * 48424074126), so their parts take only files `safeBesideCampaigns` admits.
 */
const CAMPAIGN = /\/replay-admission-generated-\d+\.test\.ts$/u;

/** Milliseconds per repository-relative test file, measured under one way of running the suite. */
export type DurationProfile = Readonly<Record<string, number>>;

export interface DurationTable {
  /** `vitest run --coverage` on Node 24, as the CI coverage parts run it. */
  readonly coverage: DurationProfile;
  /** `vitest run` without coverage, as the oldest-Node parts and local runs use it. */
  readonly plain: DurationProfile;
  /**
   * Each file's slowest run per profile among the last refresh's runs that tested its current
   * version (scripts/test-durations.mts); a file without one is not known to be safe.
   */
  readonly peaks: { readonly coverage: DurationProfile; readonly plain: DurationProfile };
  /** Each file's shortest per-test limit when `CI` is set, as Vitest collects it. */
  readonly limits: DurationProfile;
}

export const durations: DurationTable = table;

/**
 * Whether a file may share a part with a replay campaign: its whole measured run, which bounds
 * every test in it, stays under half of its shortest per-test limit. A file missing either figure
 * is not known to be safe, so it is not.
 */
export function safeBesideCampaigns(
  file: string,
  coverage: boolean,
  from: Pick<DurationTable, "peaks" | "limits"> = durations,
): boolean {
  const peak = (coverage ? from.peaks.coverage : from.peaks.plain)[file];
  const limit = from.limits[file];
  return peak !== undefined && limit !== undefined && peak < limit / 2;
}

/** Measured overall V8 coverage slowdown across the suite, used to estimate missing profile entries. */
const COVERAGE_SLOWDOWN_RATIO = 1.71;

/**
 * Unmeasured files (missing from both coverage and plain profiles) are sorted ahead of fast
 * measured files so a newly added multi-minute test starts on an idle worker instead of dragging
 * the tail of its shard.
 */
const UNKNOWN_SORT_WEIGHT_MS = 60_000;

export default class DurationSequencer extends BaseSequencer {
  private profile(): DurationProfile {
    return this.ctx.config.coverage.enabled ? durations.coverage : durations.plain;
  }

  private otherProfile(): DurationProfile {
    return this.ctx.config.coverage.enabled ? durations.plain : durations.coverage;
  }

  private key(spec: TestSpecification): string {
    return relative(this.ctx.config.root, spec.moduleId).split("\\").join("/");
  }

  private weigher(unknownFloorMs = 0): (key: string) => number {
    const coverage = this.ctx.config.coverage.enabled;
    const profile = this.profile();
    const other = this.otherProfile();
    const fallback = Math.max(defaultWeight(profile), unknownFloorMs);
    return (key) => {
      const direct = profile[key];
      if (direct !== undefined) return direct;
      const cross = other[key];
      if (cross !== undefined) {
        return Math.round(
          coverage ? cross * COVERAGE_SLOWDOWN_RATIO : cross / COVERAGE_SLOWDOWN_RATIO,
        );
      }
      return fallback;
    };
  }

  override async shard(files: TestSpecification[]): Promise<TestSpecification[]> {
    const { index, count } = this.ctx.config.shard ?? { index: 1, count: 1 };
    const weight = this.weigher();
    const workers = (config: { maxWorkers: unknown }) =>
      Math.max(1, Number(config.maxWorkers) || 1);
    const all = workers(this.ctx.config);
    const projectCounts = new Map<string, number>();
    for (const spec of files) {
      projectCounts.set(spec.project.name, (projectCounts.get(spec.project.name) ?? 0) + 1);
    }
    // A project with fewer workers or fewer files than the run (e.g., `fileParallelism: false` in
    // `modify-pressure`, or single-file `preparation-scaling` in its own Vitest project phase)
    // holds the rest of its part's workers idle while its files run.
    const weights = files.map((spec) => {
      const effectiveWorkers = Math.max(
        1,
        Math.min(all, workers(spec.project.config), projectCounts.get(spec.project.name) ?? 1),
      );
      return (weight(this.key(spec)) * all) / effectiveWorkers;
    });
    // One unit per group of files that must share a part; any other file is its own unit. The
    // project name keeps a file that two projects both include apart.
    const unitOf = files.map(
      (spec) => together.get(this.key(spec)) ?? `${this.key(spec)}\0${spec.project.name}`,
    );
    const units = [...new Set(unitOf)];
    const unitWeight = new Map(units.map((unit) => [unit, 0]));
    unitOf.forEach((unit, i) =>
      unitWeight.set(unit, (unitWeight.get(unit) ?? 0) + (weights[i] ?? 0)),
    );
    // Other work the first part also does before its tests (`MINNOW_SHARD_RESERVE`, milliseconds
    // of wall time: the oldest-Node part that runs the full build) holds all its workers.
    const reserve = (Number(process.env.MINNOW_SHARD_RESERVE ?? "") || 0) * all;
    const campaign = new Set(
      unitOf.filter((_, i) => files[i] && CAMPAIGN.test(this.key(files[i]))),
    );
    const coverage = this.ctx.config.coverage.enabled;
    const unsafe = new Set(
      unitOf.filter((_, i) => files[i] && !safeBesideCampaigns(this.key(files[i]), coverage)),
    );
    const unitParts = assignParts(
      units,
      units.map((unit) => unitWeight.get(unit) ?? 0),
      count,
      [reserve],
      {
        marked: units.map((unit) => campaign.has(unit)),
        unsafe: units.map((unit) => unsafe.has(unit)),
      },
    );
    const partOf = new Map(units.map((unit, i) => [unit, unitParts[i]]));
    const parts = unitOf.map((unit) => partOf.get(unit));
    return files.filter((_, i) => parts[i] === index - 1);
  }

  override async sort(files: TestSpecification[]): Promise<TestSpecification[]> {
    const weight = this.weigher(UNKNOWN_SORT_WEIGHT_MS);
    const cache = this.ctx.cache;
    return [...files].sort((a, b) => {
      // The same precedence as Vitest's own sequencer: group order, then projects one at a time,
      // then isolated files first.
      const group = a.project.config.sequence.groupOrder - b.project.config.sequence.groupOrder;
      if (group !== 0) return group;
      if (a.project.name !== b.project.name) return a.project.name < b.project.name ? -1 : 1;
      if (a.project.config.isolate !== b.project.config.isolate)
        return a.project.config.isolate ? -1 : 1;
      // A file that failed in this checkout's last run goes first, as Vitest's sequencer does.
      const failed = (spec: TestSpecification) =>
        cache.getFileTestResults(
          `${spec.project.name}:${relative(this.ctx.config.root, spec.moduleId)}`,
        )?.failed === true;
      const fa = failed(a),
        fb = failed(b);
      if (fa !== fb) return fa ? -1 : 1;
      const ka = this.key(a),
        kb = this.key(b);
      return weight(kb) - weight(ka) || (ka < kb ? -1 : ka > kb ? 1 : 0);
    });
  }
}
