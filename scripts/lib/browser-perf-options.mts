/**
 * The browser lane's command line: parsed, validated and resolved to the cells it selects before
 * any browser starts. Pure, so the refusals are tested through the same code the driver runs.
 */
import {
  ANALYTICS_DATASETS,
  MINNOW_VARIANTS,
  POINT_CELLS,
  SMOKE_DATASETS,
  analyticsCells,
  analyticsDataset,
  type AnalyticsCell,
  type AnalyticsDataset,
  type MinnowVariant,
  type PointCellName,
} from "../browser-perf/catalogue.ts";

export const MIN_WARM = 5;

export const LEGACY_MAINTENANCE_CELLS = [
  "pk_read_compacted",
  "pk_read_after_2k_writes",
] as const satisfies readonly PointCellName[];

const KNOWN = new Set([
  "suite",
  "minnow",
  "scale",
  "only",
  "with-sqlite",
  "warm",
  "timeout-ms",
  "reload",
  "update",
  "provisional",
  "final",
  "out",
  "no-confirm",
]);

export interface LaneOptions {
  flag(name: string): boolean;
  option(name: string): string | undefined;
  readonly suite: "point" | "analytics" | "all";
  /** Which Minnow the `minnow` engine is; each variant has its own baseline profile. */
  readonly minnowVariant: MinnowVariant;
  readonly update: boolean;
  readonly warm: number;
  readonly timeoutMs: number;
  /** `--only` names: cell ids (`W1M/lookup_point_pk`), bare cells or query ids. */
  readonly only: readonly string[];
  readonly datasets: readonly AnalyticsDataset[];
  readonly pointSelected: boolean;
  includeAnalytics(cell: AnalyticsCell): boolean;
  includePoint(cell: PointCellName): boolean;
  /** Every selected cell id, point cells first. */
  readonly selected: readonly string[];
}

/** Whether `cellId` is named by `names`; no names select every cell. */
export function matchesOnly(cellId: string, names: readonly string[]): boolean {
  if (names.length === 0) return true;
  const bare = cellId.split("/")[1] ?? cellId;
  const query = bare.split("@")[0] ?? bare;
  return names.some((o) => o === cellId || o === bare || o === query);
}

export function laneOptions(argv: readonly string[]): LaneOptions {
  const flag = (name: string): boolean => argv.includes(`--${name}`);
  const option = (name: string): string | undefined =>
    argv.find((a) => a.startsWith(`--${name}=`))?.slice(name.length + 3);
  for (const argument of argv) {
    const name = argument.replace(/^--/, "").split("=")[0] ?? "";
    if (!argument.startsWith("--") || !KNOWN.has(name))
      throw new Error(`Unknown argument ${argument}`);
  }

  const minnowVariant = (option("minnow") ?? "legacy") as MinnowVariant;
  if (!MINNOW_VARIANTS.includes(minnowVariant))
    throw new Error(`--minnow must be one of ${MINNOW_VARIANTS.join(", ")}`);
  const suite = option("suite") ?? (minnowVariant === "legacy" ? "all" : "analytics");
  if (suite !== "point" && suite !== "analytics" && suite !== "all")
    throw new Error(`--suite must be point, analytics or all`);
  const update = flag("update");
  const warm = Number(option("warm") ?? MIN_WARM);
  if (!Number.isInteger(warm) || warm < 1) throw new Error("--warm must be a positive integer");
  if (warm < MIN_WARM && update)
    throw new Error(`--update needs at least ${String(MIN_WARM)} warm runs per cell`);
  const timeoutMs = Number(option("timeout-ms") ?? 120_000);
  const only = (option("only") ?? "").split(",").filter((s) => s.length > 0);
  // `--only=,` would otherwise select every cell, so `--update` would recalibrate them all.
  if (option("only") !== undefined && only.length === 0) throw new Error("--only names no cell");
  const legacyOnly = minnowVariant === "legacy" ? [] : LEGACY_MAINTENANCE_CELLS;
  if (only.length > 0) {
    const excluded = legacyOnly.filter((cell) => matchesOnly(`point/${cell}`, only));
    if (excluded.length > 0)
      throw new Error(
        `${excluded.join(", ")} requires explicit table compaction; use --minnow=legacy`,
      );
  }

  const scale = option("scale") ?? "default";
  const datasets =
    suite === "point"
      ? []
      : scale === "default"
        ? ANALYTICS_DATASETS.filter((d) => !d.large && !SMOKE_DATASETS.includes(d.id))
        : scale === "large"
          ? ANALYTICS_DATASETS.filter((d) => d.large)
          : scale === "all"
            ? ANALYTICS_DATASETS.filter((d) => !SMOKE_DATASETS.includes(d.id))
            : scale.split(",").map(analyticsDataset);

  const includeAnalytics = (cell: AnalyticsCell): boolean => matchesOnly(cell.id, only);
  const includePoint = (cell: PointCellName): boolean =>
    !legacyOnly.some((excluded) => cell === excluded) && matchesOnly(`point/${cell}`, only);
  const pointSelected = suite !== "analytics" && POINT_CELLS.some(includePoint);
  const selected = [
    ...(pointSelected ? POINT_CELLS.filter(includePoint).map((c) => `point/${c}`) : []),
    ...datasets.flatMap((d) =>
      analyticsCells(d)
        .filter(includeAnalytics)
        .map((c) => c.id),
    ),
  ];
  // A misspelt --only would select nothing and, with --update, record nothing yet exit green.
  const unmatched = only.filter((o) => !selected.some((cell) => matchesOnly(cell, [o])));
  if (unmatched.length > 0)
    throw new Error(`--only names no selected cell: ${unmatched.join(", ")}`);

  return {
    flag,
    option,
    suite,
    minnowVariant,
    update,
    warm,
    timeoutMs,
    only,
    datasets,
    pointSelected,
    includeAnalytics,
    includePoint,
    selected,
  };
}
