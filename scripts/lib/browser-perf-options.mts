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

const OPTIONS = new Set(["suite", "minnow", "scale", "only", "warm", "timeout-ms", "out"]);
const FLAGS = new Set([
  "with-sqlite",
  "with-competitors",
  "reload",
  "update",
  "measure-margin",
  "limits",
  "provisional",
  "final",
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
  const parsed = new Map<string, string | undefined>();
  for (const argument of argv) {
    const equal = argument.indexOf("=");
    const name = argument.slice(2, equal < 0 ? undefined : equal);
    const value = equal < 0 ? undefined : argument.slice(equal + 1);
    if (!argument.startsWith("--") || (!OPTIONS.has(name) && !FLAGS.has(name)))
      throw new Error(`Unknown argument ${argument}`);
    if (parsed.has(name) || (value !== undefined) !== OPTIONS.has(name) || value?.trim() === "")
      throw new Error(`Invalid option form: ${argument}`);
    parsed.set(name, value);
  }
  const flag = (name: string): boolean => parsed.has(name);
  const option = (name: string): string | undefined => parsed.get(name);

  const minnowVariant = (option("minnow") ?? "legacy") as MinnowVariant;
  if (!MINNOW_VARIANTS.includes(minnowVariant))
    throw new Error(`--minnow must be one of ${MINNOW_VARIANTS.join(", ")}`);
  // Rebuild variants default to analytics (keeping existing CI commands unchanged) and also
  // support --suite=point and --suite=all via the SharedWorker broker.
  const suite = option("suite") ?? (minnowVariant === "legacy" ? "all" : "analytics");
  if (suite !== "point" && suite !== "analytics" && suite !== "all")
    throw new Error(`--suite must be point, analytics or all`);
  if (minnowVariant !== "legacy" && flag("with-sqlite"))
    throw new Error("--with-sqlite is available only with --minnow=legacy");
  if (minnowVariant === "legacy" && flag("with-competitors"))
    throw new Error("--with-competitors is available only with --minnow=next-opfs or next-idb");
  const update = flag("update");
  if (flag("provisional") && flag("final"))
    throw new Error("--provisional and --final cannot be used together");
  if (flag("measure-margin") && (update || minnowVariant === "legacy"))
    throw new Error(
      "--measure-margin requires next-opfs or next-idb and cannot be used with --update",
    );
  if (flag("limits") && (update || flag("measure-margin") || minnowVariant === "legacy"))
    throw new Error(
      "--limits requires next-opfs or next-idb and cannot be used with --update or --measure-margin",
    );
  if (!update && (flag("provisional") || flag("final")))
    throw new Error("--provisional and --final cannot be used without --update");
  const positiveInteger = (name: string, fallback: number) => {
    const value = option(name) ?? String(fallback);
    const number = Number(value);
    if (!/^[1-9]\d*$/.test(value) || !Number.isSafeInteger(number))
      throw new Error(`--${name} must be a positive integer`);
    return number;
  };
  const warm = positiveInteger("warm", MIN_WARM);
  if (warm < MIN_WARM && update)
    throw new Error(`--update needs at least ${String(MIN_WARM)} warm runs per cell`);
  const timeoutMs = positiveInteger("timeout-ms", 120_000);
  const only = option("only")?.split(",") ?? [];
  if (only.includes("")) throw new Error("--only names no cell");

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

  /** Point cells that require legacy `autoCompact: false` / explicit `compactTable()` controls. */
  const NEXT_UNSUPPORTED_POINT_CELLS = new Set<PointCellName>([
    "pk_read_compacted",
    "pk_read_after_2k_writes",
  ]);

  const availablePointCells =
    minnowVariant === "legacy"
      ? POINT_CELLS
      : POINT_CELLS.filter((cell) => !NEXT_UNSUPPORTED_POINT_CELLS.has(cell));
  if (minnowVariant !== "legacy" && suite !== "analytics") {
    for (const unsupported of NEXT_UNSUPPORTED_POINT_CELLS) {
      if (only.length > 0 && matchesOnly(`point/${unsupported}`, only)) {
        throw new Error(
          `${unsupported} requires legacy autoCompact:false / explicit compactTable() (unsupported on ${minnowVariant})`,
        );
      }
    }
  }
  const includeAnalytics = (cell: AnalyticsCell): boolean => matchesOnly(cell.id, only);
  const includePoint = (cell: PointCellName): boolean =>
    (minnowVariant === "legacy" || !NEXT_UNSUPPORTED_POINT_CELLS.has(cell)) &&
    matchesOnly(`point/${cell}`, only);
  const pointSelected = suite !== "analytics" && availablePointCells.some(includePoint);
  const selected = [
    ...(pointSelected ? availablePointCells.filter(includePoint).map((c) => `point/${c}`) : []),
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
