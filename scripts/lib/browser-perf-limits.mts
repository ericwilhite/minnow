/**
 * Absolute time limits for the 1.0 lanes (`limits` in `packages/core/browser-perf-baseline.json`).
 *
 * The legacy lane judges a ratio against DuckDB or SQLite. Here that ratio is no steadier than the
 * time itself: over 13 nightly runs, one cell in ten had a night at 2.3 times its median ratio or
 * more, and one in ten had a night at 2.4 times its median time or more. A ratio also needs a
 * profile for every Chromium major, and it never judges the cold run. So each cell has a plain
 * limit in milliseconds for its cold run and for its warm median, set at `LIMIT_HEADROOM` times
 * what the hosted runners usually take. That is too loose to see a 50% slowdown, and tight enough
 * that a regression of several times fails the night it lands. Of those 1,300 cell runs, limits
 * set from the other nights would have flagged two, and a flag fails the lane only when it repeats
 * in a fresh browser.
 *
 * A cell whose limit is not set yet says so with `pending`; a cell with no entry fails the lane.
 */
import type { CellObservation, Verdict } from "./browser-perf-baseline.mts";

/** A limit is this many times the median of the recorded runs. */
export const LIMIT_HEADROOM = 4;
/** Runner speed varies by more than two times between nights, so fewer runs prove little. */
export const LIMIT_MIN_RUNS = 5;

export interface TimeLimit {
  /** The workload hash the times were measured on (`browserWorkload`). */
  readonly workload: string;
  readonly coldMs: number;
  readonly warmMs: number;
  readonly note?: string;
}

/** A cell that runs and checks its answer, but whose time nobody judges yet, and why. */
export interface PendingLimit {
  readonly pending: string;
}

export type CellLimit = TimeLimit | PendingLimit;

/** One 1.0 variant's limits, by cell id. */
export interface VariantLimits {
  readonly recorded: string;
  readonly cells: Record<string, CellLimit>;
}

export const isPending = (limit: CellLimit): limit is PendingLimit => "pending" in limit;

/** Judges one cell that completed with a checked answer. */
export function evaluateLimit(
  observation: CellObservation,
  coldMs: number | undefined,
  limit: CellLimit | undefined,
): Verdict[] {
  const { cell, workload, minnow } = observation;
  const verdict = (
    kind: Verdict["kind"],
    message: string,
    severity: "fatal" | "confirmable" | "note",
  ): Verdict[] => [
    {
      cell,
      kind,
      fatal: severity === "fatal",
      confirmable: severity === "confirmable",
      message,
    },
  ];
  if (limit === undefined)
    return verdict(
      "uncalibrated",
      "no time limit; record one with scripts/browser-perf-limits.mts, or mark it pending",
      "fatal",
    );
  if (isPending(limit)) return verdict("limit-pending", limit.pending, "note");
  if (limit.workload !== workload)
    return verdict(
      "changed-workload",
      "changed workload — the recorded limit is for different SQL, data or memory limit",
      "fatal",
    );
  const warmMs = minnow.timing?.median;
  if (coldMs === undefined || warmMs === undefined)
    return verdict("missing-evidence", "no cold or warm time to judge", "fatal");
  const over = [
    { run: "cold run", ms: coldMs, limitMs: limit.coldMs },
    { run: "warm median", ms: warmMs, limitMs: limit.warmMs },
  ].filter(({ ms, limitMs }) => ms > limitMs);
  if (over.length === 0) return verdict("ok", "within its time limits", "note");
  return verdict(
    "time-limit",
    over
      .map(({ run, ms, limitMs }) => `${run} ${ms.toFixed(1)} ms exceeds ${String(limitMs)} ms`)
      .join("; "),
    "confirmable",
  );
}

/** One completed cell of one recorded run. */
export interface LimitSample {
  readonly workload: string;
  readonly coldMs: number;
  readonly warmMs: number;
}

function median(values: readonly number[]): number {
  const sorted = [...values].sort((a, b) => a - b);
  const middle = sorted.length >> 1;
  const upper = sorted[middle];
  const lower = sorted[sorted.length % 2 === 0 ? middle - 1 : middle];
  if (upper === undefined || lower === undefined) throw new Error("No samples");
  return (lower + upper) / 2;
}

/** The limit a cell's recorded runs set. */
export function limitFrom(cell: string, samples: readonly LimitSample[]): TimeLimit {
  const workload = samples[0]?.workload;
  if (workload === undefined || samples.length < LIMIT_MIN_RUNS)
    throw new Error(
      `${cell}: ${String(samples.length)} completed run(s); a limit needs ${String(LIMIT_MIN_RUNS)}`,
    );
  if (samples.some((sample) => sample.workload !== workload))
    throw new Error(`${cell}: the runs measured different workloads`);
  const limit = (values: readonly number[]): number =>
    Number((median(values) * LIMIT_HEADROOM).toPrecision(3));
  return {
    workload,
    coldMs: limit(samples.map((s) => s.coldMs)),
    warmMs: limit(samples.map((s) => s.warmMs)),
  };
}

const asObject = (value: unknown): Record<string, unknown> =>
  value !== null && typeof value === "object" ? (value as Record<string, unknown>) : {};

/** The completed Minnow cells of one hosted run's `cells.jsonl`; refuses any other run. */
export function limitSamples(variant: string, jsonl: string): Map<string, LimitSample> {
  const records = jsonl
    .split("\n")
    .filter((line) => line !== "")
    .map((line) => asObject(JSON.parse(line)));
  const run = records.find((record) => record.type === "run");
  if (typeof run?.profile !== "string" || !run.profile.endsWith(`-ci-${variant}`))
    throw new Error(
      `Limits for ${variant} come from its hosted runs, not ${String(run?.profile ?? "an unknown profile")}`,
    );
  const workloads = asObject(run.workloads);
  const samples = new Map<string, LimitSample>();
  for (const record of records) {
    if (record.type !== "cell" || record.engine !== "minnow" || record.attempt !== "initial")
      continue;
    if (record.ok !== true) continue;
    const cell = String(record.cell);
    const workload = workloads[cell];
    const warmMs = asObject(record.timing).median;
    if (
      typeof workload !== "string" ||
      typeof record.coldMs !== "number" ||
      typeof warmMs !== "number"
    )
      throw new Error(`${cell}: the run recorded no workload, cold time or warm median`);
    samples.set(cell, { workload, coldMs: record.coldMs, warmMs });
  }
  return samples;
}

/**
 * One variant's limits with every cell the runs can set replaced. A cell the runs do not cover
 * keeps its entry; `current` holds the workload each cell has in this checkout.
 */
export function recordedLimits(
  previous: VariantLimits | undefined,
  runs: ReadonlyArray<ReadonlyMap<string, LimitSample>>,
  current: ReadonlyMap<string, string>,
  recorded: string,
): VariantLimits {
  const cells: Record<string, CellLimit> = { ...previous?.cells };
  for (const [cell, workload] of current) {
    const samples = runs.flatMap((run) => run.get(cell) ?? []);
    if (samples.length === 0) continue;
    const limit = limitFrom(cell, samples);
    if (limit.workload !== workload)
      throw new Error(`${cell}: the runs measured another workload than this checkout's`);
    cells[cell] = limit;
  }
  return {
    recorded,
    cells: Object.fromEntries(
      Object.entries(cells).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
    ),
  };
}
