/**
 * The SQL performance gate: a seeded dataset and query suite timed on the full MinnowDatabase
 * pipeline against native SQLite (node:sqlite) and PGlite (Wasm Postgres). Native SQLite is a
 * deliberately harsh baseline: the browser competitor is its Wasm build, which runs slower
 * than what is measured here.
 *
 * Each query's full sampled minnow/engine time-ratio range must move above the checked-in
 * threshold in packages/core/perf-baseline.json before it is called a regression. Thresholds pin
 * the current ratios with headroom, separately for each OS/architecture/Node-major/CPU-model
 * profile, so the gate catches regressions rather than host differences. A host whose CPU model
 * has no profile is refused before any timing. Run with --update to add or rewrite the current
 * runtime's thresholds after an intentional change.
 */
import { availableParallelism, cpus, loadavg } from "node:os";
import { performanceMode, performanceIdDeclaration } from "./lib/performance-schema.mts";
import { QuietWindow } from "./lib/quiet-window.mts";
import { readFileSync, writeFileSync, existsSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { isDeepStrictEqual } from "node:util";
import { MemoryBlockStore } from "../packages/core/src/storage/index.js";
import {
  MinnowDatabase,
  type VisibleSegment,
  type VisibleSegmentPageCursor,
} from "../packages/core/src/engine/database.js";
import { MinnowDialect } from "../packages/kysely/src/dialect.js";
import { Kysely } from "kysely";
import {
  PERFORMANCE_ENGINES,
  hasPerformanceRegression,
  parsePerformanceBaseline,
  performanceRatio,
  performanceRatioRange,
  runtimePerformanceProfile,
  selectPerformanceThresholds,
  updatedPerformanceBaseline,
  type PerformanceEngine,
  type PerformanceThresholds,
} from "./lib/performance-baseline.mts";

async function allVisibleSegments(
  database: MinnowDatabase,
  tableName: string,
): Promise<VisibleSegment[]> {
  const records: VisibleSegment[] = [];
  let cursor: VisibleSegmentPageCursor | null = null;
  do {
    const page = await database.listVisibleSegmentPage(
      tableName,
      cursor === null ? {} : { cursor },
    );
    records.push(...page.records);
    cursor = page.nextCursor;
  } while (cursor !== null);
  return records;
}

const BASELINE_PATH = new URL("../packages/core/perf-baseline.json", import.meta.url);
const ROWS = 200_000;
const update = process.argv.includes("--update");
const mode = performanceMode(process.argv.slice(2));
const idDeclaration = performanceIdDeclaration(mode);
const profile = runtimePerformanceProfile();
// The profile names the CPU model; retain the full host context before any timed work.
console.log(
  "Performance host:",
  JSON.stringify({
    profile,
    mode,
    node: process.version,
    v8: process.versions.v8,
    cpu: cpus()[0]?.model ?? "unknown",
    parallelism: availableParallelism(),
    load: loadavg(),
  }),
);
const baselineFile = existsSync(BASELINE_PATH)
  ? parsePerformanceBaseline(JSON.parse(readFileSync(BASELINE_PATH, "utf8")), ROWS)
  : undefined;
// Reject an unknown runtime before spending minutes building and loading the benchmark corpus.
if (mode === "regression") selectPerformanceThresholds(baselineFile, profile, [], update);
// Give V8 enough executions to tier allocation-heavy grouped/DISTINCT kernels before sampling.
// Two left that shape bimodal between fresh processes (about 17ms or 27ms) even though its
// steady-state cost was unchanged, turning the release gate into a coin flip.
const WARMUP = 5;
const RUNS = 9;
/**
 * Sub-millisecond queries are timed in batches rather than floored. Flooring both sides of the
 * ratio — the old approach — made every fast query gate as 0.5ms against 0.5ms, so a point
 * lookup could degrade sevenfold and still pass: exactly how a per-query catalog scan once
 * reached main unnoticed. Batching removes the noise instead of hiding it. Each sample runs the
 * query enough times to take at least this long, and the per-iteration cost is the total over
 * the count, which makes a 0.07ms query as measurable as a 7ms one and keeps the gate's
 * cross-engine ratio — the part that survives a change of machine — meaningful at every scale.
 * Read-only engines calibrate independently because normalized per-iteration timings remain
 * comparable and making a 7ms engine repeat as often as a 0.07ms engine only adds idle minutes.
 */
const TARGET_SAMPLE_MS = 25;
// Memo hits can complete in a few microseconds; 10k repeats is still a short sample but lets the
// fastest path reach TARGET_SAMPLE_MS instead of deriving a release decision from timer jitter.
const MAX_ITERATIONS = 10_000;

/**
 * How many times to repeat one query per timed sample. Measured once from a single run, so the
 * count reflects this machine. The optional target and cap let stateful mutations share a
 * bounded iteration count while read-only shapes give each engine the full-resolution sample.
 */
function iterationsFor(
  singleRunMs: number,
  targetSampleMs = TARGET_SAMPLE_MS,
  maximumIterations = MAX_ITERATIONS,
): number {
  if (singleRunMs >= targetSampleMs) return 1;
  return Math.min(
    maximumIterations,
    Math.max(1, Math.ceil(targetSampleMs / Math.max(singleRunMs, 0.001))),
  );
}

// Deterministic copy of `mulberry32` in packages/core/src/testing/seeds.ts; scripts import the
// built dist, whose exports map does not expose that module, so the gate keeps its own copy.
function mulberry32(seed: number): () => number {
  let state = seed;
  return () => {
    state |= 0;
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const REGIONS = ["west", "east", "north", "south", "central", null] as const;
const LABELS = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel"];

interface Row {
  id: number;
  region: string | null;
  amount: number;
  active: boolean;
  joined: string | null;
  label: string;
}

function buildRows(): Row[] {
  const rng = mulberry32(0x9e17f);
  const rows: Row[] = [];
  for (let id = 1; id <= ROWS; id += 1) {
    rows.push({
      id,
      region: REGIONS[Math.floor(rng() * REGIONS.length)] ?? null,
      amount: Math.floor(rng() * 40_000) / 4,
      active: rng() < 0.5,
      joined:
        rng() < 0.1
          ? null
          : new Date(Date.UTC(2025, 0, 1) + Math.floor(rng() * 500 * 86_400_000)).toISOString(),
      label: `${LABELS[Math.floor(rng() * LABELS.length)] ?? "alpha"}-${String(Math.floor(rng() * 10_000))}`,
    });
  }
  return rows;
}

const DIMS = [
  { region: "west", label: "West Coast", rank: 1 },
  { region: "east", label: "East Coast", rank: 2 },
  { region: "north", label: "North", rank: 3 },
  { region: "south", label: "South", rank: 4 },
];

interface PerfQuery {
  readonly name: string;
  readonly sql: string;
  readonly params?: ReadonlyArray<number | string>;
  /** SQL only guarantees row order when the statement has an outer ORDER BY. */
  readonly ordered?: boolean;
  /** Serve Minnow's probe-validated result memo instead of re-executing (gates memo-hit latency). */
  readonly memoize?: boolean;
  /** Include Kysely's compilation and driver bridge instead of calling Minnow directly. */
  readonly kysely?: boolean;
  /**
   * Columns whose engines legitimately render the same decimal differently — SQLite's NUMERIC
   * affinity stores REAL and returns a number, Minnow's declared-scale NUMERIC returns padded
   * text. Listed columns compare as canonical decimal values; distinct values still differ.
   */
  readonly decimalColumns?: readonly string[];
}

const QUERIES: readonly PerfQuery[] = [
  { name: "count-star", sql: "SELECT COUNT(*) AS n FROM data" },
  {
    name: "filter-scan",
    sql: "SELECT id, amount FROM data WHERE amount > ? AND region = ?",
    params: [9000, "west"],
  },
  {
    name: "group-aggregate",
    sql: "SELECT region, COUNT(*) AS c, SUM(amount) AS s, AVG(amount) AS a FROM data GROUP BY region",
  },
  {
    name: "top-n",
    sql: "SELECT id, amount FROM data ORDER BY amount DESC, id LIMIT 100",
    ordered: true,
  },
  {
    name: "join-aggregate",
    sql: "SELECT m.label AS label, COUNT(*) AS c, SUM(d.amount) AS s FROM data d JOIN dims m ON m.region = d.region WHERE d.active = TRUE GROUP BY m.label",
  },
  {
    name: "like-scan",
    sql: "SELECT COUNT(*) AS n FROM data WHERE label LIKE 'delta-1%'",
  },
  {
    name: "window-running",
    sql: "SELECT id, SUM(amount) OVER (PARTITION BY region ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running FROM data WHERE id <= 20000",
  },
  {
    name: "distinct-aggregate",
    sql: "SELECT region, COUNT(DISTINCT label) AS labels FROM data GROUP BY region",
  },
  {
    name: "point-lookup",
    sql: "SELECT id, amount, label FROM data WHERE id = ?",
    params: [123_456],
  },
  {
    /**
     * A correlated scalar aggregate under a keyed outer lookup. The outer `d.id = ?` must reach
     * the inner scan as `o.customer_id = ?` and take the secondary index; when the rewrite
     * dropped it, the inner block grouped all 200k orders by key on every call, about 50x the
     * cost of the equivalent EXISTS.
     */
    name: "correlated-count-lookup",
    sql: "SELECT d.id, d.label, (SELECT COUNT(*) FROM orders o WHERE o.customer_id = d.id) AS n FROM data d WHERE d.id = ?",
    params: [4242],
  },
  {
    // The adapter is a shipped execution path, not just a type layer. This measures Kysely's
    // builder/compiler and Minnow driver bridge together against the equivalent direct SQL.
    name: "kysely-point-lookup",
    sql: "SELECT id, amount, label FROM data WHERE id = ?",
    params: [123_456],
    kysely: true,
  },
  {
    // Exact NUMERIC uses tagged string-domain arithmetic instead of Float64 kernels.
    name: "exact-numeric-filter",
    sql: "SELECT COUNT(*) AS n FROM exact_data WHERE amount + CAST(? AS NUMERIC) BETWEEN ? AND ?",
    params: [0.5, 2500.75, 5000.75],
  },
  {
    // A keyed lookup projecting a declared-scale NUMERIC column. Served by the point-read fast
    // path since domain-typed projections externalize through the shared result boundary; if
    // that eligibility regresses, this falls back to the full executor at roughly nine times
    // the cost and trips here while the plain point lookups stay flat.
    name: "exact-point-lookup",
    sql: "SELECT amount FROM exact_data WHERE id = ?",
    params: [12_347],
    decimalColumns: ["amount"],
  },
  {
    // A declared composite primary key exercises the public components while its hidden tuple
    // locator remains an internal row-addressing detail.
    name: "composite-key-lookup",
    sql: "SELECT payload FROM composite_data WHERE tenant = ? AND id = ?",
    params: ["tenant-7", 12_347],
  },
  {
    // Ids arrive in insertion order, so blocks are id-clustered and zone maps prune almost
    // every block; a pruning regression turns this into a full scan and trips the gate.
    name: "range-scan",
    sql: "SELECT COUNT(*) AS n, SUM(amount) AS s FROM data WHERE id BETWEEN ? AND ?",
    params: [150_000, 154_000],
  },
  {
    // A full sort with no limit, on a numeric key. Distinct from top-n, which the bounded
    // top-K sink answers without sorting: this one orders every row, which is what a window
    // function and an unpaged report both pay for.
    name: "sort-numeric",
    sql: "SELECT id, amount FROM data ORDER BY amount",
    ordered: true,
  },
  {
    // A page deep enough that a bounded top-K sink would retain most of what it scans. The
    // bound buys a memory guarantee — retention proportional to the limit rather than the table
    // — but past a tenth of the rows it costs more time than sorting everything once, so the
    // sink drops it and this shape pays a full scan and one sort. Gated so that trade stays
    // where it was measured instead of drifting.
    name: "deep-page",
    // Keep the benchmark's historical ordering explicit. PostgreSQL defaults nullable ASC keys
    // to NULLS LAST while SQLite defaults them to NULLS FIRST; the performance gate compares
    // ordered rows before it times anything, so an implicit dialect default is not a fair oracle.
    sql: "SELECT id, amount FROM data ORDER BY region NULLS FIRST, id LIMIT 100000",
    ordered: true,
  },
  {
    // The same point lookup, run while the catalog holds many more tables than the query
    // touches. Per-query work that scales with the schema rather than the data shows up here
    // and nowhere else: a catalog scan per query once made this five times slower than the
    // plain point lookup while every other case stayed flat.
    name: "catalog-point-lookup",
    sql: "SELECT id, amount, label FROM data WHERE id = ?",
    params: [123_456],
  },
  {
    // The same point lookup against a table one row has been deleted from. A mutation history
    // cannot be read as a plain append, and the replay that reads it used to cost the whole
    // table on every query — 236x this, for one deleted row out of 200,000.
    name: "delta-point-lookup",
    sql: "SELECT id, amount, label FROM data_mut WHERE id = ?",
    params: [123_456],
  },
  {
    // Cardinality over the same history: the delete's effect on the row count is known without
    // materializing a single column.
    name: "delta-count-star",
    sql: "SELECT COUNT(*) AS n FROM data_mut",
  },
  {
    // A full scan of that history, where every surviving row is copied past the deleted one.
    name: "delta-filter-scan",
    sql: "SELECT id, amount FROM data_mut WHERE amount > ? AND region = ?",
    params: [9000, "west"],
  },
  {
    // Same statement repeated unchanged: Minnow answers from the probe-validated memo while
    // the other engines re-execute. Gates the memo probe's own latency.
    name: "memo-hit-aggregate",
    sql: "SELECT region, COUNT(*) AS c, SUM(amount) AS s, AVG(amount) AS a FROM data GROUP BY region",
    memoize: true,
  },
];

function median(samples: number[]): number {
  const sorted = [...samples].sort((left, right) => left - right);
  return sorted[Math.floor(sorted.length / 2)] ?? 0;
}

/**
 * Makes the native SQLite result and Minnow's public row objects comparable without weakening
 * SQL semantics. Unordered statements compare as multisets; an outer ORDER BY compares in exact
 * row order. The gate refuses to time a read until this check passes, so an optimization cannot
 * improve its number by returning fewer, different, or misordered rows.
 */
function comparableRows(
  rows: ReadonlyArray<Record<string, unknown>>,
  ordered: boolean,
  decimalColumns?: readonly string[],
): string[] {
  const comparable = rows.map((row) =>
    JSON.stringify(
      Object.keys(row)
        .sort()
        .map((name) => [
          name,
          decimalColumns?.includes(name) === true
            ? canonicalDecimal(row[name])
            : comparableValue(row[name]),
        ]),
    ),
  );
  return ordered ? comparable : comparable.sort();
}

/**
 * A decimal's value with rendering differences removed: numbers print as JavaScript renders
 * them, decimal text drops trailing fractional zeros. "2347.2500000000" and 2347.25 compare
 * equal; "2347.25" and "2347.26" still differ. Anything non-decimal compares as itself.
 */
function canonicalDecimal(value: unknown): unknown {
  if (typeof value === "number" && Number.isFinite(value)) return String(value);
  if (typeof value === "string" && /^-?\d+(\.\d+)?$/.test(value)) {
    return value.includes(".") ? value.replace(/\.?0+$/, "") : value;
  }
  return comparableValue(value);
}

function comparableValue(value: unknown): unknown {
  if (value instanceof Date) return value.toISOString();
  if (typeof value === "bigint") return Number(value);
  // JSON.stringify turns NaN into null and negative zero into zero; be explicit about both so a
  // future workload that reaches them fails rather than accidentally equating distinct values.
  if (typeof value === "number" && !Number.isFinite(value)) return String(value);
  if (Object.is(value, -0)) return "-0";
  return value;
}

function assertQueryEquivalent(query: PerfQuery, minnowResult: unknown, sqliteRows: unknown): void {
  const actual = (minnowResult as { rows?: Array<Record<string, unknown>> }).rows;
  if (!Array.isArray(actual) || !Array.isArray(sqliteRows)) {
    throw new Error(`${query.name}: performance correctness check did not receive row results`);
  }
  const actualRows = comparableRows(actual, query.ordered === true, query.decimalColumns);
  const expectedRows = comparableRows(
    sqliteRows as Array<Record<string, unknown>>,
    query.ordered === true,
    query.decimalColumns,
  );
  if (!isDeepStrictEqual(actualRows, expectedRows)) {
    throw new Error(
      `${query.name}: Minnow differs from SQLite before timing\n` +
        `expected ${JSON.stringify(expectedRows.slice(0, 5))}\n` +
        `received ${JSON.stringify(actualRows.slice(0, 5))}`,
    );
  }
}

/**
 * A shape's timing: the middle of the samples, and the ends.
 *
 * The threshold is sized from the spread rather than from a fixed multiplier, because how noisy a
 * shape is varies enormously between shapes. A 90ms sort is steady to a percent or two; a memo
 * hit answered in 0.01ms is at the edge of what the clock resolves and swings much further. One
 * global margin either has to be wide enough for the worst of those -- which is the blind spot
 * this gate is trying to close -- or it fails on noise, which is how a gate gets ignored.
 */
interface Timing {
  /** What the table reports: the typical cost. */
  readonly median: number;
  /** The slowest and fastest samples, which is what the threshold is built from. */
  readonly worst: number;
  readonly best: number;
  /** False for a shape that can only be measured once, and so has no spread to read. */
  readonly repeated: boolean;
}

/** Median per-iteration time over RUNS samples, each sample running the query `iterations` times. */
async function timeRepeated(
  run: () => Promise<unknown> | unknown,
  iterations: number,
): Promise<Timing> {
  const samples: number[] = [];
  for (let index = 0; index < RUNS; index += 1) {
    const started = performance.now();
    for (let repeat = 0; repeat < iterations; repeat += 1) await run();
    samples.push((performance.now() - started) / iterations);
  }
  return {
    median: median(samples),
    worst: Math.max(...samples),
    best: Math.min(...samples),
    repeated: true,
  };
}

/** Wraps a measurement that can only be taken once, so it flows through the same reporting. */
function onceOnly(ms: number): Timing {
  return { median: ms, worst: ms, best: ms, repeated: false };
}

/**
 * The threshold to record for a shape, from what its samples actually did.
 *
 * A repeated shape is pinned just past its own worst case: Minnow's slowest sample against the
 * comparison engine's fastest, which is the least favourable reading the run produced, plus a
 * little. A shape measured once has no spread to read, so it falls back to a fixed multiplier --
 * a real blind spot, kept explicit and kept to the two shapes that cannot be repeated.
 */
/**
 * How much headroom a recorded threshold gets, in the units of the ratio it pins.
 *
 * The old gate gave every shape 1.5x, which meant a 49% regression could re-baseline unnoticed on
 * a 90ms sort that never varies by more than a percent. Sizing purely from the observed spread
 * fixes that but overcorrects the other way: a memo hit measured at 0.01ms swings far enough
 * between samples that its own spread argues for *more* than 1.5x, which would make the gate
 * weaker than it was.
 *
 * So the spread chooses the margin and the bounds keep it honest. A steady shape is pinned at
 * FLOOR, well inside the old blanket figure. A noisy one gets more room, but never more than
 * CEILING -- which is the old figure, so no shape ends up gated more loosely than before.
 *
 * FLOOR is 1.25 rather than 1.15 because nine samples in one run understate what the fastest
 * shapes do between runs: a point lookup measured at 0.07ms against a 10ms engine puts all the
 * ratio's jitter on the small side of the division, and 1.15 tripped it about one run in three.
 */
const MARGIN_FLOOR = 1.25;
const MARGIN_CEILING = 1.5;
/** A measurement taken once has no spread to read, so it gets the ceiling and an explicit name. */
const ONCE_ONLY_MARGIN = MARGIN_CEILING;

function thresholdFor(minnow: Timing, engine: Timing): number {
  const ratio = performanceRatio(minnow.median, engine.median);
  if (!minnow.repeated || !engine.repeated) return ratio * ONCE_ONLY_MARGIN;
  // Both sides contribute uncertainty to the ratio, so their spreads compound. The extra 5%
  // covers what nine samples in one run cannot see: the drift between one run and the next.
  const spread = (minnow.worst / minnow.best) * (engine.worst / engine.best) * 1.05;
  return ratio * Math.min(MARGIN_CEILING, Math.max(MARGIN_FLOOR, spread));
}

/**
 * Write shapes.
 *
 * The gate measured exactly one write -- bulk ingest -- which left the whole small-write path
 * ungated: a regression in point updates or keyed deletes could not move any number here. These
 * run against `data_mut`, whose rows all three engines already hold, and cycle the key so each
 * iteration does equivalent work on a different row rather than re-touching one hot row.
 */
interface PerfMutation {
  readonly name: string;
  readonly sql: string;
  /** Bound parameters for iteration `n`, so repeated samples stay equivalent but not identical. */
  readonly params: (n: number) => ReadonlyArray<number | string>;
}

/** Rows the cycling keys stay inside, well under the ingested range. */
const MUTATION_KEYS = 100_000;
/**
 * Stateful samples must write exactly the same amount of history in every process. Deriving this
 * count from one noisy warm-up made both the measured history and the final oracle vary between
 * runs. Twelve repeats put Minnow's fastest write sample safely above timer resolution while
 * keeping the slower comparison engines bounded.
 */
const MUTATION_ITERATIONS = 12;

const MUTATIONS: readonly PerfMutation[] = [
  {
    name: "point-update",
    sql: "UPDATE data_mut SET amount = amount + 1 WHERE id = ?",
    params: (n) => [(n % MUTATION_KEYS) + 1],
  },
  {
    name: "range-update",
    sql: "UPDATE data_mut SET amount = amount + 1 WHERE id BETWEEN ? AND ?",
    params: (n) => {
      const start = ((n * 100) % MUTATION_KEYS) + 1;
      return [start, start + 99];
    },
  },
  {
    name: "filtered-update",
    sql: "UPDATE data_mut SET label = ? WHERE region = ? AND id BETWEEN ? AND ?",
    params: (n) => {
      const start = ((n * 1_000) % MUTATION_KEYS) + 1;
      return [n % 2 === 0 ? "alpha" : "bravo", "west", start, start + 999];
    },
  },
];

const MUTATION_CHECK: PerfQuery = {
  name: "mutation-state",
  sql: "SELECT COUNT(*) AS n, SUM(amount) AS amount, SUM(CASE WHEN label = 'alpha' THEN 1 ELSE 0 END) AS alpha FROM data_mut",
};

/**
 * Wide-table writes, shaped like an app that syncs server rows into a local table: about a
 * hundred mixed columns, a numeric key, and a `_synced` flag marking the rows the server still
 * owns. The sync lands as guarded upsert batches that leave a row the user has edited locally
 * (`_synced = false`) alone; the app's own edits are single-row inserts, upserts, keyed SQL
 * updates, and deletes. Every engine holds this table with a real primary key, as an upsert needs
 * one, and SQLite runs prepared statements. The narrow `data_mut` shapes cannot see a cost that
 * grows with the column count, which is where a wide write spends its time.
 */
const WIDE_ROWS = 20_000;
/** Rows per guarded sync batch: half replace existing rows, half are new. */
const WIDE_BATCH_ROWS = 2_000;
type WideKind = "text" | "number" | "boolean" | "datetime";
const WIDE_COLUMNS: ReadonlyArray<{ readonly name: string; readonly kind: WideKind }> = [
  ...Array.from({ length: 40 }, (_, index) => ({
    name: `t${String(index)}`,
    kind: "text" as const,
  })),
  ...Array.from({ length: 35 }, (_, index) => ({
    name: `n${String(index)}`,
    kind: "number" as const,
  })),
  ...Array.from({ length: 12 }, (_, index) => ({
    name: `b${String(index)}`,
    kind: "boolean" as const,
  })),
  ...Array.from({ length: 12 }, (_, index) => ({
    name: `d${String(index)}`,
    kind: "datetime" as const,
  })),
];
type WideValue = string | number | boolean | Date | null;
type WideRow = Record<string, WideValue>;
/** Every column in table order, the order each engine's row values are listed in. */
const WIDE_NAMES = ["id", "_synced", ...WIDE_COLUMNS.map(({ name }) => name)];

function wideValue(kind: WideKind, id: number, column: number, version: number): WideValue {
  switch (kind) {
    case "text":
      return (id + column) % 7 === 0
        ? null
        : `v${String((id * 31 + column + version) % 5_000)}-text`;
    case "number":
      return (id * 13 + column * 7 + version) % 100_000;
    case "boolean":
      return (id + column + version) % 3 === 0;
    case "datetime":
      return new Date(
        Date.UTC(2025, 0, 1) + ((id * 1_000 + column + version) % 86_400_000) * 1_000,
      );
  }
}

function wideRow(id: number, version: number, synced = true): WideRow {
  const row: WideRow = { id, _synced: synced };
  WIDE_COLUMNS.forEach((column, index) => {
    row[column.name] = wideValue(column.kind, id, index, version);
  });
  return row;
}

/** Guarded sync batch `n`: the same rows for every engine. */
function wideBatch(n: number): WideRow[] {
  const rows: WideRow[] = [];
  for (let index = 0; index < WIDE_BATCH_ROWS / 2; index += 1) {
    rows.push(wideRow(((n * 997 + index * 13) % WIDE_ROWS) + 1, n + 1));
  }
  for (let index = 0; index < WIDE_BATCH_ROWS / 2; index += 1) {
    rows.push(wideRow(1_000_000 + n * WIDE_BATCH_ROWS + index, n + 1));
  }
  return rows;
}

function wideSqliteArgs(row: WideRow): Array<number | string | null> {
  return WIDE_NAMES.map((name) => {
    const value = row[name] ?? null;
    if (value instanceof Date) return value.toISOString();
    if (typeof value === "boolean") return value ? 1 : 0;
    return value;
  });
}

function widePgliteArgs(row: WideRow): WideValue[] {
  return WIDE_NAMES.map((name) => row[name] ?? null);
}

const WIDE_GUARD = { conflictWhere: { column: "_synced", operator: "=", value: true } } as const;
const WIDE_PLACEHOLDERS = WIDE_NAMES.map(() => "?").join(", ");
const WIDE_ASSIGNMENTS = WIDE_NAMES.slice(1)
  .map((name) => `"${name}" = excluded."${name}"`)
  .join(", ");
const WIDE_INSERT_SQL = `INSERT INTO wide VALUES (${WIDE_PLACEHOLDERS})`;
const WIDE_UPSERT_SQL = `${WIDE_INSERT_SQL} ON CONFLICT ("id") DO UPDATE SET ${WIDE_ASSIGNMENTS}`;
const WIDE_UPDATE_SQL = `UPDATE wide SET "t3" = ?, "n4" = ?, "_synced" = ? WHERE "id" = ?`;
const WIDE_DELETE_SQL = `DELETE FROM wide WHERE "id" = ?`;
const WIDE_CHECK_SQL = `SELECT COUNT(*) AS n, SUM("n0") AS total, COUNT("t3") AS texts, SUM(CASE WHEN "_synced" THEN 1 ELSE 0 END) AS synced FROM wide`;
/** The same summary in SQLite, whose booleans are 0 and 1. */
const WIDE_CHECK_SQLITE_SQL = WIDE_CHECK_SQL.replace(
  `WHEN "_synced" THEN`,
  `WHEN "_synced" = 1 THEN`,
);

interface BenchmarkDatabase {
  data: {
    id: number;
    region: string | null;
    amount: number;
    active: boolean;
    joined: Date | null;
    label: string;
  };
}

function minnowRunner(database: MinnowDatabase, query: PerfQuery): () => Promise<unknown> {
  if (query.kysely === true) {
    const id = Number(query.params?.[0] ?? 0);
    let repeat = 0;
    return async () => ({
      rows: await kysely
        .selectFrom("data")
        .select(["id", "amount", "label"])
        // Rotate through real rows so Minnow's result memo cannot turn this adapter measurement
        // into a memo-hit measurement after the first builder execution.
        .where("id", "=", id + (repeat++ % 1_000))
        .execute(),
    });
  }
  // By default the gate measures execution, not the probe-validated result memo (which would
  // answer every repeat sample from cache); memo-hit shapes opt in to measure the memo path.
  const options = {
    memoize: query.memoize ?? false,
    ...(query.params === undefined ? {} : { params: query.params as never }),
  };
  return () => database.query(query.sql, options);
}

async function warmUp(run: () => Promise<unknown> | unknown): Promise<number> {
  for (let index = 0; index < WARMUP; index += 1) await run();
  const started = performance.now();
  await run();
  return performance.now() - started;
}

/**
 * How many tables beyond the two the queries use. Enough that a per-query catalog scan is
 * unmistakable, small enough that creating them costs a fraction of the ingest.
 */
const CATALOG_TABLES = 100;

const rows = buildRows();

// Background compaction is off: the gate times the query and write paths, and a fold of the
// 200k-row table landing under a measurement would make a once-only shape such as bulk-delete
// swing threefold between runs for reasons that have nothing to do with the path under test.
// The mutation history the delta-* and write shapes read therefore stays as written.
const minnow = new MinnowDatabase(new MemoryBlockStore(), { autoCompact: false });
await minnow.createTable({
  name: "data",
  uniqueKey: "id",
  columns: [
    { name: "id", type: "number" },
    { name: "region", type: "string", nullable: true },
    { name: "amount", type: "number" },
    { name: "active", type: "boolean" },
    { name: "joined", type: "datetime", nullable: true },
    { name: "label", type: "string" },
  ],
});
/**
 * Wall time to load the 200k-row table, per engine, measured on each engine's load path as
 * configured here (Minnow insertBatch, SQLite one transaction, PGlite literal batches).
 * Single-sample by nature, but hundreds of milliseconds, so noise is proportionally small.
 */
const ingestMs = { minnow: 0, sqlite: 0, pglite: 0 };
{
  const started = performance.now();
  for (let start = 0; start < rows.length; start += 50_000) {
    await minnow.insertBatch(
      "data",
      rows.slice(start, start + 50_000).map((row) => ({
        ...row,
        joined: row.joined === null ? null : new Date(row.joined),
      })),
    );
  }
  ingestMs.minnow = performance.now() - started;
}
await minnow.createTable({
  name: "dims",
  columns: [
    { name: "region", type: "string" },
    { name: "label", type: "string" },
    { name: "rank", type: "number" },
  ],
});
await minnow.insertBatch("dims", DIMS);
/**
 * A child table with a secondary index on its foreign key, so a correlated scalar over it has an
 * index to reach. Each of the first ORDERS_PARENTS `data` rows has about twenty orders, and a
 * few orders belong to no row at all, so the correlated shape is answered from a small keyed
 * slice of the table rather than a group of the whole table by key.
 */
const ORDERS_PARENTS = 10_000;
const orderRows = Array.from({ length: ROWS }, (_, index) => ({
  id: index + 1,
  customer_id: index % 97 === 0 ? null : ((index * 7919) % ORDERS_PARENTS) + 1,
  amount: (index % 1000) / 4,
}));
await minnow.execute(
  "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, amount REAL NOT NULL)",
);
await minnow.execute("CREATE INDEX orders_customer_id ON orders (customer_id)");
for (let start = 0; start < orderRows.length; start += 50_000) {
  await minnow.insertBatch("orders", orderRows.slice(start, start + 50_000));
}
const kyselyDriver = {
  query: async (sql: string, params?: readonly unknown[]) => {
    const res = await minnow.query(sql, params ? { params: params as never } : {});
    return {
      command: "SELECT",
      columns: res.columns.map((name) => ({
        name,
        sqlType: "text",
        nullable: true,
        type: { kind: "text" as const },
      })),
      rowCount: res.rows.length,
      affectedRows: null,
      rows: () => res.rows,
      tuples: () => res.rows.map((r) => res.columns.map((c) => r[c] ?? null)),
      column: () => {
        throw new Error("unused in perf-gate");
      },
      row: (i: number) => {
        const r = res.rows[i];
        if (!r) throw new RangeError(`row ${String(i)} out of range`);
        return r;
      },
    };
  },
  execute: async (sql: string, params?: readonly unknown[]) => {
    const res = await minnow.execute(sql, params as never);
    const rows = res.kind === "rows" ? res.result.rows : [];
    const cols = res.kind === "rows" ? res.result.columns : [];
    return {
      command: res.kind.toUpperCase(),
      columns: cols.map((name) => ({
        name,
        sqlType: "text",
        nullable: true,
        type: { kind: "text" as const },
      })),
      rowCount: rows.length,
      affectedRows: "rowCount" in res ? res.rowCount : null,
      rows: () => rows,
      tuples: () => rows.map((r) => cols.map((c) => r[c] ?? null)),
      column: () => {
        throw new Error("unused in perf-gate");
      },
      row: (i: number) => {
        const r = rows[i];
        if (!r) throw new RangeError(`row ${String(i)} out of range`);
        return r;
      },
    };
  },
  transaction: () => {
    throw new Error("unused in perf-gate");
  },
  describeCatalog: () => {
    throw new Error("unused in perf-gate");
  },
  cursor: () => {
    throw new Error("unused in perf-gate");
  },
  prepare: () => {
    throw new Error("unused in perf-gate");
  },
};
const kysely = new Kysely<BenchmarkDatabase>({
  dialect: new MinnowDialect({ driver: kyselyDriver as never }),
});

const DOMAIN_ROWS = 20_000;
const domainRows = Array.from({ length: DOMAIN_ROWS }, (_, index) => {
  const id = index + 1;
  return {
    id,
    tenant: `tenant-${String(id % 20)}`,
    amount: `${String(id % 10_000)}.25`,
    payload: `payload-${String(id)}`,
  };
});
await minnow.execute(
  "CREATE TABLE exact_data (id INTEGER PRIMARY KEY, amount NUMERIC(30, 10) NOT NULL)",
);
await minnow.insertBatch(
  "exact_data",
  domainRows.map(({ id, amount }) => ({ id, amount })),
);
await minnow.execute(
  "CREATE TABLE composite_data (tenant TEXT NOT NULL, id INTEGER NOT NULL, payload TEXT NOT NULL, PRIMARY KEY (tenant, id))",
);
await minnow.insertBatch(
  "composite_data",
  domainRows.map(({ tenant, id, payload }) => ({ tenant, id, payload })),
);
// The same rows, minus one deleted row: every delta-* query reads this mutation history.
await minnow.createTable({
  name: "data_mut",
  uniqueKey: "id",
  columns: [
    { name: "id", type: "number" },
    { name: "region", type: "string", nullable: true },
    { name: "amount", type: "number" },
    { name: "active", type: "boolean" },
    { name: "joined", type: "datetime", nullable: true },
    { name: "label", type: "string" },
  ],
});
for (let start = 0; start < rows.length; start += 50_000) {
  await minnow.insertBatch(
    "data_mut",
    rows.slice(start, start + 50_000).map((row) => ({
      ...row,
      joined: row.joined === null ? null : new Date(row.joined),
    })),
  );
}
await minnow.deleteBatch("data_mut", { keys: [7] });

const WIDE_MINNOW_TYPES = {
  text: "string",
  number: "number",
  boolean: "boolean",
  datetime: "datetime",
} as const;
/**
 * The wide table lives in its own database, so its writes neither crowd the buffer pool the
 * `data_mut` shapes measured after them read through nor lengthen their table's catalog work.
 * Compaction stays off for the same reason as above.
 */
const wideDb = new MinnowDatabase(new MemoryBlockStore(), { autoCompact: false });
await wideDb.createTable({
  name: "wide",
  uniqueKey: "id",
  columns: [
    { name: "id", type: "number" },
    { name: "_synced", type: "boolean" },
    ...WIDE_COLUMNS.map(({ name, kind }) => ({
      name,
      type: WIDE_MINNOW_TYPES[kind],
      nullable: true,
    })),
  ],
});
// One base row in 37 is a local edit the server has not seen.
const wideBaseRows = Array.from({ length: WIDE_ROWS }, (_, index) =>
  wideRow(index + 1, 0, (index + 1) % 37 !== 0),
);
for (let start = 0; start < WIDE_ROWS; start += 5_000) {
  await wideDb.insertBatch("wide", wideBaseRows.slice(start, start + 5_000));
}

/**
 * A settled history: the same rows with a thousand point updates applied and the background
 * maintenance — folds and collection passes — allowed to finish. This is the steady state a
 * table open all day lives in, and SQLite's and PGlite's costs do not move with history, so the
 * ratio on the settled-* shapes is the engine's own cost of having been used: a regression here
 * is a read getting slower as a table is written to, or maintenance failing to keep up. The
 * settle itself is timed once, against the same updates applied to the other engines, so a fold
 * or a collection pass that grows expensive shows up as well.
 */
const SETTLED_UPDATES = 1_000;
const settledStore = new MemoryBlockStore();
const settled = new MinnowDatabase(settledStore);
await settled.createTable({
  name: "data_settled",
  uniqueKey: "id",
  columns: [
    { name: "id", type: "number" },
    { name: "region", type: "string", nullable: true },
    { name: "amount", type: "number" },
    { name: "active", type: "boolean" },
    { name: "joined", type: "datetime", nullable: true },
    { name: "label", type: "string" },
  ],
});
for (let start = 0; start < rows.length; start += 50_000) {
  await settled.insertBatch(
    "data_settled",
    rows.slice(start, start + 50_000).map((row) => ({
      ...row,
      joined: row.joined === null ? null : new Date(row.joined),
    })),
  );
}
const settledKey = (index: number): number => ((index * 7919) % MUTATION_KEYS) + 1;
const settleMs = { minnow: 0, sqlite: 0, pglite: 0 };
{
  const started = performance.now();
  for (let index = 0; index < SETTLED_UPDATES; index += 1) {
    await settled.execute("UPDATE data_settled SET amount = amount + 1 WHERE id = ?", [
      settledKey(index),
    ]);
  }
  // Wait for the background loops to finish: no active job, the table folded, and the store's
  // footprint no longer moving. A history that does not settle is a failure of the gate, not a
  // slow sample: maintenance has to keep up with a thousand updates.
  const footprint = async (visibleSegments: number): Promise<string> => {
    const stats = await settledStore.getStorageStats();
    return JSON.stringify([
      visibleSegments,
      stats.liveBlockCount + stats.obsoleteBlockCount,
      stats.manifestCount,
    ]);
  };
  const quietWindow = new QuietWindow();
  let confirmed = false;
  const deadline = performance.now() + 60_000;
  while (!confirmed) {
    if (performance.now() > deadline) {
      throw new Error("data_settled did not settle within a minute");
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
    const activeCompaction = (await settled.listCompactionJobs()).some(
      (job) => job.state !== "published" && job.state !== "cancelled" && job.state !== "aborted",
    );
    const activeCollection = (await settled.listGarbageCollectionJobs()).some(
      (job) => job.state === "planned" || job.state === "running",
    );
    if (activeCompaction || activeCollection) {
      quietWindow.observe(undefined, performance.now());
      continue;
    }
    const visibleSegments = (await allVisibleSegments(settled, "data_settled")).length;
    if (visibleSegments >= 32) {
      quietWindow.observe(undefined, performance.now());
      continue;
    }
    const current = await footprint(visibleSegments);
    confirmed = quietWindow.observe(current, performance.now());
  }
  const timings = quietWindow.timings(started, performance.now());
  settleMs.minnow = timings.totalMs;
  console.log(
    `Minnow settle: ${timings.observedWorkMs.toFixed(2)} ms to first confirmed-stable observation + ${timings.confirmationMs.toFixed(2)} ms confirmation. Observation resolution is 50 ms; the gate and comparison row retain the full ${timings.totalMs.toFixed(2)} ms. Other engines time updates without this confirmation window.`,
  );
}
const SETTLED_QUERIES: readonly PerfQuery[] = [
  {
    name: "settled-point-lookup",
    sql: "SELECT id, amount, label FROM data_settled WHERE id = ?",
    params: [123_457],
  },
  { name: "settled-count-star", sql: "SELECT COUNT(*) AS n FROM data_settled" },
  {
    name: "settled-filter-scan",
    sql: "SELECT id, amount FROM data_settled WHERE amount > ? AND region = ?",
    params: [9000, "west"],
  },
];
for (let index = 0; index < CATALOG_TABLES; index += 1) {
  await minnow.createTable({
    name: `spare_${String(index)}`,
    columns: [{ name: "id", type: "number" }],
  });
}

const sqlite = new DatabaseSync(":memory:");
sqlite.exec("PRAGMA case_sensitive_like = ON");
for (let index = 0; index < CATALOG_TABLES; index += 1) {
  sqlite.exec(`CREATE TABLE spare_${String(index)} ("id" INTEGER)`);
}
sqlite.exec(
  `CREATE TABLE data (${idDeclaration}, "region" TEXT, "amount" REAL, "active" INTEGER, "joined" TEXT, "label" TEXT)`,
);
sqlite.exec(`CREATE TABLE dims ("region" TEXT, "label" TEXT, "rank" REAL)`);
sqlite.exec(`CREATE TABLE exact_data ("id" INTEGER PRIMARY KEY, "amount" NUMERIC NOT NULL)`);
sqlite.exec(
  `CREATE TABLE composite_data ("tenant" TEXT NOT NULL, "id" INTEGER NOT NULL, "payload" TEXT NOT NULL, PRIMARY KEY ("tenant", "id"))`,
);
{
  const insert = sqlite.prepare("INSERT INTO data VALUES (?, ?, ?, ?, ?, ?)");
  const started = performance.now();
  sqlite.exec("BEGIN");
  for (const row of rows) {
    insert.run(row.id, row.region, row.amount, row.active ? 1 : 0, row.joined, row.label);
  }
  sqlite.exec("COMMIT");
  ingestMs.sqlite = performance.now() - started;
  const dim = sqlite.prepare("INSERT INTO dims VALUES (?, ?, ?)");
  for (const entry of DIMS) dim.run(entry.region, entry.label, entry.rank);
  const exact = sqlite.prepare("INSERT INTO exact_data VALUES (?, ?)");
  const composite = sqlite.prepare("INSERT INTO composite_data VALUES (?, ?, ?)");
  sqlite.exec("BEGIN");
  for (const row of domainRows) {
    exact.run(row.id, row.amount);
    composite.run(row.tenant, row.id, row.payload);
  }
  sqlite.exec("COMMIT");
  sqlite.exec(
    `CREATE TABLE data_mut (${idDeclaration}, "region" TEXT, "amount" REAL, "active" INTEGER, "joined" TEXT, "label" TEXT)`,
  );
  const mut = sqlite.prepare("INSERT INTO data_mut VALUES (?, ?, ?, ?, ?, ?)");
  sqlite.exec("BEGIN");
  for (const row of rows) {
    mut.run(row.id, row.region, row.amount, row.active ? 1 : 0, row.joined, row.label);
  }
  sqlite.exec("COMMIT");
  sqlite.exec("DELETE FROM data_mut WHERE id = 7");
  sqlite.exec(
    `CREATE TABLE orders ("id" INTEGER PRIMARY KEY, "customer_id" INTEGER, "amount" REAL NOT NULL)`,
  );
  const order = sqlite.prepare("INSERT INTO orders VALUES (?, ?, ?)");
  sqlite.exec("BEGIN");
  for (const row of orderRows) order.run(row.id, row.customer_id, row.amount);
  sqlite.exec("COMMIT");
  sqlite.exec(`CREATE INDEX orders_customer_id ON orders ("customer_id")`);
  sqlite.exec(
    `CREATE TABLE data_settled (${idDeclaration}, "region" TEXT, "amount" REAL, "active" INTEGER, "joined" TEXT, "label" TEXT)`,
  );
  const settledInsert = sqlite.prepare("INSERT INTO data_settled VALUES (?, ?, ?, ?, ?, ?)");
  sqlite.exec("BEGIN");
  for (const row of rows) {
    settledInsert.run(row.id, row.region, row.amount, row.active ? 1 : 0, row.joined, row.label);
  }
  sqlite.exec("COMMIT");
  const settledUpdate = sqlite.prepare("UPDATE data_settled SET amount = amount + 1 WHERE id = ?");
  const settledStarted = performance.now();
  for (let index = 0; index < SETTLED_UPDATES; index += 1) settledUpdate.run(settledKey(index));
  settleMs.sqlite = performance.now() - settledStarted;
  const sqliteWideTypes = { text: "TEXT", number: "REAL", boolean: "INTEGER", datetime: "TEXT" };
  sqlite.exec(
    `CREATE TABLE wide ("id" INTEGER PRIMARY KEY, "_synced" INTEGER, ${WIDE_COLUMNS.map(
      ({ name, kind }) => `"${name}" ${sqliteWideTypes[kind]}`,
    ).join(", ")})`,
  );
  const wideInsert = sqlite.prepare(WIDE_INSERT_SQL);
  sqlite.exec("BEGIN");
  for (const row of wideBaseRows) wideInsert.run(...wideSqliteArgs(row));
  sqlite.exec("COMMIT");
}

function sqlLiteral(value: unknown): string {
  if (value === null) return "NULL";
  if (typeof value === "string") return `'${value.replaceAll("'", "''")}'`;
  if (typeof value === "boolean") return value ? "TRUE" : "FALSE";
  return String(value);
}

// Deterministic copy of `positionalToNumbered` in packages/core/src/testing/oracle.ts, which the
// built dist's exports map does not expose (it is excluded from the tarball on purpose).
function positionalToNumbered(sql: string): string {
  let index = 0;
  return sql.replace(/\?/g, () => `$${String((index += 1))}`);
}

console.log("loading pglite...");
const { PGlite } = await import("@electric-sql/pglite");
const pglite = await PGlite.create();
await pglite.exec(
  `CREATE TABLE data (${idDeclaration}, "region" TEXT, "amount" DOUBLE PRECISION, "active" BOOLEAN, "joined" TIMESTAMPTZ, "label" TEXT)`,
);
await pglite.exec(`CREATE TABLE dims ("region" TEXT, "label" TEXT, "rank" DOUBLE PRECISION)`);
await pglite.exec(
  `CREATE TABLE exact_data ("id" INTEGER PRIMARY KEY, "amount" NUMERIC(30, 10) NOT NULL)`,
);
await pglite.exec(
  `CREATE TABLE composite_data ("tenant" TEXT NOT NULL, "id" INTEGER NOT NULL, "payload" TEXT NOT NULL, PRIMARY KEY ("tenant", "id"))`,
);
for (let index = 0; index < CATALOG_TABLES; index += 1) {
  await pglite.exec(`CREATE TABLE spare_${String(index)} ("id" INTEGER)`);
}
{
  const started = performance.now();
  for (let start = 0; start < rows.length; start += 2000) {
    const batch = rows
      .slice(start, start + 2000)
      .map(
        (row) =>
          `(${[row.id, row.region, row.amount, row.active, row.joined, row.label]
            .map(sqlLiteral)
            .join(", ")})`,
      )
      .join(", ");
    await pglite.exec(`INSERT INTO data VALUES ${batch}`);
  }
  ingestMs.pglite = performance.now() - started;
}
await pglite.exec(
  `INSERT INTO dims VALUES ${DIMS.map((d) => `(${[d.region, d.label, d.rank].map(sqlLiteral).join(", ")})`).join(", ")}`,
);
for (let start = 0; start < domainRows.length; start += 2_000) {
  const batch = domainRows.slice(start, start + 2_000);
  await pglite.exec(
    `INSERT INTO exact_data VALUES ${batch
      .map((row) => `(${String(row.id)}, ${sqlLiteral(row.amount)})`)
      .join(", ")}`,
  );
  await pglite.exec(
    `INSERT INTO composite_data VALUES ${batch
      .map((row) => `(${sqlLiteral(row.tenant)}, ${String(row.id)}, ${sqlLiteral(row.payload)})`)
      .join(", ")}`,
  );
}
await pglite.exec(
  `CREATE TABLE data_mut (${idDeclaration}, "region" TEXT, "amount" DOUBLE PRECISION, "active" BOOLEAN, "joined" TIMESTAMPTZ, "label" TEXT)`,
);
for (let start = 0; start < rows.length; start += 2000) {
  const batch = rows
    .slice(start, start + 2000)
    .map(
      (row) =>
        `(${[row.id, row.region, row.amount, row.active, row.joined, row.label]
          .map(sqlLiteral)
          .join(", ")})`,
    )
    .join(", ");
  await pglite.exec(`INSERT INTO data_mut VALUES ${batch}`);
}
await pglite.exec("DELETE FROM data_mut WHERE id = 7");
await pglite.exec(
  `CREATE TABLE orders ("id" INTEGER PRIMARY KEY, "customer_id" INTEGER, "amount" DOUBLE PRECISION NOT NULL)`,
);
for (let start = 0; start < orderRows.length; start += 2000) {
  const batch = orderRows
    .slice(start, start + 2000)
    .map((row) => `(${[row.id, row.customer_id, row.amount].map(sqlLiteral).join(", ")})`)
    .join(", ");
  await pglite.exec(`INSERT INTO orders VALUES ${batch}`);
}
await pglite.exec(`CREATE INDEX orders_customer_id ON orders ("customer_id")`);
await pglite.exec(
  `CREATE TABLE data_settled (${idDeclaration}, "region" TEXT, "amount" DOUBLE PRECISION, "active" BOOLEAN, "joined" TIMESTAMPTZ, "label" TEXT)`,
);
for (let start = 0; start < rows.length; start += 2000) {
  const batch = rows
    .slice(start, start + 2000)
    .map(
      (row) =>
        `(${[row.id, row.region, row.amount, row.active, row.joined, row.label]
          .map(sqlLiteral)
          .join(", ")})`,
    )
    .join(", ");
  await pglite.exec(`INSERT INTO data_settled VALUES ${batch}`);
}
{
  const started = performance.now();
  for (let index = 0; index < SETTLED_UPDATES; index += 1) {
    await pglite.query("UPDATE data_settled SET amount = amount + 1 WHERE id = $1", [
      settledKey(index),
    ]);
  }
  settleMs.pglite = performance.now() - started;
}
{
  const pgliteWideTypes = {
    text: "TEXT",
    number: "DOUBLE PRECISION",
    boolean: "BOOLEAN",
    datetime: "TIMESTAMPTZ",
  };
  await pglite.exec(
    `CREATE TABLE wide ("id" INTEGER PRIMARY KEY, "_synced" BOOLEAN, ${WIDE_COLUMNS.map(
      ({ name, kind }) => `"${name}" ${pgliteWideTypes[kind]}`,
    ).join(", ")})`,
  );
  const literal = (value: WideValue): string =>
    value instanceof Date ? sqlLiteral(value.toISOString()) : sqlLiteral(value);
  for (let start = 0; start < WIDE_ROWS; start += 500) {
    const batch = wideBaseRows
      .slice(start, start + 500)
      .map((row) => `(${widePgliteArgs(row).map(literal).join(", ")})`)
      .join(", ");
    await pglite.exec(`INSERT INTO wide VALUES ${batch}`);
  }
}

function pgliteRunner(query: PerfQuery): () => Promise<unknown> {
  const sql = positionalToNumbered(query.sql);
  const params = [...(query.params ?? [])];
  return () => pglite.query(sql, params);
}

type EngineName = PerformanceEngine;
const ENGINES: readonly EngineName[] = PERFORMANCE_ENGINES;

/**
 * The wide-table writes, in the order they run: the sync batches first, over the short history a
 * compacted table keeps, then the app's single-row edits. Some base rows are already edited
 * locally (`_synced = false`), so every batch meets rows its guard has to leave alone.
 */
interface WideShape {
  readonly name: string;
  /** Repeats per timed sample, the same for every engine. */
  readonly iterations: number;
  /**
   * Each engine's runner over `calls` inputs built before it is timed: building a hundred-column
   * row would otherwise land inside a sample, a fixed cost that pulls every ratio toward one and
   * is most of a single-row SQLite write.
   */
  readonly minnow: (calls: number) => () => Promise<unknown>;
  readonly sqlite: (calls: number) => () => unknown;
  readonly pglite: (calls: number) => () => Promise<unknown>;
}
const wideInsertSqlite = sqlite.prepare(WIDE_INSERT_SQL);
const wideUpsertSqlite = sqlite.prepare(WIDE_UPSERT_SQL);
const wideGuardedSqlite = sqlite.prepare(`${WIDE_UPSERT_SQL} WHERE wide."_synced" = 1`);
const wideUpdateSqlite = sqlite.prepare(WIDE_UPDATE_SQL);
const wideDeleteSqlite = sqlite.prepare(WIDE_DELETE_SQL);
const widePgliteInsert = positionalToNumbered(WIDE_INSERT_SQL);
const widePgliteUpsert = positionalToNumbered(WIDE_UPSERT_SQL);
const widePgliteGuarded = positionalToNumbered(`${WIDE_UPSERT_SQL} WHERE wide."_synced"`);
const widePgliteUpdate = positionalToNumbered(WIDE_UPDATE_SQL);
const widePgliteDelete = positionalToNumbered(WIDE_DELETE_SQL);
/** A runner over inputs `0..calls-1`, built up front and consumed in order. */
function cycling<T, R>(calls: number, input: (n: number) => T, run: (value: T) => R): () => R {
  const inputs = Array.from({ length: calls }, (_, n) => input(n));
  let next = 0;
  return () => {
    const value = inputs[next];
    if (value === undefined) throw new Error("A wide-table shape ran more often than planned");
    next += 1;
    return run(value);
  };
}
/** Keys the single-row shapes cycle through: each iteration writes a different row. */
const wideInsertRow = (n: number): WideRow => wideRow(2_000_000 + n, 0);
const wideUpsertRow = (n: number): WideRow => wideRow(((n * 7919) % WIDE_ROWS) + 1, 10_000 + n);
const wideUpdateKey = (n: number): number => ((n * 4561) % WIDE_ROWS) + 1;
const wideDeleteKey = (n: number): number => ((n * 6007) % WIDE_ROWS) + 1;
const WIDE_SHAPES: readonly WideShape[] = [
  {
    name: "wide-guarded-upsert",
    // A batch takes tens of milliseconds on every engine: one per sample is already above the
    // timer's resolution, and each one writes a fresh segment of history.
    iterations: 1,
    minnow: (calls) =>
      cycling(calls, wideBatch, (rows) => wideDb.upsertBatch("wide", rows, WIDE_GUARD)),
    sqlite: (calls) =>
      cycling(
        calls,
        (n) => wideBatch(n).map(wideSqliteArgs),
        (batch) => {
          sqlite.exec("BEGIN");
          for (const args of batch) wideGuardedSqlite.run(...args);
          sqlite.exec("COMMIT");
        },
      ),
    pglite: (calls) =>
      cycling(
        calls,
        (n) => wideBatch(n).map(widePgliteArgs),
        (batch) =>
          pglite.transaction(async (transaction) => {
            for (const args of batch) await transaction.query(widePgliteGuarded, args);
          }),
      ),
  },
  {
    name: "wide-insert-row",
    iterations: MUTATION_ITERATIONS,
    minnow: (calls) => cycling(calls, wideInsertRow, (row) => wideDb.insertBatch("wide", [row])),
    sqlite: (calls) =>
      cycling(
        calls,
        (n) => wideSqliteArgs(wideInsertRow(n)),
        (args) => wideInsertSqlite.run(...args),
      ),
    pglite: (calls) =>
      cycling(
        calls,
        (n) => widePgliteArgs(wideInsertRow(n)),
        (args) => pglite.query(widePgliteInsert, args),
      ),
  },
  {
    name: "wide-upsert-row",
    iterations: MUTATION_ITERATIONS,
    minnow: (calls) => cycling(calls, wideUpsertRow, (row) => wideDb.upsertBatch("wide", [row])),
    sqlite: (calls) =>
      cycling(
        calls,
        (n) => wideSqliteArgs(wideUpsertRow(n)),
        (args) => wideUpsertSqlite.run(...args),
      ),
    pglite: (calls) =>
      cycling(
        calls,
        (n) => widePgliteArgs(wideUpsertRow(n)),
        (args) => pglite.query(widePgliteUpsert, args),
      ),
  },
  {
    name: "wide-update-row",
    iterations: MUTATION_ITERATIONS,
    minnow: (calls) =>
      cycling(
        calls,
        (n) => [`edit-${String(n)}`, n, false, wideUpdateKey(n)],
        (params) => wideDb.execute(WIDE_UPDATE_SQL, params),
      ),
    sqlite: (calls) =>
      cycling(
        calls,
        (n) => [`edit-${String(n)}`, n, 0, wideUpdateKey(n)] as const,
        (params) => wideUpdateSqlite.run(...params),
      ),
    pglite: (calls) =>
      cycling(
        calls,
        (n) => [`edit-${String(n)}`, n, false, wideUpdateKey(n)],
        (params) => pglite.query(widePgliteUpdate, params),
      ),
  },
  {
    name: "wide-delete-row",
    iterations: MUTATION_ITERATIONS,
    minnow: (calls) =>
      cycling(calls, wideDeleteKey, (key) => wideDb.deleteBatch("wide", { keys: [key] })),
    sqlite: (calls) => cycling(calls, wideDeleteKey, (key) => wideDeleteSqlite.run(key)),
    pglite: (calls) =>
      cycling(calls, wideDeleteKey, (key) => pglite.query(widePgliteDelete, [key])),
  },
];

/**
 * Reads over the level-zero history the single-row shapes leave on the wide table, which is
 * never folded here: a point lookup of rows a single-row insert wrote, a select of all of them,
 * and a scan of a few columns across the whole history. A small commit to a wide table stores its
 * columns as one packed block, so these are the reads that cut members out of packed blocks.
 */
interface WideRead {
  readonly name: string;
  readonly sql: string;
  /** Parameters of call `n`, so a repeated sample reads a different row rather than the same. */
  readonly params?: (n: number) => number[];
  readonly ordered?: boolean;
}
/** The key and every text and number column: what all three engines return alike. */
const WIDE_READ_COLUMNS = [
  "id",
  ...WIDE_COLUMNS.filter(({ kind }) => kind === "text" || kind === "number").map(
    ({ name }) => name,
  ),
]
  .map((name) => `"${name}"`)
  .join(", ");
const WIDE_READS: readonly WideRead[] = [
  {
    name: "wide-level-zero-point-lookup",
    sql: `SELECT ${WIDE_READ_COLUMNS} FROM wide WHERE "id" = ?`,
    // The first hundred of the rows wide-insert-row wrote, each its own level-zero commit.
    params: (n) => [wideInsertRow(n % 100).id as number],
  },
  {
    name: "wide-level-zero-select",
    sql: `SELECT ${WIDE_READ_COLUMNS} FROM wide WHERE "id" >= 2000000 ORDER BY "id"`,
    ordered: true,
  },
  {
    name: "wide-level-zero-scan",
    sql: `SELECT COUNT(*) AS n, SUM("n4") AS total, COUNT("t3") AS texts, MAX("t20") AS last FROM wide`,
  },
];

const workloadNames = [
  "bulk-ingest",
  ...QUERIES.map(({ name }) => name),
  ...MUTATIONS.map(({ name }) => name),
  ...WIDE_SHAPES.map(({ name }) => name),
  ...WIDE_READS.map(({ name }) => name),
  "settle-after-updates",
  ...SETTLED_QUERIES.map(({ name }) => name),
  "bulk-delete",
];
const baseline =
  mode === "comparison"
    ? undefined
    : selectPerformanceThresholds(baselineFile, profile, workloadNames, update);

interface Result {
  name: string;
  minnow: Timing;
  engine: Record<EngineName, Timing>;
}

const results: Result[] = [
  {
    name: "bulk-ingest",
    minnow: onceOnly(ingestMs.minnow),
    engine: { sqlite: onceOnly(ingestMs.sqlite), pglite: onceOnly(ingestMs.pglite) },
  },
];
for (const query of QUERIES) {
  const statement = sqlite.prepare(query.sql);
  const sqliteParams = (query.params ?? []) as Array<number | string>;
  const runners = {
    minnow: minnowRunner(minnow, query),
    sqlite: () => statement.all(...sqliteParams),
    pglite: pgliteRunner(query),
  };
  assertQueryEquivalent(query, await runners.minnow(), runners.sqlite());
  const singleRuns = [
    await warmUp(runners.minnow),
    await warmUp(runners.sqlite),
    await warmUp(runners.pglite),
  ];
  const iterations = singleRuns.map((singleRun) => iterationsFor(singleRun));
  results.push({
    name: query.name,
    minnow: await timeRepeated(runners.minnow, iterations[0] ?? 1),
    engine: {
      sqlite: await timeRepeated(runners.sqlite, iterations[1] ?? 1),
      pglite: await timeRepeated(runners.pglite, iterations[2] ?? 1),
    },
  });
}

/**
 * Write shapes, timed the same way as the reads: one iteration count shared by all three engines
 * so the ratio compares like with like, and a cycling key so a repeated sample is equivalent work
 * rather than the same row over and over.
 */
for (const mutation of MUTATIONS) {
  const statement = sqlite.prepare(mutation.sql);
  const pgliteSql = positionalToNumbered(mutation.sql);
  // Each engine gets the same logical sequence. A shared counter made the three runners touch
  // disjoint keys, which looked equivalent in timing but prevented a meaningful state check.
  const counters = { minnow: 0, sqlite: 0, pglite: 0 };
  const runners = {
    minnow: () => minnow.execute(mutation.sql, mutation.params(counters.minnow++) as never),
    sqlite: () => statement.run(...(mutation.params(counters.sqlite++) as Array<number | string>)),
    pglite: () => pglite.query(pgliteSql, [...mutation.params(counters.pglite++)]),
  };
  await warmUp(runners.minnow);
  await warmUp(runners.sqlite);
  await warmUp(runners.pglite);
  results.push({
    name: mutation.name,
    minnow: await timeRepeated(runners.minnow, MUTATION_ITERATIONS),
    engine: {
      sqlite: await timeRepeated(runners.sqlite, MUTATION_ITERATIONS),
      pglite: await timeRepeated(runners.pglite, MUTATION_ITERATIONS),
    },
  });
  assertQueryEquivalent(
    MUTATION_CHECK,
    await minnow.query(MUTATION_CHECK.sql, { memoize: false }),
    sqlite.prepare(MUTATION_CHECK.sql).all(),
  );
}

/**
 * The wide-table writes. Each engine runs a shape's whole sequence before the next engine starts,
 * over the same inputs in the same order, so all three hold the same rows afterwards — which the
 * summary check below proves before any number is reported.
 */
for (const shape of WIDE_SHAPES) {
  const calls = WARMUP + 1 + RUNS * shape.iterations;
  const minnowRun = shape.minnow(calls);
  await warmUp(minnowRun);
  const minnowTiming = await timeRepeated(minnowRun, shape.iterations);
  const sqliteRun = shape.sqlite(calls);
  await warmUp(sqliteRun);
  const sqliteTiming = await timeRepeated(sqliteRun, shape.iterations);
  const pgliteRun = shape.pglite(calls);
  await warmUp(pgliteRun);
  const pgliteTiming = await timeRepeated(pgliteRun, shape.iterations);
  results.push({
    name: shape.name,
    minnow: minnowTiming,
    engine: { sqlite: sqliteTiming, pglite: pgliteTiming },
  });
  assertQueryEquivalent(
    { name: `${shape.name} state`, sql: WIDE_CHECK_SQL },
    await wideDb.query(WIDE_CHECK_SQL, { memoize: false }),
    sqlite.prepare(WIDE_CHECK_SQLITE_SQL).all(),
  );
}

for (const read of WIDE_READS) {
  const statement = sqlite.prepare(read.sql);
  const pgliteSql = positionalToNumbered(read.sql);
  const params = (n: number): number[] => read.params?.(n) ?? [];
  const counters = { minnow: 0, sqlite: 0, pglite: 0 };
  const runners = {
    minnow: () =>
      wideDb.query(read.sql, { memoize: false, params: params(counters.minnow++) as never }),
    sqlite: () => statement.all(...params(counters.sqlite++)),
    pglite: () => pglite.query(pgliteSql, params(counters.pglite++)),
  };
  assertQueryEquivalent(
    { name: read.name, sql: read.sql, ...(read.ordered === true ? { ordered: true } : {}) },
    await wideDb.query(read.sql, { memoize: false, params: params(0) as never }),
    statement.all(...params(0)),
  );
  const singleRuns = [
    await warmUp(runners.minnow),
    await warmUp(runners.sqlite),
    await warmUp(runners.pglite),
  ];
  const iterations = singleRuns.map((singleRun) => iterationsFor(singleRun));
  results.push({
    name: read.name,
    minnow: await timeRepeated(runners.minnow, iterations[0] ?? 1),
    engine: {
      sqlite: await timeRepeated(runners.sqlite, iterations[1] ?? 1),
      pglite: await timeRepeated(runners.pglite, iterations[2] ?? 1),
    },
  });
}

/**
 * The settled shapes: the same read shapes over the history that was written to a thousand
 * times and then maintained, plus the settle itself, once.
 */
results.push({
  name: "settle-after-updates",
  minnow: onceOnly(settleMs.minnow),
  engine: { sqlite: onceOnly(settleMs.sqlite), pglite: onceOnly(settleMs.pglite) },
});
for (const query of SETTLED_QUERIES) {
  const statement = sqlite.prepare(query.sql);
  const sqliteParams = (query.params ?? []) as Array<number | string>;
  const runners = {
    minnow: minnowRunner(settled, query),
    sqlite: () => statement.all(...sqliteParams),
    pglite: pgliteRunner(query),
  };
  assertQueryEquivalent(query, await runners.minnow(), runners.sqlite());
  const singleRuns = [
    await warmUp(runners.minnow),
    await warmUp(runners.sqlite),
    await warmUp(runners.pglite),
  ];
  const iterations = singleRuns.map((singleRun) => iterationsFor(singleRun));
  results.push({
    name: query.name,
    minnow: await timeRepeated(runners.minnow, iterations[0] ?? 1),
    engine: {
      sqlite: await timeRepeated(runners.sqlite, iterations[1] ?? 1),
      pglite: await timeRepeated(runners.pglite, iterations[2] ?? 1),
    },
  });
}

/**
 * Bulk delete, measured once rather than repeated: a row can only be deleted the first time, so
 * there is no way to run this shape twice on the same data and have it mean the same thing. It
 * runs last, after every other measurement has taken its samples from the full table.
 */
{
  const first = MUTATION_KEYS + 1;
  const last = MUTATION_KEYS + 50_000;
  const deleteMs = { minnow: 0, sqlite: 0, pglite: 0 };
  let started = performance.now();
  await minnow.execute("DELETE FROM data_mut WHERE id BETWEEN ? AND ?", [first, last]);
  deleteMs.minnow = performance.now() - started;

  started = performance.now();
  sqlite.prepare("DELETE FROM data_mut WHERE id BETWEEN ? AND ?").run(first, last);
  deleteMs.sqlite = performance.now() - started;

  started = performance.now();
  await pglite.query("DELETE FROM data_mut WHERE id BETWEEN $1 AND $2", [first, last]);
  deleteMs.pglite = performance.now() - started;

  assertQueryEquivalent(
    MUTATION_CHECK,
    await minnow.query(MUTATION_CHECK.sql, { memoize: false }),
    sqlite.prepare(MUTATION_CHECK.sql).all(),
  );

  results.push({
    name: "bulk-delete",
    minnow: onceOnly(deleteMs.minnow),
    engine: { sqlite: onceOnly(deleteMs.sqlite), pglite: onceOnly(deleteMs.pglite) },
  });
}

sqlite.close();
await pglite.close();
await kysely.destroy();
await wideDb.close();

console.log(`\nSQL performance gate — ${String(ROWS)} rows, median of ${String(RUNS)} runs`);
console.log("query                minnow(ms)      sqlite(ms)            pglite(ms)");
const versus = (minnowMs: number, engineMs: number): string => {
  const ratio = minnowMs / engineMs;
  return ratio <= 1 ? `${(1 / ratio).toFixed(1)}x faster` : `${ratio.toFixed(1)}x slower`;
};
const formatRatio = (ratio: number): string => String(Number(ratio.toPrecision(3)));
const failures: string[] = [];
const newThresholds: PerformanceThresholds = {};
for (const result of results) {
  const minnowMs = result.minnow.median;
  const line: string[] = [result.name.padEnd(20), minnowMs.toFixed(2).padStart(11)];
  const shapeThresholds: Partial<Record<PerformanceEngine, number>> = {};
  newThresholds[result.name] = shapeThresholds;
  for (const engine of ENGINES) {
    const engineMs = result.engine[engine].median;
    // The table reports median against median -- the typical cost, which is what a reader wants.
    // The decision uses the lower edge of the full sampled ratio range, so a median moving inside
    // ordinary timing spread is not mislabeled as a regression.
    const ratios = performanceRatioRange(result.minnow, result.engine[engine]);
    // Significant digits rather than fixed decimals: a memo hit against a re-executing engine
    // is a ratio of 0.00015, which two decimals would round to a threshold of zero that nothing
    // can satisfy.
    shapeThresholds[engine] = Number(
      thresholdFor(result.minnow, result.engine[engine]).toPrecision(3),
    );
    const threshold = update ? undefined : baseline?.[result.name]?.[engine];
    const regression =
      threshold !== undefined &&
      hasPerformanceRegression(result.minnow, result.engine[engine], threshold);
    const flag = regression ? "!" : " ";
    line.push(
      `${engineMs.toFixed(2).padStart(10)} ${versus(minnowMs, engineMs).padStart(11)}${flag}`,
    );
    if (threshold !== undefined && regression) {
      failures.push(
        `${result.name} vs ${engine}: ratio ${formatRatio(ratios.typical)} ` +
          `(sampled lower bound ${formatRatio(ratios.lower)}) exceeds threshold ${String(threshold)} ` +
          `(spread-calibrated threshold from this run: ${String(newThresholds[result.name]?.[engine])})`,
      );
    }
  }
  console.log(line.join(""));
}

if (update) {
  writeFileSync(
    BASELINE_PATH,
    `${JSON.stringify(
      updatedPerformanceBaseline(baselineFile, ROWS, profile, newThresholds),
      null,
      2,
    )}\n`,
  );
  console.log(`\nBaseline profile ${profile} updated.`);
}
if (failures.length > 0) {
  console.error(`\n${String(failures.length)} performance regression(s):`);
  for (const failure of failures) console.error(`  ${failure}`);
  process.exit(1);
}
console.log(
  mode === "comparison"
    ? "\nMatched-index comparison verified. Historical regression thresholds use a different schema and do not apply."
    : "\nNo performance regressions. Historical ordinary-key comparator tables are unindexed; use npm run benchmark:compare for competitive results.",
);
