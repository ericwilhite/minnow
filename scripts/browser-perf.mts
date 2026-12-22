/**
 * The browser performance lane: Minnow against DuckDB-Wasm and SQLite-Wasm in real Chromium, on a
 * persistent profile on a real disk, judged as ratios against the checked-in baseline.
 *
 *   npm run benchmark:browser                                 # point suite + W1M, W500, S1
 *   npm run benchmark:browser -- --suite=point
 *   npm run benchmark:browser -- --suite=analytics --scale=large        # W5M and S5
 *   npm run benchmark:browser -- --suite=analytics --scale=W1M --only=scan_proj3_agg,agg_numeric_sum
 *   npm run benchmark:browser -- --update                     # recalibrate this profile
 *
 * Options:
 *   --suite=point|analytics|all     default all
 *   --minnow=legacy|next-opfs|next-idb
 *                                   which Minnow: the published 0.x (default), or the 1.0
 *                                   rebuild on OPFS or IndexedDB; each has its own profile
 *   --scale=default|large|all|<ids> analytics datasets; default W1M,W500,S1; large W5M,S5
 *   --only=<cells>                  comma-separated cell ids, query ids, or point cell names
 *   --with-sqlite                   add SQLite-Wasm to legacy analytics (W1M, S1, W50K, S01)
 *   --with-competitors              add SQLite-Wasm and PGlite to rebuild analytics (W50K, S01);
 *                                   timed and answer-checked, excluded from baseline verdicts
 *   --warm=<n>                      warm runs per cell (default and minimum 5)
 *   --timeout-ms=<ms>               per-run deadline in the page (default 120000)
 *   --reload                        ignore cached databases and load again
 *   --update [--provisional|--final] write this profile's calibration to the baseline
 *   --measure-margin                check next/ before calibration, without thresholds or writes
 *   --limits                        judge next/ by the recorded cold and warm time limits instead
 *                                   of ratios; the limits are set for the hosted runners
 *   --out=<dir>                     where to write cells.jsonl and summary.txt
 *   --no-confirm                    do not re-run flagged cells
 *
 * Validity rules (each one was a real mistake once) are enforced, not documented only:
 * persistent context on a disk-backed profile, one fixed origin, DuckDB-Wasm pinned to 1.32.0
 * (EH single-thread bundle, `opfs://`), named durability with SQLite pragmas read back, result
 * answers checked across engines, and a reopen check after every failed Minnow cell.
 */
import {
  appendFileSync,
  existsSync,
  mkdirSync,
  readFileSync,
  statfsSync,
  writeFileSync,
} from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  NEXT_MEMORY_LIMIT_BYTES,
  SQLITE_ANALYTICS_DATASETS,
  analyticsCells,
  analyticsDataset,
  type AnalyticsDataset,
  type EngineId,
  type PointCellName,
} from "./browser-perf/catalogue.ts";
import legacySpillAnswers from "./browser-perf/legacy-spill-answers.json" with { type: "json" };
import {
  browserPerfProfile,
  calibrate,
  confirmedFlags,
  evaluate,
  parseBrowserPerfBaseline,
  targetProgress,
  updatedBaseline,
  type BrowserPerfBaseline,
  type CellBaseline,
  type CellObservation,
  type EngineOutcome,
  type Verdict,
} from "./lib/browser-perf-baseline.mts";
import {
  browserWorkload,
  calibrationProvenance,
  requireMeasuredCalibration,
} from "./lib/browser-perf-workload.mts";
import { evaluateLimit, isPending } from "./lib/browser-perf-limits.mts";
import { LANE_DIR_ENV, PROC_AVAILABLE, laneDirectory } from "./lib/browser-perf-host.mts";
import { compareLegacyResults, type ResultCheck } from "./lib/browser-perf-comparison.mts";
import { laneOptions } from "./lib/browser-perf-options.mts";
import {
  knownReferenceFailures,
  UnexpectedReferencePass,
} from "./lib/browser-perf-reference-check.mts";
import { formatMs, formatRatio, renderTable } from "./lib/browser-perf-results.mts";
import {
  DEFAULT_PORT,
  LaneBrowser,
  PORT_ENV,
  packageVersion,
} from "./lib/browser-perf-session.mts";
import {
  POINT_REFERENCE_CELL,
  runAnalytics,
  runPoint,
  type CellRecord,
  type LaneContext,
  type LaneRecord,
  type LoadRecord,
} from "./lib/browser-perf-suites.mts";

/** `MINNOW_BROWSER_PERF_BASELINE` points the lane at another file, for trying the lane itself. */
const BASELINE_PATH =
  process.env.MINNOW_BROWSER_PERF_BASELINE ??
  new URL("../packages/core/browser-perf-baseline.json", import.meta.url);
// ------------------------------------------------------------------------------------------------
// Arguments

const {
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
} = laneOptions(process.argv.slice(2));
const measureMargin = flag("measure-margin");
const useLimits = flag("limits");
/** The ratio baseline judges this run; the two flags above replace it for the 1.0 lanes. */
const useRatios = !measureMargin && !useLimits;

const checkedSamples = (record: CellRecord): boolean =>
  record.referenceDigests?.length === warm + 1 &&
  record.referenceDigests.every((hash) => /^[0-9a-f]{64}$/.test(hash));

const spillAnswers = new Map(Object.entries(legacySpillAnswers));
// Full first lines from DuckDB v1.4.3 StandardBufferManager::EvictBlocksOrThrow.
// The separate max_temp_directory_size error also reports an OOM with a usage denominator.
const memorySize = String.raw`\d+(?:\.\d+)? (?:bytes?|[KMGTP]iB)`;
const bufferRefusal = new RegExp(
  `^Out of Memory Error: (?:(?:could not allocate block|failed to (?:allocate data|reserve memory data|pin block)) of size ${memorySize}|failed to resize block from ${memorySize} to ${memorySize}) \\(${memorySize}/(${memorySize}) used\\)$`,
);

const analyticsEngines = (dataset: AnalyticsDataset): EngineId[] =>
  flag("with-competitors") && COMPETITOR_DATASETS.includes(dataset.id)
    ? ["minnow", "duckdb", "sqlite", "pglite"]
    : flag("with-sqlite") && SQLITE_ANALYTICS_DATASETS.includes(dataset.id)
      ? ["minnow", "duckdb", "sqlite"]
      : ["minnow", "duckdb"];
/** The scales with a PostgreSQL reference, so every competitor's answer can be checked. */
const COMPETITOR_DATASETS: readonly string[] = ["W50K", "S01"];
const POINT_ENGINES: EngineId[] = ["minnow", "sqlite"];

// ------------------------------------------------------------------------------------------------
// Setup

const lane = laneDirectory();
const run = new Date().toISOString().replace(/[:.]/g, "-");
const outDirectory = path.resolve(option("out") ?? path.join(lane, "results", run));
mkdirSync(outDirectory, { recursive: true });
const jsonl = path.join(outDirectory, "cells.jsonl");
const summaryFile = path.join(outDirectory, "summary.txt");
const port = Number(process.env[PORT_ENV] ?? DEFAULT_PORT);
const logFile = path.join(outDirectory, "lane.log");
const log = (line: string): void => {
  console.log(line);
  appendFileSync(logFile, `${line}\n`);
};
const emit = (record: LaneRecord | Record<string, unknown>): void => {
  appendFileSync(jsonl, `${JSON.stringify(record)}\n`);
};

const baseline: BrowserPerfBaseline | undefined = existsSync(BASELINE_PATH)
  ? parseBrowserPerfBaseline(JSON.parse(readFileSync(BASELINE_PATH, "utf8")))
  : undefined;

const limits = useLimits ? baseline?.limits[minnowVariant] : undefined;

const versions: Record<EngineId, string> = {
  // A next/ variant's version is its owner-worker bundle's hash, set once the page is built.
  minnow: minnowVariant === "legacy" ? packageVersion("@minnowdb/core") : minnowVariant,
  duckdb: packageVersion("@duckdb/duckdb-wasm"),
  sqlite: packageVersion("@sqlite.org/sqlite-wasm"),
  pglite: packageVersion("@electric-sql/pglite"),
};
if (versions.duckdb !== "1.32.0") {
  throw new Error(
    `DuckDB-Wasm must be 1.32.0 (1.33.x dev keeps opfs:// databases in memory); installed ${versions.duckdb}`,
  );
}

const NEXT_PROFILE_NOTE = `next/ through its cutover worker entry. Cells without a cap use an owner governor limit of ${String(NEXT_MEMORY_LIMIT_BYTES / 2 ** 20)} MiB, PROVISIONAL until next/ has a reviewed default; recalibrate when it does. This is not a whole-owner or renderer memory limit.`;

function minnowLabel(): string {
  if (minnowVariant === "legacy")
    return `Minnow ${versions.minnow} (default options unless a cell names a cap)`;
  return `Minnow next/ ${versions.minnow} (owner governor limit ${String(NEXT_MEMORY_LIMIT_BYTES / 2 ** 20)} MiB, PROVISIONAL, unless a cell names a cap)`;
}

async function withBrowser<T>(body: (browser: LaneBrowser) => Promise<T>): Promise<T> {
  const browser = new LaneBrowser({ laneDirectory: lane, port, log, minnowVariant });
  try {
    await browser.start();
    if (minnowVariant !== "legacy")
      versions.minnow = `${minnowVariant} ${browser.bundleHash("next-worker.js").slice(0, 16)}`;
    return await body(browser);
  } finally {
    await browser.stop();
  }
}

function context(
  browser: LaneBrowser,
  attempt: "initial" | "confirm",
  sink: LaneContext["emit"],
): LaneContext {
  return {
    browser,
    run,
    attempt,
    warm,
    timeoutMs,
    reload: flag("reload") && attempt === "initial",
    cacheFile: path.join(lane, "datasets.json"),
    versions,
    log,
    emit: sink,
  };
}

async function runSuites(
  browser: LaneBrowser,
  attempt: "initial" | "confirm",
  sink: LaneContext["emit"],
  cells?: ReadonlySet<string>,
): Promise<CellRecord[]> {
  const ctx = context(browser, attempt, sink);
  const records: CellRecord[] = [];
  const pick = (id: string): boolean => cells === undefined || cells.has(id);
  if (pointSelected && (cells === undefined || [...cells].some((c) => c.startsWith("point/")))) {
    // Point cells depend on each other's database, so a confirmation re-runs the selected ones.
    records.push(
      ...(await runPoint(
        ctx,
        POINT_ENGINES,
        (cell) => includePoint(cell) && pick(`point/${cell}`),
      )),
    );
  }
  if (datasets.length > 0) {
    records.push(
      ...(await runAnalytics(ctx, {
        datasets,
        engines: analyticsEngines,
        include: (cell) => includeAnalytics(cell) && pick(cell.id),
      })),
    );
  }
  return records;
}

// ------------------------------------------------------------------------------------------------
// Judging

function findRecord(
  records: readonly CellRecord[],
  cell: string,
  engine: EngineId,
): CellRecord | undefined {
  for (let i = records.length - 1; i >= 0; i--) {
    const record = records[i];
    if (record?.cell === cell && record.engine === engine) return record;
  }
  return undefined;
}

const outcome = (record: CellRecord | undefined): EngineOutcome | undefined =>
  record === undefined
    ? undefined
    : {
        ok: record.ok,
        ...(record.failure === undefined
          ? {}
          : { failure: record.failure.class, failureStage: record.failure.stage }),
        ...(record.timing === undefined ? {} : { timing: record.timing }),
        ...(record.onceOnly === true ? { onceOnly: true } : {}),
      };

interface Judged {
  readonly observation: CellObservation;
  readonly minnow: CellRecord;
  readonly reference: CellRecord | undefined;
  readonly others: CellRecord[];
  readonly verdicts: Verdict[];
}

function referenceFor(cellId: string): { engine: EngineId; cell: string } {
  if (cellId.startsWith("point/")) {
    const name = cellId.slice("point/".length) as PointCellName;
    return { engine: "sqlite", cell: `point/${POINT_REFERENCE_CELL[name] ?? name}` };
  }
  return { engine: "duckdb", cell: cellId };
}

function analyticsCellFor(cellId: string) {
  if (cellId.startsWith("point/")) return undefined;
  const dataset = analyticsDataset(cellId.split("/")[0] ?? "");
  return analyticsCells(dataset).find((c) => c.id === cellId);
}

function judge(
  records: readonly CellRecord[],
  profile: string,
  cells: Iterable<string> = selected,
): Judged[] {
  const judged: Judged[] = [];
  for (const cell of cells) {
    const minnow = findRecord(records, cell, "minnow");
    if (
      minnow === undefined ||
      records.filter((r) => r.cell === cell && r.engine === "minnow").length !== 1
    )
      throw new Error(`${cell}: missing or ambiguous Minnow measurement`);
    const ref = referenceFor(cell);
    const reference = findRecord(records, ref.cell, ref.engine);
    const others = records.filter(
      (r) => r.cell === cell && r.engine !== "minnow" && r !== reference,
    );
    // The rebuild comparison arms fail only their own cells; the 0.x SQLite arm stays fatal.
    const comparisonArm = (record: CellRecord) =>
      minnowVariant !== "legacy" && (record.engine === "sqlite" || record.engine === "pglite");
    if (others.some((record) => !comparisonArm(record) && record.failure?.stage === "transport"))
      throw new Error(`${cell}: an optional engine lost its page or worker`);
    const analytics = analyticsCellFor(cell);
    let check: ResultCheck | undefined;
    if (reference?.failure?.class === "wrong-result") check = "mismatch";
    else if (analytics !== undefined && minnow.ok && reference?.ok === true) {
      if (minnowVariant === "legacy") {
        check = compareLegacyResults(reference, minnow, analytics.query.ordered === true);
      } else {
        check = [minnow, reference].every(checkedSamples) ? "match" : "mismatch-unverifiable";
      }
    }
    const minnowOutcome = outcome(minnow) ?? { ok: false };
    const referenceOutcome = outcome(reference);
    const cap = reference?.config?.memoryLimitBytes;
    const capDisplay = reference?.config?.memory_limit;
    const refusal = reference?.failure;
    const budget = analytics?.budget?.bytes;
    const exceededCap =
      ref.engine === "duckdb" &&
      (minnowVariant === "legacy" || !useRatios) &&
      budget !== undefined &&
      typeof cap === "number" &&
      cap === (minnowVariant === "legacy" ? (budget / 2 ** 20) * 1_000_000 : budget) &&
      capDisplay === `${(cap / 2 ** 20).toFixed(1)} MiB` &&
      refusal?.class === "out-of-memory" &&
      (refusal.stage === "cold" || refusal.stage === "warm") &&
      bufferRefusal.exec(refusal.message.split(/\r?\n/, 1)[0] ?? "")?.[1] === capDisplay;
    const workload = browserWorkload(cell, minnowVariant);
    const failure = minnow.failure;
    const observedCapFailure =
      exceededCap &&
      minnowVariant === "legacy" &&
      minnow.reopen?.ok === true &&
      (failure?.stage === "cold" || failure?.stage === "warm") &&
      ((failure.class === "spill-limit" && failure.name === "StorageResourceLimitError") ||
        (failure.class === "budget" && failure.name === "QueryMemoryBudgetError") ||
        failure.pageDeadline === true);
    if (exceededCap && (minnow.ok || minnow.hash !== undefined)) {
      if (minnowVariant !== "legacy") {
        if (checkedSamples(minnow)) check = "match";
      } else if (refusal.stage === "warm" && reference !== undefined) {
        check = compareLegacyResults(reference, minnow, analytics?.query.ordered === true);
      } else {
        const expected = spillAnswers.get(workload);
        check =
          expected === undefined
            ? "mismatch-unverifiable"
            : minnow.hash === expected.hash &&
                minnow.rows === expected.rows &&
                minnow.columns === expected.columns
              ? "match"
              : "mismatch";
      }
    }
    const observation: CellObservation = {
      cell,
      workload,
      reference: ref.engine,
      ...(analytics !== undefined && minnowVariant !== "legacy" ? { requireAnswer: true } : {}),
      minnow: {
        ...minnowOutcome,
        ...(minnow.reopen?.ok === false ? { reopenFailed: true } : {}),
        ...(check === undefined ? {} : { check }),
        ...(observedCapFailure && { observedCapFailure }),
      },
      ...(referenceOutcome === undefined ? {} : { referenceOutcome }),
      ...(exceededCap && { referenceExceededCapBytes: cap }),
    };
    let verdicts = update
      ? []
      : evaluate(
          observation,
          useRatios ? baseline?.profiles[profile]?.cells[cell] : undefined,
        ).filter((verdict) => useRatios || verdict.kind !== "uncalibrated");
    if (useLimits && minnow.ok && !verdicts.some((verdict) => verdict.fatal))
      verdicts.push(...evaluateLimit(observation, minnow.coldMs, limits?.cells[cell]));
    const known =
      !update && minnowVariant !== "legacy" ? knownReferenceFailures.get(cell) : undefined;
    if (known !== undefined && reference?.ok === true && checkedSamples(reference)) {
      if (minnow.reopen?.ok === true && minnow.failure?.knownIssue === known.issue) {
        verdicts = [
          {
            cell,
            kind: "expected-failure",
            fatal: false,
            confirmable: false,
            message: `reproduced the strict PostgreSQL type mismatch in #${known.issue}`,
          },
        ];
      } else if (minnow.failure?.name === UnexpectedReferencePass.name) {
        verdicts.push({
          cell,
          kind: "unexpected-pass",
          fatal: true,
          confirmable: false,
          message: minnow.failure.message,
        });
      }
    }
    judged.push({ observation, minnow, reference, others, verdicts });
  }
  return judged;
}

// ------------------------------------------------------------------------------------------------
// Reporting

const limitSummary = (cell: string): string => {
  const limit = limits?.cells[cell];
  if (limit === undefined) return "—";
  return isPending(limit) ? "pending" : `${formatMs(limit.warmMs)} · ${formatMs(limit.coldMs)}`;
};

const cellSummary = (record: CellRecord | undefined): string => {
  if (record === undefined) return "—";
  if (!record.ok) return `FAIL ${String(record.failure?.class)}`;
  const t = record.timing;
  const cold = record.coldMs === undefined ? "" : ` · ${formatMs(record.coldMs)}`;
  const rss = record.peakRssMB === null ? "" : ` · ${String(record.peakRssMB)}MB`;
  return `${formatMs(t?.median)} / ${formatMs(t?.p95)}${cold}${rss}`;
};

function summaryTables(
  judged: readonly Judged[],
  loads: readonly LoadRecord[],
  profile: string,
): string {
  const lines: string[] = [];
  const groups = new Map<string, Judged[]>();
  for (const j of judged) {
    const group = j.minnow.cell.split("/")[0] ?? "";
    groups.set(group, [...(groups.get(group) ?? []), j]);
  }
  const header = [
    "cell",
    "minnow med / p95 · cold · peak",
    "cpu/run",
    "reference",
    "ratio",
    useLimits ? "limits" : "thr",
    "result",
    "verdict",
    "target",
  ];
  for (const [group, entries] of groups) {
    const reference = entries[0]?.observation.reference ?? "";
    lines.push(
      `\n${group === "point" ? "Point suite (unit: ms per operation)" : `${group} (unit: ms per query)`} — reference ${reference}, profile ${profile}`,
    );
    const rows = entries.map((j) => {
      const recorded = useRatios ? baseline?.profiles[profile]?.cells[j.minnow.cell] : undefined;
      // Calibration may measure changed SQL; never display its obsolete threshold beside it.
      const base = recorded?.workload === j.observation.workload ? recorded : undefined;
      const ratio =
        j.minnow.ok &&
        j.reference?.ok === true &&
        j.minnow.timing !== undefined &&
        j.reference.timing !== undefined
          ? j.minnow.timing.median / j.reference.timing.median
          : undefined;
      const target = measureMargin ? undefined : baseline?.targets[j.minnow.cell];
      const versusRecord =
        target?.versus === undefined
          ? undefined
          : findRecord(
              judged.map((x) => x.minnow),
              target.versus,
              "minnow",
            );
      const verdict =
        j.verdicts
          .filter((v) => v.kind !== "ok")
          .map((v) => v.kind)
          .join(",") || (update ? "calibrating" : measureMargin ? "margin only" : "ok");
      const reopen =
        j.minnow.reopen === undefined
          ? ""
          : j.minnow.reopen.ok
            ? " (reopen ok)"
            : " (REOPEN FAILED)";
      return [
        (j.minnow.cell.split("/")[1] ?? j.minnow.cell) + reopen,
        cellSummary(j.minnow),
        j.minnow.cpuMs === null ? "n/a" : formatMs(j.minnow.cpuMs),
        cellSummary(j.reference),
        formatRatio(ratio),
        useLimits
          ? limitSummary(j.minnow.cell)
          : base?.threshold === undefined
            ? base?.status === "fails"
              ? `fails:${String(base.failure)}`
              : "—"
            : String(base.threshold),
        j.observation.minnow.check ??
          (!j.minnow.ok
            ? "—"
            : j.minnow.suite === "point"
              ? "counted"
              : j.reference?.ok === true
                ? "unchecked"
                : "—"),
        verdict,
        targetProgress(
          target,
          outcome(j.minnow) ?? { ok: false },
          outcome(j.reference),
          outcome(versusRecord),
        ),
      ];
    });
    lines.push(renderTable(header, rows));
    for (const { minnow } of entries) {
      if (minnow.suite === "analytics" && minnow.note !== undefined)
        lines.push(`  ${minnow.cell}: ${minnow.note}`);
    }
    const extra = entries.flatMap((j) => j.others);
    if (extra.length > 0) {
      lines.push(
        `  also measured: ${extra.map((r) => `${r.engine} ${r.cell.split("/")[1] ?? ""} ${cellSummary(r)}`).join("; ")}`,
      );
    }
  }
  if (loads.length > 0) {
    lines.push("\nLoads");
    lines.push(
      renderTable(
        [
          "dataset",
          "engine",
          "status",
          "total",
          "engine time",
          "stored MB",
          "peak MB",
          "settled after",
          "reopen",
          "durability",
        ],
        loads.map((l) => [
          l.dataset,
          l.engine,
          l.cached ? "cached" : l.ok ? "loaded" : `FAIL ${String(l.failure?.class)}`,
          formatMs(l.load?.totalMs),
          formatMs(l.load?.engineMs),
          l.storedBytes === undefined ? "—" : String(Math.round(l.storedBytes / 1048576)),
          l.peakRssMB === undefined || l.peakRssMB === null ? "—" : String(l.peakRssMB),
          l.idleAfterLoadMs === undefined || l.idleAfterLoadMs === null
            ? "—"
            : l.idleAfterLoadMs < 0
              ? "never"
              : `${(l.idleAfterLoadMs / 1000).toFixed(1)} s`,
          l.reopen === undefined ? "—" : l.reopen.ok ? `${String(l.reopen.openMs)} ms` : "FAILED",
          l.durability,
        ]),
      ),
    );
  }
  return lines.join("\n");
}

// ------------------------------------------------------------------------------------------------
// Main

async function main(): Promise<number> {
  log(`Browser performance lane → ${outDirectory}`);
  log(
    `lane directory ${lane} (${LANE_DIR_ENV}), origin http://127.0.0.1:${String(port)} (${PORT_ENV})`,
  );
  if (!PROC_AVAILABLE)
    log("/proc is unavailable on this host: peak RSS and CPU time are reported as unavailable");
  const loads: LoadRecord[] = [];
  const captured: CellRecord[] = [];
  const capture = (record: LaneRecord | Record<string, unknown>): void => {
    emit(record);
    if ((record as LaneRecord).type === "load") loads.push(record as LoadRecord);
  };
  let profile = "";
  if (update) for (const cell of selected) calibrationProvenance(cell, process.env);
  const started = Date.now();
  const first = await withBrowser(async (browser) => {
    profile = `${browserPerfProfile(browser.browserVersion)}${minnowVariant === "legacy" ? "" : `-${minnowVariant}`}`;
    emit({
      type: "run",
      run,
      profile,
      mode: update
        ? "calibration"
        : measureMargin
          ? "margin only"
          : useLimits
            ? "time limits"
            : "regression",
      browser: browser.browserVersion,
      versions,
      suite,
      datasets: datasets.map((d) => d.id),
      only,
      workloads: Object.fromEntries(
        selected.map((cell) => [cell, browserWorkload(cell, minnowVariant)]),
      ),
      warm,
      timeoutMs,
      host: {
        platform: process.platform,
        arch: process.arch,
        cpus: os.cpus().length,
        memoryGiB: Math.round(os.totalmem() / 2 ** 30),
        filesystem: browser.disk.filesystem,
        loadAverage: os.loadavg(),
      },
      at: new Date().toISOString(),
    });
    log(
      `profile ${profile} · Chromium ${browser.browserVersion} · Minnow ${versions.minnow} · DuckDB-Wasm ${versions.duckdb} · SQLite-Wasm ${versions.sqlite}`,
    );
    if (!update && useRatios && baseline?.profiles[profile] === undefined) {
      throw new Error(
        `No browser baseline for ${profile}; run npm run benchmark:browser -- --update on that runtime`,
      );
    }
    if (!update && useRatios) {
      for (const cell of selected) {
        const entry = baseline?.profiles[profile]?.cells[cell];
        if (entry !== undefined && entry.workload !== browserWorkload(cell, minnowVariant))
          throw new Error(`${cell}: changed workload — recalibrate`);
      }
    }
    return runSuites(browser, "initial", capture);
  });
  captured.push(...first);
  const firstMinutes = (Date.now() - started) / 60_000;
  const judged = judge(captured, profile);
  let verdicts = judged.flatMap((j) => j.verdicts);

  let confirmed: Verdict[] = verdicts.filter((v) => v.confirmable);
  const flagged = new Set(confirmed.map((v) => v.cell));
  if (!update && flagged.size > 0 && !flag("no-confirm")) {
    log(
      `\nConfirming ${String(flagged.size)} flagged cell(s) in a fresh browser: ${[...flagged].join(", ")}`,
    );
    const second = await withBrowser((browser) => runSuites(browser, "confirm", emit, flagged));
    const secondJudged = judge(second, profile, flagged);
    confirmed = confirmedFlags(
      verdicts,
      secondJudged.flatMap((j) => j.verdicts),
    );
    const cleared = [...flagged].filter((cell) => !confirmed.some((v) => v.cell === cell));
    if (cleared.length > 0) log(`Did not repeat (treated as noise): ${cleared.join(", ")}`);
    // Fatal findings from the re-run count too: a reopen failure is never noise.
    verdicts = [...verdicts, ...secondJudged.flatMap((j) => j.verdicts).filter((v) => v.fatal)];
  }

  const summary = [
    `Browser performance lane — ${profile} — run ${run} — ${firstMinutes.toFixed(1)} min`,
    ...(measureMargin
      ? [
          "Margin only: not a Gate A–D measurement. No baseline or target verdicts; correctness and reopen checks still apply.",
        ]
      : []),
    ...(useLimits
      ? [
          `Time limits: warm median · cold run, recorded ${limits?.recorded ?? "never"}. Ratios are shown and not judged; correctness and reopen checks still apply.`,
        ]
      : []),
    `${minnowLabel()}, DuckDB-Wasm ${versions.duckdb} EH 1-thread, SQLite-Wasm ${versions.sqlite} SAH pool.`,
    `Columns: warm median / p95 · cold · peak renderer RSS. Ratio = Minnow ÷ reference warm medians (lower is better).`,
    summaryTables(judged, loads, profile),
    ...judged.flatMap(({ minnow, verdicts }) => {
      const message =
        minnow.failure?.knownIssue === undefined
          ? verdicts.find((v) => v.kind === "unexpected-pass")?.message
          : minnow.failure.message;
      return message === undefined ? [] : [`${minnow.cell}: ${message}`];
    }),
  ].join("\n");
  writeFileSync(summaryFile, `${summary}\n`);
  log(`\n${summary}`);

  if (update) {
    const calibrated: Record<string, CellBaseline> = {};
    const invalid = judged.flatMap((j) =>
      evaluate(j.observation, undefined).filter((verdict) => verdict.kind !== "uncalibrated"),
    );
    for (const verdict of invalid) log(`  ${verdict.cell}: ${verdict.kind} — ${verdict.message}`);
    if (invalid.length > 0) {
      log(`\n${String(invalid.length)} finding(s) above must be fixed, not calibrated.`);
      return 1;
    }
    for (const j of judged) {
      requireMeasuredCalibration(j.observation, minnowVariant);
      const calibration = calibrationProvenance(j.observation.cell, process.env);
      calibrated[j.observation.cell] = {
        ...calibrate(j.observation),
        ...(calibration === undefined ? {} : { calibration }),
      };
    }
    const previous = baseline?.profiles[profile];
    const provisional = flag("final")
      ? false
      : flag("provisional")
        ? true
        : (previous?.provisional ?? true);
    const host = `${String(os.cpus().length)} threads, ${String(Math.round(os.totalmem() / 2 ** 30))} GiB`;
    const note = previous?.note ?? (minnowVariant === "legacy" ? undefined : NEXT_PROFILE_NOTE);
    writeFileSync(
      BASELINE_PATH,
      `${JSON.stringify(updatedBaseline(baseline, profile, calibrated, { provisional, recorded: `${new Date().toISOString().slice(0, 10)} on ${host}`, ...(note === undefined ? {} : { note }) }), null, 2)}\n`,
    );
    log(
      `\nBaseline profile ${profile} updated for ${String(Object.keys(calibrated).length)} cell(s)${provisional ? " (provisional)" : ""}.`,
    );
    return 0;
  }

  const fatal = verdicts.filter((v) => v.fatal);
  const informational = verdicts.filter((v) => !v.fatal && !v.confirmable && v.kind !== "ok");
  if (informational.length > 0) {
    log("\nNotes:");
    for (const v of informational) log(`  ${v.cell}: ${v.kind} — ${v.message}`);
  }
  const failures = [...fatal, ...confirmed];
  if (failures.length > 0) {
    log(`\n${String(failures.length)} browser performance failure(s):`);
    for (const v of failures) log(`  ${v.cell}: ${v.kind} — ${v.message}`);
    return 1;
  }
  log(
    measureMargin
      ? "\nMargin measurement completed; no baseline written."
      : "\nNo browser performance regressions.",
  );
  return 0;
}

// Record the lowest available disk space during hosted loads, spills, and verification, not just
// at exit (temp files may already be gone). This runs in the driver, outside the renderer.
const hostedStart = performance.now();
let lowestFreeBytes: number | undefined;
const sampleDisk = (): void => {
  if (!existsSync(lane)) return;
  const { bsize, bavail } = statfsSync(lane);
  const bytes = bsize * bavail;
  lowestFreeBytes = Math.min(lowestFreeBytes ?? bytes, bytes);
};
const diskSampler =
  process.env.GITHUB_ACTIONS === "true" ? setInterval(sampleDisk, 5_000) : undefined;
try {
  process.exitCode = await main();
} finally {
  if (diskSampler !== undefined) {
    clearInterval(diskSampler);
    sampleDisk();
    const margin = {
      elapsedMs: Math.round(performance.now() - hostedStart),
      lowestFreeBytes: lowestFreeBytes ?? null,
    };
    log(`HOSTED_LANE_MARGIN ${JSON.stringify(margin)}`);
    writeFileSync(path.join(outDirectory, "hosted-margin.json"), `${JSON.stringify(margin)}\n`);
  }
}
