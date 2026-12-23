/**
 * The executor's per-row CPU costs, as the planner's cost model reads them. The executor owns the
 * values (exec/executor.ts `EXECUTOR_COSTS`, measured by its benches and versioned with its
 * kernels); the type lives in ir/ because lower/ may not import exec/. The owner hands the values
 * to `Lowerer.lower` (lower/lowerer.ts), which multiplies them with estimated cardinalities
 * (design-joins-agg-spill.md "Statistics and ordering"):
 *
 * ```text
 * cost = Σ decodedValues × decodePerValue + filteredRows × filterPerRow
 *      + buildRows × hashBuildPerRow + probeRows × hashProbePerRow
 *      + aggregatedRows × aggregatePerRow + sortedRows × log2(sortedRows) × sortPerRowLog
 *      + emittedValues × emitPerValue + spillBytes / spillBytesPerSecond × 1e9
 * ```
 *
 * Costs are nanoseconds, single thread, warm cache. Only their ratios matter to plan choice.
 */
export interface ExecutorCosts {
  readonly decodePerValue: number;
  readonly filterPerRow: number;
  readonly hashBuildPerRow: number;
  readonly hashProbePerRow: number;
  readonly aggregatePerRow: number;
  readonly sortPerRowLog: number;
  readonly emitPerValue: number;
  /** Bytes per second of the spill path, write plus read back. */
  readonly spillBytesPerSecond: number;
}

/** A lookup of this many keys or fewer is always tried. */
export const FEW_LOOKUP_KEYS = 16;
/** Rows a lookup finds before its execution and keeps for it: fewer than a batch (16 KiB). */
export const LOOKUP_BATCH_ROWS = 2047;

/**
 * Where a lookup of several keys (`IN (…)`, `= ANY(…)`) costs what a scan of the table does. The
 * planner decides by it when it knows the keys, and the executor when it has them.
 *
 * Measured on stored tables of 100,000 and 400,000 rows: a key that finds one row takes about 3 µs,
 * and each further row 2 µs, while a scan that tests one column takes 0.025 µs a row. Past a batch
 * of rows the keys are looked up again to read them, which costs about as much as the rows.
 */
export function lookupLimits(tableRows: number): {
  readonly keys: number;
  /** Rows the keys may find. They are counted while the keys are looked up, before one is read. */
  readonly rows: number;
} {
  const within = (few: number, batched: number) =>
    Math.floor(Math.min(tableRows / few, Math.max(LOOKUP_BATCH_ROWS, tableRows / batched)));
  return {
    keys: Math.max(FEW_LOOKUP_KEYS, within(150, 1800)),
    rows: Math.max(256, within(100, 200)),
  };
}
