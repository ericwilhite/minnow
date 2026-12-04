/**
 * Pure timing statistics, failure classes, and formatting for the browser performance lane.
 */
import type { PageFailure } from "../browser-perf/protocol.ts";

export interface TimingSummary {
  readonly median: number;
  /** Nearest-rank 95th percentile. */
  readonly p95: number;
  readonly best: number;
  readonly worst: number;
  readonly count: number;
}

export function summarize(samples: readonly number[]): TimingSummary {
  if (samples.length === 0) throw new Error("Cannot summarize zero samples");
  const sorted = [...samples].sort((a, b) => a - b);
  const n = sorted.length;
  const middle = Math.floor(n / 2);
  const at = (index: number): number => sorted[index] ?? Number.NaN;
  const median = n % 2 === 1 ? at(middle) : (at(middle - 1) + at(middle)) / 2;
  const p95 = at(Math.min(n - 1, Math.ceil(0.95 * n) - 1));
  return { median, p95, best: at(0), worst: at(n - 1), count: n };
}

/**
 * The failure classes the lane distinguishes. A cell's baseline records one of these when the
 * cell is known to fail, so a different failure, or a corruption, is noticed.
 */
export type FailureClass =
  | "timeout"
  | "tab-crash"
  | "budget"
  | "spill-limit"
  | "result-limit"
  | "out-of-memory"
  | "storage-corruption"
  | "unsupported"
  | "wrong-result"
  | "error";

const CLASS_RULES: ReadonlyArray<readonly [FailureClass, RegExp]> = [
  ["wrong-result", /^WrongResult:/],
  ["storage-corruption", /StorageCorruption|corrupt/i],
  ["spill-limit", /temp (page|run)|temp-page|temp-run|fixed safety limit/i],
  ["result-limit", /result frame row count/i],
  ["budget", /budget|accounted bytes|ExecutionMemory/i],
  [
    "out-of-memory",
    /out of memory|allocation failure|memory_limit|RangeError: Array buffer allocation/i,
  ],
  ["unsupported", /not supported|unsupported|Unsupported/],
];

export function classifyFailure(
  failure: PageFailure | { readonly crashed: true } | { readonly driverTimeout: true },
): FailureClass {
  if ("crashed" in failure) return "tab-crash";
  if ("driverTimeout" in failure) return "timeout";
  if (failure.timeout) return "timeout";
  const text = `${failure.name}: ${failure.message}`;
  for (const [failureClass, pattern] of CLASS_RULES) if (pattern.test(text)) return failureClass;
  return "error";
}

export function formatMs(ms: number | undefined | null): string {
  if (ms === undefined || ms === null || !Number.isFinite(ms)) return "—";
  if (ms >= 10_000) return `${(ms / 1000).toFixed(1)} s`;
  if (ms >= 1000) return `${(ms / 1000).toFixed(2)} s`;
  if (ms >= 100) return ms.toFixed(0);
  if (ms >= 10) return ms.toFixed(1);
  if (ms >= 1) return ms.toFixed(2);
  return ms.toPrecision(2);
}

export function formatRatio(ratio: number | undefined | null): string {
  if (ratio === undefined || ratio === null || !Number.isFinite(ratio)) return "—";
  return ratio >= 100
    ? `${ratio.toFixed(0)}×`
    : ratio >= 10
      ? `${ratio.toFixed(1)}×`
      : `${ratio.toPrecision(2)}×`;
}

/** Plain-text table with padded columns. */
export function renderTable(
  header: readonly string[],
  rows: ReadonlyArray<readonly string[]>,
): string {
  const widths = header.map((h, i) =>
    Math.max(h.length, ...rows.map((row) => (row[i] ?? "").length)),
  );
  const line = (cells: readonly string[]): string =>
    cells
      .map((cell, i) => cell.padEnd(widths[i] ?? 0))
      .join("  ")
      .trimEnd();
  return [line(header), widths.map((w) => "-".repeat(w)).join("  "), ...rows.map(line)].join("\n");
}
