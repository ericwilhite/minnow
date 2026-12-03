/**
 * Pure pieces of the browser performance lane: timing statistics, failure classes, and the
 * cross-engine result check. Kept free of Playwright and `/proc` so they are unit tested.
 */
import type { PageFailure } from "../browser-perf/protocol.ts";
import type { ValueKind } from "../browser-perf/page/canonical.ts";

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

export type ResultCheck =
  /** Identical canonical hashes. */
  | "match"
  /** Hashes differ, but every value agrees within 1e-9 relative / 1e-6 absolute, in order. */
  | "tolerance"
  /** Only rows with exactly equal ORDER BY keys were permuted. */
  | "ties"
  | "mismatch"
  /** Too many rows to keep for a tolerance check, and the hashes differ. */
  | "mismatch-unverifiable";

export interface ComparableResult {
  readonly hash?: string | undefined;
  readonly rows?: number | undefined;
  readonly columns?: number | undefined;
  readonly names?: readonly string[] | undefined;
  readonly kinds?: ReadonlyArray<ValueKind | null> | undefined;
  readonly dump?: ReadonlyArray<ReadonlyArray<number | string>> | undefined;
}

const RELATIVE = 1e-9;
const ABSOLUTE = 1e-6;

function valuesAgree(
  a: number | string | undefined,
  b: number | string | undefined,
  approximate: boolean,
): boolean {
  if (a === b) return true;
  if (approximate && typeof a === "number" && typeof b === "number") {
    const scale = Math.max(Math.abs(a), Math.abs(b));
    return Math.abs(a - b) <= Math.max(ABSOLUTE, RELATIVE * scale);
  }
  return false;
}

/** Compares a candidate engine's result with the reference engine's. */
export function compareResults(
  reference: ComparableResult,
  candidate: ComparableResult,
  ordered: boolean,
  approximate: readonly string[] = [],
  tieKey?: string,
): ResultCheck {
  if (
    reference.rows !== candidate.rows ||
    reference.columns !== candidate.columns ||
    JSON.stringify(reference.names) !== JSON.stringify(candidate.names)
  )
    return "mismatch";
  if (
    reference.kinds?.some((kind, c) => {
      const other = candidate.kinds?.[c];
      return kind !== null && other != null && kind !== other;
    })
  )
    return "mismatch";
  if (reference.hash !== undefined && reference.hash === candidate.hash) return "match";
  if (reference.dump === undefined || candidate.dump === undefined) return "mismatch-unverifiable";
  const a = reference.dump;
  const b = candidate.dump;
  if (a.length !== b.length) return "mismatch";
  const floats = (reference.names ?? []).map((name) => approximate.includes(name));
  const aligned = (left: typeof a, right: typeof a): boolean =>
    left.every((row, r) => {
      const other = right[r];
      return (
        other?.length === row.length &&
        row.every((value, c) => valuesAgree(value, other[c], floats[c] === true))
      );
    });
  const sorted = (rows: typeof a): typeof a => {
    const keyed = rows.map((row) => ({
      row,
      key: JSON.stringify(row.filter((_, c) => !floats[c])),
      full: JSON.stringify(row),
    }));
    keyed.sort((x, y) =>
      x.key < y.key ? -1 : x.key > y.key ? 1 : x.full < y.full ? -1 : x.full > y.full ? 1 : 0,
    );
    return keyed.map(({ row }) => row);
  };
  if (!ordered) return aligned(sorted(a), sorted(b)) ? "tolerance" : "mismatch";
  if (aligned(a, b)) return "tolerance";
  const keyColumn = tieKey === undefined ? -1 : (reference.names?.indexOf(tieKey) ?? -1);
  if (keyColumn < 0) return "mismatch";
  for (let start = 0; start < a.length;) {
    const key = a[start]?.[keyColumn];
    let end = start;
    do {
      if (b[end]?.[keyColumn] !== key) return "mismatch";
      end++;
    } while (end < a.length && a[end]?.[keyColumn] === key);
    if (!aligned(sorted(a.slice(start, end)), sorted(b.slice(start, end)))) return "mismatch";
    start = end;
  }
  return "ties";
}

export function compareCohortMonth(
  reference: ComparableResult,
  candidate: ComparableResult,
): ResultCheck {
  const month = reference.names?.indexOf("cohort_month") ?? -1;
  if (month < 0 || reference.kinds?.[month] !== "date" || candidate.kinds?.[month] !== "timestamp")
    return "mismatch";
  // joined_at is TIMESTAMP without time zone. PostgreSQL's DATE_TRUNC preserves that type;
  // DuckDB returns DATE. Their canonical UTC instants still have to agree exactly.
  const kinds = reference.kinds.map((kind, c) => (c === month ? ("timestamp" as const) : kind));
  return compareResults({ ...reference, kinds }, candidate, true, ["revenue"]);
}

export function isMismatch(check: ResultCheck | undefined): boolean {
  return check === "mismatch" || check === "mismatch-unverifiable";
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
