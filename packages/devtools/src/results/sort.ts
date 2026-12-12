import type { QueryRow, QueryValue } from "@minnowdb/core";
import { byteaHex, formatArrayValue } from "../values.js";

export interface RowSort {
  column: string;
  direction: "asc" | "desc";
}

/** Where a value's type sorts among the others, for a column whose values are mixed. */
function rank(value: unknown): number {
  if (typeof value === "boolean") return 0;
  if (typeof value === "number" || typeof value === "bigint") return 1;
  if (value instanceof Date) return 2;
  return 3;
}

function asSortableString(value: unknown): string {
  if (typeof value === "string") return value;
  if (value instanceof Uint8Array) return byteaHex(value);
  if (Array.isArray(value)) return formatArrayValue(value);
  return String(value);
}

/**
 * Orders two values the way the engine's default ORDER BY does for one type: numbers/bigints by
 * value, dates by instant, strings/binary/arrays by code point. NULLs sort last in both
 * directions — they are what a reader is least often looking for — so they are handled by the
 * caller, not here.
 */
function compare(a: Exclude<QueryValue, null>, b: Exclude<QueryValue, null>): number {
  const rawA: unknown = a;
  const rawB: unknown = b;
  const byType = rank(rawA) - rank(rawB);
  if (byType !== 0) return byType;
  if (rawA instanceof Date && rawB instanceof Date) {
    const left = rawA.getTime();
    const right = rawB.getTime();
    return left < right ? -1 : left > right ? 1 : 0;
  }
  if (
    (typeof rawA === "number" || typeof rawA === "bigint") &&
    (typeof rawB === "number" || typeof rawB === "bigint")
  ) {
    const aNan = typeof rawA === "number" && Number.isNaN(rawA);
    const bNan = typeof rawB === "number" && Number.isNaN(rawB);
    if (aNan || bNan) return aNan === bNan ? 0 : aNan ? 1 : -1;
    return rawA < rawB ? -1 : rawA > rawB ? 1 : 0;
  }
  if (typeof rawA === "boolean" && typeof rawB === "boolean") {
    return Number(rawA) - Number(rawB);
  }
  const left = asSortableString(rawA);
  const right = asSortableString(rawB);
  return left < right ? -1 : left > right ? 1 : 0;
}

/**
 * The rows of a result reordered by one column, in memory. A stable sort, so rows that tie keep
 * the order the query returned them in, and a copy: the original order is what "unsorted" goes
 * back to.
 */
export function sortRows(rows: readonly QueryRow[], sort: RowSort): QueryRow[] {
  const sign = sort.direction === "asc" ? 1 : -1;
  return rows
    .map((row, index) => ({ row, index, value: row[sort.column] ?? null }))
    .sort((a, b) => {
      if (a.value === null || b.value === null) {
        if (a.value === b.value) return a.index - b.index;
        return a.value === null ? 1 : -1;
      }
      return sign * compare(a.value, b.value) || a.index - b.index;
    })
    .map(({ row }) => row);
}

/** The next state of a header that cycles ascending, descending, then back to the query's order. */
export function nextSort(current: RowSort | undefined, column: string): RowSort | undefined {
  if (current?.column !== column) return { column, direction: "asc" };
  if (current.direction === "asc") return { column, direction: "desc" };
  return undefined;
}
