/** A table's planning totals (`TableRoot.statistics`), folded from its groups' chunk statistics. */
import type { ColumnTotals, GroupRoot, StatValue, TableStatistics } from "../format/manifest.js";
import { compareBytes } from "../vector/varlen.js";

function compareStat(a: StatValue, b: StatValue): number {
  if (a instanceof Uint8Array && b instanceof Uint8Array)
    return compareBytes(a, 0, a.length, b, 0, b.length);
  if (typeof a === "bigint" || typeof b === "bigint") {
    const x = typeof a === "bigint" ? a : BigInt(Number(a));
    const y = typeof b === "bigint" ? b : BigInt(Number(b));
    return x < y ? -1 : x > y ? 1 : 0;
  }
  const x = Number(a);
  const y = Number(b);
  if (Number.isNaN(x) || Number.isNaN(y)) return Number.isNaN(x) ? (Number.isNaN(y) ? 0 : 1) : -1;
  return x < y ? -1 : x > y ? 1 : 0;
}

/** A column's planning totals while they are maintained (format/manifest.ts `ColumnTotals`). */
export type Totals = { -readonly [K in keyof ColumnTotals]: ColumnTotals[K] };

/** A table's totals by column id, copied before a publish changes them. */
export function cloneTotals(totals: ReadonlyMap<number, Totals> | undefined): Map<number, Totals> {
  const out = new Map<number, Totals>();
  for (const [id, total] of totals ?? []) out.set(id, { ...total });
  return out;
}

/** Adds one group's chunk statistics to `totals`. */
export function addGroup(
  totals: Map<number, Totals>,
  root: Pick<GroupRoot, "rowCount" | "columns">,
): void {
  for (const chunk of root.columns) {
    let total = totals.get(chunk.columnId);
    if (total === undefined) {
      total = {
        columnId: chunk.columnId,
        nullCount: 0,
        values: 0,
        bytes: 0,
        unbounded: false,
        min: null,
        max: null,
      };
      totals.set(chunk.columnId, total);
    }
    const statistics = chunk.statistics;
    total.nullCount += statistics.nullCount;
    total.values += root.rowCount - statistics.nullCount;
    total.bytes += chunk.data.length;
    if (statistics.min === null || statistics.max === null) {
      if (root.rowCount > statistics.nullCount) total.unbounded = true;
      continue;
    }
    if (total.min === null || compareStat(statistics.min, total.min) < 0)
      total.min = statistics.min;
    if (total.max === null || compareStat(statistics.max, total.max) > 0)
      total.max = statistics.max;
  }
}

/** The stored form of a table's totals (`TableRoot.statistics`). */
export function tableStatistics(
  groupCount: number,
  totals: ReadonlyMap<number, Totals>,
): TableStatistics {
  const columns = [...totals.values()]
    .map((total) =>
      total.unbounded || total.values === 0 ? { ...total, min: null, max: null } : { ...total },
    )
    .sort((a, b) => a.columnId - b.columnId);
  return { groupCount, columns };
}
