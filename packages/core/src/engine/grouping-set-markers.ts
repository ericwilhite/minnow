/** Marks parser-synthesized GROUPING SETS wrapper expressions; no public logical-plan field. */
export type GroupingSetMarker = "min" | "nullif";
const markers = new WeakMap<object, GroupingSetMarker>();
let present = false;

export function groupingSetMarker(value: object): GroupingSetMarker | undefined {
  return present ? markers.get(value) : undefined;
}

export function markGroupingSetExpression<T extends object>(value: T, kind: GroupingSetMarker): T {
  present = true;
  markers.set(value, kind);
  return value;
}

export function copyGroupingSetMarker(source: object, target: object): void {
  const kind = groupingSetMarker(source);
  if (kind !== undefined) markGroupingSetExpression(target, kind);
}
