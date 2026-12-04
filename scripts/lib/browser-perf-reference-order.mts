import { canonicalValue, WrongResult } from "../browser-perf/page/canonical.ts";
import type { MeasuredValue } from "../browser-perf/protocol.ts";
import { floatBound } from "./browser-perf-float.mts";
import type { ReferenceQuery, ReferenceRow } from "./browser-perf-reference-store.mts";

export const referenceSortOids = new Set([16, 20, 21, 23, 25, 701, 1082, 1114, 1184, 1700]);

export function floatLimit(row: ReferenceRow, column: number): number {
  const input = row.float?.[column];
  return input === undefined
    ? 0
    : floatBound(input[0], Number(input[1]), input[3]) + (input[2] ?? 0);
}

type Endpoint = readonly [rounded: number, residual: number];

function endpoint(center: number, change: number): Endpoint {
  // TwoSum: disjoint intervals can round to the same endpoint. Keep the lost bits.
  const rounded = center + change;
  if (!Number.isFinite(rounded)) throw new Error("Nonfinite float8 order endpoint");
  const virtual = rounded - center;
  return [rounded, center - (rounded - virtual) + (change - virtual)];
}

function compare<T extends number | bigint>(a: T, b: T): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

export function compareFloatEndpoints(a: number, b: number, da: number, db: number): number {
  const [x, dx] = endpoint(a, da);
  const [y, dy] = endpoint(b, db);
  return compare(x, y) || compare(dx, dy);
}

function decimalOrder(a: string, b: string): number {
  const left = /^.:(-?\d+)(?:e(-?\d+))?$/.exec(a);
  const right = /^.:(-?\d+)(?:e(-?\d+))?$/.exec(b);
  if (left?.[1] === undefined || right?.[1] === undefined)
    throw new WrongResult("unsupported exact PostgreSQL order value");
  const ae = Number(left[2] ?? 0);
  const be = Number(right[2] ?? 0);
  const scale = Math.min(ae, be);
  return compare(
    BigInt(left[1]) * 10n ** BigInt(ae - scale),
    BigInt(right[1]) * 10n ** BigInt(be - scale),
  );
}

export function compareOrder(
  meta: Pick<ReferenceQuery, "order" | "fields">,
  a: readonly MeasuredValue[],
  b: readonly MeasuredValue[],
  floatOrder: (x: number, y: number, column: number) => number = compare,
): number {
  for (const { column, descending, nullsFirst } of meta.order) {
    const x = a[column];
    const y = b[column];
    if (x === undefined || y === undefined) throw new WrongResult("missing PostgreSQL order value");
    if (x === null || y === null) {
      if (x === y) continue;
      return (x === null) === (nullsFirst ?? descending) ? -1 : 1;
    }
    const direction = descending ? -1 : 1;
    let order: number;
    switch (meta.fields[column]?.oid) {
      case 20:
      case 21:
      case 23:
        order = compare(BigInt(String(x)), BigInt(String(y)));
        break;
      case 25:
        order = Buffer.compare(Buffer.from(String(x)), Buffer.from(String(y)));
        break;
      case 16:
        order = compare(Number(x === true || x === "t"), Number(y === true || y === "t"));
        break;
      case 701:
        order = floatOrder(Number(x) * direction, Number(y) * direction, column);
        if (order !== 0) return order;
        continue;
      case 1700:
        order = decimalOrder(canonicalValue(x, "decimal"), canonicalValue(y, "decimal"));
        break;
      case 1082:
      case 1114:
      case 1184:
        order = decimalOrder(canonicalValue(x, "timestamp"), canonicalValue(y, "timestamp"));
        break;
      default:
        throw new Error(`unsupported PostgreSQL sort type ${meta.fields[column]?.type}`);
    }
    if (order !== 0) return order * direction;
  }
  return 0;
}
