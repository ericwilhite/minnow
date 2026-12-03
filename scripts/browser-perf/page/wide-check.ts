/** Untimed checks for scans and exports of the generated wide table. */
import { canonicalValue, WrongResult, type ResultView, type ValueKind } from "./canonical.ts";
import { wideSpec, wideValue, type WideColumn } from "./wide-data.ts";

export interface WideShape {
  readonly columns: 200 | 500;
  readonly rows: number;
}

export function generatedRowMismatch(
  result: ResultView,
  columns: 200 | 500,
  rows: number,
  expectedRows = Math.min(100, rows),
): string | undefined {
  if (result.rows !== expectedRows)
    return `expected ${String(expectedRows)} rows, got ${String(result.rows)}`;
  return wideVerification({ columns, rows }).add(result);
}

function wideKind(column: WideColumn): ValueKind {
  switch (column.family) {
    case "id":
    case "i":
      return "integer";
    case "ts":
      return "timestamp";
    case "day":
      return "date";
    case "n":
      return "decimal";
    case "f":
      return "float";
    case "b":
      return "boolean";
    case "x":
      return (["integer", "float", "text", "boolean"] as const)[column.mixed] ?? "text";
    default:
      return "text";
  }
}

/** Validate against the generator incrementally. The key bitset is the only table-sized state. */
export function wideVerification({ columns, rows }: WideShape) {
  const spec = wideSpec(columns).map((column) => ({ column, kind: wideKind(column) }));
  const values = spec.slice(1);
  const seen = new Uint8Array(Math.ceil(rows / 8));
  return {
    add(result: ResultView): string | undefined {
      const names = result.names;
      if (
        result.columns !== columns ||
        names.length !== columns ||
        spec.some(({ column, kind }, c) => {
          const actual = result.kind?.(c);
          return column.name !== names[c] || (actual !== undefined && actual !== kind);
        })
      )
        return "wrong wide schema";
      for (let r = 0; r < result.rows; r++) {
        const key = result.get(r, 0);
        const id = Number(key);
        if (
          (typeof key !== "number" && typeof key !== "bigint") ||
          !Number.isInteger(id) ||
          id < 1 ||
          id > rows
        )
          return `row ${String(r)}: id ${String(id)}`;
        const byte = (id - 1) >>> 3;
        const mask = 1 << ((id - 1) & 7);
        const bits = seen[byte] ?? 0;
        if ((bits & mask) !== 0) return `id ${String(id)} twice`;
        seen[byte] = bits | mask;
        let c = 1;
        for (const { column, kind } of values) {
          const value = result.get(r, c++);
          const fromGenerator = wideValue(column, id - 1, rows);
          if (value === fromGenerator) continue;
          const got = canonicalValue(value, kind);
          const expected = canonicalValue(fromGenerator, kind);
          if (got !== expected)
            return `id ${String(id)} ${column.name}: ${got.slice(0, 40)}, expected ${expected.slice(0, 40)}`;
        }
      }
      return undefined;
    },
  };
}

export async function consumeWideExport(
  batches: AsyncIterable<ResultView>,
  wide?: WideShape,
): Promise<number> {
  const verifier = wide === undefined ? undefined : wideVerification(wide);
  let rows = 0;
  for await (const batch of batches) {
    const wrong = verifier?.add(batch);
    if (wrong !== undefined) throw new WrongResult(wrong);
    rows += batch.rows;
  }
  if (wide !== undefined && rows !== wide.rows)
    throw new WrongResult(`expected ${String(wide.rows)} exported rows, got ${String(rows)}`);
  return rows;
}
