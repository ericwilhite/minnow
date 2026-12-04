/** Untimed comparison contract for analytics. The wire digest is evidence, not a verdict. */
import type { PGlite } from "@electric-sql/pglite";
import type { AnalyticsCell, MinnowVariant } from "../browser-perf/catalogue.ts";
import {
  canonicalValue,
  exactValue,
  WrongResult,
  type ResultView,
  type ValueKind,
} from "../browser-perf/page/canonical.ts";
import { wideSpec, wideValue, type WideColumn } from "../browser-perf/page/wide-data.ts";
import type { QueryResult } from "../browser-perf/protocol.ts";

type Evidence = Omit<QueryResult, "times"> & { readonly canonical?: readonly string[] };
export type ResultCheck = "match" | "tolerance" | "ties" | "mismatch" | "mismatch-unverifiable";
type Row = ReadonlyArray<number | string>;

export function isMismatch(check: ResultCheck | undefined): boolean {
  return check === "mismatch" || check === "mismatch-unverifiable";
}

// PostgreSQL types are written first; where DuckDB documents a different type it is second.
// DuckDB HUGEINT is carried by Arrow as Decimal128(38,0). C11 deliberately returns DOUBLE
// for AVG(integer) on next/ as well as DuckDB; these quotients are still checked exactly.
const t = "text|varchar";
const i = "integer";
const b = "bigint";
const h = "bigint|decimal(38,0)";
const f = "double precision|double";
const ts = "timestamp without time zone|timestamp";
const sum = "numeric|decimal(38,2)";
const avg = "numeric|double";
const num = "numeric|decimal(12,2)";
type Field = readonly [name: string, types: string];

function wideSqlType(column: WideColumn, engine: "next" | "duckdb"): string {
  const type = column[engine === "next" ? "minnow" : "duckdb"]
    .toLowerCase()
    .replace(/ (primary key|not null)$/, "");
  return engine === "next" && type === "timestamp" ? "timestamp without time zone" : type;
}

function wideFields(wide: readonly WideColumn[]): Field[] {
  return wide.map((col) => [col.name, `${wideSqlType(col, "next")}|${wideSqlType(col, "duckdb")}`]);
}

function fields(cell: AnalyticsCell): Field[] {
  const { query, dataset } = cell;
  const wide = dataset.kind === "W" ? wideSpec(dataset.columns) : [];
  const full = wideFields(wide);
  const byName = new Map(full);
  const project = (names: string) =>
    names.split(" ").map((name): Field => {
      const type = byName.get(name);
      if (type === undefined) throw new Error(`Unknown wide field ${name}`);
      return [name, type];
    });
  switch (query.id) {
    case "scan_first_page":
    case "scan_first_page_ordered":
    case "scan_export_all":
    case "lookup_point_pk":
    case "sort_topn_wide":
      return full;
    case "scan_selective_30col":
      return project(query.sql.slice(7, query.sql.indexOf(" FROM ")).replaceAll(",", ""));
    case "scan_proj3_agg":
      return [
        ["n", b],
        ["s", f],
        ["a", f],
      ];
    case "agg_3dims_20aggs":
      return [
        ...project("d00 d01 d02"),
        ["n", b],
        ...[10, 11, 12, 13, 15].map((n): Field => [`s_i${n}`, h]),
        ...[10, 11, 12, 13, 14].map((n): Field => [`a_f${n}`, f]),
        ["mn_f15", f],
        ["mx_f16", f],
        ["mn_i16", i],
        ["mx_i17", i],
        ["s_f17", f],
        ["s_f18", f],
        ["a_i18", f],
        ["c_x00", b],
        ["mn_d10", t],
        ["mx_ts", ts],
      ];
    case "agg_highcard_text":
    case "spill_group_1m":
      return [
        ["h00", t],
        ["n", b],
        ["s", f],
      ];
    case "agg_highcard_int":
      return [
        ["i02", i],
        ["n", b],
        ["s", f],
      ];
    case "agg_count_distinct":
      return [
        ["u_email", b],
        ["u_acct", b],
      ];
    case "agg_count_distinct_grouped":
      return [
        ["d01", t],
        ["u", b],
      ];
    case "agg_numeric_sum":
      return [
        ["s0", sum],
        ["s1", sum],
        ["s2", sum],
        ["s3", sum],
        ["a4", avg],
      ];
    case "agg_numeric_grouped":
      return [
        ["d02", t],
        ["s5", sum],
        ["s6", sum],
        ["m7", num],
        ["x8", num],
      ];
    case "join_star_3dims":
      return [
        ["tier_a", t],
        ["tier_b", t],
        ["label_c", t],
        ["n", b],
        ["s", f],
      ];
    case "join_fact_fact_int":
    case "join_fact_fact_text":
    case "spill_hash_join_text":
      return [
        ["n", b],
        ["s", f],
      ];
    case "join_semi_exists":
    case "join_anti_not_exists":
    case "S_semi":
    case "S_anti":
      return [["n", b]];
    case "win_topk_row_number":
      return [...project("d04 id f05"), ["rn", b]];
    case "win_rank":
      return [...project("d07 id i06"), ["rk", b]];
    case "win_running_sum":
      return [
        ["n", b],
        ["total", f],
        ["mx", f],
      ];
    case "win_lag_lead":
      return [
        ["n", b],
        ["d", h],
      ];
    case "win_moving_avg":
      return [
        ["s", f],
        ["mx", f],
      ];
    case "win_median_pct":
      return [
        ["d02", t],
        ["med", f],
        ["p90", i],
      ];
    case "sort_full_numeric":
      return project("id f09 d06");
    case "sort_full_text":
      return project("id h01");
    case "sort_deep_offset":
    case "sort_deep_offset_pk":
    case "lookup_range_pk":
      return project("id d00 f09");
    case "sort_topn":
      return project("id f09 h00");
    case "spill_sort_wide_text":
      return project("id d00 h01 h02 f09");
    case "S_q2":
      return [
        ["order_id", i],
        ["customer_id", i],
        ["total", f],
      ];
    case "S_q3":
      return [
        ["status", t],
        ["orders", b],
        ["revenue", f],
        ["avg_order", f],
      ];
    case "S_q4":
      return [
        ["customer_id", i],
        ["segment", t],
        ["revenue", f],
      ];
    case "S_q5":
      return [
        ["category", t],
        ["net_revenue", f],
      ];
    case "S_q6":
      return [
        ["customer_id", i],
        ["orders", b],
      ];
    case "S_q7":
      return [
        ["category", t],
        ["product_id", i],
        ["revenue", f],
        ["rank", b],
      ];
    case "S_q8":
      return [
        ["cohort_month", "timestamp without time zone|date"],
        ["customers", b],
        ["revenue", f],
      ];
    case "S_q9":
      return [
        ["region", t],
        ["segment", t],
        ["customers", b],
        ["revenue", f],
      ];
    case "S_q10":
      return [
        ["category", t],
        ["items", b],
        ["returns", b],
        ["return_rate", avg],
      ];
    case "S_q11":
      return [
        ["name", t],
        ["tax_collected", f],
      ];
    case "S_q14":
      return [
        ["kind", t],
        ["status", t],
        ["transactions", b],
        ["amount", f],
      ];
    case "S_q15":
      return [
        ["status", t],
        ["discounts", f],
        ["taxes", f],
      ];
    case "S_fact_fact":
      return [
        ["status", t],
        ["n", b],
        ["revenue", f],
      ];
    case "S_m2m":
      return [
        ["supplier_id", i],
        ["n", b],
        ["units", h],
      ];
    default:
      throw new Error(`Missing result schema for ${query.id}`);
  }
}

function schemaMatches(evidence: Evidence, schema: Field[], engine: "duckdb" | "next" | "untyped") {
  return (
    evidence.columns === schema.length &&
    evidence.names?.length === schema.length &&
    (engine === "untyped" || evidence.types?.length === schema.length) &&
    schema.every(([name, types], column) => {
      const [pg, duck] = types.split("|");
      return (
        evidence.names?.[column] === name &&
        // 0.x has no result SQL type metadata. Do not invent or infer widths from its JS values.
        (engine === "untyped" ||
          evidence.types?.[column] === (engine === "duckdb" ? (duck ?? pg) : pg))
      );
    })
  );
}

const compare = (a: string | number, b: string | number) => (a < b ? -1 : a > b ? 1 : 0);

/** The ORDER BY keys in this catalogue are text, integers, DOUBLE or timestamps. All numeric
 * keys fit the exact JS integer or binary64 range; dated keys are generated at ms resolution. */
function keyOrder(a: number | string, b: number | string): number {
  const x = exactValue(a);
  const y = exactValue(b);
  if (x === y) return 0;
  if (x === "null" || y === "null") return x === "null" ? 1 : -1;
  return /^(n|t):/.test(x) && x.slice(0, 2) === y.slice(0, 2)
    ? compare(Number(x.slice(2)), Number(y.slice(2))) || compare(x, y)
    : compare(x, y);
}

function sorted(rows: readonly Row[]): readonly Row[] {
  return rows
    .map((row) => ({ row, line: JSON.stringify(row.map(exactValue)) }))
    .sort((a, b) => compare(a.line, b.line))
    .map(({ row }) => row);
}

async function numericReference(pg: PGlite, query: string, reference: Evidence, legacy: boolean) {
  const rate = query === "S_q10";
  const ratio = rate ? 3 : 4;
  const rows = reference.dump;
  if (rows === undefined) return undefined;
  const inputs = rate
    ? rows.map((row) =>
        [row[2], row[1]].map((v) =>
          typeof v === "string" && v.startsWith("n:") ? v.slice(2) : null,
        ),
      )
    : [reference.numericAverageInputs];
  if (
    inputs.length !== rows.length ||
    inputs.some((pair) => pair == null || pair.some((v) => v === null))
  )
    return undefined;
  const expected = await pg.query<{ value: string }>(
    `SELECT ((pair->>0)::numeric * ${rate ? "1.0" : "1"} / (pair->>1)::numeric)::text AS value
       FROM jsonb_array_elements($1::jsonb) WITH ORDINALITY AS parts(pair, position)
      ORDER BY position`,
    [JSON.stringify(inputs)],
  );
  const exact: Row[] = [];
  for (const [index, row] of rows.entries()) {
    const actual = row[ratio];
    const value = expected.rows[index]?.value;
    if (value === undefined || typeof actual !== "number") return undefined;
    const rounded = Number(value);
    // DuckDB's double quotient is only evidence of its own documented arithmetic. The
    // expected next/ NUMERIC is the PostgreSQL quotient of the exact numerator/denominator.
    if (!(Math.abs(actual - rounded) <= 8 * Number.EPSILON * Math.abs(rounded))) return undefined;
    const copy = [...row];
    copy[ratio] = rate && legacy ? rounded : canonicalValue(value, "decimal");
    exact.push(copy);
  }
  return exact;
}

export async function compareAnalytics(
  cell: AnalyticsCell,
  reference: Evidence,
  candidate: Evidence,
  variant: MinnowVariant,
  postgres: () => PGlite,
): Promise<ResultCheck> {
  const { query, dataset } = cell;
  if (reference.rows === undefined || candidate.rows === undefined) return "mismatch-unverifiable";
  const verified = query.kind ?? query.check;
  if (verified !== undefined) {
    if (dataset.kind !== "W" || reference.verified !== verified || candidate.verified !== verified)
      return "mismatch-unverifiable";
    const rows = verified === "export" ? dataset.rows : Math.min(100, dataset.rows);
    return reference.rows === rows &&
      candidate.rows === rows &&
      reference.columns === dataset.columns &&
      candidate.columns === dataset.columns
      ? "match"
      : "mismatch";
  }
  const schema = fields(cell);
  if (
    reference.rows !== candidate.rows ||
    !schemaMatches(reference, schema, "duckdb") ||
    !schemaMatches(candidate, schema, variant === "legacy" ? "untyped" : "next")
  )
    return "mismatch";

  if (reference.canonical !== undefined || candidate.canonical !== undefined) {
    if (
      reference.canonical === undefined ||
      candidate.canonical === undefined ||
      reference.hash === undefined ||
      candidate.hash === undefined ||
      query.tieKey !== undefined ||
      (query.approximate?.length ?? 0) !== 0
    )
      return "mismatch-unverifiable";
    // Full-sort keys are total. For unordered results each side has sorted the exact framed
    // rows. A matching SHA-256 is only a filter; still compare the complete serializations.
    return reference.hash === candidate.hash &&
      reference.canonical.length === candidate.canonical.length &&
      reference.canonical.every((chunk, index) => chunk === candidate.canonical?.[index])
      ? "match"
      : "mismatch";
  }
  let a: readonly Row[] | undefined = reference.dump;
  const b = candidate.dump;
  if (query.id === "agg_numeric_sum" || query.id === "S_q10")
    a = await numericReference(postgres(), query.id, reference, variant === "legacy");
  if (
    a === undefined ||
    b === undefined ||
    a.length !== reference.rows ||
    b.length !== candidate.rows
  )
    return "mismatch-unverifiable";

  // The catalogue contains only nonnegative reductions/interpolations except the two joins
  // over signed f01/f02 and running/moving windows. Keep tolerance out of exact-input cells.
  const floats = schema.map(
    ([name, type]) => type === f && query.approximate?.includes(name) === true,
  );
  let approximate = false;
  const aligned = (left: readonly Row[], right: readonly Row[]) =>
    left.every((row, r) => {
      const other = right[r];
      return (
        row.length === schema.length &&
        other?.length === schema.length &&
        row.every((v, c) => {
          const w = other[c];
          if (w === undefined) return false;
          if (exactValue(v) === exactValue(w)) return true;
          if (!floats[c]) return false;
          const x = typeof v === "number" ? v : Number(exactValue(v).replace(/^n:/, ""));
          const y = typeof w === "number" ? w : Number(exactValue(w).replace(/^n:/, ""));
          const agree =
            Number.isFinite(x) &&
            Number.isFinite(y) &&
            Math.abs(x - y) <= Math.max(1e-6, 1e-9 * Math.max(Math.abs(x), Math.abs(y)));
          approximate ||= agree;
          return agree;
        })
      );
    });
  if (!query.ordered)
    return aligned(sorted(a), sorted(b)) ? (approximate ? "tolerance" : "match") : "mismatch";
  const order =
    query.sql
      .slice(query.sql.lastIndexOf(" ORDER BY ") + 10)
      .split(" LIMIT ")[0]
      ?.split(",") ?? [];
  const keys = order.map((term) => {
    const [name, direction, extra] = term.trim().split(/\s+/);
    const field = name?.split(".").at(-1);
    const column =
      extra === undefined &&
      (direction === undefined || direction === "ASC" || direction === "DESC")
        ? schema.findIndex(([name]) => name === field)
        : -1;
    return { column, desc: direction === "DESC" };
  });
  if (keys.length === 0 || keys.some((key) => key.column < 0)) return "mismatch-unverifiable";
  const keyCompare = (x: Row, y: Row) => {
    for (const { column, desc } of keys) {
      const left = x[column],
        right = y[column];
      if (left === undefined || right === undefined) return 1;
      const direction = keyOrder(left, right);
      if (direction !== 0) return desc ? -direction : direction;
    }
    return 0;
  };
  const monotone = (rows: readonly Row[]) =>
    rows.every((row, index) => {
      const previous = rows[index - 1];
      return previous === undefined || keyCompare(previous, row) <= 0;
    });
  if (!monotone(a) || !monotone(b)) return "mismatch";
  if (query.tieKey === undefined)
    return aligned(a, b) ? (approximate ? "tolerance" : "match") : "mismatch";
  let permuted = false;
  for (let start = 0; start < a.length;) {
    const leftKey = a[start],
      rightKey = b[start];
    if (leftKey === undefined || rightKey === undefined) return "mismatch";
    let end = start + 1;
    while (end < a.length && keyCompare(leftKey, a[end] ?? []) === 0) {
      if (keyCompare(rightKey, b[end] ?? []) !== 0) return "mismatch";
      end++;
    }
    if (end < b.length && keyCompare(rightKey, b[end] ?? []) === 0) return "mismatch";
    const left = a.slice(start, end),
      right = b.slice(start, end);
    if (!aligned(left, right)) {
      if (!aligned(sorted(left), sorted(right))) return "mismatch";
      permuted = true;
    }
    start = end;
  }
  return permuted ? "ties" : approximate ? "tolerance" : "match";
}

export interface WideShape {
  readonly columns: 200 | 500;
  readonly rows: number;
}

type WideVerifierEngine = "next" | "duckdb" | "untyped";

export function generatedRowMismatch(
  result: ResultView,
  columns: 200 | 500,
  rows: number,
  expectedRows = Math.min(100, rows),
  engine: WideVerifierEngine = "untyped",
): string | undefined {
  if (result.rows !== expectedRows)
    return `expected ${String(expectedRows)} rows, got ${String(result.rows)}`;
  return wideVerification({ columns, rows }, engine).add(result);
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

/** Validate each batch against the generator; the bitset proves the key set across boundaries. */
export function wideVerification(
  { columns, rows }: WideShape,
  engine: WideVerifierEngine = "untyped",
) {
  const columnsSpec = wideSpec(columns);
  const schema = wideFields(columnsSpec);
  const values = columnsSpec.slice(1).map((column) => ({ column, kind: wideKind(column) }));
  const seen = new Uint8Array(Math.ceil(rows / 8));
  return {
    add(result: ResultView): string | undefined {
      const names = result.names;
      const types = engine === "untyped" ? [] : names.map((_, c) => result.sqlType?.(c) ?? null);
      if (!schemaMatches({ columns: result.columns, names, types }, schema, engine))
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
  engine: WideVerifierEngine = "untyped",
): Promise<number> {
  const verifier = wide === undefined ? undefined : wideVerification(wide, engine);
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
