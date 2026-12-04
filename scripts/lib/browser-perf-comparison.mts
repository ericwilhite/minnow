/** Untimed comparison contract for analytics. The wire digest is evidence, not a verdict. */
import type { PGlite } from "@electric-sql/pglite";
import {
  WIDE_QUERIES,
  type AnalyticsCell,
  type AnalyticsQuery,
  type MinnowVariant,
} from "../browser-perf/catalogue.ts";
import {
  canonicalValue,
  exactValue,
  WrongResult,
  type ResultView,
  type ValueKind,
} from "../browser-perf/page/canonical.ts";
import { wideSpec, wideValue, type WideColumn } from "../browser-perf/page/wide-data.ts";
import type { QueryAnswer } from "../browser-perf/protocol.ts";
import { floatBound, floatCompanion, type FloatCompanion } from "./browser-perf-float.mts";

type Answer = QueryAnswer & { readonly canonical?: readonly string[] };
type Evidence = Answer & {
  readonly companion?: Answer;
  readonly sampleAnswers?: readonly Answer[];
};
export type ResultCheck = "match" | "tolerance" | "ties" | "mismatch" | "mismatch-unverifiable";
type Row = ReadonlyArray<number | string>;

export function isMismatch(check: ResultCheck | undefined): boolean {
  return check === "mismatch" || check === "mismatch-unverifiable";
}

/** Frozen #100 verdict for published 0.x, including its approximate dump fallback. */
export function compareLegacyResults(
  reference: Answer,
  candidate: Answer,
  ordered: boolean,
): ResultCheck {
  if (reference.hash !== undefined && reference.hash === candidate.hash) return "match";
  if (reference.dump === undefined || candidate.dump === undefined) return "mismatch-unverifiable";
  const a = reference.dump;
  const b = candidate.dump;
  if (a.length !== b.length) return "mismatch";
  const agree = (x: Row, y: Row): boolean =>
    x.length === y.length &&
    x.every((v, i) => {
      const w = y[i];
      return (
        v === w ||
        (typeof v === "number" &&
          typeof w === "number" &&
          Math.abs(v - w) <= Math.max(1e-6, 1e-9 * Math.max(Math.abs(v), Math.abs(w))))
      );
    });
  if (ordered && a.every((row, i) => agree(row, b[i] ?? []))) return "tolerance";
  const sortKey = (row: Row): string =>
    row.map((v) => (typeof v === "number" ? v.toPrecision(8) : v)).join("\u001f");
  const sortedA = [...a].sort((x, y) => (sortKey(x) < sortKey(y) ? -1 : 1));
  const sortedB = [...b].sort((x, y) => (sortKey(x) < sortKey(y) ? -1 : 1));
  if (sortedA.every((row, i) => agree(row, sortedB[i] ?? [])))
    return ordered ? "ties" : "tolerance";
  return "mismatch";
}

// PostgreSQL types are written first; where DuckDB documents a different type it is second.
// DuckDB HUGEINT is carried by Arrow as Decimal128(38,0). C11 deliberately returns DOUBLE
// for AVG(integer) on next/ as well as DuckDB; these quotients are still checked exactly.
const t = "text|varchar";
const i = "integer";
const b = "bigint";
const h = "bigint|hugeint";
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

function schemaMatches(
  evidence: Evidence,
  schema: readonly Field[],
  engine: "duckdb" | "next" | "untyped",
) {
  return (
    evidence.columns === schema.length &&
    evidence.names?.length === schema.length &&
    (engine === "untyped" || evidence.types?.length === schema.length) &&
    schema.every(([name, types], column) => {
      const [pg, duck] = types.split("|");
      return (
        evidence.names?.[column] === name &&
        // Optional SQLite diagnostics do not expose result SQL types.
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

function* answerRows(evidence: Evidence, ordered: boolean): Generator<string[]> {
  if (evidence.dump !== undefined && evidence.canonical === undefined) {
    const rows = evidence.dump.map((row) => row.map(exactValue));
    if (ordered) yield* rows;
    else
      yield* rows
        .map((row) => ({ row, line: JSON.stringify(row) }))
        .sort((a, b) => compare(a.line, b.line))
        .map(({ row }) => row);
    return;
  }
  if (evidence.canonical === undefined || evidence.dump !== undefined)
    throw new WrongResult("missing or ambiguous result rows");
  // The page sorts unordered frames before chunking them. Check that invariant below, not
  // chunk equality: the transport is free to pack different numbers of rows per chunk.
  for (const chunk of evidence.canonical) {
    if (!chunk.endsWith("\n")) throw new WrongResult("incomplete canonical result frame");
    for (const line of chunk.slice(0, -1).split("\n")) {
      const row: unknown = JSON.parse(line);
      if (!Array.isArray(row) || !row.every((value: unknown) => typeof value === "string"))
        throw new WrongResult("invalid canonical result row");
      yield row as string[];
    }
  }
}

const binary64 = new DataView(new ArrayBuffer(8));
const abs = (n: bigint) => (n < 0n ? -n : n);

function withinOneUlp(actual: number, expected: number): boolean {
  if (!Number.isFinite(actual) || !Number.isFinite(expected)) return false;
  const rank = (v: number) => {
    binary64.setFloat64(0, Math.abs(v));
    const bits = binary64.getBigUint64(0);
    return v < 0 ? -bits : bits;
  };
  return abs(rank(actual) - rank(expected)) <= 1n;
}

async function numericReference(pg: PGlite, query: string, reference: Answer) {
  const rate = query === "S_q10";
  const ratio = rate ? 3 : 4;
  const rows = [...answerRows(reference, rate)];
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
  const exact: string[][] = [];
  for (const [index, row] of rows.entries()) {
    const actual = row[ratio];
    const value = expected.rows[index]?.value;
    const inputsForRow = inputs[index];
    if (value === undefined || inputsForRow == null) return undefined;
    const rounded = Number(value);
    if (rate) {
      const duck = Number(inputsForRow[0]) / Number(inputsForRow[1]);
      if (!Number.isFinite(duck) || actual !== exactValue(duck)) return undefined;
    } else if (!withinOneUlp(finiteNumber(actual), rounded)) return undefined;
    const copy = [...row];
    copy[ratio] = canonicalValue(value, "decimal");
    exact.push(copy);
  }
  return exact;
}

function finiteNumber(value: string | undefined): number {
  return value?.startsWith("n:") ? Number(value.slice(2)) : NaN;
}

function companionBounds(reference: Answer, candidate: Answer, spec: FloatCompanion) {
  const width = spec.window ? 5 : spec.keys.length + 3 * spec.columns.length;
  if (
    reference.rows !== candidate.rows ||
    reference.columns !== width ||
    candidate.columns !== width
  )
    return undefined;
  const names = spec.window
    ? ["id", "n", "s", "value", "mx"]
    : [...spec.keys, ...spec.columns.flatMap((_, i) => [`n${i}`, `s${i}`, `v${i}`])];
  if (
    ![reference, candidate].every((answer) => names.every((name, i) => answer.names?.[i] === name))
  )
    return undefined;
  const reductions = spec.window ? 1 : spec.columns.length;
  for (const answer of [reference, candidate]) {
    if (answer.types?.length !== width) return undefined;
    for (let j = 0; j < reductions; j++) {
      const i = spec.keys.length + j * 3;
      if (
        answer.types?.[i] !== "bigint" ||
        answer.types
          .slice(i + 1, spec.window ? width : i + 3)
          .some((type) => type !== "double" && type !== "double precision")
      )
        return undefined;
    }
  }
  const bounds = new Map<
    string,
    { counts: number[]; limits: number[]; scores: Array<readonly [number, number]> }
  >();
  const other = answerRows(candidate, spec.window === true);
  let seen = 0;
  let frameSum = 0;
  let frameMax = 0;
  let outer:
    { n: number; sum: number; disagreement: number; scores: Array<[number, number]> } | undefined;
  for (const row of answerRows(reference, spec.window === true)) {
    const right = other.next();
    if (right.done || row.length !== width || right.value.length !== width) return undefined;
    const keys = row.slice(0, spec.keys.length);
    if (!keys.every((key, i) => key === right.value[i])) return undefined;
    const counts: number[] = [];
    const limits: number[] = [];
    const scores: Array<[number, number]> = [];
    for (let i = spec.keys.length; i < (spec.window ? 4 : width); i += 3) {
      const n = finiteNumber(row[i]);
      const a = finiteNumber(row[i + 1]);
      const b = finiteNumber(right.value[i + 1]);
      if (
        row[i] !== right.value[i] ||
        !Number.isSafeInteger(n) ||
        n < 1 ||
        !Number.isFinite(a) ||
        a < 0 ||
        !Number.isFinite(b) ||
        b < 0
      )
        return undefined;
      const sum = Math.max(a, b);
      const disagreement = Math.abs(a - b);
      const value: [number, number] = [finiteNumber(row[i + 2]), finiteNumber(right.value[i + 2])];
      const outerWindow = spec.window && seen === 0;
      if (!outerWindow && disagreement > floatBound(n, sum)) return undefined;
      if (spec.window) {
        // The summary row comes first; all other rows identify the actual frame by primary key.
        if (seen === 0) {
          if (finiteNumber(keys[0]) !== -1) return undefined;
          const max: [number, number] = [finiteNumber(row[4]), finiteNumber(right.value[4])];
          if (!max.every(Number.isFinite)) return undefined;
          outer = { n, sum, disagreement, scores: [value, max] };
        } else {
          if (finiteNumber(keys[0]) !== seen) return undefined;
          const frame = floatBound(n, sum, spec.averages[0]);
          if (!reductionAgrees(value, n, sum, frame, spec.averages[0])) return undefined;
          frameSum += frame;
          frameMax = Math.max(frameMax, frame);
        }
      } else {
        const average = spec.averages[counts.length];
        const limit = floatBound(n, sum, average);
        if (!reductionAgrees(value, n, sum, limit, average)) return undefined;
        counts.push(n);
        limits.push(limit);
        scores.push(value);
      }
    }
    if (!spec.window) {
      const key = JSON.stringify(keys);
      if (bounds.has(key)) return undefined;
      bounds.set(key, { counts, limits, scores });
    }
    seen++;
  }
  if (seen !== reference.rows || !other.next().done) return undefined;
  if (spec.window) {
    if (outer === undefined || outer.n !== seen - 1) return undefined;
    // Check agreement of the magnitude before allowing inherited frame error in the timed
    // reduction. MAX is nonexpansive: it needs only the largest of the frame bounds.
    const magnitudeLimit = floatBound(outer.n, outer.sum);
    const sumLimit = magnitudeLimit + frameSum;
    if (
      outer.disagreement > magnitudeLimit ||
      !outer.scores.every((score, i) => scoresAgree(score, i === 0 ? sumLimit : frameMax))
    )
      return undefined;
    bounds.set("[]", { counts: [outer.n], limits: [sumLimit, frameMax], scores: outer.scores });
  }
  return bounds;
}

const scoresAgree = ([a, b]: readonly [number, number], limit: number): boolean =>
  Math.abs(a - b) <= limit;

function reductionAgrees(
  values: readonly [number, number],
  n: number,
  sum: number,
  limit: number,
  average?: boolean,
): boolean {
  return (
    scoresAgree(values, limit) &&
    values.every((value) =>
      n === 1 ? Math.abs(value) === sum : Math.abs(value) <= (average ? sum / n : sum) + limit,
    )
  );
}

function compareFloat(
  reference: Evidence,
  candidate: Evidence,
  cell: AnalyticsCell,
  schema: readonly Field[],
  spec: FloatCompanion,
  keyCompare: (a: Row, b: Row) => number,
  primaryOrder: number | undefined,
): ResultCheck {
  if (!reference.companion || !candidate.companion) return "mismatch-unverifiable";
  const counts = companionBounds(reference.companion, candidate.companion, spec);
  if (counts === undefined) return "mismatch-unverifiable";
  const keyColumns = spec.window
    ? []
    : spec.keys.map((key) => schema.findIndex(([name]) => name === key));
  const floats = spec.columns.map((key) =>
    schema.findIndex(([name, type]) => name === key && type === f),
  );
  const nColumn = schema.findIndex(([name]) => name === "n");
  if ([...keyColumns, ...floats].some((i) => i < 0)) return "mismatch-unverifiable";
  const left = reference.sampleAnswers ?? [reference];
  const right = candidate.sampleAnswers ?? [candidate];
  if (left.length === 0 || left.length !== right.length) return "mismatch-unverifiable";
  const ordered = cell.query.ordered === true;
  const limit = Number(/\bLIMIT (\d+)$/.exec(cell.query.sql)?.[1]);
  const partial = Number.isFinite(limit) || /WHERE rank <=/.test(cell.query.sql);
  const sortFloat = primaryOrder === undefined ? -1 : floats.indexOf(primaryOrder);
  const expected = Number.isFinite(limit)
    ? Math.min(limit, counts.size)
    : partial
      ? reference.rows
      : counts.size;
  const keyOf = (row: Row) => JSON.stringify(keyColumns.map((column) => row[column]));
  const tied = (a: Row, b: Row) => {
    if (primaryOrder === undefined || sortFloat < 0) return false;
    const x = counts.get(keyOf(a));
    const y = counts.get(keyOf(b));
    const xs = x?.scores[sortFloat];
    const ys = y?.scores[sortFloat];
    if (!x || !y || !xs || !ys) return false;
    const allowance = ((x.limits[sortFloat] ?? NaN) + (y.limits[sortFloat] ?? NaN)) / 2;
    // Each estimate constrains the true value to one half of the two-engine bound.
    // All intervals must share a point, including both engines' companion estimates.
    return [...xs, finiteNumber(exactValue(a[primaryOrder] ?? "null"))].every((v) =>
      [...ys, finiteNumber(exactValue(b[primaryOrder] ?? "null"))].every(
        (w) => Math.abs(v - w) <= allowance,
      ),
    );
  };
  const rows = (sample: Answer, side: "duckdb" | "next") => {
    if (sample.rows !== expected || !schemaMatches(sample, schema, side)) return undefined;
    const result = new Map<string, string[]>();
    let previous: string[] | undefined;
    for (const decoded of answerRows(sample, ordered)) {
      const key = keyOf(decoded);
      const proof = counts.get(key);
      if (
        decoded.length !== schema.length ||
        proof === undefined ||
        result.has(key) ||
        (nColumn >= 0 && decoded[nColumn] !== exactValue(proof.counts[0] ?? NaN)) ||
        (ordered && previous && keyCompare(previous, decoded) > 0 && !tied(previous, decoded))
      )
        return undefined;
      if (
        floats.some((column, j) => {
          const value = finiteNumber(decoded[column]);
          return !proof.scores[j]?.every(
            (score) => Math.abs(value - score) <= (proof.limits[j] ?? NaN),
          );
        })
      )
        return undefined;
      result.set(key, decoded);
      previous = decoded;
    }
    return result.size === expected ? result : undefined;
  };
  for (const [i, a] of left.entries()) {
    const b = right[i];
    if (b === undefined) return "mismatch-unverifiable";
    const xs = rows(a, "duckdb"),
      ys = rows(b, "next");
    if (!xs || !ys) return "mismatch";
    const orderedRight = ys.entries();
    const cutoff = Array.from(ys.values()).at(-1);
    for (const [key, x] of xs) {
      const y = ys.get(key);
      if (ordered) {
        const atRank = orderedRight.next().value;
        if (atRank === undefined || (key !== atRank[0] && !tied(x, atRank[1]))) return "mismatch";
      }
      if (y === undefined) {
        // A different group at a tied top-k cut is allowed only when all its other columns
        // were checked against the companion (group keys and count).
        if (
          sortFloat < 0 ||
          !Number.isFinite(limit) ||
          !cutoff ||
          !tied(x, cutoff) ||
          schema.some(
            (_, column) =>
              column !== primaryOrder && column !== nColumn && !keyColumns.includes(column),
          )
        )
          return "mismatch";
        continue;
      }
      const limits = counts.get(key)?.limits;
      for (let c = 0; c < schema.length; c++) {
        const j = floats.indexOf(c);
        if (
          j < 0
            ? x[c] !== y[c]
            : !(Math.abs(finiteNumber(x[c]) - finiteNumber(y[c])) <= (limits?.[j] ?? NaN))
        )
          return "mismatch";
      }
    }
    if (Number.isFinite(limit)) {
      const cutoff = Array.from(xs.values()).at(-1);
      if (cutoff && [...ys].some(([key, row]) => !xs.has(key) && !tied(row, cutoff)))
        return "mismatch";
    }
  }
  return "match";
}

export async function compareAnalytics(
  cell: AnalyticsCell,
  reference: Evidence,
  candidate: Evidence,
  variant: MinnowVariant,
  postgres: () => PGlite,
): Promise<ResultCheck> {
  if (variant === "legacy")
    return compareLegacyResults(reference, candidate, cell.query.ordered === true);
  try {
    return await compareRebuild(cell, reference, candidate, postgres);
  } catch (error) {
    if (error instanceof WrongResult || error instanceof SyntaxError)
      return "mismatch-unverifiable";
    throw error;
  }
}

async function compareRebuild(
  cell: AnalyticsCell,
  reference: Evidence,
  candidate: Evidence,
  postgres: () => PGlite,
): Promise<ResultCheck> {
  const { query, dataset } = cell;
  if (reference.rows === undefined || candidate.rows === undefined) return "mismatch-unverifiable";
  const leftSamples = reference.sampleAnswers ?? [reference];
  const rightSamples = candidate.sampleAnswers ?? [candidate];
  if (leftSamples.length === 0 || leftSamples.length !== rightSamples.length)
    return "mismatch-unverifiable";
  const verified = query.kind ?? query.check;
  if (verified !== undefined) {
    if (
      dataset.kind !== "W" ||
      [...leftSamples, ...rightSamples].some((answer) => answer.verified !== verified)
    )
      return "mismatch-unverifiable";
    const rows =
      verified === "export" ? dataset.rows : Math.min(generatedSubsetLimit(query), dataset.rows);
    return [...leftSamples, ...rightSamples].every(
      (answer) => answer.rows === rows && answer.columns === dataset.columns,
    )
      ? "match"
      : "mismatch";
  }
  const schema = fields(cell);
  if (
    reference.rows !== candidate.rows ||
    !leftSamples.every(
      (sample) => sample.rows === reference.rows && schemaMatches(sample, schema, "duckdb"),
    ) ||
    !rightSamples.every(
      (sample) => sample.rows === candidate.rows && schemaMatches(sample, schema, "next"),
    )
  )
    return "mismatch";

  const ordered = query.ordered === true;
  const order = ordered
    ? (query.sql
        .slice(query.sql.lastIndexOf(" ORDER BY ") + 10)
        .split(" LIMIT ")[0]
        ?.split(",") ?? [])
    : [];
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
  if (ordered && (keys.length === 0 || keys.some((key) => key.column < 0)))
    return "mismatch-unverifiable";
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
  const float = floatCompanion(query);
  if (float !== undefined)
    return compareFloat(reference, candidate, cell, schema, float, keyCompare, keys[0]?.column);
  const compareExact = (left: Iterable<string[]>, right: Iterator<string[]>): ResultCheck => {
    let count = 0;
    let previous: string[] | undefined;
    let previousFrame: string | undefined;
    for (const row of left) {
      const other = right.next();
      if (row.length !== schema.length || (!other.done && other.value.length !== schema.length))
        return "mismatch-unverifiable";
      if (other.done || row.some((value, column) => value !== other.value[column]))
        return "mismatch";
      if (ordered) {
        if (previous !== undefined && keyCompare(previous, row) > 0) return "mismatch";
        previous = row;
      } else {
        const frame = JSON.stringify(row);
        if (previousFrame !== undefined && previousFrame > frame) return "mismatch-unverifiable";
        previousFrame = frame;
      }
      count++;
    }
    return count === reference.rows && right.next().done ? "match" : "mismatch-unverifiable";
  };
  const numeric = query.id === "agg_numeric_sum" || query.id === "S_q10";
  const normalized: Answer[] = [];
  for (const sample of leftSamples) {
    if (numeric) {
      const dump = await numericReference(postgres(), query.id, {
        ...sample,
        ...(reference.numericAverageInputs === undefined
          ? {}
          : { numericAverageInputs: reference.numericAverageInputs }),
      });
      if (dump === undefined) return "mismatch-unverifiable";
      normalized.push({ dump });
    } else normalized.push(sample);
  }
  // Compare every answer to the opposite engine's cold answer; drift in both warm paths
  // cannot validate itself. Numeric AVG is normalized per sample before exact comparison.
  const [firstRef] = normalized;
  const [firstCandidate, ...warmCandidates] = rightSamples;
  if (!firstRef || !firstCandidate) return "mismatch-unverifiable";
  for (const ref of normalized) {
    const check = compareExact(answerRows(ref, ordered), answerRows(firstCandidate, ordered));
    if (check !== "match") return check;
  }
  for (const sample of warmCandidates) {
    const check = compareExact(answerRows(firstRef, ordered), answerRows(sample, ordered));
    if (check !== "match") return check;
  }
  return "match";
}

export interface WideShape {
  readonly columns: 200 | 500;
  readonly rows: number;
}

type WideVerifierEngine = "next" | "duckdb" | "untyped";

/** An unordered LIMIT asks for any distinct subset, not necessarily the same subset twice. */
export function generatedSubsetLimit(query: Pick<AnalyticsQuery, "id" | "sql" | "check">): number {
  const declared = WIDE_QUERIES.find(({ id }) => id === query.id);
  const limit = Number(/\bLIMIT\s+(\d+)\s*$/i.exec(query.sql)?.[1]);
  const expected = Number(/\bLIMIT\s+(\d+)\s*$/i.exec(declared?.sql ?? "")?.[1]);
  if (
    query.check !== "generated" ||
    declared?.check !== query.check ||
    /\bORDER\s+BY\b/i.test(query.sql) ||
    !Number.isSafeInteger(limit) ||
    limit < 1 ||
    limit !== expected
  )
    throw new WrongResult(`${query.id}: generated subset requires its declared unordered LIMIT`);
  return limit;
}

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
): Promise<{ rows: number; verificationMs: number }> {
  const started = performance.now();
  const verifier = wide === undefined ? undefined : wideVerification(wide, engine);
  let verificationMs = verifier === undefined ? 0 : performance.now() - started;
  let rows = 0;
  for await (const batch of batches) {
    if (verifier !== undefined) {
      const start = performance.now();
      const wrong = verifier.add(batch);
      verificationMs += performance.now() - start;
      if (wrong !== undefined) throw new WrongResult(wrong);
    }
    rows += batch.rows;
  }
  if (wide !== undefined && rows !== wide.rows)
    throw new WrongResult(`expected ${String(wide.rows)} exported rows, got ${String(rows)}`);
  return { rows, verificationMs };
}
