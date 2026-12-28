/** Per-value admission provenance. Unknown expanding expressions retain the legacy recipe.
 * Walks only plan metadata: no evaluation, caller-value reads or JSON/data allocation. */
import { constantNull, constantBool } from "./expression-reach.js";
import type { ReadBound } from "../page/read-bounds.js";
import type { Rel, ScalarExpr } from "../ir/ir.js";
/** Progress may be only its floor for inline/dictionary pages. The separately
 * reported logical value bound still covers every decoded cell. */
export function sourceValueBytes(bound: Pick<ReadBound, "progress" | "valueBytes">): number {
  return Math.max(bound.progress / 4, bound.valueBytes ?? 0);
}
export interface InputSizes {
  parameter(slot: number): number;
  source(id: number, column: number, coefficient: number): number | null;
  saved?(id: number, column: number): number | undefined;
  /** Value width of a column produced by a shared CTE (`cteScan`). */
  cte?(slot: number, column: number, coefficient: number): number | null;
  /** The widest value of a client batch's column (an `input` relation). */
  input?(column: number): number;
  /** Bounds a call, cast or literal no rule here covers (exec/expansion.ts). */
  expanded?(expr: ScalarExpr, input: Rel, sizes: InputSizes): number;
  /** The width to assume for a recursion's values, which have no bound. */
  readonly recursive?: number;
}
const sum = (values: ReadonlyArray<number | null>): number | null =>
  values.some((value) => value === null)
    ? null
    : values.reduce<number>((n, value) => n + (value ?? 0), 0);
function maximum(values: ReadonlyArray<number | null>): number | null {
  let largest = 0;
  for (const value of values) {
    if (value === null) return null;
    largest = Math.max(largest, value);
  }
  return largest;
}
const variable = (kind: string) =>
  ["text", "bytes", "json", "array", "decimal", "enum"].includes(kind);

interface ColumnTarget {
  readonly rel: Rel;
  readonly column: number;
}
/** Memoized leaf-forward targets for immutable Rel chains (joins, filters, sorts, pure projections). */
const forwardCache = new WeakMap<Rel, Array<ColumnTarget | undefined>>();

function resolveForward(rel: Rel, column: number): ColumnTarget {
  let table = forwardCache.get(rel);
  const hit = table?.[column];
  if (hit !== undefined) return hit;

  let cur: Rel = rel;
  let col = column;
  let path: Array<{ readonly rel: Rel; readonly col: number }> | null = null;
  for (;;) {
    let nextRel: Rel | null = null;
    let nextCol = col;
    switch (cur.op) {
      case "join": {
        const leftWidth = cur.left.output.length;
        if (col < leftWidth) {
          nextRel = cur.left;
        } else if (col < leftWidth + cur.right.output.length) {
          nextRel = cur.right;
          nextCol = col - leftWidth;
        }
        break;
      }
      case "filter":
      case "limit":
      case "sort":
      case "distinct":
        nextRel = cur.input;
        break;
      case "fts":
      case "window":
      case "fetch":
        if (col < cur.input.output.length) nextRel = cur.input;
        break;
      case "project": {
        const expr = cur.exprs[col];
        if (expr?.op === "column") {
          nextRel = cur.input;
          nextCol = expr.index;
        }
        break;
      }
      default:
        break;
    }
    if (nextRel === null) break;
    path ??= [];
    path.push({ rel: cur, col });
    const nextHit = forwardCache.get(nextRel)?.[nextCol];
    if (nextHit !== undefined) {
      cur = nextHit.rel;
      col = nextHit.column;
      break;
    }
    cur = nextRel;
    col = nextCol;
  }

  const target: ColumnTarget = { rel: cur, column: col };
  if (path !== null) {
    for (let i = 0; i < path.length; i++) {
      const step = path[i];
      if (step === undefined) continue;
      let entries = forwardCache.get(step.rel);
      if (entries === undefined) {
        entries = [];
        forwardCache.set(step.rel, entries);
      }
      entries[step.col] = target;
    }
  } else {
    if (table === undefined) {
      table = [];
      forwardCache.set(rel, table);
    }
    table[column] = target;
  }
  return target;
}
export function expressionInputBytes(
  expr: ScalarExpr,
  input: Rel,
  sizes: InputSizes,
  coefficient = 1,
): number | null {
  const unknown = (): number | null =>
    sizes.expanded === undefined ? null : coefficient * sizes.expanded(expr, input, sizes);
  if (!variable(expr.type.kind)) return 16 * coefficient;
  switch (expr.op) {
    case "column":
      return columnInputBytes(input, expr.index, sizes, coefficient);
    case "param":
      return coefficient * sizes.parameter(expr.slot);
    case "literal": {
      if (expr.value.validity && ((expr.value.validity[0] ?? 0) & 1) === 0) return 0;
      const data = expr.value.data;
      if (data.layout === "decimal" && data.coefficients.repr === "wide") return unknown();
      return (
        coefficient *
        (data.layout === "varlen" ? (data.offsets[1] ?? 0) - (data.offsets[0] ?? 0) : 16)
      );
    }
    case "cast":
      return castBytes(expr.input, expr.type, input, sizes, coefficient) ?? unknown();
    case "case": {
      const values: Array<number | null> = [];
      let otherwise = true;
      for (const branch of expr.branches) {
        const condition = constantBool(branch.when);
        if (condition === false || condition === null) continue;
        values.push(expressionInputBytes(branch.then, input, sizes, coefficient));
        if (condition === true) {
          otherwise = false;
          break;
        }
      }
      if (otherwise && expr.otherwise)
        values.push(expressionInputBytes(expr.otherwise, input, sizes, coefficient));
      return maximum(values);
    }
    case "call": {
      const first = expr.args[0];
      if (["upper", "lower"].includes(expr.fn))
        return first ? expressionInputBytes(first, input, sizes, 3 * coefficient) : 0;
      if (["nullif", "json_get", "json_get_text", "upper_c", "lower_c"].includes(expr.fn))
        return first ? expressionInputBytes(first, input, sizes, coefficient) : 0;
      if (expr.fn === "coalesce") {
        const values: Array<number | null> = [];
        for (const arg of expr.args) {
          const isNull = constantNull(arg);
          if (isNull !== true) values.push(expressionInputBytes(arg, input, sizes, coefficient));
          if (isNull === false) break;
        }
        return maximum(values);
      }
      if (["concat", "textcat"].includes(expr.fn))
        return sum(expr.args.map((arg) => expressionInputBytes(arg, input, sizes, coefficient)));
      return unknown();
    }
    default:
      return 16 * coefficient;
  }
}
export function columnInputBytes(
  rel: Rel,
  column: number,
  sizes: InputSizes,
  coefficient = 1,
): number | null {
  const type = rel.output[column]?.type;
  if (type && !variable(type.kind)) return 16 * coefficient;
  if (sizes.saved === undefined) {
    const resolved = resolveForward(rel, column);
    rel = resolved.rel;
    column = resolved.column;
  } else {
    const saved = sizes.saved(rel.id, column);
    if (saved !== undefined) return coefficient * saved;
  }
  switch (rel.op) {
    case "scan":
    case "keyLookup":
    case "indexRange": {
      const bytes = sizes.source(rel.id, column, coefficient);
      return bytes === null ? null : coefficient * bytes;
    }
    case "fts":
      return column < rel.input.output.length
        ? columnInputBytes(rel.input, column, sizes, coefficient)
        : 16 * coefficient;
    case "project": {
      const expr = rel.exprs[column];
      return expr ? expressionInputBytes(expr, rel.input, sizes, coefficient) : null;
    }
    case "values":
      return maximum(
        rel.rows.map((row) => {
          const expr = row[column];
          return expr ? expressionInputBytes(expr, rel, sizes, coefficient) : null;
        }),
      );
    case "filter":
    case "limit":
    case "sort":
    case "distinct":
      return columnInputBytes(rel.input, column, sizes, coefficient);
    case "fetch": {
      if (column < rel.input.output.length)
        return columnInputBytes(rel.input, column, sizes, coefficient);
      const bytes = sizes.source(rel.id, column - rel.input.output.length, coefficient);
      return bytes === null ? null : coefficient * bytes;
    }
    case "join":
      return column < rel.left.output.length
        ? columnInputBytes(rel.left, column, sizes, coefficient)
        : column < rel.left.output.length + rel.right.output.length
          ? columnInputBytes(rel.right, column - rel.left.output.length, sizes, coefficient)
          : 16 * coefficient;
    case "aggregate": {
      const key = rel.groupBy[column];
      if (key !== undefined) return columnInputBytes(rel.input, key, sizes, coefficient);
      const call = rel.aggregates[column - rel.groupBy.length];
      return call && ["min", "max"].includes(call.fn) && call.args[0]
        ? expressionInputBytes(call.args[0], rel.input, sizes, coefficient)
        : null;
    }
    case "setOp":
      return maximum(
        rel.inputs.map((child) => columnInputBytes(child, column, sizes, coefficient)),
      );
    case "window":
      return column < rel.input.output.length
        ? columnInputBytes(rel.input, column, sizes, coefficient)
        : variable(rel.output[column]?.type.kind ?? "")
          ? null
          : 16 * coefficient;
    case "input":
      return sizes.input === undefined ? null : coefficient * sizes.input(column);
    case "cteScan":
      return sizes.cte === undefined ? null : sizes.cte(rel.slot, column, coefficient);
    case "series":
      return 16 * coefficient;
    case "recursive":
    case "workTableScan":
      return sizes.recursive === undefined ? null : coefficient * sizes.recursive;
    // A member is a part of its document, and decoding a string never makes it longer.
    case "jsonRows": {
      const document = rel.input.output.length - 1;
      return columnInputBytes(rel.input, Math.min(column, document), sizes, coefficient);
    }
    default:
      return null;
  }
}
/**
 * The longest text of a value of a fixed-width type: an interval's (about 70 bytes, e.g.
 * "-178956970 years -8 mons -2147483648 days -2562047788:00:54.775808") is the longest;
 * integers, floats, dates, times, timestamps with zones, booleans and UUIDs are shorter.
 */
export const FIXED_TEXT_BYTES = 128;

const utf8 = new TextEncoder();

/** An enum value's bytes: its longest label. */
const labelBytes = (labels: readonly string[]): number =>
  labels.reduce((most, label) => Math.max(most, utf8.encode(label).length), 0);

/**
 * A cast's value bytes, where a rule bounds them: the same kind keeps its input's; text from a
 * fixed-width type takes that type's longest text, from an enum its longest label, from a NUMERIC
 * with a declared precision its digits, sign, point and a leading zero. Otherwise unknown (text
 * input functions and bounded text casts come with the text kernels).
 */
function castBytes(
  from: ScalarExpr,
  to: ScalarExpr["type"],
  input: Rel,
  sizes: InputSizes,
  coefficient: number,
): number | null {
  const source = from.type;
  if (source.kind === to.kind) return expressionInputBytes(from, input, sizes, coefficient);
  if (to.kind !== "text") return null;
  if (!variable(source.kind)) return coefficient * FIXED_TEXT_BYTES;
  if (source.kind === "enum") return coefficient * labelBytes(source.labels);
  if (source.kind === "decimal" && source.precision !== null) {
    const precision = source.precision,
      scale = source.scale ?? 0;
    return coefficient * (Math.max(precision, scale, precision - scale) + 3);
  }
  return null;
}

/** Sum physical projections; source prefixes have a separate complete reservation. */
export function projectedInputBytes(
  exprs: readonly ScalarExpr[],
  input: Rel,
  sizes: InputSizes,
): number | null {
  return sum(exprs.map((expr) => expressionInputBytes(expr, input, sizes)));
}
