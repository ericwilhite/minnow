/**
 * Chooses how a query evaluates expressions whose output can be larger than their input
 * (`ir/json-expression.ts` `expandingJsonExpression`): `a || b`, `data->>'key'`, a NUMERIC,
 * array or bytes cast to TEXT, a JSON constructor.
 *
 * - **Direct** (`CompileOptions.expansion: "direct"`): the ordinary batch operators, the same as
 *   every other expression. Each evaluates whole batches and splits one under memory pressure.
 * - **Spooled**: `JsonPhaseOperator` (json-phase.ts). It evaluates one row at a time and writes
 *   the finished rows to scratch files, so it can give its memory back and be admitted again with
 *   more. It serves values up to the whole cap, at tens of microseconds and several scratch
 *   records a row.
 *
 * The plan alone cannot tell them apart (`a || b` over two TEXT columns has no static bound), so
 * the choice is made for each execution, before it admits anything: every expanding expression is
 * bounded from the widths of the values it will read. Direct is chosen only when each bound is
 * known and small beside the cap, and its operator admits room for the widest row up front. An
 * unknown bound (an aggregated text) keeps the spooled plan. The
 * operators above reserve a step for the widest row a direct projection delivers, as they do for
 * a spooled phase's measured row (`expansionProgressBytes`): their reads bound stored values only.
 *
 * A recursive CTE's values have no bound: each level can be wider than the one before, so a phase
 * could not be sized either. A plan with one is always direct, and admits room for short values.
 *
 * The bounds decide between two correct plans. They are not limits: a value past its bound still
 * grows its operator's grant like any other.
 */
import type { AggregateCall, PhysicalPlan, Rel, ScalarExpr } from "../ir/ir.js";
import { expandingJsonExpression, jsonExpression } from "../ir/json-expression.js";
import { operandsOf } from "../ir/operands.js";
import { LARGE_VALUE_BYTES } from "../page/large-value.js";
import { boundSource, readValue } from "../page/read-bounds.js";
import { utf8Length } from "../utf8.js";
import {
  captureTableStamps,
  isPlanSizingCacheEnabled,
  matchTableStamps,
  putBoundedSizingEntry,
  type SizingSpace,
  type TableStamp,
} from "./plan-sizing-cache.js";
import {
  columnInputBytes,
  expressionInputBytes,
  FIXED_TEXT_BYTES,
  type InputSizes,
} from "./input-size-plan.js";
import { BATCH_ROWS } from "../vector/vector.js";
import type { PhysicalType } from "../types.js";
import type { ParameterValue } from "./executor.js";
import { childrenOf } from "./recursive.js";
import type { Program, QueryRuntime } from "./run.js";
import { runSliced, Slice, type SlicedJob } from "./slices.js";

type MaybePromise<T> = T | Promise<T>;
type Site = Extract<Rel, { op: "project" | "filter" }>;

/** A direct expression's widest value is at most this share of the cap (4 MiB of 256 MiB). */
const DIRECT_SHARE = 64;
/** The most room a batch of short values is admitted. */
const STEP_BYTES = 1 << 20;
/** PostgreSQL's longest NUMERIC text: 131,072 digits, 16,383 decimals, a sign and a point. */
const NUMERIC_TEXT_BYTES = 131_072 + 16_383 + 2;

/** Types whose values can be any width. */
const WIDE_KINDS = new Set(["text", "bytes", "json", "array", "decimal", "enum"]);

/** `of`, worked out once per expression: a chain's parts would each walk it again. */
function memoized<T>(of: (expr: ScalarExpr) => T): (expr: ScalarExpr) => T {
  const known = new Map<ScalarExpr, { readonly value: T }>();
  return (expr) => {
    let hit = known.get(expr);
    if (hit === undefined) known.set(expr, (hit = { value: of(expr) }));
    return hit.value;
  };
}

const siteExprs = (site: Site): readonly ScalarExpr[] =>
  site.op === "project" ? site.exprs : [site.predicate];

/**
 * The projections and filters of `root` that evaluate an expanding expression. In a plan with
 * none, those of the other resumable ones (`data->>'key'` over JSON, `text::json`): their output
 * is no longer than their input, so no phase spools them, but they too run a row at a time
 * unless their values are known to be small.
 */
export function expansionSites(root: Rel): readonly Site[] {
  const expanding = sitesOf(root, expandingJsonExpression);
  return expanding.length > 0 ? expanding : sitesOf(root, jsonExpression);
}
/**
 * The `sites` below an aggregate that builds JSON, an array or text, when others are above it.
 * Its result has no width bound, so what reads that result is spooled; but each of its input rows
 * may still be small, and there are many more of them.
 */
export function sitesUnderAggregates(
  root: Rel,
  sites: readonly Site[],
  builds: (call: AggregateCall) => boolean,
): readonly Site[] {
  const inner: Site[] = [];
  const visit = (rel: Rel, under: boolean): void => {
    if (under) {
      const site = sites.find(({ id }) => id === rel.id);
      if (site !== undefined) inner.push(site);
    }
    under ||= rel.op === "aggregate" && rel.aggregates.some(builds);
    for (const input of childrenOf(rel)) visit(input, under);
  };
  visit(root, false);
  return inner.length < sites.length ? inner : [];
}
function sitesOf(root: Rel, evaluates: (expr: ScalarExpr) => boolean): readonly Site[] {
  const sites: Site[] = [];
  const visit = (rel: Rel): void => {
    if ((rel.op === "project" || rel.op === "filter") && siteExprs(rel).some(evaluates))
      sites.push(rel);
    for (const input of childrenOf(rel)) visit(input);
  };
  visit(root);
  return sites;
}

/** Whether `site` computes a text, bytes, JSON or array value: as wide as what it reads. */
export function makesValues(site: Site): boolean {
  return siteExprs(site).some(makesValue);
}
const holdsAnyWidth = (type: PhysicalType): boolean =>
  ["text", "bytes", "json", "array"].includes(type.kind);
function makesValue(expr: ScalarExpr): boolean {
  return (
    (expr.op !== "column" && expr.op !== "literal" && holdsAnyWidth(expr.type)) ||
    operandsOf(expr).some(makesValue)
  );
}

/** Aggregates whose value is one of those they read. */
const PICKS_A_VALUE = new Set(["min", "max", "single_value", "mode", "percentile_disc"]);

/** Whether `rel` can make a value wider than those it reads. True where that is not known. */
export function widensValues(rel: Rel): boolean {
  switch (rel.op) {
    case "scan":
    case "fetch":
    case "keyLookup":
    case "indexRange":
    case "fts":
    case "series":
    case "sort":
    case "limit":
    case "distinct":
    case "setOp":
      return false;
    case "filter":
    case "project":
      return makesValues(rel);
    case "join":
      return [rel.residual, rel.filter ?? null, ...rel.leftKeys, ...rel.rightKeys].some(
        (expr) => expr !== null && makesValue(expr),
      );
    case "aggregate":
      return rel.aggregates.some(
        (call) =>
          (holdsAnyWidth(call.type) && !PICKS_A_VALUE.has(call.fn)) || call.args.some(makesValue),
      );
    case "window":
      return rel.functions.some((call) => holdsAnyWidth(call.type));
    default:
      return true;
  }
}

/** An integer literal's value; null for any other expression. */
function literalNumber(expr: ScalarExpr | undefined): number | null {
  if (expr?.op !== "literal") return null;
  const data = expr.value.data;
  if (data.layout === "i32") return data.values[0] ?? 0;
  if (data.layout === "int64") return Number(data.values.values[0] ?? 0);
  return null;
}

/**
 * The most bytes a call or cast can produce where `input-size-plan.ts` has no rule (its null
 * selects other admission recipes, so those rules stay as they are). Infinity when unknown.
 */
function expandedBytes(expr: ScalarExpr, bytesOf: (expr: ScalarExpr) => number): number {
  if (expr.op === "literal") return NUMERIC_TEXT_BYTES;
  if (expr.op === "cast") {
    const from = expr.input.type;
    if (from.kind === "decimal") return NUMERIC_TEXT_BYTES;
    const input = bytesOf(expr.input);
    // `\x` and two digits a byte; an array's element, comma and quotes (a stored element takes
    // at least a quarter of its text); JSON's canonical spaces.
    if (from.kind === "bytes") return 2 * input + 2;
    if (from.kind === "array") return from.element.kind === "decimal" ? Infinity : 8 * input + 64;
    if (from.kind === "json" || expr.type.kind === "json") return 2 * input;
    return expr.type.kind === "decimal" ? NUMERIC_TEXT_BYTES : 8 * input + 64;
  }
  if (expr.op !== "call") return Infinity;
  const at = (index: number): number => {
    const arg = expr.args[index];
    return arg === undefined ? 0 : bytesOf(arg);
  };
  const total = (factor: number, each: number): number =>
    expr.args.reduce((sum, arg) => sum + factor * bytesOf(arg) + each, 0);
  if (expr.type.kind === "decimal") return NUMERIC_TEXT_BYTES;
  switch (expr.fn) {
    case "substr":
    case "btrim":
    case "ltrim":
    case "rtrim":
    case "left":
    case "right":
    case "reverse":
    case "split_part":
    case "regexp_substr":
    case "json_query":
    case "json_value":
    case "json_extract_path":
    case "json_extract_path_text":
    case "jsonb_delete":
    case "jsonb_delete_keys":
    case "array_at":
    case "lower_c":
    case "upper_c":
    case "initcap_c":
      return at(0);
    case "json_typeof":
    case "jsonb_typeof":
      return 8;
    case "jsonb_concat":
      return at(0) + at(1) + 4;
    case "jsonb_set":
      // A new key is an element of the path, escaped (`\u0001`), and its separators.
      return at(0) + 6 * at(1) + at(2) + 8;
    case "greatest":
    case "least":
      return expr.args.reduce((most, arg) => Math.max(most, bytesOf(arg)), 0);
    case "initcap":
      return 3 * at(0);
    case "translate":
      return 4 * at(0);
    case "overlay":
      return at(0) + at(1);
    case "replace":
      // At worst every byte of the subject is a match.
      return at(0) * Math.max(1, at(2));
    case "quote_literal":
    case "quote_ident":
      return 2 * at(0) + 3;
    case "md5":
    case "chr":
    case "to_hex":
      return 32;
    case "to_char":
      return 64 * at(1) + 256;
    case "lpad":
    case "rpad": {
      const length = literalNumber(expr.args[1]);
      return length === null ? Infinity : 4 * Math.max(0, length);
    }
    case "repeat": {
      const times = literalNumber(expr.args[1]);
      return times === null ? Infinity : Math.max(0, times) * at(0);
    }
    case "concat_ws":
      return total(1, at(0));
    case "array_cat":
    case "array_append":
    case "array_prepend":
    case "array_construct":
      return total(2, 64);
    case "json_object":
    case "json_record":
    case "json_record_value":
    case "json_build_object":
    case "jsonb_build_object":
    case "json_build_array":
    case "jsonb_build_array":
    case "json_array":
    case "to_json":
    case "to_jsonb":
      return total(2, 8) + 8;
    default:
      return Infinity;
  }
}

/** A client value's bytes as UTF-8 text or JSON, or a bound on them, without encoding it. */
function parameterBytes(value: ParameterValue, depth = 0): number {
  if (value === null) return 0;
  if (typeof value === "string")
    return value.length > 1 << 20 ? 3 * value.length : utf8Length(value);
  if (value instanceof Uint8Array) return value.byteLength;
  if (typeof value !== "object" || value instanceof Date) return FIXED_TEXT_BYTES;
  // A long list costs more to walk than it can save.
  if (value.length > 1024 || depth > 4) return Infinity;
  let bytes = 16;
  for (const item of value) bytes += 8 + parameterBytes(item, depth + 1);
  return bytes;
}

/** The widest value of a client batch column. */
function batchColumnBytes(
  column: NonNullable<QueryRuntime["request"]["input"]>["columns"][number] | undefined,
): number {
  if (column === undefined) return Infinity;
  let bytes = 0;
  if (column.kind === "utf8") {
    const { offsets } = column;
    for (let row = 1; row < offsets.length; row++)
      bytes = Math.max(bytes, (offsets[row] ?? 0) - (offsets[row - 1] ?? 0));
  } else if (column.kind === "values") {
    for (const value of column.values) bytes = Math.max(bytes, parameterBytes(value));
  } else bytes = FIXED_TEXT_BYTES;
  return bytes;
}

type TableRel = Extract<Rel, { op: "scan" | "keyLookup" | "indexRange" | "fetch" }>;

/** The widest row each site handles, by relation id. */
interface RowBounds {
  /** Every value the site's expressions compute for it: infinite without a bound. */
  readonly rows: ReadonlyMap<number, number>;
  /** The columns a projection delivers. */
  readonly outputs: ReadonlyMap<number, number>;
}

interface ExpansionDeps {
  readonly paramSlots: Set<number>;
  readonly tableIds: Set<number>;
}

function paramSlotWidth(runtime: QueryRuntime, slot: number): number {
  const native = runtime.nativeParameters;
  return native !== null
    ? (native.slotBytes[slot] ?? native.largestSlot)
    : parameterBytes(runtime.request.parameters[slot] ?? null);
}

/**
 * The bytes of the widest row each site's expressions can produce, or null when an expanding
 * expression has no bound or one above this execution's limit.
 */
function* rowBounds(
  runtime: QueryRuntime,
  plan: PhysicalPlan,
  sites: readonly Site[],
  /** The plan is direct whatever its values are: assume a recursion's are short. */
  only: boolean,
  deps?: ExpansionDeps,
): SlicedJob<RowBounds | null> {
  const limit = runtime.sizingBytes / DIRECT_SHARE;
  const wanted = new Map<TableRel, Set<number>>();
  const widths = new Map<TableRel, Map<number, number>>();
  const tables = new Map<number, TableRel>();
  const register = (rel: Rel): void => {
    if ("tableId" in rel && "columns" in rel) tables.set(rel.id, rel);
    if ("input" in rel) register(rel.input);
    if ("left" in rel && "right" in rel) {
      register(rel.left);
      register(rel.right);
    }
    if ("inputs" in rel) for (const input of rel.inputs) register(input);
    if (rel.op === "recursive") {
      register(rel.base);
      register(rel.step);
    }
  };
  register(plan.root);
  let measured = false;
  const batch = new Map<number, number>();
  const sizesIn = (slots: ReadonlySet<number>, cteSlots: ReadonlySet<number>): InputSizes => ({
    parameter: (slot) => {
      if (slot < plan.placeholderCount) {
        deps?.paramSlots.add(slot);
        return paramSlotWidth(runtime, slot);
      }
      // A scalar subquery's value is as wide as the column it returns.
      const init = plan.initPlans.find((entry) => entry.slot === slot);
      if (init === undefined || slots.has(slot)) return Infinity;
      register(init.plan);
      return (
        columnInputBytes(init.plan, 0, sizesIn(new Set([...slots, slot]), cteSlots)) ?? Infinity
      );
    },
    cte: (slot, column, coefficient) => {
      const entry = plan.ctePlans?.find((item) => item.slot === slot);
      if (entry === undefined || cteSlots.has(slot)) return null;
      register(entry.plan);
      return columnInputBytes(
        entry.plan,
        column,
        sizesIn(slots, new Set([...cteSlots, slot])),
        coefficient,
      );
    },
    source: (id, column) => {
      const rel = tables.get(id);
      if (rel === undefined) return Infinity;
      if (measured) return widths.get(rel)?.get(column) ?? Infinity;
      const columns = wanted.get(rel) ?? new Set<number>();
      columns.add(column);
      wanted.set(rel, columns);
      deps?.tableIds.add(rel.tableId);
      return 0;
    },
    input: (column) => {
      let bytes = batch.get(column);
      if (bytes === undefined) {
        bytes = batchColumnBytes(runtime.request.input?.columns[column]);
        batch.set(column, bytes);
      }
      return bytes;
    },
    ...(only ? { recursive: LARGE_VALUE_BYTES } : {}),
    expanded: (expr, input, sizes) => {
      const bytesOf = (arg: ScalarExpr): number =>
        WIDE_KINDS.has(arg.type.kind)
          ? (expressionInputBytes(arg, input, sizes) ?? Infinity)
          : FIXED_TEXT_BYTES;
      return expandedBytes(expr, bytesOf);
    },
  });
  const sizes = sizesIn(new Set(), new Set());
  const counts = memoized(
    sites.some((site) => siteExprs(site).some(expandingJsonExpression))
      ? expandingJsonExpression
      : jsonExpression,
  );
  const size = (): RowBounds | null => {
    const rows = new Map<number, number>();
    const outputs = new Map<number, number>();
    for (const site of sites) {
      const bytesOf = memoized((expr) => expressionInputBytes(expr, site.input, sizes) ?? Infinity);
      // Infinite once an expression has no bound or a large one.
      let row = 0;
      const visit = (expr: ScalarExpr): void => {
        if (row === Infinity || !counts(expr)) return;
        // Every expanding part holds its own output until the row is delivered.
        const bytes = bytesOf(expr);
        row += bytes <= limit ? bytes : Infinity;
        operandsOf(expr).forEach(visit);
      };
      siteExprs(site).forEach(visit);
      if (!only && row > 2 * limit) return null;
      rows.set(site.id, row);
      if (site.op !== "project") continue;
      let delivered = 0;
      for (const expr of site.exprs) {
        if (!WIDE_KINDS.has(expr.type.kind)) continue;
        const bytes = bytesOf(expr);
        // What a source reads without a bound is in its own read's step.
        if (bytes !== Infinity) delivered += bytes;
        else if (counts(expr)) delivered += limit;
      }
      outputs.set(site.id, delivered);
    }
    return { rows, outputs };
  };
  // First which columns the expressions read; an unknown bound ends it before any is measured.
  if (size() === null) return null;
  for (const [rel, columns] of wanted) {
    const found = new Map<number, number>();
    widths.set(rel, found);
    for (const column of columns) {
      const id = rel.columns[column];
      const output = rel.op === "fetch" ? rel.input.output.length + column : column;
      const type = rel.output[output]?.type;
      if (id === undefined || type === undefined) return null;
      if (type.kind === "text" && type.maxLength !== undefined) {
        found.set(column, 4 * type.maxLength);
        continue;
      }
      const rows = runtime.storedRows(rel.tableId);
      if (rows === 0) {
        found.set(column, 0);
        continue;
      }
      // A few rows are bounded by the pages that hold them, whose directories are read anyway.
      const few = rows !== null && rows < BATCH_ROWS;
      const bound = yield* readValue(
        boundSource(
          runtime.sourceView(),
          {
            id: rel.id,
            tableId: rel.tableId,
            columns: [id],
            types: [type],
            // One row's values: a memtable reports its widest row, a stored group its widest
            // out-of-line value. Neither reads a value.
            batchRows: 1,
            ...(few ? { singleValueBound: true, coarseValue: true } : {}),
            stagingBytes: 0,
            windowBytes: 0,
            rows: null,
          },
          runtime.governor,
          runtime.signal,
          1,
          1,
        ),
      );
      // `progress` is four copies of that value. A stored group keeps values up to
      // `LARGE_VALUE_BYTES` in its pages without recording how wide they are.
      found.set(
        column,
        few && bound.valueBytes !== undefined
          ? bound.valueBytes
          : Math.max(bound.progress / 4, LARGE_VALUE_BYTES),
      );
    }
  }
  measured = true;
  return size();
}

/** Whether `rel` contains a join (whose output can combine an unprojected side with an expanded one). */
function hasJoin(rel: Rel): boolean {
  if ("left" in rel && "right" in rel) return true;
  if ("inputs" in rel) return rel.inputs.some(hasJoin);
  if (rel.op === "recursive") return hasJoin(rel.base) || hasJoin(rel.step);
  return "input" in rel ? hasJoin(rel.input) : false;
}

/**
 * Expanded bytes in the widest row `rel` delivers, given each projection's. `stacked` combines a
 * projection's with those of the rows it reads.
 */
function deliveredBytes(
  rel: Rel,
  projected: ReadonlyMap<number, number>,
  stacked: (own: number, input: number) => number,
): number {
  const of = (input: Rel): number => deliveredBytes(input, projected, stacked);
  if ("left" in rel && "right" in rel) return of(rel.left) + of(rel.right);
  if ("inputs" in rel) return rel.inputs.reduce((most, input) => Math.max(most, of(input)), 0);
  if (rel.op === "recursive") return Math.max(of(rel.base), of(rel.step));
  const own = rel.op === "project" ? (projected.get(rel.id) ?? 0) : 0;
  return stacked(own, "input" in rel ? of(rel.input) : 0);
}

/** What a direct plan sets aside for one row of its projections and filters. */
export interface ExpansionReserve {
  /** Each site's step, by relation id. */
  readonly rows: ReadonlyMap<number, number>;
  /** Expanded bytes in the widest delivered row. */
  readonly delivered: number;
  /** An operator's step holds the stored row beside the delivered one. */
  readonly besideSource: boolean;
  /** The step of an operator that only reads an expanded value. */
  readonly computes: number;
}
const chosen = new WeakMap<
  QueryRuntime,
  { readonly reserve: ExpansionReserve; readonly least: ExpansionReserve }
>();

/** Active expansion reserve for `runtime`, or null when the plan is not direct-expanded. */
export function expansionReserve(runtime: QueryRuntime): ExpansionReserve | null {
  return chosen.get(runtime)?.reserve ?? null;
}

/**
 * Bytes a direct projection or filter admits (0 in any other plan): its widest row, and room
 * for a batch of them while that is small beside the cap. An operator above that retains its
 * input may take every other free byte. With room for one row only, the projection would then
 * deliver one-row batches for the rest of the query. An operator that only reads an expanded value
 * (`md5(max(a || b))`) needs room for its own result for the same reason: `computes` admits it one
 * delivered row.
 */
export function expansionStepBytes(runtime: QueryRuntime, rel: number, computes = false): number {
  const reserve = chosen.get(runtime)?.reserve;
  const row = reserve?.rows.get(rel) ?? 0;
  if (row === 0) return computes ? (reserve?.computes ?? 0) : 0;
  return Math.max(
    row,
    Math.min(BATCH_ROWS * row, Math.floor(runtime.sizingBytes / DIRECT_SHARE), STEP_BYTES),
  );
}

/** `JsonWorkspace.quick`: a fourth of a batch's step, or less under a small cap. */
export function expansionQuickBytes(runtime: QueryRuntime): number {
  return Math.min(STEP_BYTES / 4, Math.floor(runtime.sizingBytes / DIRECT_SHARE));
}

/** Expanded bytes in the widest row a direct plan's projections deliver (0 for other plans). */
export function expansionDeliveredBytes(runtime: QueryRuntime): number {
  return chosen.get(runtime)?.reserve.delivered ?? 0;
}

/**
 * The step a direct plan's operators and result need for one delivered row: four copies, the
 * measure `ReadBound.progress` (`sourceProgress`) uses for stored values. 0 for any other plan.
 */
export function expansionProgressBytes(runtime: QueryRuntime, sourceProgress: number): number {
  const reserve = chosen.get(runtime)?.reserve;
  if (reserve === undefined || reserve.delivered === 0) return 0;
  const delivered = 4 * reserve.delivered;
  return reserve.besideSource ? sourceProgress + delivered : Math.max(sourceProgress, delivered);
}

/** Whether `tightenExpansion` would change anything: never in a plan that is not direct. */
export function expansionTightens(runtime: QueryRuntime): boolean {
  const picked = chosen.get(runtime);
  return picked !== undefined && picked.reserve !== picked.least;
}

/**
 * Sets less aside from now on, for a plan whose first reserve is over what admission can grant:
 * its operators then grow for the rest.
 */
export function tightenExpansion(runtime: QueryRuntime): void {
  const picked = chosen.get(runtime);
  if (picked !== undefined) chosen.set(runtime, { reserve: picked.least, least: picked.least });
}

/** The least a direct plan's reservation asks for, with this execution's parameters. */
export function expansionMinimumBytes(
  runtime: QueryRuntime,
  entries: Parameters<QueryRuntime["boundMinimumBytes"]>[0],
): number {
  if (runtime.nativeParameters !== null)
    return runtime.boundMinimumBytes(entries, runtime.nativeParameters);
  const slotBytes = runtime.request.parameters.map((value) => parameterBytes(value));
  return runtime.boundMinimumBytes(entries, {
    bytes: slotBytes.reduce((sum, bytes) => sum + bytes, 0),
    largestSlot: slotBytes.reduce((most, bytes) => Math.max(most, bytes), 0),
    slotBytes,
  });
}

interface CachedExpansion {
  readonly sizingBytes: number;
  readonly capBytes: number;
  readonly reserveBytes: number;
  readonly paramSlots: readonly number[];
  readonly paramWidths: readonly number[];
  readonly stamps: readonly TableStamp[];
  readonly bounds: RowBounds | null;
}

/**
 * The program of a plan with expanding expressions: `direct` when this execution's values are
 * known to be small, else `spooled`. `mixed` is for an execution whose only values without a
 * bound come out of an aggregate: its program runs `mixed.sites` as batches and spools the rest.
 * `spooled` is null for a plan no phase can evaluate; its wide values run in `direct` too, admitted
 * as the widest small ones and grown from there.
 */
export function chooseExpansion(
  plan: PhysicalPlan,
  sites: readonly Site[],
  direct: Program,
  spooled: (() => Program | null) | null,
  mixed: { readonly sites: readonly Site[]; readonly program: () => Program | null } | null = null,
): Program {
  const joined = hasJoin(plan.root);
  const mainCache = new WeakMap<SizingSpace, CachedExpansion[]>();
  const mixedCache = new WeakMap<SizingSpace, CachedExpansion[]>();
  const cacheablePlan = plan.initPlans.length === 0 && (plan.ctePlans?.length ?? 0) === 0;
  const attempt = (
    runtime: QueryRuntime,
    sink: Parameters<Program>[1],
    candidates: readonly Site[],
    batched: Program,
    otherwise: (() => MaybePromise<void>) | null,
    cache: WeakMap<SizingSpace, CachedExpansion[]>,
  ): MaybePromise<void> => {
    const run = (bounds: RowBounds | null): MaybePromise<void> => {
      if (bounds === null && otherwise !== null) return otherwise();
      const limit = Math.floor(runtime.sizingBytes / DIRECT_SHARE);
      const short = new Map(candidates.map((site) => [site.id, limit]));
      const { rows, outputs } = bounds ?? { rows: short, outputs: short };
      // A plan that is direct with wide values too admits them as the widest small ones.
      const roomy = [...rows.values()].every((row) => row <= 2 * limit) ? rows : short;
      const computed = deliveredBytes(plan.root, roomy, (own, input) => own + input);
      const atMost = (widths: ReadonlyMap<number, number>) =>
        new Map([...widths].map(([id, bytes]) => [id, Math.min(limit, bytes)]));
      const delivered = deliveredBytes(plan.root, atMost(outputs), Math.max);
      chosen.set(runtime, {
        reserve: { rows: roomy, delivered: computed, besideSource: true, computes: computed },
        // A projection's columns include those it carries from its input, but not the other side
        // of a join.
        least: {
          rows: atMost(rows),
          delivered,
          besideSource: joined,
          computes: Math.min(limit, delivered),
        },
      });
      return batched(runtime, sink);
    };
    const canCache =
      cacheablePlan &&
      isPlanSizingCacheEnabled() &&
      !runtime.leastJoins &&
      runtime.request.input === undefined &&
      runtime.request.governor.capBytes -
        runtime.request.governor.reserveBytes -
        runtime.request.governor.usedBytes >=
        65536;
    if (canCache) {
      const entries = cache.get(runtime.view.pages);
      if (entries !== undefined) {
        const { capBytes, reserveBytes } = runtime.request.governor;
        const view = runtime.sourceView();
        for (let i = entries.length - 1; i >= 0; i--) {
          const entry = entries[i];
          if (entry === undefined) continue;
          if (
            entry.sizingBytes !== runtime.sizingBytes ||
            entry.capBytes !== capBytes ||
            entry.reserveBytes !== reserveBytes
          )
            continue;
          let paramsMatch = true;
          for (let p = 0; p < entry.paramSlots.length; p++) {
            const slot = entry.paramSlots[p];
            if (slot === undefined || paramSlotWidth(runtime, slot) !== entry.paramWidths[p]) {
              paramsMatch = false;
              break;
            }
          }
          if (!paramsMatch) continue;
          if (matchTableStamps(view, runtime.view.catalog, entry.stamps)) return run(entry.bounds);
        }
      }
    }
    const deps: ExpansionDeps | undefined = canCache
      ? { paramSlots: new Set(), tableIds: new Set() }
      : undefined;
    const finish = (bounds: RowBounds | null): MaybePromise<void> => {
      if (deps !== undefined && isPlanSizingCacheEnabled()) {
        const tableIds = [...deps.tableIds];
        const stamps = captureTableStamps(runtime.sourceView(), runtime.view.catalog, tableIds);
        if (stamps !== null) {
          const paramSlots = [...deps.paramSlots];
          const paramWidths = paramSlots.map((slot) => paramSlotWidth(runtime, slot));
          putBoundedSizingEntry(cache, runtime.view.pages, {
            sizingBytes: runtime.sizingBytes,
            capBytes: runtime.request.governor.capBytes,
            reserveBytes: runtime.request.governor.reserveBytes,
            paramSlots,
            paramWidths,
            stamps,
            bounds,
          });
        }
      }
      return run(bounds);
    };
    const rows = runSliced(
      rowBounds(runtime, plan, candidates, otherwise === null, deps),
      new Slice(Infinity),
      () => undefined,
    );
    return rows instanceof Promise ? rows.then(finish) : finish(rows);
  };
  const program: Program = (runtime, sink) =>
    attempt(
      runtime,
      sink,
      sites,
      direct,
      spooled === null
        ? null
        : () => {
            const fallback = spooled();
            if (fallback === null) return attempt(runtime, sink, sites, direct, null, mainCache);
            const mixedProgram = mixed?.program() ?? null;
            return mixed === null || mixedProgram === null
              ? fallback(runtime, sink)
              : attempt(
                  runtime,
                  sink,
                  mixed.sites,
                  mixedProgram,
                  () => fallback(runtime, sink),
                  mixedCache,
                );
          },
      mainCache,
    );
  // Admission is atomic for every compiled plan (`FtsPlan.wrap`).
  return Object.assign(program, { atomic: direct.atomic === true });
}
