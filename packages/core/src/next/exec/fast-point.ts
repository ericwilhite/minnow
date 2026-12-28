/**
 * Synchronous fast path for warm OLTP point reads, small key sets, selective index ranges
 * (including index-order LIMIT elision), and keyed `COUNT(*)` existence checks.
 *
 * Everything here is strictly synchronous: if any index block, group root, chunk directory,
 * column page, dictionary, or memory admission would wait or exceed the small-result envelope,
 * all temporary state is closed and `tryFastPoint` returns `false` so `genericProgram` runs
 * unchanged with zero side effects.
 *
 * One case goes on in later tasks: a `COUNT(*)` of more index entries than that, or of index blocks
 * that have to be read (`countOn`). It reads no row and holds one cursor, so the generic program
 * could only add to its work.
 */
import { ownedSignal } from "../signals.js";
import {
  IndexUnavailableError,
  type IndexCursor,
  type IndexRangePlan,
  type KeyRange,
  type MaybePromise,
  type ProbeOutput,
} from "../access/key-index.js";
import {
  MEMORY_CHUNK_ROWS,
  SnapshotReleasedError,
  type MemorySegment,
  type Segment,
  type TableSnapshot,
} from "../access/snapshot.js";
import { DENY_ALL, type BlobRef, type SpaceReader } from "../access/space.js";
import {
  MetadataReader,
  metadataCachesFor,
  parseCharge,
  type GroupRoot,
  type Held,
} from "../access/metadata.js";
import type { Bound, PhysicalPlan, Rel, ScalarExpr } from "../ir/ir.js";
import { encodeKeyBatch, KeyBatch, type KeyColumn } from "../keys/key-encoding.js";
import type { ByteCharge } from "../vector/varlen.js";
import { MemoryAdmissionError, type Grant } from "../memory/governor.js";
import { admitWorkingSet } from "../memory/working-set.js";
import { directoryCacheFor } from "../page/directory-cache.js";
import { admitAhead, ColumnsAhead } from "../page/columns-ahead.js";
import { pagesForPickedRows, type ChunkDirectory } from "../page/directory.js";
import { blobOf } from "../page/reader.js";
import { compareBytes } from "../vector/varlen.js";
import { locatorPosition, locatorSegment } from "../vector/locator.js";
import { isValid, setValid } from "../vector/validity.js";
import { allocateFlat, type FlatVector, type Vector } from "../vector/vector.js";
import { pauseIfDue } from "../task.js";
import type { PhysicalType } from "../types.js";
import { isPromise, type Operator } from "./pipeline.js";
import type { QueryRuntime } from "./run.js";
import { bindParameter, nullParameter } from "./parameters.js";
import {
  CardinalityError,
  ExecutionError,
  ParameterBindError,
  QueryCancelledError,
} from "./errors.js";
import { cursorMinimum, LOOKUP_SIZING_LABEL, noteCounted } from "./index-access.js";
import { PreparationWouldWait } from "./preparation.js";
import { bigAt } from "./kernels/numeric.js";
import { isValidSlot } from "./kernels/vectors.js";
import { isByteCollation } from "./sort-keys.js";
import { columnStoreFixedBytes } from "./column-store.js";
import { ResultSink, resultFrameMetadataBytes } from "./result-sink.js";
import { engineChunkReads, type ChunkPages } from "./scan.js";

type IndexLeaf = Extract<Rel, { op: "keyLookup" | "indexRange" }>;
type SortRel = Extract<Rel, { op: "sort" }>;
type LimitRel = Extract<Rel, { op: "limit" }>;
type ProjectRel = Extract<Rel, { op: "project" }>;
type AggRel = Extract<Rel, { op: "aggregate" }>;

const FAST_MAX_ROWS = 64;
/** Index entries a longer count passes at a time. */
const COUNT_STEP_ROWS = 65_536;
const FAST_MAX_KEYS = 16;
const FAST_MAX_VARLEN_BYTES = 32 * 1024;
const FAST_SCRATCH_BASE_BYTES = 128 * 1024;

// Reusable synchronous-only scratch (never held across any await or passed to async calls).
const EMPTY_LOCATORS = new Float64Array(0);
const SCRATCH_POSITIONS = new Uint32Array(FAST_MAX_ROWS + 1);
const SCRATCH_ORIG_IDX = new Int32Array(FAST_MAX_ROWS + 1);
const ONE_ROW_SEL = { length: 1, selection: null } as const;

function at<T>(arr: readonly T[], i: number): T {
  const value = arr[i];
  if (value === undefined) throw new RangeError(`Missing element ${String(i)}`);
  return value;
}

const COMPILE_CHARGE: ByteCharge = { allocate: () => true, free: () => undefined };

interface PreEncodedKeys {
  readonly kind: "probe";
  readonly keys: readonly Uint8Array[];
}
interface PreEncodedRange {
  readonly kind: "range";
  readonly lower: Uint8Array | null;
  readonly upper: Uint8Array | null;
  readonly empty: boolean;
}
type PreEncodedLeaf = PreEncodedKeys | PreEncodedRange | null;

function encodeDedupKeys(
  tuples: ReadonlyArray<readonly ScalarExpr[]>,
  slots: readonly FlatVector[],
  kb: KeyBatch,
): Uint8Array[] | null {
  const encoded: Uint8Array[] = [];
  for (const tuple of tuples) {
    const key = encodeTupleInto(tuple, slots, kb);
    if (key === "overflow") return null;
    if (key === null) continue;
    let dup = false;
    for (const prev of encoded) {
      if (compareBytes(prev, 0, prev.length, key, 0, key.length) === 0) {
        dup = true;
        break;
      }
    }
    if (!dup) encoded.push(Uint8Array.from(key));
  }
  return encoded;
}

function preEncodeLeaf(leaf: IndexLeaf): PreEncodedLeaf {
  if (leaf.op === "keyLookup") {
    if (!leaf.keys.every((t) => t.every((e) => e.op === "literal"))) return null;
    const kb = new KeyBatch(COMPILE_CHARGE, Infinity, 256);
    try {
      const keys = encodeDedupKeys(leaf.keys, [], kb);
      return keys === null ? null : { kind: "probe", keys };
    } finally {
      kb.close();
    }
  }
  if (
    (leaf.lower !== null && !leaf.lower.keys.every((e) => e.op === "literal")) ||
    (leaf.upper !== null && !leaf.upper.keys.every((e) => e.op === "literal"))
  ) {
    return null;
  }
  const kb = new KeyBatch(COMPILE_CHARGE, Infinity, 256);
  try {
    let lower: Uint8Array | null = null;
    let upper: Uint8Array | null = null;
    for (const side of [0, 1] as const) {
      const bound = side === 0 ? leaf.lower : leaf.upper;
      if (bound === null) continue;
      const enc = encodeTupleInto(bound.keys, [], kb);
      if (enc === "overflow") return null;
      if (enc === null) return { kind: "range", lower: null, upper: null, empty: true };
      if (side === 0) lower = Uint8Array.from(enc);
      else upper = Uint8Array.from(enc);
    }
    return { kind: "range", lower, upper, empty: false };
  } finally {
    kb.close();
  }
}

type FastProjectExpr =
  | { readonly kind: "column"; readonly index: number }
  | { readonly kind: "literal"; readonly value: FlatVector }
  | {
      readonly kind: "param";
      readonly slot: number;
      readonly type: PhysicalType;
      readonly isInitPlan: boolean;
    };

type FastOutputExpr =
  | { readonly kind: "fetch"; readonly fetchIndex: number }
  | { readonly kind: "literal"; readonly value: FlatVector }
  | {
      readonly kind: "param";
      readonly slot: number;
      readonly type: PhysicalType;
      readonly isInitPlan: boolean;
    };

type FastCountOutputExpr =
  | { readonly kind: "count" }
  | { readonly kind: "literal"; readonly value: FlatVector }
  | {
      readonly kind: "param";
      readonly slot: number;
      readonly type: PhysicalType;
      readonly isInitPlan: boolean;
    };

export type FastInitPlanSpec =
  | {
      readonly kind: "single_row";
      readonly innerPlan: PhysicalPlan;
      readonly rowsSpec: FastRowsSpec;
      readonly outputType: PhysicalType;
    }
  | {
      readonly kind: "single_count";
      readonly innerPlan: PhysicalPlan;
      readonly countSpec: FastCountSpec;
      readonly outputType: PhysicalType;
    };

interface FastCountSpec {
  readonly kind: "count";
  readonly leaf: IndexLeaf;
  readonly preEncoded: PreEncodedLeaf;
  readonly innerProject: ProjectRel | null;
  readonly agg: AggRel;
  readonly outerProject: ProjectRel | null;
  readonly countType: PhysicalType;
  readonly outputExprs: readonly FastCountOutputExpr[];
  readonly initPlans: ReadonlyMap<number, FastInitPlanSpec>;
  readonly leafInitSlots: readonly number[];
  readonly outerProjectInitSlots: readonly number[];
}

interface FastSortKey {
  /** Position inside `neededCols` (the fetched columns array). */
  readonly fetchIndex: number;
  readonly type: PhysicalType;
  readonly direction: "asc" | "desc";
  readonly nulls: "first" | "last";
  /** Original catalog column id on the leaf table. */
  readonly columnId: number;
}

interface FastRowsSpec {
  readonly kind: "rows";
  readonly leaf: IndexLeaf;
  readonly preEncoded: PreEncodedLeaf;
  readonly innerProject: ProjectRel | null;
  readonly sort: SortRel | null;
  readonly limit: LimitRel | null;
  readonly outerProject: ProjectRel | null;
  /** Distinct catalog column ids actually needed from `leaf` (for output or sort keys). */
  readonly fetchColumnIds: readonly number[];
  readonly fetchTypes: readonly PhysicalType[];
  /** Output column descriptors (fetched leaf columns, literals, params, or initPlan slots). */
  readonly outputExprs: readonly FastOutputExpr[];
  readonly hasDuplicateOutputs: boolean;
  readonly hasVarlen: boolean;
  readonly sortKeys: readonly FastSortKey[];
  readonly limitBound: Bound | null;
  readonly offsetBound: Bound | null;
  readonly initPlans: ReadonlyMap<number, FastInitPlanSpec>;
  readonly leafInitSlots: readonly number[];
  readonly innerProjectInitSlots: readonly number[];
  readonly outerProjectInitSlots: readonly number[];
}

interface FastValuesSpec {
  readonly kind: "values";
  readonly root: Rel;
  readonly innerValues: Rel | null;
  readonly outputExprs: ReadonlyArray<Exclude<FastOutputExpr, { kind: "fetch" }>>;
  readonly initPlans: ReadonlyMap<number, FastInitPlanSpec>;
  readonly initSlots: readonly number[];
}

export type FastPointSpec = FastCountSpec | FastRowsSpec | FastValuesSpec;

function isSimpleKeyExpr(
  expr: ScalarExpr,
  placeholderCount: number,
  initPlans: ReadonlyMap<number, FastInitPlanSpec>,
): boolean {
  if (expr.op === "literal") return true;
  if (expr.op === "param") return expr.slot < placeholderCount || initPlans.has(expr.slot);
  return false;
}

function isSupportedLeaf(
  rel: Rel,
  placeholderCount: number,
  initPlans: ReadonlyMap<number, FastInitPlanSpec>,
): rel is IndexLeaf {
  if (rel.op === "keyLookup") {
    if (rel.arrayKeys !== undefined) return false;
    if (rel.emitLocator === true) return false;
    if (rel.keys.length === 0 || rel.keys.length > FAST_MAX_KEYS) return false;
    return rel.keys.every(
      (tuple) =>
        tuple.length > 0 && tuple.every((e) => isSimpleKeyExpr(e, placeholderCount, initPlans)),
    );
  }
  if (rel.op === "indexRange") {
    if (rel.emitLocator) return false;
    // Unbounded full-index scans belong to the key-order / generic path.
    if (rel.lower === null && rel.upper === null) return false;
    if (
      rel.lower !== null &&
      !rel.lower.keys.every((e) => isSimpleKeyExpr(e, placeholderCount, initPlans))
    )
      return false;
    if (
      rel.upper !== null &&
      !rel.upper.keys.every((e) => isSimpleKeyExpr(e, placeholderCount, initPlans))
    )
      return false;
    return true;
  }
  return false;
}

function collectLeafInitSlots(
  leaf: IndexLeaf,
  initPlans: ReadonlyMap<number, FastInitPlanSpec>,
): number[] {
  const out: number[] = [];
  const addTuple = (tuple: readonly ScalarExpr[]) => {
    for (const expr of tuple) {
      if (expr.op === "param" && initPlans.has(expr.slot) && !out.includes(expr.slot)) {
        out.push(expr.slot);
      }
    }
  };
  if (leaf.op === "keyLookup") {
    for (const tuple of leaf.keys) addTuple(tuple);
  } else {
    if (leaf.lower !== null) addTuple(leaf.lower.keys);
    if (leaf.upper !== null) addTuple(leaf.upper.keys);
  }
  return out;
}

function isBoundSupported(bound: Bound | null, placeholderCount: number): boolean {
  if (bound === null || bound.kind === "const") return true;
  if (bound.kind === "param") return bound.slot < placeholderCount;
  return false;
}

const FAST_SORT_KINDS = new Set([
  "bool",
  "int32",
  "date",
  "int64",
  "time",
  "timestamp",
  "float32",
  "float64",
  "text",
  "bytes",
]);

function isVarlenType(type: PhysicalType): boolean {
  return type.kind === "text" || type.kind === "bytes" || type.kind === "enum";
}

function closeGrant(grant: Grant): void {
  if (grant.allocated > 0) grant.free(grant.allocated);
  grant.close();
}

function isSupportedFetchType(type: PhysicalType): boolean {
  return FAST_SORT_KINDS.has(type.kind) || type.kind === "enum" || type.kind === "uuid";
}

function isSupportedSortType(type: PhysicalType): boolean {
  return FAST_SORT_KINDS.has(type.kind);
}

function parseFastExprs(
  exprs: readonly ScalarExpr[],
  placeholderCount: number,
  initPlans: ReadonlyMap<number, FastInitPlanSpec>,
  allowColumn = true,
): FastProjectExpr[] | null {
  const out: FastProjectExpr[] = [];
  for (const expr of exprs) {
    if (expr.op === "column") {
      if (!allowColumn) return null;
      out.push({ kind: "column", index: expr.index });
    } else if (expr.op === "literal") {
      if (expr.value.length !== 1 || !isSupportedFetchType(expr.type)) return null;
      if (
        expr.value.data.layout === "varlen" &&
        (expr.value.data.offsets[1] ?? 0) - (expr.value.data.offsets[0] ?? 0) >
          FAST_MAX_VARLEN_BYTES
      )
        return null;
      out.push({ kind: "literal", value: expr.value });
    } else if (expr.op === "param") {
      if (!isSupportedFetchType(expr.type)) return null;
      const isInitPlan = initPlans.has(expr.slot);
      if (!isInitPlan && expr.slot >= placeholderCount) return null;
      out.push({ kind: "param", slot: expr.slot, type: expr.type, isInitPlan });
    } else {
      return null;
    }
  }
  return out;
}

function collectProjectInitSlots(exprs: readonly FastProjectExpr[] | null): number[] {
  if (exprs === null) return [];
  const out: number[] = [];
  for (const expr of exprs) {
    if (expr.kind === "param" && expr.isInitPlan && !out.includes(expr.slot)) {
      out.push(expr.slot);
    }
  }
  return out;
}

function isFastPlanEligible(plan: PhysicalPlan): boolean {
  return (
    plan.root.op !== "modify" &&
    !plan.volatile &&
    plan.clockSlot === null &&
    (plan.ftsParameters === undefined || plan.ftsParameters.length === 0)
  );
}

function isZeroGroupCountAgg(rel: Rel): rel is Extract<Rel, { op: "aggregate" }> {
  return (
    rel.op === "aggregate" &&
    rel.groupBy.length === 0 &&
    rel.groupingSets === null &&
    rel.aggregates.length === 1 &&
    (rel.aggregates[0]?.fn === "count_star" || rel.aggregates[0]?.fn === "count") &&
    rel.aggregates[0].args.length === 0 &&
    !rel.aggregates[0].distinct &&
    rel.aggregates[0].filter === null
  );
}

/**
 * Compiles a single uncorrelated scalar initPlan sub-plan (`single_value`) into a
 * synchronous fast-path spec, or returns `null` when it requires the generic executor.
 */
export function compileFastInitPlan(subPlan: PhysicalPlan): FastInitPlanSpec | null {
  const outCol = subPlan.columns[0];
  const root = subPlan.root;
  if (
    !isFastPlanEligible(subPlan) ||
    subPlan.initPlans.length > 0 ||
    subPlan.columns.length !== 1 ||
    outCol === undefined ||
    !isSupportedFetchType(outCol.type) ||
    root.op !== "aggregate" ||
    root.groupBy.length !== 0 ||
    root.groupingSets !== null ||
    root.aggregates.length !== 1 ||
    root.aggregates[0]?.fn !== "single_value" ||
    root.aggregates[0].args.length !== 1 ||
    root.aggregates[0].args[0]?.op !== "column" ||
    root.aggregates[0].args[0].index !== 0 ||
    root.aggregates[0].distinct ||
    root.aggregates[0].filter !== null ||
    root.input.output.length !== 1
  ) {
    return null;
  }

  const innerPlan: PhysicalPlan = {
    root: root.input,
    columns: root.input.output,
    parameters: subPlan.parameters,
    placeholderCount: subPlan.placeholderCount,
    clockSlot: null,
    initPlans: [],
    catalogVersion: subPlan.catalogVersion,
    volatile: false,
  };
  const innerSpec = compileFastPoint(innerPlan);
  if (innerSpec?.kind === "rows" && innerSpec.outputExprs.length === 1) {
    return { kind: "single_row", innerPlan, rowsSpec: innerSpec, outputType: outCol.type };
  }
  if (innerSpec?.kind === "count" && innerSpec.outputExprs.length === 1) {
    return { kind: "single_count", innerPlan, countSpec: innerSpec, outputType: outCol.type };
  }
  return null;
}

/** Analyzes `plan` once during `compilePlan`. Returns null if not eligible for the fast path. */
export function compileFastPoint(plan: PhysicalPlan): FastPointSpec | null {
  if (!isFastPlanEligible(plan)) return null;

  const initPlans = new Map<number, FastInitPlanSpec>();
  if (plan.initPlans.length > 0) {
    const placeholderParams = plan.parameters.slice(0, plan.placeholderCount);
    for (const entry of plan.initPlans) {
      const compiled = compileFastInitPlan({
        root: entry.plan,
        columns: entry.plan.output,
        parameters: placeholderParams,
        placeholderCount: plan.placeholderCount,
        clockSlot: null,
        initPlans: [],
        catalogVersion: plan.catalogVersion,
        volatile: plan.volatile,
      });
      if (compiled !== null) initPlans.set(entry.slot, compiled);
    }
  }

  // Variant 0: 1-row values / project(values) with initPlans or parameters (pure-literal
  // 0-param queries stay on `compileFastConstant`).
  if (plan.initPlans.length > 0 || plan.placeholderCount > 0) {
    let valExprs: readonly ScalarExpr[] | null = null;
    let innerValues: Rel | null = null;
    if (plan.root.op === "values" && plan.root.rows.length === 1) {
      valExprs = plan.root.rows[0] ?? null;
    } else if (
      plan.root.op === "project" &&
      plan.root.input.op === "values" &&
      plan.root.input.rows.length === 1 &&
      plan.root.input.rows[0]?.every((e) => e.op === "literal") === true
    ) {
      valExprs = plan.root.exprs;
      innerValues = plan.root.input;
    }
    if (valExprs !== null && valExprs.length === plan.columns.length && valExprs.length <= 32) {
      const parsed = parseFastExprs(valExprs, plan.placeholderCount, initPlans, false);
      if (parsed !== null) {
        return {
          kind: "values",
          root: plan.root,
          innerValues,
          outputExprs: parsed as Array<Exclude<FastOutputExpr, { kind: "fetch" }>>,
          initPlans,
          initSlots: collectProjectInitSlots(parsed),
        };
      }
    }
  }

  // Optional outer project shared by Variant 1 (count) and Variant 2 (rows).
  let cur: Rel = plan.root;
  let outerProject: ProjectRel | null = null;
  let outerExprs: FastProjectExpr[] | null = null;
  if (cur.op === "project") {
    const parsed = parseFastExprs(cur.exprs, plan.placeholderCount, initPlans);
    if (parsed === null) return null;
    outerProject = cur;
    outerExprs = parsed;
    cur = cur.input;
  }

  // Variant 1: SELECT [literals/params/initPlans,] COUNT(*) FROM t WHERE <index lookup/range>
  if (isZeroGroupCountAgg(cur) && cur.output.length === 1 && cur.output[0]?.type.kind === "int64") {
    const rawOut: readonly FastProjectExpr[] = outerExprs ?? [{ kind: "column", index: 0 }];
    if (rawOut.length !== plan.columns.length) return null;
    const outputExprs: FastCountOutputExpr[] = [];
    for (const expr of rawOut) {
      if (expr.kind === "column") {
        if (expr.index !== 0) return null;
        outputExprs.push({ kind: "count" });
      } else {
        outputExprs.push(expr);
      }
    }
    let inner: Rel = cur.input;
    let innerProject: ProjectRel | null = null;
    if (inner.op === "project") {
      if (!inner.exprs.every((e) => e.op === "column")) return null;
      innerProject = inner;
      inner = inner.input;
    }
    if (!isSupportedLeaf(inner, plan.placeholderCount, initPlans)) return null;
    return {
      kind: "count",
      leaf: inner,
      preEncoded: preEncodeLeaf(inner),
      innerProject,
      agg: cur,
      outerProject,
      countType: cur.output[0].type,
      outputExprs,
      initPlans,
      leafInitSlots: collectLeafInitSlots(inner, initPlans),
      outerProjectInitSlots: collectProjectInitSlots(outerExprs),
    };
  }

  // Variant 2: [outerProject] -> [sort | limit] -> [innerProject] -> keyLookup | indexRange
  let sort: SortRel | null = null;
  let limit: LimitRel | null = null;
  if (cur.op === "sort" || cur.op === "limit") {
    if (
      (cur.op === "sort" && cur.withTies) ||
      !isBoundSupported(cur.limit, plan.placeholderCount) ||
      !isBoundSupported(cur.offset, plan.placeholderCount)
    )
      return null;
    if (cur.op === "sort") sort = cur;
    else limit = cur;
    cur = cur.input;
  }

  let innerProject: ProjectRel | null = null;
  let innerExprs: FastProjectExpr[] | null = null;
  if (cur.op === "project") {
    const parsed = parseFastExprs(cur.exprs, plan.placeholderCount, initPlans);
    if (parsed === null) return null;
    innerProject = cur;
    innerExprs = parsed;
    cur = cur.input;
  } else if (outerProject !== null && sort === null && limit === null) {
    // Only one project directly over leaf: keep as innerProject for profile parity.
    innerProject = outerProject;
    innerExprs = outerExprs;
    outerProject = null;
    outerExprs = null;
  }

  if (!isSupportedLeaf(cur, plan.placeholderCount, initPlans)) return null;
  const leaf = cur;

  const resolveFromInner = (idx: number): FastProjectExpr | null =>
    innerExprs !== null
      ? (innerExprs[idx] ?? null)
      : leaf.output[idx] !== undefined
        ? { kind: "column", index: idx }
        : null;

  const leafPosToFetch = new Map<number, number>();
  const fetchColumnIds: number[] = [];
  const fetchTypes: PhysicalType[] = [];
  const addFetch = (leafPos: number): number => {
    let f = leafPosToFetch.get(leafPos);
    if (f !== undefined) return f;
    const colId = leaf.columns[leafPos];
    const colMeta = leaf.output[leafPos];
    if (colId === undefined || colMeta === undefined || !isSupportedFetchType(colMeta.type)) {
      return -1;
    }
    f = fetchColumnIds.length;
    leafPosToFetch.set(leafPos, f);
    fetchColumnIds.push(colId);
    fetchTypes.push(colMeta.type);
    return f;
  };

  const preOuterCount = (sort ?? limit ?? innerProject ?? leaf).output.length;
  const outCount = outerExprs !== null ? outerExprs.length : preOuterCount;
  if (outCount !== plan.columns.length) return null;

  const outputExprs: FastOutputExpr[] = [];
  const seenOutputs = new Set<number>();
  let hasDuplicateOutputs = false;
  for (let i = 0; i < outCount; i++) {
    const raw = outerExprs !== null ? at(outerExprs, i) : null;
    const expr =
      raw === null
        ? resolveFromInner(i)
        : raw.kind === "column"
          ? resolveFromInner(raw.index)
          : raw;
    if (expr === null) return null;
    if (expr.kind === "column") {
      const f = addFetch(expr.index);
      if (f < 0) return null;
      if (seenOutputs.has(f)) hasDuplicateOutputs = true;
      else seenOutputs.add(f);
      outputExprs.push({ kind: "fetch", fetchIndex: f });
    } else {
      outputExprs.push(expr);
    }
  }

  const sortKeys: FastSortKey[] = [];
  if (sort !== null) {
    for (const key of sort.keys) {
      if (key.expr.op !== "column" || !isByteCollation(key.collation)) return null;
      const inner = resolveFromInner(key.expr.index);
      if (inner?.kind !== "column") return null;
      const outCol = leaf.output[inner.index];
      const colId = leaf.columns[inner.index];
      if (outCol === undefined || colId === undefined || !isSupportedSortType(outCol.type))
        return null;
      const f = addFetch(inner.index);
      if (f < 0) return null;
      sortKeys.push({
        fetchIndex: f,
        type: outCol.type,
        direction: key.direction,
        nulls: key.nulls,
        columnId: colId,
      });
    }
  }

  const hasBetween = sort !== null || limit !== null;
  return {
    kind: "rows",
    leaf,
    preEncoded: preEncodeLeaf(leaf),
    innerProject,
    sort,
    limit,
    outerProject,
    fetchColumnIds,
    fetchTypes,
    outputExprs,
    hasDuplicateOutputs,
    hasVarlen: fetchTypes.some(isVarlenType),
    sortKeys,
    limitBound: (sort ?? limit)?.limit ?? null,
    offsetBound: (sort ?? limit)?.offset ?? null,
    initPlans,
    leafInitSlots: collectLeafInitSlots(leaf, initPlans),
    innerProjectInitSlots: hasBetween ? collectProjectInitSlots(innerExprs) : [],
    outerProjectInitSlots: collectProjectInitSlots(hasBetween ? outerExprs : innerExprs),
  };
}

function evalBound(
  bound: Bound | null,
  slots: readonly FlatVector[],
  isOffset: boolean,
): number | null | "bail" {
  if (bound === null) return isOffset ? 0 : null;
  if (bound.kind === "const") {
    if (bound.value < 0) return "bail";
    return bound.value;
  }
  if (bound.kind === "end") return "bail";
  const vec = slots[bound.slot];
  if (vec === undefined) return "bail";
  if (!isValidSlot(vec, 0)) return isOffset ? 0 : null;
  if (vec.data.layout === "int64") {
    const raw =
      vec.data.values.repr === "safe"
        ? (vec.data.values.values[0] ?? 0)
        : Number(vec.data.values.values[0] ?? 0n);
    if (!Number.isSafeInteger(raw) || raw < 0) return "bail";
    return raw;
  }
  if (vec.data.layout === "i32") {
    const raw = vec.data.values[0] ?? 0;
    if (raw < 0) return "bail";
    return raw;
  }
  return "bail";
}

function resolveKeyVector(expr: ScalarExpr, slots: readonly FlatVector[]): FlatVector | null {
  if (expr.op === "literal") return expr.value;
  if (expr.op === "param") return slots[expr.slot] ?? null;
  return null;
}

function encodeTupleInto(
  tuple: readonly ScalarExpr[],
  slots: readonly FlatVector[],
  batch: KeyBatch,
): Uint8Array | null | "overflow" {
  const specs = new Array<KeyColumn>(tuple.length);
  for (let i = 0; i < tuple.length; i++) {
    const expr = tuple[i];
    if (expr === undefined) return null;
    const vec = resolveKeyVector(expr, slots);
    if (vec === null || !isValidSlot(vec, 0)) return null;
    specs[i] = { vector: vec, direction: "asc", nulls: "last" };
  }
  const res = encodeKeyBatch("equality", specs, ONE_ROW_SEL, batch);
  if (!res.done) return "overflow";
  return batch.key(0);
}

/** Allocates a compact flat vector for `count` rows (1..FAST_MAX_ROWS). */
function allocSmallFlat(
  type: PhysicalType,
  count: number,
  safeInt64: boolean,
  varlenBytes: number,
): FlatVector {
  const validity = new Uint32Array((count + 31) >>> 5);
  let data: FlatVector["data"];
  switch (type.kind) {
    case "bool":
      data = { layout: "bool", values: new Uint8Array(count) };
      break;
    case "int32":
    case "date":
      data = { layout: "i32", values: new Int32Array(count) };
      break;
    case "int64":
    case "time":
    case "timestamp":
      data = {
        layout: "int64",
        values: safeInt64
          ? { repr: "safe", values: new Float64Array(count) }
          : { repr: "int64", values: new BigInt64Array(count) },
      };
      break;
    case "float32":
      data = { layout: "f32", values: new Float32Array(count) };
      break;
    case "float64":
      data = { layout: "f64", values: new Float64Array(count) };
      break;
    case "uuid":
      data = { layout: "fixed16", bytes: new Uint8Array(count * 16) };
      break;
    case "text":
    case "bytes":
    case "enum":
      data = {
        layout: "varlen",
        bytes: new Uint8Array(varlenBytes),
        offsets: new Int32Array(count + 1),
      };
      break;
    default:
      return allocateFlat(type, count);
  }
  return { form: "flat", type, length: count, validity, data };
}

function clearValidityIfAllValid(vec: FlatVector, count: number): void {
  const v = vec.validity;
  if (v === null) return;
  for (let i = 0; i < count; i++) {
    if (!isValid(v, i)) return;
  }
  vec.validity = null;
}

/** Copies a single slot `srcRow` from a resident chunk vector into `dst` at `dstRow`. */
function copyScalarSlot(
  src: Vector,
  srcRow: number,
  dst: FlatVector,
  dstRow: number,
  varlenOut?: { bytes: Uint8Array; used: number },
): boolean {
  let valid: boolean;
  let flat: FlatVector;
  let slot: number;
  if (src.form === "flat") {
    valid = src.validity === null || isValid(src.validity, srcRow);
    flat = src;
    slot = srcRow;
  } else if (src.form === "constant") {
    valid = src.value.validity === null || isValid(src.value.validity, 0);
    flat = src.value;
    slot = 0;
  } else {
    valid = src.validity === null || isValid(src.validity, srcRow);
    flat = src.dictionary;
    slot = valid ? (src.codes[srcRow] ?? 0) : 0;
    if (valid && flat.validity !== null && !isValid(flat.validity, slot)) valid = false;
  }
  if (dst.validity !== null) setValid(dst.validity, dstRow, valid);
  const dd = dst.data;
  if (!valid) {
    if (dd.layout === "varlen" && varlenOut !== undefined) {
      dd.offsets[dstRow] = varlenOut.used;
      dd.offsets[dstRow + 1] = varlenOut.used;
    }
    return true;
  }
  const sd = flat.data;
  if (sd.layout !== dd.layout) return false;
  switch (dd.layout) {
    case "bool":
    case "i32":
    case "f32":
    case "f64":
      dd.values[dstRow] = (sd as typeof dd).values[slot] ?? 0;
      return true;
    case "int64": {
      const s = (sd as typeof dd).values;
      if (dd.values.repr === "safe") {
        if (s.repr !== "safe") return false;
        dd.values.values[dstRow] = s.values[slot] ?? 0;
      } else {
        dd.values.values[dstRow] =
          s.repr === "safe" ? BigInt(s.values[slot] ?? 0) : (s.values[slot] ?? 0n);
      }
      return true;
    }
    case "fixed16":
      dd.bytes.set((sd as typeof dd).bytes.subarray(slot * 16, slot * 16 + 16), dstRow * 16);
      return true;
    case "varlen": {
      if (varlenOut === undefined) return false;
      const sv = sd as typeof dd;
      const start = sv.offsets[slot] ?? 0;
      const end = sv.offsets[slot + 1] ?? 0;
      const len = end - start;
      if (varlenOut.used + len > FAST_MAX_VARLEN_BYTES) return false;
      if (varlenOut.used + len > varlenOut.bytes.byteLength) {
        const nextCap = Math.min(
          FAST_MAX_VARLEN_BYTES,
          Math.max(varlenOut.used + len, varlenOut.bytes.byteLength * 2, 64),
        );
        const grown = new Uint8Array(nextCap);
        grown.set(varlenOut.bytes.subarray(0, varlenOut.used));
        varlenOut.bytes = grown;
        (dd as { bytes: Uint8Array }).bytes = grown;
      }
      varlenOut.bytes.set(sv.bytes.subarray(start, end), varlenOut.used);
      dd.offsets[dstRow] = varlenOut.used;
      varlenOut.used += len;
      dd.offsets[dstRow + 1] = varlenOut.used;
      return true;
    }
    default:
      return false;
  }
}

function compareFloat(a: number, b: number): number {
  if (a < b) return -1;
  if (a > b) return 1;
  const aNaN = a !== a;
  const bNaN = b !== b;
  if (aNaN || bNaN) return aNaN && bNaN ? 0 : aNaN ? 1 : -1;
  return 0;
}

function compareRowSlots(vec: FlatVector, a: number, b: number, key: FastSortKey): number {
  const va = vec.validity === null || isValid(vec.validity, a);
  const vb = vec.validity === null || isValid(vec.validity, b);
  if (!va || !vb) {
    if (va === vb) return 0;
    const nullFirst = key.nulls === "first";
    return va ? (nullFirst ? 1 : -1) : nullFirst ? -1 : 1;
  }
  const data = vec.data;
  let cmp: number;
  switch (data.layout) {
    case "bool":
    case "i32":
      cmp = (data.values[a] ?? 0) - (data.values[b] ?? 0);
      break;
    case "f32":
    case "f64":
      cmp = compareFloat(data.values[a] ?? 0, data.values[b] ?? 0);
      break;
    case "int64":
      if (data.values.repr === "safe") {
        const xa = data.values.values[a] ?? 0;
        const xb = data.values.values[b] ?? 0;
        cmp = xa < xb ? -1 : xa > xb ? 1 : 0;
      } else {
        const xa = bigAt(data.values, a);
        const xb = bigAt(data.values, b);
        cmp = xa < xb ? -1 : xa > xb ? 1 : 0;
      }
      break;
    case "varlen":
      cmp = compareBytes(
        data.bytes,
        data.offsets[a] ?? 0,
        data.offsets[a + 1] ?? 0,
        data.bytes,
        data.offsets[b] ?? 0,
        data.offsets[b + 1] ?? 0,
      );
      break;
    default:
      cmp = 0;
  }
  return key.direction === "desc" ? -cmp : cmp;
}

type EmitOutcome = "ok" | "bail" | Promise<void>;

function installResultAndEmit(
  runtime: QueryRuntime,
  sink: Operator,
  plan: PhysicalPlan,
  columns: readonly FlatVector[],
  rowCount: number,
  selection: { rows: Uint16Array; count: number } | null,
  resultGrant: Grant | null,
  onTransfer: () => void,
  onCommit: () => void,
  allowDirect = false,
): EmitOutcome {
  if (!(sink instanceof ResultSink)) return "bail";
  const types = plan.columns.map((c) => c.type);
  const windowBytes = Math.min(
    runtime.request.resultWindowBytes ?? 4 * 1024 * 1024,
    sink.channel.windowBytes,
  );
  const frameRows =
    rowCount <= 1 ? 1 : Math.min(2048, 1 << (32 - Math.clz32(Math.max(1, rowCount - 1))));
  let varlenExtra = 0;
  for (const col of columns) {
    if (col.data.layout === "varlen") varlenExtra += col.data.bytes.byteLength;
  }
  const neededBytes =
    rowCount === 0
      ? resultFrameMetadataBytes(types.length)
      : Math.max(
          4096,
          resultFrameMetadataBytes(types.length) +
            columnStoreFixedBytes(types, frameRows, 64) +
            varlenExtra * 2 +
            1024,
        );
  if (rowCount > 0 && neededBytes > windowBytes) return "bail";
  if (runtime.needsAtomicResult) {
    if (resultGrant === null) return "bail";
    const targetGrant =
      rowCount === 0 ? Math.min(windowBytes, Math.max(4096, neededBytes)) : neededBytes;
    if (resultGrant.held < targetGrant && !resultGrant.tryGrow(targetGrant - resultGrant.held)) {
      return "bail";
    }
    onTransfer();
    onCommit();
    runtime.installFastResult(resultGrant);
  } else {
    onCommit();
    runtime.finishFastReservation();
  }
  if (rowCount > 0) {
    if (allowDirect && selection === null && sink.offerDirect(columns, rowCount)) {
      const fin = sink.finish();
      return isPromise(fin) ? fin : "ok";
    }
    const pushRes = sink.push({
      length: columns[0]?.length ?? rowCount,
      columns,
      selection,
    });
    if (pushRes !== "ready") {
      return sink.ready().then(() => sink.finish());
    }
  }
  const fin = sink.finish();
  return isPromise(fin) ? fin : "ok";
}

function hasUnsupportedFastParams(parameters: readonly unknown[]): boolean {
  for (const param of parameters) {
    if (param === null || param === undefined) continue;
    const t = typeof param;
    if (t === "number" || t === "bigint" || t === "boolean") continue;
    if (t === "string") {
      if ((param as string).length > FAST_MAX_VARLEN_BYTES) return true;
      continue;
    }
    if (param instanceof Uint8Array) {
      if (param.byteLength > FAST_MAX_VARLEN_BYTES) return true;
      continue;
    }
    if (param instanceof Date) continue;
    return true;
  }
  return false;
}

function isExactFullRangeEq(
  leaf: Extract<IndexLeaf, { op: "indexRange" }>,
  indexWidth: number,
  lowerKey: Uint8Array | null,
  upperKey: Uint8Array | null,
): boolean {
  return (
    leaf.lower !== null &&
    leaf.upper !== null &&
    leaf.lower.inclusive &&
    leaf.upper.inclusive &&
    leaf.lower.keys.length === indexWidth &&
    leaf.upper.keys.length === indexWidth &&
    lowerKey !== null &&
    upperKey !== null &&
    compareBytes(lowerKey, 0, lowerKey.length, upperKey, 0, upperKey.length) === 0
  );
}

function isFatalFastError(error: unknown, signal: AbortSignal): boolean {
  return (
    signal.aborted ||
    error instanceof ParameterBindError ||
    error instanceof ExecutionError ||
    error instanceof QueryCancelledError ||
    error instanceof PreparationWouldWait ||
    error instanceof SnapshotReleasedError ||
    error instanceof IndexUnavailableError
  );
}

function dedupLocators(buf: Float64Array, count: number): number {
  if (count <= 1) return count;
  let write = 0;
  for (let i = 0; i < count; i++) {
    const loc = buf[i] ?? 0;
    let dup = false;
    for (let j = 0; j < write; j++) {
      if (buf[j] === loc) {
        dup = true;
        break;
      }
    }
    if (!dup) buf[write++] = loc;
  }
  return write;
}

function isOneChunk(locators: Float64Array, count: number): boolean {
  if (count === 0) return false;
  const first = locators[0] ?? -1;
  const seg = locatorSegment(first);
  const chunk = Math.floor(locatorPosition(first) / MEMORY_CHUNK_ROWS);
  for (let i = 1; i < count; i++) {
    const loc = locators[i] ?? -1;
    if (
      locatorSegment(loc) !== seg ||
      Math.floor(locatorPosition(loc) / MEMORY_CHUNK_ROWS) !== chunk
    ) {
      return false;
    }
  }
  return true;
}

function endMemoryBorrow(seg: MemorySegment): void {
  (seg as MemorySegment & { endBorrow?: () => void }).endBorrow?.();
}

function planFastRange(
  spec: FastCountSpec | FastRowsSpec,
  leaf: Extract<IndexLeaf, { op: "indexRange" }>,
  index: ReturnType<QueryRuntime["view"]["index"]>,
  lowerKey: Uint8Array | null,
  upperKey: Uint8Array | null,
): { plan: IndexRangePlan; orderSatisfied: boolean } | null {
  if (index.planRange === undefined) return null;
  let direction: "asc" | "desc" = leaf.descending ? "desc" : "asc";
  let orderSatisfied = false;
  if (spec.kind === "rows" && spec.sortKeys.length === 0) {
    orderSatisfied = true;
  } else {
    const onlySortKey =
      spec.kind === "rows" && spec.sortKeys.length === 1 ? spec.sortKeys[0] : undefined;
    if (
      onlySortKey !== undefined &&
      index.def.kind === "ordered" &&
      onlySortKey.columnId === index.def.columnIds[0] &&
      onlySortKey.nulls === (onlySortKey.direction === "desc" ? "first" : "last")
    ) {
      direction = onlySortKey.direction;
      orderSatisfied = true;
    }
  }
  const range: KeyRange = {
    lower:
      lowerKey === null
        ? null
        : { kind: leaf.lower?.inclusive ? "atLeast" : "after", key: lowerKey },
    upper:
      upperKey === null
        ? null
        : { kind: leaf.upper?.inclusive ? "through" : "before", key: upperKey },
  };
  return { plan: index.planRange(range, direction), orderSatisfied };
}

function probeKeysSync(
  index: ReturnType<QueryRuntime["view"]["index"]>,
  keys: readonly Uint8Array[],
  outBuf: Float64Array = new Float64Array(FAST_MAX_ROWS + 1),
): number {
  if (keys.length === 0) return 0;
  const probeBatch = {
    count: keys.length,
    key: (k: number): Uint8Array => at(keys, k),
  } as unknown as KeyBatch;
  // Private ProbeOutput buffers so a potentially async `index.probe()` never writes into shared
  // module-global scratch after returning a Promise.
  const probeOut: ProbeOutput = {
    probes: new Int32Array(FAST_MAX_ROWS + 1),
    locators: outBuf,
    count: 0,
  };
  const res = index.probe(probeBatch, probeOut);
  if (isPromise(res)) {
    res.catch(() => undefined);
    return -1;
  }
  if (!res.done || probeOut.count > FAST_MAX_ROWS) return -1;
  return dedupLocators(outBuf, probeOut.count);
}

type CursorCollectResult =
  | { readonly kind: "ok"; readonly locators: Float64Array; readonly count: number }
  | { readonly kind: "overflow" }
  | { readonly kind: "bail" };

/**
 * Runs 1..16 admitted index cursor plans synchronously when cached, or asynchronously when a
 * cursor yields a Promise. Registers an immediate abort listener so cancellation closes any
 * active cursor at once while waiting for any pending `skip`/`next` call to settle.
 */
function collectCursors(
  plans: readonly IndexRangePlan[],
  budget: Grant,
  signal: AbortSignal,
  skipCount: number,
  maxPull: number,
  dedup: boolean,
): MaybePromise<CursorCollectResult> {
  if (plans.length === 0) return { kind: "ok", locators: EMPTY_LOCATORS, count: 0 };
  const buf = new Float64Array(maxPull);
  let filled = 0;

  const finishAll = (): CursorCollectResult => {
    if (filled > FAST_MAX_ROWS) return { kind: "overflow" };
    const finalCount = dedup ? dedupLocators(buf, filled) : filled;
    return { kind: "ok", locators: buf, count: finalCount };
  };

  const runPlan = (planIdx: number): MaybePromise<CursorCollectResult> => {
    for (let pi = planIdx; pi < plans.length; pi++) {
      signal.throwIfAborted();
      const plan = at(plans, pi);
      if (budget.held - budget.allocated < plan.minimumBytes) return { kind: "bail" };
      const cursor = plan.open({ budget, signal });
      let open = true;
      const close = () => {
        if (!open) return;
        open = false;
        cursor.close();
      };
      const linked = ownedSignal(signal);
      linked.addEventListener("abort", close, { once: true });
      const cleanup = () => {
        linked.removeEventListener("abort", close);
        close();
      };

      const pullFrom = (remSkip: number): MaybePromise<"done" | "overflow"> => {
        let skip = remSkip;
        while (skip > 0) {
          const skipped = cursor.skip(skip);
          if (isPromise(skipped)) {
            return skipped.then(
              (n) => {
                signal.throwIfAborted();
                if (n === 0) return "done" as const;
                return pullFrom(skip - n);
              },
              (error: unknown) => {
                throw error;
              },
            );
          }
          signal.throwIfAborted();
          if (skipped === 0) return "done";
          skip -= skipped;
        }
        while (filled < maxPull) {
          const sub = buf.subarray(filled, maxPull);
          const n = cursor.next(sub);
          if (isPromise(n)) {
            return n.then((got) => {
              signal.throwIfAborted();
              if (got === 0) return "done" as const;
              filled += got;
              if (filled > FAST_MAX_ROWS) return "overflow" as const;
              return pullFrom(0);
            });
          }
          signal.throwIfAborted();
          if (n === 0) break;
          filled += n;
          if (filled > FAST_MAX_ROWS) return "overflow";
        }
        return "done";
      };

      let stepRes: MaybePromise<"done" | "overflow">;
      try {
        stepRes = pullFrom(pi === 0 ? skipCount : 0);
      } catch (error) {
        cleanup();
        throw error;
      }
      if (isPromise(stepRes)) {
        return stepRes.then(
          (status) => {
            cleanup();
            signal.throwIfAborted();
            if (status === "overflow") return { kind: "overflow" as const };
            return runPlan(pi + 1);
          },
          (error: unknown) => {
            cleanup();
            throw error;
          },
        );
      }
      cleanup();
      signal.throwIfAborted();
      if (stepRes === "overflow") return { kind: "overflow" };
    }
    return finishAll();
  };

  return runPlan(0);
}

function recordProfile(runtime: QueryRuntime, rel: Rel | null, rows: number, batches = 1): void {
  if (rel === null) return;
  const p = runtime.profile(rel);
  p.rowsOut += rows;
  p.batchesOut += batches;
}

function materializeScalarSlot(
  scalar: FlatVector,
  srcRow: number,
  count: number,
): FlatVector | null {
  if (count <= 0) return null;
  const valid = scalar.validity === null || isValid(scalar.validity, srcRow);
  const type = scalar.type;
  const isVarlen = isVarlenType(type);
  let varlenBytes = 0;
  if (isVarlen) {
    if (scalar.data.layout !== "varlen") return null;
    if (valid) {
      const len = (scalar.data.offsets[srcRow + 1] ?? 0) - (scalar.data.offsets[srcRow] ?? 0);
      varlenBytes = len * count;
      if (varlenBytes > FAST_MAX_VARLEN_BYTES) return null;
    }
  }
  const safeInt64 = scalar.data.layout === "int64" && scalar.data.values.repr === "safe";
  const dst = allocSmallFlat(type, count, safeInt64, varlenBytes);
  const varlenOut =
    isVarlen && dst.data.layout === "varlen" ? { bytes: dst.data.bytes, used: 0 } : undefined;
  for (let i = 0; i < count; i++) {
    if (!copyScalarSlot(scalar, srcRow, dst, i, varlenOut)) return null;
  }
  clearValidityIfAllValid(dst, count);
  return dst;
}

function resolveOutputScalar(
  expr: Exclude<FastOutputExpr, { kind: "fetch" }>,
  slots: readonly FlatVector[],
  runtime: QueryRuntime,
): FlatVector | null {
  if (expr.kind === "literal") return expr.value;
  if (expr.isInitPlan) return runtime.initPlanValue(expr.slot)?.vector ?? null;
  return slots[expr.slot] ?? null;
}

function materializeCountOutputs(
  exprs: readonly FastCountOutputExpr[],
  countType: PhysicalType,
  count: number,
  slots: readonly FlatVector[],
  runtime: QueryRuntime,
): FlatVector[] | null {
  const out = new Array<FlatVector>(exprs.length);
  for (let c = 0; c < exprs.length; c++) {
    const expr = at(exprs, c);
    if (expr.kind === "count") {
      const vec = allocSmallFlat(countType, 1, true, 0);
      (vec.data as { values: { values: Float64Array } }).values.values[0] = count;
      vec.validity = null;
      out[c] = vec;
    } else {
      const scalar = resolveOutputScalar(expr, slots, runtime);
      const mat = scalar === null ? null : materializeScalarSlot(scalar, 0, 1);
      if (mat === null) return null;
      out[c] = mat;
    }
  }
  return out;
}

function releaseFastScratch(
  openReaders: ChunkPages[],
  openedRoots: Array<Held<GroupRoot>>,
  borrowedMemSegs: MemorySegment[],
  keyBatches: KeyBatch[],
  endBorrows: boolean,
): void {
  for (let i = openReaders.length - 1; i >= 0; i--) openReaders[i]?.close();
  openReaders.length = 0;
  for (let i = openedRoots.length - 1; i >= 0; i--) openedRoots[i]?.release();
  openedRoots.length = 0;
  if (endBorrows) {
    for (let i = borrowedMemSegs.length - 1; i >= 0; i--) {
      const seg = borrowedMemSegs[i];
      if (seg !== undefined) endMemoryBorrow(seg);
    }
  }
  borrowedMemSegs.length = 0;
  for (let i = keyBatches.length - 1; i >= 0; i--) keyBatches[i]?.close();
  keyBatches.length = 0;
}

function skipCursorSync(
  cursor: IndexCursor,
  signal: AbortSignal,
): { kind: "done"; count: number } | { kind: "async"; count: number; next: MaybePromise<number> } {
  let counted = 0;
  for (;;) {
    const skipped = cursor.skip(COUNT_STEP_ROWS);
    if (isPromise(skipped)) return { kind: "async", count: counted, next: skipped };
    signal.throwIfAborted();
    if (skipped === 0) return { kind: "done", count: counted };
    counted += skipped;
    const pause = pauseIfDue({ signal });
    if (pause !== undefined) {
      return {
        kind: "async",
        count: counted,
        next: pause.then(() => cursor.skip(COUNT_STEP_ROWS)),
      };
    }
  }
}

function countAccessSync(
  access: ResolvedAccess,
  index: ReturnType<QueryRuntime["view"]["index"]>,
  leafOp: IndexLeaf["op"],
  grant: Grant | null,
  signal: AbortSignal,
  preRangePlan: IndexRangePlan | null,
  setCursor: (c: { close(): void } | null) => void,
):
  | { kind: "done"; count: number }
  | { kind: "bail" }
  | { kind: "async"; cursor: IndexCursor; count: number; next: MaybePromise<number> } {
  if (access.probeKeys !== null && access.isProbe) {
    const probed = probeKeysSync(index, access.probeKeys);
    if (probed >= 0) return { kind: "done", count: probed };
    if (leafOp === "keyLookup") return { kind: "bail" };
  }
  const rangePlan = preRangePlan ?? access.plans?.[0] ?? null;
  if (
    rangePlan === null ||
    grant === null ||
    grant.held - grant.allocated < rangePlan.minimumBytes
  ) {
    return { kind: "bail" };
  }
  const cursor = rangePlan.open({ budget: grant, signal });
  setCursor(cursor);
  const skipped = skipCursorSync(cursor, signal);
  if (skipped.kind === "async") {
    return { kind: "async", cursor, count: skipped.count, next: skipped.next };
  }
  cursor.close();
  setCursor(null);
  return { kind: "done", count: skipped.count };
}

function evalLimitOffset(
  limitBound: Bound | null,
  offsetBound: Bound | null,
  slots: readonly FlatVector[],
): { limit: number | null; offset: number } | null {
  const l = evalBound(limitBound, slots, false);
  const o = evalBound(offsetBound, slots, true);
  return l === "bail" || o === "bail" ? null : { limit: l, offset: o ?? 0 };
}

function sliceWindow(
  count: number,
  offset: number,
  limit: number | null,
): { start: number; end: number } {
  const start = Math.min(count, offset);
  return { start, end: limit === null ? count : Math.min(count, start + limit) };
}

function singleRowResultBytes(plan: PhysicalPlan, runtime: QueryRuntime): number {
  const windowBytes = runtime.request.resultWindowBytes ?? 4 * 1024 * 1024;
  return Math.min(
    windowBytes,
    Math.max(
      4096,
      resultFrameMetadataBytes(plan.columns.length) +
        columnStoreFixedBytes(
          plan.columns.map((c) => c.type),
          1,
          64,
        ) +
        4096,
    ),
  );
}

/**
 * Evaluates a simple uncorrelated initPlan synchronously against `parent.view` (same snapshot),
 * installing the resolved scalar value onto `parent` with an admitted governor grant.
 * Throws `CardinalityError` (21000) when a scalar subquery produces more than one row, installs
 * `NULL` for zero rows, and returns `"bail"` without side effects on any async or unsupported case.
 */
export function tryFastInitPlanSync(
  parent: QueryRuntime,
  subPlan: PhysicalPlan,
  spec: FastInitPlanSpec,
  slot: number,
  slotToParent: readonly number[] | null,
): "ok" | "bail" {
  if (parent.initPlanValue(slot) !== undefined) return "ok";
  parent.signal.throwIfAborted();
  if (parent.nativeParameters !== null) return "bail";
  const slotType = parent.plan.parameters[slot];
  if (slotType === undefined) return "bail";

  const label = `query#${String(parent.request.queryId)}/init#${String(slot)}/scalar`;
  let scratchGrant: Grant | null = null;
  const keyBatches: KeyBatch[] = [];
  const openReaders: ChunkPages[] = [];
  const openedRoots: Array<Held<GroupRoot>> = [];
  const borrowedMemSegs: MemorySegment[] = [];
  let activeCursor: { close(): void } | null = null;

  const releaseScratch = () => {
    activeCursor?.close();
    activeCursor = null;
    releaseFastScratch(openReaders, openedRoots, borrowedMemSegs, keyBatches, true);
    if (scratchGrant !== null) {
      closeGrant(scratchGrant);
      scratchGrant = null;
    }
  };

  const installScalar = (vec: FlatVector | null): "ok" | "bail" => {
    releaseScratch();
    if (vec === null) return "bail";
    const varlen = vec.data.layout === "varlen" ? vec.data.bytes.byteLength : 0;
    const bytes = Math.max(512, columnStoreFixedBytes([vec.type], 1, 64) + varlen + 128);
    const grant = parent.request.governor.tryAdmit({
      label,
      minimumBytes: bytes,
      spillable: false,
    });
    if (grant === null) return "bail";
    if (!grant.allocate(bytes)) {
      grant.close();
      return "bail";
    }
    parent.setInitPlanValue(slot, { vector: vec, bytes }, grant, () => {
      grant.free(bytes);
    });
    return "ok";
  };

  const acquireScratch = (minBytes: number): Grant | null => {
    const need = Math.max(4096, minBytes);
    if (need > parent.sizingBytes) return null;
    scratchGrant = parent.request.governor.tryAdmit({
      label: LOOKUP_SIZING_LABEL,
      minimumBytes: need,
      spillable: false,
    });
    return scratchGrant;
  };

  try {
    const accessTarget: FastCountSpec | FastRowsSpec =
      spec.kind === "single_row" ? spec.rowsSpec : spec.countSpec;
    const { leaf, preEncoded } = accessTarget;
    const index = parent.view.index(leaf.tableId, leaf.indexId);
    const indexWidth = index.def.columnIds.length;
    if (leaf.op === "keyLookup" && !leaf.keys.every((t) => t.length === indexWidth)) {
      return "bail";
    }

    let grant: Grant | null = null;
    let slots: FlatVector[] = [];
    if (
      subPlan.parameters.length > 0 ||
      preEncoded === null ||
      (spec.kind === "single_count" &&
        (index.planRange !== undefined || index.planProbe !== undefined))
    ) {
      const baseMin =
        index.planRange !== undefined || index.planProbe !== undefined
          ? cursorMinimum(parent, leaf)
          : 0;
      grant = acquireScratch(Math.max(FAST_SCRATCH_BASE_BYTES, baseMin + 65536));
      if (grant === null) return "bail";
      const bound = bindFastParams(subPlan, parent, grant, slotToParent, true);
      if (bound === null) return "bail";
      slots = bound;
    }

    let limitVal: number | null = null;
    let offsetVal = 0;
    if (spec.kind === "single_row") {
      const bounds = evalLimitOffset(spec.rowsSpec.limitBound, spec.rowsSpec.offsetBound, slots);
      if (bounds === null) return "bail";
      limitVal = bounds.limit;
      offsetVal = bounds.offset;
      if (limitVal === 0) return installScalar(nullParameter(slotType));
    }

    const access = resolveAccess(
      accessTarget,
      index,
      indexWidth,
      slots,
      grant ?? (DENY_ALL as unknown as Grant),
      keyBatches,
    );
    if (access === null) return "bail";
    if (!access.empty && access.plans !== null && grant === null) {
      grant = acquireScratch(Math.max(FAST_SCRATCH_BASE_BYTES, access.maxPlanMin + 65536));
      if (grant === null) return "bail";
    }
    if (spec.kind === "single_count") {
      let count = 0;
      if (!access.empty) {
        const counted = countAccessSync(access, index, leaf.op, grant, parent.signal, null, (c) => {
          activeCursor = c;
        });
        if (counted.kind === "async") {
          if (isPromise(counted.next)) counted.next.catch(() => undefined);
          return "bail";
        }
        if (counted.kind !== "done") return "bail";
        count = counted.count;
      }
      const vecs = materializeCountOutputs(
        spec.countSpec.outputExprs,
        spec.countSpec.countType,
        count,
        slots,
        parent,
      );
      return installScalar(vecs?.[0] ?? null);
    }

    if (access.empty) return installScalar(nullParameter(slotType));

    const rowsSpec = spec.rowsSpec;
    if (rowsSpec.sortKeys.length > 0 && !access.orderSatisfied) return "bail";
    const maxPull = access.orderSatisfied
      ? limitVal === null
        ? 2
        : Math.min(limitVal, 2)
      : Math.min(FAST_MAX_ROWS + 1, offsetVal + (limitVal === null ? 2 : Math.min(limitVal, 2)));
    const skipCount = access.orderSatisfied && offsetVal > 0 ? offsetVal : 0;

    const collected = collectAccess(access, index, grant, parent.signal, skipCount, maxPull);
    if (collected === null) return "bail";
    if (isPromise(collected)) {
      collected.catch(() => undefined);
      return "bail";
    }
    if (collected.kind !== "ok") return "bail";

    const win = access.orderSatisfied
      ? { start: 0, end: collected.count }
      : sliceWindow(collected.count, offsetVal, limitVal);
    const activeStart = win.start;
    const finalCount = Math.max(0, win.end - win.start);
    if (finalCount === 0) return installScalar(nullParameter(slotType));
    if (finalCount > 1) {
      releaseScratch();
      throw new CardinalityError();
    }

    const outExpr = at(rowsSpec.outputExprs, 0);
    if (outExpr.kind !== "fetch") {
      const scalar = resolveOutputScalar(outExpr, slots, parent);
      return installScalar(scalar === null ? null : materializeScalarSlot(scalar, 0, 1));
    }

    const tableMaybe = parent.sourceView().table(leaf.tableId, { budget: DENY_ALL });
    if (isPromise(tableMaybe)) {
      tableMaybe.catch(() => undefined);
      return "bail";
    }
    if (grant === null) {
      grant = acquireScratch(FAST_SCRATCH_BASE_BYTES);
      if (grant === null) return "bail";
    }
    const loc = collected.locators[activeStart] ?? 0;
    const seg = tableMaybe.segmentAt
      ? tableMaybe.segmentAt(locatorSegment(loc))
      : tableMaybe.segments[locatorSegment(loc)];
    const pos = locatorPosition(loc);
    if (seg === undefined || pos >= seg.rowCount) return "bail";
    const fetched = fetchFromOneSegment(
      seg,
      rowsSpec.fetchColumnIds,
      rowsSpec.fetchTypes,
      Uint32Array.of(pos),
      parent,
      grant,
      directoryCacheFor(parent.view.pages),
      new MetadataReader(parent.view.pages, metadataCachesFor(parent.view.pages)),
      openReaders,
      openedRoots,
      borrowedMemSegs,
    );
    if (isPromise(fetched)) {
      fetched.catch(() => undefined);
      return "bail";
    }
    return installScalar(fetched === null ? null : at(fetched, outExpr.fetchIndex));
  } catch (error) {
    releaseScratch();
    if (error instanceof CardinalityError || isFatalFastError(error, parent.signal)) throw error;
    return "bail";
  } finally {
    releaseScratch();
  }
}

function resolveFastInitSlots(
  initPlans: ReadonlyMap<number, FastInitPlanSpec>,
  slotsToRun: readonly number[],
  runtime: QueryRuntime,
): boolean {
  for (const slot of slotsToRun) {
    if (runtime.initPlanValue(slot) !== undefined) continue;
    const spec = initPlans.get(slot);
    if (spec === undefined) return false;
    if (tryFastInitPlanSync(runtime, spec.innerPlan, spec, slot, null) !== "ok") return false;
  }
  return true;
}

function emitFastSingleRow(
  runtime: QueryRuntime,
  sink: Operator,
  plan: PhysicalPlan,
  outCols: FlatVector[] | null,
  resultGrant: Grant | null,
  onTransfer: () => void,
  onCommit: () => void,
  finishProfile: () => void,
): EmitOutcome {
  if (outCols === null) return "bail";
  const emitted = installResultAndEmit(
    runtime,
    sink,
    plan,
    outCols,
    1,
    null,
    resultGrant,
    onTransfer,
    onCommit,
    true,
  );
  if (emitted === "bail") return "bail";
  if (emitted instanceof Promise) return emitted.then(finishProfile);
  finishProfile();
  return "ok";
}

function emitFastCount(
  runtime: QueryRuntime,
  sink: Operator,
  plan: PhysicalPlan,
  spec: FastCountSpec,
  slots: readonly FlatVector[],
  count: number,
  recordProfiles: boolean,
  resultGrant: Grant | null,
  onTransfer: () => void,
  onCommit: () => void,
): EmitOutcome {
  return emitFastSingleRow(
    runtime,
    sink,
    plan,
    materializeCountOutputs(spec.outputExprs, spec.countType, count, slots, runtime),
    resultGrant,
    onTransfer,
    onCommit,
    () => {
      if (recordProfiles) {
        const lb = count > 0 ? 1 : 0;
        recordProfile(runtime, spec.leaf, count, lb);
        recordProfile(runtime, spec.innerProject, count, lb);
        recordProfile(runtime, spec.agg, 1);
        recordProfile(runtime, spec.outerProject, 1);
      }
      runtime.pipeline();
    },
  );
}

function emitFastEmpty(
  runtime: QueryRuntime,
  sink: Operator,
  plan: PhysicalPlan,
  spec: FastCountSpec | FastRowsSpec,
  resultGrant: Grant | null,
  onTransfer: () => void,
  onCommit: () => void,
  slots: readonly FlatVector[] = [],
): EmitOutcome {
  if (spec.kind === "count")
    return emitFastCount(
      runtime,
      sink,
      plan,
      spec,
      slots,
      0,
      true,
      resultGrant,
      onTransfer,
      onCommit,
    );
  const finishProfile = () => {
    recordProfile(runtime, spec.leaf, 0, 0);
    recordProfile(runtime, spec.innerProject, 0, 0);
    recordProfile(runtime, spec.sort ?? spec.limit, 0, 0);
    recordProfile(runtime, spec.outerProject, 0, 0);
    runtime.pipeline();
  };
  const emitted = installResultAndEmit(
    runtime,
    sink,
    plan,
    [],
    0,
    null,
    resultGrant,
    onTransfer,
    onCommit,
  );
  if (emitted === "bail") return "bail";
  if (emitted instanceof Promise) return emitted.then(finishProfile);
  finishProfile();
  return "ok";
}

function bindFastParams(
  plan: PhysicalPlan,
  runtime: QueryRuntime,
  grant: Grant,
  slotToParent: readonly number[] | null = null,
  requireInitPlan = false,
): FlatVector[] | null {
  if (plan.parameters.length === 0) return [];
  const slots = new Array<FlatVector>(plan.parameters.length);
  const placeholderCount =
    slotToParent === null ? plan.placeholderCount : runtime.plan.placeholderCount;
  for (let i = 0; i < plan.parameters.length; i++) {
    const type = plan.parameters[i];
    const parentSlot = slotToParent === null ? i : slotToParent[i];
    if (type === undefined || parentSlot === undefined) return null;
    if (parentSlot < placeholderCount) {
      try {
        slots[i] = bindParameter(
          type,
          runtime.request.parameters[parentSlot] ?? null,
          parentSlot,
          grant,
        );
      } catch (error) {
        if (error instanceof ParameterBindError) throw error;
        if (error instanceof MemoryAdmissionError) return null;
        throw error;
      }
    } else {
      const resolved = runtime.initPlanValue(parentSlot);
      if (resolved === undefined) {
        if (requireInitPlan) return null;
        slots[i] = nullParameter(type);
      } else {
        slots[i] = resolved.vector;
      }
    }
  }
  return slots;
}

interface ResolvedAccess {
  readonly empty: boolean;
  readonly isProbe: boolean;
  readonly probeKeys: readonly Uint8Array[] | null;
  readonly lowerKey: Uint8Array | null;
  readonly upperKey: Uint8Array | null;
  readonly orderSatisfied: boolean;
  readonly plans: readonly IndexRangePlan[] | null;
  readonly maxPlanMin: number;
}

const EMPTY_ACCESS: ResolvedAccess = {
  empty: true,
  isProbe: false,
  probeKeys: null,
  lowerKey: null,
  upperKey: null,
  orderSatisfied: false,
  plans: [],
  maxPlanMin: 0,
};

function makeProbeAccess(
  index: ReturnType<QueryRuntime["view"]["index"]>,
  keys: readonly Uint8Array[],
  lowerKey: Uint8Array | null = null,
  upperKey: Uint8Array | null = null,
): ResolvedAccess {
  if (index.planProbe === undefined) {
    return {
      empty: false,
      isProbe: true,
      probeKeys: keys,
      lowerKey,
      upperKey,
      orderSatisfied: false,
      plans: null,
      maxPlanMin: 0,
    };
  }
  const plans = new Array<IndexRangePlan>(keys.length);
  let maxPlanMin = 0;
  for (let i = 0; i < keys.length; i++) {
    const p = index.planProbe(at(keys, i));
    plans[i] = p;
    if (p.minimumBytes > maxPlanMin) maxPlanMin = p.minimumBytes;
  }
  return {
    empty: false,
    isProbe: true,
    probeKeys: keys,
    lowerKey,
    upperKey,
    orderSatisfied: false,
    plans,
    maxPlanMin,
  };
}

function collectAccess(
  access: ResolvedAccess,
  index: ReturnType<QueryRuntime["view"]["index"]>,
  grant: Grant | null,
  signal: AbortSignal,
  skipCount: number,
  maxPull: number,
): MaybePromise<CursorCollectResult> | null {
  if (access.plans !== null && grant !== null) {
    return collectCursors(access.plans, grant, signal, skipCount, maxPull, access.isProbe);
  }
  if (access.probeKeys !== null) {
    const buf = new Float64Array(FAST_MAX_ROWS + 1);
    const count = probeKeysSync(index, access.probeKeys, buf);
    return count < 0 ? { kind: "bail" } : { kind: "ok", locators: buf, count };
  }
  return null;
}

function resolveAccess(
  spec: FastCountSpec | FastRowsSpec,
  index: ReturnType<QueryRuntime["view"]["index"]>,
  indexWidth: number,
  slots: readonly FlatVector[],
  grant: Grant,
  keyBatches: KeyBatch[],
): ResolvedAccess | null {
  const leaf = spec.leaf;
  if (leaf.op === "keyLookup") {
    let encodedKeys: readonly Uint8Array[];
    if (spec.preEncoded !== null && spec.preEncoded.kind === "probe") {
      encodedKeys = spec.preEncoded.keys;
    } else {
      const kb = new KeyBatch(grant, Infinity, 256);
      keyBatches.push(kb);
      const built = encodeDedupKeys(leaf.keys, slots, kb);
      if (built === null) return null;
      encodedKeys = built;
    }
    return encodedKeys.length === 0 ? EMPTY_ACCESS : makeProbeAccess(index, encodedKeys);
  }

  // indexRange
  let lowerKey: Uint8Array | null = null;
  let upperKey: Uint8Array | null = null;
  if (spec.preEncoded !== null && spec.preEncoded.kind === "range") {
    if (spec.preEncoded.empty) return EMPTY_ACCESS;
    lowerKey = spec.preEncoded.lower;
    upperKey = spec.preEncoded.upper;
  } else {
    const encodeBound = (keys: readonly ScalarExpr[]): Uint8Array | null | "empty" => {
      const kb = new KeyBatch(grant, Infinity, 256);
      keyBatches.push(kb);
      const enc = encodeTupleInto(keys, slots, kb);
      if (enc === "overflow") return null;
      return enc === null ? "empty" : Uint8Array.from(enc);
    };
    if (leaf.lower !== null) {
      const enc = encodeBound(leaf.lower.keys);
      if (enc === null) return null;
      if (enc === "empty") return EMPTY_ACCESS;
      lowerKey = enc;
    }
    if (leaf.upper !== null) {
      const enc = encodeBound(leaf.upper.keys);
      if (enc === null) return null;
      if (enc === "empty") return EMPTY_ACCESS;
      upperKey = enc;
    }
  }

  if (isExactFullRangeEq(leaf, indexWidth, lowerKey, upperKey) && lowerKey !== null) {
    return makeProbeAccess(index, [lowerKey], lowerKey, upperKey);
  }

  const planned = planFastRange(spec, leaf, index, lowerKey, upperKey);
  if (planned === null) return null;
  return {
    empty: false,
    isProbe: false,
    probeKeys: null,
    lowerKey,
    upperKey,
    orderSatisfied: planned.orderSatisfied,
    plans: [planned.plan],
    maxPlanMin: planned.plan.minimumBytes,
  };
}

/**
 * Checks whether any varlen column in a resident memory segment exceeds `FAST_MAX_VARLEN_BYTES`
 * for the selected positions so wide resident rows bail before touching stored segments or
 * reserving. Ends any borrow taken when `!retained`.
 */
function residentSegmentFitsFast(
  seg: MemorySegment,
  spec: FastRowsSpec,
  locators: Float64Array,
  count: number,
  segIdx: number,
  retained: boolean,
): boolean {
  if (!spec.hasVarlen || seg.portableChunk === undefined) return true;
  let borrowed = false;
  try {
    for (let c = 0; c < spec.fetchTypes.length; c++) {
      const type = at(spec.fetchTypes, c);
      if (type.kind !== "text" && type.kind !== "bytes" && type.kind !== "enum") continue;
      const colId = at(spec.fetchColumnIds, c);
      let totalBytes = 0;
      for (let i = 0; i < count; i++) {
        const loc = locators[i] ?? 0;
        if (locatorSegment(loc) !== segIdx) continue;
        const pos = locatorPosition(loc);
        if (pos >= seg.rowCount) return false;
        const chunkIdx = Math.floor(pos / MEMORY_CHUNK_ROWS);
        const pChunk = seg.portableChunk(colId, chunkIdx);
        if (isPromise(pChunk)) {
          pChunk.catch(() => undefined);
          return false;
        }
        if (pChunk.kind !== "resident") return false;
        borrowed = true;
        const src = pChunk.vector;
        const srcRow = pos - pChunk.firstRow;
        let flat: FlatVector;
        let slot: number;
        let valid: boolean;
        if (src.form === "flat") {
          valid = src.validity === null || isValid(src.validity, srcRow);
          flat = src;
          slot = srcRow;
        } else if (src.form === "constant") {
          valid = src.value.validity === null || isValid(src.value.validity, 0);
          flat = src.value;
          slot = 0;
        } else {
          valid = src.validity === null || isValid(src.validity, srcRow);
          flat = src.dictionary;
          slot = valid ? (src.codes[srcRow] ?? 0) : 0;
          if (valid && flat.validity !== null && !isValid(flat.validity, slot)) valid = false;
        }
        if (!valid) continue;
        if (flat.data.layout !== "varlen") return false;
        const len = (flat.data.offsets[slot + 1] ?? 0) - (flat.data.offsets[slot] ?? 0);
        totalBytes += len;
        if (totalBytes > FAST_MAX_VARLEN_BYTES) return false;
      }
    }
    return true;
  } finally {
    if (borrowed && !retained) endMemoryBorrow(seg);
  }
}

/**
 * Acquires a sizing grant synchronously when uncontended; when another query temporarily holds
 * memory (and `minimumBytes` fits in ordinary capacity `capBytes - reserveBytes`), uses
 * `admitWorkingSet(..., { includesProgress: true })` (matching `index-access.ts`) so it can serve
 * immediately from progress headroom beside another holder or wait cleanly in FIFO order rather
 * than panicking into a heavier fallback plan.
 */
function admitSizingGrant(
  runtime: QueryRuntime,
  label: string,
  minimumBytes: number,
): MaybePromise<Grant | null> {
  const immediate = runtime.governor.tryAdmit({
    label,
    minimumBytes,
    spillable: false,
  });
  if (immediate !== null) return immediate;
  if (minimumBytes > runtime.governor.capBytes - runtime.governor.reserveBytes) return null;
  let admitted: readonly Grant[] | Promise<readonly Grant[]>;
  try {
    admitted = admitWorkingSet(runtime.governor, {
      label,
      includesProgress: true,
      signal: runtime.signal,
      holdings: () => runtime.heldWhileWaiting(),
      grants: [{ label, minimumBytes, spillable: false }],
    });
  } catch (error) {
    if (error instanceof MemoryAdmissionError) return null;
    throw error;
  }
  if (isPromise(admitted)) {
    return admitted.then(
      (parts) => parts[0] ?? null,
      (error: unknown) => {
        if (error instanceof MemoryAdmissionError) return null;
        throw error;
      },
    );
  }
  return admitted[0] ?? null;
}

/**
 * Sizes the distinct segments named by `locators[0..count)` before reservation:
 * - inspects higher-index (memory) segments first so wide resident rows bail without opening
 *   stored group wrappers;
 * - reads each stored group's root via a `read-step/sizing` grant and a sizing `MetadataReader`
 *   so every fetched group is sized under the governor without holding a segment list across waits.
 */
function sizeFetchedSegments(
  spec: FastRowsSpec,
  runtime: QueryRuntime,
  table: TableSnapshot,
  locators: Float64Array,
  count: number,
  retained: boolean,
): MaybePromise<boolean> {
  if (count === 0) return true;
  // Collect distinct segment indices, sorted descending (memory segments first).
  const distinctSegs: number[] = [];
  for (let i = 0; i < count; i++) {
    const s = locatorSegment(locators[i] ?? 0);
    if (!distinctSegs.includes(s)) distinctSegs.push(s);
  }
  if (distinctSegs.length > 1) {
    // Mixed multi-segment lookups touching an unpublished memtable with varlen columns may hold
    // multi-MiB resident values; bail before constructing any segment wrappers so fallback stays
    // within the strict wrapper-construction budget.
    if (spec.hasVarlen && table.readRecipeBytes !== undefined) {
      for (let i = 0; i < count; i++) {
        if (table.readRecipeBytes(locators[i] ?? -1) !== null) return false;
      }
    }
    distinctSegs.sort((a, b) => b - a);
  }

  const caches = metadataCachesFor(runtime.view.pages);
  const metadata = new MetadataReader(runtime.view.pages, caches);

  const checkRootCols = (root: GroupRoot): boolean => {
    const cols = root.columns;
    for (const colId of spec.fetchColumnIds) {
      let found = false;
      for (const col of cols) {
        if (col.columnId === colId) {
          found = true;
          break;
        }
      }
      if (!found) return false;
    }
    return true;
  };

  const stepSeg = (idx: number): MaybePromise<boolean> => {
    for (let i = idx; i < distinctSegs.length; i++) {
      const segIdx = at(distinctSegs, i);
      const seg = table.segmentAt ? table.segmentAt(segIdx) : table.segments[segIdx];
      if (seg === undefined) return false;
      if (seg.kind === "memory") {
        if (!residentSegmentFitsFast(seg, spec, locators, count, segIdx, retained)) return false;
        continue;
      }
      const rootRef = seg.group.root;
      const cap = Math.max(65536, parseCharge(rootRef.length) + rootRef.length);
      const readGrantMaybe = admitSizingGrant(runtime, "read-step/sizing", cap);
      const withReadGrant = (readGrant: Grant | null): MaybePromise<boolean> => {
        if (readGrant === null) return false;
        const closeReadGrant = () => {
          if (readGrant.allocated > 0) readGrant.free(readGrant.allocated);
          readGrant.close();
        };
        let asyncHeld = false;
        try {
          const rootMaybe = metadata.groupRoot(rootRef, readGrant);
          if (isPromise(rootMaybe)) {
            asyncHeld = true;
            return rootMaybe.then(
              (held) => {
                let ok: boolean;
                try {
                  ok = checkRootCols(held.value);
                } finally {
                  held.release();
                  closeReadGrant();
                }
                return ok ? stepSeg(i + 1) : false;
              },
              (error: unknown) => {
                closeReadGrant();
                if (isFatalFastError(error, runtime.signal)) throw error;
                return false;
              },
            );
          }
          try {
            if (!checkRootCols(rootMaybe.value)) return false;
          } finally {
            rootMaybe.release();
          }
        } catch (error) {
          if (isFatalFastError(error, runtime.signal)) throw error;
          return false;
        } finally {
          if (!asyncHeld) closeReadGrant();
        }
        return true;
      };
      if (isPromise(readGrantMaybe)) {
        return readGrantMaybe.then((g) => {
          const r = withReadGrant(g);
          if (isPromise(r)) return r;
          return r ? stepSeg(i + 1) : false;
        });
      }
      const r = withReadGrant(readGrantMaybe);
      if (isPromise(r)) return r;
      if (!r) return false;
    }
    return true;
  };

  return stepSeg(0);
}

/**
 * Attempts to execute `spec` via the lean point/keyed fast path, honoring lookup sizing,
 * single-chunk memtable retention, group-root sizing, whole-query `runtime.reserve(...)`
 * admission, and immediate cursor cancel/close semantics.
 * Returns `false` if rejected synchronously before any async work so the caller runs
 * `genericProgram`; otherwise returns `MaybePromise<void>` (synchronous when warm).
 */
export function tryFastPoint(
  plan: PhysicalPlan,
  spec: FastPointSpec,
  runtime: QueryRuntime,
  sink: Operator,
  fallback: () => MaybePromise<void>,
): MaybePromise<void> | false {
  if (
    runtime.signal.aborted ||
    runtime.request.statement !== null ||
    runtime.request.outputBuffers !== undefined ||
    (runtime.request.resultFrameRows !== undefined && runtime.request.resultFrameRows !== null) ||
    runtime.nativeParameters !== null ||
    runtime.hasParentPendingInitPlans ||
    (spec.initPlans.size === 0 && runtime.hasPendingInitPlans) ||
    !(sink instanceof ResultSink) ||
    runtime.request.parameters.length !== plan.placeholderCount ||
    hasUnsupportedFastParams(runtime.request.parameters)
  ) {
    return false;
  }

  if (spec.kind === "values") {
    return tryFastValues(plan, spec, runtime, sink, fallback);
  }

  const index = runtime.view.index(spec.leaf.tableId, spec.leaf.indexId);
  const indexWidth = index.def.columnIds.length;
  if (spec.leaf.op === "keyLookup" && !spec.leaf.keys.every((t) => t.length === indexWidth)) {
    return false;
  }

  if (spec.kind === "count") {
    return tryFastCount(plan, spec, runtime, sink, index, indexWidth, fallback);
  }
  return tryFastRows(plan, spec, runtime, sink, index, indexWidth, fallback);
}

function reserveSingleRow(
  plan: PhysicalPlan,
  runtime: QueryRuntime,
  scratchBytes: number,
  leaf: IndexLeaf | null,
  fallback: () => MaybePromise<void>,
  run: (
    scratch: Grant,
    result: Grant | null,
    onTransfer: () => void,
    onCommit: () => void,
    state: { readonly transferred: boolean; readonly committed: boolean },
    bail: () => MaybePromise<void>,
  ) => EmitOutcome,
): MaybePromise<void> | false {
  const resultBytes = singleRowResultBytes(plan, runtime);
  if (scratchBytes + resultBytes > runtime.sizingBytes) return false;
  runtime.beginFastReservation(scratchBytes, resultBytes);
  const reserved = runtime.reserve(leaf === null ? [] : [{ rel: leaf, minimum: scratchBytes }]);
  const runAfterReserve = (): MaybePromise<void> => {
    const grants = runtime.takeFastGrants();
    if (runtime.signal.aborted) {
      grants?.scratch.close();
      grants?.result?.close();
      runtime.signal.throwIfAborted();
    }
    if (grants === null) return fallback();
    const state = { transferred: false, committed: false };
    const bail = (): MaybePromise<void> => {
      if (!state.transferred) grants.result?.close();
      return state.committed ? undefined : fallback();
    };
    let outcome: EmitOutcome;
    try {
      outcome = run(
        grants.scratch,
        grants.result,
        () => {
          state.transferred = true;
        },
        () => {
          state.committed = true;
        },
        state,
        bail,
      );
    } catch (error) {
      if (!state.transferred) grants.result?.close();
      throw error;
    }
    if (outcome === "ok") return;
    if (outcome instanceof Promise) return outcome;
    return bail();
  };
  return isPromise(reserved) ? reserved.then(runAfterReserve) : runAfterReserve();
}

function tryFastValues(
  plan: PhysicalPlan,
  spec: FastValuesSpec,
  runtime: QueryRuntime,
  sink: Operator,
  fallback: () => MaybePromise<void>,
): MaybePromise<void> | false {
  if (spec.initSlots.length > 0 && !resolveFastInitSlots(spec.initPlans, spec.initSlots, runtime)) {
    return false;
  }
  const scratchBytes = plan.placeholderCount === 0 ? 4096 : FAST_SCRATCH_BASE_BYTES;
  return reserveSingleRow(
    plan,
    runtime,
    scratchBytes,
    null,
    fallback,
    (scratch, result, onTransfer, onCommit, state) => {
      try {
        const slots = bindFastParams(plan, runtime, scratch);
        return emitFastSingleRow(
          runtime,
          sink,
          plan,
          slots === null
            ? null
            : materializeCountOutputs(spec.outputExprs, { kind: "int64" }, 0, slots, runtime),
          result,
          onTransfer,
          onCommit,
          () => {
            recordProfile(runtime, spec.innerValues, 1);
            recordProfile(runtime, spec.root, 1);
            runtime.pipeline();
          },
        );
      } catch (error) {
        if (state.committed || isFatalFastError(error, runtime.signal)) throw error;
        return "bail";
      } finally {
        closeGrant(scratch);
      }
    },
  );
}

function tryFastCount(
  plan: PhysicalPlan,
  spec: FastCountSpec,
  runtime: QueryRuntime,
  sink: Operator,
  index: ReturnType<QueryRuntime["view"]["index"]>,
  indexWidth: number,
  fallback: () => MaybePromise<void>,
): MaybePromise<void> | false {
  if (
    (spec.leafInitSlots.length > 0 &&
      !resolveFastInitSlots(spec.initPlans, spec.leafInitSlots, runtime)) ||
    (spec.outerProjectInitSlots.length > 0 &&
      !resolveFastInitSlots(spec.initPlans, spec.outerProjectInitSlots, runtime))
  ) {
    return false;
  }

  let preRangePlan: IndexRangePlan | null = null;
  let scratchBytes =
    plan.placeholderCount === 0 && spec.leafInitSlots.length === 0 ? 4096 : FAST_SCRATCH_BASE_BYTES;
  const { leaf, preEncoded } = spec;
  if (leaf.op === "indexRange" && preEncoded?.kind === "range" && !preEncoded.empty) {
    const { lower, upper } = preEncoded;
    const planned = planFastRange(spec, leaf, index, lower, upper);
    if (planned !== null) preRangePlan = planned.plan;
    else if (!isExactFullRangeEq(leaf, indexWidth, lower, upper)) return false;
  }
  if (leaf.op === "indexRange" && index.planRange !== undefined) {
    const cursor = preRangePlan?.minimumBytes ?? cursorMinimum(runtime, leaf);
    scratchBytes = Math.max(FAST_SCRATCH_BASE_BYTES, cursor + FAST_SCRATCH_BASE_BYTES / 2);
  }
  return reserveSingleRow(
    plan,
    runtime,
    scratchBytes,
    spec.leaf,
    fallback,
    (scratch, result, onTransfer, onCommit, state, bail) =>
      executeFastCountBody(
        plan,
        spec,
        runtime,
        sink,
        index,
        indexWidth,
        scratch,
        result,
        onTransfer,
        onCommit,
        state,
        preRangePlan,
        bail,
      ),
  );
}

/** The entries `cursor` has left, `counted` before them included. */
async function countOn(cursor: IndexCursor, counted: number, signal: AbortSignal): Promise<number> {
  for (;;) {
    const read = await cursor.skip(COUNT_STEP_ROWS);
    signal.throwIfAborted();
    if (read === 0) return counted;
    counted += read;
    const pause = pauseIfDue({ signal });
    if (pause !== undefined) await pause;
  }
}

function executeFastCountBody(
  plan: PhysicalPlan,
  spec: FastCountSpec,
  runtime: QueryRuntime,
  sink: Operator,
  index: ReturnType<QueryRuntime["view"]["index"]>,
  indexWidth: number,
  scratchGrant: Grant,
  resultGrant: Grant | null,
  onTransfer: () => void,
  onCommit: () => void,
  state: { readonly transferred: boolean; readonly committed: boolean },
  preRangePlan: IndexRangePlan | null,
  bail: () => MaybePromise<void>,
): EmitOutcome {
  let boundSlots: FlatVector[] = [];
  const emit = (count: number) => {
    noteCounted(count, true);
    return emitFastCount(
      runtime,
      sink,
      plan,
      spec,
      boundSlots,
      count,
      true,
      resultGrant,
      onTransfer,
      onCommit,
    );
  };
  if (
    plan.placeholderCount === 0 &&
    spec.preEncoded !== null &&
    spec.preEncoded.kind === "probe" &&
    spec.leaf.op === "keyLookup"
  ) {
    try {
      const locatorCount = probeKeysSync(index, spec.preEncoded.keys);
      return locatorCount < 0 ? "bail" : emit(locatorCount);
    } finally {
      closeGrant(scratchGrant);
    }
  }

  const keyBatches: KeyBatch[] = [];
  let activeCursor: { close(): void } | null = null;
  const { signal } = runtime;
  let held = false;
  const release = () => {
    activeCursor?.close();
    for (let i = keyBatches.length - 1; i >= 0; i--) keyBatches[i]?.close();
    keyBatches.length = 0;
    closeGrant(scratchGrant);
  };
  const finishCount = async (cursor: IndexCursor, first: MaybePromise<number>, priorCount = 0) => {
    let outcome: EmitOutcome;
    try {
      try {
        const read = await first;
        signal.throwIfAborted();
        outcome = emit(read === 0 ? priorCount : await countOn(cursor, priorCount + read, signal));
      } finally {
        release();
      }
      if (outcome instanceof Promise) await outcome;
    } catch (error) {
      if (state.committed || isFatalFastError(error, signal)) {
        if (!state.transferred) resultGrant?.close();
        throw error;
      }
      outcome = "bail";
    }
    if (outcome === "bail") await bail();
  };
  try {
    const slots = bindFastParams(plan, runtime, scratchGrant);
    if (slots === null) return "bail";
    boundSlots = slots;
    const access = resolveAccess(spec, index, indexWidth, slots, scratchGrant, keyBatches);
    if (access === null) return "bail";
    if (access.empty) {
      return emitFastEmpty(
        runtime,
        sink,
        plan,
        spec,
        resultGrant,
        onTransfer,
        onCommit,
        boundSlots,
      );
    }
    const counted = countAccessSync(
      access,
      index,
      spec.leaf.op,
      scratchGrant,
      signal,
      preRangePlan,
      (c) => {
        activeCursor = c;
      },
    );
    if (counted.kind === "bail") return "bail";
    if (counted.kind === "async") {
      held = true;
      return finishCount(counted.cursor, counted.next, counted.count);
    }
    return emit(counted.count);
  } catch (error) {
    if (state.committed || isFatalFastError(error, signal)) throw error;
    return "bail";
  } finally {
    if (!held) release();
  }
}

function tryFastRows(
  plan: PhysicalPlan,
  spec: FastRowsSpec,
  runtime: QueryRuntime,
  sink: Operator,
  index: ReturnType<QueryRuntime["view"]["index"]>,
  indexWidth: number,
  fallback: () => MaybePromise<void>,
): MaybePromise<void> | false {
  const windowBytes = runtime.request.resultWindowBytes ?? 4 * 1024 * 1024;
  const resultBytes = Math.min(
    windowBytes,
    Math.max(
      4096,
      resultFrameMetadataBytes(plan.columns.length) +
        columnStoreFixedBytes(
          plan.columns.map((c) => c.type),
          8,
          64,
        ) +
        16384,
    ),
  );

  // Reserve and emit an empty result (used for LIMIT 0 and statically empty ranges).
  const runEmpty = (): MaybePromise<void> | false => {
    const scratchBytes = FAST_SCRATCH_BASE_BYTES;
    if (scratchBytes + resultBytes > runtime.sizingBytes) return false;
    runtime.beginFastReservation(scratchBytes, resultBytes);
    const reserved = runtime.reserve([{ rel: spec.leaf, minimum: scratchBytes }]);
    const finishEmpty = (): MaybePromise<void> => {
      const grants = runtime.takeFastGrants();
      if (runtime.signal.aborted) {
        grants?.scratch.close();
        grants?.result?.close();
        runtime.signal.throwIfAborted();
      }
      if (grants === null) return fallback();
      const transfer = { transferred: false, committed: false };
      try {
        const emitted = emitFastEmpty(
          runtime,
          sink,
          plan,
          spec,
          grants.result,
          () => {
            transfer.transferred = true;
          },
          () => {
            transfer.committed = true;
          },
        );
        if (emitted === "bail") {
          if (!transfer.transferred) grants.result?.close();
          if (!transfer.committed) return fallback();
          return;
        }
        if (emitted instanceof Promise) return emitted;
      } catch (error) {
        if (!transfer.transferred) grants.result?.close();
        throw error;
      } finally {
        if (grants.scratch.allocated > 0) grants.scratch.free(grants.scratch.allocated);
        grants.scratch.close();
      }
    };
    return isPromise(reserved) ? reserved.then(finishEmpty) : finishEmpty();
  };

  // Phase 1 & 2: Parameter/key evaluation + lookup sizing cursor pass (`LOOKUP_SIZING_LABEL`).
  let sizingGrant: Grant | null = null;
  const sizingKeyBatches: KeyBatch[] = [];
  const closeSizingGrant = () => {
    for (let i = sizingKeyBatches.length - 1; i >= 0; i--) sizingKeyBatches[i]?.close();
    sizingKeyBatches.length = 0;
    if (sizingGrant !== null) {
      if (sizingGrant.allocated > 0) sizingGrant.free(sizingGrant.allocated);
      sizingGrant.close();
      sizingGrant = null;
    }
  };

  const runSizingWithAccess = (
    access: ResolvedAccess,
    limitVal: number | null,
    offsetVal: number,
    wentAsync: boolean,
  ): MaybePromise<void> | false => {
    const deferSkipForInnerInit = spec.innerProjectInitSlots.length > 0 && offsetVal > 0;
    const sizingOrderSatisfied = access.orderSatisfied && !deferSkipForInnerInit;
    const sizingMaxPlanMin = access.maxPlanMin;
    const sizingLimitVal = limitVal;
    const sizingOffsetVal = offsetVal;
    const sizingCoversFullLeaf =
      (!sizingOrderSatisfied || sizingOffsetVal === 0) &&
      (!sizingOrderSatisfied || sizingLimitVal === null);

    const afterSizing = (
      res: CursorCollectResult,
      sizingAsync: boolean,
    ): MaybePromise<void> | false => {
      closeSizingGrant();
      const asyncNow = wentAsync || sizingAsync;
      if (runtime.signal.aborted) runtime.signal.throwIfAborted();
      if (res.kind !== "ok") return asyncNow ? fallback() : false;

      const sizingLocators = res.locators;
      const sizingCount = res.count;

      // Phase 3: Open source table and size fetched segments BEFORE retaining any source recipe,
      // so wide/ineligible rows bail cleanly with `runtime.#sourceRecipes` untouched and let
      // `genericProgram` run its own `retainSourceRow` + emitted-row `resultSizing` path.
      const afterTable = (
        table: TableSnapshot | null,
        tableAsync: boolean,
      ): MaybePromise<void> | false => {
        const nowAsync = asyncNow || tableAsync;
        if (runtime.signal.aborted) runtime.signal.throwIfAborted();

        const afterGroupSizing = (
          fits: boolean,
          sizeAsync: boolean,
        ): MaybePromise<void> | false => {
          const sizedAsync = nowAsync || sizeAsync;
          if (runtime.signal.aborted) runtime.signal.throwIfAborted();
          if (!fits) return sizedAsync ? fallback() : false;

          // Evaluate projection initPlans lazily only when matching rows reach them, BEFORE
          // retaining any source recipe or admitting the outer working set.
          if (
            sizingCount > 0 &&
            ((spec.innerProjectInitSlots.length > 0 &&
              !resolveFastInitSlots(spec.initPlans, spec.innerProjectInitSlots, runtime)) ||
              ((sizingOrderSatisfied || sizingOffsetVal < sizingCount) &&
                spec.outerProjectInitSlots.length > 0 &&
                !resolveFastInitSlots(spec.initPlans, spec.outerProjectInitSlots, runtime)))
          ) {
            return sizedAsync ? fallback() : false;
          }

          const scratchBytes = Math.max(FAST_SCRATCH_BASE_BYTES, sizingMaxPlanMin + 65536);
          if (scratchBytes + resultBytes > runtime.sizingBytes) {
            return sizedAsync ? fallback() : false;
          }

          // Phase 4: Opportunistically retain a single-chunk resident memtable before reservation
          // (only when sizing covered the full leaf output and fast-point is ready to reserve).
          const afterRetain = (retained: boolean): MaybePromise<void> | false => {
            if (runtime.signal.aborted) runtime.signal.throwIfAborted();

            const reserveWithTable = (
              execTable: TableSnapshot | null,
            ): MaybePromise<void> | false => {
              if (runtime.signal.aborted) runtime.signal.throwIfAborted();
              // Phase 5: Admit execution scratch + result grant atomically via `runtime.reserve(...)`.
              runtime.beginFastReservation(scratchBytes, resultBytes);
              const reserved = runtime.reserve([{ rel: spec.leaf, minimum: scratchBytes }]);

              const runAfterReserve = (): MaybePromise<void> => {
                const grants = runtime.takeFastGrants();
                if (runtime.signal.aborted) {
                  grants?.scratch.close();
                  grants?.result?.close();
                  runtime.signal.throwIfAborted();
                }
                if (grants === null) return fallback();
                return executeFastRowsAfterReserve(
                  plan,
                  spec,
                  runtime,
                  sink,
                  index,
                  indexWidth,
                  grants.scratch,
                  grants.result,
                  execTable,
                  retained,
                  sizingLimitVal,
                  sizingOffsetVal,
                  sizingOrderSatisfied,
                  fallback,
                );
              };

              return isPromise(reserved) ? reserved.then(runAfterReserve) : runAfterReserve();
            };

            if (retained) {
              // Re-acquire `runtime.sourceView().table(...)` so execution reads from `recipe.table`.
              const retainedTableMaybe = runtime
                .sourceView()
                .table(spec.leaf.tableId, { budget: DENY_ALL });
              return isPromise(retainedTableMaybe)
                ? retainedTableMaybe.then((t) => reserveWithTable(t) as MaybePromise<void>)
                : reserveWithTable(retainedTableMaybe);
            }
            return reserveWithTable(table);
          };

          if (
            sizingCoversFullLeaf &&
            sizingCount > 0 &&
            spec.fetchColumnIds.length > 0 &&
            isOneChunk(sizingLocators, sizingCount)
          ) {
            const firstLoc = sizingLocators[0] ?? -1;
            const ret = runtime.retainSourceRow(spec.leaf.tableId, firstLoc);
            return isPromise(ret)
              ? ret.then((r) => afterRetain(r) as MaybePromise<void>)
              : afterRetain(ret);
          }
          return afterRetain(false);
        };

        if (table === null || sizingCount === 0 || spec.fetchColumnIds.length === 0) {
          return afterGroupSizing(true, false);
        }
        const sized = sizeFetchedSegments(spec, runtime, table, sizingLocators, sizingCount, false);
        return isPromise(sized)
          ? sized.then((ok) => afterGroupSizing(ok, true) as MaybePromise<void>)
          : afterGroupSizing(sized, false);
      };

      if (sizingCount === 0 || spec.fetchColumnIds.length === 0) {
        return afterTable(null, false);
      }
      const tableMaybe = runtime.sourceView().table(spec.leaf.tableId, { budget: DENY_ALL });
      return isPromise(tableMaybe)
        ? tableMaybe.then((t) => afterTable(t, true) as MaybePromise<void>)
        : afterTable(tableMaybe, false);
    };

    const maxPull =
      sizingOrderSatisfied && limitVal !== null
        ? Math.min(limitVal, FAST_MAX_ROWS)
        : FAST_MAX_ROWS + 1;
    const skipCount = sizingOrderSatisfied && offsetVal > 0 ? offsetVal : 0;

    let sizingResult: MaybePromise<CursorCollectResult>;
    try {
      const collected = collectAccess(
        access,
        index,
        sizingGrant,
        runtime.signal,
        skipCount,
        maxPull,
      );
      if (collected === null) {
        closeSizingGrant();
        return wentAsync ? fallback() : false;
      }
      sizingResult = collected;
    } catch (error) {
      closeSizingGrant();
      if (isFatalFastError(error, runtime.signal)) throw error;
      return wentAsync ? fallback() : false;
    }

    if (isPromise(sizingResult)) {
      return sizingResult.then(
        (res) => afterSizing(res, true) as MaybePromise<void>,
        (error: unknown) => {
          closeSizingGrant();
          throw error;
        },
      );
    }
    return afterSizing(sizingResult, false);
  };

  try {
    if (
      spec.preEncoded !== null &&
      plan.placeholderCount === 0 &&
      spec.leafInitSlots.length === 0
    ) {
      const bounds = evalLimitOffset(spec.limitBound, spec.offsetBound, []);
      if (bounds === null) return false;
      if (bounds.limit === 0) return runEmpty();
      const access = resolveAccess(spec, index, indexWidth, [], DENY_ALL as unknown as Grant, []);
      if (access === null) return false;
      if (access.empty) return runEmpty();
      if (access.orderSatisfied && bounds.limit !== null && bounds.limit > FAST_MAX_ROWS)
        return false;
      if (access.plans !== null) {
        const needBytes = Math.max(4096, access.maxPlanMin);
        if (needBytes > runtime.sizingBytes) return false;
        const grantMaybe = admitSizingGrant(runtime, LOOKUP_SIZING_LABEL, needBytes);
        if (isPromise(grantMaybe)) {
          return grantMaybe.then((g) => {
            if (g === null) return fallback();
            sizingGrant = g;
            const r = runSizingWithAccess(access, bounds.limit, bounds.offset, true);
            return r === false ? fallback() : r;
          });
        }
        if (grantMaybe === null) return false;
        sizingGrant = grantMaybe;
      }
      return runSizingWithAccess(access, bounds.limit, bounds.offset, false);
    }

    // Const LIMIT 0 with 0 placeholders never evaluates leaf key initPlans (PostgreSQL order).
    if (
      plan.placeholderCount === 0 &&
      spec.limitBound?.kind === "const" &&
      spec.limitBound.value === 0 &&
      (spec.offsetBound === null ||
        (spec.offsetBound.kind === "const" && spec.offsetBound.value >= 0))
    ) {
      return runEmpty();
    }

    const baseCursorMin =
      index.planRange !== undefined || index.planProbe !== undefined
        ? cursorMinimum(runtime, spec.leaf)
        : 0;
    const needBytes = Math.max(FAST_SCRATCH_BASE_BYTES, baseCursorMin + 65536);
    if (needBytes > runtime.sizingBytes) return false;
    const continueWithParamGrant = (
      grant: Grant | null,
      wentAsync: boolean,
    ): MaybePromise<void> | false => {
      const fail = (): MaybePromise<void> | false => {
        closeSizingGrant();
        return wentAsync ? fallback() : false;
      };
      const empty = (): MaybePromise<void> | false => {
        closeSizingGrant();
        const r = runEmpty();
        return r === false ? (wentAsync ? fallback() : false) : r;
      };
      if (grant === null) return fail();
      sizingGrant = grant;
      try {
        let slots = bindFastParams(plan, runtime, sizingGrant);
        if (slots === null) return fail();
        const bounds = evalLimitOffset(spec.limitBound, spec.offsetBound, slots);
        if (bounds === null) return fail();
        if (bounds.limit === 0) return empty();
        if (spec.leafInitSlots.length > 0) {
          closeSizingGrant();
          if (!resolveFastInitSlots(spec.initPlans, spec.leafInitSlots, runtime)) return fail();
          sizingGrant = runtime.governor.tryAdmit({
            label: LOOKUP_SIZING_LABEL,
            minimumBytes: needBytes,
            spillable: false,
          });
          if (sizingGrant === null) return fail();
          slots = bindFastParams(plan, runtime, sizingGrant);
          if (slots === null) return fail();
        }
        const access = resolveAccess(spec, index, indexWidth, slots, sizingGrant, sizingKeyBatches);
        if (access === null) return fail();
        if (access.empty) return empty();
        if (access.orderSatisfied && bounds.limit !== null && bounds.limit > FAST_MAX_ROWS)
          return fail();
        return runSizingWithAccess(access, bounds.limit, bounds.offset, wentAsync);
      } catch (error) {
        closeSizingGrant();
        if (isFatalFastError(error, runtime.signal)) throw error;
        return wentAsync ? fallback() : false;
      }
    };

    const grantMaybe = admitSizingGrant(runtime, LOOKUP_SIZING_LABEL, needBytes);
    if (isPromise(grantMaybe)) {
      return grantMaybe.then((g) => {
        const r = continueWithParamGrant(g, true);
        return r === false ? fallback() : r;
      });
    }
    return continueWithParamGrant(grantMaybe, false);
  } catch (error) {
    closeSizingGrant();
    if (isFatalFastError(error, runtime.signal)) throw error;
    return false;
  }
}

function executeFastRowsAfterReserve(
  plan: PhysicalPlan,
  spec: FastRowsSpec,
  runtime: QueryRuntime,
  sink: Operator,
  index: ReturnType<QueryRuntime["view"]["index"]>,
  indexWidth: number,
  scratchGrant: Grant,
  resultGrant: Grant | null,
  cachedTable: TableSnapshot | null,
  retained: boolean,
  limitVal: number | null,
  offsetVal: number,
  sizingOrderSatisfied: boolean,
  fallback: () => MaybePromise<void>,
): MaybePromise<void> {
  const openReaders: ChunkPages[] = [];
  const openedRoots: Array<Held<GroupRoot>> = [];
  const borrowedMemSegs: MemorySegment[] = [];
  const keyBatches: KeyBatch[] = [];
  let execSlots: FlatVector[] = [];
  const transfer = { transferred: false, committed: false };
  const onTransfer = () => {
    transfer.transferred = true;
  };
  const onCommit = () => {
    transfer.committed = true;
  };

  const cleanup = () => {
    releaseFastScratch(openReaders, openedRoots, borrowedMemSegs, keyBatches, !retained);
    closeGrant(scratchGrant);
    if (!transfer.transferred) resultGrant?.close();
  };

  const finishEmit = (emitted: EmitOutcome, onDone?: () => void): MaybePromise<void> => {
    if (emitted === "bail") {
      cleanup();
      if (transfer.committed) return;
      return fallback();
    }
    if (emitted instanceof Promise) {
      return emitted.then(
        () => {
          onDone?.();
          cleanup();
        },
        (error: unknown) => {
          cleanup();
          throw error;
        },
      );
    }
    onDone?.();
    cleanup();
    return;
  };

  const finishWithLocators = (
    locators: Float64Array,
    locatorCount: number,
    orderSatisfied: boolean,
  ): MaybePromise<void> => {
    try {
      if (runtime.signal.aborted) runtime.signal.throwIfAborted();
      if (locatorCount === 0) {
        return finishEmit(
          emitFastEmpty(runtime, sink, plan, spec, resultGrant, onTransfer, onCommit),
        );
      }

      // Apply offset/limit if not already handled by an ordered range cursor.
      let activeStart = 0;
      let activeEnd = locatorCount;
      if (spec.sortKeys.length === 0 && !orderSatisfied) {
        const win = sliceWindow(locatorCount, offsetVal, limitVal);
        activeStart = win.start;
        activeEnd = win.end;
        if (activeStart >= activeEnd) {
          return finishEmit(
            emitFastEmpty(runtime, sink, plan, spec, resultGrant, onTransfer, onCommit),
          );
        }
      }
      const fetchCount = activeEnd - activeStart;

      // Reuse the table view from Phase 4 (which is `recipe.table` when retained).
      let table = cachedTable;
      if (table === null) {
        const tableMaybe = runtime.sourceView().table(spec.leaf.tableId, { budget: DENY_ALL });
        if (isPromise(tableMaybe)) {
          tableMaybe.catch(() => undefined);
          cleanup();
          return fallback();
        }
        table = tableMaybe;
      }

      const directories = directoryCacheFor(runtime.view.pages);
      const execMetadata = new MetadataReader(
        runtime.view.pages,
        metadataCachesFor(runtime.view.pages),
      );

      // Check if all locators belong to a single segment (99.9% fast path).
      const firstLoc = locators[activeStart] ?? 0;
      const firstSegIdx = locatorSegment(firstLoc);
      let singleSeg = true;
      for (let i = 1; i < fetchCount; i++) {
        if (locatorSegment(locators[activeStart + i] ?? 0) !== firstSegIdx) {
          singleSeg = false;
          break;
        }
      }

      const emitFetched = (
        fetchedVectors: FlatVector[] | null,
        origIdx: Int32Array | null,
      ): MaybePromise<void> => {
        try {
          if (runtime.signal.aborted) runtime.signal.throwIfAborted();
          if (fetchedVectors === null) {
            cleanup();
            return fallback();
          }

          // Order & slice (in-memory for 1..64 rows).
          let finalCount = fetchCount;
          let selection: { rows: Uint16Array; count: number } | null = null;
          if (spec.sortKeys.length > 0 && !orderSatisfied) {
            const idx = new Uint16Array(fetchCount);
            for (let i = 0; i < fetchCount; i++) idx[i] = i;
            if (fetchCount > 1) {
              idx.sort((a, b) => {
                for (const sk of spec.sortKeys) {
                  const cmp = compareRowSlots(at(fetchedVectors, sk.fetchIndex), a, b, sk);
                  if (cmp !== 0) return cmp;
                }
                return a - b;
              });
            }
            const win = sliceWindow(fetchCount, offsetVal, limitVal);
            finalCount = win.end - win.start;
            if (finalCount === 0) {
              return finishEmit(
                emitFastEmpty(runtime, sink, plan, spec, resultGrant, onTransfer, onCommit),
              );
            }
            const sliced =
              win.start === 0 && win.end === fetchCount ? idx : idx.subarray(win.start, win.end);
            selection = { rows: sliced, count: finalCount };
          } else if (singleSeg && fetchCount > 1 && origIdx !== null) {
            let identity = true;
            for (let i = 0; i < fetchCount; i++) {
              if (origIdx[i] !== i) {
                identity = false;
                break;
              }
            }
            if (!identity) {
              const inv = new Uint16Array(fetchCount);
              for (let i = 0; i < fetchCount; i++) inv[origIdx[i] ?? 0] = i;
              selection = { rows: inv, count: fetchCount };
            }
          }

          const outCols = new Array<FlatVector>(spec.outputExprs.length);
          const vecLen = selection === null ? finalCount : fetchCount;
          for (let c = 0; c < spec.outputExprs.length; c++) {
            const expr = at(spec.outputExprs, c);
            if (expr.kind === "fetch") {
              outCols[c] = at(fetchedVectors, expr.fetchIndex);
            } else {
              const scalar = resolveOutputScalar(expr, execSlots, runtime);
              if (scalar === null) {
                cleanup();
                return fallback();
              }
              const mat = materializeScalarSlot(scalar, 0, vecLen);
              if (mat === null) {
                cleanup();
                return fallback();
              }
              outCols[c] = mat;
            }
          }

          const emitted = installResultAndEmit(
            runtime,
            sink,
            plan,
            outCols,
            finalCount,
            selection,
            resultGrant,
            onTransfer,
            onCommit,
            !spec.hasDuplicateOutputs,
          );
          return finishEmit(emitted, () => {
            recordProfile(runtime, spec.leaf, fetchCount);
            recordProfile(runtime, spec.innerProject, fetchCount);
            recordProfile(runtime, spec.sort ?? spec.limit, finalCount);
            recordProfile(runtime, spec.outerProject, finalCount);
            runtime.pipeline();
          });
        } catch (error) {
          cleanup();
          if (transfer.committed || isFatalFastError(error, runtime.signal)) throw error;
          return fallback();
        }
      };

      if (spec.fetchColumnIds.length === 0) {
        return emitFetched([], null);
      }

      const finishFetch = (
        res: MaybePromise<FlatVector[] | null>,
        origSnap: Int32Array | null,
      ): MaybePromise<void> =>
        isPromise(res)
          ? res.then(
              (vecs) => emitFetched(vecs, origSnap),
              (error: unknown) => {
                cleanup();
                if (isFatalFastError(error, runtime.signal)) throw error;
                return fallback();
              },
            )
          : emitFetched(res, origSnap);

      if (singleSeg) {
        const seg = table.segmentAt ? table.segmentAt(firstSegIdx) : table.segments[firstSegIdx];
        if (seg === undefined) {
          cleanup();
          return fallback();
        }
        let asc = true;
        for (let i = 0; i < fetchCount; i++) {
          const pos = locatorPosition(locators[activeStart + i] ?? 0);
          if (pos >= seg.rowCount) {
            cleanup();
            return fallback();
          }
          SCRATCH_POSITIONS[i] = pos;
          SCRATCH_ORIG_IDX[i] = i;
          if (i > 0 && pos < (SCRATCH_POSITIONS[i - 1] ?? 0)) asc = false;
        }
        if (!asc) {
          for (let i = 1; i < fetchCount; i++) {
            const p = SCRATCH_POSITIONS[i] ?? 0;
            const o = SCRATCH_ORIG_IDX[i] ?? 0;
            let j = i - 1;
            while (j >= 0 && (SCRATCH_POSITIONS[j] ?? 0) > p) {
              SCRATCH_POSITIONS[j + 1] = SCRATCH_POSITIONS[j] ?? 0;
              SCRATCH_ORIG_IDX[j + 1] = SCRATCH_ORIG_IDX[j] ?? 0;
              j--;
            }
            SCRATCH_POSITIONS[j + 1] = p;
            SCRATCH_ORIG_IDX[j + 1] = o;
          }
        }
        const origSnap = asc ? null : Int32Array.from(SCRATCH_ORIG_IDX.subarray(0, fetchCount));
        return finishFetch(
          fetchFromOneSegment(
            seg,
            spec.fetchColumnIds,
            spec.fetchTypes,
            SCRATCH_POSITIONS.subarray(0, fetchCount),
            runtime,
            scratchGrant,
            directories,
            execMetadata,
            openReaders,
            openedRoots,
            borrowedMemSegs,
          ),
          origSnap,
        );
      }
      return finishFetch(
        fetchFromMultipleSegments(
          table,
          spec.fetchColumnIds,
          spec.fetchTypes,
          locators.subarray(activeStart, activeEnd),
          runtime,
          scratchGrant,
          directories,
          execMetadata,
          openReaders,
          openedRoots,
          borrowedMemSegs,
        ),
        null,
      );
    } catch (error) {
      cleanup();
      if (transfer.committed || isFatalFastError(error, runtime.signal)) throw error;
      return fallback();
    }
  };

  let execCollect: MaybePromise<CursorCollectResult>;
  let execOrderSatisfied = sizingOrderSatisfied;
  try {
    const slots = bindFastParams(plan, runtime, scratchGrant);
    if (slots === null) {
      cleanup();
      return fallback();
    }
    execSlots = slots;
    const access = resolveAccess(spec, index, indexWidth, slots, scratchGrant, keyBatches);
    if (access === null) {
      cleanup();
      return fallback();
    }
    if (access.empty) {
      return finishWithLocators(EMPTY_LOCATORS, 0, false);
    }
    const deferSkip = spec.innerProjectInitSlots.length > 0 && offsetVal > 0;
    execOrderSatisfied = access.orderSatisfied && !deferSkip;
    const maxPull =
      execOrderSatisfied && limitVal !== null
        ? Math.min(limitVal, FAST_MAX_ROWS)
        : FAST_MAX_ROWS + 1;
    const skipCount = execOrderSatisfied && offsetVal > 0 ? offsetVal : 0;

    const collected = collectAccess(
      access,
      index,
      scratchGrant,
      runtime.signal,
      skipCount,
      maxPull,
    );
    if (collected === null) {
      cleanup();
      return fallback();
    }
    execCollect = collected;
  } catch (error) {
    cleanup();
    if (isFatalFastError(error, runtime.signal)) throw error;
    return fallback();
  }

  if (isPromise(execCollect)) {
    return execCollect.then(
      (res) => {
        if (res.kind !== "ok") {
          cleanup();
          return fallback();
        }
        return finishWithLocators(res.locators, res.count, execOrderSatisfied);
      },
      (error: unknown) => {
        cleanup();
        throw error;
      },
    );
  }
  if (execCollect.kind !== "ok") {
    cleanup();
    return fallback();
  }
  return finishWithLocators(execCollect.locators, execCollect.count, execOrderSatisfied);
}

type StoredChunk = GroupRoot["columns"][number];

/**
 * One group's columns, over a store whose reads cost a transaction each: the fetch still opens
 * and gathers one column at a time, but the directories of all of them are read together, then
 * their pages. A `SELECT *` of one row otherwise costs two transactions per column.
 */
class FetchAhead {
  readonly pages: SpaceReader;
  readonly #ahead: ColumnsAhead;
  /** The stored chunk of each fetched column; ends at the first one the group lacks. */
  readonly #chunks: () => Iterable<StoredChunk>;

  constructor(
    runtime: QueryRuntime,
    directories: ReturnType<typeof directoryCacheFor>,
    chunks: () => Iterable<StoredChunk>,
  ) {
    const space = runtime.view.pages;
    const ahead = new ColumnsAhead(space, {
      directories,
      signal: runtime.signal,
      admit: admitAhead(runtime.governor, "fast-point/read-ahead"),
    });
    this.#ahead = ahead;
    this.#chunks = chunks;
    this.pages = {
      peek: (ref, options) => ahead.peek(ref) ?? space.peek(ref, options),
      parsed: (ref) => space.parsed?.(ref) ?? null,
      attach: (ref, parsed, bytes, of) => space.attach?.(ref, parsed, bytes, of) ?? false,
      read: (refs, options) => space.read(refs, options),
    };
  }

  /** Before `chunk` opens: its directory and those of the columns after it. */
  open(chunk: StoredChunk): Promise<void> | null {
    return this.#ahead.open(chunk, () => this.#from(chunk));
  }

  /** Before `chunk` loads: its blobs for `rows` and those of the columns after it. */
  load(chunk: StoredChunk, rows: Uint32Array): Promise<void> | null {
    const directory = this.#ahead.directory(chunk);
    if (directory === null) return null;
    return this.#ahead.load(blobsOf(chunk, directory, rows), () => this.#blobsFrom(chunk, rows));
  }

  drop(): void {
    this.#ahead.drop();
  }

  *#from(first: StoredChunk): Generator<StoredChunk> {
    let started = false;
    for (const chunk of this.#chunks()) if ((started ||= chunk === first)) yield chunk;
  }

  *#blobsFrom(first: StoredChunk, rows: Uint32Array): Generator<BlobRef> {
    for (const chunk of this.#from(first)) {
      const directory = this.#ahead.directory(chunk);
      if (directory === null) return;
      yield* blobsOf(chunk, directory, rows);
    }
  }
}

/** What gathering `rows` of a chunk loads. */
function* blobsOf(
  chunk: StoredChunk,
  directory: ChunkDirectory,
  rows: Uint32Array,
): Generator<BlobRef> {
  for (const page of pagesForPickedRows(directory.pages, rows)) {
    const entry = directory.pages[page];
    if (entry !== undefined) yield blobOf(chunk, entry);
  }
  if (directory.dictionary !== null) yield blobOf(chunk, directory.dictionary);
}

function gatherStoredChunk(
  chunk: StoredChunk,
  type: PhysicalType,
  positions: Uint32Array,
  runtime: QueryRuntime,
  scratchGrant: Grant,
  directories: ReturnType<typeof directoryCacheFor>,
  openReaders: ChunkPages[],
  /** With it, `positions` are the caller's own, never the shared scratch: a read may retry. */
  ahead: FetchAhead | null,
): MaybePromise<FlatVector | null> {
  const finishGather = (
    reader: ChunkPages,
    pages: readonly number[],
    pos: Uint32Array,
  ): FlatVector | null => {
    if (reader.hasLarge === true && reader.largeValueBytesOf(pos) > 0) return null;
    const firstPage = pages[0] ?? 0;
    const lastPage = pages[pages.length - 1] ?? 0;
    const safeInt64 =
      (type.kind === "int64" || type.kind === "time" || type.kind === "timestamp") &&
      reader.isSafe(firstPage, lastPage + 1);
    const isVarlen = isVarlenType(type);
    const varlenBytes = isVarlen ? reader.gatherBytes(pos) : 0;
    if (varlenBytes > FAST_MAX_VARLEN_BYTES) return null;
    const target = allocSmallFlat(type, pos.length, safeInt64, varlenBytes);
    reader.gather(pos, target);
    clearValidityIfAllValid(target, pos.length);
    reader.close();
    const idx = openReaders.indexOf(reader);
    if (idx >= 0) openReaders.splice(idx, 1);
    return target;
  };

  const afterLoad = (
    reader: ChunkPages,
    pages: readonly number[],
    pos: Uint32Array,
  ): MaybePromise<FlatVector | null> => {
    if (reader.dictionary === null) {
      const dict = reader.loadDictionary();
      if (isPromise(dict)) {
        const ownedPos = pos.buffer === SCRATCH_POSITIONS.buffer ? Uint32Array.from(pos) : pos;
        return dict.then(() => finishGather(reader, pages, ownedPos));
      }
    }
    return finishGather(reader, pages, pos);
  };

  const afterOpen = (reader: ChunkPages, pos: Uint32Array): MaybePromise<FlatVector | null> => {
    openReaders.push(reader);
    const pages = reader.pagesForRows(pos);
    const load = (rows: Uint32Array): MaybePromise<FlatVector | null> => {
      const loaded = reader.load(pages);
      if (isPromise(loaded)) {
        const ownedPos = rows.buffer === SCRATCH_POSITIONS.buffer ? Uint32Array.from(rows) : rows;
        return loaded.then(() => afterLoad(reader, pages, ownedPos));
      }
      return afterLoad(reader, pages, rows);
    };
    if (pages.every((page) => reader.isLoaded(page))) return afterLoad(reader, pages, pos);
    const read = ahead?.load(chunk, pos) ?? null;
    return read === null ? load(pos) : read.then(() => load(pos));
  };

  const open = (pos: Uint32Array): MaybePromise<FlatVector | null> => {
    const reader = runtime.request.reads.open(ahead?.pages ?? runtime.view.pages, chunk, {
      budget: scratchGrant,
      ...(directories === undefined ? {} : { directories }),
    });
    if (isPromise(reader)) {
      const ownedPos = pos.buffer === SCRATCH_POSITIONS.buffer ? Uint32Array.from(pos) : pos;
      return reader.then((opened) => afterOpen(opened, ownedPos));
    }
    return afterOpen(reader, pos);
  };
  const read = ahead?.open(chunk) ?? null;
  return read === null ? open(positions) : read.then(() => open(positions));
}

function fetchFromOneSegment(
  seg: Segment,
  fetchColumnIds: readonly number[],
  fetchTypes: readonly PhysicalType[],
  positions: Uint32Array,
  runtime: QueryRuntime,
  scratchGrant: Grant,
  directories: ReturnType<typeof directoryCacheFor>,
  metadata: MetadataReader,
  openReaders: ChunkPages[],
  openedRoots: Array<Held<GroupRoot>>,
  borrowedMemSegs: MemorySegment[],
): MaybePromise<FlatVector[] | null> {
  const count = positions.length;
  const colCount = fetchColumnIds.length;
  const out = new Array<FlatVector>(colCount);

  if (seg.kind === "group") {
    const gatherCols = (
      held: Held<GroupRoot>,
      pos: Uint32Array,
    ): MaybePromise<FlatVector[] | null> => {
      openedRoots.push(held);
      const cols = held.value.columns;
      const ahead =
        colCount > 1 &&
        runtime.view.pages.transactionalReads === true &&
        engineChunkReads(runtime.request.reads)
          ? new FetchAhead(runtime, directories, function* () {
              for (const id of fetchColumnIds) {
                const chunk = cols.find((candidate) => candidate.columnId === id);
                if (chunk === undefined) return;
                yield chunk;
              }
            })
          : null;
      const stepCol = (
        cStart: number,
        activePos: Uint32Array,
      ): MaybePromise<FlatVector[] | null> => {
        for (let c = cStart; c < colCount; c++) {
          const colId = at(fetchColumnIds, c);
          let chunk: (typeof cols)[number] | null = null;
          for (const candidate of cols) {
            if (candidate.columnId === colId) {
              chunk = candidate;
              break;
            }
          }
          if (chunk === null) return null;
          const target = gatherStoredChunk(
            chunk,
            at(fetchTypes, c),
            activePos,
            runtime,
            scratchGrant,
            directories,
            openReaders,
            ahead,
          );
          if (isPromise(target)) {
            const ownedPos =
              activePos.buffer === SCRATCH_POSITIONS.buffer
                ? Uint32Array.from(activePos)
                : activePos;
            return target.then((vec) => {
              if (vec === null) return null;
              out[c] = vec;
              return stepCol(c + 1, ownedPos);
            });
          }
          if (target === null) return null;
          out[c] = target;
        }
        return out;
      };
      if (ahead === null) return stepCol(0, pos);
      let fetched: MaybePromise<FlatVector[] | null>;
      try {
        fetched = stepCol(0, pos.buffer === SCRATCH_POSITIONS.buffer ? Uint32Array.from(pos) : pos);
      } catch (error) {
        ahead.drop();
        throw error;
      }
      if (isPromise(fetched))
        return fetched.finally(() => {
          ahead.drop();
        });
      ahead.drop();
      return fetched;
    };

    const rootMaybe = metadata.groupRoot(seg.group.root, scratchGrant);
    if (isPromise(rootMaybe)) {
      const ownedPos =
        positions.buffer === SCRATCH_POSITIONS.buffer ? Uint32Array.from(positions) : positions;
      return rootMaybe.then((held) => gatherCols(held, ownedPos));
    }
    return gatherCols(rootMaybe, positions);
  }

  // MemorySegment
  if (seg.portableChunk === undefined) return null;
  let borrowed = false;
  for (let c = 0; c < colCount; c++) {
    const colId = at(fetchColumnIds, c);
    const type = at(fetchTypes, c);
    const isVarlen = isVarlenType(type);
    let target: FlatVector | null = null;
    let varlenState: { bytes: Uint8Array; used: number } | undefined;

    let i = 0;
    while (i < count) {
      const chunkIdx = Math.floor((positions[i] ?? 0) / MEMORY_CHUNK_ROWS);
      let j = i + 1;
      while (j < count && Math.floor((positions[j] ?? 0) / MEMORY_CHUNK_ROWS) === chunkIdx) j++;

      const pChunk = seg.portableChunk(colId, chunkIdx);
      if (isPromise(pChunk)) {
        pChunk.catch(() => undefined);
        return null;
      }
      if (pChunk.kind === "stored") {
        // A memtable that published after sizing/retention must read through the retained recipe
        // or bounded memory scan path (`genericProgram`).
        return null;
      }
      if (!borrowed) {
        borrowed = true;
        borrowedMemSegs.push(seg);
      }
      const src = pChunk.vector;
      if (target === null) {
        const srcFlat =
          src.form === "flat" ? src : src.form === "constant" ? src.value : src.dictionary;
        const safeInt64 = srcFlat.data.layout === "int64" && srcFlat.data.values.repr === "safe";
        target = allocSmallFlat(type, count, safeInt64, isVarlen ? 64 : 0);
        if (isVarlen && target.data.layout === "varlen") {
          varlenState = { bytes: target.data.bytes, used: 0 };
        }
      }
      for (let k = i; k < j; k++) {
        const srcRow = (positions[k] ?? 0) - pChunk.firstRow;
        if (!copyScalarSlot(src, srcRow, target, k, varlenState)) return null;
      }
      i = j;
    }
    if (target === null) return null;
    clearValidityIfAllValid(target, count);
    out[c] = target;
  }
  return out;
}

function fetchFromMultipleSegments(
  table: TableSnapshot,
  fetchColumnIds: readonly number[],
  fetchTypes: readonly PhysicalType[],
  locators: Float64Array,
  runtime: QueryRuntime,
  scratchGrant: Grant,
  directories: ReturnType<typeof directoryCacheFor>,
  metadata: MetadataReader,
  openReaders: ChunkPages[],
  openedRoots: Array<Held<GroupRoot>>,
  borrowedMemSegs: MemorySegment[],
): MaybePromise<FlatVector[] | null> {
  // Fetch each segment's subset and combine into output vectors preserving locator order.
  const count = locators.length;
  const colCount = fetchColumnIds.length;
  const bySeg = new Map<number, { positions: number[]; dstIndices: number[] }>();
  for (let i = 0; i < count; i++) {
    const loc = locators[i] ?? 0;
    const segIdx = locatorSegment(loc);
    let bucket = bySeg.get(segIdx);
    if (bucket === undefined) {
      bucket = { positions: [], dstIndices: [] };
      bySeg.set(segIdx, bucket);
    }
    bucket.positions.push(locatorPosition(loc));
    bucket.dstIndices.push(i);
  }

  const entries = [...bySeg.entries()];
  const segResults: Array<{ dstIndices: number[]; vectors: FlatVector[] }> = [];

  const combineResults = (): FlatVector[] | null => {
    const combined = new Array<FlatVector>(colCount);
    for (let c = 0; c < colCount; c++) {
      const type = at(fetchTypes, c);
      const isVarlen = isVarlenType(type);
      let allSafe = type.kind === "int64" || type.kind === "time" || type.kind === "timestamp";
      if (allSafe) {
        for (const r of segResults) {
          const d = at(r.vectors, c).data;
          if (d.layout !== "int64" || d.values.repr !== "safe") {
            allSafe = false;
            break;
          }
        }
      }
      if (isVarlen) {
        const srcForDst = new Array<{ vec: FlatVector; row: number }>(count);
        let totalBytes = 0;
        for (const r of segResults) {
          const vec = at(r.vectors, c);
          if (vec.data.layout === "varlen") totalBytes += vec.data.bytes.byteLength;
          for (let k = 0; k < r.dstIndices.length; k++) {
            srcForDst[r.dstIndices[k] ?? 0] = { vec, row: k };
          }
        }
        if (totalBytes > FAST_MAX_VARLEN_BYTES) return null;
        const dst = allocSmallFlat(type, count, false, totalBytes);
        const varlenState = { bytes: (dst.data as { bytes: Uint8Array }).bytes, used: 0 };
        for (let i = 0; i < count; i++) {
          const entry = at(srcForDst, i);
          if (!copyScalarSlot(entry.vec, entry.row, dst, i, varlenState)) return null;
        }
        clearValidityIfAllValid(dst, count);
        combined[c] = dst;
      } else {
        const dst = allocSmallFlat(type, count, allSafe, 0);
        for (const r of segResults) {
          const vec = at(r.vectors, c);
          for (let k = 0; k < r.dstIndices.length; k++) {
            if (!copyScalarSlot(vec, k, dst, r.dstIndices[k] ?? 0)) return null;
          }
        }
        clearValidityIfAllValid(dst, count);
        combined[c] = dst;
      }
    }
    return combined;
  };

  const stepEntry = (idx: number): MaybePromise<FlatVector[] | null> => {
    for (let e = idx; e < entries.length; e++) {
      const [segIdx, bucket] = at(entries, e);
      const seg = table.segmentAt ? table.segmentAt(segIdx) : table.segments[segIdx];
      if (seg === undefined) return null;
      const n = bucket.positions.length;
      const order = Array.from({ length: n }, (_, k) => k).sort(
        (a, b) => (bucket.positions[a] ?? 0) - (bucket.positions[b] ?? 0),
      );
      const posArr = new Uint32Array(n);
      const dstArr = new Array<number>(n);
      for (let k = 0; k < n; k++) {
        const oi = order[k] ?? 0;
        const p = bucket.positions[oi] ?? 0;
        if (p >= seg.rowCount) return null;
        posArr[k] = p;
        dstArr[k] = bucket.dstIndices[oi] ?? 0;
      }
      const vectors = fetchFromOneSegment(
        seg,
        fetchColumnIds,
        fetchTypes,
        posArr,
        runtime,
        scratchGrant,
        directories,
        metadata,
        openReaders,
        openedRoots,
        borrowedMemSegs,
      );
      if (isPromise(vectors)) {
        return vectors.then((resolved) => {
          if (resolved === null) return null;
          segResults.push({ dstIndices: dstArr, vectors: resolved });
          return stepEntry(e + 1);
        });
      }
      if (vectors === null) return null;
      segResults.push({ dstIndices: dstArr, vectors });
    }
    return combineResults();
  };

  return stepEntry(0);
}
