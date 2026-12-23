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
import type { BlobRef, ByteBudget, SpaceReader } from "../access/space.js";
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
import { bindParameter } from "./parameters.js";
import { ExecutionError, ParameterBindError, QueryCancelledError } from "./errors.js";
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
/** Index entries a longer count reads at a time: their 16 KiB are in `FAST_SCRATCH_BASE_BYTES`. */
const COUNT_STEP_ROWS = 2048;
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

interface FastCountSpec {
  readonly kind: "count";
  readonly leaf: IndexLeaf;
  readonly preEncoded: PreEncodedLeaf;
  readonly innerProject: ProjectRel | null;
  readonly agg: AggRel;
  readonly outerProject: ProjectRel | null;
  /** Output column index (always 0). */
  readonly outputType: PhysicalType;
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
  /** Maps each final output column c -> index into `fetchColumnIds`. */
  readonly outputMap: readonly number[];
  readonly hasDuplicateOutputs: boolean;
  readonly hasVarlen: boolean;
  readonly sortKeys: readonly FastSortKey[];
  readonly limitBound: Bound | null;
  readonly offsetBound: Bound | null;
}

export type FastPointSpec = FastCountSpec | FastRowsSpec;

function isSimpleKeyExpr(expr: ScalarExpr): boolean {
  return expr.op === "literal" || expr.op === "param";
}

function isSupportedLeaf(rel: Rel): rel is IndexLeaf {
  if (rel.op === "keyLookup") {
    if (rel.arrayKeys !== undefined) return false;
    if (rel.emitLocator === true) return false;
    if (rel.keys.length === 0 || rel.keys.length > FAST_MAX_KEYS) return false;
    return rel.keys.every((tuple) => tuple.length > 0 && tuple.every(isSimpleKeyExpr));
  }
  if (rel.op === "indexRange") {
    if (rel.emitLocator) return false;
    // Unbounded full-index scans belong to the key-order / generic path.
    if (rel.lower === null && rel.upper === null) return false;
    if (rel.lower !== null && !rel.lower.keys.every(isSimpleKeyExpr)) return false;
    if (rel.upper !== null && !rel.upper.keys.every(isSimpleKeyExpr)) return false;
    return true;
  }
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

function isSupportedFetchType(type: PhysicalType): boolean {
  return FAST_SORT_KINDS.has(type.kind) || type.kind === "enum" || type.kind === "uuid";
}

function isSupportedSortType(type: PhysicalType): boolean {
  return FAST_SORT_KINDS.has(type.kind);
}

function isPureColumnProject(rel: ProjectRel): number[] | null {
  const map: number[] = [];
  for (const expr of rel.exprs) {
    if (expr.op !== "column") return null;
    map.push(expr.index);
  }
  return map;
}

/** Analyzes `plan` once during `compilePlan`. Returns null if not eligible for the fast path. */
export function compileFastPoint(plan: PhysicalPlan): FastPointSpec | null {
  if (
    plan.root.op === "modify" ||
    plan.initPlans.length > 0 ||
    plan.volatile ||
    plan.clockSlot !== null ||
    (plan.ftsParameters !== undefined && plan.ftsParameters.length > 0)
  ) {
    return null;
  }

  // Variant 1: SELECT COUNT(*) FROM t WHERE <index lookup/range>
  {
    let cur: Rel = plan.root;
    let outerProject: ProjectRel | null = null;
    if (cur.op === "project") {
      if (cur.exprs.length === 1 && cur.exprs[0]?.op === "column" && cur.exprs[0].index === 0) {
        outerProject = cur;
        cur = cur.input;
      }
    }
    if (
      cur.op === "aggregate" &&
      cur.groupBy.length === 0 &&
      cur.groupingSets === null &&
      cur.aggregates.length === 1 &&
      (cur.aggregates[0]?.fn === "count_star" || cur.aggregates[0]?.fn === "count") &&
      cur.aggregates[0].args.length === 0 &&
      !cur.aggregates[0].distinct &&
      cur.aggregates[0].filter === null &&
      plan.columns.length === 1 &&
      plan.columns[0]?.type.kind === "int64"
    ) {
      const agg = cur;
      let inner: Rel = agg.input;
      let innerProject: ProjectRel | null = null;
      if (inner.op === "project") {
        if (isPureColumnProject(inner) === null) return null;
        innerProject = inner;
        inner = inner.input;
      }
      if (isSupportedLeaf(inner)) {
        return {
          kind: "count",
          leaf: inner,
          preEncoded: preEncodeLeaf(inner),
          innerProject,
          agg,
          outerProject,
          outputType: plan.columns[0].type,
        };
      }
    }
  }

  // Variant 2: [outerProject] -> [sort | limit] -> [innerProject] -> keyLookup | indexRange
  let cur: Rel = plan.root;
  let outerProject: ProjectRel | null = null;
  let outerMap: number[] | null = null;
  if (cur.op === "project") {
    const map = isPureColumnProject(cur);
    if (map === null) return null;
    outerProject = cur;
    outerMap = map;
    cur = cur.input;
  }

  let sort: SortRel | null = null;
  let limit: LimitRel | null = null;
  if (cur.op === "sort") {
    if (cur.withTies) return null;
    sort = cur;
    cur = cur.input;
  } else if (cur.op === "limit") {
    limit = cur;
    cur = cur.input;
  }

  let innerProject: ProjectRel | null = null;
  let innerMap: number[] | null = null;
  if (cur.op === "project") {
    const map = isPureColumnProject(cur);
    if (map === null) return null;
    innerProject = cur;
    innerMap = map;
    cur = cur.input;
  } else if (outerProject !== null && sort === null && limit === null) {
    // Only one project directly over leaf: treat it as innerProject.
    innerProject = outerProject;
    innerMap = outerMap;
    outerProject = null;
    outerMap = null;
  }

  if (!isSupportedLeaf(cur)) return null;
  const leaf = cur;

  // Map an index from the layer just below `outerProject` (or output) down to `leaf.columns`.
  const preOuterCount =
    sort !== null
      ? sort.output.length
      : limit !== null
        ? limit.output.length
        : innerProject !== null
          ? innerProject.output.length
          : leaf.output.length;

  const toLeafPos = (idx: number): number => {
    const afterInner = innerMap !== null ? innerMap[idx] : idx;
    return afterInner ?? -1;
  };

  // Validate sort keys
  const rawSortKeys: Array<{
    leafPos: number;
    type: PhysicalType;
    direction: "asc" | "desc";
    nulls: "first" | "last";
  }> = [];
  if (sort !== null) {
    for (const key of sort.keys) {
      if (key.expr.op !== "column") return null;
      if (!isByteCollation(key.collation)) return null;
      const lp = toLeafPos(key.expr.index);
      const outCol = leaf.output[lp];
      if (lp < 0 || outCol === undefined || !isSupportedSortType(outCol.type)) return null;
      rawSortKeys.push({
        leafPos: lp,
        type: outCol.type,
        direction: key.direction,
        nulls: key.nulls,
      });
    }
  }

  // Final output mapping to leaf positions
  const finalLeafPositions: number[] = [];
  if (outerMap !== null) {
    for (const idx of outerMap) {
      const lp = toLeafPos(idx);
      if (lp < 0 || leaf.output[lp] === undefined) return null;
      finalLeafPositions.push(lp);
    }
  } else {
    for (let i = 0; i < preOuterCount; i++) {
      const lp = toLeafPos(i);
      if (lp < 0 || leaf.output[lp] === undefined) return null;
      finalLeafPositions.push(lp);
    }
  }
  if (finalLeafPositions.length !== plan.columns.length) return null;

  // Deduplicate fetched columns so we never read the same column twice, and skip unused columns.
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

  const outputMap: number[] = [];
  const seenOutputs = new Set<number>();
  let hasDuplicateOutputs = false;
  for (const lp of finalLeafPositions) {
    const f = addFetch(lp);
    if (f < 0) return null;
    if (seenOutputs.has(f)) hasDuplicateOutputs = true;
    else seenOutputs.add(f);
    outputMap.push(f);
  }
  const sortKeys: FastSortKey[] = [];
  for (const sk of rawSortKeys) {
    const f = addFetch(sk.leafPos);
    if (f < 0) return null;
    const colId = leaf.columns[sk.leafPos];
    if (colId === undefined) return null;
    sortKeys.push({
      fetchIndex: f,
      type: sk.type,
      direction: sk.direction,
      nulls: sk.nulls,
      columnId: colId,
    });
  }

  const hasVarlen = fetchTypes.some(
    (t) => t.kind === "text" || t.kind === "bytes" || t.kind === "enum",
  );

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
    outputMap,
    hasDuplicateOutputs,
    hasVarlen,
    sortKeys,
    limitBound: sort !== null ? sort.limit : limit !== null ? limit.limit : null,
    offsetBound: sort !== null ? sort.offset : limit !== null ? limit.offset : null,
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

const DENY_ALL: ByteBudget = { allocate: () => false, free: () => undefined };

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
  spec: FastPointSpec,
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

function emitFastCount(
  runtime: QueryRuntime,
  sink: Operator,
  plan: PhysicalPlan,
  spec: FastCountSpec,
  count: number,
  recordProfiles: boolean,
  resultGrant: Grant | null,
  onTransfer: () => void,
  onCommit: () => void,
): EmitOutcome {
  const countVec = allocSmallFlat(spec.outputType, 1, true, 0);
  (countVec.data as { values: { values: Float64Array } }).values.values[0] = count;
  countVec.validity = null;
  const finishProfile = () => {
    if (recordProfiles) {
      const lb = count > 0 ? 1 : 0;
      recordProfile(runtime, spec.leaf, count, lb);
      recordProfile(runtime, spec.innerProject, count, lb);
      recordProfile(runtime, spec.agg, 1);
      recordProfile(runtime, spec.outerProject, 1);
    }
    runtime.pipeline();
  };
  const emitted = installResultAndEmit(
    runtime,
    sink,
    plan,
    [countVec],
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

function emitFastEmpty(
  runtime: QueryRuntime,
  sink: Operator,
  plan: PhysicalPlan,
  spec: FastPointSpec,
  resultGrant: Grant | null,
  onTransfer: () => void,
  onCommit: () => void,
): EmitOutcome {
  if (spec.kind === "count")
    return emitFastCount(runtime, sink, plan, spec, 0, true, resultGrant, onTransfer, onCommit);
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
): FlatVector[] | null {
  if (plan.parameters.length === 0) return [];
  const slots = new Array<FlatVector>(plan.parameters.length);
  for (let i = 0; i < plan.parameters.length; i++) {
    const type = plan.parameters[i];
    if (type === undefined) return null;
    try {
      slots[i] = bindParameter(type, runtime.request.parameters[i] ?? null, i, grant);
    } catch (error) {
      if (error instanceof ParameterBindError) throw error;
      if (error instanceof MemoryAdmissionError) return null;
      throw error;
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

function resolveAccess(
  spec: FastPointSpec,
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
    if (encodedKeys.length === 0) {
      return {
        empty: true,
        isProbe: true,
        probeKeys: encodedKeys,
        lowerKey: null,
        upperKey: null,
        orderSatisfied: false,
        plans: [],
        maxPlanMin: 0,
      };
    }
    if (index.planProbe !== undefined) {
      const plans = new Array<IndexRangePlan>(encodedKeys.length);
      let maxPlanMin = 0;
      for (let i = 0; i < encodedKeys.length; i++) {
        const p = index.planProbe(at(encodedKeys, i));
        plans[i] = p;
        if (p.minimumBytes > maxPlanMin) maxPlanMin = p.minimumBytes;
      }
      return {
        empty: false,
        isProbe: true,
        probeKeys: encodedKeys,
        lowerKey: null,
        upperKey: null,
        orderSatisfied: false,
        plans,
        maxPlanMin,
      };
    }
    return {
      empty: false,
      isProbe: true,
      probeKeys: encodedKeys,
      lowerKey: null,
      upperKey: null,
      orderSatisfied: false,
      plans: null,
      maxPlanMin: 0,
    };
  }

  // indexRange
  let lowerKey: Uint8Array | null = null;
  let upperKey: Uint8Array | null = null;
  if (spec.preEncoded !== null && spec.preEncoded.kind === "range") {
    if (spec.preEncoded.empty) {
      return {
        empty: true,
        isProbe: false,
        probeKeys: null,
        lowerKey: null,
        upperKey: null,
        orderSatisfied: false,
        plans: [],
        maxPlanMin: 0,
      };
    }
    lowerKey = spec.preEncoded.lower;
    upperKey = spec.preEncoded.upper;
  } else {
    if (leaf.lower !== null) {
      const kb = new KeyBatch(grant, Infinity, 256);
      keyBatches.push(kb);
      const enc = encodeTupleInto(leaf.lower.keys, slots, kb);
      if (enc === "overflow") return null;
      if (enc === null) {
        return {
          empty: true,
          isProbe: false,
          probeKeys: null,
          lowerKey: null,
          upperKey: null,
          orderSatisfied: false,
          plans: [],
          maxPlanMin: 0,
        };
      }
      lowerKey = Uint8Array.from(enc);
    }
    if (leaf.upper !== null) {
      const kb = new KeyBatch(grant, Infinity, 256);
      keyBatches.push(kb);
      const enc = encodeTupleInto(leaf.upper.keys, slots, kb);
      if (enc === "overflow") return null;
      if (enc === null) {
        return {
          empty: true,
          isProbe: false,
          probeKeys: null,
          lowerKey: null,
          upperKey: null,
          orderSatisfied: false,
          plans: [],
          maxPlanMin: 0,
        };
      }
      upperKey = Uint8Array.from(enc);
    }
  }

  if (isExactFullRangeEq(leaf, indexWidth, lowerKey, upperKey) && lowerKey !== null) {
    const keys = [lowerKey];
    if (index.planProbe !== undefined) {
      const p = index.planProbe(lowerKey);
      return {
        empty: false,
        isProbe: true,
        probeKeys: keys,
        lowerKey,
        upperKey,
        orderSatisfied: false,
        plans: [p],
        maxPlanMin: p.minimumBytes,
      };
    }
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
      holdings: () => runtime.waitingHoldings(),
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
    runtime.hasPendingInitPlans ||
    !(sink instanceof ResultSink) ||
    runtime.request.parameters.length !== plan.placeholderCount ||
    hasUnsupportedFastParams(runtime.request.parameters)
  ) {
    return false;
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

function tryFastCount(
  plan: PhysicalPlan,
  spec: FastCountSpec,
  runtime: QueryRuntime,
  sink: Operator,
  index: ReturnType<QueryRuntime["view"]["index"]>,
  indexWidth: number,
  fallback: () => MaybePromise<void>,
): MaybePromise<void> | false {
  const windowBytes = runtime.request.resultWindowBytes ?? 4 * 1024 * 1024;
  let preRangePlan: IndexRangePlan | null = null;
  let scratchBytes = plan.parameters.length === 0 ? 4096 : FAST_SCRATCH_BASE_BYTES;
  const { leaf, preEncoded } = spec;
  if (leaf.op === "indexRange" && preEncoded?.kind === "range" && !preEncoded.empty) {
    const { lower, upper } = preEncoded;
    const planned = planFastRange(spec, leaf, index, lower, upper);
    if (planned !== null) preRangePlan = planned.plan;
    else if (!isExactFullRangeEq(leaf, indexWidth, lower, upper)) return false;
  }
  if (leaf.op === "indexRange" && index.planRange !== undefined) {
    // A cursor's room does not depend on bounds that are still parameters.
    const cursor = preRangePlan?.minimumBytes ?? cursorMinimum(runtime, leaf);
    scratchBytes = Math.max(FAST_SCRATCH_BASE_BYTES, cursor + FAST_SCRATCH_BASE_BYTES / 2);
  }
  const resultBytes = Math.min(windowBytes, 4096);
  if (scratchBytes + resultBytes > runtime.sizingBytes) return false;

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
    const transfer = { transferred: false, committed: false };
    const onTransfer = () => {
      transfer.transferred = true;
    };
    const onCommit = () => {
      transfer.committed = true;
    };
    const bail = (): MaybePromise<void> => {
      if (!transfer.transferred) grants.result?.close();
      return transfer.committed ? undefined : fallback();
    };
    let outcome: EmitOutcome;
    try {
      outcome = executeFastCountBody(
        plan,
        spec,
        runtime,
        sink,
        index,
        indexWidth,
        grants.scratch,
        grants.result,
        onTransfer,
        onCommit,
        transfer,
        preRangePlan,
        bail,
      );
    } catch (error) {
      if (!transfer.transferred) grants.result?.close();
      throw error;
    }
    if (outcome === "ok") return;
    if (outcome instanceof Promise) return outcome;
    return bail();
  };

  return isPromise(reserved) ? reserved.then(runAfterReserve) : runAfterReserve();
}

/** The entries `cursor` has left, `counted` before them included. */
async function countOn(cursor: IndexCursor, counted: number, signal: AbortSignal): Promise<number> {
  const entries = new Float64Array(COUNT_STEP_ROWS);
  for (;;) {
    const pause = pauseIfDue({ signal });
    if (pause !== undefined) await pause;
    const next = cursor.next(entries);
    const read = isPromise(next) ? await next : next;
    signal.throwIfAborted();
    if (read === 0) return counted;
    counted += read;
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
  /** Ends a count that went on in later tasks and could not finish. */
  bail: () => MaybePromise<void>,
): EmitOutcome {
  const emit = (count: number) => {
    noteCounted(count, true);
    return emitFastCount(runtime, sink, plan, spec, count, true, resultGrant, onTransfer, onCommit);
  };
  if (
    plan.parameters.length === 0 &&
    spec.preEncoded !== null &&
    spec.preEncoded.kind === "probe" &&
    spec.leaf.op === "keyLookup"
  ) {
    try {
      const locatorCount = probeKeysSync(index, spec.preEncoded.keys);
      return locatorCount < 0 ? "bail" : emit(locatorCount);
    } finally {
      if (scratchGrant.allocated > 0) scratchGrant.free(scratchGrant.allocated);
      scratchGrant.close();
    }
  }

  let keyBatch: KeyBatch | null = null;
  let auxKeyBatch: KeyBatch | null = null;
  let activeCursor: { close(): void } | null = null;
  const { signal } = runtime;
  /** Set when the count goes on after this call, which then releases what it uses. */
  let held = false;
  const release = () => {
    activeCursor?.close();
    auxKeyBatch?.close();
    keyBatch?.close();
    if (scratchGrant.allocated > 0) scratchGrant.free(scratchGrant.allocated);
    scratchGrant.close();
  };
  const finishCount = async (cursor: IndexCursor, first: MaybePromise<number>) => {
    let outcome: EmitOutcome;
    try {
      try {
        const read = await first;
        outcome = emit(read === 0 ? 0 : await countOn(cursor, read, signal));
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
    const leaf = spec.leaf;
    let locatorCount = 0;
    if (leaf.op === "keyLookup") {
      let encodedKeys: readonly Uint8Array[];
      if (spec.preEncoded !== null && spec.preEncoded.kind === "probe") {
        encodedKeys = spec.preEncoded.keys;
      } else {
        keyBatch = new KeyBatch(scratchGrant, Infinity, 256);
        const built = encodeDedupKeys(leaf.keys, slots, keyBatch);
        if (built === null) return "bail";
        encodedKeys = built;
      }
      locatorCount = probeKeysSync(index, encodedKeys);
      if (locatorCount < 0) return "bail";
    } else {
      let lowerKey: Uint8Array | null = null;
      let upperKey: Uint8Array | null = null;
      if (spec.preEncoded !== null && spec.preEncoded.kind === "range") {
        if (spec.preEncoded.empty)
          return emitFastEmpty(runtime, sink, plan, spec, resultGrant, onTransfer, onCommit);
        lowerKey = spec.preEncoded.lower;
        upperKey = spec.preEncoded.upper;
      } else {
        keyBatch = new KeyBatch(scratchGrant, Infinity, 256);
        if (leaf.lower !== null) {
          const enc = encodeTupleInto(leaf.lower.keys, slots, keyBatch);
          if (enc === "overflow") return "bail";
          if (enc === null)
            return emitFastEmpty(runtime, sink, plan, spec, resultGrant, onTransfer, onCommit);
          lowerKey = Uint8Array.from(enc);
        }
        if (leaf.upper !== null) {
          auxKeyBatch = new KeyBatch(scratchGrant, Infinity, 256);
          const enc = encodeTupleInto(leaf.upper.keys, slots, auxKeyBatch);
          if (enc === "overflow") return "bail";
          if (enc === null)
            return emitFastEmpty(runtime, sink, plan, spec, resultGrant, onTransfer, onCommit);
          upperKey = enc;
        }
      }
      let probed = -1;
      if (isExactFullRangeEq(leaf, indexWidth, lowerKey, upperKey) && lowerKey !== null)
        probed = probeKeysSync(index, [lowerKey]);
      if (probed >= 0) locatorCount = probed;
      else {
        const rangePlan =
          preRangePlan ?? planFastRange(spec, leaf, index, lowerKey, upperKey)?.plan ?? null;
        if (rangePlan === null) return "bail";
        if (scratchGrant.held - scratchGrant.allocated < rangePlan.minimumBytes) return "bail";
        const cursor = rangePlan.open({ budget: scratchGrant, signal: runtime.signal });
        activeCursor = cursor;
        const first = cursor.next(new Float64Array(FAST_MAX_ROWS + 1));
        if (first !== 0) {
          held = true;
          return finishCount(cursor, first);
        }
        cursor.close();
        activeCursor = null;
      }
    }
    return emit(locatorCount);
  } catch (error) {
    if (state.committed || isFatalFastError(error, runtime.signal)) throw error;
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
    const sizingOrderSatisfied = access.orderSatisfied;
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

          const scratchBytes = Math.max(FAST_SCRATCH_BASE_BYTES, sizingMaxPlanMin + 65536);
          if (scratchBytes + resultBytes > runtime.sizingBytes) {
            return sizedAsync ? fallback() : false;
          }

          // Phase 4: Opportunistically retain a single-chunk resident memtable before reservation
          // (only when sizing covered the full leaf output and fast-point is ready to reserve).
          const afterRetain = (
            retained: boolean,
            retainAsync: boolean,
          ): MaybePromise<void> | false => {
            const allAsync = sizedAsync || retainAsync;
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
            void allAsync;
            return reserveWithTable(table);
          };

          if (sizingCoversFullLeaf && sizingCount > 0 && isOneChunk(sizingLocators, sizingCount)) {
            const firstLoc = sizingLocators[0] ?? -1;
            const ret = runtime.retainSourceRow(spec.leaf.tableId, firstLoc);
            return isPromise(ret)
              ? ret.then((r) => afterRetain(r, true) as MaybePromise<void>)
              : afterRetain(ret, false);
          }
          return afterRetain(false, false);
        };

        if (table === null || sizingCount === 0) {
          return afterGroupSizing(true, false);
        }
        const sized = sizeFetchedSegments(spec, runtime, table, sizingLocators, sizingCount, false);
        return isPromise(sized)
          ? sized.then((ok) => afterGroupSizing(ok, true) as MaybePromise<void>)
          : afterGroupSizing(sized, false);
      };

      if (sizingCount === 0) {
        return afterTable(null, false);
      }
      const tableMaybe = runtime.sourceView().table(spec.leaf.tableId, { budget: DENY_ALL });
      return isPromise(tableMaybe)
        ? tableMaybe.then((t) => afterTable(t, true) as MaybePromise<void>)
        : afterTable(tableMaybe, false);
    };

    const maxPull =
      access.orderSatisfied && limitVal !== null
        ? Math.min(limitVal, FAST_MAX_ROWS)
        : FAST_MAX_ROWS + 1;
    const skipCount = access.orderSatisfied && offsetVal > 0 ? offsetVal : 0;

    let sizingResult: MaybePromise<CursorCollectResult>;
    try {
      if (access.plans !== null && sizingGrant !== null) {
        sizingResult = collectCursors(
          access.plans,
          sizingGrant,
          runtime.signal,
          skipCount,
          maxPull,
          access.isProbe,
        );
      } else if (access.probeKeys !== null) {
        const buf = new Float64Array(FAST_MAX_ROWS + 1);
        const count = probeKeysSync(index, access.probeKeys, buf);
        sizingResult = count < 0 ? { kind: "bail" } : { kind: "ok", locators: buf, count };
      } else {
        closeSizingGrant();
        return wentAsync ? fallback() : false;
      }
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
    if (spec.preEncoded !== null && plan.parameters.length === 0) {
      const l = evalBound(spec.limitBound, [], false);
      const o = evalBound(spec.offsetBound, [], true);
      if (l === "bail" || o === "bail") return false;
      const limitVal = l;
      const offsetVal = o ?? 0;
      if (limitVal === 0) return runEmpty();
      const access = resolveAccess(spec, index, indexWidth, [], DENY_ALL as unknown as Grant, []);
      if (access === null) return false;
      if (access.empty) return runEmpty();
      if (access.orderSatisfied && limitVal !== null && limitVal > FAST_MAX_ROWS) return false;
      if (access.plans !== null) {
        const needBytes = Math.max(4096, access.maxPlanMin);
        if (needBytes > runtime.sizingBytes) return false;
        const grantMaybe = admitSizingGrant(runtime, LOOKUP_SIZING_LABEL, needBytes);
        if (isPromise(grantMaybe)) {
          return grantMaybe.then((g) => {
            if (g === null) return fallback();
            sizingGrant = g;
            const r = runSizingWithAccess(access, limitVal, offsetVal, true);
            return r === false ? fallback() : r;
          });
        }
        if (grantMaybe === null) return false;
        sizingGrant = grantMaybe;
      }
      return runSizingWithAccess(access, limitVal, offsetVal, false);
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
      if (grant === null) return wentAsync ? fallback() : false;
      sizingGrant = grant;
      try {
        const slots = bindFastParams(plan, runtime, sizingGrant);
        if (slots === null) {
          closeSizingGrant();
          return wentAsync ? fallback() : false;
        }
        const l = evalBound(spec.limitBound, slots, false);
        const o = evalBound(spec.offsetBound, slots, true);
        if (l === "bail" || o === "bail") {
          closeSizingGrant();
          return wentAsync ? fallback() : false;
        }
        const limitVal = l;
        const offsetVal = o ?? 0;
        if (limitVal === 0) {
          closeSizingGrant();
          const empty = runEmpty();
          return empty === false ? (wentAsync ? fallback() : false) : empty;
        }
        const access = resolveAccess(spec, index, indexWidth, slots, sizingGrant, sizingKeyBatches);
        if (access === null) {
          closeSizingGrant();
          return wentAsync ? fallback() : false;
        }
        if (access.empty) {
          closeSizingGrant();
          const empty = runEmpty();
          return empty === false ? (wentAsync ? fallback() : false) : empty;
        }
        if (access.orderSatisfied && limitVal !== null && limitVal > FAST_MAX_ROWS) {
          closeSizingGrant();
          return wentAsync ? fallback() : false;
        }
        return runSizingWithAccess(access, limitVal, offsetVal, wentAsync);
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
  const transfer = { transferred: false, committed: false };
  const onTransfer = () => {
    transfer.transferred = true;
  };
  const onCommit = () => {
    transfer.committed = true;
  };

  const cleanup = () => {
    for (let i = openReaders.length - 1; i >= 0; i--) openReaders[i]?.close();
    openReaders.length = 0;
    for (let i = openedRoots.length - 1; i >= 0; i--) openedRoots[i]?.release();
    openedRoots.length = 0;
    if (!retained) {
      for (let i = borrowedMemSegs.length - 1; i >= 0; i--) {
        const seg = borrowedMemSegs[i];
        if (seg !== undefined) endMemoryBorrow(seg);
      }
    }
    borrowedMemSegs.length = 0;
    for (let i = keyBatches.length - 1; i >= 0; i--) keyBatches[i]?.close();
    keyBatches.length = 0;
    if (scratchGrant.allocated > 0) scratchGrant.free(scratchGrant.allocated);
    scratchGrant.close();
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
        activeStart = Math.min(locatorCount, offsetVal);
        activeEnd =
          limitVal === null ? locatorCount : Math.min(locatorCount, activeStart + limitVal);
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
              const sortKeys = spec.sortKeys;
              idx.sort((a, b) => {
                for (const sk of sortKeys) {
                  const cmp = compareRowSlots(at(fetchedVectors, sk.fetchIndex), a, b, sk);
                  if (cmp !== 0) return cmp;
                }
                return a - b;
              });
            }
            const start = Math.min(fetchCount, offsetVal);
            const end = limitVal === null ? fetchCount : Math.min(fetchCount, start + limitVal);
            finalCount = end - start;
            if (finalCount === 0) {
              return finishEmit(
                emitFastEmpty(runtime, sink, plan, spec, resultGrant, onTransfer, onCommit),
              );
            }
            const sliced = start === 0 && end === fetchCount ? idx : idx.subarray(start, end);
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

          const outCols = new Array<FlatVector>(spec.outputMap.length);
          for (let c = 0; c < spec.outputMap.length; c++) {
            outCols[c] = at(fetchedVectors, at(spec.outputMap, c));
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
        const res = fetchFromOneSegment(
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
        );
        if (isPromise(res)) {
          return res.then(
            (vecs) => emitFetched(vecs, origSnap),
            (error: unknown) => {
              cleanup();
              if (isFatalFastError(error, runtime.signal)) throw error;
              return fallback();
            },
          );
        }
        return emitFetched(res, origSnap);
      }
      const res = fetchFromMultipleSegments(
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
      );
      if (isPromise(res)) {
        return res.then(
          (vecs) => emitFetched(vecs, null),
          (error: unknown) => {
            cleanup();
            if (isFatalFastError(error, runtime.signal)) throw error;
            return fallback();
          },
        );
      }
      return emitFetched(res, null);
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
    const access = resolveAccess(spec, index, indexWidth, slots, scratchGrant, keyBatches);
    if (access === null) {
      cleanup();
      return fallback();
    }
    if (access.empty) {
      return finishWithLocators(EMPTY_LOCATORS, 0, false);
    }
    execOrderSatisfied = access.orderSatisfied;
    const maxPull =
      access.orderSatisfied && limitVal !== null
        ? Math.min(limitVal, FAST_MAX_ROWS)
        : FAST_MAX_ROWS + 1;
    const skipCount = access.orderSatisfied && offsetVal > 0 ? offsetVal : 0;

    if (access.plans !== null) {
      execCollect = collectCursors(
        access.plans,
        scratchGrant,
        runtime.signal,
        skipCount,
        maxPull,
        access.isProbe,
      );
    } else if (access.probeKeys !== null) {
      const buf = new Float64Array(FAST_MAX_ROWS + 1);
      const count = probeKeysSync(index, access.probeKeys, buf);
      execCollect = count < 0 ? { kind: "bail" } : { kind: "ok", locators: buf, count };
    } else {
      cleanup();
      return fallback();
    }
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
    const isVarlen = type.kind === "text" || type.kind === "bytes" || type.kind === "enum";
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
    const isVarlen = type.kind === "text" || type.kind === "bytes" || type.kind === "enum";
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
      const isVarlen = type.kind === "text" || type.kind === "bytes" || type.kind === "enum";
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
