/**
 * Synchronous fast path for warm OLTP point reads, small key sets, selective index ranges
 * (including index-order LIMIT elision), and keyed `COUNT(*)` existence checks.
 *
 * Everything here is strictly synchronous: if any index block, group root, chunk directory,
 * column page, dictionary, or memory admission would wait or exceed the small-result envelope,
 * all temporary state is closed and `tryFastPoint` returns `false` so `genericProgram` runs
 * unchanged with zero side effects.
 */
import type { IndexRangePlan, KeyRange, MaybePromise, ProbeOutput } from "../access/key-index.js";
import type { GroupSegment, Segment } from "../access/snapshot.js";
import { MEMORY_CHUNK_ROWS } from "../access/snapshot.js";
import type { Bound, PhysicalPlan, Rel, ScalarExpr } from "../ir/ir.js";
import { encodeKeyBatch, KeyBatch, type KeyColumn } from "../keys/key-encoding.js";
import type { ByteCharge } from "../vector/varlen.js";
import { MemoryAdmissionError, type Grant } from "../memory/governor.js";
import { directoryCacheFor } from "../page/directory-cache.js";
import { compareBytes } from "../vector/varlen.js";
import { locatorPosition, locatorSegment } from "../vector/locator.js";
import { isValid, setValid } from "../vector/validity.js";
import { allocateFlat, type FlatVector, type Vector } from "../vector/vector.js";
import type { PhysicalType } from "../types.js";
import { isPromise, type Operator } from "./pipeline.js";
import type { QueryRuntime } from "./run.js";
import { bindParameter } from "./parameters.js";
import { ExecutionError, ParameterBindError } from "./errors.js";
import { bigAt } from "./kernels/numeric.js";
import { isValidSlot } from "./kernels/vectors.js";
import { isByteCollation } from "./sort-keys.js";
import { columnStoreFixedBytes } from "./column-store.js";
import { ResultSink, resultFrameMetadataBytes } from "./result-sink.js";
import type { ChunkPages } from "./scan.js";

type IndexLeaf = Extract<Rel, { op: "keyLookup" | "indexRange" }>;
type SortRel = Extract<Rel, { op: "sort" }>;
type LimitRel = Extract<Rel, { op: "limit" }>;
type ProjectRel = Extract<Rel, { op: "project" }>;
type AggRel = Extract<Rel, { op: "aggregate" }>;

const FAST_MAX_ROWS = 64;
const FAST_MAX_KEYS = 16;
const FAST_MAX_VARLEN_BYTES = 32 * 1024;
const FAST_SCRATCH_BASE_BYTES = 128 * 1024;

// Reusable synchronous-only scratch (never held across any await or returned to caller).
const SCRATCH_PROBES = new Int32Array(FAST_MAX_ROWS + 1);
const SCRATCH_LOCATORS = new Float64Array(FAST_MAX_ROWS + 1);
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

function preEncodeLeaf(leaf: IndexLeaf): PreEncodedLeaf {
  if (leaf.op === "keyLookup") {
    if (!leaf.keys.every((t) => t.every((e) => e.op === "literal"))) return null;
    const kb = new KeyBatch(COMPILE_CHARGE, Infinity, 256);
    try {
      const encoded: Uint8Array[] = [];
      for (const tuple of leaf.keys) {
        const key = encodeTupleInto(tuple, [], kb);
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
      return { kind: "probe", keys: encoded };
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
    if (leaf.lower !== null) {
      const enc = encodeTupleInto(leaf.lower.keys, [], kb);
      if (enc === "overflow") return null;
      if (enc === null) return { kind: "range", lower: null, upper: null, empty: true };
      lower = Uint8Array.from(enc);
    }
    let upper: Uint8Array | null = null;
    if (leaf.upper !== null) {
      const enc = encodeTupleInto(leaf.upper.keys, [], kb);
      if (enc === "overflow") return null;
      if (enc === null) return { kind: "range", lower: null, upper: null, empty: true };
      upper = Uint8Array.from(enc);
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
    if (rel.lower !== null && !rel.lower.keys.every(isSimpleKeyExpr)) return false;
    if (rel.upper !== null && !rel.upper.keys.every(isSimpleKeyExpr)) return false;
    return true;
  }
  return false;
}

function isSupportedFetchType(type: PhysicalType): boolean {
  switch (type.kind) {
    case "bool":
    case "int32":
    case "date":
    case "int64":
    case "time":
    case "timestamp":
    case "float32":
    case "float64":
    case "text":
    case "bytes":
    case "enum":
    case "uuid":
      return true;
    default:
      return false;
  }
}

function isSupportedSortType(type: PhysicalType): boolean {
  switch (type.kind) {
    case "bool":
    case "int32":
    case "date":
    case "int64":
    case "time":
    case "timestamp":
    case "float32":
    case "float64":
    case "text":
    case "bytes":
      return true;
    default:
      return false;
  }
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
  const bitmapWords = (count + 31) >>> 5;
  const validity = new Uint32Array(bitmapWords);
  switch (type.kind) {
    case "bool":
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: { layout: "bool", values: new Uint8Array(count) },
      };
    case "int32":
    case "date":
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: { layout: "i32", values: new Int32Array(count) },
      };
    case "int64":
    case "time":
    case "timestamp":
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: {
          layout: "int64",
          values: safeInt64
            ? { repr: "safe", values: new Float64Array(count) }
            : { repr: "int64", values: new BigInt64Array(count) },
        },
      };
    case "float32":
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: { layout: "f32", values: new Float32Array(count) },
      };
    case "float64":
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: { layout: "f64", values: new Float64Array(count) },
      };
    case "uuid":
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: { layout: "fixed16", bytes: new Uint8Array(count * 16) },
      };
    case "text":
    case "bytes":
    case "enum": {
      const offsets = new Int32Array(count + 1);
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: { layout: "varlen", bytes: new Uint8Array(varlenBytes), offsets },
      };
    }
    default:
      return allocateFlat(type, count);
  }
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
  switch (dd.layout) {
    case "bool":
      if (sd.layout !== "bool") return false;
      dd.values[dstRow] = sd.values[slot] ?? 0;
      return true;
    case "i32":
      if (sd.layout !== "i32") return false;
      dd.values[dstRow] = sd.values[slot] ?? 0;
      return true;
    case "f32":
      if (sd.layout !== "f32") return false;
      dd.values[dstRow] = sd.values[slot] ?? 0;
      return true;
    case "f64":
      if (sd.layout !== "f64") return false;
      dd.values[dstRow] = sd.values[slot] ?? 0;
      return true;
    case "int64": {
      if (sd.layout !== "int64") return false;
      if (dd.values.repr === "safe") {
        if (sd.values.repr !== "safe") return false;
        dd.values.values[dstRow] = sd.values.values[slot] ?? 0;
      } else {
        dd.values.values[dstRow] =
          sd.values.repr === "safe"
            ? BigInt(sd.values.values[slot] ?? 0)
            : (sd.values.values[slot] ?? 0n);
      }
      return true;
    }
    case "fixed16":
      if (sd.layout !== "fixed16") return false;
      dd.bytes.set(sd.bytes.subarray(slot * 16, slot * 16 + 16), dstRow * 16);
      return true;
    case "varlen": {
      if (sd.layout !== "varlen" || varlenOut === undefined) return false;
      const start = sd.offsets[slot] ?? 0;
      const end = sd.offsets[slot + 1] ?? 0;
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
      varlenOut.bytes.set(sd.bytes.subarray(start, end), varlenOut.used);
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

function installResultAndEmit(
  runtime: QueryRuntime,
  sink: Operator,
  plan: PhysicalPlan,
  columns: readonly FlatVector[],
  rowCount: number,
  selection: { rows: Uint16Array; count: number } | null,
  resultGrant: Grant | null,
  onTransfer: () => void,
  allowDirect = false,
): boolean {
  const types = plan.columns.map((c) => c.type);
  const windowBytes = runtime.request.resultWindowBytes ?? 4 * 1024 * 1024;
  if (runtime.needsAtomicResult) {
    if (resultGrant === null) return false;
    const frameRows =
      rowCount <= 1 ? 1 : Math.min(2048, 1 << (32 - Math.clz32(Math.max(1, rowCount - 1))));
    let varlenExtra = 0;
    for (const col of columns) {
      if (col.data.layout === "varlen") varlenExtra += col.data.bytes.byteLength;
    }
    const minBytes = Math.min(
      windowBytes,
      Math.max(
        4096,
        resultFrameMetadataBytes(types.length) +
          columnStoreFixedBytes(types, frameRows, 64) +
          varlenExtra * 2 +
          1024,
      ),
    );
    if (resultGrant.held < minBytes && !resultGrant.tryGrow(minBytes - resultGrant.held)) {
      return false;
    }
    onTransfer();
    runtime.installFastResult(resultGrant);
  } else {
    runtime.finishFastReservation();
  }
  if (rowCount > 0) {
    if (
      allowDirect &&
      selection === null &&
      sink instanceof ResultSink &&
      sink.offerDirect(columns, rowCount)
    ) {
      const fin = sink.finish();
      if (isPromise(fin)) throw new Error("Fast point result finish unexpectedly async");
      return true;
    }
    const pushRes = sink.push({
      length: columns[0]?.length ?? rowCount,
      columns,
      selection,
    });
    if (pushRes !== "ready") {
      // Should never block for a tiny fast-path frame within windowBytes, but guard anyway.
      throw new Error("Fast point result sink unexpectedly blocked");
    }
  }
  const fin = sink.finish();
  if (isPromise(fin)) {
    throw new Error("Fast point result finish unexpectedly async");
  }
  return true;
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

/**
 * Attempts to execute `spec` via the lean point/keyed fast path, acquiring its
 * budget through `runtime.reserve(...)` so whole-query admission hooks, governor
 * queueing, and pinned-view tests work identically to `genericProgram`.
 * Returns `false` if rejected before reservation so the caller runs `genericProgram`;
 * otherwise returns `MaybePromise<void>` (synchronous when uncontended and hot).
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
    runtime.request.parameters.length !== plan.placeholderCount ||
    hasUnsupportedFastParams(runtime.request.parameters)
  ) {
    return false;
  }

  const index = runtime.view.index(spec.leaf.tableId, spec.leaf.indexId);
  const indexWidth = index.def.columnIds.length;
  const windowBytes = runtime.request.resultWindowBytes ?? 4 * 1024 * 1024;

  // Pre-plan a pre-encoded non-exact indexRange (e.g. s4) so its cursor budget is admitted
  // directly inside `runtime.reserve(...)` without needing a post-reserve grant.
  let preRangePlan: IndexRangePlan | null = null;
  let preRangeOrderSatisfied = false;
  let scratchBytes =
    spec.kind === "count" && plan.parameters.length === 0 ? 4096 : FAST_SCRATCH_BASE_BYTES;
  if (
    spec.leaf.op === "indexRange" &&
    spec.preEncoded !== null &&
    spec.preEncoded.kind === "range" &&
    !spec.preEncoded.empty
  ) {
    const leaf = spec.leaf;
    const lowerKey = spec.preEncoded.lower;
    const upperKey = spec.preEncoded.upper;
    const exactFullEq =
      leaf.lower !== null &&
      leaf.upper !== null &&
      leaf.lower.inclusive &&
      leaf.upper.inclusive &&
      leaf.lower.keys.length === indexWidth &&
      leaf.upper.keys.length === indexWidth &&
      lowerKey !== null &&
      upperKey !== null &&
      compareBytes(lowerKey, 0, lowerKey.length, upperKey, 0, upperKey.length) === 0;
    if (!exactFullEq) {
      if (index.planRange === undefined) return false;
      let direction: "asc" | "desc" = leaf.descending ? "desc" : "asc";
      const onlySortKey =
        spec.kind === "rows" && spec.sortKeys.length === 1 ? spec.sortKeys[0] : undefined;
      if (
        onlySortKey !== undefined &&
        index.def.kind === "ordered" &&
        onlySortKey.columnId === index.def.columnIds[0]
      ) {
        direction = onlySortKey.direction;
        preRangeOrderSatisfied = true;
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
      preRangePlan = index.planRange(range, direction);
      scratchBytes = Math.max(FAST_SCRATCH_BASE_BYTES, preRangePlan.minimumBytes + 65536);
    }
  }

  const resultBytes =
    spec.kind === "count"
      ? Math.min(windowBytes, 4096)
      : Math.min(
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

  if (scratchBytes + resultBytes > runtime.sizingBytes) return false;

  runtime.beginFastReservation(scratchBytes, resultBytes);
  const reserved = runtime.reserve([{ rel: spec.leaf, minimum: scratchBytes }]);

  const runAfterReserve = (): MaybePromise<void> => {
    const grants = runtime.takeFastGrants();
    if (grants === null) return fallback();
    const transfer = { transferred: false };
    const onTransfer = () => {
      transfer.transferred = true;
    };
    let ok: boolean;
    try {
      ok = executeFastBody(
        plan,
        spec,
        runtime,
        sink,
        index,
        indexWidth,
        grants.scratch,
        grants.result,
        onTransfer,
        preRangePlan,
        preRangeOrderSatisfied,
      );
    } catch (error) {
      if (!transfer.transferred) grants.result?.close();
      throw error;
    }
    if (ok) return;
    if (!transfer.transferred) grants.result?.close();
    return fallback();
  };

  return isPromise(reserved) ? reserved.then(runAfterReserve) : runAfterReserve();
}

function executeFastBody(
  plan: PhysicalPlan,
  spec: FastPointSpec,
  runtime: QueryRuntime,
  sink: Operator,
  index: ReturnType<QueryRuntime["view"]["index"]>,
  indexWidth: number,
  scratchGrant: Grant,
  resultGrant: Grant | null,
  onTransfer: () => void,
  preRangePlan: IndexRangePlan | null,
  preRangeOrderSatisfied: boolean,
): boolean {
  // Ultra-lean zero-table-read path for zero-param pre-encoded keyLookup COUNT(*) (e.g. s5).
  if (
    spec.kind === "count" &&
    plan.parameters.length === 0 &&
    spec.preEncoded !== null &&
    spec.preEncoded.kind === "probe" &&
    spec.leaf.op === "keyLookup" &&
    spec.leaf.keys.every((t) => t.length === indexWidth)
  ) {
    try {
      let locatorCount = 0;
      const encodedKeys = spec.preEncoded.keys;
      if (encodedKeys.length > 0) {
        const probeBatch = {
          count: encodedKeys.length,
          key(k: number): Uint8Array {
            return at(encodedKeys, k);
          },
        } as unknown as KeyBatch;
        const probeOut: ProbeOutput = {
          probes: SCRATCH_PROBES,
          locators: SCRATCH_LOCATORS,
          count: 0,
        };
        const res = index.probe(probeBatch, probeOut);
        if (isPromise(res)) {
          res.catch(() => undefined);
          return false;
        }
        if (!res.done || probeOut.count > FAST_MAX_ROWS) return false;
        locatorCount = probeOut.count;
      }
      const countVec = allocSmallFlat(spec.outputType, 1, true, 0);
      (countVec.data as { values: { values: Float64Array } }).values.values[0] = locatorCount;
      countVec.validity = null;
      if (
        !installResultAndEmit(
          runtime,
          sink,
          plan,
          [countVec],
          1,
          null,
          resultGrant,
          onTransfer,
          true,
        )
      )
        return false;
      const lp = runtime.profile(spec.leaf);
      lp.rowsOut += locatorCount;
      lp.batchesOut += locatorCount > 0 ? 1 : 0;
      if (spec.innerProject !== null) {
        const ip = runtime.profile(spec.innerProject);
        ip.rowsOut += locatorCount;
        ip.batchesOut += locatorCount > 0 ? 1 : 0;
      }
      const ap = runtime.profile(spec.agg);
      ap.rowsOut += 1;
      ap.batchesOut += 1;
      if (spec.outerProject !== null) {
        const op = runtime.profile(spec.outerProject);
        op.rowsOut += 1;
        op.batchesOut += 1;
      }
      runtime.pipeline();
      return true;
    } finally {
      if (scratchGrant.allocated > 0) scratchGrant.free(scratchGrant.allocated);
      scratchGrant.close();
    }
  }

  const openReaders: ChunkPages[] = [];
  const openedRoots: GroupSegment[] = [];
  let keyBatch: KeyBatch | null = null;
  let auxKeyBatch: KeyBatch | null = null;
  let activeCursor: { close(): void } | null = null;

  try {
    // 1. Bind parameters synchronously on scratchGrant.
    let slots: FlatVector[];
    if (plan.parameters.length === 0) {
      slots = [];
    } else {
      slots = new Array<FlatVector>(plan.parameters.length);
      for (let i = 0; i < plan.parameters.length; i++) {
        const type = plan.parameters[i];
        if (type === undefined) return false;
        try {
          slots[i] = bindParameter(type, runtime.request.parameters[i] ?? null, i, scratchGrant);
        } catch (error) {
          if (error instanceof ParameterBindError) throw error;
          if (error instanceof MemoryAdmissionError) return false;
          throw error;
        }
      }
    }

    // 2. Evaluate LIMIT / OFFSET for row queries (validating negative values via fallback).
    let limitVal: number | null = null;
    let offsetVal = 0;
    if (spec.kind === "rows") {
      const l = evalBound(spec.limitBound, slots, false);
      const o = evalBound(spec.offsetBound, slots, true);
      if (l === "bail" || o === "bail") return false;
      limitVal = l;
      offsetVal = o ?? 0;
      if (limitVal === 0) {
        if (!installResultAndEmit(runtime, sink, plan, [], 0, null, resultGrant, onTransfer))
          return false;
        runtime.pipeline();
        return true;
      }
    }

    // 3. Probe / range the index synchronously to collect matching locators.
    const leaf = spec.leaf;
    let locatorCount = 0;
    let orderSatisfied = false;

    if (leaf.op === "keyLookup") {
      const fullKey = leaf.keys.every((t) => t.length === indexWidth);
      if (!fullKey) return false;
      let encodedKeys: readonly Uint8Array[];
      if (spec.preEncoded !== null && spec.preEncoded.kind === "probe") {
        encodedKeys = spec.preEncoded.keys;
      } else {
        keyBatch = new KeyBatch(scratchGrant, Infinity, 256);
        const built: Uint8Array[] = [];
        for (const tuple of leaf.keys) {
          const encoded = encodeTupleInto(tuple, slots, keyBatch);
          if (encoded === "overflow") return false;
          if (encoded === null) continue;
          let dup = false;
          for (const prev of built) {
            if (compareBytes(prev, 0, prev.length, encoded, 0, encoded.length) === 0) {
              dup = true;
              break;
            }
          }
          if (!dup) built.push(Uint8Array.from(encoded));
        }
        encodedKeys = built;
      }

      if (encodedKeys.length > 0) {
        // Build a lightweight batch view over `encodedKeys` for `index.probe`.
        const probeBatch = {
          count: encodedKeys.length,
          key(k: number): Uint8Array {
            return at(encodedKeys, k);
          },
        } as unknown as KeyBatch;
        const probeOut: ProbeOutput = {
          probes: SCRATCH_PROBES,
          locators: SCRATCH_LOCATORS,
          count: 0,
        };
        const res = index.probe(probeBatch, probeOut);
        if (isPromise(res)) {
          res.catch(() => undefined);
          return false;
        }
        if (!res.done || probeOut.count > FAST_MAX_ROWS) return false;
        locatorCount = probeOut.count;
      }
    } else {
      // leaf.op === "indexRange"
      let lowerKey: Uint8Array | null = null;
      let upperKey: Uint8Array | null = null;
      if (spec.preEncoded !== null && spec.preEncoded.kind === "range") {
        if (spec.preEncoded.empty) {
          if (spec.kind === "count") {
            const countVec = allocSmallFlat(spec.outputType, 1, true, 0);
            (countVec.data as { values: { values: Float64Array } }).values.values[0] = 0;
            countVec.validity = null;
            if (
              !installResultAndEmit(
                runtime,
                sink,
                plan,
                [countVec],
                1,
                null,
                resultGrant,
                onTransfer,
                true,
              )
            )
              return false;
            runtime.pipeline();
            return true;
          }
          if (!installResultAndEmit(runtime, sink, plan, [], 0, null, resultGrant, onTransfer))
            return false;
          runtime.pipeline();
          return true;
        }
        lowerKey = spec.preEncoded.lower;
        upperKey = spec.preEncoded.upper;
      } else {
        keyBatch = new KeyBatch(scratchGrant, Infinity, 256);
        if (leaf.lower !== null) {
          const enc = encodeTupleInto(leaf.lower.keys, slots, keyBatch);
          if (enc === "overflow") return false;
          if (enc === null) {
            if (spec.kind === "count") {
              const countVec = allocSmallFlat(spec.outputType, 1, true, 0);
              (countVec.data as { values: { values: Float64Array } }).values.values[0] = 0;
              countVec.validity = null;
              if (
                !installResultAndEmit(
                  runtime,
                  sink,
                  plan,
                  [countVec],
                  1,
                  null,
                  resultGrant,
                  onTransfer,
                  true,
                )
              )
                return false;
              runtime.pipeline();
              return true;
            }
            if (!installResultAndEmit(runtime, sink, plan, [], 0, null, resultGrant, onTransfer))
              return false;
            runtime.pipeline();
            return true;
          }
          lowerKey = Uint8Array.from(enc);
        }

        if (leaf.upper !== null) {
          auxKeyBatch = new KeyBatch(scratchGrant, Infinity, 256);
          const enc = encodeTupleInto(leaf.upper.keys, slots, auxKeyBatch);
          if (enc === "overflow") return false;
          if (enc === null) {
            if (spec.kind === "count") {
              const countVec = allocSmallFlat(spec.outputType, 1, true, 0);
              (countVec.data as { values: { values: Float64Array } }).values.values[0] = 0;
              countVec.validity = null;
              if (
                !installResultAndEmit(
                  runtime,
                  sink,
                  plan,
                  [countVec],
                  1,
                  null,
                  resultGrant,
                  onTransfer,
                  true,
                )
              )
                return false;
              runtime.pipeline();
              return true;
            }
            if (!installResultAndEmit(runtime, sink, plan, [], 0, null, resultGrant, onTransfer))
              return false;
            runtime.pipeline();
            return true;
          }
          upperKey = enc;
        }
      }

      // Fast path for exact full-key equality lowered as indexRange (e.g. non-unique secondary index `WHERE order_id = ?`):
      const exactFullEq =
        leaf.lower !== null &&
        leaf.upper !== null &&
        leaf.lower.inclusive &&
        leaf.upper.inclusive &&
        leaf.lower.keys.length === indexWidth &&
        leaf.upper.keys.length === indexWidth &&
        lowerKey !== null &&
        upperKey !== null &&
        compareBytes(lowerKey, 0, lowerKey.length, upperKey, 0, upperKey.length) === 0;

      if (exactFullEq && lowerKey !== null) {
        const keyBytes = lowerKey;
        const probeBatch = {
          count: 1,
          key(): Uint8Array {
            return keyBytes;
          },
        } as unknown as KeyBatch;
        const probeOut: ProbeOutput = {
          probes: SCRATCH_PROBES,
          locators: SCRATCH_LOCATORS,
          count: 0,
        };
        const res = index.probe(probeBatch, probeOut);
        if (isPromise(res)) {
          res.catch(() => undefined);
          return false;
        }
        if (!res.done || probeOut.count > FAST_MAX_ROWS) return false;
        locatorCount = probeOut.count;
      } else {
        let rangePlan: IndexRangePlan;
        if (preRangePlan !== null) {
          rangePlan = preRangePlan;
          orderSatisfied = preRangeOrderSatisfied;
        } else {
          if (index.planRange === undefined) return false;
          // Check if sort order is already satisfied by the ordered index cursor!
          let direction: "asc" | "desc" = leaf.descending ? "desc" : "asc";
          const onlySortKey =
            spec.kind === "rows" && spec.sortKeys.length === 1 ? spec.sortKeys[0] : undefined;
          if (
            onlySortKey !== undefined &&
            index.def.kind === "ordered" &&
            onlySortKey.columnId === index.def.columnIds[0]
          ) {
            direction = onlySortKey.direction;
            orderSatisfied = true;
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
          rangePlan = index.planRange(range, direction);
        }
        const avail = scratchGrant.held - scratchGrant.allocated;
        let cursorGrant: Grant | null = null;
        let budgetForCursor = scratchGrant;
        if (avail < rangePlan.minimumBytes) {
          cursorGrant = runtime.request.governor.tryAdmit({
            label: `query#${String(runtime.request.queryId)}/fast-range`,
            minimumBytes: rangePlan.minimumBytes,
            spillable: false,
          });
          if (cursorGrant === null) return false;
          budgetForCursor = cursorGrant;
        }
        try {
          const cursor = rangePlan.open({ budget: budgetForCursor, signal: runtime.signal });
          activeCursor = cursor;
          if (orderSatisfied && offsetVal > 0) {
            let skip = offsetVal;
            while (skip > 0) {
              const skipped = cursor.skip(skip);
              if (isPromise(skipped)) {
                skipped.catch(() => undefined);
                return false;
              }
              if (skipped === 0) break;
              skip -= skipped;
            }
            if (skip > 0) {
              locatorCount = 0;
            }
          }
          const maxPull =
            orderSatisfied && limitVal !== null
              ? Math.min(limitVal, FAST_MAX_ROWS)
              : FAST_MAX_ROWS + 1;
          if (orderSatisfied && limitVal !== null && limitVal > FAST_MAX_ROWS) return false;
          let filled = 0;
          while (filled < maxPull) {
            const n = cursor.next(SCRATCH_LOCATORS.subarray(filled, maxPull));
            if (isPromise(n)) {
              n.catch(() => undefined);
              return false;
            }
            if (n === 0) break;
            filled += n;
          }
          cursor.close();
          activeCursor = null;
          if (!orderSatisfied && filled > FAST_MAX_ROWS) return false;
          locatorCount = filled;
        } finally {
          activeCursor?.close();
          activeCursor = null;
          if (cursorGrant !== null) {
            if (cursorGrant.allocated > 0) cursorGrant.free(cursorGrant.allocated);
            cursorGrant.close();
          }
        }
      }
    }

    // 4. Variant 1: COUNT(*) — zero table/page reads needed!
    if (spec.kind === "count") {
      const countVec = allocSmallFlat(spec.outputType, 1, true, 0);
      (countVec.data as { values: { values: Float64Array } }).values.values[0] = locatorCount;
      countVec.validity = null;
      if (
        !installResultAndEmit(
          runtime,
          sink,
          plan,
          [countVec],
          1,
          null,
          resultGrant,
          onTransfer,
          true,
        )
      )
        return false;
      const lp = runtime.profile(spec.leaf);
      lp.rowsOut += locatorCount;
      lp.batchesOut += locatorCount > 0 ? 1 : 0;
      if (spec.innerProject !== null) {
        const ip = runtime.profile(spec.innerProject);
        ip.rowsOut += locatorCount;
        ip.batchesOut += locatorCount > 0 ? 1 : 0;
      }
      const ap = runtime.profile(spec.agg);
      ap.rowsOut += 1;
      ap.batchesOut += 1;
      if (spec.outerProject !== null) {
        const op = runtime.profile(spec.outerProject);
        op.rowsOut += 1;
        op.batchesOut += 1;
      }
      runtime.pipeline();
      return true;
    }

    // 5. Variant 2: 0 rows matched
    if (locatorCount === 0) {
      if (!installResultAndEmit(runtime, sink, plan, [], 0, null, resultGrant, onTransfer))
        return false;
      runtime.pipeline();
      return true;
    }

    // 6. If no sort (or sort already satisfied by cursor) and offset/limit applies without cursor skip
    let activeStart = 0;
    let activeEnd = locatorCount;
    if (spec.sortKeys.length === 0) {
      activeStart = Math.min(locatorCount, offsetVal);
      activeEnd = limitVal === null ? locatorCount : Math.min(locatorCount, activeStart + limitVal);
      if (activeStart >= activeEnd) {
        if (!installResultAndEmit(runtime, sink, plan, [], 0, null, resultGrant, onTransfer))
          return false;
        runtime.pipeline();
        return true;
      }
    }
    const fetchCount = activeEnd - activeStart;

    // 7. Fetch the `fetchCount` (1..64) rows synchronously from segments!
    const tableMaybe = runtime.view.table(leaf.tableId, { budget: scratchGrant });
    if (isPromise(tableMaybe)) {
      tableMaybe.catch(() => undefined);
      return false;
    }
    const table = tableMaybe;
    const directories = directoryCacheFor(runtime.view.pages);

    // Check if all locators belong to a single segment (99.9% fast path!)
    const firstLoc = SCRATCH_LOCATORS[activeStart] ?? 0;
    const firstSegIdx = locatorSegment(firstLoc);
    let singleSeg = true;
    for (let i = 1; i < fetchCount; i++) {
      if (locatorSegment(SCRATCH_LOCATORS[activeStart + i] ?? 0) !== firstSegIdx) {
        singleSeg = false;
        break;
      }
    }

    let fetchedVectors: FlatVector[];
    if (singleSeg) {
      const seg = table.segmentAt ? table.segmentAt(firstSegIdx) : table.segments[firstSegIdx];
      if (seg === undefined) return false;
      // Check if positions are already strictly ascending
      let asc = true;
      for (let i = 0; i < fetchCount; i++) {
        const pos = locatorPosition(SCRATCH_LOCATORS[activeStart + i] ?? 0);
        if (pos >= seg.rowCount) return false;
        SCRATCH_POSITIONS[i] = pos;
        SCRATCH_ORIG_IDX[i] = i;
        if (i > 0 && pos < (SCRATCH_POSITIONS[i - 1] ?? 0)) asc = false;
      }
      if (!asc) {
        // Small insertion sort on positions (1..64 elements)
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
      const res = fetchFromOneSegment(
        seg,
        table.columns,
        spec.fetchColumnIds,
        spec.fetchTypes,
        SCRATCH_POSITIONS.subarray(0, fetchCount),
        runtime,
        scratchGrant,
        directories,
        openReaders,
        openedRoots,
      );
      if (res === null) return false;
      fetchedVectors = res;
      // Note: if `!asc` and order mattered (e.g. `orderSatisfied` descending), we restore via selection below.
      if (asc) {
        for (let i = 0; i < fetchCount; i++) SCRATCH_ORIG_IDX[i] = i;
      }
    } else {
      // Multi-segment small fetch (e.g. `s3` or range crossing a segment boundary)
      const res = fetchFromMultipleSegments(
        table,
        spec.fetchColumnIds,
        spec.fetchTypes,
        SCRATCH_LOCATORS.subarray(activeStart, activeEnd),
        runtime,
        scratchGrant,
        directories,
        openReaders,
        openedRoots,
      );
      if (res === null) return false;
      fetchedVectors = res;
      for (let i = 0; i < fetchCount; i++) SCRATCH_ORIG_IDX[i] = i;
    }

    // 8. Order & slice (in-memory for 1..64 rows!)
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
        if (!installResultAndEmit(runtime, sink, plan, [], 0, null, resultGrant, onTransfer))
          return false;
        runtime.pipeline();
        return true;
      }
      const sliced = start === 0 && end === fetchCount ? idx : idx.subarray(start, end);
      selection = { rows: sliced, count: finalCount };
    } else if (singleSeg && fetchCount > 1) {
      // If positions were reordered ascending for gather, map back to original cursor order.
      let identity = true;
      for (let i = 0; i < fetchCount; i++) {
        if (SCRATCH_ORIG_IDX[i] !== i) {
          identity = false;
          break;
        }
      }
      if (!identity) {
        const inv = new Uint16Array(fetchCount);
        for (let i = 0; i < fetchCount; i++) inv[SCRATCH_ORIG_IDX[i] ?? 0] = i;
        selection = { rows: inv, count: fetchCount };
      }
    }

    // 9. Project output columns (just vector array indexing — zero copies!)
    const outCols = new Array<FlatVector>(spec.outputMap.length);
    for (let c = 0; c < spec.outputMap.length; c++) {
      outCols[c] = at(fetchedVectors, at(spec.outputMap, c));
    }

    if (
      !installResultAndEmit(
        runtime,
        sink,
        plan,
        outCols,
        finalCount,
        selection,
        resultGrant,
        onTransfer,
        !spec.hasDuplicateOutputs,
      )
    )
      return false;

    // 10. Record lightweight operator profiles
    const lp = runtime.profile(spec.leaf);
    lp.rowsOut += fetchCount;
    lp.batchesOut += 1;
    if (spec.innerProject !== null) {
      const ip = runtime.profile(spec.innerProject);
      ip.rowsOut += fetchCount;
      ip.batchesOut += 1;
    }
    if (spec.sort !== null) {
      const sp = runtime.profile(spec.sort);
      sp.rowsOut += finalCount;
      sp.batchesOut += 1;
    } else if (spec.limit !== null) {
      const limP = runtime.profile(spec.limit);
      limP.rowsOut += finalCount;
      limP.batchesOut += 1;
    }
    if (spec.outerProject !== null) {
      const op = runtime.profile(spec.outerProject);
      op.rowsOut += finalCount;
      op.batchesOut += 1;
    }
    runtime.pipeline();
    return true;
  } catch (error) {
    if (error instanceof ParameterBindError || error instanceof ExecutionError) {
      throw error;
    }
    // Any page budget / memory admission / unexpected fallback condition falls back cleanly.
    return false;
  } finally {
    const cursorToClose = activeCursor as { close(): void } | null;
    cursorToClose?.close();
    for (let i = openReaders.length - 1; i >= 0; i--) openReaders[i]?.close();
    for (let i = openedRoots.length - 1; i >= 0; i--) openedRoots[i]?.releaseRoot?.();
    auxKeyBatch?.close();
    keyBatch?.close();
    if (scratchGrant.allocated > 0) scratchGrant.free(scratchGrant.allocated);
    scratchGrant.close();
  }
}

function fetchFromOneSegment(
  seg: Segment,
  _tableCols: ReadonlyArray<{ readonly id: number; readonly missing?: FlatVector | null }>,
  fetchColumnIds: readonly number[],
  fetchTypes: readonly PhysicalType[],
  positions: Uint32Array,
  runtime: QueryRuntime,
  scratchGrant: Grant,
  directories: ReturnType<typeof directoryCacheFor>,
  openReaders: ChunkPages[],
  openedRoots: GroupSegment[],
): FlatVector[] | null {
  const count = positions.length;
  const colCount = fetchColumnIds.length;
  const out = new Array<FlatVector>(colCount);

  if (seg.kind === "group") {
    const root = seg.root(scratchGrant);
    if (isPromise(root)) {
      root.catch(() => undefined);
      return null;
    }
    openedRoots.push(seg);
    for (let c = 0; c < colCount; c++) {
      const colId = at(fetchColumnIds, c);
      const type = at(fetchTypes, c);
      const chunk = seg.chunk(colId);
      if (chunk === null) {
        // Missing column added after this group: fill from ColumnDef.missing if simple, else bail.
        return null;
      }
      const readerMaybe = runtime.request.reads.open(runtime.view.pages, chunk, {
        budget: scratchGrant,
        ...(directories === undefined ? {} : { directories }),
      });
      if (isPromise(readerMaybe)) {
        readerMaybe.catch(() => undefined);
        return null;
      }
      const reader = readerMaybe;
      openReaders.push(reader);
      const pages = reader.pagesForRows(positions);
      let needsLoad = false;
      for (const page of pages) {
        if (!reader.isLoaded(page)) {
          needsLoad = true;
          break;
        }
      }
      if (needsLoad) {
        const loaded = reader.load(pages);
        if (isPromise(loaded)) {
          loaded.catch(() => undefined);
          return null;
        }
      }
      if (reader.dictionary === null) {
        const dict = reader.loadDictionary();
        if (isPromise(dict)) {
          dict.catch(() => undefined);
          return null;
        }
      }
      if (reader.hasLarge === true && reader.largeValueBytesOf(positions) > 0) {
        return null;
      }
      const firstPage = pages[0] ?? 0;
      const lastPage = pages[pages.length - 1] ?? 0;
      const safeInt64 =
        (type.kind === "int64" || type.kind === "time" || type.kind === "timestamp") &&
        reader.isSafe(firstPage, lastPage + 1);
      let varlenBytes = 0;
      if (type.kind === "text" || type.kind === "bytes" || type.kind === "enum") {
        varlenBytes = reader.gatherBytes(positions);
        if (varlenBytes > FAST_MAX_VARLEN_BYTES) return null;
      }
      const target = allocSmallFlat(type, count, safeInt64, varlenBytes);
      reader.gather(positions, target);
      clearValidityIfAllValid(target, count);
      out[c] = target;
      reader.close();
      openReaders.pop();
    }
    return out;
  }

  // MemorySegment
  if (seg.portableChunk === undefined) return null;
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
        const readerMaybe = runtime.request.reads.open(runtime.view.pages, pChunk.chunk, {
          budget: scratchGrant,
          ...(directories === undefined ? {} : { directories }),
        });
        if (isPromise(readerMaybe)) {
          readerMaybe.catch(() => undefined);
          return null;
        }
        const reader = readerMaybe;
        openReaders.push(reader);
        const subPos = positions.subarray(i, j);
        const pages = reader.pagesForRows(subPos);
        let needsLoad = false;
        for (const page of pages) {
          if (!reader.isLoaded(page)) {
            needsLoad = true;
            break;
          }
        }
        if (needsLoad) {
          const loaded = reader.load(pages);
          if (isPromise(loaded)) {
            loaded.catch(() => undefined);
            return null;
          }
        }
        if (reader.dictionary === null) {
          const dict = reader.loadDictionary();
          if (isPromise(dict)) {
            dict.catch(() => undefined);
            return null;
          }
        }
        if (reader.hasLarge === true && reader.largeValueBytesOf(subPos) > 0) return null;
        if (i === 0 && j === count) {
          const firstPage = pages[0] ?? 0;
          const lastPage = pages[pages.length - 1] ?? 0;
          const safeInt64 =
            (type.kind === "int64" || type.kind === "time" || type.kind === "timestamp") &&
            reader.isSafe(firstPage, lastPage + 1);
          const vBytes = isVarlen ? reader.gatherBytes(subPos) : 0;
          if (vBytes > FAST_MAX_VARLEN_BYTES) return null;
          target = allocSmallFlat(type, count, safeInt64, vBytes);
          reader.gather(subPos, target);
        } else {
          // Cross-chunk published memory segment: rare, fall back cleanly.
          return null;
        }
        reader.close();
        openReaders.pop();
      } else {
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
  table: {
    readonly columns: ReadonlyArray<{ readonly id: number; readonly missing?: FlatVector | null }>;
    readonly segments: readonly Segment[];
    segmentAt?(index: number): Segment | undefined;
  },
  fetchColumnIds: readonly number[],
  fetchTypes: readonly PhysicalType[],
  locators: Float64Array,
  runtime: QueryRuntime,
  scratchGrant: Grant,
  directories: ReturnType<typeof directoryCacheFor>,
  openReaders: ChunkPages[],
  openedRoots: GroupSegment[],
): FlatVector[] | null {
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

  // Fetch per segment
  const segResults: Array<{ dstIndices: number[]; vectors: FlatVector[] }> = [];
  for (const [segIdx, bucket] of bySeg) {
    const seg = table.segmentAt ? table.segmentAt(segIdx) : table.segments[segIdx];
    if (seg === undefined) return null;
    // Sort positions ascending within segment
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
      table.columns,
      fetchColumnIds,
      fetchTypes,
      posArr,
      runtime,
      scratchGrant,
      directories,
      openReaders,
      openedRoots,
    );
    if (vectors === null) return null;
    segResults.push({ dstIndices: dstArr, vectors });
  }

  // Combine into dense FlatVectors of length `count`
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
      // Map each dstRow -> (segResult, srcRow) so varlen offsets are written in ascending dstRow order.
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
}
