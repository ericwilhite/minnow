/** Native planner index input: prepaid cursors, bounded locator sorting and physical fetches. */
import { ownedSignal } from "../signals.js";
import {
  prefixRange,
  type IndexCursor,
  type IndexRangeOpen,
  type IndexRangePlan,
  type IndexReader,
  type KeyRange,
  type MaybePromise,
} from "../access/key-index.js";
import { MemoDeclinedError, ReaderMemo } from "../access/reader-memo.js";
import {
  MEMORY_CHUNK_ROWS,
  SnapshotReleasedError,
  type MemoryReadContext,
  type MemorySegment,
  type Segment,
  type TableSnapshot,
} from "../access/snapshot.js";
import type { ByteBudget, SpaceReader } from "../access/space.js";
import { FEW_LOOKUP_KEYS, LOOKUP_BATCH_ROWS, lookupLimits } from "../ir/costs.js";
import type { KeyEnds, PhysicalPlan, Rel, ScalarExpr } from "../ir/ir.js";
import { encodeKeyBatch, KeyBatch, KeyWriterStop, type KeyWriter } from "../keys/key-encoding.js";
import type { Grant, Loan } from "../memory/governor.js";
import { MemoryAdmissionError, OBJECT_OVERHEAD_BYTES, batchTargetFor } from "../memory/governor.js";
import { admitWorkingSet } from "../memory/working-set.js";
import { directoryCacheFor } from "../page/directory-cache.js";
import { readRefused } from "../page/read-ahead.js";
import { trackSizing } from "../page/read-bounds.js";
import type { PhysicalType } from "../types.js";
import type { WindowSegments } from "./key-order.js";
import {
  arrayValueCount,
  arrayValueElements,
  isArrayDecodeScratch,
  type ArrayElement,
} from "../vector/array-value.js";
import { compareBytes } from "../vector/varlen.js";
import { locatorPosition, locatorSegment } from "../vector/locator.js";
import { BATCH_ROWS, type Batch, type FlatVector, type Vector } from "../vector/vector.js";
import { compileExpr, DeferredInitPlanError, type CompileContext } from "./kernels/compile.js";
import { ExpressionMemoryError, OutputArena, isValidSlot, slotOf } from "./kernels/vectors.js";
import { releaseIdle } from "./admission.js";
import { growRequiredStep } from "./required-step.js";
import { allocatableFree, RowExpressionHost, grantGrow } from "./row-expr-host.js";
import { selectedSegment } from "./late-fetch.js";
import {
  isPromise,
  pushAndWait,
  taskClock,
  yieldTask,
  type Operator,
  type Transfer,
} from "./pipeline.js";
import { MemoryOutputs } from "./memory-output.js";
import type { QueryRuntime, OperatorIdentity } from "./run.js";
import { SortOperator } from "./sort.js";
import { bindParameter, nullParameter } from "./parameters.js";
import { ModifyTargetSet, targetSetRoom } from "./modify-target-set.js";
import { TableScan } from "./table-scan.js";
import { noRoom, ScanRefused } from "./errors.js";

export type IndexRel = Extract<Rel, { op: "keyLookup" | "indexRange" }>;
const EMPTY = new Uint8Array(0);
const BOOL = { kind: "bool" as const };
const LOCATOR = { kind: "float64" as const };
/** Two fixed KeyBatch buffers leave this prepaid growth overlap before cursor I/O. */
export const INDEX_KEY_FIXED_SLACK = 16384 - 2 * (4096 + 4 * 65);
/** Keys from which on a consumer of a few rows takes them from the index sooner than from a scan. */
const streamsKeys = (keys: number, liveRows: number) => keys > Math.max(500, liveRows / 450);
const EQ_TEXT_LITERAL: ScalarExpr = {
  op: "literal",
  type: { kind: "text" },
  value: {
    form: "flat",
    type: { kind: "text" },
    length: 1,
    validity: null,
    data: {
      layout: "varlen",
      bytes: new Uint8Array([0x3d]),
      offsets: new Int32Array([0, 1]),
    },
  },
};

const MAX_FALLBACK_IN_LIST_ELEMENTS = 4;
const MAX_FALLBACK_IN_LIST_ELEMENT_BYTES = 256;
const MAX_FALLBACK_IN_LIST_TOTAL_BYTES = 1024;

function varlenLiteralVector(
  type: Extract<PhysicalType, { kind: "text" | "bytes" }>,
  element: ArrayElement,
): { readonly vector: FlatVector; readonly bytes: number } | null {
  if (!(element instanceof Uint8Array) || element.byteLength > MAX_FALLBACK_IN_LIST_ELEMENT_BYTES)
    return null;
  return {
    vector: {
      form: "flat",
      type,
      length: 1,
      validity: null,
      data: {
        layout: "varlen",
        bytes: Uint8Array.from(element),
        offsets: new Int32Array([0, element.byteLength]),
      },
    },
    bytes: element.byteLength,
  };
}

function conjunction(conjuncts: readonly ScalarExpr[]): ScalarExpr | null {
  const [first, ...more] = conjuncts;
  if (first === undefined) return null;
  return more.length === 0 ? first : { op: "and", args: conjuncts, type: { kind: "bool" } };
}

/** Key column `id` as the scan that stands in for a lookup reads it, or null when it does not. */
function keyColumn(
  rel: IndexRel,
  id: number | undefined,
): Extract<ScalarExpr, { op: "column" }> | null {
  const read = id === undefined ? -1 : rel.columns.indexOf(id);
  const only = rel.scanOnly?.findIndex((column) => column.id === id) ?? -1;
  const type = read === -1 ? rel.scanOnly?.[only]?.type : rel.output[read]?.type;
  if (type === undefined) return null;
  return { op: "column", index: read === -1 ? rel.columns.length + only : read, type };
}

/** The key's leading equalities as scan conjuncts. */
function prefixConjuncts(
  rel: Extract<Rel, { op: "keyLookup" }>,
  prefix: readonly ScalarExpr[],
  indexColumnIds: readonly number[],
): ScalarExpr[] | null {
  const conjuncts: ScalarExpr[] = [];
  for (const [at, right] of prefix.entries()) {
    const left = keyColumn(rel, indexColumnIds[at]);
    if (left === null) return null;
    conjuncts.push({ op: "compare", cmp: "=", left, right, collation: null, type: BOOL });
  }
  return conjuncts;
}

/** The scan filter of a lookup of the query's keys, or null when they differ in more than the last part. */
function listFilter(
  rel: Extract<Rel, { op: "keyLookup" }>,
  indexColumnIds: readonly number[],
): ScalarExpr | null {
  const tuples = rel.keys;
  const prefix = tuples[0]?.slice(0, -1) ?? [];
  const list: ScalarExpr[] = [];
  for (const tuple of tuples) {
    const last = tuple[prefix.length];
    if (last === undefined || prefix.some((expr, at) => expr !== tuple[at])) return null;
    list.push(last);
  }
  const conjuncts = prefixConjuncts(rel, prefix, indexColumnIds);
  const arg = keyColumn(rel, indexColumnIds[prefix.length]);
  if (conjuncts === null || arg === null) return null;
  conjuncts.push({ op: "inList", arg, list, negated: false, collation: null, type: BOOL });
  return conjunction(conjuncts);
}

/** The scan filter of a range, or null when its bounds are more than one column's. */
function rangeFilter(
  rel: Extract<Rel, { op: "indexRange" }>,
  indexColumnIds: readonly number[],
): ScalarExpr | null {
  const equal = rel.equal ?? 0;
  const conjuncts: ScalarExpr[] = [];
  const compare = (at: number, cmp: "=" | "<" | "<=" | ">" | ">=", right: ScalarExpr) => {
    const left = keyColumn(rel, indexColumnIds[at]);
    if (left !== null)
      conjuncts.push({ op: "compare", cmp, left, right, collation: null, type: BOOL });
    return left !== null;
  };
  for (const right of (rel.lower ?? rel.upper)?.keys.slice(0, equal) ?? [])
    if (!compare(conjuncts.length, "=", right)) return null;
  for (const [bound, cmp] of [
    [rel.lower, ">"],
    [rel.upper, "<"],
  ] as const) {
    if (bound === null) continue;
    const right = bound.keys[equal];
    // Without a key of its own, a bound that excludes the shared ones leaves an empty range.
    if (bound.keys.length > equal + 1 || (right === undefined && !bound.inclusive)) return null;
    if (right !== undefined && !compare(equal, bound.inclusive ? `${cmp}=` : cmp, right))
      return null;
  }
  return conjunction(conjuncts);
}

/** Reconstructs the exact scan filter (`prefix = k AND col = ANY(array)`) for adaptive fallback.
 * For small `text`/`bytes` arrays (<= 4 elements), emits `inList` so `TableScan` evaluates on
 * encoded/dictionary pages without decoding non-matching strings; numeric/temporal/other scalar
 * types and larger arrays stay on `array_any`'s O(1) hash set (which beats linear interval checks). */
function buildArrayFallbackFilter(
  rel: Extract<Rel, { op: "keyLookup" }>,
  indexColumnIds: readonly number[],
  elemType: PhysicalType,
  arrayBytes: Uint8Array,
  arrayCount: number,
): { readonly filter: ScalarExpr; readonly usesInList: boolean } | null {
  if (rel.arrayKeys === undefined) return null;
  const prefixTuple = rel.keys[0] ?? [];
  const conjuncts = prefixConjuncts(rel, prefixTuple, indexColumnIds);
  const arrayColumn = keyColumn(rel, indexColumnIds[prefixTuple.length]);
  if (conjuncts === null || arrayColumn === null) return null;
  const arrayColType = arrayColumn.type;
  let usesInList = false;
  if (
    arrayCount > 0 &&
    arrayCount <= MAX_FALLBACK_IN_LIST_ELEMENTS &&
    (arrayColType.kind === "text" || arrayColType.kind === "bytes") &&
    arrayColType.kind === elemType.kind
  ) {
    const list: ScalarExpr[] = [];
    let totalBytes = 0;
    let supported = true;
    for (const item of arrayValueElements(elemType, arrayBytes, { begin: () => undefined })) {
      if (isArrayDecodeScratch(item)) {
        if (item.scratchBytes > 0) {
          supported = false;
          break;
        }
        continue;
      }
      if (item === null) continue;
      const lit = varlenLiteralVector(arrayColType, item);
      if (lit === null || totalBytes + lit.bytes > MAX_FALLBACK_IN_LIST_TOTAL_BYTES) {
        supported = false;
        break;
      }
      totalBytes += lit.bytes;
      list.push({ op: "literal", type: arrayColType, value: lit.vector });
    }
    if (supported && list.length > 0) {
      conjuncts.push({
        op: "inList",
        arg: arrayColumn,
        list,
        negated: false,
        collation: null,
        type: { kind: "bool" },
      });
      usesInList = true;
    }
  }
  if (!usesInList) {
    conjuncts.push({
      op: "call",
      fn: "array_any",
      args: [arrayColumn, rel.arrayKeys, EQ_TEXT_LITERAL],
      type: { kind: "bool" },
    });
  }
  const filter = conjunction(conjuncts);
  return filter === null ? null : { filter, usesInList };
}
export const indexFetchTarget = (cap: number) => Math.min(64 * 1024, batchTargetFor(cap, 4));
export function cursorMinimum(runtime: QueryRuntime, rel: IndexRel): number {
  const index = runtime.view.index(rel.tableId, rel.indexId);
  if (
    rel.op === "keyLookup" &&
    endsOf(rel) === undefined &&
    // Its list of keys may not have fitted: then it reads the whole index, not one key at a time.
    rel.nullArrayReadsAll !== true &&
    index.def.unique &&
    (rel.arrayKeys === undefined
      ? rel.keys.every((tuple) => tuple.length === index.def.columnIds.length)
      : (rel.keys[0]?.length ?? 0) + 1 === index.def.columnIds.length)
  ) {
    const pointMin = index.pointProbeMinimumBytes?.();
    if (pointMin !== null && pointMin !== undefined) return pointMin;
  }
  const plan =
    index.def.kind === "ordered"
      ? index.planRange?.({ lower: null, upper: null }, "asc")
      : index.planProbe?.(EMPTY);
  if (!plan) throw new TypeError("Native index has no bounded cursor plan");
  let min = plan.minimumBytes;
  if (rel.op === "keyLookup" && rel.fallbackRange !== undefined) {
    const fbIndex = runtime.view.index(rel.tableId, rel.fallbackRange.indexId);
    const fbPlan = fbIndex.planRange?.({ lower: null, upper: null }, "asc");
    if (fbPlan !== undefined && fbPlan.minimumBytes > min) min = fbPlan.minimumBytes;
  }
  return min;
}
/** The ends of its keys that `rel` reads, or undefined for all their rows. */
const endsOf = ({ ends }: IndexRel): KeyEnds | undefined =>
  ends !== undefined && observer?.ends?.(ends) !== false ? ends : undefined;
/** The entries of `key` that `rel` needs, those of its ends first when only they are used. */
function probeOf(index: IndexReader, rel: IndexRel, key: Uint8Array): IndexRangePlan {
  const ends = endsOf(rel);
  const plan =
    ends === undefined
      ? index.planProbe?.(key)
      : index.planRange?.(prefixRange(key), ends.descending ? "desc" : "asc");
  if (!plan) throw new TypeError("Native index has no probe cursor");
  return plan;
}
/** Whether `rel` reads the entries of a range from its upper end. */
const descends = (rel: Extract<IndexRel, { op: "indexRange" }>): boolean =>
  endsOf(rel)?.descending ?? rel.descending;
/** How a plan of one key or range of `rel` opens. */
function opening(rel: IndexRel): Pick<IndexRangeOpen, "first"> {
  const first = endsOf(rel);
  return first === undefined ? {} : { first };
}
/** The immutable plan owns IN-list metadata; execution compiles only one tuple at a time. */
export function indexTuples(rel: IndexRel): ReadonlyArray<readonly ScalarExpr[]> {
  if (rel.op === "keyLookup")
    return rel.arrayKeys === undefined ? rel.keys : [[...(rel.keys[0] ?? []), rel.arrayKeys]];
  return [rel.lower?.keys ?? [], rel.upper?.keys ?? []];
}
export function indexMetadata(rel: IndexRel): number {
  let arity = 0;
  for (const tuple of indexTuples(rel)) arity = Math.max(arity, tuple.length);
  if (rel.op === "keyLookup" && rel.fallbackRange !== undefined) {
    arity = Math.max(
      arity,
      rel.fallbackRange.lower?.keys.length ?? 0,
      rel.fallbackRange.upper?.keys.length ?? 0,
    );
  }
  return 32768 + 128 * arity;
}

const ONE_ROW_EMPTY_BATCH = { length: 1, columns: [], selection: null } as const;
const ONE_ROW_SELECTION = { length: 1, selection: null } as const;

/** One key tuple (literals, parameters, casts) encoded for an index probe; null if a part is
 * NULL. Its evaluation arena lives on `grant` only for this call. */
export function encodeIndexKey(
  tuple: readonly ScalarExpr[],
  context: CompileContext,
  grant: Grant,
  out: KeyBatch,
): Uint8Array | null {
  // Fast path: bare literals and bound parameters need no OutputArena or kernel compilation.
  let direct = true;
  for (const expr of tuple) {
    if (
      expr.op !== "literal" &&
      !(
        expr.op === "param" &&
        !context.params.pendingInitSlots?.has(expr.slot) &&
        context.params.slots[expr.slot] !== undefined
      )
    ) {
      direct = false;
      break;
    }
  }
  if (direct) {
    const specs = new Array<{ vector: FlatVector; direction: "asc"; nulls: "last" }>(tuple.length);
    for (let i = 0; i < tuple.length; i++) {
      const expr = tuple[i];
      if (expr === undefined) return null;
      const vector =
        expr.op === "literal"
          ? expr.value
          : expr.op === "param"
            ? context.params.slots[expr.slot]
            : undefined;
      if (vector === undefined || !isValidSlot(vector, 0)) return null;
      specs[i] = { vector, direction: "asc", nulls: "last" };
    }
    const result = encodeKeyBatch("equality", specs, ONE_ROW_SELECTION, out);
    if (!result.done) throw noRoom("index key", result.requiredBytes, "its bytes");
    return out.key(0);
  }
  const tupleArena = new OutputArena(grant, 1);
  let host: RowExpressionHost | null = null;
  try {
    host = new RowExpressionHost(tupleArena, { grow: grantGrow(grant) });
    const scope = { ...context, arena: tupleArena, input: [] };
    const columns = tuple.map((expr) =>
      compileExpr(expr, scope).evaluate(ONE_ROW_EMPTY_BATCH, null),
    );
    if (columns.some((column) => !isValidSlot(column, 0))) return null;
    const result = encodeKeyBatch(
      "equality",
      columns.map((vector) => ({ vector, direction: "asc" as const, nulls: "last" as const })),
      ONE_ROW_SELECTION,
      out,
    );
    if (!result.done) throw noRoom("index key", result.requiredBytes, "its bytes");
    return out.key(0);
  } catch (error) {
    if (error instanceof ExpressionMemoryError)
      throw new MemoryAdmissionError(
        "index key expression",
        Math.max(error.bytes, host?.consumeDenied() ?? 0),
        grant.held,
      );
    throw error;
  } finally {
    tupleArena.close();
  }
}

function readArrayVectorBytes(vector: Vector): Uint8Array | null {
  if (!isValidSlot(vector, 0)) return null;
  const [flat, slot] = slotOf(vector, 0);
  if (flat.data.layout !== "varlen") throw new TypeError("Array key must have varlen layout");
  return flat.data.bytes.subarray(flat.data.offsets[slot] ?? 0, flat.data.offsets[slot + 1] ?? 0);
}

/** Evaluates a dynamic `keyLookup.arrayKeys` expression once. Bare literals and bound parameters
 * borrow their existing varlen bytes without allocating an evaluation arena; casts own a returned
 * arena that the caller must close after finishing iteration. */
function evaluateArrayKey(
  expr: ScalarExpr,
  context: CompileContext,
  grant: Grant,
): { readonly bytes: Uint8Array | null; readonly arena: OutputArena | null } {
  if (expr.op === "literal") return { bytes: readArrayVectorBytes(expr.value), arena: null };
  if (
    expr.op === "param" &&
    !context.params.pendingInitSlots?.has(expr.slot) &&
    context.params.slots[expr.slot] !== undefined
  ) {
    const slotVector = context.params.slots[expr.slot];
    return {
      bytes: slotVector === undefined ? null : readArrayVectorBytes(slotVector),
      arena: null,
    };
  }
  const arrayArena = new OutputArena(grant, 1);
  let host: RowExpressionHost | null = null;
  try {
    host = new RowExpressionHost(arrayArena, { grow: grantGrow(grant) });
    const scope = { ...context, arena: arrayArena, input: [] };
    const vector = compileExpr(expr, scope).evaluate(ONE_ROW_EMPTY_BATCH, null);
    const bytes = readArrayVectorBytes(vector);
    if (bytes === null) {
      arrayArena.close();
      return { bytes: null, arena: null };
    }
    return { bytes, arena: arrayArena };
  } catch (error) {
    arrayArena.close();
    if (error instanceof ExpressionMemoryError)
      throw new MemoryAdmissionError(
        "index array key expression",
        Math.max(error.bytes, host?.consumeDenied() ?? 0),
        grant.held,
      );
    throw error;
  }
}

/** Encodes `[...prefix, element]` in equality-key layout directly into `writer` (reused per element). */
function writeArrayElementKey(
  writer: KeyWriter,
  prefix: Uint8Array | null,
  type: PhysicalType,
  element: ArrayElement,
): Uint8Array {
  writer.reset();
  writer.limit = Infinity;
  try {
    if (prefix !== null && prefix.length > 0) writer.fixed(prefix, 0, prefix.length);
    writer.byte(0x01);
    switch (type.kind) {
      case "bool":
        writer.byte(element === true ? 1 : 0);
        break;
      case "int32":
      case "date":
        writer.int32(element as number);
        break;
      case "int64":
      case "time":
      case "timestamp":
        writer.int64(element as bigint);
        break;
      case "float32":
      case "float64":
        writer.float(element as number);
        break;
      case "decimal": {
        const dec = element as Extract<ArrayElement, { readonly coefficient: bigint }>;
        if (dec.special !== undefined) writer.decimalSpecial(dec.special);
        else writer.decimal(dec.coefficient, dec.scale);
        break;
      }
      case "text":
      case "bytes":
      case "enum":
        writer.escaped(element as Uint8Array);
        break;
      case "uuid":
        writer.fixed(element as Uint8Array, 0, 16);
        break;
      case "interval": {
        const iv = element as Extract<ArrayElement, { readonly months: number }>;
        writer.interval(iv.months, iv.days, iv.micros);
        break;
      }
      default:
        throw new TypeError(`Unsupported array key type ${type.kind}`);
    }
  } catch (error) {
    if (error instanceof KeyWriterStop) throw noRoom("index key", error.requiredBytes, "its bytes");
    throw error;
  }
  return writer.view();
}

/** The grant label of a lookup's sizing pass (its cursors are the query's sizing cursors). */
export const LOOKUP_SIZING_LABEL = "index-lookup/sizing";
/** The grant label of the lookup's segment list, held until sizing finishes. */
export const LOOKUP_SEGMENTS_LABEL = "index-lookup/segments";

/**
 * The segments a point or range lookup reads, or null to size the whole source: more than
 * `bound` locators, or a sizing scratch the cap cannot hold (never a refusal below the cap).
 * It encodes the same keys and probes the same pinned view as execution, so execution's fetch
 * reads only these segments. One admission charges the key workspace with its locators (twice
 * the key minimum, as execution borrows a loan of that size), and the segment list (4 bytes a
 * locator). The scratch is released before this returns; the list's charge stays with the list
 * until the caller releases it after sizing.
 */
export function lookupSegments(
  runtime: QueryRuntime,
  plan: PhysicalPlan,
  rel: IndexRel,
  keyMinimum: number,
  bound: number = BATCH_ROWS,
  onOverflow?: (arrayCount: number) => void,
  onManyRows?: () => void,
): Promise<WindowSegments | null> {
  return trackSizing(
    runtime.signal,
    readLookup(runtime, plan, rel, keyMinimum, bound, onOverflow, onManyRows),
  ) as Promise<WindowSegments | null>;
}

/** The parameter slots `tuples` read. */
function keyParameterSlots(tuples: ReadonlyArray<readonly ScalarExpr[]>): Set<number> {
  const slots = new Set<number>();
  const visit = (node: unknown): void => {
    if (Array.isArray(node)) for (const item of node) visit(item);
    else if (typeof node === "object" && node !== null && !ArrayBuffer.isView(node)) {
      const expr = node as { op?: unknown; slot?: unknown };
      if (expr.op === "param" && typeof expr.slot === "number") slots.add(expr.slot);
      for (const [key, child] of Object.entries(node))
        if (key !== "type" && key !== "value") visit(child);
    }
  };
  visit(tuples);
  return slots;
}

/** `work`'s value, or null when binding or encoding the keys fails (execution raises it). */
async function orFallback<T>(work: () => MaybePromise<T>): Promise<T | null> {
  try {
    return await work();
  } catch {
    return null;
  }
}

async function readLookup(
  runtime: QueryRuntime,
  physical: PhysicalPlan,
  rel: IndexRel,
  keyMinimum: number,
  bound: number,
  onOverflow?: (arrayCount: number) => void,
  onManyRows?: () => void,
): Promise<WindowSegments | null> {
  // A preparation admission (exec/preparation.ts): it never waits while the query holds memory.
  const { governor } = runtime,
    signal = runtime.signal;
  const index = runtime.view.index(rel.tableId, rel.indexId);
  const isUniqueCompleteLookup =
    rel.op === "keyLookup" &&
    rel.arrayKeys === undefined &&
    endsOf(rel) === undefined &&
    index.def.unique &&
    rel.keys.every((tuple) => tuple.length === index.def.columnIds.length);
  const effectiveBound = isUniqueCompleteLookup
    ? Math.min(bound, Math.max(1, rel.keys.length))
    : bound;
  // One spare slot shows that the bound was exceeded.
  const locatorBytes = (effectiveBound + 1) * Float64Array.BYTES_PER_ELEMENT,
    // The segment list and the selected locators, both kept until sizing finishes.
    segmentBytes =
      effectiveBound * (Uint32Array.BYTES_PER_ELEMENT + Float64Array.BYTES_PER_ELEMENT);
  const pointMin =
    isUniqueCompleteLookup &&
    rel.keys.every((tuple) =>
      tuple.every(
        (expr) =>
          expr.op === "literal" ||
          (expr.op === "param" &&
            expr.type.kind !== "text" &&
            expr.type.kind !== "bytes" &&
            expr.type.kind !== "enum" &&
            expr.type.kind !== "decimal" &&
            expr.type.kind !== "json" &&
            expr.type.kind !== "array"),
      ),
    )
      ? (index.pointProbeMinimumBytes?.() ?? null)
      : null;
  const scratchBytes =
    pointMin !== null
      ? Math.min(2 * keyMinimum, Math.max(16 * 1024, pointMin + 16 * 1024)) + locatorBytes
      : 2 * keyMinimum + locatorBytes;
  if (scratchBytes + segmentBytes > governor.capBytes - governor.reserveBytes) return null;
  // An optional window: refused typed beside what the statement keeps (its wait carries the
  // statement's holdings), the plan reads without it.
  let admitted: readonly Grant[];
  try {
    admitted = await admitWorkingSet(governor, {
      label: "index-lookup/window",
      includesProgress: true,
      signal,
      grants: [
        { label: LOOKUP_SIZING_LABEL, minimumBytes: scratchBytes, spillable: false },
        { label: LOOKUP_SEGMENTS_LABEL, minimumBytes: segmentBytes, spillable: false },
      ],
    });
  } catch (error) {
    if (error instanceof MemoryAdmissionError) return null;
    throw error;
  }
  const [grant, held] = admitted;
  if (grant === undefined || held === undefined)
    throw new Error("lookup sizing did not receive its minimum");
  let kept = false;
  const keys = new KeyBatch(grant, Infinity);
  const arena = new OutputArena(grant, 1);
  try {
    if (!grant.allocate(locatorBytes) || !held.allocate(segmentBytes))
      throw new Error("lookup sizing did not receive its minimum");
    const out = new Float64Array(effectiveBound + 1);
    const list = new Uint32Array(effectiveBound);
    // Mutated by the cursor reads below.
    const state = { filled: 0, over: false };
    /** How many keys there are, when they, or the rows they find, are more than a scan is worth. */
    let overflowKeys = 0;
    // Parameters bind at reservation, after sizing: bind the ones the keys use here on the
    // scratch (freed with it). Others never reach a key: a wide value bound for another column
    // would take the scratch the range plan needs (`IndexRangePlan.open`).
    const used = keyParameterSlots(indexTuples(rel));
    const params =
      physical.parameters.length === 0
        ? { slots: [] }
        : await orFallback(() => ({
            slots: physical.parameters.map((type, slot) =>
              used.has(slot)
                ? bindParameter(type, runtime.request.parameters[slot] ?? null, slot, grant)
                : nullParameter(type),
            ),
          }));
    if (params === null) return null;
    const context: CompileContext = { arena, input: [], params };
    const encode = (tuple: readonly ScalarExpr[]) =>
      orFallback(() => ({ key: encodeIndexKey(tuple, context, grant, keys) }));
    const read = async (plan: IndexRangePlan, rowLimit: number = effectiveBound) => {
      // Sizing is optional: a range larger than the scratch sizes the whole source instead.
      if (grant.held - grant.allocated < plan.minimumBytes) {
        state.over = true;
        return;
      }
      const cursor = plan.open({ budget: grant, signal, ...opening(rel) });
      // Cancellation closes at once; the pending call still settles before release.
      let open = true;
      const close = () => {
        if (!open) return;
        open = false;
        cursor.close();
      };
      ownedSignal(signal).addEventListener("abort", close, { once: true });
      try {
        for (;;) {
          const cap = Math.min(effectiveBound, rowLimit) + 1;
          const count = await cursor.next(out.subarray(state.filled, cap));
          signal.throwIfAborted();
          if (!Number.isInteger(count) || count < 0 || count > cap - state.filled)
            throw new RangeError("invalid index cursor count");
          if (count === 0) return;
          for (let k = state.filled; k < state.filled + count && k < effectiveBound; k++)
            list[k] = locatorSegment(out[k] ?? -1);
          state.filled += count;
          if (state.filled > Math.min(effectiveBound, rowLimit)) {
            state.over = true;
            return;
          }
        }
      } finally {
        ownedSignal(signal).removeEventListener("abort", close);
        close();
      }
    };
    const expressions = indexTuples(rel);
    /** The most rows several keys may find: past it, execution scans every segment. */
    const severalRows = (table: { readonly liveRowCount: number }) =>
      Math.min(LOOKUP_BATCH_ROWS, lookupLimits(table.liveRowCount).rows);
    if (rel.op === "keyLookup" && rel.arrayKeys !== undefined) {
      const arrayExpr = rel.arrayKeys;
      if (arrayExpr.type.kind !== "array") return null;
      const elemType = arrayExpr.type.element;
      const prefixTuple = rel.keys[0];
      let prefix: Uint8Array | null = null;
      if (prefixTuple !== undefined && prefixTuple.length > 0) {
        const encoded = await encode(prefixTuple);
        if (encoded === null) return null;
        if (encoded.key !== null) prefix = Uint8Array.from(encoded.key);
      }
      const evaluated = await orFallback(() => evaluateArrayKey(arrayExpr, context, grant));
      if (evaluated === null) return null;
      let scratchHeld = 0;
      const releaseScratch = () => {
        if (scratchHeld > 0) {
          grant.free(scratchHeld);
          scratchHeld = 0;
        }
      };
      try {
        if (
          (prefixTuple === undefined || prefixTuple.length === 0 || prefix !== null) &&
          evaluated.bytes !== null
        ) {
          const arrayBytes = evaluated.bytes;
          const arrayCount = await orFallback(() => arrayValueCount(elemType, arrayBytes));
          if (arrayCount === null) return null;
          if (arrayCount > 0) {
            // Use the exact same liveRowCount thresholds as execution so sizing never narrows
            // segments for a query that will fall back to a full TableScan.
            const table = await orFallback(() =>
              runtime.view.table(rel.tableId, { budget: grant }),
            );
            if (table === null) return null;
            if (arrayCount > lookupLimits(table.liveRowCount).keys) {
              state.over = true;
              overflowKeys = arrayCount;
            } else {
              const iter = arrayValueElements(elemType, arrayBytes, {
                begin: () => undefined,
              });
              for (const item of iter) {
                if (taskClock.due()) await yieldTask();
                signal.throwIfAborted();
                if (isArrayDecodeScratch(item)) {
                  releaseScratch();
                  if (item.scratchBytes > 0) {
                    if (
                      grant.held - grant.allocated < item.scratchBytes ||
                      !grant.allocate(item.scratchBytes)
                    ) {
                      state.over = true;
                      break;
                    }
                    scratchHeld = item.scratchBytes;
                  }
                  continue;
                }
                if (item === null) {
                  releaseScratch();
                  continue;
                }
                const encodedKey = await orFallback(() =>
                  writeArrayElementKey(keys.writer, prefix, elemType, item),
                );
                releaseScratch();
                if (encodedKey === null) {
                  state.over = true;
                  break;
                }
                await read(probeOf(index, rel, encodedKey), severalRows(table));
                if (state.over) {
                  if (state.filled > severalRows(table)) overflowKeys = arrayCount;
                  break;
                }
              }
            }
          }
        }
      } finally {
        releaseScratch();
        evaluated.arena?.close();
      }
    } else if (rel.op === "keyLookup") {
      // Like execution, every key is validated before the first probe: a key that fails to bind
      // or cast leaves sizing to the whole source, and execution raises it before any probe.
      for (const tuple of expressions) {
        signal.throwIfAborted();
        if ((await encode(tuple)) === null) return null;
      }
      // More keys or rows than these are scanned for (`runIndexAccess`): that reads every segment.
      let most = bound;
      if (expressions.length > 1) {
        const table = await orFallback(() => runtime.view.table(rel.tableId, { budget: grant }));
        if (table === null || expressions.length > lookupLimits(table.liveRowCount).keys)
          return null;
        most = severalRows(table);
      }
      // Duplicate keys probe again and name the same segments; a NULL part probes nothing.
      for (const tuple of expressions) {
        signal.throwIfAborted();
        const encoded = await encode(tuple);
        if (encoded === null) return null;
        if (encoded.key === null) continue;
        await read(probeOf(index, rel, encoded.key), most);
        if (state.over) {
          if (expressions.length > 1 && state.filled > most) overflowKeys = expressions.length;
          break;
        }
      }
    } else {
      const lower = rel.lower === null ? { key: null } : await encode(expressions[0] ?? []);
      if (lower === null) return null;
      // The upper key is encoded into the same buffer: keep a copy of the lower one.
      const lowerKey = lower.key === null ? null : Uint8Array.from(lower.key);
      const upper = rel.upper === null ? { key: null } : await encode(expressions[1] ?? []);
      if (upper === null) return null;
      const upperKey = upper.key;
      if ((rel.lower === null || lowerKey !== null) && (rel.upper === null || upperKey !== null)) {
        const plan = index.planRange?.(
          {
            lower:
              lowerKey === null
                ? null
                : { kind: rel.lower?.inclusive ? "atLeast" : "after", key: lowerKey },
            upper:
              upperKey === null
                ? null
                : { kind: rel.upper?.inclusive ? "through" : "before", key: upperKey },
          },
          descends(rel) ? "desc" : "asc",
        );
        if (!plan) throw new TypeError("Native index has no range plan");
        await read(plan);
      }
    }
    if (state.over) {
      if (overflowKeys > 0) onOverflow?.(overflowKeys);
      if (state.filled >= BATCH_ROWS) onManyRows?.();
      return null;
    }
    // The selected locators, distinct and ascending, copied into the charged list.
    const filled = state.filled;
    const locators = new Float64Array(filled);
    let strictAsc = true;
    for (let k = 0; k < filled; k++) {
      const v = out[k] ?? 0;
      locators[k] = v;
      if (k > 0 && v <= (locators[k - 1] ?? 0)) strictAsc = false;
    }
    let rows = filled;
    if (!strictAsc) {
      locators.sort();
      rows = 0;
      for (let k = 0; k < filled; k++)
        if (k === 0 || locators[k] !== locators[k - 1]) locators[rows++] = locators[k] ?? 0;
    }
    // Distinct, ascending, in place inside the charged list.
    let distinct: number;
    if (filled === 0) {
      distinct = 0;
    } else {
      const firstSeg = list[0] ?? 0;
      let allSame = true;
      for (let k = 1; k < filled; k++) {
        if (list[k] !== firstSeg) {
          allSame = false;
          break;
        }
      }
      if (allSame) {
        distinct = 1;
      } else {
        const window = list.subarray(0, filled).sort();
        distinct = 0;
        for (let k = 0; k < filled; k++)
          if (k === 0 || window[k] !== window[k - 1]) window[distinct++] = window[k] ?? 0;
      }
    }
    let released = false;
    kept = true;
    return {
      segments: list.subarray(0, distinct),
      locators: locators.subarray(0, rows),
      release() {
        if (released) return;
        released = true;
        held.free(segmentBytes);
        held.close();
      },
    };
  } finally {
    keys.close();
    arena.close();
    if (grant.allocated > 0) grant.free(grant.allocated);
    grant.close();
    if (!kept) {
      if (held.allocated > 0) held.free(held.allocated);
      held.close();
    }
  }
}

/** Rows from which one selection scan is cheaper than reading each row on its own. */
const SELECTION_ROWS = 8;
/** The most output bytes a selection scan's batch aims at. */
const SELECTION_TARGET_BYTES = 256 * 1024;

/** Tests see the rows index reads take together, and may leave some to be read one at a time. */
export interface IndexReadObserver {
  /** How many of `rows` chosen rows to read by one scan. */
  take(rows: number): number;
  /** One scan read `rows` rows. */
  read(rows: number): void;
  /** `entries` were counted and their rows left unread, by a point count (fast-point.ts) or not. */
  counted?(entries: number, point: boolean): void;
  /** A scan of the table reads the rows in place of the index. */
  scanned?(): void;
  /** Only `ends` of a key or range are about to be read; false reads all of it. */
  ends?(ends: KeyEnds): boolean;
}
let observer: IndexReadObserver | null = null;
/** Test seam: see `IndexReadObserver`. */
export function observeIndexReads(to: IndexReadObserver | null): void {
  observer = to;
}
export function noteCounted(entries: number, point: boolean): void {
  observer?.counted?.(entries, point);
}

interface ExtraBudget {
  /** `grant` and the extra room as one account. */
  readonly budget: ByteBudget;
  close(): void;
}

/**
 * Room beside `grant` for steps larger than the one it was admitted for, or null when the cap has
 * none free now. Never waits.
 */
function admitExtra(
  runtime: QueryRuntime,
  grant: Grant,
  label: string,
  bytes: number,
): ExtraBudget | null {
  const extra = runtime.governor.tryAdmit({
    label: `query#${String(runtime.request.queryId)}/${label}`,
    minimumBytes: bytes,
    spillable: false,
  });
  if (extra === null) return null;
  runtime.keep(extra);
  let primaryCharged = 0;
  return {
    budget: {
      allocate(need: number): boolean {
        if (need <= 0) return true;
        if (extra.allocate(need)) return true;
        if (grant.allocate(need)) {
          primaryCharged += need;
          return true;
        }
        const extraRoom = Math.max(0, extra.held - extra.allocated);
        const primaryRoom = Math.max(0, grant.held - grant.allocated);
        if (extraRoom + primaryRoom < need) return false;
        const takeExtra = Math.min(extraRoom, need);
        const takePrimary = need - takeExtra;
        if (takeExtra > 0 && !extra.allocate(takeExtra)) return false;
        if (takePrimary > 0 && !grant.allocate(takePrimary)) {
          if (takeExtra > 0) extra.free(takeExtra);
          return false;
        }
        primaryCharged += takePrimary;
        return true;
      },
      free(freed: number): void {
        // Free primary grant bytes first so any progress loan on `grant` stays repayable.
        const fromPrimary = Math.min(freed, primaryCharged, grant.allocated);
        if (fromPrimary > 0) {
          grant.free(fromPrimary);
          primaryCharged -= fromPrimary;
        }
        const fromExtra = Math.min(freed - fromPrimary, extra.allocated);
        if (fromExtra > 0) extra.free(fromExtra);
      },
    },
    close() {
      if (extra.allocated > 0) extra.free(extra.allocated);
      extra.close();
    },
  };
}

/** Input locators are unique and sorted, or belong to one cursor (one row per index tuple).
 * With room beside its one-row step, a batch of them is read by one scan in storage order (no plan
 * relies on key order here); else each row or run of neighbours on its own. Either way at most one
 * physical read borrow is held through downstream readiness. */
class IndexFetch implements Operator {
  readonly #locator;
  #table: TableSnapshot | null = null;
  #scan: TableScan | null = null;
  #pending: Promise<void> = Promise.resolve();
  #last = -1;
  /** Room for selection scans, kept between batches. */
  #extra: ExtraBudget | null = null;
  /** The batch's locators to read, distinct and ascending (charged to `#extra`). */
  #chosen: Float64Array | null = null;
  /** False once a selection scan met pages its room does not hold: rows come one at a time. */
  #selecting = true;
  constructor(
    readonly runtime: QueryRuntime,
    readonly rel: IndexRel,
    readonly grant: Grant,
    readonly context: CompileContext,
    readonly sink: Operator,
    readonly unique: boolean,
    /** Rows already read, when two keys may name one row; null when no row comes twice. */
    public seen: ModifyTargetSet | null,
    readonly stopped: () => boolean,
    readonly canStop: boolean,
    readonly rowsNeeded?: () => number,
  ) {
    this.#locator = context.arena.flat({ kind: "locator", tableId: rel.tableId }).vector;
  }
  push(batch: Batch, transfer?: Transfer): "blocked" {
    this.#pending = this.#read(batch).finally(() => transfer?.release());
    return "blocked";
  }
  ready() {
    return this.#pending;
  }
  get closed() {
    return this.#pending.catch(() => undefined);
  }
  #checkPin(): void {
    if (this.runtime.view.released) throw new SnapshotReleasedError();
  }
  async #readMemoryRowDirect(
    source: MemorySegment,
    position: number,
    colIds: readonly number[],
    pages: SpaceReader,
    outputs: MemoryOutputs,
    memo: ReaderMemo | null,
    vectors: Vector[],
    targetBytes: number,
  ): Promise<readonly Vector[] | null> {
    if (colIds.length === 0) return vectors;
    const chunk = Math.floor(position / MEMORY_CHUNK_ROWS);
    const row = position % MEMORY_CHUNK_ROWS;
    const plain: MemoryReadContext = {
      pages,
      budget: this.grant,
      signal: this.runtime.signal,
    };
    const readOnce = async (ctx: MemoryReadContext): Promise<readonly Vector[] | null> => {
      if (source.readRow !== undefined) {
        const pending = source.readRow(
          { columns: colIds, chunk, startRow: row, maxRows: 1, targetBytes },
          ctx,
          (needs) => outputs.prepare(needs),
        );
        const results = isPromise(pending) ? await pending : pending;
        if (results?.length !== colIds.length) return null;
        for (let c = 0; c < colIds.length; c++) {
          const result = results[c];
          if (result?.firstRow !== row || result.rowCount !== 1) return null;
          vectors[c] = result.vector;
        }
        return vectors;
      }
      const pending = source.readHint(
        { columns: colIds, chunk, startRow: row, maxRows: 1, targetBytes },
        ctx,
      );
      const hint = isPromise(pending) ? await pending : pending;
      if (hint.rowCount !== 1) return null;
      const out = outputs.prepare(hint.outputs);
      for (let c = 0; c < colIds.length; c++) {
        const target = out[c];
        if (target === undefined) return null;
        const read = source.chunk(colIds[c] ?? -1, chunk, target, row, { hint, context: ctx });
        const result = isPromise(read) ? await read : read;
        if (result.firstRow !== row || result.rowCount !== 1) return null;
        vectors[c] = result.vector;
      }
      return vectors;
    };
    if (memo === null || memo.closed) return readOnce(plain);
    try {
      return await readOnce({ ...plain, readers: memo });
    } catch (error) {
      if (error instanceof MemoDeclinedError) {
        memo.close();
        return readOnce(plain);
      }
      throw error;
    }
  }
  #releaseMemoryFetch(state: {
    memOutputs: MemoryOutputs | null;
    memMemo: ReaderMemo | null;
  }): void {
    state.memOutputs?.close();
    state.memOutputs = null;
    state.memMemo?.close();
    state.memMemo = null;
  }
  #releaseGroupScan(groupScanState: { scan: TableScan | null }): void {
    const existing = groupScanState.scan;
    if (existing !== null) {
      existing.abort();
      if (this.#scan === existing) this.#scan = null;
      groupScanState.scan = null;
    }
  }
  /**
   * Fast reusable direct point-read for memory segments (avoids per-row `new TableScan()` and
   * `BATCH_ROWS`-sized `#memoryBuffers` allocations). Releases any open group scan before
   * charging `memOutputs`/`memMemo`, and releases `memOutputs`/`memMemo` before returning `false`
   * to fall through to `TableScan`, so `this.grant` never holds both paths simultaneously.
   */
  async #tryReadMemoryRow(
    table: TableSnapshot,
    source: MemorySegment,
    position: number,
    locator: number,
    colIds: readonly number[],
    pages: SpaceReader,
    targetBytes: number,
    state: {
      colTypes: PhysicalType[] | null;
      memOutputs: MemoryOutputs | null;
      memMemo: ReaderMemo | null;
      memVectors: Vector[] | null;
    },
    groupScanState: { scan: TableScan | null },
  ): Promise<boolean> {
    this.#releaseGroupScan(groupScanState);
    if (state.colTypes === null) {
      state.colTypes = colIds.map((id) => {
        const def = table.columns.find((c) => c.id === id);
        if (def === undefined) throw new RangeError(`Column ${String(id)} is not in the table`);
        return def.type;
      });
      state.memVectors = new Array<Vector>(colIds.length);
    }
    if (colIds.length > 0 && state.memOutputs === null) {
      try {
        state.memOutputs = new MemoryOutputs(state.colTypes, this.grant);
        state.memMemo = new ReaderMemo(this.grant, this.runtime.signal);
      } catch (error) {
        if (readRefused(error) || error instanceof MemoryAdmissionError) {
          this.#releaseMemoryFetch(state);
          return false;
        }
        throw error;
      }
    }
    if (colIds.length > 0 && (state.memOutputs === null || state.memVectors === null)) {
      this.#releaseMemoryFetch(state);
      return false;
    }
    let direct: readonly Vector[] | null;
    try {
      direct =
        colIds.length === 0
          ? (state.memVectors ?? [])
          : state.memOutputs !== null && state.memVectors !== null
            ? await this.#readMemoryRowDirect(
                source,
                position,
                colIds,
                pages,
                state.memOutputs,
                state.memMemo,
                state.memVectors,
                targetBytes,
              )
            : null;
    } catch (error) {
      if (readRefused(error) || error instanceof MemoryAdmissionError) {
        this.#releaseMemoryFetch(state);
        return false;
      }
      throw error;
    }
    if (direct === null) {
      this.#releaseMemoryFetch(state);
      return false;
    }
    this.#last = locator;
    let output: Batch = { length: 1, columns: direct, selection: null };
    if (this.rel.emitLocator) {
      const data = this.#locator.data;
      if (data.layout !== "f64") throw new TypeError("Index locator output layout");
      data.values[0] = locator;
      this.#locator.length = 1;
      output = { length: 1, columns: [...direct, this.#locator], selection: null };
    }
    await pushAndWait(this.sink, output);
    if (taskClock.due()) await yieldTask();
    return true;
  }
  /**
   * Reads a contiguous locator run via a reusable `group` `TableScan` or a one-row fallback
   * memory `TableScan`. Always releases any direct memory fetch buffers first so `this.grant`
   * never double-charges both fetch paths.
   */
  async #readLocatorRun(
    table: TableSnapshot,
    source: Segment,
    position: number,
    locator: number,
    length: number,
    colIds: readonly number[],
    pages: SpaceReader,
    directories: ReturnType<typeof directoryCacheFor>,
    targetBytes: number,
    remainingRef: { value: number },
    memState: { memOutputs: MemoryOutputs | null; memMemo: ReaderMemo | null },
    groupScanState: { scan: TableScan | null },
  ): Promise<boolean> {
    this.#releaseMemoryFetch(memState);
    remainingRef.value = length;

    let scan: TableScan;
    let reusableGroupScan = false;
    if (source.kind === "group") {
      const existing = groupScanState.scan;
      if (existing?.retargetLocatorRun(source, position, position + length) === true) {
        scan = existing;
        reusableGroupScan = true;
      } else {
        this.#releaseGroupScan(groupScanState);
        groupScanState.scan = new TableScan({
          table,
          locatorRun: { group: source, from: position, to: position + length },
          columns: colIds,
          filter: null,
          emitLocator: false,
          pages,
          ...(directories === undefined ? {} : { directories }),
          reads: this.runtime.request.reads,
          budget: this.grant,
          context: this.context,
          targetBytes,
          boundedMemory: true,
          rowsNeeded: () =>
            this.rowsNeeded !== undefined
              ? Math.min(remainingRef.value, this.rowsNeeded())
              : this.canStop
                ? 1
                : remainingRef.value,
          loans: { borrow: (bytes) => this.grant.borrow(bytes, this.runtime.signal) },
        });
        scan = groupScanState.scan;
        reusableGroupScan = true;
      }
    } else {
      this.#releaseGroupScan(groupScanState);
      scan = new TableScan({
        table: {
          tableId: table.tableId,
          schemaVersion: table.schemaVersion,
          columns: table.columns,
          segments: [selectedSegment(source, 0, new Uint16Array([position]))],
          liveRowCount: 1,
        },
        columns: colIds,
        filter: null,
        emitLocator: false,
        pages,
        ...(directories === undefined ? {} : { directories }),
        reads: this.runtime.request.reads,
        budget: this.grant,
        context: this.context,
        targetBytes,
        boundedMemory: true,
        rowsNeeded: () => 1,
        loans: { borrow: (bytes) => this.grant.borrow(bytes, this.runtime.signal) },
      });
    }
    this.#scan = scan;
    try {
      for (let n = 0; n < length;) {
        if (n > 0) {
          this.runtime.signal.throwIfAborted();
          if (this.stopped()) return false;
          this.#checkPin();
        }
        if (this.rowsNeeded?.() === 0) return false;
        remainingRef.value = length - n;
        let item = await scan.next();
        // A selected memory position can lie after several byte-bounded prefixes.
        // Empty prefixes still made physical progress; only source end omits a row.
        while (item && (item.batch.selection?.count ?? item.batch.length) === 0) {
          item.transfer?.release();
          item = await scan.next();
        }
        const got = item ? (item.batch.selection?.count ?? item.batch.length) : 0;
        if (!item || got < 1 || got > remainingRef.value)
          throw new RangeError("Index omitted physical row");
        this.#last = locator + n + got - 1;
        try {
          let output = item.batch;
          if (this.rel.emitLocator) {
            const data = this.#locator.data;
            if (data.layout !== "f64") throw new TypeError("Index locator output layout");
            const selRows = output.selection?.rows ?? null;
            for (let i = 0; i < got; i++)
              data.values[selRows === null ? i : (selRows[i] ?? 0)] = locator + n + i;
            this.#locator.length = output.length;
            output = { ...output, columns: [...output.columns, this.#locator] };
          }
          await pushAndWait(this.sink, output);
        } finally {
          item.transfer?.release();
        }
        n += got;
      }
      return true;
    } finally {
      if (!reusableGroupScan) {
        scan.abort();
        if (this.#scan === scan) this.#scan = null;
      }
    }
  }
  #releaseExtra(): void {
    this.#extra?.close();
    this.#extra = null;
    this.#chosen = null;
  }
  /** Room for a batch: its locators and positions, page buffers and `SELECTION_TARGET_BYTES`. */
  #admitSelection(): Float64Array | null {
    if (this.#chosen !== null) return this.#chosen;
    const target = this.#selectionTarget();
    this.#extra ??= admitExtra(
      this.runtime,
      this.grant,
      `index-rows#${String(this.rel.id)}`,
      3 * target + 32 * BATCH_ROWS,
    );
    if (this.#extra?.budget.allocate(8 * BATCH_ROWS) !== true) {
      this.#releaseExtra();
      return null;
    }
    return (this.#chosen = new Float64Array(BATCH_ROWS));
  }
  #selectionTarget(): number {
    const cap = this.runtime.governor.capBytes;
    return Math.min(SELECTION_TARGET_BYTES, batchTargetFor(cap, 8));
  }
  /**
   * The batch's distinct unseen locators, ascending in `#chosen`; their count, or -1 when they
   * have to be read one at a time: too few of them, or no room.
   */
  async #choose(batch: Batch, values: Float64Array, count: number): Promise<number> {
    if (count < SELECTION_ROWS || !this.#selecting) return -1;
    const chosen = this.#admitSelection();
    if (chosen === null) return -1;
    let length = 0;
    let ascending = true;
    for (let k = 0; k < count; k++) {
      const locator = values[batch.selection?.rows[k] ?? k] ?? -1;
      if (this.unique && locator === this.#last) continue;
      const repeated = this.seen?.testAndSet(this.rel.tableId, locator) ?? false;
      if (typeof repeated === "boolean" ? repeated : await repeated) continue;
      if (length > 0 && locator < (chosen[length - 1] ?? 0)) ascending = false;
      this.#last = locator;
      chosen[length++] = locator;
    }
    if (!ascending) chosen.subarray(0, length).sort();
    return length;
  }
  /**
   * Reads `count` ascending, distinct locators: each page once, in batches. Returns how many it
   * read: fewer than `count` when the rest needs more room than a selection scan has.
   */
  async #readSelection(
    table: TableSnapshot,
    values: Float64Array,
    count: number,
    directories: ReturnType<typeof directoryCacheFor>,
    pages: SpaceReader,
  ): Promise<number> {
    const budget = this.#extra?.budget ?? this.grant;
    let segmentCount = 0;
    for (let k = 0, last = -1; k < count; k++) {
      const index = locatorSegment(values[k] ?? -1);
      if (index !== last) segmentCount++;
      last = index;
    }
    const scratch = 2 * count + segmentCount * 8 * OBJECT_OVERHEAD_BYTES;
    if (!budget.allocate(scratch)) return 0;
    try {
      const segments: Segment[] = [];
      for (let from = 0; from < count;) {
        const index = locatorSegment(values[from] ?? -1);
        const source = table.segments[index];
        let to = from + 1;
        while (to < count && locatorSegment(values[to] ?? -1) === index) to++;
        const positions = new Uint16Array(to - from);
        for (let k = from; k < to; k++) positions[k - from] = locatorPosition(values[k] ?? -1);
        if (!source || (positions[positions.length - 1] ?? 0) >= source.rowCount)
          throw new RangeError("Index locator outside snapshot");
        segments.push(selectedSegment(source, segments.length, positions));
        from = to;
      }
      const demand = this.rowsNeeded;
      const scan = new TableScan({
        table: {
          tableId: table.tableId,
          schemaVersion: table.schemaVersion,
          columns: table.columns,
          segments,
          liveRowCount: count,
        },
        columns: this.rel.columns,
        filter: null,
        emitLocator: false,
        pages,
        ...(directories === undefined ? {} : { directories }),
        reads: this.runtime.request.reads,
        budget,
        admitAhead: this.runtime.admitAhead,
        context: this.context,
        targetBytes: this.#selectionTarget(),
        boundedMemory: true,
        singleRows: true,
        ...(demand === undefined ? {} : { rowsNeeded: demand }),
        loans: { borrow: (bytes) => this.grant.borrow(bytes, this.runtime.signal) },
        retire: (work) => {
          trackSizing(this.runtime.signal, work);
        },
      });
      this.#scan = scan;
      try {
        for (let at = 0; at < count;) {
          this.runtime.signal.throwIfAborted();
          if (this.stopped() || demand?.() === 0) return count;
          this.#checkPin();
          let item;
          try {
            item = await scan.next();
          } catch (error) {
            if (readRefused(error) || error instanceof MemoryAdmissionError) return at;
            throw error;
          }
          if (item === null) throw new RangeError("Index omitted physical row");
          try {
            const got = item.batch.selection?.count ?? item.batch.length;
            if (got === 0) continue;
            let output = item.batch;
            if (this.rel.emitLocator) {
              const data = this.#locator.data;
              if (data.layout !== "f64") throw new TypeError("Index locator output layout");
              for (let k = 0; k < got; k++)
                data.values[output.selection?.rows[k] ?? k] = values[at + k] ?? -1;
              this.#locator.length = output.length;
              output = { ...output, columns: [...output.columns, this.#locator] };
            }
            at += got;
            await pushAndWait(this.sink, output);
          } finally {
            item.transfer?.release();
          }
        }
      } finally {
        scan.close();
        this.#scan = null;
      }
      return count;
    } finally {
      budget.free(scratch);
    }
  }
  /** Rows of no columns: the index's entries are the visible rows, so none has to be read. */
  async #count(batch: Batch, values: Float64Array): Promise<void> {
    const count = batch.selection?.count ?? batch.length;
    let length = 0;
    for (let k = 0; k < count; k++) {
      const locator = values[batch.selection?.rows[k] ?? k] ?? -1;
      if (this.unique && locator === this.#last) continue;
      const repeated = this.seen?.testAndSet(this.rel.tableId, locator) ?? false;
      if (typeof repeated === "boolean" ? repeated : await repeated) continue;
      this.#last = locator;
      length++;
    }
    await this.pushRows(length);
  }
  /** `length` rows of no columns, whose entries were counted. */
  async pushRows(length: number): Promise<void> {
    this.runtime.signal.throwIfAborted();
    noteCounted(length, false);
    if (length === 0 || this.stopped()) return;
    this.#checkPin();
    await pushAndWait(this.sink, { length, columns: [], selection: null });
  }
  async #read(batch: Batch): Promise<void> {
    const input = batch.columns[0];
    if (input?.form !== "flat" || input.data.layout !== "f64")
      throw new TypeError("Index locator layout");
    if (this.rel.columns.length === 0 && this.rel.emitLocator !== true)
      return this.#count(batch, input.data.values);
    this.#table ??= await this.runtime.table(this.rel.tableId, this.grant);
    const table = this.#table;
    const directories = directoryCacheFor(this.runtime.view.pages);
    const pages = this.runtime.readPages(this.runtime.view.pages);
    const targetBytes = indexFetchTarget(this.runtime.governor.capBytes);
    let count = batch.selection?.count ?? batch.length;
    let { values } = input.data;
    let rows = batch.selection?.rows ?? null;
    const chosen = await this.#choose(batch, values, count);
    const selected = chosen >= 0 ? this.#chosen : null;
    if (selected !== null) {
      const together = observer?.take(chosen) ?? chosen;
      const done = await this.#readSelection(table, selected, together, directories, pages);
      observer?.read(done);
      if (done === chosen) return;
      this.#selecting = false;
      values = selected.subarray(done, chosen);
      rows = null;
      count = chosen - done;
    }
    const colIds = this.rel.columns;
    const memState = {
      colTypes: null as PhysicalType[] | null,
      memOutputs: null as MemoryOutputs | null,
      memMemo: null as ReaderMemo | null,
      memVectors: null as Vector[] | null,
    };
    const groupScanState: { scan: TableScan | null } = { scan: null };
    const remainingRef = { value: 0 };
    try {
      for (let k = 0; k < count; k++) {
        this.runtime.signal.throwIfAborted();
        if (this.stopped()) return;
        const locator = values[rows?.[k] ?? k] ?? -1;
        // Chosen locators are already distinct and marked as seen.
        if (selected === null) {
          if (this.unique && locator === this.#last) continue;
          const repeated = this.seen?.testAndSet(this.rel.tableId, locator) ?? false;
          if (typeof repeated === "boolean" ? repeated : await repeated) continue;
        }
        this.runtime.signal.throwIfAborted();
        this.#checkPin();
        const source = table.segments[locatorSegment(locator)];
        const position = locatorPosition(locator);
        if (!source || position >= source.rowCount)
          throw new RangeError("Index locator outside snapshot");

        if (source.kind === "memory") {
          if (this.rowsNeeded?.() === 0) return;
          if (
            await this.#tryReadMemoryRow(
              table,
              source,
              position,
              locator,
              colIds,
              pages,
              targetBytes,
              memState,
              groupScanState,
            )
          ) {
            continue;
          }
        }

        // Look only at the borrowed locator vector. Never read a row ahead of downstream demand,
        // cross a group, bridge a gap, or bypass the spillable duplicate check.
        let length = 1;
        if (source.kind === "group" && this.seen === null)
          while (
            k + length < count &&
            position + length < source.rowCount &&
            values[rows?.[k + length] ?? k + length] === locator + length
          )
            length++;

        if (
          !(await this.#readLocatorRun(
            table,
            source,
            position,
            locator,
            length,
            colIds,
            pages,
            directories,
            targetBytes,
            remainingRef,
            memState,
            groupScanState,
          ))
        ) {
          return;
        }
        k += length - 1;
      }
    } finally {
      this.#releaseGroupScan(groupScanState);
      this.#scan = null;
      this.#releaseMemoryFetch(memState);
      if (selected !== null) this.#releaseExtra();
    }
  }
  finish() {
    this.#releaseExtra();
    return this.sink.finish();
  }
  abort(reason: unknown): void {
    this.#scan?.abort();
    this.sink.abort(reason);
  }
  close(): void {
    this.#releaseExtra();
    this.#table = null;
  }
}
export async function runIndexAccess(
  runtime: QueryRuntime,
  rel: IndexRel,
  sink: Operator,
  minimum: number,
  keyIdentity: OperatorIdentity,
  keyMinimum: number,
  keyBudget: () => MaybePromise<Grant>,
  trackLocators: boolean,
  sortIdentity: OperatorIdentity | null,
  sortMinimum: number,
  stopped: () => boolean,
  canStop = true,
  rowsNeeded?: () => number,
  fallbackTargetBytes: number = indexFetchTarget(runtime.governor.capBytes),
  preprobedOverflow?: number,
  preprobedLocators?: Float64Array,
  /** Whether memory was reserved for a scan in place of the lookup. */
  mayScan = false,
  /** The rows of a page of the range, when only those are needed (ordered-page.ts). */
  pageOf?: (table: TableSnapshot) => Promise<Float64Array | null>,
  /** What a scan must read of the table when only a page is needed: another index may have it. */
  scanned?: (table: TableSnapshot) => MaybePromise<TableSnapshot>,
): Promise<void> {
  const grant = await runtime.admit(`${rel.op}#${String(rel.id)}`, minimum, true, rel);
  const arena = new OutputArena(grant, BATCH_ROWS);
  runtime.dispose(() => arena.close());
  const context: CompileContext = {
    arena,
    input: rel.output.slice(0, rel.columns.length).map((c) => c.type),
    params: runtime.params,
    resolveInitPlan: (slot) => runtime.resolveInitPlan(slot),
    sequences: runtime.request.sequences,
    sequenceSession: runtime.request.sequenceSession,
    recordSequenceLsn: (lsn) => runtime.recordSequenceLsn(lsn),
  };
  let pipelined = false;
  const startPipeline = () => {
    if (!pipelined) {
      pipelined = true;
      runtime.pipeline();
    }
  };
  const scanOnly = rel.scanOnly ?? [];
  const runArrayFallbackScan = async (
    whole: TableSnapshot,
    fallbackFilter: ScalarExpr | null,
    filterCacheBytes: number,
    abortSinkOnCancel: boolean,
  ): Promise<boolean> => {
    const table = (await scanned?.(whole)) ?? whole;
    const scanGrant = runtime.governor.tryAdmit({
      label: `query#${String(runtime.request.queryId)}/keyLookup-filter#${String(rel.id)}`,
      minimumBytes: filterCacheBytes,
      spillable: false,
    });
    if (scanGrant === null) return false;
    runtime.keep(scanGrant);
    // Keep `indexFetchTarget` as the query's fixed admission floor; request wider batch-target
    // headroom opportunistically via non-blocking `tryAdmit` so tight-cap DML never fails
    // admission while normal-cap scans avoid 64 KiB batch splitting.
    const baseTarget = indexFetchTarget(runtime.governor.capBytes);
    const desiredTarget = Math.max(baseTarget, fallbackTargetBytes);
    const extraTarget = desiredTarget - baseTarget;
    const extra =
      extraTarget > 0
        ? admitExtra(runtime, grant, `keyLookup-batch#${String(rel.id)}`, 2 * extraTarget)
        : null;
    const targetBytes = extra !== null ? desiredTarget : baseTarget;
    const scanBudget: ByteBudget = extra?.budget ?? grant;
    startPipeline();
    observer?.scanned?.();
    const scanArena = new OutputArena(scanGrant, BATCH_ROWS);
    const scanContext: CompileContext = {
      ...context,
      arena: scanArena,
      input: [...context.input, ...scanOnly.map(({ type }) => type)],
    };
    const directories = directoryCacheFor(runtime.view.pages);
    let fallbackScan: TableScan | null = null;
    try {
      const scan = new TableScan({
        table,
        pages: runtime.readPages(runtime.view.pages),
        reads: runtime.request.reads,
        ...(directories === undefined
          ? {}
          : { directories, directoryOnce: !runtime.sourceRetains(rel.id) }),
        budget: scanBudget,
        admitAhead: runtime.admitAhead,
        columns: [...rel.columns, ...scanOnly.map(({ id }) => id)],
        filter: fallbackFilter,
        emitLocator: rel.emitLocator === true,
        context: scanContext,
        loans: { borrow: (bytes) => grant.borrow(bytes, runtime.signal) },
        retire: (work) => {
          trackSizing(runtime.signal, work);
        },
        targetBytes,
        boundedMemory: true,
        ...(rowsNeeded === undefined ? {} : { rowsNeeded }),
      });
      fallbackScan = scan;
      runtime.onAbort((reason) => {
        scan.abort();
        if (abortSinkOnCancel) sink.abort(reason);
      });
      for (;;) {
        runtime.signal.throwIfAborted();
        if (stopped()) break;
        const item = await scan.next();
        if (item === null) break;
        try {
          if ((item.batch.selection?.count ?? item.batch.length) > 0) {
            const { batch } = item;
            await pushAndWait(
              sink,
              scanOnly.length === 0
                ? batch
                : {
                    ...batch,
                    columns: [
                      ...batch.columns.slice(0, rel.columns.length),
                      ...batch.columns.slice(rel.columns.length + scanOnly.length),
                    ],
                  },
            );
          }
        } finally {
          item.transfer?.release();
        }
      }
      return true;
    } finally {
      fallbackScan?.abort();
      scanArena.close();
      scanGrant.close();
      extra?.close();
    }
  };

  /** The rows its consumer may still take; 0 when it can stop at any and says no more. */
  const wantedRows = () => rowsNeeded?.() ?? (canStop ? 0 : Infinity);
  // When optional sizing already proved that a bare literal/parameter `= ANY(...)` overflows
  // `lookupLimits`, run the vectorized fallback scan directly without admitting key/sort
  // workspaces or re-probing the index.
  if (
    preprobedOverflow !== undefined &&
    rel.op === "keyLookup" &&
    rel.arrayKeys !== undefined &&
    (rel.keys[0]?.length ?? 0) === 0 &&
    rel.arrayKeys.type.kind === "array" &&
    (rel.arrayKeys.op === "literal" ||
      (rel.arrayKeys.op === "param" &&
        !runtime.params.pendingInitSlots?.has(rel.arrayKeys.slot) &&
        runtime.params.slots[rel.arrayKeys.slot] !== undefined))
  ) {
    const arrayVector =
      rel.arrayKeys.op === "literal"
        ? rel.arrayKeys.value
        : runtime.params.slots[rel.arrayKeys.slot];
    const arrayBytes = arrayVector === undefined ? null : readArrayVectorBytes(arrayVector);
    if (arrayBytes !== null) {
      const elemType = rel.arrayKeys.type.element;
      const index = runtime.view.index(rel.tableId, rel.indexId);
      const table = await runtime.table(rel.tableId, grant);
      const built = buildArrayFallbackFilter(
        rel,
        index.def.columnIds,
        elemType,
        arrayBytes,
        preprobedOverflow,
      );
      const filterCacheBytes =
        (built?.usesInList === true ? 0 : Math.max(64, arrayBytes.byteLength * 4) * 2) +
        BATCH_ROWS * 32 +
        65_536;
      const maxFallbackBytes = Math.floor(
        (runtime.governor.capBytes - runtime.governor.reserveBytes) / 4,
      );
      const limits = lookupLimits(table.liveRowCount);
      // Few enough keys, whose rows are too many: a page of them is still found sooner by index.
      const limitFavorsStreaming =
        preprobedOverflow <= limits.keys
          ? wantedRows() <= limits.rows
          : canStop && wantedRows() <= 16 && streamsKeys(preprobedOverflow, table.liveRowCount);
      if (
        built !== null &&
        filterCacheBytes <= maxFallbackBytes &&
        !limitFavorsStreaming &&
        (await runArrayFallbackScan(table, built.filter, filterCacheBytes, true))
      ) {
        try {
          await sink.finish();
        } finally {
          arena.retireVarlen();
        }
        return;
      }
    }
  }
  // When optional sizing already found a lookup's few rows on the same pinned snapshot, they are
  // read without probing the index a second time: its locators are sorted and distinct. A page of
  // the range is likewise a few known rows.
  const known = (await pageOf?.(await runtime.table(rel.tableId, grant))) ?? preprobedLocators;
  if (known !== undefined && known.length <= BATCH_ROWS) {
    const fetch = new IndexFetch(
      runtime,
      rel,
      grant,
      context,
      sink,
      true,
      null,
      stopped,
      canStop,
      rowsNeeded,
    );
    runtime.onAbort((reason) => fetch.abort(reason));
    runtime.dispose(() => fetch.close());
    runtime.dispose(() => fetch.closed);
    startPipeline();
    try {
      runtime.signal.throwIfAborted();
      if (known.length > 0 && !stopped()) {
        const vector = arena.flat(LOCATOR).vector;
        if (vector.data.layout !== "f64") throw new TypeError("Cursor output layout");
        vector.data.values.set(known);
        vector.length = known.length;
        await pushAndWait(fetch, {
          length: known.length,
          selection: null,
          columns: [vector],
        });
      }
      await fetch.finish();
    } finally {
      arena.retireVarlen();
    }
    return;
  }
  const keyGrant = await keyBudget();
  const keyCredit = keyGrant.held;
  let keysGrew = false;
  let keyLoan: Loan | null = null;
  const keyScratch = new OutputArena(keyGrant, 1);
  const keys: KeyBatch[] = [];
  let keysClosed = false;
  const closeKeys = () => {
    if (keysClosed) return;
    keysClosed = true;
    for (const key of keys) key.close();
    keyScratch.close();
    keyLoan?.repay();
    if (keysGrew) releaseIdle(keyGrant, keyCredit);
  };
  runtime.dispose(closeKeys);
  // As much of its room as the reservation has: a step that needs more asks for it (`growKeys`).
  const keyBytes = keyMinimum + runtime.operatorLoanBytes(keyIdentity);
  keyLoan = await keyGrant.borrow(
    Math.min(keyBytes, keyGrant.lendable ?? keyBytes),
    runtime.signal,
  );
  keyScratch.take(indexMetadata(rel));
  keys.push(new KeyBatch(keyGrant, Infinity));
  keys.push(new KeyBatch(keyGrant, Infinity));
  const firstKey = keys[0],
    secondKey = keys[1];
  if (!firstKey || !secondKey) throw new Error("Missing index key buffers");
  const vector = arena.flat(LOCATOR).vector;
  if (vector.data.layout !== "f64") throw new TypeError("Cursor output layout");
  const locators = vector.data.values;
  const seen = trackLocators
    ? new ModifyTargetSet(
        grant,
        runtime.request.spill,
        runtime.request.queryId,
        runtime.signal,
        targetSetRoom(runtime),
      )
    : null;
  if (seen) runtime.dispose(() => seen.close());
  const fetch = new IndexFetch(
    runtime,
    rel,
    grant,
    context,
    sink,
    rel.op === "keyLookup",
    seen,
    stopped,
    canStop,
    rowsNeeded,
  );
  runtime.onAbort((reason) => fetch.abort(reason));
  runtime.dispose(() => fetch.close());
  runtime.dispose(() => fetch.closed);
  const sort =
    sortIdentity === null
      ? null
      : new SortOperator(
          {
            types: [LOCATOR],
            keys: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
            limit: null,
            offset: 0,
            withTies: false,
          },
          {
            grant: await runtime.admit(
              `sort#${String(sortIdentity.id)}`,
              sortMinimum,
              true,
              sortIdentity,
            ),
            spill: runtime.request.spill,
            queryId: runtime.request.queryId,
            signal: runtime.signal,
          },
          fetch,
        );
  if (sort) {
    runtime.onAbort((reason) => sort.abort(reason));
    runtime.dispose(() => sort.closed);
  }
  const expressions = indexTuples(rel);
  /**
   * Room for `bytes` more in the key workspace. A subquery's value is known only after the plan
   * reserved its memory, and can take far more than was reserved for it.
   */
  const growKeys = async (bytes: number): Promise<void> => {
    keysGrew = true;
    await growRequiredStep(runtime, keyGrant, "index key", bytes, { allowProgress: false });
  };
  /** What `step` makes of the keys, once the subqueries it reads have run and it has its room. */
  const withKeys = <T>(step: () => T): MaybePromise<T> => {
    try {
      return step();
    } catch (error) {
      return afterRefusal(error, step);
    }
  };
  const afterRefusal = async <T>(refusal: unknown, step: () => T): Promise<T> => {
    for (let error = refusal; ;) {
      if (error instanceof DeferredInitPlanError) await runtime.resolveInitPlan(error.slot);
      else if (error instanceof MemoryAdmissionError)
        // The step gave back what it held, so it needs that again beside what it was refused.
        await growKeys(allocatableFree(keyGrant) + error.bytes);
      else throw error;
      try {
        return step();
      } catch (next) {
        error = next;
      }
    }
  };
  const encode = async (tuple: readonly ScalarExpr[], out: KeyBatch): Promise<Uint8Array | null> =>
    withKeys(() => encodeIndexKey(tuple, context, keyGrant, out));
  let activeCursor: IndexCursor | null = null;
  runtime.onAbort(() => activeCursor?.close());
  // Entries of one range or of many keys gather here, so that their rows are read together.
  // A consumer that may stop early gets a few rows first, then larger batches.
  let gathered = 0;
  let step = canStop || rowsNeeded !== undefined ? 32 : locators.length;
  let pushed = false;
  /** The rows from which on a scan is sooner than the lookup, when there can be one. */
  let scanRows = Infinity;
  /** Once a batch is full, the keys' entries are only counted, up to that number: -1 before. */
  let entries = -1;
  /** Whether none of the rows found so far went on, and the consumer takes more than `scanRows`. */
  const mayTurnToScan = () => !pushed && wantedRows() > scanRows && !stopped();
  const pushGathered = async (all = false) => {
    if (gathered === 0 || stopped()) return;
    // Counting entries takes far less than reading the rows they name.
    if (!all && gathered === locators.length && mayTurnToScan()) {
      entries = gathered;
      gathered = 0;
      return;
    }
    const length = gathered;
    gathered = 0;
    if (seen !== null) {
      // Keys come in the query's order. In row order the seen set pages in each part once, and
      // when these are all the rows, it is not needed: the fetch skips a row that follows itself.
      locators.subarray(0, length).sort();
      if (all && !pushed) fetch.seen = null;
    }
    pushed = true;
    vector.length = length;
    step = Math.min(4 * step, locators.length);
    await pushAndWait(sort ?? fetch, { length, selection: null, columns: [vector] });
  };
  // Without columns, and with no key given twice, entries are rows already.
  const rowless =
    rel.columns.length === 0 && rel.emitLocator !== true && seen === null && sort === null;
  const run = async (plan: IndexRangePlan, open = opening(rel)) => {
    runtime.signal.throwIfAborted();
    // Wide keys may have used what was reserved for the cursor.
    if (keyGrant.held - keyGrant.allocated < plan.minimumBytes) await growKeys(plan.minimumBytes);
    const cursor = plan.open({ budget: keyGrant, signal: runtime.signal, ...open });
    activeCursor = cursor;
    try {
      for (;;) {
        runtime.signal.throwIfAborted();
        if (stopped()) break;
        if (rowless) {
          const n = await cursor.skip(step);
          if (n === 0) break;
          step = Math.min(4 * step, locators.length);
          await fetch.pushRows(n);
          continue;
        }
        if (entries >= 0) {
          const n = entries > scanRows ? 0 : await cursor.skip(scanRows + 1 - entries);
          if (n === 0) break;
          entries += n;
          continue;
        }
        const n = await cursor.next(locators.subarray(gathered, step));
        if (n === 0) break;
        gathered += n;
        if (gathered === step) await pushGathered();
      }
    } finally {
      cursor.close();
      activeCursor = null;
    }
  };
  /** Reads the rows of `count` keys, by `scan` when that is sooner and there is room for it. */
  const readKeys = (
    keys: () => AsyncIterable<Uint8Array>,
    count: number,
    liveRows: number,
    scan: (() => Promise<boolean>) | null,
  ): Promise<void> =>
    readPlans(
      async function* () {
        for await (const key of keys()) {
          yield probeOf(index, rel, key);
        }
      },
      count,
      liveRows,
      scan,
    );
  /**
   * Probes the original `indexRange` replaced by `pageFirst` within a bounded entry cap
   * (`<= limitRows`) when `arrayKeys` hit skewed page keys or overflowed its key slot.
   * Returns true if the fallback range (or `tryScan` when the range exceeds `limitRows`)
   * satisfied the read, including empty/NULL bounds.
   *
   * Safety invariants:
   * - Never calls `plan.open(...)` unless the grant has at least `plan.minimumBytes` free
   *   (admitting a short-lived grant for the fallback index when `keyGrant` was sized for a
   *   smaller lookup index, or returning `false` cleanly before any row is emitted).
   * - Buffers up to `limitRows` locators (when `<= 65,536` extra rows and buffer credit is
   *   admitted) so a single index pass handles both `count <= limitRows` and (when `tryScan` is
   *   refused) `count > limitRows` without re-opening or re-scanning the fallback index.
   * - Otherwise opens and positions any multi-batch continuation cursor BEFORE the first
   *   `pushGathered(true)`. Once the first row is emitted downstream, this function may only
   *   finish (`true`) or throw, never return `false` for a fallback scan that would duplicate rows.
   */
  const FALLBACK_BUFFER_MAX_ROWS = 65_536;
  const tryFallbackRange = async (
    limitRows: number,
    tryScan: (() => Promise<boolean>) | null,
  ): Promise<boolean> => {
    if (rel.op !== "keyLookup" || rel.fallbackRange === undefined || pushed || stopped())
      return false;
    const fb = rel.fallbackRange;
    const fbIndex = runtime.view.index(rel.tableId, fb.indexId);
    const lowerRaw = fb.lower === null ? null : await encode(fb.lower.keys, firstKey);
    const upperRaw = fb.upper === null ? null : await encode(fb.upper.keys, secondKey);
    if ((fb.lower !== null && lowerRaw === null) || (fb.upper !== null && upperRaw === null))
      return true;
    // Copy encoded bounds out of `firstKey`/`secondKey` so `range` cannot alias reused key buffers.
    const lower = lowerRaw === null ? null : Uint8Array.from(lowerRaw);
    const upper = upperRaw === null ? null : Uint8Array.from(upperRaw);
    const range: KeyRange = {
      lower:
        lower === null ? null : { kind: fb.lower?.inclusive ? "atLeast" : "after", key: lower },
      upper:
        upper === null ? null : { kind: fb.upper?.inclusive ? "through" : "before", key: upper },
    };
    const fbPlan = fbIndex.planRange?.(range, "asc");
    if (fbPlan === undefined) return false;
    let fbExtraGrant: Grant | null = null;
    let fbBudget: Grant = keyGrant;
    if (keyGrant.held - keyGrant.allocated < fbPlan.minimumBytes) {
      fbExtraGrant = runtime.governor.tryAdmit({
        label: `query#${String(runtime.request.queryId)}/fallback-range`,
        minimumBytes: fbPlan.minimumBytes,
        spillable: false,
      });
      if (fbExtraGrant === null) return false;
      runtime.keep(fbExtraGrant);
      fbBudget = fbExtraGrant;
    }
    const openFallback = (plan: IndexRangePlan): IndexCursor | null => {
      try {
        return plan.open({ budget: fbBudget, signal: runtime.signal });
      } catch (error) {
        if (error instanceof MemoryAdmissionError) return null;
        throw error;
      }
    };
    const emitSortedBuffer = async (buf: Float64Array, total: number): Promise<void> => {
      buf.subarray(0, total).sort();
      if (buf === locators) {
        gathered = total;
        fetch.seen = null;
        await pushGathered(true);
        return;
      }
      for (let off = 0; off < total && !stopped(); off += locators.length) {
        const len = Math.min(locators.length, total - off);
        locators.set(buf.subarray(off, off + len));
        gathered = len;
        fetch.seen = null;
        await pushGathered(true);
      }
    };
    const streamCursor = async (
      cursor: IndexCursor,
      initialBatch = 0,
      sortBuf: Float64Array | null = null,
    ): Promise<void> => {
      const target = sortBuf ?? locators;
      let filled = initialBatch;
      while (!stopped()) {
        runtime.signal.throwIfAborted();
        while (filled < target.length) {
          const n = await cursor.next(target.subarray(filled));
          if (n === 0) break;
          filled += n;
        }
        if (filled === 0) break;
        await emitSortedBuffer(target, filled);
        filled = 0;
      }
    };
    try {
      if (!Number.isFinite(limitRows) || tryScan === null) {
        // Unbounded fallback (used when a table scan is absent or refused): stream the original
        // index range directly on the already-admitted budget in one pass.
        const cursor = openFallback(fbPlan);
        if (cursor === null) return false;
        activeCursor = cursor;
        try {
          await streamCursor(cursor);
          return true;
        } finally {
          cursor.close();
          activeCursor = null;
        }
      }
      const maxRows = Math.max(1, limitRows);
      const firstCap = Math.min(locators.length, maxRows);
      const cursor = openFallback(fbPlan);
      if (cursor === null) return false;
      activeCursor = cursor;
      let count = 0;
      let hasMore = false;
      const remaining = maxRows - firstCap;
      let bufGrant: Grant | null = null;
      try {
        while (count < firstCap) {
          runtime.signal.throwIfAborted();
          if (stopped()) return true;
          const n = await cursor.next(locators.subarray(count, firstCap));
          if (n === 0) break;
          count += n;
        }
        if (count === firstCap && remaining > 0 && remaining <= FALLBACK_BUFFER_MAX_ROWS) {
          bufGrant = runtime.governor.tryAdmit({
            label: `query#${String(runtime.request.queryId)}/fallback-buffer`,
            minimumBytes: (firstCap + remaining) * Float64Array.BYTES_PER_ELEMENT,
            spillable: false,
          });
          if (bufGrant !== null) runtime.keep(bufGrant);
        }
        if (count === firstCap && (remaining === 0 || bufGrant !== null)) {
          // Single-pass buffered path: read up to `maxRows` locators into one flat buffer without
          // closing `cursor`, sort them into table-locator order for sequential `IndexFetch`, and
          // if the range exceeds `maxRows` and `tryScan()` is refused, reuse the same buffer to
          // read-and-sort the remainder from the already-open `cursor` in one pass.
          const peek = new Float64Array(1);
          let exceeded = false;
          const buf = remaining === 0 ? locators : new Float64Array(firstCap + remaining);
          let total = count;
          if (remaining > 0) {
            buf.set(locators.subarray(0, count), 0);
            while (total < buf.length) {
              runtime.signal.throwIfAborted();
              if (stopped()) return true;
              const n = await cursor.next(buf.subarray(total));
              if (n === 0) break;
              total += n;
            }
          }
          if (total === buf.length || remaining === 0) {
            runtime.signal.throwIfAborted();
            if (stopped()) return true;
            exceeded = (await cursor.next(peek)) > 0;
          }
          if (exceeded && (await tryScan())) return true;
          // Point of no return: rows are emitted downstream below; only finish or throw from here.
          await emitSortedBuffer(buf, total);
          if (exceeded && !stopped()) {
            buf[0] = peek[0] ?? 0;
            await streamCursor(cursor, 1, remaining === 0 ? null : buf);
          }
          return true;
        }
        if (count === firstCap) {
          const skipped = await cursor.skip(remaining + 1);
          if (skipped > remaining) return false;
          hasMore = skipped > 0;
        }
      } finally {
        bufGrant?.close();
        cursor.close();
        activeCursor = null;
      }
      if (count === 0) return true;
      // Open and position any continuation cursor BEFORE delivering the first batch so a refusal
      // or undersized grant returns `false` while `pushed === false` and can never duplicate rows.
      let stream: IndexCursor | null = null;
      if (hasMore) {
        const streamPlan = fbIndex.planRange?.(range, "asc");
        if (
          streamPlan === undefined ||
          fbBudget.held - fbBudget.allocated < streamPlan.minimumBytes
        )
          return false;
        stream = openFallback(streamPlan);
        if (stream === null) return false;
        activeCursor = stream;
        try {
          await stream.skip(count);
        } catch (error) {
          stream.close();
          activeCursor = null;
          throw error;
        }
      }
      try {
        // Point of no return: rows are emitted downstream below; only finish or throw from here.
        await emitSortedBuffer(locators, count);
        if (stream === null || stopped()) return true;
        await streamCursor(stream);
        return true;
      } finally {
        if (stream !== null) {
          stream.close();
          activeCursor = null;
        }
      }
    } finally {
      fbExtraGrant?.close();
    }
  };
  /** A single fallback range scan (one seek) stays cheaper than a table scan up to ~6% of rows. */
  const fallbackRangeLimit = (liveRows: number, lookupRows: number): number =>
    Math.max(lookupRows, Math.floor(liveRows / 16));
  const readPlans = async (
    plans: () => AsyncIterable<IndexRangePlan>,
    count: number,
    liveRows: number,
    scan: (() => Promise<boolean>) | null,
  ): Promise<void> => {
    if (scan !== null) {
      const limits = lookupLimits(liveRows);
      const few = rowsNeeded !== undefined && canStop && rowsNeeded() <= 16;
      const many = count > limits.keys;
      if (
        (many
          ? !(few && streamsKeys(count, liveRows))
          : count > 1 && preprobedOverflow !== undefined && wantedRows() > limits.rows) &&
        ((await tryFallbackRange(fallbackRangeLimit(liveRows, limits.rows), scan)) ||
          (await scan()) ||
          (await tryFallbackRange(Infinity, null)))
      )
        return;
      // For up to a batch of rows of one key or range, memory was reserved for their segments only
      // (`readLookup`), and a scan reads them all. For several keys that is asked there.
      scanRows = count > 1 ? limits.rows : Math.max(BATCH_ROWS, limits.rows);
    }
    let refused = false;
    for (;;) {
      for await (const plan of plans()) {
        if (stopped()) return;
        await run(plan);
        if (entries < 0 && gathered > scanRows && mayTurnToScan()) entries = gathered;
        if (entries > scanRows) break;
      }
      if (entries < 0) return;
      const many = entries > scanRows;
      if (many) {
        gathered = 0;
        if (refused) throw new ScanRefused();
        if (
          (await tryFallbackRange(fallbackRangeLimit(liveRows, scanRows), scan)) ||
          (await scan?.()) === true ||
          (await tryFallbackRange(Infinity, null))
        )
          return;
      }
      // Not that many, or no room for a scan: from the first key again. None of the rows went on.
      // A plan that nothing needs reads only a small part of the table without a scan.
      gathered = 0;
      refused = many && runtime.optional;
      scanRows = refused ? fallbackRangeLimit(liveRows, scanRows) : Infinity;
      entries = -1;
    }
  };
  startPipeline();
  const index = runtime.view.index(rel.tableId, rel.indexId);
  const maxScanFilterBytes = Math.floor(
    (runtime.governor.capBytes - runtime.governor.reserveBytes) / 4,
  );
  /** The scan with `filter` that may stand in for this read, and the table's rows. */
  const scanFor = async (
    filter: ScalarExpr | null,
  ): Promise<{ liveRows: number; scan: (() => Promise<boolean>) | null }> => {
    const filterBytes = expressions.length * 256 + BATCH_ROWS * 32 + 65_536;
    if (!mayScan || filter === null || filterBytes > maxScanFilterBytes)
      return { liveRows: 0, scan: null };
    const table = await runtime.table(rel.tableId, grant);
    return {
      liveRows: table.liveRowCount,
      scan: async () => {
        // The filter reads keys a subquery gives, which must have run by then.
        if ((runtime.params.pendingInitSlots?.size ?? 0) > 0)
          for (const tuple of expressions) await encode(tuple, secondKey);
        return runArrayFallbackScan(table, filter, filterBytes, false);
      },
    };
  };
  try {
    if (rel.op === "keyLookup" && rel.arrayKeys !== undefined) {
      const arrayExpr = rel.arrayKeys;
      if (arrayExpr.type.kind !== "array")
        throw new TypeError("keyLookup arrayKeys must be an array");
      const elemType = arrayExpr.type.element;
      const prefixTuple = rel.keys[0];
      // Copy out of `secondKey`'s shared buffer so a refused `tryFallbackRange` or `scan`
      // cannot overwrite `prefix` before `elementKeys` restarts from the first key.
      const prefixRaw =
        prefixTuple !== undefined && prefixTuple.length > 0
          ? await encode(prefixTuple, secondKey)
          : null;
      const prefix = prefixRaw === null ? null : Uint8Array.from(prefixRaw);
      const evaluated = await withKeys(() => evaluateArrayKey(arrayExpr, context, keyGrant));
      let scratchHeld = 0;
      const releaseScratch = () => {
        if (scratchHeld > 0) {
          keyGrant.free(scratchHeld);
          scratchHeld = 0;
        }
      };
      try {
        const prefixMatches =
          prefixTuple === undefined || prefixTuple.length === 0 || prefix !== null;
        if (prefixMatches && evaluated.bytes === null && rel.nullArrayReadsAll === true) {
          const table = await runtime.table(rel.tableId, grant);
          const conjuncts = prefixConjuncts(rel, rel.keys[0] ?? [], index.def.columnIds);
          const overflowScan =
            conjuncts === null
              ? null
              : () =>
                  runArrayFallbackScan(
                    table,
                    conjunction(conjuncts),
                    BATCH_ROWS * 32 + 65_536,
                    false,
                  );
          const fellBack = await tryFallbackRange(
            fallbackRangeLimit(table.liveRowCount, lookupLimits(table.liveRowCount).rows),
            overflowScan,
          );
          if (!fellBack) {
            const scanned = overflowScan !== null && (await overflowScan());
            if (!scanned && !(await tryFallbackRange(Infinity, null))) {
              // No memory for a scan's filter workspace: the whole index range, through the fetch.
              if (runtime.optional) throw new ScanRefused();
              const range: KeyRange =
                prefix === null
                  ? { lower: null, upper: null }
                  : {
                      lower: { kind: "atLeast", key: prefix },
                      upper: { kind: "through", key: prefix },
                    };
              const plan = index.planRange?.(range, "asc");
              if (!plan) throw new TypeError("Native index has no range plan");
              await run(plan, {});
            }
          }
        } else if (prefixMatches && evaluated.bytes !== null) {
          const arrayBytes = evaluated.bytes;
          const arrayCount = arrayValueCount(elemType, arrayBytes);
          if (arrayCount > 0) {
            const table = await runtime.table(rel.tableId, grant);
            const built = buildArrayFallbackFilter(
              rel,
              index.def.columnIds,
              elemType,
              arrayBytes,
              arrayCount,
            );
            // TableScan runs on `grant` (which already carries the planner's full `read-bounds`
            // page-read and progress-loan room). `scanGrant` funds only the `array_any` lookup
            // cache + filter arena so chunk readers and page caches never starve.
            const filterCacheBytes =
              (built?.usesInList === true ? 0 : Math.max(64, arrayBytes.byteLength * 4) * 2) +
              BATCH_ROWS * 32 +
              65_536;
            const elementKeys = async function* (): AsyncGenerator<Uint8Array> {
              try {
                for (const item of arrayValueElements(elemType, arrayBytes, {
                  begin: () => undefined,
                })) {
                  if (taskClock.due()) await yieldTask();
                  runtime.signal.throwIfAborted();
                  if (isArrayDecodeScratch(item)) {
                    releaseScratch();
                    if (item.scratchBytes > 0) {
                      if (!keyGrant.allocate(item.scratchBytes)) {
                        await growKeys(item.scratchBytes);
                        if (!keyGrant.allocate(item.scratchBytes))
                          throw noRoom("index array key decode", item.scratchBytes, "an element");
                      }
                      scratchHeld = item.scratchBytes;
                    }
                    continue;
                  }
                  if (item === null) continue;
                  const made = withKeys(() =>
                    writeArrayElementKey(firstKey.writer, prefix, elemType, item),
                  );
                  const key = isPromise(made) ? await made : made;
                  releaseScratch();
                  yield key;
                }
              } finally {
                releaseScratch();
              }
            };
            await readKeys(
              elementKeys,
              arrayCount,
              table.liveRowCount,
              built === null || filterCacheBytes > maxScanFilterBytes
                ? null
                : () => runArrayFallbackScan(table, built.filter, filterCacheBytes, false),
            );
          }
        }
      } finally {
        releaseScratch();
        evaluated.arena?.close();
      }
    } else if (rel.op === "keyLookup") {
      // SQL keys contain only literals, parameters and casts. Their deterministic
      // coercions are ready before the first probe: a satisfied LIMIT must not
      // hide a later key's data error. Bindings already validate bare parameters.
      // Volatile or row-dependent expressions are outside the key-input contract.
      const constant = (expr: ScalarExpr): boolean =>
        expr.op === "literal" ||
        expr.op === "param" ||
        (expr.op === "cast" && constant(expr.input));
      if (expressions.length > 1)
        for (const tuple of expressions) {
          if (taskClock.due()) await yieldTask();
          runtime.signal.throwIfAborted();
          if (tuple.some((expr) => expr.op === "cast") && tuple.every(constant))
            await encode(tuple, secondKey);
        }
      const listKeys = async function* (): AsyncGenerator<Uint8Array> {
        for (let position = 0; position < expressions.length; position++) {
          if (taskClock.due()) await yieldTask();
          runtime.signal.throwIfAborted();
          const tuple = expressions[position];
          if (!tuple) throw new Error("Missing key tuple");
          const key = await encode(tuple, firstKey);
          if (key === null) continue;
          if (sort === null && seen === null && expressions.length > 1) {
            // Full keys name disjoint row sets. Bound this quadratic comparison to
            // sixteen tuples; larger complete query lists use the charged locator bitmap.
            if (expressions.length > FEW_LOOKUP_KEYS) throw new Error("Unbounded direct IN list");
            let duplicate = false;
            for (let prior = 0; prior < position; prior++) {
              const previous = expressions[prior];
              if (!previous) throw new Error("Missing prior key");
              const bytes = await encode(previous, secondKey);
              if (
                bytes !== null &&
                compareBytes(bytes, 0, bytes.length, key, 0, key.length) === 0
              ) {
                duplicate = true;
                break;
              }
            }
            if (duplicate) continue;
          }
          yield key;
        }
      };
      const { liveRows, scan } = await scanFor(listFilter(rel, index.def.columnIds));
      await readKeys(listKeys, expressions.length, liveRows, scan);
    } else {
      const lower = rel.lower === null ? null : await encode(expressions[0] ?? [], firstKey);
      const upper = rel.upper === null ? null : await encode(expressions[1] ?? [], secondKey);
      if ((rel.lower === null || lower !== null) && (rel.upper === null || upper !== null)) {
        const range: KeyRange = {
          lower:
            lower === null
              ? null
              : { kind: rel.lower?.inclusive ? "atLeast" : "after", key: lower },
          upper:
            upper === null
              ? null
              : { kind: rel.upper?.inclusive ? "through" : "before", key: upper },
        };
        const { liveRows, scan } = await scanFor(
          rel.descending ? null : rangeFilter(rel, index.def.columnIds),
        );
        await readPlans(
          async function* () {
            const plan = index.planRange?.(range, descends(rel) ? "desc" : "asc");
            if (!plan) throw new TypeError("Native index has no range plan");
            yield plan;
          },
          1,
          liveRows,
          scan,
        );
      }
    }
    await pushGathered(true);
    if (sort) await sort.finish();
    else await fetch.finish();
  } finally {
    closeKeys();
    arena.retireVarlen();
  }
}
