/**
 * Binding and per-commit evaluation of live-query skip gates.
 *
 * Lives in `exec/` so `live/runtime.ts` stays free of IR/executor/vector imports. Shared
 * `PhysicalPlan` templates derive their `PlanGate` once (cached in a `WeakMap`); each subscription
 * retains only its bound placeholder `FlatVector`s and charges their byte cost to `LiveRuntime`.
 * During a commit dispatch, one short-lived `OutputArena` compiles each distinct `TableReferenceGate`
 * filter at most once and evaluates every subscription sharing that plan by swapping `ParameterSlots`.
 */
import type { CatalogView } from "../access/catalog.js";
import type { CommittedChange } from "../access/changes.js";
import { sameStoredSlot, type LiveRowImageBatch } from "../access/live-images.js";
import type { PhysicalPlan, Rel } from "../ir/ir.js";
import type { ByteCharge } from "../vector/varlen.js";
import type { Batch, FlatVector, Selection } from "../vector/vector.js";
import type { ParameterValue } from "./executor.js";
import { compileExpr, selectTrue, type ParameterSlots } from "./kernels/compile.js";
import { OutputArena, type Compiled } from "./kernels/vectors.js";
import { derivePlanGate, type PlanGate, type TableReferenceGate } from "./live-gate.js";
import { bindParameter } from "./parameters.js";

const GATE_BASE_BYTES = 128;
const GATE_TABLE_BYTES = 32;
/** Cap bound parameter storage per subscription; larger values fall back to alwaysRun. */
const GATE_PARAM_BYTE_LIMIT = 64 * 1024;

export interface CachedPlanGate {
  readonly gate: PlanGate;
  readonly shape: string;
}

/** Subscription-bound skip gate ready for `LiveGateEvaluator.canSkip`. */
export interface BoundLiveGate {
  readonly planGate: Extract<PlanGate, { readonly kind: "gated" }>;
  readonly columnsByTable: ReadonlyMap<number, readonly number[]>;
  readonly boundParams: readonly FlatVector[];
  readonly bytes: number;
  readonly shape: string;
}

export interface LiveGateBatchEvaluator {
  canSkip(gate: BoundLiveGate, event: CommittedChange): boolean;
  close(): void;
}

function classifyRel(rel: Rel): string {
  switch (rel.op) {
    case "keyLookup":
      return "keyLookup";
    case "indexRange":
      return "indexRange";
    case "scan":
      return "scan";
    case "join":
      return rel.kind === "inner" ? "join" : `join:${rel.kind}`;
    case "apply":
      return "apply";
    case "aggregate":
      return "aggregate";
    case "window":
      return "window";
    case "setOp":
      return "setOp";
    case "cteScan":
      return "cte";
    case "project":
    case "filter":
    case "sort":
    case "limit":
    case "distinct":
      return classifyRel(rel.input);
    default:
      return rel.op;
  }
}

function planShapeOf(plan: PhysicalPlan): string {
  if ((plan.ctePlans?.length ?? 0) > 0) return "cte";
  if (plan.initPlans.length > 0) return "subquery";
  return classifyRel(plan.root);
}

/**
 * Derives (or retrieves from `cache`) a `PlanGate` for `plan`, binds `params[0 .. placeholderCount - 1]`,
 * and returns a `BoundLiveGate`. Returns `null` when the query reads no tables, falls back to
 * `alwaysRun`, or cannot bind its parameters within `GATE_PARAM_BYTE_LIMIT`.
 */
export function bindLiveGate(
  plan: PhysicalPlan,
  reads: readonly number[],
  catalog: CatalogView,
  params: readonly ParameterValue[],
  cache: WeakMap<PhysicalPlan, CachedPlanGate>,
): BoundLiveGate | null {
  if (reads.length === 0) return null;
  let cached = cache.get(plan);
  if (cached === undefined) {
    cached = {
      gate: derivePlanGate(plan, reads, catalog),
      shape: planShapeOf(plan),
    };
    cache.set(plan, cached);
  }
  if (cached.gate.kind !== "gated") return null;
  const planGate = cached.gate;
  if (params.length < planGate.placeholderCount) return null;

  let paramBytes = 0;
  const paramCharge: ByteCharge = {
    allocate(bytes: number): boolean {
      if (paramBytes + bytes > GATE_PARAM_BYTE_LIMIT) return false;
      paramBytes += bytes;
      return true;
    },
    free(bytes: number): void {
      paramBytes = Math.max(0, paramBytes - bytes);
    },
  };
  const boundParams: FlatVector[] = [];
  try {
    for (let slot = 0; slot < planGate.placeholderCount; slot++) {
      const type = planGate.parameterTypes[slot];
      if (type === undefined) return null;
      const value = params[slot] ?? null;
      boundParams.push(bindParameter(type, value, slot, paramCharge));
    }
  } catch {
    return null;
  }
  const bytes = GATE_BASE_BYTES + GATE_TABLE_BYTES * planGate.columnsByTable.size + paramBytes;
  return {
    planGate,
    columnsByTable: planGate.columnsByTable,
    boundParams,
    bytes,
    shape: cached.shape,
  };
}

/** Binary search for `target` in ascending sorted `ids`; returns index or `-1`. */
function indexOfSorted(ids: readonly number[], target: number): number {
  let lo = 0;
  let hi = ids.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    const v = ids[mid] ?? -1;
    if (v === target) return mid;
    if (v < target) lo = mid + 1;
    else hi = mid - 1;
  }
  return -1;
}

/** True iff two ascending sorted ID arrays share at least one element. */
function sortedIntersects(a: readonly number[], b: readonly number[]): boolean {
  let i = 0;
  let j = 0;
  while (i < a.length && j < b.length) {
    const av = a[i] ?? -1;
    const bv = b[j] ?? -1;
    if (av === bv) return true;
    if (av < bv) i++;
    else j++;
  }
  return false;
}

/** True iff every column ID in ascending `needed` is present in ascending `present`. */
function sortedSubset(needed: readonly number[], present: readonly number[]): boolean {
  let i = 0;
  let j = 0;
  while (i < needed.length && j < present.length) {
    const nv = needed[i] ?? -1;
    const pv = present[j] ?? -1;
    if (nv === pv) {
      i++;
      j++;
    } else if (pv < nv) {
      j++;
    } else {
      return false;
    }
  }
  return i === needed.length;
}

/**
 * Creates a per-dispatch gate evaluator backed by one short-lived `OutputArena`.
 * Callers MUST invoke `close()` in a `finally` block so all arena bytes return to `charge`.
 */
export function createLiveGateEvaluator(
  maxRows: number,
  charge: ByteCharge,
): LiveGateBatchEvaluator {
  const capacity = Math.max(1, maxRows);
  const arena = new OutputArena(charge, capacity);
  const paramsHolder: ParameterSlots = { slots: [] };
  const compiledCache = new Map<TableReferenceGate, Compiled | "error">();
  const oldSel: Selection = { rows: new Uint16Array(capacity), count: 0 };
  const nextSel: Selection = { rows: new Uint16Array(capacity), count: 0 };
  let closed = false;

  const compiledOf = (ref: TableReferenceGate): Compiled | null => {
    const existing = compiledCache.get(ref);
    if (existing !== undefined) return existing === "error" ? null : existing;
    if (ref.filter === null) return null;
    try {
      const compiled = compileExpr(ref.filter, {
        arena,
        params: paramsHolder,
        input: ref.filterTypes,
      });
      compiledCache.set(ref, compiled);
      return compiled;
    } catch {
      compiledCache.set(ref, "error");
      return null;
    }
  };

  /** Maps `ref.readColumns ∩ batch.changedColumns` to their indices in `batch.columnIds`. */
  const changedReadIndices = (
    readColumns: readonly number[],
    changedColumns: readonly number[],
    batchColumns: readonly number[],
  ): number[] => {
    const out: number[] = [];
    let i = 0;
    let j = 0;
    while (i < readColumns.length && j < changedColumns.length) {
      const rv = readColumns[i] ?? -1;
      const cv = changedColumns[j] ?? -1;
      if (rv === cv) {
        const pos = indexOfSorted(batchColumns, rv);
        if (pos !== -1) out.push(pos);
        i++;
        j++;
      } else if (rv < cv) {
        i++;
      } else {
        j++;
      }
    }
    return out;
  };

  /** True if row `r` has identical stored bytes in `old` and `next` for all `indices`. */
  const rowUnchanged = (
    oldVecs: readonly FlatVector[],
    nextVecs: readonly FlatVector[],
    indices: readonly number[],
    r: number,
  ): boolean => {
    for (const pos of indices) {
      const a = oldVecs[pos];
      const b = nextVecs[pos];
      if (a === undefined || b === undefined) return false;
      if (!sameStoredSlot(a, r, b, r)) return false;
    }
    return true;
  };

  const batchCanSkipRef = (
    ref: TableReferenceGate,
    batch: LiveRowImageBatch,
    boundParams: readonly FlatVector[],
  ): boolean => {
    // Late registration: every read column (which includes filterColumns) must be captured.
    if (!sortedSubset(ref.readColumns, batch.columnIds)) return false;

    const bothImages = batch.hasOld && batch.hasNew;

    // UPDATE fast path: when both images exist and no read column changed bytes, skip without
    // evaluating the filter. Never applied to INSERT or DELETE (missing image).
    if (bothImages) {
      const changed = batch.changedColumns;
      if (changed === null) return false;
      if (!sortedIntersects(ref.readColumns, changed)) return true;
    }

    // No row filter: INSERT/DELETE always run; UPDATE already proved a read column changed.
    if (ref.filter === null) return false;

    const compiled = compiledOf(ref);
    if (compiled === null) return false;

    // Map ref.filterColumns -> batch.columnIds positions.
    const filterPositions: number[] = [];
    for (const colId of ref.filterColumns) {
      const pos = indexOfSorted(batch.columnIds, colId);
      if (pos === -1) return false;
      filterPositions.push(pos);
    }

    const evalImage = (vectors: readonly FlatVector[] | null, out: Selection): number | null => {
      if (vectors === null) return null;
      const cols: FlatVector[] = [];
      for (const pos of filterPositions) {
        const v = vectors[pos];
        if (v === undefined) return null;
        cols.push(v);
      }
      const inputBatch: Batch = { length: batch.count, columns: cols, selection: null };
      paramsHolder.slots = boundParams;
      try {
        out.count = 0;
        const selected = selectTrue(compiled, inputBatch, null, out);
        return selected.count;
      } catch {
        return null;
      } finally {
        arena.retireVarlen();
      }
    };

    if (!bothImages) {
      // INSERT or DELETE: run if any row passes the filter on the existing image.
      const count = evalImage(batch.hasNew ? batch.next : batch.old, nextSel);
      if (count === null) return false;
      return count === 0;
    }

    // UPDATE with both images present and at least one read column changed.
    const changed = batch.changedColumns;
    if (changed === null || batch.old === null || batch.next === null) return false;
    const filterChanged = sortedIntersects(ref.filterColumns, changed);

    const oldCount = evalImage(batch.old, oldSel);
    if (oldCount === null) return false;

    if (!filterChanged) {
      // Filter columns are byte-identical between old and next, so old and next pass the same rows.
      if (oldCount === 0) return true;
      const diffCols = changedReadIndices(ref.readColumns, changed, batch.columnIds);
      for (let k = 0; k < oldCount; k++) {
        const r = oldSel.rows[k] ?? 0;
        if (!rowUnchanged(batch.old, batch.next, diffCols, r)) return false;
      }
      return true;
    }

    const nextCount = evalImage(batch.next, nextSel);
    if (nextCount === null) return false;
    if (oldCount === 0 && nextCount === 0) return true;

    const diffCols = changedReadIndices(ref.readColumns, changed, batch.columnIds);
    for (let k = 0; k < oldCount; k++) {
      const r = oldSel.rows[k] ?? 0;
      if (!rowUnchanged(batch.old, batch.next, diffCols, r)) return false;
    }
    for (let k = 0; k < nextCount; k++) {
      const r = nextSel.rows[k] ?? 0;
      if (!rowUnchanged(batch.old, batch.next, diffCols, r)) return false;
    }
    return true;
  };

  return {
    canSkip(gate: BoundLiveGate, event: CommittedChange): boolean {
      if (closed || event.rowImages == null) return false;
      for (let i = 0; i < event.tableCount; i++) {
        const tableId = event.tables[i];
        if (tableId === undefined) continue;
        const refs = gate.planGate.byTable.get(tableId);
        if (refs === undefined) continue;
        const tableImages = event.rowImages.get(tableId);
        if (tableImages?.kind !== "rows") return false;
        for (const ref of refs) {
          for (const batch of tableImages.batches) {
            if (!batchCanSkipRef(ref, batch, gate.boundParams)) return false;
          }
        }
      }
      return true;
    },
    close(): void {
      if (closed) return;
      closed = true;
      arena.retireVarlen();
      if (arena.bytes > 0) arena.give(arena.bytes);
      compiledCache.clear();
    },
  };
}
