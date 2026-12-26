/** One proposal at a time: arbitrate against prior writes before evaluating EXCLUDED. */
import type { TableDef } from "../access/catalog.js";
import { CardinalityViolationError, ConflictKind, type Statement } from "../access/modify.js";
import type { TableSnapshot } from "../access/snapshot.js";
import type { ScalarExpr } from "../ir/ir.js";
import type { StatementRules } from "./statement-rules.js";
import type { Grant } from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import type { PhysicalType } from "../types.js";
import { BATCH_ROWS, type Batch, type Selection, type Vector } from "../vector/vector.js";
import { varlenMatchesString } from "../vector/varlen.js";
import { releaseIdle } from "./admission.js";
import { ColumnStore, nullConstant } from "./column-store.js";
import { compileExpr, type CompileContext } from "./kernels/compile.js";
import {
  ExpressionMemoryError,
  isValidSlot,
  flatOf,
  slotIndex,
  type Compiled,
} from "./kernels/vectors.js";
import { ReturningProjector, requireReturningRules, type ModifyRel } from "./modify-returning.js";
import type { Operator, Transfer } from "./pipeline.js";
import { ensurePoolRoom, evalPoolWithRetry, type RowExpressionHost } from "./row-expr-host.js";
import { rowHooksFor, type RowTriggerHooks } from "./row-hooks.js";
import { PageBudgetError } from "../page/reader.js";
import { locatorSegment } from "../vector/locator.js";
import type { ChunkReads } from "./scan.js";
import { sortRowView, SORT_ROW_VIEW_BYTES } from "./sort-row.js";
import type { Pool } from "./spill-pool.js";
import { memoryScanBufferBytes } from "./table-scan.js";
import { PointFetcher } from "./point-fetch.js";

export function upsertTypes(rel: ModifyRel): readonly PhysicalType[] {
  const n = rel.input.output.length - (rel.passthrough ?? 0);
  const table = rel.input.output.slice(0, n).map((column) => column.type);
  return [
    ...table,
    ...table,
    ...(rel.onConflict?.assignments.map((a) => a.expr.type) ?? []),
    ...rel.input.output.slice(n).map((column) => column.type),
  ];
}
const BATCH_CONFLICT_BYTES = BATCH_ROWS * 23;
const VOLATILE_OR_SEQ_FNS = new Set([
  "nextval",
  "setval",
  "currval",
  "lastval",
  "random",
  "gen_random_uuid",
  "clock_timestamp",
]);

const GROUP_UPDATE_SLICE = 256;

function analyzeConflictExprs(
  exprs: readonly ScalarExpr[],
  tableColumnCount: number,
): {
  readonly readsOldTable: boolean;
  readonly hasVolatileOrSequence: boolean;
  readonly oldReadCols: readonly number[];
  readonly excludedReadCols: readonly number[];
} {
  let readsOldTable = false;
  let hasVolatileOrSequence = false;
  const oldSet = new Set<number>();
  const exclSet = new Set<number>();
  const visit = (item: unknown): void => {
    if (item === null || typeof item !== "object" || ArrayBuffer.isView(item)) return;
    if (Array.isArray(item)) {
      for (const child of item) visit(child);
      return;
    }
    if ("op" in item) {
      const expr = item as ScalarExpr;
      if (expr.op === "column") {
        if (expr.index < tableColumnCount) {
          readsOldTable = true;
          oldSet.add(expr.index);
        } else {
          exclSet.add(expr.index);
        }
      } else if (expr.op === "call" && VOLATILE_OR_SEQ_FNS.has(expr.fn))
        hasVolatileOrSequence = true;
    }
    for (const value of Object.values(item)) visit(value);
  };
  for (const expr of exprs) visit(expr);
  return {
    readsOldTable,
    hasVolatileOrSequence,
    oldReadCols: [...oldSet].sort((a, b) => a - b),
    excludedReadCols: [...exclSet].sort((a, b) => a - b),
  };
}

export function upsertMetadata(rel: ModifyRel): number {
  const n = rel.input.output.length - (rel.passthrough ?? 0);
  return 8192 + BATCH_CONFLICT_BYTES + SORT_ROW_VIEW_BYTES * (rel.input.output.length + 2 * n);
}
export function upsertWorkspace(rel: ModifyRel): number {
  const n = rel.input.output.length - (rel.passthrough ?? 0);
  return 262144 + memoryScanBufferBytes(rel.input.output.slice(0, n).map((c) => c.type)) + n * 8192;
}
/** Also used by immutable compiler sizing, with no native writer or read side effects. */
export class UpsertExpressions {
  readonly where: Compiled | null;
  readonly assignments: readonly Compiled[];
  constructor(rel: ModifyRel, context: CompileContext) {
    this.where = rel.onConflict?.where ? compileExpr(rel.onConflict.where, context) : null;
    this.assignments = rel.onConflict?.assignments.map((a) => compileExpr(a.expr, context)) ?? [];
  }
}
interface IndexLimitSpec {
  readonly scalar: boolean;
  readonly limit: number;
  readonly fixedCost: number;
  readonly alwaysExceeds: boolean;
  readonly dynamicCols: ReadonlyArray<{
    readonly pos: number;
    readonly kind: "varlen" | "decimal";
  }>;
}

interface UpdateIndexLimitSpec {
  readonly scalar: boolean;
  readonly limit: number;
  readonly fixedCost: number;
  readonly alwaysExceeds: boolean;
  readonly hasUnchangedDynamic: boolean;
  readonly assignedDynamicCols: ReadonlyArray<{
    readonly writeIdx: number;
    readonly kind: "varlen" | "decimal";
  }>;
}

interface ClosedSetColSpec {
  readonly pos: number;
  readonly allowed: readonly string[];
}

function indexColumnKeyCost(
  column: TableDef["columns"][number],
):
  | { readonly kind: "fixed"; readonly cost: number; readonly alwaysExceeds?: boolean }
  | { readonly kind: "decimal" | "varlen" } {
  switch (column.type.kind) {
    case "bool":
      return { kind: "fixed", cost: 1 };
    case "int32":
    case "int64":
    case "float32":
    case "float64":
    case "timestamp":
      return { kind: "fixed", cost: 16 };
    case "uuid":
      return { kind: "fixed", cost: 285 };
    case "date":
      return { kind: "fixed", cost: 155 };
    case "time":
      return { kind: "fixed", cost: 180 };
    case "interval":
      return { kind: "fixed", cost: 355 };
    case "enum": {
      let maxLabel = 0;
      for (const label of column.type.labels) if (label.length > maxLabel) maxLabel = label.length;
      // Worst-case JSON-escaped domain + name + label + rank upper bound.
      const units = 38 + 6 * column.type.name.length + 6 * maxLabel;
      return { kind: "fixed", cost: 5 * units + 5, alwaysExceeds: units > 16_384 };
    }
    case "decimal":
      return { kind: "decimal" };
    default:
      return { kind: "varlen" };
  }
}

function indexKeyLimitInfo(index: TableDef["indexes"][number]): {
  readonly scalar: boolean;
  readonly limit: number;
} {
  const scalar =
    index.keyLimit === "scalar" ||
    (index.keyLimit === undefined && index.role === "primary" && index.columnIds.length === 1);
  return { scalar, limit: scalar || index.role === "primary" ? 16_384 : 65_536 };
}

function buildIndexLimitSpecs(table: TableDef): readonly IndexLimitSpec[] {
  const specs: IndexLimitSpec[] = [];
  for (const index of table.indexes) {
    const { scalar, limit } = indexKeyLimitInfo(index);
    let fixedCost = 0;
    let alwaysExceeds = false;
    const dynamicCols: Array<{ readonly pos: number; readonly kind: "varlen" | "decimal" }> = [];
    for (const colId of index.columnIds) {
      const pos = table.columns.findIndex((column) => column.id === colId);
      const column = table.columns[pos];
      if (column === undefined) continue;
      const entry = indexColumnKeyCost(column);
      if (entry.kind === "fixed") {
        fixedCost += entry.cost;
        if (entry.alwaysExceeds) alwaysExceeds = true;
      } else {
        dynamicCols.push({ pos, kind: entry.kind });
      }
    }
    if (alwaysExceeds || dynamicCols.length > 0 || (!scalar && fixedCost > limit)) {
      specs.push({ scalar, limit, fixedCost, alwaysExceeds, dynamicCols });
    }
  }
  return specs;
}

function buildUpdateIndexLimitSpecs(
  table: TableDef,
  assignmentPositions: readonly number[],
): readonly UpdateIndexLimitSpec[] {
  if (assignmentPositions.length === 0) return [];
  const writeIdxByPos = new Map<number, number>();
  for (let i = 0; i < assignmentPositions.length; i++) {
    const pos = assignmentPositions[i];
    if (pos !== undefined && pos >= 0) writeIdxByPos.set(pos, i);
  }
  const specs: UpdateIndexLimitSpec[] = [];
  for (const index of table.indexes) {
    // Only unique indexes throw MINNOW_INDEX_KEY_TOO_LONG during update (#prepareKeyLimits).
    if (!index.unique) continue;
    let touchesAssigned = false;
    for (const colId of index.columnIds) {
      const pos = table.columns.findIndex((column) => column.id === colId);
      if (writeIdxByPos.has(pos)) {
        touchesAssigned = true;
        break;
      }
    }
    if (!touchesAssigned) continue;
    const { scalar, limit } = indexKeyLimitInfo(index);
    let fixedCost = 0;
    let alwaysExceeds = false;
    let hasUnchangedDynamic = false;
    const assignedDynamicCols: Array<{
      readonly writeIdx: number;
      readonly kind: "varlen" | "decimal";
    }> = [];
    for (const colId of index.columnIds) {
      const pos = table.columns.findIndex((column) => column.id === colId);
      const column = table.columns[pos];
      if (column === undefined) continue;
      const writeIdx = writeIdxByPos.get(pos);
      const entry = indexColumnKeyCost(column);
      if (entry.kind === "fixed") {
        fixedCost += entry.cost;
        if (entry.alwaysExceeds) alwaysExceeds = true;
      } else if (writeIdx !== undefined) {
        assignedDynamicCols.push({ writeIdx, kind: entry.kind });
      } else {
        hasUnchangedDynamic = true;
      }
    }
    if (
      alwaysExceeds ||
      hasUnchangedDynamic ||
      assignedDynamicCols.length > 0 ||
      (!scalar && fixedCost > limit)
    ) {
      specs.push({
        scalar,
        limit,
        fixedCost,
        alwaysExceeds,
        hasUnchangedDynamic,
        assignedDynamicCols,
      });
    }
  }
  return specs;
}

function dynamicColumnKeyUnits(col: Vector, row: number): number {
  const flat = flatOf(col);
  const slot = slotIndex(col, row);
  if (flat.data.layout === "varlen") {
    return (flat.data.offsets[slot + 1] ?? 0) - (flat.data.offsets[slot] ?? 0);
  }
  if (flat.data.layout === "decimal") {
    if ((flat.data.specials?.[slot] ?? 0) !== 0) return 32;
    const scale = flat.data.scales?.[slot] ?? flat.data.scale ?? 0;
    const coeffs = flat.data.coefficients;
    const digitsUpper =
      coeffs.repr === "wide"
        ? (coeffs.values[slot]?.toString().length ?? 0)
        : coeffs.repr === "int128"
          ? 39
          : 20;
    const n = scale <= 0 ? digitsUpper - scale : Math.max(digitsUpper + 1, scale + 2);
    return 24 + n;
  }
  return 0;
}

function hasInvalidClosedSet(
  col: Vector | undefined,
  allowed: readonly string[],
  selection: Selection | null,
  activeCount: number,
): boolean {
  if (col === undefined) return false;
  const flat = flatOf(col);
  for (let k = 0; k < activeCount; k++) {
    const row = selection?.rows[k] ?? k;
    if (!isValidSlot(col, row)) continue;
    if (flat.data.layout !== "varlen") return true;
    const slot = slotIndex(col, row);
    const data = flat.data;
    if (!allowed.some((label) => varlenMatchesString(data, slot, label))) return true;
  }
  return false;
}

export class UpsertWriter implements Operator {
  readonly #insert: ReturnType<Statement["table"]>;
  readonly #update: ReturnType<Statement["table"]>;
  readonly #conflicts: {
    kinds: Uint8Array;
    locators: Float64Array;
    earlier: Int32Array;
    indexIds: Int32Array;
  };
  readonly #batchConflicts: {
    kinds: Uint8Array;
    locators: Float64Array;
    earlier: Int32Array;
    indexIds: Int32Array;
  };
  readonly #insertRows: Uint16Array;
  readonly #updateRows: Uint16Array;
  readonly #matchedRows: Uint16Array;
  readonly #seenLocators = new Set<number>();
  readonly #batchUpdatedLocators = new Set<number>();
  readonly #notNullCols: readonly number[];
  readonly #closedSetCols: readonly ClosedSetColSpec[];
  readonly #assignedNotNullWriteIdxs: readonly number[];
  readonly #assignedClosedSetSpecs: ReadonlyArray<{
    readonly writeIdx: number;
    readonly allowed: readonly string[];
  }>;
  readonly #indexLimitSpecs: readonly IndexLimitSpec[];
  readonly #updateIndexLimitSpecs: readonly UpdateIndexLimitSpec[];
  readonly #hasOrderSensitiveConstraints: boolean;
  readonly #updatesArbiter: boolean;
  readonly #canBatchUpdate: boolean;
  readonly #canBatchGroupUpdate: boolean;
  readonly #oldReadCols: readonly number[];
  readonly #excludedReadCols: readonly number[];
  readonly #upsertInputTypes: readonly PhysicalType[];
  readonly #sliceOld: ColumnStore | null;
  readonly #sliceExcl: ColumnStore | null;
  readonly #sliceLocators: Float64Array;
  readonly #sliceRows: Uint16Array;
  readonly #sliceMatched: Uint16Array;
  readonly #assignmentPositions: readonly number[];
  readonly #locator: ReturnType<CompileContext["arena"]["flat"]>;
  readonly #old: ColumnStore;
  readonly #assigned: ColumnStore;
  readonly #kernels: UpsertExpressions;
  readonly #sequenceAttempt = { value: 0 };
  readonly #rowHost: RowExpressionHost | undefined;
  #project: ReturningProjector | null;
  /** One reusable fetch of the conflicting rows for the statement (its reader memo included). */
  readonly #fetcher: PointFetcher;
  #table: TableSnapshot | null = null;
  readonly #columnIds: readonly number[];
  readonly #hooks: RowTriggerHooks | undefined;
  #pending: Promise<void> = Promise.resolve();
  constructor(
    readonly rel: ModifyRel,
    readonly statement: Statement,
    readonly table: TableDef,
    readonly context: CompileContext,
    readonly output: Operator,
    readonly pool: Pool,
    readonly grant: Grant,
    readonly reads: ChunkReads,
    readonly signal: AbortSignal,
    readonly counts: { inserted: number; updated: number; deleted: number },
    readonly scope: StatementRules | undefined,
    rowHost?: RowExpressionHost,
  ) {
    context.arena.take(upsertMetadata(rel));
    this.#conflicts = {
      kinds: new Uint8Array(1),
      locators: new Float64Array(1),
      earlier: new Int32Array(1),
      indexIds: new Int32Array(1),
    };
    this.#batchConflicts = {
      kinds: new Uint8Array(BATCH_ROWS),
      locators: new Float64Array(BATCH_ROWS),
      earlier: new Int32Array(BATCH_ROWS),
      indexIds: new Int32Array(BATCH_ROWS),
    };
    this.#insertRows = new Uint16Array(BATCH_ROWS);
    this.#updateRows = new Uint16Array(BATCH_ROWS);
    this.#matchedRows = new Uint16Array(BATCH_ROWS);
    this.#notNullCols = table.columns.flatMap((column, idx) => (column.nullable ? [] : [idx]));
    this.#closedSetCols = table.columns.flatMap((column, pos) =>
      column.allowedValues !== undefined ? [{ pos, allowed: column.allowedValues }] : [],
    );
    const conflict = rel.onConflict;
    const arbiterIndexes =
      conflict === null
        ? []
        : conflict.arbiters.length === 0
          ? table.indexes.filter((index) => index.unique)
          : table.indexes.filter((index) => conflict.arbiters.includes(index.id));
    const arbiterIndexIds = new Set(arbiterIndexes.map((index) => index.id));
    this.#hasOrderSensitiveConstraints =
      table.foreignKeys.length > 0 ||
      table.indexes.some((index) => index.unique && !arbiterIndexIds.has(index.id));
    const arbiterColumnIds = new Set<number>();
    for (const index of arbiterIndexes)
      for (const colId of index.columnIds) arbiterColumnIds.add(colId);
    // Honest per-index upper-bound specs mirroring write/index-limits.ts so oversized keys on
    // later rows never mask earlier rows' errors during batch conflict probing or bulk inserts.
    this.#indexLimitSpecs = buildIndexLimitSpecs(table);
    const assignments = conflict?.assignments ?? [];
    this.#updatesArbiter =
      conflict?.action === "update" &&
      assignments.some((assignment) => arbiterColumnIds.has(assignment.column));
    this.#assignmentPositions = assignments.map((assignment) =>
      table.columns.findIndex((column) => column.id === assignment.column),
    );
    this.#assignedNotNullWriteIdxs = this.#assignmentPositions.flatMap((pos, writeIdx) => {
      const column = table.columns[pos];
      return column !== undefined && !column.nullable ? [writeIdx] : [];
    });
    this.#assignedClosedSetSpecs = this.#assignmentPositions.flatMap((pos, writeIdx) => {
      const spec = this.#closedSetCols.find((entry) => entry.pos === pos);
      return spec !== undefined ? [{ writeIdx, allowed: spec.allowed }] : [];
    });
    this.#updateIndexLimitSpecs = buildUpdateIndexLimitSpecs(table, this.#assignmentPositions);
    this.#locator = context.arena.flat({ kind: "locator", tableId: table.id });
    this.#columnIds = table.columns.map((c) => c.id);
    this.#old = new ColumnStore(
      table.columns.map((c) => c.type),
      pool,
      { chunkRows: 1, targetBytes: 65536 },
    );
    this.#assigned = new ColumnStore(
      rel.onConflict?.assignments.map((a) => a.expr.type) ?? [],
      pool,
      { chunkRows: 1, targetBytes: 65536 },
    );
    this.#insert = statement.table(table.id);
    this.#update = statement.table(table.id, {
      assigned: rel.onConflict?.assignments.map((a) => a.column) ?? [],
      onRepeat: "error",
      requireTrackedTargets: true,
    });
    requireReturningRules(rel, table, scope);
    this.#fetcher = new PointFetcher({
      columns: table.columns.map((c) => c.id),
      types: table.columns.map((c) => c.type),
      pool,
      grant,
      signal,
      reads,
      context,
    });
    this.#rowHost = rowHost;
    this.#hooks = rowHooksFor(statement);
    this.#upsertInputTypes = upsertTypes(rel);
    this.#kernels = new UpsertExpressions(rel, {
      ...context,
      input: this.#upsertInputTypes,
      sequenceAttempt: this.#sequenceAttempt,
    });
    this.#project =
      rel.returning === null
        ? null
        : new ReturningProjector(rel.returning, context, output, pool, grant, signal, rowHost);
    const conflictExprs: ScalarExpr[] = [
      ...(conflict?.where ? [conflict.where] : []),
      ...assignments.map((a) => a.expr),
    ];
    const analysis = analyzeConflictExprs(conflictExprs, table.columns.length);
    this.#oldReadCols = analysis.oldReadCols;
    this.#excludedReadCols = analysis.excludedReadCols;
    this.#canBatchUpdate =
      conflict?.action === "update" &&
      !this.#updatesArbiter &&
      !analysis.readsOldTable &&
      !analysis.hasVolatileOrSequence &&
      (context.params.pendingInitSlots?.size ?? 0) === 0 &&
      rel.deferGenerated !== true &&
      this.#project === null &&
      (rowHost === undefined || rowHost.nodeCount === 0);
    this.#canBatchGroupUpdate =
      conflict?.action === "update" &&
      !this.#updatesArbiter &&
      !analysis.hasVolatileOrSequence &&
      (context.params.pendingInitSlots?.size ?? 0) === 0 &&
      rel.deferGenerated !== true &&
      this.#project === null &&
      !this.#canBatchUpdate;
    this.#sliceLocators = new Float64Array(GROUP_UPDATE_SLICE);
    this.#sliceRows = new Uint16Array(GROUP_UPDATE_SLICE);
    this.#sliceMatched = new Uint16Array(GROUP_UPDATE_SLICE);
    this.#sliceOld =
      this.#canBatchGroupUpdate && this.#oldReadCols.length > 0
        ? new ColumnStore(
            this.#oldReadCols.map((c) => {
              const col = table.columns[c];
              if (col === undefined) throw new RangeError("Missing old column");
              return col.type;
            }),
            pool,
            { chunkRows: GROUP_UPDATE_SLICE, targetBytes: 65536 },
          )
        : null;
    this.#sliceExcl =
      this.#canBatchGroupUpdate && this.#excludedReadCols.length > 0
        ? new ColumnStore(
            this.#excludedReadCols.map((c) => {
              const type = this.#upsertInputTypes[c];
              if (type === undefined) throw new RangeError("Missing excluded type");
              return type;
            }),
            pool,
            { chunkRows: GROUP_UPDATE_SLICE, targetBytes: 65536 },
          )
        : null;
  }
  push(batch: Batch, transfer?: Transfer): "blocked" {
    this.#pending = this.#write(batch).finally(() => transfer?.release());
    return "blocked";
  }
  ready(): Promise<void> {
    return this.#pending;
  }
  async #fetch(locator: number): Promise<void> {
    const snapshot = this.statement.view;
    const guard = retryGuard("upsert fetch");
    let need = 0;
    for (;;) {
      this.signal.throwIfAborted();
      this.#old.reset(true);
      try {
        const original = (this.#table ??= await snapshot.table(this.table.id, {
          budget: this.pool,
        }));
        await this.#fetcher.fetch(original, snapshot.pages, locator, this.#old);
        return;
      } catch (error) {
        if (!(error instanceof PageBudgetError)) throw error;
        need = Math.max(need + Math.max(65536, error.bytes), this.pool.room + error.bytes);
        guard.round(need);
        await ensurePoolRoom(this.pool, this.grant, need, this.signal, this.#rowHost?.onRefuse);
      }
    }
  }
  async #insertRun(
    tableCols: readonly Vector[],
    allCols: readonly Vector[],
    batchLength: number,
    selection: Selection | null,
  ): Promise<void> {
    this.pool.trimStep();
    releaseIdle(this.grant);
    const input: Batch = { length: batchLength, selection, columns: tableCols };
    const inserted = this.scope
      ? await this.scope.withPrevalidated(this.table.id, () =>
          Promise.resolve(this.#insert.insert(input, null)),
        )
      : await this.#insert.insert(input, null);
    if (inserted > 0) this.statement.noteFtsMutation(this.table.id, "upsert");
    this.counts.inserted += inserted;
    if (this.#project)
      await this.#project.emit({ length: batchLength, selection, columns: allCols });
  }
  async #updateExistingRow(
    proposed: readonly Vector[],
    locator: number,
    conflict: NonNullable<ModifyRel["onConflict"]>,
  ): Promise<boolean> {
    const n = this.table.columns.length;
    await this.#fetch(locator);
    const current = this.#old.vectors();
    const values: Vector[] = [
      ...current,
      ...proposed.slice(0, n),
      ...this.#kernels.assignments.map(() => this.#locator.vector),
      ...proposed.slice(n),
    ];
    const evaluate: Batch = { length: 1, selection: null, columns: values };
    this.#sequenceAttempt.value += 1;
    const matched = await evalPoolWithRetry(
      {
        label: "upsert expression",
        signal: this.signal,
        arena: this.context.arena,
        pool: this.pool,
        grant: this.grant,
        host: this.#rowHost,
      },
      async () => {
        if (this.#kernels.where) {
          const whereKernel = this.#kernels.where;
          const condition = this.#rowHost
            ? await this.#rowHost.evalAsync(() => whereKernel.evaluate(evaluate, null))
            : whereKernel.evaluate(evaluate, null);
          const data = flatOf(condition).data;
          if (data.layout !== "bool") throw new TypeError("Conflict WHERE must be boolean");
          if (!isValidSlot(condition, 0) || data.values[slotIndex(condition, 0)] !== 1) {
            return false;
          }
        }
        for (const [j, kernel] of this.#kernels.assignments.entries())
          values[2 * n + j] = this.#rowHost
            ? await this.#rowHost.evalAsync(() => kernel.evaluate(evaluate, null))
            : kernel.evaluate(evaluate, null);
        return true;
      },
    );
    if (!matched) {
      this.scope?.retire(this.table.id);
      this.context.arena.retireVarlen();
      this.#old.reset(true);
      return false;
    }
    const locatorVector = this.#locator.vector;
    if (locatorVector.data.layout !== "f64") throw new TypeError("Conflict locator layout");
    locatorVector.data.values[0] = locator;
    locatorVector.length = 1;
    let assigned = values.slice(2 * n, 2 * n + this.#kernels.assignments.length);
    // Copy assigned values out of the expression arena when deferred generation or
    // variable RETURNING may retire/retry the arena before RETURNING finishes.
    if (
      this.rel.deferGenerated ||
      (this.#rowHost !== undefined && this.#rowHost.nodeCount > 0 && assigned.length > 0)
    ) {
      this.#assigned.reset(true);
      await ensurePoolRoom(
        this.pool,
        this.grant,
        2 * this.#assigned.appendNeed(assigned, 0) + 65536,
        this.signal,
        this.#rowHost?.onRefuse,
      );
      if (this.#assigned.append(assigned, null, 0, 1) !== 1)
        throw new ExpressionMemoryError(this.#assigned.appendNeed(assigned, 0));
      assigned = this.#assigned.vectors();
      this.context.arena.retireVarlen();
    }
    let next: Vector[] = [...current];
    for (let j = 0; j < conflict.assignments.length; j++) {
      const at = this.#assignmentPositions[j] ?? -1,
        value = assigned[j];
      if (at < 0 || !value) throw new TypeError("Missing conflict assignment");
      next[at] = value;
    }
    await this.#hooks?.before("update", current, next);
    if (this.scope)
      next = [
        ...(await this.scope.prepare(
          this.table.id,
          { length: 1, selection: null, columns: next },
          this.rel.deferGenerated === true,
          this.pool,
          this.grant,
          this.signal,
        )),
      ];
    const writes: Vector[] = [];
    for (let j = 0; j < conflict.assignments.length; j++) {
      const value = next[this.#assignmentPositions[j] ?? -1];
      if (!value) throw new TypeError("Missing generated conflict assignment");
      writes.push(value);
    }
    this.pool.trimStep();
    releaseIdle(this.grant);
    // The row just fetched is the update's old version: it need not read it again.
    const doUpdate = () =>
      Promise.resolve(
        this.#update.update(
          { length: 1, selection: null, columns: [locatorVector, ...writes] },
          null,
          { locator, columnIds: this.#columnIds, values: current },
        ),
      );
    let updated: number;
    try {
      updated = this.scope
        ? await this.scope.withPrevalidated(this.table.id, doUpdate)
        : await doUpdate();
    } catch (error) {
      if (error instanceof CardinalityViolationError)
        throw new CardinalityViolationError(this.table.id, error.row, "ON CONFLICT DO UPDATE");
      throw error;
    }
    if (updated > 0) this.statement.noteFtsMutation(this.table.id, "upsert");
    this.counts.updated += updated;
    if (updated > 0) this.#hooks?.after("update", current, next);
    const affected = [...next, ...proposed.slice(n)];
    if (this.#project) await this.#project.emit({ length: 1, selection: null, columns: affected });
    this.context.arena.retireVarlen();
    this.scope?.retire(this.table.id);
    this.#old.reset(true);
    this.#assigned.reset(true);
    return updated > 0;
  }
  async #writeRowByRow(
    batch: Batch,
    conflict: NonNullable<ModifyRel["onConflict"]>,
  ): Promise<void> {
    const n = this.table.columns.length;
    const activeCount = batch.selection?.count ?? batch.length;
    for (let k = 0; k < activeCount; k++) {
      this.signal.throwIfAborted();
      const row = batch.selection?.rows[k] ?? k;
      this.#hooks?.row();
      let proposed: Vector[] = batch.columns.map((column) => sortRowView(column, row));
      // Fires for a row that will turn out to conflict too (PostgreSQL: CREATE TRIGGER, INSERT).
      await this.#hooks?.before("insert", null, proposed.slice(0, n));
      if (this.scope) {
        const complete = await this.scope.prepare(
          this.table.id,
          { length: 1, selection: null, columns: proposed.slice(0, n) },
          this.rel.deferGenerated === true,
          this.pool,
          this.grant,
          this.signal,
        );
        proposed = [...complete, ...proposed.slice(n)];
      } else if (this.rel.deferGenerated)
        throw new TypeError("Generated upsert needs bound row rules");
      const input: Batch = { length: 1, selection: null, columns: proposed.slice(0, n) };
      if (this.scope)
        await this.scope.withPrevalidated(this.table.id, () =>
          Promise.resolve(this.#insert.conflicts(input, conflict.arbiters, this.#conflicts)),
        );
      else await this.#insert.conflicts(input, conflict.arbiters, this.#conflicts);
      const kind = this.#conflicts.kinds[0];
      if (kind === ConflictKind.none) {
        await this.#insertRun(proposed.slice(0, n), proposed, 1, null);
        this.#hooks?.after("insert", null, proposed.slice(0, n));
        this.context.arena.retireVarlen();
        this.scope?.retire(this.table.id);
      } else {
        if (conflict.action === "nothing") {
          this.scope?.retire(this.table.id);
          continue;
        }
        if (kind === ConflictKind.statement || kind === ConflictKind.batch)
          throw new CardinalityViolationError(this.table.id, row, "ON CONFLICT DO UPDATE");
        const locator = this.#conflicts.locators[0] ?? -1;
        await this.#updateExistingRow(proposed, locator, conflict);
      }
    }
  }
  #hasOversizedIndexKey(tableCols: readonly Vector[], batch: Batch, activeCount: number): boolean {
    const specs = this.#indexLimitSpecs;
    if (specs.length === 0) return false;
    for (const spec of specs) {
      if (spec.alwaysExceeds || (!spec.scalar && spec.fixedCost > spec.limit)) return true;
      const dyn = spec.dynamicCols;
      if (dyn.length === 0) continue;
      // O(1) batch-level fast skip when a single flat varlen column's total batch bytes fit under
      // the single-row limit (covers ordinary short text keys without per-row iteration).
      if (dyn.length === 1 && dyn[0]?.kind === "varlen") {
        const col = tableCols[dyn[0].pos];
        if (col?.form === "flat" && col.data.layout === "varlen") {
          const maxRowBytes = spec.scalar
            ? 16_384
            : Math.floor((spec.limit - spec.fixedCost - 5) / 5);
          if ((col.data.offsets[batch.length] ?? 0) <= maxRowBytes) continue;
        }
      }
      for (let k = 0; k < activeCount; k++) {
        const row = batch.selection?.rows[k] ?? k;
        let total = spec.fixedCost;
        for (const entry of dyn) {
          const col = tableCols[entry.pos];
          if (col === undefined || !isValidSlot(col, row)) continue;
          const units = dynamicColumnKeyUnits(col, row);
          if (units > 16_384) return true;
          if (!spec.scalar) {
            total += 5 * units + 5;
            if (total > spec.limit) return true;
          }
        }
      }
    }
    return false;
  }
  #hasOversizedUpdatedIndexKey(
    batchedWrites: readonly Vector[],
    selection: Selection,
    batchLength: number,
  ): boolean {
    const specs = this.#updateIndexLimitSpecs;
    if (specs.length === 0) return false;
    for (const spec of specs) {
      if (
        spec.alwaysExceeds ||
        spec.hasUnchangedDynamic ||
        (!spec.scalar && spec.fixedCost > spec.limit)
      )
        return true;
      const dyn = spec.assignedDynamicCols;
      if (dyn.length === 0) continue;
      if (dyn.length === 1 && dyn[0]?.kind === "varlen") {
        const col = batchedWrites[dyn[0].writeIdx];
        if (col?.form === "flat" && col.data.layout === "varlen") {
          const maxRowBytes = spec.scalar
            ? 16_384
            : Math.floor((spec.limit - spec.fixedCost - 5) / 5);
          if ((col.data.offsets[batchLength] ?? 0) <= maxRowBytes) continue;
        }
      }
      for (let k = 0; k < selection.count; k++) {
        const row = selection.rows[k] ?? 0;
        let total = spec.fixedCost;
        for (const entry of dyn) {
          const col = batchedWrites[entry.writeIdx];
          if (col === undefined || !isValidSlot(col, row)) continue;
          const units = dynamicColumnKeyUnits(col, row);
          if (units > 16_384) return true;
          if (!spec.scalar) {
            total += 5 * units + 5;
            if (total > spec.limit) return true;
          }
        }
      }
    }
    return false;
  }
  #hasUpdatedValidationError(
    batchedWrites: readonly Vector[],
    selection: Selection,
    batchLength: number,
  ): boolean {
    for (const writeIdx of this.#assignedNotNullWriteIdxs) {
      const col = batchedWrites[writeIdx];
      if (col === undefined || (col.form === "flat" && col.validity === null)) continue;
      for (let k = 0; k < selection.count; k++) {
        const row = selection.rows[k] ?? 0;
        if (!isValidSlot(col, row)) return true;
      }
    }
    for (const spec of this.#assignedClosedSetSpecs) {
      if (
        hasInvalidClosedSet(batchedWrites[spec.writeIdx], spec.allowed, selection, selection.count)
      )
        return true;
    }
    return this.#hasOversizedUpdatedIndexKey(batchedWrites, selection, batchLength);
  }
  async #write(batch: Batch): Promise<void> {
    const conflict = this.rel.onConflict;
    if (!conflict) throw new TypeError("Missing ON CONFLICT clause");
    const activeCount = batch.selection?.count ?? batch.length;
    if (activeCount === 0) return;
    const n = this.table.columns.length;
    // Skip batching when RETURNING is present so per-row RETURNING expressions (e.g. 10/v)
    // evaluate in exact proposal order before later rows' constraint checks.
    const canTryBatch =
      activeCount > 1 &&
      this.#hooks === undefined &&
      batch.length <= this.#batchConflicts.kinds.length &&
      this.#project === null &&
      !this.#updatesArbiter &&
      !(this.rel.deferGenerated === true && conflict.action === "update");
    if (!canTryBatch) {
      await this.#writeRowByRow(batch, conflict);
      return;
    }
    this.signal.throwIfAborted();
    // Pre-flight NULLs in NOT NULL columns before entering Statement.guard() under DO UPDATE so
    // an earlier row's DO UPDATE error (e.g. 21000 / 22012) takes precedence over a later row's
    // 23502 without marking the statement failed inside batch conflicts().
    let preparedTableCols: readonly Vector[] = batch.columns.slice(0, n);
    let preparedAllCols: readonly Vector[] = batch.columns;
    // Phase 1a: vectorized row-rule preparation (outside Statement.guard(), safe to fall back).
    try {
      if (this.scope) {
        preparedTableCols = await this.scope.prepare(
          this.table.id,
          { length: batch.length, selection: batch.selection, columns: preparedTableCols },
          this.rel.deferGenerated === true,
          this.pool,
          this.grant,
          this.signal,
        );
        preparedAllCols =
          batch.columns.length === n
            ? preparedTableCols
            : [...preparedTableCols, ...batch.columns.slice(n)];
      } else if (this.rel.deferGenerated) {
        throw new TypeError("Generated upsert needs bound row rules");
      }
    } catch (error) {
      this.context.arena.retireVarlen();
      this.scope?.retire(this.table.id);
      if (this.signal.aborted) throw error;
      // scope.prepare runs before Statement.guard(), so falling back to #writeRowByRow on any
      // preparation error (for both DO NOTHING and DO UPDATE) preserves exact first-failing-row
      // error precedence (e.g. row 0 key-too-long before row 1 CHECK violation).
      await this.#writeRowByRow(batch, conflict);
      return;
    }
    if (this.#notNullCols.length > 0) {
      for (const colIdx of this.#notNullCols) {
        const col = preparedTableCols[colIdx];
        if (col === undefined) continue;
        // Fast skip: flat vectors with validity === null have zero NULLs.
        if (col.form === "flat" && col.validity === null) continue;
        for (let k = 0; k < activeCount; k++) {
          const row = batch.selection?.rows[k] ?? k;
          if (!isValidSlot(col, row)) {
            this.scope?.retire(this.table.id);
            await this.#writeRowByRow(batch, conflict);
            return;
          }
        }
      }
    }
    for (const spec of this.#closedSetCols) {
      if (
        hasInvalidClosedSet(preparedTableCols[spec.pos], spec.allowed, batch.selection, activeCount)
      ) {
        this.scope?.retire(this.table.id);
        await this.#writeRowByRow(batch, conflict);
        return;
      }
    }
    if (this.#hasOversizedIndexKey(preparedTableCols, batch, activeCount)) {
      this.scope?.retire(this.table.id);
      await this.#writeRowByRow(batch, conflict);
      return;
    }
    // Phase 1b: single-pass conflict arbitration inside Statement.guard(). Never catch and retry
    // after a guarded writer call fails — propagate constraint/writer errors unchanged.
    const conflictBatch: Batch = {
      length: batch.length,
      selection: batch.selection,
      columns: preparedTableCols,
    };
    if (this.scope)
      await this.scope.withPrevalidated(this.table.id, () =>
        Promise.resolve(
          this.#insert.conflicts(conflictBatch, conflict.arbiters, this.#batchConflicts),
        ),
      );
    else await this.#insert.conflicts(conflictBatch, conflict.arbiters, this.#batchConflicts);
    // Phase 2: classify batch conflict outcomes without ever re-probing arbiter indexes.
    const kinds = this.#batchConflicts.kinds;
    const locators = this.#batchConflicts.locators;
    let insertCount = 0;
    let existingCount = 0;
    let firstInsert = activeCount;
    let lastInsert = -1;
    let firstUpdate = activeCount;
    let lastUpdate = -1;
    let hasRepeatError = false;
    let hasDuplicateExisting = false;
    this.#seenLocators.clear();
    for (let k = 0; k < activeCount; k++) {
      const row = batch.selection?.rows[k] ?? k;
      const kind = kinds[row];
      if (kind === ConflictKind.none) {
        if (k < firstInsert) firstInsert = k;
        lastInsert = k;
        this.#insertRows[insertCount++] = row;
      } else if (kind === ConflictKind.existing) {
        if (k < firstUpdate) firstUpdate = k;
        lastUpdate = k;
        this.#updateRows[existingCount++] = row;
        const loc = locators[row] ?? -1;
        if (this.#seenLocators.has(loc)) hasDuplicateExisting = true;
        else this.#seenLocators.add(loc);
      } else {
        hasRepeatError = true;
      }
    }
    this.#seenLocators.clear();
    // Fast Path A: DO NOTHING or 0-conflict insert batch -> one vectorized insert (+ RETURNING).
    if (conflict.action === "nothing" || (existingCount === 0 && !hasRepeatError)) {
      if (insertCount > 0) {
        const insertSelection: Selection | null =
          insertCount === activeCount
            ? batch.selection
            : { rows: this.#insertRows, count: insertCount };
        await this.#insertRun(preparedTableCols, preparedAllCols, batch.length, insertSelection);
      }
      this.context.arena.retireVarlen();
      this.scope?.retire(this.table.id);
      return;
    }
    // Fast Path B: vectorized DO UPDATE when assignments/WHERE read only EXCLUDED/constants,
    // no RETURNING order constraints, and no intra-batch duplicate/repeat conflicts. When a table
    // has non-arbiter unique indexes or foreign keys, preserve exact insert/update order: allow
    // pure-update or non-interleaved (all-inserts-before-updates / all-updates-before-inserts)
    // batches, and fall through to ordered Path C for interleaved mixed batches.
    const insertsBeforeUpdates = insertCount > 0 && existingCount > 0 && lastInsert < firstUpdate;
    const interleaved =
      insertCount > 0 && existingCount > 0 && !insertsBeforeUpdates && lastUpdate >= firstInsert;
    if (
      this.#canBatchUpdate &&
      !hasRepeatError &&
      !hasDuplicateExisting &&
      (!interleaved || !this.#hasOrderSensitiveConstraints)
    ) {
      let fallThroughToOrdered = false;
      if (existingCount > 0) {
        // Evaluate vectorized WHERE + assignments BEFORE any guarded write so any expression
        // error (e.g. 22012 on row j > 0 or ExpressionMemoryError) can fall through cleanly to
        // ordered row-by-row Path C preserving exact first-failing-row precedence!
        let updateSelection: Selection = { rows: this.#updateRows, count: existingCount };
        const evalCols: Vector[] = [
          ...preparedTableCols,
          ...preparedTableCols,
          ...this.#kernels.assignments.map(() => this.#locator.vector),
          ...preparedAllCols.slice(n),
        ];
        const evalBatch: Batch = {
          length: batch.length,
          selection: updateSelection,
          columns: evalCols,
        };
        let batchedWrites: Vector[] | null = null;
        try {
          if (this.#kernels.where !== null) {
            const cond = this.#kernels.where.evaluate(evalBatch, updateSelection);
            const data = flatOf(cond).data;
            if (data.layout !== "bool") throw new TypeError("Conflict WHERE must be boolean");
            let matchedCount = 0;
            // Write compacted matches into #matchedRows so #updateRows stays untouched on fallback.
            for (let i = 0; i < existingCount; i++) {
              const r = this.#updateRows[i] ?? 0;
              if (isValidSlot(cond, r) && data.values[slotIndex(cond, r)] === 1) {
                this.#matchedRows[matchedCount++] = r;
              }
            }
            updateSelection = { rows: this.#matchedRows, count: matchedCount };
          }
          if (updateSelection.count > 0) {
            batchedWrites = this.#kernels.assignments.map((kernel) =>
              kernel.evaluate(evalBatch, updateSelection),
            );
            if (
              updateSelection.count > 1 &&
              this.#hasUpdatedValidationError(batchedWrites, updateSelection, batch.length)
            ) {
              this.context.arena.retireVarlen();
              fallThroughToOrdered = true;
            }
          }
        } catch (error) {
          this.context.arena.retireVarlen();
          if (this.signal.aborted) throw error;
          fallThroughToOrdered = true;
        }
        if (!fallThroughToOrdered) {
          if (insertsBeforeUpdates && insertCount > 0) {
            const insertSelection: Selection | null =
              insertCount === activeCount
                ? batch.selection
                : { rows: this.#insertRows, count: insertCount };
            await this.#insertRun(
              preparedTableCols,
              preparedAllCols,
              batch.length,
              insertSelection,
            );
          }
          if (updateSelection.count > 0 && batchedWrites !== null) {
            const locatorVector = this.#locator.vector;
            if (locatorVector.data.layout !== "f64") throw new TypeError("Conflict locator layout");
            const locValues = locatorVector.data.values;
            for (let i = 0; i < updateSelection.count; i++) {
              const r = updateSelection.rows[i] ?? 0;
              locValues[r] = locators[r] ?? -1;
            }
            locatorVector.length = batch.length;
            this.pool.trimStep();
            releaseIdle(this.grant);
            // Do not mark prevalidated: TableWriter.update merges unassigned columns and validates
            // complete updated rows (including CHECKs) in one vectorized pass.
            let updated: number;
            try {
              updated = await this.#update.update(
                {
                  length: batch.length,
                  selection: updateSelection,
                  columns: [locatorVector, ...batchedWrites],
                },
                null,
              );
            } catch (error) {
              if (error instanceof CardinalityViolationError)
                throw new CardinalityViolationError(
                  this.table.id,
                  error.row,
                  "ON CONFLICT DO UPDATE",
                );
              throw error;
            }
            if (updated > 0) this.statement.noteFtsMutation(this.table.id, "upsert");
            this.counts.updated += updated;
          }
          if (!insertsBeforeUpdates && insertCount > 0) {
            const insertSelection: Selection | null =
              insertCount === activeCount
                ? batch.selection
                : { rows: this.#insertRows, count: insertCount };
            await this.#insertRun(
              preparedTableCols,
              preparedAllCols,
              batch.length,
              insertSelection,
            );
          }
          this.context.arena.retireVarlen();
          this.scope?.retire(this.table.id);
          return;
        }
      } else {
        if (insertCount > 0) {
          const insertSelection: Selection | null =
            insertCount === activeCount
              ? batch.selection
              : { rows: this.#insertRows, count: insertCount };
          await this.#insertRun(preparedTableCols, preparedAllCols, batch.length, insertSelection);
        }
        this.context.arena.retireVarlen();
        this.scope?.retire(this.table.id);
        return;
      }
    }
    // Fast Path B2: vectorized DO UPDATE over flushed group segments (including expressions that
    // read OLD table columns or use RowExpressionHost, e.g. `v = t.v + excluded.v, pad = excluded.pad || 'x'`).
    // Sorts each bounded slice by (segment, position), reads only referenced OLD columns via
    // PointFetcher's group-segment memo, evaluates vectorized, and writes in one TableWriter.update.
    // On any expression/validation/budget error before a slice's write, falls back to Path C for
    // the remaining update rows to preserve exact first-failing-row error precedence.
    if (
      this.#canBatchGroupUpdate &&
      existingCount > 1 &&
      !hasRepeatError &&
      !hasDuplicateExisting &&
      (!interleaved || !this.#hasOrderSensitiveConstraints)
    ) {
      const snapshot = this.statement.view;
      const original = (this.#table ??= await snapshot.table(this.table.id, {
        budget: this.pool,
      }));
      let allGroup = true;
      for (let i = 0; i < existingCount; i++) {
        const r = this.#updateRows[i] ?? 0;
        const seg = original.segments[locatorSegment(locators[r] ?? -1)];
        if (seg?.kind !== "group") {
          allGroup = false;
          break;
        }
      }
      if (allGroup) {
        if (insertsBeforeUpdates && insertCount > 0) {
          const insertSelection: Selection | null =
            insertCount === activeCount
              ? batch.selection
              : { rows: this.#insertRows, count: insertCount };
          await this.#insertRun(preparedTableCols, preparedAllCols, batch.length, insertSelection);
        }
        const assignCount = this.#kernels.assignments.length;
        const exclSrcCols = this.#excludedReadCols.map((idx) => {
          const col =
            idx < 2 * n ? preparedTableCols[idx - n] : preparedAllCols[idx - n - assignCount];
          if (col === undefined) throw new RangeError("Missing excluded column");
          return col;
        });
        let fallbackAt = -1;
        for (let sFrom = 0; sFrom < existingCount; sFrom += GROUP_UPDATE_SLICE) {
          this.signal.throwIfAborted();
          const sliceLen = Math.min(GROUP_UPDATE_SLICE, existingCount - sFrom);
          for (let i = 0; i < sliceLen; i++) {
            const r = this.#updateRows[sFrom + i] ?? 0;
            this.#sliceRows[i] = r;
            this.#sliceLocators[i] = locators[r] ?? -1;
          }
          // Ensure modest step room for the 256-row group fetch + excluded slice gather.
          if (this.pool.room < 131072) {
            try {
              await ensurePoolRoom(
                this.pool,
                this.grant,
                131072,
                this.signal,
                this.#rowHost?.onRefuse,
              );
            } catch (error) {
              if (this.signal.aborted) throw error;
              fallbackAt = sFrom;
              break;
            }
          }
          // 1. Fetch referenced OLD columns sorted by (segment, position) via group memo.
          if (this.#sliceOld !== null) {
            const fetched = await this.#fetcher.fetchGroupColumns(
              original,
              snapshot.pages,
              this.#sliceLocators,
              sliceLen,
              this.#oldReadCols,
              this.#sliceOld,
            );
            if (!fetched) {
              fallbackAt = sFrom;
              break;
            }
          }
          // 2. Gather referenced EXCLUDED / passthrough columns for this slice.
          if (this.#sliceExcl !== null) {
            this.#sliceExcl.reset(true);
            if (this.#sliceExcl.append(exclSrcCols, this.#sliceRows, 0, sliceLen) !== sliceLen) {
              this.#sliceOld?.reset(true);
              this.#sliceExcl.reset(true);
              fallbackAt = sFrom;
              break;
            }
          }
          // 3. Build compact sliceLen evalBatch and evaluate WHERE + assignments vectorized.
          const evalCols: Vector[] = this.#upsertInputTypes.map((t) => nullConstant(t, sliceLen));
          if (this.#sliceOld !== null) {
            const oldVecs = this.#sliceOld.vectors();
            for (let k = 0; k < this.#oldReadCols.length; k++) {
              const colIdx = this.#oldReadCols[k];
              const vec = oldVecs[k];
              if (colIdx !== undefined && vec !== undefined) evalCols[colIdx] = vec;
            }
          }
          if (this.#sliceExcl !== null) {
            const exclVecs = this.#sliceExcl.vectors();
            for (let k = 0; k < this.#excludedReadCols.length; k++) {
              const colIdx = this.#excludedReadCols[k];
              const vec = exclVecs[k];
              if (colIdx !== undefined && vec !== undefined) evalCols[colIdx] = vec;
            }
          }
          const evalBatch: Batch = { length: sliceLen, selection: null, columns: evalCols };
          let matchSel: Selection | null = null;
          let matchedCount = sliceLen;
          let batchedWrites: Vector[] | null = null;
          let sliceFailed = false;
          try {
            if (this.#kernels.where !== null) {
              const whereKernel = this.#kernels.where;
              const cond =
                this.#rowHost !== undefined && this.#rowHost.nodeCount > 0
                  ? await this.#rowHost.evalAsync(() => whereKernel.evaluate(evalBatch, null))
                  : whereKernel.evaluate(evalBatch, null);
              const data = flatOf(cond).data;
              if (data.layout !== "bool") throw new TypeError("Conflict WHERE must be boolean");
              matchedCount = 0;
              for (let i = 0; i < sliceLen; i++) {
                if (isValidSlot(cond, i) && data.values[slotIndex(cond, i)] === 1) {
                  this.#sliceMatched[matchedCount++] = i;
                }
              }
              matchSel = { rows: this.#sliceMatched, count: matchedCount };
            }
            if (matchedCount > 0) {
              batchedWrites = [];
              for (const kernel of this.#kernels.assignments) {
                const vec =
                  this.#rowHost !== undefined && this.#rowHost.nodeCount > 0
                    ? await this.#rowHost.evalAsync(() => kernel.evaluate(evalBatch, matchSel))
                    : kernel.evaluate(evalBatch, matchSel);
                batchedWrites.push(vec);
              }
              if (matchedCount > 1) {
                const checkSel =
                  matchSel ??
                  (() => {
                    for (let i = 0; i < sliceLen; i++) this.#sliceMatched[i] = i;
                    return { rows: this.#sliceMatched, count: sliceLen };
                  })();
                if (this.#hasUpdatedValidationError(batchedWrites, checkSel, sliceLen)) {
                  sliceFailed = true;
                }
              }
            }
          } catch (error) {
            if (this.signal.aborted) {
              this.context.arena.retireVarlen();
              this.#sliceOld?.reset(true);
              this.#sliceExcl?.reset(true);
              throw error;
            }
            sliceFailed = true;
          }
          if (sliceFailed) {
            this.context.arena.retireVarlen();
            this.#sliceOld?.reset(true);
            this.#sliceExcl?.reset(true);
            fallbackAt = sFrom;
            break;
          }
          if (matchedCount > 0 && batchedWrites !== null) {
            const locatorVector = this.#locator.vector;
            if (locatorVector.data.layout !== "f64") throw new TypeError("Conflict locator layout");
            locatorVector.data.values.set(this.#sliceLocators.subarray(0, sliceLen), 0);
            locatorVector.length = sliceLen;
            this.pool.trimStep();
            releaseIdle(this.grant);
            let updated: number;
            try {
              updated = await this.#update.update(
                {
                  length: sliceLen,
                  selection: matchSel,
                  columns: [locatorVector, ...batchedWrites],
                },
                null,
              );
            } catch (error) {
              this.context.arena.retireVarlen();
              this.#sliceOld?.reset(true);
              this.#sliceExcl?.reset(true);
              if (error instanceof CardinalityViolationError)
                throw new CardinalityViolationError(
                  this.table.id,
                  error.row,
                  "ON CONFLICT DO UPDATE",
                );
              throw error;
            }
            if (updated > 0) this.statement.noteFtsMutation(this.table.id, "upsert");
            this.counts.updated += updated;
          }
          this.context.arena.retireVarlen();
          this.#sliceOld?.reset(true);
          this.#sliceExcl?.reset(true);
        }
        if (fallbackAt >= 0) {
          for (let i = fallbackAt; i < existingCount; i++) {
            this.signal.throwIfAborted();
            const r = this.#updateRows[i] ?? 0;
            const loc = locators[r] ?? -1;
            const proposed = preparedAllCols.map((column) => sortRowView(column, r));
            await this.#updateExistingRow(proposed, loc, conflict);
          }
        }
        if (!insertsBeforeUpdates && insertCount > 0) {
          const insertSelection: Selection | null =
            insertCount === activeCount
              ? batch.selection
              : { rows: this.#insertRows, count: insertCount };
          await this.#insertRun(preparedTableCols, preparedAllCols, batch.length, insertSelection);
        }
        this.context.arena.retireVarlen();
        this.scope?.retire(this.table.id);
        return;
      }
    }
    // Path C: ordered execution using the ALREADY-COMPUTED batch conflict decisions (zero extra
    // arbiter index lookups), coalescing contiguous ConflictKind.none runs into bulk inserts and
    // tracking updated locators so a second proposal hitting an already-updated row raises 21000
    // before evaluating its WHERE clause (matching PostgreSQL).
    this.#batchUpdatedLocators.clear();
    let k = 0;
    while (k < activeCount) {
      this.signal.throwIfAborted();
      const firstRow = batch.selection?.rows[k] ?? k;
      const firstKind = kinds[firstRow];
      if (firstKind === ConflictKind.none) {
        let runCount = 0;
        while (k < activeCount) {
          const r = batch.selection?.rows[k] ?? k;
          if (kinds[r] !== ConflictKind.none) break;
          this.#insertRows[runCount++] = r;
          k++;
        }
        const runSelection: Selection = { rows: this.#insertRows, count: runCount };
        await this.#insertRun(preparedTableCols, preparedAllCols, batch.length, runSelection);
        this.context.arena.retireVarlen();
        continue;
      }
      if (firstKind === ConflictKind.statement || firstKind === ConflictKind.batch) {
        throw new CardinalityViolationError(this.table.id, firstRow, "ON CONFLICT DO UPDATE");
      }
      const loc = locators[firstRow] ?? -1;
      if (this.#batchUpdatedLocators.has(loc)) {
        throw new CardinalityViolationError(this.table.id, firstRow, "ON CONFLICT DO UPDATE");
      }
      const proposed = preparedAllCols.map((column) => sortRowView(column, firstRow));
      if (await this.#updateExistingRow(proposed, loc, conflict)) {
        this.#batchUpdatedLocators.add(loc);
      }
      k++;
    }
    this.#batchUpdatedLocators.clear();
    this.scope?.retire(this.table.id);
  }
  finish() {
    const finish = () => this.#project?.finish() ?? this.output.finish();
    return this.#hooks === undefined ? finish() : this.#hooks.flushAfter().then(finish);
  }
  abort(reason: unknown): void {
    // The memo's readers and charges go back now; a fetch in flight fails with the statement.
    this.#fetcher.close();
    this.#project?.abort(reason);
  }
  async close(): Promise<void> {
    await this.#pending.catch(() => undefined);
    this.#hooks?.close();
    this.#fetcher.close();
    this.#project = null;
    this.#assigned.close();
    this.#old.close();
    this.#sliceOld?.close();
    this.#sliceExcl?.close();
    this.#table = null;
  }
}
