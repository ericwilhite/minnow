/** One proposal at a time: arbitrate against prior writes before evaluating EXCLUDED. */
import type { TableDef } from "../access/catalog.js";
import {
  CardinalityViolationError,
  CheckViolationError,
  ClosedSetViolationError,
  ConflictKind,
  NotNullViolationError,
  type PrefetchedRows,
  type Statement,
} from "../access/modify.js";
import type { TableSnapshot } from "../access/snapshot.js";
import { ParseBudgetError } from "../page/group-aggregate.js";
import { VOLATILE_OR_SEQUENCE_FUNCTIONS } from "../ir/functions.js";
import type { ScalarExpr } from "../ir/ir.js";
import type { StatementRules } from "./statement-rules.js";
import { MemoryAdmissionError, type Grant } from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import type { PhysicalType } from "../types.js";
import {
  BATCH_ROWS,
  BATCH_TARGET_BYTES,
  newDictionaryId,
  type Batch,
  type Selection,
  type Vector,
} from "../vector/vector.js";
import { varlenMatchesString } from "../vector/varlen.js";
import { releaseIdle } from "./admission.js";
import { flatBytes } from "./agg/values.js";
import { ColumnStore } from "./column-store.js";
import { rowValueError } from "./errors.js";
import { compileExpr, type CompileContext } from "./kernels/compile.js";
import {
  ExpressionMemoryError,
  isValidSlot,
  flatOf,
  setValidity,
  slotIndex,
  type Compiled,
} from "./kernels/vectors.js";
import { ReturningProjector, requireReturningRules, type ModifyRel } from "./modify-returning.js";
import type { Operator, Transfer } from "./pipeline.js";
import {
  ensurePoolRoom,
  evalPoolWithRetry,
  offerPoolRoom,
  type RowExpressionHost,
} from "./row-expr-host.js";
import { rowHooksFor, type RowTriggerHooks } from "./row-hooks.js";
import type { ChunkReads } from "./scan.js";
import { sortRowView, SORT_ROW_VIEW_BYTES } from "./sort-row.js";
import type { Pool } from "./spill-pool.js";
import { memoryScanBufferBytes, stepRefused } from "./table-scan.js";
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
/** Rows an update that fails is no longer cut into halves for. */
const ROW_BY_ROW = 8;

function analyzeConflictExprs(
  exprs: readonly ScalarExpr[],
  tableColumnCount: number,
): {
  readonly oldColumns: ReadonlySet<number>;
  readonly excludedColumns: ReadonlySet<number>;
  readonly hasVolatileOrSequence: boolean;
} {
  const oldColumns = new Set<number>();
  const excludedColumns = new Set<number>();
  let hasVolatileOrSequence = false;
  const visit = (item: unknown): void => {
    if (item === null || typeof item !== "object" || ArrayBuffer.isView(item)) return;
    if (Array.isArray(item)) {
      for (const child of item) visit(child);
      return;
    }
    if ("op" in item) {
      const expr = item as ScalarExpr;
      if (expr.op === "column") {
        if (expr.index < tableColumnCount) oldColumns.add(expr.index);
        else if (expr.index < 2 * tableColumnCount)
          excludedColumns.add(expr.index - tableColumnCount);
      } else if (expr.op === "call" && VOLATILE_OR_SEQUENCE_FUNCTIONS.has(expr.fn))
        hasVolatileOrSequence = true;
    }
    for (const value of Object.values(item)) visit(value);
  };
  for (const expr of exprs) visit(expr);
  return { oldColumns, excludedColumns, hasVolatileOrSequence };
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

/** The rows an update writes, their values by assignment, and the rows it read. */
interface Updates {
  readonly old: PrefetchedRows;
  readonly selection: Selection;
  readonly values: readonly Vector[];
}

function gatherProposedColumn(
  column: Vector,
  rows: Uint16Array,
  rowCodes: Int32Array,
  length: number,
  words: number,
): Vector {
  if (column.form === "constant") return { ...column, length };
  const validity = column.validity === null ? null : new Uint32Array(words);
  if (validity !== null)
    for (let k = 0; k < length; k++)
      if (isValidSlot(column, rows[k] ?? 0)) setValidity(validity, k, true);
  if (column.form === "flat") {
    return {
      form: "dictionary",
      type: column.type,
      length,
      codes: rowCodes,
      validity,
      dictionary: column,
      dictionaryId: newDictionaryId(),
    };
  }
  const codes = new Int32Array(length);
  for (let k = 0; k < length; k++) codes[k] = column.codes[rows[k] ?? 0] ?? 0;
  return {
    form: "dictionary",
    type: column.type,
    length,
    codes,
    validity,
    dictionary: column.dictionary,
    dictionaryId: newDictionaryId(),
  };
}

/** Bytes the values of `selection`, or all, take where they are written out one by one. */
function varlenBytes(vector: Vector, selection: Selection | null): number {
  const { data } = flatOf(vector);
  if (data.layout !== "varlen") return 0;
  let bytes = 0;
  for (let k = 0; k < (selection?.count ?? vector.length); k++) {
    const slot = slotIndex(vector, selection?.rows[k] ?? k);
    bytes += (data.offsets[slot + 1] ?? 0) - (data.offsets[slot] ?? 0);
  }
  return bytes;
}

function isTrue(condition: Vector, row: number): boolean {
  const { data } = flatOf(condition);
  if (data.layout !== "bool") throw new TypeError("Conflict WHERE must be boolean");
  return isValidSlot(condition, row) && data.values[slotIndex(condition, row)] === 1;
}

export class UpsertWriter implements Operator {
  readonly #assignedIds: readonly number[];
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
  readonly #existingRows: Uint16Array;
  readonly #matchedRows: Uint16Array;
  /** Old rows of a batch that this batch has met, and those it has updated. */
  readonly #seenLocators = new Set<number>();
  readonly #updatedLocators = new Set<number>();
  readonly #notNullCols: readonly number[];
  readonly #closedSetCols: readonly ClosedSetColSpec[];
  readonly #indexLimitSpecs: readonly IndexLimitSpec[];
  readonly #updateIndexLimitSpecs: readonly UpdateIndexLimitSpec[];
  readonly #hasOrderSensitiveConstraints: boolean;
  readonly #updatesArbiter: boolean;
  readonly #canBatchUpdate: boolean;
  /**
   * True when an updated composite index key cannot be size-checked in batch (e.g. keeps an
   * unassigned dynamic column), but WHERE can still be evaluated in batch so skipped rows avoid
   * row-by-row fetches and only matching rows fall through without halving.
   */
  readonly #canBatchWhere: boolean;
  /** Rows an update computes together: fewer once they took too much memory. */
  #togetherRows = BATCH_ROWS;
  /** Positions of the old row's columns the update reads. */
  readonly #oldColumns: ReadonlySet<number>;
  /** Positions of the old row's columns WHERE alone reads. */
  readonly #whereOldColumns: ReadonlySet<number>;
  /** Catalog column ids fetched from old rows during batched DO UPDATE. */
  readonly #readOldColumnIds: ReadonlySet<number>;
  /** Catalog column ids fetched from old rows during WHERE-only filtering. */
  readonly #whereOldColumnIds: ReadonlySet<number>;
  readonly #assignmentPositions: readonly number[];
  readonly #generatedPositions: readonly number[];
  readonly #unassignedPositions: readonly number[];
  readonly #readsExcludedGenerated: boolean;
  readonly #proposedGen: ColumnStore | null;
  readonly #locator: ReturnType<CompileContext["arena"]["flat"]>;
  readonly #old: ColumnStore;
  readonly #assigned: ColumnStore;
  readonly #kernels: UpsertExpressions;
  readonly #sequenceAttempt = { value: 0 };
  readonly #rowHost: RowExpressionHost | undefined;
  #project: ReturningProjector | null;
  /** One reusable fetch of the conflicting rows for the statement (its reader memo included). */
  readonly #fetcher: PointFetcher;
  /** Pool room the last row's fetch had to ask for, 0 when it needed none. */
  #fetchRoom = 0;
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
    this.#existingRows = new Uint16Array(BATCH_ROWS);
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
    this.#generatedPositions = table.columns.flatMap((column, pos) =>
      column.generatedSql !== null ? [pos] : [],
    );
    const assignedSet = new Set(this.#assignmentPositions);
    this.#unassignedPositions = table.columns.flatMap((_, pos) =>
      assignedSet.has(pos) ? [] : [pos],
    );
    this.#updateIndexLimitSpecs = buildUpdateIndexLimitSpecs(table, this.#assignmentPositions);
    this.#proposedGen =
      rel.deferGenerated === true && this.#generatedPositions.length > 0
        ? new ColumnStore(
            this.#generatedPositions.map((pos) => {
              const column = table.columns[pos];
              if (column === undefined) throw new TypeError("Missing generated column");
              return column.type;
            }),
            pool,
            { chunkRows: BATCH_ROWS },
          )
        : null;
    this.#togetherRows = Math.min(BATCH_ROWS, context.arena.capacity);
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
    this.#assignedIds = assignments.map(({ column }) => column);
    this.#insert = statement.table(table.id);
    this.#update = statement.table(table.id, {
      assigned: this.#assignedIds,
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
    this.#kernels = new UpsertExpressions(rel, {
      ...context,
      input: upsertTypes(rel),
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
    const { oldColumns, excludedColumns, hasVolatileOrSequence } = analyzeConflictExprs(
      conflictExprs,
      table.columns.length,
    );
    this.#oldColumns = oldColumns;
    const whereOldColumns = conflict?.where
      ? analyzeConflictExprs([conflict.where], table.columns.length).oldColumns
      : new Set<number>();
    this.#whereOldColumns = whereOldColumns;
    const readOldColumnIds = new Set<number>();
    for (const pos of oldColumns) {
      const col = table.columns[pos];
      if (col !== undefined) readOldColumnIds.add(col.id);
    }
    for (const pos of this.#unassignedPositions) {
      const col = table.columns[pos];
      if (col !== undefined) readOldColumnIds.add(col.id);
    }
    // Every enforced FK has a supporting index in `table.indexes` (access/catalog.ts), so
    // iterating `table.indexes` covers all indexed and enforced foreign-key columns.
    for (const index of table.indexes) {
      for (const id of index.columnIds) readOldColumnIds.add(id);
    }
    const triggerOld = statement.triggers?.oldColumns(table.id, "update");
    if (triggerOld != null) {
      for (const id of triggerOld) readOldColumnIds.add(id);
    }
    this.#readOldColumnIds = readOldColumnIds;
    const whereOldColumnIds = new Set<number>();
    for (const pos of whereOldColumns) {
      const col = table.columns[pos];
      if (col !== undefined) whereOldColumnIds.add(col.id);
    }
    this.#whereOldColumnIds = whereOldColumnIds;
    this.#readsExcludedGenerated = this.#generatedPositions.some((pos) => excludedColumns.has(pos));
    const hasUncheckableUpdateIndexKey = this.#updateIndexLimitSpecs.some(
      (spec) =>
        spec.alwaysExceeds ||
        spec.hasUnchangedDynamic ||
        (!spec.scalar && spec.fixedCost > spec.limit),
    );
    const canBatchExpr =
      !hasVolatileOrSequence && (context.params.pendingInitSlots?.size ?? 0) === 0;
    this.#canBatchUpdate = canBatchExpr && !hasUncheckableUpdateIndexKey;
    this.#canBatchWhere =
      canBatchExpr && hasUncheckableUpdateIndexKey && this.#kernels.where !== null;
  }
  push(batch: Batch, transfer?: Transfer): "blocked" {
    this.#pending = this.#write(batch).finally(() => transfer?.release());
    return "blocked";
  }
  ready(): Promise<void> {
    return this.#pending;
  }
  /**
   * Copies the old row at `locator` to `#old`. A step of its scan that is refused memory is taken
   * again with more room, whichever account refused it. The room grows twofold while that is free,
   * so that a wide row is not read again for each of its pages, and the next row starts with it.
   */
  async #fetch(locator: number): Promise<void> {
    const { pool, grant, signal } = this;
    const snapshot = this.statement.view;
    const guard = retryGuard("upsert fetch");
    if (this.#fetchRoom > 0) await offerPoolRoom(pool, grant, this.#fetchRoom);
    let need = 0;
    for (;;) {
      signal.throwIfAborted();
      this.#old.reset(true);
      try {
        const original = (this.#table ??= await snapshot.table(this.table.id, { budget: pool }));
        await this.#fetcher.fetch(original, snapshot.pages, locator, this.#old);
        if (need > 0) this.#fetchRoom = need;
        return;
      } catch (error) {
        if (!stepRefused(error) && !(error instanceof ParseBudgetError)) throw error;
        const refused = error.bytes ?? 0;
        need = Math.max(need + Math.max(65536, refused), pool.room + refused);
        guard.round(need);
        if (await offerPoolRoom(pool, grant, 2 * need)) need *= 2;
        else await ensurePoolRoom(pool, grant, need, signal, this.#rowHost?.onRefuse);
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
  #evaluate(kernel: Compiled, batch: Batch, rows: Selection | null): Vector | Promise<Vector> {
    return this.#rowHost !== undefined && this.#rowHost.nodeCount > 0
      ? this.#rowHost.evalAsync(() => kernel.evaluate(batch, rows))
      : kernel.evaluate(batch, rows);
  }
  /** Writes updated rows, whose old ones are among `prefetched`. */
  async #writeUpdates(batch: Batch, prefetched?: PrefetchedRows): Promise<number> {
    let updated: number;
    try {
      updated = await this.#update.update(batch, null, prefetched);
    } catch (error) {
      if (error instanceof CardinalityViolationError)
        throw new CardinalityViolationError(this.table.id, error.row, "ON CONFLICT DO UPDATE");
      throw error;
    }
    if (updated > 0) this.statement.noteFtsMutation(this.table.id, "upsert");
    this.counts.updated += updated;
    return updated;
  }
  /**
   * DO UPDATE of the old rows that `rows` of a proposed batch conflict with, in that order. They
   * are computed together, and in halves where one of them fails or memory is short: the error is
   * the first failing row's, and the rows before it are written.
   */
  async #updateRows(proposed: Batch, rows: Uint16Array): Promise<void> {
    if (this.#canBatchWhere && rows.length > 1 && this.#togetherRows > 1) {
      if (rows.length > this.#togetherRows) {
        const half = rows.length >>> 1;
        await this.#updateRows(proposed, rows.subarray(0, half));
        await this.#updateRows(proposed, rows.subarray(half));
        return;
      }
      const matched = await this.#filterMatchingRows(proposed, rows);
      if (matched !== null) {
        for (const row of matched) {
          this.signal.throwIfAborted();
          const locator = this.#batchConflicts.locators[row] ?? -1;
          const values = proposed.columns.map((column) => sortRowView(column, row));
          if (await this.#updateExistingRow(values, locator)) this.#updatedLocators.add(locator);
        }
        return;
      }
      if (rows.length > ROW_BY_ROW) {
        const half = rows.length >>> 1;
        await this.#updateRows(proposed, rows.subarray(0, half));
        await this.#updateRows(proposed, rows.subarray(half));
        return;
      }
    } else {
      const together = this.#canBatchUpdate && rows.length > 1 && rows.length <= this.#togetherRows;
      if (together && (await this.#updateTogether(proposed, rows))) return;
      if (this.#canBatchUpdate && rows.length > ROW_BY_ROW) {
        const half = rows.length >>> 1;
        await this.#updateRows(proposed, rows.subarray(0, half));
        await this.#updateRows(proposed, rows.subarray(half));
        return;
      }
    }
    for (const row of rows) {
      this.signal.throwIfAborted();
      const locator = this.#batchConflicts.locators[row] ?? -1;
      const values = proposed.columns.map((column) => sortRowView(column, row));
      if (await this.#updateExistingRow(values, locator)) this.#updatedLocators.add(locator);
    }
  }
  /** Evaluates WHERE for `rows` together and returns matching row indices, or null to retry smaller. */
  async #filterMatchingRows(proposed: Batch, rows: Uint16Array): Promise<Uint16Array | null> {
    this.signal.throwIfAborted();
    const charge = { bytes: 0 };
    try {
      let updates: Updates | null;
      try {
        updates = await this.#compute(proposed, rows, charge, true);
      } catch (error) {
        if (this.signal.aborted) throw error;
        if (rowValueError(error)) return null;
        updates = null;
      }
      if (updates === null) {
        this.#togetherRows = rows.length >>> 1;
        return null;
      }
      const { selection } = updates;
      if (selection.count === 0) return new Uint16Array(0);
      const out = new Uint16Array(selection.count);
      for (let i = 0; i < selection.count; i++) out[i] = rows[selection.rows[i] ?? 0] ?? 0;
      return out;
    } finally {
      this.pool.free(charge.bytes);
      this.context.arena.retireVarlen();
    }
  }
  /** Computes all of `rows` and then writes them, or gives false with nothing written. */
  async #updateTogether(proposed: Batch, rows: Uint16Array): Promise<boolean> {
    this.signal.throwIfAborted();
    const length = rows.length;
    this.context.arena.assertBatch(length);
    const charge = { bytes: 0 };
    const generated = this.rel.deferGenerated === true;
    try {
      let updates: Updates | null;
      try {
        updates = await this.#compute(proposed, rows, charge);
      } catch (error) {
        if (this.signal.aborted) throw error;
        if (rowValueError(error)) return false;
        updates = null;
      }
      if (updates === null) {
        this.#togetherRows = rows.length >>> 1;
        return false;
      }
      const { selection, values, old } = updates;
      if (selection.count === 0) return true;
      let writeValues: readonly Vector[] = values;
      if (generated) {
        const scope = this.scope;
        if (!scope) throw new TypeError("Generated upsert needs bound row rules");
        const nextCols: Vector[] = new Array<Vector>(this.table.columns.length);
        for (const at of this.#unassignedPositions) {
          const existing = old.values[at];
          if (existing === undefined) throw new TypeError("Missing old column");
          nextCols[at] = existing;
        }
        for (let j = 0; j < this.#assignmentPositions.length; j++) {
          const at = this.#assignmentPositions[j] ?? -1;
          const value = values[j];
          if (at < 0 || value === undefined) throw new TypeError("Missing conflict assignment");
          nextCols[at] = value;
        }
        const prepareSelection = selection.count === length ? null : selection;
        let completed: readonly Vector[];
        try {
          completed = await scope.prepare(
            this.table.id,
            { length, selection: prepareSelection, columns: nextCols },
            true,
            this.pool,
            this.grant,
            this.signal,
          );
        } catch (error) {
          if (this.signal.aborted) throw error;
          if (error instanceof ExpressionMemoryError) {
            this.#togetherRows = rows.length >>> 1;
            return false;
          }
          if (
            rowValueError(error) ||
            error instanceof CheckViolationError ||
            error instanceof NotNullViolationError ||
            error instanceof ClosedSetViolationError
          )
            return false;
          throw error;
        }
        writeValues = this.#assignmentPositions.map((at) => {
          const value = completed[at];
          if (at < 0 || value === undefined)
            throw new TypeError("Missing generated conflict assignment");
          return value;
        });
      }
      // The writer finds a key too long only once it has checked the values of every row.
      if (this.#hasOversizedUpdatedIndexKey(writeValues, selection, length)) return false;
      const targets = this.#locator.vector;
      if (targets.data.layout !== "f64") throw new TypeError("Conflict locator layout");
      targets.length = length;
      for (let k = 0; k < selection.count; k++) {
        const row = selection.rows[k] ?? 0;
        const locator = old.locators[row] ?? -1;
        targets.data.values[row] = locator;
        this.#updatedLocators.add(locator);
      }
      this.pool.trimStep();
      releaseIdle(this.grant);
      const runUpdate = () =>
        this.#writeUpdates({ length, selection, columns: [targets, ...writeValues] }, old);
      if (generated && this.scope) await this.scope.withPrevalidated(this.table.id, runUpdate);
      else await runUpdate();
      return true;
    } finally {
      if (generated) this.scope?.retire(this.table.id);
      this.pool.free(charge.bytes);
      this.context.arena.retireVarlen();
    }
  }
  /**
   * Reads the old rows of `rows` (`charge` counts them) and evaluates WHERE and the assignments
   * over a dense `rows.length`-row batch (`<= arena.capacity`) aligned 1:1 with `read`.
   * Null where the values take more than a batch's worth of memory.
   */
  async #compute(
    proposed: Batch,
    rows: Uint16Array,
    charge: { bytes: number },
    whereOnly = false,
  ): Promise<Updates | null> {
    const n = this.table.columns.length;
    const length = rows.length;
    this.context.arena.assertBatch(length);
    const tooLarge = (
      values: ReadonlyArray<Vector | undefined>,
      selection: Selection | null,
    ): boolean =>
      rows.length > ROW_BY_ROW &&
      values.reduce(
        (sum, vector) => (vector === undefined ? sum : sum + varlenBytes(vector, selection)),
        0,
      ) > BATCH_TARGET_BYTES;
    this.pool.trimStep();
    releaseIdle(this.grant);
    const locators = Array.from(rows, (row) => this.#batchConflicts.locators[row] ?? -1);
    const readCols = whereOnly ? this.#whereOldColumnIds : this.#readOldColumnIds;
    const read = await this.#update.read(locators, readCols);
    if (tooLarge(read, null)) return null;
    let identity = proposed.length === length;
    if (identity) {
      for (let k = 0; k < length; k++) {
        if ((rows[k] ?? -1) !== k) {
          identity = false;
          break;
        }
      }
    }
    const words = Math.ceil(length / 32);
    let gatherBytes = 0;
    if (!identity) {
      gatherBytes += 4 * length;
      for (const column of proposed.columns) {
        if (column.form === "constant") continue;
        if (column.validity !== null) gatherBytes += 4 * words;
        if (column.form === "dictionary") gatherBytes += 4 * length;
      }
    }
    const bytes = read.reduce(
      (sum, column) => (column?.form === "flat" ? sum + flatBytes(column) : sum),
      gatherBytes,
    );
    await ensurePoolRoom(this.pool, this.grant, bytes, this.signal, this.#rowHost?.onRefuse);
    if (!this.pool.allocate(bytes)) throw new ExpressionMemoryError(bytes);
    charge.bytes = bytes;
    let compactCols: readonly Vector[];
    if (identity) {
      compactCols = proposed.columns;
    } else {
      const rowCodes = new Int32Array(length);
      for (let k = 0; k < length; k++) rowCodes[k] = rows[k] ?? 0;
      compactCols = proposed.columns.map((column) =>
        gatherProposedColumn(column, rows, rowCodes, length, words),
      );
    }
    const before = compactCols.slice(0, n);
    for (const at of whereOnly ? this.#whereOldColumns : this.#oldColumns) {
      const existing = read[at];
      if (existing === undefined) throw new TypeError("Missing old column");
      before[at] = existing;
    }
    const { where, assignments } = this.#kernels;
    const input: Batch = {
      length,
      selection: null,
      columns: [
        ...before,
        ...compactCols.slice(0, n),
        ...assignments.map(() => this.#locator.vector),
        ...compactCols.slice(n),
      ],
    };
    return evalPoolWithRetry(
      {
        label: "upsert expression",
        signal: this.signal,
        arena: this.context.arena,
        pool: this.pool,
        grant: this.grant,
        host: this.#rowHost,
      },
      async () => {
        let selection: Selection;
        if (where !== null) {
          const condition = await this.#evaluate(where, input, null);
          let count = 0;
          for (let k = 0; k < length; k++) if (isTrue(condition, k)) this.#matchedRows[count++] = k;
          selection = { rows: this.#matchedRows, count };
        } else {
          for (let k = 0; k < length; k++) this.#matchedRows[k] = k;
          selection = { rows: this.#matchedRows, count: length };
        }
        const values: Vector[] = [];
        const evalSelection = selection.count === length ? null : selection;
        if (!whereOnly && selection.count > 0)
          for (const kernel of assignments)
            values.push(await this.#evaluate(kernel, input, evalSelection));
        const old: PrefetchedRows = {
          locators,
          columnIds: this.#columnIds,
          values: read,
          readColumns: readCols,
        };
        return tooLarge(values, evalSelection) ? null : { selection, values, old };
      },
    );
  }
  async #updateExistingRow(proposed: readonly Vector[], locator: number): Promise<boolean> {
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
        const { where, assignments } = this.#kernels;
        if (where !== null && !isTrue(await this.#evaluate(where, evaluate, null), 0)) return false;
        for (const [j, kernel] of assignments.entries())
          values[2 * n + j] = await this.#evaluate(kernel, evaluate, null);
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
    for (let j = 0; j < this.#kernels.assignments.length; j++) {
      const at = this.#assignmentPositions[j] ?? -1,
        value = assigned[j];
      if (at < 0 || !value) throw new TypeError("Missing conflict assignment");
      next[at] = value;
    }
    const proposedRow: Batch = { length: 1, selection: null, columns: next };
    const following = this.#update.followed?.(proposedRow, {
      update: { old: current, assigned: this.#assignedIds },
    });
    const followed = (following instanceof Promise ? await following : following) ?? proposedRow;
    next = [...followed.columns];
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
    for (let j = 0; j < this.#kernels.assignments.length; j++) {
      // The writer follows the assigned references itself: one assigned in part changes others.
      const value =
        followed === proposedRow ? next[this.#assignmentPositions[j] ?? -1] : assigned[j];
      if (!value) throw new TypeError("Missing generated conflict assignment");
      writes.push(value);
    }
    this.pool.trimStep();
    releaseIdle(this.grant);
    // The row just fetched is the update's old version: it need not read it again.
    const update = () =>
      this.#writeUpdates(
        { length: 1, selection: null, columns: [locatorVector, ...writes] },
        { locators: [locator], columnIds: this.#columnIds, values: current },
      );
    const updated = this.scope
      ? await this.scope.withPrevalidated(this.table.id, update)
      : await update();
    if (updated > 0) await this.#hooks?.after("update", current, next);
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
        await this.#hooks?.after("insert", null, proposed.slice(0, n));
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
        await this.#updateExistingRow(proposed, locator);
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
  async #write(given: Batch): Promise<void> {
    const conflict = this.rel.onConflict;
    if (!conflict) throw new TypeError("Missing ON CONFLICT clause");
    const activeCount = given.selection?.count ?? given.length;
    if (activeCount === 0) return;
    const n = this.table.columns.length;
    // A row proposed under a retired primary key is the row of its current one.
    const byKey =
      conflict.action === "update" && conflict.arbiters.includes(this.table.primaryKey ?? -1);
    const proposed: Batch = { ...given, columns: given.columns.slice(0, n) };
    const followed = this.#insert.followed?.(proposed, { retired: byKey ? "follow" : "keep" });
    const rows = (followed instanceof Promise ? await followed : followed) ?? proposed;
    const batch: Batch =
      rows === proposed
        ? given
        : { ...given, columns: [...rows.columns, ...given.columns.slice(n)] };
    // Skip batching when RETURNING is present so per-row RETURNING expressions (e.g. 10/v)
    // evaluate in exact proposal order before later rows' constraint checks.
    const canTryBatch =
      activeCount > 1 &&
      this.#hooks === undefined &&
      batch.length <= this.#batchConflicts.kinds.length &&
      this.#project === null &&
      !this.#updatesArbiter;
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
    if (
      batch.length > this.#insertRows.length ||
      batch.length > this.#existingRows.length ||
      batch.length > this.#matchedRows.length
    )
      throw new RangeError(
        `Upsert batch length ${String(batch.length)} exceeds fixed row buffer capacity`,
      );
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
    const { kinds, locators } = this.#batchConflicts;
    const rowAt = (k: number): number => batch.selection?.rows[k] ?? k;
    let inserts = 0;
    let existing = 0;
    /** Two proposed rows meet. */
    let repeats = false;
    let turns = 0;
    let last: number | undefined;
    this.#seenLocators.clear();
    for (let k = 0; k < activeCount; k++) {
      const row = rowAt(k);
      const kind = kinds[row];
      if (kind !== last) turns++;
      last = kind;
      if (kind === ConflictKind.none) this.#insertRows[inserts++] = row;
      else if (kind === ConflictKind.existing) {
        this.#existingRows[existing++] = row;
        const locator = locators[row] ?? -1;
        repeats ||= this.#seenLocators.has(locator);
        this.#seenLocators.add(locator);
      } else repeats = true;
    }
    const twoWrites = !repeats && (turns <= 2 || !this.#hasOrderSensitiveConstraints);
    const insertsFirst = twoWrites && kinds[rowAt(0)] === ConflictKind.none;
    const needsSavedProposedGen =
      this.rel.deferGenerated === true &&
      conflict.action === "update" &&
      existing > 0 &&
      (this.#readsExcludedGenerated || (inserts > 0 && !insertsFirst));
    if (needsSavedProposedGen && this.#proposedGen !== null) {
      const store = this.#proposedGen;
      store.reset(true);
      const genVectors = this.#generatedPositions.map((pos) => {
        const vector = preparedTableCols[pos];
        if (vector === undefined) throw new TypeError("Missing proposed generated column");
        return vector;
      });
      try {
        const need =
          store.fixedBytes(batch.length) + genVectors.reduce((s, v) => s + flatBytes(flatOf(v)), 0);
        await ensurePoolRoom(
          this.pool,
          this.grant,
          need + 65536,
          this.signal,
          this.#rowHost?.onRefuse,
        );
        if (store.append(genVectors, null, 0, batch.length) !== batch.length)
          throw new ExpressionMemoryError(need);
      } catch (error) {
        store.reset(true);
        this.scope?.retire(this.table.id);
        this.context.arena.retireVarlen();
        if (
          !this.signal.aborted &&
          (error instanceof ExpressionMemoryError || error instanceof MemoryAdmissionError)
        ) {
          await this.#writeRowByRow(batch, conflict);
          return;
        }
        throw error;
      }
      const saved = store.vectors();
      const copiedTableCols = [...preparedTableCols];
      for (let i = 0; i < this.#generatedPositions.length; i++) {
        const pos = this.#generatedPositions[i];
        const vector = saved[i];
        if (pos === undefined || vector === undefined)
          throw new TypeError("Missing saved generated column");
        copiedTableCols[pos] = vector;
      }
      preparedTableCols = copiedTableCols;
      preparedAllCols =
        batch.columns.length === n
          ? preparedTableCols
          : [...preparedTableCols, ...batch.columns.slice(n)];
      this.scope?.retire(this.table.id);
    }
    const retireUnusedProposedGen = (): void => {
      if (!this.rel.deferGenerated || needsSavedProposedGen) return;
      const liveCols = [...preparedAllCols];
      for (const pos of this.#generatedPositions) {
        const placeholder = batch.columns[pos];
        if (placeholder !== undefined) liveCols[pos] = placeholder;
      }
      preparedAllCols = liveCols;
      this.scope?.retire(this.table.id);
    };
    const insert = async (count: number): Promise<void> => {
      if (count === 0) return;
      const rows = count === activeCount ? batch.selection : { rows: this.#insertRows, count };
      await this.#insertRun(preparedTableCols, preparedAllCols, batch.length, rows);
      this.context.arena.retireVarlen();
    };
    const update = (count: number): Promise<void> =>
      this.#updateRows(
        { length: batch.length, selection: null, columns: preparedAllCols },
        this.#existingRows.subarray(0, count),
      );
    this.#updatedLocators.clear();
    try {
      if (conflict.action === "nothing") await insert(inserts);
      else if (twoWrites) {
        // No row's outcome depends on another one's: all inserts and all updates are two writes.
        if (insertsFirst) await insert(inserts);
        if (existing > 0) {
          retireUnusedProposedGen();
          await update(existing);
        }
        if (!insertsFirst) await insert(inserts);
      } else {
        // In the proposed order, rows of one outcome at a time. PostgreSQL refuses a second update
        // of a row, before it asks WHERE; a row that WHERE left alone may be proposed again.
        for (let k = 0; k < activeCount;) {
          this.signal.throwIfAborted();
          const first = rowAt(k);
          const kind = kinds[first];
          if (kind === ConflictKind.none) {
            let count = 0;
            for (; k < activeCount && kinds[rowAt(k)] === kind; k++)
              this.#insertRows[count++] = rowAt(k);
            await insert(count);
            continue;
          }
          if (kind !== ConflictKind.existing || this.#updatedLocators.has(locators[first] ?? -1))
            throw new CardinalityViolationError(this.table.id, first, "ON CONFLICT DO UPDATE");
          let count = 0;
          this.#seenLocators.clear();
          for (; k < activeCount && kinds[rowAt(k)] === kind; k++) {
            const row = rowAt(k);
            const locator = locators[row] ?? -1;
            if (this.#seenLocators.has(locator) || this.#updatedLocators.has(locator)) break;
            this.#seenLocators.add(locator);
            this.#existingRows[count++] = row;
          }
          retireUnusedProposedGen();
          await update(count);
        }
      }
    } finally {
      this.#proposedGen?.reset(true);
      this.scope?.retire(this.table.id);
    }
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
    this.#proposedGen?.close();
    this.#table = null;
  }
}
