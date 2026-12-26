/**
 * Pre-compiled single-row trigger body execution shared by `row-trigger-hooks.ts` and
 * `body-host.ts` (non-batched row-by-row triggers).
 *
 * Avoids per-row planning, `QueryRuntime` / `PrepaidQueryGovernor` setup, parameter re-binding,
 * `RangeCursor` / `TableScan` construction, and `ResultFrame` copying for simple trigger bodies:
 * - INSERT over `[project | filter]* -> values` (plain VALUES, SELECT without FROM, conditional INSERT)
 * - Keyed UPDATE / DELETE over `project -> filter* -> (keyLookup | equality scan)` on a valid index
 *
 * Any unsupported shape, high fanout (> 64 matched rows), or memory shortfall before writing returns
 * `"fallback"` so the caller runs the general query path with identical PostgreSQL semantics.
 */
import type { CatalogView, IndexDef, TableDef } from "../access/catalog.js";
import type { TriggerBody } from "../access/trigger-def.js";
import type { SequenceAccess } from "../access/write-path.js";
import { rowValueError, type ExecutionError } from "../exec/errors.js";
import type { SequenceSession } from "../exec/executor.js";
import { compileExpr, PendingSequenceError, type CompileContext } from "../exec/kernels/compile.js";
import {
  ExpressionMemoryError,
  copyFixedSlot,
  flatOf,
  isValidSlot,
  OutputArena,
  slotIndex,
  type Compiled,
} from "../exec/kernels/vectors.js";
import { clockParameter } from "../exec/parameters.js";
import { RowExpressionHost } from "../exec/row-expr-host.js";
import { sortRowView } from "../exec/sort-row.js";
import type { PhysicalPlan, Rel, ScalarExpr } from "../ir/ir.js";
import { encodeKeyBatch, KeyBatch, type KeyColumn } from "../keys/key-encoding.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import { allocateFlat, type Batch, type FlatVector, type Vector } from "../vector/vector.js";
import { ReadDeniedError } from "../access/space.js";
import { PageBudgetError } from "../page/reader.js";
import { ViewIndex, type TableSnapshotImpl } from "../write/view.js";
import { callsVolatile } from "./sequence-order.js";

/** Work counters for tests (counts direct executions and fallbacks, never wall time). */
export const directTriggerBodyWork = { directRuns: 0, fallbacks: 0 };
/** Test switch to exercise the general query-in-body fallback path directly. */
export const directTriggerBodyTuning = { enabled: true };

/** Maximum target rows one direct keyed firing handles before falling back to streaming. */
const DIRECT_MAX_MATCHES = 64;

const BYTE_COLLATIONS: ReadonlyArray<string | null> = [null, "C", "POSIX", "default", "ucs_basic"];

type Modify = Extract<Rel, { op: "modify" }>;

export interface DirectBodyContext {
  readonly charge: ByteCharge;
  readonly statementTime: bigint;
  readonly sequences: SequenceAccess | null;
  readonly sequenceSession: SequenceSession | null;
  readonly signal: AbortSignal;
}

/** One matched row read from the target table. */
export interface DirectKeyedMatch {
  readonly locator: number;
  readonly rowId: number;
  /** Target table columns in catalog order (all columns if `fullOld`, else unread ones are missing/constant). */
  readonly oldColumns: readonly Vector[];
  /** For UPDATE: new values in `assigned` order; empty for DELETE. */
  readonly assignedValues: readonly Vector[];
}

export type DirectInsertOutcome =
  | {
      readonly kind: "ok";
      readonly rows: ReadonlyArray<readonly Vector[]>;
      readonly terminal: ExecutionError | null;
    }
  | { readonly kind: "fallback" };

export type DirectKeyedOutcome =
  | {
      readonly kind: "ok";
      readonly matches: readonly DirectKeyedMatch[];
      readonly terminal: ExecutionError | null;
    }
  | { readonly kind: "fallback" };

/** Row reader callback supplied by the caller (e.g. `statement.readRowColumns` or `NativePrefixImages`). */
export type DirectRowReader = (
  table: TableSnapshotImpl,
  locators: readonly number[],
  rowIds: readonly number[],
  read: ReadonlySet<number> | null,
) => Promise<readonly Vector[] | null>;

function rebind(
  expr: ScalarExpr,
  column: (index: number) => ScalarExpr | null,
  param: (slot: number, type: PhysicalType) => ScalarExpr | null,
): ScalarExpr | null {
  const map = (inner: ScalarExpr): ScalarExpr | null => rebind(inner, column, param);
  switch (expr.op) {
    case "column":
      return column(expr.index);
    case "param": {
      const bound = param(expr.slot, expr.type);
      return bound !== null && samePhysicalType(bound.type, expr.type) ? bound : null;
    }
    case "literal":
      return expr;
    case "cast": {
      const input = map(expr.input);
      return input === null ? null : { ...expr, input };
    }
    case "call":
    case "and":
    case "or": {
      const args: ScalarExpr[] = [];
      for (const child of expr.args) {
        const mapped = map(child);
        if (mapped === null) return null;
        args.push(mapped);
      }
      return { ...expr, args };
    }
    case "compare":
    case "distinctFrom": {
      const left = map(expr.left);
      const right = map(expr.right);
      return left === null || right === null ? null : { ...expr, left, right };
    }
    case "not":
    case "isNull": {
      const arg = map(expr.arg);
      return arg === null ? null : { ...expr, arg };
    }
    case "like": {
      const arg = map(expr.arg);
      const pattern = map(expr.pattern);
      return arg === null || pattern === null ? null : { ...expr, arg, pattern };
    }
    case "inList": {
      const arg = map(expr.arg);
      if (arg === null) return null;
      const list: ScalarExpr[] = [];
      for (const item of expr.list) {
        const mapped = map(item);
        if (mapped === null) return null;
        list.push(mapped);
      }
      return { ...expr, arg, list };
    }
    case "case": {
      const branches: Array<{ readonly when: ScalarExpr; readonly then: ScalarExpr }> = [];
      for (const branch of expr.branches) {
        const when = map(branch.when);
        const then = map(branch.then);
        if (when === null || then === null) return null;
        branches.push({ when, then });
      }
      const otherwise = expr.otherwise === null ? null : map(expr.otherwise);
      if (expr.otherwise !== null && otherwise === null) return null;
      return { ...expr, branches, otherwise };
    }
  }
}

function conjuncts(expr: ScalarExpr): readonly ScalarExpr[] {
  return expr.op === "and" ? expr.args.flatMap(conjuncts) : [expr];
}

function conjunction(parts: readonly ScalarExpr[]): ScalarExpr | null {
  const [first] = parts;
  if (first === undefined) return null;
  return parts.length === 1 ? first : { op: "and", args: parts, type: { kind: "bool" } };
}

function columnsOf(expr: ScalarExpr, out: Set<number>): void {
  rebind(
    expr,
    (index) => {
      out.add(index);
      return expr;
    },
    (slot, type) => ({ op: "param", slot, type }),
  );
}

function eventOnly(expr: ScalarExpr, bindingCount: number): boolean {
  const cols = new Set<number>();
  columnsOf(expr, cols);
  for (const at of cols) if (at >= bindingCount) return false;
  return true;
}

function makeParamMapper(
  body: TriggerBody,
  plan: PhysicalPlan,
): (slot: number, type: PhysicalType) => ScalarExpr | null {
  return (slot, type) => {
    if (slot === plan.clockSlot) return { op: "param", slot: 0, type };
    const binding = body.bindings[slot];
    if (binding === undefined || !samePhysicalType(binding.type, type)) return null;
    return { op: "column", index: slot, type: binding.type };
  };
}

interface InsertSpec {
  readonly kind: "insert";
  readonly target: TableDef;
  readonly rows: ReadonlyArray<{
    readonly filters: readonly ScalarExpr[];
    readonly cells: readonly ScalarExpr[];
  }>;
}

interface KeyedSpec {
  readonly kind: "update" | "delete";
  readonly target: TableDef;
  readonly index: IndexDef;
  readonly assigned: readonly number[];
  readonly eventFilter: ScalarExpr | null;
  readonly keyTuples: ReadonlyArray<readonly ScalarExpr[]>;
  readonly rowFilter: ScalarExpr | null;
  readonly values: readonly ScalarExpr[];
  readonly readColumns: ReadonlySet<number>;
}

function analyzeInsert(
  body: TriggerBody,
  plan: PhysicalPlan,
  root: Modify,
  target: TableDef,
): InsertSpec | null {
  const param = makeParamMapper(body, plan);
  const steps: Array<Extract<Rel, { op: "project" | "filter" }>> = [];
  let node: Rel = root.input;
  while (node.op === "project" || node.op === "filter") {
    steps.push(node);
    node = node.input;
  }
  if (node.op !== "values" || node.rows.length === 0) return null;
  const none = (): null => null;
  const outRows: Array<{
    readonly filters: readonly ScalarExpr[];
    readonly cells: readonly ScalarExpr[];
  }> = [];
  for (const rawRow of node.rows) {
    let current: ScalarExpr[] = [];
    for (const expr of rawRow) {
      const mapped = rebind(expr, none, param);
      if (mapped === null) return null;
      current.push(mapped);
    }
    const filters: ScalarExpr[] = [];
    for (let s = steps.length - 1; s >= 0; s--) {
      const step = steps[s];
      if (step === undefined) return null;
      if (step.op === "filter") {
        const taken = new Set<number>();
        const mapped = rebind(
          step.predicate,
          (index) => {
            const value = current[index];
            if (value === undefined) return null;
            if (taken.has(index) && callsVolatile(value)) return null;
            taken.add(index);
            return value;
          },
          param,
        );
        if (mapped === null) return null;
        filters.push(mapped);
      } else {
        const taken = new Set<number>();
        const next: ScalarExpr[] = [];
        for (const expr of step.exprs) {
          const mapped = rebind(
            expr,
            (index) => {
              const value = current[index];
              if (value === undefined) return null;
              if (taken.has(index) && callsVolatile(value)) return null;
              taken.add(index);
              return value;
            },
            param,
          );
          if (mapped === null) return null;
          next.push(mapped);
        }
        current = next;
      }
    }
    if (current.length !== target.columns.length) return null;
    for (let c = 0; c < target.columns.length; c++) {
      const col = target.columns[c];
      const expr = current[c];
      if (!col || !expr || !samePhysicalType(col.type, expr.type)) return null;
    }
    outRows.push({ filters, cells: current });
  }
  return { kind: "insert", target, rows: outRows };
}

function equalityLookup(
  table: TableDef,
  conditions: readonly ScalarExpr[],
  bindingCount: number,
): {
  readonly index: IndexDef;
  readonly keys: readonly ScalarExpr[];
  readonly filters: readonly ScalarExpr[];
} | null {
  const byColumn = new Map<number, { readonly key: ScalarExpr; readonly condition: ScalarExpr }>();
  for (const condition of conditions) {
    if (condition.op !== "compare" || condition.cmp !== "=") continue;
    if (!BYTE_COLLATIONS.includes(condition.collation)) continue;
    for (const [tested, key] of [
      [condition.left, condition.right],
      [condition.right, condition.left],
    ] as const) {
      if (tested.op !== "column" || tested.index < bindingCount || !eventOnly(key, bindingCount))
        continue;
      const id = table.columns[tested.index - bindingCount]?.id;
      if (id !== undefined && samePhysicalType(tested.type, key.type) && !byColumn.has(id))
        byColumn.set(id, { key, condition });
    }
  }
  const usable = table.indexes.filter(
    (index) => index.invalid !== true && index.columnIds.every((id) => byColumn.has(id)),
  );
  const index = usable.find(({ unique }) => unique) ?? usable[0];
  if (index === undefined) return null;
  const used = index.columnIds.map((id) => byColumn.get(id));
  if (used.some((entry) => entry === undefined)) return null;
  const entries = used as Array<{ readonly key: ScalarExpr; readonly condition: ScalarExpr }>;
  return {
    index,
    keys: entries.map(({ key }) => key),
    filters: conditions.filter((part) => !entries.some(({ condition }) => condition === part)),
  };
}

function analyzeKeyed(
  body: TriggerBody,
  plan: PhysicalPlan,
  root: Modify,
  target: TableDef,
): KeyedSpec | null {
  if (root.kind !== "update" && root.kind !== "delete") return null;
  const bindingCount = body.bindings.length;
  const param = makeParamMapper(body, plan);
  const { input } = root;
  if (input.op !== "project") return null;
  const predicates: ScalarExpr[] = [];
  let from: Rel = input.input;
  while (from.op === "filter") {
    predicates.unshift(from.predicate);
    from = from.input;
  }
  if ((from.op !== "keyLookup" && from.op !== "scan") || from.emitLocator !== true) return null;
  if (from.op === "keyLookup" && (from.keys.length === 0 || from.arrayKeys !== undefined))
    return null;
  const read = from;
  const column = (at: number): ScalarExpr | null => {
    const colId = read.columns[at];
    const position = target.columns.findIndex(({ id }) => id === colId);
    const found = target.columns[position];
    if (found === undefined) return null;
    return { op: "column", index: bindingCount + position, type: found.type };
  };
  const none = (): null => null;
  const [locator] = input.exprs;
  if (locator?.op !== "column" || locator.index !== read.columns.length) return null;
  if (read.op === "scan" && read.filter !== null) predicates.unshift(read.filter);

  const conditions: ScalarExpr[] = [];
  for (const part of predicates.flatMap(conjuncts)) {
    const mapped = rebind(part, column, param);
    if (mapped === null) return null;
    conditions.push(mapped);
  }

  let index: IndexDef;
  let keyTuples: ScalarExpr[][];
  let filters: readonly ScalarExpr[];
  if (read.op === "scan") {
    const eq = equalityLookup(target, conditions, bindingCount);
    if (eq === null) return null;
    index = eq.index;
    keyTuples = [eq.keys.slice()];
    filters = eq.filters;
  } else {
    const foundIndex = target.indexes.find(({ id }) => id === read.indexId);
    if (foundIndex === undefined || foundIndex.invalid === true) return null;
    index = foundIndex;
    keyTuples = [];
    for (const tuple of read.keys) {
      if (tuple.length !== index.columnIds.length) return null;
      const mappedTuple: ScalarExpr[] = [];
      for (const key of tuple) {
        const mapped = rebind(key, none, param);
        if (mapped === null) return null;
        mappedTuple.push(mapped);
      }
      keyTuples.push(mappedTuple);
    }
    filters = conditions;
  }

  if (index.invalid === true || callsVolatile([keyTuples, filters])) return null;

  const values: ScalarExpr[] = [];
  if (root.kind === "update") {
    for (let k = 0; k < root.assigned.length; k++) {
      const expr = input.exprs[k + 1];
      if (expr === undefined) return null;
      const mapped = rebind(expr, column, param);
      if (mapped === null) return null;
      values.push(mapped);
    }
  }

  const eventParts: ScalarExpr[] = [];
  const rowParts: ScalarExpr[] = [];
  for (const part of filters) {
    if (eventOnly(part, bindingCount)) eventParts.push(part);
    else rowParts.push(part);
  }
  const eventFilter = conjunction(eventParts);
  const rowFilter = conjunction(rowParts);

  const usedIndices = new Set<number>();
  if (rowFilter !== null) columnsOf(rowFilter, usedIndices);
  for (const value of values) columnsOf(value, usedIndices);
  const readColumns = new Set<number>();
  for (const at of usedIndices) {
    if (at >= bindingCount) {
      const col = target.columns[at - bindingCount];
      if (col !== undefined) readColumns.add(col.id);
    }
  }

  return {
    kind: root.kind,
    target,
    index,
    assigned: root.assigned,
    eventFilter,
    keyTuples,
    rowFilter,
    values,
    readColumns,
  };
}

interface CompiledInsert {
  readonly kind: "insert";
  readonly target: TableDef;
  readonly rows: ReadonlyArray<{
    readonly filters: readonly Compiled[];
    readonly cells: readonly Compiled[];
  }>;
}

interface CompiledKeyed {
  readonly kind: "update" | "delete";
  readonly target: TableDef;
  readonly index: IndexDef;
  readonly assigned: readonly number[];
  readonly eventFilter: Compiled | null;
  readonly keyTuples: ReadonlyArray<readonly Compiled[]>;
  readonly rowFilter: Compiled | null;
  readonly values: readonly Compiled[];
  readonly readColumns: ReadonlySet<number>;
}

/** Null constant vector of length 1, cached by type key. */
function oneRowNull(type: PhysicalType): FlatVector {
  const vec = allocateFlat(type, 1);
  vec.length = 1;
  vec.validity = new Uint32Array(1); // bit 0 = 0 => NULL
  return vec;
}

/** Copies slot 0 of a 1-row vector into a fresh standalone 1-row FlatVector (multi-match only). */
function cloneOneRow(vec: Vector): FlatVector {
  if (!isValidSlot(vec, 0)) return oneRowNull(vec.type);
  const flat = flatOf(vec);
  const slot = slotIndex(vec, 0);
  if (flat.data.layout === "varlen") {
    const start = flat.data.offsets[slot] ?? 0;
    const end = flat.data.offsets[slot + 1] ?? start;
    const bytes = flat.data.bytes.slice(start, end);
    return {
      form: "flat",
      type: vec.type,
      length: 1,
      validity: null,
      data: { layout: "varlen", offsets: Int32Array.of(0, bytes.length), bytes },
    };
  }
  const out = allocateFlat(vec.type, 1);
  out.length = 1;
  copyFixedSlot(flat.data, slot, out.data, 0);
  return out;
}

export class DirectTriggerBody {
  readonly #compiled: CompiledInsert | CompiledKeyed;
  readonly #arena: OutputArena;
  readonly #host: RowExpressionHost;
  readonly #sequenceAttempt = { value: 0 };
  readonly #signal: AbortSignal;
  readonly #bindingCount: number;
  readonly #keys: KeyBatch | null;
  readonly #probeOut: { probes: Int32Array; locators: Float64Array; count: number } | null;
  readonly #seenLocators = new Set<number>();
  readonly #dedupLocators: number[] = [];
  readonly #dedupRowIds: number[] = [];
  readonly #nullCols: readonly FlatVector[];
  readonly #eventColumns: Vector[];
  readonly #keyedColumns: Vector[];
  #closed = false;

  get kind(): "insert" | "update" | "delete" {
    return this.#compiled.kind;
  }

  get target(): TableDef {
    return this.#compiled.target;
  }

  get assigned(): readonly number[] {
    return this.#compiled.kind === "insert" ? [] : this.#compiled.assigned;
  }

  get readColumns(): ReadonlySet<number> | null {
    return this.#compiled.kind === "insert" ? null : this.#compiled.readColumns;
  }

  static compile(
    body: TriggerBody,
    plan: PhysicalPlan,
    catalog: CatalogView,
    ctx: DirectBodyContext,
  ): DirectTriggerBody | null {
    if (!directTriggerBodyTuning.enabled) return null;
    const { root } = plan;
    if (
      root.op !== "modify" ||
      (root.kind !== "insert" && root.kind !== "update" && root.kind !== "delete") ||
      root.tableId !== body.targetTableId ||
      root.deferGenerated === true ||
      plan.initPlans.length !== 0 ||
      (plan.ctePlans?.length ?? 0) !== 0 ||
      (plan.ftsQueries?.length ?? 0) !== 0 ||
      plan.placeholderCount !== body.bindings.length
    )
      return null;
    const target = catalog.table(body.targetTableId);
    if (target === undefined) return null;
    const spec =
      root.kind === "insert"
        ? analyzeInsert(body, plan, root, target)
        : analyzeKeyed(body, plan, root, target);
    if (spec === null) return null;
    return new DirectTriggerBody(body, spec, ctx);
  }

  private constructor(body: TriggerBody, spec: InsertSpec | KeyedSpec, ctx: DirectBodyContext) {
    this.#signal = ctx.signal;
    this.#bindingCount = body.bindings.length;
    this.#arena = new OutputArena(ctx.charge, 1);
    this.#host = new RowExpressionHost(this.#arena, { signal: ctx.signal });
    const params = {
      slots: [clockParameter({ kind: "timestamp", zoned: true }, ctx.statementTime)],
    };
    const bindingTypes = body.bindings.map((b) => b.type);
    const inputTypes =
      spec.kind === "insert"
        ? bindingTypes
        : [...bindingTypes, ...spec.target.columns.map((c) => c.type)];
    const compileCtx: CompileContext = {
      arena: this.#arena,
      params,
      input: inputTypes,
      sequences: ctx.sequences,
      sequenceSession: ctx.sequenceSession,
      sequenceAttempt: this.#sequenceAttempt,
    };
    const compile = (expr: ScalarExpr): Compiled => compileExpr(expr, compileCtx);
    let keys: KeyBatch | null = null;
    try {
      if (spec.kind === "insert") {
        this.#compiled = {
          kind: "insert",
          target: spec.target,
          rows: spec.rows.map((row) => ({
            filters: row.filters.map(compile),
            cells: row.cells.map(compile),
          })),
        };
        this.#keys = null;
        this.#probeOut = null;
      } else {
        this.#compiled = {
          kind: spec.kind,
          target: spec.target,
          index: spec.index,
          assigned: spec.assigned,
          eventFilter: spec.eventFilter === null ? null : compile(spec.eventFilter),
          keyTuples: spec.keyTuples.map((tuple) => tuple.map(compile)),
          rowFilter: spec.rowFilter === null ? null : compile(spec.rowFilter),
          values: spec.values.map(compile),
          readColumns: spec.readColumns,
        };
        keys = new KeyBatch(ctx.charge, 1024, 1024);
        this.#keys = keys;
        this.#probeOut = {
          probes: new Int32Array(DIRECT_MAX_MATCHES + 1),
          locators: new Float64Array(DIRECT_MAX_MATCHES + 1),
          count: 0,
        };
      }
      this.#nullCols = spec.target.columns.map((c) => oneRowNull(c.type));
      this.#eventColumns = new Array<Vector>(this.#bindingCount);
      this.#keyedColumns = new Array<Vector>(this.#bindingCount + spec.target.columns.length);
    } catch (error) {
      keys?.close();
      this.#arena.close();
      throw error;
    }
  }

  #evalOne(kernel: Compiled, batch: Batch): Vector | Promise<Vector> {
    return this.#host.nodeCount === 0
      ? kernel.evaluate(batch, null)
      : this.#host.evalAsync(() => kernel.evaluate(batch, null));
  }

  async #evalNumbered(kernel: Compiled, batch: Batch): Promise<Vector> {
    for (;;) {
      this.#signal.throwIfAborted();
      try {
        const result = this.#evalOne(kernel, batch);
        return result instanceof Promise ? await result : result;
      } catch (error) {
        if (!(error instanceof PendingSequenceError)) throw error;
        await error.wait;
      }
    }
  }

  #isTrue(vector: Vector): boolean {
    if (!isValidSlot(vector, 0)) return false;
    const { data } = flatOf(vector);
    if (data.layout !== "bool") throw new TypeError("Trigger condition is not BOOLEAN");
    return data.values[slotIndex(vector, 0)] === 1;
  }

  /**
   * Evaluates an INSERT body for one firing.
   * Caller must consume or copy returned row vectors before the next call (or call `retire()`).
   */
  async evaluateInsert(bindingVectors: readonly Vector[]): Promise<DirectInsertOutcome> {
    if (this.#closed || this.#compiled.kind !== "insert") return { kind: "fallback" };
    this.#signal.throwIfAborted();
    for (let i = 0; i < this.#bindingCount; i++) {
      const vec = bindingVectors[i];
      if (vec === undefined) return { kind: "fallback" };
      this.#eventColumns[i] = vec;
    }
    const batch: Batch = { length: 1, selection: null, columns: this.#eventColumns };
    const produced: Vector[][] = [];
    let terminal: ExecutionError | null = null;
    try {
      for (const rowSpec of this.#compiled.rows) {
        this.#sequenceAttempt.value++;
        let pass = true;
        for (const filter of rowSpec.filters) {
          const res = await this.#evalNumbered(filter, batch);
          if (!this.#isTrue(res)) {
            pass = false;
            break;
          }
        }
        if (!pass) continue;
        const cells = new Array<Vector>(rowSpec.cells.length);
        for (let c = 0; c < rowSpec.cells.length; c++) {
          const cell = rowSpec.cells[c];
          if (cell === undefined) return { kind: "fallback" };
          cells[c] = await this.#evalNumbered(cell, batch);
        }
        produced.push(cells);
      }
      directTriggerBodyWork.directRuns++;
      return { kind: "ok", rows: produced, terminal };
    } catch (error) {
      if (error instanceof ExpressionMemoryError) {
        this.#arena.retireVarlen();
        directTriggerBodyWork.fallbacks++;
        return { kind: "fallback" };
      }
      if (!this.#signal.aborted && rowValueError(error)) {
        terminal = error;
        directTriggerBodyWork.directRuns++;
        return { kind: "ok", rows: produced, terminal };
      }
      this.#arena.retireVarlen();
      throw error;
    }
  }

  /**
   * Evaluates a keyed UPDATE/DELETE body for one firing.
   * Caller must consume or copy returned match vectors before the next call (or call `retire()`).
   */
  async evaluateKeyed(
    bindingVectors: readonly Vector[],
    tableView: TableSnapshotImpl,
    readRows: DirectRowReader,
    needFullOld: boolean,
  ): Promise<DirectKeyedOutcome> {
    if (
      this.#closed ||
      this.#compiled.kind === "insert" ||
      this.#keys === null ||
      this.#probeOut === null
    )
      return { kind: "fallback" };
    this.#signal.throwIfAborted();
    const compiled = this.#compiled;
    for (let i = 0; i < this.#bindingCount; i++) {
      const vec = bindingVectors[i];
      if (vec === undefined) return { kind: "fallback" };
      this.#eventColumns[i] = vec;
      this.#keyedColumns[i] = vec;
    }
    const eventBatch: Batch = { length: 1, selection: null, columns: this.#eventColumns };
    try {
      this.#sequenceAttempt.value++;
      if (compiled.eventFilter !== null) {
        const res = this.#evalOne(compiled.eventFilter, eventBatch);
        const vec = res instanceof Promise ? await res : res;
        if (!this.#isTrue(vec)) {
          directTriggerBodyWork.directRuns++;
          return { kind: "ok", matches: [], terminal: null };
        }
      }

      const index = new ViewIndex(compiled.index, tableView);
      const keys = this.#keys;
      const out = this.#probeOut;
      const locators = this.#dedupLocators;
      const rowIds = this.#dedupRowIds;
      locators.length = 0;
      rowIds.length = 0;
      const multiKey = compiled.keyTuples.length > 1;
      if (multiKey) this.#seenLocators.clear();

      for (const tuple of compiled.keyTuples) {
        const keyCols: KeyColumn[] = [];
        let hasNull = false;
        for (const keyKernel of tuple) {
          const evaluated = this.#evalOne(keyKernel, eventBatch);
          const vec = evaluated instanceof Promise ? await evaluated : evaluated;
          if (!isValidSlot(vec, 0)) {
            hasNull = true;
            break;
          }
          keyCols.push({ vector: vec, direction: "asc", nulls: "last" });
        }
        if (hasNull) continue;
        const encoded = encodeKeyBatch(
          "equality",
          keyCols,
          { length: 1, selection: null },
          keys,
          0,
        );
        if (encoded.encoded !== 1) {
          this.#arena.retireVarlen();
          directTriggerBodyWork.fallbacks++;
          return { kind: "fallback" };
        }
        const probed = index.probe(keys, out);
        const result = probed instanceof Promise ? await probed : probed;
        if (!result.done || locators.length + out.count > DIRECT_MAX_MATCHES) {
          this.#arena.retireVarlen();
          directTriggerBodyWork.fallbacks++;
          return { kind: "fallback" };
        }
        for (let m = 0; m < out.count; m++) {
          const loc = out.locators[m] ?? 0;
          if (multiKey) {
            if (this.#seenLocators.has(loc)) continue;
            this.#seenLocators.add(loc);
          }
          locators.push(loc);
          rowIds.push(tableView.rowId(loc));
        }
      }
      if (multiKey) this.#seenLocators.clear();

      if (locators.length === 0) {
        directTriggerBodyWork.directRuns++;
        return { kind: "ok", matches: [], terminal: null };
      }

      // Read target rows (only needed columns unless caller needs full OLD image).
      const colCount = compiled.target.columns.length;
      const needRead = needFullOld || compiled.readColumns.size > 0;
      let fetched: readonly Vector[] | null = null;
      if (needRead) {
        fetched = await readRows(
          tableView,
          locators,
          rowIds,
          needFullOld ? null : compiled.readColumns,
        );
        if (fetched === null) {
          this.#arena.retireVarlen();
          directTriggerBodyWork.fallbacks++;
          return { kind: "fallback" };
        }
      }

      const matches: DirectKeyedMatch[] = [];
      let terminal: ExecutionError | null = null;
      const keyedBatch: Batch = { length: 1, selection: null, columns: this.#keyedColumns };
      const singleRow = locators.length === 1;

      for (let m = 0; m < locators.length; m++) {
        const oldColumns = new Array<Vector>(colCount);
        for (let c = 0; c < colCount; c++) {
          const vec = fetched?.[c];
          const one =
            vec === undefined
              ? (this.#nullCols[c] as Vector)
              : singleRow && vec.length === 1
                ? vec
                : sortRowView(vec, m);
          oldColumns[c] = one;
          this.#keyedColumns[this.#bindingCount + c] = one;
        }
        try {
          this.#sequenceAttempt.value++;
          if (compiled.rowFilter !== null) {
            const res = await this.#evalNumbered(compiled.rowFilter, keyedBatch);
            if (!this.#isTrue(res)) continue;
          }
          const assignedValues: Vector[] = [];
          if (compiled.kind === "update") {
            for (const valKernel of compiled.values) {
              const vec = await this.#evalNumbered(valKernel, keyedBatch);
              assignedValues.push(singleRow ? vec : cloneOneRow(vec));
            }
          }
          matches.push({
            locator: locators[m] ?? 0,
            rowId: rowIds[m] ?? 0,
            oldColumns,
            assignedValues,
          });
        } catch (error) {
          if (error instanceof ExpressionMemoryError) {
            this.#arena.retireVarlen();
            directTriggerBodyWork.fallbacks++;
            return { kind: "fallback" };
          }
          if (!this.#signal.aborted && rowValueError(error)) {
            terminal = error;
            break;
          }
          throw error;
        }
      }
      directTriggerBodyWork.directRuns++;
      return { kind: "ok", matches, terminal };
    } catch (error) {
      if (
        error instanceof ExpressionMemoryError ||
        error instanceof ReadDeniedError ||
        error instanceof PageBudgetError
      ) {
        this.#arena.retireVarlen();
        directTriggerBodyWork.fallbacks++;
        return { kind: "fallback" };
      }
      if (!this.#signal.aborted && rowValueError(error)) {
        directTriggerBodyWork.directRuns++;
        return { kind: "ok", matches: [], terminal: error };
      }
      this.#arena.retireVarlen();
      throw error;
    }
  }

  /** Releases per-firing varlen arena scratch once the caller copied or wrote the results. */
  retire(): void {
    this.#arena.retireVarlen();
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#keys?.close();
    this.#arena.close();
  }
}
