/** MERGE INTO execution: evaluate WHEN MATCHED / WHEN NOT MATCHED branches against spooled
 * source LEFT JOIN target rows, enforcing repeat-target 21000, constraints, generated columns,
 * FKs, triggers, memory admission, and AbortSignal. */
import type { TableDef } from "../access/catalog.js";
import type { Statement } from "../access/modify.js";
import type { Grant } from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import type { PhysicalType } from "../types.js";
import type { Batch, Selection, Vector } from "../vector/vector.js";
import { ColumnStore } from "./column-store.js";
import {
  compileExpr,
  countSequenceCalls,
  DeferredInitPlanError,
  PendingSequenceError,
  type CompileContext,
} from "./kernels/compile.js";
import {
  ExpressionMemoryError,
  flatOf,
  isValidSlot,
  slotIndex,
  type Compiled,
} from "./kernels/vectors.js";
import type { ModifyRel } from "./modify-returning.js";
import type { Operator, Transfer } from "./pipeline.js";
import { ensurePoolRoom, type RowExpressionHost } from "./row-expr-host.js";
import { sortRowView, SORT_ROW_VIEW_BYTES } from "./sort-row.js";
import type { Pool } from "./spill-pool.js";
import type { StatementRules } from "./statement-rules.js";

export interface MergeTriggerHooks {
  before(
    event: "insert" | "update" | "delete",
    oldRow: readonly Vector[] | null,
    newRow: readonly Vector[] | null,
  ): Promise<void>;
  after(
    event: "insert" | "update" | "delete",
    oldRow: readonly Vector[] | null,
    newRow: readonly Vector[] | null,
  ): Promise<void>;
  flushAfter(): Promise<void>;
  close(): void;
}

const selectionOf = (rows: readonly number[]): Selection => ({
  rows: Uint16Array.from(rows),
  count: rows.length,
});

function need<T>(value: T | null | undefined): T {
  if (value == null) throw new TypeError("Missing MERGE state");
  return value;
}

const mergeHooks = new WeakMap<Statement, MergeTriggerHooks>();

export function registerMergeHooks(statement: Statement, hooks: MergeTriggerHooks): void {
  mergeHooks.set(statement, hooks);
}

export function mergeHooksFor(statement: Statement): MergeTriggerHooks | undefined {
  return mergeHooks.get(statement);
}

interface CompiledMergeAction {
  readonly when: "matched" | "notMatched";
  readonly condition: Compiled | null;
  readonly kind: "update" | "delete" | "insert" | "nothing";
  readonly assigned: readonly number[];
  readonly values: readonly Compiled[];
  readonly valueTypes: readonly PhysicalType[];
}

export function mergeMetadata(rel: ModifyRel): number {
  const inputWidth = rel.input.output.length;
  const maxValues =
    rel.merge?.actions.reduce(
      (max, action) =>
        action.action.kind === "update" || action.action.kind === "insert"
          ? Math.max(max, action.action.values.length)
          : max,
      0,
    ) ?? 0;
  return 8192 + SORT_ROW_VIEW_BYTES * (inputWidth + maxValues);
}

export function mergeWorkspace(rel: ModifyRel): number {
  const inputWidth = rel.input.output.length;
  return 131072 + inputWidth * 8192;
}

/** Compiles all MERGE branch conditions and value expressions; also used during compiler sizing. */
export class MergeExpressions {
  readonly actions: readonly CompiledMergeAction[];
  constructor(rel: ModifyRel, context: CompileContext) {
    const spec = rel.merge;
    if (!spec) throw new TypeError("Missing MERGE specification");
    const baseInput = rel.input.output.map((column) => column.type);
    this.actions = spec.actions.map((entry): CompiledMergeAction => {
      const condition =
        entry.condition === null
          ? null
          : compileExpr(entry.condition, { ...context, input: baseInput });
      if (entry.action.kind === "delete" || entry.action.kind === "nothing") {
        return {
          when: entry.when,
          condition,
          kind: entry.action.kind,
          assigned: [],
          values: [],
          valueTypes: [],
        };
      }
      const valueTypes = entry.action.values.map((expr) => expr.type);
      const valueContext: CompileContext = {
        ...context,
        input: [...baseInput, ...valueTypes],
      };
      const values = entry.action.values.map((expr) => compileExpr(expr, valueContext));
      return {
        when: entry.when,
        condition,
        kind: entry.action.kind,
        assigned: entry.action.kind === "update" ? entry.action.assigned : [],
        values,
        valueTypes,
      };
    });
  }
}

export class MergeWriter implements Operator {
  readonly #insert: ReturnType<Statement["table"]>;
  readonly #delete: ReturnType<Statement["table"]>;
  readonly #updates = new Map<number, ReturnType<Statement["table"]>>();
  readonly #assignedStores = new Map<number, ColumnStore>();
  readonly #locator: ReturnType<CompileContext["arena"]["flat"]>;
  readonly #kernels: MergeExpressions;
  readonly #sequenceAttempt = { value: 0 };
  readonly #rowHost: RowExpressionHost | undefined;
  readonly #columnIds: readonly number[];
  readonly #columnPositions = new Map<number, number>();
  readonly #hooks: MergeTriggerHooks | undefined;
  /** Whether a batch's rows may be written together (`#writeTogether`). */
  readonly #together: boolean;
  #pending: Promise<void> = Promise.resolve();

  constructor(
    readonly rel: ModifyRel,
    readonly statement: Statement,
    readonly table: TableDef,
    readonly context: CompileContext,
    readonly output: Operator,
    readonly pool: Pool,
    readonly grant: Grant,
    readonly signal: AbortSignal,
    readonly counts: { inserted: number; updated: number; deleted: number },
    readonly scope: StatementRules | undefined,
    rowHost?: RowExpressionHost,
  ) {
    if (!rel.merge) throw new TypeError("Missing MERGE specification");
    context.arena.take(mergeMetadata(rel));
    this.#locator = context.arena.flat({ kind: "locator", tableId: table.id });
    this.#columnIds = table.columns.map((c) => c.id);
    for (const [position, column] of table.columns.entries())
      this.#columnPositions.set(column.id, position);
    this.#insert = statement.table(table.id);
    this.#delete = statement.table(table.id, {
      onRepeat: "error",
      requireTrackedTargets: true,
    });
    this.#rowHost = rowHost;
    this.#hooks = mergeHooksFor(statement);
    this.#kernels = new MergeExpressions(rel, {
      ...context,
      sequenceAttempt: this.#sequenceAttempt,
    });
    const expressions = rel.merge.actions.flatMap((entry) => [
      ...(entry.condition === null ? [] : [entry.condition]),
      ...(entry.action.kind === "update" || entry.action.kind === "insert"
        ? entry.action.values
        : []),
    ]);
    this.#together =
      this.#hooks === undefined &&
      rel.deferGenerated !== true &&
      countSequenceCalls(expressions) === 0 &&
      !statement.catalog.fts.some((index) => index.tableId === table.id) &&
      !table.columns.some((column) => column.allowedValues !== undefined);
    for (const [index, action] of this.#kernels.actions.entries()) {
      if (action.kind === "update") {
        this.#updates.set(
          index,
          statement.table(table.id, {
            assigned: action.assigned,
            onRepeat: "error",
            requireTrackedTargets: true,
          }),
        );
      }
      if (action.valueTypes.length > 0) {
        this.#assignedStores.set(
          index,
          new ColumnStore(action.valueTypes, pool, { chunkRows: 1, targetBytes: 65536 }),
        );
      }
    }
  }

  push(batch: Batch, transfer?: Transfer): "blocked" {
    this.#pending = this.#write(batch).finally(() => transfer?.release());
    return "blocked";
  }

  ready(): Promise<void> {
    return this.#pending;
  }

  async #evalCondition(kernel: Compiled, batch: Batch): Promise<boolean> {
    this.#sequenceAttempt.value += 1;
    const guard = retryGuard("merge condition");
    let need = 0;
    for (;;) {
      this.signal.throwIfAborted();
      try {
        const result = this.#rowHost
          ? await this.#rowHost.evalAsync(() => kernel.evaluate(batch, null))
          : kernel.evaluate(batch, null);
        const data = flatOf(result).data;
        if (data.layout !== "bool") throw new TypeError("MERGE WHEN condition must be boolean");
        return isValidSlot(result, 0) && data.values[slotIndex(result, 0)] === 1;
      } catch (error) {
        this.context.arena.retireVarlen();
        if (error instanceof DeferredInitPlanError && this.context.resolveInitPlan !== undefined) {
          await this.context.resolveInitPlan(error.slot);
          continue;
        }
        if (error instanceof PendingSequenceError) {
          await error.wait;
          continue;
        }
        if (!(error instanceof ExpressionMemoryError)) throw error;
        const denied = Math.max(error.bytes, this.#rowHost?.consumeDenied() ?? 0);
        need = Math.max(need + Math.max(65536, denied), this.pool.room + denied);
        guard.round(need);
        await ensurePoolRoom(this.pool, this.grant, need, this.signal, this.#rowHost?.onRefuse);
      }
    }
  }

  async #evalValues(
    actionIndex: number,
    action: CompiledMergeAction,
    row: readonly Vector[],
  ): Promise<Vector[]> {
    const baseWidth = row.length;
    const values: Vector[] = [...row, ...action.values.map(() => this.#locator.vector)];
    const evalBatch: Batch = { length: 1, selection: null, columns: values };
    this.#sequenceAttempt.value += 1;
    const guard = retryGuard("merge values");
    let need = 0;
    for (;;) {
      this.signal.throwIfAborted();
      try {
        for (const [j, kernel] of action.values.entries()) {
          values[baseWidth + j] = this.#rowHost
            ? await this.#rowHost.evalAsync(() => kernel.evaluate(evalBatch, null))
            : kernel.evaluate(evalBatch, null);
        }
        break;
      } catch (error) {
        this.context.arena.retireVarlen();
        if (error instanceof DeferredInitPlanError && this.context.resolveInitPlan !== undefined) {
          await this.context.resolveInitPlan(error.slot);
          continue;
        }
        if (error instanceof PendingSequenceError) {
          await error.wait;
          continue;
        }
        if (!(error instanceof ExpressionMemoryError)) throw error;
        const denied = Math.max(error.bytes, this.#rowHost?.consumeDenied() ?? 0);
        need = Math.max(need + Math.max(65536, denied), this.pool.room + denied);
        guard.round(need);
        await ensurePoolRoom(this.pool, this.grant, need, this.signal, this.#rowHost?.onRefuse);
      }
    }
    let computed = values.slice(baseWidth, baseWidth + action.values.length);
    const store = this.#assignedStores.get(actionIndex);
    if (
      store !== undefined &&
      computed.length > 0 &&
      (this.rel.deferGenerated ||
        this.#hooks !== undefined ||
        (this.#rowHost !== undefined && this.#rowHost.nodeCount > 0))
    ) {
      store.reset(true);
      await ensurePoolRoom(
        this.pool,
        this.grant,
        2 * store.appendNeed(computed, 0) + 65536,
        this.signal,
        this.#rowHost?.onRefuse,
      );
      if (store.append(computed, null, 0, 1) !== 1)
        throw new ExpressionMemoryError(store.appendNeed(computed, 0));
      computed = store.vectors();
      this.context.arena.retireVarlen();
    }
    return computed;
  }

  #releaseIdle(): void {
    this.pool.trimStep();
    const idle = this.grant.held - this.grant.allocated - this.grant.loaned;
    if (idle > 0) this.grant.release(idle);
  }

  /**
   * A batch's rows written together: each clause takes its rows of those no clause before it took,
   * every value of every clause is computed and checked, and only then is each clause's batch
   * written. Answers false, with nothing written, where the rows must go one at a time: one of
   * them is refused (the first in row order must be the one reported, whatever its clause), an
   * expression lacks memory or waits for a subquery. Rows with a trigger, a full-text index, a
   * generated column or a sequence always go one at a time (`#together`).
   *
   * What is left to fail in the writes fails as it does row by row: a target matched twice is
   * refused as its second row is written, and unique and foreign keys are checked at the
   * statement's end.
   */
  async #writeTogether(batch: Batch): Promise<boolean> {
    const spec = this.rel.merge;
    const locators = batch.columns[spec?.sourceColumns ?? -1];
    if (spec === undefined || locators?.form !== "flat" || locators.data.layout !== "f64")
      return false;
    const { actions } = this.#kernels;
    const writes: Array<{
      readonly action: number;
      readonly rows: Selection;
      readonly columns: readonly Vector[];
    }> = [];
    try {
      const count = batch.selection?.count ?? batch.length;
      const sides: Record<"matched" | "notMatched", number[]> = { matched: [], notMatched: [] };
      for (let k = 0; k < count; k++) {
        const row = batch.selection?.rows[k] ?? k;
        sides[isValidSlot(locators, row) ? "matched" : "notMatched"].push(row);
      }
      for (const [index, action] of actions.entries()) {
        const left = sides[action.when];
        if (left.length === 0) continue;
        let taken = left;
        if (action.condition !== null) {
          taken = [];
          const holds = action.condition.evaluate(batch, selectionOf(left));
          const { data } = flatOf(holds);
          if (data.layout !== "bool") return false;
          const rest: number[] = [];
          for (const row of left)
            (isValidSlot(holds, row) && data.values[slotIndex(holds, row)] === 1
              ? taken
              : rest
            ).push(row);
          sides[action.when] = rest;
        } else sides[action.when] = [];
        if (taken.length === 0 || action.kind === "nothing") continue;
        const rows = selectionOf(taken);
        if (action.kind === "delete") {
          writes.push({ action: index, rows, columns: [locators] });
          continue;
        }
        const values: Vector[] = [...batch.columns, ...action.values.map(() => locators)];
        const input: Batch = { length: batch.length, selection: rows, columns: values };
        for (const [j, kernel] of action.values.entries())
          values[batch.columns.length + j] = kernel.evaluate(input, rows);
        const computed = values.slice(batch.columns.length);
        let next = computed;
        if (action.kind === "update") {
          const first = spec.sourceColumns + 1;
          next = batch.columns.slice(first, first + this.table.columns.length);
          for (const [j, columnId] of action.assigned.entries()) {
            const at = this.#columnPositions.get(columnId);
            const value = computed[j];
            if (at === undefined || value === undefined) return false;
            next[at] = value;
          }
        }
        for (const [c, column] of this.table.columns.entries()) {
          const value = next[c];
          if (value === undefined) return false;
          if (!column.nullable && taken.some((row) => !isValidSlot(value, row))) return false;
        }
        if (this.scope)
          await this.scope.prepare(
            this.table.id,
            { length: batch.length, selection: rows, columns: next },
            false,
            this.pool,
            this.grant,
            this.signal,
          );
        writes.push({
          action: index,
          rows,
          columns: action.kind === "insert" ? next : [locators, ...computed],
        });
      }
    } catch {
      // Whatever it is, the rows say it again one at a time, in their order.
      this.signal.throwIfAborted();
      return false;
    }
    writes.sort((a, b) => (a.rows.rows[0] ?? 0) - (b.rows.rows[0] ?? 0));
    for (const { action, rows, columns } of writes) {
      const { kind } = need(actions[action]);
      this.#releaseIdle();
      const input: Batch = { length: batch.length, selection: rows, columns };
      const write = (): Promise<number> =>
        Promise.resolve(
          kind === "delete"
            ? this.#delete.delete(input, null)
            : kind === "update"
              ? need(this.#updates.get(action)).update(input, null)
              : this.#insert.insert(input, null),
        );
      const written =
        this.scope && kind !== "delete"
          ? await this.scope.withPrevalidated(this.table.id, write)
          : await write();
      this.counts[kind === "delete" ? "deleted" : kind === "update" ? "updated" : "inserted"] +=
        written;
    }
    return true;
  }

  async #write(batch: Batch): Promise<void> {
    if (this.#together && (batch.selection?.count ?? batch.length) > 1) {
      try {
        if (await this.#writeTogether(batch)) return;
      } finally {
        this.context.arena.retireVarlen();
        this.scope?.retire(this.table.id);
      }
    }
    await this.#writeEach(batch);
  }

  /** One row at a time: a clause's triggers fire between rows, and the first refusal in row order
   * is the one reported. */
  async #writeEach(batch: Batch): Promise<void> {
    const spec = this.rel.merge;
    if (!spec) throw new TypeError("Missing MERGE specification");
    const n = this.table.columns.length;
    const total = batch.selection?.count ?? batch.length;
    for (let k = 0; k < total; k++) {
      this.signal.throwIfAborted();
      const rowIndex = batch.selection?.rows[k] ?? k;
      const row: Vector[] = batch.columns.map((column) => sortRowView(column, rowIndex));
      const locatorCol = row[spec.sourceColumns];
      if (!locatorCol) throw new TypeError("Missing MERGE target locator column");
      const matched = isValidSlot(locatorCol, 0);
      const evalBatch: Batch = { length: 1, selection: null, columns: row };

      try {
        for (const [actionIndex, action] of this.#kernels.actions.entries()) {
          if (action.when !== (matched ? "matched" : "notMatched")) continue;
          if (
            action.condition !== null &&
            !(await this.#evalCondition(action.condition, evalBatch))
          )
            continue;
          if (action.kind === "nothing") break;

          if (action.when === "matched") {
            const locFlat = flatOf(locatorCol);
            if (locFlat.data.layout !== "f64") throw new TypeError("MERGE locator layout");
            const locator = locFlat.data.values[slotIndex(locatorCol, 0)] ?? -1;
            const locatorVector = this.#locator.vector;
            if (locatorVector.data.layout !== "f64") throw new TypeError("MERGE locator layout");
            locatorVector.data.values[0] = locator;
            locatorVector.length = 1;
            const oldRow = row.slice(spec.sourceColumns + 1, spec.sourceColumns + 1 + n);

            if (action.kind === "delete") {
              if (this.#hooks) await this.#hooks.before("delete", oldRow, null);
              this.#releaseIdle();
              const deleted = await this.#delete.delete(
                { length: 1, selection: null, columns: [locatorVector] },
                null,
              );
              if (deleted > 0) {
                this.statement.noteFtsMutation(this.table.id, "delete");
                this.counts.deleted += deleted;
                if (this.#hooks) await this.#hooks.after("delete", oldRow, null);
              }
              break;
            }

            // UPDATE branch
            const computed = await this.#evalValues(actionIndex, action, row);
            let next: Vector[] = [...oldRow];
            for (const [j, columnId] of action.assigned.entries()) {
              const at = this.#columnPositions.get(columnId);
              const value = computed[j];
              if (at === undefined || value === undefined)
                throw new TypeError("Missing MERGE update assignment");
              next[at] = value;
            }
            if (this.scope) {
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
            } else if (this.rel.deferGenerated)
              throw new TypeError("Generated MERGE update needs bound row rules");
            const writes = action.assigned.map((columnId) => {
              const at = this.#columnPositions.get(columnId);
              const value = at === undefined ? undefined : next[at];
              if (!value) throw new TypeError("Missing completed MERGE update column");
              return value;
            });
            if (this.#hooks) await this.#hooks.before("update", oldRow, next);
            this.#releaseIdle();
            const updateWriter = this.#updates.get(actionIndex);
            if (!updateWriter) throw new TypeError("Missing MERGE update writer");
            const doUpdate = () =>
              Promise.resolve(
                updateWriter.update(
                  { length: 1, selection: null, columns: [locatorVector, ...writes] },
                  null,
                  { locator, columnIds: this.#columnIds, values: oldRow },
                ),
              );
            const updated = this.scope
              ? await this.scope.withPrevalidated(this.table.id, doUpdate)
              : await doUpdate();
            if (updated > 0) {
              this.statement.noteFtsMutation(this.table.id, "update");
              this.counts.updated += updated;
              if (this.#hooks) await this.#hooks.after("update", oldRow, next);
            }
            break;
          }

          // NOT MATCHED -> INSERT branch
          let proposed = await this.#evalValues(actionIndex, action, row);
          if (this.scope) {
            proposed = [
              ...(await this.scope.prepare(
                this.table.id,
                { length: 1, selection: null, columns: proposed },
                this.rel.deferGenerated === true,
                this.pool,
                this.grant,
                this.signal,
              )),
            ];
          } else if (this.rel.deferGenerated)
            throw new TypeError("Generated MERGE insert needs bound row rules");
          if (this.#hooks) await this.#hooks.before("insert", null, proposed);
          this.#releaseIdle();
          const insertBatch: Batch = { length: 1, selection: null, columns: proposed };
          const inserted = this.scope
            ? await this.scope.withPrevalidated(this.table.id, () =>
                Promise.resolve(this.#insert.insert(insertBatch, null)),
              )
            : await this.#insert.insert(insertBatch, null);
          if (inserted > 0) {
            this.statement.noteFtsMutation(this.table.id, "upsert");
            this.counts.inserted += inserted;
            if (this.#hooks) await this.#hooks.after("insert", null, proposed);
          }
          break;
        }
      } finally {
        this.context.arena.retireVarlen();
        this.scope?.retire(this.table.id);
        for (const store of this.#assignedStores.values()) store.reset(true);
      }
    }
  }

  finish() {
    const flush = this.#hooks ? this.#hooks.flushAfter() : Promise.resolve();
    return flush.then(() => this.output.finish());
  }

  abort(reason: unknown): void {
    this.output.abort(reason);
  }

  async close(): Promise<void> {
    await this.#pending.catch(() => undefined);
    this.#hooks?.close();
    for (const store of this.#assignedStores.values()) store.close();
    this.#assignedStores.clear();
  }
}
