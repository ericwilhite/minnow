/** MERGE INTO execution: evaluate WHEN MATCHED / WHEN NOT MATCHED branches against spooled
 * source LEFT JOIN target rows, enforcing repeat-target 21000, constraints, generated columns,
 * FKs, triggers, memory admission, and AbortSignal. */
import type { TableDef } from "../access/catalog.js";
import type { Statement } from "../access/modify.js";
import type { Grant } from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import type { PhysicalType } from "../types.js";
import type { Batch, Vector } from "../vector/vector.js";
import { ColumnStore } from "./column-store.js";
import {
  compileExpr,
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

  async #write(batch: Batch): Promise<void> {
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
