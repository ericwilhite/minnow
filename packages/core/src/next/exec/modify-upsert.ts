/** One proposal at a time: arbitrate against prior writes before evaluating EXCLUDED. */
import type { TableDef } from "../access/catalog.js";
import { CardinalityViolationError, ConflictKind, type Statement } from "../access/modify.js";
import type { TableSnapshot } from "../access/snapshot.js";
import type { StatementRules } from "./statement-rules.js";
import type { Grant } from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import type { PhysicalType } from "../types.js";
import type { Batch, Vector } from "../vector/vector.js";
import { ColumnStore } from "./column-store.js";
import { compileExpr, PendingSequenceError, type CompileContext } from "./kernels/compile.js";
import {
  ExpressionMemoryError,
  isValidSlot,
  flatOf,
  slotIndex,
  type Compiled,
} from "./kernels/vectors.js";
import { ReturningProjector, requireReturningRules, type ModifyRel } from "./modify-returning.js";
import type { Operator, Transfer } from "./pipeline.js";
import { ensurePoolRoom, type RowExpressionHost } from "./row-expr-host.js";
import { PageBudgetError } from "../page/reader.js";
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
export function upsertMetadata(rel: ModifyRel): number {
  const n = rel.input.output.length - (rel.passthrough ?? 0);
  return 8192 + SORT_ROW_VIEW_BYTES * (rel.input.output.length + 2 * n);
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
export class UpsertWriter implements Operator {
  readonly #insert: ReturnType<Statement["table"]>;
  readonly #update: ReturnType<Statement["table"]>;
  readonly #conflicts: {
    kinds: Uint8Array;
    locators: Float64Array;
    earlier: Int32Array;
    indexIds: Int32Array;
  };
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
    this.#kernels = new UpsertExpressions(rel, {
      ...context,
      input: upsertTypes(rel),
      sequenceAttempt: this.#sequenceAttempt,
    });
    this.#project =
      rel.returning === null
        ? null
        : new ReturningProjector(rel.returning, context, output, pool, grant, signal, rowHost);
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
        await ensurePoolRoom(this.pool, this.grant, need, this.signal);
      }
    }
  }
  async #write(batch: Batch): Promise<void> {
    const conflict = this.rel.onConflict;
    if (!conflict) throw new TypeError("Missing ON CONFLICT clause");
    const n = this.table.columns.length;
    for (let k = 0; k < (batch.selection?.count ?? batch.length); k++) {
      this.signal.throwIfAborted();
      const row = batch.selection?.rows[k] ?? k;
      let proposed: Vector[] = batch.columns.map((column) => sortRowView(column, row));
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
      let affected: Vector[];
      if (kind === ConflictKind.none) {
        this.pool.trimStep();
        const idle = this.grant.held - this.grant.allocated - this.grant.loaned;
        if (idle > 0) this.grant.release(idle);
        const inserted = this.scope
          ? await this.scope.withPrevalidated(this.table.id, () =>
              Promise.resolve(this.#insert.insert(input, null)),
            )
          : await this.#insert.insert(input, null);
        if (inserted > 0) this.statement.noteFtsMutation(this.table.id, "upsert");
        this.counts.inserted += inserted;
        affected = proposed;
      } else {
        if (conflict.action === "nothing") {
          this.scope?.retire(this.table.id);
          continue;
        }
        if (kind === ConflictKind.statement || kind === ConflictKind.batch)
          throw new CardinalityViolationError(this.table.id, row, "ON CONFLICT DO UPDATE");
        const locator = this.#conflicts.locators[0] ?? -1;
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
        const guard = retryGuard("upsert expression");
        let matched = true;
        let need = 0;
        for (;;) {
          this.signal.throwIfAborted();
          try {
            if (this.#kernels.where) {
              const whereKernel = this.#kernels.where;
              const condition = this.#rowHost
                ? await this.#rowHost.evalAsync(() => whereKernel.evaluate(evaluate, null))
                : whereKernel.evaluate(evaluate, null);
              const data = flatOf(condition).data;
              if (data.layout !== "bool") throw new TypeError("Conflict WHERE must be boolean");
              if (!isValidSlot(condition, 0) || data.values[slotIndex(condition, 0)] !== 1) {
                matched = false;
                break;
              }
            }
            for (const [j, kernel] of this.#kernels.assignments.entries())
              values[2 * n + j] = this.#rowHost
                ? await this.#rowHost.evalAsync(() => kernel.evaluate(evaluate, null))
                : kernel.evaluate(evaluate, null);
            break;
          } catch (error) {
            this.context.arena.retireVarlen();
            if (error instanceof PendingSequenceError) {
              await error.wait;
              continue;
            }
            if (!(error instanceof ExpressionMemoryError)) throw error;
            const denied = Math.max(error.bytes, this.#rowHost?.consumeDenied() ?? 0);
            need = Math.max(need + Math.max(65536, denied), this.pool.room + denied);
            guard.round(need);
            await ensurePoolRoom(this.pool, this.grant, need, this.signal);
          }
        }
        if (!matched) {
          this.scope?.retire(this.table.id);
          this.context.arena.retireVarlen();
          this.#old.reset(true);
          continue;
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
          );
          if (this.#assigned.append(assigned, null, 0, 1) !== 1)
            throw new ExpressionMemoryError(this.#assigned.appendNeed(assigned, 0));
          assigned = this.#assigned.vectors();
          this.context.arena.retireVarlen();
        }
        let next: Vector[] = [...current];
        for (const [j, assignment] of conflict.assignments.entries()) {
          const at = this.table.columns.findIndex((column) => column.id === assignment.column),
            value = assigned[j];
          if (at < 0 || !value) throw new TypeError("Missing conflict assignment");
          next[at] = value;
        }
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
        const writes = conflict.assignments.map((assignment) => {
          const value =
            next[this.table.columns.findIndex((column) => column.id === assignment.column)];
          if (!value) throw new TypeError("Missing generated conflict assignment");
          return value;
        });
        this.pool.trimStep();
        const idle = this.grant.held - this.grant.allocated - this.grant.loaned;
        if (idle > 0) this.grant.release(idle);
        // The row just fetched is the update's old version: it need not read it again.
        const doUpdate = () =>
          Promise.resolve(
            this.#update.update(
              { length: 1, selection: null, columns: [locatorVector, ...writes] },
              null,
              { locator, columnIds: this.#columnIds, values: current },
            ),
          );
        const updated = this.scope
          ? await this.scope.withPrevalidated(this.table.id, doUpdate)
          : await doUpdate();
        if (updated > 0) this.statement.noteFtsMutation(this.table.id, "upsert");
        this.counts.updated += updated;
        affected = [...next, ...proposed.slice(n)];
      }
      if (this.#project)
        await this.#project.emit({ length: 1, selection: null, columns: affected });
      this.context.arena.retireVarlen();
      this.scope?.retire(this.table.id);
      this.#old.reset(true);
      this.#assigned.reset(true);
    }
  }
  finish() {
    return this.#project?.finish() ?? this.output.finish();
  }
  abort(reason: unknown): void {
    // The memo's readers and charges go back now; a fetch in flight fails with the statement.
    this.#fetcher.close();
    this.#project?.abort(reason);
  }
  async close(): Promise<void> {
    await this.#pending.catch(() => undefined);
    this.#fetcher.close();
    this.#project = null;
    this.#assigned.close();
    this.#old.close();
    this.#table = null;
  }
}
