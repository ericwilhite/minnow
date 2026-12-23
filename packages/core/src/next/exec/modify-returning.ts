/** Mutation-phase kernels: complete scoped row rules, then RETURNING only for accepted writes. */
import type { TableDef } from "../access/catalog.js";
import type { Statement } from "../access/modify.js";
import {
  CheckViolationError,
  ClosedSetViolationError,
  NotNullViolationError,
} from "../access/modify.js";
import { expressionDataError } from "./expression-errors.js";
import { rowValueError, UnsupportedPlanError } from "./errors.js";
import type { Rel, ScalarExpr } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import type { Batch, Selection, Vector } from "../vector/vector.js";
import {
  compileExpr,
  countSequenceCalls,
  hasNextvalCall,
  PendingSequenceError,
  type CompileContext,
} from "./kernels/compile.js";
import { pushAndWait, type Operator, type Transfer } from "./pipeline.js";
import { ProjectOperator } from "./filter.js";
import { ExpressionMemoryError, type Compiled } from "./kernels/vectors.js";
import type { StatementRules } from "./statement-rules.js";
import type { Pool } from "./spill-pool.js";
import type { Grant } from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import { ensurePoolRoom, type RowExpressionHost } from "./row-expr-host.js";
import { rowHooksFor, type RowHookEvent, type RowTriggerHooks } from "./row-hooks.js";
import { sortRowView } from "./sort-row.js";

export type ModifyRel = Extract<Rel, { op: "modify" }>;
export const MODIFY_ROWS = 256;
/** Check after the writer capability preflight, before any candidate can be accepted. */
export function requireReturningRules(
  rel: ModifyRel,
  table: TableDef,
  scope: StatementRules | undefined,
): void {
  if (
    rel.kind !== "delete" &&
    rel.returning !== null &&
    !scope &&
    table.columns.some((column) => !column.nullable || column.allowedValues !== undefined)
  )
    throw new UnsupportedPlanError("RETURNING row validation requires its admitted scope");
}

export function returningShape(rel: ModifyRel): {
  start: number;
  width: number;
  types: readonly PhysicalType[];
} {
  const start = rel.kind === "insert" || rel.kind === "upsert" ? 0 : 1 + rel.assigned.length;
  const width = rel.input.output.length - start - (rel.passthrough ?? 0);
  return { start, width, types: rel.input.output.slice(start).map((column) => column.type) };
}
export const returningMetadata = (rel: ModifyRel): number =>
  2048 + 64 * rel.input.output.length + 4 * MODIFY_ROWS;

/** Projects accepted RETURNING rows, using row-by-row R23 slicing and pool growth when variable
 * expressions are present, and the vectorized ProjectOperator fast path otherwise. */
export class ReturningProjector {
  readonly #project: ProjectOperator | null;
  readonly #exprs: readonly Compiled[] | null;
  readonly #sequenceAttempt: { value: number } | null;
  readonly #rowByRowSequences: boolean;
  readonly #one: Selection = { rows: new Uint16Array(1), count: 1 };
  constructor(
    exprs: readonly ScalarExpr[],
    readonly context: CompileContext,
    readonly output: Operator,
    readonly pool: Pool,
    readonly grant: Grant,
    readonly signal: AbortSignal,
    readonly rowHost?: RowExpressionHost,
  ) {
    if (rowHost) {
      const seqCalls = countSequenceCalls(exprs);
      this.#sequenceAttempt = seqCalls > 0 ? (context.sequenceAttempt ?? { value: 0 }) : null;
      this.#rowByRowSequences = seqCalls > 1 || hasNextvalCall(exprs);
      const compileContext =
        this.#sequenceAttempt !== null && context.sequenceAttempt === undefined
          ? { ...context, sequenceAttempt: this.#sequenceAttempt }
          : context;
      this.#exprs = exprs.map((expr) => compileExpr(expr, compileContext));
      this.#project = null;
    } else {
      this.#sequenceAttempt = null;
      this.#rowByRowSequences = false;
      this.#exprs = null;
      this.#project = new ProjectOperator(exprs, context, output, {
        signal,
        available: () => Infinity,
      });
    }
  }
  async emit(batch: Batch): Promise<void> {
    if (this.#project !== null) {
      if (this.#project.push(batch) === "blocked") await this.#project.ready();
      return;
    }
    const exprs = this.#exprs;
    const host = this.rowHost;
    if (!exprs) return;
    const count = batch.selection?.count ?? batch.length;
    if (count === 0) return;
    if (!this.#rowByRowSequences && (!host || host.nodeCount === 0)) {
      if (this.#sequenceAttempt !== null) this.#sequenceAttempt.value += 1;
      for (;;) {
        try {
          const columns = exprs.map((expr) => expr.evaluate(batch, batch.selection));
          await pushAndWait(this.output, {
            length: batch.length,
            columns,
            selection: batch.selection,
          });
          return;
        } catch (error) {
          if (error instanceof PendingSequenceError) {
            this.context.arena.retireVarlen();
            await error.wait;
            continue;
          }
          if (!expressionDataError(error) && !(error instanceof ExpressionMemoryError)) throw error;
          this.context.arena.retireVarlen();
          break;
        }
      }
    }
    for (let k = 0; k < count; k++) {
      this.signal.throwIfAborted();
      this.#one.rows[0] = batch.selection?.rows[k] ?? k;
      if (this.#sequenceAttempt !== null) this.#sequenceAttempt.value += 1;
      const guard = retryGuard("returning expression");
      let columns: Vector[];
      let need = 0;
      for (;;) {
        this.signal.throwIfAborted();
        try {
          columns = [];
          for (const expr of exprs)
            columns.push(
              host
                ? await host.evalAsync(() => expr.evaluate(batch, this.#one))
                : expr.evaluate(batch, this.#one),
            );
          break;
        } catch (error) {
          this.context.arena.retireVarlen();
          if (error instanceof PendingSequenceError) {
            await error.wait;
            continue;
          }
          if (!(error instanceof ExpressionMemoryError)) throw error;
          const denied = Math.max(error.bytes, host?.consumeDenied() ?? 0);
          need = Math.max(need + Math.max(65536, denied), this.pool.room + denied);
          guard.round(need);
          await ensurePoolRoom(this.pool, this.grant, need, this.signal, host?.onRefuse);
        }
      }
      try {
        await pushAndWait(this.output, {
          length: batch.length,
          columns,
          selection: this.#one,
        });
      } finally {
        this.context.arena.retireVarlen();
      }
    }
  }
  finish() {
    return this.#project ? this.#project.finish() : this.output.finish();
  }
  abort(reason: unknown): void {
    this.#project?.abort(reason);
  }
}

export class ReturningWriter implements Operator {
  readonly #written: Selection;
  readonly #part: Selection;
  #project: ReturningProjector | null;
  readonly #assigned: readonly number[];
  readonly #start: number;
  readonly #width: number;
  readonly #writer: ReturnType<Statement["table"]>;
  readonly #hooks: RowTriggerHooks | undefined;
  #pending: Promise<void> = Promise.resolve();
  constructor(
    readonly rel: ModifyRel,
    statement: Statement,
    readonly table: TableDef,
    readonly context: CompileContext,
    readonly output: Operator,
    readonly signal: AbortSignal,
    readonly counts: { inserted: number; updated: number; deleted: number },
    readonly scope: StatementRules | undefined,
    readonly pool: Pool,
    readonly grant: Grant,
    uniqueTargets: boolean,
    rowHost?: RowExpressionHost,
  ) {
    context.arena.take(returningMetadata(rel));
    this.#written = { rows: new Uint16Array(MODIFY_ROWS), count: 0 };
    this.#part = { rows: new Uint16Array(MODIFY_ROWS), count: 0 };
    this.#assigned = rel.assigned.map((id) =>
      table.columns.findIndex((column) => column.id === id),
    );
    const shape = returningShape(rel);
    this.#hooks = rowHooksFor(statement);
    if (this.#hooks !== undefined && shape.width !== table.columns.length)
      throw new TypeError("Row triggers need the whole row");
    this.#start = shape.start;
    this.#width = shape.width;
    this.#writer = statement.table(rel.tableId, {
      assigned: rel.assigned,
      onRepeat: rel.onRepeat,
      uniqueTargets,
      ...(!uniqueTargets && rel.kind !== "insert" ? { requireTrackedTargets: true } : {}),
    });
    requireReturningRules(rel, table, scope);
    this.#project =
      rel.returning === null
        ? null
        : new ReturningProjector(rel.returning, context, output, pool, grant, signal, rowHost);
  }
  push(batch: Batch, transfer?: Transfer): "blocked" {
    this.#pending = this.#write(batch).finally(() => transfer?.release());
    return "blocked";
  }
  async #write(batch: Batch): Promise<void> {
    const total = batch.selection?.count ?? batch.length;
    for (let from = 0; from < total;) {
      this.signal.throwIfAborted();
      let count = this.#hooks === undefined ? total - from : 1;
      this.#hooks?.row();
      let prepared: { columns: readonly Vector[]; affected: readonly Vector[] };
      for (;;) {
        for (let k = 0; k < count; k++)
          this.#part.rows[k] = batch.selection?.rows[from + k] ?? from + k;
        this.#part.count = count;
        if (this.#hooks !== undefined) {
          const { old, next } = this.#images(batch);
          await this.#hooks.before(this.rel.kind as RowHookEvent, old, next);
        }
        try {
          prepared = await this.#prepare({ ...batch, selection: this.#part });
          break;
        } catch (error) {
          if (count === 1) throw error;
          if (
            rowValueError(error) ||
            error instanceof CheckViolationError ||
            error instanceof ClosedSetViolationError ||
            error instanceof NotNullViolationError
          ) {
            // Failed preparation wrote nothing. Replay complete candidates in row order so
            // an earlier RETURNING error is not hidden by a later candidate's row rule.
            this.scope?.retire(this.table.id);
            count = 1;
          } else if (error instanceof ExpressionMemoryError)
            count = Math.max(1, Math.floor(count / 2));
          else throw error;
        }
      }
      const kind = this.rel.kind as "insert" | "update" | "delete";
      this.pool.trimStep();
      const idle = this.grant.held - this.grant.allocated - this.grant.loaned;
      if (idle > 0) this.grant.release(idle);
      const writeBatch = () =>
        Promise.resolve(
          this.#writer[kind](
            { ...batch, selection: this.#part, columns: prepared.columns },
            this.#written,
          ),
        );
      const written =
        kind !== "delete" && this.#width > 0 && this.scope
          ? await this.scope.withPrevalidated(this.table.id, writeBatch)
          : await writeBatch();
      this.counts[kind === "insert" ? "inserted" : kind === "update" ? "updated" : "deleted"] +=
        written;
      if (this.#hooks !== undefined && written > 0) {
        const { old, next } = this.#images(batch, prepared.affected);
        this.#hooks.after(kind, old, next);
      }
      const project = this.#project;
      if (project && this.#written.count > 0) {
        await project.emit({
          length: batch.length,
          columns: prepared.affected,
          selection: this.#written,
        });
      }
      this.context.arena.retireVarlen();
      this.scope?.retire(this.table.id);
      from += count;
    }
  }
  /** The one row at hand for its triggers: OLD as read, NEW as proposed or as `written`. */
  #images(
    batch: Batch,
    written?: readonly Vector[],
  ): { readonly old: readonly Vector[] | null; readonly next: readonly Vector[] | null } {
    const row = this.#part.rows[0] ?? 0;
    const { kind } = this.rel;
    const view = (columns: readonly Vector[]): Vector[] =>
      columns.slice(0, this.#width).map((column) => sortRowView(column, row));
    const old = kind === "insert" ? null : view(batch.columns.slice(this.#start));
    if (kind === "delete") return { old, next: null };
    if (written !== undefined) return { old, next: view(written) };
    const next = view(batch.columns.slice(this.#start));
    if (kind === "update")
      for (const [j, position] of this.#assigned.entries()) {
        const value = batch.columns[j + 1];
        if (position >= 0 && value) next[position] = sortRowView(value, row);
      }
    return { old, next };
  }
  async #prepare(
    batch: Batch,
  ): Promise<{ columns: readonly Vector[]; affected: readonly Vector[] }> {
    const kind = this.rel.kind;
    let write = batch.columns.slice(0, kind === "insert" ? this.#width : this.#start);
    let affected = kind === "insert" ? [...batch.columns] : batch.columns.slice(this.#start);
    if (kind === "update" && this.#width > 0) {
      for (const [j, position] of this.#assigned.entries()) {
        const value = batch.columns[j + 1];
        if (position < 0 || !value) throw new TypeError("Missing affected assignment");
        affected[position] = value;
      }
    }
    if (kind !== "delete" && this.#width > 0 && this.scope) {
      const complete = await this.scope.prepare(
        this.table.id,
        { ...batch, columns: affected.slice(0, this.#width) },
        this.rel.deferGenerated === true,
        this.pool,
        this.grant,
        this.signal,
      );
      affected = [...complete, ...affected.slice(this.#width)];
      if (kind === "insert") write = [...complete];
      else {
        const locator = batch.columns[0];
        if (!locator) throw new TypeError("Missing update locator");
        write = [
          locator,
          ...this.#assigned.map((position) => {
            const value = complete[position];
            if (!value) throw new TypeError("Missing completed assignment");
            return value;
          }),
        ];
      }
    } else if (kind !== "delete" && this.rel.deferGenerated)
      throw new TypeError("Generated writes need their admitted row-rule scope");
    return { columns: write, affected };
  }
  ready() {
    return this.#pending;
  }
  finish() {
    const finish = () => (this.#project ? this.#project.finish() : this.output.finish());
    return this.#hooks === undefined ? finish() : this.#hooks.flushAfter().then(finish);
  }
  async close(): Promise<void> {
    await this.#pending.catch(() => undefined);
    this.#hooks?.close();
    this.#project = null;
  }
  abort(reason: unknown): void {
    this.#project?.abort(reason);
  }
}
