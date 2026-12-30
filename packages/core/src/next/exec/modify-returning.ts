/** Mutation-phase kernels: complete scoped row rules, then RETURNING only for accepted writes. */
import type { TableDef } from "../access/catalog.js";
import type { MaybePromise } from "../access/key-index.js";
import type { Statement, TableWriter } from "../access/modify.js";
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
import { releaseIdle } from "./admission.js";
import { ProjectOperator } from "./filter.js";
import { ExpressionMemoryError, type Compiled } from "./kernels/vectors.js";
import type { StatementRules } from "./statement-rules.js";
import type { Pool } from "./spill-pool.js";
import type { Grant } from "../memory/governor.js";
import { evalPoolWithRetry, type RowExpressionHost } from "./row-expr-host.js";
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
/** Where the row to write is in a modification's input. */
export interface WriteShape {
  readonly kind: ModifyRel["kind"];
  readonly start: number;
  readonly width: number;
  /** Position in the table of each assigned column. */
  readonly assigned: readonly number[];
  /** The generated columns: the input has no value for one that is assigned. */
  readonly generated: ReadonlySet<number>;
}
export const writeShape = (rel: ModifyRel, table: TableDef): WriteShape => ({
  kind: rel.kind,
  ...returningShape(rel),
  assigned: rel.assigned.map((id) => table.columns.findIndex((column) => column.id === id)),
  generated: new Set(
    table.columns.flatMap(({ generatedSql }, at) => (generatedSql === null ? [] : [at])),
  ),
});
/**
 * What the writer takes for `batch`, and the affected rows. `complete` computes the generated
 * columns of whole rows and checks their rules. `followed`: `followedRows` of the batch.
 */
export async function completeWrite(
  shape: WriteShape,
  batch: Batch,
  complete: ((rows: Batch) => Promise<readonly Vector[]>) | null,
  followed: readonly Vector[] | null,
): Promise<{ columns: readonly Vector[]; affected: readonly Vector[] }> {
  const { kind, start, width, assigned, generated } = shape;
  const given = affectedRows(shape, batch);
  const affected = followed === null ? given : [...followed, ...given.slice(width)];
  const write = kind === "insert" ? affected.slice(0, width) : batch.columns.slice(0, start);
  if (kind === "delete" || width === 0 || complete === null) return { columns: write, affected };
  const rows = await complete({ ...batch, columns: affected.slice(0, width) });
  const done = [...rows, ...affected.slice(width)];
  if (kind === "insert") return { columns: rows, affected: done };
  const locator = batch.columns[0];
  if (!locator) throw new TypeError("Missing update locator");
  const values = assigned.map((position, j) => {
    // The writer follows the assigned references itself: one assigned in part changes others.
    const given = followed !== null && !generated.has(position);
    const value = given ? batch.columns[j + 1] : rows[position];
    if (!value) throw new TypeError("Missing completed assignment");
    return value;
  });
  return { columns: [locator, ...values], affected: done };
}
/** The new rows with the columns after them (RETURNING's); a delete's old ones. */
function affectedRows({ kind, start, width, assigned }: WriteShape, batch: Batch): Vector[] {
  const rows = kind === "insert" ? [...batch.columns] : batch.columns.slice(start);
  if (kind === "update" && width > 0)
    for (const [j, position] of assigned.entries()) {
      const value = batch.columns[j + 1];
      if (position < 0 || !value) throw new TypeError("Missing affected assignment");
      rows[position] = value;
    }
  return rows;
}
/** The batch's new rows as they will be stored (`TableWriter.followed`), where they differ. */
export function followedRows(
  writer: TableWriter,
  shape: WriteShape,
  batch: Batch,
  assigned: readonly number[],
): MaybePromise<readonly Vector[] | null> {
  const { kind, start, width } = shape;
  if (writer.followed === undefined || kind === "delete" || width === 0) return null;
  const rows: Batch = { ...batch, columns: affectedRows(shape, batch).slice(0, width) };
  const old = batch.columns.slice(start, start + width);
  const followed = writer.followed(rows, kind === "update" ? { update: { old, assigned } } : {});
  const changed = (next: Batch) => (next === rows ? null : next.columns);
  return followed instanceof Promise ? followed.then(changed) : changed(followed);
}
export const returningMetadata = (rel: ModifyRel): number =>
  2048 + 64 * rel.input.output.length + 4 * MODIFY_ROWS;

/** Projects accepted RETURNING rows, using row-by-row cooperative slicing and pool growth when
 * variable expressions are present, and the vectorized ProjectOperator fast path otherwise. */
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
    this.context.arena.assertBatch(batch.length);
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
      const columns = await evalPoolWithRetry(
        {
          label: "returning expression",
          signal: this.signal,
          arena: this.context.arena,
          pool: this.pool,
          grant: this.grant,
          host,
        },
        async () => {
          const out: Vector[] = [];
          for (const expr of exprs)
            out.push(
              host
                ? await host.evalAsync(() => expr.evaluate(batch, this.#one))
                : expr.evaluate(batch, this.#one),
            );
          return out;
        },
      );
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
  readonly #shape: WriteShape;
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
    this.#shape = writeShape(rel, table);
    this.#hooks = rowHooksFor(statement);
    if (this.#hooks !== undefined && this.#shape.width !== table.columns.length)
      throw new TypeError("Row triggers need the whole row");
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
    if (this.#project !== null) this.context.arena.assertBatch(batch.length);
    const total = batch.selection?.count ?? batch.length;
    const directBatch =
      this.#hooks === undefined && this.#project === null && batch.selection === null;
    for (let from = 0; from < total;) {
      this.signal.throwIfAborted();
      let count =
        this.#hooks !== undefined
          ? 1
          : directBatch && from === 0
            ? total
            : Math.min(MODIFY_ROWS, total - from);
      this.#hooks?.row();
      let prepared: { columns: readonly Vector[]; affected: readonly Vector[] };
      let whole = false;
      for (;;) {
        whole = directBatch && from === 0 && count === total;
        let stepSelection: Selection | null = null;
        if (!whole) {
          if (count > MODIFY_ROWS) count = MODIFY_ROWS;
          if (count > this.#part.rows.length)
            throw new RangeError(
              `Modify slice count ${String(count)} exceeds selection buffer capacity ${String(this.#part.rows.length)}`,
            );
          for (let k = 0; k < count; k++)
            this.#part.rows[k] = batch.selection?.rows[from + k] ?? from + k;
          this.#part.count = count;
          stepSelection = this.#part;
        }
        const own: Batch = { ...batch, selection: stepSelection };
        const rows = followedRows(this.#writer, this.#shape, own, this.rel.assigned);
        const followed = rows instanceof Promise ? await rows : rows;
        if (this.#hooks !== undefined) {
          const { old, next } = this.#images(batch, followed ?? undefined);
          await this.#hooks.before(this.rel.kind as RowHookEvent, old, next);
        }
        try {
          prepared = await this.#prepare(own, followed);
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
            count = Math.max(1, Math.min(MODIFY_ROWS, Math.floor(count / 2)));
          else throw error;
        }
      }
      const kind = this.rel.kind as "insert" | "update" | "delete";
      this.pool.trimStep();
      releaseIdle(this.grant);
      const writeBatch = () =>
        Promise.resolve(
          this.#writer[kind](
            { ...batch, selection: whole ? null : this.#part, columns: prepared.columns },
            this.#project === null ? null : this.#written,
          ),
        );
      const written =
        kind !== "delete" && this.#shape.width > 0 && this.scope
          ? await this.scope.withPrevalidated(this.table.id, writeBatch)
          : await writeBatch();
      this.counts[kind === "insert" ? "inserted" : kind === "update" ? "updated" : "deleted"] +=
        written;
      if (this.#hooks !== undefined && written > 0) {
        const { old, next } = this.#images(batch, prepared.affected);
        await this.#hooks.after(kind, old, next);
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
  /** The one row at hand for its triggers: OLD as read, NEW as proposed or as `written` says. */
  #images(
    batch: Batch,
    written?: readonly Vector[],
  ): { readonly old: readonly Vector[] | null; readonly next: readonly Vector[] | null } {
    const row = this.#part.rows[0] ?? 0;
    const { kind } = this.rel;
    const view = (columns: readonly Vector[]): Vector[] =>
      columns.slice(0, this.#shape.width).map((column) => sortRowView(column, row));
    const old = kind === "insert" ? null : view(batch.columns.slice(this.#shape.start));
    if (kind === "delete") return { old, next: null };
    if (written !== undefined) return { old, next: view(written) };
    const next = view(batch.columns.slice(this.#shape.start));
    if (kind === "update")
      for (const [j, position] of this.#shape.assigned.entries()) {
        const value = batch.columns[j + 1];
        if (position >= 0 && value) next[position] = sortRowView(value, row);
      }
    return { old, next };
  }
  #prepare(
    batch: Batch,
    followed: readonly Vector[] | null,
  ): Promise<{ columns: readonly Vector[]; affected: readonly Vector[] }> {
    const { scope } = this;
    const generated = this.rel.deferGenerated === true;
    if (!scope && generated && this.rel.kind !== "delete")
      throw new TypeError("Generated writes need their admitted row-rule scope");
    return completeWrite(
      this.#shape,
      batch,
      scope
        ? (rows) =>
            scope.prepare(this.table.id, rows, generated, this.pool, this.grant, this.signal)
        : null,
      followed,
    );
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
