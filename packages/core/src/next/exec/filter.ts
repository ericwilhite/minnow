/**
 * The `filter` and `project` operators (ir/ir.ts), over compiled kernels (exec/kernels/).
 *
 * - Filter splits its predicate's top-level AND into conjuncts and evaluates each only on the
 *   rows the previous ones kept, writing a selection vector: no row is copied, and a later
 *   conjunct never sees (or raises an error on) a row an earlier one rejected. A batch with no
 *   survivors is not pushed.
 * - Project evaluates every expression on the batch's active rows and pushes a batch of the
 *   results with the same selection (columns are the kernels' own output vectors, or input
 *   columns passed through).
 * - Both are synchronous and pass readiness through: `blocked` from downstream keeps the input
 *   batch borrowed (exec/pipeline.ts), and their output buffers are not touched until the next
 *   push.
 * - Computed projections and filters do not forward a `transfer`: the batch they push carries their own reusable selection or
 *   output vectors, which a retaining consumer must copy. They hold an incoming transfer until
 *   downstream is ready, then release it.
 */
import type { ScalarExpr } from "../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import type { PageColumnMap, ScanPageColumn, ScanPageConsumer } from "./page-consumer.js";
import type { Batch, Selection, Vector } from "../vector/vector.js";
import {
  compileExpr,
  countSequenceCalls,
  DeferredInitPlanError,
  hasNextvalCall,
  PendingSequenceError,
  selectTrue,
  type CompileContext,
} from "./kernels/compile.js";
import type { Compiled } from "./kernels/vectors.js";
import { projectionStep } from "./projection-step.js";
import { ExpressionMemoryError, IDENTITY } from "./kernels/vectors.js";
import { expressionDataError as dataError } from "./expression-errors.js";
import { Slice } from "./slices.js";
import { afterYield, yieldTask, YIELD_INTERVAL_MS } from "./pipeline.js";
import { MemoryAdmissionError, type Loan } from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import type { MaybePromise } from "../access/key-index.js";
import type { Operator, PushResult, Transfer } from "./pipeline.js";
import { isRowSuspension, rowExpressionHostOf, type RowExpressionHost } from "./row-expr-host.js";

/** The conjuncts of `predicate` (nested ANDs flattened), in order. */
export function conjuncts(predicate: ScalarExpr): ScalarExpr[] {
  if (predicate.op !== "and") return [predicate];
  return predicate.args.flatMap(conjuncts);
}

/** Narrows a batch's selection to the rows every conjunct holds for. */
export class Predicate {
  readonly #conjuncts: readonly Compiled[];
  readonly #a: Selection;
  readonly #b: Selection;
  constructor(predicate: ScalarExpr, context: CompileContext) {
    this.#conjuncts = conjuncts(predicate).map((conjunct) => compileExpr(conjunct, context));
    const capacity = context.arena.capacity;
    context.arena.take(4 * capacity);
    this.#a = { rows: new Uint16Array(capacity), count: 0 };
    this.#b = { rows: new Uint16Array(capacity), count: 0 };
  }
  /** The surviving rows (owned by this predicate until its next call). */
  select(batch: Batch): Selection {
    let rows: Selection | null = batch.selection;
    let out = this.#a;
    for (const conjunct of this.#conjuncts) {
      rows = selectTrue(conjunct, batch, rows, out);
      if (rows.count === 0) return rows;
      out = out === this.#a ? this.#b : this.#a;
    }
    if (rows === null) {
      // No conjuncts: every row.
      const all = this.#a;
      for (let k = 0; k < batch.length; k++) all.rows[k] = k;
      all.count = batch.length;
      return all;
    }
    return rows;
  }
}

/** Holds an input transfer until downstream readiness, then releases it. */
class TransferHold {
  #held: Transfer | null = null;
  after(result: PushResult, transfer: Transfer | undefined): PushResult {
    if (transfer === undefined) return result;
    if (result === "ready") transfer.release();
    else this.#held = transfer;
    return result;
  }
  async ready(downstream: Operator): Promise<void> {
    try {
      await downstream.ready();
    } finally {
      this.#held?.release();
      this.#held = null;
    }
  }
  abort(): void {
    this.#held?.release();
    this.#held = null;
  }
}

function isTrivialWithSequence(expr: ScalarExpr): boolean {
  return (
    expr.op === "column" ||
    expr.op === "literal" ||
    expr.op === "param" ||
    (expr.op === "call" &&
      (expr.fn === "nextval" || expr.fn === "currval") &&
      expr.args.every((arg) => arg.op === "literal"))
  );
}

/** Counters for adaptive step retries/loans (tests assert work, not wall time). */
export const projectStepWork = {
  tries: 0,
  loans: 0,
  rows: 0,
};

export interface ExpressionProgress {
  available(): number;
  readonly signal: AbortSignal;
  readonly host?: RowExpressionHost | null;
  readonly grow?: (bytes: number) => Promise<Loan | null>;
  readonly releaseIdle?: () => void;
}

/** Retries an expression after resolving deferred initPlans or pending sequences (slow path only). */
async function retryPending<T>(
  initial: DeferredInitPlanError | PendingSequenceError,
  arena: CompileContext["arena"],
  resolve: ((slot: number) => Promise<void>) | undefined,
  check: () => void,
  run: () => Promise<T> | T,
  onRetryError?: (error: DeferredInitPlanError | PendingSequenceError) => void,
): Promise<T> {
  let next: DeferredInitPlanError | PendingSequenceError = initial;
  for (;;) {
    if (next instanceof DeferredInitPlanError) {
      if (resolve === undefined) throw next;
      await resolve(next.slot);
    } else {
      await next.wait;
    }
    check();
    try {
      const result = await run();
      check();
      return result;
    } catch (retryError) {
      if (
        (retryError instanceof DeferredInitPlanError && resolve !== undefined) ||
        retryError instanceof PendingSequenceError
      ) {
        if (onRetryError !== undefined) onRetryError(retryError);
        else arena.retireVarlen();
        next = retryError;
        continue;
      }
      throw retryError;
    }
  }
}

/** Single-row expression retry loop with deferred initPlans, pending sequences, and progress loans. */
async function evalRowWithProgress<T>(
  label: string,
  context: CompileContext,
  host: RowExpressionHost | null | undefined,
  progress: ExpressionProgress | undefined,
  check: () => void,
  evaluate: () => T,
  deliver: (value: T) => Promise<void> | void,
  cleanup?: () => void,
): Promise<void> {
  const arena = context.arena;
  const guard = progress?.grow ? retryGuard(label) : null;
  let need = 0;
  let loan: Loan | null = null;
  try {
    let result: T;
    for (;;) {
      check();
      try {
        result = host && host.nodeCount > 0 ? await host.evalAsync(evaluate) : evaluate();
        break;
      } catch (error) {
        if (error instanceof DeferredInitPlanError && context.resolveInitPlan !== undefined) {
          arena.retireVarlen();
          await context.resolveInitPlan(error.slot);
          continue;
        }
        if (error instanceof PendingSequenceError) {
          arena.retireVarlen();
          await error.wait;
          continue;
        }
        if (error instanceof ExpressionMemoryError) {
          const hostDenied = host?.consumeDenied() ?? 0;
          const denied = Math.max(error.bytes, hostDenied);
          const liveVarlen = arena.retireVarlenBytes();
          loan?.repay();
          loan = null;
          if (progress?.grow && guard) {
            const required = Math.max(liveVarlen + error.bytes, denied);
            need = need === 0 ? required : Math.max(required, need + Math.max(4096, denied));
            guard.round(need);
            const borrowed = await progress.grow(need);
            loan = borrowed ?? null;
            continue;
          }
          throw new MemoryAdmissionError(label, denied, 0);
        }
        throw error;
      }
    }
    await deliver(result);
  } finally {
    cleanup?.();
    arena.retireVarlen();
    loan?.repay();
    progress?.releaseIdle?.();
  }
}

export class FilterOperator implements Operator {
  readonly #predicate: Predicate;
  readonly #slice = new Slice(YIELD_INTERVAL_MS);
  readonly #hold = new TransferHold();
  readonly #sequenceAttempt: { value: number } | null;
  readonly #rowByRowSequences: boolean;
  readonly #host: RowExpressionHost | null;
  #pending: Promise<void> | null = null;
  #aborted = false;
  #reason: unknown;
  constructor(
    predicate: ScalarExpr,
    readonly context: CompileContext,
    readonly downstream: Operator,
    readonly rowHost?: RowExpressionHost | null,
    readonly progress?: ExpressionProgress,
  ) {
    const seqCalls = countSequenceCalls(predicate);
    this.#sequenceAttempt = seqCalls > 0 ? (context.sequenceAttempt ?? { value: 0 }) : null;
    this.#rowByRowSequences =
      seqCalls > 1 ||
      (hasNextvalCall(predicate) &&
        (conjuncts(predicate).length > 1 || !isTrivialWithSequence(predicate)));
    const compileContext =
      this.#sequenceAttempt !== null && context.sequenceAttempt === undefined
        ? { ...context, sequenceAttempt: this.#sequenceAttempt }
        : context;
    this.#predicate = new Predicate(predicate, compileContext);
    this.#host = rowHost ?? rowExpressionHostOf(context.arena) ?? null;
    context.ownOperator?.(this);
  }
  #deliver(batch: Batch, selection: Selection, transfer?: Transfer): PushResult {
    if (this.rowHost) this.context.arena.retireVarlen();
    if (selection.count === 0) {
      transfer?.release();
      return "ready";
    }
    const all = selection.count === batch.length;
    let result: PushResult;
    try {
      result = this.downstream.push({
        length: batch.length,
        columns: batch.columns,
        selection: all ? null : selection,
      });
    } catch (error) {
      transfer?.release();
      throw error;
    }
    return this.#hold.after(result, transfer);
  }
  push(batch: Batch, transfer?: Transfer): PushResult {
    this.#pending = null;
    if (this.#rowByRowSequences) {
      this.#pending = this.#precise(batch).finally(() => transfer?.release());
      return "blocked";
    }
    if (this.#sequenceAttempt !== null) this.#sequenceAttempt.value += 1;
    let selection: Selection;
    const host = this.#host;
    try {
      if (host !== null && host.nodeCount > 0) {
        const prev = host.beginSuspendable();
        try {
          selection = this.#predicate.select(batch);
        } finally {
          host.endSuspendable(prev);
        }
      } else {
        selection = this.#predicate.select(batch);
      }
    } catch (error) {
      if (isRowSuspension(error) && host) {
        this.#pending = this.#finishAsync(
          batch,
          transfer,
          host,
          async () => {
            try {
              const sel = await host.resumeAsync(error, () => this.#predicate.select(batch));
              this.#check();
              return sel;
            } catch (resumeError) {
              const resolve = this.context.resolveInitPlan;
              if (
                (resumeError instanceof DeferredInitPlanError && resolve !== undefined) ||
                resumeError instanceof PendingSequenceError
              ) {
                this.context.arena.retireVarlen();
                return retryPending(
                  resumeError,
                  this.context.arena,
                  resolve,
                  () => this.#check(),
                  () => host.continueAsync(() => this.#predicate.select(batch)),
                );
              }
              throw resumeError;
            }
          },
          true,
        );
        return "blocked";
      }
      if (
        (error instanceof DeferredInitPlanError && this.context.resolveInitPlan !== undefined) ||
        error instanceof PendingSequenceError
      ) {
        this.context.arena.retireVarlen();
        const resolve = this.context.resolveInitPlan;
        this.#pending = this.#finishAsync(
          batch,
          transfer,
          this.rowHost ?? null,
          () =>
            retryPending(
              error,
              this.context.arena,
              resolve,
              () => this.#check(),
              () =>
                host && host.nodeCount > 0
                  ? host.continueAsync(() => this.#predicate.select(batch))
                  : this.#predicate.select(batch),
            ),
          this.rowHost != null,
        );
        return "blocked";
      }
      if (error instanceof ExpressionMemoryError) {
        const denied = Math.max(error.bytes, this.rowHost?.consumeDenied() ?? 0);
        if (
          this.progress?.grow !== undefined ||
          (this.rowHost && (batch.selection?.count ?? batch.length) > 1)
        ) {
          this.context.arena.retireVarlen();
          this.#pending = this.#precise(batch).finally(() => transfer?.release());
          return "blocked";
        }
        throw new MemoryAdmissionError("filter expression", denied, 0);
      }
      if (!dataError(error)) throw error;
      this.context.arena.retireVarlen();
      this.#pending = this.#precise(batch).finally(() => transfer?.release());
      return "blocked";
    }
    return this.#deliver(batch, selection, transfer);
  }
  async #finishAsync(
    batch: Batch,
    transfer: Transfer | undefined,
    deniedHost: RowExpressionHost | null,
    evaluate: () => Promise<Selection>,
    splitMultiRow: boolean,
  ): Promise<void> {
    let sel: Selection;
    try {
      sel = await evaluate();
    } catch (asyncError) {
      if (asyncError instanceof ExpressionMemoryError) {
        const denied = Math.max(asyncError.bytes, deniedHost?.consumeDenied() ?? 0);
        if (
          this.progress?.grow !== undefined ||
          (splitMultiRow && (batch.selection?.count ?? batch.length) > 1)
        ) {
          this.context.arena.retireVarlen();
          try {
            await this.#precise(batch);
          } finally {
            transfer?.release();
          }
          return;
        }
        this.context.arena.retireVarlen();
        transfer?.release();
        throw new MemoryAdmissionError("filter expression", denied, 0);
      }
      if (dataError(asyncError)) {
        this.context.arena.retireVarlen();
        try {
          await this.#precise(batch);
        } finally {
          transfer?.release();
        }
        return;
      }
      this.context.arena.retireVarlen();
      transfer?.release();
      throw asyncError;
    }
    // Deliver outside the evaluation try/catch so a downstream data error never replays #precise.
    const delivered = this.#deliver(batch, sel, transfer);
    if (delivered === "blocked") await this.#hold.ready(this.downstream);
  }
  #check(): void {
    if (this.#aborted) throw this.#reason;
  }
  async #precise(batch: Batch): Promise<void> {
    const arena = this.context.arena;
    arena.retireVarlen();
    const borrow = arena.borrowVarlen;
    const exact = arena.exactVarlenGrowth;
    arena.borrowVarlen = true;
    arena.exactVarlenGrowth = true;
    try {
      const rows = batch.selection?.rows ?? IDENTITY;
      for (let k = 0; k < (batch.selection?.count ?? batch.length); k++) {
        this.#check();
        if (this.context.stopped?.()) return;
        const one = { ...batch, selection: { rows: rows.subarray(k, k + 1), count: 1 } };
        if (this.#sequenceAttempt !== null) this.#sequenceAttempt.value += 1;
        let selection!: Selection;
        await evalRowWithProgress(
          "filter expression",
          this.context,
          this.rowHost,
          this.progress,
          () => this.#check(),
          () => this.#predicate.select(one),
          (sel) => {
            selection = sel;
          },
        );
        if (selection.count && this.downstream.push({ ...one, selection }) === "blocked")
          await this.downstream.ready();
        if (this.#slice.due()) {
          await yieldTask();
          afterYield(this.#slice.clock);
        }
      }
    } finally {
      arena.borrowVarlen = borrow;
      arena.exactVarlenGrowth = exact;
    }
  }
  get closed(): MaybePromise<void> {
    return this.#pending?.catch(() => undefined);
  }
  ready(): Promise<void> {
    return this.#pending ?? this.#hold.ready(this.downstream);
  }
  finish(): MaybePromise<void> {
    return this.downstream.finish();
  }
  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#reason = reason;
    this.#hold.abort();
    this.downstream.abort(reason);
  }
}

export class ProjectOperator implements Operator {
  #pending: Promise<void> | null = null;
  #aborted = false;
  #reason: unknown;
  #lastLoanNeed = 0;
  #loanFloor = 0;
  readonly #step: ReturnType<typeof projectionStep>;
  readonly #slice = new Slice(YIELD_INTERVAL_MS);
  readonly #exprs: readonly Compiled[];
  readonly #columnsOnly: readonly number[] | null;
  readonly #pureColumns: readonly number[] | null;
  readonly #columns: Vector[];
  readonly types: readonly PhysicalType[];
  readonly #hold = new TransferHold();
  readonly #sequenceAttempt: { value: number } | null;
  readonly #rowByRowSequences: boolean;
  constructor(
    exprs: readonly ScalarExpr[],
    context: CompileContext,
    readonly downstream: Operator,
    readonly progress?: ExpressionProgress,
  ) {
    this.#step = progress ? projectionStep(exprs, context.params) : null;
    const seqCalls = countSequenceCalls(exprs);
    this.#sequenceAttempt = seqCalls > 0 ? (context.sequenceAttempt ?? { value: 0 }) : null;
    this.#rowByRowSequences =
      seqCalls > 1 || (hasNextvalCall(exprs) && !exprs.every(isTrivialWithSequence));
    const compileContext =
      this.#sequenceAttempt !== null && context.sequenceAttempt === undefined
        ? { ...context, sequenceAttempt: this.#sequenceAttempt }
        : context;
    this.#context = compileContext;
    this.#columnsOnly = exprs.every(
      (expr) =>
        expr.op === "column" ||
        (expr.op === "cast" && expr.jsonCanonical && expr.input.op === "column"),
    )
      ? exprs.map((expr) =>
          expr.op === "column"
            ? expr.index
            : expr.op === "cast" && expr.input.op === "column"
              ? expr.input.index
              : -1,
        )
      : null;
    this.#pureColumns = exprs.every((expr) => {
      if (expr.op !== "column") return false;
      const input = context.input[expr.index];
      return input !== undefined && samePhysicalType(expr.type, input);
    })
      ? exprs.map((expr) => (expr.op === "column" ? expr.index : -1))
      : null;
    this.#exprs = exprs.map((expr) => compileExpr(expr, compileContext));
    this.#host = progress?.host ?? rowExpressionHostOf(context.arena) ?? null;
    this.#columns = new Array<Vector>(exprs.length);
    this.types = this.#exprs.map((expr) => expr.type);
    context.ownOperator?.(this);
  }
  readonly #context: CompileContext;
  readonly #host: RowExpressionHost | null;
  /** End an ordinary borrow before an encoded subclass consumes the next step. */
  protected retireInput(): void {
    this.#check();
    this.#pending = null;
    this.#columns.length = 0;
  }
  get reclassifiesTransfers(): boolean {
    return this.#columnsOnly !== null && this.downstream.reclassifiesTransfers === true;
  }
  push(batch: Batch, transfer?: Transfer): PushResult {
    this.#check();
    this.#pending = null;
    if (transfer?.detachableBuffers && this.#columnsOnly !== null) {
      // New column-list ownership: a retaining receiver must never observe #columns reused.
      const columns = this.#columnsOnly.map((index, c) => {
        const vector = batch.columns[index];
        if (vector === undefined) throw new TypeError("Missing projected column");
        const type = this.types[c];
        return type && type.kind !== vector.type.kind ? { ...vector, type } : vector;
      });
      return this.downstream.push({ ...batch, columns }, transfer);
    }
    if (this.#pureColumns !== null) {
      const cols = this.#columns;
      const src = batch.columns;
      const map = this.#pureColumns;
      for (let c = 0; c < map.length; c++) {
        const vector = src[map[c] ?? -1];
        if (vector === undefined) throw new TypeError("Missing projected column");
        cols[c] = vector;
      }
      cols.length = map.length;
      return this.#deliver(batch, transfer);
    }
    if (this.#rowByRowSequences) {
      this.#pending = this.#precise(batch).finally(() => transfer?.release());
      return "blocked";
    }
    if (this.progress?.host) this.#context.arena.retireVarlen();
    if (this.#sequenceAttempt !== null) this.#sequenceAttempt.value += 1;
    let evalStart = 0;
    const canResumeFrom = (from: number, to: number): boolean => {
      if (this.#sequenceAttempt !== null || this.progress?.host !== undefined) return false;
      for (let k = from; k < to; k++) {
        const col = this.#columns[k];
        if (col === undefined) return false;
        if (col.form !== "constant" && (col.form !== "flat" || col.data.layout === "varlen")) {
          return false;
        }
      }
      return true;
    };
    const host = this.#host;
    try {
      if (host !== null && host.nodeCount > 0) {
        const prev = host.beginSuspendable();
        try {
          this.#evaluate(batch, 0);
        } finally {
          host.endSuspendable(prev);
        }
      } else {
        this.#evaluate(batch, 0);
      }
    } catch (error) {
      if (isRowSuspension(error) && host) {
        const suspendAt = this.#evalIndex;
        const resolve = this.#context.resolveInitPlan;
        this.#pending = this.#finishAsync(batch, transfer, async () => {
          try {
            await host.resumeAsync(error, () => this.#evaluate(batch, suspendAt));
            this.#check();
          } catch (resumeError) {
            if (
              (resumeError instanceof DeferredInitPlanError && resolve !== undefined) ||
              resumeError instanceof PendingSequenceError
            ) {
              this.#context.arena.retireVarlen();
              await retryPending(
                resumeError,
                this.#context.arena,
                resolve,
                () => this.#check(),
                () => host.continueAsync(() => this.#evaluate(batch, 0)),
              );
              return;
            }
            throw resumeError;
          }
        });
        return "blocked";
      }
      if (
        (error instanceof DeferredInitPlanError && this.#context.resolveInitPlan !== undefined) ||
        error instanceof PendingSequenceError
      ) {
        const updateStart = (err: DeferredInitPlanError | PendingSequenceError) => {
          if (err instanceof DeferredInitPlanError && canResumeFrom(evalStart, this.#evalIndex)) {
            evalStart = this.#evalIndex;
          } else {
            evalStart = 0;
            this.#context.arena.retireVarlen();
          }
        };
        updateStart(error);
        const resolve = this.#context.resolveInitPlan;
        this.#pending = this.#finishAsync(batch, transfer, () =>
          retryPending(
            error,
            this.#context.arena,
            resolve,
            () => this.#check(),
            () =>
              host && host.nodeCount > 0
                ? host.continueAsync(() => this.#evaluate(batch, evalStart))
                : this.#evaluate(batch, evalStart),
            updateStart,
          ),
        );
      } else if (
        error instanceof ExpressionMemoryError &&
        this.progress &&
        (this.#step || this.progress.host || this.progress.grow)
      ) {
        // Failed attempts delivered nothing. Release their partial payload before sizing;
        // successful ordinary batches never scan widths or consult the preflight recipe.
        this.progress.host?.consumeDenied();
        this.#context.arena.retireVarlen();
        this.#pending = this.#steps(batch).finally(() => transfer?.release());
      } else if (error instanceof ExpressionMemoryError) {
        throw new MemoryAdmissionError("projection expression", error.bytes, 0);
      } else if (dataError(error)) {
        this.#pending = this.#precise(batch).finally(() => transfer?.release());
      } else throw error;
      return "blocked";
    }
    return this.#deliver(batch, transfer);
  }
  #evalIndex = 0;
  #evaluate(batch: Batch, start = 0): void {
    for (let c = start; c < this.#exprs.length; c++) {
      this.#evalIndex = c;
      const expr = this.#exprs[c];
      if (expr !== undefined) this.#columns[c] = expr.evaluate(batch, batch.selection);
    }
  }
  #deliver(batch: Batch, transfer?: Transfer): PushResult {
    let result: PushResult;
    try {
      result = this.downstream.push({
        length: batch.length,
        columns: this.#columns,
        selection: batch.selection,
      });
    } catch (error) {
      transfer?.release();
      throw error;
    }
    return this.#hold.after(result, transfer);
  }
  async #finishAsync(
    batch: Batch,
    transfer: Transfer | undefined,
    evaluate: () => Promise<void>,
  ): Promise<void> {
    try {
      await evaluate();
    } catch (asyncError) {
      if (
        asyncError instanceof ExpressionMemoryError &&
        this.progress &&
        (this.#step || this.progress.host || this.progress.grow)
      ) {
        this.progress.host?.consumeDenied();
        this.#context.arena.retireVarlen();
        try {
          await this.#steps(batch);
        } finally {
          transfer?.release();
        }
        return;
      }
      if (asyncError instanceof ExpressionMemoryError) {
        this.#context.arena.retireVarlen();
        transfer?.release();
        throw new MemoryAdmissionError("projection expression", asyncError.bytes, 0);
      }
      if (dataError(asyncError)) {
        this.#context.arena.retireVarlen();
        try {
          await this.#precise(batch);
        } finally {
          transfer?.release();
        }
        return;
      }
      this.#context.arena.retireVarlen();
      transfer?.release();
      throw asyncError;
    }
    // Deliver outside the evaluation try/catch so a downstream data error never replays #precise.
    const delivered = this.#deliver(batch, transfer);
    if (delivered === "blocked") await this.#hold.ready(this.downstream);
  }
  async #precise(batch: Batch): Promise<void> {
    const arena = this.#context.arena;
    arena.retireVarlen();
    const borrow = arena.borrowVarlen,
      exact = arena.exactVarlenGrowth;
    arena.borrowVarlen = true;
    arena.exactVarlenGrowth = true;
    try {
      const rows = batch.selection?.rows ?? IDENTITY;
      const progress = this.progress;
      for (let k = 0; k < (batch.selection?.count ?? batch.length); k++) {
        this.#check();
        if (this.#context.stopped?.()) return;
        const one = { ...batch, selection: { rows: rows.subarray(k, k + 1), count: 1 } };
        if (this.#sequenceAttempt !== null) this.#sequenceAttempt.value += 1;
        // Row first, then target-list order. A row is offered only after every expression
        // succeeded, and its borrow expires before evaluating the next row.
        await evalRowWithProgress(
          "projection expression",
          this.#context,
          progress?.host,
          progress,
          () => this.#check(),
          () => this.#evaluate(one),
          async () => {
            if (this.#deliver(one) === "blocked") await this.#hold.ready(this.downstream);
          },
          () => {
            this.#columns.length = 0;
          },
        );
        if (this.#slice.due()) {
          await yieldTask();
          afterYield(this.#slice.clock);
        }
      }
    } finally {
      arena.borrowVarlen = borrow;
      arena.exactVarlenGrowth = exact;
    }
  }
  async #steps(batch: Batch): Promise<void> {
    const n = batch.selection?.count ?? batch.length;
    const progress = this.progress,
      step = this.#step;
    if (!progress || (!step && !progress.host && !progress.grow))
      throw new Error("Missing projection preflight");
    const arena = this.#context.arena;
    const borrow = arena.borrowVarlen,
      exact = arena.exactVarlenGrowth;
    try {
      arena.borrowVarlen = true;
      arena.exactVarlenGrowth = true;
      // The whole batch was refused. When no free memory remains, go straight to single-row steps
      // rather than halving through empty attempts; otherwise take the size that fitted before.
      let most = progress.available() === 0 ? 1 : Math.max(1, Math.floor(n / 2));
      let needHint = this.#lastLoanNeed;
      for (let start = 0; start < n;) {
        this.#check();
        if (this.#context.stopped?.()) return;
        let count = n - start;
        if (step) {
          while (count > 1 && step(batch, start, count) > progress.available())
            count = Math.max(1, Math.floor(count / 2));
        } else count = Math.min(count, most);
        const guard = progress.grow ? retryGuard("projection expression") : null;
        let need = 0;
        let part: Batch;
        let preciseDone = false;
        let loan: Loan | null = null;
        let grewInRetry = false;
        if (this.#sequenceAttempt !== null) this.#sequenceAttempt.value += 1;
        try {
          // When stepping one row at a time with insufficient free memory, pre-borrow the
          // remembered single-row need once up front instead of failing each expression in turn.
          if (count === 1 && progress.grow && needHint > 0 && progress.available() < needHint) {
            try {
              projectStepWork.loans++;
              const borrowed = await progress.grow(needHint);
              loan = borrowed ?? null;
              need = needHint;
            } catch (error) {
              if (!(error instanceof MemoryAdmissionError)) throw error;
              needHint = 0;
              this.#lastLoanNeed = 0;
              this.#loanFloor = 0;
              loan = null;
              need = 0;
            }
          }
          for (;;) {
            this.#check();
            const rows = (batch.selection?.rows ?? IDENTITY).subarray(start, start + count);
            part = { ...batch, selection: { rows, count } };
            projectStepWork.tries++;
            try {
              if (progress.host && progress.host.nodeCount > 0)
                await progress.host.evalAsync(() => this.#evaluate(part));
              else this.#evaluate(part);
              break;
            } catch (error) {
              if (
                error instanceof DeferredInitPlanError &&
                this.#context.resolveInitPlan !== undefined
              ) {
                arena.retireVarlen();
                loan?.repay();
                loan = null;
                need = 0;
                await this.#context.resolveInitPlan(error.slot);
                continue;
              }
              if (error instanceof PendingSequenceError) {
                arena.retireVarlen();
                loan?.repay();
                loan = null;
                need = 0;
                await error.wait;
                continue;
              }
              if (error instanceof ExpressionMemoryError) {
                const hostDenied = progress.host?.consumeDenied() ?? 0;
                const denied = Math.max(error.bytes, hostDenied);
                const liveVarlen = arena.retireVarlenBytes();
                loan?.repay();
                loan = null;
                if (count > 1) {
                  count = Math.max(1, Math.floor(count / 2));
                  continue;
                }
                if (progress.grow && guard) {
                  const required = Math.max(liveVarlen + error.bytes, denied);
                  need = need === 0 ? required : Math.max(required, need + Math.max(4096, denied));
                  guard.round(need);
                  projectStepWork.loans++;
                  const borrowed = await progress.grow(need);
                  loan = borrowed ?? null;
                  grewInRetry = true;
                  continue;
                }
                throw new MemoryAdmissionError("projection expression", denied, 0);
              }
              if (!dataError(error)) throw error;
              arena.retireVarlen();
              loan?.repay();
              loan = null;
              await this.#precise(part);
              preciseDone = true;
              break;
            }
          }
          if (!preciseDone) {
            if (this.#deliver(part) === "blocked") await this.#hold.ready(this.downstream);
            // Retire only expired outputs. Otherwise a small pressure arena overlaps a
            // following full batch's replacement, exceeding the normal fitting peak.
            this.#columns.length = 0;
            const usedVarlen = arena.retireVarlenBytes();
            if (count === 1 && need > 0) {
              const hasHost =
                progress.host !== undefined &&
                progress.host !== null &&
                progress.host.nodeCount > 0;
              if (grewInRetry) {
                if (needHint > 0 && need > needHint)
                  this.#loanFloor = Math.max(this.#loanFloor, need);
                needHint = need;
                this.#lastLoanNeed = need;
              } else if (!hasHost && usedVarlen > 0 && needHint > usedVarlen * 4 + 8192) {
                // Shrink back down after an outlier wide row while respecting any observed floor.
                const next = Math.max(this.#loanFloor, usedVarlen + 4096);
                if (next < needHint) {
                  needHint = next;
                  this.#lastLoanNeed = next;
                }
              }
            }
          }
        } finally {
          this.#columns.length = 0;
          arena.retireVarlen();
          loan?.repay();
          progress.releaseIdle?.();
        }
        projectStepWork.rows += count;
        start += count;
        most = count;
        if (!preciseDone && this.#slice.due()) {
          await yieldTask();
          afterYield(this.#slice.clock);
        }
      }
    } finally {
      arena.borrowVarlen = borrow;
      arena.exactVarlenGrowth = exact;
    }
  }
  #check(): void {
    if (this.#aborted) throw this.#reason;
    this.progress?.signal.throwIfAborted();
  }
  get closed(): MaybePromise<void> {
    // An ordinary projection never suspended. Do not turn synchronous execution
    // into a microtask merely by registering its optional borrow fence.
    return this.#pending?.catch(() => undefined);
  }
  ready(): Promise<void> {
    return this.#pending ?? this.#hold.ready(this.downstream);
  }
  finish(): MaybePromise<void> {
    return this.downstream.finish();
  }
  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#reason = reason;
    this.#hold.abort();
    this.downstream.abort(reason);
  }
}

/** Created only on a preselected encoded reduction path. Ordinary projects retain
 * their original instance layout and never inspect page capability or bindings.
 */
export class PageProjectOperator extends ProjectOperator {
  readonly #pageColumnsOnly: boolean;
  readonly #pageExprs: readonly ScalarExpr[];
  #pageInputMap: PageColumnMap | undefined;
  constructor(
    exprs: readonly ScalarExpr[],
    context: CompileContext,
    downstream: Operator,
    progress?: ConstructorParameters<typeof ProjectOperator>[3],
  ) {
    super(exprs, context, downstream, progress);
    this.#pageColumnsOnly = exprs.every((expr) => {
      if (expr.op !== "column") return false;
      const input = context.input[expr.index];
      return input !== undefined && samePhysicalType(expr.type, input);
    });
    this.#pageExprs = exprs;
  }
  get pageConsumer(): this | undefined {
    return this.#pageColumnsOnly && this.downstream.pageConsumer ? this : undefined;
  }
  pageColumn(index: number): number {
    const expr = this.#pageExprs[index];
    const input = expr?.op === "column" ? expr.index : undefined;
    if (input === undefined) throw new RangeError("Page projection column outside its bindings");
    return this.#pageInputMap?.pageColumn(input) ?? input;
  }
  canConsumePages(
    columns: readonly ScanPageColumn[],
    rows: Uint16Array,
    count: number,
    columnsMap?: PageColumnMap,
  ): boolean {
    if (!this.#pageColumnsOnly) return false;
    const previous = this.#pageInputMap;
    this.#pageInputMap = columnsMap;
    try {
      return this.downstream.pageConsumer?.canConsumePages(columns, rows, count, this) ?? false;
    } finally {
      this.#pageInputMap = previous;
    }
  }
  consumePages(
    columns: readonly ScanPageColumn[],
    rows: Uint16Array,
    count: number,
    columnsMap?: PageColumnMap,
  ): undefined {
    this.retireInput();
    const consumer = this.downstream.pageConsumer;
    if (!this.#pageColumnsOnly || !consumer) throw new Error("Unsupported page projection");
    // A previous ordinary batch has expired. Do not keep its borrowed payload alive while
    // subsequent stored steps use the encoded route. The next push fills every slot again.
    const previous = this.#pageInputMap;
    this.#pageInputMap = columnsMap;
    try {
      return consumer.consumePages(columns, rows, count, this);
    } finally {
      this.#pageInputMap = previous;
    }
  }
  summaryColumns(
    chunks: Parameters<NonNullable<ScanPageConsumer["summaryColumns"]>>[0],
    columnsMap?: PageColumnMap,
  ): readonly number[] | null {
    if (!this.#pageColumnsOnly) return null;
    const previous = this.#pageInputMap;
    this.#pageInputMap = columnsMap;
    try {
      return this.downstream.pageConsumer?.summaryColumns?.(chunks, this) ?? null;
    } finally {
      this.#pageInputMap = previous;
    }
  }
  canConsumeGroupSummary(
    records: Parameters<NonNullable<ScanPageConsumer["canConsumeGroupSummary"]>>[0],
    columnsMap?: PageColumnMap,
  ): boolean {
    if (!this.#pageColumnsOnly) return false;
    const previous = this.#pageInputMap;
    this.#pageInputMap = columnsMap;
    try {
      return this.downstream.pageConsumer?.canConsumeGroupSummary?.(records, this) ?? false;
    } finally {
      this.#pageInputMap = previous;
    }
  }
  consumeGroupSummary(
    records: Parameters<NonNullable<ScanPageConsumer["consumeGroupSummary"]>>[0],
    rowCount: number,
    columnsMap?: PageColumnMap,
  ): undefined {
    this.retireInput();
    const consumer = this.downstream.pageConsumer;
    if (!this.#pageColumnsOnly || !consumer?.consumeGroupSummary)
      throw new Error("Unsupported group summary projection");
    const previous = this.#pageInputMap;
    this.#pageInputMap = columnsMap;
    try {
      return consumer.consumeGroupSummary(records, rowCount, this);
    } finally {
      this.#pageInputMap = previous;
    }
  }
}
