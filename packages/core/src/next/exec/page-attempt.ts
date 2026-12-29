/**
 * The rows of a page computed from the first rows of its outer side (ir.ts `pageAttempts`): the
 * projection over the page has them computed first, and reads them here if they are the page.
 *
 * ## Memory
 * An attempt is optional. Its rows take only room nobody asked for, in the budget of the rows a
 * statement keeps (exec/cte-rows.ts), and are given back when anyone needs memory and nobody is
 * reading them. The plan runs beside its statement, which holds memory, so it never waits for any.
 * Whenever the rows are not kept, the page runs. So the plan also ends where a scan should take the
 * place of many lookups and has no memory (`ScanRefused`), unless their rows are a small part of the
 * table: a row at a time, they would take longer than the page.
 *
 * ## Errors
 * The page might never have met an error of the attempt. So an error only ends the attempt, and a
 * page that reads that far meets it itself. Cancellation is raised at once.
 */
import { MinnowError } from "../../minnow-error.js";
import type { MaybePromise } from "../access/key-index.js";
import type { Grant } from "../memory/governor.js";
import type { PageAttempt, PhysicalPlan } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import type { Batch } from "../vector/vector.js";
import type { ByteCharge } from "../vector/varlen.js";
import { wideBytes } from "./cte-rows.js";
import { ColumnStore } from "./column-store.js";
import { DeferredGrant, deferredResultAllocator } from "./deferred-grant.js";
import { nullParameter } from "./parameters.js";
import { ScanRefused } from "./errors.js";
import { drive, type Operator, type SourceItem, type Transfer } from "./pipeline.js";
import { preparationGovernor, PreparationWouldWait } from "./preparation.js";
import type { RowsBudget } from "./work-queue.js";
import { initPlanRequest, NestedInitPlanWouldWait, QueryRuntime, type Program } from "./run.js";

/** The rows no longer fit the memory they may take. */
export class RowsRefused extends Error {}

export class PageRows {
  #store: ColumnStore | null;
  /** Who reads the rows, and the plan while it still adds some. */
  #users = 1;

  readonly #charge: ByteCharge;
  #refused = false;
  #wide = 0;

  constructor(
    readonly types: readonly PhysicalType[],
    readonly grant: Grant,
    budget: RowsBudget,
  ) {
    let held = 0;
    this.#charge = {
      allocate: (bytes) => {
        if (bytes > budget.bytes || !grant.allocate(bytes)) this.#refused = true;
        else {
          budget.bytes -= bytes;
          held += bytes;
        }
        return !this.#refused;
      },
      free: (bytes) => {
        // A store that turns to wide numbers counts them even when refused.
        const own = Math.min(bytes, held);
        held -= own;
        budget.bytes += own;
        grant.free(own);
      },
    };
    this.#store = new ColumnStore(types, this.#charge, { fitWidth: true, varlenBytes: 1024 });
    grant.onReclaimRequest(() => {
      if (this.#users === 0) this.close();
    });
  }

  /** One user less. A request for memory that came meanwhile was not served: it is now. */
  #leave(): void {
    this.#users--;
    // A grant grows by nothing, unless someone waits for memory.
    if (this.#users === 0 && !this.grant.tryGrow(0)) this.close();
  }

  /** Whether the rows are there to read. */
  get kept(): boolean {
    return this.#store !== null;
  }

  /** Copies the active rows of `batch`. */
  append(batch: Batch): void {
    // A store does not charge the wide numbers of the vectors it copies.
    const wide = wideBytes(batch);
    this.#wide += wide;
    if (wide === 0 || this.#charge.allocate(wide))
      this.#store?.append(
        batch.columns,
        batch.selection?.rows ?? null,
        0,
        batch.selection?.count ?? batch.length,
      );
    if (this.#refused) throw new RowsRefused();
  }

  get rows(): number {
    return this.#store?.rows ?? 0;
  }

  /** The plan gave its last row. */
  complete(): void {
    this.#leave();
  }

  /** Every row, in the order the plan gave them. */
  read(sink: Operator, stopped: () => boolean, signal: AbortSignal): MaybePromise<void> {
    const store = this.#store;
    if (store === null) throw new TypeError("The rows of a page were given back");
    let chunk = 0,
      open = true;
    this.#users++;
    const close = () => {
      if (open) this.#leave();
      open = false;
    };
    const next = (): SourceItem | null => {
      const ends = stopped();
      // Nobody gives back rows that are read. If it happened, the rows are not all there.
      if (!ends && this.#store !== store)
        throw new TypeError("The rows of a page were given back while they were read");
      const from = chunk++ * store.chunkRows;
      if (ends || from >= store.rows) {
        close();
        return null;
      }
      return {
        batch: {
          length: Math.min(store.chunkRows, store.rows - from),
          columns: this.types.map((_, c) => store.chunk(c, chunk - 1)),
          selection: null,
        },
      };
    };
    return drive({ next, abort: close }, sink, signal);
  }

  /** Gives the rows back. */
  close(): void {
    if (this.#store !== null) {
      this.#store.close();
      this.#charge.free(this.#wide);
    }
    this.#store = null;
    this.grant.close();
  }
}

/** One of `PhysicalPlan.pageAttempts`, compiled. */
interface AttemptPlan {
  readonly slot: number;
  readonly plan: PhysicalPlan;
  readonly program: Program;
  readonly referencedSlots: readonly number[];
  readonly attempt: PageAttempt;
}

/** Runs `plan` before the page it stands for, and keeps its rows if they are that page. */
export async function runPageAttempt(
  parent: QueryRuntime,
  plan: AttemptPlan,
  budget: RowsBudget,
): Promise<void> {
  const rows = await computeRows(parent, plan, budget);
  parent.setInitPlanValue(
    plan.slot,
    { vector: nullParameter({ kind: "bool" }), bytes: 0, ...(rows === null ? {} : { rows }) },
    rows?.grant,
    () => rows?.close(),
  );
}

async function computeRows(
  parent: QueryRuntime,
  { slot, plan, program, referencedSlots, attempt }: AttemptPlan,
  budget: RowsBudget,
): Promise<PageRows | null> {
  parent.signal.throwIfAborted();
  const { governor } = parent.request;
  const label = `query#${String(parent.request.queryId)}/attempt#${String(slot)}`;
  // Its statement holds memory: it never waits for more.
  const preparation = preparationGovernor(governor, label, () => true);
  const grant =
    preparation === null ? null : governor.tryAdmit({ label, minimumBytes: 0, spillable: true });
  if (preparation === null || grant === null) return null;
  const rows = new PageRows(
    plan.columns.map(({ type }) => type),
    grant,
    budget,
  );
  const result = new DeferredGrant(`${label}/result`);
  const runtime = new QueryRuntime(
    plan,
    initPlanRequest(parent, referencedSlots),
    parent.view,
    parent.signal,
    null,
    preparation,
  );
  runtime.inheritInitPlans(parent, referencedSlots);
  runtime.runsWithin(parent, () => [grant]);
  runtime.optional = true;
  runtime.atomicResult(result, 0);
  runtime.resultGrant(result);
  runtime.resultAllocator(deferredResultAllocator(result, parent.signal));
  let kept = false;
  try {
    parent.enterInitPlan();
    try {
      await program(runtime, {
        push(batch: Batch, transfer?: Transfer) {
          try {
            parent.signal.throwIfAborted();
            rows.append(batch);
          } finally {
            transfer?.release();
          }
          return "ready";
        },
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
        suspendBudget: () => Promise.resolve(),
        resumeBudget: () => undefined,
      });
    } finally {
      parent.leaveInitPlan();
    }
    kept = isWhole(attempt, runtime, rows.rows);
  } catch (error) {
    runtime.abort(error);
    parent.signal.throwIfAborted();
    if (!endsAttempt(error)) throw error;
  } finally {
    preparation.close();
    await runtime.close();
    result.close();
    if (!kept) rows.close();
  }
  if (kept) rows.complete();
  return rows.kept ? rows : null;
}

/** Whether `rows` rows are the page that `attempt` was for (ir.ts `pageAttempts`). */
function isWhole(attempt: PageAttempt, runtime: QueryRuntime, rows: number): boolean {
  const limit = runtime.limitOf(attempt.limit),
    outerLimit = runtime.limitOf(attempt.outerLimit);
  return (
    (limit !== null && rows >= limit) ||
    outerLimit === null ||
    (runtime.profiles.get(attempt.outer)?.rowsOut ?? Infinity) < outerLimit
  );
}

/** Whether the page may run after `error`: anything but a defect of the engine. */
function endsAttempt(error: unknown): boolean {
  return (
    error instanceof RowsRefused ||
    error instanceof ScanRefused ||
    error instanceof PreparationWouldWait ||
    error instanceof NestedInitPlanWouldWait ||
    error instanceof MinnowError
  );
}
