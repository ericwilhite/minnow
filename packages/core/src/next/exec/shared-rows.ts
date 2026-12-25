/**
 * The rows of a plan that several operators of one statement need (ir.ts `sharedPlans`): the
 * first of them to run has the plan computed once, and all read the rows kept here, each at its
 * own pace. A reader may start while another is between two batches.
 *
 * ## Memory
 * Keeping rows is optional. They take only room nobody asked for, up to a sixteenth of the cap for
 * all those of a statement, and are given back when anyone needs memory and no operator is reading
 * them. The plan runs beside its statement, which holds memory, so it never waits for any. It does
 * not run when its rows are known not to fit (`leastBytes`). Whenever the rows are not kept, each
 * operator runs its own copy of the plan.
 *
 * ## Errors
 * An operator that stops early might never have met an error of the plan. So an error only ends
 * the sharing, and an operator that reads that far meets it in its own copy. Cancellation is
 * raised at once.
 */
import { MinnowError } from "../../minnow-error.js";
import { bigintBytes } from "../memory-values.js";
import type { MaybePromise } from "../access/key-index.js";
import type { Grant } from "../memory/governor.js";
import type { PageAttempt, PhysicalPlan } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import type { Batch } from "../vector/vector.js";
import type { ByteCharge } from "../vector/varlen.js";
import { ColumnStore } from "./column-store.js";
import { DeferredGrant, deferredResultAllocator } from "./deferred-grant.js";
import { nullParameter } from "./parameters.js";
import { drive, type Operator, type SourceItem, type Transfer } from "./pipeline.js";
import { preparationGovernor, PreparationWouldWait } from "./preparation.js";
import { initPlanRequest, NestedInitPlanWouldWait, QueryRuntime, type Program } from "./run.js";

/** The rows no longer fit the memory they may take. */
export class RowsRefused extends Error {}

/** What the shared rows of one statement may still take. */
export interface RowsBudget {
  bytes: number;
}
export const rowsBudget = (capBytes: number): RowsBudget => ({ bytes: Math.floor(capBytes / 16) });

/** Bytes of the numbers past 38 digits, or kept as those are, in the rows a batch gives. */
export function wideBytes({ columns, selection, length }: Batch): number {
  let bytes = 0;
  for (const vector of columns) {
    const { data } =
      vector.form === "flat"
        ? vector
        : vector.form === "constant"
          ? vector.value
          : vector.dictionary;
    if (data.layout !== "decimal" || data.coefficients.repr !== "wide") continue;
    const { values } = data.coefficients;
    for (let k = 0, n = selection?.count ?? length; k < n; k++) {
      const row = selection === null ? k : (selection.rows[k] ?? 0);
      const at =
        vector.form === "flat" ? row : vector.form === "constant" ? 0 : (vector.codes[row] ?? 0);
      bytes += bigintBytes(values[at] ?? 0n);
    }
  }
  return bytes;
}

export class SharedRows {
  #store: ColumnStore | null;
  /** Operators reading the rows, and the plan while it still adds some. */
  #users = 1;

  readonly #charge: ByteCharge;
  #refused = false;
  #wide = 0;

  constructor(
    types: readonly PhysicalType[],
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

  /** `columns` of every row, in the order the plan gave them. */
  read(
    columns: readonly number[],
    sink: Operator,
    stopped: () => boolean,
    signal: AbortSignal,
  ): MaybePromise<void> {
    const store = this.#store;
    if (store === null) throw new TypeError("Shared rows were given back");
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
        throw new TypeError("Shared rows were given back while they were read");
      const from = chunk++ * store.chunkRows;
      if (ends || from >= store.rows) {
        close();
        return null;
      }
      return {
        batch: {
          length: Math.min(store.chunkRows, store.rows - from),
          columns: columns.map((c) => store.chunk(c, chunk - 1)),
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

/** One of `PhysicalPlan.sharedPlans`, compiled. */
interface SharedPlan {
  readonly slot: number;
  readonly plan: PhysicalPlan;
  readonly program: Program;
  readonly referencedSlots: readonly number[];
  readonly leastBytes: number;
  readonly attempt: PageAttempt | null;
}

/** Runs `shared` for every operator of `parent` that shares it, and keeps its rows if it can. */
export async function runSharedPlan(
  parent: QueryRuntime,
  shared: SharedPlan,
  budget: RowsBudget,
): Promise<void> {
  const { slot } = shared;
  const rows = await computeRows(parent, shared, budget);
  parent.setInitPlanValue(
    slot,
    { vector: nullParameter({ kind: "bool" }), bytes: 0, ...(rows === null ? {} : { rows }) },
    rows?.grant,
    () => rows?.close(),
  );
}

async function computeRows(
  parent: QueryRuntime,
  { slot, plan, program, referencedSlots, leastBytes, attempt }: SharedPlan,
  budget: RowsBudget,
): Promise<SharedRows | null> {
  parent.signal.throwIfAborted();
  if (leastBytes > budget.bytes) return null;
  const { governor } = parent.request;
  const label = `query#${String(parent.request.queryId)}/shared#${String(slot)}`;
  // Its statement holds memory: it never waits for more.
  const preparation = preparationGovernor(governor, label, () => true);
  const grant =
    preparation === null ? null : governor.tryAdmit({ label, minimumBytes: 0, spillable: true });
  if (preparation === null || grant === null) return null;
  const rows = new SharedRows(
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
    kept = attempt === null || isWhole(attempt, runtime, rows.rows);
  } catch (error) {
    runtime.abort(error);
    parent.signal.throwIfAborted();
    if (!endsSharing(error)) throw error;
  } finally {
    preparation.close();
    await runtime.close();
    result.close();
    if (!kept) rows.close();
  }
  if (kept) rows.complete();
  return rows.kept ? rows : null;
}

/** Whether `rows` rows are the page that `attempt` was for (ir.ts `sharedPlans`). */
function isWhole(attempt: PageAttempt, runtime: QueryRuntime, rows: number): boolean {
  const limit = runtime.limitOf(attempt.limit),
    outerLimit = runtime.limitOf(attempt.outerLimit);
  return (
    (limit !== null && rows >= limit) ||
    outerLimit === null ||
    (runtime.profiles.get(attempt.outer)?.rowsOut ?? Infinity) < outerLimit
  );
}

/** Whether the operators may go on alone after `error`: anything but a defect of the engine. */
function endsSharing(error: unknown): boolean {
  return (
    error instanceof RowsRefused ||
    error instanceof PreparationWouldWait ||
    error instanceof NestedInitPlanWouldWait ||
    error instanceof MinnowError
  );
}
