/**
 * The rows of a CTE that several operators of one statement read (ir.ts `ctePlans`; a repeated
 * subquery is such a CTE too): the first of them to run has the CTE computed, to its end, and all
 * read the rows kept here, each at its own pace. A reader may start while another is between two
 * batches.
 *
 * Its readers have no other way to the rows, and a CTE that calls a volatile function would give
 * other rows if it ran again. So the rows are computed once and kept, or the statement fails.
 *
 * ## Memory
 * Rows stay in memory while there is room, and up to a sixteenth of the cap for all that a statement
 * keeps; the rest goes to scratch pages (exec/work-queue.ts). A reader of those takes a page at a time into buffers of
 * its own. Where even that finds no room, the statement fails with 53200.
 */
import type { MaybePromise } from "../access/key-index.js";
import { bigintBytes } from "../memory-values.js";
import type { Grant } from "../memory/governor.js";
import type { PhysicalType } from "../types.js";
import type { Batch } from "../vector/vector.js";
import { releaseIdle } from "./admission.js";
import { DeferredGrant } from "./deferred-grant.js";
import { nullParameter } from "./parameters.js";
import { drive, isPromise, type Operator, type SourceItem, type Transfer } from "./pipeline.js";
import {
  admitInner,
  memoryExceeded,
  runInnerPlan,
  type InnerPlan,
  type QueryRuntime,
} from "./run.js";
import { WorkQueue, workLayout, type RowsBudget } from "./work-queue.js";

/** What all the rows that one statement keeps may take. */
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

export class CteRows {
  readonly #queue: WorkQueue;
  readonly #readers = new Set<Promise<void>>();
  #wide = 0;
  #closed = false;
  /** Whether a row was kept. */
  started = false;

  constructor(
    readonly types: readonly PhysicalType[],
    readonly grant: Grant,
    runtime: QueryRuntime,
    readonly budget: RowsBudget,
  ) {
    const { request, signal } = runtime;
    this.#queue = new WorkQueue(types, 0, {
      grant,
      spill: request.spill,
      queryId: request.queryId,
      signal,
      budget,
      check: () => {
        signal.throwIfAborted();
        if (this.#closed) throw new TypeError("The rows of a CTE were given back");
      },
      pace: () => null,
    });
  }

  get spilledBytes(): number {
    return this.#queue.spilledBytes;
  }

  /** Copies the active rows of `batch`. */
  append(batch: Batch): MaybePromise<void> {
    this.started = true;
    // A store does not charge the wide numbers of the vectors it copies.
    const wide = this.#queue.spilled ? 0 : wideBytes(batch);
    const fits = wide === 0 || (wide <= this.budget.bytes && this.grant.allocate(wide));
    if (fits) {
      this.#wide += wide;
      this.budget.bytes -= wide;
    }
    return this.#queue.append(batch, fits);
  }

  /** The CTE gave its last row: what only its writer needed goes back. */
  async complete(): Promise<void> {
    await this.#queue.seal();
    releaseIdle(this.grant);
  }

  /** Every row, in the order the CTE gave them. */
  read(sink: Operator, stopped: () => boolean, signal: AbortSignal): MaybePromise<void> {
    const reader = this.#queue.reader(async (bytes) => {
      if (this.grant.tryGrow(bytes)) return;
      if ((await this.grant.reclaimRoom?.(bytes, signal, true)) !== true)
        throw memoryExceeded("The rows of a CTE could not be read");
    });
    let reading: MaybePromise<Batch | null> = null,
      open = true;
    const close = () => {
      if (!open) return;
      open = false;
      if (!isPromise(reading)) {
        reader.close();
        return;
      }
      // The page being read is given back first.
      const closing: Promise<void> = reading.then(
        () => reader.close(),
        () => reader.close(),
      );
      this.#readers.add(closing);
      void closing.finally(() => this.#readers.delete(closing));
    };
    const item = (batch: Batch | null): SourceItem | null => {
      reading = null;
      if (batch !== null) return { batch };
      close();
      return null;
    };
    const next = (): MaybePromise<SourceItem | null> => {
      if (stopped()) return item(null);
      reading = reader.next();
      return isPromise(reading) ? reading.then(item) : item(reading);
    };
    return drive({ next, abort: close }, sink, signal);
  }

  /** Gives the rows back. */
  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    try {
      await Promise.all(this.#readers);
      await this.#queue.close();
    } finally {
      this.budget.bytes += this.#wide;
      this.grant.free(this.#wide);
      this.grant.close();
    }
  }
}

/** Computes the rows of `cte` for every operator of `parent` that reads them. */
export async function runCtePlan(
  parent: QueryRuntime,
  cte: InnerPlan,
  budget: RowsBudget,
): Promise<void> {
  parent.signal.throwIfAborted();
  const label = `query#${String(parent.request.queryId)}/cte#${String(cte.slot)}`,
    types = cte.plan.columns.map(({ type }) => type),
    minimumBytes = workLayout(types).minimum;
  let result = new DeferredGrant(`${label}/result`);
  const open = async () =>
    new CteRows(
      types,
      await admitInner(parent, cte.slot, { label, minimumBytes, spillable: true }),
      parent,
      budget,
    );
  let rows = await open(),
    pending: Promise<void> = Promise.resolve(),
    kept = false;
  try {
    await runInnerPlan(parent, cte, label, {
      sink: {
        push(batch: Batch, transfer?: Transfer) {
          let appended: MaybePromise<void>;
          try {
            parent.signal.throwIfAborted();
            appended =
              (batch.selection?.count ?? batch.length) === 0 ? undefined : rows.append(batch);
          } catch (error) {
            transfer?.release();
            throw error;
          }
          if (!isPromise(appended)) {
            transfer?.release();
            return "ready";
          }
          pending = appended.finally(() => transfer?.release());
          return "blocked";
        },
        ready: () => pending,
        finish: () => undefined,
        abort: () => undefined,
        suspendBudget: () => pending,
        resumeBudget: () => undefined,
      },
      result: () => result,
      grants: () => [result, rows.grant],
      started: () => rows.started,
      settled: () => pending,
      async discard() {
        result.close();
        await rows.close();
      },
      async open() {
        pending = Promise.resolve();
        result = new DeferredGrant(`${label}/result`);
        rows = await open();
      },
    });
    await rows.complete();
    kept = true;
  } finally {
    result.close();
    if (!kept) await rows.close();
  }
  parent.setInitPlanValue(
    cte.slot,
    { vector: nullParameter({ kind: "bool" }), bytes: 0, cte: rows },
    rows.grant,
    () => rows.close(),
  );
}
