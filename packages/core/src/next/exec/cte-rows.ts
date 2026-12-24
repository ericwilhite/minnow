/**
 * The rows of a CTE that several operators of one statement read (ir.ts `ctePlans`): the first of
 * them to run has the CTE computed, to its end, and all read the rows kept here, each at its own
 * pace. A reader may start while another is between two batches.
 *
 * A CTE that calls a volatile function gives other rows each time it runs, so here, unlike in
 * exec/shared-rows.ts, keeping the rows is no option: they are computed once or the statement
 * fails.
 *
 * ## Memory
 * Rows stay in memory up to a sixteenth of the cap, and while there is room; the rest goes to
 * scratch pages (exec/work-queue.ts). A reader of those takes a page at a time into buffers of
 * its own. Where even that finds no room, the statement fails with 53200.
 */
import type { MaybePromise } from "../access/key-index.js";
import type { Grant } from "../memory/governor.js";
import type { PhysicalType } from "../types.js";
import type { Batch } from "../vector/vector.js";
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
import { wideBytes } from "./shared-rows.js";
import { WorkQueue, workLayout } from "./work-queue.js";

export class CteRows {
  readonly #queue: WorkQueue;
  readonly #readers = new Set<Promise<void>>();
  readonly #limitBytes: number;
  #wide = 0;
  #closed = false;
  /** Whether a row was kept. */
  started = false;

  constructor(
    readonly types: readonly PhysicalType[],
    readonly grant: Grant,
    runtime: QueryRuntime,
  ) {
    const { request, signal } = runtime;
    this.#limitBytes = Math.floor(request.governor.capBytes / 16);
    this.#queue = new WorkQueue(types, 0, {
      grant,
      spill: request.spill,
      queryId: request.queryId,
      signal,
      limitBytes: this.#limitBytes,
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
    const fits = wide === 0 || (this.#wide + wide <= this.#limitBytes && this.grant.allocate(wide));
    if (fits) this.#wide += wide;
    return this.#queue.append(batch, fits);
  }

  /** The CTE gave its last row: what only its writer needed goes back. */
  async complete(): Promise<void> {
    await this.#queue.seal();
    const idle = this.grant.held - this.grant.allocated - this.grant.loaned;
    if (idle > 0) this.grant.release(idle);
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
      this.grant.free(this.#wide);
      this.grant.close();
    }
  }
}

/** Computes the rows of `cte` for every operator of `parent` that reads them. */
export async function runCtePlan(parent: QueryRuntime, cte: InnerPlan): Promise<void> {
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
