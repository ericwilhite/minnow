/** `row_number() OVER ()`: each row's position in arrival order, as a last column, in a stream. */
import type { MaybePromise } from "../access/key-index.js";
import type { Rel } from "../ir/ir.js";
import { BATCH_ROWS, type Batch, type FlatVector } from "../vector/vector.js";
import type { OutputArena } from "./kernels/vectors.js";
import type { Operator, PushResult, Transfer } from "./pipeline.js";

/** Whether `rel` only numbers its input: it needs neither a partition nor an order. */
export function numbersRows(rel: Extract<Rel, { op: "window" }>): boolean {
  return (
    rel.partitionBy.length === 0 &&
    rel.orderBy.length === 0 &&
    rel.functions.length === 1 &&
    rel.functions[0]?.fn === "row_number" &&
    rel.functions[0].args.length === 0
  );
}

/** The next position; one per execution and window, so a producer phase goes on counting. */
export interface RowCounter {
  next: number;
}

export class RowOrdinalOperator implements Operator {
  readonly #vector: FlatVector;
  readonly #values: Float64Array;
  readonly #counter: RowCounter;
  readonly #downstream: Operator;
  #held: Transfer | null = null;
  constructor(arena: OutputArena, counter: RowCounter, downstream: Operator) {
    this.#counter = counter;
    const { vector } = arena.flat({ kind: "int64" });
    if (vector.data.layout !== "int64" || vector.data.values.repr !== "safe")
      throw new TypeError("Row ordinals are safe integers");
    this.#vector = vector;
    this.#values = vector.data.values.values;
    this.#downstream = downstream;
  }
  push(batch: Batch, transfer?: Transfer): PushResult {
    const { selection, length } = batch;
    if (length > BATCH_ROWS) throw new RangeError("Batch is longer than an operator's batch");
    const count = selection === null ? length : selection.count;
    for (let k = 0; k < count; k += 1)
      this.#values[selection === null ? k : (selection.rows[k] ?? 0)] = this.#counter.next++;
    this.#vector.length = length;
    try {
      // The added column is this operator's own: the batch is borrowed, not handed over.
      const result = this.#downstream.push({
        length,
        selection,
        columns: [...batch.columns, this.#vector],
      });
      if (result === "blocked") this.#held = transfer ?? null;
      else transfer?.release();
      return result;
    } catch (error) {
      transfer?.release();
      throw error;
    }
  }
  async ready(): Promise<void> {
    try {
      await this.#downstream.ready();
    } finally {
      this.#release();
    }
  }
  finish(): MaybePromise<void> {
    return this.#downstream.finish();
  }
  abort(reason: unknown): void {
    this.#release();
    this.#downstream.abort(reason);
  }
  #release(): void {
    const held = this.#held;
    this.#held = null;
    held?.release();
  }
}
