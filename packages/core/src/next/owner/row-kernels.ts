/** Expressions compiled once and evaluated for many batches of rows, outside a query. */
import type { SequenceAccess } from "../access/write-path.js";
import type { SequenceSession } from "../exec/executor.js";
import { compileExpr, PendingSequenceError } from "../exec/kernels/compile.js";
import {
  flatOf,
  isValidSlot,
  OutputArena,
  slotIndex,
  type Compiled,
} from "../exec/kernels/vectors.js";
import { RowExpressionHost } from "../exec/row-expr-host.js";
import type { ScalarExpr } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import type { Batch, FlatVector, Selection, Vector } from "../vector/vector.js";

export interface RowKernelOptions {
  /** Parameter values; the caller may replace them between two evaluations. */
  readonly slots: FlatVector[];
  /** What `nextval` and `currval` work on. */
  readonly sequences: SequenceAccess | null;
  readonly sequenceSession: SequenceSession | null;
  readonly signal: AbortSignal;
}

export class RowKernels {
  readonly #arena: OutputArena;
  readonly #host: RowExpressionHost;
  /** Raised for each batch of rows a sequence numbers: asked again with the same value, a kernel
   * answers what it answered. */
  readonly #attempt = { value: 0 };

  /** For batches of at most `capacity` rows, with output buffers charged to `memory`. */
  constructor(
    memory: ByteCharge,
    readonly capacity: number,
    readonly options: RowKernelOptions,
  ) {
    this.#arena = new OutputArena(memory, capacity);
    try {
      this.#host = new RowExpressionHost(this.#arena, { signal: options.signal });
    } catch (error) {
      this.#arena.close();
      throw error;
    }
  }

  compile(expr: ScalarExpr, input: readonly PhysicalType[]): Compiled {
    return compileExpr(expr, {
      arena: this.#arena,
      params: this.options,
      input,
      sequences: this.options.sequences,
      sequenceSession: this.options.sequenceSession,
      sequenceAttempt: this.#attempt,
    });
  }

  /** Synchronous unless an expression needs the cooperative host (JSON, concatenation). */
  evaluate(kernel: Compiled, batch: Batch, rows: Selection | null): Vector | Promise<Vector> {
    return this.#host.nodeCount === 0
      ? kernel.evaluate(batch, rows)
      : this.#host.evalAsync(() => kernel.evaluate(batch, rows));
  }

  /** The next `numbered` calls are for rows no sequence has numbered yet. */
  nextNumbers(): void {
    this.#attempt.value++;
  }

  /** `evaluate`, waiting where a sequence must first store that its values are taken. */
  async numbered(kernel: Compiled, batch: Batch, rows: Selection | null): Promise<Vector> {
    for (;;) {
      this.options.signal.throwIfAborted();
      try {
        return await this.evaluate(kernel, batch, rows);
      } catch (error) {
        if (!(error instanceof PendingSequenceError)) throw error;
        await error.wait;
      }
    }
  }

  /** The rows of `batch` (within `rows`) where `kernel` is true. */
  async matching(kernel: Compiled, batch: Batch, rows: Selection | null): Promise<Selection> {
    return trueRows(await this.evaluate(kernel, batch, rows), batch.length, rows);
  }

  /** Values of variable size that earlier evaluations returned end here. */
  retire(): void {
    this.#arena.retireVarlen();
  }

  close(): void {
    this.#arena.close();
  }
}

export function trueRows(vector: Vector, length: number, rows: Selection | null): Selection {
  const { data } = flatOf(vector);
  if (data.layout !== "bool") throw new TypeError("A condition is not BOOLEAN");
  const kept = new Uint16Array(rows?.count ?? length);
  let count = 0;
  for (let k = 0; k < kept.length; k++) {
    const row = rows === null ? k : (rows.rows[k] ?? 0);
    if (isValidSlot(vector, row) && data.values[slotIndex(vector, row)] === 1) kept[count++] = row;
  }
  return { rows: kept, count };
}

export function locatorVector(tableId: number, locators: readonly number[]): FlatVector {
  return {
    form: "flat",
    type: { kind: "locator", tableId },
    length: locators.length,
    validity: null,
    data: { layout: "f64", values: Float64Array.from(locators) },
  };
}
