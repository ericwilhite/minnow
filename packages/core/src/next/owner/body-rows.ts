/**
 * Computes the rows one firing of a trigger body writes without running a query for them. A body
 * fires once per row of its statement, and preparing and running even a small query costs many
 * times what its few expressions and its one index lookup do.
 *
 * Only bodies `bodyRows` accepts are computed here, and only where nothing goes wrong: a value
 * that fails, memory that is not free or too many rows give null, and the caller asks the query,
 * whose errors and waits are the ones that count.
 */
import type { TriggerBody } from "../access/trigger-def.js";
import { flatBytes } from "../exec/agg/values.js";
import { rowValueError } from "../exec/errors.js";
import type { ExecuteRequest } from "../exec/executor.js";
import { ExpressionMemoryError, type Compiled } from "../exec/kernels/vectors.js";
import { clockParameter } from "../exec/parameters.js";
import type { PhysicalPlan, ScalarExpr } from "../ir/ir.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import type { ByteCharge } from "../vector/varlen.js";
import type { Batch, FlatVector, Vector } from "../vector/vector.js";
import { isBudgetRefusal } from "../write/memory-read.js";
import { readRowColumns } from "../write/rows.js";
import { ViewIndex, type SnapshotImpl } from "../write/view.js";
import { locatorVector, RowKernels } from "./row-kernels.js";
import { bodyRows, columnsOf, type BodyRows } from "./trigger-batch-plan.js";
import { sequenceCalls } from "./sequence-order.js";

/** Tests ask the query for every body, and count what is computed without one. */
export const bodyRowsTuning = { enabled: true };
export const bodyRowsWork = { computed: 0, refused: 0 };

/** Rows one firing may find: more are worth a query. */
const FOUND_ROWS = 64;
/** What a compiled expression keeps beside its buffers. */
const NODE_BYTES = 512;
const KEY_BYTES = 1024;

export type BodyRowsRequest = Pick<
  ExecuteRequest,
  "statementTime" | "sequences" | "sequenceSession"
> & { readonly signal: AbortSignal };

interface InsertTuple {
  readonly cells: readonly Compiled[];
  /** The cells that take a sequence's next value. */
  readonly numbered: ReadonlySet<number>;
}

type Program =
  | { readonly kind: "insert"; readonly tuples: readonly InsertTuple[] }
  | {
      readonly kind: "keyed";
      readonly rows: Exclude<BodyRows, { kind: "insert" }>;
      readonly eventFilter: Compiled | null;
      readonly keys: ReadonlyArray<readonly Compiled[]>;
      readonly filter: Compiled | null;
      readonly outputs: readonly Compiled[];
      readonly reads: ReadonlySet<number>;
      readonly batch: KeyBatch;
    };

/** One body's rows; every batch it returns ends with the next call. */
export class BodyRowsProgram {
  readonly #tableId: number;
  readonly #memory: ByteCharge;
  readonly #kernels: RowKernels;
  readonly #slots: FlatVector[];
  readonly #program: Program;
  readonly #fixed: number;
  /** Bytes of the rows last read. */
  #read = 0;
  /** A sequence has given values to this firing's rows. */
  #numbered = false;
  /** A key found too many rows: the next ones may well too, and finding that out is not free. */
  #wide = false;

  /** Null where the body needs a query, or `memory` has no room. */
  static compile(
    body: TriggerBody,
    plan: PhysicalPlan,
    view: SnapshotImpl,
    memory: ByteCharge,
    request: BodyRowsRequest,
  ): BodyRowsProgram | null {
    const table = view.catalog.table(body.targetTableId);
    const rows = table === undefined ? null : bodyRows(table, body, plan);
    if (table === undefined || rows === null) return null;
    const fixed = NODE_BYTES * (8 + nodes(rows));
    if (!memory.allocate(fixed)) return null;
    const slots: FlatVector[] = [];
    if (plan.clockSlot !== null)
      slots[plan.clockSlot] = clockParameter(
        { kind: "timestamp", zoned: true },
        request.statementTime,
      );
    let kernels: RowKernels | null = null;
    try {
      kernels = new RowKernels(memory, mostRows(rows), { ...request, slots });
      const compiler = kernels;
      const types = table.columns.map(({ type }) => type);
      const compile = (expr: ScalarExpr): Compiled => compiler.compile(expr, types);
      let program: Program;
      if (rows.kind === "insert")
        program = {
          kind: "insert",
          tuples: rows.tuples.map((cells) => ({
            cells: cells.map(compile),
            numbered: new Set(cells.flatMap((cell, at) => (callsSequence(cell) ? [at] : []))),
          })),
        };
      else {
        const { eventFilter, keys, filter, outputs } = rows;
        const reads = new Set<number>();
        for (const expr of [...outputs, ...(filter === null ? [] : [filter])])
          for (const at of columnsOf(expr, new Set())) reads.add(table.columns[at]?.id ?? -1);
        program = {
          kind: "keyed",
          rows,
          eventFilter: eventFilter === null ? null : compile(eventFilter),
          keys: keys.map((key) => key.map(compile)),
          filter: filter === null ? null : compile(filter),
          outputs: outputs.map(compile),
          reads,
          batch: new KeyBatch(memory, KEY_BYTES, KEY_BYTES),
        };
      }
      return new BodyRowsProgram(table.id, memory, kernels, slots, program, fixed);
    } catch (error) {
      kernels?.close();
      memory.free(fixed);
      if (error instanceof RangeError) return null;
      throw error;
    }
  }

  private constructor(
    tableId: number,
    memory: ByteCharge,
    kernels: RowKernels,
    slots: FlatVector[],
    program: Program,
    fixed: number,
  ) {
    this.#tableId = tableId;
    this.#memory = memory;
    this.#kernels = kernels;
    this.#slots = slots;
    this.#program = program;
    this.#fixed = fixed;
  }

  /** The rows of the body's query for these OLD and NEW values, or null to ask the query. */
  async rows(values: readonly FlatVector[], view: SnapshotImpl): Promise<readonly Batch[] | null> {
    if (this.#wide) return null;
    this.release();
    for (const [slot, value] of values.entries()) this.#slots[slot] = value;
    const { signal } = this.#kernels.options;
    try {
      const batches = await (this.#program.kind === "insert"
        ? this.#values(this.#program.tuples)
        : this.#found(this.#program, view));
      if (batches === null) bodyRowsWork.refused++;
      else bodyRowsWork.computed++;
      return batches;
    } catch (error) {
      signal.throwIfAborted();
      if (
        !(rowValueError(error) && !this.#numbered) &&
        !(error instanceof ExpressionMemoryError) &&
        !isBudgetRefusal(error)
      )
        throw error;
      bodyRowsWork.refused++;
      return null;
    }
  }

  async #values(tuples: readonly InsertTuple[]): Promise<readonly Batch[]> {
    const kernels = this.#kernels;
    const one: Batch = { length: 1, selection: null, columns: [] };
    const rows: Vector[][] = tuples.map(() => []);
    // Sequences come last: only the values made of theirs can fail once one was taken, and the
    // query, asked again, would take the next.
    for (const numbers of [false, true])
      for (const [k, { cells, numbered }] of tuples.entries()) {
        kernels.nextNumbers();
        for (const [at, cell] of cells.entries())
          if (numbered.has(at) === numbers) {
            this.#numbered ||= numbers;
            (rows[k] ??= [])[at] = await kernels.numbered(cell, one, null);
          }
      }
    return rows.map((columns) => ({ length: 1, selection: null, columns }));
  }

  async #found(
    program: Extract<Program, { kind: "keyed" }>,
    view: SnapshotImpl,
  ): Promise<readonly Batch[] | null> {
    const kernels = this.#kernels;
    // An index may have been given up since the plan was made.
    const index = view.catalog
      .table(this.#tableId)
      ?.indexes.find(({ id }) => id === program.rows.index.id);
    if (index === undefined || index.invalid === true) return null;
    const one: Batch = { length: 1, selection: null, columns: [] };
    if (
      program.eventFilter !== null &&
      (await kernels.matching(program.eventFilter, one, null)).count === 0
    )
      return [];
    const table = view.internalTable(this.#tableId);
    const lookup = new ViewIndex(index, table);
    const found = new Set<number>();
    const out = {
      probes: new Int32Array(FOUND_ROWS),
      locators: new Float64Array(FOUND_ROWS),
      count: 0,
    };
    for (const key of program.keys) {
      const columns = [];
      for (const part of key)
        columns.push({
          vector: await kernels.evaluate(part, one, null),
          direction: "asc" as const,
          nulls: "last" as const,
        });
      if (encodeKeyBatch("equality", columns, one, program.batch, 0).encoded === 0) return null;
      const probe = await lookup.probe(program.batch, out);
      for (const locator of out.locators.subarray(0, out.count)) found.add(locator);
      if (!probe.done || found.size > kernels.capacity) {
        this.#wide = true;
        return null;
      }
    }
    if (found.size === 0) return [];
    const locators = [...found].sort((a, b) => a - b);
    let input: Batch = { length: locators.length, selection: null, columns: [] };
    if (program.reads.size > 0) {
      const ids = locators.map((locator) => table.rowId(locator));
      const columns = await readRowColumns(table, ids, program.reads);
      const bytes = columns.reduce(
        (sum, column) => sum + (column.form === "flat" ? flatBytes(column) : 0),
        0,
      );
      if (!this.#memory.allocate(bytes)) return null;
      this.#read = bytes;
      input = { ...input, columns };
    }
    const selection =
      program.filter === null ? null : await kernels.matching(program.filter, input, null);
    if (selection?.count === 0) return [];
    const columns: Vector[] = [locatorVector(this.#tableId, locators)];
    for (const output of program.outputs)
      columns.push(await kernels.evaluate(output, input, selection));
    return [{ length: locators.length, selection, columns }];
  }

  /** The rows last returned have been written. */
  release(): void {
    this.#kernels.retire();
    this.#memory.free(this.#read);
    this.#read = 0;
    this.#numbered = false;
  }

  close(): void {
    this.release();
    if (this.#program.kind === "keyed") this.#program.batch.close();
    this.#kernels.close();
    this.#memory.free(this.#fixed);
  }
}

function callsSequence(expr: ScalarExpr): boolean {
  return sequenceCalls(expr).length > 0;
}

function mostRows(rows: BodyRows): number {
  if (rows.kind === "insert") return 1;
  return rows.index.unique ? Math.min(FOUND_ROWS, rows.keys.length) : FOUND_ROWS;
}

/** Objects in what `bodyRows` made of a plan. */
function nodes(value: unknown): number {
  if (value === null || typeof value !== "object" || ArrayBuffer.isView(value)) return 0;
  let count = 1;
  for (const child of Object.values(value)) count += nodes(child);
  return count;
}
