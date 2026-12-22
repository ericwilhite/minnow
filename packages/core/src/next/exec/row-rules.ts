/** Execution-owned row-rule kernels. Cached programs never retain mutable buffers or grants. */
import type { TableDef } from "../access/catalog.js";
import type { ScalarExpr } from "../ir/ir.js";
import type { Vector } from "../vector/vector.js";
import type { TableRules } from "../access/modify.js";
import {
  CheckViolationError,
  ClosedSetViolationError,
  NotNullViolationError,
} from "../access/modify.js";
import { varlenMatchesString } from "../vector/varlen.js";
import { expressionDataError } from "./expression-errors.js";
import type { ByteCharge } from "../vector/varlen.js";
import { BATCH_ROWS, type Batch, type Selection } from "../vector/vector.js";
import { ColumnStore } from "./column-store.js";
import { compileExpr } from "./kernels/compile.js";
import { RowExpressionHost } from "./row-expr-host.js";
import {
  OutputArena,
  ExpressionMemoryError,
  isValidSlot,
  flatOf,
  slotIndex,
} from "./kernels/vectors.js";
import { tableRuleProgram, ruleRetentionBytes, type RuleProgram } from "./rule-program.js";

export interface BoundTableRules extends TableRules {
  /** True when any compiled CHECK or GENERATED expression requires `RowExpressionHost`. */
  readonly hasVariableExpressions?: boolean;
  /** Cooperative async path used by StatementRules.prepare for R23 slicing on variable expressions. */
  prepareAsync?(batch: Batch, generated: boolean, changed: readonly number[]): Promise<void>;
  /** Caller fences all output borrows first; keep kernels/program alive for later FK actions. */
  retireGenerated(): void;
  close(): void;
}
export interface RowRuleContext extends RowRuleOptions {
  readonly charge: ByteCharge;
}
export interface RowRuleOptions {
  readonly capacity?: number;
  readonly signal?: AbortSignal;
  readonly grow?: (bytes: number) => boolean;
}
function capacityOf(options: RowRuleOptions): number {
  const n = options.capacity ?? BATCH_ROWS;
  if (!Number.isInteger(n) || n < 1 || n > BATCH_ROWS || (n & (n - 1)) !== 0)
    throw new RangeError("Row-rule capacity must be a power of two up to BATCH_ROWS");
  return n;
}
/** The same bounded affine compiler probes used by the relational compiler; no query rows run.
 * Data-dependent varlen/coefficient growth is separate and charged at evaluation time. */
export function tableRuleMinimumBytes(rules: TableRules, capacity = BATCH_ROWS): number {
  const program = tableRuleProgram(rules);
  return program ? programMinimumBytes(program, capacity) : 0;
}
/** Column restrictions use the same complete-row evaluator even without expression IR.
 * Preserve the cached NO_RULES fast path unless a caller explicitly requests this binding. */
function columnProgram(table: TableDef): RuleProgram {
  if (table.checks.length || table.columns.some((column) => column.generatedSql !== null))
    throw new TypeError("Column-only rules cannot replace lowered CHECK/generated rules");
  return { table, checks: [], generated: [] };
}
export function columnRuleMinimumBytes(table: TableDef, capacity = BATCH_ROWS): number {
  return programMinimumBytes(columnProgram(table), capacity);
}
export function bindColumnRules(
  table: TableDef,
  charge: ByteCharge,
  options: RowRuleOptions = {},
): BoundTableRules {
  return new Evaluator(columnProgram(table), charge, options);
}
function programMinimumBytes(program: RuleProgram, capacity: number): number {
  capacityOf({ capacity });
  const probe = (rows: number) => {
    let used = 0,
      peak = 0;
    const charge: ByteCharge = {
      allocate: (n) => {
        used += n;
        peak = Math.max(peak, used);
        return true;
      },
      free: (n) => {
        used -= n;
      },
    };
    const bound = new Evaluator(program, charge, { capacity: rows });
    try {
      return peak;
    } finally {
      bound.close();
    }
  };
  const output = outputMinimum(program, capacity);
  if (capacity <= 32) return probe(capacity) + output;
  const first = probe(32),
    second = probe(64);
  return Math.ceil(first + ((second - first) * (capacity - 32)) / 32) + output;
}
function outputMinimum(program: RuleProgram, capacity: number): number {
  let total = 0,
    largest = 0;
  for (const g of program.generated) {
    const store = new ColumnStore(
      [g.expr.type],
      { allocate: () => false, free: () => undefined },
      { chunkRows: capacity },
    );
    const bytes = store.fixedBytes(capacity);
    store.close();
    total += bytes;
    largest = Math.max(largest, bytes);
  }
  return total + largest;
}
/** Bind only AFTER admission, one instance per table/statement. Close after writer/FK borrows. */
export function bindTableRules(
  rules: TableRules,
  charge: ByteCharge,
  options: RowRuleOptions = {},
): BoundTableRules {
  const program = tableRuleProgram(rules);
  return program
    ? new Evaluator(program, charge, options)
    : {
        check: rules.check.bind(rules),
        generate: rules.generate.bind(rules),
        retireGenerated() {
          return undefined;
        },
        close() {
          return undefined;
        },
      };
}
/** These nodes cannot raise a SQL expression error on valid physical inputs. */
function total(expr: ScalarExpr): boolean {
  switch (expr.op) {
    case "column":
    case "literal":
      return true;
    case "compare":
    case "distinctFrom":
      return total(expr.left) && total(expr.right);
    case "not":
    case "isNull":
      return total(expr.arg);
    case "and":
    case "or":
      return expr.args.every(total);
    default:
      return false;
  }
}
class Evaluator implements BoundTableRules {
  readonly #arena: OutputArena;
  readonly #host: RowExpressionHost;
  readonly #one: Selection;
  readonly #prefix: Selection;
  readonly #checks;
  readonly #generated;
  #closed = false;
  constructor(
    readonly program: RuleProgram,
    readonly charge: ByteCharge,
    readonly options: RowRuleOptions,
  ) {
    const capacity = capacityOf(options);
    const arena = (this.#arena = new OutputArena(charge, capacity));

    try {
      this.#host = new RowExpressionHost(arena, {
        signal: options.signal,
        grow: options.grow,
      });
      arena.take(
        ruleRetentionBytes(program) +
          256 +
          2 +
          program.table.columns.length * 32 +
          program.checks.length * 64 +
          program.generated.length * 64,
      );
      this.#one = { rows: new Uint16Array(1), count: 1 };
      arena.take(2 * capacity);
      this.#prefix = { rows: new Uint16Array(capacity), count: 0 };
      const context = {
        arena,
        params: { slots: [] },
        input: program.table.columns.map((c) => c.type),
      };
      this.#checks = program.checks.map((c) => ({
        ...c,
        kernel: compileExpr(c.condition, context),
        total: total(c.condition),
        value: null as Vector | null,
      }));
      this.#generated = program.generated.map((g) => ({
        ...g,
        kernel: compileExpr(g.expr, context),
        store: null as ColumnStore | null,
      }));
    } catch (e) {
      arena.close();
      throw e;
    }
  }

  get hasVariableExpressions(): boolean {
    return this.#host.nodeCount > 0;
  }
  #validate(batch: Batch): void {
    if (this.#closed) throw new TypeError("Row-rule binding is closed");
    this.options.signal?.throwIfAborted();
    if (
      !Number.isInteger(batch.length) ||
      batch.length < 0 ||
      batch.length > this.#arena.capacity ||
      batch.columns.length !== this.program.table.columns.length
    )
      throw new RangeError("Row-rule batch does not match its admitted shape");
  }
  #changed(changed: readonly number[] | null): ReadonlySet<number> | null {
    if (changed === null) return null;
    const ids = new Set(changed);
    for (const g of this.#generated)
      if (g.reads.size === 0 || changed.some((id) => g.reads.has(id))) ids.add(g.columnId);
    return ids;
  }
  check(batch: Batch, changed: readonly number[] | null): ReturnType<TableRules["check"]> {
    this.#validate(batch);
    const ids = this.#changed(changed);
    const checks = this.#checks.filter((c) => {
      if (c.reads.size === 0 || ids === null) return true;
      for (const id of c.reads) if (ids.has(id)) return true;
      return false;
    });
    // Common comparisons run once per batch. Potentially throwing expressions run only
    // when their row/constraint is reached, preserving PostgreSQL's first-error order.
    try {
      for (const c of checks) if (c.total) c.value = c.kernel.evaluate(batch, batch.selection);
      const count = batch.selection?.count ?? batch.length;
      for (let k = 0; k < count; k++) {
        this.options.signal?.throwIfAborted();
        const row = batch.selection?.rows[k] ?? k;
        this.#one.rows[0] = row;
        for (const c of checks) {
          const result = c.value ?? c.kernel.evaluate(batch, this.#one);
          if (!isValidSlot(result, row)) continue;
          const data = flatOf(result).data;
          if (data.layout !== "bool") throw new TypeError("CHECK kernel did not produce BOOLEAN");
          if (data.values[slotIndex(result, row)] === 0) return { row, checkId: c.def.id };
        }
        if (this.#host.nodeCount > 0) this.#arena.retireVarlen();
      }
      return null;
    } finally {
      for (const c of checks) c.value = null;
      this.#arena.retireVarlen();
    }
  }
  #checkViolation(failure: {
    readonly row: number;
    readonly checkId: number;
  }): CheckViolationError {
    const checkDef = this.program.table.checks.find((c) => c.id === failure.checkId);
    return new CheckViolationError(this.program.table.id, failure.checkId, failure.row, {
      tableName: this.program.table.name,
      ...(checkDef === undefined ? {} : { constraintName: checkDef.name }),
    });
  }
  validate(batch: Batch, changed: readonly number[] | null): void {
    this.#validate(batch);
    const prefix = this.#prefix;
    prefix.count = 0;
    let columnFailure: NotNullViolationError | ClosedSetViolationError | null = null;
    for (let k = 0; k < (batch.selection?.count ?? batch.length); k++) {
      const row = batch.selection?.rows[k] ?? k;
      columnFailure = this.#columnFailure(batch, row);
      if (columnFailure) break;
      prefix.rows[prefix.count++] = row;
    }
    const failure = this.check(columnFailure ? { ...batch, selection: prefix } : batch, changed);
    if (failure) throw this.#checkViolation(failure);
    if (columnFailure) throw columnFailure;
  }
  #columnFailure(
    batch: Batch,
    row: number,
  ): NotNullViolationError | ClosedSetViolationError | null {
    for (const [c, column] of this.program.table.columns.entries()) {
      const value = batch.columns[c];
      if (!value) throw new TypeError("Missing complete-row column");
      if (!isValidSlot(value, row)) {
        if (!column.nullable)
          return new NotNullViolationError(this.program.table.id, column.id, row, {
            tableName: this.program.table.name,
            columnName: column.name,
          });
        continue;
      }
      if (column.allowedValues !== undefined) {
        const data = flatOf(value).data;
        if (data.layout !== "varlen")
          throw new TypeError("A closed text set received a non-text vector");
        if (
          !column.allowedValues.some((label) =>
            varlenMatchesString(data, slotIndex(value, row), label),
          )
        )
          return new ClosedSetViolationError(this.program.table.id, column.id, row, {
            tableName: this.program.table.name,
            columnName: column.name,
          });
      }
    }
    return null;
  }
  generate(batch: Batch, changed: readonly number[]): void {
    this.#validate(batch);
    try {
      this.#generate(batch, changed);
    } catch (error) {
      if (!expressionDataError(error)) throw error;
      // The successful path stays columnar. A failing speculative batch has not been
      // written. Replay rows first, then generated columns, NOT NULL and named CHECKs,
      // exactly like relational projection replay (filter.ts). No SQL data was delivered.
      this.#precise(batch, changed);
      throw error; // deterministic kernels must reproduce a failure
    }
  }
  #precise(batch: Batch, changed: readonly number[]): void {
    const arena = this.#arena,
      borrow = arena.borrowVarlen,
      exact = arena.exactVarlenGrowth;
    arena.retireVarlen();
    arena.borrowVarlen = true;
    arena.exactVarlenGrowth = true;
    const columns = [...batch.columns],
      one = { ...batch, columns, selection: this.#one };
    try {
      const count = batch.selection?.count ?? batch.length;
      for (let k = 0; k < count; k++) {
        this.options.signal?.throwIfAborted();
        const row = batch.selection?.rows[k] ?? k;
        this.#one.rows[0] = row;
        for (const g of this.#generated) {
          if (g.reads.size !== 0 && !changed.some((id) => g.reads.has(id))) continue;
          columns[g.index] = g.kernel.evaluate(one, this.#one);
        }
        // All generated values precede constraint checking for this row. A NULL
        // generated result is a 23502, not a later row's arithmetic exception.
        this.validate(one, changed);
        arena.retireVarlen();
      }
    } finally {
      this.#host.retire();
      arena.borrowVarlen = borrow;
      arena.exactVarlenGrowth = exact;
    }
  }
  #generate(batch: Batch, changed: readonly number[]): void {
    if ((batch.selection?.count ?? batch.length) === 0) return;
    for (const g of this.#generated) {
      if (g.reads.size !== 0 && !changed.some((id) => g.reads.has(id))) continue;
      const target = batch.columns[g.index];
      if (target?.form !== "flat")
        throw new TypeError("Generated target must be an owned flat vector wrapper");
      let store: ColumnStore | null = null;
      try {
        const value = g.kernel.evaluate(batch, batch.selection);
        store = new ColumnStore([g.expr.type], this.charge, {
          chunkRows: this.#arena.capacity,
        });
        const source = [value];
        let active = 0;
        for (let row = 0; row < batch.length; row++) {
          this.options.signal?.throwIfAborted();
          const take =
            batch.selection === null ||
            (active < batch.selection.count && batch.selection.rows[active] === row);
          if (take) active++;
          this.#one.rows[0] = row;
          source[0] = take ? value : target;
          if (store.append(source, this.#one.rows, 0, 1) !== 1)
            throw new ExpressionMemoryError(store.fixedBytes(batch.length));
        }
        const out = store.vectors()[0];
        if (!out) throw new TypeError("Missing generated result");
        // Replace the caller-owned wrapper, preserving OLD's borrowed backing buffers.
        Object.assign(target, { data: out.data, validity: out.validity, length: batch.length });
        g.store?.close();
        g.store = store;
        store = null;
      } finally {
        store?.close();
        this.#host.retire();
      }
    }
  }
  async prepareAsync(batch: Batch, generated: boolean, changed: readonly number[]): Promise<void> {
    if (this.#host.nodeCount === 0) {
      if (generated) this.generate(batch, changed);
      this.validate(batch, null);
      return;
    }
    this.#validate(batch);
    if (generated) await this.generateAsync(batch, changed);
    await this.validateAsync(batch, null);
  }
  async generateAsync(batch: Batch, changed: readonly number[]): Promise<void> {
    if (this.#host.nodeCount === 0) {
      this.generate(batch, changed);
      return;
    }
    this.#validate(batch);
    try {
      await this.#generateAsync(batch, changed);
    } catch (error) {
      if (!expressionDataError(error)) throw error;
      await this.#preciseAsync(batch, changed);
      throw error;
    }
  }
  async validateAsync(batch: Batch, changed: readonly number[] | null): Promise<void> {
    if (this.#host.nodeCount === 0) {
      this.validate(batch, changed);
      return;
    }
    await this.#validateAsync(batch, changed);
  }
  async #checkAsync(
    batch: Batch,
    changed: readonly number[] | null,
  ): Promise<ReturnType<TableRules["check"]>> {
    this.#validate(batch);
    const ids = this.#changed(changed);
    const checks = this.#checks.filter((c) => {
      if (c.reads.size === 0 || ids === null) return true;
      for (const id of c.reads) if (ids.has(id)) return true;
      return false;
    });
    try {
      for (const c of checks) if (c.total) c.value = c.kernel.evaluate(batch, batch.selection);
      const count = batch.selection?.count ?? batch.length;
      for (let k = 0; k < count; k++) {
        this.options.signal?.throwIfAborted();
        const row = batch.selection?.rows[k] ?? k;
        this.#one.rows[0] = row;
        for (const c of checks) {
          const result =
            c.value ?? (await this.#host.evalAsync(() => c.kernel.evaluate(batch, this.#one)));
          if (!isValidSlot(result, row)) continue;
          const data = flatOf(result).data;
          if (data.layout !== "bool") throw new TypeError("CHECK kernel did not produce BOOLEAN");
          if (data.values[slotIndex(result, row)] === 0) return { row, checkId: c.def.id };
        }
        this.#arena.retireVarlen();
      }
      return null;
    } finally {
      for (const c of checks) c.value = null;
      this.#arena.retireVarlen();
    }
  }
  async #validateAsync(batch: Batch, changed: readonly number[] | null): Promise<void> {
    this.#validate(batch);
    const prefix = this.#prefix;
    prefix.count = 0;
    let columnFailure: NotNullViolationError | ClosedSetViolationError | null = null;
    for (let k = 0; k < (batch.selection?.count ?? batch.length); k++) {
      const row = batch.selection?.rows[k] ?? k;
      columnFailure = this.#columnFailure(batch, row);
      if (columnFailure) break;
      prefix.rows[prefix.count++] = row;
    }
    const failure = await this.#checkAsync(
      columnFailure ? { ...batch, selection: prefix } : batch,
      changed,
    );
    if (failure) throw this.#checkViolation(failure);
    if (columnFailure) throw columnFailure;
  }
  async #preciseAsync(batch: Batch, changed: readonly number[]): Promise<void> {
    const arena = this.#arena,
      borrow = arena.borrowVarlen,
      exact = arena.exactVarlenGrowth;
    arena.retireVarlen();
    arena.borrowVarlen = true;
    arena.exactVarlenGrowth = true;
    const columns = [...batch.columns],
      one = { ...batch, columns, selection: this.#one };
    try {
      const count = batch.selection?.count ?? batch.length;
      for (let k = 0; k < count; k++) {
        this.options.signal?.throwIfAborted();
        const row = batch.selection?.rows[k] ?? k;
        this.#one.rows[0] = row;
        for (const g of this.#generated) {
          if (g.reads.size !== 0 && !changed.some((id) => g.reads.has(id))) continue;
          columns[g.index] = await this.#host.evalAsync(() => g.kernel.evaluate(one, this.#one));
        }
        await this.#validateAsync(one, changed);
        arena.retireVarlen();
      }
    } finally {
      this.#host.retire();
      arena.borrowVarlen = borrow;
      arena.exactVarlenGrowth = exact;
    }
  }
  async #generateAsync(batch: Batch, changed: readonly number[]): Promise<void> {
    if ((batch.selection?.count ?? batch.length) === 0) return;
    for (const g of this.#generated) {
      if (g.reads.size !== 0 && !changed.some((id) => g.reads.has(id))) continue;
      const target = batch.columns[g.index];
      if (target?.form !== "flat")
        throw new TypeError("Generated target must be an owned flat vector wrapper");
      let store: ColumnStore | null = null;
      try {
        const value = await this.#host.evalAsync(() => g.kernel.evaluate(batch, batch.selection));
        store = new ColumnStore([g.expr.type], this.charge, {
          chunkRows: this.#arena.capacity,
        });
        const source = [value];
        let active = 0;
        for (let row = 0; row < batch.length; row++) {
          this.options.signal?.throwIfAborted();
          const take =
            batch.selection === null ||
            (active < batch.selection.count && batch.selection.rows[active] === row);
          if (take) active++;
          this.#one.rows[0] = row;
          source[0] = take ? value : target;
          if (store.append(source, this.#one.rows, 0, 1) !== 1)
            throw new ExpressionMemoryError(store.fixedBytes(batch.length));
        }
        const out = store.vectors()[0];
        if (!out) throw new TypeError("Missing generated result");
        Object.assign(target, { data: out.data, validity: out.validity, length: batch.length });
        g.store?.close();
        g.store = store;
        store = null;
      } finally {
        store?.close();
        this.#host.retire();
      }
    }
  }
  retireGenerated(): void {
    if (this.#closed) return;
    for (const g of this.#generated) {
      g.store?.close();
      g.store = null;
    }
    this.#arena.retireVarlen();
  }
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    for (const g of this.#generated) g.store?.close();
    this.#arena.close();
  }
}
