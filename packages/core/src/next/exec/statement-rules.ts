/** Statement bindings are funded by the root admission, and outlive all root/FK writer borrows. */
import { releaseIdle } from "./admission.js";
import { statementRuleReach } from "./statement-reach.js";
import type { CatalogView } from "../access/catalog.js";
import type { SpillService } from "../spill/contract.js";
import { ModifyTargetSet, MODIFY_TARGET_SET_BYTES, targetSetRoom } from "./modify-target-set.js";
import type { TableRules } from "../access/modify.js";
import type { MaybePromise } from "../access/key-index.js";
import type { ByteCharge } from "../vector/varlen.js";
import { allocateFlat, BATCH_ROWS, type Batch, type Vector } from "../vector/vector.js";
import { UnsupportedPlanError } from "./errors.js";
import {
  bindColumnRules,
  columnRuleMinimumBytes,
  bindTableRules,
  tableRuleMinimumBytes,
  type BoundTableRules,
} from "./row-rules.js";
import type { Pool } from "./spill-pool.js";
import type { Rel } from "../ir/ir.js";
import { expressionInputBytes, projectedInputBytes } from "./input-size-plan.js";
import { tableRuleProgram } from "./rule-program.js";
import type { Grant } from "../memory/governor.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import { ExpressionMemoryError } from "./kernels/vectors.js";
import { ensurePoolRoom } from "./row-expr-host.js";

export class StatementRules {
  readonly #tables: number[];
  readonly requiresTriggers: boolean;
  readonly requiresReferentialRuntime: boolean;
  readonly #bound = new Map<number, BoundTableRules>();
  readonly #native = new Map<number, TableRules>();
  readonly #prevalidated = new Set<number>();
  #targets: ModifyTargetSet | null = null;
  #closing: Promise<void> | null = null;
  readonly targets = {
    testAndSet: (tableId: number, rowId: number): MaybePromise<boolean> => {
      if (!this.#targets)
        throw new UnsupportedPlanError("repeat tracking requires its admitted scope");
      return this.#targets.testAndSet(tableId, rowId);
    },
  };
  #charge: ByteCharge | null = null;
  #retry: { readonly pool: Pool; readonly grant: Grant; readonly signal: AbortSignal } | null =
    null;
  #metadata = 0;
  #allocated = 0;
  #stepBase = 0;
  #denied = 0;
  constructor(
    readonly catalog: CatalogView,
    readonly root: number,
    readonly lookup: (id: number) => TableRules,
    modify?: Extract<Rel, { op: "modify" }>,
  ) {
    const reach = statementRuleReach(catalog, root, modify);
    this.requiresTriggers = reach.triggers;
    this.requiresReferentialRuntime = reach.unsupportedReferentialActions;
    this.#tables = reach.tables.filter((id) => {
      const table = catalog.table(id);
      return (
        table &&
        (table.checks.length > 0 ||
          table.columns.some((c) => c.generatedSql !== null) ||
          (id === root &&
            modify !== undefined &&
            modify.kind !== "delete" &&
            modify.returning !== null &&
            table.columns.some((c) => !c.nullable || c.allowedValues !== undefined)))
      );
    });
  }
  /** No program/buffer reference survives sizing. Eviction during admission remains safe. */
  minimumBytes(): number {
    return (
      MODIFY_TARGET_SET_BYTES +
      (this.#tables.length === 0
        ? 0
        : 4096 +
          this.#tables.length * 1024 +
          this.#tables.reduce((n, id) => {
            const table = this.catalog.table(id);
            if (!table) throw new TypeError("Missing row-rule table");
            return (
              n +
              (table.checks.length === 0 && table.columns.every((c) => c.generatedSql === null)
                ? columnRuleMinimumBytes(table, BATCH_ROWS)
                : tableRuleMinimumBytes(this.lookup(id), BATCH_ROWS))
            );
          }, 0))
    );
  }
  progressCopies(): number {
    let generated = 0;
    for (const id of this.#tables)
      generated = Math.max(
        generated,
        this.catalog.table(id)?.columns.filter((c) => c.generatedSql !== null).length ?? 0,
      );
    return 2 * generated;
  }
  /** Logical output widths, independent of duplicated OLD/assignment aliases. */
  outputProgress(rel: Extract<Rel, { op: "modify" }>, input: readonly number[]): number | null {
    const table = this.catalog.table(rel.tableId);
    const program = tableRuleProgram(this.lookup(rel.tableId));
    if (!table || !program) return null;
    const insert = rel.kind === "insert" || rel.kind === "upsert";
    const start = insert ? 0 : 1 + rel.assigned.length;
    const widths = table.columns.map((column, i) => {
      const assigned = rel.assigned.indexOf(column.id);
      return input[!insert && assigned >= 0 ? 1 + assigned : start + i] ?? 0;
    });
    const source: Rel = {
      op: "scan",
      id: -1,
      tableId: table.id,
      columns: table.columns.map((c) => c.id),
      output: table.columns,
      filter: null,
      runtimeFilters: [],
      emitLocator: false,
    };
    const sizes = {
      parameter: () => 0,
      source: (_id: number, column: number) => widths[column] ?? null,
    };
    let generated = 0;
    for (const g of program.generated) {
      const bytes = expressionInputBytes(g.expr, source, sizes);
      if (bytes === null) return null;
      widths[g.index] = bytes;
      generated += bytes;
    }
    const returned = projectedInputBytes(rel.returning ?? [], source, sizes);
    return returned === null ? null : generated + returned;
  }
  bind(
    charge: ByteCharge,
    signal: AbortSignal,
    spill: SpillService,
    queryId: number,
    retry?: { readonly pool: Pool; readonly grant: Grant },
    more?: ReturnType<typeof targetSetRoom>,
  ): void {
    if (this.#charge) throw new TypeError("Statement row rules already bound");
    this.#metadata = this.#tables.length === 0 ? 0 : 4096 + this.#tables.length * 1024;
    if (!charge.allocate(this.#metadata)) throw new ExpressionMemoryError(this.#metadata);
    this.#charge = charge;
    this.#retry = retry ? { pool: retry.pool, grant: retry.grant, signal } : null;
    const counted: ByteCharge = {
      allocate: (n) => {
        const ok = charge.allocate(n);
        if (ok) this.#allocated += n;
        else {
          const liveInStep = Math.max(0, this.#allocated - this.#stepBase);
          this.#denied = Math.max(this.#denied, liveInStep + n);
        }
        return ok;
      },
      free: (n) => {
        this.#allocated = Math.max(0, this.#allocated - n);
        charge.free(n);
      },
    };
    try {
      this.#targets = new ModifyTargetSet(counted, spill, queryId, signal, more);
      for (const id of this.#tables) {
        const table = this.catalog.table(id);
        if (!table) throw new TypeError("Missing row-rule table");
        const bound =
          table.checks.length === 0 && table.columns.every((c) => c.generatedSql === null)
            ? bindColumnRules(table, counted, { capacity: BATCH_ROWS, signal })
            : bindTableRules(this.lookup(id), counted, { capacity: BATCH_ROWS, signal });
        this.#bound.set(id, bound);
        const variable = bound.hasVariableExpressions === true;
        const validateAsync = bound.validateAsync?.bind(bound);
        const generateAsync = bound.generateAsync?.bind(bound);
        this.#native.set(id, {
          check: (batch, columnIds) =>
            this.#prevalidated.has(id) ? null : bound.check(batch, columnIds),
          ...(bound.validate
            ? {
                validate: (batch, columnIds) => {
                  if (this.#prevalidated.has(id)) return;
                  bound.validate?.(batch, columnIds);
                },
              }
            : {}),
          ...(variable && validateAsync
            ? {
                validateAsync: (batch, columnIds) => {
                  if (this.#prevalidated.has(id)) return Promise.resolve();
                  return this.#runWriterRule(bound, "validate", () =>
                    validateAsync(batch, columnIds),
                  );
                },
              }
            : {}),
          generate: (batch, columns) => {
            bound.retireGenerated();
            bound.generate(batch, columns);
          },
          ...(variable && generateAsync
            ? {
                generateAsync: (batch, columns) =>
                  this.#runWriterRule(bound, "generate", () => {
                    bound.retireGenerated();
                    return generateAsync(batch, columns);
                  }),
              }
            : {}),
        });
      }
    } catch (error) {
      void this.close(); // Binding precedes all spill I/O; cleanup is synchronous here.
      throw error;
    }
  }
  /** Marks `tableId` as already validated by `prepare()` during the immediately following writer call,
   * eliminating redundant synchronous CHECK re-evaluation inside `TableWriterImpl`. */
  async withPrevalidated<T>(tableId: number, work: () => Promise<T>): Promise<T> {
    this.#prevalidated.add(tableId);
    try {
      return await work();
    } finally {
      this.#prevalidated.delete(tableId);
    }
  }
  async #runWriterRule(
    bound: BoundTableRules,
    kind: "validate" | "generate",
    work: () => Promise<void>,
  ): Promise<void> {
    const retry = this.#retry;
    if (!retry) {
      try {
        await work();
      } catch (error) {
        if (error instanceof ExpressionMemoryError)
          throw new MemoryAdmissionError(`row ${kind}`, error.bytes, 0);
        throw error;
      }
      return;
    }
    const { pool, grant, signal } = retry;
    const guard = retryGuard(`writer row ${kind}`);
    let need = 0;
    try {
      for (;;) {
        signal.throwIfAborted();
        try {
          const release = pool.pinStep();
          try {
            this.#denied = 0;
            this.#stepBase = this.#allocated;
            await work();
            return;
          } finally {
            release();
          }
        } catch (error) {
          if (kind === "generate") bound.retireGenerated();
          if (!(error instanceof ExpressionMemoryError)) throw error;
          const denied = Math.max(error.bytes, this.#denied);
          need = Math.max(need + Math.max(65536, denied), pool.room + denied);
          guard.round(need);
          await ensurePoolRoom(pool, grant, need, signal);
        }
      }
    } finally {
      if (kind === "validate") {
        pool.trimStep();
        releaseIdle(grant);
      }
    }
  }
  table(id: number): TableRules {
    const bound = this.#native.get(id);
    if (bound) return bound;
    if (this.#tables.includes(id))
      throw new UnsupportedPlanError("row rules require their admitted statement binding");
    return this.lookup(id);
  }
  /** Expired outputs only. FK generation itself remains synchronous inside the native writer. */
  retire(id: number): void {
    this.#bound.get(id)?.retireGenerated();
  }
  async prepare(
    id: number,
    batch: Batch,
    generated: boolean,
    pool: Pool,
    grant: Grant,
    signal: AbortSignal,
  ): Promise<readonly Vector[]> {
    const table = this.catalog.table(id);
    if (!table) throw new TypeError("Missing rule table");
    const bound = this.#bound.get(id);
    if (!bound) {
      if (generated || table.checks.length > 0)
        throw new UnsupportedPlanError("row constraints require bound row rules");
      return batch.columns;
    }
    const run = async () => {
      const release = pool.pinStep();
      try {
        const columns = generated
          ? batch.columns.map((vector, c) =>
              table.columns[c]?.generatedSql === null
                ? vector
                : vector.form === "flat"
                  ? { ...vector }
                  : { ...allocateFlat(vector.type, batch.length), length: batch.length },
            )
          : batch.columns;
        this.#denied = 0;
        bound.retireGenerated();
        this.#stepBase = this.#allocated;
        const allIds = table.columns.map((column) => column.id);
        if (bound.prepareAsync) {
          await bound.prepareAsync({ ...batch, columns }, generated, allIds);
        } else {
          if (generated) bound.generate({ ...batch, columns }, allIds);
          bound.validate?.({ ...batch, columns }, null);
        }
        return columns;
      } finally {
        release();
      }
    };
    const guard = retryGuard("row rules preparation");
    let need = 0;
    for (;;) {
      signal.throwIfAborted();
      try {
        return await run();
      } catch (error) {
        if (!(error instanceof ExpressionMemoryError)) throw error;
        bound.retireGenerated();
        if ((batch.selection?.count ?? batch.length) > 1) throw error;
        const denied = Math.max(error.bytes, this.#denied);
        need = Math.max(need + Math.max(65536, denied), pool.room + denied);
        guard.round(need);
        await ensurePoolRoom(pool, grant, need, signal);
      }
    }
  }

  /**
   * Writes the row of `batch` for a trigger body: `work` gets it with its generated columns
   * computed and its rules checked, in the memory of the statement (`bind`).
   */
  async writeOwn<T>(
    id: number,
    generated: boolean,
    work: (complete: (row: Batch) => Promise<readonly Vector[]>) => Promise<T>,
  ): Promise<T> {
    const retry = this.#retry;
    if (!retry) throw new TypeError("Trigger bodies need the statement's bound row rules");
    const { pool, grant, signal } = retry;
    try {
      return await work((row) => this.prepare(id, row, generated, pool, grant, signal));
    } finally {
      this.retire(id);
      pool.trimStep();
      releaseIdle(grant);
    }
  }

  close(): void | Promise<void> {
    if (this.#closing) return this.#closing;
    for (const bound of this.#bound.values()) bound.close();
    this.#bound.clear();
    this.#native.clear();
    this.#prevalidated.clear();
    this.#retry = null;
    this.#charge?.free(this.#metadata);
    this.#charge = null;
    this.#metadata = 0;
    this.#allocated = 0;
    this.#stepBase = 0;
    this.#denied = 0;
    const targets = this.#targets;
    this.#targets = null;
    const closing = targets?.close();
    if (closing instanceof Promise) this.#closing = closing;
    return closing;
  }
}
