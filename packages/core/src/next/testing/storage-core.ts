/** Differential/Node-bench adapter over the write path and extent storage. */
import type { CreateTableInput } from "../../engine/catalog-mutations.js";
import type { StoreKind } from "../../testing/differential-harness.js";
import type { CatalogChange, TableDef } from "../access/catalog.js";
import type { Statement } from "../access/modify.js";
import type { WriteTransaction } from "../access/write-path.js";
import { withAddedDefault } from "../owner/added-default.js";
import { createExecutor } from "../exec/create.js";
import type { CompileOptions } from "../exec/plan.js";
import {
  EXECUTOR_COSTS,
  type Execution,
  type ExecutionProfile,
  type PreparedPlan,
  type ParameterValue,
} from "../exec/executor.js";
import { UnsupportedPlanError } from "../exec/errors.js";
import type { WireDictionary, WireFlat } from "../exec/result.js";
import { bindParameter } from "../exec/parameters.js";
import { ColumnStore } from "../exec/column-store.js";
import { StatementRules } from "../exec/statement-rules.js";
import { compileTableRules } from "../exec/rules.js";
import type { LoweringContext } from "../lower/lowerer.js";
import { createLowerer } from "../lower/create.js";
import { evalConstScalar } from "../owner/const-eval.js";
import { directChunkReads } from "../exec/scan.js";
import type { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { BATCH_ROWS, type Batch, type FlatVector } from "../vector/vector.js";
import { Harness } from "../write/test-support.js";
import type {
  DatabaseRow,
  NextCore,
  NextRows,
  NextStatementResult,
} from "./differential-adapter.js";

export class StorageCore implements NextCore {
  lastProfile: ExecutionProfile | null = null;
  readonly harness: Harness;
  readonly lowerer = createLowerer({ evalConst: evalConstScalar });
  readonly executor: ReturnType<typeof createExecutor>;
  readonly spill = new MemorySpillService();
  /** What lowering knows of the tables: nothing before `useStoredStatistics`. */
  statistics: LoweringContext["statistics"] = { table: () => null };
  /** The time the statements read, in microseconds since 2000-01-01. */
  statementTime = 0n;
  #queryId = 0;

  constructor(
    memtableRows?: number,
    tuning?: ConstructorParameters<typeof Harness>[4],
    /** An open harness to run SQL over instead of a new one (its `open` is not called again). */
    harness?: Harness,
    /** Compiler controls, such as one fixed plan where the executor would choose. */
    controls: CompileOptions = {},
  ) {
    this.executor = createExecutor(controls);
    this.harness = harness ?? new Harness("strict", "memory", memtableRows, undefined, tuning);
  }
  /** Whether reads run to their end by themselves, as a database's do, or as a cursor's. */
  endsByItself = false;
  async open(): Promise<this> {
    await this.harness.open();
    return this;
  }
  /** Lowers with the statistics the tables have, as a database does. */
  useStoredStatistics(): void {
    this.statistics = { table: (id) => this.harness.path.statistics(id) };
  }
  context(): LoweringContext {
    return {
      catalog: this.harness.path.catalog,
      statistics: this.statistics,
      costs: EXECUTOR_COSTS,
    };
  }
  async createTable(schema: CreateTableInput): Promise<void> {
    await this.change(this.lowerer.lowerSchemaTable(schema, this.harness.path.catalog));
  }
  async change(change: CatalogChange): Promise<void> {
    await this.write((statement) => statement.changeCatalog(change));
  }
  async write<T>(work: (statement: Statement, tx: WriteTransaction) => T | Promise<T>): Promise<T> {
    const tx = await this.harness.path.begin();
    const statement = tx.statement({
      rules: (id) => {
        const table = statement.catalog.table(id);
        if (table === undefined) throw new TypeError("missing write table");
        return compileTableRules(
          table,
          statement.catalog.version,
          this.lowerer.lowerTableRules(table, statement.catalog),
        );
      },
    });
    try {
      const result = await work(statement, tx);
      await statement.end();
      const receipt = await tx.commit(null);
      await receipt.durable;
      return result;
    } catch (error) {
      statement.rollback();
      tx.rollback();
      throw error;
    }
  }
  prepare(sql: string): PreparedPlan {
    const lowered = this.lowerer.lower(sql, this.context());
    if (lowered.kind !== "query")
      throw new UnsupportedPlanError("a non-query in the query adapter", {
        construct: lowered.kind,
      });
    return this.executor.prepare(lowered.plan);
  }
  /** Caller consumes results concurrently with execution and releases this pin after executed. */
  start(
    prepared: PreparedPlan,
    params: readonly ParameterValue[] = [],
    signal?: AbortSignal,
    /** Another governor than the store's, such as one with a small cap. */
    governor: Governor = this.harness.governor,
    /** An open snapshot to read, which its owner releases. */
    held?: ReturnType<Harness["path"]["pin"]>,
  ) {
    signal?.throwIfAborted();
    const snapshot = held ?? this.harness.path.pin();
    let execution: Execution;
    try {
      execution = prepared.execute({
        snapshot,
        statement: null,
        parameters: params,
        statementTime: this.statementTime,
        ...(signal === undefined ? {} : { signal }),
        governor,
        spill: this.spill,
        queryId: ++this.#queryId,
        endsByItself: this.endsByItself,
        reads: directChunkReads,
        sequences: null,
        sequenceSession: null,
        returning: "atExecuted",
      });
    } catch (error) {
      if (held === undefined) snapshot.release();
      throw error;
    }
    return {
      execution,
      release: () => {
        if (held === undefined) snapshot.release();
      },
    };
  }
  async execute(
    sql: string,
    params: readonly ParameterValue[] = [],
    signal?: AbortSignal,
    /** The governor a query runs under (`start`). */
    governor?: Governor,
  ): Promise<NextStatementResult> {
    signal?.throwIfAborted();
    this.lastProfile = null;
    const lowered = this.lowerer.lower(sql, this.context());
    if (lowered.kind === "ddl") {
      if (lowered.followUp !== null)
        throw new UnsupportedPlanError("CREATE TABLE AS in the test adapter", { construct: "ddl" });
      const { change, added } = lowered;
      if (change !== null)
        await this.write(async (statement, tx) =>
          statement.changeCatalog(
            added === undefined
              ? change
              : await withAddedDefault(change, added, {
                  statement,
                  holderChain: tx.holderChain,
                  governor: this.harness.governor,
                  statementTime: this.statementTime,
                  signal: signal ?? new AbortController().signal,
                }),
          ),
        );
      return { kind: "ddl" };
    }
    if (lowered.kind === "modify") {
      const prepared = this.executor.prepare(lowered.plan);
      const tx = await this.harness.path.begin();
      if (lowered.plan.root.op !== "modify") throw new TypeError("Missing modification root");
      const rowRules = new StatementRules(
        tx.catalog,
        lowered.plan.root.tableId,
        (id) => {
          const table = tx.catalog.table(id);
          if (!table) throw new TypeError("Missing rule table");
          return compileTableRules(
            table,
            tx.catalog.version,
            this.lowerer.lowerTableRules(table, tx.catalog),
          );
        },
        lowered.plan.root,
      );
      const statement = tx.statement({
        rules: (id) => rowRules.table(id),
        targets: rowRules.targets,
      });
      const execution = prepared.execute({
        snapshot: null,
        rowRules,
        statement,
        parameters: params,
        statementTime: this.statementTime,
        ...(signal === undefined ? {} : { signal }),
        governor: this.harness.governor,
        spill: this.spill,
        queryId: ++this.#queryId,
        reads: directChunkReads,
        sequences: null,
        sequenceSession: null,
        returning: "atCommit",
      });
      try {
        const summary = await execution.executed;
        const receipt = await tx.commit(null);
        await receipt.durable;
        execution.acknowledgeCommit();
        const batches = await this.collect(execution, prepared);
        await execution.delivered;
        this.lastProfile = summary.profile;
        return {
          kind: lowered.plan.root.kind,
          rowCount: summary.rowCount,
          ...(prepared.columns.length === 0
            ? {}
            : { returning: { columns: prepared.columns, batches } }),
        };
      } catch (error) {
        execution.cancel(error);
        await Promise.allSettled([execution.executed, execution.delivered]);
        tx.rollback();
        throw error;
      }
    }
    if (lowered.kind !== "query")
      throw new UnsupportedPlanError(`the adapter's ${lowered.kind}`, { construct: lowered.kind });
    const prepared = this.executor.prepare(lowered.plan);
    return { kind: "rows", ...(await this.read(prepared, params, signal, governor)) };
  }
  /** Runs a query to its end (`start`). */
  async read(
    prepared: PreparedPlan,
    ...rest: Parameters<StorageCore["start"]> extends [PreparedPlan, ...infer Rest] ? Rest : never
  ): Promise<NextRows> {
    const run = this.start(prepared, ...rest);
    try {
      const batches = await this.collect(run.execution, prepared);
      this.lastProfile = (await run.execution.executed).profile;
      await run.execution.delivered;
      return { columns: prepared.columns, batches };
    } catch (error) {
      run.execution.cancel(error);
      await Promise.allSettled([run.execution.executed, run.execution.delivered]);
      throw error;
    } finally {
      run.release();
    }
  }
  /** Apply wire dictionary deltas before releasing each result frame. */
  private async collect(execution: Execution, prepared: PreparedPlan): Promise<Batch[]> {
    const batches: Batch[] = [];
    const dictionaries = new Map<number, WireFlat[]>();
    for (;;) {
      const frame = await execution.results.next();
      if (frame === null) break;
      try {
        const payload = structuredClone(frame.payload);
        for (const delta of payload.dictionaries) {
          const parts = dictionaries.get(delta.id) ?? [];
          if (delta.from !== parts.reduce((size, part) => size + part.length, 0))
            throw new RangeError(`dictionary ${String(delta.id)} delta out of order`);
          parts.push(delta.values);
          dictionaries.set(delta.id, parts);
        }
        batches.push({
          length: payload.rowCount,
          selection: null,
          columns: payload.columns.map((vector, index) => {
            const flat =
              vector.form === "dictionary"
                ? expandTextDictionary(vector, dictionaries.get(vector.dictionary) ?? [])
                : vector;
            if (flat.form !== "flat")
              throw new TypeError("the result sink must send flat or dictionary frames");
            const type = prepared.columns[index]?.type;
            if (type === undefined) throw new TypeError("missing result type");
            return { ...flat, type };
          }),
        });
      } finally {
        frame.release();
      }
    }
    return batches;
  }
  async insertVectors(table: TableDef, batch: Batch): Promise<number> {
    return this.write((statement) => statement.table(table.id).insert(batch, null));
  }
  async writeBatch(
    kind: "insertBatch" | "upsertBatch",
    name: string,
    rows: readonly DatabaseRow[],
  ): Promise<Readonly<Record<string, number>>> {
    if (kind !== "insertBatch")
      throw new UnsupportedPlanError("upsert in the storage adapter", { construct: "upsert" });
    const table = this.harness.path.catalog.tableByName(name);
    if (table === undefined) throw new TypeError(`missing table ${name}`);
    const grant = await this.harness.governor.admit({
      label: "adapter/input",
      minimumBytes: 1024 * 1024,
      spillable: true,
    });
    try {
      let inserted = 0;
      await this.write(async (statement) => {
        const writer = statement.table(table.id);
        for (let start = 0; start < rows.length; start += BATCH_ROWS) {
          const store = new ColumnStore(
            table.columns.map((column) => column.type),
            grant,
            { chunkRows: BATCH_ROWS },
          );
          try {
            for (const row of rows.slice(start, start + BATCH_ROWS)) {
              const before = grant.allocated;
              const vectors: FlatVector[] = table.columns.map((column, slot) =>
                bindParameter(
                  column.type,
                  (row[column.name] ?? null) as ParameterValue,
                  slot,
                  grant,
                ),
              );
              const bindingBytes = grant.allocated - before;
              try {
                if (store.append(vectors, Uint16Array.of(0), 0, 1) !== 1)
                  throw new RangeError("adapter input allocation refused");
              } finally {
                grant.free(bindingBytes);
              }
            }
            inserted += await writer.insert(
              { length: store.rows, columns: store.vectors(), selection: null },
              null,
            );
          } finally {
            store.close();
          }
        }
      });
      return { rowCount: inserted };
    } finally {
      grant.close();
    }
  }
  deleteBatch(): Promise<Readonly<Record<string, number>>> {
    return Promise.reject(
      new UnsupportedPlanError("delete in the storage adapter", { construct: "delete" }),
    );
  }
  async reopen(): Promise<void> {
    await this.harness.reopen();
  }
  close(): Promise<void> {
    return this.harness.close();
  }
}

export async function storageCore(store: StoreKind): Promise<StorageCore> {
  if (store !== "memory")
    throw new UnsupportedPlanError(`the Node adapter's ${store} store`, { construct: "storage" });
  return new StorageCore().open();
}

/**
 * A text dictionary column expanded to flat UTF-8 (result dictionaries carry only `varlen` text
 * entries). The client reads the same codes through `StreamDictionaries`; the adapter compares
 * flat batches.
 */
export function expandTextDictionary(column: WireDictionary, parts: readonly WireFlat[]): WireFlat {
  const entry = (code: number): Uint8Array => {
    let index = code;
    for (const part of parts) {
      if (index < part.length) {
        if (part.data.layout !== "varlen") throw new TypeError("result dictionaries are text");
        const { bytes, offsets } = part.data;
        return bytes.subarray(offsets[index] ?? 0, offsets[index + 1] ?? 0);
      }
      index -= part.length;
    }
    throw new RangeError(`code ${String(code)} is outside dictionary ${String(column.dictionary)}`);
  };
  const valid = (row: number): boolean =>
    column.validity === null || ((column.validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;
  const offsets = new Int32Array(column.length + 1);
  let size = 0;
  for (let row = 0; row < column.length; row++) {
    if (valid(row)) size += entry(column.codes[row] ?? 0).length;
    offsets[row + 1] = size;
  }
  const bytes = new Uint8Array(size);
  for (let row = 0; row < column.length; row++)
    if (valid(row)) bytes.set(entry(column.codes[row] ?? 0), offsets[row] ?? 0);
  return {
    form: "flat",
    length: column.length,
    validity: column.validity,
    data: { layout: "varlen", bytes, offsets },
  };
}

/**
 * A core that always evaluates expanding expressions in the spooled plan (exec/expansion.ts), for
 * a suite about that plan's own phases, checkpoints and scratch files. The ordinary executor
 * chooses it only for wide or unbounded values.
 */
export const spooledCore = (memtableRows?: number): StorageCore =>
  new StorageCore(memtableRows, undefined, undefined, { expansion: "spooled" });
