/** Differential/Node-bench adapter over B3's actual write path and B1's extent storage. */
import type { CreateTableInput, DatabaseRow } from "../../engine/database.js";
import type { StoreKind } from "../../testing/differential-harness.js";
import type { CatalogChange, TableDef } from "../access/catalog.js";
import type { Statement } from "../access/modify.js";
import { createExecutor } from "../exec/create.js";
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
import { ChunkReader } from "../page/reader.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { BATCH_ROWS, type Batch, type FlatVector } from "../vector/vector.js";
import { Harness } from "../write/test-support.js";
import type { NextCore, NextStatementResult } from "./differential-adapter.js";

export class StorageCore implements NextCore {
  lastProfile: ExecutionProfile | null = null;
  readonly harness: Harness;
  readonly lowerer = createLowerer();
  readonly executor = createExecutor();
  readonly spill = new MemorySpillService();
  #queryId = 0;

  constructor(memtableRows?: number, tuning?: ConstructorParameters<typeof Harness>[4]) {
    this.harness = new Harness("strict", "memory", memtableRows, undefined, tuning);
  }
  async open(): Promise<this> {
    await this.harness.open();
    return this;
  }
  context(): LoweringContext {
    return {
      catalog: this.harness.path.catalog,
      statistics: { table: () => null },
      costs: EXECUTOR_COSTS,
    };
  }
  async createTable(schema: CreateTableInput): Promise<void> {
    await this.change(this.lowerer.lowerSchemaTable(schema, this.harness.path.catalog));
  }
  async change(change: CatalogChange): Promise<void> {
    await this.write((statement) => statement.changeCatalog(change));
  }
  async write<T>(work: (statement: Statement) => T | Promise<T>): Promise<T> {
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
      const result = await work(statement);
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
  start(prepared: PreparedPlan, params: readonly ParameterValue[] = [], signal?: AbortSignal) {
    signal?.throwIfAborted();
    const snapshot = this.harness.path.pin();
    let execution: Execution;
    try {
      execution = prepared.execute({
        snapshot,
        statement: null,
        parameters: params,
        statementTime: 0n,
        ...(signal === undefined ? {} : { signal }),
        governor: this.harness.governor,
        spill: this.spill,
        queryId: ++this.#queryId,
        reads: { open: (pages, chunk, options) => ChunkReader.open(pages, chunk, options) },
        sequences: null,
        sequenceSession: null,
        returning: "atExecuted",
      });
    } catch (error) {
      snapshot.release();
      throw error;
    }
    this.#track(execution);
    return { execution, release: () => snapshot.release() };
  }
  async execute(
    sql: string,
    params: readonly ParameterValue[] = [],
    signal?: AbortSignal,
  ): Promise<NextStatementResult> {
    signal?.throwIfAborted();
    this.lastProfile = null;
    const lowered = this.lowerer.lower(sql, this.context());
    if (lowered.kind === "ddl") {
      if (lowered.followUp !== null)
        throw new UnsupportedPlanError("CREATE TABLE AS in the test adapter", { construct: "ddl" });
      if (lowered.change !== null) await this.change(lowered.change);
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
        statementTime: 0n,
        ...(signal === undefined ? {} : { signal }),
        governor: this.harness.governor,
        spill: this.spill,
        queryId: ++this.#queryId,
        reads: { open: (pages, chunk, options) => ChunkReader.open(pages, chunk, options) },
        sequences: null,
        sequenceSession: null,
        returning: "atCommit",
      });
      this.#track(execution);
      try {
        const summary = await execution.executed;
        // The statement ended: its commit, and then its RETURNING rows, are the write's to
        // finish. A close waits for it rather than cancelling it (#83 round 5 review, P2: a
        // one-row INSERT RETURNING whose commit was underway was reported cancelled, and its row
        // survived reopen).
        this.#finishing.add(execution);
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
        // Its reads end before the transaction rolls back (`settled()`: a cancelled outcome no
        // longer waits for them).
        await execution.settled();
        tx.rollback();
        throw error;
      }
    }
    if (lowered.kind !== "query")
      throw new UnsupportedPlanError(`the adapter's ${lowered.kind}`, { construct: lowered.kind });
    const prepared = this.executor.prepare(lowered.plan);
    const run = this.start(prepared, params, signal);
    try {
      const batches = await this.collect(run.execution, prepared);
      this.lastProfile = (await run.execution.executed).profile;
      await run.execution.delivered;
      return { kind: "rows", columns: prepared.columns, batches };
    } catch (error) {
      run.execution.cancel(error);
      await Promise.allSettled([run.execution.executed, run.execution.delivered]);
      // A cancelled outcome no longer waits for its reads (`settled()` does): this adapter
      // returns once the statement holds nothing, as its callers check.
      await run.execution.settled();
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
  /** Executions started here: a close waits for each to retire, as an owner's close waits for
   * `Run.cleaned` (a cancelled execution's outcome no longer waits for its reads; its memory does,
   * `Execution.settled()`). */
  readonly #executions = new Set<Execution>();
  /** Writes whose statement ended and whose commit has begun: a close waits, never cancels. */
  readonly #finishing = new WeakSet<Execution>();
  #track(execution: Execution): Execution {
    this.#executions.add(execution);
    void execution.settled().finally(() => this.#executions.delete(execution));
    return execution;
  }
  async close(): Promise<void> {
    // The adapter owns its executions: it cancels them, then waits for their retirement. An
    // unread result would otherwise keep its execution, and so this close, waiting (#83 round 4
    // review, P3: a constant SELECT's queued frame held the close through 2,000 turns).
    const executions = [...this.#executions];
    for (const execution of executions)
      if (!this.#finishing.has(execution))
        execution.cancel(new Error("The storage adapter closed"));
    await Promise.allSettled(executions.map((execution) => execution.settled()));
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
