import { ownedController, ownedSignal } from "../../signals.js";
import { noRoom } from "../errors.js";
import { SemanticStep } from "../semantic-step.js";
import { SequenceTransition, isSequenceAggregate, sequenceSortTypes } from "./sequence.js";
import { arrayElementTag } from "../../vector/array-value.js";
import { JsonGroupRow } from "./json-group-row.js";
import { JsonGroupKeys } from "./json-group-keys.js";
import { JSON_VALUE_KINDS } from "../kernels/json-value.js";
import {
  JsonOrdinaryTransition,
  ordinaryJsonCall,
  ordinaryJsonSortTypes,
} from "./json-ordinary.js";
/** File-backed JSON transitions share the ordinary sort, spill and phase admission protocol. */
import type { Rel, AggregateCall } from "../../ir/ir.js";
import type { PhysicalType } from "../../types.js";
import type { Grant } from "../../memory/governor.js";
import { MemoryAdmissionError } from "../../memory/governor.js";
import { BATCH_ROWS, type Batch, type Vector, type FlatVector } from "../../vector/vector.js";
import type { CompileContext } from "../kernels/compile.js";
import type { JsonMemory } from "../kernels/json.js";
import {
  afterYield,
  yieldTask,
  YIELD_INTERVAL_MS,
  type Operator,
  type PushResult,
  type Transfer,
} from "../pipeline.js";
import { Slice, type SlicedJob } from "../slices.js";
import { Charge, Pool, SpillIo } from "../spill-pool.js";
import { PageWriter, SpillFiles } from "../spill-pages.js";
import { ColumnStore } from "../column-store.js";
import { SortOperator, sortMinimumBytes, type SortContext } from "../sort.js";
import { keysEqual, type SortColumn } from "../sort-keys.js";
import { ROW_BATCH_BYTES } from "../row-batch.js";
import { JsonRecords, type StreamedJsonField } from "../json-records.js";
import type { JsonPhaseContext, JsonPhase } from "../json-phase.js";
import { ParameterCheckpoint } from "../parameter-checkpoint.js";
import { TapeDirectory } from "./hash-tape.js";
import { SortGrants } from "./sort-grants.js";
import {
  JsonArrayTransition,
  jsonArraySortTypes,
  type JsonTransition,
  type JsonAggregateHost,
} from "./json-values.js";
import { JsonObjectTransition, jsonObjectMinimum } from "./json-object.js";
import { ExecutionError, UnsupportedPlanError, rowValueError } from "../errors.js";

type AggregateRel = Extract<Rel, { op: "aggregate" }>;
const INT8: PhysicalType = { kind: "int64" };
// Two bounded record writers, shared page/directory scratch and grouping metadata.
// Each transition separately funds its 64 KiB serializer plus bounded metadata;
// input sort grants and growing values are charged outside this fixed workspace.
const ordinaryJsonSortMinimum = (call: AggregateCall): number => {
  const types = ordinaryJsonSortTypes(call);
  return types ? sortMinimumBytes(types) : 0;
};
const ownMinimum = (rel: AggregateRel) =>
  (512 << 10) + ROW_BATCH_BYTES + rel.aggregates.length * (256 << 10);
export const isJsonAggregate = (call: AggregateCall): boolean =>
  isSequenceAggregate(call) ||
  ["json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg"].includes(call.fn);
export function jsonAggregateMinimum(rel: AggregateRel, input: readonly PhysicalType[]): number {
  for (const index of rel.groupBy) {
    const type = input[index];
    if (type?.kind === "json" && !type.binary)
      throw new ExecutionError(
        "could not identify an equality operator for type json",
        "MINNOW_JSON_GROUP_KEY",
        "42883",
      );
  }
  for (const call of rel.aggregates) {
    if (!isJsonAggregate(call)) ordinaryJsonCall(call);
    else if (isSequenceAggregate(call)) {
      if (
        call.args.some((a) => a.op !== "column") ||
        call.orderBy.some((k) => k.expr.op !== "column") ||
        (call.filter !== null && call.filter.op !== "column")
      )
        throw new UnsupportedPlanError("unprojected sequence aggregate input", {
          construct: "aggregate",
        });
      if (call.fn === "array_agg") {
        if (call.type.kind !== "array")
          throw new UnsupportedPlanError("array_agg result type", { construct: "aggregate" });
        try {
          arrayElementTag(call.type.element);
        } catch {
          throw new UnsupportedPlanError("array_agg element type", { construct: "aggregate" });
        }
      }
    } else if (
      call.args.some((arg) => arg.op !== "column" || !JSON_VALUE_KINDS.has(arg.type.kind)) ||
      call.orderBy.some((key) => key.expr.op !== "column") ||
      (call.filter !== null && call.filter.op !== "column")
    )
      throw new UnsupportedPlanError("JSON aggregate input type or unprojected argument", {
        construct: "aggregate",
      });
  }
  if (rel.groupingSets !== null)
    throw new UnsupportedPlanError(
      "array_agg, string_agg or a JSON aggregate in one pass over grouping sets",
      {
        construct: "aggregate",
      },
    );
  return (
    ownMinimum(rel) +
    (rel.groupBy.length ? sortMinimumBytes([...input, INT8]) : 0) +
    rel.aggregates.reduce(
      (n, c) =>
        n +
        (!isJsonAggregate(c)
          ? ordinaryJsonSortMinimum(c)
          : c.fn.includes("object")
            ? jsonObjectMinimum(c)
            : c.distinct || c.orderBy.length
              ? sortMinimumBytes(
                  isSequenceAggregate(c) ? sequenceSortTypes(c) : jsonArraySortTypes(c),
                )
              : 0),
      0,
    )
  );
}
export const jsonAggregateLoans = (rel: AggregateRel): number =>
  1 +
  (rel.groupBy.length ? 1 : 0) +
  rel.aggregates.reduce(
    (n, c) =>
      n +
      (!isJsonAggregate(c)
        ? Number(ordinaryJsonSortTypes(c) !== null)
        : c.fn.includes("object")
          ? (c.orderBy.length ? 1 : 0) + (c.fn === "jsonb_object_agg" || c.json?.unique ? 1 : 0)
          : c.distinct || c.orderBy.length
            ? 1
            : 0),
    0,
  );

const sameOrder = (a: AggregateCall["orderBy"], b: AggregateCall["orderBy"]): boolean =>
  a.length === b.length &&
  a.every((key, i) => {
    const other = b[i];
    return (
      other !== undefined &&
      key.expr.op === "column" &&
      other.expr.op === "column" &&
      key.expr.index === other.expr.index &&
      key.direction === other.direction &&
      key.nulls === other.nulls &&
      key.collation === other.collation
    );
  });
/** Whether the call takes its rows in the order they come, with no sort of its own. */
const takesInputOrder = (call: AggregateCall): boolean =>
  isJsonAggregate(call)
    ? !call.distinct && call.orderBy.length === 0
    : // A float sum rounds by order, and the least of equal values is the first one.
      !call.distinct &&
      call.fn !== "count_star" &&
      call.fn !== "count" &&
      call.args.some(({ type }) =>
        ["float32", "float64", "decimal", "interval"].includes(type.kind),
      );
/**
 * The ORDER BY the sort by group can give its rows as well, so that the calls with that order need
 * no sort of their own (as PostgreSQL presorts them): a sort per group and call costs more than the
 * aggregation itself when groups are small. Empty when another call takes the rows as they come.
 */
function sharedOrder(rel: AggregateRel): AggregateCall["orderBy"] {
  if (rel.groupBy.length === 0 || rel.aggregates.some(takesInputOrder)) return [];
  return rel.aggregates.find(presortable)?.orderBy ?? [];
}
const presortable = (call: AggregateCall): boolean =>
  isJsonAggregate(call) && !call.distinct && call.orderBy.length > 0;

export class JsonAggregateOperator implements Operator, JsonAggregateHost {
  readonly pool: Pool;
  readonly io: SpillIo;
  readonly slice = new Slice(YIELD_INTERVAL_MS);
  readonly memory: JsonMemory;
  readonly #controller = ownedController();
  readonly #grants: SortGrants;
  readonly #ownGrant: Grant;
  readonly #semanticStep: SemanticStep;
  readonly #files: SpillFiles;
  readonly #pages: PageWriter;
  readonly #directory: TapeDirectory;
  readonly #prefix: JsonRecords;
  readonly #suffix: JsonRecords;
  readonly #keys: JsonGroupRow;
  readonly #keyTypes: readonly PhysicalType[];
  readonly #keyOrder: readonly SortColumn[];
  readonly #semanticKeys: JsonGroupKeys | null;
  readonly #rows: Uint16Array;
  readonly #ordinal: FlatVector & {
    data: { layout: "int64"; values: { repr: "int64"; values: BigInt64Array } };
  };
  readonly #transitions: JsonTransition[] = [];
  readonly #sort: SortOperator | null;
  readonly #abortParent: () => void;
  batches = 0;
  #started = false;
  #sequence = 0n;
  #pending: Promise<void> | null = null;
  #sortedPending: Promise<void> | null = null;
  #finishWork: Promise<void> | null = null;
  #finished: Promise<void> | null = null;
  #cleanup: Promise<void> | null = null;
  #transferred = false;
  #aborted = false;
  #reason: unknown;
  #written = 0;
  #maxValue = 0;
  #rowError: ExecutionError | null = null;
  #transitionError: unknown;
  constructor(
    readonly rel: AggregateRel,
    readonly context: CompileContext,
    readonly shared: JsonPhaseContext & { readonly loans: readonly Grant[] },
    readonly downstream: Operator,
  ) {
    this.#grants = new SortGrants(shared.grant, shared.loans);
    this.#ownGrant = this.#grants.fork(ownMinimum(rel), 0);
    this.pool = new Pool(new Charge(this.#ownGrant), ownMinimum(rel));
    this.#semanticStep = new SemanticStep(this.pool, this.#ownGrant, this.#controller.signal);
    this.#files = new SpillFiles(shared.spill, shared.queryId, {
      allocate: () => false,
      free: () => {
        throw new Error("Unbuffered JSON aggregate cache");
      },
    });
    this.#pages = new PageWriter(this.pool, 16384);
    this.io = new SpillIo(
      this.pool,
      this.#files,
      this.#pages,
      { grant: this.#ownGrant, queryId: shared.queryId, signal: this.#controller.signal },
      () => this.check(),
      () => this.pace(),
    );
    this.#directory = new TapeDirectory(this.io, this.pool);
    this.#prefix = new JsonRecords(
      this.io,
      shared.spill,
      rel.output.map((c) => c.type),
      shared.deliveryCopies,
      true,
    );
    this.#suffix = new JsonRecords(this.io, shared.spill, context.input);
    this.#keyTypes = rel.groupBy.map((i) => {
      const t = context.input[i];
      if (!t) throw new Error("Missing group key");
      return t;
    });
    this.#keyOrder = this.#keyTypes.map((_, column) => ({
      column,
      direction: "asc",
      nulls: "last",
      collation: null,
    }));
    this.#semanticKeys = this.#keyTypes.some((t) => t.kind === "json" || t.kind === "array")
      ? new JsonGroupKeys(
          this.#keyTypes,
          this.#keyOrder,
          this.pool,
          this.#ownGrant,
          this.#controller.signal,
          () => this.pace(),
          this.#semanticStep,
        )
      : null;
    this.#keys = new JsonGroupRow(
      this.#keyTypes,
      this.#semanticKeys?.decodedKeys ?? this.#keyOrder,
      this.pool,
      this.io,
      this.#ownGrant,
      shared.spill,
      this.#controller.signal,
    );
    if (!this.pool.allocate(14 * BATCH_ROWS + 4096))
      throw new Error("JSON grouping metadata not admitted");
    this.#rows = new Uint16Array(BATCH_ROWS);
    this.#ordinal = {
      form: "flat",
      type: INT8,
      length: BATCH_ROWS,
      validity: null,
      data: { layout: "int64", values: { repr: "int64", values: new BigInt64Array(BATCH_ROWS) } },
    };
    this.memory = {
      take: (bytes) => this.#takeMemory(bytes),
      tryTake: (bytes) => this.pool.allocate(bytes),
      free: (bytes) => this.pool.free(bytes),
    };
    let loanSlot = rel.groupBy.length ? 2 : 1;
    const presorted = sharedOrder(rel);
    for (const declared of rel.aggregates) {
      const call =
        presorted.length > 0 && presortable(declared) && sameOrder(declared.orderBy, presorted)
          ? { ...declared, orderBy: [] }
          : declared;
      if (!isJsonAggregate(call))
        this.#transitions.push(
          new JsonOrdinaryTransition(call, this, ordinaryJsonSortTypes(call) ? loanSlot++ : 0),
        );
      else if (isSequenceAggregate(call))
        this.#transitions.push(
          new SequenceTransition(call, this, call.distinct || call.orderBy.length ? loanSlot++ : 0),
        );
      else if (call.fn.includes("object"))
        this.#transitions.push(
          new JsonObjectTransition(
            call,
            this,
            call.orderBy.length ? loanSlot++ : 0,
            call.fn === "jsonb_object_agg" || call.json?.unique ? loanSlot++ : 0,
          ),
        );
      else
        this.#transitions.push(
          new JsonArrayTransition(
            call,
            this,
            call.distinct || call.orderBy.length ? loanSlot++ : 0,
          ),
        );
    }
    const groupTypes = [...context.input, INT8];
    const sink: Operator = {
      push: (batch) => {
        this.#sortedPending = this.#groups(batch);
        return "blocked";
      },
      ready: () => this.#sortedPending ?? Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    this.#sort = rel.groupBy.length
      ? new SortOperator(
          {
            types: groupTypes,
            keys: [
              ...rel.groupBy.map((column) => ({
                column,
                direction: "asc" as const,
                nulls: "last" as const,
                collation: null,
              })),
              ...presorted.map(({ expr, direction, nulls, collation }) => {
                if (expr.op !== "column") throw new Error("Unprojected aggregate order");
                return { column: expr.index, direction, nulls, collation };
              }),
              { column: inputLength(context), direction: "asc", nulls: "last", collation: null },
            ],
            limit: null,
            offset: 0,
            withTies: false,
          },
          this.sortContext(this.forkSort(sortMinimumBytes(groupTypes), 1)),
          sink,
        )
      : null;
    this.#abortParent = () => this.abort(shared.signal.reason);
    ownedSignal(shared.signal).addEventListener("abort", this.#abortParent, { once: true });
    shared.dispose(() => this.#close());
    if (shared.signal.aborted) this.#abortParent();
  }
  *#takeMemory(bytes: number): SlicedJob<void> {
    if (!this.pool.allocate(bytes)) {
      yield this.pool.need(bytes, this.#ownGrant, this.#controller.signal);
      if (!this.pool.allocate(bytes)) throw noRoom("aggregate", bytes, "a JSON value");
    }
  }
  forkSort(minimum: number, slot: number): Grant {
    return this.#grants.fork(minimum, slot);
  }
  resetSort(grant: Grant): void {
    this.#grants.reset(grant);
  }
  sortContext(grant: Grant): SortContext {
    return {
      semanticStep: this.#semanticStep,
      grant,
      spill: this.shared.spill,
      queryId: this.shared.queryId,
      signal: this.#controller.signal,
    };
  }
  check(): void {
    if (this.#aborted) throw this.#reason;
    this.shared.signal.throwIfAborted();
  }
  async pace(): Promise<void> {
    this.check();
    if (this.slice.due()) {
      await yieldTask();
      afterYield(this.slice.clock);
      this.check();
    }
  }
  groupKeys(types: readonly PhysicalType[], keys: readonly SortColumn[]): JsonGroupKeys {
    return new JsonGroupKeys(
      types,
      keys,
      this.pool,
      this.#ownGrant,
      this.#controller.signal,
      () => this.pace(),
      this.#semanticStep,
    );
  }
  async capture(store: ColumnStore, vectors: readonly Vector[], row: number): Promise<void> {
    store.reset(true);
    this.pool.settle();
    const n = store.appendNeed(vectors, row);
    if (this.pool.allocate(n)) this.pool.free(n);
    else await this.pool.need(n, this.#ownGrant, this.#controller.signal);
    this.check();
    if (store.append(vectors, null, row, 1) !== 1) throw noRoom("aggregate", n, "a group's row");
  }
  checkValueLength(length: number, copies = 2): void {
    this.#maxValue = Math.max(this.#maxValue, length);
    if (copies * length > this.shared.capacity)
      throw new MemoryAdmissionError(
        "native aggregate value",
        copies * length,
        this.shared.capacity,
      );
  }
  spilled(bytes: number): void {
    this.#written += bytes;
  }
  get stopped(): boolean {
    return this.#rowError !== null || this.shared.stopped?.() === true;
  }
  push(batch: Batch, transfer?: Transfer): PushResult {
    this.#pending = this.#input(batch)
      .catch((error: unknown) => {
        if (!this.#defer(error)) throw error;
      })
      .finally(() => transfer?.release());
    return "blocked";
  }
  ready(): Promise<void> {
    return this.#pending ?? Promise.resolve();
  }
  async #input(batch: Batch): Promise<void> {
    this.check();
    const n = batch.selection?.count ?? batch.length;
    for (let at = 0; at < n; at++) {
      const row = batch.selection?.rows[at] ?? at;
      this.#rows[at] = row;
      this.#ordinal.data.values.values[row] = this.#sequence++;
    }
    const augmented = { ...batch, columns: [...batch.columns, this.#ordinal] };
    if (this.#sort) {
      if (this.#sort.push(augmented) === "blocked") await this.#sort.ready();
    } else await this.#groups(augmented);
  }
  #defer(error: unknown): boolean {
    if (!rowValueError(error)) return false;
    this.#transitionError = error;
    this.#rowError = new ExecutionError(error.message, error.code, error.sqlState);
    for (const t of this.#transitions) t.abort(error);
    return true;
  }
  async #groups(batch: Batch): Promise<void> {
    if (this.#rowError) return;
    try {
      await this.#groupRows(batch);
    } catch (error) {
      if (!this.#defer(error)) throw error;
    }
  }
  async #groupRows(batch: Batch): Promise<void> {
    const n = batch.selection?.count ?? batch.length,
      ids = this.#sort ? null : batch.selection?.rows;
    const rows = this.#rows,
      keys = this.rel.groupBy.map((i) => {
        const v = batch.columns[i];
        if (!v) throw new Error("Missing JSON group key");
        return v;
      });
    const ordinal = batch.columns[inputLength(this.context)];
    if (!ordinal) throw new Error("Missing JSON ordinal");
    this.batches++;
    /** The current group's first row in this batch; -1 while its key is only in `#keys`. */
    let first = -1;
    for (let at = 0; at < n;) {
      if (this.slice.due()) await this.pace();
      else this.check();
      const row = ids?.[at] ?? at;
      // Within a batch a group ends where the key changes, so only its first row can continue one.
      if (
        this.#started &&
        (at > 0 ||
          !(this.#semanticKeys || this.#keys.fileBacked
            ? await this.#sameKey(keys, row)
            : keysEqual(this.#keyTypes, this.#keyOrder, this.#keys.vectors(), 0, keys, row)))
      )
        await this.#emit(true, first < 0 ? null : keys, first);
      if (!this.#started) {
        first = row;
        this.#started = true;
      }
      let end = at + 1;
      while (
        end < n &&
        (this.#semanticKeys
          ? await this.#semanticKeys.equal(keys, row, keys, ids?.[end] ?? end)
          : keysEqual(this.#keyTypes, this.#keyOrder, keys, row, keys, ids?.[end] ?? end))
      ) {
        end++;
        if ((end & 1023) === 0) await this.pace();
      }
      for (let i = at; i < end; i++) rows[i - at] = ids?.[i] ?? i;
      for (const transition of this.#transitions) {
        const added = transition.add(batch, rows, 0, end - at, ordinal);
        if (added) await added;
      }
      at = end;
    }
    // The next batch, or the end of the input, needs the open group's key.
    if (first >= 0 && keys.length) await this.#keys.capture(keys, first);
  }
  async #sameKey(keys: readonly Vector[], row: number): Promise<boolean> {
    const extra = this.#semanticKeys
      ? this.#keys.operandBytes + this.#semanticKeys.operandBytes(keys, row)
      : 0;
    const result = { equal: false };
    await this.#keys.read(extra, async (previous) => {
      result.equal = this.#semanticKeys
        ? await this.#semanticKeys.equal(previous, 0, keys, row)
        : keysEqual(this.#keyTypes, this.#keyOrder, previous, 0, keys, row);
    });
    return result.equal;
  }
  /** Writes the group's row: its key is `row` of `columns`, or the captured one without them. */
  async #emit(restart: boolean, columns: readonly Vector[] | null, row: number): Promise<void> {
    const fields: Array<Vector | StreamedJsonField> = [];
    for (const t of this.#transitions) {
      const field = t.result();
      fields.push(field instanceof Promise ? await field : field);
    }
    // Each transition shares one I/O lane: serialize the completed fields in column order.
    if (columns) await this.#prefix.writeStreamed([...columns, ...fields], row, columns.length);
    else await this.#keys.read(0, async (keys) => this.#prefix.writeStreamed([...keys, ...fields]));
    if (restart)
      for (const t of this.#transitions) {
        const restarted = t.restart();
        if (restarted) await restarted;
      }
    this.#started = false;
  }
  finish(): Promise<void> {
    if (this.#finished) return this.#finished;
    this.#finishWork = this.#finish();
    return (this.#finished = this.#finishWork.then(
      () => this.#close(),
      async (error: unknown) => {
        this.abort(error);
        await this.#close().catch(() => undefined);
        throw error;
      },
    ));
  }
  async #finish(): Promise<void> {
    await this.#pending;
    this.check();
    if (this.#sort) {
      await this.#sort.finish();
      await this.#sort.closed;
    }
    if (!this.#rowError && (this.#started || !this.rel.groupBy.length)) {
      try {
        await this.#emit(false, null, 0);
      } catch (error) {
        if (!this.#defer(error)) throw error;
      }
    }
    await this.#prefix.seal();
    await this.#suffix.seal();
    await this.#keys.close();
    const parameters = new ParameterCheckpoint(this.#directory);
    await parameters.save(this.context.params.slots);
    this.#directory.detach();
    const saved: JsonPhase = {
      emit: true,
      ownedDelivery: true,
      error: this.#rowError,
      prefix: this.#prefix,
      suffix: this.#suffix,
      parameters,
      files: this.#files,
      directory: this.#directory,
      capacity: 0,
      retainedBytes: this.#prefix.retainedBytes,
      progressBytes: this.shared.progressBytes,
      writtenAtHandoff:
        this.#files.written + this.#prefix.files.written + this.#suffix.files.written,
      aggregateValueBytes: this.#maxValue,
      deliveryBytes: this.#prefix.deliveryBytes,
    };
    await this.shared.handoff(saved);
    this.#transferred = true;
  }
  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#reason = reason;
    this.#grants.holdFrees = true;
    this.#controller.abort(reason);
    this.#sort?.abort(reason);
    for (const t of this.#transitions) t.abort(reason);
    this.downstream.abort(reason);
    void this.#close().catch(() => undefined);
  }
  #close(): Promise<void> {
    return (this.#cleanup ??= (async () => {
      await this.#pending?.catch(() => undefined);
      await this.#finishWork?.catch(() => undefined);
      await this.#sortedPending?.catch(() => undefined);
      const results = await Promise.allSettled([
        this.#keys.close(),
        ...(this.#sort ? [this.#sort.closed] : []),
        ...this.#transitions.map((t) => t.close()),
        ...(this.#transferred
          ? []
          : [this.#prefix.close(), this.#suffix.close(), this.#files.closeAll()]),
      ]);
      await this.#semanticStep.close();
      this.#directory.detach();
      this.#pages.close();
      this.pool.free(14 * BATCH_ROWS + 4096);
      this.pool.close();
      this.#grants.close();
      ownedSignal(this.shared.signal).removeEventListener("abort", this.#abortParent);
      const failures = results.filter(
        (r): r is PromiseRejectedResult =>
          r.status === "rejected" &&
          r.reason !== this.#reason &&
          r.reason !== this.#transitionError,
      );
      if (failures.length)
        throw new AggregateError(
          failures.map((r) => r.reason as unknown),
          "JSON aggregate cleanup failed",
        );
    })());
  }
  get closed(): Promise<void> {
    return this.#cleanup ?? Promise.resolve();
  }
  get spilledBytes(): number {
    return (
      this.#written +
      this.#keys.spilledBytes +
      (this.#sort?.profile.spilledBytes ?? 0) +
      this.#files.written +
      this.#prefix.files.written +
      this.#suffix.files.written
    );
  }
  get spillPasses(): number {
    return this.spilledBytes ? 1 : 0;
  }
}
function inputLength(context: CompileContext): number {
  return context.input.length;
}
