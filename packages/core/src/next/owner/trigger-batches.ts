/**
 * Runs the row triggers of one statement for many rows at a time (`TriggerBatchPlan`).
 *
 * The table writer hands over the rows it wrote (`capture`); their OLD and NEW columns are copied,
 * and the bodies run over a batch of them (`run`): at most `BATCH_ROWS` events per batch, between
 * two writes of the statement and before its deferred checks.
 *
 * An INSERT body becomes one insert of a batch. An UPDATE or DELETE body looks up the targets of
 * every event at once and then applies the events in order: those that reach the same target one
 * after the other, each reading what the one before it left ("waves": the k-th event of every
 * target), and each target is written once, with its last values.
 *
 * Nothing here reports an error to the user but memory that is not there. A value a constraint
 * refuses, an expression that fails: whatever else goes wrong, the caller rolls the statement back
 * and runs it row by row, which finds the error PostgreSQL's order gives, or none.
 */
import type { SequenceAccess } from "../access/write-path.js";
import type { SequenceSession } from "../exec/executor.js";
import type { ReferentialActions, TableRowTriggers } from "../access/modify.js";
import type { TriggerEvent } from "../access/trigger-def.js";
import { clockParameter } from "../exec/parameters.js";
import { ColumnStore } from "../exec/column-store.js";
import { compileExpr, PendingSequenceError, type CompileContext } from "../exec/kernels/compile.js";
import {
  ExpressionMemoryError,
  flatOf,
  isValidSlot,
  OutputArena,
  slotIndex,
  type Compiled,
} from "../exec/kernels/vectors.js";
import { RowExpressionHost } from "../exec/row-expr-host.js";
import type { ScalarExpr } from "../ir/ir.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import {
  MemoryAdmissionError,
  type Grant,
  type LentHoldings,
  type MemoryGovernor,
} from "../memory/governor.js";
import { pauseIfDue } from "../task.js";
import type { PhysicalType } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import { BATCH_ROWS, type Batch, type Selection, type Vector } from "../vector/vector.js";
import type { StatementImpl } from "../write/transaction.js";
import { ViewIndex } from "../write/view.js";
import type {
  EventBatch,
  InsertTarget,
  KeyedTarget,
  TriggerBatchPlan,
} from "./trigger-batch-plan.js";

/** Tests run bodies in small batches, or not in batches at all. */
export const triggerBatchTuning = { enabled: true, rows: BATCH_ROWS };
/** The fewest rows of a batch that is made smaller for want of memory. */
export const LEAST_BATCH_ROWS = 128;
/** Work done in batches since a test last reset it: none of it may grow with the rows. */
export const triggerBatchWork = { statements: 0, batches: 0, events: 0, writes: 0, fallbacks: 0 };

/** Captured bytes past which bodies run before the batch is full, at most a 64th of the cap. */
const CAPTURE_BYTES = 4 << 20;
const GROWTH_BYTES = 256 << 10;
/**
 * What must be free before a statement's first write, or an eighth of a small cap: most need no
 * more. A batch that runs out later was tried for nothing, and its rows stay in the memtable until
 * the next flush, so batches are not started where other work leaves less. What the writer itself
 * holds moves as the statement writes, and what a flush or a merge holds comes back: then what the
 * statement keeps is enough.
 */
const START_BYTES = 8 << 20;
/**
 * What it keeps of that from the start, or a 32nd of a small cap. The rest is for the statement's
 * own rows: held here and mostly unused, it made them run out.
 */
const KEPT_BYTES = 2 << 20;
/**
 * Rows a statement may change row by row because batches were refused memory. One row takes
 * milliseconds that way, and what fills the cap is mostly what every changed row keeps until the
 * transaction ends, batched or not: 60,000 rows took minutes to reach the same refusal.
 */
export const ROW_BY_ROW_ROWS = 1_024;
/** Matches one batch may hold: row positions are 16-bit. */
const MATCH_ROWS = 32_768;

class BatchRefusedError extends Error {
  constructor(reason: string) {
    super(`Trigger bodies run row by row: ${reason}`);
    this.name = "BatchRefusedError";
  }
}

/** A batch's own memory was not free: a smaller batch needs less. */
export class BatchMemoryError extends MemoryAdmissionError {
  constructor(memory: FreeMemory, label: string) {
    super(
      label,
      memory.refused,
      memory.unused,
      "needs memory that open cursors, live queries or other queries hold: close them or retry " +
        "once they finish, or change fewer rows at once",
    );
  }
}

function need<T>(value: T | null | undefined): T {
  if (value == null) throw new TypeError("Missing trigger batch state");
  return value;
}

/** Memory of its own, taken only when free: a refusal means the rows go one by one. */
class FreeMemory implements ByteCharge {
  /** What it was refused last, and what it had free then. */
  refused = 0;
  unused = 0;
  constructor(public grant: Grant | null) {}
  allocate(bytes: number): boolean {
    const { grant } = this;
    if (grant === null) return false;
    const free = grant.held - grant.allocated;
    const missing = bytes - free;
    if (missing > 0 && !grant.tryGrow(Math.max(missing, GROWTH_BYTES)) && !grant.tryGrow(missing)) {
      this.refused = bytes;
      this.unused = free;
      return false;
    }
    return grant.allocate(bytes);
  }
  free(bytes: number): void {
    this.grant?.free(bytes);
  }
  close(): void {
    const { grant } = this;
    this.grant = null;
    if (grant === null) return;
    if (grant.allocated > 0) grant.free(grant.allocated);
    grant.close();
  }
}

function powerOfTwo(atLeast: number, minimum: number): number {
  let size = minimum;
  while (size < atLeast) size *= 2;
  return size;
}

interface CompiledBody {
  readonly eventFilter: Compiled | null;
  readonly keyTuples: ReadonlyArray<readonly Compiled[]>;
  readonly filter: Compiled | null;
  readonly values: ReadonlyArray<Compiled | null>;
}

interface CompiledInsertTuple {
  readonly eventFilter: Compiled | null;
  readonly cells: readonly Compiled[];
}

interface CompiledTarget {
  readonly tuples: readonly CompiledInsertTuple[];
  readonly bodies: readonly CompiledBody[];
  readonly checks: readonly Compiled[];
  /** Event columns the target's own expressions do not read (nothing copies them). */
  readonly unused: ReadonlySet<number>;
}

/** Expressions compiled for batches of `capacity` rows, with their output buffers. */
interface Kernels {
  readonly capacity: number;
  readonly arena: OutputArena;
  readonly host: RowExpressionHost;
  readonly targets: ReadonlyMap<InsertTarget | KeyedTarget, CompiledTarget>;
}

interface Capture {
  readonly batch: EventBatch;
  readonly store: ColumnStore;
  readonly oldAt: readonly number[];
  readonly nextAt: readonly number[];
}

export interface TriggerBatchOptions {
  readonly plan: TriggerBatchPlan;
  readonly governor: MemoryGovernor;
  readonly label: string;
  readonly statementTime: bigint;
  /** What `nextval` and `currval` in a body work on. */
  readonly sequences: SequenceAccess | null;
  readonly sequenceSession: SequenceSession | null;
  readonly signal: AbortSignal;
  /** Whether what little is free will do: no other work holds memory, so the rest is the writer's
   * own and moves as the statement writes, or a flush or a merge will return it. */
  readonly memoryComing: () => boolean;
  /** Rows of a batch at most: a power of two. */
  readonly rows: number;
}

export class TriggerBatches implements TableRowTriggers {
  readonly #options: TriggerBatchOptions;
  readonly #memory: FreeMemory;
  readonly #captures = new Map<string, Capture>();
  readonly #events = new Map<string, EventBatch>();
  readonly #old = new Map<string, ReadonlySet<number>>();
  #statement: StatementImpl | null = null;
  #kernels: Kernels | null = null;
  #keys: KeyBatch | null = null;
  #running: Promise<void> | null = null;
  /** Raised for each batch of rows a sequence numbers: asked again with the same value, a kernel
   * answers what it answered. */
  readonly #sequenceAttempt = { value: 0 };

  /**
   * Null when its memory is not free at once. `anyway` starts with less than `START_BYTES` free:
   * what the statement needs may still fit, a try that runs out takes well under a second, and row
   * by row takes milliseconds for each row.
   */
  static start(options: TriggerBatchOptions, anyway = false): TriggerBatches | null {
    const { governor, label } = options;
    const admit = (bytes: number, share: number): Grant | null =>
      governor.tryAdmit({
        label,
        minimumBytes: Math.min(bytes, Math.floor(governor.capBytes / share)),
        spillable: true,
      });
    const probe = admit(START_BYTES, 8);
    probe?.close();
    if (probe === null && !options.memoryComing() && !anyway) return null;
    const grant = admit(KEPT_BYTES, 32);
    return grant === null ? null : new TriggerBatches(options, grant);
  }

  /**
   * As `start` with `anyway`, once other statements leave it what it keeps from the start: the
   * wait is about as long as one of them, and row by row would wait for its root as well. `lent`
   * is what the statement's writer holds meanwhile; the statement itself holds nothing yet. A
   * wait nothing can end is refused (53200).
   */
  static async startLater(
    options: TriggerBatchOptions,
    lent: () => LentHoldings,
  ): Promise<TriggerBatches> {
    const { governor, label, signal } = options;
    const bytes = Math.min(KEPT_BYTES, Math.floor(governor.capBytes / 32));
    const [grant] = await governor.admitGroup({
      label,
      grants: [{ label, minimumBytes: bytes, spillable: true }],
      signal,
      holdings: () => ({ grants: [], lent: lent() }),
    });
    return new TriggerBatches(options, need(grant));
  }

  private constructor(options: TriggerBatchOptions, grant: Grant) {
    this.#options = options;
    this.#memory = new FreeMemory(grant);
    for (const batch of options.plan.events) {
      const key = `${String(batch.tableId)}:${batch.event}`;
      this.#events.set(key, batch);
      this.#old.set(key, new Set(batch.old));
    }
    triggerBatchWork.statements++;
  }

  #noMemory(): BatchMemoryError {
    return new BatchMemoryError(this.#memory, this.#options.label);
  }

  attach(statement: StatementImpl): void {
    this.#statement = statement;
  }

  get grants(): readonly Grant[] {
    return this.#memory.grant === null ? [] : [this.#memory.grant];
  }

  oldColumns(tableId: number, event: TriggerEvent): ReadonlySet<number> | null {
    return this.#old.get(`${String(tableId)}:${event}`) ?? null;
  }

  get actions(): ReferentialActions | null {
    return this.#options.plan.actions;
  }

  get pending(): boolean {
    for (const { store } of this.#captures.values()) if (store.rows > 0) return true;
    return false;
  }

  get due(): boolean {
    if (this.#running !== null) return false;
    const most = Math.min(CAPTURE_BYTES, this.#options.governor.capBytes / 64);
    for (const { store } of this.#captures.values())
      if (store.rows >= this.#options.rows || store.retainedBytes > most) return true;
    return false;
  }

  capture(
    tableId: number,
    event: TriggerEvent,
    old: readonly Vector[] | null,
    next: readonly Vector[] | null,
    rows: Uint16Array | null,
    count: number,
  ): void {
    const key = `${String(tableId)}:${event}`;
    const batch = this.#events.get(key);
    if (batch === undefined || count === 0) return;
    let capture = this.#captures.get(key);
    if (capture === undefined) {
      const columns = need(this.#statement?.catalog.table(tableId)).columns;
      const at = (id: number) => columns.findIndex((column) => column.id === id);
      capture = {
        batch,
        store: new ColumnStore(batch.types, this.#memory, { chunkRows: this.#options.rows }),
        oldAt: batch.old.map(at),
        nextAt: batch.next.map(at),
      };
      this.#captures.set(key, capture);
    }
    const vectors = [
      ...capture.oldAt.map((at) => need(old?.[at])),
      ...capture.nextAt.map((at) => need(next?.[at])),
    ];
    if (capture.store.append(vectors, rows, 0, count) !== count) throw this.#noMemory();
  }

  /** Runs every body for the rows captured so far. */
  async run(): Promise<void> {
    // The bodies' own writes come back here: they fire nothing (`triggerBatchPlan`).
    if (this.#running !== null) return;
    const running = this.#runBodies();
    this.#running = running;
    try {
      await running;
    } catch (error) {
      throw error instanceof ExpressionMemoryError ? this.#noMemory() : error;
    } finally {
      this.#running = null;
    }
  }

  async #runBodies(): Promise<void> {
    for (const { batch, store } of this.#captures.values()) {
      for (let k = 0; k * store.chunkRows < store.rows; k++) {
        const count = Math.min(store.chunkRows, store.rows - k * store.chunkRows);
        const events = batch.types.map((_, c) => store.chunk(c, k));
        triggerBatchWork.batches++;
        triggerBatchWork.events += count;
        for (const target of batch.targets) {
          this.#options.signal.throwIfAborted();
          const kernels = this.#compile(count);
          const compiled = need(kernels.targets.get(target));
          if (target.kind === "insert")
            await this.#insert(target, compiled, kernels, events, count);
          else await this.#keyed(target, compiled, kernels, batch, events, count);
          kernels.arena.retireVarlen();
        }
      }
      store.reset(true);
    }
  }

  /** After the statement ended or was rolled back; waits for a batch that was under way. */
  async close(): Promise<void> {
    await this.#running?.catch(() => undefined);
    for (const { store } of this.#captures.values()) store.close();
    this.#captures.clear();
    this.#keys?.close();
    this.#keys = null;
    this.#kernels?.arena.close();
    this.#kernels = null;
    this.#memory.close();
    this.#statement = null;
  }

  #compile(rows: number): Kernels {
    if (this.#kernels !== null && rows <= this.#kernels.capacity) return this.#kernels;
    this.#kernels?.arena.close();
    this.#kernels = null;
    const capacity = powerOfTwo(rows, 16);
    const arena = new OutputArena(this.#memory, capacity);
    const host = new RowExpressionHost(arena, { signal: this.#options.signal });
    const params = {
      slots: [clockParameter({ kind: "timestamp", zoned: true }, this.#options.statementTime)],
    };
    const targets = new Map<InsertTarget | KeyedTarget, CompiledTarget>();
    for (const batch of this.#options.plan.events)
      for (const target of batch.targets) {
        const typeOf = (id: number): PhysicalType =>
          need(target.table.columns.find((column) => column.id === id)).type;
        const input =
          target.kind === "insert"
            ? batch.types
            : [...batch.types, ...target.fixed.map(typeOf), ...target.state.map(typeOf)];
        const used = new Set<number>();
        const context: CompileContext = {
          arena,
          params,
          input,
          sequences: this.#options.sequences,
          sequenceSession: this.#options.sequenceSession,
          sequenceAttempt: this.#sequenceAttempt,
        };
        const compile = (expr: ScalarExpr): Compiled => compileExpr(expr, context);
        const row = (expr: ScalarExpr): Compiled => {
          eventColumns(expr, batch.types.length, used);
          return compile(expr);
        };
        const optional = <T>(expr: ScalarExpr | null, use: (expr: ScalarExpr) => T): T | null =>
          expr === null ? null : use(expr);
        targets.set(target, {
          tuples:
            target.kind === "insert"
              ? target.tuples.map((tuple) => ({
                  eventFilter: optional(tuple.eventFilter, compile),
                  cells: tuple.cells.map(compile),
                }))
              : [],
          bodies:
            target.kind === "insert"
              ? []
              : target.bodies.map((body) => ({
                  eventFilter: optional(body.eventFilter, compile),
                  keyTuples: body.keyTuples.map((tuple) => tuple.map(compile)),
                  filter: optional(body.filter, row),
                  values: body.values.map((value) => optional(value, row)),
                })),
          checks: target.kind === "insert" ? [] : target.checks.map(row),
          unused: new Set(batch.types.map((_, c) => c).filter((c) => !used.has(c))),
        });
      }
    this.#kernels = { capacity, arena, host, targets };
    return this.#kernels;
  }

  /** Synchronous unless an expression needs the cooperative host (JSON, concatenation). */
  #evaluate(
    kernels: Kernels,
    kernel: Compiled,
    batch: Batch,
    rows: Selection | null,
  ): Vector | Promise<Vector> {
    return kernels.host.nodeCount === 0
      ? kernel.evaluate(batch, rows)
      : kernels.host.evalAsync(() => kernel.evaluate(batch, rows));
  }

  /** `#evaluate`, waiting where a sequence must first store that its values are taken. */
  async #numbered(
    kernels: Kernels,
    kernel: Compiled,
    batch: Batch,
    rows: Selection | null,
  ): Promise<Vector> {
    for (;;) {
      this.#options.signal.throwIfAborted();
      try {
        return await this.#evaluate(kernels, kernel, batch, rows);
      } catch (error) {
        if (!(error instanceof PendingSequenceError)) throw error;
        await error.wait;
      }
    }
  }

  /** The rows of `batch` (within `rows`) where `kernel` is true. */
  async #matching(
    kernels: Kernels,
    kernel: Compiled,
    batch: Batch,
    rows: Selection | null,
  ): Promise<Selection> {
    return trueRows(await this.#evaluate(kernels, kernel, batch, rows), batch.length, rows);
  }

  async #insert(
    target: InsertTarget,
    compiled: CompiledTarget,
    kernels: Kernels,
    events: readonly Vector[],
    count: number,
  ): Promise<void> {
    const statement = need(this.#statement);
    const batch: Batch = { length: count, selection: null, columns: events };
    const { ordered } = target;
    const writer = statement.table(target.table.id);
    const write = async (
      columns: readonly Vector[],
      length: number,
      selection: Selection | null = null,
    ): Promise<void> => {
      triggerBatchWork.writes++;
      await writer.insert({ length, selection, columns }, null);
    };
    const [only] = compiled.tuples;
    if (only !== undefined && compiled.tuples.length === 1) {
      const active =
        only.eventFilter === null
          ? null
          : await this.#matching(kernels, only.eventFilter, batch, null);
      if (active !== null && active.count === 0) return;
      this.#sequenceAttempt.value++;
      const columns: Vector[] = [];
      for (const [at, cell] of only.cells.entries())
        columns[at] = await this.#numbered(kernels, cell, batch, active);
      await write(columns, count, active);
      return;
    }
    const tuples: Vector[][] = [];
    const masks: Array<Uint8Array | null> = [];
    this.#sequenceAttempt.value++;
    for (const tuple of compiled.tuples) {
      const active =
        tuple.eventFilter === null
          ? null
          : await this.#matching(kernels, tuple.eventFilter, batch, null);
      let mask: Uint8Array | null = null;
      if (active !== null) {
        mask = new Uint8Array(count);
        for (let i = 0; i < active.count; i++) mask[active.rows[i] ?? 0] = 1;
      }
      masks.push(mask);
      const columns: Vector[] = [];
      if (active === null || active.count > 0) {
        for (const [at, cell] of tuple.cells.entries())
          if (!ordered.has(at)) columns[at] = await this.#numbered(kernels, cell, batch, active);
      }
      tuples.push(columns);
    }
    // Several rows per event: event by event, each event's in the order its bodies insert them.
    const rows = new ColumnStore(
      target.table.columns.map((column) => column.type),
      this.#memory,
      { chunkRows: powerOfTwo(Math.min(BATCH_ROWS, count * tuples.length), 16) },
    );
    try {
      const one = { rows: new Uint16Array(1), count: 1 };
      for (let row = 0; row < count; row++)
        for (const [k, columns] of tuples.entries()) {
          const mask = masks[k];
          if (mask?.[row] === 0) continue;
          one.rows[0] = row;
          if (ordered.size > 0) this.#sequenceAttempt.value++;
          for (const at of ordered)
            columns[at] = await this.#numbered(
              kernels,
              need(compiled.tuples[k]?.cells[at]),
              batch,
              one,
            );
          if (rows.append(columns, null, row, 1) !== 1) throw this.#noMemory();
          if (rows.rows < rows.chunkRows) continue;
          await write(rows.vectors(), rows.rows);
          rows.reset(true);
        }
      if (rows.rows > 0) await write(rows.vectors(), rows.rows);
    } finally {
      rows.close();
    }
  }

  async #keyed(
    target: KeyedTarget,
    compiled: CompiledTarget,
    kernels: Kernels,
    batch: EventBatch,
    events: readonly Vector[],
    count: number,
  ): Promise<void> {
    const statement = need(this.#statement);
    const { signal } = this.#options;
    const pin = statement.readOwn();
    const stores: ColumnStore[] = [];
    const storeOf = (
      types: readonly PhysicalType[],
      rows: number,
      skipped?: ReadonlySet<number>,
    ): ColumnStore => {
      const store = new ColumnStore(types, this.#memory, {
        chunkRows: powerOfTwo(rows, 16),
        ...(skipped === undefined ? {} : { skipped }),
      });
      stores.push(store);
      return store;
    };
    let scratch = 0;
    try {
      const view = pin.internalTable(target.table.id);
      const found = await this.#matches(target, compiled, kernels, view, events, count);
      if (found.rows.length === 0) return;
      const matches = found.rows.length;
      // The lists below: at most nine numbers per match.
      if (!this.#memory.allocate(72 * matches)) throw this.#noMemory();
      scratch = 72 * matches;

      // Each distinct target row is a slot.
      const slotOf = new Map<number, number>();
      const locators: number[] = [];
      const slots = Int32Array.from(found.locators, (locator) => {
        let slot = slotOf.get(locator);
        if (slot === undefined) {
          slot = locators.length;
          slotOf.set(locator, slot);
          locators.push(locator);
        }
        return slot;
      });
      const typeOf = (id: number): PhysicalType =>
        need(target.table.columns.find((column) => column.id === id)).type;
      const fixedTypes = target.fixed.map(typeOf);
      const stateTypes = target.state.map(typeOf);
      const fixed = storeOf(fixedTypes, locators.length);
      // Rows are only ever added: one per target, then one per update.
      const state = storeOf(stateTypes, locators.length + matches);
      if (target.fixed.length + target.state.length > 0) {
        const read = new Set([...target.fixed, ...target.state]);
        const position = (id: number) =>
          target.table.columns.findIndex((column) => column.id === id);
        const variable = [...fixedTypes, ...stateTypes].some(
          ({ kind }) => kind === "text" || kind === "bytes" || kind === "json" || kind === "array",
        );
        const step = variable ? 256 : BATCH_ROWS;
        for (let from = 0; from < locators.length; from += step) {
          const ids = locators.slice(from, from + step).map((locator) => view.rowId(locator));
          const old = await statement.readRowColumns(view, ids, read);
          signal.throwIfAborted();
          for (const [store, columns] of [
            [fixed, target.fixed],
            [state, target.state],
          ] as const)
            if (
              store.append(
                columns.map((id) => need(old[position(id)])),
                null,
                0,
                ids.length,
              ) !== ids.length
            )
              throw this.#noMemory();
        }
      }

      /** Per slot: its current row in `state`, the last event that wrote it, whether it is gone. */
      const at = Int32Array.from(locators, (_, slot) => slot);
      const last = new Int32Array(locators.length).fill(-1);
      const gone = new Uint8Array(locators.length);

      // Events by wave: the k-th event of its target, in event order.
      const seen = new Int32Array(locators.length);
      const waves: number[] = [];
      const waveOf = Int32Array.from(slots, (slot) => {
        const wave = seen[slot] ?? 0;
        seen[slot] = wave + 1;
        waves[wave] = (waves[wave] ?? 0) + 1;
        return wave;
      });
      const starts = new Int32Array(waves.length + 1);
      for (const [wave, size] of waves.entries()) starts[wave + 1] = (starts[wave] ?? 0) + size;
      const next = starts.slice();
      const ordered = new Int32Array(matches);
      for (let e = 0; e < matches; e++) {
        const wave = waveOf[e] ?? 0;
        const place = next[wave] ?? 0;
        ordered[place] = e;
        next[wave] = place + 1;
      }

      const capacity = Math.min(
        kernels.capacity,
        powerOfTwo(
          waves.reduce((most, size) => Math.max(most, size), 0),
          16,
        ),
      );
      const eventRows = storeOf(batch.types, capacity, compiled.unused);
      const fixedRows = storeOf(fixedTypes, capacity);
      const stateRows = storeOf(stateTypes, capacity);
      const readsEvents = compiled.unused.size < batch.types.length;
      const stateColumns = target.state.map((_, c) => c);
      const ids = new Int32Array(capacity);
      const eventIds = new Int32Array(capacity);
      const slotIds = new Int32Array(capacity);
      const stateIds = new Int32Array(capacity);

      const apply = async (body: number, length: number): Promise<void> => {
        const kernelsOf = need(compiled.bodies[body]);
        const { kind } = need(target.bodies[body]);
        for (let i = 0; i < length; i++) {
          const e = ids[i] ?? 0;
          const slot = slots[e] ?? 0;
          eventIds[i] = found.rows[e] ?? 0;
          slotIds[i] = slot;
          stateIds[i] = at[slot] ?? 0;
        }
        let rows: Selection | null = null;
        let columns: Vector[] = [];
        const load = (store: ColumnStore, taken: number): Vector[] => {
          if (taken !== length) throw this.#noMemory();
          return store.types.map((_, c) => store.chunkVector(c, 0));
        };
        if (kernelsOf.filter !== null || kind === "update") {
          let input = events;
          if (readsEvents && !(length === count && isSequence(eventIds, length))) {
            eventRows.reset(true);
            input = load(eventRows, eventRows.append(events, eventIds, 0, length));
          }
          columns = [...input];
          if (fixedTypes.length > 0) {
            fixedRows.reset(true);
            const vectors = fixedTypes.map((_, c) => fixed.chunk(c, 0));
            columns = columns.concat(
              load(fixedRows, fixedRows.append(vectors, slotIds, 0, length)),
            );
          }
          if (stateTypes.length > 0) {
            stateRows.reset(true);
            columns = columns.concat(
              load(stateRows, stateRows.appendFrom(state, stateColumns, stateIds, 0, length)),
            );
          }
        }
        const input: Batch = { length, selection: null, columns };
        if (kernelsOf.filter !== null) {
          const result = this.#evaluate(kernels, kernelsOf.filter, input, null);
          rows = trueRows(result instanceof Promise ? await result : result, length, null);
          if (rows.count === 0) return;
        }
        const written = rows?.count ?? length;
        const row = (k: number) => (rows === null ? k : (rows.rows[k] ?? 0));
        if (kind === "delete") {
          for (let k = 0; k < written; k++) {
            const slot = slotIds[row(k)] ?? 0;
            gone[slot] = 1;
            last[slot] = ids[row(k)] ?? 0;
          }
          return;
        }
        const base = batch.types.length + fixedTypes.length;
        const after = columns.slice();
        for (const [c, kernel] of kernelsOf.values.entries()) {
          if (kernel === null) continue;
          const value = this.#evaluate(kernels, kernel, input, rows);
          const vector = value instanceof Promise ? await value : value;
          after[base + c] = vector;
          const column = need(target.table.columns.find(({ id }) => id === target.state[c]));
          if (!column.nullable)
            for (let k = 0; k < written; k++)
              if (!isValidSlot(vector, row(k))) throw new BatchRefusedError("a null value");
        }
        for (const check of compiled.checks) {
          const value = this.#evaluate(
            kernels,
            check,
            { length, selection: null, columns: after },
            rows,
          );
          const vector = value instanceof Promise ? await value : value;
          for (let k = 0; k < written; k++)
            if (isFalse(vector, row(k))) throw new BatchRefusedError("a failed check");
        }
        const first = state.rows;
        if (state.append(after.slice(base), rows?.rows ?? null, 0, written) !== written)
          throw this.#noMemory();
        for (let k = 0; k < written; k++) {
          const slot = slotIds[row(k)] ?? 0;
          at[slot] = first + k;
          last[slot] = ids[row(k)] ?? 0;
        }
      };

      const several = target.bodies.length > 1;
      for (let wave = 0; wave < waves.length; wave++) {
        const from = starts[wave] ?? 0;
        const to = starts[wave + 1] ?? 0;
        for (let body = 0; body < target.bodies.length; body++) {
          let length = 0;
          for (let place = from; place < to; place++) {
            const e = ordered[place] ?? 0;
            if (several && found.bodies[e] !== body) continue;
            if (gone[slots[e] ?? 0] === 1) continue;
            ids[length++] = e;
            if (length < capacity) continue;
            await apply(body, length);
            length = 0;
          }
          if (length > 0) await apply(body, length);
        }
        if (kernels.host.nodeCount > 0) kernels.arena.retireVarlen();
        const pause = pauseIfDue({ signal });
        if (pause !== undefined) await pause;
      }

      // One write per target, in the order of the last event that wrote each.
      const touched = locators.map((_, slot) => slot).filter((slot) => (last[slot] ?? -1) >= 0);
      touched.sort((a, b) => (last[a] ?? 0) - (last[b] ?? 0));
      const updated = touched.filter((slot) => gone[slot] === 0);
      const deleted = touched.filter((slot) => gone[slot] === 1);
      const options = { inputView: pin, uniqueTargets: true };
      const locatorsOf = (part: readonly number[]): Vector => ({
        form: "flat",
        type: { kind: "locator", tableId: target.table.id },
        length: part.length,
        validity: null,
        data: { layout: "f64", values: Float64Array.from(part, (slot) => locators[slot] ?? 0) },
      });
      if (updated.length > 0) {
        const writer = statement.table(target.table.id, { ...options, assigned: target.state });
        const rows = storeOf(stateTypes, Math.min(BATCH_ROWS, updated.length));
        for (let from = 0; from < updated.length; from += BATCH_ROWS) {
          const part = updated.slice(from, from + BATCH_ROWS);
          rows.reset(true);
          const final = Int32Array.from(part, (slot) => at[slot] ?? 0);
          if (rows.appendFrom(state, stateColumns, final, 0, part.length) !== part.length)
            throw this.#noMemory();
          triggerBatchWork.writes++;
          await writer.update(
            {
              length: part.length,
              selection: null,
              columns: [locatorsOf(part), ...rows.vectors()],
            },
            null,
          );
        }
      }
      for (let from = 0; from < deleted.length; from += BATCH_ROWS) {
        const part = deleted.slice(from, from + BATCH_ROWS);
        triggerBatchWork.writes++;
        await statement
          .table(target.table.id, options)
          .delete({ length: part.length, selection: null, columns: [locatorsOf(part)] }, null);
      }
    } finally {
      for (const store of stores) store.close();
      if (scratch > 0) this.#memory.free(scratch);
      pin.release();
    }
  }

  /** Every (event, body, target row), by event, then by body in firing order. */
  async #matches(
    target: KeyedTarget,
    compiled: CompiledTarget,
    kernels: Kernels,
    view: ConstructorParameters<typeof ViewIndex>[1],
    events: readonly Vector[],
    count: number,
  ): Promise<{ readonly rows: number[]; readonly bodies: number[]; readonly locators: number[] }> {
    const rows: number[] = [];
    const bodies: number[] = [];
    const locators: number[] = [];
    const out = { probes: new Int32Array(1024), locators: new Float64Array(1024), count: 0 };
    const batch: Batch = { length: count, selection: null, columns: events };
    this.#keys ??= new KeyBatch(this.#memory);
    const keys = this.#keys;
    let anyMultiTuple = false;
    for (const [at, body] of target.bodies.entries()) {
      const kernel = need(compiled.bodies[at]);
      const active =
        kernel.eventFilter === null
          ? null
          : await this.#matching(kernels, kernel.eventFilter, batch, null);
      if (active?.count === 0) continue;
      const index = new ViewIndex(body.index, view);
      const total = active?.count ?? count;
      if (kernel.keyTuples.length > 1) anyMultiTuple = true;
      for (const tuple of kernel.keyTuples) {
        const columns = [];
        for (const key of tuple)
          columns.push({
            vector: await this.#evaluate(kernels, key, batch, active),
            direction: "asc" as const,
            nulls: "last" as const,
          });
        for (let from = 0; from < total;) {
          const encoded = encodeKeyBatch(
            "equality",
            columns,
            { length: count, selection: active },
            keys,
            from,
          );
          if (encoded.encoded === 0) throw this.#noMemory();
          let probe = await index.probe(keys, out);
          for (;;) {
            for (let m = 0; m < out.count; m++) {
              const k = from + (out.probes[m] ?? 0);
              rows.push(active === null ? k : (active.rows[k] ?? 0));
              bodies.push(at);
              locators.push(out.locators[m] ?? 0);
            }
            if (rows.length > MATCH_ROWS) throw new BatchRefusedError("too many target rows");
            if (probe.done) break;
            probe = await index.probe(keys, out, probe.resume);
          }
          from += encoded.encoded;
          const pause = pauseIfDue({ signal: this.#options.signal });
          if (pause !== undefined) await pause;
        }
      }
    }
    if (target.bodies.length === 1 && !anyMultiTuple) return { rows, bodies, locators };
    const order = rows.map((_, k) => k);
    order.sort(
      (a, b) =>
        (rows[a] ?? 0) - (rows[b] ?? 0) ||
        (bodies[a] ?? 0) - (bodies[b] ?? 0) ||
        (anyMultiTuple ? (locators[a] ?? 0) - (locators[b] ?? 0) : 0) ||
        a - b,
    );
    if (!anyMultiTuple) {
      const pick = (values: readonly number[]) => order.map((k) => values[k] ?? 0);
      return { rows: pick(rows), bodies: pick(bodies), locators: pick(locators) };
    }
    // Deduplicate identical (eventRow, body, locator) triples from multi-key probes (e.g. IN / OR).
    const dedupRows: number[] = [];
    const dedupBodies: number[] = [];
    const dedupLocators: number[] = [];
    let prevRow = -1,
      prevBody = -1,
      prevLoc = -1;
    for (const k of order) {
      const r = rows[k] ?? 0;
      const b = bodies[k] ?? 0;
      const l = locators[k] ?? 0;
      if (r === prevRow && b === prevBody && l === prevLoc) continue;
      prevRow = r;
      prevBody = b;
      prevLoc = l;
      dedupRows.push(r);
      dedupBodies.push(b);
      dedupLocators.push(l);
    }
    return { rows: dedupRows, bodies: dedupBodies, locators: dedupLocators };
  }
}

/** Adds the event columns `expr` reads (those below `width`) to `out`. */
function eventColumns(expr: unknown, width: number, out: Set<number>): void {
  if (Array.isArray(expr)) {
    for (const item of expr) eventColumns(item, width, out);
    return;
  }
  if (expr === null || typeof expr !== "object" || ArrayBuffer.isView(expr)) return;
  const node = expr as { readonly op?: unknown; readonly index?: unknown };
  if (node.op === "literal") return;
  if (node.op === "column" && typeof node.index === "number") {
    if (node.index < width) out.add(node.index);
    return;
  }
  for (const child of Object.values(expr)) eventColumns(child, width, out);
}

function isSequence(ids: Int32Array, length: number): boolean {
  for (let k = 0; k < length; k++) if (ids[k] !== k) return false;
  return true;
}

function isFalse(vector: Vector, row: number): boolean {
  if (!isValidSlot(vector, row)) return false;
  const { data } = flatOf(vector);
  if (data.layout !== "bool") throw new TypeError("A condition is not BOOLEAN");
  return data.values[slotIndex(vector, row)] === 0;
}

function trueRows(vector: Vector, length: number, rows: Selection | null): Selection {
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
