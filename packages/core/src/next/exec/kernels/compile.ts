/**
 * Compiles an IR scalar expression (ir/ir.ts `ScalarExpr`) into a tree of prebuilt kernels
 * (no code generation). One compiled tree serves one pipeline instance: its output buffers are
 * allocated here, once, from the context's arena (a grant), and reused for every batch.
 *
 * - Columns return the input batch's own vector (no copy). Literals and parameters are constants;
 *   parameter slots are read at evaluation time from `context.params`, so a plan compiled once
 *   serves every execution that binds new values into the same slots.
 * - Function names and overloads are ir/functions.ts's; bindings.ts maps each overload to
 *   a kernel or a refusal. Anything else is `UnsupportedPlanError` here, never a wrong answer
 *   later.
 */
import { compileFtsMatch } from "./fts.js";
import { compileLike } from "./like.js";
import { compileBoundedTextcat, compileConcat, textcatOperands } from "./concat.js";
import {
  KEEP_ERROR,
  KEEP_VALUE,
  LEFT_FOLD,
  VOLATILE_FUNCTIONS,
  VOLATILE_OR_SEQUENCE_FUNCTIONS,
} from "../../ir/functions.js";
import { boundedTextcat, isOwnJsonExpression } from "../../ir/json-expression.js";
import { identity } from "../../ir/join-range.js";
import { compileIntervalExtract } from "./interval-extract.js";
import { compileCalendarAdd } from "./calendar-add.js";
import type { ScalarExpr } from "../../ir/ir.js";
import type { PhysicalType } from "../../types.js";
import type { MaybePromise } from "../../access/key-index.js";
import { SequenceExhaustedError, type SequenceAccess } from "../../access/write-path.js";
import { samePhysicalType } from "../../types.js";
import { int64At } from "../../vector/int64.js";
import {
  allocateFlat,
  coefficientAt,
  scaleAt,
  specialAt,
  type Batch,
  type FlatVector,
  type Int64Values,
  type Selection,
  type Vector,
} from "../../vector/vector.js";
import { decodeUtf8 } from "../../vector/varlen.js";
import { UnsupportedPlanError } from "../errors.js";
import type { SequenceSession } from "../executor.js";
import { compileArithmetic, compileNegate, type ArithOp } from "./arith.js";
import { bindCall } from "./bindings.js";
import { compileCase, compileCoalesce } from "./case.js";
import { compileFold } from "./fold.js";
import { compileIntervalArithmetic } from "./interval-arithmetic.js";
import { compileTimeArithmetic } from "./time-arithmetic.js";
import { compileTemporalSubtract } from "./temporal-subtract.js";
import { compileDateTrunc } from "./date-trunc.js";
import { compileJson, jsonHostOf } from "./json.js";
import { compileRegex } from "./regex.js";
import { compileJsonEdit } from "./json-edit.js";
import { compileJsonInspect } from "./json-inspect.js";
import { compileSqlJson } from "./sql-json.js";
import { compileArray } from "./array.js";
import { compileArrayInspect } from "./array-inspect.js";
import { compileKept, compileRaiseKept } from "./kept-errors.js";
import { compileMath } from "./math.js";
import { compileNumericRound } from "./round.js";
import {
  compileCalendarMonthIndex,
  compileTemporalExtract,
  compileTemporalFunction,
  parseCalendarMonthUnit,
} from "./temporal-functions.js";
import { compileExtremum, compileText } from "./text.js";
import { compileCast } from "./cast.js";
import { compileCompare, compileDistinctFrom } from "./compare.js";
import { compileInList, compileJunction, compileNot, compileTest } from "./logic.js";
import {
  flatOf,
  isValidSlot,
  retyped,
  slotOf,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

/** Parameter slot values, filled per execution (`BoundParameters.slots` plus init plans and clock). */
export interface ParameterSlots {
  slots: readonly FlatVector[];
  /** Unresolved lazy initPlan slots; reading one throws `DeferredInitPlanError` to run on demand. */
  pendingInitSlots?: ReadonlySet<number>;
}

/** Raised by `ParamNode` on first evaluation of a lazily scheduled initPlan slot. */
export class DeferredInitPlanError extends Error {
  constructor(readonly slot: number) {
    super(`Deferred initPlan slot ${String(slot)}`);
    this.name = "DeferredInitPlanError";
  }
}

/** Raised by `nextval` when a sequence block reservation waits for log queue drain. */
export class PendingSequenceError extends Error {
  constructor(readonly wait: Promise<void>) {
    super("Pending sequence reservation");
    this.name = "PendingSequenceError";
  }
}

export interface CompileContext {
  /** The execution owns every helper operator's cancellation and pending borrow fence,
   * including sort/join keys and recursive steps, not only top-level relational stages. */
  readonly ownOperator?: (operator: {
    abort(reason: unknown): void;
    readonly closed: MaybePromise<void>;
  }) => void;
  readonly arena: OutputArena;
  readonly params: ParameterSlots;
  /** Types of the input's columns, by position. */
  readonly input: readonly PhysicalType[];
  /** Prepared-plan overload decisions only; compiled buffers remain instance-local. */
  readonly resolveCall?: CallResolver;
  /** Resolves a lazily scheduled initPlan parameter slot on first evaluation. */
  readonly resolveInitPlan?: (slot: number) => Promise<void>;
  /** Sequence allocator for `nextval` (owner wires read-only guard on query-only paths). */
  readonly sequences?: SequenceAccess | null;
  /** Session state for `currval` and recording `nextval` results. */
  readonly sequenceSession?: SequenceSession | null;
  /** Records the durability LSN of any reserved sequence block on the current execution. */
  readonly recordSequenceLsn?: (lsn: number) => void;
  /** Monotonic per-batch/per-row attempt id so async retries never double-advance completed sequence calls. */
  readonly sequenceAttempt?: { value: number };
  /** True once the consumer takes no more rows (a met LIMIT): no expression runs for a later row,
   * so none of its errors or sequence steps happen. Only for a stage whose output streams there. */
  readonly stopped?: () => boolean;
  /** True only during `measureCompilerBuffers()` sizing probes. */
  readonly measuring?: boolean;
}

function walkSequenceCalls(expr: ScalarExpr, counts: { total: number; nextval: number }): void {
  switch (expr.op) {
    case "column":
    case "literal":
    case "param":
      return;
    case "cast":
      walkSequenceCalls(expr.input, counts);
      return;
    case "not":
    case "isNull":
      walkSequenceCalls(expr.arg, counts);
      return;
    case "compare":
    case "distinctFrom":
      walkSequenceCalls(expr.left, counts);
      walkSequenceCalls(expr.right, counts);
      return;
    case "like":
      walkSequenceCalls(expr.arg, counts);
      walkSequenceCalls(expr.pattern, counts);
      return;
    case "and":
    case "or":
      for (const arg of expr.args) walkSequenceCalls(arg, counts);
      return;
    case "inList":
      walkSequenceCalls(expr.arg, counts);
      for (const item of expr.list) walkSequenceCalls(item, counts);
      return;
    case "case":
      for (const branch of expr.branches) {
        walkSequenceCalls(branch.when, counts);
        walkSequenceCalls(branch.then, counts);
      }
      if (expr.otherwise !== null) walkSequenceCalls(expr.otherwise, counts);
      return;
    case "call":
      if (expr.fn === "nextval" || expr.fn === "currval") {
        counts.total += 1;
        if (expr.fn === "nextval") counts.nextval += 1;
      }
      for (const arg of expr.args) walkSequenceCalls(arg, counts);
      return;
  }
}

const sequenceCallCache = new WeakMap<
  object,
  { readonly total: number; readonly nextval: number }
>();

function sequenceCountsOf(exprs: ScalarExpr | readonly ScalarExpr[]): {
  readonly total: number;
  readonly nextval: number;
} {
  const cached = sequenceCallCache.get(exprs);
  if (cached !== undefined) return cached;
  const counts = { total: 0, nextval: 0 };
  if ("op" in exprs) walkSequenceCalls(exprs, counts);
  else for (const expr of exprs) walkSequenceCalls(expr, counts);
  sequenceCallCache.set(exprs, counts);
  return counts;
}

/** Counts `nextval` / `currval` calls across one or more scalar expressions. */
export function countSequenceCalls(exprs: ScalarExpr | readonly ScalarExpr[]): number {
  return sequenceCountsOf(exprs).total;
}

/** Returns true if any expression calls `nextval`. */
export function hasNextvalCall(exprs: ScalarExpr | readonly ScalarExpr[]): boolean {
  return sequenceCountsOf(exprs).nextval > 0;
}

export type CallResolver = (
  fn: string,
  args: readonly PhysicalType[],
) => ReturnType<typeof bindCall>;

class ColumnNode implements Compiled {
  constructor(
    readonly type: PhysicalType,
    readonly index: number,
  ) {}
  evaluate(batch: Batch): Vector {
    const column = batch.columns[this.index];
    if (column === undefined) throw new RangeError(`The batch has no column ${String(this.index)}`);
    return column;
  }
}

class RetypeNode implements Compiled {
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
  ) {}
  evaluate(batch: Batch, rows: Selection | null): Vector {
    return retyped(this.input.evaluate(batch, rows), this.type);
  }
}

class ConstantNode implements Compiled {
  readonly #vector: { form: "constant"; type: PhysicalType; length: number; value: FlatVector };
  constructor(
    readonly type: PhysicalType,
    value: FlatVector,
  ) {
    this.#vector = { form: "constant", type, length: 0, value };
  }
  evaluate(batch: Batch): Vector {
    this.#vector.length = batch.length;
    return this.#vector;
  }
}

/**
 * An expression that two places of one evaluation read: computed for the first (`evaluate`), and
 * given to the second as it is (`again`, asked for some of the same rows). Computed for each, a
 * volatile expression would give them different values, and one that a slice stops (row-expr-host.ts)
 * would drop the result for the one's rows whenever the other's were asked for, without end.
 */
class OnceNode implements Compiled {
  #value: Vector | null = null;
  readonly again: Compiled;
  constructor(readonly inner: Compiled) {
    this.again = {
      type: inner.type,
      evaluate: () => {
        const value = this.#value;
        if (value === null) throw new Error("An expression was read again before it was computed");
        return value;
      },
    };
  }
  get type(): PhysicalType {
    return this.inner.type;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    return (this.#value = this.inner.evaluate(batch, rows));
  }
}

/** One row, for an expression that reads no column. */
const ONE_ROW: Batch = { length: 1, columns: [], selection: null };

/**
 * An expression over constants and parameters, such as `CAST($1 AS TIMESTAMPTZ)`: evaluated for
 * one row of a batch instead of every row. A batch without rows evaluates nothing, so an error in
 * it stays hidden there, as in PostgreSQL.
 */
class SingleNode implements Compiled {
  readonly #vector: { form: "constant"; type: PhysicalType; length: number; value: FlatVector };
  constructor(readonly inner: Compiled) {
    this.#vector = {
      form: "constant",
      type: inner.type,
      length: 0,
      value: allocateFlat(inner.type, 1),
    };
  }
  get type(): PhysicalType {
    return this.inner.type;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    if ((rows?.count ?? batch.length) <= 1) return this.inner.evaluate(batch, rows);
    this.#vector.value = flatOf(this.inner.evaluate(ONE_ROW, null));
    this.#vector.length = batch.length;
    return this.#vector;
  }
}

/** Results held in fixed-width buffers a node reuses, never in charged per-batch ones. */
const SINGLE_KINDS: ReadonlySet<PhysicalType["kind"]> = new Set([
  "bool",
  "int32",
  "int64",
  "float32",
  "float64",
  "decimal",
  "date",
  "time",
  "timestamp",
  "interval",
  "uuid",
] as const);

/** Bottom-up constant classification computed in one pass during compilation. */
interface ConstState {
  /** True when the last compiled node is a non-volatile, non-JSON, non-FTS constant subtree. */
  pureConst: boolean;
  /** True when the last compiled node is a maximal `SingleNode` candidate not yet wrapped. */
  candidate: boolean;
}

/** Whether `part` is a pure non-JSON, non-FTS constant expression tree. */
function isPureConstTree(part: ScalarExpr): boolean {
  if (isOwnJsonExpression(part)) return false;
  switch (part.op) {
    case "literal":
    case "param":
      return true;
    case "cast":
      return part.jsonCanonical !== true && isPureConstTree(part.input);
    case "call": {
      if (VOLATILE_FUNCTIONS.has(part.fn) || part.fn === "fts_match") return false;
      for (const arg of part.args) if (!isPureConstTree(arg)) return false;
      return true;
    }
    default:
      return false;
  }
}

class ParamNode implements Compiled {
  readonly #vector: { form: "constant"; type: PhysicalType; length: number; value: FlatVector };
  constructor(
    readonly type: PhysicalType,
    readonly slot: number,
    readonly params: ParameterSlots,
  ) {
    this.#vector = { form: "constant", type, length: 0, value: allocateFlat(type, 1) };
  }
  evaluate(batch: Batch): Vector {
    if (this.params.pendingInitSlots?.has(this.slot)) throw new DeferredInitPlanError(this.slot);
    const value = this.params.slots[this.slot];
    if (value === undefined)
      throw new RangeError(`Parameter slot ${String(this.slot)} is not bound`);
    this.#vector.value = value;
    this.#vector.length = batch.length;
    return this.#vector;
  }
}

function fillRandomBytes(target: Uint8Array): void {
  const MAX_CHUNK = 65_536;
  for (let offset = 0; offset < target.byteLength; offset += MAX_CHUNK) {
    crypto.getRandomValues(
      target.subarray(offset, Math.min(target.byteLength, offset + MAX_CHUNK)),
    );
  }
}

function sameVolatileSelection(
  cachedRows: Uint16Array | null,
  cachedCount: number,
  rows: Selection | null,
): boolean {
  if (rows === null) return cachedCount === -1;
  if (cachedRows === null || cachedCount !== rows.count) return false;
  const b = rows.rows;
  for (let k = 0; k < cachedCount; k++) {
    if (cachedRows[k] !== b[k]) return false;
  }
  return true;
}

function compileVolatile(fn: string, type: PhysicalType, arena: OutputArena): Compiled {
  if (fn === "random") {
    const out = arena.flat({ kind: "float64" });
    let cachedEpoch = 0;
    let cachedBatchLen = -1;
    let cachedCount = -2;
    let cachedRows: Uint16Array | null = null;
    return {
      type,
      evaluate(batch, rows) {
        // Look up the host lazily: `random()` is often compiled before a sibling JSON node
        // installs the `RowExpressionHost` on `arena`.
        const epoch = jsonHostOf(arena)?.volatileEpoch ?? 0;
        if (
          epoch !== 0 &&
          epoch === cachedEpoch &&
          batch.length === cachedBatchLen &&
          sameVolatileSelection(cachedRows, cachedCount, rows)
        ) {
          return out.vector;
        }
        const values = (out.vector.data as { values: Float64Array }).values;
        if (rows === null) {
          for (let i = 0; i < batch.length; i++) values[i] = Math.random();
        } else {
          for (let k = 0; k < rows.count; k++) {
            const i = rows.rows[k] ?? 0;
            values[i] = Math.random();
          }
        }
        out.vector.length = batch.length;
        out.vector.validity = null;
        if (epoch !== 0) {
          cachedEpoch = epoch;
          cachedBatchLen = batch.length;
          if (rows === null) {
            cachedCount = -1;
            cachedRows = null;
          } else {
            cachedCount = rows.count;
            if (cachedRows === null || cachedRows.length < rows.count) {
              cachedRows = new Uint16Array(rows.count);
            }
            cachedRows.set(rows.rows.subarray(0, rows.count));
          }
        }
        return out.vector;
      },
    };
  }
  if (fn === "gen_random_uuid") {
    const out = arena.flat({ kind: "uuid" });
    let cachedEpoch = 0;
    let cachedBatchLen = -1;
    let cachedCount = -2;
    let cachedRows: Uint16Array | null = null;
    return {
      type,
      evaluate(batch, rows) {
        const epoch = jsonHostOf(arena)?.volatileEpoch ?? 0;
        if (
          epoch !== 0 &&
          epoch === cachedEpoch &&
          batch.length === cachedBatchLen &&
          sameVolatileSelection(cachedRows, cachedCount, rows)
        ) {
          return out.vector;
        }
        const bytes = (out.vector.data as { bytes: Uint8Array }).bytes;
        if (rows === null) {
          if (batch.length > 0) {
            fillRandomBytes(bytes.subarray(0, batch.length * 16));
            for (let i = 0; i < batch.length; i++) {
              const off = i * 16;
              bytes[off + 6] = ((bytes[off + 6] ?? 0) & 0x0f) | 0x40;
              bytes[off + 8] = ((bytes[off + 8] ?? 0) & 0x3f) | 0x80;
            }
          }
        } else {
          for (let k = 0; k < rows.count; k++) {
            const off = (rows.rows[k] ?? 0) * 16;
            crypto.getRandomValues(bytes.subarray(off, off + 16));
            bytes[off + 6] = ((bytes[off + 6] ?? 0) & 0x0f) | 0x40;
            bytes[off + 8] = ((bytes[off + 8] ?? 0) & 0x3f) | 0x80;
          }
        }
        out.vector.length = batch.length;
        out.vector.validity = null;
        if (epoch !== 0) {
          cachedEpoch = epoch;
          cachedBatchLen = batch.length;
          if (rows === null) {
            cachedCount = -1;
            cachedRows = null;
          } else {
            cachedCount = rows.count;
            if (cachedRows === null || cachedRows.length < rows.count) {
              cachedRows = new Uint16Array(rows.count);
            }
            cachedRows.set(rows.rows.subarray(0, rows.count));
          }
        }
        return out.vector;
      },
    };
  }
  throw new TypeError(`Unknown volatile kernel ${fn}`);
}

function sequenceIdAt(vector: Vector, row: number): number | null {
  if (!isValidSlot(vector, row)) return null;
  const [flat, slot] = slotOf(vector, row);
  if (flat.data.layout === "int64") {
    const vals = flat.data.values;
    return vals.repr === "safe" ? (vals.values[slot] ?? 0) : Number(vals.values[slot] ?? 0n);
  }
  if (flat.data.layout === "i32") return flat.data.values[slot] ?? 0;
  throw new TypeError(`Sequence id must be integer, got ${flat.data.layout}`);
}

function makeInt64Output(arena: OutputArena): {
  vector: FlatVector;
  validity: Uint32Array;
  values: { repr: "int64"; values: BigInt64Array };
} {
  const out = arena.flat({ kind: "int64" });
  const existing = (out.vector.data as { layout: "int64"; values: Int64Values }).values;
  if (existing.repr === "int64") {
    return { vector: out.vector, validity: out.validity, values: existing };
  }
  const values = { repr: "int64" as const, values: new BigInt64Array(arena.capacity) };
  (out.vector as { data: unknown }).data = { layout: "int64" as const, values };
  return { vector: out.vector, validity: out.validity, values };
}

function compileSequence(
  fn: string,
  type: PhysicalType,
  args: readonly Compiled[],
  context: CompileContext,
): Compiled {
  const arg = args[0];
  if (arg === undefined) throw new TypeError(`${fn} takes one sequence id argument`);
  const sequences = context.sequences ?? null;
  const session = context.sequenceSession ?? null;
  if (!context.measuring && (sequences === null || session === null)) {
    throw new UnsupportedPlanError(`${fn}(int8): sequences (come with DML)`, {
      construct: "function",
    });
  }
  const out = makeInt64Output(context.arena);
  const outValues = out.values;
  const scratch = fn === "nextval" ? makeInt64Output(context.arena) : null;
  const scratchValues = scratch === null ? null : scratch.values;
  const recordLsn = context.recordSequenceLsn;
  const attemptRef = context.sequenceAttempt;
  let completedAttempt = -1;
  let completedHasNull = false;
  let pending: {
    readonly count: number;
    readonly direct: boolean;
    readonly hasNull: boolean;
  } | null = null;
  return {
    type,
    evaluate(batch, rows) {
      if (sequences === null || session === null) {
        throw new UnsupportedPlanError(`${fn}(int8): sequences (come with DML)`, {
          construct: "function",
        });
      }
      const count = rows === null ? batch.length : rows.count;
      out.vector.length = batch.length;
      if (count === 0) {
        out.vector.validity = null;
        return out.vector;
      }
      if (attemptRef?.value === completedAttempt) {
        out.vector.validity = completedHasNull ? out.validity : null;
        return out.vector;
      }
      if (pending !== null) {
        const ready = pending;
        pending = null;
        if (!ready.direct && rows !== null && scratchValues !== null) {
          const target = outValues.values;
          const src = scratchValues.values;
          const indices = rows.rows;
          for (let k = 0; k < ready.count; k++) target[indices[k] ?? 0] = src[k] ?? 0n;
        }
        if (attemptRef !== undefined) {
          completedAttempt = attemptRef.value;
          completedHasNull = ready.hasNull;
        }
        out.vector.validity = ready.hasNull ? out.validity : null;
        return out.vector;
      }
      const idVec = arg.evaluate(batch, rows);
      if (fn === "currval") {
        const target = outValues.values;
        let hasNull = false;
        out.validity.fill(0);
        for (let k = 0; k < count; k++) {
          const i = rows === null ? k : (rows.rows[k] ?? 0);
          const id = sequenceIdAt(idVec, i);
          if (id === null) {
            hasNull = true;
            continue;
          }
          target[i] = session.current(id);
          out.validity[i >>> 5] = (out.validity[i >>> 5] ?? 0) | (1 << (i & 31));
        }
        if (attemptRef !== undefined) {
          completedAttempt = attemptRef.value;
          completedHasNull = hasNull;
        }
        out.vector.validity = hasNull ? out.validity : null;
        return out.vector;
      }
      if (fn !== "nextval") throw new TypeError(`Unknown sequence kernel ${fn}`);
      // Fast path: constant or single-sequence id across all active rows.
      const firstRow = rows === null ? 0 : (rows.rows[0] ?? 0);
      const firstId = sequenceIdAt(idVec, firstRow);
      let uniform = firstId !== null;
      if (uniform && idVec.form !== "constant") {
        for (let k = 1; k < count; k++) {
          const i = rows === null ? k : (rows.rows[k] ?? 0);
          if (sequenceIdAt(idVec, i) !== firstId) {
            uniform = false;
            break;
          }
        }
      }
      if (uniform && firstId !== null) {
        const direct = rows === null;
        const buf = direct || scratchValues === null ? outValues : scratchValues;
        let exhaustedMidBatch = false;
        let res: MaybePromise<number> | undefined;
        try {
          res = sequences.next(firstId, count, buf, 0);
        } catch (error) {
          if (count > 1 && error instanceof SequenceExhaustedError) {
            // Bulk reservation is all-or-nothing; fall back to row-by-row so values up to
            // MAXVALUE/MINVALUE are consumed before raising 2200H, matching PostgreSQL.
            exhaustedMidBatch = true;
          } else {
            throw error;
          }
        }
        if (!exhaustedMidBatch && res !== undefined) {
          if (res instanceof Promise) {
            const wait = res.then(
              (lsn) => {
                recordLsn?.(lsn);
                session.record(firstId, buf.values[count - 1] ?? 0n);
                pending = { count, direct, hasNull: false };
              },
              async (error: unknown) => {
                if (count > 1 && error instanceof SequenceExhaustedError) {
                  const target = outValues.values;
                  for (let m = 0; m < count; m++) {
                    const rowIdx = rows === null ? m : (rows.rows[m] ?? 0);
                    const nextLsn = await sequences.next(firstId, 1, outValues, rowIdx);
                    recordLsn?.(nextLsn);
                    session.record(firstId, target[rowIdx] ?? 0n);
                  }
                  pending = { count, direct: true, hasNull: false };
                  return;
                }
                throw error;
              },
            );
            throw new PendingSequenceError(wait);
          }
          recordLsn?.(res);
          session.record(firstId, buf.values[count - 1] ?? 0n);
          if (!direct) {
            const target = outValues.values;
            const src = buf.values;
            const indices = rows.rows;
            for (let k = 0; k < count; k++) target[indices[k] ?? 0] = src[k] ?? 0n;
          }
          if (attemptRef !== undefined) {
            completedAttempt = attemptRef.value;
            completedHasNull = false;
          }
          out.vector.validity = null;
          return out.vector;
        }
      }
      // General path: mixed sequence ids, NULLs, or mid-batch exhaustion.
      const target = outValues.values;
      let hasNull = false;
      out.validity.fill(0);
      for (let k = 0; k < count; k++) {
        const i = rows === null ? k : (rows.rows[k] ?? 0);
        const id = sequenceIdAt(idVec, i);
        if (id === null) {
          hasNull = true;
          continue;
        }
        const res = sequences.next(id, 1, outValues, i);
        if (res instanceof Promise) {
          const wait = (async () => {
            const firstLsn = await res;
            recordLsn?.(firstLsn);
            session.record(id, target[i] ?? 0n);
            out.validity[i >>> 5] = (out.validity[i >>> 5] ?? 0) | (1 << (i & 31));
            for (let m = k + 1; m < count; m++) {
              const rowIdx = rows === null ? m : (rows.rows[m] ?? 0);
              const nextId = sequenceIdAt(idVec, rowIdx);
              if (nextId === null) {
                hasNull = true;
                continue;
              }
              const nextLsn = await sequences.next(nextId, 1, outValues, rowIdx);
              recordLsn?.(nextLsn);
              session.record(nextId, target[rowIdx] ?? 0n);
              out.validity[rowIdx >>> 5] = (out.validity[rowIdx >>> 5] ?? 0) | (1 << (rowIdx & 31));
            }
            pending = { count, direct: true, hasNull };
          })();
          throw new PendingSequenceError(wait);
        }
        recordLsn?.(res);
        session.record(id, target[i] ?? 0n);
        out.validity[i >>> 5] = (out.validity[i >>> 5] ?? 0) | (1 << (i & 31));
      }
      if (attemptRef !== undefined) {
        completedAttempt = attemptRef.value;
        completedHasNull = hasNull;
      }
      out.vector.validity = hasNull ? out.validity : null;
      return out.vector;
    },
  };
}

export function compileExpr(expr: ScalarExpr, context: CompileContext): Compiled {
  const state: ConstState = { pureConst: false, candidate: false };
  const compiled = compileInner(expr, context, state);
  return state.candidate ? new SingleNode(compiled) : compiled;
}

function finalizeChild(compiled: Compiled, candidate: boolean): Compiled {
  return candidate ? new SingleNode(compiled) : compiled;
}

function compileInner(expr: ScalarExpr, context: CompileContext, state: ConstState): Compiled {
  const { arena } = context;
  const sub = (child: ScalarExpr): Compiled => {
    const compiled = compileInner(child, context, state);
    return finalizeChild(compiled, state.candidate);
  };
  switch (expr.op) {
    case "column": {
      const input = context.input[expr.index];
      if (input === undefined)
        throw new RangeError(`Column ${String(expr.index)} is outside the input`);
      if (!samePhysicalType(input, expr.type) && input.kind !== expr.type.kind)
        throw new TypeError(
          `Column ${String(expr.index)} is ${input.kind}, the plan says ${expr.type.kind}`,
        );
      state.pureConst = false;
      state.candidate = false;
      return new ColumnNode(expr.type, expr.index);
    }
    case "literal":
      state.pureConst = true;
      state.candidate = false;
      return new ConstantNode(expr.type, expr.value);
    case "param":
      state.pureConst = true;
      state.candidate = false;
      return new ParamNode(expr.type, expr.slot, context.params);
    case "cast": {
      if (expr.jsonCanonical) {
        const input = sub(expr.input);
        state.pureConst = false;
        state.candidate = false;
        return new RetypeNode(expr.type, input);
      }
      const rawInput = compileInner(expr.input, context, state);
      const ownPure = state.pureConst && !isOwnJsonExpression(expr);
      const canDefer = ownPure && SINGLE_KINDS.has(expr.type.kind);
      const input = canDefer ? rawInput : finalizeChild(rawInput, state.candidate);
      const compiled = compileCast(expr.type, input, arena, expr.assignment === true);
      state.pureConst = ownPure;
      state.candidate = canDefer;
      return compiled;
    }
    case "compare": {
      const compiled = compileCompare(
        expr.cmp,
        sub(expr.left),
        sub(expr.right),
        expr.collation,
        arena,
      );
      state.pureConst = false;
      state.candidate = false;
      return compiled;
    }
    case "distinctFrom": {
      // IS [NOT] TRUE and IS [NOT] FALSE: also what a bare boolean column in a WHERE is.
      let compiled: Compiled;
      if (expr.right.op === "literal" && expr.right.type.kind === "bool") {
        const { value } = expr.right;
        if (value.data.layout === "bool" && isValidSlot(value, 0)) {
          const truth = value.data.values[0] === 1;
          compiled = compileTest(
            sub(expr.left),
            expr.negated ? [truth, !truth, false] : [!truth, truth, true],
            arena,
          );
          state.pureConst = false;
          state.candidate = false;
          return compiled;
        }
      }
      compiled = compileDistinctFrom(expr.negated, sub(expr.left), sub(expr.right), arena);
      state.pureConst = false;
      state.candidate = false;
      return compiled;
    }
    case "and":
    case "or": {
      const compiled = compileJunction(expr.op === "and", expr.args.map(sub), arena);
      state.pureConst = false;
      state.candidate = false;
      return compiled;
    }
    case "not": {
      const compiled = compileNot(sub(expr.arg), arena);
      state.pureConst = false;
      state.candidate = false;
      return compiled;
    }
    case "isNull": {
      const compiled = compileTest(
        sub(expr.arg),
        expr.negated ? [true, true, false] : [false, false, true],
        arena,
      );
      state.pureConst = false;
      state.candidate = false;
      return compiled;
    }
    case "case": {
      const compiled = compileCase(
        expr.type,
        expr.branches.map((branch) => ({ when: sub(branch.when), then: sub(branch.then) })),
        expr.otherwise === null ? null : sub(expr.otherwise),
        arena,
      );
      state.pureConst = false;
      state.candidate = false;
      return compiled;
    }
    case "inList": {
      if (expr.collation !== null && expr.collation !== "C" && expr.collation !== "default")
        throw new UnsupportedPlanError(`IN under collation ${expr.collation}`);
      const compiled = compileInList(
        expr.negated,
        sub(expr.arg),
        expr.list.map(sub),
        expr.list.every((item) => item.op === "literal" || item.op === "param"),
        arena,
      );
      state.pureConst = false;
      state.candidate = false;
      return compiled;
    }
    case "like": {
      const compiled = compileLike(
        expr.mode,
        expr.negated,
        sub(expr.arg),
        sub(expr.pattern),
        expr.escape,
        expr.collation,
        arena,
      );
      state.pureConst = false;
      state.candidate = false;
      return compiled;
    }
    case "call":
      return compileCall(expr, context, state);
  }
}

function compileCall(
  expr: Extract<ScalarExpr, { op: "call" }>,
  context: CompileContext,
  state: ConstState,
): Compiled {
  const fusedMonthIndex = tryCompileCalendarMonthIndex(expr, context, state);
  if (fusedMonthIndex !== null) return fusedMonthIndex;
  if (expr.fn === "textcat") {
    const rawOperands = textcatOperands(expr);
    let allPure = true;
    const operands = new Array<Compiled>(rawOperands.length);
    for (let i = 0; i < rawOperands.length; i++) {
      const arg = rawOperands[i];
      if (arg === undefined) continue;
      const compiled = compileInner(arg, context, state);
      if (!state.pureConst) allPure = false;
      operands[i] = finalizeChild(compiled, state.candidate);
    }
    const bounded = boundedTextcat(expr);
    state.pureConst = allPure && bounded;
    state.candidate = false;
    return bounded
      ? compileBoundedTextcat(expr.type, operands, context.arena)
      : compileConcat(expr.fn, expr.type, operands, context.arena);
  }
  const [first] = expr.args;
  if ((expr.fn === KEEP_VALUE || expr.fn === KEEP_ERROR) && first !== undefined) {
    const compiled = compileKept(
      expr.fn,
      identity(first),
      () => compileExpr(first, context),
      context.arena,
    );
    const ownPure = isPureConstTree(first);
    state.pureConst = ownPure;
    state.candidate = ownPure && SINGLE_KINDS.has(expr.type.kind);
    return compiled;
  }
  const argExprs = expr.args;
  const args = new Array<Compiled>(argExprs.length);
  let argCandidates: boolean[] | null = null;
  let allPure = true;
  for (let i = 0; i < argExprs.length; i++) {
    const arg = argExprs[i];
    if (arg === undefined) continue;
    args[i] = compileInner(arg, context, state);
    if (!state.pureConst) allPure = false;
    if (state.candidate) {
      argCandidates ??= new Array<boolean>(argExprs.length).fill(false);
      argCandidates[i] = true;
    }
  }
  const ownPure =
    allPure &&
    !VOLATILE_FUNCTIONS.has(expr.fn) &&
    expr.fn !== "fts_match" &&
    !isOwnJsonExpression(expr);
  const canDefer = ownPure && SINGLE_KINDS.has(expr.type.kind);
  if (!canDefer && argCandidates !== null) {
    for (let i = 0; i < args.length; i++) {
      if (argCandidates[i] === true) {
        const compiledArg = args[i];
        if (compiledArg !== undefined) args[i] = new SingleNode(compiledArg);
      }
    }
  }
  const compiled =
    expr.fn === LEFT_FOLD ? compileLeftFold(expr, args, context) : bindKernel(expr, args, context);
  state.pureConst = ownPure;
  state.candidate = canDefer;
  return compiled;
}

function compileLeftFold(
  expr: Extract<ScalarExpr, { op: "call" }>,
  [, first, ...rest]: readonly Compiled[],
  context: CompileContext,
): Compiled {
  const [steps, firstExpr, ...restExprs] = expr.args;
  if (steps?.op !== "literal" || first === undefined || firstExpr === undefined)
    throw new TypeError("Malformed operator chain");
  const { data } = steps.value;
  if (data.layout !== "varlen") throw new TypeError("Malformed operator chain");
  const ops = decodeUtf8(data, 0).split(",");
  return compileFold(expr.type, ops, first, rest, (fn, left, right) =>
    bindKernel(
      { ...expr, fn, args: [firstExpr, restExprs[0] ?? firstExpr] },
      [left, right],
      context,
    ),
  );
}

/** The kernel of a call whose arguments are compiled. */
function bindKernel(
  expr: Extract<ScalarExpr, { op: "call" }>,
  args: readonly Compiled[],
  context: CompileContext,
): Compiled {
  const { arena } = context;
  const binding = (context.resolveCall ?? bindCall)(
    expr.fn,
    args.map((arg) => arg.type),
  );
  switch (binding.kernel) {
    case "fts":
      if (expr.args[0]?.op !== "literal" && expr.args[0]?.op !== "param")
        throw new UnsupportedPlanError("a full-text query other than a literal or parameter", {
          construct: "fullTextSearch",
        });
      return compileFtsMatch(args, arena);
    case "concat":
      return compileConcat(expr.fn, expr.type, args, arena);
    case "json":
      return compileJson(expr.type, expr.fn, args, arena);
    case "jsonInspect":
      return compileJsonInspect(expr.fn, expr.type, args, arena);
    case "jsonEdit":
      return compileJsonEdit(expr.fn, expr.type, args, arena);
    case "sqlJson":
      return compileSqlJson(expr.fn, expr.type, args, arena);
    case "regex":
      return compileRegex(expr.fn, expr.type, args, arena);
    case "arrayInspect":
      return compileArrayInspect(expr.fn, expr.type, args, arena);
    case "array":
      return compileArray(expr.fn, expr.type, args, arena);
    case "arith": {
      const [left, right] = args;
      if (args.length !== 2 || left === undefined || right === undefined)
        throw new TypeError(`${expr.fn} takes two arguments`);
      return compileArithmetic(expr.fn as ArithOp, expr.type, left, right, arena);
    }
    case "neg": {
      const [arg] = args;
      if (arg === undefined) throw new TypeError("neg takes one argument");
      return compileNegate(expr.type, arg, arena);
    }
    case "intervalExtract": {
      const [field, input] = args;
      if (field === undefined || input === undefined)
        throw new TypeError("EXTRACT takes two arguments");
      return compileIntervalExtract(expr.type, field, input, arena);
    }
    case "temporalExtract": {
      const [field, input] = args;
      if (field === undefined || input === undefined)
        throw new TypeError("EXTRACT takes two arguments");
      return compileTemporalExtract(expr.type, field, input, arena);
    }
    case "temporalFn":
      return compileTemporalFunction(expr.fn, expr.type, args, arena);
    case "keptError": {
      const [value, error] = args;
      if (value === undefined || error === undefined)
        throw new TypeError("raise_kept takes two arguments");
      return compileRaiseKept(value, error);
    }
    case "volatile":
      return compileVolatile(expr.fn, expr.type, arena);
    case "sequence":
      return compileSequence(expr.fn, expr.type, args, context);
    case "math":
      return compileMath(expr.fn, expr.type, args, arena);
    case "text":
      return compileText(expr.fn, expr.type, args, arena);
    case "extremum":
      return compileExtremum(expr.fn as "greatest" | "least", expr.type, args, arena);
    case "calendarAdd": {
      const [left, right] = args;
      if (left === undefined || right === undefined)
        throw new TypeError("Calendar arithmetic takes two arguments");
      return compileCalendarAdd(expr.type, expr.fn, left, right, arena);
    }
    case "temporalSub": {
      const [left, right] = args;
      if (left === undefined || right === undefined)
        throw new TypeError("Temporal subtraction takes two arguments");
      return compileTemporalSubtract(expr.type, left, right, arena);
    }
    case "intervalArith":
      return compileIntervalArithmetic(expr.type, expr.fn, args, arena);
    case "timeArith": {
      const [left, right] = args;
      if (left === undefined || right === undefined)
        throw new TypeError("Time arithmetic takes two arguments");
      return compileTimeArithmetic(expr.type, expr.fn, left, right, arena);
    }
    case "dateTrunc": {
      const [field, input] = args;
      if (field === undefined || input === undefined)
        throw new TypeError("DATE_TRUNC takes two arguments");
      return compileDateTrunc(expr.type, field, input, arena);
    }
    case "numericRound": {
      const [input, digits] = args;
      if (input === undefined) throw new TypeError("numeric ROUND/TRUNC needs an input");
      return compileNumericRound(expr.type, input, digits ?? null, arena, expr.fn === "trunc");
    }
    case "coalesce": {
      const second = expr.args[1];
      const constSecond =
        expr.args.length === 2 && second !== undefined && isRowIndependent(second);
      return compileCoalesce(expr.type, args, arena, constSecond);
    }
    case "nullif": {
      const [a, b] = args;
      if (a === undefined || b === undefined) throw new TypeError("nullif takes two arguments");
      const nullValue = allocateFlat(expr.type, 1);
      nullValue.length = 1;
      nullValue.validity = new Uint32Array(1);
      const once = new OnceNode(a);
      return compileCase(
        expr.type,
        [
          {
            when: compileCompare("=", once, b, null, arena),
            then: new ConstantNode(expr.type, nullValue),
          },
        ],
        once.again,
        arena,
      );
    }
  }
}

/** Evaluates a compiled predicate and writes the rows where it is true (not null) into `out`. */
export function selectTrue(
  predicate: Compiled,
  batch: Batch,
  rows: Selection | null,
  out: Selection,
): Selection {
  const value = predicate.evaluate(batch, rows);
  const count = rows === null ? batch.length : rows.count;
  let kept = 0;
  const target = out.rows;
  if (value.form === "flat") {
    const values = (value.data as { values: Uint8Array }).values;
    const validity = value.validity;
    if (rows === null) {
      // Branch-free: write every row, advance only past the true ones.
      if (validity === null)
        for (let i = 0; i < count; i++) {
          target[kept] = i;
          kept += values[i] ?? 0;
        }
      else
        for (let i = 0; i < count; i++)
          if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) !== 0) {
            target[kept] = i;
            kept += values[i] ?? 0;
          }
    } else {
      const source = rows.rows;
      for (let k = 0; k < count; k++) {
        const i = source[k] ?? 0;
        if (validity === null || ((validity[i >>> 5] ?? 0) & (1 << (i & 31))) !== 0) {
          target[kept] = i;
          kept += values[i] ?? 0;
        }
      }
    }
  } else if (value.form === "constant") {
    const truth =
      (value.value.validity === null || ((value.value.validity[0] ?? 0) & 1) !== 0) &&
      (value.value.data as { values: Uint8Array }).values[0] === 1;
    if (truth)
      for (let k = 0; k < count; k++) target[kept++] = rows === null ? k : (rows.rows[k] ?? 0);
  } else {
    const entries = (value.dictionary.data as { values: Uint8Array }).values;
    for (let k = 0; k < count; k++) {
      const i = rows === null ? k : (rows.rows[k] ?? 0);
      if (value.validity !== null && ((value.validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0)
        continue;
      if (entries[value.codes[i] ?? 0] === 1) target[kept++] = i;
    }
  }
  out.count = kept;
  return out;
}

function isRowIndependent(expr: ScalarExpr): boolean {
  if (expr.op === "literal" || expr.op === "param") return true;
  if (expr.op === "cast") return isRowIndependent(expr.input);
  return false;
}

function isPureScalarExpr(expr: ScalarExpr): boolean {
  switch (expr.op) {
    case "column":
    case "literal":
    case "param":
      return true;
    case "cast":
      return isPureScalarExpr(expr.input);
    case "compare":
    case "distinctFrom":
      return isPureScalarExpr(expr.left) && isPureScalarExpr(expr.right);
    case "and":
    case "or":
      return expr.args.every(isPureScalarExpr);
    case "not":
    case "isNull":
      return isPureScalarExpr(expr.arg);
    case "case":
      return (
        expr.branches.every((b) => isPureScalarExpr(b.when) && isPureScalarExpr(b.then)) &&
        (expr.otherwise === null || isPureScalarExpr(expr.otherwise))
      );
    case "inList":
      return isPureScalarExpr(expr.arg) && expr.list.every(isPureScalarExpr);
    case "like":
      return isPureScalarExpr(expr.arg) && isPureScalarExpr(expr.pattern);
    case "call":
      if (VOLATILE_OR_SEQUENCE_FUNCTIONS.has(expr.fn)) return false;
      return expr.args.every(isPureScalarExpr);
  }
}

function sameLiteralSlot(a: FlatVector, b: FlatVector): boolean {
  const aValid = a.validity === null || ((a.validity[0] ?? 0) & 1) !== 0;
  const bValid = b.validity === null || ((b.validity[0] ?? 0) & 1) !== 0;
  if (aValid !== bValid) return false;
  if (!aValid) return true;
  const ad = a.data;
  const bd = b.data;
  if (ad.layout !== bd.layout) return false;
  switch (ad.layout) {
    case "bool":
    case "i32":
    case "f32":
    case "f64":
      return Object.is(ad.values[0], (bd as typeof ad).values[0]);
    case "int64":
      return int64At(ad.values, 0) === int64At((bd as typeof ad).values, 0);
    case "decimal": {
      const bDec = bd as typeof ad;
      return (
        specialAt(ad, 0) === specialAt(bDec, 0) &&
        scaleAt(ad, 0) === scaleAt(bDec, 0) &&
        coefficientAt(ad, 0) === coefficientAt(bDec, 0)
      );
    }
    case "varlen": {
      const bVar = bd as typeof ad;
      const aStart = ad.offsets[0] ?? 0;
      const aEnd = ad.offsets[1] ?? 0;
      const bStart = bVar.offsets[0] ?? 0;
      const bEnd = bVar.offsets[1] ?? 0;
      if (aEnd - aStart !== bEnd - bStart) return false;
      for (let i = 0, len = aEnd - aStart; i < len; i++) {
        if (ad.bytes[aStart + i] !== bVar.bytes[bStart + i]) return false;
      }
      return true;
    }
    case "fixed16": {
      const bFixed = bd as typeof ad;
      for (let i = 0; i < 16; i++) {
        if (ad.bytes[i] !== bFixed.bytes[i]) return false;
      }
      return true;
    }
    case "interval": {
      const bInt = bd as typeof ad;
      return (
        ad.months[0] === bInt.months[0] &&
        ad.days[0] === bInt.days[0] &&
        int64At(ad.micros, 0) === int64At(bInt.micros, 0)
      );
    }
    default:
      return false;
  }
}

function sameScalarExpr(a: ScalarExpr, b: ScalarExpr): boolean {
  if (a === b) return true;
  if (a.op !== b.op || !samePhysicalType(a.type, b.type)) return false;
  switch (a.op) {
    case "column":
      return a.index === (b as typeof a).index;
    case "param":
      return a.slot === (b as typeof a).slot;
    case "literal":
      return sameLiteralSlot(a.value, (b as typeof a).value);
    case "cast": {
      const bc = b as typeof a;
      return (
        a.assignment === bc.assignment &&
        a.jsonCanonical === bc.jsonCanonical &&
        sameScalarExpr(a.input, bc.input)
      );
    }
    case "call": {
      const bc = b as typeof a;
      if (a.fn !== bc.fn || a.args.length !== bc.args.length) return false;
      for (let i = 0; i < a.args.length; i++) {
        const ai = a.args[i];
        const bi = bc.args[i];
        if (ai === undefined || bi === undefined || !sameScalarExpr(ai, bi)) return false;
      }
      return true;
    }
    case "compare": {
      const bc = b as typeof a;
      return (
        a.cmp === bc.cmp &&
        a.collation === bc.collation &&
        sameScalarExpr(a.left, bc.left) &&
        sameScalarExpr(a.right, bc.right)
      );
    }
    case "distinctFrom": {
      const bd = b as typeof a;
      return (
        a.negated === bd.negated &&
        sameScalarExpr(a.left, bd.left) &&
        sameScalarExpr(a.right, bd.right)
      );
    }
    case "and":
    case "or": {
      const bj = b as typeof a;
      if (a.args.length !== bj.args.length) return false;
      for (let i = 0; i < a.args.length; i++) {
        const ai = a.args[i];
        const bi = bj.args[i];
        if (ai === undefined || bi === undefined || !sameScalarExpr(ai, bi)) return false;
      }
      return true;
    }
    case "not":
      return sameScalarExpr(a.arg, (b as typeof a).arg);
    case "isNull": {
      const bn = b as typeof a;
      return a.negated === bn.negated && sameScalarExpr(a.arg, bn.arg);
    }
    case "case": {
      const bc = b as typeof a;
      if (a.branches.length !== bc.branches.length) return false;
      for (let i = 0; i < a.branches.length; i++) {
        const ab = a.branches[i];
        const bb = bc.branches[i];
        if (
          ab === undefined ||
          bb === undefined ||
          !sameScalarExpr(ab.when, bb.when) ||
          !sameScalarExpr(ab.then, bb.then)
        ) {
          return false;
        }
      }
      if (a.otherwise === null || bc.otherwise === null) return a.otherwise === bc.otherwise;
      return sameScalarExpr(a.otherwise, bc.otherwise);
    }
    case "inList": {
      const bi = b as typeof a;
      if (
        a.negated !== bi.negated ||
        a.collation !== bi.collation ||
        a.list.length !== bi.list.length ||
        !sameScalarExpr(a.arg, bi.arg)
      ) {
        return false;
      }
      for (let i = 0; i < a.list.length; i++) {
        const al = a.list[i];
        const bl = bi.list[i];
        if (al === undefined || bl === undefined || !sameScalarExpr(al, bl)) return false;
      }
      return true;
    }
    case "like": {
      const bl = b as typeof a;
      return (
        a.mode === bl.mode &&
        a.negated === bl.negated &&
        a.escape === bl.escape &&
        a.collation === bl.collation &&
        sameScalarExpr(a.arg, bl.arg) &&
        sameScalarExpr(a.pattern, bl.pattern)
      );
    }
  }
}

function isConstTwelveZeroScale(expr: ScalarExpr): boolean {
  let cur: ScalarExpr = expr;
  while (cur.op === "cast") {
    const t = cur.type;
    if (t.kind === "decimal") {
      if (t.scale !== null && t.scale !== 0) return false;
      if (t.precision !== null && t.precision < 2) return false;
    } else if (t.kind !== "int32" && t.kind !== "int64" && t.kind !== "float64") {
      return false;
    }
    cur = cur.input;
  }
  if (cur.op !== "literal") return false;
  const flat = cur.value;
  if (flat.validity !== null && ((flat.validity[0] ?? 0) & 1) === 0) return false;
  const data = flat.data;
  switch (data.layout) {
    case "i32":
      return (data.values[0] ?? 0) === 12;
    case "int64":
      return data.values.repr === "safe"
        ? (data.values.values[0] ?? 0) === 12
        : (data.values.values[0] ?? 0n) === 12n;
    case "f64":
    case "f32":
      return (data.values[0] ?? 0) === 12;
    case "decimal":
      return specialAt(data, 0) === 0 && scaleAt(data, 0) === 0 && coefficientAt(data, 0) === 12n;
    default:
      return false;
  }
}

function matchExtractYearOrMonth(
  expr: ScalarExpr,
  expectedUnit: "year" | "month",
  targetKind: "decimal" | "float64",
): ScalarExpr | null {
  let inner = expr;
  if (
    targetKind === "float64" &&
    inner.op === "cast" &&
    inner.type.kind === "float64" &&
    inner.input.type.kind === "decimal"
  ) {
    inner = inner.input;
  }
  if (inner.op !== "call") return null;
  if (inner.fn !== "extract" && inner.fn !== "date_part") return null;
  if (inner.args.length !== 2) return null;
  if (targetKind === "decimal" && inner.type.kind !== "decimal") return null;
  if (targetKind === "float64" && inner.type.kind !== "float64" && inner.type.kind !== "decimal") {
    return null;
  }
  const [fieldExpr, inputExpr] = inner.args;
  if (fieldExpr === undefined || inputExpr === undefined) return null;
  if (fieldExpr.op !== "literal" || fieldExpr.type.kind !== "text") return null;
  if (fieldExpr.value.validity !== null && ((fieldExpr.value.validity[0] ?? 0) & 1) === 0) {
    return null;
  }
  if (fieldExpr.value.data.layout !== "varlen") return null;
  if (parseCalendarMonthUnit(fieldExpr.value.data, 0) !== expectedUnit) return null;
  if (inputExpr.type.kind !== "date" && inputExpr.type.kind !== "timestamp") return null;
  return inputExpr;
}

function matchMulYearBy12(expr: ScalarExpr, targetKind: "decimal" | "float64"): ScalarExpr | null {
  if (expr.op !== "call" || expr.fn !== "mul" || expr.args.length !== 2) return null;
  if (expr.type.kind !== targetKind) return null;
  if (
    expr.type.kind === "decimal" &&
    ((expr.type.scale !== null && expr.type.scale !== 0) || expr.type.precision !== null)
  ) {
    return null;
  }
  const [a, b] = expr.args;
  if (a === undefined || b === undefined) return null;
  if (isConstTwelveZeroScale(b)) {
    return matchExtractYearOrMonth(a, "year", targetKind);
  }
  if (isConstTwelveZeroScale(a)) {
    return matchExtractYearOrMonth(b, "year", targetKind);
  }
  return null;
}

function tryCompileCalendarMonthIndex(
  expr: Extract<ScalarExpr, { op: "call" }>,
  context: CompileContext,
  state: ConstState,
): Compiled | null {
  if (expr.fn !== "add" || expr.args.length !== 2) return null;
  const targetKind = expr.type.kind;
  if (targetKind !== "decimal" && targetKind !== "float64") return null;
  if (
    expr.type.kind === "decimal" &&
    ((expr.type.scale !== null && expr.type.scale !== 0) || expr.type.precision !== null)
  ) {
    return null;
  }
  const [left, right] = expr.args;
  if (left === undefined || right === undefined) return null;
  let yearInput = matchMulYearBy12(left, targetKind);
  let monthInput = yearInput !== null ? matchExtractYearOrMonth(right, "month", targetKind) : null;
  if (yearInput === null || monthInput === null) {
    yearInput = matchMulYearBy12(right, targetKind);
    monthInput = yearInput !== null ? matchExtractYearOrMonth(left, "month", targetKind) : null;
  }
  if (yearInput === null || monthInput === null) return null;
  if (!sameScalarExpr(yearInput, monthInput)) return null;
  if (!isPureScalarExpr(yearInput)) return null;
  const rawInput = compileInner(yearInput, context, state);
  const ownPure = state.pureConst;
  const canDefer = ownPure && SINGLE_KINDS.has(expr.type.kind);
  const compiled = compileCalendarMonthIndex(
    expr.type,
    canDefer ? rawInput : finalizeChild(rawInput, state.candidate),
    context.arena,
  );
  state.pureConst = ownPure;
  state.candidate = canDefer;
  return compiled;
}
