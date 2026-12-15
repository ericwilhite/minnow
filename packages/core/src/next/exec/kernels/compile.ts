/**
 * Compiles an IR scalar expression (ir/ir.ts `ScalarExpr`) into a tree of prebuilt kernels
 * (no code generation). One compiled tree serves one pipeline instance: its output buffers are
 * allocated here, once, from the context's arena (a grant), and reused for every batch.
 *
 * - Columns return the input batch's own vector (no copy). Literals and parameters are constants;
 *   parameter slots are read at evaluation time from `context.params`, so a plan compiled once
 *   serves every execution that binds new values into the same slots.
 * - Function names and overloads are ir/functions.ts's (R19); bindings.ts maps each overload to
 *   a kernel or a refusal. Anything else is `UnsupportedPlanError` here, never a wrong answer
 *   later.
 */
import { compileFtsMatch } from "./fts.js";
import { compileLike } from "./like.js";
import { compileConcat } from "./concat.js";
import { compileIntervalExtract } from "./interval-extract.js";
import { compileCalendarAdd } from "./calendar-add.js";
import type { ScalarExpr } from "../../ir/ir.js";
import type { PhysicalType } from "../../types.js";
import type { MaybePromise } from "../../access/key-index.js";
import { SequenceExhaustedError, type SequenceAccess } from "../../access/write-path.js";
import { samePhysicalType } from "../../types.js";
import {
  allocateFlat,
  type Batch,
  type FlatVector,
  type Int64Values,
  type Selection,
  type Vector,
} from "../../vector/vector.js";
import { UnsupportedPlanError } from "../errors.js";
import type { SequenceSession } from "../executor.js";
import { compileArithmetic, compileNegate, type ArithOp } from "./arith.js";
import { bindCall } from "./bindings.js";
import { compileCase, compileCoalesce } from "./case.js";
import { compileTemporalSubtract } from "./temporal-subtract.js";
import { compileDateTrunc } from "./date-trunc.js";
import { compileJson } from "./json.js";
import { compileRegex } from "./regex.js";
import { compileSqlJson } from "./sql-json.js";
import { compileArray } from "./array.js";
import { compileMath } from "./math.js";
import { compileNumericRound } from "./round.js";
import { compileTemporalExtract, compileTemporalFunction } from "./temporal-functions.js";
import { compileExtremum, compileText } from "./text.js";
import { compileCast } from "./cast.js";
import { compileCompare, compileDistinctFrom } from "./compare.js";
import { compileInList, compileJunction, compileNot, compileTest } from "./logic.js";
import type { Compiled, OutputArena } from "./vectors.js";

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
  /** True only during `measureCompilerBuffers()` sizing probes. */
  readonly measuring?: boolean;
}

function walkSequenceCalls(expr: ScalarExpr, counts: { total: number; nextval: number }): void {
  if (expr.op === "call" && (expr.fn === "nextval" || expr.fn === "currval")) {
    counts.total += 1;
    if (expr.fn === "nextval") counts.nextval += 1;
  }
  for (const value of Object.values(expr)) {
    if (value === null || typeof value !== "object") continue;
    if (Array.isArray(value)) {
      for (const item of value) {
        if (item === null || typeof item !== "object") continue;
        if ("op" in item) walkSequenceCalls(item as ScalarExpr, counts);
        else if ("when" in item && "then" in item) {
          walkSequenceCalls((item as { when: ScalarExpr }).when, counts);
          walkSequenceCalls((item as { then: ScalarExpr }).then, counts);
        }
      }
    } else if ("op" in value) {
      walkSequenceCalls(value as ScalarExpr, counts);
    }
  }
}

/** Counts `nextval` / `currval` calls across one or more scalar expressions. */
export function countSequenceCalls(exprs: ScalarExpr | readonly ScalarExpr[]): number {
  const counts = { total: 0, nextval: 0 };
  if ("op" in exprs) walkSequenceCalls(exprs, counts);
  else for (const expr of exprs) walkSequenceCalls(expr, counts);
  return counts.total;
}

/** Returns true if any expression calls `nextval`. */
export function hasNextvalCall(exprs: ScalarExpr | readonly ScalarExpr[]): boolean {
  const counts = { total: 0, nextval: 0 };
  if ("op" in exprs) walkSequenceCalls(exprs, counts);
  else for (const expr of exprs) walkSequenceCalls(expr, counts);
  return counts.nextval > 0;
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
    return { ...this.input.evaluate(batch, rows), type: this.type };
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

function compileVolatile(fn: string, type: PhysicalType, arena: OutputArena): Compiled {
  if (fn === "random") {
    const out = arena.flat({ kind: "float64" });
    return {
      type,
      evaluate(batch, rows) {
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
        return out.vector;
      },
    };
  }
  if (fn === "gen_random_uuid") {
    const out = arena.flat({ kind: "uuid" });
    return {
      type,
      evaluate(batch, rows) {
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
        return out.vector;
      },
    };
  }
  throw new TypeError(`Unknown volatile kernel ${fn}`);
}

function sequenceIdAt(vector: Vector, row: number): number | null {
  let flat: FlatVector;
  let slot: number;
  if (vector.form === "flat") {
    flat = vector;
    slot = row;
  } else if (vector.form === "constant") {
    flat = vector.value;
    slot = 0;
  } else {
    if (vector.validity !== null && ((vector.validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0)
      return null;
    flat = vector.dictionary;
    slot = vector.codes[row] ?? 0;
  }
  if (flat.validity !== null && ((flat.validity[slot >>> 5] ?? 0) & (1 << (slot & 31))) === 0)
    return null;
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
  const { arena } = context;
  const sub = (child: ScalarExpr) => compileExpr(child, context);
  switch (expr.op) {
    case "column": {
      const input = context.input[expr.index];
      if (input === undefined)
        throw new RangeError(`Column ${String(expr.index)} is outside the input`);
      if (!samePhysicalType(input, expr.type) && input.kind !== expr.type.kind)
        throw new TypeError(
          `Column ${String(expr.index)} is ${input.kind}, the plan says ${expr.type.kind}`,
        );
      return new ColumnNode(expr.type, expr.index);
    }
    case "literal":
      return new ConstantNode(expr.type, expr.value);
    case "param":
      return new ParamNode(expr.type, expr.slot, context.params);
    case "cast":
      if (expr.jsonCanonical) return new RetypeNode(expr.type, sub(expr.input));
      return compileCast(expr.type, sub(expr.input), arena, expr.assignment === true);
    case "compare": {
      const l = sub(expr.left);
      const r = sub(expr.right);
      if (hasNextvalCall(expr.left) && !hasNextvalCall(expr.right)) {
        const flipped =
          expr.cmp === "<"
            ? ">"
            : expr.cmp === "<="
              ? ">="
              : expr.cmp === ">"
                ? "<"
                : expr.cmp === ">="
                  ? "<="
                  : expr.cmp;
        return compileCompare(flipped, r, l, expr.collation, arena);
      }
      return compileCompare(expr.cmp, l, r, expr.collation, arena);
    }
    case "distinctFrom": {
      const l = sub(expr.left);
      const r = sub(expr.right);
      if (hasNextvalCall(expr.left) && !hasNextvalCall(expr.right)) {
        return compileDistinctFrom(expr.negated, r, l, arena);
      }
      return compileDistinctFrom(expr.negated, l, r, arena);
    }
    case "and":
    case "or":
      return compileJunction(expr.op === "and", expr.args.map(sub), arena);
    case "not":
      return compileNot(sub(expr.arg), arena);
    case "isNull":
      return compileTest(
        sub(expr.arg),
        expr.negated ? [true, true, false] : [false, false, true],
        arena,
      );
    case "case":
      return compileCase(
        expr.type,
        expr.branches.map((branch) => ({ when: sub(branch.when), then: sub(branch.then) })),
        expr.otherwise === null ? null : sub(expr.otherwise),
        arena,
      );
    case "inList":
      if (expr.collation !== null && expr.collation !== "C" && expr.collation !== "default")
        throw new UnsupportedPlanError(`IN under collation ${expr.collation}`);
      return compileInList(
        expr.negated,
        sub(expr.arg),
        expr.list.map(sub),
        expr.list.every((item) => item.op === "literal" || item.op === "param"),
        arena,
      );
    case "like":
      return compileLike(
        expr.mode,
        expr.negated,
        sub(expr.arg),
        sub(expr.pattern),
        expr.escape,
        expr.collation,
        arena,
      );
    case "call":
      return compileCall(expr, context);
  }
}

function compileCall(expr: Extract<ScalarExpr, { op: "call" }>, context: CompileContext): Compiled {
  const { arena } = context;
  const args = expr.args.map((arg) => compileExpr(arg, context));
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
    case "sqlJson":
      return compileSqlJson(expr.fn, expr.type, args, arena);
    case "regex":
      return compileRegex(expr.fn, expr.type, args, arena);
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
    case "coalesce":
      return compileCoalesce(expr.type, args, arena);
    case "nullif": {
      const [a, b] = args;
      if (a === undefined || b === undefined) throw new TypeError("nullif takes two arguments");
      const nullValue = allocateFlat(expr.type, 1);
      nullValue.length = 1;
      nullValue.validity = new Uint32Array(1);
      return compileCase(
        expr.type,
        [
          {
            when: compileCompare("=", a, b, null, arena),
            then: new ConstantNode(expr.type, nullValue),
          },
        ],
        a,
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
