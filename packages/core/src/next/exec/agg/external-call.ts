/** One external group's transition state. DISTINCT follows PostgreSQL's ordered
 * value transitions, including floating SUM/AVG; the input ordinal breaks equal-value ties.
 */
import { noRoom } from "../errors.js";
import type { CheckpointCall } from "./aggregate.js";
import type { StateReader } from "./state-row.js";
import type { AggregateCall } from "../../ir/ir.js";
import type { Grant } from "../../memory/governor.js";
import type { PhysicalType } from "../../types.js";
import type { ByteCharge } from "../../vector/varlen.js";
import { BATCH_ROWS, type Batch, type Selection, type Vector } from "../../vector/vector.js";
import { ColumnStore } from "../column-store.js";
import { Predicate } from "../filter.js";
import { compileExpr, type CompileContext } from "../kernels/compile.js";
import { isValidSlot, slotOf, IDENTITY, type Compiled } from "../kernels/vectors.js";
import type { Operator } from "../pipeline.js";
import { keysEqual, type SortColumn } from "../sort-keys.js";
import { SortOperator, sortMinimumBytes, type SortContext } from "../sort.js";
import { Charge, Pool } from "../spill-pool.js";
import { GroupSort } from "./group-sort.js";
import { SortGrants } from "./sort-grants.js";
import { accumulatorFor, type Accumulator } from "./states.js";

import {
  numericCall,
  externalCallMinimum,
  externalCallDistinct,
  externalCallStepBytes,
} from "./external-call-layout.js";
export { externalCallMinimum, externalCallDistinct } from "./external-call-layout.js";

const ORDINAL: PhysicalType = { kind: "float64" };
const ZERO_GROUPS = new Int32Array(BATCH_ROWS); // Immutable: every row of this group updates slot 0.
const asc = (column: number): SortColumn => ({
  column,
  direction: "asc",
  nulls: "last",
  collation: null,
});
const VALUE_ORDER = [asc(0)];
const NUMERIC_SCRATCH = 384 * 1024;
/** Compiler buffers only: do not reserve unused hash tables in the external recipe. */
export function externalCallArguments(
  call: AggregateCall,
  context: CompileContext,
): {
  argument: Compiled | null;
  filter: Predicate | null;
} {
  const arg = call.args[0];
  return {
    argument: call.fn === "count_star" || arg === undefined ? null : compileExpr(arg, context),
    filter: call.filter === null ? null : new Predicate(call.filter, context),
  };
}

interface ExternalCallHost {
  readonly grants: SortGrants;
  readonly context: CompileContext;
  check(): void;
  pace(): Promise<void>;
  sortContext(grant: Grant): SortContext;
}

/** All retained state and its next resize/emit overlap live in this call's own admitted lane.
 * The pool never waits on another execution's pinned minimum. The host gives every call and
 * each nested sort an independent progress owner as part of one atomic execution admission.
 */
export class ExternalCall {
  readonly #argument: Compiled | null;
  readonly #filter: Predicate | null;
  readonly #rows: Uint16Array;
  readonly #selection: Selection;
  readonly #grant: Grant;
  readonly #capacity: number;
  readonly #scratch: number;
  readonly #pool: Pool;
  readonly #charge: ByteCharge;
  readonly #previous: ColumnStore | null;
  readonly #valueType: PhysicalType | null;
  readonly #types: readonly PhysicalType[];
  readonly #valueGrant: Grant | null;
  readonly #values: GroupSort | null;
  readonly #ordinalGrant: Grant | null;
  readonly #prefixOrdinal: Vector | null;
  #ordinals: SortOperator | null = null;
  #accumulator: Accumulator;
  #used = 0;
  #largest = 0;
  #emitted = 0;
  #output: Vector | null = null;
  #cleanup: Promise<void> | null = null;
  readonly #sorts = new Set<SortOperator>();

  constructor(
    readonly call: AggregateCall,
    readonly host: ExternalCallHost,
    slot: number,
    readonly prefix?: CheckpointCall,
  ) {
    const compiled = externalCallArguments(call, host.context);
    this.#argument = compiled.argument;
    this.#filter = compiled.filter;
    this.#valueType = this.#argument?.type ?? null;
    const minimum = externalCallMinimum(call);
    this.#grant = host.grants.fork(minimum, slot);
    this.#capacity = host.grants.stepCapacity(this.#grant);
    this.#pool = new Pool(new Charge(this.#grant), minimum);
    this.#charge = {
      allocate: (bytes) => {
        if (!this.#pool.allocate(bytes)) return false;
        this.#used += bytes;
        return true;
      },
      free: (bytes) => {
        this.#used -= bytes;
        this.#pool.free(bytes);
      },
    };
    // At most 131072 integer +16383 fractional decimal digits, plus the safe
    // ordinal's <=53 count bits: a coefficient is <62KiB. Precharge alignment/
    // division temporaries and the <=295KiB UTF-16 range-check string BEFORE any
    // BigInt computation. The remaining 256KiB covers state, prepared/output
    // coefficients and metadata, including conservative ownership overlap.
    this.#scratch = numericCall(call) ? NUMERIC_SCRATCH : 0;
    if (!this.#charge.allocate(this.#scratch))
      throw new Error("Numeric aggregate scratch was not admitted");
    if (!this.#charge.allocate(2 * BATCH_ROWS))
      throw new Error("External selection was not admitted");
    this.#rows = new Uint16Array(BATCH_ROWS);
    this.#selection = { rows: this.#rows, count: 0 };
    this.#accumulator = this.#newAccumulator();
    this.#types = this.#valueType === null ? [] : [this.#valueType, ORDINAL];
    this.#previous =
      externalCallDistinct(call) && this.#valueType !== null
        ? new ColumnStore([this.#valueType], this.#charge, { chunkRows: 1, targetBytes: Infinity })
        : null;
    this.#valueGrant =
      this.#previous === null ? null : host.grants.fork(sortMinimumBytes(this.#types), slot + 1);
    this.#ordinalGrant =
      prefix && this.#previous !== null && call.fn !== "count"
        ? host.grants.fork(sortMinimumBytes(this.#types), slot + 2)
        : null;
    this.#prefixOrdinal =
      prefix && this.#previous !== null
        ? (() => {
            if (call.fn !== "count") throw new Error("Prefix DISTINCT restoration requires COUNT");
            if (!this.#charge.allocate(520)) throw noRoom("aggregate", 520, "a DISTINCT count");
            return {
              form: "constant" as const,
              type: ORDINAL,
              length: BATCH_ROWS,
              value: {
                form: "flat" as const,
                type: ORDINAL,
                length: 1,
                validity: null,
                data: { layout: "f64" as const, values: Float64Array.of(-1) },
              },
            };
          })()
        : null;
    this.#values =
      this.#valueGrant &&
      new GroupSort(
        {
          types: this.#types,
          // `sum(DISTINCT x ORDER BY x DESC)` takes its values from the largest down.
          keys: [{ ...asc(0), direction: call.orderBy[0]?.direction ?? "asc" }, asc(1)],
          // A restored member marks later repeats, so there every row goes to the order.
          distinct: prefix ? null : VALUE_ORDER,
        },
        {
          pool: this.#pool,
          sortContext: (grant) => host.sortContext(grant),
          resetSort: (grant) => {
            host.grants.reset(grant);
          },
          spilled: () => undefined,
        },
        this.#valueGrant,
        (batch) => this.#deduplicate(batch),
      );
    this.#restartSorts();
  }
  #newAccumulator(): Accumulator {
    const a = accumulatorFor(
      this.prefix?.stateFn ?? this.call.fn,
      this.prefix?.stateType ?? this.call.type,
      this.#valueType,
      this.#charge,
      { overflowIsNull: this.call.overflow === "null" },
    );
    a.grow(1);
    return a;
  }
  #makeSort(grant: Grant, keys: readonly SortColumn[], sink: Operator): SortOperator {
    const sort = new SortOperator(
      { types: this.#types, keys, limit: null, offset: 0, withTies: false },
      this.host.sortContext(grant),
      sink,
    );
    this.#sorts.add(sort);
    return sort;
  }
  #restartSorts(): void {
    if (this.#ordinalGrant !== null) {
      this.#ordinals = this.#makeSort(this.#ordinalGrant, [asc(1)], {
        push: (batch) => {
          const value = batch.columns[0];
          if (!value) throw new Error("Missing restored DISTINCT candidate");
          this.#accumulator.update(
            value,
            ZERO_GROUPS,
            batch.selection?.rows ?? IDENTITY,
            batch.selection?.count ?? batch.length,
            true,
          );
          return "ready";
        },
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      });
    }
  }
  async restoreState(reader: StateReader, bytes: number): Promise<void> {
    if (!this.prefix || !this.#accumulator.restore) throw new Error("Missing exact prefix restore");
    let width = bytes;
    if (this.call.fn === "min" || this.call.fn === "max") {
      // The host owns the decoded page and its framing. Byte extrema copy only
      // their value field; use the same payload units as add() and admission.
      let payload: number | null = null;
      for (const column of reader.columns)
        if (column.data.layout === "varlen")
          payload = Math.max(
            payload ?? 0,
            (column.data.offsets[reader.row + 1] ?? 0) - (column.data.offsets[reader.row] ?? 0),
          );
      width = payload ?? bytes;
    }
    this.#largest = Math.max(this.#largest, width);
    await this.#room(externalCallStepBytes(externalCallMinimum(this.call), width));
    this.#pool.withStep(() => this.#accumulator.restore?.(0, reader));
    if (this.prefix.mode) reader.number();
  }
  async restoreMember(value: Vector): Promise<void> {
    if (!this.#values || !this.#prefixOrdinal) throw new Error("Missing prefix membership sort");
    const columns = [value, { ...this.#prefixOrdinal, length: 1 }];
    if (isValidSlot(value, 0))
      await this.#values.push({ length: 1, columns, selection: null }, Uint16Array.of(0), 1);
  }
  async restoreMembers(value: Vector, from: number, count: number): Promise<void> {
    if (!this.#values || !this.#prefixOrdinal) throw new Error("Missing prefix membership sort");
    let kept = 0;
    for (let i = 0; i < count; i++) {
      const row = from + i;
      if (isValidSlot(value, row)) this.#rows[kept++] = row;
    }
    if (kept === 0) return;
    const ord: Vector =
      this.#prefixOrdinal.length === value.length
        ? this.#prefixOrdinal
        : { ...this.#prefixOrdinal, length: value.length };
    const input = { length: value.length, columns: [value, ord], selection: null };
    await this.#values.push(input, this.#rows, kept);
  }
  async #room(peak: number): Promise<void> {
    this.host.check();
    // Retained extrema can grow again before they are emitted. Take their whole
    // already-admitted lane once, rather than ask for a second loan while pinning
    // the first. Never turn optional later headroom into a larger capacity target.
    const target = peak > externalCallMinimum(this.call) ? Math.max(peak, this.#capacity) : peak;
    await this.#pool.need(
      Math.max(0, target - this.#used),
      this.#grant,
      this.host.sortContext(this.#grant).signal,
      this.#capacity > externalCallMinimum(this.call),
    );
    this.host.check();
  }
  #width(vector: Vector | null, rows: Uint16Array, count: number): number {
    let largest = 0;
    if (vector === null) return 0;
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      if (!isValidSlot(vector, row)) continue;
      largest = Math.max(largest, this.#widthAt(vector, row));
    }
    return largest;
  }
  #widthAt(vector: Vector, row: number): number {
    const [flat, slot] = slotOf(vector, row);
    return flat.data.layout === "varlen"
      ? (flat.data.offsets[slot + 1] ?? 0) - (flat.data.offsets[slot] ?? 0)
      : 0;
  }
  async add(batch: Batch, from: number, count: number, ordinal: Vector): Promise<void> {
    this.host.check();
    for (let i = 0; i < count; i++) this.#rows[i] = from + i;
    this.#selection.count = count;
    const selected =
      this.#filter?.select({ ...batch, selection: this.#selection }) ?? this.#selection;
    const value = this.#argument?.evaluate(batch, selected) ?? null;
    if (this.#values !== null) {
      let kept = 0;
      for (let k = 0; k < selected.count; k++) {
        const row = selected.rows[k] ?? 0;
        if (value !== null && isValidSlot(value, row)) this.#rows[kept++] = row;
      }
      if (kept !== 0 && value !== null) {
        const input = { length: batch.length, columns: [value, ordinal], selection: null };
        await this.#values.push(input, this.#rows, kept);
      }
    } else {
      // FILTER rows can be sparse; preserve their exact positions and order.
      this.#largest = Math.max(this.#largest, this.#width(value, selected.rows, selected.count));
      await this.#room(externalCallStepBytes(externalCallMinimum(this.call), this.#largest));
      await this.host.pace();
      this.#pool.withStep(() =>
        this.#accumulator.update(value, ZERO_GROUPS, selected.rows, selected.count, true),
      );
    }
    this.host.check();
  }
  async #deduplicate(batch: Batch): Promise<void> {
    const previous = this.#previous,
      value = batch.columns[0];
    if (previous === null || value === undefined)
      throw new Error("Missing external DISTINCT state");
    const length = batch.length;
    if (length === 0) return;
    await this.host.pace();
    const ordinal = this.prefix ? batch.columns[1] : undefined;
    if (this.prefix && !ordinal) throw new Error("Missing prefix member ordinal");
    const ordFlat =
      ordinal?.form === "flat" && ordinal.data.layout === "f64" ? ordinal.data.values : null;
    const flatF64 =
      value.form === "flat" && (value.data.layout === "f64" || value.data.layout === "f32")
        ? value.data.values
        : null;
    const flatI32 =
      value.form === "flat" && (value.data.layout === "i32" || value.data.layout === "bool")
        ? value.data.values
        : null;
    const flatSafeI64 =
      value.form === "flat" && value.data.layout === "int64" && value.data.values.repr === "safe"
        ? value.data.values.values
        : null;
    const flatBigI64 =
      value.form === "flat" && value.data.layout === "int64" && value.data.values.repr === "int64"
        ? value.data.values.values
        : null;
    const valueTypes = [value.type];
    const valueArr = [value];
    let kept = 0;
    for (let row = 0; row < length; row++) {
      let dup: boolean;
      if (row === 0) {
        dup =
          previous.rows > 0 &&
          keysEqual(valueTypes, VALUE_ORDER, previous.vectors(), 0, valueArr, 0);
      } else if (flatF64 !== null) {
        const a = flatF64[row - 1] ?? 0;
        const b = flatF64[row] ?? 0;
        dup = a === b || (a !== a && b !== b);
      } else if (flatI32 !== null) {
        dup = flatI32[row - 1] === flatI32[row];
      } else if (flatSafeI64 !== null) {
        dup = flatSafeI64[row - 1] === flatSafeI64[row];
      } else if (flatBigI64 !== null) {
        dup = flatBigI64[row - 1] === flatBigI64[row];
      } else {
        dup = keysEqual(valueTypes, VALUE_ORDER, valueArr, row - 1, valueArr, row);
      }
      if (dup) continue;
      if (this.prefix) {
        let ordVal: number;
        if (ordFlat !== null) {
          ordVal = ordFlat[row] ?? -1;
        } else if (ordinal !== undefined) {
          const [flat, at] = slotOf(ordinal, row);
          if (flat.data.layout !== "f64") throw new Error("Invalid prefix member ordinal");
          ordVal = flat.data.values[at] ?? -1;
        } else {
          throw new Error("Missing prefix member ordinal");
        }
        if (ordVal < 0) continue;
      }
      this.#rows[kept++] = row;
    }
    const last = length - 1;
    previous.reset(true);
    this.#pool.settle();
    const lastSize = this.#widthAt(value, last);
    const stepSize =
      this.call.fn === "count"
        ? lastSize
        : Math.max(
            lastSize,
            (this.#largest = Math.max(this.#largest, this.#width(value, this.#rows, kept))),
          );
    await this.#room(externalCallStepBytes(externalCallMinimum(this.call), stepSize));
    if (this.#pool.withStep(() => previous.append(valueArr, null, last, 1)) !== 1)
      throw noRoom("aggregate", stepSize, "a DISTINCT value");
    if (kept === 0) return;
    if (this.#ordinals) {
      if (
        this.#ordinals.push({ ...batch, selection: { rows: this.#rows, count: kept } }) ===
        "blocked"
      )
        await this.#ordinals.ready();
    } else {
      this.#pool.withStep(() =>
        this.#accumulator.update(value, ZERO_GROUPS, this.#rows, kept, true),
      );
    }
  }

  async emit(): Promise<Vector> {
    this.host.check();
    if (this.#values !== null) {
      await this.#values.finish();
      if (this.#ordinals) {
        await this.#ordinals.finish();
        await this.#ordinals.closed;
        if (this.#ordinalGrant) this.host.grants.reset(this.#ordinalGrant);
        this.#ordinals = null;
      }
      this.#previous?.reset(true);
      this.#pool.settle();
      this.#sorts.clear();
    }
    const bytes = this.#accumulator.outputBytes(0, 1);
    await this.#room(this.#used + bytes);
    if (!this.#charge.allocate(bytes)) throw noRoom("aggregate", bytes, "a group's result");
    this.#emitted = bytes;
    this.#output = this.#pool.withStep(() =>
      this.prefix && this.prefix.reads !== "own" && this.#accumulator.emitAs
        ? this.#accumulator.emitAs(this.prefix.reads === "average", this.call.type, 0, 1)
        : this.#accumulator.emit(0, 1),
    );
    return this.#output;
  }
  restart(): void {
    this.#output = null;
    this.#charge.free(this.#emitted);
    this.#emitted = 0;
    this.#accumulator.close();
    this.#pool.settle();
    this.#accumulator = this.#newAccumulator();
    this.#largest = 0;
    this.#values?.restart();
    this.#restartSorts();
  }
  abort(reason: unknown): void {
    this.#values?.abort(reason);
    for (const sort of this.#sorts) sort.abort(reason);
  }
  close(): Promise<void> {
    return (this.#cleanup ??= (async () => {
      const results = await Promise.allSettled([
        ...[...this.#sorts].map((s) => s.closed),
        this.#values?.close(),
      ]);
      this.#output = null;
      this.#charge.free(this.#emitted);
      this.#emitted = 0;
      this.#accumulator.close();
      this.#previous?.close();
      this.#sorts.clear();
      this.#ordinals = null;
      this.#charge.free(2 * BATCH_ROWS);
      this.#charge.free(this.#scratch);
      if (this.#prefixOrdinal) this.#charge.free(520);
      this.#pool.close();
      const errors = results
        .filter((r): r is PromiseRejectedResult => r.status === "rejected")
        .map((r) => r.reason as unknown);
      if (errors.length) throw new AggregateError(errors, "External DISTINCT cleanup failed");
    })());
  }
}
