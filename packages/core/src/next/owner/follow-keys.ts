/**
 * The current keys for the constants of a statement that name a row by a retired key, at the
 * statement's own snapshot. lower/key-uses.ts finds the constants and writes the statement with
 * them; the statement then runs as one that names the current keys.
 *
 * A constant is evaluated and compared as the statement does it: one that no key of its column can
 * equal (`1.5` for an integer key, a NULL, a value the column refuses) is left as it is, and one
 * whose evaluation fails is left for the statement to meet the error.
 */
import type { CatalogView, TableDef } from "../access/catalog.js";
import type { KeyForwards } from "../access/key-forwards.js";
import { BatchInputSource } from "../exec/batch-input.js";
import { ExecutionError } from "../exec/errors.js";
import type { BatchInput, BatchInputColumn } from "../exec/executor.js";
import { compileExpr } from "../exec/kernels/compile.js";
import { isValidSlot, OutputArena, type Compiled } from "../exec/kernels/vectors.js";
import { bindParameter, clockParameter, nullParameter } from "../exec/parameters.js";
import { ensureRowExpressionHost } from "../exec/row-expr-host.js";
import type { ScalarExpr } from "../ir/ir.js";
import { operandsOf } from "../ir/operands.js";
import type { KeyConstant, KeyUse, KeyUses } from "../lower/key-uses.js";
import { resultColumn, sqlTypeName } from "../lower/result.js";
import { MemoryAdmissionError, type Grant, type MemoryGovernor } from "../memory/governor.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import { BATCH_ROWS, type Batch, type FlatVector, type Vector } from "../vector/vector.js";
import { need } from "../write/bytes.js";
import { sourceSlot, type SourceSlot } from "../write/columns.js";
import { followedReferences, keyTypes, oneRow, primaryIndex } from "../write/key-forwards.js";
import { withRows } from "../write/key-moves.js";
import type { WireValue } from "./protocol.js";
import { scalarValue } from "./result-values.js";

export interface FollowKeysOptions {
  readonly uses: KeyUses;
  readonly params: readonly WireValue[];
  readonly forwards: KeyForwards;
  readonly catalog: CatalogView;
  /** The owner's clock, for the forwards. */
  readonly now: number;
  /** What `now()` is in the statement, in stored microseconds. */
  readonly statementTime: bigint;
  readonly governor: MemoryGovernor;
  readonly grant: Grant;
  readonly signal: AbortSignal;
}

/** What a constant is replaced with: a key, or an array of keys. */
export interface CurrentKey {
  readonly type: PhysicalType;
  readonly value: WireValue;
}

const TIMESTAMP: PhysicalType = { kind: "timestamp", zoned: true };
const ONE_ROW: Batch = { length: 1, columns: [], selection: null };
const VALUE_BYTES = 64;

/** The memory `followKeys` starts with, besides that of its batches. */
export const followKeysBytes = (uses: KeyUses): number =>
  64 * 1024 + 16 * VALUE_BYTES * uses.constants.length;

/** Which of `KeyUses.constants` name a retired key, and the current one. */
export async function followKeys(
  options: FollowKeysOptions,
): Promise<ReadonlyMap<number, CurrentKey>> {
  const follower = new Follower(options);
  try {
    await follower.run();
    return follower.replaced;
  } finally {
    follower.close();
  }
}

/** How a view's text writes a current key. */
export function keyLiteral({ type, value }: CurrentKey): string {
  if (type.kind === "array" && Array.isArray(value)) {
    const members = (value as readonly WireValue[]).map((member) =>
      member === null ? "NULL" : keyLiteral({ type: type.element, value: member }),
    );
    return `ARRAY[${members.join(", ")}]`;
  }
  const text =
    value instanceof Uint8Array
      ? `\\x${[...value].map((byte) => byte.toString(16).padStart(2, "0")).join("")}`
      : String(value as string | number | bigint | boolean);
  const quoted = `'${text.replaceAll("'", "''")}'`;
  // A quoted value compared with an enum is one of its labels, whatever schema names the type.
  return type.kind === "enum" ? quoted : `CAST(${quoted} AS ${sqlTypeName(type)})`;
}

function parametersIn(expr: ScalarExpr, slots = new Set<number>()): ReadonlySet<number> {
  if (expr.op === "param") slots.add(expr.slot);
  for (const operand of operandsOf(expr)) parametersIn(operand, slots);
  return slots;
}

/** Reads values of `type` as a query returns them, which a parameter and a batch take back. */
function valueReader(type: PhysicalType): (vector: Vector, row: number) => WireValue {
  const slot: SourceSlot = { flat: null, index: -1 };
  const meta = resultColumn({ name: "key", type, nullable: false }, true);
  return (vector, row) => {
    sourceSlot(vector, row, slot);
    if (slot.flat === null || slot.index < 0) return null;
    const value = scalarValue(meta, slot.flat.data, slot.index);
    return (value instanceof Uint8Array ? value.slice() : value) as WireValue;
  };
}

/** Allocates in the grant as it grows. */
function chargeTo(grant: Grant, governor: MemoryGovernor): ByteCharge {
  return {
    allocate(bytes) {
      if (grant.allocate(bytes) || (grant.tryGrow(bytes) && grant.allocate(bytes))) return true;
      throw new MemoryAdmissionError(
        "followed keys",
        governor.usedBytes + bytes,
        governor.capBytes,
      );
    },
    free: (bytes) => {
      grant.free(bytes);
    },
  };
}

function inputSource(
  types: readonly PhysicalType[],
  input: BatchInput,
  { governor, grant, signal }: Pick<FollowKeysOptions, "governor" | "grant" | "signal">,
): BatchInputSource {
  return new BatchInputSource({
    types,
    input,
    grant,
    minimum: 0,
    sizingBytes: governor.capBytes,
    capBytes: governor.capBytes,
    usedBytes: () => governor.usedBytes,
    signal,
    stopped: () => false,
  });
}

export interface FollowBatchOptions extends Pick<
  FollowKeysOptions,
  "forwards" | "now" | "governor" | "grant" | "signal"
> {
  readonly table: TableDef;
  /** The columns of the table's primary key, in its order. */
  readonly keys: BatchInput;
}

/**
 * The keys of a batch write with the current ones in place of the retired ones; null when none is
 * retired, or the write itself refuses one. They stay in the grant.
 */
export async function followBatchKeys(
  options: FollowBatchOptions,
): Promise<readonly BatchInputColumn[] | null> {
  const { forwards, governor, grant, keys, now, table } = options;
  const types = keyTypes(table);
  const each = async (visit: (batch: Batch, from: number) => Promise<void> | void) => {
    const source = inputSource(types, keys, options);
    try {
      let from = 0;
      for (let item = await source.next(); item !== null; item = await source.next()) {
        await visit(item.batch, from);
        from += item.batch.length;
      }
    } finally {
      source.release();
    }
  };
  const current = new Map<number, readonly Vector[]>();
  try {
    await each(async ({ columns, length }, from) => {
      for (const [row, key] of await forwards.resolve(table, columns, null, length, now))
        current.set(from + row, key);
    });
  } catch (error) {
    if (error instanceof ExecutionError && error.sqlState.startsWith("22")) return null;
    throw error;
  }
  if (current.size === 0) return null;
  chargeTo(grant, governor).allocate(VALUE_BYTES * keys.rowCount * types.length);
  const readers = types.map(valueReader);
  const values = types.map((): WireValue[] => []);
  await each(({ columns, length }, from) => {
    for (let row = 0; row < length; row++) {
      const key = current.get(from + row);
      for (const [c, read] of readers.entries())
        need(values[c]).push(
          key === undefined ? read(need(columns[c]), row) : read(need(key[c]), 0),
        );
    }
  });
  return values.map((column) => ({ kind: "values", values: column }));
}

/** Values as keys of a column. */
interface Keys {
  readonly vector: Vector;
  /** The rows that have one; the others equal no key. */
  readonly rows: Uint16Array;
}

class Follower {
  readonly replaced = new Map<number, CurrentKey>();
  readonly #options: FollowKeysOptions;
  readonly #charge: ByteCharge;
  readonly #arenas: OutputArena[] = [];
  readonly #scalars = new Map<number, Vector | null>();
  readonly #slots: FlatVector[] = [];
  readonly #comparisons = new Map<string, { readonly cast: Compiled; readonly equals: Compiled }>();

  constructor(options: FollowKeysOptions) {
    this.#options = options;
    this.#charge = chargeTo(options.grant, options.governor);
  }

  close(): void {
    for (const arena of this.#arenas) arena.close();
  }

  async run(): Promise<void> {
    const { uses, constants } = this.#options.uses;
    const together = new Map<string, KeyUse[]>();
    for (const use of uses) {
      const [only] = use.constants;
      if (only !== undefined && constants[only]?.array === true) {
        await this.#list(use, only);
        continue;
      }
      const name = [use.tableId, ...use.columnIds].join();
      const same = together.get(name);
      if (same === undefined) together.set(name, [use]);
      else same.push(use);
    }
    for (const same of together.values())
      for (let from = 0; from < same.length; from += BATCH_ROWS)
        await this.#rows(same.slice(from, from + BATCH_ROWS));
  }

  /** Uses of the same columns, one key each. */
  async #rows(uses: readonly KeyUse[]): Promise<void> {
    const { constants } = this.#options.uses;
    const first = need(uses[0]);
    const named = uses.flatMap((use) => {
      const key = use.constants.map((at) => this.#scalar(at));
      return key.includes(null) ? [] : [{ use, key: key as Vector[] }];
    });
    if (named.length === 0) return;
    const columns = first.constants.map((at, c) =>
      withRows(
        nullParameter(need(constants[at]).keyType),
        named.length,
        new Map(named.map(({ key }, row) => [row, need(key[c])])),
      ),
    );
    const current = await this.#current(first, columns, null, named.length);
    for (const [row, key] of current)
      for (const [c, vector] of key) {
        const at = need(need(named[row]).use.constants[c]);
        const type = need(constants[at]).keyType;
        if (!this.replaced.has(at))
          this.replaced.set(at, { type, value: valueReader(type)(vector, 0) });
      }
  }

  /** `column = ANY(array)`: the array with the current key of every member. */
  async #list(use: KeyUse, at: number): Promise<void> {
    if (this.replaced.has(at)) return;
    const constant = need(this.#options.uses.constants[at]);
    const { type } = constant.value;
    const array = this.#value(constant.value);
    if (array === null || type.kind !== "array") return;
    // Every member of an array of several dimensions counts.
    const members = (valueReader(type)(array, 0) as readonly WireValue[]).flat(
      Infinity as 1,
    ) as WireValue[];
    this.#charge.allocate(2 * VALUE_BYTES * members.length);
    const input = {
      columns: [{ kind: "values" as const, values: members }],
      rowCount: members.length,
    };
    const source = inputSource([type.element], input, this.#options);
    const read = valueReader(constant.keyType);
    const toKeys = this.#keysOf(constant, type.element);
    const value: WireValue[] = [];
    let follows = false;
    try {
      let from = 0;
      for (let item = await source.next(); item !== null; item = await source.next()) {
        const { length } = item.batch;
        const vector = need(item.batch.columns[0]);
        const { vector: keys, rows } = toKeys(vector, length);
        const current = await this.#current(use, [keys], rows, rows.length);
        follows ||= current.size > 0;
        let next = 0;
        for (let row = 0; row < length; row++) {
          if (rows[next] === row) {
            next++;
            const [key] = current.get(row)?.values() ?? [];
            value.push(key === undefined ? read(keys, row) : read(key, 0));
          } else if (!isValidSlot(vector, row)) value.push(null);
        }
        from += length;
      }
      if (from !== members.length) throw new TypeError("An array's members were not all read");
    } finally {
      source.release();
    }
    if (follows)
      this.replaced.set(at, { type: { kind: "array", element: constant.keyType }, value });
  }

  /**
   * The current keys of rows of the use's columns, by row and then by column: those its own primary
   * key leads to, and then those of its references, in the order they were made.
   */
  async #current(
    { tableId, columnIds }: KeyUse,
    columns: readonly Vector[],
    rows: Uint16Array | null,
    count: number,
  ): Promise<ReadonlyMap<number, ReadonlyMap<number, Vector>>> {
    const { catalog, forwards, now, signal } = this.#options;
    const table = need(catalog.table(tableId));
    const found = new Map<number, Map<number, Vector>>();
    if (count === 0) return found;
    const follow = async (keyed: TableDef, positions: readonly number[]) => {
      signal.throwIfAborted();
      const key = positions.map((c) => need(columns[c]));
      for (const [row, current] of await forwards.resolve(keyed, key, rows, count, now)) {
        let own = found.get(row);
        if (own === undefined) found.set(row, (own = new Map<number, Vector>()));
        const decided = own;
        // The first key that follows a column's value decides it.
        if (positions.some((c) => decided.has(c))) continue;
        for (const [k, c] of positions.entries()) own.set(c, need(current[k]));
      }
    };
    const own = primaryIndex(table)?.columnIds.map((id) => columnIds.indexOf(id)) ?? [-1];
    if (!own.includes(-1)) await follow(table, own);
    for (const { parent, positions } of followedReferences(catalog, table, columnIds))
      await follow(parent, positions);
    return found;
  }

  #scalar(at: number): Vector | null {
    const known = this.#scalars.get(at);
    if (known !== undefined) return known;
    const constant = need(this.#options.uses.constants[at]);
    const value = this.#value(constant.value);
    let key: Vector | null = null;
    if (value !== null) {
      const { vector, rows } = this.#keysOf(constant, constant.value.type)(value, 1);
      if (rows.length > 0) key = vector === value ? value : oneRow(vector, 0);
    }
    this.#scalars.set(at, key);
    return key;
  }

  #arena(rows: number): OutputArena {
    const arena = new OutputArena(this.#charge, rows);
    this.#arenas.push(arena);
    return arena;
  }

  /** The constant, or null when it is NULL or has no value. */
  #value(expr: ScalarExpr): Vector | null {
    const slots = this.#slots;
    try {
      for (const slot of parametersIn(expr)) slots[slot] ??= this.#parameter(slot);
      const vector =
        expr.op === "literal"
          ? expr.value
          : expr.op === "param"
            ? need(slots[expr.slot])
            : this.#compile(expr, [], 1, slots).evaluate(ONE_ROW, null);
      return isValidSlot(vector, 0) ? vector : null;
    } catch (error) {
      if (error instanceof ExecutionError) return null;
      throw error;
    }
  }

  #parameter(slot: number): FlatVector {
    const { params, statementTime, uses } = this.#options;
    const type = uses.parameterTypes[slot];
    if (type === undefined) return clockParameter(TIMESTAMP, statementTime);
    return bindParameter(type, params[slot] ?? null, slot, this.#charge);
  }

  #compile(
    expr: ScalarExpr,
    input: readonly PhysicalType[],
    rows: number,
    slots: readonly FlatVector[] = [],
  ) {
    const arena = this.#arena(rows);
    ensureRowExpressionHost(arena);
    return compileExpr(expr, { arena, params: { slots }, input });
  }

  /**
   * Makes keys of the constant's column from values of `type`. What one call returns is good until
   * the next.
   */
  #keysOf(constant: KeyConstant, type: PhysicalType): (vector: Vector, length: number) => Keys {
    const { keyType } = constant;
    if (samePhysicalType(type, keyType))
      return (vector, length) => ({ vector, rows: equalRows(vector, length, null) });
    const make = (vector: Vector, length: number): Keys => {
      const { cast, equals } = this.#comparison(constant, type, length === 1 ? 1 : BATCH_ROWS);
      const keys = cast.evaluate({ length, columns: [vector], selection: null }, null);
      const equal = equals.evaluate({ length, columns: [keys, vector], selection: null }, null);
      return { vector: keys, rows: equalRows(keys, length, equal) };
    };
    return (vector, length) => {
      try {
        return make(vector, length);
      } catch (error) {
        if (!(error instanceof ExecutionError)) throw error;
      }
      // A value of the batch cannot be a key: each on its own.
      const found = new Map<number, Vector>();
      for (let row = 0; length > 1 && row < length; row++) {
        if (!isValidSlot(vector, row)) continue;
        try {
          const { vector: key, rows } = make(oneRow(vector, row), 1);
          if (rows.length > 0) found.set(row, oneRow(key, 0));
        } catch (error) {
          if (!(error instanceof ExecutionError)) throw error;
        }
      }
      return {
        vector: withRows(nullRows(keyType, length), length, found),
        rows: Uint16Array.from(found.keys()),
      };
    };
  }

  #comparison({ equals, keyType }: KeyConstant, type: PhysicalType, rows: number) {
    const name = JSON.stringify([rows, keyType, type]);
    let known = this.#comparisons.get(name);
    if (known === undefined) {
      const input: ScalarExpr = { op: "column", index: 0, type };
      known = {
        cast: this.#compile({ op: "cast", input, type: keyType }, [type], rows),
        equals: this.#compile(equals, [keyType, type], rows),
      };
      this.#comparisons.set(name, known);
    }
    return known;
  }
}

/** The rows of `keys` that have a value, and where `equal` says so. */
function equalRows(keys: Vector, length: number, equal: Vector | null): Uint16Array {
  const rows: number[] = [];
  const read = valueReader(BOOL);
  for (let row = 0; row < length; row++)
    if (isValidSlot(keys, row) && (equal === null || read(equal, row) === true)) rows.push(row);
  return Uint16Array.from(rows);
}

const BOOL: PhysicalType = { kind: "bool" };

const nullRows = (type: PhysicalType, length: number): Vector => ({
  form: "constant",
  type,
  length,
  value: nullParameter(type),
});
