/**
 * Reading stored key forwards (access/key-forwards.ts) at a view: which keys are retired, and what
 * their rows are called now. Recording them is write/key-moves.ts.
 *
 * ## Names of keys
 * A ref is the table's id (4 bytes, big-endian), a form byte, and the key's equality bytes, or past
 * `INLINE_KEY_BYTES` their SHA-256. A digested ref is compared by the stored values too, so two keys
 * with one digest are never taken for each other. Equal refs mean equal keys: `1.0` and `1.00` are
 * one NUMERIC key. The values apart keep each key as it was written. A spent forward's refs hold
 * its ordinal in the place of a key: it only tells of the change.
 *
 * ## A key that holds a reference
 * Where a primary key's columns hold a foreign key (`(order_id, line)`), a parent's rekey changes
 * the child's key too. A key is looked up as given first. Without a forward, the references in it
 * are followed, and the result once more; that result is the key's current name even when no
 * forward leads to it. The key where a forward ends is followed in the same way.
 *
 * ## Cost
 * One index probe a key, and one read for all rows found. A large batch reads the table's retired
 * keys once instead, while there are few (`FILTER_FORWARDS`), so rows without one cost a hash.
 */
import type { CatalogView, TableDef } from "../access/catalog.js";
import {
  ForwardColumn,
  ForwardIndex,
  KEY_FORWARDS_TABLE,
  KEY_FORWARDS_TABLE_ID,
  type KeyForwards,
} from "../access/key-forwards.js";
import type { MaybePromise } from "../access/key-index.js";
import { StoreCorruptionError } from "../storage-errors.js";
import { sha256 } from "../hash/sha256.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { encodeEqualityKey, encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { layoutOf, type PhysicalType } from "../types.js";
import { int64At } from "../vector/int64.js";
import {
  coefficientAt,
  scaleAt,
  specialAt,
  type FlatVector,
  type Int64Values,
  type Int128Values,
  type Vector,
} from "../vector/vector.js";
import { INT128_MAX, INT128_MIN, setInt128 } from "../vector/int128.js";
import { ByteReader, ByteWriter, byteString, need } from "./bytes.js";
import {
  decodeColumn,
  encodeColumn,
  gatherExactColumn,
  isNullAt,
  pastInt128,
  sourceSlot,
  type SourceSlot,
} from "./columns.js";
import { readRowColumns } from "./rows.js";
import type { SnapshotImpl, TableSnapshotImpl, ViewIndex } from "./view.js";

const INLINE_KEY_BYTES = 200;
/** The most forwards whose keys a statement holds to pass over the rows of a large batch. */
export const FILTER_FORWARDS = 4096;
/** Batches up to this many rows look their keys up one by one. */
const PROBED_ROWS = 64;
/** Forwards read at once: at the largest keys a few MiB. */
const READ_FORWARDS = 128;

export interface StoredForward {
  readonly rowId: number;
  readonly ordinal: number;
  readonly fromRef: Uint8Array;
  readonly from: Uint8Array;
  readonly toRef: Uint8Array;
  readonly to: Uint8Array;
  readonly noticedTo: Uint8Array | null;
  readonly expiresAt: number;
}

/** Ordinals of access/key-changes.ts, kept in the row whose own ordinal is 0. */
export interface ForwardLedger {
  /** The last one given. */
  readonly last: number;
  /** Clean-up has been through all up to here. */
  readonly cleaned: number;
  /** The last one whose forward is gone before its table. */
  readonly lost: number;
}
export const NO_LEDGER: ForwardLedger = { last: 0, cleaned: 0, lost: 0 };

/** The same number of forwards; null for one that leads nowhere now. */
export type SettleForwards = (
  found: ReadonlyArray<StoredForward | null>,
) => MaybePromise<ReadonlyArray<StoredForward | null>>;

/** Reads rows of a table of the view under the caller's memory. */
export type ReadForwardRows = (
  table: TableSnapshotImpl,
  rowIds: readonly number[],
  columnIds: ReadonlySet<number>,
) => MaybePromise<readonly Vector[]>;

// ── Codecs ─────────────────────────────────────────────────────────────────────────────────────

const LEDGER_REF = new Uint8Array(4);
const BYTES: PhysicalType = { kind: "bytes" };
const INT64: PhysicalType = { kind: "int64" };

export function keyRef(tableId: number, key: Uint8Array): Uint8Array {
  const inline = key.length <= INLINE_KEY_BYTES;
  const name = inline ? key : sha256(key);
  const ref = new Uint8Array(5 + name.length);
  new DataView(ref.buffer).setUint32(0, tableId);
  ref[4] = inline ? 0 : 1;
  ref.set(name, 5);
  return ref;
}

/** Both refs of a forward that leads nowhere: a row was given its key back. */
export function spentRef(tableId: number, ordinal: number): Uint8Array {
  const ref = new Uint8Array(13);
  const view = new DataView(ref.buffer);
  view.setUint32(0, tableId);
  ref[4] = SPENT;
  view.setBigUint64(5, BigInt(ordinal));
  return ref;
}
const SPENT = 2;
export const isSpent = (ref: Uint8Array): boolean => ref[4] === SPENT;

export const refTable = (ref: Uint8Array): number =>
  new DataView(ref.buffer, ref.byteOffset, ref.byteLength).getUint32(0);

const refKey = (ref: Uint8Array): Uint8Array => encodeEqualityKey([{ type: BYTES, value: ref }]);
const ordinalKey = (ordinal: number): Uint8Array =>
  encodeEqualityKey([{ type: INT64, value: BigInt(ordinal) }]);

/** Whether two one-row vectors hold the same value, written the same way. */
export function sameValue(a: Vector, b: Vector): boolean {
  const [noA, noB] = [isNullAt(a, 0), isNullAt(b, 0)];
  return noA || noB ? noA === noB : sameBytes(encodeKeyValues([a], 0), encodeKeyValues([b], 0));
}

export const sameBytes = (a: Uint8Array, b: Uint8Array): boolean =>
  a.length === b.length && a.every((byte, k) => byte === b[k]);

/** Writes one value the same way whatever its vector's numbers are held in. */
function encodeValue(slot: SourceSlot, out: ByteWriter): void {
  const { flat, index } = slot;
  const data = need(flat).data;
  if (data.layout === "int64") {
    const { repr, values } = data.values;
    const value = repr === "safe" ? (values[index] ?? 0) : (values[index] ?? 0n);
    encodeColumn(
      { ...one(need(flat).type), data: { layout: "int64", values: integer(value) } },
      0,
      1,
      out,
    );
  } else if (data.layout === "decimal") {
    const special = specialAt(data, index);
    const value = special === 0 ? coefficientAt(data, index) : 0n;
    if (value < INT128_MIN || value > INT128_MAX) throw pastInt128();
    let coefficients: Int64Values | Int128Values;
    if (BigInt.asIntN(64, value) === value) coefficients = integer(value);
    else {
      coefficients = { repr: "int128", limbs: new Uint32Array(4) };
      setInt128(coefficients.limbs, 0, value);
    }
    encodeColumn(
      {
        ...one(need(flat).type),
        data: {
          layout: "decimal",
          scale: scaleAt(data, index),
          scales: null,
          coefficients,
          specials: special === 0 ? null : Uint8Array.of(special),
        },
      },
      0,
      1,
      out,
    );
  } else encodeColumn({ ...need(flat), validity: null }, index, 1, out);
}

const one = (type: PhysicalType) => ({ form: "flat", type, length: 1, validity: null }) as const;
const integer = (value: number | bigint): Int64Values =>
  Number.isSafeInteger(Number(value))
    ? { repr: "safe", values: Float64Array.of(Number(value)) }
    : { repr: "int64", values: BigInt64Array.of(BigInt(value)) };

/** Lossless one-row images of row `row` of the key columns `vectors`. */
export function encodeKeyValues(vectors: readonly Vector[], row: number): Uint8Array {
  const out = new ByteWriter(32 * vectors.length);
  const slot: SourceSlot = { flat: null, index: -1 };
  for (const vector of vectors) {
    sourceSlot(vector, row, slot);
    if (slot.index < 0) throw new TypeError("A primary key holds no NULL");
    const at = out.length;
    out.u32(0);
    encodeValue(slot, out);
    const length = out.length - at - 4;
    out.view.setUint32(at, length, true);
  }
  return out.bytes.slice(0, out.length);
}

export function splitKeyValues(bytes: Uint8Array, columns: number): Uint8Array[] {
  const reader = new ByteReader(bytes);
  const images: Uint8Array[] = [];
  for (let c = 0; c < columns; c++) images.push(reader.raw(reader.u32()));
  if (!reader.done) throw new StoreCorruptionError("A stored key has trailing bytes");
  return images;
}

export const decodeKeyValues = (bytes: Uint8Array, types: readonly PhysicalType[]): FlatVector[] =>
  splitKeyValues(bytes, types.length).map((image, c) => decodeColumn(image, need(types[c])));

export function encodeLedger({ last, cleaned, lost }: ForwardLedger): Uint8Array {
  const out = new ByteWriter(24);
  for (const ordinal of [last, cleaned, lost]) out.f64(ordinal);
  return out.bytes.slice(0, out.length);
}

function decodeLedger(bytes: Uint8Array): ForwardLedger {
  const reader = new ByteReader(bytes);
  const ledger = { last: reader.f64(), cleaned: reader.f64(), lost: reader.f64() };
  const valid = (ordinal: number) => Number.isSafeInteger(ordinal) && ordinal >= 0;
  if (!reader.done || !Object.values(ledger).every(valid) || ledger.cleaned > ledger.last)
    throw new StoreCorruptionError("The record of key changes is not valid");
  return ledger;
}

// ── Rows of the forwards table ─────────────────────────────────────────────────────────────────

export interface NewForward {
  readonly ordinal: number;
  readonly fromRef: Uint8Array;
  readonly from: Uint8Array;
  readonly toRef: Uint8Array;
  readonly to: Uint8Array;
  readonly noticedTo: Uint8Array | null;
  readonly expiresAt: number;
}

export const ledgerRow = (ledger: ForwardLedger): NewForward => ({
  ordinal: 0,
  fromRef: LEDGER_REF,
  from: EMPTY,
  toRef: LEDGER_REF,
  to: encodeLedger(ledger),
  noticedTo: null,
  expiresAt: Number.MAX_SAFE_INTEGER,
});

const EMPTY = new Uint8Array(0);

export function bytesVector(values: ReadonlyArray<Uint8Array | null>): FlatVector {
  const offsets = new Int32Array(values.length + 1);
  let validity: Uint32Array | null = null;
  for (const [k, value] of values.entries()) {
    offsets[k + 1] = (offsets[k] ?? 0) + (value?.length ?? 0);
    if (value === null)
      validity ??= new Uint32Array(Math.ceil(values.length / 32)).fill(0xffff_ffff);
  }
  const bytes = new Uint8Array(offsets[values.length] ?? 0);
  for (const [k, value] of values.entries())
    if (value !== null) bytes.set(value, offsets[k]);
    else if (validity !== null) validity[k >>> 5] = (validity[k >>> 5] ?? 0) & ~(1 << (k & 31));
  return {
    form: "flat",
    type: BYTES,
    length: values.length,
    validity,
    data: { layout: "varlen", bytes, offsets },
  };
}

const numbersVector = (values: readonly number[]): FlatVector => ({
  form: "flat",
  type: INT64,
  length: values.length,
  validity: null,
  data: { layout: "int64", values: { repr: "safe", values: Float64Array.from(values) } },
});

/** The forwards table's columns for `rows`, in catalog order. */
export const forwardColumns = (rows: readonly NewForward[]): FlatVector[] => [
  numbersVector(rows.map((row) => row.ordinal)),
  bytesVector(rows.map((row) => row.fromRef)),
  bytesVector(rows.map((row) => row.from)),
  bytesVector(rows.map((row) => row.toRef)),
  bytesVector(rows.map((row) => row.to)),
  bytesVector(rows.map((row) => row.noticedTo)),
  numbersVector(rows.map((row) => row.expiresAt)),
];

const ALL_COLUMNS: ReadonlySet<number> = new Set(KEY_FORWARDS_TABLE.columns.map(({ id }) => id));
const REF_COLUMN: ReadonlySet<number> = new Set([
  need(KEY_FORWARDS_TABLE.columns[ForwardColumn.fromRef]).id,
]);

function bytesAt(vector: Vector | undefined, row: number): Uint8Array | null {
  const slot: SourceSlot = { flat: null, index: -1 };
  sourceSlot(need(vector), row, slot);
  if (slot.index < 0) return null;
  const { data } = need(slot.flat);
  if (data.layout !== "varlen") throw new StoreCorruptionError("A key forward has another layout");
  return data.bytes.slice(data.offsets[slot.index], data.offsets[slot.index + 1]);
}

function numberAt(vector: Vector | undefined, row: number): number {
  const slot: SourceSlot = { flat: null, index: -1 };
  sourceSlot(need(vector), row, slot);
  const { data } = need(slot.flat);
  if (data.layout !== "int64" || slot.index < 0)
    throw new StoreCorruptionError("A key forward has another layout");
  return Number(int64At(data.values, slot.index));
}

// ── Keys of rows ───────────────────────────────────────────────────────────────────────────────

/**
 * Calls `each` with the equality key of every row `rows` names (all when null) whose key holds no
 * NULL. The bytes are borrowed until it returns.
 */
export function eachKey(
  columns: readonly Vector[],
  rows: Uint16Array | null,
  count: number,
  each: (row: number, key: Uint8Array) => void,
): void {
  const vectors = columns.map((vector) => ({
    vector,
    direction: "asc" as const,
    nulls: "first" as const,
  }));
  const selection = rows === null ? null : { rows, count };
  const length = columns[0]?.length ?? 0;
  try {
    for (let from = 0; from < count;) {
      const result = encodeKeyBatch(
        "equality",
        vectors,
        { length: selection === null ? count : length, selection },
        scratch,
        from,
      );
      if (result.encoded === 0) throw new RangeError("A key does not fit its buffer");
      for (let k = 0; k < result.encoded; k++) {
        const row = rows === null ? from + k : (rows[from + k] ?? 0);
        if (!columns.some((vector) => isNullAt(vector, row))) each(row, scratch.key(k));
      }
      from += result.encoded;
    }
  } finally {
    scratch.writer.reset();
  }
}

/** A copy of the equality key of row `row`, which holds no NULL. */
export function rowKey(columns: readonly Vector[], row: number): Uint8Array {
  let copy = EMPTY;
  eachKey(columns, Uint16Array.of(row), 1, (_, key) => (copy = key.slice()));
  return copy;
}

/** One for all callers: `eachKey` is done with it before it returns. */
const scratch = new KeyBatch({ allocate: () => true, free: () => undefined });

/** A table's row columns in catalog order; the ones no key names may be missing. */
export type KeyRow = ReadonlyArray<Vector | undefined>;

/** The vectors of `columnIds` among a table's row columns. */
export const keyColumns = (
  table: Pick<TableDef, "columns">,
  columnIds: readonly number[],
  vectors: KeyRow,
): Vector[] =>
  columnIds.map((id) => need(vectors[table.columns.findIndex((column) => column.id === id)]));

export function primaryIndex(table: TableDef) {
  return table.primaryKey === null
    ? undefined
    : table.indexes.find((index) => index.id === table.primaryKey);
}

export function keyTypes(table: TableDef): PhysicalType[] {
  return need(primaryIndex(table)).columnIds.map(
    (id) => need(table.columns.find((column) => column.id === id)).type,
  );
}

// ── Forwards at a view ─────────────────────────────────────────────────────────────────────────

/** Whether the view shows a stored forward (or the record of one). */
export function hasForwards(view: SnapshotImpl): boolean {
  const table = view.state.tables.get(KEY_FORWARDS_TABLE_ID);
  if (table === undefined) return false;
  if (table.groups.count > 0) return true;
  for (const memtable of table.memtables) if (memtable.visibleRows(view.bound) > 0) return true;
  return false;
}

export class ForwardView implements KeyForwards {
  /** False when nothing is stored: every other call may be skipped. */
  readonly any: boolean;
  /** Per table, hashes of its retired keys. */
  readonly #filters = new Map<number, ReadonlySet<number>>();
  #stored: number | null = null;

  constructor(
    readonly view: SnapshotImpl,
    readonly catalog: CatalogView,
    readonly read: ReadForwardRows,
    /** What a statement that has written since makes of the forwards it finds. */
    readonly settle: SettleForwards | null = null,
  ) {
    this.any = hasForwards(view);
  }

  get table(): TableSnapshotImpl {
    return this.view.internalTable(KEY_FORWARDS_TABLE_ID);
  }

  #index(id: number): ViewIndex {
    return this.view.index(KEY_FORWARDS_TABLE_ID, id);
  }

  async rows(rowIds: readonly number[]): Promise<StoredForward[]> {
    const found: StoredForward[] = [];
    for (let from = 0; from < rowIds.length; from += READ_FORWARDS) {
      const part = rowIds.slice(from, from + READ_FORWARDS);
      const columns = await this.read(this.table, part, ALL_COLUMNS);
      for (const [row, rowId] of part.entries())
        found.push({
          rowId,
          ordinal: numberAt(columns[ForwardColumn.ordinal], row),
          fromRef: need(bytesAt(columns[ForwardColumn.fromRef], row)),
          from: need(bytesAt(columns[ForwardColumn.fromValues], row)),
          toRef: need(bytesAt(columns[ForwardColumn.toRef], row)),
          to: need(bytesAt(columns[ForwardColumn.toValues], row)),
          noticedTo: bytesAt(columns[ForwardColumn.noticedTo], row),
          expiresAt: numberAt(columns[ForwardColumn.expiresAt], row),
        });
    }
    return found;
  }

  async ledger(): Promise<ForwardLedger & { readonly rowId: number | null }> {
    if (!this.any) return { ...NO_LEDGER, rowId: null };
    const [row] = await this.byOrdinal([0]);
    if (row === undefined) throw new StoreCorruptionError("Key forwards without their record");
    return { ...decodeLedger(row.to), rowId: row.rowId };
  }

  /** The forwards that have one of `ordinals`, in their order. */
  async byOrdinal(ordinals: readonly number[]): Promise<StoredForward[]> {
    const index = this.#index(ForwardIndex.ordinal);
    const found: number[] = [];
    const one: number[] = [];
    for (const ordinal of ordinals) {
      const done = index.resolve(ordinalKey(ordinal), one);
      if (done instanceof Promise) await done;
      found.push(...one);
    }
    return this.rows(found);
  }

  /** The forward from each of `keys` (equality bytes) of a table, whatever its expiry. */
  async from(
    tableId: number,
    keys: readonly Uint8Array[],
  ): Promise<ReadonlyArray<StoredForward | null>> {
    const found = new Array<StoredForward | null>(keys.length).fill(null);
    const index = this.#index(ForwardIndex.from);
    const rowIds: number[] = [];
    const at: number[] = [];
    const one: number[] = [];
    for (const [k, key] of keys.entries()) {
      const done = index.resolve(refKey(keyRef(tableId, key)), one);
      if (done instanceof Promise) await done;
      const [rowId] = one;
      if (rowId === undefined) continue;
      rowIds.push(rowId);
      at.push(k);
    }
    // Many keys of a batch are often one (the references of an order's lines).
    const distinct = [...new Set(rowIds)];
    const forwards = new Map(
      (await this.rows(distinct)).map((forward) => [forward.rowId, forward]),
    );
    for (const [n, rowId] of rowIds.entries()) {
      const k = need(at[n]);
      const forward = need(forwards.get(rowId));
      if (this.#names(tableId, forward.fromRef, forward.from, need(keys[k]))) found[k] = forward;
    }
    return this.settle === null || distinct.length === 0 ? found : this.settle(found);
  }

  /** The rows of the forwards that may end at each of `keys` (`endsAt` tells). */
  async endingAt(tableId: number, keys: readonly Uint8Array[]): Promise<number[][]> {
    const found: number[][] = [];
    const index = this.#index(ForwardIndex.to);
    const some: number[] = [];
    for (const key of keys) {
      const done = index.resolve(refKey(keyRef(tableId, key)), some);
      if (done instanceof Promise) await done;
      found.push([...some]);
    }
    return found;
  }

  endsAt(tableId: number, forward: StoredForward, key: Uint8Array): boolean {
    return this.#names(tableId, forward.toRef, forward.to, key);
  }

  /** A digested ref says only that two keys are probably one. */
  #names(tableId: number, ref: Uint8Array, values: Uint8Array, key: Uint8Array): boolean {
    if (ref[4] === 0) return true;
    return sameBytes(key, this.keyOf(tableId, values));
  }

  /** The equality key of stored values. */
  keyOf(tableId: number, values: Uint8Array): Uint8Array {
    return rowKey(decodeKeyValues(values, keyTypes(need(this.catalog.table(tableId)))), 0);
  }

  /** The hashes of a table's retired keys, or null when looking up `count` rows reads less. */
  async #filter(tableId: number, count: number): Promise<ReadonlySet<number> | null> {
    const known = this.#filters.get(tableId);
    if (known !== undefined) return known;
    if (this.#stored === null) {
      const { groups, memtables } = this.table.tableView;
      this.#stored = groups.liveRowCount;
      for (const memtable of memtables) this.#stored += memtable.visibleRows(this.view.bound);
    }
    if (count <= PROBED_ROWS || this.#stored > Math.min(FILTER_FORWARDS, 4 * count)) return null;
    const low = new Uint8Array(4);
    const high = new Uint8Array(4);
    new DataView(low.buffer).setUint32(0, tableId);
    new DataView(high.buffer).setUint32(0, tableId + 1);
    const rows = await this.#index(ForwardIndex.from).collect({
      lower: { key: refKey(low), kind: "atLeast" },
      upper: { key: refKey(high), kind: "before" },
    });
    const filter = new Set<number>();
    for (let from = 0; from < rows.length; from += STEP_REFS) {
      const part = rows.slice(from, from + STEP_REFS).map(({ rowId }) => rowId);
      const columns = await this.read(this.table, part, REF_COLUMN);
      for (const row of part.keys()) {
        const ref = need(bytesAt(columns[ForwardColumn.fromRef], row));
        filter.add(ref[4] === 0 ? xxHash32(ref, 0, 5, ref.length) : DIGESTED);
      }
    }
    this.#filters.set(tableId, filter);
    return filter;
  }

  /** The rows whose key may be retired: every one that is, and few others. */
  async #candidates(
    tableId: number,
    columns: readonly Vector[],
    rows: Uint16Array | null,
    count: number,
  ): Promise<{ readonly rows: number[]; readonly keys: Uint8Array[] }> {
    const found = { rows: [] as number[], keys: [] as Uint8Array[] };
    const filter = await this.#filter(tableId, count);
    if (filter?.size === 0) return found;
    eachKey(columns, rows, count, (row, key) => {
      if (filter !== null) {
        const hash = key.length <= INLINE_KEY_BYTES ? xxHash32(key, 0, 0, key.length) : DIGESTED;
        if (!filter.has(hash)) return;
      }
      found.rows.push(row);
      found.keys.push(key.slice());
    });
    return found;
  }

  /** The stored forward from the key of each row that has one, by row. */
  async retired(
    tableId: number,
    columns: readonly Vector[],
    rows: Uint16Array | null,
    count: number,
  ): Promise<Map<number, StoredForward>> {
    const forwards = new Map<number, StoredForward>();
    const candidates = await this.#candidates(tableId, columns, rows, count);
    if (candidates.keys.length === 0) return forwards;
    for (const [k, forward] of (await this.from(tableId, candidates.keys)).entries())
      if (forward !== null) forwards.set(need(candidates.rows[k]), forward);
    return forwards;
  }

  /**
   * The current key of every row whose key columns `columns` (in key order) name a row of `table`
   * by an old key, as one-row vectors, by row.
   *
   * A key is followed as given; one without a forward has the references in it replaced, and is
   * followed as it then reads. So is the key where a forward ends: it stays behind when its
   * references move while no row holds it.
   */
  async resolve(
    { id: tableId }: Pick<TableDef, "id">,
    columns: readonly Vector[],
    rows: Uint16Array | null,
    count: number,
    now: number,
    within: ReadonlySet<number> = NOWHERE,
  ): Promise<Map<number, readonly Vector[]>> {
    const current = new Map<number, readonly Vector[]>();
    if (!this.any) return current;
    const table = need(this.catalog.table(tableId));
    const types = keyTypes(table);
    const ends = (forward: StoredForward | null | undefined): readonly Vector[] | null =>
      forward == null || forward.expiresAt <= now ? null : decodeKeyValues(forward.to, types);
    for (const [row, forward] of await this.retired(table.id, columns, rows, count)) {
      const key = ends(forward);
      if (key !== null) current.set(row, key);
    }
    const held = referencesInKey(this.catalog, table).filter(
      ({ parent }) => !within.has(parent.id),
    );
    if (held.length === 0) return current;
    const inside = new Set(within).add(table.id);
    const length =
      rows === null ? count : 1 + rows.subarray(0, count).reduce((a, b) => (a > b ? a : b), 0);
    const passed = new Map<number, Set<string>>();
    let active = rows;
    let size = count;
    while (size > 0) {
      const keys =
        current.size === 0
          ? columns
          : columns.map((vector, c) =>
              withRows(
                vector,
                length,
                new Map([...current].map(([row, key]) => [row, need(key[c])])),
              ),
            );
      const renamed = await this.#replaceReferences(held, keys, active, size, now, inside);
      const again = [...renamed].map(([row, key]) => ({ row, key, name: rowKey(key, 0) }));
      const forwards = await this.from(
        table.id,
        again.map(({ name }) => name),
      );
      const onward: number[] = [];
      for (const [k, { row, key, name }] of again.entries()) {
        const next = ends(forwards[k]);
        const seen = passed.get(row) ?? new Set();
        passed.set(row, seen);
        // A parent that took the key of a deleted one can lead back to where this began.
        const known = seen.size;
        if (next === null || seen.add(byteString(name)).size === known) current.set(row, key);
        else {
          current.set(row, next);
          onward.push(row);
        }
      }
      active = Uint16Array.from(onward.sort((a, b) => a - b));
      size = active.length;
    }
    return current;
  }

  /** The keys of the rows with the current references in them, where one was retired. */
  async #replaceReferences(
    held: readonly HeldReference[],
    columns: readonly Vector[],
    rows: Uint16Array | null,
    count: number,
    now: number,
    within: ReadonlySet<number>,
  ): Promise<Map<number, Vector[]>> {
    const renamed = new Map<number, Vector[]>();
    for (const { parent, positions } of held) {
      const part = positions.map((position) => need(columns[position]));
      for (const [row, key] of await this.resolve(parent, part, rows, count, now, within)) {
        let whole = renamed.get(row);
        if (whole === undefined)
          renamed.set(row, (whole = columns.map((vector) => oneRow(vector, row))));
        for (const [k, position] of positions.entries()) whole[position] = need(key[k]);
      }
    }
    return renamed;
  }
}

const NOWHERE: ReadonlySet<number> = new Set();
/** Refs (at most 205 bytes each) read at once. */
const STEP_REFS = 1024;
/** Every digested key of a filter: `xxHash32` gives no negative number. */
const DIGESTED = -1;

/** Forwards at a committed or statement view, read under the write path's own budget. */
export const forwardsAt = (view: SnapshotImpl): ForwardView =>
  new ForwardView(view, view.catalog, (table, rowIds, columnIds) =>
    readRowColumns(table, rowIds, columnIds),
  );

/** The first `length` values of `vector`, with others in the rows `replaced` names. */
export function withRows(
  vector: Vector,
  length: number,
  replaced: ReadonlyMap<number, Vector>,
): FlatVector {
  const { type } = vector;
  const at = (row: number, out: SourceSlot): void => {
    const other = replaced.get(row);
    if (other === undefined) sourceSlot(vector, row, out);
    else sourceSlot(other, 0, out);
  };
  if (layoutOf(type) !== "decimal") return gatherExactColumn(type, length, at);
  const validity = new Uint32Array(Math.ceil(length / 32));
  const scales = new Uint16Array(length);
  const specials = new Uint8Array(length);
  const values = new Array<bigint>(length).fill(0n);
  const slot: SourceSlot = { flat: null, index: -1 };
  for (let row = 0; row < length; row++) {
    at(row, slot);
    const data = slot.flat?.data;
    if (slot.index < 0 || data?.layout !== "decimal") continue;
    validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
    scales[row] = scaleAt(data, slot.index);
    specials[row] = specialAt(data, slot.index);
    values[row] = coefficientAt(data, slot.index);
  }
  return {
    form: "flat",
    type,
    length,
    validity,
    data: {
      layout: "decimal",
      scale: null,
      scales,
      coefficients: { repr: "wide", values },
      specials,
    },
  };
}

/** Row `row` of a vector as a one-row vector. */
export function oneRow(vector: Vector, row: number): Vector {
  const slot: SourceSlot = { flat: null, index: -1 };
  sourceSlot(vector, row, slot);
  if (slot.index < 0) throw new TypeError("A key holds no NULL here");
  const writer = new ByteWriter(64);
  encodeValue(slot, writer);
  return decodeColumn(writer.bytes.slice(0, writer.length), vector.type);
}

export interface HeldReference {
  readonly parent: TableDef;
  /** Which of the holder's columns make the parent's key, in its order. */
  readonly positions: readonly number[];
}

const heldInKey = new WeakMap<TableDef, { catalog: CatalogView; held: HeldReference[] }>();

/** The foreign keys on a table's primary-key columns alone, in creation order. */
function referencesInKey(catalog: CatalogView, table: TableDef): readonly HeldReference[] {
  const known = heldInKey.get(table);
  if (known?.catalog === catalog) return known.held;
  const held = followedReferences(catalog, table, need(primaryIndex(table)).columnIds);
  heldInKey.set(table, { catalog, held });
  return held;
}

/** The tables whose forwards decide what keys of `tableIds` are called now. */
export function tablesInKeys(
  catalog: CatalogView,
  tableIds: Iterable<number>,
): ReadonlySet<number> {
  const found = new Set(tableIds);
  for (const id of found) {
    const table = catalog.table(id);
    if (table === undefined || primaryIndex(table) === undefined) continue;
    for (const { parent } of referencesInKey(catalog, table)) found.add(parent.id);
  }
  return found;
}

/** The foreign keys of `table` that name a primary key and lie within `columnIds`. */
export function followedReferences(
  catalog: CatalogView,
  table: TableDef,
  columnIds: readonly number[],
): HeldReference[] {
  return [...table.foreignKeys]
    .sort((a, b) => a.id - b.id)
    .flatMap((fk) => {
      const parent = catalog.table(fk.parentTableId);
      if (parent?.primaryKey !== fk.parentIndexId) return [];
      const positions = fk.columnIds.map((id) => columnIds.indexOf(id));
      return positions.includes(-1) ? [] : [{ parent, positions }];
    });
}
