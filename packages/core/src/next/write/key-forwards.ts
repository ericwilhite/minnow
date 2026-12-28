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
import type { KeyRange, MaybePromise } from "../access/key-index.js";
import { DURABLE_CODECS } from "../durable-format.js";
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
  type DecimalData,
  type FlatVector,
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

/** The most forwards whose keys a statement holds to pass over the rows of a large batch. */
export const FILTER_FORWARDS = 4096;
/** Forwards read or written in one step. */
export const STEP_FORWARDS = 512;
/** Bytes of keys in one step, about. */
export const STEP_BYTES = 256 * 1024;
/** Batches up to this many rows look their keys up one by one. */
const PROBED_ROWS = 64;
/** Forwards read at once: at first, and once their keys are known to be short. */
const FIRST_FORWARDS = 32;
const READ_FORWARDS = 128;
/** Bytes of a forward up to which its keys are short. */
const SHORT_FORWARD_BYTES = 2_048;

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

/** What a ref holds after its table's id: a key, a long key's digest, or a spent one's ordinal. */
const {
  inlineKeyBytes: INLINE_KEY_BYTES,
  refKind: { key: INLINE, digest: DIGEST, spent: SPENT },
} = DURABLE_CODECS.keyForwards;
/** (The ledger's ref has none.) */
const refKind = (ref: Uint8Array): number => ref[4] ?? INLINE;

export function keyRef(tableId: number, key: Uint8Array): Uint8Array {
  const inline = key.length <= INLINE_KEY_BYTES;
  const name = inline ? key : sha256(key);
  const ref = new Uint8Array(5 + name.length);
  new DataView(ref.buffer).setUint32(0, tableId);
  ref[4] = inline ? INLINE : DIGEST;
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
export const isSpent = (ref: Uint8Array): boolean => refKind(ref) === SPENT;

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

/** Lossless one-row images of row `row` of the key columns `vectors`: equal values, equal bytes. */
export function encodeKeyValues(vectors: readonly Vector[], row: number): Uint8Array {
  const out = new ByteWriter(32 * vectors.length);
  for (const vector of vectors) {
    const value = oneRow(vector, row);
    const { data } = value;
    if (data.layout === "decimal" && data.coefficients.repr === "wide") throw pastInt128();
    const at = out.length;
    out.u32(0);
    encodeColumn(value, 0, 1, out);
    out.view.setUint32(at, out.length - at - 4, true);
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

/** The bytes of a forward's keys, with what holds them. */
export const forwardBytes = (forward: NewForward): number =>
  2 * (forward.from.length + forward.to.length) + (forward.noticedTo?.length ?? 0) + 64;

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
  readonly #filters = new Map<number, RetiredKeys>();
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

  /** The forwards in `rowIds`, in order; with `most`, the first ones that hold about so many bytes. */
  async rows(rowIds: readonly number[], most = Infinity): Promise<StoredForward[]> {
    const found: StoredForward[] = [];
    let bytes = 0;
    while (found.length < rowIds.length && bytes < most) {
      const from = found.length;
      const short = from > 0 && bytes <= SHORT_FORWARD_BYTES * from;
      const part = rowIds.slice(from, from + (short ? READ_FORWARDS : FIRST_FORWARDS));
      const columns = await this.read(this.table, part, ALL_COLUMNS);
      for (const [row, rowId] of part.entries()) {
        const fromRef = need(bytesAt(columns[ForwardColumn.fromRef], row));
        if (refKind(fromRef) > SPENT)
          throw new StoreCorruptionError("A key forward of an unknown kind");
        found.push({
          rowId,
          ordinal: numberAt(columns[ForwardColumn.ordinal], row),
          fromRef,
          from: need(bytesAt(columns[ForwardColumn.fromValues], row)),
          toRef: need(bytesAt(columns[ForwardColumn.toRef], row)),
          to: need(bytesAt(columns[ForwardColumn.toValues], row)),
          noticedTo: bytesAt(columns[ForwardColumn.noticedTo], row),
          expiresAt: numberAt(columns[ForwardColumn.expiresAt], row),
        });
        bytes += forwardBytes(need(found.at(-1)));
      }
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
    return this.rows(await this.#at(ordinals));
  }

  /** A step of the forwards from ordinal `from` to `through`, and the ordinal the next one begins at. */
  async step(
    from: number,
    through: number,
  ): Promise<{ readonly forwards: StoredForward[]; readonly next: number }> {
    const count = Math.min(STEP_FORWARDS, through - from + 1);
    const rowIds = await this.#at(Array.from({ length: count }, (_, k) => from + k));
    const forwards = await this.rows(rowIds, STEP_BYTES);
    const all = forwards.length === rowIds.length;
    return { forwards, next: all ? from + count : need(forwards.at(-1)).ordinal + 1 };
  }

  async #at(ordinals: readonly number[]): Promise<number[]> {
    const index = this.#index(ForwardIndex.ordinal);
    const found: number[] = [];
    const one: number[] = [];
    for (const ordinal of ordinals) {
      const done = index.resolve(ordinalKey(ordinal), one);
      if (done instanceof Promise) await done;
      for (const rowId of one) found.push(rowId);
    }
    return found;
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
    if (refKind(ref) === INLINE) return true;
    return sameBytes(key, this.keyOf(tableId, values));
  }

  /** The equality key of stored values. */
  keyOf(tableId: number, values: Uint8Array): Uint8Array {
    return rowKey(decodeKeyValues(values, keyTypes(need(this.catalog.table(tableId)))), 0);
  }

  /** Whether `tableId` currently keeps any stored forward row (active, expired, or spent). */
  async hasTable(tableId: number): Promise<boolean> {
    if (!this.any) return false;
    const rows = await this.#index(ForwardIndex.from).first(refsOf(tableId), 1);
    return rows.length > 0;
  }

  /** A table's stored forwards, spent ones too, in the order of their refs; at most a step. */
  async after(tableId: number, last: StoredForward | null): Promise<StoredForward[]> {
    const { lower, upper } = refsOf(tableId);
    const from = last === null ? lower : { key: refKey(last.fromRef), kind: "after" as const };
    return this.rows(
      await this.#index(ForwardIndex.from).first({ lower: from, upper }, STEP_FORWARDS),
      STEP_BYTES,
    );
  }

  /** A table's retired keys, or null when looking up `count` rows reads less. */
  async #filter(tableId: number, count: number): Promise<RetiredKeys | null> {
    const known = this.#filters.get(tableId);
    if (known !== undefined) return known;
    if (this.#stored === null) {
      const { groups, memtables } = this.table.tableView;
      this.#stored = groups.liveRowCount;
      for (const memtable of memtables) this.#stored += memtable.visibleRows(this.view.bound);
    }
    if (count <= PROBED_ROWS || this.#stored > Math.min(FILTER_FORWARDS, 4 * count)) return null;
    const rows = await this.#index(ForwardIndex.from).collect(refsOf(tableId));
    const type = need(keyTypes(need(this.catalog.table(tableId)))[0]);
    const filter = { hashes: new Set<number>(), low: Infinity, high: -Infinity };
    for (let from = 0; from < rows.length; from += STEP_REFS) {
      const part = rows.slice(from, from + STEP_REFS).map(({ rowId }) => rowId);
      const columns = await this.read(this.table, part, REF_COLUMN);
      for (const row of part.keys()) {
        const ref = need(bytesAt(columns[ForwardColumn.fromRef], row));
        const kind = refKind(ref);
        if (kind === SPENT) continue;
        filter.hashes.add(kind === INLINE ? xxHash32(ref, 0, 5, ref.length) : DIGESTED);
        const lead = kind === INLINE ? leadOfRef(type, ref) : null;
        filter.low = Math.min(filter.low, lead ?? -Infinity);
        filter.high = Math.max(filter.high, lead ?? Infinity);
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
    if (filter?.hashes.size === 0) return found;
    // Most batches lie apart from the retired keys (temporary keys are negative, or have a prefix).
    const near = filter === null ? rows : rowsWithin(filter, need(columns[0]), rows, count);
    const left = near === rows ? count : need(near).length;
    if (left === 0) return found;
    eachKey(columns, near, left, (row, key) => {
      if (filter !== null) {
        const hash = key.length <= INLINE_KEY_BYTES ? xxHash32(key, 0, 0, key.length) : DIGESTED;
        if (!filter.hashes.has(hash)) return;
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

/** The refs of a table's keys, of every kind. */
function refsOf(tableId: number) {
  const bound = (id: number): Uint8Array => {
    const ref = new Uint8Array(4);
    new DataView(ref.buffer).setUint32(0, id);
    return refKey(ref);
  };
  return {
    lower: { key: bound(tableId), kind: "atLeast" },
    upper: { key: bound(tableId + 1), kind: "before" },
  } satisfies KeyRange;
}

/** Retired keys of a table: their hashes, and the lowest and highest lead (`leadOfRef`). */
interface RetiredKeys {
  readonly hashes: ReadonlySet<number>;
  readonly low: number;
  readonly high: number;
}

/**
 * What a key begins with, as a number that equal keys share: the first column's value, or its
 * first byte. Null where the type has none that is quick to read. The ref holds the equality key
 * (keys/key-encoding.ts): a header byte, then the value.
 */
function leadOfRef(type: PhysicalType, ref: Uint8Array): number | null {
  const value = new DataView(ref.buffer, ref.byteOffset + 6, ref.byteLength - 6);
  switch (layoutOf(type)) {
    case "i32":
      return value.getInt32(0) ^ -0x8000_0000;
    case "int64":
      // (Rounded past 2^53, in order: such a value equals none that `rowsWithin` reads.)
      return (value.getInt32(0) ^ -0x8000_0000) * 2 ** 32 + value.getUint32(4);
    case "varlen":
      return type.kind === "text" || type.kind === "bytes" ? value.getUint8(0) : null;
    default:
      return null;
  }
}

/** The rows whose key may be one of `retired` by its lead; `rows` itself when that says nothing. */
function rowsWithin(
  { low, high }: RetiredKeys,
  lead: Vector,
  rows: Uint16Array | null,
  count: number,
): Uint16Array | null {
  if (low === -Infinity || lead.form !== "flat") return rows;
  const { data } = lead;
  const numbers =
    data.layout === "i32"
      ? data.values
      : data.layout === "int64" && data.values.repr === "safe"
        ? data.values.values
        : null;
  if (numbers === null && data.layout !== "varlen") return rows;
  const within = new Uint16Array(count);
  let found = 0;
  for (let k = 0; k < count; k++) {
    const row = rows === null ? k : (rows[k] ?? 0);
    let value = 0;
    if (numbers !== null) value = numbers[row] ?? 0;
    else if (data.layout === "varlen") {
      const start = data.offsets[row] ?? 0;
      // (An empty value has the same first byte in a key as one that begins with NUL.)
      if (start < (data.offsets[row + 1] ?? 0)) value = data.bytes[start] ?? 0;
    }
    if (value >= low && value <= high) within[found++] = row;
  }
  return found === count ? rows : within.subarray(0, found);
}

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
  return gathered(vector.type, length, (row, out) => {
    const other = replaced.get(row);
    if (other === undefined) sourceSlot(vector, row, out);
    else sourceSlot(other, 0, out);
  });
}

/** `length` values, each from the slot `at` gives, held the same way whatever holds them there. */
export function gathered(
  type: PhysicalType,
  length: number,
  at: (row: number, out: SourceSlot) => void,
): FlatVector {
  if (layoutOf(type) !== "decimal") return gatherExactColumn(type, length, at);
  const validity = new Uint32Array(Math.ceil(length / 32));
  const scales = new Uint16Array(length);
  const specials = new Uint8Array(length);
  const values = new Array<bigint>(length).fill(0n);
  const slot: SourceSlot = { flat: null, index: -1 };
  let valid = 0;
  for (let row = 0; row < length; row++) {
    at(row, slot);
    const data = slot.flat?.data;
    if (slot.index < 0 || data?.layout !== "decimal") continue;
    valid++;
    validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
    scales[row] = scaleAt(data, slot.index);
    specials[row] = specialAt(data, slot.index);
    if (specials[row] === 0) values[row] = coefficientAt(data, slot.index);
  }
  return {
    form: "flat",
    type,
    length,
    validity: valid === length ? null : validity,
    data: {
      layout: "decimal",
      scale: null,
      scales,
      coefficients: coefficientsOf(values),
      specials: specials.some((special) => special !== 0) ? specials : null,
    },
  };
}

function coefficientsOf(values: bigint[]): DecimalData["coefficients"] {
  if (values.every((value) => Number.isSafeInteger(Number(value))))
    return { repr: "safe", values: Float64Array.from(values, Number) };
  if (values.every((value) => BigInt.asIntN(64, value) === value))
    return { repr: "int64", values: BigInt64Array.from(values) };
  if (values.some((value) => value < INT128_MIN || value > INT128_MAX))
    return { repr: "wide", values };
  const limbs = new Uint32Array(4 * values.length);
  for (const [row, value] of values.entries()) setInt128(limbs, row, value);
  return { repr: "int128", limbs };
}

/** Row `row` of a vector as a one-row vector. */
export const oneRow = (vector: Vector, row: number): FlatVector =>
  gathered(vector.type, 1, (_, out) => {
    sourceSlot(vector, row, out);
    if (out.index < 0) throw new TypeError("A key holds no NULL here");
  });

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
