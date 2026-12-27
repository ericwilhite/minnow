import { dateMilliseconds } from "../../date-value.js";
/** Decoder-neutral result reconciliation. The live store binds this to its external store and lossless
 * result decoder. Explicit resets never invent identity continuity across a missing history.
 */
import type { ByteBudget } from "../storage/extents.js";
import { liveBinaryCapacity, liveBinaryView } from "./binary.js";
import { MemoryAdmissionError, bigintBytes, stringBytes } from "../memory-values.js";

export type LiveKey = string | number | boolean | bigint | Date;
export type LiveKeyOf<R extends object> = {
  [K in keyof R]-?: R[K] extends LiveKey ? K : never;
}[keyof R];
export interface KeyChange {
  readonly kind?: "update" | "delete";
  readonly fromRowId?: number;
  readonly toRowId?: number;
  readonly table: string;
  readonly from: LiveKey | readonly LiveKey[];
  readonly to: LiveKey | readonly LiveKey[];
}
export type RowChange<R> =
  | { readonly type: "insert"; readonly row: R; readonly index: number }
  | { readonly type: "delete"; readonly key: LiveKey; readonly previous: R; readonly index: number }
  | { readonly type: "update"; readonly row: R; readonly previous: R; readonly index: number }
  | {
      readonly type: "move";
      readonly key: LiveKey;
      readonly row: R;
      readonly from: number;
      readonly to: number;
    }
  | {
      readonly type: "rekey";
      readonly from: LiveKey;
      readonly key: LiveKey;
      readonly row: R;
      readonly previous: R;
      readonly previousIndex: number;
      readonly index: number;
    };
export type RowsPatch<R> =
  | { readonly type: "reset"; readonly rows: readonly R[] }
  | {
      readonly type: "patch";
      readonly retained: Int32Array;
      readonly changedRows: ReadonlyArray<{ readonly index: number; readonly row: R }>;
    };
export interface RowsSnapshot<R> {
  readonly rows: readonly R[];
  readonly changes: ReadonlyArray<RowChange<R>>;
  readonly patch: RowsPatch<R>;
  readonly reset: boolean;
  readonly version: number;
  readonly keyChanges: readonly KeyChange[];
}

const NEG_ZERO = Symbol("-0");
type KeyToken = string | number | boolean | bigint | symbol;

function scalarKeyToken(value: unknown): KeyToken {
  const kind = typeof value;
  if (kind === "number") return Object.is(value, -0) ? NEG_ZERO : (value as number);
  if (kind === "string" || kind === "boolean" || kind === "bigint") return value as KeyToken;
  throw new TypeError("Live keys must be unique non-null scalar values or valid Dates");
}

export function sameLiveValue(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (left === null || right === null || typeof left !== "object" || typeof right !== "object")
    return false;
  if (left instanceof Date || right instanceof Date)
    return (
      left instanceof Date &&
      right instanceof Date &&
      Object.is(dateMilliseconds(left), dateMilliseconds(right))
    );
  const leftBytes = left instanceof ArrayBuffer || ArrayBuffer.isView(left) ? left : null;
  const rightBytes = right instanceof ArrayBuffer || ArrayBuffer.isView(right) ? right : null;
  if (leftBytes !== null || rightBytes !== null) {
    if (leftBytes === null || rightBytes === null) return false;
    const a = liveBinaryView(leftBytes),
      b = liveBinaryView(rightBytes);
    const len = a.byteLength;
    if (len !== b.byteLength) return false;
    for (let i = 0; i < len; i++) if (a[i] !== b[i]) return false;
    return true;
  }
  if (Array.isArray(left)) {
    if (!Array.isArray(right) || left.length !== right.length) return false;
    const leftArr: readonly unknown[] = left;
    const rightArr: readonly unknown[] = right;
    for (let i = 0; i < leftArr.length; i++) {
      const lv = leftArr[i];
      const rv = rightArr[i];
      if (!Object.is(lv, rv) && !sameLiveValue(lv, rv)) return false;
    }
    return true;
  }
  if (Array.isArray(right)) return false;

  const leftRec = left as Record<string, unknown>;
  const rightRec = right as Record<string, unknown>;
  let leftCount = 0;
  for (const key in leftRec) {
    if (!Object.hasOwn(leftRec, key)) continue;
    leftCount++;
    if (!Object.hasOwn(rightRec, key)) return false;
    const lv = leftRec[key];
    const rv = rightRec[key];
    if (!Object.is(lv, rv) && !sameLiveValue(lv, rv)) return false;
  }
  let rightCount = 0;
  for (const key in rightRec) {
    if (Object.hasOwn(rightRec, key)) rightCount++;
  }
  return leftCount === rightCount;
}

/** An object's header and its place in the array or field that holds it. */
const OBJECT_BYTES = 88;
/** A field of an object with up to this many is a slot; a wider one may be a hash table entry. */
const NARROW_FIELDS = 16;
const FIELD_BYTES = 8;
const WIDE_FIELD_BYTES = 72;
/** A typed array or buffer without its bytes. */
const BINARY_BYTES = 384;
/** A row's entry in the key index. */
const INDEX_BYTES = 64;
/** One entry of a snapshot's `changes`, and one of its patch's `changedRows`. */
const CHANGE_BYTES = 80;
const CHANGED_ROW_BYTES = 64;

const fieldsBytes = (count: number): number =>
  OBJECT_BYTES + Math.max(4, count) * (count > NARROW_FIELDS ? WIDE_FIELD_BYTES : FIELD_BYTES);

/**
 * Heap a value keeps, as an upper bound for V8 with 8-byte pointers. Field names are not counted:
 * the engine keeps each name once. `trusted` rows are the engine's own plain objects.
 */
function bytesOf(value: unknown, trusted = false): number {
  if (typeof value === "string") return 16 + stringBytes(value);
  if (typeof value === "bigint") return 16 + bigintBytes(value);
  if (value === null || typeof value !== "object") return 16;
  // structuredClone retains intrinsic backing capacity, including shadowed properties.
  if (value instanceof ArrayBuffer || ArrayBuffer.isView(value))
    return BINARY_BYTES + liveBinaryCapacity(value);
  if (value instanceof Date) {
    dateMilliseconds(value);
    return 128;
  }
  if (!trusted) {
    const prototype = Object.getPrototypeOf(value) as object | null;
    if (!Array.isArray(value) && prototype !== Object.prototype && prototype !== null)
      throw new TypeError("Live rows need plain records for object values");
  }
  let bytes = 0;
  let count = 0;
  for (const key in value) {
    if (!Object.hasOwn(value, key)) continue;
    count++;
    if (trusted) {
      bytes += bytesOf((value as Record<string, unknown>)[key], true);
      continue;
    }
    const field = Object.getOwnPropertyDescriptor(value, key);
    if (field === undefined || !Object.hasOwn(field, "value"))
      throw new TypeError("Live rows need data properties");
    bytes += bytesOf(field.value);
  }
  return (
    bytes + (Array.isArray(value) ? OBJECT_BYTES + 2 * FIELD_BYTES * count : fieldsBytes(count))
  );
}

/** Heap of an array of rows and everything in them (`bytesOf`). */
export function measureLiveRows(rows: readonly unknown[], trusted = false): number {
  let total = 128;
  for (let i = 0; i < rows.length; i++) {
    if (trusted) {
      total += bytesOf(rows[i], true);
      continue;
    }
    const field = Object.getOwnPropertyDescriptor(rows, i);
    if (field === undefined || !Object.hasOwn(field, "value"))
      throw new TypeError("Live rows need data properties");
    total += bytesOf(field.value);
  }
  return total;
}

/** Deep-clones an already-validated live row value without crossing C++ structuredClone for scalar records. */
export function cloneLiveValue<T>(value: T): T {
  if (value === null || typeof value !== "object") return value;
  if (value instanceof Date) return new Date(dateMilliseconds(value)) as unknown as T;
  if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) return structuredClone(value);
  if (Array.isArray(value)) {
    const out = new Array<unknown>(value.length);
    for (let i = 0; i < value.length; i++) out[i] = cloneLiveValue(value[i]);
    return out as unknown as T;
  }
  // The spread keeps the field slots of a wide row, which named assignment turns into a hash table.
  const out: Record<string, unknown> = { ...(value as Record<string, unknown>) };
  for (const key in out) {
    const field = out[key];
    // `out` has every key as its own property, so this never reaches a prototype's setter.
    if (field !== null && typeof field === "object") out[key] = cloneLiveValue(field);
  }
  for (const symbol of Object.getOwnPropertySymbols(out)) Reflect.deleteProperty(out, symbol);
  return out as T;
}

export { bytesOf as liveValueBytes };

/** A charged retained key index and snapshot; no delivery queue. On refusal, the old baseline
 * remains intact. The caller owns any snapshots it retains after replacement or close(). */
function sameRowByKeys(
  left: Record<string, unknown>,
  right: Record<string, unknown>,
  keys: readonly string[],
): boolean {
  for (const k of keys) {
    const lv = left[k];
    const rv = right[k];
    if (!Object.is(lv, rv) && !sameLiveValue(lv, rv)) return false;
  }
  return true;
}

function sameStringArray(a: readonly string[], b: readonly string[]): boolean {
  if (a === b) return true;
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

/**
 * Rows the caller decoded for this delivery alone, with their count. They are kept as they are,
 * not copied: `own` detaches from the delivery what a kept row must not share.
 */
export interface OwnedLiveRows<R> {
  /** Row objects and values, without their characters. */
  readonly rowBytes: number;
  /** Characters of the text, whose storage the rows of one decode may share. */
  readonly textBytes: number;
  own(row: R, index: number): R;
  /** Text `own` copied out of the shared storage so far. */
  copiedTextBytes(): number;
}

interface OwnedDelivery<R> {
  readonly reset?: boolean;
  readonly keyChanges?: readonly KeyChange[];
  readonly owned?: OwnedLiveRows<R>;
  readonly columns?: readonly string[];
}
type FastApply = (
  input: readonly object[],
  version: number,
  delivery: OwnedDelivery<object>,
) => RowsSnapshot<object>;

const fastApplyHandlers = new WeakMap<object, FastApply>();

/** Package-internal: rows the caller owns, with their count and canonical column names. */
export function applyOwnedLiveRows<R extends object>(
  target: LiveRows<R>,
  input: readonly R[],
  version: number,
  delivery: OwnedDelivery<R>,
): RowsSnapshot<R> {
  const fn = fastApplyHandlers.get(target);
  if (fn === undefined) return target.apply(input, version, delivery);
  return fn(input, version, delivery) as RowsSnapshot<R>;
}

/**
 * Text that kept rows hold. Rows of one decode may share one long string for a whole column, and
 * any row of it keeps that string: it counts whole until no row of that decode is left. Rows that
 * change later copy their text out of it (`OwnedLiveRows.own`), so shared storage never piles up.
 */
export class SharedText {
  /** Storage that rows of the last decode installed whole may share. */
  shared = 0;
  #copied = 0;
  get bytes(): number {
    return this.shared + this.#copied;
  }
  /** `replaced`: no row of an earlier delivery is kept. */
  install(
    rows: Pick<OwnedLiveRows<never>, "textBytes" | "copiedTextBytes"> | undefined,
    replaced: boolean,
  ): void {
    if (replaced) this.shared = this.#copied = 0;
    if (rows === undefined) return;
    const copied = rows.copiedTextBytes();
    if (replaced && copied === 0) this.shared = rows.textBytes;
    this.#copied = Math.min(rows.textBytes, this.#copied + copied);
  }
}

export class LiveRows<R extends object> {
  #snapshot: RowsSnapshot<R> | null = null;
  #index = new Map<KeyToken, number>();
  #dateKeys: Map<number, symbol> | null = null;
  #columns: readonly string[] | null = null;
  /** The rows of the snapshot, without what its changes keep. */
  #rowsBytes = 0;
  readonly #text = new SharedText();
  #bytes = 0;
  #closed = false;
  constructor(
    readonly budget: ByteBudget,
    readonly key: LiveKeyOf<R>,
    readonly options: { readonly table?: string; readonly maxRows?: number } = {},
  ) {
    if (
      options.maxRows !== undefined &&
      (!Number.isSafeInteger(options.maxRows) || options.maxRows < 1)
    )
      throw new RangeError("A live window needs a positive integer limit");
    if (!budget.allocate(512)) throw new MemoryAdmissionError("live row metadata", 512, 0);
    this.#bytes = 512;
    fastApplyHandlers.set(this, (input, version, delivery) =>
      this.#apply(input as readonly R[], version, delivery as OwnedDelivery<R>),
    );
  }
  getSnapshot(): RowsSnapshot<R> | null {
    return this.#snapshot;
  }
  #token(value: unknown, usedDates: Map<number, symbol> | null): KeyToken {
    if (value instanceof Date) {
      const instant = dateMilliseconds(value);
      if (!Number.isFinite(instant))
        throw new TypeError("Live keys must be unique non-null scalar values or valid Dates");
      let sym = this.#dateKeys?.get(instant) ?? usedDates?.get(instant);
      sym ??= Symbol("d");
      if (usedDates !== null) usedDates.set(instant, sym);
      return sym;
    }
    return scalarKeyToken(value);
  }
  apply(
    input: readonly R[],
    version: number,
    delivery: { readonly reset?: boolean; readonly keyChanges?: readonly KeyChange[] } = {},
  ): RowsSnapshot<R> {
    return this.#apply(input, version, delivery);
  }
  #apply(input: readonly R[], version: number, delivery: OwnedDelivery<R>): RowsSnapshot<R> {
    if (this.#closed) throw new Error("Live rows are closed");
    if (this.options.maxRows !== undefined && input.length > this.options.maxRows)
      throw new RangeError("Live query exceeded its window limit");
    const keyChanges = delivery.keyChanges ?? [];
    const owned = delivery.owned;
    const keyChangesBytes = keyChanges.length === 0 ? 0 : bytesOf(keyChanges);
    // Key changes stay in the snapshot as a filtered list of the same notices.
    const fixed = 1024 + 2 * keyChangesBytes + input.length * (INDEX_BYTES + 2 * FIELD_BYTES);
    const rowBytes = owned === undefined ? measureLiveRows(input) : owned.rowBytes;
    // The old rows stay counted until the new ones are installed. A changed or deleted row stays
    // for the snapshot's `previous`, out of what the old rows were counted for.
    const bytes =
      fixed +
      rowBytes +
      (owned === undefined ? 0 : 2 * owned.textBytes) +
      // A row that changed and moved has two changes and one patch entry.
      input.length * (2 * CHANGE_BYTES + CHANGED_ROW_BYTES) +
      this.#index.size * CHANGE_BYTES;
    if (!this.budget.allocate(bytes))
      throw new MemoryAdmissionError("live row reconciliation", bytes, 0);
    try {
      const prevSnapshot = this.#snapshot;
      const reset = prevSnapshot === null || delivery.reset === true;
      const prevRows = prevSnapshot?.rows ?? [];
      const prevIndex = this.#index;
      const index = new Map<KeyToken, number>();
      const rows = new Array<R>(input.length);
      const changes: Array<RowChange<R>> = [];
      const retained = new Int32Array(input.length).fill(-1);
      const changedRows: Array<{ index: number; row: R }> = [];
      let nextDateKeys: Map<number, symbol> | null =
        this.#dateKeys !== null ? new Map<number, symbol>() : null;
      const resolveToken = (value: unknown): KeyToken => {
        if (value instanceof Date) {
          nextDateKeys ??= new Map<number, symbol>();
          return this.#token(value, nextDateKeys);
        }
        return scalarKeyToken(value);
      };
      let movedKeys: Map<KeyToken, KeyToken> | null = null;
      let retiredOrigins: Set<KeyToken> | null = null;
      if (!reset && this.options.table !== undefined && keyChanges.length > 0) {
        let hasRowIds = false;
        for (const change of keyChanges) {
          if (change.fromRowId !== undefined) {
            hasRowIds = true;
            break;
          }
        }
        movedKeys = new Map<KeyToken, KeyToken>();
        retiredOrigins = new Set<KeyToken>();
        if (hasRowIds) {
          // Native row-ID links distinguish a continuing UPDATE chain from a deleted key that
          // another row later reused. Value-only notices remain supported for adapter-owned sources.
          const identities = new Map<number, KeyToken | null>();
          const owned = new Set<KeyToken>();
          for (const change of keyChanges) {
            if (
              change.table !== this.options.table ||
              change.fromRowId === undefined ||
              change.toRowId === undefined ||
              Array.isArray(change.from) ||
              Array.isArray(change.to)
            )
              continue;
            const from = resolveToken(change.from);
            let origin = identities.get(change.fromRowId);
            if (origin === undefined) {
              origin = prevIndex.has(from) && !owned.has(from) ? from : null;
              if (origin !== null) owned.add(origin);
            }
            identities.delete(change.fromRowId);
            if (change.kind === "delete") {
              if (origin !== null) {
                movedKeys.delete(origin);
                retiredOrigins.add(origin);
              }
            } else {
              identities.set(change.toRowId, origin);
              if (origin !== null) movedKeys.set(origin, resolveToken(change.to));
            }
          }
        } else {
          for (const change of keyChanges)
            if (
              change.table === this.options.table &&
              !Array.isArray(change.from) &&
              !Array.isArray(change.to)
            ) {
              const from = resolveToken(change.from),
                to = resolveToken(change.to);
              // Preserve the origin across a bounded chain (A->B->C), never guess by values.
              let origin = from;
              for (const [old, current] of movedKeys)
                if (current === from) {
                  origin = old;
                  movedKeys.delete(old);
                  break;
                }
              if (change.kind === "delete") {
                movedKeys.delete(origin);
                retiredOrigins.add(origin);
              } else movedKeys.set(origin, to);
            }
        }
      }
      let origins: Map<KeyToken, KeyToken> | null = null;
      if (movedKeys !== null && movedKeys.size > 0) {
        origins = new Map<KeyToken, KeyToken>();
        for (const [from, to] of movedKeys) origins.set(to, from);
      }
      // Match each previous identity once. A reused value is not its moved/deleted origin.
      const matched = reset ? null : new Uint8Array(prevRows.length);
      const keyProp = this.key;
      const hasMovesOrRetires =
        (movedKeys !== null && movedKeys.size > 0) ||
        (retiredOrigins !== null && retiredOrigins.size > 0);
      const fastKeys =
        !reset &&
        delivery.columns !== undefined &&
        this.#columns !== null &&
        sameStringArray(this.#columns, delivery.columns)
          ? delivery.columns
          : null;
      let matchedCount = 0;
      for (let at = 0; at < input.length; at++) {
        const value = input[at];
        if (value === undefined) throw new TypeError("Sparse live result");
        const id = resolveToken(value[keyProp]);
        if (index.has(id)) throw new TypeError("Duplicate live result key");
        const origin = origins !== null ? origins.get(id) : undefined;
        let oldIndex: number | undefined;
        if (matched !== null) {
          const previousId =
            origin ??
            (hasMovesOrRetires && (movedKeys?.has(id) || retiredOrigins?.has(id)) ? undefined : id);
          if (previousId !== undefined) {
            const candidate = prevIndex.get(previousId);
            if (candidate !== undefined && matched[candidate] === 0) {
              oldIndex = candidate;
              matched[candidate] = 1;
              matchedCount++;
            }
          }
        }
        const oldRow = oldIndex !== undefined ? prevRows[oldIndex] : undefined;
        const same =
          oldRow !== undefined &&
          (fastKeys !== null
            ? sameRowByKeys(
                oldRow as Record<string, unknown>,
                value as Record<string, unknown>,
                fastKeys,
              )
            : sameLiveValue(oldRow, value));
        const row = same
          ? oldRow
          : Object.freeze(owned === undefined ? cloneLiveValue(value) : owned.own(value, at));
        rows[at] = row;
        index.set(id, at);
        if (same && oldIndex !== undefined) retained[at] = oldIndex;
        else changedRows.push({ index: at, row });
        if (reset) continue;
        if (oldRow === undefined || oldIndex === undefined)
          changes.push({ type: "insert", row, index: at });
        else if (origin !== undefined && origin !== id)
          changes.push({
            type: "rekey",
            from: oldRow[keyProp] as LiveKey,
            key: row[keyProp] as LiveKey,
            row,
            previous: oldRow,
            previousIndex: oldIndex,
            index: at,
          });
        else {
          if (!same) changes.push({ type: "update", row, previous: oldRow, index: at });
          if (oldIndex !== at)
            changes.push({
              type: "move",
              key: row[keyProp] as LiveKey,
              row,
              from: oldIndex,
              to: at,
            });
        }
      }
      const deletions: Array<RowChange<R>> = [];
      if (!reset && matched !== null && matchedCount < prevRows.length) {
        for (let i = 0; i < prevRows.length; i++) {
          if (matched[i] === 0) {
            const oldRow = prevRows[i];
            if (oldRow !== undefined) {
              deletions.push({
                type: "delete",
                key: oldRow[keyProp] as LiveKey,
                previous: oldRow,
                index: i,
              });
            }
          }
        }
      }
      const allChanges = deletions.length === 0 ? changes : deletions.concat(changes);
      const visibleKeyChanges =
        keyChanges.length === 0
          ? []
          : keyChanges.filter(
              (change) => change.kind !== "delete" && !sameLiveValue(change.from, change.to),
            );
      if (!reset && allChanges.length === 0 && visibleKeyChanges.length === 0) {
        this.budget.free(bytes);
        return prevSnapshot;
      }
      const frozen =
        !reset && rows.length === prevRows.length && rows.every((row, i) => row === prevRows[i])
          ? prevRows
          : Object.freeze(rows);
      const snapshot: RowsSnapshot<R> = Object.freeze({
        rows: frozen,
        changes: Object.freeze(allChanges),
        reset,
        version,
        keyChanges: reset ? Object.freeze([]) : Object.freeze(visibleKeyChanges),
        patch: reset
          ? { type: "reset" as const, rows: frozen }
          : { type: "patch" as const, retained, changedRows: Object.freeze(changedRows) },
      });
      this.#snapshot = snapshot;
      this.#index = index;
      this.#dateKeys = nextDateKeys;
      this.#columns = delivery.columns ?? null;
      let previousRows = 0;
      for (const change of allChanges)
        if ("previous" in change) previousRows += bytesOf(change.previous, true);
      const text = this.#text;
      const replaced = reset || changedRows.length === input.length;
      const shared = replaced ? 0 : text.shared;
      text.install(owned, replaced);
      const held =
        fixed +
        rowBytes +
        text.bytes -
        shared +
        allChanges.length * CHANGE_BYTES +
        changedRows.length * CHANGED_ROW_BYTES +
        // Old rows and text storage: never more than what they were counted for together.
        Math.min(previousRows + shared, this.#rowsBytes);
      this.#rowsBytes = rowBytes + text.bytes;
      const release = this.#bytes + bytes - held;
      this.#bytes = held;
      this.budget.free(release);
      return snapshot;
    } catch (error) {
      this.budget.free(bytes);
      throw error;
    }
  }
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#snapshot = null;
    this.#index.clear();
    this.#dateKeys = null;
    this.#columns = null;
    this.#rowsBytes = 0;
    this.budget.free(this.#bytes);
    this.#bytes = 0;
  }
}
