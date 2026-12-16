import { dateMilliseconds } from "../../date-value.js";
/** Decoder-neutral result reconciliation. B6 binds this to its external store and lossless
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

function keyToken(value: unknown, dateKeys: Map<number, symbol> | null): KeyToken {
  const kind = typeof value;
  if (kind === "number") return Object.is(value, -0) ? NEG_ZERO : (value as number);
  if (kind === "string" || kind === "boolean" || kind === "bigint") return value as KeyToken;
  if (value instanceof Date) {
    const instant = dateMilliseconds(value);
    if (Number.isFinite(instant)) {
      if (dateKeys !== null) {
        let sym = dateKeys.get(instant);
        if (sym === undefined) {
          sym = Symbol("d");
          dateKeys.set(instant, sym);
        }
        return sym;
      }
      return `d:${String(instant)}`;
    }
  }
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

function bytesOf(value: unknown): number {
  if (typeof value === "string") return stringBytes(value);
  if (typeof value === "bigint") return bigintBytes(value);
  if (value === null || typeof value !== "object") return 16;
  // structuredClone retains intrinsic backing capacity, including shadowed properties.
  if (value instanceof ArrayBuffer || ArrayBuffer.isView(value))
    return 128 + liveBinaryCapacity(value);
  if (value instanceof Date) {
    dateMilliseconds(value);
    return 128;
  }
  const prototype = Object.getPrototypeOf(value) as object | null;
  if (!Array.isArray(value) && prototype !== Object.prototype && prototype !== null)
    throw new TypeError("Live rows need plain records for object values");
  let bytes = 128;
  for (const key in value) {
    if (!Object.hasOwn(value, key)) continue;
    const field = Object.getOwnPropertyDescriptor(value, key);
    if (field === undefined || !Object.hasOwn(field, "value"))
      throw new TypeError("Live rows need data properties");
    bytes += stringBytes(key) + bytesOf(field.value);
  }
  return bytes;
}

/** Fast byte sizing for canonical NativeResult rows (plain objects with own data properties). */
function trustedBytesOf(value: unknown): number {
  if (typeof value === "string") return stringBytes(value);
  if (typeof value === "bigint") return bigintBytes(value);
  if (value === null || typeof value !== "object") return 16;
  if (value instanceof ArrayBuffer || ArrayBuffer.isView(value))
    return 128 + liveBinaryCapacity(value);
  if (value instanceof Date) {
    dateMilliseconds(value);
    return 128;
  }
  let bytes = 128;
  if (Array.isArray(value)) {
    for (const item of value) bytes += 40 + trustedBytesOf(item);
    return bytes;
  }
  const rec = value as Record<string, unknown>;
  for (const key in rec) {
    if (Object.hasOwn(rec, key)) bytes += stringBytes(key) + trustedBytesOf(rec[key]);
  }
  return bytes;
}

export interface MeasuredLiveRows {
  readonly total: number;
  readonly perRow: readonly number[];
}

export function measureLiveRows(rows: readonly unknown[], trusted = false): MeasuredLiveRows {
  const len = rows.length;
  const perRow = new Array<number>(len);
  let total = 128;
  if (trusted) {
    for (let i = 0; i < len; i++) {
      const rowBytes = trustedBytesOf(rows[i]);
      perRow[i] = rowBytes;
      total += 40 + rowBytes;
    }
  } else {
    for (let i = 0; i < len; i++) {
      const field = Object.getOwnPropertyDescriptor(rows, i);
      if (field === undefined || !Object.hasOwn(field, "value"))
        throw new TypeError("Live rows need data properties");
      const rowBytes = bytesOf(field.value);
      perRow[i] = rowBytes;
      total += 40 + rowBytes;
    }
  }
  return { total, perRow };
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
  const src = value as Record<string, unknown>;
  const out: Record<string, unknown> = {};
  for (const key in src) {
    if (!Object.hasOwn(src, key)) continue;
    const cloned = cloneLiveValue(src[key]);
    if (key === "__proto__") {
      Object.defineProperty(out, key, {
        value: cloned,
        enumerable: true,
        writable: true,
        configurable: true,
      });
    } else {
      out[key] = cloned;
    }
  }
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

type FastApply = (
  input: readonly object[],
  version: number,
  delivery: {
    readonly reset?: boolean;
    readonly keyChanges?: readonly KeyChange[];
    readonly measured?: MeasuredLiveRows;
    readonly columns?: readonly string[];
  },
) => RowsSnapshot<object>;

const fastApplyHandlers = new WeakMap<object, FastApply>();

/** Package-internal fast path passing pre-measured row bytes and canonical column names. */
export function applyLiveRowsMeasured<R extends object>(
  target: LiveRows<R>,
  input: readonly R[],
  version: number,
  delivery: {
    readonly reset?: boolean;
    readonly keyChanges?: readonly KeyChange[];
    readonly measured?: MeasuredLiveRows;
    readonly columns?: readonly string[];
  },
): RowsSnapshot<R> {
  const fn = fastApplyHandlers.get(target);
  if (fn === undefined) return target.apply(input, version, delivery);
  return fn(input, version, delivery) as RowsSnapshot<R>;
}

export class LiveRows<R extends object> {
  #snapshot: RowsSnapshot<R> | null = null;
  #index = new Map<KeyToken, number>();
  #dateKeys: Map<number, symbol> | null = null;
  #columns: readonly string[] | null = null;
  #rowBytes: readonly number[] = [];
  #rowsBytes = 128;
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
      this.#apply(input as readonly R[], version, delivery),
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
    return keyToken(value, null);
  }
  apply(
    input: readonly R[],
    version: number,
    delivery: { readonly reset?: boolean; readonly keyChanges?: readonly KeyChange[] } = {},
  ): RowsSnapshot<R> {
    return this.#apply(input, version, delivery);
  }
  #apply(
    input: readonly R[],
    version: number,
    delivery: {
      readonly reset?: boolean;
      readonly keyChanges?: readonly KeyChange[];
      readonly measured?: MeasuredLiveRows;
      readonly columns?: readonly string[];
    },
  ): RowsSnapshot<R> {
    if (this.#closed) throw new Error("Live rows are closed");
    if (this.options.maxRows !== undefined && input.length > this.options.maxRows)
      throw new RangeError("Live query exceeded its window limit");
    const keyChanges = delivery.keyChanges ?? [];
    const measured = delivery.measured ?? measureLiveRows(input, false);
    const keyChangesBytes = keyChanges.length === 0 ? 128 : bytesOf(keyChanges);
    const bytes =
      2048 +
      6 * measured.total +
      // Diffs retain deleted/updated previous rows after the old baseline is released.
      6 * this.#rowsBytes +
      6 * keyChangesBytes +
      input.length * 1024 +
      this.#index.size * 256;
    if (!this.budget.allocate(bytes))
      throw new MemoryAdmissionError("live row reconciliation", bytes, 0);
    try {
      const prevSnapshot = this.#snapshot;
      const reset = prevSnapshot === null || delivery.reset === true;
      const prevRows = prevSnapshot?.rows ?? [];
      const prevRowBytes = this.#rowBytes;
      const prevIndex = this.#index;
      const index = new Map<KeyToken, number>();
      const rows = new Array<R>(input.length);
      const nextRowBytes = new Array<number>(input.length);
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
        return keyToken(value, null);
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
      let nextRowsBytes = 128;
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
        const row = same ? oldRow : Object.freeze(cloneLiveValue(value));
        const rowBytes =
          same && oldIndex !== undefined
            ? (prevRowBytes[oldIndex] ?? 0)
            : (measured.perRow[at] ?? 0);
        nextRowBytes[at] = rowBytes;
        nextRowsBytes += 40 + rowBytes;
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
      this.#rowBytes = nextRowBytes;
      this.#rowsBytes = nextRowsBytes;
      const previousBytes = this.#bytes;
      this.#bytes = bytes;
      this.budget.free(previousBytes);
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
    this.#rowBytes = [];
    this.#rowsBytes = 128;
    this.budget.free(this.#bytes);
    this.#bytes = 0;
  }
}
