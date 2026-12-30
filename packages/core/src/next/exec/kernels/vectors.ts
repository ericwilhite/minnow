/**
 * Shared pieces of the expression kernels: the compiled-expression interface, output buffers
 * charged to a grant, active-row iteration, and slot copies across vector forms.
 *
 * ## Evaluation contract (`Compiled.evaluate`)
 * - Input: a batch and the rows to compute (`rows`, or every row 0 … length − 1 when null).
 * - Output: a vector of `batch.length` slots whose values and validity are defined at the
 *   computed rows only; other slots are unspecified. It may be an input column itself, a
 *   constant, or the node's own output buffer, which stays valid until the node's next
 *   `evaluate` (the caller copies what it keeps longer).
 * - Errors (overflow, division by zero) are raised only for computed rows that are valid; garbage
 *   under null or uncomputed slots never raises (vector/vector.ts "Value rules").
 * - Memory: every output buffer is allocated once, for `capacity` rows, from the compile-time
 *   `ByteCharge` (a grant), and reused for every batch. Kernels allocate nothing per row on their
 *   number paths. Per batch, a few nodes allocate small objects (a retyped vector's wrapper, a
 *   decimal cast's result wrapper is reused, a cache key array): scripts/next-kernels-bench.mts
 *   measures the bytes per batch. The exact paths that read values as BigInt (the `wide`
 *   decimal tier, int64 values past 2^53 in casts and comparisons) allocate per value; the
 *   int64/int128 decimal tiers do not (limbs.ts). SQL temporal text also uses bounded transient
 *   strings with precharged scratch and reusable ASCII output buffers.
 */
import { samePhysicalType, type PhysicalType } from "../../types.js";
import { BATCH_ROWS, dataBytes, allocateData, newDictionaryId } from "../../vector/vector.js";
import type { ByteCharge } from "../../vector/varlen.js";
import type {
  Batch,
  DictionaryVector,
  FlatVector,
  Selection,
  Validity,
  Vector,
  VectorData,
} from "../../vector/vector.js";

export interface Compiled {
  readonly type: PhysicalType;
  /** True for leaf nodes (`ColumnNode`, `ConstantNode`) whose `evaluate` can never throw a SQL error. */
  readonly infallible?: true;
  evaluate(batch: Batch, rows: Selection | null): Vector;
  /** Optional fused selection fast path: writes true (non-null) row indexes directly into `out`. */
  selectTrue?(batch: Batch, rows: Selection | null, out: Selection): Selection | null;
}

/** Rows 0 … 2047, the selection used when every row is active (read-only). */
export const IDENTITY: Uint16Array = Uint16Array.from({ length: BATCH_ROWS }, (_, k) => k);

/** The active row indexes: the selection's, or `IDENTITY` when every row is active. */
export function rowsIn(rows: Selection | null): Uint16Array {
  return rows === null ? IDENTITY : rows.rows;
}

/** How many rows are active. */
export function countIn(rows: Selection | null, length: number): number {
  return rows === null ? length : rows.count;
}

/**
 * The selection in ascending order. A selection is documented ascending and unique; one that is
 * not becomes a sorted, unique copy, so a kernel that writes only selected rows and fills the
 * gaps between them still produces monotone offsets.
 */
export function ascendingSelection(rows: Selection | null): Selection | null {
  if (rows === null) return null;
  const indexes = rows.rows;
  for (let k = 1; k < rows.count; k++)
    if ((indexes[k] ?? 0) <= (indexes[k - 1] ?? 0)) {
      const sorted = Uint16Array.from(new Set(indexes.subarray(0, rows.count))).sort();
      return { rows: sorted, count: sorted.length };
    }
  return rows;
}

export function validAt(validity: Validity | null, row: number): boolean {
  return validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;
}

/** Internal allocation denial; only this condition may select pressure sub-batching. */
export class ExpressionMemoryError extends RangeError {
  /** PostgreSQL's out_of_memory. */
  readonly sqlState = "53200";
  constructor(readonly bytes: number) {
    super(`An expression's ${String(bytes)}-byte buffer was refused by its grant`);
    this.name = "ExpressionMemoryError";
  }
}

/** Output buffers of compiled expressions, charged to one grant and freed together. */
export class OutputArena {
  #charged = 0;
  /** What `onVarlenRetire` hooks return, beside `#charged`. */
  #varlen = 0;
  readonly #retire: Array<() => void> = [];
  constructor(
    readonly charge: ByteCharge,
    readonly capacity: number,
    /** The caller retains borrowed branch values until downstream readiness. */
    public borrowVarlen = false,
  ) {}

  /**
   * Where buffers that `retireVarlen` returns are charged, when it is not `charge`: an operator
   * that retires them within one call can lend them the room of a step (`StepCharge`).
   */
  varlenCharge: ByteCharge | null = null;

  /** Adaptive projection steps avoid geometric over-allocation across disjoint prefixes. */
  exactVarlenGrowth = false;

  /** Throws if a batch's row indices would exceed this arena's allocated row capacity. */
  assertBatch(length: number): void {
    if (length > this.capacity)
      throw new RangeError(
        `Batch length ${String(length)} exceeds OutputArena capacity ${String(this.capacity)}`,
      );
  }

  /** Charges `bytes` or throws a `RangeError` (compile-time minimums are admitted first). */
  take(bytes: number): void {
    if (!this.charge.allocate(bytes)) throw new ExpressionMemoryError(bytes);
    this.#charged += bytes;
  }

  /** A flat output vector of `type` for `capacity` rows, with its own validity buffer. */
  flat(type: PhysicalType, varlenBytes = 0): OutputVector {
    const capacity = this.capacity;
    const words = (capacity + 31) >>> 5;
    this.take(dataBytes(type, capacity, varlenBytes) + 4 * words);
    let length = 0;
    const vector: FlatVector = {
      form: "flat",
      type,
      get length(): number {
        return length;
      },
      set length(value: number) {
        if (value > capacity)
          throw new RangeError(
            `OutputVector length ${String(value)} exceeds OutputArena capacity ${String(capacity)}`,
          );
        length = value;
      },
      validity: null,
      data: allocateData(type, capacity, varlenBytes),
    };
    return { vector, validity: new Uint32Array(words) };
  }

  validity(): Validity {
    const words = (this.capacity + 31) >>> 5;
    this.take(4 * words);
    return new Uint32Array(words);
  }

  /** Returns `bytes` previously taken (a buffer replaced by a larger one). */
  give(bytes: number): void {
    this.charge.free(bytes);
    this.#charged -= bytes;
  }

  /** `take` for a buffer that an `onVarlenRetire` hook gives back with `giveVarlen`. */
  takeVarlen(bytes: number): void {
    if (!(this.varlenCharge ?? this.charge).allocate(bytes)) throw new ExpressionMemoryError(bytes);
    this.#varlen += bytes;
  }

  giveVarlen(bytes: number): void {
    (this.varlenCharge ?? this.charge).free(bytes);
    this.#varlen -= bytes;
  }

  get bytes(): number {
    return this.#charged + this.#varlen;
  }

  /** Registered by variable assemblers, not borrowed source buffers. */
  onVarlenRetire(retire: () => void): void {
    this.#retire.push(retire);
  }

  /** Only after downstream readiness: all previous output vectors have expired. */
  retireVarlen(): void {
    for (const retire of this.#retire) retire();
  }

  /**
   * Retires all live varlen expression buffers and returns how many bytes were freed from the
   * underlying charge (`Grant.allocated`, falling back to `arena.bytes`), so a retry loop can
   * size the row's full simultaneous working set (`liveVarlen + error.bytes`).
   */
  retireVarlenBytes(): number {
    const charge = this.charge as { readonly allocated?: number };
    const before = typeof charge.allocated === "number" ? charge.allocated : this.bytes;
    this.retireVarlen();
    const after = typeof charge.allocated === "number" ? charge.allocated : this.bytes;
    return Math.max(0, before - after);
  }

  close(): void {
    this.retireVarlen();
    this.#retire.length = 0;
    if (this.#charged > 0) this.charge.free(this.#charged);
    this.#charged = 0;
  }
}

export interface OutputVector {
  readonly vector: FlatVector;
  /** The buffer `vector.validity` points at when some row is null. */
  readonly validity: Validity;
}

/**
 * The validity of a binary result: null when both inputs are all-valid, else the AND of both
 * over the computed rows, written into `target`.
 */
export function combineValidity(
  left: Validity | null,
  right: Validity | null,
  target: Validity,
  length: number,
): Validity | null {
  if (left === null && right === null) return null;
  const words = (length + 31) >>> 5;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (left === null) {
    const r = right as Validity;
    for (let word = 0; word < words; word++) target[word] = r[word] as number;
  } else if (right === null) {
    for (let word = 0; word < words; word++) target[word] = left[word] as number;
  } else {
    for (let word = 0; word < words; word++)
      target[word] = (left[word] as number) & (right[word] as number);
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return target;
}

/** Validity of a vector's slot `row`, whatever its form. */
export function isValidSlot(vector: Vector, row: number): boolean {
  switch (vector.form) {
    case "flat":
    case "dictionary":
      return validAt(vector.validity, row);
    case "constant":
      return validAt(vector.value.validity, 0);
  }
}

/** The flat vector and slot holding row `row`'s value (dictionary entries, constants). */
export function slotOf(vector: Vector, row: number): [FlatVector, number] {
  switch (vector.form) {
    case "flat":
      return [vector, row];
    case "constant":
      return [vector.value, 0];
    case "dictionary":
      return [vector.dictionary, vector.codes[row] ?? 0];
  }
}

/** The flat vector holding a vector's values: itself, a constant's value, a dictionary. */
export function flatOf(vector: Vector): FlatVector {
  return vector.form === "flat"
    ? vector
    : vector.form === "constant"
      ? vector.value
      : vector.dictionary;
}

/** One dictionary's entries as values of another type: the same buffers, and an id of its own. */
interface DictionaryView {
  readonly sourceId: number;
  readonly dictionary: FlatVector;
  readonly dictionaryId: number;
}

/**
 * The views made of a dictionary, one per type. Operators keep what they worked out for a
 * dictionary under its object or its id, so a column cast in every batch must show them the same
 * two each time. The id is not the source's: an enum and its text are ordered differently, so
 * nothing kept for one may be found for the other.
 */
const dictionaryViews = new WeakMap<FlatVector, DictionaryView[]>();

function dictionaryView(
  { dictionary, dictionaryId }: DictionaryVector,
  type: PhysicalType,
): DictionaryView {
  let views = dictionaryViews.get(dictionary);
  if (views === undefined) dictionaryViews.set(dictionary, (views = []));
  const at = views.findIndex(({ dictionary: made }) => samePhysicalType(made.type, type));
  const known = views[at];
  const same = known?.sourceId === dictionaryId;
  if (
    same &&
    known.dictionary.length === dictionary.length &&
    known.dictionary.data === dictionary.data &&
    known.dictionary.validity === dictionary.validity
  )
    return known;
  // Entries added under the same id leave the earlier ones as they were (vector/vector.ts).
  const view: DictionaryView = {
    sourceId: dictionaryId,
    dictionary: { ...dictionary, type },
    dictionaryId: same ? known.dictionaryId : newDictionaryId(),
  };
  if (known === undefined) views.push(view);
  else views[at] = view;
  return view;
}

/**
 * `vector` as a value of `type`, without a copy of its bytes. What holds the values takes the type
 * too: a sort key, for one, is written from the dictionary's entries by the dictionary's type.
 */
export function retyped(vector: Vector, type: PhysicalType): Vector {
  if (samePhysicalType(vector.type, type) && samePhysicalType(flatOf(vector).type, type))
    return vector;
  switch (vector.form) {
    case "flat":
      return { ...vector, type };
    case "constant":
      return { ...vector, type, value: { ...vector.value, type } };
    case "dictionary": {
      const { dictionary, dictionaryId } = dictionaryView(vector, type);
      return { ...vector, type, dictionary, dictionaryId };
    }
  }
}

/** The slot of `flatOf(vector)` holding row `row` (no allocation, unlike `slotOf`). */
export function slotIndex(vector: Vector, row: number): number {
  return vector.form === "flat" ? row : vector.form === "constant" ? 0 : (vector.codes[row] ?? 0);
}

/** Copies slot `from` of `source` into slot `to` of fixed-width `target` (same layout). */
export function copyFixedSlot(
  source: VectorData,
  from: number,
  target: VectorData,
  to: number,
): void {
  switch (target.layout) {
    case "bool":
    case "i32":
    case "f64":
    case "f32":
      (target.values as Float64Array)[to] = (source as typeof target).values[from] ?? 0;
      return;
    case "int64": {
      const s = (source as typeof target).values;
      if (target.values.repr === "int64")
        target.values.values[to] =
          s.repr === "int64" ? (s.values[from] ?? 0n) : BigInt(s.values[from] ?? 0);
      else if (s.repr === "safe") target.values.values[to] = s.values[from] ?? 0;
      else throw new RangeError("copyFixedSlot: an int64 value into a safe target");
      return;
    }
    case "fixed16": {
      const s = (source as typeof target).bytes;
      target.bytes.set(s.subarray(from * 16, from * 16 + 16), to * 16);
      return;
    }
    case "interval": {
      const s = source as typeof target;
      target.months[to] = s.months[from] ?? 0;
      target.days[to] = s.days[from] ?? 0;
      if (target.micros.repr === "int64")
        target.micros.values[to] =
          s.micros.repr === "int64"
            ? (s.micros.values[from] ?? 0n)
            : BigInt(s.micros.values[from] ?? 0);
      else if (s.micros.repr === "safe") target.micros.values[to] = s.micros.values[from] ?? 0;
      else throw new RangeError("copyFixedSlot: an int64 interval into a safe target");
      return;
    }
    case "decimal":
    case "varlen":
      throw new TypeError(`copyFixedSlot does not copy ${target.layout}`);
  }
}

/** Writes slot `row` of `validity` (a no-op when it stays all-valid and `valid`). */
export function setValidity(validity: Validity, row: number, valid: boolean): void {
  const word = row >>> 5;
  const bit = 1 << (row & 31);
  validity[word] = valid ? (validity[word] ?? 0) | bit : (validity[word] ?? 0) & ~bit;
}

/** A length-1 all-null constant of `type` (immutable; shared per compile). */
export function nullConstant(type: PhysicalType): Vector {
  const value: FlatVector = {
    form: "flat",
    type,
    length: 1,
    validity: new Uint32Array(1),
    data: allocateData(type, 1),
  };
  return { form: "constant", type, length: 0, value };
}
