/** An enum operand as its labels' declaration ranks, which `<`, `<=`, `>` and `>=` compare. */
import { enumRank, enumRankOrNone } from "../../keys/key-encoding.js";
import type { EnumType, PhysicalType } from "../../types.js";
import type {
  Batch,
  DictionaryVector,
  FlatVector,
  Selection,
  Validity,
  Vector,
} from "../../vector/vector.js";
import { notALabel } from "./enum.js";
import { constantIsNull } from "./numeric.js";
import {
  countIn,
  nullConstant,
  rowsIn,
  setValidity,
  validAt,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const RANK: PhysicalType = { kind: "int32", bits: 32 };

export class EnumRanks implements Compiled {
  readonly type = RANK;
  readonly #type: EnumType;
  readonly #arena: OutputArena;
  readonly #out: FlatVector;
  readonly #validity: Validity;
  readonly #ranks: Int32Array;
  readonly #null = nullConstant(RANK);
  /** The rank of the first `#ranked` entries of the dictionary `#entryId`, which may still grow. */
  #entries = new Int32Array(0);
  #entryId = -1;
  #ranked = 0;
  /** Whether one of them is no label (−1): text cast to an enum, in rows a filter left out. */
  #unlabelled = false;

  constructor(
    readonly input: Compiled,
    type: EnumType,
    arena: OutputArena,
  ) {
    this.#type = type;
    this.#arena = arena;
    const { vector, validity } = arena.flat(RANK);
    this.#out = vector;
    this.#validity = validity;
    if (vector.data.layout !== "i32") throw new TypeError("Expected integer output");
    this.#ranks = vector.data.values;
  }

  evaluate(batch: Batch, selection: Selection | null): Vector {
    const input = this.input.evaluate(batch, selection);
    if (constantIsNull(input)) {
      (this.#null as { length: number }).length = batch.length;
      return this.#null;
    }
    const ranks = this.#ranks;
    if (input.form === "constant") {
      ranks[0] = this.#rank(input.value, 0);
      return { form: "constant", type: RANK, length: batch.length, value: this.#slot(1, null) };
    }
    const rows = rowsIn(selection),
      count = countIn(selection, batch.length);
    if (input.form === "dictionary") {
      const entries = this.#entriesOf(input),
        { codes } = input;
      if (this.#unlabelled)
        for (let k = 0; k < count; k++) {
          const row = rows[k] ?? 0,
            entry = codes[row] ?? 0;
          if (validAt(input.validity, row) && (entries[entry] ?? 0) < 0)
            throw notALabel(this.#type, input.dictionary, entry);
        }
      for (let k = 0; k < count; k++) {
        const row = rows[k] ?? 0;
        ranks[row] = entries[codes[row] ?? 0] ?? 0;
      }
      // An entry can be NULL itself: then so are the rows that name it.
      if (input.dictionary.validity !== null) {
        for (let k = 0; k < count; k++) {
          const row = rows[k] ?? 0;
          setValidity(
            this.#validity,
            row,
            validAt(input.validity, row) && validAt(input.dictionary.validity, codes[row] ?? 0),
          );
        }
        return this.#slot(batch.length, this.#validity);
      }
    } else
      for (let k = 0; k < count; k++) {
        const row = rows[k] ?? 0;
        if (validAt(input.validity, row)) ranks[row] = this.#rank(input, row);
      }
    return this.#slot(batch.length, input.validity);
  }

  #slot(length: number, validity: Validity | null): FlatVector {
    this.#out.length = length;
    this.#out.validity = validity;
    return this.#out;
  }

  #rank({ data }: FlatVector, slot: number): number {
    if (data.layout !== "varlen") throw new TypeError("Expected enum labels");
    return enumRank(this.#type, data.bytes, data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0);
  }

  /** Every entry's rank, also of those no row names: only a row that is read may be refused. */
  #entriesOf({ dictionary, dictionaryId }: DictionaryVector): Int32Array {
    if (this.#entryId !== dictionaryId) {
      this.#entryId = dictionaryId;
      this.#ranked = 0;
      this.#unlabelled = false;
    }
    const { length } = dictionary;
    const old = this.#entries;
    if (old.length < length) {
      this.#arena.take(4 * length);
      this.#entries = new Int32Array(length);
      this.#entries.set(old);
      if (old.length > 0) this.#arena.give(old.byteLength);
    }
    const { data } = dictionary;
    if (data.layout !== "varlen") throw new TypeError("Expected enum labels");
    for (; this.#ranked < length; this.#ranked++) {
      const at = this.#ranked;
      if (!validAt(dictionary.validity, at)) continue;
      const rank = enumRankOrNone(
        this.#type,
        data.bytes,
        data.offsets[at] ?? 0,
        data.offsets[at + 1] ?? 0,
      );
      this.#entries[at] = rank;
      this.#unlabelled ||= rank < 0;
    }
    return this.#entries;
  }
}
