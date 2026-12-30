/** PostgreSQL's bool ↔ int4 casts (int4_bool, bool_int4): 0 is false, any other integer true. */
import type { PhysicalType } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

class BoolIntCast implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
  }
  evaluate(batch: Batch, selection: Selection | null): Vector {
    const input = this.input.evaluate(batch, selection),
      source = flatOf(input).data,
      target = this.#out.data;
    if (
      (source.layout !== "bool" && source.layout !== "i32") ||
      (target.layout !== "bool" && target.layout !== "i32")
    )
      throw new TypeError("Expected BOOLEAN or INTEGER layouts");
    const from = source.values,
      to = target.values;
    this.#out.length = batch.length;
    if (input.form === "flat" && selection === null) {
      for (let row = 0; row < batch.length; row++) to[row] = +(from[row] !== 0);
      this.#out.validity = input.validity;
      return this.#out;
    }
    const rows = rowsIn(selection),
      count = countIn(selection, batch.length);
    this.#validity.fill(0);
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      if (!isValidSlot(input, row)) continue;
      to[row] = +(from[slotIndex(input, row)] !== 0);
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.validity = this.#validity;
    return this.#out;
  }
}

export function compileBoolIntCast(
  type: PhysicalType,
  input: Compiled,
  arena: OutputArena,
): Compiled {
  return new BoolIntCast(type, input, arena);
}
