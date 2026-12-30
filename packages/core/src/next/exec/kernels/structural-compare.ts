/** `=`, `<>`, `<`, … and IS [NOT] DISTINCT FROM over JSONB values and SQL arrays. */
import type { PhysicalType } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import type { CompareOp } from "./compare.js";
import { slotSpan, structuralOrder, type StructuralOrder } from "./structural-order.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

/** The kernel for two operands of `left`'s type, or null where the type has no such order. */
export function compileStructuralCompare(
  op: CompareOp,
  left: Compiled,
  right: Compiled,
  arena: OutputArena,
  /** IS NOT DISTINCT FROM (true) or IS DISTINCT FROM (false) in place of `op`. */
  distinct: boolean | null = null,
): Compiled | null {
  const order = structuralOrder(left.type);
  if (order === null || structuralOrder(right.type) === null) return null;
  return new StructuralCompare(op, left, right, order, arena, distinct);
}

class StructuralCompare implements Compiled {
  readonly type: PhysicalType = { kind: "bool" };
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  constructor(
    readonly op: CompareOp,
    readonly left: Compiled,
    readonly right: Compiled,
    readonly by: StructuralOrder,
    arena: OutputArena,
    readonly distinct: boolean | null,
  ) {
    const out = arena.flat(this.type);
    this.#out = out.vector;
    this.#validity = out.validity;
  }

  #holds(a: FlatVector, i: number, b: FlatVector, j: number): boolean {
    const x = slotSpan(a, i),
      y = slotSpan(b, j);
    switch (this.op) {
      case "=":
        return this.by.same(x, y);
      case "<>":
        return !this.by.same(x, y);
      case "<":
        return this.by.order(x, y) < 0;
      case "<=":
        return this.by.order(x, y) <= 0;
      case ">":
        return this.by.order(x, y) > 0;
      case ">=":
        return this.by.order(x, y) >= 0;
    }
  }

  evaluate(batch: Batch, selection: Selection | null): Vector {
    const left = this.left.evaluate(batch, selection),
      right = this.right.evaluate(batch, selection);
    const a = flatOf(left),
      b = flatOf(right);
    const { data } = this.#out;
    if (data.layout !== "bool") throw new TypeError("Expected boolean output");
    const { values } = data;
    const validity = this.#validity;
    const { distinct } = this;
    validity.fill(0);
    const rows = rowsIn(selection),
      count = countIn(selection, batch.length);
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      const valid = isValidSlot(left, row),
        otherValid = isValidSlot(right, row);
      if (valid && otherValid) {
        const holds = this.#holds(a, slotIndex(left, row), b, slotIndex(right, row));
        values[row] = holds === (distinct ?? true) ? 1 : 0;
      } else if (distinct === null) continue;
      else values[row] = (valid === otherValid) === distinct ? 1 : 0;
      validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = validity;
    return this.#out;
  }
}
