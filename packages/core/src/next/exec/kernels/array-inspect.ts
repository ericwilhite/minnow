/**
 * Array functions with an integer result, as batch kernels over the encoded value: array_ndims,
 * array_length, array_lower, array_upper, cardinality and array_position.
 */
import type { PhysicalType } from "../../types.js";
import { arrayElementTag } from "../../vector/array-value.js";
import type { ArrayElement } from "../../vector/array-value.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import { ExecutionError, UnsupportedPlanError } from "../errors.js";
import { ArrayWalk } from "../../keys/array-walk.js";
import type { DecimalKey } from "../../keys/key-encoding.js";
import { compareDecimals } from "../semantic.js";
import { intervalTotalMicros, vectorSlotToArrayElement } from "./array.js";
import { spanOf } from "./jsonb-walk.js";
import { countIn, isValidSlot, rowsIn, type Compiled, type OutputArena } from "./vectors.js";

/** Whether the walk's element equals `wanted`, by the element type's own equality. */
function sameElement(kind: PhysicalType["kind"], walk: ArrayWalk, wanted: ArrayElement): boolean {
  const { view, start, end } = walk;
  switch (kind) {
    case "bool":
      return (view.getUint8(start) === 1) === wanted;
    case "int32":
    case "date":
      return view.getInt32(start, true) === wanted;
    case "int64":
    case "time":
    case "timestamp":
      return view.getBigInt64(start, true) === wanted;
    case "float32":
    case "float64": {
      const value =
        kind === "float32" ? view.getFloat32(start, true) : view.getFloat64(start, true);
      // PostgreSQL: NaN equals NaN, and -0 equals 0.
      return value === wanted || (Number.isNaN(value) && Number.isNaN(wanted));
    }
    case "decimal":
      return compareDecimals(walk.decimal(), wanted as DecimalKey) === 0;
    case "interval":
      return (
        intervalTotalMicros({
          months: view.getInt32(start, true),
          days: view.getInt32(start + 4, true),
          micros: view.getBigInt64(start + 8, true),
        }) === wanted
      );
    default: {
      const bytes = wanted as Uint8Array;
      if (end - start !== bytes.length) return false;
      for (let k = 0; k < bytes.length; k++) if (walk.bytes[start + k] !== bytes[k]) return false;
      return true;
    }
  }
}

/** One integer per row, NULL where PostgreSQL's function has none. */
class ArrayInspect implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  readonly #walk: ArrayWalk;
  readonly #element: PhysicalType["kind"];
  constructor(
    readonly type: PhysicalType,
    readonly fn: string,
    readonly args: readonly Compiled[],
    arena: OutputArena,
  ) {
    const [array] = args;
    if (array?.type.kind !== "array") throw new TypeError(`${fn} needs an array`);
    const { element } = array.type;
    try {
      arrayElementTag(element);
    } catch {
      throw new UnsupportedPlanError(`arrays of ${element.kind}`, { construct: "function" });
    }
    this.#element = element.kind;
    this.#walk = new ArrayWalk(element);
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
  }

  #position(wantedOf: Vector, startOf: Vector | undefined, row: number): number | null {
    const walk = this.#walk;
    if (walk.dimensions > 1)
      throw new ExecutionError(
        "searching for elements in multidimensional arrays is not supported",
        "MINNOW_ARRAY_DIMENSIONS",
        "0A000",
      );
    if (walk.dimensions === 0) return null;
    let wanted = vectorSlotToArrayElement(wantedOf, row);
    if (wanted === null && !walk.hasNulls) return null;
    if (this.#element === "interval" && wanted !== null)
      wanted = intervalTotalMicros(wanted as Parameters<typeof intervalTotalMicros>[0]);
    let position = walk.lowerBound(0);
    let first = position;
    if (startOf !== undefined) {
      if (!isValidSlot(startOf, row))
        throw new ExecutionError(
          "initial position must not be null",
          "MINNOW_ARRAY_POSITION",
          "22004",
        );
      first = vectorSlotToArrayElement(startOf, row) as number;
    }
    for (; walk.next(); position++) {
      if (position < first) continue;
      if (wanted === null ? walk.isNull : !walk.isNull && sameElement(this.#element, walk, wanted))
        return position;
    }
    return null;
  }

  #compute(second: Vector | undefined, third: Vector | undefined, row: number): number | null {
    const walk = this.#walk;
    if (this.fn === "cardinality") return walk.count;
    if (this.fn === "array_ndims") return walk.dimensions === 0 ? null : walk.dimensions;
    if (second === undefined) throw new TypeError(`${this.fn} needs two arguments`);
    if (this.fn === "array_position") return this.#position(second, third, row);
    if (!isValidSlot(second, row)) return null;
    const dimension = (vectorSlotToArrayElement(second, row) as number) - 1;
    if (dimension < 0 || dimension >= walk.dimensions) return null;
    if (this.fn === "array_length") return walk.length(dimension);
    if (this.fn === "array_lower") return walk.lowerBound(dimension);
    return walk.lowerBound(dimension) + walk.length(dimension) - 1;
  }

  evaluate(batch: Batch, selection: Selection | null): Vector {
    const [array, second, third] = this.args.map((arg) => arg.evaluate(batch, selection));
    const { data } = this.#out;
    if (array === undefined || data.layout !== "i32")
      throw new TypeError(`${this.fn}: unexpected layout`);
    const { values } = data;
    const rows = rowsIn(selection),
      count = countIn(selection, batch.length);
    const validity = this.#validity;
    validity.fill(0);
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      if (!isValidSlot(array, row)) continue;
      const { bytes, start } = spanOf(array, row);
      this.#walk.open(bytes, start);
      const result = this.#compute(second, third, row);
      if (result === null) continue;
      values[row] = result;
      validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = validity;
    return this.#out;
  }
}

export function compileArrayInspect(
  fn: string,
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  return new ArrayInspect(type, fn, args, arena);
}
