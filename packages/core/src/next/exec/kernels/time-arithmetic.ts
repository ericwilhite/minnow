/** PostgreSQL's time_pl_interval, time_mi_interval and time_mi_time. */
import type { PhysicalType } from "../../types.js";
import { MICROS_PER_DAY } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import { int64At } from "../../vector/int64.js";
import { MICROS_PER_DAY_BIG } from "../../temporal.js";
import { isInfiniteInterval } from "../../temporal-text.js";
import { DatetimeOverflowError } from "../errors.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

class TimeArithmetic implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly time: Compiled,
    readonly other: Compiled,
    readonly sign: 1 | -1,
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
  }
  evaluate(batch: Batch, selection: Selection | null): Vector {
    const l = this.time.evaluate(batch, selection),
      r = this.other.evaluate(batch, selection),
      a = flatOf(l).data,
      b = flatOf(r).data,
      out = this.#out.data;
    if (a.layout !== "int64") throw new TypeError("Expected a TIME operand");
    const rows = rowsIn(selection),
      count = countIn(selection, batch.length);
    this.#validity.fill(0);
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      if (!isValidSlot(l, row) || !isValidSlot(r, row)) continue;
      const time = Number(a.values.values[slotIndex(l, row)] ?? 0),
        other = slotIndex(r, row);
      if (b.layout === "interval" && out.layout === "int64" && out.values.repr === "safe") {
        const micros = int64At(b.micros, other);
        if (isInfiniteInterval(b.months[other] ?? 0, b.days[other] ?? 0, micros))
          throw new DatetimeOverflowError(
            this.sign > 0
              ? "cannot add infinite interval to time"
              : "cannot subtract infinite interval from time",
          );
        // Months and days do not move a time of day, and the rest wraps at midnight.
        const moved = (time + this.sign * Number(micros % MICROS_PER_DAY_BIG)) % MICROS_PER_DAY;
        out.values.values[row] = moved < 0 ? moved + MICROS_PER_DAY : moved;
      } else if (b.layout === "int64" && out.layout === "interval" && out.micros.repr === "safe") {
        out.months[row] = 0;
        out.days[row] = 0;
        out.micros.values[row] = time - Number(b.values.values[other] ?? 0);
      } else throw new TypeError("Expected TIME and INTERVAL layouts");
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = this.#validity;
    return this.#out;
  }
}
export function compileTimeArithmetic(
  type: PhysicalType,
  fn: string,
  left: Compiled,
  right: Compiled,
  arena: OutputArena,
): Compiled {
  const kinds = `${fn} ${left.type.kind} ${right.type.kind}`;
  if (kinds === "add time interval") return new TimeArithmetic(type, left, right, 1, arena);
  if (kinds === "add interval time") return new TimeArithmetic(type, right, left, 1, arena);
  if (kinds === "sub time interval" || kinds === "sub time time")
    return new TimeArithmetic(type, left, right, -1, arena);
  throw new TypeError(`Expected TIME arithmetic, not ${kinds}`);
}
