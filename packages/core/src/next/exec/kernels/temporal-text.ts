/** Bounded, precharged ASCII output for PostgreSQL temporal casts to unbounded TEXT. */
import type { PhysicalType } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import { int64At } from "../../vector/int64.js";
import {
  DATE_MIN,
  DATE_MAX,
  DATE_NEG_INFINITY,
  DATE_POS_INFINITY,
  TIMESTAMP_MIN,
  TIMESTAMP_END,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
  formatDate,
} from "../../temporal.js";
import { formatSqlTimestamp, formatSqlInterval } from "../../temporal-text.js";
import { DatetimeOverflowError, UnsupportedPlanError } from "../errors.js";
import { writeDate, writeTimestamp } from "./digits.js";
import { writeAscii } from "./json-parts.js";
import { writeSelectedVarlenOffsets } from "./text.js";
import {
  ascendingSelection,
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";
class TemporalText implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    // DATE/TIMESTAMP text fits 48 ASCII bytes; all finite INTERVAL fields fit 128. Strings,
    // calendar tuples and at most 65-bit BigInt intermediates use bounded per-row scratch.
    const width = input.type.kind === "interval" ? 128 : 48;
    const out = arena.flat(type, arena.capacity * width);
    this.#out = out.vector;
    this.#validity = out.validity;
    arena.take(arena.capacity + 4096);
  }
  evaluate(batch: Batch, selection: Selection | null): Vector {
    const input = this.input.evaluate(batch, selection),
      data = flatOf(input).data;
    const output = this.#out.data;
    if (output.layout !== "varlen") throw new TypeError("Expected text output");
    const ascending = ascendingSelection(selection);
    const rows = rowsIn(ascending),
      count = countIn(ascending, batch.length);
    const validity = this.#validity;
    validity.fill(0);
    // Only selected rows cost work. Offsets stay monotone even for a sparse or nonascending
    // selection: a gap reads as empty. The existing output is reused on every evaluation.
    writeSelectedVarlenOffsets(output.offsets, batch.length, rows, count, (row, at) => {
      if (isValidSlot(input, row)) {
        const slot = slotIndex(input, row);
        let text: string;
        if (data.layout === "i32" && this.input.type.kind === "date") {
          const days = data.values[slot] ?? 0,
            end = writeDate(days, output.bytes, at);
          if (end >= 0) {
            validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
            return end;
          }
          if (
            days !== DATE_NEG_INFINITY &&
            days !== DATE_POS_INFINITY &&
            (days < DATE_MIN || days > DATE_MAX)
          )
            throw new DatetimeOverflowError("date out of range");
          text = formatDate(days);
        } else if (data.layout === "int64" && this.input.type.kind === "timestamp") {
          if (data.values.repr === "safe") {
            let end = writeTimestamp(data.values.values[slot] ?? 0, 32, output.bytes, at);
            if (end >= 0) {
              if (this.input.type.zoned) end = writeAscii("+00", output.bytes, end);
              validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
              return end;
            }
          }
          const micros = int64At(data.values, slot);
          if (
            micros !== TIMESTAMP_NEG_INFINITY &&
            micros !== TIMESTAMP_POS_INFINITY &&
            (micros < TIMESTAMP_MIN || micros >= TIMESTAMP_END)
          )
            throw new DatetimeOverflowError("timestamp out of range");
          text = formatSqlTimestamp(micros, this.input.type.zoned);
        } else if (data.layout === "interval") {
          const months = data.months[slot] ?? 0,
            days = data.days[slot] ?? 0,
            micros = int64At(data.micros, slot);
          text = formatSqlInterval(months, days, micros);
        } else throw new TypeError("Expected a temporal cast input");
        if (at + text.length > output.bytes.length)
          throw new RangeError("Temporal text exceeded its fixed output bound");
        for (let i = 0; i < text.length; i++) output.bytes[at++] = text.charCodeAt(i);
        validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
      }
      return at;
    });
    this.#out.length = batch.length;
    this.#out.validity = validity;
    return this.#out;
  }
}
export function compileTemporalText(
  type: PhysicalType,
  input: Compiled,
  arena: OutputArena,
): Compiled {
  if (
    type.kind !== "text" ||
    type.maxLength !== undefined ||
    !(
      input.type.kind === "date" ||
      input.type.kind === "timestamp" ||
      input.type.kind === "interval"
    )
  )
    throw new UnsupportedPlanError("bounded or unsupported temporal text cast", {
      construct: "cast",
    });
  return new TemporalText(type, input, arena);
}
