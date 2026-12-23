/** PostgreSQL output-function casts. Variable output uses the existing charged,
 * cancellable count/copy runner, including pressure-only producer handoff. */
import type { PhysicalType } from "../../types.js";
import { arrayElementTag } from "../../vector/array-value.js";
import { int64At } from "../../vector/int64.js";
import { bigintBytes } from "../../memory/governor.js";
import { UnsupportedPlanError } from "../errors.js";
import { valueBytes } from "../array-data.js";
import { sqlArrayText, sqlHex, sqlScalarText, sqlUuidText } from "../sql-array-text.js";
import { BOUNDED_TEXT_WIDTH, isBoundedTextInput } from "../../ir/json-expression.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import type { SlicedJob } from "../slices.js";
import { compileJson, type JsonMemory } from "./json.js";
import type { JsonOutput } from "./json-output.js";
import { DECLINED, IS_NULL } from "./json-parts.js";
import { strictTextWriter } from "./text-parts.js";
import { writeSelectedVarlenOffsets } from "./text.js";
import { decimalAscii, jsonAscii } from "./json-value.js";
import { coefficientAt, scaleAt, specialAt } from "./numeric.js";
import {
  ascendingSelection,
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  slotOf,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

/** Formats a bounded finite `NUMERIC(p, s)` (`0 <= s <= p <= 38`) in PostgreSQL decimal notation. */
function formatBoundedDecimal(coefficient: bigint, scale: number): string {
  const negative = coefficient < 0n;
  const digits = (negative ? -coefficient : coefficient).toString();
  if (scale === 0) return negative ? `-${digits}` : digits;
  const sign = negative ? "-" : "";
  if (digits.length <= scale) return `${sign}0.${"0".repeat(scale - digits.length)}${digits}`;
  const split = digits.length - scale;
  return `${sign}${digits.slice(0, split)}.${digits.slice(split)}`;
}

/** `bounded::text` for the kinds above: ASCII written straight into a precharged buffer. */
class ScalarText implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    const out = arena.flat(type, arena.capacity * BOUNDED_TEXT_WIDTH);
    this.#out = out.vector;
    this.#validity = out.validity;
  }
  /** The kinds `text-parts.ts` has no writer for, or declines (int64/int128/high-scale decimal). */
  #text(value: Vector, row: number): string {
    const d = flatOf(value).data,
      slot = slotIndex(value, row);
    if (d.layout === "fixed16") return sqlUuidText(d.bytes.subarray(16 * slot, 16 * (slot + 1)));
    if (d.layout === "decimal") {
      const special = specialAt(d, slot);
      if (special !== 0) return special === 1 ? "NaN" : special === 2 ? "Infinity" : "-Infinity";
      return formatBoundedDecimal(coefficientAt(d, slot), scaleAt(d, slot));
    }
    throw new TypeError(`Unexpected ${d.layout} input to a bounded text cast`);
  }
  evaluate(batch: Batch, selection: Selection | null): Vector {
    const input = this.input.evaluate(batch, selection);
    const output = this.#out.data;
    if (output.layout !== "varlen") throw new TypeError("Expected text output");
    const bytes = output.bytes,
      offsets = output.offsets;
    const ascending = ascendingSelection(selection);
    const rows = rowsIn(ascending),
      count = countIn(ascending, batch.length);
    this.#validity.fill(0);
    const writer = strictTextWriter([input], rows, count),
      validity = this.#validity;
    // Only selected rows cost work; a gap reads as empty, so offsets stay monotone.
    writeSelectedVarlenOffsets(offsets, batch.length, rows, count, (row, at) => {
      if (writer !== null) {
        const next = writer.write(row, bytes, at);
        if (next === IS_NULL) return at;
        if (next >= 0) {
          validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
          return next;
        }
        if (next !== DECLINED) throw new RangeError("Scalar text exceeded its fixed output bound");
      }
      if (isValidSlot(input, row)) {
        const text = this.#text(input, row);
        if (at + text.length > bytes.length)
          throw new RangeError("Scalar text exceeded its fixed output bound");
        for (let i = 0; i < text.length; i++) bytes[at++] = text.charCodeAt(i);
        this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
      }
      return at;
    });
    this.#out.length = batch.length;
    this.#out.validity = this.#validity;
    return this.#out;
  }
}
export function compileTextOutput(
  type: PhysicalType,
  input: Compiled,
  arena: OutputArena,
): Compiled {
  if (type.kind !== "text" || type.maxLength !== undefined || input.type.kind === "locator")
    throw new UnsupportedPlanError("bounded or unsupported output-function cast", {
      construct: "cast",
    });
  if (isBoundedTextInput(input.type)) return new ScalarText(type, input, arena);
  if (input.type.kind === "array") {
    try {
      arrayElementTag(input.type.element);
    } catch {
      throw new UnsupportedPlanError("array element output type", { construct: "cast" });
    }
  }
  return compileJson(
    type,
    "sql_text",
    [input],
    arena,
    function* ([value], row, out, memory) {
      if (!value || !isValidSlot(value, row)) return false;
      yield* sqlText(value, row, out, memory);
      return true;
    },
    strictTextWriter,
  );
}
/** One value that is not NULL, as its output function prints it. */
export function* sqlText(
  value: Vector,
  row: number,
  out: JsonOutput,
  memory: JsonMemory,
): SlicedJob<void> {
  const [flat, slot] = slotOf(value, row),
    d = flat.data;
  if (d.layout === "varlen") {
    const bytes = valueBytes(value, row);
    if (value.type.kind === "array") yield* sqlArrayText(value.type.element, bytes, out, memory);
    else if (value.type.kind === "bytes") yield* sqlHex(bytes, out);
    else yield* out.copy(bytes);
  } else if (d.layout === "decimal") {
    const special = specialAt(d, slot);
    if (special)
      yield* jsonAscii(special === 1 ? "NaN" : special === 2 ? "Infinity" : "-Infinity", out);
    else {
      const coefficient = coefficientAt(d, slot),
        scratch = 128 + 8 * bigintBytes(coefficient);
      yield* memory.take(scratch);
      try {
        yield* decimalAscii(coefficient, scaleAt(d, slot), out);
      } finally {
        memory.free(scratch);
      }
    }
  } else {
    const scalar =
      d.layout === "bool"
        ? d.values[slot] !== 0
        : d.layout === "int64"
          ? int64At(d.values, slot)
          : d.layout === "fixed16"
            ? d.bytes.subarray(16 * slot, 16 * (slot + 1))
            : d.layout === "interval"
              ? {
                  months: d.months[slot] ?? 0,
                  days: d.days[slot] ?? 0,
                  micros: int64At(d.micros, slot),
                }
              : (d.values[slot] ?? 0);
    yield* jsonAscii(sqlScalarText(scalar, value.type), out);
  }
}
