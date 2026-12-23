/** TO_CHAR over datetimes and numbers: a parsed template writes a batch's text in one pass. */
import { TIMESTAMP_NEG_INFINITY, TIMESTAMP_POS_INFINITY } from "../../temporal.js";
import type { PhysicalType } from "../../types.js";
import type { Batch, Selection, Vector } from "../../vector/vector.js";
import { DatetimeTemplate } from "./datetime-template.js";
import { IS_NULL, type JsonRowWriter } from "./json-parts.js";
import { NumberTemplate } from "./number-template.js";
import { readText, VarlenTextOut } from "./text.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

/** A template that writes a slot's text at `out[at]`, which has `bound` bytes; `IS_NULL` for NULL. */
interface Written {
  readonly bound: number;
  write(slot: number, out: Uint8Array, at: number): number;
}

class ToChar implements Compiled {
  readonly #out: VarlenTextOut;
  /** The last template: a constant one is parsed once, a column's whenever it changes. */
  #text: string | null = null;
  #template: DatetimeTemplate | NumberTemplate | null = null;
  constructor(
    readonly type: PhysicalType,
    readonly value: Compiled,
    readonly template: Compiled,
    arena: OutputArena,
  ) {
    this.#out = new VarlenTextOut(type, arena);
  }
  /** `text` over the values of one batch. */
  #over(vector: Vector, text: string): Written {
    const { data } = flatOf(vector),
      { type } = this.value;
    if (type.kind === "timestamp" && data.layout === "int64") {
      const template =
        text === this.#text && this.#template instanceof DatetimeTemplate
          ? this.#template
          : new DatetimeTemplate(text, type.zoned);
      this.#keep(text, template);
      return {
        bound: template.bound,
        write: (slot, out, at) => template.write(data.values, slot, out, at),
      };
    }
    const template =
      text === this.#text && this.#template instanceof NumberTemplate
        ? this.#template
        : new NumberTemplate(text);
    this.#keep(text, template);
    const { bound } = template;
    switch (data.layout) {
      case "decimal":
        return { bound, write: (slot, out, at) => template.decimal(data, slot, out, at) };
      case "i32":
        return {
          bound,
          write: (slot, out, at) => template.integer(data.values[slot] ?? 0, out, at),
        };
      case "int64": {
        const { values } = data;
        return {
          bound,
          write:
            values.repr === "safe"
              ? (slot, out, at) => template.integer(values.values[slot] ?? 0, out, at)
              : (slot, out, at) => template.bigint(values.values[slot] ?? 0n, out, at),
        };
      }
      case "f32":
      case "f64": {
        const precision = data.layout === "f32" ? 6 : 15;
        return {
          bound,
          write: (slot, out, at) => template.float(data.values[slot] ?? 0, precision, out, at),
        };
      }
      default:
        throw new TypeError(`Unsupported TO_CHAR value layout ${data.layout}`);
    }
  }
  #keep(text: string, template: DatetimeTemplate | NumberTemplate): void {
    this.#text = text;
    this.#template = template;
  }
  /** Whether the row has text: not NULL, and not an infinite timestamp. */
  #present(value: Vector, template: Vector, row: number): boolean {
    if (!isValidSlot(value, row) || !isValidSlot(template, row)) return false;
    const { data } = flatOf(value);
    if (this.value.type.kind !== "timestamp" || data.layout !== "int64") return true;
    if (data.values.repr === "safe") return true;
    const micros = data.values.values[slotIndex(value, row)];
    return micros !== TIMESTAMP_POS_INFINITY && micros !== TIMESTAMP_NEG_INFINITY;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const value = this.value.evaluate(batch, rows),
      template = this.template.evaluate(batch, rows);
    if (template.form === "constant") {
      const active = rowsIn(rows),
        count = countIn(rows, batch.length);
      // A template is parsed, and refused, only for a row that uses it.
      let first = 0;
      while (first < count && !this.#present(value, template, active[first] ?? 0)) first++;
      if (first < count) {
        const over = this.#over(value, readText(template, 0));
        const writer: JsonRowWriter = {
          bound: over.bound * count,
          write: (row, out, at) =>
            this.#present(value, template, row)
              ? over.write(slotIndex(value, row), out, at)
              : IS_NULL,
        };
        const written = this.#out.write(batch.length, rows, writer);
        if (written !== null) return written;
      }
    }
    return this.#out.build(batch.length, rows, "to_char", (row) => {
      if (!this.#present(value, template, row)) return null;
      const over = this.#over(value, readText(template, row)),
        out = new Uint8Array(over.bound);
      return out.slice(0, over.write(slotIndex(value, row), out, 0));
    });
  }
}

export function compileToChar(
  type: PhysicalType,
  value: Compiled,
  template: Compiled,
  arena: OutputArena,
): Compiled {
  return new ToChar(type, value, template, arena);
}
