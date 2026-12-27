/**
 * Errors as values (ir/functions.ts `KEEP_VALUE`). A plan that computes a row before it knows
 * whether the statement needs it keeps the row's error beside its value, and raises it only for a
 * row that is needed (lower/kept-errors.ts).
 *
 * - `keep_value(x)`: x, or NULL for a row whose x raises a data error.
 * - `keep_error(x)`: NULL, or the error x raises, as text: its code, SQLSTATE and message.
 * - `raise_kept(x, error)`: x, or the error where there is one.
 *
 * Errors are rare: x is computed for all rows at once, and only when that raises are the rows
 * parted, half by half, to find those that do. The two functions of one x, which stand side by
 * side in a projection, share that work.
 *
 * Only an error of a value is kept. Memory, cancellation and a missing capability are raised at
 * once: they say nothing about the row.
 */
import { KEPT_ERROR_SEPARATOR } from "../../ir/functions.js";
import type { PhysicalType } from "../../types.js";
import type { Batch, Selection, Vector } from "../../vector/vector.js";
import { newDictionaryId } from "../../vector/vector.js";
import { encodeUtf8Into, utf8Length } from "../../utf8.js";
import { decodeUtf8 } from "../../vector/varlen.js";
import {
  CannotConvertError,
  DatetimeOverflowError,
  DivisionByZeroError,
  ExecutionError,
  NumericOutOfRangeError,
  rowValueError,
} from "../errors.js";
import {
  countIn,
  isValidSlot,
  nullConstant,
  rowsIn,
  slotOf,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const TEXT: PhysicalType = { kind: "text" };
/** Characters of a message that are kept: it may quote a whole value. */
const MESSAGE_LENGTH = 1024;
/** Bytes of text that every `keep_error` holds: enough for one error of any length. */
const TEXT_BYTES = 4096;

/** Whether `error` tells something about a row's values, not about the statement's means. */
export const isDataError = (error: unknown): error is ExecutionError =>
  rowValueError(error) || error instanceof CannotConvertError;

const encodeError = ({ code, sqlState, message }: ExecutionError): string =>
  [code, sqlState, message.slice(0, MESSAGE_LENGTH)].join(KEPT_ERROR_SEPARATOR);

/** The error with its class, which callers test for. */
function decodeError(text: string): ExecutionError {
  const [code = "", sqlState = "", ...rest] = text.split(KEPT_ERROR_SEPARATOR);
  const message = rest.join(KEPT_ERROR_SEPARATOR);
  switch (code) {
    case "MINNOW_DIVISION_BY_ZERO":
      return new DivisionByZeroError();
    case "MINNOW_NUMERIC_OUT_OF_RANGE":
      return new NumericOutOfRangeError(message);
    case "MINNOW_DATETIME_OVERFLOW":
      return new DatetimeOverflowError(message);
    case "MINNOW_CANNOT_CONVERT": {
      const [, special, target = ""] = /^cannot convert (\w+) to (.*)$/u.exec(message) ?? [];
      return new CannotConvertError(special === "NaN" ? 1 : 2, target);
    }
  }
  return new ExecutionError(message, code, sqlState);
}

/**
 * Runs `search` with errors that record no stack: one is made for each row that raises, only its
 * text is kept, and the stack is most of its cost.
 */
function withoutStacks(search: () => void): void {
  const limit: unknown = Reflect.get(Error, "stackTraceLimit");
  if (typeof limit !== "number" || !Reflect.set(Error, "stackTraceLimit", 0)) {
    search();
    return;
  }
  try {
    search();
  } finally {
    Reflect.set(Error, "stackTraceLimit", limit);
  }
}

/** What `x` gave for the rows of the last batch, and the rows that raised. */
class KeptNode {
  value: Vector;
  /** The rows computed, until the other function has read them too. */
  #computed: { batch: Batch; selection: Selection | null; reader: object } | null = null;
  readonly rows: number[] = [];
  readonly errors: ExecutionError[] = [];
  readonly #null: Vector;
  constructor(readonly inner: Compiled) {
    this.value = this.#null = nullConstant(inner.type);
  }
  get type(): PhysicalType {
    return this.inner.type;
  }

  /** Computes the rows for `reader`, unless the other function just did. */
  read(batch: Batch, selection: Selection | null, reader: object): void {
    const known = this.#computed;
    this.#computed = null;
    if (known?.batch === batch && known.selection === selection && known.reader !== reader) return;
    this.#compute(batch, selection);
    this.#computed = { batch, selection, reader };
  }

  #compute(batch: Batch, selection: Selection | null): void {
    this.rows.length = this.errors.length = 0;
    try {
      this.value = this.inner.evaluate(batch, selection);
      return;
    } catch (error) {
      if (!isDataError(error)) throw error;
      withoutStacks(() => {
        this.#search(batch, rowsIn(selection), 0, countIn(selection, batch.length), error);
      });
    }
    const failed = new Set(this.rows);
    const active = rowsIn(selection).subarray(0, countIn(selection, batch.length));
    const rows = active.filter((row) => !failed.has(row));
    this.value =
      rows.length === 0
        ? this.#null
        : this.#without(this.inner.evaluate(batch, { rows, count: rows.length }), rows, batch);
  }

  /** Finds the rows that raise among those from `from` to `to`, which raised `error` together. */
  #search(batch: Batch, rows: Uint16Array, from: number, to: number, error: ExecutionError): void {
    if (to - from === 1) {
      this.rows.push(rows[from] ?? 0);
      this.errors.push(error);
      return;
    }
    const middle = (from + to) >>> 1;
    for (const [start, end] of [
      [from, middle],
      [middle, to],
    ] as const)
      try {
        this.inner.evaluate(batch, { rows: rows.subarray(start, end), count: end - start });
      } catch (part) {
        if (!isDataError(part)) throw part;
        this.#search(batch, rows, start, end, part);
      }
  }

  /** `vector`, computed for `rows`, with every other row NULL. */
  #without(vector: Vector, rows: Uint16Array, batch: Batch): Vector {
    const validity = new Uint32Array((batch.length + 31) >>> 5);
    for (const row of rows)
      if (isValidSlot(vector, row))
        validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
    if (vector.form !== "constant") return { ...vector, validity };
    return {
      form: "dictionary",
      type: vector.type,
      length: batch.length,
      validity,
      codes: new Int32Array(batch.length),
      dictionary: vector.value,
      dictionaryId: newDictionaryId(),
    };
  }
}

/** The nodes of an arena by the expression they compute: both functions of one `x` find one. */
const nodes = new WeakMap<OutputArena, Map<string, KeptNode>>();

/** `keep_value(x)` and `keep_error(x)`; `x` is the identity of the expression `compile` compiles. */
export function compileKept(
  what: "keep_value" | "keep_error",
  x: string,
  compile: () => Compiled,
  arena: OutputArena,
): Compiled {
  let known = nodes.get(arena);
  if (known === undefined) nodes.set(arena, (known = new Map<string, KeptNode>()));
  let node = known.get(x);
  if (node === undefined) known.set(x, (node = new KeptNode(compile())));
  else known.delete(x);
  return what === "keep_value" ? new KeepValueNode(node) : new KeepErrorNode(node, arena);
}

class KeepValueNode implements Compiled {
  constructor(readonly node: KeptNode) {}
  get type(): PhysicalType {
    return this.node.type;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    this.node.read(batch, rows, this);
    return this.node.value;
  }
}

class KeepErrorNode implements Compiled {
  readonly type = TEXT;
  readonly #null = nullConstant(TEXT);
  /** Bytes taken beside `TEXT_BYTES`. */
  #bytes = 0;
  constructor(
    readonly node: KeptNode,
    readonly arena: OutputArena,
  ) {
    arena.take(TEXT_BYTES);
    arena.onVarlenRetire(() => {
      this.#release();
    });
  }
  #release(): void {
    if (this.#bytes > 0) this.arena.giveVarlen(this.#bytes);
    this.#bytes = 0;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    this.node.read(batch, rows, this);
    this.#release();
    const { node } = this;
    if (node.rows.length === 0) return this.#null;
    // One entry for each distinct error; a batch rarely has more than one.
    const entries = new Map<string, number>();
    const codes = new Int32Array(batch.length),
      validity = new Uint32Array((batch.length + 31) >>> 5);
    for (const [k, row] of node.rows.entries()) {
      const error = node.errors[k];
      if (error === undefined) continue;
      const text = encodeError(error);
      const entry = entries.get(text) ?? entries.size;
      entries.set(text, entry);
      codes[row] = entry;
      validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    const texts = [...entries.keys()];
    const offsets = new Int32Array(texts.length + 1);
    for (const [k, text] of texts.entries()) offsets[k + 1] = (offsets[k] ?? 0) + utf8Length(text);
    const size = offsets[texts.length] ?? 0;
    const more = Math.max(0, size - TEXT_BYTES);
    if (more > 0) this.arena.takeVarlen(more);
    this.#bytes = more;
    const bytes = new Uint8Array(size);
    for (const [k, text] of texts.entries())
      encodeUtf8Into(text, bytes.subarray(offsets[k]), (offsets[k + 1] ?? 0) - (offsets[k] ?? 0));
    return {
      form: "dictionary",
      type: TEXT,
      length: batch.length,
      validity,
      codes,
      dictionary: {
        form: "flat",
        type: TEXT,
        length: texts.length,
        validity: null,
        data: { layout: "varlen", bytes, offsets },
      },
      dictionaryId: newDictionaryId(),
    };
  }
}

/** `raise_kept(x, error)`. */
export function compileRaiseKept(value: Compiled, error: Compiled): Compiled {
  return {
    type: value.type,
    evaluate(batch, selection) {
      const kept = error.evaluate(batch, selection);
      if (kept.form !== "constant" || isValidSlot(kept, 0)) {
        const rows = rowsIn(selection);
        for (let k = 0, n = countIn(selection, batch.length); k < n; k++) {
          const [flat, slot] = isValidSlot(kept, rows[k] ?? 0) ? slotOf(kept, rows[k] ?? 0) : [];
          if (flat?.data.layout === "varlen") throw decodeError(decodeUtf8(flat.data, slot ?? 0));
        }
      }
      return value.evaluate(batch, selection);
    },
  };
}
