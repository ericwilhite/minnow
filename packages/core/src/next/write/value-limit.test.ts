/**
 * The stored value limit at memtable admission (write/columns.ts `valueTooLarge`).
 *
 * Law: page/large-value.ts — a text, bytea, json or array value is at most `MAX_VALUE_BYTES`
 * (64 MiB) stored bytes; page/writer.ts refuses a longer one, so a memtable that admitted it
 * could never flush. Every varlen append path of a memtable column (a dense flat run, selected
 * rows, one slot at a time from a constant or dictionary vector) refuses such a value before it
 * changes the chunk, with PostgreSQL's program_limit_exceeded (54000), as `repeat()` does for its
 * own 64 MiB output limit (exec/kernels/text.ts `MINNOW_TEXT_SIZE`). A value of exactly the limit
 * is kept. `checkValueBytes` (the write path's batch entry check) agrees on every vector form and
 * skips unselected and NULL rows.
 */
import { expect, it } from "vitest";
import { ExecutionError } from "../exec/errors.js";
import { MAX_VALUE_BYTES } from "../page/large-value.js";
import type { PhysicalType } from "../types.js";
import type { FlatVector, Vector } from "../vector/vector.js";
import { checkValueBytes, ColumnChunk } from "./columns.js";

const TEXT: PhysicalType = { kind: "text" };
const TOO_LARGE = {
  name: "ExecutionError",
  code: "MINNOW_VALUE_TOO_LARGE",
  sqlState: "54000",
};

/** A flat text vector of values of the given byte lengths ('a' bytes; null for a NULL slot). */
function flat(lengths: ReadonlyArray<number | null>): FlatVector {
  const total = lengths.reduce<number>((sum, length) => sum + (length ?? 0), 0);
  const bytes = new Uint8Array(total).fill(97);
  const offsets = new Int32Array(lengths.length + 1);
  let validity: Uint32Array | null = null;
  lengths.forEach((length, row) => {
    offsets[row + 1] = (offsets[row] ?? 0) + (length ?? 0);
    if (length === null) {
      validity ??= new Uint32Array(Math.ceil(lengths.length / 32)).fill(0xffffffff);
      validity[row >>> 5] = (validity[row >>> 5] ?? 0) & ~(1 << (row & 31));
    }
  });
  return {
    form: "flat",
    type: TEXT,
    length: lengths.length,
    validity,
    data: { layout: "varlen", bytes, offsets },
  };
}

function refusesUnchanged(chunk: ColumnChunk, append: () => void): void {
  const length = chunk.length;
  const bytes = chunk.varlenBytes;
  let caught: unknown;
  try {
    append();
  } catch (error) {
    caught = error;
  }
  expect(caught).toBeInstanceOf(ExecutionError);
  expect(caught).toMatchObject(TOO_LARGE);
  expect((caught as Error).message).toContain(String(MAX_VALUE_BYTES + 1));
  expect(chunk.length, "a refused value leaves no row").toBe(length);
  expect(chunk.varlenBytes, "a refused value copies no byte").toBe(bytes);
}

it("refuses a value one byte past the limit on every varlen append path, keeps one at it", () => {
  const over = flat([3, MAX_VALUE_BYTES + 1, 2]);
  const at = flat([MAX_VALUE_BYTES]);

  // Dense flat run (`#appendDenseBytes`): the whole run is refused before anything is copied.
  const dense = new ColumnChunk(TEXT);
  dense.append(flat([5]), null, 0, 1);
  refusesUnchanged(dense, () => dense.append(over, null, 0, 3));
  // Selected rows (`#appendSelectedBytes`).
  const selected = new ColumnChunk(TEXT);
  refusesUnchanged(selected, () => selected.append(over, Uint16Array.of(0, 1), 0, 2));
  // One slot at a time (`#putBytes`): a constant and a dictionary vector take the slot path.
  const slot = new ColumnChunk(TEXT);
  const constant: Vector = {
    form: "constant",
    type: TEXT,
    length: 2,
    value: flat([MAX_VALUE_BYTES + 1]),
  };
  refusesUnchanged(slot, () => slot.append(constant, null, 0, 1));
  const dictionary: Vector = {
    form: "dictionary",
    dictionaryId: 1,
    type: TEXT,
    length: 2,
    validity: null,
    dictionary: flat([4, MAX_VALUE_BYTES + 1]),
    codes: Int32Array.of(0, 1),
  };
  refusesUnchanged(slot, () => slot.append(dictionary, null, 1, 2));

  // Exactly the limit is a legal value on every path, and an unselected or skipped too-large
  // value is never looked at.
  for (const rows of [null, Uint16Array.of(0)]) {
    const chunk = new ColumnChunk(TEXT);
    chunk.append(at, rows, 0, 1);
    expect(chunk.varlenBytes).toBe(MAX_VALUE_BYTES);
  }
  const skipping = new ColumnChunk(TEXT);
  skipping.append(over, Uint16Array.of(0, 2), 0, 2);
  skipping.append(dictionary, null, 0, 1);
  expect([skipping.length, skipping.varlenBytes]).toEqual([3, 9]);
});

it("checkValueBytes refuses only selected, non-null values past the limit, naming the column", () => {
  const over = flat([3, MAX_VALUE_BYTES + 1, null]);
  expect(() => {
    checkValueBytes(over, null, 3, "body");
  }).toThrow(`a value of column "body" is ${String(MAX_VALUE_BYTES + 1)} bytes`);
  expect(() => {
    checkValueBytes(over, Uint16Array.of(1), 1);
  }).toThrow(ExecutionError);
  // Unselected, or the limit exactly: accepted.
  checkValueBytes(over, Uint16Array.of(0, 2), 2, "body");
  checkValueBytes(flat([MAX_VALUE_BYTES, 1]), null, 2, "body");
  // A NULL slot never counts, whatever its offsets say.
  const nullWide = flat([MAX_VALUE_BYTES + 1, 1]);
  nullWide.validity = Uint32Array.of(0b10);
  checkValueBytes(nullWide, null, 2, "body");
  // Constant and dictionary forms resolve each row to its value.
  const constant: Vector = {
    form: "constant",
    type: TEXT,
    length: 4,
    value: flat([MAX_VALUE_BYTES + 1]),
  };
  expect(() => {
    checkValueBytes(constant, null, 4);
  }).toThrow(ExecutionError);
  const dictionary: Vector = {
    form: "dictionary",
    dictionaryId: 1,
    type: TEXT,
    length: 3,
    validity: null,
    dictionary: flat([1, MAX_VALUE_BYTES + 1]),
    codes: Int32Array.of(0, 0, 1),
  };
  checkValueBytes(dictionary, null, 2);
  expect(() => {
    checkValueBytes(dictionary, null, 3);
  }).toThrow(ExecutionError);
  // Fixed-width layouts are never checked.
  checkValueBytes(
    {
      form: "flat",
      type: { kind: "int32", bits: 32 },
      length: 1,
      validity: null,
      data: { layout: "i32", values: Int32Array.of(1) },
    },
    null,
    1,
  );
});
