/** A bounded optional accelerator: declining a capture requests a live query reset. Accepted
 * effects stay charged until the transaction ends. They are owner-session state, never stored.
 */
import { stringBytes } from "../memory/governor.js";
import type { RekeyEffect } from "../access/changes.js";
import type { TableDef } from "../access/catalog.js";
import type { Vector } from "../vector/vector.js";
import type { ByteBudget } from "../storage/extents.js";
import { encodeKeyBatch, type KeyBatch } from "../keys/key-encoding.js";
import { ByteWriter } from "./bytes.js";
import { encodeColumn, sourceSlot } from "./columns.js";
import { keyInputBytes, keyValueBytes } from "./step-charge.js";

const KEY_BYTES = 2048;
export const LIVE_REKEY_TRANSACTION_BYTES = 128 * 1024;

/** What `captureRekey` takes from its budget for one row of `table`: 0 when it has no primary key
 * (nothing is captured) or names a column it lacks (the capture resets). */
export function rekeyBytes(table: TableDef): number {
  const index = table.indexes.find((candidate) => candidate.id === table.primaryKey);
  if (index === undefined) return 0;
  let bytes = 8192 + stringBytes(table.name);
  for (const id of index.columnIds) {
    const column = table.columns.find((candidate) => candidate.id === id);
    if (column === undefined) return 0;
    bytes += 2 * KEY_BYTES + 1024 + stringBytes(column.name);
  }
  return bytes;
}

export function captureRekey(
  table: TableDef,
  old: ReadonlyArray<Vector | undefined>,
  next: ReadonlyArray<Vector | undefined>,
  row: number,
  fromRowId: number,
  toRowId: number,
  keys: KeyBatch,
  budget: ByteBudget,
  kind: "update" | "delete",
): RekeyEffect | "reset" | null {
  const index = table.indexes.find((candidate) => candidate.id === table.primaryKey);
  if (index === undefined) return null;
  const bytes = rekeyBytes(table);
  if (bytes === 0) return "reset";
  // A key that might not fit the live key batch's first buffer is past `KEY_BYTES` too, so it is
  // refused before it is encoded (each encode resets the writer to that buffer first): the capture
  // never grows the writer outside its separate capture reservation (LIVE_KEY_WRITER_UNSTEPPED).
  // The bound is the key's encoded length, exact but for a decimal (`keyValueBytes`).
  const plan = { rows: Uint16Array.of(row), from: 0, count: 1 };
  for (const vectors of [old, next]) {
    let bound = 0;
    for (const id of index.columnIds) {
      const vector = vectors[table.columns.findIndex((column) => column.id === id)];
      if (vector === undefined)
        throw new TypeError("Unread primary-key column in live rekey capture");
      bound += 1 + keyValueBytes(vector.type) + keyInputBytes(vector, plan);
    }
    if (bound > keys.writer.initialBytes) return "reset";
  }
  let charged = false;
  try {
    if (!budget.allocate(bytes)) return "reset";
    charged = true;
    const positions = index.columnIds.map((id) =>
      table.columns.findIndex((column) => column.id === id),
    );
    const selection = { rows: Uint16Array.of(row), count: 1 };
    const encode = (vectors: ReadonlyArray<Vector | undefined>) => {
      const keyVectors = positions.map((position) => required(vectors[position]));
      const result = encodeKeyBatch(
        "equality",
        keyVectors.map((vector) => ({
          vector,
          direction: "asc" as const,
          nulls: "first" as const,
        })),
        { length: required(keyVectors[0]).length, selection },
        keys,
      );
      if (result.encoded !== 1 || keys.key(0).length > KEY_BYTES)
        throw new RangeError("Wide live key");
      return keys.key(0).slice();
    };
    const fromKey = encode(old),
      toKey = encode(next);
    const keyChanged = !(
      fromKey.length === toKey.length && fromKey.every((byte, i) => byte === toKey[i])
    );
    const slot = { flat: null, index: -1 } as Parameters<typeof sourceSlot>[2];
    const image = (vectors: ReadonlyArray<Vector | undefined>) =>
      positions.map((position) => {
        const vector = vectors[position];
        if (vector === undefined) throw new Error("Missing live key column");
        sourceSlot(vector, row, slot);
        if (slot.index < 0) throw new Error("Null live key");
        const writer = new ByteWriter(KEY_BYTES, undefined, KEY_BYTES);
        encodeColumn(slot.flat, slot.index, 1, writer);
        // A copy of its own: every live query's message would carry the writer's whole buffer.
        return writer.bytes.slice(0, writer.length);
      });
    const from = image(old),
      to = image(next);
    return {
      lsn: 0,
      fromRowId,
      toRowId,
      keyChanged,
      kind,
      tableId: table.id,
      table: table.name,
      bytes,
      columns: positions.map((position) => {
        const column = table.columns[position];
        if (column === undefined) throw new Error("Missing key definition");
        return {
          name: column.name,
          type: column.type.kind === "enum" ? { kind: "text" as const } : column.type,
        };
      }),
      from,
      to,
    };
  } catch {
    if (charged) budget.free(bytes);
    return "reset";
  } finally {
    // The live key batch back to its first 4 KiB, as `#encode` leaves it (write/transaction.ts): a
    // wide primary key grew it, and nothing holds it between statements.
    keys.writer.reset();
  }
}

function required<T>(value: T | undefined): T {
  if (value === undefined) throw new Error("Missing key vector");
  return value;
}
