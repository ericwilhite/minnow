/**
 * A table whose memtable publishes while a pin keeps it, and a point read of one of its rows as
 * the point fetch reads it (from the #84 round 3 review's published-fixture.ts).
 */
import { expect } from "vitest";

import {
  MEMORY_CHUNK_ROWS,
  type MemoryReadContext,
  type MemoryReadHint,
  type MemoryReadRequest,
  type MemorySegment,
  type Snapshot,
} from "../access/snapshot.js";
import { valueAt } from "../exec/kernels/test-support.js";
import { MemoryOutputs } from "../exec/memory-output.js";
import { countingBudget } from "../storage/space-test-support.js";
import { need } from "../write/bytes.js";
import type { PhysicalType } from "../types.js";
import {
  Harness,
  autocommit,
  batch,
  column,
  INT,
  ints,
  tableInput,
  texts,
} from "../write/test-support.js";

export const ROWS = 8;
const TEXT: PhysicalType = { kind: "text" };

type PointTarget = Pick<MemorySegment, "readHint" | "chunk">;

/** `(id, v)` of one row, read as the point fetch reads it. */
export async function readRow(
  target: PointTarget,
  columns: readonly number[],
  position: number,
  context: MemoryReadContext,
): Promise<unknown[]> {
  const chunk = Math.floor(position / MEMORY_CHUNK_ROWS),
    row = position % MEMORY_CHUNK_ROWS;
  const request: MemoryReadRequest = {
    columns,
    chunk,
    startRow: row,
    maxRows: 1,
    targetBytes: 4096,
  };
  const hint: MemoryReadHint = await target.readHint(request, context);
  expect(hint.rowCount).toBe(1);
  const outputs = new MemoryOutputs([INT, TEXT], context.budget);
  try {
    const out = outputs.prepare(hint.outputs);
    const values: unknown[] = [];
    for (let c = 0; c < columns.length; c++) {
      const result = await target.chunk(columns[c] ?? -1, chunk, need(out[c]), row, {
        hint,
        context,
      });
      expect(result.rowCount).toBe(1);
      values.push(valueAt(result.vector, 0));
    }
    return values;
  } finally {
    outputs.close();
  }
}

interface Fixture {
  readonly h: Harness;
  readonly id: number;
  readonly columns: readonly number[];
  readonly insert: (from: number, count: number, prefix?: string) => Promise<void>;
}

export async function fixture(): Promise<Fixture> {
  const h = new Harness("strict", "memory", ROWS);
  await h.open();
  let id = 0;
  await autocommit(h.path, async (s) => {
    id =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false), column("v", TEXT)]),
        })
      ).id ?? 0;
  });
  const columns = h.path.catalog.table(id)?.columns.map((c) => c.id) ?? [];
  return {
    h,
    id,
    columns,
    insert: (from, count, prefix = "r") =>
      autocommit(h.path, (s) =>
        s
          .table(id)
          .insert(
            batch(
              ints(Array.from({ length: count }, (_, k) => from + k)),
              texts(Array.from({ length: count }, (_, k) => `${prefix}${String(from + k)}`)),
            ),
            null,
          ),
      ).then(() => undefined),
  };
}

export async function memorySegments(snapshot: Snapshot, id: number): Promise<MemorySegment[]> {
  const table = await snapshot.table(id, { budget: countingBudget(Infinity) });
  return table.segments.filter((s): s is MemorySegment => s.kind === "memory");
}
