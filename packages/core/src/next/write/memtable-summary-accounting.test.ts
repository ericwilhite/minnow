/**
 * Sizing summaries are charged before they exist (write/memtable.ts: "every array is charged
 * before it is allocated"). Law: a memtable that has no row allocates nothing for summaries, even
 * when its charge refuses everything; with its first row every summary byte is inside
 * `memtable.bytes`; they outlive the rows at publication, whose readers still size by them, and go
 * with the key deltas (`dropDeltas`), leaving nothing charged. Measured by
 * counting the bytes of every Int32Array and Float64Array constructed (the summary's types; a
 * chunk's offsets are Int32Arrays too, and those are charged as well).
 */
import { afterEach, expect, it, vi } from "vitest";
import type { ColumnDef } from "../access/catalog.js";
import { Memtable } from "./memtable.js";
import { column, INT, ints, TEXT, texts } from "./test-support.js";

afterEach(() => vi.unstubAllGlobals());

/** Counts the bytes of every Int32Array and Float64Array constructed from now on. */
function countTypedArrays(): { bytes: () => number } {
  let bytes = 0;
  for (const name of ["Int32Array", "Float64Array"] as const) {
    const Original = globalThis[name];
    vi.stubGlobal(
      name,
      new Proxy(Original, {
        construct(target, args) {
          const value = Reflect.construct(target, args) as Int32Array | Float64Array;
          bytes += value.byteLength;
          return value;
        },
      }),
    );
  }
  return { bytes: () => bytes };
}

// Stored columns as the catalog defines them (no expression dependencies on these).
const columns: ColumnDef[] = [column("id", INT, false), column("a", TEXT), column("b", TEXT)].map(
  ({ defaultDependencies, generatedDependencies, ...definition }, id) => {
    if (defaultDependencies !== undefined || generatedDependencies !== undefined)
      throw new Error("unexpected expression dependencies");
    return { ...definition, id };
  },
);

it("allocates nothing for summaries before the first row, even with a refusing charge", () => {
  const allocate = vi.fn(() => false);
  const counted = countTypedArrays();
  const memtable = new Memtable(1, 0, 1, columns, [], { allocate, free: () => undefined });
  expect(counted.bytes(), "typed-array bytes of an empty memtable").toBe(0);
  expect(allocate).not.toHaveBeenCalled();
  expect(memtable.bytes).toBe(0);
  memtable.releaseAll();
});

it("charges every summary byte with the first row and returns them with the key deltas", () => {
  let charged = 0;
  const charge = {
    allocate: (n: number) => {
      charged += n;
      return true;
    },
    free: (n: number) => {
      charged -= n;
    },
  };
  const input = [ints([1, 2]), texts(["x", null]), texts(["yy", "z"])];
  const counted = countTypedArrays();
  const memtable = new Memtable(1, 0, 1, columns, [], charge, 4_096);
  expect(counted.bytes()).toBe(0);
  memtable.append(input, null, 0, 2);
  // Everything constructed is charged: the chunks' arrays and the summaries'.
  expect(memtable.bytes).toBe(charged);
  expect(counted.bytes(), "typed-array bytes beyond the charge").toBeLessThanOrEqual(
    memtable.bytes,
  );
  // The summary itself: a column mapping and a maximum and sum per varlen column and chunk.
  const summaryBytes = columns.length * 4 + 2 * 2 * Math.ceil(4_096 / 2_048) * 8;
  expect(memtable.valueSummary(1, 0)).toEqual({ max: 1, sum: 1 });
  expect(memtable.valueSummary(2, 0)).toEqual({ max: 2, sum: 3 });
  expect(memtable.bytes).toBeGreaterThanOrEqual(summaryBytes);
  memtable.release();
  // Readers older than the publication size the same positions without reading their pages.
  expect(memtable.valueSummary(1, 0)).toEqual({ max: 1, sum: 1 });
  expect(memtable.valueSummary(2, 0)).toEqual({ max: 2, sum: 3 });
  expect(memtable.bytes, "only the summaries stay charged").toBe(summaryBytes);
  memtable.dropDeltas();
  expect(memtable.valueSummary(1, 0), "no reader is left to size").toBeNull();
  expect(memtable.bytes, "nothing stays charged").toBe(0);
  expect(charged).toBe(0);
  memtable.releaseAll();
});

it("charges what a read measured of a recovered group, and returns it with the key deltas", () => {
  let charged = 0;
  let refuse = true;
  const charge = {
    allocate: (n: number) => {
      if (refuse) return false;
      charged += n;
      return true;
    },
    free: (n: number) => {
      charged -= n;
    },
  };
  const memtable = new Memtable(1, 0, 1, columns, [], charge, 4_096);
  // As recovery makes one: rows that never passed through `append`, in a published group.
  memtable.rowCount = 3_000;
  memtable.storedRows = 3_000;
  memtable.keepMeasured(1, 0, 2_048, 5, 9);
  expect(memtable.measuredSummary(1, 0, 2_048), "no group: nothing to keep").toBeNull();
  memtable.published = {
    group: {
      groupId: 1,
      firstRowId: 0,
      lastRowId: 2_999,
      rowCount: 3_000,
      liveRowCount: 3_000,
      root: { extent: { offset: 0, length: 1 }, offset: 0, length: 1, checksum: 0 },
      deletions: null,
    },
    groupRoot: { rowCount: 3_000, columns: [], rowIds: { kind: "dense" } },
    runs: new Map(),
    pin: { generation: 0, label: "test", released: false, release: () => undefined },
  };
  memtable.keepMeasured(1, 0, 2_048, 5, 9);
  expect(memtable.measuredSummary(1, 0, 2_048), "refused: measured again").toBeNull();
  refuse = false;
  const counted = countTypedArrays();
  memtable.keepMeasured(1, 0, 2_048, 5, 9);
  memtable.keepMeasured(2, 1, 900, 7, 8);
  expect(counted.bytes(), "every byte charged, once").toBe(charged);
  expect(memtable.bytes).toBe(charged);
  expect(memtable.measuredSummary(1, 0, 2_048)).toEqual({ max: 5, sum: 9 });
  expect(memtable.measuredSummary(1, 1, 952), "another chunk").toBeNull();
  expect(memtable.measuredSummary(2, 0, 2_048), "another column").toBeNull();
  // A view that sees fewer rows reads an upper bound; one that sees more measures again.
  expect(memtable.measuredSummary(2, 1, 900)).toEqual({ max: 7, sum: 8 });
  expect(memtable.measuredSummary(2, 1, 500)).toEqual({ max: 7, sum: 8 });
  expect(memtable.measuredSummary(2, 1, 952)).toBeNull();
  expect(memtable.measuredSummary(1, 2, 1), "past the memtable").toBeNull();
  memtable.dropDeltas();
  expect(memtable.measuredSummary(1, 0, 2_048), "no reader is left to size").toBeNull();
  memtable.keepMeasured(1, 0, 2_048, 5, 9);
  expect(charged, "nothing stays charged, nor is kept again").toBe(0);
  memtable.releaseAll();
});
