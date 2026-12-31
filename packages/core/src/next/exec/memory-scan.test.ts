/**
 * The memory-segment scan (exec/memory-scan.ts) under the pipeline driver: at most one borrowed
 * chunk per segment (the double poisons a chunk's vectors as soon as another chunk is asked for),
 * deletions as the selection, and re-pointed segments whose `chunk()` is async.
 */
import { describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import { seedsFor } from "../../testing/seeds.js";
import { createReach } from "../../testing/reach.js";
import {
  MEMORY_CHUNK_ROWS,
  type ChunkOutput,
  type ChunkResult,
  type DeletionVector,
  type MemorySegment,
  type PortableChunk,
} from "../access/snapshot.js";
import type { PhysicalType } from "../types.js";
import { decodeUtf8, VarlenBuilder, type ByteCharge } from "../vector/varlen.js";
import {
  allocateFlat,
  type Batch,
  type FlatVector,
  type Selection,
  type Vector,
} from "../vector/vector.js";
import { UnsupportedPlanError } from "./errors.js";
import { MemorySegmentScan } from "./memory-scan.js";
import { drive, taskClock, type Operator, type PushResult } from "./pipeline.js";

const INT = { kind: "int32", bits: 32 } as const;
const TEXT: PhysicalType = { kind: "text" };
const FROZEN = { now: () => 0 };

/** Deletes every position divisible by `every`. */
function deleting(every: number): DeletionVector {
  return {
    deletedCount: 0,
    isDeleted: (position) => position % every === 0,
    liveRows(from, length, input, out: Selection) {
      out.count = 0;
      for (let k = 0; k < length; k++)
        if ((input === null || input.rows.includes(k)) && (from + k) % every !== 0)
          out.rows[out.count++] = k;
    },
  };
}

/**
 * A memory segment of `rows` rows whose column c holds `c × 1,000,000 + position`. It lends one
 * chunk at a time: asking for another chunk index poisons (fills with −1) every vector it lent
 * for the previous one. `repointed`: chunks decode into `out` behind a Promise instead.
 */
class LendingSegment implements MemorySegment {
  readonly kind = "memory";
  readHint(): never {
    throw new TypeError("This legacy scan fixture does not implement bounded reads");
  }
  readonly liveRowCount: number;
  lentChunk = -1;
  readonly #lent: FlatVector[] = [];
  calls = 0;
  constructor(
    readonly index: number,
    readonly rowCount: number,
    readonly repointed = false,
    readonly removed: DeletionVector | null = null,
  ) {
    this.liveRowCount = rowCount;
  }
  deletions(): DeletionVector | null {
    return this.removed;
  }
  statistics() {
    return null;
  }
  pages() {
    return [];
  }
  chunk(
    columnId: number,
    chunk: number,
    out: ChunkOutput,
    startRow = 0,
  ): ChunkResult | Promise<ChunkResult> {
    this.calls += 1;
    if (chunk !== this.lentChunk) {
      for (const vector of this.#lent)
        if (vector.data.layout === "i32") vector.data.values.fill(-1);
      this.#lent.length = 0;
      this.lentChunk = chunk;
    }
    const from = chunk * MEMORY_CHUNK_ROWS;
    const length = Math.min(MEMORY_CHUNK_ROWS, this.rowCount - from);
    if (this.repointed) {
      // Decodes rows startRow … into out (slot k = chunk row startRow + k).
      const target = out.flat;
      if (target.data.layout !== "i32") throw new TypeError("int32");
      for (let row = startRow; row < length; row++)
        target.data.values[row - startRow] = columnId * 1_000_000 + from + row;
      target.length = length - startRow;
      return Promise.resolve(whole(target, startRow, length - startRow));
    }
    const target = allocateFlat(INT, length);
    if (target.data.layout !== "i32") throw new TypeError("int32");
    for (let k = 0; k < length; k++) target.data.values[k] = columnId * 1_000_000 + from + k;
    target.length = length;
    this.#lent.push(target);
    return whole(target, 0, length);
  }
}

function whole(vector: Vector, firstRow: number, rowCount: number): ChunkResult {
  return { vector, firstRow, rowCount, complete: true, reason: null };
}

/**
 * A re-pointed segment of `rowCount` rows with an int32 column (id 1: the position) and a text
 * column (id 2: `"v" + position` padded to `width` bytes), whose text decode stops when the caller's
 * varlen builder is full. Records every `chunk()` call as `[columnId, chunk, startRow]`.
 */
class PartialTextSegment implements MemorySegment {
  readonly kind = "memory";
  readHint(): never {
    throw new TypeError("This legacy scan fixture does not implement bounded reads");
  }
  readonly liveRowCount: number;
  readonly calls: Array<[number, number, number]> = [];
  constructor(
    readonly index: number,
    readonly rowCount: number,
    readonly removed: DeletionVector | null = null,
    readonly width = 8,
  ) {
    this.liveRowCount = rowCount;
  }
  deletions(): DeletionVector | null {
    return this.removed;
  }
  statistics() {
    return null;
  }
  pages() {
    return [];
  }
  chunk(columnId: number, chunk: number, out: ChunkOutput, startRow = 0): Promise<ChunkResult> {
    this.calls.push([columnId, chunk, startRow]);
    const from = chunk * MEMORY_CHUNK_ROWS;
    const length = Math.min(MEMORY_CHUNK_ROWS, this.rowCount - from);
    if (!(startRow >= 0 && startRow < length)) throw new RangeError("startRow out of range");
    if (columnId === 1) {
      const target = out.flat;
      if (target.data.layout !== "i32") throw new TypeError("int32");
      for (let row = startRow; row < length; row++) target.data.values[row - startRow] = from + row;
      target.length = length - startRow;
      return Promise.resolve(whole(target, startRow, length - startRow));
    }
    const builder = out.varlen;
    if (builder === null) throw new TypeError("text needs a varlen builder");
    let row = startRow;
    let reason: "full" | "denied" | null = null;
    for (; row < length; row++) {
      const appended = builder.appendString(text(from + row, this.width));
      if (appended !== "ok") {
        reason = appended;
        break;
      }
    }
    const rowCount = row - startRow;
    const vector: FlatVector = {
      form: "flat",
      type: TEXT,
      length: rowCount,
      validity: null,
      data: builder.data(),
    };
    return Promise.resolve({
      vector,
      firstRow: startRow,
      rowCount,
      complete: reason === null,
      reason,
    });
  }
}

const text = (position: number, width = 8) => `v${String(position).padStart(width - 1, "0")}`;

/** Copies every active value as it arrives (and checks it was not poisoned). */
class Copying implements Operator {
  readonly rows: Array<Array<number | string>> = [];
  readonly batches: number[] = [];
  push(batch: Batch): PushResult {
    const active = batch.selection;
    const count = active === null ? batch.length : active.count;
    this.batches.push(count);
    for (let k = 0; k < count; k++) {
      const row = active === null ? k : (active.rows[k] ?? 0);
      this.rows.push(
        batch.columns.map((column) =>
          column.form !== "flat"
            ? 0
            : column.data.layout === "i32"
              ? (column.data.values[row] ?? 0)
              : column.data.layout === "varlen"
                ? decodeUtf8(column.data, row)
                : 0,
        ),
      );
    }
    return "ready";
  }
  ready(): Promise<void> {
    return Promise.resolve();
  }
  finish(): void {
    // nothing buffered
  }
  abort(): void {
    // nothing held
  }
}

function outputs(count: number): ChunkOutput[] {
  return Array.from({ length: count }, () => ({
    flat: allocateFlat(INT, MEMORY_CHUNK_ROWS),
    codes: new Int32Array(MEMORY_CHUNK_ROWS),
    varlen: null,
  }));
}

function expected(
  rows: number,
  columns: readonly number[],
  keep: (position: number) => boolean = () => true,
) {
  const out: number[][] = [];
  for (let position = 0; position < rows; position++)
    if (keep(position)) out.push(columns.map((column) => column * 1_000_000 + position));
  return out;
}

describe("MemorySegmentScan", () => {
  it("reads resident chunks synchronously, one borrowed chunk per segment", () => {
    const segments = [new LendingSegment(0, 5000), new LendingSegment(1, 100)];
    const sink = new Copying();
    // A frozen clock: no yield is due, so only a real Promise could make the run async.
    const run = drive(new MemorySegmentScan(segments, [1, 2], outputs(2)), sink, undefined, FROZEN);
    expect(run).toBeUndefined(); // no await anywhere
    expect(sink.rows).toEqual([...expected(5000, [1, 2]), ...expected(100, [1, 2])]);
    expect(sink.rows.flat().includes(-1)).toBe(false); // never read after the lender took it back
    expect(segments[0]?.calls).toBe(3 * 2);
  });

  it("applies deletions as the batch selection", () => {
    const segment = new LendingSegment(0, 3000, false, deleting(3));
    const sink = new Copying();
    expect(
      drive(new MemorySegmentScan([segment], [4], outputs(1)), sink, undefined, FROZEN),
    ).toBeUndefined();
    expect(sink.rows).toEqual(expected(3000, [4], (position) => position % 3 !== 0));
  });

  it("handles re-pointed segments whose chunk() is async", async () => {
    const segments = [new LendingSegment(0, 2100), new LendingSegment(1, 3000, true)];
    const sink = new Copying();
    const run = drive(new MemorySegmentScan(segments, [1, 7], outputs(2)), sink);
    expect(run).toBeInstanceOf(Promise);
    await run;
    expect(sink.rows).toEqual([...expected(2100, [1, 7]), ...expected(3000, [1, 7])]);
  });

  it("resumes a partial re-pointed chunk at its resume row, within the same chunk index", async () => {
    // 3,000 rows (two chunks), every 5th deleted; 8-byte values under a 64-byte batch target, so
    // each text decode stops (`full`) after 8 rows and the scan resumes at the next row.
    const segment = new PartialTextSegment(0, 3000, deleting(5));
    const allowance: ByteCharge = { allocate: () => true, free: () => undefined };
    const out: ChunkOutput[] = [
      {
        flat: allocateFlat(INT, MEMORY_CHUNK_ROWS),
        codes: new Int32Array(MEMORY_CHUNK_ROWS),
        varlen: null,
      },
      {
        flat: allocateFlat(TEXT, MEMORY_CHUNK_ROWS),
        codes: new Int32Array(MEMORY_CHUNK_ROWS),
        varlen: new VarlenBuilder(MEMORY_CHUNK_ROWS, allowance, 64, 64),
      },
    ];
    const sink = new Copying();
    await drive(new MemorySegmentScan([segment], [1, 2], out), sink);
    const want: Array<[number, string]> = [];
    for (let position = 0; position < 3000; position++)
      if (position % 5 !== 0) want.push([position, text(position)]);
    expect(sink.rows).toEqual(want);
    // Every batch is one 8-row part (the last part of a chunk may be shorter), deletions applied.
    expect(Math.max(...sink.batches)).toBeLessThanOrEqual(8);
    // Each part reads both columns from the same start row; chunk indices never go back.
    const starts = segment.calls
      .filter(([column]) => column === 2)
      .map(([, chunk, start]) => [chunk, start]);
    expect(starts).toHaveLength(Math.ceil(2048 / 8) + Math.ceil(952 / 8));
    // Position 0 is deleted: the first part starts at the first live row.
    expect(starts.slice(0, 3)).toEqual([
      [0, 1],
      [0, 9],
      [0, 17],
    ]);
    expect(starts.at(256)).toEqual([1, 0]);
    expect(
      segment.calls.filter(([column]) => column === 1).map(([, chunk, start]) => [chunk, start]),
    ).toEqual(starts);
    const chunks = segment.calls.map(([, chunk]) => chunk);
    expect(chunks).toEqual([...chunks].sort((a, b) => a - b));
  });

  it("decodes only the span of a chunk's live rows, never the dead rows around it", async () => {
    // An index fetch selects one row: the rows before and after it in its chunk are not read.
    // Live: positions 700, 701 and 900 of chunk 0; no live row in chunk 1.
    const live = new Set([700, 701, 900]);
    const selected: DeletionVector = {
      deletedCount: 3000 - live.size,
      isDeleted: (position) => !live.has(position),
      liveRows(from, length, input, out: Selection) {
        out.count = 0;
        for (let k = 0; k < length; k++)
          if ((input === null || input.rows.includes(k)) && live.has(from + k))
            out.rows[out.count++] = k;
      },
    };
    const segment = new PartialTextSegment(0, 3000, selected);
    const allowance: ByteCharge = { allocate: () => true, free: () => undefined };
    const out: ChunkOutput[] = [
      {
        flat: allocateFlat(INT, MEMORY_CHUNK_ROWS),
        codes: new Int32Array(MEMORY_CHUNK_ROWS),
        varlen: null,
      },
      {
        flat: allocateFlat(TEXT, MEMORY_CHUNK_ROWS),
        codes: new Int32Array(MEMORY_CHUNK_ROWS),
        varlen: new VarlenBuilder(MEMORY_CHUNK_ROWS, allowance, 64, 64),
      },
    ];
    const sink = new Copying();
    await drive(new MemorySegmentScan([segment], [1, 2], out), sink);
    expect(sink.rows).toEqual([...live].map((position) => [position, text(position)]));
    // 8-row parts from row 700; the part holding row 900 is the last read of the scan.
    const starts = segment.calls.filter(([column]) => column === 2).map(([, , start]) => start);
    expect(starts[0]).toBe(700);
    expect(starts.at(-1)).toBe(900 - ((900 - 700) % 8));
    expect(segment.calls.every(([, chunk]) => chunk === 0)).toBe(true);
  });

  it("refuses a denied part with no row (no progress loan to borrow)", async () => {
    // 32-byte values: the first one already needs more than the builder's 16-byte minimum arena.
    const segment = new PartialTextSegment(0, 10, null, 32);
    // The grant admits the builder's minimum, then refuses every growth.
    let admitting = true;
    const refusing: ByteCharge = { allocate: () => admitting, free: () => undefined };
    const varlen = new VarlenBuilder(MEMORY_CHUNK_ROWS, refusing, 64, 4);
    admitting = false;
    const out: ChunkOutput[] = [
      {
        flat: allocateFlat(INT, MEMORY_CHUNK_ROWS),
        codes: new Int32Array(MEMORY_CHUNK_ROWS),
        varlen: null,
      },
      {
        flat: allocateFlat(TEXT, MEMORY_CHUNK_ROWS),
        codes: new Int32Array(MEMORY_CHUNK_ROWS),
        varlen,
      },
    ];
    await expect(
      drive(new MemorySegmentScan([segment], [1, 2], out), new Copying()),
    ).rejects.toThrow(UnsupportedPlanError);
  });
});

it.each(seedsFor("next-memory-scan-demand", [0xc903, 0xc904]))(
  "retains every live row across bounded borrowed intervals (seed %i)",
  async (seed) => {
    const reach = createReach("memory demand", [
      "resident",
      "repointed",
      "deleted",
      "all-live",
      "bounded",
      "suffix",
      "chunk-boundary",
    ]);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 10, max: 97 }),
        fc.integer({ min: 1, max: 7 }),
        fc.boolean(),
        fc.boolean(),
        fc.integer({ min: 2, max: 8 }),
        fc.boolean(),
        async (rows, maximum, repointed, removed, every, crossChunk) => {
          reach.beginHistory();
          const total = rows + (crossChunk ? MEMORY_CHUNK_ROWS : 0);
          const segment = new LendingSegment(0, total, repointed, removed ? deleting(every) : null),
            scan = new MemorySegmentScan([segment], [1], outputs(1));
          const actual: number[] = [];
          let batches = 0;
          try {
            for (;;) {
              const item = await scan.next(maximum);
              if (item === null) break;
              const batch = item.batch,
                count = batch.selection?.count ?? batch.length;
              expect(count).toBeLessThanOrEqual(maximum);
              const column = batch.columns[0];
              if (column?.form !== "flat" || column.data.layout !== "i32")
                throw new Error("expected int32");
              for (let k = 0; k < count; k++)
                actual.push(column.data.values[batch.selection?.rows[k] ?? k] ?? -1);
              batches++;
            }
          } finally {
            scan.abort();
          }
          expect(actual).toEqual(
            Array.from({ length: total }, (_, k) => k)
              .filter((k) => !removed || k % every !== 0)
              .map((k) => 1_000_000 + k),
          );
          reach.reach(repointed ? "repointed" : "resident");
          reach.reach(removed ? "deleted" : "all-live");
          reach.reach("bounded");
          if (batches > 1) reach.reach("suffix");
          if (crossChunk) reach.reach("chunk-boundary");
        },
      ),
      {
        seed,
        numRuns: 24,
        examples: [
          [33, 2, false, true, 3, true],
          [64, 3, true, false, 2, false],
        ],
      },
    );
    reach.assertReached();
  },
);

it("selects a sparse predicate in one borrowed interval before applying its row bound", async () => {
  const segment = new LendingSegment(0, 97, false, deleting(3));
  const selected: Selection = { rows: new Uint16Array(MEMORY_CHUNK_ROWS), count: 0 };
  let evaluations = 0;
  const scan = new MemorySegmentScan([segment], [1], outputs(1), undefined, (batch) => {
    evaluations++;
    selected.count = 0;
    const column = batch.columns[0];
    if (column?.form !== "flat" || column.data.layout !== "i32") throw new Error("int32 expected");
    for (let k = 0; k < (batch.selection?.count ?? batch.length); k++) {
      const row = batch.selection?.rows[k] ?? k;
      if (column.data.values[row] === 1_000_095) selected.rows[selected.count++] = row;
    }
    return selected;
  });
  try {
    const item = await scan.next(1);
    expect(item).not.toBeNull();
    expect(item?.batch.selection?.count).toBe(1);
    expect(evaluations).toBe(1);
    expect(segment.calls).toBe(1);
    expect(await scan.next(1)).toBeNull();
  } finally {
    scan.abort();
  }
});

it("ends segment borrow when pre-filtering finishes a segment with zero matches and disables pre-filtering when maxRows is bounded", async () => {
  let borrowing = false;
  let endBorrowCalls = 0;
  let portableCalls = 0;
  const rows = 64;
  const residentVec = allocateFlat(INT, rows);
  if (residentVec.data.layout !== "i32") throw new Error("int32");
  for (let i = 0; i < rows; i++) residentVec.data.values[i] = i;
  residentVec.length = rows;

  const segment: MemorySegment & { readonly borrowing: boolean; endBorrow(): void } = {
    kind: "memory",
    index: 0,
    rowCount: rows,
    liveRowCount: rows,
    get borrowing() {
      return borrowing;
    },
    endBorrow() {
      endBorrowCalls++;
      borrowing = false;
    },
    deletions: () => null,
    statistics: () => null,
    pages: () => [],
    portableChunk(_columnId, chunk) {
      portableCalls++;
      borrowing = true;
      return { kind: "resident", vector: residentVec, firstRow: chunk * MEMORY_CHUNK_ROWS };
    },
    readHint(request) {
      const count = Math.min(request.maxRows, rows - request.startRow);
      return {
        request,
        rowCount: count,
        outputBytes: count * 4,
        outputs: request.columns.map((columnId) => ({
          columnId,
          row: request.startRow,
          rows: count,
          varlenBytes: 0,
          bytes: count * 4,
          shape: {
            layout: "i32" as const,
            validity: false,
            integer: null,
            scales: false,
            scale: null,
            specials: false,
          },
        })),
        residentBytes: 0,
        scratchBytes: 0,
        ioBytes: 0,
        oversized: false,
        token: {},
      };
    },
    chunk(_columnId, _chunk, out, startRow = 0) {
      const target = out.flat;
      if (target.data.layout !== "i32") throw new Error("int32");
      const count = rows - startRow;
      for (let i = 0; i < count; i++) target.data.values[i] = startRow + i;
      target.length = count;
      return { vector: target, firstRow: startRow, rowCount: count, complete: true, reason: null };
    },
  };

  const budget: ByteCharge = { allocate: () => true, free: () => undefined };
  const bounded = {
    context: {
      pages: {
        peek: () => null,
        read: () => Promise.resolve({ bytes: [], release: () => undefined }),
      },
      budget,
      signal: new AbortController().signal,
    },
    targetBytes: 64 * 1024,
  };
  const emptySel: Selection = { rows: new Uint16Array(MEMORY_CHUNK_ROWS), count: 0 };

  // Unbounded scan with zero matches on the zero-copy fast path: ends borrow cleanly.
  const unbounded = new MemorySegmentScan(
    [segment],
    [1],
    outputs(1),
    undefined,
    () => {
      emptySel.count = 0;
      return emptySel;
    },
    bounded,
    [0],
  );
  try {
    expect(await unbounded.next(MEMORY_CHUNK_ROWS)).toBeNull();
    expect(portableCalls).toBe(1);
    expect(endBorrowCalls).toBe(1);
    expect(borrowing).toBe(false);
  } finally {
    unbounded.close();
  }

  // Unbounded scan whose chunk exceeds `targetBytes` (256 > 64): zero-copy fast path declines
  // it, then the pre-filter path runs via `portableChunk` and MUST end its borrow on zero matches.
  portableCalls = 0;
  endBorrowCalls = 0;
  const prefilterScan = new MemorySegmentScan(
    [segment],
    [1],
    outputs(1),
    undefined,
    () => {
      emptySel.count = 0;
      return emptySel;
    },
    { ...bounded, targetBytes: 64 },
    [0],
  );
  try {
    expect(await prefilterScan.next(MEMORY_CHUNK_ROWS)).toBeNull();
    expect(portableCalls).toBe(2);
    expect(endBorrowCalls).toBe(2);
    expect(borrowing).toBe(false);
  } finally {
    prefilterScan.close();
  }

  // Bounded scan (`maxRows = 1`): must NOT invoke whole-chunk pre-filter (`portableChunk`).
  portableCalls = 0;
  const boundedScan = new MemorySegmentScan(
    [segment],
    [1],
    outputs(1),
    undefined,
    () => {
      emptySel.rows[0] = 0;
      emptySel.count = 1;
      return emptySel;
    },
    bounded,
    [0],
  );
  try {
    const item = await boundedScan.next(1);
    expect(item?.batch.selection?.count).toBe(1);
    expect(portableCalls).toBe(0);
  } finally {
    boundedScan.close();
  }
});

it("compact-copies sparse resident MemorySegment selections without full-span readHint, and falls back on tight budget", async () => {
  const rows = 1024;
  const picked = [5, 42, 317, 999];
  const residentVec = allocateFlat(INT, rows);
  if (residentVec.data.layout !== "i32") throw new Error("int32");
  for (let i = 0; i < rows; i++) residentVec.data.values[i] = i * 10;

  let borrowing = false;
  let endBorrowCalls = 0;
  let readHintCalls = 0;

  const deletions: DeletionVector = {
    deletedCount: rows - picked.length,
    isDeleted: (pos) => !picked.includes(pos),
    liveRows(from, length, _input, out) {
      let count = 0;
      for (const p of picked) {
        if (p >= from && p < from + length) out.rows[count++] = p - from;
      }
      out.count = count;
    },
  };

  const segment: MemorySegment & { readonly borrowing: boolean; endBorrow(): void } = {
    kind: "memory",
    index: 0,
    rowCount: rows,
    liveRowCount: picked.length,
    get borrowing() {
      return borrowing;
    },
    endBorrow() {
      endBorrowCalls++;
      borrowing = false;
    },
    deletions: () => deletions,
    statistics: () => null,
    pages: () => [],
    portableChunk(_columnId, chunk) {
      borrowing = true;
      return { kind: "resident", vector: residentVec, firstRow: chunk * MEMORY_CHUNK_ROWS };
    },
    readHint(request) {
      readHintCalls++;
      const count = Math.min(request.maxRows, rows - request.startRow);
      return {
        request,
        rowCount: count,
        outputBytes: count * 4,
        outputs: request.columns.map((columnId) => ({
          columnId,
          row: request.startRow,
          rows: count,
          varlenBytes: 0,
          bytes: count * 4,
          shape: {
            layout: "i32" as const,
            validity: false,
            integer: null,
            scales: false,
            scale: null,
            specials: false,
          },
        })),
        residentBytes: 0,
        scratchBytes: 0,
        ioBytes: 0,
        oversized: false,
        token: {},
      };
    },
    chunk(_columnId, _chunk, out, startRow = 0) {
      const target = out.flat;
      if (target.data.layout !== "i32") throw new Error("int32");
      const count = rows - startRow;
      for (let i = 0; i < count; i++) target.data.values[i] = (startRow + i) * 10;
      target.length = count;
      return { vector: target, firstRow: startRow, rowCount: count, complete: true, reason: null };
    },
  };

  let allocated = 0;
  let allowAlloc = true;
  const budget: ByteCharge = {
    allocate: (n) => {
      if (!allowAlloc) return false;
      allocated += n;
      return true;
    },
    free: (n) => {
      allocated -= n;
    },
  };
  const bounded = {
    context: {
      pages: {
        peek: () => null,
        read: () => Promise.resolve({ bytes: [], release: () => undefined }),
      },
      budget,
      signal: new AbortController().signal,
    },
    targetBytes: 64 * 1024,
  };

  // Case 1: compactSparse = true copies only the 4 picked rows with 0 readHint calls.
  const sparse = new MemorySegmentScan(
    [segment],
    [1],
    outputs(1),
    undefined,
    undefined,
    bounded,
    undefined,
    true,
  );
  try {
    const item = await sparse.next(MEMORY_CHUNK_ROWS);
    expect(item?.batch.length).toBe(picked.length);
    expect(item?.batch.selection).toBeNull();
    const col = item?.batch.columns[0];
    expect(col?.form).toBe("flat");
    if (col?.form === "flat" && col.data.layout === "i32") {
      expect(Array.from(col.data.values.subarray(0, picked.length))).toEqual(
        picked.map((p) => p * 10),
      );
    }
    expect(await sparse.next(MEMORY_CHUNK_ROWS)).toBeNull();
    expect(readHintCalls).toBe(0);
    expect(endBorrowCalls).toBe(1);
    expect(borrowing).toBe(false);
  } finally {
    sparse.close();
  }
  expect(allocated).toBe(0);

  // Case 2: tight budget refuses sparse store -> falls back to readHint + chunk cleanly.
  readHintCalls = 0;
  endBorrowCalls = 0;
  let firstDeny = true;
  const tightBudget: ByteCharge = {
    allocate: (n) => {
      if (firstDeny) {
        firstDeny = false;
        return false;
      }
      allocated += n;
      return true;
    },
    free: (n) => {
      allocated -= n;
    },
  };
  const fallback = new MemorySegmentScan(
    [segment],
    [1],
    outputs(1),
    undefined,
    undefined,
    { ...bounded, context: { ...bounded.context, budget: tightBudget } },
    undefined,
    true,
  );
  try {
    const item = await fallback.next(MEMORY_CHUNK_ROWS);
    expect(readHintCalls).toBe(1);
    expect(borrowing).toBe(false);
    expect(item?.batch.selection?.count).toBe(picked.length);
  } finally {
    fallback.close();
  }
  expect(allocated).toBe(0);

  // Case 3: compactSparse = false keeps ordinary readHint path (preserves locator coordinates).
  readHintCalls = 0;
  allowAlloc = true;
  const withLoc = new MemorySegmentScan(
    [segment],
    [1],
    outputs(1),
    undefined,
    undefined,
    bounded,
    undefined,
    false,
  );
  try {
    const item = await withLoc.next(MEMORY_CHUNK_ROWS);
    expect(readHintCalls).toBe(1);
    expect(item?.batch.selection?.count).toBe(picked.length);
  } finally {
    withLoc.close();
  }
  expect(allocated).toBe(0);
});

it("zero-copy resident borrow releases on next, abort, close, async abort, and async stored fallback", async () => {
  const rows = 16;
  const v0 = allocateFlat(INT, rows);
  const v1 = allocateFlat(INT, rows);
  if (v0.data.layout !== "i32" || v1.data.layout !== "i32") throw new Error("int32");
  for (let i = 0; i < rows; i++) {
    v0.data.values[i] = i;
    v1.data.values[i] = i * 10;
  }
  v0.length = rows;
  v1.length = rows;

  let borrowing = false;
  let endBorrowCalls = 0;
  let readHintCalls = 0;
  let portableImpl: (columnId: number, chunk: number) => PortableChunk | Promise<PortableChunk> = (
    columnId,
    chunk,
  ) => {
    borrowing = true;
    return {
      kind: "resident",
      vector: columnId === 1 ? v0 : v1,
      firstRow: chunk * MEMORY_CHUNK_ROWS,
    };
  };

  const segment: MemorySegment & { readonly borrowing: boolean; endBorrow(): void } = {
    kind: "memory",
    index: 0,
    rowCount: rows,
    liveRowCount: rows,
    get borrowing() {
      return borrowing;
    },
    endBorrow() {
      endBorrowCalls++;
      borrowing = false;
    },
    deletions: () => null,
    statistics: () => null,
    pages: () => [],
    portableChunk: (columnId, chunk) => portableImpl(columnId, chunk),
    readHint(request) {
      readHintCalls++;
      return {
        request,
        rowCount: rows,
        outputBytes: rows * 8,
        outputs: request.columns.map((columnId) => ({
          columnId,
          row: request.startRow,
          rows,
          varlenBytes: 0,
          bytes: rows * 4,
          shape: {
            layout: "i32" as const,
            validity: false,
            integer: null,
            scales: false,
            scale: null,
            specials: false,
          },
        })),
        residentBytes: 0,
        scratchBytes: 0,
        ioBytes: 0,
        oversized: false,
        token: {},
      };
    },
    chunk(columnId, _chunk, out, startRow = 0) {
      const target = out.flat;
      if (target.data.layout !== "i32") throw new Error("int32");
      const count = rows - startRow;
      for (let i = 0; i < count; i++) {
        target.data.values[i] = columnId === 1 ? startRow + i : (startRow + i) * 10;
      }
      target.length = count;
      return { vector: target, firstRow: startRow, rowCount: count, complete: true, reason: null };
    },
  };

  const budget: ByteCharge = { allocate: () => true, free: () => undefined };
  const bounded = {
    context: {
      pages: {
        peek: () => null,
        read: () => Promise.resolve({ bytes: [], release: () => undefined }),
      },
      budget,
      signal: new AbortController().signal,
    },
    targetBytes: 64 * 1024,
  };

  const origNow = performance.now.bind(performance);
  performance.now = () => 1000;
  taskClock.begin();
  try {
    // 1. Sync zero-copy emit -> stays borrowed while batch is live, released on next()
    const scan1 = new MemorySegmentScan(
      [segment],
      [1, 2],
      outputs(2),
      undefined,
      undefined,
      bounded,
    );
    const first = await scan1.next(MEMORY_CHUNK_ROWS);
    expect(first?.batch.columns[0]).toBe(v0);
    expect(readHintCalls).toBe(0);
    expect(borrowing).toBe(true);
    expect(endBorrowCalls).toBe(0);
    expect(await scan1.next(MEMORY_CHUNK_ROWS)).toBeNull();
    expect(borrowing).toBe(false);
    expect(endBorrowCalls).toBe(1);
    scan1.close();

    // 2. Sync zero-copy emit followed by abort() / close() releases borrow
    endBorrowCalls = 0;
    const scanAbort = new MemorySegmentScan(
      [segment],
      [1, 2],
      outputs(2),
      undefined,
      undefined,
      bounded,
    );
    expect(await scanAbort.next(MEMORY_CHUNK_ROWS)).not.toBeNull();
    expect(borrowing).toBe(true);
    scanAbort.abort();
    expect(borrowing).toBe(false);
    expect(endBorrowCalls).toBe(1);
    scanAbort.close();

    endBorrowCalls = 0;
    const scanClose = new MemorySegmentScan(
      [segment],
      [1, 2],
      outputs(2),
      undefined,
      undefined,
      bounded,
    );
    expect(await scanClose.next(MEMORY_CHUNK_ROWS)).not.toBeNull();
    expect(borrowing).toBe(true);
    scanClose.close();
    expect(borrowing).toBe(false);
    expect(endBorrowCalls).toBe(1);

    // 3. Async portableChunk aborted mid-await -> releases borrow and returns null
    endBorrowCalls = 0;
    let releaseAsync!: (value: PortableChunk) => void;
    portableImpl = () => {
      borrowing = true;
      return new Promise<PortableChunk>((resolve) => {
        releaseAsync = resolve;
      });
    };
    const scanAsyncAbort = new MemorySegmentScan(
      [segment],
      [1, 2],
      outputs(2),
      undefined,
      undefined,
      bounded,
    );
    const pending = scanAsyncAbort.next(MEMORY_CHUNK_ROWS);
    expect(borrowing).toBe(true);
    scanAsyncAbort.abort();
    releaseAsync({ kind: "resident", vector: v0, firstRow: 0 });
    expect(await pending).toBeNull();
    expect(borrowing).toBe(false);
    expect(endBorrowCalls).toBe(1);
    scanAsyncAbort.close();

    // 4. Async portableChunk returning "stored" on col 2 -> releases borrow and falls back to readHint
    endBorrowCalls = 0;
    readHintCalls = 0;
    portableImpl = (columnId) => {
      if (columnId === 1) {
        borrowing = true;
        return Promise.resolve({ kind: "resident", vector: v0, firstRow: 0 });
      }
      return Promise.resolve({
        kind: "stored",
        chunk: {} as never,
        firstRow: 0,
      });
    };
    const scanFallback = new MemorySegmentScan(
      [segment],
      [1, 2],
      outputs(2),
      undefined,
      undefined,
      bounded,
    );
    const fallbackItem = await scanFallback.next(MEMORY_CHUNK_ROWS);
    expect(fallbackItem?.batch.length).toBe(rows);
    expect(readHintCalls).toBe(1);
    expect(borrowing).toBe(false);
    expect(endBorrowCalls).toBe(1);
    scanFallback.close();

    // 5. When taskClock is due, yields a task and still stays on the zero-copy fast path (0 readHints)
    endBorrowCalls = 0;
    readHintCalls = 0;
    portableImpl = (columnId) => {
      borrowing = true;
      return { kind: "resident", vector: columnId === 1 ? v0 : v1, firstRow: 0 };
    };
    performance.now = () => 2000;
    const scanYield = new MemorySegmentScan(
      [segment],
      [1, 2],
      outputs(2),
      undefined,
      undefined,
      bounded,
    );
    const nextSpy = vi.spyOn(MemorySegmentScan.prototype, "next");
    try {
      const yielded = scanYield.next(MEMORY_CHUNK_ROWS);
      expect(yielded).toBeInstanceOf(Promise);
      const yieldedItem = await yielded;
      expect(yieldedItem?.batch.columns[0]).toBe(v0);
      expect(nextSpy).toHaveBeenCalledTimes(1);
    } finally {
      nextSpy.mockRestore();
    }
    expect(readHintCalls).toBe(0);
    expect(borrowing).toBe(true);
    scanYield.close();
    expect(borrowing).toBe(false);
    expect(endBorrowCalls).toBe(1);

    // 6. Abort, close, or signal abort during the cooperative yield leaves nothing borrowed
    endBorrowCalls = 0;
    performance.now = () => 3000;
    const scanYieldAbort = new MemorySegmentScan(
      [segment],
      [1, 2],
      outputs(2),
      undefined,
      undefined,
      bounded,
    );
    const pendingAbort = scanYieldAbort.next(MEMORY_CHUNK_ROWS);
    expect(pendingAbort).toBeInstanceOf(Promise);
    scanYieldAbort.abort();
    expect(await pendingAbort).toBeNull();
    expect(borrowing).toBe(false);
    scanYieldAbort.close();

    performance.now = () => 4000;
    const scanYieldClose = new MemorySegmentScan(
      [segment],
      [1, 2],
      outputs(2),
      undefined,
      undefined,
      bounded,
    );
    const pendingClose = scanYieldClose.next(MEMORY_CHUNK_ROWS);
    expect(pendingClose).toBeInstanceOf(Promise);
    scanYieldClose.close();
    expect(await pendingClose).toBeNull();
    expect(borrowing).toBe(false);

    const controller = new AbortController();
    performance.now = () => 5000;
    const scanYieldSignal = new MemorySegmentScan(
      [segment],
      [1, 2],
      outputs(2),
      undefined,
      undefined,
      { ...bounded, context: { ...bounded.context, signal: controller.signal } },
    );
    const pendingSignal = scanYieldSignal.next(MEMORY_CHUNK_ROWS);
    expect(pendingSignal).toBeInstanceOf(Promise);
    controller.abort(new Error("yield-cancelled"));
    await expect(pendingSignal).rejects.toThrow("yield-cancelled");
    expect(borrowing).toBe(false);
    scanYieldSignal.close();
  } finally {
    performance.now = origNow;
  }
});
