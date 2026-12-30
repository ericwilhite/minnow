/**
 * Invariant tests for analytical scan, decode, projection, column-store, reader, and index-access
 * fast paths.
 */
import { describe, expect, it, vi } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { ColumnDef } from "../access/catalog.js";
import type {
  DeletionVector,
  GroupSegment,
  PageSummary,
  TableSnapshot,
} from "../access/snapshot.js";
import type { ByteBudget } from "../access/space.js";
import { PageEncoding } from "../page/consume.js";
import type { ScalarExpr } from "../ir/ir.js";
import { KeyBatch } from "../keys/key-encoding.js";
import { Governor } from "../memory/governor.js";
import { parsePage } from "../page/decode.js";
import { PageCorruptionError, ValueTag } from "../page/format.js";
import { LARGE_VALUE_BYTES } from "../page/large-value.js";
import { MemoryExtentSpace } from "../page/memory-extents.js";
import { ChunkReader, PageBudgetError } from "../page/reader.js";
import { writeGroup, type TestValue } from "../page/test-support.js";
import type { PhysicalType } from "../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../vector/vector.js";
import { ColumnStore } from "./column-store.js";
import { ColumnTarget } from "./column-target.js";
import { ProjectOperator } from "./filter.js";
import { encodeIndexKey } from "./index-access.js";
import {
  F64,
  I32,
  I64,
  TEXT,
  UNCHARGED,
  bigints,
  cmp,
  col,
  decimal,
  decimals,
  dictionary,
  lit,
  numbers,
  texts,
  valueAt,
} from "./kernels/test-support.js";
import { OutputArena } from "./kernels/vectors.js";
import type { Operator, Transfer } from "./pipeline.js";
import { chunkReads, type ColumnChunkRef } from "./scan.js";
import { DirectKeyEncoder, PREFIX_WORDS, type SortColumn } from "./sort-keys.js";
import { TableScan } from "./table-scan.js";
import { GroupedTopK } from "./window-sort.js";

const encoder = new TextEncoder();
const N12 = decimal(12, 2);
const N_MIXED = decimal(null, null);
const NO_PAGES = (): readonly PageSummary[] => [];

function defined<T>(value: T | null | undefined): T {
  if (value === null || value === undefined) throw new Error("Expected defined value");
  return value;
}

function colDef(id: number, name: string, type: PhysicalType): ColumnDef {
  return {
    id,
    name,
    type,
    declared: { name: "x" } as never,
    nullable: true,
    defaultSql: null,
    generatedSql: null,
    identitySequence: null,
    missing: null,
  };
}

class TestBudget implements ByteBudget {
  held = 0;
  constructor(public limit = Infinity) {}
  allocate(bytes: number): boolean {
    if (this.held + bytes > this.limit) return false;
    this.held += bytes;
    return true;
  }
  free(bytes: number): void {
    this.held -= bytes;
    if (this.held < 0) throw new Error(`Freed more than held (${String(this.held)})`);
  }
}

function deletionsFromSet(deleted: ReadonlySet<number>): DeletionVector {
  return {
    deletedCount: deleted.size,
    isDeleted: (p: number) => deleted.has(p),
    liveRows(from: number, length: number, input: Selection | null, out: Selection): void {
      let n = 0;
      if (input === null) {
        for (let k = 0; k < length; k++) if (!deleted.has(from + k)) out.rows[n++] = k;
      } else {
        for (let k = 0; k < input.count; k++) {
          const row = input.rows[k] ?? 0;
          if (!deleted.has(from + row)) out.rows[n++] = row;
        }
      }
      out.count = n;
    },
  };
}

async function makeGroup(
  index: number,
  columns: Array<{ type: PhysicalType; values: TestValue[]; vector?: { scale?: number } }>,
  space: MemoryExtentSpace,
  options?: { deleted?: ReadonlySet<number>; inlineBytes?: number; batch?: number },
): Promise<GroupSegment> {
  const written = await writeGroup(columns, {
    space,
    inlineBytes: options?.inlineBytes ?? 512,
    batch: options?.batch ?? 1024,
  });
  const chunks: ColumnChunkRef[] = written.group.columns.map((c) => c);
  const deleted = options?.deleted;
  const rowCount = columns[0]?.values.length ?? 0;
  return {
    kind: "group",
    index,
    rowCount,
    liveRowCount: rowCount - (deleted?.size ?? 0),
    staged: false,
    group: { rowCount } as GroupSegment["group"],
    root: () => ({}) as Awaited<ReturnType<GroupSegment["root"]>>,
    chunk: (columnId: number) => chunks[columnId - 1] ?? null,
    deletions: () => (deleted === undefined ? null : deletionsFromSet(deleted)),
    statistics: () => null,
    pages: NO_PAGES,
  };
}

/** Exact owned-frame byte count including any newly attached text dictionary deltas (matches ResultSink). */
function ownedFrameBytes(batch: Batch, sentDictionaries: Set<number>): number {
  let bytes = 0;
  for (const vector of batch.columns) {
    if (vector.form === "dictionary") {
      bytes += vector.codes.byteLength;
      if (vector.validity !== null) bytes += vector.validity.byteLength;
      if (!sentDictionaries.has(vector.dictionaryId)) {
        sentDictionaries.add(vector.dictionaryId);
        const dict: FlatVector = vector.dictionary;
        if (dict.data.layout === "varlen") {
          bytes +=
            (dict.data.offsets[dict.length] ?? 0) -
            (dict.data.offsets[0] ?? 0) +
            4 * (dict.length + 1);
        }
      }
    } else if (vector.form === "flat") {
      if (vector.validity !== null) bytes += vector.validity.byteLength;
      switch (vector.data.layout) {
        case "i32":
        case "f32":
        case "f64":
        case "bool":
          bytes += vector.data.values.byteLength;
          break;
        case "varlen":
          bytes += vector.data.bytes.byteLength + vector.data.offsets.byteLength;
          break;
        default:
          break;
      }
    }
  }
  return bytes;
}

describe("owned dictionary sizing, sync dense scan, and sparse coalescing", () => {
  it("accounts for first-batch text dictionary delta bytes in owned export sizing", async () => {
    const space = new MemoryExtentSpace();
    const rowCount = 4096;
    // 200 distinct ~80-byte strings -> ~17 KiB text dictionary per group.
    const dictValues = Array.from(
      { length: 200 },
      (_, i) => `category_${String(i).padStart(4, "0")}_${"x".repeat(65)}`,
    );
    const makeRows = (seed: number) => [
      { type: I32, values: Array.from({ length: rowCount }, (_, i) => seed * 10_000 + i) },
      {
        type: TEXT,
        values: Array.from({ length: rowCount }, (_, i) =>
          encoder.encode(dictValues[(i + seed * 17) % dictValues.length] ?? ""),
        ),
      },
    ];
    const g0 = await makeGroup(0, makeRows(0), space, { batch: 2048 });
    const g1 = await makeGroup(1, makeRows(1), space, { batch: 2048 });
    const defs = [colDef(1, "id", I32), colDef(2, "txt", TEXT)];
    const table: TableSnapshot = {
      tableId: 1,
      schemaVersion: 1,
      columns: defs,
      segments: [g0, g1],
      liveRowCount: rowCount * 2,
    };
    const budget = new TestBudget();
    const outputBudget = new TestBudget();
    // 24 KiB target: raw 2048 rows (16 KiB) would fit without dictionary, but 16 KiB + 17 KiB > 24 KiB.
    const targetBytes = 24 * 1024;
    const scan = new TableScan({
      table,
      columns: [1, 2],
      filter: null,
      emitLocator: false,
      pages: space,
      reads: chunkReads,
      budget,
      outputBudget,
      context: { arena: new OutputArena(UNCHARGED, 2048), input: [], params: { slots: [] } },
      targetBytes,
      transferOutputs: "dictionary",
    });

    const sentDictionaries = new Set<number>();
    const batchLengths: number[] = [];
    const seenIds: number[] = [];
    for (;;) {
      const item = await scan.next();
      if (item === null) break;
      const frameBytes = ownedFrameBytes(item.batch, sentDictionaries);
      // Every emitted owned batch with >1 row must fit within targetBytes including dictionary delta.
      if (item.batch.length > 1) expect(frameBytes).toBeLessThanOrEqual(targetBytes);
      batchLengths.push(item.batch.length);
      const idCol = defined(item.batch.columns[0]);
      for (let i = 0; i < item.batch.length; i++) seenIds.push(valueAt(idCol, i) as number);
      item.transfer?.release();
    }
    scan.abort();
    expect(sentDictionaries.size).toBe(2);
    // First batch of group 0 shrank below 2048 for the ~17 KiB dictionary; subsequent batch in the
    // same group (dictionarySent = true) emits full 2048 rows.
    expect(batchLengths[0]).toBeLessThan(2048);
    expect(batchLengths.some((len) => len === 2048)).toBe(true);
    expect(seenIds.length).toBe(rowCount * 2);
    expect(budget.held).toBe(0);
    expect(outputBudget.held).toBe(0);
  });

  it("serves subsequent cached dense batches synchronously and respects rowsNeeded and abort", async () => {
    const space = new MemoryExtentSpace();
    const rowCount = 6144;
    const g0 = await makeGroup(
      0,
      [
        { type: I32, values: Array.from({ length: rowCount }, (_, i) => i) },
        { type: F64, values: Array.from({ length: rowCount }, (_, i) => (i * 125) / 100) },
      ],
      space,
      { batch: 6144 },
    );
    const defs = [colDef(1, "id", I32), colDef(2, "val", F64)];
    const table: TableSnapshot = {
      tableId: 1,
      schemaVersion: 1,
      columns: defs,
      segments: [g0],
      liveRowCount: rowCount,
    };
    const budget = new TestBudget();
    let remaining = 4500;
    const scan = new TableScan({
      table,
      columns: [1, 2],
      filter: null,
      emitLocator: false,
      pages: space,
      reads: chunkReads,
      budget,
      context: { arena: new OutputArena(UNCHARGED, 2048), input: [], params: { slots: [] } },
      rowsNeeded: () => remaining,
      yieldIntervalMs: Infinity,
    });

    let syncBatches = 0;
    const out: number[] = [];
    for (;;) {
      const maybe = scan.next();
      if (!(maybe instanceof Promise)) syncBatches += 1;
      const item = await maybe;
      if (item === null) break;
      const idCol = defined(item.batch.columns[0]);
      for (let i = 0; i < item.batch.length; i++) out.push(valueAt(idCol, i) as number);
      remaining -= item.batch.length;
      item.transfer?.release();
    }
    scan.abort();
    expect(syncBatches).toBeGreaterThanOrEqual(2);
    expect(out.length).toBe(4500);
    expect(out[0]).toBe(0);
    expect(out[4499]).toBe(4499);
    expect(budget.held).toBe(0);
  });

  it("coalesces sparse pushed-predicate matches across windows and rewinds safely on tight budget", async () => {
    const space = new MemoryExtentSpace();
    const rowCount = 6144;
    // Matches at rows 10, 500, 2100, 3000, 4200, 5900 (2 per 2048-row window).
    const matchRows = new Set([10, 500, 2100, 3000, 4200, 5900]);
    const g0 = await makeGroup(
      0,
      [
        {
          type: I32,
          values: Array.from({ length: rowCount }, (_, i) => (matchRows.has(i) ? 777 : -1 - i)),
        },
        { type: I32, values: Array.from({ length: rowCount }, (_, i) => i) },
        {
          type: TEXT,
          values: Array.from({ length: rowCount }, (_, i) =>
            i % 7 === 0 ? null : encoder.encode(`row_${String(i)}_${"p".repeat(40)}`),
          ),
        },
      ],
      space,
      { batch: 1024 },
    );
    const defs = [colDef(1, "k", I32), colDef(2, "id", I32), colDef(3, "payload", TEXT)];
    const table: TableSnapshot = {
      tableId: 1,
      schemaVersion: 1,
      columns: defs,
      segments: [g0],
      liveRowCount: rowCount,
    };
    const filter = cmp("=", col(0, I32), lit(numbers(I32, [777])));

    // 1. Unconstrained budget: all 3 windows coalesce into a single gather batch.
    const budget = new TestBudget();
    const scan = new TableScan({
      table,
      columns: [1, 2, 3],
      filter,
      emitLocator: false,
      pages: space,
      reads: chunkReads,
      budget,
      context: { arena: new OutputArena(UNCHARGED, 2048), input: [], params: { slots: [] } },
      yieldIntervalMs: Infinity,
    });
    const ids: number[] = [];
    const payloads: Array<string | null> = [];
    for (;;) {
      const item = await scan.next();
      if (item === null) break;
      for (let i = 0; i < item.batch.length; i++) {
        ids.push(valueAt(defined(item.batch.columns[1]), i) as number);
        payloads.push(valueAt(defined(item.batch.columns[2]), i) as string | null);
      }
      item.transfer?.release();
    }
    scan.abort();
    expect(ids).toEqual([10, 500, 2100, 3000, 4200, 5900]);
    expect(payloads).toEqual(
      ids.map((id) => (id % 7 === 0 ? null : `row_${String(id)}_${"p".repeat(40)}`)),
    );
    expect(scan.stats.gatherBatches).toBe(1);
    expect(budget.held).toBe(0);

    // 2. Tight page budget that refuses loading >2 payload pages at once -> rewinds cleanly to single window.
    let failMultiPage = true;
    const baseReads = chunkReads;
    const tightReads: typeof chunkReads = {
      open(pages, chunk, options) {
        const opened = baseReads.open(pages, chunk, options);
        const wrap = (reader: Awaited<typeof opened>): Awaited<typeof opened> =>
          new Proxy(reader, {
            get(target, prop) {
              if (prop === "load") {
                return (list: readonly number[]) => {
                  if (failMultiPage && list.length > 2) {
                    failMultiPage = false;
                    throw new PageBudgetError(999_999);
                  }
                  return target.load(list);
                };
              }
              const value: unknown = Reflect.get(target, prop, target);
              return typeof value === "function" ? (value.bind(target) as unknown) : value;
            },
          });
        return opened instanceof Promise ? opened.then(wrap) : wrap(opened);
      },
    };
    const tightBudget = new TestBudget();
    const tightScan = new TableScan({
      table,
      columns: [1, 2, 3],
      filter,
      emitLocator: false,
      pages: space,
      reads: tightReads,
      budget: tightBudget,
      context: { arena: new OutputArena(UNCHARGED, 2048), input: [], params: { slots: [] } },
      yieldIntervalMs: Infinity,
    });
    const tightIds: number[] = [];
    for (;;) {
      const item = await tightScan.next();
      if (item === null) break;
      for (let i = 0; i < item.batch.length; i++) {
        tightIds.push(valueAt(defined(item.batch.columns[1]), i) as number);
      }
      item.transfer?.release();
    }
    tightScan.abort();
    expect(failMultiPage).toBe(false);
    expect(tightIds).toEqual([10, 500, 2100, 3000, 4200, 5900]);
    expect(tightScan.stats.gatherBatches).toBeGreaterThanOrEqual(2);
    expect(tightBudget.held).toBe(0);
  });

  it("preserves out-of-line large values with ChunkReader.hasLarge and skips coalescing on large columns", async () => {
    const space = new MemoryExtentSpace();
    const rowCount = 4096;
    const big = "L".repeat(LARGE_VALUE_BYTES + 128);
    // Distinct values on every row force plain varlen encoding so >256-byte rows go out-of-line.
    const g0 = await makeGroup(
      0,
      [
        {
          type: I32,
          values: Array.from({ length: rowCount }, (_, i) => (i === 5 || i === 3000 ? 1 : 0)),
        },
        {
          type: TEXT,
          values: Array.from({ length: rowCount }, (_, i) =>
            i === 5 || i === 3000
              ? encoder.encode(`${big}_${String(i)}`)
              : encoder.encode(`u_${String(i)}`),
          ),
        },
      ],
      space,
      { inlineBytes: 256, batch: 1024 },
    );
    const chunk0 = defined(g0.chunk(1));
    const chunk1 = defined(g0.chunk(2));
    const r0 = await ChunkReader.open(space, chunk0, { budget: UNCHARGED });
    const r1 = await ChunkReader.open(space, chunk1, { budget: UNCHARGED });
    expect(r0.hasLarge).toBe(false);
    expect(r1.hasLarge).toBe(true);
    r0.close();
    r1.close();

    const defs = [colDef(1, "flag", I32), colDef(2, "blob", TEXT)];
    const table: TableSnapshot = {
      tableId: 1,
      schemaVersion: 1,
      columns: defs,
      segments: [g0],
      liveRowCount: rowCount,
    };
    const budget = new TestBudget();
    const scan = new TableScan({
      table,
      columns: [1, 2],
      filter: cmp("=", col(0, I32), lit(numbers(I32, [1]))),
      emitLocator: false,
      pages: space,
      reads: chunkReads,
      budget,
      context: { arena: new OutputArena(UNCHARGED, 2048), input: [], params: { slots: [] } },
      yieldIntervalMs: Infinity,
    });
    const out: string[] = [];
    for (;;) {
      const item = await scan.next();
      if (item === null) break;
      for (let i = 0; i < item.batch.length; i++) {
        out.push(valueAt(defined(item.batch.columns[1]), i) as string);
      }
      item.transfer?.release();
    }
    scan.abort();
    expect(out).toEqual([`${big}_5`, `${big}_3000`]);
    expect(scan.stats.gatherBatches).toBe(2);
    expect(budget.held).toBe(0);
  });
});

describe("page parsePage safe-range validation and ChunkReader.loadTogether", () => {
  it("accepts safe-range scaledFloat pages and rejects corrupt out-of-range bases and deltas", async () => {
    const space = new MemoryExtentSpace();
    const values = Array.from({ length: 64 }, (_, i) => i + 100);
    const written = await writeGroup([{ type: F64, values }], { space, batch: 64 });
    const chunk = defined(written.group.columns[0]);
    const reader = await ChunkReader.open(space, chunk, { budget: UNCHARGED });
    const entry = reader.pageEntry(0);
    expect(entry.encoding & 0x7f).toBe(PageEncoding.scaledFloat);
    const lease = await space.read(
      [
        {
          extent: chunk.data.extent,
          offset: chunk.data.offset + entry.offset,
          length: entry.length,
          checksum: entry.checksum,
        },
      ],
      { budget: UNCHARGED },
    );
    const pageBytes = defined(lease.bytes[0]).slice();
    lease.release();
    reader.close();

    // 1. Safe base near MAX_SAFE_INTEGER where base + maxPossible (255) > MAX_SAFE_INTEGER,
    //    but base + maxDelta (63) <= MAX_SAFE_INTEGER -> must PASS exact fallback.
    const nearOk = pageBytes.slice();
    new DataView(nearOk.buffer, nearOk.byteOffset, nearOk.byteLength).setFloat64(
      16,
      Number.MAX_SAFE_INTEGER - 100,
      true,
    );
    expect(() => parsePage(nearOk, entry, ValueTag.f64, 0)).not.toThrow();

    // 2. Base near MAX_SAFE_INTEGER where base + maxDelta (63) > MAX_SAFE_INTEGER -> must REJECT.
    const nearBad = pageBytes.slice();
    new DataView(nearBad.buffer, nearBad.byteOffset, nearBad.byteLength).setFloat64(
      16,
      Number.MAX_SAFE_INTEGER - 10,
      true,
    );
    expect(() => parsePage(nearBad, entry, ValueTag.f64, 0)).toThrow(PageCorruptionError);

    // 3. Non-safe-integer bases (NaN, Infinity, fractional) -> must REJECT.
    for (const badBase of [
      Number.NaN,
      Number.POSITIVE_INFINITY,
      1.5,
      Number.MAX_SAFE_INTEGER + 2,
    ]) {
      const corrupt = pageBytes.slice();
      new DataView(corrupt.buffer, corrupt.byteOffset, corrupt.byteLength).setFloat64(
        16,
        badBase,
        true,
      );
      expect(() => parsePage(corrupt, entry, ValueTag.f64, 0)).toThrow(PageCorruptionError);
    }
  });

  it("rejects out-of-range dictionary code when aux < width maximum and accepts aux === 255", async () => {
    const space = new MemoryExtentSpace();
    const entries = Array.from({ length: 16 }, (_, i) => encoder.encode(`k${String(i)}`));
    const written = await writeGroup(
      [{ type: TEXT, values: Array.from({ length: 128 }, (_, i) => entries[i % 16] ?? null) }],
      { space, batch: 128 },
    );
    const chunk = defined(written.group.columns[0]);
    const reader = await ChunkReader.open(space, chunk, { budget: UNCHARGED });
    const entry = reader.pageEntry(0);
    expect(entry.encoding & 0x7f).toBe(PageEncoding.dictionary);
    const lease = await space.read(
      [
        {
          extent: chunk.data.extent,
          offset: chunk.data.offset + entry.offset,
          length: entry.length,
          checksum: entry.checksum,
        },
      ],
      { budget: UNCHARGED },
    );
    const pageBytes = defined(lease.bytes[0]).slice();
    lease.release();
    reader.close();

    // Mutate code[0] to 20 > aux (15) -> must fail.
    const bad = pageBytes.slice();
    bad[16] = 20;
    expect(() => parsePage(bad, entry, ValueTag.varlen, 0, 16)).toThrow(PageCorruptionError);

    // Set aux = 255 with dictionarySize = 256 -> width 1 fast path accepts all u8 codes.
    const full = pageBytes.slice();
    new DataView(full.buffer, full.byteOffset, full.byteLength).setUint32(8, 255, true);
    full[16] = 255;
    expect(() => parsePage(full, entry, ValueTag.varlen, 0, 256)).not.toThrow();
  });

  it("returns synchronously from ChunkReader.loadTogether when all pages are already loaded", async () => {
    const space = new MemoryExtentSpace();
    const written = await writeGroup(
      [
        { type: I32, values: Array.from({ length: 200 }, (_, i) => i) },
        { type: I32, values: Array.from({ length: 200 }, (_, i) => i * 2) },
      ],
      { space, batch: 200 },
    );
    const r0 = await ChunkReader.open(space, defined(written.group.columns[0]), {
      budget: UNCHARGED,
    });
    const r1 = await ChunkReader.open(space, defined(written.group.columns[1]), {
      budget: UNCHARGED,
    });
    await ChunkReader.loadTogether([
      { reader: r0, pages: [0] },
      { reader: r1, pages: [0] },
    ]);
    const second = ChunkReader.loadTogether([
      { reader: r0, pages: [0] },
      { reader: r1, pages: [0] },
    ]);
    expect(second instanceof Promise).toBe(false);
    r0.close();
    r1.close();
  });

  it("coalesces dictionary and data page reads across dictionary-encoded columns in ChunkReader.loadTogether", async () => {
    const space = new MemoryExtentSpace();
    const colCount = 8;
    const rowCount = 200;
    const encoder = new TextEncoder();
    const expectedText = Array.from({ length: colCount }, (_, c) =>
      Array.from({ length: rowCount }, (_, r) =>
        (r + c) % 5 === 0 ? null : `col${String(c)}_val${String((r * 7 + c) % 12)}`,
      ),
    );
    const cols = expectedText.map((values) => ({
      type: TEXT,
      values: values.map((v) => (v === null ? null : encoder.encode(v))),
    }));
    const written = await writeGroup(cols, { space, batch: rowCount });
    const readers: ChunkReader[] = [];
    for (let c = 0; c < colCount; c++) {
      readers.push(
        await ChunkReader.open(space, defined(written.group.columns[c]), { budget: UNCHARGED }),
      );
    }
    try {
      // Every column should be dictionary-encoded.
      for (const reader of readers) expect(reader.directory.dictionary).not.toBeNull();

      let readCalls = 0;
      let loadCalls = 0;
      const origRead = space.read.bind(space);
      const spySpace = vi.spyOn(space, "read").mockImplementation((refs, opts) => {
        readCalls += 1;
        return origRead(refs, opts);
      });
      // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with receiver
      const origLoad = ChunkReader.prototype.load;
      const spyLoad = vi.spyOn(ChunkReader.prototype, "load").mockImplementation(function (
        this: ChunkReader,
        pages,
      ) {
        loadCalls += 1;
        return origLoad.call(this, pages);
      });
      try {
        await ChunkReader.loadTogether(readers.map((reader) => ({ reader, pages: [0] })));
      } finally {
        spySpace.mockRestore();
        spyLoad.mockRestore();
      }

      // All 8 dictionaries and all 8 data pages must coalesce into one shared read with zero
      // per-column ChunkReader.load() fallbacks.
      expect(readCalls).toBe(1);
      expect(loadCalls).toBe(0);

      const targetMemory = { take: () => undefined, give: () => undefined };
      for (let c = 0; c < colCount; c++) {
        const reader = defined(readers[c]);
        expect(reader.isLoaded(0)).toBe(true);
        expect(reader.dictionary).not.toBeNull();
        const target = new ColumnTarget(TEXT, 16, targetMemory);
        const out = target.decode(reader, { from: 0, to: 10 });
        expect(out.form).toBe("dictionary");
        if (out.form === "dictionary" && out.dictionary.data.layout === "varlen") {
          const dict = out.dictionary.data;
          const decoded = Array.from({ length: 10 }, (_, r) => {
            const valid =
              out.validity === null || (((out.validity[r >>> 5] ?? 0) >>> (r & 31)) & 1) === 1;
            if (!valid) return null;
            const code = out.codes[r] ?? 0;
            const start = dict.offsets[code] ?? 0;
            const end = dict.offsets[code + 1] ?? start;
            return new TextDecoder().decode(dict.bytes.subarray(start, end));
          });
          expect(decoded).toEqual(defined(expectedText[c]).slice(0, 10));
        }
      }
    } finally {
      for (const reader of readers) reader.close();
    }
  });
  it("classifies each gathered batch once and reuses it for prefixes, filters, and row demand", async () => {
    // The gather path walks a batch's positions once to decide between a row range and a row
    // list, then derives every later prefix (byte-target split, residual survivors, row demand)
    // from that answer. The law is the scan's contract: the selected rows, in row-id order, with
    // their own values, whatever the batch boundaries are.
    const space = new MemoryExtentSpace();
    const rowCount = 8192;
    // Two contiguous runs, each under the dense threshold of its 1,024-row window; the second
    // ends on the group's last row.
    const inRun = (i: number): boolean => (i >= 3100 && i < 3400) || i >= rowCount - 200;
    const w = (i: number): number => (i * 31 + 7) % 1000;
    const payload = (i: number): string => `row_${String(i)}_${"q".repeat(40 + (i % 13))}`;
    const g0 = await makeGroup(
      0,
      [
        // k: 1 on one contiguous run (a row range), 2 on every fifth row elsewhere (a row list).
        {
          type: I32,
          values: Array.from({ length: rowCount }, (_, i) => (inRun(i) ? 1 : i % 5 === 0 ? 2 : 0)),
        },
        { type: I32, values: Array.from({ length: rowCount }, (_, i) => i) },
        { type: I32, values: Array.from({ length: rowCount }, (_, i) => (i * 7919) % 1000) },
        { type: I32, values: Array.from({ length: rowCount }, (_, i) => w(i)) },
        {
          type: TEXT,
          values: Array.from({ length: rowCount }, (_, i) =>
            i % 11 === 0 ? null : encoder.encode(payload(i)),
          ),
        },
      ],
      space,
      { batch: 1024 },
    );
    const defs = [
      colDef(1, "k", I32),
      colDef(2, "id", I32),
      colDef(3, "v", I32),
      colDef(4, "w", I32),
      colDef(5, "payload", TEXT),
    ];
    const table: TableSnapshot = {
      tableId: 1,
      schemaVersion: 1,
      columns: defs,
      segments: [g0],
      liveRowCount: rowCount,
    };
    const keyIs = (k: number): ScalarExpr => cmp("=", col(0, I32), lit(numbers(I32, [k])));
    // Column against column: not pushable, so it runs as the residual over gathered candidates.
    const and = (left: ScalarExpr, right: ScalarExpr): ScalarExpr => ({
      op: "and",
      args: [left, right],
      type: { kind: "bool" },
    });
    const residuals: ReadonlyArray<{
      name: string;
      expr: ScalarExpr | null;
      keep: (i: number) => boolean;
    }> = [
      { name: "none", expr: null, keep: () => true },
      // Keeps a scattered subset: the survivors are a row list whatever the candidates were.
      {
        name: "scattered",
        expr: cmp("<", col(2, I32), lit(numbers(I32, [400]))),
        keep: (i) => (i * 7919) % 1000 < 400,
      },
      // Column against column, true on every row: the survivors are the candidates.
      { name: "all", expr: cmp("<=", col(1, I32), col(1, I32)), keep: () => true },
      // Column against column, about half the candidates: the survivors of a row range are a
      // row list.
      {
        name: "column-pair",
        expr: cmp("<", col(2, I32), col(3, I32)),
        keep: (i) => (i * 7919) % 1000 < w(i),
      },
    ];
    let gathers = 0;
    let splits = 0;
    for (const key of [1, 2]) {
      for (const residual of residuals) {
        for (const targetBytes of [undefined, 2048, 64]) {
          for (const limit of [Infinity, 1, 37, 700]) {
            const label = `k=${String(key)} residual=${residual.name} target=${String(targetBytes)} limit=${String(limit)}`;
            const expected: number[] = [];
            for (let i = 0; i < rowCount && expected.length < limit; i++) {
              const k = inRun(i) ? 1 : i % 5 === 0 ? 2 : 0;
              if (k === key && residual.keep(i)) expected.push(i);
            }
            const budget = new TestBudget();
            let emitted = 0;
            const scan = new TableScan({
              table,
              columns: [1, 2, 3, 4, 5],
              filter: residual.expr === null ? keyIs(key) : and(keyIs(key), residual.expr),
              emitLocator: false,
              pages: space,
              reads: chunkReads,
              budget,
              ...(targetBytes === undefined ? {} : { targetBytes }),
              rowsNeeded: () => limit - emitted,
              context: {
                arena: new OutputArena(UNCHARGED, 2048),
                input: [],
                params: { slots: [] },
              },
              yieldIntervalMs: Infinity,
            });
            const ids: number[] = [];
            const payloads: Array<string | null> = [];
            let batches = 0;
            for (;;) {
              const item = await scan.next();
              if (item === null) break;
              batches += 1;
              const { batch } = item;
              const active =
                batch.selection === null
                  ? Array.from({ length: batch.length }, (_, k) => k)
                  : Array.from(batch.selection.rows.subarray(0, batch.selection.count));
              expect(active.length, label).toBeLessThanOrEqual(limit - emitted);
              for (const row of active) {
                expect(valueAt(defined(batch.columns[0]), row), label).toBe(key);
                ids.push(valueAt(defined(batch.columns[1]), row) as number);
                payloads.push(valueAt(defined(batch.columns[4]), row) as string | null);
              }
              emitted += active.length;
              item.transfer?.release();
            }
            scan.abort();
            expect(ids, label).toEqual(expected);
            expect(payloads, label).toEqual(
              expected.map((i) => (i % 11 === 0 ? null : payload(i))),
            );
            expect(budget.held, label).toBe(0);
            // A 2,048-byte target holds many of these ~70-byte rows: a prefix that kept naming
            // the whole batch would shrink to one row a batch.
            if (targetBytes === 2048 && residual.expr === null && limit === Infinity)
              expect(batches, label).toBeLessThan(expected.length / 6);
            gathers += scan.stats.gatherBatches;
            splits += scan.stats.splits;
          }
        }
      }
    }
    // The matrix reaches the gather path and its byte-target prefix splits.
    expect(gathers).toBeGreaterThan(100);
    expect(splits).toBeGreaterThan(100);
  });
});

describe("ColumnStore, ProjectOperator, and IndexAccess fast paths", () => {
  it("copies nullable fixed-width ranges across unaligned bit offsets and preserves all-valid null validity", () => {
    const ledger = new TestBudget();
    const store = new ColumnStore([I32, F64], ledger, { chunkRows: 256 });

    // Append 7 all-valid rows first so next dstAt = 7 (unaligned bit offset).
    const v0 = numbers(I32, [0, 1, 2, 3, 4, 5, 6]);
    const f0 = numbers(F64, [0.5, 1.5, 2.5, 3.5, 4.5, 5.5, 6.5]);
    expect(store.append([v0, f0], null, 0, 7)).toBe(7);
    expect(store.chunk(0, 0).validity).toBeNull();

    // Append 70 rows from a nullable vector whose selected slice [5..75) happens to be all-valid -> validity stays null.
    const allValidArr: Array<number | null> = Array.from({ length: 80 }, (_, i) =>
      i === 0 ? null : i,
    );
    const v1 = numbers(I32, allValidArr);
    const f1 = numbers(F64, allValidArr);
    expect(store.append([v1, f1], null, 5, 70)).toBe(70);
    expect(store.chunk(0, 0).validity).toBeNull();

    // Append 80 rows with nulls starting at dstAt = 77 (unaligned: 19 head bits + full 32-bit shifted word + tail).
    const nullableArr: Array<number | null> = Array.from({ length: 90 }, (_, i) =>
      i % 5 === 0 ? null : i * 10,
    );
    const v2 = numbers(I32, nullableArr);
    const f2 = numbers(F64, nullableArr);
    expect(store.append([v2, f2], null, 3, 80)).toBe(80);
    expect(store.chunk(0, 0).validity).not.toBeNull();

    const chunkI = store.chunk(0, 0);
    expect(chunkI.length).toBe(157);
    for (let i = 0; i < 7; i++) expect(valueAt(chunkI, i)).toBe(i);
    for (let i = 0; i < 70; i++) expect(valueAt(chunkI, 7 + i)).toBe(5 + i);
    for (let i = 0; i < 80; i++) {
      const expected = (3 + i) % 5 === 0 ? null : (3 + i) * 10;
      expect(valueAt(chunkI, 77 + i)).toBe(expected);
    }
    store.close();
    expect(ledger.held).toBe(0);
  });

  it("handles decimal writeFromSource (selected + unselected) and writeFromStore across tiers", () => {
    const ledger = new TestBudget();
    const src = new ColumnStore([N12, N_MIXED], ledger, { chunkRows: 64 });

    // Safe tier with selection vector + nulls.
    const dSafe = decimals(N12, [[100n, 2], null, [250n, 2], [-300n, 2], [450n, 2]], "safe", 2);
    const dMix = decimals(
      N_MIXED,
      [[10n, 1], [200n, 2], null, [3000n, 3], [40000n, 4]],
      "safe",
      null,
    );
    const selRows = new Uint16Array([0, 2, 3, 4]);
    expect(src.append([dSafe, dMix], selRows, 0, selRows.length)).toBe(4);
    const initDec = src.chunk(0, 0).data;
    expect(initDec.layout === "decimal" && initDec.coefficients.repr).toBe("safe");

    // Upgrade column 0 to int64 on a partial chunk (length 4 < 64) and column 1 to int128.
    const dI64 = decimals(
      N12,
      [
        [2n ** 58n, 2],
        [-(2n ** 57n), 2],
      ],
      "int64",
      2,
    );
    const dI128 = decimals(
      N_MIXED,
      [
        [2n ** 90n, 2],
        [-(2n ** 88n), 3],
      ],
      "int128",
      null,
    );
    expect(src.append([dI64, dI128], null, 0, 2)).toBe(2);
    const up0 = src.chunk(0, 0).data;
    const up1 = src.chunk(1, 0).data;
    expect(up0.layout === "decimal" && up0.coefficients.repr).toBe("int64");
    expect(up1.layout === "decimal" && up1.coefficients.repr).toBe("int128");

    // Gather via writeFromStore including -1 null row IDs on single-chunk store.
    const dst = new ColumnStore([N12, N_MIXED], ledger, { chunkRows: 64 });
    const ids = new Int32Array([5, 0, -1, 4, 2]);
    expect(dst.appendFrom(src, [0, 1], ids, 0, ids.length)).toBe(5);
    const c0 = dst.chunk(0, 0);
    const c1 = dst.chunk(1, 0);
    expect(valueAt(c0, 0)).toEqual([-(2n ** 57n), 2]);
    expect(valueAt(c0, 1)).toEqual([100n, 2]);
    expect(valueAt(c0, 2)).toBeNull();
    expect(valueAt(c0, 3)).toEqual([2n ** 58n, 2]);
    expect(valueAt(c0, 4)).toEqual([-300n, 2]);
    expect(valueAt(c1, 0)).toEqual([-(2n ** 88n), 3]);
    expect(valueAt(c1, 1)).toEqual([10n, 1]);
    expect(valueAt(c1, 2)).toBeNull();
    expect(valueAt(c1, 3)).toEqual([2n ** 90n, 2]);
    expect(valueAt(c1, 4)).toEqual([3000n, 3]);

    // Also test non-null single-chunk safe-tier decimal writeFromStore fast path.
    const safeSrc = new ColumnStore([N12], ledger, { chunkRows: 64 });
    const safeVec = decimals(
      N12,
      [
        [10n, 2],
        [20n, 2],
        [30n, 2],
      ],
      "safe",
      2,
    );
    expect(safeSrc.append([safeVec], null, 0, 3)).toBe(3);
    const safeDst = new ColumnStore([N12], ledger, { chunkRows: 64 });
    expect(safeDst.appendFrom(safeSrc, [0], new Int32Array([2, -1, 0]), 0, 3)).toBe(3);
    expect(valueAt(safeDst.chunk(0, 0), 0)).toEqual([30n, 2]);
    expect(valueAt(safeDst.chunk(0, 0), 1)).toBeNull();
    expect(valueAt(safeDst.chunk(0, 0), 2)).toEqual([10n, 2]);

    src.close();
    dst.close();
    safeSrc.close();
    safeDst.close();
    expect(ledger.held).toBe(0);
  });

  it("flattens dictionary varlen with NULLs and selection in ColumnStore", () => {
    const ledger = new TestBudget();
    const store = new ColumnStore([TEXT], ledger, { chunkRows: 64 });
    const dict = dictionary(texts(["alpha", "beta", "gamma"]), [0, null, 2, 1, null, 0]);
    const selRows = new Uint16Array([0, 1, 2, 4, 5]);
    expect(store.append([dict], selRows, 0, selRows.length)).toBe(5);
    const c = store.chunk(0, 0);
    expect(Array.from({ length: c.length }, (_, i) => valueAt(c, i))).toEqual([
      "alpha",
      null,
      "gamma",
      null,
      "alpha",
    ]);
    store.close();
    expect(ledger.held).toBe(0);
  });

  it("executes ProjectOperator pure-column projection without copying vectors or dropping transfers", () => {
    const seen: Array<{ batch: Batch; transfer: Transfer | undefined }> = [];
    const sink: Operator = {
      push(batch: Batch, transfer?: Transfer) {
        seen.push({ batch, transfer });
        return "ready";
      },
      ready: () => Promise.resolve(),
      finish: () => Promise.resolve(),
      abort: () => undefined,
    };
    const op = new ProjectOperator(
      [col(2, TEXT), col(0, I32), col(2, TEXT)],
      { arena: new OutputArena(UNCHARGED, 16), input: [I32, F64, TEXT], params: { slots: [] } },
      sink,
    );
    const c0 = numbers(I32, [10, 20, 30]);
    const c1 = numbers(F64, [1, 2, 3]);
    const c2 = texts(["a", "b", "c"]);
    const sel: Selection = { rows: new Uint16Array([0, 2]), count: 2 };
    let released = false;
    const transfer: Transfer = {
      detachableBuffers: new Set(),
      release: () => {
        released = true;
      },
    };
    expect(op.push({ length: 3, columns: [c0, c1, c2], selection: sel }, transfer)).toBe("ready");
    expect(seen).toHaveLength(1);
    expect(seen[0]?.batch.columns[0]).toBe(c2);
    expect(seen[0]?.batch.columns[1]).toBe(c0);
    expect(seen[0]?.batch.columns[2]).toBe(c2);
    expect(seen[0]?.batch.selection).toBe(sel);
    expect(seen[0]?.transfer).toBe(transfer);
    expect(released).toBe(false);
  });

  it("encodes bare literal and parameter index keys via the fast path identically to expression evaluation", async () => {
    const governor = new Governor(16 * 1024 * 1024);
    const grant = await governor.admit({
      label: "index-key-fast-path-test",
      minimumBytes: 1024 * 1024,
      spillable: false,
      signal: new AbortController().signal,
    });
    const keys = new KeyBatch(grant, Infinity);
    const arena = new OutputArena(grant, 1);
    const paramVec = numbers(I32, [42]);
    const nullParam = numbers(I32, [null]);
    const strParam = texts(["hello"]);
    const i64Param = bigints(I64, [9_000_000_000n]);
    const context = {
      arena,
      input: [],
      params: { slots: [paramVec, nullParam, strParam, i64Param] },
    };

    try {
      const litKey = defined(
        encodeIndexKey([lit(numbers(I32, [42])), lit(texts(["hello"]))], context, grant, keys),
      );
      const litBytes = Uint8Array.from(litKey);

      const paramExprs: ScalarExpr[] = [
        { op: "param", slot: 0, type: I32 },
        { op: "param", slot: 2, type: TEXT },
      ];
      const paramKey = defined(encodeIndexKey(paramExprs, context, grant, keys));
      expect(Uint8Array.from(paramKey)).toEqual(litBytes);

      // NULL literal or NULL param returns null key.
      expect(encodeIndexKey([lit(numbers(I32, [null]))], context, grant, keys)).toBeNull();
      expect(
        encodeIndexKey([{ op: "param", slot: 1, type: I32 }], context, grant, keys),
      ).toBeNull();

      // Non-bare expression still falls back cleanly.
      const addExpr: ScalarExpr = {
        op: "call",
        fn: "add",
        args: [lit(numbers(I32, [40])), lit(numbers(I32, [2]))],
        type: I32,
      };
      const exprKey = defined(
        encodeIndexKey([addExpr, lit(texts(["hello"]))], context, grant, keys),
      );
      expect(Uint8Array.from(exprKey)).toEqual(litBytes);

      // Int64 parameter encoding also works and releases all memory.
      const i64Key = encodeIndexKey([{ op: "param", slot: 3, type: I64 }], context, grant, keys);
      expect(i64Key).not.toBeNull();
    } finally {
      keys.close();
      arena.close();
      expect(grant.allocated).toBe(0);
      grant.close();
    }
  });
});

describe("grouped top-K thresholds, release, and key encoder sizing", () => {
  /** One ORDER BY value of the top-K matrix: NULL, a NUMERIC special, or an exact number. */
  type Key =
    | null
    | { readonly special: 1 | 2 | 3 }
    | { readonly special: 0; readonly coefficient: number; readonly scale: number };
  type KeyShape = "numeric" | "numeric-mixed" | "int32" | "float64";

  /** PostgreSQL's order of two non-NULL keys: −Infinity, finite values, +Infinity, NaN. */
  function compareKeys(a: Exclude<Key, null>, b: Exclude<Key, null>): number {
    const rank = (key: Exclude<Key, null>): number =>
      key.special === 3 ? 0 : key.special === 0 ? 1 : key.special === 2 ? 2 : 3;
    if (a.special !== 0 || b.special !== 0) return rank(a) - rank(b);
    // Exact at any pair of scales: scale both coefficients to the larger one.
    const scale = Math.max(a.scale, b.scale);
    const x = BigInt(a.coefficient) * 10n ** BigInt(scale - a.scale);
    const y = BigInt(b.coefficient) * 10n ** BigInt(scale - b.scale);
    return x < y ? -1 : x > y ? 1 : 0;
  }

  /** `whole` at `scale` digits, nudged by `ulps` of that scale: equal values at unequal scales. */
  function mixedScale(whole: number, scale: number, ulps: number): Key {
    return { special: 0, coefficient: whole * 10 ** scale + ulps, scale };
  }

  function keyVector(shape: KeyShape, keys: readonly Key[]): FlatVector {
    const validity = keys.some((key) => key === null)
      ? Uint32Array.from({ length: (keys.length + 31) >>> 5 }, (_, word) =>
          keys
            .slice(word * 32, word * 32 + 32)
            .reduce((bits, key, bit) => (key === null ? bits : (bits | (1 << bit)) >>> 0), 0),
        )
      : null;
    const finite = keys.map((key) => (key !== null && key.special === 0 ? key : null));
    if (shape === "int32")
      return {
        form: "flat",
        type: I32,
        length: keys.length,
        validity,
        // A NULL slot holds a value that would win either direction if it were read.
        data: { layout: "i32", values: Int32Array.from(finite, (key) => key?.coefficient ?? 0) },
      };
    if (shape === "float64")
      return {
        form: "flat",
        type: F64,
        length: keys.length,
        validity,
        data: {
          layout: "f64",
          values: Float64Array.from(keys, (key) =>
            key === null
              ? 0
              : key.special !== 0
                ? key.special === 1
                  ? Number.NaN
                  : key.special === 2
                    ? Infinity
                    : -Infinity
                : // −0 and 0 are one key.
                  key.coefficient === 0 && key.scale === 1
                  ? -0
                  : key.coefficient,
          ),
        },
      };
    // The shape a computed NUMERIC arrives in (ROUND(CAST(x AS NUMERIC), 4)): a scale per row and
    // a special flag per row, whether or not any row is special.
    return {
      form: "flat",
      type: N_MIXED,
      length: keys.length,
      validity,
      data: {
        layout: "decimal",
        scale: null,
        // "numeric" is one scale throughout (the q7 shape); "numeric-mixed" keeps each row's own.
        scales: Uint16Array.from(finite, (key) => (shape === "numeric" ? 4 : (key?.scale ?? 0))),
        coefficients: {
          repr: "safe",
          values: Float64Array.from(finite, (key) => key?.coefficient ?? 0),
        },
        specials: Uint8Array.from(keys, (key) => (key === null ? 0 : key.special)),
      },
    };
  }

  const TOP_K_SEEDS = seedsFor("grouped-topk-thresholds", [0x51ed, 0x7a11, 0x0c0de]);
  const RANKINGS = ["row_number", "rank", "dense_rank"] as const;
  const SHAPES = ["numeric", "numeric-mixed", "int32", "float64"] as const;

  it.each(TOP_K_SEEDS)(
    "keeps exactly the ranked rows whatever path a key takes to its threshold (seed %i)",
    (seed) => {
      // Law: ROW_NUMBER/RANK/DENSE_RANK <= k keeps, per partition, the rows whose rank over the
      // ORDER BY is at most k (PostgreSQL window semantics; NUMERIC orders by value, not by
      // scale, with NaN greatest). The matrix drives every key shape the threshold checks read
      // raw: a per-row-scale NUMERIC with a specials array, mixed scales and specials, int32 and
      // float64 with NULLs, in dense and selected batches that tighten a threshold mid-batch.
      const random = mulberry32(seed);
      const int = (below: number): number => Math.floor(random() * below);
      let checked = 0;
      let rejected = 0;
      for (const shape of SHAPES) {
        for (const ranking of RANKINGS) {
          for (const direction of ["asc", "desc"] as const) {
            for (const twoKeys of [false, true]) {
              // ROW_NUMBER over ties is any k of them: only a unique second key fixes the rows.
              if (ranking === "row_number" && !twoKeys) continue;
              const nulls = int(2) === 0 ? "first" : "last";
              const k = 1 + int(3);
              const label = `${shape} ${ranking} ${direction} nulls ${nulls} k=${String(k)} keys=${twoKeys ? "2" : "1"}`;
              const orderBy: SortColumn[] = [{ column: 1, direction, nulls, collation: null }];
              if (twoKeys)
                orderBy.push({ column: 2, direction: "asc", nulls: "last", collation: null });
              const budget = new TestBudget();
              const keyed = new GroupedTopK(
                [I32, keyVector(shape, []).type, I32],
                [0],
                orderBy,
                k,
                ranking,
                budget,
              );
              const rows: Array<{ part: number; key: Key; id: number }> = [];
              let nextId = 0;
              const batches = 2 + int(3);
              for (let b = 0; b < batches; b++) {
                const length = 1 + int(b === 0 ? 900 : 400);
                const parts: number[] = [];
                const keys: Key[] = [];
                const ids: number[] = [];
                // Half the batches carry no NULL: a dense key column with no validity is what
                // the per-batch prefilter reads, against thresholds earlier batches left.
                const nullable = int(2) === 0;
                for (let i = 0; i < length; i++) {
                  const roll = int(100);
                  const key: Key =
                    roll < 4 && nullable
                      ? null
                      : roll < 8 && (shape === "numeric-mixed" || shape === "float64")
                        ? { special: (1 + int(3)) as 1 | 2 | 3 }
                        : shape === "numeric-mixed"
                          ? mixedScale(int(13) - 6, 2 * int(3), int(3) === 0 ? int(3) - 1 : 0)
                          : // A narrow range: ties at every boundary.
                            { special: 0, coefficient: int(61) - 30, scale: int(2) };
                  parts.push(int(7));
                  keys.push(key);
                  ids.push(nextId++);
                }
                // Every other batch arrives selected: a third of its rows are inactive.
                const selected =
                  b % 2 === 1
                    ? Uint16Array.from(
                        Array.from({ length }, (_, i) => i).filter((i) => i % 3 !== 1),
                      )
                    : null;
                const active =
                  selected === null ? Array.from({ length }, (_, i) => i) : [...selected];
                for (const i of active)
                  rows.push({ part: parts[i] ?? 0, key: keys[i] ?? null, id: ids[i] ?? 0 });
                const columns: Vector[] = [
                  numbers(I32, parts),
                  keyVector(shape, keys),
                  numbers(I32, ids),
                ];
                expect(
                  keyed.add({
                    length,
                    columns,
                    selection:
                      selected === null ? null : { rows: selected, count: selected.length },
                  }),
                  label,
                ).toBe(true);
              }
              // The reference: sort each partition by the keys, rank, keep rank <= k.
              const expected = new Map<number, string[]>();
              const order = (a: (typeof rows)[number], b: (typeof rows)[number]): number => {
                if (a.key === null || b.key === null) {
                  if (a.key === b.key) return 0;
                  return (a.key === null) === (nulls === "first") ? -1 : 1;
                }
                // Only "numeric-mixed" gives a row's scale a meaning; elsewhere the coefficient
                // is the value (and float64's −0 is 0).
                const byKey =
                  shape === "numeric-mixed" || a.key.special !== 0 || b.key.special !== 0
                    ? compareKeys(a.key, b.key)
                    : a.key.coefficient - b.key.coefficient;
                return direction === "desc" ? -byKey : byKey;
              };
              for (let part = 0; part < 7; part++) {
                const members = rows
                  .filter((row) => row.part === part)
                  .sort((a, b) => order(a, b) || (twoKeys ? a.id - b.id : 0));
                const kept: string[] = [];
                let rank = 0;
                let dense = 0;
                members.forEach((row, at) => {
                  const previous = members[at - 1];
                  const peer =
                    previous !== undefined &&
                    order(previous, row) === 0 &&
                    (!twoKeys || previous.id === row.id);
                  if (!peer) {
                    rank = at + 1;
                    dense += 1;
                  }
                  const value =
                    ranking === "row_number" ? at + 1 : ranking === "rank" ? rank : dense;
                  if (value <= k) kept.push(`${String(row.id)}#${String(value)}`);
                });
                if (kept.length > 0) expected.set(part, kept.sort());
              }
              const plan = defined(keyed.planEmit());
              const actual = new Map<number, string[]>();
              const store = keyed.store;
              for (let p = 0; p < plan.groupOf.length; p++) {
                const part = valueAt(defined(keyed.partitionValue(plan.groupOf[p] ?? 0)), 0);
                const kept: string[] = [];
                for (let at = plan.starts[p] ?? 0; at < (plan.starts[p + 1] ?? 0); at++) {
                  const row = plan.ids[at] ?? 0;
                  const id = valueAt(
                    store.chunk(2, row >>> store.chunkShift),
                    row & store.chunkMask,
                  );
                  kept.push(`${String(id)}#${String(plan.ranks[at])}`);
                }
                if (kept.length > 0) actual.set(part as number, kept.sort());
              }
              expect(actual, label).toEqual(expected);
              checked += plan.totalOut;
              rejected += keyed.rejected;
              keyed.close();
              // `ranks` is lent to result batches: closing ends that borrow by detaching it.
              expect(plan.ranks.buffer.byteLength, label).toBe(0);
              expect(budget.held, label).toBe(0);
            }
          }
        }
      }
      // The matrix kept rows and turned most away: both sides of every threshold ran.
      expect(checked).toBeGreaterThan(300);
      expect(rejected).toBeGreaterThan(checked * 4);
    },
  );

  it("releases every grouped top-K buffer in one transfer, and a grown set on its own", () => {
    // Detaching is a structured-clone transfer: one for the whole operator on close, not one
    // per buffer set. A set that outgrows its arrays retires the old ones at once.
    const budget = new TestBudget();
    const scope = globalThis as { structuredClone: typeof structuredClone };
    const original = scope.structuredClone;
    const transfers: number[] = [];
    scope.structuredClone = (value: unknown, options?: StructuredSerializeOptions) => {
      transfers.push(options?.transfer?.length ?? 0);
      return original(value, options);
    };
    try {
      const orderBy: SortColumn[] = [
        { column: 1, direction: "desc", nulls: "first", collation: null },
      ];
      const topK = new GroupedTopK([I32, I32], [0], orderBy, 2, "rank", budget);
      const scratch = budget.held;
      const batch = (parts: number, from: number): Batch => ({
        length: 2000,
        columns: [
          numbers(
            I32,
            Array.from({ length: 2000 }, (_, i) => i % parts),
          ),
          numbers(
            I32,
            Array.from({ length: 2000 }, (_, i) => from + i),
          ),
        ],
        selection: null,
      });
      expect(topK.add(batch(40, 0))).toBe(true);
      expect(transfers).toEqual([]);
      const resident = budget.held;
      expect(resident).toBeGreaterThan(scratch);
      // 500 partitions outgrow the 64-slot group state; rising keys outgrow the key arrays.
      expect(topK.add(batch(500, 10_000))).toBe(true);
      expect(topK.add(batch(500, 20_000))).toBe(true);
      expect(transfers.length).toBeGreaterThan(0);
      expect(transfers.every((buffers) => buffers > 0)).toBe(true);
      const grown = transfers.length;
      const plan = defined(topK.planEmit());
      expect(plan.totalOut).toBe(1000);
      expect(transfers.length).toBe(grown);
      topK.close();
      // The int32 partition map owns no buffers: the operator's close is the only transfer.
      expect(transfers.length).toBe(grown + 1);
      expect(plan.ids.buffer.byteLength).toBe(0);
      expect(budget.held).toBe(0);
      topK.close();
      expect(transfers.length).toBe(grown + 1);
    } finally {
      scope.structuredClone = original;
    }
  });

  it("sizes direct key buffers to the largest call without changing the charge or the order", () => {
    const keys: SortColumn[] = [
      { column: 0, direction: "desc", nulls: "last", collation: null },
      { column: 1, direction: "asc", nulls: "first", collation: null },
    ];
    for (const capacity of [2048, 100]) {
      const budget = new TestBudget();
      const encoder = new DirectKeyEncoder([I32, F64], keys, budget, capacity);
      const charged = capacity * (PREFIX_WORDS * 4 + 4 * PREFIX_WORDS);
      expect(budget.held).toBe(charged);
      expect(encoder.prefixes.map((words) => words.length)).toEqual(Array(PREFIX_WORDS).fill(0));
      expect(encoder.tail).toHaveLength(PREFIX_WORDS);
      const random = mulberry32(capacity);
      let held = 0;
      for (const count of [5, 64, 65, 3, capacity, 7]) {
        const ints = Array.from({ length: count }, () =>
          random() < 0.1 ? null : Math.floor(random() * 9) - 4,
        );
        const floats = Array.from({ length: count }, () => {
          const roll = random();
          return roll < 0.1 ? null : roll < 0.2 ? Number.NaN : roll < 0.3 ? -0 : random() - 0.5;
        });
        // A selection in reverse: row k of the call is physical row `count - 1 - k`.
        const ids = Uint16Array.from({ length: count }, (_, k) => count - 1 - k);
        encoder.encode([numbers(I32, ints), numbers(F64, floats)], ids, 0, count);
        // Buffers only grow, by powers of two from 64, and never past the charged capacity.
        held = Math.max(held, Math.min(capacity, Math.max(64, 2 ** Math.ceil(Math.log2(count)))));
        expect(encoder.prefixes.map((words) => words.length)).toEqual(
          Array(PREFIX_WORDS).fill(held),
        );
        expect(encoder.tail.map((vector) => vector.length)).toEqual(
          Array(PREFIX_WORDS).fill(count),
        );
        expect(budget.held).toBe(charged);
        // The words order the rows as the keys do: int32 DESC NULLS LAST, float64 ASC NULLS
        // FIRST with NaN greatest and −0 equal to 0.
        const byWords = Array.from({ length: count }, (_, k) => k).sort((a, b) => {
          for (const words of encoder.prefixes) {
            const x = (words[a] ?? 0) >>> 0;
            const y = (words[b] ?? 0) >>> 0;
            if (x !== y) return x < y ? -1 : 1;
          }
          return a - b;
        });
        const float = (value: number | null): number =>
          value === null ? -Infinity : value !== value ? Infinity : value;
        const byKeys = Array.from({ length: count }, (_, k) => k).sort((a, b) => {
          const x = ints[count - 1 - a] ?? null;
          const y = ints[count - 1 - b] ?? null;
          if (x !== y) return x === null ? 1 : y === null ? -1 : y - x;
          const fx = floats[count - 1 - a] ?? null;
          const fy = floats[count - 1 - b] ?? null;
          if ((fx === null) !== (fy === null)) return fx === null ? -1 : 1;
          return float(fx) - float(fy) || a - b;
        });
        expect(byWords).toEqual(byKeys);
      }
      encoder.close(budget);
      expect(budget.held).toBe(0);
    }
  });
});
