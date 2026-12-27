/**
 * Source sizing (read-bounds.ts) over stored pages: what it reads, and that what it does not read
 * leaves the bound sound.
 *
 * Laws:
 * - `ReadBound.bytes`: "funds the complete read step". The oracle is a real one: open every
 *   column's reader over a counting budget, load each scan window's pages and out-of-line values,
 *   and compare the peak. No sizing arithmetic is repeated here.
 * - `ReadBound.valueBytes` of a `singleValueBound` source: at least the longest value written,
 *   whether exact or `coarseValue`.
 * - Reading ahead is optional (read-ahead.ts): with it refused, the bound is the same.
 * - Work, not time: sizing inflates nothing except to measure single values, reads no data page of
 *   a plain chunk, reads no blob twice, and groups the rest into about one read per MiB.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, SIZING_READS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { encodeGroupRoot } from "../format/manifest-codec.js";
import { PageEncoding, type ColumnChunk, type PageEntry } from "../format/manifest.js";
import { Governor, type MemoryGovernor } from "../memory/governor.js";
import type { BlobRef, ExtentReader } from "../storage/extents.js";
import type { PhysicalType } from "../types.js";
import { UNLIMITED } from "./memory-extents.js";
import { boundSource, type ReadBound, type ReadSource } from "./read-bounds.js";
import { ChunkReader } from "./reader.js";
import { defined, openChunk, writeGroup, type TestValue } from "./test-support.js";

const TEXT: PhysicalType = { kind: "text" };
const INT: PhysicalType = { kind: "int64" };
const encoder = new TextEncoder();
const gzip = (entry: PageEntry): boolean => (entry.encoding & PageEncoding.gzip) !== 0;
const kind = (entry: PageEntry): number => entry.encoding & ~PageEncoding.gzip;

/** Pseudo-random text: not compressible to half its size, and unique per row. */
function noise(seed: number, length: number): string {
  let out = "";
  for (let h = seed + 1; out.length < length;) {
    h = (Math.imul(h ^ (h >>> 15), 2654435761) + out.length) | 0;
    out += String.fromCharCode(33 + ((h >>> 8) % 90), 33 + ((h >>> 16) % 90));
  }
  return out.slice(0, length);
}

const SHAPES = ["int", "words", "text", "prose", "phrases", "mixed", "large", "nulls"] as const;
type Shape = (typeof SHAPES)[number];

function textOf(shape: Shape, row: number, rows: number, width: number): string | null {
  switch (shape) {
    case "int":
      return null;
    case "words":
      return `word ${String(row % 7)} ${"w".repeat(width >> 2)}`;
    case "text":
      return noise(row, width);
    case "prose":
      return `${String(row)} lorem ipsum dolor `.repeat(Math.ceil(width / 24)).slice(0, width);
    // A dictionary page larger than any data page. (The writer stores dictionaries plain.)
    case "phrases":
      return `${String(row % 60)} lorem ipsum dolor `.repeat(40);
    // A dictionary that ends when long unique values arrive: the later pages are plain.
    case "mixed":
      return row < rows / 2 ? `w${String(row % 5)}` : noise(row, 2 * width + (row >> 3));
    case "large":
      return row % 97 === 3 ? noise(row, 70_000 + width) : noise(row, 40);
    case "nulls":
      return row < rows - rows / 8 ? null : noise(row, width);
  }
}

it.each(seedsFor("next-sizing-reads", [0x51e1, 0x51e2]))(
  "sizes a stored source soundly from as few reads as it needs, seed %i",
  async (seed) => {
    const reach = createReach("sizing reads", SIZING_READS_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.constantFrom(...SHAPES), { minLength: 1, maxLength: 5 }),
        fc.integer({ min: 300, max: 5000 }),
        fc.integer({ min: 40, max: 900 }),
        fc.boolean(),
        fc.boolean(),
        fc.boolean(),
        async (shapes, rows, width, compressed, prefix, oneRow) => {
          reach.beginHistory();
          const texts = shapes.map((shape) =>
            Array.from({ length: rows }, (_, row) => {
              const text = textOf(shape, row, rows, width);
              return text === null ? null : encoder.encode(text);
            }),
          );
          const { space, group } = await writeGroup(
            shapes.map((shape, c) => ({
              type: shape === "int" ? INT : TEXT,
              values:
                shape === "int"
                  ? Array.from({ length: rows }, (_, row): TestValue => BigInt(row * 7919))
                  : defined(texts[c]),
            })),
            { gzip: compressed },
          );
          const writer = space.beginWrite("root");
          const root = defined(
            (
              await writer.write([
                encodeGroupRoot({
                  rowCount: rows,
                  rowIds: { kind: "dense" },
                  columns: group.columns,
                }),
              ])
            ).blobs[0],
          );
          const stored = space.view({ cache: false });
          const readers = await Promise.all(
            group.columns.map((chunk) => openChunk(stored, chunk, UNLIMITED)),
          );
          const pages = readers.map((reader) => reader.directory.pages);

          const size = async (
            source: Pick<ReadSource, "columns" | "types"> & Partial<ReadSource>,
            ahead = true,
          ) => {
            const governor = new Governor(256 << 20);
            const reads: BlobRef[][] = [];
            const counted: ExtentReader = {
              peek: () => null,
              read: (refs, options) => {
                reads.push([...refs]);
                return stored.read(refs, options);
              },
            };
            // Refusing every optional grant is a governor under pressure, nothing more.
            const asked: MemoryGovernor = ahead
              ? governor
              : new Proxy(governor, {
                  get(target, name) {
                    if (name === "tryAdmit") return () => null;
                    const value: unknown = Reflect.get(target, name, target);
                    return typeof value === "function" ? (value.bind(target) as unknown) : value;
                  },
                });
            const bound: ReadBound = await boundSource(
              {
                pages: counted,
                table: () => ({
                  liveRowCount: rows,
                  columns: group.columns.map(({ columnId }) => ({ id: columnId })),
                  segments: [
                    { kind: "group", rowCount: rows, liveRowCount: rows, group: { root } },
                  ],
                }),
              },
              { id: 1, tableId: 1, windowBytes: 0, stagingBytes: 0, rows: null, ...source },
              asked,
              new AbortController().signal,
              65536,
            );
            expect(governor.usedBytes).toBe(0);
            return { bound, reads };
          };

          // The whole row: one scan window at a time.
          const wanted = prefix ? Math.max(1, rows >> 1) : null;
          if (prefix) reach.reach("row prefix");
          if (oneRow) reach.reach("one-row recipe");
          const whole = {
            columns: group.columns.map(({ columnId }) => columnId),
            types: group.columns.map(({ type }) => type),
            rows: wanted,
            ...(oneRow ? { batchRows: 1 as const } : {}),
          };
          const { bound, reads } = await size(whole);
          expect((await size(whole, false)).bound).toEqual(bound);

          const limit = wanted ?? rows;
          let peak = 0;
          let held = 0;
          const budget = {
            allocate: (bytes: number) => {
              held += bytes;
              peak = Math.max(peak, held);
              return true;
            },
            free: (bytes: number) => {
              held -= bytes;
            },
          };
          const scan = await Promise.all(
            group.columns.map((chunk) => openChunk(stored, chunk, budget)),
          );
          for (let from = 0; from < limit; from += 2048) {
            const to = Math.min(limit, from + 2048);
            await ChunkReader.loadTogether(
              scan.map((reader) => {
                const [first, end] = reader.pagesInRange(from, to);
                return {
                  reader,
                  pages: Array.from({ length: end - first }, (_, k) => first + k),
                };
              }),
            );
            for (const reader of scan)
              if (reader.hasLarge && !oneRow) await reader.loadValues(from, to);
            for (const reader of scan) reader.release();
          }
          for (const reader of scan) reader.close();
          expect(held).toBe(0);
          expect(peak).toBeLessThanOrEqual(bound.bytes);
          // And no looser for what it did not read: a page that crosses a window has its
          // out-of-line values counted in the window that reads them.
          if (!oneRow && readers.some((reader) => reader.hasLarge)) {
            const windows = new Float64Array(Math.ceil(limit / 2048));
            for (const [c, entries] of pages.entries())
              for (const { firstRow, rowCount, largeRegion } of entries) {
                if (largeRegion === undefined) continue;
                const end = Math.min(limit, firstRow + rowCount);
                if (Math.floor(firstRow / 2048) < Math.floor((end - 1) / 2048))
                  reach.reach("out-of-line values of a page across windows");
                for (let row = firstRow; row < end; row++) {
                  const length = texts[c]?.[row]?.length ?? 0;
                  const w = Math.floor(row / 2048);
                  if (length >= 70_000) windows[w] = (windows[w] ?? 0) + length;
                }
              }
            expect(bound.progress).toBeLessThanOrEqual(Math.max(65_536, 4 * Math.max(...windows)));
          }

          // What it read: the root, the directories, and only pages whose directory entry does
          // not bound them.
          const dataPage = new Map<number, PageEntry>();
          group.columns.forEach((chunk, c) => {
            for (const page of defined(pages[c]))
              dataPage.set(chunk.data.extent.offset + chunk.data.offset + page.offset, page);
          });
          const blobs = reads.flat();
          const addresses = blobs.map((ref) => ref.extent.offset + ref.offset);
          expect(new Set(addresses).size, "no blob is read twice").toBe(addresses.length);
          for (const address of addresses) {
            const page = dataPage.get(address);
            if (page === undefined) continue;
            expect(gzip(page) || page.largeRegion !== undefined).toBe(true);
          }
          const bytes = blobs.reduce((sum, ref) => sum + ref.length, 0);
          expect(reads.length).toBeLessThanOrEqual(3 + 2 * Math.ceil(bytes / (1 << 20)));
          if (reads.length < blobs.length) reach.reach("grouped reads");
          if (dataPage.size > 0 && addresses.every((address) => !dataPage.has(address)))
            reach.reach("plain chunk sized without a page read");

          for (const [c, reader] of readers.entries()) {
            const entries = defined(pages[c]);
            const { dictionary } = reader.directory;
            if (entries.some(gzip)) reach.reach("gzip page");
            if (reader.hasLarge) reach.reach("out-of-line values");
            if (entries.some((page) => page.nullCount === page.rowCount)) reach.reach("null page");
            const chunk: ColumnChunk = defined(group.columns[c]);
            if (chunk.type.kind !== "text") continue;
            // One value of one column.
            const lengths = defined(texts[c]).map((value) => value?.length ?? 0);
            const longest = Math.max(...lengths);
            const column = {
              columns: [chunk.columnId],
              types: [chunk.type],
              singleValueBound: true,
              batchRows: 1 as const,
            };
            const exact = await size(column);
            const coarse = await size({ ...column, coarseValue: true });
            expect(exact.bound.valueBytes).toBeGreaterThanOrEqual(longest);
            expect(coarse.bound.valueBytes).toBeGreaterThanOrEqual(longest);
            expect((await size(column, false)).bound).toEqual(exact.bound);
            if (dictionary !== null && entries.some((page) => kind(page) === PageEncoding.plain)) {
              reach.reach("dictionary chunk with later plain pages");
              const plain = entries.filter((page) => kind(page) === PageEncoding.plain);
              const at = lengths.indexOf(longest);
              if (
                plain.some((page) => at >= page.firstRow && at < page.firstRow + page.rowCount) &&
                !reader.hasLarge
              )
                reach.reach("longest value on a plain page of a dictionary chunk");
            }
            if (!entries.some((page) => gzip(page) || page.largeRegion !== undefined))
              // The root and the directory.
              expect(coarse.reads.flat()).toHaveLength(2);
          }
          for (const reader of readers) reader.close();
        },
      ),
      {
        seed,
        numRuns: 20,
        examples: [
          [["mixed", "int"], 4000, 700, false, false, false],
          [["mixed"], 4611, 891, false, false, false],
          [["prose", "phrases", "words"], 5000, 800, true, false, false],
          [["large", "nulls"], 5000, 100, false, false, false],
        ],
      },
    );
    reach.assertReached();
  },
  120_000,
);
