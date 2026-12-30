/**
 * Memory-admission and one-interval laws for sparse Top-N late-materialization coalescing.
 *
 * Law: coalescing sparse Top-N survivors across consecutive intervals is purely an I/O
 * optimization. Any query or scan that completes without coalescing must also complete with it,
 * with identical rows, zero leaked memory, zero duplicate page references in any read, and no
 * repeated multi-interval non-key fetches once a group enters one-interval mode.
 */
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createReach, TOPN_COALESCE_MEMORY_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { ColumnDef } from "../access/catalog.js";
import type { GroupSegment, PageSummary, TableSnapshot } from "../access/snapshot.js";
import type { SpaceReader } from "../access/space.js";
import { OutputArena } from "../exec/kernels/vectors.js";
import { I32, TEXT, UNCHARGED, valueAt } from "../exec/kernels/test-support.js";
import {
  chunkReads,
  directChunkReads,
  type ChunkReads,
  type ColumnChunkRef,
} from "../exec/scan.js";
import { stepRefused, TableScan } from "../exec/table-scan.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryExtentSpace } from "../page/memory-extents.js";
import { writeGroup } from "../page/test-support.js";
import { blobAddress, ReadDeniedError } from "../storage/extents.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { PageCache } from "../storage/page-cache.js";
import { SimDisk, SimLocks } from "../storage/sim-disk.js";
import { at } from "../storage/space-test-support.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import type { PhysicalType } from "../types.js";

const MiB = 1 << 20;
const reach = createReach("next-topn-coalesce-memory", TOPN_COALESCE_MEMORY_REACH);

beforeAll(() => {
  vi.spyOn(performance, "now").mockReturnValue(1);
});
afterAll(() => {
  vi.restoreAllMocks();
  reach.assertReached();
});

function rndText(rnd: () => number, length: number): string {
  let out = "";
  while (out.length < length) out += Math.floor(rnd() * 2 ** 31).toString(36);
  return out.slice(0, length);
}

const SCAN_DEFS: ColumnDef[] = (
  [
    [1, "id", I32],
    [2, "k", TEXT],
    [3, "pad", TEXT],
  ] as ReadonlyArray<readonly [number, string, PhysicalType]>
).map(([id, name, type]) => ({
  id,
  name,
  type,
  declared: { name: "x" } as never,
  nullable: false,
  defaultSql: null,
  generatedSql: null,
  identitySequence: null,
  missing: null,
}));

const encoder = new TextEncoder();
const NO_PAGES = (): readonly PageSummary[] => [];

async function buildTextGroup(
  rows: ReadonlyArray<{ readonly id: number; readonly k: string; readonly pad: string }>,
  space: MemoryExtentSpace,
): Promise<GroupSegment> {
  const written = await writeGroup(
    [
      { type: I32, values: rows.map((r) => r.id) },
      { type: TEXT, values: rows.map((r) => encoder.encode(r.k)) },
      { type: TEXT, values: rows.map((r) => encoder.encode(r.pad)) },
    ],
    { space, batch: 700 },
  );
  const chunks: ColumnChunkRef[] = written.group.columns.map((chunk) => chunk);
  return {
    kind: "group",
    index: 0,
    rowCount: rows.length,
    liveRowCount: rows.length,
    staged: false,
    group: {} as GroupSegment["group"],
    root: () => ({}) as Awaited<ReturnType<GroupSegment["root"]>>,
    chunk: (columnId) => chunks[columnId - 1] ?? null,
    deletions: () => null,
    statistics: () => null,
    pages: NO_PAGES,
  };
}

describe("Top-N sparse coalescing memory and one-interval laws", () => {
  it.each(seedsFor("next-topn-coalesce-memory", [0x7101, 0x7102]))(
    "wide-prefix text keys at 1-6 parallel reads complete without 53200 refusals (seed %i)",
    async (seed) => {
      const rnd = mulberry32(seed);
      const keyLen = 260 + Math.floor(rnd() * 80);
      const padLen = 80 + Math.floor(rnd() * 60);
      const prefix = "/archive/2024/region/".repeat(8); // 168 chars: wider than page min/max stats
      const rowCount = 24_000;
      const limit = 1 + Math.floor(rnd() * 3);
      const rows = Array.from({ length: rowCount }, (_, id) => ({
        id,
        k:
          prefix +
          (id % 6000 === 2500 ? `0${String(9 - Math.floor(id / 6000))}` : "z") +
          rndText(rnd, Math.max(8, keyLen - prefix.length)),
        pad: rndText(rnd, padLen),
      }));
      const disk = new SimDisk();
      const locks = new SimLocks();
      const open = (capMiB: number) =>
        MinnowDatabase.open({
          memoryLimitBytes: capMiB * MiB,
          backend: createIndexedDbBackend({
            name: `topn-mem-${String(seed)}`,
            locks,
            database: () => Promise.resolve(simIndexedDb(disk)),
          }),
        });
      const load = await open(512);
      await load.execute("CREATE TABLE w (id INT PRIMARY KEY, k TEXT NOT NULL, pad TEXT NOT NULL)");
      for (let at = 0; at < rowCount; at += 4000) await load.insert("w", rows.slice(at, at + 4000));
      await load.compact();
      await load.close();

      const expected = [...rows]
        .sort((a, b) => (a.k < b.k ? -1 : a.k > b.k ? 1 : a.id - b.id))
        .slice(0, limit)
        .map((r) => r.id);
      const sql = `SELECT id, k, pad FROM w ORDER BY k, id LIMIT ${String(limit)}`;

      for (const parallel of [1, 2, 4, 6]) {
        for (const cap of [22, 24, 28, 32, 48]) {
          reach.beginHistory();
          reach.reach("wide-text-key-unpruned");
          if (parallel <= 2) reach.reach("parallel-1-to-2");
          else reach.reach("parallel-3-to-6");
          const db = await open(cap);
          try {
            const results = await Promise.all(
              Array.from({ length: parallel }, async () =>
                (await db.query(sql)).rows().map((r) => Number(r.id)),
              ),
            );
            for (const ids of results) {
              expect(
                ids,
                `seed=${String(seed)} cap=${String(cap)} parallel=${String(parallel)}`,
              ).toEqual(expected);
            }
          } finally {
            await db.close();
          }
        }
      }
    },
    180_000,
  );

  it.each(seedsFor("next-topn-filtered-memory", [0x7301, 0x7302, 0x7303]))(
    "a filtered wide list is answered at every cap that has room for it (seed %i)",
    async (seed) => {
      const rnd = mulberry32(seed);
      const padLen = 1200 * (1 + (seed % 2));
      const source = Array.from({ length: 8000 }, (_, id) => ({
        id,
        x: Math.floor(rnd() * 1e6),
        g: id % 10,
        pad: rndText(rnd, padLen),
      }));
      const backend = new MemoryBackend();
      const open = (capMiB: number) =>
        MinnowDatabase.open({ memoryLimitBytes: capMiB * MiB, backend });
      const load = await open(512);
      await load.execute(
        "CREATE TABLE w (id INT PRIMARY KEY, x INT NOT NULL, g INT NOT NULL, pad TEXT NOT NULL)",
      );
      for (let at = 0; at < source.length; at += 4000)
        await load.insert("w", source.slice(at, at + 4000));
      await load.compact();
      await load.close();

      let denied = 0;
      const original = Reflect.get(PageCache.prototype, "read");
      const read = vi.spyOn(PageCache.prototype, "read").mockImplementation(function (
        this: PageCache,
        ...args
      ) {
        const refused = (error: unknown): never => {
          if (error instanceof ReadDeniedError) denied++;
          throw error;
        };
        try {
          const pages = original.apply(this, args);
          return pages instanceof Promise ? pages.catch(refused) : pages;
        } catch (error) {
          return refused(error);
        }
      });
      try {
        // A new database for each: only a first query reads the pages.
        for (const cap of [24, 32, 40, 48, 56, 64, 80, 96, 128])
          for (const below of [3, 5, 7]) {
            reach.beginHistory();
            denied = 0;
            const expected = source
              .filter((row) => row.g < below)
              .sort((a, b) => a.x - b.x || a.id - b.id)
              .slice(0, 50)
              .map((row) => row.id);
            const db = await open(cap);
            try {
              const result = await db.query(
                `SELECT * FROM w WHERE g < ${String(below)} ORDER BY x, id LIMIT 50`,
              );
              expect(result.rows().map((row) => row.id)).toEqual(expected);
              if (denied > 0) reach.reach("refused read taken again in parts");
            } finally {
              await db.close();
            }
          }
      } finally {
        read.mockRestore();
      }
    },
    180_000,
  );

  it.each(seedsFor("next-topn-coalesce-scan", [0x7201, 0x7202]))(
    "releases empty key pages and honors one-interval mode across tight budgets (seed %i)",
    async (seed) => {
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: 180, max: 360 }),
          fc.constantFrom("one-per-block", "sparse-multi-batch"),
          fc.boolean(),
          fc.constantFrom(64, 256),
          fc.integer({ min: 1, max: 10000 }),
          async (keyLen, pattern, transactional, intervalRows, inner) => {
            reach.beginHistory();
            const rnd = mulberry32(inner);
            const prefix = "/p/2024/key-segment/".repeat(8);
            const count = 8000;
            const isHit = (id: number): boolean =>
              pattern === "one-per-block" ? id === 10 || id === 4010 : id % 97 === 10;
            const rows = Array.from({ length: count }, (_, id) => ({
              id,
              k:
                prefix +
                (isHit(id) ? "0" : "z") +
                rndText(rnd, Math.max(8, keyLen - prefix.length)),
              pad: rndText(rnd, 900),
            }));
            const space = new MemoryExtentSpace();
            const segment = await buildTextGroup(rows, space);
            const table: TableSnapshot = {
              tableId: 42,
              schemaVersion: 1,
              columns: SCAN_DEFS,
              liveRowCount: count,
              segments: [segment],
            };
            const expectedIds = rows.filter((r) => isHit(r.id)).map((r) => r.id);

            const runWithBudget = async (budgetBytes: number) => {
              const stored = space.view({ cache: false });
              let duplicateRefs = 0;
              let held = 0;
              let peakHeld = 0;
              let budgetRefusals = 0;
              let failedLoadTogether = 0;
              const pages: SpaceReader = {
                transactionalReads: transactional,
                peek: () => null,
                read(refs, options) {
                  if (new Set(refs.map(blobAddress)).size !== refs.length) duplicateRefs++;
                  return stored.read(refs, options);
                },
              };
              const baseReads: ChunkReads = transactional ? directChunkReads : chunkReads;
              const reads: ChunkReads = {
                ...baseReads,
                ...(baseReads.loadTogether === undefined
                  ? {}
                  : {
                      loadTogether(loads) {
                        const res = baseReads.loadTogether?.(loads);
                        if (res instanceof Promise) {
                          return res.catch((err: unknown) => {
                            failedLoadTogether++;
                            throw err;
                          });
                        }
                        return res;
                      },
                    }),
              };
              const scan = new TableScan({
                table,
                columns: SCAN_DEFS.map((d) => d.id),
                filter: null,
                pages,
                reads,
                intervalRows,
                yieldIntervalMs: Infinity,
                emitLocator: false,
                budget: {
                  allocate(bytes) {
                    if (held + bytes > budgetBytes) {
                      budgetRefusals++;
                      return false;
                    }
                    held += bytes;
                    if (held > peakHeld) peakHeld = held;
                    return true;
                  },
                  free(bytes) {
                    held -= bytes;
                  },
                },
                admitAhead: () => ({
                  allocate: () => true,
                  free: () => undefined,
                  close: () => undefined,
                }),
                context: {
                  arena: new OutputArena(UNCHARGED, 2048),
                  params: { slots: [] },
                  input: [],
                },
                topN: {
                  column: 1,
                  gate: {
                    ready: true,
                    direction: "asc",
                    nulls: "last",
                    mayMatchStats: () => true,
                    filter(vector, ids, n, out) {
                      let kept = 0;
                      for (let i = 0; i < n; i++) {
                        const row = ids === null ? i : (ids[i] ?? 0);
                        const v = valueAt(vector, row);
                        if (typeof v === "string" && v[prefix.length] === "0") out[kept++] = row;
                      }
                      return kept;
                    },
                  },
                },
              });
              const outIds: number[] = [];
              try {
                for (;;) {
                  const item = await scan.next();
                  if (item === null) break;
                  const { batch } = item;
                  const idCol = batch.columns[0];
                  if (idCol === undefined) throw new Error("missing id column");
                  const sel = batch.selection;
                  const n = sel === null ? batch.length : sel.count;
                  for (let k = 0; k < n; k++) {
                    const r = sel === null ? k : (sel.rows[k] ?? 0);
                    outIds.push(Number(valueAt(idCol, r)));
                  }
                }
              } finally {
                scan.close();
              }
              return {
                outIds,
                held,
                peakHeld,
                duplicateRefs,
                budgetRefusals,
                failedLoadTogether,
                topNFallbacks: scan.stats.topNFallbacks,
              };
            };

            // Tight budget: fits one interval cleanly, NOT all ~80 key pages (~2.5 MiB) or all
            // 32 sparse survivors' pad pages (~1 MiB).
            const budgetBytes = (intervalRows === 64 ? 420 : 680) * 1024;
            const tight = await runWithBudget(budgetBytes);
            expect(tight.held).toBe(0);
            expect(tight.duplicateRefs).toBe(0);
            expect(tight.outIds).toEqual(expectedIds);
            reach.reach("wide-text-key-unpruned");
            if (pattern === "one-per-block") {
              // Scanning 8,000 rows (~2.5 MiB of key pages) within a 420 KiB budget proves empty
              // key pages were released during the coalescing loop and before non-key loads.
              reach.reach("empty-key-pages-released");
            }
            if (pattern === "sparse-multi-batch" && tight.topNFallbacks >= 2) {
              // Once the first coalesced batch enters one-interval mode, later coalesced batches
              // in the same group must not issue repeated failing multi-interval non-key fetches.
              reach.reach("one-interval-entered");
              reach.reach("one-interval-reused");
              if (!transactional) {
                expect(tight.failedLoadTogether).toBeLessThanOrEqual(1);
              } else {
                // At most 1 multi-interval refusal on the first batch before oneInterval turns on.
                expect(tight.budgetRefusals).toBeLessThanOrEqual(2);
              }
            }
          },
        ),
        { seed, numRuns: 10 },
      );
    },
    180_000,
  );
});

/** Reads each interval on its own: only the scan's own way of emitting rows joins intervals. */
class AloneScan extends TableScan {
  protected override *emitReserved(...args: Parameters<TableScan["emitReserved"]>) {
    return yield* super.emitReserved(...args);
  }
}

/** One stored group of `count` rows: an id, a text key that starts with "0" for hits, wide texts. */
async function wideGroup(
  count: number,
  widths: readonly number[],
  hit: (id: number) => boolean,
  rnd: () => number,
) {
  const defs = [I32, TEXT, ...widths.map(() => TEXT)].map((type, c) => ({
    ...at(SCAN_DEFS, 0),
    id: c + 1,
    name: `c${String(c)}`,
    type,
  }));
  const ids = Array.from({ length: count }, (_, id) => id);
  const texts = widths.map((width) => ids.map(() => encoder.encode(rndText(rnd, width))));
  const space = new MemoryExtentSpace();
  const { group } = await writeGroup(
    [
      { type: I32, values: ids },
      { type: TEXT, values: ids.map((id) => encoder.encode((hit(id) ? "0" : "z") + "k")) },
      ...texts.map((values) => ({ type: TEXT, values })),
    ],
    { space, batch: 700 },
  );
  const segment: GroupSegment = {
    kind: "group",
    index: 0,
    rowCount: count,
    liveRowCount: count,
    staged: false,
    group: {} as GroupSegment["group"],
    root: () => ({}) as Awaited<ReturnType<GroupSegment["root"]>>,
    chunk: (columnId) => group.columns[columnId - 1] ?? null,
    deletions: () => null,
    statistics: () => null,
    pages: NO_PAGES,
  };
  return { defs, space, segment, count };
}

/** The ids that `Scan` gives within `budgetBytes`, or null where it is refused memory. */
async function idsWithin(
  Scan: typeof TableScan,
  { defs, space, segment, count }: Awaited<ReturnType<typeof wideGroup>>,
  budgetBytes: number,
  intervalRows: number,
  transactional: boolean,
) {
  const stored = space.view({ cache: false });
  let held = 0,
    refusals = 0,
    most = 0;
  const scan = new Scan({
    table: {
      tableId: 42,
      schemaVersion: 1,
      columns: defs,
      liveRowCount: count,
      segments: [segment],
    },
    columns: defs.map(({ id }) => id),
    filter: null,
    pages: {
      transactionalReads: transactional,
      peek: () => null,
      read: (refs, options) => stored.read(refs, options),
    },
    reads: transactional ? directChunkReads : chunkReads,
    intervalRows,
    yieldIntervalMs: Infinity,
    emitLocator: false,
    budget: {
      allocate(bytes) {
        if (held + bytes > budgetBytes) {
          refusals++;
          return false;
        }
        held += bytes;
        return true;
      },
      free(bytes) {
        held -= bytes;
      },
    },
    context: { arena: new OutputArena(UNCHARGED, 2048), params: { slots: [] }, input: [] },
    topN: {
      column: 1,
      gate: {
        ready: true,
        direction: "asc",
        nulls: "last",
        mayMatchStats: () => true,
        filter(vector, ids, n, out) {
          let kept = 0;
          for (let i = 0; i < n; i++) {
            const row = ids === null ? i : (ids[i] ?? 0);
            if (String(valueAt(vector, row)).startsWith("0")) out[kept++] = row;
          }
          return kept;
        },
      },
    },
  });
  const ids: number[] = [];
  try {
    for (let item = await scan.next(); item !== null; item = await scan.next()) {
      const { columns, length, selection } = item.batch;
      const rows = selection === null ? length : selection.count;
      for (let k = 0; k < rows; k++)
        ids.push(
          Number(valueAt(at(columns, 0), selection === null ? k : (selection.rows[k] ?? 0))),
        );
      most = Math.max(most, rows);
    }
    return { ids, refusals, most };
  } catch (error) {
    if (!stepRefused(error)) throw error;
    return null;
  } finally {
    scan.close();
    expect(held).toBe(0);
  }
}

describe("a Top-N scan that joins intervals", () => {
  it.each(seedsFor("next-topn-joined-intervals", [0x7401, 0x7402, 0x7403]))(
    "is answered in the memory that is enough without joining (seed %i)",
    { timeout: 180_000 },
    async (seed) => {
      const tables = fc.record({
        widths: fc.array(fc.constantFrom(20, 300, 1000, 2500), { minLength: 1, maxLength: 10 }),
        every: fc.constantFrom(7, 40, 97, 500),
        intervalRows: fc.constantFrom(4, 32, 256),
        transactional: fc.boolean(),
        inner: fc.integer({ min: 1, max: 10_000 }),
      });
      await fc.assert(
        fc.asyncProperty(tables, async ({ widths, every, intervalRows, transactional, inner }) => {
          reach.beginHistory();
          const hit = (id: number): boolean => id % every === 3;
          const table = await wideGroup(1500, widths, hit, mulberry32(inner));
          const expected = Array.from({ length: 1500 }, (_, id) => id).filter(hit);
          const within = (Scan: typeof TableScan, bytes: number) =>
            idsWithin(Scan, table, bytes, intervalRows, transactional);
          // The least memory of the scan alone, to 4 KiB.
          let low = 0,
            high = 4096;
          while (high - low > 1)
            if ((await within(AloneScan, ((low + high) >> 1) * 4096)) === null)
              low = (low + high) >> 1;
            else high = (low + high) >> 1;
          for (const more of [0, 1, 2, 4, 8, 16, 32, 64, 128]) {
            const bytes = (high + more) * 4096;
            const alone = await within(AloneScan, bytes);
            if (alone === null) continue;
            expect(alone.ids).toEqual(expected);
            if (more === 0) reach.reach("least memory of the scan alone");
            const joined = await within(TableScan, bytes);
            expect(joined, `${String(bytes)} bytes`).not.toBeNull();
            expect(joined?.ids).toEqual(expected);
            if ((joined?.most ?? 0) > alone.most) reach.reach("intervals joined");
            if ((joined?.refusals ?? 0) > alone.refusals)
              reach.reach("refused beside joined intervals");
          }
        }),
        { seed, numRuns: 12 },
      );
    },
  );
});
