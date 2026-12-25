/**
 * A text column's encoding follows its data, not the metadata grant's prepaid surplus at flush
 * time; and a chunk that does turn plain partway (a refusal under real memory pressure) keeps
 * the dictionary sort, grouping probe and its exact results.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, WRITER_DICTIONARY_FLIP_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { PageEncoding } from "../format/manifest.js";
import { Governor, type Grant } from "../memory/governor.js";
import { ChunkReader } from "../page/reader.js";
import { GroupWriter } from "../page/writer.js";
import { MetadataBudget } from "../write/budget.js";
import { ColumnarSortOperator } from "../exec/sort-columnar.js";
import { GroupPartitionProbe } from "../exec/agg/partition-probe.js";
import { PercentileOperator } from "../exec/agg/percentile.js";
import { AggregateOperator } from "../exec/agg/aggregate.js";
import { HybridAggregateOperator } from "../exec/agg/hybrid.js";
import { ExternalAggregateOperator } from "../exec/agg/external.js";
import { StorageCore } from "./storage-core.js";
import { probeDictionaryGroups } from "../exec/agg/dictionary-probe.js";
import { directChunkReads } from "../exec/scan.js";
import { oracleRows } from "./differential-adapter.js";

const reach = createReach("writer dictionary flip", WRITER_DICTIONARY_FLIP_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

const DDL = "(id integer PRIMARY KEY, d text, v integer)";
// New values keep arriving, so the group dictionary grows through the whole chunk.
const rowsOf = (n: number, seed: number) =>
  Array.from({ length: n }, (_, id) => ({
    id,
    d:
      (id + seed) % 23 === 0
        ? null
        : "k" + String(Math.floor(id / 24) % 500).padStart(4, "0") + "é",
    v: (id * 7919 + seed) % 1009,
  }));

/** A metadata-grant growth during an active append: whether it grew, and `held` before it. */
type GrowthObserver = (grant: Grant, bytes: number, grew: boolean, heldBefore: number) => void;

/** Refusals while a group writer appends after its first `after` memtable chunks. */
function inject(mode: "surplus" | "governor", after: number, observe?: GrowthObserver) {
  let appends = 0,
    active = false,
    metadata: Grant | null = null;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its receiver below.
  const append = GroupWriter.prototype.append;
  const appendSpy = vi.spyOn(GroupWriter.prototype, "append").mockImplementation(async function (
    this: GroupWriter,
    ...args
  ) {
    active = appends++ >= after;
    try {
      return await append.apply(this, args);
    } finally {
      active = false;
    }
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its receiver below.
  const tryAllocate = MetadataBudget.prototype.tryAllocate;
  // The writer's optional (dictionary/summary) charges pass a mandatory reserve; others don't.
  // Its prepaid surplus is short: an optional charge succeeds only through real growth, with
  // the reserve kept whole.
  const surplusSpy = vi.spyOn(MetadataBudget.prototype, "tryAllocate").mockImplementation(function (
    this: MetadataBudget,
    bytes: number,
    ...rest: [reserve?: number, grow?: boolean]
  ) {
    metadata = this.grant;
    if (!active || rest.length === 0 || bytes <= 0) return tryAllocate.call(this, bytes, ...rest);
    if (rest[1] !== true) return false;
    const short = Math.max(rest[0] ?? 0, this.grant.held - this.grant.allocated - bytes + 1);
    return tryAllocate.call(this, bytes, short, true);
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its receiver below.
  const grow = Governor.prototype.grow;
  const growSpy = vi.spyOn(Governor.prototype, "grow").mockImplementation(function (
    this: Governor,
    grant,
    bytes,
  ) {
    if (mode === "governor" && active && grant === metadata) return false;
    const heldBefore = grant.held;
    const grew = grow.call(this, grant, bytes);
    if (active && grant === metadata) observe?.(grant, bytes, grew, heldBefore);
    return grew;
  });
  return () => {
    appendSpy.mockRestore();
    surplusSpy.mockRestore();
    growSpy.mockRestore();
  };
}

/** Each stored group's `d` chunk: dictionary size and every page's encoding. */
async function encodings(core: StorageCore, name: string) {
  const pin = core.harness.path.pin();
  const grant = await core.harness.governor.admit({
    label: "flip encodings",
    minimumBytes: 8 << 20,
    spillable: true,
  });
  try {
    const table = pin.catalog.tableByName(name);
    const column = table?.columns.find((c) => c.name === "d");
    if (!table || !column) throw new Error("Missing fixture table");
    const out: Array<{ dictionarySize: number | null; pages: number[] }> = [];
    for (const segment of pin.table(table.id, { budget: grant }).segments) {
      expect(segment.kind).toBe("group");
      if (segment.kind !== "group") continue;
      await segment.root();
      const chunk = segment.chunk(column.id);
      if (!chunk) throw new Error("Missing d chunk");
      const reader = await ChunkReader.open(pin.pages, chunk, { budget: grant });
      try {
        out.push({
          dictionarySize: chunk.statistics.dictionarySize,
          pages: reader.directory.pages.map((p) => p.encoding & ~PageEncoding.gzip),
        });
      } finally {
        reader.close();
      }
    }
    return out;
  } finally {
    pin.release();
    grant.close();
  }
}

/** Integers as text: PG and the engine choose different JS types for bigint aggregates. */
const text = (row: unknown) =>
  Object.fromEntries(
    Object.entries(row as Record<string, unknown>).map(([k, v]) => [
      k,
      typeof v === "number" || typeof v === "bigint" ? String(v) : v,
    ]),
  );

async function query(core: StorageCore, sql: string) {
  const result = await core.execute(sql);
  if (!("batches" in result)) throw new Error("Expected query rows");
  return oracleRows(result);
}

async function load(core: StorageCore, name: string, rows: ReturnType<typeof rowsOf>) {
  await core.execute(`CREATE TABLE ${name}${DDL}`);
  await core.writeBatch("insertBatch", name, rows);
  await core.harness.path.recycleLog();
  await core.harness.path.quiesce();
}

for (const seed of seedsFor("next-writer-dictionary-flip", [0x5d1c, 0x5d1d]))
  it(`same rows keep the same encoding when only the prepaid surplus is short (${String(seed)})`, async () => {
    reach.beginHistory();
    const core = await new StorageCore(16384).open();
    const rows = rowsOf(12000, seed);
    try {
      await load(core, "a", rows);
      const restore = inject("surplus", 1);
      try {
        await load(core, "b", rows);
      } finally {
        restore();
      }
      reach.reach("surplus refused, governor free");
      const a = await encodings(core, "a"),
        b = await encodings(core, "b");
      expect(a.length).toBeGreaterThan(0);
      for (const chunk of a) {
        expect(chunk.dictionarySize).toBeGreaterThan(0);
        expect(chunk.pages.every((p) => p === PageEncoding.dictionary)).toBe(true);
      }
      expect(b, "a refused optional surplus must not change the stored encoding").toEqual(a);
      reach.reach("same encoding across writes");
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 120000);

for (const seed of seedsFor("next-writer-dictionary-flip-mixed", [0x6e2a, 0x6e2b]))
  it(`a mid-chunk plain stretch keeps the dictionary sort and grouping routes (${String(seed)})`, async () => {
    reach.beginHistory();
    const core = await new StorageCore(16384).open();
    const rows = rowsOf(12000, seed);
    const sorts = new Set<ColumnarSortOperator>();
    // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its receiver below.
    const push = ColumnarSortOperator.prototype.push;
    const sortSpy = vi.spyOn(ColumnarSortOperator.prototype, "push").mockImplementation(function (
      this: ColumnarSortOperator,
      ...args
    ) {
      sorts.add(this);
      return push.apply(this, args);
    });
    const percentileSpy = vi.spyOn(PercentileOperator.prototype, "push");
    // The executing aggregate route: the certified hash operator, not a hybrid/external one.
    const hashSpy = vi.spyOn(AggregateOperator.prototype, "push");
    const hybridSpy = vi.spyOn(HybridAggregateOperator.prototype, "push");
    const externalSpy = vi.spyOn(ExternalAggregateOperator.prototype, "push");
    let certificates = 0,
      certified = 0;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its receiver below.
    const seal = GroupPartitionProbe.prototype.seal;
    const sealSpy = vi.spyOn(GroupPartitionProbe.prototype, "seal").mockImplementation(function (
      this: GroupPartitionProbe,
    ) {
      const bounds = seal.call(this);
      if (bounds !== null) {
        certificates++;
        certified = bounds.groups;
      }
      return bounds;
    });
    try {
      const restore = inject("governor", 3);
      try {
        await load(core, "t", rows);
      } finally {
        restore();
      }
      reach.reach("governor refused mid-chunk");
      const stored = await encodings(core, "t");
      expect(
        stored.some(
          (c) =>
            c.pages.includes(PageEncoding.dictionary) &&
            c.pages.some((p) => p !== PageEncoding.dictionary),
        ),
        "fixture must hold a dictionary stretch followed by plain pages",
      ).toBe(true);
      reach.reach("mixed chunk");
      await pg.exec(`DROP TABLE IF EXISTS t; CREATE TABLE t${DDL}`);
      for (let start = 0; start < rows.length; start += 500) {
        const part = rows.slice(start, start + 500);
        await pg.query(
          "INSERT INTO t VALUES " +
            part
              .map((_, i) => `($${String(3 * i + 1)},$${String(3 * i + 2)},$${String(3 * i + 3)})`)
              .join(","),
          part.flatMap((r) => [r.id, r.d, r.v]),
        );
      }

      const sorted = "SELECT id, d FROM t ORDER BY v, id";
      expect(await query(core, sorted)).toEqual((await pg.query(sorted)).rows);
      expect(sorts.size).toBe(1);
      for (const sort of sorts) {
        expect
          .soft(
            sort.profile.columnarRows,
            "the plain stretch must not send the whole sort to the general sorter",
          )
          .toBe(rows.length);
      }
      reach.reach("columnar sort over mixed chunk");

      const grouped =
        "SELECT d, count(*) AS n, sum(v) AS s FROM t GROUP BY d ORDER BY d NULLS LAST";
      certificates = 0;
      for (const spy of [hashSpy, hybridSpy, externalSpy]) spy.mockClear();
      const actual = await query(core, grouped);
      expect.soft(hashSpy, "GROUP BY executes on the certified hash route").toHaveBeenCalled();
      expect.soft(hybridSpy).not.toHaveBeenCalled();
      expect.soft(externalSpy).not.toHaveBeenCalled();
      expect
        .soft(certificates, "the grouping probe must certify the mixed chunk")
        .toBeGreaterThan(0);
      reach.reach("grouping certificate over mixed chunk");
      const expected = (await pg.query(grouped)).rows;
      expect(actual.map(text)).toEqual(expected.map(text));
      // The certificate is an exact key domain (agg/partition-probe.ts): it bounds every group,
      // the plain stretch's values included.
      expect(certified, "the certificate covers every group").toBeGreaterThanOrEqual(
        expected.length,
      );

      const percentile =
        "SELECT d, percentile_disc(0.5) WITHIN GROUP (ORDER BY v) AS c, percentile_disc(0.25) WITHIN GROUP (ORDER BY v DESC) AS q FROM t GROUP BY d ORDER BY d NULLS LAST";
      certificates = 0;
      certified = 0;
      for (const spy of [percentileSpy, hybridSpy, externalSpy]) spy.mockClear();
      const ranked = await query(core, percentile);
      expect.soft(hybridSpy).not.toHaveBeenCalled();
      expect.soft(externalSpy).not.toHaveBeenCalled();
      expect
        .soft(certificates, "the percentile probe must certify the mixed chunk")
        .toBeGreaterThan(0);
      expect
        .soft(percentileSpy, "grouped percentiles keep their hash-selection route")
        .toHaveBeenCalled();
      const ranks = (await pg.query(percentile)).rows;
      expect(ranked.map(text)).toEqual(ranks.map(text));
      expect(certified, "the percentile certificate covers every group").toBeGreaterThanOrEqual(
        ranks.length,
      );
      reach.reach("percentile certificate over mixed chunk");
      reach.reach("PG exact");
    } finally {
      for (const spy of [percentileSpy, hashSpy, hybridSpy, externalSpy]) spy.mockRestore();
      sortSpy.mockRestore();
      sealSpy.mockRestore();
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 120000);

for (const seed of seedsFor("next-writer-dictionary-growth-yield", [0x7b31, 0x7b32]))
  it(`dictionary growth yields to a request that arrives after it and is given back (${String(seed)})`, async () => {
    reach.beginHistory();
    const core = await new StorageCore(16384).open();
    const governor = core.harness.governor;
    const rows = rowsOf(12000, seed);
    let metadata: Grant | null = null,
      baseline = 0,
      wanted = 0,
      queuedGrowths = 0,
      queuedRefusals = 0,
      served: "while the group writes" | "before flush end" | "after flush end" | null = null,
      flushed = false,
      competitor: Promise<Grant> | null = null;
    const observe: GrowthObserver = (grant, bytes, grew, heldBefore) => {
      if (competitor !== null && served === null) {
        if (grew) queuedGrowths++;
        else queuedRefusals++;
        return;
      }
      if (!grew || competitor !== null) return;
      // The first dictionary growth: a request arrives at once, asking for exactly the
      // credit that was free before it, so only this growth stands between them.
      metadata = grant;
      baseline = heldBefore;
      wanted = governor.capBytes - governor.reserveBytes - governor.usedBytes + bytes;
      competitor = governor.admit({
        label: "arrives after growth",
        minimumBytes: wanted,
        spillable: false,
      });
      void competitor.then(
        () => {
          served = flushed
            ? "after flush end"
            : writing === 0
              ? "while the group writes"
              : "before flush end";
        },
        () => undefined,
      );
    };
    let writing = 0;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its receiver below.
    const finish = GroupWriter.prototype.finish;
    const finishSpy = vi.spyOn(GroupWriter.prototype, "finish").mockImplementation(function (
      this: GroupWriter,
    ) {
      return finish.call(this).finally(() => {
        writing++;
      });
    });
    try {
      await core.execute(`CREATE TABLE t${DDL}`);
      const restore = inject("surplus", 1, observe);
      try {
        await core.writeBatch("insertBatch", "t", rows);
        await core.harness.path.recycleLog();
        await core.harness.path.quiesce();
      } finally {
        flushed = true;
        restore();
      }
      expect(competitor, "the fixture grows a dictionary from free credit").not.toBeNull();
      reach.reach("request arrives after growth");
      // Never refused: it is admitted with its whole minimum (no 53200, no wait past the flush).
      const grant = await (competitor as unknown as Promise<Grant>);
      expect(grant.held).toBeGreaterThanOrEqual(wanted);
      // The grown credit backs entries of pages already written, so it is freed when this
      // group's dictionary page is written: the request waits at most for that, not the flush.
      expect(served).not.toBeNull();
      expect(served).not.toBe("after flush end");
      // While it waited, no dictionary grew: growth refuses whenever anyone is queued.
      expect(queuedGrowths, "no dictionary growth while a request waits").toBe(0);
      if (queuedRefusals > 0) reach.reach("growth refused while queued");
      reach.reach("queued request admitted");
      grant.close();
      // The flush has finished: the grown credit went back, nothing of it stays held.
      const held = (metadata as unknown as Grant).held;
      expect(held, "dictionary growth is given back when the chunk finishes").toBeLessThanOrEqual(
        baseline,
      );
      reach.reach("grown credit given back");
      // Yielding may leave a plain stretch; the stored rows are exact either way.
      const read = await query(core, "SELECT count(*) AS n, count(d) AS d, sum(v) AS s FROM t");
      expect(read.map(text)).toEqual([
        text({
          n: rows.length,
          d: rows.filter((r) => r.d !== null).length,
          s: rows.reduce((n, r) => n + r.v, 0),
        }),
      ]);
    } finally {
      finishSpy.mockRestore();
      await core.close();
    }
    expect(governor.usedBytes).toBe(0);
  }, 120000);

// Out-of-line values make their own pages plain (page/writer.ts), so a chunk of short values
// followed by large ones is mixed with no memory pressure at all. A probe read bound sized for
// one row must not refuse the whole statement.
for (const cap of [12 << 20, 24 << 20, 40 << 20])
  it(`a mixed chunk of large plain values keeps GROUP BY answering (${String(cap >> 20)} MiB)`, async () => {
    reach.beginHistory();
    const core = await new StorageCore(16384, undefined, undefined).open();
    const prepare = core.executor.prepare.bind(core.executor);
    core.executor.prepare = (plan) => {
      const prepared = prepare(plan);
      return {
        ...prepared,
        execute: (request) => prepared.execute({ ...request, governor: new Governor(cap) }),
      };
    };
    try {
      await core.execute(`CREATE TABLE t${DDL}`);
      const rows = [
        ...Array.from({ length: 4096 }, (_, id) => ({ id, d: "a", v: id })),
        ...Array.from({ length: 64 }, (_, i) => ({ id: 4096 + i, d: "x".repeat(70000), v: i })),
        ...Array.from({ length: 1984 }, (_, i) => ({ id: 4160 + i, d: "a", v: i })),
      ];
      await core.writeBatch("insertBatch", "t", rows);
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      const stored = await encodings(core, "t");
      expect(
        stored.some(
          (c) =>
            c.pages.includes(PageEncoding.dictionary) &&
            c.pages.some((p) => p !== PageEncoding.dictionary),
        ),
        "large values leave a mixed chunk",
      ).toBe(true);
      reach.reach("large plain values");
      const result = await query(core, "SELECT count(*) AS n FROM t GROUP BY d ORDER BY n");
      expect(result.map(text)).toEqual([{ n: "64" }, { n: "6080" }]);
      reach.reach("PG exact");
      // A read budget too small for one window of out-of-line values: no certificate, no throw.
      const table = core.harness.path.catalog.tableByName("t");
      const column = table?.columns.find((c) => c.name === "d");
      if (!table || !column) throw new Error("Missing fixture table");
      const view = core.harness.path.pin();
      try {
        const probe = () =>
          probeDictionaryGroups(
            view,
            { tableId: table.id, keys: [column.id], types: [column.type], payloads: [] },
            directChunkReads,
            core.harness.governor,
            { bytes: 1 << 20, io: 1 << 20, progress: 1 << 20, windowBytes: 1 << 20 },
            new AbortController().signal,
          );
        // The probe's reads may grow while memory is free (`dictionary-probe.ts`), so the window is
        // refused only when that growth is.
        const grow = vi.spyOn(core.harness.governor, "grow").mockReturnValue(false);
        const bounds = await probe();
        expect(grow, "the window asked for more than its bound").toHaveBeenCalled();
        grow.mockRestore();
        expect(bounds, "a refused optional window keeps the fallback").toBeNull();
        expect((await probe())?.groups, "with memory free it answers").toBe(2);
        // One-row windows (a read bound sized for one row) still read each page once: a page
        // stays loaded while the next window is on it (review of #145, P2).
        const fresh = new Map<number, number>();
        // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its receiver below.
        const load = ChunkReader.prototype.load;
        const loadSpy = vi.spyOn(ChunkReader.prototype, "load").mockImplementation(function (
          this: ChunkReader,
          pages: readonly number[],
        ) {
          for (const page of pages)
            if (!this.isLoaded(page)) fresh.set(page, (fresh.get(page) ?? 0) + 1);
          return load.call(this, pages);
        });
        try {
          const rowBound = await probeDictionaryGroups(
            view,
            { tableId: table.id, keys: [column.id], types: [column.type], payloads: [] },
            directChunkReads,
            core.harness.governor,
            { batchRows: 1, bytes: 1 << 20, io: 1 << 20, progress: 1 << 20, windowBytes: 1 << 20 },
            new AbortController().signal,
          );
          expect(rowBound?.groups).toBe(2);
          expect(fresh.size).toBeGreaterThan(0);
          expect(Math.max(...fresh.values()), "each page is read once").toBe(1);
          reach.reach("one-row windows read each page once");
        } finally {
          loadSpy.mockRestore();
        }
      } finally {
        view.release();
      }
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 120000);

it("a one-row read bound still probes recent rows a batch at a time", async () => {
  // Law (`TableScanOptions.singleRows`): only out-of-line values are read one row at a time.
  // The rows below were flushed after the snapshot, so each step opens their column again: a
  // step per row took five seconds for 6,000 rows beside a full page cache.
  reach.beginHistory();
  const core = await new StorageCore(16384).open();
  try {
    await core.execute(`CREATE TABLE t${DDL}`);
    const rows = Array.from({ length: 6000 }, (_, id) => ({ id, d: `d${String(id % 7)}`, v: id }));
    await core.writeBatch("insertBatch", "t", rows);
    const table = core.harness.path.catalog.tableByName("t");
    const column = table?.columns.find((c) => c.name === "d");
    if (!table || !column) throw new Error("Missing fixture table");
    const view = core.harness.path.pin();
    const open = vi.spyOn(ChunkReader, "open");
    try {
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      open.mockClear();
      const bounds = await probeDictionaryGroups(
        view,
        { tableId: table.id, keys: [column.id], types: [column.type], payloads: [] },
        directChunkReads,
        core.harness.governor,
        { batchRows: 1, bytes: 4 << 20, io: 1 << 20, progress: 1 << 20, windowBytes: 1 << 20 },
        new AbortController().signal,
      );
      expect(bounds?.groups).toBe(7);
      expect(open.mock.calls.length, "the rows were read from their stored group").toBeGreaterThan(
        0,
      );
      // Three batches of rows, each measured and then read.
      expect(open.mock.calls.length).toBeLessThanOrEqual(3 * 3);
      reach.reach("recent rows probed in batches");
    } finally {
      open.mockRestore();
      view.release();
    }
  } finally {
    await core.close();
  }
  expect(core.harness.governor.usedBytes).toBe(0);
}, 120000);

it("the probe stops at once on abort and reports only real codebook entries", async () => {
  reach.beginHistory();
  const core = await new StorageCore(16384).open();
  const restore = inject("governor", 3);
  try {
    await load(core, "t", rowsOf(24576, 7));
  } finally {
    restore();
  }
  const stored = await encodings(core, "t");
  expect(stored.some((c) => c.pages.some((p) => p !== PageEncoding.dictionary))).toBe(true);
  const table = core.harness.path.catalog.tableByName("t");
  const column = table?.columns.find((c) => c.name === "d");
  if (!table || !column) throw new Error("Missing fixture table");
  const source = { tableId: table.id, keys: [column.id], types: [column.type], payloads: [] };
  const read = { bytes: 4 << 20, io: 1 << 20, progress: 1 << 20, windowBytes: 1 << 20 };
  const loadValues = vi.spyOn(ChunkReader.prototype, "loadValues");
  const probe = (signal: AbortSignal) => {
    const view = core.harness.path.pin();
    return Promise.resolve(
      probeDictionaryGroups(view, source, directChunkReads, core.harness.governor, read, signal),
    ).finally(() => {
      view.release();
    });
  };
  try {
    // Warm every page, then certify: the entries are the stored codebook's, not plain windows'.
    const bounds = await probe(new AbortController().signal);
    expect(bounds).not.toBeNull();
    expect(loadValues.mock.calls.length, "the plain stretch spans several windows").toBeGreaterThan(
      1,
    );
    expect(bounds?.dictionaryEntries[0]).toBe(
      Math.max(...stored.map((c) => c.dictionarySize ?? 0)),
    );
    reach.reach("codebook entries exact");
    loadValues.mockClear();
    const controller = new AbortController();
    const reason = new Error("stop the probe");
    // The first window's out-of-line read (none here) completes, and the caller aborts.
    const offers = vi.spyOn(GroupPartitionProbe.prototype, "offerDomain");
    let offeredBeforeAbort = -1;
    loadValues.mockImplementationOnce(() => {
      offeredBeforeAbort = offers.mock.calls.length;
      controller.abort(reason);
    });
    try {
      await expect(probe(controller.signal)).rejects.toBe(reason);
      expect(loadValues.mock.calls.length, "no window is read after the abort").toBe(1);
      expect(offers.mock.calls.length, "nothing is offered after the abort").toBe(
        offeredBeforeAbort,
      );
    } finally {
      offers.mockRestore();
    }
    reach.reach("abort inside plain windows");
    // Abort on the completion of the codebook read: nothing is offered after it.
    const late = new AbortController();
    const offered = vi.spyOn(GroupPartitionProbe.prototype, "offerDomain");
    // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its receiver below.
    const loadDictionary = ChunkReader.prototype.loadDictionary;
    let offeredAtAbort = -1;
    const dictionarySpy = vi
      .spyOn(ChunkReader.prototype, "loadDictionary")
      .mockImplementationOnce(function (this: ChunkReader) {
        const settle = <T>(value: T): T => {
          offeredAtAbort = offered.mock.calls.length;
          late.abort(reason);
          return value;
        };
        const loaded = loadDictionary.call(this);
        return loaded instanceof Promise ? loaded.then(settle) : settle(loaded);
      });
    try {
      await expect(probe(late.signal)).rejects.toBe(reason);
      expect(offeredAtAbort).toBeGreaterThanOrEqual(0);
      expect(offered.mock.calls.length, "the codebook is not offered after the abort").toBe(
        offeredAtAbort,
      );
      reach.reach("abort on codebook read");
    } finally {
      dictionarySpy.mockRestore();
      offered.mockRestore();
    }
  } finally {
    loadValues.mockRestore();
    await core.close();
  }
  expect(core.harness.governor.usedBytes).toBe(0);
}, 120000);
