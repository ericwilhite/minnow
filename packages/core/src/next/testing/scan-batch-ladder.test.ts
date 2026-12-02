/**
 * An unfiltered scan under a memory cap keeps the largest batch that fits (exec/plan.ts's ladder),
 * not one row (#spill-perf: a 1M-row GROUP BY over a text column at 24 MiB fell to 1,000,000
 * one-row batches, 272 aggregate passes and 812 MB re-spilled; 137 s against 1.6 s stored).
 * Law: the executor's admission contract (a query's minimum fits its cap or is refused with
 * 53200) and the results of the same query uncapped. Generated: the cap, the text value's width,
 * whether the rows are still in memory or stored, the row count and the query (a GROUP BY with a
 * text aggregate, a DISTINCT, an ORDER BY). Each sizing pass's batch bound is recorded:
 *
 * - every step halves the last one (a ladder from the ordinary batch), and the scan runs at the
 *   last step sized, the first that fits;
 * - a refusal over the scan's batch comes only after the one-row step was sized: no larger batch
 *   fits (a refusal of the execution's fixed buffers after a pass that fitted is main's, and no
 *   batch size changes it);
 * - retention of memtable rows is tried before any batch shrinks;
 * - the rows equal the uncapped query's, the governor's peak stays within the cap, and every byte
 *   is returned.
 */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { createReach, SCAN_BATCH_LADDER_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { SCAN_LADDER } from "../exec/plan.js";
import { QueryRuntime } from "../exec/run.js";
import { TableScan } from "../exec/table-scan.js";
import { Governor, type Grant } from "../memory/governor.js";
import { ChunkReader } from "../page/reader.js";
import type { ReadBound } from "../page/read-bounds.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const reach = createReach("scan batch ladder", SCAN_BATCH_LADDER_REACH);
afterAll(() => {
  reach.assertReached();
});

interface Case {
  readonly capMiB: number;
  readonly width: number;
  readonly stored: boolean;
  readonly rows: number;
  readonly query: "group" | "distinct" | "order";
  /**
   * The text widths along the table: every row `width` wide; the first 210 rows short and the rest
   * wide (a source whose width changes within it); or every third row wide and the rows between
   * deleted after they are written (live rows physically apart); or NULL groups and values
   * among mixed widths (a few of 120 KB, every fifth of 68 KB, the rest 800 B), one row then
   * updated and restored (the #85 review's restore dataset).
   */
  readonly shape: "uniform" | "skew" | "sparse" | "mixed";
  /**
   * Another holder keeps two thirds of the cap while the query is sized and lets go as it
   * reserves: the batch is sized small, and the scan's byte target is not (the #85 review's
   * finding 1 at 24 MiB with 8 MiB free).
   */
  readonly peer: boolean;
}

const caseArb: fc.Arbitrary<Case> = fc.record({
  capMiB: fc.constantFrom(6, 8, 12, 16, 24),
  width: fc.constantFrom(200, 20_000, 100_000),
  stored: fc.boolean(),
  rows: fc.constantFrom(128, 200, 400),
  query: fc.constantFrom<Case["query"]>("group", "distinct", "order"),
  shape: fc.constantFrom<Case["shape"]>("uniform", "skew", "sparse", "mixed"),
  peer: fc.boolean(),
});

const widthOf = (c: Case, i: number) =>
  c.shape === "uniform" || (c.shape === "skew" ? i >= 210 : i % 3 === 0) ? c.width : 8;

const QUERIES: Record<Case["query"], string> = {
  group: "SELECT g, max(s) AS m, count(*) AS n FROM t GROUP BY g",
  distinct: "SELECT DISTINCT g, s FROM t",
  order: "SELECT id, s FROM t ORDER BY s, id",
};

const canonical = (rows: ReadonlyArray<Record<string, unknown>>) =>
  rows.map((row) => JSON.stringify(row)).sort();

async function run(c: Case, reachIt: boolean): Promise<void> {
  const core = await new StorageCore().open();
  try {
    await core.execute("CREATE TABLE t (id int PRIMARY KEY, g int, s text)");
    await core.writeBatch(
      "insertBatch",
      "t",
      Array.from({ length: c.rows }, (_, i) =>
        c.shape === "mixed"
          ? {
              id: i,
              g: i % 11 === 0 ? null : i % 7,
              s:
                i % 13 === 0
                  ? null
                  : String.fromCharCode(97 + (i % 5)).repeat(
                      i >= 31 && i <= 34 ? 120_000 : i % 5 === 0 ? 68_000 : 800,
                    ),
            }
          : { id: i, g: i % 37, s: "v".repeat(widthOf(c, i)) + String(i % 101) },
      ),
    );
    if (c.stored) {
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
    }
    if (c.shape === "mixed") {
      await core.execute("UPDATE t SET g = 9 WHERE id = 1");
      await core.execute("UPDATE t SET g = 1 WHERE id = 1");
    }
    if (c.shape === "sparse") await core.execute("DELETE FROM t WHERE id % 3 <> 0");
    const expected = await core.execute(QUERIES[c.query]);
    const governor = new Governor(c.capMiB << 20);
    // Each sizing pass's bound for the scan, and whether resident sources were retained.
    const passes: Array<number | null> = [];
    const retained: boolean[] = [];
    // The order of sizing passes ("pass") and retention attempts ("retain").
    const events: Array<"pass" | "retain"> = [];
    /* eslint-disable @typescript-eslint/unbound-method -- restored below */
    const sourceBounds = QueryRuntime.prototype.sourceBounds;
    const retry = QueryRuntime.prototype.retryResidentSources;
    const scanNext = TableScan.prototype.next;
    const reserve = QueryRuntime.prototype.reserve;
    const loadValuesOf = ChunkReader.prototype.loadValuesOf;
    /* eslint-enable @typescript-eslint/unbound-method */
    // Every batch the capped query's scan emits: its rows (#85 review, P2: a lower bound on the
    // batch count let single batches past the bound).
    const batches: number[] = [];
    let capped = false;
    vi.spyOn(TableScan.prototype, "next").mockImplementation(function (this: TableScan) {
      const item = scanNext.call(this);
      const note = (value: Awaited<typeof item>) => {
        if (capped && value !== null)
          batches.push(value.batch.selection?.count ?? value.batch.length);
        return value;
      };
      return item instanceof Promise ? item.then(note) : note(item);
    });
    vi.spyOn(QueryRuntime.prototype, "sourceBounds").mockImplementation(function (
      this: QueryRuntime,
      bounds: ReadonlyMap<number, ReadBound>,
    ) {
      if (this.request.governor === governor) {
        const scan = [...bounds.values()].find(
          (bound) => bound.batchRows !== 1 || bounds.size === 1,
        );
        passes.push(scan?.batchRows ?? null);
        ioBound = scan?.batchRows === undefined ? Infinity : scan.io;
        events.push("pass");
      }
      sourceBounds.call(this, bounds);
    });
    vi.spyOn(QueryRuntime.prototype, "retryResidentSources").mockImplementation(function (
      this: QueryRuntime,
      sources,
    ) {
      const result = retry.call(this, sources);
      if (this.request.governor !== governor) return result;
      events.push("retain");
      const note = (changed: boolean) => {
        retained.push(changed);
        return changed;
      };
      return result instanceof Promise ? result.then(note) : note(result);
    });
    const prepare = core.executor.prepare.bind(core.executor);
    vi.spyOn(core.executor, "prepare").mockImplementation((plan) => {
      const prepared = prepare(plan);
      return { ...prepared, execute: (request) => prepared.execute({ ...request, governor }) };
    });
    // The large values one load brings in, against the sizing's I/O bound for the scan (a gather
    // of live rows apart loaded more than the bound sized: #85 review, P1).
    let ioBound = Infinity,
      loaded = 0;
    vi.spyOn(ChunkReader.prototype, "loadValuesOf").mockImplementation(function (
      this: ChunkReader,
      rows,
      start = 0,
      end = rows.length,
    ) {
      if (capped) loaded = Math.max(loaded, this.largeValueBytesOf(rows, start, end));
      return loadValuesOf.call(this, rows, start, end);
    });
    let peer: Grant | null = null;
    if (c.peer) {
      const bytes = governor.capBytes - Math.floor(governor.capBytes / 3);
      peer = await governor.admit({
        label: "another holder",
        minimumBytes: bytes,
        spillable: false,
      });
      vi.spyOn(QueryRuntime.prototype, "reserve").mockImplementation(function (
        this: QueryRuntime,
        ...args: Parameters<QueryRuntime["reserve"]>
      ) {
        peer?.close();
        peer = null;
        return reserve.apply(this, args);
      });
    }
    let outcome: unknown;
    capped = true;
    try {
      outcome = await core.execute(QUERIES[c.query]);
    } catch (error) {
      outcome = error;
    } finally {
      vi.restoreAllMocks();
      peer?.close();
    }
    expect(loaded, "a load's large values within the sizing's I/O bound").toBeLessThanOrEqual(
      ioBound,
    );
    // A ladder: from the ordinary batch, each laddered step is half the one before.
    const steps = passes.filter((rows): rows is number => rows !== null);
    // The first step halves the ordinary batch: never straight to one row (main's cliff).
    if (steps.length > 0)
      expect(steps[0], `first step of ${JSON.stringify(passes)}`).toBe(BATCH_ROWS / 2);
    for (let k = 1; k < steps.length; k++) {
      const before = steps[k - 1] ?? 0,
        now = steps[k] ?? 0;
      // Retention restarts the ladder at the ordinary batch (a null pass between them).
      if (now !== Math.max(1, Math.floor(before / 2)))
        expect(now, `step ${String(k)} of ${JSON.stringify(passes)}`).toBe(BATCH_ROWS / 2);
    }
    // Retention is tried before the first batch shrinks: the pass that sized the first laddered
    // step comes after a retention attempt.
    if (steps.length > 0) {
      const firstStep = passes.indexOf(steps[0] ?? -1);
      let seen = -1;
      const passEvent = events.findIndex((event) => event === "pass" && ++seen === firstStep);
      expect(
        events.indexOf("retain"),
        `a retention attempt before the first laddered pass: ${JSON.stringify(events)}`,
      ).toBeGreaterThanOrEqual(0);
      expect(events.indexOf("retain"), "retained before any batch shrank").toBeLessThan(passEvent);
    }
    if (outcome instanceof Error) {
      expect(outcome).toMatchObject({ sqlState: "53200" });
      if (steps.at(-1) === 1) {
        if (reachIt) reach.reach("refused after one row");
      } else {
        // Sized within the cap, then refused later (the execution's fixed buffers, a restore
        // phase): only if main's strategy, one-row batches before retention, is refused too. A
        // batch size that changes it is the ladder's to find (#85 review, P1: retention fitted
        // the first phase with the ordinary batch, and the restore then asked 30,859,876 B of
        // 25,165,824 where main's one-row batches returned every group).
        const control = new Governor(c.capMiB << 20);
        vi.spyOn(core.executor, "prepare").mockImplementation((plan) => {
          const prepared = prepare(plan);
          return {
            ...prepared,
            execute: (request) => prepared.execute({ ...request, governor: control }),
          };
        });
        SCAN_LADDER.oneRowFirst = true;
        let main: unknown = null;
        try {
          await core.execute(QUERIES[c.query]);
        } catch (error) {
          main = error;
        } finally {
          SCAN_LADDER.oneRowFirst = false;
          vi.restoreAllMocks();
        }
        expect(
          main,
          `refused where one-row batches are not: ${JSON.stringify(passes)}`,
        ).toMatchObject({ sqlState: "53200" });
        expect(control.usedBytes).toBe(0);
        if (reachIt) reach.reach("refused where one-row batches are too");
      }
    } else {
      const result = outcome as Awaited<ReturnType<StorageCore["execute"]>>;
      if (
        result.kind !== "rows" ||
        !("batches" in result) ||
        expected.kind !== "rows" ||
        !("batches" in expected)
      )
        throw new Error("rows expected");
      expect(canonical(oracleRows(result)), "the uncapped query's rows").toEqual(
        canonical(oracleRows(expected)),
      );
      const last = passes.at(-1) ?? null;
      // The scan ran at that bound: no batch above it (the executor enforces the row bound).
      if (last !== null) {
        const largest = Math.max(0, ...batches);
        expect(largest, `every batch within ${String(last)} rows`).toBeLessThanOrEqual(last);
        if (reachIt && c.shape === "skew" && last > 1 && largest === last)
          reach.reach("a skewed source's batch at its bound");
      }
      if (reachIt) {
        if (last === null) reach.reach("ordinary batch");
        else if (last > 1) reach.reach("a laddered batch size");
        if (c.shape === "sparse" && c.stored && last !== null && last > 1)
          reach.reach("live rows apart under a laddered batch");
      }
    }
    expect(governor.peakBytes, "peak within the cap").toBeLessThanOrEqual(governor.capBytes);
    expect(governor.usedBytes, "returned").toBe(0);
    if (reachIt) {
      reach.reach(c.stored ? "stored rows" : "rows in memory");
      if (retained.includes(true)) reach.reach("retained before laddering");
    }
  } finally {
    await core.close();
  }
  expect(core.spill.bytesInUse).toBe(0);
}

for (const seed of seedsFor("next-scan-batch-ladder", [0x1add, 0x1ade]))
  it(`keeps the largest scan batch that fits (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
        await run(c, true);
      }),
      {
        seed,
        numRuns: 16,
        endOnFailure: true,
        examples: [
          [
            {
              capMiB: 8,
              width: 100_000,
              stored: true,
              rows: 400,
              query: "group",
              shape: "uniform",
            },
          ],
          [
            {
              capMiB: 16,
              width: 100_000,
              stored: true,
              rows: 400,
              query: "group",
              shape: "uniform",
            },
          ],
          [
            {
              capMiB: 8,
              width: 100_000,
              stored: false,
              rows: 400,
              query: "group",
              shape: "uniform",
            },
          ],
          [
            {
              capMiB: 8,
              width: 2_000,
              stored: false,
              rows: 400,
              query: "group",
              shape: "uniform",
              peer: false,
            },
          ],
          [
            {
              capMiB: 6,
              width: 20_000,
              stored: true,
              rows: 400,
              query: "group",
              shape: "uniform",
              peer: false,
            },
          ],
          // #85 review: live rows three apart (P1), and a width change within the source (P2).
          [
            {
              capMiB: 6,
              width: 68_000,
              stored: true,
              rows: 400,
              query: "group",
              shape: "sparse",
              peer: false,
            },
          ],
          [
            {
              capMiB: 24,
              width: 68_000,
              stored: true,
              rows: 400,
              query: "group",
              shape: "sparse",
              peer: true,
            },
          ],
          [
            {
              capMiB: 8,
              width: 100_000,
              stored: true,
              rows: 400,
              query: "group",
              shape: "skew",
              peer: false,
            },
          ],
          [
            {
              capMiB: 8,
              width: 100_000,
              stored: true,
              rows: 400,
              query: "group",
              shape: "skew",
              peer: false,
            },
          ],
          // #85 review, finding 2: the restore dataset at 24 MiB.
          [
            {
              capMiB: 24,
              width: 800,
              stored: true,
              rows: 128,
              query: "group",
              shape: "mixed",
              peer: false,
            },
          ],
        ],
      },
    );
  }, 600_000);
