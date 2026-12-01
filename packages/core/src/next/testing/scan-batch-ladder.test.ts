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
import { QueryRuntime } from "../exec/run.js";
import { Governor } from "../memory/governor.js";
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
}

const caseArb: fc.Arbitrary<Case> = fc.record({
  capMiB: fc.constantFrom(6, 8, 12, 16, 24),
  width: fc.constantFrom(200, 20_000, 100_000),
  stored: fc.boolean(),
  rows: fc.constantFrom(200, 400),
  query: fc.constantFrom<Case["query"]>("group", "distinct", "order"),
});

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
      Array.from({ length: c.rows }, (_, i) => ({
        id: i,
        g: i % 37,
        s: "v".repeat(c.width) + String(i % 101),
      })),
    );
    if (c.stored) {
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
    }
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
    /* eslint-enable @typescript-eslint/unbound-method */
    vi.spyOn(QueryRuntime.prototype, "sourceBounds").mockImplementation(function (
      this: QueryRuntime,
      bounds: ReadonlyMap<number, ReadBound>,
    ) {
      if (this.request.governor === governor) {
        const scan = [...bounds.values()].find(
          (bound) => bound.batchRows !== 1 || bounds.size === 1,
        );
        passes.push(scan?.batchRows ?? null);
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
    let outcome: unknown;
    try {
      outcome = await core.execute(QUERIES[c.query]);
    } catch (error) {
      outcome = error;
    } finally {
      vi.restoreAllMocks();
    }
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
      } else
        // Sized within the cap, then refused for the execution's fixed buffers, which no batch
        // size changes (as on main: 7,874,980 B at 6 MiB whatever the batch).
        expect(
          outcome.message,
          `refused before the one-row step: ${JSON.stringify(passes)}`,
        ).toMatch(/fixed-buffers/);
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
      const scan = core.lastProfile?.operators.find((operator) => operator.relId === 1);
      if (last !== null && scan !== undefined)
        expect(scan.batchesOut, `batches of at most ${String(last)} rows`).toBeGreaterThanOrEqual(
          Math.ceil(scan.rowsOut / last),
        );
      if (reachIt) {
        if (last === null) reach.reach("ordinary batch");
        else if (last > 1) reach.reach("a laddered batch size");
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
          [{ capMiB: 8, width: 100_000, stored: true, rows: 400, query: "group" }],
          [{ capMiB: 16, width: 100_000, stored: true, rows: 400, query: "group" }],
          [{ capMiB: 8, width: 100_000, stored: false, rows: 400, query: "group" }],
          [{ capMiB: 8, width: 2_000, stored: false, rows: 400, query: "group" }],
          [{ capMiB: 6, width: 20_000, stored: true, rows: 400, query: "group" }],
        ],
      },
    );
  }, 600_000);
