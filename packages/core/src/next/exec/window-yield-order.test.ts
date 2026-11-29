/**
 * R23.4 for window emission, by phase order (as sort-lifecycle's resident case does): the first
 * output push takes a whole slice and queues an immediate, and the next push must come after a
 * task yield, which runs it. The downstream answers every push "blocked" with an already-resolved
 * ready() (exec/slices.ts runSliced), and many partitions make emission many pushes. From the
 * independent review of the sliced-job yield fix; it fails on main for both window paths.
 */
import { describe, expect, it } from "vitest";
import { mulberry32 } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { ResolvedBlockSink, batchesOf } from "./join-fixtures.js";
import { YIELD_INTERVAL_MS, type Operator } from "./pipeline.js";
import { WindowOperator, windowMinimumBytes, type WindowSpec } from "./window.js";
import { BIG, DBL, INT, TEXT, type Row } from "./join-fixtures.js";
import type { PhysicalType } from "../types.js";

// Copied from window.test.ts (importing it would register its tests here).
const TYPES: PhysicalType[] = [INT, INT, DBL, BIG, TEXT, INT, INT];
function generateRows(random: () => number, n: number, parts: number, keys = 20): Row[] {
  return Array.from({ length: n }, (_, i): Row => [
    random() < 0.05 ? null : Math.floor(random() * parts),
    random() < 0.08 ? null : Math.floor(random() * keys),
    random() < 0.1 ? null : Math.round(random() * 1e4) / 64,
    random() < 0.05 ? null : BigInt(Math.floor(random() * 2e6) - 1e6),
    random() < 0.1 ? null : `t${String(Math.floor(random() * 50))}`,
    random() < 0.1 ? null : Math.floor(random() * 3),
    i,
  ]);
}

const spec = (path: "grouped" | "sort"): WindowSpec => ({
  types: TYPES,
  partitionBy: [0],
  orderBy: [
    { column: 1, direction: "asc", nulls: "last", collation: null },
    { column: 6, direction: "asc", nulls: "last", collation: null },
  ],
  functions: [{ fn: "row_number", arg: null, frame: null, type: BIG }],
  sortPath: path,
});
const spinSlice = () => {
  const start = performance.now();
  while (performance.now() - start <= YIELD_INTERVAL_MS);
};
describe("window emission keeps its deadline behind a resolved ready()", () => {
  for (const path of ["grouped", "sort"] as const)
    it(`an immediate queued at the first push runs before the second (${path})`, async () => {
      const s = spec(path);
      const governor = new Governor(512 << 20);
      const grant = await governor.admit({
        label: "window",
        minimumBytes: windowMinimumBytes(s.types, s.functions.length),
        spillable: true,
      });
      const sink = new ResolvedBlockSink();
      const op: Operator = new WindowOperator(
        s,
        { grant, spill: new MemorySpillService(), queryId: 8 },
        sink,
      );
      for (const batch of batchesOf(TYPES, generateRows(mulberry32(7), 150_000, 400)))
        if (op.push(batch) === "blocked") await op.ready();
      let ran = false;
      let atSecond: boolean | undefined;
      const push = sink.push.bind(sink);
      sink.push = (batch) => {
        if (sink.pushes === 0) {
          spinSlice();
          setImmediate(() => (ran = true));
        } else if (sink.pushes === 1) atSecond = ran;
        return push(batch);
      };
      await op.finish();
      expect(sink.pushes).toBeGreaterThan(1);
      expect(atSecond, "a task yield came between the pushes").toBe(true);
    }, 120_000);
});
