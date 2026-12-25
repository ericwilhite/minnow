/**
 * A partition gathered in a grant that refuses its peer flags, or what a call without a streamed
 * form keeps in memory, the room to grow.
 *
 * Law (docs/engine/memory.mdx): a window function that needs more memory than there is spills and
 * finishes, with the same rows. The flags double as a partition grows; how much of the grant is
 * then left depends on every byte held before. So a run with ample memory lists each growth of the
 * grant, and the runs after it have one byte less than one of them needs: that growth is the first
 * refused. The expected rows come from the row numbers themselves.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach, WINDOW_FLAGS_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { Batch } from "../vector/vector.js";
import { ArraySource, batchesOf, BIG, CollectSink, INT, TEXT, type Row } from "./join-fixtures.js";
import { drive } from "./pipeline.js";
import type { Frame } from "./window-frames.js";
import { streamable } from "./window-stream.js";
import {
  WindowOperator,
  windowMinimumBytes,
  type WindowFunctionSpec,
  type WindowSpec,
} from "./window.js";

const reach = createReach("window peer flags", WINDOW_FLAGS_REACH);
afterAll(() => reach.assertReached());

// The order key, the row's place in its partition, a lag offset, text, the partition.
const TYPES = [INT, INT, INT, TEXT, INT];
/** Rows a key: two, so that each row at which the flags double starts a peer group. */
const PEERS = 2;
const frame = (unit: "rows" | "range"): Frame => ({
  unit,
  start: { kind: "unbounded-preceding", offset: null },
  end: { kind: "current-row", offset: null },
  exclude: "no-others",
});
const first = (i: number): number => i - (i % PEERS);
/** The sum of the places 0 … i. */
const through = (i: number): number => (i * (i + 1)) / 2;
interface Call {
  readonly spec: WindowFunctionSpec;
  readonly expected: (i: number, rows: number) => number | null;
}
/** The text of the row at a place in its partition. */
const textOf = (place: number, width: number): string => String(place).padEnd(width, "y");
const CALLS = {
  row_number: {
    spec: { fn: "row_number", arg: null, frame: null, type: BIG },
    expected: (i) => i + 1,
  },
  rank: { spec: { fn: "rank", arg: null, frame: null, type: BIG }, expected: (i) => first(i) + 1 },
  dense_rank: {
    spec: { fn: "dense_rank", arg: null, frame: null, type: BIG },
    expected: (i) => first(i) / PEERS + 1,
  },
  lag: {
    spec: { fn: "lag", arg: 1, frame: null, type: INT },
    expected: (i) => (i < 1 ? null : i - 1),
  },
  lead: {
    spec: { fn: "lead", arg: 1, frame: null, type: INT },
    expected: (i, rows) => (i + 1 < rows ? i + 1 : null),
  },
  sum: {
    spec: { fn: "sum", arg: 1, frame: frame("range"), type: BIG },
    expected: (i, rows) => through(Math.min(rows - 1, first(i) + PEERS - 1)),
  },
  "sum of rows": {
    spec: { fn: "sum", arg: 1, frame: frame("rows"), type: BIG },
    expected: (i) => through(i),
  },
  // An offset from a column has no streamed form.
  "lag by a column": {
    spec: { fn: "lag", arg: 1, amount: { column: 2 }, frame: null, type: INT },
    expected: (i) => (i < i % 4 ? null : i - (i % 4)),
  },
  // The place its text starts with.
  "text by a column": {
    spec: { fn: "lag", arg: 3, amount: { column: 2 }, frame: null, type: TEXT },
    expected: (i) => (i < i % 4 ? null : i - (i % 4)),
  },
} satisfies Record<string, Call>;
const SETS: ReadonlyArray<ReadonlyArray<keyof typeof CALLS>> = [
  ["row_number"],
  ["rank"],
  ["dense_rank"],
  ["lag", "lead"],
  ["sum"],
  ["sum of rows"],
  ["rank", "lag by a column"],
  ["row_number", "rank", "dense_rank", "lag", "sum"],
];

/** Runs `spec` in a grant that never holds more than `limit` bytes; `peaks`: each new most it held. */
async function run(spec: WindowSpec, batches: readonly Batch[], limit: number) {
  const minimum = windowMinimumBytes(spec.types, spec.functions.length);
  const governor = new Governor(256 << 20);
  const grow = governor.grow.bind(governor);
  const peaks: Array<{ readonly bytes: number; readonly held: number }> = [];
  let most = 0;
  vi.spyOn(governor, "grow").mockImplementation((grant, bytes, required) => {
    if (grant.held + bytes > limit || !grow(grant, bytes, required)) return false;
    if (grant.held > most) peaks.push({ bytes, held: (most = grant.held) });
    return true;
  });
  const grant = await governor.admit({ label: "window", minimumBytes: minimum, spillable: true });
  const spill = new MemorySpillService();
  const sink = new CollectSink(0);
  const operator = new WindowOperator(spec, { grant, spill, queryId: 1 }, sink);
  await drive(new ArraySource(batches), operator);
  await operator.closed;
  expect([governor.usedBytes, spill.bytesInUse]).toEqual([0, 0]);
  return { rows: sink.rows, profile: operator.profile, peaks };
}

/** The first of `rows` with a wrong result, and that row: `[-1, undefined]` when all are right. */
function firstWrong(
  rows: readonly Row[],
  calls: readonly Call[],
  placeOf: (i: number) => { readonly place: number; readonly rows: number },
): readonly [number, Row | undefined] {
  const wrong = rows.findIndex((row, i) => {
    const { place, rows: size } = placeOf(i);
    return calls.some((call, f) => {
      const got = row[TYPES.length + f] ?? null;
      return (got === null ? null : parseInt(String(got), 10)) !== call.expected(place, size);
    });
  });
  return [wrong, rows[wrong]];
}

/** Wide enough for the partition to outgrow the room the operator keeps for itself. */
const WIDTHS = [120, 330];
/** The most one growth of the flags asks for here: twice 16,384 rows. */
const FLAG_BYTES = 32_768;

it.each(seedsFor("next-window-flags", [0xf1a6, 0xf1a7]))(
  "a partition finishes wherever its peer flags are refused room (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const cases = SETS.flatMap((names) => WIDTHS.map((width) => ({ names, width })));
    for (const { names, width } of cases) {
      // Past the third doubling, by up to a few batches.
      const count = 16_385 + Math.floor(random() * 6000);
      // A small partition first, so the flags double in the middle of a batch: rows of the
      // partition that came before in the batch are not gathered yet.
      const small = 1 + Math.floor(random() * 2000);
      const placeOf = (i: number): number => (i < small ? i : i - small);
      const rows = Array.from({ length: small + count }, (_, i): Row => {
        const place = placeOf(i);
        return [
          Math.floor(place / PEERS),
          place,
          place % 4,
          textOf(place, width),
          i < small ? 0 : 1,
        ];
      });
      const calls = names.map((name): Call => CALLS[name]);
      const spec: WindowSpec = {
        types: TYPES,
        partitionBy: [4],
        orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
        functions: calls.map((call) => call.spec),
        sortPath: "sort",
      };
      const streams = spec.functions.every((call) => streamable(spec, call) === null);
      const batches = batchesOf(TYPES, rows, { batchRows: 2048, dictionary: false });
      const { peaks } = await run(spec, batches, Infinity);
      // One byte short of a growth: it is then the first one refused. Those that may be flags, and
      // a few others.
      const flags = peaks.filter(({ bytes }) => bytes <= FLAG_BYTES);
      const others = Array.from(
        { length: 4 },
        () => peaks[Math.floor(random() * peaks.length)],
      ).filter((peak) => peak !== undefined);
      for (const { bytes, held } of [...flags, ...others]) {
        const where = `${names.join(", ")}: ${String(count)} rows of ${String(width)} bytes, ${String(bytes)} bytes refused at ${String(held)}`;
        reach.beginHistory();
        const result = await run(spec, batches, held - 1).catch((error: unknown) => {
          throw new Error(where, { cause: error });
        });
        expect(result.rows.length, where).toBe(rows.length);
        const wrong = firstWrong(result.rows, calls, (i) => ({
          place: placeOf(i),
          rows: i < small ? small : count,
        }));
        expect(wrong, where).toEqual([-1, undefined]);
        const { flagRefusals } = result.profile;
        if (flagRefusals === 0) continue;
        reach.reach(streams ? "refused, then streamed" : "refused, then spilled");
      }
    }
  },
  120_000,
);

const KEPT: ReadonlyArray<ReadonlyArray<keyof typeof CALLS>> = [
  // The first two read their column from the held rows until those leave memory.
  ["lag", "lead", "text by a column"],
  ["text by a column", "lag"],
  ["row_number", "lag by a column"],
  ["sum of rows", "lag by a column", "text by a column"],
];

it.each(seedsFor("next-window-kept", [0xf1b1, 0xf1b2]))(
  "a partition that cannot stream gives its rows back before it fails (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    for (const names of KEPT)
      for (const sortPath of ["sort", "grouped"] as const) {
        const width = WIDTHS[Math.floor(random() * WIDTHS.length)] ?? 120;
        const size = 3000 + Math.floor(random() * 5000);
        const partitions = 3;
        const rows = Array.from({ length: partitions * size }, (_, i): Row => {
          const place = i % size;
          const partition = Math.floor(i / size);
          return [Math.floor(place / PEERS), place, place % 4, textOf(place, width), partition];
        });
        const calls = names.map((name): Call => CALLS[name]);
        const spec: WindowSpec = {
          types: TYPES,
          partitionBy: [4],
          // The place, which no two rows share: the order of peers is not defined.
          orderBy: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
          functions: calls.map((call) => call.spec),
          sortPath,
        };
        const batches = batchesOf(TYPES, rows, { batchRows: 2048, dictionary: false });
        const { peaks } = await run(spec, batches, Infinity);
        const every = Math.max(1, Math.floor(peaks.length / 16));
        for (let p = Math.floor(random() * every); p < peaks.length; p += every) {
          const held = peaks[p]?.held ?? 0;
          const where = `${names.join(", ")} (${sortPath}): ${String(size)} rows of ${String(width)} bytes, refused at ${String(held)}`;
          reach.beginHistory();
          let result: Awaited<ReturnType<typeof run>>;
          try {
            result = await run(spec, batches, held - 1);
          } catch (error) {
            // A call that may return any row's text keeps all of it, which may not fit: typed then.
            expect(names, `${where}: ${String(error)}`).toContain("text by a column");
            expect((error as { sqlState?: unknown }).sqlState, `${where}: ${String(error)}`).toBe(
              "53200",
            );
            continue;
          }
          expect(result.rows.length, where).toBe(rows.length);
          const wrong = firstWrong(result.rows, calls, (i) => ({ place: i % size, rows: size }));
          expect(wrong, where).toEqual([-1, undefined]);
          const { loans, spilledPartitions } = result.profile;
          // A partition takes at most one loan, and only once its own rows have left memory.
          expect(loans, where).toBeLessThanOrEqual(spilledPartitions);
          if (spilledPartitions > 0) reach.reach(`kept, ${sortPath} path`);
        }
      }
  },
  120_000,
);

it("a partition that cannot stream has others give memory back before it borrows", async () => {
  // Its arrays alone are past what the operator was admitted with.
  const size = 60_000;
  const rows = Array.from({ length: size }, (_, place): Row => [
    Math.floor(place / PEERS),
    place,
    place % 4,
    textOf(place, 8),
    0,
  ]);
  const calls = (["rank", "lag by a column"] as const).map((name): Call => CALLS[name]);
  const spec: WindowSpec = {
    types: TYPES,
    partitionBy: [4],
    orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
    functions: calls.map((call) => call.spec),
    sortPath: "sort",
  };
  const batches = batchesOf(TYPES, rows, { batchRows: 2048, dictionary: false });
  const governor = new Governor(32 << 20);
  const grant = await governor.admit({
    label: "window",
    minimumBytes: windowMinimumBytes(spec.types, spec.functions.length),
    spillable: true,
  });
  // Another statement holds the rest, and gives it back only when it is asked to.
  const other = await governor.admit({ label: "other", minimumBytes: 0, spillable: true });
  while (other.allocate(64 * 1024));
  let asked = 0;
  other.onReclaimRequest(() => {
    asked += 1;
    other.free(other.allocated);
    other.release(other.held);
  });
  const sink = new CollectSink(0);
  const spill = new MemorySpillService();
  const operator = new WindowOperator(spec, { grant, spill, queryId: 1 }, sink);
  await drive(new ArraySource(batches), operator);
  await operator.closed;
  other.close();
  expect(firstWrong(sink.rows, calls, (place) => ({ place, rows: size }))).toEqual([-1, undefined]);
  expect(asked).toBeGreaterThan(0);
  expect(operator.profile.loans).toBe(0);
  expect([governor.usedBytes, spill.bytesInUse]).toEqual([0, 0]);
});
