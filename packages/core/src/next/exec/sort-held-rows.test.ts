/**
 * A held row (WITH TIES' last row, a group's first row) after a rare large value, with every other
 * byte in use. Law: `sortMinimumBytes` is what a sort needs to finish, so the row before must give
 * its big buffer back when the pool owes, and room for the next row must not go to another query.
 */
import { describe, expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { PhysicalType } from "../types.js";
import { CollectSink, INT, TEXT, batchesOf, type Row } from "./join-fixtures.js";
import { TaskClock } from "./pipeline.js";
import { Slice } from "./slices.js";
import { mergeSortJob } from "./sort-keys.js";
import { GroupTopKOperator, SortOperator, sortMinimumBytes } from "./sort.js";

interface Shape {
  readonly cols: number;
  /** Bytes of the large text one row in `every` holds. */
  readonly big: number;
  readonly every: number;
  readonly rows: number;
  readonly batch: number;
  readonly groups: number;
  /** Rows per group; null: WITH TIES over all of them. */
  readonly k: number | null;
  readonly ranking?: "row_number" | "rank";
}

const name = (s: Shape) =>
  `${s.k === null ? "WITH TIES" : `${s.ranking ?? "row_number"} <= ${String(s.k)} of ${String(s.groups)} groups`}: ` +
  `${String(s.rows)} rows by ${String(s.batch)}, ${String(s.cols)} texts, one in ${String(s.every)} of ${String(s.big)} bytes`;

const asc = (column: number) =>
  ({ column, direction: "asc", nulls: "last", collation: null }) as const;

/** Sorts rows of short texts with one large text in `every`, all other memory held. */
async function run(shape: Shape) {
  const { cols, big, every, k, groups } = shape;
  const ranking = shape.ranking ?? "row_number";
  const types: PhysicalType[] = [INT, INT, ...Array.from({ length: cols }, () => TEXT)];
  const rows: Row[] = Array.from({ length: shape.rows }, (_, g) => [
    (g * 7919) % 100_003,
    g % groups,
    ...Array.from({ length: cols }, (_, c) =>
      (g + c * 37) % every === 0 ? "w".repeat(big) : "x".repeat((g * (c + 3)) % 40),
    ),
  ]);
  const minimum = sortMinimumBytes(types);
  const governor = new Governor(Math.ceil(((minimum + (1 << 20)) * 8) / 7) + (1 << 18));
  const grant = await governor.admit({ label: "sort", minimumBytes: minimum, spillable: true });
  const others: Array<{ close(): void }> = [];
  const holdTheRest = () => {
    const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
    if (free <= 0) return;
    const other = governor.tryAdmit({ label: "other", minimumBytes: free, spillable: false });
    if (other !== null) others.push(other);
  };
  const spill = new MemorySpillService();
  const context = { grant, spill, queryId: 1 };
  const sink = new CollectSink();
  const operator =
    k === null
      ? new SortOperator(
          { types, keys: [asc(0)], limit: shape.rows - 1, offset: 0, withTies: true },
          context,
          sink,
        )
      : new GroupTopKOperator(
          { types, partitionBy: [1], orderBy: [asc(0)], k, ranking },
          context,
          sink,
        );
  holdTheRest();
  for (const batch of batchesOf(types, rows, { batchRows: shape.batch })) {
    if (operator.push(batch) === "blocked") await operator.ready();
    holdTheRest();
  }
  await operator.finish();
  await operator.closed;
  const lengths = (row: readonly unknown[]) =>
    row.slice(0, types.length).map((value) => (typeof value === "string" ? value.length : value));
  const byKey = [...rows].sort((a, b) => Number(a[0]) - Number(b[0]));
  const expected =
    k === null
      ? byKey.slice(0, shape.rows - 1)
      : Array.from({ length: groups }, (_, g) =>
          byKey.filter((row) => row[1] === g).slice(0, k),
        ).flat();
  expect(sink.rows.map(lengths)).toEqual(expected.map(lengths));
  expect(operator.profile.runs).toBeGreaterThan(0);
  for (const other of others) other.close();
  grant.close();
  expect(governor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
}

describe("a held row after a rare large value", () => {
  // Refused before the fix: found by a random search over these dimensions.
  const top = (cols: number, big: number, every: number, rows: number, batch: number) => ({
    cols,
    big,
    every,
    rows,
    batch,
    groups: 20,
    k: 500,
  });
  const shapes: Shape[] = [
    { ...top(12, 150_000, 200, 2_500, 100), k: null },
    { ...top(8, 150_000, 100, 600, 2_048), ranking: "rank" },
    { ...top(8, 160_000, 50, 1_200, 32), groups: 600, k: 20 },
    { ...top(24, 60_000, 50, 1_200, 500), groups: 600 },
    { ...top(24, 90_000, 400, 2_500, 100), groups: 2, ranking: "rank" },
    top(12, 160_000, 50, 1_200, 100),
    { ...top(24, 150_000, 50, 2_500, 2_048), k: 60, ranking: "rank" },
    // Never refused: one text, the smallest held row.
    { ...top(1, 100_000, 200, 2_500, 100), k: null },
    { ...top(1, 100_000, 200, 2_500, 100), k: 60 },
  ];
  for (const shape of shapes)
    it(
      name(shape),
      async () => {
        await run(shape);
      },
      60_000,
    );
});

describe("the merge sort's comparisons between deadline checks", () => {
  // Runs too short to reach a check on their own, of both directions and with ties.
  const shapes: Record<string, (i: number) => number> = {
    "pairs, descending": (i) => i ^ 1,
    "runs of 15, descending": (i) => Math.floor(i / 15) * 15 - (i % 15),
    "runs of 20, ascending": (i) => (i % 20) * 1_000 - i,
    "runs of 40 with ties, descending": (i) => Math.floor(i / 40) * 7 - ((i % 40) >> 2),
    "runs of 7 to 32 with ties, descending": (i) => {
      const period = (i % 390) + 1;
      const run = Math.floor((Math.sqrt(8 * period + 1) - 1) / 2);
      return ((run * 7_919) % 5_000) - (period >> 2);
    },
    random: (i) => (Math.imul(i, 0x9e3779b1) >>> 8) % 5_000,
  };
  for (const [name, key] of Object.entries(shapes))
    it(name, () => {
      const n = 5_000;
      const keys = Array.from({ length: n }, (_, i) => key(i));
      let since = 0;
      let longest = 0;
      const clock = new TaskClock(() => {
        longest = Math.max(longest, since);
        since = 0;
        return 0;
      });
      const ids = Int32Array.from({ length: n }, (_, i) => i);
      const compare = (a: number, b: number) => {
        since++;
        return (keys[a] ?? 0) - (keys[b] ?? 0);
      };
      const job = mergeSortJob(ids, new Int32Array(n), compare, new Slice(4, clock));
      while (job.next().done !== true);
      expect([...ids]).toEqual(
        Array.from({ length: n }, (_, i) => i).sort(
          (a, b) => (keys[a] ?? 0) - (keys[b] ?? 0) || a - b,
        ),
      );
      // 32 comparisons a check, plus one binary search of a run boundary.
      expect(longest).toBeLessThanOrEqual(64);
    });
});
