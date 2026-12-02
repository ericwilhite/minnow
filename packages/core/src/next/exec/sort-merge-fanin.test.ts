/**
 * A sort merges its runs in as few passes as the memory it can get allows. Its rows are on disk
 * once it merges, so the room they held is free again: the merge takes what it needs to read
 * every run at once (up to `MAX_FAN_IN`), not only the pool it ran with (spilled-query PR 2: a
 * 1M-row ORDER BY at 24 MiB merged 64 runs 25 at a time, in three passes that wrote and read
 * 118 MB more). Law: memory/governor.ts (a grant may grow while the governor has the room; it
 * never waits for it) and the sort's results (the same rows in the same key order).
 *
 * Generated: the row count, the memory left while rows arrive (another holder keeps the rest and
 * leaves as the sort starts its merge), and the sort key. When every run fits one merge's inputs
 * in the room the governor then has, the sort merges once, reading every run; otherwise it reads
 * as many runs at once as that room holds, having asked for one more input and been refused. Rows
 * match the oracle, and every byte is returned.
 */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { createReach, SORT_MERGE_FANIN_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor, type Grant } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { ArraySource, CollectSink, INT, TEXT, batchesOf, type Row } from "./join-fixtures.js";
import { drive } from "./pipeline.js";
import type { SortColumn } from "./sort-keys.js";
import { MAX_FAN_IN, SortOperator, Sorter, sortMinimumBytes } from "./sort.js";
import { Pool } from "./spill-pool.js";
import { SpillFiles } from "./spill-pages.js";

const reach = createReach("sort merge fan-in", SORT_MERGE_FANIN_REACH);
afterAll(() => {
  reach.assertReached();
});

interface Case {
  readonly rows: number;
  /** Bytes the sort may grow by while rows arrive (another holder keeps the rest). */
  readonly room: number;
  /** After the rows arrive, the holder leaves (the room is free for the merge), or stays. */
  readonly leaves: boolean;
  readonly key: "int" | "text";
  /** Every this many rows one carries a value past a staging chunk (96 KB), or none (0). */
  readonly wideEvery: number;
}

const caseArb: fc.Arbitrary<Case> = fc.record({
  rows: fc.constantFrom(30_000, 60_000, 120_000, 240_000),
  room: fc.constantFrom(128 << 10, 256 << 10, 1 << 20),
  leaves: fc.boolean(),
  key: fc.constantFrom<Case["key"]>("int", "text"),
  wideEvery: fc.constantFrom(0, 0, 997, 4999),
});

const WIDE = 96 * 1024;

const TYPES = [INT, TEXT, INT];
const CAP = 64 << 20;

async function run(c: Case): Promise<void> {
  const random = mulberry32(c.rows + c.room);
  const rows: Row[] = Array.from({ length: c.rows }, (_, i) => [
    Math.floor(random() * 1_000_000),
    c.wideEvery > 0 && i % c.wideEvery === 0
      ? `w${String(i).padStart(8, "0")}`.padEnd(WIDE, "w")
      : `v${String(Math.floor(random() * 50_000)).padStart(8, "0")}`,
    i,
  ]);
  const keys: SortColumn[] = [
    { column: c.key === "int" ? 0 : 1, direction: "asc", nulls: "last", collation: null },
    { column: 2, direction: "asc", nulls: "last", collation: null },
  ];
  const governor = new Governor(CAP);
  const minimum = sortMinimumBytes(TYPES);
  // A holder: the merge's spy lets it go, invisible to narrowing.
  const held: { grant: Grant | null } = { grant: null };
  held.grant = await governor.admit({
    label: "another holder",
    minimumBytes: CAP - governor.reserveBytes - minimum - c.room,
    spillable: false,
  });
  const release = (): void => {
    const grant = held.grant;
    held.grant = null;
    grant?.close();
  };
  const spill = new MemorySpillService();
  const grant = await governor.admit({ label: "sort", minimumBytes: minimum, spillable: true });
  const sink = new CollectSink(0);
  const operator = new SortOperator(
    { types: TYPES, keys, limit: null, offset: 0, withTies: false },
    { grant, spill, queryId: 1 },
    sink,
  );
  // The holder leaves as the merge starts: the rows are on disk, and the cap is free for it.
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
  const prepareMerge = Sorter.prototype.prepareMerge;
  vi.spyOn(Sorter.prototype, "prepareMerge").mockImplementation(function (this: Sorter) {
    if (c.leaves) {
      release();
    }
    merge.wide = this.wide;
    return prepareMerge.call(this);
  });
  // Pages of one row the sort writes (its wide rows go out alone; narrow rows never should), and
  // whether the sort was wide by its merge.
  let oneRowPages = 0;
  const merge = { wide: false };
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
  const append = SpillFiles.prototype.append;
  vi.spyOn(SpillFiles.prototype, "append").mockImplementation(function (
    this: SpillFiles,
    run,
    page,
    count,
  ) {
    if (count === 1) oneRowPages++;
    return append.call(this, run, page, count);
  });
  // Every growth the merge's pool was refused, and the pool's room before it grew.
  const refused: number[] = [];
  let room0 = Infinity;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
  const grow = Pool.prototype.grow;
  vi.spyOn(Pool.prototype, "grow").mockImplementation(function (this: Pool, bytes: number) {
    room0 = Math.min(room0, this.room);
    const ok = grow.call(this, bytes);
    if (!ok) refused.push(bytes);
    return ok;
  });
  try {
    await drive(new ArraySource(batchesOf(TYPES, rows, { batchRows: 2048 })), operator);
    await operator.closed;
  } finally {
    vi.restoreAllMocks();
    release();
  }
  expect(sink.finished).toBe(true);
  const sorted = [...rows].sort((a, b) => {
    const x = a[keys[0]?.column ?? 0] as number | string,
      y = b[keys[0]?.column ?? 0] as number | string;
    return x < y ? -1 : x > y ? 1 : (a[2] as number) - (b[2] as number);
  });
  expect(
    sink.rows.map((row) => row[2]),
    "the rows in key order",
  ).toEqual(sorted.map((row) => row[2]));
  expect(governor.usedBytes, "every byte returned").toBe(0);
  expect(spill.bytesInUse).toBe(0);
  const profile = operator.profile;
  const wideRows = c.wideEvery > 0 ? Math.ceil(c.rows / c.wideEvery) : 0;
  if (merge.wide) {
    // A wide sort's narrow rows share pages and batches: a page or a batch alone only for a wide
    // row, its neighbours, and the chunk boundaries (spilled-query PR 2: one of each a row,
    // 300,000 batches for 300,000 rows).
    const passes = Math.max(1, profile.mergePasses) + 1;
    expect(oneRowPages, "pages of one row").toBeLessThanOrEqual(
      passes * (3 * wideRows + profile.runs + 2),
    );
    expect(sink.pushes, "output batches").toBeLessThanOrEqual(
      3 * wideRows + 2 * Math.ceil(c.rows / 2048) + 2,
    );
    reach.reach("a wide sort merged");
  }
  if (profile.runs < 2) return;
  reach.reach("runs merged");
  const fanIn = profile.fanIn ?? 0;
  const wanted = Math.min(MAX_FAN_IN, profile.runs);
  if (fanIn < wanted) {
    // Fewer runs at once only when the governor had no more room: the merge asked for one more
    // input's bytes and was refused.
    expect(
      refused.some((bytes) => bytes <= (profile.mergeInputBytes ?? 0)),
      `fan-in ${String(fanIn)} of ${String(wanted)}, refused ${JSON.stringify(refused)}`,
    ).toBe(true);
    reach.reach("fan-in held to the memory there was");
  } else {
    if (profile.runs <= MAX_FAN_IN)
      expect(profile.mergePasses, "every run read in one merge").toBe(1);
    if (c.leaves && fanIn * (profile.mergeInputBytes ?? 0) > room0)
      reach.reach("one merge over runs past the pool's own room");
  }
}

for (const seed of seedsFor("next-sort-merge-fanin", [0x50f1, 0x50f2]))
  it(`merges its runs in as few passes as its memory allows (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
        await run(c);
      }),
      {
        seed,
        numRuns: 10,
        endOnFailure: true,
        examples: [
          [{ rows: 120_000, room: 256 << 10, leaves: true, key: "text", wideEvery: 0 }],
          // Spilled-query PR 2: wide values among narrow ones.
          [{ rows: 60_000, room: 256 << 10, leaves: true, key: "text", wideEvery: 997 }],
          [{ rows: 240_000, room: 128 << 10, leaves: false, key: "text", wideEvery: 0 }],
        ],
      },
    );
  }, 600_000);
