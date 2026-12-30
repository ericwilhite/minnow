/**
 * The bounded ranking store (`GroupedTopK`) when memory is refused part-way through a batch.
 *
 * Law: `GroupedTopK.add` returns false having changed nothing the ranking can see, so its owner
 * may compact and add the same batch again (`WindowOperator.#pushTopKNow`), and the rows kept are
 * PostgreSQL's `row_number() | rank() | dense_rank() <= k` whatever was refused on the way. The
 * oracle sorts and ranks each partition itself; the engine's output is never the authority.
 *
 * Every allocation a batch makes is refused in turn, so refusals land after rows were inserted,
 * thresholds moved and exact decimals stored, not only before the first row.
 */
import { afterAll, describe, expect, it, vi } from "vitest";
import { createReach, TOPK_REFUSAL_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { PhysicalType } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import {
  ANYNUM,
  BIG,
  BOOL,
  CollectSink,
  DATE,
  DBL,
  INT,
  NUM,
  TEXT,
  batchesOf,
  valueAt,
  type Row,
} from "./join-fixtures.js";
import { Slice } from "./slices.js";
import type { SortColumn } from "./sort-keys.js";
import { GroupedRows, GroupedTopK } from "./window-sort.js";
import { WindowOperator, windowMinimumBytes } from "./window.js";

type Ranking = "row_number" | "rank" | "dense_rank";
const RANKINGS: readonly Ranking[] = ["row_number", "rank", "dense_rank"];
const WIDE: PhysicalType = { kind: "decimal", precision: 38, scale: 2 };
const SEEDS = seedsFor("next-topk-refusal", [0x51, 0x2a7, 0x90b]);
const reach = createReach("bounded ranking refusals", TOPK_REFUSAL_REACH);
afterAll(() => {
  reach.assertReached();
});

/** Counts bytes and refuses the `refuseAt`-th allocation from now (0: none). */
class RefusingCharge implements ByteCharge {
  held = 0;
  refuseAt = 0;
  allocate(bytes: number): boolean {
    if (this.refuseAt > 0 && --this.refuseAt === 0) return false;
    this.held += bytes;
    return true;
  }
  free(bytes: number): void {
    this.held -= bytes;
    if (this.held < 0) throw new Error(`Freed more than held (${String(this.held)})`);
  }
}

const ASC: SortColumn[] = [{ column: 1, direction: "asc", nulls: "last", collation: null }];

/** `[part, key, id]` rows kept by `ranking() <= k`, as `part:key:rank`, plus `:id` where fixed. */
function expected(
  rows: ReadonlyArray<readonly [number, number, number]>,
  ranking: Ranking,
  k: number,
): string[] {
  const parts = new Map<number, Array<readonly [number, number, number]>>();
  for (const row of rows) {
    const list = parts.get(row[0]);
    if (list === undefined) parts.set(row[0], [row]);
    else list.push(row);
  }
  const out: string[] = [];
  for (const [part, members] of parts) {
    members.sort((a, b) => a[1] - b[1]);
    let rank = 0;
    let dense = 0;
    members.forEach((row, at) => {
      if (at === 0 || members[at - 1]?.[1] !== row[1]) {
        rank = at + 1;
        dense++;
      }
      const value = ranking === "row_number" ? at + 1 : ranking === "rank" ? rank : dense;
      if (value > k) return;
      const id = ranking === "row_number" ? "" : `:${String(row[2])}`;
      out.push(`${String(part)}:${String(row[1])}:${String(value)}${id}`);
    });
  }
  return out.sort();
}

function actual(
  topK: GroupedTopK,
  rows: ReadonlyArray<readonly [number, number, number]>,
  ranking: Ranking,
): string[] {
  const plan = topK.planEmit();
  if (plan === null) throw new Error("expected a plan");
  const { store } = topK;
  const out: string[] = [];
  const seen = new Set<number>();
  for (let i = 0; i < plan.totalOut; i++) {
    const at = plan.ids[i] ?? 0;
    const chunk = Math.floor(at / store.chunkRows);
    const id = Number(valueAt(store.chunk(2, chunk), at - chunk * store.chunkRows));
    if (seen.has(id)) throw new Error(`Row ${String(id)} was kept twice`);
    seen.add(id);
    const row = rows[id];
    const suffix = ranking === "row_number" ? "" : `:${String(id)}`;
    out.push(`${String(row?.[0])}:${String(row?.[1])}:${String(plan.ranks[i])}${suffix}`);
  }
  return out.sort();
}

describe("a row store that memory refuses while it is made", () => {
  // The window falls back to its sort for `MemoryAdmissionError` only (`exec/window.ts`), so any
  // other error here would end a query that the sort can answer.
  const partitions: ReadonlyArray<readonly PhysicalType[]> = [
    ...[INT, BIG, DBL, TEXT, BOOL, DATE, NUM, ANYNUM, WIDE].map((type) => [type]),
    [INT, TEXT],
    [TEXT, NUM],
    [],
  ];
  it("throws a memory refusal and gives back what it charged", () => {
    let refusals = 0;
    for (const partition of partitions) {
      for (const key of [INT, DBL, TEXT, ANYNUM]) {
        for (const read of [false, true]) {
          const types = [...partition, key, TEXT];
          const partitionBy = partition.map((_, column) => column);
          const order: SortColumn[] = [
            { column: partition.length, direction: "asc", nulls: "last", collation: null },
          ];
          const makers = [
            (charge: ByteCharge) => new GroupedRows(types, partitionBy, order, charge, read),
            ...RANKINGS.flatMap((ranking) =>
              [2, 100, 900].map(
                (k) => (charge: ByteCharge) =>
                  new GroupedTopK(types, partitionBy, order, k, ranking, charge, read),
              ),
            ),
          ];
          for (const make of makers) {
            for (let refuseAt = 1; ; refuseAt++) {
              const charge = new RefusingCharge();
              charge.refuseAt = refuseAt;
              let made: { close(): void } | null = null;
              try {
                made = make(charge);
              } catch (error) {
                expect(error).toBeInstanceOf(MemoryAdmissionError);
                refusals++;
              }
              made?.close();
              expect(charge.held).toBe(0);
              if (charge.refuseAt > 0) break;
              expect(made, `allocation ${String(refuseAt)} was refused`).toBeNull();
            }
          }
        }
      }
    }
    expect(refusals).toBeGreaterThan(0);
  });
});

describe("bounded ranking after a refused step", () => {
  for (const seed of SEEDS) {
    it(`keeps PostgreSQL's rows whatever allocation is refused (${String(seed)})`, () => {
      const random = mulberry32(seed);
      const int = (n: number) => Math.floor(random() * n);
      const pick = <T>(values: readonly T[]): T => values[int(values.length)] as T;
      for (const ranking of RANKINGS) {
        for (const k of [1, 2, 50, 64, 65, 100, 900]) {
          for (const wide of [false, true]) {
            reach.beginHistory();
            const parts = pick(k >= 900 ? [1, 2] : k === 1 ? [3, 40, 900] : [1, 5, 40]);
            const count = 2048 + int(wide ? 1500 : 6000);
            const span = pick([40, 3000, 1_000_000]);
            const falling = random() < 0.4;
            const plain = Array.from({ length: count }, (_, i): [number, number, number] => [
              int(parts),
              falling ? Math.floor(((count - i) * span) / count) : int(span),
              i,
            ]);
            // Past 2^53 a coefficient is kept exactly, in a separately charged entry per row.
            const types: PhysicalType[] = [INT, wide ? WIDE : INT, INT];
            const scale = 1_000_000_000_000_000n;
            const rows = plain.map(([p, key, id]): Row => [
              p,
              wide ? BigInt(key + 1) * 1000n * scale : key,
              id,
            ]);
            const label = `${ranking} k=${String(k)} wide=${String(wide)} parts=${String(parts)}`;
            const charge = new RefusingCharge();
            const topK = new GroupedTopK(types, [0], ASC, k, ranking, charge);
            try {
              for (const batch of batchesOf(types, rows, { batchRows: 2048 })) {
                // Arrays a refused batch grew stay grown, so granting one allocation more and
                // refusing the next walks through every one the batch makes. Exact decimals
                // allocate once a row and give it back: refuse a few at random instead.
                let step = 1;
                let before = -1;
                for (let attempt = 1; ; attempt++) {
                  const live = topK.liveRows;
                  const evicted = topK.evicted;
                  if (charge.held === before) step++;
                  before = charge.held;
                  charge.refuseAt = wide ? (attempt > 3 ? 0 : 1 + int(2200)) : step;
                  const added = topK.add(batch);
                  charge.refuseAt = 0;
                  if (added) break;
                  reach.reach(wide ? "exact decimal refused" : "integer batch refused");
                  if (live > 0) reach.reach("refused with rows held");
                  if (k > 256) reach.reach("buffered batch refused");
                  expect([topK.liveRows, topK.evicted], label).toEqual([live, evicted]);
                }
                if (topK.hasPendingFlushes) {
                  const job = topK.flushPendingJob(new Slice(Number.POSITIVE_INFINITY));
                  while (job.next().done !== true) {
                    // Runs to the end.
                  }
                }
                if (topK.canCompact && random() < 0.4) {
                  charge.refuseAt = random() < 0.3 ? 1 + int(4) : 0;
                  reach.reach(topK.compact() ? "compacted" : "compaction refused");
                  charge.refuseAt = 0;
                }
              }
              if (topK.evicted > 0) reach.reach("evicted");
              expect(actual(topK, plain, ranking), label).toEqual(expected(plain, ranking, k));
            } finally {
              topK.close();
            }
            expect(charge.held, label).toBe(0);
          }
        }
      }
    });
  }

  it("does not gather exact decimals from batches it refused", () => {
    for (const [ranking, k] of [
      ["row_number", 2000],
      ["rank", 2000],
      ["dense_rank", 2000],
      ["row_number", 50],
    ] as const) {
      const rows = Array.from({ length: 2000 }, (_, i): Row => [
        i % 40,
        BigInt(i + 1) * 1_000_000_000_000_000_000n,
        i,
      ]);
      const types = [INT, WIDE, INT];
      const [batch] = batchesOf(types, rows);
      if (batch === undefined) throw new Error("expected a batch");
      const charge = new RefusingCharge();
      const topK = new GroupedTopK(types, [0], ASC, k, ranking, charge);
      try {
        const held: number[] = [];
        for (let attempt = 0; attempt < 6; attempt++) {
          charge.refuseAt = 1500;
          expect(topK.add(batch)).toBe(false);
          held.push(charge.held);
        }
        // The first refusals may keep arrays that grew; what the rows held goes back each time.
        expect(held.slice(2), ranking).toEqual([held[2], held[2], held[2], held[2]]);
      } finally {
        topK.close();
      }
      expect(charge.held).toBe(0);
    }
  });

  it("keeps the k-th row when one batch fills a partition and tightens its own cut", () => {
    // k - 1 rows arrive, then row k, or a worse one and then row k: the cut the batch sets for itself must let row k
    // in. The batch is refused at each allocation and added again: a cut left behind by the
    // refused attempt would turn row k away.
    for (const ranking of RANKINGS) {
      for (const k of [65, 100, 1000]) {
        for (const last of [
          [k * 2 + 5, k * 2, k * 2 + 9],
          [k * 2, k * 2 + 9],
        ]) {
          const keys = [...Array.from({ length: k - 1 }, (_, i) => i * 2), ...last];
          const plain = keys.map((key, id): [number, number, number] => [0, key, id]);
          const [batch] = batchesOf([INT, INT, INT], plain);
          if (batch === undefined) throw new Error("expected a batch");
          const charge = new RefusingCharge();
          const topK = new GroupedTopK([INT, INT, INT], [0], ASC, k, ranking, charge);
          try {
            let refused = 0;
            charge.refuseAt = 1;
            while (!topK.add(batch)) {
              refused++;
              charge.refuseAt = 2;
            }
            charge.refuseAt = 0;
            expect(refused).toBeGreaterThan(1);
            expect(actual(topK, plain, ranking)).toEqual(expected(plain, ranking, k));
          } finally {
            topK.close();
          }
        }
      }
    }
  });
});

describe("switching between bounded ranking and sorted partitions", () => {
  const intBatches = (rows: readonly Row[]) => batchesOf([INT, INT, INT], rows);

  it("switches when the arrival order turns against it after many rejections", () => {
    const n = 100_000;
    // Rising (all rejected past k), then falling below everything kept (all admitted, evicting).
    const rows = Array.from({ length: n * 2 }, (_, i): Row => [
      i % 400,
      i < n ? 1_000_000 + i : 1_000_000 - i,
      i,
    ]);
    const topK = new GroupedTopK([INT, INT, INT], [0], ASC, 20, "row_number", new RefusingCharge());
    try {
      let switchedAt = -1;
      let seen = 0;
      for (const batch of intBatches(rows)) {
        expect(topK.add(batch)).toBe(true);
        seen += batch.length;
        if (seen % 8192 !== 0) continue;
        if (topK.shouldSwitchToGroupedRows(256 << 20, n * 2)) {
          switchedAt = seen;
          break;
        }
      }
      expect(switchedAt).toBeGreaterThan(n);
      expect(switchedAt).toBeLessThan(n + 50_000);
    } finally {
      topK.close();
    }
  });

  it("counts tied rows it must keep as part of the result", () => {
    const rows = Array.from({ length: 65_536 }, (_, i): Row => [0, i % 100, i]);
    const topK = new GroupedTopK(
      [INT, INT, INT],
      [0],
      ASC,
      100,
      "dense_rank",
      new RefusingCharge(),
    );
    try {
      for (const batch of intBatches(rows)) expect(topK.add(batch)).toBe(true);
      expect(topK.liveRows).toBe(65_536);
      expect(topK.shouldSwitchToGroupedRows(256 << 20, 200_000)).toBe(true);
    } finally {
      topK.close();
    }
  });

  /** Runs `ranking() <= k` over falling keys, which makes the operator switch while it reads. */
  async function falling(
    ranking: Ranking,
    checkpointable = false,
  ): Promise<{ rows: Row[]; plain: Array<[number, number, number]> }> {
    const plain = Array.from({ length: 40_000 }, (_, i): [number, number, number] => [
      i % 100,
      100_000 - i,
      i,
    ]);
    const types = [INT, INT, INT];
    const governor = new Governor(64 << 20);
    const grant = await governor.admit({
      label: "switching",
      minimumBytes: windowMinimumBytes(types),
      spillable: true,
    });
    const sink = new CollectSink();
    const operator = new WindowOperator(
      {
        types,
        partitionBy: [0],
        orderBy: ASC,
        functions: [{ fn: ranking, arg: null, frame: null, type: BIG }],
        topK: 20,
        roomBytes: 64 << 20,
        estimatedRows: plain.length,
        ...(checkpointable ? { checkpointable } : {}),
      },
      { grant, spill: new MemorySpillService(), queryId: 1, signal: new AbortController().signal },
      sink,
    );
    try {
      for (const batch of intBatches(plain)) {
        if (operator.push(batch) === "blocked") await operator.ready();
      }
      await operator.finish();
      await operator.closed;
    } finally {
      grant.close();
    }
    expect(governor.usedBytes).toBe(0);
    return { rows: sink.rows, plain };
  }

  const kept = (rows: readonly Row[], ranking: Ranking) =>
    rows
      .filter((row) => Number(row[3]) <= 20)
      .map(
        (row) =>
          `${String(row[0])}:${String(row[1])}:${String(row[3])}` +
          (ranking === "row_number" ? "" : `:${String(row[2])}`),
      )
      .sort();

  it("gives back everything a hand-over charged when it ends, not when the statement does", async () => {
    const lists = vi.spyOn(GroupedTopK.prototype, "liveRowIdsByChunkJob");
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
    const close = GroupedTopK.prototype.close;
    const left: number[] = [];
    const closed = vi.spyOn(GroupedTopK.prototype, "close").mockImplementation(function (
      this: GroupedTopK,
    ) {
      close.call(this);
      left.push(this.chargedBytes);
    });
    try {
      const { rows, plain } = await falling("row_number");
      expect(lists).toHaveBeenCalled();
      expect(kept(rows, "row_number")).toEqual(expected(plain, "row_number", 20));
      expect(left.length).toBeGreaterThan(0);
      expect(left.every((bytes) => bytes === 0)).toBe(true);
    } finally {
      closed.mockRestore();
      lists.mockRestore();
    }
  });

  for (const checkpointable of [false, true]) {
    for (const ranking of RANKINGS) {
      it(`survives a refused hand-over: ${ranking}, checkpointable=${String(checkpointable)}`, async () => {
        // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
        const add = GroupedRows.prototype.add;
        for (const failAt of [1, 2, 4]) {
          let calls = 0;
          let refused = 0;
          const spy = vi.spyOn(GroupedRows.prototype, "add").mockImplementation(function (
            this: GroupedRows,
            batch,
          ) {
            if (++calls === failAt) {
              refused++;
              return false;
            }
            return add.call(this, batch);
          });
          try {
            const { rows, plain } = await falling(ranking, checkpointable);
            expect(refused).toBe(1);
            expect(kept(rows, ranking)).toEqual(expected(plain, ranking, 20));
          } finally {
            spy.mockRestore();
          }
        }
      });
    }
  }
});
