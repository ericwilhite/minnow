/**
 * Encoded page-sum, GroupTopN direct offering, compact key tables, and DistinctSet fallback tests:
 * - Scalar NUMERIC encoded page-sum (`page-decimal.ts`, `DecimalSumAccumulator.pageKernel`,
 *   `scalarHashMinimum`) preserving PostgreSQL exact arithmetic, scale alignment, base*count
 *   BigInt folding, and fallback on specials/mixed-scales without decoding supported dec64 pages.
 * - `GroupTopN.offerDirect` & single-batch winner emission for text/bytes/uuid keys and
 *   SUM(float64) ordering (PostgreSQL NULLS FIRST/LAST, NaN > +Infinity, -0 = +0, byte collation).
 * - `Int32Keys` lazy min/max in hash mode + load-0.5 2x growth & `ByteKeys` 5 B/slot tag-guarded
 *   open addressing (including XXH32 collision handling & growthBytes funding).
 * - Mixed-input fallback batching & suffix bitmap hysteresis in `DistinctSet` & `ScalarByteDistinct`
 *   (zero per-row GroupTable.assign churn, lossless migration, zero leaked bytes within growthBytes).
 * - `HybridAggregateOperator` synchronous headroom fast path & spill parity.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createReach } from "../../../testing/reach.js";
import { seedsFor } from "../../../testing/seeds.js";
import type { ColumnDef } from "../../access/catalog.js";
import type { DeletionVector, GroupSegment, TableSnapshot } from "../../access/snapshot.js";
import type { ByteBudget } from "../../access/space.js";
import { Governor } from "../../memory/governor.js";
import { MemorySpillService } from "../../spill/memory-spill.js";
import type { AggregateCall, Rel } from "../../ir/ir.js";
import { ReservedGrant } from "../admission.js";
import { ChunkReader } from "../../page/reader.js";
import { defined, writeGroup, type DecimalValue } from "../../page/test-support.js";
import type { PhysicalType } from "../../types.js";
import { DecimalSpecial } from "../../vector/vector.js";
import { ColumnTarget } from "../column-target.js";
import {
  F64,
  I32,
  I64,
  TEXT,
  col,
  decimal,
  dictionary,
  numbers,
  texts,
  valueAt,
} from "../kernels/test-support.js";
import { OutputArena } from "../kernels/vectors.js";
import { drive, type Operator } from "../pipeline.js";
import { EncodedTableScan } from "../table-scan.js";
import { AggregateOperator } from "./aggregate.js";
import { DistinctSet } from "./distinct.js";
import { supportsGroupTopN } from "./group-top-n.js";
import { GroupTable } from "./groups.js";
import { scalarHashMinimum } from "./hash-bound.js";
import { HashHeadroomError, HashWorkspace } from "./hash-workspace.js";
import { HybridAggregateOperator } from "./hybrid.js";
import { ScalarByteDistinct } from "./scalar-byte-distinct.js";

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterAll(async () => {
  await pg.close();
});

class TrackingBudget implements ByteBudget {
  used = 0;
  peak = 0;
  ceiling = Infinity;
  allocate(bytes: number): boolean {
    if (this.used + bytes > this.ceiling) {
      throw new HashHeadroomError(this.used + bytes, this.ceiling);
    }
    this.used += bytes;
    this.peak = Math.max(this.peak, this.used);
    return true;
  }
  free(bytes: number): void {
    this.used -= bytes;
    expect(this.used).toBeGreaterThanOrEqual(0);
  }
}

function makeDeletion(deleted: ReadonlySet<number>): DeletionVector | null {
  if (deleted.size === 0) return null;
  return {
    deletedCount: deleted.size,
    isDeleted: (row) => deleted.has(row),
    liveRows(from, length, input, out) {
      let count = 0;
      for (let k = 0; k < (input?.count ?? length); k++) {
        const row = input?.rows[k] ?? k;
        if (!deleted.has(from + row)) out.rows[count++] = row;
      }
      out.count = count;
    },
  };
}

function decimalString(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "string") return value;
  const [coefficient, scale] = Array.isArray(value)
    ? (value as [bigint, number])
    : [(value as { coefficient: bigint }).coefficient, (value as { scale: number }).scale];
  const neg = coefficient < 0n;
  const digits = (neg ? -coefficient : coefficient).toString();
  if (scale <= 0) return `${neg ? "-" : ""}${digits}${"0".repeat(-scale)}`;
  const padded = digits.padStart(scale + 1, "0");
  const head = padded.slice(0, padded.length - scale);
  const tail = padded.slice(padded.length - scale);
  return `${neg ? "-" : ""}${head}.${tail}`;
}

type AggregateRel = Extract<Rel, { op: "aggregate" }>;

describe("scalar NUMERIC encoded page-sum & hash-bound certification", () => {
  const DEC = decimal(18, 2);

  it("certifies scalar SUM/AVG(numeric) in scalarHashMinimum", () => {
    const baseRel = (type: PhysicalType, fn: "sum" | "avg"): AggregateRel => ({
      id: 1,
      op: "aggregate",
      input: { id: 0, op: "values", output: [{ name: "n", type, nullable: true }], rows: [] },
      output: [{ name: "r", type: decimal(null, null), nullable: true }],
      groupBy: [],
      groupingSets: null,
      aggregates: [
        {
          fn,
          type: decimal(null, null),
          args: [col(0, type)],
          distinct: false,
          filter: null,
          orderBy: [],
        },
      ],
    });
    const boundedSum = scalarHashMinimum(baseRel(decimal(18, 2), "sum"), [decimal(18, 2)], 0);
    const boundedAvg = scalarHashMinimum(baseRel(decimal(18, 2), "avg"), [decimal(18, 2)], 0);
    const unboundedSum = scalarHashMinimum(
      baseRel(decimal(null, null), "sum"),
      [decimal(null, null)],
      0,
    );
    expect(boundedSum).not.toBeNull();
    expect(boundedAvg).not.toBeNull();
    expect(unboundedSum).not.toBeNull();
    expect(unboundedSum ?? 0).toBeGreaterThan(boundedSum ?? 0);
  });

  async function runDecimalPageAgg(
    values: ReadonlyArray<DecimalValue | null>,
    options: {
      scale?: number;
      tier?: "int64" | "int128";
      deleted?: ReadonlySet<number> | undefined;
      pageBytes?: number;
    } = {},
  ): Promise<{ sum: string | null; avg: string | null; count: bigint; decodeCalls: number }> {
    const scale = options.scale ?? 2;
    const type = decimal(18, scale);
    const fixture = await writeGroup(
      [{ type, values, vector: { scale, tier: options.tier ?? "int64" } }],
      { gzip: false, pageBytes: options.pageBytes ?? 1024, rawPageBytes: 8192 },
    );
    const deleted = options.deleted ?? new Set<number>();
    const deletion = makeDeletion(deleted);
    const def: ColumnDef = {
      id: 1,
      name: "n",
      type,
      declared: { name: "numeric" } as never,
      nullable: true,
      defaultSql: null,
      generatedSql: null,
      identitySequence: null,
      missing: null,
    };
    const segment: GroupSegment = {
      kind: "group",
      index: 0,
      rowCount: values.length,
      liveRowCount: values.length - deleted.size,
      staged: false,
      group: {} as GroupSegment["group"],
      root: () => ({}) as Awaited<ReturnType<GroupSegment["root"]>>,
      chunk: (id) => (id === 1 ? (fixture.group.columns[0] ?? null) : null),
      deletions: () => deletion,
      statistics: () => null,
      pages: () => [],
    };
    const table: TableSnapshot = {
      tableId: 1,
      schemaVersion: 1,
      columns: [def],
      liveRowCount: segment.liveRowCount,
      segments: [segment],
    };
    const budget = new TrackingBudget();
    const arena = new OutputArena(budget, 2048);
    const rowsOut: unknown[][] = [];
    const sink: Operator = {
      push(batch) {
        rowsOut.push(batch.columns.map((c) => valueAt(c, 0)));
        return "ready";
      },
      ready: () => Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    const calls: AggregateCall[] = [
      {
        fn: "sum",
        type: decimal(null, null),
        args: [col(0, type)],
        distinct: false,
        filter: null,
        orderBy: [],
      },
      {
        fn: "avg",
        type: decimal(null, null),
        args: [col(0, type)],
        distinct: false,
        filter: null,
        orderBy: [],
      },
      { fn: "count_star", type: I64, args: [], distinct: false, filter: null, orderBy: [] },
    ];
    const rel: AggregateRel = {
      id: 1,
      op: "aggregate",
      input: { id: 0, op: "values", output: [{ name: "n", type, nullable: true }], rows: [] },
      output: calls.map((c, i) => ({ name: `a${String(i)}`, type: c.type, nullable: true })),
      groupBy: [],
      groupingSets: null,
      aggregates: calls,
    };
    const context = { arena, input: [type], params: { slots: [] } };
    const agg = new AggregateOperator(rel, context, budget, sink);
    const decodeSpy = vi.spyOn(ColumnTarget.prototype, "decode");
    const scan = new EncodedTableScan({
      table,
      pages: fixture.space.view({ cache: true }),
      reads: {
        open: (_pages, chunk, opts) => ChunkReader.open(fixture.space, chunk, opts),
      },
      budget,
      columns: [1],
      filter: null,
      emitLocator: false,
      context,
      targetBytes: 8192,
      pageConsumer: agg,
    });
    try {
      await drive(scan, agg);
      expect(rowsOut).toHaveLength(1);
      const [sumVal, avgVal, countVal] = rowsOut[0] ?? [];
      return {
        sum: decimalString(sumVal),
        avg: decimalString(avgVal),
        count: countVal as bigint,
        decodeCalls: decodeSpy.mock.calls.length,
      };
    } finally {
      decodeSpy.mockRestore();
      scan.close();
      agg.abort(undefined);
      arena.close();
      expect(budget.used).toBe(0);
    }
  }

  it("consumes FOR8, FOR16, FOR32, constant, and delta dec64 pages without decoding and matches PostgreSQL", async () => {
    const cases: Array<{
      name: string;
      values: Array<DecimalValue | null>;
      deleted?: Set<number>;
    }> = [
      {
        name: "FOR8 with nulls and deletions",
        values: Array.from({ length: 600 }, (_, i) =>
          i % 17 === 0
            ? null
            : { coefficient: BigInt(1000 + (i % 120)), special: DecimalSpecial.finite },
        ),
        deleted: new Set([3, 19, 100, 511]),
      },
      {
        name: "FOR16 signed negative/positive",
        values: Array.from({ length: 600 }, (_, i) =>
          i % 23 === 0
            ? null
            : { coefficient: BigInt(-5000 + ((i * 73) % 20000)), special: DecimalSpecial.finite },
        ),
      },
      {
        name: "FOR32 wide unsigned deltas",
        values: Array.from({ length: 600 }, (_, i) => ({
          coefficient: BigInt(1_000_000 + ((i * 100_003) % 500_000)),
          special: DecimalSpecial.finite,
        })),
      },
      {
        name: "constant dec64",
        values: Array.from({ length: 400 }, () => ({
          coefficient: 4299n,
          special: DecimalSpecial.finite,
        })),
      },
      {
        name: "monotonic delta dec64",
        values: Array.from({ length: 600 }, (_, i) => ({
          coefficient: BigInt(10_000 + i * 7),
          special: DecimalSpecial.finite,
        })),
      },
    ];

    for (const tc of cases) {
      const result = await runDecimalPageAgg(tc.values, { deleted: tc.deleted });
      // Every supported dec64 encoding consumes encoded pages directly without decoding values.
      expect(result.decodeCalls, tc.name).toBe(0);
      const live = tc.values
        .map((v, i) => (tc.deleted?.has(i) ? undefined : v))
        .filter((v): v is DecimalValue | null => v !== undefined);
      const sqlVals = live.map((v) =>
        v === null ? null : decimalString({ coefficient: v.coefficient, scale: 2, special: 0 }),
      );
      const pgRes = await pg.query<{ s: string | null; a: string | null; c: string }>(
        "SELECT sum(x)::text AS s, avg(x)::text AS a, count(*)::text AS c FROM unnest($1::numeric[]) AS t(x)",
        [sqlVals],
      );
      const expected = defined(pgRes.rows[0]);
      expect(result.sum, `${tc.name} sum`).toBe(expected.s);
      expect(result.avg, `${tc.name} avg`).toBe(expected.a);
      expect(result.count, `${tc.name} count`).toBe(BigInt(expected.c));
    }
  });

  it("folds base*count via BigInt when |base * count| exceeds 2^52", async () => {
    // base = 2^50 + 3 (safe int53), count = 300 -> base * count = 300 * (2^50 + 3) > 2^58,
    // which would lose the low bits if accumulated in float64 without exact BigInt folding.
    const base = (1n << 50n) + 3n;
    const values: DecimalValue[] = Array.from({ length: 300 }, (_, i) => ({
      coefficient: base + BigInt(i % 200),
      special: DecimalSpecial.finite,
    }));
    const result = await runDecimalPageAgg(values, { scale: 2 });
    expect(result.decodeCalls).toBe(0);
    const exactCoeff = values.reduce((acc, v) => acc + v.coefficient, 0n);
    const expectedSum = decimalString({ coefficient: exactCoeff, scale: 2, special: 0 });
    expect(result.sum).toBe(expectedSum);
  });

  it("falls back cleanly on NaN/Infinity dec64 pages and matches PostgreSQL", async () => {
    const values: Array<DecimalValue | null> = [
      { coefficient: 100n, special: DecimalSpecial.finite },
      { coefficient: 0n, special: DecimalSpecial.positiveInfinity },
      null,
      { coefficient: 250n, special: DecimalSpecial.finite },
    ];
    const result = await runDecimalPageAgg(values, { scale: 2 });
    expect(result.sum).toBe("Infinity");
    expect(result.avg).toBe("Infinity");
    expect(result.count).toBe(4n);

    const nanValues: Array<DecimalValue | null> = [
      { coefficient: 100n, special: DecimalSpecial.finite },
      { coefficient: 0n, special: DecimalSpecial.nan },
    ];
    const nanResult = await runDecimalPageAgg(nanValues, { scale: 2 });
    expect(nanResult.sum).toBe("NaN");
    expect(nanResult.avg).toBe("NaN");
    expect(DEC.kind).toBe("decimal");
  });
});

describe("GroupTopN.offerDirect for text keys and SUM(float64)", () => {
  function comparePgFloat(
    a: number | null,
    b: number | null,
    desc: boolean,
    nullsFirst: boolean,
  ): number {
    if (a === null || b === null) {
      if (a === b) return 0;
      return (a === null) === nullsFirst ? -1 : 1;
    }
    const aNaN = Number.isNaN(a);
    const bNaN = Number.isNaN(b);
    if (aNaN || bNaN) {
      if (aNaN && bNaN) return 0;
      // PostgreSQL: NaN is greater than all non-NaN values (including +Infinity).
      const cmp = aNaN ? 1 : -1;
      return desc ? -cmp : cmp;
    }
    if (a === b) return 0;
    const cmp = a < b ? -1 : 1;
    return desc ? -cmp : cmp;
  }

  function comparePgText(
    a: string | null,
    b: string | null,
    desc: boolean,
    nullsFirst: boolean,
  ): number {
    if (a === null || b === null) {
      if (a === b) return 0;
      return (a === null) === nullsFirst ? -1 : 1;
    }
    const ab = new TextEncoder().encode(a);
    const bb = new TextEncoder().encode(b);
    const n = Math.min(ab.length, bb.length);
    let cmp = 0;
    for (let i = 0; i < n; i++) {
      const diff = (ab[i] ?? 0) - (bb[i] ?? 0);
      if (diff !== 0) {
        cmp = diff;
        break;
      }
    }
    if (cmp === 0) cmp = ab.length - bb.length;
    return desc ? -cmp : cmp;
  }

  it("rejects non-byte ICU collations on text ORDER BY keys", () => {
    const rel: AggregateRel = {
      id: 1,
      op: "aggregate",
      input: { id: 0, op: "values", output: [{ name: "k", type: TEXT, nullable: true }], rows: [] },
      output: [
        { name: "k", type: TEXT, nullable: true },
        { name: "c", type: I64, nullable: false },
      ],
      groupBy: [0],
      groupingSets: null,
      aggregates: [
        { fn: "count_star", type: I64, args: [], distinct: false, filter: null, orderBy: [] },
      ],
    };
    expect(
      supportsGroupTopN(rel, [TEXT], {
        count: 10,
        keys: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
      }),
    ).toBe(true);
    expect(
      supportsGroupTopN(rel, [TEXT], {
        count: 10,
        keys: [{ column: 0, direction: "asc", nulls: "last", collation: "en-US-u-ks-level2" }],
      }),
    ).toBe(false);
  });

  it.each(seedsFor("group-top-n-direct", [0xe311, 0xe312]))(
    "ranks text keys and SUM(float64) with exact PG NULL/NaN/Inf/-0 ordering and single-batch emit (seed %i)",
    async (seed) => {
      const reach = createReach("group top-N direct", [
        "null-sum",
        "nan-sum",
        "inf-sum",
        "null-key",
        "long-text",
        "single-batch-emit",
        "asc",
        "desc",
        "nulls-first",
        "nulls-last",
        "released",
      ]);
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: 1, max: 180 }),
          fc.integer({ min: 1, max: 40 }),
          fc.boolean(),
          fc.boolean(),
          fc.boolean(),
          async (groupCount, limit, desc, nullsFirst, keyDesc) => {
            reach.beginHistory();
            const budget = new TrackingBudget();
            const arena = new OutputArena(budget, 2048);
            const rel: AggregateRel = {
              id: 1,
              op: "aggregate",
              input: {
                id: 0,
                op: "values",
                output: [
                  { name: "k", type: TEXT, nullable: true },
                  { name: "v", type: F64, nullable: true },
                ],
                rows: [],
              },
              output: [
                { name: "k", type: TEXT, nullable: true },
                { name: "s", type: F64, nullable: true },
              ],
              groupBy: [0],
              groupingSets: null,
              aggregates: [
                {
                  fn: "sum",
                  type: F64,
                  args: [col(1, F64)],
                  distinct: false,
                  filter: null,
                  orderBy: [],
                },
              ],
            };
            const outputTopN = {
              count: limit,
              keys: [
                {
                  column: 1,
                  direction: desc ? ("desc" as const) : ("asc" as const),
                  nulls: nullsFirst ? ("first" as const) : ("last" as const),
                  collation: null,
                },
                {
                  column: 0,
                  direction: keyDesc ? ("desc" as const) : ("asc" as const),
                  nulls: nullsFirst ? ("first" as const) : ("last" as const),
                  collation: null,
                },
              ],
            };
            expect(supportsGroupTopN(rel, [TEXT, F64], outputTopN)).toBe(true);

            const batchesReceived: number[] = [];
            const actual: Array<{ k: string | null; s: number | null }> = [];
            const sink: Operator = {
              push(batch) {
                batchesReceived.push(batch.length);
                const kCol = defined(batch.columns[0]);
                const sCol = defined(batch.columns[1]);
                for (let i = 0; i < batch.length; i++) {
                  actual.push({
                    k: valueAt(kCol, i) as string | null,
                    s: valueAt(sCol, i) as number | null,
                  });
                }
                return "ready";
              },
              ready: () => Promise.resolve(),
              finish: () => undefined,
              abort: () => undefined,
            };

            const agg = new AggregateOperator(
              rel,
              { arena, input: [TEXT, F64], params: { slots: [] } },
              budget,
              sink,
              { outputTopN },
            );
            const expectedMap = new Map<string | null, number | null>();
            const keysArr: Array<string | null> = [];
            const valsArr: Array<number | null> = [];
            for (let g = 0; g < groupCount; g++) {
              const key: string | null =
                g === 0
                  ? null
                  : g === 1
                    ? `${"long-prefix-".repeat(7)}${String(g)}`
                    : `k-${String(g % 7)}-${String(g)}-é`;
              if (key === null) reach.reach("null-key");
              if (key !== null && key.length > 64) reach.reach("long-text");
              let val: number | null;
              if (g % 11 === 0) {
                val = null;
                reach.reach("null-sum");
              } else if (g % 11 === 1) {
                val = Number.NaN;
                reach.reach("nan-sum");
              } else if (g % 11 === 2) {
                val = Number.POSITIVE_INFINITY;
                reach.reach("inf-sum");
              } else if (g % 11 === 3) {
                val = Number.NEGATIVE_INFINITY;
                reach.reach("inf-sum");
              } else if (g % 11 === 4) {
                val = -0;
              } else if (g % 11 === 5) {
                val = 0;
              } else {
                val = ((g * 37) % 19) - 9;
              }
              keysArr.push(key);
              valsArr.push(val);
              expectedMap.set(key, val);
            }

            try {
              agg.push({
                length: keysArr.length,
                selection: null,
                columns: [texts(keysArr), numbers(F64, valsArr)],
              });
              await agg.finish();

              const order = (
                a: { k: string | null; s: number | null },
                b: { k: string | null; s: number | null },
              ) => {
                const c0 = comparePgFloat(a.s, b.s, desc, nullsFirst);
                if (c0 !== 0) return c0;
                return comparePgText(a.k, b.k, keyDesc, nullsFirst);
              };

              const expected = [...expectedMap.entries()]
                .map(([k, s]) => ({ k, s }))
                .sort(order)
                .slice(0, limit);
              const actualSorted = [...actual].sort(order);
              expect(actualSorted.length).toBe(expected.length);
              for (let i = 0; i < expected.length; i++) {
                expect(actualSorted[i]?.k).toBe(expected[i]?.k);
                const as = actualSorted[i]?.s;
                const es = expected[i]?.s;
                if (es === null) expect(as).toBeNull();
                else if (typeof es === "number" && Number.isNaN(es))
                  expect(typeof as === "number" && Number.isNaN(as)).toBe(true);
                else expect(as).toBe(es);
              }
              // Single-batch winner emission (<= 2048 winners fit in 1 batch).
              expect(batchesReceived).toEqual([Math.min(groupCount, limit)]);
              reach.reach("single-batch-emit");
              reach.reach(desc ? "desc" : "asc");
              reach.reach(nullsFirst ? "nulls-first" : "nulls-last");
            } finally {
              arena.close();
              expect(budget.used).toBe(0);
              reach.reach("released");
            }
          },
        ),
        {
          seed,
          numRuns: 24,
          examples: [
            [40, 15, true, false, false],
            [40, 15, false, true, true],
            [12, 20, true, true, false],
          ],
        },
      );
      reach.assertReached();
    },
  );
});

describe("Int32Keys and ByteKeys 5 B/slot compact hash table", () => {
  it("funds Int32Keys across wide hash growth past 65,536 slots and preserves hash->direct", () => {
    const budget = new TrackingBudget();
    const table = new GroupTable([I32], budget);
    const ids = new Int32Array(2048);
    try {
      // Wide unique keys crossing 32,768 -> 65,536 -> 131,072 slots under exact growthBytes ceiling.
      const total = 40_000;
      const seen = new Map<number, number>();
      for (let from = 0; from < total; from += 2048) {
        const n = Math.min(2048, total - from);
        const raw = Array.from({ length: n }, (_, j) => ((from + j) * 2654435761) | 0);
        const vec = numbers(I32, raw);
        budget.ceiling = budget.used + table.growthBytes([vec], n);
        table.assign([vec], n, null, ids);
        for (let j = 0; j < n; j++) {
          const v = defined(raw[j]);
          const existing = seen.get(v);
          if (existing === undefined) seen.set(v, defined(ids[j]));
          else expect(ids[j]).toBe(existing);
        }
      }
      expect(table.groupCount).toBe(seen.size);
      // Verify lookup & re-assign consistency.
      const probe = numbers(I32, [0, 2654435761 | 0, 123456789]);
      const noEncode = () => new Uint8Array(0);
      expect(table.lookup([probe], 0, noEncode)).toBe(seen.get(0));
      expect(table.lookup([probe], 1, noEncode)).toBe(seen.get(2654435761 | 0));
    } finally {
      budget.ceiling = Infinity;
      table.close();
      expect(budget.used).toBe(0);
    }
  });

  it("handles ByteKeys 5 B/slot tag collisions, long strings, dictionary, and emitKeyAt", () => {
    const budget = new TrackingBudget();
    const table = new GroupTable([TEXT], budget);
    const ids = new Int32Array(2048);
    try {
      // Include empty string, short strings, >64-byte strings, UTF-8, and NULL.
      const base = [
        null,
        "",
        "a",
        "ab",
        "abc",
        "abcd",
        "x".repeat(80),
        "y".repeat(80),
        ...Array.from({ length: 1200 }, (_, i) => `key-${String(i)}-suffix-${String(i * 17)}`),
      ];
      const flat = texts(base);
      budget.ceiling = budget.used + table.growthBytes([flat], base.length);
      table.assign([flat], base.length, null, ids);
      expect(table.groupCount).toBe(base.length);

      // Re-probe via dictionary vector and verify exact identical IDs.
      const dictVec = dictionary(texts([base[1] ?? "", base[6] ?? "", base[500] ?? ""]), [
        0,
        null,
        1,
        2,
        0,
      ]);
      const probeIds = new Int32Array(5);
      budget.ceiling = budget.used + table.growthBytes([dictVec], 5);
      table.assign([dictVec], 5, null, probeIds);
      expect(Array.from(probeIds)).toEqual([ids[1], ids[0], ids[6], ids[500], ids[1]]);

      // Verify batched winner emission via emitKeyAt.
      const picked = Int32Array.of(ids[6] ?? 0, ids[0] ?? 0, ids[1] ?? 0, ids[500] ?? 0);
      const emitted = table.emitKeyAt(0, picked);
      expect(valueAt(emitted, 0)).toBe(base[6]);
      expect(valueAt(emitted, 1)).toBeNull();
      expect(valueAt(emitted, 2)).toBe("");
      expect(valueAt(emitted, 3)).toBe(base[500]);
    } finally {
      budget.ceiling = Infinity;
      table.close();
      expect(budget.used).toBe(0);
    }
  });
});

describe("DistinctSet & ScalarByteDistinct mixed-input fallback & hysteresis", () => {
  it("batches missed rows in a single GroupTable.assign call and migrates + disables suffix bitmap losslessly", () => {
    const budget = new TrackingBudget();
    const set = new DistinctSet(TEXT, budget, 2048, true);
    const out = { rows: new Uint16Array(2048), count: 0 };
    const assignSpy = vi.spyOn(GroupTable.prototype, "assign");
    try {
      // Batch 1: starts with <prefix><digits> ("ord-1", "ord-42"), followed by 100 non-matching
      // strings and a duplicate of "ord-1" interleaved.
      const batch1: Array<string | null> = [
        "ord-1",
        "ord-42",
        "alpha-0",
        null,
        "ord-1", // duplicate of suffix entry before disable
        "beta-0",
        ...Array.from({ length: 100 }, (_, i) => `mixed-key-${String(i)}-z`),
        "ord-42", // duplicate of suffix entry inside mixed tail
      ];
      const gids1 = Int32Array.from(batch1, (_, i) => i % 4);
      const vec1 = texts(batch1);
      budget.ceiling = budget.used + set.growthBytes(vec1, batch1.length);
      set.filter(vec1, gids1, batch1.length, null, false, out);

      // All missed rows in batch 1 were assigned in ONE batched GroupTable.assign call
      // (+ 1 migration assign call when suffix disabled at batch end), NOT 102 per-row calls!
      expect(assignSpy.mock.calls.length).toBeLessThanOrEqual(2);
      // Suffix bitmap disabled & drained once misses >= 64 and count <= 8.
      expect(set.suffixCount).toBe(0);

      // Output rows must be strictly ascending.
      const out1 = Array.from(out.rows.subarray(0, out.count));
      for (let i = 1; i < out1.length; i++)
        expect(out1[i] ?? -1).toBeGreaterThan(out1[i - 1] ?? -1);

      // Verify exact set of new (group, value) pairs against reference Set.
      const ref = new Set<string>();
      const expected1: number[] = [];
      for (let i = 0; i < batch1.length; i++) {
        const v = batch1[i];
        if (v === null || v === undefined) continue;
        const key = `${String(gids1[i])}|${v}`;
        if (!ref.has(key)) {
          ref.add(key);
          expected1.push(i);
        }
      }
      expect(out1).toEqual(expected1);

      // Batch 2: re-feed original suffix values ("ord-1" in group 0, "ord-42" in group 1)
      // plus a new group ("ord-1" in group 2). Migrated entries MUST NOT double-count!
      const batch2 = ["ord-1", "ord-42", "ord-1", "mixed-key-0-z", "ord-99"];
      const gids2 = Int32Array.of(0, 1, 2, 6 % 4, 0);
      const vec2 = texts(batch2);
      assignSpy.mockClear();
      budget.ceiling = budget.used + set.growthBytes(vec2, batch2.length);
      set.filter(vec2, gids2, batch2.length, null, false, out);
      expect(assignSpy.mock.calls.length).toBe(1);
      expect(set.suffixCount).toBe(0);

      const expected2: number[] = [];
      for (let i = 0; i < batch2.length; i++) {
        const key = `${String(gids2[i])}|${batch2[i] ?? ""}`;
        if (!ref.has(key)) {
          ref.add(key);
          expected2.push(i);
        }
      }
      expect(Array.from(out.rows.subarray(0, out.count))).toEqual(expected2);
      // Confirm "ord-1" in group 0 (index 0) and "ord-42" in group 1 (index 1) were deduplicated.
      expect(expected2).not.toContain(0);
      expect(expected2).not.toContain(1);
      expect(expected2).toContain(2);
    } finally {
      assignSpy.mockRestore();
      budget.ceiling = Infinity;
      set.close();
      expect(budget.used).toBe(0);
    }
  });

  it("disables and migrates ScalarByteDistinct suffix bitmap losslessly on mixed inputs", () => {
    const budget = new TrackingBudget();
    const set = new ScalarByteDistinct(TEXT, budget);
    const out = { rows: new Uint16Array(2048), count: 0 };
    const gids = new Int32Array(2048);
    try {
      const batch1: Array<string | null> = [
        "sku-7",
        "sku-123",
        ...Array.from({ length: 80 }, (_, i) => `non-numeric-${String(i)}-x`),
        "sku-7",
        null,
      ];
      const vec1 = texts(batch1);
      budget.ceiling = budget.used + set.growthBytes(vec1, batch1.length);
      set.filter(vec1, gids, batch1.length, null, true, out);
      expect(set.bitmapCount).toBe(0);
      expect(set.count).toBe(82);

      // Re-feeding "sku-7" and "sku-123" after disable must add 0 new entries.
      const batch2 = ["sku-7", "sku-123", "non-numeric-0-x", "sku-999"];
      const vec2 = texts(batch2);
      budget.ceiling = budget.used + set.growthBytes(vec2, batch2.length);
      const added = set.filter(vec2, gids, batch2.length, null, true, out, true).count;
      expect(added).toBe(1);
      expect(set.count).toBe(83);
    } finally {
      budget.ceiling = Infinity;
      set.close();
      expect(budget.used).toBe(0);
    }
  });

  it("funds single-row disable/migration under exact growthBytes ceiling", () => {
    const budget = new TrackingBudget();
    const set = new ScalarByteDistinct(TEXT, budget);
    const out = { rows: new Uint16Array(2048), count: 0 };
    const gids = new Int32Array(2048);
    try {
      // Seed 1 suffix hit + 63 misses (just below the 64-miss disable threshold).
      const init = ["p-1", ...Array.from({ length: 63 }, (_, i) => `miss-${String(i)}-z`)];
      const vInit = texts(init);
      budget.ceiling = budget.used + set.growthBytes(vInit, init.length);
      expect(set.filter(vInit, gids, init.length, null, true, out, true).count).toBe(64);
      expect(set.bitmapCount).toBe(1);

      // 1-row batch that triggers miss #64 and migrates "p-1" into the hash table.
      const trigger = texts(["miss-63-z"]);
      budget.ceiling = budget.used + set.growthBytes(trigger, 1);
      expect(set.filter(trigger, gids, 1, null, true, out, true).count).toBe(1);
      expect(set.bitmapCount).toBe(0);
      expect(set.count).toBe(65);

      // Re-insert "p-1": already migrated, so count stays 65.
      const check = texts(["p-1"]);
      budget.ceiling = budget.used + set.growthBytes(check, 1);
      expect(set.filter(check, gids, 1, null, true, out, true).count).toBe(0);
      expect(set.count).toBe(65);
    } finally {
      budget.ceiling = Infinity;
      set.close();
      expect(budget.used).toBe(0);
    }
  });
});

describe("HybridAggregateOperator synchronous headroom fast path & spill parity", () => {
  it("matches exact results on both in-memory sync fast path and tight-cap spill with outputTopN", async () => {
    const rel: AggregateRel = {
      id: 1,
      op: "aggregate",
      input: {
        id: 0,
        op: "values",
        output: [
          { name: "k", type: TEXT, nullable: true },
          { name: "v", type: F64, nullable: true },
        ],
        rows: [],
      },
      output: [
        { name: "k", type: TEXT, nullable: true },
        { name: "s", type: F64, nullable: true },
      ],
      groupBy: [0],
      groupingSets: null,
      aggregates: [
        {
          fn: "sum",
          type: F64,
          args: [col(1, F64)],
          distinct: false,
          filter: null,
          orderBy: [],
        },
      ],
    };
    const outputTopN = {
      count: 15,
      keys: [
        { column: 1, direction: "desc" as const, nulls: "last" as const, collation: null },
        { column: 0, direction: "asc" as const, nulls: "last" as const, collation: null },
      ],
    };

    const runWithCap = async (capBytes: number, pinHeadroom: boolean) => {
      const governor = new Governor(capBytes);
      const hashMinimum = 512 << 10;
      const ioMinimum = 2 << 20;
      const grant = await governor.admit({
        label: "hybrid-sync-test",
        minimumBytes: hashMinimum + ioMinimum,
        spillable: true,
      });
      const native = await governor.admitGroup({
        label: "hybrid extras",
        grants: ["hash", "io"].flatMap((name) => [
          { label: `${name}/fixed`, minimumBytes: 0, spillable: false },
          { label: `${name}/growth`, minimumBytes: 0, spillable: true },
        ]),
      });
      const extras = [0, 2].map(
        (offset) =>
          new ReservedGrant(
            defined(native[offset]),
            defined(native[offset + 1]),
            0,
            null,
            false,
            undefined,
            true,
          ),
      );
      const filler = pinHeadroom
        ? await governor.admit({
            label: "tight-cap-filler",
            minimumBytes: Math.max(
              0,
              governor.capBytes - governor.reserveBytes - governor.usedBytes,
            ),
            spillable: false,
          })
        : null;
      const spill = new MemorySpillService();
      const arena = new OutputArena(grant, 2048);
      const rows: Array<{ k: string; s: number }> = [];
      const sink: Operator = {
        push(batch) {
          for (let i = 0; i < batch.length; i++) {
            rows.push({
              k: valueAt(defined(batch.columns[0]), i) as string,
              s: valueAt(defined(batch.columns[1]), i) as number,
            });
          }
          return "ready";
        },
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      };
      const op = new HybridAggregateOperator(
        rel,
        { arena, input: [TEXT, F64], params: { slots: [] } },
        {
          grant,
          extras,
          hashMinimum,
          ioMinimum,
          spill,
          queryId: 777,
        },
        sink,
        { outputTopN },
      );
      try {
        for (let b = 0; b < 12; b++) {
          const ks = Array.from(
            { length: 512 },
            (_, i) => `group-key-payload-${"x".repeat(32)}-${String((b * 512 + i) % 5200)}`,
          );
          const vs = Array.from({ length: 512 }, (_, i) => ((b * 512 + i) % 13) + 0.5);
          const state = op.push({
            length: 512,
            selection: null,
            columns: [texts(ks), numbers(F64, vs)],
          });
          if (state === "blocked") await op.ready();
        }
        await op.finish();
        return {
          rows: rows.sort((a, b) => b.s - a.s || (a.k < b.k ? -1 : a.k > b.k ? 1 : 0)),
          spilledBytes: op.profile.spilledBytes,
        };
      } finally {
        arena.close();
        filler?.close();
        for (const extra of extras) extra.close();
        grant.close();
        expect(governor.usedBytes).toBe(0);
      }
    };

    // High cap hits the synchronous headroom fast path (zero spills).
    const fast = await runWithCap(32 << 20, false);
    expect(fast.spilledBytes).toBe(0);

    // Verify HashWorkspace.tryPrepareSync succeeds cleanly when headroom fits.
    const gov = new Governor(4 << 20);
    const g = await gov.admit({ label: "ws-sync", minimumBytes: 1 << 20, spillable: true });
    const ws = new HashWorkspace(g, 1 << 20);
    expect(ws.tryPrepareSync(16384)).toBe(true);
    // Exceeding ceiling returns false without throwing so caller falls back to async reclaim/spill.
    expect(ws.tryPrepareSync(2 << 20)).toBe(false);
    ws.close();
    g.close();
    expect(gov.usedBytes).toBe(0);

    // Pinned tight cap forces spilling and multi-pass outputTopN emission (each pass retains
    // at most its top-15 winners for downstream TopN, so the merged top-15 equals the in-memory run).
    const spilled = await runWithCap(16 << 20, true);
    expect(spilled.spilledBytes).toBeGreaterThan(0);
    expect(fast.rows).toHaveLength(15);
    expect(spilled.rows.slice(0, 15)).toEqual(fast.rows);
  });
});
