/**
 * Correctness, PGlite oracle, memory-accounting, and edge-case coverage for encoded-scan and
 * grouped-aggregate fast paths:
 * - EncodedTableScan synchronous cached dense consumption & contiguous page reduction
 * - ByteKeys low-cardinality flat matcher (`#flatSmall`), 2-key dictionary tuple lookup
 *   (`dictionaries2`), `#translatedCount` O(1) dictionary translation, and Int32Keys single-pass
 *   direct lookup (`#assignDirectFast`) with mid-batch widen/hash fallback
 * - Fused grouped COUNT(*)+SUM(int32) and COUNT(*)+COUNT(col), plus memory-segment validity
 *   normalization
 * - Hash join `#emitChainedFast`, `gatherBuildFastPair2I32F64`, branchless `#insertAll`,
 *   optional flattened `BuildFastCol` governor accounting / pressure shedding, and
 *   `ProbeTextDict` word-level matching
 * - Zero-BigInt `floatToSafeDecimal`, `NumericRound` dirty-wide tracking, `CompareNode` flat
 *   varlen `=`/`<>`, and `FloatArithmetic` dense finite-nonzero fast loops
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import type { ColumnDef } from "../access/catalog.js";
import type { GroupSegment, TableSnapshot } from "../access/snapshot.js";
import type { ByteBudget } from "../access/space.js";
import type { AggregateCall, Rel } from "../ir/ir.js";
import { ChunkReader } from "../page/reader.js";
import { defined, writeGroup } from "../page/test-support.js";
import { type PhysicalType } from "../types.js";
import { floatToDecimal } from "../numeric.js";
import { AggregateOperator } from "../exec/agg/aggregate.js";
import { ColumnTarget } from "../exec/column-target.js";
import { compileExpr } from "../exec/kernels/compile.js";
import { F64, col, decimal, numbers, valueAt } from "../exec/kernels/test-support.js";
import { OutputArena } from "../exec/kernels/vectors.js";
import { drive, type Operator } from "../exec/pipeline.js";
import { EncodedTableScan } from "../exec/table-scan.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";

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
  constructor(readonly limit = Infinity) {}
  allocate(bytes: number): boolean {
    if (this.used + bytes > this.limit) return false;
    this.used += bytes;
    if (this.used > this.peak) this.peak = this.used;
    return true;
  }
  free(bytes: number): void {
    this.used -= bytes;
    expect(this.used).toBeGreaterThanOrEqual(0);
  }
}

function colDef(id: number, name: string, type: PhysicalType): ColumnDef {
  return {
    id,
    name,
    type,
    declared: { name: "x" } as never,
    nullable: true,
    defaultSql: null,
    generatedSql: null,
    identitySequence: null,
    missing: null,
  };
}

async function queryRows(core: StorageCore, sql: string): Promise<Array<Record<string, unknown>>> {
  const res = await core.execute(sql);
  if (res.kind !== "rows" || !("columns" in res))
    throw new Error(`Expected rows result, got ${res.kind}`);
  return oracleRows(res);
}

function formatDecValue(val: unknown): string {
  if (typeof val === "string") return val;
  if (Array.isArray(val) && val.length === 2) {
    const coeff = val[0] as bigint;
    const scale = val[1] as number;
    const neg = coeff < 0n;
    const digits = (neg ? -coeff : coeff).toString();
    if (scale === 0) return `${neg ? "-" : ""}${digits}`;
    const padded = digits.padStart(scale + 1, "0");
    return `${neg ? "-" : ""}${padded.slice(0, -scale)}.${padded.slice(-scale)}`;
  }
  return String(val);
}

describe("EncodedTableScan and grouped-aggregate fast-path correctness (PGlite oracle)", () => {
  it("EncodedTableScan consumes multi-page NUMERIC(12,2) synchronously without decoding targets and respects cooperative pacing", async () => {
    const N12 = decimal(18, 2);
    const rowCount = 6500;
    const n0: Array<{ coefficient: bigint; scale: number; special: number } | null> = [];
    const n1: Array<{ coefficient: bigint; scale: number; special: number } | null> = [];
    for (let i = 0; i < rowCount; i++) {
      // Include negative, zero, large values, and NULLs across multiple pages.
      n0.push(
        i % 37 === 0 ? null : { coefficient: BigInt((i - 3000) * 12_345), scale: 2, special: 0 },
      );
      n1.push({ coefficient: BigInt(9_000_000_000 + (i % 997) * 101), scale: 2, special: 0 });
    }
    const fixture = await writeGroup(
      [
        { type: N12, values: n0, vector: { scale: 2, tier: "int64" } },
        { type: N12, values: n1, vector: { scale: 2, tier: "int64" } },
      ],
      { gzip: false, pageBytes: 4096, rawPageBytes: 8192 },
    );
    const segment: GroupSegment = {
      kind: "group",
      index: 0,
      rowCount,
      liveRowCount: rowCount,
      staged: false,
      group: {} as GroupSegment["group"],
      root: () => ({}) as Awaited<ReturnType<GroupSegment["root"]>>,
      chunk: (id) => fixture.group.columns[id - 1] ?? null,
      deletions: () => null,
      statistics: () => null,
      pages: () => [],
    };
    const table: TableSnapshot = {
      tableId: 1,
      schemaVersion: 1,
      columns: [colDef(1, "n0", N12), colDef(2, "n1", N12)],
      liveRowCount: rowCount,
      segments: [segment],
    };

    const budget = new TrackingBudget();
    const arena = new OutputArena(budget, 2048);
    const answers: unknown[][] = [];
    const sink: Operator = {
      push(batch) {
        answers.push(batch.columns.map((c) => valueAt(c, 0)));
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
        args: [col(0, N12)],
        distinct: false,
        filter: null,
        orderBy: [],
      },
      {
        fn: "avg",
        type: decimal(null, null),
        args: [col(0, N12)],
        distinct: false,
        filter: null,
        orderBy: [],
      },
      {
        fn: "sum",
        type: decimal(null, null),
        args: [col(1, N12)],
        distinct: false,
        filter: null,
        orderBy: [],
      },
    ];
    const rel: Extract<Rel, { op: "aggregate" }> = {
      id: 1,
      op: "aggregate",
      input: { id: 0, op: "values", output: [], rows: [] },
      output: calls.map((call, k) => ({ name: `c${String(k)}`, type: call.type, nullable: true })),
      groupBy: [],
      groupingSets: null,
      aggregates: calls,
    };
    const context = { arena, input: [N12, N12], params: { slots: [] } };
    const agg = new AggregateOperator(rel, context, budget, sink);
    const decodeSpy = vi.spyOn(ColumnTarget.prototype, "decode");
    const pages = fixture.space.view({ cache: true });
    let fakeNow = 0;
    const scan = new EncodedTableScan({
      table,
      pages,
      reads: { open: (_p, chunk, options) => ChunkReader.open(pages, chunk, options) },
      budget,
      columns: [1, 2],
      filter: null,
      emitLocator: false,
      context,
      pageConsumer: agg,
      yieldIntervalMs: 1,
      now: () => (fakeNow += 2),
    });

    try {
      await drive(scan, agg);
      // Warm cached pass: pages are already resident, so synchronous consumeEncodedDense runs all
      // 4 ranges in-loop and MUST still honor cooperative pacing yields between 2048-row ranges.
      const warmAnswers: unknown[][] = [];
      const warmSink: Operator = {
        push(batch) {
          warmAnswers.push(batch.columns.map((c) => valueAt(c, 0)));
          return "ready";
        },
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      };
      const warmAgg = new AggregateOperator(rel, context, budget, warmSink);
      const warmScan = new EncodedTableScan({
        table,
        pages,
        reads: { open: (_p, chunk, options) => ChunkReader.open(pages, chunk, options) },
        budget,
        columns: [1, 2],
        filter: null,
        emitLocator: false,
        context,
        pageConsumer: warmAgg,
        yieldIntervalMs: 1,
        now: () => (fakeNow += 2),
      });
      try {
        await drive(warmScan, warmAgg);
        expect(warmScan.stats.yields).toBeGreaterThanOrEqual(3);
        expect(warmAnswers).toEqual(answers);
      } finally {
        warmScan.close();
        warmAgg.abort(new Error("cleanup"));
      }
      // Zero ColumnTarget.decode calls across both cold and warm passes.
      expect(decodeSpy).not.toHaveBeenCalled();

      let exactSum0 = 0n;
      let count0 = 0n;
      let exactSum1 = 0n;
      for (const v of n0) {
        if (v !== null) {
          exactSum0 += v.coefficient;
          count0++;
        }
      }
      for (const v of n1) if (v !== null) exactSum1 += v.coefficient;

      const row = defined(answers[0]);
      const formatDec = (v: bigint): string => {
        const neg = v < 0n;
        const abs = neg ? -v : v;
        const whole = abs / 100n;
        const frac = (abs % 100n).toString().padStart(2, "0");
        return `${neg ? "-" : ""}${whole.toString()}.${frac}`;
      };
      expect(formatDecValue(row[0])).toBe(formatDec(exactSum0));
      expect(formatDecValue(row[2])).toBe(formatDec(exactSum1));

      // Verify AVG(n0) against PGlite exact decimal division.
      const pgRes = await pg.query<{ a: string }>(
        `SELECT (${formatDec(exactSum0)}::numeric / ${count0.toString()}::numeric)::text AS a`,
      );
      expect(formatDecValue(row[1])).toBe(defined(pgRes.rows[0]).a);
    } finally {
      decodeSpy.mockRestore();
      scan.close();
      agg.abort(new Error("cleanup"));
      arena.close();
    }
    expect(budget.used).toBe(0);
  });

  it("AggregateOperator.consumePages does not misclassify duplicate-row selections as contiguous", async () => {
    const N12 = decimal(12, 2);
    const fixture = await writeGroup(
      [
        {
          type: N12,
          values: [
            { coefficient: 100n, scale: 2, special: 0 },
            { coefficient: 200n, scale: 2, special: 0 },
            { coefficient: 300n, scale: 2, special: 0 },
            { coefficient: 400n, scale: 2, special: 0 },
          ],
          vector: { scale: 2, tier: "int64" },
        },
      ],
      { gzip: false },
    );
    const budget = new TrackingBudget();
    const reader = await ChunkReader.open(fixture.space, defined(fixture.group.columns[0]), {
      budget,
    });
    await reader.load([0]);
    const arena = new OutputArena(budget, 16);
    const answers: unknown[][] = [];
    const sink: Operator = {
      push(batch) {
        answers.push(batch.columns.map((c) => valueAt(c, 0)));
        return "ready";
      },
      ready: () => Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    const rel: Extract<Rel, { op: "aggregate" }> = {
      id: 1,
      op: "aggregate",
      input: { id: 0, op: "values", output: [], rows: [] },
      output: [{ name: "s", type: decimal(null, null), nullable: true }],
      groupBy: [],
      groupingSets: null,
      aggregates: [
        {
          fn: "sum",
          type: decimal(null, null),
          args: [col(0, N12)],
          distinct: false,
          filter: null,
          orderBy: [],
        },
      ],
    };
    const agg = new AggregateOperator(
      rel,
      { arena, input: [N12], params: { slots: [] } },
      budget,
      sink,
    );
    try {
      // [0, 0, 2] has rows[count-1] - rows[0] === 2 === count - 1, yet is NOT [0, 1, 2]!
      const dupRows = new Uint16Array([0, 0, 2]);
      expect(agg.canConsumePages([{ pages: reader }], dupRows, 3)).toBe(true);
      agg.consumePages([{ pages: reader }], dupRows, 3);
      await agg.finish();
      // Expected: 1.00 + 1.00 + 3.00 = 5.00 (NOT 1.00 + 2.00 + 3.00 = 6.00).
      expect(formatDecValue(defined(answers[0])[0])).toBe("5.00");
    } finally {
      reader.close();
      agg.abort(new Error("cleanup"));
      arena.close();
    }
    expect(budget.used).toBe(0);
  });

  it.each(seedsFor("encoded-scan-cast-round", [0x5101, 0x5102]))(
    "CAST(float8 AS NUMERIC) and ROUND match PostgreSQL bit-for-bit across ties, boundaries, specials, and wide scale (seed %i)",
    async (seed) => {
      const budget = new TrackingBudget();
      const arena = new OutputArena(budget, 2048);
      const castExpr = compileExpr(
        { op: "cast", input: col(0, F64), type: decimal(null, null) },
        { arena, input: [F64], params: { slots: [] } },
      );

      // 1. Adversarial boundary & binary half-way tie values vs floatToDecimal & PGlite.
      const adversarial: number[] = [
        0,
        -0,
        1,
        -1,
        0.5,
        1.5,
        2.5,
        3.5,
        0.1,
        0.2,
        0.3,
        0.1 + 0.2,
        99.99999999999999,
        100.00000000000001,
        999.995,
        1000.005,
        999999999999999,
        1000000000000000,
        1000000000000001,
        123456789012.34,
        123456789012.345,
        1234567890.1234,
        12894.600000000002,
        1e-4,
        9.99999999999999e-5,
        1e-10,
        1e-20,
        1e20,
        Number.MIN_VALUE,
        Number.MAX_SAFE_INTEGER,
        -Number.MAX_SAFE_INTEGER,
        Number.NaN,
        Number.POSITIVE_INFINITY,
        Number.NEGATIVE_INFINITY,
      ];

      const outVec = castExpr.evaluate(
        { length: adversarial.length, columns: [numbers(F64, adversarial)], selection: null },
        null,
      );
      for (let i = 0; i < adversarial.length; i++) {
        const x = adversarial[i] ?? 0;
        const got = formatDecValue(valueAt(outVec, i));
        if (Number.isNaN(x)) {
          expect(got).toBe("NaN");
        } else if (x === Infinity) {
          expect(got).toBe("Infinity");
        } else if (x === -Infinity) {
          expect(got).toBe("-Infinity");
        } else {
          const ref = floatToDecimal(x, 15);
          const neg = ref.coefficient < 0n;
          const digits = (neg ? -ref.coefficient : ref.coefficient).toString();
          let expected: string;
          if (ref.scale === 0) {
            expected = `${neg ? "-" : ""}${digits}`;
          } else {
            const padded = digits.padStart(ref.scale + 1, "0");
            expected = `${neg ? "-" : ""}${padded.slice(0, -ref.scale)}.${padded.slice(-ref.scale)}`;
          }
          expect(got, `mismatch for x=${String(x)}`).toBe(expected);
        }
      }

      // 2. Property fuzz across random floats including exact binary midpoints & sums.
      fc.assert(
        fc.property(
          fc.array(
            fc.oneof(
              fc.double({ noDefaultInfinity: false, noNaN: false }),
              fc.integer({ min: -1_000_000_000, max: 1_000_000_000 }).map((n) => n * 0.01),
              fc
                .integer({ min: -1_000_000, max: 1_000_000 })
                .map((n) => n * 1.4 + 0.000000000000002),
              fc.integer({ min: -1_000_000, max: 1_000_000 }).map((n) => n * 0.0001),
            ),
            { minLength: 1, maxLength: 64 },
          ),
          (xs) => {
            const vec = castExpr.evaluate(
              { length: xs.length, columns: [numbers(F64, xs)], selection: null },
              null,
            );
            for (let i = 0; i < xs.length; i++) {
              const x = xs[i] ?? 0;
              const got = formatDecValue(valueAt(vec, i));
              if (!Number.isFinite(x)) {
                expect(got).toBe(Number.isNaN(x) ? "NaN" : x > 0 ? "Infinity" : "-Infinity");
                continue;
              }
              const ref = floatToDecimal(x, 15);
              const neg = ref.coefficient < 0n;
              const digits = (neg ? -ref.coefficient : ref.coefficient).toString();
              const expected =
                ref.scale === 0
                  ? `${neg ? "-" : ""}${digits}`
                  : `${neg ? "-" : ""}${digits.padStart(ref.scale + 1, "0").slice(0, -ref.scale)}.${digits.padStart(ref.scale + 1, "0").slice(-ref.scale)}`;
              expect(got, `mismatch for x=${String(x)}`).toBe(expected);
            }
          },
        ),
        { seed, numRuns: 40 },
      );

      // 3. Cross-check ROUND(CAST(x AS NUMERIC), d) including wide->safe batch reuse against PGlite.
      const roundCore = await new StorageCore(4096).open();
      try {
        await roundCore.execute("CREATE TABLE fvals (id INTEGER PRIMARY KEY, x DOUBLE PRECISION)");
        const sqlVals = [
          [1, 12894.600000000002],
          [2, -0.00005],
          [3, 99.99999999999999],
          [4, 1e25],
          [5, 0.0],
          [6, null],
          [7, Number.NaN],
          [8, Number.POSITIVE_INFINITY],
          [9, Number.NEGATIVE_INFINITY],
        ] as const;
        await roundCore.writeBatch(
          "insertBatch",
          "fvals",
          sqlVals.map(([id, x]) => ({ id, x })),
        );
        const pgValues = sqlVals
          .map(([id, x]) => {
            const litX =
              x === null
                ? "NULL::float8"
                : Number.isNaN(x)
                  ? "'NaN'::float8"
                  : x === Infinity
                    ? "'Infinity'::float8"
                    : x === -Infinity
                      ? "'-Infinity'::float8"
                      : `${String(x)}::float8`;
            return `(${String(id)}, ${litX})`;
          })
          .join(",");
        for (const q of [
          "SELECT id, ROUND(CAST(x AS NUMERIC), 4)::text AS r FROM fvals ORDER BY id",
          "SELECT id, ROUND(CAST(x AS NUMERIC), 0)::text AS r FROM fvals ORDER BY id",
          "SELECT id, ROUND(CAST(x AS NUMERIC), -2)::text AS r FROM fvals ORDER BY id",
        ]) {
          const got = await queryRows(roundCore, q);
          const expected = (await pg.query(`WITH fvals(id, x) AS (VALUES ${pgValues}) ${q}`)).rows;
          expect(got).toEqual(expected);
        }
      } finally {
        await roundCore.close();
        arena.close();
      }
      expect(budget.used).toBe(0);
    },
  );

  it("matches PostgreSQL on encoded-scan query shapes (both unflushed MemorySegments and flushed GroupSegments) including edge cases", async () => {
    for (const flush of [false, true]) {
      const core = await new StorageCore(65536).open();
      try {
        await core.execute("CREATE TABLE products (product_id INTEGER PRIMARY KEY, category TEXT)");
        await core.execute(
          "CREATE TABLE product_suppliers (ps_id INTEGER PRIMARY KEY, product_id INTEGER, supplier_id INTEGER)",
        );
        await core.execute(
          "CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, segment TEXT)",
        );
        await core.execute(
          "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER, status TEXT, total DOUBLE PRECISION)",
        );
        await core.execute(
          "CREATE TABLE order_items (item_id INTEGER PRIMARY KEY, order_id INTEGER, product_id INTEGER, quantity INTEGER, unit_price DOUBLE PRECISION)",
        );
        await core.execute(
          "CREATE TABLE payments (payment_id INTEGER PRIMARY KEY, order_id INTEGER, status TEXT, captured_amount DOUBLE PRECISION)",
        );
        await core.execute(
          "CREATE TABLE payment_transactions (tx_id INTEGER PRIMARY KEY, kind TEXT, status TEXT, amount DOUBLE PRECISION)",
        );
        await core.execute("CREATE TABLE returns (return_id INTEGER PRIMARY KEY, item_id INTEGER)");

        // Use >2048 rows on order_items and payment_transactions to cross multi-chunk & batch boundaries.
        const categories = [
          "books",
          "electronics",
          "home",
          "sports",
          "toys",
          "a-very-long-category-name",
        ];
        const products = Array.from({ length: 120 }, (_, i) => ({
          product_id: i + 1,
          category: i === 119 ? null : (categories[i % categories.length] ?? "books"),
        }));
        const productSuppliers = Array.from({ length: 240 }, (_, i) => ({
          ps_id: i + 1,
          product_id: (i % 120) + 1,
          // Trigger direct -> widened -> hashed transition with an outlier supplier_id at the end.
          supplier_id: i === 239 ? 500_000 : (i % 40) + 1,
        }));
        const segments = ["smb", "consumer", "enterprise", "partner"];
        const customers = Array.from({ length: 80 }, (_, i) => ({
          customer_id: i + 1,
          segment: segments[i % segments.length] ?? "smb",
        }));
        const orderStatuses = ["created", "paid", "shipped", "returned"];
        const orders = Array.from({ length: 900 }, (_, i) => ({
          order_id: i + 1,
          customer_id: (i % 80) + 1,
          status: i === 899 ? null : (orderStatuses[i % 4] ?? "paid"),
          total: i === 898 ? null : Math.round((25 + (i % 200) * 1.75) * 100) / 100,
        }));
        const orderItems = Array.from({ length: 2700 }, (_, i) => ({
          item_id: i + 1,
          order_id: (i % 900) + 1,
          product_id: (i % 120) + 1,
          quantity: (i % 4) + 1,
          unit_price: 12 + (i % 180) * 1.4,
        }));
        const payments = Array.from({ length: 900 }, (_, i) => ({
          payment_id: i + 1,
          order_id: i + 1,
          status: i % 7 === 0 ? "failed" : i === 899 ? null : "captured",
          captured_amount: i % 7 === 0 ? 0 : Math.round((25 + (i % 200) * 1.75) * 100) / 100,
        }));
        // Seed 2-key low-cardinality flat matcher then introduce a late 3rd/long key and NULLs.
        const txRows = Array.from({ length: 2600 }, (_, i) => ({
          tx_id: i + 1,
          kind:
            i === 2500
              ? "chargeback_dispute_long"
              : i === 2501
                ? null
                : i % 2 === 0
                  ? "authorize"
                  : "capture",
          status: i === 2502 ? null : i % 19 === 0 ? "declined" : "succeeded",
          amount: i === 2503 ? null : 10 + (i % 300) * 1.25,
        }));
        const returns = Array.from({ length: 200 }, (_, i) => ({
          return_id: i + 1,
          item_id: ((i * 11) % 2700) + 1,
        }));

        await core.writeBatch("insertBatch", "products", products);
        await core.writeBatch("insertBatch", "product_suppliers", productSuppliers);
        await core.writeBatch("insertBatch", "customers", customers);
        await core.writeBatch("insertBatch", "orders", orders);
        await core.writeBatch("insertBatch", "order_items", orderItems);
        await core.writeBatch("insertBatch", "payments", payments);
        await core.writeBatch("insertBatch", "payment_transactions", txRows);
        await core.writeBatch("insertBatch", "returns", returns);

        if (flush) {
          await core.harness.path.recycleLog();
          await core.harness.path.quiesce();
        }

        // Load identical data into a fresh PGlite schema.
        const schema = flush ? "w5_flushed" : "w5_mem";
        await pg.exec(`
          DROP SCHEMA IF EXISTS ${schema} CASCADE;
          CREATE SCHEMA ${schema};
          SET search_path TO ${schema};
          CREATE TABLE products (product_id INTEGER PRIMARY KEY, category TEXT);
          CREATE TABLE product_suppliers (ps_id INTEGER PRIMARY KEY, product_id INTEGER, supplier_id INTEGER);
          CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, segment TEXT);
          CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER, status TEXT, total DOUBLE PRECISION);
          CREATE TABLE order_items (item_id INTEGER PRIMARY KEY, order_id INTEGER, product_id INTEGER, quantity INTEGER, unit_price DOUBLE PRECISION);
          CREATE TABLE payments (payment_id INTEGER PRIMARY KEY, order_id INTEGER, status TEXT, captured_amount DOUBLE PRECISION);
          CREATE TABLE payment_transactions (tx_id INTEGER PRIMARY KEY, kind TEXT, status TEXT, amount DOUBLE PRECISION);
          CREATE TABLE returns (return_id INTEGER PRIMARY KEY, item_id INTEGER);
        `);
        const litStr = (s: string | null): string =>
          s === null ? "NULL" : `'${s.replaceAll("'", "''")}'`;
        const litNum = (n: number | null): string => (n === null ? "NULL" : String(n));
        await pg.exec(
          `INSERT INTO ${schema}.products VALUES ${products.map((r) => `(${String(r.product_id)},${litStr(r.category)})`).join(",")}`,
        );
        await pg.exec(
          `INSERT INTO ${schema}.product_suppliers VALUES ${productSuppliers.map((r) => `(${String(r.ps_id)},${String(r.product_id)},${String(r.supplier_id)})`).join(",")}`,
        );
        await pg.exec(
          `INSERT INTO ${schema}.customers VALUES ${customers.map((r) => `(${String(r.customer_id)},${litStr(r.segment)})`).join(",")}`,
        );
        await pg.exec(
          `INSERT INTO ${schema}.orders VALUES ${orders.map((r) => `(${String(r.order_id)},${String(r.customer_id)},${litStr(r.status)},${litNum(r.total)})`).join(",")}`,
        );
        await pg.exec(
          `INSERT INTO ${schema}.order_items VALUES ${orderItems.map((r) => `(${String(r.item_id)},${String(r.order_id)},${String(r.product_id)},${String(r.quantity)},${String(r.unit_price)})`).join(",")}`,
        );
        await pg.exec(
          `INSERT INTO ${schema}.payments VALUES ${payments.map((r) => `(${String(r.payment_id)},${String(r.order_id)},${litStr(r.status)},${litNum(r.captured_amount)})`).join(",")}`,
        );
        await pg.exec(
          `INSERT INTO ${schema}.payment_transactions VALUES ${txRows.map((r) => `(${String(r.tx_id)},${litStr(r.kind)},${litStr(r.status)},${litNum(r.amount)})`).join(",")}`,
        );
        await pg.exec(
          `INSERT INTO ${schema}.returns VALUES ${returns.map((r) => `(${String(r.return_id)},${String(r.item_id)})`).join(",")}`,
        );

        const queries: ReadonlyArray<readonly [string, string]> = [
          [
            "S_q3",
            "SELECT status, COUNT(*)::int AS orders, ROUND(CAST(SUM(total) AS NUMERIC), 4)::text AS revenue, ROUND(CAST(AVG(total) AS NUMERIC), 4)::text AS avg_order FROM orders GROUP BY status ORDER BY status NULLS LAST",
          ],
          [
            "S_q4",
            "SELECT c.customer_id, c.segment, ROUND(CAST(SUM(p.captured_amount) AS NUMERIC), 4)::text AS revenue FROM customers c JOIN orders o ON o.customer_id = c.customer_id JOIN payments p ON p.order_id = o.order_id WHERE p.status = 'captured' GROUP BY c.customer_id, c.segment ORDER BY SUM(p.captured_amount) DESC, c.customer_id LIMIT 20",
          ],
          [
            "S_q7",
            "WITH product_revenue AS (SELECT p.category AS category, i.product_id AS product_id, SUM(i.quantity * i.unit_price) AS revenue FROM order_items i JOIN products p ON p.product_id = i.product_id GROUP BY p.category, i.product_id), ranked AS (SELECT category, product_id, ROUND(CAST(revenue AS NUMERIC), 4)::text AS revenue, DENSE_RANK() OVER (PARTITION BY category ORDER BY ROUND(CAST(revenue AS NUMERIC), 4) DESC, product_id) AS rank FROM product_revenue) SELECT category, product_id, revenue, rank::int FROM ranked WHERE rank <= 3 ORDER BY category NULLS LAST, rank, product_id",
          ],
          [
            "S_q10",
            "SELECT p.category, COUNT(*)::int AS items, COUNT(r.item_id)::int AS returns FROM products p JOIN order_items i ON i.product_id = p.product_id LEFT JOIN (SELECT DISTINCT item_id AS item_id FROM returns) r ON r.item_id = i.item_id GROUP BY p.category ORDER BY p.category NULLS LAST",
          ],
          [
            "S_q14",
            "SELECT kind, status, COUNT(*)::int AS transactions, ROUND(CAST(SUM(amount) AS NUMERIC), 4)::text AS amount FROM payment_transactions GROUP BY kind, status ORDER BY kind NULLS LAST, status NULLS LAST",
          ],
          [
            "S_fact_fact",
            "SELECT o.status, COUNT(*)::int AS n, ROUND(CAST(SUM(i.quantity * i.unit_price) AS NUMERIC), 4)::text AS revenue FROM orders o JOIN order_items i ON i.order_id = o.order_id GROUP BY o.status ORDER BY o.status NULLS LAST",
          ],
          [
            "S_m2m",
            "SELECT ps.supplier_id, COUNT(*)::int AS n, SUM(i.quantity)::int AS units FROM order_items i JOIN product_suppliers ps ON ps.product_id = i.product_id GROUP BY ps.supplier_id ORDER BY ps.supplier_id",
          ],
        ];

        for (const [name, sql] of queries) {
          const got = await queryRows(core, sql);
          const expected = (await pg.query(sql)).rows;
          expect(got, `${name} (flush=${String(flush)})`).toEqual(expected);
        }
      } finally {
        await core.close();
      }
    }
  });

  it("handles INT32 SUM overflow beyond 2^52 in fused COUNT(*)+SUM(int32) and float arithmetic overflow/underflow errors", async () => {
    const core = await new StorageCore(4096).open();
    try {
      await core.execute("CREATE TABLE big_i32 (id INTEGER PRIMARY KEY, grp INTEGER, v INTEGER)");
      const rows = Array.from({ length: 40 }, (_, i) => ({
        id: i + 1,
        grp: i % 2,
        v: 2_000_000_000,
      }));
      await core.writeBatch("insertBatch", "big_i32", rows);
      const res = await queryRows(
        core,
        "SELECT grp, COUNT(*)::int AS n, SUM(v)::text AS s FROM big_i32 GROUP BY grp ORDER BY grp",
      );
      expect(res).toEqual([
        { grp: 0, n: 20, s: "40000000000" },
        { grp: 1, n: 20, s: "40000000000" },
      ]);

      // Float arithmetic dense fast path must still raise PostgreSQL overflow/underflow errors.
      await core.execute(
        "CREATE TABLE f_err (id INTEGER PRIMARY KEY, a DOUBLE PRECISION, b DOUBLE PRECISION)",
      );
      await core.writeBatch("insertBatch", "f_err", [
        { id: 1, a: 1e308, b: 10 },
        { id: 2, a: 1e-308, b: 1e-308 },
      ]);
      await expect(core.execute("SELECT a * b FROM f_err WHERE id = 1")).rejects.toThrow(
        /overflow/i,
      );
      await expect(core.execute("SELECT a * b FROM f_err WHERE id = 2")).rejects.toThrow(
        /underflow/i,
      );
    } finally {
      await core.close();
    }
  });

  it("protects every encoded-scan fast path against planted word-compare, rounding, dictionary-reset, unroll-tail, and validity-clearing mutations", async () => {
    const core = await new StorageCore(1024).open();
    try {
      // 1 & 7. #flatSmall (9–12-byte keys sharing first & last 4 bytes) and 2-key small path
      //        where BOTH k1 and k2 are 9–12 bytes sharing first & last 4 bytes.
      await core.execute(
        "CREATE TABLE small_mid (id INTEGER PRIMARY KEY, k1 TEXT NOT NULL, k2 TEXT NOT NULL, s TEXT NOT NULL)",
      );
      const k1s = ["AAAA1111ZZZZ", "AAAA2222ZZZZ", "AAAA3333ZZZZ"];
      const k2s = ["BBBB1111YYYY", "BBBB2222YYYY"];
      const sVals = ["abcd1234", "abcd9999", "abcd1234", "wxyz1234"];
      const midRows = Array.from({ length: 120 }, (_, i) => ({
        id: i + 1,
        k1: k1s[i % 3] ?? "",
        k2: k2s[i % 2] ?? "",
        s: sVals[i % 4] ?? "",
      }));
      await core.writeBatch("insertBatch", "small_mid", midRows);

      const g1 = await queryRows(
        core,
        "SELECT k1, COUNT(*)::int AS n FROM small_mid GROUP BY k1 ORDER BY k1",
      );
      expect(g1).toEqual([
        { k1: "AAAA1111ZZZZ", n: 40 },
        { k1: "AAAA2222ZZZZ", n: 40 },
        { k1: "AAAA3333ZZZZ", n: 40 },
      ]);

      // 2-key small path (both keys 9-12 bytes sharing prefix+suffix, 2 distinct values each)
      const g2 = await queryRows(
        core,
        "SELECT k1, k2, COUNT(*)::int AS n FROM small_mid WHERE k1 <> 'AAAA3333ZZZZ' GROUP BY k1, k2 ORDER BY k1, k2",
      );
      expect(g2).toEqual([
        { k1: "AAAA1111ZZZZ", k2: "BBBB1111YYYY", n: 20 },
        { k1: "AAAA1111ZZZZ", k2: "BBBB2222YYYY", n: 20 },
        { k1: "AAAA2222ZZZZ", k2: "BBBB1111YYYY", n: 20 },
        { k1: "AAAA2222ZZZZ", k2: "BBBB2222YYYY", n: 20 },
      ]);

      // 5. CompareNode 4–8-byte constant last-word compare (non-pushed projection/filter)
      const cmp = await queryRows(
        core,
        "SELECT COUNT(*)::int AS matched FROM small_mid WHERE CASE WHEN id > 0 THEN s END = 'abcd1234'",
      );
      expect(cmp).toEqual([{ matched: 60 }]);

      // 2. floatToSafeDecimal round-half-to-even (binary/decimal halfway ties near 15 digits)
      await core.execute("CREATE TABLE f_ties (id INTEGER PRIMARY KEY, x DOUBLE PRECISION)");
      // 15-digit halfway ties: exact midpoint between consecutive 15-digit decimals (even vs odd)
      const tieValues = [
        1.000000000000005e15, 1.000000000000015e15, 1.000000000000025e15, 1.000000000000035e15,
        1.234567890123445e15, 1.234567890123455e15, 1.000000000000005, 1.000000000000015,
        0.1234567890123445, 0.1234567890123455,
      ];
      await core.writeBatch(
        "insertBatch",
        "f_ties",
        tieValues.map((x, i) => ({ id: i + 1, x })),
      );
      const schema = "w5_mutants";
      await pg.exec(`DROP SCHEMA IF EXISTS ${schema} CASCADE; CREATE SCHEMA ${schema}`);
      await pg.exec(`CREATE TABLE ${schema}.f_ties (id INTEGER PRIMARY KEY, x DOUBLE PRECISION)`);
      await pg.exec(
        `INSERT INTO ${schema}.f_ties VALUES ${tieValues.map((x, i) => `(${String(i + 1)}, (${String(x)})::double precision)`).join(",")}`,
      );
      const tieGot = await queryRows(
        core,
        "SELECT id, CAST(x AS NUMERIC)::text AS n FROM f_ties ORDER BY id",
      );
      const tieWant = (
        await pg.query(`SELECT id, CAST(x AS NUMERIC)::text AS n FROM ${schema}.f_ties ORDER BY id`)
      ).rows;
      expect(tieGot).toEqual(tieWant);

      // 3. #translatedCount reset across two flushed segments with distinct dictionaries
      await core.execute("CREATE TABLE dict_seg (id INTEGER PRIMARY KEY, tag TEXT NOT NULL)");
      // Segment 1 (flushed): only tags 'alpha' and 'beta'
      await core.writeBatch(
        "insertBatch",
        "dict_seg",
        Array.from({ length: 1200 }, (_, i) => ({
          id: i + 1,
          tag: i % 2 === 0 ? "alpha" : "beta",
        })),
      );
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      // Segment 2 (flushed): tags 'gamma' and 'delta' (new dictionary ID, distinct codes 0 & 1!)
      await core.writeBatch(
        "insertBatch",
        "dict_seg",
        Array.from({ length: 1200 }, (_, i) => ({
          id: 1201 + i,
          tag: i % 2 === 0 ? "gamma" : "delta",
        })),
      );
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      const dictGot = await queryRows(
        core,
        "SELECT tag, COUNT(*)::int AS n FROM dict_seg GROUP BY tag ORDER BY tag",
      );
      expect(dictGot).toEqual([
        { tag: "alpha", n: 600 },
        { tag: "beta", n: 600 },
        { tag: "delta", n: 600 },
        { tag: "gamma", n: 600 },
      ]);

      // 4. sumDec64For16Page 8-way unroll tail (row + 7) on flushed 16-bit FOR numeric page
      await core.execute("CREATE TABLE dec16 (id INTEGER PRIMARY KEY, n NUMERIC(12,2) NOT NULL)");
      const dec16Cents = Array.from(
        { length: 1500 },
        (_, i) => 10000 + i * 19 + (i % 8 === 7 ? 777 : 0),
      );
      const dec16Rows = dec16Cents.map((cents, i) => ({
        id: i + 1,
        // 1500 distinct values spanning ~29,258 cents -> 16-bit FOR encoding (not dictionary)
        n: `${String(Math.floor(cents / 100))}.${String(cents % 100).padStart(2, "0")}`,
      }));
      await core.writeBatch("insertBatch", "dec16", dec16Rows);
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      const expectedSumCents = dec16Cents.reduce((acc, c) => acc + c, 0);
      const expectedSumStr = `${String(Math.floor(expectedSumCents / 100))}.${String(expectedSumCents % 100).padStart(2, "0")}`;
      const dec16Got = await queryRows(core, "SELECT SUM(n)::text AS s FROM dec16");
      expect(dec16Got).toEqual([{ s: expectedSumStr }]);

      // 6. NumericRound: fast-path batch (validity = null) followed by batch containing NULLs
      await core.execute("CREATE TABLE round_nulls (id INTEGER PRIMARY KEY, n NUMERIC(12,4))");
      const roundRows = Array.from({ length: 2200 }, (_, i) => ({
        id: i + 1,
        n: i < 2048 ? `${String(i + 1)}.1250` : i % 2 === 0 ? null : `${String(i + 1)}.6250`,
      }));
      await core.writeBatch("insertBatch", "round_nulls", roundRows);
      const roundGot = await queryRows(
        core,
        "SELECT COUNT(*)::int AS total, COUNT(ROUND(n, 2))::int AS non_null FROM round_nulls",
      );
      expect(roundGot).toEqual([{ total: 2200, non_null: 2048 + 76 }]);
    } finally {
      await core.close();
    }
  });
});
