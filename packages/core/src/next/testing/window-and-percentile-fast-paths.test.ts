/** Window & percentile fast-path correctness: PG semantics on NaN, -0, ties, spill, >600 select. */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";
import { PercentileOperator } from "../exec/agg/percentile.js";
import { NumericOutOfRangeError } from "../exec/errors.js";
import {
  ArraySource,
  BIG,
  CollectSink,
  DBL,
  INT,
  TEXT,
  batchesOf,
  vectorOf,
  type Row,
} from "../exec/join-fixtures.js";
import { drive } from "../exec/pipeline.js";
import { GroupedTopK } from "../exec/window-sort.js";
import { WindowOperator, windowMinimumBytes, type WindowSpec } from "../exec/window.js";

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterAll(async () => {
  await pg.close();
});

function canonical(v: unknown): string {
  if (v === null) return "NULL";
  if (Object.is(v, -0)) return "-0";
  if (
    typeof v === "number" ||
    typeof v === "string" ||
    typeof v === "bigint" ||
    typeof v === "boolean"
  )
    return String(v);
  throw new TypeError("Unexpected scalar value");
}

function sqlFloat(v: number | null): string {
  if (v === null) return "NULL";
  if (Object.is(v, -0)) return "'-0'::float8";
  return `'${String(v)}'::float8`;
}

async function runWindow(spec: WindowSpec, rows: Row[], capBytes = 64 << 20, batchRows = 256) {
  const governor = new Governor(capBytes);
  const spill = new MemorySpillService();
  const grant = await governor.admit({
    label: "window-fast-path",
    minimumBytes: windowMinimumBytes(spec.types, spec.functions.length),
    spillable: true,
  });
  const sink = new CollectSink();
  const op = new WindowOperator(spec, { grant, spill, queryId: 1 }, sink);
  try {
    await drive(new ArraySource(batchesOf(spec.types, rows, { batchRows, dictionary: true })), op);
    await op.closed;
    return { rows: sink.rows, profile: op.profile };
  } finally {
    op.abort(new Error("cleanup"));
    await op.closed;
    expect(governor.usedBytes).toBe(0);
    expect(spill.bytesInUse).toBe(0);
  }
}

describe("GroupedTopK & GroupedRows fast paths", () => {
  it("GroupedTopK matches PostgreSQL on single-key f64 ASC/DESC with NaN, Inf, -0, NULLs, and ties", async () => {
    const pool: Array<number | null> = [
      null,
      Number.NaN,
      Infinity,
      -Infinity,
      -0,
      0,
      -1.5,
      1.5,
      2.5,
    ];
    const rand = mulberry32(0x3a01);
    const rows: Row[] = [];
    for (let id = 0; id < 900; id++) {
      const p = `p_${String(id % 6)}`;
      const v = pool[Math.floor(rand() * pool.length)] ?? null;
      rows.push([p, v, id]);
    }
    await pg.exec('DROP TABLE IF EXISTS tk; CREATE TABLE tk(p text COLLATE "C", v float8, id int)');
    for (let at = 0; at < rows.length; at += 300) {
      await pg.exec(
        `INSERT INTO tk VALUES ${rows
          .slice(at, at + 300)
          .map(([p, v, id]) => `('${String(p)}',${sqlFloat(v as number | null)},${String(id)})`)
          .join(",")}`,
      );
    }
    const types = [TEXT, DBL, INT];
    for (const fn of ["rank", "row_number"] as const) {
      for (const direction of ["asc", "desc"] as const) {
        for (const nulls of ["first", "last"] as const) {
          const orderBy =
            fn === "row_number"
              ? [{ column: 1, direction, nulls, collation: null }]
              : [{ column: 1, direction, nulls, collation: null }];
          const fast = await runWindow(
            {
              topK: 3,
              types,
              partitionBy: [0],
              orderBy,
              functions: [{ fn, arg: null, frame: null, type: BIG }],
            },
            rows,
          );
          const ref = await runWindow(
            {
              topK: 3,
              sortPath: "sort",
              types,
              partitionBy: [0],
              orderBy,
              functions: [{ fn, arg: null, frame: null, type: BIG }],
            },
            rows,
          );
          expect(fast.profile.boundedRanking).toBe(true);
          if (fn === "rank") {
            const expected = (
              await pg.query(
                `SELECT p, v, id, r FROM (SELECT p, v, id, rank() OVER (PARTITION BY p ORDER BY v ${direction} NULLS ${nulls}) r FROM tk) t WHERE r <= 3 ORDER BY id`,
                [],
                { rowMode: "array" },
              )
            ).rows;
            const actual = [...fast.rows].sort((a, b) => Number(a[2]) - Number(b[2]));
            expect(actual.length).toBe(expected.length);
            for (let i = 0; i < actual.length; i++) {
              expect(actual[i]?.map(canonical)).toEqual((expected[i] as unknown[]).map(canonical));
            }
          } else {
            // Single-key row_number without tie-breaker: compare multiset of (p, v, rn) against ref.
            const keyOf = (r: Row) => `${canonical(r[0])}|${canonical(r[1])}|${canonical(r[3])}`;
            expect(fast.rows.map(keyOf).sort()).toEqual(ref.rows.map(keyOf).sort());
          }
        }
      }
    }

    // Non-null f64 fast path: batch 0 fills k=3 with NaNs (setting threshF64 = NaN), batch 1 supplies finite rows.
    const nanFirstRows: Row[] = [
      ["p0", Number.NaN, 0],
      ["p0", Number.NaN, 1],
      ["p0", Number.NaN, 2],
      ["p0", 1.5, 3],
      ["p0", -2.5, 4],
      ["p0", 0.5, 5],
    ];
    for (const direction of ["asc", "desc"] as const) {
      const spec: WindowSpec = {
        topK: 3,
        types,
        partitionBy: [0],
        orderBy: [{ column: 1, direction, nulls: "last", collation: null }],
        functions: [{ fn: "row_number", arg: null, frame: null, type: BIG }],
      };
      const fast = await runWindow(spec, nanFirstRows, 64 << 20, 3);
      const ref = await runWindow({ ...spec, sortPath: "sort" }, nanFirstRows, 64 << 20, 3);
      const keyOf = (r: Row) => `${canonical(r[0])}|${canonical(r[1])}|${canonical(r[3])}`;
      expect(fast.rows.map(keyOf).sort()).toEqual(ref.rows.map(keyOf).sort());
    }
  }, 60000);

  it("GroupedTopK handles >512 partitions (i32 DESC/ASC), boundary ties, and multi-key tiebreakers", async () => {
    const rand = mulberry32(0x3a02);
    const rows: Row[] = [];
    for (let id = 0; id < 4000; id++) {
      const p = `g_${String(id % 600).padStart(4, "0")}`;
      const k = Math.floor(rand() * 15);
      rows.push([p, k, id]);
    }
    const types = [TEXT, INT, INT];
    const rankFast = await runWindow(
      {
        topK: 2,
        types,
        partitionBy: [0],
        orderBy: [{ column: 1, direction: "desc", nulls: "last", collation: null }],
        functions: [{ fn: "rank", arg: null, frame: null, type: BIG }],
      },
      rows,
    );
    const rankRef = await runWindow(
      {
        topK: 2,
        sortPath: "sort",
        types,
        partitionBy: [0],
        orderBy: [{ column: 1, direction: "desc", nulls: "last", collation: null }],
        functions: [{ fn: "rank", arg: null, frame: null, type: BIG }],
      },
      rows,
    );
    const sortById = (rs: Row[]) => [...rs].sort((a, b) => Number(a[2]) - Number(b[2]));
    expect(sortById(rankFast.rows)).toEqual(sortById(rankRef.rows));
    expect(rankFast.profile.sort.rejected).toBeGreaterThan(0);

    // Multi-key row_number (ties on k broken by id ASC)
    const rnFast = await runWindow(
      {
        topK: 3,
        types,
        partitionBy: [0],
        orderBy: [
          { column: 1, direction: "desc", nulls: "last", collation: null },
          { column: 2, direction: "asc", nulls: "last", collation: null },
        ],
        functions: [{ fn: "row_number", arg: null, frame: null, type: BIG }],
      },
      rows,
    );
    const rnRef = await runWindow(
      {
        topK: 3,
        sortPath: "sort",
        types,
        partitionBy: [0],
        orderBy: [
          { column: 1, direction: "desc", nulls: "last", collation: null },
          { column: 2, direction: "asc", nulls: "last", collation: null },
        ],
        functions: [{ fn: "row_number", arg: null, frame: null, type: BIG }],
      },
      rows,
    );
    expect(rnFast.rows).toEqual(rnRef.rows);
  });

  it("GroupedRows pre-ordered strict, monotonic-with-ties, and >512 partitions match general sort", async () => {
    // 600 partitions (> RANK_DIRECT_MAX = 512) to exercise multi-pass #byRankIdsOnly
    const strictRows: Row[] = Array.from({ length: 2400 }, (_, i) => [
      `p_${String(i % 600).padStart(4, "0")}`,
      BigInt(i + 1),
      (i % 17) * 0.5,
    ]);
    const types = [TEXT, BIG, DBL];
    const runningSpec: WindowSpec = {
      types,
      partitionBy: [0],
      orderBy: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      functions: [
        {
          fn: "sum",
          arg: 2,
          type: DBL,
          frame: {
            unit: "rows",
            start: { kind: "unbounded-preceding", offset: null },
            end: { kind: "current-row", offset: null },
            exclude: "no-others",
          },
        },
      ],
    };
    const fastStrict = await runWindow(runningSpec, strictRows);
    const refStrict = await runWindow({ ...runningSpec, sortPath: "sort" }, strictRows);
    expect(fastStrict.rows).toEqual(refStrict.rows);

    // Monotonic non-decreasing with ties (firstOrdered=true, firstStrict=false) with RANGE default frame
    const tiedRows: Row[] = Array.from({ length: 600 }, (_, i) => [
      `p_${String(i % 20).padStart(2, "0")}`,
      BigInt(Math.floor(i / 3)),
      i + 1,
    ]);
    const tiedSpec: WindowSpec = {
      types: [TEXT, BIG, INT],
      partitionBy: [0],
      orderBy: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      functions: [
        { fn: "rank", arg: null, frame: null, type: BIG },
        { fn: "sum", arg: 2, frame: null, type: BIG },
      ],
    };
    const fastTied = await runWindow(tiedSpec, tiedRows);
    const refTied = await runWindow({ ...tiedSpec, sortPath: "sort" }, tiedRows);
    expect(fastTied.rows).toEqual(refTied.rows);
  });
});

describe("floatAggregate safe-path & direct LAG/LEAD correctness", () => {
  it("preserves -0/+0 distinction for AVG vs SUM and defers/raises Sxx overflow on large floats", async () => {
    const types = [INT, DBL];
    const negZeroRows: Row[] = Array.from({ length: 15 }, (_, i) => [i, -0]);
    const frame9 = {
      unit: "rows" as const,
      start: { kind: "preceding" as const, offset: 9 },
      end: { kind: "current-row" as const, offset: null },
      exclude: "no-others" as const,
    };
    const runningFrame = {
      unit: "rows" as const,
      start: { kind: "unbounded-preceding" as const, offset: null },
      end: { kind: "current-row" as const, offset: null },
      exclude: "no-others" as const,
    };
    const res = await runWindow(
      {
        types,
        partitionBy: [],
        orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
        functions: [
          { fn: "avg", arg: 1, frame: frame9, type: DBL },
          { fn: "sum", arg: 1, frame: frame9, type: DBL },
          { fn: "avg", arg: 1, frame: runningFrame, type: DBL },
          { fn: "sum", arg: 1, frame: runningFrame, type: DBL },
        ],
      },
      negZeroRows,
    );
    for (const row of res.rows) {
      // PG float8_accum starts sum at +0 so AVG(-0) = +0; PG float8pl starts at first value so SUM(-0) = -0.
      expect(Object.is(row[2], 0)).toBe(true);
      expect(Object.is(row[3], -0)).toBe(true);
      expect(Object.is(row[4], 0)).toBe(true);
      expect(Object.is(row[5], -0)).toBe(true);
    }

    // Sxx overflow on AVG when values are ~1e200 (sum doesn't overflow, but delta^2 overflows float64!)
    const hugeRows: Row[] = [
      [0, -1e200],
      [1, 1e200],
      [2, -1e200],
    ];
    await expect(
      runWindow(
        {
          types,
          partitionBy: [],
          orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
          functions: [{ fn: "avg", arg: 1, frame: frame9, type: DBL }],
        },
        hugeRows,
      ),
    ).rejects.toBeInstanceOf(NumericOutOfRangeError);
  });

  it("direct resident LAG/LEAD handles single-chunk, multi-chunk, NULLs, custom offsets, and fallbacks", async () => {
    const types = [TEXT, INT, INT, DBL];
    // Partition p0 has 2500 rows (> BATCH_ROWS = 2048 -> multi-chunk), p1 has 200 rows (single-chunk)
    const rows: Row[] = [];
    for (let i = 0; i < 2500; i++)
      rows.push(["p0", i, i % 11 === 0 ? null : i * 3, i % 13 === 0 ? null : i * 0.25]);
    for (let i = 0; i < 200; i++) rows.push(["p1", i, i * 5, i * 1.5]);

    const fbInt = vectorOf(INT, [-999]);
    const fbDbl = vectorOf(DBL, [-1.25]);
    const spec: WindowSpec = {
      types,
      partitionBy: [0],
      orderBy: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      functions: [
        { fn: "lag", arg: 2, frame: null, type: INT },
        { fn: "lead", arg: 2, frame: null, type: INT },
        { fn: "lag", arg: 2, amount: 3, fallback: fbInt, frame: null, type: INT },
        { fn: "lead", arg: 3, amount: 0, fallback: fbDbl, frame: null, type: DBL },
        { fn: "lag", arg: 3, amount: -2, fallback: fbDbl, frame: null, type: DBL },
      ],
    };
    const fast = await runWindow(spec, rows);
    const ref = await runWindow({ ...spec, sortPath: "sort" }, rows);
    expect(fast.rows).toEqual(ref.rows);
    // Spot-check single-chunk p1 boundaries
    const p1 = fast.rows.filter((r) => r[0] === "p1");
    expect(p1[0]?.[4]).toBeNull(); // lag(i) at first row
    expect(p1[0]?.[5]).toBe(5); // lead(i) at first row
    expect(p1[199]?.[4]).toBe(198 * 5); // lag(i) at last row
    expect(p1[199]?.[5]).toBeNull(); // lead(i) at last row
    expect(p1[0]?.[6]).toBe(-999); // lag(i, 3, -999) at row 0
    expect(p1[0]?.[7]).toBe(0); // lead(d, 0, -1.25) at row 0
    expect(p1[199]?.[8]).toBe(-1.25); // lag(d, -2, -1.25) at last row
  });
});

describe("PercentileOperator Floyd-Rivest, NaN, and multi-aggregate correctness", () => {
  for (const seed of seedsFor("next-percentile-fast-paths", [0x3c01, 0x3c02]))
    it(`matches PostgreSQL on >600-row groups with NaN, Inf, -0, all-equal, and mixed NULLs (seed ${String(seed)})`, async () => {
      const rand = mulberry32(seed);
      const core = await new StorageCore(8192).open();
      try {
        const ddl = "CREATE TABLE pct(g text, x double precision, y integer)";
        await core.execute(ddl);
        await pg.exec(`DROP TABLE IF EXISTS pct; ${ddl}`);

        const rows: Array<{ g: string; x: number | null; y: number | null }> = [];
        // g0: 1200 random floats + 10 NaNs + infinities + -0 (exercises Floyd-Rivest > 600 + NaN partition)
        for (let i = 0; i < 1200; i++) {
          const r = rand();
          const x =
            i < 10
              ? Number.NaN
              : i === 10
                ? Infinity
                : i === 11
                  ? -Infinity
                  : i === 12
                    ? -0
                    : (r - 0.5) * 1e6;
          rows.push({ g: "g0", x, y: Math.floor(rand() * 10000) - 5000 });
        }
        // g1: 900 identical values (exercises equal-element Floyd-Rivest/Hoare O(n))
        for (let i = 0; i < 900; i++) rows.push({ g: "g1", x: 42.5, y: 7 });
        // g2: 700 rows where x has NULLs, y is NOT NULL (exercises countsAreAllRows cache invalidation)
        for (let i = 0; i < 700; i++)
          rows.push({ g: "g2", x: i % 3 === 0 ? null : i * 1.25, y: i });
        // g3: even count with boundary NaN (low finite, high NaN in ASC; low NaN, high finite in DESC)
        rows.push({ g: "g3", x: 1, y: 10 });
        rows.push({ g: "g3", x: 2, y: 20 });
        rows.push({ g: "g3", x: Number.NaN, y: 30 });
        rows.push({ g: "g3", x: Number.NaN, y: 40 });
        // g4: all NaNs for x, non-NULL for y (so x has NULLs in g2 while y is globally NOT NULL)
        rows.push({ g: "g4", x: Number.NaN, y: 1 });
        rows.push({ g: "g4", x: Number.NaN, y: 2 });

        await core.writeBatch("insertBatch", "pct", rows);
        await core.harness.path.recycleLog();
        await core.harness.path.quiesce();
        for (let at = 0; at < rows.length; at += 400) {
          await pg.exec(
            `INSERT INTO pct VALUES ${rows
              .slice(at, at + 400)
              .map((r) => `('${r.g}',${sqlFloat(r.x)},${r.y === null ? "NULL" : String(r.y)})`)
              .join(",")}`,
          );
        }

        const spy = vi.spyOn(PercentileOperator.prototype, "push");
        try {
          const queries: Array<{ sql: string; fast: boolean }> = [
            {
              sql: "SELECT g, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY x) AS c50, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY x DESC) AS d50, PERCENTILE_DISC(0.9) WITHIN GROUP (ORDER BY y) AS y90, PERCENTILE_DISC(0.1) WITHIN GROUP (ORDER BY y DESC) AS y10d FROM pct GROUP BY g ORDER BY g",
              fast: true,
            },
            {
              sql: "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY x) AS med, PERCENTILE_DISC(0.75) WITHIN GROUP (ORDER BY y) AS q75 FROM pct",
              fast: false,
            },
            {
              sql: "SELECT PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY x) AS q25, PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY x DESC) AS q75d FROM pct WHERE g = 'g1'",
              fast: false,
            },
          ];
          for (const { sql, fast } of queries) {
            spy.mockClear();
            const res = await core.execute(sql);
            if (!("batches" in res)) throw new Error("Expected query result batches");
            const actual = oracleRows(res);
            const expected = (await pg.query(sql)).rows as Array<Record<string, unknown>>;
            if (fast) expect(spy).toHaveBeenCalled();
            expect(actual.length).toBe(expected.length);
            for (let i = 0; i < actual.length; i++) {
              const a = actual[i];
              const e = expected[i];
              if (a === undefined || e === undefined) throw new Error("Missing result row");
              expect(Object.keys(a).sort()).toEqual(Object.keys(e).sort());
              for (const k of Object.keys(e)) {
                const av = a[k];
                const ev = e[k];
                if (typeof av === "number" && typeof ev === "number" && Number.isNaN(ev)) {
                  expect(Number.isNaN(av)).toBe(true);
                } else if (typeof av === "number" && typeof ev === "number") {
                  expect(av).toBeCloseTo(ev, 9);
                } else {
                  expect(canonical(av)).toBe(canonical(ev));
                }
              }
            }
          }
        } finally {
          spy.mockRestore();
        }
      } finally {
        await core.close();
      }
    }, 60000);
});

describe("window direct-shift, spill, and rollback edge cases", () => {
  it("LEAD direct-shift matches PGlite when sibling non-constant default splits the emitted batch", async () => {
    const core = await new StorageCore(8192).open();
    try {
      await core.execute("CREATE TABLE t_lead_split (id INT, p INT, x INT, y INT)");
      await pg.exec(
        "DROP TABLE IF EXISTS t_lead_split; CREATE TABLE t_lead_split (id INT, p INT, x INT, y INT)",
      );
      const rows: Array<{ id: number; p: number; x: number; y: number }> = [];
      for (let i = 0; i < 300; i++) {
        rows.push({ id: i, p: i < 150 ? 0 : 1, x: i * 10 + 7, y: -i - 1 });
      }
      await core.writeBatch("insertBatch", "t_lead_split", rows);
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      await pg.exec(
        `INSERT INTO t_lead_split VALUES ${rows
          .map((r) => `(${String(r.id)},${String(r.p)},${String(r.x)},${String(r.y)})`)
          .join(",")}`,
      );
      for (const sql of [
        "SELECT id, lead(x) OVER (ORDER BY id) AS a, lag(x, 1, y) OVER (ORDER BY id) AS b FROM t_lead_split ORDER BY id",
        "SELECT id, lead(x) OVER (PARTITION BY p ORDER BY id) AS a, lag(x, 1, y) OVER (PARTITION BY p ORDER BY id) AS b FROM t_lead_split ORDER BY id",
      ]) {
        const res = await core.execute(sql);
        if (!("batches" in res)) throw new Error("Expected query result batches");
        const actual = oracleRows(res);
        const expected = (await pg.query(sql)).rows as Array<Record<string, unknown>>;
        expect(actual).toEqual(expected);
      }
    } finally {
      await core.close();
    }
  }, 30000);

  it("mid-batch spill materializes lazy #args and direct-shift sources without duplicating rows", async () => {
    // 14 MiB cap on sort path (#gather) and 32 MiB cap on grouped path (#gatherFrom, staying
    // resident in GroupedRows without falling back to sort) force first spill partway through a batch.
    for (const cfg of [
      { mode: "sort" as const, n: 20000, padLen: 1000, cap: 14 << 20 },
      { mode: "grouped" as const, n: 16000, padLen: 700, cap: 32 << 20 },
    ]) {
      const pad = "x".repeat(cfg.padLen);
      const rows: Row[] = [];
      for (let i = 0; i < cfg.n; i++) {
        rows.push([0, i, i + 1, `${pad}${String(i).padStart(6, "0")}`]);
      }
      const spec: WindowSpec = {
        types: [INT, INT, DBL, TEXT],
        partitionBy: cfg.mode === "grouped" ? [0] : [],
        orderBy: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
        sortPath: cfg.mode,
        functions: [
          {
            fn: "sum",
            arg: 2,
            type: DBL,
            frame: {
              unit: "rows",
              start: { kind: "preceding", offset: 2 },
              end: { kind: "current-row", offset: null },
              exclude: "no-others",
            },
          },
          { fn: "lag", arg: 2, amount: 1, type: DBL, frame: null, fallback: null },
          { fn: "lead", arg: 2, amount: 1, type: DBL, frame: null, fallback: null },
        ],
      };
      const { rows: out, profile } = await runWindow(spec, rows, cfg.cap, 777);
      expect(profile.spilledPartitions).toBeGreaterThanOrEqual(1);
      if (cfg.mode === "grouped") {
        expect(profile.groupedRows).toBeGreaterThan(0);
        expect(profile.groupedFallbacks).toBe(0);
      }
      expect(out.length).toBe(cfg.n);
      for (let i = 0; i < cfg.n; i++) {
        const r = out[i];
        if (r === undefined) throw new Error("Missing output row");
        const sumExp = i + 1 + (i >= 1 ? i : 0) + (i >= 2 ? i - 1 : 0);
        const lagExp = i === 0 ? null : i;
        const leadExp = i === cfg.n - 1 ? null : i + 2;
        if (r[4] !== sumExp) expect(r[4]).toBe(sumExp);
        if (r[5] !== lagExp) expect(r[5]).toBe(lagExp);
        if (r[6] !== leadExp) expect(r[6]).toBe(leadExp);
      }
    }
  }, 30000);

  it("GroupedTopK rolls back candidate ids cleanly on chunk-boundary and tier-upgrade refusal", () => {
    // Case 1: exact chunk boundary refusal (store.rows === 6144, multiple of chunkRows=2048).
    let allowCharge = true;
    let used = 0;
    const charge = {
      allocate(bytes: number): boolean {
        if (!allowCharge) return false;
        used += bytes;
        return true;
      },
      free(bytes: number): void {
        used = Math.max(0, used - bytes);
      },
    };
    const topk = new GroupedTopK(
      [INT, INT],
      [0],
      [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      1,
      "row_number",
      charge,
    );
    try {
      // Three improving batches of 2048 partitions fill exactly 6144 rows (3 full chunks).
      for (const score of [30, 20, 10]) {
        const p = new Int32Array(2048);
        const v = new Int32Array(2048);
        for (let i = 0; i < 2048; i++) {
          p[i] = i;
          v[i] = score;
        }
        expect(
          topk.add({
            length: 2048,
            selection: null,
            columns: [
              {
                form: "flat",
                type: INT,
                length: 2048,
                validity: null,
                data: { layout: "i32", values: p },
              },
              {
                form: "flat",
                type: INT,
                length: 2048,
                validity: null,
                data: { layout: "i32", values: v },
              },
            ],
          }),
        ).toBe(true);
      }
      expect(topk.store.rows).toBe(6144);
      // Refuse allocation at exact chunk boundary; add 10 improving rows.
      allowCharge = false;
      const p10 = new Int32Array(10);
      const v10 = new Int32Array(10);
      for (let i = 0; i < 10; i++) {
        p10[i] = i;
        v10[i] = 1;
      }
      expect(
        topk.add({
          length: 10,
          selection: null,
          columns: [
            {
              form: "flat",
              type: INT,
              length: 10,
              validity: null,
              data: { layout: "i32", values: p10 },
            },
            {
              form: "flat",
              type: INT,
              length: 10,
              validity: null,
              data: { layout: "i32", values: v10 },
            },
          ],
        }),
      ).toBe(false);
      const { ids: liveIds, count: liveCount } = topk.liveRowIds();
      expect(liveCount).toBe(2048);
      for (let i = 0; i < liveCount; i++) {
        expect(liveIds[i]).toBeLessThan(topk.store.rows);
      }
    } finally {
      topk.close();
    }

    // Case 2: int64 tier-upgrade refusal inside a partially filled chunk.
    allowCharge = true;
    used = 0;
    const topkBig = new GroupedTopK(
      [INT, INT, BIG],
      [0],
      [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      1,
      "row_number",
      charge,
    );
    try {
      const b1 = batchesOf(
        [INT, INT, BIG],
        [
          [0, 10, 1n],
          [1, 10, 2n],
        ],
      )[0];
      if (b1 === undefined) throw new Error("Missing batch");
      expect(topkBig.add(b1)).toBe(true);
      allowCharge = false;
      const b2 = batchesOf(
        [INT, INT, BIG],
        [
          [0, 5, 9_007_199_254_740_993n], // triggers safe -> int64 tier upgrade
        ],
        { int64: "int64" },
      )[0];
      if (b2 === undefined) throw new Error("Missing batch");
      expect(topkBig.add(b2)).toBe(false);
      const { ids: liveIds, count: liveCount } = topkBig.liveRowIds();
      expect(liveCount).toBe(2);
      for (let i = 0; i < liveCount; i++) {
        expect(liveIds[i]).toBeLessThan(topkBig.store.rows);
      }
    } finally {
      topkBig.close();
    }
  });
});
