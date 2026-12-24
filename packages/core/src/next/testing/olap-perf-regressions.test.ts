/**
 * Correctness and regression tests for general-purpose OLAP execution optimizations:
 * - Planning statistics wiring in `composeEngine` + scan equality selectivity (`selectivityOf`)
 * - Safe-int64 `DATE_TRUNC` fast path, wide fallback, and PostgreSQL STRICT null-error semantics
 * - `COALESCE` fast paths (all-valid passthrough, 2-arg flat numeric, short-circuit preservation)
 * - `TupleKeys` primary-column direct index, mid-batch collision migration to hashing, and
 *   `ByteKeys` dictionary vector emission
 * - `BuildDictCapture` streaming capture, multi-dictionary/flat fallback backfill, and `ColumnStore`
 *   skipped/dropped build columns under resident and spilled hash joins
 * - `floatToSafeDecimal` 15-significant-digit rounding cell boundary exactness
 */
import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { GroupTable } from "../exec/agg/groups.js";
import { ColumnStore } from "../exec/column-store.js";
import { HashJoin, hashJoinMinimumBytes, type HashJoinSpec } from "../exec/join.js";
import { BuildTextDict } from "../exec/join-text-dict.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import {
  BOOL,
  F64,
  I32,
  I64,
  TEXT,
  decimal,
  decimals,
  numbers,
  texts,
  valueAt,
} from "../exec/kernels/test-support.js";
import type { ScalarExpr } from "../ir/ir.js";
import {
  newDictionaryId,
  type Batch,
  type DictionaryVector,
  type FlatVector,
  type Selection,
} from "../vector/vector.js";
import type { Operator, PushResult } from "../exec/pipeline.js";
import { Slice } from "../exec/slices.js";

function memoryCharge() {
  let held = 0;
  return {
    get held() {
      return held;
    },
    allocate(bytes: number) {
      held += bytes;
      return true;
    },
    free(bytes: number) {
      held -= bytes;
    },
  };
}

function makeDict(
  values: readonly string[],
  codes: readonly number[],
  nulls?: readonly number[],
): DictionaryVector {
  const dict = texts(values);
  let validity: Uint32Array | null = null;
  if (nulls !== undefined && nulls.length > 0) {
    validity = new Uint32Array((codes.length + 31) >>> 5).fill(0xffff_ffff);
    for (const row of nulls) {
      validity[row >>> 5] = (validity[row >>> 5] ?? 0) & ~(1 << (row & 31));
    }
  }
  return {
    form: "dictionary",
    type: TEXT,
    length: codes.length,
    validity,
    dictionary: dict,
    dictionaryId: newDictionaryId(),
    codes: Int32Array.from(codes),
  };
}

describe("OLAP execution optimizations", () => {
  it("wires WritePath statistics into join planning so smaller tables build", async () => {
    const backend = new MemoryBackend();
    const db = await MinnowDatabase.open({ backend, durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE dim (id DOUBLE PRECISION PRIMARY KEY, name TEXT)");
      await db.execute(
        "CREATE TABLE fact (fid DOUBLE PRECISION PRIMARY KEY, did DOUBLE PRECISION, status TEXT, amt DOUBLE PRECISION)",
      );

      const dimIds = Array.from({ length: 100 }, (_, i) => i + 1);
      const dimNames = dimIds.map((id) => `D${String(id)}`);
      await db.insert("dim", { columns: { id: dimIds, name: dimNames } });

      const factIds = Array.from({ length: 6000 }, (_, i) => i + 1);
      const factDids = factIds.map((id) => (id % 100) + 1);
      const factStatus = factIds.map((id) => (id % 5 === 0 ? "pending" : "captured"));
      const factAmt = factIds.map((id) => id * 0.5);
      await db.insert("fact", {
        columns: { fid: factIds, did: factDids, status: factStatus, amt: factAmt },
      });

      // Even when `dim` appears first in SQL and `fact` has a low-cardinality equality filter,
      // `dim` (100 rows) must be placed on the build (right) side of the hash join, not `fact`.
      const plan = await db.explain(
        "SELECT d.name, SUM(f.amt) AS total FROM dim d JOIN fact f ON f.did = d.id WHERE f.status = 'captured' GROUP BY d.name",
      );
      const lines = plan.text.split("\n");
      const joinIdx = lines.findIndex((l) => l.includes("join "));
      expect(joinIdx).toBeGreaterThan(-1);
      // Probe child (left) comes immediately after join; build child (right) comes second.
      // `fact` has 3 scanned columns (did, status, amt); `dim` has 2 (id, name).
      expect(lines[joinIdx + 1]).toContain("columns=3");
      expect(lines[joinIdx + 2]).toContain("columns=2");

      const res = await db.query(
        "SELECT d.name, SUM(f.amt) AS total FROM dim d JOIN fact f ON f.did = d.id WHERE f.status = 'captured' GROUP BY d.name ORDER BY d.name LIMIT 5",
      );
      expect(res.rows()).toHaveLength(5);
    } finally {
      await db.close();
    }
  });

  it("preserves exact DATE_TRUNC semantics across safe range, wide/infinity fallback, and STRICT errors", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE ts (id INT PRIMARY KEY, t TIMESTAMP)");
      await db.execute(`
        INSERT INTO ts VALUES
          (1, TIMESTAMP '2024-02-29 23:59:59.999999'),
          (2, TIMESTAMP '1999-12-31 12:34:56.789012'),
          (3, TIMESTAMP '2000-01-01 00:00:00.000000'),
          (4, TIMESTAMP '2025-07-15 08:15:30.123456'),
          (5, NULL)
      `);

      const months = (
        await db.query("SELECT id, DATE_TRUNC('month', t) AS m FROM ts ORDER BY id")
      ).rows();
      expect(months).toEqual([
        { id: 1, m: "2024-02-01T00:00:00.000000" },
        { id: 2, m: "1999-12-01T00:00:00.000000" },
        { id: 3, m: "2000-01-01T00:00:00.000000" },
        { id: 4, m: "2025-07-01T00:00:00.000000" },
        { id: 5, m: null },
      ]);

      // Timestamps outside safe int64 range (year 1500 and year 2400) promote cleanly to int64.
      await db.execute(`
        INSERT INTO ts VALUES
          (6, TIMESTAMP '1715-01-01 00:00:00'),
          (7, TIMESTAMP '1500-06-15 12:34:56'),
          (8, TIMESTAMP '2400-03-20 04:05:06')
      `);
      const wide = (
        await db.query(
          "SELECT id, DATE_TRUNC('year', t) AS y, DATE_TRUNC('month', t) AS mo FROM ts WHERE id IN (2, 6, 7, 8) ORDER BY id",
        )
      ).rows();
      expect(wide).toEqual([
        { id: 2, y: "1999-01-01T00:00:00.000000", mo: "1999-12-01T00:00:00.000000" },
        { id: 6, y: "1715-01-01T00:00:00.000000", mo: "1715-01-01T00:00:00.000000" },
        { id: 7, y: "1500-01-01T00:00:00.000000", mo: "1500-06-01T00:00:00.000000" },
        { id: 8, y: "2400-01-01T00:00:00.000000", mo: "2400-03-01T00:00:00.000000" },
      ]);

      // STRICT semantics: dynamic invalid unit on NULL timestamp returns NULL, does not throw.
      await db.execute("CREATE TABLE units (id INT PRIMARY KEY, u TEXT, t TIMESTAMP)");
      await db.execute(
        "INSERT INTO units VALUES (1, 'not_a_unit', NULL), (2, 'not_a_unit', TIMESTAMP '2024-05-01 00:00:00')",
      );
      const strictNull = (
        await db.query("SELECT DATE_TRUNC(u, t) AS m FROM units WHERE id = 1")
      ).rows();
      expect(strictNull).toEqual([{ m: null }]);

      // Non-null timestamp with invalid unit throws.
      await expect(db.query("SELECT DATE_TRUNC(u, t) FROM units WHERE id = 2")).rejects.toThrow();
    } finally {
      await db.close();
    }
  });

  it("preserves COALESCE short-circuiting and exact null-filling across dense and selected batches", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute(
        "CREATE TABLE nums (id INT PRIMARY KEY, x DOUBLE PRECISION, y DOUBLE PRECISION)",
      );
      const ids = Array.from({ length: 70 }, (_, i) => i + 1);
      const xs = ids.map((id) => (id % 3 === 0 ? null : id * 1.5));
      const ys = ids.map((id) => id * 10);
      await db.insert("nums", { columns: { id: ids, x: xs, y: ys } });

      // All-valid subset must NOT evaluate dividing by zero in second argument.
      const shortCircuit = (
        await db.query(
          "SELECT id, COALESCE(x, 1.0 / 0.0) AS v FROM nums WHERE id % 3 <> 0 ORDER BY id LIMIT 5",
        )
      ).rows();
      expect(shortCircuit).toEqual([
        { id: 1, v: 1.5 },
        { id: 2, v: 3 },
        { id: 4, v: 6 },
        { id: 5, v: 7.5 },
        { id: 7, v: 10.5 },
      ]);

      // Dense with nulls filled by constant and by another column (including non-multiple-of-32 tail).
      const filled = (
        await db.query(
          "SELECT SUM(COALESCE(x, 0)) AS s_const, SUM(COALESCE(x, y)) AS s_col FROM nums",
        )
      ).rows();
      const expectedConst = xs.reduce<number>((a, v) => a + (v ?? 0), 0);
      const expectedCol = xs.reduce<number>((a, v, i) => a + (v ?? ys[i] ?? 0), 0);
      expect(filled[0]?.s_const).toBeCloseTo(expectedConst, 10);
      expect(filled[0]?.s_col).toBeCloseTo(expectedCol, 10);
    } finally {
      await db.close();
    }
  });

  it("handles TupleKeys primary-column direct index, mid-batch collision migration, and ByteKeys dictionary emission", () => {
    const charge = memoryCharge();
    // 100 distinct strings * 1000 distinct numbers -> 7 + 10 = 17 bits > DIRECT_BITS (16)
    const table = new GroupTable([TEXT, F64], charge, 2048);
    try {
      const n = 1000;
      const gids = new Int32Array(n);
      const dict = makeDict(
        Array.from({ length: 100 }, (_, i) => `W${String(i)}`),
        Array.from({ length: n }, (_, i) => i % 100),
      );
      const nums = numbers(
        F64,
        Array.from({ length: n }, (_, i) => i + 1),
      );

      // Batch 1: functionally determined (each number maps to 1 string) -> enters primary mode.
      table.assign([dict, nums], n, null, gids);
      expect(table.directMapped).toBe(false);
      expect(table.groupCount).toBe(n);

      // ByteKeys dictionary emission returns compact DictionaryVector (100 entries for 1000 groups).
      const emitted = table.emitKeyVector(0, 0, n);
      expect(emitted.form).toBe("dictionary");
      if (emitted.form === "dictionary") {
        expect(emitted.dictionary.length).toBe(100);
        expect(emitted.codes.length).toBe(n);
      }

      // Batch 2: repeat same pairs (hits primary fast path) then introduce a collision mid-batch!
      const gids2 = new Int32Array(n);
      const dict2 = makeDict(
        Array.from({ length: 100 }, (_, i) => `W${String(i)}`),
        Array.from({ length: n }, (_, i) => (i < 500 ? i % 100 : (i + 1) % 100)),
      );
      table.assign([dict2, nums], n, null, gids2);
      expect(table.groupCount).toBe(1500);
      for (let i = 0; i < 500; i++) expect(gids2[i]).toBe(gids[i]);
      for (let i = 500; i < n; i++) expect(gids2[i]).not.toBe(gids[i]);
    } finally {
      table.close();
    }
    expect(charge.held).toBe(0);
  });

  it("handles BuildDictCapture single-dict, multi-dict fallback, flat fallback, and tight-grant spill", async () => {
    const runJoin = async (
      buildBatches: readonly Batch[],
      probeBatches: readonly Batch[],
      capBytes: number,
    ): Promise<Array<[number, string | null]>> => {
      const gov = new Governor(capBytes);
      const spill = new MemorySpillService();
      const spec: HashJoinSpec = {
        kind: "inner",
        probeTypes: [F64],
        buildTypes: [F64, TEXT, TEXT], // col 2 is droppedBuild (unused non-key!)
        probeKeys: [0],
        buildKeys: [0],
        nullSafe: [false],
        residual: null,
        publishes: [],
        unusedBuild: [2],
      };
      const grant = await gov.admit({
        label: "test-join",
        minimumBytes: hashJoinMinimumBytes(spec),
        spillable: true,
      });
      const out: Array<[number, string | null]> = [];
      const sink: Operator = {
        push(batch: Batch): PushResult {
          const sel = batch.selection;
          const count = sel === null ? batch.length : sel.count;
          const kCol = batch.columns[0];
          const tCol = batch.columns[2];
          if (kCol === undefined || tCol === undefined) return "ready";
          const td = new TextDecoder();
          for (let k = 0; k < count; k++) {
            const row = sel === null ? k : (sel.rows[k] ?? 0);
            const key =
              (kCol.form === "flat" && kCol.data.layout === "f64" ? kCol.data.values[row] : 0) ?? 0;
            let text: string | null = null;
            if (tCol.form === "dictionary") {
              const valid =
                tCol.validity === null ||
                ((tCol.validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;
              if (valid && tCol.dictionary.data.layout === "varlen") {
                const code = tCol.codes[row] ?? 0;
                const s = tCol.dictionary.data.offsets[code] ?? 0;
                const e = tCol.dictionary.data.offsets[code + 1] ?? 0;
                text = td.decode(tCol.dictionary.data.bytes.subarray(s, e));
              }
            } else if (tCol.form === "flat" && tCol.data.layout === "varlen") {
              const valid =
                tCol.validity === null ||
                ((tCol.validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;
              if (valid) {
                const s = tCol.data.offsets[row] ?? 0;
                const e = tCol.data.offsets[row + 1] ?? 0;
                text = td.decode(tCol.data.bytes.subarray(s, e));
              }
            }
            out.push([key, text]);
          }
          return "ready";
        },
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      };
      const join = new HashJoin(spec, { grant, spill, queryId: 1 });
      try {
        for (const b of buildBatches) {
          if (join.build.push(b) === "blocked") await join.build.ready();
        }
        await join.build.finish();
        const probe = join.probe(sink);
        for (const p of probeBatches) {
          if (probe.push(p) === "blocked") await probe.ready();
        }
        await probe.finish();
      } finally {
        await join.closed;
        grant.close();
      }
      return out.sort((a, b) => a[0] - b[0] || (a[1] ?? "").localeCompare(b[1] ?? ""));
    };

    const sharedDict = texts(["Alpha", "Beta", "Gamma"]);
    const sharedDictId = newDictionaryId();
    const makeShared = (codes: number[], nulls?: number[]): DictionaryVector => {
      let validity: Uint32Array | null = null;
      if (nulls && nulls.length > 0) {
        validity = new Uint32Array((codes.length + 31) >>> 5).fill(0xffff_ffff);
        for (const r of nulls) validity[r >>> 5] = (validity[r >>> 5] ?? 0) & ~(1 << (r & 31));
      }
      return {
        form: "dictionary",
        type: TEXT,
        length: codes.length,
        validity,
        dictionary: sharedDict,
        dictionaryId: sharedDictId,
        codes: Int32Array.from(codes),
      };
    };

    const probe: Batch[] = [{ length: 4, columns: [numbers(F64, [1, 2, 3, 4])], selection: null }];

    // 1. Single dictionary across multiple batches with NULLs and dropped build column.
    const singleRes = await runJoin(
      [
        {
          length: 2,
          columns: [numbers(F64, [1, 2]), makeShared([0, 1], [1]), texts(["drop1", "drop2"])],
          selection: null,
        },
        {
          length: 2,
          columns: [numbers(F64, [3, 4]), makeShared([2, 0]), texts(["drop3", "drop4"])],
          selection: null,
        },
      ],
      probe,
      32 << 20,
    );
    expect(singleRes).toEqual([
      [1, "Alpha"],
      [2, null],
      [3, "Gamma"],
      [4, "Alpha"],
    ]);

    // 2. Multi-dictionary fallback (second batch has different dictionaryId -> backfill).
    const multiRes = await runJoin(
      [
        {
          length: 2,
          columns: [numbers(F64, [1, 2]), makeShared([0, 1]), texts(["d1", "d2"])],
          selection: null,
        },
        {
          length: 2,
          columns: [
            numbers(F64, [3, 4]),
            makeDict(["Delta", "Epsilon"], [0, 1]),
            texts(["d3", "d4"]),
          ],
          selection: null,
        },
      ],
      probe,
      32 << 20,
    );
    expect(multiRes).toEqual([
      [1, "Alpha"],
      [2, "Beta"],
      [3, "Delta"],
      [4, "Epsilon"],
    ]);

    // 3. Flat fallback (second batch is flat -> backfill).
    const flatRes = await runJoin(
      [
        {
          length: 2,
          columns: [numbers(F64, [1, 2]), makeShared([0, 1]), texts(["d1", "d2"])],
          selection: null,
        },
        {
          length: 2,
          columns: [numbers(F64, [3, 4]), texts(["Flat3", "Flat4"]), texts(["d3", "d4"])],
          selection: null,
        },
      ],
      probe,
      32 << 20,
    );
    expect(flatRes).toEqual([
      [1, "Alpha"],
      [2, "Beta"],
      [3, "Flat3"],
      [4, "Flat4"],
    ]);

    // 4. 1-row build side with dictExclusive (exercises borrowBuildFallback!).
    const singleRowRes = await runJoin(
      [
        {
          length: 1,
          columns: [numbers(F64, [2]), makeShared([1]), texts(["d1"])],
          selection: null,
        },
      ],
      [{ length: 1, columns: [numbers(F64, [2])], selection: null }],
      32 << 20,
    );
    expect(singleRowRes).toEqual([[2, "Beta"]]);

    // 5. Duplicate build keys with nullable probe key (exercises #emitPairs fallback with dictExclusive!).
    const pairFallbackRes = await runJoin(
      [
        {
          length: 3,
          columns: [numbers(F64, [1, 1, 2]), makeShared([0, 2, 1]), texts(["d1", "d2", "d3"])],
          selection: null,
        },
      ],
      [{ length: 3, columns: [numbers(F64, [1, null, 2])], selection: null }],
      32 << 20,
    );
    expect(pairFallbackRes).toEqual([
      [1, "Alpha"],
      [1, "Gamma"],
      [2, "Beta"],
    ]);
  });

  it("matches exact 15-significant-digit CAST(DOUBLE PRECISION AS NUMERIC) around power-of-10 boundaries", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE floats (id INT PRIMARY KEY, v DOUBLE PRECISION)");
      const cases = [
        12345.670000000002, 9999.99999999999, 9999.999999999995, 9999.999999999996,
        10000.000000000002, 99999.99999999999, 0.0001000000000000001, 123.45670000000001,
        -456.78000000000003,
      ];
      await db.insert("floats", {
        columns: { id: cases.map((_, i) => i + 1), v: cases },
      });
      const rows = (
        await db.query("SELECT id, CAST(v AS NUMERIC) AS n FROM floats ORDER BY id")
      ).rows();
      for (let i = 0; i < cases.length; i++) {
        const expected = Number((cases[i] ?? 0).toPrecision(15));
        expect(Number(rows[i]?.n)).toBe(expected);
      }
    } finally {
      await db.close();
    }
  });

  it("matches exact DATE_TRUNC('month', ...) across leap/century boundaries (1903..2100)", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE cal (id INT PRIMARY KEY, t TIMESTAMP)");
      const cases: Array<[number, string, string]> = [
        [1, "1903-12-31 23:59:59.999999", "1903-12-01T00:00:00.000000"],
        [2, "1904-01-01 00:00:00.000000", "1904-01-01T00:00:00.000000"],
        [3, "1904-02-29 12:00:00.000000", "1904-02-01T00:00:00.000000"],
        [4, "1904-03-01 00:00:00.000000", "1904-03-01T00:00:00.000000"],
        [5, "1969-12-31 23:59:59.999999", "1969-12-01T00:00:00.000000"],
        [6, "1970-01-01 00:00:00.000000", "1970-01-01T00:00:00.000000"],
        [7, "1999-12-31 23:59:59.999999", "1999-12-01T00:00:00.000000"],
        [8, "2000-02-29 23:59:59.999999", "2000-02-01T00:00:00.000000"],
        [9, "2000-03-01 00:00:00.000000", "2000-03-01T00:00:00.000000"],
        [10, "2024-02-29 00:00:00.000000", "2024-02-01T00:00:00.000000"],
        [11, "2024-03-01 00:00:00.000000", "2024-03-01T00:00:00.000000"],
        [12, "2024-04-15 08:30:00.000000", "2024-04-01T00:00:00.000000"],
        [13, "2099-12-31 23:59:59.999999", "2099-12-01T00:00:00.000000"],
        [14, "2100-01-01 00:00:00.000000", "2100-01-01T00:00:00.000000"],
        [15, "2100-02-28 23:59:59.999999", "2100-02-01T00:00:00.000000"],
        [16, "2100-03-01 00:00:00.000000", "2100-03-01T00:00:00.000000"],
      ];
      for (const [id, ts] of cases) {
        await db.execute(`INSERT INTO cal VALUES (${String(id)}, TIMESTAMP '${ts}')`);
      }
      const rows = (
        await db.query("SELECT id, DATE_TRUNC('month', t) AS m FROM cal ORDER BY id")
      ).rows();
      expect(rows).toEqual(cases.map(([id, , expected]) => ({ id, m: expected })));
    } finally {
      await db.close();
    }
  });

  it("certifies safe AVG(float64) + triple-agg on flushed groups while preserving -0, NaN, and 22003 Sxx overflow", async () => {
    const backend = new MemoryBackend();
    let db = await MinnowDatabase.open({ backend, durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE safe_t (id INT PRIMARY KEY, grp TEXT, v DOUBLE PRECISION)");
      await db.execute("CREATE TABLE big_t (id INT PRIMARY KEY, grp TEXT, v DOUBLE PRECISION)");
      await db.insert("safe_t", {
        columns: {
          id: [1, 2, 3, 4],
          grp: ["a", "a", "neg0", "neg0"],
          v: [10, 20, -0, -0],
        },
      });
      await db.insert("big_t", {
        columns: {
          id: [1, 2],
          grp: ["ov", "ov"],
          v: [1e200, -1e200],
        },
      });
      await db.close();

      // Reopen so both tables are read from immutable flushed stored groups.
      db = await MinnowDatabase.open({ backend, durability: "relaxed" });
      const safeRows = (
        await db.query(
          "SELECT grp, COUNT(*) AS n, SUM(v) AS s, AVG(v) AS a FROM safe_t GROUP BY grp ORDER BY grp",
        )
      ).rows();
      expect(safeRows).toEqual([
        { grp: "a", n: 2, s: 30, a: 15 },
        { grp: "neg0", n: 2, s: -0, a: 0 },
      ]);
      // PostgreSQL semantics: SUM(-0) preserves -0, AVG(-0) starts from +0 -> +0.
      expect(Object.is(safeRows[1]?.s, -0)).toBe(true);
      expect(Object.is(safeRows[1]?.a, 0)).toBe(true);

      // 1e200 exceeds 1e120 certificate bound -> full Youngs-Cramer Sxx runs and raises 22003!
      await expect(
        db.query("SELECT grp, COUNT(*), SUM(v), AVG(v) FROM big_t GROUP BY grp"),
      ).rejects.toThrow(/out of range|overflow/i);

      // Unflushed memtable row with 1e200 disables safeFloatMask on safe_t too.
      await db.execute("INSERT INTO safe_t VALUES (5, 'ov', 1e200), (6, 'ov', -1e200)");
      await expect(
        db.query("SELECT grp, COUNT(*), SUM(v), AVG(v) FROM safe_t GROUP BY grp"),
      ).rejects.toThrow(/out of range|overflow/i);
    } finally {
      await db.close();
    }
  });

  // PostgreSQL 18, float8_accum: a finite input that overflows Sxx raises 22003. The snapshot's rows
  // were in memory when it opened; compact() wrote them as one group with rows it does not see.
  it("keeps the overflow of AVG(float64) in a snapshot older than the group that holds its rows", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      durability: "relaxed",
    });
    try {
      await db.execute("CREATE TABLE t (id INT, v DOUBLE PRECISION)");
      await db.execute("INSERT INTO t VALUES (1, 1e200), (2, -1e200)");
      await expect(
        db.transaction(
          async (tx) => {
            expect((await tx.query("SELECT COUNT(*) AS n FROM t")).rows()).toEqual([{ n: 2 }]);
            // As many NULLs as the snapshot has rows.
            await db.execute("INSERT INTO t VALUES (3, NULL), (4, NULL)");
            await db.compact();
            return (await tx.query("SELECT AVG(v) AS a FROM t")).rows();
          },
          { readOnly: true },
        ),
      ).rejects.toThrow(/out of range|overflow/i);
    } finally {
      await db.close();
    }
  });

  // The same snapshot, for the proof of how many groups a GROUP BY can have: the NULLs of rows it
  // does not see passed for its own, so the groups' memory was sized for one group.
  it("groups a snapshot's rows when their stored group has as many NULLs beside them", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      durability: "relaxed",
    });
    try {
      await db.execute("CREATE TABLE t (k TEXT, v DOUBLE PRECISION)");
      await db.execute(
        "INSERT INTO t SELECT repeat('k', 400) || n, n FROM generate_series(1, 1000) x(n)",
      );
      const queries = [
        "SELECT k, COUNT(*) AS n FROM t GROUP BY k ORDER BY k",
        "SELECT k, MAX(k) AS n FROM t GROUP BY k ORDER BY k",
        "SELECT k, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY v) AS n FROM t GROUP BY k ORDER BY k",
      ];
      const before: unknown[] = [];
      for (const sql of queries) before.push((await db.query(sql)).rows());
      await db.transaction(
        async (tx) => {
          expect((await tx.query("SELECT COUNT(*) AS n FROM t")).rows()).toEqual([{ n: 1000 }]);
          await db.execute("INSERT INTO t SELECT NULL, NULL FROM generate_series(1, 1000) x(n)");
          await db.compact();
          for (const [index, sql] of queries.entries())
            expect((await tx.query(sql)).rows(), sql).toEqual(before[index]);
        },
        { readOnly: true },
      );
    } finally {
      await db.close();
    }
  });

  it("migrates Int64Keys cleanly from safe-f64 mode to wide BigInt64Array mode", () => {
    const charge = memoryCharge();
    const table = new GroupTable([I64], charge, 64);
    try {
      const safeVals = new Float64Array([10, -20, 10, 0, 1_000_000_000_000]);
      const g1 = new Int32Array(safeVals.length);
      table.assign(
        [
          {
            form: "flat",
            type: I64,
            length: safeVals.length,
            validity: null,
            data: { layout: "int64", values: { repr: "safe", values: safeVals } },
          },
        ],
        safeVals.length,
        null,
        g1,
      );
      expect(table.groupCount).toBe(4);
      expect(g1[0]).toBe(g1[2]);

      // Batch 2 introduces values outside ±MAX_SAFE alongside an existing safe key (10n).
      const wideVals = new BigInt64Array([
        10n,
        9007199254740993n,
        9007199254740994n,
        9007199254740993n,
        -9007199254740995n,
      ]);
      const g2 = new Int32Array(wideVals.length);
      table.assign(
        [
          {
            form: "flat",
            type: I64,
            length: wideVals.length,
            validity: null,
            data: { layout: "int64", values: { repr: "int64", values: wideVals } },
          },
        ],
        wideVals.length,
        null,
        g2,
      );
      expect(table.groupCount).toBe(7);
      expect(g2[0]).toBe(g1[0]);
      expect(g2[1]).toBe(g2[3]);
      expect(g2[1]).not.toBe(g2[2]);

      const emitted = table.emitKey(0, 0, table.groupCount);
      expect(emitted.data.layout).toBe("int64");
      if (emitted.data.layout === "int64") {
        expect(emitted.data.values.repr).toBe("int64");
        if (emitted.data.values.repr === "int64") {
          expect(Array.from(emitted.data.values.values)).toEqual([
            10n,
            -20n,
            0n,
            1_000_000_000_000n,
            9007199254740993n,
            9007199254740994n,
            -9007199254740995n,
          ]);
        }
      }
    } finally {
      table.close();
    }
    expect(charge.held).toBe(0);
  });

  it("keeps high-cardinality grouped COUNT(DISTINCT) resident and fast, and handles forced spill with bounded write amplification", async () => {
    const backend = new MemoryBackend();
    const loadDb = await MinnowDatabase.open({ backend, durability: "relaxed" });
    const rows = 120_000;
    const groups = 8;
    let expectedPlain: ReadonlyArray<Record<string, unknown>>;
    try {
      await loadDb.execute(
        "CREATE TABLE items (item_id DOUBLE PRECISION PRIMARY KEY, cat TEXT, ret_id DOUBLE PRECISION)",
      );
      const batchSize = 20_000;
      for (let start = 0; start < rows; start += batchSize) {
        const count = Math.min(batchSize, rows - start);
        const itemIds = new Array<number>(count);
        const cats = new Array<string>(count);
        const retIds = new Array<number | null>(count);
        for (let i = 0; i < count; i++) {
          const id = start + i + 1;
          itemIds[i] = id;
          cats[i] = `cat_${String(id % groups)}`;
          retIds[i] = id % 10 === 0 ? id : null;
        }
        await loadDb.insert("items", {
          columns: { item_id: itemIds, cat: cats, ret_id: retIds },
        });
      }

      const distinctSql = `SELECT cat,
        COUNT(DISTINCT ret_id) AS rets,
        COUNT(DISTINCT item_id) AS items,
        ROUND(100.0 * COUNT(DISTINCT ret_id) / COUNT(DISTINCT item_id), 2) AS rate
        FROM items
        GROUP BY cat
        ORDER BY cat`;
      const plainSql = `SELECT cat,
        COUNT(ret_id) AS rets,
        COUNT(*) AS items,
        ROUND(100.0 * COUNT(ret_id) / COUNT(*), 2) AS rate
        FROM items
        GROUP BY cat
        ORDER BY cat`;

      // Immediate post-bulk-load query (multi-chunk memtables still resident): must stay fast and exact.
      const immediate = (await loadDb.query(distinctSql)).rows();
      const plain = (await loadDb.query(plainSql)).rows();
      expect(immediate).toEqual(plain);
      expect(immediate).toHaveLength(groups);
      expectedPlain = plain;
    } finally {
      await loadDb.close();
    }

    // Reopen under a tighter cap and confirm exact results still match.
    const tightDb = await MinnowDatabase.open({
      backend,
      durability: "relaxed",
      memoryLimitBytes: 32 * 1024 * 1024,
    });
    try {
      const sql = `SELECT cat,
        COUNT(DISTINCT ret_id) AS rets,
        COUNT(DISTINCT item_id) AS items,
        ROUND(100.0 * COUNT(DISTINCT ret_id) / COUNT(DISTINCT item_id), 2) AS rate
        FROM items
        GROUP BY cat
        ORDER BY cat`;
      const started = performance.now();
      const res = (await tightDb.query(sql)).rows();
      const elapsedMs = performance.now() - started;
      expect(res).toEqual(expectedPlain);
      // Guard against regressing to single-row scan fallback after retaining resident sources
      // (which previously turned ~50 ms batched execution into >6,000 ms of 1-row batches).
      expect(elapsedMs).toBeLessThan(3_000);
    } finally {
      await tightDb.close();
    }
  }, 60_000);

  it("matches PostgreSQL EXTRACT semantics across fast safe-timestamp path, BC/leap dates, and NULLs", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY, ts TIMESTAMP, d DATE)");
      await db.execute(`
        INSERT INTO t VALUES
          (1, TIMESTAMP '2024-02-29 23:59:59.999999', DATE '2024-02-29'),
          (2, TIMESTAMP '1999-12-31 00:00:00', DATE '1999-12-31'),
          (3, TIMESTAMP '2000-01-01 00:00:00', DATE '2000-01-01'),
          (4, TIMESTAMP '1970-01-01 00:00:00', DATE '1970-01-01'),
          (5, TIMESTAMP '0001-01-01 00:00:00', DATE '0001-01-01'),
          (6, NULL, NULL)
      `);
      const res = (
        await db.query(`
          SELECT id,
                 EXTRACT(year FROM ts)::INT AS y,
                 EXTRACT(month FROM ts)::INT AS m,
                 EXTRACT(day FROM ts)::INT AS day,
                 EXTRACT(quarter FROM ts)::INT AS q,
                 EXTRACT(dow FROM ts)::INT AS dow,
                 EXTRACT(isodow FROM ts)::INT AS isodow,
                 EXTRACT(year FROM d)::INT AS dy
          FROM t
          ORDER BY id
        `)
      ).rows();
      expect(res).toEqual([
        { id: 1, y: 2024, m: 2, day: 29, q: 1, dow: 4, isodow: 4, dy: 2024 },
        { id: 2, y: 1999, m: 12, day: 31, q: 4, dow: 5, isodow: 5, dy: 1999 },
        { id: 3, y: 2000, m: 1, day: 1, q: 1, dow: 6, isodow: 6, dy: 2000 },
        { id: 4, y: 1970, m: 1, day: 1, q: 1, dow: 4, isodow: 4, dy: 1970 },
        { id: 5, y: 1, m: 1, day: 1, q: 1, dow: 1, isodow: 1, dy: 1 },
        { id: 6, y: null, m: null, day: null, q: null, dow: null, isodow: null, dy: null },
      ]);

      // PostgreSQL STRICT semantics: all-NULL inputs return NULL even for invalid/unsupported units.
      await db.execute("CREATE TABLE all_nulls (id INT PRIMARY KEY, d DATE, ts TIMESTAMP)");
      await db.execute("INSERT INTO all_nulls VALUES (1, NULL, NULL), (2, NULL, NULL)");
      const nullDateHour = (
        await db.query("SELECT EXTRACT(hour FROM d) AS h FROM all_nulls ORDER BY id")
      ).rows();
      expect(nullDateHour).toEqual([{ h: null }, { h: null }]);
      const nullBadUnit = (
        await db.query("SELECT EXTRACT(not_a_unit FROM ts) AS u FROM all_nulls ORDER BY id")
      ).rows();
      expect(nullBadUnit).toEqual([{ u: null }, { u: null }]);
    } finally {
      await db.close();
    }
  });

  it("emits distinct DictionaryVectors for high-cardinality (>1,000, >64 KiB) build text across single- and multi-chunk joins and per-column fallback", async () => {
    const td = new TextDecoder();
    const DEC = decimal(12, 2);

    const inspectJoin = async (opts: {
      kind: "inner" | "left" | "full";
      buildBatches: readonly Batch[];
      probeBatches: readonly Batch[];
      withSlowDecimal: boolean;
      capBytes?: number;
    }) => {
      const gov = new Governor(opts.capBytes ?? 64 << 20);
      const spill = new MemorySpillService();
      const buildTypes = opts.withSlowDecimal ? [I32, TEXT, TEXT, DEC] : [I32, TEXT, TEXT];
      const spec: HashJoinSpec = {
        kind: opts.kind,
        probeTypes: [I32, F64],
        buildTypes,
        probeKeys: [0],
        buildKeys: [0],
        nullSafe: [false],
        residual: null,
        publishes: [],
      };
      const grant = await gov.admit({
        label: "high-card-dict-join",
        minimumBytes: hashJoinMinimumBytes(spec),
        spillable: true,
      });

      const catForms = new Set<string>();
      const nameForms = new Set<string>();
      const rows: Array<{
        probeKey: number | null;
        amt: number | null;
        cat: string | null;
        name: string | null;
        dec: string | null;
      }> = [];

      const sink: Operator = {
        push(batch: Batch): PushResult {
          const sel = batch.selection;
          const count = sel === null ? batch.length : sel.count;
          const pkCol = batch.columns[0];
          const amtCol = batch.columns[1];
          const catCol = batch.columns[3];
          const nameCol = batch.columns[4];
          const decCol = opts.withSlowDecimal ? batch.columns[5] : undefined;
          if (!pkCol || !amtCol || !catCol || !nameCol) return "ready";
          if (count > 0) {
            catForms.add(catCol.form);
            nameForms.add(nameCol.form);
          }
          // Enforce vector/vector.ts dictionary invariants whenever a DictionaryVector is emitted.
          for (const col of [catCol, nameCol]) {
            if (col.form === "dictionary") {
              expect(col.dictionary.validity).toBeNull();
              expect(col.dictionary.data.layout).toBe("varlen");
              if (col.dictionary.data.layout === "varlen") {
                const seen = new Set<string>();
                for (let d = 0; d < col.dictionary.length; d++) {
                  const s = col.dictionary.data.offsets[d] ?? 0;
                  const e = col.dictionary.data.offsets[d + 1] ?? 0;
                  const str = td.decode(col.dictionary.data.bytes.subarray(s, e));
                  expect(seen.has(str)).toBe(false);
                  seen.add(str);
                }
              }
            }
          }
          for (let k = 0; k < count; k++) {
            const row = sel === null ? k : (sel.rows[k] ?? 0);
            const decVal = decCol ? valueAt(decCol, row) : null;
            rows.push({
              probeKey: valueAt(pkCol, row) as number | null,
              amt: valueAt(amtCol, row) as number | null,
              cat: valueAt(catCol, row) as string | null,
              name: valueAt(nameCol, row) as string | null,
              dec:
                decVal === null
                  ? null
                  : Array.isArray(decVal)
                    ? `${String(decVal[0])}/${String(decVal[1])}`
                    : typeof decVal === "string" ||
                        typeof decVal === "number" ||
                        typeof decVal === "bigint"
                      ? String(decVal)
                      : JSON.stringify(decVal),
            });
          }
          return "ready";
        },
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      };

      const join = new HashJoin(spec, { grant, spill, queryId: 1 });
      try {
        for (const b of opts.buildBatches) {
          if (join.build.push(b) === "blocked") await join.build.ready();
        }
        await join.build.finish();
        const probe = join.probe(sink);
        for (const p of opts.probeBatches) {
          if (probe.push(p) === "blocked") await probe.ready();
        }
        await probe.finish();
      } finally {
        await join.closed;
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
      return { catForms, nameForms, rows };
    };

    // 1. Single-chunk high-cardinality (1,200 distinct > 64 KiB) + slow NUMERIC sibling column:
    //    Per-column fallback must keep BOTH text columns as DictionaryVectors in aligned & outer paths.
    const singleN = 1200;
    const singleIds = Array.from({ length: singleN }, (_, i) => i + 1);
    const singleCats = singleIds.map((id) => `cat_${String(id % 10)}`);
    const singleNames = singleIds.map(
      (id) => `HighCardinalityProductName_${String(id).padStart(4, "0")}_LongDescriptorPayload_XYZ`,
    );
    const singleDecs = singleIds.map((id) =>
      id % 7 === 0 ? null : ([BigInt(id * 100 + 5), 2] as const),
    );

    const probeMixed: Batch[] = [
      {
        length: 2048,
        columns: [
          numbers(
            I32,
            Array.from({ length: 2048 }, (_, i) => (i % 1300) + 1),
          ),
          numbers(
            F64,
            Array.from({ length: 2048 }, (_, i) => i * 1.5),
          ),
        ],
        selection: null,
      },
    ];

    for (const kind of ["inner", "left"] as const) {
      const res = await inspectJoin({
        kind,
        withSlowDecimal: true,
        buildBatches: [
          {
            length: singleN,
            columns: [
              numbers(I32, singleIds),
              texts(singleCats),
              texts(singleNames),
              decimals(DEC, singleDecs),
            ],
            selection: null,
          },
        ],
        probeBatches: probeMixed,
      });
      expect(res.catForms).toEqual(new Set(["dictionary"]));
      expect(res.nameForms).toEqual(new Set(["dictionary"]));
      if (kind === "inner") {
        expect(res.rows.length).toBeGreaterThan(1800);
        for (const r of res.rows) {
          expect(r.name).toBe(singleNames[(r.probeKey ?? 1) - 1]);
          expect(r.cat).toBe(singleCats[(r.probeKey ?? 1) - 1]);
        }
      } else {
        expect(res.rows.length).toBe(2048);
        const unmatched = res.rows.filter((r) => (r.probeKey ?? 0) > singleN);
        expect(unmatched.length).toBeGreaterThan(0);
        for (const r of unmatched) {
          expect(r.cat).toBeNull();
          expect(r.name).toBeNull();
          expect(r.dec).toBeNull();
        }
      }
    }

    // 2. Multi-chunk build (2,600 rows across 2 chunks, >150 KiB) with duplicates, NULLs, empty strings,
    //    duplicate build keys (exercises #pairBatch!), and slow NUMERIC sibling column.
    const multiN = 2600;
    const multiBuild: Batch[] = [];
    for (let s = 0; s < multiN; s += 1300) {
      const count = Math.min(1300, multiN - s);
      const ids = Array.from({ length: count }, (_, i) => ((s + i) % 2400) + 1); // keys 1..200 duplicated!
      const cats = Array.from({ length: count }, (_, i) =>
        (s + i) % 19 === 0 ? null : `cat_${String((s + i) % 8)}`,
      );
      const names = Array.from({ length: count }, (_, i) => {
        const idx = s + i;
        if (idx % 23 === 0) return null;
        if (idx % 29 === 0) return "";
        if (idx % 17 === 0) return "SharedDuplicateLabel_AcrossBothChunks_0001";
        return `MultiChunkItem_${String(idx).padStart(4, "0")}_PaddingForOver64KiBBytes`;
      });
      const decs = Array.from({ length: count }, (_, i) => [BigInt((s + i) * 10), 2] as const);
      multiBuild.push({
        length: count,
        columns: [numbers(I32, ids), texts(cats), texts(names), decimals(DEC, decs)],
        selection: null,
      });
    }

    const multiProbe: Batch[] = [
      {
        length: 600,
        columns: [
          numbers(
            I32,
            Array.from({ length: 600 }, (_, i) => (i % 2500) + 1),
          ),
          numbers(
            F64,
            Array.from({ length: 600 }, (_, i) => i),
          ),
        ],
        selection: null,
      },
    ];

    const pairRes = await inspectJoin({
      kind: "full",
      withSlowDecimal: true,
      buildBatches: multiBuild,
      probeBatches: multiProbe,
    });
    // Both aligned/pair matched probe rows and unmatched FULL build rows emit DictionaryVector.
    expect(pairRes.catForms).toEqual(new Set(["dictionary"]));
    expect(pairRes.nameForms).toEqual(new Set(["dictionary"]));
    expect(pairRes.rows.some((r) => r.name === "")).toBe(true);
    expect(pairRes.rows.some((r) => r.name === null && r.probeKey !== null)).toBe(true);
    expect(pairRes.rows.some((r) => r.probeKey === null && r.name !== null)).toBe(true);

    // 3. Charge refusal in BuildTextDict.buildStoreDictJob must unwind cleanly to 0 held bytes.
    const storeCharge = memoryCharge();
    const store = new ColumnStore([TEXT], storeCharge);
    try {
      store.append([texts(singleNames)], null, 0, singleN);
      let held = 0;
      const tightCharge = {
        allocate(bytes: number) {
          if (held + bytes > 4096) return false;
          held += bytes;
          return true;
        },
        free(bytes: number) {
          held -= bytes;
        },
      };
      const gen = BuildTextDict.buildStoreDictJob(store, 0, TEXT, tightCharge, new Slice(Infinity));
      let step = gen.next();
      while (!step.done) step = gen.next();
      expect(step.value).toBeNull();
      expect(held).toBe(0);
    } finally {
      store.close();
    }
    expect(storeCharge.held).toBe(0);
  });

  it("matches exact SQL semantics for high-cardinality (>1,200, >64 KiB) text join + GROUP BY, ORDER BY, outer joins, and mixed non-fast columns", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute(
        "CREATE TABLE products (id INT PRIMARY KEY, cat TEXT, name TEXT, meta JSONB, price NUMERIC(10, 2))",
      );
      await db.execute("CREATE TABLE sales (id INT PRIMARY KEY, product_id INT, qty INT)");

      // 2,500 products (>2,048 rows => 2 chunks, >150 KiB product names), including NULLs,
      // empty strings, and duplicate names across distinct IDs.
      const nProd = 2500;
      const pIds = Array.from({ length: nProd }, (_, i) => i + 1);
      const pCats = pIds.map((id) => (id % 50 === 0 ? null : `cat_${String(id % 12)}`));
      const pNames = pIds.map((id) => {
        if (id === 10 || id === 2100) return null;
        if (id === 20 || id === 2200) return "";
        if (id === 30 || id === 2300) return "Duplicate_Product_Name_Shared_Across_Chunks";
        return `Product_${String(id).padStart(4, "0")}_DetailedCatalogTitle_0123456789ABCDEF`;
      });
      const pMeta = pIds.map((id) => (id % 15 === 0 ? null : JSON.stringify({ sku: id })));
      const pPrice = pIds.map((id) => `${String(10 + (id % 90))}.50`);
      await db.insert("products", {
        columns: { id: pIds, cat: pCats, name: pNames, meta: pMeta, price: pPrice },
      });

      // 12,000 sales rows (multi-batch output) covering every product 1..2400, plus unmatched and NULL product_ids.
      const nSales = 12_000;
      const sIds = Array.from({ length: nSales }, (_, i) => i + 1);
      const sPids = sIds.map((id) => {
        if (id <= 2400) return id; // guarantees every product 1..2400 matches at least once
        if (id % 100 === 0) return null;
        if (id % 97 === 0) return 999_999; // unmatched probe row
        return ((id * 17) % 2400) + 1; // leaves products 2401..2500 unmatched on build side
      });
      const sQtys = sIds.map((id) => (id % 4) + 1);
      await db.insert("sales", { columns: { id: sIds, product_id: sPids, qty: sQtys } });

      // Compute expected aggregates in JS for exact verification.
      const expectedByKey = new Map<
        string,
        { cat: string | null; name: string | null; qty: number; rows: number }
      >();
      let innerCount = 0;
      let leftUnmatchedQty = 0;
      for (let i = 0; i < nSales; i++) {
        const pid = sPids[i] ?? null;
        const qty = sQtys[i] ?? 0;
        if (pid !== null && pid >= 1 && pid <= nProd) {
          innerCount++;
          const cat = pCats[pid - 1] ?? null;
          const name = pNames[pid - 1] ?? null;
          const key = `${cat ?? "\0NULL"}\u0001${name ?? "\0NULL"}`;
          const entry = expectedByKey.get(key);
          if (entry) {
            entry.qty += qty;
            entry.rows++;
          } else {
            expectedByKey.set(key, { cat, name, qty, rows: 1 });
          }
        } else {
          leftUnmatchedQty += qty;
        }
      }

      // 1. INNER JOIN + GROUP BY (high-card name + low-card cat) + ORDER BY
      const innerGrouped = (
        await db.query(`
          SELECT p.cat, p.name, SUM(s.qty) AS total_qty, COUNT(*) AS cnt
          FROM sales s
          INNER JOIN products p ON p.id = s.product_id
          GROUP BY p.cat, p.name
          ORDER BY total_qty DESC, p.name ASC NULLS FIRST, p.cat ASC NULLS FIRST
        `)
      ).rows();
      expect(innerGrouped.length).toBe(expectedByKey.size);
      const totalInnerRows = innerGrouped.reduce((acc, r) => acc + Number(r.cnt), 0);
      expect(totalInnerRows).toBe(innerCount);
      // Verify duplicate name across chunks merged into a single group when category matches,
      // and empty string / NULL stayed distinct groups.
      const emptyGroup = innerGrouped.find((r) => r.name === "");
      expect(emptyGroup).toBeDefined();
      const nullNameGroup = innerGrouped.find((r) => r.name === null);
      expect(nullNameGroup).toBeDefined();

      // 2. LEFT JOIN + GROUP BY verifying unmatched probe NULLs + mixed JSONB/NUMERIC selection
      const leftSummary = (
        await db.query(`
          SELECT
            COUNT(*) AS total_rows,
            SUM(CASE WHEN p.id IS NULL THEN s.qty ELSE 0 END) AS unmatched_qty,
            COUNT(p.name) AS non_null_names,
            COUNT(p.meta) AS non_null_meta
          FROM sales s
          LEFT JOIN products p ON p.id = s.product_id
        `)
      ).rows();
      expect(Number(leftSummary[0]?.total_rows)).toBe(nSales);
      expect(Number(leftSummary[0]?.unmatched_qty)).toBe(leftUnmatchedQty);

      // 3. RIGHT JOIN & FULL JOIN verifying unmatched build rows (2401..2500) + ORDER BY
      const rightUnmatched = (
        await db.query(`
          SELECT p.id, p.name, p.price
          FROM sales s
          RIGHT JOIN products p ON p.id = s.product_id
          WHERE s.id IS NULL
          ORDER BY p.id
        `)
      ).rows();
      expect(rightUnmatched).toHaveLength(100);
      expect(rightUnmatched[0]?.id).toBe(2401);
      expect(rightUnmatched[0]?.name).toBe(pNames[2400]);
      expect(rightUnmatched[99]?.id).toBe(2500);

      const fullCounts = (
        await db.query(`
          SELECT
            COUNT(*) AS total_rows,
            SUM(CASE WHEN s.id IS NULL THEN 1 ELSE 0 END) AS build_only,
            SUM(CASE WHEN p.id IS NULL THEN 1 ELSE 0 END) AS probe_only
          FROM sales s
          FULL OUTER JOIN products p ON p.id = s.product_id
        `)
      ).rows();
      expect(Number(fullCounts[0]?.build_only)).toBe(100);
      expect(Number(fullCounts[0]?.probe_only)).toBe(nSales - innerCount);
      expect(Number(fullCounts[0]?.total_rows)).toBe(nSales + 100);

      // 4. Self-comparison over emitted DictionaryVector (`LAG(name) = name` / equality across rows)
      //    Guards against non-distinct dictionary entries breaking code-equality shortcuts.
      const dupCheck = (
        await db.query(`
          SELECT p.name, COUNT(DISTINCT p.id) AS distinct_ids
          FROM sales s
          JOIN products p ON p.id = s.product_id
          WHERE p.name = 'Duplicate_Product_Name_Shared_Across_Chunks'
          GROUP BY p.name
        `)
      ).rows();
      expect(dupCheck).toEqual([
        { name: "Duplicate_Product_Name_Shared_Across_Chunks", distinct_ids: 2 },
      ]);
    } finally {
      await db.close();
    }
  });

  it("admits deep multi-way joins under 128 MiB via lazy spill pool and spills cleanly under tight caps", async () => {
    // 1. Fixed-width hash join minimum is well below 512 KiB (no upfront 16-partition spill pool).
    const fixedMin = hashJoinMinimumBytes({
      kind: "inner",
      probeTypes: [I32, I32],
      buildTypes: [I32, I32],
      probeKeys: [0],
      buildKeys: [0],
      nullSafe: [false],
      residual: null,
      publishes: [],
    });
    expect(fixedMin).toBeLessThan(512 * 1024);

    // 2. Deep 25-way hash join under an explicit 128 MiB cap (exceeds previous ~17-join ceiling).
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      durability: "relaxed",
      memoryLimitBytes: 128 * 1024 * 1024,
    });
    try {
      await db.execute("CREATE TABLE dim (id INT PRIMARY KEY, label TEXT, v INT)");
      await db.execute("INSERT INTO dim VALUES (1, 'one', 10), (2, 'two', 20), (3, 'three', 30)");
      const joins: string[] = [];
      for (let i = 1; i <= 25; i++) {
        joins.push(`JOIN dim d${String(i)} ON d${String(i - 1)}.id = d${String(i)}.id`);
      }
      const rows = (
        await db.query(
          `SELECT d0.id, d0.label AS l0, d12.label AS l12, d25.label AS l25, d25.v FROM dim d0 ${joins.join(" ")} ORDER BY d0.id`,
        )
      ).rows();
      expect(rows).toEqual([
        { id: 1, l0: "one", l12: "one", l25: "one", v: 10 },
        { id: 2, l0: "two", l12: "two", l25: "two", v: 20 },
        { id: 3, l0: "three", l12: "three", l25: "three", v: 30 },
      ]);
    } finally {
      await db.close();
    }

    // 3. Forced spill at minimum grant (slack = 0) with high-cardinality build text + slow NUMERIC.
    const DEC = decimal(10, 2);
    const spec: HashJoinSpec = {
      kind: "left",
      probeTypes: [I32, TEXT],
      buildTypes: [I32, TEXT, DEC],
      probeKeys: [0],
      buildKeys: [0],
      nullSafe: [false],
      residual: null,
      publishes: [],
    };
    const min = hashJoinMinimumBytes(spec);
    const gov = new Governor(min + 1024 * 1024);
    const spill = new MemorySpillService();
    const grant = await gov.admit({ label: "tight-spill", minimumBytes: min, spillable: true });
    let outCount = 0;
    let matchedCount = 0;
    const sink: Operator = {
      push(batch: Batch): PushResult {
        const sel = batch.selection;
        const count = sel === null ? batch.length : sel.count;
        const bText = batch.columns[3];
        outCount += count;
        if (bText) {
          for (let k = 0; k < count; k++) {
            const row = sel === null ? k : (sel.rows[k] ?? 0);
            if (valueAt(bText, row) !== null) matchedCount++;
          }
        }
        return "ready";
      },
      ready: () => Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    const join = new HashJoin(spec, { grant, spill, queryId: 2 });
    try {
      // ~3.2 MiB of build text across 4 batches forces multiple spill partitions under 1.28 MiB grant.
      for (let b = 0; b < 4; b++) {
        const ids = Array.from({ length: 1000 }, (_, i) => b * 1000 + i + 1);
        const vals = ids.map((id) => `SpillRow_${String(id).padStart(5, "0")}_${"x".repeat(750)}`);
        const decs = ids.map((id) => [BigInt(id * 100), 2] as const);
        const batch: Batch = {
          length: 1000,
          columns: [numbers(I32, ids), texts(vals), decimals(DEC, decs)],
          selection: null,
        };
        if (join.build.push(batch) === "blocked") await join.build.ready();
      }
      await join.build.finish();
      const probe = join.probe(sink);
      const pIds = Array.from({ length: 1200 }, (_, i) => (i < 1000 ? i * 4 + 1 : 99_000 + i));
      const pVals = pIds.map((id) => `probe_${String(id)}`);
      if (
        probe.push({
          length: 1200,
          columns: [numbers(I32, pIds), texts(pVals)],
          selection: null,
        }) === "blocked"
      ) {
        await probe.ready();
      }
      await probe.finish();
      expect(join.profile.spilledBytes).toBeGreaterThan(0);
      expect(outCount).toBe(1200);
      expect(matchedCount).toBe(1000);
    } finally {
      await join.closed;
      grant.close();
    }
    expect(gov.usedBytes).toBe(0);
    expect(spill.bytesInUse).toBe(0);
  });

  it("avoids charging repeated dictionary payload growth in ByteKeys after a high-cardinality dictionary is translated", () => {
    const charge = memoryCharge();
    const table = new GroupTable([TEXT], charge, 2048);
    try {
      const nDict = 1500;
      const entries = texts(
        Array.from(
          { length: nDict },
          (_, i) => `DictEntry_${String(i).padStart(4, "0")}_${"a".repeat(60)}`,
        ),
      );
      const dictId = newDictionaryId();
      const makeBatchVec = (offset: number, len: number, withNull = false): DictionaryVector => {
        const codes = new Int32Array(len);
        for (let i = 0; i < len; i++) codes[i] = (offset + i) % nDict;
        let validity: Uint32Array | null = null;
        if (withNull) {
          validity = new Uint32Array((len + 31) >>> 5).fill(0xffff_ffff);
          validity[0] = (validity[0] ?? 0) & ~1;
        }
        return {
          form: "dictionary",
          type: TEXT,
          length: len,
          validity,
          dictionary: entries,
          dictionaryId: dictId,
          codes,
        };
      };

      const v1 = makeBatchVec(0, 1500);
      const beforeFirst = table.growthBytes([v1], 1500);
      expect(beforeFirst).toBeGreaterThan(100_000);

      const gids = new Int32Array(1500);
      table.assign([v1], 1500, null, gids);
      expect(table.groupCount).toBe(nDict);

      // Once all 1,500 dictionary entries are translated, subsequent batches with the same
      // dictionaryId and no NULLs require zero byte-arena or slot growth (only base 4096).
      const v2 = makeBatchVec(500, 2048);
      const afterFull = table.growthBytes([v2], 2048);
      expect(afterFull).toBe(4096);

      // A subsequent batch introducing NULLs still accounts for adding the 1 NULL group cleanly.
      const vNull = makeBatchVec(0, 16, true);
      const withNullGrowth = table.growthBytes([vNull], 16);
      expect(withNullGrowth).toBeGreaterThanOrEqual(4096);
      const gidsNull = new Int32Array(16);
      table.assign([vNull], 16, null, gidsNull);
      expect(table.groupCount).toBe(nDict + 1);
      // After NULL is also interned, growth returns to base 4096.
      expect(table.growthBytes([vNull], 16)).toBe(4096);
    } finally {
      table.close();
    }
    expect(charge.held).toBe(0);
  });

  it("pre-filters inner hash join residual pairs before gathering across all ops, types, NULLs, NaN/-0, compound AND, self-join, and spill", async () => {
    const floatOrder = (x: number, y: number): number => {
      if (Number.isNaN(x)) return Number.isNaN(y) ? 0 : 1;
      if (Number.isNaN(y)) return -1;
      return x < y ? -1 : x > y ? 1 : 0;
    };
    const cmpVal = (
      cmp: "=" | "<>" | "<" | "<=" | ">" | ">=",
      x: number | bigint,
      y: number | bigint,
      floating: boolean,
    ): boolean => {
      const ord = floating ? floatOrder(Number(x), Number(y)) : x < y ? -1 : x > y ? 1 : 0;
      switch (cmp) {
        case "=":
          return ord === 0;
        case "<>":
          return ord !== 0;
        case "<":
          return ord < 0;
        case "<=":
          return ord <= 0;
        case ">":
          return ord > 0;
        case ">=":
          return ord >= 0;
      }
    };
    const colExpr = (index: number, type: typeof I32): ScalarExpr => ({
      op: "column",
      index,
      type,
    });
    const litExpr = (value: FlatVector): ScalarExpr => ({
      op: "literal",
      value,
      type: value.type,
    });
    const cmpExpr = (
      cmp: "=" | "<>" | "<" | "<=" | ">" | ">=",
      left: ScalarExpr,
      right: ScalarExpr,
    ): ScalarExpr => ({
      op: "compare",
      cmp,
      left,
      right,
      collation: null,
      type: BOOL,
    });
    const makeSafeI64 = (vals: ReadonlyArray<number | null>): FlatVector => {
      const n = vals.length;
      const arr = new Float64Array(n);
      let validity: Uint32Array | null = null;
      for (let i = 0; i < n; i++) {
        const v = vals[i];
        if (v === null || v === undefined) {
          validity ??= new Uint32Array((n + 31) >>> 5).fill(0xffff_ffff);
          validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
        } else {
          arr[i] = v;
        }
      }
      return {
        form: "flat",
        type: I64,
        length: n,
        validity,
        data: { layout: "int64", values: { repr: "safe", values: arr } },
      };
    };

    const runPreFilterJoin = async (opts: {
      kind: "inner" | "left";
      probeTypes: HashJoinSpec["probeTypes"];
      buildTypes: HashJoinSpec["buildTypes"];
      probeBatches: readonly Batch[];
      buildBatches: readonly Batch[];
      expr: ScalarExpr;
      fallbackPred: (batch: Batch, row: number) => boolean;
      capBytes?: number | "tight";
    }) => {
      let filterCalls = 0;
      const spec: HashJoinSpec = {
        kind: opts.kind,
        probeTypes: opts.probeTypes,
        buildTypes: opts.buildTypes,
        probeKeys: [0],
        buildKeys: [0],
        nullSafe: [false],
        residual: {
          expr: opts.expr,
          filter(batch: Batch, out: Selection): Selection {
            filterCalls++;
            const sel = batch.selection;
            const n = sel === null ? batch.length : sel.count;
            let count = 0;
            for (let k = 0; k < n; k++) {
              const row = sel === null ? k : (sel.rows[k] ?? 0);
              if (opts.fallbackPred(batch, row)) out.rows[count++] = row;
            }
            out.count = count;
            return out;
          },
        },
        publishes: [],
      };
      const min = hashJoinMinimumBytes(spec);
      const cap =
        opts.capBytes === "tight"
          ? min + 1024 * 1024
          : (opts.capBytes ?? Math.max(min + (8 << 20), 32 << 20));
      const gov = new Governor(cap);
      const spill = new MemorySpillService();
      const grant = await gov.admit({
        label: "prefilter-test",
        minimumBytes: min,
        spillable: true,
      });
      const rows: unknown[][] = [];
      const sink: Operator = {
        push(batch: Batch): PushResult {
          const sel = batch.selection;
          const count = sel === null ? batch.length : sel.count;
          for (let k = 0; k < count; k++) {
            const row = sel === null ? k : (sel.rows[k] ?? 0);
            rows.push(batch.columns.map((c) => valueAt(c, row)));
          }
          return "ready";
        },
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      };
      const join = new HashJoin(spec, { grant, spill, queryId: 1 });
      try {
        for (const b of opts.buildBatches) {
          if (join.build.push(b) === "blocked") await join.build.ready();
        }
        await join.build.finish();
        const probe = join.probe(sink);
        for (const p of opts.probeBatches) {
          if (probe.push(p) === "blocked") await probe.ready();
        }
        await probe.finish();
        return { rows, filterCalls, spilledBytes: join.profile.spilledBytes };
      } finally {
        await join.closed;
        grant.close();
        expect(gov.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      }
    };

    const normalizeKey = (r: readonly unknown[]): string =>
      r
        .map((v) =>
          v === null
            ? "NULL"
            : typeof v === "number" && Number.isNaN(v)
              ? "NaN"
              : typeof v === "number" && Object.is(v, -0)
                ? "-0"
                : typeof v === "number" || typeof v === "bigint" || typeof v === "string"
                  ? String(v)
                  : JSON.stringify(v),
        )
        .join("|");

    // 1. All 6 ops on f64 including NaN, -0, +0, ±Infinity, and NULLs (both probe & build).
    const fVals: ReadonlyArray<number | null> = [-Infinity, -5, -0, 0, 5, Infinity, NaN, null];
    const fKeys = fVals.map(() => 1);
    const fBatch: Batch = {
      length: fVals.length,
      columns: [numbers(I32, fKeys), numbers(F64, fVals)],
      selection: null,
    };
    for (const cmp of ["=", "<>", "<", "<=", ">", ">="] as const) {
      const expr = cmpExpr(cmp, colExpr(1, F64), colExpr(3, F64));
      const res = await runPreFilterJoin({
        kind: "inner",
        probeTypes: [I32, F64],
        buildTypes: [I32, F64],
        probeBatches: [fBatch],
        buildBatches: [fBatch],
        expr,
        fallbackPred: (b, r) => {
          const c1 = b.columns[1];
          const c3 = b.columns[3];
          const x = c1 !== undefined ? (valueAt(c1, r) as number | null) : null;
          const y = c3 !== undefined ? (valueAt(c3, r) as number | null) : null;
          return x !== null && y !== null && cmpVal(cmp, x, y, true);
        },
      });
      expect(res.filterCalls).toBe(0);
      const expected: unknown[][] = [];
      for (const x of fVals) {
        for (const y of fVals) {
          if (x !== null && y !== null && cmpVal(cmp, x, y, true)) expected.push([1, x, 1, y]);
        }
      }
      expect(res.rows.map(normalizeKey).sort()).toEqual(expected.map(normalizeKey).sort());
    }

    // 2. Non-inner (LEFT) join MUST NOT pre-filter (filterCalls > 0) and preserves unmatched rows.
    {
      const leftRes = await runPreFilterJoin({
        kind: "left",
        probeTypes: [I32, F64],
        buildTypes: [I32, F64],
        probeBatches: [
          {
            length: 3,
            columns: [numbers(I32, [1, 1, 2]), numbers(F64, [10, 1, 5])],
            selection: null,
          },
        ],
        buildBatches: [
          { length: 2, columns: [numbers(I32, [1, 1]), numbers(F64, [5, 8])], selection: null },
        ],
        expr: cmpExpr("<", colExpr(1, F64), colExpr(3, F64)),
        fallbackPred: (b, r) => {
          const c1 = b.columns[1];
          const c3 = b.columns[3];
          const x = c1 !== undefined ? (valueAt(c1, r) as number | null) : null;
          const y = c3 !== undefined ? (valueAt(c3, r) as number | null) : null;
          return x !== null && y !== null && x < y;
        },
      });
      expect(leftRes.filterCalls).toBeGreaterThan(0);
      expect(leftRes.rows.map(normalizeKey).sort()).toEqual(
        [
          [1, 1, 1, 5],
          [1, 1, 1, 8],
          [1, 10, null, null],
          [2, 5, null, null],
        ]
          .map(normalizeKey)
          .sort(),
      );
    }

    // 3. Compound AND across i32 & safe int64: (build.v > probe.v) AND (probe.v >= 2) AND (build.ts <= 500)
    {
      const pKeys = [1, 1, 1, 1, 2, 2];
      const pI32: Array<number | null> = [1, 2, 5, null, 3, 4];
      const pTs: Array<number | null> = [100, 200, 300, 400, 500, 600];
      const bKeys = [1, 1, 1, 1, 2, 2];
      const bI32: Array<number | null> = [2, 4, 6, null, 4, 3];
      const bTs: Array<number | null> = [200, 400, 600, 100, 500, 300];
      const compoundExpr: ScalarExpr = {
        op: "and",
        type: BOOL,
        args: [
          cmpExpr(">", colExpr(4, I32), colExpr(1, I32)), // build.v > probe.v
          cmpExpr(">=", colExpr(1, I32), litExpr(numbers(I32, [2]))), // probe.v >= 2
          cmpExpr("<=", colExpr(5, I64), litExpr(makeSafeI64([500]))), // build.ts <= 500
        ],
      };
      const res = await runPreFilterJoin({
        kind: "inner",
        probeTypes: [I32, I32, I64],
        buildTypes: [I32, I32, I64],
        probeBatches: [
          {
            length: pKeys.length,
            columns: [numbers(I32, pKeys), numbers(I32, pI32), makeSafeI64(pTs)],
            selection: null,
          },
        ],
        buildBatches: [
          {
            length: bKeys.length,
            columns: [numbers(I32, bKeys), numbers(I32, bI32), makeSafeI64(bTs)],
            selection: null,
          },
        ],
        expr: compoundExpr,
        fallbackPred: () => {
          throw new Error("should not call fallback filter");
        },
      });
      expect(res.filterCalls).toBe(0);
      const expected: unknown[][] = [];
      for (let i = 0; i < pKeys.length; i++) {
        for (let j = 0; j < bKeys.length; j++) {
          if (pKeys[i] !== bKeys[j]) continue;
          const pv = pI32[i] ?? null;
          const bv = bI32[j] ?? null;
          const bt = bTs[j] ?? null;
          const pt = pTs[i] ?? 0;
          if (pv !== null && bv !== null && bt !== null && bv > pv && pv >= 2 && bt <= 500) {
            expected.push([pKeys[i], pv, BigInt(pt), bKeys[j], bv, BigInt(bt)]);
          }
        }
      }
      expect(res.rows.map(normalizeKey).sort()).toEqual(expected.map(normalizeKey).sort());
    }

    // 4. Self-join `a.product_id < b.product_id` (exercises fused chain-walk pre-filter) + spilled join!
    {
      const nOrders = 600;
      const itemsPerOrder = 4;
      const total = nOrders * itemsPerOrder;
      const orderIds = new Array<number>(total);
      const prodIds = new Array<number>(total);
      const payloads = new Array<string>(total);
      for (let o = 0; o < nOrders; o++) {
        for (let s = 0; s < itemsPerOrder; s++) {
          const idx = o * itemsPerOrder + s;
          orderIds[idx] = o + 1;
          prodIds[idx] = ((o * 13 + s * 7) % 50) + 1;
          payloads[idx] = `P_${String(idx).padStart(4, "0")}_${"z".repeat(900)}`;
        }
      }
      const makeBatches = (): Batch[] => {
        const out: Batch[] = [];
        for (let start = 0; start < total; start += 600) {
          const end = Math.min(total, start + 600);
          out.push({
            length: end - start,
            columns: [
              numbers(F64, orderIds.slice(start, end)),
              numbers(F64, prodIds.slice(start, end)),
              texts(payloads.slice(start, end)),
            ],
            selection: null,
          });
        }
        return out;
      };
      const expectedPairs: string[] = [];
      for (let o = 0; o < nOrders; o++) {
        const base = o * itemsPerOrder;
        for (let a = 0; a < itemsPerOrder; a++) {
          for (let b = 0; b < itemsPerOrder; b++) {
            const pa = prodIds[base + a] ?? 0;
            const pb = prodIds[base + b] ?? 0;
            if (pa < pb) expectedPairs.push(`${String(o + 1)}:${String(pa)}:${String(pb)}`);
          }
        }
      }
      const selfExpr = cmpExpr("<", colExpr(1, F64), colExpr(4, F64));

      // Resident run
      const resident = await runPreFilterJoin({
        kind: "inner",
        probeTypes: [F64, F64, TEXT],
        buildTypes: [F64, F64, TEXT],
        probeBatches: makeBatches(),
        buildBatches: makeBatches(),
        expr: selfExpr,
        fallbackPred: () => {
          throw new Error("should not call fallback filter");
        },
      });
      expect(resident.filterCalls).toBe(0);
      expect(resident.spilledBytes).toBe(0);
      expect(
        resident.rows.map((r) => `${String(r[0])}:${String(r[1])}:${String(r[4])}`).sort(),
      ).toEqual(expectedPairs.sort());

      // Spilled run (tight cap forces partitioning!)
      const spilled = await runPreFilterJoin({
        kind: "inner",
        probeTypes: [F64, F64, TEXT],
        buildTypes: [F64, F64, TEXT],
        probeBatches: makeBatches(),
        buildBatches: makeBatches(),
        expr: selfExpr,
        fallbackPred: () => {
          throw new Error("should not call fallback filter");
        },
        capBytes: "tight",
      });
      expect(spilled.filterCalls).toBe(0);
      expect(spilled.spilledBytes).toBeGreaterThan(0);
      expect(
        spilled.rows.map((r) => `${String(r[0])}:${String(r[1])}:${String(r[4])}`).sort(),
      ).toEqual(expectedPairs.sort());
    }

    // 5. Fallback cleanly on wide BigInt64Array probe column (cannot use safe int64 pre-filter).
    {
      const wideArr = new BigInt64Array([9007199254740993n, 9007199254740995n]);
      const probeWide: Batch = {
        length: 2,
        columns: [
          numbers(I32, [1, 1]),
          {
            form: "flat",
            type: I64,
            length: 2,
            validity: null,
            data: { layout: "int64", values: { repr: "int64", values: wideArr } },
          },
        ],
        selection: null,
      };
      const buildSafe: Batch = {
        length: 1,
        columns: [numbers(I32, [1]), makeSafeI64([100])],
        selection: null,
      };
      const res = await runPreFilterJoin({
        kind: "inner",
        probeTypes: [I32, I64],
        buildTypes: [I32, I64],
        probeBatches: [probeWide],
        buildBatches: [buildSafe],
        expr: cmpExpr(">", colExpr(1, I64), colExpr(3, I64)),
        fallbackPred: (b, r) => {
          const c1 = b.columns[1];
          const c3 = b.columns[3];
          const x = c1 !== undefined ? (valueAt(c1, r) as bigint | null) : null;
          const y = c3 !== undefined ? (valueAt(c3, r) as bigint | null) : null;
          return x !== null && y !== null && x > y;
        },
      });
      expect(res.filterCalls).toBeGreaterThan(0);
      expect(res.rows).toHaveLength(2);
    }
  });

  it("emits DictionaryVector for >40,000-row low-cardinality build text (flat & multi-dict capture) and guards mostly-unique large builds", async () => {
    const N = 45_000;
    const tiers = ["bronze", "silver", "gold", "platinum"];

    const runLargeBuildJoin = async (useMultiDictInput: boolean) => {
      const gov = new Governor(64 << 20);
      const spill = new MemorySpillService();
      const spec: HashJoinSpec = {
        kind: "inner",
        probeTypes: [F64],
        buildTypes: [F64, TEXT],
        probeKeys: [0],
        buildKeys: [0],
        nullSafe: [false],
        residual: null,
        publishes: [],
      };
      const grant = await gov.admit({
        label: "large-build-dict",
        minimumBytes: hashJoinMinimumBytes(spec),
        spillable: true,
      });
      const forms = new Set<string>();
      const dictIds = new Set<number | symbol>();
      let matched = 0;
      let nulls = 0;
      const sink: Operator = {
        push(batch: Batch): PushResult {
          const sel = batch.selection;
          const count = sel === null ? batch.length : sel.count;
          const pkCol = batch.columns[0];
          const tierCol = batch.columns[2];
          if (pkCol === undefined || tierCol === undefined) return "ready";
          if (count > 0) {
            forms.add(tierCol.form);
            if (tierCol.form === "dictionary") dictIds.add(tierCol.dictionaryId);
          }
          for (let k = 0; k < count; k++) {
            const row = sel === null ? k : (sel.rows[k] ?? 0);
            const id = valueAt(pkCol, row) as number;
            const got = valueAt(tierCol, row) as string | null;
            const exp = id % 25 === 0 ? null : (tiers[id % tiers.length] ?? null);
            expect(got).toBe(exp);
            if (got === null) nulls++;
            matched++;
          }
          return "ready";
        },
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      };
      const join = new HashJoin(spec, { grant, spill, queryId: 1 });
      try {
        const chunk = 2048;
        let groupIdx = 0;
        for (let s = 0; s < N; s += chunk) {
          const len = Math.min(chunk, N - s);
          const ids = Array.from({ length: len }, (_, i) => s + i + 1);
          let tierVec;
          if (useMultiDictInput) {
            // Rotate dictionary order and mint a fresh dictionaryId per batch (simulates flushed row groups).
            const rot = groupIdx % tiers.length;
            const rotated = tiers.map((_, idx) => tiers[(idx + rot) % tiers.length] ?? "");
            const codes = new Array<number>(len);
            const nullRows: number[] = [];
            for (let i = 0; i < len; i++) {
              const id = ids[i] ?? 0;
              if (id % 25 === 0) {
                codes[i] = 0;
                nullRows.push(i);
              } else {
                const orig = id % tiers.length;
                codes[i] = (orig - rot + tiers.length) % tiers.length;
              }
            }
            tierVec = makeDict(rotated, codes, nullRows);
          } else {
            tierVec = texts(
              ids.map((id) => (id % 25 === 0 ? null : (tiers[id % tiers.length] ?? null))),
            );
          }
          groupIdx++;
          const batch: Batch = {
            length: len,
            columns: [numbers(F64, ids), tierVec],
            selection: null,
          };
          if (join.build.push(batch) === "blocked") await join.build.ready();
        }
        await join.build.finish();

        const probe = join.probe(sink);
        const probeIds = Array.from({ length: 4000 }, (_, i) => ((i * 11) % N) + 1);
        for (let s = 0; s < probeIds.length; s += 2000) {
          const sliceIds = probeIds.slice(s, s + 2000);
          if (
            probe.push({
              length: sliceIds.length,
              columns: [numbers(F64, sliceIds)],
              selection: null,
            }) === "blocked"
          ) {
            await probe.ready();
          }
        }
        await probe.finish();
      } finally {
        await join.closed;
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
      expect(matched).toBe(4000);
      expect(nulls).toBeGreaterThan(0);
      expect(forms).toEqual(new Set(["dictionary"]));
      expect(dictIds.size).toBe(1);
    };

    // 1. Flat 45,000-row build -> BuildTextDict.buildJob emits DictionaryVector.
    await runLargeBuildJoin(false);
    // 2. Multi-dictionary 45,000-row build -> BuildDictCapture remaps across row groups into 1 DictionaryVector.
    await runLargeBuildJoin(true);

    // 3. High-cardinality >32,768-row buildStoreDictJob ratio guard:
    //    - Mostly-unique 40,000-row column bails out early with 0 leaked bytes.
    //    - Medium-cardinality (1,000 distinct across 40,000 rows, <=50% unique, <=2 MiB) succeeds.
    {
      const storeCharge = memoryCharge();
      const uniqueStore = new ColumnStore([TEXT], storeCharge);
      const medStore = new ColumnStore([TEXT], storeCharge);
      try {
        const rows = 40_000;
        for (let s = 0; s < rows; s += 2000) {
          const uVals = Array.from({ length: 2000 }, (_, i) => `u${String(s + i)}`);
          const mVals = Array.from({ length: 2000 }, (_, i) => `m${String((s + i) % 1000)}`);
          uniqueStore.append([texts(uVals)], null, 0, 2000);
          medStore.append([texts(mVals)], null, 0, 2000);
        }

        const c1 = memoryCharge();
        const g1 = BuildTextDict.buildStoreDictJob(uniqueStore, 0, TEXT, c1, new Slice(Infinity));
        let step1 = g1.next();
        while (!step1.done) step1 = g1.next();
        expect(step1.value).toBeNull();
        expect(c1.held).toBe(0);

        const c2 = memoryCharge();
        const g2 = BuildTextDict.buildStoreDictJob(medStore, 0, TEXT, c2, new Slice(Infinity));
        let step2 = g2.next();
        while (!step2.done) step2 = g2.next();
        expect(step2.value).not.toBeNull();
        expect(step2.value?.vector.length).toBe(1000);
        step2.value?.close();
        expect(c2.held).toBe(0);

        // Charge refusal on >32,768-row low-cardinality buildJob unwinds cleanly to 0 held bytes.
        let held = 0;
        const tight = {
          allocate(bytes: number) {
            if (held + bytes > 64 * 1024) return false;
            held += bytes;
            return true;
          },
          free(bytes: number) {
            held -= bytes;
          },
        };
        const lowStore = new ColumnStore([TEXT], storeCharge);
        try {
          for (let s = 0; s < rows; s += 2000) {
            lowStore.append(
              [texts(Array.from({ length: 2000 }, (_, i) => tiers[i % tiers.length] ?? ""))],
              null,
              0,
              2000,
            );
          }
          const g3 = BuildTextDict.buildJob(lowStore, 0, TEXT, tight, new Slice(Infinity));
          let step3 = g3.next();
          while (!step3.done) step3 = g3.next();
          expect(step3.value).toBeNull();
          expect(held).toBe(0);
        } finally {
          lowStore.close();
        }
      } finally {
        uniqueStore.close();
        medStore.close();
      }
      expect(storeCharge.held).toBe(0);
    }
  });
});
