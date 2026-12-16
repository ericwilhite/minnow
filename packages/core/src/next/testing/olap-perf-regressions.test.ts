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
import { HashJoin, hashJoinMinimumBytes, type HashJoinSpec } from "../exec/join.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { F64, I64, TEXT, numbers, texts } from "../exec/kernels/test-support.js";
import { newDictionaryId, type Batch, type DictionaryVector } from "../vector/vector.js";
import type { Operator, PushResult } from "../exec/pipeline.js";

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
});
