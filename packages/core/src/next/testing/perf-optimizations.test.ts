/**
 * Focused correctness and regression tests for the cross-cutting execution, page-selection,
 * full-text search, and bulk-write optimizations.
 */
import { describe, expect, it } from "vitest";
import { compileAsciiFtsQuery, scanAsciiUtf8Cell, tokenize } from "../../full-text/semantics.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { GroupTable } from "../exec/agg/groups.js";
import { PrimitiveDistinct } from "../exec/agg/primitive-distinct.js";
import { KeyDelta } from "../write/key-hash.js";
import { hashKey, KEY_BLOOM_SEED } from "../write/key-hashes.js";
import { F64, I32, TEXT, numbers, texts } from "../exec/kernels/test-support.js";
import { newDictionaryId, type DictionaryVector, type Selection } from "../vector/vector.js";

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

function makeDict(entries: readonly string[], codes: readonly number[]): DictionaryVector {
  return {
    form: "dictionary",
    type: TEXT,
    length: codes.length,
    validity: null,
    codes: Int32Array.from(codes),
    dictionary: texts(entries),
    dictionaryId: newDictionaryId(),
  };
}

describe("cross-cutting execution & write optimizations", () => {
  describe("TupleKeys wide direct, primary-column FD (4-6 keys), and fused lazy dictionary lookup", () => {
    it("handles 3-key and 4-key direct lookups and 4/5/6-key primary FD with collision fallback", () => {
      for (const width of [3, 4, 5, 6] as const) {
        const charge = memoryCharge();
        const types = Array.from({ length: width }, () => I32);
        const table = new GroupTable(types, charge);
        try {
          // Exceed DIRECT_BITS (20) on width >= 4 by using >= 64 distinct values in col 0..3.
          const n = width >= 4 ? 120 : 12;
          const b0Cols = Array.from({ length: width }, (_, c) =>
            numbers(
              I32,
              Array.from({ length: n }, (_, i) => (c === 0 ? i : (i * (c + 1)) % 37)),
            ),
          );
          const gids0 = new Int32Array(n);
          table.assign(b0Cols, n, null, gids0);
          expect(table.groupCount).toBe(n);

          // Re-probe same tuples with a selection to exercise both dense and selected paths.
          const sel: Selection = {
            rows: Uint16Array.from({ length: Math.floor(n / 2) }, (_, k) => k * 2),
            count: Math.floor(n / 2),
          };
          const gids1 = new Int32Array(n);
          table.assign(b0Cols, n, sel, gids1);
          for (let k = 0; k < sel.count; k++) {
            const row = sel.rows[k] ?? 0;
            expect(gids1[row]).toBe(gids0[row]);
          }

          // Trigger a functional-dependency collision on col 0 (same primary key, different col 1).
          const collideCols = Array.from({ length: width }, (_, c) =>
            numbers(
              I32,
              Array.from({ length: 4 }, (_, i) =>
                c === 0 ? i : c === 1 ? 999 : (i * (c + 1)) % 37,
              ),
            ),
          );
          const gids2 = new Int32Array(4);
          table.assign(collideCols, 4, null, gids2);
          expect(table.groupCount).toBe(n + 4);
          for (let i = 0; i < 4; i++) expect(gids2[i]).toBe(n + i);
        } finally {
          table.close();
        }
        expect(charge.held).toBe(0);
      }
    });

    it("fuses lazy 2-key dictionary translation without inspecting unused dictionary entries", () => {
      const charge = memoryCharge();
      const table = new GroupTable([TEXT, TEXT], charge);
      try {
        const catEntries = ["books", "games", "home", "tools"];
        const prodEntries = Array.from({ length: 64 }, (_, i) => `prod_${String(i)}`);
        // Batch 0 warms #direct to fit 4 x 64 while leaving entries 40..63 untranslated.
        const catDict = texts(catEntries);
        const prodDict = texts(prodEntries);
        const catId = newDictionaryId();
        const prodId = newDictionaryId();

        const b0A: DictionaryVector = {
          form: "dictionary",
          type: TEXT,
          length: 40,
          validity: null,
          codes: Int32Array.from({ length: 40 }, (_, i) => i % 4),
          dictionary: catDict,
          dictionaryId: catId,
        };
        const b0B: DictionaryVector = {
          form: "dictionary",
          type: TEXT,
          length: 40,
          validity: null,
          codes: Int32Array.from({ length: 40 }, (_, i) => i),
          dictionary: prodDict,
          dictionaryId: prodId,
        };
        const g0 = new Int32Array(40);
        table.assign([b0A, b0B], 40, null, g0);
        expect(table.groupCount).toBe(40);

        // Batch 1 hits dictionaries2Lazy (remB = 24 > 0, fitsCurrent2(4, 64) is true):
        // translates code 45 lazily while leaving 46..63 untouched.
        const b1A: DictionaryVector = {
          form: "dictionary",
          type: TEXT,
          length: 4,
          validity: null,
          codes: Int32Array.from([0, 1, 2, 1]),
          dictionary: catDict,
          dictionaryId: catId,
        };
        const b1B: DictionaryVector = {
          form: "dictionary",
          type: TEXT,
          length: 4,
          validity: null,
          codes: Int32Array.from([0, 45, 2, 45]),
          dictionary: prodDict,
          dictionaryId: prodId,
        };
        const g1 = new Int32Array(4);
        table.assign([b1A, b1B], 4, null, g1);
        expect(g1[0]).toBe(g0[0]);
        expect(g1[2]).toBe(g0[2]);
        expect(g1[1]).toBe(40);
        expect(g1[3]).toBe(40);
        expect(table.groupCount).toBe(41);

        // Selected batch on lazy path (code 50 lazily translated).
        const sel: Selection = { rows: Uint16Array.from([1, 3]), count: 2 };
        const b2A = makeDict(catEntries, [0, 3, 0, 3]);
        const b2B: DictionaryVector = {
          form: "dictionary",
          type: TEXT,
          length: 4,
          validity: null,
          codes: Int32Array.from([60, 50, 61, 50]),
          dictionary: prodDict,
          dictionaryId: prodId,
        };
        const g2 = new Int32Array(4);
        table.assign([b2A, b2B], 4, sel, g2);
        expect(g2[1]).toBe(41);
        expect(g2[3]).toBe(41);
        expect(table.groupCount).toBe(42);
      } finally {
        table.close();
      }
      expect(charge.held).toBe(0);
    });

    it("handles fused direct-probe (dict, f64/i32) in both orders with clean bailout on misses, -0, fractional, NaN", () => {
      for (const dictFirst of [true, false]) {
        for (const numType of [F64, I32] as const) {
          const charge = memoryCharge();
          const types = dictFirst ? [TEXT, numType] : [numType, TEXT];
          const table = new GroupTable(types, charge);
          try {
            const cats = ["a", "b", "c", "d"];
            const catDict = texts(cats);
            const catId = newDictionaryId();
            const makeCat = (codes: number[]): DictionaryVector => ({
              form: "dictionary",
              type: TEXT,
              length: codes.length,
              validity: null,
              codes: Int32Array.from(codes),
              dictionary: catDict,
              dictionaryId: catId,
            });
            // Batch 1: seed direct tables with all 4 categories and numeric keys 0..9.
            const c0: number[] = [];
            const n0: number[] = [];
            for (let i = 0; i < 40; i++) {
              c0.push(i & 3);
              n0.push(i % 10);
            }
            const g0 = new Int32Array(40);
            const v0 = dictFirst
              ? [makeCat(c0), numbers(numType, n0)]
              : [numbers(numType, n0), makeCat(c0)];
            table.assign(v0, 40, null, g0);
            expect(table.groupCount).toBe(20); // (i&3) and (i%10) have same parity -> 20 pairs

            // Batch 2: 100% hit batch (hits probeDictAndDirectF64 / probeDictAndDirectI32, including -0 for f64).
            const c1 = [0, 1, 2, 3, 0];
            const n1 = numType === F64 ? [-0, 1, 2, 3, 0] : [0, 1, 2, 3, 0];
            const g1 = new Int32Array(5);
            const v1 = dictFirst
              ? [makeCat(c1), numbers(numType, n1)]
              : [numbers(numType, n1), makeCat(c1)];
            table.assign(v1, 5, null, g1);
            expect(g1[0]).toBe(g0[0]);
            expect(g1[4]).toBe(g0[0]);
            expect(g1[1]).toBe(g0[1]);
            expect(table.groupCount).toBe(20);

            // Batch 3: selected hit batch.
            const sel: Selection = { rows: Uint16Array.from([1, 3]), count: 2 };
            const gSel = new Int32Array(5);
            table.assign(v1, 5, sel, gSel);
            expect(gSel[1]).toBe(g0[1]);
            expect(gSel[3]).toBe(g0[3]);
            expect(table.groupCount).toBe(20);

            // Batch 4: bailout on unseen pair (0, 1) + out-of-range key (50000) + fractional/NaN for f64.
            const c2 = numType === F64 ? [0, 0, 1, 2, 2] : [0, 0, 1];
            const n2 = numType === F64 ? [1, 50_000, 1.5, Number.NaN, Number.NaN] : [1, 50_000, -5];
            const g2 = new Int32Array(c2.length);
            const v2 = dictFirst
              ? [makeCat(c2), numbers(numType, n2)]
              : [numbers(numType, n2), makeCat(c2)];
            table.assign(v2, c2.length, null, g2);
            if (numType === F64) {
              expect(g2[3]).toBe(g2[4]); // NaN == NaN in GROUP BY
              expect(table.groupCount).toBe(24);
            } else {
              expect(table.groupCount).toBe(23);
            }
          } finally {
            table.close();
          }
          expect(charge.held).toBe(0);
        }
      }
    });
  });

  describe("PrimitiveDistinct nullable f64 clz32 skipping and lazy bitset arrays", () => {
    it("deduplicates nullable f64 with bitset promotion and strict charge release", () => {
      const charge = memoryCharge();
      const distinct = new PrimitiveDistinct(F64, charge);
      try {
        // Drive group 0 past bitset promotion (> 2048 distinct dense positive ints) with NULLs interleaved.
        const total = 2600;
        const vals: Array<number | null> = [];
        const gids = new Int32Array(total * 2);
        for (let i = 0; i < total; i++) {
          vals.push(i, null);
        }
        const batchSize = 512;
        const out: Selection = { rows: new Uint16Array(batchSize), count: 0 };
        let seen = 0;
        for (let off = 0; off < vals.length; off += batchSize) {
          const len = Math.min(batchSize, vals.length - off);
          const slice = numbers(F64, vals.slice(off, off + len));
          const gb = gids.subarray(0, len);
          distinct.growthBytes(slice, len, 1);
          seen += distinct.filter(slice, gb, len, null, false, out).count;
        }
        expect(seen).toBe(total);
        // Re-feeding duplicates + NULLs must emit 0 new rows.
        const dup = numbers(F64, [0, null, 15, null, total - 1, null]);
        distinct.growthBytes(dup, 6, 1);
        expect(
          distinct.filter(dup, new Int32Array(6), 6, null, false, {
            rows: new Uint16Array(6),
            count: 0,
          }).count,
        ).toBe(0);
        // Wide float (fractional + NaN + -0) triggers demotion/upgrade cleanly.
        const wide = numbers(F64, [-0, 0, 1.5, 1.5, Number.NaN, Number.NaN, null]);
        distinct.growthBytes(wide, 7, 1);
        expect(
          distinct.filter(wide, new Int32Array(7), 7, null, false, {
            rows: new Uint16Array(7),
            count: 0,
          }).count,
        ).toBe(2);
      } finally {
        distinct.close();
      }
      expect(charge.held).toBe(0);
    });
  });

  describe("Hash join LEFT JOIN column pruning and filtered chain f64 NaN/chunk semantics", () => {
    it("prunes unread LEFT JOIN columns and matches PostgreSQL on multi-match & unmatched rows", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
      try {
        await db.execute("CREATE TABLE l (id DOUBLE PRECISION, grp TEXT, pad TEXT)");
        await db.execute(
          "CREATE TABLE r (id DOUBLE PRECISION, l_id DOUBLE PRECISION, v DOUBLE PRECISION)",
        );
        await db.insert("l", [
          { id: 1, grp: "a", pad: "p1" },
          { id: 2, grp: "a", pad: "p2" },
          { id: 3, grp: "b", pad: "p3" },
          { id: 4, grp: "b", pad: "p4" },
        ]);
        await db.insert("r", [
          { id: 10, l_id: 1, v: 5 },
          { id: 11, l_id: 1, v: 7 },
          { id: 12, l_id: 3, v: 2 },
        ]);
        const rows = (
          await db.query(
            `SELECT l.grp,
                    COUNT(*) AS total,
                    SUM(CASE WHEN r.id IS NULL THEN 1 ELSE 0 END) AS misses,
                    SUM(COALESCE(r.v, 0)) AS sum_v
             FROM l LEFT JOIN r ON r.l_id = l.id
             GROUP BY l.grp ORDER BY l.grp`,
          )
        ).rows();
        expect(rows).toEqual([
          { grp: "a", total: 3, misses: 1, sum_v: 12 },
          { grp: "b", total: 2, misses: 1, sum_v: 2 },
        ]);
      } finally {
        await db.close();
      }
    });

    it("evaluates pre-filtered f64 chain joins across all 6 comparisons including NaN, -0, Infinity", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
      try {
        await db.execute("CREATE TABLE t (k INT, x DOUBLE PRECISION)");
        await db.insert("t", [
          { k: 1, x: -Infinity },
          { k: 1, x: -0 },
          { k: 1, x: 1 },
          { k: 1, x: Infinity },
          { k: 1, x: Number.NaN },
        ]);
        // PostgreSQL NaN ordering: NaN > Infinity, NaN = NaN, -0 = 0.
        for (const [op, expected] of [
          ["<", 10], // 5 choose 2 strict pairs: (-Inf < -0 < 1 < Inf < NaN) -> 4+3+2+1 = 10
          ["<=", 15], // 10 strict + 5 equal (including NaN = NaN)
          [">", 10],
          [">=", 15],
          ["=", 5],
          ["<>", 20],
        ] as const) {
          const rows = (
            await db.query(`SELECT COUNT(*) AS n FROM t a JOIN t b ON a.k = b.k AND a.x ${op} b.x`)
          ).rows();
          expect(rows[0]?.n, `operator ${op}`).toBe(expected);
        }
      } finally {
        await db.close();
      }
    });
  });

  describe("Temporal, arithmetic, logic, COALESCE, and plain i64/f64 page selection edge cases", () => {
    it("matches exact DATE_TRUNC('month') and EXTRACT day-boundary semantics across centuries", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
      try {
        await db.execute("CREATE TABLE ts (id INT, t TIMESTAMP)");
        await db.insert("ts", [
          { id: 1, t: new Date("1899-12-31T23:59:59.999Z") },
          { id: 2, t: new Date("1904-02-29T00:00:00.000Z") },
          { id: 3, t: new Date("1999-12-31T23:59:59.999Z") },
          { id: 4, t: new Date("2000-01-01T00:00:00.000Z") },
          { id: 5, t: new Date("2000-02-29T23:59:59.999Z") },
          { id: 6, t: new Date("2099-12-31T23:59:59.999Z") },
          { id: 7, t: new Date("2101-03-01T00:00:00.000Z") },
        ]);
        const rows = (
          await db.query(
            `SELECT id,
                    DATE_TRUNC('month', t) AS m,
                    EXTRACT(year FROM t)::INT AS y,
                    EXTRACT(month FROM t)::INT AS mo,
                    EXTRACT(day FROM t)::INT AS d,
                    EXTRACT(year FROM t) * 12 + EXTRACT(month FROM t) AS ym
             FROM ts ORDER BY id`,
          )
        ).rows();
        const normTs = (v: unknown): string => {
          if (v instanceof Date) return v.toISOString();
          const s = String(v).replace(" ", "T");
          return new Date(s.endsWith("Z") ? s : `${s}Z`).toISOString();
        };
        expect(rows.map((r) => [r.id, normTs(r.m), r.y, r.mo, r.d, Number(r.ym)])).toEqual([
          [1, "1899-12-01T00:00:00.000Z", 1899, 12, 31, 1899 * 12 + 12],
          [2, "1904-02-01T00:00:00.000Z", 1904, 2, 29, 1904 * 12 + 2],
          [3, "1999-12-01T00:00:00.000Z", 1999, 12, 31, 1999 * 12 + 12],
          [4, "2000-01-01T00:00:00.000Z", 2000, 1, 1, 2000 * 12 + 1],
          [5, "2000-02-01T00:00:00.000Z", 2000, 2, 29, 2000 * 12 + 2],
          [6, "2099-12-01T00:00:00.000Z", 2099, 12, 31, 2099 * 12 + 12],
          [7, "2101-03-01T00:00:00.000Z", 2101, 3, 1, 2101 * 12 + 3],
        ]);
      } finally {
        await db.close();
      }
    });

    it("preserves IS NULL/NOT NULL word boundaries, COALESCE short-circuit, and AND/OR 3VL", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
      try {
        await db.execute("CREATE TABLE w (id INT, x DOUBLE PRECISION)");
        const rows = Array.from({ length: 65 }, (_, i) => ({
          id: i,
          x: i === 0 || i === 31 || i === 32 || i === 64 ? null : i,
        }));
        await db.insert("w", rows);
        const qRows = (
          await db.query(
            `SELECT COUNT(*) FILTER (WHERE x IS NULL) AS nulls,
                    COUNT(*) FILTER (WHERE x IS NOT NULL) AS non_nulls,
                    SUM(COALESCE(x, -1)) AS coal_const,
                    COUNT(*) FILTER (WHERE id >= 10 AND id <= 40 AND id <> 20) AS conj
             FROM w`,
          )
        ).rows();
        expect(qRows[0]).toEqual({
          nulls: 4,
          non_nulls: 61,
          coal_const: rows.reduce((acc, r) => acc + (r.x ?? -1), 0),
          conj: 30,
        });
        // Short-circuit: COALESCE(x, 1 / 0) must NOT divide by zero when every row is non-null.
        const sc = (
          await db.query("SELECT SUM(COALESCE(x, 1 / 0)) AS s FROM w WHERE x IS NOT NULL")
        ).rows();
        expect(sc[0]?.s).toBe(rows.reduce((acc, r) => acc + (r.x ?? 0), 0));
      } finally {
        await db.close();
      }
    });

    it("evaluates plain i64 and f64 page predicates including extremes, NaN, and nulls", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
      try {
        await db.execute("CREATE TABLE nums (id INT, b BIGINT, f DOUBLE PRECISION)");
        const bigs: Array<bigint | null> = [
          -(2n ** 63n),
          -(2n ** 40n),
          -1n,
          0n,
          1n,
          2n ** 40n,
          2n ** 63n - 1n,
          null,
        ];
        const rows = Array.from({ length: 160 }, (_, i) => ({
          id: i,
          b: bigs[i % bigs.length] ?? null,
          f: i % 8 === 7 ? null : i % 8 === 6 ? Number.NaN : (i % 8) - 2.5,
        }));
        await db.insert("nums", rows);
        const rBig = (
          await db.query("SELECT COUNT(*) AS n FROM nums WHERE b >= -1 AND b <= 1099511627776")
        ).rows();
        expect(rBig[0]?.n).toBe(
          rows.filter((r) => r.b !== null && r.b >= -1n && r.b <= 2n ** 40n).length,
        );
        const rFlt = (
          await db.query("SELECT COUNT(*) AS n FROM nums WHERE f >= -0.5 AND f <= 2.5")
        ).rows();
        expect(rFlt[0]?.n).toBe(
          rows.filter((r) => r.f !== null && !Number.isNaN(r.f) && r.f >= -0.5 && r.f <= 2.5)
            .length,
        );
        const rEq = (await db.query("SELECT COUNT(*) AS n FROM nums WHERE f = 1.5")).rows();
        expect(rEq[0]?.n).toBe(rows.filter((r) => r.f === 1.5).length);
      } finally {
        await db.close();
      }
    });
  });

  describe("FTS ASCII UTF-8 fast path and lone-surrogate/NFKC parity", () => {
    it("matches tokenize() and scanAsciiUtf8Cell() across ASCII, truncation, prefix, and lone surrogates", () => {
      expect(tokenize("Copper-Kettle 2025! SUPERLONGTOKEN123456789012345678901234567890")).toEqual([
        "copper",
        "kettle",
        "2025",
        "superlongtoken123456789012345678",
      ]);
      // Lone surrogate past the 4096-token cap must still throw (same as non-ASCII path).
      const overCapWithSurrogate = `${"a ".repeat(4097)}\ud800`;
      expect(() => tokenize(overCapWithSurrogate)).toThrow();

      const compiled = compileAsciiFtsQuery([
        { term: "copper", prefix: false },
        { term: "ket", prefix: true },
      ]);
      expect(compiled).not.toBeNull();
      if (compiled === null) throw new Error("Expected ASCII FTS compiled query");
      const bytes = new TextEncoder().encode("Copper Kettle & copper-pot");
      const freqs = new Int32Array(2);
      const mask = new Int32Array(1);
      const docLen = scanAsciiUtf8Cell(bytes, 0, bytes.length, compiled, freqs, mask);
      expect(docLen).toBe(4);
      expect(Array.from(freqs)).toEqual([2, 1]);
      expect(mask[0]).toBe(0b11);
    });
  });

  describe("Bulk write date_ms wire packing & KeyDelta.addOrderedBatch", () => {
    it("round-trips date_ms columns across safe range, NULLs, and out-of-safe-range dates", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
      try {
        await db.execute("CREATE TABLE ev (id INT, at TIMESTAMP)");
        // >= 64 rows triggers columnar date_ms packing.
        const rows = Array.from({ length: 80 }, (_, i) => ({
          id: i,
          at:
            i % 10 === 0
              ? null
              : i === 79
                ? new Date("2260-06-15T12:34:56.789Z")
                : new Date(Date.UTC(2024, 0, 1 + i, 12, 0, 0)),
        }));
        await db.insert("ev", rows);
        const outRows = (await db.query("SELECT id, at FROM ev ORDER BY id")).rows();
        expect(outRows.length).toBe(80);
        for (let i = 0; i < 80; i++) {
          const got = outRows[i]?.at;
          const exp = rows[i]?.at ?? null;
          const gotMs =
            got === null || got === undefined
              ? null
              : got instanceof Date
                ? got.getTime()
                : Date.parse(
                    String(got).replace(" ", "T") + (String(got).endsWith("Z") ? "" : "Z"),
                  );
          expect(gotMs).toBe(exp === null ? null : exp.getTime());
        }
      } finally {
        await db.close();
      }
    });

    it("produces bit-identical hashes for 5-byte and 9-byte keys and supports addOrderedBatch + pop", () => {
      const out = { first: 0, second: 0 };
      for (const len of [5, 9] as const) {
        const buf = new Uint8Array(len);
        for (let i = 0; i < len; i++) buf[i] = (i * 37 + 11) & 0xff;
        hashKey(buf, 0, len, out);
        expect(out.first).toBe(xxHash32(buf, 0));
        expect(out.second).toBe(xxHash32(buf, KEY_BLOOM_SEED));
      }

      const delta = new KeyDelta();
      const count = 128;
      const bytes = new Uint8Array(count * 9);
      const offsets = new Int32Array(count + 1);
      for (let k = 0; k < count; k++) {
        const off = k * 9;
        offsets[k] = off;
        bytes[off] = 0x10;
        bytes[off + 8] = k;
      }
      offsets[count] = count * 9;
      expect(delta.addOrderedBatch(bytes, offsets, count, 100, 1)).toBe(true);
      expect(delta.keyCount).toBe(count);
      expect(delta.entryCount).toBe(count);
      // Rollback newest entry via pop() preserves integrity.
      delta.pop(count - 1);
      expect(delta.entryCount).toBe(count - 1);
    });
  });
});
