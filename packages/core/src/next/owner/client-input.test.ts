/**
 * Client-side columnar batch packing (`owner/client-input.ts`) and BOM preservation
 * (`exec/batch-input.ts`).
 */
import { describe, expect, it } from "vitest";
import { MemoryBackend } from "../storage/memory-store.js";
import { COLUMNAR_PACK_THRESHOLD, writeColumns } from "./client-input.js";
import { MinnowDatabase } from "./database.js";

describe("writeColumns client-side columnar packing", () => {
  it("packs homogeneous numeric, boolean, bigint, and string columns at >= threshold", () => {
    const n = COLUMNAR_PACK_THRESHOLD + 37; // crosses multiple 32-bit validity words
    const rows = Array.from({ length: n }, (_, i) => ({
      i32: i % 7 === 0 ? null : i - 50,
      f64: i % 5 === 0 ? null : i * 0.5,
      i64: i % 11 === 0 ? null : BigInt(i) * 1_000_000_000_000n,
      flag: i % 3 === 0 ? null : i % 2 === 0,
      text: i % 9 === 0 ? null : i % 4 === 0 ? `héllo-🚀-${String(i)}` : `row-${String(i)}`,
      allNull: null,
    }));

    const out = writeColumns(rows);
    expect(out.rowCount).toBe(n);
    expect(out.names).toEqual(["i32", "f64", "i64", "flag", "text", "allNull"]);

    expect(out.columns[0]?.kind).toBe("i32");
    expect(out.columns[1]?.kind).toBe("f64");
    expect(out.columns[2]?.kind).toBe("i64");
    expect(out.columns[3]?.kind).toBe("bool");
    expect(out.columns[4]?.kind).toBe("utf8");
    // All-NULL columns stay in `values` form so BYTEA / ARRAY / BOOL targets accept them.
    expect(out.columns[5]?.kind).toBe("values");

    // Verify structuredClone round-trip safety (used across postMessage / reconnect).
    const cloned = structuredClone(out);
    expect(cloned.rowCount).toBe(n);
    expect(cloned.columns.map((c) => c.kind)).toEqual([
      "i32",
      "f64",
      "i64",
      "bool",
      "utf8",
      "values",
    ]);
  });

  it("omits validity bitmaps when columns contain no NULLs", () => {
    const n = COLUMNAR_PACK_THRESHOLD;
    const rows = Array.from({ length: n }, (_, i) => ({
      id: i,
      score: i + 0.25,
      big: BigInt(i),
      ok: i % 2 === 0,
      name: `item_${String(i)}`,
    }));

    const out = writeColumns(rows);
    for (const col of out.columns) {
      expect(col.kind).not.toBe("values");
      if ("validity" in col) expect(col.validity).toBeNull();
    }
  });

  it("promotes i32 to f64 on -0, NaN, Infinity, floats, or out-of-int32 numbers", () => {
    const cases: ReadonlyArray<{ readonly label: string; readonly special: number }> = [
      { label: "-0", special: -0 },
      { label: "NaN", special: Number.NaN },
      { label: "Infinity", special: Number.POSITIVE_INFINITY },
      { label: "-Infinity", special: Number.NEGATIVE_INFINITY },
      { label: "fraction", special: 1.5 },
      { label: "int32 overflow", special: 2 ** 31 },
    ];
    for (const { label, special } of cases) {
      const rows = Array.from({ length: COLUMNAR_PACK_THRESHOLD }, (_, i) => ({
        n: i === COLUMNAR_PACK_THRESHOLD - 1 ? special : i,
      }));
      const out = writeColumns(rows);
      const col = out.columns[0];
      expect(col?.kind, label).toBe("f64");
      if (col?.kind !== "f64") throw new Error("expected f64");
      const last = col.values[COLUMNAR_PACK_THRESHOLD - 1];
      if (Number.isNaN(special)) expect(Number.isNaN(last), label).toBe(true);
      else expect(Object.is(last, special), label).toBe(true);
    }
  });

  it("demotes heterogeneous columns and out-of-int64 BigInts per column while packing others", () => {
    const n = COLUMNAR_PACK_THRESHOLD + 4;
    const huge = 10n ** 30n;
    const rows = Array.from({ length: n }, (_, i) => ({
      id: i,
      mixedNumStr: i === n - 1 ? "last" : i,
      mixedStrNum: i === n - 1 ? 99 : `s${String(i)}`,
      mixedBool: i === n - 1 ? "yes" : true,
      hugeBigInt: i === n - 1 ? huge : BigInt(i),
      when: new Date(1_700_000_000_000 + i * 1000),
      raw: Uint8Array.of(i & 0xff, (i + 1) & 0xff),
    }));

    const out = writeColumns(rows);
    expect(out.columns[0]?.kind).toBe("i32");
    expect(out.columns[1]?.kind).toBe("values");
    expect(out.columns[2]?.kind).toBe("values");
    expect(out.columns[3]?.kind).toBe("values");
    expect(out.columns[4]?.kind).toBe("values");
    expect(out.columns[5]?.kind).toBe("values");
    expect(out.columns[6]?.kind).toBe("values");

    const hugeCol = out.columns[4];
    if (hugeCol?.kind !== "values") throw new Error("expected values");
    expect(hugeCol.values[n - 1]).toBe(huge);

    // Leading BOM preserved even across string-to-values demotion.
    const bomDemote = Array.from({ length: n }, (_, i) => ({
      v: i === n - 1 ? 42 : i === 0 ? "\uFEFFleading-bom" : `s${String(i)}`,
    }));
    const demoted = writeColumns(bomDemote).columns[0];
    if (demoted?.kind !== "values") throw new Error("expected values");
    expect(demoted.values[0]).toBe("\uFEFFleading-bom");
    expect(demoted.values[n - 1]).toBe(42);
  });

  it("reads getter properties at most once, handles reordered keys, null-prototype rows, and non-plain objects", () => {
    let getterReads = 0;
    const n = COLUMNAR_PACK_THRESHOLD;
    const rows = Array.from({ length: n }, (_, i) => {
      if (i === 0) {
        const obj: Record<string, number> = {};
        Object.defineProperty(obj, "a", {
          enumerable: true,
          get() {
            getterReads++;
            return 10;
          },
        });
        obj.b = 20;
        return obj;
      }
      if (i === 1) {
        // Reordered keys
        return { b: 21, a: 11 };
      }
      if (i === 2) {
        // Null-prototype object
        const np = Object.create(null) as Record<string, number>;
        np.a = 12;
        np.b = 22;
        return np;
      }
      if (i === 3) {
        // Non-plain prototype
        class RowBox {
          a = 13;
          b = 23;
        }
        return new RowBox() as unknown as Record<string, number>;
      }
      return { a: 10 + i, b: 20 + i };
    });

    const out = writeColumns(rows);
    expect(getterReads).toBe(1);
    expect(out.columns[0]?.kind).toBe("i32");
    expect(out.columns[1]?.kind).toBe("i32");
    if (out.columns[0]?.kind !== "i32" || out.columns[1]?.kind !== "i32")
      throw new Error("expected i32");
    expect(out.columns[0].values[0]).toBe(10);
    expect(out.columns[0].values[1]).toBe(11);
    expect(out.columns[0].values[2]).toBe(12);
    expect(out.columns[0].values[3]).toBe(13);
    expect(out.columns[1].values[1]).toBe(21);
  });

  it("handles empty arrays and throws exact errors on malformed inputs", () => {
    expect(writeColumns([])).toEqual({ names: [], columns: [], rowCount: 0 });
    expect(() => writeColumns([{ a: 1 }, { a: 1, b: 2 }])).toThrow("same columns");
    expect(() => writeColumns([{ a: 1, b: 2 }, { a: 1 }])).toThrow("same columns");
    expect(() =>
      writeColumns(
        Array.from({ length: COLUMNAR_PACK_THRESHOLD }, (_, i) =>
          i === COLUMNAR_PACK_THRESHOLD - 1 ? { a: 1, extra: 2 } : { a: i },
        ),
      ),
    ).toThrow("same columns");
    expect(() =>
      writeColumns(
        Array.from({ length: COLUMNAR_PACK_THRESHOLD }, (_, i) => ({
          a: i === 50 ? (undefined as unknown as number) : i,
        })),
      ),
    ).toThrow("cannot be undefined");
    expect(() => writeColumns([null as unknown as Record<string, number>])).toThrow(TypeError);
  });

  it("round-trips packed columns, leading U+FEFF BOM strings, and all SQL types end-to-end", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute(`
        CREATE TABLE full_roundtrip (
          id INT PRIMARY KEY,
          big BIGINT,
          dbl DOUBLE PRECISION,
          flt REAL,
          num NUMERIC(30, 2),
          flag BOOLEAN,
          txt TEXT,
          vch VARCHAR(32),
          arr INTEGER[],
          ts TIMESTAMPTZ,
          doc JSONB
        )
      `);

      const n = COLUMNAR_PACK_THRESHOLD + 16;
      const rows = Array.from({ length: n }, (_, i) => ({
        id: i,
        big: i % 5 === 0 ? null : BigInt(i) * 10_000_000_000n,
        dbl: i === 1 ? -0 : i === 2 ? Number.NaN : i === 3 ? Number.POSITIVE_INFINITY : i * 0.25,
        flt: i % 4 === 0 ? null : i * 0.5,
        num: i === 0 ? "123456789012345678901234.56" : `${String(i)}.75`,
        flag: i % 6 === 0 ? null : i % 2 === 0,
        txt:
          i === 0 ? "\uFEFFbom-text" : i === 1 ? "\uFEFF" : i % 7 === 0 ? null : `t-${String(i)}`,
        vch: i === 0 ? "\uFEFFbom-vch" : `v-${String(i)}`,
        arr: null,
        ts: new Date(Date.UTC(2025, 0, 1, 0, 0, i)),
        doc: JSON.stringify({ k: i === 0 ? "\uFEFFbom-json" : i }),
      }));

      await db.insert("full_roundtrip", rows);

      const firstRows = await db.query(
        "SELECT id, big, dbl, flt, num, flag, txt, octet_length(txt) AS txt_bytes, length(txt) AS txt_len, octet_length(vch) AS vch_bytes, length(vch) AS vch_len, arr, doc FROM full_roundtrip WHERE id IN (0, 1, 2, 3, 5, 7) ORDER BY id",
      );
      const out = firstRows.rows();
      expect(out).toHaveLength(6);

      // Leading U+FEFF (3 UTF-8 bytes: EF BB BF) must be stored verbatim on both TEXT and VARCHAR(N)
      // (verifying client-input packing + batch-input.ts ignoreBOM: true).
      expect(out[0]?.txt_bytes).toBe(3 + "bom-text".length);
      expect(out[0]?.txt_len).toBe(1 + "bom-text".length);
      expect(out[0]?.vch_bytes).toBe(3 + "bom-vch".length);
      expect(out[0]?.vch_len).toBe(1 + "bom-vch".length);
      expect(out[1]?.txt_bytes).toBe(3);
      expect(out[1]?.txt_len).toBe(1);
      expect(out[0]?.num).toBe("123456789012345678901234.56");
      expect(out[0]?.arr).toBeNull();
      expect(out[0]?.flag).toBeNull();
      expect(out[0]?.big).toBeNull();

      // Special float64 values preserved.
      expect(Object.is(out[1]?.dbl, -0)).toBe(true);
      expect(Number.isNaN(out[2]?.dbl)).toBe(true);
      expect(out[3]?.dbl).toBe(Number.POSITIVE_INFINITY);

      // NULLs in packed columns preserved.
      expect(out[4]?.big).toBeNull(); // id=5
      expect(out[5]?.txt).toBeNull(); // id=7

      // Upsert path also round-trips packed columns cleanly (including leading BOM bytes).
      const updated = rows.map((r) => ({ ...r, txt: `\uFEFFupserted-${String(r.id)}` }));
      await db.upsert("full_roundtrip", updated);
      const check = (
        await db.query(
          "SELECT octet_length(txt) AS bytes, length(txt) AS len FROM full_roundtrip WHERE id = 0",
        )
      ).rows();
      expect(check[0]?.bytes).toBe(3 + "upserted-0".length);
      expect(check[0]?.len).toBe(1 + "upserted-0".length);
    } finally {
      await db.close();
    }
  });
});
