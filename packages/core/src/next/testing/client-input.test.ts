/**
 * Client-side columnar batch packing (`owner/client-input.ts`) and BOM preservation
 * (`exec/batch-input.ts`).
 */
import { describe, expect, it, vi } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { column, INT, tableInput } from "../write/test-support.js";
import { COLUMNAR_PACK_THRESHOLD, writeColumns } from "../owner/client-input.js";
import { BatchInputSource } from "../exec/batch-input.js";
import { Governor } from "../memory/governor.js";
import { flatOf } from "../exec/kernels/vectors.js";
import { MinnowDatabase } from "../owner/database.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { Param } from "../owner/api.js";
import { ProtocolClient } from "../owner/client.js";
import { createLocalChannel } from "../owner/local-port.js";

/** What an input that is no batch of rows is refused with. */
const MISSHAPEN = expect.objectContaining({
  name: "ParameterBindError",
  sqlState: "08P01",
}) as Error;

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
    expect(out.columns[5]?.kind).toBe("date_ms");
    expect(out.columns[6]?.kind).toBe("values");

    // Invalid Date or mixed Date/string falls back to values without losing errors.
    const invalidDateRows = Array.from({ length: n }, (_, i) => ({
      d: i === n - 1 ? new Date(Number.NaN) : new Date(1_700_000_000_000 + i * 1000),
    }));
    expect(writeColumns(invalidDateRows).columns[0]?.kind).toBe("values");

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
    expect(writeColumns([])).toEqual({ names: [], columns: [], rowCount: 0, transfer: [] });
    expect(() => writeColumns([{ a: 1 }, { a: 1, b: 2 }])).toThrow("same columns");
    expect(() => writeColumns([{ a: 1, b: 2 }, { a: 1 }])).toThrow("same columns");
    expect(() => writeColumns([{}, { a: 1 }])).toThrow("same columns");
    expect(() => writeColumns([{}, null as unknown as Record<string, number>])).toThrow(MISSHAPEN);
    // Shape mismatch later in batch still wins over an earlier undefined cell (fused validation parity).
    expect(() =>
      writeColumns(
        Array.from({ length: COLUMNAR_PACK_THRESHOLD }, (_, i) =>
          i === 0
            ? { a: undefined as unknown as number }
            : i === COLUMNAR_PACK_THRESHOLD - 1
              ? { a: 1, extra: 2 }
              : { a: i },
        ),
      ),
    ).toThrow("same columns");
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
    expect(() => writeColumns([null as unknown as Record<string, number>])).toThrow(MISSHAPEN);
  });

  it.each([1, 3, COLUMNAR_PACK_THRESHOLD])(
    "refuses a batch that is no set of rows with 08P01, after %i good rows",
    (good) => {
      const rows = Array.from({ length: good }, (_, i) => ({ a: i, b: "x" }));
      const bad: Array<[Record<string, unknown> | null | undefined, string]> = [
        [{ a: 1 }, "same columns"],
        [{ a: 1, b: "x", c: 1 }, "same columns"],
        [{ a: 1, c: "x" }, "same columns"],
        [{ a: undefined, b: "x" }, "cannot be undefined"],
        [null, "must be an object"],
        [undefined, "must be an object"],
      ];
      for (const [row, message] of bad) {
        const write = () => writeColumns([...rows, row] as never);
        expect(write, message).toThrow(MISSHAPEN);
        expect(write).toThrow(message);
      }
      const a = rows.map((row) => row.a);
      const validity = new Uint8Array(0);
      for (const b of [undefined, null, "x", [...a, 1], { values: new Int32Array(a), validity }])
        expect(() => writeColumns({ columns: { a, b } } as never)).toThrow(MISSHAPEN);
    },
  );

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

  it("packs plain JS { columns } arrays at >= threshold and lists freshly-allocated buffers in transfer", () => {
    const n = COLUMNAR_PACK_THRESHOLD + 29;
    const out = writeColumns({
      columns: {
        i32: Array.from({ length: n }, (_, i) => (i % 7 === 0 ? null : i - 20)),
        f64: Array.from({ length: n }, (_, i) => (i % 5 === 0 ? null : i * 0.25)),
        i64: Array.from({ length: n }, (_, i) =>
          i % 11 === 0 ? null : BigInt(i) * 1_000_000_000_000n,
        ),
        flag: Array.from({ length: n }, (_, i) => (i % 3 === 0 ? null : i % 2 === 0)),
        text: Array.from({ length: n }, (_, i) =>
          i === 0
            ? "\uFEFFbom"
            : i % 9 === 0
              ? null
              : i % 4 === 0
                ? `café-🚀-${String(i)}`
                : `s${String(i)}`,
        ),
        allNull: Array.from({ length: n }, () => null),
        dates: Array.from({ length: n }, (_, i) => new Date(1_700_000_000_000 + i * 1000)),
        raw: Array.from({ length: n }, (_, i) => Uint8Array.of(i & 0xff)),
        mixed: Array.from({ length: n }, (_, i) => (i === n - 1 ? "oops" : i)),
        hugeBig: Array.from({ length: n }, (_, i) => (i === n - 1 ? 10n ** 30n : BigInt(i))),
      },
    });

    expect(out.rowCount).toBe(n);
    expect(out.columns.map((c) => c.kind)).toEqual([
      "i32",
      "f64",
      "i64",
      "bool",
      "utf8",
      "values",
      "date_ms",
      "values",
      "values",
      "values",
    ]);

    // Transfer list is deduplicated and contains every freshly-allocated typed buffer.
    expect(new Set(out.transfer).size).toBe(out.transfer.length);
    const transferSet = new Set(out.transfer);
    for (const col of out.columns) {
      if (col.kind === "values") continue;
      if (col.kind === "utf8") {
        expect(transferSet.has(col.bytes.buffer as ArrayBuffer)).toBe(true);
        expect(transferSet.has(col.offsets.buffer as ArrayBuffer)).toBe(true);
      } else {
        expect(transferSet.has(col.values.buffer as ArrayBuffer)).toBe(true);
      }
      if (col.validity !== null) {
        expect(transferSet.has(col.validity.buffer as ArrayBuffer)).toBe(true);
      }
    }
    // 6 packed columns: i32 (2), f64 (2), i64 (2), bool (2), utf8 (3), date_ms (1) = 12 fresh buffers.
    expect(out.transfer).toHaveLength(12);

    // Below threshold stays in `values` form with empty transfer list.
    const small = writeColumns({
      columns: { a: [1, 2, 3], b: ["x", "y", "z"] },
    });
    expect(small.columns.map((c) => c.kind)).toEqual(["values", "values"]);
    expect(small.transfer).toEqual([]);
  });

  it("promotes i32 to f64 in plain JS { columns } without transferring discarded i32 buffers", () => {
    const specials = [
      -0,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
      1.5,
      2 ** 31,
    ];
    for (const special of specials) {
      const out = writeColumns({
        columns: {
          n: Array.from({ length: COLUMNAR_PACK_THRESHOLD }, (_, i) =>
            i === COLUMNAR_PACK_THRESHOLD - 1 ? special : i,
          ),
        },
      });
      const col = out.columns[0];
      expect(col?.kind).toBe("f64");
      if (col?.kind !== "f64") throw new Error("expected f64");
      expect(out.transfer).toEqual([col.values.buffer]);
      const last = col.values[COLUMNAR_PACK_THRESHOLD - 1];
      if (Number.isNaN(special)) expect(Number.isNaN(last)).toBe(true);
      else expect(Object.is(last, special)).toBe(true);
    }
  });

  it("NEVER includes caller-supplied typed arrays in transfer and keeps them attached after db.insert()", async () => {
    const n = COLUMNAR_PACK_THRESHOLD + 16;
    const i32 = Int32Array.from({ length: n }, (_, i) => i + 1);
    const f64 = Float64Array.from({ length: n }, (_, i) => i * 0.5);
    const i64 = BigInt64Array.from({ length: n }, (_, i) => BigInt(i) * 10_000_000_000n);
    const maskedI32 = Int32Array.from({ length: n }, (_, i) => i * 10);
    const mask = new Uint8Array(Math.ceil(n / 8)).fill(0xff);
    mask[0] = 0xfe; // row 0 is NULL
    const rawBlobs = Array.from({ length: n }, (_, i) => Uint8Array.of(i & 0xff, (i + 1) & 0xff));
    const plainText = Array.from({ length: n }, (_, i) =>
      i === 0 ? "\uFEFFcol-bom" : `row-${String(i)}`,
    );

    const prepared = writeColumns({
      columns: {
        id: i32,
        dbl: f64,
        big: i64,
        opt: { values: maskedI32, validity: mask },
        raw: rawBlobs,
        txt: plainText,
      },
    });
    const transferSet = new Set(prepared.transfer);
    expect(transferSet.has(i32.buffer)).toBe(false);
    expect(transferSet.has(f64.buffer)).toBe(false);
    expect(transferSet.has(i64.buffer)).toBe(false);
    expect(transferSet.has(maskedI32.buffer)).toBe(false);
    expect(transferSet.has(mask.buffer)).toBe(false);
    for (const blob of rawBlobs) {
      expect(transferSet.has(blob.buffer)).toBe(false);
    }
    // Freshly converted Uint32Array validity + freshly packed utf8 bytes/offsets ARE transferable.
    const optCol = prepared.columns[3];
    const txtCol = prepared.columns[5];
    expect(optCol?.kind).toBe("i32");
    expect(txtCol?.kind).toBe("utf8");
    if (optCol?.kind !== "i32" || optCol.validity === null || txtCol?.kind !== "utf8") {
      throw new Error("expected packed columns");
    }
    expect(transferSet.has(optCol.validity.buffer as ArrayBuffer)).toBe(true);
    expect(transferSet.has(txtCol.bytes.buffer as ArrayBuffer)).toBe(true);
    expect(transferSet.has(txtCol.offsets.buffer as ArrayBuffer)).toBe(true);

    // End-to-end db.insert(): caller buffers stay attached, readable, and isolated from later mutation.
    const owner = await publicOwner();
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await owner.core.write((s) =>
        s.changeCatalog({
          kind: "createTable",
          table: tableInput(
            "caller_bufs",
            [
              column("id", INT, false),
              column("dbl", { kind: "float64" }, true),
              column("big", { kind: "int64" }, true),
              column("opt", INT, true),
              column("raw", { kind: "bytes" }, true),
              column("txt", { kind: "text" }, true),
            ],
            { primaryKey: [0] },
          ),
        }),
      );

      const insertPromise = db.insert("caller_bufs", {
        columns: {
          id: i32,
          dbl: f64,
          big: i64,
          opt: { values: maskedI32, validity: mask },
          raw: rawBlobs,
          txt: plainText,
        },
      });

      // Caller buffers remain attached and readable immediately after issuing insert().
      expect(i32.byteLength).toBe(n * 4);
      expect(f64.byteLength).toBe(n * 8);
      expect(i64.byteLength).toBe(n * 8);
      expect(maskedI32.byteLength).toBe(n * 4);
      expect(mask.byteLength).toBe(Math.ceil(n / 8));
      expect(rawBlobs[0]?.byteLength).toBe(2);

      // Mutating caller buffers right after calling insert() must not affect the submitted write.
      i32[0] = 999_999;
      f64[1] = -999.5;
      i64[1] = -1n;
      maskedI32[1] = -42;
      const firstBlob = rawBlobs[0];
      if (firstBlob !== undefined) firstBlob[0] = 0xaa;

      await insertPromise;

      // Caller buffers remain attached after settlement too.
      expect(i32.byteLength).toBe(n * 4);
      expect(i32[0]).toBe(999_999);
      expect(i32[1]).toBe(2);
      expect(f64.byteLength).toBe(n * 8);
      expect(i64.byteLength).toBe(n * 8);
      expect(maskedI32.byteLength).toBe(n * 4);
      expect(mask.byteLength).toBe(Math.ceil(n / 8));
      expect(rawBlobs[0]?.byteLength).toBe(2);

      const rows = (
        await db.query(
          "SELECT id, dbl, big, opt, raw, txt, octet_length(txt) AS txt_bytes FROM caller_bufs WHERE id IN (1, 2) ORDER BY id",
        )
      ).rows();
      expect(rows).toHaveLength(2);
      expect(rows[0]?.id).toBe(1);
      expect(rows[0]?.opt).toBeNull();
      expect(Array.from(rows[0]?.raw as Uint8Array)).toEqual([0, 1]);
      expect(rows[0]?.txt).toBe("\uFEFFcol-bom");
      expect(rows[0]?.txt_bytes).toBe(3 + "col-bom".length);
      expect(rows[1]?.id).toBe(2);
      expect(rows[1]?.dbl).toBe(0.5);
      expect(rows[1]?.big).toBe(10_000_000_000n);
      expect(rows[1]?.opt).toBe(10);
    } finally {
      await db.close();
      await owner.close();
    }
  });

  it("copies an in-process write once, isolated from the caller, in and out of transactions and across a resend", async () => {
    const owner = await publicOwner();
    const local = createLocalChannel();
    const client = new ProtocolClient();
    owner.server.accept(local.port2);
    await client.connect(local.port1);
    const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    interface WriteMessage {
      t?: string;
      columns?: unknown;
    }
    const writes = (calls: readonly unknown[]) =>
      calls.filter((data): data is WriteMessage => (data as WriteMessage).t === "write");
    const received: unknown[] = [];
    const serve = local.port2.onmessage;
    if (serve === null) throw new Error("the server did not listen");
    local.port2.onmessage = (event) => {
      received.push(event.data);
      serve(event);
    };
    const post = vi.spyOn(local.port1, "postMessage");
    const n = COLUMNAR_PACK_THRESHOLD + 8;
    const rows = (from: number) =>
      Array.from({ length: n }, (_, i) => ({ id: from + i, label: `item-${String(from + i)}` }));
    try {
      await db.execute("CREATE TABLE once_t (id INT PRIMARY KEY, label TEXT)");
      // Autocommit (packed, resendable), a small unpacked write, and one inside a transaction
      // (its packed buffers transferred).
      const caller = rows(1);
      const ids = new Int32Array([1_001, 1_002]);
      const pending = [
        db.insert("once_t", caller),
        db.insert("once_t", { columns: { id: ids, label: ["a", "b"] } }),
      ];
      // The caller changes its input at once: the queued write keeps what was passed.
      caller[0] = { id: -1, label: "changed" };
      ids[0] = -2;
      await Promise.all(pending);
      await db.transaction(async (tx) => {
        await tx.insert("once_t", rows(2_001));
      });
      const sent = writes(post.mock.calls.map(([data]) => data));
      const got = writes(received);
      expect(sent).toHaveLength(3);
      expect(got).toHaveLength(3);
      // The owner reads the client's one copy: the local port did not copy it a second time.
      for (let i = 0; i < 3; i++) expect(got[i]?.columns).toBe(sent[i]?.columns);
      const snapshotCols = (value: unknown): string =>
        JSON.stringify(value, (_k, v: unknown) =>
          ArrayBuffer.isView(v)
            ? Array.from(new Uint8Array(v.buffer, v.byteOffset, v.byteLength))
            : v,
        );
      // Verify the owner did not mutate the shared read-only write columns while executing.
      const beforeCols = snapshotCols(sent[0]?.columns);
      const counts = await db.query(
        "SELECT COUNT(*) AS c, MIN(id) AS lo, MAX(id) AS hi, SUM(CASE WHEN label = 'changed' THEN 1 ELSE 0 END) AS changed FROM once_t",
      );
      expect(counts.rows()[0]).toEqual({ c: 2 * n + 2, lo: 1, hi: 2_000 + n, changed: 0 });
      expect(snapshotCols(sent[0]?.columns)).toBe(beforeCols);

      // A write whose reply is lost AFTER the owner executed the first delivery is resent from
      // that exact same retained copy over a new local channel; the bytes are unchanged and the
      // ledger deduplicates it cleanly.
      const lost = rows(3_001);
      let firstDeliveredCols: unknown;
      let firstSnapshot = "";
      const state = { dropped: false };
      const onClientReply = local.port1.onmessage;
      local.port1.onmessage = (event) => {
        if (!state.dropped && (event.data as { t?: string }).t === "done") {
          state.dropped = true;
          return;
        }
        onClientReply?.(event);
      };
      const prevServe = local.port2.onmessage;
      local.port2.onmessage = (event) => {
        if ((event.data as WriteMessage).t === "write" && firstDeliveredCols === undefined) {
          firstDeliveredCols = (event.data as WriteMessage).columns;
          firstSnapshot = snapshotCols(firstDeliveredCols);
        }
        prevServe(event);
      };
      const resent = db.insert("once_t", lost);
      lost[0] = { id: -3, label: "changed" };
      for (let t = 0; t < 200 && !state.dropped; t++) {
        await new Promise((r) => setTimeout(r, 5));
      }
      expect(state.dropped).toBe(true);
      // After the owner executed the first delivery, the retained columns are byte-identical.
      expect(snapshotCols(firstDeliveredCols)).toBe(firstSnapshot);
      const next = createLocalChannel();
      owner.server.accept(next.port2);
      await client.reconnect(next.port1);
      expect((await resent).affectedRows).toBe(n);
      const after = await db.query(
        "SELECT COUNT(*) AS c, MIN(id) AS lo, SUM(CASE WHEN label = 'changed' THEN 1 ELSE 0 END) AS changed FROM once_t WHERE id > 3000",
      );
      expect(after.rows()[0]).toEqual({ c: n, lo: 3_001, changed: 0 });
      next.port1.close();
      next.port2.close();
    } finally {
      post.mockRestore();
      await db.close();
      local.port1.close();
      local.port2.close();
      await owner.close();
    }
  });

  it("transfers zero-copy inside transactions and transparently resends autocommit writes across pre-admission reconnect", async () => {
    const owner = await publicOwner();
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const postSpy = vi.spyOn(owner.channel.port1, "postMessage");
    try {
      await db.execute(
        "CREATE TABLE xfer_t (id INT PRIMARY KEY, label TEXT, score DOUBLE PRECISION)",
      );
      const n = COLUMNAR_PACK_THRESHOLD + 8;

      // Inside an explicit transaction (`resendable: false`), freshly packed buffers transfer zero-copy.
      await db.transaction(async (tx) => {
        await tx.insert("xfer_t", {
          columns: {
            id: Array.from({ length: n }, (_, i) => i + 1),
            label: Array.from({ length: n }, (_, i) => `tx-item-${String(i)}`),
            score: Array.from({ length: n }, (_, i) => i * 0.25),
          },
        });
      });
      const txWriteCall = postSpy.mock.calls.find(
        ([msg]) => typeof msg === "object" && msg !== null && (msg as { t?: string }).t === "write",
      );
      expect(txWriteCall).toBeDefined();
      const transferArg = txWriteCall?.[1];
      expect(Array.isArray(transferArg)).toBe(true);
      // 4 fresh buffers: id (i32), label (bytes + offsets), score (f64)
      expect((transferArg as Transferable[]).length).toBe(4);
      expect((await db.query("SELECT COUNT(*) AS c FROM xfer_t")).rows()[0]?.c).toBe(n);

      // Autocommit write (`resendable: true`): drop the outbound write BEFORE the owner admits it
      // (simulating leader handover / worker restart before admission), reconnect, and verify the
      // full columnar write is transparently resent and lands exactly once (no SessionLostError).
      let resolveDroppedOutbound!: () => void;
      const droppedOutbound = new Promise<void>((r) => {
        resolveDroppedOutbound = r;
      });
      const origPort1Post = owner.channel.port1.postMessage.bind(owner.channel.port1);
      let dropOutboundWrite = true;
      owner.channel.port1.postMessage = (
        message: unknown,
        options?: Transferable[] | StructuredSerializeOptions,
      ) => {
        const m = message as { t?: string };
        if (dropOutboundWrite && m.t === "write") {
          dropOutboundWrite = false;
          resolveDroppedOutbound();
          return;
        }
        if (Array.isArray(options)) origPort1Post(message, options);
        else origPort1Post(message, options);
      };

      const resendPromise = db.insert("xfer_t", {
        columns: {
          id: Array.from({ length: n }, (_, i) => n + i + 1),
          label: Array.from({ length: n }, (_, i) => `resend-${String(i)}`),
          score: Array.from({ length: n }, (_, i) => i * 0.5),
        },
      });
      await droppedOutbound;
      const chPre = new MessageChannel();
      try {
        owner.server.accept(chPre.port2);
        await owner.client.reconnect(chPre.port1);
        const res = await resendPromise;
        expect(res.replayed).toBe(false);
        expect(res.affectedRows).toBe(n);
        expect((await db.query("SELECT COUNT(*) AS c FROM xfer_t")).rows()[0]?.c).toBe(n * 2);

        // Drop the `done` reply AFTER admission, reconnect, and verify ledger replay.
        let resolveDroppedReply!: () => void;
        const droppedReply = new Promise<void>((r) => {
          resolveDroppedReply = r;
        });
        const origChPrePort2Post = chPre.port2.postMessage.bind(chPre.port2);
        let dropNextReply = true;
        chPre.port2.postMessage = (
          message: unknown,
          options?: Transferable[] | StructuredSerializeOptions,
        ) => {
          const m = message as { t?: string; summary?: { command?: string } };
          if (dropNextReply && m.t === "done" && m.summary?.command === "INSERT") {
            dropNextReply = false;
            resolveDroppedReply();
            return;
          }
          if (Array.isArray(options)) origChPrePort2Post(message, options);
          else origChPrePort2Post(message, options);
        };

        const replayPromise = db.insert(
          "xfer_t",
          Array.from({ length: n }, (_, i) => ({
            id: n * 2 + i + 1,
            label: `replay-${String(i)}`,
            score: i * 0.75,
          })),
        );
        await droppedReply;
        const chPost = new MessageChannel();
        try {
          owner.server.accept(chPost.port2);
          await owner.client.reconnect(chPost.port1);
          const replayRes = await replayPromise;
          expect(replayRes.replayed).toBe(true);
          expect(replayRes.affectedRows).toBe(n);
          expect((await db.query("SELECT COUNT(*) AS c FROM xfer_t")).rows()[0]?.c).toBe(n * 3);
        } finally {
          chPost.port1.close();
          chPost.port2.close();
        }
      } finally {
        chPre.port1.close();
        chPre.port2.close();
      }
    } finally {
      postSpy.mockRestore();
      await db.close();
      await owner.close();
    }
  });

  it("single-pass transpose handles NULL prefixes across multiple validity words for every column type", () => {
    const n = COLUMNAR_PACK_THRESHOLD + 45;
    const firstNonNull = 37; // crosses 32-bit validity word boundary before first non-null
    const rows = Array.from({ length: n }, (_, i) => {
      if (i < firstNonNull) {
        return {
          i32: null,
          f64: null,
          i64: null,
          flag: null,
          when: null,
          text: null,
          allNull: null,
        };
      }
      const isNull = i % 13 === 0;
      return {
        i32: isNull ? null : i - 100,
        f64: isNull ? null : i === firstNonNull ? -0 : i * 0.5,
        i64: isNull ? null : BigInt(i) * 10_000_000_000n,
        flag: isNull ? null : i % 2 === 0,
        when: isNull ? null : new Date(1_700_000_000_000 + i * 1000),
        text: isNull ? null : i === firstNonNull ? "\uFEFFprefixed" : `v-${String(i)}-é`,
        allNull: null,
      };
    });

    const out = writeColumns(rows);
    expect(out.columns.map((c) => c.kind)).toEqual([
      "i32",
      "f64",
      "i64",
      "bool",
      "date_ms",
      "utf8",
      "values",
    ]);

    const decoder = new TextDecoder("utf-8", { ignoreBOM: true });
    const isValid = (v: Uint32Array | null, idx: number): boolean =>
      v === null || (((v[idx >>> 5] ?? 0) >>> (idx & 31)) & 1) !== 0;

    for (let c = 0; c < 6; c++) {
      const col = out.columns[c];
      if (!col || col.kind === "values") throw new Error("expected packed column");
      expect(col.validity).not.toBeNull();
      for (let i = 0; i < n; i++) {
        const expectedValid = i >= firstNonNull && i % 13 !== 0;
        expect(isValid(col.validity, i)).toBe(expectedValid);
      }
    }

    const f64Col = out.columns[1];
    if (f64Col?.kind !== "f64") throw new Error("expected f64");
    expect(Object.is(f64Col.values[firstNonNull], -0)).toBe(true);

    const utf8Col = out.columns[5];
    if (utf8Col?.kind !== "utf8") throw new Error("expected utf8");
    for (let i = 0; i < firstNonNull; i++) {
      expect(utf8Col.offsets[i]).toBe(0);
      expect(utf8Col.offsets[i + 1]).toBe(0);
    }
    expect(
      decoder.decode(
        utf8Col.bytes.subarray(utf8Col.offsets[firstNonNull], utf8Col.offsets[firstNonNull + 1]),
      ),
    ).toBe("\uFEFFprefixed");

    // Transfer list contains every fresh buffer and no duplicates.
    expect(new Set(out.transfer).size).toBe(out.transfer.length);
    // 5 scalar cols * 2 (values + validity) + 1 utf8 * 3 (bytes + offsets + validity) = 13 buffers.
    expect(out.transfer).toHaveLength(13);
  });

  it("single-pass transpose promotes i32 to f64 mid-batch without transferring discarded i32 buffers", () => {
    const n = COLUMNAR_PACK_THRESHOLD + 12;
    const specials = [
      -0,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
      3.25,
      2 ** 31,
      -(2 ** 31) - 1,
    ];
    for (const special of specials) {
      const rows = Array.from({ length: n }, (_, i) => ({
        keepI32: i,
        promoted: i === 5 ? null : i === n - 3 ? special : i * 2,
        keepText: `row-${String(i)}`,
      }));
      const out = writeColumns(rows);
      expect(out.columns.map((c) => c.kind)).toEqual(["i32", "f64", "utf8"]);
      const i32Col = out.columns[0];
      const f64Col = out.columns[1];
      const utf8Col = out.columns[2];
      if (i32Col?.kind !== "i32" || f64Col?.kind !== "f64" || utf8Col?.kind !== "utf8") {
        throw new Error("unexpected column kinds");
      }
      expect(f64Col.validity).not.toBeNull();
      expect(((f64Col.validity?.[0] ?? 0) >>> 5) & 1).toBe(0);
      expect(f64Col.values[4]).toBe(8);
      expect(f64Col.values[6]).toBe(12);
      const val = f64Col.values[n - 3];
      if (Number.isNaN(special)) expect(Number.isNaN(val)).toBe(true);
      else expect(Object.is(val, special)).toBe(true);
      // 1 (i32) + 2 (f64 + validity) + 2 (utf8 bytes + offsets) = 5 buffers (discarded i32 excluded).
      expect(out.transfer).toHaveLength(5);
      expect(new Set(out.transfer)).toEqual(
        new Set([
          i32Col.values.buffer,
          f64Col.values.buffer,
          f64Col.validity?.buffer,
          utf8Col.bytes.buffer,
          utf8Col.offsets.buffer,
        ]),
      );
    }
  });

  it("single-pass transpose demotes mixed columns independently while keeping sibling columns packed", () => {
    const n = COLUMNAR_PACK_THRESHOLD + 8;
    class SubDate extends Date {}
    const rows = Array.from({ length: n }, (_, i) => ({
      stayI32: i,
      demoteI32: i === 2 ? null : i === n - 2 ? "str" : i,
      demoteF64: i === 3 ? null : i === n - 2 ? true : i + 0.5,
      demoteBool: i === 4 ? null : i === n - 2 ? 1 : i % 2 === 0,
      demoteI64: i === 5 ? null : i === n - 2 ? 10n ** 30n : BigInt(i),
      demoteInvalidDate:
        i === 6
          ? null
          : i === n - 2
            ? new Date(Number.NaN)
            : new Date(1_700_000_000_000 + i * 1000),
      demoteSubDate:
        i === n - 1 ? new SubDate(1_700_000_000_000) : new Date(1_700_000_000_000 + i * 1000),
      demoteUtf8Bom:
        i === 0 ? "\uFEFFbom-keep" : i === 7 ? null : i === n - 2 ? 99 : `s${String(i)}`,
      firstInvalidDate: i === 0 ? new Date(Number.NaN) : new Date(1_700_000_000_000 + i * 1000),
      stayDate: new Date(1_700_000_000_000 + i * 1000),
    }));

    const out = writeColumns(rows);
    expect(out.columns.map((c) => c.kind)).toEqual([
      "i32",
      "values",
      "values",
      "values",
      "values",
      "values",
      "values",
      "values",
      "values",
      "date_ms",
    ]);

    const demoteI32 = out.columns[1];
    const demoteUtf8 = out.columns[7];
    const demoteDate = out.columns[5];
    if (
      demoteI32?.kind !== "values" ||
      demoteUtf8?.kind !== "values" ||
      demoteDate?.kind !== "values"
    ) {
      throw new Error("expected demoted values columns");
    }
    expect(demoteI32.values[2]).toBeNull();
    expect(demoteI32.values[n - 2]).toBe("str");
    expect(demoteI32.values[n - 1]).toBe(n - 1);
    expect(demoteUtf8.values[0]).toBe("\uFEFFbom-keep");
    expect(demoteUtf8.values[7]).toBeNull();
    expect(demoteUtf8.values[n - 2]).toBe(99);
    expect(demoteDate.values[6]).toBeNull();
    expect(demoteDate.values[0]).toEqual(new Date(1_700_000_000_000));
    expect(Number.isNaN((demoteDate.values[n - 2] as Date).getTime())).toBe(true);
    // Only stayI32 + stayDate buffers transferred.
    expect(out.transfer).toHaveLength(2);
  });

  it("single-pass transpose preserves exact error precedence, getter single-read on partial reorder, and sparse/proto edge cases", () => {
    const n = COLUMNAR_PACK_THRESHOLD;

    // Shape mismatch later in batch beats undefined in column 0 or column 1 on row 0.
    expect(() =>
      writeColumns(
        Array.from({ length: n }, (_, i) =>
          i === 0
            ? { a: 1, b: undefined as unknown as number }
            : i === n - 1
              ? { a: 1, b: 2, extra: 3 }
              : { a: i, b: i * 2 },
        ),
      ),
    ).toThrow("same columns");

    // Shape mismatch later in batch beats undefined in a middle row.
    expect(() =>
      writeColumns(
        Array.from({ length: n }, (_, i) =>
          i === 10
            ? { a: 10, b: undefined as unknown as number }
            : i === n - 1
              ? { a: 1 }
              : { a: i, b: i * 2 },
        ),
      ),
    ).toThrow("same columns");

    // Shape mismatch on the SAME row beats an earlier undefined key on that row.
    expect(() =>
      writeColumns(
        Array.from({ length: n }, (_, i) =>
          i === 5
            ? ({ a: undefined, extra: 2 } as unknown as { a: number; b: number })
            : { a: i, b: i * 2 },
        ),
      ),
    ).toThrow("same columns");
    expect(() =>
      writeColumns(
        Array.from({ length: n }, (_, i) =>
          i === 5 ? ({ a: undefined } as unknown as { a: number; b: number }) : { a: i, b: i * 2 },
        ),
      ),
    ).toThrow("same columns");

    // Undefined cell on a valid-shape batch throws the exact undefined-cell error.
    expect(() =>
      writeColumns(
        Array.from({ length: n }, (_, i) => ({
          a: i,
          b: i === 25 ? (undefined as unknown as number) : i * 2,
        })),
      ),
    ).toThrow("cannot be undefined");

    // A hole in the array of rows is no row.
    const sparse = new Array<{ a: number; b: number }>(n);
    for (let i = 0; i < n; i++) {
      if (i !== 12) sparse[i] = { a: i, b: i * 2 };
    }
    expect(() => writeColumns(sparse)).toThrow(MISSHAPEN);

    // Partially reordered keys with getters read every getter at most once.
    const reads = { a: 0, b: 0, c: 0 };
    const reorderRows = Array.from({ length: n }, (_, i) => {
      if (i === 5) {
        const obj: Record<string, number> = {};
        Object.defineProperty(obj, "a", {
          enumerable: true,
          get() {
            reads.a++;
            return 100;
          },
        });
        Object.defineProperty(obj, "c", {
          enumerable: true,
          get() {
            reads.c++;
            return 300;
          },
        });
        Object.defineProperty(obj, "b", {
          enumerable: true,
          get() {
            reads.b++;
            return 200;
          },
        });
        return obj;
      }
      return { a: i, b: i * 2, c: i * 3 };
    });
    const reorderOut = writeColumns(reorderRows);
    expect(reads).toEqual({ a: 1, b: 1, c: 1 });
    expect(reorderOut.columns.map((col) => col.kind)).toEqual(["i32", "i32", "i32"]);
    if (
      reorderOut.columns[0]?.kind !== "i32" ||
      reorderOut.columns[1]?.kind !== "i32" ||
      reorderOut.columns[2]?.kind !== "i32"
    ) {
      throw new Error("expected i32");
    }
    expect([
      reorderOut.columns[0].values[5],
      reorderOut.columns[1].values[5],
      reorderOut.columns[2].values[5],
    ]).toEqual([100, 200, 300]);

    // Enumerable Object.prototype property fallback still validates and packs cleanly.
    Object.defineProperty(Object.prototype, "__minnowSinglePassTestProp__", {
      value: 1,
      enumerable: true,
      writable: true,
      configurable: true,
    });
    let protoOut: ReturnType<typeof writeColumns>;
    try {
      protoOut = writeColumns(Array.from({ length: n }, (_, i) => ({ a: i, b: `s${String(i)}` })));
    } finally {
      Reflect.deleteProperty(Object.prototype, "__minnowSinglePassTestProp__");
    }
    expect(protoOut.columns.map((c) => c.kind)).toEqual(["i32", "utf8"]);
  });

  // The owner protocol has no shared memory (protocol.ts): a structured clone of a
  // SharedArrayBuffer still shares it, so a request "copied" from the caller's input would change
  // when the caller wrote to it after the call, and in a resend after a reconnect. Every capture
  // path refuses it at the call, as live parameters do (live-params.ts), and nothing is sent.
  it.each(["MessageChannel", "local channel"] as const)(
    "refuses SharedArrayBuffer-backed input on every write and statement path, over a %s",
    async (transport) => {
      const owner = await publicOwner();
      const local = transport === "local channel" ? createLocalChannel() : null;
      let protocol = owner.client;
      if (local !== null) {
        protocol = new ProtocolClient();
        owner.server.accept(local.port2);
        await protocol.connect(local.port1);
      }
      const db = new MinnowDatabaseClient(protocol, { ready: Promise.resolve() });
      const refusal = /does not accept SharedArrayBuffer/u;
      const sharedBytes = () => new Uint8Array(new SharedArrayBuffer(8), 2, 4).fill(7);
      const n = COLUMNAR_PACK_THRESHOLD + 8;
      try {
        await db.execute(
          // The refusal is the client's, before any type is known: `b` only names a place for the
          // caller's bytes (this build has no BYTEA DDL).
          "CREATE TABLE sab_t (id INT PRIMARY KEY, b TEXT, n INT, doc JSONB)",
        );
        const sharedIds = new Int32Array(new SharedArrayBuffer(4 * n));
        for (let i = 0; i < n; i++) sharedIds[i] = i + 1;
        const sharedValidity = new Uint8Array(new SharedArrayBuffer(Math.ceil(n / 8))).fill(0xff);
        const plainIds = Int32Array.from({ length: n }, (_, i) => 1_000 + i);
        const writes: ReadonlyArray<readonly [string, () => Promise<unknown>]> = [
          ["a bytea cell of a row", () => db.insert("sab_t", [{ id: 1, b: sharedBytes() }])],
          [
            "a bytea cell of a packed row batch",
            () =>
              db.insert(
                "sab_t",
                Array.from({ length: n }, (_, i) => ({ id: 1 + i, b: sharedBytes() })),
              ),
          ],
          ["a typed numeric column", () => db.insert("sab_t", { columns: { id: sharedIds } })],
          [
            "a validity mask",
            () =>
              db.insert("sab_t", {
                columns: { id: plainIds, n: { values: plainIds, validity: sharedValidity } },
              }),
          ],
          [
            "a nested value",
            () => db.insert("sab_t", [{ id: 2, doc: { inner: [sharedBytes()] } as never }]),
          ],
          ["an upsert", () => db.upsert("sab_t", [{ id: 3, b: sharedBytes() }])],
          [
            "an execute() parameter",
            () => db.execute("INSERT INTO sab_t (id, b) VALUES (4, $1)", [sharedBytes()]),
          ],
          ["a query() parameter", () => db.query("SELECT $1 AS b", [sharedBytes()])],
          ["a nested parameter", () => db.query("SELECT $1 AS v", [[sharedBytes()] as never])],
          [
            "a transaction's statement",
            () =>
              db.transaction(async (tx) => {
                await tx.insert("sab_t", [{ id: 5, b: sharedBytes() }]);
              }),
          ],
          [
            "a prepared statement's parameter",
            async () => {
              const prepared = await db.prepare("INSERT INTO sab_t (id, b) VALUES (6, $1)");
              try {
                await prepared.execute([sharedBytes()]);
              } finally {
                prepared.close();
              }
            },
          ],
          [
            "a cursor's parameter",
            async () => {
              const cursor = db.cursor("SELECT $1 AS b", [sharedBytes()]);
              try {
                for await (const _ of cursor) void _;
              } finally {
                await cursor.close();
              }
            },
          ],
        ];
        for (const [label, write] of writes) {
          let failure: unknown = null;
          try {
            await write();
          } catch (error) {
            failure = error;
          }
          expect(failure, label).toBeInstanceOf(TypeError);
          expect((failure as Error).message, label).toMatch(refusal);
        }
        // Nothing reached the table, and the caller's shared memory is untouched and usable.
        expect((await db.query("SELECT COUNT(*) AS c FROM sab_t")).rows()).toEqual([{ c: 0 }]);
        expect(sharedIds[0]).toBe(1);
        expect(sharedValidity[0]).toBe(0xff);
        // The same values in private memory are accepted and kept, whatever the caller does next.
        const privateIds = Int32Array.from(sharedIds.subarray(0, 3), (v) => v + 10_000);
        const privateMask = new Uint8Array(1).fill(0b101);
        const pending = db.insert("sab_t", {
          columns: { id: privateIds, n: { values: privateIds, validity: privateMask } },
        });
        privateIds.fill(-1);
        privateMask.fill(0);
        await pending;
        expect((await db.query("SELECT id, n FROM sab_t ORDER BY id")).rows()).toEqual([
          { id: 10_001, n: 10_001 },
          { id: 10_002, n: null },
          { id: 10_003, n: 10_003 },
        ]);
      } finally {
        await db.close();
        local?.port1.close();
        local?.port2.close();
        await owner.close();
      }
    },
  );

  // A columnar write's validity mask is repacked by the client and never reaches the capture
  // clone, so the client refuses shared memory there itself. It must check the very views it
  // encodes: a getter or an inherited property is read once, and what that read returned is
  // both checked and encoded, so a getter cannot hand the check one buffer and the encoder another.
  it("refuses SharedArrayBuffer views a getter or a prototype supplies, reading each once", async () => {
    const owner = await publicOwner();
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const refusal = /does not accept SharedArrayBuffer/u;
    const ids = Int32Array.of(1, 2, 3);
    const privateMask = () => Uint8Array.of(0b101);
    const sharedMask = () => new Uint8Array(new SharedArrayBuffer(4), 1, 1).fill(0xff);
    const sharedInts = () => {
      const view = new Int32Array(new SharedArrayBuffer(16), 4, 3);
      view.set([1, 2, 3]);
      return view;
    };
    const sharedBytes = () => new Uint8Array(new SharedArrayBuffer(8), 2, 4).fill(7);
    /** Each getter counts its reads: the client may read a property once and no more. */
    const reads = new Map<string, number>();
    const getter = (label: string, ...results: Array<() => unknown>) => ({
      enumerable: true,
      configurable: true,
      get() {
        const count = reads.get(label) ?? 0;
        reads.set(label, count + 1);
        return (results[Math.min(count, results.length - 1)] ?? (() => undefined))();
      },
    });
    const withGetter = (
      base: object,
      key: string,
      label: string,
      ...results: Array<() => unknown>
    ) => Object.defineProperty(base, key, getter(label, ...results));
    const n = COLUMNAR_PACK_THRESHOLD + 8;
    try {
      await db.execute("CREATE TABLE sab_g (id INT PRIMARY KEY, n INT, b TEXT)");
      const refused: ReadonlyArray<readonly [string, () => unknown]> = [
        // The validity mask, the path the capture clone never sees.
        [
          "a validity getter",
          () => ({
            columns: { id: ids, n: withGetter({ values: ids }, "validity", "v1", sharedMask) },
          }),
        ],
        [
          "a validity getter shared on its first read, private after",
          () => ({
            columns: {
              id: ids,
              n: withGetter({ values: ids }, "validity", "v2", sharedMask, privateMask),
            },
          }),
        ],
        [
          "an inherited validity",
          () => ({
            columns: {
              id: ids,
              n: Object.assign(Object.create({ validity: sharedMask() }) as object, {
                values: ids,
              }),
            },
          }),
        ],
        // The values beside it, and a column that is a buffer itself.
        [
          "a values getter",
          () => ({
            columns: {
              id: ids,
              n: withGetter({ validity: privateMask() }, "values", "v3", sharedInts),
            },
          }),
        ],
        [
          "a values getter shared on its first read, private after",
          () => ({
            columns: {
              id: ids,
              n: withGetter({ validity: privateMask() }, "values", "v4", sharedInts, () => ids),
            },
          }),
        ],
        [
          "inherited values",
          () => ({
            columns: {
              id: ids,
              n: Object.assign(Object.create({ values: sharedInts() }) as object, {
                validity: privateMask(),
              }),
            },
          }),
        ],
        [
          "inherited byte values",
          () => ({
            columns: {
              id: ids,
              n: Object.assign(Object.create({ values: sharedBytes() }) as object, {
                validity: privateMask(),
              }),
            },
          }),
        ],
        ["a column getter", () => ({ columns: withGetter({ id: ids }, "n", "v5", sharedInts) })],
        [
          "a byte column getter",
          () => ({ columns: withGetter({ id: ids }, "n", "v6", sharedBytes) }),
        ],
        [
          "a columns getter",
          () => withGetter({}, "columns", "v7", () => ({ id: ids, n: sharedInts() })),
        ],
        [
          "inherited columns",
          (): object =>
            Object.create({
              columns: { id: ids, n: { values: ids, validity: sharedMask() } },
            }) as object,
        ],
        // Row objects: cells are captured as read, and the capture clone refuses them.
        ["a row cell getter", () => [withGetter({ id: 1 }, "b", "v8", sharedBytes)]],
        [
          "a row cell getter shared on its first read, private after",
          () => [withGetter({ id: 1 }, "b", "v9", sharedBytes, () => "private")],
        ],
        [
          "a packed batch's row cell getter",
          () =>
            Array.from({ length: n }, (_, i) =>
              withGetter({ id: 1 + i }, "b", `p${String(i)}`, sharedBytes),
            ),
        ],
      ];
      for (const [label, input] of refused) {
        let failure: unknown = null;
        try {
          await db.insert("sab_g", input() as never);
        } catch (error) {
          failure = error;
        }
        expect(failure, label).toBeInstanceOf(TypeError);
        expect((failure as Error).message, label).toMatch(refusal);
      }
      for (const [label, count] of reads) {
        if (!label.startsWith("p")) expect(count, `reads of ${label}`).toBe(1);
      }
      expect((await db.query("SELECT COUNT(*) AS c FROM sab_g")).rows()).toEqual([{ c: 0 }]);

      // Private on its one read, shared on any later one: the client reads it once and writes
      // what that read returned. A second read (a check, then an encode) would see shared memory.
      reads.clear();
      await db.insert("sab_g", {
        columns: {
          id: ids,
          n: withGetter(
            withGetter({}, "values", "values", () => ids, sharedInts),
            "validity",
            "validity",
            privateMask,
            sharedMask,
          ) as { values: Int32Array; validity: Uint8Array },
        },
      });
      await db.insert("sab_g", [
        withGetter({ id: 4 }, "b", "cell", () => "private", sharedBytes),
      ] as never);
      expect([...reads]).toEqual([
        ["values", 1],
        ["validity", 1],
        ["cell", 1],
      ]);
      expect((await db.query("SELECT id, n, b FROM sab_g ORDER BY id")).rows()).toEqual([
        { id: 1, n: 1, b: null },
        { id: 2, n: null, b: null },
        { id: 3, n: 3, b: null },
        { id: 4, n: null, b: "private" },
      ]);
    } finally {
      await db.close();
      await owner.close();
    }
  });

  // Internal slots must decide rather than `view.buffer` or `Symbol.toStringTag`, which a caller
  // can override on the instance to smuggle a SharedArrayBuffer.
  it("refuses SharedArrayBuffer memory behind a shadowed buffer, a spoofed tag or a replaced prototype", async () => {
    const owner = await publicOwner();
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const refusal = /SharedArrayBuffer/u;
    const ids = Int32Array.of(1, 2, 3);
    const shadowBuffer = <T extends ArrayBufferView>(view: T): T =>
      Object.defineProperty(view, "buffer", { get: () => new ArrayBuffer(view.byteLength) });
    const sharedMask = () => shadowBuffer(new Uint8Array(new SharedArrayBuffer(4), 1, 1).fill(7));
    const sharedInts = () => {
      const view = new Int32Array(new SharedArrayBuffer(16), 4, 3);
      view.set([1, 2, 3]);
      return shadowBuffer(view);
    };
    // Values a cell or a parameter can carry.
    const cells: ReadonlyArray<readonly [string, () => unknown]> = [
      [
        "a Uint8Array with an own buffer getter",
        () => shadowBuffer(new Uint8Array(new SharedArrayBuffer(8), 2, 4).fill(7)),
      ],
      [
        "a DataView with an own buffer getter",
        () => shadowBuffer(new DataView(new SharedArrayBuffer(8))),
      ],
      [
        "a SharedArrayBuffer tagged ArrayBuffer",
        () =>
          Object.defineProperty(new SharedArrayBuffer(8), Symbol.toStringTag, {
            value: "ArrayBuffer",
          }),
      ],
      [
        "a SharedArrayBuffer with ArrayBuffer.prototype",
        () => Object.setPrototypeOf(new SharedArrayBuffer(8), ArrayBuffer.prototype) as unknown,
      ],
      // Every buffer is identified by its slots regardless of own keys or prototype, so these
      // must be refused rather than copied as `{ a: 1 }` or failing with "this is not a Date object".
      [
        "a SharedArrayBuffer with no prototype and an own key",
        () =>
          Object.assign(Object.setPrototypeOf(new SharedArrayBuffer(8), null) as object, { a: 1 }),
      ],
      [
        "a SharedArrayBuffer with Object.prototype and an own key",
        () =>
          Object.assign(
            Object.setPrototypeOf(new SharedArrayBuffer(8), Object.prototype) as object,
            {
              a: 1,
            },
          ),
      ],
      [
        "a SharedArrayBuffer with Date.prototype",
        () => Object.setPrototypeOf(new SharedArrayBuffer(8), Date.prototype) as unknown,
      ],
    ];
    try {
      await db.execute("CREATE TABLE sab_s (id INT PRIMARY KEY, n INT, b TEXT)");
      const attempts: Array<readonly [string, () => Promise<unknown>]> = [
        [
          "a validity mask with an own buffer getter",
          () =>
            db.insert("sab_s", {
              columns: { id: ids, n: { values: ids, validity: sharedMask() } },
            }),
        ],
        [
          "values with an own buffer getter",
          () =>
            db.insert("sab_s", {
              columns: { id: ids, n: { values: sharedInts(), validity: Uint8Array.of(0xff) } },
            }),
        ],
        [
          "a column with an own buffer getter",
          () => db.insert("sab_s", { columns: { id: ids, n: sharedInts() } }),
        ],
      ];
      for (const [label, cell] of cells)
        attempts.push(
          [`${label} as a row value`, () => db.insert("sab_s", [{ id: 9, b: cell() as never }])],
          [
            `${label} as an execute() parameter`,
            () => db.execute("INSERT INTO sab_s (id, b) VALUES (9, $1)", [cell() as never]),
          ],
          [`${label} as a query() parameter`, () => db.query("SELECT $1 AS v", [cell() as never])],
        );
      for (const [label, attempt] of attempts) {
        let failure: unknown = null;
        try {
          await attempt();
        } catch (error) {
          failure = error;
        }
        expect(failure, label).toBeInstanceOf(TypeError);
        expect((failure as Error).message, label).toMatch(refusal);
      }
      // A live query refuses them at the call, synchronously.
      for (const [label, cell] of cells)
        expect(() => db.liveQuery("SELECT $1 AS v", [cell() as never]), label).toThrow(TypeError);
      expect((await db.query("SELECT COUNT(*) AS c FROM sab_s")).rows()).toEqual([{ c: 0 }]);
    } finally {
      await db.close();
      await owner.close();
    }
  });

  it("never queues SharedArrayBuffer input for a resend after a reconnect", async () => {
    const owner = await publicOwner();
    const local = createLocalChannel();
    const client = new ProtocolClient();
    owner.server.accept(local.port2);
    await client.connect(local.port1);
    const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE sab_r (id INT PRIMARY KEY, b TEXT)");
      const shared = new Uint8Array(new SharedArrayBuffer(4)).fill(5);
      // The owner's replies are dropped from here, so both writes stay unanswered until the
      // reconnect: only the private one was captured, and only it is resent.
      const reply = local.port1.onmessage;
      let dropping = true;
      local.port1.onmessage = (event) => {
        if (dropping && (event.data as { t?: string }).t === "done") return;
        reply?.(event);
      };
      const refused = db.insert("sab_r", [{ id: 1, b: shared }]).then(
        () => null,
        (error: unknown) => error,
      );
      const kept = db.insert("sab_r", [{ id: 2, b: "nine" }]);
      expect(await refused).toBeInstanceOf(TypeError);
      shared.fill(1);
      await new Promise((resolve) => setTimeout(resolve, 20));
      dropping = false;
      const next = createLocalChannel();
      owner.server.accept(next.port2);
      await client.reconnect(next.port1);
      expect((await kept).affectedRows).toBe(1);
      expect((await db.query("SELECT id, b FROM sab_r ORDER BY id")).rows()).toEqual([
        { id: 2, b: "nine" },
      ]);
      next.port1.close();
      next.port2.close();
    } finally {
      await db.close();
      local.port1.close();
      local.port2.close();
      await owner.close();
    }
  });

  it("packs >32-column rows synchronously in a single pass and preserves session order", async () => {
    const colCount = 64;
    const rowCount = 600;
    const names = Array.from({ length: colCount }, (_, c) => `c${String(c)}`);
    const makeRow = (r: number) => {
      const row: Record<string, string | number | null> = {};
      for (let c = 0; c < colCount; c++) {
        const key = names[c] ?? "";
        row[key] = c === 0 ? r : (r + c) % 3 === 0 ? null : `v${String(c)}_${String(r)}`;
      }
      return row;
    };
    const rows = Array.from({ length: rowCount }, (_, r) => makeRow(r));

    const syncOut = writeColumns(rows);
    expect(syncOut.names).toEqual(names);
    expect(syncOut.rowCount).toBe(rowCount);
    expect(syncOut.columns[0]?.kind).toBe("i32");
    expect(syncOut.columns[1]?.kind).toBe("utf8");
    expect(syncOut.owned).toBe(true);

    // Session ordering: inside a transaction, a query issued immediately after a wide insert
    // (without awaiting) must see all rows.
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const colDefs = names
        .map((name, c) => (c === 0 ? `${name} INT PRIMARY KEY` : `${name} TEXT`))
        .join(", ");
      await db.execute(`CREATE TABLE wide_ord (${colDefs})`);
      await db.transaction(async (tx) => {
        const insertPromise = tx.insert("wide_ord", rows);
        const countPromise = tx.query("SELECT COUNT(*)::int AS n FROM wide_ord");
        const [inserted, counted] = await Promise.all([insertPromise, countPromise]);
        expect(inserted.affectedRows).toBe(rowCount);
        expect(counted.rows()).toEqual([{ n: rowCount }]);
      });
    } finally {
      await db.close();
    }
  });

  it("bulk-copies compact nullable utf8 columns in #encodeText while preserving NUL and non-empty NULL handling", async () => {
    const decodeColumn = async (
      col: {
        readonly kind: "utf8";
        readonly bytes: Uint8Array;
        readonly offsets: Int32Array;
        readonly validity: Uint32Array | null;
      },
      rowCount: number,
    ): Promise<Array<string | null>> => {
      const governor = new Governor(8 << 20);
      const grant = await governor.admit({
        label: "test-encode-text",
        minimumBytes: 2 << 20,
        spillable: true,
      });
      const ac = new AbortController();
      const dec = new TextDecoder();
      const source = new BatchInputSource({
        types: [{ kind: "text" }],
        input: { columns: [col], rowCount },
        grant,
        minimum: 65536,
        sizingBytes: 65536,
        capBytes: 8 << 20,
        usedBytes: () => governor.usedBytes,
        signal: ac.signal,
        stopped: () => false,
      });
      try {
        const out: Array<string | null> = [];
        for (;;) {
          const item = await source.next();
          if (item === null) break;
          const firstCol = item.batch.columns[0];
          if (firstCol === undefined) throw new Error("missing column");
          const vec = flatOf(firstCol);
          if (vec.data.layout !== "varlen") throw new Error("expected varlen");
          for (let i = 0; i < item.batch.length; i++) {
            const valid =
              vec.validity === null || (((vec.validity[i >>> 5] ?? 0) >>> (i & 31)) & 1) !== 0;
            out.push(
              valid
                ? dec.decode(vec.data.bytes.subarray(vec.data.offsets[i], vec.data.offsets[i + 1]))
                : null,
            );
          }
          item.transfer?.release();
        }
        return out;
      } finally {
        source.release();
        grant.close();
      }
    };

    const enc = new TextEncoder();
    // 1. Compact nullable utf8 (empty slices on NULLs) -> hits bulk copy path.
    const compactBytes = enc.encode("alphaomega");
    const compactOffsets = Int32Array.from([0, 5, 5, 10, 10]);
    const compactValidity = Uint32Array.from([0b0101]); // rows 0 and 2 valid; 1 and 3 NULL
    expect(
      await decodeColumn(
        {
          kind: "utf8",
          bytes: compactBytes,
          offsets: compactOffsets,
          validity: compactValidity,
        },
        4,
      ),
    ).toEqual(["alpha", null, "omega", null]);

    // 2. NUL byte inside a NULL slot with non-empty slice -> must NOT throw 22021 and compacts out.
    const nulInNullBytes = Uint8Array.from([...enc.encode("ok"), 0, 65, ...enc.encode("yes")]);
    const nulInNullOffsets = Int32Array.from([0, 2, 4, 7]);
    const nulInNullValidity = Uint32Array.from([0b101]); // row 1 (containing 0x00) is NULL
    expect(
      await decodeColumn(
        {
          kind: "utf8",
          bytes: nulInNullBytes,
          offsets: nulInNullOffsets,
          validity: nulInNullValidity,
        },
        3,
      ),
    ).toEqual(["ok", null, "yes"]);

    // 3. NUL byte inside a valid slot -> throws SQLSTATE 22021 (both nullable and non-null).
    const nulInValidBytes = Uint8Array.from([...enc.encode("a"), 0, ...enc.encode("b")]);
    const nulInValidOffsets = Int32Array.from([0, 3]);
    await expect(
      decodeColumn(
        { kind: "utf8", bytes: nulInValidBytes, offsets: nulInValidOffsets, validity: null },
        1,
      ),
    ).rejects.toMatchObject({ sqlState: "22021" });
    await expect(
      decodeColumn(
        {
          kind: "utf8",
          bytes: nulInValidBytes,
          offsets: nulInValidOffsets,
          validity: Uint32Array.from([1]),
        },
        1,
      ),
    ).rejects.toMatchObject({ sqlState: "22021" });
  });

  it("captures wide row batches synchronously at call time against immediate and next-task mutations, refills, and truncation", async () => {
    const colCount = 130;
    const rowCount = 5_000;
    const names = Array.from({ length: colCount }, (_, c) => `c${String(c)}`);
    const colDefs = names
      .map((name, c) => {
        if (c === 0) return `${name} INT PRIMARY KEY`;
        if (c === 1) return `${name} TIMESTAMPTZ`;
        if (c === 2) return `${name} INTEGER[]`;
        if (c === 3) return `${name} JSONB`;
        return `${name} TEXT`;
      })
      .join(", ");

    const makeRows = (prefix: string) =>
      Array.from({ length: rowCount }, (_, r) => {
        const row: Record<string, Param> = {};
        for (let c = 0; c < colCount; c++) {
          const key = names[c] ?? "";
          if (c === 0) row[key] = r;
          else if (c === 1) row[key] = new Date(1_700_000_000_000 + r * 1_000);
          else if (c === 2) row[key] = [r & 0xff, (r >> 8) & 0xff];
          else if (c === 3) row[key] = JSON.stringify({ tag: `${prefix}_${String(r)}` });
          else row[key] = `${prefix}_${String(c)}_${String(r)}`;
        }
        return row;
      });

    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute(`CREATE TABLE snap_mut (${colDefs})`);
      await db.execute(`CREATE TABLE snap_refill (${colDefs})`);
      await db.execute(`CREATE TABLE snap_trunc (${colDefs})`);

      // 1. Mutate primitive, Date, Uint8Array, and JSON object right after call AND in next task.
      const rows1 = makeRows("orig");
      const p1 = db.insert("snap_mut", rows1);
      for (let r = 0; r < rowCount; r++) {
        const row = rows1[r];
        if (!row) continue;
        row.c5 = `mut_sync_${String(r)}`;
        (row.c1 as Date).setTime(0);
        (row.c2 as number[])[0] = 0xfe;
        row.c3 = JSON.stringify({ tag: "mut_sync_json" });
      }
      setTimeout(() => {
        for (let r = 0; r < rowCount; r++) {
          const row = rows1[r];
          if (!row) continue;
          row.c5 = `mut_next_${String(r)}`;
          (row.c1 as Date).setTime(86_400_000);
          (row.c2 as number[])[1] = 0xed;
          row.c3 = JSON.stringify({ tag: "mut_next_json" });
        }
      }, 0);
      expect((await p1).affectedRows).toBe(rowCount);
      const check1 = (
        await db.query(
          "SELECT COUNT(*)::int AS total, SUM(CASE WHEN c5 LIKE 'orig_5_%' THEN 1 ELSE 0 END)::int AS orig_text, SUM(CASE WHEN c1 >= TIMESTAMPTZ '2023-01-01T00:00:00Z' THEN 1 ELSE 0 END)::int AS orig_date, SUM(CASE WHEN c3->>'tag' LIKE 'orig_%' THEN 1 ELSE 0 END)::int AS orig_json FROM snap_mut",
        )
      ).rows()[0];
      expect(check1).toEqual({
        total: rowCount,
        orig_text: rowCount,
        orig_date: rowCount,
        orig_json: rowCount,
      });
      const sampleBytes = (
        await db.query("SELECT c2 FROM snap_mut WHERE c0 IN (0, 1, 255, 4999) ORDER BY c0")
      ).rows();
      expect(sampleBytes.map((r) => r.c2)).toEqual([
        [0, 0],
        [1, 0],
        [255, 0],
        [4999 & 0xff, (4999 >> 8) & 0xff],
      ]);

      // 1b. Byte array (`Uint8Array`) column via catalog bytes type: mutate right after call & next task.
      const owner = await publicOwner();
      const bdb = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
      try {
        await owner.core.write((s) =>
          s.changeCatalog({
            kind: "createTable",
            table: tableInput(
              "snap_bytes",
              [
                column("id", INT, false),
                column("raw", { kind: "bytes" }, true),
                ...Array.from({ length: 62 }, (_, i) =>
                  column(`t${String(i)}`, { kind: "text" }, true),
                ),
              ],
              { primaryKey: [0] },
            ),
          }),
        );
        const bRows = Array.from({ length: 600 }, (_, r) => {
          const row: Record<string, Param> = {
            id: r,
            raw: Uint8Array.of(r & 0xff, (r >> 8) & 0xff),
          };
          for (let c = 0; c < 62; c++) row[`t${String(c)}`] = `b_${String(c)}_${String(r)}`;
          return row;
        });
        const bp = bdb.insert("snap_bytes", bRows);
        for (const row of bRows) {
          (row.raw as Uint8Array)[0] = 0xaa;
          row.t5 = "mutated_bytes_row";
        }
        setTimeout(() => {
          for (const row of bRows) (row.raw as Uint8Array)[1] = 0xbb;
        }, 0);
        expect((await bp).affectedRows).toBe(600);
        const gotBytes = (
          await bdb.query("SELECT id, raw, t5 FROM snap_bytes WHERE id IN (0, 1, 599) ORDER BY id")
        ).rows();
        expect(
          gotBytes.map((r) => ({ id: r.id, raw: Array.from(r.raw as Uint8Array), t5: r.t5 })),
        ).toEqual([
          { id: 0, raw: [0, 0], t5: "b_5_0" },
          { id: 1, raw: [1, 0], t5: "b_5_1" },
          { id: 599, raw: [599 & 0xff, (599 >> 8) & 0xff], t5: "b_5_599" },
        ]);
      } finally {
        await bdb.close();
        await owner.close();
      }

      // 2. Refill the array with the next page right after call AND in next task.
      const rows2 = makeRows("page1");
      const p2 = db.insert("snap_refill", rows2);
      const nextPage = makeRows("page2");
      for (let r = 0; r < rowCount; r++) {
        const nextRow = nextPage[r];
        if (nextRow !== undefined) rows2[r] = nextRow;
      }
      setTimeout(() => {
        for (const row of rows2) {
          row.c5 = "page3";
        }
      }, 0);
      expect((await p2).affectedRows).toBe(rowCount);
      expect(
        (
          await db.query(
            "SELECT SUM(CASE WHEN c5 LIKE 'page1_5_%' THEN 1 ELSE 0 END)::int AS kept FROM snap_refill",
          )
        ).rows()[0],
      ).toEqual({ kept: rowCount });

      // 3. Truncate caller array (`rows.length = 0`) right after call.
      const rows3 = makeRows("trunc");
      const p3 = db.insert("snap_trunc", rows3);
      rows3.length = 0;
      expect((await p3).affectedRows).toBe(rowCount);
      expect((await db.query("SELECT COUNT(*)::int AS n FROM snap_trunc")).rows()[0]).toEqual({
        n: rowCount,
      });
    } finally {
      await db.close();
    }
  });

  it("preserves exact call order and call-time params across unawaited wide writes, transactions, cursors, and close", async () => {
    const colCount = 130;
    const rowCount = 5_000;
    const names = Array.from({ length: colCount }, (_, c) => `c${String(c)}`);
    const colDefs = names
      .map((name, c) => (c === 0 ? `${name} INT PRIMARY KEY` : `${name} TEXT`))
      .join(", ");
    const makeWide = (offset: number) =>
      Array.from({ length: rowCount }, (_, r) => {
        const row: Record<string, Param> = {};
        for (let c = 0; c < colCount; c++) {
          row[names[c] ?? ""] = c === 0 ? offset + r : `v_${String(c)}_${String(offset + r)}`;
        }
        return row;
      });

    // 1. Unawaited wide insert followed by db.transaction(), query() with mutated params, and tx.cursor().
    const backend = new MemoryBackend();
    const db = await MinnowDatabase.open({ backend });
    try {
      await db.execute(`CREATE TABLE ord_wide (${colDefs})`);

      const ins = db.insert("ord_wide", makeWide(0));
      const params: Param[] = ["kept-param", new Date(1_700_000_000_000), [7, 8]];
      const qParams = db.query(
        "SELECT $1::text AS s, $2::timestamptz AS d, $3::int[] AS a",
        params,
      );
      params[0] = "mutated-sync";
      (params[1] as Date).setTime(0);
      (params[2] as number[])[0] = 99;
      setTimeout(() => {
        params[0] = "mutated-next";
      }, 0);
      const txCount = db.transaction(async (tx) => {
        const c1 = (await tx.query("SELECT COUNT(*)::int AS n FROM ord_wide")).rows()[0]?.n;
        // Unawaited wide tx.insert followed immediately by tx.cursor() must not race with cursor hold.
        const txIns = tx.insert("ord_wide", makeWide(rowCount));
        const cur = tx.cursor("SELECT COUNT(*)::int AS n FROM ord_wide");
        let c2 = 0;
        for await (const chunk of cur) {
          for (const r of chunk.rows()) c2 = Number(r.n);
        }
        await txIns;
        return { c1, c2 };
      });

      const [insRes, qRes, txRes] = await Promise.all([ins, qParams, txCount]);
      expect(insRes.affectedRows).toBe(rowCount);
      const paramRow = qRes.rows()[0];
      expect(paramRow?.s).toBe("kept-param");
      expect(new Date(paramRow?.d as unknown as string | number | Date).getTime()).toBe(
        1_700_000_000_000,
      );
      expect(paramRow?.a).toEqual([7, 8]);
      expect(txRes).toEqual({ c1: rowCount, c2: rowCount * 2 });

      // 2. Unawaited wide insert immediately followed by db.close() must commit, not fail with ClientClosedError.
      const trailing = db.insert("ord_wide", makeWide(rowCount * 2));
      const closing = db.close();
      const [trailingRes] = await Promise.all([trailing, closing]);
      expect(trailingRes.affectedRows).toBe(rowCount);
    } finally {
      await db.close();
    }

    // Reopen on the same MemoryBackend to verify the trailing write persisted before close().
    const reopened = await MinnowDatabase.open({ backend });
    try {
      expect((await reopened.query("SELECT COUNT(*)::int AS n FROM ord_wide")).rows()[0]).toEqual({
        n: rowCount * 3,
      });
    } finally {
      await reopened.close();
    }
  });

  it("accepts returning: null without throwing", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE ret_null (id INT PRIMARY KEY, v TEXT)");
      const res = await db.insert("ret_null", [{ id: 1, v: "a" }], {
        returning: null,
      } as unknown as Parameters<typeof db.insert>[2]);
      expect(res.affectedRows).toBe(1);
      expect(res.rows()).toEqual([]);
    } finally {
      await db.close();
    }
  });

  for (const seed of seedsFor("next-client-unawaited-order", [0x9c01, 0x9c02, 0x9c03])) {
    it(`preserves call order across mixed unawaited client operations (seed ${String(seed)})`, async () => {
      const rng = mulberry32(seed);
      const int = (lo: number, hi: number) => lo + Math.floor(rng() * (hi - lo + 1));
      const colCount = 70;
      const wideRows = 600; // 42,000 cells (> 32,768)
      const names = Array.from({ length: colCount }, (_, c) => `c${String(c)}`);
      const colDefs = names
        .map((name, c) => (c === 0 ? `${name} INT PRIMARY KEY` : `${name} TEXT`))
        .join(", ");

      const makeBatch = (startId: number, count: number, tag: string) =>
        Array.from({ length: count }, (_, r) => {
          const row: Record<string, Param> = {};
          for (let c = 0; c < colCount; c++) {
            row[names[c] ?? ""] = c === 0 ? startId + r : `${tag}_${String(c)}_${String(r)}`;
          }
          return row;
        });

      const backend = new MemoryBackend();
      const db = await MinnowDatabase.open({ backend });
      try {
        await db.execute(`CREATE TABLE mix_ord (${colDefs})`);
        const prepared = await db.prepare(
          "SELECT COUNT(*)::int AS n, COALESCE(MAX(c0), -1)::int AS mx FROM mix_ord WHERE c0 >= $1",
        );

        // Phase 1: unawaited wide insert immediately followed by unawaited db.transaction()
        // containing mixed unawaited tx.insert, tx.upsert, tx.query, tx.execute, tx.cursor, tx.prepare.
        const model = new Map<number, string>();
        let nextId = 1;
        {
          const start = nextId;
          const leadRows = makeBatch(start, wideRows, "lead");
          nextId += wideRows;
          for (let r = 0; r < wideRows; r++) model.set(start + r, `lead_1_${String(r)}`);
          const leadIns = db.insert("mix_ord", leadRows);
          if (leadRows[0] !== undefined) leadRows[0].c1 = "mutated_lead";
          leadRows.length = 0;
          const expectedAtTxStart = model.size;

          const txP = db.transaction(async (tx) => {
            const txPrepared = await tx.prepare(
              "SELECT COUNT(*)::int AS n FROM mix_ord WHERE c0 >= $1",
            );
            const txChecks: Array<Promise<void>> = [];
            // First read inside transaction must see the preceding unawaited wide insert.
            txChecks.push(
              tx.query("SELECT COUNT(*)::int AS n FROM mix_ord").then((res) => {
                expect(res.rows()[0]?.n).toBe(expectedAtTxStart);
              }),
            );
            for (let step = 0; step < 8; step++) {
              const op = int(0, 5);
              if (op === 0) {
                const s = nextId;
                const rows = makeBatch(s, wideRows, `txins${String(step)}`);
                nextId += wideRows;
                for (let r = 0; r < wideRows; r++)
                  model.set(s + r, `txins${String(step)}_1_${String(r)}`);
                const p = tx.insert("mix_ord", rows);
                if (rows[0] !== undefined) rows[0].c1 = "mutated_txins";
                rows.length = 0;
                txChecks.push(
                  p.then((res) => {
                    expect(res.affectedRows).toBe(wideRows);
                  }),
                );
              } else if (op === 1) {
                const overlap = Math.min(150, model.size);
                const s = Math.max(1, nextId - overlap);
                const rows = makeBatch(s, wideRows, `txups${String(step)}`);
                nextId = Math.max(nextId, s + wideRows);
                for (let r = 0; r < wideRows; r++)
                  model.set(s + r, `txups${String(step)}_1_${String(r)}`);
                const p = tx.upsert("mix_ord", rows);
                if (rows[0] !== undefined) rows[0].c1 = "mutated_txups";
                txChecks.push(
                  p.then((res) => {
                    expect(res.affectedRows).toBe(wideRows);
                  }),
                );
              } else if (op === 2) {
                const threshold = int(1, nextId);
                let expected = 0;
                for (const id of model.keys()) if (id >= threshold) expected++;
                const params: Param[] = [threshold];
                const p = tx.query("SELECT COUNT(*)::int AS n FROM mix_ord WHERE c0 >= $1", params);
                params[0] = 999_999_999;
                txChecks.push(
                  p.then((res) => {
                    expect(res.rows()[0]?.n).toBe(expected);
                  }),
                );
              } else if (op === 3) {
                const id = nextId++;
                const tag = `txex_${String(step)}`;
                model.set(id, tag);
                const params: Param[] = [id, tag];
                const p = tx.execute("INSERT INTO mix_ord (c0, c1) VALUES ($1, $2)", params);
                params[1] = "mutated_txex";
                txChecks.push(
                  p.then((res) => {
                    expect(res.affectedRows).toBe(1);
                  }),
                );
              } else if (op === 4) {
                const threshold = int(1, nextId);
                let expected = 0;
                for (const id of model.keys()) if (id >= threshold) expected++;
                const params: Param[] = [threshold];
                const p = txPrepared.query(params);
                params[0] = 999_999_999;
                txChecks.push(
                  p.then((res) => {
                    expect(res.rows()[0]?.n).toBe(expected);
                  }),
                );
              } else {
                // tx.cursor() right after unawaited wide tx writes must not race with cursor hold.
                // Drain the cursor before issuing further statements on the same transaction.
                const expected = model.size;
                const params: Param[] = [0];
                const cur = tx.cursor(
                  "SELECT COUNT(*)::int AS n FROM mix_ord WHERE c0 >= $1",
                  params,
                );
                params[0] = 999_999_999;
                let got = 0;
                for await (const chunk of cur) {
                  for (const row of chunk.rows()) got = Number(row.n);
                }
                expect(got).toBe(expected);
              }
            }
            await Promise.all(txChecks);
            txPrepared.close();
          });

          const [leadRes] = await Promise.all([leadIns, txP]);
          expect(leadRes.affectedRows).toBe(wideRows);
        }

        // Phase 2: unawaited session-0 pipeline mixing wide insert, wide upsert, execute(SELECT),
        // execute(INSERT), prepared.execute, and standalone query/cursor with mutated params.
        const checks: Array<Promise<void>> = [];
        for (let step = 0; step < 10; step++) {
          const op = int(0, 5);
          if (op === 0) {
            const start = nextId;
            const rows = makeBatch(start, wideRows, `ins${String(step)}`);
            nextId += wideRows;
            for (let r = 0; r < wideRows; r++)
              model.set(start + r, `ins${String(step)}_1_${String(r)}`);
            const p = db.insert("mix_ord", rows);
            if (rows[0] !== undefined) rows[0].c1 = "mutated_immediately";
            rows.length = 0;
            checks.push(
              p.then((res) => {
                expect(res.affectedRows).toBe(wideRows);
              }),
            );
          } else if (op === 1) {
            const overlap = Math.min(200, model.size);
            const start = Math.max(1, nextId - overlap);
            const rows = makeBatch(start, wideRows, `ups${String(step)}`);
            nextId = Math.max(nextId, start + wideRows);
            for (let r = 0; r < wideRows; r++)
              model.set(start + r, `ups${String(step)}_1_${String(r)}`);
            const p = db.upsert("mix_ord", rows);
            for (let r = 0; r < 10; r++) {
              const row = rows[r];
              if (row !== undefined) row.c1 = "mutated_upsert";
            }
            checks.push(
              p.then((res) => {
                expect(res.affectedRows).toBe(wideRows);
              }),
            );
          } else if (op === 2) {
            const threshold = model.size > 0 ? int(1, nextId) : 0;
            let expectedFiltered = 0;
            for (const id of model.keys()) if (id >= threshold) expectedFiltered++;
            const params: Param[] = [threshold, `tag_${String(step)}`];
            const p = db.execute(
              "SELECT COUNT(*)::int AS n, $2::text AS tag FROM mix_ord WHERE c0 >= $1",
              params,
            );
            params[0] = 999_999_999;
            params[1] = "mutated_sync";
            setTimeout(() => {
              params[1] = "mutated_next";
            }, 0);
            checks.push(
              p.then((res) => {
                expect(res.rows()[0]).toEqual({ n: expectedFiltered, tag: `tag_${String(step)}` });
              }),
            );
          } else if (op === 3) {
            const id = nextId++;
            const tag = `ex_${String(step)}`;
            model.set(id, tag);
            const params: Param[] = [id, tag];
            const p = db.execute("INSERT INTO mix_ord (c0, c1) VALUES ($1, $2)", params);
            params[1] = "mutated_exec";
            checks.push(
              p.then((res) => {
                expect(res.affectedRows).toBe(1);
              }),
            );
          } else if (op === 4) {
            const threshold = nextId > 1 ? int(1, nextId) : 0;
            let expectedCount = 0;
            let expectedMax = -1;
            for (const id of model.keys()) {
              if (id >= threshold) {
                expectedCount++;
                if (id > expectedMax) expectedMax = id;
              }
            }
            const params: Param[] = [threshold];
            const p = prepared.execute(params);
            params[0] = 999_999_999;
            checks.push(
              p.then((res) => {
                expect(res.rows()[0]).toEqual({ n: expectedCount, mx: expectedMax });
              }),
            );
          } else {
            const tag = `q_${String(step)}`;
            const qParams: Param[] = [tag];
            const qp = db.query("SELECT $1::text AS tag", qParams);
            qParams[0] = "mutated_query";
            const cParams: Param[] = [tag];
            const cur = db.cursor("SELECT $1::text AS tag", cParams);
            cParams[0] = "mutated_cursor";
            checks.push(
              (async () => {
                const qRes = await qp;
                expect(qRes.rows()[0]?.tag).toBe(tag);
                const tags: unknown[] = [];
                for await (const chunk of cur) {
                  for (const row of chunk.rows()) tags.push(row.tag);
                }
                expect(tags).toEqual([tag]);
              })(),
            );
          }
        }

        await Promise.all(checks);

        // Phase 3: trailing unawaited wide insert + execute(SELECT) immediately followed by close():
        // both must finish in order and commit cleanly instead of failing with ClientClosedError.
        const tailStart = nextId;
        const tailRows = makeBatch(tailStart, wideRows, "tail");
        for (let r = 0; r < wideRows; r++) model.set(tailStart + r, `tail_1_${String(r)}`);
        const tailP = db.insert("mix_ord", tailRows);
        tailRows.length = 0;
        const tailExpected = model.size;
        const tailParams: Param[] = [0];
        const tailQueryP = db.execute(
          "SELECT COUNT(*)::int AS n FROM mix_ord WHERE c0 >= $1",
          tailParams,
        );
        tailParams[0] = 999_999_999;
        const closeP = db.close();

        const [tailRes, tailQueryRes] = await Promise.all([tailP, tailQueryP, closeP]);
        expect(tailRes.affectedRows).toBe(wideRows);
        expect(tailQueryRes.rows()[0]?.n).toBe(tailExpected);

        const reopened = await MinnowDatabase.open({ backend });
        try {
          const stored = (await reopened.query("SELECT c0, c1 FROM mix_ord ORDER BY c0")).rows();
          expect(stored).toHaveLength(model.size);
          for (const row of stored) {
            expect(row.c1).toBe(model.get(Number(row.c0)));
          }
        } finally {
          await reopened.close();
        }
      } finally {
        await db.close();
      }
    });
  }
});
