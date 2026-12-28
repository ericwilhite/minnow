/** First-key prefilters are conservative: a tie must reach PostgreSQL's full ORDER BY. */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import {
  ArraySource,
  CollectSink,
  INT,
  BIG,
  DBL,
  BOOL,
  batchesOf,
  vectorOf,
  type Row,
} from "./join-fixtures.js";
import type { Vector } from "../vector/vector.js";
import { drive } from "./pipeline.js";
import { SortOperator, sortMinimumBytes } from "./sort.js";
const reach = createReach("next-topn-first", [
  "float specials",
  "wide int64",
  "int32",
  "bool",
  "ascending",
  "descending",
  "NULLS FIRST",
  "NULLS LAST",
  "dictionary",
  "selected",
  "first-key ties",
  "compacted",
  "adjacent int64 words",
  "safe threshold wide input",
  "non-null float specials",
  "dictionary heap bootstrap",
  "dictionary text gate",
  "single key encode on threshold pass",
]);
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
for (const seed of seedsFor("next-topn-first", [0x701, 0x325]))
  it(`first-key Top-N vs PGlite seed ${String(seed)}`, async () => {
    const random = mulberry32(seed);
    for (const [type, sqlType, family, pool] of [
      [DBL, "float8", "float specials", [null, NaN, Infinity, -Infinity, -0, 0, 1, 2]],
      [
        BIG,
        "bigint",
        "wide int64",
        [null, -(1n << 62n), -(1n << 53n) - 1n, -1n, 0n, (1n << 53n) + 1n, (1n << 62n) + 1n],
      ],
      [INT, "int", "int32", [null, -2147483648, 0, 1, 2147483647]],
      [BOOL, "bool", "bool", [null, false, true]],
    ] as const) {
      const data: Row[] = Array.from({ length: 16384 }, (_, id) => [
        id,
        family === "wide int64" && id < 8704
          ? 0n
          : (pool[Math.floor(random() * pool.length)] ?? null),
      ]);
      await pg.exec(
        `DROP TABLE IF EXISTS gate;CREATE TABLE gate(id int,x ${sqlType});INSERT INTO gate VALUES ${data.map(([id, x]) => `(${String(id)},${x === null ? "NULL" : `'${String(x)}'::${sqlType}`})`).join(",")}`,
      );
      for (const direction of ["asc", "desc"] as const)
        for (const nulls of ["first", "last"] as const) {
          const dictionary = random() < 0.5;
          const selected = direction === "desc";
          const input = batchesOf([INT, type], data, {
            batchRows: 256,
            dictionary,
            int64: "int64",
          });
          if (dictionary)
            input.forEach((batch, b) => {
              const original = batch.columns[1];
              if (original?.form !== "flat") throw new Error("Expected flat input");
              const entries = data
                .slice(b * 256, b * 256 + batch.length)
                .map(
                  (row) =>
                    row[1] ?? (type.kind === "bool" ? false : type.kind === "int64" ? 0n : 0),
                )
                .reverse();
              const dict = vectorOf(type, entries, { int64: "int64" });
              if (dict.form !== "flat") throw new Error("Expected flat dictionary");
              const vector: Vector = {
                form: "dictionary",
                type,
                length: batch.length,
                codes: Int32Array.from({ length: batch.length }, (_, i) => batch.length - 1 - i),
                dictionary: dict,
                dictionaryId: b + 1,
                validity: original.validity,
              };
              (batch as { columns: typeof batch.columns }).columns = [
                batch.columns[0] ?? vector,
                vector,
              ];
            });
          if (selected)
            for (const batch of input) {
              const ids = Uint16Array.from({ length: batch.length / 2 }, (_, i) => i * 2);
              (batch as { selection: typeof batch.selection }).selection = {
                rows: ids,
                count: ids.length,
              };
            }
          const withTies = random() < 0.5;
          const expected = (
            await pg.query<{ id: number }>(
              `SELECT id FROM gate ${selected ? "WHERE id%2=0" : ""} ORDER BY x ${direction} NULLS ${nulls},id DESC OFFSET 3 FETCH FIRST 7 ROWS ${withTies ? "WITH TIES" : "ONLY"}`,
            )
          ).rows.map((r) => r.id);
          const governor = new Governor(64 << 20);
          const grant = await governor.admit({
            label: "topn",
            minimumBytes: sortMinimumBytes([INT, type]),
            spillable: true,
          });
          const spill = new MemorySpillService();
          const sink = new CollectSink();
          const op = new SortOperator(
            {
              types: [INT, type],
              keys: [
                { column: 1, direction, nulls, collation: null },
                { column: 0, direction: "desc", nulls: "last", collation: null },
              ],
              limit: 7,
              offset: 3,
              withTies,
            },
            { grant, spill, queryId: 1 },
            sink,
          );
          await drive(new ArraySource(input), op);
          await op.closed;
          expect(
            sink.rows.map((row) => row[0]),
            `${family} ${direction} ${nulls}`,
          ).toEqual(expected);
          expect(op.profile.compactions).toBeGreaterThan(0);
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
          reach.beginHistory();
          reach.reach(family);
          reach.reach(direction === "asc" ? "ascending" : "descending");
          reach.reach(nulls === "first" ? "NULLS FIRST" : "NULLS LAST");
          reach.reach("first-key ties");
          reach.reach("compacted");
          if (dictionary) reach.reach("dictionary");
          if (selected) reach.reach("selected");
        }
    }
  }, 120000);

// Adjacent wide values must be distinguished by low words, including negative high words.
for (const seed of seedsFor("next-topn-first", [0x701, 0x325]))
  it(`raw int64 first-key words stay exact seed ${String(seed)}`, async () => {
    const { FirstKeyThreshold } = await import("./sort-keys.js");
    const values = [
      -(1n << 62n) - 1n,
      -(1n << 62n),
      -(1n << 53n) - 1n,
      -(1n << 53n),
      -1n,
      0n,
      1n,
      (1n << 53n) - 1n,
      1n << 53n,
      (1n << 53n) + 1n,
      1n << 62n,
      (1n << 62n) + 1n,
    ];
    const random = mulberry32(seed);
    for (const boundary of values)
      for (const direction of ["asc", "desc"] as const) {
        const gate = new FirstKeyThreshold({
          column: 0,
          direction,
          nulls: "last",
          collation: null,
        });
        const threshold = vectorOf(BIG, [boundary], {
          int64:
            (boundary === 0n || random() < 0.5) && boundary >= -1n && boundary <= 1n
              ? "safe"
              : "int64",
        });
        if (threshold.form !== "flat") throw new Error("Expected flat threshold");
        gate.capture(threshold, 0);
        for (const dictionary of [false, true]) {
          const flat = vectorOf(BIG, dictionary ? [...values].reverse() : values, {
            int64: "int64",
          });
          if (flat.form !== "flat") throw new Error("Expected flat dictionary");
          const input: Vector = dictionary
            ? {
                form: "dictionary",
                type: BIG,
                length: values.length,
                codes: Int32Array.from({ length: values.length }, (_, i) => values.length - 1 - i),
                dictionary: flat,
                dictionaryId: 1,
                validity: null,
              }
            : flat;
          const out = new Uint16Array(values.length);
          const count = gate.filter(input, null, values.length, out);
          const expected = values.flatMap((value, i) =>
            (direction === "asc" ? value <= boundary : value >= boundary) ? [i] : [],
          );
          expect([...out.subarray(0, count)]).toEqual(expected);
        }
      }
    reach.beginHistory();
    reach.reach("adjacent int64 words");
    reach.reach("safe threshold wide input");
  });

for (const seed of seedsFor("next-topn-first", [0x701, 0x325]))
  it(`non-null float fast gate vs PGlite seed ${String(seed)}`, async () => {
    const { FirstKeyThreshold } = await import("./sort-keys.js");
    const values = [NaN, -Infinity, -0, 0, 1, Infinity];
    const input = vectorOf(DBL, values);
    if (input.form !== "flat") throw new Error("Expected flat input");
    expect(input.validity).toBeNull();
    for (const boundary of values)
      for (const direction of ["asc", "desc"] as const) {
        const threshold = vectorOf(DBL, [boundary]);
        if (threshold.form !== "flat") throw new Error("Expected flat threshold");
        const gate = new FirstKeyThreshold({
          column: 0,
          direction,
          nulls: "last",
          collation: null,
        });
        gate.capture(threshold, 0);
        const ids = Uint16Array.from({ length: values.length }, (_, i) => values.length - 1 - i);
        const out = new Uint16Array(values.length);
        const count = gate.filter(input, ids, ids.length, out);
        const expected = (
          await pg.query<{ id: number }>(
            `SELECT id FROM (VALUES ${values.map((v, id) => `(${String(id)},'${String(v)}'::float8)`).join(",")}) t(id,x) WHERE x ${direction === "asc" ? "<=" : ">="} '${String(boundary)}'::float8 ORDER BY id DESC`,
          )
        ).rows.map((row) => row.id);
        expect([...out.subarray(0, count)]).toEqual(expected);
        const flatCount = gate.filter(input, null, values.length, out);
        expect([...out.subarray(0, flatCount)]).toEqual([...expected].reverse());
      }
    reach.beginHistory();
    reach.reach("non-null float specials");
  });

for (const seed of seedsFor("next-topn-first", [0x701, 0x325]))
  it(`dictionary FirstKeyThreshold bootstraps heap and matches PGlite seed ${String(seed)}`, async () => {
    const { FirstKeyThreshold } = await import("./sort-keys.js");
    const random = mulberry32(seed);
    for (const [type, sqlType, pool] of [
      [INT, "int", [null, -2147483648, -5, 0, 7, 42, 2147483647]],
      [DBL, "float8", [null, NaN, -Infinity, -0, 0, 1.5, 99.5, Infinity]],
      [BOOL, "bool", [null, false, true]],
    ] as const) {
      const dictValues = [...pool];
      const dict = vectorOf(type, dictValues);
      if (dict.form !== "flat") throw new Error("Expected flat dictionary");
      const rows = 512;
      const codes = new Int32Array(rows);
      const data: Row[] = [];
      for (let i = 0; i < rows; i++) {
        const code = Math.floor(random() * dictValues.length);
        codes[i] = code;
        data.push([i, dictValues[code] ?? null]);
      }
      // Also introduce row-level NULLs on top of dictionary-level NULLs.
      const validity = new Uint32Array(Math.ceil(rows / 32)).fill(0xffff_ffff);
      for (let i = 0; i < rows; i += 17) {
        validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
        data[i] = [i, null];
      }
      const vec: Vector = {
        form: "dictionary",
        type,
        length: rows,
        codes,
        dictionary: dict,
        dictionaryId: 1,
        validity,
      };
      for (const direction of ["asc", "desc"] as const)
        for (const nulls of ["first", "last"] as const) {
          const keep = 12;
          const gate = new FirstKeyThreshold({ column: 0, direction, nulls, collation: null }, keep);
          gate.observeBatch(vec, null, rows);
          expect(gate.ready, `${sqlType} ${direction} ${nulls}`).toBe(true);
          const out = new Uint16Array(rows);
          const n = gate.filter(vec, null, rows, out);
          const kept = new Set(out.subarray(0, n));
          // Every row in PostgreSQL's top-k WITH TIES must survive the conservative gate.
          await pg.exec(
            `DROP TABLE IF EXISTS dgate;CREATE TABLE dgate(id int,x ${sqlType});INSERT INTO dgate VALUES ${data.map(([id, x]) => `(${String(id)},${x === null ? "NULL" : `'${String(x)}'::${sqlType}`})`).join(",")}`,
          );
          const expected = (
            await pg.query<{ id: number }>(
              `SELECT id FROM dgate ORDER BY x ${direction} NULLS ${nulls} FETCH FIRST ${String(keep)} ROWS WITH TIES`,
            )
          ).rows.map((r) => r.id);
          for (const id of expected) expect(kept.has(id)).toBe(true);
          expect(n).toBe(expected.length);
        }
    }
    reach.beginHistory();
    reach.reach("dictionary heap bootstrap");
  }, 60000);

for (const seed of seedsFor("next-topn-first", [0x701, 0x325]))
  it(`top-N avoids double key encoding and filters dictionary text before encoding seed ${String(seed)}`, async () => {
    const { SortKeyEncoder } = await import("./sort-keys.js");
    const random = mulberry32(seed);
    const TEXT = { kind: "text" as const };
    const dictSize = 64;
    const dictStrings = Array.from({ length: dictSize }, (_, i) => `k_${String(i).padStart(4, "0")}`);
    const dictVec = vectorOf(TEXT, dictStrings);
    if (dictVec.form !== "flat") throw new Error("Expected flat text dictionary");

    // 1. Ascending numeric + text key with ORDER BY x DESC, t ASC: batch 0 ties 300 rows to set
    // `#threshold`, then later batches have strictly larger keys (every surviving row beats
    // `#threshold`, so `m === count`). SortKeyEncoder.encode must encode each passing batch once,
    // not twice.
    const ascRows: Row[] = [];
    for (let i = 0; i < 300; i++) ascRows.push([0, `row_0_${String(i).padStart(4, "0")}`]);
    for (let b = 1; b <= 6; b++) {
      for (let i = 0; i < 300; i++) ascRows.push([b, `row_${String(b)}_${String(i).padStart(4, "0")}`]);
    }
    const ascBatches = batchesOf([INT, TEXT], ascRows, { batchRows: 300 });
    const origEncode = Object.getOwnPropertyDescriptor(SortKeyEncoder.prototype, "encode")
      ?.value as typeof SortKeyEncoder.prototype.encode;
    let encodedRows = 0;
    const encodeSpy = vi
      .spyOn(SortKeyEncoder.prototype, "encode")
      .mockImplementation(function (
        this: InstanceType<typeof SortKeyEncoder>,
        cols,
        ids,
        from,
        count,
        sub,
      ) {
        encodedRows += count;
        return origEncode.call(this, cols, ids, from, count, sub);
      });
    try {
      const governor = new Governor(64 << 20);
      const grant = await governor.admit({
        label: "topn-asc",
        minimumBytes: sortMinimumBytes([INT, TEXT]),
        spillable: true,
      });
      const spill = new MemorySpillService();
      const sink = new CollectSink();
      const op = new SortOperator(
        {
          types: [INT, TEXT],
          keys: [
            { column: 0, direction: "desc", nulls: "last", collation: null },
            { column: 1, direction: "asc", nulls: "last", collation: null },
          ],
          limit: 10,
          offset: 0,
          withTies: false,
        },
        { grant, spill, queryId: 10 },
        sink,
      );
      await drive(new ArraySource(ascBatches), op);
      await op.closed;
      expect(sink.rows.map((r) => r[1])).toEqual(
        Array.from({ length: 10 }, (_, k) => `row_6_${String(k).padStart(4, "0")}`),
      );
      // 7 batches x 300 tied rows = 2,100 rows total; without double-encoding, encodedRows === 2100
      // (with double-encoding on batches 1..6 when m === count, encodedRows === 3900).
      expect(encodedRows).toBe(2100);
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
    } finally {
      encodeSpy.mockRestore();
    }

    // 2. Dictionary-encoded leading TEXT key (random distribution) with secondary key:
    // TextFirstGate activates after the first batch and rejects worse text values before encoding.
    const txtRows: Row[] = [];
    const txtBatches = [];
    for (let b = 0; b < 8; b++) {
      const len = 512;
      const codes = new Int32Array(len);
      const ids: Row[] = [];
      for (let i = 0; i < len; i++) {
        const id = b * len + i;
        const code = Math.floor(random() * dictSize);
        codes[i] = code;
        const row: Row = [dictStrings[code] ?? null, id];
        txtRows.push(row);
        ids.push(row);
      }
      const idVec = vectorOf(
        INT,
        ids.map((r) => r[1] ?? 0),
      );
      const dictCol: Vector = {
        form: "dictionary",
        type: TEXT,
        length: len,
        codes,
        dictionary: dictVec,
        dictionaryId: 1,
        validity: null,
      };
      txtBatches.push({ length: len, columns: [dictCol, idVec], selection: null });
    }
    await pg.exec(
      `DROP TABLE IF EXISTS tgate;CREATE TABLE tgate(k text,id int);INSERT INTO tgate VALUES ${txtRows.map(([k, id]) => `('${String(k)}',${String(id)})`).join(",")}`,
    );
    const expectedText = (
      await pg.query<{ id: number }>(
        "SELECT id FROM tgate ORDER BY k DESC NULLS LAST, id ASC LIMIT 10",
      )
    ).rows.map((r) => r.id);

    encodedRows = 0;
    const encodeSpy2 = vi
      .spyOn(SortKeyEncoder.prototype, "encode")
      .mockImplementation(function (
        this: InstanceType<typeof SortKeyEncoder>,
        cols,
        ids,
        from,
        count,
        sub,
      ) {
        encodedRows += count;
        return origEncode.call(this, cols, ids, from, count, sub);
      });
    try {
      const governor = new Governor(64 << 20);
      const grant = await governor.admit({
        label: "topn-text",
        minimumBytes: sortMinimumBytes([TEXT, INT]),
        spillable: true,
      });
      const spill = new MemorySpillService();
      const sink = new CollectSink();
      const op = new SortOperator(
        {
          types: [TEXT, INT],
          keys: [
            { column: 0, direction: "desc", nulls: "last", collation: null },
            { column: 1, direction: "asc", nulls: "last", collation: null },
          ],
          limit: 10,
          offset: 0,
          withTies: false,
        },
        { grant, spill, queryId: 11 },
        sink,
      );
      await drive(new ArraySource(txtBatches), op);
      await op.closed;
      expect(sink.rows.map((r) => r[1])).toEqual(expectedText);
      // Batch 0 (512 rows) establishes TextFirstGate; batches 1..7 (~3,584 rows) filter before
      // encoding, so total encoded rows stay far below total (4096) — without early compaction and
      // pre-filter, all 4,096 rows get encoded.
      expect(encodedRows).toBeLessThan(1500);
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
    } finally {
      encodeSpy2.mockRestore();
    }
    reach.beginHistory();
    reach.reach("dictionary text gate");
    reach.reach("single key encode on threshold pass");
  }, 60000);
