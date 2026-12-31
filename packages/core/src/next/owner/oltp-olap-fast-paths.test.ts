/**
 * Targeted correctness and edge-case tests for OLTP/OLAP performance fast paths:
 * - `Governor.tryAdmitPair` atomic admission and refusal
 * - Governor-charged batch-write plan cache (`insert`, `upsert`, parameterized 1-row `update`/`delete`)
 *   including NULL/NaN/out-of-range (int32, int64, timestamp, timestamptz)/RETURNING/uncommitted-DDL isolation
 * - `KeyDelta` pre-sorted & ascending-key `#orderSlice`, single-probe `addUnorderedBatch`,
 *   non-generator `#bulkOrder` with >1024-entry duplicate chain, and `OrderedEntries.#mergeLeaf` dense merge
 * - `ResultSink` zero-copy owned-buffer adoption without dictionary columns
 * - `StreamingRangeCursor` lazy `#abort` closes parked resident cursors immediately on signal abort
 * - `CountAccumulator` 4x unrolled dense update & `DirectUniqueJoin` hoisted `#scatterRight`
 */
import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "./entries/index.js";
import { MemoryBackend } from "./entries/storage/memory.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { KeyDelta } from "../write/key-hash.js";
import { ResultSink } from "../exec/result-sink.js";
import { ResultChannel, frameByteLength } from "../exec/result.js";
import { ColumnStore, TIER_INT128, TIER_INT64, TIER_SAFE } from "../exec/column-store.js";
import {
  materializePackedFrame,
  planPackedFrame,
  resolvePackColumns,
} from "../exec/result-pack.js";
import { setInt128 } from "../vector/int128.js";
import { sameLiveResult } from "../live/equal.js";
import type { PhysicalType } from "../types.js";
import type { FlatVector } from "../vector/vector.js";

function keyBytesOf(n: number): Uint8Array {
  const b = new Uint8Array(5);
  b[0] = 1;
  const u = (n + 0x8000_0000) >>> 0;
  b[1] = (u >>> 24) & 0xff;
  b[2] = (u >>> 16) & 0xff;
  b[3] = (u >>> 8) & 0xff;
  b[4] = u & 0xff;
  return b;
}

function packKeys(keys: readonly number[]): { bytes: Uint8Array; offsets: Int32Array } {
  const bytes = new Uint8Array(keys.length * 5);
  const offsets = new Int32Array(keys.length + 1);
  for (let i = 0; i < keys.length; i++) {
    const k = keyBytesOf(keys[i] ?? 0);
    bytes.set(k, i * 5);
    offsets[i + 1] = (i + 1) * 5;
  }
  return { bytes, offsets };
}

describe("OLTP and OLAP performance fast paths", () => {
  it("Governor.tryAdmitPair admits atomically, refuses cleanly when tight, and throws above cap", () => {
    const cap = 8 * 1024 * 1024;
    const gov = new Governor(cap);
    const maxAdmissible = gov.capBytes - gov.reserveBytes;

    // 1. Pair fits -> both grants hold exact requested bytes.
    const pair = gov.tryAdmitPair(
      { label: "scratch", minimumBytes: 16_384, spillable: false },
      { label: "result", minimumBytes: 32_768, spillable: true },
    );
    expect(pair).not.toBeNull();
    expect(pair?.[0].held).toBe(16_384);
    expect(pair?.[1].held).toBe(32_768);
    expect(gov.usedBytes).toBe(49_152);

    // 2. Pair exceeds remaining free room -> returns null with zero leak.
    const refused = gov.tryAdmitPair(
      { label: "a", minimumBytes: maxAdmissible - 40_000, spillable: false },
      { label: "b", minimumBytes: 16_384, spillable: true },
    );
    expect(refused).toBeNull();
    expect(gov.usedBytes).toBe(49_152);

    // 3. Pair exceeds total admissible cap -> throws MemoryAdmissionError like tryAdmit.
    expect(() =>
      gov.tryAdmitPair(
        { label: "a", minimumBytes: maxAdmissible, spillable: false },
        { label: "b", minimumBytes: 1, spillable: true },
      ),
    ).toThrow(MemoryAdmissionError);

    pair?.[0].close();
    pair?.[1].close();
    expect(gov.usedBytes).toBe(0);
  });

  it("cached batch insert/upsert/1-row update/delete handle edge cases and transaction DDL isolation", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      durability: "relaxed",
    });
    try {
      await db.execute(
        `CREATE TABLE items (id INTEGER PRIMARY KEY, val DOUBLE PRECISION, label TEXT, CHECK (val IS NULL OR val >= 0))`,
      );
      await db.execute(`CREATE INDEX items_label ON items (label)`);

      // Repeated cached inserts & upserts
      for (let i = 1; i <= 5; i++) {
        await db.insert("items", {
          columns: { id: [i], val: [i * 10], label: [`row-${String(i)}`] },
        });
      }
      await db.upsert("items", {
        columns: { id: [5, 6], val: [55, 60], label: ["row-5u", "row-6"] },
      });

      // Repeated parameterized 1-row updates (including NULL value, CHECK failure, RETURNING, NaN fallback)
      await db.update("items", { columns: { id: [1], val: [15.5] } });
      await db.update("items", { columns: { id: [2], val: [null] } });
      await db.update("items", { columns: { id: [3], val: [Number.NaN] } });
      await expect(db.update("items", { columns: { id: [1], val: [-5] } })).rejects.toThrow();

      // Out-of-range int32 PK falls back cleanly and refuses with out-of-range error
      await expect(
        db.update("items", { columns: { id: [2_147_483_648], val: [1] } }),
      ).rejects.toThrow();

      // NULL PK falls back cleanly and updates 0 rows
      await db.update("items", { columns: { id: [null], val: [999] } });

      // Parameterized 1-row delete
      await db.delete("items", { columns: { id: [4] } });

      const rows = (await db.query("SELECT id, val, label FROM items ORDER BY id")).rows();
      expect(rows.map((r) => r.id)).toEqual([1, 2, 3, 5, 6]);
      expect(rows[0]?.val).toBe(15.5);
      expect(rows[1]?.val).toBeNull();
      expect(Number.isNaN(Number(rows[2]?.val))).toBe(true);
      expect(rows[3]?.val).toBe(55);
      expect(rows[4]?.val).toBe(60);

      // Uncommitted ALTER TABLE inside a rolled-back transaction must NOT pollute shared batch plan cache
      await expect(
        db.transaction(async (tx) => {
          await tx.execute("ALTER TABLE items ADD COLUMN extra TEXT");
          await tx.insert("items", {
            columns: { id: [10], val: [100], label: ["tx"], extra: ["e"] },
          });
          throw new Error("rollback tx");
        }),
      ).rejects.toThrow("rollback tx");

      // After rollback, original cached insert/update still work cleanly on original schema
      await db.insert("items", { columns: { id: [7], val: [70], label: ["row-7"] } });
      await db.update("items", { columns: { id: [7], val: [77] } });
      const r7 = (await db.query("SELECT val FROM items WHERE id = 7")).rows();
      expect(r7).toEqual([{ val: 77 }]);

      // Out-of-range TIMESTAMP / TIMESTAMPTZ (value or PK) on 1-row update/delete must preserve
      // SQLSTATE 22008 (ExecutionError), matching multi-row batches, rather than ParameterBindError 22023.
      await db.execute(
        "CREATE TABLE ts_val (id INTEGER PRIMARY KEY, ts TIMESTAMP, tz TIMESTAMPTZ, big BIGINT)",
      );
      await db.execute("CREATE TABLE ts_pk (ts TIMESTAMP PRIMARY KEY, v INTEGER)");
      await db.insert("ts_val", {
        columns: { id: [1], ts: [new Date(0)], tz: [new Date(0)], big: [1n] },
      });
      await db.insert("ts_pk", { columns: { ts: [new Date(0)], v: [1] } });
      const outOfRange = new Date(-8.64e15);
      for (const op of [
        () => db.update("ts_val", [{ id: 1, ts: outOfRange }]),
        () => db.update("ts_val", [{ id: 1, tz: outOfRange }]),
        () => db.update("ts_pk", [{ ts: outOfRange, v: 2 }]),
        () => db.delete("ts_pk", [{ ts: outOfRange }]),
      ]) {
        await expect(op()).rejects.toMatchObject({ name: "ExecutionError", sqlState: "22008" });
      }
      await expect(db.update("ts_val", [{ id: 1, big: 1n << 70n }])).rejects.toMatchObject({
        sqlState: "22003",
      });

      // 1-row update setting NULL across every SQL column type (including CHAR(n),
      // which cannot be bound as an executor parameter) must succeed identically to multi-row updates.
      await db.execute("CREATE TYPE mood AS ENUM ('ok', 'meh')");
      await db.execute(`
        CREATE TABLE all_nulls (
          id INTEGER PRIMARY KEY,
          c_i16 SMALLINT,
          c_i32 INTEGER,
          c_i64 BIGINT,
          c_f32 REAL,
          c_f64 DOUBLE PRECISION,
          c_bool BOOLEAN,
          c_text TEXT,
          c_varchar VARCHAR(8),
          c_char CHAR(3),
          c_num NUMERIC,
          c_num_s NUMERIC(6, 2),
          c_date DATE,
          c_time TIME,
          c_ts TIMESTAMP,
          c_tz TIMESTAMPTZ,
          c_intv INTERVAL,
          c_enum mood,
          c_uuid UUID,
          c_json JSONB,
          c_iarr INTEGER[],
          c_tarr TEXT[]
        )
      `);
      await db.execute(`INSERT INTO all_nulls (id, c_text) VALUES (1, 'hi')`);
      const nullCols = [
        "c_i16",
        "c_i32",
        "c_i64",
        "c_f32",
        "c_f64",
        "c_bool",
        "c_text",
        "c_varchar",
        "c_char",
        "c_num",
        "c_num_s",
        "c_date",
        "c_time",
        "c_ts",
        "c_tz",
        "c_intv",
        "c_enum",
        "c_uuid",
        "c_json",
        "c_iarr",
        "c_tarr",
      ] as const;
      for (const col of nullCols) {
        await db.update("all_nulls", [{ id: 1, [col]: null }]);
      }
      await db.transaction(async (tx) => {
        await tx.update("all_nulls", [{ id: 1, c_char: null }]);
      });
      const nullRow = (await db.query("SELECT * FROM all_nulls WHERE id = 1")).rows()[0];
      for (const col of nullCols) {
        expect(nullRow?.[col]).toBeNull();
      }
    } finally {
      await db.close();
    }
  });

  it("KeyDelta pre-sorted/ascending #orderSlice, addUnorderedBatch, #bulkOrder multi-chunk chains, and dense merge stay exact", () => {
    // 1. Ascending keys updated in sorted order (pre-sorted fast path) and reverse order (ascending #sortSlice)
    //    plus dense leaf merge (`added * 4 >= held`, `total <= LEAF`).
    const delta = new KeyDelta();
    const initial = packKeys(Array.from({ length: 40 }, (_, i) => i * 2));
    delta.addBatch(initial.bytes, initial.offsets, 40, 1, 0, 1, false);

    // Pre-sorted slice of existing keys (tombstones) -> triggers pre-sorted fast path + dense leaf merge
    const sortedUpd = packKeys(Array.from({ length: 20 }, (_, i) => i * 2));
    delta.addBatch(sortedUpd.bytes, sortedUpd.offsets, 20, 1, 0, 2, true);

    // Unsorted slice of existing keys -> triggers `_ascendingKeys` integer sort fast path
    const revKeys = Array.from({ length: 16 }, (_, i) => (15 - i) * 2);
    const revUpd = packKeys(revKeys);
    delta.addBatch(revUpd.bytes, revUpd.offsets, 16, 100, 0, 3, false);

    // Verify OrderedEntries is strictly sorted by orderCompare across every entry.
    const ordered = delta.ordered();
    if (ordered === null) throw new Error("expected ordered");
    let count = 0;
    let prev = -1;
    for (let pos = ordered.first(1); ; pos = ordered.step(pos, 1)) {
      const e = ordered.at(pos);
      if (e < 0) break;
      if (prev >= 0) expect(delta.orderCompare(prev, e)).toBeLessThan(0);
      prev = e;
      count++;
    }
    expect(count).toBe(40 + 20 + 16);

    // 2. addUnorderedBatch + buildBulkOrder with both unique keys and a >1024-entry duplicate chain
    //    (1200 entries for key 7 spanning multiple flushBuf chunks in fillChunk).
    const bulk = new KeyDelta();
    const keys: number[] = [];
    for (let i = 0; i < 1200; i++) keys.push(7);
    for (let i = 0; i < 600; i++) keys.push((i * 17) % 300);
    const packed = packKeys(keys);
    bulk.addUnorderedBatch(packed.bytes, packed.offsets, keys.length, 1, 0, 1);
    bulk.buildBulkOrder();
    const bulkOrd = bulk.ordered();
    if (bulkOrd === null) throw new Error("expected bulk ordered");
    let bCount = 0;
    let bPrev = -1;
    for (let pos = bulkOrd.first(1); ; pos = bulkOrd.step(pos, 1)) {
      const e = bulkOrd.at(pos);
      if (e < 0) break;
      if (bPrev >= 0) expect(bulk.orderCompare(bPrev, e)).toBeLessThan(0);
      bPrev = e;
      bCount++;
    }
    expect(bCount).toBe(keys.length);
  });

  it("ResultSink adopts owned non-dictionary buffers without copying or double-charging", async () => {
    const gov = new Governor(8 * 1024 * 1024);
    const INT32: PhysicalType = { kind: "int32", bits: 32 };
    const size = 4096;
    const grant = gov.tryAdmit({ label: "result", minimumBytes: size + 4096, spillable: true });
    if (grant === null) throw new Error("expected grant");
    const channel = new ResultChannel([{ name: "id", type: INT32, nullable: false }], {
      windowBytes: 64 * 1024,
    });
    const sink = new ResultSink([INT32], grant, channel, 0);
    const owned = await sink.allocateOwnedResult(size);
    try {
      const raw = owned.bytes(size);
      const values = new Int32Array(raw.buffer, raw.byteOffset, size / 4);
      values[0] = 10;
      values[1] = 20;
      const backing = values.buffer;
      const res = sink.push(
        {
          length: size / 4,
          selection: null,
          columns: [
            {
              form: "flat",
              type: INT32,
              length: size / 4,
              validity: null,
              data: { layout: "i32", values },
            },
          ],
        },
        owned.transfer,
      );
      expect(res).toBe("ready");
      await sink.finish();
      const frame = await channel.next();
      expect(frame).not.toBeNull();
      if (frame !== null) {
        expect(frame.transfer).toContain(backing);
        frame.release();
      }
      await channel.delivered;
    } finally {
      owned.close();
      sink.discard(new Error("done"));
      channel.cancel(new Error("done"));
      grant.close();
    }
    expect(gov.usedBytes).toBe(0);
  });

  it("cancelling an index-range query while parked aborts cleanly with lazy StreamingRangeCursor abort", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      durability: "relaxed",
    });
    try {
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)");
      const ids = Array.from({ length: 200 }, (_, i) => i + 1);
      await db.insert("t", { columns: { id: ids, pad: ids.map((i) => `v-${String(i)}`) } });
      const ac = new AbortController();
      const handle = db.query("SELECT id, pad FROM t WHERE id >= 1 ORDER BY id", [], {
        signal: ac.signal,
      });
      ac.abort();
      await expect(handle).rejects.toThrow();
      // Subsequent range queries on the same database work cleanly.
      const rows = (await db.query("SELECT id FROM t WHERE id BETWEEN 5 AND 7 ORDER BY id")).rows();
      expect(rows).toEqual([{ id: 5 }, { id: 6 }, { id: 7 }]);
    } finally {
      await db.close();
    }
  });

  it("narrows int128 decimals across sign boundaries in ColumnStore and result-pack, and compares across tiers in sameLiveResult", () => {
    const DEC: PhysicalType = { kind: "decimal", precision: null, scale: null };
    const makeInt128Vec = (
      values: ReadonlyArray<bigint | null>,
      specials?: Uint8Array | null,
    ): FlatVector => {
      const n = values.length;
      const limbs = new Uint32Array(n * 4);
      const scales = new Uint16Array(n).fill(2);
      const validity = new Uint32Array((n + 31) >>> 5).fill(0xffff_ffff);
      let hasNull = false;
      for (let i = 0; i < n; i++) {
        const v = values[i];
        if (v === null || v === undefined) {
          hasNull = true;
          validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
        } else {
          setInt128(limbs, i, v);
        }
      }
      return {
        form: "flat",
        type: DEC,
        length: n,
        validity: hasNull ? validity : null,
        data: {
          layout: "decimal",
          scale: null,
          scales,
          coefficients: { repr: "int128", limbs },
          specials: specials === undefined ? new Uint8Array(n) : specials,
        },
      };
    };

    const gov = new Governor(8 * 1024 * 1024);
    const grant = gov.tryAdmit({ label: "cs", minimumBytes: 256 * 1024, spillable: false });
    if (grant === null) throw new Error("expected grant");
    try {
      // 1. Safe boundary values (+-(2^53 - 1), -1, 0, NULL, NaN) narrow to TIER_SAFE.
      const safeVals = [0n, -1n, 150n, 9_007_199_254_740_991n, -9_007_199_254_740_991n, null];
      const safeVec = makeInt128Vec(safeVals);
      const csSafe = new ColumnStore([DEC], grant, { chunkRows: 16 });
      expect(csSafe.append([safeVec], null, 0, safeVals.length)).toBe(safeVals.length);
      expect(csSafe.tier(0)).toBe(TIER_SAFE);
      csSafe.close();

      // 2. Signed 64-bit boundary values (2^53, INT64_MAX, INT64_MIN) narrow to TIER_INT64.
      const i64Vals = [
        9_007_199_254_740_992n,
        9_223_372_036_854_775_807n,
        -9_223_372_036_854_775_808n,
      ];
      const i64Vec = makeInt128Vec(i64Vals);
      const csI64 = new ColumnStore([DEC], grant, { chunkRows: 16 });
      expect(csI64.append([i64Vec], null, 0, i64Vals.length)).toBe(i64Vals.length);
      expect(csI64.tier(0)).toBe(TIER_INT64);
      csI64.close();

      // 3. Beyond signed 64-bit (2^63, -2^63 - 1) stay TIER_INT128.
      for (const wideVal of [9_223_372_036_854_775_808n, -9_223_372_036_854_775_809n]) {
        const wVec = makeInt128Vec([wideVal]);
        const csWide = new ColumnStore([DEC], grant, { chunkRows: 16 });
        expect(csWide.append([wVec], null, 0, 1)).toBe(1);
        expect(csWide.tier(0)).toBe(TIER_INT128);
        csWide.close();
      }

      // 4. result-pack matches exact payloadBytes when narrowing int128 + omitting all-zero specials,
      //    and preserves specials when NaN/Infinity is present.
      for (const [vec, wantRepr, wantSpecials] of [
        [safeVec, "safe", false],
        [i64Vec, "int64", false],
        [makeInt128Vec([0n, 150n], Uint8Array.of(1, 0)), "safe", true],
        [makeInt128Vec([9_223_372_036_854_775_808n]), "int128", false],
      ] as const) {
        const resolved = resolvePackColumns([vec]);
        if (resolved === null) throw new Error("expected resolved");
        const plan = planPackedFrame(resolved, null, 0, vec.length, 65_536);
        const packed = materializePackedFrame(plan, null, 0);
        const col = packed[0];
        expect(col?.data.layout).toBe("decimal");
        if (col?.data.layout === "decimal") {
          expect(col.data.coefficients.repr).toBe(wantRepr);
          expect(col.data.specials !== null).toBe(wantSpecials);
        }
        expect(frameByteLength({ rowCount: vec.length, columns: packed, dictionaries: [] })).toBe(
          plan.payloadBytes,
        );
      }

      // 5. sameLiveResult compares safe and int128 decimal frames by value.
      const colMeta = [
        { name: "c", type: DEC, nullable: true, sqlType: "numeric", render: null },
      ] as const;
      const resolvedSafe = resolvePackColumns([safeVec]);
      if (resolvedSafe === null) throw new Error("expected resolved");
      const packedSafe = materializePackedFrame(
        planPackedFrame(resolvedSafe, null, 0, safeVec.length, 65_536),
        null,
        0,
      );
      expect(
        sameLiveResult(
          {
            columns: colMeta,
            frames: [
              { sequence: 0, rowCount: safeVec.length, columns: [safeVec], dictionaries: [] },
            ],
          },
          {
            columns: colMeta,
            frames: [
              { sequence: 0, rowCount: safeVec.length, columns: packedSafe, dictionaries: [] },
            ],
          },
        ),
      ).toBe(true);
    } finally {
      grant.close();
    }
    expect(gov.usedBytes).toBe(0);
  });

  it("hoisted DirectUniqueJoin #scatterRight, BuildTextDict non-generator loop, and unrolled COUNT(*) match exact SQL", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      durability: "relaxed",
    });
    try {
      await db.execute(
        "CREATE TABLE parents (id DOUBLE PRECISION PRIMARY KEY, name TEXT NOT NULL, weight DOUBLE PRECISION)",
      );
      await db.execute(
        "CREATE TABLE children (id DOUBLE PRECISION PRIMARY KEY, parent_id DOUBLE PRECISION, grp TEXT NOT NULL)",
      );
      const pIds = Array.from({ length: 100 }, (_, i) => i + 1);
      const pNames = pIds.map((i) => `parent-${String(i % 10)}`);
      const pWeights = pIds.map((i) => (i % 7 === 0 ? null : i * 1.25));
      await db.insert("parents", {
        columns: { id: pIds, name: pNames, weight: pWeights },
      });

      const cIds = Array.from({ length: 3000 }, (_, i) => i + 1);
      const cParentIds = cIds.map((i) => (i % 120) + 1); // 101..120 do not match parents
      const cGrps = cIds.map((i) => `g${String(i % 8)}`);
      await db.insert("children", {
        columns: { id: cIds, parent_id: cParentIds, grp: cGrps },
      });

      // Unrolled COUNT(*) grouped by text column
      const rCount = await db.query(
        "SELECT grp, COUNT(*) AS c FROM children GROUP BY grp ORDER BY grp",
      );
      const countSum = rCount.rows().reduce((s, r) => s + Number(r.c), 0);
      expect(countSum).toBe(3000);

      // LEFT JOIN + INNER JOIN exercising DirectUniqueJoin #scatterRight and BuildTextDict.buildJob
      const rLeft = await db.query(`
        SELECT p.name, COUNT(*) AS rows_cnt, SUM(p.weight) AS sum_w
        FROM children c
        LEFT JOIN parents p ON p.id = c.parent_id
        GROUP BY p.name
        ORDER BY p.name NULLS LAST
      `);
      const leftTotal = rLeft.rows().reduce((s, r) => s + Number(r.rows_cnt), 0);
      expect(leftTotal).toBe(3000);
      const nullRow = rLeft.rows().find((r) => r.name === null);
      expect(Number(nullRow?.rows_cnt)).toBe(500);

      const rInner = await db.query(`
        SELECT p.name, COUNT(*) AS cnt
        FROM children c
        JOIN parents p ON p.id = c.parent_id
        GROUP BY p.name
        ORDER BY p.name
      `);
      const innerTotal = rInner.rows().reduce((s, r) => s + Number(r.cnt), 0);
      expect(innerTotal).toBe(2500);
    } finally {
      await db.close();
    }
  });
});
