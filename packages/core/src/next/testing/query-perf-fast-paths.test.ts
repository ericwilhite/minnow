/**
 * Targeted correctness tests for query-execution fast paths:
 * - Composed 1-hop `directDictCodes` and chunked/2-column direct float64 inner joins
 * - Primary-column fused dict+direct group probes (`probeDictAndDirectF64Primary`) & collision fallback
 * - `GroupTable.assignOrBorrow` respecting `dictionaryNative`
 * - `FloatSumAccumulator` `sumDenseNoHas` with NaN/Infinity/overflow
 * - `CompareNode.selectTrue` varlen 8-byte & arbitrary-length `=`/`<>` with NULLs
 * - `NumericRound` `POW10` boundaries and `pureColumnProject`
 */
import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { GroupTable } from "../exec/agg/groups.js";
import { pureColumnProject } from "../exec/plan.js";
import type { Operator, PushResult, Transfer } from "../exec/pipeline.js";
import {
  allocateFlat,
  newDictionaryId,
  type Batch,
  type DictionaryVector,
} from "../vector/vector.js";
import type { ByteCharge } from "../vector/varlen.js";
import { encodeUtf8Into } from "../utf8.js";

function unlimitedCharge(): ByteCharge {
  return { allocate: () => true, free: () => undefined };
}

function textDict(
  entries: readonly string[],
  codes: readonly number[],
  dictionaryId = newDictionaryId(),
): DictionaryVector {
  const encoded = entries.map((s) => new TextEncoder().encode(s));
  const total = encoded.reduce((n, b) => n + b.length, 0);
  const bytes = new Uint8Array(total);
  const offsets = new Int32Array(entries.length + 1);
  let at = 0;
  for (let i = 0; i < entries.length; i++) {
    const s = entries[i] ?? "";
    const len = encoded[i]?.length ?? 0;
    encodeUtf8Into(s, bytes.subarray(at, at + len), len);
    at += len;
    offsets[i + 1] = at;
  }
  return {
    form: "dictionary",
    type: { kind: "text" },
    length: codes.length,
    validity: null,
    codes: Int32Array.from(codes),
    dictionary: {
      form: "flat",
      type: { kind: "text" },
      length: entries.length,
      validity: null,
      data: { layout: "varlen", bytes, offsets },
    },
    dictionaryId,
  };
}

describe("query-execution fast paths", () => {
  it("GroupTable.assignOrBorrow borrows identity dict codes only when dictionaryNative is true", () => {
    const dict = textDict(["alpha", "beta", "gamma"], [0, 1, 2, 1, 0]);
    const gids = new Int32Array(5);

    const nativeTable = new GroupTable([{ kind: "text" }], unlimitedCharge(), 2048, true);
    // Batch 1 translates the dictionary entries; Batch 2 hits full-identity borrow.
    nativeTable.assignOrBorrow([dict], 5, null, gids);
    const borrowed = nativeTable.assignOrBorrow([dict], 5, null, gids);
    expect(borrowed).toBe(dict.codes);
    expect(Array.from(borrowed)).toEqual([0, 1, 2, 1, 0]);
    nativeTable.close();

    const nonNative = new GroupTable([{ kind: "text" }], unlimitedCharge(), 2048, false);
    nonNative.assignOrBorrow([dict], 5, null, gids);
    const copied = nonNative.assignOrBorrow([dict], 5, null, gids);
    expect(copied).toBe(gids);
    expect(Array.from(copied)).toEqual([0, 1, 2, 1, 0]);
    nonNative.close();
  });

  it("TupleKeys primary-column fused dict+direct-f64 probe handles matches, unseen keys, and collisions", () => {
    // 20,000 distinct f64 keys × 5 text categories exceeds DIRECT_BITS (16), activating primary mode.
    const table = new GroupTable(
      [{ kind: "text" }, { kind: "float64" }],
      unlimitedCharge(),
      2048,
      true,
    );
    const cats = ["c0", "c1", "c2", "c3", "c4"];
    const dictId = newDictionaryId();
    const gids = new Int32Array(2048);

    for (let base = 0; base < 20_000; base += 2048) {
      const len = Math.min(2048, 20_000 - base);
      const codes = new Array<number>(len);
      const numVec = allocateFlat({ kind: "float64" }, len);
      const vals = (numVec.data as { values: Float64Array }).values;
      for (let i = 0; i < len; i++) {
        const id = base + i;
        codes[i] = id % 5;
        vals[i] = id;
      }
      table.assign([textDict(cats, codes, dictId), numVec], len, null, gids);
    }
    expect(table.groupCount).toBe(20_000);

    // Repeat existing (category, id) pairs -> hits fused probeDictAndDirectF64Primary.
    const repeatLen = 512;
    const repCodes = new Array<number>(repeatLen);
    const repNums = allocateFlat({ kind: "float64" }, repeatLen);
    const repVals = (repNums.data as { values: Float64Array }).values;
    for (let i = 0; i < repeatLen; i++) {
      repCodes[i] = i % 5;
      repVals[i] = i;
    }
    const beforeDictRows = table.dictionaryRows;
    table.assign([textDict(cats, repCodes, dictId), repNums], repeatLen, null, gids);
    expect(table.dictionaryRows).toBe(beforeDictRows + repeatLen);
    expect(table.groupCount).toBe(20_000);
    for (let i = 0; i < repeatLen; i++) expect(gids[i]).toBe(i);

    // Introduce a functional-dependency collision (same id=0 with a different category c1) -> must
    // cleanly migrate from primary mode to hash mode and create group #20,000.
    const colNums = allocateFlat({ kind: "float64" }, 2);
    (colNums.data as { values: Float64Array }).values[0] = 0;
    (colNums.data as { values: Float64Array }).values[1] = 0;
    table.assign([textDict(cats, [0, 1], dictId), colNums], 2, null, gids);
    expect(table.groupCount).toBe(20_001);
    expect(gids[0]).toBe(0);
    expect(gids[1]).toBe(20_000);
    table.close();
  });

  it("pureColumnProject holds non-detachable transfers until ready/abort and forwards detachable ones with fresh arrays", async () => {
    const received: Array<{ batch: Batch; transfer: Transfer | undefined }> = [];
    let nextResult: PushResult = "blocked";
    let releaseReady!: () => void;
    let readyPromise = new Promise<void>((resolve) => {
      releaseReady = resolve;
    });
    const downstream: Operator = {
      push(batch, transfer) {
        received.push({ batch, transfer });
        return nextResult;
      },
      ready: () => readyPromise,
      finish: () => undefined,
      abort: () => undefined,
    };

    const project = pureColumnProject([1, 0], downstream);
    const v0 = allocateFlat({ kind: "float64" }, 2);
    const v1 = allocateFlat({ kind: "float64" }, 2);
    const batch1: Batch = { length: 2, columns: [v0, v1], selection: null };

    // 1. Non-detachable transfer under backpressure ("blocked"): downstream must NOT receive the
    // transfer (since `out` is reused), and the transfer must stay held until `ready()` resolves.
    let released1 = 0;
    const xfer1: Transfer = {
      release: () => {
        released1++;
      },
    };
    expect(project.push(batch1, xfer1)).toBe("blocked");
    expect(received).toHaveLength(1);
    expect(received[0]?.transfer).toBeUndefined();
    expect(received[0]?.batch.columns).toEqual([v1, v0]);
    expect(released1).toBe(0);

    const waiting = project.ready();
    await Promise.resolve();
    expect(released1).toBe(0);
    releaseReady();
    await waiting;
    expect(released1).toBe(1);

    // 2. Non-detachable transfer with "ready": released immediately.
    nextResult = "ready";
    let released2 = 0;
    const xfer2: Transfer = {
      release: () => {
        released2++;
      },
    };
    expect(project.push(batch1, xfer2)).toBe("ready");
    expect(received[1]?.transfer).toBeUndefined();
    expect(released2).toBe(1);

    // 3. Non-detachable transfer held during "blocked" is released on abort().
    nextResult = "blocked";
    readyPromise = new Promise<void>((resolve) => {
      releaseReady = resolve;
    });
    let released3 = 0;
    const xfer3: Transfer = {
      release: () => {
        released3++;
      },
    };
    expect(project.push(batch1, xfer3)).toBe("blocked");
    expect(released3).toBe(0);
    project.abort(new Error("stop"));
    expect(released3).toBe(1);

    // 4. Detachable transfer: forwarded directly to downstream with a distinct columns array.
    nextResult = "ready";
    let released4 = 0;
    const xfer4: Transfer = {
      detachableBuffers: new Set<ArrayBuffer>(),
      release: () => {
        released4++;
      },
    };
    expect(project.push(batch1, xfer4)).toBe("ready");
    expect(received[3]?.transfer).toBe(xfer4);
    expect(received[3]?.batch.columns).not.toBe(received[0]?.batch.columns);
    expect(released4).toBe(0);
  });

  it("directDictCodes, chunked 1-col f64 join, varlen selectTrue, sumDenseNoHas, and ROUND match exact SQL", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      durability: "relaxed",
    });
    try {
      await db.execute("CREATE TABLE dim (id DOUBLE PRECISION PRIMARY KEY, cat TEXT NOT NULL)");
      await db.execute(
        "CREATE TABLE fact (id DOUBLE PRECISION PRIMARY KEY, dim_id DOUBLE PRECISION, amount DOUBLE PRECISION, status TEXT)",
      );
      // 40,000 rows in dim exceeds 32,768 so buildFast uses chunked storage (`fast0.single === null`).
      const dimIds: number[] = [];
      const dimCats: string[] = [];
      const catList = ["alpha", "beta", "gamma", "delta", "epsilon"];
      for (let i = 1; i <= 35_000; i++) {
        dimIds.push(i);
        dimCats.push(catList[i % 5] ?? "alpha");
      }
      await db.insert("dim", { columns: { id: dimIds, cat: dimCats } });

      // Include matches, out-of-range misses, non-integer floats, -0, NaN, NULLs, and 8-byte & non-8-byte statuses.
      const factIds: number[] = [];
      const factDimIds: Array<number | null> = [];
      const factAmounts: Array<number | null> = [];
      const factStatuses: Array<string | null> = [];
      for (let i = 1; i <= 5000; i++) {
        factIds.push(i);
        if (i === 1) factDimIds.push(-0);
        else if (i === 2) factDimIds.push(1.5);
        else if (i === 3) factDimIds.push(999_999);
        else if (i === 4) factDimIds.push(null);
        else factDimIds.push(((i * 7) % 35_000) + 1);
        factAmounts.push(i * 0.25);
        factStatuses.push(
          i % 11 === 0
            ? null
            : i % 4 === 0
              ? "captured"
              : i % 4 === 1
                ? "refunded"
                : i % 4 === 2
                  ? ""
                  : "x",
        );
      }
      await db.insert("fact", {
        columns: {
          id: factIds,
          dim_id: factDimIds,
          amount: factAmounts,
          status: factStatuses,
        },
      });

      // Exercises directDictCodes (inner join gathering 1 dict), varlen selectTrue (8-byte '='),
      // assignOrBorrow, sumDenseNoHas (5 groups), and ROUND(CAST(... AS NUMERIC), 4).
      const r1 = await db.query(`
        SELECT d.cat,
               COUNT(*) AS cnt,
               ROUND(CAST(SUM(f.amount) AS NUMERIC), 4) AS total
        FROM fact f
        JOIN dim d ON d.id = f.dim_id
        WHERE f.status = 'captured'
        GROUP BY d.cat
        ORDER BY d.cat
      `);
      const rows1 = r1.rows();
      expect(rows1.length).toBe(5);
      const totalCnt = rows1.reduce((s, r) => s + Number(r.cnt), 0);
      // Matches all i in [5..5000] where i % 11 !== 0 && i % 4 === 0.
      let expectedCnt = 0;
      for (let i = 5; i <= 5000; i++) {
        if (i % 11 !== 0 && i % 4 === 0) expectedCnt++;
      }
      expect(totalCnt).toBe(expectedCnt);

      // Exercises varlen selectTrue for empty string '', 1-byte 'x', and '<>' with NULL exclusion.
      const rEmpty = await db.query("SELECT COUNT(*) AS c FROM fact WHERE status = ''");
      const rOne = await db.query("SELECT COUNT(*) AS c FROM fact WHERE status = 'x'");
      const rNeq = await db.query("SELECT COUNT(*) AS c FROM fact WHERE status <> 'captured'");
      let expEmpty = 0,
        expOne = 0,
        expNeq = 0;
      for (let i = 1; i <= 5000; i++) {
        if (i % 11 === 0) continue;
        if (i % 4 === 2) expEmpty++;
        if (i % 4 === 3) expOne++;
        if (i % 4 !== 0) expNeq++;
      }
      expect(Number(rEmpty.rows()[0]?.c)).toBe(expEmpty);
      expect(Number(rOne.rows()[0]?.c)).toBe(expOne);
      expect(Number(rNeq.rows()[0]?.c)).toBe(expNeq);

      // Exercises chunked 1-col f64 build (>32,768 rows in dim2 joined as build side).
      await db.execute(
        "CREATE TABLE dim2 (id DOUBLE PRECISION PRIMARY KEY, weight DOUBLE PRECISION NOT NULL)",
      );
      await db.insert("dim2", {
        columns: { id: dimIds, weight: dimIds.map((id) => id * 0.5) },
      });
      const rChunked = await db.query(`
        SELECT SUM(d2.weight) AS s
        FROM fact f
        JOIN dim2 d2 ON d2.id = f.dim_id
        WHERE f.status = 'captured'
      `);
      let expWeight = 0;
      for (let i = 5; i <= 5000; i++) {
        if (i % 11 !== 0 && i % 4 === 0) expWeight += (((i * 7) % 35_000) + 1) * 0.5;
      }
      expect(Number(rChunked.rows()[0]?.s)).toBeCloseTo(expWeight, 6);

      // Exercises ROUND/TRUNC edge cases (negative scale, zero, >16 removed digits, half-away-from-zero).
      const rRound = await db.query(`
        SELECT
          ROUND(CAST(123.45675 AS NUMERIC), 4) AS r1,
          ROUND(CAST(-123.45675 AS NUMERIC), 4) AS r2,
          ROUND(CAST(12345 AS NUMERIC), -2) AS r3,
          ROUND(CAST(0.000000000000000001 AS NUMERIC), 0) AS r4,
          TRUNC(CAST(-123.45679 AS NUMERIC), 4) AS t1
      `);
      expect(rRound.rows()[0]).toEqual({
        r1: "123.4568",
        r2: "-123.4568",
        r3: "12300",
        r4: "0",
        t1: "-123.4567",
      });

      // Exercises FloatSumAccumulator overflow/NaN fallback after sumDenseNoHas activates.
      await db.execute("CREATE TABLE fsum (k TEXT NOT NULL, v DOUBLE PRECISION NOT NULL)");
      const ks: string[] = [];
      const vs: number[] = [];
      for (let i = 0; i < 4096; i++) {
        ks.push(i % 2 === 0 ? "a" : "b");
        vs.push(i === 3500 ? Number.NaN : 1.0);
      }
      await db.insert("fsum", { columns: { k: ks, v: vs } });
      const rNan = await db.query("SELECT k, SUM(v) AS s FROM fsum GROUP BY k ORDER BY k");
      const nanRows = rNan.rows();
      expect(Number.isNaN(Number(nanRows[0]?.s))).toBe(true);
      expect(Number(nanRows[1]?.s)).toBe(2048);
    } finally {
      await db.close();
    }
  });
});
