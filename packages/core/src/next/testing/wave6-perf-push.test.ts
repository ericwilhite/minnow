/**
 * Wave 6 Lane 3 correctness, PGlite oracle, memory-accounting, and mutant-killing tests for:
 * - Bounded `DENSE_RANK() <= k` + `decimal` ORDER BY keys in `GroupedTopK` (including `checkpointable`)
 * - `TupleKeys.dictAndIds2` (`(dict, id)` / `(id, dict)` under `HybridAggregate`), `NumberKeys`
 *   direct-mapped int32 fast path + mid-batch fallback, `ByteKeys.#flat` short-string word compares,
 *   and selection-aware `Int32Keys.growthBytes`
 * - `JoinTable` unique-first 1-bit `countOnly` bitset + duplicate promotion, float64 direct/words
 *   joins, `HashJoin` `#emitChainedFast` `(i32, f64)` / `(i32, dict, f64)` / `(dict, f64, f64)`
 *   with `CHAIN_CURSOR` carryover, and single-slab `Shared` scratch
 * - `decodeInt32` direct monomorphic delta decoding (`deltaInt32Const/8/16/32`) with unaligned
 *   sub-ranges, and `sumDec64For{8,16,32}Page` unboxed `-0` accumulators + 32-row validity words
 * - `GroupTopN.offerDirect` specialized `(count, i32)` sift-down with ties and negative keys
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import type { ByteBudget } from "../access/space.js";
import { GroupTable } from "../exec/agg/groups.js";
import {
  sumDec64For32Page,
  sumDec64For16Page,
  sumDec64For8Page,
} from "../exec/agg/page-decimal.js";
import { PageEncoding } from "../format/manifest.js";
import { JoinTable } from "../exec/join-table.js";
import { KeyLayout, KeyScratch } from "../exec/join-keys.js";
import { ColumnStore } from "../exec/column-store.js";
import { F64, I32, TEXT, numbers } from "../exec/kernels/test-support.js";
import { ChunkReader } from "../page/reader.js";
import { writeGroup } from "../page/test-support.js";
import type { FlatVector } from "../vector/vector.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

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

async function queryMinnow(
  core: StorageCore,
  sql: string,
): Promise<Array<Record<string, unknown>>> {
  const res = await core.execute(sql);
  if (res.kind !== "rows" || !("columns" in res))
    throw new Error(`Expected rows result, got ${res.kind}`);
  return oracleRows(res);
}

function normalizeRow(row: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(row)) {
    if (typeof v === "bigint") out[k] = Number(v);
    else if (typeof v === "number") out[k] = Object.is(v, -0) ? 0 : Math.round(v * 1e6) / 1e6;
    else if (typeof v === "string" && /^-?\d+(\.\d+)?$/.test(v)) out[k] = Number(v);
    else out[k] = v;
  }
  return out;
}

async function insertChunked(
  core: StorageCore,
  pgSchema: string,
  table: string,
  tuples: readonly string[],
  chunkSize = 350,
): Promise<void> {
  await pg.exec(`SET search_path TO ${pgSchema}`);
  for (let i = 0; i < tuples.length; i += chunkSize) {
    const sql = `INSERT INTO ${table} VALUES ${tuples.slice(i, i + chunkSize).join(",")}`;
    await core.execute(sql);
    await pg.exec(sql);
  }
}

async function assertMatchesPg(core: StorageCore, pgSchema: string, sql: string): Promise<void> {
  await pg.exec(`SET search_path TO ${pgSchema}`);
  const [got, expected] = await Promise.all([queryMinnow(core, sql), pg.query(sql)]);
  const gotNorm = got.map(normalizeRow);
  const expNorm = (expected.rows as Array<Record<string, unknown>>).map(normalizeRow);
  expect(gotNorm).toEqual(expNorm);
}

function makeFlatText(values: readonly string[]): FlatVector {
  const encoder = new TextEncoder();
  const encoded = values.map((s) => encoder.encode(s));
  let total = 0;
  for (const b of encoded) total += b.length;
  const bytes = new Uint8Array(total);
  const offsets = new Int32Array(values.length + 1);
  let pos = 0;
  for (let i = 0; i < encoded.length; i++) {
    const b = encoded[i];
    if (b === undefined) continue;
    bytes.set(b, pos);
    pos += b.length;
    offsets[i + 1] = pos;
  }
  return {
    form: "flat",
    type: TEXT,
    length: values.length,
    validity: null,
    data: { layout: "varlen", bytes, offsets },
  };
}

describe("Wave 6 analytical performance push (PGlite oracle & mutant killers)", () => {
  it("GroupedTopK DENSE_RANK() <= k with decimal ORDER BY keys matches PGlite on ties, specials, mixed scales, and S_q7 shape", async () => {
    const core = await new StorageCore(8192).open();
    const schema = "w6_dense_rank";
    try {
      await pg.exec(
        `DROP SCHEMA IF EXISTS ${schema} CASCADE; CREATE SCHEMA ${schema}; SET search_path TO ${schema};`,
      );

      const ddl1 = `CREATE TABLE products (product_id INTEGER PRIMARY KEY, category TEXT)`;
      const ddl2 = `CREATE TABLE order_items (item_id INTEGER PRIMARY KEY, product_id INTEGER, quantity INTEGER, unit_price DOUBLE PRECISION)`;
      await core.execute(ddl1);
      await core.execute(ddl2);
      await pg.exec(`${ddl1}; ${ddl2};`);

      // Build 5 categories x 60 products with deliberate revenue ties at ranks 1, 2, 3, and 4.
      const categories = ["electronics", "books", "apparel", "home", "toys"];
      const prodVals: string[] = [];
      for (let p = 1; p <= 300; p++) {
        const cat = categories[(p - 1) % categories.length] ?? "toys";
        prodVals.push(`(${String(p)}, '${cat}')`);
      }
      await insertChunked(core, schema, "products", prodVals);

      const itemVals: string[] = [];
      let itemId = 1;
      for (let p = 1; p <= 300; p++) {
        const bucket = Math.floor((p - 1) / 5);
        let price = 10 + (bucket % 7) * 1.25;
        let qty = 1;
        if (bucket === 0 || bucket === 1) {
          price = 250.0;
          qty = 4;
        } else if (bucket === 2 || bucket === 3) {
          price = 125.0;
          qty = 4;
        } else if (bucket === 4 || bucket === 5) {
          price = 62.5;
          qty = 4;
        }
        for (let r = 0; r < 3; r++) {
          itemVals.push(
            `(${String(itemId++)}, ${String(p)}, ${String(qty)}, ${String(price / 3)})`,
          );
        }
      }
      await insertChunked(core, schema, "order_items", itemVals);

      // Also test mixed decimal scales, NULLs, NaN, +/-Infinity, and pure DENSE_RANK ties (no tie-breaker!).
      const ddl3 = `CREATE TABLE dec_ranks (part TEXT, k INTEGER, amt NUMERIC)`;
      await core.execute(ddl3);
      await pg.exec(`${ddl3};`);
      const decRows = [
        `('a', 1, 100.50)`,
        `('a', 2, 100.5)`, // equal value, different scale -> same dense_rank!
        `('a', 3, 100.5000)`, // third tie at rank 1
        `('a', 4, 80.25)`, // rank 2 (NOT rank 4 as RANK() would give!)
        `('a', 5, 80.250)`, // tie at rank 2
        `('a', 6, 50.0)`, // rank 3
        `('a', 7, 25.0)`, // rank 4 -> excluded by <= 3
        `('a', 8, NULL)`, // NULLS FIRST in DESC -> rank 1 when DESC!
        `('b', 1, 'NaN'::numeric)`,
        `('b', 2, 'Infinity'::numeric)`,
        `('b', 3, '-Infinity'::numeric)`,
        `('b', 4, 123456789012345678901234567890.7890)`,
        `('b', 5, -123456789012345678901234567890.7890)`,
        `('b', 6, 0.0000)`,
        `('b', 7, 0)`,
      ];
      await core.execute(`INSERT INTO dec_ranks VALUES ${decRows.join(",")}`);
      await pg.exec(`INSERT INTO dec_ranks VALUES ${decRows.join(",")}`);

      const sq7 = `
        WITH product_revenue AS (
          SELECT p.category AS category, i.product_id AS product_id, SUM(i.quantity * i.unit_price) AS revenue
          FROM order_items i JOIN products p ON p.product_id = i.product_id
          GROUP BY p.category, i.product_id
        ),
        ranked AS (
          SELECT category, product_id, revenue,
                 DENSE_RANK() OVER (PARTITION BY category ORDER BY ROUND(CAST(revenue AS NUMERIC), 4) DESC, product_id) AS rnk
          FROM product_revenue
        )
        SELECT category, product_id, revenue, rnk
        FROM ranked WHERE rnk <= 3
        ORDER BY category, rnk, product_id
      `;
      const pureDenseTies = `
        WITH ranked AS (
          SELECT part, k, amt,
                 DENSE_RANK() OVER (PARTITION BY part ORDER BY amt DESC) AS rnk
          FROM dec_ranks
        )
        SELECT part, k, CAST(amt AS TEXT) AS amt_txt, rnk
        FROM ranked WHERE rnk <= 3
        ORDER BY part, rnk, k
      `;
      const denseNullsLast = `
        WITH ranked AS (
          SELECT part, k, amt,
                 DENSE_RANK() OVER (PARTITION BY part ORDER BY amt DESC NULLS LAST) AS rnk
          FROM dec_ranks
        )
        SELECT part, k, CAST(amt AS TEXT) AS amt_txt, rnk
        FROM ranked WHERE rnk <= 3
        ORDER BY part, rnk, k
      `;
      const denseAsc = `
        WITH ranked AS (
          SELECT part, k, amt,
                 DENSE_RANK() OVER (PARTITION BY part ORDER BY amt ASC NULLS FIRST) AS rnk
          FROM dec_ranks
        )
        SELECT part, k, CAST(amt AS TEXT) AS amt_txt, rnk
        FROM ranked WHERE rnk <= 2
        ORDER BY part, rnk, k
      `;

      // Verify on unflushed MemorySegments AND flushed GroupSegments.
      await assertMatchesPg(core, schema, sq7);
      await assertMatchesPg(core, schema, pureDenseTies);
      await assertMatchesPg(core, schema, denseNullsLast);
      await assertMatchesPg(core, schema, denseAsc);

      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();

      await assertMatchesPg(core, schema, sq7);
      await assertMatchesPg(core, schema, pureDenseTies);
      await assertMatchesPg(core, schema, denseNullsLast);
      await assertMatchesPg(core, schema, denseAsc);
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  });

  it("GroupTable dictAndIds2, ByteKeys.#flat word compares, and NumberKeys direct-int32 + mid-batch fallback match PGlite", async () => {
    // 1. Direct unit check for NumberKeys direct-int32 fast path + mid-batch fallback (-0/+0, NaN, +/-Inf, fractions, >2^31).
    const budget = new TrackingBudget();
    const numTable = new GroupTable([F64], budget);
    const ids = new Int32Array(16);
    try {
      // Batch 0: pure dense int32 floats -> activates direct-int32 mode.
      numTable.assign([numbers(F64, [10, 11, 12, 10, 15, 11])], 6, null, ids);
      expect([...ids.subarray(0, 6)]).toEqual([0, 1, 2, 0, 3, 1]);
      // Batch 1: starts with dense ints, then hits -0 (must equal +0!), 1.5 (fraction -> mid-batch fallback!), NaN, +Inf, -Inf, 2^35.
      const mixed = [10, 0, -0, 1.5, NaN, NaN, Infinity, -Infinity, 34359738368, 12, 1.5];
      numTable.assign([numbers(F64, mixed)], mixed.length, null, ids);
      expect(ids[0]).toBe(0); // 10
      expect(ids[1]).toBe(ids[2]); // +0 === -0
      expect(ids[4]).toBe(ids[5]); // NaN === NaN in GROUP BY
      expect(ids[6]).not.toBe(ids[7]); // +Inf !== -Inf
      expect(ids[9]).toBe(2); // 12
      expect(ids[3]).toBe(ids[10]); // 1.5 === 1.5
      expect(numTable.groupCount).toBe(10); // 10,11,12,15,0,1.5,NaN,+Inf,-Inf,2^35
    } finally {
      numTable.close();
    }
    expect(budget.used).toBe(0);

    // 2. ByteKeys.#flat overlapping word-compare mutant killer: strings of lengths 3,4,5,7,8,9,11,12,13,15,16,17
    // differing in ONLY the first, middle, or last byte!
    const textBudget = new TrackingBudget();
    const textTable = new GroupTable([TEXT], textBudget);
    const tIds = new Int32Array(64);
    try {
      const strs = [
        "abc",
        "abd", // len 3 last byte
        "abcd",
        "abce", // len 4 last byte
        "abcde",
        "abXde", // len 5 middle byte
        "abcdefg",
        "abcdefh", // len 7 last byte
        "abcdefgh",
        "abcdXfgh", // len 8 middle byte
        "abcdefghi",
        "abcdefghj", // len 9 last byte
        "abcdefghijk",
        "abcdeXghijk", // len 11 middle byte
        "abcdefghijkl",
        "abcdefghijkm", // len 12 last byte
        "abcdefghijklm",
        "abcdefghXklm0".slice(0, 13), // len 13 middle byte
        "abcdefghijklmno",
        "abcdefghijklmnp", // len 15 last byte
        "abcdefghijklmnop",
        "abcdefghijkXmnop", // len 16 middle byte
        "abcdefghijklmnopq",
        "abcdefghijklmnopr", // len 17 last byte
      ];
      // Add >8 distinct keys so ByteKeys uses #flat hash table (not #flatSmall).
      const flatVec = makeFlatText(strs);
      textTable.assign([flatVec], strs.length, null, tIds);
      expect(textTable.groupCount).toBe(strs.length);
      // Re-probe all strings in reverse order to verify every exact lookup hits its original id.
      const revVec = makeFlatText([...strs].reverse());
      const revIds = new Int32Array(strs.length);
      textTable.assign([revVec], strs.length, null, revIds);
      expect(textTable.groupCount).toBe(strs.length);
      for (let i = 0; i < strs.length; i++) {
        expect(revIds[i]).toBe(strs.length - 1 - i);
      }
    } finally {
      textTable.close();
    }
    expect(textBudget.used).toBe(0);

    // 3. End-to-end PGlite verification of (dict, i32) & (i32, dict) dictAndIds2 across multiple
    // flushed GroupSegments with different dictionary orderings per group!
    const core = await new StorageCore(8192).open();
    const schema = "w6_dict_ids2";
    try {
      await pg.exec(
        `DROP SCHEMA IF EXISTS ${schema} CASCADE; CREATE SCHEMA ${schema}; SET search_path TO ${schema};`,
      );
      const ddl = `CREATE TABLE events (id INTEGER PRIMARY KEY, seg TEXT, grp INTEGER, amt DOUBLE PRECISION)`;
      await core.execute(ddl);
      await pg.exec(`${ddl};`);

      // Group 1: dictionary order starts with 'alpha', 'beta', 'gamma'.
      const g1: string[] = [];
      for (let i = 1; i <= 2500; i++) {
        const seg = i % 3 === 0 ? "alpha" : i % 3 === 1 ? "beta" : "gamma";
        g1.push(`(${String(i)}, '${seg}', ${String(i % 40)}, ${String((i % 17) * 1.5)})`);
      }
      await insertChunked(core, schema, "events", g1);
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();

      // Group 2: reversed dictionary order ('zeta', 'gamma', 'beta', 'alpha') so translation is NON-identity!
      const g2: string[] = [];
      for (let i = 2501; i <= 5000; i++) {
        const seg =
          i === 2501
            ? "zeta"
            : i % 4 === 0
              ? "gamma"
              : i % 4 === 1
                ? "beta"
                : i % 4 === 2
                  ? "alpha"
                  : "zeta";
        g2.push(`(${String(i)}, '${seg}', ${String(i % 40)}, ${String((i % 13) * 2.25)})`);
      }
      await insertChunked(core, schema, "events", g2);
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();

      // (dict, i32) order
      await assertMatchesPg(
        core,
        schema,
        `SELECT seg, grp, COUNT(*) AS c, SUM(amt) AS s FROM events GROUP BY seg, grp ORDER BY seg, grp`,
      );
      // (i32, dict) order
      await assertMatchesPg(
        core,
        schema,
        `SELECT grp, seg, COUNT(*) AS c, SUM(amt) AS s FROM events GROUP BY grp, seg ORDER BY grp, seg`,
      );
      // Selective (selection !== null) (dict, i32)
      await assertMatchesPg(
        core,
        schema,
        `SELECT seg, grp, COUNT(*) AS c, SUM(amt) AS s FROM events WHERE id % 5 = 0 GROUP BY seg, grp ORDER BY seg, grp`,
      );
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  });

  it("JoinTable countOnly unique-first bitset + duplicate promotion, float64 joins, and chained gather carryover match PGlite", async () => {
    // 1. Direct unit check: unique-first 1-bit countOnly bitset for rows >= 32, and promotion to Int32Array on duplicate!
    const budget = new TrackingBudget();
    const layout = new KeyLayout([I32], [false]);
    const scratch = new KeyScratch(layout, 2048, budget);
    try {
      // Unique build (64 keys spanning 0..1023 -> bitset = 128 B instead of 4096 B!).
      const uniqueStore = new ColumnStore([I32], budget);
      const uniqueKeys = Array.from({ length: 64 }, (_, i) => i * 16);
      uniqueStore.append([numbers(I32, uniqueKeys)], null, 0, uniqueKeys.length);
      const uTable = JoinTable.build(uniqueStore, [0], layout, 0, budget, scratch, {
        direct: true,
        countOnly: true,
      });
      if (uTable === null) throw new Error("unique countOnly table not built");
      expect(uTable.kind).toBe("direct");
      expect(uTable.unique).toBe(true);
      expect(uTable.multiplicity).toBe(true);
      // Bitset for range 1009 is 32 words = 128 B (<< 4036 B Int32Array!).
      expect(uTable.retainedBytes).toBe(128);
      const uHeads = new Int32Array(4);
      uTable.lookupVector(numbers(I32, [0, 15, 16, 1008]), null, 4, uHeads, true);
      expect([...uHeads]).toEqual([1, 0, 1, 1]);
      uTable.close();
      uniqueStore.close();

      // Duplicate build (64 unique keys + 2 duplicates at the end -> MUST promote to Int32Array counts!).
      const dupStore = new ColumnStore([I32], budget);
      const dupKeys = [...uniqueKeys, 16, 16, 1008];
      dupStore.append([numbers(I32, dupKeys)], null, 0, dupKeys.length);
      const dTable = JoinTable.build(dupStore, [0], layout, 0, budget, scratch, {
        direct: true,
        countOnly: true,
      });
      if (dTable === null) throw new Error("duplicate countOnly table not built");
      expect(dTable.kind).toBe("direct");
      expect(dTable.unique).toBe(false);
      expect(dTable.multiplicity).toBe(true);
      expect(dTable.retainedBytes).toBe(1009 * 4);
      const dHeads = new Int32Array(4);
      dTable.lookupVector(numbers(I32, [0, 15, 16, 1008]), null, 4, dHeads, true);
      expect([...dHeads]).toEqual([1, 0, 3, 2]);
      dTable.close();
      dupStore.close();
    } finally {
      budget.free(KeyScratch.bytes(layout, 2048));
    }
    expect(budget.used).toBe(0);

    // 2. End-to-end PGlite verification of S_q4 ((i32, f64) & (i32, dict, f64) chained gather with
    // > BATCH_ROWS carryover!), S_semi (unique & duplicate countOnly), and DOUBLE PRECISION joins!
    const core = await new StorageCore(8192).open();
    const schema = "w6_joins";
    try {
      await pg.exec(
        `DROP SCHEMA IF EXISTS ${schema} CASCADE; CREATE SCHEMA ${schema}; SET search_path TO ${schema};`,
      );
      await core.execute(`CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, segment TEXT)`);
      await core.execute(
        `CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER, status TEXT)`,
      );
      await core.execute(
        `CREATE TABLE payments (payment_id INTEGER PRIMARY KEY, order_id INTEGER, status TEXT, captured_amount DOUBLE PRECISION)`,
      );
      await core.execute(`CREATE TABLE returns (return_id INTEGER PRIMARY KEY, order_id INTEGER)`);
      await core.execute(`CREATE TABLE fkeys_l (k DOUBLE PRECISION, v INTEGER)`);
      await core.execute(`CREATE TABLE fkeys_r (k DOUBLE PRECISION, w DOUBLE PRECISION)`);
      await pg.exec(`
        CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, segment TEXT);
        CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER, status TEXT);
        CREATE TABLE payments (payment_id INTEGER PRIMARY KEY, order_id INTEGER, status TEXT, captured_amount DOUBLE PRECISION);
        CREATE TABLE returns (return_id INTEGER PRIMARY KEY, order_id INTEGER);
        CREATE TABLE fkeys_l (k DOUBLE PRECISION, v INTEGER);
        CREATE TABLE fkeys_r (k DOUBLE PRECISION, w DOUBLE PRECISION);
      `);

      // 200 customers, 3000 orders (> BATCH_ROWS = 2048 so chainGatherI32DictF64Single hits carryover!),
      // 3000 payments (with some duplicate order_ids to exercise chain walks!).
      const custs = Array.from(
        { length: 200 },
        (_, i) =>
          `(${String(i + 1)}, '${["enterprise", "smb", "consumer", "gov"][i % 4] ?? "gov"}')`,
      );
      const ords = Array.from(
        { length: 3000 },
        (_, i) =>
          `(${String(i + 1)}, ${String((i % 200) + 1)}, '${["paid", "pending", "cancelled"][i % 3] ?? "paid"}')`,
      );
      const pays = Array.from(
        { length: 3000 },
        (_, i) =>
          `(${String(i + 1)}, ${String((i % 2500) + 1)}, '${i % 5 === 0 ? "failed" : "captured"}', ${String(((i % 97) + 1) * 1.25)})`,
      );
      const rets = Array.from(
        { length: 120 },
        (_, i) => `(${String(i + 1)}, ${String((i + 1) * 20)})`,
      );
      await insertChunked(core, schema, "customers", custs);
      await insertChunked(core, schema, "orders", ords);
      await insertChunked(core, schema, "payments", pays);
      await insertChunked(core, schema, "returns", rets);

      // Float64 join edge cases: -0.0 vs +0.0, NaN, fractions, large safe integers, NULLs.
      const fl = [
        `(0.0, 1)`,
        `(-0.0, 2)`,
        `(1.5, 3)`,
        `(1.0000000000000002, 4)`,
        `(1.0, 5)`,
        `(NULL, 6)`,
        `(CAST('NaN'::numeric AS DOUBLE PRECISION), 7)`,
        `(9007199254740991.0, 8)`,
      ];
      const fr = [
        `(-0.0, 10.5)`,
        `(1.5, 20.5)`,
        `(1.0, 30.5)`,
        `(NULL, 40.5)`,
        `(CAST('NaN'::numeric AS DOUBLE PRECISION), 50.5)`,
        `(9007199254740991.0, 60.5)`,
      ];
      await core.execute(`INSERT INTO fkeys_l VALUES ${fl.join(",")}`);
      await core.execute(`INSERT INTO fkeys_r VALUES ${fr.join(",")}`);
      await pg.exec(
        `INSERT INTO fkeys_l VALUES ${fl.join(",")}; INSERT INTO fkeys_r VALUES ${fr.join(",")};`,
      );

      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();

      // S_q4 shape: exercises chainGatherI32DictF64Single across > 2048 pairs + dictAndIds2!
      await assertMatchesPg(
        core,
        schema,
        `SELECT c.customer_id, c.segment, SUM(p.captured_amount) AS rev
         FROM customers c
         JOIN orders o ON o.customer_id = c.customer_id
         JOIN payments p ON p.order_id = o.order_id
         WHERE p.status = 'captured'
         GROUP BY c.customer_id, c.segment
         ORDER BY rev DESC, c.customer_id
         LIMIT 25`,
      );
      // S_semi shape: exercises countOnly unique-first bitset!
      await assertMatchesPg(
        core,
        schema,
        `SELECT COUNT(*) AS cnt FROM orders o WHERE EXISTS (SELECT 1 FROM returns r WHERE r.order_id = o.order_id)`,
      );
      // Float64 inner join + semi join edge cases (-0/+0, NaN, near-integer fraction, MAX_SAFE_INTEGER)
      await assertMatchesPg(
        core,
        schema,
        `SELECT l.v, r.w FROM fkeys_l l JOIN fkeys_r r ON l.k = r.k ORDER BY l.v, r.w`,
      );
      await assertMatchesPg(
        core,
        schema,
        `SELECT l.v FROM fkeys_l l WHERE EXISTS (SELECT 1 FROM fkeys_r r WHERE r.k = l.k) ORDER BY l.v`,
      );
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  });

  it("decodeInt32 direct delta decoders (const/u8/u16/u32) with unaligned sub-ranges and sumDec64For*Page nullable/zero edges match PGlite", async () => {
    // 1. Test deltaInt32Const, deltaInt32_8, deltaInt32_16, deltaInt32_32 across > 3 * DELTA_BLOCK
    // rows including unaligned offsets (from % 128 !== 0) against PGlite!
    const core = await new StorageCore(8192).open();
    const schema = "w6_delta_dec";
    try {
      await pg.exec(
        `DROP SCHEMA IF EXISTS ${schema} CASCADE; CREATE SCHEMA ${schema}; SET search_path TO ${schema};`,
      );
      const ddl = `CREATE TABLE seqs (
        id INTEGER PRIMARY KEY,
        d_const INTEGER,
        d_u8 INTEGER,
        d_u16 INTEGER,
        d_u32 INTEGER
      )`;
      await core.execute(ddl);
      await pg.exec(`${ddl};`);

      const rows: string[] = [];
      let vConst = 1000;
      let v8 = -500;
      let v16 = 0;
      let v32 = -1_000_000_000;
      for (let i = 0; i < 600; i++) {
        vConst -= 3; // constant negative delta!
        v8 += (i % 7) + 1; // u8 delta
        v16 += i % 2 === 0 ? 1 : 400; // u16 delta (> 255)
        v32 += i % 5 === 0 ? 100_000 : 1; // u32 delta (> 65535)
        rows.push(
          `(${String(i + 1)}, ${String(vConst)}, ${String(v8)}, ${String(v16)}, ${String(v32)})`,
        );
      }
      await insertChunked(core, schema, "seqs", rows);
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();

      // Full scan + unaligned sub-ranges crossing DELTA_BLOCK = 128 boundaries!
      await assertMatchesPg(
        core,
        schema,
        `SELECT SUM(d_const) AS sc, SUM(d_u8) AS s8, SUM(d_u16) AS s16, SUM(d_u32) AS s32 FROM seqs`,
      );
      await assertMatchesPg(
        core,
        schema,
        `SELECT id, d_const, d_u8, d_u16, d_u32 FROM seqs WHERE id BETWEEN 125 AND 265 ORDER BY id`,
      );
      await assertMatchesPg(
        core,
        schema,
        `SELECT id, d_const, d_u8, d_u16, d_u32 FROM seqs ORDER BY id LIMIT 30 OFFSET 131`,
      );
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);

    // 2. Direct unit check for sumDec64For{8,16,32}Page: empty span must NOT return -0,
    // and 32-row validity words (all-0, all-1, partial head/tail, sparse bits) must match exact sum!
    const decType = { kind: "decimal" as const, precision: 12, scale: 2 };
    for (const [label, step, fn] of [
      ["for8", 1n, sumDec64For8Page],
      ["for16", 300n, sumDec64For16Page],
      ["for32", 100_000n, sumDec64For32Page],
    ] as const) {
      const n = 200;
      const vals: Array<{ coefficient: bigint; scale: number; special: number } | null> = [];
      for (let i = 0; i < n; i++) {
        // Word 0 (0..31): mixed; Word 1 (32..63): all valid; Word 2 (64..95): all NULL;
        // Word 3 (96..127): alternating; Word 4 (128..159): single valid bit at 159; Word 5..6: mixed.
        const isNull =
          (i < 32 && i % 5 === 0) ||
          (i >= 64 && i < 96) ||
          (i >= 96 && i < 128 && i % 2 === 0) ||
          (i >= 128 && i < 159) ||
          (i >= 160 && i % 3 === 1);
        const mag = i % 2 === 0 ? i : n - 1 - i;
        vals.push(
          isNull ? null : { coefficient: BigInt(mag) * step - 50n * step, scale: 2, special: 0 },
        );
      }
      const fixture = await writeGroup(
        [{ type: decType, values: vals, vector: { scale: 2, tier: "int64" } }],
        { gzip: false, pageBytes: 65536, rawPageBytes: 65536 },
      );
      const colChunk = fixture.group.columns[0];
      if (colChunk === undefined) throw new Error("missing chunk");
      const rBudget = new TrackingBudget();
      const reader = await ChunkReader.open(fixture.space, colChunk, { budget: rBudget });
      try {
        await reader.load([0]);
        const entry = reader.directory.pages[0];
        if (entry === undefined) throw new Error("missing page entry");
        expect(entry.encoding & PageEncoding.frameOfReference, `${label} encoding`).not.toBe(0);
        for (const [from, to] of [
          [0, n],
          [5, 195], // unaligned start and end across all validity word kinds!
          [64, 96], // all-NULL word -> count=0, sum=+0 (NOT -0!)
          [10, 10], // empty span -> count=0, sum=+0 (NOT -0!)
          [128, 160], // single valid bit at bit 31
        ] as const) {
          let expSum = 0n;
          let expCount = 0;
          for (let i = from; i < to; i++) {
            const v = vals[i];
            if (v !== null && v !== undefined) {
              expSum += v.coefficient;
              expCount++;
            }
          }
          const acc = { sum: 0, count: 0 };
          reader.consumePage(
            0,
            null,
            from,
            to,
            acc,
            (state, view, pEntry, _type, _dict, pRows, pFrom, pTo) => {
              const res = fn(view, pRows, pFrom, pTo, pEntry.firstRow);
              expect(
                Object.is(res.deltaSum, -0),
                `${label} [${String(from)},${String(to)}) returned -0`,
              ).toBe(false);
              state.count += res.count;
              state.sum += res.count * view.baseLow + res.deltaSum;
            },
          );
          expect(acc.count, `${label} count [${String(from)},${String(to)})`).toBe(expCount);
          expect(acc.sum, `${label} sum [${String(from)},${String(to)})`).toBe(Number(expSum));
        }
      } finally {
        reader.close();
      }
      expect(rBudget.used).toBe(0);
    }
  });

  it("GroupTopN.offerDirect specialized (count, i32) sift-down matches PGlite on ties and negative keys", async () => {
    const core = await new StorageCore(8192).open();
    const schema = "w6_group_topn";
    try {
      await pg.exec(
        `DROP SCHEMA IF EXISTS ${schema} CASCADE; CREATE SCHEMA ${schema}; SET search_path TO ${schema};`,
      );
      await core.execute(`CREATE TABLE hc (k INTEGER, v DOUBLE PRECISION)`);
      await pg.exec(`CREATE TABLE hc (k INTEGER, v DOUBLE PRECISION);`);

      // Build 500 distinct int32 keys (including negative keys and INT32_MIN) with many tied counts!
      const vals: string[] = [];
      for (let g = 0; g < 500; g++) {
        const key = g === 0 ? -2147483648 : g % 2 === 0 ? g * 1000 : -g * 1000;
        const reps = (g % 7) + 1; // 70+ groups tied at max count=7!
        for (let r = 0; r < reps; r++) vals.push(`(${String(key)}, ${String((g % 19) * 0.5)})`);
      }
      await insertChunked(core, schema, "hc", vals);
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();

      // Exact W50K/agg_highcard_int shape: COUNT(*) DESC, k ASC LIMIT 25 (with >70 ties at count=7!).
      await assertMatchesPg(
        core,
        schema,
        `SELECT k, COUNT(*) AS c, SUM(v) AS s FROM hc GROUP BY k ORDER BY c DESC, k ASC LIMIT 25`,
      );
      // Also DESC tie-breaker: COUNT(*) DESC, k DESC LIMIT 25.
      await assertMatchesPg(
        core,
        schema,
        `SELECT k, COUNT(*) AS c, SUM(v) AS s FROM hc GROUP BY k ORDER BY c DESC, k DESC LIMIT 25`,
      );
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  });

  it("property: DENSE_RANK() <= k over random decimal scales, NULLs, and ties matches exact reference", async () => {
    for (const seed of seedsFor("wave6-dense-rank-decimal", [47101, 47102])) {
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: 1, max: 4 }),
          fc.array(
            fc.record({
              part: fc.constantFrom("p0", "p1", "p2"),
              // Small pool of numeric values with varying decimal formatting to guarantee ties & mixed scales!
              val: fc.constantFrom(
                null,
                "0",
                "0.00",
                "-1.5",
                "-1.50",
                "2.25",
                "2.250",
                "10",
                "10.00",
              ),
              tie: fc.integer({ min: 1, max: 12 }),
            }),
            { minLength: 5, maxLength: 40 },
          ),
          async (k, rows) => {
            const core = await new StorageCore(8192).open();
            try {
              await core.execute(
                `CREATE TABLE t (id INTEGER PRIMARY KEY, part TEXT, val NUMERIC, tie INTEGER)`,
              );
              const tuples = rows.map(
                (r, idx) =>
                  `(${String(idx + 1)}, '${r.part}', ${r.val ?? "NULL"}, ${String(r.tie)})`,
              );
              await core.execute(`INSERT INTO t VALUES ${tuples.join(",")}`);
              const sql = `
                WITH ranked AS (
                  SELECT id, part, val, tie,
                         DENSE_RANK() OVER (PARTITION BY part ORDER BY val DESC NULLS LAST, tie ASC) AS rnk
                  FROM t
                )
                SELECT id, part, CAST(val AS DOUBLE PRECISION) AS v, tie, rnk
                FROM ranked WHERE rnk <= ${String(k)}
                ORDER BY part, rnk, id
              `;
              const got = (await queryMinnow(core, sql)).map(normalizeRow);

              // Exact PostgreSQL DENSE_RANK reference:
              const byPart = new Map<
                string,
                Array<{ id: number; part: string; v: number | null; tie: number }>
              >();
              rows.forEach((r, idx) => {
                const list = byPart.get(r.part) ?? [];
                list.push({
                  id: idx + 1,
                  part: r.part,
                  v: r.val === null ? null : Number(r.val),
                  tie: r.tie,
                });
                byPart.set(r.part, list);
              });
              const expected: Array<Record<string, unknown>> = [];
              for (const part of [...byPart.keys()].sort()) {
                const list = byPart.get(part) ?? [];
                list.sort((a, b) => {
                  if (a.v === null && b.v === null) return a.tie - b.tie || a.id - b.id;
                  if (a.v === null) return 1; // NULLS LAST
                  if (b.v === null) return -1;
                  if (a.v !== b.v) return b.v - a.v; // DESC
                  return a.tie - b.tie || a.id - b.id;
                });
                let rnk = 0;
                let prevV: number | null | undefined = undefined;
                let prevTie: number | undefined = undefined;
                for (const item of list) {
                  if (rnk === 0 || item.v !== prevV || item.tie !== prevTie) {
                    rnk++;
                    prevV = item.v;
                    prevTie = item.tie;
                  }
                  if (rnk <= k) {
                    expected.push(
                      normalizeRow({ id: item.id, part: item.part, v: item.v, tie: item.tie, rnk }),
                    );
                  }
                }
              }
              expected.sort(
                (a, b) =>
                  String(a.part).localeCompare(String(b.part)) ||
                  Number(a.rnk) - Number(b.rnk) ||
                  Number(a.id) - Number(b.id),
              );
              expect(got).toEqual(expected);
            } finally {
              await core.close();
            }
            expect(core.harness.governor.usedBytes).toBe(0);
          },
        ),
        { seed, numRuns: 15 },
      );
    }
  });
});
