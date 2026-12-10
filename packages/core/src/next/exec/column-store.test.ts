/**
 * The column store (exec/column-store.ts): exact values through every representation change,
 * appends that stop at a row boundary when refused, and charges that match what it holds.
 */
import { afterAll, describe, expect, it } from "vitest";
import { COLUMN_STORE_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { PhysicalType } from "../types.js";
import type { Vector } from "../vector/vector.js";
import {
  ANYNUM,
  BIG,
  BOOL,
  DBL,
  INT,
  NUM,
  TEXT,
  valueAt,
  vectorOf,
  type Value,
} from "./join-fixtures.js";
import {
  ColumnStore,
  TIER_INT128,
  TIER_INT64,
  TIER_SAFE,
  TIER_WIDE,
  nullConstant,
} from "./column-store.js";

const SEEDS = seedsFor("next-column-store", [0x570e, 99]);
// A NULL constant column (all NULL, or a join's unread column) is written as one bitmap range.
const storeReach = createReach("next-column-store", COLUMN_STORE_REACH);
afterAll(() => storeReach.assertReached());

class Ledger {
  held = 0;
  limit = Infinity;
  allocate = (bytes: number) => {
    if (this.held + bytes > this.limit) return false;
    this.held += bytes;
    return true;
  };
  free = (bytes: number) => {
    this.held -= bytes;
    if (this.held < 0) throw new Error("freed more than allocated");
  };
}

function storeValues(store: ColumnStore, column: number): Value[] {
  const out: Value[] = [];
  for (let k = 0; k < store.chunkCount; k++) {
    const chunk = store.chunk(column, k);
    for (let i = 0; i < chunk.length; i++) out.push(valueAt(chunk, i));
  }
  return out;
}

describe("column store", () => {
  for (const seed of SEEDS)
    it(`keeps values exact across forms and tiers (seed ${String(seed)})`, () => {
      storeReach.beginHistory();
      const random = mulberry32(seed);
      const types: PhysicalType[] = [INT, BIG, DBL, TEXT, BOOL, NUM, ANYNUM];
      const ledger = new Ledger();
      const store = new ColumnStore(types, ledger, { chunkRows: 64 });
      const expected: Value[][] = types.map(() => []);
      for (let b = 0; b < 30; b++) {
        const n = 1 + Math.floor(random() * 90);
        const wide = random() < 0.2;
        // A few batches carry 2^1024 coefficients: later narrow rows go into a wide column.
        const huge = b > 3 && random() < 0.15;
        const columns: Value[][] = [
          Array.from({ length: n }, () =>
            random() < 0.1 ? null : Math.floor(random() * 1000) - 500,
          ),
          Array.from({ length: n }, () =>
            random() < 0.1
              ? null
              : wide
                ? 2n ** 60n + BigInt(b)
                : BigInt(Math.floor(random() * 1e9)),
          ),
          Array.from({ length: n }, () => (random() < 0.1 ? null : random())),
          Array.from({ length: n }, () =>
            random() < 0.1 ? null : "s".repeat(Math.floor(random() * 80)),
          ),
          Array.from({ length: n }, () => (random() < 0.1 ? null : random() < 0.5)),
          Array.from({ length: n }, () => (random() < 0.1 ? null : Math.floor(random() * 1e6))),
          Array.from({ length: n }, () =>
            random() < 0.1
              ? null
              : huge
                ? 2n ** 1024n + BigInt(b)
                : BigInt(Math.floor(random() * 1e6)) * (b > 20 ? 10n ** 25n : 1n),
          ),
        ];
        const options = {
          int64: wide || random() < 0.5 ? ("int64" as const) : ("safe" as const),
          dictionary: random() < 0.4,
        };
        const vectors: Vector[] = types.map((type, c) => {
          if (random() >= 0.15) return vectorOf(type, columns[c] ?? [], options);
          columns[c] = Array.from({ length: n }, () => null);
          storeReach.reach("null constant");
          if (type.kind === "text") storeReach.reach("varlen null constant");
          return nullConstant(type, n);
        });
        // A selection over every other row.
        const ids = Uint16Array.from({ length: Math.ceil(n / 2) }, (_, i) => i * 2);
        const take = random() < 0.5;
        if (!take && n >= 64 && vectors.some((v) => v.form === "constant"))
          storeReach.reach("null constant spans a whole word");
        if (take && vectors.some((v) => v.form === "constant"))
          storeReach.reach("selected null constant");
        // appendNeed bounds a row's bytes: with exactly that much room the row is taken,
        // including a row that widens a column's tier (every chunk copied while live).
        let first = 0;
        if (!take) {
          const tiers = types.map((_, c) => store.tier(c));
          const chunks = store.chunkCount;
          const needed = store.appendNeed(vectors, 0);
          ledger.limit = ledger.held + needed;
          expect(store.append(vectors, null, 0, 1), `batch ${String(b)}: one row`).toBe(1);
          ledger.limit = Infinity;
          storeReach.reach("one row fits its need");
          if (chunks > 0 && types.some((_, c) => store.tier(c) > (tiers[c] ?? 0)))
            storeReach.reach("one row's need covers a tier widening");
          if (
            tiers[6] === TIER_WIDE &&
            !huge &&
            vectors[6]?.form === "flat" &&
            columns[6]?.[0] != null
          )
            storeReach.reach("one narrow row's need into a wide column");
          first = 1;
        }
        const appended = take
          ? store.append(vectors, ids, 0, ids.length)
          : store.append(vectors, null, first, n - first);
        expect(appended).toBe(take ? ids.length : n - first);
        types.forEach((_, c) => {
          const source = columns[c] ?? [];
          if (take) for (const row of ids) expected[c]?.push(source[row] ?? null);
          else expected[c]?.push(...source);
        });
      }
      types.forEach((type, c) => {
        const got = storeValues(store, c);
        const want = (expected[c] ?? []).map((v) =>
          typeof v === "number" && (type.kind === "int64" || type.kind === "decimal")
            ? BigInt(v)
            : v,
        );
        expect(got).toEqual(want);
      });
      expect(store.tier(1)).toBeGreaterThanOrEqual(TIER_SAFE);
      expect(ledger.held).toBe(store.retainedBytes);
      // Store-to-store gathers with null rows, into a single-chunk output.
      const out = new ColumnStore(types, ledger, { targetBytes: 1 << 20 });
      const pick = Int32Array.from({ length: 50 }, (_, i) =>
        i % 7 === 0 ? -1 : Math.floor(random() * store.rows),
      );
      expect(
        out.appendFrom(
          store,
          types.map((_, c) => c),
          pick,
          0,
          pick.length,
        ),
      ).toBe(pick.length);
      types.forEach((type, c) => {
        const all = expected[c] ?? [];
        const want = [...pick].map((id) => {
          const v = id < 0 ? null : (all[id] ?? null);
          return typeof v === "number" && (type.kind === "int64" || type.kind === "decimal")
            ? BigInt(v)
            : v;
        });
        expect(storeValues(out, c)).toEqual(want);
      });
      out.close();
      store.close();
      expect(ledger.held).toBe(0);
    });

  it("narrows int64 batches that are safe and upgrades the column when one is not", () => {
    const ledger = new Ledger();
    const store = new ColumnStore([BIG], ledger, { chunkRows: 16 });
    expect(store.append([vectorOf(BIG, [1n, 2n, 3n], { int64: "int64" })], null, 0, 3)).toBe(3);
    expect(store.tier(0)).toBe(TIER_SAFE);
    expect(
      store.append(
        [
          vectorOf(
            BIG,
            Array.from({ length: 20 }, (_, i) => BigInt(i)),
            { int64: "safe" },
          ),
        ],
        null,
        0,
        20,
      ),
    ).toBe(20);
    expect(
      store.append([vectorOf(BIG, [2n ** 62n, -(2n ** 63n)], { int64: "int64" })], null, 0, 2),
    ).toBe(2);
    expect(store.tier(0)).toBe(TIER_INT64);
    expect(storeValues(store, 0)).toEqual([
      1n,
      2n,
      3n,
      ...Array.from({ length: 20 }, (_, i) => BigInt(i)),
      2n ** 62n,
      -(2n ** 63n),
    ]);
    expect(ledger.held).toBe(store.retainedBytes);
    store.close();
  });

  it("raises decimal tiers without changing a value", () => {
    const ledger = new Ledger();
    const store = new ColumnStore([ANYNUM], ledger, { chunkRows: 16 });
    expect(
      store.append(
        [vectorOf(NUM, [150, -7, null])].map((v) => ({ ...v, type: ANYNUM })),
        null,
        0,
        3,
      ),
    ).toBe(3);
    expect(store.append([vectorOf(ANYNUM, [10n ** 30n, -(10n ** 20n)])], null, 0, 2)).toBe(2);
    expect(store.tier(0)).toBe(TIER_INT128);
    expect(storeValues(store, 0)).toEqual([150n, -7n, null, 10n ** 30n, -(10n ** 20n)]);
    store.close();
  });

  it("stops at a row boundary when refused and keeps charges exact", () => {
    const ledger = new Ledger();
    const store = new ColumnStore([INT, TEXT], ledger, { chunkRows: 32, varlenBytes: 64 });
    const rows = 200;
    const vectors = [
      vectorOf(
        INT,
        Array.from({ length: rows }, (_, i) => i),
      ),
      vectorOf(
        TEXT,
        Array.from({ length: rows }, (_, i) => "x".repeat(i % 50)),
      ),
    ];
    ledger.limit = 4000;
    const first = store.append(vectors, null, 0, rows);
    expect(first).toBeGreaterThan(0);
    expect(first).toBeLessThan(rows);
    expect(ledger.held).toBe(store.retainedBytes);
    expect(storeValues(store, 0)).toEqual(Array.from({ length: first }, (_, i) => i));
    ledger.limit = Infinity;
    expect(store.append(vectors, null, first, rows - first)).toBe(rows - first);
    expect(storeValues(store, 1)).toEqual(
      Array.from({ length: rows }, (_, i) => "x".repeat(i % 50)),
    );
    store.truncate(40);
    expect(storeValues(store, 0)).toEqual(Array.from({ length: 40 }, (_, i) => i));
    expect(ledger.held).toBe(store.retainedBytes);
    store.close();
    expect(ledger.held).toBe(0);
  });

  it("single-chunk mode stops at the byte target but admits one oversized row alone", () => {
    const ledger = new Ledger();
    const store = new ColumnStore([TEXT], ledger, { targetBytes: 100, varlenBytes: 64 });
    const vector = vectorOf(TEXT, ["a".repeat(60), "b".repeat(60), "c".repeat(500)]);
    expect(store.append([vector], null, 0, 3)).toBe(1);
    store.reset();
    expect(store.append([vector], null, 2, 1)).toBe(1);
    expect(storeValues(store, 0)).toEqual(["c".repeat(500)]);
    store.reset();
    expect(ledger.held).toBe(store.retainedBytes);
    store.close();
    expect(ledger.held).toBe(0);
  });

  it("null constants are null for every row", () => {
    const vector = nullConstant(TEXT, 5);
    expect([0, 1, 4].map((i) => valueAt(vector, i))).toEqual([null, null, null]);
  });

  it("charges a wide coefficient before it writes the row, through both append forms", () => {
    // Past 128 bits a coefficient is a BigInt the store keeps (and charges) per row. With no
    // room the row is refused whole, with its quoted need (an upper bound) it is taken, and the
    // charge equals what the store holds either way.
    const values = [5n, 2n ** 1024n, -(2n ** 700n), 7n];
    const wide: Vector = {
      form: "flat",
      type: ANYNUM,
      length: values.length,
      validity: null,
      data: {
        layout: "decimal",
        scale: null,
        scales: new Uint16Array(values.length),
        coefficients: { repr: "wide", values },
        specials: null,
      },
    };
    const ledger = new Ledger();
    const source = new ColumnStore([ANYNUM], ledger, { chunkRows: 2 });
    const target = new ColumnStore([ANYNUM], ledger, { chunkRows: 2 });
    for (let row = 0; row < values.length; row++) {
      const need = source.appendNeed([wide], row);
      ledger.limit = ledger.held;
      expect(source.append([wide], null, row, 1), `append row ${String(row)} short`).toBe(0);
      expect(ledger.held).toBe(source.retainedBytes + target.retainedBytes);
      expect(source.rows).toBe(row);
      ledger.limit = ledger.held + need;
      expect(source.append([wide], null, row, 1), `append row ${String(row)}`).toBe(1);
      ledger.limit = Infinity;
      expect(ledger.held).toBe(source.retainedBytes + target.retainedBytes);
    }
    expect(storeValues(source, 0)).toEqual(values);
    const ids = Int32Array.from(values, (_, i) => i);
    for (let row = 0; row < values.length; row++) {
      const need = target.appendFromNeed(source, [0], row);
      ledger.limit = ledger.held;
      expect(target.appendFrom(source, [0], ids, row, 1), `gather row ${String(row)} short`).toBe(
        0,
      );
      ledger.limit = ledger.held + need;
      expect(target.appendFrom(source, [0], ids, row, 1), `gather row ${String(row)}`).toBe(1);
      ledger.limit = Infinity;
      expect(ledger.held).toBe(source.retainedBytes + target.retainedBytes);
    }
    expect(storeValues(target, 0)).toEqual(values);
    target.close();
    source.close();
    expect(ledger.held).toBe(0);
  });

  it("gives back exactly a dropped wide coefficient's bytes on truncate and reset", () => {
    const huge = 2n ** 1024n;
    const one = (value: bigint): Vector => ({
      form: "flat",
      type: ANYNUM,
      length: 1,
      validity: null,
      data: {
        layout: "decimal",
        scale: null,
        scales: new Uint16Array(1),
        coefficients: { repr: "wide", values: [value] },
        specials: null,
      },
    });
    const coefficients = (store: ColumnStore) =>
      (store.chunk(0, 0).data as { coefficients: { values: bigint[] } }).coefficients.values;
    const ledger = new Ledger();
    // Truncation, including a partial last chunk: every cycle returns to the same charge.
    const chunked = new ColumnStore([ANYNUM], ledger, { chunkRows: 4 });
    expect(chunked.append([one(3n)], null, 0, 1)).toBe(1);
    expect(chunked.append([one(huge)], null, 0, 1)).toBe(1);
    chunked.truncate(1);
    const base = ledger.held;
    expect(coefficients(chunked)[1]).toBe(0n);
    for (let cycle = 0; cycle < 10; cycle++) {
      expect(chunked.append([one(huge)], null, 0, 1)).toBe(1);
      expect(ledger.held).toBeGreaterThan(base);
      chunked.truncate(1);
      expect(ledger.held, `cycle ${String(cycle)}`).toBe(base);
    }
    chunked.truncate(0);
    expect(ledger.held).toBe(chunked.retainedBytes);
    chunked.close();
    // A single-chunk reset clears the slots it frees, so the charge matches what is reachable.
    const single = new ColumnStore([ANYNUM], ledger, { targetBytes: 1 << 20 });
    expect(single.append([one(huge)], null, 0, 1)).toBe(1);
    single.reset(true);
    expect(coefficients(single)[0]).toBe(0n);
    expect(ledger.held).toBe(single.retainedBytes);
    single.close();
    expect(ledger.held).toBe(0);
  });

  it("quotes a skipped column's slots only, without reading a source column", () => {
    const ledger = new Ledger();
    const source = new ColumnStore([INT], ledger, { chunkRows: 4 });
    expect(source.append([vectorOf(INT, [1])], null, 0, 1)).toBe(1);
    const target = new ColumnStore([TEXT, INT], ledger, { chunkRows: 4 });
    const need = target.appendFromNeed(source, [-1, 0], 0);
    ledger.limit = ledger.held + need;
    expect(target.appendFrom(source, [-1, 0], [0], 0, 1)).toBe(1);
    ledger.limit = Infinity;
    expect(storeValues(target, 1)).toEqual([1]);
    target.close();
    source.close();
    expect(ledger.held).toBe(0);
  });
});

const gatherReach = createReach("next-column-gather", [
  "contiguous",
  "interior-permuted",
  "null-id",
  "cross-chunk",
]);
afterAll(() => gatherReach.assertReached());

// A near-contiguous permutation must not be mistaken for a contiguous span from endpoints.
for (const seed of seedsFor("next-column-gather", [0xc021, 0x154]))
  it(`contiguous and interior-permuted store gathers (seed ${String(seed)})`, () => {
    const random = mulberry32(seed);
    const ledger = new Ledger();
    const types = [INT, DBL, BIG];
    const n = 512;
    const floats = Array.from({ length: n }, (_, i) =>
      i % 11 === 0 ? NaN : i % 13 === 0 ? Infinity : i % 17 === 0 ? -0 : i / 4,
    );
    const ints = Array.from({ length: n }, (_, i) => i - 300);
    const bigs = Array.from({ length: n }, (_, i) => BigInt(i) * 23n);
    const columns = [ints, floats, bigs];
    const source = new ColumnStore(types, ledger, { chunkRows: 64 });
    expect(
      source.append(
        types.map((type, c) => vectorOf(type, columns[c] ?? [])),
        null,
        0,
        n,
      ),
    ).toBe(n);
    for (const mode of ["contiguous", "interior-permuted", "null-id"] as const) {
      const start = 1 + Math.floor(random() * 40);
      const ids = Int32Array.from({ length: 200 }, (_, i) => start + i);
      if (mode === "interior-permuted") {
        ids[73] = start + 74;
        ids[74] = start + 73;
      }
      if (mode === "null-id") ids[73] = -1;
      const out = new ColumnStore(types, ledger, { chunkRows: 64 });
      expect(out.appendFrom(source, [0, 1, 2], ids, 0, ids.length)).toBe(ids.length);
      types.forEach((_, c) =>
        expect(storeValues(out, c), mode).toEqual(
          [...ids].map((id) => (id < 0 ? null : columns[c]?.[id])),
        ),
      );
      out.close();
      gatherReach.beginHistory();
      gatherReach.reach(mode);
      if (start + ids.length > source.chunkRows) gatherReach.reach("cross-chunk");
    }
    source.close();
    expect(ledger.held).toBe(0);
  });
