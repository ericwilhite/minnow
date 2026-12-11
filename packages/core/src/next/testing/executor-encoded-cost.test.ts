/** Noneligible plans must perform no S1 capability or page-dispatch work. The
 * inherited getter witnesses both discovery and an absent option read per batch;
 * the aggregate getter also witnesses discovery on residual-only reductions;
 * no clock or host-load bound is involved. PostgreSQL owns result correctness.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, ENCODED_COST_REACH } from "../../testing/reach.js";
import { AggregateOperator } from "../exec/agg/aggregate.js";
import { ColumnTarget } from "../exec/column-target.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";

const CASES = [
  "plain",
  "selective",
  "grouped",
  "minmax",
  "expression",
  "distinct",
  "filter",
  "float avg",
  "numeric minmax",
  "limited",
  "residual",
  "partial residual",
] as const;
type Case = (typeof CASES)[number];
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterAll(async () => {
  await pg.close();
});
function sql(mode: Case, table: string, threshold: number): string {
  switch (mode) {
    case "plain":
      return `SELECT id,i,t FROM ${table} ORDER BY id`;
    case "selective":
      return `SELECT id,i,t FROM ${table} WHERE i < ${String(threshold)} ORDER BY id`;
    case "grouped":
      return `SELECT i,COUNT(*)::text n,SUM(id)::text s FROM ${table} GROUP BY i ORDER BY i NULLS LAST`;
    case "minmax":
      return `SELECT MIN(i) AS i,MAX(t) AS t FROM ${table}`;
    case "expression":
      return `SELECT COUNT(i+1)::text n FROM ${table}`;
    case "distinct":
      return `SELECT COUNT(DISTINCT i)::text n FROM ${table}`;
    case "filter":
      return `SELECT COUNT(*) FILTER (WHERE i < ${String(threshold)})::text n FROM ${table}`;
    case "float avg":
      return `SELECT AVG(f)::text a FROM ${table}`;
    case "numeric minmax":
      return `SELECT COUNT(*)::text c,MIN(n)::text m FROM ${table}`;
    case "limited":
      return `SELECT COUNT(*)::text n FROM (SELECT id FROM ${table} LIMIT 7) q`;
    case "residual":
      return `SELECT COUNT(*)::text n FROM ${table} WHERE id % 3 = 0`;
    case "partial residual":
      return `SELECT COUNT(i)::text n FROM ${table} WHERE i < ${String(threshold)} AND id % 3 = 0`;
  }
}
it.each(seedsFor("next-encoded-no-cost", [0xb4fd, 0xb4fe]))(
  "keeps noneligible native plans on the ordinary path (seed %i)",
  async (seed) => {
    const reach = createReach("encoded plan cost", ENCODED_COST_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...CASES),
        fc.integer({ min: 64, max: 257 }),
        fc.integer(),
        fc.boolean(),
        fc.boolean(),
        async (mode, count, salt, nullable, withTail) => {
          reach.beginHistory();
          const core = await new StorageCore(4096).open(),
            rows = Array.from({ length: count + (withTail ? 17 : 0) }, (_, id) => {
              const value = (Math.imul(id ^ salt, 0x9e37_79b1) >>> 0) % 23;
              return {
                id,
                i: nullable && id % 7 === 0 ? null : value,
                t: nullable && id % 11 === 0 ? null : `k-${String(value)}`,
                n: `${String(id - count)}.25`,
                f: nullable && id % 5 === 0 ? null : (value - 11) * 0.5,
              };
            }),
            threshold = 1 + ((salt >>> 0) % 22),
            source = rows
              .map(
                (row) =>
                  `(${String(row.id)},${row.i === null ? "NULL::int4" : String(row.i)},${row.t === null ? "NULL::text" : `'${row.t}'`},${row.n}::numeric(12,2),${row.f === null ? "NULL::float8" : `${String(row.f)}::float8`})`,
              )
              .join(","),
            query = sql(mode, "cost_input", threshold);
          let installed = false,
            probes = 0;
          const previous = Object.getOwnPropertyDescriptor(Object.prototype, "pageConsumer");
          const consume = vi.spyOn(AggregateOperator.prototype, "consumePages"),
            capability = vi.spyOn(AggregateOperator.prototype, "pageConsumer", "get");
          try {
            await core.execute(
              "CREATE TABLE cost_input (id INTEGER PRIMARY KEY,i INTEGER,t TEXT,n NUMERIC(12,2),f DOUBLE PRECISION)",
            );
            await core.writeBatch("insertBatch", "cost_input", rows.slice(0, count));
            await core.harness.path.recycleLog();
            await core.harness.path.quiesce();
            if (withTail) await core.writeBatch("insertBatch", "cost_input", rows.slice(count));
            const expected = await pg.query(
              `WITH cost_input(id,i,t,n,f) AS (VALUES ${source}) ${query}`,
            );
            Object.defineProperty(Object.prototype, "pageConsumer", {
              configurable: true,
              get() {
                probes++;
                return undefined;
              },
            });
            installed = true;
            capability.mockClear();
            const actual = await core.execute(query);
            expect(probes, "noneligible capability/absent-option reads").toBe(0);
            expect(capability, "noneligible aggregate capability discovery").not.toHaveBeenCalled();
            expect(consume).not.toHaveBeenCalled();
            if (!("batches" in actual)) throw new Error("Expected SELECT rows");
            expect(oracleRows(actual)).toEqual(expected.rows);
            reach.reach(mode);
            reach.reach("no capability probes");
            reach.reach("no aggregate capability discovery");
            reach.reach("no encoded transitions");
            if (nullable) reach.reach("nullable source");
            if (withTail) reach.reach("ordinary memory tail");
            // Every history also proves that the planner still selects the encoded
            // variant for a supported reduction over the same real stored groups.
            const positive = await core.execute("SELECT COUNT(*)::text n FROM cost_input");
            if (!("batches" in positive)) throw new Error("Expected COUNT rows");
            expect(oracleRows(positive)).toEqual([{ n: String(rows.length) }]);
            expect(consume).toHaveBeenCalled();
            reach.reach("eligible reduction remains encoded");
          } finally {
            if (installed) {
              if (previous) Object.defineProperty(Object.prototype, "pageConsumer", previous);
              else Reflect.deleteProperty(Object.prototype, "pageConsumer");
            }
            consume.mockRestore();
            capability.mockRestore();
            await core.close();
          }
          expect(core.harness.governor.usedBytes).toBe(0);
          expect(core.spill.bytesInUse).toBe(0);
          reach.reach("complete cleanup");
        },
      ),
      {
        seed,
        numRuns: 42,
        examples: CASES.map((mode, index): [Case, number, number, boolean, boolean] => [
          mode,
          257,
          index,
          true,
          index % 2 === 0,
        ]),
      },
    );
    reach.assertReached();
  },
  180_000,
);

it("routes scalar SUM/AVG(numeric) through encoded dec64 page sums and falls back cleanly on specials, mixed scales, and dec128/wide values", async () => {
  const core = await new StorageCore(4096).open();
  const consume = vi.spyOn(AggregateOperator.prototype, "consumePages");
  const decode = vi.spyOn(ColumnTarget.prototype, "decode");
  try {
    // 1. Supported FOR / constant / delta dec64 pages: zero ColumnTarget.decode calls.
    await core.execute(
      "CREATE TABLE dec_fast (id INTEGER PRIMARY KEY, n_for NUMERIC(12,2), n_const NUMERIC(12,2), n_delta NUMERIC(12,2))",
    );
    const fastRows = Array.from({ length: 300 }, (_, id) => ({
      id,
      n_for:
        id % 19 === 0 ? null : `${String((id * 7) % 1000)}.${String(id % 100).padStart(2, "0")}`,
      n_const: "42.50",
      n_delta: `${String(1000 + id * 3)}.10`,
    }));
    await core.writeBatch("insertBatch", "dec_fast", fastRows);
    await core.harness.path.recycleLog();
    await core.harness.path.quiesce();
    const fastValues = fastRows
      .map(
        (r) =>
          `(${String(r.id)},${r.n_for === null ? "NULL::numeric(12,2)" : `${r.n_for}::numeric(12,2)`},${r.n_const}::numeric(12,2),${r.n_delta}::numeric(12,2))`,
      )
      .join(",");
    const fastQuery =
      "SELECT COUNT(*)::text c, SUM(n_for)::text sf, AVG(n_for)::text af, SUM(n_const)::text sc, AVG(n_const)::text ac, SUM(n_delta)::text sd, AVG(n_delta)::text ad FROM dec_fast";
    consume.mockClear();
    decode.mockClear();
    const fastActual = await core.execute(fastQuery);
    expect(consume).toHaveBeenCalled();
    expect(decode).not.toHaveBeenCalled();
    const fastExpected = await pg.query(
      `WITH dec_fast(id,n_for,n_const,n_delta) AS (VALUES ${fastValues}) ${fastQuery}`,
    );
    if (!("batches" in fastActual)) throw new Error("Expected SELECT rows");
    expect(oracleRows(fastActual)).toEqual(fastExpected.rows);

    // 1b. Same table with an unrecycled log tail appended on top of the encoded segment.
    const tailRows = Array.from({ length: 40 }, (_, k) => {
      const id = 300 + k;
      return {
        id,
        n_for: k % 5 === 0 ? null : `${String(id * 3)}.${String(k % 100).padStart(2, "0")}`,
        n_const: "42.50",
        n_delta: `${String(1000 + id * 3)}.10`,
      };
    });
    await core.writeBatch("insertBatch", "dec_fast", tailRows);
    const allFastValues = [...fastRows, ...tailRows]
      .map(
        (r) =>
          `(${String(r.id)},${r.n_for === null ? "NULL::numeric(12,2)" : `${r.n_for}::numeric(12,2)`},${r.n_const}::numeric(12,2),${r.n_delta}::numeric(12,2))`,
      )
      .join(",");
    consume.mockClear();
    const tailActual = await core.execute(fastQuery);
    expect(consume).toHaveBeenCalled();
    const tailExpected = await pg.query(
      `WITH dec_fast(id,n_for,n_const,n_delta) AS (VALUES ${allFastValues}) ${fastQuery}`,
    );
    if (!("batches" in tailActual)) throw new Error("Expected SELECT rows");
    expect(oracleRows(tailActual)).toEqual(tailExpected.rows);

    // 2. Fallback cases: specials (NaN / Inf / -Inf), mixed scales, and dec128/wide values.
    await core.execute(
      "CREATE TABLE dec_fallback (id INTEGER PRIMARY KEY, n_special NUMERIC, n_mixed NUMERIC, n_wide NUMERIC(30,2))",
    );
    const fallbackRows = [
      { id: 1, n_special: "10.25", n_mixed: "1.2", n_wide: "12345678901234567890123.45" },
      { id: 2, n_special: "NaN", n_mixed: "3.456", n_wide: "98765432109876543210987.55" },
      { id: 3, n_special: "Infinity", n_mixed: "7", n_wide: "-11111111111111111111111.00" },
      { id: 4, n_special: "-Infinity", n_mixed: "0.0005", n_wide: "50000000000000000000000.25" },
      { id: 5, n_special: null, n_mixed: null, n_wide: null },
    ];
    await core.writeBatch("insertBatch", "dec_fallback", fallbackRows);
    await core.harness.path.recycleLog();
    await core.harness.path.quiesce();
    const fallbackValues = fallbackRows
      .map(
        (r) =>
          `(${String(r.id)},${r.n_special === null ? "NULL::numeric" : `'${r.n_special}'::numeric`},${r.n_mixed === null ? "NULL::numeric" : `${r.n_mixed}::numeric`},${r.n_wide === null ? "NULL::numeric(30,2)" : `${r.n_wide}::numeric(30,2)`})`,
      )
      .join(",");
    for (const q of [
      "SELECT SUM(n_special)::text s, AVG(n_special)::text a FROM dec_fallback",
      "SELECT SUM(n_special)::text s, AVG(n_special)::text a FROM dec_fallback WHERE id IN (1, 3)",
      "SELECT SUM(n_mixed)::text s, AVG(n_mixed)::text a FROM dec_fallback",
      "SELECT SUM(n_wide)::text s, AVG(n_wide)::text a FROM dec_fallback",
    ]) {
      const actual = await core.execute(q);
      const expected = await pg.query(
        `WITH dec_fallback(id,n_special,n_mixed,n_wide) AS (VALUES ${fallbackValues}) ${q}`,
      );
      if (!("batches" in actual)) throw new Error("Expected SELECT rows");
      expect(oracleRows(actual), q).toEqual(expected.rows);
    }
  } finally {
    consume.mockRestore();
    decode.mockRestore();
    await core.close();
  }
  expect(core.harness.governor.usedBytes).toBe(0);
  expect(core.spill.bytesInUse).toBe(0);
}, 120_000);
