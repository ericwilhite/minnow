/** PG output functions govern ::text and text || anynonarray, not JS coercion. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, TEXT_OUTPUT_REACH } from "../../testing/reach.js";
import { isBoundedDecimalText, jsonExpression } from "../ir/json-expression.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";
import { outputCase, outputVector, type OutputShape } from "./text-output-cases.test.fixture.js";
const base: OutputShape = {
  family: 0,
  n: 7,
  scale: 3,
  sign: true,
  nil: false,
  scope: 0,
  bits: 0x8000000000000000n,
};
for (const seed of seedsFor("text-output", [47065, 47066]))
  it(`matches output functions through native storage seed${String(seed)}`, async () => {
    const core = await new StorageCore().open(),
      pg = new PGlite(),
      reach = createReach<string>("text output", TEXT_OUTPUT_REACH),
      created = new Set<number>();
    let history = 0;
    try {
      await pg.waitReady;
      await pg.exec("SET TIME ZONE 'UTC'");
      await fc.assert(
        fc.asyncProperty(
          fc.record({
            family: fc.integer({ min: 0, max: 15 }),
            n: fc.integer({ min: -1024, max: 1024 }),
            scale: fc.integer({ min: 0, max: 12 }),
            sign: fc.boolean(),
            nil: fc.boolean(),
            scope: fc.integer({ min: 0, max: 2 }),
            bits: fc.bigInt({ min: 0n, max: 0xffffffffffffffffn }),
          }),
          async (s) => {
            reach.beginHistory();
            const c = outputCase(s),
              name = `out_${String(s.family)}`,
              id = history++;
            // A failure to materialize an oracle input is a harness bug, never cast-error reach.
            try {
              await pg.query(`SELECT $1::${c.sqlType}`, [c.input]);
            } catch (e) {
              throw new Error("Harness bug: output-function input refused", { cause: e });
            }
            if (!created.has(s.family)) {
              await core.execute(`CREATE TABLE ${name}(i double precision,v ${c.sqlType})`);
              await pg.exec(`CREATE TABLE ${name}(i double precision,v ${c.sqlType})`);
              created.add(s.family);
            }
            const table = core.harness.path.catalog.tableByName(name);
            if (!table) throw new Error("Missing table");
            // A NUMERIC past 2^127 - 1 without its point is not stored (docs: sql/ddl, "Column
            // types"), so its text comes from a constant.
            const input = c.input ?? "",
              past = s.family === 3 && input.replace(/\D/gu, "").length > 39;
            const stored = core.insertVectors(table, {
              length: 1,
              selection: null,
              columns: [outputVector({ kind: "float64" }, id), outputVector(c.type, c.value)],
            });
            if (past) {
              await expect(stored).rejects.toMatchObject({ sqlState: "0A000" });
              reach.reach("numeric past the stored limit");
            } else await stored;
            await pg.query(`INSERT INTO ${name} VALUES($1,$2::${c.sqlType})`, [id, c.input]);
            const from = past ? `(SELECT '${input}'::numeric v)c` : `${name} WHERE i=${String(id)}`,
              source = s.scope === 0 ? from : `(SELECT v FROM ${from})q`,
              value = s.family === 15 ? "v::text" : "v",
              select = `SELECT v::text t,'x'::text||${value} lhs,${value}||'y'::text rhs FROM ${source}`,
              sql =
                s.scope === 2
                  ? `WITH z AS(SELECT v FROM ${from}) SELECT v::text t,'x'::text||${value} lhs,${value}||'y'::text rhs FROM z`
                  : select;
            const expected = (await pg.query(sql)).rows,
              actual = await core.execute(sql);
            if (!("batches" in actual)) throw new Error("Rows required");
            expect(oracleRows(actual)).toEqual(expected);
            reach.reach(
              [
                "int2",
                "int4",
                "int8",
                "numeric",
                "float4",
                "float8",
                "boolean",
                "date",
                "time",
                "timestamp",
                "timestamptz",
                "interval",
                "uuid",
                "json",
                "jsonb",
                "array",
              ][s.family] ?? "array",
            );
            if (s.nil) reach.reach("NULL");
            if (s.family === 3 && s.scale > 0 && !s.nil) reach.reach("numeric scale");
            if (s.family === 8 && s.scale === 0 && !s.nil) reach.reach("24:00");
            if (
              (s.family === 7 || s.family === 9 || s.family === 10 || s.family === 11) &&
              s.scale < 2 &&
              !s.nil
            )
              reach.reach("infinity");
            reach.reach(["direct", "derived", "CTE"][s.scope] ?? "direct");
            reach.reach("PG exact");
            expect(core.spill.bytesInUse).toBe(0);
            reach.reach("zero");
          },
        ),
        {
          seed,
          numRuns: 96,
          examples: [
            ...Array.from({ length: 16 }, (_, family) => [{ ...base, family }] as [OutputShape]),
            [{ ...base, family: 3, scale: 12 }],
            [{ ...base, family: 8, scale: 0 }],
            [{ ...base, family: 7, scale: 0 }],
            [{ ...base, family: 9, scale: 1 }],
            [{ ...base, family: 11, scale: 0 }],
            [{ ...base, nil: true, scope: 1 }],
            [{ ...base, scope: 2 }],
          ],
          endOnFailure: true,
        },
      );
      reach.assertReached();
      // Pin the ordinary SQL text-concatenation path independently of storage fixtures.
      const pinned = await core.execute("SELECT 'x'||1 a,TRUE::text b");
      if (!("batches" in pinned)) throw new Error("Rows required");
      expect(oracleRows(pinned)).toEqual((await pg.query("SELECT 'x'||1 a,TRUE::text b")).rows);
    } finally {
      await core.close();
      await pg.close();
    }
  }, 120000);

it("runs bounded NUMERIC(p,s)::text synchronously and matches PostgreSQL", async () => {
  expect(isBoundedDecimalText({ kind: "decimal", precision: 12, scale: 2 })).toBe(true);
  expect(isBoundedDecimalText({ kind: "decimal", precision: 38, scale: 20 })).toBe(true);
  expect(isBoundedDecimalText({ kind: "decimal", precision: 38, scale: 38 })).toBe(true);
  expect(isBoundedDecimalText({ kind: "decimal", precision: 39, scale: 2 })).toBe(false);
  expect(isBoundedDecimalText({ kind: "decimal", precision: 4, scale: -2 })).toBe(false);
  expect(isBoundedDecimalText({ kind: "decimal", precision: null, scale: null })).toBe(false);

  const core = await new StorageCore().open();
  const pg = new PGlite();
  try {
    await pg.waitReady;
    const both = async (sql: string) => {
      await pg.exec(sql);
      await core.execute(sql);
    };
    await both(
      "CREATE TABLE bdec (id INT PRIMARY KEY, n12 NUMERIC(12,2), n38 NUMERIC(38,20), nfrac NUMERIC(38,38), nint NUMERIC(5,0), nneg NUMERIC(4,-2), nunb NUMERIC)",
    );
    await both(
      `INSERT INTO bdec VALUES
        (1, 0.00, 0.00000000000000000000, 0.00000000000000000000000000000000000000, 0, 0, 0),
        (2, -0.05, -0.00000000000000000005, -0.00000000000000000000000000000000000009, -42, -1200, -0.05),
        (3, 9999999999.99, 123456789012345678.12345678901234567890, 0.99999999999999999999999999999999999999, 99999, 9900, 12345678901234567890.12345),
        (4, 'NaN'::numeric, 'NaN'::numeric, 'NaN'::numeric, 'NaN'::numeric, 'NaN'::numeric, '-Infinity'::numeric),
        (5, NULL, NULL, NULL, NULL, NULL, NULL)`,
    );
    // Bounded NUMERIC(p, s)::text must stay out of jsonExpression; unbounded/negative-scale stay in.
    for (const [sql, expectJson] of [
      ["SELECT n12::text, n38::text, nfrac::text, nint::text FROM bdec", false],
      [
        "SELECT sum((n12::text)::numeric) FROM bdec WHERE n12 IS NOT NULL AND n12 <> 'NaN'::numeric",
        false,
      ],
      ["SELECT nneg::text FROM bdec", true],
      ["SELECT nunb::text FROM bdec", true],
    ] as const) {
      const lowered = core.lowerer.lower(sql, core.context());
      if (lowered.kind !== "query") throw new Error("Expected query");
      const hasJson = (rel: typeof lowered.plan.root): boolean => {
        if (rel.op === "project" && rel.exprs.some(jsonExpression)) return true;
        if (rel.op === "filter" && jsonExpression(rel.predicate)) return true;
        if ("input" in rel) return hasJson(rel.input);
        if ("left" in rel) return hasJson(rel.left) || hasJson(rel.right);
        return false;
      };
      expect(hasJson(lowered.plan.root), sql).toBe(expectJson);
    }
    const queries = [
      "SELECT id, n12::text a, n38::text b, nfrac::text c, nint::text d, nneg::text e, nunb::text f FROM bdec ORDER BY id",
      "SELECT id, (n12::text)::numeric::text a, (n38::text)::numeric::text b, n12::text || ' USD' c FROM bdec ORDER BY id",
      "SELECT sum((n12::text)::numeric)::text s FROM bdec WHERE id <= 3",
    ];
    for (const sql of queries) {
      const res = await core.execute(sql);
      if (!("batches" in res)) throw new Error("Expected rows");
      expect(oracleRows(res), sql).toEqual((await pg.query(sql)).rows);
    }
    // Empty table.
    await both("DELETE FROM bdec");
    const empty = await core.execute("SELECT n12::text a, n38::text b FROM bdec");
    if (!("batches" in empty)) throw new Error("Expected rows");
    expect(oracleRows(empty)).toEqual([]);
  } finally {
    await core.close();
    await pg.close();
  }
}, 60_000);

/** Formats an arbitrary decimal value within precision p and scale s for SQL literals. */
function boundedDecimalLiteral(p: number, s: number, neg: boolean, digits: string): string {
  const trimmed = digits.slice(0, p).padStart(1, "0");
  const sign = neg ? "-" : "";
  if (s === 0) return `${sign}${trimmed}`;
  if (trimmed.length <= s) return `${sign}0.${"0".repeat(s - trimmed.length)}${trimmed}`;
  const split = trimmed.length - s;
  return `${sign}${trimmed.slice(0, split)}.${trimmed.slice(split)}`;
}

for (const seed of seedsFor("bounded-decimal-concat", [47075, 47076]))
  it(`concatenates bounded NUMERIC(p,s) across expressions and rules vs PGlite (seed ${String(seed)})`, async () => {
    const core = await new StorageCore().open();
    const pg = new PGlite();
    try {
      await pg.waitReady;
      const both = async (sql: string) => {
        await pg.exec(sql);
        await core.execute(sql);
      };
      const same = async (sql: string) => {
        const expected = (await pg.query(sql)).rows;
        const actual = await core.execute(sql);
        if (!("batches" in actual)) throw new Error("Rows required");
        expect(oracleRows(actual), sql).toEqual(expected);
      };

      // Pinned repros: >2^53 safe integer range, scale > 15, CHECK, GENERATED STORED, UPDATE.
      await both(
        "CREATE TABLE q1 (id INT PRIMARY KEY, d NUMERIC(18,2), h NUMERIC(20,16), s TEXT, g TEXT GENERATED ALWAYS AS (d || 'x') STORED, CHECK (d IS NULL OR (d || 'x') <> ''))",
      );
      await both(
        `INSERT INTO q1 (id, d, h, s) VALUES
          (1, 1.50, 0.0000000000000001, 'a'),
          (2, 9999999999999999.99, 9999.9999999999999999, 'b'),
          (3, -90071992547409.93, -9007.1992547409920001, 'c'),
          (4, 90071992547409.92, 0.0000000000000000, 'd'),
          (5, NULL, NULL, 'e')`,
      );
      await same(
        "SELECT id, d || 'x' a, d::text || 'x' b, h || 'x' c, h::text || 'x' d2, g FROM q1 ORDER BY id",
      );
      await same(
        "SELECT id, d || 'x' a FROM q1 WHERE d || 'x' LIKE '%x' ORDER BY d || 'x' DESC, id",
      );
      await same("SELECT d || 'x' k, count(*) n FROM q1 GROUP BY d || 'x' ORDER BY k NULLS LAST");
      await both(
        "UPDATE q1 SET s = COALESCE(h || '!', 'none') WHERE (d || 'x') IS NOT NULL OR id = 5",
      );
      await same("SELECT id, s, g FROM q1 ORDER BY id");

      // Generated precision/scale up to 38 around 2^53, negatives, zeros, and nulls.
      let seq = 0;
      await fc.assert(
        fc.asyncProperty(
          fc
            .integer({ min: 1, max: 38 })
            .chain((p) => fc.tuple(fc.constant(p), fc.integer({ min: 0, max: p }))),
          fc.array(
            fc.oneof(
              { weight: 1, arbitrary: fc.constant(null) },
              {
                weight: 4,
                arbitrary: fc.tuple(
                  fc.boolean(),
                  fc.oneof(
                    fc.constant("0"),
                    fc.constant("9007199254740991"),
                    fc.constant("9007199254740992"),
                    fc.constant("9007199254740993"),
                    fc.stringMatching(/^[0-9]{1,38}$/u),
                  ),
                ),
              },
            ),
            { minLength: 1, maxLength: 10 },
          ),
          async ([p, s], values) => {
            const tbl = `q1g_${String(seq++)}`;
            await both(
              `CREATE TABLE ${tbl} (id INT PRIMARY KEY, d NUMERIC(${String(p)},${String(s)}), s TEXT, g TEXT GENERATED ALWAYS AS (d || '|') STORED, CHECK (d IS NULL OR length(d || '|') >= 2))`,
            );
            const rows = values.map((v, i) => {
              const lit = v === null ? "NULL" : boundedDecimalLiteral(p, s, v[0], v[1]);
              return `(${String(i)}, ${lit}, 'r${String(i)}')`;
            });
            await both(`INSERT INTO ${tbl} (id, d, s) VALUES ${rows.join(",")}`);
            await same(
              `SELECT id, d || 'x' a, d::text || 'x' b, 'p:' || d || ':s' c, g FROM ${tbl} ORDER BY d || 'x' NULLS LAST, id`,
            );
            await same(
              `SELECT d || 'x' k, count(*) n FROM ${tbl} WHERE d IS NULL OR (d || 'x') <> '' GROUP BY d || 'x' ORDER BY k NULLS LAST`,
            );
            await both(`UPDATE ${tbl} SET s = COALESCE(d || '!', 'null')`);
            await same(`SELECT id, s, g FROM ${tbl} ORDER BY id`);
          },
        ),
        {
          seed,
          numRuns: 24,
          examples: [
            [
              [18, 2],
              [[false, "150"], [false, "999999999999999999"], [true, "9007199254740993"], null],
            ],
            [
              [20, 16],
              [
                [false, "1"],
                [true, "99999999999999999999"],
              ],
            ],
            [
              [38, 38],
              [
                [false, "99999999999999999999999999999999999999"],
                [true, "1"],
                [false, "0"],
              ],
            ],
            [
              [38, 0],
              [
                [false, "99999999999999999999999999999999999999"],
                [true, "9007199254740992"],
              ],
            ],
          ],
          endOnFailure: true,
        },
      );
    } finally {
      await core.close();
      await pg.close();
    }
  }, 120_000);
