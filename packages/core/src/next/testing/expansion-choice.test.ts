/**
 * Expressions whose output can be larger than their input run as ordinary batches when this
 * execution's values are small and in the spooled plan otherwise (exec/expansion.ts). PostgreSQL
 * is the authority for every result; the plan is only a matter of speed and memory.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { createReach, EXPANSION_CHOICE_REACH, SINGLE_ROW_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { JsonPhaseOperator } from "../exec/json-phase.js";
import { JsonNode } from "../exec/kernels/json.js";
import { isValidSlot } from "../exec/kernels/vectors.js";
import { Slice } from "../exec/slices.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillFile } from "../spill/memory-spill.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { oracleRows } from "./differential-adapter.js";
import { spooledCore, StorageCore } from "./storage-core.js";

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(async () => {
  await pg.close();
});

const DDL =
  "CREATE TABLE docs(id INTEGER PRIMARY KEY, a TEXT, b TEXT, v TEXT, n NUMERIC, j JSONB, k INTEGER)";
const INSERT = "INSERT INTO docs VALUES($1,$2,$3,$4,$5::numeric,$6::jsonb,$7)";

/** A core whose statements run under their own governor of `mib` MiB. */
async function openCore(mib: number): Promise<{ core: StorageCore; governor: Governor }> {
  const core = await new StorageCore().open(),
    governor = new Governor(mib << 20),
    prepare = core.executor.prepare.bind(core.executor);
  core.executor.prepare = (plan) => {
    const prepared = prepare(plan);
    return { ...prepared, execute: (request) => prepared.execute({ ...request, governor }) };
  };
  return { core, governor };
}

type Kind =
  | "concat"
  | "JSON text"
  | "JSON constructor"
  | "numeric text"
  | "array text"
  | "computed document"
  | "function of an expansion"
  | "parameter operand";
interface Expression {
  readonly sql: string;
  readonly kinds: ReadonlySet<Kind>;
}

const text = (sql: string, ...kinds: Kind[]): Expression => ({ sql, kinds: new Set(kinds) });
const leaf = fc.constantFrom<Expression>(
  text("a"),
  text("b"),
  text("v"),
  text("id::text"),
  text("'~é'"),
  text("n::text", "numeric text"),
  text("ARRAY[id,k,NULL]::text", "array text"),
  text("j::text", "JSON text"),
  text("(j->>'k')", "JSON text"),
  text("(j->'k')::text", "JSON text"),
  text("(j->>'none')", "JSON text"),
  text("json_build_object('id',id,'v',v)::text", "JSON constructor"),
  text("jsonb_build_array(k,b)::text", "JSON constructor"),
  // PostgreSQL parses a document made from other values; only the batch plan can.
  text(`(('{"k":' || k || ',"a":"' || v || '"}')::jsonb)::text`, "computed document"),
  text(`(('["' || b || '", 1.50]')::json->>1)`, "computed document"),
  text("$1::text", "parameter operand"),
);
/** TEXT expressions; `||` nests to at most four operands so no value passes a megabyte. */
const expression: fc.Arbitrary<Expression> = fc
  .tuple(
    fc.array(leaf, { minLength: 1, maxLength: 4 }),
    fc.constantFrom("", "upper", "left", "coalesce", "case", "nullif"),
  )
  .map(([parts, wrap]) => {
    const kinds = new Set(parts.flatMap((part) => [...part.kinds]));
    let sql = parts.map((part) => part.sql).join("||");
    if (parts.length > 1) {
      kinds.add("concat");
      sql = `(${sql})`;
    }
    if (wrap !== "") kinds.add("function of an expansion");
    if (wrap === "upper") sql = `upper(${sql})`;
    if (wrap === "left") sql = `left(${sql},20)`;
    if (wrap === "coalesce") sql = `coalesce(${sql},v,'none')`;
    if (wrap === "case") sql = `CASE WHEN k<2 THEN ${sql} ELSE v END`;
    if (wrap === "nullif") sql = `nullif(${sql},'~é')`;
    return { sql, kinds };
  });

const SHAPES = [
  "SELECT",
  "WHERE",
  "ORDER BY",
  "top-k",
  "GROUP BY",
  "DISTINCT",
  "aggregate argument",
  "HAVING",
  "join key",
  "UNION ALL",
  "scalar subquery",
  "INSERT SELECT",
  "UPDATE",
] as const;
type Shape = (typeof SHAPES)[number];

/** A long value reads back as its length and hash, so every byte of it is compared. */
const seen = (sql: string): string => `length(${sql}) l,md5(${sql}) h`;
function statement(shape: Shape, e: string, f: string): string {
  switch (shape) {
    case "SELECT":
      return `SELECT id,${e} e,${f} f FROM docs ORDER BY id`;
    case "WHERE":
      return `SELECT id FROM docs WHERE ${e} LIKE '%1%' OR ${f} IS NULL ORDER BY id`;
    case "ORDER BY":
      return `SELECT id,k FROM docs ORDER BY (${e}) COLLATE "C" DESC NULLS LAST,id`;
    case "top-k":
      return `SELECT id,${seen("e")} FROM (SELECT id,${e} e FROM docs) q ORDER BY e COLLATE "C",id LIMIT 5 OFFSET 1`;
    case "GROUP BY":
      return `SELECT ${seen("e")},count(*)::int c,sum(k)::int s FROM (SELECT ${e} e,k FROM docs) q GROUP BY e ORDER BY h,c`;
    case "DISTINCT":
      return `SELECT ${seen("e")} FROM (SELECT DISTINCT ${e} e FROM docs) q ORDER BY h`;
    case "aggregate argument":
      return `SELECT k,count(${e})::int c,count(DISTINCT ${f})::int d,md5(max((${e}) COLLATE "C")) m FROM docs GROUP BY k ORDER BY k`;
    case "HAVING":
      return `SELECT k,max((${f}) COLLATE "C")||'-' u FROM docs GROUP BY k HAVING md5(max((${e}) COLLATE "C"))||'x'<>'x' ORDER BY k`;
    case "join key":
      return `SELECT l.id,r.id r FROM (SELECT id,${e} e FROM docs) l JOIN (SELECT id,${e} e FROM docs) r ON l.e=r.e ORDER BY l.id,r.id`;
    case "UNION ALL":
      return `SELECT id,${seen("e")} FROM (SELECT id,${e} e FROM docs UNION ALL SELECT -id,${f} FROM docs) q ORDER BY id,h`;
    case "scalar subquery":
      return `SELECT id,(SELECT max((${e}) COLLATE "C") FROM docs)||${f} s FROM docs ORDER BY id`;
    case "INSERT SELECT":
      return `INSERT INTO docs(id,a,k) SELECT id+1000,${e},k FROM docs`;
    case "UPDATE":
      return `UPDATE docs SET a=${e},b=${f} WHERE k<>1`;
  }
}

describe.each(seedsFor("next-expansion-choice", [0xc210, 0xc211, 0xc212]))("seed %i", (seed) => {
  it("matches PostgreSQL in whichever plan the values choose", async () => {
    const reach = createReach<string>("expansion choice", EXPANSION_CHOICE_REACH);
    let phases = 0,
      replaced = 0;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- receiver supplied with apply
    const push = JsonPhaseOperator.prototype.push;
    vi.spyOn(JsonPhaseOperator.prototype, "push").mockImplementation(function (
      this: JsonPhaseOperator,
      ...args
    ) {
      phases++;
      return push.apply(this, args);
    });
    // One-row batches reuse a slot: a read's NULL takes the place of the value before it.
    const held = new WeakSet<JsonNode>();
    // eslint-disable-next-line @typescript-eslint/unbound-method -- receiver supplied with apply
    const evaluate = JsonNode.prototype.evaluate;
    vi.spyOn(JsonNode.prototype, "evaluate").mockImplementation(function (this: JsonNode, ...args) {
      const value = evaluate.apply(this, args);
      if (args[0].length === 1 && this.fn.startsWith("json_get")) {
        if (isValidSlot(value, 0)) held.add(this);
        else if (held.delete(this)) replaced++;
      }
      return value;
    });
    // Widths on both sides of a page's inline limit (64 KiB) and of the direct plan's share of
    // each cap (512 KiB of 32 MiB, 1 MiB of 64 MiB, 4 MiB of 256 MiB).
    const width = fc.oneof(
      { weight: 4, arbitrary: fc.constant(0) },
      { weight: 1, arbitrary: fc.constantFrom(60_000, 70_000) },
      { weight: 1, arbitrary: fc.constantFrom(300_000, 700_000) },
    );
    await fc.assert(
      fc.asyncProperty(
        width,
        fc.integer({ min: 1, max: 40 }),
        fc.constantFrom(32, 64, 256),
        fc.boolean(),
        fc.option(fc.constantFrom("", "p", "p".repeat(5000)), { nil: null }),
        fc.array(fc.tuple(fc.constantFrom(...SHAPES), expression, expression), {
          minLength: 3,
          maxLength: 6,
        }),
        // Every deadline check yields: a kernel stops and resumes, and hands a value over to its
        // resumable path, wherever it can.
        fc.boolean(),
        // Which rows have which NULLs: the document of row (4 - shift) * 3 % 5 is NULL.
        fc.constantFrom(2, 2, 0, 1, 3, 4),
        async (wide, count, mib, stored, parameter, statements, hurried, shift) => {
          reach.beginHistory();
          const { core, governor } = await openCore(wide > 100_000 ? Math.max(mib, 64) : mib);
          const cap = governor.capBytes >> 20;
          try {
            await core.execute(DDL);
            await pg.exec(`DROP TABLE IF EXISTS docs; ${DDL}`);
            const rows = wide > 0 ? Math.min(count, 6) : count;
            for (let id = 0; id < rows; id++) {
              const pick = (id * 7 + shift) % 5;
              const row = [
                id,
                pick === 0 ? null : `a${String(id % 4)}` + (id === 1 ? "w".repeat(wide) : ""),
                pick === 1 ? null : `é${String(id % 3)}`,
                pick === 2 ? null : `v${String(id % 6)}`,
                pick === 3 ? null : `${String(id)}.50`,
                pick === 4
                  ? null
                  : JSON.stringify({ k: id % 3 === 0 ? { d: id } : `t${String(id % 5)}`, n: null }),
                id % 3,
              ];
              await core.execute(INSERT, row);
              await pg.query(INSERT, row);
            }
            if (stored) {
              await core.harness.path.recycleLog();
              await core.harness.path.quiesce();
            }
            for (const [shape, e, f] of statements) {
              const sql = statement(shape, e.sql, f.sql);
              const params = sql.includes("$1") ? [parameter] : [];
              const before = phases,
                earlier = replaced;
              const modifies = shape === "INSERT SELECT" || shape === "UPDATE";
              // Each write is undone, so widths never compound across a history.
              const check = modifies
                ? `SELECT id,${seen("a")},${seen("b").replace(" l,", " bl,").replace(/ h$/, " bh")},k FROM docs ORDER BY id`
                : sql;
              if (modifies) {
                await pg.query("BEGIN");
                await pg.query(sql, params);
              }
              const expected = (await pg.query(check, modifies ? [] : params)).rows;
              if (modifies) await pg.query("ROLLBACK");
              const due = hurried
                ? vi.spyOn(Slice.prototype, "due").mockReturnValue(true)
                : undefined;
              let actual;
              try {
                if (modifies) await core.execute(sql, params);
                actual = await core.execute(check, modifies ? [] : params);
              } finally {
                due?.mockRestore();
              }
              if (hurried) reach.reach("every slice due");
              if (hurried && replaced > earlier) reach.reach("NULL read after a suspended one");
              if (!("batches" in actual)) throw new Error("Expected rows");
              expect(oracleRows(actual), sql).toEqual(expected);
              expect(governor.usedBytes, sql).toBe(0);
              expect(core.spill.bytesInUse, sql).toBe(0);
              reach.reach(shape);
              for (const kind of [...e.kinds, ...f.kinds]) reach.reach(kind);
              if (e.kinds.size + f.kinds.size > 0)
                reach.reach(phases > before ? "spooled plan" : "direct plan");
              if (params.length > 0 && parameter === null) reach.reach("NULL operand");
              if (modifies) {
                // The next statement starts from the original rows again.
                if (shape === "INSERT SELECT")
                  await core.execute("DELETE FROM docs WHERE id>=1000");
                else break;
              }
            }
            reach.reach(
              wide === 0
                ? "small values"
                : wide > 100_000
                  ? "values past the direct limit"
                  : "out-of-line values",
            );
            reach.reach(stored ? "stored groups" : "memtable");
            if (cap === 32) reach.reach("32 MiB");
            if (cap === 256) reach.reach("256 MiB");
          } finally {
            await core.close();
          }
        },
      ),
      {
        seed,
        numRuns: 61,
        examples: [
          [
            300_000,
            2,
            32,
            false,
            null,
            [["SELECT", text("(j->'k')::text||a", "JSON text"), text("(j->>'k')", "JSON text")]],
            true,
            2,
          ],
          // Read in one-row batches also where the recent rows are kept: a read's NULL follows a value.
          [
            70_000,
            33,
            64,
            false,
            null,
            [
              [
                "SELECT",
                text("'~é'||(j->>'none')||json_build_object('id',id,'v',v)::text", "JSON text"),
                text("upper(v||(j->'k')::text||a)", "JSON text"),
              ],
            ],
            true,
            0,
          ],
          // Grouped max over wide text beside a computed JSON document stays within its cap.
          [
            700_000,
            2,
            64,
            false,
            null,
            [
              [
                "HAVING",
                text(
                  `((('{"k":' || k || ',"a":"' || v || '"}')::jsonb)::text||a||a)`,
                  "computed document",
                  "concat",
                ),
                text(
                  `((('{"k":' || k || ',"a":"' || v || '"}')::jsonb)::text||a)`,
                  "computed document",
                  "concat",
                ),
              ],
            ],
            false,
            2,
          ],
        ],
      },
    );
    reach.assertReached();
  }, 240000);
});

/**
 * A kernel may answer a one-row batch from the buffers the full batch before it used. The last
 * row of a table one longer than a whole number of batches arrives alone.
 */
describe.each(seedsFor("next-expansion-single", [0xc220, 0xc221]))("lone row, seed %i", (seed) => {
  it("answers a one-row batch after full ones as PostgreSQL does", async () => {
    const reach = createReach<string>("one-row batches", SINGLE_ROW_REACH);
    const document = fc.constantFrom("NULL", "'{}'", `'{"k":null}'`, `'{"k":"x"}'`, `'{"k":""}'`);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 1, max: 2 }),
        document,
        document,
        fc.boolean(),
        fc.array(expression, { minLength: 2, maxLength: 4 }),
        async (batches, full, last, stored, expressions) => {
          reach.beginHistory();
          const { core, governor } = await openCore(256);
          const end = batches * BATCH_ROWS;
          const fill = `INSERT INTO docs SELECT g,'a'||g%4,CASE WHEN g=${String(end)} THEN NULL ELSE 'b' END,
            CASE WHEN g%7=1 THEN NULL ELSE 'v' END,g,
            (CASE WHEN g=${String(end)} THEN ${last} ELSE ${full} END)::jsonb,g%3
            FROM generate_series(0,${String(end)}) g`;
          try {
            for (const sql of [DDL, fill]) await core.execute(sql);
            await pg.exec(`DROP TABLE IF EXISTS docs; ${DDL}; ${fill}`);
            if (stored) {
              await core.harness.path.recycleLog();
              await core.harness.path.quiesce();
            }
            const all: Expression[] = [
              { sql: "j->>'k'", kinds: new Set() },
              { sql: "(j->'k')::text", kinds: new Set() },
              ...expressions,
            ];
            for (const { sql: e } of all)
              for (const sql of [
                `SELECT count(${e})::int c,md5(string_agg(coalesce(${e},'~'),',' ORDER BY id)) h FROM docs`,
                `SELECT id,${e} e FROM docs WHERE id=1 OR id>=${String(end - 1)} ORDER BY id`,
                `SELECT id,k FROM docs WHERE (${e}) IS NULL ORDER BY id DESC LIMIT 3`,
              ]) {
                const params = sql.includes("$1") ? ["p"] : [];
                const actual = await core.execute(sql, params);
                if (!("batches" in actual)) throw new Error("Expected rows");
                expect(oracleRows(actual), sql).toEqual((await pg.query(sql, params)).rows);
                expect(governor.usedBytes, sql).toBe(0);
              }
            reach.reach(stored ? "stored groups" : "memtable");
            if (full !== "NULL") reach.reach(last === "NULL" ? "NULL last" : "document last");
            if (last === "'{}'" && full !== last) reach.reach("missing key last");
          } finally {
            await core.close();
          }
        },
      ),
      { seed, numRuns: 25 },
    );
    reach.assertReached();
  }, 240000);
});

/**
 * The defect this suite guards: every expanding expression ran one row at a time through scratch
 * files, tens of microseconds and several records a row. Over small values a statement writes no
 * more scratch than the same statement over a plain column.
 */
it.each([
  ["SELECT id,a||b e FROM docs", "SELECT id,a e FROM docs"],
  ["SELECT id FROM docs ORDER BY a||b,id LIMIT 10", "SELECT id FROM docs ORDER BY a,id LIMIT 10"],
  [
    "SELECT a||', '||b e,count(*)::int c FROM docs GROUP BY a||', '||b",
    "SELECT a e,count(*)::int c FROM docs GROUP BY a",
  ],
  ["SELECT DISTINCT a||v e FROM docs", "SELECT DISTINCT a e FROM docs"],
  ["SELECT max(a||b) m FROM docs", "SELECT max(a) m FROM docs"],
  ["SELECT id FROM docs WHERE a||b LIKE '%3%'", "SELECT id FROM docs WHERE a LIKE '%3%'"],
  [
    "SELECT j->>'k' e,count(*)::int c FROM docs GROUP BY j->>'k'",
    "SELECT a e,count(*)::int c FROM docs GROUP BY a",
  ],
  ["SELECT id,n::text e,ARRAY[id,k]::text f,j::text g FROM docs", "SELECT id,a,b FROM docs"],
  ["SELECT id,json_build_object('a',a,'k',k)::text e FROM docs", "SELECT id,a FROM docs"],
  ["SELECT (SELECT max(a||b) FROM docs) m", "SELECT (SELECT max(a) FROM docs) m"],
  ["UPDATE docs SET b=a||b", "UPDATE docs SET b=a"],
])("evaluates small values in batches without scratch files: %s", async (sql, control) => {
  const written: number[] = [];
  for (const statement of [control, sql]) {
    const { core } = await openCore(256);
    try {
      await core.execute(DDL);
      await core.writeBatch(
        "insertBatch",
        "docs",
        Array.from({ length: 3000 }, (_, id) => ({
          id,
          a: `a${String(id % 50)}`,
          b: `b${String(id % 7)}`,
          v: "v",
          n: String(id),
          j: `{"k":${String(id % 9)}}`,
          k: id % 3,
        })),
      );
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      const writes = vi.spyOn(MemorySpillFile.prototype, "append");
      await core.execute(statement);
      written.push(writes.mock.calls.length);
      writes.mockRestore();
    } finally {
      await core.close();
    }
  }
  expect(written[1]).toBe(written[0]);
});

/** A scalar subquery's sink takes copies of its one value; the spooled plan delivers to it too. */
it.each([
  "SELECT (SELECT a||b FROM docs WHERE id=3) s",
  "SELECT id FROM docs WHERE a||b=(SELECT a||b FROM docs WHERE id=3) ORDER BY id",
  "SELECT (SELECT json_agg(a ORDER BY id)::text FROM docs) s",
  "SELECT (SELECT json_agg(a||b ORDER BY id)::text FROM docs)||'x' s",
  "SELECT (SELECT upper(j::text) FROM docs WHERE id=3) s",
  "SELECT (SELECT repeat(a,300000)||(SELECT max(b||a) FROM docs) FROM docs WHERE id=3) s",
  "SELECT (SELECT a||b FROM docs WHERE id<0) s",
])("reads an expanding scalar subquery in both plans: %s", async (sql) => {
  await pg.exec(`DROP TABLE IF EXISTS docs; ${DDL}`);
  for (const core of [new StorageCore(), spooledCore()]) {
    await core.open();
    try {
      await core.execute(DDL);
      for (let id = 0; id < 8; id++) {
        const row = [id, `a${String(id)}`, `b${String(id % 2)}`, "v", "1", '{"k":1}', id];
        await core.execute(INSERT, row);
        await pg.query(`${INSERT} ON CONFLICT DO NOTHING`, row);
      }
      const actual = await core.execute(sql);
      if (!("batches" in actual)) throw new Error("Expected rows");
      expect(oracleRows(actual)).toEqual((await pg.query(sql)).rows);
      expect(core.spill.bytesInUse).toBe(0);
    } finally {
      await core.close();
    }
  }
});

/** Every operator of a direct plan is admitted room for one row it makes, however full the cap. */
it.each([
  `SELECT k,count(coalesce(a||a||a||(j->>'k'),v,'none'))::int c,
     count(DISTINCT a||(j->>'none')||jsonb_build_array(k,b)::text)::int d,
     md5(max((coalesce(a||a||a||(j->>'k'),v,'none')) COLLATE "C")) m FROM docs GROUP BY k ORDER BY k`,
  `UPDATE docs SET a=a,b=(j::text||(('["'||v||'", 1.50]')::json->>1)||a) WHERE k<>5`,
])("runs over one small row at 32 MiB: %s", async (sql) => {
  const { core } = await openCore(32);
  try {
    const row = [0, "a0", "b0", "v0", "1.50", '{"k":"t1"}', 0];
    await pg.exec(`DROP TABLE IF EXISTS docs; ${DDL}`);
    await pg.query(INSERT, row);
    await core.execute(DDL);
    await core.execute(INSERT, row);
    for (const statement of [sql, "SELECT id,a,b,v,k FROM docs"]) {
      const actual = await core.execute(statement);
      const expected = (await pg.query(statement)).rows;
      if ("batches" in actual) expect(oracleRows(actual)).toEqual(expected);
    }
  } finally {
    await core.close();
  }
});

it("parses a computed document at any cap that holds it, or refuses with 53200", async () => {
  const sql = `SELECT id, md5((('{"b": "' || a || '", "a": ' || k || '}')::jsonb)::text) AS h FROM docs ORDER BY id`;
  await pg.exec(`DROP TABLE IF EXISTS docs; ${DDL}`);
  const rows = [1, 2, 3].map((id) => [id, "x".repeat(id * 900_000), null, null, null, null, id]);
  for (const row of rows) await pg.query(INSERT, row);
  const expected = (await pg.query(sql)).rows;
  const outcomes = new Set<string>();
  for (const mib of [16, 32, 64, 128, 256]) {
    const { core, governor } = await openCore(mib);
    try {
      await core.execute(DDL);
      const refused: unknown[] = [];
      for (const row of rows)
        await core.execute(INSERT, row).catch((error: unknown) => {
          expect(error).toMatchObject({ sqlState: "53200" });
          refused.push(error);
        });
      if (refused.length > 0) continue;
      const outcome = await core.execute(sql).then(
        (result) => {
          if (!("batches" in result)) throw new Error("Expected rows");
          expect(oracleRows(result)).toEqual(expected);
          return "rows";
        },
        (error: unknown) => {
          expect(error).toMatchObject({ sqlState: "53200" });
          return "refused";
        },
      );
      outcomes.add(outcome);
      if (mib === 256) expect(outcome).toBe("rows");
      expect(governor.usedBytes, `${String(mib)} MiB`).toBe(0);
      expect(core.spill.bytesInUse).toBe(0);
    } finally {
      await core.close();
    }
  }
  expect([...outcomes].sort()).toEqual(["refused", "rows"]);
});

it("answers grouped max over wide text with a computed JSON document at 64 and 256 MiB", async () => {
  const sql = `SELECT k, max((('{"k":'||k||'}')::jsonb)::text||a)||'-' u,
    max((('{"k":'||k||'}')::jsonb)::text||a||a) w
    FROM docs GROUP BY k ORDER BY k`;
  for (const [mib, width] of [
    [64, 700_000],
    [256, 2_800_000],
  ] as const) {
    const { core, governor } = await openCore(mib);
    try {
      await pg.exec(`DROP TABLE IF EXISTS docs; ${DDL}`);
      await core.execute(DDL);
      const rows = [
        [0, "a0", null, "v0", null, null, 0],
        [1, "a1" + "w".repeat(width), null, "v1", null, null, 1],
      ];
      for (const row of rows) {
        await pg.query(INSERT, row);
        await core.execute(INSERT, row);
      }
      const expected = (await pg.query(sql)).rows;
      const actual = await core.execute(sql);
      if (!("batches" in actual)) throw new Error("Expected rows");
      expect(oracleRows(actual), `${String(mib)} MiB`).toEqual(expected);
      expect(governor.usedBytes, `${String(mib)} MiB`).toBe(0);
      expect(core.spill.bytesInUse, `${String(mib)} MiB`).toBe(0);
    } finally {
      await core.close();
    }
  }
});
