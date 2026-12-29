/**
 * A query runs to its end in the minimum it was admitted with. Law: next/memory/README.md, "The
 * entire minimum is one FIFO admission (`includesProgress: true`)": what a step needs is part of
 * it, and more memory only makes the query faster. So here every request for more is refused,
 * from the first one on, and each answer is still PostgreSQL's.
 *
 * `spill-differential.test.ts` refuses memory at random points, over wide rows and few key types.
 * What a minimum must cover depends on the key types, the aggregates and the plan around the
 * operator (a nested plan cannot hand an aggregate over to a later phase), so those vary here. So
 * does the size of the table, down to one row, and how many of its rows are deleted: a scan asks
 * for what the rows of a small table need, and reads the pages of all it stores.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { createReach, OPERATOR_MINIMUM_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { HybridAggregateOperator } from "../exec/agg/hybrid.js";
import { QueryRuntime } from "../exec/run.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { oracleRows } from "./differential-adapter.js";
import { segmentKinds } from "./segment-kinds.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterAll(async () => {
  await pg.close();
});

const reach = createReach<(typeof OPERATOR_MINIMUM_REACH)[number]>(
  "operator minimums",
  OPERATOR_MINIMUM_REACH,
);
afterAll(() => reach.assertReached());

/** Each column: its type, its value for the key `$k`, and what shows it alike in Minnow and PostgreSQL. */
const COLUMNS = {
  b: ["BOOLEAN", "$k%2=0", "$c"],
  i: ["INTEGER", "$k", "$c"],
  l: ["BIGINT", "$k::bigint*4611686018427", "$c::text"],
  r: ["REAL", "($k%1000/4.0)::real", "$c"],
  d: ["FLOAT8", "($k*0.25)::float8", "$c"],
  dt: ["DATE", "DATE '2020-01-01'+$k", "$c::text"],
  tm: ["TIME", "TIME '00:00:00'+$k*INTERVAL '1 second'", "$c::text"],
  ts: [
    "TIMESTAMPTZ",
    "TIMESTAMPTZ '2020-01-01T00:00:00Z'+$k*INTERVAL '1 hour'",
    "extract(epoch from $c)::text",
  ],
  u: ["UUID", "md5($k::text)::uuid", "$c::text"],
  s: ["TEXT", "'s'||$k::text", "$c"],
  n: ["NUMERIC(14,3)", "$k::numeric/8", "$c::text"],
} as const;
type Column = keyof typeof COLUMNS;
const ALL = Object.keys(COLUMNS) as Column[];
const FIXED = ALL.filter((c) => c !== "s" && c !== "n");
const shown = (c: Column, from = ""): string => COLUMNS[c][2].replace("$c", from + c);

const keysOf = (columns: readonly Column[]) =>
  fc.oneof(
    {
      weight: 3,
      arbitrary: fc.uniqueArray(fc.constantFrom(...columns), { minLength: 1, maxLength: 3 }),
    },
    {
      weight: 1,
      arbitrary: fc.uniqueArray(fc.constantFrom(...columns), { minLength: 4, maxLength: 8 }),
    },
  );
const keys = fc.oneof(
  { weight: 3, arbitrary: keysOf(FIXED) },
  { weight: 1, arbitrary: keysOf(ALL) },
);
/** Sums of `r` stay below 2^24 quarters: exact in any order. COUNT and float SUM and AVG keep a fixed state; the others may not. */
const FIXED_CALLS = [
  "count(*)::int",
  "count(i)::int",
  "count(s)::int",
  "sum(d)",
  "avg(d)",
  "sum(r)::float8",
];
const OTHER_CALLS = [
  "sum(l)::text",
  "min(s)",
  "max(n)::text",
  "count(DISTINCT i)::int",
  "bool_or(b)",
  "md5(string_agg(s,',' ORDER BY id))",
];
const calls = fc.oneof(
  { weight: 3, arbitrary: fc.array(fc.constantFrom(...FIXED_CALLS), { maxLength: 10 }) },
  {
    weight: 1,
    arbitrary: fc.array(fc.constantFrom(...FIXED_CALLS, ...OTHER_CALLS), { maxLength: 6 }),
  },
);
const list = (exprs: readonly string[]): string =>
  exprs.map((expr, k) => `${expr} o${String(k)}`).join(",");
const equal = (on: readonly Column[]): string => on.map((c) => `a.${c}=b.${c}`).join(" AND ");

const ordered = (on: readonly Column[]): string =>
  on.map((c) => (c === "s" ? 's COLLATE "C"' : c)).join(",");

/** A condition on one column: a comparison with the value of some key, or a test for NULL. */
const condition = fc
  .tuple(
    fc.constantFrom(...ALL),
    fc.constantFrom("=", "<>", "<", ">=", "IN", "IS NULL", "IS NOT NULL"),
    fc.array(fc.nat(60), { minLength: 1, maxLength: 4 }),
  )
  .map(([c, op, of]) => {
    const values = of.map((k) => `(${COLUMNS[c][1].replaceAll("$k", String(k))})`);
    if (op.startsWith("IS")) return `${c} ${op}`;
    return op === "IN" ? `${c} IN (${values.join(",")})` : `${c} ${op} ${values[0] ?? ""}`;
  });

/** A join condition that builds text of both sides, also by each row's own pattern, and of numbers past 38 digits. */
const builtText = fc
  .tuple(
    fc.constantFrom(
      "upper(a.s)",
      "a.s||b.s",
      "repeat(a.s,b.i%200)",
      "md5(b.s)",
      "repeat(a.s,b.i%200)||regexp_replace(a.s,b.i::text,b.s,'g')",
    ),
    fc.constantFrom("<>", "=", ">"),
    fc.constantFrom("round", "trunc"),
    fc.constantFrom("a.n", "b.n", "a.n*b.n", "b.n*123456789012345678901234567890.5"),
    fc.integer({ min: 0, max: 4 }),
  )
  .map(
    ([text, op, by, number, digits]) =>
      `(${text} COLLATE "C") ${op} ${by}(${number},${String(digits)})::text`,
  );

/** `$x` is the row around the statement, or a constant. */
interface Statement {
  readonly shape: (typeof OPERATOR_MINIMUM_REACH)[number];
  readonly sql: string;
}
const statement: fc.Arbitrary<Statement> = fc.oneof(
  fc.tuple(keys, calls).map(([on, aggregates]): Statement => ({
    shape: "GROUP BY",
    sql: `SELECT ${list([...on.map((c) => shown(c)), ...aggregates])} FROM t WHERE id%5<>$x GROUP BY ${on.join(",")}`,
  })),
  calls.map((aggregates): Statement => ({
    shape: "one group",
    sql: `SELECT ${list(["count(*)::int", ...aggregates])} FROM t WHERE id%5<>$x`,
  })),
  keys.map((on): Statement => ({
    shape: "DISTINCT",
    sql: `SELECT ${list(on.map((c) => shown(c)))} FROM (SELECT DISTINCT ${on.join(",")} FROM t WHERE id%5<>$x) q`,
  })),
  keys.map((on): Statement => ({
    shape: "DISTINCT ON",
    sql: `SELECT id o0 FROM (SELECT DISTINCT ON (${ordered(on)}) id FROM t WHERE id%5<>$x ORDER BY ${ordered(on)},id) q`,
  })),
  fc.tuple(keys, fc.constantFrom("JOIN", "LEFT JOIN")).map(([on, kind]): Statement => ({
    shape: "join",
    sql: `SELECT ${list(["a.id", "b.id"])} FROM (SELECT * FROM t WHERE id%5<>$x) a ${kind} t b ON ${equal(on)} AND a.id=b.id+1`,
  })),
  fc.tuple(builtText, fc.constantFrom("JOIN", "LEFT JOIN")).map(([condition, kind]): Statement => ({
    shape: "join on text it builds",
    sql: `SELECT ${list(["a.id", "b.id"])} FROM (SELECT * FROM t WHERE id%5<>$x) a ${kind} t b ON a.id=b.id+1 AND ${condition}`,
  })),
  fc.tuple(keys, fc.boolean()).map(([on, not]): Statement => ({
    shape: "semi join",
    sql: `SELECT a.id o0 FROM t a WHERE ${not ? "NOT " : ""}EXISTS (SELECT 1 FROM t b WHERE ${equal(on)} AND b.id%5=$x)`,
  })),
  // The projection widens the rows of a phase that restores what the aggregate kept.
  fc
    .tuple(
      keysOf(FIXED),
      fc.constantFrom("max(b.s)", "min(b.s)", "max(b.i)::text"),
      fc.constantFrom("a.s||q.v||'x'", "upper(a.s||q.v)", "q.v"),
    )
    .map(([on, value, made]): Statement => ({
      shape: "widened after a phase",
      sql: `SELECT ${list(["a.id", made])} FROM t a CROSS JOIN LATERAL (SELECT ${value} v FROM t b WHERE ${equal(on)} AND b.s<>a.s AND b.id%5<>$x) q`,
    })),
  fc
    .tuple(keys, fc.constantFrom("row_number()", "sum(d)", "lag(id)", "count(s)"))
    .map(([on, call]): Statement => ({
      shape: "window",
      sql: `SELECT ${list(["id", `(${call} OVER (PARTITION BY ${on.join(",")} ORDER BY id))::float8`])} FROM t WHERE id%5<>$x`,
    })),
  fc
    .tuple(
      fc.uniqueArray(fc.constantFrom(...ALL), { maxLength: ALL.length }),
      fc.array(condition, { minLength: 1, maxLength: 4 }),
      fc.constantFrom("AND", "OR"),
    )
    .map(([read, conditions, by]): Statement => ({
      shape: "filtered scan",
      sql: `SELECT ${list(["id", ...read.map((c) => shown(c))])} FROM t WHERE id%5<>$x AND (${conditions.join(` ${by} `)})`,
    })),
  fc
    .tuple(keys, fc.option(fc.integer({ min: 1, max: 300 })), keys)
    .map(([on, limit, read]): Statement => ({
      shape: "ORDER BY",
      sql: `SELECT ${list(["id", ...read.map((c) => shown(c))])} FROM t WHERE id%5<>$x ORDER BY ${on.map((c, k) => (c === "s" ? 's COLLATE "C"' : c) + (k % 2 === 0 ? "" : " DESC")).join(",")},id${limit === null ? "" : ` LIMIT ${String(limit)}`}`,
    })),
  fc.tuple(keys, fc.constantFrom("UNION", "EXCEPT", "INTERSECT")).map(([on, op]): Statement => ({
    shape: "set operation",
    sql: `SELECT ${list(on.map((c) => shown(c)))} FROM (SELECT ${on.join(",")} FROM t WHERE id%5<>$x ${op} SELECT ${on.join(",")} FROM t WHERE id%3<2) q`,
  })),
);
/**
 * The plan around the statement: on its own, the first rows of a recursion (which no phase can cut),
 * once per row, or beside another nested plan.
 */
const AROUND = {
  alone: (sql: string) => sql.replaceAll("$x", "1"),
  "first term of a recursion": (sql: string) =>
    `WITH RECURSIVE q AS ((${sql.replaceAll("$x", "1")}) UNION ALL SELECT q.* FROM q WHERE false) SELECT * FROM q`,
  "once per row": (sql: string) =>
    `SELECT x.id xid,q.* FROM (SELECT id FROM t WHERE id<=4) x CROSS JOIN LATERAL (${sql.replaceAll("$x", "x.id%5")}) q`,
  "beside another nested plan": (sql: string) =>
    `SELECT x.id xid,q.*,p.m FROM (SELECT id FROM t WHERE id<=4) x CROSS JOIN LATERAL (${sql.replaceAll("$x", "x.id%5")}) q CROSS JOIN LATERAL (WITH RECURSIVE r(i) AS (SELECT x.id+1 UNION ALL SELECT i+5 FROM r WHERE i<10) SELECT max(i) m FROM r) p`,
};

const nested = fc
  .tuple(statement, fc.constantFrom(...(Object.keys(AROUND) as Array<keyof typeof AROUND>)))
  // An ordered or collecting aggregate beside a nested plan is refused with 0A000 at every size.
  .filter(
    ([{ sql }, around]) =>
      !(
        (around === "beside another nested plan" || around === "first term of a recursion") &&
        sql.includes("string_agg")
      ),
  );

const bag = (rows: readonly unknown[]): string[] => rows.map((row) => JSON.stringify(row)).sort();

it.each(
  seedsFor("operator-minimum", [0x3a01, 0x3a02, 0x3a03, 0x3a04, 0x3a05, 0x3a06, 0x3a07, 0x3a08]),
)("returns PostgreSQL's rows in its minimum alone (seed %i)", async (seed) => {
  await fc.assert(
    fc.asyncProperty(
      fc.record({
        rows: fc.oneof(fc.constantFrom(10, 300, 2_500), fc.integer({ min: 1, max: 2_100 })),
        // Of ten rows, how many are deleted.
        deleted: fc.constantFrom(0, 0, 3, 9),
        // 700: a dictionary of many entries where the rows are stored.
        distinct: fc.constantFrom(3, 60, 700, 100_000),
        stored: fc.boolean(),
        statistics: fc.boolean(),
        // Under the default cap, or the least one the statement runs under.
        least: fc.boolean(),
      }),
      fc.array(nested, { minLength: 14, maxLength: 14 }),
      async ({ rows, deleted, distinct, stored, statistics, least }, statements) => {
        const core = await new StorageCore().open(),
          prepare = core.executor.prepare.bind(core.executor);
        let governor = new Governor(256 << 20);
        core.executor.prepare = (plan) => {
          const prepared = prepare(plan);
          return {
            ...prepared,
            execute: (request) => prepared.execute({ ...request, governor }),
          };
        };
        const seen: { refused: number; held: boolean; phases: number; wider: string | null } = {
          refused: 0,
          held: false,
          phases: 0,
          wider: null,
        };
        const settled = () => seen;
        // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
        const { finish } = HybridAggregateOperator.prototype;
        vi.spyOn(HybridAggregateOperator.prototype, "finish").mockImplementation(function (
          this: HybridAggregateOperator,
        ) {
          seen.held ||= this.shared.handoff === undefined;
          return finish.call(this);
        });
        // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
        const { restorePhase } = QueryRuntime.prototype;
        vi.spyOn(QueryRuntime.prototype, "restorePhase").mockImplementation(function (
          this: QueryRuntime,
          ...phase
        ) {
          const before = phase[0].map(({ rel }) => [rel, this.operatorStep(rel)] as const);
          const reserved = restorePhase.apply(this, phase);
          for (const [rel, step] of before) {
            const now = this.operatorStep(rel);
            if (now > step) seen.wider = `${rel.op}: ${String(step)} to ${String(now)} bytes`;
          }
          seen.phases++;
          return reserved;
        });
        try {
          if (statistics) core.useStoredStatistics();
          const k = `((g*7919)%${String(distinct)})`;
          await pg.exec("DROP TABLE IF EXISTS t");
          for (const sql of [
            `CREATE TABLE t(id INTEGER PRIMARY KEY,${ALL.map((c) => `${c} ${COLUMNS[c][0]}`).join(",")})`,
            `INSERT INTO t SELECT g,${ALL.map((c, at) => `CASE WHEN g%${String(31 + 6 * at)}=3 THEN NULL ELSE ${COLUMNS[c][1].replaceAll("$k", k)} END`).join(",")} FROM generate_series(1,${String(rows)}) s(g)`,
          ]) {
            await core.execute(sql);
            await pg.exec(sql);
          }
          if (stored) {
            await core.harness.path.recycleLog();
            await core.harness.path.quiesce();
          }
          if (deleted > 0) {
            const sql = `DELETE FROM t WHERE id%10<${String(deleted)}`;
            await core.execute(sql);
            await pg.exec(sql);
          }
          const kinds = segmentKinds(core, "t");
          for (const [{ shape, sql: inner }, around] of statements) {
            reach.beginHistory();
            const sql = AROUND[around](inner);
            const expected = bag((await pg.query(sql)).rows);
            for (const ends of [false, true]) {
              core.endsByItself = ends;
              let where = "",
                actual: string[] | null = null;
              for (let cap = least ? 1 << 20 : 256 << 20; actual === null;) {
                governor = new Governor(cap);
                seen.refused = 0;
                seen.held = false;
                seen.phases = 0;
                seen.wider = null;
                vi.spyOn(governor, "grow").mockImplementation(() => {
                  seen.refused++;
                  return false;
                });
                where = `${sql} [${String(rows)} rows, ${String(deleted)} of ten deleted, ${String(distinct)} keys${stored ? ", stored" : ""}${statistics ? ", statistics" : ""}, ${String(cap)} bytes, ${ends ? "ends by itself" : "a cursor"}]`;
                try {
                  const result = await core.execute(sql);
                  if (!("batches" in result)) throw new Error("Expected rows");
                  actual = bag(oracleRows(result));
                } catch (error) {
                  // Refused before it began. A larger cap may allow another plan, which needs more.
                  if (!least || !(error instanceof MemoryAdmissionError) || !error.overCap)
                    throw new Error(`${String(error)}: ${where}`, { cause: error });
                  cap += error.bytes - error.capacity;
                }
              }
              expect(governor.usedBytes, where).toBe(0);
              expect(core.spill.bytesInUse, where).toBe(0);
              expect(actual, where).toEqual(expected);
              reach.reach(around);
              reach.reach(ends ? "a query that ends by itself" : "a cursor");
              const { refused, held, phases, wider } = settled();
              // None of these rows is wider than its operators were admitted for.
              expect(wider, `a later phase takes a longer step: ${where}`).toBeNull();
              if (phases > 0) reach.reach("a later phase");
              if (least) reach.reach("the least cap");
              if (refused > 0 || shape === "filtered scan") reach.reach(shape);
              if (held) reach.reach("a hash aggregate that cannot hand over");
              if (kinds.has("deleted") && rows < BATCH_ROWS)
                reach.reach("a small stored table with deleted rows");
            }
          }
        } finally {
          vi.restoreAllMocks();
          await core.close();
        }
      },
    ),
    { seed, numRuns: 5, endOnFailure: true },
  );
});
