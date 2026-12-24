/**
 * A page of parents whose rows carry values from correlated subqueries (lower/page-first.ts),
 * against PostgreSQL (PGlite), the authority for rows and errors.
 *
 * The rewrite computes only the page, so the generator varies what decides a page (order, ties, NULL
 * keys, bounds), what the rows carry, and what stands above the page and must stop the rewrite. Rows
 * PostgreSQL does not define are compared for what it does define: without ORDER BY, any page of
 * the right size whose rows are rows of the unlimited query; WITH TIES, the same rows in any order
 * among peers.
 *
 * A scalar subquery with two rows raises 21000 for a returned row. PostgreSQL also evaluates it for
 * the rows OFFSET skips; this engine does not, so there the expected rows are the page without it.
 *
 * The second half pins the work: the rows the inner side reads for a page.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  createReach,
  PAGE_FIRST_REACH,
  PAGE_FIRST_REFUSAL_REACH,
  PAGE_FIRST_SKEW_REACH,
} from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { ParameterValue } from "../exec/executor.js";
import { JsonPhaseOperator } from "../exec/json-phase.js";
import type { Rel } from "../ir/ir.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { ViewIndex } from "../write/view.js";
import { oracleRows } from "./differential-adapter.js";
import { checkPlan } from "./ir-check.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

type State = (typeof PAGE_FIRST_REACH)[number];
type Rows = ReadonlyArray<Record<string, unknown>>;

const CARDINALITY: readonly State[] = [
  "a returned row's subquery has two rows",
  "only a skipped row's subquery has two rows",
];

const ROW_COUNT = [
  "a filter on the value under the page",
  "a join with several matches under the page",
  "an inner join under the page",
] as const satisfies readonly State[];

const RAISING: readonly State[] = ["a parent's expression raises", "no parent's expression raises"];

const PARENTS = 260;
const CHILDREN = 1_500;
/** The default cap of a 4 GB device. Its key slots hold 32 KiB: fewer than 240 `w` keys. */
const TIGHT_CAP = 128 * 1024 * 1024;

/** `t` and `ti` hold the same rows; `ti` has an index on each correlation column. */
const childTable = (name: string): string[] => [
  `CREATE TABLE ${name}(id INT PRIMARY KEY, grp INT, k BIGINT, s TEXT, u UUID, w TEXT, val INT, amt NUMERIC(8,2))`,
  `INSERT INTO ${name} SELECT i,
     CASE WHEN i % 11 = 0 THEN NULL ELSE i * 7 % 300 END,
     CASE WHEN i % 13 = 0 THEN NULL ELSE (i * 5 % 90)::bigint * 9007199254740 END,
     CASE WHEN i % 17 = 0 THEN NULL ELSE 'k' || i * 3 % 70 END,
     ('00000000-0000-0000-0000-' || lpad((i * 7 % 300)::text, 12, '0'))::uuid,
     repeat('w', 300) || i * 7 % 300,
     CASE WHEN i % 5 = 0 THEN NULL ELSE i % 23 END,
     (i % 37) / 4.0
   FROM generate_series(1, ${String(CHILDREN)}) AS x(i)`,
];
const SETUP = [
  "CREATE TABLE g(id INT PRIMARY KEY, k BIGINT, s TEXT, u UUID, w TEXT, name TEXT, v INT)",
  // Repeated and NULL keys and names, and keys no child has.
  `INSERT INTO g SELECT i,
     CASE WHEN i % 9 = 0 THEN NULL ELSE (i % 100)::bigint * 9007199254740 END,
     CASE WHEN i % 10 = 0 THEN NULL ELSE 'k' || i % 80 END,
     ('00000000-0000-0000-0000-' || lpad(i::text, 12, '0'))::uuid,
     repeat('w', 300) || i,
     CASE WHEN i % 7 = 0 THEN NULL ELSE 'name ' || i * 31 % 40 END,
     i % 6
   FROM generate_series(1, ${String(PARENTS)}) AS x(i)`,
  ...childTable("t"),
  ...childTable("ti"),
  ...["grp", "k", "s", "u", "w"].map((name) => `CREATE INDEX ti_${name} ON ti(${name})`),
  "CREATE TABLE c(id INT PRIMARY KEY, tid INT, x INT)",
  "INSERT INTO c SELECT i, i * 11 % 1600, i % 9 FROM generate_series(1, 2500) AS x(i)",
];

let pg: PGlite;
let core: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  core = await new StorageCore().open();
  for (const statement of SETUP) {
    await pg.exec(statement);
    await core.execute(statement);
  }
  // Only to make PostgreSQL's plans quick; it has no such index in the engine's `t`.
  for (const column of ["grp", "k", "s", "u", "w"])
    await pg.exec(`CREATE INDEX t_${column} ON t(${column})`);
  await pg.exec("CREATE INDEX c_tid ON c(tid); ANALYZE");
}, 120_000);
afterAll(async () => {
  await core.close();
  await pg.close();
});

const plain = (value: unknown): unknown =>
  JSON.parse(
    JSON.stringify(value ?? null, (_, inner: unknown) =>
      typeof inner === "bigint" ? Number(inner) : inner,
    ),
  );
/** JSON columns arrive as text from one engine and as values from the other. */
const cell = (value: unknown): unknown => {
  if (typeof value !== "string" || !/^[[{]/.test(value)) return plain(value);
  return JSON.parse(value) as unknown;
};
const cells = (rows: Rows): string[] =>
  rows.map((row) => JSON.stringify(Object.values(row).map(cell)));

async function postgres(sql: string, params: readonly number[] = []): Promise<Rows> {
  return (await pg.query<Record<string, unknown>>(sql, [...params])).rows;
}
async function engine(
  sql: string,
  params: readonly number[] = [],
  governor?: Governor,
): Promise<Rows> {
  const result = await core.execute(sql, params, undefined, governor);
  if (!("batches" in result)) throw new Error(`no rows: ${sql}`);
  return oracleRows(result);
}
const codeOf = (error: unknown): unknown => {
  for (let at = error; at instanceof Error; at = at.cause)
    if ("sqlState" in at || "code" in at)
      return "sqlState" in at ? at.sqlState : (at as { code: unknown }).code;
  return error;
};
/** `run`'s rows, or the SQLSTATE it raised. */
async function outcome(run: Promise<Rows>): Promise<Rows | string> {
  try {
    return await run;
  } catch (error) {
    const code = codeOf(error);
    if (typeof code !== "string") throw error;
    return code;
  }
}

function rels(rel: Rel): Rel[] {
  const children =
    rel.op === "join"
      ? [rel.left, rel.right]
      : rel.op === "setOp"
        ? rel.inputs
        : "input" in rel
          ? [rel.input]
          : [];
  return [rel, ...children.flatMap(rels)];
}
const planOf = (sql: string): Rel[] => rels(core.prepare(sql).plan.root);

// ---- The generator ----

/** A correlation column: the parent's expression, the child's, and whether a NULL can match. */
const KEYS = {
  id: ["g.id", "grp"],
  bigint: ["g.k", "k"],
  text: ["g.s", "s"],
  uuid: ["g.u", "u"],
  wide: ["g.w", "w"],
} as const;
type KeyName = keyof typeof KEYS;
type Relation = "=" | "<" | "null-safe";
interface Value {
  readonly kind:
    | "count"
    | "sum"
    | "avg"
    | "max"
    | "latest"
    | "json"
    | "text list"
    | "nested"
    | "lateral"
    | "parent"
    | "exists"
    | "one";
  readonly key: KeyName;
  readonly relation: Relation;
  readonly indexed: boolean;
}
const value = fc.record<Value>({
  kind: fc.constantFrom(
    "count",
    "sum",
    "avg",
    "max",
    "latest",
    "json",
    "text list",
    "nested",
    "lateral",
    "parent",
    "exists",
    "one",
  ),
  key: fc.constantFrom("id", "bigint", "text", "uuid", "wide", "wide"),
  relation: fc.constantFrom("=", "=", "=", "null-safe", "<"),
  indexed: fc.boolean(),
});

interface Compiled {
  readonly select: string;
  readonly from: string;
}
function compile(at: number, { kind, key, relation, indexed }: Value): Compiled {
  const [outer, column] = KEYS[key];
  const t = `t${String(at)}`;
  const table = `${indexed ? "ti" : "t"} AS ${t}`;
  const on =
    relation === "null-safe"
      ? `${t}.${column} IS NOT DISTINCT FROM ${outer}`
      : `${t}.${column} ${relation} ${outer}`;
  const scalar = (sql: string): Compiled => ({ select: `(${sql})`, from: "" });
  switch (kind) {
    case "count":
      return scalar(`SELECT count(*)::int FROM ${table} WHERE ${on}`);
    case "sum":
      return scalar(`SELECT coalesce(sum(${t}.amt), 0)::text FROM ${table} WHERE ${on}`);
    case "avg":
      return scalar(
        `SELECT round(avg(${t}.val), 3)::text FROM ${table} WHERE ${on} AND ${t}.id > 9`,
      );
    case "max":
      return scalar(`SELECT max(${t}.val) + g.v FROM ${table} WHERE ${on}`);
    case "latest":
      return scalar(
        `SELECT ${t}.val FROM ${table} WHERE ${on} ORDER BY ${t}.val DESC NULLS LAST, ${t}.id LIMIT 1`,
      );
    case "json":
      return scalar(
        `SELECT coalesce(json_agg(a), '[]') FROM
         (SELECT ${t}.id, ${t}.val FROM ${table} WHERE ${on} AND ${t}.val < 9 ORDER BY ${t}.id DESC) AS a`,
      );
    case "text list":
      return scalar(
        `SELECT string_agg(${t}.id::text, ',' ORDER BY ${t}.id) FROM ${table} WHERE ${on} AND ${t}.val = 4`,
      );
    case "nested":
      return scalar(
        `SELECT coalesce(json_agg(a), '[]') FROM (SELECT ${t}.id,
           (SELECT coalesce(json_agg(b), '[]') FROM
             (SELECT c.id, c.x FROM c WHERE c.tid = ${t}.id ORDER BY c.id) AS b) AS cs
         FROM ${table} WHERE ${on} AND ${t}.val > 17 ORDER BY ${t}.id) AS a`,
      );
    case "lateral":
      return {
        select: `l${String(at)}.n`,
        from: ` LEFT JOIN LATERAL (SELECT count(${t}.val)::int AS n FROM ${table} WHERE ${on}) AS l${String(at)} ON true`,
      };
    case "parent":
      // A LEFT JOIN on the child's primary key.
      return {
        select: `p${String(at)}.val`,
        from: ` LEFT JOIN ${indexed ? "ti" : "t"} AS p${String(at)} ON p${String(at)}.id = g.id * 4`,
      };
    case "exists":
      return scalar(`EXISTS (SELECT 1 FROM ${table} WHERE ${on} AND ${t}.val = 3)`);
    case "one":
      return scalar(`SELECT ${t}.val FROM ${table} WHERE ${t}.id = g.id * 3`);
  }
}

const ORDERS = {
  none: "",
  total: "ORDER BY g.name DESC, g.id",
  nullsFirst: "ORDER BY g.name NULLS FIRST, g.v + g.id DESC, g.id",
  key: "ORDER BY g.id",
  ties: "ORDER BY g.name",
} as const;
const ABOVE = [
  "none",
  "none",
  "none",
  "none",
  "value order",
  "value filter",
  "window",
  "aggregate",
  "distinct",
] as const;

const page = fc.record({
  values: fc.array(value, { minLength: 1, maxLength: 3 }),
  order: fc.constantFrom(...(Object.keys(ORDERS) as Array<keyof typeof ORDERS>)),
  limit: fc.constantFrom(0, 1, 2, 5, 17, 60, 240, 240),
  offset: fc.constantFrom(null, null, 0, 3, 40, 400),
  bound: fc.boolean(),
  where: fc.constantFrom("", "", "WHERE g.v > 2", "WHERE g.name IS NULL"),
  above: fc.constantFrom(...ABOVE),
  tight: fc.boolean(),
});

/**
 * Compares `sql` with PostgreSQL: row for row, or for a page PostgreSQL leaves `open`, that every
 * row is one of the unlimited query's, each once, and that there are as many: `size` of them, or
 * for WITH TIES the same names as PostgreSQL's page.
 */
async function check(
  sql: string,
  params: readonly number[],
  compare: "exact" | { readonly open: string; readonly size: number | null },
  tight: boolean,
): Promise<void> {
  const governor = tight ? new Governor(TIGHT_CAP) : undefined;
  const actual = await engine(sql, params, governor);
  const label = `${sql} ${JSON.stringify(params)}${tight ? " (tight)" : ""}`;
  if (governor !== undefined) expect(governor.usedBytes, label).toBe(0);
  const rows = cells(actual);
  if (compare === "exact") {
    expect(rows, label).toEqual(cells(await postgres(sql, params)));
    return;
  }
  const all = new Set(cells(await postgres(compare.open)));
  if (compare.size === null) {
    const names = (from: Rows) => from.map((row) => row.name);
    expect(names(actual), label).toEqual(names(await postgres(sql, params)));
  } else expect(rows.length, label).toBe(Math.min(compare.size, all.size));
  expect(new Set(rows).size, label).toBe(rows.length);
  for (const row of rows) expect(all.has(row), `${label}: ${row}`).toBe(true);
}

describe("a page of parents with correlated values", () => {
  it.each(seedsFor("next-page-first", [0x9a61, 0x9a62, 0x9a63]))(
    "agrees with PostgreSQL (seed %i)",
    { timeout: 180_000 },
    async (seed) => {
      const reach = createReach<State>(
        "page first",
        PAGE_FIRST_REACH.filter(
          (state) => ![...CARDINALITY, ...ROW_COUNT, ...RAISING].includes(state),
        ),
      );
      await fc.assert(
        fc.asyncProperty(
          page,
          async ({ values, order, limit, offset: drawn, bound, where, above, tight }) => {
            reach.beginHistory();
            const parts = values.map((item, at) => compile(at, item));
            const select = parts.map((part, at) => `${part.select} AS v${String(at)}`).join(", ");
            const from = `FROM g${parts.map((part) => part.from).join("")} ${where}`;
            const ties = order === "ties";
            // Which peers OFFSET skips is open, so nothing above such a page is defined.
            const offset = ties && above !== "none" ? null : drawn;
            const params = bound ? [limit, ...(offset === null ? [] : [offset])] : [];
            const count = bound ? "$1" : String(limit);
            const skip = offset === null ? "" : ` OFFSET ${bound ? "$2" : String(offset)}`;
            const bounds = ties
              ? `${skip} FETCH FIRST ${bound ? "$1" : count} ROWS WITH TIES`
              : ` LIMIT ${count}${skip}`;
            const inner = `SELECT g.id, g.name, ${select} ${from}`;
            let sql = `${inner} ${ORDERS[order]}${bounds}`;
            let compare: Parameters<typeof check>[2] = ties ? { open: inner, size: null } : "exact";
            if (ties && above !== "none") compare = "exact";
            if (above === "value order") {
              sql = `SELECT * FROM (${inner}) AS q ORDER BY v0::text DESC NULLS LAST, id LIMIT ${count}${skip}`;
              compare = "exact";
            } else if (order === "none") {
              const size = Math.max(0, Math.min(limit, PARENTS - (offset ?? 0)));
              compare = { open: inner, size };
              if (where !== "") {
                const all = (await postgres(`SELECT count(*)::int AS n FROM g ${where}`))[0]?.n;
                compare = {
                  open: inner,
                  size: Math.max(0, Math.min(limit, Number(all) - (offset ?? 0))),
                };
              }
            } else if (above === "value filter")
              sql = `SELECT * FROM (${sql}) AS q WHERE v0 IS NOT NULL ORDER BY id`;
            else if (above === "window")
              sql = `SELECT id, v0, row_number() OVER (ORDER BY id DESC) AS n FROM (${sql}) AS q ORDER BY id`;
            else if (above === "aggregate")
              sql = `SELECT count(*)::int AS n, count(v0)::int AS m, min(id) AS a FROM (${sql}) AS q`;
            else if (above === "distinct")
              sql = `SELECT DISTINCT * FROM (SELECT g.v, ${select} ${from}) AS q ORDER BY 1, 2 LIMIT ${count}${skip}`;
            // PostgreSQL has no equality for json, so none of these forms can hold one.
            const hasJson = values.some(({ kind }) => kind === "json" || kind === "nested");
            if (above === "distinct" && order !== "none" && (hasJson || values.length > 1)) return;
            if (above === "value order" && values[0]?.kind === "sum") return;

            if (above === "none") {
              if (order === "none") reach.reach("limit without order");
              if (order === "nullsFirst" || order === "ties")
                reach.reach("order with ties and null keys");
              if (ties) reach.reach("with ties");
              for (const { kind, relation, key } of values) {
                if (kind === "nested") reach.reach("nested values");
                if (kind === "lateral") reach.reach("lateral");
                if (kind === "parent") reach.reach("left join on a unique key");
                if (kind === "exists") reach.reach("exists");
                if (kind === "parent" || kind === "one" || limit < 17) continue;
                if (relation === "<") reach.reach("correlated by an inequality");
                if (relation === "null-safe" && (key === "bigint" || key === "text"))
                  reach.reach("null key matched by a null-safe equality");
                if (key === "bigint" || key === "text") reach.reach("duplicate parent keys");
              }
              if (values.length > 1) reach.reach("several values");
            } else if (order !== "none" || above === "value order")
              reach.reach(
                (
                  {
                    "value order": "ordered by the value",
                    "value filter": "filtered by the value",
                    window: "window above",
                    aggregate: "aggregate above",
                    distinct: "distinct above",
                  } as const
                )[above],
              );
            if (offset !== null && offset > 0) reach.reach("offset");
            if (offset === 400) reach.reach("offset past the end");
            if (limit === 0) reach.reach("limit 0");
            if (bound) reach.reach("bounds as parameters");

            await check(sql, params, compare, tight);
            const profile = core.lastProfile;
            const plan = planOf(sql);
            for (const rel of plan) {
              const read = profile?.operators.find((op) => op.relId === rel.id)?.rowsOut ?? 0;
              if (rel.op === "keyLookup" && rel.nullArrayReadsAll === true) {
                reach.reach("a page's keys reached an index");
                if (tight && read >= CHILDREN) reach.reach("more keys than a slot holds");
              }
              if (rel.op !== "scan" || rel.filter === null) continue;
              if (
                !JSON.stringify(rel.filter, (_, inner: unknown) =>
                  typeof inner === "bigint" ? 0 : inner,
                ).includes("array_any")
              )
                continue;
              reach.reach("a page's keys reached a scan");
              if (tight && limit === 240 && read >= CHILDREN)
                reach.reach("more keys than a slot holds");
            }
          },
        ),
        { seed, numRuns: 220 },
      );
      reach.assertReached();
    },
  );

  // What must keep the LIMIT where it is: rows that a filter or an inner join drops below it, and
  // rows that a join repeats.
  it.each(seedsFor("next-page-first-row-count", [0x9a81, 0x9a82]))(
    "keeps a page above what changes the row count (seed %i)",
    { timeout: 60_000 },
    async (seed) => {
      const reach = createReach<State>("page first row count", ROW_COUNT);
      await fc.assert(
        fc.asyncProperty(
          fc.record({
            below: fc.constantFrom(...ROW_COUNT),
            value,
            ordered: fc.boolean(),
            limit: fc.constantFrom(1, 5, 30, 90),
            offset: fc.constantFrom(0, 0, 4, 60),
          }),
          async ({ below, value: drawn, ordered, limit, offset }) => {
            reach.beginHistory();
            reach.reach(below);
            const { select, from } = compile(0, drawn);
            const table = drawn.indexed ? "ti" : "t";
            const all =
              below === "a filter on the value under the page"
                ? `SELECT id, 0 AS m, v0 FROM
                     (SELECT g.id, ${select} AS v0, (SELECT count(*) FROM ${table} AS t9 WHERE t9.grp = g.id) AS n FROM g${from}) AS q
                   WHERE n % 2 = 0`
                : below === "a join with several matches under the page"
                  ? `SELECT g.id, m.id AS m, ${select} AS v0 FROM g LEFT JOIN ${table} AS m ON m.grp = g.id${from}`
                  : `SELECT g.id, m.id AS m, ${select} AS v0 FROM g JOIN ${table} AS m ON m.id = g.id * 8${from}`;
            const sql = `${all}${ordered ? " ORDER BY id" : ""} LIMIT ${String(limit)} OFFSET ${String(offset)}`;
            const rows = await engine(sql);
            const every = await postgres(all);
            expect(rows.length, sql).toBe(Math.max(0, Math.min(limit, every.length - offset)));
            // PostgreSQL leaves the order of one parent's rows open; their parents are decided.
            if (ordered)
              expect(
                rows.map((row) => row.id),
                sql,
              ).toEqual((await postgres(sql)).map((row) => row.id));
            const known = new Set(cells(every));
            const returned = cells(rows);
            expect(new Set(returned).size, sql).toBe(returned.length);
            for (const row of returned) expect(known.has(row), `${sql}: ${row}`).toBe(true);
          },
        ),
        { seed, numRuns: 60 },
      );
      reach.assertReached();
    },
  );

  // PostgreSQL computes a cheap select list before it sorts, so an outer expression that raises for
  // any parent fails the statement, also for one OFFSET skips or LIMIT cuts.
  it.each(seedsFor("next-page-first-raising", [0x9aa1]))(
    "raises what a skipped row's own expressions raise (seed %i)",
    { timeout: 60_000 },
    async (seed) => {
      const reach = createReach<State>("page first raising", RAISING);
      await fc.assert(
        fc.asyncProperty(
          fc.record({
            // Half of them name no parent.
            zero: fc.integer({ min: 1, max: 2 * PARENTS }),
            value: value.filter(({ kind }) => kind !== "one"),
            limit: fc.constantFrom(1, 5, 30),
            offset: fc.constantFrom(null, 0, 40, 200),
          }),
          async ({ zero, value: drawn, limit, offset }) => {
            reach.beginHistory();
            const { select, from } = compile(0, drawn);
            const skip = offset === null ? "" : ` OFFSET ${String(offset)}`;
            const sql = `SELECT g.id, 1000 / (g.id - ${String(zero)}) AS q, ${select} AS v0
               FROM g${from} ORDER BY g.name DESC, g.id LIMIT ${String(limit)}${skip}`;
            const expected = await outcome(postgres(sql));
            const actual = await outcome(engine(sql));
            expect(typeof actual === "string" ? actual : cells(actual), sql).toEqual(
              typeof expected === "string" ? expected : cells(expected),
            );
            reach.reach(
              expected === "22012"
                ? "a parent's expression raises"
                : "no parent's expression raises",
            );
          },
        ),
        { seed, numRuns: 40 },
      );
      reach.assertReached();
    },
  );

  it.each(seedsFor("next-page-first-cardinality", [0x9a71, 0x9a72]))(
    "raises 21000 for a returned row only (seed %i)",
    { timeout: 60_000 },
    async (seed) => {
      const reach = createReach<State>("page first cardinality", CARDINALITY);
      await fc.assert(
        fc.asyncProperty(
          fc.record({
            // Children up to here: most parents have one, some two.
            last: fc.integer({ min: 200, max: 420 }),
            order: fc.constantFrom("ORDER BY g.name DESC, g.id", "ORDER BY g.id"),
            limit: fc.constantFrom(1, 2, 5, 30),
            offset: fc.constantFrom(0, 0, 1, 7, 100),
            indexed: fc.boolean(),
          }),
          async ({ last, order, limit, offset, indexed }) => {
            reach.beginHistory();
            const of = (value: string) =>
              `SELECT g.id, (SELECT ${value} FROM ${indexed ? "ti" : "t"} AS t
                 WHERE t.grp = g.id AND t.id <= ${String(last)}) AS v
               FROM g ${order} LIMIT ${String(limit)} OFFSET ${String(offset)}`;
            const returned = await postgres(of("count(*)::int"));
            const actual = await outcome(engine(of("t.val")));
            if (returned.some((row) => Number(row.v) > 1)) {
              reach.reach("a returned row's subquery has two rows");
              expect(await outcome(postgres(of("t.val"))), of("t.val")).toBe("21000");
              expect(actual, of("t.val")).toBe("21000");
              return;
            }
            expect(typeof actual === "string" ? actual : cells(actual), of("t.val")).toEqual(
              cells(await postgres(of("max(t.val)"))),
            );
            const skipped = await postgres(
              `SELECT count(*)::int AS n FROM (SELECT g.id FROM g ${order} LIMIT ${String(offset)}) AS s
               WHERE (SELECT count(*) FROM t WHERE t.grp = s.id AND t.id <= ${String(last)}) > 1`,
            );
            if (Number(skipped[0]?.n) > 0)
              reach.reach("only a skipped row's subquery has two rows");
          },
        ),
        { seed, numRuns: 80 },
      );
      reach.assertReached();
    },
  );
});

describe("a live page", () => {
  it.each(seedsFor("next-page-first-live", [0x9a91]))(
    "follows writes to every table its subqueries read (seed %i)",
    { timeout: 60_000 },
    async (seed) => {
      const random = mulberry32(seed);
      const below = (n: number) => Math.floor(random() * n);
      const owner = await publicOwner();
      const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
      const both = async (sql: string) => {
        await pg.exec(sql);
        await db.execute(sql);
      };
      try {
        await both("CREATE TABLE lp(id INT PRIMARY KEY, name TEXT)");
        await both("CREATE TABLE lt(id INT PRIMARY KEY, pid INT, v INT)");
        await both("CREATE TABLE lc(id INT PRIMARY KEY, tid INT)");
        await both("CREATE INDEX lt_pid ON lt(pid)");
        await both("INSERT INTO lp SELECT i, 'p' || i % 7 FROM generate_series(1, 40) AS x(i)");
        await both("INSERT INTO lt SELECT i, i % 40, i % 5 FROM generate_series(1, 200) AS x(i)");
        await both("INSERT INTO lc SELECT i, i % 200 FROM generate_series(1, 300) AS x(i)");
        const sql = `SELECT lp.id, (SELECT count(*)::int FROM lt WHERE lt.pid = lp.id) AS n,
            (SELECT coalesce(json_agg(a), '[]') FROM (SELECT lt.id, lt.v,
               (SELECT count(*)::int FROM lc WHERE lc.tid = lt.id) AS m
             FROM lt WHERE lt.pid = lp.id ORDER BY lt.id) AS a) AS items
          FROM lp ORDER BY lp.name, lp.id LIMIT 12`;
        const live = db.liveQuery<Record<string, unknown>>(sql);
        const stop = live.subscribe(() => undefined);
        const seen = () => {
          const snapshot = live.getSnapshot();
          if (snapshot.status === "error") throw snapshot.error;
          return snapshot.status === "ready" ? cells(snapshot.rows) : null;
        };
        let next = 1_000;
        for (let step = 0; step < 40; step++) {
          if (step > 0) {
            next++;
            const parent = String(1 + below(40)),
              child = String(1 + below(200));
            await both(
              [
                `INSERT INTO lt VALUES (${String(next)}, ${parent}, ${String(below(9))})`,
                `UPDATE lt SET pid = ${parent} WHERE id = ${child}`,
                `DELETE FROM lt WHERE id = ${child}`,
                `INSERT INTO lc VALUES (${String(next)}, ${child})`,
                `DELETE FROM lc WHERE tid = ${child}`,
                `UPDATE lp SET name = 'p${String(below(9))}' WHERE id = ${parent}`,
              ][below(6)] ?? "",
            );
          }
          const expected = cells(await postgres(sql));
          await vi.waitFor(() => {
            expect(seen(), `step ${String(step)}`).toEqual(expected);
          }, 5_000);
        }
        stop();
        await live.close();
      } finally {
        await db.close();
        await owner.close();
      }
    },
  );
});

describe("a page under memory pressure", () => {
  // The first list is on the build side's way, the second on the probe side: an aggregation that
  // runs out of memory is cut and goes on in another phase, whose scans read the slots again.
  it("keeps its keys across the phases of its aggregations", { timeout: 60_000 }, async () => {
    const store = await new StorageCore().open();
    try {
      for (const statement of [
        "CREATE TABLE pp(id INT PRIMARY KEY, name TEXT)",
        "INSERT INTO pp SELECT i, 'p' || i * 7 % 50 FROM generate_series(1, 200) AS x(i)",
        "CREATE TABLE pc(id INT PRIMARY KEY, pid INT, pad TEXT)",
        "INSERT INTO pc SELECT i, i % 200, repeat(chr(97 + i % 26), 6000) FROM generate_series(1, 6000) AS x(i)",
        "CREATE INDEX pc_pid ON pc(pid)",
      ]) {
        await pg.exec(statement);
        await store.execute(statement);
      }
      const list = (test: string) =>
        `(SELECT coalesce(json_agg(a), '[]') FROM
           (SELECT pc.id, pc.pad FROM pc WHERE pc.pid = pp.id AND ${test} ORDER BY pc.id) AS a)`;
      const sql = `SELECT pp.id, ${list("pc.id > 0")} AS a, ${list("pc.id % 2 = 0")} AS b,
           (SELECT count(*)::int FROM pc WHERE pc.pid = pp.id) AS n
         FROM pp ORDER BY pp.name, pp.id LIMIT 60 OFFSET 3`;
      const expected = cells(await postgres(sql));
      const resumed = vi.spyOn(JsonPhaseOperator.prototype, "resume");
      let phases = 0;
      for (const mib of [60, 64, 96]) {
        resumed.mockClear();
        const governor = new Governor(mib * 1024 * 1024);
        const result = await store.execute(sql, [], undefined, governor);
        if (!("batches" in result)) throw new Error("no rows");
        expect(cells(oracleRows(result)), `${String(mib)} MiB`).toEqual(expected);
        expect(governor.usedBytes).toBe(0);
        phases += resumed.mock.calls.length;
      }
      resumed.mockRestore();
      expect(phases).toBeGreaterThan(0);
      expect(store.spill.bytesInUse).toBe(0);
    } finally {
      await store.close();
    }
  });
});

describe("the work of a page", () => {
  /** Rows each read of a child table produced for `sql`. */
  async function childReads(sql: string): Promise<number[]> {
    const plan = planOf(sql);
    await engine(sql);
    const catalog = core.harness.path.catalog;
    return plan.flatMap((rel) => {
      if (rel.op !== "scan" && rel.op !== "keyLookup" && rel.op !== "indexRange") return [];
      if (catalog.table(rel.tableId)?.name === "g") return [];
      return [core.lastProfile?.operators.find((op) => op.relId === rel.id)?.rowsOut ?? 0];
    });
  }
  const json = (sql: string) => `(SELECT coalesce(json_agg(a), '[]') FROM (${sql}) AS a)`;

  // Each parent has five children by `grp`, so ten parents read fifty of 1,500.
  for (const t of ["t", "ti"])
    it.each([
      ["a count", `SELECT g.id, (SELECT count(*) FROM ${t} WHERE ${t}.grp = g.id) FROM g LIMIT 10`],
      [
        "a page behind an OFFSET",
        `SELECT g.id, (SELECT sum(val) FROM ${t} WHERE ${t}.grp = g.id) FROM g ORDER BY g.name, g.id LIMIT 10 OFFSET 20`,
      ],
      [
        "a json list",
        `SELECT g.id, ${json(`SELECT x.id FROM ${t} AS x WHERE x.grp = g.id ORDER BY x.id`)} FROM g ORDER BY g.id LIMIT 10`,
      ],
      [
        "several values and a LATERAL",
        `SELECT g.id, (SELECT count(*) FROM ${t} WHERE ${t}.grp = g.id), (SELECT max(${t}.val) FROM ${t} WHERE ${t}.grp = g.id), l.n
         FROM g LEFT JOIN LATERAL (SELECT count(*) AS n FROM ${t} WHERE ${t}.grp = g.id) AS l ON true
         WHERE g.v < 5 ORDER BY g.name DESC, g.id LIMIT 10`,
      ],
      [
        "the latest child",
        `SELECT g.id, (SELECT x.val FROM ${t} AS x WHERE x.grp = g.id ORDER BY x.id DESC LIMIT 1) FROM g ORDER BY g.id LIMIT 10`,
      ],
      ["EXISTS", `SELECT g.id, EXISTS (SELECT 1 FROM ${t} WHERE ${t}.grp = g.id) FROM g LIMIT 10`],
    ])(`reads the page's children only: %s over ${t}`, async (_, sql) => {
      const reads = await childReads(sql);
      expect(reads.length).toBeGreaterThan(0);
      expect(Math.max(...reads), sql).toBeLessThanOrEqual(50);
    });

  it("reads only the page's rows at both levels of nested lists", async () => {
    const reads = await childReads(
      `SELECT g.id, ${json(
        `SELECT t.id, ${json("SELECT c.id FROM c WHERE c.tid = t.id ORDER BY c.id")} AS cs
         FROM t WHERE t.grp = g.id ORDER BY t.id`,
      )} FROM g LIMIT 10`,
    );
    // 50 rows of `t`, with one or two of `c` each; `t` is read twice (rows and keys).
    expect(reads).toHaveLength(3);
    expect(Math.max(...reads)).toBeLessThanOrEqual(120);
  });

  it("joins an inequality for the page's parents only", async () => {
    const sql = "SELECT g.id, (SELECT count(*) FROM t WHERE t.grp < g.id) FROM g LIMIT 10";
    const plan = planOf(sql);
    await engine(sql);
    const inner = plan.find((rel) => rel.op === "join" && rel.kind === "inner");
    const joined = core.lastProfile?.operators.find((op) => op.relId === inner?.id)?.rowsOut;
    // Below ten parents' `grp < id`; every parent would join 170,000 pairs.
    expect(joined).toBeGreaterThan(0);
    expect(joined).toBeLessThan(10 * 60);
  });

  it("looks up a unique parent's rows by the page's keys", async () => {
    const reads = await childReads(
      "SELECT c.id, t.val FROM c LEFT JOIN t ON t.id = c.tid ORDER BY c.id DESC LIMIT 10",
    );
    expect(Math.min(...reads)).toBeLessThanOrEqual(10);
  });

  it("switches an inner indexRange to a keyLookup by the page's keys", async () => {
    const local = await new StorageCore().open();
    try {
      for (const table of ["pf_u", "pf_o", "pf_comp"])
        await pg.exec(`DROP TABLE IF EXISTS ${table}`);
      const execBoth = async (sql: string) => {
        await pg.exec(sql);
        await local.execute(sql);
      };
      await execBoth("CREATE TABLE pf_u (id INT PRIMARY KEY, grp INT, name TEXT NOT NULL)");
      await execBoth(
        "CREATE TABLE pf_o (id INT PRIMARY KEY, user_id INT NOT NULL, status TEXT NOT NULL, created_at INT, amt INT NOT NULL)",
      );
      await execBoth("CREATE INDEX pf_o_status ON pf_o (status, created_at)");
      await execBoth("CREATE INDEX pf_o_user ON pf_o (user_id)");
      await execBoth(
        "CREATE TABLE pf_comp (id INT PRIMARY KEY, user_id INT NOT NULL, status TEXT NOT NULL, amt INT NOT NULL)",
      );
      await execBoth("CREATE INDEX pf_comp_status_user ON pf_comp (status, user_id)");

      await execBoth(
        "INSERT INTO pf_u SELECT g, CASE WHEN g % 50 = 0 THEN NULL ELSE g END, 'u' || g FROM generate_series(1, 2500) AS s(g)",
      );
      await execBoth(
        "INSERT INTO pf_o SELECT g, (g % 2500) + 1, CASE WHEN g % 3 = 0 THEN 'paid' ELSE 'open' END, CASE WHEN g % 11 = 0 THEN NULL ELSE g END, g % 100 FROM generate_series(1, 10000) AS s(g)",
      );
      await execBoth(
        "INSERT INTO pf_comp SELECT g, (g % 2500) + 1, CASE WHEN g % 3 = 0 THEN 'paid' ELSE 'open' END, g % 100 FROM generate_series(1, 10000) AS s(g)",
      );
      local.useStoredStatistics();

      const same = async (sql: string, params: readonly ParameterValue[] = []) => {
        const res = await local.execute(sql, params);
        if (!("batches" in res)) throw new Error("Expected rows");
        const got = oracleRows(res);
        const expected = (await pg.query<Record<string, unknown>>(sql, [...params])).rows;
        expect(cells(got), sql).toEqual(cells(expected));
      };
      const scanOps = (sql: string) => {
        const lowered = local.lowerer.lower(sql, local.context());
        if (lowered.kind !== "query") throw new Error("Expected query");
        checkPlan(lowered.plan, local.harness.path.catalog);
        const out: Rel[] = [];
        const walk = (rel: Rel) => {
          out.push(rel);
          if ("input" in rel) walk(rel.input);
          if ("left" in rel) {
            walk(rel.left);
            walk(rel.right);
          }
          if ("inputs" in rel) for (const c of rel.inputs) walk(c);
        };
        walk(lowered.plan.root);
        return out;
      };

      // Low-cardinality status indexRange switches to user_id keyLookup for the 20-row page.
      const filteredSql =
        "SELECT u.id, (SELECT count(*) FROM pf_o o WHERE o.user_id = u.id AND o.status = 'paid' AND o.created_at IS NOT NULL) AS n FROM pf_u u ORDER BY u.id LIMIT 20";
      const plan1 = scanOps(filteredSql);
      const lookup1 = plan1.find((r) => r.op === "keyLookup" && r.nullArrayReadsAll === true);
      expect(lookup1, "expected page-first keyLookup on pf_o_user").toBeDefined();
      await same(filteredSql);
      const rowsRead1 =
        local.lastProfile?.operators.find((op) => op.relId === lookup1?.id)?.rowsOut ?? Infinity;
      expect(rowsRead1).toBeLessThanOrEqual(120);

      // Nullable column on the replaced index: status='paid' AND created_at >= 10 excludes NULL created_at.
      await same(
        "SELECT u.id, (SELECT count(*) FROM pf_o o WHERE o.user_id = u.id AND o.status = 'paid' AND o.created_at >= 10) AS n FROM pf_u u ORDER BY u.id LIMIT 25",
      );
      // Multi-value IN keyLookup rewritten by #restrictIndex must keep every IN value, not only the first.
      const inSql =
        "SELECT u.id, (SELECT count(*) FROM pf_o o WHERE o.user_id = u.id AND o.status IN ('never_matches', 'paid') AND o.created_at IS NOT NULL) AS n FROM pf_u u ORDER BY u.id LIMIT 20";
      const planIn = scanOps(inSql);
      expect(
        planIn.some((r) => r.op === "keyLookup" && r.nullArrayReadsAll === true),
        "expected IN keyLookup rewritten to page-first array lookup",
      ).toBe(true);
      await same(inSql);
      // Composite index (status, user_id): combines prefix 'paid' with page's user_id key slot.
      const compSql =
        "SELECT u.id, (SELECT count(*) FROM pf_comp o WHERE o.user_id = u.id AND o.status = 'paid') AS n FROM pf_u u ORDER BY u.id LIMIT 20";
      const planComp = scanOps(compSql);
      const lookupComp = planComp.find(
        (r) => r.op === "keyLookup" && r.nullArrayReadsAll === true && r.keys.length === 1,
      );
      expect(lookupComp, "expected composite prefix + arrayKeys lookup").toBeDefined();
      await same(compSql);
      // Parameterized status (including NULL), NULL outer correlation keys, LIMIT 0, and empty inner table.
      await same(
        "SELECT u.id, (SELECT count(*) FROM pf_o o WHERE o.user_id = u.grp AND o.status = $1 AND o.created_at IS NOT NULL) AS n FROM pf_u u ORDER BY u.id LIMIT 60",
        ["paid"],
      );
      await same(
        "SELECT u.id, (SELECT count(*) FROM pf_o o WHERE o.user_id = u.grp AND o.status = $1 AND o.created_at IS NOT NULL) AS n FROM pf_u u ORDER BY u.id LIMIT 20",
        [null],
      );
      await same(
        "SELECT u.id, (SELECT count(*) FROM pf_o o WHERE o.user_id = u.id AND o.status = 'paid' AND o.created_at IS NOT NULL) AS n FROM pf_u u ORDER BY u.id LIMIT 0",
      );
      // Fallback under a tight governor cap: nullArrayReadsAll reads all rows safely.
      const tightRes = await local.execute(compSql, [], undefined, new Governor(TIGHT_CAP));
      if (!("batches" in tightRes)) throw new Error("Expected rows");
      expect(cells(oracleRows(tightRes))).toEqual(
        cells((await pg.query<Record<string, unknown>>(compSql)).rows),
      );
      // A single-row unique point lookup must stay on the primary key rather than widening to 20 keys.
      const pointSql =
        "SELECT u.id, (SELECT count(*) FROM pf_o o WHERE o.user_id = u.id AND o.id = 42) AS n FROM pf_u u ORDER BY u.id LIMIT 20";
      const planPoint = scanOps(pointSql);
      expect(
        planPoint.some((r) => r.op === "keyLookup" && r.nullArrayReadsAll === true),
        "unique point lookup should not switch to page-key array lookup",
      ).toBe(false);
      await same(pointSql);

      // Skewed distribution: user 1 owns most rows (exceeding lookupLimits.rows) while
      // status = 'rare' (0.3%) and status = 'mid' (2%) are selective. Bounded fallbackRange
      // reads only the matching status rows instead of falling back to a full scan of all rows.
      await execBoth("DELETE FROM pf_o");
      await execBoth(
        `INSERT INTO pf_o SELECT g,
           CASE WHEN g <= 16000 THEN 1 ELSE (g % 2500) + 1 END,
           CASE WHEN g % 333 = 0 THEN 'rare' WHEN g % 50 = 0 THEN 'mid' ELSE 'common' END,
           g, g % 100
         FROM generate_series(1, 20000) AS s(g)`,
      );
      await pg.exec("ANALYZE pf_u; ANALYZE pf_o");
      const skewRareSql =
        "SELECT u.id, (SELECT count(*) FROM pf_o o WHERE o.user_id = u.id AND o.status = 'rare' AND o.created_at IS NOT NULL) AS n FROM pf_u u ORDER BY u.id LIMIT 20";
      const planSkew = scanOps(skewRareSql);
      const lookupSkew = planSkew.find(
        (r) =>
          r.op === "keyLookup" && r.nullArrayReadsAll === true && r.fallbackRange !== undefined,
      );
      expect(lookupSkew, "expected keyLookup with fallbackRange").toBeDefined();
      await same(skewRareSql);
      const skewRowsRead =
        local.lastProfile?.operators.find((op) => op.relId === lookupSkew?.id)?.rowsOut ?? Infinity;
      expect(skewRowsRead).toBeLessThanOrEqual(70);

      // S7: middling 2% filter (400 rows on 20,000, exceeding lookupLimits.rows but within
      // fallbackRangeLimit = liveRows / 16 = 1,250) stays on fallbackRange instead of a full scan.
      const skewMidSql =
        "SELECT u.id, (SELECT count(*) FROM pf_o o WHERE o.user_id = u.id AND o.status = 'mid' AND o.created_at IS NOT NULL) AS n FROM pf_u u ORDER BY u.id LIMIT 20";
      const planMid = scanOps(skewMidSql);
      const lookupMid = planMid.find(
        (r) =>
          r.op === "keyLookup" && r.nullArrayReadsAll === true && r.fallbackRange !== undefined,
      );
      expect(lookupMid, "expected fallbackRange on 2% mid filter").toBeDefined();
      await same(skewMidSql);
      const midRowsRead =
        local.lastProfile?.operators.find((op) => op.relId === lookupMid?.id)?.rowsOut ?? Infinity;
      expect(midRowsRead).toBeLessThanOrEqual(500);

      // Inclusive upper bound in fallbackRange (kills q3-fallback-upper-exclusive): row 666 has
      // status='rare' and created_at=666, so <= 666 must include it.
      await same(
        "SELECT u.id, (SELECT count(*) FROM pf_o o WHERE o.user_id = u.id AND o.status = 'rare' AND o.created_at <= 666) AS n FROM pf_u u ORDER BY u.id LIMIT 20",
      );

      // Many-keys path (LIMIT 400 > lookupLimits.keys) uses fallbackRange before scanning all
      // 20,000 rows (kills q3-many-keys-path-no-fallback).
      const manyKeysSql =
        "SELECT u.id, (SELECT count(*) FROM pf_o o WHERE o.user_id = u.id AND o.status = 'rare' AND o.created_at IS NOT NULL) AS n FROM pf_u u ORDER BY u.id LIMIT 400";
      const planMany = scanOps(manyKeysSql);
      const lookupMany = planMany.find(
        (r) =>
          r.op === "keyLookup" && r.nullArrayReadsAll === true && r.fallbackRange !== undefined,
      );
      expect(lookupMany, "expected fallbackRange on many-keys path").toBeDefined();
      await same(manyKeysSql);
      const manyRowsRead =
        local.lastProfile?.operators.find((op) => op.relId === lookupMany?.id)?.rowsOut ?? Infinity;
      expect(manyRowsRead).toBeLessThanOrEqual(70);

      // Key-slot overflow path (wide keys under tight cap) uses fallbackRange before scanning all
      // rows (kills q3-key-overflow-path-no-fallback).
      await pg.exec("DROP TABLE IF EXISTS pf_wu; DROP TABLE IF EXISTS pf_wo");
      await execBoth("CREATE TABLE pf_wu (id INT PRIMARY KEY, w TEXT NOT NULL)");
      await execBoth(
        "CREATE TABLE pf_wo (id INT PRIMARY KEY, w TEXT NOT NULL, status TEXT NOT NULL, created_at INT)",
      );
      await execBoth("CREATE INDEX pf_wo_w ON pf_wo (w)");
      await execBoth("CREATE INDEX pf_wo_status ON pf_wo (status, created_at)");
      await execBoth(
        "INSERT INTO pf_wu SELECT g, repeat('w', 300) || g FROM generate_series(1, 300) AS s(g)",
      );
      await execBoth(
        `INSERT INTO pf_wo SELECT g, repeat('w', 300) || ((g % 300) + 1),
           CASE WHEN g % 333 = 0 THEN 'rare' ELSE 'common' END, g
         FROM generate_series(1, 1500) AS s(g)`,
      );
      const wideOverflowSql =
        "SELECT u.id, (SELECT count(*) FROM pf_wo o WHERE o.w = u.w AND o.status = 'rare' AND o.created_at IS NOT NULL) AS n FROM pf_wu u ORDER BY u.id LIMIT 240";
      const planWide = scanOps(wideOverflowSql);
      const lookupWide = planWide.find(
        (r) =>
          r.op === "keyLookup" && r.nullArrayReadsAll === true && r.fallbackRange !== undefined,
      );
      expect(lookupWide, "expected fallbackRange on wide key overflow").toBeDefined();
      const wideRes = await local.execute(wideOverflowSql, [], undefined, new Governor(TIGHT_CAP));
      if (!("batches" in wideRes)) throw new Error("Expected rows");
      expect(cells(oracleRows(wideRes))).toEqual(
        cells((await pg.query<Record<string, unknown>>(wideOverflowSql)).rows),
      );
      const wideRowsRead =
        local.lastProfile?.operators.find((op) => op.relId === lookupWide?.id)?.rowsOut ?? Infinity;
      expect(wideRowsRead).toBeLessThanOrEqual(20);
      await pg.exec("DROP TABLE IF EXISTS pf_wu; DROP TABLE IF EXISTS pf_wo");

      // Both skewed user_id AND broad status='common' (> fallbackRangeLimit) must stop probing
      // the fallback index at its cap and fall through to table scan (kills q3-fallback-cap-dropped).
      {
        const commonSql =
          "SELECT u.id, (SELECT count(*) FROM pf_o o WHERE o.user_id = u.id AND o.status = 'common' AND o.created_at IS NOT NULL) AS n FROM pf_u u ORDER BY u.id LIMIT 20";
        let fbNextCalls = 0;
        let fbReadEntries = 0;
        // eslint-disable-next-line @typescript-eslint/unbound-method -- spy preserves receiver
        const origPlanRange = ViewIndex.prototype.planRange;
        const statusIdxId = local.harness.path.catalog
          .tableByName("pf_o")
          ?.indexes.find((ix) => ix.name === "pf_o_status")?.id;
        const spy = vi.spyOn(ViewIndex.prototype, "planRange").mockImplementation(function (
          this: ViewIndex,
          range,
          direction,
        ) {
          const plan = origPlanRange.call(this, range, direction);
          if (this.def.id !== statusIdxId) return plan;
          return {
            minimumBytes: plan.minimumBytes,
            open(options) {
              const cursor = plan.open(options);
              return {
                async next(out) {
                  fbNextCalls++;
                  const n = await cursor.next(out);
                  fbReadEntries += n;
                  return n;
                },
                skip: (n) => cursor.skip(n),
                close: () => cursor.close(),
              };
            },
          };
        });
        try {
          await same(commonSql);
          expect(fbNextCalls).toBeGreaterThan(0);
          // fallbackRangeLimit on 20,000 rows is 1,250; must NOT read all ~19,500 'common' rows.
          expect(fbReadEntries).toBeLessThanOrEqual(2_500);
        } finally {
          spy.mockRestore();
        }
      }

      // With known column statistics (stored row groups with integer min/max range), a selective
      // high-cardinality code indexRange must stay on pf_st_code rather than being replaced by
      // pf_st_user (kills q3-stats-guard-dropped).
      await pg.exec("DROP TABLE IF EXISTS pf_st");
      await execBoth(
        "CREATE TABLE pf_st (id INT PRIMARY KEY, user_id INT NOT NULL, code INT NOT NULL, created_at INT)",
      );
      await execBoth("CREATE INDEX pf_st_user ON pf_st (user_id)");
      await execBoth("CREATE INDEX pf_st_code ON pf_st (code, created_at)");
      await execBoth(
        "INSERT INTO pf_st SELECT g, (g % 300) + 1, (g % 2000) + 1, g FROM generate_series(1, 5000) AS s(g)",
      );
      // Parameterized fallbackRange inside a page-first sharedPlan attempt whose parameter slots
      // are remapped from outer $2/$3 (slots 1, 2) -> attempt slots 0, 1
      // (kills q3-fallback-params-not-remapped).
      const attemptParamSql = `SELECT $1::int AS tag, top.sid, top.oid FROM (
        SELECT s.id AS sid, o.id AS oid
        FROM pf_st s
        JOIN pf_o o ON o.user_id = s.id AND o.status = $2 AND o.created_at <= $3
        ORDER BY s.id, o.id
        LIMIT 5
      ) top`;
      const attemptLowered = local.lowerer.lower(attemptParamSql, local.context());
      if (attemptLowered.kind !== "query") throw new Error("Expected query");
      const attemptPlan = attemptLowered.plan;
      expect(
        (attemptPlan.sharedPlans ?? []).some((sp) => {
          let found = false;
          const walk = (rel: Rel): void => {
            if (rel.op === "keyLookup" && rel.fallbackRange !== undefined) found = true;
            if ("input" in rel) walk(rel.input);
            if ("left" in rel) {
              walk(rel.left);
              walk(rel.right);
            }
            if ("inputs" in rel) for (const child of rel.inputs) walk(child);
            if (rel.op === "recursive") {
              walk(rel.base);
              walk(rel.step);
            }
          };
          walk(sp.plan);
          return found;
        }),
        "expected parameterized fallbackRange inside a sharedPlan attempt",
      ).toBe(true);
      await same(attemptParamSql, [7, "rare", 5000]);
      // The attempt must succeed via its remapped fallbackRange without falling back to the main page.
      let mainPageId: number | undefined;
      const findShared = (rel: Rel): void => {
        if ("shared" in rel && rel.op === "project") mainPageId = rel.input.id;
        if ("input" in rel) findShared(rel.input);
        if ("left" in rel) {
          findShared(rel.left);
          findShared(rel.right);
        }
        if ("inputs" in rel) for (const child of rel.inputs) findShared(child);
      };
      findShared(attemptPlan.root);
      expect(mainPageId).toBeDefined();
      const mainPageRan = local.lastProfile?.operators.some(
        ({ relId, batchesOut }) => relId === mainPageId && batchesOut > 0,
      );
      expect(mainPageRan, "expected sharedPlan attempt to succeed with remapped params").toBe(
        false,
      );
      await local.harness.path.recycleLog();
      const statsSql =
        "SELECT u.id, (SELECT count(*) FROM pf_st o WHERE o.user_id = u.id AND o.code = 1 AND o.created_at IS NOT NULL) AS n FROM pf_u u ORDER BY u.id LIMIT 5";
      const statsPlan = scanOps(statsSql);
      const stIdxId = local.harness.path.catalog
        .tableByName("pf_st")
        ?.indexes.find((ix) => ix.name === "pf_st_code")?.id;
      expect(
        statsPlan.some((r) => r.op === "indexRange" && r.indexId === stIdxId),
        "known selective index stats must keep indexRange instead of blind page-key override",
      ).toBe(true);
      await same(statsSql);
      await pg.exec("DROP TABLE IF EXISTS pf_st");

      // Skewed user_id with NULL status parameter returns 0 rows via fallbackRange.
      await same(
        "SELECT u.id, (SELECT count(*) FROM pf_o o WHERE o.user_id = u.id AND o.status = $1 AND o.created_at IS NOT NULL) AS n FROM pf_u u ORDER BY u.id LIMIT 20",
        [null],
      );

      await execBoth("DELETE FROM pf_o");
      await same(filteredSql);
    } finally {
      await local.close();
      for (const table of ["pf_u", "pf_o", "pf_comp", "pf_wu", "pf_wo", "pf_st"])
        await pg.exec(`DROP TABLE IF EXISTS ${table}`);
    }
  }, 60_000);

  it.each(seedsFor("next-page-first-skew", [0x9ab1, 0x9ab2]))(
    "matches PostgreSQL across generated skew, selectivity, limit, and stats combinations (seed %i)",
    { timeout: 120_000 },
    async (seed) => {
      const reach = createReach<string>("page first skew", PAGE_FIRST_SKEW_REACH);
      const local = await new StorageCore().open();
      const tables = ["pfs_u", "pfs_even", "pfs_skew", "pfs_even_s", "pfs_skew_s"] as const;
      try {
        for (const table of tables) await pg.exec(`DROP TABLE IF EXISTS ${table}`);
        const execBoth = async (sql: string) => {
          await pg.exec(sql);
          await local.execute(sql);
        };
        await execBoth("CREATE TABLE pfs_u (id INT PRIMARY KEY, name TEXT NOT NULL)");
        await execBoth("INSERT INTO pfs_u SELECT g, 'u' || g FROM generate_series(1, 500) AS s(g)");
        const makeChild = async (name: string, skewed: boolean) => {
          await execBoth(
            `CREATE TABLE ${name} (id INT PRIMARY KEY, user_id INT NOT NULL, status TEXT NOT NULL, created_at INT)`,
          );
          await execBoth(`CREATE INDEX ${name}_user ON ${name} (user_id)`);
          await execBoth(`CREATE INDEX ${name}_status ON ${name} (status, created_at)`);
          const userExpr = skewed
            ? "CASE WHEN g <= 3000 THEN 1 ELSE (g % 500) + 1 END"
            : "(g % 500) + 1";
          await execBoth(
            `INSERT INTO ${name} SELECT g, ${userExpr},
               CASE
                 WHEN g % 333 = 0 THEN 'r03'
                 WHEN g % 50 = 0 THEN 'r2'
                 WHEN g % 10 = 0 THEN 'r10'
                 WHEN g % 2 = 0 THEN 'r50'
                 ELSE 'other'
               END, g
             FROM generate_series(1, 4000) AS s(g)`,
          );
        };
        await makeChild("pfs_even_s", false);
        await makeChild("pfs_skew_s", true);
        await local.harness.path.recycleLog();
        await makeChild("pfs_even", false);
        await makeChild("pfs_skew", true);
        await pg.exec(
          "ANALYZE pfs_u; ANALYZE pfs_even; ANALYZE pfs_skew; ANALYZE pfs_even_s; ANALYZE pfs_skew_s",
        );
        local.useStoredStatistics();

        const skewCase = fc.record({
          skewed: fc.boolean(),
          rate: fc.constantFrom("0.3%", "2%", "10%", "50%"),
          limit: fc.constantFrom(5, 20, 260),
          withStats: fc.boolean(),
        });
        await fc.assert(
          fc.asyncProperty(skewCase, async ({ skewed, rate, limit, withStats }) => {
            reach.beginHistory();
            const table = `${skewed ? "pfs_skew" : "pfs_even"}${withStats ? "_s" : ""}`;
            const status = { "0.3%": "r03", "2%": "r2", "10%": "r10", "50%": "r50" }[rate];
            const sql = `SELECT u.id, (SELECT count(*) FROM ${table} o WHERE o.user_id = u.id AND o.status = '${status}' AND o.created_at IS NOT NULL) AS n FROM pfs_u u ORDER BY u.id LIMIT ${String(limit)}`;
            const res = await local.execute(sql);
            if (!("batches" in res)) throw new Error("Expected rows");
            const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
            expect(cells(oracleRows(res)), sql).toEqual(cells(expected));
            reach.reach(skewed ? "skewed keys" : "even keys");
            reach.reach(`rate ${rate}`);
            reach.reach(limit <= 20 ? "small limit" : "large limit");
            reach.reach(withStats ? "with stats" : "without stats");
            const plan = local.lowerer.lower(sql, local.context());
            if (plan.kind === "query") {
              const all = rels(plan.plan.root);
              const lk = all.find(
                (r) =>
                  r.op === "keyLookup" &&
                  r.nullArrayReadsAll === true &&
                  r.fallbackRange !== undefined,
              );
              if (lk !== undefined) {
                const rowsOut =
                  local.lastProfile?.operators.find((op) => op.relId === lk.id)?.rowsOut ?? 0;
                if (skewed && (rate === "0.3%" || rate === "2%") && rowsOut < 200)
                  reach.reach("fallback range used");
                if (skewed && rate === "50%" && rowsOut >= 1_500)
                  reach.reach("fell through to scan");
              }
            }
          }),
          { seed, numRuns: 45 },
        );
        reach.assertReached();
      } finally {
        await local.close();
        for (const table of tables) await pg.exec(`DROP TABLE IF EXISTS ${table}`);
      }
    },
  );

  it("streams multi-batch fallbackRange safely without grant RangeError or duplicate rows (R1, R5)", async () => {
    const local = await new StorageCore().open();
    const tables = ["pfb_u", "pfb_o"];
    try {
      for (const table of tables) await pg.exec(`DROP TABLE IF EXISTS ${table}`);
      const execBoth = async (sql: string) => {
        await pg.exec(sql);
        await local.execute(sql);
      };
      await execBoth("CREATE TABLE pfb_u (id INT PRIMARY KEY, k INT NOT NULL)");
      await execBoth(
        "CREATE TABLE pfb_o (id INT PRIMARY KEY, uk INT NOT NULL, st TEXT NOT NULL, at INT)",
      );
      await execBoth("CREATE INDEX pfb_o_uk ON pfb_o (uk)");
      await execBoth("CREATE INDEX pfb_o_st ON pfb_o (st, at)");
      await execBoth("INSERT INTO pfb_u SELECT g, g % 500 FROM generate_series(1, 500) AS s(g)");
      // 40,000 rows in 4 bulk batches (creates multiple index runs; fallbackRangeLimit = 40000/16 = 2500).
      // st = 'm' matches 2,400 rows (> BATCH_ROWS = 2,048, <= 2,500), exercising multi-batch streaming
      // AND stream.skip(count) AND mismatched index minimumBytes across pfb_o_uk vs pfb_o_st.
      for (let b = 0; b < 4; b++) {
        const lo = b * 10_000 + 1;
        const hi = (b + 1) * 10_000;
        await execBoth(
          `INSERT INTO pfb_o SELECT g,
             CASE WHEN g <= 30000 THEN 1 ELSE (g % 500) + 1 END,
             CASE WHEN (g - 1) % 100 < 6 THEN 'm' ELSE 'c' END,
             CASE WHEN g % 29 = 0 THEN NULL ELSE ((g * 7919) % 40000) END
           FROM generate_series(${String(lo)}, ${String(hi)}) AS s(g)`,
        );
      }
      const sql =
        "SELECT u.id, (SELECT count(*) FROM pfb_o o WHERE o.uk = u.id AND o.st = 'm' AND o.at IS NOT NULL) AS n FROM pfb_u u ORDER BY u.id LIMIT 20";
      const expected = cells((await pg.query<Record<string, unknown>>(sql)).rows);

      // 1. Multi-batch fallbackRange (> 2,048 rows) must stream all batches in a single index open
      // under normal memory (C7) AND skip/stream past batch 1 cleanly.
      const stIdxId = local.harness.path.catalog
        .tableByName("pfb_o")
        ?.indexes.find((ix) => ix.name === "pfb_o_st")?.id;
      // eslint-disable-next-line @typescript-eslint/unbound-method -- spy preserves receiver
      const origPlanRange = ViewIndex.prototype.planRange;
      {
        let stOpens = 0;
        const spy = vi.spyOn(ViewIndex.prototype, "planRange").mockImplementation(function (
          this: ViewIndex,
          range,
          direction,
        ) {
          const p = origPlanRange.call(this, range, direction);
          if (this.def.id !== stIdxId) return p;
          return {
            minimumBytes: p.minimumBytes,
            open(options) {
              stOpens++;
              return p.open(options);
            },
          };
        });
        try {
          for (let i = 0; i < 3; i++) {
            stOpens = 0;
            const gov = new Governor(256 << 20);
            const res = await local.execute(sql, [], undefined, gov);
            if (!("batches" in res)) throw new Error("Expected rows");
            expect(cells(oracleRows(res))).toEqual(expected);
            expect(stOpens).toBe(1);
            expect(gov.usedBytes).toBe(0);
          }
        } finally {
          spy.mockRestore();
        }
      }
      const plan = local.lowerer.lower(sql, local.context());
      if (plan.kind !== "query") throw new Error("Expected query");
      const lk = rels(plan.plan.root).find(
        (r) =>
          r.op === "keyLookup" && r.nullArrayReadsAll === true && r.fallbackRange !== undefined,
      );
      expect(lk, "expected fallbackRange on pfb_o_st").toBeDefined();
      const rowsOut = local.lastProfile?.operators.find((op) => op.relId === lk?.id)?.rowsOut ?? 0;
      expect(rowsOut).toBeGreaterThan(2048);
      expect(rowsOut).toBeLessThanOrEqual(2500);

      // 2. Fallback index with planned minimumBytes larger than keyGrant must admit extra room
      // cleanly (never throw RangeError) and still fall back cleanly to scan when governor refuses.
      {
        const spy = vi.spyOn(ViewIndex.prototype, "planRange").mockImplementation(function (
          this: ViewIndex,
          range,
          direction,
        ) {
          const p = origPlanRange.call(this, range, direction);
          if (this.def.id !== stIdxId) return p;
          return {
            minimumBytes: p.minimumBytes + 4 * 1024 * 1024,
            open(options) {
              if (options.budget.held - options.budget.allocated < p.minimumBytes + 4 * 1024 * 1024)
                throw new RangeError("Index range grant is smaller than the planned minimum");
              return p.open(options);
            },
          };
        });
        try {
          const gov = new Governor(256 << 20);
          const res = await local.execute(sql, [], undefined, gov);
          if (!("batches" in res)) throw new Error("Expected rows");
          expect(cells(oracleRows(res))).toEqual(expected);
          expect(gov.usedBytes).toBe(0);
        } finally {
          spy.mockRestore();
        }
      }

      // 3. When fallback-buffer is refused (tight memory), the 2-open continuation path opens and
      // skips cleanly (kills fallback-no-skip and fallback-stops-after-first-batch), and a refused
      // continuation-cursor open occurs BEFORE the first batch is delivered so scan never duplicates rows.
      {
        const gov = new Governor(256 << 20);
        const origTryAdmit = gov.tryAdmit.bind(gov);
        gov.tryAdmit = (req) => (req.label.includes("fallback-buffer") ? null : origTryAdmit(req));
        const res = await local.execute(sql, [], undefined, gov);
        if (!("batches" in res)) throw new Error("Expected rows");
        expect(cells(oracleRows(res))).toEqual(expected);
        expect(gov.usedBytes).toBe(0);
      }
      {
        let stOpens = 0;
        const spy = vi.spyOn(ViewIndex.prototype, "planRange").mockImplementation(function (
          this: ViewIndex,
          range,
          direction,
        ) {
          const p = origPlanRange.call(this, range, direction);
          if (this.def.id !== stIdxId) return p;
          return {
            minimumBytes: p.minimumBytes,
            open(options) {
              stOpens++;
              if (stOpens === 2) {
                throw new MemoryAdmissionError("fallback stream open refused", 1024, 0);
              }
              return p.open(options);
            },
          };
        });
        try {
          const gov = new Governor(256 << 20);
          const origTryAdmit = gov.tryAdmit.bind(gov);
          gov.tryAdmit = (req) =>
            req.label.includes("fallback-buffer") ? null : origTryAdmit(req);
          const res = await local.execute(sql, [], undefined, gov);
          if (!("batches" in res)) throw new Error("Expected rows");
          expect(stOpens).toBe(2);
          expect(cells(oracleRows(res))).toEqual(expected);
          expect(gov.usedBytes).toBe(0);
        } finally {
          spy.mockRestore();
        }
      }

      // 4. Exact BATCH_ROWS + 1 (2,049) matching rows in fallbackRange: after reading the first
      // 2,048 rows, `cursor.skip` skips exactly 1 remaining row (kills hasMore-off-by-one mutant
      // `hasMore = skipped > 1` which drops the 2,049th row and produces 2,048 instead of 2,049).
      await execBoth("UPDATE pfb_o SET st = 'e2049', at = id WHERE id <= 2049");
      const exact2049Sql =
        "SELECT u.id, (SELECT count(*) FROM pfb_o o WHERE o.uk = u.id AND o.st = 'e2049' AND o.at IS NOT NULL) AS n FROM pfb_u u ORDER BY u.id LIMIT 20";
      const expected2049 = cells((await pg.query<Record<string, unknown>>(exact2049Sql)).rows);
      {
        const gov = new Governor(256 << 20);
        const res = await local.execute(exact2049Sql, [], undefined, gov);
        if (!("batches" in res)) throw new Error("Expected rows");
        expect(cells(oracleRows(res))).toEqual(expected2049);
        expect(gov.usedBytes).toBe(0);
        const plan2049 = local.lowerer.lower(exact2049Sql, local.context());
        if (plan2049.kind !== "query") throw new Error("Expected query");
        const lk2049 = rels(plan2049.plan.root).find(
          (r) =>
            r.op === "keyLookup" && r.nullArrayReadsAll === true && r.fallbackRange !== undefined,
        );
        expect(lk2049, "expected fallbackRange on exact 2,049-row query").toBeDefined();
        const out2049 =
          local.lastProfile?.operators.find((op) => op.relId === lk2049?.id)?.rowsOut ?? 0;
        expect(out2049).toBe(2049);
      }

      // 5. C7 + D1: range exceeding fallbackRangeLimit (5,000 > 2,500) AND exceeding BATCH_ROWS
      // (5,000 > 2,048) when `keyLookup-filter` is refused must stream ALL 5,000 rows in a single
      // index open (single-pass continuation) and ALSO stream ALL 5,000 rows via the unbounded
      // fallback when `fallback-buffer` is also refused (kills D1 stop-after-first-batch mutant).
      await execBoth("UPDATE pfb_o SET st = 'big5k', at = id WHERE id <= 5000");
      const big5kSql =
        "SELECT u.id, (SELECT count(*) FROM pfb_o o WHERE o.uk = u.id AND o.st = 'big5k' AND o.at IS NOT NULL) AS n FROM pfb_u u ORDER BY u.id LIMIT 20";
      const expectedBig5k = cells((await pg.query<Record<string, unknown>>(big5kSql)).rows);
      for (const refuseBuffer of [false, true]) {
        let stOpens = 0;
        const spy = vi.spyOn(ViewIndex.prototype, "planRange").mockImplementation(function (
          this: ViewIndex,
          range,
          direction,
        ) {
          const p = origPlanRange.call(this, range, direction);
          if (this.def.id !== stIdxId) return p;
          return {
            minimumBytes: p.minimumBytes,
            open(options) {
              stOpens++;
              return p.open(options);
            },
          };
        });
        try {
          const gov = new Governor(256 << 20);
          const origTryAdmit = gov.tryAdmit.bind(gov);
          gov.tryAdmit = (req) => {
            if (req.label.includes("keyLookup-filter")) return null;
            if (refuseBuffer && req.label.includes("fallback-buffer")) return null;
            return origTryAdmit(req);
          };
          const res = await local.execute(big5kSql, [], undefined, gov);
          if (!("batches" in res)) throw new Error("Expected rows");
          expect(cells(oracleRows(res)), `refuseBuffer=${String(refuseBuffer)}`).toEqual(
            expectedBig5k,
          );
          if (!refuseBuffer) expect(stOpens).toBe(1);
          expect(gov.usedBytes).toBe(0);
          const planBig = local.lowerer.lower(big5kSql, local.context());
          if (planBig.kind !== "query") throw new Error("Expected query");
          const lkBig = rels(planBig.plan.root).find(
            (r) =>
              r.op === "keyLookup" &&
              r.nullArrayReadsAll === true &&
              r.fallbackRange !== undefined,
          );
          expect(lkBig).toBeDefined();
          const outBig =
            local.lastProfile?.operators.find((op) => op.relId === lkBig?.id)?.rowsOut ?? 0;
          expect(outBig).toBe(5000);
        } finally {
          spy.mockRestore();
        }
      }
    } finally {
      await local.close();
      for (const table of tables) await pg.exec(`DROP TABLE IF EXISTS ${table}`);
    }
  }, 60_000);

  it.each(seedsFor("next-page-first-refusal", [0x9ac1, 0x9ac2]))(
    "preserves prefixed keys and avoids skewed full-key re-reads under grant refusals (P1-1, P1-3, seed %i)",
    { timeout: 120_000 },
    async (seed) => {
      const reach = createReach<string>("page first refusal", PAGE_FIRST_REFUSAL_REACH);
      const local = await new StorageCore().open();
      const tables = ["pfr_u", "pfr_o", "pfr_s"];
      try {
        for (const table of tables) await pg.exec(`DROP TABLE IF EXISTS ${table}`);
        const execBoth = async (sql: string) => {
          await pg.exec(sql);
          await local.execute(sql);
        };
        await execBoth("CREATE TABLE pfr_u (id INT PRIMARY KEY, k INT NOT NULL)");
        await execBoth(
          "CREATE TABLE pfr_o (id INT PRIMARY KEY, uk INT NOT NULL, st TEXT NOT NULL, at INT, num INT NOT NULL)",
        );
        await execBoth("CREATE INDEX pfr_o1 ON pfr_o (st, at, uk)");
        await execBoth("CREATE INDEX pfr_o2 ON pfr_o (at, st, num)");
        await execBoth("CREATE INDEX pfr_o3 ON pfr_o (st, at, id)");
        await execBoth(
          "CREATE TABLE pfr_s (id INT PRIMARY KEY, uk INT NOT NULL, st TEXT NOT NULL, at INT)",
        );
        await execBoth("CREATE INDEX pfr_s_uk ON pfr_s (uk)");
        await execBoth("CREATE INDEX pfr_s_st ON pfr_s (st, at)");
        await execBoth("INSERT INTO pfr_u SELECT g, g % 500 FROM generate_series(1, 200) AS s(g)");
        // Multi-batch inserts build multi-run indexes matching the real bulk-load layout.
        // pfr_o exercises prefixed arrayKeys (st='m', at=77) + fallbackRange (at=77, st='m', num>1).
        for (let b = 0; b < 3; b++) {
          const lo = b * 4_000 + 1;
          const hi = (b + 1) * 4_000;
          await execBoth(
            `INSERT INTO pfr_o SELECT g,
               1 + (g % 20),
               CASE WHEN g % 3 = 0 THEN 'm' ELSE 'c' END,
               CASE WHEN g % 6 = 0 THEN 77 ELSE g % 5000 END,
               g % 7
             FROM generate_series(${String(lo)}, ${String(hi)}) AS s(g)`,
          );
          // pfr_s exercises single-column skewed uk=1 (75% of rows) with st='m' at 20% (2,400 rows:
          // > 1/16 bounded fallbackRangeLimit (750) AND > BATCH_ROWS (2,048), so scan() is tried and
          // when scan() is refused, streaming emits >1 batch instead of re-reading 9,000 uk=1 rows).
          await execBoth(
            `INSERT INTO pfr_s SELECT g,
               CASE WHEN g <= 9000 THEN 1 ELSE 1 + (g % 200) END,
               CASE WHEN g % 5 = 0 THEN 'm' ELSE 'c' END,
               CASE WHEN g % 29 = 0 THEN NULL ELSE (g * 7919) % 12000 END
             FROM generate_series(${String(lo)}, ${String(hi)}) AS s(g)`,
          );
        }

        const expectedCache = new Map<string, string[]>();
        const expectedFor = async (sql: string): Promise<string[]> => {
          const hit = expectedCache.get(sql);
          if (hit !== undefined) return hit;
          const rows = cells((await pg.query<Record<string, unknown>>(sql)).rows);
          expectedCache.set(sql, rows);
          return rows;
        };

        const refusalCase = fc.record({
          shape: fc.constantFrom("prefixed", "skewed"),
          refusal: fc.constantFrom(
            "none",
            "fallback-range",
            "keyLookup-filter",
            "both",
            "tight-hold",
          ),
          limit: fc.constantFrom(5, 20, 60),
        });

        await fc.assert(
          fc.asyncProperty(refusalCase, async ({ shape, refusal, limit }) => {
            reach.beginHistory();
            const sql =
              shape === "prefixed"
                ? `SELECT u.id, (SELECT count(*) FROM pfr_o o WHERE o.uk = u.id AND o.at = 77 AND o.st = 'm' AND o.num > 1) AS n FROM pfr_u u ORDER BY u.id LIMIT ${String(limit)}`
                : `SELECT u.id, (SELECT count(*) FROM pfr_s o WHERE o.uk = u.id AND o.st = 'm' AND o.at IS NOT NULL) AS n FROM pfr_u u ORDER BY u.id LIMIT ${String(limit)}`;
            const expected = await expectedFor(sql);
            const gov = new Governor(256 << 20);
            const origTryAdmit = gov.tryAdmit.bind(gov);
            const seen = { fallback: false, scan: false };
            let held: ReturnType<Governor["tryAdmit"]> = null;
            let planSpy: { mockRestore(): void } | null = null;
            if (refusal === "tight-hold") {
              held = gov.tryAdmit({
                label: "test-hold",
                minimumBytes: 216 << 20,
                spillable: false,
              });
            } else if (refusal !== "none") {
              if (refusal === "fallback-range" || refusal === "both") {
                const fbIdxId = local.harness.path.catalog
                  .tableByName(shape === "prefixed" ? "pfr_o" : "pfr_s")
                  ?.indexes.find(
                    (ix) => ix.name === (shape === "prefixed" ? "pfr_o2" : "pfr_s_st"),
                  )?.id;
                // eslint-disable-next-line @typescript-eslint/unbound-method -- spy preserves receiver
                const origPlanRange = ViewIndex.prototype.planRange;
                planSpy = vi.spyOn(ViewIndex.prototype, "planRange").mockImplementation(function (
                  this: ViewIndex,
                  range,
                  direction,
                ) {
                  const p = origPlanRange.call(this, range, direction);
                  // Force the extra `fallback-range` admit path when range has a bound (i.e. inside
                  // `tryFallbackRange`, not `cursorMinimum` which passes null bounds).
                  if (this.def.id !== fbIdxId || (range.lower === null && range.upper === null))
                    return p;
                  return {
                    minimumBytes: p.minimumBytes + 2 * 1024 * 1024,
                    open: (options) => p.open(options),
                  };
                });
              }
              gov.tryAdmit = (request) => {
                if (
                  (refusal === "fallback-range" || refusal === "both") &&
                  request.label.includes("fallback-range")
                ) {
                  seen.fallback = true;
                  return null;
                }
                if (
                  (refusal === "keyLookup-filter" || refusal === "both") &&
                  request.label.includes("keyLookup-filter")
                ) {
                  seen.scan = true;
                  return null;
                }
                return origTryAdmit(request);
              };
            }
            try {
              const res = await local.execute(sql, [], undefined, gov);
              if (!("batches" in res)) throw new Error("Expected rows");
              expect(cells(oracleRows(res)), `${shape}/${refusal}/limit=${String(limit)}`).toEqual(
                expected,
              );
            } finally {
              planSpy?.mockRestore();
              held?.close();
            }
            expect(gov.usedBytes).toBe(0);

            const plan = local.lowerer.lower(sql, local.context());
            if (plan.kind === "query") {
              const lk = rels(plan.plan.root).find(
                (r) =>
                  r.op === "keyLookup" &&
                  r.nullArrayReadsAll === true &&
                  r.fallbackRange !== undefined,
              );
              if (lk !== undefined) {
                reach.reach(
                  shape === "prefixed"
                    ? "prefixed array keyLookup"
                    : "single-column array keyLookup",
                );
                const rowsOut =
                  local.lastProfile?.operators.find((op) => op.relId === lk.id)?.rowsOut ?? 0;
                // P1-3 + D1: when skewed st='m' (20% = 2,400 rows) exceeds bounded fallbackRangeLimit
                // (12,000/16 = 750) AND scan() is refused, fallbackRange must stream all 2,400 st='m'
                // rows (> 1 batch of 2,048) instead of re-reading all 9,000 skewed uk=1 rows.
                if (shape === "skewed" && refusal === "keyLookup-filter" && seen.scan) {
                  expect(rowsOut).toBeGreaterThan(2_048);
                  expect(rowsOut).toBeLessThanOrEqual(2_500);
                  reach.reach("unbounded fallback after scan refusal");
                }
              }
            }
            if (refusal === "fallback-range" && seen.fallback)
              reach.reach("fallback-range grant refused");
            if (refusal === "keyLookup-filter" && seen.scan)
              reach.reach("scan filter grant refused");
            if (refusal === "both" && seen.scan) reach.reach("both fallback and scan refused");
            if (refusal === "tight-hold") reach.reach("tight memory hold");
          }),
          { seed, numRuns: 36 },
        );
        reach.assertReached();
      } finally {
        await local.close();
        for (const table of tables) await pg.exec(`DROP TABLE IF EXISTS ${table}`);
      }
    },
  );
});
