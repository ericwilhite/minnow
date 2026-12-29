/**
 * What plans of many operators need, against PostgreSQL (PGlite): joins, subqueries inside
 * subqueries, wide rows, sorts, groups that collect their rows in order, unions, CTEs.
 *
 * Law (next/memory/README.md, "The minimum of a plan"): a plan of N operators runs, or is refused
 * for a minimum above the cap, and that minimum is at most a fixed part, a part for each operator
 * (`FIXED`, `OPERATOR`) and a part for each document inside a row (`DOCUMENT`): how wide a document
 * gets is not known before it is built, and the operators that carry it hold 1 MiB for each copy.
 * So 40 operators over small tables run under the 64 MiB cap of a phone.
 *
 * Limits: rows of a few KiB at most. Wider values add their own step to each operator they reach.
 */
import { PGlite, types } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, PLAN_MINIMUM_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { childrenOf } from "../exec/recursive.js";
import type { PhysicalPlan, Rel } from "../ir/ir.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { segmentKinds } from "./segment-kinds.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const MiB = 1 << 20;
const each = <T>(count: number, make: (at: number) => T): T[] =>
  Array.from({ length: count }, (_, at) => make(at));

/** The fixed part of a plan's minimum, the part of each operator and that of each document it builds. */
const FIXED = 8 * MiB,
  OPERATOR = MiB / 2,
  DOCUMENT = 5 * MiB;
/** Rows of a table. */
const SIZES = { empty: 0, small: 40, larger: 3_000 } as const;
type Size = keyof typeof SIZES;
const CAPS = [8, 32, 64, 128, 256] as const;
/** Queries that end by themselves too, at the caps where a plan is short of room. */
const ENDING = [32, 64] as const;

const KEYS = 6,
  TEXTS = 16;
/** `f`: rows with a key into each of the others, and many text columns. `d`: named, with a parent. `g`: grants on `d`. */
const tables = (rows: number): string[] => [
  `CREATE TABLE f (id INTEGER PRIMARY KEY, ${each(KEYS, (i) => `k${String(i)} INTEGER`).join(", ")}, n NUMERIC(12,3), ok BOOLEAN, ${each(TEXTS, (i) => `t${String(i)} TEXT`).join(", ")})`,
  "CREATE TABLE d (id INTEGER PRIMARY KEY, up INTEGER, a TEXT, b TEXT, ok BOOLEAN)",
  "CREATE TABLE g (id INTEGER PRIMARY KEY, d INTEGER, who INTEGER, s TEXT)",
  ...(rows === 0
    ? []
    : [
        `INSERT INTO f SELECT i, ${each(KEYS, (k) => `CASE WHEN i % ${String(k + 5)} > 0 THEN 1 + (i * ${String(k + 1)}) % ${String(rows)} END`).join(", ")}, i / 8.0, i % 3 > 0, ${each(TEXTS, (t) => (t % 5 === 4 ? "NULL" : `'t${String(t)}-' || i % ${String(7 + t)}`)).join(", ")} FROM generate_series(1, ${String(rows)}) AS s(i)`,
        `INSERT INTO d SELECT i, 1 + i / 3, 'a' || i % 5, repeat('b', i % 40), i % 4 > 0 FROM generate_series(1, ${String(rows)}) AS s(i)`,
        `INSERT INTO g SELECT i, 1 + (i * 7) % ${String(rows)}, i % 3, 'g' || i % 11 FROM generate_series(1, ${String(rows)}) AS s(i)`,
      ]),
];

const cores = new Map<Size, StorageCore>();
const oracles = new Map<Size, PGlite>();
let governor = new Governor(256 * MiB);
let operators = 0;
/** The operators of a plan and of its inner plans; an aggregate call that sorts its input is one too. */
const operatorsOf = (plan: PhysicalPlan): number => {
  const count = (rel: Rel): number =>
    childrenOf(rel).reduce(
      (sum, child) => sum + count(child),
      rel.op === "aggregate"
        ? 1 + rel.aggregates.filter((call) => call.distinct || call.orderBy.length > 0).length
        : 1,
    );
  return [...plan.initPlans, ...(plan.ctePlans ?? [])].reduce(
    (sum, inner) => sum + count(inner.plan),
    count(plan.root),
  );
};
beforeAll(async () => {
  for (const size of Object.keys(SIZES) as Size[]) {
    const pg = new PGlite(),
      core = new StorageCore();
    oracles.set(size, pg);
    cores.set(size, core);
    await pg.waitReady;
    await core.open();
    const prepare = core.executor.prepare.bind(core.executor);
    core.executor.prepare = (plan) => {
      const prepared = prepare(plan);
      return {
        ...prepared,
        execute: (request) => {
          operators = Math.max(operators, operatorsOf(plan));
          return prepared.execute({ ...request, governor });
        },
      };
    };
    for (const sql of tables(SIZES[size])) {
      await pg.exec(sql);
      await core.execute(sql);
    }
    await core.harness.path.recycleLog();
    await core.harness.path.quiesce();
    for (const name of ["f", "d", "g"])
      expect(segmentKinds(core, name)).toEqual(new Set(SIZES[size] === 0 ? [] : ["group"]));
  }
}, 120_000);
afterAll(async () => {
  for (const pg of oracles.values()) await pg.close();
  for (const core of cores.values()) await core.close();
});
const reach = createReach("plan minimums", PLAN_MINIMUM_REACH);
afterAll(() => {
  reach.assertReached();
});

const key = fc.nat(KEYS - 1).map((at) => `f.k${String(at)}`);
/** Whether the row of `d` with key `of` may be seen, asked `depth` levels up. */
const seen = (of: string, depth: number, name: string): string => {
  const d = `${name}${String(depth)}`;
  const above = depth <= 1 ? "" : ` AND ${seen(`${d}.up`, depth - 1, name)}`;
  return `EXISTS (SELECT 1 FROM d ${d} WHERE ${d}.id = ${of} AND (${d}.ok OR EXISTS (SELECT 1 FROM g WHERE g.d = ${d}.id AND g.who = 1))${above})`;
};
const document = (of: string, depth: number, name: string): string => {
  const d = `${name}${String(depth)}`;
  const inner =
    depth <= 1
      ? `(SELECT count(*)::int FROM g WHERE g.d = ${d}.id)`
      : document(`${d}.up`, depth - 1, name);
  return `(SELECT JSON_OBJECT('id' VALUE ${d}.id, 'a' VALUE ${d}.a, 'in' VALUE ${inner}) FROM d ${d} WHERE ${d}.id = ${of})`;
};
const longest = (of: string, depth: number, name: string): string => {
  const d = `${name}${String(depth)}`;
  const above =
    depth <= 1 ? "" : ` AND length(${d}.b) <= length(${longest(`${d}.up`, depth - 1, name)}) + 9`;
  return `(SELECT max(${d}.b) FROM d ${d} WHERE ${d}.id = ${of}${above})`;
};
const term = fc.tuple(key, fc.integer({ min: 1, max: 6 }));

const TEXT = each(TEXTS, (i) => `f.t${String(i)}`);
/** One SELECT over `f` with its joins, its conditions and what it shows of each row. */
const select = fc
  .record({
    joins: fc.oneof(
      { weight: 2, arbitrary: fc.integer({ min: 0, max: 6 }) },
      { weight: 1, arbitrary: fc.integer({ min: 7, max: 20 }) },
    ),
    conditions: fc.array(term, { maxLength: 6 }),
    documents: fc.array(term, { maxLength: 3 }),
    scalars: fc.array(term, { maxLength: 3 }),
    texts: fc.constantFrom(1, 4, TEXTS),
    shape: fc.constantFrom("rows", "rows", "groups", "lists", "window"),
    cte: fc.boolean(),
  })
  .map(({ joins, conditions, documents, scalars, texts, shape, cte }) => {
    const reached: Array<(typeof PLAN_MINIMUM_REACH)[number]> = [];
    const from =
      (cte ? "(SELECT * FROM f JOIN m ON m.d = f.id) f" : "f") +
      each(
        joins,
        (j) =>
          ` LEFT JOIN d j${String(j)} ON j${String(j)}.id = f.k${String(j % KEYS)}${j % 3 === 0 ? ` AND j${String(j)}.ok` : ""}`,
      ).join("");
    const where = conditions.map(
      ([of, depth], at) => `(${of} IS NULL OR ${seen(of, depth, `e${String(at)}_`)})`,
    );
    if (cte) where.push("f.id IN (SELECT d FROM m)");
    const shown = [
      "f.id",
      ...TEXT.slice(0, texts),
      ...each(joins, (j) => `j${String(j)}.a`),
      ...documents.map(([of, depth], at) => document(of, depth, `o${String(at)}_`)),
      ...scalars.map(([of, depth], at) => longest(of, depth, `s${String(at)}_`)),
    ];
    if (joins > 6) reached.push("seven joins and more");
    if (conditions.some(([, depth]) => depth > 3)) reached.push("conditions four deep and more");
    if (documents.length > 0) reached.push("documents in a row");
    if (texts === TEXTS) reached.push("many text columns");
    if (cte) reached.push("a CTE read twice");
    const filter = where.length === 0 ? "" : ` WHERE ${where.join(" AND ")}`;
    let sql: string;
    if (shape === "groups") {
      reached.push("groups");
      sql = `SELECT min(f.id) o0, ${TEXT.slice(0, texts).join(", ")}, count(*)::int c FROM ${from}${filter} GROUP BY ${TEXT.slice(0, texts).join(", ")}`;
    } else if (shape === "lists") {
      reached.push("lists of distinct text in order");
      sql = `SELECT f.id o0, ${TEXT.slice(0, texts)
        .map(
          (t, at) =>
            `string_agg(DISTINCT ${t} || g.s, ',' ORDER BY ${t} || g.s${at % 2 === 0 ? "" : " DESC"}) l${String(at)}`,
        )
        .slice(0, 6)
        .join(", ")} FROM ${from} JOIN g ON g.d = f.id${filter} GROUP BY f.id`;
    } else {
      if (shape === "window") {
        reached.push("windows");
        shown.push("row_number() OVER (PARTITION BY f.t1 ORDER BY f.id)::int");
      }
      sql = `SELECT ${shown.map((of, at) => `${of} o${String(at)}`).join(", ")} FROM ${from}${filter}`;
    }
    return {
      sql,
      cte,
      documents: documents.reduce((sum, [, depth]) => sum + depth, 0),
      columns: shape === "rows" || shape === "window" ? shown.length : 0,
      reached,
    };
  });
const statement = fc
  .record({
    parts: fc.array(select, { minLength: 1, maxLength: 4 }),
    order: fc.boolean(),
    all: fc.boolean(),
  })
  .map(({ parts, order, all }) => {
    const [head] = parts;
    if (head === undefined) throw new Error("no part");
    // A union needs the same columns: of the parts, `count` and `min` alone.
    const union = parts.length > 1;
    const sql = union
      ? parts
          .map(({ sql }) => `SELECT min(o0) o0, count(*)::int c FROM (${sql}) q`)
          .join(all ? " UNION ALL " : " UNION ")
      : head.sql;
    const reached = new Set(parts.flatMap((part) => part.reached));
    if (union) reached.add("a union");
    if (order) reached.add("a sort");
    const m = parts.some(({ cte }) => cte)
      ? "WITH m AS (SELECT g.d, count(*)::int many FROM g GROUP BY g.d) "
      : "";
    return {
      sql: `${m}${sql}${order ? " ORDER BY o0" : ""}`,
      documents: parts.reduce((sum, part) => sum + part.documents, 0),
      reached,
    };
  });

const bag = (rows: readonly unknown[]): string[] => rows.map((row) => JSON.stringify(row)).sort();

it.each(seedsFor("plan-minimum", [0x5e01, 0x5e02, 0x5e03]))(
  "a plan's minimum grows by a bounded part for each operator (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        statement,
        fc.constantFrom(...(Object.keys(SIZES) as Size[])),
        async ({ sql, documents, reached }, size) => {
          reach.beginHistory();
          const pg = oracles.get(size),
            core = cores.get(size);
          if (pg === undefined || core === undefined) throw new Error("no database");
          const parsers = { [types.JSON]: (text: string) => text };
          const expected = bag((await pg.query(sql, [], { parsers })).rows);
          for (const [cap, ends] of [
            ...CAPS.map((cap) => [cap, false] as const),
            ...ENDING.map((cap) => [cap, true] as const),
          ]) {
            core.endsByItself = ends;
            governor = new Governor(cap * MiB);
            operators = 0;
            const outcome = await core.execute(sql).catch((error: unknown) => error);
            const bound = FIXED + operators * OPERATOR + documents * DOCUMENT;
            const where = `${sql} [${size} tables, ${String(cap)} MiB, ${String(operators)} operators, ${ends ? "ends by itself" : "a cursor"}]`;
            expect(governor.usedBytes, where).toBe(0);
            if (outcome instanceof MemoryAdmissionError) {
              expect(outcome.overCap, where).toBe(true);
              expect(outcome.bytes, `${where}: ${outcome.message}`).toBeLessThanOrEqual(bound);
              reach.reach("a minimum above the cap");
              continue;
            }
            if (typeof outcome !== "object" || outcome === null || !("batches" in outcome))
              throw new Error(`${String(outcome)}: ${where}`, { cause: outcome });
            expect(bag(oracleRows(outcome as Parameters<typeof oracleRows>[0])), where).toEqual(
              expected,
            );
            for (const state of reached) reach.reach(state);
            reach.reach(`${size} tables`);
            reach.reach(ends ? "a query that ends by itself" : "a cursor");
            if (operators >= 40 && cap <= 64) reach.reach("many operators under a small cap");
          }
        },
      ),
      { seed, numRuns: 15, endOnFailure: true },
    );
  },
);
