/**
 * Statements at the limits of what a plan copies (engine/query.ts `copyLimits`): CTEs that read
 * each other several times, and correlated subqueries beside each other.
 *
 * Law (PostgreSQL documentation, 7.8 "WITH Queries" and 4.2.14 "Expression Evaluation Rules"): a
 * CTE gives every reference the same rows, copied into the query or computed once. So the limits
 * change how a statement is computed and never its rows: each statement runs at several, from
 * nothing copied to the ordinary ones, and PostgreSQL's rows are the authority for all. The SELECT
 * list is computed for the rows that the WHERE keeps, so an error there (more than one row, 21000,
 * or a division by zero, 22012) is one here, and no other row raises it. Only the order of the
 * conditions of a WHERE is open, as it is there: whether a subquery of one row meets a second one
 * for a row that another condition leaves out.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterEach, expect, it, vi } from "vitest";
import { copyLimits } from "../../engine/query.js";
import { createReach, PLAN_GROWTH_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { CteRows } from "../exec/cte-rows.js";
import type { PhysicalPlan } from "../ir/ir.js";
import { LoweredDatabase } from "./lowering-harness.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const STATEMENTS = 90;
const SETUP = [
  "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, k INTEGER)",
  "CREATE TABLE u (id INTEGER PRIMARY KEY, n INTEGER, k INTEGER)",
  "INSERT INTO t VALUES (1, 2, 3), (2, 1, 1), (3, NULL, 2), (4, 3, 5), (5, 5, NULL)",
  "INSERT INTO u VALUES (1, 3, 2), (2, 2, 1), (3, 1, NULL), (5, 4, 2)",
];
/** Nothing copied, some of it, and the limits of every statement. */
const LIMITS = [
  { name: "nothing copied", cte: 0, cteReadOnce: 0, ctePerCharacter: 0 },
  { name: "a part copied", cte: 60, cteReadOnce: 60, ctePerCharacter: 0 },
  { name: "ordinary", ...copyLimits },
] as const;
const ordinary = { ...copyLimits };
afterEach(() => {
  Object.assign(copyLimits, ordinary);
});

/** What a subquery of the SELECT list can raise. */
const ERRORS: ReadonlySet<string> = new Set(["21000", "22012"]);

type Reached = (typeof PLAN_GROWTH_REACH)[number];
interface Condition {
  readonly form: number;
  readonly source: number;
  /** Which of the sources around it each side reads. */
  readonly outer: number;
  readonly by: number;
  readonly value: number;
}
interface Block {
  readonly sources: ReadonlyArray<{ readonly source: number; readonly left: boolean }>;
  readonly conditions: readonly Condition[];
  readonly shape: number;
  readonly materialized: number;
}
const small = (most: number) => fc.integer({ min: 0, max: most });
const condition = fc.record<Condition>({
  form: small(8),
  source: small(9),
  outer: small(3),
  by: small(3),
  value: small(4),
});
const block = fc.record<Block>({
  sources: fc.array(fc.record({ source: small(9), left: fc.boolean() }), {
    minLength: 1,
    maxLength: 3,
  }),
  conditions: fc.array(condition, { maxLength: 4 }),
  shape: small(6),
  materialized: small(5),
});
const statements = fc.record({
  ctes: fc.array(block, { minLength: 1, maxLength: 4 }),
  query: block,
  /** Where the WITH stands: around the statement, or in a subquery that reads no row around it. */
  place: small(3),
});

const COLUMNS = ["id", "n", "k"] as const;
class Writer {
  readonly reached = new Set<Reached>();
  /** Scalar subqueries in a WHERE, and those of them that may have more than one row. */
  scalars = 0;
  singles = 0;
  /** The condition that leaves out the key 2, which `u` has twice, for a subquery in the SELECT list. */
  guard: { readonly sql: string; readonly state: Reached } | undefined;
  /** The arm of a CASE around such a subquery. */
  arm: string | undefined;
  #name = 0;
  /** Names of the CTEs so far, and how often each is read. */
  readonly #uses = new Map<string, number>();
  readonly #ctes: string[] = [];

  source(at: number): string {
    // The last CTEs are read most, so that their copies hold each other.
    const from = [...this.#ctes.slice(-2), ...this.#ctes.slice(-1), "t", "u"];
    const name = from[at % from.length] ?? "t";
    const uses = this.#uses.get(name);
    if (uses !== undefined) this.#uses.set(name, uses + 1);
    return name;
  }

  condition(of: Condition, aliases: readonly string[]): string {
    const y = `y${String((this.#name += 1))}`;
    const outer = (at: number): string =>
      `${aliases[at % aliases.length] ?? ""}.${COLUMNS[(at + of.by) % 3] ?? "id"}`;
    const from = `${this.source(of.source)} ${y}`;
    const reads = `${y}.id <> ${outer(of.outer)} AND ${y}.k >= ${outer(of.outer + 1)} - ${String(of.value)}`;
    if (aliases.length > 1) this.reached.add("reads two outer entries");
    if (of.form >= 4 && of.form <= 6) this.scalars += 1;
    if (of.form === 4) this.singles += 1;
    switch (of.form) {
      case 0:
        this.reached.add("EXISTS");
        return `EXISTS (SELECT 1 FROM ${from} WHERE ${reads})`;
      case 1:
        this.reached.add("NOT EXISTS");
        return `NOT EXISTS (SELECT 1 FROM ${from} WHERE ${reads})`;
      case 2:
        this.reached.add("IN");
        return `${outer(of.by)} IN (SELECT ${y}.n FROM ${from} WHERE ${reads})`;
      case 3:
        this.reached.add("a nested EXISTS");
        return `EXISTS (SELECT 1 FROM ${from} WHERE ${y}.id <> ${outer(of.outer)} AND NOT EXISTS (SELECT 1 FROM ${this.source(of.source + 1)} z${y} WHERE z${y}.n = ${y}.k AND z${y}.id > ${outer(of.outer + 1)}))`;
      case 4:
        this.reached.add("a scalar subquery of one row");
        // More than one row is an error (21000), but only for the rows the conditions before keep.
        return `(SELECT ${y}.n FROM ${from} WHERE ${y}.id = ${outer(of.outer)}) IS DISTINCT FROM ${String(of.value)}`;
      case 5:
        this.reached.add("a scalar subquery");
        return `coalesce((SELECT max(${y}.n) FROM ${from} WHERE ${reads}), 1) > ${String(of.value)}`;
      case 6:
        this.reached.add("a count");
        return `(SELECT count(*) FROM ${from} WHERE ${reads}) <= ${String(of.value)}`;
      case 7:
        this.reached.add("EXISTS of equal keys");
        return `EXISTS (SELECT 1 FROM ${from} WHERE ${y}.id = ${outer(of.outer)} AND ${y}.k > ${String(of.value)})`;
      default:
        return `${outer(of.outer)} IS NOT NULL`;
    }
  }

  /** `listed`: with a subquery of one row in the SELECT list, for the rows the WHERE keeps. */
  block(of: Block, listed = false): string {
    const aliases = of.sources.map(() => `x${String((this.#name += 1))}`);
    const first = aliases[0] ?? "";
    // Without a guard the error is expected, so the rows of the key 2 are there and stay.
    const unguarded = listed && of.materialized !== 3 && of.materialized !== 4;
    const from = of.sources.map(({ source, left }, at) => {
      const entry = `${unguarded && at === 0 ? "t" : this.source(source)} ${aliases[at] ?? ""}`;
      if (at === 0) return entry;
      return ` ${left ? "LEFT " : ""}JOIN ${entry} ON ${aliases[at] ?? ""}.id = ${aliases[at - 1] ?? ""}.${left ? "n" : "id"}`;
    });
    const last = aliases.at(-1) ?? first;
    const conditions = unguarded ? [] : of.conditions.map((one) => this.condition(one, aliases));
    if (of.conditions.length > 2) this.reached.add("three subqueries beside each other");
    if (listed) {
      const y = `y${String((this.#name += 1))}`;
      const equal = of.materialized === 3;
      const key = equal ? `${y}.k = ${first}.k` : `${y}.k >= ${first}.k AND ${y}.k <= ${first}.k`;
      if (!unguarded)
        this.guard = {
          sql: `EXISTS (SELECT 1 FROM t ${y} WHERE ${key} AND ${y}.k <> 2)`,
          state: equal ? "equal keys leave out an error" : "a range leaves out an error",
        };
      if (this.guard !== undefined) conditions.push(this.guard.sql);
    }
    const where = conditions.join(" AND ");
    const rest = `FROM ${from.join("")}${where === "" ? "" : ` WHERE ${where}`}`;
    if (listed) {
      const y = `y${String((this.#name += 1))}`;
      const rows = `FROM u ${y} WHERE ${y}.k >= ${first}.k AND ${y}.k <= ${first}.k AND ${y}.id <> ${last}.id + 9`;
      const divided = `12 / (${y}.k - 2)`;
      const value = [
        `${divided} ${rows}`,
        `${divided} ${rows} ORDER BY ${y}.id DESC LIMIT 1`,
        `sum(${divided}) ${rows}`,
      ][of.shape];
      if (value !== undefined) this.reached.add("a division in the SELECT list");
      const subquery = `(SELECT ${value ?? `${y}.n ${rows}`})`;
      // The row 3 of `t` has the key 2.
      const kept = { 4: `${first}.id > 1`, 5: `${first}.id <> 3` }[of.shape];
      this.arm = kept === undefined ? undefined : `WHEN ${kept} `;
      const item = kept === undefined ? subquery : `CASE WHEN ${kept} THEN ${subquery} END`;
      return `SELECT ${first}.id, ${last}.n, ${item} AS k ${rest}`;
    }
    switch (of.shape) {
      case 0:
        this.reached.add("groups");
        return `SELECT ${first}.id, max(${last}.n) AS n, count(*)::integer AS k ${rest} GROUP BY ${first}.id`;
      case 1:
        this.reached.add("a set operation");
        return `SELECT ${first}.id, ${last}.n, ${last}.k ${rest} UNION SELECT id, n, k FROM ${this.source(of.materialized)}`;
      case 2:
        this.reached.add("a window");
        return `SELECT DISTINCT ${first}.id, ${last}.n, rank() OVER (ORDER BY ${first}.id)::integer AS k ${rest}`;
      default:
        // The rows of a CTE stay few, whatever its joins repeat.
        return `SELECT DISTINCT ${first}.id, ${last}.n, ${last}.k ${rest}`;
    }
  }

  cte(of: Block, at: number): string {
    const name = `c${String(at)}`;
    const hint = ["", "", "", "", "MATERIALIZED ", "NOT MATERIALIZED "][of.materialized] ?? "";
    let body = this.block(of);
    if (of.shape === 3 && of.materialized < 3) {
      this.reached.add("a recursion");
      // An IN that compares a range of the step before is refused: its type is not known there.
      const conditions = of.conditions.map(
        (one) =>
          ` AND ${this.condition({ ...one, form: one.form === 2 ? 6 : one.form }, ["r", "y"])}`,
      );
      if (of.conditions.filter(({ form }) => form < 8).length > 1)
        this.reached.add("subqueries beside each other in a recursive step");
      let value = "y.k";
      if (of.sources[0]?.left === true) {
        this.reached.add("a subquery in the SELECT list of a recursive step");
        value = `(SELECT max(z.n) FROM ${this.source(of.materialized + 1)} z WHERE z.id >= r.id AND z.k <> y.id)`;
      }
      body = `SELECT * FROM (${body}) s UNION SELECT r.id + 1, r.n, ${value} FROM ${name} r JOIN ${this.source(of.materialized)} y ON y.id = r.id WHERE r.id < 6${conditions.join("")}`;
    }
    this.#ctes.push(name);
    this.#uses.set(name, 0);
    return `${name} (id, n, k) AS ${hint}(${body})`;
  }

  statement({
    ctes,
    query,
    place,
  }: {
    ctes: readonly Block[];
    query: Block;
    place: number;
  }): string {
    const open = `WITH RECURSIVE ${ctes.map((one, at) => this.cte(one, at)).join(", ")}`;
    // PostgreSQL computes no column that nothing reads, as in the count around a WITH below.
    const body = this.block(query, place > 0 && query.materialized > 1);
    if ([...this.#uses.values()].some((uses) => uses > 2))
      this.reached.add("a CTE read three times");
    if (place > 0) return `${open} ${body}`;
    this.reached.add("a WITH in a subquery");
    return `SELECT t.id, (${open} SELECT count(*) FROM (${body}) q) AS n, (SELECT max(u.n) FROM u WHERE u.id = t.id) AS k FROM t`;
  }
}

type Outcome = { readonly rows: readonly string[] } | { readonly state: string };
const outcome = async (run: () => Promise<ReadonlyArray<readonly unknown[]>>): Promise<Outcome> => {
  try {
    const rows = await run();
    return {
      rows: rows
        .map((row) => JSON.stringify(row.map((value) => (value === null ? null : Number(value)))))
        .sort(),
    };
  } catch (error) {
    const { code, sqlState } = error as { code?: string; sqlState?: string };
    const state = sqlState ?? code;
    if (state === undefined) throw error;
    return { state };
  }
};

it.each(seedsFor("next-plan-growth", [0x9a01, 0x9a02]))(
  "gives PostgreSQL's rows, whatever is copied (seed %i)",
  async (seed) => {
    const reach = createReach<Reached>("plan growth", PLAN_GROWTH_REACH);
    const pg = new PGlite();
    // The default memory, and enough for any plan.
    const owners = [
      await publicOwner({ capBytes: 2 ** 29 }),
      await publicOwner({ capBytes: 2 ** 34 }),
    ];
    const [db, roomy] = owners.map(
      ({ client }) => new MinnowDatabaseClient(client, { ready: Promise.resolve() }),
    ) as [MinnowDatabaseClient, MinnowDatabaseClient];
    const lowered = new LoweredDatabase();
    // Groups and windows that a plan repeats are computed once too (lower/shared-rows.ts), whatever
    // is copied. They do not count here.
    const ctesOf = (sql: string): number => {
      const { plan } = lowered.lower(sql) as { plan?: PhysicalPlan };
      return (plan?.ctePlans ?? []).filter(({ plan: rows }) => {
        const { op } = rows.op === "project" ? rows.input : rows;
        return op !== "aggregate" && op !== "window";
      }).length;
    };
    let unsupported = 0;
    let large = 0;
    const rowsOf = async (sql: string): Promise<unknown[][]> =>
      (await pg.exec(sql, { rowMode: "array" })).at(-1)?.rows as unknown as unknown[][];
    try {
      for (const sql of SETUP) {
        await pg.exec(sql);
        await db.execute(sql);
        await roomy.execute(sql);
        lowered.execute(sql);
      }
      const property = fc.asyncProperty(statements, async (drawn) => {
        reach.beginHistory();
        const writer = new Writer();
        const sql = writer.statement(drawn);
        const expected = await outcome(() => rowsOf(sql));
        const failure = "state" in expected && ERRORS.has(expected.state);
        if (writer.singles === 0 && failure)
          reach.reach(
            expected.state === "21000" ? "21000 in the SELECT list" : "22012 in the SELECT list",
          );
        const { guard, arm } = writer;
        if (arm !== undefined) {
          if (failure && writer.singles === 0) reach.reach("21000 in an arm of a CASE");
          const always = await outcome(() => rowsOf(sql.replace(arm, "WHEN TRUE ")));
          if ("rows" in expected && "state" in always && always.state === "21000")
            reach.reach("a CASE leaves out an error");
        }
        if (guard !== undefined && "rows" in expected) {
          const unguarded = await outcome(() => rowsOf(sql.replace(guard.sql, "TRUE")));
          if ("state" in unguarded && ERRORS.has(unguarded.state)) reach.reach(guard.state);
        }
        const computedOnce: number[] = [];
        for (const { name, ...limits } of LIMITS) {
          Object.assign(copyLimits, limits);
          computedOnce.push(ctesOf(sql));
          // A comment: the plan of the same text is kept.
          const text = `${sql} -- ${name}`;
          let actual = await outcome(async () => [...(await db.execute(text)).tuples()]);
          if ("state" in actual && actual.state === "53200") {
            large += 1;
            actual = await outcome(async () => [...(await roomy.execute(text)).tuples()]);
          }
          if ("state" in actual && actual.state === "0A000") {
            unsupported += 1;
            continue;
          }
          // Either error, where there are two; else only the order of the conditions is open.
          const tolerated =
            "state" in expected
              ? failure &&
                ("state" in actual
                  ? ERRORS.has(actual.state)
                  : expected.state === "21000" && writer.singles > 0)
              : "state" in actual &&
                actual.state === "21000" &&
                writer.singles > 0 &&
                writer.scalars > 1;
          if (!tolerated) expect(actual, `${name}: ${sql}`).toEqual(expected);
          reach.reach(name);
          for (const state of writer.reached) reach.reach(state);
        }
        const [none = 0, , all = 0] = computedOnce;
        if (none > all) reach.reach("a CTE computed once for its size");
        if (all > 0) reach.reach("the rows of a subquery computed once");
      });
      await fc.assert(property, { seed, numRuns: STATEMENTS });
      expect(unsupported).toBeLessThanOrEqual((STATEMENTS * LIMITS.length) / 10);
      expect(large, "statements over the default memory").toBeLessThanOrEqual(
        (STATEMENTS * LIMITS.length) / 10,
      );
      reach.assertReached();
    } finally {
      await db.close();
      await roomy.close();
      for (const owner of owners) await owner.close();
      await pg.close();
    }
  },
  240_000,
);

it("computes the SELECT list only for the rows that a condition with now() keeps", async () => {
  const pg = new PGlite();
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const sql of [
      "CREATE TABLE o (id INTEGER PRIMARY KEY, day INTEGER, at TIMESTAMP)",
      "CREATE TABLE r (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, rate INTEGER, ts TIMESTAMP)",
      "INSERT INTO o VALUES (1, 5, '2020-01-01'), (2, 15, '2090-01-01'), (3, 25, '2020-01-01')",
      // The day 15 has a rate of 0, and two of them.
      "INSERT INTO r VALUES (1, 0, 10, 5, '2020-01-01'), (2, 10, 20, 0, '2020-01-01'), (3, 12, 20, 0, '2020-01-01'), (4, 20, 30, 4, '2020-01-01')",
    ]) {
      await pg.exec(sql);
      await db.execute(sql);
    }
    const of = (y: string): string => `${y}.a <= o.day AND ${y}.b > o.day`;
    const agree = async (sql: string): Promise<void> => {
      const actual = await outcome(async () => [...(await db.execute(sql)).tuples()]);
      const expected = await outcome(
        async () => (await pg.query(sql, [], { rowMode: "array" })).rows as unknown[][],
      );
      expect("rows" in expected && expected.rows, sql).toHaveLength(2);
      expect(actual, sql).toEqual(expected);
    };
    for (const condition of [
      `NOT EXISTS (SELECT 1 FROM r z WHERE ${of("z")} AND z.rate = 0 AND z.ts <= now())`,
      `EXISTS (SELECT 1 FROM r z WHERE ${of("z")} AND z.rate > 0 AND z.ts <= now())`,
      `EXISTS (SELECT 1 FROM r z WHERE ${of("z")} AND now() > o.at)`,
    ])
      for (const value of [
        `100 / r.rate FROM r WHERE ${of("r")}`,
        `100 / r.rate FROM r WHERE ${of("r")} ORDER BY r.a DESC LIMIT 1`,
        `sum(100 / r.rate) FROM r WHERE ${of("r")}`,
        `r.id FROM r WHERE ${of("r")}`,
      ]) {
        await agree(
          `SELECT o.id, (SELECT ${value})::integer AS v FROM o WHERE ${condition} ORDER BY o.id`,
        );
      }
    // The condition reads no clock, but a join before it does.
    for (const condition of [
      "EXISTS (SELECT 1 FROM o z WHERE z.day = o.day AND z.day <> 15)",
      "o.day IN (SELECT z.day FROM o z WHERE z.day <> 15)",
      `EXISTS (SELECT 1 FROM r z WHERE ${of("z")} AND z.rate > 0)`,
    ])
      await agree(
        `SELECT o.id, (SELECT r.id FROM r WHERE ${of("r")}) AS v FROM o LEFT JOIN o p ON p.id = o.id AND now() > p.at WHERE ${condition} ORDER BY o.id`,
      );
  } finally {
    await db.close();
    await owner.close();
    await pg.close();
  }
});

it("runs twenty subqueries beside each other in the memory of a small browser", async () => {
  const pg = new PGlite();
  const owner = await publicOwner({ capBytes: 2 ** 28 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const rows = (count: number, row: (at: number) => string): string =>
    Array.from({ length: count }, (_, at) => `(${row(at)})`).join(", ");
  try {
    for (const sql of [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)",
      "CREATE TABLE d (id INTEGER PRIMARY KEY, g INTEGER)",
      "CREATE TABLE l (id INTEGER PRIMARY KEY, t_id INTEGER, q INTEGER)",
      `INSERT INTO t VALUES ${rows(20, (at) => `${String(at + 1)}, ${String(1 + (at % 7))}`)}`,
      `INSERT INTO d VALUES ${rows(9, (at) => `${String(at + 1)}, ${String(at)}`)}`,
      `INSERT INTO l VALUES ${rows(60, (at) => `${String(at + 1)}, ${String(1 + (at % 20))}, ${String(1 + (at % 9))}`)}`,
    ]) {
      await pg.exec(sql);
      await db.execute(sql);
    }
    for (const form of [
      (at: string) =>
        `(SELECT max(l.q) FROM l WHERE l.t_id = t.id AND l.id > d.g + ${at}) > ${at} / 9`,
      (at: string) =>
        `NOT EXISTS (SELECT 1 FROM l WHERE l.t_id = t.id AND l.id > d.g + 50 + ${at})`,
      (at: string) => `t.a IN (SELECT l.q FROM l WHERE l.id > d.g + ${at} AND l.t_id < t.id + 9)`,
      (at: string) =>
        `EXISTS (SELECT 1 FROM l WHERE l.t_id = t.id AND EXISTS (SELECT 1 FROM l m WHERE m.q <> l.q AND m.id > d.g + ${at}))`,
    ]) {
      const where = Array.from({ length: 20 }, (_, at) => form(String(at))).join(" AND ");
      const sql = `SELECT t.id FROM t JOIN d ON d.id = t.a WHERE ${where}`;
      const run = await outcome(async () => [...(await db.execute(sql)).tuples()]);
      const expected = await outcome(
        async () => (await pg.query(sql, [], { rowMode: "array" })).rows as unknown[][],
      );
      expect("rows" in expected && expected.rows.length, sql).toBeGreaterThan(0);
      expect(run, sql).toEqual(expected);
    }
  } finally {
    await db.close();
    await owner.close();
    await pg.close();
  }
}, 120_000);

it("keeps the rows of a subquery on scratch pages past a sixteenth of a small cap", async () => {
  let spilled = 0;
  const complete = Reflect.get(CteRows.prototype, "complete");
  const completed = vi.spyOn(CteRows.prototype, "complete").mockImplementation(async function (
    this: CteRows,
  ) {
    await complete.call(this);
    spilled = Math.max(spilled, this.spilledBytes);
  });
  const pg = new PGlite();
  const owner = await publicOwner({ capBytes: 96 * 2 ** 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const sql of [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT, n INTEGER)",
      "CREATE INDEX t_k ON t (k)",
      "INSERT INTO t SELECT i, 'the text of a longer key, number ' || (i / 2), i % 7 FROM generate_series(1, 100000) AS g(i)",
    ]) {
      await pg.exec(sql);
      await db.execute(sql);
    }
    const one = (at: number): string =>
      `(SELECT count(*) FROM t y WHERE y.k = x.k AND y.id <> x.id + ${String(at)}) > ${String(at)}`;
    const sql = `SELECT count(*)::integer, sum(q.n)::integer, sum(q.m)::integer FROM (SELECT x.n, (SELECT max(y.n) FROM t y WHERE y.k = x.k AND y.id >= x.id) AS m FROM t x WHERE ${one(0)} AND ${one(1)}) q`;
    const actual = [...(await db.execute(sql)).tuples()].map((row) => [...row]);
    expect(actual).toEqual((await pg.query(sql, [], { rowMode: "array" })).rows);
    expect(spilled).toBeGreaterThan(0);
  } finally {
    completed.mockRestore();
    await db.close();
    await owner.close();
    await pg.close();
  }
}, 120_000);
