/**
 * Statements at the limits of what a plan copies (engine/query.ts `copyLimits`): CTEs that read
 * each other several times, and correlated subqueries beside each other.
 *
 * Law (PostgreSQL documentation, 7.8 "WITH Queries" and 4.2.14 "Expression Evaluation Rules"): a
 * CTE gives every reference the same rows, copied into the query or computed once. So the limits
 * change how a statement is computed and never its rows: each statement runs at several, from
 * nothing copied to the ordinary ones, and PostgreSQL's rows are the authority for all. One thing
 * is left open, as it is there: which condition is tested first, so whether a subquery of more than
 * one row (21000) is met for a row that another condition leaves out. Two things are not open here:
 * a plain condition, EXISTS and IN do leave out the rows of such a subquery, and only the rows that
 * the WHERE keeps have a SELECT list. So an error where PostgreSQL returns rows is accepted only for
 * a subquery of one row beside another scalar subquery in a WHERE.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterEach, expect, it } from "vitest";
import { copyLimits } from "../../engine/query.js";
import { createReach, PLAN_GROWTH_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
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
  { name: "nothing copied", cte: 0, cteReadOnce: 0, ctePerCharacter: 0, probeFilters: 0 },
  { name: "a part copied", cte: 60, cteReadOnce: 60, ctePerCharacter: 0, probeFilters: 40 },
  { name: "CTEs copied, no filters", ...copyLimits, probeFilters: 0 },
  { name: "ordinary", ...copyLimits },
] as const;
const ordinary = { ...copyLimits };
afterEach(() => {
  Object.assign(copyLimits, ordinary);
});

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
  /** The condition that leaves out the key `u` has twice, for a subquery in the SELECT list. */
  guard: { readonly sql: string; readonly state: Reached } | undefined;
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
    const from = of.sources.map(({ source, left }, at) => {
      const entry = `${this.source(source)} ${aliases[at] ?? ""}`;
      if (at === 0) return entry;
      return ` ${left ? "LEFT " : ""}JOIN ${entry} ON ${aliases[at] ?? ""}.id = ${aliases[at - 1] ?? ""}.${left ? "n" : "id"}`;
    });
    const last = aliases.at(-1) ?? first;
    const conditions = of.conditions.map((one) => this.condition(one, aliases));
    if (of.conditions.length > 2) this.reached.add("three subqueries beside each other");
    if (listed) {
      const y = `y${String((this.#name += 1))}`;
      const equal = of.materialized === 3;
      const key = equal ? `${y}.k = ${first}.k` : `${y}.k >= ${first}.k AND ${y}.k <= ${first}.k`;
      this.guard = {
        sql: `EXISTS (SELECT 1 FROM t ${y} WHERE ${key} AND ${y}.k <> 2)`,
        state: equal ? "equal keys leave out a row of 21000" : "a range leaves out a row of 21000",
      };
      conditions.push(this.guard.sql);
    }
    const where = conditions.join(" AND ");
    const rest = `FROM ${from.join("")}${where === "" ? "" : ` WHERE ${where}`}`;
    if (listed) {
      const y = `y${String((this.#name += 1))}`;
      return `SELECT ${first}.id, ${last}.n, (SELECT ${y}.n FROM u ${y} WHERE ${y}.k >= ${first}.k AND ${y}.k <= ${first}.k AND ${y}.id <> ${last}.id + 9) AS k ${rest}`;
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
      body = `SELECT * FROM (${body}) s UNION SELECT r.id + 1, r.n, y.k FROM ${name} r JOIN ${this.source(of.materialized)} y ON y.id = r.id WHERE r.id < 6`;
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
    const body = this.block(query, place > 0 && query.materialized > 2);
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
    const owner = await publicOwner({ capBytes: 2 ** 34 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    let unsupported = 0;
    const rowsOf = async (sql: string): Promise<unknown[][]> =>
      (await pg.exec(sql, { rowMode: "array" })).at(-1)?.rows as unknown as unknown[][];
    try {
      for (const sql of SETUP) {
        await pg.exec(sql);
        await db.execute(sql);
      }
      const property = fc.asyncProperty(statements, async (drawn) => {
        reach.beginHistory();
        const writer = new Writer();
        const sql = writer.statement(drawn);
        const expected = await outcome(() => rowsOf(sql));
        const { guard } = writer;
        if (guard !== undefined && "rows" in expected) {
          const unguarded = sql.replace(guard.sql, "TRUE");
          const { state } = { state: undefined, ...(await outcome(() => rowsOf(unguarded))) };
          if (state === "21000") reach.reach(guard.state);
        }
        for (const { name, ...limits } of LIMITS) {
          Object.assign(copyLimits, limits);
          // A comment: the plan of the same text is kept.
          const actual = await outcome(async () => [
            ...(await db.execute(`${sql} -- ${name}`)).tuples(),
          ]);
          if ("state" in actual && actual.state === "0A000") {
            unsupported += 1;
            continue;
          }
          const [failed, returned] = "state" in expected ? [expected, actual] : [actual, expected];
          const open =
            "state" in failed &&
            failed.state === "21000" &&
            "rows" in returned &&
            (failed === expected || (writer.singles > 0 && writer.scalars > 1));
          if (!open) expect(actual, `${name}: ${sql}`).toEqual(expected);
          reach.reach(name);
          for (const state of writer.reached) reach.reach(state);
        }
      });
      await fc.assert(property, { seed, numRuns: STATEMENTS });
      expect(unsupported).toBeLessThanOrEqual((STATEMENTS * LIMITS.length) / 10);
      reach.assertReached();
    } finally {
      await db.close();
      await owner.close();
      await pg.close();
    }
  },
  240_000,
);
