/**
 * EXISTS nested in EXISTS, against PostgreSQL (PGlite), and the planning work by depth.
 *
 * Law:
 * - EXISTS "is evaluated to determine whether it returns any rows", so "the output list of the
 *   subquery is normally unimportant", yet every name and type in it is checked
 *   (https://www.postgresql.org/docs/current/functions-subquery.html#FUNCTIONS-SUBQUERY-EXISTS).
 * - ORDER BY of SELECT DISTINCT names a selected expression, else 42P10
 *   (https://www.postgresql.org/docs/current/sql-select.html#SQL-DISTINCT). Two subqueries are one
 *   expression when all their parts are equal.
 *
 * An EXISTS that runs as a join is kept whole for that check, and what a subquery computes is kept
 * for that comparison. Each holds every EXISTS inside it, so a level that keeps its own copy of
 * them doubles the planning work.
 *
 * SELECT DISTINCT groups by the expressions of its select list, so each stands in two places. An
 * EXISTS whose list is `*` is bound late, and bound for each place it became two subqueries over
 * the same joins: a NOT EXISTS three levels in gave `false` for `true`, and from five or six
 * levels on the plan doubled with each level and was refused with 53200.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach, NESTED_EXISTS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const OPERATORS = ["=", "=", "<", "<>", "IS NOT DISTINCT FROM"] as const;
/** Select lists and conditions with a name or a type PostgreSQL refuses. */
const FAULTS = ["nosuch", "lower(5)", "t9.k", "k + true"] as const;
const FORMS = ["filter", "value", "distinct", "sort", "group"] as const;

interface Level {
  readonly not: boolean;
  readonly operator: (typeof OPERATORS)[number];
  /** How many levels out the condition reads. */
  readonly out: number;
  readonly select: string;
  readonly from: string;
}
type Chain = readonly Level[];

/** The condition of level `at` and everything inside it. No level reads a table before `first`. */
function render(chain: Chain, first = 0, at = 0): string {
  const level = chain[at];
  if (level === undefined) return "";
  const [own, outer] = [`t${String(at + 1)}`, `t${String(Math.max(first, at + 1 - level.out))}`];
  const rest = render(chain, first, at + 1);
  return `${level.not ? "NOT " : ""}EXISTS (SELECT ${level.select.replace("$", own)} FROM ${level.from} ${own} WHERE ${own}.k ${level.operator} ${outer}.id${rest === "" ? "" : ` AND ${rest}`})`;
}

function statement(form: (typeof FORMS)[number], a: string, b: string): string {
  switch (form) {
    case "filter":
      return `SELECT t0.id FROM t t0 WHERE ${a}`;
    case "value":
      return `SELECT t0.id, ${a} AS b FROM t t0`;
    case "distinct":
      return `SELECT DISTINCT ${a} AS b FROM t t0`;
    case "sort":
      return `SELECT DISTINCT ${a} AS b FROM t t0 ORDER BY ${b}`;
    case "group":
      return `SELECT ${a} AS b, count(*)::int AS n FROM t t0 GROUP BY ${b}`;
  }
}

/**
 * A correlated subquery in DISTINCT or GROUP BY is not supported (0A000), so those read no outer
 * row. A table nobody has looks like an outer one there, so it is refused with that code too.
 */
const firstOf = (form: (typeof FORMS)[number]) => (form === "filter" || form === "value" ? 0 : 1);

const level: fc.Arbitrary<Level> = fc.record({
  not: fc.boolean(),
  operator: fc.constantFrom(...OPERATORS),
  out: fc.constantFrom(1, 1, 1, 2, 3),
  select: fc.constantFrom("1", "2", "*", "$.*", "$.k", "1 / 0"),
  from: fc.constantFrom("t", "t", "u"),
});

const history = fc.record({
  form: fc.constantFrom(...FORMS),
  chain: fc.array(level, { minLength: 1, maxLength: 8 }),
  /** A fault in the select list of one level. */
  fault: fc.option(fc.record({ at: fc.nat(7), text: fc.constantFrom(...FAULTS) }), { freq: 3 }),
  /** What the second expression of `sort` and `group` has at one level, if not the same. */
  other: fc.option(fc.record({ at: fc.nat(7), level }), { freq: 2 }),
});

describe("nested EXISTS against PGlite", () => {
  let pg: PGlite, core: StorageCore;
  beforeAll(async () => {
    pg = new PGlite();
    core = await new StorageCore().open();
    for (const sql of [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER)",
      "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER)",
      "INSERT INTO t VALUES (1, 1), (2, 1), (3, 2), (4, NULL), (5, 4), (6, 9)",
      "INSERT INTO u VALUES (1, 2), (2, 6), (3, NULL)",
    ]) {
      await pg.exec(sql);
      await core.execute(sql);
    }
  }, 60_000);
  afterAll(async () => {
    await core.close();
    await pg.close();
  });

  const outcome = async (rows: () => Promise<ReadonlyArray<Record<string, unknown>>>) => {
    try {
      return (await rows()).map((row) => JSON.stringify(Object.values(row))).sort();
    } catch (error) {
      const { code, sqlState } = error as { code?: string; sqlState?: string };
      return sqlState ?? code ?? String(error);
    }
  };
  const inPostgres = (sql: string) =>
    outcome(async () => (await pg.query<Record<string, unknown>>(sql)).rows);
  // Eight levels that skip some, written twice, run in a database of 186 MiB. This store does not
  // fit a statement to its memory as a database does, and can refuse them with its own 256 MiB.
  const governor = new Governor(512 << 20);
  const inMinnow = (sql: string) =>
    outcome(async () => {
      const result = await core.execute(sql, [], undefined, governor);
      if (!("batches" in result)) throw new Error("Expected rows");
      return oracleRows(result);
    });

  const reach = createReach<string>("Nested EXISTS", NESTED_EXISTS_REACH);
  afterAll(() => {
    reach.assertReached();
  });
  it.each(seedsFor("next-nested-exists", [0xe151, 0xe152, 7501]))(
    "gives PostgreSQL's rows or its SQLSTATE at every depth (seed %i)",
    async (seed) => {
      await fc.assert(
        fc.asyncProperty(history, async ({ form, chain, fault, other }) => {
          reach.beginHistory();
          const text =
            firstOf(form) === 1 && fault?.text === "t9.k" ? "nosuch" : (fault?.text ?? "");
          const faultAt = fault === null ? -1 : fault.at % chain.length;
          const a = chain.map((item, at) => (at === faultAt ? { ...item, select: text } : item));
          const otherAt = other === null ? -1 : other.at % chain.length;
          const b = a.map((item, at) =>
            other !== null && at === otherAt && at !== faultAt ? other.level : item,
          );
          const sql = statement(form, render(a, firstOf(form)), render(b, firstOf(form)));
          const expected = await inPostgres(sql);
          expect(await inMinnow(sql), sql).toEqual(expected);

          const refused = typeof expected === "string";
          reach.reach(refused ? expected : `${form}, answered`);
          if (faultAt >= 4) reach.reach("a fault five levels in");
          if (chain.length >= 6 && !refused) reach.reach("six levels answered");
          const outermost = a[0]?.select;
          if ((form === "distinct" || form === "sort") && chain.length >= 4 && !refused)
            if (outermost === "*") reach.reach("DISTINCT of EXISTS (SELECT *), four levels");
            else if (outermost === "$.*")
              reach.reach("DISTINCT of EXISTS (SELECT t.*), four levels");
          if (form !== "sort" && form !== "group") return;
          const differs = JSON.stringify(a) !== JSON.stringify(b);
          if (faultAt < 0 && chain.length >= 4)
            if (!differs) reach.reach(`${form} by an equal expression, four levels`);
            else if (otherAt >= 3) reach.reach(`${form}: a difference four levels in`);
        }),
        { seed, interruptAfterTimeLimit: 90_000, markInterruptAsFailure: true, numRuns: 250 },
      );
    },
    120_000,
  );

  /** Lookups in every WeakMap, where planning keeps what it knows of each node. */
  const lookups = async (sql: string): Promise<number> => {
    const plain = Object.getOwnPropertyDescriptor(WeakMap.prototype, "get");
    if (plain === undefined) throw new Error("No WeakMap.prototype.get");
    const get = plain.value as (this: WeakMap<object, unknown>, key: object) => unknown;
    let calls = 0;
    Object.defineProperty(WeakMap.prototype, "get", {
      ...plain,
      value(this: WeakMap<object, unknown>, key: object) {
        calls++;
        return get.call(this, key);
      },
    });
    try {
      expect(await inMinnow(sql), sql).toBeInstanceOf(Array);
    } finally {
      Object.defineProperty(WeakMap.prototype, "get", plain);
    }
    return calls;
  };
  it.each(FORMS)("does not double the planning work with each level: %s", async (form) => {
    for (const [operator, select] of [
      ["=", "1"],
      ["<", "1"],
      ["=", "*"],
    ] as const) {
      const work = async (depth: number) => {
        const chain = Array.from({ length: depth }, (): Level => ({
          not: false,
          operator,
          out: 1,
          select,
          from: "t",
        }));
        const text = render(chain, firstOf(form));
        return lookups(statement(form, text, text));
      };
      const [seven, fourteen] = [await work(7), await work(14)];
      expect(seven).toBeGreaterThan(100);
      // Doubled with each level, it would be 128 times. It grows with the cube of the depth.
      expect(
        fourteen / seven,
        `${form} ${operator} ${select}: ${String(seven)}, ${String(fourteen)}`,
      ).toBeLessThan(12);
    }
  });
});
