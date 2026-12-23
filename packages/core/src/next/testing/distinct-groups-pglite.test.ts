/**
 * Aggregates with DISTINCT or ORDER BY in groups, against PostgreSQL. A small group is ordered in
 * memory and a long one by the external sort; where every aggregate is DISTINCT over the same
 * arguments, an inner GROUP BY removes the repeats first. The groups here are of one row, of a few,
 * and longer than the memory a group may use, and the same values repeat within and between them.
 */
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { SortOperator } from "../exec/sort.js";
import { createReach, DISTINCT_GROUPS_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ExpressionOracle, pick, quote, run } from "./expression-oracle.test.fixture.js";
import { StorageCore } from "./storage-core.js";

const oracle = new ExpressionOracle();
beforeAll(async () => {
  await oracle.open();
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(() => oracle.close());

const TEXTS = ["", "a", "b", "ab", "B", "é", "汉", "a,b", "x".repeat(300)];
/** Two long groups hold more values than a group may keep; the others hold up to a dozen rows. */
function row(id: number, random: () => number): string {
  const long = id % 4 === 0;
  const k = long ? id % 8 : 10 + Math.floor(random() * 60);
  const n = long ? id : Math.floor(random() * 6);
  const or = (value: string): string => (random() < 0.1 ? "NULL" : value);
  return `(${[
    String(id),
    String(k),
    or(quote(pick(random, ["red", "blue", "É"]))),
    or(String(n % 1700)),
    or(String(9007199254740990 + (n % 5))),
    or(`${String(n % 1300)}.25`),
    or(`${String(n % 7)}${n % 2 === 0 ? ".50000000000000000000001" : ""}`),
    or(pick(random, ["0.5", "2", "-1.25", "'NaN'", "'Infinity'", String(n / 4)])),
    or(quote(long && random() < 0.5 ? `v${String(n)}` : pick(random, TEXTS))),
    or(`DATE '2024-01-01'+${String(n % 40)}`),
    or(random() < 0.5 ? "true" : "false"),
    or(quote(`00000000-0000-0000-0000-${String(n % 9).padStart(12, "0")}`)),
  ].join(",")})`;
}
const COLUMNS = ["i", "b", "m", "n", "f", "t", "d", "o", "u"] as const;
type Name = (typeof COLUMNS)[number];
const SUMMED: ReadonlySet<Name> = new Set(["i", "b", "m", "n", "f"]);

interface Call {
  readonly sql: string;
  readonly states: readonly string[];
}
const direction = fc.constantFrom("", " DESC", " NULLS FIRST", " DESC NULLS LAST");
const distinctCall = (name: Name): fc.Arbitrary<Call> =>
  fc
    .tuple(
      fc.constantFrom("sum", "avg", "count", "array_agg", "string_agg", "json_agg", "min"),
      fc.option(direction, { nil: null }),
    )
    .map(([fn, order]) => {
      // MIN has no boolean or uuid form, and a sum needs a number.
      // Neither has JSON_AGG a form for a uuid here.
      const wanted =
        ((fn === "sum" || fn === "avg") && !SUMMED.has(name)) ||
        (fn === "min" && (name === "o" || name === "u")) ||
        (fn === "json_agg" && name === "u")
          ? "count"
          : fn;
      const ordered = ["array_agg", "string_agg", "json_agg"].includes(wanted) ? order : null;
      const by = (x: string): string => (ordered === null ? "" : ` ORDER BY ${x}${ordered}`);
      if (wanted === "string_agg") {
        const x = name === "t" ? "t" : `${name}::text`;
        return { sql: `string_agg(DISTINCT ${x},','${by(x)})`, states: ["joined"] };
      }
      return {
        sql: `${wanted}(DISTINCT ${name}${by(name)})`,
        states: [
          wanted === "sum" || wanted === "avg" ? "sum of a set" : "",
          wanted === "array_agg" ? "array" : "",
          wanted === "json_agg" ? "JSON array" : "",
          ordered === null ? "" : "ordered set",
        ].filter((state) => state !== ""),
      };
    });
const orderedCall: fc.Arbitrary<Call> = fc
  .tuple(
    fc.constantFrom("array_agg(i", "string_agg(t,'|'", "json_agg(m", "array_agg(t"),
    fc.constantFrom(...COLUMNS),
    direction,
  )
  .map(([call, name, by]) => ({
    sql: `${call} ORDER BY ${name}${by},id)`,
    states: ["ordered values"],
  }));
/** Two arguments: a repeat is a pair, so beside another aggregate of `t` there are two sets. */
const pairCall: fc.Arbitrary<Call> = fc
  .constantFrom("", " ORDER BY t,c", " ORDER BY c DESC,t")
  .map((by) => ({ sql: `string_agg(DISTINCT t,c${by})`, states: ["set of pairs"] }));
const plainCall: fc.Arbitrary<Call> = fc
  .constantFrom("count(*)", "sum(m)", "max(t)", "string_agg('x','')")
  .map((sql) => ({ sql, states: ["beside a plain aggregate"] }));
const plainOf = (name: Name): Call => ({
  sql: `count(${name})`,
  states: ["beside a plain aggregate"],
});
const calls: fc.Arbitrary<readonly Call[]> = fc.oneof(
  {
    weight: 4,
    arbitrary: fc
      .constantFrom(...COLUMNS, "t", "t", "t")
      .chain((name) =>
        fc.array(
          fc.oneof(
            { weight: 4, arbitrary: distinctCall(name) },
            { weight: 1, arbitrary: fc.constant(plainOf(name)) },
            { weight: name === "t" ? 2 : 0, arbitrary: pairCall },
          ),
          { minLength: 1, maxLength: 3 },
        ),
      )
      .map((list) =>
        list.length > 1 ? [{ sql: "", states: ["several over one argument"] }, ...list] : list,
      ),
  },
  {
    weight: 1,
    arbitrary: fc.tuple(
      fc.constantFrom("count(DISTINCT t)", "count(DISTINCT c)").map((sql) => ({ sql, states: [] })),
      pairCall,
    ),
  },
  {
    weight: 3,
    arbitrary: fc.array(
      fc.oneof(fc.constantFrom(...COLUMNS).chain(distinctCall), orderedCall, plainCall),
      { minLength: 1, maxLength: 3 },
    ),
  },
);

it.each(seedsFor("next-distinct-groups", [0xd151, 0xd152]))(
  "orders and removes repeats as PostgreSQL does (seed %i)",
  async (seed) => {
    const reach = createReach<string>("DISTINCT and ORDER BY in groups", DISTINCT_GROUPS_REACH);
    const random = mulberry32(seed),
      name = `g${String(seed)}`;
    await oracle.both(
      `CREATE TABLE ${name}(id INTEGER PRIMARY KEY,k INTEGER,c TEXT,i INTEGER,b BIGINT,m NUMERIC(10,2),n NUMERIC,f DOUBLE PRECISION,t TEXT,d DATE,o BOOLEAN,u UUID)`,
    );
    for (let from = 0; from < 12_000; from += 400) {
      const rows = Array.from({ length: 400 }, (_, k) => row(from + k, random));
      await oracle.both(`INSERT INTO ${name} VALUES ${rows.join(",")}`);
      // The first half is read from segments, the second from recent rows.
      if (from === 5600) await oracle.flush();
    }
    const sorts = vi.spyOn(SortOperator.prototype, "finish");
    await fc.assert(
      fc.asyncProperty(
        calls,
        fc.constantFrom("k", "k", "c", "k,c", null),
        fc.constantFrom("", "", " WHERE id%5<>1", " WHERE id<9"),
        fc.boolean(),
        run,
        async (list, group, where, filter, how) => {
          reach.beginHistory();
          const picked = list.filter(({ sql }) => sql !== "");
          const columns = picked.map(
            ({ sql }, k) =>
              // PGlite parses JSON and dates; as text they are compared exactly.
              `(${sql}${filter && k === 0 ? " FILTER(WHERE id%7<>3)" : ""})${/^json|DISTINCT d\b/u.test(sql) ? "::text" : ""} a${String(k)}`,
          );
          sorts.mockClear();
          const result = await oracle.compare(
            group === null
              ? `SELECT ${columns.join(",")} FROM ${name}${where}`
              : `SELECT ${group},${columns.join(",")} FROM ${name}${where} GROUP BY ${group} ORDER BY ${group}`,
            how,
          );
          if ("state" in result) return;
          const pairs = picked.findIndex(({ states }) => states.includes("set of pairs"));
          if (
            pairs > 0 &&
            picked.slice(0, pairs).some(({ sql }) => sql.startsWith("count(DISTINCT"))
          )
            reach.reach("a set before a set of pairs");
          for (const { states } of list) for (const state of states) reach.reach(state);
          if (filter) reach.reach("FILTER");
          if (group === null) reach.reach("one group");
          if (sorts.mock.calls.length > 3) reach.reach("group sorted on disk or in runs");
          if (how.spool) reach.reach("spooled plan");
        },
      ),
      { seed, numRuns: 140 },
    );
    reach.assertReached();
  },
  240000,
);

it("sorts small groups without an external sort for each", async () => {
  const core = await new StorageCore().open();
  try {
    await core.execute(
      "CREATE TABLE s(id INTEGER PRIMARY KEY,k INTEGER,q INTEGER,t TEXT,m NUMERIC(9,2))",
    );
    await core.execute(
      "INSERT INTO s SELECT i,i%400,i%7,'t'||(i%5)::text,i%9 FROM generate_series(1,4000) x(i)",
    );
    const sorts = vi.spyOn(SortOperator.prototype, "finish");
    for (const calls of [
      "sum(DISTINCT q)",
      "avg(DISTINCT m)",
      "array_agg(DISTINCT q)",
      "string_agg(DISTINCT t,',')",
      "json_agg(DISTINCT t)",
      "string_agg(DISTINCT t,',' ORDER BY t DESC),count(*)",
      "array_agg(DISTINCT q),sum(m)",
      "string_agg(t,',' ORDER BY id),array_agg(q ORDER BY m,id)",
      "sum(DISTINCT q),sum(DISTINCT m)",
      "sum(DISTINCT q),avg(DISTINCT q),array_agg(DISTINCT q)",
    ]) {
      sorts.mockClear();
      await core.execute(`SELECT k,${calls} FROM s GROUP BY k`);
      expect(sorts.mock.calls.length, calls).toBeLessThan(10);
    }
  } finally {
    await core.close();
  }
});
