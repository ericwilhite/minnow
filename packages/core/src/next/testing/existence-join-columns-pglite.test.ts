/**
 * EXISTS, NOT EXISTS, IN, NOT IN, ANY and ALL as joins that leave out the columns nothing reads
 * (exec/plan.ts `unusedOf`), against PostgreSQL.
 *
 * Law (PostgreSQL documentation, 9.24): EXISTS is true where the subquery returns a row; IN,
 * ANY and ALL are NULL where a NULL decides. Which columns a query reads never changes its rows.
 *
 * Generated: rows with NULLs and long texts on both sides; one or two of the forms, in WHERE or
 * in the select list; conditions over one side, both or neither, on numbers and texts, with equal
 * keys or without; the subquery and the outer query over one table or a join, an outer one too; any
 * columns of the outer rows, ordered by one that may not be selected. Every eighth query is
 * an EXISTS or NOT EXISTS over more rows than its memory holds.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, EXISTENCE_JOIN_COLUMNS_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { HashJoin } from "../exec/join.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(90_000) });

const QUERIES = 48;
const reach = createReach("existence join columns", EXISTENCE_JOIN_COLUMNS_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
afterEach(() => {
  vi.restoreAllMocks();
});

/** Conditions over the outer row `a` and the subquery's `b`, or `c` where it is a join. */
const CONDITIONS = [
  "b.v > a.v",
  "b.body < a.body",
  "length(b.body) > 60",
  "b.v + a.v > 20",
  "a.body LIKE '%7%'",
  "coalesce(b.v, 3) <> coalesce(a.v, 4)",
];
const JOINED_CONDITIONS = ["c.body > a.body", "c.v IS NULL OR c.v < a.v", "length(c.body) > b.v"];
/** Over `o` too, which the outer query joins to `a`. */
const OUTER_CONDITIONS = ["o.body > b.body", "o.v + a.v > b.v", "length(o.body) > length(a.body)"];

it.each(seedsFor("next-existence-join-columns", [0xd311, 0xd312, 0xd313, 0xd314]))(
  "finds the rows PostgreSQL does, whatever a query reads of them (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(from: readonly T[]): T => from[pick(from.length)] as T;

    let joins: HashJoin[] = [];
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const { probe } = HashJoin.prototype;
    vi.spyOn(HashJoin.prototype, "probe").mockImplementation(function (this: HashJoin, downstream) {
      joins.push(this);
      return probe.call(this, downstream);
    });

    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
    const roomy = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 1024 << 20,
    });
    const tight = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 40 << 20,
    });
    try {
      const all = async (sql: string): Promise<void> => {
        for (const db of [roomy, tight]) await db.execute(sql);
        await pg.exec(sql);
      };
      for (const [table, rows] of [
        ["a", 220],
        ["b", 180],
        ["c", 60],
      ] as const) {
        const nullable = (value: string): string => (chance(0.08) ? "NULL" : value);
        const values = Array.from(
          { length: rows },
          (_, id) =>
            `(${[
              id,
              nullable(String(pick(40))),
              nullable(String(pick(20))),
              nullable(`'${String(pick(90))}${table.repeat(10 + pick(110))}'`),
            ].join(", ")})`,
        );
        await all(`CREATE TABLE ${table} (id INT PRIMARY KEY, k INT, v INT, body TEXT)`);
        await all(`INSERT INTO ${table} VALUES ${values.join(", ")}`);
        await all(`CREATE TABLE ${table}_many (id INT PRIMARY KEY, k INT, v INT, body TEXT)`);
        await all(
          `INSERT INTO ${table}_many SELECT g, CASE WHEN g % 11 > 0 THEN g * 7 % 9000 END, g % 23, repeat('${table}', g % 900) || g FROM generate_series(1, ${String(rows * 200)}) s(g)`,
        );
      }

      /** One of the forms over the outer row `a`, true, false or NULL. */
      const existence = (many: string, outerJoin: boolean): string => {
        const joined = many === "" && chance(0.35);
        const from = joined
          ? `b${many} b ${one(["JOIN", "LEFT JOIN"])} c${many} c ON c.k = b.k`
          : `b${many} b`;
        if (many === "" && chance(0.2)) {
          const compared = one([["v"], ["body"], ["k", "v"], ["v", "body"]]);
          const of = (table: string): string => compared.map((c) => `${table}.${c}`).join(", ");
          return `(${of("a")}) ${one(["<", ">", "<>"])} ${one(["ANY", "ALL"])} (SELECT ${of("b")} FROM ${from}${one(["", " WHERE b.v > 15", " WHERE b.k IS NULL"])})`;
        }
        const conditions = [
          ...CONDITIONS,
          ...(joined ? JOINED_CONDITIONS : []),
          ...(outerJoin ? OUTER_CONDITIONS : []),
        ];
        const where: string[] = [];
        for (let n = pick(3); n > 0; n--) where.push(`(${one(conditions)})`);
        if (many === "" && chance(0.5)) {
          const text = where.length === 0 ? "" : ` WHERE ${where.join(" AND ")}`;
          return `a.k ${one(["IN", "NOT IN"])} (SELECT b.k FROM ${from}${text})`;
        }
        // Without equal keys every pair of rows is asked: only the few rows are.
        if (many !== "" || where.length === 0 || chance(0.8)) where.unshift("b.k = a.k");
        return `${one(["", "NOT "])}EXISTS (SELECT ${one(["1", "*", "b.body"])} FROM ${from} WHERE ${where.join(" AND ")})`;
      };

      for (let q = 0; q < QUERIES; q++) {
        reach.beginHistory();
        const many = q % 8 === 7 ? "_many" : "";
        const below = many === "" && chance(0.3) ? one(["JOIN", "LEFT JOIN"]) : null;
        const outer = `a${many} a${below === null ? "" : ` ${below} c${many} o ON o.id = a.v`}`;
        const columns = ["a.id", "a.k", "a.v", "a.body", ...(below === null ? [] : ["o.body"])];
        const flag = chance(0.4);
        const select = columns.filter(() => chance(0.4));
        const tests = Array.from({ length: many === "" && chance(0.25) ? 2 : 1 }, () =>
          existence(many, below !== null),
        );
        const list = [...select, ...(flag ? tests : [])];
        const where = flag ? "" : ` WHERE ${tests.join(one([" AND ", " AND NOT "]))}`;
        const order = `${one(["a.id", "a.body, a.id"])}${many === "" ? "" : " LIMIT 500"}`;
        const sql = chance(0.2)
          ? `SELECT count(*)::int, count(length(${one(columns)}::text))::int FROM ${outer}${where}`
          : `SELECT ${list.length === 0 ? "a.v" : list.join(", ")} FROM ${outer}${where} ORDER BY ${order}`;
        const { rows: expected } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
        joins = [];
        const actual = (await (many === "" ? roomy : tight).query(sql)).tuples();
        expect(actual, sql).toEqual(expected);

        const texts = (
          types: ReadonlyArray<{ readonly kind: string }>,
          columns: readonly number[],
        ) => columns.filter((c) => types[c]?.kind === "text").length;
        const all = (types: readonly unknown[]) => types.map((_, c) => c);
        const existences = joins.filter(({ spec }) => ["semi", "anti", "mark"].includes(spec.kind));
        for (const { spec, profile } of existences) {
          const { probeTypes, buildTypes, unusedProbe = [], unusedBuild = [] } = spec;
          const conditioned = spec.residual !== null || (spec.filter ?? null) !== null;
          const kind = spec.kind as "semi" | "anti" | "mark";
          reach.reach(`${kind} join`);
          if (conditioned) reach.reach(`${kind} join with a condition`);
          if (!sql.includes("b.k = a.k") && kind !== "mark" && !sql.includes(" IN ("))
            reach.reach("no equal keys");
          if (unusedProbe.length === probeTypes.length && unusedBuild.length === buildTypes.length)
            reach.reach("nothing gathered");
          if (texts(probeTypes, unusedProbe) > 0) reach.reach("a text of the outer rows left out");
          if (texts(buildTypes, unusedBuild) > 0) reach.reach("a text of the subquery left out");
          if (
            texts(probeTypes, all(probeTypes)) > texts(probeTypes, unusedProbe) &&
            !list.includes("a.body")
          )
            reach.reach("a text only the condition reads");
          if (texts(probeTypes, all(probeTypes)) - texts(probeTypes, unusedProbe) === 2)
            reach.reach("a condition over both tables of the outer query");
          if (profile.spilledBytes > 0) reach.reach("spilled");
        }
        if (existences.length > 1) reach.reach("two existence joins");
        for (const { spec } of joins)
          if (
            (spec.unusedBuild ?? []).length + (spec.unusedProbe ?? []).length > 0 &&
            existences.length > 0
          ) {
            if (spec.kind === "inner") reach.reach("a join below that is asked for less");
            if (spec.kind === "left") reach.reach("an outer join below that is asked for less");
          }
        if (flag && expected.some((row) => row.at(-1) === null)) reach.reach("a NULL answer");
      }
    } finally {
      await roomy.close();
      await tight.close();
    }
  },
);
