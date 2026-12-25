/**
 * Statements that name a CTE, a view or a subquery several times, against PostgreSQL. The groups,
 * windows and distinct rows such a statement repeats are computed once and read by every use
 * (lower/shared-rows.ts, exec/shared-rows.ts), unless a use differs, or the rows do not fit or are
 * given back. So the uses here are equal, narrowed by a filter, nested and correlated, and some
 * runs refuse the rows part way or take them back between two readers.
 */
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { RowsRefused, SharedRows } from "../exec/shared-rows.js";
import { createReach, SHARED_ROWS_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { ExpressionOracle, pick, PLAIN, quote, run } from "./expression-oracle.test.fixture.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const oracle = new ExpressionOracle();
beforeAll(async () => {
  await oracle.open();
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(() => oracle.close());

const WORDS = ["a", "b", "B", "", "é", "🦊", "a long enough word to leave a view", "10", "9"];

function row(id: number, random: () => number): string {
  const n = Math.floor(random() * 400) - 90;
  const or = (value: string): string => (random() < 0.1 ? "NULL" : value);
  return `(${[
    String(id),
    or(String(Math.floor(random() * 40))),
    or(quote(pick(random, WORDS))),
    or(`${String(n)}.${pick(random, ["05", "25", "50", "99"])}`),
    or(pick(random, ["'NaN'", `${String(n)}.125`, `${String(n)}000000000000000000000.5`])),
    or(pick(random, ["'-0'", "0", "'NaN'", "'Infinity'", String(n / 8)])),
  ].join(",")})`;
}

interface Body {
  readonly name: string;
  /** Rows of `k`, a value `v` and a text `w`. */
  readonly sql: (table: string) => string;
  readonly joins?: true;
}
/** More rows than a batch holds, so a refusal can come part way. */
const SEVERAL_BATCHES: Body = {
  name: "windows",
  sql: (t) =>
    `SELECT k,row_number() OVER (ORDER BY m,id,c) v,s w FROM ${t} CROSS JOIN (VALUES (0),(1)) x(c)`,
};
const BODIES: readonly Body[] = [
  {
    name: "groups",
    sql: (t) => `SELECT k,sum(m) v,min(s) w FROM ${t} GROUP BY k`,
  },
  {
    name: "groups",
    sql: (t) => `SELECT k,max(f) v,max(s) w FROM ${t} WHERE id%7<>0 GROUP BY k`,
  },
  {
    // Joined text may grow, so a core that spools computes it in phases of the statement.
    name: "groups",
    joins: true,
    sql: (t) => `SELECT k,sum(m) v,max(s||'-'||k::text) w FROM ${t} GROUP BY k`,
  },
  {
    name: "growing values",
    sql: (t) => `SELECT k,avg(x) v,string_agg(s,',' ORDER BY id) w FROM ${t} GROUP BY k`,
  },
  {
    name: "grouping sets",
    sql: (t) =>
      `SELECT coalesce(k,-1-grouping(k)) k,count(*)+sum(m) v,s w FROM ${t} GROUP BY GROUPING SETS((k),(s),())`,
  },
  {
    name: "distinct rows",
    sql: (t) => `SELECT DISTINCT k,m v,s w FROM ${t} WHERE id%3=0`,
  },
  // The columns after a repeated key are kept in other places than the grouping computes them in.
  {
    name: "repeated keys",
    sql: (t) => `SELECT k,sum(m)+max(j) v,min(s) w FROM (SELECT *,k j FROM ${t}) x GROUP BY k,j`,
  },
  {
    name: "repeated distinct keys",
    sql: (t) => `SELECT DISTINCT k,k v,s w FROM ${t} WHERE id%3=0`,
  },
  {
    name: "windows",
    sql: (t) =>
      `SELECT k,sum(m) OVER (PARTITION BY k ORDER BY id) v,lag(s) OVER (PARTITION BY k ORDER BY id) w FROM ${t} WHERE id%2=0`,
  },
  {
    name: "windows",
    sql: (t) => `SELECT k,row_number() OVER (ORDER BY m,id) v,s w FROM ${t}`,
  },
  SEVERAL_BATCHES,
  {
    name: "an error",
    sql: (t) => `SELECT k,1/(sum(id)-sum(id)) v,min(s) w FROM ${t} GROUP BY k`,
  },
];
const body = fc.constantFrom(...BODIES);

/** A statement over `m` and `n` with a total order; `once` when every use reads all of `m`. */
interface Use {
  readonly name: string;
  readonly sql: string;
  readonly once: boolean;
}
const SCALARS: Use = {
  name: "scalar subqueries",
  sql: "SELECT (SELECT max(v)::text FROM m) a,(SELECT min(w) FROM m) b,count(*)::text c FROM m",
  once: true,
};
const USES: readonly Use[] = [
  SCALARS,
  {
    name: "compared with its own average",
    sql: "SELECT k,v::text v,w FROM m WHERE v>(SELECT avg(v) FROM m) ORDER BY m.v,k,w",
    once: true,
  },
  {
    name: "joined with itself",
    sql: "SELECT a.k,count(*)::text n,max(b.v)::text v FROM m a JOIN m b ON a.k=b.k-1 GROUP BY a.k ORDER BY a.k",
    once: true,
  },
  {
    name: "joined with itself",
    sql: "SELECT a.k,a.v::text v,b.w FROM m a LEFT JOIN m b ON a.k=b.k+1 AND a.v<b.v ORDER BY a.k,a.v,a.w,b.w,b.v LIMIT 300",
    once: true,
  },
  {
    name: "set operation",
    sql: "SELECT 1 o,max(v)::text v FROM m UNION ALL SELECT 2,min(v)::text FROM m UNION ALL SELECT 3,max(w) FROM m ORDER BY 1",
    once: true,
  },
  {
    name: "set operation",
    sql: "SELECT k,w,v::text v FROM m EXCEPT SELECT k+1,w,v::text FROM m ORDER BY 1,2,3",
    once: true,
  },
  {
    name: "one use narrowed",
    sql: "SELECT (SELECT count(*)::text FROM m WHERE k=3) a,(SELECT max(v)::text FROM m) b,(SELECT max(w) FROM m) c",
    once: false,
  },
  {
    name: "a use per row",
    sql: "SELECT a.k,a.v::text v,(SELECT count(*)::text FROM m b WHERE b.k<=a.k AND b.v<a.v) n FROM m a WHERE a.k<6 ORDER BY a.k,a.v,a.w",
    once: false,
  },
  {
    name: "stops early",
    sql: "SELECT EXISTS(SELECT 1 FROM m WHERE k>2) a,(SELECT count(*)::text FROM (SELECT k FROM m LIMIT 5) l) b,(SELECT max(v)::text FROM m) c",
    once: false,
  },
  {
    name: "a CTE over the CTE",
    sql: "SELECT a.k,a.t::text t,m.v::text v FROM n a JOIN m ON a.k=m.k WHERE a.t>=(SELECT avg(t) FROM n) ORDER BY a.k,a.t,m.v,m.w LIMIT 300",
    once: true,
  },
  {
    name: "correlated",
    sql: "SELECT o.k,o.v::text v,(SELECT max(m) FROM $t WHERE $t.k=o.k)::text a,(SELECT max(m) FROM $t WHERE $t.k=o.k)::text b,(SELECT count(*) FROM $t WHERE $t.k<o.k AND id%5<>o.k)::text c,(SELECT count(*) FROM $t WHERE $t.k<o.k AND id%5<>o.k)::text d FROM m o WHERE o.k<5 ORDER BY 1,2 LIMIT 40",
    once: false,
  },
];
const use = fc.constantFrom(...USES);

it.each(seedsFor("next-shared-rows", [0x5a01, 0x5a02]))(
  "gives every use of a repeated subquery the rows PostgreSQL does (seed %i)",
  async (seed) => {
    const reach = createReach<string>("shared rows", SHARED_ROWS_REACH);
    const random = mulberry32(seed),
      name = `t${String(seed)}`;
    await oracle.both(
      `CREATE TABLE ${name}(id INTEGER PRIMARY KEY,k INTEGER,s TEXT,m NUMERIC(12,2),x NUMERIC,f DOUBLE PRECISION)`,
    );
    for (let from = 0; from < 1200; from += 400) {
      const rows = Array.from({ length: 400 }, (_, k) => row(from + k, random));
      await oracle.both(`INSERT INTO ${name} VALUES ${rows.join(",")}`);
      if (from === 400) await oracle.flush();
    }
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
    const { append, read } = SharedRows.prototype;
    let appended = 0,
      reads = 0;
    let trouble: "none" | "refused" | "given back" = "none";
    vi.spyOn(SharedRows.prototype, "append").mockImplementation(function (
      this: SharedRows,
      ...args
    ) {
      if (trouble === "refused" && ++appended > 1) throw new RowsRefused();
      append.apply(this, args);
    });
    vi.spyOn(SharedRows.prototype, "read").mockImplementation(function (this: SharedRows, ...args) {
      reads++;
      // Someone waits for memory from now on, so the engine gives the rows back by its own rule:
      // when the last operator that reads them leaves.
      if (trouble === "given back") vi.spyOn(this.grant, "tryGrow").mockReturnValue(false);
      return read.apply(this, args);
    });
    await fc.assert(
      fc.asyncProperty(
        body,
        use,
        fc.constantFrom("a CTE", "a CTE", "a view", "subqueries"),
        fc.constantFrom("none", "none", "none", "refused", "given back"),
        run,
        async (rows, statement, form, problem, how) => {
          reach.beginHistory();
          const source = rows.sql(name),
            over = "SELECT k,count(*)+max(v) t FROM m GROUP BY k";
          let sql = statement.sql.replaceAll("$t", name);
          if (form === "subqueries" && !/ (FROM|JOIN) n\b/u.test(sql))
            sql = sql.replaceAll(
              /(FROM|JOIN) m( [abo]\b)?/gu,
              (_, word: string, alias?: string) => `${word} (${source}) ${alias ?? "m"}`,
            );
          else if (form === "a view") {
            await oracle.both(`CREATE VIEW m AS ${source}`);
            sql = `WITH n AS (${over}) ${sql}`;
          } else sql = `WITH m AS (${source}),n AS (${over}) ${sql}`;
          appended = reads = 0;
          trouble = problem;
          let result;
          try {
            result = await oracle.compare(sql, how);
          } finally {
            trouble = "none";
            if (form === "a view") await oracle.both("DROP VIEW m");
          }
          reach.reach(statement.name);
          if (rows.name === "growing values") reach.reach(rows.name);
          reach.reach(form);
          if ("state" in result) {
            reach.reach("an error");
            return;
          }
          if (problem === "none") {
            // Phases compute values that grow, and a filter goes below DISTINCT, in one use.
            const alone =
              rows.name === "growing values" ||
              (how.spool && rows.joins === true) ||
              (rows.name.includes("distinct") &&
                statement.name === "compared with its own average");
            if (statement.once && !alone)
              expect(reads, `${sql}\nreads of shared rows`).toBeGreaterThan(1);
            if (reads > 1) reach.reach(`${rows.name} kept`);
            if (reads > 1 && how.hurried) reach.reach("stops and resumes");
          } else if (appended > 1 && reads === 0) reach.reach("refused part way");
          else if (problem === "given back" && reads === 1) reach.reach("given back between uses");
        },
      ),
      {
        seed,
        numRuns: 160,
        examples: [[SEVERAL_BATCHES, SCALARS, "a CTE", "refused", PLAIN]],
      },
    );
    reach.assertReached();
  },
  240000,
);

it("computes repeated subqueries of writes and trigger bodies as PostgreSQL does", async () => {
  const { pg } = oracle,
    fixture = await publicOwner(),
    db = new MinnowDatabaseClient(fixture.client, { ready: Promise.resolve() });
  const both = async (sql: string, inPostgres = sql) => {
    await pg.exec(inPostgres);
    await db.execute(sql);
  };
  const M = "WITH m AS (SELECT k,sum(v) s,count(*) n FROM src GROUP BY k)",
    sums = "(SELECT k,sum(v) s FROM src GROUP BY k)",
    follow = `UPDATE log SET s=s+NEW.s,n=n+NEW.k WHERE k IN (SELECT a.k FROM ${sums} a JOIN ${sums} b ON a.k=b.k+1 WHERE a.s>b.s)`;
  try {
    await both("CREATE TABLE src(id INTEGER PRIMARY KEY,k INTEGER NOT NULL,v INTEGER NOT NULL)");
    await both("CREATE TABLE log(k INTEGER PRIMARY KEY,s BIGINT,n BIGINT)");
    await both("CREATE TABLE done(k INTEGER PRIMARY KEY,s BIGINT,r BIGINT)");
    await both("INSERT INTO src SELECT g,g%50,(g*7919)%1009 FROM generate_series(1,3000) x(g)");
    await both("INSERT INTO log SELECT g,0,0 FROM generate_series(0,60) x(g)");
    await both(
      `CREATE TRIGGER follow AFTER INSERT ON done FOR EACH ROW BEGIN ${follow}; END`,
      `CREATE FUNCTION follow_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${follow}; RETURN NEW; END $$; CREATE TRIGGER follow AFTER INSERT ON done FOR EACH ROW EXECUTE FUNCTION follow_f()`,
    );
    for (const sql of [
      `INSERT INTO done ${M} SELECT a.k,a.s,b.s FROM m a JOIN m b ON a.k=b.k+1 WHERE a.s>b.s`,
      // The table it reads twice is the one it writes: both reads see it as it was.
      "INSERT INTO src SELECT 10000+a.k,a.k,(a.s-b.s)::integer FROM (SELECT k,sum(v) s FROM src GROUP BY k) a JOIN (SELECT k,sum(v) s FROM src GROUP BY k) b ON a.k=b.k+1",
      "UPDATE src SET v=v+1 WHERE k IN (SELECT k FROM src GROUP BY k HAVING sum(v)>(SELECT avg(s) FROM (SELECT sum(v) s FROM src GROUP BY k) x))",
      "DELETE FROM src WHERE k IN (SELECT k FROM src GROUP BY k HAVING sum(v)<(SELECT avg(s) FROM (SELECT sum(v) s FROM src GROUP BY k) x)) AND id%3=0",
    ])
      await both(sql);
    for (const sql of [
      "SELECT k,s,n FROM log ORDER BY k,s,n",
      "SELECT k,s,r FROM done ORDER BY k,s,r",
      "SELECT id,k,v FROM src ORDER BY id",
    ]) {
      const expected = (await pg.query(sql)).rows as Array<Record<string, unknown>>;
      expect(expected.length).toBeGreaterThan(10);
      expect(
        (await db.query<Record<string, unknown>>(sql))
          .rows()
          .map((row) =>
            Object.fromEntries(Object.entries(row).map(([name, value]) => [name, Number(value)])),
          ),
        sql,
      ).toEqual(expected);
    }
  } finally {
    await pg.exec("DROP TABLE IF EXISTS src,log,done CASCADE");
    await db.close();
    await fixture.close();
  }
}, 60000);
