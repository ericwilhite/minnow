/**
 * CTEs that call a volatile function, against PostgreSQL: it runs such a query once and every
 * reference reads those rows, MATERIALIZED, NOT MATERIALIZED or neither, and it does not run one
 * that nothing reads (docs: WITH Queries, Common Table Expression Materialization). A view or a
 * subquery written twice runs twice. Rows a sequence numbered say which run they are of, and what
 * the sequence gives next says how many rows were computed. (Plans: lower/shared-ctes.test.ts;
 * the kept rows: exec/cte-rows.test.ts.)
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { CteRows } from "../exec/cte-rows.js";
import { Slice } from "../exec/slices.js";
import { WorkQueue } from "../exec/work-queue.js";
import { createReach, VOLATILE_CTE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const MIB = 1024 * 1024;
const pg = new PGlite();
interface Store {
  readonly db: MinnowDatabaseClient;
  readonly close: () => Promise<void>;
}
/** One with room, and one that keeps part of the wide rows on scratch pages. */
const stores: { roomy?: Store; small?: Store } = {};
const open = async (capBytes: number): Promise<Store> => {
  const fixture = await publicOwner({ capBytes }),
    db = new MinnowDatabaseClient(fixture.client, { ready: Promise.resolve() });
  return {
    db,
    async close() {
      await db.close();
      await fixture.close();
    },
  };
};
const ROWS = 900;
const everywhere = async (sql: string): Promise<void> => {
  await pg.exec(sql);
  for (const store of Object.values(stores)) await store.db.execute(sql);
};
beforeAll(async () => {
  await pg.waitReady;
  stores.roomy = await open(256 * MIB);
  stores.small = await open(36 * MIB);
  await everywhere("CREATE TABLE t(id INTEGER PRIMARY KEY,g INTEGER NOT NULL,w TEXT)");
  await everywhere(
    `INSERT INTO t SELECT g,g%40,CASE WHEN g%9=0 THEN NULL ELSE repeat(chr(97+g%26),g%19*360)||g::text END FROM generate_series(1,${String(ROWS)}) x(g)`,
  );
  await everywhere("CREATE TABLE log(k INTEGER,x TEXT,y TEXT)");
  await everywhere("CREATE TABLE target(k INTEGER PRIMARY KEY,x TEXT,y TEXT)");
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(async () => {
  for (const store of Object.values(stores)) await store.close();
  await pg.close();
});

/** The query of the CTE: rows of `k`, which is unique, a volatile `n` and a text `w`. */
interface Body {
  readonly name: string;
  readonly sql: string;
  /** `n` is no number of a sequence, so its values cannot be compared with PostgreSQL's. */
  readonly random?: true;
  readonly recursive?: true;
}
const BODIES: readonly Body[] = [
  {
    name: "a table",
    sql: "SELECT id k,nextval('s') n,w FROM (SELECT * FROM t ORDER BY id) t",
  },
  {
    name: "a table",
    sql: "SELECT id k,nextval('s')*2 n,w FROM (SELECT * FROM t WHERE id%7<>0 ORDER BY id) t",
  },
  { name: "one row", sql: "SELECT 5 k,nextval('s') n,'one'::text w" },
  { name: "no rows", sql: "SELECT id k,nextval('s') n,w FROM t WHERE id<0" },
  {
    name: "groups",
    sql: "SELECT g k,nextval('s') n,m w FROM (SELECT g,max(w) m FROM t GROUP BY g ORDER BY g) q",
  },
  {
    name: "a set operation",
    sql: "SELECT 1 k,nextval('s') n,'a'::text w UNION ALL SELECT 2,nextval('s'),NULL UNION ALL SELECT g,nextval('s'),'z' FROM generate_series(3,60) x(g)",
  },
  {
    name: "a recursion",
    sql: "SELECT 1 k,nextval('s') n,'r'::text w UNION ALL SELECT k+1,nextval('s'),w||k::text FROM c WHERE k<40",
    recursive: true,
  },
  {
    name: "random numbers",
    sql: "SELECT id k,random() n,w FROM t",
    random: true,
  },
  {
    name: "random uuids",
    sql: "SELECT id k,gen_random_uuid() n,w FROM t WHERE id%2=0",
    random: true,
  },
];

/** A query over `c` of a `k`, an `x` and a `y`. `$(e)` is a value of `n` as it may be compared. */
interface Use {
  readonly name: string;
  readonly sql: string;
  /** Another CTE, after `c`. */
  readonly also?: string;
  /** Nothing reads `c`. */
  readonly unread?: true;
  /** `c` is named once. */
  readonly one?: true;
  /** The other CTE is recursive. */
  readonly recursive?: true;
  /** `k` repeats, or is NULL. */
  readonly repeats?: true;
}
/** `$(e)` in a `Use`. */
const VALUE = /\$\(([^)]*)\)/gu;
const USES: readonly Use[] = [
  {
    name: "joined with itself",
    sql: "SELECT a.k,$(a.n)||(a.n=b.n)::text x,b.w y FROM c a JOIN c b ON a.k=b.k",
  },
  {
    name: "joined with itself",
    sql: "SELECT a.k,$(b.n) x,$(c.n) y FROM c a LEFT JOIN c b ON b.k=a.k+1 LEFT JOIN c ON c.n=a.n",
  },
  {
    name: "scalar subqueries",
    sql: "SELECT 1 k,((SELECT max(n::text) FROM c)=(SELECT max(n::text) FROM c))::text x,(SELECT count(*)::text||coalesce(min(w),'-') FROM c) y",
  },
  {
    name: "IN and EXISTS",
    sql: "SELECT k,$(n) x,(SELECT count(*) FROM c)::text y FROM c a WHERE n IN (SELECT n FROM c WHERE k%3=1) AND EXISTS(SELECT 1 FROM c b WHERE b.n=a.n AND b.k=a.k) AND NOT EXISTS(SELECT 1 FROM c b WHERE b.k=a.k AND b.n<>a.n)",
  },
  {
    name: "set operations",
    sql: "SELECT k,$(n) x,w y FROM (SELECT * FROM c UNION SELECT * FROM c) u",
  },
  {
    name: "set operations",
    sql: "SELECT coalesce(max(k),0) k,count(*)::text x,(SELECT count(*) FROM (SELECT n FROM c INTERSECT SELECT n FROM c) i)::text y FROM (SELECT k,n FROM c EXCEPT SELECT k,n FROM c) u",
  },
  {
    name: "a CTE over the CTE",
    also: "d AS (SELECT k,n,row_number() OVER (ORDER BY k) r FROM c)",
    sql: "SELECT d.k,$(d.n)||(d.n=c.n)::text x,(SELECT count(*) FROM d e WHERE e.n=c.n)::text y FROM d JOIN c ON c.k=d.k",
  },
  {
    name: "LATERAL",
    sql: "SELECT t.id k,$(l.n) x,(l.n=c.n)::text y FROM t,LATERAL (SELECT n FROM c WHERE c.k=t.id) l,c WHERE c.k=t.id",
  },
  {
    name: "a subquery per row",
    sql: "SELECT a.k,((SELECT max(b.n::text) FROM c b WHERE b.k=a.k)=a.n::text)::text x,(SELECT count(*) FROM c b WHERE b.k<a.k AND b.k>a.k-4)::text y FROM c a WHERE a.k%9<=1",
  },
  {
    name: "groups of the rows",
    repeats: true,
    sql: "SELECT q.g k,q.n::text x,(SELECT count(DISTINCT n) FROM c)::text y FROM (SELECT k%5 g,count(DISTINCT n) n FROM c GROUP BY k%5) q",
  },
  {
    name: "a recursion over the CTE",
    recursive: true,
    also: "d(k,n) AS (SELECT k,n FROM c WHERE k<=2 UNION ALL SELECT c.k,c.n FROM d JOIN c ON c.k=d.k+2 WHERE d.k<30)",
    sql: "SELECT d.k,$(d.n) x,(d.n=c.n)::text y FROM d JOIN c ON c.k=d.k",
  },
  {
    name: "one use in a recursion",
    recursive: true,
    also: "d(k,m) AS (SELECT 1,NULL::text UNION ALL SELECT d.k+1,z.m FROM d JOIN (SELECT count(*) q,max(n::text) m FROM c) z ON z.q>=d.k-6 WHERE d.k<6)",
    sql: "SELECT 1 k,count(*)::text x,count(DISTINCT m)::text y FROM d",
  },
  {
    name: "one use",
    one: true,
    sql: "SELECT k,$(n) x,w y FROM c WHERE k%2=0",
  },
  {
    name: "one use",
    one: true,
    sql: "SELECT 1 k,count(*)::text x,'-' y FROM c",
  },
  {
    name: "one use a row, many times",
    repeats: true,
    sql: "SELECT q.g k,(SELECT count(*)::text FROM c WHERE c.k%40<=q.g) x,(q.n=1)::text y FROM (SELECT g,count(*)/count(*) n FROM t GROUP BY g) q",
  },
  {
    name: "not read",
    unread: true,
    sql: "SELECT 1 k,'x' x,'y' y",
  },
  {
    name: "not read",
    unread: true,
    also: "d AS (SELECT a.k FROM c a,c b)",
    sql: "SELECT id k,w x,'y' y FROM t WHERE id<4",
  },
];

const WRAPS = [
  "a query",
  "a query",
  "a query",
  "a derived table",
  "INSERT",
  "WITH before INSERT",
  "UPDATE",
  "DELETE",
  "MERGE",
  "CREATE TABLE AS",
] as const;

const text = (rows: ReadonlyArray<Record<string, unknown>>): string[] =>
  rows
    .map((row) =>
      JSON.stringify(Object.values(row), (_, value: unknown) =>
        typeof value === "bigint" ? Number(value) : value,
      ),
    )
    .sort();

it.each(seedsFor("next-volatile-cte", [0x5b01, 0x5b02]))(
  "computes a CTE with a volatile function once, as PostgreSQL does (seed %i)",
  async (seed) => {
    const reach = createReach<string>("volatile CTEs", VOLATILE_CTE_REACH);
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
    const { read } = CteRows.prototype;
    let reads = 0,
      spills = 0,
      paged = false;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
    const { append } = WorkQueue.prototype;
    vi.spyOn(WorkQueue.prototype, "append").mockImplementation(function (
      this: WorkQueue,
      batch,
      inMemory,
    ) {
      return append.call(this, batch, inMemory !== false && !(paged && this.rows > 0));
    });
    vi.spyOn(CteRows.prototype, "read").mockImplementation(function (this: CteRows, ...args) {
      reads++;
      if (this.spilledBytes > 0) spills++;
      return read.apply(this, args);
    });
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...BODIES),
        fc.constantFrom(...USES),
        fc.constantFrom(...WRAPS),
        fc.constantFrom("", "", "MATERIALIZED ", "NOT MATERIALIZED "),
        fc.constantFrom("in memory", "in memory", "small cap", "scratch pages"),
        fc.integer({ min: 0, max: 3 }).map((x) => x === 0),
        async (body, use, wrap, word, where, hurried) => {
          // Those match rows of the target by `k`.
          fc.pre(use.repeats !== true || (wrap !== "UPDATE" && wrap !== "MERGE"));
          reach.beginHistory();
          // The log of a sequence and a statement that has all the memory wait for one another.
          const small = where === "small cap" && body.random === true,
            store = small ? stores.small : stores.roomy;
          if (store === undefined) throw new TypeError("No store");
          const ctes = `WITH ${body.recursive || use.recursive ? "RECURSIVE " : ""}c${body.recursive ? "(k,n,w)" : ""} AS ${word}(${body.sql})${use.also === undefined ? "" : `,${use.also}`}`;
          const query = use.sql.replaceAll(VALUE, (_, n: string) =>
            body.random ? `(${n} IS NOT NULL)::text` : `${n}::text`,
          );
          const sql = {
            "a query": `${ctes} ${query}`,
            "a derived table": `SELECT * FROM (${ctes} ${query}) q WHERE q.k>0`,
            INSERT: `INSERT INTO log ${ctes} ${query}`,
            "WITH before INSERT": `${ctes} INSERT INTO log ${query}`,
            UPDATE: `${ctes} UPDATE target SET x=u.x,y=u.y FROM (${query}) u WHERE target.k=u.k`,
            DELETE: `${ctes} DELETE FROM target WHERE k IN (SELECT k FROM (${query}) u)`,
            MERGE: `MERGE INTO target USING (${ctes} ${query}) u ON target.k=u.k WHEN MATCHED THEN UPDATE SET x=u.x,y=u.y WHEN NOT MATCHED THEN INSERT (k,x,y) VALUES (u.k,u.x,u.y)`,
            "CREATE TABLE AS": `CREATE TABLE made AS ${ctes} ${query}`,
          }[wrap];
          const writes = wrap !== "a query" && wrap !== "a derived table";
          for (const step of [
            "DROP SEQUENCE IF EXISTS s",
            "CREATE SEQUENCE s",
            "DROP TABLE IF EXISTS made",
            "DELETE FROM log",
            "DELETE FROM target",
            "INSERT INTO target SELECT id,'-','-' FROM t WHERE id%3<>0",
          ]) {
            await pg.exec(step);
            await store.db.execute(step);
          }
          reads = 0;
          spills = 0;
          // Every other check yields: a recursion waits until its slice is no longer due.
          let checks = 0;
          const due = hurried
            ? vi.spyOn(Slice.prototype, "due").mockImplementation(() => ++checks % 2 === 1)
            : undefined;
          const expected = text((await pg.query<Record<string, unknown>>(sql)).rows);
          let actual, refused;
          paged = where === "scratch pages";
          try {
            actual = text((await store.db.execute<Record<string, unknown>>(sql)).rows());
          } catch (error) {
            // Rows that are not kept are never computed again.
            if (!small || (error as { sqlState?: string }).sqlState !== "53200") throw error;
            refused = true;
          } finally {
            due?.mockRestore();
            paged = false;
          }
          if (refused) {
            reach.reach("no room for a statement");
            return;
          }
          if (!writes) expect(actual, sql).toEqual(expected);
          const after = [
            // Nothing asks for the `x` of a DELETE; PostgreSQL then does not compute its subquery.
            ...(wrap === "DELETE" ? [] : ["SELECT nextval('s')"]),
            "SELECT * FROM target",
            wrap === "CREATE TABLE AS" ? "SELECT * FROM made" : "SELECT * FROM log",
          ];
          for (const check of after)
            expect(
              text((await store.db.execute<Record<string, unknown>>(check)).rows()),
              `${check} after ${sql}`,
            ).toEqual(text((await pg.query<Record<string, unknown>>(check)).rows));

          reach.reach(body.name);
          reach.reach(use.name);
          reach.reach(wrap);
          if (word !== "") reach.reach(word.trim());
          if (use.unread === true || use.one === true) expect(reads, sql).toBe(0);
          if (reads > 1 && spills === 0) reach.reach("kept in memory");
          if (spills > 0) reach.reach(small ? "past a small cap" : "read from scratch pages");
          if (hurried && reads > 1) reach.reach("stops and resumes");
        },
      ),
      { seed, numRuns: 170 },
    );
    reach.assertReached();
  },
  240000,
);

it("computes a view and a subquery with a volatile function once for every use", async () => {
  const roomy = stores.roomy;
  if (roomy === undefined) throw new TypeError("No store");
  const V = "SELECT id k,nextval('s') n FROM t WHERE id<=10";
  await everywhere("CREATE SEQUENCE s2");
  await everywhere(`CREATE VIEW plain AS ${V.replace("'s'", "'s2'")}`);
  await everywhere(
    "CREATE VIEW inside AS WITH c AS (SELECT id k,nextval('s2') n FROM t WHERE id<=10) SELECT a.k,a.n,a.n=b.n same FROM c a JOIN c b ON a.k=b.k",
  );
  for (const source of ["plain", `(${V.replace("'s'", "'s2'")})`, "inside"])
    for (const sql of [
      `SELECT count(*)::integer c,count(DISTINCT n)::integer d FROM (SELECT n FROM ${source} a UNION ALL SELECT n FROM ${source} b) q`,
      `SELECT ((SELECT max(n) FROM ${source} a)=(SELECT max(n) FROM ${source} b)) same`,
      // The CTE is computed once, and with it the two uses in it.
      `WITH c AS (SELECT a.k,a.n FROM ${source} a UNION ALL SELECT b.k,b.n FROM ${source} b) SELECT count(*)::integer c,count(DISTINCT x.n)::integer d FROM c x JOIN c y ON x.n=y.n`,
      ...(source === "inside" ? ["SELECT count(*)::integer c FROM inside WHERE same"] : []),
      "SELECT nextval('s2')::integer n",
    ])
      expect((await roomy.db.execute(sql)).rows(), sql).toEqual((await pg.query(sql)).rows);
});

it("reads a CTE over a view that calls a volatile function once", async () => {
  await everywhere("CREATE SEQUENCE s3");
  await everywhere("CREATE VIEW numbered AS SELECT id k,nextval('s3') n FROM t WHERE id<=10");
  await everywhere("CREATE VIEW over_numbered AS SELECT * FROM numbered");
  for (const sql of [
    "WITH c AS (SELECT * FROM over_numbered) SELECT count(*)::integer c FROM c a JOIN c b ON a.k=b.k AND a.n=b.n",
    "SELECT nextval('s3')::integer n",
  ])
    expect((await stores.roomy?.db.execute(sql))?.rows(), sql).toEqual((await pg.query(sql)).rows);
});

it("refuses a CTE with a volatile function that reads an outer row, and computes nothing", async () => {
  await everywhere("CREATE SEQUENCE s4");
  for (const [n, sqlState] of [
    ["nextval('s4')+t.id", "0A000"],
    ["nextval('s4')*(t.id-t.id)", "0A000"],
    // The front end finds no outer column by its bare name in any CTE.
    ["nextval('s4')+g", "42703"],
  ] as const)
    for (const uses of [
      "SELECT a.n-b.n x FROM c a,c b",
      "SELECT n x FROM c",
      "SELECT max(a.n) x FROM c a,c b",
      "SELECT a.n x FROM c a,c b ORDER BY 1 LIMIT 1",
      "SELECT q.n x FROM (SELECT a.n FROM c a,c b) q",
      "SELECT d.m x FROM (WITH d AS (SELECT n+nextval('s4') m FROM c) SELECT e.m FROM d e,d f) d",
    ])
      await expect(
        stores.roomy?.db.execute(
          `SELECT t.id,l.x FROM t,LATERAL (WITH c AS (SELECT ${n} n) ${uses}) l`,
        ),
        `${n} in ${uses}`,
      ).rejects.toMatchObject({ sqlState });
  expect((await stores.roomy?.db.execute("SELECT nextval('s4')::integer n"))?.rows()).toEqual([
    { n: 1 },
  ]);
});
