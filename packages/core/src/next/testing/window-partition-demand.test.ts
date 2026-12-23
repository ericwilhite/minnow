/** A matching partition/order prefix can feed LIMIT without demanding later frames. */
import { PGlite } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { seedsFor, mulberry32 } from "../../testing/seeds.js";
import { createReach, WINDOW_PARTITION_DEMAND_REACH } from "../../testing/reach.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";
const code = (error: unknown): unknown => {
  if (typeof error === "object" && error !== null) {
    if ("sqlState" in error) return error.sqlState;
    if ("code" in error) return error.code;
  }
  throw error;
};
for (const seed of seedsFor("next-window-partition-demand", [0xb7a8, 0xb7a9]))
  it(`matches PG partitioned ordering and partial frame demand (${String(seed)})`, async () => {
    const pg = new PGlite(),
      core = await new StorageCore().open();
    const random = mulberry32(seed),
      reach = createReach(`partition demand ${String(seed)}`, WINDOW_PARTITION_DEMAND_REACH);
    try {
      await pg.waitReady;
      const ddl =
        "CREATE TABLE w(id INTEGER PRIMARY KEY,p INTEGER,x DOUBLE PRECISION,v DOUBLE PRECISION)";
      await pg.exec(ddl);
      await core.execute(ddl);
      const rows = Array.from({ length: 12 + Math.floor(random() * 4) }, (_, id) => ({
        id,
        p: id % 5 === 0 ? null : (id + 1) % 3,
        x: 1e308,
        v: (id % 7) / 4,
      }));
      await core.writeBatch("insertBatch", "w", [...rows].reverse());
      for (const r of rows)
        await pg.query("INSERT INTO w VALUES($1,$2,$3,$4)", [r.id, r.p, r.x, r.v]);
      const compare = async (sql: string) => {
        let expected, actual;
        try {
          expected = { rows: (await pg.query(sql)).rows };
        } catch (error) {
          expected = { error: code(error) };
        }
        try {
          const result = await core.execute(sql);
          if (!("batches" in result)) throw Error("query");
          actual = { rows: oracleRows(result) };
        } catch (error) {
          actual = { error: code(error) };
        }
        expect(actual, sql).toEqual(expected);
      };
      for (const fn of ["sum", "avg"])
        for (const partition of ["id%1", "p", "p,id%2"])
          for (const direction of ["ASC", "DESC"])
            for (const output of ["matching", "prefix", "reverse partition", "wrong key"])
              for (const tail of ["LIMIT 0", "LIMIT 1", "LIMIT 2", "LIMIT 1 OFFSET 1"]) {
                reach.beginHistory();
                reach.reach(fn === "sum" ? "sum" : "avg");
                reach.reach(partition === "id%1" ? "computed partition" : "nullable partitions");
                if (partition.includes(",")) reach.reach("multiple partition keys");
                reach.reach(direction === "ASC" ? "ascending" : "descending");
                if (output === "matching") reach.reach("matching order");
                else if (output === "prefix") reach.reach("partition prefix");
                else reach.reach("mismatching order");
                const order =
                  output === "matching"
                    ? `${partition
                        .split(",")
                        .map((key) => `${key} ASC NULLS LAST`)
                        .join(",")},id ${direction}`
                    : output === "prefix"
                      ? `${partition.split(",")[0] ?? partition} ASC NULLS LAST`
                      : output === "reverse partition"
                        ? `${partition
                            .split(",")
                            .map((key) => `${key} DESC NULLS FIRST`)
                            .join(",")},id ${direction}`
                        : `id ${direction}`;
                const sql = `SELECT ${fn}(x) OVER(PARTITION BY ${partition} ORDER BY id ${direction} ROWS UNBOUNDED PRECEDING) s FROM w ORDER BY ${order} ${tail}`;
                await compare(sql);
              }
      for (const partition of ["p", "id%3", "p,id%2"])
        for (const direction of ["ASC", "DESC"])
          for (const frame of [
            "ROWS UNBOUNDED PRECEDING",
            "ROWS 1 PRECEDING",
            "RANGE CURRENT ROW",
          ]) {
            reach.reach("full ordered result");
            await compare(
              `SELECT id,${partition.split(",")[0] ?? partition} p,sum(v) OVER(PARTITION BY ${partition} ORDER BY id ${direction} ${frame}) s FROM w ORDER BY ${partition
                .split(",")
                .map((key) => `${key} ASC NULLS LAST`)
                .join(",")},id ${direction}`,
            );
          }
      // Whole partitions before the one that overflows: LIMIT takes only the rows it needs of
      // them, however the operator gathers small partitions' rows into batches.
      const later = "CREATE TABLE later(id INTEGER PRIMARY KEY,p INTEGER,x DOUBLE PRECISION)";
      await pg.exec(later);
      await core.execute(later);
      const bad = 2 + Math.floor(random() * 4);
      const size = 1 + Math.floor(random() * 3);
      const wide = Array.from({ length: (bad + 2) * (size + 1) }, (_, id) => {
        const partition = Math.floor(id / (size + 1));
        return { id, p: partition, x: partition === bad ? 1e308 : id };
      });
      await core.writeBatch("insertBatch", "later", wide);
      for (const r of wide) await pg.query("INSERT INTO later VALUES($1,$2,$3)", [r.id, r.p, r.x]);
      const before = bad * (size + 1);
      for (const [frame, output, order] of [
        ["", "p", "p"],
        [" ORDER BY id", "p,id", "p,id"],
      ] as const)
        for (const limit of [1, before - 1, before, before + 1, before + 2, wide.length]) {
          reach.beginHistory();
          reach.reach(
            limit <= before ? "earlier partitions meet the limit" : "a later partition overflows",
          );
          await compare(
            `SELECT ${output},sum(x) OVER(PARTITION BY p${frame}) s FROM later ORDER BY ${order} LIMIT ${String(limit)}`,
          );
        }
      reach.assertReached();
    } finally {
      await core.close();
      await pg.close();
    }
  }, 120000);

/**
 * PostgreSQL computes a window's row when it is asked for it, so under a LIMIT an argument with
 * an effect runs for the rows returned only: rows computed ahead would use up a sequence.
 */
it("evaluates LAG's offset and default for the rows a LIMIT takes", async () => {
  const pg = new PGlite(),
    db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  const stores = [
    {
      run: (sql: string) => pg.query(sql),
      rows: async (sql: string) => (await pg.query(sql)).rows,
    },
    {
      run: (sql: string) => db.execute(sql),
      rows: async (sql: string) => {
        const result = await db.execute(sql);
        if (!("rows" in result)) throw new Error("Expected a query");
        return result.rows();
      },
    },
  ];
  try {
    for (const { run } of stores) {
      await run("CREATE TABLE pairs(id INTEGER PRIMARY KEY,p INTEGER,v INTEGER)");
      await run("INSERT INTO pairs SELECT g,g/2,g*10 FROM generate_series(0,59) x(g)");
    }
    let sequences = 0;
    for (const call of [
      "lag(v,1,nextval('S')::int)",
      "lag(v,nextval('S')::int%2)",
      "lead(v,1,nextval('S')::int)",
    ])
      // Partitions of two rows, and of one.
      for (const [key, limit] of [
        ["p", 1],
        ["p", 3],
        ["p", 20],
        ["id", 1],
        ["id", 20],
      ] as const) {
        const name = `taken_${String(sequences++)}`;
        const sql = `SELECT id,${call.replace("S", name)} OVER (PARTITION BY ${key} ORDER BY id) l FROM pairs LIMIT ${String(limit)}`;
        const seen: unknown[] = [];
        for (const { run, rows } of stores) {
          await run(`CREATE SEQUENCE ${name}`);
          seen.push([await rows(sql), await rows(`SELECT nextval('${name}')::int n`)]);
        }
        expect(seen[1], sql).toEqual(seen[0]);
      }
  } finally {
    await db.close();
    await pg.close();
  }
}, 60000);
