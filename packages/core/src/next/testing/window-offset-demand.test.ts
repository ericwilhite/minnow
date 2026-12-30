/** windowfuncs.c leadlag_common reads the current row's offset only when requested. */
import { PGlite } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { seedsFor, mulberry32 } from "../../testing/seeds.js";
import { createReach, WINDOW_OFFSET_DEMAND_REACH } from "../../testing/reach.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";

const MIB = 1 << 20;

const code = (error: unknown): unknown => {
  if (typeof error === "object" && error !== null) {
    if ("sqlState" in error) return error.sqlState;
    if ("code" in error) return error.code;
  }
  throw error;
};

const normalizeRow = (row: Record<string, unknown>): Record<string, unknown> =>
  Object.fromEntries(
    Object.entries(row).map(([k, v]) => [k, typeof v === "bigint" ? Number(v) : v]),
  );

for (const seed of seedsFor("next-window-offset-demand", [0xb7a4, 0xb7a5]))
  it(`matches PG offsets, lazy defaults, volatility and caps (${String(seed)})`, async () => {
    const pg = new PGlite(),
      core = await new StorageCore().open();
    const reach = createReach(`offset demand ${String(seed)}`, WINDOW_OFFSET_DEMAND_REACH);
    const random = mulberry32(seed);
    try {
      await pg.waitReady;
      const ddl =
        "CREATE TABLE w(id INTEGER PRIMARY KEY,p INTEGER,off INTEGER,x DOUBLE PRECISION,t TEXT,n NUMERIC(10,2))";
      await pg.exec(ddl);
      await core.execute(ddl);
      const offsets = [null, -2, 0, 1, 2, 50];
      const rows = Array.from({ length: 24 }, (_, id) => ({
        id,
        p: id % 7 === 0 ? null : id % 3,
        off: offsets[(id + Math.floor(random() * offsets.length)) % offsets.length] ?? null,
        x: id < 3 ? 1e308 : Math.floor(random() * 100) - 50,
        t: id % 5 === 0 ? null : `row_${String(id)}`,
        n:
          id % 6 === 0 ? null : `${String(id * 3 - 20)}.${String((id * 7) % 100).padStart(2, "0")}`,
      }));
      // Ensure every offset category (NULL, negative, zero, larger than partition) is present.
      if (rows[0] !== undefined) rows[0].off = null;
      if (rows[1] !== undefined) rows[1].off = -2;
      if (rows[2] !== undefined) rows[2].off = 0;
      if (rows[3] !== undefined) rows[3].off = 50;
      for (const row of rows) {
        await pg.query("INSERT INTO w VALUES($1,$2,$3,$4,$5,$6)", [
          row.id,
          row.p,
          row.off,
          row.x,
          row.t,
          row.n,
        ]);
        await core.execute(
          `INSERT INTO w VALUES(${String(row.id)},${row.p === null ? "NULL" : String(row.p)},${row.off === null ? "NULL" : String(row.off)},${String(row.x)},${row.t === null ? "NULL" : `'${row.t}'`},${row.n ?? "NULL"})`,
        );
      }

      const compare = async (sql: string) => {
        let expected, actual;
        try {
          expected = {
            rows: (await pg.query<Record<string, unknown>>(sql)).rows.map(normalizeRow),
          };
        } catch (error) {
          expected = { error: code(error) };
        }
        try {
          const result = await core.execute(sql);
          if (!("batches" in result)) throw Error("query");
          actual = { rows: oracleRows(result).map(normalizeRow) };
        } catch (error) {
          actual = { error: code(error) };
        }
        expect(actual, sql).toEqual(expected);
      };

      // Offset expressions that error before/after LIMIT.
      for (const size of [3, 12])
        for (const fn of ["lag", "lead"])
          for (const errorAt of [1, 3, 7].filter((row) => row < size))
            for (const tail of [
              "LIMIT 0",
              "LIMIT 1",
              `LIMIT ${String(errorAt)}`,
              `LIMIT ${String(errorAt + 1)}`,
              `LIMIT 1 OFFSET ${String(errorAt)}`,
            ]) {
              reach.beginHistory();
              reach.reach(fn === "lag" ? "lag" : "lead");
              reach.reach("expression offset");
              reach.reach(
                tail === "LIMIT 0"
                  ? "zero demand"
                  : tail.includes("OFFSET") || tail === `LIMIT ${String(errorAt + 1)}`
                    ? "error demanded"
                    : "error after demand",
              );
              const sql = `SELECT ${fn}(x,10/(${String(errorAt)}-id),7) OVER(ORDER BY id) v FROM w WHERE id<${String(size)} ${tail}`;
              await compare(sql);
            }

      // Lazy default expressions that error before/after LIMIT (single and multiple functions).
      for (const fn of ["lag", "lead"])
        for (const errorAt of [2, 6])
          for (const tail of [
            "LIMIT 0",
            `LIMIT ${String(errorAt)}`,
            `LIMIT ${String(errorAt + 1)}`,
          ]) {
            reach.beginHistory();
            reach.reach(fn === "lag" ? "lag" : "lead");
            reach.reach(
              tail === "LIMIT 0"
                ? "zero demand"
                : tail === `LIMIT ${String(errorAt + 1)}`
                  ? "default error demanded"
                  : "default error after demand",
            );
            const sql = `SELECT ${fn}(id,50,100/(${String(errorAt)}-id)) OVER(ORDER BY id) v FROM w WHERE id<12 ${tail}`;
            await compare(sql);
          }

      // Column offsets, expression offsets, NULL/negative/zero/large offsets, partitions, text & numeric.
      for (const fn of ["lag", "lead"])
        for (const part of ["", "PARTITION BY p "]) {
          reach.beginHistory();
          reach.reach(fn === "lag" ? "lag" : "lead");
          reach.reach("column offset");
          reach.reach("NULL offset");
          reach.reach("negative offset");
          reach.reach("zero offset");
          reach.reach("offset larger than partition");
          if (part !== "") reach.reach("multiple partitions");
          await compare(
            `SELECT id,${fn}(id,off,id+100) OVER(${part}ORDER BY id) v FROM w ORDER BY id`,
          );

          reach.beginHistory();
          reach.reach(fn === "lag" ? "lag" : "lead");
          reach.reach("expression offset");
          reach.reach("text values");
          if (part !== "") reach.reach("multiple partitions");
          await compare(
            `SELECT id,${fn}(t,CASE WHEN id%5=0 THEN NULL ELSE id%4-1 END,COALESCE(t,'none')) OVER(${part}ORDER BY id) v FROM w ORDER BY id`,
          );

          reach.beginHistory();
          reach.reach(fn === "lag" ? "lag" : "lead");
          reach.reach("expression offset");
          reach.reach("numeric values");
          if (part !== "") reach.reach("multiple partitions");
          await compare(
            `SELECT id,${fn}(n,id%3+1,COALESCE(n,0.00)+1.25) OVER(${part}ORDER BY id) v FROM w ORDER BY id`,
          );

          reach.beginHistory();
          reach.reach(fn === "lag" ? "lag" : "lead");
          reach.reach("multiple functions");
          if (part !== "") reach.reach("multiple partitions");
          await compare(
            `SELECT id,lag(id,50,id+1) OVER(${part}ORDER BY id) a,lead(id,50,id+2) OVER(${part}ORDER BY id) b,lag(t,off,'missing') OVER(${part}ORDER BY id) c,lead(n,id%3,n+0.50) OVER(${part}ORDER BY id) d FROM w ORDER BY id`,
          );
        }

      // Offset coercion errors under zero and non-zero demand.
      for (const fn of ["lag", "lead"])
        for (const offset of ["'bad'", "'2147483648'", "CAST('bad' AS INTEGER)"])
          for (const limit of [0, 1]) {
            reach.beginHistory();
            reach.reach("offset coercion errors");
            await compare(
              `SELECT ${fn}(x,${offset},7) OVER(ORDER BY id) v FROM w LIMIT ${String(limit)}`,
            );
          }

      // Volatile offset beside non-volatile default, the reverse, multiple functions, and memory caps.
      await pg.exec("CREATE SEQUENCE s_off");
      await pg.exec("CREATE SEQUENCE s_def");
      for (const capMib of [24, 256]) {
        const db = await MinnowDatabase.open({
          backend: new MemoryBackend(),
          memoryLimitBytes: capMib * MIB,
        });
        try {
          await db.execute(ddl);
          await db.execute("CREATE SEQUENCE s_off");
          await db.execute("CREATE SEQUENCE s_def");
          for (const row of rows) {
            await db.execute(
              `INSERT INTO w VALUES(${String(row.id)},${row.p === null ? "NULL" : String(row.p)},${row.off === null ? "NULL" : String(row.off)},${String(row.x)},${row.t === null ? "NULL" : `'${row.t}'`},${row.n ?? "NULL"})`,
            );
          }

          const compareVolatile = async (sql: string) => {
            await pg.exec("ALTER SEQUENCE s_off RESTART WITH 1");
            await pg.exec("ALTER SEQUENCE s_def RESTART WITH 1");
            await db.execute("DROP SEQUENCE s_off");
            await db.execute("CREATE SEQUENCE s_off");
            await db.execute("DROP SEQUENCE s_def");
            await db.execute("CREATE SEQUENCE s_def");
            let pgRes: { rows?: unknown[]; error?: unknown };
            try {
              pgRes = {
                rows: (await pg.query<Record<string, unknown>>(sql)).rows.map(normalizeRow),
              };
            } catch (error) {
              pgRes = { error: code(error) };
            }
            let minnowRes: { rows?: unknown[]; error?: unknown };
            try {
              minnowRes = {
                rows: (await db.execute<Record<string, unknown>>(sql)).rows().map(normalizeRow),
              };
            } catch (error) {
              minnowRes = { error: code(error) };
            }
            expect(minnowRes, `${sql} (${String(capMib)} MiB)`).toEqual(pgRes);
            // Verify sequence advancement matches PostgreSQL exactly.
            for (const seq of ["s_off", "s_def"]) {
              const pgSeq = (
                await pg.query<{ last_value: string | number; is_called: boolean }>(
                  `SELECT last_value, is_called FROM ${seq}`,
                )
              ).rows[0];
              const pgNext = pgSeq?.is_called ? Number(pgSeq.last_value) + 1 : 1;
              const minnowNext = Number(
                (
                  await db.execute<{ v: bigint | number }>(`SELECT nextval('${seq}') AS v`)
                ).rows()[0]?.v,
              );
              expect(minnowNext, `${seq} after ${sql} (${String(capMib)} MiB)`).toBe(pgNext);
            }
          };

          for (const tail of ["LIMIT 0", "LIMIT 1", "LIMIT 5", "LIMIT 5 OFFSET 2", ""]) {
            reach.beginHistory();
            reach.reach(capMib <= 64 ? "spilled cap" : "resident cap");
            reach.reach("volatile offset with non-volatile default");
            await compareVolatile(
              `SELECT id,lag(id,(nextval('s_off')%4)::int,id+1000) OVER(ORDER BY id) v FROM w ${tail}`,
            );

            reach.beginHistory();
            reach.reach(capMib <= 64 ? "spilled cap" : "resident cap");
            reach.reach("non-volatile offset with volatile default");
            await compareVolatile(
              `SELECT id,lag(id,id%3+1,nextval('s_def')::int) OVER(ORDER BY id) v FROM w ${tail}`,
            );

            reach.beginHistory();
            reach.reach(capMib <= 64 ? "spilled cap" : "resident cap");
            reach.reach("multiple functions");
            reach.reach("multiple partitions");
            await compareVolatile(
              `SELECT id,lag(id,(nextval('s_off')%3)::int,id+10) OVER(PARTITION BY p ORDER BY id) a,lead(id,id%3+1,nextval('s_def')::int) OVER(PARTITION BY p ORDER BY id) b FROM w ${tail}`,
            );
          }

          // Volatile default before a failing non-volatile offset on the same row.
          reach.beginHistory();
          reach.reach(capMib <= 64 ? "spilled cap" : "resident cap");
          reach.reach("multiple functions");
          await compareVolatile(
            "SELECT id,lag(id,1,nextval('s_def')::int) OVER(ORDER BY id) a,lead(id,10/(0-id)) OVER(ORDER BY id) b FROM w",
          );

          // Failing non-volatile offset on a later row beside volatile default on an earlier row under LIMIT.
          reach.beginHistory();
          reach.reach(capMib <= 64 ? "spilled cap" : "resident cap");
          reach.reach("non-volatile offset with volatile default");
          await compareVolatile(
            "SELECT id,lag(id,10/(5-id),nextval('s_def')::int) OVER(ORDER BY id) a FROM w LIMIT 2",
          );

          // A subquery runs at the first row that reads it, after what comes before it in that row,
          // and once. One that fails says nothing about the rows before.
          const first = 2 + Math.floor(random() * 20);
          const failing = "(SELECT 1/(count(*)::int-24) FROM w)";
          for (const over of ["ORDER BY id", "PARTITION BY p ORDER BY id"])
            for (const [amount, fallback] of [
              [`CASE WHEN id>=${String(first)} THEN ${failing} ELSE 1 END`, "id"],
              ["1", `CASE WHEN id>=${String(first)} THEN ${failing} ELSE id END`],
              ["(SELECT count(*)::int-22 FROM w)", "(SELECT max(id) FROM w)"],
              ["id%3", "(SELECT max(id) FROM w)+id"],
              ["50", "(nextval('s_def')+(SELECT max(id) FROM w))::int"],
              ["(SELECT nextval('s_off')::int)", "(SELECT nextval('s_def')::int)+id"],
              ["(nextval('s_off')%2)::int", `id+${failing}`],
            ])
              for (const tail of ["", `LIMIT ${String(first)}`, `LIMIT ${String(first + 1)}`]) {
                reach.beginHistory();
                reach.reach("subquery");
                await compareVolatile(
                  `SELECT id,lag(id,${String(amount)},${String(fallback)}) OVER(${over}) v FROM w ${tail}`,
                );
              }

          // Rows of small partitions that wait to go down together do so before a later row fails.
          for (const failure of [failing, `100/(${String(first)}-id)`])
            for (const args of [
              `CASE WHEN id>=${String(first)} THEN ${failure} ELSE 1 END,7`,
              `1,CASE WHEN id>=${String(first)} THEN ${failure} ELSE 7 END`,
            ]) {
              reach.beginHistory();
              reach.reach("error after small partitions");
              let before = 0;
              await expect(
                (async () => {
                  for await (const frame of db.queryCursor(
                    `SELECT id,lag(id,${args}) OVER(PARTITION BY id ORDER BY id) v FROM w`,
                  ))
                    before += frame.rows().length;
                })(),
              ).rejects.toMatchObject({ sqlState: "22012" });
              expect(before, args).toBe(first);
            }

          // Cancelled cursor: earlier rows arrive before a failing offset on a later row.
          reach.beginHistory();
          reach.reach(capMib <= 64 ? "spilled cap" : "resident cap");
          reach.reach("cancelled cursor");
          let received = 0;
          for await (const frame of db.queryCursor(
            "SELECT id,lag(id,10/(10-id),id+1) OVER(ORDER BY id) v FROM w",
          )) {
            received += frame.rows().length;
            if (received >= 1) break;
          }
          expect(received).toBeGreaterThanOrEqual(1);
          expect(received).toBeLessThanOrEqual(10);
        } finally {
          await db.close();
        }
      }

      // Spilled window (24 MiB cap with wide text rows) vs PGlite on expression offset & lazy default.
      const spillDb = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: 24 * MIB,
      });
      try {
        await spillDb.execute("CREATE TABLE big(id INT PRIMARY KEY,p INT,t TEXT,n NUMERIC(10,2))");
        await spillDb.execute(
          "INSERT INTO big SELECT g,g%5,'x'||lpad(g::text,6,'0')||repeat('a',600),(g*1.25)::numeric(10,2) FROM generate_series(1,3000) g",
        );
        await pg.exec("CREATE TABLE big(id INT PRIMARY KEY,p INT,t TEXT,n NUMERIC(10,2))");
        await pg.exec(
          "INSERT INTO big SELECT g,g%5,'x'||lpad(g::text,6,'0')||repeat('a',600),(g*1.25)::numeric(10,2) FROM generate_series(1,3000) g",
        );
        for (const sql of [
          "SELECT id,length(lag(t,id%3,COALESCE(t,'none')) OVER(PARTITION BY p ORDER BY id))::int l,lead(n,id%4,n+0.50) OVER(PARTITION BY p ORDER BY id) nv FROM big ORDER BY id LIMIT 100",
          "SELECT id,lag(id,500,id+1) OVER(ORDER BY id) a,lead(id,500,id+2) OVER(ORDER BY id) b FROM big ORDER BY id LIMIT 100",
        ]) {
          reach.beginHistory();
          reach.reach("spilled cap");
          reach.reach("text values");
          reach.reach("numeric values");
          const expected = (await pg.query<Record<string, unknown>>(sql)).rows.map(normalizeRow);
          const actual = (await spillDb.query<Record<string, unknown>>(sql))
            .rows()
            .map(normalizeRow);
          expect(actual, sql).toEqual(expected);
        }
      } finally {
        await spillDb.close();
      }

      reach.assertReached();
    } finally {
      await core.close();
      await pg.close();
    }
  }, 180000);

it.each([22, 64])(
  "evaluates offsets and defaults that do not fit for a whole batch at once (%i MiB)",
  async (capMib) => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: capMib * MIB,
    });
    try {
      await db.execute("CREATE TABLE t(id INT PRIMARY KEY, p INT, txt TEXT)");
      await db.execute(
        "INSERT INTO t SELECT g, g % 7, repeat('w', g % 900) FROM generate_series(1, 2000) g",
      );
      // About 130 MB of text for the whole table; the outer length() drops each one again.
      const wide = "repeat(txt, 150)";
      for (const over of ["ORDER BY id", "PARTITION BY p ORDER BY id"])
        for (const [value, expected] of [
          [`length(lag(txt, 5000, ${wide}) OVER (${over}))`, (id: number) => (id % 900) * 150],
          [`lag(id, 5000 + length(${wide}), id * 2) OVER (${over})`, (id: number) => id * 2],
        ] as const) {
          const rows = (
            await db.query<{ id: number; v: number }>(`SELECT id, ${value}::int AS v FROM t`)
          ).rows();
          expect(rows).toHaveLength(2000);
          expect(rows.filter(({ id, v }) => v !== expected(id))).toEqual([]);
        }
    } finally {
      await db.close();
    }
  },
  120000,
);

it("delivers large non-volatile offset and lazy-default window results in large frames", async () => {
  const ROWS = 20_000;
  const maxFrames = Math.ceil(ROWS / 2048) * 3;
  const queries: ReadonlyArray<{ readonly label: string; readonly sql: string }> = [
    {
      label: "lag expression offset",
      sql: "SELECT id, lag(id, id % 3) OVER (ORDER BY id) AS v FROM t",
    },
    {
      label: "lead expression offset",
      sql: "SELECT id, lead(id, id % 3) OVER (ORDER BY id) AS v FROM t",
    },
    { label: "lag column offset", sql: "SELECT id, lag(id, off) OVER (ORDER BY id) AS v FROM t" },
    {
      label: "lag lazy default",
      sql: "SELECT id, lag(id, 5000, id + 1) OVER (ORDER BY id) AS v FROM t",
    },
    {
      label: "two lazy defaults",
      sql: "SELECT id, lag(id, 5000, id + 1) OVER (ORDER BY id) AS a, lead(id, 5000, id + 2) OVER (ORDER BY id) AS b FROM t",
    },
    {
      label: "expression offset and expression default",
      sql: "SELECT id, lag(id, id % 3 + 1, id + 1) OVER (ORDER BY id) AS v FROM t",
    },
    {
      label: "partitioned expression offset",
      sql: "SELECT id, lag(id, id % 3, id + 1) OVER (PARTITION BY p ORDER BY id) AS v FROM t",
    },
    {
      label: "text values and text default",
      sql: "SELECT id, lag(txt, id % 3 + 1, COALESCE(txt, 'none')) OVER (ORDER BY id) AS v FROM t",
    },
    {
      label: "numeric values and numeric default",
      sql: "SELECT id, lag(num, id % 3 + 1, num + 1.50) OVER (ORDER BY id) AS v FROM t",
    },
  ];
  for (const capMib of [32, 256]) {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: capMib * MIB,
    });
    try {
      await db.execute(
        "CREATE TABLE t(id INT PRIMARY KEY, p INT, off INT, txt TEXT, num NUMERIC(10, 2))",
      );
      await db.execute(
        `INSERT INTO t SELECT g, g % 10, g % 4, 'v' || g::text, (g * 0.25)::numeric(10, 2) FROM generate_series(1, ${String(ROWS)}) g`,
      );
      for (const { label, sql } of queries) {
        let frames = 0;
        let count = 0;
        for await (const frame of db.queryCursor(sql)) {
          frames += 1;
          count += frame.rows().length;
        }
        expect(count, `${label} (${String(capMib)} MiB)`).toBe(ROWS);
        expect(
          frames,
          `${label} (${String(capMib)} MiB): ${String(frames)} frames`,
        ).toBeLessThanOrEqual(maxFrames);
      }
    } finally {
      await db.close();
    }
  }
}, 120000);
