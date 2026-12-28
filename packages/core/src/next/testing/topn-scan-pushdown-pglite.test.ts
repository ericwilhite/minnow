/**
 * Top-N scan pushdown (best-first segment order, group/page zone-map pruning, and early
 * first-key filtering before decoding non-key columns) verified against PGlite and work counters.
 *
 * Law: PostgreSQL ORDER BY ... LIMIT / OFFSET / FETCH FIRST ... WITH TIES semantics (including
 * NaN > +Infinity, -0 = 0, exact 64-bit BIGINT, C byte-order TEXT, NULLS FIRST/LAST, deletions,
 * and mixed stored + memory segments). Pushdown is strictly conservative: pruning skips a group,
 * page, or row only when its leading sort key is provably strictly worse than the k-th best row
 * already observed by the Top-N sorter.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { TableScan } from "../exec/table-scan.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";

const reach = createReach("next-topn-scan-pushdown", [
  "group-pruned-desc",
  "group-pruned-asc",
  "group-pruned-text",
  "lazy-second-col-random",
  "late-sort-wide",
  "safe-cast-pruned",
  "date-filter-pruned",
  "any-filter-pruned",
  "error-in-select",
  "error-in-where",
  "error-in-derived",
  "error-in-second-key",
  "error-in-pushed-scan-filter-desc-mixed",
  "error-invalid-extract-and-similar",
  "error-const-probe-fallback",
  "volatile-nextval",
  "float-specials",
  "wide-bigint",
  "nulls-first",
  "nulls-last",
  "with-ties",
  "offset",
  "deleted-and-memory",
]);

let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

describe("Top-N scan pushdown work counters", () => {
  it("prunes chronological groups unread and avoids decoding non-key columns on random data", async () => {
    const core = await new StorageCore(8192).open();
    try {
      const wideCols = Array.from({ length: 18 }, (_, i) => `p${String(i)} TEXT`).join(", ");
      const ddl = `CREATE TABLE items (
        id TEXT PRIMARY KEY,
        d_asc DATE NOT NULL,
        d_rand DATE NOT NULL,
        t_asc TEXT NOT NULL,
        ts_asc TIMESTAMPTZ NOT NULL,
        ${wideCols}
      )`;
      await core.execute(ddl);
      await pg.exec(`DROP TABLE IF EXISTS items; ${ddl}`);

      const baseMs = Date.UTC(2020, 0, 1);
      const groups = 8;
      const perGroup = 2500;
      const allRows: Array<Record<string, string | null>> = [];
      for (let g = 0; g < groups; g++) {
        const batch: Array<Record<string, string | null>> = [];
        for (let k = 0; k < perGroup; k++) {
          const idx = g * perGroup + k;
          const ascDay = new Date(baseMs + Math.floor(idx / 25) * 86_400_000)
            .toISOString()
            .slice(0, 10);
          const randDay = new Date(baseMs + ((idx * 7919) % 800) * 86_400_000)
            .toISOString()
            .slice(0, 10);
          const row: Record<string, string | null> = {
            id: `id_${String(idx).padStart(6, "0")}`,
            d_asc: ascDay,
            d_rand: randDay,
            t_asc: ascDay,
            ts_asc: `${ascDay}T00:00:00.000Z`,
          };
          for (let i = 0; i < 18; i++) row[`p${String(i)}`] = `v_${String(i)}_${String(idx % 50)}`;
          batch.push(row);
          allRows.push(row);
        }
        await core.writeBatch("insertBatch", "items", batch);
        await core.harness.path.recycleLog();
        await core.harness.path.quiesce();
      }

      // Load only key columns into PGlite for fast oracle comparison.
      for (let from = 0; from < allRows.length; from += 500) {
        const part = allRows.slice(from, from + 500);
        await pg.exec(
          `INSERT INTO items (id, d_asc, d_rand, t_asc, ts_asc) VALUES ${part
            .map(
              (r) =>
                `('${r.id ?? ""}','${r.d_asc ?? ""}','${r.d_rand ?? ""}','${r.t_asc ?? ""}','${r.ts_asc ?? ""}')`,
            )
            .join(",")}`,
        );
      }

      // Track TableScan.stats across queries by observing close() on scans created during the query.
      const origClose = Object.getOwnPropertyDescriptor(TableScan.prototype, "close")
        ?.value as typeof TableScan.prototype.close;
      let groupsPruned = 0;
      let groupsRead = 0;
      TableScan.prototype.close = function (this: TableScan) {
        groupsPruned += this.stats.groupsPruned;
        groupsRead += this.stats.groupsRead;
        return origClose.call(this);
      };

      const norm = (rows: Array<Record<string, unknown>>) =>
        rows.map((r) => ({
          ...r,
          ...("d_asc" in r && r.d_asc instanceof Date
            ? { d_asc: r.d_asc.toISOString().slice(0, 10) }
            : {}),
          ...("d_rand" in r && r.d_rand instanceof Date
            ? { d_rand: r.d_rand.toISOString().slice(0, 10) }
            : {}),
        }));

      try {
        // 1. Chronological DESC: best-first (newest group first) prunes >= 6 of 8 groups unread.
        groupsPruned = 0;
        groupsRead = 0;
        const sqlDesc = "SELECT d_asc, id FROM items ORDER BY d_asc DESC, id LIMIT 20";
        const resDesc = await core.execute(sqlDesc);
        if (!("batches" in resDesc)) throw new Error("expected SELECT");
        const expDesc = norm((await pg.query<Record<string, unknown>>(sqlDesc)).rows);
        expect(oracleRows(resDesc)).toEqual(expDesc);
        expect(groupsPruned).toBeGreaterThanOrEqual(groups - 2);
        expect(groupsRead).toBeLessThanOrEqual(2);
        reach.beginHistory();
        reach.reach("group-pruned-desc");

        // 2. Chronological ASC: oldest group first prunes >= 6 of 8 groups unread.
        groupsPruned = 0;
        groupsRead = 0;
        const sqlAsc = "SELECT d_asc, id FROM items ORDER BY d_asc ASC, id LIMIT 20";
        const resAsc = await core.execute(sqlAsc);
        if (!("batches" in resAsc)) throw new Error("expected SELECT");
        const expAsc = norm((await pg.query<Record<string, unknown>>(sqlAsc)).rows);
        expect(oracleRows(resAsc)).toEqual(expAsc);
        expect(groupsPruned).toBeGreaterThanOrEqual(groups - 2);
        expect(groupsRead).toBeLessThanOrEqual(2);
        reach.beginHistory();
        reach.reach("group-pruned-asc");

        // 3. Chronological TEXT DESC: TextFirstGate prunes >= 6 of 8 groups unread.
        groupsPruned = 0;
        groupsRead = 0;
        const sqlText = "SELECT t_asc, id FROM items ORDER BY t_asc DESC, id LIMIT 20";
        const resText = await core.execute(sqlText);
        if (!("batches" in resText)) throw new Error("expected SELECT");
        const expText = (await pg.query(sqlText)).rows;
        expect(oracleRows(resText)).toEqual(expText);
        expect(groupsPruned).toBeGreaterThanOrEqual(groups - 2);
        reach.beginHistory();
        reach.reach("group-pruned-text");

        // 4. Random DATE DESC: TableScan filters on d_rand before decoding id for most batches,
        // emitting far fewer rows than the 20,000-row table.
        const sqlRand = "SELECT d_rand, id FROM items ORDER BY d_rand DESC, id LIMIT 20";
        const resRand = await core.execute(sqlRand);
        if (!("batches" in resRand)) throw new Error("expected SELECT");
        const expRand = norm((await pg.query<Record<string, unknown>>(sqlRand)).rows);
        expect(oracleRows(resRand)).toEqual(expRand);
        const scanRowsOut =
          core.lastProfile?.operators.find((op) => op.op === "scan")?.rowsOut ?? Infinity;
        expect(scanRowsOut).toBeLessThan(6000);
        reach.beginHistory();
        reach.reach("lazy-second-col-random");

        // 5. Wide SELECT * (late-sort) chronological DESC: also prunes >= 6 of 8 groups.
        groupsPruned = 0;
        groupsRead = 0;
        const sqlWide = "SELECT * FROM items ORDER BY d_asc DESC, id LIMIT 20";
        const resWide = await core.execute(sqlWide);
        if (!("batches" in resWide)) throw new Error("expected SELECT");
        const expWideIds = (
          await pg.query<{ id: string }>("SELECT id FROM items ORDER BY d_asc DESC, id LIMIT 20")
        ).rows.map((r) => r.id);
        expect(oracleRows(resWide).map((r) => r.id)).toEqual(expWideIds);
        expect(groupsPruned).toBeGreaterThanOrEqual(groups - 2);
        reach.beginHistory();
        reach.reach("late-sort-wide");

        // 6. Safe non-raising cast + safe WHERE filter keep Top-N group pruning active.
        groupsPruned = 0;
        groupsRead = 0;
        const sqlCast =
          "SELECT id, d_asc::TEXT AS d_txt FROM items WHERE id > '' ORDER BY d_asc DESC, id LIMIT 20";
        const resCast = await core.execute(sqlCast);
        if (!("batches" in resCast)) throw new Error("expected SELECT");
        const expCastIds = (
          await pg.query<{ id: string }>(
            "SELECT id FROM items WHERE id > '' ORDER BY d_asc DESC, id LIMIT 20",
          )
        ).rows.map((r) => r.id);
        expect(oracleRows(resCast).map((r) => r.id)).toEqual(expCastIds);
        expect(groupsPruned).toBeGreaterThanOrEqual(groups - 2);
        reach.beginHistory();
        reach.reach("safe-cast-pruned");

        // 7. Common date/timestamp constant filters & valid extract keep Top-N group pruning active.
        core.statementTime = BigInt(Date.now() - Date.UTC(2000, 0, 1)) * 1000n;
        const dateFilterQueries = [
          "SELECT id FROM items WHERE d_asc >= '2020-01-02' ORDER BY d_asc DESC, id LIMIT 20",
          "SELECT id FROM items WHERE ts_asc >= TIMESTAMPTZ '2020-01-02 00:00:00+00' ORDER BY ts_asc DESC, id LIMIT 20",
          "SELECT id FROM items WHERE d_asc < CURRENT_DATE ORDER BY d_asc DESC, id LIMIT 20",
          "SELECT id FROM items WHERE ts_asc > now() - INTERVAL '30 years' ORDER BY ts_asc DESC, id LIMIT 20",
          "SELECT id, extract(year FROM d_asc) AS yr FROM items ORDER BY d_asc DESC, id LIMIT 20",
        ];
        for (const sql of dateFilterQueries) {
          groupsPruned = 0;
          groupsRead = 0;
          const res = await core.execute(sql);
          if (!("batches" in res)) throw new Error("expected SELECT");
          const expIds = (await pg.query<{ id: string }>(sql)).rows.map((r) => r.id);
          expect(
            oracleRows(res).map((r) => r.id),
            sql,
          ).toEqual(expIds);
          expect(groupsPruned, sql).toBeGreaterThanOrEqual(groups - 2);
        }
        reach.beginHistory();
        reach.reach("date-filter-pruned");

        // 8. `= ANY($1)` filter keeps Top-N group pruning active.
        groupsPruned = 0;
        groupsRead = 0;
        const anyVals = allRows.slice(-60).map((r) => r.t_asc ?? "");
        const sqlAny =
          "SELECT id FROM items WHERE t_asc = ANY($1) ORDER BY d_asc DESC, id LIMIT 20";
        const resAny = await core.execute(sqlAny, [anyVals]);
        if (!("batches" in resAny)) throw new Error("expected SELECT");
        const expAnyIds = (await pg.query<{ id: string }>(sqlAny, [anyVals])).rows.map((r) => r.id);
        expect(oracleRows(resAny).map((r) => r.id)).toEqual(expAnyIds);
        expect(groupsPruned).toBeGreaterThanOrEqual(groups - 2);
        reach.beginHistory();
        reach.reach("any-filter-pruned");
      } finally {
        TableScan.prototype.close = origClose;
      }
    } finally {
      await core.close();
    }
  }, 120_000);

  it("preserves errors and volatile side effects regardless of storage layout (in memory vs compacted vs mixed)", async () => {
    const schema = [
      "CREATE TABLE sales (id INT PRIMARY KEY, day DATE, d DATE, c TEXT, units INT, price INT)",
    ];
    const insertPart1 =
      "INSERT INTO sales SELECT x, DATE '2024-01-01' + x / 10, CASE WHEN x > 4500 THEN DATE '2024-01-01' END, CASE WHEN x > 4500 THEN 'abc' END, CASE WHEN x = 5000 THEN 0 ELSE x END, 100 FROM generate_series(1, 7000) s(x)";
    const insertPart2 =
      "INSERT INTO sales SELECT x, DATE '2024-01-01' + x / 10, DATE '2024-01-01', 'abc', x, 100 FROM generate_series(7001, 9000) s(x)";
    const wideExtra = Array.from({ length: 16 }, (_, i) => `c${String(i)} TEXT`).join(", ");
    const wideVals = Array.from({ length: 16 }, (_, i) => `'v${String(i)}'`).join(", ");
    const wideLoad = [
      `CREATE TABLE wide_sales (id INT PRIMARY KEY, day DATE, units INT, price INT, ${wideExtra})`,
      `INSERT INTO wide_sales SELECT x, DATE '2024-01-01' + x / 10, CASE WHEN x = 8000 THEN 0 ELSE x END, 100, ${wideVals} FROM generate_series(1, 9000) s(x)`,
    ];
    const errorCases: ReadonlyArray<{
      readonly sql: string;
      readonly params?: readonly unknown[];
      readonly expectedCode: string;
      readonly mark:
        | "error-in-select"
        | "error-in-where"
        | "error-in-derived"
        | "error-in-second-key"
        | "error-in-pushed-scan-filter-desc-mixed"
        | "error-invalid-extract-and-similar"
        | "error-const-probe-fallback";
    }> = [
      {
        sql: "SELECT id, price / units AS unit_price FROM sales ORDER BY day LIMIT 5",
        expectedCode: "22012",
        mark: "error-in-select",
      },
      {
        sql: "SELECT id FROM sales WHERE price / units >= 0 ORDER BY day LIMIT 5",
        expectedCode: "22012",
        mark: "error-in-where",
      },
      {
        sql: "SELECT id FROM sales WHERE 10000 / units > 0 ORDER BY day DESC, id LIMIT 5",
        expectedCode: "22012",
        mark: "error-in-pushed-scan-filter-desc-mixed",
      },
      {
        sql: "SELECT id, unit_price FROM (SELECT id, day, price / units AS unit_price FROM sales) s ORDER BY day LIMIT 5",
        expectedCode: "22012",
        mark: "error-in-derived",
      },
      {
        sql: "SELECT id FROM sales ORDER BY day, price / units LIMIT 5",
        expectedCode: "22012",
        mark: "error-in-second-key",
      },
      {
        sql: "SELECT id, price / units AS unit_price, c0, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15 FROM wide_sales ORDER BY day LIMIT 5",
        expectedCode: "22012",
        mark: "error-in-select",
      },
      {
        sql: "SELECT id, extract(hour FROM d) AS h FROM sales ORDER BY day, id LIMIT 5",
        expectedCode: "0A000",
        mark: "error-invalid-extract-and-similar",
      },
      {
        sql: "SELECT id, date_part('zork', d) AS z FROM sales ORDER BY day, id LIMIT 5",
        expectedCode: "22023",
        mark: "error-invalid-extract-and-similar",
      },
      {
        sql: "SELECT id, c SIMILAR TO '(' AS m FROM sales ORDER BY day, id LIMIT 5",
        expectedCode: "2201B",
        mark: "error-invalid-extract-and-similar",
      },
      {
        sql: "SELECT id FROM sales WHERE day >= $1::date ORDER BY day, id LIMIT 5",
        params: ["not-a-date"],
        expectedCode: "22007",
        mark: "error-const-probe-fallback",
      },
      {
        sql: "SELECT id FROM sales WHERE day > (now() - INTERVAL '9999999 years')::date ORDER BY day, id LIMIT 5",
        expectedCode: "22008",
        mark: "error-const-probe-fallback",
      },
    ];

    await pg.exec("DROP TABLE IF EXISTS sales, wide_sales; DROP SEQUENCE IF EXISTS sq");
    for (const s of [...schema, insertPart1, insertPart2, ...wideLoad]) await pg.exec(s);

    const expected = new Map<string, string>();
    for (const { sql, params, expectedCode } of errorCases) {
      const code = await pg.query(sql, params as unknown[] | undefined).then(
        () => "rows",
        (error: unknown) => (error as { code?: string }).code ?? "ERR",
      );
      expect(code, sql).toBe(expectedCode);
      expected.set(sql, code);
    }

    // Untaken conditional branch with failing column-free subexpression must return rows, not error.
    const untakenSql =
      "SELECT id FROM sales WHERE CASE WHEN id = -1 THEN day > (now() - INTERVAL '9999999 years')::date ELSE true END ORDER BY day, id LIMIT 5";
    const untakenExp = (await pg.query<{ id: number }>(untakenSql)).rows.map((r) => r.id);

    for (const stored of ["in memory", "compacted", "mixed"] as const) {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        for (const s of [...schema, insertPart1, ...wideLoad]) await db.execute(s);
        if (stored === "mixed") {
          await db.compact();
          await db.execute(insertPart2);
        } else {
          await db.execute(insertPart2);
          if (stored === "compacted") await db.compact();
        }

        for (const { sql, params, mark } of errorCases) {
          const got = await db.query(sql, params as never).then(
            () => "rows",
            (error: unknown) => (error as { sqlState?: string }).sqlState ?? "ERR",
          );
          expect(got, `${stored}: ${sql}`).toBe(expected.get(sql));
          reach.beginHistory();
          reach.reach(mark);
        }

        const untakenGot = (await db.query(untakenSql)).rows().map((r) => r.id);
        expect(untakenGot, `${stored}: untaken CASE branch`).toEqual(untakenExp);

        // Volatile side effect: nextval('sq') in WHERE must run for all 9,000 rows, not 2,048.
        await db.execute("CREATE SEQUENCE sq");
        const count = await db.transaction(async (tx) => {
          await tx.execute("SELECT id FROM sales WHERE nextval('sq') > 0 ORDER BY day LIMIT 3");
          return (await tx.execute("SELECT currval('sq') AS n")).rows()[0]?.n;
        });
        expect(Number(count), `${stored}: nextval count`).toBe(9000);
        reach.beginHistory();
        reach.reach("volatile-nextval");
      } finally {
        await db.close();
      }
    }
  }, 120_000);
});

describe("Top-N scan pushdown differential vs PGlite", () => {
  for (const seed of seedsFor("next-topn-scan-pushdown", [0x9101, 0x9102]))
    it(`matches PGlite across types, specials, NULLS, ties, offsets, deletes and memory tail (seed ${String(seed)})`, async () => {
      const random = mulberry32(seed);
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        const ddl = `CREATE TABLE mix (
          id INTEGER PRIMARY KEY,
          f DOUBLE PRECISION,
          b BIGINT,
          t TEXT,
          tag TEXT
        )`;
        await db.execute(ddl);
        await pg.exec(`DROP TABLE IF EXISTS mix; ${ddl.replace("t TEXT", 't TEXT COLLATE "C"')}`);

        const floats: Array<number | null> = [
          null,
          Number.NaN,
          -Infinity,
          -10.5,
          -0,
          0,
          1.25,
          Infinity,
        ];
        const bigs: Array<bigint | null> = [
          null,
          -(1n << 62n) - 1n,
          -(1n << 53n) - 1n,
          -1n,
          0n,
          1n,
          (1n << 53n) + 1n,
          (1n << 62n) + 1n,
        ];
        const texts: Array<string | null> = [null, "", "a", "aa", "B", "m", "z", "z".repeat(40)];

        const total = 4500;
        const rows: Array<{
          id: number;
          f: number | null;
          b: bigint | null;
          t: string | null;
          tag: string;
        }> = [];
        for (let id = 0; id < total; id++) {
          rows.push({
            id,
            f: floats[Math.floor(random() * floats.length)] ?? null,
            b: bigs[Math.floor(random() * bigs.length)] ?? null,
            t: texts[Math.floor(random() * texts.length)] ?? null,
            tag: `tag_${String(id % 100)}`,
          });
        }

        // Flush first 3 chunks into durable groups, leave last chunk in memory, and delete some rows.
        for (let from = 0; from < 3600; from += 1200) {
          await db.insert("mix", rows.slice(from, from + 1200));
          await db.compact();
        }
        await db.insert("mix", rows.slice(3600));
        await db.execute("DELETE FROM mix WHERE id % 11 = 0");

        for (let from = 0; from < total; from += 300) {
          const part = rows.slice(from, from + 300);
          await pg.exec(
            `INSERT INTO mix VALUES ${part
              .map(
                (r) =>
                  `(${String(r.id)},${
                    r.f === null ? "NULL" : `'${Object.is(r.f, -0) ? "-0" : String(r.f)}'::float8`
                  },${r.b === null ? "NULL" : `${String(r.b)}::bigint`},${
                    r.t === null ? "NULL" : `'${r.t}'`
                  },'${r.tag}')`,
              )
              .join(",")}`,
          );
        }
        await pg.exec("DELETE FROM mix WHERE id % 11 = 0");

        const cases: Array<{
          col: "f" | "b" | "t";
          dir: "ASC" | "DESC";
          nulls: "FIRST" | "LAST";
          limit: number;
          offset: number;
          withTies: boolean;
        }> = [
          { col: "f", dir: "DESC", nulls: "LAST", limit: 15, offset: 0, withTies: false },
          { col: "f", dir: "ASC", nulls: "FIRST", limit: 15, offset: 5, withTies: false },
          { col: "f", dir: "DESC", nulls: "FIRST", limit: 10, offset: 2, withTies: true },
          { col: "b", dir: "DESC", nulls: "LAST", limit: 15, offset: 0, withTies: false },
          { col: "b", dir: "ASC", nulls: "FIRST", limit: 15, offset: 10, withTies: false },
          { col: "b", dir: "ASC", nulls: "LAST", limit: 12, offset: 0, withTies: true },
          { col: "t", dir: "DESC", nulls: "LAST", limit: 15, offset: 0, withTies: false },
          { col: "t", dir: "ASC", nulls: "FIRST", limit: 15, offset: 4, withTies: false },
          { col: "t", dir: "DESC", nulls: "FIRST", limit: 12, offset: 3, withTies: true },
        ];

        for (const c of cases) {
          const tail = c.withTies
            ? `OFFSET ${String(c.offset)} FETCH FIRST ${String(c.limit)} ROWS WITH TIES`
            : `LIMIT ${String(c.limit)} OFFSET ${String(c.offset)}`;
          const sql = `SELECT id, tag FROM mix ORDER BY ${c.col} ${c.dir} NULLS ${c.nulls}, id ASC ${tail}`;
          const got = (await db.query(sql)).rows().map((r) => [r.id, r.tag]);
          const exp = (await pg.query<{ id: number; tag: string }>(sql)).rows.map((r) => [
            r.id,
            r.tag,
          ]);
          expect(got, sql).toEqual(exp);
          reach.beginHistory();
          if (c.col === "f") reach.reach("float-specials");
          if (c.col === "b") reach.reach("wide-bigint");
          if (c.nulls === "FIRST") reach.reach("nulls-first");
          if (c.nulls === "LAST") reach.reach("nulls-last");
          if (c.withTies) reach.reach("with-ties");
          if (c.offset > 0) reach.reach("offset");
          reach.reach("deleted-and-memory");
        }
      } finally {
        await db.close();
      }
    }, 120_000);
});
