/**
 * Columnar literal `VALUES` packing verified against PostgreSQL (PGlite):
 * all physical column types (including safe/big int64, mixed/128-bit/wide/NaN decimals,
 * intervals, UUID, varlen NULLs and >256 KiB chunk splits, >2,048 rows), INSERT, UPSERT
 * (DO UPDATE, DO NOTHING, RETURNING, triggers), standalone VALUES, non-literal fallbacks,
 * exact SQLSTATE error parity, and 32 / 64 / 128 MiB memory caps.
 *
 * Law: Packing pure-literal multi-row `VALUES` into `ValuesChunk`s must preserve exact
 * PostgreSQL row results, coercions, and error SQLSTATEs while eliminating per-cell AST
 * bloat (`retainedBytes` shrinks proportionally to row count) and causing no additional
 * refusals at 32 / 64 / 128 MiB.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, VALUES_PACK_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { EXECUTOR_COSTS } from "../exec/executor.js";
import { createLowerer } from "../lower/create.js";
import { MinnowDatabase } from "../owner/database.js";
import { retainedBytes } from "../owner/rule-cache.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { Harness, rules } from "../write/test-support.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const reach = createReach("next-values-pack", VALUES_PACK_REACH);
afterAll(() => reach.assertReached());

function norm(rows: ReadonlyArray<Record<string, unknown>>): string[] {
  return rows.map((row) =>
    Object.keys(row)
      .sort()
      .map((k) => {
        const v = row[k];
        if (v === null || v === undefined) return `${k}=null`;
        if (typeof v === "bigint") return `${k}=${v.toString()}`;
        if (v instanceof Date) return `${k}=${v.toISOString()}`;
        if (typeof v === "number") return `${k}=${Object.is(v, -0) ? "-0" : String(v)}`;
        if (typeof v === "string" || typeof v === "boolean") return `${k}=${String(v)}`;
        return `${k}=${JSON.stringify(v)}`;
      })
      .join("|"),
  );
}

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
});
afterAll(async () => {
  await pg.close();
});

it("packs pure-literal multi-row VALUES into compact chunks and falls back for params or single rows", async () => {
  reach.beginHistory();
  const h = new Harness("strict", "memory");
  await h.open();
  const lowerer = createLowerer();
  try {
    const ctx = () => ({
      catalog: h.path.catalog,
      statistics: { table: () => null },
      costs: EXECUTOR_COSTS,
    });
    const createSql =
      "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, name TEXT NOT NULL, amount INTEGER NOT NULL, v INTEGER NOT NULL)";
    const tx = await h.path.begin();
    const ddl = lowerer.lower(createSql, ctx());
    expect(ddl.kind).toBe("ddl");
    if (ddl.kind === "ddl" && ddl.change !== null) {
      const st = tx.statement({ rules });
      await st.changeCatalog(ddl.change);
      await st.end();
    }
    await (
      await tx.commit(null)
    ).durable;

    const vals = Array.from(
      { length: 1000 },
      (_, i) =>
        `(${String(i + 1)}, ${String(i % 40)}, 'item-${String(i + 1)}', ${String(i * 7)}, 1)`,
    ).join(",");
    const bulk = lowerer.lower(
      `INSERT INTO t (id, g, name, amount, v) VALUES ${vals} ON CONFLICT (id) DO UPDATE SET name = excluded.name, v = excluded.v`,
      ctx(),
    );
    expect(bulk.kind).toBe("modify");
    if (bulk.kind !== "modify") throw new Error("expected modify");
    const root = bulk.plan.root;
    expect(root.op).toBe("modify");
    if (root.op !== "modify") throw new Error("expected modify rel");
    const src = root.input.op === "project" ? root.input.input : root.input;
    expect(src.op).toBe("values");
    if (src.op !== "values") throw new Error("expected values rel");
    expect(src.rows.length).toBe(0);
    expect(src.chunks?.length).toBe(1);
    expect(src.chunks?.[0]?.length).toBe(1000);
    // 1,000 rows x 5 cols packed into 5 FlatVectors is ~40 KiB, far below unpacked ~500+ KiB.
    expect(retainedBytes(bulk.plan)).toBeLessThan(120 * 1024);

    // Fallback when a cell contains a parameter.
    const withParam = lowerer.lower(
      "INSERT INTO t (id, g, name, amount, v) VALUES (1, 1, 'a', 1, $1), (2, 2, 'b', 2, 2)",
      ctx(),
    );
    expect(withParam.kind).toBe("modify");
    if (withParam.kind === "modify" && withParam.plan.root.op === "modify") {
      const pSrc =
        withParam.plan.root.input.op === "project"
          ? withParam.plan.root.input.input
          : withParam.plan.root.input;
      expect(pSrc.op).toBe("values");
      if (pSrc.op === "values") {
        expect(pSrc.chunks).toBeUndefined();
        expect(pSrc.rows.length).toBe(2);
      }
    }
    reach.reach("fallback-param-row");

    // Fallback for single-row VALUES.
    const single = lowerer.lower(
      "INSERT INTO t (id, g, name, amount, v) VALUES (1, 1, 'a', 1, 1)",
      ctx(),
    );
    expect(single.kind).toBe("modify");
    if (single.kind === "modify" && single.plan.root.op === "modify") {
      const sSrc =
        single.plan.root.input.op === "project"
          ? single.plan.root.input.input
          : single.plan.root.input;
      expect(sSrc.op).toBe("values");
      if (sSrc.op === "values") {
        expect(sSrc.chunks).toBeUndefined();
        expect(sSrc.rows.length).toBe(1);
      }
    }
    reach.reach("fallback-single-row");
  } finally {
    await h.close();
  }
});

for (const seed of seedsFor("next-values-pack-pglite", [70201, 70202])) {
  it(`matches PGlite across all types, >2048 rows, wide strings, upserts, triggers, and errors (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const rand = mulberry32(seed);
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 64 << 20,
    });
    const schema = `vp_${String(seed)}`;
    try {
      await pg.exec(`DROP SCHEMA IF EXISTS ${schema} CASCADE; CREATE SCHEMA ${schema}`);
      const ddl = `CREATE TABLE all_types (
        id INTEGER PRIMARY KEY,
        b BOOLEAN,
        bi BIGINT,
        f DOUBLE PRECISION,
        r REAL,
        t TEXT,
        d NUMERIC,
        u UUID,
        iv INTERVAL
      )`;
      await db.execute(ddl);
      await pg.exec(`SET search_path TO ${schema}; ${ddl}`);

      const checkSql = async (sql: string, label: string) => {
        const mRows = (await db.query<Record<string, unknown>>(sql)).rows();
        const pRes = await pg.query<Record<string, unknown>>(sql);
        expect(norm(mRows), label).toEqual(norm(pRes.rows));
        return mRows;
      };

      // 1. All physical types + NULLs + safe/big int64 + mixed/128-bit/NaN decimals.
      const pureLiteralsSql = `INSERT INTO all_types (id, b, bi, f, t, d) VALUES
        (10, true, 42, 1.5, 'alpha', 12.34),
        (11, false, 9007199254740995, -0.0, NULL, 99999999999999999999999999999.123456),
        (12, NULL, NULL, NULL, 'gamma', NULL),
        (13, true, -9007199254740999, 0.0, '', 12345678901234567890123456789012345.67)`;
      await db.execute(pureLiteralsSql);
      await pg.exec(pureLiteralsSql);
      const mixedSql = `INSERT INTO all_types VALUES
        (1, true, 42, 1.5, 2.5, 'alpha', 12.34, '11111111-1111-4111-8111-111111111111', INTERVAL '1 day 2 hours'),
        (2, false, 9007199254740995, -0.0, -3.25, NULL, 99999999999999999999999999999.123456, '22222222-2222-4222-8222-222222222222', INTERVAL '2 months 3 days'),
        (3, NULL, NULL, 'NaN'::double precision, NULL, 'gamma', 'NaN'::numeric, NULL, NULL),
        (4, true, -9007199254740999, 0.0, 0.5, '', 12345678901234567890123456789012345.67, '33333333-3333-4333-8333-333333333333', INTERVAL '30 seconds')`;
      await db.execute(mixedSql);
      await pg.exec(mixedSql);
      await checkSql(
        "SELECT id, b, bi::text AS bi, f::text AS f, r::text AS r, t, d::text AS d, u::text AS u, iv::text AS iv FROM all_types ORDER BY id",
        "all-types-and-nulls",
      );
      reach.reach("packed-all-types-and-nulls");
      reach.reach("packed-mixed-decimals");

      // 2. Over BATCH_ROWS (2,400 rows in one VALUES statement) + UPSERT DO UPDATE + DO NOTHING + RETURNING.
      const itemsDdl =
        "CREATE TABLE items (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, name TEXT NOT NULL, v INTEGER NOT NULL)";
      await db.execute(itemsDdl);
      await pg.exec(itemsDdl);

      const bigVals = Array.from(
        { length: 2400 },
        (_, i) =>
          `(${String(i + 1)}, ${String(Math.floor(rand() * 50))}, 'name-${String(i + 1)}', 1)`,
      ).join(",");
      await db.execute(`INSERT INTO items VALUES ${bigVals}`);
      await pg.exec(`INSERT INTO items VALUES ${bigVals}`);
      await checkSql("SELECT count(*)::int AS n, sum(v)::int AS s FROM items", "over-batch-rows");
      reach.reach("packed-insert-multi-row");
      reach.reach("packed-over-batch-rows");

      // UPSERT DO UPDATE with overlapping + new keys
      const upsertVals = Array.from(
        { length: 400 },
        (_, i) =>
          `(${String(2201 + i)}, ${String(i % 20)}, 'upd-${String(2201 + i)}', ${String(i + 10)})`,
      ).join(",");
      const upsertSql = `INSERT INTO items (id, g, name, v) VALUES ${upsertVals} ON CONFLICT (id) DO UPDATE SET name = excluded.name, v = excluded.v`;
      await db.execute(upsertSql);
      await pg.exec(upsertSql);
      await checkSql(
        "SELECT id, g, name, v FROM items WHERE id >= 2195 ORDER BY id",
        "packed-upsert-update",
      );
      reach.reach("packed-upsert-update");

      // UPSERT DO NOTHING + RETURNING
      const nothingSql =
        "INSERT INTO items VALUES (1, 0, 'skip', 99), (2601, 1, 'kept-a', 7), (2602, 2, 'kept-b', 8) ON CONFLICT (id) DO NOTHING RETURNING id, name, v";
      const mRet = (await db.execute<Record<string, unknown>>(nothingSql)).rows();
      const pRet = (await pg.query<Record<string, unknown>>(nothingSql)).rows;
      expect(norm(mRet)).toEqual(norm(pRet));
      reach.reach("packed-upsert-nothing");
      reach.reach("packed-returning");

      // 3. Wide varlen strings (>256 KiB total) forcing chunk split inside packLiteralValues.
      const wideSql = `INSERT INTO items VALUES
        (3001, 1, '${"a".repeat(180_000)}', 1),
        (3002, 2, '${"b".repeat(180_000)}', 2),
        (3003, 3, 'short', 3)`;
      await db.execute(wideSql);
      await pg.exec(wideSql);
      await checkSql(
        "SELECT id, length(name)::int AS len, v FROM items WHERE id >= 3001 ORDER BY id",
        "wide-varlen-split",
      );
      reach.reach("packed-wide-varlen-split");

      // 4. Standalone multi-row VALUES query (including wide >128-bit NUMERIC).
      await checkSql(
        "SELECT a, b, c::text AS c FROM (VALUES (1, 'x', 1.25::numeric), (2, NULL, 123456789012345678901234567890123456789012345.67::numeric), (3, 'z', 'NaN'::numeric)) AS q(a, b, c) ORDER BY a",
        "standalone-values",
      );
      reach.reach("packed-standalone-values");

      // 5. Trigger firing on packed multi-row INSERT.
      await db.execute("CREATE TABLE log (id INTEGER PRIMARY KEY, src INTEGER NOT NULL)");
      await db.execute(
        "CREATE TRIGGER tr_items AFTER INSERT ON items BEGIN INSERT INTO log VALUES (NEW.id + 50000, NEW.id); END",
      );
      await db.execute("INSERT INTO items VALUES (4001, 1, 't1', 1), (4002, 2, 't2', 2)");
      const logRows = (await db.query("SELECT id, src FROM log ORDER BY id")).rows();
      expect(logRows).toEqual([
        { id: 54001, src: 4001 },
        { id: 54002, src: 4002 },
      ]);
      reach.reach("packed-with-trigger");

      // 6. Exact SQLSTATE errors matching PGlite: overflow (22003), invalid cast (22P02),
      //    and ON CONFLICT DO UPDATE affecting same row twice (21000).
      const checkErr = async (sql: string, expectedCode: string) => {
        let mCode: string | null = null;
        try {
          await db.execute(sql);
        } catch (error) {
          mCode = (error as { sqlState?: string }).sqlState ?? "ERR";
        }
        let pCode: string | null = null;
        try {
          await pg.exec(sql);
        } catch (error) {
          pCode = (error as { code?: string }).code ?? "ERR";
        }
        expect(mCode).toBe(expectedCode);
        expect(pCode).toBe(expectedCode);
      };
      await checkErr(
        "INSERT INTO items VALUES (5001, 1, 'ok', 1), (5002, 1, 'bad', 3000000000)",
        "22003",
      );
      reach.reach("error-overflow-22003");
      await checkErr(
        "INSERT INTO items VALUES (5003, 1, 'ok', 1), (5004, 1, 'bad', 'nope')",
        "22P02",
      );
      reach.reach("error-cast-22P02");
      await checkErr(
        "INSERT INTO items VALUES (1, 1, 'dup1', 1), (1, 1, 'dup2', 2) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
        "21000",
      );
      reach.reach("error-conflict-twice-21000");
    } finally {
      await db.close();
    }
  });
}

it("executes 1,000-row VALUES upserts cleanly at 32, 64, and 128 MiB caps", async () => {
  reach.beginHistory();
  for (const [mib, state] of [
    [32, "cap-32m"],
    [64, "cap-64m"],
    [128, "cap-128m"],
  ] as const) {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: mib << 20,
    });
    try {
      await db.execute(
        "CREATE TABLE u (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, name TEXT NOT NULL, amount INTEGER NOT NULL, v INTEGER NOT NULL)",
      );
      for (let round = 1; round <= 2; round++) {
        for (let at = 1; at <= 3000; at += 1000) {
          const vals = Array.from(
            { length: 1000 },
            (_, i) =>
              `(${String(at + i)}, ${String((at + i) % 40)}, 'item-${String(at + i)}', ${String((at + i) * 7)}, ${String(round)})`,
          ).join(",");
          await db.execute(
            `INSERT INTO u (id, g, name, amount, v) VALUES ${vals} ON CONFLICT (id) DO UPDATE SET name = excluded.name, amount = excluded.amount, v = excluded.v`,
          );
        }
      }
      const count = (
        await db.query<{ n: number }>("SELECT count(*)::int AS n FROM u WHERE v = 2")
      ).rows();
      expect(count).toEqual([{ n: 3000 }]);
      reach.reach(state);
    } finally {
      await db.close();
    }
  }
});
