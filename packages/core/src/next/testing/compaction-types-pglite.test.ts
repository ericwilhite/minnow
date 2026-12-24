/**
 * Compaction of a table with a column of every stored type, against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL's rows, since `compact()` changes none (docs, storage, "Automatic maintenance &
 * compacting storage"): every value, NULL and type modifier is what was written, by scan, by key
 * and after a reopen, and `checkIntegrity()` finds nothing. Generated: which columns the table has,
 * which are NOT NULL or indexed, NULLs, row counts either side of a compaction's step, deletes and
 * updates that make it rewrite groups, a table dropped below this one so that it moves groups, and
 * columns added and dropped between them.
 *
 * Limits: one store in memory; no BYTEA column (SQL cannot declare one); a crash during a
 * compaction is long-lived-maintenance.test.ts's.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { COMPACTION_TYPES_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const SEEDS = seedsFor("next-compaction-types", [3, 17, 58, 104, 911, 4_242]);
const reach = createReach("next-compaction-types", COMPACTION_TYPES_REACH);

/** Every stored type: its declaration, and SQL giving its value for the integer `n`. */
const TYPES: ReadonlyArray<readonly [declared: string, value: string]> = [
  ["BOOLEAN", "n % 2 = 0"],
  ["SMALLINT", "(n % 30000)::smallint"],
  ["INTEGER", "n * 3"],
  ["BIGINT", "n::bigint * 4000000000"],
  ["REAL", "(n::real / 4)::real"],
  ["DOUBLE PRECISION", "n::double precision / 3"],
  ["NUMERIC", "n::numeric / 8"],
  ["NUMERIC(12,3)", "(n::numeric / 8)::numeric(12,3)"],
  ["NUMERIC(30,2)", "n::numeric * 1000000000000000000000"],
  ["TEXT", "'t' || md5(n::text)"],
  ["VARCHAR", "'v' || n::text"],
  ["VARCHAR(40)", "md5(n::text)"],
  ["VARCHAR(3)", "'é' || (n % 100)::text"],
  ["DATE", "DATE '2020-01-01' + n % 3000"],
  ["TIME", "TIME '00:00:01' + (n % 80000) * INTERVAL '1 second'"],
  ["TIMESTAMP", "TIMESTAMP '2020-01-01 00:00:00.5' + n * INTERVAL '1 minute'"],
  ["TIMESTAMPTZ", "TIMESTAMPTZ '2020-01-01 00:00:00.25+00' + n * INTERVAL '1 minute'"],
  ["INTERVAL", "n * INTERVAL '1 hour'"],
  ["UUID", "md5(n::text)::uuid"],
  ["JSON", `('{"a": ' || n::text || '}')::json`],
  ["JSONB", `('{"a": ' || n::text || '}')::jsonb`],
  [
    "compaction_mood",
    "(CASE n % 3 WHEN 0 THEN 'sad' WHEN 1 THEN 'ok' ELSE 'happy' END)::compaction_mood",
  ],
  ["INTEGER[]", "ARRAY[n, NULL, n + 1]"],
  ["TEXT[]", "ARRAY[n::text, NULL]"],
  ["NUMERIC[]", "ARRAY[n::numeric / 2]"],
];
const UNINDEXED = new Set(["JSON", "JSONB", "INTERVAL"]);

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
  await pg.exec("SET TIME ZONE 'UTC'");
  await pg.exec("CREATE TYPE compaction_mood AS ENUM ('sad','ok','happy')");
}, heavyTestTimeout(60_000));
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

for (const seed of SEEDS)
  it(`keeps every type through compaction (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (below: number) => Math.floor(random() * below);
    const backend = new MemoryBackend();
    const open = () => MinnowDatabase.open({ backend, memoryLimitBytes: 64 << 20 });
    let db = await open();
    const trace: string[] = [];
    const both = async (sql: string): Promise<void> => {
      trace.push(sql.length > 200 ? `${sql.slice(0, 200)}…` : sql);
      await pg.exec(sql);
      await db.execute(sql);
    };

    const columns: Array<{ name: string; type: string; value: string }> = TYPES.map(
      ([type, value], k) => ({
        name: `c${String(k)}`,
        type,
        value:
          random() < 0.6 ? `CASE WHEN n % 5 = ${String(k % 5)} THEN NULL ELSE ${value} END` : value,
      }),
    );
    const declare = (column: (typeof columns)[number]) =>
      `${column.name} ${column.type}${column.value.startsWith("CASE WHEN n % 5") ? "" : " NOT NULL"}`;
    let next = 1;
    const insert = async (rows: number) => {
      await both(
        `INSERT INTO kept(id,n${columns.map(({ name }) => `,${name}`).join("")}) SELECT n,n${columns
          .map(({ value }) => `,${value}`)
          .join("")} FROM generate_series(${String(next)},${String(next + rows - 1)}) x(n)`,
      );
      next += rows;
    };
    const check = async () => {
      const at = `seed ${String(seed)}:\n${trace.join("\n")}`;
      const sql = `SELECT id${columns.map(({ name }) => `,${name}::text ${name}`).join("")} FROM kept`;
      const expected = (await pg.query<Record<string, unknown>>(`${sql} ORDER BY id`)).rows;
      const actual = (await db.query<Record<string, unknown>>(`${sql} ORDER BY id`)).rows();
      expect(actual.length, at).toBe(expected.length);
      for (const [k, row] of expected.entries()) expect(actual[k], at).toEqual(row);
      const one = expected[int(expected.length)];
      if (one !== undefined)
        expect((await db.query(`${sql} WHERE id = $1`, [Number(one.id)])).rows(), at).toEqual([
          one,
        ]);
      expect(await db.checkIntegrity(), at).toMatchObject({ ok: true, issues: [] });
    };

    try {
      await pg.exec("DROP TABLE IF EXISTS kept; DROP TABLE IF EXISTS below");
      await db.execute("CREATE TYPE compaction_mood AS ENUM ('sad','ok','happy')");
      await both("CREATE TABLE below(id INTEGER PRIMARY KEY,v TEXT)");
      await both(
        "INSERT INTO below SELECT g,md5(g::text)||md5((g+1)::text) FROM generate_series(1,30000) x(g)",
      );
      await db.compact();
      await both(
        `CREATE TABLE kept(id INTEGER PRIMARY KEY,n INTEGER,${columns.map(declare).join(",")})`,
      );
      if (random() < 0.5) {
        for (const { name, type } of columns)
          if (!UNINDEXED.has(type) && !type.endsWith("]"))
            await both(`CREATE INDEX kept_${name} ON kept(${name})`);
        reach.reach("every type indexed");
      }
      await insert([40, 257, 700, 3_000][int(4)] ?? 40);
      await db.compact();
      for (let step = 0; step < 4; step++) {
        const change = int(4);
        if (change === 0) await insert(1 + int(600));
        else if (change === 1)
          await both(`DELETE FROM kept WHERE id % ${String(2 + int(4))} = ${String(int(2))}`);
        else if (change === 2) await both(`UPDATE kept SET n = n + 1 WHERE id % 3 = 0`);
        else {
          const [type, value] = TYPES[int(TYPES.length)] ?? ["TEXT", "n::text"];
          const added = { name: `a${String(step)}`, type, value };
          await both(`ALTER TABLE kept ADD COLUMN ${added.name} ${added.type}`);
          await both(`UPDATE kept SET ${added.name} = ${value} WHERE id % 2 = 0`);
          columns.push(added);
          reach.reach("a column added after its rows");
          const dropped = columns.findIndex(({ name }) => name === `c${String(int(TYPES.length))}`);
          if (dropped >= 0) {
            await both(`ALTER TABLE kept DROP COLUMN ${columns[dropped]?.name ?? ""}`);
            columns.splice(dropped, 1);
            reach.reach("a dropped column");
          }
        }
        if (step === 1) await both("DROP TABLE below");
        const report = await db.compact();
        trace.push(`-- compact() ${JSON.stringify(report)}`);
        if (report.groupsRelocated > 0) reach.reach("a row group moved to a lower place");
        if (report.groupsRewritten > 0) reach.reach("rows rewritten");
        await check();
        if (random() < 0.4) {
          await db.close();
          db = await open();
          trace.push("-- reopen");
          reach.reach("reopened after the rewrite");
          await check();
        }
      }
    } finally {
      await db.close();
    }
  });
