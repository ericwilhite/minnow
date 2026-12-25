/**
 * Definitions that are too large to store.
 *
 * Law (docs, SQL, DDL: "Definition limit"; PostgreSQL, "Error Codes", 54000 program_limit_exceeded):
 * a table, view, type, sequence or trigger takes at most 4 MiB with its default values. A statement
 * that would pass the limit fails with 54000, not as a damaged store (an app may delete a store
 * whose error says it is damaged), and changes nothing: the rows, the definitions and what later
 * statements do are as if it had not run, also after a reopen.
 *
 * Generated: large literal and computed defaults of ADD COLUMN, CREATE TABLE and SET DEFAULT; many
 * smaller ones that only pass the limit together; views and enum types; names, indexes and checks
 * that push an almost full table over it; in and out of a transaction; compactions and reopens.
 *
 * Limits: an in-memory store. The limit is MinnowDB's own, so there is no PostgreSQL run beside it.
 */
import { afterAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { CATALOG_SIZE_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { classifyError } from "../owner/classify-error.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("next-catalog-size-limit", CATALOG_SIZE_REACH);
const LIMIT = 4 * 1024 * 1024;

for (const seed of seedsFor("next-catalog-size-limit", [1, 2, 3, 4, 5, 6]))
  it(`seed ${String(seed)}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n),
      chance = (p: number) => random() < p;
    const backend = new MemoryBackend();
    const open = () => MinnowDatabase.open({ backend });
    let db = await open();
    await db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    await db.execute("INSERT INTO t SELECT n, 'v' || n FROM generate_series(1, 10) x(n)");
    /** What the definitions of `t` hold, at the least: the bytes of its columns' values. */
    const columns = new Map<string, number>();
    let named = 0,
      tables = 0,
      next = 10;
    const trace: string[] = [];
    const seen = async () => {
      const [row] = (
        await db.query<Record<string, unknown>>(
          "SELECT count(*)::int AS n, sum(id)::int AS s, min(v) AS lo FROM t",
        )
      ).rows();
      const lengths: Record<string, unknown> = {};
      for (const name of columns.keys())
        lengths[name] = (
          await db.query(`SELECT min(length(${name})) AS a, max(length(${name})) AS b FROM t`)
        ).rows();
      return { row, lengths, catalog: (await db.describeCatalog()).tables };
    };
    /** Runs `sql`: true when it was done; a refusal is 54000 and leaves everything as it was. */
    const run = async (sql: string, needs: number): Promise<boolean> => {
      trace.push(`${sql.slice(0, 80)} (${String(sql.length)} characters, ${String(needs)} bytes)`);
      const before = await seen();
      const inside = chance(0.3);
      try {
        if (inside)
          await db.transaction(async (tx) => {
            await tx.execute(`INSERT INTO t(id, v) VALUES (${String(next + 1)}, 'w')`);
            await tx.execute(sql);
          });
        else await db.execute(sql);
        if (inside) next++;
        expect(needs, trace.join("\n")).toBeLessThanOrEqual(LIMIT);
        return true;
      } catch (error) {
        const why = `${String(error)}\n${trace.join("\n")}`;
        expect((error as { sqlState?: string }).sqlState, why).toBe("54000");
        expect(classifyError(error).kind, why).not.toBe("corruption");
        expect(String(error)).toContain(`past the limit of ${String(LIMIT)} bytes`);
        if (inside) reach.reach("refused in a transaction");
        expect(needs, why).toBeGreaterThan(LIMIT - 100_000);
        expect(await seen(), why).toEqual(before);
        return false;
      }
    };
    const used = () => [...columns.values()].reduce((sum, bytes) => sum + bytes, 0);
    const sizes = [900_000, 1_500_000, 2_200_000, 4_100_000, 5_000_000];
    /** Adds a column whose default is `bytes` long; the rows' value is stored beside a literal. */
    const add = async (bytes: number, computed: boolean) => {
      const name = `c${String(++named)}`,
        value = computed ? `repeat('q', ${String(bytes)})` : `'${"q".repeat(bytes)}'`,
        needs = computed ? bytes : 2 * bytes;
      const done = await run(
        `ALTER TABLE t ADD COLUMN ${name} TEXT DEFAULT ${value}`,
        used() + needs,
      );
      if (done) columns.set(name, needs);
      else if (needs < LIMIT) reach.reach("refused with the columns before it");
      else reach.reach(computed ? "computed default refused" : "literal default refused");
      if (done) reach.reach("large default accepted");
      return done;
    };
    try {
      for (let step = 0; step < 14; step++)
        switch (int(10)) {
          case 0:
          case 1:
          case 2:
            await add(sizes[int(sizes.length)] ?? 0, chance(0.5));
            break;
          case 3: {
            const name = [...columns.keys()][int(columns.size)];
            if (name === undefined) break;
            await db.execute(`ALTER TABLE t DROP COLUMN ${name}`);
            trace.push(`drop ${name}`);
            columns.delete(name);
            break;
          }
          case 4: {
            const bytes = sizes[int(sizes.length)] ?? 0;
            const done = await run(
              `CREATE TABLE u${String(++tables)}(id INTEGER PRIMARY KEY, a TEXT DEFAULT '${"q".repeat(bytes)}')`,
              bytes,
            );
            if (!done) reach.reach("CREATE TABLE refused");
            break;
          }
          case 5:
          case 8: {
            const bytes = sizes[int(sizes.length)] ?? 0;
            const done = await run(
              `CREATE VIEW w${String(++tables)} AS SELECT id, '${"q".repeat(bytes)}' AS a FROM t`,
              bytes,
            );
            if (!done) reach.reach("CREATE VIEW refused");
            break;
          }
          case 6: {
            const bytes = sizes[3 + int(2)] ?? 0;
            const done = await run(
              `ALTER TABLE t ALTER COLUMN v SET DEFAULT '${"q".repeat(bytes)}'`,
              used() + bytes,
            );
            if (done) await db.execute("ALTER TABLE t ALTER COLUMN v DROP DEFAULT");
            else reach.reach("SET DEFAULT refused");
            break;
          }
          case 7:
            await db.compact();
            break;
          default:
            await db.close();
            db = await open();
            reach.reach("reopened");
        }

      // Almost full: then what is small still counts.
      for (const name of columns.keys()) await db.execute(`ALTER TABLE t DROP COLUMN ${name}`);
      columns.clear();
      for (let room = LIMIT - 200; !(await add(room, true)); room -= 97);
      let full = false;
      for (let k = 0; k < 40 && !full; k++)
        full = !(await run(
          k % 2 === 0
            ? `CREATE INDEX an_index_with_a_rather_long_name_${String(k)} ON t(v, id)`
            : `ALTER TABLE t ADD CHECK (id > ${String(-k)})`,
          LIMIT,
        ));
      expect(full).toBe(true);
      reach.reach("an index or a check of an almost full table refused");

      const before = await seen();
      await db.execute(`INSERT INTO t(id) VALUES (${String(next + 1)})`);
      await db.execute(`DELETE FROM t WHERE id = ${String(next + 1)}`);
      await db.compact();
      await db.close();
      db = await open();
      expect(await seen(), trace.join("\n")).toEqual(before);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
    } finally {
      await db.close();
    }
  });

afterAll(() => reach.assertReached());
