/**
 * Non-batched direct trigger body execution (`owner/direct-trigger-body.ts`,
 * `owner/body-host.ts#tryRunDirectBody`, `owner/row-trigger-hooks.ts`) and multi-key batched
 * triggers (`WHERE id IN (OLD.k, NEW.k)` in `owner/trigger-batch-plan.ts`), compared against
 * PostgreSQL (PGlite) over random rows and shapes, plus work-count assertions.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { directTriggerBodyWork } from "../owner/direct-trigger-body.js";
import { triggerBatchTuning, triggerBatchWork } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { BATCH_ROWS } from "../vector/vector.js";

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(() => pg.close());
afterEach(() => {
  Object.assign(triggerBatchTuning, { enabled: true, rows: BATCH_ROWS });
});

async function resetPg(): Promise<void> {
  await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
}

async function pgRows(sql: string): Promise<unknown[][]> {
  const res = await pg.query(sql);
  return res.rows.map((r) => Object.values(r as Record<string, unknown>));
}

describe("direct row-by-row trigger execution and multi-key batching", () => {
  it.each(seedsFor("next-trigger-direct-pglite", [0xd101, 0xd102]))(
    "matches PGlite over random rows for BEFORE+AFTER same-target, RETURNING, nested, and multi-key IN triggers (seed %i)",
    async (seed) => {
      const rand = mulberry32(seed);
      const nextInt = (lo: number, hi: number) => lo + Math.floor(rand() * (hi - lo + 1));

      await resetPg();
      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: 64 << 20,
      });
      try {
        const schemaSql = [
          "CREATE TABLE src (id INT PRIMARY KEY, grp INT, v INT NOT NULL, note TEXT)",
          "CREATE TABLE stats (id INT PRIMARY KEY, n INT NOT NULL, total INT NOT NULL)",
          "CREATE TABLE grp_stats (id INT PRIMARY KEY, touches INT NOT NULL)",
          "CREATE TABLE audit (src_id INT NOT NULL, tag TEXT NOT NULL, val INT NOT NULL)",
          "CREATE TABLE nested_log (stats_id INT NOT NULL, n INT NOT NULL)",
        ];
        for (const s of schemaSql) {
          await db.execute(s);
          await pg.exec(s);
        }

        // Minnow triggers (SQL bodies).
        await db.execute(
          "CREATE TRIGGER t_bef BEFORE UPDATE ON src FOR EACH ROW BEGIN " +
            "UPDATE stats SET n = n + 1, total = total + NEW.v WHERE id = NEW.id; END",
        );
        await db.execute(
          "CREATE TRIGGER t_aft AFTER UPDATE ON src FOR EACH ROW BEGIN " +
            "UPDATE stats SET n = n + 2, total = total + OLD.v WHERE id = NEW.id; " +
            "INSERT INTO audit VALUES (NEW.id, 'u', NEW.v); END",
        );
        await db.execute(
          "CREATE TRIGGER t_grp AFTER UPDATE ON src FOR EACH ROW BEGIN " +
            "UPDATE grp_stats SET touches = touches + 1 WHERE id IN (OLD.grp, NEW.grp); END",
        );
        await db.execute(
          "CREATE TRIGGER t_nested AFTER UPDATE ON stats FOR EACH ROW BEGIN " +
            "INSERT INTO nested_log VALUES (NEW.id, NEW.n); END",
        );

        // Equivalent PostgreSQL triggers.
        await pg.exec(`
          CREATE FUNCTION f_bef() RETURNS trigger AS $$
          BEGIN
            UPDATE stats SET n = n + 1, total = total + NEW.v WHERE id = NEW.id;
            RETURN NEW;
          END; $$ LANGUAGE plpgsql;
          CREATE TRIGGER t_bef BEFORE UPDATE ON src FOR EACH ROW EXECUTE FUNCTION f_bef();

          CREATE FUNCTION f_aft() RETURNS trigger AS $$
          BEGIN
            UPDATE stats SET n = n + 2, total = total + OLD.v WHERE id = NEW.id;
            INSERT INTO audit VALUES (NEW.id, 'u', NEW.v);
            RETURN NULL;
          END; $$ LANGUAGE plpgsql;
          CREATE TRIGGER t_aft AFTER UPDATE ON src FOR EACH ROW EXECUTE FUNCTION f_aft();

          CREATE FUNCTION f_grp() RETURNS trigger AS $$
          BEGIN
            UPDATE grp_stats SET touches = touches + 1 WHERE id IN (OLD.grp, NEW.grp);
            RETURN NULL;
          END; $$ LANGUAGE plpgsql;
          CREATE TRIGGER t_grp AFTER UPDATE ON src FOR EACH ROW EXECUTE FUNCTION f_grp();

          CREATE FUNCTION f_nested() RETURNS trigger AS $$
          BEGIN
            INSERT INTO nested_log VALUES (NEW.id, NEW.n);
            RETURN NULL;
          END; $$ LANGUAGE plpgsql;
          CREATE TRIGGER t_nested AFTER UPDATE ON stats FOR EACH ROW EXECUTE FUNCTION f_nested();
        `);

        const nRows = 40;
        const nGroups = 8;
        for (let g = 1; g <= nGroups; g++) {
          const s = `INSERT INTO grp_stats VALUES (${String(g)}, 0)`;
          await db.execute(s);
          await pg.exec(s);
        }
        for (let i = 1; i <= nRows; i++) {
          const grp = rand() < 0.15 ? "NULL" : String(nextInt(1, nGroups));
          const v = nextInt(-20, 50);
          const note = `'r${String(i)}_${String(nextInt(0, 9))}'`;
          const s1 = `INSERT INTO stats VALUES (${String(i)}, 0, 0)`;
          const s2 = `INSERT INTO src VALUES (${String(i)}, ${grp}, ${String(v)}, ${note})`;
          await db.execute(s1);
          await pg.exec(s1);
          await db.execute(s2);
          await pg.exec(s2);
        }

        // 1. Plain UPDATE (hits native-command + nested trigger + direct terminal leaf).
        const delta = nextInt(1, 7);
        const mod = nextInt(2, 4);
        const u1 =
          `UPDATE src SET v = v + ${String(delta)}, ` +
          `grp = CASE WHEN id % ${String(mod)} = 0 THEN grp WHEN grp IS NULL THEN 1 ELSE ((grp % ${String(nGroups)}) + 1) END ` +
          `WHERE id <= ${String(nRows - 5)}`;
        await db.execute(u1);
        await pg.exec(u1);

        // 2. UPDATE ... RETURNING (hits row-trigger-hooks + DirectTriggerBody on a non-nested table).
        const retSchema = [
          "CREATE TABLE r_src (id INT PRIMARY KEY, grp INT, v INT NOT NULL)",
          "CREATE TABLE r_stats (id INT PRIMARY KEY, n INT NOT NULL)",
        ];
        for (const s of retSchema) {
          await db.execute(s);
          await pg.exec(s);
        }
        await db.execute(
          "CREATE TRIGGER r_bef BEFORE UPDATE ON r_src FOR EACH ROW BEGIN UPDATE r_stats SET n = n + 1 WHERE id = NEW.id; END",
        );
        await db.execute(
          "CREATE TRIGGER r_aft AFTER UPDATE ON r_src FOR EACH ROW BEGIN UPDATE r_stats SET n = n + 2 WHERE id = NEW.id; END",
        );
        await pg.exec(`
          CREATE FUNCTION f_r_bef() RETURNS trigger AS $$
          BEGIN UPDATE r_stats SET n = n + 1 WHERE id = NEW.id; RETURN NEW; END; $$ LANGUAGE plpgsql;
          CREATE TRIGGER r_bef BEFORE UPDATE ON r_src FOR EACH ROW EXECUTE FUNCTION f_r_bef();
          CREATE FUNCTION f_r_aft() RETURNS trigger AS $$
          BEGIN UPDATE r_stats SET n = n + 2 WHERE id = NEW.id; RETURN NULL; END; $$ LANGUAGE plpgsql;
          CREATE TRIGGER r_aft AFTER UPDATE ON r_src FOR EACH ROW EXECUTE FUNCTION f_r_aft();
        `);
        for (let i = 1; i <= nRows; i++) {
          const grp = rand() < 0.15 ? "NULL" : String(nextInt(1, nGroups));
          const v = nextInt(-10, 40);
          for (const s of [
            `INSERT INTO r_stats VALUES (${String(i)}, 0)`,
            `INSERT INTO r_src VALUES (${String(i)}, ${grp}, ${String(v)})`,
          ]) {
            await db.execute(s);
            await pg.exec(s);
          }
        }
        const u2 = `UPDATE r_src SET v = v * 2 + 1 WHERE id % 3 = 0 RETURNING id, v, grp`;
        const minnowRet = (await db.execute(u2))
          .tuples()
          .sort((a, b) => Number(a[0]) - Number(b[0]));
        const pgRet = (await pgRows(u2)).sort((a, b) => Number(a[0]) - Number(b[0]));
        expect(minnowRet).toEqual(pgRet);

        // 3. Multi-key IN trigger alone on a separate table so TriggerBatches runs it.
        const multiSchema = [
          "CREATE TABLE m_src (id INT PRIMARY KEY, grp INT, v INT NOT NULL)",
          "CREATE TABLE m_stats (id INT PRIMARY KEY, touches INT NOT NULL)",
        ];
        for (const s of multiSchema) {
          await db.execute(s);
          await pg.exec(s);
        }
        await db.execute(
          "CREATE TRIGGER m_tr AFTER UPDATE ON m_src FOR EACH ROW BEGIN " +
            "UPDATE m_stats SET touches = touches + 1 WHERE id IN (OLD.grp, NEW.grp); END",
        );
        await pg.exec(`
          CREATE FUNCTION f_m_tr() RETURNS trigger AS $$
          BEGIN
            UPDATE m_stats SET touches = touches + 1 WHERE id IN (OLD.grp, NEW.grp);
            RETURN NULL;
          END; $$ LANGUAGE plpgsql;
          CREATE TRIGGER m_tr AFTER UPDATE ON m_src FOR EACH ROW EXECUTE FUNCTION f_m_tr();
        `);
        for (let g = 1; g <= nGroups; g++) {
          const s = `INSERT INTO m_stats VALUES (${String(g)}, 0)`;
          await db.execute(s);
          await pg.exec(s);
        }
        for (let i = 1; i <= nRows; i++) {
          const grp = rand() < 0.2 ? "NULL" : String(nextInt(1, nGroups));
          const s = `INSERT INTO m_src VALUES (${String(i)}, ${grp}, ${String(nextInt(0, 10))})`;
          await db.execute(s);
          await pg.exec(s);
        }
        Object.assign(triggerBatchWork, {
          statements: 0,
          batches: 0,
          events: 0,
          writes: 0,
          fallbacks: 0,
        });
        const u3 =
          `UPDATE m_src SET grp = CASE WHEN id % 3 = 0 THEN grp WHEN grp IS NULL THEN 1 ELSE ((grp % ${String(nGroups)}) + 1) END, ` +
          `v = v + 1`;
        await db.execute(u3);
        await pg.exec(u3);
        expect(triggerBatchWork.statements).toBe(1);
        expect(triggerBatchWork.fallbacks).toBe(0);

        for (const check of [
          "SELECT id, grp, v, note FROM src ORDER BY id",
          "SELECT id, n, total FROM stats ORDER BY id",
          "SELECT id, touches FROM grp_stats ORDER BY id",
          "SELECT src_id, tag, val FROM audit ORDER BY src_id, val",
          "SELECT stats_id, n FROM nested_log ORDER BY stats_id, n",
          "SELECT id, grp, v FROM r_src ORDER BY id",
          "SELECT id, n FROM r_stats ORDER BY id",
          "SELECT id, touches FROM m_stats ORDER BY id",
        ]) {
          expect((await db.query(check)).tuples(), check).toEqual(await pgRows(check));
        }
      } finally {
        await db.close();
      }
    },
    60_000,
  );

  it("counts direct trigger executions with zero fallbacks and batches multi-key IN triggers in one write", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 64 << 20,
    });
    try {
      const ROWS = 120;
      await db.execute("CREATE TABLE src (id INT PRIMARY KEY, grp INT, v INT NOT NULL)");
      await db.execute("CREATE TABLE stats (id INT PRIMARY KEY, n INT NOT NULL)");
      await db.execute("CREATE TABLE grp_stats (id INT PRIMARY KEY, n INT NOT NULL)");
      await db.execute(`INSERT INTO stats SELECT g, 0 FROM generate_series(1, ${String(ROWS)}) g`);
      await db.execute("INSERT INTO grp_stats SELECT g, 0 FROM generate_series(1, 10) g");
      await db.execute(
        `INSERT INTO src SELECT g, (g % 10) + 1, g FROM generate_series(1, ${String(ROWS)}) g`,
      );
      await db.execute(
        "CREATE TRIGGER t_bef BEFORE UPDATE ON src FOR EACH ROW BEGIN UPDATE stats SET n = n + 1 WHERE id = NEW.id; END",
      );
      await db.execute(
        "CREATE TRIGGER t_aft AFTER UPDATE ON src FOR EACH ROW BEGIN UPDATE stats SET n = n + 1 WHERE id = NEW.id; END",
      );

      // Native row-by-row path (BEFORE + AFTER same target cannot batch): every body runs direct.
      directTriggerBodyWork.directRuns = 0;
      directTriggerBodyWork.fallbacks = 0;
      await db.execute("UPDATE src SET v = v + 1");
      expect(directTriggerBodyWork.directRuns).toBe(ROWS * 2);
      expect(directTriggerBodyWork.fallbacks).toBe(0);
      expect((await db.query("SELECT sum(n)::int FROM stats")).tuples()).toEqual([[ROWS * 2]]);

      // Row-hooks path (RETURNING + BEFORE/AFTER): every body runs direct without per-row replanning.
      directTriggerBodyWork.directRuns = 0;
      directTriggerBodyWork.fallbacks = 0;
      const ret = await db.execute("UPDATE src SET v = v + 1 RETURNING id");
      expect(ret.tuples()).toHaveLength(ROWS);
      expect(directTriggerBodyWork.directRuns).toBe(ROWS * 2);
      expect(directTriggerBodyWork.fallbacks).toBe(0);
      expect((await db.query("SELECT sum(n)::int FROM stats")).tuples()).toEqual([[ROWS * 4]]);

      // Multi-key IN trigger on a fresh table batches into 1 statement / 1 write.
      await db.execute("CREATE TABLE k_src (id INT PRIMARY KEY, grp INT, v INT NOT NULL)");
      await db.execute(
        `INSERT INTO k_src SELECT g, (g % 10) + 1, g FROM generate_series(1, ${String(ROWS)}) g`,
      );
      await db.execute(
        "CREATE TRIGGER k_in AFTER UPDATE ON k_src FOR EACH ROW BEGIN " +
          "UPDATE grp_stats SET n = n + 1 WHERE id IN (OLD.grp, NEW.grp); END",
      );
      Object.assign(triggerBatchWork, {
        statements: 0,
        batches: 0,
        events: 0,
        writes: 0,
        fallbacks: 0,
      });
      await db.execute(
        "UPDATE k_src SET grp = CASE WHEN id % 2 = 0 THEN grp ELSE (grp % 10) + 1 END, v = v + 1",
      );
      expect(triggerBatchWork.statements).toBe(1);
      expect(triggerBatchWork.writes).toBe(1);
      expect(triggerBatchWork.fallbacks).toBe(0);
      // Half kept same group (1 touch), half moved to another group (2 touches).
      expect((await db.query("SELECT sum(n)::int FROM grp_stats")).tuples()).toEqual([
        [ROWS / 2 + ROWS],
      ]);
    } finally {
      await db.close();
    }
  });
});
