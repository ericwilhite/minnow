/**
 * Statements with a subquery that fire row triggers or move keys other tables reference, against
 * PostgreSQL (PGlite, bodies translated to plpgsql).
 *
 * Law: PostgreSQL's rows, row counts and SQLSTATEs. A subquery that does not depend on the row is
 * read once, as the statement found the tables: nothing its triggers or actions write shows in it.
 * sql/triggers.mdx, "Limits": beside nested triggers it is refused with 0A000, and changes nothing.
 * A statement refused memory ends with 53200, never with 0A000.
 *
 * Bodies that run between the rows of a statement (owner/row-trigger-hooks.ts) see the time the
 * statement began, as PostgreSQL's CURRENT_TIMESTAMP does, and keep the rules of what they write.
 *
 * Generated subqueries are trigger-batches-pglite.test.ts's; here are key moves, RETURNING, INSERT,
 * the errors of a statement that only batches can run, and refused memory.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { MemoryAdmissionError } from "../memory-values.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import {
  ROW_BY_ROW_ROWS,
  TriggerBatches,
  triggerBatchTuning,
  triggerBatchWork,
} from "../owner/trigger-batches.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

let pg: PGlite;
let owner: Awaited<ReturnType<typeof publicOwner>>;
let db: MinnowDatabaseClient;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(() => pg.close());

const SETUP = [
  "CREATE TABLE lim (n INT)",
  "INSERT INTO lim VALUES (1000), (7)",
  "CREATE TABLE p (id INT PRIMARY KEY, v INT CHECK (v < 5000), w INT)",
  "CREATE TABLE c (id INT PRIMARY KEY, p INT CHECK (p < 3000) REFERENCES p (id) ON DELETE CASCADE ON UPDATE CASCADE)",
  "CREATE INDEX c_p ON c (p)",
  // With an action beside CASCADE, only batches move keys.
  "CREATE TABLE d (id INT PRIMARY KEY, p INT REFERENCES p (id) ON DELETE CASCADE ON UPDATE SET NULL)",
  "CREATE TABLE log (id INT, v INT)",
  "INSERT INTO p SELECT g, g, g % 7 FROM generate_series(1, 300) s(g)",
  "INSERT INTO c SELECT g, 1 + g % 300 FROM generate_series(1, 600) s(g)",
  "INSERT INTO d SELECT g, g * 3 FROM generate_series(1, 100) s(g)",
];
beforeEach(async () => {
  owner = await publicOwner({ capBytes: 64 << 20 });
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  await pg.exec("DROP TABLE IF EXISTS c, d, p, log, lim, ruled CASCADE");
  for (const sql of SETUP) {
    await db.execute(sql);
    await pg.exec(sql);
  }
  Object.assign(triggerBatchWork, { statements: 0, fallbacks: 0 });
});
afterEach(async () => {
  vi.restoreAllMocks();
  triggerBatchTuning.enabled = true;
  await db.close();
  await owner.close();
  expect(owner.core.harness.governor.usedBytes).toBe(0);
});

async function trigger(event: string, body: string, table = "p"): Promise<void> {
  const head = `CREATE TRIGGER t_${table}_${event} AFTER ${event} ON ${table} FOR EACH ROW`;
  await db.execute(`${head} BEGIN ${body}; END`);
  await pg.exec(
    `CREATE OR REPLACE FUNCTION f_${table}_${event}() RETURNS trigger LANGUAGE plpgsql AS $$ ` +
      `BEGIN ${body}; RETURN NULL; END $$; ${head} EXECUTE FUNCTION f_${table}_${event}()`,
  );
}

type Answer = { readonly rows: unknown[][] } | { readonly state: string };
const native = (sql: string): Promise<Answer> =>
  db.execute(sql).then(
    (result) => ({ rows: result.tuples() }),
    (error: unknown) => ({ state: (error as { sqlState?: string }).sqlState ?? String(error) }),
  );
const expected = (sql: string): Promise<Answer> =>
  pg.query<unknown[]>(sql, [], { rowMode: "array" }).then(
    ({ rows }) => ({ rows }),
    (error: unknown) => ({ state: (error as { code?: string }).code ?? String(error) }),
  );
const TABLES = [
  "SELECT id, v, w FROM p ORDER BY id",
  "SELECT id, p FROM c ORDER BY id",
  "SELECT id, p FROM d ORDER BY id",
  "SELECT id, v FROM log ORDER BY id, v",
];
async function compareTables(why: string): Promise<void> {
  for (const sql of TABLES)
    expect(await native(sql), `${why}: ${sql}`).toEqual(await expected(sql));
  expect(await db.checkIntegrity(), why).toMatchObject({ ok: true });
}

const LOG = "INSERT INTO log VALUES (NEW.id, NEW.v)";
const OLD_LOG = "INSERT INTO log VALUES (OLD.id, OLD.v)";
/** Moves that fail on the rows of SETUP. */
const FAILING = [
  ["UPDATE p SET id = id + 3 * (SELECT max(n) FROM lim)", "23514"],
  ["UPDATE p SET id = id + 1000, v = v + 5 * (SELECT max(n) FROM lim)", "23514"],
  ["UPDATE p SET id = id * 0 + (SELECT max(n) FROM lim)", "23505"],
  ["UPDATE p SET id = id + 2000 + 0 / ((SELECT min(n) FROM lim) - id)", "22012"],
  ["UPDATE p SET id = id + (SELECT n FROM lim)", "21000"],
] as const;
const MOVE = "UPDATE p SET id = id + (SELECT max(n) FROM lim)";
const MOVES = [
  "UPDATE p SET v = v + 1 WHERE id = (SELECT min(n) FROM lim)",
  "UPDATE p SET id = id + (SELECT max(id) FROM p), v = (SELECT count(*)::int FROM c) WHERE id > (SELECT min(n) FROM lim)",
  "DELETE FROM p WHERE id > (SELECT max(n) - 500 FROM lim)",
  MOVE,
  "DELETE FROM p WHERE id > (SELECT max(n) + 7 FROM lim)",
];

for (const [triggers, action] of [
  [false, "CASCADE"],
  [false, "SET NULL"],
  [true, "SET NULL"],
] as const)
  it(`moves and removes keys as PostgreSQL does, ${triggers ? "with" : "without"} triggers, ${action === "CASCADE" ? "ON UPDATE CASCADE alone" : "SET NULL beside CASCADE"}`, async () => {
    if (action === "CASCADE")
      for (const sql of [
        "DROP TABLE d",
        "CREATE TABLE d (id INT PRIMARY KEY, p INT REFERENCES p (id) ON DELETE CASCADE ON UPDATE CASCADE)",
        "INSERT INTO d SELECT g, g * 3 FROM generate_series(1, 100) s(g)",
      ]) {
        await db.execute(sql);
        await pg.exec(sql);
      }
    if (triggers) {
      await trigger("UPDATE", LOG);
      await trigger("DELETE", OLD_LOG);
    }
    for (const [sql, state] of FAILING) {
      expect([await native(sql), await expected(sql)], sql).toEqual([{ state }, { state }]);
      await compareTables(sql);
    }
    for (const sql of MOVES) {
      const before = (await expected(TABLES[0] ?? "")) as { rows: unknown[][] };
      await pg.exec("BEGIN");
      expect(
        await db.transaction(async (tx) => ({ rows: (await tx.execute(sql)).tuples() })),
        sql,
      ).toEqual(await expected(sql));
      await pg.exec("COMMIT");
      await compareTables(sql);
      expect(await expected(TABLES[0] ?? ""), `changes nothing: ${sql}`).not.toEqual(before);
    }
    // Without triggers, only statements that move a key need batches, and not where every key follows.
    const batched = MOVES.filter((sql) => triggers || sql.startsWith("UPDATE p SET id"));
    if (action === "CASCADE") expect(triggerBatchWork.statements).toBe(0);
    else
      expect(triggerBatchWork.statements).toBeGreaterThanOrEqual(FAILING.length + batched.length);
  });

for (const [how, batches, checks] of [
  ["in batches", true, true],
  ["row by row", false, true],
  // Without a CHECK in the database, no other law sends the rows through the writer that fires.
  ["row by row in a database without rules", false, false],
] as const)
  it(`fires triggers beside subqueries as PostgreSQL does, ${how}`, async () => {
    if (!checks)
      for (const sql of [
        "DROP TABLE c",
        "DROP TABLE d",
        "DROP TABLE p",
        ...SETUP.filter((sql) => / [pcd] /.test(sql)),
      ]) {
        const plain = sql.replace(/ CHECK \([^)]*\)/, "");
        await db.execute(plain);
        await pg.exec(plain);
      }
    await trigger("DELETE", OLD_LOG);
    await trigger("INSERT", LOG);
    await trigger("UPDATE", LOG);
    triggerBatchTuning.enabled = batches;
    for (const sql of [
      "INSERT INTO p SELECT id + (SELECT max(n) FROM lim), (SELECT count(*)::int FROM log), 0 FROM p",
      "UPDATE p SET v = (SELECT count(*)::int FROM log) WHERE w = 0",
      "UPDATE p SET v = v + (SELECT min(n) FROM lim) WHERE w = 1 RETURNING id, v, (SELECT count(*)::int FROM log)",
      "UPDATE p SET w = l.n FROM (SELECT max(n) AS n FROM lim) l WHERE p.id < (SELECT min(n) FROM lim)",
      "INSERT INTO p VALUES ((SELECT max(id) + 1 FROM p), (SELECT max(n) FROM lim), 1) RETURNING id, v",
      "INSERT INTO p VALUES (9001, 5 * (SELECT max(n) FROM lim), 1)",
      "UPDATE p SET v = (SELECT n FROM lim)",
      "DELETE FROM p WHERE w = (SELECT min(n) - 5 FROM lim)",
    ]) {
      const [left, right] = [await native(sql), await expected(sql)];
      const sorted = (answer: Answer) =>
        "rows" in answer ? answer.rows.map((row) => row.join()).sort() : answer;
      expect(sorted(left), sql).toEqual(sorted(right));
      await compareTables(sql);
    }
    expect(triggerBatchWork.statements > 0).toBe(batches);
  });

for (const batches of [true, false])
  it(`runs bodies with the statement's time, also on a table with rules, ${batches ? "in batches" : "row by row"}`, async () => {
    for (const sql of [
      "CREATE TABLE ruled (id INT PRIMARY KEY, n INT CHECK (n < 400), twice INT GENERATED ALWAYS AS (n * 2) STORED, at TIMESTAMPTZ)",
      "INSERT INTO ruled (id, n) SELECT g, 0 FROM generate_series(0, 6) s(g)",
      "ALTER TABLE p ADD COLUMN at TIMESTAMPTZ",
    ]) {
      await db.execute(sql);
      await pg.exec(sql);
    }
    const count =
      "UPDATE ruled SET n = n + 1, at = CURRENT_TIMESTAMP WHERE id = NEW.w; " +
      "UPDATE ruled SET n = 1000 WHERE id = NEW.w AND NEW.at <> CURRENT_TIMESTAMP";
    await trigger("INSERT", count);
    await trigger("UPDATE", count);
    // Every look at the clock gives another time.
    let time = Date.now();
    vi.spyOn(Date, "now").mockImplementation(() => (time += 10));
    triggerBatchTuning.enabled = batches;
    for (const sql of [
      "UPDATE p SET at = CURRENT_TIMESTAMP WHERE id <= 40 RETURNING id",
      "UPDATE p SET at = CURRENT_TIMESTAMP, v = (SELECT min(n) FROM lim) WHERE id <= 40",
      "INSERT INTO p SELECT g, 1, g % 7, CURRENT_TIMESTAMP FROM generate_series(290, 320) s(g) ON CONFLICT (id) DO UPDATE SET at = excluded.at",
      "MERGE INTO p USING (SELECT g FROM generate_series(300, 330) s(g)) q ON p.id = q.g WHEN MATCHED THEN UPDATE SET at = CURRENT_TIMESTAMP WHEN NOT MATCHED THEN INSERT (id, v, w, at) VALUES (q.g, 1, q.g % 7, CURRENT_TIMESTAMP)",
      // Too many for the CHECK.
      "UPDATE p SET at = CURRENT_TIMESTAMP, w = 0 RETURNING id",
    ]) {
      const [left, right] = [await native(sql), await expected(sql)];
      expect("state" in left ? left : "done", sql).toEqual("state" in right ? right : "done");
      const state =
        "SELECT id, n, twice, (SELECT count(DISTINCT at)::int FROM ruled) FROM ruled ORDER BY id";
      expect(await native(state), sql).toEqual(await expected(state));
    }
  });

it("refuses a subquery beside nested triggers, and changes nothing", async () => {
  await trigger("UPDATE", LOG);
  await trigger("INSERT", "UPDATE p SET w = -1 WHERE id = -1", "log");
  await expect(db.execute("UPDATE p SET v = v + (SELECT min(n) FROM lim)")).rejects.toMatchObject({
    sqlState: "0A000",
    message: expect.stringContaining("a subquery") as string,
  });
  await compareTables("refused");
});

it("refuses with 53200 what memory stopped, whatever else could run it", async () => {
  vi.spyOn(TriggerBatches, "start").mockReturnValue(null);
  vi.spyOn(TriggerBatches, "startLater").mockRejectedValue(
    new MemoryAdmissionError("a batch", 1, 0, "waits for a query"),
  );
  const refusal = { sqlState: "53200", overCap: false };
  // Only batches move keys beside a subquery where an action is not CASCADE.
  await expect(db.execute(MOVE)).rejects.toMatchObject(refusal);
  await compareTables("a key move");
  // A few rows fire their triggers one by one, many end with the refusal.
  await trigger("UPDATE", LOG);
  const few = "UPDATE p SET v = v + (SELECT min(n) FROM lim) WHERE id <= 100";
  expect(await native(few)).toEqual(await expected(few));
  await compareTables("few rows");
  const more = `INSERT INTO p SELECT g, 0, 0 FROM generate_series(10000, ${String(10_000 + ROW_BY_ROW_ROWS)}) s(g)`;
  await db.execute(more);
  await pg.exec(more);
  await expect(db.execute("UPDATE p SET v = v + (SELECT min(n) FROM lim)")).rejects.toMatchObject(
    refusal,
  );
  await compareTables("many rows");
});
