/**
 * Statements whose row triggers fire on the ordinary writer (owner/row-trigger-hooks.ts), at the
 * edges of what it can run, against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL's rows, row counts and SQLSTATEs. It refuses to write a row that the row's own
 * BEFORE trigger changed (27000): Minnow has no such SQLSTATE, but refuses too, and a refused
 * statement leaves nothing behind.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import { FreeMemory, triggerBatchTuning } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { taskClock } from "../task.js";

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(() => pg.close());
beforeEach(() => {
  triggerBatchTuning.enabled = false;
});
afterEach(() => {
  triggerBatchTuning.enabled = true;
  rowHooksTuning.enabled = true;
  vi.restoreAllMocks();
});

interface Trigger {
  readonly name: string;
  readonly when: string;
  readonly body: string;
}

async function both(setup: readonly string[], { name, when, body }: Trigger) {
  await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const sql of setup) {
    await pg.exec(sql);
    await db.execute(sql);
  }
  const head = `CREATE TRIGGER "${name}" ${when} FOR EACH ROW`;
  await pg.exec(
    `CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; RETURN NEW; END $$; ${head} EXECUTE FUNCTION f()`,
  );
  await db.execute(`${head} BEGIN ${body}; END`);
  return {
    db,
    /** The statement's answers: a row count or a SQLSTATE. */
    run: async (sql: string) => ({
      native: await db.execute(sql).then(
        ({ affectedRows }) => affectedRows,
        (error: unknown) => (error as { sqlState?: string }).sqlState ?? "refused",
      ),
      postgres: await pg.query(sql).then(
        ({ affectedRows }) => affectedRows,
        (error: unknown) => (error as { code: string }).code,
      ),
    }),
    same: async (...tables: readonly string[]) => {
      for (const table of tables) {
        const sql = `SELECT * FROM ${table} ORDER BY id`;
        const { rows } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
        expect((await db.query(sql)).tuples(), table).toEqual(rows);
      }
    },
  };
}

for (const native of [false, true])
  for (const action of ["CASCADE", "SET NULL"])
    for (const event of ["UPDATE", "DELETE"])
      for (const returning of native ? [""] : ["", " RETURNING id"])
        it(`refuses ${event}${returning} of a row its BEFORE trigger changed by ON DELETE ${action} (native: ${String(native)})`, async () => {
          rowHooksTuning.enabled = !native;
          const { db, run, same } = await both(
            [
              "CREATE TABLE top (id INT PRIMARY KEY)",
              `CREATE TABLE src (id INT PRIMARY KEY, v INT, p INT REFERENCES top (id) ON DELETE ${action})`,
              "INSERT INTO top VALUES (1), (2), (3)",
              "INSERT INTO src VALUES (1, 0, 1), (2, 0, 1), (3, 0, 2), (4, 0, 3)",
            ],
            { name: "t", when: `BEFORE ${event} ON src`, body: "DELETE FROM top WHERE id = OLD.p" },
          );
          const { native: answer, postgres } = await run(
            (event === "UPDATE"
              ? "UPDATE src SET v = v + 1 WHERE id < 4"
              : "DELETE FROM src WHERE id < 4") + returning,
          );
          expect(postgres).toBe("27000");
          expect(answer).toBeTypeOf("string");
          await same("src", "top");
          await db.close();
        });

it.each([
  // PostgreSQL's own triggers are named RI_ConstraintTrigger_…, and all fire by name.
  ["the row's foreign key is checked before a trigger of a later name", "t", "23503"],
  ["a trigger of an earlier name writes the parent first", "A", 1],
])("%s", async (_, name, expected) => {
  const { db, run, same } = await both(
    [
      "CREATE TABLE top (id INT PRIMARY KEY)",
      "CREATE TABLE src (id INT PRIMARY KEY, p INT REFERENCES top (id))",
    ],
    { name, when: "AFTER INSERT ON src", body: "INSERT INTO top VALUES (NEW.p)" },
  );
  for (const returning of ["", " RETURNING id"]) {
    const id = returning === "" ? 1 : 2;
    const answer = await run(`INSERT INTO src VALUES (${String(id)}, ${String(id)})${returning}`);
    expect(answer).toEqual({ native: expected, postgres: expected });
  }
  await same("src", "top");
  await db.close();
});

it("fires AFTER triggers when no memory is free for their rows but what is waited for", async () => {
  const { db, run, same } = await both(
    ["CREATE TABLE src (id INT PRIMARY KEY)", "CREATE TABLE log (id INT)"],
    { name: "t", when: "AFTER INSERT ON src", body: "INSERT INTO log VALUES (NEW.id)" },
  );
  // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
  const { allocate } = FreeMemory.prototype;
  let left = 100;
  vi.spyOn(FreeMemory.prototype, "allocate").mockImplementation(function (
    this: FreeMemory,
    bytes: number,
  ) {
    const held = this.grant === null ? 0 : this.grant.held - this.grant.allocated;
    return (left-- > 0 || held >= bytes) && allocate.call(this, bytes);
  });
  const answer = await run("INSERT INTO src SELECT g FROM generate_series(1, 200) g");
  expect(left).toBeLessThan(0);
  expect(answer).toEqual({ native: 200, postgres: 200 });
  await same("src", "log");
  await db.close();
});

it("gives other work its turn between two rows and between two bodies", async () => {
  const { db, same } = await both(
    ["CREATE TABLE src (id INT PRIMARY KEY)", "CREATE TABLE log (id INT)"],
    { name: "t", when: "AFTER INSERT ON src", body: "INSERT INTO log VALUES (NEW.id)" },
  );
  const insert = (from: number, to: number): string =>
    `INSERT INTO src SELECT g FROM generate_series(${String(from)}, ${String(to)}) g`;
  /** The turns of a statement every slice of which is used up at once. */
  const turns = async (sql: string): Promise<number> => {
    await pg.exec(sql);
    const due = vi.spyOn(taskClock, "due").mockReturnValue(true);
    const before = taskClock.resumed;
    await db.execute(sql);
    due.mockRestore();
    return taskClock.resumed - before;
  };
  const few = await turns(insert(1, 20));
  const many = await turns(insert(21, 140));
  expect(many - few).toBeGreaterThanOrEqual(2 * 100);
  await same("src", "log");
  await db.close();
});
