/**
 * Statements whose values are made as they run (identity, nextval, random(), gen_random_uuid()) on
 * tables with triggers: the cases trigger-defaults-pglite.test.ts does not generate.
 *
 * Law: apps/site/content/docs/sql/triggers.mdx. A value is made once for its row: the stored row,
 * NEW, RETURNING and a foreign key see the same one, however the statement ran (`rowByRow`: no
 * batches). PostgreSQL's SQLSTATEs, but for the refusals that page lists (0A000).
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { triggerBatchTuning, triggerBatchWork } from "../owner/trigger-batches.js";
import { Sequences } from "../write/sequences.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 60_000 });

const MiB = 1 << 20;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/u;

for (const batches of [true, false])
  describe(batches ? "in batches" : "row by row", () => {
    let owner: Awaited<ReturnType<typeof publicOwner>>;
    let db: MinnowDatabaseClient;
    beforeEach(async () => {
      triggerBatchTuning.enabled = batches;
      Object.assign(triggerBatchWork, { statements: 0, fallbacks: 0 });
      owner = await publicOwner({ capBytes: 64 * MiB });
      db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    });
    afterEach(async () => {
      vi.restoreAllMocks();
      triggerBatchTuning.enabled = true;
      await db.close();
      await owner.close();
      expect(owner.core.harness.governor.usedBytes).toBe(0);
    });
    const run = async (...statements: readonly string[]): Promise<void> => {
      for (const sql of statements) await db.execute(sql);
    };
    const rows = async (sql: string): Promise<unknown[][]> => (await db.query(sql)).tuples();
    const refused = (sql: string, sqlState: string): Promise<void> =>
      expect(db.execute(sql), sql).rejects.toMatchObject({ sqlState });

    /** Every number has to wait for the store. */
    const waitForSequences = (): void => {
      const nextFor = Reflect.get(Sequences.prototype, "nextFor");
      vi.spyOn(Sequences.prototype, "nextFor").mockImplementation(async function (
        this: Sequences,
        ...call
      ) {
        await Promise.resolve();
        return nextFor.apply(this, call);
      });
    };

    it("audits rows whose key is a gen_random_uuid() default", async () => {
      await run(
        "CREATE TABLE notes (id UUID PRIMARY KEY DEFAULT gen_random_uuid(), body TEXT)",
        "CREATE TABLE audit (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, note UUID REFERENCES notes (id), what TEXT)",
        "CREATE TRIGGER t AFTER INSERT ON notes FOR EACH ROW BEGIN INSERT INTO audit (note, what) VALUES (NEW.id, 'new'); END",
        "INSERT INTO notes (body) VALUES ('a'), ('b')",
      );
      const { tuples } = await db
        .execute("INSERT INTO notes (body) VALUES ('c'), ('d') RETURNING id, body")
        .then((result) => ({ tuples: result.tuples() }));
      const stored = await rows(
        "SELECT a.id, n.body, n.id::text, a.what FROM audit a JOIN notes n ON n.id = a.note ORDER BY a.id",
      );
      expect(stored.map(([id, body, , what]) => [id, body, what])).toEqual([
        [1, "a", "new"],
        [2, "b", "new"],
        [3, "c", "new"],
        [4, "d", "new"],
      ]);
      for (const [, , id] of stored) expect(id).toMatch(UUID);
      expect(new Set(stored.map(([, , id]) => id)).size).toBe(4);
      expect(tuples).toEqual(stored.slice(2).map(([, body, id]) => [id, body]));
    });

    it("numbers an autoIncrement column of the schema DSL for SQL, typed writes and NEW", async () => {
      await db.migrate(
        schema([
          table("item", { id: column.integer().unique().autoIncrement(), name: column.text() }),
          table("seen", {
            n: column.integer().unique().autoIncrement(),
            item: column.integer(),
            name: column.text(),
          }),
        ]),
      );
      await run(
        "CREATE TRIGGER t AFTER INSERT ON item FOR EACH ROW BEGIN INSERT INTO seen (item, name) VALUES (NEW.id, NEW.name); END",
        "INSERT INTO item (name) VALUES ('a'), ('b')",
        "INSERT INTO item (id, name) VALUES (10, 'c')",
        "INSERT INTO item (name) SELECT 'd'",
      );
      await db.insert("item", [{ name: "e" }, { name: "f" }]);
      await run("INSERT INTO item (id, name) VALUES (11, 'x') ON CONFLICT (id) DO NOTHING");
      const items = await rows("SELECT id, name FROM item ORDER BY id");
      expect(items).toEqual([
        [1, "a"],
        [2, "b"],
        [10, "c"],
        [11, "d"],
        [12, "e"],
        [13, "f"],
      ]);
      expect(await rows("SELECT n, item, name FROM seen ORDER BY n")).toEqual(
        items.map(([id, name], k) => [k + 1, id, name]),
      );
    });

    it("gives children of ON DELETE SET DEFAULT a new number each, and logs that number", async () => {
      await run(
        "CREATE SEQUENCE s START 1",
        "CREATE SEQUENCE zero START 0 MINVALUE 0 INCREMENT 10",
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, p INT DEFAULT (nextval('s') + nextval('zero') % 10) REFERENCES p (id) ON DELETE SET DEFAULT)",
        "CREATE TABLE log (id INT, old_p INT, new_p INT)",
        "INSERT INTO p SELECT g FROM generate_series(1, 20) x(g)",
        "INSERT INTO c VALUES (1, 11), (2, 11), (3, 12), (4, 12)",
        "CREATE TRIGGER t AFTER UPDATE ON c FOR EACH ROW BEGIN INSERT INTO log VALUES (NEW.id, OLD.p, NEW.p); END",
      );
      waitForSequences();
      await run("DELETE FROM p WHERE id IN (11, 12)");
      const stored = await rows("SELECT id, p FROM c ORDER BY id");
      expect(stored).toEqual([1, 2, 3, 4].map((id) => [id, id]));
      expect(await rows("SELECT id, new_p FROM log ORDER BY id")).toEqual(stored);
    });

    it("passes numbers from trigger to trigger", async () => {
      await run(
        "CREATE TABLE a (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, x INT)",
        "CREATE TABLE b (id INT GENERATED ALWAYS AS IDENTITY (START WITH 100) PRIMARY KEY, a INT, x INT)",
        "CREATE TABLE d (id INT GENERATED ALWAYS AS IDENTITY (START WITH 1000) PRIMARY KEY, b INT, x INT)",
        "CREATE TRIGGER ta AFTER INSERT ON a FOR EACH ROW BEGIN INSERT INTO b (a, x) VALUES (NEW.id, NEW.x); END",
        "CREATE TRIGGER tb AFTER INSERT ON b FOR EACH ROW BEGIN INSERT INTO d (b, x) VALUES (NEW.id, NEW.x); END",
        "INSERT INTO a (x) VALUES (7), (8), (9)",
      );
      expect(
        await rows(
          "SELECT a.id, b.id, d.id, a.x, b.x, d.x FROM a JOIN b ON b.a = a.id JOIN d ON d.b = b.id ORDER BY 1",
        ),
      ).toEqual([
        [1, 100, 1000, 7, 7, 7],
        [2, 101, 1001, 8, 8, 8],
        [3, 102, 1002, 9, 9, 9],
      ]);
      // RETURNING and ON CONFLICT write one row at a time, without triggers of triggers.
      await refused("INSERT INTO a (x) VALUES (1) RETURNING id", "0A000");
      await refused("INSERT INTO a (x) VALUES (1) ON CONFLICT DO NOTHING", "0A000");
      expect(await rows("SELECT count(*)::int FROM a")).toEqual([[3]]);
    });

    it("checks rules that build values beside triggers of triggers, and stores nothing they refuse", async () => {
      await run(
        "CREATE TABLE a (id INT PRIMARY KEY, x TEXT)",
        "CREATE TABLE b (id INT PRIMARY KEY, x TEXT CHECK (x NOT LIKE 'z%'))",
        "CREATE TABLE d (id INT PRIMARY KEY)",
        "CREATE TRIGGER ta AFTER INSERT ON a FOR EACH ROW BEGIN INSERT INTO b VALUES (NEW.id, NEW.x); END",
        "INSERT INTO a VALUES (1, 'q')",
        "CREATE TRIGGER tb AFTER INSERT ON b FOR EACH ROW BEGIN INSERT INTO d VALUES (NEW.id); END",
      );
      await refused("INSERT INTO a VALUES (2, 'q'), (3, 'z')", "23514");
      expect(await rows("SELECT id FROM a")).toEqual([[1]]);
      expect(await rows("SELECT id FROM b")).toEqual([[1]]);
      expect(await rows("SELECT id FROM d")).toEqual([]);
      await run("INSERT INTO a VALUES (2, 'q')");
      expect(await rows("SELECT id FROM b ORDER BY id")).toEqual([[1], [2]]);
      expect(await rows("SELECT id FROM d")).toEqual([[2]]);
    });

    it("needs a value for every column in an INSERT without a column list", async () => {
      await run(
        "CREATE TABLE a (id INT PRIMARY KEY)",
        "CREATE TABLE b (id INT PRIMARY KEY, x INT)",
      );
      for (const [values, state] of [
        ["b VALUES (NEW.id)", "42601"],
        ["b VALUES (NEW.id, 1, 2)", "42601"],
        ["b VALUES (NEW.id, 1)", null],
      ] as const) {
        const sql = `CREATE TRIGGER t AFTER INSERT ON a BEGIN INSERT INTO ${values}; END`;
        if (state === null) await run(sql);
        else await refused(sql, state);
      }
    });

    it("refuses a child of a row a BEFORE trigger's row is not there for", async () => {
      await run(
        "CREATE TABLE p (id INT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, v INT)",
        "CREATE TABLE c (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, p INT REFERENCES p (id))",
        "CREATE TRIGGER t BEFORE INSERT ON p FOR EACH ROW BEGIN INSERT INTO c (p) VALUES (NEW.id); END",
      );
      for (const more of ["", "RETURNING id", "ON CONFLICT DO NOTHING"])
        await refused(`INSERT INTO p (v) VALUES (1) ${more}`, "23503");
      expect(await rows("SELECT * FROM p")).toEqual([]);
      expect(await rows("SELECT * FROM c")).toEqual([]);
    });

    it("draws from a sequence a BEFORE trigger also uses for one row, and refuses more", async () => {
      await run(
        "CREATE SEQUENCE s",
        "CREATE TABLE a (id INT PRIMARY KEY DEFAULT nextval('s'), x INT)",
        "CREATE TABLE b (id INT DEFAULT nextval('s'), a INT)",
        "CREATE TRIGGER t BEFORE INSERT ON a FOR EACH ROW BEGIN INSERT INTO b (a) VALUES (NEW.id); END",
        "INSERT INTO a (x) VALUES (1)",
      );
      const last = await db.execute("INSERT INTO a (x) VALUES (2) RETURNING id");
      expect(last.tuples()).toEqual([[3]]);
      await refused("INSERT INTO a (x) VALUES (3), (4)", "0A000");
      await refused("INSERT INTO a (x) VALUES (3), (4) RETURNING id", "0A000");
      expect(await rows("SELECT id, a FROM b ORDER BY id")).toEqual([
        [2, 1],
        [4, 3],
      ]);
      // Rows that bring their own key use the sequence in the trigger alone.
      await run("INSERT INTO a VALUES (100, 1), (101, 2)");
      expect(await rows("SELECT count(*)::int, count(DISTINCT id)::int FROM b")).toEqual([[4, 4]]);
    });

    it("reports why a statement with RETURNING failed, not that it cannot run", async () => {
      await run(
        "CREATE TABLE a (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, x INT CHECK (x < 5))",
        "CREATE TABLE u (x INT PRIMARY KEY, a INT)",
        "CREATE TABLE d (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, x INT)",
        "CREATE TRIGGER ta AFTER INSERT ON a FOR EACH ROW BEGIN INSERT INTO u VALUES (NEW.x, NEW.id); END",
        "INSERT INTO a (x) VALUES (1), (2)",
      );
      await refused("INSERT INTO a (x) VALUES (3), (2) RETURNING id", "23505");
      await refused("INSERT INTO a (x) VALUES (3), (9) RETURNING id", "23514");
      expect(await rows("SELECT x FROM u ORDER BY x")).toEqual([[1], [2]]);
    });

    it("skips no number when one value draws from two sequences and must wait for them", async () => {
      await run(
        "CREATE SEQUENCE s",
        "CREATE SEQUENCE u",
        "CREATE TABLE a (x INT PRIMARY KEY, n INT DEFAULT (nextval('s') * 1000 + nextval('u')))",
        "CREATE TABLE log (a INT, n INT, m INT)",
        "CREATE SEQUENCE w",
        "CREATE SEQUENCE z",
        "CREATE TRIGGER t AFTER INSERT ON a FOR EACH ROW BEGIN INSERT INTO log VALUES (NEW.x, NEW.n, nextval('w') * 1000 + nextval('z')); END",
      );
      waitForSequences();
      await run("INSERT INTO a (x) VALUES (1), (2), (3)");
      const numbers = [1, 2, 3].map((x) => [x, x * 1001]);
      expect(await rows("SELECT x, n FROM a ORDER BY x")).toEqual(numbers);
      const log = await rows("SELECT a, n, m FROM log ORDER BY a");
      if (batches) expect(log).toEqual(numbers.map(([x, n]) => [x, n, n]));
      // A body that runs alone is a VALUES like any other, which leaves a gap here.
      expect(log.map(([a, n, m]) => [a, n, Number(m) % 1000])).toEqual(
        numbers.map(([x, n]) => [x, n, x]),
      );
      expect(new Set(log.map(([, , m]) => Math.floor(Number(m) / 1000))).size).toBe(3);
    });

    it("hands out no number twice when a sequence's block runs out inside a statement", async () => {
      await run(
        "CREATE TABLE a (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, x INT)",
        "CREATE TABLE log (n INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, a INT UNIQUE)",
        "CREATE TRIGGER t AFTER INSERT ON a FOR EACH ROW BEGIN INSERT INTO log (a) VALUES (NEW.id); END",
        `INSERT INTO a (x) SELECT g FROM generate_series(1, ${batches ? "3000" : "300"}) s(g)`,
      );
      const count = batches ? 3000 : 300;
      expect(
        await rows(
          "SELECT count(*)::int, count(DISTINCT log.n)::int, sum(CASE WHEN log.n = a.id AND a.x = a.id THEN 1 ELSE 0 END)::int FROM a JOIN log ON log.a = a.id",
        ),
      ).toEqual([[count, count, count]]);
      if (batches) expect(triggerBatchWork).toMatchObject({ statements: 1, fallbacks: 0 });
    });
  });

it("a statement that writes row by row for RETURNING fits its memory or leaves nothing", async () => {
  const outcomes = new Set<string>();
  triggerBatchTuning.enabled = false;
  try {
    for (const capBytes of [22, 23, 24, 26, 28, 32, 48].map((n) => n * MiB)) {
      const owner = await publicOwner({ capBytes });
      const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
      try {
        for (const sql of [
          "CREATE TABLE a (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, x TEXT)",
          "CREATE TABLE log (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, a INT, x TEXT)",
          "CREATE TRIGGER t AFTER INSERT ON a FOR EACH ROW BEGIN INSERT INTO log (a, x) VALUES (NEW.id, NEW.x); END",
        ])
          await db.execute(sql);
        const outcome = await db
          .execute(
            "INSERT INTO a (x) SELECT repeat('x', 1000) || g FROM generate_series(1, 1200) s(g) RETURNING id",
          )
          .then(
            (result) => result.tuples().length,
            (error: unknown) => (error as { sqlState?: string }).sqlState,
          );
        outcomes.add(String(outcome));
        const stored = await db.query(
          "SELECT (SELECT count(*)::int FROM a), (SELECT count(DISTINCT a)::int FROM log)",
        );
        const count = outcome === 1200 ? 1200 : 0;
        expect(stored.tuples(), String(capBytes)).toEqual([[count, count]]);
      } finally {
        await db.close();
        await owner.close();
        expect(owner.core.harness.governor.usedBytes).toBe(0);
      }
    }
  } finally {
    triggerBatchTuning.enabled = true;
  }
  expect([...outcomes].sort()).toEqual(["1200", "53200"]);
});
