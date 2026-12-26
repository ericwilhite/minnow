/**
 * A statement that runs with a row trigger in reach (the native command path) checks its foreign
 * keys as PostgreSQL does, also against tables it only reads.
 *
 * Law: PostgreSQL (ri_triggers.c): an INSERT or an UPDATE of a referencing row looks for its parent
 * (23503 when there is none); a DELETE of a referenced row, or an UPDATE that moves its key, with
 * NO ACTION or RESTRICT finds its child rows (`ri_restrict`) and fails 23503 (23001 for RESTRICT),
 * with CASCADE deletes or rekeys them, with SET NULL clears their reference, and each change a
 * cascade makes is checked against its own children the same way; the trigger that put the
 * statement on this path, however deep, changes none of that. PGlite answers as authority.
 * TRIGGER_DELETE_PARENT_CONSTRAINT_SCOPE (L-P, #69 r16): the native command's check scope held
 * only the tables it wrote, so a trigger body's DELETE of a referenced parent, a DELETE of a parent
 * that has a trigger, and an INSERT or UPDATE of a child that has one answered "Invalid native
 * command constraint scope" (a TypeError, no SQLSTATE) and did nothing. An UPDATE that moves a
 * parent key under an explicit ON UPDATE NO ACTION or RESTRICT did the same, with or without a
 * trigger (#97 review P1-1).
 * Oracle: the SQLSTATE (or none) and every row of p, c and log, against PGlite.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, NATIVE_TRIGGER_RI_SCOPE_REACH } from "../../testing/reach.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import { publicOwner } from "./public-owner.test.fixture.js";

// The native command path: rows that write as they go (row-trigger-hooks.ts) serve these otherwise.
beforeAll(() => {
  rowHooksTuning.enabled = false;
});
afterAll(() => {
  rowHooksTuning.enabled = true;
});

/** Each statement, the table it writes, its trigger event, and whether it writes the parent. */
const STATEMENTS = {
  "delete a referenced parent": { sql: "DELETE FROM p WHERE id = 2", table: "p", event: "DELETE" },
  "delete an unreferenced parent": {
    sql: "DELETE FROM p WHERE id = 1",
    table: "p",
    event: "DELETE",
  },
  "insert a child with its parent": {
    sql: "INSERT INTO c (id, pid, v) VALUES (7, 1, 0)",
    table: "c",
    event: "INSERT",
  },
  "insert a child without its parent": {
    sql: "INSERT INTO c (id, pid, v) VALUES (7, 9, 0)",
    table: "c",
    event: "INSERT",
  },
  "rekey a referenced parent": {
    sql: "UPDATE p SET id = 3 WHERE id = 2",
    table: "p",
    event: "UPDATE",
  },
  "rekey an unreferenced parent": {
    sql: "UPDATE p SET id = 3 WHERE id = 1",
    table: "p",
    event: "UPDATE",
  },
  "move a child to another parent": {
    sql: "UPDATE c SET pid = 1 WHERE id = 6",
    table: "c",
    event: "UPDATE",
  },
  "move a child to a missing parent": {
    sql: "UPDATE c SET pid = 9 WHERE id = 6",
    table: "c",
    event: "UPDATE",
  },
  "update a child's other column": {
    sql: "UPDATE c SET v = 5 WHERE id = 6",
    table: "c",
    event: "UPDATE",
  },
  /** k has no key, so a trigger body may insert into it (docs/sql/triggers-1.0.draft.mdx). */
  "insert a keyless child with its parent": {
    sql: "INSERT INTO k (pid) VALUES (1)",
    table: "k",
    event: "INSERT",
  },
  "insert a keyless child without its parent": {
    sql: "INSERT INTO k (pid) VALUES (9)",
    table: "k",
    event: "INSERT",
  },
} as const;
type Statement = keyof typeof STATEMENTS;

const caseArb = fc
  .record({
    statement: fc.constantFrom(...(Object.keys(STATEMENTS) as Statement[])),
    /** What puts the statement on the native path: a row trigger on the table it writes, a
     * trigger on another table whose body is the statement, or a trigger whose body fires a
     * second trigger whose body is the statement (t → u → statement). */
    trigger: fc.constantFrom(
      "AFTER on the written table" as const,
      "BEFORE on the written table" as const,
      "a body on another table" as const,
      "a body two levels down" as const,
    ),
    onDelete: fc.constantFrom(
      "NO ACTION" as const,
      "RESTRICT" as const,
      "CASCADE" as const,
      "SET NULL" as const,
    ),
    /** Always explicit: an omitted ON UPDATE follows the key (a design of its own). */
    onUpdate: fc.constantFrom(
      "NO ACTION" as const,
      "RESTRICT" as const,
      "CASCADE" as const,
      "SET NULL" as const,
    ),
    /**
     * A grandchild g referencing c's (pid, id) with NO ACTION or RESTRICT, so a cascade or SET
     * NULL from p that deletes or rekeys a c row must find g's rows (#97 review P2-3), or none.
     */
    grandchild: fc.constantFrom(null, null, "NO ACTION" as const, "RESTRICT" as const),
    /**
     * Shapes a written table may not have on this path (native-command.ts preflight: an
     * auto-increment column, a text index), drawn only on a table the statement just reads: a
     * serial parent of a written child, a text-indexed child of a deleted parent it keeps.
     */
    readOnlyShape: fc.boolean(),
    published: fc.boolean(),
  })
  .map((c) => {
    const statement = STATEMENTS[c.statement];
    const mode = statement.event === "DELETE" ? c.onDelete : c.onUpdate;
    return {
      ...c,
      // No history has a body that INSERTs into c: its ids would meet the statement's.
      trigger:
        c.trigger.startsWith("a body") && statement.table === "c" && statement.event === "INSERT"
          ? ("AFTER on the written table" as const)
          : c.trigger,
      readOnlyShape:
        c.readOnlyShape && (statement.table !== "p" || mode === "NO ACTION" || mode === "RESTRICT"),
    };
  });
type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;

async function sqlState(work: () => Promise<unknown>): Promise<string | null> {
  try {
    await work();
    return null;
  } catch (e) {
    if (typeof e === "object" && e !== null) {
      if ("sqlState" in e && typeof e.sqlState === "string") return e.sqlState;
      if ("code" in e && typeof e.code === "string") return e.code;
    }
    // No SQLSTATE: the answer is the error itself, which no PostgreSQL answer equals.
    return `${(e as Error).name}: ${(e as Error).message}`;
  }
}

function schema(c: Case): { minnow: string[]; pg: string[] } {
  const statement = STATEMENTS[c.statement];
  const serialParent = c.readOnlyShape && statement.table !== "p";
  const textChild = c.readOnlyShape && statement.table === "p";
  const tables = [
    `CREATE TABLE p (id ${serialParent ? "SERIAL" : "INT"} PRIMARY KEY, v INT)`,
    `CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id) ON DELETE ${c.onDelete} ON UPDATE ${c.onUpdate}, v INT, note TEXT${c.grandchild === null ? "" : ", UNIQUE (pid, id)"})`,
    ...(textChild ? ["CREATE INDEX cn ON c (note)"] : []),
    ...(c.grandchild === null
      ? []
      : [
          `CREATE TABLE g (id INT PRIMARY KEY, cp INT, ci INT, FOREIGN KEY (cp, ci) REFERENCES c (pid, id) ON DELETE ${c.grandchild} ON UPDATE ${c.grandchild})`,
        ]),
    "CREATE TABLE k (pid INT REFERENCES p (id))",
    "CREATE TABLE log (id INT)",
    "CREATE TABLE t (id INT PRIMARY KEY)",
    "CREATE TABLE u (id INT)",
    "INSERT INTO p (id, v) VALUES (1, 0), (2, 0)",
    "INSERT INTO c (id, pid, v, note) VALUES (6, 2, 0, 'six')",
    ...(c.grandchild === null ? [] : ["INSERT INTO g (id, cp, ci) VALUES (5, 2, 6)"]),
  ];
  // Each trigger: [name, timing, event, table, body].
  const triggers: Array<readonly [string, "BEFORE" | "AFTER", string, string, string]> =
    c.trigger === "a body on another table"
      ? [["gt", "AFTER", "INSERT", "t", statement.sql]]
      : c.trigger === "a body two levels down"
        ? [
            ["gt", "AFTER", "INSERT", "t", "INSERT INTO u VALUES (1)"],
            ["gu", "AFTER", "INSERT", "u", statement.sql],
          ]
        : [
            [
              "gw",
              c.trigger.startsWith("BEFORE") ? "BEFORE" : "AFTER",
              statement.event,
              statement.table,
              "INSERT INTO log VALUES (1)",
            ],
          ];
  return {
    minnow: [
      ...tables,
      ...triggers.map(
        ([name, timing, event, on, body]) =>
          `CREATE TRIGGER ${name} ${timing} ${event} ON ${on} FOR EACH ROW BEGIN ${body}; END`,
      ),
    ],
    pg: [
      ...tables,
      ...triggers.flatMap(([name, timing, event, on, body]) => [
        `CREATE FUNCTION ${name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN ${timing === "BEFORE" ? (event === "DELETE" ? "OLD" : "NEW") : "NULL"}; END $$`,
        `CREATE TRIGGER ${name} ${timing} ${event} ON ${on} FOR EACH ROW EXECUTE FUNCTION ${name}()`,
      ]),
    ],
  };
}

for (const seed of seedsFor("next-native-trigger-ri-scope", [0x7d51, 0x7d52]))
  it(`a triggered statement checks its foreign keys as PostgreSQL does (${String(seed)})`, async () => {
    const pg = new PGlite(),
      reach = createReach("native trigger RI scope", NATIVE_TRIGGER_RI_SCOPE_REACH);
    try {
      await fc.assert(
        fc.asyncProperty(caseArb, async (c) => {
          reach.beginHistory();
          const owner = await publicOwner(),
            db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
          try {
            await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
            const { minnow, pg: pgSchema } = schema(c);
            for (const sql of minnow) await db.execute(sql);
            for (const sql of pgSchema) await pg.exec(sql);
            if (c.published) {
              await owner.core.harness.path.recycleLog();
              await owner.core.harness.path.quiesce();
            }
            const statement = STATEMENTS[c.statement];
            const sql = c.trigger.startsWith("a body") ? "INSERT INTO t VALUES (1)" : statement.sql;
            const expected = await sqlState(() => pg.exec(sql));
            expect(await sqlState(() => db.execute(sql)), `${sql}: its answer`).toBe(expected);
            for (const probe of [
              "SELECT id, v FROM p ORDER BY id",
              "SELECT id, pid, v FROM c ORDER BY id",
              "SELECT pid FROM k ORDER BY pid",
              "SELECT id FROM log ORDER BY id",
              "SELECT id FROM t ORDER BY id",
              "SELECT id FROM u ORDER BY id",
              ...(c.grandchild === null ? [] : ["SELECT id, cp, ci FROM g ORDER BY id"]),
            ])
              expect((await db.query(probe)).rows(), probe).toEqual((await pg.query(probe)).rows);
            reach.reach(c.statement);
            reach.reach(c.trigger);
            reach.reach(`ON DELETE ${c.onDelete}`);
            reach.reach(`ON UPDATE ${c.onUpdate}`);
            reach.reach(c.grandchild === null ? "no grandchild" : `grandchild ${c.grandchild}`);
            reach.reach(c.published ? "published" : "resident");
            if (c.readOnlyShape)
              reach.reach(
                statement.table === "p" ? "text-indexed child read" : "serial parent read",
              );
            // The shapes of the review's two scope mutants (#97 review P2-3): a body's INSERT into
            // a referencing table, and a child written from a second trigger's body.
            if (c.trigger.startsWith("a body") && statement.table === "k")
              reach.reach("a body inserts a keyless child");
            if (c.trigger === "a body two levels down" && statement.table !== "p")
              reach.reach("a child written two levels down");
            if (c.trigger === "a body two levels down" && statement.table === "p")
              reach.reach("a parent written two levels down");
            // A cascade or SET NULL that changes c, checked against g's rows.
            if (
              c.grandchild !== null &&
              ((c.statement === "delete a referenced parent" &&
                c.onDelete !== "NO ACTION" &&
                c.onDelete !== "RESTRICT") ||
                (c.statement === "rekey a referenced parent" &&
                  c.onUpdate !== "NO ACTION" &&
                  c.onUpdate !== "RESTRICT"))
            )
              reach.reach("a cascade reaches the grandchild");
            // An undeclared SQLSTATE fails `reach` itself: a new answer is a new state to declare.
            reach.reach(
              (expected === null
                ? "PostgreSQL ran it"
                : `PostgreSQL refused it ${expected}`) as (typeof NATIVE_TRIGGER_RI_SCOPE_REACH)[number],
            );
          } finally {
            await db.close();
            await owner.close();
          }
        }),
        {
          seed,
          numRuns: 120,
          // The four shapes that answered the TypeError on main, and one of the 21 that still did on
          // d5ee8526 (#97 review P1-1).
          examples: [
            [
              {
                statement: "rekey an unreferenced parent",
                trigger: "AFTER on the written table",
                onDelete: "NO ACTION",
                onUpdate: "RESTRICT",
                grandchild: null,
                readOnlyShape: false,
                published: false,
              },
            ],
            [
              {
                statement: "delete an unreferenced parent",
                trigger: "a body on another table",
                onDelete: "NO ACTION",
                onUpdate: "NO ACTION",
                grandchild: null,
                readOnlyShape: false,
                published: false,
              },
            ],
            [
              {
                statement: "delete a referenced parent",
                trigger: "AFTER on the written table",
                onDelete: "RESTRICT",
                onUpdate: "NO ACTION",
                grandchild: null,
                readOnlyShape: true,
                published: true,
              },
            ],
            [
              {
                statement: "insert a child with its parent",
                trigger: "AFTER on the written table",
                onDelete: "NO ACTION",
                onUpdate: "NO ACTION",
                grandchild: null,
                readOnlyShape: true,
                published: false,
              },
            ],
            [
              {
                statement: "move a child to a missing parent",
                trigger: "BEFORE on the written table",
                onDelete: "CASCADE",
                onUpdate: "NO ACTION",
                grandchild: null,
                readOnlyShape: false,
                published: true,
              },
            ],
          ],
        },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  }, 600_000);
