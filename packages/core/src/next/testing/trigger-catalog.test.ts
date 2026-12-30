/** Documented CREATE/DROP/schema-dependency trigger contract (docs/sql/triggers.mdx), persisted
 * through native MCAT/WAL, with PostgreSQL (PGlite) as authority for identifier folding. */
import { currentInput } from "../lower/ddl.js";
import { inspectCatalog } from "../lower/catalog-schema.js";
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, TRIGGER_CATALOG_REACH } from "../../testing/reach.js";
import { StorageCore } from "./storage-core.js";
import { Catalog } from "../write/catalog.js";
import { decodeCatalogStream, encodeCatalogStream } from "../write/catalog-stream.js";
import { encodeCatalogRecord, decodeCatalogRecord } from "../write/catalog-records.js";
const q = (s: string) => `"${s.replaceAll('"', '""')}"`;
const accepts = async (run: () => unknown) => {
  try {
    await run();
    return true;
  } catch {
    return false;
  }
};
for (const seed of seedsFor("next-trigger-catalog", [0xb7c4, 0xb7c5]))
  it(`keeps documented trigger definitions and stable dependencies seed ${String(seed)}`, async () => {
    const reach = createReach("trigger catalog", TRIGGER_CATALOG_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom("insert", "update", "delete"),
        fc.constantFrom("before", "after"),
        fc.constantFrom("n", "Case", "a.b"),
        fc.integer({ min: 1, max: 3 }),
        fc.boolean(),
        fc.boolean(),
        fc.boolean(),
        async (event, timing, name, bodies, implicit, checkpoint, repeated) => {
          reach.beginHistory();
          const native = await new StorageCore().open(),
            n = q(name);
          const runs = (sql: string) => accepts(() => native.execute(sql));
          try {
            for (const sql of [
              `CREATE TABLE src(id INT PRIMARY KEY,${n} INT,msg TEXT)`,
              "CREATE TABLE audit(msg TEXT,n INT DEFAULT 17,g INT GENERATED ALWAYS AS(n+1) STORED)",
              "CREATE TABLE target(id INT PRIMARY KEY,n INT)",
            ])
              expect(await runs(sql), sql).toBe(true);
            const source = event === "delete" ? "OLD" : "NEW",
              statements = Array.from({ length: bodies }, (_, i) =>
                i === 0
                  ? implicit
                    ? `INSERT INTO audit VALUES(${source}.msg,${source}.${n},DEFAULT)${repeated ? `,(${source}.msg,${source}.${n},DEFAULT)` : ""}`
                    : `INSERT INTO audit(msg,n) VALUES(${source}.msg,${source}.${n})${repeated ? `,(${source}.msg,${source}.${n})` : ""}`
                  : i === 1
                    ? `UPDATE target SET n=n+${source}.${n} WHERE id=${source}.id`
                    : `DELETE FROM target WHERE id=${source}.id`,
              );
            const create = `CREATE TRIGGER tr ${timing.toUpperCase()} ${event.toUpperCase()} ON src BEGIN ${statements.join(";")}; END`;
            expect(await runs(create), create).toBe(true);
            const def = native.harness.path.catalog.triggers[0];
            if (!def) throw new Error("missing trigger");
            expect(def.event).toBe(event);
            expect(def.timing).toBe(timing);
            expect(
              inspectCatalog(native.harness.path.catalog).tables.find((t) => t.name === "src")
                ?.triggers,
            ).toEqual([{ id: String(def.id), name: def.name, event, timing }]);
            reach.reach("introspection");
            expect(def.statements.map((b) => b.kind)).toEqual([
              "insert",
              ...(bodies > 1 ? ["update"] : []),
              ...(bodies > 2 ? ["delete"] : []),
            ]);
            expect(def.statements[0]?.bindings.map((b) => b.name)).toEqual(
              Array.from({ length: repeated ? 2 : 1 }, () => ["msg", name]).flat(),
            );
            expect(
              def.statements.every((b) =>
                b.bindings.every((x) => x.source === source.toLowerCase()),
              ),
            ).toBe(true);
            const again = encodeCatalogStream(
              decodeCatalogStream(native.harness.path.catalog.encode()),
            );
            expect(Catalog.decode(again).triggers).toEqual([def]);
            const record = encodeCatalogRecord("trigger", def);
            try {
              expect(decodeCatalogRecord("trigger", record.bytes)).toEqual(def);
            } finally {
              record.close();
            }
            // Global trigger name uniqueness: duplicate name on same or different table is refused.
            expect(await runs(create)).toBe(false);
            expect(
              await runs(
                "CREATE TRIGGER tr AFTER INSERT ON target BEGIN INSERT INTO audit(msg) VALUES('duplicate'); END",
              ),
            ).toBe(false);
            reach.reach("global name uniqueness");
            // Invalid definitions per docs/sql/triggers.mdx: missing/wrong NEW/OLD ref, self-write,
            // UPDATE on keyless table, writing generated column, unknown target column.
            const invalid = [
              `CREATE TRIGGER bad ${timing.toUpperCase()} ${event.toUpperCase()} ON src BEGIN INSERT INTO audit(msg) VALUES(${event === "insert" ? "OLD" : event === "delete" ? "NEW" : "NEW"}.missing); END`,
              `CREATE TRIGGER bad AFTER INSERT ON src BEGIN INSERT INTO src(id) VALUES(1); END`,
              `CREATE TRIGGER bad AFTER INSERT ON src BEGIN UPDATE audit SET n=1; END`,
              `CREATE TRIGGER bad AFTER INSERT ON src BEGIN INSERT INTO audit(msg,n,g) VALUES('bad',1,9); END`,
              `CREATE TRIGGER bad AFTER INSERT ON src BEGIN UPDATE target SET missing=1; END`,
            ];
            for (const sql of invalid) expect(await runs(sql), sql).toBe(false);
            reach.reach("invalid definition refused");
            // PostgreSQL and docs/sql/triggers.mdx allow INSERT ... VALUES into any other table, keyed or keyless.
            expect(() =>
              native.lowerer.lower(
                "CREATE TRIGGER keyed AFTER INSERT ON src BEGIN INSERT INTO target(id,n) VALUES(1,2); END",
                native.context(),
              ),
            ).not.toThrow();
            for (const sql of [
              `ALTER TABLE src RENAME COLUMN ${n} TO renamed`,
              `ALTER TABLE src DROP COLUMN ${n}`,
              "DROP TABLE audit",
            ]) {
              expect(() => native.lowerer.lower(sql, native.context())).toThrow(
                expect.objectContaining({
                  sqlState: "2BP01",
                  message: expect.stringContaining('trigger "tr" on table "src"') as string,
                }),
              );
              expect(await runs(sql), sql).toBe(false);
            }
            reach.reach("dependency refused");
            // Adding a column to audit breaks positional INSERT VALUES(...) (`implicit`), but is safe with named columns.
            expect(await runs("ALTER TABLE audit ADD COLUMN extra TEXT")).toBe(!implicit);
            if (checkpoint) {
              await native.harness.path.recycleLog();
              reach.reach("checkpoint");
            } else reach.reach("WAL");
            await native.reopen();
            expect(native.harness.path.catalog.triggers).toEqual([def]);
            reach.reach("reopen");
            const data = decodeCatalogStream(native.harness.path.catalog.encode());
            const mutations = [
              { ...def, tableId: 9999 },
              { ...def, event: "other" },
              { ...def, statements: [] },
              {
                ...def,
                statements: def.statements.map((b) => ({ ...b, targetTableId: def.tableId })),
              },
              {
                ...def,
                statements: def.statements.map((b) => ({
                  ...b,
                  bindings: b.bindings.map((x) => ({ ...x, columnId: 9999 })),
                })),
              },
            ];
            for (const bad of mutations)
              expect(() => Catalog.fromStored({ ...data, triggers: [bad as typeof def] })).toThrow(
                expect.objectContaining({ code: "MINNOW_STORE_CORRUPT" }),
              );
            expect(() =>
              Catalog.fromStored({ ...data, triggers: [{ ...def, dialectVersion: 2 }] }),
            ).toThrow(expect.objectContaining({ code: "MINNOW_FORMAT_UNSUPPORTED" }));
            reach.reach("corruption refused");
            const optional = decodeCatalogStream(
              data.tables.length ? native.harness.path.catalog.encode() : again,
            );
            expect(optional.triggers).toEqual([def]);
            expect(await runs("DROP TRIGGER tr")).toBe(true);
            expect(native.harness.path.catalog.triggers).toEqual([]);
            expect(await runs(create)).toBe(true);
            expect(native.harness.path.catalog.triggers[0]?.id).toBeGreaterThan(def.id);
            reach.reach("identity not reused");
            expect(await runs("DROP TABLE src")).toBe(true);
            expect(native.harness.path.catalog.triggers).toEqual([]);
            reach.reach("owner drop");
            expect(await runs("DROP TRIGGER tr")).toBe(false);
            reach.reach(event);
            reach.reach(timing);
            reach.reach(name === "n" ? "plain binding" : "quoted binding");
            reach.reach(implicit ? "positional body" : "named body");
            reach.reach(bodies > 1 ? "ordered bodies" : "single body");
            reach.reach(repeated ? "repeated binding" : "single binding");
          } finally {
            await native.close();
          }
        },
      ),
      {
        seed,
        numRuns: 16,
        examples: [
          ["insert", "before", "n", 1, false, false, false],
          ["update", "after", "a.b", 3, true, true, true],
          ["delete", "before", "Case", 2, false, true, true],
        ],
      },
    );
    reach.assertReached();
  }, 120_000);

it("folds unquoted trigger names and keeps quoted names exactly as PostgreSQL", async () => {
  const pg = new PGlite(),
    native = await new StorageCore().open();
  try {
    await native.execute("CREATE TABLE src(n INT)");
    await native.execute("CREATE TABLE audit(n INT)");
    await pg.exec(
      "CREATE TABLE src(n INT);CREATE FUNCTION trigger_names() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
    );
    const check = async (name: string, drop = false) => {
      const ours = drop
        ? `DROP TRIGGER ${name}`
        : `CREATE TRIGGER ${name} AFTER INSERT ON src BEGIN INSERT INTO audit(n) VALUES(1); END`;
      const theirs = drop
        ? `DROP TRIGGER ${name} ON src`
        : `CREATE TRIGGER ${name} AFTER INSERT ON src FOR EACH ROW EXECUTE FUNCTION trigger_names()`;
      expect(await accepts(() => native.execute(ours))).toBe(await accepts(() => pg.exec(theirs)));
      expect(native.harness.path.catalog.triggers.map((t) => t.name).sort()).toEqual(
        (
          await pg.query<{ tgname: string }>(
            "SELECT tgname FROM pg_trigger WHERE tgrelid='src'::regclass ORDER BY tgname",
          )
        ).rows.map((r) => r.tgname),
      );
    };
    await check("MiXeD");
    await check('"mixed"');
    await check('"MiXeD"');
    await check("MIXED", true);
    await check('"MiXeD"', true);
  } finally {
    await native.close();
    await pg.close();
  }
});

it("keeps required trigger INSERT defaults through managed-schema changes", async () => {
  const native = await new StorageCore().open();
  try {
    await native.execute("CREATE TABLE source(n INT NOT NULL)");
    await native.execute("CREATE TABLE audit(msg TEXT,n INT NOT NULL DEFAULT 17)");
    const sql =
      "CREATE TRIGGER uses_default AFTER INSERT ON source BEGIN INSERT INTO audit(msg) VALUES('value'); END";
    await native.execute(sql);
    const target = native.harness.path.catalog.tableByName("audit");
    if (!target) throw new Error("missing target");
    const { input, columns } = currentInput(target);
    const altered = columns.map((c) => {
      if (c.name !== "n") return c;
      const { defaultDependencies: _d, ...rest } = c;
      void _d;
      return { ...rest, defaultSql: null };
    });
    await expect(
      native.change({
        kind: "alterTable",
        tableId: target.id,
        table: { ...input, columns: altered },
      }),
    ).rejects.toMatchObject({ code: "MINNOW_CATALOG_CHANGE" });
    expect(native.harness.path.catalog.table(target.id)?.columns[1]?.defaultSql).toBe("17");
  } finally {
    await native.close();
  }
});

it("says which change a trigger does not allow, which trigger, and what it needs", async () => {
  const native = await new StorageCore().open();
  try {
    for (const sql of [
      "CREATE TYPE mood AS ENUM ('a', 'b')",
      "CREATE SEQUENCE ids",
      "CREATE TABLE src (id INT PRIMARY KEY, n INT, m mood)",
      "CREATE TABLE named (id INT, n INT NOT NULL DEFAULT 1, spare INT)",
      "CREATE TABLE bare (id INT, n INT)",
      "CREATE TRIGGER other AFTER DELETE ON src BEGIN INSERT INTO named (id) VALUES (OLD.id); END",
      "CREATE TRIGGER t1 AFTER INSERT ON src BEGIN INSERT INTO named (id) VALUES (nextval('ids')); END",
      "CREATE TRIGGER t2 AFTER UPDATE ON src BEGIN INSERT INTO bare VALUES (NEW.id, 1); END",
    ])
      await native.execute(sql);
    const list =
      "inserts into the table without a column list, so it needs its columns as they are";
    const value = "inserts into the table without a value for the column, which has no default";
    for (const [sql, message] of [
      ["DROP TABLE named", 'cannot drop table "named": trigger "other" on table "src" uses it'],
      ["DROP SEQUENCE ids", 'cannot drop sequence "ids": trigger "t1" on table "src" uses it'],
      [
        "ALTER TABLE named DROP COLUMN id",
        'cannot drop column "id" of table "named": trigger "other" on table "src" uses it',
      ],
      [
        "ALTER TABLE src RENAME COLUMN id TO key",
        'cannot rename column "id" of table "src": trigger "other" on table "src" uses it',
      ],
      [
        "ALTER TABLE named ALTER COLUMN n DROP DEFAULT",
        `cannot change column "n" of table "named": trigger "other" on table "src" ${value}`,
      ],
      [
        "ALTER TABLE bare ADD COLUMN extra INT",
        `cannot add column "extra" to table "bare": trigger "t2" on table "src" ${list}`,
      ],
      [
        "ALTER TABLE bare DROP COLUMN n",
        'cannot drop column "n" of table "bare": trigger "t2" on table "src" uses it',
      ],
    ] as const)
      await expect(native.execute(sql), sql).rejects.toMatchObject({ sqlState: "2BP01", message });
    // What no trigger uses is free.
    await native.execute("ALTER TABLE named DROP COLUMN spare");
    await native.execute("ALTER TABLE src DROP COLUMN n");
  } finally {
    await native.close();
  }
});
