/**
 * Tables, views, sequences and indexes share one namespace (#69 r5, found by the plan-stale-wait
 * generator's CREATE … u shapes).
 *
 * Law: PostgreSQL keeps every relation in pg_class, and heap_create_with_catalog and index_create
 * refuse a name any of them takes with 42P07 ("relation … already exists"). The name is checked
 * last: CREATE INDEX opens its table (42P01) and resolves its columns (42703) first (DefineIndex),
 * and CREATE TABLE AS and CREATE VIEW analyse their query first (parse analysis precedes
 * ExecCreateTableAs; DefineView analyses before DefineVirtualRelation). A relation of the wrong
 * kind is found and refused, not missing (42809, wrong_object_type): a table read or written by an
 * index's name, a DROP of another kind (RemoveRelations, IF EXISTS or not), CREATE OR REPLACE VIEW
 * of a table (DefineVirtualRelation); IF NOT EXISTS skips a relation of any kind (#69 r7). Each
 * case runs on next/ and on PGlite and must answer the same.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import { StorageCore } from "./storage-core.js";

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
});
afterAll(async () => {
  await pg.close();
});

const SETUP = [
  "CREATE TABLE t (id integer PRIMARY KEY, k integer)",
  "CREATE INDEX an_index ON t (k)",
  "CREATE VIEW a_view AS SELECT id FROM t",
  "CREATE SEQUENCE a_sequence",
  "CREATE TABLE a_table (id integer)",
];
const TAKEN = ["an_index", "a_view", "a_sequence", "a_table"];
/** A name taken, beside an error PostgreSQL finds first (#69 r5, found by the generator). */
const FIRST = [
  "CREATE INDEX a_table ON missing (id)",
  "CREATE INDEX a_table ON t (missing)",
  "CREATE TABLE a_table AS SELECT id FROM missing",
  "CREATE TABLE a_table AS SELECT missing FROM t",
  "CREATE VIEW a_table AS SELECT id FROM missing",
  "CREATE VIEW a_table AS SELECT missing FROM t",
];
/** A relation of the wrong kind: found, and refused 42809 (or skipped by IF NOT EXISTS). */
const WRONG_KIND = [
  "SELECT * FROM an_index",
  "SELECT k FROM an_index",
  "SELECT count(*) FROM t JOIN an_index ON true",
  "INSERT INTO an_index VALUES (1)",
  "UPDATE an_index SET k = 1",
  "DELETE FROM an_index",
  "DROP INDEX a_table",
  "DROP INDEX IF EXISTS a_view",
  "DROP TABLE an_index",
  "DROP VIEW a_table",
  "DROP SEQUENCE a_table",
  "CREATE OR REPLACE VIEW a_table AS SELECT id FROM t",
  "CREATE TABLE IF NOT EXISTS an_index (id integer)",
  "CREATE TABLE IF NOT EXISTS an_index AS SELECT id FROM t",
];
const CREATE = [
  (name: string) => `CREATE TABLE ${name} (id integer)`,
  (name: string) => `CREATE TABLE ${name} AS SELECT id FROM t`,
  (name: string) => `CREATE VIEW ${name} AS SELECT id FROM t`,
  (name: string) => `CREATE INDEX ${name} ON t (id)`,
  (name: string) => `CREATE SEQUENCE ${name}`,
];

it("refuses every relation kind a name any relation takes (42P07), as PostgreSQL does", async () => {
  const core = await new StorageCore().open();
  const engine = composeEngine({
    planner: core.lowerer,
    writePath: core.harness.path,
    governor: core.harness.governor,
    spill: core.spill,
    reads: chunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "namespace", epoch: 1, build: "test" });
  const ports = new MessageChannel(),
    client = new ProtocolClient();
  server.accept(ports.port1);
  await client.connect(ports.port2);
  try {
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
    for (const sql of SETUP) {
      await client.query(sql);
      await pg.exec(sql);
    }
    const answers: Array<{ sql: string; minnow: string; postgres: string }> = [];
    for (const name of TAKEN)
      for (const create of CREATE) {
        const sql = create(name);
        const minnow = await client.query(sql).then(
          () => "ok",
          (error: unknown) => String((error as { sqlState?: string }).sqlState ?? error),
        );
        const postgres = await pg.exec(sql).then(
          () => "ok",
          (error: unknown) => String((error as { code?: string }).code),
        );
        answers.push({ sql, minnow, postgres });
      }
    for (const sql of FIRST) {
      const minnow = await client.query(sql).then(
        () => "ok",
        (error: unknown) => String((error as { sqlState?: string }).sqlState ?? error),
      );
      const postgres = await pg.exec(sql).then(
        () => "ok",
        (error: unknown) => String((error as { code?: string }).code),
      );
      answers.push({ sql, minnow, postgres });
    }
    const kinds: Array<{ sql: string; minnow: string; postgres: string }> = [];
    for (const sql of WRONG_KIND) {
      const minnow = await client.query(sql).then(
        () => "ok",
        (error: unknown) => String((error as { sqlState?: string }).sqlState ?? error),
      );
      const postgres = await pg.exec(sql).then(
        () => "ok",
        (error: unknown) => String((error as { code?: string }).code),
      );
      kinds.push({ sql, minnow, postgres });
    }
    // Before (#69 r6 review): 42P01 for an index's name, 42704 or 42P01 for a DROP of another
    // kind, 42P07 for OR REPLACE of a table and for IF NOT EXISTS of an index's name.
    expect(kinds.filter((a) => a.minnow !== a.postgres)).toEqual([]);
    expect(kinds.filter((a) => a.postgres === "42P01")).toEqual([]);
    // Before: CREATE TABLE AS and CREATE VIEW beside an index were served, CREATE TABLE AS beside
    // a view failed untyped, and the name was checked before the table, columns and query.
    expect(answers.filter((a) => a.minnow !== a.postgres)).toEqual([]);
    expect(
      answers.filter((a) => !a.sql.includes("missing")).every((a) => a.postgres === "42P07"),
    ).toBe(true);
  } finally {
    client.close();
    const stop = server.quiesce("closing");
    await stop.drained;
    stop.finish();
    ports.port1.close();
    ports.port2.close();
    await engine.close();
    await core.harness.close();
  }
}, 60_000);
