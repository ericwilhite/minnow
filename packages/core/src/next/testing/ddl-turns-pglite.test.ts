/**
 * DDL and maintenance commands of several tabs that wait for one another, against PostgreSQL
 * (PGlite).
 *
 * Law: PostgreSQL looks names up again after it has waited for a lock (namespace.c,
 * `RangeVarGetRelidExtended`), so a statement that waited acts on what the others left: its result
 * is that of the same statements run one after another. `reindex()` is REINDEX, `compact()` is
 * VACUUM, and a missing table or index is 42P01 for both. `checkIntegrity()` waits for no one and
 * finds no damage.
 *
 * Without it, an ALTER TABLE planned before another tab's ALTER removed the column that one had
 * added, with its data, and both reported success.
 *
 * Generated: one tab holds the writer's turn with a transaction of its own changes, which commits
 * or rolls back; one to four others each send a statement and wait; two tables, few names, so
 * that the statements often touch the same thing. Compared: every outcome (its SQLSTATE), and
 * after each round the tables' columns, nullability, rows and index names.
 *
 * Limits: a statement that already fails on the last committed state fails at once, and is
 * compared with PostgreSQL on that state; PostgreSQL would wait first when it only needs the
 * table's lock. Triggers, sequences and foreign keys are not generated.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, DDL_TURNS_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("next-ddl-turns", DDL_TURNS_REACH);

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, heavyTestTimeout(60_000));
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

type Kind = "alter" | "ddl" | "write" | "dropIndex" | "drop" | "reindex" | "compact";
interface Command {
  readonly kind: Kind;
  readonly table: string;
  readonly text: string;
  readonly run: (db: MinnowDatabaseClient) => Promise<unknown>;
  /** The same in PostgreSQL. */
  readonly mirror: () => Promise<unknown>;
}

const codeOf = (error: unknown): string => {
  const { sqlState, code, message } = error as {
    sqlState?: string;
    code?: string;
    message: string;
  };
  return sqlState ?? `${String(code)}: ${message}`;
};
const pgCode = (work: Promise<unknown>): Promise<string> =>
  work.then(
    () => "ok",
    (error: unknown) => (error as { code: string }).code,
  );
const outcome = (work: Promise<unknown>): Promise<string> => work.then(() => "ok", codeOf);

for (const seed of seedsFor("next-ddl-turns", [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]))
  it(`seed ${String(seed)}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n),
      chance = (p: number) => random() < p,
      pick = <T>(list: readonly T[]): T => list[int(list.length)] as T;
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
    const owner = await publicOwner({ memtableRows: 8 });
    const { path } = owner.core.harness;
    const channels: MessageChannel[] = [];
    const tabs = [new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() })];
    let nextId = 1;
    const sql = (kind: Kind, table: string, text: string): Command => ({
      kind,
      table,
      text,
      run: (db) => db.execute(text),
      mirror: () => pg.exec(text),
    });
    /** `near`: a table others of the round are about, so that they often meet. */
    const command = (statementsOnly: boolean, near?: string): Command => {
      const table = near !== undefined && chance(0.6) ? near : pick(["t", "t", "u"]),
        column = pick(["a", "b", "c"]),
        index = pick(["x", "y"]),
        exists = chance(0.3) ? " IF EXISTS" : "",
        missing = chance(0.3) ? " IF NOT EXISTS" : "";
      const alter = (text: string) => sql("alter", table, `ALTER TABLE ${table} ${text}`);
      switch (int(statementsOnly ? 17 : 24)) {
        case 0:
        case 1:
        case 2:
          return alter(`ADD COLUMN${missing} ${column} INTEGER${pick(["", " DEFAULT 7"])}`);
        case 3:
          return alter(`DROP COLUMN${exists} ${column}`);
        case 4:
          return alter(`RENAME COLUMN ${column} TO ${pick(["a", "b", "c"])}`);
        case 5:
          return alter(`ALTER COLUMN ${column} ${pick(["SET DEFAULT 5", "DROP DEFAULT"])}`);
        case 6:
          return alter(`ALTER COLUMN ${column} ${pick(["SET", "DROP"])} NOT NULL`);
        case 7:
        case 8:
          return sql("ddl", table, `CREATE INDEX${missing} ${index} ON ${table}(${column})`);
        case 9:
        case 10:
          return sql("dropIndex", table, `DROP INDEX${exists} ${index}`);
        case 11:
          return sql("drop", table, `DROP TABLE${exists} ${table}`);
        case 12:
        case 13:
          return sql(
            "ddl",
            table,
            `CREATE TABLE${missing} ${table}(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)`,
          );
        case 14:
          return chance(0.3)
            ? sql("write", table, `TRUNCATE ${table}`)
            : sql("write", table, `UPDATE ${table} SET ${column} = ${String(int(9))}`);
        case 15:
        case 16: {
          const id = nextId;
          nextId += 12;
          return sql(
            "write",
            table,
            `INSERT INTO ${table}(id, ${column}) SELECT n, n FROM generate_series(${String(id)}, ${String(id + 11)}) AS x(n)`,
          );
        }
        case 17:
        case 18:
        case 19:
        case 20:
        case 21: {
          const whole = chance(0.4);
          return {
            kind: "reindex",
            table,
            text: `reindex(${table}${whole ? "" : `, ${index}`})`,
            run: (db) => db.reindex(table, whole ? undefined : index),
            mirror: async () => {
              if (whole) return pg.exec(`REINDEX TABLE ${table}`);
              // The index is named with its table here, so one on another table is missing too.
              await pg.exec(`SELECT 1 FROM ${table}`);
              const { rows } = await pg.query(
                `SELECT 1 FROM pg_indexes WHERE indexname = '${index}' AND tablename = '${table}'`,
              );
              return pg.exec(`REINDEX INDEX ${rows.length === 0 ? "missing" : index}`);
            },
          };
        }
        default:
          return {
            kind: "compact",
            table,
            text: `compact(${table})`,
            run: (db) => db.compact({ tableName: table }),
            mirror: () => pg.exec(`VACUUM ${table}`),
          };
      }
    };
    const removing = (table: string): Command =>
      chance(0.7)
        ? sql("dropIndex", table, `DROP INDEX ${pick(["x", "y"])}`)
        : sql("drop", table, `DROP TABLE ${table}`);
    const tab = async (at: number): Promise<MinnowDatabaseClient> => {
      const open = tabs[at];
      if (open !== undefined) return open;
      const channel = new MessageChannel(),
        client = new ProtocolClient();
      channels.push(channel);
      owner.server.accept(channel.port2);
      await client.connect(channel.port1);
      return (tabs[at] = new MinnowDatabaseClient(client, { ready: Promise.resolve() }));
    };
    const first = await tab(0);
    const sameState = async (trace: string) => {
      const { rows: columns } = await pg.query<{ t: string; c: string; n: string }>(
        "SELECT table_name AS t, column_name AS c, is_nullable AS n FROM information_schema.columns WHERE table_schema = 'public' ORDER BY table_name, ordinal_position",
      );
      const { rows: indexes } = await pg.query<{ i: string }>(
        "SELECT tablename || '.' || indexname AS i FROM pg_indexes WHERE schemaname = 'public' AND indexname NOT LIKE '%_pkey' ORDER BY 1",
      );
      const tables = [...path.catalog.tables].sort((x, y) => (x.name < y.name ? -1 : 1));
      expect(
        tables.flatMap((table) =>
          table.columns.map(
            ({ name, nullable }) => `${table.name}.${name} ${nullable ? "YES" : "NO"}`,
          ),
        ),
        trace,
      ).toEqual(columns.map(({ t, c, n }) => `${t}.${c} ${n}`));
      expect(
        tables
          .flatMap((table) =>
            table.indexes
              .filter(({ role }) => role === "secondary")
              .map(({ name }) => `${table.name}.${name}`),
          )
          .sort(),
        trace,
      ).toEqual(indexes.map(({ i }) => i));
      for (const { name } of tables) {
        const text = `SELECT * FROM ${name} ORDER BY id`;
        const { rows } = await pg.query(text);
        expect((await first.query(text)).rows(), trace).toEqual(rows);
      }
    };
    try {
      for (const table of ["t", "u"]) {
        const text = `CREATE TABLE ${table}(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)`;
        await first.execute(text);
        await pg.exec(text);
      }
      for (let round = 0; round < 30; round++) {
        const trace: string[] = [];
        const held = Array.from({ length: 1 + int(2) }, () => command(true));
        const rolledBack = chance(0.15);
        const waiting: Array<{ command: Command; done: Promise<string>; early: string | null }> =
          [];
        const checks: Array<Promise<{ readonly ok: boolean }>> = [];
        class RolledBack extends Error {}
        // The writer's turn is taken by the first statement, so every other one waits behind it.
        const holder = await outcome(
          first
            .transaction(async (tx) => {
              for (const { text } of held) {
                trace.push(`held: ${text}`);
                await tx.execute(text);
              }
              for (let at = 1, last = 1 + int(4); at <= last; at++) {
                const before = waiting.at(-1)?.command ?? held[0];
                // Now and then a command that takes away what the one before it works on.
                const next =
                  (before?.kind === "reindex" || before?.kind === "compact") && chance(0.5)
                    ? removing(before.table)
                    : command(false, before?.table);
                const db = await tab(at);
                const queued = path.waitingWriters;
                const entry = {
                  command: next,
                  done: outcome(next.run(db)),
                  early: null as string | null,
                };
                void entry.done.then((code) => (entry.early = code));
                await vi.waitFor(
                  () => {
                    if (entry.early === null) expect(path.waitingWriters).toBe(queued + 1);
                  },
                  { interval: 1, timeout: 20_000 },
                );
                trace.push(`sent: ${next.text}${entry.early === null ? "" : ` (${entry.early})`}`);
                if (entry.early !== null) {
                  // On the last committed state, which PostgreSQL still has.
                  expect(entry.early, trace.join("\n")).toBe(await pgCode(next.mirror()));
                  reach.reach("refused before its turn");
                } else waiting.push(entry);
              }
              if (chance(0.3)) {
                const check = first.checkIntegrity();
                check.catch(() => undefined);
                checks.push(check);
              }
              if (rolledBack) throw new RolledBack("rolled back");
            })
            .catch((error: unknown) => {
              if (!(error instanceof RolledBack)) throw error;
            }),
        );
        await pg.exec("BEGIN");
        let expected = "ok";
        for (const { mirror } of held) if (expected === "ok") expected = await pgCode(mirror());
        await pg.exec(rolledBack || expected !== "ok" ? "ROLLBACK" : "COMMIT");
        const applied = expected === "ok" && !rolledBack;
        const ran: Command[] = applied ? [...held] : [];
        expect(holder, trace.join("\n")).toBe(expected);
        for (const { command: next, done } of waiting) {
          const code = await done;
          trace.push(`ran: ${next.text} → ${code}`);
          expect(code, trace.join("\n")).toBe(await pgCode(next.mirror()));
          const behind = (kinds: readonly Kind[]) =>
            ran.some(({ kind, table }) => kinds.includes(kind) && table === next.table);
          if (behind(["alter"]) && next.kind === "alter")
            reach.reach("an ALTER after another ALTER of its table");
          if (ran.some(({ kind }) => kind !== "write")) {
            if (next.kind === "alter" || next.kind === "ddl")
              reach.reach("DDL after another tab's DDL");
            if (next.kind === "write") reach.reach("a write after another tab's DDL");
            if (code === "ok") reach.reach("allowed by what it waited for");
            else reach.reach("refused by what it waited for");
          }
          if (behind(["reindex"]) && next.kind === "dropIndex")
            reach.reach("DROP INDEX after reindex()");
          if (ran.some(({ kind }) => kind === "dropIndex") && next.kind === "reindex")
            reach.reach("reindex() after DROP INDEX");
          if (behind(["compact"]) && (next.kind === "drop" || next.kind === "dropIndex"))
            reach.reach("DROP after compact()");
          if (behind(["drop"]) && next.kind === "compact") reach.reach("compact() after DROP");
          if (!applied && next.kind !== "write") reach.reach("after a rolled back transaction");
          if (code === "ok") ran.push(next);
        }
        for (const check of checks) {
          const report = await check;
          expect(report.ok, `${trace.join("\n")}\n${JSON.stringify(report)}`).toBe(true);
          if (ran.some(({ kind }) => kind !== "write")) reach.reach("checkIntegrity() beside DDL");
        }
        await sameState(trace.join("\n"));
      }
      expect(await first.checkIntegrity()).toMatchObject({ ok: true });
    } finally {
      for (const db of tabs.slice(1)) await db.close();
      await first.close();
      await owner.close();
      for (const { port1, port2 } of channels) {
        port1.close();
        port2.close();
      }
    }
  });
