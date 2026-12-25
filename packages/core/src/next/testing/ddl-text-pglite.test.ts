/**
 * Text and names that hold SQL's own marks, in every kind of DDL, against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL's "Lexical Structure": what stands inside a string constant, a dollar-quoted
 * constant, a quoted identifier or a comment is not read as SQL: quotes, semicolons, comment marks
 * and dollar signs in it are characters. So DDL that holds such a text keeps it whole.
 *
 * Generated: texts and names of those marks; plain and dollar-quoted constants; comments with the
 * same marks between the words, a semicolon and a comment at the end; ADD COLUMN and SET DEFAULT,
 * defaults, CHECK, generated columns, enum labels and indexes of CREATE TABLE, CREATE TABLE AS,
 * views, and RENAME. Compared: every statement's outcome and the rows afterwards, with the default,
 * the check and the generated column at work, before and after a reopen (which reads the stored
 * text again). A trigger's body is not PostgreSQL's, so its effect is compared with the text.
 *
 * Limits: no escape strings (`E''`) and no Unicode ones (`U&''`), which are refused; no trigger on a
 * table with a generated text column, which cannot fire (0A000).
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, DDL_TEXT_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("next-ddl-text", DDL_TEXT_REACH);

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, heavyTestTimeout(60_000));
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

const MARKS = [
  '"',
  '"',
  '""',
  "'",
  "''",
  ";",
  "--",
  "/*",
  "*/",
  "$$",
  "$a$",
  "$1",
  "?",
  "\\",
  "\n",
  "(",
  ")",
  " ",
  "x",
  "é",
  " DEFAULT ",
  " AS ",
] as const;

for (const seed of seedsFor("next-ddl-text", [1, 2, 3, 4, 5, 6]))
  it(`seed ${String(seed)}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n),
      chance = (p: number) => random() < p,
      pick = <T>(list: readonly T[]): T => list[int(list.length)] as T;
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
    const backend = new MemoryBackend();
    let db = await MinnowDatabase.open({ backend });
    const some = (most: number) =>
      Array.from({ length: 1 + int(most) }, () => pick(MARKS)).join("");
    /** A text as a constant. */
    const constant = (text: string): string => {
      if (chance(0.3)) {
        const tag = ["$$", "$q$", "$_9$"].find((each) => !`${text}$`.includes(each));
        if (tag !== undefined) {
          reach.reach("dollar-quoted");
          return tag + text + tag;
        }
      }
      return `'${text.replaceAll("'", "''")}'`;
    };
    const text = (): string => {
      const value = some(4);
      if (/^"+$/u.test(value)) reach.reach("a text of double quotes alone");
      if (value.includes(";")) reach.reach("a semicolon in a text");
      if (value.includes("--") || value.includes("/*")) reach.reach("a comment mark in a text");
      return value;
    };
    const quoted = (name: string) => `"${name.replaceAll('"', '""')}"`;
    /** White space between two words: now and then a comment with marks of its own. */
    const gap = (): string => {
      if (chance(0.8)) return " ";
      reach.reach("a comment with marks between words");
      return chance(0.5)
        ? ` --${some(3).replaceAll("\n", "")}\n`
        : ` /*${some(3).replaceAll("/", "").replaceAll("*", "")}*/ `;
    };
    const end = (): string => {
      if (chance(0.6)) return "";
      const comment = chance(0.5);
      if (comment) reach.reach("a semicolon and a comment at the end");
      return `;${comment ? ` -- ${some(2).replaceAll("\n", "")}` : pick(["", " ", "\n"])}`;
    };
    /** Words with a gap between each two, and an end. */
    const sql = (...words: readonly string[]): string =>
      words.reduce((left, right) => left + gap() + right) + end();
    const outcomeOf = (work: Promise<unknown>, code: (error: unknown) => unknown) =>
      work.then(
        () => "ok",
        (error: unknown) => String(code(error)),
      );
    /** The refusal of the last statement, for a failed comparison. */
    let refusal = "";
    const both = async (statement: string): Promise<string> => {
      const expected = await outcomeOf(pg.exec(statement), (e) => (e as { code: string }).code);
      const got = await outcomeOf(db.execute(statement), (e) => {
        const { sqlState, message } = e as { sqlState?: string; message: string };
        refusal = message;
        return sqlState ?? message;
      });
      expect(got, `${statement}\n${refusal}`).toBe(expected);
      return got;
    };
    const same = async (statement: string) => {
      const { rows } = await pg.query(statement);
      expect((await db.query(statement)).rows(), statement).toEqual(rows);
    };
    try {
      const reads: string[] = [];
      for (let at = 0; at < 12; at++) {
        const table = quoted(`t${String(at)}${some(2)}`),
          column = quoted(`c${some(2)}`);
        const value = text(),
          lit = constant(value);
        const words: string[] = [column, "TEXT"];
        if (chance(0.5)) words.push("DEFAULT", constant(text()));
        const parts = ["id INTEGER PRIMARY KEY", words.join(gap())];
        if (chance(0.4)) {
          reach.reach("CHECK");
          parts.push(`CHECK (${column} <> ${lit})`);
        }
        const generated = chance(0.4);
        if (generated) {
          reach.reach("generated column");
          parts.push(`g TEXT GENERATED ALWAYS AS (${column} || ${constant(text())}) STORED`);
        }
        await both(sql("CREATE", "TABLE", table, `(${parts.join(`,${gap()}`)})`));
        await both(sql("INSERT INTO", `${table}(id)`, "VALUES (1)"));
        const added = quoted(`d${some(2)}`);
        await both(
          sql("ALTER", "TABLE", table, "ADD COLUMN", added, "TEXT DEFAULT", constant(text())),
        );
        await both(sql("INSERT INTO", `${table}(id, ${column})`, `VALUES (2, ${lit})`));
        await both(
          sql("ALTER TABLE", table, "ALTER COLUMN", added, "SET", "DEFAULT", constant(text())),
        );
        await both(sql("INSERT INTO", `${table}(id)`, "VALUES (3)"));
        if (chance(0.3)) await both(sql("ALTER TABLE", table, "ALTER", added, "SET NOT", "NULL"));
        if (chance(0.3)) {
          await both(sql("ALTER TABLE", table, "ALTER", added, "DROP", "DEFAULT"));
          await both(sql("INSERT INTO", `${table}(id)`, "VALUES (4)"));
        }
        reads.push(`SELECT * FROM ${table} ORDER BY id`);
        if (chance(0.5)) {
          reach.reach("view");
          const view = quoted(`v${String(at)}${some(2)}`);
          await both(
            sql("CREATE", "VIEW", view, "AS", "SELECT", `id, ${lit} AS ${column}`, "FROM", table),
          );
          reads.push(`SELECT * FROM ${view} ORDER BY id`);
        }
        if (chance(0.4)) {
          reach.reach("CREATE TABLE AS");
          const copy = quoted(`u${String(at)}${some(2)}`);
          await both(sql("CREATE", "TABLE", copy, "AS", "SELECT", `${lit} AS ${column}, 1 AS n`));
          reads.push(`SELECT * FROM ${copy}`);
        }
        if (chance(0.4)) {
          reach.reach("enum labels");
          const name = quoted(`e${String(at)}${some(1)}`),
            other = constant(`2${text()}`);
          await both(
            sql("CREATE", "TYPE", name, "AS ENUM", `(${constant(`1${value}`)}, ${other})`),
          );
          await both(sql("ALTER TABLE", table, "ADD COLUMN", "m", name, "DEFAULT", other));
        }
        if (chance(0.4)) {
          const index = quoted(`i${String(at)}${some(2)}`);
          await both(sql("CREATE INDEX", index, "ON", `${table}(${column})`));
          if (chance(0.5)) await both(sql("DROP", "INDEX", index));
        }
        if (chance(0.3)) {
          await both(sql("ALTER TABLE", table, "RENAME COLUMN", added, "TO", quoted(some(3))));
        }
        if (!generated && chance(0.6)) {
          // Not PostgreSQL's trigger language: what it writes is the text itself.
          reach.reach("trigger body");
          const log = `log${String(at)}`,
            name = quoted(`r${String(at)}${some(1)}`);
          await db.execute(`CREATE TABLE ${log}(id INTEGER PRIMARY KEY, v TEXT)`);
          await db.execute(
            sql(
              "CREATE TRIGGER",
              name,
              "AFTER INSERT ON",
              table,
              "FOR EACH ROW BEGIN",
              `INSERT INTO ${log} VALUES (new.id, ${lit});`,
              `UPDATE ${log} SET v = v || ${lit} WHERE id = new.id;`,
              "END",
            ),
          );
          const written = await both(sql("INSERT INTO", `${table}(id)`, "VALUES (5)"));
          expect((await db.query(`SELECT v FROM ${log} WHERE id = 5`)).rows()).toEqual(
            written === "ok" ? [{ v: value + value }] : [],
          );
          if (chance(0.5)) await db.execute(sql("DROP", "TRIGGER", name, "ON", table));
        }
      }
      for (const read of reads) await same(read);
      await db.close();
      db = await MinnowDatabase.open({ backend });
      for (const read of reads) await same(read);
      for (const read of reads) {
        const table = /^SELECT \* FROM ("t.*") ORDER BY id$/su.exec(read)?.[1];
        if (table !== undefined && (await both(`INSERT INTO ${table}(id) VALUES (6)`)) === "ok")
          await same(read);
      }
      expect(await db.checkIntegrity()).toMatchObject({ ok: true });
    } finally {
      await db.close();
    }
  });
