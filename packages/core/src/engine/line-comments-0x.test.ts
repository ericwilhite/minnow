/**
 * 0.x keeps its reading of a `--` comment: to a line feed only, as 8657a003 read it (user ruling on
 * #96: the carriage-return rule is next/'s alone). 0.x stores the text of views, CHECK
 * constraints, generated columns, defaults and trigger statements and compiles it again on open;
 * read with the new rule, a view written by an earlier 0.x returns other rows or stops compiling,
 * stored rows break their CHECK, generated values change, and a trigger can fail every write to
 * its table (the review of #96, P2-B).
 *
 * line-comments-0x.fixture.json was frozen from 8657a003's engine (minnow-plan r2-96/freeze.mts):
 * the script's answers, a snapshot of the database it wrote, the answers after reopening that
 * store, and answers to query shapes. This build must give each of them.
 */
import { describe, expect, it } from "vitest";
import { MemoryBlockStore } from "../storage/index.js";
import { MinnowDatabase } from "./database.js";
import frozen from "./line-comments-0x.fixture.json" with { type: "json" };

async function run(db: MinnowDatabase, sql: string): Promise<string> {
  try {
    if (/^\s*SELECT/iu.test(sql)) return JSON.stringify((await db.query(sql)).rows);
    await db.execute(sql);
    return "ok";
  } catch (error) {
    return `error: ${error instanceof Error ? (error.message.split("\n")[0] ?? "") : String(error)}`;
  }
}

describe("0.x line comments end at a line feed only", () => {
  it("reopens a store 8657a003 wrote and reads its stored texts as it did", async () => {
    const store = new MemoryBlockStore();
    const importer = new MinnowDatabase(store);
    await importer.importSnapshot(Uint8Array.from(atob(frozen.snapshot), (c) => c.charCodeAt(0)));
    await importer.close();
    const reopened = new MinnowDatabase(store);
    const answers: Array<[string, string]> = [];
    for (const [sql] of frozen.after) answers.push([sql ?? "", await run(reopened, sql ?? "")]);
    await reopened.close();
    expect(answers).toEqual(frozen.after);
  });

  it("answers the script and the query shapes as 8657a003 did", async () => {
    const database = new MinnowDatabase(new MemoryBlockStore());
    const answers: Array<[string, string]> = [];
    for (const [sql] of [...frozen.setup, ...frozen.queries])
      answers.push([sql ?? "", await run(database, sql ?? "")]);
    await database.close();
    expect(answers).toEqual([...frozen.setup, ...frozen.queries]);
  });
});
