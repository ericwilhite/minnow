// Bracketed comments nest, as in PostgreSQL: an inner opening needs its own closing before the
// outer one ends. A `--` comment ends at a line feed or a carriage return (scan.l: `newline
// [\n\r]`; it ended at a line feed only, so `-- c\rAND 1 = 2` hid the condition). Every shape runs
// in PGlite and in the engine: both return the same rows, or both fail.
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MemoryBlockStore } from "../storage/index.js";
import { MinnowDatabase } from "./database.js";

let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
});

const SHAPES = [
  "SELECT 1 /* a */ AS x",
  "SELECT 1 /* a /* b */ c */ AS x",
  "SELECT 1 /* a /* b /* c */ d */ e */ AS x",
  "SELECT /* outer /* inner */ still outer */ 2 AS x",
  "SELECT '/* not a comment */' AS x",
  'SELECT 1 AS "/* x */"',
  "SELECT 1 /* a /* b */ AS x",
  "SELECT 1 /* a */ */ AS x",
  "SELECT 1 /**/ AS x",
  "SELECT 1 /* -- inside */ AS x",
  "SELECT 1 -- /* line\n AS x",
  "SELECT 1 /* a */ AS x /* trailing /* nested */ */",
];

// The carriage return ends the comment alone, before a line feed, or as its last character.
const LINE_SHAPES = [
  "SELECT 1 AS x WHERE 1 = 1 -- c\rAND 1 = 2",
  "SELECT 1 AS x WHERE 1 = 1 -- c\r\nAND 1 = 2",
  "SELECT 1 AS x WHERE 1 = 1 -- c\nAND 1 = 2",
  "SELECT 1 -- c\r AS x",
  "SELECT 1 AS x -- c\r",
  "SELECT 1 -- a\r-- b\n AS x",
  "SELECT 1 -- a /* b\r AS x",
  "SELECT '-- c\r' AS x",
];

/** Runs each shape in both; returns how many PostgreSQL refused. */
async function compare(shapes: readonly string[]): Promise<number> {
  const database = new MinnowDatabase(new MemoryBlockStore());
  const outcome = async (run: () => Promise<unknown[]>): Promise<string> => {
    try {
      return JSON.stringify(await run());
    } catch {
      return "error";
    }
  };
  const mismatches: string[] = [];
  let failed = 0;
  for (const sql of shapes) {
    const expected = await outcome(async () => (await pg.query(sql)).rows);
    if (expected === "error") failed += 1;
    const actual = await outcome(async () => (await database.query(sql)).rows);
    if (actual !== expected)
      mismatches.push(`${JSON.stringify(sql)}\n  pglite: ${expected}\n  minnow: ${actual}`);
  }
  await database.close();
  expect(mismatches.join("\n")).toBe("");
  return failed;
}

describe("bracketed comments", () => {
  it("nest exactly as PostgreSQL", async () => {
    expect(await compare(SHAPES)).toBeGreaterThan(0);
  });
});

describe("line comments", () => {
  it("end at a line feed or a carriage return, as in PostgreSQL", async () => {
    await compare(LINE_SHAPES);
  });
});
