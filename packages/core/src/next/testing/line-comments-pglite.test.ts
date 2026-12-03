/**
 * A `--` comment ends at a line feed or a carriage return in next/, as in PostgreSQL (scan.l:
 * `newline [\n\r]`), in queries and in the view, CHECK, generated-column and DEFAULT texts next/
 * stores. Each script runs in PGlite and in next/ through its client: both return the same rows
 * from its last statement, or both refuse the same statement. (0.x keeps its reading, to a line
 * feed only: engine/line-comments-0x.test.ts.)
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
});

// The carriage return ends the comment alone, before a line feed, or as its last character.
const SCRIPTS: ReadonlyArray<readonly string[]> = [
  ["SELECT 1 AS x WHERE 1 = 1 -- c\rAND 1 = 2"],
  ["SELECT 1 AS x WHERE 1 = 1 -- c\r\nAND 1 = 2"],
  ["SELECT 1 AS x WHERE 1 = 1 -- c\nAND 1 = 2"],
  ["SELECT 1 -- c\r AS x"],
  ["SELECT 1 AS x -- c\r"],
  ["SELECT 1 -- a\r-- b\n AS x"],
  ["SELECT 1 -- a /* b\r AS x"],
  ["SELECT 1 /* a -- b */ AS x"],
  ["SELECT '-- c\r' AS x"],
  // The review of #96's stored shapes (P2-B), as next/ stores and reads them.
  [
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)",
    "INSERT INTO t VALUES (1, 1), (2, 2)",
    "CREATE VIEW v AS SELECT a FROM t WHERE a = 1 -- just one\rOR a = 2",
    "SELECT a FROM v ORDER BY a",
  ],
  ["CREATE VIEW w AS SELECT 1 AS x -- note\r junk", "SELECT x FROM w"],
  [
    "CREATE TABLE c (id INTEGER PRIMARY KEY, a INTEGER CHECK (a > 0 -- positive\r AND a < 10\n))",
    "INSERT INTO c VALUES (1, 5)",
    "INSERT INTO c VALUES (2, 50)",
  ],
  [
    "CREATE TABLE c (id INTEGER PRIMARY KEY, a INTEGER CHECK (a > 0 -- positive\r AND a < 10\n))",
    "INSERT INTO c VALUES (1, 5)",
    "SELECT a FROM c",
  ],
  [
    "CREATE TABLE g (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER GENERATED ALWAYS AS (a * 2 -- doubled\r + 1\n) STORED)",
    "INSERT INTO g (id, a) VALUES (1, 1)",
    "SELECT a, b FROM g",
  ],
  [
    "CREATE TABLE d (id INTEGER PRIMARY KEY, b INTEGER DEFAULT 5 -- five\r + 1\n)",
    "INSERT INTO d (id) VALUES (1)",
    "SELECT b FROM d",
  ],
];

type Outcome = string;

async function inPg(script: readonly string[]): Promise<Outcome> {
  await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
  for (const [i, sql] of script.entries()) {
    try {
      const rows = (await pg.query(sql)).rows;
      if (i === script.length - 1) return JSON.stringify(rows);
    } catch {
      return `refused statement ${String(i + 1)}`;
    }
  }
  return "";
}

async function inNext(script: readonly string[]): Promise<Outcome> {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const [i, sql] of script.entries()) {
      try {
        const result = await db.execute(sql);
        if (i === script.length - 1) {
          const names = result.columns.map((column) => column.name);
          return JSON.stringify(
            result
              .tuples()
              .map((row) =>
                Object.fromEntries(row.map((value, k) => [names[k] ?? String(k), value])),
              ),
          );
        }
      } catch {
        return `refused statement ${String(i + 1)}`;
      }
    }
    return "";
  } finally {
    await owner.close();
  }
}

describe("line comments in next/", () => {
  it("end at a line feed or a carriage return, as in PostgreSQL", async () => {
    const mismatches: string[] = [];
    for (const script of SCRIPTS) {
      const expected = await inPg(script);
      const actual = await inNext(script);
      if (actual !== expected)
        mismatches.push(`${JSON.stringify(script)}\n  pglite: ${expected}\n  next: ${actual}`);
    }
    expect(mismatches.join("\n")).toBe("");
  });
});
