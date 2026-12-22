import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { it, expect } from "vitest";
import {
  createReach,
  LIKE_ESCAPE_OPERATORS,
  LIKE_ESCAPE_REACH,
  LIKE_ESCAPES,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";

it.each(seedsFor("next-like-sql", [0xb783, 0xb784]))(
  "SQL LIKE lowering, parameters and lazy errors seed%i",
  async (seed) => {
    const core = await new StorageCore().open(),
      pg = new PGlite();
    try {
      await pg.waitReady;
      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom("LIKE", "ILIKE", "NOT LIKE", "NOT ILIKE"),
          fc.constantFrom("Ä", "ä", "İ", "i", "Σ", "ς", "Ⓐ", "ⓐ", "😀", "a_", "a%", null),
          fc.constantFrom("_", "%", "ä", "i", "Σ", "ⓐ", "a!_", "a!%", null),
          fc.constantFrom("default", "C", "POSIX"),
          fc.boolean(),
          async (op, value, pattern, collation, parameter) => {
            const quote = (v: string | null) =>
              v === null ? "NULL::text" : `'${v.replaceAll("'", "''")}'::text`;
            const a = parameter ? "$1::text" : quote(value),
              b = parameter ? "$2::text" : quote(pattern);
            const sql = `SELECT ${a}${collation === "default" ? "" : ` COLLATE "${collation}"`} ${op} ${b} ESCAPE '!' AS x`;
            const args = parameter ? [value, pattern] : [];
            const r = await core.execute(sql, args);
            if (r.kind !== "rows" || !("batches" in r)) throw new Error("missing rows");
            expect(oracleRows(r)).toEqual((await pg.query(sql, args)).rows);
          },
        ),
        {
          seed,
          numRuns: 64,
          examples: [
            ["ILIKE", "Ä", "ä", "default", false],
            ["ILIKE", "Ä", "ä", "C", false],
            ["ILIKE", "İ", "i", "default", true],
            ["ILIKE", "ς", "Σ", "default", true],
            ["ILIKE", "Ⓐ", "ⓐ", "default", false],
            ["LIKE", null, "%", "default", true],
          ],
        },
      );
      for (const sql of [
        "SELECT CASE WHEN false THEN 'a' LIKE '%_\\' ELSE true END AS x",
        "SELECT v FROM (VALUES ('a'))t(v) WHERE false AND v LIKE '%_\\'",
      ]) {
        const r = await core.execute(sql);
        if (r.kind !== "rows" || !("batches" in r)) throw new Error("missing lazy rows");
        expect(oracleRows(r)).toEqual((await pg.query(sql)).rows);
      }
      // Lead ruling 2026-11-12: uniform constant-fold error timing is a separate issue.
      for (const [sql, state] of [
        ["SELECT 1/0 LIMIT 0", "22012"],
        ["SELECT 'a' LIKE '%_\\' AS x LIMIT 0", "22025"],
      ]) {
        if (!sql || !state) throw new Error("Missing timing witness");
        const result = await core.execute(sql);
        if (result.kind !== "rows" || !("batches" in result))
          throw new Error("Missing timing rows");
        expect(oracleRows(result)).toEqual([]);
        await expect(pg.query(sql)).rejects.toMatchObject({ code: state });
      }
    } finally {
      await core.close();
      await pg.close();
    }
  },
  60000,
);

const quoted = (value: string | null): string =>
  value === null ? "NULL" : `'${value.replaceAll("'", "''")}'`;

it.each(seedsFor("next-like-escape", [0xb785, 0xb786]))(
  "ESCAPE takes any operand, as PostgreSQL's like_escape does seed%i",
  async (seed) => {
    const core = await new StorageCore().open(),
      pg = await PGlite.create();
    const reach = createReach("LIKE ESCAPE", LIKE_ESCAPE_REACH);
    const part = fc.constantFrom("a", "B", "!", "!%", "!_", "\\", "%", "_", "é", "😀");
    const text = fc.array(part, { maxLength: 4 }).map((parts) => parts.join(""));
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.array(
            fc.tuple(
              fc.option(text, { freq: 8 }),
              fc.option(text, { freq: 8 }),
              fc.constantFrom("!", "\\", "é", "😀", "%", "", "!!", null),
            ),
            { minLength: 1, maxLength: 6 },
          ),
          fc.constantFrom("!", "a", "é", "😀", "%", "_"),
          async (rows, mark) => {
            reach.beginHistory();
            const operands: Record<(typeof LIKE_ESCAPES)[number], string> = {
              "a character": quoted(mark),
              "a computed character": `lower(${quoted(mark)}) || ''`,
              "a parameter": "$1::text",
              "a column": "e",
              "a backslash": quoted("\\"),
              nothing: "''",
              "two characters": quoted(`${mark}!`),
              NULL: "NULL",
            };
            // Every row on its own, so one row's 22025 does not hide the others' answers.
            for (const [value, pattern, escape] of rows)
              for (const operator of LIKE_ESCAPE_OPERATORS)
                for (const kind of LIKE_ESCAPES) {
                  const sql = `SELECT v ${operator} p ESCAPE ${operands[kind]} AS x
                    FROM (VALUES (${quoted(value)}::text, ${quoted(pattern)}::text, ${quoted(escape)}::text)) AS t(v, p, e)`;
                  const args = kind === "a parameter" ? [mark] : [];
                  const [actual, expected] = await Promise.all([
                    core.execute(sql, args).then(
                      (result) => {
                        if (!("batches" in result)) throw new Error("missing rows");
                        return oracleRows(result);
                      },
                      (error: unknown) => (error as { sqlState?: unknown }).sqlState,
                    ),
                    pg.query(sql, args).then(
                      (result) => result.rows,
                      (error: unknown) => (error as { code?: unknown }).code,
                    ),
                  ]);
                  expect(actual, sql).toEqual(expected);
                  reach.reach(`${operator}, ${kind}`);
                  if (expected === "22025") reach.reach("22025");
                  else if (kind === "a character" && operator === "LIKE" && pattern !== null) {
                    if (pattern.includes(`${mark}%`)) reach.reach("an escaped wildcard");
                    if (pattern.endsWith(mark)) reach.reach("a trailing escape");
                  }
                }
          },
        ),
        { seed, numRuns: 24, endOnFailure: true },
      );
      reach.assertReached();
    } finally {
      await core.close();
      await pg.close();
    }
  },
  60000,
);
