/** PostgreSQL CTAS grammar; long inactive SELECT literals must not enter CTAS matching. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach } from "../../testing/reach.js";
import { StorageCore } from "./storage-core.js";

it.each(seedsFor("next-ctas-data-clause", [0xb4e9, 0xb4ea]))(
  "classifies CTAS clauses against PostgreSQL (seed %i)",
  async (seed) => {
    const pg = new PGlite(),
      core = await new StorageCore().open();
    const reach = createReach("CTAS classification", [
      "WITH DATA",
      "WITH NO DATA",
      "quoted AS",
      "default AS",
      "column AS",
      "comment AS",
      "not CTAS",
      "case",
      "semicolon",
      "PG exact",
    ]);
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.boolean(),
          fc.boolean(),
          fc.integer({ min: 0, max: 4 }),
          fc.boolean(),
          fc.boolean(),
          async (ctas, noData, kind, lower, semicolon) => {
            reach.beginHistory();
            const name = kind === 0 ? '"copy AS label"' : "copy";
            let sql = ctas
              ? `CREATE TABLE ${name} AS SELECT 1 AS v WITH ${noData ? "NO " : ""}DATA`
              : kind === 0
                ? 'CREATE TABLE "copy AS label" (v integer) WITH NO DATA'
                : kind === 1
                  ? "CREATE TABLE copy(v text DEFAULT 'AS') WITH NO DATA"
                  : kind === 2
                    ? 'CREATE TABLE copy("AS" integer) WITH NO DATA'
                    : kind === 3
                      ? "CREATE TABLE copy(v integer) WITH DATA"
                      : "CREATE TABLE copy(v integer /* AS */) WITH NO DATA";
            if (lower) {
              sql = sql.replace(/CREATE TABLE|SELECT|WITH|NO|DATA|AS|DEFAULT/gu, (word) =>
                word.toLowerCase(),
              );
              reach.reach("case");
            }
            if (semicolon) {
              sql += " ; \n";
              reach.reach("semicolon");
            }
            await pg.exec(
              'DROP TABLE IF EXISTS copy;DROP TABLE IF EXISTS "copy AS label";DROP TABLE IF EXISTS "copy as label"',
            );
            let state: unknown;
            try {
              await pg.exec(sql);
            } catch (error) {
              state = (error as { code: unknown }).code;
            }
            if (ctas) {
              expect(state).toBeUndefined();
              const result = core.lowerer.lower(sql, core.context());
              expect(result.kind).toBe("ddl");
              if (result.kind !== "ddl") throw new Error("Expected CTAS DDL");
              expect(result.followUp === null).toBe(noData);
              reach.reach(noData ? "WITH NO DATA" : "WITH DATA");
            } else {
              expect(state).toBe("42601");
              // AS inside a name, literal or comment does not make a CTAS: the parser refuses the
              // CTAS-only clause after a plain CREATE TABLE.
              let actual: unknown;
              try {
                core.lowerer.lower(sql, core.context());
              } catch (error) {
                actual = error;
              }
              expect(actual).toMatchObject({ sqlState: state });
              reach.reach("not CTAS");
              if (kind === 0) reach.reach("quoted AS");
              if (kind === 1) reach.reach("default AS");
              if (kind === 2) reach.reach("column AS");
              if (kind === 4) reach.reach("comment AS");
            }
            reach.reach("PG exact");
          },
        ),
        {
          seed,
          numRuns: 16,
          examples: [
            [false, true, 0, false, false],
            [false, true, 1, false, true],
            [false, true, 2, false, false],
            [false, true, 4, false, false],
            [true, false, 3, true, true],
            [true, true, 0, false, false],
          ],
        },
      );
      reach.assertReached();
    } finally {
      await pg.close();
      await core.close();
    }
  },
  30000,
);

it.each(seedsFor("next-ctas-scanner-budget", [0xb4eb, 0xb4ec]))(
  "reads WITH [NO] DATA from the parsed statement, past long padding and AS in names (seed %i)",
  async (seed) => {
    const core = await new StorageCore().open();
    const reach = createReach("CTAS clause from the parser", [
      "spaces",
      "tabs",
      "no clause",
      "NO DATA",
      "DATA",
      "qualified header",
      "column header",
      "nested comment header",
    ]);
    try {
      fc.assert(
        fc.property(
          fc.integer({ min: 1, max: 1024 }),
          fc.boolean(),
          fc.boolean(),
          fc.boolean(),
          fc.integer({ min: 0, max: 3 }),
          (length, noData, clause, tabs, headerShape) => {
            reach.beginHistory();
            const pad = (tabs ? "\t" : " ").repeat(length);
            const header =
              headerShape === 1
                ? `"s${pad}.AS"."t""AS"`
                : headerShape === 2
                  ? `copy ("a${pad}(,)", "b""AS")`
                  : headerShape === 3
                    ? `/*${"/*".repeat(length)} AS ${"*/".repeat(length)}*/ copy`
                    : "copy";
            const sql = `CREATE TABLE ${header} AS SELECT '${pad}AS WITH NO DATA' AS v${clause ? `${pad}WITH${pad}${noData ? `NO${pad}` : ""}DATA` : ""}${pad};${pad}`;
            let lowered: ReturnType<typeof core.lowerer.lower> | null = null;
            try {
              lowered = core.lowerer.lower(sql, core.context());
            } catch (error) {
              // A qualified name or a column list is refused (one namespace; no CTAS column
              // list yet), never misread.
              expect(headerShape === 1 || headerShape === 2, String(error)).toBe(true);
            }
            if (lowered !== null) {
              expect(lowered.kind).toBe("ddl");
              if (lowered.kind === "ddl")
                expect(lowered.followUp === null, sql.slice(0, 80)).toBe(clause && noData);
            }
            reach.reach(tabs ? "tabs" : "spaces");
            reach.reach(clause ? (noData ? "NO DATA" : "DATA") : "no clause");
            if (headerShape === 1) reach.reach("qualified header");
            if (headerShape === 2) reach.reach("column header");
            if (headerShape === 3) reach.reach("nested comment header");
          },
        ),
        {
          seed,
          numRuns: 16,
          examples: [
            [1024, true, true, false, 0],
            [1024, false, true, true, 0],
            [1024, false, false, false, 0],
            [1024, true, true, false, 1],
            [1024, true, true, false, 2],
            [1024, true, true, false, 3],
          ],
        },
      );
      reach.assertReached();
    } finally {
      await core.close();
    }
  },
);
