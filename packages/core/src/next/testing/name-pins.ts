/**
 * Statements for name-pins-pglite.test.ts, by the rule they are about. Each one gave other rows
 * than PostgreSQL's or was refused: before its rule was fixed, or with a wrong form of the fix.
 */
export type Pin = string | readonly [sql: string, parameters: readonly number[]];

/** The tables, and the rows each statement finds. */
export const PIN_TABLES: readonly string[] = [
  "CREATE TABLE p (id INT PRIMARY KEY, a INT, k INT)",
  "CREATE TABLE e (id INT PRIMARY KEY, k INT, v INT)",
  "CREATE TABLE q (id INT PRIMARY KEY, k INT)",
  'CREATE VIEW v AS SELECT id, k AS "ID", v AS "V" FROM e',
  'CREATE TABLE "t.u" (id INT PRIMARY KEY, "k.l" INT, m INT, CHECK ("t.u".m > 0))',
  'CREATE VIEW "v.w" AS SELECT "t.u"."k.l", "t.u".id AS "i.d" FROM "t.u"',
  'CREATE INDEX i1 ON "t.u" ("k.l")',
];
export const PIN_ROWS: readonly string[] = [
  "INSERT INTO p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4),(5,50,1),(6,60,NULL),(7,NULL,5)",
  "INSERT INTO e VALUES (1,1,5),(2,1,15),(3,2,25),(4,0,99),(5,NULL,35),(6,3,NULL),(7,2,25)",
  "INSERT INTO q VALUES (1,1),(2,2),(3,2),(4,NULL)",
];

export const NAME_PINS: Readonly<Record<string, readonly Pin[]>> = {
  "a bound of VALUES and of a constant row": [
    ["VALUES (1),(2) LIMIT $1", [1]],
    ["VALUES (1),(2) OFFSET $1", [1]],
    ["VALUES (1) LIMIT $1", [0]],
    ["SELECT 1 LIMIT $1 UNION SELECT 2", [0]],
    "SELECT 1 OFFSET 1 UNION SELECT 2",
    ["SELECT * FROM (VALUES (1),(2) LIMIT $1) x", [1]],
    ["WITH c AS (VALUES (1),(2) LIMIT $1) SELECT * FROM c", [1]],
  ],
};
