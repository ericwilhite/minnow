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
  "a LATERAL output named as a column it reads": [
    "SELECT w.id, e.id FROM q w, LATERAL (SELECT count(*) AS id FROM q e WHERE id = w.k) e",
    "SELECT w.id, l.id FROM q w, LATERAL (SELECT count(*) AS id FROM q x WHERE id = w.k) l",
    "SELECT w.id, l.id FROM q w, LATERAL (SELECT count(*) AS k FROM q x WHERE id = w.k) l(id)",
    "SELECT w.id, l.id FROM q w LEFT JOIN LATERAL (SELECT count(*) AS id FROM q x WHERE id = w.k) l ON true",
    "SELECT w.id, l.id FROM q w, LATERAL (SELECT count(*) AS id FROM (SELECT id FROM q) x WHERE id = w.k) l",
    "SELECT w.id, l.id, l.n FROM q w, LATERAL (SELECT count(*) AS id, sum(k) AS n FROM q x WHERE id = w.k) l",
    "SELECT w.id, l.id, l.n FROM q w, LATERAL (SELECT count(*) AS id, count(k) + 1 AS k FROM q x WHERE id = w.k AND k = w.id) l(id, n)",
  ],
  "a bound of VALUES and of a constant row": [
    ["VALUES (1),(2) LIMIT $1", [1]],
    ["VALUES (1),(2) OFFSET $1", [1]],
    ["VALUES (1) LIMIT $1", [0]],
    ["SELECT 1 LIMIT $1 UNION SELECT 2", [0]],
    "SELECT 1 OFFSET 1 UNION SELECT 2",
    ["SELECT * FROM (VALUES (1),(2) LIMIT $1) x", [1]],
    ["WITH c AS (VALUES (1),(2) LIMIT $1) SELECT * FROM c", [1]],
  ],
  "a condition on renamed columns": [
    "SELECT t.c FROM (SELECT id AS c, a FROM p) t WHERE EXISTS (SELECT 1 FROM e WHERE e.id = c)",
    "SELECT t.i FROM (SELECT k AS a, id AS i FROM p) t WHERE EXISTS (SELECT 1 FROM q WHERE q.id = a)",
    "SELECT t.i FROM (SELECT k AS a, id AS i FROM p) t WHERE NOT EXISTS (SELECT 1 FROM q WHERE q.id = a)",
    "SELECT t.i FROM (SELECT k AS a, id AS i FROM p) t WHERE t.i <= (SELECT count(*) FROM q WHERE q.id = a)",
    "SELECT t.i FROM (SELECT k AS a, id AS i FROM p) t WHERE t.i = (SELECT q.id FROM q WHERE q.id = a)",
    "SELECT t.i FROM (SELECT k AS a, id AS i FROM p) t WHERE t.i IN (SELECT q.id FROM q WHERE q.id = a)",
    "SELECT t.i FROM e JOIN (SELECT k AS a, id AS i FROM p) t ON e.id = t.i WHERE EXISTS (SELECT 1 FROM q WHERE q.id = a)",
    "WITH t AS (SELECT k AS a, id AS i FROM p) SELECT t.i FROM t WHERE EXISTS (SELECT 1 FROM q WHERE q.id = a)",
  ],
  "an outer column in the select list of EXISTS": [
    "DELETE FROM q WHERE EXISTS (SELECT q.k FROM (SELECT min(id) AS m FROM e) c) RETURNING id",
    "DELETE FROM q WHERE NOT EXISTS (SELECT v.id, q.k FROM v) RETURNING id",
    "SELECT p.id FROM p JOIN e ON EXISTS (SELECT e.v FROM (SELECT min(id) AS m FROM q) c)",
    "UPDATE q SET k = k WHERE EXISTS (SELECT q.k FROM (SELECT id FROM e) z) RETURNING id",
    "UPDATE q SET k = k WHERE EXISTS (SELECT q.k FROM v) RETURNING id",
  ],
  "one subquery named twice": [
    "SELECT DISTINCT ON (m) (SELECT max(v) FROM e WHERE e.k = p.k) AS m, p.id FROM p ORDER BY m, 2",
    "SELECT DISTINCT ON (1) (SELECT max(v) FROM e WHERE e.k = p.k) + 1 AS m, p.id FROM p ORDER BY 1, 2",
    "SELECT DISTINCT ON (1) (SELECT e.v FROM e WHERE e.k = p.k ORDER BY e.v LIMIT 1) AS m, p.id FROM p ORDER BY 1, 2",
    "SELECT DISTINCT ON (1) coalesce((SELECT max(v) FROM e WHERE e.k = p.k), 0) AS m, p.id FROM p ORDER BY 1, 2",
    "SELECT DISTINCT ON (1) (SELECT count(*) FROM e WHERE e.k = p.k) AS m, count(*) FROM p GROUP BY k ORDER BY 1, 2",
    "SELECT DISTINCT ON (1) (SELECT max(v) FROM e WHERE e.k = p.k) AS m, p.id FROM p JOIN q ON q.id = p.id ORDER BY 1, 2",
    "SELECT DISTINCT ON (1) (SELECT max(v) FROM e WHERE e.k = p.k) AS k, p.k AS m, p.id FROM p ORDER BY 1, 3",
    "SELECT DISTINCT ON (k) (SELECT max(v) FROM e WHERE e.k = p.k) AS k, p.id FROM p ORDER BY k, id",
    "SELECT DISTINCT ON (m) (SELECT max(v) FROM e WHERE e.k = p.k) AS m, (SELECT max(v) FROM e WHERE e.k = p.k) AS m2, p.id FROM p ORDER BY m, id",
    "SELECT DISTINCT ON (1) (SELECT max(v) FROM e WHERE e.k = p.k), (SELECT min(v) FROM e WHERE e.k = p.k), p.id FROM p ORDER BY 1, 2, 3",
    "SELECT DISTINCT ON (1) (SELECT max(v) FROM e WHERE e.k = p.k) AS m, p.id FROM p ORDER BY 1, 2",
  ],
};
