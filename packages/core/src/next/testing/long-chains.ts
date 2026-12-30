/**
 * Statements with thousands of terms, arms or levels, and what each answers over `t` as
 * subquery-queries-pglite.test.ts fills it: its rows, or 54001 where PostgreSQL's own stack limit
 * is met too. long-chains.child.ts runs them again on a small stack.
 */
interface Chain {
  readonly terms: number;
  readonly sql: (terms: number) => string;
  readonly expected: (terms: number) => unknown;
}

const join = (count: number, separator: string, term: (at: number) => string): string =>
  Array.from({ length: count }, (_, at) => term(at)).join(separator);
/** A condition no index and no list can answer: its terms read two columns by turns. */
const mixed = (at: number) => (at % 2 === 0 ? `a > ${String(at + 3)}` : `k < ${String(-at)}`);
const TOO_DEEP = "54001";
const TERMS = 10_000;
const ARMS = 1_000;

const chain = (
  terms: number,
  sql: (terms: number) => string,
  expected: (terms: number) => unknown,
): Chain => ({ terms, sql, expected });

export const CHAINS: Readonly<Record<string, Chain>> = {
  "OR of one column": chain(
    TERMS,
    (n) => `SELECT count(*) FROM t WHERE ${join(n, " OR ", (at) => `a = ${String(at)}`)}`,
    () => [[4]],
  ),
  "OR of two columns": chain(
    TERMS,
    (n) => `SELECT id FROM t WHERE ${join(n, " OR ", mixed)} ORDER BY id`,
    () => [[4], [9]],
  ),
  "OR in the select list": chain(
    TERMS,
    (n) => `SELECT id, ${join(n, " OR ", mixed)} FROM t ORDER BY id`,
    () => [
      [1, false],
      [2, null],
      [3, null],
      [4, true],
      [9, true],
    ],
  ),
  "AND of two columns": chain(
    TERMS,
    (n) =>
      `SELECT id FROM t WHERE ${join(n, " AND ", (at) => (at % 2 === 0 ? `a < ${String(at + 9)}` : `k <> ${String(-at)}`))}`,
    () => [[1], [4]],
  ),
  "+": chain(
    TERMS,
    (n) => `SELECT ${join(n, " + ", () => "a")} FROM t WHERE id < 4 ORDER BY id`,
    (n) => [[n], [2 * n], [null]],
  ),
  "- of constants": chain(
    TERMS,
    (n) => `SELECT ${join(n, " - ", () => "1")}`,
    (n) => [[2 - n]],
  ),
  "||": chain(
    TERMS,
    (n) =>
      `SELECT length(${join(n, " || ", (at) => (at === 0 ? "a::text" : "'ab'"))}) FROM t WHERE id = 1`,
    (n) => [[2 * n - 1]],
  ),
  "+ in GROUP BY and HAVING": chain(
    TERMS,
    (n) =>
      `SELECT count(*) FROM t GROUP BY ${join(n, " + ", () => "a")} HAVING ${join(n, " OR ", (at) => `count(*) = ${String(at + 1)}`)}`,
    () => [[1], [1], [1], [1], [1]],
  ),
  "CASE branches": chain(
    TERMS,
    (n) =>
      `SELECT CASE ${join(n, " ", (at) => `WHEN a = ${String(at)} THEN ${String(at * 2)}`)} END FROM t WHERE id = 9`,
    () => [[18]],
  ),
  "unnamed results": chain(
    TERMS,
    (n) => `SELECT ${join(n, ", ", (at) => `a + ${String(at)}`)} FROM t WHERE id = 1`,
    (n) => [Array.from({ length: n }, (_, at) => at + 1)],
  ),
  "IN (VALUES)": chain(
    TERMS,
    (n) => `SELECT count(*) FROM t WHERE a IN (VALUES ${join(n, ", ", (at) => `(${String(at)})`)})`,
    () => [[4]],
  ),
  "UNION ALL": chain(
    ARMS,
    (n) =>
      `SELECT count(*) FROM (${join(n, " UNION ALL ", (at) => `SELECT ${String(at)} AS v`)}) q`,
    (n) => [[n]],
  ),
  UNION: chain(
    ARMS,
    (n) => `${join(n, " UNION ", (at) => `SELECT ${String(at % 3)}`)} ORDER BY 1`,
    () => [[0], [1], [2]],
  ),
  EXCEPT: chain(
    ARMS,
    (n) => join(n, " EXCEPT ", (at) => `SELECT ${String(at)}`),
    () => [[0]],
  ),
  "IN (UNION ALL)": chain(
    ARMS,
    (n) =>
      `SELECT count(*) FROM t WHERE a IN (${join(n, " UNION ALL ", (at) => `SELECT ${String(at)}`)})`,
    () => [[4]],
  ),
  "nested parentheses": chain(
    TERMS,
    (n) => `SELECT ${"(".repeat(n)}1${")".repeat(n)}`,
    () => TOO_DEEP,
  ),
  "nested NOT": chain(
    TERMS,
    (n) => `SELECT ${"NOT ".repeat(n)}true`,
    () => TOO_DEEP,
  ),
  "nested subqueries": chain(
    TERMS,
    (n) => `SELECT ${"(SELECT ".repeat(n)}1${")".repeat(n)}`,
    () => TOO_DEEP,
  ),
  "nested calls": chain(
    TERMS,
    (n) => `SELECT ${"coalesce(a, ".repeat(n)}1${")".repeat(n)} FROM t`,
    () => TOO_DEEP,
  ),
};
