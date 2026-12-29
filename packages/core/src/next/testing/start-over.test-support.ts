/**
 * Statements whose inner plans (scalar and `IN` subqueries, repeated parts, CTEs) find no memory
 * beside the plan that reads them, under a small cap (exec/run.ts `InnerPlanRefused`).
 */
import fc from "fast-check";

export const startingOverTables = [
  "CREATE TABLE a(id INTEGER PRIMARY KEY,k INTEGER,s TEXT,w TEXT)",
  "CREATE TABLE b(id INTEGER PRIMARY KEY,k INTEGER,s TEXT,w TEXT)",
  "INSERT INTO a SELECT g,(g*7)%23,'a'||(g%13),repeat('x',g%90) FROM generate_series(1,400) s(g)",
  "INSERT INTO b SELECT g,(g*5)%19,'a'||(g%11),repeat('y',g%70) FROM generate_series(1,300) s(g)",
];

const table = fc.constantFrom("a", "b");
/** One value, or a set of them, from an inner plan of `depth` more. */
const inner = (depth: number): fc.Arbitrary<string> => {
  const from = fc.oneof(
    { weight: 2, arbitrary: table },
    {
      weight: 1,
      arbitrary: fc
        .tuple(table, table)
        .map(([l, r]) => `(SELECT l.id,l.k,r.w,l.s FROM ${l} l JOIN ${r} r ON l.k=r.k)`),
    },
  );
  const plain = fc
    .tuple(from, fc.constantFrom("max(k)", "count(DISTINCT s)::int", "min(length(w))"))
    .map(([rows, value]) => `(SELECT ${value} FROM ${rows} q)`);
  return depth === 0
    ? plain
    : fc.oneof(
        plain,
        fc
          .tuple(from, inner(depth - 1))
          .map(([rows, value]) => `(SELECT max(k) FROM ${rows} q WHERE k<>${value})`),
      );
};
/** Terms of a statement over `m`, the rows two of its parts share, and `x`, a table. */
const term = fc.oneof(
  inner(1).map((value) => ({ kind: "scalar" as const, shown: value, where: "" })),
  inner(0).map((value) => ({ kind: "scalar" as const, shown: "1", where: `x.k<>${value}` })),
  table.map((of) => ({
    kind: "set" as const,
    shown: "2",
    where: `x.k NOT IN (SELECT k FROM ${of} WHERE id<4)`,
  })),
  fc.constantFrom("max(v)", "min(v)", "count(*)::int").map((value) => ({
    kind: "shared" as const,
    shown: `(SELECT ${value} FROM m)`,
    where: "",
  })),
  fc.constant({ kind: "shared" as const, shown: "3", where: "x.k IN (SELECT k FROM m)" }),
);
/** Bytes of the statement's parameter. */
const PARAMETERS = [1, 100_000, 900_000, 3_000_000] as const;
export const startingOverStatement = fc
  .record({
    joins: fc.array(fc.record({ of: table, computed: fc.boolean() }), { maxLength: 6 }),
    terms: fc.array(term, { minLength: 2, maxLength: 5 }),
    body: fc.constantFrom(
      "SELECT k,count(*)::int v FROM a GROUP BY k",
      "SELECT k,row_number() OVER (ORDER BY id)::int v FROM b",
      "SELECT DISTINCT a.k,b.k v FROM a JOIN b ON a.s=b.s",
      "SELECT k,string_agg(w,'' ORDER BY id) v FROM a GROUP BY k",
    ),
    joined: fc.boolean(),
    parameter: fc.constantFrom(...PARAMETERS),
    order: fc.boolean(),
    /** The room its caller wants, and which fourth of the caps it is tried at. */
    roomMib: fc.constantFrom(1, 4, 12, 40),
    fourth: fc.nat({ max: 3 }),
  })
  .map(({ joins, terms, body, joined, parameter, order, roomMib, fourth }) => ({
    roomMib,
    fourth,
    kinds: new Set(terms.map(({ kind }) => kind)),
    joined,
    parameter,
    computed: joins.some(({ computed }) => computed),
    sql:
      `WITH m AS (${body}) SELECT x.id,${terms.map(({ shown }, k) => `${shown} o${String(k)}`).join(",")} FROM a x` +
      joins
        .map(({ of, computed }, k) => {
          const j = `j${String(k)}`;
          return computed
            ? ` JOIN (SELECT id,s||k c FROM ${of}) ${j} ON ${j}.id=x.id AND ${j}.c<>x.w`
            : ` JOIN ${of} ${j} ON ${j}.id=x.id`;
        })
        .join("") +
      (joined ? " JOIN m ON m.k=x.k" : "") +
      ` WHERE ${["x.id%3=0", "x.w<>$1::text", ...terms.map(({ where }) => where).filter((where) => where !== "")].join(" AND ")}` +
      (order ? ' ORDER BY x.w COLLATE "C",x.id' : ""),
  }));
export const bag = (rows: readonly unknown[]): string[] =>
  rows.map((row) => JSON.stringify(row)).sort();
