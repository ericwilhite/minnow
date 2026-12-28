/**
 * Key types, and every documented way to name a key in SQL: comparison forms, and places in a
 * statement. Each comparison knows SQL's answer for it, so NULLs and NOT are checked too.
 */
import type { Param } from "../owner/api.js";
import { equal, type Key, type Row, sure } from "./mutable-keys-model.test-support.js";

/** A column type whose values stand for the small numbers of the model. */
export interface Kind {
  readonly name: string;
  readonly sql: string;
  /** As a query returns it. */
  readonly js: (n: number) => Param;
  readonly literal: (n: number) => string;
  /** The amount that `column + step` moves by one, where the type has that. */
  readonly step?: string;
}

const pad = (n: number, digits: number): string => String(n).padStart(digits, "0");
const uuid = (n: number): string => `6f1c0000-0000-4000-8000-${pad(n + 5000, 12)}`;
const day = (n: number): string =>
  new Date(Date.UTC(2024, 5, 1) + n * 86_400_000).toISOString().slice(0, 10);
const money = (n: number): string => (n * 1.25).toFixed(2);
/** No double holds one of these. */
const BIG = 9_007_199_254_740_993n;
const big = (n: number): bigint => BigInt(n) * BIG;
const text = (n: number): string => (n < 0 ? `o:${String(-n)}` : `Key ${String(n)}`);

export const KINDS = {
  integer: { name: "integer", sql: "INTEGER", js: (n) => n, literal: String, step: "1" },
  bigint: {
    name: "bigint",
    sql: "BIGINT",
    js: big,
    literal: (n) => String(big(n)),
    step: String(BIG),
  },
  text: { name: "text", sql: "TEXT", js: text, literal: (n) => `'${text(n)}'` },
  uuid: { name: "uuid", sql: "UUID", js: uuid, literal: (n) => `'${uuid(n)}'` },
  date: { name: "date", sql: "DATE", js: day, literal: (n) => `DATE '${day(n)}'`, step: "1" },
  numeric: { name: "numeric", sql: "NUMERIC(12, 2)", js: money, literal: money, step: "1.25" },
} as const satisfies Record<string, Kind>;

const LOWEST = -400;
const HIGHEST = 900;
const numbers = new Map<string, ReadonlyMap<Param, number>>();
/** The model's number for a value the engine returned. */
export function numberOf(kind: Kind, value: unknown): number | null {
  if (value === null) return null;
  let all = numbers.get(kind.name);
  if (all === undefined) {
    all = new Map(
      Array.from({ length: HIGHEST - LOWEST }, (_, at) => [kind.js(at + LOWEST), at + LOWEST]),
    );
    numbers.set(kind.name, all);
  }
  const n = all.get(value as Param);
  if (n === undefined)
    throw new Error(
      `${typeof value} ${JSON.stringify(value, (_, one: unknown) => (typeof one === "bigint" ? String(one) : one))} is no ${kind.name} key`,
    );
  return n;
}

/** Two constants of a comparison, each as SQL text per column, and both as one array parameter. */
export interface Constants {
  readonly a: readonly string[];
  readonly b: readonly string[];
  /** `[b, a]` as an array; only for keys of one column. */
  readonly list: string;
}
export interface Form {
  readonly name: string;
  readonly sql: (columns: readonly string[], constants: Constants) => string;
  /** The answer, from the answers to `= a` and `= b`. */
  readonly holds: (a: boolean | null, b: boolean | null) => boolean | null;
  /** Can name several rows. */
  readonly wide?: true;
}

const not = (a: boolean | null): boolean | null => (a === null ? null : !a);
const either = (a: boolean | null, b: boolean | null): boolean | null =>
  a === true || b === true ? true : a === null || b === null ? null : false;
const both = (a: boolean | null, b: boolean | null): boolean | null => not(either(not(a), not(b)));

const one = (columns: readonly string[]): string => sure(columns[0]);
const first = (constant: readonly string[]): string => sure(constant[0]);

export const SINGLE: readonly Form[] = [
  { name: "=", sql: (c, { a }) => `${one(c)} = ${first(a)}`, holds: (a) => a },
  { name: "= turned", sql: (c, { a }) => `${first(a)} = ${one(c)}`, holds: (a) => a },
  { name: "IN", sql: (c, { a, b }) => `${one(c)} IN (${first(b)}, ${first(a)})`, holds: either },
  { name: "= ANY", sql: (c, { list }) => `${one(c)} = ANY(${list})`, holds: either },
  {
    name: "= OR =",
    sql: (c, { a, b }) => `${one(c)} = ${first(a)} OR ${one(c)} = ${first(b)}`,
    holds: either,
  },
  {
    name: "IS NOT DISTINCT FROM",
    sql: (c, { a }) => `${one(c)} IS NOT DISTINCT FROM ${first(a)}`,
    holds: (a) => a === true,
  },
  { name: "<>", sql: (c, { a }) => `${one(c)} <> ${first(a)}`, holds: not, wide: true },
  {
    name: "NOT IN",
    sql: (c, { a, b }) => `${one(c)} NOT IN (${first(a)}, ${first(b)})`,
    holds: (a, b) => not(either(a, b)),
    wide: true,
  },
  {
    name: "<> ALL",
    sql: (c, { list }) => `${one(c)} <> ALL(${list})`,
    holds: (a, b) => not(either(a, b)),
    wide: true,
  },
  {
    name: "IS DISTINCT FROM",
    sql: (c, { a }) => `${one(c)} IS DISTINCT FROM ${first(a)}`,
    holds: (a) => a !== true,
    wide: true,
  },
  { name: "NOT =", sql: (c, { a }) => `NOT (${one(c)} = ${first(a)})`, holds: not, wide: true },
  {
    name: "NOT (= OR =)",
    sql: (c, { a, b }) => `NOT (${one(c)} = ${first(a)} OR ${one(c)} = ${first(b)})`,
    holds: (a, b) => not(either(a, b)),
    wide: true,
  },
  {
    name: "= IS NOT TRUE",
    sql: (c, { a }) => `(${one(c)} = ${first(a)}) IS NOT TRUE`,
    holds: (a) => a !== true,
    wide: true,
  },
  {
    name: "= IS NULL",
    sql: (c, { a }) => `(${one(c)} = ${first(a)}) IS NULL`,
    holds: (a) => a === null,
    wide: true,
  },
  {
    name: "= AND <>",
    sql: (c, { a, b }) => `${one(c)} = ${first(a)} AND ${one(c)} <> ${first(b)}`,
    holds: (a, b) => both(a, not(b)),
  },
];

const pinned = (columns: readonly string[], constant: readonly string[], operator = "="): string =>
  columns.map((column, at) => `${column} ${operator} ${sure(constant[at])}`).join(" AND ");
const tuple = (parts: readonly string[]): string => `(${parts.join(", ")})`;

export const COMPOSITE: readonly Form[] = [
  { name: "= AND =", sql: (c, { a }) => pinned(c, a), holds: (a) => a },
  { name: "tuple =", sql: (c, { a }) => `${tuple(c)} = ${tuple(a)}`, holds: (a) => a },
  {
    name: "tuple IN",
    sql: (c, { a, b }) => `${tuple(c)} IN (${tuple(b)}, ${tuple(a)})`,
    holds: either,
  },
  {
    name: "pinned OR pinned",
    sql: (c, { a, b }) => `(${pinned(c, a)}) OR (${pinned(c, b)})`,
    holds: either,
  },
  {
    name: "pinned IS NOT DISTINCT FROM",
    sql: (c, { a }) => pinned(c, a, "IS NOT DISTINCT FROM"),
    holds: (a) => a === true,
  },
  {
    name: "tuple <>",
    sql: (c, { a }) => `${tuple(c)} <> ${tuple(a)}`,
    holds: not,
    wide: true,
  },
  {
    name: "tuple NOT IN",
    sql: (c, { a, b }) => `${tuple(c)} NOT IN (${tuple(a)}, ${tuple(b)})`,
    holds: (a, b) => not(either(a, b)),
    wide: true,
  },
  { name: "NOT pinned", sql: (c, { a }) => `NOT (${pinned(c, a)})`, holds: not, wide: true },
  {
    name: "pinned IS NOT TRUE",
    sql: (c, { a }) => `(${pinned(c, a)}) IS NOT TRUE`,
    holds: (a) => a !== true,
    wide: true,
  },
];

export const formsFor = (columns: readonly string[]): readonly Form[] =>
  columns.length === 1 ? SINGLE : COMPOSITE;

/** The rows for which `form` holds. `a` and `b` are what its constants stand for. */
export const holding = (
  rows: readonly Row[],
  columns: readonly string[],
  form: Form,
  a: Key,
  b: Key,
): Row[] =>
  rows.filter((row) => form.holds(equal(row, columns, a), equal(row, columns, b)) === true);

/** Where a comparison stands. Every place answers the `n` of the rows for which it holds. */
export const PLACES: Readonly<
  Record<
    string,
    (table: string, columns: readonly string[], test: (c: readonly string[]) => string) => string
  >
> = {
  WHERE: (t, c, test) => `SELECT n FROM ${t} WHERE ${test(c)}`,
  "derived table": (t, c, test) =>
    `SELECT n FROM (SELECT n, ${named(c)} FROM ${t}) AS d WHERE ${test(c.map(alias))}`,
  CTE: (t, c, test) =>
    `WITH d AS (SELECT n, ${named(c)} FROM ${t}) SELECT n FROM d WHERE ${test(c.map(alias))}`,
  view: (t, c, test) => `SELECT n FROM seen_${t} WHERE ${test(c.map((one) => `seen_${one}`))}`,
  "view over a constant": (t, c, test) =>
    `SELECT d.n FROM (SELECT 1 AS o) AS s JOIN seen_${t} AS d ON ${test(c.map((one) => `d.seen_${one}`))}`,
  "join ON": (t, c, test) =>
    `SELECT x.n FROM (SELECT 1 AS o) AS s JOIN ${t} AS x ON ${test(c.map((one) => `x.${one}`))}`,
  "self join": (t, c, test) =>
    `SELECT x.n FROM ${t} AS x JOIN ${t} AS y ON x.n = y.n WHERE ${test(c.map((one) => `y.${one}`))}`,
  "IN subquery": (t, c, test) =>
    `SELECT n FROM ${t} WHERE n IN (SELECT n FROM ${t} WHERE ${test(c)})`,
  EXISTS: (t, c, test) =>
    `SELECT n FROM ${t} AS x WHERE EXISTS (SELECT 1 FROM ${t} AS y WHERE y.n = x.n AND (${test(c.map((one) => `y.${one}`))}))`,
  HAVING: (t, c, test) => `SELECT n FROM ${t} GROUP BY n, ${c.join(", ")} HAVING ${test(c)}`,
  FILTER: (t, c, test) =>
    `SELECT n FROM (SELECT n, count(*) FILTER (WHERE ${test(c)}) AS found FROM ${t} GROUP BY n) AS d WHERE found > 0`,
  "CASE in WHERE": (t, c, test) =>
    `SELECT n FROM ${t} WHERE CASE WHEN ${test(c)} THEN TRUE ELSE FALSE END`,
  "UNION ALL": (t, c, test) =>
    `SELECT n FROM ${t} WHERE ${test(c)} UNION ALL SELECT n FROM ${t} WHERE n < 0`,
};
const alias = (column: string): string => `as_${column}`;
const named = (columns: readonly string[]): string =>
  columns.map((column) => `${column} AS ${alias(column)}`).join(", ");
