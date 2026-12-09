/**
 * Law (PostgreSQL 18, parse_target.c FigureColname / FigureColnameInternal): an output with no
 * `AS` is named by its expression's untransformed parse tree. A column reference is its last
 * field name; a function call its name as written (`trim(…)` btrim/ltrim/rtrim, the SQL value
 * functions `current_date` and the like their keyword); `NULLIF`, `COALESCE`, `GREATEST`, `LEAST`,
 * `ARRAY[…]`, `ROW(…)` and `EXISTS` their keyword; a scalar subquery its first output's name; a
 * cast its operand's good name, else the target type's name (`int4`, `int8`, `float8`, `text`…);
 * `COLLATE` and a subscript their operand's; a CASE its ELSE result's good name, else `case`.
 * Everything else, operators and constants included, is `?column?`. Under next/, Minnow used the
 * 0.x rule: `expression`, `cast`, and internal call names such as `minnow_collate`, each of them
 * a spellable name that bound in place of a user's column (DEFAULT_OUTPUT_NAMES:
 * `SELECT expression FROM (SELECT a + 1, b AS expression FROM t) s` returned `a + 1`).
 *
 * Each history draws one to three integer expressions (columns plain, qualified, quoted or in
 * parentheses; constants; signs, before a column or a column's postfix cast; `+` and `*`; casts by
 * `::` and `CAST`, to every integer type spelling; CASE with or without ELSE; COALESCE and NULLIF;
 * a correlated scalar subquery, with or without its own label, of a column or of `*`), each maybe
 * cast to text (and collated) or compared, and a typed literal, and uses them in one context: a
 * SELECT (ordered, and maybe DISTINCT ON, each of which re-projects its list over a derived
 * block), a derived table or CTE read by each unique label (and by the old internal spellings,
 * which must then be refused), a view, or UPDATE or DELETE … RETURNING (also of a signed column on
 * its own). Each statement is compared with PGlite: the output names and rows, or the SQLSTATE.
 *
 * Not drawn: what next/ refuses on its own (string functions, AT TIME ZONE, init plans, arrays),
 * a derived column read by a label that repeats (PostgreSQL's 42702; next/ reads the first:
 * REPEATED_OUTPUT_NAME_NOT_AMBIGUOUS, filed to A0), and a derived column of a scalar subquery of
 * `*` read by its label (next/ binds it as `?column?`: SCALAR_SUBQUERY_STAR_COLUMN_BINDING). A
 * RETURNING list may repeat a name, by two default names or a label written as one
 * (RETURNING_REPEATED_NAMES: next/ refused it with 42601), and may label a column unquoted in
 * mixed case, which folds to lower case (next/ kept the case: RETURNING_ALIAS_CASE_NOT_FOLDED),
 * and is compared only for items next/'s RETURNING runs: no cast to text (0A000, a variable
 * expression outside a resumable projection) and no scalar subquery (0A000, an init plan; XX000
 * for one of `*`: RETURNING_SUBQUERY_STAR_XX000).
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, NEXT_OUTPUT_NAME_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

type State = (typeof NEXT_OUTPUT_NAME_REACH)[number];
/** What a drawn output exercises: a state, or a cast or CASE, whose state PostgreSQL's name says. */
type Drawn = State | "cast" | "case";
interface Term {
  readonly sql: string;
  readonly state: Drawn;
  /** Whether its output name is a scalar subquery of `*`'s, known only once that `*` binds. */
  readonly star: boolean;
  /** The same expression with each subquery of `*` reading its column by name (a twin). */
  readonly plain: string;
}

const INT_TYPES = ["int", "integer", "int4", "bigint", "int8", "smallint", "int2"];
const term = (sql: string, state: Drawn, star = false, plain = sql): Term => ({
  sql,
  state,
  star,
  plain,
});
/** A term built from others: `f` writes it from their SQL, and its twin from their twins. */
const from = (
  parts: readonly Term[],
  f: (...sql: string[]) => string,
  state: Drawn,
  star = false,
) => term(f(...parts.map((p) => p.sql)), state, star, f(...parts.map((p) => p.plain)));

const column = fc.constantFrom(
  term("a", "a column's name"),
  term("t.b", "a column's name"),
  term('"Q"', "a column's name"),
  term("(a)", "a column's name"),
  term("((t.b))", "a column's name"),
);
const constant = fc.constantFrom(
  term("1", "?column? for an operator or constant"),
  term("7", "?column? for an operator or constant"),
);
const SUBQUERIES = [
  term("(SELECT u.b FROM t u WHERE u.a = t.a)", "a scalar subquery's output name"),
  term("(SELECT max(u.b) FROM t u WHERE u.a = t.a)", "a scalar subquery's output name"),
  term('(SELECT u.b AS "Bee" FROM t u WHERE u.a = t.a)', "a scalar subquery's output name"),
  term("(SELECT u.a + 1 FROM t u WHERE u.a = t.a)", "a scalar subquery's output name"),
  // A label with a dot is one name: `t.b` elsewhere still means t's column.
  term('(SELECT -u.b AS "t.b" FROM t u WHERE u.a = t.a)', "a scalar subquery's output name"),
];
/** `*` is named by the column it expands to, known only once the source's columns are. */
const STARRED = "a scalar subquery of * named by its column";
const STAR_SUBQUERIES = [
  term("(SELECT * FROM w WHERE w.z = t.a)", STARRED, true, "(SELECT w.z FROM w WHERE w.z = t.a)"),
  term("(SELECT w.* FROM w WHERE w.z = t.a)", STARRED, true, "(SELECT w.z FROM w WHERE w.z = t.a)"),
  term(
    '(SELECT * FROM (SELECT u.b AS "Bee" FROM t u WHERE u.a = t.a) s)',
    STARRED,
    true,
    '(SELECT s."Bee" FROM (SELECT u.b AS "Bee" FROM t u WHERE u.a = t.a) s)',
  ),
  term(
    "(SELECT s.* FROM (SELECT u.a + 1 FROM t u WHERE u.a = t.a) s)",
    STARRED,
    true,
    '(SELECT s."?column?" FROM (SELECT u.a + 1 FROM t u WHERE u.a = t.a) s)',
  ),
];
/** A scalar subquery of another: named by the inner one's name, a `*`'s included. */
const NESTED = [...SUBQUERIES, ...STAR_SUBQUERIES].map((inner) =>
  from(
    [inner],
    (sql) => `(SELECT ${sql.replaceAll("= t.a", "= v.a")} FROM t v WHERE v.a = t.a)`,
    inner.star ? "a nested scalar subquery named by a *" : "a scalar subquery's output name",
    inner.star,
  ),
);

const integer: fc.Memo<Term> = fc.memo((depth) => {
  const leaf = fc.oneof(column, constant);
  if (depth <= 1) return leaf;
  const sub = integer(depth - 1);
  return fc.oneof(
    { weight: 3, arbitrary: leaf },
    {
      weight: 1,
      // A postfix cast binds tighter than the sign: `+a::int8` is +(a::int8), named `?column?`.
      arbitrary: fc
        .tuple(
          fc.constantFrom("-", "+"),
          column,
          fc.option(fc.constantFrom(...INT_TYPES), { nil: undefined }),
        )
        .map(([sign, c, type]) =>
          from(
            [c],
            (x) => `${sign}${x}${type === undefined ? "" : `::${type}`}`,
            "?column? for a signed operand",
          ),
        ),
    },
    {
      weight: 2,
      arbitrary: fc
        .tuple(sub, fc.constantFrom("+", "*"), sub)
        .map(([l, op, r]) =>
          from([l, r], (x, y) => `${x} ${op} ${y}`, "?column? for an operator or constant"),
        ),
    },
    {
      weight: 3,
      arbitrary: fc
        .tuple(sub, fc.constantFrom(...INT_TYPES), fc.boolean())
        .map(([x, type, standard]) =>
          // A cast keeps a `*`'s name: it is a good name, which the type's cannot replace.
          from(
            [x],
            (y) => (standard ? `CAST(${y} AS ${type})` : `(${y})::${type}`),
            "cast",
            x.star,
          ),
        ),
    },
    {
      weight: 2,
      arbitrary: fc.tuple(sub, fc.option(sub, { nil: undefined })).map(([then, otherwise]) =>
        otherwise === undefined
          ? from([then], (x) => `CASE WHEN a > 1 THEN ${x} END`, "case")
          : // Named by its ELSE: a `*`'s name when that is the ELSE's.
            from(
              [then, otherwise],
              (x, y) => `CASE WHEN a > 1 THEN ${x} ELSE ${y} END`,
              "case",
              otherwise.star,
            ),
      ),
    },
    {
      weight: 1,
      arbitrary: fc
        .tuple(fc.constantFrom("COALESCE", "coalesce", "NULLIF", "nullif"), sub, sub)
        .map(([name, x, y]) => from([x, y], (l, r) => `${name}(${l}, ${r})`, "a function's name")),
    },
    { weight: 1, arbitrary: fc.constantFrom(...SUBQUERIES) },
    { weight: 1, arbitrary: fc.constantFrom(...STAR_SUBQUERIES) },
    { weight: 1, arbitrary: fc.constantFrom(...NESTED) },
  );
});

/** The subqueries labelled `"t.b"`, plain and nested: drawn on their own so the dotted-label
 * laws (DISTINCT ON, ORDER BY t.b, a derived table) are reached on every seed. */
const DOTTED = [...SUBQUERIES, ...NESTED].filter((t) => t.sql.includes('AS "t.b"'));
/** The terms a `*` names, plain and nested: drawn on their own too, as every law about a `*`'s
 * deferred name (record keys, NATURAL, `?column?` beside it) needs one in the list. */
const STARS = [...STAR_SUBQUERIES, ...NESTED.filter((t) => t.star)];

/** One output: an integer expression, maybe cast to text or compared, or a typed literal. */
const item = fc.oneof(
  { weight: 1, arbitrary: fc.constantFrom(...DOTTED) },
  { weight: 1, arbitrary: fc.constantFrom(...STARS) },
  { weight: 6, arbitrary: integer(3) },
  {
    weight: 2,
    arbitrary: integer(3).map((x) => from([x], (y) => `(${y})::text`, "cast", x.star)),
  },
  {
    weight: 1,
    arbitrary: integer(2).map((x) =>
      from([x], (y) => `(${y})::text COLLATE "C"`, "a COLLATE named by its operand", x.star),
    ),
  },
  {
    weight: 1,
    arbitrary: integer(2).map((x) =>
      from([x], (y) => `${y} > 1`, "?column? for an operator or constant"),
    ),
  },
  {
    weight: 1,
    arbitrary: fc.constantFrom(
      term("date '2020-01-02'", "a typed literal's type name"),
      term("timestamp '2020-01-02 03:04:05'", "a typed literal's type name"),
      term("interval '1 day'", "a typed literal's type name"),
    ),
  },
);

/** TRIM's name: btrim, ltrim or rtrim by the direction keyword, never by a string's text. */
const TRIMS = [
  "trim('LEADING')",
  "trim('TRAILING')",
  "trim(LEADING 'x' FROM 'xa')",
  "trim(TRAILING FROM 'a ')",
  "trim(BOTH FROM ' a ')",
  "trim('a')",
];
const CONTEXTS = [
  "select",
  "derived",
  "cte",
  "view",
  "returning",
  "natural",
  "record",
  "ctas",
] as const;
const history = fc.record({
  items: fc.array(item, { minLength: 1, maxLength: 3 }),
  // The contexts with the most laws (derived, CTE, RETURNING) are drawn twice as often.
  context: fc.oneof(
    ...CONTEXTS.map((context) => ({
      weight: ["derived", "cte", "returning"].includes(context) ? 2 : 1,
      arbitrary: fc.constant(context),
    })),
  ),
  /** Whether the compared SELECT sorts by `t.b`, which an output labelled `"t.b"` must not take. */
  byB: fc.boolean(),
  /** In the derived and CTE contexts: whether an explicit column list renames every column (a
   * shorter list is 42601 in next/, PARTIAL_COLUMN_ALIAS_LIST, inherited). */
  renamed: fc.boolean(),
  /** In the CTAS context: TRIM forms after the items, named without being run. */
  trims: fc.subarray(TRIMS, { maxLength: 3 }),
  /** Whether the compared SELECT keeps one row per `t.a`, re-projecting its list over a window. */
  distinctOn: fc.boolean(),
  /** Under DISTINCT ON: one more SELECT keyed by an output, spelled by its quoted label or its
   * position (which output: the index, wrapped), over `d`, which holds each `a` twice. */
  distinctKey: fc.option(fc.tuple(fc.constantFrom("label", "position"), fc.nat(2)), {
    nil: undefined,
  }),
  /** A sign before a column, returned on its own in the returning context. */
  signed: fc.tuple(fc.constantFrom("+", "-"), column).map(([sign, c]) => `${sign}${c.sql}`),
  /** In the returning context: -1, or which output's name another column takes with `AS`. */
  relabel: fc.oneof(
    { weight: 3, arbitrary: fc.constant(-1) },
    { weight: 1, arbitrary: fc.integer({ min: 0, max: 2 }) },
  ),
  /** In the returning context: a constant, `?column?`, after the items, whose names it may repeat. */
  constant: fc.boolean(),
  /** In the returning context: a label for one more column, unquoted (folded) or quoted (kept). */
  cased: fc.option(fc.constantFrom("Ab", "AB", "ab", '"Ab"', '"ab"', "Total"), { nil: undefined }),
  /** The statement whose RETURNING list is compared: one row updated, or none deleted. */
  verb: fc.constantFrom("UPDATE t SET a = a WHERE a = 1", "DELETE FROM t WHERE a = 99"),
});

/** The spellings next/ used to give unnamed outputs: each must now be refused where PG does. */
const OLD_SPELLINGS = ['"expression"', "expression", '"cast"', '"minnow_collate"'];
const TYPE_LABELS = new Set(["int4", "int8", "int2", "text"]);
/** The state a drawn output reached, by the name PostgreSQL gave it. */
function refined(state: Drawn, label: string): State {
  if (state === "cast")
    return TYPE_LABELS.has(label) ? "a cast named by its type" : "a cast named by its operand";
  if (state === "case") return label === "case" ? "a CASE named case" : "a CASE named by its ELSE";
  return state;
}

let pg: PGlite;
let db: MinnowDatabaseClient;

const show = (value: unknown): unknown =>
  typeof value === "bigint" || typeof value === "number"
    ? String(value)
    : value instanceof Date
      ? value.toISOString()
      : value;
/** The output names and rows of a statement, or its SQLSTATE. */
interface Answer {
  readonly names?: readonly string[];
  readonly rows?: ReadonlyArray<readonly unknown[]>;
  readonly code?: string;
}
async function postgres(sql: string): Promise<Answer> {
  try {
    const result = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
    return { names: result.fields.map((f) => f.name), rows: result.rows.map((r) => r.map(show)) };
  } catch (error) {
    return { code: String((error as { code?: string }).code) };
  }
}
async function next(sql: string): Promise<Answer> {
  try {
    const result = await db.execute(sql);
    return {
      names: result.columns.map((c) => c.name),
      rows: result.tuples().map((r) => (r as unknown[]).map(show)),
    };
  } catch (error) {
    return { code: String((error as { sqlState?: string }).sqlState) };
  }
}
const SETUP = [
  'CREATE TABLE t (a integer, b integer, "Q" integer)',
  "INSERT INTO t VALUES (1, 10, 100), (2, 20, 200)",
  "CREATE TABLE w (z integer)",
  "INSERT INTO w VALUES (2)",
  // t's shape with each `a` twice: a DISTINCT ON key misread as t's `a` or `b` keeps other rows.
  'CREATE TABLE d (a integer, b integer, "Q" integer)',
  "INSERT INTO d VALUES (1, 10, 100), (1, 15, 100), (2, 20, 200), (2, 25, 200)",
];

for (const seed of seedsFor("next-output-names", [0x0a71, 0x0a72]))
  it(`names unnamed outputs as PostgreSQL (seed ${String(seed)})`, async () => {
    const reach = createReach("next output names", NEXT_OUTPUT_NAME_REACH, { minimum: 3 });
    pg = new PGlite();
    const owner = await publicOwner();
    db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    for (const sql of SETUP) {
      await pg.query(sql);
      await db.execute(sql);
    }
    /** Compares one statement; typed literals' values are not this law's, so only rows of the
     * integer and text outputs are compared. */
    const same = async (sql: string, withRows: boolean) => {
      const expected = await postgres(sql);
      const answer = await next(sql);
      expect({ sql, answer: withRows ? answer : { ...answer, rows: undefined } }).toEqual({
        sql,
        answer: withRows ? expected : { ...expected, rows: undefined },
      });
      return expected;
    };
    await fc.assert(
      fc.asyncProperty(
        history,
        async ({
          items,
          context,
          distinctOn,
          distinctKey,
          byB,
          renamed,
          trims,
          signed,
          relabel,
          constant,
          cased,
          verb,
        }) => {
          reach.beginHistory();
          const list = items.map((i) => i.sql).join(", ");
          const isTyped = (i: Term) => i.state === "a typed literal's type name";
          const typed = items.some(isTyped);
          const select = `SELECT ${list} FROM t`;
          const distinct = distinctOn ? "DISTINCT ON (t.a) " : "";
          // `t.b` is t's column, also beside an output labelled `"t.b"` (DISTINCT ON leads by t.a).
          const order = byB && !distinctOn ? "t.b" : "t.a";
          const base = await same(`SELECT ${distinct}${list} FROM t ORDER BY ${order}`, !typed);
          if (base.names === undefined) return;
          const labels = base.names;
          if (order === "t.b") {
            // `t.b` stays t's column beside a window, and names nothing after a set operation.
            const windowed = await same(
              `SELECT ${list}, count(*) OVER () FROM t ORDER BY t.b`,
              !typed,
            );
            const union = await same(
              `SELECT ${list} FROM t UNION ALL SELECT ${list} FROM t ORDER BY t.b`,
              false,
            );
            if (labels.includes("t.b") && windowed.names !== undefined && union.code === "42P01")
              reach.reach("a qualified name beside a dotted label");
          }
          for (const [index, i] of items.entries()) {
            reach.reach(refined(i.state, labels[index] ?? ""));
            if (distinctOn && i.state === "a scalar subquery of * named by its column")
              reach.reach("a scalar subquery of * under DISTINCT ON");
          }
          // An output a scalar subquery of `*` names is labelled as in PostgreSQL, but its column
          // still binds by a private key (SCALAR_SUBQUERY_STAR_COLUMN_BINDING): not read by label.
          // Counted by whether the `*` names the output, not by a `*` anywhere inside it.
          const starLabels = new Set(items.flatMap((i, index) => (i.star ? [labels[index]] : [])));
          const unique = labels.filter(
            (label) =>
              labels.indexOf(label) === labels.lastIndexOf(label) && !starLabels.has(label),
          );
          const quote = (label: string) => `"${label.replaceAll('"', '""')}"`;
          if (distinctOn && distinctKey !== undefined && unique.length > 0) {
            // A key spelled as an output's label or position partitions by that output, never by
            // a column the label's text also spells (`"t.b"` is one name; `t.b` is t's column).
            const [spelling, pick] = distinctKey;
            const label = unique[pick % unique.length] ?? "";
            const key = spelling === "label" ? quote(label) : String(labels.indexOf(label) + 1);
            const answer = await same(
              `SELECT DISTINCT ON (${key}) ${list} FROM d t ORDER BY ${key}, t.a, t.b`,
              !typed,
            );
            if (answer.names !== undefined)
              reach.reach(
                label.includes(".")
                  ? "DISTINCT ON a dotted label"
                  : spelling === "label"
                    ? "DISTINCT ON an output's label"
                    : "DISTINCT ON an output's position",
              );
          }
          // A dotted label is one name wherever the engine reads it back: an ordinal sorting by it
          // beside the column its text after the dot spells, a column list renaming it under a
          // source alias its text before the dot spells, a function's column alias, an OR of
          // equalities on it, and a derived table over DISTINCT and an aggregate.
          for (const label of unique.filter((name) => name.includes("."))) {
            const position = labels.indexOf(label) + 1;
            const sorted = await same(
              `SELECT ${list}, b FROM t ORDER BY ${String(position)}, t.a`,
              !typed,
            );
            if (sorted.names !== undefined) reach.reach("an ordinal naming a dotted label");
            const names = [...labels.map((_, k) => `k${String(k + 1)}`), "kb"].join(", ");
            const all = [...labels, "b"].map((_, k) => String(k + 1)).join(", ");
            const alias = label.slice(0, label.indexOf("."));
            const renamed = await same(
              `SELECT * FROM (SELECT ${list}, b FROM t) ${alias}(${names}) ORDER BY ${all}`,
              !typed,
            );
            await pg.query("DROP VIEW IF EXISTS v");
            await db.execute("DROP VIEW IF EXISTS v");
            const made = await same(`CREATE VIEW v AS SELECT ${list}, b FROM t`, false);
            if (made.code === undefined) {
              const read = await same(
                `SELECT * FROM v AS ${alias}(${names}) ORDER BY ${all}`,
                !typed,
              );
              await same("DROP VIEW v", false);
              if (renamed.names !== undefined && read.names !== undefined)
                reach.reach("a column list over a dotted label beside its column");
            }
            const series = await same(
              `SELECT * FROM generate_series(1, 2) AS s(${quote(label)}) ORDER BY 1`,
              true,
            );
            if (series.names !== undefined)
              reach.reach("a function column aliased by a dotted label");
            // An OR of equalities on a dotted output a drawn integer expression gives: kept above
            // the derived table or pushed into it, depending on the expression.
            const integral = items.find(
              (i) =>
                !isTyped(i) &&
                !i.sql.endsWith("::text") &&
                !i.sql.includes('COLLATE "C"') &&
                !i.sql.endsWith(" > 1"),
            );
            if (integral !== undefined) {
              const ored = await same(
                `SELECT ${quote(label)} FROM (SELECT ${integral.sql} AS ${quote(label)} FROM t) s WHERE ${quote(label)} = 2 OR ${quote(label)} = 3 ORDER BY 1`,
                true,
              );
              if (ored.names !== undefined) reach.reach("an OR of equalities on a dotted label");
            }
            const grouped = await same(
              `SELECT * FROM (SELECT DISTINCT count(*) AS ${quote(label)} FROM t) s`,
              true,
            );
            if (grouped.names !== undefined)
              reach.reach("a dotted label over DISTINCT and an aggregate");
          }
          /** The SELECT stored as a view and read back: its columns keep the names. */
          const viewed = async () => {
            // A failed history (or its shrinking) may have left the view behind on either side.
            await pg.query("DROP VIEW IF EXISTS v");
            await db.execute("DROP VIEW IF EXISTS v");
            const made = await same(`CREATE VIEW v AS ${select}`, false);
            if (made.code === undefined) {
              const read = await same("SELECT * FROM v ORDER BY 1", !typed);
              await same("DROP VIEW v", false);
              if (read.names !== undefined) reach.reach("in a view");
            }
          };
          // A view names a `*`'s column once it binds; checked wherever a derived table has one.
          if (context === "derived" && starLabels.size > 0) await viewed();
          if ((context === "derived" || context === "cte") && renamed) {
            // An explicit column list names the columns it lists, whatever named them before.
            const listed = items.length;
            const names = Array.from({ length: listed }, (_, k) => `k${String(k + 1)}`).join(", ");
            const read =
              context === "derived"
                ? `SELECT * FROM (${select}) s(${names})`
                : `WITH c(${names}) AS (${select}) SELECT * FROM c`;
            const all = labels.map((_, k) => String(k + 1)).join(", ");
            const answer = await same(`${read} ORDER BY ${all}`, !typed);
            if (answer.names !== undefined && items.slice(0, listed).some((i) => i.star))
              reach.reach("an explicit column name over a *");
          } else if (context === "derived" || context === "cte") {
            const from = context === "derived" ? `(${select}) s` : "c";
            const prefix = context === "cte" ? `WITH c AS (${select}) ` : "";
            if (context === "derived") {
              // `t.b` outside the derived table names no source (42P01), whatever its labels.
              const outside = await same(`SELECT 1 FROM ${from} WHERE t.b = 10`, false);
              if (outside.code === "42P01" && labels.includes("t.b"))
                reach.reach("a qualified name beside a dotted label");
            }
            for (const label of unique) {
              // A dotted label after the first column is 42703 in next/ where PostgreSQL reads it
              // (DERIVED_DOTTED_LABEL_LATER_COLUMN, inherited): not read here.
              if (label.includes(".") && labels.indexOf(label) > 0) continue;
              const read = await same(
                `${prefix}SELECT ${quote(label)} FROM ${from} ORDER BY 1`,
                !typed,
              );
              if (read.names === undefined) continue;
              reach.reach(
                context === "derived"
                  ? "a derived column read by its label"
                  : "a CTE column read by its label",
              );
              // The `?column?` it reads is not the subquery's, which PostgreSQL named otherwise.
              if (label === "?column?" && starLabels.size > 0)
                reach.reach("`?column?` read beside a scalar subquery of *");
            }
            if (starLabels.size > 0 && !labels.includes("?column?")) {
              // A `*`'s column is not `?column?` while its name waits: PostgreSQL has no such column.
              const read = await same(`${prefix}SELECT "?column?" FROM ${from}`, false);
              if (read.code === "42703")
                reach.reach("`?column?` read beside a scalar subquery of *");
            }
            for (const old of OLD_SPELLINGS) {
              if (labels.includes(old.replaceAll('"', ""))) continue;
              const read = await same(`${prefix}SELECT ${old} FROM ${from}`, false);
              if (read.code === "42703") reach.reach("an old internal spelling refused 42703");
            }
          } else if (context === "natural") {
            // A shared column by name, against a twin that reads the `*`'s column by name: the
            // join's columns, the shared one first, and its rows. One shared column per join, read
            // with `*`: next/ compares only the first shared column when a side is a derived
            // table, and under count(*) none past each side's first (NATURAL_JOIN_DERIVED_COLUMNS,
            // inherited).
            if (new Set(labels).size === labels.length) {
              const all = labels.map((_, k) => String(k + 1)).join(", ");
              for (const i of items) {
                const joined = await same(
                  `SELECT * FROM (${select}) s NATURAL JOIN (SELECT ${i.plain} FROM t) r ORDER BY ${all}`,
                  !typed,
                );
                if (joined.names !== undefined && i.star)
                  reach.reach("a natural join on a column a * names");
                // The same join through a `SELECT *` that carries the `*`'s column on.
                const carried = await same(
                  `SELECT * FROM (SELECT * FROM (${select}) s) s2 NATURAL JOIN (SELECT ${i.plain} FROM t) r ORDER BY ${all}`,
                  !typed,
                );
                if (carried.names !== undefined && i.star)
                  reach.reach("a natural join through SELECT * on a column a * names");
              }
            }
          } else if (context === "record") {
            // A row's keys are its columns' names; a repeated name keeps the later value in both.
            for (const label of new Set(labels)) {
              const values = items.filter((_, k) => labels[k] === label);
              const read = await same(
                `SELECT to_jsonb(s)->>'${label.replaceAll("'", "''")}' FROM (${select}) s ORDER BY 1`,
                !values.some(isTyped),
              );
              if (read.names !== undefined && starLabels.has(label))
                reach.reach("a record key a * names");
            }
          } else if (context === "ctas") {
            // A table made without its rows takes the names, and refuses a repeated one (42701).
            await pg.query("DROP TABLE IF EXISTS x");
            await db.execute("DROP TABLE IF EXISTS x");
            const columns = [list, ...trims].join(", ");
            const made = await same(
              `CREATE TABLE x AS SELECT ${columns} FROM t WITH NO DATA`,
              false,
            );
            if (made.code === undefined) {
              const read = await same("SELECT * FROM x", false);
              await same("DROP TABLE x", false);
              if (read.names !== undefined) reach.reach("in CREATE TABLE AS");
            }
            if (trims.some((trim) => trim === "trim('LEADING')" || trim === "trim('TRAILING')"))
              reach.reach("TRIM of a string spelling a direction");
          } else if (context === "view") {
            await viewed();
          } else if (context === "returning") {
            // Unary plus parses to the column itself; PostgreSQL still names it `?column?`.
            const sign = await same(`UPDATE t SET a = a WHERE a = 1 RETURNING ${signed}`, true);
            if (sign.names !== undefined) reach.reach("a signed column in RETURNING");
            // Only the items next/'s RETURNING runs, and whose rows compare (no typed literal).
            const kept = items.flatMap((i, index) =>
              i.sql.includes("::text") ||
              i.sql.includes("SELECT") ||
              i.state === "a typed literal's type name"
                ? []
                : [{ sql: i.sql, label: labels[index] ?? "" }],
            );
            if (kept.length > 0) {
              // Names may repeat, PostgreSQL returns each column under its own: the items' own
              // default names, and maybe a column labelled with one of them.
              const label = kept[relabel % kept.length]?.label ?? "";
              const returning = kept.map((i) => i.sql).join(", ");
              const listed = constant ? `${returning}, 7` : returning;
              const relabelled = relabel < 0 ? listed : `${listed}, t.b AS ${quote(label)}`;
              const returned = cased === undefined ? relabelled : `${relabelled}, t.a AS ${cased}`;
              const read = await same(`${verb} RETURNING ${returned}`, true);
              if (read.names !== undefined) {
                reach.reach("in UPDATE or DELETE RETURNING");
                if (cased !== undefined && !cased.startsWith('"') && cased !== cased.toLowerCase())
                  reach.reach("an unquoted mixed-case label in RETURNING");
                if (new Set(read.names).size < read.names.length)
                  reach.reach(
                    relabel < 0
                      ? "default names repeated in RETURNING"
                      : "a label repeating a default name in RETURNING",
                  );
              }
            }
          }
        },
      ),
      { seed, numRuns: 300 },
    );
    await pg.close();
    await owner.close();
    reach.assertReached();
  }, 600_000);
