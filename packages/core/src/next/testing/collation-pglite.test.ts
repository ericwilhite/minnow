/**
 * The collation of an expression, as PostgreSQL derives it from its inputs (parse_collate.c),
 * against PGlite. It shows in upper, lower and initcap, which change only ASCII letters under
 * "C" and "POSIX", and in the refusals of two collations that disagree.
 */
import fc from "fast-check";
import { it } from "vitest";
import { COLLATION_REACH, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { FULL_THEN_ONE, PostgresPair } from "./postgres-pair.test-support.js";

/**
 * Columns of the derived table `q`: `c` and `p` carry a collation, `t` the default one. No constant
 * NULL: PostgreSQL asks for a collation when a function runs, and one over NULL never does.
 */
const leaf = fc.oneof(
  { weight: 4, arbitrary: fc.constantFrom("t", "t", "c", "p", "v") },
  { weight: 1, arbitrary: fc.constantFrom("'éa'", "'Éß b'", "id::text") },
  {
    weight: 1,
    arbitrary: fc.constantFrom("(SELECT 'é' COLLATE \"C\")", "(SELECT max(c) FROM q0)"),
  },
);
const NAMES = ['"C"', '"POSIX"', '"default"'];
const { text } = fc.letrec<{ text: string }>((tie) => ({
  text: fc.oneof(
    { maxDepth: 3 },
    leaf,
    fc.tuple(tie("text"), fc.constantFrom(...NAMES)).map(([a, c]) => `(${a} COLLATE ${c})`),
    fc.tuple(tie("text"), tie("text")).map(([a, b]) => `(${a} || ${b})`),
    fc.tuple(tie("text"), tie("text")).map(([a, b]) => `coalesce(${a}, ${b})`),
    fc
      .tuple(leaf, tie("text"), tie("text"))
      .map(([a, b, c]) => `CASE WHEN ${a} > 'b' THEN ${b} ELSE ${c} END`),
    tie("text").map((a) => `substr(${a}, 1, 3)`),
    tie("text").map((a) => `translate(${a}, 'a', 'é')`),
    tie("text").map((a) => `${a}::varchar`),
    tie("text").map((a) => `lower(${a})`),
    tie("text").map((a) => `length(${a})::text`),
    tie("text").map((a) => `(ARRAY[${a}])[1]`),
  ),
}));
const shape = fc.constantFrom(
  ...([
    "value",
    "value",
    "value",
    "filter",
    "group",
    "aggregate",
    "mode",
    "string",
    "window",
  ] as const),
  ...(["order", "union"] as const),
);

const seeds = seedsFor("next-collation", [0x8c01, 0x8c02, 0x8c03]);
it.each(seeds)(
  "derives the collation PostgreSQL does (seed %i)",
  async (seed) => {
    const pair = await PostgresPair.open(seed % 2 === 0 ? 4 : undefined);
    const reach = createReach<string>("collations", COLLATION_REACH);
    try {
      await pair.run("CREATE TABLE a(id INT PRIMARY KEY, t TEXT, v VARCHAR(20))");
      await pair.run(
        `INSERT INTO a VALUES (1, 'éa', 'éa'), (2, 'ÉB c', 'ÉB c'), (3, 'plain Text', 'x'),
         (4, '', NULL), (5, NULL, 'ßé 1ab_c'), (6, 'éé 1ab_cD', ''), (7, 'İi', 'Σσς')`,
      );
      await fc.assert(
        fc.asyncProperty(
          text,
          text,
          fc.constantFrom("upper", "lower", "initcap"),
          shape,
          fc.boolean(),
          async (a, b, fn, kind, stored) => {
            reach.beginHistory();
            // Not this law: an untyped constant has no polymorphic type, and a grouped subquery is
            // not found again in the select list.
            if (/^\(*'/u.test(a) && (kind === "window" || kind === "mode")) return;
            if (a.includes("SELECT") && kind === "group") return;
            if (/COLLATE|varchar|ARRAY/u.test(a) && kind === "group") return;
            // One refusal at a time.
            if (kind === "filter" && b.includes("COLLATE")) return;
            // Nor this: a constant sort or GROUP BY key is refused whatever its collation.
            const key = kind === "group" || kind === "order";
            if (key && !/\b[tcpv]\b|\bid\b|SELECT/u.test(a)) return;
            // PostgreSQL refuses a sort by disagreeing columns before it evaluates what is inside.
            const sorted = kind === "group" || kind === "mode" || kind === "order";
            if (sorted && /lower\(| > /u.test(a)) return;
            // A set operation's own columns may disagree, but not one side's.
            if (
              kind === "union" &&
              [a, b].some((side) => /\bp\b/u.test(side) && /\bc\b/u.test(side))
            )
              return;
            // A VARCHAR side is converted to TEXT, and PostgreSQL forgets the disagreement with it.
            if (kind === "union" && a.includes("varchar") && /\b[cp]\b|"C"/u.test(b)) return;
            // With OFFSET 0 the derived table's columns are read, not its expressions.
            const from = `(SELECT id, t, v, t COLLATE "C" AS c, t COLLATE "POSIX" AS p FROM a${stored ? " OFFSET 0" : ""}) AS q`;
            const source = `WITH q0 AS (SELECT t COLLATE "C" AS c FROM a) `;
            const sql = {
              value: `SELECT id, ${fn}(${a}) FROM ${from} ORDER BY id`,
              filter: `SELECT id FROM ${from} WHERE ${fn}(${a}) <= ${b} ORDER BY id`,
              group: `SELECT ${fn}(${a}) AS u, count(*) FROM ${from} GROUP BY ${a} ORDER BY u, 2`,
              aggregate: `SELECT ${fn}(max(${a})), ${fn}(min(${a}) || 'é') FROM ${from}`,
              mode: `SELECT ${fn}(percentile_disc(0.5) WITHIN GROUP (ORDER BY ${a})) FROM ${from}`,
              string: `SELECT ${fn}(string_agg(${a}, ${b} ORDER BY id)) FROM ${from}`,
              window: `SELECT id, ${fn}(lag(${a}) OVER (ORDER BY id)) FROM ${from} ORDER BY id`,
              order: `SELECT id FROM ${from} ORDER BY ${a}, id`,
              union: `SELECT ${fn}(x) AS u FROM (SELECT ${a} AS x FROM ${from} ${stored ? "UNION" : "UNION ALL"} SELECT ${b} FROM ${from}) AS u ORDER BY 1`,
            }[kind];
            const code = await pair.compare(source + sql);
            if (code !== null) {
              reach.reach(code);
              return;
            }
            reach.reach(kind);
            reach.reach(fn);
            reach.reach(stored ? "stored" : "inlined");
          },
        ),
        { seed, numRuns: 500 },
      );
      reach.assertReached();
    } finally {
      await pair.close();
    }
  },
  240_000,
);

it("changes only ASCII letters under C, for NULLs and over batches", async () => {
  const pair = await PostgresPair.open(1024);
  try {
    await pair.run("CREATE TABLE a(id INT PRIMARY KEY, t TEXT)");
    await pair.run(
      `INSERT INTO a SELECT i, CASE WHEN i % 7 = 0 OR i = ${String(FULL_THEN_ONE)} THEN NULL ELSE (ARRAY['éa','ÉZ z','[{@\`','1aB_é'])[i % 4 + 1] || i END
       FROM generate_series(1, ${String(FULL_THEN_ONE)}) AS s(i)`,
    );
    await pair.store();
    for (const fn of ["upper", "lower", "initcap"])
      await pair.compare(
        `SELECT id, ${fn}(t COLLATE "C"), ${fn}(left(t, 3) COLLATE "C") FROM a ORDER BY id`,
      );
  } finally {
    await pair.close();
  }
}, 60_000);
