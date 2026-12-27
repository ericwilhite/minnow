/**
 * Chains of LATERAL sources over a shared prefix (`shareLateralPrefix` in
 * `engine/lateral-probes.ts`), against PostgreSQL.
 *
 * From the third step on, a chain computes the sources before a step once and reads them as one
 * source. That is right only when every name, row, condition and recorded scope that reads the
 * prefix is moved with it, and it is worth something only when it happens: a chain that is not
 * shared repeats its prefix in every step, which grows with a power of its length and ends in
 * 53200 or 54001. So the cases vary what reads the prefix (a filter, a join condition in a later
 * step, a whole row, an output name, a query around the chain), and run with the default memory
 * limit.
 *
 * PostgreSQL's rows and SQLSTATEs are the authority.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { planCloneStats } from "../../engine/query.js";
import { FULL_JOIN_PREFIX_REACH, SHARED_PREFIX_REACH, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { resultCell } from "../owner/result.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });

type State = (typeof SHARED_PREFIX_REACH)[number];

let pg: PGlite;
let db: MinnowDatabase;

const SETUP = [
  "CREATE TABLE t (id INT PRIMARY KEY, k INT, a INT, s TEXT)",
  "CREATE TABLE q (id INT PRIMARY KEY, k INT, a INT, s TEXT)",
  "CREATE TABLE p (id INT PRIMARY KEY, k INT, a INT, s TEXT)",
  "CREATE TABLE d (id INT PRIMARY KEY, k INT, a INT)",
  "INSERT INTO t SELECT g, g % 4, (g * 7) % 10, 'x' || (g % 5) FROM generate_series(1, 9) g",
  "INSERT INTO q SELECT g, g % 5, (g * 3) % 11, 'x' || (g % 6) FROM generate_series(1, 30) g",
  "INSERT INTO t VALUES (13, NULL, NULL, NULL), (14, NULL, 3, 'x1')",
  "INSERT INTO q VALUES (41, NULL, NULL, NULL), (42, 2, NULL, 'x2')",
  "INSERT INTO p VALUES (1, 0, 1, 'x'), (2, 2, 1, '5'), (3, 3, 2, '7'), (4, NULL, 2, 'q')",
];

let refusals = 0;
async function openPostgres(): Promise<void> {
  pg = new PGlite();
  await pg.waitReady;
  refusals = 0;
  for (const sql of SETUP) await pg.exec(sql);
}
/** PGlite keeps some stack for each statement it refuses, and after a few hundred refuses all. */
async function renewPostgres(): Promise<void> {
  if (refusals < 60) return;
  await pg.close();
  await openPostgres();
}

beforeAll(async () => {
  await openPostgres();
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const sql of SETUP) await db.execute(sql);
}, 60_000);
afterAll(async () => {
  await db.close();
  await pg.close();
});

const cell = (value: unknown): string =>
  typeof value === "string"
    ? value
    : JSON.stringify(value ?? null, (_, inner: unknown) =>
        typeof inner === "bigint" ? Number(inner) : inner,
      );

/** Sorted rows, or the SQLSTATE of the refusal. */
async function outcome(rows: () => Promise<string[]>): Promise<string[] | string> {
  try {
    return (await rows()).sort();
  } catch (error) {
    const { code, sqlState } = error as { code?: string; sqlState?: string };
    const state = sqlState ?? code;
    if (state === undefined) throw error;
    return state;
  }
}
const inMinnow = (sql: string) =>
  outcome(async () => {
    const result = await db.execute(sql);
    return Array.from({ length: result.rowCount }, (_, row) =>
      result.columns.map((_, column) => cell(resultCell(result, row, column))).join("|"),
    );
  });
async function inPostgres(sql: string): Promise<string[] | string> {
  const rows = await outcome(async () =>
    (await pg.query<unknown[]>(sql, [], { rowMode: "array" })).rows.map((row) =>
      row.map(cell).join("|"),
    ),
  );
  if (typeof rows === "string") refusals += 1;
  return rows;
}

async function matches(sql: string): Promise<string[] | string> {
  const expected = await inPostgres(sql);
  expect(await inMinnow(sql), sql).toEqual(expected);
  return expected;
}

/**
 * One LATERAL step: the subquery that reads `of`, an alias before it, from `source`. The count of
 * a count step is also in `own`, a name that no other step has.
 */
interface Kind {
  readonly state: State;
  readonly sql: (of: string, source: string, own: string) => string;
  /** Rows it may give for each row before it. */
  readonly many?: boolean;
}
const kinds: readonly Kind[] = [
  {
    state: "first row step",
    sql: (of, source) =>
      `SELECT e.id, e.k, e.a FROM ${source} e WHERE e.a < ${of}.a ORDER BY e.a DESC, e.id LIMIT 1`,
  },
  {
    state: "count step",
    sql: (of, source, own) =>
      `SELECT min(e.id) AS id, max(e.k) AS k, count(*)::int AS a, count(*) AS ${own} FROM ${source} e WHERE e.k = ${of}.k`,
  },
  {
    state: "count step",
    sql: (of, source) =>
      `SELECT count(*)::int AS id, max(e.k) AS k, min(e.a) AS a FROM ${source} e WHERE e.k <= ${of}.a`,
  },
  {
    state: "rows step",
    sql: (of, source) => `SELECT e.id, e.k, e.a FROM ${source} e WHERE e.k = ${of}.k AND e.id < 14`,
    many: true,
  },
  {
    state: "step with a join condition over an earlier source",
    sql: (of, source) =>
      `SELECT e.id, e.k, f.a FROM ${source} e JOIN t f ON f.id = e.id AND f.a <> ${of}.a WHERE e.id < 4`,
    many: true,
  },
  {
    state: "recursive step with bare names",
    sql: (of) => `WITH RECURSIVE r(i) AS (
        SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < ${of}.a AND i < 4
      ) SELECT max(i) AS id, min(i) AS k, max(i) + 1 AS a FROM r`,
  },
];
const sources = [
  "q",
  "q",
  "(SELECT id, k, a FROM q WHERE id > 3)",
  "(SELECT * FROM q WHERE a > 1)",
];

/** What the chain starts from, always with the columns id, k, a and s under the alias `b`. */
const bases: ReadonlyArray<readonly [string, State | undefined]> = [
  ["t b", undefined],
  ["t b", undefined],
  ["(SELECT * FROM t WHERE id > 2) b", "derived base"],
  ["t b JOIN p g ON g.id = b.k + 1", "joined base"],
];
const LAST = "x_last";
/** What is joined after the chain. */
const tails: ReadonlyArray<readonly [string, State | undefined]> = [
  ["", undefined],
  ["", undefined],
  [" FULL JOIN p z ON z.id = b.id", "FULL JOIN after the chain"],
  [` LEFT JOIN p z ON z.k = ${LAST}.a`, "join after the chain"],
  [" JOIN p z ON z.id <= b.id", "join after the chain"],
];
/** The WHERE of the chain. `LAST` stands for the alias of its last step. */
const filters: ReadonlyArray<readonly [string, State]> = [
  ["", "no filter"],
  [`EXISTS (SELECT 1 FROM q e WHERE e.id = x1.a)`, "EXISTS filter"],
  [`NOT EXISTS (SELECT 1 FROM q e WHERE e.k = x0.k AND e.a > b.a)`, "NOT EXISTS filter"],
  [`b.id NOT IN (SELECT e.a FROM q e WHERE e.k = b.k)`, "NOT EXISTS filter"],
  [`b.id > 2 AND ${LAST}.id > 1`, "column filter"],
  [`lower(b.s) <> 'x1' AND coalesce(${LAST}.a, 0) < 9 AND 10 / b.id < 9`, "column filter"],
];
/** A name that does not exist, in the place `filter` or `step` names, and PostgreSQL's code. */
const typos: ReadonlyArray<readonly ["filter" | "step", string]> = [
  ["filter", "EXISTS (SELECT 1 FROM q e WHERE e.k = zz.k)"],
  ["filter", "EXISTS (SELECT 1 FROM q e WHERE e.k = nope)"],
  ["filter", "b.a IN (SELECT e.a FROM p e WHERE e.id = x1.nope)"],
  ["filter", "zz.k > 1"],
  ["filter", "nope > 1"],
  ["step", "SELECT count(*)::int AS id, 1 AS k, 2 AS a FROM q e WHERE e.k = zz.k"],
  ["step", "SELECT count(*)::int AS id, 1 AS k, 2 AS a FROM q e WHERE e.k = nope"],
  ["step", "SELECT 1 AS id, 1 AS k, 2 AS a FROM (SELECT 1 AS one) e WHERE e.one < k"],
];
/** The target list, with whatever follows WHERE. */
const targets: ReadonlyArray<readonly [string, string, State]> = [
  [`b.id, x0.a AS v0, x1.id AS v1, ${LAST}.a AS v2`, "", "columns"],
  [`b.id, x1.a AS v1, ${LAST}.k AS v2`, "", "columns"],
  [
    "b.id, row_to_json(x0)::text IS NULL AS v0, row_to_json(x1)::text IS NULL AS v1",
    "",
    "whole row",
  ],
  [`b.id, row_to_json(x1)::text AS v1, row_to_json(${LAST})::text IS NULL AS v2`, "", "whole row"],
  // The output name `n0` may also be the name of the first step's count.
  [
    `b.id AS n0, x0.a AS id, ${LAST}.id AS v2`,
    "ORDER BY n0, 2, 3 LIMIT 6",
    "output name in ORDER BY",
  ],
  [`b.k AS id, count(*) AS v1, sum(${LAST}.a) AS v2`, "GROUP BY b.k ORDER BY 1", "grouped"],
  [
    `b.id, x0.a AS v0, (SELECT count(*) FROM q e JOIN (SELECT id AS a FROM p) x0 ON x0.a = e.k) AS c`,
    "",
    "alias of a step used again in a subquery",
  ],
  ["b.id, a", "", "ambiguous name"],
];
const wholeRows = targets.filter(([, , state]) => state === "whole row");
const wrappers: ReadonlyArray<readonly [State, (chain: string) => readonly string[]]> = [
  ["no query around it", (chain) => [chain]],
  ["derived table around it", (chain) => [`SELECT * FROM (${chain}) o`]],
  [
    "derived table with a LATERAL after it",
    (chain) => [
      `SELECT o.*, l.m FROM (${chain}) o
       LEFT JOIN LATERAL (SELECT max(e.a) AS m FROM q e WHERE e.k <= o.id) l ON true`,
    ],
  ],
  ["CTE around it", (chain) => [`WITH o AS (${chain}) SELECT * FROM o UNION ALL SELECT * FROM o`]],
  [
    "correlated subquery around it",
    (chain) => [`SELECT u.id, (SELECT count(*) FROM (${chain}) o WHERE o.id < u.k) FROM t u`],
  ],
  [
    "UPDATE or DELETE around it",
    (chain) => [
      "DELETE FROM d",
      "INSERT INTO d SELECT id, k, a FROM t",
      `UPDATE d SET a = 100 + o.n FROM (SELECT id, count(*)::int AS n FROM (${chain}) c GROUP BY id) o
         WHERE o.id = d.id AND d.id < 9 RETURNING d.id`,
      `DELETE FROM d USING (${chain}) o WHERE o.id = d.id AND d.id > 5`,
      "SELECT * FROM d",
    ],
  ],
];

interface Chain {
  readonly base: (typeof bases)[number];
  readonly steps: ReadonlyArray<{
    readonly kind: Kind;
    readonly source: string;
    readonly back: number;
    readonly join: string;
  }>;
  readonly tail: (typeof tails)[number];
  readonly filter: readonly [string, State];
  readonly guarded: boolean;
  readonly typo: readonly ["filter" | "step", string] | null;
  readonly target: (typeof targets)[number];
  readonly wrapper: (typeof wrappers)[number];
}
const kindStates = [...new Set(kinds.map(({ state }) => state))];
const chains: fc.Arbitrary<Chain> = fc.record({
  base: fc.constantFrom(...bases),
  steps: fc.array(
    fc.record({
      kind: fc.oneof(
        ...kindStates.map((state) => fc.constantFrom(...kinds.filter((k) => k.state === state))),
      ),
      source: fc.constantFrom(...sources),
      // How many sources before the last one it reads: mostly the last one.
      back: fc.constantFrom(0, 0, 0, 1),
      join: fc.constantFrom("LEFT JOIN", "LEFT JOIN", "LEFT JOIN", "LEFT JOIN", "JOIN"),
    }),
    { minLength: 3, maxLength: 5 },
  ),
  tail: fc.constantFrom(...tails),
  // An answer without rows shows little: most chains keep theirs.
  filter: fc.constantFrom(...filters, ...filters.slice(0, 1), ...filters.slice(0, 1)),
  guarded: fc.integer({ min: 0, max: 5 }).map((one) => one === 0),
  typo: fc.option(fc.constantFrom(...typos), { freq: 8 }),
  target: fc.constantFrom(...targets, ...targets.slice(0, -1), ...wholeRows, ...wholeRows),
  wrapper: fc.constantFrom(...wrappers, ...wrappers.slice(0, 4)),
});

/** The statements of `drawn`, and the states they are in. */
function statementsOf(drawn: Chain): {
  readonly sql: readonly string[];
  readonly states: Set<State>;
} {
  const { base, filter, guarded, target } = drawn;
  // PostgreSQL reports the first of two mistakes in the order it reads the query: draw one.
  const typo = target[2] === "ambiguous name" ? null : drawn.typo;
  const states = new Set<State>([filter[1], target[2]]);
  // `b.k` is 0 for one row of `p`, which only the guard keeps away from the join condition.
  let from = guarded ? "p b JOIN q f ON f.id = 6 / b.k" : base[0];
  if (guarded) states.add("guard before a join condition that can fail");
  else if (base[1] !== undefined) states.add(base[1]);
  const aliases = ["b"];
  let many = 0;
  for (const [index, step] of drawn.steps.entries()) {
    const last = index === drawn.steps.length - 1;
    // Two steps with many rows are enough to repeat rows; more only make the answer long.
    const kind = step.kind.many === true && (many += 1) > 2 ? kinds[1] : step.kind;
    if (kind === undefined) throw new Error("no step");
    const of = aliases[Math.max(0, aliases.length - 1 - step.back)] ?? "b";
    if (step.back > 0 && aliases.length > 1) states.add("step that reads an older source");
    if (step.source.startsWith("(")) states.add("step over a derived source");
    let body = kind.sql(of, step.source, `n${String(index)}`);
    states.add(kind.state);
    if (last && typo?.[0] === "step") body = typo[1];
    const alias = `x${String(index)}`;
    from += ` ${step.join} LATERAL (${body}) ${alias} ON true`;
    aliases.push(alias);
  }
  // The rows a FULL JOIN adds have no `b`, which no guard keeps from the join before it.
  const tail = guarded && drawn.tail[0].includes("FULL") ? tails[0] : drawn.tail;
  if (tail === undefined) throw new Error("no tail");
  from += tail[0];
  if (tail[1] !== undefined) states.add(tail[1]);
  if (typo !== null) states.add(typo[0] === "step" ? "typo in a step" : "typo in the filter");
  const where = [
    guarded ? "coalesce(b.k, 1) <> 0" : "",
    filter[0],
    typo?.[0] === "filter" ? typo[1] : "",
  ].filter(Boolean);
  const text = [
    `SELECT ${target[0]} FROM ${from}`,
    where.length === 0 ? "" : `WHERE ${where.join(" AND ")}`,
    target[1],
  ].join(" ");
  const chain = text.replaceAll(LAST, aliases.at(-1) ?? "b");
  // An output that the query around it does not read is dropped before its name is looked up.
  const around = target[2] === "ambiguous name" ? wrappers[0] : drawn.wrapper;
  if (around === undefined) throw new Error("no wrapper");
  states.add(around[0]);
  return { sql: around[1](chain), states };
}

/** `length` steps, each over the one before it, from `t b`. */
function chain(length: number, step: (of: string) => string): string {
  let from = "t b";
  for (let index = 0; index < length; index += 1)
    from += ` JOIN LATERAL (${step(index === 0 ? "b" : `x${String(index - 1)}`)}) x${String(index)} ON true`;
  return from;
}
const first = (of: string) =>
  `SELECT e.id, e.k, e.a FROM q e WHERE e.a < ${of}.a ORDER BY e.a DESC, e.id LIMIT 1`;
const recursive = (of: string) =>
  `WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < ${of}.a AND i < 4)
   SELECT max(i) + 1 AS a FROM r`;

describe("a chain of LATERAL sources over a shared prefix", () => {
  it("copies as much for each further step, whatever stands around the chain", async () => {
    const around: ReadonlyArray<(from: string) => string> = [
      (from) => `SELECT b.id, x1.a FROM ${from}`,
      (from) =>
        `SELECT u.id, (SELECT count(*) FROM (SELECT b.id FROM ${from}) o WHERE o.id < u.k) FROM t u`,
      (from) =>
        `SELECT u.id, (SELECT count(*) FROM (SELECT b.id FROM ${from}) o WHERE o.id = u.k) FROM t u`,
    ];
    for (const step of [first, recursive])
      for (const build of around) {
        const copied: number[] = [];
        for (const length of [4, 6, 8]) {
          const before = planCloneStats.nodes;
          await matches(build(chain(length, step)));
          copied.push(planCloneStats.nodes - before);
        }
        const [four = 0, six = 0, eight = 0] = copied;
        expect(eight - six, copied.join(" ")).toBeLessThan((six - four) * 1.5);
      }
  });

  it("names a mistake in a long chain as fast as it answers without one", async () => {
    const from = chain(24, first);
    const statements = [
      `SELECT b.id FROM ${from} WHERE EXISTS (SELECT 1 FROM q e WHERE e.k = zz.k)`,
      `SELECT b.id FROM ${from} WHERE b.id IN (SELECT e.id FROM q e WHERE e.k = nope)`,
      `SELECT b.id, (SELECT nope FROM p LIMIT 1) FROM ${from}`,
      `SELECT b.id FROM ${from} JOIN LATERAL (SELECT count(*) FROM q e WHERE e.k = zz.k) y ON true`,
      `SELECT b.id FROM ${from} JOIN LATERAL (SELECT 1 FROM (SELECT 1 AS one) e WHERE one < k) y ON true`,
      `SELECT b.id FROM ${from.replace("t b", "t b JOIN p ON p.k = zz.k")}`,
      `SELECT * FROM (SELECT b.id FROM ${from} WHERE EXISTS (SELECT 1 FROM q e WHERE e.k = nope)) o`,
    ];
    for (const sql of statements) {
      const before = planCloneStats.nodes;
      expect(["42P01", "42703", "42702"]).toContain(await matches(sql));
      expect(planCloneStats.nodes - before, sql).toBeLessThan(60_000);
    }
  });

  it("tests a condition over the prefix where PostgreSQL does, before the later joins", async () => {
    const steps = `JOIN LATERAL (SELECT count(*)::int AS a FROM q e WHERE e.k = b.k) x0 ON true
      JOIN LATERAL (SELECT count(*)::int AS a FROM q e WHERE e.k < x0.a) x1 ON true
      JOIN LATERAL (SELECT count(*)::int AS a FROM q e WHERE e.k < x1.a) x2 ON true`;
    for (const from of ["p b JOIN q f ON f.id = 6 / b.k", "p b LEFT JOIN q f ON f.id = 6 / b.k"])
      for (const later of [
        "",
        "LEFT JOIN q g ON g.id = b.id",
        "JOIN q g ON g.id = b.id AND g.id > 99",
      ])
        for (const guard of [
          "coalesce(b.k, 1) <> 0",
          "x1.a >= 0 AND coalesce(b.k, 1) <> 0",
          "EXISTS (SELECT 1 FROM q e WHERE e.id = b.id) AND coalesce(b.k, 1) <> 0",
        ])
          await matches(`SELECT b.id, x2.a FROM ${from} ${steps} ${later} WHERE ${guard}`);
  });

  it("runs no step for a row that the ON of an earlier step removed", async () => {
    // `b.k` is 0 in one row of `p`: only the ON of `x0` keeps it from the division.
    for (const counted of ["e.k = b.k", "e.k <= b.k"])
      for (const on of ["b.k <> 0", "x0.m > 0"])
        for (const divides of [
          "SELECT 6 / b.k AS v FROM q e WHERE e.a < b.a ORDER BY e.id LIMIT 1",
          "SELECT sum(6 / b.k + e.a) AS v FROM q e WHERE e.a < b.a",
        ])
          expect(
            await matches(
              `SELECT b.id, y.v FROM p b JOIN LATERAL (SELECT max(e.k) AS m FROM q e WHERE ${counted}) x0 ON ${on}
               JOIN LATERAL (${divides}) y ON true`,
            ),
          ).toHaveLength(2);
  });

  it("keeps the rows a FULL JOIN adds, whatever removed their match before it", async () => {
    // The last LATERAL reads nothing of `x0`, but a row of `b` that `x0` removes is no match.
    const pairs = "SELECT e.id FROM q e WHERE e.a < b.k ORDER BY 1 LIMIT 2";
    for (const before of [
      `t b JOIN LATERAL (${pairs}) x0 ON x0.id = b.a`,
      `t b CROSS JOIN LATERAL (${pairs}) x0`,
      `t b LEFT JOIN LATERAL (${pairs}) x0 ON x0.id = b.a`,
      `t b JOIN q x0 ON x0.id = b.a AND x0.a < b.k`,
    ])
      for (const after of [
        "FULL JOIN t z ON z.k = b.a",
        "FULL JOIN t z ON z.k = b.a LEFT JOIN q g ON g.id = z.id",
        "FULL JOIN (SELECT * FROM t WHERE id > 2) z ON z.k = b.a FULL JOIN p g ON g.id = z.id",
      ])
        for (const last of [
          "SELECT max(e.id) AS a FROM q e WHERE e.a < z.id AND e.k IS DISTINCT FROM b.id",
          "SELECT e.id AS a FROM q e WHERE e.a < z.id OR e.k = b.id ORDER BY e.a DESC, e.id LIMIT 1",
          "SELECT count(*)::int AS a FROM q e WHERE e.k = z.k",
        ])
          await matches(`SELECT b.id, z.id AS z, y.a FROM ${before} ${after}, LATERAL (${last}) y`);
  });

  it("changes an UPDATE's rows by what a LATERAL chain over its target gives", async () => {
    // PostgreSQL refuses to read the target there. Where Minnow answers, it is to be what the
    // chain gives over the same rows in a SELECT.
    const step = (alias: string, of: string) =>
      `LATERAL (SELECT count(*)::int AS a FROM q e WHERE e.k < ${of}) ${alias}`;
    const three = `${step("x0", "d.k")}, ${step("x1", "x0.a - 11")}, ${step("x2", "x1.a - 11")}`;
    const two = `${step("x0", "d.k")}, ${step("x1", "x0.a - 11")}`;
    for (const [from, value, where] of [
      [three, "x2.a", "true"],
      [`p g, ${two}`, "x1.a", "g.id = d.id"],
      [`${two}, p g`, "x1.a", "g.id = d.id"],
    ] as const) {
      const set = `UPDATE d SET a = ${value} FROM ${from} WHERE ${where} RETURNING d.id, d.a`;
      expect(await inPostgres(set)).toBe("42P10");
      await db.execute("DELETE FROM d");
      await db.execute("INSERT INTO d SELECT id, k, a FROM t");
      const rows = await inPostgres(`SELECT d.id, ${value} FROM t d, ${from} WHERE ${where}`);
      expect(new Set(rows).size, set).toBeGreaterThan(3);
      expect(await inMinnow(set), set).toEqual(rows);
    }
  });

  it("gives the row of an aggregate over no input as a row, not as a missing one", async () => {
    for (const list of [
      "max(e.a) AS m",
      "max(e.a) AS m, count(*) AS c",
      "count(*) AS c, 1 AS one",
    ]) {
      const step = (alias: string, of: string) =>
        `LEFT JOIN LATERAL (SELECT ${list} FROM q e WHERE e.k = ${of}) ${alias} ON true`;
      await matches(`SELECT b.id, row_to_json(x)::text FROM t b ${step("x", "b.k + 3")}`);
      await matches(`SELECT b.id, row_to_json(x)::text, row_to_json(y)::text, row_to_json(z)::text
        FROM t b ${step("x", "b.k")} ${step("y", "b.k + 2")} ${step("z", "b.a")}`);
      await matches(`SELECT b.id, row_to_json(x)::text, w.id FROM t b ${step("x", "b.k + 3")}
        LEFT JOIN LATERAL (${first("b")}) v ON true LEFT JOIN LATERAL (${first("v")}) w ON true`);
    }
  });

  it("reads the count of a LATERAL only where its name means it", async () => {
    const z = "LEFT JOIN LATERAL (SELECT count(*) AS a FROM q WHERE q.k = b.k) z ON true";
    // `a` is a column of `b` too.
    expect(await matches(`SELECT b.id, a FROM t b ${z}`)).toBe("42702");
    expect(await matches(`SELECT b.id FROM t b ${z} WHERE a > 1`)).toBe("42702");
    // ORDER BY reads the output `c` before any input column.
    const c = z.replace("AS a", "AS c");
    for (const id of ["b.id", "-b.id"])
      await matches(`SELECT ${id} AS c, z.c AS w FROM t b ${c} ORDER BY c LIMIT 4`);
    // The `z` of the subquery hides the count.
    for (const inner of ["JOIN (SELECT id AS a FROM q) z ON z.a = e.k", "JOIN q z ON z.id = e.k"])
      await matches(`SELECT b.id, z.a, (SELECT count(*) FROM q e ${inner}) AS n FROM t b ${z}`);
  });

  it("keeps the digits of a number that a member of a UNION wrote", async () => {
    // Equal numbers share one probe unless they are written differently: the first member's
    // integers say nothing of the others.
    for (const rows of [
      "SELECT 1 AS id, 2 AS n UNION ALL SELECT 2, 2.0 UNION ALL SELECT 3, 2.00",
      "SELECT id, n FROM (VALUES (1, 2), (2, 2.0), (3, 2.00)) v(id, n)",
    ])
      await matches(`SELECT w.id, v.* FROM (SELECT * FROM (${rows}) u) w
        JOIN LATERAL (SELECT e.id, w.n::text FROM q e WHERE e.k < w.n ORDER BY e.id LIMIT 2) v ON true`);
  });

  it("answers over a VALUES list that is long itself", async () => {
    // Each step copies the list: what a statement may copy grows with its own length.
    const rows = Array.from(
      { length: 15_000 },
      (_, row) => `(${String(row % 5)}, 'a longer text')`,
    );
    const step = (alias: string) =>
      `JOIN LATERAL (SELECT count(*)::int AS c FROM p e WHERE e.k < v.k) ${alias} ON true`;
    await matches(
      `SELECT count(*), sum(x.c), sum(y.c) FROM (VALUES ${rows.join(", ")}) v(k, s) ${step("x")} ${step("y")}`,
    );
  });

  const seeds = seedsFor("next-shared-prefix", [0x5a1, 0x5a2, 0x5a3]);
  it.each(seeds)(
    "answers and is refused as in PostgreSQL for generated chains, seed %i",
    async (seed) => {
      const reach = createReach<State>("shared LATERAL prefixes", SHARED_PREFIX_REACH);
      await fc.assert(
        fc.asyncProperty(chains, async (drawn) => {
          reach.beginHistory();
          await renewPostgres();
          const { sql, states } = statementsOf(drawn);
          for (const statement of sql) {
            const before = planCloneStats.nodes;
            const rows = await matches(statement);
            // A chain that repeats its prefix copies more than this from four steps on.
            expect(planCloneStats.nodes - before, statement).toBeLessThan(40_000);
            if (typeof rows === "string" || rows.length > 1)
              for (const state of states) reach.reach(state);
            if (states.has("whole row") && Array.isArray(rows) && rows.join().includes("true"))
              reach.reach("whole row of a step that gave no row");
          }
        }),
        // The first failing statement is short enough, and shrinking a plan that grows is not.
        { seed, numRuns: 150, endOnFailure: true },
      );
      reach.assertReached();
    },
    120_000,
  );

  it.each(seedsFor("next-full-join-prefix", [0x5a21, 0x5a22]))(
    "keeps the rows a FULL JOIN adds for any step before and after it (seed %i)",
    async (seed) => {
      const reach = createReach("LATERAL over a FULL JOIN", FULL_JOIN_PREFIX_REACH);
      const step = fc.record({
        kind: fc.constantFrom(...kinds),
        source: fc.constantFrom(...sources),
        join: fc.constantFrom("LEFT JOIN", "JOIN"),
      });
      const shape = fc.record({
        before: fc.array(step, { minLength: 1, maxLength: 2 }),
        on: fc.constantFrom("true", "x0.id > b.id", "x0.id = b.id"),
        full: fc.array(fc.constantFrom("t", "p", "(SELECT * FROM q WHERE id < 9)"), {
          minLength: 1,
          maxLength: 2,
        }),
        after: step,
        of: fc.constantFrom("b", "z0", "z1", "x0"),
        // Another source the last step reads: with `z0` and `b`, both sides of the FULL JOIN.
        and: fc.constantFrom(null, "b", "z0"),
      });
      await fc.assert(
        fc.asyncProperty(shape, async ({ before, on, full, after, of, and }) => {
          reach.beginHistory();
          await renewPostgres();
          let from = "t b";
          for (const [at, { kind, source, join }] of before.entries())
            from += ` ${join} LATERAL (${kind.sql("b", source, `n${String(at)}`)}) x${String(at)} ON ${at === 0 ? on : "true"}`;
          for (const [at, table] of full.entries())
            from += ` FULL JOIN ${table} z${String(at)} ON z${String(at)}.id = b.id`;
          const last = of === "z1" && full.length === 1 ? "z0" : of;
          const body = after.kind.sql(last, after.source, "n9");
          from += ` LEFT JOIN LATERAL (${and === null ? body : `SELECT w.id, w.a FROM (${body}) w WHERE w.id IS DISTINCT FROM ${and}.id`}) y ON true`;
          const rows = await matches(`SELECT b.id, x0.id AS x, z0.id AS z, y.a FROM ${from}`);
          if (typeof rows === "string") return;
          reach.reach(`last step reads ${last}`);
          if (and !== null && (and === "b") !== (last === "b"))
            reach.reach("last step reads both sides");
          if (full.length > 1) reach.reach("two FULL JOINs");
          if (before.length > 1) reach.reach("two steps before");
          if (
            before.some(({ join }) => join === "JOIN") &&
            rows.some((row) => row.startsWith("null|"))
          )
            reach.reach("a row added beside a step that removes rows");
        }),
        { seed, numRuns: 120 },
      );
      reach.assertReached();
    },
    60_000,
  );
});
