/**
 * Found while reviewing the fixes to shared LATERAL prefixes and correlated keys
 * (engine/optimizer.ts, engine/lateral-probes.ts), against PostgreSQL. The names in these
 * statements hide one another: a subquery has a FROM entry with the alias of a LATERAL around it.
 *
 * PostgreSQL's rows are the authority. Runs with the default memory limit, so a chain that repeats
 * its prefix fails as it does for a user.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { HIDDEN_ALIAS_REACH, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { resultCell } from "../owner/result.js";

type State = (typeof HIDDEN_ALIAS_REACH)[number];

let pg: PGlite;
let db: MinnowDatabase;

const SETUP = [
  "CREATE TABLE t (id INT PRIMARY KEY, k INT, a INT, s TEXT)",
  "CREATE TABLE q (id INT PRIMARY KEY, k INT, a INT, s TEXT)",
  "CREATE TABLE p (id INT PRIMARY KEY, k INT, a INT, s TEXT)",
  "INSERT INTO t SELECT g, g % 4, (g * 7) % 10, (g % 5)::text FROM generate_series(1, 9) g",
  "INSERT INTO q SELECT g, g % 5, (g * 3) % 11, (g % 6)::text FROM generate_series(1, 24) g",
  "INSERT INTO t VALUES (13, NULL, NULL, NULL), (14, NULL, 3, 'x1')",
  "INSERT INTO q VALUES (41, NULL, NULL, NULL), (42, 2, NULL, 'x2')",
  "INSERT INTO p VALUES (1, 0, 1, 'x'), (2, 2, 1, '5'), (3, 3, 2, '7'), (4, NULL, 2, 'q')",
];

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const sql of SETUP) await both(sql);
}, 60_000);
afterAll(async () => {
  await db.close();
  await pg.close();
});

async function both(sql: string): Promise<void> {
  await pg.exec(sql);
  await db.execute(sql);
}

const cell = (value: unknown): string =>
  typeof value === "string"
    ? value
    : JSON.stringify(value ?? null, (_, inner: unknown) =>
        typeof inner === "bigint" ? Number(inner) : inner,
      );

async function inMinnow(sql: string): Promise<string[]> {
  const result = await db.execute(sql);
  return Array.from({ length: result.rowCount }, (_, row) =>
    result.columns.map((_, column) => cell(resultCell(result, row, column))).join("|"),
  ).sort();
}
async function inPostgres(sql: string): Promise<string[]> {
  const { rows } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
  return rows.map((row) => row.map(cell).join("|")).sort();
}
async function matches(sql: string): Promise<string[]> {
  const expected = await inPostgres(sql);
  expect(await inMinnow(sql), sql).toEqual(expected);
  return expected;
}

/** `length` LATERAL steps, each over the one before it. */
function chain(length: number, step: (of: string) => string): string {
  let from = "t b";
  for (let index = 0; index < length; index += 1)
    from += ` LEFT JOIN LATERAL (${step(index === 0 ? "b" : `x${String(index - 1)}`)}) x${String(index)} ON true`;
  return `SELECT b.id, x${String(length - 1)}.a FROM ${from}`;
}

describe("the whole row of an entry that hides a LATERAL aggregate of the same alias", () => {
  const x = "LATERAL (SELECT count(*) AS c FROM q e WHERE e.k = o.k) x";

  it("is NULL where its LEFT JOIN found no row", async () => {
    await matches(`SELECT o.id, (SELECT row_to_json(x)::text
      FROM (SELECT 1 AS one) i LEFT JOIN p x ON x.id = 99) FROM t o, ${x}`);
  });

  it("is NULL in a CTE that is not beside the LATERAL", async () => {
    await matches(`WITH w AS (SELECT t.id, t.k, row_to_json(x)::text AS r
      FROM t LEFT JOIN p x ON x.id = t.id) SELECT o.id, o.r, x.c FROM w o, ${x}`);
  });

  it("keeps the rows a DELETE does not select", async () => {
    await both("CREATE TABLE d AS SELECT id FROM t");
    await both(`DELETE FROM d WHERE id IN (SELECT o.id FROM t o, ${x} WHERE EXISTS (
      SELECT 1 FROM (SELECT 1 AS one) i LEFT JOIN p x ON x.id = o.id
      WHERE row_to_json(x) IS NOT NULL))`);
    expect((await matches("SELECT id FROM d")).length).toBeGreaterThan(0);
  });
});

describe("a statement that the release before the shared prefixes answers", () => {
  it("runs a chain whose key is the text of an earlier column", async () => {
    await matches(
      chain(8, (of) => `SELECT max(e.a) AS a, min(e.k) AS k FROM q e WHERE e.s = ${of}.k::text`),
    );
  });

  it("runs a chain whose key is a cast that changes the kind of value", async () => {
    for (const key of [
      "e.k = @.s::int",
      "e.k::text = @.s",
      "e.s = @.k::text",
      "e.k = @.a::numeric",
      "e.k = @.k::smallint::bigint",
      "e.k::text = @.k::text",
    ])
      await matches(
        chain(
          12,
          (of) =>
            `SELECT max(e.a) AS a, min(e.k) AS k, max(e.k)::text AS s FROM q e WHERE ${key.replaceAll("@", of)}`,
        ).replace("FROM t b", "FROM (SELECT id, k, a, k::text AS s FROM t) b"),
      );
  });

  it("runs a chain whose key is another expression over an earlier column", async () => {
    for (const key of [
      "e.k = @.k + 1",
      "e.k = coalesce(@.k, 0)",
      "e.k = CASE WHEN @.k > 1 THEN 1 ELSE 2 END",
      "e.s = lower(@.s)",
      "e.s = coalesce(@.s, 'x')",
      "e.k = @.k::bigint",
      "e.k = @.k AND e.a <= @.a",
      "e.k IN (@.k, 3)",
    ])
      await matches(
        chain(
          12,
          (of) =>
            `SELECT max(e.a) AS a, min(e.k) AS k, max(e.s) AS s FROM q e WHERE ${key.replaceAll("@", of)}`,
        ),
      );
  });

  it("runs a chain after USING in a correlated subquery", async () => {
    const step = (alias: string, of: string) =>
      `LEFT JOIN LATERAL (SELECT e.a FROM q e WHERE e.a < ${of}.a ORDER BY e.a DESC, e.id LIMIT 1) ${alias} ON true`;
    for (const joined of [
      "t b JOIN p g USING (id)",
      "t b LEFT JOIN p g USING (id)",
      "t b JOIN (SELECT id::bigint AS id, k FROM p) g USING (id)",
      "t b JOIN p g USING (id, k)",
      "t b JOIN p g USING (id) JOIN q h USING (id)",
      "t b NATURAL JOIN (SELECT id FROM p) g",
    ])
      for (const where of ["b.id < u.k", "b.id = u.k", "id <= u.k"])
        await matches(`SELECT u.id, (SELECT sum(id * 100 + coalesce(y.a, 0))::int FROM ${joined}
          ${step("x", "b")} ${step("y", "x")} WHERE ${where}) FROM t u`);
  });

  it("refuses the cast of an outer column over a FULL JOIN, as with =", async () => {
    // PostgreSQL answers. A key that is computed needs its own source, which a FULL JOIN does not
    // take yet: refused, never answered wrongly.
    for (const operator of ["=", "IS NOT DISTINCT FROM"])
      await expect(
        db.execute(`SELECT t.id FROM t WHERE t.a IN (SELECT e.a FROM q e
          FULL JOIN p g ON g.id = e.id WHERE e.k ${operator} t.k::bigint)`),
      ).rejects.toMatchObject({ sqlState: "0A000" });
    await matches(`SELECT t.id FROM t WHERE t.a IN (SELECT e.a FROM q e
      FULL JOIN p g ON g.id = e.id WHERE e.k IS NOT DISTINCT FROM t.k)`);
  });
});

/** Aliases of every FROM entry here: few, so that they hide one another. */
const aliases = ["x", "y", "e", "z"] as const;
const column = fc.constantFrom("id", "k", "a");
const comparison = fc.constantFrom("=", "=", "<", "<=", ">=", "<>");

interface Statement {
  readonly sql: string;
  readonly states: readonly State[];
}
/** One statement: up to four LATERAL steps, and a subquery whose entries take their names. */
const statements: fc.Arbitrary<Statement> = fc
  .record({
    steps: fc.array(
      fc.record({
        aggregate: fc.boolean(),
        of: fc.nat(),
        read: column,
        by: column,
        with: fc.constantFrom("=", "=", "<", "<="),
        join: fc.constantFrom("LEFT JOIN", "LEFT JOIN", "JOIN"),
      }),
      { minLength: 1, maxLength: 4 },
    ),
    outer: fc.constantFrom("t", "b"),
    first: fc.constantFrom(...aliases, "t"),
    second: fc.constantFrom(...aliases, "b"),
    join: fc.constantFrom("LEFT JOIN", "LEFT JOIN", "JOIN"),
    conditions: fc.array(fc.tuple(fc.nat(), column, comparison, fc.nat(), column), {
      minLength: 1,
      maxLength: 3,
    }),
    shown: fc.tuple(fc.nat(), column),
    form: fc.constantFrom("count", "first row", "EXISTS", "IN"),
  })
  .map((drawn) => {
    const states: State[] = [drawn.form];
    const visible: string[] = [drawn.outer];
    let from = `t ${drawn.outer}`;
    for (const [index, step] of drawn.steps.entries()) {
      const of = visible[step.of % visible.length] ?? drawn.outer;
      const name = aliases[index] ?? "x";
      // The step's own entry has the alias of the step, or of another one.
      const own = of === name ? "own" : name;
      const where = `${own}.${step.read} ${step.with} ${of}.${step.by}`;
      const body = step.aggregate
        ? `SELECT count(*)::int AS id, max(${own}.k) AS k, min(${own}.a) AS a FROM q ${own} WHERE ${where}`
        : `SELECT ${own}.id, ${own}.k, ${own}.a FROM q ${own} WHERE ${where} ORDER BY ${own}.a, ${own}.id LIMIT 1`;
      from += ` ${step.join} LATERAL (${body}) ${name} ON true`;
      visible.push(name);
      states.push(step.aggregate ? "aggregate step" : "first row step");
    }
    if (drawn.steps.length > 2) states.push("shared prefix");
    const second = drawn.second === drawn.first ? "other" : drawn.second;
    const local = [drawn.first, second];
    if (local.some((name) => visible.includes(name))) states.push("alias of a step used again");
    const all = [...local, ...visible.filter((name) => !local.includes(name))];
    const name = (index: number, names: readonly string[]) => names[index % names.length] ?? "x";
    const where = drawn.conditions
      .map(([l, lc, op, r, rc]) => `${name(l, local)}.${lc} ${op} ${name(r, all)}.${rc}`)
      .join(" AND ");
    const inner = `FROM q ${drawn.first} ${drawn.join} p ${second} ON ${second}.id = ${drawn.first}.id WHERE ${where}`;
    const shown = `${name(drawn.shown[0], local)}.${drawn.shown[1]}`;
    const list = `${drawn.outer}.id, ${visible.at(-1) ?? "x"}.a`;
    const sql = {
      count: `SELECT ${list}, (SELECT count(*) ${inner}) AS n FROM ${from}`,
      "first row": `SELECT ${list}, (SELECT ${shown} ${inner} ORDER BY ${drawn.first}.id LIMIT 1) AS n FROM ${from}`,
      EXISTS: `SELECT ${list} FROM ${from} WHERE EXISTS (SELECT 1 ${inner})`,
      IN: `SELECT ${list} FROM ${from} WHERE ${drawn.outer}.k IN (SELECT ${shown} ${inner})`,
    }[drawn.form];
    return { sql, states };
  });

describe("a subquery whose entries hide the LATERAL steps around it", () => {
  for (const seed of seedsFor("next-hidden-lateral-aliases", [0x71a1, 0x71a2]))
    it(`matches PostgreSQL for generated statements, seed ${String(seed)}`, async () => {
      const reach = createReach<State>("hidden LATERAL aliases", HIDDEN_ALIAS_REACH);
      await fc.assert(
        fc.asyncProperty(statements, async ({ sql, states }) => {
          reach.beginHistory();
          const rows = await matches(sql);
          if (rows.length > 1) for (const state of states) reach.reach(state);
        }),
        { seed, numRuns: 150 },
      );
      reach.assertReached();
    }, 60_000);
});
