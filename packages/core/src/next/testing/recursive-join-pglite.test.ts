/**
 * WITH RECURSIVE beyond a filter over the work rows: joins, UNION, and columns of any type,
 * against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL's rows and SQLSTATEs (https://www.postgresql.org/docs/current/queries-with.html:
 * the working table iteration, and what a recursive term may not contain). The comparison is of
 * bags: SQL promises no order without ORDER BY.
 *
 * Every run also checks how much of the static tables was read. A recursion may read a table once,
 * and look up a bounded number of rows before it does so, however many levels it has.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach, RECURSIVE_JOIN_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { classifyError } from "../owner/classify-error.js";
import { Harness } from "../write/test-support.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";
import { publicationTurn, setup, until } from "./live-runtime.test-support.js";

const MIB = 1 << 20;

async function openCore(cap?: number): Promise<StorageCore> {
  const harness = new Harness("strict", "memory");
  if (cap !== undefined) Object.defineProperty(harness, "governor", { value: new Governor(cap) });
  return new StorageCore(undefined, undefined, harness).open();
}
const flush = async (core: StorageCore) => {
  await core.harness.path.recycleLog();
  await core.harness.path.quiesce();
};
const bag = (rows: readonly unknown[]): string[] =>
  rows
    .map((row) =>
      JSON.stringify(row, (_, value: unknown) =>
        typeof value === "bigint" || typeof value === "number" ? String(value) : value,
      ),
    )
    .sort();
async function engineRows(core: StorageCore, sql: string): Promise<string[]> {
  const result = await core.execute(sql, [], AbortSignal.timeout(30_000));
  if (!("batches" in result)) throw new Error("Expected rows");
  return bag(oracleRows(result));
}
/** Rows that each table read put out. */
const readRows = (core: StorageCore): number[] =>
  (core.lastProfile?.operators ?? [])
    .filter(({ op }) => op === "scan" || op === "keyLookup")
    .map(({ rowsOut }) => rowsOut);

/** The most rows a recursion looks up before it reads a small table whole (exec/join-lookup.ts). */
const LOOKUP_ROWS = 32;

const SHAPES = ["tree", "forest", "acyclic", "cyclic"] as const;
type Shape = (typeof SHAPES)[number];

interface Graph {
  readonly shape: Shape;
  readonly nodes: ReadonlyArray<{ id: number; parent: number | null; name: string | null }>;
  readonly edges: ReadonlyArray<{ a: number | null; b: number | null; tag: string | null }>;
}

/** `picks` are the generator's random numbers: they choose parents, edge ends and NULLs. */
function graph(shape: Shape, size: number, picks: readonly number[]): Graph {
  const pick = (at: number, below: number) => (picks[at % picks.length] ?? 0) % Math.max(1, below);
  const name = (id: number, at: number) =>
    pick(at, 7) === 0
      ? null
      : `${["n", "nö", "a longer name, node ", ""][id % 4] ?? ""}${String(id)}`;
  const nodes = Array.from({ length: size }, (_, k) => {
    const id = k + 1,
      root = k === 0 || (shape === "forest" && pick(3 * k, 4) === 0);
    return { id, parent: root ? null : 1 + pick(3 * k + 1, k), name: name(id, 3 * k + 2) };
  });
  const edges = Array.from({ length: Math.ceil(size * 1.5) }, (_, k) => {
    const from = 1 + pick(5 * k, size),
      to = 1 + pick(5 * k + 1, size);
    const [a, b] = shape === "cyclic" ? [from, to] : [Math.min(from, to), Math.max(from, to) + 1];
    return {
      a: pick(5 * k + 2, 11) === 0 ? null : a,
      b: pick(5 * k + 3, 11) === 0 ? null : b,
      tag: name(b, 5 * k + 4),
    };
  });
  if (shape === "cyclic") edges.push({ a: size, b: 1, tag: "back" });
  return { shape, nodes, edges };
}

const quote = (value: number | string | null): string =>
  value === null ? "NULL" : typeof value === "number" ? String(value) : `'${value}'`;

interface Step {
  readonly name: string;
  /** The FROM and WHERE of the recursive term; `t` is the work table (id, d, …). */
  readonly from: string;
  /** The next id, its text and its amount. */
  readonly id: string;
  readonly text: string;
  readonly amount: string;
  /** Ids grow without end: a bound on them ends a UNION without a depth. */
  readonly grows?: true;
}
const CHILD = { id: "c.id", text: "c.name", amount: "c.w" };
const EDGE = { id: "e.b", text: "e.tag", amount: "1.25" };
const NEXT = { id: "t.id + 1", text: "'x'", amount: "0.5", grows: true } as const;
const STEPS: readonly Step[] = [
  { name: "work rows first", from: "t JOIN n c ON c.parent = t.id WHERE true", ...CHILD },
  { name: "table first", from: "n c JOIN t ON c.parent = t.id WHERE true", ...CHILD },
  { name: "comma join", from: "e, t WHERE e.a = t.id", ...EDGE },
  {
    name: "primary key",
    from: "t JOIN n p ON p.id = t.id WHERE true",
    ...CHILD,
    id: "p.parent",
    text: "p.name",
    amount: "p.w",
  },
  { name: "left join", from: "t LEFT JOIN e ON e.a = t.id WHERE t.id IS NOT NULL", ...EDGE },
  {
    name: "right join",
    from: "n c RIGHT JOIN t ON c.parent = t.id WHERE t.id IS NOT NULL",
    ...CHILD,
  },
  {
    name: "two tables",
    from: "t JOIN e ON e.a = t.id JOIN n c ON c.id = e.b WHERE true",
    ...CHILD,
  },
  {
    name: "tables joined first",
    from: "e JOIN n c ON c.id = e.b JOIN t ON e.a = t.id WHERE true",
    ...CHILD,
  },
  {
    name: "table and left join",
    from: "t JOIN e ON e.a = t.id LEFT JOIN n c ON c.parent = e.b WHERE true",
    ...EDGE,
    text: "c.name",
    amount: "c.w",
  },
  { name: "EXISTS", from: "t WHERE EXISTS (SELECT 1 FROM n c WHERE c.id = t.id)", ...NEXT },
  {
    name: "NOT EXISTS",
    from: "t WHERE t.id < 9 AND NOT EXISTS (SELECT 1 FROM e WHERE e.a = t.id AND e.b = 3)",
    ...NEXT,
  },
  { name: "IN", from: "t WHERE t.id IN (SELECT a FROM e)", ...NEXT },
  {
    name: "NOT IN",
    from: "t WHERE t.id < 9 AND t.id NOT IN (SELECT a FROM e WHERE a > 4)",
    ...NEXT,
  },
  { name: "computed key", from: "n c JOIN t ON c.id / 3 = t.id WHERE c.id > 2", ...CHILD },
  {
    name: "non-equality",
    from: "n c JOIN t ON c.id > t.id AND c.id <= t.id + 2 WHERE true",
    ...CHILD,
  },
  {
    name: "text key",
    from: "t JOIN n o ON o.id = t.id JOIN n c ON c.parent = o.id AND c.name >= '' WHERE true",
    ...CHILD,
  },
  {
    name: "subquery",
    from: "t JOIN (SELECT a, max(b) AS b, min(tag) AS tag FROM e GROUP BY a) e ON e.a = t.id WHERE true",
    ...EDGE,
  },
  { name: "CTE", from: "t JOIN k e ON e.a = t.id WHERE true", ...EDGE },
  { name: "scalar subquery", from: "t WHERE t.id < (SELECT count(*) FROM n)", ...NEXT },
  {
    name: "correlated count",
    from: "t WHERE (SELECT count(*) FROM e WHERE e.a = t.id) > 0",
    ...NEXT,
  },
];

/** Columns next to the id, and what the step makes of them. */
const COLUMNS = ["id", "path", "amount", "last", "all"] as const;
type Columns = (typeof COLUMNS)[number];

function query(step: Step, columns: Columns, all: boolean, bounded: boolean, depth: number) {
  const list = (id: string, d: string, path: string, amount: string, last: string) =>
    [
      id,
      ...(bounded ? [d] : []),
      ...(columns === "path" || columns === "all" ? [path] : []),
      ...(columns === "amount" || columns === "all" ? [amount] : []),
      ...(columns === "last" || columns === "all" ? [last] : []),
    ].join(", ");
  const names = list("id", "d", "path", "amount", "last");
  const base = list("id", "0", "coalesce(name, '-')", "w::numeric", "name");
  const next = list(
    step.id,
    "t.d + 1",
    `t.path || '/' || coalesce(${step.text}, '?')`,
    `t.amount + coalesce(${step.amount}, 0)`,
    step.text,
  );
  const stop = bounded ? ` AND t.d < ${String(depth)}` : step.grows ? " AND t.id < 30" : "";
  return (
    `WITH RECURSIVE k AS (SELECT * FROM e WHERE b IS NOT NULL), t(${names}) AS (` +
    `SELECT ${base} FROM n WHERE id <= 2 UNION ${all ? "ALL " : ""}SELECT ${next} FROM ${step.from}${stop}) ` +
    `SELECT ${names
      .split(", ")
      .map((name) => `${name}::text AS ${name}`)
      .join(", ")} FROM t`
  );
}

describe("recursive joins against PGlite", () => {
  let pg: PGlite, core: StorageCore;
  beforeAll(async () => {
    pg = new PGlite();
    await pg.waitReady;
    core = await openCore();
  }, 60_000);
  afterAll(async () => {
    await core.close();
    await pg.close();
    expect(core.harness.governor.usedBytes).toBe(0);
  });
  const both = async (sql: string) => {
    await pg.exec(sql);
    await core.execute(sql);
  };
  async function load(
    { nodes, edges }: Graph,
    indexed: boolean,
    stored: "stored" | "recent" | "both",
  ) {
    await both("DROP TABLE IF EXISTS n");
    await both("DROP TABLE IF EXISTS e");
    await both(
      "CREATE TABLE n (id INTEGER PRIMARY KEY, parent INTEGER, name TEXT, w NUMERIC(8,2))",
    );
    await both("CREATE TABLE e (a INTEGER, b INTEGER, tag TEXT)");
    if (indexed) {
      await both("CREATE INDEX n_parent ON n (parent)");
      await both("CREATE INDEX e_ends ON e (a, b)");
    }
    const insert = async (from: number, to: number) => {
      const part = nodes.slice(from * nodes.length, to * nodes.length),
        links = edges.slice(from * edges.length, to * edges.length);
      if (part.length > 0)
        await both(
          `INSERT INTO n VALUES ${part
            .map(
              ({ id, parent, name }) =>
                `(${[id, parent, name, id % 5 === 0 ? null : id / 4].map(quote).join(",")})`,
            )
            .join(",")}`,
        );
      if (links.length > 0)
        await both(
          `INSERT INTO e VALUES ${links
            .map(({ a, b, tag }) => `(${[a, b, tag].map(quote).join(",")})`)
            .join(",")}`,
        );
    };
    await insert(0, 0.5);
    if (stored === "both") await flush(core);
    await insert(0.5, 1);
    if (stored === "stored") await flush(core);
  }

  it.each(seedsFor("next-recursive-joins", [0xc101, 0xc102, 0xc103, 0x1c5e]))(
    "joins, UNION and typed columns give PostgreSQL's rows (seed %i)",
    async (seed) => {
      const reach = createReach<string>("Recursive joins", RECURSIVE_JOIN_REACH);
      const sources = ["stored", "recent", "both"] as const;
      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom(...SHAPES),
          fc.integer({ min: 1, max: 24 }),
          fc.array(fc.nat(1_000_000), { minLength: 40, maxLength: 40 }),
          fc.boolean(),
          fc.constantFrom(...sources),
          fc.constantFrom(...COLUMNS),
          fc.integer({ min: 0, max: 5 }),
          async (shape, size, picks, indexed, stored, columns, depth) => {
            reach.beginHistory();
            const data = graph(shape, size, picks);
            await load(data, indexed, stored);
            reach.reach(shape);
            reach.reach(stored === "both" ? "stored and recent" : stored);
            reach.reach(indexed ? "indexed" : "no index");
            for (const step of STEPS)
              for (const all of [true, false]) {
                // Only a UNION over ids alone ends by itself in a cyclic graph.
                const bounded = all || columns !== "id";
                const sql = query(step, columns, all, bounded, depth);
                const expected = bag((await pg.query(sql)).rows);
                expect(await engineRows(core, sql), sql).toEqual(expected);
                const most = Math.max(data.nodes.length, data.edges.length);
                for (const rows of readRows(core))
                  expect(rows, sql).toBeLessThanOrEqual(2 * most + LOOKUP_ROWS);
                const tables = core.lastProfile?.operators ?? [];
                if (tables.some(({ op, rowsOut }) => op === "keyLookup" && rowsOut > 0))
                  reach.reach("index lookup");
                if (tables.some(({ op, rowsOut }) => op === "scan" && rowsOut > most))
                  reach.reach("lookups, then the whole table");
                reach.reach(step.name);
                reach.reach(all ? "UNION ALL" : bounded ? "UNION with depth" : "UNION to the end");
                reach.reach(`${columns} columns`);
                if (expected.length > 2) reach.reach("recursive rows");
              }
          },
        ),
        {
          seed,
          // A failure shows its smallest case so far instead of a test timeout.
          interruptAfterTimeLimit: 180_000,
          markInterruptAsFailure: true,
          numRuns: 12 + SHAPES.length,
          examples: SHAPES.map((shape, k) => [
            shape,
            9 + 4 * k,
            Array.from({ length: 40 }, (_, i) => (i * 7919 + k * 104_729) % 1_000_003),
            k !== 1,
            sources[k % 3] ?? "both",
            COLUMNS[k + 1] ?? "id",
            4,
          ]),
        },
      );
      reach.assertReached();
    },
    240_000,
  );

  it("reads only the rows it reaches through an index, and a table at most once", async () => {
    await both("CREATE TABLE big (id INTEGER PRIMARY KEY, parent INTEGER, z INTEGER NOT NULL)");
    await both("CREATE INDEX big_parent ON big (parent, z)");
    await both("INSERT INTO big SELECT g, g / 3, g % 7 FROM generate_series(1, 40000) g");
    await flush(core);
    const check = async (sql: string) => {
      expect(await engineRows(core, sql), sql).toEqual(bag((await pg.query(sql)).rows));
      return readRows(core).reduce((sum, rows) => sum + rows, 0);
    };
    const up = await check(
      "WITH RECURSIVE t(id, parent) AS (SELECT id, parent FROM big WHERE id = 39999 UNION ALL SELECT b.id, b.parent FROM big b JOIN t ON b.id = t.parent) SELECT * FROM t",
    );
    expect(up).toBeLessThan(40);
    const down = await check(
      "WITH RECURSIVE t(id) AS (SELECT 9000 UNION ALL SELECT b.id FROM big b JOIN t ON b.parent = t.id) SELECT * FROM t",
    );
    expect(down).toBeLessThan(40);
    const semi = await check(
      "WITH RECURSIVE t(id) AS (SELECT 1 UNION ALL SELECT id * 2 FROM t WHERE EXISTS (SELECT 1 FROM big b WHERE b.id = t.id)) SELECT * FROM t",
    );
    expect(semi).toBeLessThan(40);
    // Many levels: the lookups stop, and one read of the table serves the rest.
    for (const condition of ["b.id = t.id", "b.id + 0 = t.id"]) {
      const chain = await check(
        `WITH RECURSIVE t(id, d) AS (SELECT 1, 0 UNION ALL SELECT b.id + 1, t.d + 1 FROM t JOIN big b ON ${condition} WHERE t.d < 3000) SELECT count(*)::text AS n, max(id)::text AS id FROM t`,
      );
      expect(chain).toBeGreaterThanOrEqual(40_000);
      expect(chain).toBeLessThan(40_100);
    }
    await both("DROP TABLE big");
  }, 120_000);

  it("refuses what PostgreSQL refuses, with its SQLSTATE", async () => {
    await load(graph("tree", 6, [1, 2, 3]), false, "recent");
    const recursive = (step: string, base = "SELECT 1", union = "UNION ALL") =>
      `WITH RECURSIVE t(id) AS (${base} ${union} ${step}) SELECT * FROM t LIMIT 5`;
    const refused: ReadonlyArray<readonly [sql: string, code: string]> = [
      [recursive("SELECT n.id FROM n LEFT JOIN t ON n.parent = t.id"), "42P19"],
      [recursive("SELECT n.id FROM t RIGHT JOIN n ON n.parent = t.id"), "42P19"],
      [recursive("SELECT n.id FROM t FULL JOIN n ON n.parent = t.id"), "42P19"],
      [recursive("SELECT count(*)::int FROM t"), "42P19"],
      [recursive("SELECT max(id) FROM t HAVING max(id) < 4"), "42P19"],
      [recursive("SELECT n.id FROM n WHERE n.id IN (SELECT id + 1 FROM t)"), "42P19"],
      [
        recursive("SELECT n.id FROM n WHERE EXISTS (SELECT 1 FROM t WHERE t.id = n.parent)"),
        "42P19",
      ],
      [recursive("SELECT (SELECT max(id) FROM t) + 1 FROM n"), "42P19"],
      [recursive("SELECT t.id + u.id FROM t, t u WHERE t.id < 4"), "42P19"],
      [recursive("SELECT 1", "SELECT id + 1 FROM t"), "42P19"],
      [recursive("SELECT id + 1 FROM t WHERE id < 5", undefined, "INTERSECT"), "42P19"],
      [recursive("SELECT id + 1 FROM t WHERE id < 5", undefined, "EXCEPT"), "42P19"],
      [recursive("(SELECT id FROM n EXCEPT ALL SELECT id FROM t)"), "42P19"],
      [recursive("SELECT id + 1 FROM t WHERE id < 5 ORDER BY 1"), "0A000"],
      [recursive("SELECT id + 1 FROM t WHERE id < 5 LIMIT 3"), "0A000"],
      [recursive("SELECT id + 1 FROM t WHERE id < 5 OFFSET 1"), "0A000"],
      [recursive("SELECT id + 1.5 FROM t WHERE id < 5"), "42804"],
      [recursive("SELECT id + 1::bigint FROM t WHERE id < 5"), "42804"],
      [recursive("SELECT id * 1.10 FROM t", "SELECT 1.5::numeric(5,2)"), "42804"],
      [recursive("SELECT 'a'::text FROM t"), "42804"],
      [recursive("SELECT 1 FROM t", "SELECT 'a'::text"), "42804"],
      [recursive("SELECT id || 'b' FROM t", "SELECT 'a'::varchar(3)"), "42804"],
      [recursive("SELECT 1, 2 FROM t"), "42601"],
      [recursive("SELECT id FROM t", "SELECT '{}'::json", "UNION"), "42883"],
      ["WITH RECURSIVE t(a, b) AS (SELECT 1 UNION ALL SELECT 1 FROM t) SELECT * FROM t", "42P10"],
    ];
    for (const [sql, code] of refused) {
      const theirs = await pg.query(sql).then(
        () => "rows",
        (error: unknown) => (error as { code?: string }).code,
      );
      expect(theirs, sql).toBe(code);
      const ours = await engineRows(core, sql).then(
        () => "rows",
        (error: unknown) => classifyError(error).sqlState,
      );
      expect(ours, sql).toBe(code);
    }
  }, 60_000);

  it("matches rows of UNION as DISTINCT does", async () => {
    await both("CREATE TABLE step (a TEXT, b TEXT, f DOUBLE PRECISION, g DOUBLE PRECISION)");
    await both(
      "INSERT INTO step VALUES ('x', 'y', 0, '-0'), ('y', NULL, '-0', 'NaN'), (NULL, 'z', 'NaN', 0), ('y', 'x', 1, NULL), ('y', '', NULL, 1)",
    );
    for (const sql of [
      "WITH RECURSIVE t(a) AS (SELECT 'x' UNION SELECT s.b FROM t JOIN step s ON s.a = t.a) SELECT * FROM t",
      "WITH RECURSIVE t(a) AS (SELECT 'x' UNION SELECT s.b FROM t JOIN step s ON s.a IS NOT DISTINCT FROM t.a) SELECT * FROM t",
      "WITH RECURSIVE t(f) AS (SELECT 0::float8 UNION SELECT s.g FROM t JOIN step s ON s.f = t.f) SELECT (f + 0)::text AS f FROM t",
      "WITH RECURSIVE t(f) AS (SELECT 'NaN'::float8 UNION SELECT f + 1 FROM t) SELECT f::text AS f FROM t",
      "WITH RECURSIVE t(n) AS (SELECT 1.0 UNION SELECT 1.00 FROM t) SELECT n::text AS n FROM t",
      "WITH RECURSIVE t(n, s) AS (SELECT NULL::int, 'a' UNION SELECT n + 1, s FROM t) SELECT * FROM t",
      "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT 1 UNION SELECT n FROM t) SELECT * FROM t",
    ])
      expect(await engineRows(core, sql), sql).toEqual(bag((await pg.query(sql)).rows));
    await both("DROP TABLE step");
  }, 60_000);

  it("stops an endless recursion at an outer LIMIT, whatever its step joins", async () => {
    await load(graph("cyclic", 12, [5, 9, 2, 7]), true, "both");
    await both("DELETE FROM e WHERE a = 1");
    await both("INSERT INTO e VALUES (1, 1, 'loop')");
    for (const step of [
      "SELECT e.b, d + 1 FROM t JOIN e ON e.a = t.id",
      "SELECT DISTINCT e.b, d + 1 FROM t JOIN e ON e.a = t.id",
      "SELECT id, d + 1 FROM t WHERE EXISTS (SELECT 1 FROM e WHERE e.a = t.id)",
    ]) {
      const sql = `WITH RECURSIVE t(id, d) AS (SELECT 1, 0 UNION ALL ${step}) SELECT * FROM t LIMIT 700`;
      const expected = bag((await pg.query(sql)).rows);
      expect(expected).toHaveLength(700);
      expect(await engineRows(core, sql), sql).toEqual(expected);
    }
  }, 60_000);

  it("cancels an endless recursion between and inside levels, and yields while it runs", async () => {
    await load(graph("cyclic", 12, [5, 9, 2, 7]), false, "stored");
    for (const step of [
      // One row per level, for ever.
      "SELECT id, d + 1 FROM t",
      "SELECT DISTINCT t.id, d + 1 FROM t JOIN n ON n.id = t.id",
      // Levels that double: soon one level is all the work there is.
      "SELECT t.id, d FROM t JOIN n ON n.id <= 2",
    ]) {
      const stop = new AbortController(),
        reason = new Error("cancelled");
      let turns = 0;
      const timer = setInterval(() => {
        if (++turns === 5) stop.abort(reason);
      }, 10);
      try {
        const sql = `WITH RECURSIVE t(id, d) AS (SELECT 1, 0::bigint UNION ALL ${step}) SELECT count(*) FROM t`;
        const error: unknown = await core
          .execute(sql, [], stop.signal)
          .catch((caught: unknown) => caught);
        expect(classifyError(error).sqlState, step).toBe("57014");
        expect(turns).toBeGreaterThanOrEqual(5);
      } finally {
        clearInterval(timer);
      }
      expect(core.spill.bytesInUse).toBe(0);
    }
  }, 60_000);
});

describe("recursive joins under a 32 MiB cap", () => {
  it.each(seedsFor("next-recursive-join-spill", [0xc111, 0xc112]))(
    "spills work rows and build sides, and refuses a UNION that cannot fit (seed %i)",
    async (seed) => {
      const pg = new PGlite();
      await pg.waitReady;
      const core = await openCore(32 * MIB);
      try {
        for (const sql of [
          "CREATE TABLE node (id INTEGER PRIMARY KEY, parent INTEGER, label TEXT, w NUMERIC(12,3))",
          "INSERT INTO node SELECT g, CASE WHEN g <= 4 THEN NULL ELSE 1 + g % 97 END, repeat(chr(97 + g % 26), 40 + g % 300), (g % 1000) / 8.0 FROM generate_series(1, 40000) g",
        ]) {
          await pg.exec(sql);
          await core.execute(sql);
        }
        await flush(core);
        let spilledRows = 0,
          spilledBuilds = 0;
        await fc.assert(
          fc.asyncProperty(
            fc.integer({ min: 20_000, max: 40_000 }),
            fc.integer({ min: 1, max: 3 }),
            async (rows, levels) => {
              // Wide rows from level to level.
              const wide = `WITH RECURSIVE t(id, d, label, w) AS (SELECT id, 0, label, w::numeric FROM node WHERE id <= ${String(rows)} UNION ALL SELECT t.id, d + 1, t.label || n.id::text, t.w + n.w FROM t JOIN node n ON n.id = 1 + t.id % 50 WHERE d < ${String(levels)}) SELECT d, count(*)::text AS n, sum(length(label))::text AS bytes, sum(w)::text AS w, min(label) AS low FROM t GROUP BY d`;
              expect(await engineRows(core, wide)).toEqual(bag((await pg.query(wide)).rows));
              const spilled = (op: string) =>
                (core.lastProfile?.operators ?? [])
                  .filter((operator) => operator.op === op)
                  .reduce((sum, operator) => sum + operator.spilledBytes, 0);
              if (spilled("recursive") > 0) spilledRows++;
              // A build side larger than memory, probed at every level.
              const build = `WITH RECURSIVE t(id, d, seen) AS (SELECT id, 0, 0 FROM node WHERE id <= 50 UNION ALL SELECT 1 + (n.id * 7) % 40000, d + 1, length(n.label || n.other) FROM t JOIN (SELECT id, label, label || '-' || id::text AS other FROM node WHERE id <= ${String(rows)}) n ON n.id + 0 = t.id WHERE d < ${String(levels + 2)}) SELECT d, count(*)::text AS n, sum(seen)::text AS s, sum(id)::text AS ids FROM t GROUP BY d`;
              expect(await engineRows(core, build)).toEqual(bag((await pg.query(build)).rows));
              if (spilled("join") > 0) spilledBuilds++;
            },
          ),
          {
            seed,
            interruptAfterTimeLimit: 180_000,
            markInterruptAsFailure: true,
            numRuns: 3,
            examples: [[40_000, 3]],
          },
        );
        expect(spilledRows).toBeGreaterThan(0);
        expect(spilledBuilds).toBeGreaterThan(0);
        // Every row of a UNION stays in memory: past the cap the query is refused, not wrong.
        const union =
          "WITH RECURSIVE t(id, label) AS (SELECT id, label FROM node UNION SELECT id, label || 'x' FROM t WHERE length(label) < 2000) SELECT count(*) FROM t";
        const error: unknown = await engineRows(core, union).catch((caught: unknown) => caught);
        expect(classifyError(error).sqlState).toBe("53200");
        expect(core.harness.governor.peakBytes).toBeLessThanOrEqual(32 * MIB);
        expect(core.spill.bytesInUse).toBe(0);
      } finally {
        await core.close();
        await pg.close();
      }
      expect(core.harness.governor.usedBytes).toBe(0);
    },
    240_000,
  );
});

// Law: next/memory-values.ts, `MemoryAdmissionError.overCap`: a caller may try a refused statement
// again when it is false, and must not when it is true.
it("a refused UNION says whether its memory is held by others", async () => {
  const core = await new StorageCore().open(),
    prepare = core.executor.prepare.bind(core.executor);
  let governor = new Governor(32 * MIB);
  core.executor.prepare = (plan) => {
    const prepared = prepare(plan);
    return { ...prepared, execute: (request) => prepared.execute({ ...request, governor }) };
  };
  const union = (levels: number) =>
    core
      .execute(
        `WITH RECURSIVE r(i, s) AS (SELECT 1, repeat('a', 1000) UNION SELECT i + 1, repeat('a', 1000) || i FROM r WHERE i < ${String(levels)}) SELECT count(*) FROM r`,
      )
      .catch((error: unknown) => error);
  try {
    expect(await union(2_000)).toHaveProperty("batches");
    // Alone, whether the table is too large for the cap or only beside the rest of its statement.
    let refused = 0;
    for (const cap of [16, 20, 24, 28, 32]) {
      governor = new Governor(cap * MIB);
      const outcome = await union(12_000);
      if (!(outcome instanceof Error)) continue;
      expect(outcome, `${String(cap)} MiB`).toMatchObject({ sqlState: "53200", overCap: true });
      refused++;
    }
    expect(refused).toBeGreaterThan(2);
    governor = new Governor(32 * MIB);
    const other = await governor.admit({
      label: "other",
      minimumBytes: 16 * MIB,
      spillable: false,
    });
    expect(await union(2_000)).toMatchObject({ sqlState: "53200", overCap: false });
    other.close();
    expect(await union(2_000)).toHaveProperty("batches");
    expect(governor.usedBytes).toBe(0);
  } finally {
    await core.close();
  }
});

it("refreshes a live recursion when any table it reads changes", async () => {
  const active = await setup();
  try {
    const { client } = active;
    for (const sql of [
      "CREATE TABLE n (id INTEGER PRIMARY KEY, parent INTEGER)",
      "CREATE TABLE allowed (id INTEGER PRIMARY KEY)",
      "INSERT INTO n VALUES (1, NULL), (2, 1), (3, 2)",
      "INSERT INTO allowed VALUES (1), (2), (3), (4)",
    ])
      await client.query(sql);
    const sql =
      "WITH RECURSIVE t(id) AS (SELECT id FROM n WHERE parent IS NULL UNION SELECT n.id FROM t JOIN n ON n.parent = t.id WHERE EXISTS (SELECT 1 FROM allowed a WHERE a.id = n.id)) SELECT id FROM t ORDER BY id";
    let rows: unknown = null;
    const errors: Error[] = [];
    const handle = client.subscribeLive(sql, [], {
      onResult: (result) => {
        rows = result.rows();
      },
      onError: (error) => {
        errors.push(error);
      },
    });
    const shows = async (expected: unknown) => {
      await publicationTurn();
      await until(() => JSON.stringify(rows) === JSON.stringify(expected) || errors.length > 0);
      expect(errors).toEqual([]);
      expect((await client.query(sql)).rows()).toEqual(expected);
    };
    await shows([[1], [2], [3]]);
    await client.query("INSERT INTO n VALUES (4, 3)");
    await shows([[1], [2], [3], [4]]);
    await client.query("DELETE FROM allowed WHERE id = 3");
    await shows([[1], [2]]);
    await client.query("UPDATE n SET parent = 2 WHERE id = 4");
    await shows([[1], [2], [4]]);
    handle.close();
  } finally {
    await active.close();
  }
}, 60_000);
