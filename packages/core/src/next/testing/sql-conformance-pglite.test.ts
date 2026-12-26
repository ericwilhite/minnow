/**
 * The generated SQL conformance corpus (testing/conformance-cases.ts) in PostgreSQL and in the
 * engine: the same output names, column types, values and row order. PostgreSQL is the authority.
 *
 * `MINNOW_SEED` replays one seed, which draws the rows and the statements together.
 */
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { NUL } from "../../display-names.js";
import { buildCorpus, combinationCases } from "../../testing/conformance-cases.js";
import { buildFixture, type Case, dims, wallClockText } from "../../testing/conformance-source.js";
import { positionalToNumbered } from "../../testing/oracle.js";
import {
  CORRELATED_AGGREGATE_EXPRESSION_STATES,
  CORRELATED_AGGREGATE_STATES,
  createReach,
  DISTINCT_ON_STATES,
  EXISTS_AGGREGATE_STATES,
  QUALIFIED_ORDER_STATES,
  REFUSAL_STATES,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { PG_EPOCH_UNIX_MICROS } from "../temporal.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { PostgresPair } from "./postgres-pair.test-support.js";

const DEFAULT_SEED = 0xc0ffee,
  DEFAULT_ROWS_SEED = 0x5eed;

/**
 * Cases the engine refuses with 0A000, which the feature matrix documents. A case that starts to
 * work fails here, so the list only holds what is still refused.
 */
const UNSUPPORTED: readonly RegExp[] = [
  /TO_JSON\(TIME /u,
  // An ordered-set aggregate beside an ordinary one in the same query.
  /PERCENTILE_CONT.*(?:AVG|COUNT)\(|(?:AVG|COUNT)\(.*PERCENTILE_CONT/u,
];

const FLOAT8 = 701;

const text = (value: string | null): string =>
  value === null ? "NULL" : `'${value.replaceAll("'", "''")}'`;

async function openFixture(rowsSeed: number): Promise<PostgresPair> {
  const pair = await PostgresPair.open();
  pair.core.statementTime = BigInt(Date.now()) * 1000n - PG_EPOCH_UNIX_MICROS;
  await pair.run(
    "CREATE TABLE data (id INTEGER PRIMARY KEY, region TEXT, amount DOUBLE PRECISION, active BOOLEAN, joined TIMESTAMPTZ, label TEXT, noted TIMESTAMP)",
  );
  await pair.run("CREATE TABLE dims (region TEXT, label TEXT, rank DOUBLE PRECISION)");
  const rows = buildFixture(rowsSeed).map(
    (row) =>
      `(${String(row.id)}, ${text(row.region)}, ${String(row.amount)}, ${String(row.active)}, ${text(row.joined?.toISOString() ?? null)}, ${text(row.label)}, ${text(wallClockText(row.noted))})`,
  );
  await pair.run(`INSERT INTO data VALUES ${rows.join(", ")}`);
  await pair.run(
    `INSERT INTO dims VALUES ${dims.map((dim) => `(${text(dim.region)}, ${text(dim.label)}, ${String(dim.rank)})`).join(", ")}`,
  );
  await pair.store();
  return pair;
}

/** What differs between the two answers to one case, or null; and PostgreSQL's SQLSTATE. */
async function compare(
  pair: PostgresPair,
  testCase: Case,
): Promise<{ difference: string | null; sqlState?: string | undefined }> {
  const sql = positionalToNumbered(testCase.sql),
    params = testCase.params ?? [],
    expected = await pair.postgres(sql, params),
    actual = await pair.engine(sql, params);
  const answer = ({ error, names = [], types, rows = [] }: typeof expected) => {
    if (error !== undefined) return { error };
    // Doubles to 12 digits: the last ones depend on the order an aggregate adds in.
    const lines = (rows as unknown[][]).map((row) =>
      JSON.stringify(
        row.map((value, at) =>
          types?.[at] === FLOAT8 && value !== null ? Number(value).toPrecision(12) : value,
        ),
      ),
    );
    return {
      // The engine numbers a repeated output name behind a NUL.
      names: names.map((name) => name.split(NUL)[0]),
      types,
      rows: testCase.ordered ? lines : lines.sort(),
    };
  };
  const wanted = JSON.stringify(answer(expected)),
    got = JSON.stringify(answer(actual));
  if (wanted === got) return { difference: null, sqlState: expected.error };
  let at = 0;
  while (wanted[at] === got[at]) at += 1;
  const around = (value: string) => value.slice(Math.max(0, at - 60), at + 120);
  const shown = ({ error, message = "" }: typeof expected, answered: string) =>
    error === undefined ? around(answered) : `${error} ${message}`;
  return {
    difference: `${sql} :: ${JSON.stringify(params)}\n  postgres: ${shown(expected, wanted)}\n  engine:   ${shown(actual, got)}`,
  };
}

describe("the generated conformance corpus against PostgreSQL", () => {
  it.each(seedsFor("sql-conformance", [DEFAULT_SEED]))(
    "seed %i",
    async (seed) => {
      const pair = await openFixture(seed === DEFAULT_SEED ? DEFAULT_ROWS_SEED : seed);
      const corpus = buildCorpus(seed).filter((testCase) => testCase.minnowOnly !== true);
      const failures: string[] = [],
        reached = new Set<string>(),
        refused = new Set<RegExp>();
      try {
        for (const testCase of corpus) {
          const unsupported = UNSUPPORTED.find((form) => form.test(testCase.sql));
          if (unsupported !== undefined) {
            const { error } = await pair.engine(
              positionalToNumbered(testCase.sql),
              testCase.params ?? [],
            );
            if (error === "0A000") refused.add(unsupported);
            else failures.push(`${testCase.sql}\n  is not refused with 0A000 any more`);
            continue;
          }
          const { difference } = await compare(pair, testCase);
          if (difference !== null) failures.push(difference);
          else for (const state of testCase.reach ?? []) reached.add(state);
        }
      } finally {
        await pair.close();
      }
      expect(
        failures.slice(0, 10).join("\n\n"),
        `${String(failures.length)} of ${String(corpus.length)} differ`,
      ).toBe("");
      expect(refused.size).toBe(UNSUPPORTED.length);
      for (const [campaign, states] of [
        ["sql-conformance qualified ORDER BY", QUALIFIED_ORDER_STATES],
        ["sql-conformance correlated aggregate bounds", CORRELATED_AGGREGATE_STATES],
        [
          "sql-conformance correlated aggregate expressions",
          CORRELATED_AGGREGATE_EXPRESSION_STATES,
        ],
        ["sql-conformance EXISTS over an aggregate", EXISTS_AGGREGATE_STATES],
        ["sql-conformance DISTINCT ON keys", DISTINCT_ON_STATES],
      ] as const) {
        const reach = createReach<string>(campaign, states);
        reach.recordHistory(reached);
        reach.assertReached();
      }
      // Without this floor, a dropped layer would leave a corpus that still passes.
      expect(corpus.length).toBeGreaterThan(2_000);
      expect(combinationCases().length).toBeGreaterThan(400);
    },
    heavyTestTimeout(120_000),
  );
});

/** Every order of one to three different items of `pool`. */
function orders(pool: readonly string[]): string[][] {
  return pool.flatMap((a) => [
    [a],
    ...pool
      .filter((item) => item !== a)
      .flatMap((b) => [
        [a, b],
        ...pool.filter((item) => item !== a && item !== b).map((c) => [a, b, c]),
      ]),
  ]);
}

describe("refusals and orderings PostgreSQL decides", () => {
  let pair: PostgresPair;
  // A database for each test: PGlite runs out of stack after some thousand refused statements.
  beforeEach(async () => {
    pair = await openFixture(DEFAULT_ROWS_SEED);
  }, 60_000);
  afterEach(async () => {
    await pair.close();
  });

  /** Runs every statement in both. Both outcomes must occur, the refusals all with `sqlState`. */
  async function compareAll(
    campaign: string,
    sqlState: string,
    statements: readonly string[],
  ): Promise<void> {
    const reach = createReach<string>(campaign, REFUSAL_STATES),
      failures: string[] = [];
    reach.beginHistory();
    for (const sql of statements) {
      const answer = await compare(pair, { sql, ordered: true });
      if (answer.difference !== null) {
        failures.push(answer.difference);
        continue;
      }
      if (answer.sqlState !== undefined) expect(answer.sqlState, sql).toBe(sqlState);
      reach.reach(answer.sqlState === undefined ? "accepted" : "refused");
    }
    expect(
      failures.slice(0, 10).join("\n\n"),
      `${String(failures.length)} of ${String(statements.length)} differ`,
    ).toBe("");
    reach.assertReached();
  }

  it("refuses the DISTINCT ON orderings PostgreSQL refuses (42P10)", async () => {
    // transformDistinctOnClause: after an ORDER BY item that is not a DISTINCT ON expression, no
    // later item may be one, and every DISTINCT ON expression must be covered by then. Which row
    // a group keeps depends on ties, so the statements count the rows.
    const counted = (statement: string) => `SELECT COUNT(*) AS n FROM (${statement}) s`;
    const byName = ["region", "region, active", "active, region", "LOWER(region)", "1", "2, 1"],
      bySpelling = ["id % 7", "data.id % 7", "k"];
    await compareAll("sql-conformance DISTINCT ON orderings", "42P10", [
      ...byName.flatMap((keys) =>
        orders([
          "region NULLS LAST",
          "active",
          "id",
          "LOWER(region) DESC",
          "place",
          "1",
          "2 DESC",
        ]).map((order) =>
          counted(
            `SELECT DISTINCT ON (${keys}) region AS place, active, id FROM data ORDER BY ${order.join(", ")}`,
          ),
        ),
      ),
      ...bySpelling.flatMap((keys) =>
        orders(["id % 7", "data.id % 7 DESC", "k", "active", "data.region NULLS LAST"]).map(
          (order) =>
            counted(
              `SELECT DISTINCT ON (${keys}) id % 7 AS k, active FROM data ORDER BY ${order.join(", ")}`,
            ),
        ),
      ),
    ]);
  }, 60_000);

  it("orders DISTINCT over a USING join by the side that supplies the merged column", async () => {
    // The merged column is the left input's under INNER and LEFT, the right input's under RIGHT,
    // and COALESCE under FULL. DISTINCT may sort by the supplying side only.
    await compareAll(
      "sql-conformance DISTINCT over USING",
      "42P10",
      ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"].flatMap((kind) =>
        ["d.region", "m.region", "region"].flatMap((key) =>
          ["NULLS FIRST", "DESC NULLS LAST"].map(
            (direction) =>
              `SELECT DISTINCT region FROM data d ${kind} dims m USING (region) ORDER BY ${key} ${direction}`,
          ),
        ),
      ),
    );
  });

  it("refuses a FROM list that names a source twice (42712)", async () => {
    const entries = [
      "data",
      "dims",
      "data d",
      "dims d",
      "dims data",
      "data AS x",
      "dims x",
      "(SELECT 1 AS id) d",
    ];
    const joins = [
      (l: string, r: string) => `${l}, ${r}`,
      (l: string, r: string) => `${l} CROSS JOIN ${r}`,
      (l: string, r: string) => `${l} JOIN ${r} ON true`,
      (l: string, r: string) => `dims q JOIN (${l} JOIN ${r} ON true) ON true`,
    ];
    await compareAll(
      "sql-conformance duplicate FROM names",
      "42712",
      entries.flatMap((left) =>
        entries.flatMap((right) =>
          joins.map((join) => `SELECT COUNT(*) AS n FROM ${join(left, right)}`),
        ),
      ),
    );
  });

  it("applies the row window of a derived table or CTE before the outer query's conditions", async () => {
    const windows: ReadonlyArray<readonly [sql: string, ...params: number[]]> = [
        ["LIMIT 6"],
        ["OFFSET 4"],
        ["OFFSET 4 ROWS"],
        ["OFFSET ?", 4],
        ["LIMIT ?", 6],
        ["LIMIT ? OFFSET ?", 6, 3],
        ["FETCH FIRST ? ROWS ONLY", 5],
      ],
      outer: ReadonlyArray<readonly [sql: (source: string) => string, ...params: number[]]> = [
        [(source) => `SELECT d.id FROM ${source} WHERE d.region = 'west' ORDER BY d.id`],
        [
          (source) =>
            `SELECT d.id, p.label FROM ${source} JOIN data p ON p.id = d.id WHERE d.region = 'west' ORDER BY d.id`,
        ],
        [
          (source) =>
            `SELECT d.id FROM ${source} WHERE d.region = 'west' ORDER BY d.id DESC LIMIT 2`,
        ],
        [(source) => `SELECT d.id FROM ${source} ORDER BY d.id LIMIT 2 OFFSET ?`, 1],
        [(source) => `SELECT COUNT(*) AS n, MAX(d.id) AS last FROM ${source} WHERE d.id > ?`, 5],
      ];
    for (const [window, ...inner] of windows) {
      const block = `SELECT id, region, label FROM data ORDER BY id ${window}`;
      for (const [shape, ...rest] of outer)
        for (const sql of [shape(`(${block}) d`), `WITH d AS (${block}) ${shape("d")}`])
          expect(
            await pair.compare(positionalToNumbered(sql), [...inner, ...rest]),
            sql,
          ).toBeNull();
    }
  });

  it("keeps every select item when output names repeat", async () => {
    const failures: string[] = [];
    for (const sql of [
      `SELECT id AS c, amount AS c FROM data ORDER BY id`,
      `SELECT 30 AS c, 42 AS c, id FROM data ORDER BY id`,
      `SELECT id, region AS id, label AS id_2 FROM data ORDER BY 1`,
      `SELECT *, amount FROM data ORDER BY id`,
      `SELECT amount, * FROM data ORDER BY id`,
      `SELECT d.*, d.id FROM data d ORDER BY id`,
      `SELECT DISTINCT region AS r, region AS r FROM data WHERE region IS NOT NULL ORDER BY 1`,
      `SELECT region AS n, COUNT(*) AS n FROM data WHERE region IS NOT NULL GROUP BY region ORDER BY 1`,
      `SELECT * FROM (SELECT id AS c, label AS c FROM data) t ORDER BY 1`,
      `SELECT id AS c, id / 2 AS c FROM data UNION ALL SELECT 0, 0 ORDER BY 1, 2`,
    ]) {
      const { difference } = await compare(pair, { sql, ordered: true });
      if (difference !== null) failures.push(difference);
    }
    expect(failures).toEqual([]);
  });
});
