/**
 * Every failure of `Lowerer.lower` carries PostgreSQL's SQLSTATE (lower/errors.ts): syntax errors
 * (42601), unknown relations (42P01), columns (42703), functions (42883) and types (42704), and
 * the other compile-error classes the front end raises. Each case runs in PGlite and through
 * lowering (pglite-oracle.ts), and the codes must match.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  createReach,
  FRAME_OFFSET_STATES,
  FRAME_METADATA_STATES,
  HAVING_NAME_STATES,
  RANGE_DECIMAL_STATES,
  REFERENCE_DECIMAL_ARITH_STATES,
} from "../../testing/reach.js";
import { PlanningError } from "../lower/errors.js";
import { check, nextOutcome, pgOutcome } from "./pglite-oracle.js";
import { LoweredDatabase } from "./lowering-harness.js";

let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
});

const SETUP = [
  "CREATE TABLE a (id integer, v integer)",
  "CREATE TABLE b (id integer, v integer)",
  "CREATE VIEW va AS SELECT id FROM a",
  "CREATE SEQUENCE s",
];

describe("lowering's errors carry PostgreSQL's SQLSTATE", () => {
  it("syntax errors are 42601", async () => {
    await check(pg, SETUP, [
      { sql: "SELEC 1" },
      { sql: "SELECT FROM WHERE" },
      { sql: "SELECT (1" },
      { sql: "SELECT 1 +" },
      { sql: "SELECT 'abc" },
      { sql: "INSERT INTO a VALUES (1, 2" },
      { sql: "CREATE TABLE (id int)" },
      { sql: "SELECT id FROM a UNION SELECT id, v FROM b" },
      { sql: "BEGIN QUICKLY" },
      { sql: "START WORK" },
      { sql: "COMMIT QUICKLY" },
    ]);
  });

  it("unknown relations are 42P01, wherever they are named", async () => {
    await check(pg, SETUP, [
      { sql: "SELECT * FROM missing" },
      { sql: "SELECT id FROM missing" },
      { sql: "SELECT * FROM a JOIN missing m ON m.id = a.id" },
      { sql: "SELECT x.id FROM a" },
      { sql: "SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.id = a.id AND z.v = 1)" },
      { sql: "INSERT INTO missing VALUES (1)" },
      { sql: "UPDATE missing SET id = 1" },
      { sql: "DELETE FROM missing" },
      { sql: "DROP TABLE missing" },
      { sql: "DROP VIEW missing" },
      { sql: "CREATE INDEX i ON missing (id)" },
      { sql: "ALTER TABLE missing ADD COLUMN c integer" },
      { sql: "SELECT nextval('missing')" },
    ]);
  });

  it("unknown columns, functions and types: 42703, 42883, 42704", async () => {
    await check(pg, SETUP, [
      { sql: "SELECT nope FROM a" },
      { sql: "SELECT a.nope FROM a" },
      { sql: "UPDATE a SET nope = 1" },
      { sql: "INSERT INTO a (nope) VALUES (1)" },
      { sql: "SELECT id FROM a ORDER BY nope" },
      { sql: "CREATE INDEX i ON a (nope)" },
      { sql: "SELECT nofunc(1)" },
      { sql: "SELECT abs('x', 1)" },
      { sql: "SELECT length(1, 2, 3)" },
      { sql: "SELECT is_json('1')" },
      { sql: "SELECT is_json(id) FROM a" },
      // The names the parser gives to operators are no functions.
      { sql: "SELECT MINNOW_JSON_GET('{}', 'a')" },
      { sql: "SELECT MINNOW_JSON_GET_TEXT('{}', 'a')" },
      { sql: "SELECT sum(id, id) FROM a" },
      { sql: "SELECT CAST(1 AS notatype)" },
      { sql: "SELECT 1::notatype" },
      { sql: "CREATE TABLE t (c notatype)" },
    ]);
  });

  it("an argument without a type is refused where it alone gives the call its type", async () => {
    const calls: Record<string, (x: string) => string> = {};
    for (const fn of ["lag", "lead", "first_value", "last_value"])
      calls[fn] = (x) => `${fn}(${x}) OVER (ORDER BY id)`;
    for (const fn of ["any_value", "array_agg", "json_agg", "jsonb_agg", "jsonb_agg_strict"])
      calls[fn] = (x) => `${fn}(${x})`;
    for (const fn of ["min", "max", "count", "sum", "avg"]) calls[fn] = (x) => `${fn}(${x})`;
    Object.assign(calls, {
      "lag, offset": (x: string) => `lag(${x}, 1) OVER (ORDER BY id)`,
      "lag, default": (x: string) => `lag(${x}, 1, ${x}) OVER (ORDER BY id)`,
      nth_value: (x: string) => `nth_value(${x}, 1) OVER (ORDER BY id)`,
      "sum over": (x: string) => `sum(${x}) OVER (ORDER BY id)`,
      "any_value filter": (x: string) => `any_value(${x}) FILTER (WHERE id > 0)`,
      mode: (x: string) => `mode() WITHIN GROUP (ORDER BY ${x})`,
      percentile_disc: (x: string) => `percentile_disc(0.5) WITHIN GROUP (ORDER BY ${x})`,
    });
    const next = new LoweredDatabase();
    for (const sql of SETUP) next.execute(sql);
    await pg.exec("CREATE TABLE IF NOT EXISTS public.typed (id integer, v integer)");
    next.execute("CREATE TABLE typed (id integer, v integer)");
    const untyped = ["'x'", "('x')", "E'x'", "''", "NULL"];
    const typed = [
      "'x'::text",
      "NULL::integer",
      "v",
      "1",
      "1.5",
      "DATE '2024-01-01'",
      "'a' || 'b'",
    ];
    let refused = 0;
    for (const [name, call] of Object.entries(calls))
      for (const argument of [...untyped, ...typed]) {
        const sql = `SELECT ${call(argument)} FROM typed`;
        const expected = await pg.query(sql.replace("typed", "public.typed")).then(
          () => null,
          (error: unknown) => (error as { code: string }).code,
        );
        let actual: string | null = null;
        try {
          next.lower(sql);
        } catch (error) {
          actual = (error as PlanningError).sqlState;
        }
        expect(actual, `${name}: ${sql}`).toBe(expected);
        if (expected === "42804" || expected === "42725") refused++;
      }
    expect(refused).toBeGreaterThan(70);
  });

  it("the other compile-error classes", async () => {
    await check(pg, SETUP, [
      { sql: "SELECT id FROM a, b" },
      { sql: "CREATE TABLE t (c integer, c integer)" },
      { sql: "CREATE TABLE a (id integer)" },
      { sql: "CREATE VIEW va AS SELECT 1" },
      { sql: "CREATE SEQUENCE s" },
      { sql: "SELECT id FROM a GROUP BY v" },
      { sql: "SELECT sum(sum(id)) FROM a" },
      { sql: "SELECT id FROM a WHERE sum(id) > 1" },
      { sql: "SELECT v FROM a HAVING v > 1" },
      { sql: "SELECT id, count(*) FROM a GROUP BY id HAVING v > 1" },
      { sql: "SELECT id FROM a WHERE row_number() OVER () > 1" },
      { sql: "SELECT sum(v) OVER (GROUPS UNBOUNDED PRECEDING) FROM a" },
      { sql: "UPDATE a SET v = 1 FROM a WHERE a.id = 1" },
      { sql: "DELETE FROM a USING a WHERE a.id = 1" },
      { sql: "SELECT 'x'::integer" },
      { sql: "SELECT id FROM a WHERE id = 'x'" },
    ]);
  });

  it("keeps the parser's position and the original error, and refuses with 0A000", () => {
    const next = new LoweredDatabase();
    for (const sql of SETUP) next.execute(sql);
    const failure = (sql: string): PlanningError => {
      try {
        next.lower(sql);
      } catch (error) {
        if (error instanceof PlanningError) return error;
        throw error;
      }
      throw new Error(`${sql} lowered`);
    };
    const syntax = failure("SELEC 1");
    expect([syntax.sqlState, syntax.position]).toEqual(["42601", { offset: 0, length: 5 }]);
    expect((syntax.cause as Error).name).toBe("SqlCompileError");
    // Shapes the front end refuses though PostgreSQL accepts them: feature not supported.
    expect(
      failure("SELECT id FROM a WHERE v > (SELECT max(b.v + random()) FROM b WHERE b.id = a.id)")
        .sqlState,
    ).toBe("0A000");
    expect(
      failure(
        "SELECT id FROM a WHERE v > (SELECT count(*) FROM b FULL JOIN a c ON c.id = b.id WHERE b.v + 0 = a.v)",
      ).sqlState,
    ).toBe("0A000");
  });
});

describe("transaction modes (ruling R11.2, review B6-p2b-2 findings 1 and 2)", () => {
  /** PostgreSQL's access mode after `begin` (on / off), or its SQLSTATE. */
  const pgMode = async (begin: string): Promise<string> => {
    try {
      await pg.exec(begin);
      const shown = await pg.query<{ transaction_read_only: string }>("SHOW transaction_read_only");
      return shown.rows[0]?.transaction_read_only ?? "missing";
    } catch (error) {
      return String((error as { code?: string }).code);
    } finally {
      await pg.exec("ROLLBACK");
    }
  };
  const ourMode = (next: LoweredDatabase, begin: string): string => {
    try {
      const lowered = next.lower(begin);
      if (lowered.kind !== "transactionControl") return lowered.kind;
      return lowered.readOnly ? "on" : "off";
    } catch (error) {
      return error instanceof PlanningError ? error.sqlState : String(error);
    }
  };

  it("BEGIN and START TRANSACTION apply the last access mode written, as PostgreSQL", async () => {
    const next = new LoweredDatabase();
    for (const begin of [
      "BEGIN",
      "BEGIN READ ONLY",
      "BEGIN READ WRITE",
      "BEGIN READ ONLY READ WRITE",
      "BEGIN READ ONLY, READ WRITE",
      "BEGIN READ WRITE, READ ONLY",
      "BEGIN TRANSACTION READ ONLY",
      "BEGIN WORK ISOLATION LEVEL READ COMMITTED READ ONLY",
      "START TRANSACTION READ ONLY",
      "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY, NOT DEFERRABLE",
      "BEGIN -- READ ONLY\n",
      "BEGIN /* READ ONLY */ READ WRITE",
      "BEGIN 'READ ONLY'",
      "BEGIN ONLY READ",
      "BEGIN READ",
      "BEGIN READ ONLY,",
      "BEGIN , READ ONLY",
    ])
      expect(ourMode(next, begin), begin).toBe(await pgMode(begin));
  });

  it("SET TRANSACTION is a typed instruction carrying its modes, never a no-op", async () => {
    const next = new LoweredDatabase();
    for (const set of [
      "SET TRANSACTION READ ONLY",
      "SET TRANSACTION READ WRITE",
      "SET TRANSACTION READ ONLY, READ WRITE",
      "SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY",
    ]) {
      const lowered = next.lower(set);
      if (lowered.kind !== "transactionControl") throw new Error(`${set}: ${lowered.kind}`);
      expect(lowered.action, set).toBe("setTransaction");
      expect(lowered.controlsTransaction, set).toBe(true);
      // PostgreSQL's mode after BEGIN; SET TRANSACTION … inside the transaction.
      await pg.exec("BEGIN");
      await pg.exec(set);
      const shown = await pg.query<{ transaction_read_only: string }>("SHOW transaction_read_only");
      await pg.exec("ROLLBACK");
      expect(lowered.modes.readOnly ? "on" : "off", set).toBe(shown.rows[0]?.transaction_read_only);
    }
    const modes = next.lower("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
    expect(modes.kind === "transactionControl" ? modes.modes : null).toEqual({
      readOnly: null,
      isolation: "repeatable read",
      deferrable: null,
    });
    // Forms that cannot be honoured are refused, not acknowledged.
    expect(ourMode(next, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")).toBe("0A000");
    expect(ourMode(next, "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")).toBe("0A000");
    expect(ourMode(next, "SET TRANSACTION")).toBe("42601");
  });
});

describe("HAVING names and frame offsets (review B6-p2b-3 finding 3)", () => {
  /** A fresh schema in both with `setup`; the lowered database. */
  const fixture = async (setup: readonly string[]): Promise<LoweredDatabase> => {
    await pg.exec("DROP SCHEMA IF EXISTS hf CASCADE; CREATE SCHEMA hf; SET search_path TO hf");
    const next = new LoweredDatabase();
    for (const sql of setup) {
      await pg.exec(sql);
      next.execute(sql);
    }
    return next;
  };
  const DATA = [
    "CREATE TABLE a (id integer, v integer)",
    "CREATE TABLE b (id integer, w integer)",
    "CREATE TABLE e (id integer, v integer)",
    "INSERT INTO a VALUES (1, 10), (2, 20), (2, 5)",
    "INSERT INTO b VALUES (1, 7)",
    // A NUMERIC key, where a RANGE offset is NUMERIC too and keeps its exact sign (review
    // B6-p2b-5: -1e-400 is negative).
    "CREATE TABLE n (id integer, v numeric)",
    "INSERT INTO n VALUES (1, 1.5), (2, 2), (2, NULL)",
  ];

  it("a HAVING name is checked as PostgreSQL checks it: unknown 42703 before ungrouped 42803", async () => {
    const next = await fixture(DATA);
    const reach = createReach("HAVING names", HAVING_NAME_STATES);
    const names = ["id", "v", "nope", "NOPE", "a.id", "a.v", "a.nope", "z.v", "b.w"];
    const conditions = [
      (n: string) => `${n} > 0`,
      (n: string) => `0 < ${n}`,
      (n: string) => `${n} IS NOT NULL`,
      (n: string) => `sum(${n}) > 0`,
    ];
    const sources = ["a", "a JOIN b ON b.id = a.id"];
    const failures: string[] = [];
    for (const from of sources)
      for (const name of names)
        for (const condition of conditions) {
          reach.beginHistory();
          const sql = `SELECT a.id FROM ${from} GROUP BY a.id HAVING ${condition(name)} ORDER BY a.id`;
          const expected = await pgOutcome(pg, sql);
          const actual = nextOutcome(next, sql);
          if (JSON.stringify(actual) !== JSON.stringify(expected)) {
            failures.push(
              `${sql}\n  pglite: ${JSON.stringify(expected)}\n  next: ${JSON.stringify(actual)}`,
            );
            continue;
          }
          const state = "error" in expected ? expected.error : "accepted";
          reach.reach(
            state === "accepted"
              ? "accepted"
              : state === "42703"
                ? "unknown column"
                : state === "42803"
                  ? "ungrouped column"
                  : "unknown table",
          );
        }
    expect(failures.join("\n")).toBe("");
    reach.assertReached();
  });

  it("keeps basic NUMERIC arithmetic exact after typed front-end folding", async () => {
    const next = await fixture([]);
    const reach = createReach<string>(
      "reference decimal arithmetic",
      REFERENCE_DECIMAL_ARITH_STATES,
    );
    const inputs = [
      "0.100000000000000001",
      "9007199254740993",
      "-9223372036854775808.5",
      "Infinity",
      "-Infinity",
      "NaN",
      "0",
    ];
    const cases: Array<{ op: string; a: string; b?: string; expression: string }> = [];
    const numeric = (text: string) => `CAST('${text}' AS NUMERIC)`;
    for (const a of inputs) {
      for (const b of ["0", "1", "-1", "0.000000000000000001"])
        for (const [op, symbol] of [
          ["add", "+"],
          ["sub", "-"],
          ["mul", "*"],
        ])
          cases.push({
            op: op ?? "",
            a,
            b,
            expression: `${numeric(a)} ${symbol ?? ""} ${numeric(b)}`,
          });
      cases.push(
        { op: "neg", a, expression: `-${numeric(a)}` },
        { op: "abs", a, expression: `abs(${numeric(a)})` },
      );
    }
    expect(cases.length).toBe(98);
    for (const test of cases) {
      reach.beginHistory();
      const sql = `SELECT CAST((${test.expression}) AS TEXT) AS value`;
      expect(nextOutcome(next, sql), sql).toEqual(await pgOutcome(pg, sql));
      reach.reach(test.op);
      reach.reach(/Infinity|NaN/u.test(test.a) ? "special" : "finite");
      if (test.a === "0" || test.b === "0") reach.reach("zero");
      if (/9007|9223/u.test(test.a)) reach.reach("large");
      if (test.a.includes(".") || test.b?.includes(".") === true) reach.reach("fractional");
    }
    reach.assertReached();
  });

  it("keeps decimal NUMERIC RANGE distances exact across frames and parser clones", async () => {
    const reach = createReach<string>("exact RANGE distances", RANGE_DECIMAL_STATES);
    const failures: string[] = [];
    const offsets = [
      "0.100000000000000001",
      "9007199254740991.5",
      "9007199254740992.5",
      "9007199254740993.0",
      "9.007199254740993e15",
      "9223372036854775807.5",
      "9223372036854775808.0",
    ];
    const bounds = [
      (offset: string) => `${offset} PRECEDING`,
      (offset: string) => `BETWEEN ${offset} PRECEDING AND CURRENT ROW`,
      (offset: string) => `BETWEEN CURRENT ROW AND ${offset} FOLLOWING`,
    ];
    for (const distance of [
      "0.100000000000000001",
      "9007199254740992",
      "9007199254740993",
      "9223372036854775808",
    ]) {
      const next = await fixture([
        "CREATE TABLE n (id integer, v numeric)",
        `INSERT INTO n VALUES (1, -${distance}), (2, 0), (3, ${distance})`,
      ]);
      for (const offset of offsets)
        for (const bound of bounds) {
          const inner = `SELECT id, count(*) OVER (ORDER BY v RANGE ${bound(offset)}) AS n FROM n`;
          const shapes = [
            ["direct frame", `${inner} ORDER BY id`],
            ["CTE clone", `WITH c AS (${inner}) SELECT * FROM c ORDER BY id`],
            ["derived frame", `SELECT * FROM (${inner}) d ORDER BY id`],
          ] as const;
          for (const [shape, sql] of shapes) {
            reach.beginHistory();
            const expected = await pgOutcome(pg, sql);
            const actual = nextOutcome(next, sql);
            if ("rows" in expected && JSON.stringify(actual) === JSON.stringify(expected)) {
              reach.reach(shape);
              reach.reach(
                distance.startsWith("0.")
                  ? "fractional distance"
                  : distance === "9223372036854775808"
                    ? "2^63 distance"
                    : "2^53 distance",
              );
            } else
              failures.push(
                `${distance}: ${sql}\nPG ${JSON.stringify(expected)}\nnext ${JSON.stringify(actual)}`,
              );
          }
        }
      const small = "count(*) OVER (ORDER BY v RANGE 9007199254740992.0 PRECEDING)";
      const large = "count(*) OVER (ORDER BY v RANGE 9007199254740993.0 PRECEDING)";
      const sql = `SELECT id, ${small} AS a, ${large} AS b FROM n ORDER BY ${small}, id DESC`;
      const expected = await pgOutcome(pg, sql);
      const actual = nextOutcome(next, sql);
      if ("rows" in expected && JSON.stringify(actual) === JSON.stringify(expected))
        reach.reach("adjacent frame identity");
      else failures.push(`${sql}\nPG ${JSON.stringify(expected)}\nnext ${JSON.stringify(actual)}`);
    }
    expect(failures.join("\n")).toBe("");
    reach.assertReached();
  });

  it("keeps exact integers and numeric literal types through frame clones", async () => {
    const next = await fixture([
      "CREATE TABLE a (id integer, v bigint)",
      "INSERT INTO a VALUES (1, 1), (2, 2), (3, 3)",
    ]);
    const reach = createReach<string>("private frame metadata", FRAME_METADATA_STATES);
    const failures: string[] = [];
    for (const [unit, offset, state] of [
      ["ROWS", "9223372036854775807", "exact ROWS"],
      ["GROUPS", "9223372036854775807", "exact GROUPS"],
      ["RANGE", "9223372036854775807", "exact RANGE"],
      ["RANGE", "0.5", "numeric RANGE refusal"],
      ["RANGE", "0.0", "numeric RANGE refusal"],
    ] as const)
      for (const bound of [
        `${offset} PRECEDING`,
        `BETWEEN ${offset} PRECEDING AND CURRENT ROW`,
        `BETWEEN CURRENT ROW AND ${offset} FOLLOWING`,
      ]) {
        const inner = `SELECT id, count(*) OVER (ORDER BY v ${unit} ${bound}) AS n FROM a`;
        for (const [shape, sql] of [
          ["direct", `${inner} ORDER BY id`],
          ["CTE", `WITH c AS (${inner}) SELECT * FROM c ORDER BY id`],
          ["derived", `SELECT * FROM (${inner}) d ORDER BY id`],
        ] as const) {
          reach.beginHistory();
          const expected = await pgOutcome(pg, sql);
          const actual = nextOutcome(next, sql);
          if (JSON.stringify(actual) === JSON.stringify(expected)) {
            reach.reach(state);
            reach.reach(shape);
          } else
            failures.push(`${sql}\nPG ${JSON.stringify(expected)}\nnext ${JSON.stringify(actual)}`);
        }
      }
    expect(failures.join("\n")).toBe("");
    reach.assertReached();
  });

  it("an invalid frame offset is 22004 or 22013, as PostgreSQL", async () => {
    const next = await fixture(DATA);
    const reach = createReach("frame offsets", FRAME_OFFSET_STATES);
    const offsets = [
      "-1",
      "- 2",
      "NULL",
      "0",
      "1",
      "'1'",
      "INTERVAL '1 day'",
      // Review B6-p2b-4: a sign is not a value. Signed zeros are zero; ROWS / GROUPS round a
      // numeric literal half away from zero before the sign check (-0.4 is 0, -0.5 is -1).
      "-0",
      "- 0",
      "-0.0",
      "-0e4",
      "+1",
      "0.4",
      "-0.4",
      "-0.5",
      "1.5",
      // Review B6-p2b-5: sign and zero from the digits, past what a double holds.
      "1e-400",
      "-1e-400",
      "1e400",
      "-0e-400",
      // Review B6-p2b-6: the signed bigint range, [-2^63, 2^63 - 1], exactly, with the rounding
      // neighbourhoods on both sides.
      "9223372036854775807",
      "9223372036854775807.4",
      "9223372036854775807.5",
      "9223372036854775808",
      "-9223372036854775807",
      "-9223372036854775808",
      "-9223372036854775807.5",
      "-9223372036854775808.4",
      "-9223372036854775808.5",
      "-9223372036854775809",
    ];
    const bounds = [
      (o: string) => `BETWEEN ${o} PRECEDING AND CURRENT ROW`,
      (o: string) => `BETWEEN CURRENT ROW AND ${o} FOLLOWING`,
      (o: string) => `${o} PRECEDING`,
    ];
    const failures: string[] = [];
    for (const table of ["a", "e", "n"])
      for (const unit of ["ROWS", "RANGE", "GROUPS"])
        for (const offset of offsets)
          for (const bound of bounds) {
            reach.beginHistory();
            const sql = `SELECT id, count(*) OVER (ORDER BY v ${unit} ${bound(offset)}) AS n FROM ${table} ORDER BY id, n`;
            const expected = await pgOutcome(pg, sql);
            const actual = nextOutcome(next, sql);
            if (JSON.stringify(actual) === JSON.stringify(expected)) {
              const state = "error" in expected ? expected.error : "accepted";
              if (state === "accepted" && /^- ?0/u.test(offset))
                reach.reach("signed zero accepted");
              if (state === "accepted" && unit !== "RANGE" && offset.includes("."))
                reach.reach("rounded offset accepted");
              if (state === "0A000") reach.reach("numeric offset on an integer key");
              if (state === "22003") reach.reach("bigint out of range");
              if (state === "accepted" && offset.startsWith("9223372036854775807"))
                reach.reach("bigint maximum accepted");
              if (state === "22013" && offset.startsWith("-922337203685477580"))
                reach.reach("bigint minimum negative");
              if (state === "accepted" && offset === "'1'") reach.reach("string offset accepted");
              if (offset.startsWith("INTERVAL")) reach.reach("interval offset refused");
              if (state === "accepted") reach.reach("accepted");
              else if (state === "22004") reach.reach("null offset");
              else if (state === "22013") reach.reach("negative offset");
              continue;
            }
            failures.push(
              `${sql}\n  pglite: ${JSON.stringify(expected)}\n  next: ${JSON.stringify(actual)}`,
            );
          }
    expect(failures.join("\n")).toBe("");
    // All 810 original cases now require PostgreSQL agreement; the resolved sign/type
    // precedence and empty-input RANGE mismatches are no longer accepted exemptions.
    reach.assertReached();
  });
});
