/**
 * UNION, INTERSECT and EXCEPT over every key type against PostgreSQL (PGlite), the authority for
 * equality and NULLs. PostgreSQL does not define which of two equal values (`1.0` or `1.00`) a set
 * operation keeps, so those types compare by value. The forms without ALL mostly run as a hash
 * aggregation (exec/set-operations.ts), the others on the operator that counts copies. Both must
 * agree with PostgreSQL, also after they spilled.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, SET_OPERATION_TYPES_REACH } from "../../testing/reach.js";
import { aggregateSetOperations } from "../exec/set-operations.js";
import type { Rel } from "../ir/ir.js";
import { Governor } from "../memory/governor.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";

type State = (typeof SET_OPERATION_TYPES_REACH)[number];

/** Per type: its SQL name, and an expression over the row number `g` with repeated values. */
const TYPES = {
  bool: ["BOOLEAN", "g % 2 = 0"],
  int2: ["SMALLINT", "(g % 7 - 3)::smallint"],
  int4: ["INTEGER", "g % 11 - 5"],
  int8: ["BIGINT", "(g % 5) * 9007199254740993"],
  date: ["DATE", "DATE '2024-02-27' + g % 4"],
  time: ["TIME", "('0' || g % 5 || ':30:00.25')::time"],
  timestamp: ["TIMESTAMP", "('2024-01-0' || 1 + g % 6 || ' 12:00:00.5')::timestamp"],
  uuid: ["UUID", "('00000000-0000-0000-0000-00000000000' || g % 6)::uuid"],
  text: ["TEXT", "CASE g % 5 WHEN 0 THEN '' WHEN 1 THEN 'é' ELSE 'value ' || g % 5 END"],
  varchar: ["VARCHAR(12)", "'v' || g % 5"],
  // Equal values that print differently.
  numeric: ["NUMERIC", "CASE WHEN g > 20 THEN (g % 5) + 0.00 ELSE (g % 5) + 0.0 END"],
  float8: ["DOUBLE PRECISION", "CASE WHEN g % 4 = 0 THEN -0.0::float8 ELSE (g % 4) * 0.5 END"],
  interval: [
    "INTERVAL",
    "CASE WHEN g % 3 = 0 THEN INTERVAL '1 hour' WHEN g > 20 THEN INTERVAL '30 days' ELSE INTERVAL '1 month' END",
  ],
} as const;
type TypeName = keyof typeof TYPES;
const NAMES = Object.keys(TYPES) as TypeName[];
/** Types whose equal values print differently, with an expression that prints them alike. */
const PRESENTATIONAL: Partial<Record<TypeName, string>> = {
  numeric: "round(k, 2)::text",
  float8: "(k + 0)::text",
  interval: "EXTRACT(EPOCH FROM k)::text",
};
const OPERATORS = [
  "UNION",
  "INTERSECT",
  "EXCEPT",
  "UNION ALL",
  "INTERSECT ALL",
  "EXCEPT ALL",
] as const;

function hasRel(rel: Rel, test: (rel: Rel) => boolean): boolean {
  if (test(rel)) return true;
  if (rel.op === "setOp") return rel.inputs.some((input) => hasRel(input, test));
  if (rel.op === "apply") return hasRel(rel.outer, test) || hasRel(rel.inner, test);
  if (rel.op === "recursive") return hasRel(rel.base, test) || hasRel(rel.step, test);
  if (rel.op === "join") return hasRel(rel.left, test) || hasRel(rel.right, test);
  return "input" in rel && hasRel(rel.input, test);
}

function collectRelIds(rel: Rel, ids: number[] = []): number[] {
  ids.push(rel.id);
  if (rel.op === "setOp") for (const input of rel.inputs) collectRelIds(input, ids);
  else if (rel.op === "apply") {
    collectRelIds(rel.outer, ids);
    collectRelIds(rel.inner, ids);
  } else if (rel.op === "recursive") {
    collectRelIds(rel.base, ids);
    collectRelIds(rel.step, ids);
  } else if ("left" in rel && "right" in rel) {
    collectRelIds(rel.left, ids);
    collectRelIds(rel.right, ids);
  } else if ("input" in rel) collectRelIds(rel.input, ids);
  return ids;
}
const counted = (rel: Rel): boolean => rel.op === "setOp" && !(rel.kind === "union" && rel.all);

let pg: PGlite;
let core: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  core = await new StorageCore(32).open();
  for (const [name, [type, value]] of Object.entries(TYPES))
    for (const statement of [
      `CREATE TABLE t_${name}(g INT PRIMARY KEY, k ${type}, m INT)`,
      `INSERT INTO t_${name} SELECT g, CASE WHEN g % 9 = 8 THEN NULL ELSE ${value} END, g % 2
       FROM generate_series(0, 40) AS s(g)`,
    ]) {
      await pg.exec(statement);
      await core.execute(statement);
    }
  for (const statement of [
    "CREATE TABLE wide(g INT PRIMARY KEY, k TEXT)",
    "INSERT INTO wide SELECT g, repeat(md5((g % 9000)::text), 40) FROM generate_series(0, 11999) AS s(g)",
  ]) {
    await pg.exec(statement);
    await core.execute(statement);
  }
}, 120_000);
afterAll(async () => {
  await core.close();
  await pg.close();
});

async function compare(sql: string): Promise<number> {
  const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
  const result = await core.execute(sql);
  if (!("batches" in result)) throw new Error(`no rows: ${sql}`);
  const bag = (rows: ReadonlyArray<Record<string, unknown>>) =>
    rows
      .map((row) =>
        JSON.stringify(Object.values(row), (_, v: unknown) =>
          typeof v === "bigint" ? Number(v) : v,
        ),
      )
      .sort();
  expect(bag(oracleRows(result)), sql).toEqual(bag(expected));
  return expected.length;
}

const bound = fc.integer({ min: 0, max: 41 });
const arm = fc.record({ from: bound, to: bound });

it.each(seedsFor("next-set-operation-types", [0x5e71, 0x5e72]))(
  "agree with PostgreSQL over every type (seed %i)",
  async (seed) => {
    const reach = createReach<State>("set operation types", SET_OPERATION_TYPES_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...NAMES),
        fc.array(arm, { minLength: 2, maxLength: 3 }),
        fc.array(fc.constantFrom(...OPERATORS), { minLength: 2, maxLength: 2 }),
        fc.boolean(),
        fc.boolean(),
        async (name, arms, ops, two, nestedLateral) => {
          reach.beginHistory();
          const used = ops.slice(0, arms.length - 1);
          const parts = arms.map(
            ({ from, to }) =>
              `SELECT k${two ? ", m" : ""} FROM t_${name} WHERE g >= ${String(from)} AND g < ${String(to)}`,
          );
          const union = parts
            .map((part, i) => (i === 0 ? part : `${used[i - 1] ?? "UNION"} ${part}`))
            .join(" ");
          reach.reach(name);
          for (const op of used) reach.reach(op);
          reach.reach(two ? "two keys" : "one key");
          if (used.every((op) => op === "UNION") && used.length === 2)
            reach.reach("a chain of UNION in one aggregation");
          if (nestedLateral && !two && used[0] !== undefined && !used[0].endsWith("ALL")) {
            const innerOp = used[0];
            const outerOp = used[1] ?? "UNION";
            const sql = `SELECT ${PRESENTATIONAL[name] ?? "u.k::text"} AS k FROM (
              SELECT l.k FROM (SELECT g, m FROM t_${name} WHERE g < 8) AS o
              JOIN LATERAL (
                SELECT k FROM t_${name} WHERE g <= o.g AND m = o.m
                ${innerOp}
                SELECT k FROM t_${name} WHERE g >= o.g AND g < o.g + 4
              ) AS l ON true
              ${outerOp}
              SELECT k FROM t_${name} WHERE g < 6
            ) AS u`;
            reach.reach("correlated lateral below set operation");
            await compare(sql);
            return;
          }
          await compare(
            `SELECT ${PRESENTATIONAL[name] ?? "k::text"} AS k${two ? ", m" : ""} FROM (${union}) AS u`,
          );
        },
      ),
      { seed, numRuns: 160 },
    );
    reach.assertReached();
  },
  240_000,
);

it("remove duplicates in one aggregation, or count copies to return the left arm's value", () => {
  const plan = (sql: string): Rel => {
    const lowered = core.lowerer.lower(sql, core.context());
    if (lowered.kind !== "query") throw new TypeError(sql);
    return aggregateSetOperations(lowered.plan.root);
  };
  for (const name of NAMES)
    for (const op of ["UNION", "INTERSECT", "EXCEPT"]) {
      const sql = `SELECT k FROM t_${name} ${op} SELECT k FROM t_${name}`;
      expect(hasRel(plan(sql), counted), sql).toBe(op !== "UNION" && name in PRESENTATIONAL);
    }
  const chain = plan("SELECT k FROM t_int4 UNION SELECT m FROM t_int4 UNION SELECT g FROM t_int4");
  expect(
    hasRel(chain, (rel) => rel.op === "setOp" && rel.inputs.length === 3),
    "one UNION ALL of three arms",
  ).toBe(true);

  // Plans containing apply nodes (uncorrelated quantified over INTERVAL keeps apply in lowering):
  // aggregateSetOperations must rewrite distinct setOps inside apply.outer and apply.inner
  // without ever synthesizing duplicate rel.ids.
  const applyOuter = plan(
    `SELECT u.k FROM (SELECT k FROM t_int4 UNION SELECT m FROM t_int4) AS u
     WHERE INTERVAL '1 hour' < ANY (SELECT k FROM t_interval)`,
  );
  expect(hasRel(applyOuter, (rel) => rel.op === "apply")).toBe(true);
  expect(hasRel(applyOuter, counted), "apply.outer UNION rewritten").toBe(false);
  const outerIds = collectRelIds(applyOuter);
  expect(new Set(outerIds).size).toBe(outerIds.length);

  const applyInner = plan(
    `SELECT g FROM t_int4
     WHERE INTERVAL '1 hour' < ANY (SELECT k FROM t_interval UNION SELECT k FROM t_interval)
     UNION SELECT g FROM t_int4`,
  );
  expect(hasRel(applyInner, (rel) => rel.op === "apply")).toBe(true);
  expect(hasRel(applyInner, counted), "apply.inner UNION rewritten").toBe(false);
  const innerIds = collectRelIds(applyInner);
  expect(new Set(innerIds).size).toBe(innerIds.length);

  // Direct IR with higher rel.ids inside apply.inner must not collide when outer setOp synthesizes IDs.
  const intCol = [
    { name: "a", type: { kind: "int32" as const, bits: 32 as const }, nullable: false },
  ];
  const leaf = (id: number): Rel => ({ op: "values", id, rows: [], output: intCol });
  const syntheticRoot: Rel = {
    op: "setOp",
    id: 7,
    kind: "union",
    all: false,
    inputs: [
      {
        op: "project",
        id: 6,
        input: {
          op: "apply",
          id: 5,
          mode: "exists",
          outer: leaf(4),
          inner: {
            op: "setOp",
            id: 9,
            kind: "union",
            all: false,
            inputs: [leaf(8), leaf(10)],
            output: intCol,
          },
          bindings: [],
          quantified: null,
          memoize: false,
          output: [...intCol, { name: "ok", type: { kind: "bool" }, nullable: false }],
        },
        exprs: [{ op: "column", index: 0, type: intCol[0].type }],
        output: intCol,
      },
      leaf(3),
    ],
    output: intCol,
  };
  const rewritten = aggregateSetOperations(syntheticRoot);
  expect(hasRel(rewritten, counted), "synthetic apply.inner UNION rewritten").toBe(false);
  const rewrittenIds = collectRelIds(rewritten);
  expect(new Set(rewrittenIds).size, "no duplicate rel.ids across apply").toBe(rewrittenIds.length);
});

it.each(["UNION", "INTERSECT", "EXCEPT"])(
  "%s spills and agrees with PostgreSQL",
  async (operator) => {
    const governor = new Governor(12 << 20);
    const prepare = core.executor.prepare.bind(core.executor);
    const files = vi.spyOn(core.spill, "create");
    const small = vi.spyOn(core.executor, "prepare").mockImplementation((plan) => {
      const prepared = prepare(plan);
      return {
        ...prepared,
        execute: (request) => prepared.execute({ ...request, governor }),
      };
    });
    try {
      const rows = await compare(
        `SELECT md5(k) AS k, length(k) AS n FROM
           (SELECT k FROM wide WHERE g < 8000 ${operator} SELECT k FROM wide WHERE g >= 5000) AS u`,
      );
      expect(rows).toBeGreaterThan(1000);
      expect(files, "spilled").toHaveBeenCalled();
      expect(core.spill.bytesInUse).toBe(0);
      expect(governor.usedBytes).toBe(0);
    } finally {
      small.mockRestore();
      files.mockRestore();
    }
  },
  120_000,
);

it("keeps the counts of a grouped arm over a UNION ALL", async () => {
  const both = "SELECT k FROM t_int4 UNION ALL SELECT k FROM t_int4";
  await compare(`SELECT count(*) AS n, k FROM (${both}) AS u GROUP BY k UNION SELECT 1, 2`);
  await compare(`SELECT k, count(*) AS n FROM (${both}) AS u GROUP BY k UNION SELECT 1, 2`);
  await compare(`SELECT k FROM (${both}) AS u GROUP BY ROLLUP (k) UNION SELECT 1`);
});

it("takes more columns than the operator's keys", async () => {
  const names = Array.from({ length: 40 }, (_, i) => `c${String(i)}`);
  const arm = (shift: number) =>
    `SELECT ${names.map((name, i) => `g % ${String(i + 2)} + ${String(shift)} AS ${name}`).join(", ")}
     FROM t_int4 WHERE g < 20`;
  for (const operator of ["UNION", "INTERSECT", "EXCEPT"]) {
    expect(await compare(`${arm(0)} ${operator} ${arm(0)}`)).toBe(operator === "EXCEPT" ? 0 : 20);
    await compare(`${arm(0)} ${operator} ${arm(1)}`);
  }
});
