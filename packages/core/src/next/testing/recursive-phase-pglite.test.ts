/**
 * Recursive queries beside steps that need a phase of their own, against PostgreSQL (PGlite).
 *
 * Law: a recursive query in FROM gives its rows to the statement around it like a table
 * (https://www.postgresql.org/docs/current/queries-with.html#QUERIES-WITH-RECURSIVE), whatever
 * runs before or after it. The comparison is of bags: every aggregate orders its own input.
 *
 * An ordered or DISTINCT aggregate saves its groups and hands over to a later phase
 * (exec/agg/hybrid.ts). A recursion then may start in that phase, with a key lookup whose
 * workspace each level takes again, and with key slots nothing has bound when the phase is saved.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach, RECURSIVE_PHASE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const JOINS = ["JOIN", "LEFT JOIN", "FULL JOIN"] as const;
const SETS = ["EXCEPT", "UNION", "INTERSECT", "UNION ALL"] as const;

/** A relation of `k INT, s TEXT`. */
type Source =
  | { readonly op: "table" }
  | { readonly op: "recursion"; readonly all: boolean; readonly levels: number }
  | { readonly op: "phase" | "group" | "window"; readonly of: Source }
  | {
      readonly op: "join";
      readonly kind: (typeof JOINS)[number];
      readonly left: Source;
      readonly right: Source;
    }
  | {
      readonly op: "set";
      readonly kind: (typeof SETS)[number];
      readonly left: Source;
      readonly right: Source;
    };

function render(source: Source, path = "z"): string {
  const from = (of: Source, name = `${path}1`) => `${render(of, name)} ${name}`;
  switch (source.op) {
    case "table":
      return "(SELECT id AS k, s FROM t)";
    case "recursion":
      return `(WITH RECURSIVE r(i, s) AS (SELECT 1, 'x' UNION ${source.all ? "ALL " : ""}SELECT r.i + 1, t.s FROM r JOIN t ON t.id = r.i WHERE r.i < ${String(source.levels)}) SELECT i AS k, s FROM r)`;
    case "phase":
      return `(SELECT count(DISTINCT s)::int AS k, string_agg(s, ',' ORDER BY s) AS s FROM ${from(source.of)} GROUP BY k)`;
    case "group":
      return `(SELECT max(k)::int AS k, s FROM ${from(source.of)} GROUP BY s)`;
    case "window":
      return `(SELECT rank() OVER (PARTITION BY s ORDER BY k)::int AS k, s FROM ${from(source.of)})`;
    case "join": {
      const [l, r] = [`${path}1`, `${path}2`];
      return `(SELECT ${l}.k, ${r}.s FROM ${from(source.left)} ${source.kind} ${from(source.right, r)} ON ${l}.k = ${r}.k)`;
    }
    case "set":
      return `(SELECT k, s FROM ${from(source.left)} ${source.kind} SELECT k, s FROM ${from(source.right, `${path}2`)})`;
  }
}

function has(source: Source, op: Source["op"]): boolean {
  if (source.op === op) return true;
  if ("of" in source) return has(source.of, op);
  return "left" in source && (has(source.left, op) || has(source.right, op));
}

const table: Source = { op: "table" };
const recursion: Source = { op: "recursion", all: false, levels: 4 };
const phase = (of: Source): Source => ({ op: "phase", of });

const { source: anySource } = fc.letrec<{ source: Source }>((tie) => ({
  source: fc.oneof(
    { maxDepth: 3, withCrossShrink: true },
    fc.constant(table),
    {
      weight: 2,
      arbitrary: fc.record({
        op: fc.constant("recursion"),
        all: fc.boolean(),
        levels: fc.integer({ min: 2, max: 7 }),
      }),
    },
    {
      weight: 2,
      arbitrary: fc.record({ op: fc.constantFrom("phase", "group", "window"), of: tie("source") }),
    },
    fc.record({
      op: fc.constant("join"),
      kind: fc.constantFrom(...JOINS),
      left: tie("source"),
      right: tie("source"),
    }),
    fc.record({
      op: fc.constant("set"),
      kind: fc.constantFrom(...SETS),
      left: tie("source"),
      right: tie("source"),
    }),
  ),
}));

const rowsOf = (rows: ReadonlyArray<Record<string, unknown>>) =>
  rows.map((row) => JSON.stringify([row.k, row.s])).sort();

describe("recursive queries in a later phase against PGlite", () => {
  let pg: PGlite, core: StorageCore;
  beforeAll(async () => {
    pg = new PGlite();
    core = await new StorageCore().open();
    for (const sql of [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT)",
      "INSERT INTO t SELECT g, 's' || CAST(g % 5 AS TEXT) FROM generate_series(1, 40) g",
    ]) {
      await pg.exec(sql);
      await core.execute(sql);
    }
  }, 60_000);
  afterAll(async () => {
    await core.close();
    await pg.close();
  });

  const reach = createReach<string>("Recursive queries in a later phase", RECURSIVE_PHASE_REACH);
  afterAll(() => {
    reach.assertReached();
  });
  it.each(seedsFor("next-recursive-phase", [0xc141, 0xc142]))(
    "give the same rows as anywhere else (seed %i)",
    async (seed) => {
      await fc.assert(
        fc.asyncProperty(
          anySource.filter((source) => has(source, "recursion") && has(source, "phase")),
          async (source) => {
            reach.beginHistory();
            const sql = `SELECT k, s FROM ${render(source)} q`;
            const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
            const result = await core.execute(sql);
            if (!("batches" in result)) throw new Error("Expected rows");
            expect(rowsOf(oracleRows(result)), sql).toEqual(rowsOf(expected));
            for (const op of ["group", "window"] as const)
              if (has(source, op)) reach.reach(`with a ${op}`);
            if ("left" in source) {
              reach.reach(source.kind);
              for (const [one, other] of [
                [source.left, source.right],
                [source.right, source.left],
              ] as const)
                if (one.op === "phase" && other.op === "recursion")
                  reach.reach(`a phase beside a recursion under a ${source.op}`);
            }
          },
        ),
        {
          seed,
          interruptAfterTimeLimit: 90_000,
          markInterruptAsFailure: true,
          numRuns: 150,
          examples: [
            // Each level's key lookup took a grant the level before had closed.
            [{ op: "set", kind: "UNION", left: phase(table), right: recursion }],
            // The phase was saved before the recursion of the other side bound its key.
            [{ op: "join", kind: "JOIN", left: recursion, right: phase(recursion) }],
          ],
        },
      );
    },
    120_000,
  );
});
