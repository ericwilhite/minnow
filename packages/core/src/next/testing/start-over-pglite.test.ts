/**
 * Statements whose inner plans (scalar and `IN` subqueries, repeated parts, CTEs) find no memory
 * beside the plan that reads them, against PostgreSQL.
 *
 * Law (exec/run.ts `InnerPlanRefused`, next/memory/README.md): a statement alone under its cap is
 * refused only for a minimum above that cap. Memory that its own other plans hold is no reason: it
 * starts over, with the refused plan computed first. So a statement that runs under one cap runs
 * under every larger one, with PostgreSQL's rows, and gives everything back either way.
 *
 * The caps lie close together: a plan that is sized without a part of what it will hold is refused
 * between the cap where its small form runs and the one where the form it chose does.
 *
 * Limits: small tables, so that what a plan reserves decides and not what its rows need.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, START_OVER_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { QueryRuntime } from "../exec/run.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const TABLES = [
  "CREATE TABLE a(id INTEGER PRIMARY KEY,k INTEGER,s TEXT,w TEXT)",
  "CREATE TABLE b(id INTEGER PRIMARY KEY,k INTEGER,s TEXT,w TEXT)",
  "INSERT INTO a SELECT g,(g*7)%23,'a'||(g%13),repeat('x',g%90) FROM generate_series(1,400) s(g)",
  "INSERT INTO b SELECT g,(g*5)%19,'a'||(g%11),repeat('y',g%70) FROM generate_series(1,300) s(g)",
];
let pg: PGlite, core: StorageCore, governor: Governor;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  core = await new StorageCore().open();
  const prepare = core.executor.prepare.bind(core.executor);
  core.executor.prepare = (plan) => {
    const prepared = prepare(plan);
    return { ...prepared, execute: (request) => prepared.execute({ ...request, governor }) };
  };
  governor = new Governor(256 << 20);
  for (const sql of TABLES) {
    await pg.exec(sql);
    await core.execute(sql);
  }
}, 60_000);
afterAll(async () => {
  vi.restoreAllMocks();
  await pg.close();
  await core.close();
});
const reach = createReach("starting over", START_OVER_REACH);
afterAll(() => {
  reach.assertReached();
});

const table = fc.constantFrom("a", "b");
/** One value, or a set of them, from an inner plan of `depth` more. */
const inner = (depth: number): fc.Arbitrary<string> => {
  const from = fc.oneof(
    { weight: 2, arbitrary: table },
    {
      weight: 1,
      arbitrary: fc
        .tuple(table, table)
        .map(([l, r]) => `(SELECT l.id,l.k,r.w,l.s FROM ${l} l JOIN ${r} r ON l.k=r.k)`),
    },
  );
  const plain = fc
    .tuple(from, fc.constantFrom("max(k)", "count(DISTINCT s)::int", "min(length(w))"))
    .map(([rows, value]) => `(SELECT ${value} FROM ${rows} q)`);
  return depth === 0
    ? plain
    : fc.oneof(
        plain,
        fc
          .tuple(from, inner(depth - 1))
          .map(([rows, value]) => `(SELECT max(k) FROM ${rows} q WHERE k<>${value})`),
      );
};
/** Terms of a statement over `m`, the rows two of its parts share, and `x`, a table. */
const term = fc.oneof(
  inner(1).map((value) => ({ kind: "scalar" as const, shown: value, where: "" })),
  inner(0).map((value) => ({ kind: "scalar" as const, shown: "1", where: `x.k<>${value}` })),
  table.map((of) => ({
    kind: "set" as const,
    shown: "2",
    where: `x.k NOT IN (SELECT k FROM ${of} WHERE id<4)`,
  })),
  fc.constantFrom("max(v)", "min(v)", "count(*)::int").map((value) => ({
    kind: "shared" as const,
    shown: `(SELECT ${value} FROM m)`,
    where: "",
  })),
  fc.constant({ kind: "shared" as const, shown: "3", where: "x.k IN (SELECT k FROM m)" }),
);
/** Bytes of the statement's parameter. */
const PARAMETERS = [1, 100_000, 900_000, 3_000_000] as const;
const statement = fc
  .record({
    joins: fc.array(fc.record({ of: table, computed: fc.boolean() }), { maxLength: 6 }),
    terms: fc.array(term, { minLength: 2, maxLength: 5 }),
    body: fc.constantFrom(
      "SELECT k,count(*)::int v FROM a GROUP BY k",
      "SELECT k,row_number() OVER (ORDER BY id)::int v FROM b",
      "SELECT DISTINCT a.k,b.k v FROM a JOIN b ON a.s=b.s",
      "SELECT k,string_agg(w,'' ORDER BY id) v FROM a GROUP BY k",
    ),
    joined: fc.boolean(),
    parameter: fc.constantFrom(...PARAMETERS),
    order: fc.boolean(),
  })
  .map(({ joins, terms, body, joined, parameter, order }) => ({
    kinds: new Set(terms.map(({ kind }) => kind)),
    joined,
    parameter,
    computed: joins.some(({ computed }) => computed),
    sql:
      `WITH m AS (${body}) SELECT x.id,${terms.map(({ shown }, k) => `${shown} o${String(k)}`).join(",")} FROM a x` +
      joins
        .map(({ of, computed }, k) => {
          const j = `j${String(k)}`;
          return computed
            ? ` JOIN (SELECT id,s||k c FROM ${of}) ${j} ON ${j}.id=x.id AND ${j}.c<>x.w`
            : ` JOIN ${of} ${j} ON ${j}.id=x.id`;
        })
        .join("") +
      (joined ? " JOIN m ON m.k=x.k" : "") +
      ` WHERE ${["x.id%3=0", "x.w<>$1::text", ...terms.map(({ where }) => where).filter((where) => where !== "")].join(" AND ")}` +
      (order ? ' ORDER BY x.w COLLATE "C",x.id' : ""),
  }));
const bag = (rows: readonly unknown[]): string[] => rows.map((row) => JSON.stringify(row)).sort();
const CAPS = [...Array.from({ length: 21 }, (_, at) => 4 + at), 32, 48, 64, 128, 256, 512];

it.each(seedsFor("start-over", [0x5701, 0x5702, 0x5703]))(
  "a statement is refused for its minimum alone (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(statement, async ({ sql, kinds, joined, computed, parameter }) => {
        reach.beginHistory();
        const parameters = ["p".repeat(parameter)];
        const expected = bag((await pg.query(sql, parameters)).rows);
        let first = 0;
        // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
        const { computeFirst } = QueryRuntime.prototype;
        vi.spyOn(QueryRuntime.prototype, "computeFirst").mockImplementation(function (
          this: QueryRuntime,
          slots,
          next,
        ) {
          const all = [...slots];
          first = Math.max(first, all.length);
          computeFirst.call(this, all, next);
        });
        try {
          let ran: number | null = null;
          for (const cap of CAPS) {
            const where = `${sql} [${String(cap)} MiB, a parameter of ${String(parameter)} bytes]`;
            governor = new Governor(cap << 20);
            first = 0;
            const outcome = await core.execute(sql, parameters).catch((error: unknown) => error);
            expect(governor.usedBytes, where).toBe(0);
            expect(core.spill.bytesInUse, where).toBe(0);
            if (outcome instanceof MemoryAdmissionError) {
              expect(ran, `${where} runs under a smaller cap: ${outcome.message}`).toBeNull();
              expect(outcome.bytes, `${where}: ${outcome.message}`).toBeGreaterThan(
                governor.capBytes - governor.reserveBytes,
              );
              expect(outcome.overCap, where).toBe(true);
              continue;
            }
            if (typeof outcome !== "object" || outcome === null || !("batches" in outcome))
              throw outcome;
            expect(bag(oracleRows(outcome as Parameters<typeof oracleRows>[0])), where).toEqual(
              expected,
            );
            ran ??= cap;
            if (joined) reach.reach("joined to groups");
            if (computed) reach.reach("joined on computed values");
            if (parameter > 1) reach.reach("a wide parameter");
            if (first === 0) continue;
            reach.reach("one plan computed first");
            if (first > 1) reach.reach("several plans computed first");
            for (const kind of kinds) reach.reach(`beside a ${kind} subquery`);
          }
          expect(ran, sql).not.toBeNull();
        } finally {
          vi.restoreAllMocks();
        }
      }),
      { seed, numRuns: 25, endOnFailure: true },
    );
  },
);
