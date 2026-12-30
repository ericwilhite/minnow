/**
 * Wide Top-N, materialized CTE, and expanding-expression queries combined with one or two
 * subqueries across seed-drawn memory cap sweeps, compared against PostgreSQL (PGlite).
 *
 * Law (exec/run.ts `InnerPlanRefused` / `computeFirst`, next/memory/README.md): when an inner plan
 * is refused memory beside its outer query, the query restarts and computes that inner plan first.
 * If the outer plan then steps down on the same runtime (`smaller(runtime, sink)` — either from
 * late-materialized Top-N to ordinary sort, or from direct to spooled expansion), the already
 * computed init-plan slot must remain resolved and never be re-marked pending; every query must
 * terminate promptly with PostgreSQL's exact rows or a clean 53200 refusal (never spin).
 *
 * Every reach state requires a counted step-down (`resetSizing` on a runtime that ran
 * `computeFirst`) and verified PostgreSQL-matching rows.
 *
 * Limits: in-memory store, single session, no concurrent writers.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, STEPDOWN_COMPUTE_FIRST_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { QueryRuntime } from "../exec/run.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(180_000) });

const MiB = 1024 * 1024;
const COLS = Array.from({ length: 18 }, (_, i) => `c${String(i)}`);
const reach = createReach("step-down after computeFirst", STEPDOWN_COMPUTE_FIRST_REACH);

type ReachState = (typeof STEPDOWN_COMPUTE_FIRST_REACH)[number];

let widePg: PGlite;
let wideBackend: MemoryBackend;

beforeAll(async () => {
  widePg = await PGlite.create();
  wideBackend = await seedTable(3_000, 300, widePg);
}, 120_000);

afterEach(() => {
  vi.restoreAllMocks();
});

afterAll(async () => {
  await widePg.close();
  reach.assertReached();
});

function normalizeValue(v: unknown): unknown {
  if (typeof v === "bigint") return v.toString();
  if (Array.isArray(v)) return v.map(normalizeValue);
  if (v instanceof Date) return v.toISOString();
  return v;
}

function normalizeTuples(tuples: ReadonlyArray<readonly unknown[]>, ordered: boolean): unknown[][] {
  const rows = tuples.map((row) => row.map(normalizeValue));
  if (!ordered) rows.sort((a, b) => Number(a[0]) - Number(b[0]));
  return rows;
}

function normalizePgRows(
  rows: ReadonlyArray<Record<string, unknown>>,
  fields: ReadonlyArray<{ readonly name: string }>,
  ordered: boolean,
): unknown[][] {
  const out = rows.map((row) => fields.map((field) => normalizeValue(row[field.name] ?? null)));
  if (!ordered) out.sort((a, b) => Number(a[0]) - Number(b[0]));
  return out;
}

function valuesEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (Array.isArray(a) && Array.isArray(b)) {
    if (a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) {
      if (!valuesEqual(a[i], b[i])) return false;
    }
    return true;
  }
  return false;
}

function assertRowsEqual(actual: unknown[][], expected: unknown[][], label: string): void {
  if (valuesEqual(actual, expected)) return;
  expect(actual, label).toEqual(expected);
}

function drawCapSweep(
  r: () => number,
  minMiB: number,
  maxMiB: number,
  minStep: number,
  maxStep: number,
): number[] {
  const caps: number[] = [];
  let cap = minMiB + Math.round(r() * minStep * 4) / 4;
  while (cap <= maxMiB + 1e-9) {
    caps.push(Math.round(cap * 4) / 4);
    cap += minStep + r() * (maxStep - minStep);
  }
  return caps;
}

interface QuerySpec {
  readonly label: string;
  readonly sql: string;
  readonly reachState: ReachState;
  readonly ordered: boolean;
}

function makeWideQueries(r: () => number): QuerySpec[] {
  const lim = r() < 0.5 ? 40 : 48;
  const limBig = r() < 0.5 ? 200 : 180;
  const colA = COLS[Math.floor(r() * 6) + 2] ?? "c3";
  const colB = COLS[Math.floor(r() * 6) + 4] ?? "c5";
  const topN = (n: number) => `SELECT * FROM t ORDER BY k, id LIMIT ${String(n)}`;

  return [
    {
      label: "nested-topn-scalar",
      sql:
        `SELECT s.*, (SELECT max(y.${colB}) FROM (SELECT * FROM t ORDER BY c7, id LIMIT 500) y) AS m ` +
        `FROM (${topN(limBig)}) s`,
      reachState: "nested-topn scalar subquery",
      ordered: false,
    },
    {
      label: "all-array-topn",
      sql:
        `SELECT s.* FROM (${topN(lim)}) s ` +
        `WHERE s.id <> ALL(ARRAY(SELECT x.id + 100000 FROM t x ORDER BY x.${colA}, x.id)) ` +
        `ORDER BY s.id`,
      reachState: "ALL(ARRAY(subquery)) over wide Top-N",
      ordered: true,
    },
    {
      label: "string-agg-subq",
      sql:
        `SELECT s.*, (SELECT string_agg(x.${colB}, ',' ORDER BY x.k, x.id) FROM t x WHERE x.id < 1500) AS m ` +
        `FROM (${topN(lim)}) s`,
      reachState: "string_agg subquery over wide Top-N",
      ordered: false,
    },
    {
      label: "array-subq-select",
      sql:
        `SELECT s.*, ARRAY(SELECT x.${colB} FROM t x WHERE x.id < 1500 ORDER BY x.${colB}, x.id) AS m ` +
        `FROM (${topN(lim)}) s`,
      reachState: "ARRAY subquery in SELECT over wide Top-N",
      ordered: false,
    },
    {
      label: "two-subqueries-topn",
      sql:
        `SELECT s.*, (SELECT count(DISTINCT x.c4) FROM t x) AS m ` +
        `FROM (${topN(lim)}) s ` +
        `WHERE s.id < (SELECT max(x.id) + 1 FROM t x) ORDER BY s.k, s.id`,
      reachState: "two subqueries over wide Top-N",
      ordered: true,
    },
    {
      label: "materialized-cte-self-join",
      sql:
        `WITH w AS MATERIALIZED (${topN(lim)}) ` +
        `SELECT a.*, b.id AS b2, (SELECT count(DISTINCT x.c4) FROM t x) AS m ` +
        `FROM w a JOIN w b ON a.id = b.id ORDER BY a.id`,
      reachState: "materialized CTE self-join with subquery",
      ordered: true,
    },
  ];
}

/**
 * Installs a watchdog on `QueryRuntime` that catches any microtask spin where `resolveInitPlan` is
 * called repeatedly for an already-resolved slot still marked pending (preventing a process hang
 * even before the product guard exists), and tracks `computeFirst` + same-runtime step-down.
 */
function installWatchdog(onResetSizing?: () => void) {
  const computedFirst = new WeakSet<QueryRuntime>();
  let steppedDownAfterComputeFirst = 0;
  let spinCount = 0;

  /* eslint-disable @typescript-eslint/unbound-method -- restored via vi.restoreAllMocks() */
  const origResolve = QueryRuntime.prototype.resolveInitPlan;
  const origComputeFirst = QueryRuntime.prototype.computeFirst;
  const origResetSizing = QueryRuntime.prototype.resetSizing;
  /* eslint-enable @typescript-eslint/unbound-method */

  vi.spyOn(QueryRuntime.prototype, "computeFirst").mockImplementation(function (
    this: QueryRuntime,
    slots,
    next,
  ) {
    const arr = [...slots];
    if (arr.length > 0) computedFirst.add(this);
    return origComputeFirst.call(this, arr, next);
  });

  vi.spyOn(QueryRuntime.prototype, "resetSizing").mockImplementation(function (this: QueryRuntime) {
    if (computedFirst.has(this)) steppedDownAfterComputeFirst++;
    onResetSizing?.();
    return origResetSizing.call(this);
  });

  vi.spyOn(QueryRuntime.prototype, "resolveInitPlan").mockImplementation(function (
    this: QueryRuntime,
    slot: number,
  ) {
    if (
      this.initPlanValue(slot) !== undefined &&
      this.params.pendingInitSlots?.has(slot) === true
    ) {
      if (++spinCount > 2_000) {
        return Promise.reject(
          new Error(
            `Watchdog: resolveInitPlan spun >2000 times on already-resolved pending slot ${String(slot)}`,
          ),
        );
      }
    }
    return origResolve.call(this, slot);
  });

  return {
    resetQuery() {
      spinCount = 0;
      steppedDownAfterComputeFirst = 0;
    },
    get steppedDown(): number {
      return steppedDownAfterComputeFirst;
    },
  };
}

async function seedTable(rows: number, width: number, pg: PGlite | null): Promise<MemoryBackend> {
  const backend = new MemoryBackend();
  const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 512 * MiB });
  try {
    const ddl = `CREATE TABLE t (id INT PRIMARY KEY, k INT, ${COLS.map((c) => `${c} TEXT`).join(", ")})`;
    await db.execute(ddl);
    if (pg !== null) await pg.exec(ddl);
    for (let from = 1; from <= rows; from += 1000) {
      const to = Math.min(rows, from + 999);
      const insertSql =
        `INSERT INTO t SELECT x, x * 7919 % 10007, ` +
        COLS.map(
          (_, i) =>
            `repeat(chr(97 + (x + ${String(i)}) % 26), ${String(width - 5)}) || lpad(x::text, 5, '0')`,
        ).join(", ") +
        ` FROM generate_series(${String(from)}, ${String(to)}) s(x)`;
      await db.execute(insertSql);
      if (pg !== null) await pg.exec(insertSql);
    }
    await db.compact();
  } finally {
    await db.close();
  }
  return backend;
}

const SEEDS = seedsFor("next-stepdown-compute-first", [0xf301, 0xf302, 0xf303]);

it.each(SEEDS)(
  "wide Top-N queries with subqueries step down after computeFirst without spinning (seed %i)",
  async (seed) => {
    reach.beginHistory();
    const r = mulberry32(seed);
    const watchdog = installWatchdog();
    const specs = makeWideQueries(r);
    const caps = drawCapSweep(r, 21, 40, 0.75, 1.25);

    const expectedBySpec = new Map<QuerySpec, unknown[][]>();
    for (const spec of specs) {
      const pgRes = await widePg.query<Record<string, unknown>>(spec.sql);
      expectedBySpec.set(spec, normalizePgRows(pgRes.rows, pgRes.fields, spec.ordered));
    }

    for (const capMiB of caps) {
      let db: MinnowDatabase;
      try {
        db = await MinnowDatabase.open({
          backend: wideBackend,
          memoryLimitBytes: Math.round(capMiB * MiB),
        });
      } catch (error: unknown) {
        if (error instanceof MemoryAdmissionError) continue;
        throw error;
      }
      try {
        for (const spec of specs) {
          const expected = expectedBySpec.get(spec);
          if (expected === undefined) continue;
          watchdog.resetQuery();
          try {
            const res = await db.query(spec.sql);
            const actual = normalizeTuples(res.tuples(), spec.ordered);
            assertRowsEqual(actual, expected, `${spec.label} @ ${String(capMiB)} MiB`);

            if (watchdog.steppedDown > 0) {
              reach.reach("subquery computed first, then stepped down on the same runtime");
              reach.reach("late-sort step-down after computeFirst");
              reach.reach(spec.reachState);
            }
          } catch (error: unknown) {
            if (error instanceof MemoryAdmissionError) {
              expect(error.sqlState, `${spec.label} @ ${String(capMiB)} MiB`).toBe("53200");
            } else {
              throw error;
            }
          }
        }
      } finally {
        await db.close();
      }
    }
  },
);

it("steps down on 8,000-row 1,000-char wide Top-N with all-rows two-column ARRAY subquery at 80..100 MiB and passes many-subquery queries", async () => {
  reach.beginHistory();
  const pg = await PGlite.create();
  const backend = await seedTable(8_000, 1_000, pg);
  const watchdog = installWatchdog();

  try {
    const r = mulberry32(SEEDS[0] ?? 0xf301);
    const largeSql =
      `SELECT s.*, array_length(ARRAY(SELECT x.c5 || x.c6 FROM t x), 1) AS m ` +
      `FROM (SELECT * FROM t ORDER BY k, id LIMIT 40) s ORDER BY s.id`;
    const pgRes = await pg.query<Record<string, unknown>>(largeSql);
    const expected = normalizePgRows(pgRes.rows, pgRes.fields, true);
    const largeCaps = drawCapSweep(r, 79, 100, 6, 8);

    let largeSteppedDown = 0;
    for (const capMiB of largeCaps) {
      const db = await MinnowDatabase.open({
        backend,
        memoryLimitBytes: Math.round(capMiB * MiB),
      });
      watchdog.resetQuery();
      try {
        const res = await db.query(largeSql);
        const actual = normalizeTuples(res.tuples(), true);
        assertRowsEqual(actual, expected, `large ARRAY @ ${String(capMiB)} MiB`);
        if (watchdog.steppedDown > 0) {
          largeSteppedDown += watchdog.steppedDown;
          reach.reach("subquery computed first, then stepped down on the same runtime");
          reach.reach("late-sort step-down after computeFirst");
          reach.reach("large ARRAY subquery at 80..100 MiB");
        }
      } catch (error: unknown) {
        if (error instanceof MemoryAdmissionError) {
          expect(error.sqlState, `large ARRAY @ ${String(capMiB)} MiB`).toBe("53200");
        } else {
          throw error;
        }
      } finally {
        await db.close();
      }
    }
    expect(largeSteppedDown, "large ARRAY query must count at least one step-down").toBeGreaterThan(
      0,
    );

    // Legitimate query with 10 distinct subqueries must not trip any spin guard.
    const manySql =
      `SELECT s.id, ` +
      Array.from(
        { length: 10 },
        (_, i) =>
          `(SELECT count(*) FROM t x WHERE x.id <= ${String((i + 1) * 100)} AND x.c${String(i)} IS NOT NULL) AS q${String(i)}`,
      ).join(", ") +
      ` FROM (SELECT * FROM t ORDER BY k, id LIMIT 10) s ORDER BY s.k, s.id`;
    const pgMany = await pg.query<Record<string, unknown>>(manySql);
    const expectedMany = normalizePgRows(pgMany.rows, pgMany.fields, true);
    const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 128 * MiB });
    watchdog.resetQuery();
    try {
      const res = await db.query(manySql);
      expect(normalizeTuples(res.tuples(), true)).toEqual(expectedMany);
    } finally {
      await db.close();
    }
  } finally {
    await pg.close();
  }
});

it("covers spooled expansion step-down after computeFirst on the same runtime", async () => {
  reach.beginHistory();
  const pg = await PGlite.create();
  const backend = await seedTable(400, 120, pg);
  let forceStepDown = false;
  const watchdog = installWatchdog(() => {
    if (forceStepDown) forceStepDown = false;
  });

  try {
    const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 128 * MiB });
    try {
      const spooledSql =
        `SELECT s.id, repeat(s.c3, 3) || s.c4 AS e, ` +
        `(SELECT count(DISTINCT x.c4) FROM t x) AS m ` +
        `FROM t s WHERE s.id <= 40 ORDER BY s.id`;
      const pgRes = await pg.query<Record<string, unknown>>(spooledSql);
      const expected = normalizePgRows(pgRes.rows, pgRes.fields, true);

      // Force computeFirst (first init-plan admission fails with 53200), then force spooled
      // step-down on the same runtime (servableNow reports tight room until resetSizing).
      let failInit = true;
      /* eslint-disable @typescript-eslint/unbound-method -- restored via vi.restoreAllMocks() */
      const origReg = QueryRuntime.prototype.registerPendingInitPlan;
      const origServable = Governor.prototype.servableNow;
      /* eslint-enable @typescript-eslint/unbound-method */
      vi.spyOn(QueryRuntime.prototype, "registerPendingInitPlan").mockImplementation(function (
        this: QueryRuntime,
        slot,
        runner,
        rel,
      ) {
        return origReg.call(
          this,
          slot,
          () => {
            if (failInit) {
              failInit = false;
              forceStepDown = true;
              return Promise.reject(new MemoryAdmissionError("query#0/injected-inner", 1e9, 5));
            }
            return runner();
          },
          rel,
        );
      });
      vi.spyOn(Governor.prototype, "servableNow").mockImplementation(function (
        this: Governor,
        ...args
      ) {
        return forceStepDown ? 1_000 : origServable.apply(this, args);
      });

      watchdog.resetQuery();
      const res = await db.query(spooledSql);
      expect(normalizeTuples(res.tuples(), true)).toEqual(expected);
      expect(watchdog.steppedDown).toBeGreaterThan(0);
      reach.reach("subquery computed first, then stepped down on the same runtime");
      reach.reach("spooled step-down after computeFirst");
    } finally {
      await db.close();
    }
  } finally {
    await pg.close();
  }
});
