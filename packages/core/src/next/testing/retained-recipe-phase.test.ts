/**
 * A key read that retains its row's chunk up front lets the recipe go with the producer that read
 * the source: an aggregate that changes phase asks for its next phase's buffers without it, and is
 * refused (53200) when it can never fit, served when it can, never waiting on itself. #82 round 4
 * review (P1): a phase change dropped the 9,248 B recipe grant from the query's reported holdings
 * while the recipe lived, and the restore waited forever where main refused; round 6 review (P1):
 * kept among the holdings, the recipe and its lent chunk raised the restore's cap above main's. Law: the governor's wait policy (memory/governor.ts `servableNow`: a request beyond
 * what its statement's own holdings leave is refused at once) and the executor's admission
 * contract (a query fits its cap or is refused with 53200).
 *
 * Generated: the memtable's rows (past one chunk, so the read retains through a point recipe and
 * its grant), the parameter's width, and the keys (one, or two in the same chunk). The execution
 * runs on a fresh governor of its own, so no other holder blurs the boundary. For each case the
 * smallest cap that returns the row is found by bisection; the caps just below it (by the recipe,
 * by 4 KiB, by one byte) must refuse with 53200, and every cap at or above it return the row.
 */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { createReach, RETAINED_RECIPE_PHASE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { QueryRuntime } from "../exec/run.js";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: 600_000 });

const reach = createReach("retained recipe phase", RETAINED_RECIPE_PHASE_REACH);
afterAll(() => {
  reach.assertReached();
});

interface Case {
  readonly rows: number;
  readonly widthMiB: number;
  readonly keys: 1 | 2;
}

const caseArb: fc.Arbitrary<Case> = fc.record({
  rows: fc.integer({ min: 2100, max: 4000 }),
  widthMiB: fc.constantFrom(1, 3),
  keys: fc.constantFrom<1 | 2>(1, 2),
});

/** "rows", "53200", "stall", or another error's SQLSTATE or name. */
type Outcome = string;

for (const seed of seedsFor("next-retained-recipe-phase", [0x82c1, 0x82c2]))
  it(`a phase change keeps its retained recipe in its holdings (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
        const core = await new StorageCore(8192).open();
        // eslint-disable-next-line @typescript-eslint/unbound-method -- restored below
        const waiting = QueryRuntime.prototype.waitingHoldings;
        let governor = new Governor(64 << 20);
        let recipeHeld = 0;
        // A holder: the spy's write is invisible to narrowing.
        const seen = { retained: false, phase: false };
        try {
          await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
          await core.writeBatch(
            "insertBatch",
            "t",
            Array.from({ length: c.rows }, (_, id) => ({ id, v: "n" })),
          );
          const prepare = core.executor.prepare.bind(core.executor);
          vi.spyOn(core.executor, "prepare").mockImplementation((plan) => {
            const prepared = prepare(plan);
            return {
              ...prepared,
              execute: (request) => prepared.execute({ ...request, governor }),
            };
          });
          // Whether the read retained its chunk (the recipe this law is about).
          // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
          const retain = QueryRuntime.prototype.retainSourceRow;
          vi.spyOn(QueryRuntime.prototype, "retainSourceRow").mockImplementation(function (
            this: QueryRuntime,
            ...args: Parameters<QueryRuntime["retainSourceRow"]>
          ) {
            const outcome = retain.apply(this, args);
            const note = (done: boolean) => {
              if (done) seen.retained = true;
              return done;
            };
            return outcome instanceof Promise ? outcome.then(note) : note(outcome);
          });
          // The restore's waits are those after the producer is suspended: the producer phase may
          // still hold its recipe (main asks for holdings during it too).
          // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
          const suspend = QueryRuntime.prototype.suspendProducer;
          vi.spyOn(QueryRuntime.prototype, "suspendProducer").mockImplementation(async function (
            this: QueryRuntime,
            ...args: Parameters<QueryRuntime["suspendProducer"]>
          ) {
            await suspend.apply(this, args);
            seen.phase = true;
          });
          QueryRuntime.prototype.waitingHoldings = function (this: QueryRuntime) {
            const holdings = waiting.call(this);
            if (seen.phase)
              for (const grant of holdings.grants)
                if ((grant as { label?: string }).label?.endsWith("/source-recipe"))
                  recipeHeld = Math.max(recipeHeld, grant.held);
            return holdings;
          };
          // The governor's own no-progress detector: a fresh governor has no other holder, so a
          // wait that makes no progress is the statement waiting on itself.
          Governor.stallAfterMs = 1500;
          const ids = c.keys === 1 ? "2050" : "2050, 2051";
          const sql = `SELECT MAX(CAST($1 AS TEXT)) AS x FROM t WHERE id IN (${ids})`;
          const value = "p".repeat(c.widthMiB << 20);
          const run = async (cap: number): Promise<Outcome> => {
            governor = new Governor(cap);
            seen.phase = false;
            try {
              const result = await core.execute(sql, [value]);
              if (result.kind !== "rows" || !("batches" in result)) throw new TypeError("rows");
              const rows = oracleRows(result);
              expect(rows).toHaveLength(1);
              expect(rows[0]?.x === value, "the parameter's value").toBe(true);
              return "rows";
            } catch (error) {
              const e = error as { code?: string; sqlState?: string; name?: string };
              return e.code === "MINNOW_GOVERNOR_STALL" ? "stall" : (e.sqlState ?? String(e.name));
            } finally {
              expect(governor.usedBytes, `cap ${String(cap)}: everything returned`).toBe(0);
            }
          };
          let lo = 1 << 20,
            hi = 96 << 20;
          expect(await run(hi), "the roomy cap").toBe("rows");
          while (hi - lo > 1) {
            const cap = Math.floor((lo + hi) / 2);
            const outcome = await run(cap);
            expect(["rows", "53200"], `cap ${String(cap)}`).toContain(outcome);
            if (outcome === "rows") hi = cap;
            else lo = cap;
          }
          // The restore carries no source recipe: it went with the producer that read the source
          // (#82 round 6 review, P1: kept, it raised the restore's cap 25,892 B above main's).
          expect(recipeHeld, "a source recipe among the restore's holdings").toBe(0);
          // Below the boundary by a recipe's grant, by a page, by a byte: refused, never waiting.
          for (const below of [9248, 4096, 1]) {
            if (below <= 0 || hi - below <= 1 << 20) continue;
            expect(await run(hi - below), `${String(below)} B below ${String(hi)}`).toBe("53200");
          }
          for (const above of [0, 1, 4096])
            expect(await run(hi + above), `${String(above)} B above ${String(hi)}`).toBe("rows");
          reach.reach("a restore refused");
          reach.reach("a restore served");
          if (seen.retained) reach.reach("a retained recipe closed at the phase");
          if (c.widthMiB === 3) reach.reach("a 3 MiB parameter");
          if (c.keys === 2) reach.reach("two keys");
        } finally {
          Governor.stallAfterMs = null;
          QueryRuntime.prototype.waitingHoldings = waiting;
          vi.restoreAllMocks();
          await core.close();
        }
      }),
      {
        seed,
        numRuns: 4,
        examples: [[{ rows: 2300, widthMiB: 3, keys: 2 }]],
      },
    );
  });

/**
 * A table that only a recursive CTE in a later phase reads is among the tables that phase reads,
 * so its recipe stays (exec/plan.ts `visitRemaining`). #82 round 7 review (P3): the walk followed
 * `inputs`, `left`/`right` and `input` only, never a recursive CTE's `base` and `step`. The fix
 * names the CTE's tables only; the phase's admission entries stay main's (walked into the
 * remaining relations, the restore was refused at 48-54 MiB where main returned rows).
 */
it.each([
  // One operator reads both arms; an aggregation reads them, then has a phase of its own.
  { operator: "EXCEPT ALL", laterPhases: 0 },
  { operator: "EXCEPT", laterPhases: 1 },
])(
  "a recursive CTE read after the phase change keeps its table's recipe ($operator)",
  async ({ operator, laterPhases }) => {
    const core = await new StorageCore(2).open();
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
    const suspend = QueryRuntime.prototype.suspendProducer;
    const phases: Array<ReadonlySet<number>> = [];
    let governor: Governor | undefined;
    try {
      vi.spyOn(QueryRuntime.prototype, "suspendProducer").mockImplementation(async function (
        this: QueryRuntime,
        ...args: Parameters<QueryRuntime["suspendProducer"]>
      ) {
        phases.push(new Set(args[2] ?? []));
        return suspend.apply(this, args);
      });
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v INT)");
      await core.writeBatch(
        "insertBatch",
        "t",
        Array.from({ length: 2100 }, (_, id) => ({ id, v: id })),
      );
      await core.execute("CREATE TABLE u(id INT PRIMARY KEY, v INT)");
      await core.writeBatch("insertBatch", "u", [
        { id: 1, v: 5 },
        { id: 2, v: 7 },
      ]);
      const u = core.harness.path.catalog.tableByName("u")?.id;
      if (u === undefined) throw new Error("table u");
      const prepare = core.executor.prepare.bind(core.executor);
      vi.spyOn(core.executor, "prepare").mockImplementation((plan) => {
        const prepared = prepare(plan);
        return {
          ...prepared,
          execute: (request) =>
            prepared.execute({ ...request, governor: governor ?? request.governor }),
        };
      });
      const sql =
        "WITH RECURSIVE r(n) AS (SELECT v FROM u UNION ALL SELECT n + 1 FROM r WHERE n < 9) " +
        "SELECT MAX(CAST($1 AS TEXT)) AS x FROM t WHERE id IN (2050, 2051) " +
        `${operator} SELECT CAST(n AS TEXT) FROM r`;
      const value = "p".repeat(1 << 20);
      let changed = 0;
      for (let mib = 20; mib <= 72; mib += 2) {
        phases.length = 0;
        governor = new Governor(mib << 20);
        let outcome: string;
        try {
          const result = await core.execute(sql, [value]);
          if (result.kind !== "rows" || !("batches" in result)) throw new TypeError("rows");
          const rows = oracleRows(result);
          outcome = rows.length === 1 && rows[0]?.x === value ? "the row" : "wrong rows";
        } catch (error) {
          outcome = String((error as { sqlState?: string }).sqlState ?? error);
        }
        expect(["the row", "53200"], `${String(mib)} MiB`).toContain(outcome);
        expect(governor.usedBytes, `${String(mib)} MiB: everything returned`).toBe(0);
        for (const read of phases.slice(0, phases.length - laterPhases)) {
          changed++;
          expect(read.has(u), `${String(mib)} MiB: the CTE's table among a later phase's`).toBe(
            true,
          );
        }
      }
      expect(changed, "phase changes").toBeGreaterThan(0);
    } finally {
      vi.restoreAllMocks();
      await core.close();
    }
  },
);
