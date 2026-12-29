/**
 * Statements whose inner plans (scalar and `IN` subqueries, repeated parts, CTEs) find no memory
 * beside the plan that reads them, against PostgreSQL.
 *
 * Law (exec/run.ts `InnerPlanRefused`, next/memory/README.md): a statement alone under its cap is
 * refused only for a minimum above that cap. Memory that its own other plans hold is no reason: it
 * starts over, with the refused plan computed first. So a statement that runs under one cap runs
 * under every larger one, with PostgreSQL's rows, and gives everything back either way.
 *
 * Its caller may want room for the rows beside the plan, as live queries do (exec/executor.ts
 * `ResultRoom`). It gets what the plan leaves of it, so the statement runs with it under every cap
 * where it runs without. What an attempt that starts over had of it is no reason to wait: a request
 * that nothing can serve is named by the stall detector (`Governor.stallAfterMs`).
 *
 * The caps lie close together: a plan that is sized without a part of what it will hold is refused
 * between the cap where its small form runs and the one where the form it chose does.
 * The statements are those of start-over.test-support.ts.
 *
 * Limits: small tables, so that what a plan reserves decides and not what its rows need.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, START_OVER_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { QueryRuntime } from "../exec/run.js";
import { type Grant, Governor, MemoryAdmissionError } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { bag, startingOverStatement, startingOverTables } from "./start-over.test-support.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
let pg: PGlite, core: StorageCore, governor: Governor;
/** The room the statement's caller wants, and what it was given last. */
let wanted = 0,
  room: Grant | null = null;
const { stallAfterMs } = Governor;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  core = await new StorageCore().open();
  const prepare = core.executor.prepare.bind(core.executor);
  core.executor.prepare = (plan) => {
    const prepared = prepare(plan);
    return {
      ...prepared,
      execute: (request) =>
        prepared.execute({
          ...request,
          governor,
          ...(wanted === 0
            ? {}
            : {
                resultRoom: {
                  bytes: wanted,
                  granted: (grant) => {
                    room = grant;
                  },
                },
              }),
        }),
    };
  };
  Governor.stallAfterMs = 3_000;
  governor = new Governor(256 << 20);
  for (const sql of startingOverTables) {
    await pg.exec(sql);
    await core.execute(sql);
  }
}, 60_000);
afterAll(async () => {
  vi.restoreAllMocks();
  Governor.stallAfterMs = stallAfterMs;
  await pg.close();
  await core.close();
});
const reach = createReach("starting over", START_OVER_REACH);
afterAll(() => {
  reach.assertReached();
});

const CAPS = [...Array.from({ length: 21 }, (_, at) => 4 + at), 32, 48, 64, 128, 256, 512];

it.each(seedsFor("start-over", [0x5701, 0x5702, 0x5703]))(
  "a statement is refused for its minimum alone (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        startingOverStatement,
        async ({ sql, kinds, joined, computed, parameter, roomMib, fourth }) => {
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
            for (const cap of CAPS.filter(
              (mib, at) => ran !== null && mib >= ran && at % 4 === fourth,
            )) {
              const where = `${sql} [${String(cap)} MiB, a parameter of ${String(parameter)} bytes, ${String(roomMib)} MiB for its rows]`;
              governor = new Governor(cap << 20);
              first = 0;
              wanted = roomMib << 20;
              const outcome = await core.execute(sql, parameters).catch((error: unknown) => error);
              wanted = 0;
              room?.close();
              room = null;
              if (typeof outcome !== "object" || outcome === null || !("batches" in outcome))
                throw new Error(where, { cause: outcome });
              expect(bag(oracleRows(outcome as Parameters<typeof oracleRows>[0])), where).toEqual(
                expected,
              );
              expect(governor.usedBytes, where).toBe(0);
              if (first > 0) reach.reach("room for the rows");
            }
            expect(ran, sql).not.toBeNull();
          } finally {
            vi.restoreAllMocks();
          }
        },
      ),
      { seed, numRuns: 25, endOnFailure: true },
    );
  },
);
