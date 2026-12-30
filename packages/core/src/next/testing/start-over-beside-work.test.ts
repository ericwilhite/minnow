/**
 * Statements that start over with a subquery computed first, while other work takes the memory and
 * gives it back.
 *
 * Law (exec/run.ts `QueryExecution.#restart`, exec/preparation.ts): an attempt that ends gives back
 * all it holds before anything of its statement waits. So a statement ends when the other work has,
 * with its rows or with a refusal. A request that nothing can serve is named by the stall detector
 * (`Governor.stallAfterMs`).
 *
 * The other work takes what is free just when an attempt got its credit, so that the attempt has to
 * wait once more. It gives it back when the next attempt begins, or soon after.
 */
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { PreparationGovernor } from "../exec/preparation.js";
import { QueryRuntime } from "../exec/run.js";
import { type Grant, Governor, MemoryAdmissionError } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { bag, startingOverStatement, startingOverTables } from "./start-over.test-support.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("starting over beside other work", [
  "waited again with a subquery computed first",
  "ran",
]);
let core: StorageCore, governor: Governor;
const { stallAfterMs } = Governor;
beforeAll(async () => {
  core = await new StorageCore().open();
  const prepare = core.executor.prepare.bind(core.executor);
  core.executor.prepare = (plan) => {
    const prepared = prepare(plan);
    return { ...prepared, execute: (request) => prepared.execute({ ...request, governor }) };
  };
  governor = new Governor(256 << 20);
  for (const sql of startingOverTables) await core.execute(sql);
  Governor.stallAfterMs = 3_000;
}, 60_000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(async () => {
  Governor.stallAfterMs = stallAfterMs;
  await core.close();
  reach.assertReached();
});

it.each(seedsFor("start-over-beside-work", [0x5b01, 0x5b02, 0x5b03, 0x5b04]))(
  "they end when it does (seed %i)",
  async (seed) => {
    let other: Grant | null = null,
      first = 0,
      takes = 0;
    const random = mulberry32(seed),
      between = (least: number, most: number) => Math.floor(least + (most - least) * random());
    const take = (left: number): void => {
      if (first === 0 || other !== null || takes-- <= 0) return;
      const free = governor.capBytes - governor.reserveBytes - governor.usedBytes - left;
      if (free <= 0) return;
      const taken = governor.tryAdmit({
        label: "other work",
        minimumBytes: free,
        spillable: false,
      });
      other = taken;
      setTimeout(() => {
        taken?.close();
        if (other === taken) other = null;
      }, 20);
    };
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
    const { computeFirst } = QueryRuntime.prototype;
    vi.spyOn(QueryRuntime.prototype, "computeFirst").mockImplementation(function (
      this: QueryRuntime,
      slots,
      next,
    ) {
      const all = [...slots];
      first = Math.max(first, all.length);
      if (other !== null && all.length > 0)
        reach.reach("waited again with a subquery computed first");
      other?.close();
      other = null;
      computeFirst.call(this, all, next);
      const { beforeSizing } = this;
      if (beforeSizing !== null)
        this.beforeSizing = async () => {
          await beforeSizing();
          // Its first small requests are served, and it holds something when it has to wait.
          take(between(0, 1 << 20));
        };
    });
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
    const { regrow } = PreparationGovernor.prototype;
    vi.spyOn(PreparationGovernor.prototype, "regrow").mockImplementation(async function (
      this: PreparationGovernor,
      ...args
    ) {
      other?.close();
      other = null;
      await regrow.apply(this, args);
      take(0);
    });
    for (const { sql, parameter } of fc.sample(startingOverStatement, { seed, numRuns: 8 })) {
      const parameters = ["p".repeat(parameter)];
      governor = new Governor(256 << 20);
      takes = 0;
      const alone = await core.execute(sql, parameters);
      const expected = bag(oracleRows(alone as Parameters<typeof oracleRows>[0]));
      for (const cap of [10, 13, 16, 20, 24, 32, 48, 64]) {
        reach.beginHistory();
        const where = `${sql} [${String(cap)} MiB, a parameter of ${String(parameter)} bytes]`;
        governor = new Governor(cap << 20);
        first = 0;
        takes = 4;
        const hold = governor.tryAdmit({
          label: "work that ends soon",
          minimumBytes: Math.floor(governor.capBytes * 0.5),
          spillable: false,
        });
        const running = core.execute(sql, parameters).catch((error: unknown) => error);
        setTimeout(() => hold?.close(), 5);
        const outcome = await running;
        hold?.close();
        (other as Grant | null)?.close();
        other = null;
        expect(governor.usedBytes, where).toBe(0);
        if (outcome instanceof MemoryAdmissionError) continue;
        if (typeof outcome !== "object" || outcome === null || !("batches" in outcome))
          throw new Error(where, { cause: outcome });
        expect(bag(oracleRows(outcome as Parameters<typeof oracleRows>[0])), where).toEqual(
          expected,
        );
        reach.reach("ran");
      }
    }
  },
);
