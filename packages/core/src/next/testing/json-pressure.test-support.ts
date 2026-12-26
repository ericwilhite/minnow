/** Shared admission-wait / cancel / resume harness for JSON phase growth pressure suites. */
import type { PGlite } from "@electric-sql/pglite";
import { expect, vi } from "vitest";
import type { Execution } from "../exec/executor.js";
import { JsonPhaseOperator } from "../exec/json-phase.js";
import { yieldTask } from "../exec/pipeline.js";
import { Governor, type Grant } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

export interface JsonPressureCase {
  readonly pg: PGlite;
  readonly capBytes: number;
  readonly sql: string;
  readonly value: string;
  readonly cancel: boolean;
  readonly except: boolean;
  /** "progress": occupy all remaining credit including reserve via `admitGroup` on block;
   * "spillable": pre-admit a 0-byte spillable grant and fill up to cap - reserve on block. */
  readonly blockerMode: "progress" | "spillable";
  readonly checkCapacity: (maxCapacity: number) => void;
  readonly reach: {
    beginHistory(): void;
    reach(state: string): void;
  };
}

export async function runJsonPressureHistory(options: JsonPressureCase): Promise<void> {
  const { pg, capBytes, sql, value, cancel, except, blockerMode, checkCapacity, reach } = options;
  reach.beginHistory();
  const core = await new StorageCore().open(),
    governor = new Governor(capBytes);
  let blocker: Grant | undefined =
    blockerMode === "spillable"
      ? await governor.admit({
          label: "competing retained value",
          minimumBytes: 0,
          spillable: true,
        })
      : undefined;
  const expected = await pg.query(sql, [value]);
  const prepare = core.executor.prepare.bind(core.executor);
  let execution: Execution | undefined,
    waited = false,
    maxCapacity = 0;
  const prep = vi.spyOn(core.executor, "prepare").mockImplementation((plan) => {
    const p = prepare(plan);
    return {
      ...p,
      execute(request) {
        execution = p.execute({ ...request, governor });
        return execution;
      },
    };
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- actual receiver passed below
  const finish = JsonPhaseOperator.prototype.finish;
  const phases = vi.spyOn(JsonPhaseOperator.prototype, "finish").mockImplementation(function (
    this: JsonPhaseOperator,
  ) {
    maxCapacity = Math.max(maxCapacity, this.shared.capacity);
    return finish.call(this);
  });
  const admit = governor.admitGroup.bind(governor);
  const groups = vi.spyOn(governor, "admitGroup").mockImplementation(async (admitOptions) => {
    const total = admitOptions.grants.reduce((n, p) => n + p.minimumBytes, 0);
    const block =
      !waited && admitOptions.idleCredit !== undefined && total > admitOptions.idleCredit.held;
    if (block) {
      waited = true;
      if (blockerMode === "progress") {
        const held = await admit({
          label: "competing retained progress step",
          includesProgress: true,
          grants: [
            {
              label: "competing progress",
              minimumBytes: governor.capBytes - governor.usedBytes,
              spillable: false,
            },
          ],
        });
        blocker = held[0];
        if (!blocker) throw new Error("Missing competing native grant");
        expect(blocker.allocate(blocker.held)).toBe(true);
      } else {
        if (!blocker) throw new Error("Missing spillable blocker");
        expect(
          blocker.allocate(governor.capBytes - governor.reserveBytes - governor.usedBytes),
        ).toBe(true);
      }
    }
    const pending = admit(admitOptions);
    let settled = false;
    void pending.then(
      () => {
        settled = true;
      },
      () => {
        settled = true;
      },
    );
    if (block) {
      await yieldTask();
      await yieldTask();
      expect(settled, "growth must wait while another value owns the available credit").toBe(false);
      reach.reach("observed admission wait");
      if (cancel) {
        execution?.cancel();
        reach.reach("cancel waiting admission");
      } else reach.reach("resume waiting admission");
      blocker?.close();
    }
    return pending;
  });
  try {
    if (cancel)
      await expect(core.execute(sql, [value])).rejects.toMatchObject({ sqlState: "57014" });
    else {
      const result = await core.execute(sql, [value]);
      if (!("batches" in result)) throw new Error("Expected rows");
      expect(oracleRows(result)).toEqual(expected.rows);
      reach.reach("exact text");
    }
    expect(waited).toBe(true);
    if (!cancel) {
      checkCapacity(maxCapacity);
      expect(core.lastProfile?.operators.reduce((n, p) => n + p.spilledBytes, 0)).toBeGreaterThan(
        0,
      );
    }
    expect(governor.peakBytes).toBeLessThanOrEqual(governor.capBytes);
    reach.reach(except ? "EXCEPT ancestor" : "unary ancestor");
    reach.reach("growth handoff");
  } finally {
    blocker?.close();
    execution?.cancel();
    await Promise.allSettled(execution ? [execution.executed, execution.delivered] : []);
    groups.mockRestore();
    phases.mockRestore();
    prep.mockRestore();
    await core.close();
  }
  expect(governor.usedBytes).toBe(0);
  reach.reach("zero resources");
}
