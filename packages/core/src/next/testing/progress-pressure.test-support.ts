/** Shared pinned-competitor + StepLoans observer harness for executor progress-pressure tests. */
import { expect, vi } from "vitest";
import { QueryRuntime } from "../exec/run.js";
import { Governor } from "../memory/governor.js";
import { StepLoans } from "../memory/step-loans.js";
import type { StorageCore } from "./storage-core.js";

// eslint-disable-next-line @typescript-eslint/unbound-method -- applied with original receiver
const reserve = QueryRuntime.prototype.reserve;
// eslint-disable-next-line @typescript-eslint/unbound-method -- applied with original receiver
const borrow = StepLoans.prototype.borrow;
// eslint-disable-next-line @typescript-eslint/unbound-method -- applied with original receiver
const restorePhase = QueryRuntime.prototype.restorePhase;

export interface ProgressObserved {
  pinned: boolean;
  loans: number;
  callLoans: number;
  cancelled: boolean;
}

export async function withPinnedProgressCompetitor(
  core: StorageCore,
  options: {
    readonly cancel: boolean;
    readonly cancelOn: "reserve" | "borrow";
  },
  body: (observed: ProgressObserved) => Promise<void>,
): Promise<void> {
  const governor = new Governor(128 << 20);
  let competitor = await governor.admit({
    label: "pinned competing holder",
    minimumBytes: 0,
    spillable: true,
  });
  const abort = new AbortController();
  const observed: ProgressObserved = { pinned: false, loans: 0, callLoans: 0, cancelled: false };
  const mocks: Array<{ mockRestore(): void }> = [];
  try {
    mocks.push(
      vi.spyOn(QueryRuntime.prototype, "reserve").mockImplementation(async function (
        this: QueryRuntime,
        ...args
      ) {
        await reserve.apply(this, args);
        if (this.request.governor === governor && !observed.pinned) {
          expect(
            competitor.allocate(governor.capBytes - governor.reserveBytes - governor.usedBytes),
          ).toBe(true);
          observed.pinned = true;
          if (options.cancel && options.cancelOn === "reserve") {
            observed.cancelled = true;
            queueMicrotask(() => abort.abort());
          }
        }
      }),
    );
    mocks.push(
      vi.spyOn(QueryRuntime.prototype, "restorePhase").mockImplementation(async function (
        this: QueryRuntime,
        ...args
      ) {
        if (this.request.governor !== governor) return restorePhase.apply(this, args);
        // A finite competitor releases for the next atomic phase, then pins ordinary headroom again.
        competitor.close();
        await restorePhase.apply(this, args);
        competitor = await governor.admit({
          label: "repinned competitor",
          minimumBytes: 0,
          spillable: true,
        });
        expect(
          competitor.allocate(governor.capBytes - governor.reserveBytes - governor.usedBytes),
        ).toBe(true);
      }),
    );
    mocks.push(
      vi.spyOn(StepLoans.prototype, "borrow").mockImplementation(function (
        this: StepLoans,
        bytes,
        signal,
      ) {
        if (this.label.includes("/aggregate#")) {
          observed.loans++;
          const slot = /\/loan\/(\d+)\/progress$/.exec(this.label)?.[1];
          if (slot !== undefined && Number(slot) >= 2) observed.callLoans++;
          expect(bytes).toBeLessThanOrEqual(this.capacity);
          if (options.cancel && !observed.cancelled) {
            observed.cancelled = true;
            queueMicrotask(() => abort.abort());
          }
        }
        return borrow.call(this, bytes, signal);
      }),
    );
    const prepare = core.executor.prepare.bind(core.executor);
    mocks.push(
      vi.spyOn(core.executor, "prepare").mockImplementation((plan) => {
        const prepared = prepare(plan);
        return {
          ...prepared,
          execute: (request) =>
            prepared.execute({
              ...request,
              governor,
              signal: AbortSignal.any([abort.signal, AbortSignal.timeout(60000)]),
            }),
        };
      }),
    );
    await body(observed);
  } finally {
    for (const mock of mocks.reverse()) mock.mockRestore();
    competitor.close();
    expect(governor.usedBytes).toBe(0);
    expect(core.spill.bytesInUse).toBe(0);
  }
}
