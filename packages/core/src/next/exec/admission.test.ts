import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { Governor, type Loan } from "../memory/governor.js";
import { StepLoans } from "../memory/step-loans.js";
import { ReservedGrant } from "./admission.js";
import { DeferredGrant } from "./deferred-grant.js";
import { allocatableFree } from "./row-expr-host.js";

it("protects a later probe's fixed buffers while a hash build exhausts growth", async () => {
  const governor = new Governor(8 * 1024 * 1024);
  const a = await governor.admit({ label: "build/extra", minimumBytes: 0, spillable: true });
  const b = await governor.admit({ label: "probe/extra", minimumBytes: 0, spillable: true });
  const fixed = await governor.admit({
    label: "fixed",
    minimumBytes: 2 * 1024 * 1024,
    spillable: true,
  });
  const build = new ReservedGrant(fixed, a, 1024 * 1024),
    probe = new ReservedGrant(fixed, b, 1024 * 1024);
  expect(build.allocate(6 * 1024 * 1024)).toBe(true);
  expect(build.allocate(1)).toBe(false);
  expect(probe.allocate(1024 * 1024)).toBe(true);
  expect(governor.usedBytes).toBe(7 * 1024 * 1024);
  build.close();
  probe.close();
  fixed.close();
  expect(governor.usedBytes).toBe(0);
});

it("keeps progress loans independent and frees both accounts exactly", async () => {
  const governor = new Governor(8 * 1024 * 1024);
  const a = await governor.admit({ label: "a/extra", minimumBytes: 0, spillable: true });
  const b = await governor.admit({ label: "b/extra", minimumBytes: 0, spillable: true });
  const fixed = await governor.admit({ label: "fixed", minimumBytes: 200, spillable: true });
  const first = new ReservedGrant(fixed, a, 100),
    second = new ReservedGrant(fixed, b, 100);
  const one = await first.borrow(1000),
    two = await second.borrow(2000);
  expect(first.allocate(1100)).toBe(true);
  expect(second.allocate(2100)).toBe(true);
  first.free(1100);
  second.free(2100);
  one.repay();
  two.repay();
  first.release(100);
  second.close();
  first.close();
  fixed.close();
  expect(governor.usedBytes).toBe(0);
});

// Rule 2 (memory/README.md): what a loan promises is there for its step, whatever others borrow.
it.each(seedsFor("reserved-grant-loans", [0xad31, 0xad32]))(
  "gives each of several loans all of its bytes (seed %i)",
  async (seed) => {
    let together = 0;
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 0, max: 400 }),
        fc.integer({ min: 1, max: 400 }),
        fc.array(fc.record({ bytes: fc.nat(500), use: fc.boolean(), at: fc.nat(8) }), {
          minLength: 4,
          maxLength: 20,
        }),
        async (credit, lane, steps) => {
          const governor = new Governor(8 * 1024 * 1024);
          const admit = (label: string, minimumBytes: number) =>
            governor.admit({ label, minimumBytes, spillable: true });
          const fixed = await admit("fixed", credit),
            extra = await admit("extra", 0),
            loans = new StepLoans(await admit("progress", lane), lane, "query#1/window#2");
          // Bounded: a step that needs more than its loan and the credit has nowhere to take it.
          const grant = new ReservedGrant(fixed, extra, credit, loans, true);
          const out: Array<{ readonly loan: Loan; used: boolean }> = [];
          const use = (step: (typeof out)[number]) => {
            if (step.used) return;
            expect(grant.allocate(step.loan.bytes)).toBe(true);
            step.used = true;
          };
          const giveBack = (at: number) => {
            const [step] = out.splice(at % out.length, 1);
            if (step === undefined) return;
            use(step);
            grant.free(step.loan.bytes);
            step.loan.repay();
          };
          for (const { bytes, use: now, at } of steps) {
            const lent = out.reduce((sum, { loan }) => sum + loan.bytes, 0);
            expect(grant.lendable).toBeLessThanOrEqual(credit + lane - lent);
            if (bytes > (grant.lendable ?? 0)) {
              await expect(grant.borrow(bytes)).rejects.toMatchObject({ sqlState: "53200" });
              if (out.length > 0) giveBack(at);
              else expect(bytes).toBeGreaterThan(credit + lane);
              continue;
            }
            const step = { loan: await grant.borrow(bytes), used: false };
            if (bytes > 0 && lent > 0 && lent + bytes > credit) together++;
            out.push(step);
            if (now) use(step);
          }
          while (out.length > 0) giveBack(steps.length);
          expect(grant.lendable).toBe(credit + lane);
          expect(grant.allocated).toBe(0);
        },
      ),
      { seed, numRuns: 100 },
    );
    expect(together, "loans that take more together than the credit").toBeGreaterThan(20);
  },
);

it("growRequiredExtra bounds extra allocation to loan.bytes, closes the gate and releases idle extra on repay, handles needed === 0, and unwinds on close during await", async () => {
  const governor = new Governor(8 * 1024 * 1024);
  const fixed = await governor.admit({ label: "fixed", minimumBytes: 1024, spillable: true });
  const extra = await governor.admit({ label: "scan/extra", minimumBytes: 0, spillable: true });
  const grant = new ReservedGrant(fixed, extra, 1024, null, true);

  // 1. needed === 0: free fixed credit already covers bytes -> 0-byte no-op loan (not null).
  const noop = await grant.growRequiredExtra(512);
  expect(noop).not.toBeNull();
  expect(noop?.bytes).toBe(0);
  noop?.repay();

  // 2. Bounded extra allocation enforces exact `loan.bytes` ceiling, not an unbounded gate.
  const loan = await grant.growRequiredExtra(4096);
  expect(loan).not.toBeNull();
  expect(loan?.bytes).toBe(3072);
  expect(grant.allocate(1024 + 3072)).toBe(true);
  expect(grant.allocate(1), "must not exceed loan.bytes on a bounded grant").toBe(false);
  grant.free(1024 + 3072);
  loan?.repay();

  // 3. After repay(), gate is closed and idle extra credit is released back to the governor.
  expect(extra.held, "repay() must release idle extra credit").toBe(0);
  expect(governor.usedBytes).toBe(1024);
  expect(grant.allocate(1025), "gate must close after repay()").toBe(false);
  expect(grant.allocate(1024)).toBe(true);
  grant.free(1024);

  // 4. Closing the grant while extra.reclaimRoom is pending returns null and releases idle extra.
  let finishReclaim!: (ok: boolean) => void;
  const origReclaim = extra.reclaimRoom?.bind(extra);
  const customExtra = {
    ...extra,
    get label() {
      return extra.label;
    },
    get held() {
      return extra.held;
    },
    get allocated() {
      return extra.allocated;
    },
    get loaned() {
      return extra.loaned;
    },
    get spillable() {
      return extra.spillable;
    },
    allocate: (b: number) => extra.allocate(b),
    free: (b: number) => extra.free(b),
    tryGrow: (b: number) => extra.tryGrow(b),
    release: (b: number) => extra.release(b),
    borrow: (b: number, s?: AbortSignal) => extra.borrow(b, s),
    close: () => extra.close(),
    reclaimRoom: async (b: number, s?: AbortSignal) => {
      const ok = (await origReclaim?.(b, s)) ?? false;
      return await new Promise<boolean>((resolve) => {
        finishReclaim = () => resolve(ok);
      });
    },
  };
  const fixed2 = await governor.admit({ label: "fixed2", minimumBytes: 1024, spillable: true });
  const closingGrant = new ReservedGrant(fixed2, customExtra, 1024, null, true);
  const pending = closingGrant.growRequiredExtra(4096);
  // Wait a microtask so reclaimRoom acquires credit and suspends on finishReclaim.
  await Promise.resolve();
  await Promise.resolve();
  closingGrant.close();
  finishReclaim(true);
  expect(await pending, "closing during reclaimRoom must return null").toBeNull();
  expect(extra.held, "idle extra credit acquired before close must be released").toBe(0);

  grant.close();
  fixed.close();
  fixed2.close();
  expect(governor.usedBytes).toBe(0);
});

it("unwraps DeferredGrant in allocatableFree and forwards reclaimRoom to its target", async () => {
  const governor = new Governor(8 * 1024 * 1024);
  const fixed = await governor.admit({
    label: "fixed",
    minimumBytes: 1024 + 65536,
    spillable: true,
  });
  const extra = await governor.admit({ label: "extra", minimumBytes: 0, spillable: true });
  const stepLoans = new StepLoans(fixed, 65536, "progress");
  const reserved = new ReservedGrant(fixed, extra, 1024, stepLoans);
  const deferred = new DeferredGrant("result");
  deferred.install(reserved, () => undefined);

  // Unborrowed progress capacity must NOT be counted as immediately allocatable.
  expect(deferred.held).toBe(1024 + 65536);
  expect(allocatableFree(deferred)).toBe(1024);

  // reclaimRoom forwards through DeferredGrant to ReservedGrant.extra.
  const spillable = await governor.admit({
    label: "spillable",
    minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
    spillable: true,
  });
  let reclaimed = 0;
  spillable.onReclaimRequest(() => {
    const idle = spillable.held - spillable.allocated;
    if (idle > 0) {
      reclaimed += idle;
      spillable.release(idle);
    }
  });
  expect(await deferred.reclaimRoom(16384)).toBe(true);
  expect(reclaimed).toBeGreaterThan(0);

  spillable.close();
  deferred.close();
  fixed.close();
  expect(governor.usedBytes).toBe(0);
});

it("lends a required step from the reserve when nothing else is left, and takes it back", async () => {
  const governor = new Governor(8 * 1024 * 1024);
  const fixed = await governor.admit({ label: "fixed", minimumBytes: 1024, spillable: true });
  const extra = await governor.admit({ label: "extra", minimumBytes: 0, spillable: true });
  for (const bounded of [false, true]) {
    const grant = new ReservedGrant(fixed, extra, 1024, null, bounded, undefined, false, true);
    expect(grant.allocate(1024)).toBe(true);
    const other = await governor.admit({
      label: "other",
      minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
      spillable: false,
    });
    expect(await grant.reclaimRoom(32, undefined, true)).toBe(false);
    expect(grant.allocate(32)).toBe(false);
    const loan = await grant.borrowRequired(32);
    expect(loan?.bytes).toBe(32);
    expect(grant.allocate(33)).toBe(false);
    expect(grant.allocate(32)).toBe(true);
    // One loan at a time.
    expect(await grant.borrowRequired(32)).toBeNull();
    grant.free(32);
    loan?.repay();
    loan?.repay();
    expect(governor.loanedBytes).toBe(0);
    expect(grant.allocate(32)).toBe(false);
    other.close();
    grant.close();
    expect(await grant.borrowRequired(32)).toBeNull();
  }
  fixed.close();
  extra.close();
  expect(governor.usedBytes).toBe(0);
});
