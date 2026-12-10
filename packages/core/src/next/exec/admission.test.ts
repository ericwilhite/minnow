import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { StepLoans } from "../memory/step-loans.js";
import { ReservedGrant } from "./admission.js";
import { Charge, Pool } from "./spill-pool.js";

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

it("grows a step's loan by only what its room lacks after another holder took trimmed room", async () => {
  const KiB = 1024;
  const governor = new Governor(8 * 1024 * 1024);
  const [fixed, growth, lane] = await governor.admitGroup({
    label: "modify",
    includesProgress: true,
    grants: [
      { label: "fixed", minimumBytes: 64 * KiB, spillable: false },
      { label: "growth", minimumBytes: 0, spillable: true },
      { label: "progress", minimumBytes: 1024 * KiB, spillable: false },
    ],
  });
  if (!fixed || !growth || !lane) throw new Error("admitGroup returned too few grants");
  // Bounded, as when the cap is full: room comes from the minimum and the step's one loan.
  const grant = new ReservedGrant(
    fixed,
    growth,
    64 * KiB,
    new StepLoans(lane, 1024 * KiB, "step"),
    true,
  );
  const pool = new Pool(new Charge(grant), 64 * KiB, false, true);
  await pool.need(400 * KiB, grant); // one loan of 336 KiB beside the pool's 64 KiB
  expect(pool.allocate(264 * KiB)).toBe(true);
  pool.trimStep(); // 136 KiB of loan room goes back to the grant...
  expect(new Charge(grant).allocate(136 * KiB)).toBe(true); // ...where another holder takes it
  const loaned = grant.loaned;
  // The step needs 100 KiB more and the lane holds 688 KiB more: the loan grows by 100 KiB.
  await pool.need(100 * KiB, grant);
  expect(grant.loaned - loaned).toBe(100 * KiB);
});
