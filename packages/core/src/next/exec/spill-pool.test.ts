/**
 * A spill pool's one progress loan.
 *
 * Law (memory/governor.ts rule 5): a loan is one step's. Once the step's own buffers are freed it
 * goes back, whatever else the pool holds, so the next step can always borrow.
 *
 * Generated: steps of random sizes, buffers that stay for long beside them and are allocated or
 * freed between and inside steps the grant paid for, and other holders that take and return the
 * grant's room.
 *
 * Limits: the pool alone, without `splitOverflow`, pinned or trimmed steps.
 */
import { afterAll, expect, it } from "vitest";
import { createReach, SPILL_POOL_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { StepLoans } from "../memory/step-loans.js";
import { ReservedGrant } from "./admission.js";
import { Charge, KeptCharge, Pool } from "./spill-pool.js";

const reach = createReach("spill pool steps", SPILL_POOL_REACH);
afterAll(() => {
  reach.assertReached();
});

const KB = 1024;

it.each(seedsFor("spill-pool-steps", [1, 2, 3, 4, 5, 6, 7, 8]))(
  "repays each step's loan (seed %i)",
  async (seed) => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const pick = (n: number) => Math.floor(random() * n);
    const base = 64 * KB;
    const governor = new Governor(32 * KB * KB);
    const grant = await governor.admit({ label: "pool", minimumBytes: base, spillable: true });
    const others = await governor.admit({ label: "others", minimumBytes: 0, spillable: true });
    /** Leaves about `room` bytes of the grant's to the pool. */
    const leave = (room: number) => {
      others.free(others.allocated);
      const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
      others.allocate(Math.max(0, free - room));
    };
    const pool = new Pool(new Charge(grant), base);
    const kept: number[] = [];
    const keep = (bytes: number) => {
      if (pool.allocate(bytes)) kept.push(bytes);
    };
    for (let n = 0; n < 400; n++) {
      if (pick(3) === 0) leave(pick(120 * KB));
      if (pick(3) === 0) keep(1 + pick(40 * KB));
      if (kept.length > 0 && pick(4) === 0) pool.free(kept.splice(pick(kept.length), 1)[0] ?? 0);
      const bytes = 1 + pick(80 * KB);
      const { loans, owes } = pool;
      await pool.need(bytes, grant);
      const borrowed = pool.loans > loans;
      expect(pool.allocate(bytes), "the step's own room").toBe(true);
      if (borrowed) reach.reach(owes ? "loan beside granted room" : "loan");
      // A buffer that outlives a step may use room the grant gave it, never a loan's.
      else if (pick(2) === 0) keep(1 + pick(20 * KB));
      pool.free(bytes);
      expect(pool.loaned, `a loan outlived step ${String(n)}`).toBe(false);
      if (pool.owes) reach.reach("granted room in use past its step");
    }
    for (const bytes of kept) pool.free(bytes);
    expect(pool.used).toBe(0);
    pool.close();
    grant.close();
    others.close();
    expect(governor.usedBytes).toBe(0);
  },
);

// A window keeps room for its next step and shares its grant with the sort that feeds it. A loan
// goes back whole at the end of its step, whoever allocated or freed while it was out.
it.each(seedsFor("next-spill-pool-shared", [0x6d1, 0x6d2, 0x6d3]))(
  "repays a loan beside kept room and another holder of the grant (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const pick = (n: number) => Math.floor(random() * n);
    const minimum = 64 * KB;
    const governor = new Governor(8 * KB * KB);
    const admit = (label: string, minimumBytes: number) =>
      governor.admit({ label, minimumBytes, spillable: true });
    const fixed = await admit("fixed", 2 * minimum);
    const extra = await admit("growth", 0);
    const others = await admit("others", 0);
    others.allocate(governor.capBytes - governor.reserveBytes - governor.usedBytes);
    const grant = new ReservedGrant(fixed, extra, minimum, new StepLoans(fixed, minimum, "lane"));
    const charge = new KeptCharge(grant);
    const sort = new Charge(grant);
    const pool = new Pool(charge, 8 * KB, true);
    expect(charge.keep(32 * KB)).toBe(true);
    const held: Array<[Charge, number]> = [];
    let took = 0;
    const step = () => {
      const old = pick(2) === 0 ? held.splice(pick(held.length), 1)[0] : undefined;
      old?.[0].free(old[1]);
      const owner = pick(2) === 0 ? charge : sort;
      const bytes = 1 + pick(20 * KB);
      if (!owner.allocate(bytes)) return;
      held.push([owner, bytes]);
      if (owner === sort) took++;
    };
    for (let n = 0; n < 400; n++) {
      step();
      const bytes = 1 + pick(60 * KB);
      await pool.need(bytes, grant);
      expect(pool.allocate(bytes), "the step's own room").toBe(true);
      const { loaned } = pool;
      took = 0;
      for (let k = pick(4); k > 0; k--) step();
      pool.free(bytes);
      expect(pool.loaned, `a loan outlived step ${String(n)}`).toBe(false);
      if (!loaned || took === 0) continue;
      reach.beginHistory();
      reach.reach("another holder took bytes during a loan");
    }
    for (const [owner, bytes] of held) owner.free(bytes);
    charge.keep(0);
    pool.close();
    expect(grant.allocated).toBe(0);
    grant.close();
    for (const one of [fixed, extra, others]) one.close();
    expect(governor.usedBytes).toBe(0);
  },
);
