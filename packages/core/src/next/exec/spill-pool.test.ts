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
import { Charge, Pool } from "./spill-pool.js";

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
