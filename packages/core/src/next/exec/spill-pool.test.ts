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
import { Charge, KeptCharge, Pool, RowStep, SubCharge, type SpillIo } from "./spill-pool.js";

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

// A loop that cannot place one row asks for its room, then comes back for the row. Its room must
// still be there, whatever was freed in between, and the loop must end when the row cannot fit.
it.each(seedsFor("next-spill-pool-row-step", [0x401, 0x402, 0x403, 0x404]))(
  "holds one row's room until the row is taken, or refuses it (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const pick = (n: number) => Math.floor(random() * n);
    const governor = new Governor(8 * KB * KB);
    const base = 16 * KB;
    const grant = await governor.admit({ label: "pool", minimumBytes: base, spillable: true });
    const others = await governor.admit({ label: "others", minimumBytes: 0, spillable: true });
    const spare = 32 * KB;
    others.allocate(governor.capBytes - governor.reserveBytes - governor.usedBytes - spare);
    const pool = new Pool(new Charge(grant), base);
    // The step uses only the pool and its `need`.
    const io = { pool, need: (bytes: number) => pool.need(bytes, grant) } as unknown as SpillIo;
    const step = new RowStep(io, "test", "a row");
    for (let n = 0; n < 200; n++) {
      reach.beginHistory();
      const buffers = pick(base);
      if (!pool.allocate(buffers)) throw new Error("The base covers the buffers");
      // A buffer that did not fit the pool is the grant's: what the row's step frees is not.
      const past = pick(2) === 0 ? base - buffers + 1 + pick(spare - base) : 0;
      if (!pool.allocate(past)) throw new Error("The grant covers what is past the pool");
      const bytes = 1 + pick(60 * KB);
      await step.ask(bytes);
      expect(step.held).toBe(true);
      const { loaned } = pool;
      // Buffers sized for more rows come and go before the row is taken.
      const tried = 1 + pick(bytes);
      expect(pool.allocate(tried), "a buffer within the step").toBe(true);
      pool.free(tried);
      pool.free(buffers);
      expect(pool.allocate(buffers + bytes), "the row's own room").toBe(true);
      pool.free(buffers + bytes);
      if (loaned) reach.reach("row's loan held while buffers were freed");
      if (loaned && past > 0) reach.reach("row's loan held beside a buffer of the grant's");
      if (pick(3) === 0) {
        // The row was measured too low: more is a new step, the same again can never end.
        const more = buffers + bytes + 1 + pick(20 * KB);
        await step.ask(more);
        expect(pool.allocate(more), "the larger room").toBe(true);
        pool.free(more);
        reach.reach("row asked again for more");
        await expect(step.ask(more)).rejects.toMatchObject({ sqlState: "53200" });
        reach.reach("row refused for asking the same again");
      }
      step.end();
      pool.free(past);
      expect(step.held).toBe(false);
      expect(pool.loaned, `a loan outlived row ${String(n)}`).toBe(false);
    }
    expect(pool.used).toBe(0);
    pool.close();
    grant.close();
    others.close();
    expect(governor.usedBytes).toBe(0);
  },
);

// Memory that was never asked for is memory no one counted. It shows when it is given back.
it("refuses to take back more than it lent", async () => {
  const governor = new Governor(8 * KB * KB);
  const grant = await governor.admit({ label: "pool", minimumBytes: 64 * KB, spillable: true });
  const pool = new Pool(new Charge(grant), 64 * KB);
  expect(pool.allocate(10 * KB)).toBe(true);
  expect(pool.allocate(80 * KB), "past the pool, from the grant").toBe(true);
  expect(() => {
    pool.free(90 * KB + 1);
  }).toThrow("given back more than it lent");
  expect(pool.used, "a refused free changes nothing").toBe(90 * KB);
  // A buffer may be closed after its pool, as an aborted sort's output is.
  pool.close();
  expect(grant.allocated).toBe(0);
  expect(() => {
    pool.free(90 * KB + 1);
  }, "a closed pool still knows what it lent").toThrow("given back more than it lent");
  pool.free(90 * KB);
  expect(pool.used).toBe(0);
  expect(grant.allocated, "given back once").toBe(0);
  const kept = new KeptCharge(grant);
  expect(kept.keep(32 * KB)).toBe(true);
  expect(kept.allocate(KB)).toBe(true);
  expect(() => {
    kept.free(KB + 1);
  }).toThrow("given back more than it lent");
  kept.free(KB);
  kept.keep(0);
  expect(grant.allocated).toBe(0);
  grant.close();
  expect(governor.usedBytes).toBe(0);
});

// A user may see this refusal, so it has an SQLSTATE like every other (errors.ts `noRoom`).
it.each([true, false])(
  "refuses with 53200 when another step used the loan first (given back again: %s)",
  async (freed) => {
    const governor = new Governor(8 * KB * KB);
    const grant = await governor.admit({ label: "shared", minimumBytes: 64 * KB, spillable: true });
    const others = await governor.admit({ label: "others", minimumBytes: 0, spillable: true });
    others.allocate(governor.capBytes - governor.reserveBytes - governor.usedBytes);
    const pool = new Pool(new Charge(grant), 64 * KB);
    const refused = pool.need(164 * KB, grant).then(
      () => null,
      (error: unknown) => error,
    );
    // The loan is there, and the step that waits for it has not run again yet.
    while (grant.loaned === 0) await Promise.resolve();
    expect(grant.allocate(100 * KB)).toBe(true);
    expect(await refused).toMatchObject({ sqlState: "53200", name: "MemoryAdmissionError" });
    expect(pool.loaned).toBe(false);
    if (freed) grant.free(100 * KB);
    pool.close();
    grant.close();
    others.close();
    expect(governor.usedBytes).toBe(0);
  },
);

// The rows of a spilled partition stay while the other side goes by in steps.
it.each(seedsFor("next-spill-pool-partition", [0x5b1, 0x5b2, 0x5b3, 0x5b4]))(
  "a partition's rows leave the steps beside them their room (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const pick = (n: number) => Math.floor(random() * n);
    const base = 128 * KB;
    const governor = new Governor(8 * KB * KB);
    const grant = await governor.admit({ label: "join", minimumBytes: base, spillable: true });
    const others = await governor.admit({ label: "others", minimumBytes: 0, spillable: true });
    const leave = (room: number) => {
      others.free(others.allocated);
      others.allocate(
        Math.max(0, governor.capBytes - governor.reserveBytes - governor.usedBytes - room),
      );
    };
    const pool = new Pool(new Charge(grant), base);
    const keep = 48 * KB;
    const rows = new SubCharge(pool.charge, pool, keep);
    const held: number[] = [];
    const take = () => {
      const bytes = 1 + pick(24 * KB);
      const { lastingRoom, owes } = pool;
      const { allocated } = grant;
      const took = rows.allocate(bytes);
      if (took) held.push(bytes);
      const fromPool = lastingRoom - pool.lastingRoom;
      const fromGrant = grant.allocated - allocated;
      expect(fromPool + fromGrant).toBe(took ? bytes : 0);
      if (owes) expect(fromGrant, "taken where a step's loan goes back").toBe(0);
      if (fromPool > 0) {
        expect(pool.lastingRoom, "the room of the steps").toBeGreaterThanOrEqual(keep);
        if (!owes) {
          const free = pool.charge.allocate(bytes);
          if (free) pool.charge.free(bytes);
          expect(free, "taken from the pool though the grant has room").toBe(false);
        }
      }
      reach.beginHistory();
      if (fromGrant > 0) reach.reach("a partition's rows on the grant");
      if (fromPool > 0) reach.reach("a partition's rows on the pool");
      if (owes && !took) reach.reach("a partition's rows refused beside a step");
    };
    for (let n = 0; n < 400; n++) {
      if (pick(3) === 0) leave(pick(90 * KB));
      if (held.length > 0 && pick(3) === 0) rows.free(held.splice(pick(held.length), 1)[0] ?? 0);
      take();
      const bytes = 1 + pick(120 * KB);
      await pool.need(bytes, grant);
      expect(pool.allocate(bytes), "the step's own room").toBe(true);
      take();
      pool.free(bytes);
      expect(pool.loaned, `a loan outlived step ${String(n)}`).toBe(false);
    }
    for (const bytes of held) rows.free(bytes);
    expect(pool.used).toBe(0);
    pool.close();
    grant.close();
    others.close();
    expect(governor.usedBytes).toBe(0);
  },
);
