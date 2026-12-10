/** Proposal: grant-or-spill; governor rules 4, 6 and 7, including asynchronous spill holders. */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor, RESPILL_LIMIT, type Grant } from "./governor.js";
const MiB = 1024 * 1024;

it.each(seedsFor("next-memory-reclaim", [0xc401, 0xc402]))(
  "reclaims several breakers after the cache, within the cap (seed %i)",
  async (seed) => {
    const reach = createReach("next-memory-reclaim", [
      "multiple spills",
      "async spill",
      "cache first",
      "exact accounting",
    ]);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 2, max: 6 }),
        fc.integer({ min: 2, max: 6 }),
        async (count, size) => {
          reach.beginHistory();
          const gov = new Governor(16 * MiB),
            reader = await gov.admit({ label: "reader", minimumBytes: 0, spillable: true });
          let cached = 65536,
            asked = 0;
          const cache = gov.registerCache({
            get evictableBytes() {
              return cached;
            },
            evict() {
              const n = cached;
              cached = 0;
              cache.release(n);
              return n;
            },
          });
          expect(cache.charge(cached)).toBe(true);
          const grants = [];
          const room = gov.capBytes - gov.reserveBytes - cached;
          for (let i = 0; i < count; i++) {
            const g = await gov.admit({
              label: `breaker${String(i)}`,
              minimumBytes: 0,
              spillable: true,
            });
            grants.push(g);
            expect(g.allocate(Math.floor(room / count))).toBe(true);
            g.onReclaimRequest(async () => {
              expect(cached).toBe(0);
              reach.reach("cache first");
              asked++;
              await Promise.resolve();
              reach.reach("async spill");
              const bytes = g.allocated;
              g.free(bytes);
              g.release(bytes);
            });
          }
          try {
            expect(await reader.makeRoom?.(size * MiB)).toBe(true);
            expect(reader.allocate(size * MiB)).toBe(true);
            expect(asked).toBeGreaterThan(0);
            if (asked > 1) reach.reach("multiple spills");
            expect(gov.usedBytes).toBe(reader.held + grants.reduce((n, g) => n + g.held, 0));
            expect(gov.usedBytes).toBeLessThanOrEqual(gov.capBytes - gov.reserveBytes);
            reach.reach("exact accounting");
          } finally {
            reader.close();
            for (const g of grants) g.close();
            cache.unregister();
            expect(gov.usedBytes).toBe(0);
          }
        },
      ),
      { seed, numRuns: 50 },
    );
    reach.assertReached();
  },
);

it("shares an in-flight spill, and cancels one reader without cancelling the other", async () => {
  const gov = new Governor(8 * MiB),
    holder = await gov.admit({ label: "holder", minimumBytes: 7 * MiB, spillable: true }),
    a = await gov.admit({ label: "a", minimumBytes: 0, spillable: true }),
    b = await gov.admit({ label: "b", minimumBytes: 0, spillable: true });
  expect(holder.allocate(7 * MiB)).toBe(true);
  let finish!: () => void,
    calls = 0;
  const gate = new Promise<void>((resolve) => {
    finish = resolve;
  });
  holder.onReclaimRequest(async () => {
    calls++;
    await gate;
    holder.free(7 * MiB);
    holder.release(7 * MiB);
  });
  const cancel = new AbortController(),
    first = a.makeRoom?.(MiB, cancel.signal),
    second = b.makeRoom?.(MiB);
  const error = new Error("reader cancelled");
  cancel.abort(error);
  await expect(first).rejects.toBe(error);
  finish();
  expect(await second).toBe(true);
  expect(calls).toBe(1);
  a.close();
  b.close();
  holder.close();
  expect(gov.usedBytes).toBe(0);
});

it("propagates a spill failure rather than reporting memory refusal", async () => {
  const gov = new Governor(8 * MiB),
    holder = await gov.admit({ label: "holder", minimumBytes: 7 * MiB, spillable: true }),
    reader = await gov.admit({ label: "reader", minimumBytes: 0, spillable: true });
  const error = new Error("spill write failed");
  holder.onReclaimRequest(async () => {
    throw error;
  });
  await expect(reader.makeRoom?.(1)).rejects.toBe(error);
  reader.close();
  holder.close();
  expect(gov.usedBytes).toBe(0);
});

it("reserves a waiting read before another breaker can retake the released bytes", async () => {
  const gov = new Governor(8 * MiB),
    holder = await gov.admit({ label: "holder", minimumBytes: 7 * MiB, spillable: true }),
    reader = await gov.admit({ label: "reader", minimumBytes: 0, spillable: true }),
    competitor = await gov.admit({ label: "competitor", minimumBytes: 0, spillable: true });
  expect(holder.allocate(7 * MiB)).toBe(true);
  let stolen = false;
  holder.onReclaimRequest(() => {
    holder.free(7 * MiB);
    holder.release(7 * MiB);
    stolen = competitor.allocate(7 * MiB);
  });
  try {
    expect(await reader.makeRoom?.(MiB)).toBe(true);
    expect(stolen).toBe(false);
  } finally {
    reader.close();
    holder.close();
    competitor.close();
    expect(gov.usedBytes).toBe(0);
  }
});

it("re-evaluates free room when parallel column reads share a grant", async () => {
  const gov = new Governor(8 * MiB),
    holder = await gov.admit({ label: "holder", minimumBytes: 7 * MiB, spillable: true }),
    reader = await gov.admit({ label: "reader", minimumBytes: 0, spillable: true });
  expect(holder.allocate(7 * MiB)).toBe(true);
  let spills = 0;
  holder.onReclaimRequest(async () => {
    await Promise.resolve();
    if (spills++ === 0) {
      holder.free(MiB);
      holder.release(MiB);
    }
  });
  try {
    expect(await Promise.all([reader.makeRoom?.(MiB), reader.makeRoom?.(MiB)])).toEqual([
      true,
      true,
    ]);
    expect(reader.held).toBe(MiB);
    expect(spills).toBe(1);
  } finally {
    reader.close();
    holder.close();
    expect(gov.usedBytes).toBe(0);
  }
});

it.each(seedsFor("next-fresh-read-admission", [0xc41b, 0xc41c]))(
  "returns unused partial holdings before waiting for a complete fresh read (seed %i)",
  async (seed) => {
    const reach = createReach("fresh read admission", [
      "two",
      "more",
      "no-partial-wait",
      "completed",
      "released",
    ]);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 2, max: 4 }),
        fc.integer({ min: 1, max: 1024 }),
        async (count, extra) => {
          reach.beginHistory();
          const part = MiB,
            gov = new Governor(count * part),
            grants = [];
          for (let k = 0; k < count; k++) {
            const parts = await gov.admitGroup({
              label: `fresh${String(k)}`,
              includesProgress: true,
              grants: [{ label: `fresh${String(k)}`, minimumBytes: part, spillable: false }],
            });
            const grant = parts[0];
            if (!grant) throw new Error("missing fresh read minimum");
            grants.push(grant);
          }
          expect(gov.usedBytes).toBe(gov.capBytes);
          let completed = 0;
          const jobs = grants.map(async (grant) => {
            expect(await grant.makeRoom?.(part + extra)).toBe(true);
            expect(grant.allocate(part + extra)).toBe(true);
            grant.free(part + extra);
            grant.release(grant.held);
            completed++;
          });
          void Promise.allSettled(jobs);
          try {
            for (let tick = 0; tick < 32; tick++) await Promise.resolve();
            expect(
              completed,
              "at least one fresh read must progress without a partial reservation cycle",
            ).toBeGreaterThan(0);
            reach.reach("no-partial-wait");
            await Promise.all(jobs);
            expect(completed).toBe(count);
            reach.reach("completed");
            reach.reach(count === 2 ? "two" : "more");
          } finally {
            for (const grant of grants) grant.close();
            await Promise.allSettled(jobs);
            expect(gov.usedBytes).toBe(0);
            reach.reach("released");
          }
        },
      ),
      {
        seed,
        numRuns: 16,
        examples: [
          [2, 1],
          [4, 1024],
        ],
      },
    );
    reach.assertReached();
  },
);

/*
 * A spill's answer after new credit reaches its grant (memory/README.md "Spill answers"; the
 * law: a waiting statement is served exactly, or refused with 53200, and never waits forever).
 * Each history keeps one spillable grant of 8 units, 7 allocated, that a statement waiting for
 * 33 units of a 40-unit cap keeps. Units are 512 KiB.
 */
const U = 1 << 19;

const waitFor33 = (gov: Governor, spill: Grant, units = 33) =>
  gov
    .admitGroup({
      label: `needs ${String(units)}`,
      includesProgress: true,
      grants: [{ label: "space", minimumBytes: units * U, spillable: false }],
      holdings: () => ({ grants: [spill] }),
    })
    .then(
      (grants) => {
        for (const grant of grants) grant.close();
        return "served";
      },
      (error: unknown) => (error as { sqlState?: string }).sqlState ?? String(error),
    );

/** The outcome once the queue has had several turns to settle, else "pending". */
async function settled(outcome: Promise<string>): Promise<string> {
  for (let i = 0; i < 20; i++) {
    const now = await Promise.race([outcome, turnOf()]);
    if (now !== "pending") return now;
  }
  return "pending";
}
const turnOf = () =>
  new Promise<"pending">((resolve) =>
    setImmediate(() => {
      resolve("pending");
    }),
  );

/** Counts event-loop turns: it never advances while a loop runs in microtasks. */
function loopTurns() {
  let count = 0,
    on = true;
  const tick = () => {
    count++;
    if (on) setImmediate(tick);
  };
  setImmediate(tick);
  return {
    get count() {
      return count;
    },
    stop() {
      on = false;
    },
  };
}

function gate() {
  let open!: () => void;
  const promise = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { promise, open };
}

async function spillOf(gov: Governor): Promise<Grant> {
  const spill = await gov.admit({ label: "spill", minimumBytes: 8 * U, spillable: true });
  expect(spill.allocate(7 * U)).toBe(true);
  return spill;
}

// Astra review of the first spill-retry candidate, problem 1: a different donor's unit arrives
// during each pending answer, and each answer hands the spill's idle unit to a new peer. Every
// donated unit is idle in the spill when its answer ends, so another ask returns it: the
// statement must wait, and be served once the peers end. (It was refused for two donations.)
it.each([1, 2, 3, RESPILL_LIMIT])(
  "spills a unit donated during each of %i pending answers",
  async (n) => {
    const gov = new Governor(40 * U);
    const spill = await spillOf(gov);
    const donors: Grant[] = [],
      peers: Grant[] = [],
      gates: Array<ReturnType<typeof gate>> = [];
    for (let i = 0; i < n; i++) {
      donors.push(
        await gov.admit({ label: `donor${String(i)}`, minimumBytes: U, spillable: false }),
      );
      peers.push(await gov.admit({ label: `peer${String(i)}`, minimumBytes: 0, spillable: false }));
      gates.push(gate());
    }
    let calls = 0;
    spill.onReclaimRequest(() => {
      calls++;
      const next = peers.findIndex((peer) => peer.held === 0);
      const peer = peers[next];
      if (peer !== undefined && spill.held - spill.allocated >= U)
        expect(gov.transferCredit(spill, peer, U)).toBe(true);
      const spare = spill.held - spill.allocated;
      if (spare > 0) spill.release(spare);
      return next === -1 ? undefined : gates[next]?.promise;
    });
    const waiter = waitFor33(gov, spill);
    try {
      for (let i = 0; i < n; i++) {
        for (let t = 0; t < 20 && peers[i]?.held === 0; t++) await turnOf();
        expect(peers[i]?.held, `answer ${String(i + 1)} was asked`).toBe(U);
        const donor = donors[i];
        if (donor === undefined) throw new Error("missing donor");
        expect(gov.transferCredit(donor, spill, U)).toBe(true);
        gates[i]?.open();
      }
      expect(await settled(waiter), "the peers still hold what the spill gave them").toBe(
        "pending",
      );
      for (const peer of peers) peer.close();
      expect(await settled(waiter)).toBe("served");
      // Each donation was asked for, and the last answer, given at once, released it.
      expect(calls).toBeGreaterThanOrEqual(n + 1);
    } finally {
      for (const g of gates) g.open();
      for (const grant of [...peers, ...donors, spill]) grant.close();
      await waiter;
    }
    expect(gov.usedBytes).toBe(0);
  },
);

// The bound: past `RESPILL_LIMIT` extra asks for one waiting statement, the spill's answer is
// final, and the statement is refused (53200) rather than asking again.
it("refuses once a waiting statement has asked a spill again RESPILL_LIMIT times", async () => {
  const gov = new Governor(40 * U);
  const spill = await spillOf(gov);
  const donor = await gov.admit({
    label: "donor",
    minimumBytes: (RESPILL_LIMIT + 1) * U,
    spillable: false,
  });
  const peer = await gov.admit({ label: "peer", minimumBytes: 0, spillable: false });
  let calls = 0;
  // Each answer hands its idle unit to the peer, and the donor replaces it before the answer ends.
  spill.onReclaimRequest(async () => {
    calls++;
    if (spill.held - spill.allocated >= U) expect(gov.transferCredit(spill, peer, U)).toBe(true);
    await Promise.resolve();
    if (donor.held > 0) expect(gov.transferCredit(donor, spill, U)).toBe(true);
  });
  try {
    expect(await settled(waitFor33(gov, spill))).toBe("53200");
    expect(calls).toBe(1 + RESPILL_LIMIT);
  } finally {
    for (const grant of [peer, donor, spill]) grant.close();
  }
  expect(gov.usedBytes).toBe(0);
});

// Astra review of the first candidate, problem 2: each answer moves the spill's idle unit through
// other grants and back (via a helper admission, reported or nameless, or plainly), or toggles a
// unit between the spill and another grant. That unit never leaves: the answer is 53200, after a
// bounded number of asks, each in a later task than the one before (it asked 256 times in
// microtasks).
it.each(["plain", "nameless helper", "reported helper", "toggle"] as const)(
  "yields between asks of a spill that recycles its scratch, and refuses within the bound (%s)",
  async (mode) => {
    const gov = new Governor(40 * U);
    const chain = gov.openHolderChain("helper", "writer");
    const spill = await spillOf(gov);
    const hop = await gov.admit({ label: "hop", minimumBytes: 0, spillable: false });
    const returner = await gov.admit({ label: "returner", minimumBytes: 0, spillable: false });
    const float = await gov.admit({ label: "float", minimumBytes: U, spillable: false });
    const clock = loopTurns();
    const seen: number[] = [];
    spill.onReclaimRequest(async () => {
      seen.push(clock.count);
      // A failsafe far above the bound, so a mutant ends instead of starving the worker.
      if (seen.length > 64) return;
      expect(gov.transferCredit(spill, hop, U)).toBe(true);
      expect(gov.transferCredit(hop, returner, U)).toBe(true);
      if (mode === "plain" || mode === "toggle") await Promise.resolve();
      else
        (
          await gov.admit({
            label: "scratch helper",
            minimumBytes: U,
            spillable: false,
            holdsCredit: chain,
            ...(mode === "reported helper"
              ? { holdings: () => ({ grants: [returner] }) }
              : { nameless: true }),
          })
        ).close();
      expect(gov.transferCredit(returner, spill, U)).toBe(true);
      if (mode === "toggle")
        expect(
          float.held > 0
            ? gov.transferCredit(float, spill, U)
            : gov.transferCredit(spill, float, U),
        ).toBe(true);
    });
    try {
      expect(await settled(waitFor33(gov, spill))).toBe("53200");
      expect(seen.length).toBeGreaterThanOrEqual(1);
      expect(seen.length).toBeLessThanOrEqual(1 + RESPILL_LIMIT);
      for (let i = 1; i < seen.length; i++)
        expect(seen[i], `ask ${String(i + 1)} came in a later task`).toBeGreaterThan(
          seen[i - 1] ?? Infinity,
        );
    } finally {
      clock.stop();
      for (const grant of [spill, hop, returner, float]) grant.close();
      chain.close();
    }
    expect(gov.usedBytes).toBe(0);
  },
);

// Review of the second candidate (v16), finding 1: a unit the spill's own operator frees while
// its answer is pending is idle when the answer ends; one more ask returns it. The statement
// needs 34: the first answer's release leaves the spill 7 units, one too many.
it("spills a unit freed while its answer was pending", async () => {
  const gov = new Governor(40 * U);
  const spill = await spillOf(gov);
  const pending = gate();
  let calls = 0;
  spill.onReclaimRequest(() => {
    const idle = spill.held - spill.allocated;
    if (idle > 0) spill.release(idle);
    if (calls++ === 0) return pending.promise;
  });
  const waiter = waitFor33(gov, spill, 34);
  try {
    await turnOf();
    spill.free(U);
    pending.open();
    expect(await settled(waiter)).toBe("served");
    expect(calls).toBe(2);
  } finally {
    pending.open();
    spill.close();
    await waiter;
  }
  expect(gov.usedBytes).toBe(0);
});

// The same review, finding 2: a synchronous answer that allocates and frees the same scratch
// unit in its own call changes nothing the next ask could return. It is asked once.
it("asks a spill whose answer recycles scratch in its own call once", async () => {
  const gov = new Governor(40 * U);
  const spill = await spillOf(gov);
  const finite = await gov.admit({ label: "finite", minimumBytes: U, spillable: false });
  let calls = 0;
  spill.onReclaimRequest(() => {
    if (++calls > 64) return;
    expect(spill.allocate(U)).toBe(true);
    spill.free(U);
  });
  // 32 units fit beside the spill's 8 once the finite holder ends.
  const waiter = gov
    .admitGroup({
      label: "needs 32",
      includesProgress: true,
      grants: [{ label: "space", minimumBytes: 32 * U, spillable: false }],
      holdings: () => ({ grants: [spill] }),
    })
    .then((grants) => {
      for (const grant of grants) grant.close();
      return "served";
    }, String);
  try {
    expect(await settled(waiter)).toBe("pending");
    expect(calls).toBe(1);
    finite.close();
    expect(await settled(waiter)).toBe("served");
    expect(calls).toBe(1);
  } finally {
    finite.close();
    spill.close();
  }
  expect(gov.usedBytes).toBe(0);
});

// The same review, finding 3: a read at the head of the queue asked the spill, which freed a
// unit while that answer was pending. The read asks it again and is served, then the write
// queued behind it (it had waited for good: a read asks each holder once).
it("asks a spill again for a read at the head when a unit was freed during its answer", async () => {
  const gov = new Governor(40 * U);
  const spill = await gov.admit({ label: "spill", minimumBytes: 8 * U, spillable: true });
  expect(spill.allocate(8 * U)).toBe(true);
  const reader = await gov.admit({ label: "read", minimumBytes: 0, spillable: true });
  const pending = gate();
  let calls = 0;
  spill.onReclaimRequest(() => {
    if (calls++ === 0) return pending.promise;
    const idle = spill.held - spill.allocated;
    if (idle > 0) spill.release(idle);
  });
  const read = (reader.makeRoom?.(33 * U) ?? Promise.resolve(false)).then((ok) => {
    reader.close();
    return ok ? "served" : "refused";
  }, String);
  const write = waitFor33(gov, spill);
  try {
    spill.free(U);
    pending.open();
    expect(await settled(read)).toBe("served");
    expect(await settled(write)).toBe("served");
  } finally {
    pending.open();
    reader.close();
    spill.close();
    await write;
  }
  expect(gov.usedBytes).toBe(0);
});

/*
 * The adversarial review of the first per-waiter retry (its scripts: attack-1 to attack-7). Each
 * history gave a premature 53200, a spin, a lost error or a premature read-step refusal.
 */
const outcome = (pending: Promise<unknown>) =>
  pending.then(
    () => "served",
    (error: unknown) =>
      (error as { sqlState?: string }).sqlState ?? (error instanceof Error ? error.message : ""),
  );
const statement = (gov: Governor, units: number, grants: () => Grant[]) =>
  outcome(
    gov
      .admitGroup({
        label: "statement",
        includesProgress: true,
        grants: [{ label: "space", minimumBytes: units * U, spillable: false }],
        holdings: () => ({ grants: grants() }),
      })
      .then((granted) => {
        for (const grant of granted) grant.close();
      }),
  );

// Finding 1: another caller asked the spill for fewer bytes than the waiter needs, after the
// waiter's answer went stale. That answer is not the waiter's: it asks again for the rest.
it("asks a spill again for a waiter after another caller's smaller ask", async () => {
  const gov = new Governor(40 * U);
  const spill = await gov.admit({ label: "spill", minimumBytes: 10 * U, spillable: true });
  expect(spill.allocate(10 * U)).toBe(true);
  const breaker = await gov.admit({ label: "breaker", minimumBytes: 0, spillable: true });
  // From the whole cap: 39 units held leave an ordinary admission nothing.
  const [finite] = await gov.admitGroup({
    label: "finite",
    includesProgress: true,
    grants: [{ label: "finite", minimumBytes: 29 * U, spillable: false }],
  });
  if (finite === undefined) throw new Error("finite");
  const first = gate();
  let calls = 0;
  spill.onReclaimRequest(async (bytes) => {
    if (calls++ === 0) return first.promise;
    await Promise.resolve();
    const give = Math.min(bytes, spill.held - spill.allocated);
    if (give > 0) spill.release(give);
  });
  const waiter = statement(gov, 34, () => [spill]);
  try {
    spill.free(4 * U);
    first.open();
    for (let i = 0; i < 3; i++) await Promise.resolve();
    await breaker.reclaimRoom?.(2 * U);
    finite.close();
    expect(await settled(waiter)).toBe("served");
  } finally {
    first.open();
    for (const grant of [finite, breaker, spill]) grant.close();
    await waiter;
  }
  expect(gov.usedBytes).toBe(0);
});

// Finding 2: credit reached the spill while another caller's ask of it was pending. The waiter
// keeps waiting (that ask, or its own next one, returns it), and is served once it does.
it("keeps a waiter waiting while another caller's ask of its spill is pending", async () => {
  const gov = new Governor(40 * U);
  const spill = await gov.admit({ label: "spill", minimumBytes: 8 * U, spillable: true });
  expect(spill.allocate(8 * U)).toBe(true);
  const finite = await gov.admit({ label: "finite", minimumBytes: 20 * U, spillable: false });
  const donor = await gov.admit({ label: "donor", minimumBytes: U, spillable: false });
  const breaker = await gov.admit({ label: "breaker", minimumBytes: 0, spillable: true });
  const second = gate();
  let calls = 0;
  spill.onReclaimRequest(async () => {
    if (calls++ === 1) await second.promise;
    const idle = spill.held - spill.allocated;
    if (idle > 0) spill.release(idle);
  });
  const waiter = statement(gov, 32, () => [spill]);
  try {
    await turnOf();
    const direct = breaker.reclaimRoom?.(32 * U);
    expect(gov.transferCredit(donor, spill, U)).toBe(true);
    expect(await settled(waiter), "the pending ask may return the unit").toBe("pending");
    second.open();
    await direct;
    finite.close();
    expect(await settled(waiter)).toBe("served");
  } finally {
    second.open();
    for (const grant of [finite, donor, breaker, spill]) grant.close();
    await waiter;
  }
  expect(gov.usedBytes).toBe(0);
});

// Finding 3: a synchronous answer whose helper returns the scratch in a microtask, starting a
// drain each time. The asks stay within the bound, each after the first in a later task.
it("bounds a synchronous answer that recycles its scratch in a microtask", async () => {
  const gov = new Governor(40 * U);
  const chain = gov.openHolderChain("helper", "writer");
  const spill = await spillOf(gov);
  const hop = await gov.admit({ label: "hop", minimumBytes: 0, spillable: false });
  const clock = loopTurns();
  const seen: number[] = [];
  spill.onReclaimRequest(() => {
    seen.push(clock.count);
    if (seen.length > 64 || spill.held - spill.allocated < U) return;
    expect(gov.transferCredit(spill, hop, U)).toBe(true);
    void gov
      .admit({
        label: "scratch helper",
        minimumBytes: U,
        spillable: false,
        holdsCredit: chain,
        nameless: true,
      })
      .then((helper) => {
        gov.transferCredit(hop, spill, U);
        helper.close();
      });
  });
  try {
    expect(await settled(waitFor33(gov, spill))).toBe("53200");
    expect(seen.length).toBeLessThanOrEqual(1 + RESPILL_LIMIT);
    for (let i = 1; i < seen.length; i++)
      expect(seen[i], `ask ${String(i + 1)} came in a later task`).toBeGreaterThan(
        seen[i - 1] ?? Infinity,
      );
  } finally {
    clock.stop();
    for (const grant of [spill, hop]) grant.close();
    chain.close();
  }
  expect(gov.usedBytes).toBe(0);
});

// Finding 4: an answer from one grant does not stand for another. A spillable grant the
// statement comes to keep after its first asks counts as returnable until it is asked.
it("counts a statement's spillable grant as returnable until that grant is asked", async () => {
  const gov = new Governor(40 * U);
  const finite = await gov.admit({ label: "finite", minimumBytes: 20 * U, spillable: false });
  const other = await gov.admit({ label: "other", minimumBytes: U, spillable: true });
  expect(other.allocate(U)).toBe(true);
  other.onReclaimRequest(() => undefined);
  const own = await gov.admit({ label: "own", minimumBytes: U, spillable: false });
  const keeps: Grant[] = [own];
  const waiter = statement(gov, 28, () => keeps);
  const later = gov.carve(finite, "later spill", true, 15 * U);
  if (later === null) throw new Error("carve");
  let asked = 0;
  later.onReclaimRequest(() => {
    asked++;
    const idle = later.held - later.allocated;
    if (idle > 0) later.release(idle);
  });
  try {
    keeps.push(later);
    // A move into a grant the statement keeps runs the knot check before any drain asks it.
    expect(gov.transferCredit(finite, own, 1)).toBe(true);
    expect(await settled(waiter)).toBe("pending");
    finite.close();
    expect(await settled(waiter)).toBe("served");
    expect(asked).toBeGreaterThan(0);
  } finally {
    for (const grant of [finite, other, own, later]) grant.close();
    await waiter;
  }
  expect(gov.usedBytes).toBe(0);
});

// Finding 5: a waiter whose spill went stale asks it again itself, so a failing spill fails the
// waiter with the spill's error, not 53200 (the direct caller gets the same error).
it("fails a waiter with its spill's error when the spill fails after credit arrives", async () => {
  const gov = new Governor(40 * U);
  const spill = await gov.admit({ label: "spill", minimumBytes: 8 * U, spillable: true });
  expect(spill.allocate(8 * U)).toBe(true);
  const breaker = await gov.admit({ label: "breaker", minimumBytes: 0, spillable: true });
  const first = gate();
  let calls = 0;
  spill.onReclaimRequest(() => {
    if (calls++ === 0) return first.promise;
    throw new Error("spill operation failed");
  });
  const waiter = waitFor33(gov, spill);
  try {
    spill.free(U);
    first.open();
    await first.promise;
    await expect(breaker.reclaimRoom?.(28 * U)).rejects.toThrow("spill operation failed");
    expect(await settled(waiter)).toBe("Error: spill operation failed");
  } finally {
    first.open();
    for (const grant of [breaker, spill]) grant.close();
    await waiter;
  }
  expect(gov.usedBytes).toBe(0);
});

// Finding 6: a read that already holds allocated input waits while a holder it asked may still
// return room, and is served once it does, instead of a read-step refusal.
it("serves an allocated read once a holder it asked returns a unit freed meanwhile", async () => {
  const gov = new Governor(40 * U);
  const spill = await gov.admit({ label: "spill", minimumBytes: 8 * U, spillable: true });
  expect(spill.allocate(8 * U)).toBe(true);
  const reader = await gov.admit({ label: "reader", minimumBytes: U, spillable: true });
  expect(reader.allocate(U)).toBe(true);
  const first = gate();
  let calls = 0;
  spill.onReclaimRequest(() => {
    if (calls++ === 0) return first.promise;
    const idle = spill.held - spill.allocated;
    if (idle > 0) spill.release(idle);
  });
  // 7 + 1 + 27 units fit the 35 an ordinary read may use once the spill returns its unit.
  const read = outcome(reader.makeRoom?.(27 * U) ?? Promise.reject(new Error("no makeRoom")));
  try {
    spill.free(U);
    first.open();
    expect(await settled(read)).toBe("served");
    expect(calls).toBe(2);
  } finally {
    first.open();
    for (const grant of [reader, spill]) grant.close();
  }
  expect(gov.usedBytes).toBe(0);
});

// While another caller's ask of the spill is pending, the waiter's earlier answer does not stand:
// that ask may return what the waiter needs (its callback returns more the second time). A knot
// check meanwhile (credit moving into the statement's other grant) keeps the waiter waiting.
it("counts a spill as returnable while another caller's ask of it is pending", async () => {
  const gov = new Governor(40 * U);
  const spill = await spillOf(gov);
  const own = await gov.admit({ label: "own", minimumBytes: 0, spillable: false });
  const donor = await gov.admit({ label: "donor", minimumBytes: U, spillable: false });
  const breaker = await gov.admit({ label: "breaker", minimumBytes: 0, spillable: true });
  const second = gate();
  let calls = 0;
  spill.onReclaimRequest(() => {
    if (calls++ === 0) return undefined;
    return second.promise.then(() => {
      const idle = spill.held - spill.allocated;
      if (idle > 0) spill.release(idle);
    });
  });
  // 7 units after the release, the donor's unit moved into `own`, and 32: the whole cap.
  const waiter = statement(gov, 32, () => [spill, own]);
  try {
    await turnOf();
    expect(calls).toBe(1);
    const direct = breaker.reclaimRoom?.(U);
    expect(calls).toBe(2);
    expect(gov.transferCredit(donor, own, U)).toBe(true);
    expect(await settled(waiter), "the pending ask may return the idle unit").toBe("pending");
    second.open();
    await direct;
    expect(await settled(waiter)).toBe("served");
  } finally {
    second.open();
    for (const grant of [spill, own, donor, breaker]) grant.close();
    await waiter;
  }
  expect(gov.usedBytes).toBe(0);
});

/*
 * The Opus adversarial review of the bounded re-ask (its scripts m1, m3, m5). A stale answer was
 * never asked again for a waiter the governor does not drain for, and an owner's wake that a
 * spill's answer caused came too late: the waiter was refused 53200 although waiting serves it.
 */

// M1: the spill answers at once, then its operator frees 4 units; a drain an unrelated release
// starts, in a later task, asks it again. Before, `#task` advanced only on a drain the governor
// scheduled, which it schedules only for its own timed waiters, so the waiter waited forever.
it.each([
  ["an admission with no holdings", false],
  ["a statement whose holdings name another grant", true],
])("asks a stale spill again at a later drain for %s", async (_name, holds) => {
  const gov = new Governor(40 * U);
  const finite = await gov.admit({ label: "finite", minimumBytes: 24 * U, spillable: false });
  const own = await gov.admit({ label: "own", minimumBytes: U, spillable: false });
  const spill = await gov.admit({ label: "spill", minimumBytes: 8 * U, spillable: true });
  expect(spill.allocate(8 * U)).toBe(true);
  const other = await gov.admit({ label: "other", minimumBytes: 2 * U, spillable: false });
  let asks = 0;
  spill.onReclaimRequest(() => {
    asks++;
    const idle = spill.held - spill.allocated;
    if (idle > 0) spill.release(idle);
  });
  // 5 units free; it needs 7: the spill must return 2 of the 4 its operator frees.
  const waiter = outcome(
    gov
      .admitGroup({
        label: "waiter",
        includesProgress: true,
        grants: [{ label: "space", minimumBytes: 7 * U, spillable: false }],
        ...(holds ? { holdings: () => ({ grants: [own] }) } : {}),
      })
      .then((granted) => {
        for (const grant of granted) grant.close();
      }),
  );
  try {
    expect(await settled(waiter)).toBe("pending");
    spill.free(4 * U);
    await turnOf();
    other.release(U);
    expect(await settled(waiter)).toBe("served");
    expect(asks).toBe(2);
  } finally {
    for (const grant of [finite, own, spill, other]) grant.close();
    await waiter;
  }
  expect(gov.usedBytes).toBe(0);
});

// M3: the statement keeps the writer's grant and a sort's. The writer, asked first, returns
// nothing while the sort pins its rows; the sort's answer drops the pins and wakes the writer's
// owner (`release(0)`), inside its call or a microtask later. Waiting serves the statement: the
// writer then returns 6 units. Either wake makes the writer's answer stale, and a refusal waits
// for a later task than the asks, so a microtask's wake is seen first.
it.each(["inside the answer", "in a microtask"])(
  "asks the writer again after a sort's answer wakes it %s",
  async (when) => {
    const gov = new Governor(40 * U);
    const writer = await gov.admit({ label: "writer", minimumBytes: 10 * U, spillable: true });
    expect(writer.allocate(10 * U)).toBe(true);
    const sort = await gov.admit({ label: "sort", minimumBytes: 8 * U, spillable: true });
    expect(sort.allocate(8 * U)).toBe(true);
    let pinned = true,
      writerAsks = 0;
    writer.onReclaimRequest(() => {
      writerAsks++;
      if (pinned) return;
      writer.free(6 * U);
      writer.release(6 * U);
    });
    sort.onReclaimRequest(() => {
      pinned = false;
      if (when === "inside the answer") writer.release(0);
      else
        queueMicrotask(() => {
          writer.release(0);
        });
    });
    // 22 free, needs 25; kept beside it 18 (43 > 40) until the writer returns 6 (37 ≤ 40).
    const waiter = statement(gov, 25, () => [writer, sort]);
    try {
      expect(await settled(waiter)).toBe("served");
      expect(writerAsks).toBe(2);
    } finally {
      writer.close();
      sort.close();
      await waiter;
    }
    expect(gov.usedBytes).toBe(0);
  },
);

// M5: a statement whose holdings name no grant (pins only) asks another owner's spill like an
// admission keeping nothing: at a drain something else starts, never on a task the governor
// schedules, so it never asks the writer to reclaim between the steps of the writer's own work.
it("asks another owner's spill again only at a drain something else starts", async () => {
  const gov = new Governor(40 * U);
  const finite = await gov.admit({ label: "finite", minimumBytes: 24 * U, spillable: false });
  const writer = await gov.admit({ label: "writer", minimumBytes: 8 * U, spillable: true });
  expect(writer.allocate(8 * U)).toBe(true);
  let asks = 0;
  writer.onReclaimRequest(() => {
    asks++;
  });
  const waiter = statement(gov, 10, () => []);
  try {
    expect(await settled(waiter)).toBe("pending");
    writer.free(U);
    expect(await settled(waiter)).toBe("pending");
    expect(asks).toBe(1);
  } finally {
    finite.close();
    writer.close();
    await waiter;
  }
});

// M7 (second Opus review): a statement in a knot, 33 units beside its own fully allocated 8-unit
// spill (41 > 40), whose spill wakes the queue (`release(0)` on another account) on every answer
// and returns nothing. A wake its own answer caused, inside the callback or later in the task of
// the ask, makes that answer stale but does not restart the request's asks or their bound: it is
// asked again only in later tasks, at most 1 + RESPILL_LIMIT times, then refused 53200. (Before,
// the microtask wake re-asked in the same task forever, and the in-callback one every tick.)
it.each(["inside the answer", "in a microtask"])(
  "refuses a knot whose spill wakes the queue %s on every answer, within the bound",
  async (when) => {
    const gov = new Governor(40 * U);
    const spill = await gov.admit({ label: "spill", minimumBytes: 8 * U, spillable: true });
    expect(spill.allocate(8 * U)).toBe(true);
    const owner = await gov.admit({ label: "owner", minimumBytes: 0, spillable: false });
    const turns = loopTurns();
    const askedAt: number[] = [];
    spill.onReclaimRequest(() => {
      askedAt.push(turns.count);
      // A guard for the test's own sake: a spin stops waking, and the assertions below fail.
      if (askedAt.length > 100) return;
      if (when === "inside the answer") owner.release(0);
      else
        queueMicrotask(() => {
          owner.release(0);
        });
    });
    const waiter = statement(gov, 33, () => [spill]);
    try {
      expect(await settled(waiter)).toBe("53200");
      expect(askedAt.length).toBeLessThanOrEqual(1 + RESPILL_LIMIT);
      // Every ask after the first in a later event-loop turn than the one before it.
      for (let i = 1; i < askedAt.length; i++)
        expect(askedAt[i], `ask ${String(i)}`).toBeGreaterThan(askedAt[i - 1] ?? 0);
    } finally {
      turns.stop();
      spill.close();
      owner.close();
      await waiter;
    }
    expect(gov.usedBytes).toBe(0);
  },
);

// The M7 fix's own regression (row-wait-reclaim seed 25089): an admission keeping nothing asks
// the writer, which returns nothing while its rows are pinned; a microtask later the pins go and
// the writer's owner wakes the queue. That wake came in the task of the ask, so it only made the
// answer stale; nothing else drained, and the read waited forever. A wake drains at the next tick.
it("asks the writer again after its own wake in the task of the ask, for a waiter keeping nothing", async () => {
  const gov = new Governor(40 * U);
  const finite = await gov.admit({ label: "finite", minimumBytes: 24 * U, spillable: false });
  const writer = await gov.admit({ label: "writer", minimumBytes: 10 * U, spillable: true });
  expect(writer.allocate(4 * U)).toBe(true);
  let pinned = true,
    asks = 0;
  writer.onReclaimRequest(() => {
    asks++;
    if (pinned) {
      queueMicrotask(() => {
        pinned = false;
        writer.release(0);
      });
      return;
    }
    writer.release(writer.held - writer.allocated);
  });
  // 6 free; needs 10: the writer's 6 idle units, once unpinned.
  const waiter = outcome(
    gov
      .admitGroup({
        label: "read",
        includesProgress: true,
        grants: [{ label: "space", minimumBytes: 10 * U, spillable: false }],
      })
      .then((granted) => {
        for (const grant of granted) grant.close();
      }),
  );
  try {
    expect(await settled(waiter)).toBe("served");
    expect(asks).toBe(2);
  } finally {
    finite.close();
    writer.close();
    await waiter;
  }
  expect(gov.usedBytes).toBe(0);
});

// M9 (third Opus review): the answering grant's own owner wakes the queue inside its callback (its
// first ask retires a phase, and the next ask returns 6 units). The wake makes that very answer
// stale; recording the ask's serial after the call must not overwrite it, or the statement, 31
// units beside its own 10 (41 > 40), is refused although its next ask returns what it needs.
it("asks a grant again after its own owner wakes the queue inside its answer", async () => {
  const gov = new Governor(40 * U);
  const writer = await gov.admit({ label: "writer", minimumBytes: 10 * U, spillable: true });
  expect(writer.allocate(10 * U)).toBe(true);
  const other = await gov.admit({ label: "other", minimumBytes: 6 * U, spillable: false });
  let asks = 0,
    retired = false,
    returned = false;
  writer.onReclaimRequest(() => {
    asks++;
    if (returned) return;
    if (retired) {
      returned = true;
      writer.free(6 * U);
      writer.release(6 * U);
      return;
    }
    retired = true;
    writer.release(0);
  });
  const waiter = statement(gov, 31, () => [writer]);
  try {
    expect(await settled(waiter)).toBe("pending");
    expect(asks).toBe(2);
    other.close();
    expect(await settled(waiter)).toBe("served");
  } finally {
    other.close();
    writer.close();
    await waiter;
  }
  expect(gov.usedBytes).toBe(0);
});

// M8 (third Opus review): a waiter the governor does not drain for, and a spill whose owner wakes
// the queue twice from microtasks after every answer. The first wake marks the asks for the drain
// it starts; the second, in the same task, must not read that mark as a later task and restart the
// asks and their bound. The spill is asked at most 1 + RESPILL_LIMIT times, never in a spin.
it.each([
  ["an admission keeping nothing", false],
  ["a statement whose holdings name another grant", true],
])("bounds the asks of a spill woken twice after each answer for %s", async (_name, holds) => {
  const gov = new Governor(40 * U);
  const finite = await gov.admit({ label: "finite", minimumBytes: 25 * U, spillable: false });
  const own = await gov.admit({ label: "own", minimumBytes: U, spillable: false });
  const spill = await gov.admit({ label: "spill", minimumBytes: 8 * U, spillable: true });
  expect(spill.allocate(8 * U)).toBe(true);
  const a = await gov.admit({ label: "a", minimumBytes: 0, spillable: false });
  const b = await gov.admit({ label: "b", minimumBytes: 0, spillable: false });
  let asks = 0;
  spill.onReclaimRequest(() => {
    asks++;
    // A guard for the test's own sake: a spin stops waking, and the assertion below fails.
    if (asks > 100) return;
    queueMicrotask(() => {
      a.release(0);
    });
    queueMicrotask(() => {
      b.release(0);
    });
  });
  // 6 free; it needs 10: it waits for `finite`.
  const waiter = outcome(
    gov
      .admitGroup({
        label: "waiter",
        includesProgress: true,
        grants: [{ label: "space", minimumBytes: 10 * U, spillable: false }],
        ...(holds ? { holdings: () => ({ grants: [own] }) } : {}),
      })
      .then((granted) => {
        for (const grant of granted) grant.close();
      }),
  );
  try {
    expect(await settled(waiter)).toBe("pending");
    expect(asks).toBeLessThanOrEqual(1 + RESPILL_LIMIT);
    finite.close();
    expect(await settled(waiter)).toBe("served");
  } finally {
    for (const grant of [finite, own, spill, a, b]) grant.close();
    await waiter;
  }
  expect(gov.usedBytes).toBe(0);
});
