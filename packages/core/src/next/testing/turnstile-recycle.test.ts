/**
 * The writer turnstile after a log recycle (#77 r3 review P1, the reviewer's test).
 *
 * Law (governor.ts `turnstile` doc; memory/README.md "Admission order (R*)"): the turnstile opens
 * "when the writer goes idle and the request still cannot be served (the writer's turns are not
 * what it waits for: another batch of turns may go)".
 *
 * A log recycle takes the writer slot (`#takeSlot("maintenance")`). It freed it without reporting
 * a turn end (`writerTurnEnded`): when the last writer turn ended while the recycle waited for the
 * slot, that turn reported `idle: false`, nothing reported the idle writer after the recycle, and
 * a new writer stayed at the turnstile until the head admission left (an unrelated long query).
 * Every place that frees the slot now ends the turn (`WritePathImpl.#endTurn`).
 */
import { expect, it } from "vitest";
import { Governor, WRITER_TURN_LIMIT, type Grant } from "../memory/governor.js";
import { Harness } from "../write/test-support.js";

const MiB = 1 << 20;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

async function scenario(recycle: boolean) {
  const governor = new Governor(64 * MiB);
  const h = new Harness("strict", "memory");
  Object.defineProperty(h, "governor", { value: governor });
  const path = await h.open();
  let blocker: Grant | null = null;
  try {
    // Give the log something to recycle.
    const tx0 = await path.begin();
    tx0.rollback();
    const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
    blocker = governor.tryAdmit({ label: "blocker", minimumBytes: free - MiB, spillable: false });
    if (blocker === null) throw new Error("blocker");
    // B waits for the blocker (an unrelated long query): not for any writer turn.
    let bServed = false;
    const b = governor
      .admitGroup({
        label: "B",
        grants: [{ label: "B", minimumBytes: blocker.held, spillable: false }],
      })
      .then((grants) => {
        for (const grant of grants) grant.close();
        bServed = true;
        return "served";
      });
    // WRITER_TURN_LIMIT turns while B waits; the last ends with the slot wanted by someone.
    const first = await path.begin();
    const second = path.begin();
    first.rollback(); // idle false: second waits for the slot
    const t2 = await second;
    let recycled: Promise<void> | null = null;
    let third: Promise<{ rollback(): void }> | null = null;
    if (recycle)
      recycled = path.recycleLog(); // waits for the slot
    else third = path.begin();
    expect(WRITER_TURN_LIMIT).toBe(2);
    t2.rollback(); // idle false: the recycle (or third writer) waits for the slot
    if (recycled !== null) await recycled;
    if (third !== null) (await third).rollback(); // idle true
    await turn();
    // Nothing holds or waits for the writer slot now: the writer is idle.
    expect(path.waitingWriters).toBe(0);
    let began = false;
    const late = path.begin().then((tx) => {
      began = true;
      return tx;
    });
    for (let i = 0; i < 5; i++) await turn();
    const result = { began, atTurnstile: governor.turnstileWaiters, bServed };
    blocker.close();
    blocker = null;
    (await late).rollback();
    await b;
    return result;
  } finally {
    blocker?.close();
    await h.close();
    expect(governor.usedBytes).toBe(0);
  }
}

it("control: the last turn ends idle (a third writer), so a new writer begins", async () => {
  const result = await scenario(false);
  expect(result).toEqual({ began: true, atTurnstile: 0, bServed: false });
});

it("a recycle that held the slot last: the idle writer must not keep a new writer at the turnstile", async () => {
  const result = await scenario(true);
  expect(result).toEqual({ began: true, atTurnstile: 0, bServed: false });
});

it("a writer cancelled at the turnstile under a caller's stopping listener ends at once", async () => {
  // #84 round 8 review, P3: the turnstile listens on the caller's owned signal
  // (next/signals.ts `ownedSignal`), not on the caller's signal itself, as main did. A caller's
  // listener added first that stops the abort event's propagation then cannot keep a cancelled
  // writer at the closed turnstile (main: it stayed there, `turnstileWaiters` 1).
  const governor = new Governor(64 * MiB);
  const h = new Harness("strict", "memory");
  Object.defineProperty(h, "governor", { value: governor });
  const path = await h.open();
  const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
  const blocker = governor.tryAdmit({
    label: "blocker",
    minimumBytes: free - MiB,
    spillable: false,
  });
  if (blocker === null) throw new Error("blocker");
  // B waits for the blocker, not for any writer turn: the turnstile closes once its turns pass.
  const b = governor
    .admitGroup({
      label: "B",
      grants: [{ label: "B", minimumBytes: blocker.held, spillable: false }],
    })
    .then((grants) => {
      for (const grant of grants) grant.close();
    });
  try {
    let writer = await path.begin();
    // WRITER_TURN_LIMIT turns complete while B waits; the last writer holds the turn.
    for (let k = 0; k < WRITER_TURN_LIMIT; k++) {
      const next = path.begin();
      writer.rollback();
      writer = await next;
    }
    const last = writer;
    const stop = new AbortController();
    stop.signal.addEventListener("abort", (event) => event.stopImmediatePropagation(), {
      once: true,
    });
    const outcome = path.begin({ signal: stop.signal }).then(
      (tx) => {
        tx.rollback();
        return "began";
      },
      (error: unknown) => (error === stop.signal.reason ? "the caller's reason" : error),
    );
    await turn();
    expect(governor.turnstileWaiters, "at the turnstile").toBe(1);
    stop.abort(new Error("caller"));
    const early = await Promise.race([
      outcome,
      (async () => {
        for (let k = 0; k < 20; k++) await turn();
        return "still at the turnstile";
      })(),
    ]);
    // Lets a writer that stayed at the turnstile through, so the test ends either way.
    last.rollback();
    expect(early).toBe("the caller's reason");
    expect(governor.turnstileWaiters).toBe(0);
    await outcome;
  } finally {
    blocker.close();
    await b;
    await h.close();
  }
}, 60_000);
