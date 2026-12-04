/**
 * The writer turn's order for writers held at the memory governor's turnstile (#69 r11 review P3,
 * declared `TURNSTILE_ARRIVAL_ORDER`). `WritePath.begin` waits at the turnstile first, then takes
 * the turn with #69's options; while the turnstile is closed, every new writer that holds no credit
 * waits there in arrival order, and the first released finds the turn free and takes it before the
 * others queue. So #69's rule that a write PostgreSQL runs at once (`ranAtOnce`) is served before a
 * lock waiter (`waits`) that arrived under the same holder applies only while the turnstile is
 * open; held there, they are served in arrival order. Either order is serial.
 *
 * W1 carries the flags compose gives a lock waiter (`UPDATE t SET id = 10 WHERE id = 1` behind A's
 * row lock: ranAtOnce false, waits true), W2 those of a write PostgreSQL runs at once (`INSERT INTO
 * t VALUES (10)`: ranAtOnce true). A change that serves W2 first with the turnstile closed fails
 * here, and is noticed.
 */
import { expect, it, vi } from "vitest";
import { Governor, WRITER_TURN_LIMIT, type Grant } from "../memory/governor.js";
import { Harness } from "../write/test-support.js";
import { TURNSTILE_ARRIVAL_ORDER } from "./divergences.js";

const MiB = 1 << 20;
const tick = () => new Promise<void>((resolve) => setImmediate(resolve));

for (const closed of [false, true])
  it(`serves a ran-at-once writer before a lock waiter only while the turnstile is open (${closed ? "closed" : "open"})`, async () => {
    const governor = new Governor(64 * MiB);
    const h = new Harness("strict", "memory");
    Object.defineProperty(h, "governor", { value: governor });
    const path = await h.open();
    let blocker: Grant | null = null;
    let asks: Promise<unknown> | null = null;
    try {
      if (closed) {
        // A request that cannot be admitted while the blocker holds the memory: writer turns that
        // end while it waits close the turnstile (WRITER_TURN_LIMIT of them).
        const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
        blocker = governor.tryAdmit({
          label: "blocker",
          minimumBytes: free - MiB,
          spillable: false,
        });
        if (blocker === null) throw new Error("blocker");
        const held = blocker.held;
        asks = governor
          .admitGroup({
            label: "asks",
            grants: [{ label: "asks", minimumBytes: held, spillable: false }],
          })
          .then((grants) => {
            for (const grant of grants) grant.close();
          });
      }
      const first = await path.begin();
      const queued = Array.from({ length: WRITER_TURN_LIMIT }, () => path.begin());
      first.rollback();
      for (let k = 0; k < WRITER_TURN_LIMIT - 1; k++) {
        const tx = await queued[k];
        tx?.rollback();
      }
      const a = await queued[WRITER_TURN_LIMIT - 1];
      if (a === undefined) throw new Error("no holder");
      const order: string[] = [];
      const w1 = path
        .begin({
          statements: ["UPDATE t SET id = 10 WHERE id = 1"],
          ranAtOnce: false,
          waits: true,
          creating: [],
        })
        .then((tx) => {
          order.push("W1");
          return tx;
        });
      await tick();
      const w2 = path
        .begin({
          statements: ["INSERT INTO t VALUES (10)"],
          ranAtOnce: true,
          waits: false,
          creating: [],
        })
        .then((tx) => {
          order.push("W2");
          return tx;
        });
      await tick();
      expect(governor.turnstileWaiters, "writers held at the turnstile").toBe(closed ? 2 : 0);
      a.rollback();
      await vi.waitFor(() => expect(order.length).toBeGreaterThan(0));
      const w1First = order[0] === "W1";
      (await (w1First ? w1 : w2)).rollback();
      (await (w1First ? w2 : w1)).rollback();
      expect(order, closed ? TURNSTILE_ARRIVAL_ORDER.id : "#69's order").toEqual(
        closed ? ["W1", "W2"] : ["W2", "W1"],
      );
    } finally {
      blocker?.close();
      await asks;
      await h.close();
    }
  });
