/**
 * A snapshot replay cancelled while its input's read is still out rejects at once with the
 * caller's reason, and keeps that read's destination charged until the read settles (#84 round 3
 * review, moved to #83 by the lead: replay waited for the read before it rejected, holding 256 B).
 * Law: the lead's ruling for #83 (the outcome is prompt; memory goes back only once the read that
 * may still write into it has ended) and memory/governor.ts rule 8 (close returns every holding).
 */
import { expect, it } from "vitest";
import { countingBudget } from "../storage/space-test-support.js";
import { SnapshotReplay } from "../write/snapshot-source.js";

const PENDING = Symbol("pending");
const turn = () =>
  new Promise<typeof PENDING>((resolve) =>
    setImmediate(() => {
      resolve(PENDING);
    }),
  );

it.each([{ reason: "an Error" }, { reason: "a primitive" }])(
  "rejects at once with the caller's reason ($reason) and frees once the read settles",
  async ({ reason: kind }) => {
    const caller = new AbortController();
    const reason: unknown = kind === "an Error" ? new Error("caller") : 17;
    const budget = countingBudget(Infinity);
    let entered: () => void = () => undefined;
    const reached = new Promise<void>((resolve) => {
      entered = resolve;
    });
    let answer: () => void = () => undefined;
    const answered = new Promise<void>((resolve) => {
      answer = resolve;
    });
    const replay = new SnapshotReplay(
      {
        byteLength: 64,
        async readInto() {
          entered();
          await answered;
        },
      },
      budget,
      caller.signal,
    );
    const next = replay.next().then(
      () => "read",
      (error: unknown) => error,
    );
    await reached;
    caller.abort(reason);
    expect(await Promise.race([next, turn()]), "rejected by the next turn").toBe(reason);
    expect(budget.used, "the destination stays charged while the read is out").toBeGreaterThan(0);
    // Closing waits for the read: nothing is freed under it.
    let closed = false;
    const close = replay.return().then(() => {
      closed = true;
    });
    await turn();
    expect(closed, "close waits for the read").toBe(false);
    expect(budget.used).toBeGreaterThan(0);
    answer();
    await close;
    expect(budget.used, "freed once the read settled").toBe(0);
  },
);
