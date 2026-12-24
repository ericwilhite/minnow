import { describe, expect, it } from "vitest";
import {
  CLIENT_RETRY_WINDOW_MS,
  MAX_OUTSTANDING_REQUESTS,
  MAX_UNRESOLVED,
  RequestLedger,
  type RequestIdentity,
} from "./ledger.js";

const T0 = 1_000_000;
const request = (sequence: number, extra: Partial<RequestIdentity> = {}): RequestIdentity => ({
  clientId: "c1",
  sessionId: "s1",
  generation: 1,
  scope: "standalone",
  sequence,
  sentAtMs: T0,
  resolvedThrough: 0,
  ...extra,
});
const committed = (lsn: number, rowCount: number, at = T0) =>
  ({
    kind: "committed",
    lsn,
    counts: { rowCount },
    returning: false,
    command: "INSERT",
    recordedAtMs: at,
  }) as const;

describe("exactly-once request ledger", () => {
  it("answers a committed duplicate with its original counts and never re-executes it", () => {
    const ledger = new RequestLedger();
    expect(ledger.admit(request(1), T0).kind).toBe("execute");
    ledger.record("c1", 1, committed(10, 3));
    expect(ledger.admit(request(1), T0 + 5)).toEqual({
      kind: "duplicate",
      outcome: committed(10, 3),
    });
  });

  it("does not report a failed request as committed when a later one commits (review probe)", () => {
    const ledger = new RequestLedger();
    ledger.admit(request(1), T0);
    ledger.admit(request(2), T0);
    ledger.record("c1", 1, { kind: "failed", code: "UNIQUE", recordedAtMs: T0 });
    ledger.record("c1", 2, committed(11, 1));
    expect(ledger.admit(request(1), T0)).toMatchObject({
      kind: "duplicate",
      outcome: { kind: "failed" },
    });
    expect(ledger.admit(request(2), T0)).toMatchObject({
      kind: "duplicate",
      outcome: { kind: "committed" },
    });
  });

  it("handles concurrent, out-of-order and in-flight requests within the window", () => {
    const ledger = new RequestLedger();
    for (const sequence of [5, 2, 256, 1])
      expect(ledger.admit(request(sequence), T0).kind).toBe("execute");
    expect(ledger.admit(request(2), T0).kind).toBe("inFlight");
    expect(ledger.admit(request(MAX_OUTSTANDING_REQUESTS + 1), T0).kind).toBe("window");
    ledger.record("c1", 2, committed(12, 1));
    expect(ledger.admit(request(2), T0).kind).toBe("duplicate");
  });

  it("drops acknowledged outcomes and refuses their late duplicates", () => {
    const ledger = new RequestLedger();
    ledger.admit(request(1), T0);
    ledger.record("c1", 1, committed(10, 1));
    expect(ledger.admit(request(2, { resolvedThrough: 1 }), T0).kind).toBe("execute");
    expect(ledger.size).toBe(0);
    expect(ledger.admit(request(1, { resolvedThrough: 1 }), T0).kind).toBe("stale");
    expect(ledger.admit(request(300, { resolvedThrough: 1 }), T0).kind).toBe("window");
  });

  it("takes a request past the window with the list of unresolved ones, and drops the rest", () => {
    const ledger = new RequestLedger();
    ledger.admit(request(1), T0);
    ledger.admit(request(2), T0);
    ledger.record("c1", 1, committed(10, 1));
    ledger.record("c1", 2, committed(11, 1));
    const far = request(400, { unresolved: [1, 400] });
    // Asked without admitting: nothing is acknowledged by it.
    expect(ledger.peek(far, T0)).toEqual({ kind: "none" });
    expect(ledger.size).toBe(2);
    expect(ledger.admit(far, T0).kind).toBe("execute");
    expect(ledger.size).toBe(1);
    // Resolved ones are stale, whichever way it was said; the first one is still answered.
    for (const sequence of [2, 3, 399])
      expect(ledger.admit(request(sequence), T0).kind, String(sequence)).toBe("stale");
    expect(ledger.admit(request(1), T0).kind).toBe("duplicate");
    // A list sent earlier that arrives later takes nothing back.
    expect(ledger.admit(request(300, { unresolved: [1, 2, 300] }), T0).kind).toBe("stale");
    expect(ledger.admit(request(401, { unresolved: [400, 401] }), T0).kind).toBe("execute");
    expect(ledger.size).toBe(0);
    // A checkpoint holds no list: the next request that needs one brings it.
    ledger.record("c1", 400, committed(12, 1));
    const restored = RequestLedger.restore(ledger.checkpoint(), T0);
    expect(restored.admit(request(400, { unresolved: [400, 401] }), T0).kind).toBe("duplicate");
    expect(restored.admit(request(402, { unresolved: [402] }), T0).kind).toBe("execute");
    expect(restored.size).toBe(0);
  });

  it("refuses a request past the window that no list names, and a list past its bound", () => {
    const ledger = new RequestLedger();
    ledger.admit(request(1), T0);
    ledger.record("c1", 1, committed(10, 1));
    expect(ledger.admit(request(400, { unresolved: [1, 399] }), T0).kind).toBe("window");
    const list = Array.from({ length: MAX_UNRESOLVED + 1 }, (_, i) => i + 1_000);
    expect(ledger.admit(request(1_000, { unresolved: list }), T0).kind).toBe("window");
    expect(ledger.admit(request(1_001, { unresolved: list.slice(1) }), T0).kind).toBe("execute");
  });

  it("enforces expiry at the receiver and keeps every outcome an accepted retry needs", () => {
    const ledger = new RequestLedger();
    ledger.admit(request(1), T0);
    ledger.record("c1", 1, committed(10, 1, T0 + 50));
    // The last accepted retry, sent at T0, arrives as late as the window allows.
    const lastAccepted = T0 + CLIENT_RETRY_WINDOW_MS;
    ledger.prune(lastAccepted);
    expect(ledger.admit(request(1), lastAccepted).kind).toBe("duplicate");
    expect(ledger.admit(request(1), lastAccepted + 1).kind).toBe("expired");
    ledger.prune(T0 + 50 + CLIENT_RETRY_WINDOW_MS + 1);
    expect(ledger.size).toBe(0);
    ledger.prune(T0 + 3 * CLIENT_RETRY_WINDOW_MS);
    expect(ledger.checkpoint()).toEqual([]);
  });

  it("checkpoints committed outcomes only and restores them", () => {
    const ledger = new RequestLedger();
    ledger.admit(request(1), T0);
    ledger.admit(request(2), T0);
    ledger.record("c1", 1, committed(10, 4));
    ledger.record("c1", 2, { kind: "failed", code: "X", recordedAtMs: T0 });
    const restored = RequestLedger.restore(ledger.checkpoint(), T0);
    expect(restored.admit(request(1), T0)).toEqual({
      kind: "duplicate",
      outcome: committed(10, 4),
    });
    // A failure is not durable: after a restart the retry runs (the failed attempt changed nothing).
    expect(restored.admit(request(2), T0).kind).toBe("execute");
  });
});

describe("settling requests with no durable effect (Phase B ruling)", () => {
  it("frees a read without recording an outcome, so its retry runs again", () => {
    const ledger = new RequestLedger();
    expect(ledger.admit(request(1), T0).kind).toBe("execute");
    expect(ledger.admit(request(1), T0).kind).toBe("inFlight");
    ledger.settle("c1", 1);
    expect(ledger.size).toBe(0);
    // A retried read is executed again, never answered with a stored outcome.
    expect(ledger.admit(request(1), T0).kind).toBe("execute");
  });

  it("does not let a settled request linger in flight or block pruning", () => {
    const ledger = new RequestLedger();
    ledger.admit(request(1), T0); // a statement inside an open transaction
    ledger.admit(request(2), T0); // its commit
    ledger.settle("c1", 1);
    ledger.record("c1", 2, committed(10, 1));
    expect(ledger.admit(request(2), T0).kind).toBe("duplicate");
    ledger.admit(request(3, { resolvedThrough: 2 }), T0); // a rollback
    ledger.settle("c1", 3);
    ledger.prune(T0 + 3 * CLIENT_RETRY_WINDOW_MS);
    expect(ledger.checkpoint()).toEqual([]);
  });
});

describe("statements inside an open transaction (review A1-4 finding 3)", () => {
  const statement = (rowCount: number) =>
    ({
      kind: "statement",
      status: "ok",
      counts: { rowCount },
      returning: false,
      command: "INSERT",
      recordedAtMs: T0,
    }) as const;
  const inTransaction = (sequence: number, extra: Partial<RequestIdentity> = {}) =>
    request(sequence, { scope: "transaction", ...extra });

  it("answers a retried in-transaction statement from its session outcome, never twice (review probe)", () => {
    const ledger = new RequestLedger();
    let executed = 0;
    for (let attempt = 0; attempt < 2; attempt++) {
      const admission = ledger.admit(inTransaction(1), T0 + attempt);
      if (admission.kind === "execute") {
        executed += 1;
        expect(ledger.record("c1", 1, statement(4))).toBe(true);
      } else expect(admission).toEqual({ kind: "duplicate", outcome: statement(4) });
    }
    expect(executed).toBe(1);
  });

  it("keeps session outcomes out of the durable checkpoint and drops them when the session ends", () => {
    const ledger = new RequestLedger();
    ledger.admit(inTransaction(1), T0);
    ledger.record("c1", 1, statement(2));
    ledger.admit(request(2), T0);
    ledger.record("c1", 2, committed(10, 2));
    expect(ledger.checkpoint()[0]?.outcomes.map((o) => o.sequence)).toEqual([2]);
    ledger.endSession("c1", "s1", 1, T0);
    expect(ledger.admit(request(2), T0).kind).toBe("duplicate");
    // Its transaction rolled back with the generation: the retry is refused, never run.
    expect(ledger.admit(inTransaction(1), T0).kind).toBe("sessionLost");
  });
});

describe("session generations (review A1-5 finding 2, rulings R16.1 and R16.2)", () => {
  const statement = {
    kind: "statement",
    status: "ok",
    counts: { rows: 1 },
    returning: false,
    command: "INSERT",
    recordedAtMs: T0 + 1,
  } as const;
  const inTransaction = (sequence: number, extra: Partial<RequestIdentity> = {}) =>
    request(sequence, { scope: "transaction", ...extra });

  it("drops an ended generation's pending statements, so pruning forgets the client (review probe)", () => {
    const ledger = new RequestLedger();
    expect(ledger.admit(inTransaction(1), T0).kind).toBe("execute");
    ledger.endSession("c1", "s1", 1, T0);
    expect(ledger.inFlight).toBe(0);
    // The end marker lives two windows ("Sessions"); the client goes with it, not before.
    ledger.prune(T0 + 2 * CLIENT_RETRY_WINDOW_MS);
    expect(ledger.checkpoint()).toHaveLength(1);
    ledger.prune(T0 + 2 * CLIENT_RETRY_WINDOW_MS + 1);
    expect(ledger.checkpoint()).toEqual([]);
    // The probe's reconnect: the old statement, retried, is refused while the window allows it.
    const ledger2 = new RequestLedger();
    ledger2.admit(inTransaction(1), T0);
    ledger2.endSession("c1", "s1", 1, T0 + 5);
    expect(ledger2.admit(inTransaction(1), T0 + 10).kind).toBe("sessionLost");
    // The reconnected generation runs its own requests.
    expect(ledger2.admit(inTransaction(2, { generation: 2 }), T0 + 10).kind).toBe("execute");
  });

  it("ignores a completion that arrives after its generation ended (review probe)", () => {
    const ledger = new RequestLedger();
    ledger.admit(inTransaction(1), T0);
    ledger.endSession("c1", "s1", 1, T0);
    expect(ledger.record("c1", 1, statement)).toBe(false);
    expect(ledger.record("c1", 1, { kind: "failed", code: "X", recordedAtMs: T0 })).toBe(false);
    expect(ledger.size).toBe(0);
    // Not "duplicate": nothing was recorded for the dead transaction.
    expect(ledger.admit(inTransaction(1), T0 + 2).kind).toBe("sessionLost");
  });

  it("lets a commit pending at the end complete and record its durable outcome", () => {
    const ledger = new RequestLedger();
    ledger.admit(request(1), T0); // COMMIT (standalone), in progress
    ledger.endSession("c1", "s1", 1, T0);
    expect(ledger.inFlight).toBe(1);
    expect(ledger.record("c1", 1, committed(10, 3))).toBe(true);
    expect(ledger.admit(request(1), T0)).toEqual({ kind: "duplicate", outcome: committed(10, 3) });
    expect(ledger.checkpoint()[0]?.outcomes.map((o) => o.sequence)).toEqual([1]);
  });

  it("ends one session of a client without touching another's retry protection (R16.1)", () => {
    const ledger = new RequestLedger();
    const s2 = (sequence: number) => inTransaction(sequence, { sessionId: "s2" });
    ledger.admit(inTransaction(1), T0);
    ledger.record("c1", 1, statement);
    ledger.admit(s2(2), T0);
    ledger.record("c1", 2, statement);
    ledger.admit(s2(3), T0); // still executing in s2
    ledger.admit(inTransaction(4), T0); // still executing in s1
    ledger.endSession("c1", "s1", 1, T0);
    expect(ledger.admit(inTransaction(1), T0).kind).toBe("sessionLost");
    expect(ledger.admit(inTransaction(4), T0).kind).toBe("sessionLost");
    expect(ledger.admit(s2(2), T0)).toEqual({ kind: "duplicate", outcome: statement });
    expect(ledger.admit(s2(3), T0).kind).toBe("inFlight");
    expect(ledger.record("c1", 3, statement)).toBe(true);
    expect(ledger.admit(s2(3), T0).kind).toBe("duplicate");
    // Ending an older generation of s2 than the one in use changes nothing for it.
    ledger.endSession("c1", "s2", 0, T0);
    expect(ledger.admit(s2(2), T0).kind).toBe("duplicate");
  });

  it("runs standalone queries at least once: a settled nextval is re-executed (R16.2)", () => {
    const ledger = new RequestLedger();
    expect(ledger.admit(request(1), T0).kind).toBe("execute"); // SELECT nextval('s')
    ledger.settle("c1", 1);
    expect(ledger.admit(request(1), T0 + 1).kind).toBe("execute");
    ledger.settle("c1", 1);
    expect(ledger.size).toBe(0);
  });

  it("expires an ended generation's retries before the ledger forgets the generation", () => {
    const ledger = new RequestLedger();
    ledger.admit(inTransaction(1), T0);
    ledger.endSession("c1", "s1", 1, T0);
    ledger.admit(request(2), T0 + 2 * CLIENT_RETRY_WINDOW_MS); // the client stays active
    ledger.settle("c1", 2);
    ledger.prune(T0 + 2 * CLIENT_RETRY_WINDOW_MS + 1);
    expect(ledger.admit(inTransaction(1), T0 + 2 * CLIENT_RETRY_WINDOW_MS + 1).kind).toBe(
      "expired",
    );
  });
});

describe("end markers outlive pruning (TLA-ts ledger counterexamples)", () => {
  const inTransaction = (sequence: number, extra: Partial<RequestIdentity> = {}) =>
    request(sequence, { scope: "transaction", ...extra });

  it("keeps an idle client's end marker when its session ends after a quiet window (1A)", () => {
    const ledger = new RequestLedger();
    expect(ledger.admit(inTransaction(1), T0).kind).toBe("execute");
    ledger.record("c1", 1, {
      kind: "statement",
      status: "ok",
      counts: {},
      returning: false,
      command: "INSERT",
      recordedAtMs: T0,
    });
    // Idle for more than a window, then the connection drops: endSession and a prune at once.
    const end = T0 + CLIENT_RETRY_WINDOW_MS + 1;
    ledger.endSession("c1", "s1", 1, end);
    ledger.prune(end);
    expect(ledger.endedSessionCount).toBe(1);
    // A delayed retry of a later statement of that transaction, sent just before the end.
    const retry = inTransaction(2, { sentAtMs: end - 1 });
    expect(ledger.admit(retry, end + 1).kind).toBe("sessionLost");
  });

  it("keeps an active client's end marker past one window after the end (1A)", () => {
    const ledger = new RequestLedger();
    expect(ledger.admit(inTransaction(1), T0).kind).toBe("execute");
    const end = T0 + 5 * 60 * 1000;
    ledger.endSession("c1", "s1", 1, end);
    const later = end + CLIENT_RETRY_WINDOW_MS + 1;
    ledger.prune(later);
    expect(ledger.endedSessionCount).toBe(1);
    // Sent at the end, still inside the window at arrival.
    const retry = inTransaction(2, { sentAtMs: end });
    expect(ledger.admit(retry, end + CLIENT_RETRY_WINDOW_MS).kind).toBe("sessionLost");
    // The marker and its client go only once two windows have passed.
    ledger.prune(end + 2 * CLIENT_RETRY_WINDOW_MS + 1);
    expect(ledger.endedSessionCount).toBe(0);
    ledger.prune(end + 3 * CLIENT_RETRY_WINDOW_MS + 2);
    expect(ledger.checkpoint()).toEqual([]);
  });

  it("records an end marker for a client the ledger has never seen (1B)", () => {
    const ledger = new RequestLedger();
    // The connection closed before any request reached admission (or after an owner restart).
    ledger.endSession("c1", "s1", 1, T0);
    expect(ledger.endedSessionCount).toBe(1);
    expect(ledger.admit(inTransaction(1, { sentAtMs: T0 - 1 }), T0 + 5).kind).toBe("sessionLost");
    // The next generation runs; standalone requests are untouched.
    expect(ledger.admit(inTransaction(2, { generation: 2 }), T0 + 5).kind).toBe("execute");
    expect(ledger.admit(request(3), T0 + 5).kind).toBe("execute");
  });

  it("records an end marker after a restore that kept nothing for the client (1B)", () => {
    const ledger = RequestLedger.restore([], T0);
    ledger.endSession("c1", "s1", 1, T0);
    ledger.prune(T0 + CLIENT_RETRY_WINDOW_MS + 1);
    expect(ledger.admit(inTransaction(1), T0 + CLIENT_RETRY_WINDOW_MS).kind).toBe("sessionLost");
  });

  it("creates nothing for generation 0 and forgets a marker-only client once it expires", () => {
    const ledger = new RequestLedger();
    ledger.endSession("c1", "s1", 0, T0);
    expect(ledger.checkpoint()).toEqual([]);
    ledger.endSession("c1", "s1", 1, T0);
    expect(ledger.checkpoint()).toHaveLength(1);
    ledger.prune(T0 + 2 * CLIENT_RETRY_WINDOW_MS + 1);
    expect(ledger.endedSessionCount).toBe(0);
    expect(ledger.checkpoint()).toEqual([]);
  });

  it("bounds a stream of one-shot clients by pruning (production prune wiring)", () => {
    const ledger = new RequestLedger();
    for (let page = 0; page < 1_000; page += 1) {
      const now = T0 + page * 60_000; // one page load a minute
      const id = `page-${String(page)}`;
      expect(ledger.admit(request(1, { clientId: id, sentAtMs: now }), now).kind).toBe("execute");
      ledger.settle(id, 1);
      ledger.endSession(id, "s1", 1, now);
      ledger.prune(now);
      // Two windows of markers at most, plus the client in the newest minute.
      expect(ledger.checkpoint().length).toBeLessThanOrEqual(
        (2 * CLIENT_RETRY_WINDOW_MS) / 60_000 + 2,
      );
    }
  });
});
