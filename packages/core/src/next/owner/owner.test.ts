import { describe, expect, it } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import {
  CLIENT_RETRY_WINDOW_MS,
  MAX_UNRESOLVED,
  RequestLedger,
  type RequestIdentity,
} from "../format/ledger.js";
import {
  canHost,
  clientLockName,
  compareProtocol,
  hostLockName,
  lifecycleAction,
  ownerLockName,
  type LifecycleEvent,
} from "./election.js";
import {
  CommittedWithoutResultError,
  TransactionIdleTimeoutError,
  TransactionModeError,
  OutcomeUnknownError,
  OwnerUnresponsiveError,
  SessionLostError,
  fromWireError,
  ownerErrorRegistry,
  toWireError,
} from "./errors.js";
import {
  DEFAULT_RESULT_WINDOW_BYTES,
  PROTOCOL_VERSION,
  ProtocolError,
  parseClientMessage,
  type StatementRequest,
} from "./protocol.js";
import {
  RequestSequencer,
  classifyStatementText,
  isResendable,
  mayControlTransaction,
} from "./sequence.js";

/** Autocommit requests on the connection's default session, first generation. */
const SESSION = { sessionId: "0", generation: 1, scope: "standalone" } as const;

/** What a request sent now says of the client's requests, as client.ts `#post` puts it. */
const acknowledged = ({ resolvedThrough, unresolved }: RequestSequencer) => ({
  resolvedThrough,
  ...(unresolved === null ? {} : { unresolved }),
});

describe("RequestSequencer", () => {
  it("tracks resolvedThrough across out-of-order replies", () => {
    const sequencer = new RequestSequencer(8);
    const seqs = [1, 2, 3, 4].map(() => sequencer.issue());
    expect(seqs).toEqual([1, 2, 3, 4]);
    sequencer.resolve(3);
    sequencer.resolve(2);
    expect(sequencer.resolvedThrough).toBe(0);
    sequencer.resolve(1);
    expect(sequencer.resolvedThrough).toBe(3);
    expect(sequencer.outstanding).toBe(1);
    sequencer.resolve(3);
    expect(sequencer.resolvedThrough).toBe(3);
    expect(() => {
      sequencer.resolve(5);
    }).toThrow(RangeError);
  });

  it.each(seedsFor("next-request-sequencer", [1, 2, 3, 4]))(
    "says the highest sequence with all before it resolved, after replies in any order (seed %i)",
    (seed) => {
      const random = mulberry32(seed);
      const sequencer = new RequestSequencer(12);
      const waiting: number[] = [];
      const seen = { empty: 0, gap: 0, jump: 0 };
      for (let step = 0, issued = 0, before = 0; step < 3_000; step++) {
        if (waiting.length === 0 || random() < 0.5) {
          const seq = sequencer.issue(random() < 0.2);
          if (seq !== null) {
            expect(seq).toBe(++issued);
            waiting.push(seq);
          }
        } else {
          const [seq] = waiting.splice(Math.floor(random() ** 2 * waiting.length), 1);
          sequencer.resolve(seq ?? 0);
          // A second reply changes nothing.
          if (random() < 0.1) sequencer.resolve(seq ?? 0);
        }
        const through = waiting.length === 0 ? issued : Math.min(...waiting) - 1;
        expect(sequencer.resolvedThrough).toBe(through);
        expect(sequencer.unresolved).toEqual(issued > through + 12 ? waiting : null);
        if (waiting.length === 0) seen.empty++;
        if (issued > through + 12) seen.gap++;
        if (through > before + 1) seen.jump++;
        before = through;
      }
      expect(Object.values(seen).every((count) => count >= 10)).toBe(true);
    },
  );

  it("stops issuing at a full window and resumes when any request resolves", () => {
    const sequencer = new RequestSequencer(3);
    expect([sequencer.issue(), sequencer.issue(), sequencer.issue()]).toEqual([1, 2, 3]);
    expect(sequencer.issue()).toBeNull();
    sequencer.resolve(3);
    // The oldest one may be a write that waits for a transaction: it keeps one place, not all.
    expect(sequencer.issue()).toBe(4);
    expect(sequencer.unresolved).toEqual([1, 2, 4]);
    expect(sequencer.resolvedThrough).toBe(0);
    expect(sequencer.issue()).toBeNull();
    sequencer.resolve(1);
    expect(sequencer.issue()).toBe(5);
    // Close together again: `resolvedThrough` says it all.
    sequencer.resolve(2);
    expect(sequencer.unresolved).toBeNull();
    expect(sequencer.resolvedThrough).toBe(3);
  });

  it("goes past a full window only for an open transaction's own place, once more at most", () => {
    const sequencer = new RequestSequencer(2);
    expect([sequencer.issue(), sequencer.issue(), sequencer.issue()]).toEqual([1, 2, null]);
    expect([sequencer.issue(true), sequencer.issue(true), sequencer.issue(true)]).toEqual([
      3,
      4,
      null,
    ]);
  });

  it.each(seedsFor("next-request-ledger", [1, 2, 3, 4, 5, 6, 7, 8]))(
    "runs each request once and keeps no outcome too long, behind requests that wait (seed %i)",
    (seed) => {
      const random = mulberry32(seed),
        int = (n: number) => Math.floor(random() * n);
      const ledger = new RequestLedger(),
        sequencer = new RequestSequencer(),
        now = 1_000_000;
      /** Sent and not delivered: they arrive in any order, some of them twice. */
      const wire: RequestIdentity[] = [];
      /** Issued and not resolved; the `waiting` ones resolve only at the end. */
      const waiting = new Set<number>(),
        answered: number[] = [],
        executed = new Set<number>(),
        resolved = new Set<number>();
      let again = 0,
        apart = 0;
      const send = (seq: number) => {
        if (sequencer.unresolved !== null) apart++;
        wire.push({
          ...SESSION,
          clientId: "c",
          sequence: seq,
          sentAtMs: now,
          ...acknowledged(sequencer),
        });
      };
      const deliver = () => {
        const [identity] = wire.splice(int(wire.length), 1);
        if (identity === undefined) return;
        const { sequence } = identity;
        const { kind } = ledger.admit(identity, now);
        if (executed.has(sequence)) {
          again++;
          // Never run again: its outcome, or nothing once the client has said it holds it.
          expect(["duplicate", "stale"]).toContain(kind);
          if (!resolved.has(sequence)) expect(kind).toBe("duplicate");
          return;
        }
        expect(kind).toBe("execute");
        executed.add(sequence);
        ledger.record("c", sequence, {
          kind: "committed",
          lsn: sequence,
          counts: { t: 1 },
          returning: false,
          command: "INSERT",
          recordedAtMs: now,
        });
        if (!waiting.has(sequence)) answered.push(sequence);
      };
      const resolve = (seq: number) => {
        sequencer.resolve(seq);
        resolved.add(seq);
      };
      for (let step = 0; step < 6_000; step++) {
        const at = random();
        if (at < 0.35) {
          const seq = sequencer.issue(random() < 0.2);
          if (seq === null) continue;
          if (waiting.size < 200 && random() < 0.05) waiting.add(seq);
          send(seq);
          if (random() < 0.15) send(seq);
        } else if (at < 0.7) deliver();
        else {
          const [seq] = answered.splice(int(answered.length), 1);
          if (seq !== undefined) resolve(seq);
        }
        expect(ledger.size).toBeLessThanOrEqual(MAX_UNRESOLVED);
      }
      while (wire.length > 0) deliver();
      for (const seq of [...answered, ...waiting]) resolve(seq);
      const last = sequencer.issue() ?? 0;
      send(last);
      deliver();
      expect(ledger.size).toBe(1);
      expect(executed.size).toBe(last);
      expect(again).toBeGreaterThan(50);
      expect(apart).toBeGreaterThan(500);
    },
  );

  it("never trips the ledger's window, duplicate or stale rules when it follows the protocol", () => {
    // A seeded random schedule: issue, deliver (possibly twice, out of order), resolve.
    const ledger = new RequestLedger();
    const sequencer = new RequestSequencer();
    let state = 0x2545f491;
    const random = () => {
      state ^= state << 13;
      state ^= state >>> 17;
      state ^= state << 5;
      return (state >>> 0) / 2 ** 32;
    };
    const inFlight: number[] = [];
    const now = 1_000_000;
    let executed = 0;
    for (let step = 0; step < 5_000; step++) {
      if (random() < 0.55) {
        const seq = sequencer.issue();
        if (seq !== null) inFlight.push(seq);
        continue;
      }
      if (inFlight.length === 0) continue;
      const index = Math.floor(random() * inFlight.length);
      const seq = inFlight[index] ?? 0;
      const identity = (): RequestIdentity => ({
        ...SESSION,
        clientId: "c",
        sequence: seq,
        sentAtMs: now,
        ...acknowledged(sequencer),
      });
      const admission = ledger.admit(identity(), now);
      expect(admission.kind).not.toBe("window");
      expect(admission.kind).not.toBe("stale");
      expect(admission.kind).toBe("execute");
      executed++;
      ledger.record("c", seq, {
        kind: "committed",
        lsn: seq,
        counts: { t: 1 },
        returning: false,
        command: "INSERT",
        recordedAtMs: now,
      });
      // The reply was lost once in a while: the retry is answered from the ledger.
      if (random() < 0.2) {
        const retry = ledger.admit(identity(), now);
        expect(retry.kind).toBe("duplicate");
      }
      sequencer.resolve(seq);
      inFlight.splice(index, 1);
    }
    expect(executed).toBeGreaterThan(1_000);
    expect(ledger.size).toBeLessThanOrEqual(256);
  });

  it("re-runs a settled no-effect request on retry, and answers a recorded failure", () => {
    const ledger = new RequestLedger();
    const read: RequestIdentity = {
      ...SESSION,
      clientId: "c",
      sequence: 1,
      sentAtMs: 0,
      resolvedThrough: 0,
    };
    expect(ledger.admit(read, 1).kind).toBe("execute");
    ledger.settle("c", 1);
    expect(ledger.admit(read, 2).kind).toBe("execute");
    ledger.record("c", 1, { kind: "failed", code: "23505", recordedAtMs: 3 });
    const retry = ledger.admit(read, 4);
    expect(retry.kind === "duplicate" ? retry.outcome.kind : retry.kind).toBe("failed");
  });

  it("is refused as expired past the retry window, so the client resolves it locally", () => {
    const ledger = new RequestLedger();
    const admission = ledger.admit(
      { ...SESSION, clientId: "c", sequence: 1, sentAtMs: 0, resolvedThrough: 0 },
      CLIENT_RETRY_WINDOW_MS + 1,
    );
    expect(admission.kind).toBe("expired");
  });
});

describe("resendable requests", () => {
  const idle = { transaction: "idle", unresolvedControl: 0 } as const;

  it("keeps concurrent autocommit statements resendable", () => {
    expect(isResendable({ t: "statement", session: 0 }, idle)).toBe(true);
    expect(isResendable({ t: "write", session: 0 }, idle)).toBe(true);
    expect(isResendable({ t: "prepare" }, idle)).toBe(true);
  });

  it("is never resendable inside, or possibly inside, a transaction", () => {
    expect(isResendable({ t: "statement", session: 1 }, idle)).toBe(false);
    expect(
      isResendable({ t: "statement", session: 0 }, { transaction: "open", unresolvedControl: 0 }),
    ).toBe(false);
    expect(
      isResendable({ t: "statement", session: 0 }, { transaction: "idle", unresolvedControl: 1 }),
    ).toBe(false);
    for (const t of ["begin", "commit", "rollback"] as const)
      expect(isResendable({ t, session: 2 }, idle)).toBe(false);
  });

  it("classifies statements as the front end routes them (owner-statement-kind.test.ts checks it against the front end)", () => {
    const cases: ReadonlyArray<readonly [string, ReturnType<typeof classifyStatementText>]> = [
      ["BEGIN", "begin"],
      ["  begin;", "begin"],
      ["-- note\nCOMMIT", "commit"],
      // Bracketed comments nest, as in the front end: the second `*/` ends this one.
      ["/* a /* nested */ c */ rollback", "rollback"],
      // The front end refuses this one as unterminated.
      ["/* a /* b */ rollback", "unknown"],
      ["START TRANSACTION", "begin"],
      ["end", "commit"],
      ["SAVEPOINT a", "savepoint"],
      ["RELEASE SAVEPOINT a", "savepoint"],
      ["SELECT 1; BEGIN", "unknown"],
      ["select 1;  ;\n", "unknown"],
      ["select ';'", "other"],
      ["SELECT 1", "other"],
      ["INSERT INTO t VALUES (1)", "other"],
      ["-- begin\nSELECT 2", "other"],
      ["WITH x AS (SELECT 1) SELECT * FROM x", "other"],
      ["beginning", "other"],
    ];
    for (const [text, kind] of cases) {
      expect(classifyStatementText(text), text).toBe(kind);
      expect(mayControlTransaction(text), text).toBe(kind !== "other");
    }
  });
});

describe("parseClientMessage", () => {
  const statement: StatementRequest = {
    t: "statement",
    seq: 3,
    sentAtMs: 1,
    resolvedThrough: 2,
    live: false,
    resendable: true,
    retry: false,
    generation: 1,
    session: 0,
    text: "SELECT 1",
    prepared: null,
    knownColumnsVersion: -1,
    params: [],
    result: { windowBytes: DEFAULT_RESULT_WINDOW_BYTES, frameRows: null, wantRows: true },
  };

  it("accepts a well-formed request and signal", () => {
    expect(parseClientMessage(structuredClone(statement))).toEqual(statement);
    expect(parseClientMessage({ t: "cancel", target: 3, close: false }).t).toBe("cancel");
    expect(parseClientMessage({ t: "release", target: 3, through: 0 }).t).toBe("release");
    expect(parseClientMessage({ t: "liveness", held: true }).t).toBe("liveness");
    expect(parseClientMessage({ t: "hello", databaseId: null, protocol: PROTOCOL_VERSION }).t).toBe(
      "hello",
    );
  });

  it("rejects unknown kinds and broken headers", () => {
    expect(() => parseClientMessage(null)).toThrow(ProtocolError);
    expect(() => parseClientMessage({ t: "rpc-call" })).toThrow(ProtocolError);
    expect(() => parseClientMessage({ ...statement, seq: 0 })).toThrow(ProtocolError);
    expect(() => parseClientMessage({ ...statement, resolvedThrough: 3 })).toThrow(ProtocolError);
    expect(() => parseClientMessage({ ...statement, retry: undefined })).toThrow(ProtocolError);
    expect(parseClientMessage({ ...statement, unresolved: [1, 3, 9] }).t).toBe("statement");
    for (const unresolved of [null, 3, [], [1, 2], [3, 1], [3, 3], [0, 3], [1, "3"]])
      expect(() => parseClientMessage({ ...statement, unresolved })).toThrow(ProtocolError);
  });
});

describe("errors on the wire", () => {
  it("keep their class, code and fields through a structured clone", () => {
    for (const error of [
      new OwnerUnresponsiveError(10_000),
      new OutcomeUnknownError("unresponsive"),
      new TransactionIdleTimeoutError(30_000),
      new TransactionModeError(),
      new SessionLostError("transaction"),
      new CommittedWithoutResultError({ orders: 2 }),
    ]) {
      const back = fromWireError(structuredClone(toWireError(error)), ownerErrorRegistry);
      expect(back).toBeInstanceOf(error.constructor);
      expect(back.name).toBe(error.name);
      expect(back.message).toBe(error.message);
      const fields = (value: Error) =>
        Object.fromEntries(Object.entries(value).filter(([key]) => key !== "name"));
      expect(fields(back)).toEqual(fields(error));
    }
  });
});

describe("election and lifecycle", () => {
  it("names distinct locks per database and client", () => {
    const names = [
      ownerLockName("a"),
      hostLockName("a"),
      clientLockName("a", "00ff"),
      ownerLockName("b"),
    ];
    expect(new Set(names).size).toBe(names.length);
  });

  it("terminates on freeze and pagehide, flushes on hidden, and steps down on hidden only on mobile", () => {
    const table = (mobile: boolean) =>
      Object.fromEntries(
        (["freeze", "resume", "pagehide", "pageshow", "hidden", "visible"] as LifecycleEvent[]).map(
          (event) => [event, lifecycleAction(event, { mobile })],
        ),
      );
    expect(table(false)).toEqual({
      freeze: "terminate",
      resume: "none",
      pagehide: "terminate",
      pageshow: "none",
      hidden: "flush",
      visible: "none",
    });
    expect(table(true)).toMatchObject({
      hidden: "stepDown",
      freeze: "terminate",
      pagehide: "terminate",
    });
  });

  it("lets pages and dedicated workers host, unless superseded or hidden on mobile", () => {
    const page = {
      kind: "page",
      visible: true,
      platform: { mobile: true },
      superseded: false,
    } as const;
    expect(canHost(page)).toBe(true);
    expect(canHost({ ...page, visible: false })).toBe(false);
    expect(canHost({ ...page, visible: false, platform: { mobile: false } })).toBe(true);
    expect(canHost({ ...page, kind: "dedicatedWorker" })).toBe(true);
    expect(canHost({ ...page, kind: "sharedWorker" })).toBe(false);
    expect(canHost({ ...page, kind: "serviceWorker" })).toBe(false);
    expect(canHost({ ...page, superseded: true })).toBe(false);
  });

  it("orders protocol versions for supersession", () => {
    expect(compareProtocol(2, 2)).toBe("same");
    expect(compareProtocol(3, 2)).toBe("clientNewer");
    expect(compareProtocol(1, 2)).toBe("clientOlder");
  });
});
