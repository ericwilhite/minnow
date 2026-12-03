/**
 * A client's requests reach the owner in issue order across its connections, a call cancelled
 * before its request was sent ends with the caller's reason and no effect, and the data is what
 * running the uncancelled requests one at a time in issue order gives. #84 round 5 review, P1:
 * an UPDATE issued after hello and before welcome was posted at once and ran before the INSERT
 * issued before it; a transaction cancelled in that interval left a request pending. Round 6
 * review, P1: a request issued while an earlier one's parameters were copied overtook the queue
 * (3, 1, 2 where issue order is 1, 2, 3), a replaced connection's continuation drained the new
 * one early, and a BEGIN issued during a reconnect was refused as lost. Law: next/README.md (a
 * client's statements are a sequence, sent once and in issue order, also across a handshake and
 * a reconnect; a session is lost only by a transaction that was open on the old connection) and
 * the unsent-request contract.
 *
 * Generated: the connection (the first one, or a reconnect after the first), and a sequence of
 * order-sensitive writes (`v = v * a + b`), each issued at a stage of that connection (before it,
 * during its hello, between its welcome and the drain, or after), through the facade or the
 * protocol client. A protocol write may issue another write from a parameter getter while it is
 * being copied for the wire (nested). Requests not yet sent may be cancelled at once, behind a
 * listener that stops the event or not; a callback transaction may be cancelled, or (once per
 * history) commit an update of its own row. The oracle applies the uncancelled writes in the
 * order they were actually issued.
 */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { createReach, PRE_WELCOME_ORDER_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const reach = createReach("pre-welcome order", PRE_WELCOME_ORDER_REACH);
afterAll(() => {
  reach.assertReached();
});

const STAGES = ["before connect", "during hello", "before drain", "connected"] as const;
type Stage = (typeof STAGES)[number];
/** The first connection; a reconnect after it; or a first connection replaced by a reconnect at
 * its welcome, before its drain (its continuation must not drain the replacement). */
type Connection = "first" | "reconnect" | "replace";

interface Op {
  readonly stage: Stage;
  readonly kind: "write" | "nested" | "transaction" | "commit";
  readonly entry: "facade" | "protocol";
  readonly a: number;
  readonly b: number;
  /** Cancelled right after it is issued (only a request not yet sent). */
  readonly cancel: boolean;
  readonly stopped: boolean;
}

interface Case {
  readonly connection: Connection;
  readonly ops: readonly Op[];
}

/** Whether a request issued at `stage` is surely not sent yet (on a reconnect, "before connect"
 * means while the first connection is up: it is sent at once). */
const unsent = (connection: Connection, stage: Stage): boolean =>
  stage === "during hello" ||
  stage === "before drain" ||
  (stage === "before connect" && connection !== "reconnect");

const opArb: fc.Arbitrary<Op> = fc.record({
  stage: fc.constantFrom(...STAGES),
  kind: fc.constantFrom<Op["kind"]>("write", "write", "write", "nested", "transaction", "commit"),
  entry: fc.constantFrom<Op["entry"]>("facade", "protocol"),
  a: fc.integer({ min: 2, max: 3 }),
  b: fc.integer({ min: 0, max: 3 }),
  cancel: fc.boolean(),
  stopped: fc.boolean(),
});

/** Makes a generated history one whose outcome is known: cancels only what is unsent, a nested
 * write through the protocol client uncancelled, one committing transaction at most, issued where
 * no old connection can have seen it. */
function shape(connection: Connection, raw: readonly Op[]): Case {
  let commits = 0;
  const ops = raw.map((op): Op => {
    const early = unsent(connection, op.stage);
    if (op.kind === "nested") return { ...op, entry: "protocol", cancel: false };
    if (op.kind === "commit") {
      if (commits++ > 0)
        return {
          ...op,
          kind: "transaction",
          entry: "facade",
          stage: early ? op.stage : "during hello",
          cancel: true,
        };
      const stage =
        connection === "reconnect" && op.stage === "before connect" ? "during hello" : op.stage;
      return { ...op, stage, entry: "facade", cancel: false };
    }
    if (op.kind === "transaction")
      return { ...op, entry: "facade", stage: early ? op.stage : "during hello", cancel: true };
    return { ...op, cancel: op.cancel && early };
  });
  return { connection, ops };
}

const caseArb: fc.Arbitrary<Case> = fc
  .record({
    connection: fc.constantFrom<Connection>("first", "reconnect", "replace"),
    ops: fc.array(opArb, { minLength: 2, maxLength: 6 }),
  })
  .map(({ connection, ops }) => shape(connection, ops));

const write = (a: number, b: number, entry: Op["entry"] = "facade"): Op => ({
  stage: "before connect",
  kind: "write",
  entry,
  a,
  b,
  cancel: false,
  stopped: false,
});

/** The reviews' cases. */
const PINNED: Array<[Case]> = [
  // Round 5: a write before connect, then one during hello.
  [{ connection: "first", ops: [write(2, 1), { ...write(3, 0), stage: "during hello" }] }],
  // Round 5: a callback transaction cancelled during hello, with and without a stopping listener.
  ...[false, true].map((stopped): [Case] => [
    {
      connection: "first",
      ops: [
        { ...write(2, 0), stage: "during hello", kind: "transaction", cancel: true, stopped },
        { ...write(3, 1), stage: "during hello" },
      ],
    },
  ]),
  // Round 5: a write between the welcome and the drain.
  [
    {
      connection: "first",
      ops: [
        write(2, 1, "protocol"),
        { ...write(3, 2), stage: "before drain" },
        { ...write(2, 3, "protocol"), stage: "during hello" },
        { ...write(3, 0), stage: "connected" },
      ],
    },
  ],
  // Round 6: a write issued while an earlier one's parameters are copied for the wire.
  [{ connection: "first", ops: [{ ...write(2, 1, "protocol"), kind: "nested" }, write(3, 2)] }],
  // Round 6: a connection replaced at its welcome, before its drain, with writes on both sides.
  [
    {
      connection: "replace",
      ops: [
        write(2, 1),
        { ...write(3, 0), stage: "during hello" },
        { ...write(2, 3), stage: "before drain" },
      ],
    },
  ],
  // Round 6: a transaction issued during a reconnect's hello, and one before its drain.
  ...(["during hello", "before drain"] as const).map((stage): [Case] => [
    {
      connection: "reconnect",
      ops: [
        { ...write(2, 1), stage, kind: "commit" },
        { ...write(3, 0), stage: "connected" },
      ],
    },
  ]),
];

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

/** The request ids a port was given, in order (cancels excluded). */
function seqsOn(calls: ReadonlyArray<readonly unknown[]>): number[] {
  return calls
    .map(([message]) => message as { t?: string; seq?: number })
    .flatMap((message) =>
      typeof message.seq === "number" && message.t !== "cancel" ? [message.seq] : [],
    );
}

interface Issued {
  /** In the write's SQL (`… AND tag = tag`): finds the request id the client gave it. */
  readonly tag: number;
  readonly a: number;
  readonly b: number;
  readonly cancel: boolean;
  readonly op: Op;
  readonly reason: unknown;
  readonly outcome: Promise<{ ok: boolean; error: unknown }>;
}

for (const seed of seedsFor("next-pre-welcome-order", [0x84c1, 0x84c2]))
  it(`requests across a handshake and a reconnect keep issue order (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(caseArb, async ({ connection, ops: generated }) => {
        reach.beginHistory();
        // Stage order, then the order generated within a stage; a nested write is issued when its
        // outer one is copied for the wire (`order` records the actual order).
        const ops = STAGES.flatMap((stage) => generated.filter((op) => op.stage === stage));
        const owner = await publicOwner();
        const client = new ProtocolClient();
        const first = new MessageChannel();
        const second = new MessageChannel();
        const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
        const postedFirst = vi.spyOn(first.port1, "postMessage");
        const postedSecond = vi.spyOn(second.port1, "postMessage");
        /** Row 1's writes in the order they were issued. */
        const order: Issued[] = [];
        const committed: { op: Op | null; outcome: Promise<boolean> | null } = {
          op: null,
          outcome: null,
        };
        const settle = (call: Promise<unknown>) =>
          call.then(
            () => ({ ok: true, error: null }),
            (error: unknown) => ({ ok: false, error }),
          );
        try {
          await owner.client.query("CREATE TABLE t (id int PRIMARY KEY, v int)");
          await owner.client.query("INSERT INTO t VALUES (1, 1), (2, 1)");
          let tags = 0;
          const update = (a: number, b: number, id = 1, tag = ++tags) =>
            `UPDATE t SET v = v * ${String(a)} + ${String(b)} WHERE id = ${String(id)} AND ${String(tag)} = ${String(tag)}`;
          const issue = (op: Op): void => {
            const caller = new AbortController();
            if (op.stopped)
              caller.signal.addEventListener("abort", (event) => event.stopImmediatePropagation(), {
                once: true,
              });
            const reason = new Error(`cancelled ${String(order.length)}`);
            if (op.kind === "commit") {
              committed.op = op;
              committed.outcome = db
                .transaction(async (tx) => {
                  await tx.execute(update(op.a, op.b, 2));
                })
                .then(
                  () => true,
                  () => false,
                );
              return;
            }
            if (op.kind === "nested") {
              // The getter runs as the request's parameters are copied for the wire: the inner
              // write is issued then, behind every request issued before that copy.
              const params: number[] = [op.b];
              const inner = { issued: false };
              Object.defineProperty(params, 0, {
                enumerable: true,
                get: () => {
                  if (!inner.issued) {
                    inner.issued = true;
                    const tag = ++tags;
                    order.push({
                      tag,
                      a: 3,
                      b: 1,
                      cancel: false,
                      op,
                      reason: null,
                      outcome: settle(client.query(update(3, 1, 1, tag), [], { mutation: true })),
                    });
                    reach.reach("issued while an earlier request is copied");
                  }
                  return op.b;
                },
              });
              const tag = ++tags;
              order.push({
                tag,
                a: op.a,
                b: op.b,
                cancel: false,
                op,
                reason: null,
                outcome: settle(
                  client.query(
                    `UPDATE t SET v = v * ${String(op.a)} + $1 WHERE id = 1 AND ${String(tag)} = ${String(tag)}`,
                    params,
                    { mutation: true },
                  ),
                ),
              });
              return;
            }
            const tag = ++tags;
            const sql = update(op.a, op.b, 1, tag);
            const call =
              op.kind === "transaction"
                ? db.transaction(
                    async (tx) => {
                      await tx.execute(sql);
                    },
                    { signal: caller.signal },
                  )
                : op.entry === "facade"
                  ? db.execute(sql, [], { signal: caller.signal })
                  : client.query(sql, [], { signal: caller.signal, mutation: true });
            order.push({
              tag,
              a: op.a,
              b: op.b,
              cancel: op.cancel,
              op,
              reason,
              outcome: settle(call),
            });
            if (op.cancel) caller.abort(reason);
          };
          const at = (stage: Stage) => {
            for (const op of ops) if (op.stage === stage) issue(op);
          };
          // The connection the stages are about: the first one, or a reconnect after it, or a
          // reconnect that replaces the first at its welcome, before its drain.
          const target = connection === "first" ? first : second;
          if (connection === "reconnect") {
            owner.server.accept(first.port2);
            await client.connect(first.port1);
          }
          at("before connect");
          const replace: { started: Promise<unknown> | null } = { started: null };
          let connecting: Promise<unknown>;
          if (connection === "replace") {
            // The first connection's welcome is handled, then a reconnect replaces it at once:
            // the first `connect` continuation runs after that and must not drain the new one.
            const firstConnect = client.connect(first.port1).catch(() => undefined);
            const receiveFirst = first.port1.onmessage;
            const started = new Promise<void>((resolve) => {
              first.port1.onmessage = (event: MessageEvent) => {
                receiveFirst?.call(first.port1, event);
                if ((event.data as { t?: string }).t === "welcome") {
                  replace.started = client.reconnect(second.port1);
                  resolve();
                }
              };
            });
            owner.server.accept(first.port2);
            await started;
            connecting = Promise.all([firstConnect, replace.started]);
            reach.reach("a connection replaced before its drain");
          } else
            connecting =
              connection === "first"
                ? client.connect(target.port1)
                : client.reconnect(target.port1);
          at("during hello");
          // Between the welcome and the drain: the welcome has been handled, the earlier
          // requests not yet sent.
          const receive = target.port1.onmessage;
          target.port1.onmessage = (event: MessageEvent) => {
            receive?.call(target.port1, event);
            if ((event.data as { t?: string }).t === "welcome") {
              expect(client.connected, "welcomed").toBe(true);
              at("before drain");
            }
          };
          owner.server.accept(target.port2);
          await connecting;
          at("connected");
          const settled = await Promise.all(order.map((entry) => entry.outcome));
          const committedOk = await committed.outcome;
          await turn();

          // Issue order on each connection's wire: request ids only grow, each sent once there.
          for (const [name, calls] of [
            ["first", postedFirst.mock.calls],
            ["second", postedSecond.mock.calls],
          ] as const) {
            const seqs = seqsOn(calls);
            expect(seqs, `requests posted in issue order on the ${name} connection`).toEqual(
              [...seqs].sort((x, y) => x - y),
            );
            expect(new Set(seqs).size, `each request posted once on the ${name}`).toBe(seqs.length);
          }

          // Issue order is the order of the request ids the client gave (numbered at issue): each
          // write's id from the first message that carried its SQL.
          const ids = new Map<number, number>();
          for (const [message] of [...postedFirst.mock.calls, ...postedSecond.mock.calls]) {
            const m = message as { seq?: number; text?: string };
            const tag = /AND (\d+) = \1/.exec(m.text ?? "")?.[1];
            if (tag !== undefined && typeof m.seq === "number" && !ids.has(Number(tag)))
              ids.set(Number(tag), m.seq);
          }
          let expected = 1;
          const byId = order
            .map((entry, index) => ({ entry, index }))
            .sort(
              (x, y) =>
                (ids.get(x.entry.tag) ?? Number.MAX_SAFE_INTEGER) -
                (ids.get(y.entry.tag) ?? Number.MAX_SAFE_INTEGER),
            );
          byId.forEach(({ entry, index }) => {
            const outcome = settled[index];
            const { op } = entry;
            if (entry.cancel) {
              expect(outcome?.ok, `${op.stage} cancelled: it failed`).toBe(false);
              if (op.entry === "facade")
                expect(outcome?.error, `${op.stage} cancelled: the caller's reason`).toBe(
                  entry.reason,
                );
              if (op.stage !== "connected") reach.reach(`cancelled ${op.stage}`);
              if (op.kind === "transaction") reach.reach("transaction cancelled before welcome");
              if (op.stopped) reach.reach("stopped propagation");
            } else if (
              connection === "reconnect" &&
              op.stage === "before connect" &&
              outcome?.ok === false &&
              (outcome.error as Error).message.includes("recorded outcome")
            ) {
              // Sent on the first connection, still running when the reconnect ended it: the owner
              // cancelled it there, and its recorded outcome answers the resend. No effect (a
              // timing, not a state every history must reach).
            } else {
              expect(
                outcome,
                `${op.stage} write succeeded: ${String((outcome?.error as Error | null)?.message)}`,
              ).toEqual({ ok: true, error: null });
              expected = expected * entry.a + entry.b;
              reach.reach(`issued ${op.stage}`);
            }
          });
          const sent = ops.filter((op) => !op.cancel);
          if (
            sent.some((op) => op.stage === "before connect") &&
            sent.some((op) => op.stage === "during hello" || op.stage === "before drain")
          )
            reach.reach("writes on either side of hello");
          const value = async (id: number) =>
            Number(
              (await owner.client.query(`SELECT v FROM t WHERE id = ${String(id)}`)).rows()[0]?.[0],
            );
          expect(await value(1), "the value issue order gives").toBe(expected);
          if (committed.op !== null) {
            // A transaction issued where no old connection saw its BEGIN runs, once.
            expect(committedOk, `the ${committed.op.stage} transaction committed`).toBe(true);
            expect(await value(2), "its row").toBe(committed.op.a + committed.op.b);
            reach.reach(
              connection === "reconnect"
                ? "transaction across a reconnect"
                : "transaction committed",
            );
          } else expect(await value(2), "no transaction: its row").toBe(1);
          expect(client.pendingCount, "requests pending").toBe(0);
          expect(client.lostSessions.size, "no session lost").toBe(0);
          reach.reach(connection === "first" ? "on the first connection" : `on a ${connection}`);
        } finally {
          postedFirst.mockRestore();
          postedSecond.mockRestore();
          client.close();
          first.port2.close();
          second.port2.close();
          await owner.close();
        }
      }),
      { seed, numRuns: PINNED.length + 24, endOnFailure: true, examples: PINNED },
    );
  }, 300_000);
