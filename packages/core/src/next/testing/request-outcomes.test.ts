/**
 * Every served standalone request is answered once (format/ledger.ts "Outcomes by kind"): a resend
 * gets the original answer and changes nothing, whatever changed in between, also after an owner
 * change. The lead's ruling (2026-12-02): an outcome that recorded nothing let a resent `DROP ...
 * IF EXISTS` drop a table created since, and a resent write that changed no row change rows.
 *
 * Law: owner/protocol.ts (the owner answers a recorded duplicate from the ledger: a committed
 * write gets `done` with `summary.replayed: true` and the original counts; a failure, the same
 * error code) and format/ledger.ts (a commit, and a standalone request's refusal, are recorded
 * durably by the frame that carries the request; the root's ledger checkpoints them).
 *
 * Generated: the request (an IF [NOT] EXISTS that skips, a write that matches no row, a conflict
 * that inserts nothing, a refusal while planned, a refusal while running, a write with an
 * effect) × whether a change that would alter a rerun comes between (the skipped table dropped,
 * the missing one created, the missing row inserted, the missing column added, ...) × the resend
 * on the same owner, after an owner change (the frame replays), or after a log recycle and an owner
 * change (the root's ledger checkpoint holds it) × strict or relaxed durability (#91 cost ruling:
 * a relaxed record with no effect is appended without starting a flush; a clean close or a
 * recycle still makes it durable) × sent as text or by a prepared handle.
 * Oracle: the first answer (command, rows, LSN; or the SQLSTATE) and the database as it stood
 * before the resend.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import {
  createReach,
  REQUEST_OUTCOME_REACH,
  TRANSACTION_END_IDENTITY_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { setup, until } from "./live-runtime.test-support.js";
import { raw } from "./owner-harness.js";
import { ProtocolClient } from "../owner/client.js";
import { TransactionEndedError } from "../owner/errors.js";

vi.setConfig({ testTimeout: 600_000 });

/** One request, and the change that would make running it again do something else. */
const KINDS = {
  "create if not exists skip": {
    sql: "CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY, v INT)",
    change: "DROP TABLE t",
  },
  "drop if exists skip": { sql: "DROP TABLE IF EXISTS u", change: "CREATE TABLE u (id INT)" },
  "create index if not exists skip": {
    sql: "CREATE INDEX IF NOT EXISTS tv ON t (v)",
    change: "DROP INDEX tv",
  },
  "create table as skip": {
    sql: "CREATE TABLE IF NOT EXISTS t AS SELECT 1 AS id",
    change: "DROP TABLE t",
  },
  "update matching no row": {
    sql: "UPDATE t SET v = v + 1 WHERE id = 9",
    change: "INSERT INTO t VALUES (9, 0)",
  },
  "delete matching no row": {
    sql: "DELETE FROM t WHERE id = 9",
    change: "INSERT INTO t VALUES (9, 0)",
  },
  "insert that conflicts": {
    sql: "INSERT INTO t VALUES (1, 5) ON CONFLICT (id) DO NOTHING",
    change: "DELETE FROM t WHERE id = 1",
  },
  "refused while planned": {
    sql: "INSERT INTO t (id, w) VALUES (5, 1)",
    change: "ALTER TABLE t ADD COLUMN w INT",
  },
  "refused while running": {
    sql: "INSERT INTO t VALUES (1, 5)",
    change: "DELETE FROM t WHERE id = 1",
  },
  "write with an effect": {
    sql: "INSERT INTO t VALUES (7, 7)",
    change: "DELETE FROM t WHERE id = 7",
  },
} as const;
type Kind = keyof typeof KINDS;

const caseArb = fc.record({
  kind: fc.constantFrom(...(Object.keys(KINDS) as Kind[])),
  change: fc.boolean(),
  resend: fc.constantFrom(
    "same owner" as const,
    "after an owner change" as const,
    "after a log recycle and an owner change" as const,
  ),
  durability: fc.constantFrom("strict" as const, "relaxed" as const),
  /**
   * Sent as text, or by a prepared handle (#87 r5 review, owed to #91: a handle's refusal was kept
   * in memory only and replayed without its SQLSTATE). After an owner change the new connection
   * has no handle: the resend carries its SQL and prepared types, as ProtocolClient's does. A
   * statement refused while planned has no handle (its Prepare fails), so it is sent as text.
   */
  via: fc.constantFrom("text" as const, "prepared" as const),
});
type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;

type Db = Awaited<ReturnType<typeof setup>>;

/** What the database holds: its tables, its indexes, and every row of t and u. */
async function dump(db: Db): Promise<string> {
  const rows = async (table: string) => {
    try {
      const r = await db.client.query(`SELECT * FROM ${table}`);
      return JSON.stringify(
        r
          .rows()
          .map((row) => row.map(String))
          .sort(),
      );
    } catch {
      return "absent";
    }
  };
  const catalog = db.h.path.catalog;
  return JSON.stringify({
    tables: catalog.tables.map((table) => table.name).sort(),
    indexes: catalog.tables.flatMap((table) => table.indexes.map((index) => index.name)).sort(),
    t: await rows("t"),
    u: await rows("u"),
  });
}

/** The answer a client sees: the command, rows and LSN of a `done`, or an error's SQLSTATE. */
function answer(message: unknown): string {
  const m = message as {
    t: string;
    summary?: { command: string; rowCount: number | null; lsn: number | null };
    error?: { props?: { sqlState?: string } };
  };
  return m.t === "done"
    ? `done ${String(m.summary?.command)} ${String(m.summary?.rowCount)} @${String(m.summary?.lsn)}`
    : `error ${String(m.error?.props?.sqlState)}`;
}

for (const seed of seedsFor("next-request-outcomes", [0xd1a1, 0xd1a2]))
  it(`a resend gets the first answer and changes nothing (seed ${String(seed)})`, async () => {
    const reach = createReach("request outcomes", REQUEST_OUTCOME_REACH);
    await fc.assert(
      fc.asyncProperty(caseArb, async (c: Case) => {
        reach.beginHistory();
        const db = await setup(undefined, undefined, c.durability);
        try {
          await db.client.query("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
          await db.client.query("INSERT INTO t VALUES (1, 0)");
          await db.client.query("CREATE INDEX tv ON t (v)");
          const { sql, change } = KINDS[c.kind];
          let client = raw(db.server);
          const prepared = c.via === "prepared" && c.kind !== "refused while planned";
          const seq = prepared ? 2 : 1;
          if (prepared) {
            client.deliver({ ...client.statement(1, ""), t: "prepare", id: 1, text: sql });
            expect((await client.reply(1)).t, `${sql}: prepared`).toBe("prepared");
          }
          const request = prepared
            ? client.statement(seq, null as unknown as string, [], { prepared: 1, text: null })
            : client.statement(seq, sql);
          client.deliver(request);
          const first = await client.reply(seq);
          expect(first.t, `${sql}: answered`).toMatch(/^(done|error)$/);
          if (first.t === "error")
            expect(
              (first as { error: { props?: { sqlState?: string } } }).error.props?.sqlState,
              `${sql}: refused with a SQLSTATE`,
            ).toBeDefined();
          if (first.t === "done")
            expect(
              (first as { summary: { lsn: number | null } }).summary.lsn,
              `${sql}: recorded`,
            ).not.toBeNull();
          if (c.change) {
            await db.client.query(change);
            reach.reach("changed in between");
          } else reach.reach("unchanged in between");
          if (c.resend !== "same owner") {
            // A recycle checkpoints the ledger into the root: the outcome then comes from the
            // root, not from replaying the frame that recorded it.
            if (c.resend === "after a log recycle and an owner change")
              await (db.h.path as unknown as { recycleLog(): Promise<void> }).recycleLog();
            await db.changeOwner();
            client = raw(db.server);
          }
          const before = await dump(db);
          client.deliver(
            prepared && c.resend !== "same owner"
              ? { ...request, retry: true, text: sql, parameterTypes: [] }
              : { ...request, retry: true },
          );
          const replies = () =>
            client.replies.filter(
              (message) =>
                (message.t === "done" || message.t === "error") &&
                "seq" in message &&
                message.seq === seq,
            );
          const expected = c.resend === "same owner" ? 2 : 1;
          await until(() => replies().length === expected);
          const resent = replies()[expected - 1];
          expect(answer(resent), `${sql}: the resend's answer`).toBe(answer(first));
          if (resent?.t === "done")
            expect(
              (resent as { summary: { replayed: boolean } }).summary.replayed,
              `${sql}: replayed`,
            ).toBe(true);
          expect(await dump(db), `${sql}: the resend changed nothing`).toBe(before);
          reach.reach(c.kind);
          reach.reach(`resent ${c.resend}`);
          reach.reach(c.durability);
          reach.reach(first.t === "done" ? "first answer done" : "first answer refused");
          if (prepared)
            reach.reach(first.t === "done" ? "by prepared handle" : "by prepared handle, refused");
        } finally {
          await db.close();
        }
      }),
      {
        seed,
        numRuns: 80,
        // Every kind with its change, each resend mode in turn.
        examples: (Object.keys(KINDS) as Kind[]).map((kind, k) => [
          {
            kind,
            change: true,
            resend: (
              [
                "same owner",
                "after an owner change",
                "after a log recycle and an owner change",
              ] as const
            )[k % 3],
            durability: k % 2 === 0 ? ("strict" as const) : ("relaxed" as const),
            via: k % 2 === 0 ? ("text" as const) : ("prepared" as const),
          },
        ]),
      },
    );
    reach.assertReached();
  });

it("a refusal inside a transaction replays its SQLSTATE", async () => {
  // #87 r4 review (P3, owed to #91): a resent statement refused inside a transaction answered
  // RecordedFailureError without its SQLSTATE, so the caller could not tell 42703 from 42P07.
  // Law: owner/protocol.ts "Exactly-once": a duplicate gets the original answer (the same error).
  const db = await setup();
  try {
    await db.client.query("CREATE TABLE src (v INT)");
    const client = raw(db.server);
    client.deliver(client.statement(1, "BEGIN"));
    expect((await client.reply(1)).t).toBe("done");
    const request = client.statement(2, "CREATE TABLE x AS SELECT i FROM src");
    client.deliver(request);
    const first = (await client.reply(2)) as {
      t: string;
      error?: { props?: { sqlState?: string } };
    };
    expect(first.error?.props?.sqlState, "the first refusal").toBe("42703");
    client.deliver({ ...request, retry: true });
    await until(
      () => client.replies.filter((message) => "seq" in message && message.seq === 2).length === 2,
    );
    const resent = client.replies.filter((message) => "seq" in message && message.seq === 2)[1] as {
      t: string;
      error?: { props?: { sqlState?: string } };
    };
    expect(resent.t).toBe("error");
    expect(resent.error?.props?.sqlState, "the resend's refusal").toBe("42703");
  } finally {
    await db.close();
  }
});

it("a relaxed request that changed nothing arms no timer", async () => {
  // Law: the lead's #91 cost ruling (2026-12-02), Gate D (zero idle wakeups): in relaxed
  // durability a request with no effect, or a refused one, is recorded without arming a flush or
  // idle timer. #91 r3 committed a request-only frame through the log's group commit, which armed
  // its 5 ms flush timer for each group. A zero-delay yield inside the statement is no wakeup.
  const db = await setup(undefined, undefined, "relaxed");
  try {
    await db.client.query("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    await db.client.query("INSERT INTO t VALUES (1, 0)");
    // The setup's own flush and idle header run first.
    await new Promise((resolve) => setTimeout(resolve, 200));
    const statements: Array<[string, string]> = [
      ["no row updated", "UPDATE t SET v = v + 1 WHERE id = 9"],
      ["no row deleted", "DELETE FROM t WHERE id = 9"],
      ["conflict inserts nothing", "INSERT INTO t VALUES (1, 5) ON CONFLICT (id) DO NOTHING"],
      ["skip", "CREATE TABLE IF NOT EXISTS t (id INT)"],
      ["refused while running", "INSERT INTO t VALUES (1, 5)"],
      ["refused while planned", "INSERT INTO t (id, w) VALUES (5, 1)"],
    ];
    for (const [label, sql] of statements) {
      const timers = vi.spyOn(globalThis, "setTimeout");
      try {
        for (let k = 0; k < 20; k++)
          await db.client.query(sql).then(
            () => undefined,
            () => undefined,
          );
        const deferred = timers.mock.calls.filter(([, delay]) => (delay ?? 0) > 0);
        expect(deferred.length, `${label}: deferred timers armed`).toBe(0);
      } finally {
        timers.mockRestore();
      }
    }
  } finally {
    await db.close();
  }
});

/**
 * A client port to `server` that records what the client posts and what it receives, and can
 * deliver a message again on the same connection.
 */
function tappedLink(server: Db["server"]) {
  const channel = new MessageChannel();
  server.accept(channel.port1);
  const inner = channel.port2;
  const sent: Array<Record<string, unknown>> = [];
  const received: Array<Record<string, unknown>> = [];
  let handler: ((event: MessageEvent) => void) | null = null;
  inner.onmessage = (event: MessageEvent) => {
    received.push(event.data as Record<string, unknown>);
    handler?.(event);
  };
  const port = {
    postMessage(message: Record<string, unknown>, transfer: Transferable[] = []) {
      sent.push(structuredClone(message));
      inner.postMessage(message, transfer);
    },
    get onmessage() {
      return handler;
    },
    set onmessage(value) {
      handler = value;
    },
    close() {
      inner.close();
    },
  } as unknown as MessagePort;
  return {
    port,
    sent,
    received,
    again: (message: Record<string, unknown>) => {
      inner.postMessage(message);
    },
    close: () => {
      channel.port1.close();
      inner.close();
    },
  };
}

const endArb = fc.record({
  end: fc.constantFrom("COMMIT" as const, "ROLLBACK" as const, "END" as const, "ABORT" as const),
  /** SQL on session 0, or `begin`/`commit`/`rollback` requests on session 1. */
  via: fc.constantFrom("SQL" as const, "session requests" as const),
  wrote: fc.boolean(),
  /** A statement fails in the ended transaction first: its COMMIT then rolls back. */
  failed: fc.boolean(),
  next: fc.constantFrom(
    "next BEGIN pipelined" as const,
    "next BEGIN after the answer" as const,
    "no next transaction" as const,
  ),
  duplicate: fc.constantFrom("plain" as const, "retry" as const),
});

const answered = (message: Record<string, unknown> | undefined): string => {
  const m = message as
    | {
        t: string;
        summary?: { command: string; lsn: number | null };
        error?: { name?: string };
      }
    | undefined;
  return m?.t === "done"
    ? `done ${String(m.summary?.command)} @${String(m.summary?.lsn)}`
    : `error ${String(m?.error?.name)}`;
};

/**
 * Law: the lead's #91 ruling (2026-12-02): COMMIT and ROLLBACK carry the identity of the
 * transaction they end, so one delivered again never ends a different transaction; the owner
 * answers it as it first answered (protocol.ts "Exactly-once": a duplicate gets the original
 * answer and changes nothing). PostgreSQL ends only the transaction a COMMIT is sent in: a later
 * transaction stays open until its own end.
 * Oracle: the duplicate's answer is the first one; the later transaction is still open (its own
 * COMMIT commits its row); the table holds the rows the two transactions committed, serially.
 */
for (const seed of seedsFor("next-transaction-end-identity", [0xd1b1, 0xd1b2]))
  it(`a COMMIT or ROLLBACK delivered again never ends a later transaction (seed ${String(seed)})`, async () => {
    const reach = createReach("transaction end identity", TRANSACTION_END_IDENTITY_REACH);
    await fc.assert(
      fc.asyncProperty(endArb, async (c) => {
        reach.beginHistory();
        const db = await setup();
        const link = tappedLink(db.server);
        const other = new ProtocolClient();
        try {
          await db.client.query("CREATE TABLE t (id INT PRIMARY KEY)");
          await other.connect(link.port);
          const sql = c.via === "SQL";
          const session = sql ? 0 : 1;
          const run = (text: string) =>
            other.query(text, [], { session }).then(
              () => true,
              () => false,
            );
          const begin = () =>
            (sql ? other.query("BEGIN") : other.begin(session)).then(
              () => true,
              () => false,
            );
          const commits = c.end === "COMMIT" || c.end === "END";
          const end = () =>
            (sql
              ? other.query(c.end)
              : commits
                ? other.commit(session)
                : other.rollback(session)
            ).then(
              () => true,
              () => false,
            );
          await begin();
          if (c.wrote) await run("INSERT INTO t VALUES (1)");
          if (c.failed) await run("INSERT INTO missing VALUES (1)");
          const ended = end();
          let later: Array<Promise<boolean>> = [];
          if (c.next === "next BEGIN pipelined") later = [begin(), run("INSERT INTO t VALUES (2)")];
          await ended;
          if (c.next === "next BEGIN after the answer")
            later = [begin(), run("INSERT INTO t VALUES (2)")];
          expect(await Promise.all(later), "the later transaction began and wrote").not.toContain(
            false,
          );
          const ending = link.sent.find((m) =>
            sql
              ? m.t === "statement" && m.text === c.end
              : m.t === (commits ? "commit" : "rollback"),
          );
          const opening = link.sent.find((m) =>
            sql ? m.t === "statement" && m.text === "BEGIN" : m.t === "begin",
          );
          if (ending === undefined || opening === undefined) throw new Error("no end was sent");
          expect(ending.transaction, "the end names its BEGIN").toBe(opening.seq);
          const replies = () =>
            link.received.filter(
              (m) => (m.t === "done" || m.t === "error") && m.seq === ending.seq,
            );
          const first = replies()[0];
          link.again({ ...ending, retry: c.duplicate === "retry" });
          // Requests on a session are served in order: once a later one is answered, the
          // duplicate was. One the client already acknowledged (`resolvedThrough`) is stale and
          // gets no answer (protocol.ts "Exactly-once"); any other gets the first answer.
          await other.query("SELECT 1", [], { session });
          expect(replies().length, "answered at most once more").toBeLessThanOrEqual(2);
          const again = replies()[1];
          if (again !== undefined) {
            expect(answered(again), "the duplicate's answer").toBe(answered(first));
            if (again.t === "done")
              expect((again as { summary: { replayed: boolean } }).summary.replayed).toBe(true);
            const durable =
              first?.t === "done" &&
              (first as { summary: { lsn: number | null } }).summary.lsn !== null;
            reach.reach(durable ? "answered from the ledger" : "answered from the remembered end");
          } else reach.reach("stale duplicate not answered");
          if (c.next !== "no next transaction") {
            // Still open: its own end commits its row.
            const own = await (sql ? other.query("COMMIT") : other.commit(session));
            expect(own.summary.command, "the later transaction's own COMMIT").toBe("COMMIT");
            expect(own.summary.lsn, "it committed its row").not.toBeNull();
            reach.reach("later transaction kept open");
          }
          const rows = (await db.client.query("SELECT id FROM t ORDER BY id")).rows();
          const expected = [
            ...(c.wrote && !c.failed && commits ? [[1]] : []),
            ...(c.next === "no next transaction" ? [] : [[2]]),
          ];
          expect(rows, "the rows the two transactions committed").toEqual(expected);
          reach.reach(c.end);
          reach.reach(`via ${c.via}`);
          reach.reach(c.wrote ? "ended transaction wrote" : "ended transaction wrote nothing");
          if (c.failed) reach.reach("ended transaction failed");
          reach.reach(c.next);
          reach.reach(`duplicate ${c.duplicate}`);
        } finally {
          other.close();
          link.close();
          await db.close();
        }
      }),
      {
        seed,
        numRuns: 48,
        examples: [
          // The ruling's case: a pipelined BEGIN after COMMIT, then the COMMIT again.
          [
            {
              end: "COMMIT",
              via: "SQL",
              wrote: false,
              failed: false,
              next: "next BEGIN pipelined",
              duplicate: "retry",
            },
          ],
          [
            {
              end: "ROLLBACK",
              via: "SQL",
              wrote: true,
              failed: false,
              next: "next BEGIN pipelined",
              duplicate: "plain",
            },
          ],
          [
            {
              end: "COMMIT",
              via: "session requests",
              wrote: true,
              failed: true,
              next: "next BEGIN after the answer",
              duplicate: "plain",
            },
          ],
        ],
      },
    );
    reach.assertReached();
  });

it("an end naming a transaction the owner does not know leaves the open one alone", async () => {
  // The owner keeps a bounded memory of ended transactions' answers: past it (here, a name it
  // never saw), an end with another transaction open is refused, never applied to that one.
  const db = await setup();
  try {
    await db.client.query("CREATE TABLE t (id INT PRIMARY KEY)");
    const c = raw(db.server);
    c.deliver(c.statement(1, "BEGIN", [], { resendable: false }));
    c.deliver(c.statement(2, "INSERT INTO t VALUES (2)"));
    c.deliver(c.statement(3, "COMMIT", [], { resendable: false, transaction: 2 }));
    expect(await c.reply(3)).toMatchObject({
      t: "error",
      error: { name: TransactionEndedError.name },
    });
    c.deliver(c.statement(4, "COMMIT", [], { resendable: false, transaction: 1 }));
    expect(await c.reply(4)).toMatchObject({ t: "done", summary: { command: "COMMIT" } });
    expect((await db.client.query("SELECT id FROM t")).rows()).toEqual([[2]]);
  } finally {
    await db.close();
  }
});
