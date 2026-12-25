/**
 * An open transaction beside other requests of the same client, more than the request window holds.
 *
 * Law: docs, SQL, "Transactions": one write transaction runs at a time and the others wait for it.
 * They wait; they never stop the one that runs. So a transaction's next request reaches the owner
 * however many requests of its client wait for that transaction, and `close()` ends: it rolls open
 * transactions back and lets the independent writes finish. format/ledger.ts "Exactly-once" holds
 * as before, across a reconnect too: a write takes effect once, or is reported as not applied.
 *
 * Before, one autocommit UPDATE that waited for a transaction held its place in the window, and the
 * transaction stopped at its 256th statement after it until the idle timeout rolled it back; a
 * `close()` among such transactions never came back.
 *
 * Generated: a transaction of up to 700 statements, awaited one by one or sent in groups, on the
 * default session or in a callback, among up to 900 other requests of its client: writes, whole
 * transactions, reads, live queries and an open cursor; then COMMIT, ROLLBACK, a lost connection,
 * or `close()` in the middle. A second tab writes too.
 *
 * Limits: one owner that lives on. A transaction that itself waits for a read outside it, behind
 * 192 waiting writes of its client, still waits for them: that read is not the transaction's.
 */
import { afterAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, TRANSACTION_WINDOW_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MAX_OUTSTANDING_REQUESTS } from "../format/ledger.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("next-transaction-window", TRANSACTION_WINDOW_REACH);
/** Long enough for any statement here, and short enough to see a transaction left alone. */
const IDLE_MS = 5_000;
/** A cursor's query whose rows are too many to be read ahead. */
const LONG = "SELECT g, repeat('x', 1000) FROM generate_series(1, 20000) g";
/** Nothing here takes this long unless it waits for something that never comes. */
const STUCK_MS = 25_000;

const within = async <T>(work: Promise<T>, what: string): Promise<T> => {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      reject(new Error(`${what} never came back`));
    }, STUCK_MS);
  });
  try {
    return await Promise.race([work, late]);
  } finally {
    clearTimeout(timer);
  }
};

interface Outcome {
  readonly error?: Error;
}
const outcomeOf = (work: Promise<unknown>): Promise<Outcome> =>
  work.then(
    () => ({}),
    (error: unknown) => ({ error: error as Error }),
  );

async function open() {
  const owner = await publicOwner({ transactionIdleTimeoutMs: IDLE_MS });
  const connect = async (client: ProtocolClient) => {
    const channel = new MessageChannel();
    owner.server.accept(channel.port2);
    await client.connect(channel.port1);
  };
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const second = new ProtocolClient();
  await connect(second);
  const tab = new MinnowDatabaseClient(second, { ready: Promise.resolve() });
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await db.execute("CREATE TABLE log (id INTEGER PRIMARY KEY)");
  await db.execute("INSERT INTO t SELECT g, 0 FROM generate_series(0, 63) g");
  return { owner, db, tab, reconnect: () => connect(owner.client) };
}

/** The kinds that wait for the transaction, and so stay in the window. */
const WAITING = ["write", "transaction"] as const;
type Kind = "write" | "transaction" | "read" | "tab" | "live";

for (const seed of seedsFor(
  "next-transaction-window",
  Array.from({ length: 40 }, (_, i) => i + 1),
))
  it(`seed ${String(seed)}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n),
      chance = (p: number) => random() < p,
      pick = <T>(of: readonly T[]) => of[int(of.length)] as T;
    const { owner, db, tab, reconnect } = await open();
    const callback = chance(0.5);
    const cursors = callback && chance(0.6);
    const grouped = chance(cursors ? 0.8 : 0.5);
    const end = pick(["commit", "rollback", "reconnect", "close", "close"] as const);
    const planned = (cursors ? 257 : 1) + int(cursors || chance(0.7) ? 700 : 60);
    const statements = end === "reconnect" || end === "close" ? int(planned) : planned;
    // While a cursor is open a client has at most 256 unfinished requests (the changelog,
    // "Request bursts"): a request past that is refused, except the open transaction's.
    const others = cursors ? 236 + int(16) : chance(0.7) ? 100 + int(800) : int(12);
    const startAt = int(Math.min(statements, 80));
    // Too long to be read ahead: it stays open, the oldest unfinished request of its client. One
    // that may write also holds the window's head; the client refuses requests it would otherwise
    // queue behind it (client.ts #rejectWindowWaiters), but never the transaction's.
    const holdsWindow = cursors && chance(0.5);
    const cursor = cursors ? owner.client.cursor(LONG, [], { queryOnly: !holdsWindow }) : null;
    void cursor?.done.catch(() => undefined);

    /** Ids of `log` whose write was acknowledged, and those whose write was refused. */
    const written = new Set<number>();
    const refused = new Map<number, Error & { effect?: string }>();
    const beside: Array<Promise<unknown>> = [];
    // A write of the default session would join the transaction there, and is refused beside a
    // cursor of that session that may write.
    const writes = callback && !holdsWindow;
    const only = chance(0.3) ? pick(writes ? WAITING : (["transaction"] as const)) : null;
    const kinds: readonly Kind[] =
      only !== null
        ? [only]
        : writes
          ? ["write", "write", "transaction", "read", "tab", "live"]
          : ["transaction", "transaction", "read", "tab", "live"];
    const other = (id: number): void => {
      const INSERT = "INSERT INTO log VALUES ($1)";
      const kind = pick(kinds);
      if (kind === "read") beside.push(outcomeOf(db.query("SELECT count(*) FROM t")));
      else if (kind === "live")
        beside.push(
          Promise.resolve(
            db.liveQuery("SELECT v FROM t WHERE id = $1", [id % 64]).subscribe(() => undefined),
          ),
        );
      else {
        const made =
          kind === "write"
            ? db.execute(INSERT, [id])
            : kind === "tab"
              ? tab.execute(INSERT, [id])
              : db.transaction((tx) => tx.execute(INSERT, [id]));
        if (kind === "transaction") reach.reach("other transactions wait");
        beside.push(
          outcomeOf(made).then(({ error }) => {
            if (error === undefined) written.add(id);
            else refused.set(id, error);
          }),
        );
      }
    };
    const run = async (execute: (sql: string, parameters: number[]) => Promise<unknown>) => {
      let at = 0;
      const start = () => {
        for (let id = 1; id <= others; id++) other(id);
      };
      // The other requests come after the first `startAt` statements.
      while (at < statements) {
        if (at === startAt) start();
        const upTo = at < startAt ? startAt : statements;
        const size = Math.min(grouped ? 1 + int(400) : 1, upTo - at);
        await Promise.all(
          Array.from({ length: size }, () =>
            execute("UPDATE t SET v = v + 1 WHERE id = $1", [at++ % 64]),
          ),
        );
      }
      if (startAt === statements) start();
    };

    const STOP = new Error("stop here");
    const closing: Array<Promise<void>> = [];
    const interrupt = async (): Promise<void> => {
      if (end === "reconnect") await reconnect();
      if (end === "close") closing.push(db.close());
    };
    const work = callback
      ? db.transaction(async (tx) => {
          await run((sql, parameters) => tx.execute(sql, parameters));
          await interrupt();
          if (end === "rollback") throw STOP;
        })
      : (async () => {
          await db.execute("BEGIN");
          await run((sql, parameters) => db.execute(sql, parameters));
          await interrupt();
          if (end === "commit" || end === "rollback") await db.execute(end);
        })();
    const { error } = await within(outcomeOf(work), "the transaction");
    if (end === "commit") expect(error).toBeUndefined();
    if (end === "rollback") expect(error).toBe(callback ? STOP : undefined);
    cursor?.close();
    if (closing.length > 0) await within(Promise.all(closing), "close()");
    // A lost connection ends the default session's transaction; its caller ends the block.
    else if (end === "reconnect" && !callback) await outcomeOf(db.execute("ROLLBACK"));
    await within(Promise.all(beside), "the other requests");

    // A write that was acknowledged is there, and one that was refused as not applied is not.
    const stored = new Set(
      (await tab.query<{ id: number }>("SELECT id FROM log")).rows().map((row) => row.id),
    );
    for (const id of written) expect(stored, `write ${String(id)}`).toContain(id);
    for (const [id, { name, message, effect }] of refused) {
      expect(["reconnect", "close"], `${name}: ${message}`).toContain(end);
      if (effect !== "unknown") expect(stored, `${name}: ${message}`).not.toContain(id);
    }
    for (const id of stored) expect(written.has(id) || refused.has(id)).toBe(true);
    const total = await tab.query<{ v: number }>("SELECT sum(v)::int AS v FROM t");
    expect(total.rows()[0]?.v).toBe(end === "commit" ? statements : 0);
    expect(owner.client.pendingCount).toBe(0);

    const more = others > MAX_OUTSTANDING_REQUESTS;
    if (callback) reach.reach("a callback transaction");
    else reach.reach("a transaction on the default session");
    if (others > 0 && statements - startAt > MAX_OUTSTANDING_REQUESTS) {
      reach.reach("more statements than the window");
      if (grouped) reach.reach("statements sent in groups");
      else reach.reach("statements awaited one by one");
    }
    if (more) reach.reach("more waiting requests than the window");
    if (cursor !== null) {
      reach.reach("beside an open cursor");
      if (grouped && statements > MAX_OUTSTANDING_REQUESTS)
        reach.reach(
          `groups of statements beside a cursor ${holdsWindow ? "that holds the window" : "that only reads"}`,
        );
    }
    if (only !== null && more) reach.reach("nothing but waiting requests");
    if (end === "reconnect" && more) reach.reach("a lost connection among more than a window");
    if (end === "close") {
      if (more) reach.reach("closed among more than a window");
      if (more && !callback) reach.reach("closed while the default session holds the turn");
      else reach.reach("closed among a few");
    }
    if (closing.length === 0) await db.close();
    await tab.close();
    await owner.close();
  });

// The ROLLBACKs that close() sends are requests past the limit too: 4,096 in all, or 256 behind a
// cursor that holds the window. Refused, they left their transactions open, one after another,
// until the idle timeout.
it.each([
  { others: 4_096, holdsWindow: false },
  { others: MAX_OUTSTANDING_REQUESTS - 1, holdsWindow: true },
])(
  "closes among $others waiting transactions (behind a cursor: $holdsWindow)",
  async ({ others, holdsWindow }) => {
    const { owner, db, tab } = await open();
    const cursor = holdsWindow ? owner.client.cursor(LONG, [], { queryOnly: false }) : null;
    void cursor?.done.catch(() => undefined);
    const outcomes = Array.from({ length: others }, (_, id) =>
      outcomeOf(db.transaction((tx) => tx.execute("INSERT INTO log VALUES ($1)", [id]))),
    );
    expect(owner.client.pendingCount).toBe(others + (holdsWindow ? 1 : 0));
    const closing = db.close();
    await new Promise((resolve) => setTimeout(resolve, 50));
    cursor?.close();
    await within(closing, "close()");
    const done = (await Promise.all(outcomes)).filter(({ error }) => error === undefined).length;
    const stored = await tab.query("SELECT count(*)::int AS n FROM log");
    expect(stored.rows()).toEqual([{ n: done }]);
    await tab.close();
    await owner.close();
  },
);

afterAll(() => reach.assertReached());
