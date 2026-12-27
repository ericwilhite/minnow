/**
 * When a session-0 cursor holds its session (client.ts `#heldBy`), driven by a hand-written owner
 * so the order of replies is chosen, not raced.
 *
 * Law: PostgreSQL. Inside a transaction one statement runs at a time, and a cursor's statement
 * lasts until its caller closes it or reads it to its end; outside a transaction a cursor holds
 * nothing. A transaction's end (COMMIT, ROLLBACK, the idle timeout) closes its cursors: none of
 * them holds the session afterwards. So a cursor holds session 0 exactly while it runs inside a
 * transaction, as the owner's `holdsSession` says, and never after a later reply said the
 * session was idle.
 */
import { afterEach, expect, it } from "vitest";
import { ProtocolClient } from "./client.js";
import { createLocalChannel } from "./local-channel.js";
import { PROTOCOL_VERSION, type StatementSummary } from "./protocol.js";

const clients: ProtocolClient[] = [];
afterEach(() => {
  for (const client of clients.splice(0)) client.close();
});

const settle = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 20));

const summary = (transaction: StatementSummary["transaction"]): StatementSummary => ({
  command: "SELECT",
  rowCount: null,
  counts: null,
  lsn: null,
  replayed: false,
  closedEarly: false,
  transaction,
  catalogVersion: 1,
});

/** A client connected to an owner that answers only `hello`: the test posts every other reply. */
async function handDriven() {
  const { port1, port2 } = createLocalChannel();
  const statements: Array<{ readonly seq: number; readonly text: string | null }> = [];
  port2.onmessage = (event) => {
    const message = event.data as { t?: string; seq?: number; text?: string | null };
    if (message.t === "statement")
      statements.push({ seq: message.seq ?? -1, text: message.text ?? null });
    if (message.t !== "hello") return;
    port2.postMessage({
      t: "welcome",
      databaseId: 1n,
      protocol: PROTOCOL_VERSION,
      build: "x",
      ownerId: "o",
      epoch: 1,
      durability: "strict",
      limits: {
        maxOutstanding: 64,
        retryWindowMs: 60_000,
        frameBytes: 65_536,
        aliveIntervalMs: 1_000,
      },
      lockHolder: null,
    });
  };
  const client = new ProtocolClient();
  clients.push(client);
  await client.connect(port1);
  const seqOf = (text: string): number => {
    const found = statements.find((statement) => statement.text === text);
    if (found === undefined) throw new Error(`${text} was not sent`);
    return found.seq;
  };
  return {
    client,
    /** Whether a statement with `text` reached the owner. */
    sent: (text: string) => statements.some((statement) => statement.text === text),
    seqOf,
    done(text: string, transaction: StatementSummary["transaction"], holdsSession = false) {
      port2.postMessage({
        t: "done",
        seq: seqOf(text),
        columns: [],
        frames: [],
        summary: summary(transaction),
        ...(holdsSession ? { holdsSession: true } : {}),
      });
    },
    /** The idle timeout rolled session 0's transaction back. */
    sessionAborted() {
      port2.postMessage({ t: "sessionAborted", session: 0, reason: "idleTimeout" });
    },
    rows(text: string, holdsSession: boolean) {
      port2.postMessage({
        t: "rows",
        seq: seqOf(text),
        columns: [],
        frames: [],
        ...(holdsSession ? { holdsSession: true } : {}),
      });
    },
  };
}

/** Issues `text` on session 0: "sent", or the refusal's constructor name. */
async function issue(client: ProtocolClient, text: string): Promise<string> {
  const outcome = client.query(text).then(
    () => "answered",
    (error: unknown) => (error instanceof Error ? error.name : "other"),
  );
  const first = await Promise.race([outcome, settle().then(() => "sent")]);
  return first;
}

const CURSOR = "SELECT * FROM cursor_rows";

it("a cursor's late holdsSession, after a later reply said session 0 is idle, holds nothing", async () => {
  const owner = await handDriven();
  // Issued with no transaction open or opening: it holds nothing yet.
  const cursor = owner.client.cursor(CURSOR, [], { queryOnly: true });
  expect(await issue(owner.client, "SELECT 2")).toBe("sent");
  // The owner says the session is idle after SELECT 2, then (late) that the cursor holds it.
  owner.done("SELECT 2", "idle");
  owner.rows(CURSOR, true);
  await settle();
  expect(await issue(owner.client, "SELECT 3")).toBe("sent");
  cursor.close();
});

it("a reply saying session 0 is idle releases the cursors issued before it", async () => {
  const owner = await handDriven();
  const cursor = owner.client.cursor(CURSOR, [], { queryOnly: true });
  expect(await issue(owner.client, "SELECT 2")).toBe("sent");
  // The cursor holds the session (its first reply says so) ...
  owner.rows(CURSOR, true);
  await settle();
  expect(await issue(owner.client, "SELECT 3")).toBe("TypeError");
  // ... until a request issued after it is answered outside a transaction: its transaction ended.
  owner.done("SELECT 2", "idle");
  await settle();
  expect(await issue(owner.client, "SELECT 4")).toBe("sent");
  cursor.close();
});

it("a cursor issued behind a BEGIN in flight holds session 0 at once; a cursor issued idle does not", async () => {
  const owner = await handDriven();
  const autocommit = owner.client.cursor(CURSOR, [], { queryOnly: true });
  expect(await issue(owner.client, "SELECT 2")).toBe("sent");
  owner.done(CURSOR, "idle");
  owner.done("SELECT 2", "idle");
  await settle();
  void autocommit;
  // BEGIN not yet answered: the cursor will run inside its transaction.
  expect(await issue(owner.client, "BEGIN")).toBe("sent");
  const held = owner.client.cursor(`${CURSOR} WHERE true`, [], { queryOnly: true });
  expect(await issue(owner.client, "COMMIT")).toBe("TypeError");
  expect(owner.sent("COMMIT")).toBe(false);
  held.close();
  expect(await issue(owner.client, "UPDATE t SET v = 1")).toBe("sent");
});

it("a cursor held as it was issued is released by a reply that does not say it holds the session", async () => {
  const owner = await handDriven();
  // A BEGIN in flight holds the cursor from issue; if that BEGIN ends idle (e.g. refused), the
  // cursor's reply without holdsSession releases the hold.
  expect(await issue(owner.client, "BEGIN")).toBe("sent");
  const cursor = owner.client.cursor(CURSOR, [], { queryOnly: true });
  expect(await issue(owner.client, "SELECT 3")).toBe("TypeError");
  owner.done("BEGIN", "idle");
  // The cursor ran outside a transaction after all.
  owner.rows(CURSOR, false);
  await settle();
  expect(await issue(owner.client, "SELECT 4")).toBe("sent");
  cursor.close();
});

/** BEGIN answered, then a cursor whose first reply says it holds session 0. */
async function heldInTransaction(owner: Awaited<ReturnType<typeof handDriven>>) {
  expect(await issue(owner.client, "BEGIN")).toBe("sent");
  owner.done("BEGIN", "open");
  await settle();
  const cursor = owner.client.cursor(CURSOR, [], { queryOnly: true });
  await settle();
  owner.rows(CURSOR, true);
  await settle();
  expect(await issue(owner.client, "SELECT 2")).toBe("TypeError");
  return cursor;
}

it("the idle timeout ends the transaction: its cursor no longer holds session 0", async () => {
  const owner = await handDriven();
  const cursor = await heldInTransaction(owner);
  owner.sessionAborted();
  await settle();
  // Sent: the owner answers it (25P03 until ROLLBACK), not a refusal for an open cursor.
  expect(await issue(owner.client, "SELECT 3")).toBe("sent");
  cursor.close();
});

it("ROLLBACK is never refused: it closes session 0's cursor before it is sent", async () => {
  const owner = await handDriven();
  const cursor = await heldInTransaction(owner);
  expect(await issue(owner.client, "ROLLBACK")).toBe("sent");
  expect(await issue(owner.client, "SELECT 3")).toBe("sent");
  // Closed by the client; its `done` comes from the owner, which this one never sends.
  expect(cursor.done).toBeInstanceOf(Promise);
});
