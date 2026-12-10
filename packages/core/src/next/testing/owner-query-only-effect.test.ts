/**
 * Law: a `queryOnly` statement (the client's `query()` and `cursor()`) never writes the
 * database. The owner enforces it, so a client that loses the reply to one issued outside any
 * transaction (session 0 known idle) reports its effect as `none`, never "may have taken effect".
 * Inside a transaction it stays `unknown`: its error fails the transaction and its first success
 * fixes the snapshot. Authority for the enforcement: PostgreSQL refuses
 * `nextval()` (and `setval()`) in a read-only transaction with 25006 (sequence.c,
 * `PreventCommandIfReadOnly`) and still allows `currval()`; `query()`'s contract is
 * "accept SELECT statements; use execute() for other statements" (server.ts).
 */
import { afterEach, expect, it } from "vitest";
import { OwnerUnreachableError } from "../owner/errors.js";
import { ProtocolClient } from "../owner/client.js";
import { DEFAULT_RESULT_WINDOW_BYTES } from "../owner/protocol.js";
import { cleanups, harness } from "./owner-harness.js";
import { publicOwner } from "./public-owner.test.fixture.js";

afterEach(() => {
  for (const cleanup of cleanups.splice(0).reverse()) cleanup();
});

const statement = (text: string, queryOnly: boolean, session = 0) =>
  ({
    t: "statement",
    session,
    text,
    prepared: null,
    knownColumnsVersion: -1,
    params: [],
    queryOnly,
    result: { windowBytes: DEFAULT_RESULT_WINDOW_BYTES, frameRows: null, wantRows: true },
  }) as const;

const outcome = (promise: Promise<{ rows(): unknown[][] }>) =>
  promise.then(
    (result) => ({ rows: result.rows().map((row) => row.map(String)) }),
    (error: unknown) => ({ sqlState: (error as { sqlState?: string }).sqlState }),
  );

for (const session of [0, 1])
  it(`a queryOnly statement cannot advance a sequence (session ${String(session)})`, async () => {
    const h = harness();
    const c = await h.connect();
    await c.query("CREATE SEQUENCE s");
    await c.query("SELECT nextval('s')");
    // A refusal fails an open transaction (25P02 after it), so each probe gets its own.
    const probe = async (text: string, queryOnly: boolean) => {
      if (session !== 0) await c.begin(session);
      const result = await outcome(c.send(statement(text, queryOnly, session)).promise);
      if (session !== 0) await c.query("ROLLBACK", [], { session });
      return result;
    };
    for (const text of [
      "SELECT nextval('s')",
      "SELECT nextval('s') FROM (VALUES (1), (2)) AS v(x)",
      "SELECT CASE WHEN true THEN nextval('s') END",
    ])
      expect(await probe(text, true), text).toEqual({ sqlState: "25006" });
    // A read that cannot change anything still runs, and execute() still may change it.
    expect(await probe("SELECT CASE WHEN false THEN nextval('s') END", true)).toEqual({
      rows: [["null"]],
    });
    expect(await probe("SELECT nextval('s')", false)).toEqual({ rows: [["2"]] });
  });

/** A client behind a relay that swallows the owner's replies once `mute()` is called. */
async function muted(h: ReturnType<typeof harness>) {
  const a = new MessageChannel(),
    b = new MessageChannel();
  let mute = false;
  a.port2.onmessage = (event: MessageEvent) => {
    b.port1.postMessage(event.data);
  };
  b.port1.onmessage = (event: MessageEvent<{ t: string }>) => {
    if (!mute || event.data.t === "welcome") a.port2.postMessage(event.data);
  };
  cleanups.push(() => {
    for (const port of [a.port1, a.port2, b.port1, b.port2]) port.close();
  });
  h.server.accept(b.port2);
  const client = new ProtocolClient();
  cleanups.push(() => {
    client.close();
  });
  await client.connect(a.port1);
  return {
    client,
    mute: () => {
      mute = true;
    },
    /** Lets the muted requests reach the owner, then gives up on them. */
    giveUp: async () => {
      await new Promise((resolve) => setTimeout(resolve, 20));
      client.giveUp("owner stopped answering");
    },
  };
}

it("a read outside any transaction whose reply is lost has effect none; execute() stays unknown", async () => {
  const h = harness();
  const m = await muted(h);
  await m.client.query("CREATE TABLE t (id INT PRIMARY KEY)");
  m.mute();
  const read = outcomeOf(m.client.send(statement("SELECT * FROM t", true)).promise);
  const plain = outcomeOf(m.client.send(statement("SELECT * FROM t", false)).promise);
  await m.giveUp();
  const [readError, plainError] = await Promise.all([read, plain]);
  expect(readError).toBeInstanceOf(OwnerUnreachableError);
  expect(readError).toMatchObject({ effect: "none" });
  expect((readError as Error).message).not.toMatch(/may have taken effect|never sent|safe/u);
  expect((readError as Error).message).toMatch(
    /read outside any transaction and changed nothing; discard any rows/u,
  );
  expect(plainError).toBeInstanceOf(OwnerUnreachableError);
  expect(plainError).toMatchObject({ effect: "unknown" });
});

for (const where of ["session 0 after BEGIN", "a transaction session"] as const)
  it(`a read inside a transaction whose reply is lost stays unknown (${where})`, async () => {
    // Its error would fail the transaction and roll back its writes; its first success fixes the
    // snapshot. Neither is "nothing".
    const h = harness();
    const m = await muted(h);
    await m.client.query("CREATE TABLE t (id INT PRIMARY KEY)");
    const session = where === "session 0 after BEGIN" ? 0 : 1;
    if (session === 0) await m.client.query("BEGIN");
    else await m.client.begin(1);
    await m.client.query("INSERT INTO t VALUES (1)", [], { session });
    m.mute();
    const read = outcomeOf(m.client.send(statement("SELECT 1 / 0", true, session)).promise);
    await m.giveUp();
    expect(await read).toMatchObject({ effect: "unknown" });
  });

for (const text of ["BEGIN", "COMMIT"])
  it(`query(${JSON.stringify(text)}) is never control or a write, even when its reply is lost`, async () => {
    // The owner refuses it before execution (only a query plans under queryOnly), so it can
    // neither open nor end a transaction.
    const h = harness();
    const m = await muted(h);
    m.mute();
    const lost = outcomeOf(m.client.send(statement(text, true)).promise);
    await m.giveUp();
    const error = await lost;
    expect(error).toBeInstanceOf(OwnerUnreachableError);
    expect(error).toMatchObject({ effect: "none" });
    // Session 0 is not lost: the next connection runs an ordinary statement there.
    await h.reconnect(m.client);
    expect((await m.client.query("SELECT 1")).rows()).toEqual([[1]]);
  });

it("the native engine refuses nextval() in a SELECT before running it, through either API", async () => {
  // Native sequence kernels do not exist yet (exec/kernels/bindings.ts); the queryOnly guard is
  // what keeps query() read-only once they do. Pin today's refusal so that day is noticed.
  const owner = await publicOwner();
  try {
    await owner.client.query("CREATE SEQUENCE s");
    for (const queryOnly of [true, false])
      expect(
        await outcome(owner.client.send(statement("SELECT nextval('s')", queryOnly)).promise),
      ).toEqual({ sqlState: "0A000" });
  } finally {
    await owner.close();
  }
});

const outcomeOf = (promise: Promise<unknown>) =>
  promise.then(
    () => null,
    (error: unknown) => error,
  );

// A refused query() never plans as control: the refusal withholds its plan from the ledger's
// scope, the retry answer and the recorded action. On reconnect the owner, not the client,
// answers for the lost reply, so these pin the owner's side.
for (const text of ["COMMIT", "ROLLBACK"])
  it(`a lost query(${JSON.stringify(text)}) inside a transaction is not reported as a control that changed nothing (reconnect)`, async () => {
    const h = harness();
    const m = await muted(h);
    await m.client.query("CREATE TABLE t (id INT PRIMARY KEY)");
    await m.client.query("BEGIN");
    await m.client.query("INSERT INTO t VALUES (1)");
    m.mute();
    const lost = outcomeOf(m.client.send(statement(text, true)).promise);
    await new Promise((resolve) => setTimeout(resolve, 20));
    await h.reconnect(m.client);
    const error = await lost;
    // The refusal failed the transaction, which then rolled back its insert: not "none".
    expect(error).toMatchObject({ effect: "unknown" });
    const c = await h.connect();
    expect((await c.query("SELECT * FROM t")).rows()).toEqual([]);
  });

it("a lost idle query('BEGIN') does not invent a lost transaction (reconnect)", async () => {
  const h = harness();
  const m = await muted(h);
  m.mute();
  const lost = outcomeOf(m.client.send(statement("BEGIN", true)).promise);
  await new Promise((resolve) => setTimeout(resolve, 20));
  await h.reconnect(m.client);
  const error = await lost;
  expect(error).not.toMatchObject({ name: "SessionLostError" });
  expect((error as Error).message).toMatch(/query\(\) and cursor\(\) accept SELECT statements/u);
  // Session 0 is idle and usable: no transaction was opened or lost.
  expect((await m.client.query("SELECT 1")).rows()).toEqual([[1]]);
  await m.client.query("BEGIN");
  await m.client.query("COMMIT");
});
