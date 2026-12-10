/**
 * Law: a `queryOnly` statement (the client's `query()` and `cursor()`) never changes the
 * database. The owner enforces it, so a client that loses the reply to one reports its effect as
 * `none`, never "may have taken effect". Authority for the enforcement: PostgreSQL refuses
 * `nextval()` (and `setval()`) in a read-only transaction with 25006 (sequence.c,
 * `PreventCommandIfReadOnly`) and still allows `currval()`; `query()`'s contract is
 * "accept SELECT statements; use execute() for other statements" (server.ts).
 */
import { afterEach, expect, it } from "vitest";
import { OwnerUnreachableError } from "../owner/errors.js";
import { ProtocolClient } from "../owner/client.js";
import { DEFAULT_RESULT_WINDOW_BYTES } from "../owner/protocol.js";
import { cleanups, harness } from "./owner-harness.js";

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

it("a queryOnly statement whose reply is lost fails with effect none; other statements stay unknown", async () => {
  const h = harness();
  // client <-> relay <-> owner; the relay swallows replies once `mute` is set.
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
  await client.query("CREATE TABLE t (id INT PRIMARY KEY)");
  mute = true;
  const read = outcomeOf(client.send(statement("SELECT * FROM t", true)).promise);
  const plain = outcomeOf(client.send(statement("SELECT * FROM t", false)).promise);
  await new Promise((resolve) => setTimeout(resolve, 20));
  client.giveUp("owner stopped answering");
  const [readError, plainError] = await Promise.all([read, plain]);
  expect(readError).toBeInstanceOf(OwnerUnreachableError);
  expect(readError).toMatchObject({ effect: "none" });
  expect((readError as Error).message).not.toMatch(/may have taken effect|never sent/u);
  expect((readError as Error).message).toMatch(/was a read and changed nothing/u);
  // A statement sent through execute() may call nextval(): its effect stays unknown.
  expect(plainError).toBeInstanceOf(OwnerUnreachableError);
  expect(plainError).toMatchObject({ effect: "unknown" });
});

const outcomeOf = (promise: Promise<unknown>) =>
  promise.then(
    () => null,
    (error: unknown) => error,
  );
