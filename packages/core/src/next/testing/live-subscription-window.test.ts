/**
 * More live queries at once than the request window holds.
 *
 * Law: the 1.0 changelog, "Request bursts": more than 256 requests at once wait in a queue (up to
 * 4,096); while a cursor is open, the limit of 256 unfinished requests still applies. A live
 * query's first read is such a request (live/README.md: "Initial `done` settles the ordinary
 * request slot"). extensions/live-queries.mdx: a live query survives owner failover.
 *
 * Before, a subscription past the window was refused with RangeError "Outstanding request window
 * is full", and nothing subscribed it again: 44 of 300 live queries stayed in error for good.
 */
import { afterEach, expect, it, vi } from "vitest";
import { ClientClosedError, OwnerUnreachableError } from "../owner/errors.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { ProtocolPort } from "../owner/local-port.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 60_000 });

const FULL = "Outstanding request window is full";
/** Rows of the table: subscription `i` reads row `i % ROWS`. */
const ROWS = 500;
/** Each subscription reserves about 20 KB on the owner; 4,000 need more than the default cap's share. */
const CAP = 1 << 30;

type Owner = Awaited<ReturnType<typeof publicOwner>>;
const owners: Owner[] = [];
const clients: ProtocolClient[] = [];
afterEach(async () => {
  for (const client of clients.splice(0)) client.close();
  for (const owner of owners.splice(0)) await owner.close();
});

async function start(): Promise<Owner> {
  const owner = await publicOwner({ capBytes: CAP });
  owners.push(owner);
  await owner.client.query("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
  await owner.client.query(
    `INSERT INTO t SELECT g, 0 FROM generate_series(0, ${String(ROWS - 1)}) g`,
  );
  return owner;
}

/** A port to `owner`, and the messages its client posts there. */
function open(owner: Owner): { port: ProtocolPort; posted: Array<{ t: string }> } {
  const channel = new MessageChannel();
  const port = channel.port1 as unknown as ProtocolPort;
  const posted: Array<{ t: string }> = [];
  const post = port.postMessage.bind(port);
  port.postMessage = (message: unknown, transfer?: Transferable[]) => {
    posted.push(message as { t: string });
    if (transfer === undefined) post(message);
    else post(message, transfer);
  };
  owner.server.accept(channel.port2);
  return { port, posted };
}

/** Another tab: a client of its own on the same owner. */
async function tab(owner: Owner) {
  const client = new ProtocolClient();
  clients.push(client);
  const { port, posted } = open(owner);
  await client.connect(port);
  return { client, posted, port };
}

interface Seen {
  /** The value of each result, in order. */
  readonly values: number[];
  readonly errors: unknown[];
  readonly handle: { refresh(): void; close(): void };
}

/** `count` subscriptions in one tick. */
function subscribe(client: ProtocolClient, count: number): Seen[] {
  return Array.from({ length: count }, (_, i) => {
    const values: number[] = [];
    const errors: unknown[] = [];
    const handle = client.subscribeLive("SELECT v FROM t WHERE id = $1", [i % ROWS], {
      onResult: (result) => {
        values.push(Number(result.rows()[0]?.[0]));
      },
      onError: (error) => {
        errors.push(error);
      },
    });
    return { values, errors, handle };
  });
}

/** Waits until each subscription's last result is `v`; any error fails the wait at once. */
async function all(seen: readonly Seen[], v: number): Promise<void> {
  const deadline = Date.now() + 20_000;
  const current = () => seen.filter((one) => one.values.at(-1) === v).length;
  const errors = () => seen.flatMap((one) => one.errors);
  while (current() < seen.length && errors().length === 0 && Date.now() < deadline)
    await new Promise((resolve) => setTimeout(resolve, 10));
  expect(errors()).toEqual([]);
  expect(current()).toBe(seen.length);
}

const outcome = (seen: readonly Seen[]) => ({
  read: seen.filter((one) => one.values.length > 0).length,
  refused: seen.filter((one) => one.errors.length > 0).length,
});

it.each([300, 1_000, 4_000])(
  "%i live queries subscribed at once all read, and all follow a later commit",
  async (count) => {
    const { client, posted } = await tab(await start());
    const seen = subscribe(client, count);
    await all(seen, 0);
    await client.query("UPDATE t SET v = 1");
    await all(seen, 1);
    // One request each: none is refused and asked again.
    expect(posted.filter((message) => message.t === "subscribe")).toHaveLength(count);
  },
);

it("live queries subscribed before the first connection wait for it, past the window too", async () => {
  const owner = await start();
  const client = new ProtocolClient();
  clients.push(client);
  const seen = subscribe(client, 1_000);
  const { port, posted } = open(owner);
  await client.connect(port);
  await all(seen, 0);
  expect(posted.filter((message) => message.t === "subscribe")).toHaveLength(1_000);
});

it("1,000 live queries of liveQuery() in one tick are ready", async () => {
  const { client } = await tab(await start());
  const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
  const stores = Array.from({ length: 1_000 }, (_, i) =>
    db.liveQuery<{ v: number }>("SELECT v FROM t WHERE id = $1", [i % ROWS]),
  );
  for (const store of stores) store.subscribe(() => undefined);
  await vi.waitFor(
    () => {
      expect(stores.filter((store) => store.getSnapshot().status === "loading")).toHaveLength(0);
    },
    { timeout: 10_000, interval: 10 },
  );
  expect(stores.filter((store) => store.getSnapshot().status !== "ready")).toHaveLength(0);
  await Promise.all(stores.map((store) => store.close()));
});

it("two tabs with 1,000 live queries each all follow one tab's commit", async () => {
  const owner = await start();
  const [a, b] = [await tab(owner), await tab(owner)];
  const seen = [...subscribe(a.client, 1_000), ...subscribe(b.client, 1_000)];
  await all(seen, 0);
  await b.client.query("UPDATE t SET v = 1");
  await all(seen, 1);
});

it.each([300, 1_000, 4_000])(
  "while a cursor is open, the limit of 256 unfinished requests holds for %i live queries",
  async (count) => {
    const { client } = await tab(await start());
    // Far more than its window: it stays open until its caller reads or closes it.
    const cursor = client.cursor("SELECT g, repeat('x', 1000) FROM generate_series(1, 20000) g");
    const seen = subscribe(client, count);
    await vi.waitFor(
      () => {
        // The cursor and 255 of them. The refused ones know why.
        expect(outcome(seen)).toEqual({ read: 255, refused: count - 255 });
      },
      { timeout: 10_000, interval: 10 },
    );
    for (const { errors } of seen.slice(255)) {
      expect(errors).toHaveLength(1);
      expect(errors[0]).toMatchObject({ name: "RangeError", message: FULL });
    }
    // With the cursor closed, they subscribe as any other.
    cursor.close();
    await cursor.done.catch(() => undefined);
    for (const { errors, handle } of seen.slice(255)) {
      errors.length = 0;
      handle.refresh();
    }
    await all(seen, 0);
  },
);

it("a live query closed while it waits never reaches the owner, and the others read", async () => {
  const { client, posted } = await tab(await start());
  const seen = subscribe(client, 1_000);
  const closed = seen.filter((_, i) => i % 2 === 1);
  for (const one of closed) one.handle.close();
  await all(
    seen.filter((_, i) => i % 2 === 0),
    0,
  );
  await client.query("UPDATE t SET v = 1");
  await all(
    seen.filter((_, i) => i % 2 === 0),
    1,
  );
  expect(closed.flatMap((one) => [...one.values, ...one.errors])).toEqual([]);
  // 192 went at once (256 less the 64 slots kept for transactions), half of them closed after it.
  expect(posted.filter((message) => message.t === "subscribe")).toHaveLength(96 + 500);
  expect(client.pendingCount).toBe(0);
});

it("a live query refreshed while it waits reads once", async () => {
  const { client, posted } = await tab(await start());
  const seen = subscribe(client, 1_000);
  for (const one of seen.slice(500)) one.handle.refresh();
  await all(seen, 0);
  expect(seen.slice(500).map((one) => one.values)).toEqual(Array.from({ length: 500 }, () => [0]));
  expect(posted.filter((message) => message.t === "subscribe")).toHaveLength(1_000);
});

it("closing the client while live queries wait tells none of them anything", async () => {
  const { client } = await tab(await start());
  const seen = subscribe(client, 1_000);
  client.close();
  await new Promise((resolve) => setTimeout(resolve, 50));
  expect(outcome(seen)).toEqual({ read: 0, refused: 0 });
  expect(client.pendingCount).toBe(0);
  expect(() => subscribe(client, 1)).toThrow(ClientClosedError);
});

it("an open transaction commits past 1,000 live queries that wait", async () => {
  const { client } = await tab(await start());
  await client.begin(5);
  await client.query("UPDATE t SET v = 1 WHERE id = 0", [], { session: 5 });
  // A second writer waits for the first, and its unanswered BEGIN holds the window in place: only
  // the slots kept for transactions let the first one finish.
  const second = client.begin(7);
  const seen = subscribe(client, 1_000);
  await vi.waitFor(() => {
    expect(outcome(seen).read).toBeGreaterThan(100);
  });
  await client.query("UPDATE t SET v = 1", [], { session: 5 });
  await client.commit(5);
  await second;
  await client.rollback(7);
  await all(seen, 1);
});

it("a new connection subscribes 1,000 live queries again, those still waiting included", async () => {
  const owner = await start();
  const { client } = await tab(owner);
  const seen = subscribe(client, 1_000);
  // Some read, the others still wait.
  await vi.waitFor(() => {
    expect(outcome(seen).read).toBeGreaterThan(0);
  });
  expect(outcome(seen).read).toBeLessThan(1_000);
  await client.reconnect(open(owner).port);
  await all(seen, 0);
  await client.query("UPDATE t SET v = 1");
  await all(seen, 1);
  const again = open(owner);
  await client.reconnect(again.port);
  await client.query("UPDATE t SET v = 2");
  await all(seen, 2);
  expect(again.posted.filter((message) => message.t === "subscribe")).toHaveLength(1_000);
});

it.each([true, false])(
  "a new connection keeps 1,000 open live queries while a cursor is open (read-only: %s)",
  async (queryOnly) => {
    const owner = await start();
    const { client } = await tab(owner);
    const seen = subscribe(client, 1_000);
    await all(seen, 0);
    // Not answered yet when the connection ends, so the new one opens it again. The cursor's limit
    // is for new requests: these live queries were open before it.
    const cursor = client.cursor(
      "SELECT g, repeat('x', 1000) FROM generate_series(1, 20000) g",
      [],
      { queryOnly },
    );
    await client.reconnect(open(owner).port);
    await owner.client.query("UPDATE t SET v = 1");
    if (!queryOnly) {
      // A cursor that may write holds the window until it is closed (owner/sequence.ts "Rules"):
      // the live queries past it wait, and keep waiting without an error.
      await vi.waitFor(() => {
        expect(seen.filter((one) => one.values.at(-1) === 1)).toHaveLength(255);
      });
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(outcome(seen).refused).toBe(0);
      cursor.close();
    }
    await all(seen, 1);
    cursor.close();
    await cursor.done.catch(() => undefined);
  },
);

it("a request refused behind an open cursor leaves the live queries that wait with it alone", async () => {
  const owner = await start();
  const { client } = await tab(owner);
  const seen = subscribe(client, 1_000);
  await all(seen, 0);
  await owner.client.begin(5);
  await owner.client.query("UPDATE t SET v = 1", [], { session: 5 });
  const reconnected = client.reconnect(open(owner).port);
  // Both ahead of the live queries: a BEGIN that waits for the other writer, then a cursor that
  // holds the window until it is closed.
  const begun = client.begin(7);
  const cursor = client.cursor("SELECT g, repeat('x', 1000) FROM generate_series(1, 20000) g");
  await reconnected;
  // It waits behind the live queries: nothing says yet that a cursor will hold the window.
  const late = client.query("SELECT 1").then(
    () => null,
    (error: unknown) => error,
  );
  await owner.client.commit(5);
  await begun;
  // Now its caller might be the one that must close the cursor, so it is told.
  expect(await late).toMatchObject({ name: "RangeError", message: FULL });
  expect(outcome(seen).refused).toBe(0);
  cursor.close();
  await all(seen, 1);
  await cursor.done.catch(() => undefined);
  await client.rollback(7);
});

it("losing the owner tells each live query once, and the next connection reads them all", async () => {
  const owner = await start();
  const { client } = await tab(owner);
  const seen = subscribe(client, 1_000);
  client.giveUp("no owner");
  await vi.waitFor(() => {
    expect(outcome(seen).refused).toBe(1_000);
  });
  await new Promise((resolve) => setTimeout(resolve, 20));
  for (const { errors } of seen) {
    expect(errors).toHaveLength(1);
    expect(errors[0]).toBeInstanceOf(OwnerUnreachableError);
    errors.length = 0;
  }
  await client.reconnect(open(owner).port);
  await all(seen, 0);
});
