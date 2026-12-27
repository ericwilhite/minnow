/**
 * A tab of a newer build takes the database over from an older build's owner, on the real engine.
 * Law: election.ts "Version skew" and `handoverTiming`, engine/workers.mdx "Different builds".
 * What the older owner has started ends there, everything else waits for the next owner, and each
 * request takes effect once. Only what has to be cut short fails, with an error that says that
 * nothing of it took effect.
 */
import { afterEach, beforeEach, expect, it } from "vitest";
import { sleep, until } from "../async.test-support.js";
import type { ClientConnectionOptions } from "../owner/client-connect.js";
import { handoverTiming, skewChannelName } from "../owner/election.js";
import { ENGINE_VERSION } from "../owner/engine-version.js";
import { classifyError } from "../owner/classify-error.js";
import { ProtocolClient } from "../owner/client.js";
import { PROTOCOL_VERSION, type ClientMessage, type Welcome } from "../owner/protocol.js";
import { SessionLostError } from "../errors.js";
import { FullStorageWorld, type Tab } from "./full-storage.test-support.js";

const welcome: Welcome = {
  t: "welcome",
  databaseId: 1n,
  protocol: PROTOCOL_VERSION,
  build: "test",
  ownerId: "o",
  epoch: 1,
  durability: "strict",
  limits: {
    maxOutstanding: 256,
    retryWindowMs: 300_000,
    frameBytes: 1 << 20,
    aliveIntervalMs: 1_000,
  },
  lockHolder: null,
};

const production = { ...handoverTiming };
let world: FullStorageWorld;
let tabs: Tab[];
beforeEach(() => {
  world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  tabs = [];
});
afterEach(async () => {
  Object.assign(handoverTiming, production);
  await Promise.allSettled(tabs.map(({ db }) => db.close()));
});

/** A tab of the build `newer` steps after this one, page and worker. */
function open(newer: number, options: Partial<ClientConnectionOptions> = {}): Tab {
  const engine = ENGINE_VERSION + newer;
  const tab = world.tab({
    announcements: true,
    protocolOptions: { engine },
    settings: { engine },
    ...options,
  });
  tabs.push(tab);
  return tab;
}

async function older(): Promise<Tab> {
  const tab = open(0);
  await tab.db.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT)");
  await tab.db.execute("INSERT INTO t VALUES (1, 0), (2, 0)");
  return tab;
}

const n = async ({ db }: Tab, id: number) =>
  (await db.query<{ n: number }>("SELECT n FROM t WHERE id = $1", [id])).rows()[0]?.n;
const settled = (promise: Promise<unknown>) =>
  promise.then(
    () => null,
    (error: unknown) => error,
  );

it("the newer build hosts, both tabs go on, and an older one hosts again when it has gone", async () => {
  const a = await older();
  const live = a.db.liveQuery<{ n: number }>("SELECT n FROM t WHERE id = 1");
  const seen: unknown[] = [];
  live.subscribe(() => {
    seen.push(live.getSnapshot().status);
  });
  await until(() => live.getSnapshot().status === "ready");
  const b = open(1);
  await b.db.ready();
  expect([a.starts, b.starts]).toEqual([1, 1]);
  await b.db.execute("UPDATE t SET n = 5 WHERE id = 1");
  await until(() => live.getSnapshot().rows[0]?.n === 5);
  expect(await n(a, 1)).toBe(5);
  expect(seen).not.toContain("error");
  // The same build again: nothing to take over.
  const c = open(1);
  expect(await n(c, 1)).toBe(5);
  expect(c.starts).toBe(0);
  await c.db.close();
  await b.db.close();
  await a.db.execute("UPDATE t SET n = 6 WHERE id = 1");
  await until(() => live.getSnapshot().rows[0]?.n === 6);
  expect([a.starts, b.starts, c.starts]).toEqual([2, 1, 0]);
});

it("a tab of the same or an older build that comes later joins: it neither asks nor takes over", async () => {
  const a = open(2);
  await a.db.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT)");
  const heard: unknown[] = [];
  const channel = new BroadcastChannel(skewChannelName("db"));
  channel.onmessage = ({ data }: MessageEvent<{ t: string }>) => heard.push(data.t);
  try {
    const others = [open(0), open(1), open(2)];
    await Promise.all(
      others.map(({ db }, id) => db.execute(`INSERT INTO t VALUES (${String(id)}, 0)`)),
    );
    await sleep(300);
    expect([a, ...others].map(({ starts }) => starts)).toEqual([1, 0, 0, 0]);
    expect(heard).not.toContain("supersede");
  } finally {
    channel.close();
  }
});

it("an open transaction and a running write end where they began; what comes after waits", async () => {
  const a = await older();
  const b = open(0);
  await b.db.ready();
  let go: () => void = () => undefined;
  const gate = new Promise<void>((resolve) => (go = resolve));
  const transaction = a.db.transaction(async (tx) => {
    await tx.execute("UPDATE t SET n = 1 WHERE id = 1");
    await gate;
    await tx.execute("UPDATE t SET n = n + 1 WHERE id = 1");
    await tx.execute("UPDATE t SET n = n + 1 WHERE id = 1");
  });
  await until(() => (a.hosts[0]?.server.stats.connections ?? 0) === 2);
  await sleep(20);
  const statuses: string[] = [];
  const c = open(1, { onStatusChange: (status) => statuses.push(status) });
  const ready = c.db.ready();
  await until(() => a.hosts[0]?.server.successor !== null);
  // Asked for while the owner makes way: a write, a transaction, a read, a new live query.
  const later = [
    b.db.execute("UPDATE t SET n = n + 10 WHERE id = 2"),
    b.db.transaction(async (tx) => {
      await tx.execute("UPDATE t SET n = n + 100 WHERE id = 2");
    }),
    b.db.query("SELECT count(*) FROM t"),
    c.db.execute("UPDATE t SET n = n + 1000 WHERE id = 2"),
  ];
  const live = b.db.liveQuery<{ n: number }>("SELECT n FROM t WHERE id = 2");
  live.subscribe(() => undefined);
  await sleep(200);
  expect(a.hosts[0]?.server.stats.connections).toBeGreaterThan(0);
  expect(c.starts).toBe(0);
  go();
  await transaction;
  await Promise.all([ready, ...later]);
  expect(await n(c, 1)).toBe(3);
  expect(await n(a, 2)).toBe(1110);
  await until(() => live.getSnapshot().rows[0]?.n === 1110);
  expect([a.starts, b.starts, c.starts]).toEqual([1, 0, 1]);
  expect(statuses).not.toContain("unreachable");
  expect(statuses).not.toContain("unresponsive");
});

it("a transaction whose caller asks nothing is cut after the bound: nothing of it took effect", async () => {
  handoverTiming.idleMs = 300;
  const a = await older();
  let written = false;
  const lost = settled(
    a.db.transaction(async (tx) => {
      await tx.execute("UPDATE t SET n = 9 WHERE id = 1");
      written = true;
      await sleep(1_500);
      await tx.execute("UPDATE t SET n = 9 WHERE id = 2");
    }),
  );
  await until(() => written);
  const started = performance.now();
  const b = open(1);
  await b.db.ready();
  expect(performance.now() - started).toBeGreaterThanOrEqual(290);
  expect(await n(b, 1)).toBe(0);
  const error = await lost;
  expect(error).toBeInstanceOf(SessionLostError);
  expect((error as SessionLostError).effect).toBe("none");
  expect(classifyError(error).retryable).toBe(true);
  // The same tab goes on, on the new owner.
  await a.db.transaction(async (tx) => {
    await tx.execute("UPDATE t SET n = 7 WHERE id = 1");
  });
  expect([await n(b, 1), await n(b, 2)]).toEqual([7, 0]);
});

it("a transaction that keeps asking is cut at the longer bound", async () => {
  Object.assign(handoverTiming, { idleMs: 300, runningMs: 900 });
  const a = await older();
  let asked = 0;
  const lost = settled(
    a.db.transaction(async (tx) => {
      for (;;) {
        await tx.execute("UPDATE t SET n = n + 1 WHERE id = 1");
        asked++;
        await sleep(20);
      }
    }),
  );
  await until(() => asked > 0);
  const started = performance.now();
  const b = open(1);
  await b.db.ready();
  expect(performance.now() - started).toBeGreaterThanOrEqual(890);
  expect(await n(b, 1)).toBe(0);
  const error = await lost;
  expect(error).toBeInstanceOf(SessionLostError);
  expect((error as SessionLostError).effect).toBe("none");
});

it("a statement that runs for longer than the bound is cut: its transaction fails with nothing applied", async () => {
  handoverTiming.runningMs = 400;
  const a = await older();
  let running = false;
  const lost = settled(
    a.db.transaction(async (tx) => {
      await tx.execute("UPDATE t SET n = 9 WHERE id = 1");
      const forever = tx.execute(
        "UPDATE t SET n = (SELECT count(*)::int FROM generate_series(1, 2000000000) g) WHERE id = 2",
      );
      running = true;
      await forever;
    }),
  );
  await until(() => running);
  const b = open(1);
  await b.db.ready();
  expect(await lost).toMatchObject({ code: "MINNOW_SESSION_LOST", effect: "none" });
  expect([await n(b, 1), await n(b, 2)]).toEqual([0, 0]);
});

it("what an owner that makes way did not read goes to the next one as new, never to it", async () => {
  const connection = () => {
    const { port1, port2 } = new MessageChannel();
    const requests: Array<{ readonly seq: number; readonly retry?: boolean }> = [];
    port2.onmessage = ({ data }: MessageEvent<ClientMessage>) => {
      if (data.t === "hello") port2.postMessage(welcome);
      else if (data.t === "statement") requests.push(data);
    };
    return { client: port1, owner: port2, requests };
  };
  const [first, second] = [connection(), connection()];
  const client = new ProtocolClient();
  const insert = () =>
    void client.query("INSERT INTO t VALUES (1)", [], { mutation: true }).catch(() => undefined);
  try {
    await client.connect(first.client);
    let left = false;
    client.onStepDown = () => {
      left = true;
      insert();
    };
    insert();
    insert();
    await until(() => first.requests.length === 2);
    const through = first.requests[0]?.seq ?? 0;
    first.owner.postMessage({ t: "stepDown", reason: "superseded", through });
    await until(() => left);
    await sleep(20);
    expect(first.requests).toHaveLength(2);
    await client.connect(second.client);
    await until(() => second.requests.length === 3);
    expect(second.requests.map(({ seq, retry }) => [seq - through, retry ?? false])).toEqual([
      [0, true],
      [1, false],
      [2, false],
    ]);
  } finally {
    client.close();
    for (const { owner } of [first, second]) owner.close();
  }
});

it("a cursor that is read ends whole; one that nobody reads is cut", async () => {
  handoverTiming.idleMs = 400;
  const a = await older();
  await a.db.execute("INSERT INTO t SELECT g, 1 FROM generate_series(10, 60009) g");
  const cursor = () => {
    const query = "SELECT id FROM t WHERE n = 1";
    const frames = a.db.cursor<{ id: number }>(query, [], { prefetchBytes: 65_536 });
    return frames[Symbol.asyncIterator]();
  };
  const read = cursor();
  const unread = cursor();
  const first = await read.next();
  let rows = first.done === true ? 0 : first.value.rowCount;
  await unread.next();
  const b = open(1);
  const ready = b.db.ready();
  await until(() => a.hosts[0]?.server.successor !== null);
  for (let frame = await read.next(); frame.done !== true; frame = await read.next()) {
    rows += frame.value.rowCount;
    await sleep(20);
  }
  expect(rows).toBe(60_000);
  await ready;
  const rest = (async () => {
    while ((await unread.next()).done !== true);
  })();
  expect(await settled(rest)).toMatchObject({ code: "MINNOW_SESSION_LOST", effect: "none" });
});

it("two tabs of the newer build that come at once: one takes over", async () => {
  const a = await older();
  const newer = [open(1), open(1), open(1)];
  await Promise.all(newer.map(({ db }) => db.execute("UPDATE t SET n = n + 1 WHERE id = 1")));
  await sleep(300);
  expect(await n(a, 1)).toBe(3);
  expect(newer.reduce((sum, { starts }) => sum + starts, 0)).toBe(1);
  expect(a.starts).toBe(1);
});

it("a page whose owner worker is of an older build keeps it, and builds do not swap for ever", async () => {
  // Both pages are new, both worker files are the old ones (a stale cache).
  const stale = { settings: { engine: ENGINE_VERSION } };
  const a = open(1, stale);
  await a.db.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT)");
  const b = open(1, stale);
  await b.db.execute("INSERT INTO t VALUES (1, 1)");
  await a.db.ready();
  await sleep(500);
  const starts = a.starts + b.starts;
  expect(starts).toBeLessThanOrEqual(2);
  await sleep(500);
  expect(a.starts + b.starts).toBe(starts);
  expect(await n(a, 1)).toBe(1);
});
