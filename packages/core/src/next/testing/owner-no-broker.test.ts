/**
 * A context with no broker (connector.ts `openBroker: null`, or a browser with no SharedWorker)
 * reaches another tab's owner over a BroadcastChannel. Law: the tabs work as they do with a
 * broker (engine/workers.mdx "Without a shared broker"). While a context that does not answer
 * holds the host lock, waiting for it is bounded by `NO_BROKER_HOST_WAIT_MS` and ends in a typed
 * `OwnerUnreachableError` that names the missing broker, never in the 15 s whole-attempt bound; a
 * holder that lets go within the bound (an owner stepping down) hands over; and the bound never
 * covers this context's own owner startup after the grant (OPFS_OWNER_OPEN_UNREACHABLE owns that
 * budget).
 */
import { afterEach, expect, it, vi } from "vitest";
import { sleep, until } from "../async.test-support.js";
import { ProtocolClient } from "../owner/client.js";
import { OwnerConnector, type OwnerHandle } from "../owner/connector.js";
import { hostLockName, skewChannelName } from "../owner/election.js";
import { OwnerUnreachableError } from "../owner/errors.js";
import { FakeLockRegistry } from "./fake-locks.js";
import { FullStorageWorld } from "./full-storage.test-support.js";

const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0).reverse()) cleanup();
});

function connector(
  registry: FakeLockRegistry,
  database: string,
  started: { count: number },
  client = new ProtocolClient(),
) {
  const value = new OwnerConnector({
    database,
    client,
    locks: registry.context(),
    openBroker: null,
    context: () => ({
      kind: "page",
      visible: true,
      platform: { mobile: false },
      superseded: false,
    }),
    startOwner: (): OwnerHandle => {
      started.count++;
      // An owner whose startup never finishes: what a cold open under heavy load looks like.
      return {
        ready: new Promise(() => undefined),
        stopped: new Promise(() => undefined),
        lifecycle: () => undefined,
        terminate: () => undefined,
      };
    },
    noBrokerHostWaitMs: 300,
    brokerBoundMs: 5_000,
    unresponsiveAfterMs: 200,
  });
  cleanups.push(() => {
    value.close();
  });
  return value;
}

const NO_BROKER =
  "no broker is configured and the host lock is held by an owner this context cannot reach: " +
  "another tab's, or one this context started that has not let go yet; retry once it closes, " +
  "or configure a broker";

it("refuses promptly, naming the missing broker, while another context hosts", async () => {
  const registry = new FakeLockRegistry();
  void registry
    .context()
    .request(hostLockName("held"), {}, () => new Promise<void>(() => undefined));
  const started = { count: 0 };
  const begun = Date.now();
  const error = await connector(registry, "held", started)
    .start()
    .then(
      () => null,
      (reason: unknown) => reason,
    );
  const elapsed = Date.now() - begun;
  expect(error).toBeInstanceOf(OwnerUnreachableError);
  // The holder may be this context's own owner that has not let go: the whole message, not only
  // its detail, must not claim another tab.
  expect((error as Error).message).toBe(`The database owner cannot be reached: ${NO_BROKER}`);
  expect(elapsed).toBeGreaterThanOrEqual(290);
  expect(elapsed).toBeLessThan(2_000);
  expect(started.count).toBe(0);
  // The queued request is withdrawn, not left to take the lock later.
  expect(registry.query().pending.filter((lock) => lock.name === hostLockName("held"))).toEqual([]);
});

it("hosts when the holder lets go within the bound (an owner stepping down)", async () => {
  const registry = new FakeLockRegistry();
  let release: () => void = () => undefined;
  void registry.context().request(
    hostLockName("handover"),
    {},
    () =>
      new Promise<void>((resolve) => {
        release = resolve;
      }),
  );
  const started = { count: 0 };
  const starting = connector(registry, "handover", started).start();
  starting.catch(() => undefined);
  await sleep(150);
  release();
  await sleep(400);
  expect(started.count).toBe(1);
});

it("never bounds this context's own owner startup after the grant", async () => {
  const registry = new FakeLockRegistry();
  const started = { count: 0 };
  let settled = false;
  const starting = connector(registry, "slow-start", started).start();
  starting.then(
    () => (settled = true),
    () => (settled = true),
  );
  // Granted at once; startup then outlasts the host wait several times over.
  await sleep(1_200);
  expect(started.count).toBe(1);
  expect(settled).toBe(false);
});

it("a request waiting for the owner keeps why connecting failed", async () => {
  const registry = new FakeLockRegistry();
  void registry
    .context()
    .request(hostLockName("queued"), {}, () => new Promise<void>(() => undefined));
  const client = new ProtocolClient();
  const value = connector(registry, "queued", { count: 0 }, client);
  // Issued before any connection: it fails at the unresponsive deadline, after the no-broker
  // refusal, and must still say there is no broker, not only that the deadline passed.
  const waiting = client.query("SELECT 1").then(
    () => null,
    (reason: unknown) => reason,
  );
  await value.start().catch(() => undefined);
  const error = await waiting;
  expect(error).toBeInstanceOf(OwnerUnreachableError);
  expect((error as Error).message).toBe(
    "The database owner cannot be reached: no database owner was reachable for 200 ms; " +
      `the last attempt failed: ${NO_BROKER}; request 1 was never sent, so nothing took effect`,
  );
});

/** The documented setup, in a browser with no SharedWorker (Node has none either). */
const documented = () =>
  new SharedWorker(new URL("./minnow-broker.ts", import.meta.url), { type: "module" }).port;

it.each([
  ["no SharedWorker", documented],
  ["openBroker: null", null],
] as const)("%s: two tabs share one owner, and outlive each other", async (_, openBroker) => {
  expect(typeof SharedWorker).toBe("undefined");
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const open = () => world.tab({ openBroker, announcements: true });
  const first = open();
  let second = open();
  try {
    await first.db.ready();
    await first.db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)");
    const started = performance.now();
    await second.db.ready();
    expect(performance.now() - started).toBeLessThan(2_000);
    expect(second.starts).toBe(0);
    const live = second.db.liveQuery<{ n: number }>("SELECT count(*)::int AS n FROM t");
    live.subscribe(() => undefined);
    const counted = () => live.getSnapshot().rows[0]?.n;
    // Many frames, sent and returned.
    await second.db.execute(
      "INSERT INTO t SELECT i, repeat('x', 200) || i FROM generate_series(1, 20000) AS s(i)",
    );
    const rows = (await second.db.query("SELECT id, v FROM t ORDER BY id")).rows();
    expect(rows).toHaveLength(20_000);
    expect(rows.at(-1)).toEqual({ id: 20_000, v: `${"x".repeat(200)}20000` });
    // One writer at a time, across the tabs.
    const order: string[] = [];
    await first.db.transaction(async (tx) => {
      await tx.execute("INSERT INTO t VALUES (0, 'first')");
      void second.db.execute("DELETE FROM t WHERE id = 0").then(() => order.push("second"));
      await sleep(100);
      order.push("first");
    });
    await until(() => order.length === 2);
    expect(order).toEqual(["first", "second"]);
    await until(() => counted() === 20_000);
    // The tab with the owner goes: the other hosts, and its live query goes on.
    const write = second.db.execute("INSERT INTO t VALUES (-1, 'kept')");
    await first.db.close();
    await write;
    expect(second.starts).toBe(1);
    await until(() => counted() === 20_001);
    // And back: a tab that joins and leaves again without a word for the host.
    const third = open();
    expect((await third.db.query("SELECT v FROM t WHERE id = -1")).rows()).toEqual([{ v: "kept" }]);
    await third.db.close();
    expect((await second.db.query("SELECT 1 AS n")).rows()).toEqual([{ n: 1 }]);
    // Idle while the owner changes: the next request still finds the new one.
    const idle = open();
    await idle.db.ready();
    await second.db.close();
    expect((await idle.db.query("SELECT count(*)::int AS n FROM t")).rows()).toEqual([
      { n: 20_001 },
    ]);
    expect(idle.starts).toBe(1);
    second = idle;
  } finally {
    await Promise.allSettled([first.db.close(), second.db.close()]);
  }
});

it("in WebKit a page never opens the SharedWorker, and tabs share the database", async () => {
  for (const [vendor, opened] of [
    ["Apple Computer, Inc.", false],
    ["Google Inc.", true],
  ] as const) {
    vi.stubGlobal("navigator", { vendor });
    cleanups.push(() => vi.unstubAllGlobals());
    const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
    const openBroker = vi.fn((): MessagePort => {
      const { port1, port2 } = new MessageChannel();
      world.broker.accept(port1);
      return port2;
    });
    const tabs = [1, 2].map(() => world.tab({ openBroker, announcements: true }));
    try {
      for (const { db } of tabs) expect((await db.query("SELECT 1 AS n")).rowCount).toBe(1);
      expect(tabs.map(({ starts }) => starts)).toEqual([1, 0]);
      expect(openBroker.mock.calls.length > 0).toBe(opened);
    } finally {
      await Promise.allSettled(tabs.map(({ db }) => db.close()));
    }
  }
});

it("a channel keeps a port's bounds: an unread cursor holds the same frames, 100,000 rows go in", async () => {
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const host = world.tab({ announcements: true });
  await host.db.ready();
  // One with a broker, one with none.
  const tabs = [
    world.tab({ announcements: true }),
    world.tab({ openBroker: null, announcements: true }),
  ];
  const outstanding = () => host.hosts[0]?.server.stats.outstandingFrames ?? -1;
  try {
    await host.db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)");
    const ids = Int32Array.from({ length: 100_000 }, (_, i) => i);
    await tabs[1]?.db.insert("t", {
      columns: { id: ids, v: Array.from(ids, (id) => `row ${String(id)}`) },
    });
    // The frames' sizes depend on how the rows are stored, which must not change in between.
    await host.db.compact();
    const held: number[] = [];
    for (const { db } of tabs) {
      const cursor = db.cursor("SELECT id, v FROM t ORDER BY id", [], { prefetchBytes: 65_536 });
      const first = await cursor[Symbol.asyncIterator]().next();
      expect(first.done).toBe(false);
      await sleep(100);
      held.push(outstanding());
      await cursor.close();
      await until(() => outstanding() === 0);
    }
    expect(held[0]).toBeGreaterThan(0);
    expect(held[1]).toBe(held[0]);
    expect(
      (await host.db.query("SELECT count(*)::int AS n, sum(id)::bigint AS s FROM t")).rows(),
    ).toEqual([{ n: 100_000, s: 4_999_950_000n }]);
  } finally {
    await Promise.allSettled([host, ...tabs].map((tab) => tab.db.close()));
  }
});

it.each([
  ["a port", {}],
  ["a channel", { openBroker: null }],
])(
  "a tab that dies without a word, connected over %s, holds nothing at the owner",
  async (_, options) => {
    const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
    const host = world.tab({ announcements: true });
    await host.db.ready();
    const locks = world.registry.context();
    const victim = world.tab({ ...options, locks, announcements: true });
    const stats = () => host.hosts[0]?.server.stats;
    try {
      await host.db.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT)");
      await host.db.execute("INSERT INTO t SELECT g, 0 FROM generate_series(1, 50000) g");
      const unread = victim.db.cursor("SELECT id, n FROM t", [], { prefetchBytes: 65_536 });
      await unread[Symbol.asyncIterator]().next();
      const live = victim.db.liveQuery("SELECT count(*) FROM t");
      live.subscribe(() => undefined);
      await until(() => live.getSnapshot().status === "ready");
      let written = false;
      const open = victim.db.transaction(async (tx) => {
        await tx.execute("UPDATE t SET n = 1 WHERE id = 1");
        written = true;
        await new Promise(() => undefined);
      });
      open.catch(() => undefined);
      await until(() => written);
      await until(() => (stats()?.outstandingFrames ?? 0) > 0);
      expect(stats()?.connections).toBe(2);
      locks.kill();
      await until(() => stats()?.connections === 1);
      expect(stats()?.outstandingFrames).toBe(0);
      await host.db.execute("UPDATE t SET n = n + 1 WHERE id = 1");
      expect((await host.db.query("SELECT n FROM t WHERE id = 1")).rows()).toEqual([{ n: 1 }]);
    } finally {
      await Promise.allSettled([host.db.close(), victim.db.close()]);
    }
  },
);

it("ignores messages of another shape, and says so to a client whose format it cannot read", async () => {
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const host = world.tab({ openBroker: null, announcements: true });
  const channel = new BroadcastChannel(skewChannelName("db"));
  const link = new BroadcastChannel("db-odd");
  const heard: unknown[] = [];
  link.onmessage = (event: MessageEvent) => heard.push(event.data);
  try {
    await host.db.ready();
    for (const odd of [null, 7, "connect", {}, { t: "connect" }, { t: "connect", v: 1, link: 7 }])
      channel.postMessage(odd);
    channel.postMessage({ t: "connect", v: 2, link: "db-odd", later: true });
    await until(() => heard.length === 1);
    expect(heard).toEqual([
      {
        n: 0,
        owner: expect.any(String) as string,
        message: { t: "versionMismatch", v: 1, supportedMin: 1, supportedMax: 1 },
      },
    ]);
    // On a link that is served, a frame of another shape is answered as on a port, or ignored.
    channel.postMessage({ t: "connect", v: 1, link: "db-odd", later: true });
    await until(() => heard.length === 2);
    for (const odd of [null, 7, {}, { n: "0" }, { n: 0, message: null }]) link.postMessage(odd);
    link.postMessage({ n: 1, message: { t: "bye" } });
    await until(() => host.hosts[0]?.server.stats.connections === 1);
    expect((await host.db.query("SELECT 1 AS n")).rows()).toEqual([{ n: 1 }]);
  } finally {
    channel.close();
    link.close();
    await host.db.close();
  }
});

it("a second tab that comes while the first starts waits for it", async () => {
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const tabs = [0, 1, 2].map(() => world.tab({ openBroker: documented, announcements: true }));
  try {
    const answers = await Promise.all(
      tabs.map(async (tab) => (await tab.db.query("SELECT 1 AS n")).rows()),
    );
    expect(answers).toEqual([[{ n: 1 }], [{ n: 1 }], [{ n: 1 }]]);
    expect(tabs.reduce((sum, tab) => sum + tab.starts, 0)).toBe(1);
  } finally {
    await Promise.allSettled(tabs.map((tab) => tab.db.close()));
  }
});

it.each([
  ["a bad script URL", () => new URL("minnow-broker.js", "not a base"), "Invalid URL"],
  [
    "a name of the application's own",
    () => {
      throw new ReferenceError("brokerUrl is not defined");
    },
    "brokerUrl is not defined",
  ],
])("%s in openBroker is reported, not taken for a missing SharedWorker", async (_, fail, text) => {
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const tab = world.tab({
    announcements: true,
    openBroker: () => {
      fail();
      throw new Error("unreachable");
    },
  });
  const error = await tab.db.ready().then(
    () => null,
    (reason: unknown) => reason,
  );
  expect((error as Error).message).toContain(text);
  expect(tab.starts).toBe(0);
  await tab.db.close();
});

it("another owner that answers the same page, as one that lost the database without a word, disturbs nobody", async () => {
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const first = world.tab({ openBroker: null, announcements: true });
  await first.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  const signals = new BroadcastChannel(skewChannelName("db"));
  const links: BroadcastChannel[] = [];
  const heard: Array<{ readonly owner?: string; readonly message: { readonly t: string } }> = [];
  signals.onmessage = ({ data }: MessageEvent<{ t: string; link: string }>) => {
    if (data.t !== "connect") return;
    const link = new BroadcastChannel(data.link);
    links.push(link);
    link.onmessage = ({ data: frame }: MessageEvent<(typeof heard)[number]>) => {
      heard.push(frame);
      // After the answer of the owner that has the database.
      if (heard.length > 1) return;
      const other = { owner: "0123456789abcdef" };
      link.postMessage({ n: 0, ...other, message: { t: "linked", v: 1, ownerId: other.owner } });
      link.postMessage({ n: 1, ...other, message: { t: "refused", reason: "protocol" } });
    };
  };
  const second = world.tab({ openBroker: null, announcements: true });
  try {
    await second.db.execute("INSERT INTO t VALUES (1)");
    expect((await second.db.query("SELECT id FROM t")).rows()).toEqual([{ id: 1 }]);
    expect(links).toHaveLength(1);
    expect(new Set(heard.map(({ owner }) => owner)).size).toBe(1);
    expect(heard.filter(({ message }) => message.t === "diagnostic")).toEqual([]);
  } finally {
    for (const channel of [signals, ...links]) channel.close();
    await Promise.allSettled([second.db.close(), first.db.close()]);
  }
});

it("an owner that hangs is not waited for a second time as long as one that lets go", async () => {
  let hung = false;
  vi.stubGlobal(
    "BroadcastChannel",
    class extends BroadcastChannel {
      override postMessage(message: unknown): void {
        if (!hung) super.postMessage(message);
      }
    },
  );
  cleanups.push(() => vi.unstubAllGlobals());
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const options = { announcements: true, openBroker: null };
  const first = world.tab(options);
  await first.db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
  const second = world.tab({ ...options, silenceDeadlineMs: 100, unresponsiveAfterMs: 200 });
  await second.db.query("SELECT id FROM t");
  hung = true;
  const began = performance.now();
  await expect(second.db.query("SELECT id FROM t")).rejects.toMatchObject({
    name: "OwnerUnreachableError",
    effect: "none",
  });
  expect(performance.now() - began).toBeLessThan(6_000);
  hung = false;
  await Promise.all([first, second].map(({ db }) => db.close()));
});
