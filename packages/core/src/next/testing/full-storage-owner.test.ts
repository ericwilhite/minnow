/**
 * How owners and their clients live through full storage: reopening, retrying, several tabs,
 * relaxed commits, imports, and how often the browser is asked for room.
 *
 * Law (docs, storage, "When storage is full"):
 * - Minnow recovers on its own once there is room, for a page that only watches live queries too;
 *   until then every request, and `ready()`, name full storage (`StoreQuotaError`).
 * - Owners are not started over and over, and an idle database is not written to over and over.
 * - A relaxed commit that was acknowledged is not lost while its owner can stay. An owner that must
 *   go says that it lost them, and nobody is told to reload.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import * as schema from "../../engine/schema.js";
import type { LiveStore } from "../owner/live-store.js";
import { WritePathFailedError } from "../access/write-path.js";
import { ClientClosedError } from "../owner/errors.js";
import { fullStorageTiming } from "../owner/full-storage-timing.js";
import * as localChannel from "../owner/local-channel.js";
import type { ServerPort } from "../owner/server.js";
import {
  SpillQuotaError,
  StoreQuotaError,
  type StorageBackend,
  type StoreSession,
} from "../storage/contract.js";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import {
  FullStorageWorld,
  deferred,
  type Deferred,
  type Tab,
} from "./full-storage.test-support.js";

/** Delays the owner's farewell on the in-page channel, which may deliver it as late as it likes. */
let stepDownDelayMs = 0;
vi.mock(import("../owner/local-channel.js"), async (original) => {
  const real = await original();
  return {
    ...real,
    createLocalChannel: () => {
      const channel = real.createLocalChannel();
      const owner = channel.port2 as unknown as ServerPort;
      const post = owner.postMessage.bind(owner);
      owner.postMessage = (message, transfer) => {
        if ((message as { t: string }).t === "stepDown" && stepDownDelayMs > 0)
          setTimeout(() => {
            channel.port1.onmessage?.(new MessageEvent("message", { data: message }));
          }, stepDownDelayMs);
        else post(message, transfer);
      };
      return channel;
    },
  };
});

const TIMING = { ...fullStorageTiming };
/** What the page and the owners logged. */
let logged: string[] = [];
const open: MinnowDatabaseClient[] = [];

beforeEach(() => {
  expect(localChannel.createLocalChannel).toBeTypeOf("function");
  stepDownDelayMs = 0;
  logged = [];
  vi.spyOn(console, "error").mockImplementation((...parts: unknown[]) => {
    logged.push(parts.map(String).join(" "));
  });
  Object.assign(fullStorageTiming, {
    probeMs: 10,
    probeMaxMs: 40,
    restartMs: 200,
    restartMaxMs: 400,
  });
});
afterEach(async () => {
  for (const db of open.splice(0)) await db.close().catch(() => undefined);
  Object.assign(fullStorageTiming, TIMING);
  vi.restoreAllMocks();
});

const pause = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
const keep = <T extends MinnowDatabaseClient>(db: T): T => {
  open.push(db);
  return db;
};
const tab = (world: FullStorageWorld, options?: Parameters<FullStorageWorld["tab"]>[0]): Tab => {
  const created = world.tab(options);
  open.push(created.db);
  return created;
};
/** `work`'s rejection; fails if it resolves. */
const refusal = (work: Promise<unknown>): Promise<Error> =>
  work.then(
    () => {
      throw new Error("expected a rejection");
    },
    (error: unknown) => error as Error,
  );
const settledWithin = (work: Promise<unknown>, ms: number): Promise<boolean> =>
  Promise.race([
    work.then(
      () => true,
      () => true,
    ),
    pause(ms).then(() => false),
  ]);
const count = async (db: MinnowDatabaseClient): Promise<number> =>
  (await db.query<{ n: number }>("SELECT count(*)::int AS n FROM t")).rows()[0]?.n ?? -1;
const watch = (db: MinnowDatabaseClient): LiveStore<{ n: number }> => {
  const live = db.liveQuery<{ n: number }>("SELECT count(*)::int AS n FROM t");
  live.subscribe(() => undefined);
  return live;
};
/** One relaxed or strict row at a time until the full disk refuses one; the rows acknowledged. */
const writeUntilRefused = async (db: MinnowDatabaseClient, from: number): Promise<number> => {
  for (let id = from; ; id++) {
    const error = await db.execute(`INSERT INTO t VALUES (${String(id)})`).then(
      () => null,
      (reason: unknown) => reason,
    );
    if (error === null) continue;
    expect(error).toBeInstanceOf(StoreQuotaError);
    return id - from;
  }
};
const intercept = <T extends object>(target: T, changes: Partial<T>): T =>
  new Proxy(target, {
    get(object, key) {
      const value: unknown = Reflect.get(Reflect.has(changes, key) ? changes : object, key);
      return typeof value === "function" ? (value.bind(object) as unknown) : value;
    },
  });
/** The backend with `changes` applied to every session it opens. */
const onSession = (
  backend: StorageBackend,
  changes: (session: StoreSession) => Partial<StoreSession>,
): StorageBackend =>
  intercept(backend, {
    open: async (lease) => {
      const session = await backend.open(lease);
      return intercept(session, changes(session));
    },
  });

/** An in-page database whose disk is full, and whose next opens go through `gate`. */
async function fullPage(gate: () => Promise<void>, signal?: AbortSignal) {
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  let first = true;
  world.wrap = (backend) =>
    intercept(backend, {
      acquire: async (options) => {
        if (first) first = false;
        else await gate();
        return backend.acquire(options);
      },
    });
  const db = keep(await world.page(signal === undefined ? {} : { signal }));
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  world.disk.fill();
  await writeUntilRefused(db, 1);
  return { world, db };
}

it("names full storage while a reopen fails, however late the old owner's farewell comes", async () => {
  stepDownDelayMs = 60;
  let opens = 0;
  let room = false;
  const caller = new AbortController();
  const { world, db } = await fullPage(() => {
    opens++;
    return room ? Promise.resolve() : Promise.reject(new StoreQuotaError("no room to open"));
  }, caller.signal);
  // The signal bounded the first open: it says nothing about those the database does itself.
  caller.abort();
  world.disk.free();
  await expect.poll(() => db.status, { timeout: 5_000 }).toBe("unresponsive");
  for (let k = 0; k < 8; k++) {
    expect(await refusal(db.query("SELECT 1"))).toBeInstanceOf(StoreQuotaError);
    await pause(20);
  }
  expect(await refusal(db.ready())).toBeInstanceOf(StoreQuotaError);
  // Tried again without being asked.
  await expect.poll(() => opens, { timeout: 5_000 }).toBeGreaterThan(1);
  room = true;
  await expect.poll(() => db.status, { timeout: 5_000 }).toBe("ready");
  await db.execute("INSERT INTO t VALUES (100)");
  expect(await count(db)).toBe(1);
});

it("is reconnecting, not ready, while it reopens: ready(), statements and close() wait", async () => {
  const gates: Deferred[] = [];
  const gate = () => {
    const next = deferred();
    gates.push(next);
    return next.promise;
  };
  const { world, db } = await fullPage(gate);
  world.disk.free();
  await expect.poll(() => gates.length, { timeout: 5_000 }).toBe(1);
  expect(db.status).toBe("reconnecting");
  const ready = db.ready();
  const read = count(db);
  expect(await settledWithin(ready, 40)).toBe(false);
  // Storage refuses this open: both are told. The next one is waited for as well.
  gates[0]?.reject(new StoreQuotaError("no room to open"));
  expect(await refusal(ready)).toBeInstanceOf(StoreQuotaError);
  expect(await refusal(read)).toBeInstanceOf(StoreQuotaError);
  await expect.poll(() => gates.length, { timeout: 5_000 }).toBe(2);
  expect(db.status).toBe("reconnecting");
  const again = count(db);
  gates[1]?.resolve();
  expect(await again).toBe(0);
  expect(db.status).toBe("ready");

  world.disk.fill();
  await writeUntilRefused(db, 1);
  world.disk.free();
  await expect.poll(() => gates.length, { timeout: 5_000 }).toBe(3);
  const closing = db.close();
  expect(await settledWithin(closing, 40)).toBe(false);
  gates[2]?.resolve();
  await closing;
  // Nothing that the reopen started still holds the store.
  world.wrap = (backend) => backend;
  expect(await count(keep(await world.page()))).toBe(0);
});

it("reopens in the page after a refused write whose outcome is unknown", async () => {
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  let cut = true;
  world.wrap = (backend) =>
    onSession(backend, (session) => ({
      truncateLog: (end) =>
        cut ? Promise.reject(new StoreQuotaError("no room to cut")) : session.truncateLog(end),
    }));
  const db = keep(await world.page());
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  world.disk.fill();
  const error = await refusal(db.execute("INSERT INTO t VALUES (1)"));
  expect(error, String(error)).toBeInstanceOf(WritePathFailedError);
  cut = false;
  world.disk.free();
  await expect
    .poll(
      () =>
        db.execute("INSERT INTO t VALUES (2)").then(
          () => true,
          () => false,
        ),
      {
        timeout: 5_000,
      },
    )
    .toBe(true);
});

it("does not replace an owner sooner than restartMs after it started, however early a timer fires", async () => {
  Object.assign(fullStorageTiming, { restartMs: 700 });
  const timer = globalThis.setTimeout;
  vi.spyOn(globalThis, "setTimeout").mockImplementation(((run: () => void, ms = 0) =>
    timer(run, ms > 100 ? ms - 50 : ms)) as typeof setTimeout);
  let started = 0;
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const opened: number[] = [];
  world.wrap = (backend) =>
    intercept(backend, {
      acquire: (options) => {
        opened.push(performance.now() - started);
        return backend.acquire(options);
      },
    });
  started = performance.now();
  const db = keep(await world.page());
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  world.disk.fill();
  await writeUntilRefused(db, 1);
  world.disk.free();
  await expect.poll(() => opened.length, { timeout: 5_000 }).toBe(2);
  expect(opened[1]).toBeGreaterThanOrEqual(700);
});

it("close waits for a running check for room, and an import is refused beside it", async () => {
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const gate = deferred();
  let checking = false;
  let holding = false;
  let others = 0;
  world.wrap = (backend) =>
    onSession(backend, (session) => ({
      writeData: async (offset, bytes) => {
        if (!holding) return session.writeData(offset, bytes);
        if (checking) others++;
        checking = true;
        await gate.promise;
        return session.writeData(offset, bytes);
      },
    }));
  const db = keep(await world.page());
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  await db.execute("INSERT INTO t VALUES (1)");
  const snapshot = await db.exportSnapshot();
  world.disk.fill();
  await writeUntilRefused(db, 2);
  holding = true;
  world.disk.free();
  await expect.poll(() => checking, { timeout: 5_000 }).toBe(true);
  // This owner stays full until it reopens, whatever the check finds.
  expect(await refusal(db.importSnapshot(snapshot))).toBeInstanceOf(StoreQuotaError);
  expect((await db.query("SELECT id FROM t WHERE id = 1")).rows()).toEqual([{ id: 1 }]);
  const closing = db.close();
  const waits = !(await settledWithin(closing, 80));
  holding = false;
  gate.resolve();
  expect({ waits, others }).toEqual({ waits: true, others: 0 });
  await closing;
});

it.each(["OPFS", "IndexedDB"] as const)(
  "asks a full disk for room less and less often, and seldom while nobody writes (%s)",
  async (store) => {
    // 512 KiB fit, a check needs at least 1 MiB: IndexedDB takes the first half before it refuses.
    Object.assign(fullStorageTiming, {
      probeMaxMs: 60,
      probeIdleMaxMs: 60_000,
      probeBytesPerMs: 1e6,
      probeIdleBytesPerMs: 1024,
    });
    const world = new FullStorageWorld({ store, durability: "strict" });
    const db = keep(await world.page());
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    world.disk.fill();
    await writeUntilRefused(db, 1);
    world.disk.fill(512 * 1024);
    world.disk.refused.length = 0;
    const checks = () => world.disk.refused.length;
    await pause(400);
    // Doubling from 10 ms: 10, 30, 70, 150 and 310 ms, or, past half a megabyte, just the first.
    const idle = checks();
    expect(idle).toBeGreaterThanOrEqual(1);
    expect(idle).toBeLessThanOrEqual(store === "OPFS" ? 6 : 1);
    // Someone tries to write: asked every 60 ms. As seldom as before, it would be twice at most.
    const end = performance.now() + 1_000;
    while (performance.now() < end && checks() < idle + 4) {
      expect(await refusal(db.execute("INSERT INTO t VALUES (50)"))).toBeInstanceOf(
        StoreQuotaError,
      );
      await pause(20);
    }
    expect(checks()).toBeGreaterThanOrEqual(idle + 4);
    expect(await count(db)).toBe(0);
  },
);

it("starts the owner again for a page that only watches, and not once per request", async () => {
  // IndexedDB needs a few bytes to open, so a tab that takes over on a full disk is refused.
  const world = new FullStorageWorld({ store: "IndexedDB", durability: "strict" });
  const a = tab(world);
  await a.db.ready();
  const b = tab(world);
  await b.db.ready();
  await a.db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  await a.db.execute("INSERT INTO t VALUES (1)");
  const live = watch(b.db);
  await expect.poll(() => live.getSnapshot().rows).toEqual([{ n: 1 }]);
  world.disk.fill();
  await writeUntilRefused(a.db, 2);
  await a.db.close();
  await expect.poll(() => live.getSnapshot().status, { timeout: 5_000 }).toBe("error");
  expect(live.getSnapshot()).toMatchObject({ error: expect.any(StoreQuotaError) as unknown });
  Object.assign(fullStorageTiming, { restartMs: 100_000, restartMaxMs: 100_000 });
  const starts = b.starts;
  for (let k = 0; k < 20; k++)
    expect(await refusal(b.db.query("SELECT 1"))).toBeInstanceOf(StoreQuotaError);
  // A start already due may still have happened; twenty requests did not bring twenty.
  expect(b.starts - starts).toBeLessThanOrEqual(1);
  Object.assign(fullStorageTiming, { restartMs: 200, restartMaxMs: 400 });
  // `ready()` always tries, and is refused: from here on nothing is sent.
  expect(await refusal(b.db.ready())).toBeInstanceOf(StoreQuotaError);
  world.disk.free();
  await expect.poll(() => live.getSnapshot().status, { timeout: 5_000 }).toBe("ready");
  expect(live.getSnapshot().rows).toEqual([{ n: 1 }]);
  expect(b.db.status).toBe("ready");
});

it("lets the first statement after a refused start wait for the next start", async () => {
  const world = new FullStorageWorld({ store: "IndexedDB", durability: "strict" });
  world.disk.fill();
  const { db } = tab(world);
  expect(await refusal(db.ready())).toBeInstanceOf(StoreQuotaError);
  expect(await refusal(db.query("SELECT 1"))).toBeInstanceOf(StoreQuotaError);
  world.disk.free();
  await pause(fullStorageTiming.restartMs);
  expect(db.status).toBe("unresponsive"); // Nobody waits, so nothing was started.
  expect((await db.query<{ n: number }>("SELECT 1 AS n")).rows()).toEqual([{ n: 1 }]);
});

/** Two tabs on a relaxed database; the first hosts, and has commits that storage refuses. */
async function unsavedCommits() {
  const world = new FullStorageWorld({ store: "OPFS", durability: "relaxed", seed: 2 });
  const told = { a: [] as string[], b: [] as string[] };
  const a = tab(world, { onOwnerError: (event) => told.a.push(event.context) });
  await a.db.ready();
  await a.db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  await a.db.execute("INSERT INTO t VALUES (1)");
  // Owners store relaxed commits on their own soon after.
  await pause(300);
  const b = tab(world, { onOwnerError: (event) => told.b.push(event.context) });
  await b.db.ready();
  world.disk.fill();
  const acknowledged = 1 + (await writeUntilRefused(a.db, 2));
  expect(acknowledged).toBeGreaterThan(1);
  await expect.poll(() => count(b.db)).toBe(acknowledged);
  const [host] = a.hosts;
  if (host === undefined) throw new Error("the first tab must host");
  return { world, a, b, host, told, acknowledged };
}

it("tells every tab that storage is full, also one that comes later", async () => {
  const { world, told } = await unsavedCommits();
  const full = "storage: the browser refused space; writes are refused until space is freed";
  expect(told.a).toEqual([full]);
  expect(told.b).toEqual([full]);
  const late: string[] = [];
  await tab(world, { onOwnerError: (event) => late.push(event.context) }).db.ready();
  await expect.poll(() => late).toEqual([full]);
});

it("keeps a hidden mobile owner while only it has acknowledged commits", async () => {
  const { world, b, host, acknowledged } = await unsavedCommits();
  host.lifecycle("hidden", { mobile: true });
  await pause(100);
  expect(await count(b.db)).toBe(acknowledged);
  world.disk.free();
  // Stored, then read from its successor.
  await expect.poll(() => host.server.steppingDown, { timeout: 5_000 }).not.toBeNull();
  await expect.poll(() => count(b.db), { timeout: 5_000 }).toBe(acknowledged);
});

it("lets a hidden mobile owner go when nothing would be lost", async () => {
  const world = new FullStorageWorld({ store: "OPFS", durability: "relaxed" });
  const { db, hosts } = tab(world);
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  await db.execute("INSERT INTO t VALUES (1)");
  hosts[0]?.lifecycle("hidden", { mobile: true });
  await expect.poll(() => hosts[0]?.server.steppingDown).toBe("hidden");
  expect(await count(db)).toBe(1);
});

it.each(["close", "freeze", "lost fence"] as const)(
  "says that acknowledged commits are lost when their owner must go: %s",
  async (how) => {
    const { a, b, host, told, acknowledged } = await unsavedCommits();
    if (how === "close") {
      const calls = [a.db.close(), a.db.close()].map(refusal);
      for (const error of await Promise.all(calls)) expect(error).toBeInstanceOf(StoreQuotaError);
      // Closed all the same.
      expect(a.db.status).toBe("closed");
      await a.db.close();
      expect(await refusal(a.db.query("SELECT 1"))).toBeInstanceOf(ClientClosedError);
    } else if (how === "freeze") host.lifecycle("freeze", { mobile: true });
    else await host.stop("lockLost", false);
    await expect.poll(() => count(b.db), { timeout: 5_000 }).toBeLessThan(acknowledged);
    expect(told.b).toContain(
      "storage: relaxed commits were lost because the browser refused space until the owner stopped",
    );
    // The release was clean, and a reload would bring nothing back.
    expect([...told.a, ...told.b, ...logged].filter((text) => /reload/i.test(text))).toEqual([]);
  },
);

it.each([
  ["a full disk", false],
  ["a full disk that refused a write before", true],
] as const)("answers at once after an import failed on %s, without a broker", async (_, before) => {
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const { db, hosts } = tab(world, { openBroker: null });
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  await db.execute("INSERT INTO t SELECT g FROM generate_series(1, 500) s(g)");
  const snapshot = await db.exportSnapshot();
  world.disk.fill();
  if (before) await writeUntilRefused(db, 1_000);
  expect(await refusal(db.importSnapshot(snapshot))).toBeInstanceOf(StoreQuotaError);
  const from = performance.now();
  expect(await count(db)).toBe(500);
  expect(performance.now() - from).toBeLessThan(5_000);
  expect(hosts).toHaveLength(1);
});

it("migrates to the schema it already has while storage is full, in a second tab too", async () => {
  const table = schema.table("t", { id: schema.column.integer() }, { primaryKey: ["id"] });
  const other = schema.table("u", { id: schema.column.integer() }, { primaryKey: ["id"] });
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const a = tab(world);
  await a.db.migrate(schema.schema([table]));
  world.disk.fill();
  await writeUntilRefused(a.db, 1);
  const b = tab(world);
  for (const { db } of [a, b]) {
    expect(await db.migrate(schema.schema([table]))).toEqual({ steps: [] });
    expect(await refusal(db.migrate(schema.schema([table, other])))).toBeInstanceOf(
      StoreQuotaError,
    );
  }
  expect(await count(b.db)).toBe(0);
});

it.each(["OPFS", "IndexedDB"] as const)(
  "resolves a relaxed migration that a full disk will store later, like any relaxed commit (%s)",
  async (store) => {
    const table = schema.table("t", { id: schema.column.integer() }, { primaryKey: ["id"] });
    const other = schema.table("u", { id: schema.column.integer() }, { primaryKey: ["id"] });
    const world = new FullStorageWorld({ store, durability: "relaxed" });
    const db = keep(await world.page());
    await db.migrate(schema.schema([table]));
    await pause(30); // The first one is stored.
    world.disk.fill();
    const migrated = await db.migrate(schema.schema([table, other])).then(
      () => null,
      (error: unknown) => error,
    );
    world.disk.free();
    await expect
      .poll(
        () =>
          db.execute("INSERT INTO t VALUES (1)").then(
            () => true,
            () => false,
          ),
        {
          timeout: 10_000,
        },
      )
      .toBe(true);
    await db.close();
    const again = keep(await world.page());
    const tables = (await again.catalog()).tables.map(({ name }) => name).sort();
    // An error that says "nothing was stored" stays true; so does the table's use after success.
    expect([migrated, tables]).toEqual([null, ["t", "u"]]);
  },
);

it.each(["OPFS", "IndexedDB"] as const)(
  "names a refused spill, and finishes a cursor that was open before (%s)",
  async (store) => {
    const world = new FullStorageWorld({ store, durability: "strict" });
    const db = keep(await world.page({ memoryLimitBytes: 40 * 1024 * 1024 }));
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)");
    const rows = 60_000;
    for (let from = 0; from < rows; from += 10_000)
      await db.execute(
        `INSERT INTO t SELECT g, (g * 7919) % 100003, repeat(md5(g::text), 8) FROM generate_series(${String(from)}, ${String(from + 9_999)}) s(g)`,
      );
    await db.compact();
    const cursor = db.cursor("SELECT id, pad FROM t ORDER BY id")[Symbol.asyncIterator]();
    const first = await cursor.next();
    let read = first.done === true ? 0 : first.value.rows().length;
    world.disk.fill();
    let refused = 0;
    for (const sql of [
      "SELECT pad, count(*)::int AS n FROM t GROUP BY pad ORDER BY n, pad LIMIT 5",
      "SELECT id, pad FROM t ORDER BY pad, v",
    ]) {
      const error = await db.query(sql).then(
        () => null,
        (thrown: unknown) => thrown,
      );
      if (error === null) continue; // It fitted in memory.
      expect(error, sql).toBeInstanceOf(SpillQuotaError);
      refused++;
    }
    expect(refused).toBeGreaterThan(0);
    for (;;) {
      const next = await cursor.next();
      if (next.done === true) break;
      read += next.value.rows().length;
    }
    expect(read).toBe(rows);
    expect(await count(db)).toBe(rows);
  },
);

it("a live result names the keys that changed after the owner lost its commits, not the lost ones", async () => {
  const world = new FullStorageWorld({ store: "OPFS", durability: "relaxed" });
  const a = tab(world);
  const b = tab(world);
  await a.db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
  await a.db.execute("INSERT INTO t VALUES (1, 1), (2, 2)");
  await b.db.onKeyChanges(() => undefined);
  const live = b.db.liveQuery<{ id: number }>("SELECT id, n FROM t ORDER BY n", [], {
    key: "id",
    table: "t",
  });
  live.subscribe(() => undefined);
  const shows = (ids: number[]) =>
    expect
      .poll(
        () => {
          const now = live.getSnapshot();
          return now.status === "ready" ? now.rows.map(({ id }) => id) : now.status;
        },
        { timeout: 15_000 },
      )
      .toEqual(ids);
  await shows([1, 2]);
  world.disk.fill();
  await a.db.execute("UPDATE t SET id = 10 WHERE id = 1");
  await shows([10, 2]);
  a.kill();
  await shows([1, 2]);
  world.disk.free();
  await vi.waitFor(() => b.db.execute("UPDATE t SET id = 20 WHERE id = 2"), {
    timeout: 15_000,
    interval: 200,
  });
  await shows([1, 20]);
  const now = live.getSnapshot();
  expect(now).toMatchObject({
    keyChanges: [{ table: "t", from: 2, to: 20 }],
    changes: [{ type: "rekey", from: 2, key: 20 }],
  });
});
