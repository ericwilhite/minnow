/**
 * The database in the page (`MinnowDatabase.open`) after its owner failed: every request gets an
 * answer, and the same object goes on once the store opens again, as a tab's client does.
 *
 * Law:
 * - Docs, storage, "When storage is full": reads keep working on a full disk, and writes work again
 *   once there is room, without opening the database again.
 * - Docs, snapshots: `importSnapshot()` replaces the database or leaves it as it was, and says which.
 * - owner/api.ts: a request resolves or rejects; `ready` settles.
 * - owner/full-storage-timing.ts `RestartPace`: owners that storage fails are
 *   replaced at once at first, then each time later, in the page as in a worker.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { classifyError } from "../owner/classify-error.js";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import { fullStorageTiming, RestartPace } from "../owner/full-storage-timing.js";
import { OwnerServer } from "../owner/server.js";
import { rootUnsettled, StoreCorruptionError } from "../storage-errors.js";
import { StoreQuotaError, type StorageBackend, type StoreSession } from "../storage/contract.js";
import { FullStorageWorld } from "./full-storage.test-support.js";

vi.setConfig({ testTimeout: 240_000 });
beforeEach(() => {
  vi.spyOn(console, "error").mockImplementation(() => undefined);
});
const TIMING = { ...fullStorageTiming };
afterEach(() => {
  vi.restoreAllMocks();
  Object.assign(fullStorageTiming, TIMING);
});

type Outcome = { readonly value: unknown } | { readonly error: unknown };
const outcome = (work: Promise<unknown>): Promise<Outcome> =>
  work.then(
    (value) => ({ value }),
    (error: unknown) => ({ error }),
  );
/** What `work` answered, or that it had no answer after `ms`. */
const answered = async (work: Promise<unknown>, ms = 10_000): Promise<Outcome | "no answer"> => {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<"no answer">((resolve) => {
    timer = setTimeout(() => resolve("no answer"), ms);
  });
  try {
    return await Promise.race([outcome(work), late]);
  } finally {
    clearTimeout(timer);
  }
};
const ids = async (db: MinnowDatabaseClient): Promise<number[]> =>
  (await db.query<{ id: number }>("SELECT id FROM t ORDER BY id")).rows().map((row) => row.id);
const quota = () => new DOMException("The quota has been exceeded.", "QuotaExceededError");

const SYNCHRONOUS = new Set<PropertyKey>(["close", "logLength", "metadata", "estimateRoom"]);

/** `backend`, with `before` run at each call its sessions get, and at each open. */
function tapped(backend: StorageBackend, before: (call: string) => void): StorageBackend {
  const tap = <T extends object>(target: T, name: string): T =>
    new Proxy(target, {
      get: (_, property) => {
        const value: unknown = Reflect.get(target, property, target);
        if (typeof value !== "function") return value;
        // What answers at once, and the close, never fail here.
        if (SYNCHRONOUS.has(property)) return value.bind(target) as unknown;
        return (...args: unknown[]) => {
          try {
            before(`${name}.${String(property)}`);
          } catch (error) {
            return Promise.reject(error instanceof Error ? error : new Error(String(error)));
          }
          return value.apply(target, args) as unknown;
        };
      },
    });
  return new Proxy(backend, {
    get: (_, property) => {
      const value: unknown = Reflect.get(backend, property, backend);
      if (property !== "open")
        return typeof value === "function" ? (value.bind(backend) as unknown) : value;
      return async (...args: Parameters<StorageBackend["open"]>): Promise<StoreSession> => {
        before("open");
        return tap(await backend.open(...args), "session");
      };
    },
  });
}

async function snapshotOf(rows: readonly number[]): Promise<Uint8Array> {
  const db = await new FullStorageWorld({ store: "OPFS", durability: "strict" }).page();
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  for (const id of rows) await db.execute(`INSERT INTO t VALUES (${String(id)})`);
  const bytes = await db.exportSnapshot();
  await db.close();
  return bytes;
}

const OLD = [1, 2, 3];
const NEW = [70, 71, 72, 73];

const faults = (["OPFS", "IndexedDB"] as const).flatMap((store) =>
  (["once", "from then on"] as const).map((lasts) => ({ store, lasts })),
);
it.each(faults)(
  "answers every request when storage fails at any call of an import ($store, $lasts)",
  async ({ store, lasts }) => {
    // Requests wait while the open is tried again and again, until the tries are this far apart.
    Object.assign(fullStorageTiming, { restartMs: 40 });
    const bytes = await snapshotOf(NEW);
    const seen = { imported: 0, kept: 0, replaced: 0, unusable: 0 };
    for (let at = 0; seen.imported === 0; at++) {
      const world = new FullStorageWorld({ store, durability: "strict", seed: at + 1 });
      let calls = -1;
      let met = "";
      world.wrap = (backend) =>
        tapped(backend, (call) => {
          if (calls < 0) return;
          const now = calls++;
          if (now === at) met = call;
          if (lasts === "once" ? now === at : now >= at)
            throw new DOMException("The disk failed", "UnknownError");
        });
      const db = await world.page();
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
      for (const id of OLD) await db.execute(`INSERT INTO t VALUES (${String(id)})`);
      calls = 0;
      const imported = await answered(db.importSnapshot(bytes));
      const label = `call ${String(at)} (${met}): ${JSON.stringify(imported)}`;
      expect(imported, label).not.toBe("no answer");
      if (imported === "no answer") return;
      const read = await answered(ids(db));
      expect(read, `a read after ${label}`).not.toBe("no answer");
      expect(await answered(db.ready()), `ready after ${label}`).not.toBe("no answer");
      calls = -1; // The disk works again.
      const failed = "error" in imported ? classifyError(imported.error) : null;
      // The page is loaded again: whichever database is live, whole, as the answer said.
      const replaced = db.status === "closed";
      const close = async () =>
        expect(await answered(db.close()), `close after ${label}`).not.toBe("no answer");
      // An owner that an import ended and replaced leaves the store by itself.
      const left = replaced && failed !== null;
      if (!left) await close();
      const again = await world.page();
      const rows = await ids(again);
      await again.close();
      if (left) await close();
      if (met === "") seen.imported++;
      if (failed === null) expect(rows, label).toEqual(NEW);
      else if (failed.mayHavePublished) expect([OLD, NEW], label).toContainEqual(rows);
      else expect(rows, label).toEqual(OLD);
      if (read !== "no answer" && "value" in read) {
        expect(read.value, label).toEqual(rows);
        seen.kept++;
      } else if (replaced) seen.replaced++;
      else {
        // The owner stopped (its own store failed), or the disk goes on failing: also an answer.
        if (read !== "no answer")
          expect(read, label).toMatchObject({ error: { code: "MINNOW_OWNER_UNREACHABLE" } });
        seen.unusable++;
      }
    }
    if (lasts === "once") {
      expect(seen.kept).toBeGreaterThan(15);
      expect(seen.replaced).toBeGreaterThan(8);
    } else expect(seen.unusable).toBeGreaterThan(15);
  },
);

it.each([1, 2, 3])(
  "goes on at once after the flush of root %d of a compaction was refused",
  async (at) => {
    const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
    const db = await world.page();
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    for (const id of OLD) await db.execute(`INSERT INTO t VALUES (${String(id)})`);
    let roots = 0;
    world.disk.onFlush = (file) => {
      if (file.startsWith("root-") && ++roots === at) throw quota();
      return false;
    };
    const compacted = await answered(db.compact());
    expect(roots, "the refusal was met").toBeGreaterThanOrEqual(at);
    if (compacted === "no answer" || "value" in compacted) throw new Error("compact() must fail");
    // Which root is stored is not known, so it is not called a refusal that changed nothing.
    expect(classifyError(compacted.error)).toMatchObject({
      kind: "unknown-outcome",
      mayHavePublished: true,
    });
    const failed = performance.now();
    await expect
      .poll(() => outcome(ids(db)), { timeout: 4_000, interval: 5 })
      .toEqual({
        value: OLD,
      });
    expect(performance.now() - failed).toBeLessThan(3_000);
    await db.execute("INSERT INTO t VALUES (4)");
    expect(db.status).toBe("ready");
    await db.close();
    world.powerLoss();
    const again = await world.page();
    expect(await ids(again)).toEqual([...OLD, 4]);
    await again.close();
  },
);

/**
 * When each start that `RestartPace` spaces began. Every other one then takes 4 ms more to reach
 * the store, as on a slow machine: two opens may be that much closer together than their starts.
 */
function spacedStarts(): number[] {
  const starts: number[] = [];
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its own `this` below
  const started = RestartPace.prototype.started;
  vi.spyOn(RestartPace.prototype, "started").mockImplementation(function (this: RestartPace) {
    starts.push(performance.now());
    started.call(this);
    const late = performance.now() + (starts.length % 2 === 0 ? 0 : 4);
    while (performance.now() < late);
  });
  return starts;
}

const loops = (["page", "worker"] as const).flatMap((kind) =>
  [1, 2, 3].map((at) => ({ kind, at })),
);
it.each(loops)(
  "reopens less and less often while root $at of every compaction is refused, and loses no commit ($kind)",
  async ({ kind, at }) => {
    const starts = spacedStarts();
    for (const powerLoss of [false, true]) {
      starts.length = 0;
      const world = new FullStorageWorld({ store: "OPFS", durability: "strict", seed: at });
      const opens: number[] = [];
      const begun: number[] = []; // Where the start of each open began.
      let roots = -1;
      world.wrap = (backend) =>
        tapped(backend, (call) => {
          if (call !== "open") return;
          opens.push(performance.now());
          begun.push(starts.at(-1) ?? Infinity);
          roots = -1; // An open flushes the roots too: that one may succeed.
        });
      const db: MinnowDatabaseClient = kind === "page" ? await world.page() : world.tab().db;
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
      let refused = 0;
      world.disk.onFlush = (file) => {
        if (roots < 0 || !file.startsWith("root-") || ++roots !== at) return false;
        refused++;
        throw quota();
      };
      // What was acknowledged stays, whichever root the next open finds.
      const acknowledged: number[] = [];
      const until = performance.now() + 1_000;
      for (let id = 1; performance.now() < until; id++) {
        roots = 0;
        expect(await answered(db.compact())).not.toBe("no answer");
        roots = -1;
        const inserted = await answered(db.execute(`INSERT INTO t VALUES (${String(id)})`));
        expect(inserted).not.toBe("no answer");
        if (inserted !== "no answer" && "value" in inserted) acknowledged.push(id);
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      expect(refused).toBeGreaterThanOrEqual(4);
      expect(opens.length).toBeGreaterThanOrEqual(5);
      // 0, 1, 2, 4, ... 512 ms: the twelfth start lasts longer than this test loops.
      expect(opens.length).toBeLessThanOrEqual(12);
      expect(new Set(begun).size, "every open has a spaced start of its own").toBe(opens.length);
      // The page counts from where a start begins, the worker from after its owner's open.
      const from = kind === "page" ? begun : opens;
      for (let k = 2; k < opens.length; k++)
        expect(
          (opens[k] ?? 0) - (from[k - 1] ?? 0),
          `the wait before open ${String(k + 1)}`,
        ).toBeGreaterThanOrEqual(2 ** (k - 2));
      if (powerLoss) world.powerLoss();
      expect(await answered(db.close())).not.toBe("no answer");
      const again = await world.page();
      const rows = await ids(again);
      expect(rows).toEqual(expect.arrayContaining(acknowledged));
      await again.close();
    }
  },
);

/** A database in the page whose owner was just failed, and whose opens then meet `fault`. */
async function failedOwner(fault: (open: number) => void) {
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const seen = { opens: -1, refused: false };
  world.wrap = (backend) =>
    tapped(backend, (call) => {
      if (call === "open" && seen.opens >= 0) fault(++seen.opens);
    });
  const db = await world.page();
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  for (const id of OLD) await db.execute(`INSERT INTO t VALUES (${String(id)})`);
  world.disk.onFlush = (file) => {
    if (seen.refused || !file.startsWith("root-")) return false;
    seen.refused = true;
    throw quota();
  };
  seen.opens = 0;
  expect(await answered(db.compact())).toHaveProperty("error");
  expect(seen.refused, "the refusal was met").toBe(true);
  return { world, db, seen };
}
const passing = () => new DOMException("The disk failed", "UnknownError");

it.each([1, 4])("tries a reopen again after a passing error (%d in a row)", async (times) => {
  const { db, seen } = await failedOwner((open) => {
    if (open <= times) throw passing();
  });
  // The next query waits for the try that succeeds.
  expect(await answered(ids(db))).toEqual({ value: OLD });
  expect(seen.opens).toBe(times + 1);
  expect(db.status).toBe("ready");
  await db.close();
});

it("fails requests while reopens go on failing, and goes on by itself once one succeeds", async () => {
  Object.assign(fullStorageTiming, { restartMs: 60 });
  let failing = true;
  const { db, seen } = await failedOwner(() => {
    if (failing) throw passing();
  });
  expect(await answered(ids(db))).toMatchObject({ error: { code: "MINNOW_OWNER_UNREACHABLE" } });
  expect(db.status).toBe("unresponsive");
  const since = performance.now();
  const before = seen.opens;
  await expect.poll(() => seen.opens, { timeout: 5_000 }).toBeGreaterThanOrEqual(before + 3);
  expect(performance.now() - since, "at most one try per restartMs").toBeGreaterThanOrEqual(110);
  failing = false;
  await expect.poll(() => db.status, { timeout: 5_000 }).toBe("ready");
  expect(await answered(ids(db))).toEqual({ value: OLD });
  await db.close();
});

it("does not try again after an error that every open would meet", async () => {
  const { db, seen } = await failedOwner(() => {
    throw new StoreCorruptionError("damaged");
  });
  expect(await answered(ids(db))).toMatchObject({ error: { code: "MINNOW_OWNER_UNREACHABLE" } });
  await new Promise((resolve) => setTimeout(resolve, 100));
  expect(seen.opens).toBe(1);
  expect(await answered(db.close())).not.toBe("no answer");
});

it("closes at once while it waits to try a reopen again", async () => {
  let failing = true;
  const { world, db, seen } = await failedOwner(() => {
    if (failing) throw passing();
  });
  // By the tenth try, the wait for the next one is far longer than a close may take.
  await expect.poll(() => seen.opens, { timeout: 10_000, interval: 5 }).toBeGreaterThanOrEqual(10);
  const waiting = answered(ids(db));
  const since = performance.now();
  await db.close();
  expect(performance.now() - since).toBeLessThan(200);
  expect(await waiting).toHaveProperty("error");
  const opens = seen.opens;
  await new Promise((resolve) => setTimeout(resolve, 50));
  expect(seen.opens, "no try after the close").toBe(opens);
  failing = false;
  const again = await world.page();
  expect(await ids(again)).toEqual(OLD);
  await again.close();
});

it("lets go of the store when the owner of a replaced database fails", async () => {
  const bytes = await snapshotOf(NEW);
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  const servers = new Set<OwnerServer>();
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its own `this` below
  const accept = OwnerServer.prototype.accept;
  vi.spyOn(OwnerServer.prototype, "accept").mockImplementation(function (this: OwnerServer, port) {
    servers.add(this);
    accept.call(this, port);
  });
  const db = await world.page();
  await db.importSnapshot(bytes);
  await expect.poll(() => db.status).toBe("closed");
  // No client is left. A background step of the imported database then meets the full disk.
  const [server] = servers;
  server?.reportFatal(rootUnsettled(new StoreQuotaError()), "background step");
  // Nobody called close(), and the next open need not wait for that.
  const again = await answered(world.page());
  expect(again).toHaveProperty("value");
  if (again === "no answer" || !("value" in again)) return;
  const fresh = again.value as MinnowDatabaseClient;
  expect(await ids(fresh)).toEqual(NEW);
  await fresh.close();
  await db.close();
});

it.each(["OPFS", "IndexedDB"] as const)(
  "goes on at once after an import and its reopen were both refused (%s)",
  async (store) => {
    const bytes = await snapshotOf(NEW);
    let fatal = 0;
    for (let at = 0, met = true; met; at++) {
      const world = new FullStorageWorld({ store, durability: "strict" });
      let calls = -1;
      const reopen = { refused: false }; // Set from the store's callback.
      world.wrap = (backend) =>
        tapped(backend, (call) => {
          if (calls < 0) return;
          // The import is refused at one call, and then the open that would go back to the old one.
          if (call !== "open" && calls++ === at) throw new StoreQuotaError("refused");
          if (call === "open" && calls > at && !reopen.refused) {
            reopen.refused = true;
            throw new StoreQuotaError("refused again");
          }
        });
      const db = await world.page();
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
      for (const id of OLD) await db.execute(`INSERT INTO t VALUES (${String(id)})`);
      calls = 0;
      const imported = await answered(db.importSnapshot(bytes));
      met = calls > at;
      const label = `call ${String(at)}: ${JSON.stringify(imported)}`;
      expect(imported, label).not.toBe("no answer");
      calls = -1;
      const failed = imported !== "no answer" && "error" in imported ? imported.error : null;
      // One that was published had its own reopen refused, and then this one: it waits its turn.
      if (reopen.refused && db.status !== "closed" && !classifyError(failed).mayHavePublished) {
        fatal++;
        // The very next read waits for the reopen, and is answered by it.
        const since = performance.now();
        expect(await answered(ids(db)), label).toEqual({ value: OLD });
        expect(performance.now() - since, label).toBeLessThan(3_000);
      }
      await db.close();
    }
    expect(fatal).toBeGreaterThan(0);
  },
);

it("answers every request when the store is taken away as an import ends", async () => {
  const bytes = await snapshotOf(NEW);
  const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
  let writes = -1;
  world.wrap = (backend) =>
    tapped(backend, (call) => {
      if (call === "session.writeData" && writes >= 0 && writes++ === 3)
        throw new DOMException("The disk failed", "UnknownError");
    });
  const db = await world.page();
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  // The client is told to connect again; before it does, another owner takes the lock by force.
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its own `this` below
  const finish = OwnerServer.prototype.finishReplacement;
  let taken = 0;
  vi.spyOn(OwnerServer.prototype, "finishReplacement").mockImplementation(function (
    this: OwnerServer,
    connection,
  ) {
    finish.call(this, connection);
    if (taken++ > 0) return;
    void world.locks
      .query()
      .then((names) =>
        Promise.all(names.map((name) => world.locks.request(name, { steal: true }))),
      );
  });
  writes = 0;
  const imported = await answered(db.importSnapshot(bytes));
  expect(taken, "the lock was taken").toBeGreaterThan(0);
  expect(imported).toHaveProperty("error");
  expect(await answered(ids(db))).toMatchObject({ error: { code: "MINNOW_OWNER_UNREACHABLE" } });
  expect(await answered(db.ready())).toHaveProperty("error");
  expect(db.status).toBe("unresponsive");
  expect(await answered(db.close())).not.toBe("no answer");
});
