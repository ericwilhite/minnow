/**
 * The database in the page (`MinnowDatabase.open`) after its owner failed: every request gets an
 * answer, and the same object goes on once the store opens again, as a tab's client does.
 *
 * Law:
 * - Docs, storage, "When storage is full": reads keep working on a full disk, and writes work again
 *   once there is room, without opening the database again.
 * - Docs, snapshots: `importSnapshot()` replaces the database or leaves it as it was, and says which.
 * - owner/api.ts: a request resolves or rejects; `ready` settles.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { classifyError } from "../owner/classify-error.js";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import { OwnerServer } from "../owner/server.js";
import { StoreQuotaError, type StorageBackend, type StoreSession } from "../storage/contract.js";
import { FullStorageWorld } from "./full-storage.test-support.js";

vi.setConfig({ testTimeout: 240_000 });
beforeEach(() => {
  vi.spyOn(console, "error").mockImplementation(() => undefined);
});
afterEach(() => {
  vi.restoreAllMocks();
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

it.each([1, 2, 3])(
  "does not reopen in a loop while root %d of every compaction is refused, nor lose a commit",
  async (at) => {
    for (const powerLoss of [false, true]) {
      const world = new FullStorageWorld({ store: "OPFS", durability: "strict", seed: at });
      let opens = 0;
      world.wrap = (backend) => tapped(backend, (call) => void (call === "open" && opens++));
      const db = await world.page();
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
      let roots = -1;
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
        roots = -1; // An open flushes the roots too: that one may succeed.
        const inserted = await answered(db.execute(`INSERT INTO t VALUES (${String(id)})`));
        expect(inserted).not.toBe("no answer");
        if (inserted !== "no answer" && "value" in inserted) acknowledged.push(id);
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      expect(refused).toBeGreaterThanOrEqual(2);
      expect(opens).toBe(2);
      if (powerLoss) world.powerLoss();
      expect(await answered(db.close())).not.toBe("no answer");
      const again = await world.page();
      const rows = await ids(again);
      expect(rows).toEqual(expect.arrayContaining(acknowledged));
      await again.close();
    }
  },
);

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
