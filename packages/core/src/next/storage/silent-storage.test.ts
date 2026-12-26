/**
 * What each user of the platform's storage gets when it stops answering.
 *
 * Law (storage/silence.ts; `OwnerLease`): the operation ends with `StorageUnresponsiveError`, and
 * so does every later one of the connection; the lease can be released in bounded time, and the
 * next owner gets the store once storage answers. A transaction that shows a sign of life is never
 * given up, however long it takes.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { StorageUnresponsiveError } from "../storage-errors.js";
import { ReleaseUnsettledError } from "./contract.js";
import { createIndexedDbBackend, deleteIndexedDbDatabase } from "./indexeddb.js";
import { deleteOpfsDatabase, type OpfsRootDirectoryLike } from "./opfs.js";
import { chooseBackend } from "./select.js";
import type { DeleteLockManagerLike } from "./owner-identity.js";
import { silenceTiming } from "./silence.js";
import { SilentIdb, type Step } from "./silent-idb.test-support.js";
import { SimLocks } from "./sim-disk.js";

const TIMING = { ...silenceTiming };
beforeEach(() => {
  Object.assign(silenceTiming, { tickMs: 10, silentMs: 150 });
});
afterEach(() => {
  Object.assign(silenceTiming, TIMING);
  vi.restoreAllMocks();
});

/** Web Locks with nobody else on them. */
const freeLocks: DeleteLockManagerLike = {
  request: (_name, _options, run) => run({}),
};
const never = () => new Promise<never>(() => undefined);
const refusal = (work: Promise<unknown>): Promise<unknown> =>
  work.then(
    () => "resolved",
    (error: unknown) => error,
  );

async function opened(idb = new SilentIdb()) {
  const locks = new SimLocks();
  const backend = createIndexedDbBackend({
    name: "db",
    locks,
    database: () => idb.open("db"),
    releaseSettleMs: 40,
  });
  const lease = await backend.acquire();
  const session = await backend.open(lease);
  const scratch = backend.scratch(lease);
  if (scratch === null) throw new Error("no spill store");
  return { idb, backend, lease, session, scratch };
}

const cases: ReadonlyArray<
  readonly [
    string,
    (step: Step) => boolean,
    (at: Awaited<ReturnType<typeof opened>>) => Promise<unknown>,
  ]
> = [
  ["a log append", ({ stores }) => stores.includes("log"), ({ session }) => append(session)],
  [
    "a publish",
    ({ stores }) => stores.includes("roots"),
    ({ session }) => session.publish(new Uint8Array([1])),
  ],
  [
    "a data write",
    ({ stores }) => stores.includes("data"),
    // It is written with the root that uses it, or before a read.
    async ({ session }) => {
      await session.writeData(0, new Uint8Array(4096));
      await session.readData([{ offset: 0, length: 4096 }]);
    },
  ],
  ["a root read", ({ mode }) => mode === "readonly", ({ session }) => session.readRoot()],
  [
    "a spill write",
    ({ stores }) => stores.includes("spill"),
    ({ scratch }) => scratch.write(0, new Uint8Array(4096)),
  ],
];
async function append(session: Awaited<ReturnType<typeof opened>>["session"]): Promise<void> {
  await session.appendLog(new Uint8Array(512));
  await session.flushLog();
}

for (const commits of [false, true])
  it.each(cases)(
    `ends %s that is silent ${commits ? "as it commits" : "before a request"}`,
    async (_what, matches, run) => {
      const at = await opened();
      const { idb, backend, lease, session, scratch } = at;
      const reported: unknown[] = [];
      lease.onUnresponsive?.((error) => reported.push(error));
      idb.answer = (step) => (matches(step) && step.commits === commits ? "never" : "now");
      const other = refusal(session.readRootSlot?.(0) ?? session.readRoot());
      const failed = await refusal(run(at));
      expect(failed).toBeInstanceOf(StorageUnresponsiveError);
      expect(reported).toEqual([failed]);
      await other;
      // The connection is done with: no later call waits, or says that somebody closed it.
      expect(await refusal(session.readRoot())).toBeInstanceOf(StorageUnresponsiveError);
      expect(await refusal(scratch.write(8192, new Uint8Array(16)))).toBeInstanceOf(
        StorageUnresponsiveError,
      );
      await refusal(scratch.release([{ offset: 0, length: 4096 }]));
      await refusal(session.close());
      const released = await refusal(lease.release());
      expect(released).toBeInstanceOf(ReleaseUnsettledError);
      expect(released).toMatchObject({ unsettled: 1, cause: failed });

      idb.recover();
      const next = await backend.acquire();
      expect(next.epoch).toBeGreaterThan(lease.epoch);
      const again = await backend.open(next);
      await again.publish(new Uint8Array([2]));
      await again.close();
      await next.release();
      expect(reported).toHaveLength(1);
    },
  );

it("says that an acquisition which met silent storage took no effect", async () => {
  const idb = new SilentIdb();
  idb.answer = () => "never";
  const locks = new SimLocks();
  const backend = createIndexedDbBackend({
    name: "db",
    locks,
    database: () => idb.open("db"),
    releaseSettleMs: 40,
  });
  expect(await refusal(backend.acquire())).toMatchObject({
    name: "StorageUnresponsiveError",
    effect: "none",
  });
  idb.recover();
  await (await backend.acquire()).release();
});

it("does not give up a transaction whose requests go on, however long it takes", async () => {
  const { idb, lease, session } = await opened();
  let steps = 0;
  idb.answer = () => (steps++, 60);
  const began = performance.now();
  for (let at = 0; at < 8; at++) await session.writeData(at * 4096, new Uint8Array(4096));
  await session.publish(new Uint8Array([1]));
  expect(performance.now() - began).toBeGreaterThan(2 * silenceTiming.silentMs);
  expect(steps).toBeGreaterThan(5);
  idb.recover();
  await session.close();
  await lease.release();
});

it("ends a deletion of an IndexedDB database that is never answered", async () => {
  const idb = new SilentIdb();
  (await idb.open("minnow-core:db")).close();
  const indexedDB = {
    open: (name: string) => idb.factory.open(name),
    deleteDatabase: () => ({}),
  } as unknown as IDBFactory;
  expect(
    await refusal(deleteIndexedDbDatabase("db", { indexedDB, locks: freeLocks })),
  ).toMatchObject({ name: "StorageUnresponsiveError", effect: "unknown" });
});

it("ends OPFS calls that are never answered", async () => {
  const root = { getDirectoryHandle: async () => ({ removeEntry: never }) };
  expect(
    await refusal(
      deleteOpfsDatabase("db", {
        root: root as unknown as OpfsRootDirectoryLike,
        locks: freeLocks,
      }),
    ),
  ).toMatchObject({ name: "StorageUnresponsiveError", effect: "unknown" });
  const platform = { navigator: { storage: { getDirectory: never } } };
  expect(await refusal(chooseBackend("db", platform, new SimLocks()))).toMatchObject({
    name: "StorageUnresponsiveError",
    effect: "none",
  });
});
