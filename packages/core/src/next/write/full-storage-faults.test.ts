/**
 * Full storage met at one exact step of a commit, a log recycle, a pin, an audit or a probe.
 *
 * Law (access/write-path.ts "Full storage"; docs, storage, "When storage is full"):
 * - `StoreQuotaError` from a commit means nothing of it was stored, now or at the next open; a
 *   commit that resolved is there after a power loss (strict).
 * - What is stored stays readable, and an audit that had no room is not a report of damage.
 * - A sequence never gives a value twice (PostgreSQL `nextval`; docs, SQL, "Sequences").
 */
import { expect, it, vi } from "vitest";
import { DATA_ALIGN, StoreQuotaError, type StoreSession } from "../storage/contract.js";
import { rootUnsettled, SpaceFailedError } from "../storage-errors.js";
import { BoundedFreeSpaceMap } from "../storage/bounded-free-space.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { QuotaDisk } from "../storage/quota-disk.test-support.js";
import { SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import { WritePathClosedError, WritePathFailedError } from "../access/write-path.js";
import { WritePathImpl } from "./engine.js";
import { LogAppender } from "./log.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rowsOf,
  rules,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

vi.setConfig({ testTimeout: 120_000 });

const refusal = () => new StoreQuotaError("The disk refused a write");
const microtasks = async (count: number) => {
  for (let k = 0; k < count; k++) await Promise.resolve();
};
const settled = (work: Promise<unknown>): Promise<Error | null> =>
  work.then(
    () => null,
    (error: unknown) => (error instanceof Error ? error : new Error(String(error))),
  );

/** A harness over a table `t` and a sequence `s`, whose store session tests may wrap. */
async function opened(
  durability: "strict" | "relaxed" = "strict",
  store: "OPFS" | "IndexedDB" = "OPFS",
) {
  const disk = new QuotaDisk({ refusal });
  const harness = new Harness(durability, "sim", undefined, disk, { merges: { mode: "off" } });
  if (store === "IndexedDB") {
    const backend = createIndexedDbBackend({
      name: "db",
      locks: new SimLocks(),
      database: () => simIndexedDb(disk),
    });
    Object.assign(harness, { backend });
  }
  const world = { harness, disk, session: null as unknown as StoreSession, table: 0 };
  const open = harness.backend.open.bind(harness.backend);
  harness.backend.open = async (lease) => (world.session = await open(lease));
  const path = await harness.open();
  await autocommit(path, async (s) => {
    const columns = [column("id", INT, false), column("b", TEXT)];
    const made = await s.changeCatalog({ kind: "createTable", table: tableInput("t", columns) });
    world.table = made.id ?? 0;
  });
  await autocommit(path, (s) =>
    s.changeCatalog({
      kind: "createSequence",
      sequence: {
        name: "s",
        start: 1n,
        increment: 1n,
        min: 1n,
        max: 100_000n,
        cycle: false,
        ownedBy: null,
      },
    }),
  );
  await path.quiesce();
  return world;
}
type Opened = Awaited<ReturnType<typeof opened>>;

const insert = (path: WritePathImpl, table: number, first: number, rows: number, size: number) =>
  autocommit(path, (s) =>
    s
      .table(table)
      .insert(
        batch(
          ints(Array.from({ length: rows }, (_, k) => first + k)),
          texts(Array.from({ length: rows }, () => "x".repeat(size))),
        ),
        null,
      ),
  );

async function ids(path: WritePathImpl, table: number, atLeastLsn?: number): Promise<number[]> {
  const view = path.pin(atLeastLsn === undefined ? {} : { atLeastLsn });
  try {
    return (await rowsOf(view, table)).map((row) => Number(row[0])).sort((a, b) => a - b);
  } finally {
    view.release();
  }
}

/** Draws `count` values, given out once they are durable unless `durable` is false. */
async function draw(path: WritePathImpl, count: number, durable = true): Promise<number[]> {
  const out = { repr: "int64" as const, values: new BigInt64Array(count) };
  const lsn = await path.sequences.next(1, count, out, 0);
  if (durable) await path.durable(lsn);
  return [...out.values].map(Number);
}

/** What ends the write path between a commit's last log bytes and its own next step. */
const interruptions = {
  "another writer's refusal": ({ harness }: Opened) => {
    harness.space.refuse?.(refusal());
  },
  "a close": ({ harness }: Opened) => {
    void harness.path.close().catch(() => undefined);
  },
};

for (const [what, interrupt] of Object.entries(interruptions)) {
  it(`tells the truth about a streamed commit cut across by ${what}`, async () => {
    let tried = 0;
    for (const { rows, size } of [
      { rows: 40, size: 100_000 },
      { rows: 1, size: 200_000 },
    ])
      for (let wait = 0; wait <= 8; wait++) {
        const world = await opened();
        const { harness, session, table } = world;
        const append = session.appendLog.bind(session);
        let parts = 0;
        session.appendLog = async (bytes) => {
          parts++;
          return append(bytes);
        };
        await insert(harness.path, table, 0, rows, size);
        await harness.path.flush();
        let left = parts;
        session.appendLog = async (bytes) => {
          const at = await append(bytes);
          if (--left === 0) void microtasks(wait).then(() => interrupt(world));
          return at;
        };
        const error = await settled(insert(harness.path, table, 1_000, rows, size));
        const at = `${String(rows)} rows, ${String(wait)} microtasks`;
        if (error !== null)
          expect(
            error instanceof StoreQuotaError || error instanceof WritePathClosedError,
            `${at}: ${String(error)}`,
          ).toBe(true);
        const count = error === null ? 2 * rows : rows;
        if (!harness.path.closed) expect(await ids(harness.path, table), at).toHaveLength(count);
        harness.disk.powerLoss();
        await harness.close().catch(() => undefined);
        expect(await ids(await harness.open(), table), `${at}, reopened`).toHaveLength(count);
        await harness.close();
        tried++;
      }
    expect(tried).toBe(18);
  });
}

it("tells the truth about a small commit that waited for the log queue", async () => {
  for (const durability of ["strict", "relaxed"] as const)
    for (const refusedFirst of [true, false]) {
      const { harness, table } = await opened(durability);
      // As with a full queue: the frames are taken later, and the caller goes on after that.
      const append = vi.spyOn(LogAppender.prototype, "append");
      append.mockImplementationOnce(async function (this: LogAppender, body, seal) {
        await new Promise((resolve) => setTimeout(resolve, 0));
        if (refusedFirst) harness.space.refuse?.(refusal());
        const lsn = await this.append(body, seal);
        harness.space.refuse?.(refusal());
        return lsn;
      });
      const error = await settled(insert(harness.path, table, 1, 1, 10));
      append.mockRestore();
      // Refused before the log took its frames, it is not stored. After that it is.
      if (refusedFirst) expect(error, durability).toBeInstanceOf(StoreQuotaError);
      else expect(error, durability).toBeNull();
      const stored = refusedFirst ? [] : [1];
      expect(harness.path.storageFull).toBeInstanceOf(StoreQuotaError);
      expect(await ids(harness.path, table)).toEqual(stored);
      await harness.close();
      expect(await ids(await harness.open(), table)).toEqual(stored);
      await harness.close();
    }
});

it("fails when the outcome of a refused commit is unknown, frozen before it or not", async () => {
  for (const frozen of [false, true]) {
    const { harness, session, disk, table } = await opened();
    const { path } = harness;
    session.truncateLog = () => Promise.reject(new Error("the disk is gone"));
    if (frozen) {
      harness.space.refuse?.(refusal()); // Other work met the full disk first.
      expect(await ids(path, table)).toEqual([]);
      expect(await settled(path.probeStorage())).not.toBeNull();
    } else {
      disk.fill();
      const error = await settled(insert(path, table, 1, 1, 100_000));
      expect(error).toBeInstanceOf(WritePathFailedError);
    }
    // Rows whose commit nobody knows the end of must not be read as if they were not there.
    expect(path.failure).toBeInstanceOf(WritePathFailedError);
    expect(() => path.pin()).toThrow(WritePathFailedError);
    expect(await path.checkIntegrity()).toMatchObject({ ok: false, storageOk: false });
    await harness.close().catch(() => undefined);
  }
});

it("never pins a strict commit that was refused, also when asked for its LSN", async () => {
  const { harness, disk, table } = await opened();
  const { path } = harness;
  await insert(path, table, 1, 1, 10);
  disk.fill();
  await expect(insert(path, table, 2, 1, 100_000)).rejects.toBeInstanceOf(StoreQuotaError);
  expect(path.appliedLsn, "the refused rows are in memory").toBeGreaterThan(path.durableLsn);
  expect(await ids(path, table, path.appliedLsn)).toEqual([1]);
  await harness.close();
});

it.each(["OPFS", "IndexedDB"] as const)(
  "gives back what it wrote to see whether there is room, each time it asks (%s)",
  async (store) => {
    // Law (`probeStorage`): when it rejects, nothing changed. IndexedDB stores the blocks that still
    // fit, and then its session refuses every change until the log is settled again.
    for (const room of [Infinity, 700_000]) {
      const { harness, session, disk } = await opened("strict", store);
      harness.space.refuse?.(refusal());
      const before = await session.dataLength();
      const write = session.writeData.bind(session);
      let probed = 0;
      let longest = before;
      session.writeData = async (offset, bytes) => {
        if (offset >= before) probed++;
        await write(offset, bytes);
        longest = Math.max(longest, await session.dataLength());
      };
      for (let asked = 0; asked < (room === Infinity ? 1 : 3); asked++) {
        disk.free();
        if (room !== Infinity) disk.fill(room);
        const error = await settled(harness.path.probeStorage());
        if (room === Infinity) expect(error).toBeNull();
        else expect(error).toBeInstanceOf(StoreQuotaError);
        expect(probed, "it wrote past the end").toBeGreaterThan(0);
        // OPFS is asked for the last block first, and charges a file by its length.
        if (store === "IndexedDB" || room === Infinity)
          expect(longest, "some of it was stored").toBeGreaterThan(before + 100_000);
        expect(await session.dataLength(), `room ${String(room)}`).toBeLessThan(before + 4096);
        probed = 0;
      }
      disk.free();
      await harness.close();
    }
  },
);

it("answers every compaction, and the close, after a root was refused in the middle", async () => {
  // Law (access/write-path.ts): once the space failed, work that needs it is refused, not left
  // waiting. The publication that finds no writer must let the next one in.
  let refusedBeforeWriting = 0;
  for (const at of [1, 2, 3, 4]) {
    const { harness, session, table } = await opened();
    const { path } = harness;
    await insert(path, table, 1, 40, 200);
    await path.compact();
    await insert(path, table, 100, 40, 200);
    let roots = 0;
    const publish = session.publish.bind(session);
    session.publish = async (root) => {
      await publish(root);
      if (++roots === at) throw rootUnsettled(refusal());
    };
    await settled(path.compact());
    const answers = Array.from({ length: 3 }, () => settled(path.compact()));
    const late = new Promise<string>((resolve) => setTimeout(() => resolve("no answer"), 5_000));
    for (const answer of answers) {
      const end = await Promise.race([answer, late]);
      expect(end, `root ${String(at)}`).not.toBe("no answer");
      if (end instanceof SpaceFailedError) refusedBeforeWriting++;
    }
    expect(await Promise.race([settled(harness.close()), late])).not.toBe("no answer");
  }
  expect(refusedBeforeWriting).toBeGreaterThan(0);
});

/** Faults of a log recycle after which a reopen reads the new incarnation, or may. */
const recycleFaults = {
  "the root was written, then its publish reported an error": "publish",
  "work after the root was written was refused space": "after",
  "the root itself was refused": "refused",
  "the log's reset failed": "reset",
  "the log's reset was refused space": "reset refused",
} as const;

for (const [store, durability] of [
  ["OPFS", "strict"],
  ["OPFS", "relaxed"],
  ["IndexedDB", "strict"],
  ["IndexedDB", "relaxed"],
] as const)
  for (const [name, fault] of Object.entries(recycleFaults))
    it(`never repeats a sequence value (${store}, ${durability}, ${name})`, async () => {
      const { harness, session, disk, table } = await opened(durability, store);
      const { path } = harness;
      for (const id of [1, 2]) await insert(path, table, id, 1, 10);
      // Every row is flushed by this one, so the next recycle publishes one root: its own.
      await path.recycleLog();
      await path.quiesce();
      const given = await draw(path, 1);
      const publish = session.publish.bind(session);
      const reset = session.resetLog.bind(session);
      let during: Promise<unknown> = Promise.resolve();
      let met = 0;
      // A relaxed client gets them before they are stored, which they are once there is room.
      const atOnce = durability === "relaxed" && fault.endsWith("refused");
      session.publish = async (root) => {
        // The recycle defers what is written now: these values have only the new log to go to.
        during = settled(
          (async () => {
            for (let k = 0; k < 5; k++) given.push(...(await draw(path, 7, !atOnce)));
          })(),
        );
        await new Promise((resolve) => setTimeout(resolve, 0));
        if (fault === "publish" || fault === "refused") met++;
        if (fault === "refused") throw refusal();
        await publish(root);
        if (fault === "publish") throw new Error("I/O error after the write");
        if (fault === "after") {
          met++;
          harness.space.refuse?.(refusal());
          throw new Error("A root was written and may not be stored");
        }
      };
      session.resetLog = async () => {
        if (fault === "reset" || fault === "reset refused") met++;
        if (fault === "reset") throw new Error("I/O error");
        if (fault === "reset refused" && store === "OPFS") throw refusal();
        if (fault === "reset refused") {
          // The transaction of the reset itself: a merge's write queued before it needs room.
          disk.fill();
          const end = Math.ceil((await session.dataLength()) / DATA_ALIGN) * DATA_ALIGN;
          void session.writeData(end, new Uint8Array(64 * 1024)).catch(() => undefined);
        }
        await reset();
      };
      await settled(path.recycleLog());
      await during;
      expect(met, "the fault was met").toBe(1);
      if (fault === "refused" || fault === "reset refused") {
        // Which root is stored is known, so this is full storage, not a failure: reads go on.
        expect(path.failure).toBeNull();
        expect(path.storageFull).toBeInstanceOf(StoreQuotaError);
        expect(await ids(path, table)).toEqual([1, 2]);
        session.resetLog = reset;
        session.publish = publish;
        disk.free();
        await path.probeStorage();
        // An owner probes again until its reopen, and what it stored is still there to read.
        await path.probeStorage();
        expect(path.unsavedCommits).toBeNull();
        expect(await ids(path, table)).toEqual([1, 2]);
      }
      await harness.close().catch(() => undefined);
      disk.powerLoss();
      const reopened = await harness.open();
      const after = await draw(reopened, 5);
      expect(after.filter((value) => given.includes(value))).toEqual([]);
      expect(await ids(reopened, table)).toEqual([1, 2]);
      await harness.close();
    });

it("says that the storage audit did not run, not that it found damage, when it was refused room", async () => {
  const { harness, table } = await opened();
  const { path } = harness;
  await insert(path, table, 1, 1, 10);
  expect(await path.checkIntegrity()).toMatchObject({ ok: true, storageChecked: true });
  const audit = vi.fn(() => Promise.reject(refusal()));
  harness.space.audit = audit;
  const unchecked = { ok: true, storageOk: true, storageChecked: false, issues: [] };
  // Checks run one after another: one that asked for a second would wait for itself.
  const late = new Promise((resolve) => setTimeout(resolve, 10_000, "the check never ended"));
  expect(await Promise.race([path.checkIntegrity(), late])).toMatchObject(unchecked);
  // The next one does not ask: storage is known to be full.
  expect(await path.checkIntegrity({ verifyIndexes: false })).toMatchObject(unchecked);
  expect(audit).toHaveBeenCalledTimes(1);
  expect(path.storageFull).toBeInstanceOf(StoreQuotaError);
  expect(await ids(path, table)).toEqual([1]);
  await harness.close();
});

// The audit asks whether the space has failed as it copies who owns what, behind the writers'
// barrier. A step refused before that ends it; one refused after it changes nothing it still reads.
it.each([
  ["before the audit copies who owns what", false],
  ["as soon as the audit has copied it", true],
])("does not take what a refused step left half done for damage: %s", async (_when, copied) => {
  const { harness, session, table } = await opened();
  const { path, space } = harness;
  await insert(path, table, 1, 1, 10);
  const audit = space.audit.bind(space);
  const release = session.releaseData.bind(session);
  const found: unknown[] = [];
  space.audit = async (signal) => {
    // A writer beside the check (a flush, say) is refused at the end of a seal, giving back the
    // room its extent did not need.
    const builder = space.beginWrite("a flush").open(1_000_000);
    await builder.append([new Uint8Array(10_000)]);
    let refused: Promise<unknown> | null = null;
    const refuse = () => {
      session.releaseData = () => Promise.reject(refusal());
      refused = settled(builder.seal()).finally(() => (session.releaseData = release));
      return refused;
    };
    if (!copied) await refuse();
    else
      vi.spyOn(BoundedFreeSpaceMap.prototype, "copyRuns").mockImplementationOnce(function (
        this: BoundedFreeSpaceMap,
        target,
      ) {
        // The seal waits for the barrier the copy is made behind, and is the next to have it.
        void refuse();
        return this.copyRuns(target);
      });
    try {
      await audit(signal);
      found.push("nothing");
    } catch (error) {
      found.push(error);
      throw error;
    } finally {
      expect(refused).not.toBeNull();
      expect(path.storageFull).toBeInstanceOf(StoreQuotaError);
    }
  };
  const report = await path.checkIntegrity();
  expect(found).toEqual([copied ? "nothing" : expect.any(SpaceFailedError)]);
  expect(report).toMatchObject({ ok: true, storageOk: true, storageChecked: copied, issues: [] });
  const reopened = await harness.reopen();
  expect(await reopened.checkIntegrity()).toMatchObject({ ok: true, storageChecked: true });
  expect(await ids(reopened, table)).toEqual([1]);
  await harness.close();
});

it.each(["before the check", "for the first piece of its sort", "once its sort is written"])(
  "checks an index larger than its memory when space is refused %s",
  async (when) => {
    const small = vi
      .spyOn(WritePathImpl.prototype, "indexBuildBytes", "get")
      .mockReturnValue(4_096);
    const world = await opened();
    const { harness, table } = world;
    const { path, space } = harness;
    // Keys in no order, so the check has to sort them.
    const rows = Array.from({ length: 2_000 }, (_, k) => k);
    const keys = rows.map((k) => `k${String((k * 7_919) % 2_000).padStart(6, "0")}`);
    await autocommit(path, async (s) => {
      const columnIds = [path.catalog.table(table)?.columns[1]?.id ?? 0];
      const index = { tableId: table, name: "t_b", columnIds, unique: false };
      await s.changeCatalog({ kind: "createIndex", index: { ...index, role: "secondary" } });
    });
    await autocommit(path, (s) => s.table(table).insert(batch(ints(rows), texts(keys)), null));
    await path.quiesce();

    // The audit writes temporary data too; only the sort is meant here.
    space.audit = () => Promise.resolve();
    let pieces = 0;
    const beginWrite = space.beginWrite.bind(space);
    space.beginWrite = (label, options) => {
      if (label.startsWith("index build piece")) pieces += 1;
      return beginWrite(label, options);
    };
    const { session } = world;
    let writes = 0,
      refused = false,
      refuseAfter = Infinity;
    const writeData = session.writeData.bind(session);
    session.writeData = async (...write) => {
      if (refused) throw refusal();
      await writeData(...write);
      if (++writes === refuseAfter) space.refuse?.(refusal());
    };
    const check = async () => {
      pieces = writes = 0;
      const { storageChecked, ...report } = await path.checkIntegrity();
      expect(report).toMatchObject({ ok: true, storageOk: true, issues: [], checkedIndexes: 2 });
      return { storageChecked, pieces };
    };
    const roomy = await check();
    expect(roomy.storageChecked).toBe(true);
    expect(roomy.pieces).toBeGreaterThan(1);

    if (when === "once its sort is written") refuseAfter = writes;
    else refused = true;
    if (when === "before the check") space.refuse?.(refusal());
    const full = await check();
    expect(path.storageFull).toBeInstanceOf(StoreQuotaError);
    // Known to be full: no sort is even begun. Otherwise the check meets the refusal, and goes on.
    if (when === "before the check") expect(full).toEqual({ storageChecked: false, pieces: 0 });
    else expect(full.pieces).toBeGreaterThan(0);
    expect(await ids(path, table)).toEqual(rows);
    small.mockRestore();
    await harness.close();
  },
);

/** A relaxed commit of one row that is told at once, before it is stored. */
async function acknowledged(path: WritePathImpl, table: number) {
  const tx = await path.begin();
  const statement = tx.statement({ rules });
  await statement.table(table).insert(batch(ints([5]), texts(["x".repeat(5000)])), null);
  await statement.end();
  return tx.commit(null);
}

it.each(["before the close", "while it closes", "after the close"] as const)(
  "tells a relaxed receipt first asked %s that the close lost its commit",
  async (when) => {
    const { harness, disk, table } = await opened("relaxed");
    const { path } = harness;
    disk.fill();
    const receipt = await acknowledged(path, table);
    await expect.poll(() => path.storageFull).not.toBeNull();
    let told: Promise<Error | null> | undefined;
    if (when === "before the close") told = settled(receipt.durable);
    const closing = settled(harness.close());
    if (when === "while it closes") told = settled(receipt.durable);
    const lost = await closing;
    expect(lost).toBeInstanceOf(StoreQuotaError);
    told ??= settled(receipt.durable);
    const answer = await Promise.race([
      told,
      new Promise((resolve) => setTimeout(resolve, 2_000, "no answer")),
    ]);
    expect(answer).toBe(lost);
  },
);

it("says at close that a failed log lost relaxed commits", async () => {
  const { harness, session, table } = await opened("relaxed");
  const { path } = harness;
  session.appendLog = () => Promise.reject(new Error("I/O error"));
  await acknowledged(path, table);
  await expect.poll(() => path.failure).toBeInstanceOf(WritePathFailedError);
  expect(await settled(harness.close())).toBe(path.failure);
});
