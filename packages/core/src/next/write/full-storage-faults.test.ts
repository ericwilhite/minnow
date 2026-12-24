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
import { StoreQuotaError, type StoreSession } from "../storage/contract.js";
import { QuotaDisk } from "../storage/quota-disk.test-support.js";
import { WritePathClosedError, WritePathFailedError } from "../access/write-path.js";
import type { WritePathImpl } from "./engine.js";
import { LogAppender } from "./log.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rowsOf,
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
async function opened(durability: "strict" | "relaxed" = "strict") {
  const disk = new QuotaDisk({ refusal });
  const harness = new Harness(durability, "sim", undefined, disk, { merges: { mode: "off" } });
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

it("gives back what it wrote to see whether there is room", async () => {
  for (const room of [Infinity, 700_000]) {
    const { harness, session, disk } = await opened();
    harness.space.refuse?.(refusal());
    const before = await session.dataLength();
    if (room !== Infinity) disk.fill(room);
    const write = session.writeData.bind(session);
    let probed = 0;
    session.writeData = async (offset, bytes) => {
      if (offset >= before) probed++;
      await write(offset, bytes);
    };
    const error = await settled(harness.path.probeStorage());
    if (room === Infinity) expect(error).toBeNull();
    else expect(error).toBeInstanceOf(StoreQuotaError);
    expect(probed, "it wrote past the end").toBeGreaterThan(0);
    expect(await session.dataLength(), `room ${String(room)}`).toBeLessThan(before + 4096);
    disk.free();
    await harness.close();
  }
});

/** Faults of a log recycle after which a reopen reads the new incarnation, or may. */
const recycleFaults = {
  "the root was written, then its publish reported an error": "publish",
  "work after the root was written was refused space": "after",
  "the root itself was refused": "refused",
  "the log's reset failed": "reset",
  "the log's reset was refused space": "reset refused",
} as const;

for (const durability of ["strict", "relaxed"] as const)
  for (const [name, fault] of Object.entries(recycleFaults))
    it(`never repeats a sequence value (${durability}, ${name})`, async () => {
      const { harness, session, disk, table } = await opened(durability);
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
        if (fault === "reset refused") throw refusal();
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
        await path.probeStorage();
      }
      await harness.close().catch(() => undefined);
      disk.powerLoss();
      const reopened = await harness.open();
      const after = await draw(reopened, 5);
      expect(after.filter((value) => given.includes(value))).toEqual([]);
      expect(await ids(reopened, table)).toEqual([1, 2]);
      await harness.close();
    });

it("does not call refused room for an audit damage", async () => {
  const { harness, table } = await opened();
  const { path } = harness;
  await insert(path, table, 1, 1, 10);
  harness.space.audit = () => Promise.reject(refusal());
  expect(await path.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
  expect(path.storageFull).toBeInstanceOf(StoreQuotaError);
  expect(await ids(path, table)).toEqual([1]);
  await harness.close();
});
