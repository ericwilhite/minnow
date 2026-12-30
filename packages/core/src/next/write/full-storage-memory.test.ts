/**
 * The memory of a write path that full storage stopped.
 *
 * Law (docs, storage, "When storage is full", and engine/memory: a statement finishes, or is
 * refused with 53200): the stopped path writes nothing before a reopen, so it keeps only what the
 * reopen or a read needs, and says so (`permanentBytes`). A request that fits beside that is served;
 * one that does not is refused at once, as transient, since it fits again once there is room.
 */
import { expect, it, vi } from "vitest";
import { MemoryAdmissionError, type Governor } from "../memory/governor.js";
import { StoreQuotaError, type StoreSession } from "../storage/contract.js";
import { QuotaDisk } from "../storage/quota-disk.test-support.js";
import type { WritePathImpl } from "./engine.js";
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

vi.setConfig({ testTimeout: 60_000 });

const MIB = 1024 * 1024;
const refusal = () => new StoreQuotaError("The disk refused a write");

async function opened(durability: "strict" | "relaxed") {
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
  await path.quiesce();
  return world;
}

/** Text no codec shortens below a third of the disk it would take. */
function noise(length: number): string {
  let state = length | 1;
  const out: string[] = [];
  for (let at = 0; at < length; at += 6) {
    state = Math.imul(state ^ (state >>> 15), 0x2c1b3c6d) + 0x9e3779b9;
    out.push((state >>> 0).toString(36).padStart(7, "0").slice(-6));
  }
  return out.join("").slice(0, length);
}

/** One row of `bytes`; returns once its caller would hear of the commit. */
async function insert(path: WritePathImpl, table: number, id: number, bytes: number) {
  const tx = await path.begin();
  const statement = tx.statement({ rules });
  await statement.table(table).insert(batch(ints([id]), texts([noise(bytes)])), null);
  await statement.end();
  const receipt = await tx.commit(null);
  if (path.durability === "strict") await receipt.durable;
}

/** Rows until storage refuses one; their ids. The disk is full from the start. */
async function fillUp(world: Awaited<ReturnType<typeof opened>>, rows: number, bytes: number) {
  const { harness, disk, table } = world;
  const ids: number[] = [];
  for (let id = 1; id <= rows; id++) {
    await insert(harness.path, table, id, bytes);
    ids.push(id);
  }
  disk.fill();
  while (harness.path.storageFull === null) {
    const id = ids.length + 1;
    const error = await insert(harness.path, table, id, bytes).then(
      () => null,
      (thrown: unknown) => thrown,
    );
    if (error === null) ids.push(id);
    else expect(error).toBeInstanceOf(StoreQuotaError);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  return ids;
}

/** What is held beyond the lifetime holdings and the pages a request may evict. */
const beyond = (governor: Governor) =>
  governor.usedBytes - governor.permanentBytes - governor.evictableCacheBytes;

it.each(["strict", "relaxed"] as const)(
  "keeps nothing it does not report (%s)",
  async (durability) => {
    const world = await opened(durability);
    const { harness, table } = world;
    const { governor } = harness;
    const ids = await fillUp(world, 14, 500_000);
    await expect.poll(() => beyond(governor)).toBeLessThan(64 * 1024);
    // The rows stay, as part of what is reported.
    expect(governor.permanentBytes).toBeGreaterThan(14 * 500_000);
    const view = harness.path.pin();
    expect((await rowsOf(view, table)).map(([id]) => id)).toEqual(ids);
    view.release();
    world.disk.free();
    await harness.close();
  },
);

it("gives back what it kept for its next commits when only its log was still working", async () => {
  const { harness, session, table } = await opened("relaxed");
  const append = session.appendLog.bind(session);
  let refuse: () => void = () => undefined;
  session.appendLog = () =>
    new Promise(
      (_, reject) =>
        (refuse = () => {
          reject(refusal());
        }),
    );
  await insert(harness.path, table, 1, 500_000);
  // The insert is long over, and nothing else runs: no other step would think of the memory.
  await new Promise((resolve) => setTimeout(resolve, 100));
  expect(harness.path.storageFull).toBeNull();
  refuse();
  await expect.poll(() => beyond(harness.governor)).toBeLessThan(64 * 1024);
  expect(harness.path.storageFull).toBeInstanceOf(StoreQuotaError);
  session.appendLog = append;
  await harness.path.probeStorage();
  await harness.close();
});

it("refuses at once, as transient, what fits only without the rows it keeps", async () => {
  const world = await opened("relaxed");
  const { harness, disk } = world;
  const { governor } = harness;
  const capacity = governor.capBytes - governor.reserveBytes;
  for (let id = 1; id <= 14; id++) await insert(harness.path, world.table, id, 500_000);
  await harness.path.quiesce();
  disk.fill();
  const request = { label: "a query", minimumBytes: capacity - 5 * MIB, spillable: false };
  const holder = await governor.admit({
    label: "another query",
    minimumBytes: capacity - 40 * MIB,
    spillable: false,
  });
  const waiting = governor.admit(request).then(
    (grant) => grant,
    (error: unknown) => error,
  );
  // It has the idle writer store its rows, which would free them; the disk refuses that.
  await expect.poll(() => harness.path.storageFull).toBeInstanceOf(StoreQuotaError);
  expect(await waiting).toBeInstanceOf(MemoryAdmissionError);
  holder.close();
  const late = await governor.admit(request).catch((error: unknown) => error);
  for (const error of [await waiting, late])
    expect(error).toMatchObject({ sqlState: "53200", overCap: false });
  expect(String(late)).toMatch(/full browser storage/);
  // One that fits beside the rows is served.
  const grant = await governor.admit({ ...request, minimumBytes: capacity - 40 * MIB });
  grant.close();
  // With room the path is replaced, and the same request is served.
  disk.free();
  await harness.path.probeStorage();
  await harness.reopen();
  await harness.path.flush();
  const served = await governor.admit(request);
  served.close();
  await harness.close();
});

it("keeps the memory that storing what a recycle held back takes", async () => {
  const { harness, session, disk } = await opened("relaxed");
  const { path } = harness;
  const sequence = { name: "s", start: 1n, increment: 1n, min: 1n, max: 1n << 40n };
  await autocommit(path, (s) =>
    s.changeCatalog({
      kind: "createSequence",
      sequence: { ...sequence, cycle: false, ownedBy: null },
    }),
  );
  await path.quiesce();
  const draw = async (from: WritePathImpl) => {
    const out = { repr: "int64" as const, values: new BigInt64Array(1_000) };
    await from.sequences.next(1, out.values.length, out, 0);
    return out.values.at(-1) ?? 0n;
  };
  const reset = session.resetLog.bind(session);
  const publish = session.publish.bind(session);
  let given = 0n;
  session.publish = async (root) => {
    // Each is a commit of its own that the recycle holds back, framed once the new log starts.
    for (let k = 0; k < 1_500; k++) given = await draw(path);
    await publish(root);
  };
  session.resetLog = () => Promise.reject(refusal());
  await path.recycleLog().catch(() => undefined);
  expect(path.storageFull).toBeInstanceOf(StoreQuotaError);
  expect(path.unsavedCommits).not.toBeNull();
  // The rest went back: the commit account alone held 6 MiB.
  await expect.poll(() => beyond(harness.governor)).toBeLessThan(1 * MIB);
  session.resetLog = reset;
  session.publish = publish;
  await path.probeStorage();
  expect(path.unsavedCommits).toBeNull();
  await harness.close();
  disk.powerLoss();
  expect(await draw(await harness.open())).toBeGreaterThan(given);
  await harness.close();
});
