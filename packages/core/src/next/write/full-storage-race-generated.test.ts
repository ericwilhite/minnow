/**
 * A flush whose data write is refused space at a random moment of a large commit beside it: between
 * two of the commit's log parts, or some microtasks after its last one, before the engine answers.
 *
 * Law (access/write-path.ts "Full storage"; docs, storage, "When storage is full"):
 * - `StoreQuotaError` from a commit means that none of it was stored: its rows are not read, not
 *   now and not after a reopen. The disk may have met other work's write, not the commit's.
 * - A commit that resolved, and in strict mode whose receipt did, is there after a power loss. A
 *   relaxed one may be lost whole by a power loss, or by a close that says so.
 * - Reads go on, and with room again `probeStorage` stores what was acknowledged.
 */
import { afterAll, expect, it, vi } from "vitest";
import { FULL_STORAGE_RACE_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { WritePathClosedError, WritePathFailedError } from "../access/write-path.js";
import { quotaRefusal } from "../storage-errors.js";
import { StoreQuotaError, type StoreSession } from "../storage/contract.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { QuotaDisk } from "../storage/quota-disk.test-support.js";
import { SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";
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

vi.setConfig({ testTimeout: 120_000 });
const SEEDS = seedsFor(
  "next-full-storage-race-generated",
  Array.from({ length: 64 }, (_, k) => 1 + k),
);
const reach = createReach("next-full-storage-race-generated", FULL_STORAGE_RACE_REACH);
afterAll(() => {
  reach.assertReached();
});

const pause = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

const insert = (path: WritePathImpl, table: number, ids: readonly number[], size: number) =>
  path.durability === "strict"
    ? autocommit(path, (s) => s.table(table).insert(rows(ids, size), null))
    : acknowledged(path, table, ids, size);
const rows = (ids: readonly number[], size: number) =>
  batch(ints([...ids]), texts(ids.map((id) => String(id % 10).repeat(size))));

/** As a relaxed client sees it: answered once the commit is in the log, not once it is stored. */
async function acknowledged(
  path: WritePathImpl,
  table: number,
  ids: readonly number[],
  size: number,
): Promise<void> {
  const transaction = await path.begin();
  const statement = transaction.statement({ rules });
  try {
    await statement.table(table).insert(rows(ids, size), null);
    await statement.end();
  } catch (error) {
    statement.rollback();
    transaction.rollback();
    throw error;
  }
  const receipt = await transaction.commit(null);
  receipt.durable.catch(() => undefined);
}

for (const seed of SEEDS)
  it(`answers a large commit truly while a flush meets the full disk (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (below: number) => Math.floor(random() * below);
    const store = random() < 0.75 ? "OPFS" : "IndexedDB";
    const durability = random() < 0.65 ? "strict" : "relaxed";
    reach.reach(store);
    reach.reach(durability);
    const disk = new QuotaDisk({
      seed,
      tear: store === "OPFS" && seed % 2 === 0,
      refusal: () => new StoreQuotaError("The disk refused a write"),
    });
    const plain = new Harness(durability, "sim", undefined, disk, { merges: { mode: "off" } });
    const harness =
      store === "OPFS"
        ? plain
        : Object.assign(plain, {
            backend: createIndexedDbBackend({
              name: "db",
              locks: new SimLocks(),
              database: () => simIndexedDb(disk),
            }),
          });
    let session!: StoreSession;
    const open = harness.backend.open.bind(harness.backend);
    harness.backend.open = async (lease) => (session = await open(lease));
    let path = await harness.open();
    const tables: number[] = [];
    for (const name of ["t", "u"])
      await autocommit(path, async (s) => {
        const columns = [column("id", INT, false), column("b", TEXT)];
        const made = await s.changeCatalog({
          kind: "createTable",
          table: tableInput(name, columns),
        });
        tables.push(made.id ?? 0);
      });
    const [t = 0, u = 0] = tables;
    const ids = async (table: number) => {
      const view = path.pin();
      try {
        return (await rowsOf(view, table)).map((row) => Number(row[0])).sort((a, b) => a - b);
      } finally {
        view.release();
      }
    };
    // The large commit's shape, and how many log appends it takes.
    const count = 1 + int(40);
    const size = Math.ceil((550_000 + int(random() < 0.5 ? 400_000 : 3_000_000)) / count);
    const span = (first: number) => Array.from({ length: count }, (_, k) => first + k);
    const append = session.appendLog.bind(session);
    let parts = 0;
    session.appendLog = async (bytes) => {
      parts++;
      return append(bytes);
    };
    await insert(path, t, span(0), size);
    await path.flush();
    await path.quiesce();
    session.appendLog = append;
    const expected = { t: span(0), u: [] as number[] };

    // The other writer: a flush of `u`, held at one of its data writes.
    for (let k = int(3); k >= 0; k--) {
      const some = Array.from({ length: 1 + int(50) }, (_, id) => expected.u.length + id);
      await insert(path, u, some, 1 + int(300));
      expected.u.push(...some);
    }
    let held!: () => void;
    let released!: () => void;
    const holding = new Promise<void>((resolve) => (held = resolve));
    const release = new Promise<void>((resolve) => (released = resolve));
    const write = session.writeData.bind(session);
    session.writeData = async (offset, bytes, options) => {
      held();
      await release;
      await write(offset, bytes, options);
    };
    const flushed = path.flush().catch((error: unknown) => {
      expect(quotaRefusal(error) ?? (path.closed ? null : error), String(error)).toBe(
        quotaRefusal(error),
      );
    });
    await Promise.race([holding, flushed]);

    const at = random() < 0.7 ? parts - 1 : int(parts);
    const microtasks = int(20);
    const turns = store === "IndexedDB" ? int(4) : 0;
    const close = random() < 0.15;
    /** The close that cut the commit off, once it began. */
    const closing: Array<Promise<unknown>> = [];
    let seen = 0;
    let answered = false;
    disk.onRefuse = (file) => {
      if (file === "log") return;
      reach.reach(
        answered
          ? "a flush refused after a commit's answer"
          : seen >= parts
            ? "a flush refused between a commit's last log part and its answer"
            : "a flush refused between a commit's log parts",
      );
    };
    session.appendLog = async (bytes) => {
      const end = await append(bytes);
      if (seen++ !== at) return end;
      if (close) {
        closing.push(path.close().catch((thrown: unknown) => thrown));
        reach.reach("closed before a commit's answer");
      } else disk.fill();
      released();
      // How long the log's own answer takes next to the other write's.
      for (let k = 0; k < turns; k++) await pause(0);
      for (let k = 0; k < microtasks; k++) await Promise.resolve();
      return end;
    };
    const error = await insert(path, t, span(1_000), size).then(
      () => null,
      (thrown: unknown) => thrown,
    );
    answered = true;
    released();
    const told = `${store}, ${durability}, part ${String(at + 1)}/${String(parts)}, ${String(microtasks)} microtasks: ${String(error)}`;
    if (error === null) {
      expected.t.push(...span(1_000));
      reach.reach("large commit stored");
    } else {
      // Closed between two parts, it says only that the outcome is unknown.
      const closed = error instanceof WritePathClosedError || error instanceof WritePathFailedError;
      expect(error instanceof StoreQuotaError || (close && closed), told).toBe(true);
      reach.reach("large commit refused");
    }
    await flushed;
    await Promise.all(closing);
    if (closing.length === 0) {
      expect(path.failure, told).toBeNull();
      expect(await ids(t), told).toEqual(expected.t);
      expect(await ids(u), told).toEqual(expected.u);
      if (path.storageFull !== null && random() < 0.4) {
        disk.free();
        await path.probeStorage();
        reach.reach("room again without reopen");
        // Now also the relaxed ones are stored.
        expect(await ids(t), `${told}, with room`).toEqual(expected.t);
      } else if (durability === "relaxed") {
        await harness.close().catch(() => undefined);
        disk.free();
        path = await harness.open();
        const found = await ids(t);
        // Lost whole or kept whole; and one that was refused is never there.
        expect([span(0), expected.t].map(String), `${told}, reopened`).toContain(String(found));
        await harness.close();
        return;
      }
    }
    reach.reach("power loss");
    if (closing.length === 0) disk.powerLoss();
    await harness.close().catch(() => undefined);
    disk.free();
    path = await harness.open();
    expect(await ids(t), `${told}, reopened`).toEqual(expected.t);
    expect(await ids(u), `${told}, reopened`).toEqual(expected.u);
    await harness.close();
  });
