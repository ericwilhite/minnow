/**
 * The root-slot reads that decide whether an import published stay inside the memory cap, even
 * when finite work has taken every byte the reopen could use (#71 r8 review P2, the reviewer's
 * root-read-budget scenario).
 *
 * Law (memory/README.md "Holder inventory", GOVERNOR-WAIT-POLICY): every byte the owner reads is
 * funded by a grant. The publication check is admitted for the larger stored slot once the old
 * path closes, and grown to the new root's size before that root is published; so each slot read
 * fits in what the import itself holds, whatever else holds the rest of the cap.
 *
 * One root holds 1,153 tables, so it is large: the snapshot's, or the old database's. The
 * publish's acknowledgement is lost after a durable write and the caller cancels at that moment;
 * the reopen then finds the governor full and is refused, and the slots are read to decide the
 * answer: published (53200).
 */
import { IDBFactory } from "fake-indexeddb";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { Governor, type AdmitOptions, type Grant } from "../memory/governor.js";
import { createLowerer } from "../lower/create.js";
import { ProtocolClient } from "../owner/client.js";
import { openNativeOwnerEngine } from "../owner/native.js";
import { OwnerServer } from "../owner/server.js";
import { openIndexedDb } from "../storage/idb-like.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { SimLocks } from "../storage/sim-disk.js";
import { backendFor, freshRows, openOwner, outcome, seedOld } from "./import-outcome-support.js";
import { snapshotOwner } from "./snapshot-owner-support.js";

const M = 2 ** 20;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

const archives = new Map<boolean, Uint8Array>();
/** A snapshot of `t` (1), with 1,152 more tables when `large` (a large root). */
async function snapshot(large: boolean): Promise<Uint8Array> {
  const known = archives.get(large);
  if (known !== undefined) return known;
  const db = await snapshotOwner("OPFS", "source");
  const client = await db.current.connect();
  await client.query("create table t(v integer)");
  await client.query("insert into t values(1)");
  if (large)
    for (let i = 0; i < 1152; i++) await client.query(`create table more_${String(i)}(id int)`);
  const archive = await client.exportSnapshot();
  archives.set(large, archive);
  await db.close();
  return archive;
}

afterEach(() => vi.restoreAllMocks());

interface Read {
  readonly bytes: number;
  /** What the cap leaves free, and what is held beside the competing finite grant. */
  readonly free: number;
  readonly besideFiller: number;
}

// Either root may be the large one: the snapshot's (read once it is published) or the old
// database's (the slot the publish leaves beside it).
for (const store of ["OPFS", "IndexedDB"] as const)
  for (const large of ["the snapshot", "the old database"] as const)
    it(`funds the slot reads that decide publication, inside the cap (${store}, ${large} large)`, async () => {
      const bytes = await snapshot(large === "the snapshot");
      const stop = new AbortController();
      const reason = new Error("the caller cancelled");
      const factory = new IDBFactory();
      const backend =
        store === "IndexedDB"
          ? createIndexedDbBackend({
              name: "target",
              locks: new SimLocks(),
              database: () => openIndexedDb(factory, "target"),
            })
          : createOpfsBackend({
              name: "target",
              directory: new MemoryOpfs().root,
              locks: new SimLocks(),
            });
      const reads: Read[] = [];
      // Changed inside callbacks the compiler cannot follow.
      const seen: {
        pressure: boolean;
        armed: boolean;
        published: boolean;
        cancelled: boolean;
        governor?: Governor;
        filler?: Grant | undefined;
        more?: Grant | undefined;
      } = { pressure: false, armed: false, published: false, cancelled: false };
      const realOpen = backend.open.bind(backend);
      // The publish is durable, then its acknowledgement is lost as the caller cancels.
      backend.open = async (...args: Parameters<typeof backend.open>) => {
        const session = await realOpen(...args);
        return new Proxy(session, {
          get(target, key) {
            if (key === "publish")
              return async (root: Uint8Array) => {
                await target.publish(root);
                if (!seen.armed) return;
                seen.published = true;
                // Finite work takes every byte left, from the moment the root is durable: the
                // slot reads that decide the outcome, and the reopen, find no room.
                const g = seen.governor;
                if (g !== undefined) {
                  const [filler] = await g.admitGroup({
                    label: "finite",
                    includesProgress: true,
                    grants: [
                      { label: "filler", minimumBytes: g.capBytes - g.usedBytes, spillable: false },
                    ],
                  });
                  seen.filler = filler;
                  seen.pressure = true;
                }
                seen.cancelled = true;
                stop.abort(reason);
                for (let i = 0; i < 8; i++) await turn();
                throw new Error("the publish's acknowledgement was lost");
              };
            if (key === "readRootSlot" && target.readRootSlot !== undefined) {
              const read = target.readRootSlot.bind(target);
              return async (slot: 0 | 1) => {
                const raw = await read(slot);
                const g = seen.governor;
                if (seen.pressure && g !== undefined)
                  reads.push({
                    bytes: raw?.byteLength ?? 0,
                    free: g.capBytes - g.usedBytes,
                    besideFiller: g.usedBytes - (seen.filler?.held ?? 0),
                  });
                return raw;
              };
            }
            const value: unknown = Reflect.get(target, key, target);
            return typeof value === "function"
              ? (value as (...a: unknown[]) => unknown).bind(target)
              : value;
          },
        });
      };
      const open = async (capMiB: number) => {
        const g = new Governor(capMiB * M);
        const lease = await backend.acquire();
        const engine = await openNativeOwnerEngine({
          backend,
          lease,
          governor: g,
          planner: createLowerer(),
        });
        // Advance no owner time: this tests cancellation at publication, not abandonment.
        const now = Date.now();
        const server = new OwnerServer(engine, {
          ownerId: "root-read-budget",
          epoch: lease.epoch,
          build: "test",
          abandonedStreamMs: 150_000,
          now: () => now,
        });
        const pair = new MessageChannel();
        const client = new ProtocolClient();
        server.accept(pair.port1);
        await client.connect(pair.port2);
        return {
          g,
          client,
          close: async () => {
            client.close();
            const end = server.quiesce("closing");
            await end.drained;
            end.finish();
            await engine.close();
            pair.port1.close();
            pair.port2.close();
            await lease.release();
            expect(g.usedBytes).toBe(0);
          },
        };
      };
      const first = await open(64);
      await first.client.query("create table t(v integer)");
      await first.client.query("insert into t values(-1)");
      // A large old root: the old database is itself an imported large snapshot (its catalog is
      // in its root; tables created over the protocol stay in the log until a checkpoint).
      if (large === "the old database") await first.client.importSnapshot(await snapshot(true));
      await first.close();

      const target = await open(64);
      seen.governor = target.g;
      const g = target.g;
      const admit = g.admit.bind(g);
      let fitsAtEntry = true;
      // After the publish, finite work holds every byte left, so the reopen cannot fit.
      g.admit = async (options: AdmitOptions) => {
        if (!seen.published || options.label !== "native owner startup") return admit(options);
        // And what the load released since: the reopen cannot fit.
        const left = g.capBytes - g.usedBytes;
        if (left > 0) {
          const [more] = await g.admitGroup({
            label: "finite",
            includesProgress: true,
            grants: [{ label: "filler", minimumBytes: left, spillable: false }],
          });
          seen.more = more;
        }
        fitsAtEntry = g.canAdmitNow(options.minimumBytes, false);
        return admit(options);
      };
      seen.armed = true;
      const outcome = await target.client.importSnapshot(bytes, { signal: stop.signal }).then(
        () => "ok" as const,
        (error: unknown) => error,
      );
      seen.armed = false;
      seen.pressure = false;
      seen.filler?.close();
      seen.more?.close();
      await target.close();
      const fresh = await open(64);
      const rows = (await fresh.client.query("select v from t")).rows();
      await fresh.close();

      expect(seen.cancelled && seen.published, "cancelled as it published").toBe(true);
      expect(fitsAtEntry, "the reopen found the governor full").toBe(false);
      expect(rows, "the snapshot is the database").toEqual([[1]]);
      expect((outcome as { sqlState?: string }).sqlState).toBe("53200");
      expect((outcome as Error).message).toMatch(/published/);
      // Until a slot shows the new root (#71 r10 review P2: one is enough).
      expect(reads.length, "a slot read under pressure").toBeGreaterThan(0);
      // Each read fits in what is held beside the finite grant: the import funded it.
      for (const read of reads)
        expect(read.bytes, JSON.stringify(read)).toBeLessThanOrEqual(read.free + read.besideFiller);
    }, 180_000);

// SNAPSHOT_BUSY_FINISH_SWEPT_AS_ABANDONED: at the fixture's 150 s cutoff the sweep currently
// answers AbortError ("Snapshot transport closed") and keeps row -1. It should reclaim only an
// idle transport: Finish is still running, so import should succeed and replace -1 with 1.
async function finishAtCutoff() {
  const backend = backendFor("IndexedDB");
  const bytes = await snapshot(false);
  await seedOld(backend);
  let now = Date.now();
  const target = await openOwner(backend, 64, () => now);
  const admit = target.g.admit.bind(target.g);
  let checks = 0;
  vi.spyOn(target.g, "admit").mockImplementation((options) => {
    // The second reservation is in beforePublish, while Finish is still in flight.
    if (options.label === "snapshot publication check" && ++checks === 2) {
      now += 150_000;
      vi.advanceTimersByTime(75_000); // the sweep runs at half the cutoff
    }
    return admit(options);
  });
  vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
  const result = await outcome(target.client.importSnapshot(bytes))
    .finally(() => target.close())
    .finally(() => vi.useRealTimers());
  const rows = await freshRows(backend, 64);
  expect(checks, "the sweep ran in beforePublish").toBe(2);
  if (result !== "ok")
    expect(result).toMatchObject({ name: "AbortError", message: "Snapshot transport closed" });
  expect(rows).toEqual([[result === "ok" ? 1 : -1]]);
  return result;
}

describe("an active IndexedDB Finish at 150 seconds", () => {
  let result: Awaited<ReturnType<typeof finishAtCutoff>>;
  beforeAll(async () => {
    result = await finishAtCutoff();
  });
  afterAll(() => vi.useRealTimers()); // also runs if the import or its cleanup never settles
  it.fails("publishes instead of abandoning Finish", () => expect(result).toBe("ok"));
});
