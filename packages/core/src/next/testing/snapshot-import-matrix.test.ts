/**
 * An import cancelled at every step, at four caps, through the real owner protocol (#71 r7
 * review's matrix). The cancel is delivered to the `OwnerServer` before the step goes on, so the
 * server, not the client, sees it.
 *
 * Law (lead ruling 2026-11-29; next/README.md "Import replaces the target"; storage/contract.ts
 * `publish`): publication is atomic, and what recovery reads decides it, not the publish call's
 * acknowledgement.
 * - A publish attempted and refused, not cancelled: `ImportNotPublishedError` with the store's
 *   fault as its cause, the old data (lead ruling 2026-12-01).
 * - Before publication: the caller's own abort reason, the old data, and no wait on memory; a
 *   publish that fails as it is cancelled is the caller's reason too (#71 r8 P2). When the owner
 *   stepped down, the next call on that connection is `OwnerUnreachableError`.
 * - After publication: success when the reopen fits; otherwise `ImportPublishedError`
 *   (40003), at once, never a wait on an independent holder. A fresh open sees the new
 *   data.
 * - When the store cannot say which (the read deciding it fails): `ImportOutcomeUnknownError`
 *   (40003) with that error as its cause, never the caller's reason (#71 r8 P1). One readable slot
 *   holding the newer root says so, whatever the other does (#71 r10 review P2): here the new root
 *   lands in slot 1, so a failing slot 0 is published, a failing slot 1 unknown.
 * - An I/O error during an ordinary reopen stays that I/O error, cancelled or not.
 * - Every governor drains to zero.
 *
 * Both native backends: OPFS (over MemoryOpfs) and IndexedDB (over fake-indexeddb).
 *
 * The steps: before the input; the import's admission; the sweep (memory free, or then pressure at
 * the startup, or the sweep itself failing, not cancelled); the spool's write; a load data write;
 * the load; the first root read failing; the publish (ack returned, ack lost with or without room
 * to reopen, refused as it is cancelled or not); cleanup after publication; the reopen's startup
 * and owner minimum under pressure; a root-slot read failing during the reopen (cancelled or not);
 * the read deciding a lost publication failing (either slot).
 */
import { afterEach, expect, it, vi } from "vitest";
import type { Grant } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { openOwner } from "../owner/native-boot.js";
import { ScratchSpillService } from "../spill/scratch-spill.js";
import { IDBFactory } from "fake-indexeddb";
import { openIndexedDb } from "../storage/idb-like.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { openBackendSession, registerAccountingOpener } from "../storage/session-accounting.js";
import { SimLocks } from "../storage/sim-disk.js";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { snapshotOwner } from "./snapshot-owner-support.js";

const M = 2 ** 20;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
const STAGES = [
  "control",
  "before the input",
  "the sweep",
  "the sweep, then pressure",
  "the sweep fails, not cancelled",
  "the load",
  "the publish",
  "the publish's ack is lost",
  "the startup waits",
  "the owner minimum waits",
  "a root read fails",
  "a root read fails, not cancelled",
  // #71 r8 review.
  "the import's admission",
  "the spool's write",
  "a load data write",
  "the first root read fails",
  "the publish fails as it is cancelled",
  "the publish fails, not cancelled",
  "the publish's ack is lost, room to reopen",
  "cleanup after publication",
  "the deciding read fails (slot 0)",
  "the deciding read fails (slot 1)",
] as const;

let archive: Uint8Array | undefined;
async function source(): Promise<Uint8Array> {
  if (archive !== undefined) return archive;
  const db = await snapshotOwner("OPFS", "source");
  const connection = await db.current.connect();
  await connection.query("CREATE TABLE t (v INTEGER)");
  await connection.query("INSERT INTO t VALUES (1)");
  archive = await connection.exportSnapshot();
  await db.close();
  return archive;
}

afterEach(() => {
  vi.restoreAllMocks();
});

for (const store of ["OPFS", "IndexedDB"] as const)
  for (const cap of [22, 23, 26, 64])
    for (const stage of STAGES)
      it(`${store}, ${String(cap)} MiB, ${stage}`, async () => {
        const bytes = await source(),
          stop = new AbortController(),
          reason = new Error("caller reason");
        const factory = new IDBFactory();
        const realBackend =
          store === "OPFS"
            ? createOpfsBackend({
                name: "target",
                directory: new MemoryOpfs().root,
                locks: new SimLocks(),
              })
            : createIndexedDbBackend({
                name: "target",
                locks: new SimLocks(),
                database: () => openIndexedDb(factory, "target"),
              });
        // Set from the publish proxy (a state object: closures' writes are not narrowed away).
        const seen = { published: false };
        let armed = false,
          cancelled = false,
          faulted = false;
        // The cancel reaches the server before the step goes on.
        const abort = async () => {
          cancelled = true;
          stop.abort(reason);
          for (let i = 0; i < 8; i++) await turn();
        };
        const ioStage =
          stage === "a root read fails" || stage === "a root read fails, not cancelled";
        const deciding = stage.startsWith("the deciding read fails");
        const ackLost =
          stage === "the publish's ack is lost" ||
          stage === "the publish's ack is lost, room to reopen" ||
          deciding;
        const wrapSession = (session: Awaited<ReturnType<typeof realBackend.open>>) =>
          new Proxy(session, {
            get(target, key) {
              if (key === "publish")
                return async (root: Uint8Array) => {
                  if (armed && stage === "the publish fails as it is cancelled") {
                    await abort();
                    throw new Error("write stopped before commit");
                  }
                  if (armed && stage === "the publish fails, not cancelled")
                    throw new Error("write stopped before commit");
                  await target.publish(root);
                  if (!armed) return;
                  seen.published = true;
                  if (stage === "the publish" || ackLost) {
                    await abort();
                    if (ackLost) throw new Error("publication acknowledgement lost");
                  }
                };
              if (key === "writeData")
                return async (...args: unknown[]) => {
                  await (target.writeData as (...a: unknown[]) => Promise<unknown>)(...args);
                  if (armed && stage === "a load data write" && !cancelled) await abort();
                };
              if (key === "readRootSlot" && target.readRootSlot !== undefined) {
                const read = target.readRootSlot.bind(target);
                return async (slot: 0 | 1) => {
                  if (
                    armed &&
                    !faulted &&
                    (stage === "the first root read fails" || (seen.published && deciding))
                  ) {
                    if (
                      stage === "the first root read fails" ||
                      stage.endsWith(`(slot ${String(slot)})`)
                    ) {
                      faulted = true;
                      throw new Error("injected root read I/O failure");
                    }
                    return read(slot);
                  }
                  if (armed && seen.published && ioStage && !faulted) {
                    faulted = true;
                    if (stage === "a root read fails") await abort();
                    throw new Error("injected root read I/O failure");
                  }
                  return read(slot);
                };
              }
              const value: unknown = Reflect.get(target, key, target);
              return typeof value === "function"
                ? (value as (...args: unknown[]) => unknown).bind(target)
                : value;
            },
          });
        const backend: typeof realBackend = {
          fence: realBackend.fence,
          acquire: (options) => realBackend.acquire(options),
          open: async (lease) => wrapSession(await realBackend.open(lease)),
          scratch: (lease) => {
            const inner = realBackend.scratch(lease);
            if (inner === null) return null;
            return new Proxy(inner, {
              get(target, key) {
                if (key === "write")
                  return async (...args: unknown[]) => {
                    await (target.write as (...a: unknown[]) => Promise<unknown>)(...args);
                    if (armed && !cancelled && stage === "the spool's write") await abort();
                  };
                const value: unknown = Reflect.get(target, key, target);
                return typeof value === "function"
                  ? (value as (...a: unknown[]) => unknown).bind(target)
                  : value;
              },
            });
          },
        };
        registerAccountingOpener(backend, async (lease, accounting) =>
          wrapSession(await openBackendSession(realBackend, lease, accounting)),
        );
        async function open(capMiB: number) {
          const owner = await openOwner({ backend, memoryLimitBytes: capMiB * M });
          owner.onReopenDue(() => undefined);
          const pair = new MessageChannel(),
            client = new ProtocolClient();
          owner.accept(pair.port1);
          await client.connect(pair.port2);
          const extra: Array<{ client: ProtocolClient; pair: MessageChannel }> = [];
          return {
            governor: owner.governor,
            client,
            /** What a new connection to this owner reads (the unchanged incarnation, if it serves). */
            async read(sql: string): Promise<unknown> {
              const more = new MessageChannel(),
                reader = new ProtocolClient();
              extra.push({ client: reader, pair: more });
              owner.accept(more.port1);
              await reader.connect(more.port2);
              return (await reader.query(sql)).rows();
            },
            async close() {
              for (const { client: reader, pair: more } of extra) {
                reader.close();
                more.port1.close();
                more.port2.close();
              }
              client.close();
              try {
                await owner.close();
              } finally {
                pair.port1.close();
                pair.port2.close();
              }
              expect(owner.governor.usedBytes, "the owner drains to zero").toBe(0);
            },
          };
        }
        const first = await open(64);
        await first.client.query("CREATE TABLE t (v INTEGER)");
        await first.client.query("INSERT INTO t VALUES (-1)");
        await first.close();
        const target = await open(cap),
          g = target.governor;
        // eslint-disable-next-line @typescript-eslint/unbound-method -- Explicit .call(this) below.
        const sweep = ScratchSpillService.prototype.sweep;
        vi.spyOn(ScratchSpillService.prototype, "sweep")
          .mockImplementationOnce(async function (this: ScratchSpillService) {
            if (stage === "the sweep" || stage === "the sweep, then pressure") await abort();
            if (stage === "the sweep fails, not cancelled")
              throw new Error("injected sweep failure");
            return sweep.call(this);
          })
          .mockImplementationOnce(async function (this: ScratchSpillService) {
            if (stage === "cleanup after publication") await abort();
            return sweep.call(this);
          });
        const group = g.admitGroup.bind(g),
          single = g.admit.bind(g);
        const held: { filler?: Grant } = {};
        let waitedForRelease = false,
          timer: ReturnType<typeof setTimeout> | undefined;
        // An independent holder that leaves 1 MiB; released after 300 ms, which no step may wait.
        const pressure = async () => {
          const filler = await single({
            label: "independent holder",
            minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes - M,
            spillable: false,
          });
          held.filler = filler;
          timer = setTimeout(() => {
            waitedForRelease = true;
            filler.close();
          }, 300);
        };
        const startupPressure =
          stage === "the startup waits" ||
          stage === "the publish's ack is lost" ||
          deciding ||
          stage === "the sweep, then pressure";
        if (startupPressure)
          g.admit = async (options) => {
            if (options.label === "owner startup") {
              await pressure();
              if (stage === "the startup waits") await abort();
            }
            return single(options);
          };
        if (
          stage === "the owner minimum waits" ||
          stage === "the load" ||
          stage === "the import's admission"
        )
          g.admitGroup = async (options) => {
            if (options.label === "portable snapshot import" && stage === "the import's admission")
              await abort();
            if (options.label === "portable snapshot load" && stage === "the load" && !cancelled)
              await abort();
            if (options.label === "write owner minimum" && stage === "the owner minimum waits") {
              await pressure();
              await abort();
            }
            return group(options);
          };
        armed = true;
        if (stage === "before the input") await abort();
        const outcome: unknown = await target.client
          .importSnapshot(bytes, { signal: stop.signal })
          .then(
            () => "ok",
            (error: unknown) => error,
          );
        armed = false;
        if (timer !== undefined) clearTimeout(timer);
        held.filler?.close();
        // The next call on this connection, at once.
        const next: unknown = await Promise.race([
          target.client.query("SELECT v FROM t").then(
            (result) => result.rows(),
            (error: unknown) => (error as { code?: unknown }).code,
          ),
          new Promise((resolve) => setTimeout(() => resolve("pending"), 250)),
        ]);
        // Cancelled before publication with memory to reopen, the owner recovers the old data in
        // place and keeps serving (next/README.md: the connector reconnects to the unchanged
        // incarnation). When the reopen cannot fit at once, the cancellation ends its wait and the
        // owner steps down unopened: a fresh open recovers the old data (checked below).
        const reopensInPlace =
          !seen.published &&
          stage !== "the sweep, then pressure" &&
          stage !== "the first root read fails";
        const served = !reopensInPlace
          ? null
          : await target.read("SELECT v FROM t").catch((error: unknown) => String(error));
        await target.close();
        const fresh = await open(cap);
        const rows = (await fresh.client.query("SELECT v FROM t")).rows();
        await fresh.close();
        const error = outcome === "ok" ? null : (outcome as Error & { sqlState?: string });
        const context = JSON.stringify({
          cap,
          stage,
          published: seen.published,
          faulted,
          message: error?.message,
        });
        const uncancelled: readonly string[] = [
          "control",
          "a root read fails, not cancelled",
          "the sweep fails, not cancelled",
          "the first root read fails",
          "the publish fails, not cancelled",
        ];
        expect(cancelled, context).toBe(!uncancelled.includes(stage));
        expect(rows, `${context}: what a fresh open reads`).toEqual([[seen.published ? 1 : -1]]);
        expect(waitedForRelease, `${context}: no wait`).toBe(false);
        if (stage === "the sweep, then pressure")
          // Stepped down unopened: the next call says the owner is gone (reconnect to recover).
          expect(next, `${context}: the next call`).toBe("MINNOW_OWNER_UNREACHABLE");
        if (stage === "the deciding read fails (slot 0)") {
          // The older slot fails, the newer one shows the new root: published (#71 r10 P2).
          expect(faulted, context).toBe(true);
          expect(error?.sqlState, context).toBe("40003");
          expect(error?.name, context).toBe("ImportPublishedError");
          expect(error?.message, context).toMatch(/published/);
        } else if (deciding) {
          // Published, and the store could not say so: unknown, with the read's error (#71 r8 P1).
          expect(faulted, context).toBe(true);
          expect(error?.sqlState, context).toBe("40003");
          expect(error?.name, context).toBe("ImportOutcomeUnknownError");
          expect(String((error?.cause as Error | undefined)?.message), context).toMatch(
            /root read I\/O/,
          );
        } else if (stage === "the first root read fails") {
          expect(faulted, context).toBe(true);
          expect(error?.message, context).toMatch(/root read I\/O/);
        } else if (stage === "the publish fails, not cancelled") {
          // Attempted, refused, and nothing published: typed, the fault its cause (lead ruling
          // 2026-12-01, #71 r11 review P2: answered bare).
          expect(error?.name, context).toBe("ImportNotPublishedError");
          expect(String((error?.cause as Error | undefined)?.message), context).toContain(
            "write stopped before commit",
          );
        } else if (stage === "the sweep fails, not cancelled") {
          // Its own failure, never a memory refusal: the unread input is released before the reopen.
          expect(error?.message, context).toMatch(/injected sweep failure/);
          expect(served, `${context}: the old owner still serves`).toEqual([[-1]]);
        } else if (!seen.published) {
          expect(outcome, `${context}: the caller's reason`).toBe(reason);
          if (reopensInPlace)
            expect(served, `${context}: the old owner still serves`).toEqual([[-1]]);
          expect(waitedForRelease, `${context}: no wait`).toBe(false);
        } else if (ioStage) {
          // Published (acknowledged), and the reopen failed with a storage fault: typed, saying
          // so, with the fault as its cause; a bare storage error always means the old
          // database stands (#71 r9 review P1 1, lead ruling: never a bare storage error).
          expect(error?.sqlState, context).toBe("40003");
          expect(error?.name, context).toBe("ImportPublishedError");
          expect(error?.message, context).toMatch(/published/);
          expect(String((error?.cause as Error | undefined)?.message), context).toMatch(
            /root read I\/O/,
          );
        } else if (
          stage === "the publish" ||
          stage === "control" ||
          stage === "cleanup after publication" ||
          stage === "the publish's ack is lost, room to reopen"
        )
          expect(outcome, context).toBe("ok");
        else {
          expect(error?.sqlState, context).toBe("40003");
          expect(error?.name, context).toBe("ImportPublishedError");
          expect(error?.message, context).toMatch(/published/);
          expect(waitedForRelease, `${context}: no wait`).toBe(false);
        }
      }, 15_000);
