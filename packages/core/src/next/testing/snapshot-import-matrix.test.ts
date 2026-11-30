/**
 * An import cancelled at every step, at four caps, through the real owner protocol (#71 r7
 * review's matrix). The cancel is delivered to the `OwnerServer` before the step goes on, so the
 * server, not the client, sees it.
 *
 * Law (lead ruling 2026-11-29; next/README.md "Import replaces the target"; storage/contract.ts
 * `publish`): publication is atomic, and what recovery reads decides it, not the publish call's
 * acknowledgement.
 * - Before publication: the caller's own abort reason, the old data, and no wait on memory.
 * - After publication: success when the reopen fits; otherwise a typed 53200 saying the snapshot
 *   was published, at once, never a wait on an independent holder. A fresh open sees the new
 *   data.
 * - An I/O error stays that I/O error, cancelled or not.
 * - Every governor drains to zero.
 *
 * The steps: before the input; the sweep (memory free, or then pressure at the startup, or the
 * sweep itself failing, not cancelled); the
 * load; the publish (ack returned, or lost after the root was written); the reopen's startup and
 * owner minimum under pressure; a root-slot read failing during the reopen (cancelled or not).
 */
import { afterEach, expect, it, vi } from "vitest";
import { Governor, type Grant } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { openNativeOwnerEngine } from "../owner/native.js";
import { OwnerServer } from "../owner/server.js";
import { createLowerer } from "../lower/create.js";
import { ScratchSpillService } from "../spill/scratch-spill.js";
import { createOpfsBackend } from "../storage/opfs.js";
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

for (const cap of [22, 23, 26, 64])
  for (const stage of STAGES)
    it(`${String(cap)} MiB, ${stage}`, async () => {
      const bytes = await source(),
        stop = new AbortController(),
        reason = new Error("caller reason");
      const backend = createOpfsBackend({
        name: "target",
        directory: new MemoryOpfs().root,
        locks: new SimLocks(),
      });
      const realOpen = backend.open.bind(backend);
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
      const ioStage = stage === "a root read fails" || stage === "a root read fails, not cancelled";
      backend.open = async (lease) => {
        const session = await realOpen(lease);
        return new Proxy(session, {
          get(target, key) {
            if (key === "publish")
              return async (root: Uint8Array) => {
                await target.publish(root);
                if (!armed) return;
                seen.published = true;
                if (stage === "the publish" || stage === "the publish's ack is lost") {
                  await abort();
                  if (stage === "the publish's ack is lost")
                    throw new Error("publication acknowledgement lost");
                }
              };
            if (key === "readRootSlot" && armed && seen.published && ioStage && !faulted)
              return async () => {
                faulted = true;
                if (stage === "a root read fails") await abort();
                throw new Error("injected root read I/O failure");
              };
            const value: unknown = Reflect.get(target, key, target);
            return typeof value === "function"
              ? (value as (...args: unknown[]) => unknown).bind(target)
              : value;
          },
        });
      };
      async function open(capMiB: number) {
        const governor = new Governor(capMiB * M),
          lease = await backend.acquire();
        const engine = await openNativeOwnerEngine({
          backend,
          lease,
          governor,
          planner: createLowerer(),
        });
        const server = new OwnerServer(engine, {
          ownerId: "matrix",
          epoch: lease.epoch,
          build: "matrix",
        });
        const pair = new MessageChannel(),
          client = new ProtocolClient();
        server.accept(pair.port1);
        await client.connect(pair.port2);
        const extra: Array<{ client: ProtocolClient; pair: MessageChannel }> = [];
        return {
          governor,
          client,
          /** What a new connection to this owner reads (the unchanged incarnation, if it serves). */
          async read(sql: string): Promise<unknown> {
            const more = new MessageChannel(),
              reader = new ProtocolClient();
            extra.push({ client: reader, pair: more });
            server.accept(more.port1);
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
            const end = server.quiesce("closing");
            await end.drained;
            end.finish();
            await engine.close();
            pair.port1.close();
            pair.port2.close();
            await lease.release();
            expect(governor.usedBytes, "the owner drains to zero").toBe(0);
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
      vi.spyOn(ScratchSpillService.prototype, "sweep").mockImplementationOnce(async function (
        this: ScratchSpillService,
      ) {
        if (stage === "the sweep" || stage === "the sweep, then pressure") await abort();
        if (stage === "the sweep fails, not cancelled") throw new Error("injected sweep failure");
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
        stage === "the sweep, then pressure";
      if (startupPressure)
        g.admit = async (options) => {
          if (options.label === "native owner startup") {
            await pressure();
            if (stage === "the startup waits") await abort();
          }
          return single(options);
        };
      if (stage === "the owner minimum waits" || stage === "the load")
        g.admitGroup = async (options) => {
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
      // Cancelled before publication with memory to reopen, the owner recovers the old data in
      // place and keeps serving (next/README.md: the connector reconnects to the unchanged
      // incarnation). When the reopen cannot fit at once, the cancellation ends its wait and the
      // owner steps down unopened: a fresh open recovers the old data (checked below).
      const reopensInPlace = !seen.published && stage !== "the sweep, then pressure";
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
      ];
      expect(cancelled, context).toBe(!uncancelled.includes(stage));
      expect(rows, `${context}: what a fresh open reads`).toEqual([[seen.published ? 1 : -1]]);
      if (stage === "the sweep fails, not cancelled") {
        // Its own failure, never a memory refusal: the unread input is released before the reopen.
        expect(error?.message, context).toMatch(/injected sweep failure/);
        expect(served, `${context}: the old owner still serves`).toEqual([[-1]]);
      } else if (!seen.published) {
        expect(outcome, `${context}: the caller's reason`).toBe(reason);
        if (reopensInPlace)
          expect(served, `${context}: the old owner still serves`).toEqual([[-1]]);
        expect(waitedForRelease, `${context}: no wait`).toBe(false);
      } else if (ioStage) expect(error?.message, context).toMatch(/root read I\/O/);
      else if (stage === "the publish" || stage === "control") expect(outcome, context).toBe("ok");
      else {
        expect(error?.sqlState, context).toBe("53200");
        expect(error?.message, context).toMatch(/published/);
        expect(waitedForRelease, `${context}: no wait`).toBe(false);
      }
    }, 15_000);
